"""Append-only closed candle revisions. Decisions and forecasts never share mutable fields."""
from collections import deque
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from .feed import Bar, STEP, now_ms

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "runtime" / "live"
DECISION_FENCE = "btc-5m-commit-v1"
DDL = """
CREATE TABLE IF NOT EXISTS bars(
 id INTEGER PRIMARY KEY,market TEXT,t INTEGER,o TEXT,c TEXT,volume TEXT,quote TEXT,buy TEXT,
 origin TEXT,exchange_ms INTEGER,received INTEGER,ready INTEGER);
CREATE INDEX IF NOT EXISTS bars_time ON bars(market,t,ready);
CREATE TABLE IF NOT EXISTS market(
 id INTEGER PRIMARY KEY,kind TEXT NOT NULL,t INTEGER NOT NULL,value TEXT NOT NULL,
 detail TEXT NOT NULL,source TEXT NOT NULL,received INTEGER NOT NULL,ready INTEGER);
CREATE INDEX IF NOT EXISTS market_time ON market(kind,t,id);
CREATE TABLE IF NOT EXISTS status(name TEXT PRIMARY KEY,stamp INTEGER,body TEXT);
CREATE TABLE IF NOT EXISTS issues(id INTEGER PRIMARY KEY, stamp INTEGER, source TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS seconds(t INTEGER PRIMARY KEY, ok INTEGER, body TEXT);
CREATE TABLE IF NOT EXISTS decisions(
 version TEXT, t INTEGER, result TEXT, cooldown INTEGER, segment INTEGER, body TEXT,
 PRIMARY KEY(version,t));
CREATE TABLE IF NOT EXISTS labels(version TEXT,t INTEGER, observed INTEGER, body TEXT,
 PRIMARY KEY(version,t));
CREATE TABLE IF NOT EXISTS outbox(version TEXT,t INTEGER,expiry INTEGER,PRIMARY KEY(version,t));
CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY, started INTEGER, stopped INTEGER, budget INTEGER);
CREATE TABLE IF NOT EXISTS files(name TEXT PRIMARY KEY, length INTEGER, sha256 TEXT);
"""


def encode(v):
    return json.dumps(v, ensure_ascii=False, separators=(",",":"), allow_nan=False)


def observed_number(value):
    """Reject invalid persisted fields locally without falling back to an older revision."""
    try:
        n = Decimal(str(value))
        if (n.is_finite() and len(n.as_tuple().digits)<=48 and
                abs(n.as_tuple().exponent)<=48 and abs(n)<=Decimal('1e30')):
            return n
    except (ArithmeticError, TypeError, ValueError):
        pass
    return None


def restored_bar(row):
    if not row:
        return None
    nums = [observed_number(s) for s in row[1:6]]
    if any(n is None for n in nums):
        return None
    o,c,v,q,b = nums
    if min(o,c)<=0 or v<0 or not 0<=b<=q or bool(v)!=bool(q):
        return None
    return Bar(row[0], *nums)


class DB:
    def __init__(self, directory=DATA, readonly=False):
        self.context_marks = None
        self.second_marks = None
        self._confirmed_at = 0
        self._withdrawn = set()
        self._resumed_at = None
        self.context_tracking = None  # None: never enabled, False: paused on untrusted time
        self.directory = Path(directory)
        path = self.directory / "record.sqlite"
        if readonly:
            self.conn = sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=5)
            self.conn.execute("PRAGMA query_only=ON")
        else:
            self.directory.mkdir(parents=True,exist_ok=True)
            self.conn = sqlite3.connect(path, timeout=5)
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.executescript(DDL)

    def track_context(self):
        """Track the single writer's commits, never reconstruct old second marks on restart."""
        self.context_tracking = True
        self.context_marks = {k:deque(maxlen=32) for k in ("bars","market")}
        self.second_marks = deque(maxlen=96)  # Last minute plus decision grace and scheduling slack.
        try:
            for key in self.context_marks:
                if key in self._withdrawn:
                    self.context_marks[key] = None
                    continue
                last = self.conn.execute("SELECT max(id) FROM "+key).fetchone()[0]
                self.confirm_context(key,last or 0,now_ms)
        except sqlite3.Error:
            # Continue collecting, but never certify an untracked prefix.
            self.context_marks = None
            self.second_marks = None

    def sync_context(self, healthy):
        """Restart a proof epoch only on a transition back to a trusted recorder clock."""
        if self.context_tracking is None:
            return
        if healthy is not True:
            self.context_tracking = False
            self.context_marks = self.second_marks = None
        elif not self.context_tracking:
            # These rows are witnessed now, never at a prior cutoff. Pre-recovery
            # seconds stay unconfirmed; a 60s mean must start over.
            self._confirmed_at = 0
            self.track_context()
            self._resumed_at = self._confirmed_at

    def confirm_context(self, key, last, clock, *, ready=0):
        if self.context_marks is not None:
            # One high-water mark across writer streams. A clock step back must not
            # bring a late commit into an earlier cutoff via a subsequent higher ID.
            self._confirmed_at = max(self._confirmed_at, ready, clock())
            history = self.context_marks[key]
            if history is None:
                return
            if history and last <= history[-1][0]:
                # A non-append write breaks the prefix proof for this entire run.
                self._withdrawn.add(key)
                self.context_marks[key] = None
                return
            history.append((last,self._confirmed_at))

    def context_bounds(self, cutoff):
        if self.context_marks is None:
            return None
        return {k:next((item for item in reversed(queue or ()) if item[1]<=cutoff),None)
                for k,queue in self.context_marks.items()}

    def decision_fence(self, end, cutoff):
        """Freeze on the writer thread. Slot i proves the commit at end-60s+i seconds."""
        bound = (self.context_bounds(cutoff) or {}).get("bars")
        if self._resumed_at is not None and end <= self._resumed_at:
            # Re-anchoring during the grace interval cannot certify an already
            # closed minute. The next future 5m close may use the new prefix.
            bound = None
        marks = dict(self.second_marks or ())
        slots = [marks[t] if t in marks and marks[t]<=cutoff else None
                 for t in range(end-60_000,end,1000)]
        return dict(version=DECISION_FENCE,end=end,cutoff=cutoff,
                    bars=list(bound) if bound else None,seconds=slots)

    def close(self):
        self.conn.close()

    def put_status(self, key, value):
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO status VALUES(?,?,?)",(key,now_ms(),encode(value)))

    def issue(self, key, reason):
        # No payloads/URLs or exception messages in diagnostics.
        with self.conn:
            self.conn.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",(now_ms(),key,reason))

    def save_bars(self, market, bars, origin, received, exchange_ms=None, clock=now_ms):
        first_id = None
        last_id = None
        revisions = 0
        with self.conn:
            for b in bars:
                fields = b.fields()
                old = self.conn.execute(
                    "SELECT t,o,c,volume,quote,buy,received,ready FROM bars WHERE market=? AND t=? AND ready IS NOT NULL "
                    "ORDER BY id DESC LIMIT 1", (market,b.t)).fetchone()
                # A copy tagged by a fast wall clock cannot consume the subsequent
                # on-time copy, even if their economic fields happen to match.
                if old and max(old[-2:])<=received and b == restored_bar(old):
                    continue
                if old:
                    revisions+=1
                cur = self.conn.execute(
                    "INSERT INTO bars(market,t,o,c,volume,quote,buy,origin,exchange_ms,received) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",(market,*fields,origin,exchange_ms,received))
                last_id = cur.lastrowid
                if first_id is None:
                    first_id = last_id
        # Publication timestamp is taken only after the candle transaction has committed.
        # A crash between the two commits leaves unpublished rows invisible to as-of queries.
        if first_id is not None:
            with self.conn:
                self.conn.execute("BEGIN IMMEDIATE")
                ready = max(received,clock())
                self.conn.execute("UPDATE bars SET ready=? WHERE id BETWEEN ? AND ? AND market=? AND ready IS NULL",
                                  (ready,first_id,last_id,market))
                if revisions:
                    issue_at = clock()
                    self.conn.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",
                                      (issue_at,market,"revision:"+str(revisions)))
                    ready = max(ready,issue_at)
            self.confirm_context("bars",last_id,clock,ready=ready)

    def visible(self, market, lo, hi, cutoff, *, max_id=None):
        # Last published revision available by cutoff wins. Later repairs never rewrite decisions.
        result, refs = {}, {}
        for t,r in self.bar_rows(market,lo,hi,cutoff,max_id=max_id).items():
            bar=restored_bar(r)
            if bar is not None:
                result[t]=bar
                refs[t]=r[6]
        return result,refs

    def bar_rows(self,market,lo,hi,cutoff,*,max_id=None):
        sql=("SELECT t,o,c,volume,quote,buy,id FROM bars WHERE market=? AND t BETWEEN ? AND ? "
             "AND received<=? AND ready<=?")
        args=(market,lo,hi,cutoff,cutoff)
        if max_id is not None:
            sql+=" AND id<=? AND received<=ready"
            args+=(max_id,)
        rows=self.conn.execute(sql+" ORDER BY t,id",args)
        return {row[0]: row for row in rows}

    def second(self,t,data,*,clock=None):
        with self.conn:
            inserted = self.conn.execute("INSERT OR IGNORE INTO seconds VALUES(?,?,?)",
                                         (t,int(data.get("i10") is not None),encode(data)))
        if self.second_marks is not None and data.get("reason") != "clock":
            confirmed = (clock or now_ms)()  # after the seconds COMMIT
            sampled = data.get("sampled")
            self._confirmed_at = max(self._confirmed_at,confirmed)
            if type(sampled) is int and t <= sampled < t+1000:
                self._confirmed_at = max(self._confirmed_at,sampled)
                if inserted.rowcount == 1 and sampled <= confirmed:
                    self.second_marks.append((t,self._confirmed_at))
        return inserted.rowcount == 1

    def status(self):
        return {name:dict(json.loads(data),at=t) for name,t,data in self.conn.execute(
            "SELECT name,stamp,body FROM status")}

    def record(self,version,t,result,until,segment,detail,allow_alert):
        with self.conn:
            cur = self.conn.execute("INSERT OR IGNORE INTO decisions VALUES(?,?,?,?,?,?)",
                                    (version,t,result,until,segment,encode(detail)))
            if cur.rowcount and result=="opp" and allow_alert:
                self.conn.execute("INSERT OR IGNORE INTO outbox VALUES(?,?,?)",(version,t,t+STEP))
