"""Append-only closed candle revisions. Decisions and forecasts never share mutable fields."""
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from .feed import Bar, STEP, now_ms

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "runtime" / "live"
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
                    "SELECT t,o,c,volume,quote,buy FROM bars WHERE market=? AND t=? AND ready IS NOT NULL "
                    "ORDER BY id DESC LIMIT 1", (market,b.t)).fetchone()
                if old and b == restored_bar(old):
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
                self.conn.execute("UPDATE bars SET ready=? WHERE id BETWEEN ? AND ? AND market=? AND ready IS NULL",
                                  (max(received,clock()),first_id,last_id,market))
                if revisions:
                    self.conn.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",
                                      (clock(),market,"revision:"+str(revisions)))

    def visible(self, market, lo, hi, cutoff):
        # Last published revision available by cutoff wins. Later repairs never rewrite decisions.
        result, refs = {}, {}
        for t,r in self.bar_rows(market,lo,hi,cutoff).items():
            bar=restored_bar(r)
            if bar is not None:
                result[t]=bar
                refs[t]=r[6]
        return result,refs

    def bar_rows(self,market,lo,hi,cutoff):
        rows=self.conn.execute(
            "SELECT t,o,c,volume,quote,buy,id FROM bars WHERE market=? AND t BETWEEN ? AND ? "
            "AND received<=? AND ready<=? ORDER BY t,id", (market,lo,hi,cutoff,cutoff))
        return {row[0]: row for row in rows}

    def second(self,t,data):
        with self.conn:
            inserted = self.conn.execute("INSERT OR IGNORE INTO seconds VALUES(?,?,?)",
                                         (t,int(data.get("i10") is not None),encode(data)))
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
