"""Public individual BTCUSDT fills. No credentials, order endpoint, or guessed ticks."""
import asyncio
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import shutil
import sqlite3
import zlib
from decimal import Decimal
from pathlib import Path
from threading import Lock

from .feed import now_ms, closed_horizon
from .publication import TapePrefix
from .storage import DB, encode

MARKETS = ("spot", "perp")
TAPE_LIMIT = 4 * 1024**3
RAW_RESERVE = 8 * 1024**3
DISK_FLOOR = 6 * 1024**3
SCHEMA = """
CREATE TABLE IF NOT EXISTS blocks(
 id INTEGER PRIMARY KEY,market TEXT NOT NULL,first_id INTEGER NOT NULL,last_id INTEGER NOT NULL,
 first_ms INTEGER NOT NULL,last_ms INTEGER NOT NULL,n INTEGER NOT NULL,
 received INTEGER NOT NULL,ready INTEGER,source TEXT NOT NULL,digest TEXT NOT NULL,body BLOB NOT NULL,
 UNIQUE(market,last_id));
CREATE INDEX IF NOT EXISTS by_trade_time ON blocks(market,last_ms);
CREATE INDEX IF NOT EXISTS unpublished ON blocks(market) WHERE ready IS NULL;
CREATE TABLE IF NOT EXISTS holes(market TEXT,lo INTEGER,hi INTEGER,before_ms INTEGER,
 after_ms INTEGER,noticed INTEGER,PRIMARY KEY(market,lo));
"""


def integer(x):
    if type(x) is not int or not 0 < x < 2**63:
        raise ValueError("invalid trade number")
    return x


def number(s, positive=True):
    if not isinstance(s, str) or len(s) > 28 or not s.replace(".", "", 1).isascii():
        raise ValueError("bad decimal")
    a = s.split(".")
    if len(a) > 2 or not all(x.isdecimal() for x in a):
        raise ValueError("bad decimal")
    v = Decimal(s)
    if positive and not v:
        raise ValueError("zero trade")
    return format(v.normalize(), "f")


def normalize(d, received, *, stream=False):
    # The recent trades endpoints carry no symbol; the transport pins BTCUSDT.
    key, event = integer(d["id"]), integer(d["time"])
    maker, rpi = d["isBuyerMaker"], d.get("isRPITrade")
    if (event > received+1000 or type(maker) is not bool
            or (rpi is not None and type(rpi) is not bool)):
        raise ValueError("invalid public fill")
    # Raw WebSocket frames do not report quoteQty or necessarily the RPI flag.
    # Preserve unknown fields as NULL. Order flow always uses exact price * quantity.
    quote = None if stream and "quoteQty" not in d else number(d["quoteQty"], False)
    return [key, event, number(d["price"]), number(d["qty"]), quote, maker, rpi]


def same_trade(a, b):
    return (a[:4] == b[:4] and a[5] == b[5] and
            all(a[i] is None or b[i] is None or a[i] == b[i] for i in (4, 6)))


def decode(payload, digest):
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("trade archive digest")
    return json.loads(zlib.decompress(payload))


def replay_block(row):
    lo, hi, start, end, n, payload, digest = row
    trades = decode(payload, digest)
    if (not trades or len(trades) != n or trades[0][:2] != [lo, start]
            or trades[-1][:2] != [hi, end] or
            any(b[0] <= a[0] or b[1] < a[1] for a, b in zip(trades, trades[1:]))):
        raise ValueError("trade archive sequence")
    return trades


FIELDS = "first_id,last_id,first_ms,last_ms,n,body,digest"


class Tape:
    def __init__(self, directory, readonly=False, cap=TAPE_LIMIT, clock=now_ms, guard=None):
        self.path = Path(directory) / "trades.sqlite"
        self.prefix = None
        self.clock, self.cap, self.guard = clock, cap, guard
        self.readonly = readonly
        if readonly:
            self.conn = sqlite3.connect(self.path.as_uri()+"?mode=ro", uri=True, timeout=2)
            self.conn.execute("PRAGMA query_only=ON")
            return
        self.conn = sqlite3.connect(self.path, timeout=.15)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA wal_autocheckpoint=128")
        self.conn.execute("PRAGMA journal_size_limit=524288")
        self.conn.executescript(SCHEMA)
        self.page = self.conn.execute("PRAGMA page_size").fetchone()[0]
        self.conn.execute(f"PRAGMA max_page_count={max(1, cap//self.page)}")
        # A completed transaction with no publication stamp is only usable after recovery.
        if self.guard is None:
            self.recover()

    def recover(self):
        # Retry a failed second commit before using a persistent writer's tail.
        if self.conn.execute("SELECT 1 FROM blocks WHERE ready IS NULL LIMIT 1").fetchone():
            if self.guard:
                self.guard()
            with self.conn:
                self.conn.execute("BEGIN IMMEDIATE")
                if self.guard:
                    self.guard()
                latest=self.conn.execute("SELECT max(received) FROM blocks INDEXED BY unpublished "
                                         "WHERE ready IS NULL").fetchone()[0]
                stamp=self.clock()
                self.conn.execute("UPDATE blocks SET ready=max(received,?) WHERE ready IS NULL",
                                  (stamp,))
            if self.prefix is not None:
                last = self.conn.execute("SELECT max(id) FROM blocks").fetchone()[0]
                self.prefix.confirm(last, max(latest,stamp,self.clock()))

    def close(self):
        if self.prefix is not None:
            self.prefix.close()
        self.conn.close()

    def size(self):
        # Include space to checkpoint the outstanding pages as well as WAL/SHM.
        logical = self.conn.execute("PRAGMA page_count").fetchone()[0]*self.page
        n = max(logical, self.path.stat().st_size)
        for extension in ("-wal", "-shm", "-journal"):
            try:
                n += Path(str(self.path)+extension).stat().st_size
            except FileNotFoundError:
                pass
        return n

    def room(self, reserve):
        if self.size()+reserve <= self.cap:
            return True
        if self.readonly or self.conn.in_transaction:
            return False
        # The writer has a 150 ms busy timeout. A reader can still veto truncation.
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return self.size()+reserve <= self.cap

    def tail(self, market):
        if not self.readonly:
            self.recover()
        return self.conn.execute("SELECT last_id,last_ms,received FROM blocks WHERE market=? "
                                 "AND ready IS NOT NULL ORDER BY last_id DESC LIMIT 1",
                                 (market,)).fetchone()

    def append(self, market, response, received, source, validate=None):
        if (market not in MARKETS or source not in ("startup", "poll", "recovery", "spot_history", "ws", "rest_bridge", "rest_partial")
                or (source=="spot_history" and market!="spot")):
            raise ValueError("trade source")
        if not isinstance(response, list) or not 1 <= len(response) <= 1000:
            raise ValueError("empty or excessive trade page")
        old = self.tail(market)
        prior = old[0] if old else None
        overlaps = {}
        if prior is not None and integer(response[0]["id"]) <= prior:
            first = integer(response[0]["id"])
            for index, block in enumerate(self.conn.execute(
                    f"SELECT {FIELDS} FROM blocks WHERE market=? AND last_id>=? "
                    "AND ready IS NOT NULL ORDER BY last_id LIMIT 1001", (market, first))):
                if block[0] > integer(response[-1]["id"]):
                    break
                if index >= 1000:
                    raise ValueError("unbounded overlap")
                overlaps.update((r[0], r) for r in replay_block(block))
        trades, seen = [], None
        for d in response:
            key = integer(d["id"])
            if seen is not None and key <= seen:
                raise ValueError("unordered or duplicate trade ID")
            seen = key
            item = normalize(d, received, stream=source=="ws")
            if prior is not None and key <= prior:
                if key in overlaps and not same_trade(item, overlaps[key]):
                    raise ValueError("conflicting trade ID")
                continue
            trades.append(item)
        if not trades:
            return 0, 0
        gaps = []
        prev = list(old[:2]) if old else None
        for row in trades:
            if prev is not None:
                if row[1] < prev[1]:
                    raise ValueError("trade time regression")
                if row[0] > prev[0]+1:
                    gaps.append((market, prev[0]+1, row[0]-1, prev[1], row[1], received))
            prev = row
        data = zlib.compress(encode(trades).encode(), 3)
        # Conservative headroom for blob pages, both indexes, holes, commit and WAL frames.
        # Leave the same capacity guard available for the second transaction even if
        # inserting the first one splits pages and temporarily grows the WAL.
        reserve = 64*self.page + 3*(len(data)+len(gaps)*320)
        if self.guard:
            reserve += 256*1024+1
        if not self.room(reserve):
            raise OverflowError("trade archive cap")
        if validate:
            validate()
        with self.conn:
            key = self.conn.execute(
                "INSERT INTO blocks(market,first_id,last_id,first_ms,last_ms,n,received,source,"
                "digest,body) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (market, trades[0][0], trades[-1][0], trades[0][1], trades[-1][1], len(trades),
                 received, source, hashlib.sha256(data).hexdigest(), data)).lastrowid
            self.conn.executemany("INSERT INTO holes VALUES(?,?,?,?,?,?)", gaps)
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            if self.guard:
                self.guard()
            stamp=max(received, self.clock())
            self.conn.execute("UPDATE blocks SET ready=? WHERE id=?", (stamp,key))
        if self.prefix is not None:
            self.prefix.confirm(key, max(stamp,self.clock()))
        return len(trades), sum(g[2]-g[1]+1 for g in gaps)


def can_store(free, archived):
    # Leave room for the old depth allowance and the collector's global floor.
    return free > DISK_FLOOR+max(0, RAW_RESERVE-archived)+256*1024**2


def clock_valid(clock, stamp):
    return clock.get("state") == "ok" and 0 <= stamp-clock["at"] <= 150000


class Paused(Exception):
    pass


# Only one writer owns a tape. Remember at most its currently blocked WS/REST
# batch across lane or writer recreation; never advance while this is unresolved.
_pending_exclusions = {}
_exclusion_lock = Lock()


def _has_exclusions(c):
    return bool(c.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                          "AND name='perp_exclusions'").fetchone())


def exclusion_bound(conn, cutoff):
    """Freeze the observed exclusion sequence before decoding a live minute.

    A tape without the optional table predates this journal. An unconfirmed
    batch, however, cannot be treated as a known empty list.
    """
    path = next(row[2] for row in conn.execute("PRAGMA database_list") if row[1]=="main")
    with _exclusion_lock:
        if Path(path).resolve() in _pending_exclusions:
            raise ValueError("pending non-book trades")
    if not _has_exclusions(conn):
        return 0
    latest = conn.execute("SELECT seq,confirmed FROM perp_exclusions "
                          "ORDER BY seq DESC LIMIT 1").fetchone()
    if latest is None:
        return 0
    if latest[1] is None:
        raise ValueError("unpublished non-book trades")
    if latest[1] <= cutoff:
        return latest[0]
    return conn.execute("SELECT coalesce(max(seq),0) FROM perp_exclusions "
                        "WHERE confirmed<=? AND (received<=confirmed OR reanchored=1)",
                        (cutoff,)).fetchone()[0]


def exclusion_conflict(conn, left, right, cutoff, seq):
    """Did an observed non-book ID actually occur on the tape, including either anchor?"""
    if type(seq) is not int or not 0 <= seq < 2**63 or integer(left) > integer(right):
        raise ValueError("bad exclusion boundary")
    if seq == 0:
        return False
    if not _has_exclusions(conn) or not conn.execute(
            "SELECT 1 FROM perp_exclusions WHERE seq=? AND (received<=confirmed OR reanchored=1) "
            "AND confirmed<=?",
            (seq,cutoff)).fetchone():
        raise ValueError("missing exclusion evidence")
    return bool(conn.execute(
        "SELECT 1 FROM perp_exclusions WHERE id BETWEEN ? AND ? AND seq<=? "
        "AND conflict=1 LIMIT 1", (left,right,seq)).fetchone())


class Writer:
    """Access both tapes via one thread, never sharing the collector's sqlite connection."""
    def __init__(self, directory):
        self.reader = DB(directory, True)
        try:
            self.tape = Tape(directory, guard=self.check)
        except Exception:
            self.reader.close()
            raise

    def close(self):
        self.reader.close()
        self.tape.close()

    def check(self):
        status = self.reader.status()
        if closed_horizon(status,now_ms()) is None:
            if self.tape.prefix is not None:
                self.tape.prefix.close()
                self.tape.prefix = None
            raise Paused("clock")
        # Startup may precede clock authentication. Witness surviving blocks at
        # the first trusted instant, never carry an untrusted timestamp forward.
        if self.tape.prefix is None and not self.tape.conn.in_transaction:
            self.tape.prefix = TapePrefix(self.tape.path.parent, self.tape.conn, self.tape.clock)
        raw = status.get("archive", {}).get("bytes", 0)
        if not can_store(shutil.disk_usage(self.tape.path.parent).free, raw):
            raise Paused("reserve")
        if not self.tape.room(256*1024+1):
            raise Paused("full")

    def prepare(self,market):
        self.check()
        if market == "perp":
            self._flush_exclusions()
        return self.tape.tail(market)

    def exclude_perp(self, events):
        """Preserve the first non-book observation even without a subsequent trade.

        An older release can still read the original blocks and holes. Do not touch
        either when the exclusion arrives after a conflicting fill was committed.
        """
        if not 1 <= len(events) <= 1000:
            raise ValueError("bad exclusion batch")
        rows = []
        for ident, (kind, stamp, received) in events.items():
            if kind not in ("NA", "ADL", "INSURANCE_FUND", "excluded"):
                raise ValueError("invalid exclusion type")
            if stamp is not None and integer(stamp) > received+1000:
                raise ValueError("invalid exclusion time")
            rows.append((integer(ident), kind, stamp, integer(received)))
        path = self.tape.path.resolve()
        with _exclusion_lock:
            waiting = path in _pending_exclusions
        if waiting:
            self._flush_exclusions()
        with _exclusion_lock:
            _pending_exclusions[path] = rows
        return self._flush_exclusions()

    def _included_perp(self, keys):
        # The immutable tape may already contain this ID, e.g. a REST result
        # followed by a delayed stream classification. Report only actual overlaps.
        conflicts = set()
        high, included = 0, set()
        for key in sorted(keys):
            if key > high:
                block = self.tape.conn.execute(f"SELECT {FIELDS} FROM blocks WHERE market='perp' "
                    "AND last_id>=? ORDER BY last_id LIMIT 1", (key,)).fetchone()
                if not block:
                    break
                high = block[1]
                included = {r[0] for r in replay_block(block)}
            if key in included:
                conflicts.add(key)
        return conflicts

    def _flush_exclusions(self):
        path = self.tape.path.resolve()
        with _exclusion_lock:
            rows = _pending_exclusions.get(path)
        if not rows and getattr(self,"_exclusions_ready",False):
            return []
        c = self.tape.conn
        if not rows and (not _has_exclusions(c) or not c.execute(
                "SELECT 1 FROM perp_exclusions WHERE confirmed IS NULL LIMIT 1").fetchone()):
            self._exclusions_ready = True
            return []
        self.check()
        # Sparse inserts, indexes, WAL, and headroom for the publication marker.
        if not self.tape.room((64+3*len(rows or ()))*self.tape.page+256*1024+1):
            raise Paused("full")
        conflicts = self._included_perp(r[0] for r in rows) if rows else set()
        if rows:
            with c:
                c.execute("BEGIN IMMEDIATE")
                c.execute("""CREATE TABLE IF NOT EXISTS perp_exclusions(
                    seq INTEGER PRIMARY KEY, id INTEGER NOT NULL UNIQUE, kind TEXT NOT NULL,
                    event_ms INTEGER, received INTEGER NOT NULL, conflict INTEGER NOT NULL,
                    confirmed INTEGER, reanchored INTEGER NOT NULL DEFAULT 0)""")
                c.execute("CREATE INDEX IF NOT EXISTS pending_exclusions ON perp_exclusions(seq) "
                          "WHERE confirmed IS NULL")
                c.executemany("INSERT OR IGNORE INTO perp_exclusions "
                    "(id,kind,event_ms,received,conflict) VALUES(?,?,?,?,?)",
                    [(*r,int(r[0] in conflicts)) for r in rows])
        # Timestamp only after the observations themselves committed. A crash
        # between transactions leaves an unconfirmed suffix for startup to finish.
        latest = c.execute("SELECT max(received) FROM perp_exclusions WHERE confirmed IS NULL").fetchone()[0]
        if latest is not None:
            previous = c.execute("SELECT confirmed FROM perp_exclusions WHERE confirmed IS NOT NULL "
                                 "ORDER BY seq DESC LIMIT 1").fetchone()
            # A paused batch may carry a fast, unauthenticated receive clock.
            # Retain that raw timestamp. For exclusions (a veto only), witness
            # committed content with the trusted clock, never backdate a card.
            stamp = self.tape.clock()
            self.check()
            confirmed = max(stamp, previous[0] if previous else 0)
            with c:
                c.execute("UPDATE perp_exclusions SET confirmed=?,reanchored=(received>?) "
                          "WHERE confirmed IS NULL", (confirmed,stamp))
        with _exclusion_lock:
            _pending_exclusions.pop(path, None)
        self._exclusions_ready = True
        return sorted(conflicts)

    def excluded_perp(self, rows):
        """Bound the lookup by the incoming page, including after a long outage."""
        if not rows:
            return set()
        self._flush_exclusions()
        c = self.tape.conn
        if not _has_exclusions(c):
            return set()
        # The common case is a contiguous range later than all recorded exclusions.
        if not c.execute("SELECT 1 FROM perp_exclusions WHERE id BETWEEN ? AND ? LIMIT 1",
                         (rows[0]["id"],rows[-1]["id"])).fetchone():
            return set()
        blocked = set()
        for pos in range(0, len(rows), 500):
            keys = [integer(r["id"]) for r in rows[pos:pos+500]]
            marks = ",".join("?" for _ in keys)
            blocked.update(k for k, in c.execute(
                f"SELECT id FROM perp_exclusions WHERE id IN ({marks})", keys))
        return blocked

    def repair_spot(self, rows, received, left, right):
        self.check()
        if (not isinstance(rows,list) or not 3<=len(rows)<=12000 or
                integer(right["id"])-left+1 != len(rows) or
                any(integer(r["id"]) != left+j for j,r in enumerate(rows)) or
                not same_trade(normalize(rows[-1],received),normalize(right,received,stream=True))):
            raise ValueError("inconsistent history")
        times=[normalize(row,received)[1] for row in rows]
        if any(b<a for a,b in zip(times,times[1:])):
            raise ValueError("history time regression")
        # The first row is verified against the compressed tail by append.
        if self.tape.tail("spot")[0]!=left:
            raise ValueError("changed tail")
        added = 0
        # Validate the whole range and both ends before committing even its first page.
        # An interruption leaves a genuine verified prefix that can be resumed.
        for i in range(0,len(rows)-1,1000):
            chunk = rows[i:min(i+1000,len(rows)-1)]
            added += self.tape.append("spot",chunk,received,"spot_history",self.check)[0]
        return added

    def screen(self, market, rows, received, origin):
        """Check old IDs without letting a bad overlapping frame kill unrelated new fills."""
        tail = self.prepare(market)
        previous, earliest = tail[:2] if tail else (0, 0)
        overlap, high, result, conflicts = {}, 0, [], 0
        for row in rows:
            ident = integer(row["id"])
            if ident <= previous:
                if ident > high:
                    block = self.tape.conn.execute(
                        f"SELECT {FIELDS} FROM blocks WHERE market=? AND last_id>=? "
                        "AND ready IS NOT NULL ORDER BY last_id LIMIT 1",(market,ident)).fetchone()
                    if not block:
                        raise ValueError("missing overlap block")
                    high = block[1]
                    overlap = {r[0]:r for r in replay_block(block)}
                item = normalize(row,received,stream=origin=="ws")
                if ident not in overlap or not same_trade(overlap[ident],item):
                    conflicts += 1
            elif row["time"] < earliest:
                conflicts += 1
            else:
                result.append(row)
        # Keep the longest nondecreasing subsequence in trade-ID order. An isolated
        # forward timestamp must not discard all subsequent, correctly timed fills.
        if any(a["time"] > b["time"] for a,b in zip(result,result[1:])):
            times, ends, parent = [], [], []
            for j,row in enumerate(result):
                t = row["time"]
                pos = bisect_right(times,t)
                parent.append(ends[pos-1] if pos else -1)
                if pos==len(times):
                    times.append(t)
                    ends.append(j)
                else:
                    times[pos],ends[pos] = t,j
            kept = []
            idx = ends[-1]
            while idx >= 0:
                kept.append(result[idx])
                idx = parent[idx]
            conflicts += len(result)-len(kept)
            result = kept[::-1]
        return previous,result,conflicts

    def write(self, market, page, received, first, origin=None):
        self.check()
        if origin=="ws" and received>now_ms():
            raise Paused("future_ws_receipt")
        last = self.tape.tail(market)
        source = origin or ("startup" if not last else
                  "recovery" if first or received-last[2]>12000 else "poll")
        count, gap = (self.tape.append(market, page, received, source, self.check)
                      if page else (0,0))
        last = self.tape.conn.execute(
            "SELECT last_id,last_ms,received,source,ready FROM blocks WHERE market=? "
            "AND ready IS NOT NULL ORDER BY last_id DESC LIMIT 1",(market,)).fetchone()
        if not last:
            raise ValueError("missing trade tail")
        state = "ok" if -1000 <= now_ms()-last[1] <= 15000 else "stale"
        return {"state":state, "event":last[1], "id":last[0], "received":last[2],
                "added":count, "gap":gap, "bytes":self.tape.size(),
                "cap":self.tape.cap, "origin":last[3], "published":last[4],
                "probe_origin":source, "probed":received}

    def paused(self, reason):
        return {"state":reason, "bytes":self.tape.size(), "cap":self.tape.cap}


def poll_delay(market, busy):
    # Each input has its own session. Never bypass the shared Retry-After deadline.
    return (.65 if busy else 1.6) if market=="spot" else (.25 if busy else .85)


async def streams(db, retry):
    from .raw_trades import collect
    loop = asyncio.get_running_loop()
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="btc-tape")
    try:
        writer = await loop.run_in_executor(pool, Writer, db.directory)
        try:
            async with asyncio.TaskGroup() as group:
                for m in MARKETS:
                    group.create_task(retry("ticks_"+m, collect, db, m, pool, writer))
        finally:
            await loop.run_in_executor(pool, writer.close)
    finally:
        await asyncio.to_thread(pool.shutdown)
