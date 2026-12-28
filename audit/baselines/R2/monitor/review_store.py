"""Isolated, append-only minute evidence and immutable as-of review cards."""
import asyncio
from collections import Counter
from contextlib import contextmanager
import fcntl
import json
import logging
from queue import Empty, Full, Queue
import shutil
import sqlite3
import time
from threading import Event, Thread
import uuid

from .feed import now_ms
from .market import MINUTE
from .minute_review import CHANNELS, GRACE, VERSION, WINDOW, build, candle, facts, missing
from .storage import encode
from .tape import DISK_FLOOR, MARKETS, RAW_RESERVE, TAPE_LIMIT

FILE = "review.sqlite"
GATE = "review.publish"
LIMIT = 1024**3  # Provisional independent ceiling, never a reservation or a cleanup policy.
MARGIN = 8*1024**2
DDL = """
CREATE TABLE IF NOT EXISTS evidence(
 run TEXT, channel TEXT, seq INTEGER, end INTEGER, received INTEGER, ready INTEGER,
 parent INTEGER, payload TEXT NOT NULL, PRIMARY KEY(run,channel,seq)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS evidence_time ON evidence(end,channel,run);
CREATE TABLE IF NOT EXISTS cards(
 version TEXT, end INTEGER, run TEXT, generated INTEGER, visible INTEGER,
 result TEXT, net TEXT, spot TEXT, compare_side INTEGER, body TEXT NOT NULL, fence TEXT NOT NULL,
 PRIMARY KEY(version,end)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS last_review_hit ON cards(version,end DESC,visible,result)
 WHERE result IN ('buy','sell');
CREATE TABLE IF NOT EXISTS interruptions(
 version TEXT, first_end INTEGER, last_end INTEGER, observed INTEGER,
 PRIMARY KEY(version,first_end)) WITHOUT ROWID;
"""


@contextmanager
def publication(path, *, writing=False):
    """Keep readers from observing the gap between card commit and its time marker.

    Only snapshot creation is serialized, not the timeline query. A standalone
    read-only copy with no publisher does not require a sidecar.
    """
    if not writing and not (path/GATE).exists():
        yield
        return
    with (path/GATE).open("ab" if writing else "rb") as gate:
        limit = time.monotonic()+.1
        while True:
            try:
                fcntl.flock(gate, (fcntl.LOCK_EX if writing else fcntl.LOCK_SH) | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= limit:
                    raise
                time.sleep(.002)
        yield


def footprint(path, name):
    total = 0
    for suffix in ("", "-shm", "-wal", "-journal"):
        try:
            total += (path/(name+suffix)).stat().st_size
        except FileNotFoundError:
            pass
    return total


def capacity(path, raw_bytes):
    used = footprint(path, FILE)
    protected = (DISK_FLOOR + max(0, RAW_RESERVE-raw_bytes)
                 + max(0, TAPE_LIMIT-footprint(path, "trades.sqlite")) + 256*1024**2)
    return used+MARGIN < LIMIT and shutil.disk_usage(path).free > protected+MARGIN


class ReviewStore:
    """Only the review worker writes this database. Never holds a transaction on the live DBs."""
    def __init__(self, path, clock=now_ms, *, readonly=False):
        self.clock = clock
        self.path = path
        self.confirmed = {}
        if readonly:
            self.c = sqlite3.connect((path/FILE).resolve().as_uri()+"?mode=ro",uri=True,timeout=.2)
            self.c.execute("PRAGMA query_only=ON")
            return
        (path/GATE).touch(exist_ok=True)
        self.c = sqlite3.connect(path/FILE, timeout=.15)
        try:
            self.c.execute("PRAGMA journal_mode=WAL")
            self.c.execute("PRAGMA wal_autocheckpoint=128")
            self.c.execute("PRAGMA journal_size_limit=524288")
            page = self.c.execute("PRAGMA page_size").fetchone()[0]
            self.c.execute(f"PRAGMA max_page_count={LIMIT//page}")
            self.c.executescript(DDL)
        except Exception:
            self.close()
            raise

    def close(self):
        self.c.close()

    def archive(self, run, channel, seq, end, received, parent, items):
        if channel.endswith("_bar"):
            flags = []
            for i, raw in enumerate(items):
                try:
                    candle(raw, channel.split("_")[0], end-(3-i)*MINUTE)
                    flags.append(True)
                except (ValueError, ArithmeticError, TypeError, IndexError):
                    flags.append(False)
            payload = dict(rows=items, valid=flags)
        else:
            payload = dict(rows=items)
        key = (run, channel, seq)
        with self.c:
            self.c.execute("INSERT INTO evidence VALUES(?,?,?,?,?,NULL,?,?)",
                           (*key, end, received, parent, encode(payload)))
        ready = self.clock()
        if ready >= received:
            with self.c:
                self.c.execute("UPDATE evidence SET ready=? WHERE run=? AND channel=? AND seq=?",
                               (ready,*key))
            # The timestamp of the first commit alone is insufficient. The marker
            # transaction can itself wait on a writer and finish past the cutoff.
            confirmed = self.clock()
            if ready <= confirmed <= end+GRACE:
                self.confirmed.setdefault((run,end),{})[channel+":"+str(seq)] = confirmed
                if len(self.confirmed) > 4:
                    del self.confirmed[next(iter(self.confirmed))]

    def _latest(self, run, channel, end, fence):
        cutoff = end+GRACE
        expected = fence.get("expected",{}).get(channel)
        if expected is None or "dropped" not in fence or channel in fence["dropped"]:
            return None, "handoff"
        rows = self.c.execute(
            "SELECT seq,received,ready,parent,payload FROM evidence WHERE end=? AND channel=? "
            "AND run=? AND received<=? ORDER BY seq", (end,channel,run,cutoff)).fetchall()
        # Check the producer's independent list, including the last revision. A missing
        # or unpublished message must never promote an older revision to 'latest'.
        def confirmed(seq):
            return fence.get("confirmed",{}).get(channel+":"+str(seq),-1)
        if ([r[0] for r in rows] != expected
                or any(r[2] is None or not end <= r[1] <= r[2] <= confirmed(r[0]) <= cutoff
                       for r in rows)):
            return None, "handoff"
        if not rows:
            return None, None
        seq, received, ready, parent, body = rows[-1]
        page = json.loads(body)
        row = page["rows"][-1]
        ready = confirmed(seq)
        if channel.endswith("_bar"):
            # Reject a second claim on this interval, not a corrupt unrelated older row.
            for other in page["rows"][:-1]:
                if (isinstance(other,list) and other
                        and (other[0] == end-MINUTE or (len(other)>6 and other[6] == end-1))):
                    return None, "conflict"
            return dict(seq=seq, received=received, ready=ready, raw=row), None
        return dict(parent=parent, ready=ready, result=row), None

    def reconstruct(self, run, end, fence, generated):
        cutoff = end+GRACE
        reason = fence.get("reason")
        if not cutoff <= fence.get("at",0) <= generated <= cutoff+2000:
            reason = "deadline"
        markets = {}
        for m in MARKETS:
            if reason:
                markets[m] = missing(reason)
                continue
            bar, fault = self._latest(run, m+"_bar", end, fence)
            check, lost = self._latest(run, m+"_check", end, fence)
            item = missing(fault) if fault else facts(m,end,bar,check)
            if lost and item["grade"] == "aggregate":
                item["reason"] = "check_lost"
            markets[m] = item
        history = self.c.execute("SELECT end,net FROM cards WHERE version=? AND end>=? AND end<? "
                                 "AND visible<=? AND net IS NOT NULL",
                                 (VERSION,end-WINDOW*MINUTE,end,cutoff))
        card = build(end, markets, history)
        card.update(generated=generated, run=run)
        return card

    def freeze(self, run, end, fence):
        generated = self.clock()
        if end % MINUTE or generated < end+GRACE:
            raise ValueError("early freeze")
        previous = self.c.execute("SELECT MAX(end) FROM cards WHERE version=?", (VERSION,)).fetchone()[0]
        if previous is not None and end <= previous:
            return False
        fence = dict(fence, confirmed=self.confirmed.pop((run,end),{}))
        card = self.reconstruct(run,end,fence,generated)
        markets = card["markets"]

        def eligible(m):
            return markets[m]["net"] if markets[m]["side"] is not None else None

        with publication(self.path,writing=True):
            with self.c:
                if previous is not None and end-previous > MINUTE:
                    self.c.execute("INSERT INTO interruptions VALUES(?,?,?,?)",
                                   (VERSION,previous+MINUTE,end-MINUTE,generated))
                self.c.execute("INSERT INTO cards VALUES(?,?,?,?,NULL,?,?,?,?,?,?)",
                               (VERSION,end,run,generated,card["result"],eligible("perp"),eligible("spot"),
                                card["compare"],encode(card),encode(fence)))
            # visible means durable content commit; readers cannot sample the transition.
            self.last_visible = None
            visible = self.clock()
            if visible >= generated:
                with self.c:
                    changed=self.c.execute("UPDATE cards SET visible=? WHERE version=? AND end=? AND visible IS NULL",
                                   (visible,VERSION,end))
                if changed.rowcount==1:
                    self.last_visible=(end,visible)
        return True


class Review:
    """Producer methods run on the recorder loop; SQLite and disk checks run on one worker."""
    def __init__(self, path, start, size=48):
        self.path, self.start = path, start
        self.run = uuid.uuid4().hex
        self.queue = Queue(maxsize=size)
        self.stopping = Event()
        self.worker = Thread(target=self._work, name="btc-minute-review", daemon=True)
        self.counts = Counter()
        self.pending = {}
        self.depth = {}
        self.raw_bytes = 0
        self.fault = None
        self.last_card = None
        self.trusted_at = None
        self.resumed = False
        self.next_end = ((start-GRACE+MINUTE-1)//MINUTE)*MINUTE

    def health(self):
        from .capacity_status import review_health
        return review_health(self)

    def _send(self, task):
        try:
            self.queue.put_nowait((self.raw_bytes,task))
            return True
        except Full:
            self.fault = "queue_full"
            return False

    def offer(self, market, kind, end, received, rows, parent=None):
        channel = market+"_"+kind
        self.counts[channel] += 1
        seq = self.counts[channel]
        # A page always ends at its newest candle. All three older rows are already
        # outside their live cutoffs, but are retained in the journal for later audits.
        tracked = self.next_end <= end <= self.next_end+MINUTE and received <= end+GRACE
        if tracked:
            messages = self.pending.setdefault(end, {})
            expected, drops = messages.setdefault(channel, ([],[]))
            if len(expected) >= 32:
                if not drops:
                    drops.append(seq)
                return seq
            expected.append(seq)
        sent = self._send(("archive",self.run,channel,seq,end,received,parent,rows))
        if not sent and tracked:
            drops.append(seq)
        return seq

    def second(self, t, sampled, ready, generation, update_id):
        # The existing seconds table is immutable. Record commit visibility, not a copy
        # of the book. A missing marker cannot be used to reconstruct an as-of sample.
        end = t//MINUTE*MINUTE+MINUTE
        if self.next_end <= end <= self.next_end+MINUTE and t <= sampled <= ready:
            self.depth.setdefault(end, {})[t] = [sampled,ready,generation,update_id]

    def finish(self, end, at, healthy):
        channels = self.pending.pop(end,{})
        delivery = {name:channels.get(name,([],[]))[0] for name in CHANNELS}
        lost = {name:drops for name,(_,drops) in channels.items() if drops}
        reason = ("clock" if not healthy or (self.resumed and self.start > end-MINUTE)
                  else "startup" if self.start > end-MINUTE else None)
        fence = dict(at=at, started=self.start, reason=reason, expected=delivery, dropped=lost,
                     depth=self.depth.pop(end,{}))
        self._send(("freeze",self.run,end,fence))
        self.next_end = end+MINUTE

    def advance(self, at, healthy):
        """Never advance the DB cursor or arm a long sleep from an untrusted wall clock."""
        if not healthy or (self.trusted_at is not None and at < self.trusted_at):
            if self.trusted_at is not None:
                self.resumed = True
            self.trusted_at = None
            self.pending.clear()
            self.depth.clear()
            return 1
        if self.trusted_at is None:
            self.start = at
            self.next_end = ((at-GRACE+MINUTE-1)//MINUTE)*MINUTE
        self.trusted_at = at
        if at > self.next_end+GRACE:
            end = (at-GRACE-1)//MINUTE*MINUTE
            if end > self.next_end:
                self.pending.clear()
                self.depth.clear()
                self.next_end = end
            self.finish(end,at,True)
        return max(.01,min(1,(self.next_end+GRACE+1-at)/1000))

    async def schedule(self, capture):
        while True:
            at = now_ms()
            delay = self.advance(at,capture.minute_healthy(at))
            await asyncio.sleep(delay)

    def _work(self):
        store = None
        try:
            while not self.stopping.is_set() or not self.queue.empty():
                try:
                    raw, task = self.queue.get(timeout=.2)
                except Empty:
                    continue
                try:
                    if not capacity(self.path,raw):
                        raise OverflowError("reserve")
                    if store is None:
                        store = ReviewStore(self.path)
                    method, *args = task
                    if method == "archive":
                        store.archive(*args)
                    else:
                        if store.freeze(*args):
                            self.last_card=store.last_visible
                    self.fault = None
                except Exception as exc:
                    reason = type(exc).__name__
                    if self.fault != reason:
                        logging.warning("review write unavailable: %s",reason)
                    self.fault = reason
                    if store:
                        store.close()
                        store = None
                finally:
                    self.queue.task_done()
        finally:
            if store:
                store.close()

    async def shutdown(self):
        self.stopping.set()
        if self.worker.is_alive():
            await asyncio.to_thread(self.worker.join, 5)
