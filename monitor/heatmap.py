"""Price-by-time USD-M depth. Derived in memory, never part of a trading rule."""
import asyncio
import gzip
import hashlib
import sqlite3
import zlib
import json
import re
import threading
import time
import uuid
from collections import deque
from contextlib import closing
from decimal import Decimal, ROUND_CEILING
from aiohttp import web

from .depth import Book, Gap
from .feed import now_ms
from .storage import DB, encode

SLOT = 5000
WIDTH = 5
HOUR = 3600000
PERIODS = {5: SLOT, 15: SLOT, 60: 20000}
LIMIT = 64 * 1024**2
NAME = re.compile(r"([0-9]{13})-([a-zA-Z0-9_]{1,32})\.ndjson\.gz")


def project(book, sample, archive=False):
    """Whole [lo, hi) buckets only. Two sides may share the same price band."""
    ts = sample["sampled"]
    if (not book.synced or sample.get("i10") is None or
            (sample["generation"], sample["u"], sample["received"], sample["exchange"]) !=
            (book.generation, book.last, book.received, book.exchange)
            or not 0 <= ts-book.received <= 2000 or not -1000 <= ts-book.exchange <= 2000):
        raise Gap("unmatched_sample")
    mid = Decimal(sample["mid"])
    center = int(mid//WIDTH)
    lo = max(center-30, int((book.bottom/WIDTH).to_integral_value(rounding=ROUND_CEILING)))
    hi = min(center+31, int(book.top//WIDTH))
    if not lo <= center < hi or mid != (max(book.bids)+min(book.asks))/2:
        raise Gap("uncovered_mid")
    def totals(levels):
        amounts = [Decimal(0)]*(hi-lo)
        for p, qty in levels.items():
            pos = int(p//WIDTH)-lo
            if 0 <= pos < len(amounts):
                amounts[pos] += p*qty
        return [int(round(v*100)) for v in amounts]
    return dict(at=ts, mid=float(mid), lo=lo*WIDTH, b=totals(book.bids), a=totals(book.asks),
                gen=book.generation, u=book.last, archived=archive)


def read_segment(directory, info, targets, halt=None, encountered=None):
    name, size, digest = info
    match = NAME.fullmatch(name)
    if not match or not 0 < size <= LIMIT:
        raise Gap("segment_name_or_size")
    path = directory/"depth"/name
    if path.is_symlink() or path.stat().st_size != size:
        raise Gap("segment_size")
    with path.open("rb") as src:
        if hashlib.file_digest(src, "sha256").hexdigest() != digest:
            raise Gap("segment_digest")
        src.seek(0)
        found, matched_ids = {}, set()
        with gzip.GzipFile(fileobj=src) as stream:
            header = json.loads(stream.readline(2**20))
            if (not isinstance(header, dict) or header.get("schema") != 1 or
                    not isinstance(header.get("checkpoint"), dict)):
                raise Gap("archive_schema")
            book = Book.restore(header["checkpoint"])
            if book.generation != match[2]:
                raise Gap("generation")
            def observe_current():
                sample = targets.get((book.generation, book.last))
                if sample is not None:
                    t = sample["sampled"]//1000*1000
                    matched_ids.add(t)
                    # Reproduce the entire saved second before admitting any new detail.
                    check = book.summary(sample["sampled"])
                    if check.get("i10") is not None and dict(check, sampled=sample["sampled"]) == sample:
                        found[t] = project(book, sample, True)
            # A verified same-generation expansion can itself be the sampled update.
            if book.synced:
                observe_current()
            idx = 0
            while line := stream.readline(2**20):
                idx += 1
                if halt is not None and idx % 32 == 0 and halt.wait(.018):
                    raise InterruptedError
                seq, received, event = json.loads(line)
                if (not isinstance(event, dict) or type(received) is not int or
                        idx > 60000 or seq != idx or (idx == 1 and received != int(match[1]))
                        or not book.apply(event, received)):
                    raise Gap("archive_sequence")
                observe_current()
            if not idx:
                raise Gap("empty_segment")
        if encountered is not None:
            encountered.update(matched_ids)
        return found


def recover(directory, now, halt=None):
    """Take a short SQLite read snapshot. Never decompress an open stream."""
    with closing(DB(directory, True)) as db:
        c = db.conn
        c.execute("begin")
        last = c.execute("select max(t) from seconds where t<=?", (now,)).fetchone()[0]
        if last is None:
            return {}, 0
        end = last//SLOT*SLOT
        targets = {}
        for t, body in c.execute("select t,body from seconds where t>? and t<=? and ok=1 and t%5000=0",
                                 (end-HOUR, end)):
            row = json.loads(body)
            if t <= row["sampled"] < t+1000 and row["sampled"] <= now:
                targets[(row["generation"], row["u"])] = row
        # Existing archives rotate at an hour boundary or earlier on a resync.
        files = c.execute("select name,length,sha256 from files where name>=? and name<? "
                          "order by name desc limit 129", # The updated checkpoint can be sampled before the first event in this segment.
                          (str(end-2*HOUR), str(min(now+1,end+SLOT)))).fetchall()
    kept, errors, budget = {}, int(len(files)>128), LIMIT
    encountered = set()
    generations = {g for g, _ in targets}
    for info in files[:128]:
        if halt is not None and halt.is_set():
            raise InterruptedError
        m = NAME.fullmatch(info[0])
        if m and m[2] not in generations:
            continue
        if not 0 < info[1] <= budget:
            errors += 1
            continue
        budget -= info[1]
        try:
            retained = read_segment(directory, info, targets, halt, encountered)
        except InterruptedError:
            raise
        except (OSError, EOFError, zlib.error, ValueError, ArithmeticError, TypeError,
                KeyError, IndexError, AttributeError, RecursionError):
            errors += 1
            continue
        kept.update(retained)
    # One segment may end with the same ID as a recentered checkpoint in the next.
    return kept, errors + len(encountered - kept.keys())


class Heatmap:
    def __init__(self, directory):
        self.directory = directory
        self.recent = deque(maxlen=HOUR//SLOT+2)
        self.restored = {}
        self.errors = 0
        self.phase = "pending"
        self.epoch = uuid.uuid4().hex[:16]
        self.halt = threading.Event()
        self.archive_lock = asyncio.Lock()
        self.task = None

    def observe(self, book, sample):
        # Called on the recording loop only. No file access or network on this path.
        if sample["sampled"]//1000 % 5 or sample.get("i10") is None:
            return
        try:
            self.recent.append(project(book, sample))
        except Exception:
            # A rendering failure must never terminate the capture or its other feeds.
            self.errors += 1

    async def warm(self):
        try:
            async with self.archive_lock:
                frames, errors = await asyncio.to_thread(recover, self.directory, now_ms(), self.halt)
            self.restored = frames
            self.errors += errors
            self.phase = "ready"
        except Exception:
            self.phase = "failed"
            self.errors += 1
        finally:
            self.epoch = uuid.uuid4().hex[:16]

    async def close(self, app):
        self.halt.set()
        if self.task:
            await self.task

    def install(self, app):
        lock = asyncio.Lock()
        async def handler(request):
            params = request.query
            raw = params.get("minutes", "15")
            after = params.get("after", "0")
            if (raw not in {"5","15","60"} or not re.fullmatch("[0-9]{1,13}", after)):
                raise web.HTTPBadRequest(text="invalid heatmap window")
            if not (self.directory/"record.sqlite").is_file():
                raise web.HTTPServiceUnavailable(text="waiting")
            if self.task is None:
                self.phase = "loading"
                self.task = asyncio.create_task(self.warm())
            async with lock:
                stamp = now_ms()
                frames = self.restored.copy()
                frames.update((f["at"]//1000*1000, f) for f in self.recent)
                epoch = self.epoch
                cursor = int(after) if params.get("epoch") == epoch else 0
                try:
                    data = await asyncio.to_thread(window, self.directory, stamp, int(raw),
                                                   frames, cursor, epoch, self.phase, self.errors)
                except (ValueError, OSError, sqlite3.Error, ArithmeticError, KeyError, TypeError):
                    raise web.HTTPServiceUnavailable(text="depth unavailable")
            r = web.Response(body=data, content_type="application/json", headers={"Vary":"Accept-Encoding"})
            r.enable_compression()
            return r
        app.router.add_get("/api/heatmap", handler)
        app.on_cleanup.append(self.close)


def window(directory, now, minutes, frames, after=0, epoch="", phase="ready", errors=0):
    """Only show an end snapshot when every expected second of its slot was reliable."""
    interval = PERIODS[minutes]
    with closing(DB(directory, True)) as db:
        c = db.conn
        c.execute("BEGIN")
        status = db.status()
        run, clock = status.get("run", {}), status.get("clock", {})
        in_budget = ((run.get("continuous") is True and run.get("end") is None)
                     or now < (run.get("end") or 0))
        active = (run.get("state") == "active" and in_budget and 0 <= now-run["at"] < 12000)
        book = status.get("book", {})
        endpoint = c.execute("select t,ok,body from seconds where t<=? order by t desc limit 1",
                             (now,)).fetchone()
        last = endpoint[0] if endpoint else None
        current = json.loads(endpoint[2]) if endpoint and endpoint[1] else {}
        fresh = (active and clock.get("state") == "ok" and 0 <= now-clock["at"] < 150000
                 and book.get("state") == "ok" and 0 <= now-book["at"] < 12000
                 and current.get("i10") is not None and bool(current.get("generation"))
                 and current["generation"] == book.get("generation")
                 and last <= current["sampled"] < last+1000 and current["sampled"] <= now
                 and 0 <= now-current["received"] < 2000 and -1000 <= now-current["exchange"] < 2000)
        edge = now-1000 if active or last is None else last
        end = edge//interval*interval
        start = end-minutes*60000
        partial = bool(after and start < after <= end and after%interval == 0)
        since = after if partial else start
        rows = c.execute("select t,ok,body from seconds where t>? and t<=? order by t",
                         (since, end)).fetchall()
    by_time = {t:json.loads(body) for t,ok,body in rows if ok}
    result = []
    for t in range(since+interval, end+1, interval):
        frame, sample = frames.get(t), by_time.get(t)
        if not frame or not sample or frame["at"] > now or (
                frame["at"], frame["gen"], frame["u"]) != (
                sample.get("sampled"), sample.get("generation"), sample.get("u")):
            result.append(None)
            continue
        if any(by_time.get(s, {}).get("generation") != frame["gen"]
               for s in range(t-interval+1000, t+1, 1000)):
            result.append(None)
            continue
        result.append(frame)
    return encode(dict(version=1, asof=now, end=end, step=interval, minutes=minutes, width=WIDTH,
                       live=bool(fresh), generation=book.get("generation") if fresh else None,
                       phase=phase, errors=errors,
                       epoch=epoch, after=since if partial else None, columns=result)).encode()
