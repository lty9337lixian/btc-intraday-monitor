"""One ordered writer per market. A push is an individual trade, never an aggregate."""
import asyncio
import json
import threading
import time

from aiohttp import ClientError, WSMsgType

from .feed import Public, SYMBOL, now_ms
from .clock_buffer import retained, timed, fresh_count, rejected_ids
from .tape import MARKETS, Paused, integer, normalize, same_trade, poll_delay

QUEUE_LIMIT = 20000
BATCH_LIMIT = 1000
FLUSH_SECONDS = .60
HISTORY_LIMIT = 12000  # Includes both anchors. Never scan an unbounded offline period.
NETWORK_ERRORS = (ClientError, RuntimeError, TimeoutError, OSError)
BAD_DATA = (ValueError, TypeError, KeyError, IndexError, ArithmeticError)
NON_BOOK = ("NA", "ADL", "INSURANCE_FUND")


# Only the in-process recorder registers these queues. The replay worker reads
# a small snapshot under a lock and never operates on an asyncio.Queue itself.
_active = {}
_lock = threading.Lock()


class _LiveQueue(asyncio.Queue):
    def __init__(self):
        super().__init__(maxsize=QUEUE_LIMIT)
        self.unread = self.requests = 0
        self.last_frame = self.last_good = self.processing = None

    def put_nowait(self, item):
        super().put_nowait(item)
        with _lock:
            self.unread = self.qsize()
            self.last_frame = time.monotonic()

    def get_nowait(self):
        item = super().get_nowait()
        with _lock:
            self.unread = self.qsize()
        return item

    def lost(self):
        with _lock:
            self.last_frame = self.last_good = None

    def published(self, state):
        with _lock:
            self.last_good = time.monotonic() if state == "ok" else None

    def processing_batch(self, started):
        with _lock:
            self.processing = time.monotonic() if started else None


def replay_pressure():
    """False only for two fresh, drained lanes. Unknown is not permission to replay."""
    with _lock:
        now = time.monotonic()
        lanes = [_active.get(m) for m in MARKETS]
        if any(q is None or q.last_frame is None or now-q.last_frame > 10
               or q.last_good is None or now-q.last_good > 15 for q in lanes):
            return None
        return any(q.unread > 0 or q.requests > 0 or
                   (q.processing is not None and now-q.processing > FLUSH_SECONDS) for q in lanes)


def raw_fill(market, event, received):
    """Reject wrong channels/symbols. Do not invent quoteQty, RPI flags or zero trades."""
    if (market not in MARKETS or not isinstance(event, dict) or event.get("e") != "trade"
            or event.get("s") != SYMBOL or integer(event["E"]) > received+1000
            or integer(event["T"]) > received+1000 or type(event["m"]) is not bool):
        raise ValueError("invalid trade envelope")
    key = integer(event["t"])
    if market == "perp" and event.get("X") != "MARKET":
        if event.get("X") in NON_BOOK:
            return None  # Exclude non-book events. Never waive the original ID continuity test.
        raise ValueError("unknown futures trade type")
    row = dict(id=key, time=event["T"], price=event["p"], qty=event["q"],
               isBuyerMaker=event["m"])
    if "isRPITrade" in event:
        row["isRPITrade"] = event["isRPITrade"]
    normalize(row, received, stream=True)
    return row


def decode_batch(market, frames, details=False, receipts=False):
    """Parse off the event loop. One bad frame cannot throw away its neighbours."""
    unique = {}
    excluded = {}
    errors = 0
    for text, received in frames:
        try:
            event = json.loads(text)
            row = raw_fill(market, event, received)
            if row is None:
                excluded.setdefault(event["t"], (event["X"], event["T"], received))
                continue
            key = row["id"]
            if key in unique:
                if not same_trade(normalize(unique[key], received, stream=True),
                                  normalize(row, received, stream=True)):
                    unique[key] = None  # Conflicting duplicates require independent evidence.
                    errors += 1
            else:
                if receipts:
                    row["_received"]=received
                unique[key] = row
        except BAD_DATA:
            errors += 1
    # A MARKET frame cannot override an explicit non-book type in either order.
    errors += len(unique.keys() & excluded.keys())
    rows = [unique[k] for k in sorted(unique) if unique[k] and k not in excluded]
    return rows, excluded if details else set(excluded), errors


def validate_recent(rows, received):
    if not isinstance(rows,list) or not 1 <= len(rows) <= 1000:
        raise ValueError("invalid recent page")
    items = [normalize(row,received) for row in rows]
    if any(a[0]>=b[0] or a[1]>b[1] for a,b in zip(items,items[1:])):
        raise ValueError("invalid recent order")


async def read_socket(api, market, queue, db):
    """Keep draining the socket while the consumer checks a gap or commits a block."""
    name = "ticks_"+market
    failures = 0
    while True:
        started = time.monotonic()
        try:
            async with api.socket(name) as sock:
                while True:
                    message = await sock.receive(timeout=10)
                    if message.type != WSMsgType.TEXT:
                        raise ConnectionError("trade stream closed")
                    await queue.put((message.data, now_ms()))
        except NETWORK_ERRORS as exc:
            if isinstance(queue, _LiveQueue):
                queue.lost()
            db.issue(name, "ws_reconnect:"+type(exc).__name__)
            failures = 1 if time.monotonic()-started > 60 else min(5, failures+1)
            await asyncio.sleep(min(30, 2**(failures-1)))


async def batch(queue, idle):
    try:
        async with asyncio.timeout(idle):
            first = await queue.get()
    except TimeoutError:
        return []
    rows = [first]
    try:
        async with asyncio.timeout(FLUSH_SECONDS):
            while len(rows) < BATCH_LIMIT:
                rows.append(await queue.get())
    except TimeoutError:
        pass
    return rows


async def history_pages(api, left, right):
    """Spot history has a public fromId. Request both ends and validate before writing."""
    if not 3 <= right-left+1 <= HISTORY_LIMIT:
        raise ValueError("outside live repair budget")
    rows = []
    while left+len(rows) <= right:
        cursor = left+len(rows)
        size = min(1000, right-cursor+1)
        if rows:
            await asyncio.sleep(.18)
        page = await api.get("spot", "historicalTrades", fromId=cursor, limit=size)
        if (not isinstance(page, list) or len(page) != size or
                any(integer(r["id"]) != cursor+i for i,r in enumerate(page))):
            raise ValueError("invalid historical trade page")
        rows.extend(page)
    return rows


def recent_prefix(page, right, received):
    """Use only a verified prefix. A newer REST tail must not overtake queued pushes."""
    if not isinstance(page, list) or not 1 <= len(page) <= 1000:
        raise ValueError("bad recent page")
    previous = 0
    last_ms = 0
    for index,row in enumerate(page):
        item = normalize(row, received)
        key = item[0]
        if key <= previous or item[1] < last_ms:
            raise ValueError("recent trade order")
        last_ms = item[1]
        if key == right["id"]:
            if not same_trade(item, normalize(right, received, stream=True)):
                raise ValueError("right boundary mismatch")
            return page[:index]
        previous = key
    raise ValueError("missing right boundary")


class Lane:
    def __init__(self, db, market, pool, writer, api):
        self.db, self.market, self.pool, self.writer, self.api = db, market, pool, writer, api
        self.name = "ticks_"+market
        self.first = True
        self.repaired = self.partial = self.excluded = self.rejected = 0
        self.recent = self.history = None
        self.rest_after = 0.
        self.live = None
        self.batch_excluded = set()

    async def worker(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(self.pool, fn, *args)

    async def request(self, seconds, fn, *args, **params):
        queue = self.live
        if queue is not None:
            with _lock:
                queue.requests += 1
        try:
            async with asyncio.timeout(seconds):
                return await fn(*args, **params)
        finally:
            if queue is not None:
                with _lock:
                    queue.requests -= 1

    async def permit(self, rows, received, excluded=()):
        """Apply the same durable exclusion list to pushes, repairs and idle polls."""
        if self.market != "perp":
            return rows, set()
        events = (dict(excluded) if isinstance(excluded, dict) else
                  {key:("excluded", None, received) for key in excluded})
        for row in rows:
            # Standard recent-trade rows do not carry X. Never let an explicit
            # non-book classification override or evade the stored evidence.
            if row.get("X", "MARKET") != "MARKET":
                if row["X"] not in NON_BOOK:
                    raise ValueError("unknown futures trade type")
                events.setdefault(row["id"], (row["X"], row["time"], received))
        if events:
            late = await self.worker(self.writer.exclude_perp, events)
            ledger=getattr(self,"ws_seen",None)
            self.excluded += len(events) if ledger is None else len(events.keys()-ledger)
            if ledger is not None:
                ledger.update(events)
            self.batch_excluded.update(events)
            if late:
                self.rejected += len(late)
                self.db.issue(self.name, f"late_exclusion:{late[0]}:{len(late)}")
        blocked = await self.worker(self.writer.excluded_perp, rows) if rows else set()
        if blocked:
            rejected_ids(self,"excluded_conflict",blocked)
            rows = [row for row in rows if row["id"] not in blocked]
        return rows, blocked | events.keys()

    async def write(self, rows, received, origin):
        # A bridge can itself disclose a non-book ID that was still waiting
        # in the rest of this batch. It must not slip through the final write.
        if self.market == "perp" and self.batch_excluded:
            conflicts = self.batch_excluded.intersection(r["id"] for r in rows)
            if conflicts:
                rejected_ids(self,"excluded_conflict",conflicts)
                rows = [r for r in rows if r["id"] not in conflicts]
        result = await self.worker(self.writer.write, self.market, rows, received, self.first, origin)
        self.first = False
        if result["gap"]:
            self.db.issue(self.name, "id_gap:"+str(result["gap"]))
        return result

    async def repair(self, left, right, upper=None):
        # Do not let a burst of gaps, endpoint errors or an IP cooldown starve the push queue.
        if self.market=="perp" and right["id"]-left+1>1000:
            self.db.issue(self.name, "gap_over_recent_page:"+str(right["id"]-left-1))
        now = time.monotonic()
        historical = self.market=="spot" and right["id"]-left+1 <= HISTORY_LIMIT
        if (self.history if historical else self.recent) is None:
            if now < max(self.rest_after, Public.blocked_until.get(self.market, 0)):
                return
            self.rest_after = now + poll_delay(self.market, True)
        try:
            if historical:
                if self.history is None:
                    page = await self.request(4.5, history_pages, self.api, left, upper or right["id"])
                    self.history = left, page, now_ms()
                start, page, received = self.history
                rows = page[left-start:right["id"]-start+1]
                self.repaired += await self.worker(self.writer.repair_spot, rows, received, left, right)
            else:
                if self.recent is None:
                    page = await self.request(1.25, self.api.get, self.market, "trades", limit=1000)
                    received = now_ms()
                    await self.worker(validate_recent,page,received)
                    page, _ = await self.permit(page, received)
                    if not page:
                        raise ValueError("no eligible recent trades")
                    self.recent = page, received, {r["id"]:i for i,r in enumerate(page)}
                page, received, pos = self.recent
                if right["id"] not in pos:
                    raise ValueError("unavailable right anchor")
                # Include the stored left anchor in append's conflict check. If only a suffix
                # survives, never close the hole or count it as a double-anchored recovery.
                if left not in pos and page[0]["id"] <= left+1:
                    raise ValueError("missing left anchor")
                prefix = recent_prefix(page[pos.get(left,0):pos[right["id"]]+1],right,received)
                if prefix and prefix[-1]["id"] > left:
                    complete = left in pos and len(prefix) == right["id"]-left
                    result = await self.write(prefix, received, "rest_bridge" if complete else "rest_partial")
                    if complete:
                        self.repaired += result["added"]
                    else:
                        self.partial += result["added"]
        except (Paused, OverflowError):
            raise
        except (*NETWORK_ERRORS, *BAD_DATA):
            self.db.issue(self.name, "bridge_unconfirmed")

    async def process(self, rows, received, origin, excluded=()):
        # Split before interior jumps too. Only this lane advances its market's cursor.
        self.batch_excluded.clear()
        rows, excluded = await self.permit(rows, received, excluded)
        if not rows:
            return None
        if origin=="ws" and received>now_ms():
            # Check the full veto set first. Filter only after the writer trusts its clock.
            await self.worker(self.writer.prepare,self.market)
            rows,received=timed(self,rows,received,now_ms())
        prev,rows,conflicts = await self.worker(
            self.writer.screen,self.market,rows,received,origin)
        if origin=="ws":
            if received>now_ms():
                raise Paused("future_ws_receipt")
            if getattr(self,"ws_seen",None) is not None and self.ws_mark is None:
                self.ws_mark=(prev,self.repaired,self.partial)
        conflicts=fresh_count(self,"trade_conflict",conflicts)
        if conflicts:
            self.rejected += conflicts
            self.db.issue(self.name, "trade_conflict:"+str(conflicts))
        first, probes = 0, 0
        self.recent = self.history = None
        for i,row in enumerate(rows):
            ident = integer(row["id"])
            if (prev and ident > prev+1 and (probes < 2 or self.recent is not None or self.history is not None) and
                    not (ident == prev+2 and prev+1 in excluded)):
                if i > first:
                    await self.write(rows[first:i], received, origin)
                first = i
                upper = None
                if self.market=="spot" and self.history is None and ident-prev+1<=HISTORY_LIMIT:
                    upper = ident
                    for j in range(i+1,len(rows)):
                        if rows[j]["id"]-prev+1 > HISTORY_LIMIT:
                            break
                        if rows[j]["id"] > rows[j-1]["id"]+1:
                            upper = rows[j]["id"]
                await self.repair(prev, row, upper)
                probes += 1
            prev = max(prev, ident)
        return await self.write(rows[first:], received, origin)

    async def consume(self, queue):
        idle = 2.5
        last_advance = last_rest = time.monotonic()
        while True:
            if self.live is not None:
                self.live.processing_batch(False)
            frames = await batch(queue, idle)
            result = None
            if frames:
                if self.live is not None:
                    self.live.processing_batch(True)
                rows, excluded, errors = await self.worker(decode_batch, self.market, frames, True, True)
                if errors:
                    self.db.issue(self.name, "invalid_ws_frames:"+str(errors))
                self.rejected += errors
                if rows or excluded:
                    result = await retained(self, rows, max(r[1] for r in frames), excluded, queue)
                    if result and result["added"]:
                        last_advance = time.monotonic()
                idle = 2.5
            if queue.empty() and (not frames or time.monotonic()-max(last_advance,last_rest) >= 3):
                last_rest = time.monotonic()
                # If the stream resumes during the request, always drain the earlier WS rows first.
                try:
                    page = await self.request(2, self.api.get, self.market, "trades", limit=1000)
                except BAD_DATA:
                    self.rejected += 1
                    self.db.issue(self.name,"invalid_fallback")
                    continue
                except NETWORK_ERRORS:
                    self.db.put_status(self.name, {"state":"retry", "probe_origin":"poll"})
                    continue
                if not queue.empty():
                    continue
                received = now_ms()
                try:
                    await self.worker(validate_recent, page, received)
                except BAD_DATA:
                    self.rejected += 1
                    self.db.issue(self.name,"invalid_fallback")
                    continue
                if not queue.empty():
                    continue
                try:
                    result = await self.process(page, received, None)
                except Paused as exc:
                    if str(exc) != "clock":
                        raise
                    # A stale REST tail cannot overtake pushes received while waiting.
                    self.db.put_status(self.name, {"state":"clock","probe_origin":"poll"})
                    if self.live is not None:
                        self.live.published("clock")
                    await asyncio.sleep(.2)
                    continue
                if result is None:
                    continue
                if result["added"]:
                    last_advance = time.monotonic()
                idle = poll_delay(self.market, result["added"] >= 220)
            if result is None:
                continue
            result.update(repaired=self.repaired, partial=self.partial,
                          excluded=self.excluded, rejected=self.rejected,
                          backlog=queue.qsize())
            self.db.put_status(self.name, result)
            if self.live is not None:
                self.live.published(result["state"])

    async def run(self):
        await self.worker(self.writer.prepare, self.market)
        queue = self.live = _LiveQueue()
        with _lock:
            _active[self.market] = queue
        reader = asyncio.create_task(read_socket(self.api, self.market, queue, self.db))
        consumer = asyncio.create_task(self.consume(queue))
        try:
            done,_ = await asyncio.wait((reader,consumer), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            raise ConnectionError("trade lane stopped")
        finally:
            with _lock:
                if _active.get(self.market) is queue:
                    del _active[self.market]
            reader.cancel()
            consumer.cancel()
            await asyncio.gather(reader,consumer,return_exceptions=True)
            self.live = None


async def collect(db, market, pool, writer):
    async with Public() as api:
        while True:
            lane = Lane(db, market, pool, writer, api)
            try:
                await lane.run()
            except (Paused, OverflowError) as exc:
                reason = str(exc) if isinstance(exc, Paused) else "full"
                db.put_status(lane.name, await lane.worker(writer.paused, reason))
                await asyncio.sleep(2 if reason == "clock" else 60)
