"""One ordered writer per market. A push is an individual trade, never an aggregate."""
import asyncio
import json
import time

from aiohttp import ClientError, WSMsgType

from .feed import Public, SYMBOL, now_ms
from .tape import MARKETS, Paused, integer, normalize, same_trade, poll_delay

QUEUE_LIMIT = 20000
BATCH_LIMIT = 1000
FLUSH_SECONDS = .60
HISTORY_LIMIT = 12000  # Includes both anchors. Never scan an unbounded offline period.
NETWORK_ERRORS = (ClientError, RuntimeError, TimeoutError, OSError)
BAD_DATA = (ValueError, TypeError, KeyError, IndexError, ArithmeticError)


def raw_fill(market, event, received):
    """Reject wrong channels/symbols. Do not invent quoteQty, RPI flags or zero trades."""
    if (market not in MARKETS or not isinstance(event, dict) or event.get("e") != "trade"
            or event.get("s") != SYMBOL or integer(event["E"]) > received+1000
            or integer(event["T"]) > received+1000 or type(event["m"]) is not bool):
        raise ValueError("invalid trade envelope")
    key = integer(event["t"])
    if market == "perp" and event.get("X") != "MARKET":
        if event.get("X") in ("NA", "ADL", "INSURANCE_FUND"):
            return None  # Exclude non-book events. Never waive the original ID continuity test.
        raise ValueError("unknown futures trade type")
    row = dict(id=key, time=event["T"], price=event["p"], qty=event["q"],
               isBuyerMaker=event["m"])
    if "isRPITrade" in event:
        row["isRPITrade"] = event["isRPITrade"]
    normalize(row, received, stream=True)
    return row


def decode_batch(market, frames):
    """Parse off the event loop. One bad frame cannot throw away its neighbours."""
    unique = {}
    excluded = set()
    errors = 0
    for text, received in frames:
        try:
            event = json.loads(text)
            row = raw_fill(market, event, received)
            if row is None:
                excluded.add(event["t"])
                continue
            key = row["id"]
            if key in unique:
                if not same_trade(normalize(unique[key], received, stream=True),
                                  normalize(row, received, stream=True)):
                    unique[key] = None  # Conflicting duplicates require independent evidence.
                    errors += 1
            else:
                unique[key] = row
        except BAD_DATA:
            errors += 1
    rows = [unique[k] for k in sorted(unique) if unique[k]]
    return rows, excluded, errors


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

    async def worker(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(self.pool, fn, *args)

    async def write(self, rows, received, origin):
        result = await self.worker(self.writer.write, self.market, rows, received, self.first, origin)
        self.first = False
        if result["gap"]:
            self.db.issue(self.name, "id_gap:"+str(result["gap"]))
        return result

    async def repair(self, left, right, upper=None):
        # Do not let a burst of gaps, endpoint errors or an IP cooldown starve the push queue.
        now = time.monotonic()
        historical = self.market=="spot" and right["id"]-left+1 <= HISTORY_LIMIT
        if (self.history if historical else self.recent) is None:
            if now < max(self.rest_after, Public.blocked_until.get(self.market, 0)):
                return
            self.rest_after = now + poll_delay(self.market, True)
        try:
            if historical:
                if self.history is None:
                    async with asyncio.timeout(4.5):
                        page = await history_pages(self.api, left, upper or right["id"])
                    self.history = left, page, now_ms()
                start, page, received = self.history
                rows = page[left-start:right["id"]-start+1]
                self.repaired += await self.worker(self.writer.repair_spot, rows, received, left, right)
            else:
                if self.recent is None:
                    async with asyncio.timeout(1.25):
                        page = await self.api.get(self.market, "trades", limit=1000)
                    received = now_ms()
                    await self.worker(validate_recent,page,received)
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
        prev,rows,conflicts = await self.worker(
            self.writer.screen,self.market,rows,received,origin)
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
            frames = await batch(queue, idle)
            result = None
            if frames:
                rows, excluded, errors = await self.worker(decode_batch, self.market, frames)
                if errors:
                    self.db.issue(self.name, "invalid_ws_frames:"+str(errors))
                self.excluded += len(excluded)
                self.rejected += errors
                if rows:
                    result = await self.process(rows, max(r[1] for r in frames), "ws", excluded)
                    if result["added"]:
                        last_advance = time.monotonic()
                idle = 2.5
            if not frames or time.monotonic()-max(last_advance,last_rest) >= 3:
                last_rest = time.monotonic()
                # If the stream resumes during the request, always drain the earlier WS rows first.
                try:
                    async with asyncio.timeout(2):
                        page = await self.api.get(self.market, "trades", limit=1000)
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
                result = await self.process(page, received, None)
                if result["added"]:
                    last_advance = time.monotonic()
                idle = poll_delay(self.market, result["added"] >= 220)
            if result is None:
                continue
            result.update(repaired=self.repaired, partial=self.partial,
                          excluded=self.excluded, rejected=self.rejected,
                          backlog=queue.qsize())
            self.db.put_status(self.name, result)

    async def run(self):
        await self.worker(self.writer.prepare, self.market)
        queue = asyncio.Queue(maxsize=QUEUE_LIMIT)
        reader = asyncio.create_task(read_socket(self.api, self.market, queue, self.db))
        consumer = asyncio.create_task(self.consume(queue))
        try:
            done,_ = await asyncio.wait((reader,consumer), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            raise ConnectionError("trade lane stopped")
        finally:
            reader.cancel()
            consumer.cancel()
            await asyncio.gather(reader,consumer,return_exceptions=True)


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
