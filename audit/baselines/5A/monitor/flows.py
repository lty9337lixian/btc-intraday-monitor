"""Read-only BTC order flow analysis. No decision engine imports this module."""
import asyncio
import sqlite3
import zlib
from contextlib import closing
from decimal import Decimal

from aiohttp import web
from .feed import STEP, floor_bar, now_ms
from .market import MINUTE, DAY
from .storage import DB, encode, observed_number
from .quadrant import quadrants
from .quality import summary
from .tape import FIELDS, MARKETS, Tape, replay_block

RANGES = (15, 60, 240, 1440)


def cvd(db, market, end, minutes, asof):
    """Cumulative *quote* delta. A missing candle breaks the whole prefix after it."""
    if market not in MARKETS or minutes not in RANGES or end % STEP or end > asof:
        raise ValueError("invalid CVD window")
    lo = end - minutes*MINUTE
    bars = db.bar_rows(market, lo+STEP, end, asof)
    balance = Decimal(0)
    points = [0]
    missing = []
    for t in range(lo+STEP, end+1, STEP):
        row = bars.get(t)
        quote, buy = map(observed_number, row[4:6]) if row else (None,None)
        if quote is None or buy is None or not 0 <= buy <= quote:
            missing.append(t)
        if not missing:
            balance += 2*buy-quote
        points.append(None if missing else float(balance))
    return {"points": points, "missing": missing,
            "value": None if missing else str(balance)}


def minute(tape, market, end, asof):
    """Trade-time window [end-1m,end). Prove both edges and all IDs, including jumps."""
    if market not in MARKETS or end % MINUTE or end > asof:
        raise ValueError("invalid tick interval")
    lo = end-MINUTE
    query = f"SELECT {FIELDS} FROM blocks WHERE market=? AND max(received,ready)<=? AND "
    conn = tape.conn
    before = conn.execute(query+"last_ms<? ORDER BY last_ms DESC,id DESC LIMIT 1",
                          (market, asof, lo)).fetchone()
    middle = conn.execute(query+"last_ms>=? AND last_ms<? ORDER BY last_ms,id",
                          (market, asof, lo, end))
    after = conn.execute(query+"last_ms>=? ORDER BY last_ms,id LIMIT 1",
                         (market, asof, end)).fetchone()
    if not after:
        return {"reason":"waiting"}
    def decoded():
        if before:
            yield from replay_block(before)
        for block in middle:
            yield from replay_block(block)
        yield from replay_block(after)
    prior = None
    buy, sell = Decimal(0), Decimal(0)
    buy_qty, sell_qty = Decimal(0), Decimal(0)
    n = 0
    for ident, stamp, price, qty, reported, maker, rpi in decoded():
        if stamp < lo:
            prior = ident
            continue
        if prior is None:
            return {"reason":"partial"}
        if ident != prior+1:
            return {"reason":"gap"}
        if stamp > asof:
            return {"reason":"waiting"}
        if stamp >= end:
            return {"reason":None, "count":n, "buy":str(buy), "sell":str(sell),
                    "delta":str(buy-sell), "btc":str(buy_qty-sell_qty)}
        # A buyer who made the resting order was hit by an aggressive seller.
        base = Decimal(qty)
        value = Decimal(price)*base
        if maker:
            sell += value
            sell_qty += base
        else:
            buy += value
            buy_qty += base
        prior = ident
        n += 1
    return {"reason":"waiting"}


def tick_summary(path, cutoff, statuses):
    end = cutoff//MINUTE*MINUTE
    result = {"end":end}
    if not (path/"trades.sqlite").is_file():
        return result
    with closing(Tape(path, True)) as tape:
        tape.conn.execute("BEGIN")
        for market in MARKETS:
            status = statuses.get("ticks_"+market, {})
            if status.get("at", 0) > cutoff:
                status = {}
            state = status.get("state", "waiting")
            run, clock = statuses.get("run", {}), statuses.get("clock", {})
            if state == "ok" and (not 0 <= cutoff-status.get("at",0) <= 15000
                                  or not -1000 <= cutoff-status.get("event",0) <= 15000
                                  or run.get("state") != "active" or not 0 <= cutoff-run.get("at",0) <= 12000
                                  or clock.get("state") != "ok" or not 0 <= cutoff-clock.get("at",0) <= 150000):
                state = "stale"
            try:
                flow = minute(tape, market, end, cutoff)
                holes = tape.conn.execute("""
                    SELECT coalesce(sum(h.hi-h.lo+1),0) FROM holes h
                    WHERE h.market=? AND h.noticed>? AND h.noticed<=?
                    AND EXISTS (SELECT 1 FROM blocks b WHERE b.market=h.market
                        AND b.last_id=(SELECT min(x.last_id) FROM blocks x
                                      WHERE x.market=h.market AND x.last_id>h.hi)
                        AND b.first_id<=h.hi+1 AND b.received=h.noticed
                        AND max(b.received,b.ready)<=?)""", (market, cutoff-DAY, cutoff, cutoff)).fetchone()[0]
            except (ValueError, sqlite3.Error, TypeError, IndexError, ArithmeticError, zlib.error):
                flow, holes = {"reason":"invalid"}, None
            review=summary(statuses,market,end,cutoff)
            if review and review["latest"]:
                if review["latest"]["state"]=="different":
                    flow={"reason":"mismatch"}
                elif review["latest"]["state"]=="invalid":
                    flow={"reason":"invalid"}
            at, event = status.get("published"), status.get("event")
            lag = at-event if at is not None and event is not None and event <= at <= cutoff else None
            result[market] = {"state": state, "event":event, "holes":holes, "review":review,
                              "origin":status.get("origin"), "lag":lag, "backlog":status.get("backlog"),
                              "repaired":status.get("repaired"), "rejected":status.get("rejected"),
                              "partial":status.get("partial"),
                              "flow": flow, "bytes":status.get("bytes"),"cap":status.get("cap")}
    return result


def analysis(directory, minutes, clock=now_ms):
    with closing(DB(directory, True)) as db:
        db.conn.execute("BEGIN")
        statuses = db.status()
        now = clock()
        end = floor_bar(now)
        data = {"asof": now, "end": end, "minutes": minutes, "version":"flow-v1"}
        data["cvd"] = {m:cvd(db, m, end, minutes, now) for m in MARKETS}
        data["quadrant"] = quadrants(db, end, minutes, now)
    try:
        data["ticks"] = tick_summary(directory, now, statuses)
    except (OSError, sqlite3.Error, ValueError):
        data["ticks"] = {"end":now//MINUTE*MINUTE, "error":True}
    return data


def add_routes(app, path):
    lock = asyncio.Lock()
    cache = {}

    async def handler(request):
        raw = request.query.get("minutes", "60")
        if raw not in {str(m) for m in RANGES}:
            raise web.HTTPBadRequest(text="invalid duration")
        if not (path/"record.sqlite").exists():
            raise web.HTTPServiceUnavailable(text="waiting")
        async with lock:
            stamp, response = cache.get(raw, (0,None))
            now = now_ms()
            if (not response or not 0 <= now-stamp < 8000 or now//MINUTE != stamp//MINUTE):
                data = await asyncio.to_thread(analysis, path, int(raw))
                response = encode(data)
                cache[raw] = (data["asof"],response)
        result = web.Response(text=response, content_type="application/json",headers={"Vary":"Accept-Encoding"})
        result.enable_compression()
        return result
    app.router.add_get("/api/flow",handler)
