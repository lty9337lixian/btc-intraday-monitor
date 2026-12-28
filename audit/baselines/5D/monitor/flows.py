"""Read-only BTC order flow analysis. No decision engine imports this module."""
import asyncio
import sqlite3
import time
import zlib
from contextlib import closing
from decimal import Decimal

from aiohttp import web
from .feed import STEP, floor_bar, now_ms
from .market import MINUTE, DAY
from .storage import DATA, DB, encode, observed_number
from .quadrant import quadrants
from .quality import _pages, summary
from .tape import MARKETS, Tape, exclusion_bound, exclusion_conflict, replay_block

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


def _prefix(conn, upper, cutoff):
    """Freeze the two markets and the non-book journal in a single short snapshot."""
    if upper is not None and (type(upper) is not int or upper < 0):
        raise ValueError("invalid tape prefix")
    own_read = not conn.in_transaction
    if own_read:
        conn.execute("BEGIN")
    try:
        # The market predicate uses the small partial index on unpublished blocks.
        last, pending = conn.execute(
            "SELECT (SELECT max(id) FROM blocks), "
            "(SELECT min(id) FROM blocks WHERE market IN (?,?) AND ready IS NULL)", MARKETS
        ).fetchone()
        try:
            exclusions = exclusion_bound(conn, cutoff)
        except (OSError, ValueError, TypeError, sqlite3.Error):
            exclusions = None  # Spot is independent of the perpetual journal.
    finally:
        if own_read:
            conn.rollback()
    high = pending-1 if pending is not None else last or 0
    return (high if upper is None else min(high, upper)), exclusions


def minute(tape, market, end, asof, *, upper=None):
    """Trade-time window [end-1m,end). Prove both edges and all IDs, including jumps."""
    if market not in MARKETS or end % MINUTE or end > asof:
        raise ValueError("invalid tick interval")
    upper, exclusions = _prefix(tape.conn, upper, asof)
    return _minute(tape.conn, market, end, asof, upper, exclusions)


def _minute(conn, market, end, asof, upper, exclusions):
    if market == "perp" and exclusions is None:
        return {"reason":"unconfirmed"}
    if not upper:
        return {"reason":"waiting"}
    lo = end-MINUTE
    query = "SELECT id FROM blocks WHERE market=? AND id<=? AND max(received,ready)<=? AND "
    before = conn.execute(query+"last_ms<? ORDER BY last_ms DESC,id DESC LIMIT 1",
                          (market, upper, asof, lo)).fetchone()
    after = conn.execute(query+"last_ms>=? ORDER BY last_ms,id LIMIT 1",
                         (market, upper, asof, end)).fetchone()
    if not after:
        return {"reason":"waiting"}

    def decoded():
        # The left boundary may be inside the first block. _pages releases its cursor
        # before decoding and rejects any intervening unpublished or over-budget block.
        for block in _pages(conn, market, before[0] if before else 0, after[0], asof):
            yield from replay_block(block[1:8])

    prior = left = last_stamp = None
    buy, sell = Decimal(0), Decimal(0)
    buy_qty, sell_qty = Decimal(0), Decimal(0)
    n = 0
    for ident, stamp, price, qty, reported, maker, rpi in decoded():
        if last_stamp is not None and (stamp < last_stamp or ident <= prior):
            raise ValueError("cross-block sequence")
        last_stamp = stamp
        if stamp < lo:
            prior = left = ident
            continue
        if prior is None:
            return {"reason":"partial"}
        if ident != prior+1:
            return {"reason":"gap"}
        if stamp > asof:
            return {"reason":"waiting"}
        if stamp >= end:
            if market == "perp":
                try:
                    if exclusion_conflict(conn, left, ident, asof, exclusions):
                        return {"reason":"excluded"}
                except (ValueError, TypeError, sqlite3.Error):
                    return {"reason":"unconfirmed"}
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


def _holes(conn, market, cutoff, upper):
    """Count only holes whose right anchor belongs to the same published prefix."""
    if not upper:
        return 0
    # Page over the small holes index. Looking for an old prefix in last_id order
    # would scan all newer trade blocks when replaying an earlier cutoff.
    last = conn.execute("SELECT max(lo) FROM holes WHERE market=?", (market,)).fetchone()[0]
    if last is None:
        return 0
    total = cursor = 0
    while cursor < last:
        # Page by the (market, lo) primary key, including old holes in the page limit.
        rows = conn.execute("""
            SELECT h.lo, CASE WHEN h.noticed>? AND h.noticed<=?
              AND EXISTS (SELECT 1 FROM blocks b WHERE b.market=h.market AND b.id<=?
                AND b.last_id=(SELECT min(x.last_id) FROM blocks x
                               WHERE x.market=h.market AND x.last_id>h.hi)
                AND b.first_id<=h.hi+1 AND b.received=h.noticed
                AND max(b.received,b.ready)<=?) THEN h.hi-h.lo+1 ELSE 0 END
            FROM holes h WHERE h.market=? AND h.lo>? AND h.lo<=? ORDER BY h.lo LIMIT 256
            """, (cutoff-DAY, cutoff, upper, cutoff, market, cursor, last)).fetchall()
        if not rows:
            break
        total += sum(n for _,n in rows)
        cursor = rows[-1][0]
    return total


def tick_summary(path, cutoff, statuses, *, upper=None):
    end = cutoff//MINUTE*MINUTE
    result = {"end":end}
    if not (path/"trades.sqlite").is_file():
        return result
    with closing(Tape(path, True)) as tape:
        tape.conn.execute("PRAGMA busy_timeout=60")
        tape.conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 512*1024)
        upper, exclusions = _prefix(tape.conn, upper, cutoff)
        for market in MARKETS:
            deadline = time.monotonic()+3
            tape.conn.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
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
                flow = _minute(tape.conn, market, end, cutoff, upper, exclusions)
                holes = _holes(tape.conn, market, cutoff, upper)
            except (ValueError, sqlite3.Error, TypeError, IndexError, ArithmeticError, zlib.error):
                flow, holes = {"reason":"invalid"}, None
            review=summary(statuses,market,end,cutoff)
            # Preserve the original minute review verbatim, even if a later
            # classification invalidates the detail we could display now.
            if review and review["latest"] and flow["reason"] not in ("excluded","unconfirmed"):
                if review["latest"]["state"]=="different":
                    flow={"reason":"mismatch"}
                elif review["latest"]["state"]=="invalid":
                    flow={"reason":"invalid"}
                elif review["latest"]["state"]=="jump_equal":
                    flow={"reason":"gap"}
            at, event = status.get("published"), status.get("event")
            lag = at-event if at is not None and event is not None and event <= at <= cutoff else None
            result[market] = {"state": state, "event":event, "holes":holes, "review":review,
                              "origin":status.get("origin"), "lag":lag, "backlog":status.get("backlog"),
                              "repaired":status.get("repaired"), "rejected":status.get("rejected"),
                              "partial":status.get("partial"),
                              "flow": flow, "bytes":status.get("bytes"),"cap":status.get("cap")}
    return result


def analysis(directory, minutes, clock=now_ms, *, require_tape_proof=False):
    with closing(DB(directory, True)) as db:
        db.conn.execute("BEGIN")
        statuses = db.status()
        now = clock()
        end = floor_bar(now)
        data = {"asof": now, "end": end, "minutes": minutes, "version":"flow-v1"}
        data["cvd"] = {m:cvd(db, m, end, minutes, now) for m in MARKETS}
        data["quadrant"] = quadrants(db, end, minutes, now)
    try:
        upper = None
        if require_tape_proof:
            from .publication import tape_bound
            upper = tape_bound(directory, now)
            if upper is None:
                raise ValueError("missing publication proof")
        data["ticks"] = tick_summary(directory, now, statuses, upper=upper)
    except (OSError, sqlite3.Error, ValueError):
        data["ticks"] = {"end":now//MINUTE*MINUTE, "error":True}
    return data


def add_routes(app, path):
    lock = asyncio.Lock()
    cache = {}
    require_tape_proof = path.resolve() == DATA.resolve()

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
                data = await asyncio.to_thread(analysis, path, int(raw),
                                               require_tape_proof=require_tape_proof)
                response = encode(data)
                cache[raw] = (data["asof"],response)
        result = web.Response(text=response, content_type="application/json",headers={"Vary":"Accept-Encoding"})
        result.enable_compression()
        return result
    app.router.add_get("/api/flow",handler)
