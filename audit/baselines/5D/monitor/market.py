"""Supplementary context. Never read by the decision engine or its replay."""
import asyncio
import json
from decimal import Decimal

from .feed import STEP, SYMBOL, amount, floor_bar, now_ms
from .storage import encode

MINUTE = 60_000
DAY = 86_400_000
LOOKBACK = 30 * DAY
KINDS = ("oi_5m", "oi_live", "basis_5m", "funding_live", "funding_settled")


def signed_rate(s):
    r = Decimal(str(s))
    if not r.is_finite() or abs(r) > 1:
        raise ValueError("invalid funding rate")
    return str(r)


def store(db, kind, rows, source, received, clock=None):
    """Keep revisions with separate event, arrival and publication timestamps."""
    if kind not in KINDS:
        raise ValueError("bad series")
    pending = []
    with db.conn:
        for t, value, detail in rows:
            if t <= 0 or t > received + 1000:
                raise ValueError("invalid event time")
            if kind.endswith("_5m") and t % STEP:
                raise ValueError("misaligned series")
            fields = (str(value), encode(detail))
            prev = db.conn.execute(
                "SELECT value,detail,received,ready FROM market WHERE kind=? AND t=? AND ready IS NOT NULL "
                "ORDER BY id DESC LIMIT 1", (kind, t)).fetchone()
            if prev and max(prev[-2:])<=received and fields == prev[:2]:
                continue
            cur = db.conn.execute(
                "INSERT INTO market(kind,t,value,detail,source,received) VALUES (?,?,?,?,?,?)",
                (kind, t, *fields, source, received))
            pending.append(cur.lastrowid)
    if pending:
        with db.conn:
            db.conn.execute("BEGIN IMMEDIATE")
            ready = max(received, (clock or now_ms)())
            db.conn.execute("UPDATE market SET ready=? WHERE id BETWEEN ? AND ? AND ready IS NULL",
                            (ready, pending[0], pending[-1]))
        db.confirm_context("market",pending[-1],clock or now_ms,ready=ready)
    return len(pending)


def visible(db, kind, lo, hi, cutoff):
    rows = db.conn.execute(
        "SELECT t,value,detail,source,received,ready FROM market WHERE kind=? "
        "AND t BETWEEN ? AND ? AND received<=? AND ready<=? ORDER BY t,id", (kind, lo, hi, cutoff, cutoff))
    return {r[0]: r[1:] for r in rows}


def parsed(rows, kind, start, end):
    result = {}
    for row in rows:
        if row["symbol"] != SYMBOL:
            raise ValueError("unexpected contract")
        if kind == "oi_5m":
            t = int(row["timestamp"])
            if t % STEP:
                raise ValueError("misaligned OI")
            val = str(amount(row["sumOpenInterest"]))
            detail = {"usdt": str(amount(row["sumOpenInterestValue"]))}
        elif kind == "funding_settled":
            t = int(row["fundingTime"])
            val = signed_rate(row["fundingRate"])
            price = row.get("markPrice")
            detail = {"mark": str(amount(price)) if price not in ("", None) else None,
                      "type": row.get("rateType")}
        else:
            raise ValueError("unknown history series")
        if not start <= t <= end or (t in result and result[t] != (t, val, detail)):
            raise ValueError("conflicting or out-of-range sample")
        result[t] = (t, val, detail)
    return list(result.values())


def paired(spot, perp):
    """Both prices must be from exactly the same fully closed five minutes."""
    result = []
    for t in sorted(spot.keys() & perp.keys()):
        s, p = spot[t], perp[t]
        if s.t != t or p.t != t or t % STEP or not (s.c > 0 and p.c > 0):
            raise ValueError("invalid matched close")
        diff = p.c - s.c
        result.append((t, str(diff), {"spot": str(s.c), "perp": str(p.c),
                                     "bp": str(diff * 10000 / s.c)}))
    return result


def recent(db, now):
    """Sample the original, timestamped public observations. Never invent past ticks."""
    statuses = db.status()
    clock = statuses.get("clock", {})
    if clock.get("state") != "ok" or not 0 <= now-clock["at"] <= 150000:
        return False
    for key, kind, lag in (("oi", "oi_live", 90000), ("mark", "funding_live", 10000)):
        q = statuses.get(key, {})
        t = int(q.get("event", 0))
        if (q.get("state") != "ok" or not 0 <= now-q["at"] <= lag
                or not -1000 <= q["at"]-t <= lag or t > now):
            continue
        last = db.conn.execute("SELECT max(t) FROM market WHERE kind=? AND ready IS NOT NULL",
                               (kind,)).fetchone()[0]
        if last is not None and (t <= last or (key == "mark" and t//MINUTE == last//MINUTE)):
            continue
        if key == "oi":
            value, detail = str(amount(q["value"])), {}
        else:
            if q.get("rate") in ("", None):
                continue
            value = signed_rate(q["rate"])
            detail = {"mark": str(amount(q["price"])), "next": int(q["settlement"])}
            if q.get("index") is not None:
                detail["index"] = str(amount(q["index"]))
        store(db, kind, [(t, value, detail)], "ws" if key == "mark" else "rest_live", q["at"])
    end = floor_bar(now)
    closes = [db.visible(m, end-3*STEP, end, now)[0] for m in ("spot", "perp")]
    store(db, "basis_5m", paired(*closes), "closed_bars", now)
    return True


async def observe(db):
    while True:
        recent(db, now_ms())
        await asyncio.sleep(2)


async def fill_oi(db, api, end, full):
    start = end - (LOOKBACK if full else 6*STEP) + STEP
    high = end
    while high >= start:
        low = max(start, high-499*STEP)
        count = db.conn.execute("SELECT count(DISTINCT t) FROM market WHERE kind='oi_5m' "
                                "AND t BETWEEN ? AND ? AND ready IS NOT NULL", (low, high)).fetchone()[0]
        if high == end or count < (high-low)//STEP+1:
            data = await api.get("perp", "openInterestHist", period="5m", startTime=low,
                                 endTime=high, limit=500)
            rows = parsed(data, "oi_5m", low, high)
            if rows:
                store(db, "oi_5m", rows, "rest_history", now_ms())
            await asyncio.sleep(.35)
        high = low - STEP


async def fill_basis(db, api, end, full):
    # Use local closed bars first. Historical requests never publish to the decision tables.
    first = end - (LOOKBACK if full else 12*STEP)
    high = end
    while high > first:
        low = max(first, high-900*STEP)
        have = {row[0] for row in db.conn.execute(
            "SELECT t FROM market WHERE kind='basis_5m' AND t>? AND t<=? AND ready IS NOT NULL",
            (low, high))}
        missing = [t for t in range(low+STEP, high+1, STEP) if t not in have]
        if missing:
            a, b = missing[0], missing[-1]
            closes = []
            for m in ("spot", "perp"):
                local = db.visible(m, a, b, now_ms())[0]
                if any(t not in local for t in missing):
                    async for page in api.pages(m, a-STEP, b):
                        for bar in page:
                            local.setdefault(bar.t, bar)
                    await asyncio.sleep(.4)
                closes.append({t: local[t] for t in missing if t in local})
            store(db, "basis_5m", paired(*closes), "history_pair", now_ms())
        high = low
        await asyncio.sleep(.05)


async def fill_settled(db, api, end, full):
    start = end - (LOOKBACK if full else 2*DAY)
    while start <= end:
        data = await api.get("perp", "fundingRate", startTime=start, endTime=end, limit=1000)
        rows = parsed(data, "funding_settled", start, end)
        store(db, "funding_settled", rows, "rest_history", now_ms())
        if len(data) < 1000:
            break
        start = max(r[0] for r in rows)+1
        await asyncio.sleep(.35)


async def history(db, api, kind):
    # Keep API backoff isolated from the live order book and candle streams.
    job = {"oi_5m": fill_oi, "basis_5m": fill_basis, "funding_settled": fill_settled}[kind]
    last_full = 0
    while True:
        now = now_ms()
        clock = db.status().get("clock", {})
        if clock.get("state") != "ok" or not 0 <= now-clock["at"] <= 150000:
            await asyncio.sleep(2)
            continue
        end = floor_bar(now-5000)
        full = now-last_full >= 6*3600_000
        await job(db, api, end if kind != "funding_settled" else now, full)
        if full:
            last_full = now
        latest = db.conn.execute("SELECT max(t) FROM market WHERE kind=? AND ready IS NOT NULL",
                                 (kind,)).fetchone()[0]
        ok = latest is not None and latest >= (now-DAY if kind == "funding_settled" else end)
        db.put_status(kind, {"state": "ok" if ok else "pending", "latest": latest})
        # A just-closed interval may not have been published yet.
        await asyncio.sleep(max(10, (end+STEP+22000-now_ms())/1000) if ok else 45)
