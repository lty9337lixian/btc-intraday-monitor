"""Read-only presentation, always using the latest published revision at query time."""
import gzip
import json

from .feed import STEP, floor_bar, now_ms
from .market import DAY, KINDS, MINUTE, visible
from .storage import DB, encode, observed_number

WINDOWS = (1, 4, 24, 168, 720)


def totals(db, lo, hi, asof):
    return {k: {"count": n, "first": a, "last": b} for k, n, a, b in db.conn.execute(
        "SELECT kind,count(DISTINCT t),min(t),max(t) FROM market WHERE t>=? AND t<? "
        "AND received<=? AND ready<=? GROUP BY kind", (lo, hi, asof, asof))}


def depth_quality(db, now):
    end = now//1000*1000
    first, stop = db.conn.execute("SELECT min(started), (SELECT stopped FROM runs ORDER BY id DESC LIMIT 1) FROM runs").fetchone()
    if stop is not None:
        end = min(end, stop//1000*1000)
    if first is None:
        return None
    start = max(end-DAY, first//1000*1000)
    duration = (end-start)//1000
    if duration <= 0:
        return None
    good, count = db.conn.execute(
        "SELECT coalesce(sum(ok),0),count(*) FROM seconds WHERE t>=? AND t<?",
        (start, end)).fetchone()
    return {"start": start, "seconds": duration, "good": good, "missing": duration-count,
            "invalid": count-good}


def paired_view(db, cached, lo, hi, now):
    # Older history may only exist in the basis archive. A newer published close
    # on either side supersedes the corresponding archived price at query time.
    rows=db.conn.execute("SELECT t,market,c FROM bars WHERE t BETWEEN ? AND ? "
                         "AND received<=? AND ready<=? ORDER BY id", (lo,hi,now,now))
    closes={}
    for t,m,c in rows:
        closes.setdefault(t,{})[m]=c
    points=[]
    for t in sorted(cached.keys() | closes.keys()):
        pair={}
        if t in cached:
            try:
                old=json.loads(cached[t][1])
                if isinstance(old,dict):
                    pair.update(old)
            except (TypeError,ValueError):
                pass
        pair.update(closes.get(t,{}))
        s,p=(observed_number(pair.get(m)) for m in ("spot","perp"))
        if s is None or p is None or min(s,p)<=0:
            continue
        points.append([t,float(p-s),float((p-s)*10000/s),float(p),float(s)])
    return points


def chart_number(kind,value):
    v=observed_number(value)
    if v is None or (kind.startswith("oi_") and v<=0) or (kind.startswith("funding_") and abs(v)>1):
        return None
    return float(v)


def trends(db, hours, now):
    if hours not in WINDOWS:
        raise ValueError("invalid horizon")
    lo = now-hours*3600000
    result = {"now": now, "start": lo, "hours": hours, "step": STEP,
              "end": floor_bar(now), "expected": hours*12, "depth": depth_quality(db, now)}
    # Archived early trials predate background market data. Never migrate a read-only DB.
    if not db.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='market'").fetchone():
        return dict(result, **{kind: [] for kind in KINDS}, last_settlement=None, state={})
    for kind in KINDS:
        data = visible(db, kind, lo+1, now, now)
        if kind == "basis_5m":
            points = paired_view(db, data, lo+1, now, now)
        else:
            points = [[t, v] for t, row in data.items() if (v:=chart_number(kind,row[0])) is not None]
        result[kind] = points
    # Include just the last settlement outside a short range, never draw it inside the range.
    last = db.conn.execute("SELECT t,value FROM market WHERE kind='funding_settled' AND t<=? "
                           "AND received<=? AND ready<=? ORDER BY t DESC,id DESC LIMIT 1", (now, now, now)).fetchone()
    rate = chart_number("funding_settled", last[1]) if last else None
    result["last_settlement"] = [last[0], rate] if rate is not None else None
    result["state"] = {k: v["state"] for k, v in db.status().items() if k in KINDS}
    return result


def chart_view(data):
    """Transmit fewer points over SSH without hiding gaps in the underlying series."""
    step = {168: 30*MINUTE, 720: 60*MINUTE}.get(data["hours"], STEP)
    data["chart_step"] = step
    data["counts"] = {k: len(data[k]) for k in KINDS}
    data["breaks"] = {}
    del data["oi_live"]  # The raw API still provides these independently observed points.
    for name in ("basis_5m", "oi_5m", "funding_live"):
        unit = MINUTE if name == "funding_live" else STEP
        interval = step if data["hours"] > 24 else unit
        chart, breaks = [], []
        last = None
        broken = False
        for point in data[name]:
            t = (point[0]//unit)*unit
            if last is not None and t != last + unit:
                broken = True
            last = t
            if (data["end"]-t) % interval:
                continue
            if broken:
                breaks.append(point[0])
                broken = False
            if name == "basis_5m":
                chart.append([point[0], point[1], round(point[2], 6), point[3]])
            else:
                chart.append(point)
        data[name] = chart
        data["breaks"][name] = breaks
    return data


def render(directory, hours, compress, compact=False):
    db = DB(directory, True)
    try:
        db.conn.execute("BEGIN")
        data = trends(db, hours, now_ms())
    finally:
        db.close()
    if compact:
        data = chart_view(data)
    raw = encode(data).encode()
    return gzip.compress(raw, compresslevel=2) if compress else raw
