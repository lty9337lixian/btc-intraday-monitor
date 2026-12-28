"""Descriptive OI quadrants. Only matched, published observation times are comparable."""
from .storage import observed_number

from .feed import STEP
from .market import DAY, MINUTE

NAMES = ("up_more", "up_less", "down_more", "down_less", "flat", "missing")


def paired_points(db, start, end, cadence, asof):
    result = {}
    for sql, binding, key in (
        ("SELECT t,c,max(received,ready) FROM bars WHERE market=?", "perp", "price"),
        ("SELECT t,value,max(received,ready) FROM market WHERE kind=?", "oi_5m", "oi"),
    ):
        if key == "oi" and not db.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='market'").fetchone():
            continue  # Early local trials have no historical OI series.
        # Use the last published revision. Both raw series stay independent.
        rows = db.conn.execute(
            sql+" AND t BETWEEN ? AND ? AND received<=? AND ready<=? AND (?-t)%?=0 ORDER BY t,id",
            (binding, start, end, asof, asof, end, cadence))
        for t, value, ready in rows:
            parsed = observed_number(value)
            result.setdefault(t, {})[key] = None if parsed is None else (parsed, ready)
    return result


def classify(a, b):
    missing = []
    for name, row in (("start", a), ("end", b)):
        for field in ("price","oi"):
            item = row.get(field)
            if not item or not item[0].is_finite() or item[0] <= 0:
                missing.append(name+"_"+field)
    if missing:
        return {"kind":"missing", "missing":missing}
    p, q = a["price"][0], b["price"][0]
    i, j = a["oi"][0], b["oi"][0]
    kind = ("flat" if p==q or i==j else
            ("up" if q>p else "down")+("_more" if j>i else "_less"))
    return {"kind":kind, "price":[str(p),str(q)], "oi":[str(i),str(j)],
            "price_change":float((q-p)/p), "oi_change":float((j-i)/i),
            "ready":max(x[f][1] for x in (a,b) for f in ("price","oi"))}


def quadrants(db, end, minutes, asof):
    if minutes not in (15,60,240,1440) or end % STEP or end > asof:
        raise ValueError("unclosed OI comparison")
    cadence = minutes*MINUTE
    start = end-30*DAY
    pairs = paired_points(db, start, end, cadence, asof)
    counts = dict.fromkeys(NAMES,0)
    current = None
    for t in range(start+cadence, end+1, cadence):
        current = classify(pairs.get(t-cadence,{}), pairs.get(t,{}))
        counts[current["kind"]] += 1
    return {"start":end-cadence, "end":end, "current":current, "counts":counts,
            "expected":30*DAY//cadence, "history_start":start}
