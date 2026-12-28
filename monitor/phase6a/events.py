"""6A H1/H2. Select and match one calendar month at a time, without endpoints."""
from bisect import bisect_left, bisect_right, insort
from collections import Counter, defaultdict
from datetime import datetime, timezone
from math import fsum, log, sqrt

from ..feed import STEP
from ..rules import EVENTS, bucket, factors, pairs
from .source import MINUTE as M, require

DAY_MINUTES = 1440
MIN_HISTORY = 1426
HORIZONS = (5, 15, 60)
GAP = 62 * M


def side(value):
    return int(value > 0) - int(value < 0)


def select_five(perp, spot, gate, start, stop):
    """Use exactly btc-5m-v1, including silent periods. Gate is shared across all months."""
    counts = Counter()
    events = []
    for t, f, s, q, p, rv, med, n in factors(perp, spot, start, stop):
        counts["points"] += 1
        if f is not None and q is not None and abs(f) > q:
            counts["exceed"] += 1
        kind = gate.accept(t, f, s, q)
        counts[kind] += 1
        if kind not in EVENTS:
            continue
        before, last = perp[t-2*STEP], perp[t]
        trend = (float((last.c / before.o - 1) * 10000 * side(f))
                 if before.volume and last.volume else None)
        events.append(dict(t=t, kind=kind, sign=side(f), stratum=bucket(t, f, p, rv, med),
                           prior_bp=trend, F=str(f), S=str(s) if s is not None else None,
                           q95=str(q), q975=str(p) if p is not None else None, rv=rv, median=med, n=n))
    matches = pairs((e["t"], e["kind"], e["stratum"]) for e in events)
    for e in events:
        e["other"] = matches.get(e["t"])
    counts.update(events=len(events), pairs=len(matches)//2,
                  unpaired_opp=counts["opp"]-len(matches)//2,
                  unpaired_same=counts["same"]-len(matches)//2)
    return counts, events


def five_result(bars, t, sign, asof):
    due = t + 14 * STEP
    if asof < due:
        return dict(state="pending", due=due)
    first, last = bars.get(t + 2*STEP), bars.get(due)
    if not first or not last or not first.volume or not last.volume:
        return dict(state="missing", due=due)
    return dict(state="scored", due=due, initial=str(first.o), final=str(last.o),
                directional_bp=float((last.o / first.o - 1) * sign * 10000))


def pair_state(a, b):
    states = (a["state"], b["state"])
    return "pending" if "pending" in states else "missing" if "missing" in states else "scored"


def score_five(events, bars, asof):
    """Membership is already fixed. Also retain every unmatched event."""
    by_time = {e["t"]: e for e in events}
    for e in events:
        e["outcome"] = five_result(bars, e["t"], e["sign"], asof)
    for e in events:
        if e["kind"] != "opp" or e["other"] is None:
            continue
        control = by_time[e["other"]]
        a, b = e["outcome"], control["outcome"]
        state = pair_state(a, b)
        e["paired"] = dict(state=state)
        if state == "scored":
            e["paired"].update(case_bp=a["directional_bp"], control_bp=b["directional_bp"],
                               diff_bp=a["directional_bp"]-b["directional_bp"])
        if e["prior_bp"] is not None and control["prior_bp"] is not None:
            e["paired"]["prior_diff_bp"] = e["prior_bp"] - control["prior_bp"]


def prior_volatility(bars, start, stop):
    """V(t) ends at t-1m. Each of the required 61 closes must have trades."""
    first = start - 61*M
    squared = []
    prev = bars.get(first)
    for end in range(first+M, stop-M, M):
        cur = bars.get(end)
        squared.append(log(float(cur.c / prev.c))**2 if prev and cur and prev.count and cur.count
                       else None)
        prev = cur
    out = {}
    for j, t in enumerate(range(start, stop, M)):
        window = squared[j:j+60]
        out[t] = sqrt(fsum(window)) if len(window) == 60 and None not in window else None
    return out


def rank(values, pct):
    n = len(values)
    return values[(pct*n+99)//100-1] if n >= MIN_HISTORY else None


def slide(ordered, old, new):
    if old is not None:
        index = bisect_left(ordered, old)
        require(index < len(ordered) and ordered[index] == old, "inconsistent rolling baseline")
        ordered.pop(index)
    if new is not None:
        insort(ordered, new)


def candidate_minutes(bars, start, stop):
    """Thresholds are computed before inserting the current value. No scan beyond T."""
    prior = start - DAY_MINUTES*M
    rv = prior_volatility(bars, prior, stop)
    nets = {t: 2*b.buy-b.quote if (b := bars.get(t)) and b.count else None
            for t in range(prior, stop, M)}
    amounts = {t: abs(d) if d is not None else None for t, d in nets.items()}
    qhist = sorted(x for t in range(prior, start, M) if (x := amounts[t]) is not None)
    vhist = sorted(x for t in range(prior, start, M) if (x := rv[t]) is not None)
    for t in range(start, stop, M):
        d, q99 = nets[t], rank(qhist, 99)
        v, median = rv[t], rank(vhist, 50)
        high = int(v > median) if v is not None and median is not None else None
        if d is None:
            kind = "empty"
        elif q99 is None:
            kind = "insufficient"
        elif not d:
            kind = "neutral"
        else:
            kind = "hit" if amounts[t] > q99 else "ordinary"
        yield (t, kind, d, q99, len(qhist), v, median, len(vhist), high)
        old = t - DAY_MINUTES*M
        slide(qhist, amounts[old], amounts[t])
        slide(vhist, rv[old], rv[t])


def take_nearest(times, t):
    """Ordered pool is mutated only when a match exists. Ties go to the earlier time."""
    left = bisect_right(times, t-GAP) - 1
    right = bisect_left(times, t+GAP)
    options = [i for i in (left, right) if 0 <= i < len(times)]
    if not options:
        return None
    return times.pop(min(options, key=lambda i: (abs(times[i]-t), times[i])))


def minute_record(row):
    t, kind, d, q99, n, v, median, nv, high = row
    return dict(t=t, kind=kind, sign=side(d), D=str(d), q99=str(q99), n=n,
                prior_rv=v, median=median, rv_n=nv, high=high)


def match_minutes(candidates):
    counts = Counter()
    hits, ordinary, pools = [], {}, defaultdict(list)
    previous = None
    def stratum(row):
        t = row[0]
        dt = datetime.fromtimestamp(t / 1000, timezone.utc)
        return dt.year, dt.month, dt.hour, side(row[2]), row[8]
    for row in candidates:
        t, kind = row[:2]
        require(previous is None or t > previous, "unsorted candidate grid")
        previous = t
        counts["points"] += 1
        counts[kind] += 1
        if kind == "hit":
            hits.append(row)
        elif kind == "ordinary" and row[8] is not None:
            pools[stratum(row)].append(t)
            ordinary[t] = row
    counts["eligible_controls"] = len(ordinary)
    results = []
    for row in hits:
        selected = take_nearest(pools[stratum(row)], row[0]) if row[8] is not None else None
        if selected is None:
            reason = "missing_layer" if row[8] is None else "no_control"
            counts[reason] += 1
        else:
            reason = None
            counts["pairs"] += 1
        results.append(dict(case=minute_record(row), reason=reason,
                            control=minute_record(ordinary[selected]) if selected is not None else None))
    counts["unused_controls"] = len(ordinary) - counts["pairs"]
    return counts, results


def minute_result(bars, t, sign, h, asof):
    """Open at T+1 is the bar with exclusive end T+2. Every open along the path is required."""
    require(h in HORIZONS, "unregistered minute horizon")
    due = t + (h+2)*M
    if asof < due:
        return dict(state="pending", due=due)
    path = [bars.get(k) for k in range(t+2*M, due+M, M)]
    if any(b is None or not b.count for b in path):
        return dict(state="missing", due=due)
    prices = [b.o for b in path]
    rv = sqrt(fsum(log(float(y/x))**2 for x, y in zip(prices, prices[1:]))) * 10000
    return dict(state="scored", due=due, initial=str(prices[0]), final=str(prices[-1]),
                directional_bp=float((prices[-1]/prices[0]-1) * sign * 10000), rv_bp=rv)


def score_minutes(events, bars, asof):
    for e in events:
        e["outcomes"] = {}
        for h in HORIZONS:
            pair = {}
            for name in ("case", "control"):
                if (obs := e[name]) is not None:
                    pair[name] = minute_result(bars, obs["t"], obs["sign"], h, asof)
            if "control" in pair:
                pair["state"] = pair_state(pair["case"], pair["control"])
                if pair["state"] == "scored":
                    for field in ("directional_bp", "rv_bp"):
                        pair["diff_" + field] = pair["case"][field] - pair["control"][field]
            else:
                pair["state"] = "unpaired"
            e["outcomes"][str(h)] = pair
