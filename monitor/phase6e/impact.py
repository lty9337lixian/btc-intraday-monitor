"""Predefined event-time features and one-to-one comparisons for E1."""
from array import array
from bisect import bisect_left
from collections import deque, defaultdict, Counter
from math import log, sqrt, fsum, isfinite, ceil
from random import Random
from statistics import median

from ..phase6d.compare import TRAIN, START, SPLIT, END, history, actual, Percentile
from ..phase6d.daily import load
from ..phase6d.flow import recheck
from ..phase6a.statistics import quantile
from .base import M, DAY6, FIRST, STOP, ensure, inputs

PIN = "20b8aab8b3c2a394899778be3c936fc070fa3819d49e3f3e764de5d9aaf511ff"
HORIZONS = (5, 15, 30, 60)
GROUPS = ("weak", "middle", "strong")


def average(values):
    return fsum(values) / len(values) if values else None


def mid(values):
    return median(values) if values else None


def measure(tick):
    if tick is None:
        return None
    o, c, d = tick
    ensure(o > 0 and c > 0, "unusable price")
    return float(d), log(float(c / o)) * 10000


def feature(t, tick, previous, rows=None):
    net, move = measure(tick)
    ensure(net != 0, "zero event")
    side = 1 if net > 0 else -1
    when = rows[t][1] if rows is not None else None
    def known(j):
        if rows is None:
            return True
        return j in rows and rows[j][1] <= when and rows[j][1] < j + M

    xs = [v if known(j) else None for j, v in previous]
    pre = (sqrt(fsum(v[1]**2 for v in xs))
           if len(xs) == 60 and None not in xs else None)
    ramp = "missing"
    if len(xs) >= 2 and None not in xs[-2:]:
        (n1, r1), (n2, r2) = xs[-2:]
        ramp = "other"
        if 0 < n1*side < n2*side < abs(net):
            ramp = "fading" if r1*side > r2*side > move*side else "rest"
    return dict(t=t, visible=when, side=side, amount=abs(net), pre=pre,
                response="opposed" if side*move < 0 else "aligned" if side*move > 0 else "flat",
                push=side*move, per10m=side*move*1e7/abs(net), ramp=ramp)


def schedule(stream, first, stop, reset, rows=None):
    """Open-price tape is kept apart. No outcomes are consulted at selection."""
    prev = first - DAY6
    rolling = Percentile()
    past = deque(maxlen=60)
    prices = array('d')
    selected = []
    release = first
    raw = Counter()
    for t, tick in stream:
        ensure(t == prev + M and t <= stop + 62*M, "bad grid")
        prev = t
        if t > first:
            prices.append(float(tick[0]) if tick else float("nan"))
        if t > stop:
            continue
        if t == reset + M:
            release = reset
        if rows is not None:
            trigger = t in rows and rows[t][2] in ("buy", "sell") and rows[t][1] < t+M
        else:
            trigger = rolling.compare(abs(tick[2]) if tick else None)
        if t > first and trigger:
            raw["before" if t <= reset else "after"] += 1
            if t >= release:
                ensure(tick is not None, "trigger without price")
                selected.append(feature(t, tick, past, rows))
                release = t + 60*M
        past.append((t, measure(tick)))
    ensure(prev == stop + 62*M and len(prices) == (stop-first)//M + 62, "short tape")
    return selected, prices, dict(raw)


def ranks(a, den):
    values = sorted(a)
    ensure(values, "empty calibration")
    return [values[ceil(len(values)*n/den)-1] for n in (1, den-1)]


def stratum(e, model):
    return (str(e["side"]) + "/" + str(bisect_left(model["amount"], e["amount"])) +
            "/" + str(bisect_left(model["pre"], e["pre"])))


def fit(events):
    eligible = [x for x in events if x["pre"] is not None]
    model = {k:ranks([x[k] for x in eligible], 3) for k in ("amount", "pre")}
    bands = defaultdict(list)
    for e in eligible:
        bands[stratum(e, model)].append(e["push"])
    cut = {}
    for k, a in sorted(bands.items()):
        lo, hi = ranks(a, 4)
        cut[k] = dict(n=len(a), q=[lo, hi] if len(a) >= 30 and lo < hi else None)
    return dict(model, cut=cut, fitted=len(eligible), total=len(events))


def classify(events, model):
    for e in events:
        e["group"] = "missing"
        if e["pre"] is None:
            continue
        key = e["layer"] = stratum(e, model)
        cut = model["cut"].get(key, {}).get("q")
        if cut:
            e["group"] = GROUPS[bisect_left(cut, e["push"])]


def scale(a, b):
    if a == b:
        return 1.0
    return max(a, b) / min(a, b) if min(a, b) else float("inf")


def match(events, start, end):
    size = 7*DAY6
    n = (end-start+size-1)//size
    buckets = defaultdict(list)
    for e in events:
        ensure(start < e["t"] <= end, "date outside replay")
        if e["group"] in ("weak", "strong"):
            buckets[((e["t"]-start-1)//size, e["layer"])].append(e)
    pairs = []
    for (block, _), cells in sorted(buckets.items()):
        options = []
        for a in (e for e in cells if e["group"] == "weak"):
            for b in (e for e in cells if e["group"] == "strong"):
                q = scale(a["amount"], b["amount"])
                v = scale(a["pre"], b["pre"])
                if q <= 1.25 and v <= 1.5:
                    options.append((log(q)+log(v), abs(a["t"]-b["t"]), a["t"], b["t"]))
        used = set()
        for _, _, a, b in sorted(options):
            if a in used or b in used:
                continue
            used.update((a,b))
            pairs.append((block, a, b))
    return n, pairs


def outcomes(prices, first, e):
    i = (e["t"]-first)//M - 1
    ensure(i >= 0 and i+62 < len(prices), "insufficient tape")
    o = {}
    for h in HORIZONS:
        path = prices[i+2:i+h+3]
        if any(not isfinite(y) or y <= 0 for y in path):
            o[str(h)] = None
            continue
        o[str(h)] = dict(signed=e["side"]*(path[-1]/path[0]-1)*10000,
                         rv=sqrt(fsum(log(b/a)**2 for a,b in zip(path,path[1:])))*10000)
    return o


def summary(events):
    r = {"n":len(events)}
    for key in ("amount","pre","push","per10m"):
        r[key] = mid([e[key] for e in events if e[key] is not None])
    for h in map(str,HORIZONS):
        v = [e["result"][h] for e in events if e["result"][h] is not None]
        xs = [o["signed"] for o in v]
        r[h] = dict(n=len(xs), mean=average(xs), median=mid(xs),
                    positive=sum(x > 0 for x in xs), flat=sum(x == 0 for x in xs),
                    rv=average([o["rv"] for o in v]))
    return r


def breakdown(events):
    groups = {}
    for key, labels in (("group",(*GROUPS,"missing")), ("side",(-1,1)),
                        ("response",("opposed","aligned","flat")),
                        ("ramp",("fading","rest","other","missing"))):
        groups[key] = {str(k):summary([e for e in events if e[key]==k]) for k in labels}
    for j, key in ((1,"amount"), (2,"pre")):
        groups[key] = {str(k):summary([e for e in events if "layer" in e
                                       and e["layer"].split("/")[j] == str(k)]) for k in range(3)}
    return groups


def paired(pairs, lookup, blocks):
    a = [lookup[x] for _,x,_ in pairs]
    b = [lookup[y] for _,_,y in pairs]
    groups = [[] for _ in range(blocks)]
    result = dict(n=len(pairs), weak=summary(a), strong=summary(b))
    for h in map(str, HORIZONS):
        diffs, left, right = [], [], []
        for block, x, y in pairs:
            u,v = lookup[x]["result"][h],lookup[y]["result"][h]
            if u is None or v is None:
                continue
            d = u["signed"]-v["signed"]
            diffs.append(d)
            left.append(u["signed"])
            right.append(v["signed"])
            if h == "60":
                groups[block].append(d)
        result[h] = dict(n=len(diffs), coverage=len(diffs)/len(pairs) if pairs else None,
                         weak=average(left), strong=average(right),
                         mean=average(diffs), median=mid(diffs))
    return result, [(fsum(x),len(x)) for x in groups]


def bootstrap(strata):
    if sum(n > 0 for year in strata for _, n in year) < 20:
        return None
    rng = Random(20261226)
    draws = []
    for _ in range(5000):
        z = [rng.choice(year) for year in strata for _ in year]
        n = sum(b for a,b in z)
        if not n:
            return None
        draws.append(fsum(a for a,b in z)/n)
    draws.sort()
    return [quantile(draws,q) for q in (.025,.975)]


def study():
    inputs("E1_PROTOCOL.md", PIN)
    archive, tape, raw = schedule(history(), TRAIN, END, START)
    model = fit([e for e in archive if e["t"] <= START])
    recent, _, _ = load()
    recheck(recent)
    field, local_tape, local_raw = schedule(actual(recent), FIRST, STOP, FIRST, recent)
    test = [e for e in archive if e["t"] > START]
    classify(test, model)
    classify(field, model)
    slices = [(START,SPLIT), (SPLIT,END)]
    years = [[e for e in test if a < e["t"] <= b] for a,b in slices]
    schedules = [match(x,a,b) for x,(a,b) in zip(years,slices)]
    # Both the selected events and all matches have been fixed above.
    for events, data, first in ((test,tape,TRAIN),(field,local_tape,FIRST)):
        for e in events:
            e["result"] = outcomes(data, first, e)
    lookup = {e["t"]:e for e in test}
    strata, all_pairs, annual = [], [], []
    offset = 0
    for y, (n, pairs) in zip(years, schedules):
        q, blocks = paired(pairs, lookup, n)
        annual.append(dict(groups=breakdown(y), paired=q))
        strata.append(blocks)
        all_pairs.extend((i+offset,x,z) for i,x,z in pairs)
        offset += n
    combined, _ = paired(all_pairs, lookup, offset)
    estimate = combined["60"]
    ci = bootstrap(strata)
    gate = dict(annual=all(y["paired"]["60"]["n"] >= 100 and
                           y["paired"]["60"]["coverage"] >= .95 and
                           y["paired"]["60"]["mean"] < 0 for y in annual),
                mean=estimate["mean"] is not None and estimate["mean"] <= -5,
                interval=ci is not None and ci[1] < 0)
    report = dict(calibration=model, triggers=raw, local_triggers=local_raw,
                  annual=annual, combined=combined, groups=breakdown(test), local=breakdown(field),
                  ci=ci, gate=gate, keep=all(gate.values()), blocks=strata, protocol=PIN)
    return report, dict(test=test, pairs=all_pairs, local=field)
