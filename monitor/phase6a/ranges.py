"""6A H3. Frozen expanding monthly fits for forward hourly high-low ranges."""
from collections import Counter
from math import fsum, log, log1p, sqrt

from .source import MINUTE as M, require

HOUR = 60*M
NAMES = ("naive", "baseline", "extended")


def complete(bars, lo, hi):
    rows = [bars.get(t) for t in range(lo, hi+M, M)]
    return rows if all(b is not None and b.count for b in rows) else None


def amplitude(rows):
    return float((max(b.high for b in rows)-min(b.low for b in rows)) / rows[0].o * 10000)


def features(bars, t):
    candles = complete(bars, t-HOUR, t)
    if candles is None:
        return None
    past = candles[1:]
    quote = sum(x.quote for x in past)
    net = 2 * sum(x.buy for x in past) - quote
    rv = sqrt(fsum(log(float(y.c / x.c))**2 for x, y in zip(candles, past))) * 10000
    return (amplitude(past), rv, log1p(float(quote)), float(abs(net)/quote))


def observation(bars, t, asof):
    due = t + 61*M
    require(t % HOUR == 0 and t <= asof, "invalid hourly origin")
    row = dict(t=t, due=due, x=features(bars, t), y=None)
    if due > asof:
        return dict(row, state="pending")
    future = complete(bars, t+2*M, due)
    if future is not None:
        row["y"] = amplitude(future)
    if row["x"] is None and row["y"] is None:
        state = "missing_both"
    elif row["x"] is None:
        state = "missing_input"
    elif row["y"] is None:
        state = "missing_target"
    else:
        state = "scored"
    return dict(row, state=state)


def mean(values):
    return fsum(values)/len(values) if values else None


def solve(gram, rhs):
    """Small positive definite ridge system, deterministic Gaussian elimination with pivoting."""
    size = len(rhs)
    rows = [[*a, b] for a, b in zip(gram, rhs, strict=True)]
    for i in range(size):
        pivot = max(range(i, size), key=lambda k: abs(rows[k][i]))
        rows[i], rows[pivot] = rows[pivot], rows[i]
        div = rows[i][i]
        require(abs(div) > 1e-12, "singular ridge matrix")
        rows[i] = [v / div for v in rows[i]]
        for j in range(size):
            if i != j:
                ratio = rows[j][i]
                rows[j] = [a - ratio*b for a, b in zip(rows[j], rows[i], strict=True)]
    return [r[-1] for r in rows]


def fit(training, size):
    require(training and size in (2, 4), "invalid training set")
    columns = [[r["x"][j] for r in training] for j in range(size)]
    mu = [mean(c) for c in columns]
    scales = [sqrt(fsum((x-m)**2 for x in c)/len(c)) if min(c) != max(c) else 0.
              for m, c in zip(mu, columns)]
    z = [[(x-m)/sd if sd else 0. for x in c] for c, m, sd in zip(columns, mu, scales)]
    intercept = mean([r["y"] for r in training])
    gram = [[fsum(a*b for a, b in zip(x, y)) + (i == j)
             for j, y in enumerate(z)] for i, x in enumerate(z)]
    rhs = [fsum(a*(r["y"]-intercept) for a, r in zip(x, training)) for x in z]
    return dict(mu=mu, scales=scales, intercept=intercept, slopes=solve(gram, rhs))


def forecast(model, x):
    z = [(x[i]-m)/sd if sd else 0. for i, (m, sd) in enumerate(zip(model["mu"], model["scales"]))]
    return max(0., model["intercept"] + fsum(a*b for a, b in zip(model["slopes"], z)))


def training_at(rows, cutoff):
    earlier = [r for r in rows if r["t"] < cutoff]
    matured = [r for r in earlier if r["due"] <= cutoff]
    useful = [r for r in matured if r["state"] == "scored"]
    return useful, dict(history=len(earlier), excluded_immature=len(earlier)-len(matured),
                        excluded_invalid=len(matured)-len(useful), train=len(useful),
                        last_training_due=max((r["due"] for r in useful), default=None))


def fold_plan(rows, windows):
    folds = []
    for month, cutoff, end in windows:
        _, counts = training_at(rows, cutoff)
        test = [r for r in rows if cutoff <= r["t"] < end]
        require([r["t"] for r in test] == list(range(cutoff, end, HOUR)), "incomplete test grid")
        states = Counter(r["state"] for r in test)
        passed = counts["train"] >= 8000 and states["scored"]*100 >= len(test)*95
        folds.append(dict(month=month, cutoff=cutoff, end=end, test=len(test), states=states,
                          passed=passed, **counts))
    return folds


def walk_forward(rows, windows):
    for r in rows:
        for key in ("pred", "ae", "diff_bp"):
            r.pop(key, None)
    folds = fold_plan(rows, windows)
    if not all(f["passed"] for f in folds):
        return folds, False
    for fold in folds:
        # No target observed after the UTC month boundary can enter that month's fit.
        training, _ = training_at(rows, fold["cutoff"])
        baseline, extended = (fit(training, n) for n in (2, 4))
        fold.update(baseline=baseline, extended=extended)
        for r in rows:
            if not fold["cutoff"] <= r["t"] < fold["end"] or r["x"] is None:
                continue
            x = r["x"]
            r["pred"] = dict(naive=x[0], baseline=forecast(baseline, x), extended=forecast(extended, x))
            if r["state"] == "scored":
                r["ae"] = {k: abs(r["pred"][k]-r["y"]) for k in NAMES}
                r["diff_bp"] = r["ae"]["baseline"]-r["ae"]["extended"]
    return folds, True
