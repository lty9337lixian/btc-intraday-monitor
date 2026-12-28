"""Conditional inference on a complete UTC date grid, with fixed memberships."""
import math
from random import Random

DAY = 86_400_000
SEED = 20261213
REPLICATES = 5000


def quantile(ordered, p):
    x = (len(ordered) - 1) * p
    lo = int(x)
    return ordered[lo] + (ordered[math.ceil(x)] - ordered[lo]) * (x - lo)


def daily_grid(rows, start, stop):
    if not (0 <= start < stop and start % DAY == stop % DAY == 0):
        raise ValueError("expected a nonempty UTC day grid")
    days = [[] for _ in range((stop - start) // DAY)]
    for t, value in rows:
        if type(t) is not int or not start <= t < stop or not math.isfinite(value):
            raise ValueError("sample outside study or not finite")
        days[(t - start) // DAY].append(value)
    return [(math.fsum(d), len(d)) for d in days]


def interval(days, confidence=.95):
    """Draw start indices in the same order as the 91-day pilot, including the short block."""
    n = len(days)
    if not n or confidence not in (.95, .975):
        raise ValueError("invalid bootstrap grid or confidence")
    def blocks(length):
        return [(math.fsum(x[0] for x in group), sum(x[1] for x in group))
                for i in range(n) if (group := [days[(i+j) % n] for j in range(length)])]

    rng = Random(SEED)
    full, tail = divmod(n, 7)
    chunks = blocks(7)
    final = blocks(tail) if tail else None
    estimates = []
    for _ in range(REPLICATES):
        total = 0.
        count = 0
        for _ in range(full):
            part, hits = chunks[rng.randrange(n)]
            total += part
            count += hits
        if tail:
            part, hits = final[rng.randrange(n)]
            total += part
            count += hits
        if not count:
            return None
        estimates.append(total / count)
    estimates.sort()
    alpha = (1 - confidence) / 2
    return [quantile(estimates, v) for v in (alpha, 1 - alpha)]


def estimate(rows, start, stop, confidence=.95):
    days = daily_grid(rows, start, stop)
    count = sum(n for _, n in days)
    return dict(n=count, days=len(days), active_days=sum(bool(n) for _, n in days),
                mean_bp=math.fsum(v for v, _ in days) / count if count else None,
                confidence=confidence, ci_bp=interval(days, confidence) if count else None)
