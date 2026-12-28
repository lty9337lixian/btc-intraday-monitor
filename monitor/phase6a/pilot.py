"""Read-only 91-day replay. The single boundary price is the previous receipt, not live data."""
import csv
from decimal import Decimal
from hashlib import sha256
import json
import math

from ..feed import STEP
from ..history import ROOT, START, END, load, utc
from ..replay import compute
from .statistics import estimate, SEED, REPLICATES

DOCS = ROOT / "docs/runbooks"
HERE = DOCS / "phase6a_20261225"
PILOT = DOCS / "pilot_pair_summary_20261213.json"
OUTCOMES = DOCS / "pilot_pair_outcomes_20261213.csv"
EXPECTED = ROOT / "tests/fixtures/pilot.json"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify_freeze():
    lock = HERE / "freeze.sha256"
    for line in lock.read_text().splitlines():
        digest, name = line.split("  ", 1)
        path = ROOT / name
        require(path.resolve().is_relative_to(ROOT) and path.resolve() == path
                and sha256(path.read_bytes()).hexdigest() == digest, "frozen input changed: " + name)
    return sha256(lock.read_bytes()).hexdigest()


def label(prices, t, direction, asof):
    if asof < t + 14 * STEP:
        return None
    a, b = (prices.get(t + i * STEP) for i in (2, 14))
    if not a or not b or min(a, b) <= 0:
        return None
    return float((b / a - 1) * direction * 10000)


def check_events(actual, expected):
    require(len(actual) == len(expected) == 526, "event count changed")
    for row, reference in zip(actual, expected, strict=True):
        require(row[0] == reference[0] and row[7:] == reference[7:9]
                and all(math.isclose(x, y, abs_tol=1e-10, rel_tol=0)
                        for x, y in zip(row[1:7], reference[1:7], strict=True)),
                "event or pair mismatch " + row[0])


def replay():
    frozen = verify_freeze()
    perp = load("perp")
    rows, counts = compute(perp, load("spot"))
    receipt = json.loads(PILOT.read_text())
    check_events(rows, json.loads(EXPECTED.read_text())["events"])
    require(counts == receipt["estimate"]["counts"] and
            [counts[k] for k in ("points", "events", "pairs")] == [26208, 526, 103],
            "pilot denominator changed")
    with OUTCOMES.open(encoding="utf-8-sig") as stream:
        table = list(csv.reader(stream))[1:]
    pairs = [(t, match, 1 if f > 0 else -1)
             for t, f, *_, kind, match in rows if kind == "opp" and match]
    require([(a, b) for a, b, _ in pairs] == [(r[1], r[9]) for r in table],
            "pilot outcome membership changed")
    result = dict(version="btc-history-6a-v1", freeze_sha256=frozen, counts=counts,
                  matched_events=len(rows), bootstrap_seed=SEED, replicates=REPLICATES,
                  boundary_source="pilot_pair_summary_20261213.json (previous receipt only)")
    prices = {t: bar.o for t, bar in perp.items() if bar.volume > 0}
    for patched in (False, True):
        name = "estimate" if patched else "original_cache_only"
        if patched:
            require(receipt["source_bar_close_utc"] == "2026-12-01T00:05Z"
                    and receipt["rest_boundary_open"] == "59586.80" and END + STEP not in prices,
                    "unexpected boundary")
            prices[END + STEP] = Decimal(receipt["rest_boundary_open"])
        diffs = []
        for (a, b, side), row in zip(pairs, table, strict=True):
            t, u = utc(a), utc(b)
            x, y = (label(prices, s, side, END + int(patched) * STEP) for s in (t, u))
            if x is not None and y is not None:
                require(all(abs(calc - float(row[i]) * 100) <= 5.1e-7
                            for calc, i in ((x, 8), (y, 16), (x-y, 17))), "label mismatch")
                diffs.append((t, x-y))
        stat = estimate(diffs, START, END)
        reference = receipt[name]
        require(stat["n"] == reference["scored"] == 102 + int(patched)
                and math.isclose(stat["mean_bp"], 100 * reference["diff_mean_pp"], abs_tol=1e-10)
                and all(abs(x - 100*y) < 1e-9 for x, y in zip(stat["ci_bp"], reference["ci_pp"], strict=True)),
                "pilot estimate or confidence mismatch")
        result[name] = stat
    return result


if __name__ == "__main__":
    print(json.dumps(replay(), ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False))
