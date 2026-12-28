"""Independent arithmetic check of the local derivative tables. No live inputs or writes."""
import csv
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import gzip
import json
from math import isclose, fsum, sqrt
from pathlib import Path
from random import Random
from statistics import quantiles

HERE = Path(__file__).resolve().parent
LOCK = "03c65d464645838375042da12fd1bf2ba2e0e640b334cc10ef2e6dccd352283c"
DATA = HERE.parents[2] / "runtime/phase6a_20261225/runs" / LOCK
M = 60_000


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def equal(x, y, reason):
    check(isclose(x, y, abs_tol=1e-8, rel_tol=1e-11), reason)


def read(path, expected):
    check(path.resolve() == path and path.is_file(), "not a regular artifact")
    data = path.read_bytes()
    check(sha256(data).hexdigest() == expected, "changed: " + path.name)
    return data


def decoded(meta, name):
    raw = read(DATA / name, meta["provenance"]["artifacts"][name])
    return [json.loads(line) for line in gzip.decompress(raw).splitlines()]


def dt(t):
    return datetime.fromtimestamp(t/1000, timezone.utc)


def signed(obs, sign):
    return float((Decimal(obs["final"]) / Decimal(obs["initial"]) - 1) * 10000 * sign)


def validate_pairs(meta):
    five = decoded(meta, "h1_events.jsonl.gz")
    by_t = {e["t"]: e for e in five}
    check(len(by_t) == len(five) == meta["h1"]["all"]["counts"]["events"], "H1 event count")
    check(all(b["t"] - a["t"] >= 60*M for a, b in zip(five, five[1:])), "H1 cooldown")
    five_diffs = []
    for e in five:
        check(abs(Decimal(e["F"])) > Decimal(e["q95"]), "non-extreme H1")
        if e["other"] is None:
            continue
        other = by_t[e["other"]]
        check(other["other"] == e["t"] and other["stratum"] == e["stratum"]
              and {e["kind"], other["kind"]} == {"opp", "same"}, "H1 invalid match")
        if e["kind"] == "opp" and e["paired"]["state"] == "scored":
            delta = signed(e["outcome"], e["sign"]) - signed(other["outcome"], other["sign"])
            equal(delta, e["paired"]["diff_bp"], "H1 outcome")
            five_diffs.append(delta)
    check(len(five_diffs) == meta["h1"]["all"]["scorable"], "H1 scored")
    equal(fsum(five_diffs)/len(five_diffs), meta["h1"]["all"]["diff_bp"], "H1 mean")
    one = decoded(meta, "h2_events.jsonl.gz")
    hits, controls = set(), set()
    for e in one:
        case, control = e["case"], e["control"]
        t = case["t"]
        check(t not in hits and abs(Decimal(case["D"])) > Decimal(case["q99"]), "H2 anomaly")
        hits.add(t)
        if not control:
            continue
        u = control["t"]
        check(u not in controls and abs(t-u) >= 62*M and dt(t).strftime("%Y-%m %H") == dt(u).strftime("%Y-%m %H"),
              "H2 time or control reuse")
        check(case["sign"] == control["sign"] and 0 < abs(Decimal(control["D"])) <= Decimal(control["q99"])
              and case["high"] == control["high"] and control["high"] in (0, 1), "H2 control")
        controls.add(u)
        for h, outcome in e["outcomes"].items():
            if outcome["state"] == "scored":
                a, b = outcome["case"], outcome["control"]
                check(a["due"] == t+(int(h)+2)*M and b["due"] == u+(int(h)+2)*M, "H2 maturity")
                equal(signed(a, case["sign"]) - signed(b, control["sign"]), outcome["diff_directional_bp"],
                      "H2 directional")
                equal(a["rv_bp"] - b["rv_bp"], outcome["diff_rv_bp"], "H2 volatility")
    counts = meta["h2"]["all"]["counts"]
    check(len(hits) == counts["hit"] and len(controls) == counts["pairs"] and not hits.intersection(controls),
          "H2 denominator")


def validate_fit(rows, model):
    n = len(rows)
    size = len(model["slopes"])
    center = fsum(r["y"] for r in rows)/n
    equal(center, model["intercept"], "target centering")
    residual = [r["y"]-center for r in rows]
    z = []
    for j in range(size):
        col = [r["x"][j] for r in rows]
        mu = fsum(col)/n
        sd = sqrt(fsum((v-mu)**2 for v in col)/n)
        equal(mu, model["mu"][j], "training feature center")
        equal(sd, model["scales"][j], "training feature scale")
        values = [(v-mu)/sd if sd else 0 for v in col]
        z.append(values)
        residual = [r-x*model["slopes"][j] for r, x in zip(residual, values)]
    for slope, values in zip(model["slopes"], z):
        equal(slope, fsum(x*r for x, r in zip(values, residual)), "ridge objective gradient")


def validate_forecasts(meta):
    hours = decoded(meta, "h3_hours.jsonl.gz")
    check(len(hours) == 1096 * 24, "hourly grid")
    folds = meta["h3"]["folds"]
    check(len(folds) == 24, "monthly folds")
    for fold in folds:
        train = [r for r in hours if r["t"] + 61*M <= fold["cutoff"] and r["state"] == "scored"]
        check(len(train) == fold["train"] >= 8000, "maturity or training count")
        test = [r for r in hours if fold["cutoff"] <= r["t"] < fold["end"] and r["state"] == "scored"]
        check(len(test) == fold["states"]["scored"] >= fold["test"]*.95, "coverage")
        for name in ("baseline", "extended"):
            model = fold[name]
            validate_fit(train, model)
            for r in test:
                pred = model["intercept"] + fsum((x-m)/s*b if s else 0 for x, m, s, b in
                         zip(r["x"], model["mu"], model["scales"], model["slopes"]))
                equal(max(0, pred), r["pred"][name], "out-of-sample prediction")
                equal(abs(max(0, pred)-r["y"]), r["ae"][name], "out-of-sample error")


def daily_interval(days, count, expected):
    check(len(days) == count and sum(n for _, n in days) == expected["n"], "daily count")
    equal(fsum(x for x, _ in days)/expected["n"], expected["mean_bp"], "daily mean")
    rng = Random(20261213)
    estimates = []
    circular = days + days[:6]
    for _ in range(5000):
        samples = []
        while len(samples) < count:
            i = rng.randrange(count)
            samples.extend(circular[i:i+7])
        total, n = zip(*samples[:count])
        estimates.append(fsum(total)/sum(n))
    q = quantiles(estimates, n=40 if expected["confidence"] == .95 else 80, method="inclusive")
    for a, b in zip((q[0], q[-1]), expected["ci_bp"]):
        equal(a, b, "block interval")


def main():
    read(HERE / "research.json", LOCK)
    body = read(HERE / "results.json", "51750b8824b7921bde7ede707a4d0d1b38222f373a8e091cc7a51f64b788f772")
    meta = json.loads(body)
    check(meta["provenance"]["research_sha256"] == LOCK, "mixed runs")
    validate_pairs(meta)
    validate_forecasts(meta)
    raw = read(HERE / "daily.csv", meta["provenance"]["artifacts"]["daily.csv"])
    rows = list(csv.DictReader(raw.decode().splitlines()))
    h2 = meta["h2"]["all"]["horizons"]["60"]
    for column, info, start in (("h1_bp", meta["h1"]["all"], 0),
                                ("h2_60_directional_bp", h2["directional_bp"], 0),
                                ("h2_60_rv_bp", h2["rv_bp"], 0),
                                ("h3_bp", meta["h3"]["all"], 366)):
        days = [(float(r[column+"_sum"]), int(r[column+"_n"])) for r in rows[start:]]
        daily_interval(days, 1096-start, info["inference"])
    print("OK: event memberships and arithmetic, 24 monthly fits, 4 daily resampling intervals")


if __name__ == "__main__":
    main()
