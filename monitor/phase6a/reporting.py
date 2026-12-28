"""Registered summaries. The only primary interval is H1 across all 1,096 days."""
from collections import Counter
import csv
from datetime import datetime, timezone
from io import StringIO

from ..history import utc
from ..replay import iso
from .events import HORIZONS
from .ranges import NAMES, mean
from .source import START, STOP, require
from .statistics import DAY, daily_grid, estimate

YEARS = (START, utc("2024-09-01"), utc("2025-09-01"), STOP)


def states_of(names):
    counter = Counter(scored=0, missing=0, pending=0)
    counter.update(names)
    return counter


def span(start, stop):
    return dict(start_utc=iso(start), stop_exclusive_utc=iso(stop))


def population(rows):
    n = len(rows)
    positive = sum(d > 0 for _, d in rows)
    weeks = {datetime.fromtimestamp(t / 1000, timezone.utc).date().isocalendar()[:2] for t, _ in rows}
    return dict(positive=positive, negative=n-positive, iso_weeks=len(weeks))


def eligible(p, minimum, each, weeks):
    return (p["positive"] + p["negative"] >= minimum and min(p["positive"], p["negative"]) >= each
            and p["iso_weeks"] >= weeks)


def inference(seq, start, stop, confidence, gate):
    result = estimate(seq, start, stop, confidence)
    ci = result["ci_bp"]
    direction = "insufficient"
    if gate and ci:
        if ci[0] > 0:
            direction = "positive"
        elif ci[1] < 0:
            direction = "negative"
    result.update(minimum_met=gate, direction=direction)
    return result


def five_view(events, counts, start, stop, all_days=False):
    pairs = [e for e in events if "paired" in e]
    states = states_of(e["paired"]["state"] for e in pairs)
    scored = [e for e in pairs if e["paired"]["state"] == "scored"]
    require(len(pairs) == counts["pairs"] and len(events) == counts["events"]
            and counts["points"] == (stop-start)//300_000, "H1 denominator")
    prior = [e["paired"]["prior_diff_bp"] for e in pairs if "prior_diff_bp" in e["paired"]]
    population_stats = population([(e["t"], e["sign"]) for e in scored])
    values = [(e["t"], e["paired"]["diff_bp"]) for e in scored]
    pre = {}
    for group in ("opp", "same"):
        sample = [e["prior_bp"] for e in events if e["kind"] == group and e["prior_bp"] is not None]
        pre[group] = dict(n=len(sample), mean_bp=mean(sample))
    result = dict(**span(start, stop), counts=counts, paired_states=states, scorable=len(scored),
                  event_states=states_of(e["outcome"]["state"] for e in events),
                  scored_population=population_stats, all_before=pre, paired_before_n=len(prior),
                  paired_before_diff_bp=mean(prior), mean_opp_bp=mean([e["paired"]["case_bp"] for e in scored]),
                  mean_same_bp=mean([e["paired"]["control_bp"] for e in scored]),
                  diff_bp=mean([x for _, x in values]))
    if all_days:
        result["inference"] = inference(values, start, stop, .95, eligible(population_stats, 60, 20, 8))
    return result, values


def minute_view(events, counts, start, stop, all_days=False):
    require(len(events) == counts["hit"] and counts["points"] == (stop-start)//60_000,
            "H2 denominator")
    horizons = {}
    series = {}
    for h in HORIZONS:
        rows = [(e["case"], e["outcomes"][str(h)]) for e in events]
        scored = [(e, p) for e, p in rows if p["state"] == "scored"]
        pop = population([(e["t"], e["sign"]) for e, _ in scored])
        states = states_of(p["state"] for _, p in rows)
        require(sum(states.values()) - states["unpaired"] == counts["pairs"], "H2 pairs")
        report = dict(scorable=len(scored), scored_population=pop, states=states,
                      hit_states=states_of(p["case"]["state"] for _, p in rows))
        for field in ("directional_bp", "rv_bp"):
            values = [(e["t"], p["diff_" + field]) for e, p in scored]
            series[f"h2_{h}_{field}"] = values
            report[field] = dict(mean_hit=mean([p["case"][field] for _, p in scored]),
                                 mean_control=mean([p["control"][field] for _, p in scored]),
                                 diff=mean([x for _, x in values]))
            if all_days and h == 60:
                report[field]["inference"] = inference(values, start, stop, .975, eligible(pop, 600, 150, 26))
        horizons[str(h)] = report
    return dict(**span(start, stop), counts=counts, horizons=horizons), series


def range_view(rows, start, stop, passed, all_days=False):
    require(len(rows) == (stop-start)//3_600_000, "H3 denominator")
    states = Counter(pending=0, missing_input=0, missing_both=0, missing_target=0)
    states.update(r["state"] for r in rows)
    summary = dict(**span(start, stop), test_hours=len(rows), states=states,
                   scorable=states["scored"], all_folds_passed=passed)
    if not passed:
        return summary, []
    use = [r for r in rows if r["state"] == "scored"]
    values = [(r["t"], r["diff_bp"]) for r in use]
    summary.update(mae_bp={k: mean([r["ae"][k] for r in use]) for k in NAMES},
                   diff_bp=mean([x for _, x in values]))
    if all_days:
        summary["inference"] = inference(values, start, stop, .95, True)
    return summary, values


def combine(monthly, first, last, name):
    counts = Counter()
    for m in monthly:
        if first <= m["start"] < last:
            counts.update(m[name])
    return counts


def summarise(monthly, five, minute, hourly, folds, passed):
    h1, h2, h3 = (dict(segments=[]) for _ in range(3))
    h1["all"], series1 = five_view(five, combine(monthly, START, STOP, "h1"), START, STOP, True)
    h2["all"], series2 = minute_view(minute, combine(monthly, START, STOP, "h2"), START, STOP, True)
    test = [r for r in hourly if r["t"] >= YEARS[1]]
    h3["all"], series3 = range_view(test, YEARS[1], STOP, passed, True)
    for first, last in zip(YEARS, YEARS[1:]):
        events = [e for e in five if first <= e["t"] < last]
        selected = [e for e in minute if first <= e["case"]["t"] < last]
        hours = [r for r in hourly if first <= r["t"] < last]
        h1["segments"].append(five_view(events, combine(monthly, first, last, "h1"), first, last)[0])
        h2["segments"].append(minute_view(selected, combine(monthly, first, last, "h2"), first, last)[0])
        if first == START:
            h3["training_only"] = dict(**span(first, last), total_hours=len(hours),
                                       states=Counter(r["state"] for r in hours))
        else:
            h3["segments"].append(range_view(hours, first, last, passed)[0])
    h3["folds"] = folds
    daily = daily_csv({"h1_bp": series1, **series2}, series3, passed)
    return dict(h1=h1, h2=h2, h3=h3, monthly=monthly), daily


def daily_csv(full, testing, passed):
    """Sum/count sufficient statistics. H3 training days are blank, not false zeros."""
    arrays = {k: daily_grid(v, START, STOP) for k, v in full.items()}
    if passed:
        arrays["h3_bp"] = [None]*((YEARS[1]-START)//DAY) + daily_grid(testing, YEARS[1], STOP)
    buf = StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["utc_day"] + [s for k in arrays for s in (k+"_sum", k+"_n")])
    for i, t in enumerate(range(START, STOP, DAY)):
        writer.writerow([iso(t)[:10]] + [v for a in arrays.values() for v in (a[i] or ("", ""))])
    return buf.getvalue().encode()
