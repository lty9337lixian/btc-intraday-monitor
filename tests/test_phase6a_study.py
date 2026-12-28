"""Synthetic counterexamples for timing, censored labels, matching and walk-forward fitting."""
from dataclasses import replace
from decimal import Decimal
from math import log, sqrt
import json
import unittest
from unittest.mock import patch

from monitor import history, rules
from monitor.feed import STEP
from monitor.phase6a import events, ranges, reporting, study
from monitor.phase6a.archives import Candle
from monitor.phase6a.pilot import EXPECTED, check_events
from monitor.phase6a.source import MINUTE as M, START
from monitor.phase6a.statistics import DAY
from monitor.replay import iso


def bar(t, price=100, d=10):
    x = Decimal(price)
    return Candle(t, x, x, x, x, Decimal(10), 10*x, 10, Decimal(5), (10*x + d)/2)


def grid(first, last):
    return {t: bar(t) for t in range(first, last+M, M)}


def empty(t):
    return replace(bar(t), count=0, volume=Decimal(0), quote=Decimal(0),
                   buy=Decimal(0), taker=Decimal(0))


class Primary(unittest.TestCase):
    @unittest.skipUnless(all((history.PILOT / (m + ".csv.gz")).is_file() for m in ("spot", "perp")),
                         "raw pilot not in repository")
    def test_same_code_on_legacy_months(self):
        perp, spot = (history.load(m) for m in ("perp", "spot"))
        gate = rules.Gate()
        rows, prior = [], []
        for month in ("2026-09", "2026-10", "2026-11"):
            start, end = study.bounds(month)
            counts, ev = events.select_five(perp, spot, gate, start, end)
            for e in ev:
                rows.append([iso(e["t"]), *(float(e[k]) for k in ("F", "S", "q95", "q975", "rv", "median")),
                             e["kind"], iso(e["other"]) if e["other"] else None])
            prior.extend(ev)
        check_events(rows, json.loads(EXPECTED.read_text())["events"])
        first = [e["other"] for e in prior]
        events.score_five(prior, perp, history.END)
        self.assertEqual(sum(e.get("paired", {}).get("state") == "scored" for e in prior), 102)
        perp[history.END + STEP] = replace(perp[history.END], o=Decimal("59586.80"), t=history.END+STEP)
        events.score_five(prior, perp, history.END+STEP)
        diffs = [e["paired"]["diff_bp"] for e in prior if "paired" in e]
        self.assertEqual(len(diffs), 103)
        self.assertAlmostEqual(sum(diffs)/len(diffs), 1.1369830428064258)
        self.assertEqual(first, [e["other"] for e in prior])

    def test_endpoints_cannot_move_or_use_zero_trade(self):
        p = {2*STEP: bar(2*STEP), 14*STEP: bar(14*STEP, 101)}
        due = 14*STEP
        self.assertEqual(events.five_result(p, 0, -1, due-1)["state"], "pending")
        self.assertEqual(events.five_result(p, 0, -1, due)["directional_bp"], -100)
        p[due] = empty(due)
        self.assertEqual(events.five_result(p, 0, -1, due)["state"], "missing")

    def test_gate_crosses_month(self):
        gate = rules.Gate()
        f = Decimal(".75")
        ref = ("opp", "cooldown", "opp")
        labels = tuple(gate.accept(t, f, -f, f/2) for t in (START-STEP, START, START+11*STEP))
        self.assertEqual(labels, ref)


class MinuteTiming(unittest.TestCase):
    def test_exclusive_quantile_strict_tie_and_nonempty_cut(self):
        bars = grid(-1501*M, 2*M)
        bars[M] = bar(M, d=-11)
        rows = list(events.candidate_minutes(bars, 0, 2*M))
        self.assertEqual([r[1] for r in rows], ["ordinary", "hit"])
        self.assertEqual(rows[1][3], 10)
        self.assertEqual(rows[0][4], 1440)
        for i in range(1, 15):
            bars[-i*M] = empty(-i*M)
        self.assertEqual(next(events.candidate_minutes(bars, 0, M))[4], 1426)
        bars[-15*M] = empty(-15*M)
        self.assertEqual(next(events.candidate_minutes(bars, 0, M))[1], "insufficient")

    def test_prior_volatility_and_median(self):
        bars = grid(-1501*M, M)
        bars[-61*M], bars[0] = bar(-61*M, 125), bar(0, 300)
        v = events.prior_volatility(bars, 0, M)[0]
        self.assertAlmostEqual(v, abs(log(.8)))
        bars[0] = empty(0)
        self.assertEqual(events.prior_volatility(bars, 0, M)[0], v)
        bars[-61*M] = empty(-61*M)
        self.assertIsNone(events.prior_volatility(bars, 0, M)[0])
        self.assertEqual(events.rank(list(range(1440)), 50), 719)
        self.assertIsNone(events.rank(list(range(1425)), 50))

    def test_rolling_matches_independent_naive_and_future_mutation(self):
        bars = {i*M: bar(i*M, 100+i%11, i%701-350) for i in range(-1501, 180)}
        calculated = list(events.candidate_minutes(bars, 0, 180*M))
        for i in (0, 21, 177):
            amounts = sorted(abs(j%701-350) for j in range(i-1440, i))
            self.assertEqual(calculated[i][3], amounts[1425])
        bars[179*M] = bar(179*M, 900, 990)
        self.assertEqual(list(events.candidate_minutes(bars, 0, 180*M))[:-1], calculated[:-1])

    def test_hit_independent_of_volatility_eligibility(self):
        bars = grid(-1501*M, M)
        bars[-60*M] = empty(-60*M)
        bars[0] = bar(0, d=100)
        counts, rows = events.match_minutes(events.candidate_minutes(bars, 0, M))
        self.assertEqual((counts["hit"], counts["missing_layer"], counts["pairs"]), (1, 1, 0))
        self.assertIsNone(rows[0]["control"])

    def test_no_replacement_same_month_hour_direction_layer_and_ties(self):
        def row(t, hit=False, d=2, high=1):
            return t, "hit" if hit else "ordinary", Decimal(d), Decimal(1 if hit else 10), 1440, .3, .1, 1440, high
        base = START+DAY
        sample = [row(base-DAY), row(base-62*M), row(base-2*M), row(base, True), row(base+M, True),
                  row(base+2*M, d=-1), row(base+3*M, high=0), row(base+DAY)]
        counts, pairs = events.match_minutes(sample)
        self.assertEqual(counts["pairs"], 2)
        self.assertEqual([p["control"]["t"] for p in pairs], [base-DAY, base+DAY])
        counts, pairs = events.match_minutes([row(START-DAY), row(START, True), row(START+DAY, d=-2),
                                               row(START+2*DAY, high=0), row(START+3*DAY+60*M)])
        self.assertEqual(counts["no_control"], 1)
        self.assertIsNone(pairs[0]["control"])
        self.assertEqual(events.take_nearest([-62*M, -61*M, 62*M], 0), -62*M)

    def test_horizons_mature_path_and_no_padding(self):
        bars = grid(2*M, 62*M)
        bars[7*M] = bar(7*M, 102)
        self.assertEqual(events.minute_result(bars, 0, 1, 5, 7*M-1)["state"], "pending")
        x = events.minute_result(bars, 0, -1, 5, 7*M)
        self.assertEqual(x["directional_bp"], -200)
        self.assertAlmostEqual(x["rv_bp"], log(1.02)*10000)
        bars[8*M] = empty(8*M)
        self.assertEqual(events.minute_result(bars, 0, 1, 5, 62*M)["state"], "scored")
        self.assertEqual(events.minute_result(bars, 0, 1, 15, 62*M)["state"], "missing")
        self.assertEqual(events.minute_result(bars, 0, 1, 60, 62*M)["state"], "missing")


class Ranges(unittest.TestCase):
    def test_closed_input_and_target_grid(self):
        bars = grid(-60*M, 62*M)
        bars[-60*M], bars[M], bars[61*M], bars[62*M] = (bar(-60*M, 150), bar(M, 1000),
                                                           bar(61*M, 101), bar(62*M, 999))
        a = ranges.observation(bars, 0, 61*M-1)
        self.assertIsNone(a["y"])
        self.assertEqual(a["x"][0], 0)
        self.assertAlmostEqual(a["x"][1], abs(log(100/150))*10000)
        b = ranges.observation(bars, 0, 61*M)
        self.assertEqual(b["y"], 100)
        bars[3*M] = empty(3*M)
        c = ranges.observation(bars, 0, 61*M)
        self.assertEqual((c["x"], c["state"]), (b["x"], "missing_target"))
        bars[-60*M] = empty(-60*M)
        self.assertEqual(ranges.observation(bars, 0, 61*M)["state"], "missing_both")

    def test_penalty_and_constant_predictor(self):
        fit = ranges.fit([dict(x=(0, 1), y=1), dict(x=(2, 1), y=5)], 2)
        self.assertEqual(fit["scales"], [1., 0.])
        self.assertAlmostEqual(fit["slopes"][0], 4/3)
        self.assertAlmostEqual(ranges.forecast(fit, (2, 999)), 3+4/3)
        self.assertEqual(ranges.forecast(fit, (-100, 1)), 0.)

    def test_test_labels_cannot_enter_fit_and_gate_is_all_or_none(self):
        h = ranges.HOUR
        rows = [dict(t=i*h, due=i*h+61*M, x=(i%5, 3, i%7, .5), y=i%11, state="scored")
                for i in range(8021)]
        window = [("test", 8001*h, 8021*h)]
        rows[8020]["state"] = "missing_target"
        folds, passed = ranges.walk_forward(rows, window)
        self.assertTrue(passed)
        self.assertEqual((folds[0]["train"], folds[0]["excluded_immature"]), (8000, 1))
        initial = rows[8001]["pred"]
        rows[8000]["y"] = rows[8001]["y"] = rows[8010]["y"] = 1e9
        ranges.walk_forward(rows, window)
        self.assertEqual(rows[8001]["pred"], initial)
        rows[8019]["state"] = "missing_input"
        self.assertFalse(ranges.walk_forward(rows, window)[1])
        self.assertNotIn("pred", rows[8001])
        self.assertFalse(ranges.fold_plan(rows, [("short", 8000*h, 8021*h)])[0]["passed"])


class Evidence(unittest.TestCase):
    def test_gate_precedes_labels(self):
        with patch.object(study, "check_lock"), patch.object(study, "verify_audit", side_effect=ValueError),                 patch.object(study, "evaluate") as calc, self.assertRaises(ValueError):
            try:
                study.compute("x")
            finally:
                calc.assert_not_called()

    def test_confidence_gate_and_daily_zero(self):
        seq = [(START+i*DAY, -1) for i in range(10)]
        self.assertEqual(reporting.inference(seq, START, START+10*DAY, .95, False)["direction"], "insufficient")
        self.assertEqual(reporting.inference(seq, START, START+10*DAY, .975, True)["direction"], "negative")
        days = reporting.daily_csv({"h1": seq}, [], True).decode().splitlines()
        self.assertEqual(len(days), 1097)
        self.assertEqual(days[1].split(",")[-2:], ["", ""])
        self.assertEqual(days[-1].split(",")[-2:], ["0.0", "0"])

    def test_changed_code_lock_rejected_before_audit(self):
        with patch.object(study, "pinned"), patch.object(study, "checked_file", return_value=b"{}"), \
                patch.object(study, "verify_audit") as audit:
            with self.assertRaises(ValueError):
                study.compute(study.digest(b"{}"))
            audit.assert_not_called()

    def test_reproducible_evidence_pack(self):
        self.assertEqual(study.pack([{"a": 3, "b": 1}]), study.pack([{"b": 1, "a": 3}]))
