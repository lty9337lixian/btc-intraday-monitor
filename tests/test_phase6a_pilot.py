import unittest
from decimal import Decimal

from monitor.history import PILOT
from monitor.feed import STEP
from monitor.phase6a.pilot import replay, label, check_events
from monitor.phase6a.statistics import DAY, daily_grid, estimate, quantile, interval


class Pilot(unittest.TestCase):
    @unittest.skipUnless(all((PILOT / (m + ".csv.gz")).is_file() for m in ("spot", "perp")),
                         "raw 91-day pilot is local only")
    def test_pilot(self):
        result = replay()
        self.assertEqual(result["original_cache_only"]["n"], 102)
        self.assertEqual(result["estimate"]["n"], 103)
        self.assertEqual(result["estimate"]["active_days"], 57)
        self.assertAlmostEqual(result["estimate"]["mean_bp"], 1.1369830428)
        self.assertEqual([round(x, 2) for x in result["estimate"]["ci_bp"]], [-6.36, 9.15])

    def test_maturity_and_missing(self):
        prices = {2 * STEP: Decimal(10), 14 * STEP: Decimal("10.1")}
        self.assertIsNone(label(prices, 0, 1, 14 * STEP - 1))
        self.assertEqual(label(prices, 0, -1, 14 * STEP), -100)
        self.assertIsNone(label({}, 0, 1, 14 * STEP))

    def test_empty_days_and_truncated_block(self):
        self.assertEqual(daily_grid([(0, -1), (0, 1)], 0, 2*DAY), [(0., 2), (0., 0)])
        self.assertEqual(estimate([(i*DAY, -1) for i in range(8)], 0, 8*DAY)["ci_bp"], [-1, -1])
        self.assertIsNone(interval([(0., 0)]*10 + [(1., 1)]))
        self.assertEqual(quantile([0, 10], .25), 2.5)
        with self.assertRaises(ValueError):
            daily_grid([(DAY, 1)], 0, DAY)

    def test_wrong_pair(self):
        row = ["utc", *([.5]*6), "opp", "origin"]
        changed = [*row[:-1], "different"]
        with self.assertRaises(ValueError):
            check_events([row]*526, [row]*525 + [changed])
