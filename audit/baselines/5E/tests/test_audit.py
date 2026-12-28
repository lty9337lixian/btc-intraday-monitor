import tempfile
import unittest
from pathlib import Path

from monitor.audit import audit, distribution, interruptions, latency
from monitor.feed import STEP
from monitor.storage import DB
from tests.test_monitor import T, candle


class TrialAuditTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = DB(Path(folder.name))
        self.addCleanup(self.db.close)

    def test_missing_seconds_include_missing_rows(self):
        self.db.second(T, {"reason": "clock"})
        self.db.second(T+2000, {"i10": 0})
        self.db.second(T+4000, {"reason": "sync"})
        gaps = interruptions(self.db.conn, T, 6)
        self.assertEqual([n for _, n in gaps], [2, 3])
        self.assertEqual(interruptions(self.db.conn, T, 0), [])

    def test_rest_repair_is_not_a_timely_websocket_close(self):
        for origin, delay, buy in [("ws", 11500, 22), ("rest", 12000, 25), ("ws", 14000, 27)]:
            self.db.save_bars("perp", [candle(b=buy)], origin, T+delay, clock=lambda: T+delay+1)
        self.db.save_bars("perp", [candle(T+STEP)], "rest", T+STEP+1, clock=lambda: T+STEP+2)
        lags = latency(self.db.conn, "perp", T, T+STEP)
        self.assertEqual(lags["first_received_ms"]["n"], 1)
        self.assertEqual(lags["first_ready_ms"]["max"], 11501)
        self.assertEqual(lags["ready_by_cutoff"], 0)

    def test_elapsed_is_not_coverage_and_offline_is_visible(self):
        self.db.conn.execute("INSERT INTO runs(started,stopped,budget) VALUES(?,?,?)",
                             (T-STEP,T+600000,900))
        r = audit(self.db)
        self.assertTrue(r["full_duration"])
        self.assertEqual(r["missing_points"], 2)
        self.assertEqual(r["book_invalid_seconds"], 900)
        self.assertEqual(r["results"], {"absent": 2})
        self.assertEqual(r["book_gap_windows"][0][1], 900)
        self.assertIsNone(r["estimated_raw_bytes_72h_plus_24h"])

    def test_percentiles_use_nearest_rank(self):
        self.assertEqual(distribution([])["n"], 0)
        self.assertEqual(distribution(range(1, 21))["p95"], 19)
        self.assertEqual(distribution([8, 1, 2])["median"], 2)
