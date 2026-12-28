import json
import tempfile
import unittest
from pathlib import Path

from monitor.audit import audit
from monitor.capture import Capture
from monitor.daily import DAY_MS, checkpoint
from monitor.dashboard import snapshot
from monitor.feed import now_ms
from monitor.report import health
from monitor.storage import DB
from tests.test_monitor import T


class ServerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.db = DB(self.path)
        self.addCleanup(self.db.close)

    def run_row(self, start, stop=None, budget=None):
        with self.db.conn:
            self.db.conn.execute("INSERT INTO runs(started, stopped, budget) VALUES (?,?,?)",
                                 (start, stop, budget))

    def test_unbounded_process_keeps_live_heartbeat(self):
        start = now_ms()-20000
        self.run_row(start)
        capture = Capture(self.db, None, start, None)
        self.assertIsNone(capture.end)
        self.db.put_status("run", dict(state="active", continuous=True, start=start, end=None))
        self.assertTrue(snapshot(self.db, now_ms())["running"])
        self.assertFalse(snapshot(self.db, now_ms()+13000)["running"])
        data = audit(self.db)
        self.assertIsNone(data["scheduled_end_beijing"])
        self.assertEqual(data["state"], "running")
        self.assertFalse(data["full_duration"])

    def test_24h_across_restart_and_unrecorded_seconds(self):
        start = T+3000
        self.run_row(start, start+1000)
        self.run_row(start+900000)
        self.db.second(start, dict(i10=0))
        self.db.second(start+900000, dict(i10=.05))
        self.assertEqual(checkpoint(self.path, start+DAY_MS-1), 0)
        self.assertEqual(checkpoint(self.path, start+DAY_MS), 1)
        f = next((self.path/"reports").glob("quality-*.json"))
        saved = f.read_bytes()
        r = json.loads(saved)
        self.assertEqual(r["state"], "window_closed")
        self.assertEqual(r["expected_points"], 288)
        self.assertEqual(r["process_starts"], 2)
        self.assertEqual(r["book_invalid_seconds"], 86398)
        self.assertEqual(r["missing_points"], 288)
        self.assertEqual(checkpoint(self.path, start+DAY_MS+5), 0)
        self.assertEqual(checkpoint(self.path, start+3*DAY_MS), 2)
        self.assertEqual(f.read_bytes(), saved)

    def test_no_unbounded_flag_no_live_view(self):
        self.db.put_status("run", dict(state="active", end=None))
        self.assertFalse(snapshot(self.db, now_ms())["running"])

    def test_server_archive_limit_and_preserved_segments(self):
        archive=self.path/"depth"
        archive.mkdir()
        old=archive/"existing.ndjson.gz"
        old.write_bytes(b"unchanged")
        capture=Capture(self.db, None, T, None)
        self.assertEqual(capture.raw.cap, 8589934592)
        self.assertEqual(capture.raw.written, len(b"unchanged"))
        self.assertEqual(old.read_bytes(), b"unchanged")
        self.assertFalse(capture.raw.full)

    def test_local_limit_unchanged(self):
        self.assertEqual(Capture(self.db, None, T, 86400).raw.cap, 3221225472)

    def test_existing_local_trial_still_bounded(self):
        self.run_row(T, T+215000, 215)
        self.assertTrue(health(self.db)["full_duration"])
        self.assertEqual(checkpoint(self.path, T+DAY_MS), 0)
        self.assertEqual(Capture(self.db, None, T, 215).end, T+215000)
