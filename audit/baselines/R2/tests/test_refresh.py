import tempfile
import unittest
from pathlib import Path
from monitor.depth import Archive, Book, Gap, refreshed, replay
from monitor.storage import DB
from tests.test_monitor import T, book, diff


def wider(last=13):
    result = book().snapshot()
    result["bids"].append(["98", "3"])
    result["asks"].append(["102", "6"])
    result["lastUpdateId"] = last
    return result


class RefreshTests(unittest.TestCase):
    def setUp(self):
        self.b = book()
        self.stream = [(T, diff()), (T+100, diff(16, 15, 14, T+100, b=[["99.99","5"]]))]
        for ts, e in self.stream:
            self.b.apply(e, ts)

    def test_verified_recentre_keeps_original_sequence(self):
        candidate = refreshed(self.b, wider(), self.stream)
        self.assertGreater(candidate.margin_bp(), self.b.margin_bp())
        self.assertEqual(candidate.generation, self.b.generation)
        self.assertEqual(candidate.last, 16)
        for k in ("i5", "i10", "i20", "received", "exchange"):
            self.assertEqual(candidate.summary(T+100)[k], self.b.summary(T+100)[k])

    def test_future_snapshot_waits(self):
        self.assertIsNone(refreshed(self.b, wider(18), self.stream))

    def test_reject_partial_or_broken_stream(self):
        for events in [self.stream[:-1], self.stream[1:],
                       [self.stream[0], (T+100, diff(16, 15, 13, T+100))]]:
            with self.assertRaises(Gap):
                refreshed(self.b, wider(), events)

    def test_overlap_must_match_every_level(self):
        snap = wider()
        snap["asks"][1][1] = "3"
        with self.assertRaisesRegex(Gap, "refresh_mismatch"):
            refreshed(self.b, snap, self.stream)
        snap = wider()
        snap["asks"].append(["100.001","1"])
        with self.assertRaisesRegex(Gap, "refresh_mismatch"):
            refreshed(self.b, snap, self.stream)

    def test_insufficient_coverage_never_stitched(self):
        narrow = book(.05)
        narrow.apply(diff(), T)
        with self.assertRaisesRegex(Gap, "refresh_coverage"):
            refreshed(narrow, wider(), self.stream)

    def test_new_checkpoint_replay_with_same_socket(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = DB(Path(tmp))
            try:
                log = Archive(db)
                b = book()
                for t, event in self.stream:
                    log.ingest(b, event, t)
                new = refreshed(b, wider(), self.stream)
                log.close()
                log.ingest(new, diff(18, 17, 16, T+200), T+200)
                log.close()
                segments = [replay(p) for p in sorted(log.dir.glob("*.gz"))]
                self.assertEqual([n for n, _ in segments], [2,1])
                self.assertEqual(segments[-1][1].snapshot(), new.snapshot())
            finally:
                db.close()
