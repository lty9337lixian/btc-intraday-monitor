"""Adversarial depth checks. Synthetic feeds only."""
import json
import tempfile
import unittest
from pathlib import Path

from monitor.depth import Archive, Book, Gap
from monitor.heatmap import Heatmap, window
from monitor.decision import at_cutoff
from monitor.storage import DB
from tests.test_monitor import T, book, diff


class DepthBoundaryAudit(unittest.TestCase):
    def test_same_id_conflict_survives_checkpoint(self):
        live=book()
        event=diff(b=[["99.99","1"]])
        live.apply(event,T)
        for b in (live, Book.restore(live.snapshot())):
            self.assertFalse(b.apply(dict(reversed(list(event.items()))),T+50))
            self.assertEqual(b.received,T)
            with self.assertRaisesRegex(Gap,"conflicting_update"):
                b.apply(diff(b=[["99.99","999"]]),T+51)
            self.assertFalse(b.synced)

    def test_true_deadline_and_duplicate_storm(self):
        b=book()
        b.apply(diff(),T)
        for i in (500,1000,1500,2000):
            self.assertFalse(b.apply(diff(),T+i))
        with self.assertRaisesRegex(Gap,"depth_timeout"):
            b.apply(diff(),T+2001)
        b=book()
        b.apply(diff(),T)
        self.assertTrue(b.apply(diff(15,15,14,T+2000),T+2000))
        with self.assertRaisesRegex(Gap,"depth_timeout"):
            b.apply(diff(16,16,15,T+1999),T+1999)

    def test_timeout_between_samples_invalidates_mean_and_column(self):
        folder=self.enterContext(tempfile.TemporaryDirectory())
        d=Path(folder)
        db=DB(d)
        self.addCleanup(db.close)
        arc=Archive(db)
        self.addCleanup(arc.close)
        hm=Heatmap(d)
        b=Book(dict(lastUpdateId=12,bids=[["90","1"],["99.99","1"]],
                    asks=[["100.01","1"],["110","1"]]),"before")
        for k in range(60):
            t=T-60000+k*1000
            if k==55:
                with self.assertRaisesRegex(Gap,"depth_timeout"):
                    arc.ingest(b,diff(100,100,b.last,t+89),t+89)
                arc.close()
                b=Book(dict(lastUpdateId=12,bids=[["90","1"],["99.99","1"]],
                            asks=[["100.01","1"],["110","1"]]),"after")
            if k not in (54,):
                event=diff(ts=t) if not b.synced else diff(b.last+1,b.last+1,b.last,t)
                at=t+90 if k==55 else t
                arc.ingest(b,event,at)
            sample=dict(b.summary(t+100),sampled=t+100)
            db.second(t,sample)
            hm.observe(b,sample)
        self.assertIsNone(at_cutoff(db,T)[-1]["book_60s"])
        frames={f["at"]//1000*1000:f for f in hm.recent}
        chart=json.loads(window(d,T+1000,5,frames))
        self.assertIsNone(chart["columns"][-1])
        self.assertIsNotNone(chart["columns"][-2])

    def test_outward_levels_are_ignored_but_wrong_side_is_a_gap(self):
        for change in (dict(b=[["102","1"]]),dict(a=[["98","1"]])):
            with self.assertRaisesRegex(Gap,"crossed_boundary"):
                book().apply(diff(**change),T)
        b=book()
        self.assertTrue(b.apply(diff(b=[["102","0"],["98","1"]],a=[["98","0"],["102","1"]]),T))
        self.assertEqual((min(b.bids),max(b.asks)),(99,101))

    def test_unserializable_numbers_are_rejected_before_sampling(self):
        for value in ("1e309","NaN","Infinity","-7","1e-999999"):
            b=book()
            with self.assertRaises(Gap):
                b.apply(diff(b=[["99.99",value]]),T)
            self.assertFalse(b.synced)
            self.assertNotIn("i10",b.summary(T))
