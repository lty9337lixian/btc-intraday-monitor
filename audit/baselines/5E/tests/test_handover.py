import json
from monitor.decision import resume
from monitor.rules import VERSION, HOUR
from monitor.feed import STEP
from monitor.storage import DB
from tests.test_monitor import T
import tempfile
from pathlib import Path
import unittest


class HandoverTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db=DB(Path(folder.name))
        self.addCleanup(self.db.close)
        self.path=self.db.directory/"handover.json"
        self.seed=dict(version=VERSION,event_t=T,last_t=T+2*STEP,until=T+HOUR,kind="same")
        self.path.write_text(json.dumps(self.seed))

    def test_handover_without_importing_decisions(self):
        t,g=resume(self.db,T+2*STEP+35000)
        self.assertEqual(t,T+3*STEP)
        self.assertEqual(g.accept(t,.6,-.4,.2),"cooldown")
        self.assertEqual(g.accept(T+HOUR,.6,-.4,.2),"opp")
        self.assertEqual(self.db.conn.execute("select count(*) from decisions").fetchone()[0],0)

    def test_does_not_shorten_newer_cooldown(self):
        self.db.record(VERSION,T+4*STEP,"same",T+4*STEP+HOUR,1,{},False)
        self.assertEqual(resume(self.db,T+4*STEP+50000)[1].until,T+4*STEP+HOUR)

    def test_refuse_future_or_mismatched_handover(self):
        with self.assertRaises(ValueError):
            resume(self.db,T)
        self.path.write_text(json.dumps(dict(self.seed,version="wrong")))
        with self.assertRaises(ValueError):
            resume(self.db,T+3*STEP)
