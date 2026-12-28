from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from monitor.decision import mature
from monitor.feed import STEP
from monitor.rules import HOUR, VERSION
from monitor.storage import DB
from tests.test_monitor import T, candle

class MatureLabelTests(TestCase):
    def setUp(self):
        path=Path(self.enterContext(TemporaryDirectory()))
        self.db=self.enterContext(closing(DB(path)))
        self.times=[T+i*2*HOUR for i in range(101)]
        self.now=self.times[-1]+14*STEP
        for t in self.times:
            self.db.record(VERSION,t,"same",t+HOUR,0,{"market":{"perp":{"ratio":1}}},False)

    def labels(self):
        return list(self.db.conn.execute("SELECT t,observed,body FROM labels ORDER BY t"))

    def endpoints(self,times,now):
        bars=[bar for t in times for bar in (candle(t+2*STEP),candle(t+14*STEP,price=95))]
        self.db.save_bars("perp",bars,"ws",now,clock=lambda:now)

    def test_first_hundred_missing_do_not_starve_the_next_event_or_change_its_label(self):
        last=self.times[-1]
        self.endpoints([last],self.now)
        mature(self.db,self.now-1)
        self.assertFalse(self.labels())
        mature(self.db,self.now)
        scored=self.labels()
        self.assertEqual([t for t,_,_ in scored],[last])
        self.assertEqual(json.loads(scored[0][2])["directional_change"],-.05)
        self.endpoints([T],self.now+1)
        self.db.save_bars("perp",[candle(last+14*STEP,price=105)],"rest",
                          self.now+1,clock=lambda:self.now+1)
        mature(self.db,self.now+1)
        self.assertEqual([t for t,_,_ in self.labels()],[T,last])
        self.assertEqual(self.labels()[1:],scored)

    def test_invalid_latest_revisions_are_skipped_without_scoring_older_revisions(self):
        self.endpoints(self.times,self.now)
        bad=[candle(t+2*STEP,price=0) for t in self.times[:-1]]
        self.db.save_bars("perp",bad,"rest",self.now,clock=lambda:self.now)
        mature(self.db,self.now)
        self.assertEqual([t for t,_,_ in self.labels()],self.times[-1:])

    def test_unusable_direction_neither_scores_nor_blocks_other_events(self):
        bodies=["{","{}",'{"market":null}']+[
            json.dumps({"market":{"perp":{"ratio":r}}}) for r in
            (None,"0.1",0,False,True,1.1,-1.1,float("inf"),float("nan"),-.25)]
        times=self.times[:len(bodies)]
        with self.db.conn:
            self.db.conn.executemany("UPDATE decisions SET body=? WHERE t=?",zip(bodies,times))
        self.endpoints(times,self.now)
        mature(self.db,self.now)
        labels=self.labels()
        self.assertEqual([t for t,_,_ in labels],times[-1:])
        self.assertEqual(json.loads(labels[0][2])["directional_change"],.05)

    def test_batch_still_takes_only_the_first_hundred_valid_events(self):
        self.endpoints(self.times,self.now)
        mature(self.db,self.now)
        self.assertEqual([t for t,_,_ in self.labels()],self.times[:100])
        mature(self.db,self.now+1)
        self.assertEqual([t for t,_,_ in self.labels()],self.times)
        self.assertEqual(self.labels()[-1][1],self.now+1)
