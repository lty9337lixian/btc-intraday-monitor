import unittest
from copy import deepcopy
from monitor.phase6g import short_window as s
from .test_g2 import slot, T, ORIGIN, at


class ReadbackTiming(unittest.TestCase):
    def setUp(self):
        self.x = dict(t=T,synced_ms=21500,all_clock_bound_ms=1600)
        self.q = dict(item=dict(created=T+23500,observed=T+26500),before=at(22500),after=at(26500))
        self.phase = s.m.clockproof.extended(slot(T))

    def trace(self):
        entries=s.extend(ORIGIN,self.x,self.phase,at(21500),self.q)
        s.m.pilot.timeline(ORIGIN,entries)

    def test_exact_after_and_before(self):
        self.trace()
        self.q["item"]["observed"]-=1
        self.assertRaises(ValueError,self.trace)
        self.q["item"]["observed"]+=1
        self.q["item"]["created"]=T+20899
        self.assertRaises(ValueError,self.trace)

    def test_reversal_and_global_drift(self):
        self.q["before"]=at(21499)
        self.assertRaises(ValueError,self.trace)
        self.q["before"]=at(22500)
        self.q["after"][1]+=101
        self.assertRaises(ValueError,self.trace)
        self.q["after"][1]-=101
        self.phase=deepcopy(self.phase)
        self.phase["before"]["perp"]["begin"][1]-=64
        self.q["after"][1]+=45
        self.assertRaises(ValueError,self.trace)

    def test_wrong_trial_or_sync(self):
        self.assertRaises(ValueError,s.audit)
        self.x["synced_ms"]-=1
        self.assertRaises(ValueError,self.trace)
        self.x["synced_ms"]+=1
        self.q["extra"]=0
        self.assertRaises(ValueError,self.trace)
