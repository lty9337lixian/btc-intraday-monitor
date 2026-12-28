"""Frozen calibration, prospective clock, missing values, and likelihood algebra."""
from decimal import Decimal as D
from unittest.mock import patch
import math
import unittest
from monitor.phase6i import forecast as f, score, logit as m
from monitor.phase6i.base import DAYS,M,epoch
from .test_sampling import candidate,T


def row(t=T):
    return dict(candidate(t),history_bp=15)


class Model(unittest.TestCase):
    def test_strict_rank(self):
        self.assertEqual(m.quantile([2,4,1,3]),3)
        self.assertEqual(m.quantile([5,3,2,4,1]),4)
        self.assertRaises(ValueError,m.quantile,[])
        self.assertRaises(ValueError,m.quantile,[float('nan')])
        p=dict(center=[0],sd=[1],beta=[0,0],threshold=.5)
        self.assertEqual(m.predict(p,[18]),(.5,0))

    def test_scale_and_mirror(self):
        reference=row()
        mirror=dict(reference,net=-reference["net"])
        self.assertEqual(m.features(reference),m.features(mirror))
        a=m.features(dict(reference,gross=400000,imbalance=".5"))
        self.assertEqual(a[-1],.5)
        self.assertEqual(len(a),12)
        self.assertRaises(ValueError,m.features,dict(reference,delay=1001))
        self.assertRaises(ValueError,m.features,dict(reference,net=0))

    def test_phase_features(self):
        for i in range(6):
            x=m.features(dict(row(T+i*10000),delay=812))
            self.assertEqual(x[5:10],[int(i==t) for t in range(1,6)])
            self.assertEqual(x[10],.812)

    def test_constant_and_separable(self):
        z=m.fit([[5],[5],[5],[5]],[1,0,1,0])
        self.assertEqual(m.predict(z,[800]),(.5,0))
        f1=m.fit([[-1],[-1],[1],[1]],[0,0,1,1])
        self.assertAlmostEqual(f1["beta"][0],0)
        self.assertAlmostEqual(f1["beta"][1],4/(1+math.exp(f1["beta"][1])),places=7)
        self.assertEqual(m.probability(1000),1)
        self.assertEqual(m.probability(-1000),0)

    def test_bad_design(self):
        self.assertRaises(ValueError,m.fit,[[1],[2]],[0,0])
        self.assertRaises(ValueError,m.fit,[[1],[float("nan")]],[1,0])
        self.assertRaises(ValueError,m.fit,[[1],[1,2]],[0,1])
        self.assertRaises(ValueError,m.solve,[[1,1],[1,1]],[1,1])

    def test_cannot_learn_from_test_day(self):
        prices={str(d):{} for d in f.TRAIN}
        self.assertRaisesRegex(ValueError,"wrong training dates",f.calibrate,[dict(day=str(DAYS[-1]))],prices)
        self.assertRaisesRegex(ValueError,"unknown calibration",f.calibrate,
                               [dict(day=str(DAYS[0]),start=T)],prices)

    def test_pre_label_never_opens_later_bars(self):
        old=f.minutes.load
        seen=[]
        def guarded(d):
            self.assertIn(d,f.TRAIN)
            seen.append(d)
            return old(d)
        with patch.object(f.minutes,"load",side_effect=guarded),patch.object(f.inputs,"price_days") as later:
            fit,rows=score.prediction_lock()
            later.assert_not_called()
        self.assertEqual(seen,list(f.TRAIN))
        self.assertEqual(len(rows),945)
        self.assertEqual(fit["train"],565)
        self.assertEqual(fit["a"]["train_flags"],fit["b"]["train_flags"])
        self.assertTrue(all(set(r)==set(f.COLUMNS) for r in rows))

    def test_integrity_failure_before_outcome(self):
        with patch.object(score,"PRED","0"*64),patch.object(score.inputs,"price_days") as later:
            self.assertRaises(ValueError,score.run)
            later.assert_not_called()

    def test_price_gate(self):
        for key in ("price_diff","count_diff"):
            counts={"price_diff":0,"count_diff":0,key:1}
            with patch.object(f,"strict_json",return_value={"total":counts}):
                self.assertRaisesRegex(ValueError,"bar discrepancy",f.source_guard)

    def test_span_strict_and_half_open(self):
        day=str(DAYS[0])
        r=dict(day=day,start=T,right=T-30000,end=T+5*M)
        bar=(D(100),D(101),D(100),D(101))
        prices={day:{T+i*M:bar for i in range(5)}}
        z=score.outcomes([r],D(100),prices,{T+5*M})[0]
        self.assertEqual((z["high"],z["exposed"]),(0,False))
        z=score.outcomes([r],D("99.99"),prices,{T})[0]
        self.assertEqual((z["high"],z["exposed"]),(1,True))
        del prices[day][T+4*M]
        self.assertIsNone(score.outcomes([r],D(1),prices,set())[0]["high"])
        self.assertRaises(ValueError,score.outcomes,[dict(r,right=T-29999)],D(100),prices,set())
