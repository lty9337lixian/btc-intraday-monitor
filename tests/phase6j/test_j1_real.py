import unittest
from unittest.mock import patch
from decimal import Decimal as D
from collections import Counter
from monitor.phase6j import score,base as b,predict,sources


class Evidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result=score.run()

    def test_actual(self):
        self.assertEqual(self.result["decision"],"do_not_promote")
        for g,total,high,ah,an,rh,rn,capped in [("later",780,184,85,179,89,188,12),
                                               ("earlier",1152,159,71,161,74,158,20)]:
            x=self.result["groups"][g]
            y=x["all"]
            self.assertEqual((y["total"],y["high"]),(total,high))
            self.assertEqual((y["a"]["hits"],y["a"]["marked"]),(ah,an))
            self.assertEqual((y["r"]["hits"],y["r"]["marked"]),(rh,rn))
            self.assertAlmostEqual(y["delta_pp"],100*(ah/an-rh/rn))
            self.assertEqual((x["capped"]["a"]["marked"],x["capped"]["r"]["marked"]),(capped,capped))
            self.assertFalse(x["eligible"])
            self.assertFalse(x["checks"]["brier"])
            self.assertEqual(len(x["omit_hour"]),4)
            self.assertEqual(len(x["omit_day"]),len(b.GROUPS[g]))

    def test_guard_before_valuation(self):
        with patch.object(score,"PRED","0"*64),patch.object(predict,"bars") as read:
            self.assertRaises(ValueError,score.run)
            read.assert_not_called()

    def test_score_boundary(self):
        t=10*b.M
        bars={t+j*b.M:(D(100),D(101),D(100),D(101)) for j in range(5)}
        r=dict(start=t,end=t+5*b.M,right=t-30000)
        self.assertEqual(score.outcome(r,bars,D(100),set())["high"],0)
        self.assertTrue(score.outcome(r,bars,D(90),{t+4*b.M})["exposed"])
        self.assertFalse(score.outcome(r,bars,D(90),{t+5*b.M})["exposed"])
        del bars[t+b.M]
        self.assertIsNone(score.outcome(r,bars,D(90),set())["high"])
        self.assertRaises(ValueError,score.outcome,dict(r,right=t-29999),bars,D(90),set())

    def test_all_mature_archives(self):
        self.assertEqual(predict.index(),sources.inventory())

    def test_grid_coverage(self):
        for k,v in b.strict_json((b.DOC/"J1_quality.json").read_bytes()).items():
            self.assertEqual(sum(v["reasons"].values()),8640)
            self.assertEqual(v["checked_minutes"],1440)
            self.assertEqual(v["grid_gaps"],v["reasons"]["id_gap"])
        rows,_,_,_=score.predictions()
        counts=Counter(r["group"] for r in rows)
        self.assertEqual(counts,{"later":780,"earlier":1152})
        for group in counts:
            seq=[r for r in rows if r["group"]==group]
            self.assertTrue(all(x["end"]<=y["ms"] for x,y in zip(seq,seq[1:])))
            for k in ("a","r"):
                chosen=[r for r in seq if r["cap_"+k]]
                self.assertTrue(all(v<=3 for v in Counter(r["day"] for r in chosen).values()))
                self.assertTrue(all(y["ms"]-x["ms"]>=60*b.M for x,y in zip(chosen,chosen[1:])))
                self.assertTrue(all(x["marked_"+k] for x in chosen))
