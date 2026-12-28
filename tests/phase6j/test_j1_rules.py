"""Check failure paths, equality, shared unknowns and chronological caps."""
import asyncio
import unittest
from unittest.mock import patch
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from monitor.phase6j import base as b,baseline,sources,predict,compare
from monitor.phase6i import logit


def row(t,a=1,r=0,y=1):
    return dict(ms=t,day=str(t//b.DAY),p_a=.9,p_r=.4,marked_a=a,marked_r=r,
                cap_a=a,cap_r=r,high=y,exposed=False,outside="")


class Rules(unittest.TestCase):
    def test_cap_and_crossday(self):
        rows=[row(b.DAY+i*b.M,1,int(i>=1)) for i in (-15,1,45,61,105,165,230)]
        res=predict.cap(rows)
        self.assertEqual([r["cap_a"] for r in res],[1,0,1,0,1,1,0])
        self.assertEqual([r["cap_r"] for r in res],[0,1,0,1,0,1,0])

    def test_duplicates(self):
        self.assertRaises(ValueError,predict.cap,[row(1),row(1)])
        self.assertRaises(ValueError,compare.describe,[row(1),row(1)])

    def test_a_minus_r(self):
        rep=compare.describe([row(1),row(2,0,1,0),row(3,1,1,1),row(4,0,0,1)])
        self.assertEqual(rep["a"]["hits"],2)
        self.assertEqual(rep["r"]["hits"],1)
        self.assertEqual(rep["delta_pp"],50)
        self.assertEqual(rep["only_a"]["hits"],1)
        self.assertEqual(rep["only_r"]["hits"],0)
        self.assertEqual(rep["a"]["miss"],1)
        self.assertGreater(rep["brier_gain"],0)

    def test_shared_missing(self):
        r=compare.describe([row(1,1,1,None),row(2),row(3,0,1,0)])
        self.assertEqual(r["bounds_pp"],[50,50])
        self.assertFalse(compare.criteria(r,r,[r],[r],[r]*4)["complete"])
        self.assertIsNone(compare.describe([])["delta_pp"])
        self.assertIsNone(compare.describe([row(1)])["delta_pp"])

    def test_budget_integer_boundary(self):
        self.assertTrue(compare.close_counts(9,10))
        self.assertTrue(compare.close_counts(10,9))
        self.assertFalse(compare.close_counts(89,100))
        self.assertFalse(compare.close_counts(0,0))

    def test_majority_strict_and_absent_day(self):
        good=compare.describe([row(1),row(2,0,1,0)])
        tied=compare.describe([row(1,1,1,1)])
        flags=compare.criteria(good,good,[good,tied],[good]*2,[good]*4)
        self.assertFalse(flags["majority"])
        self.assertFalse(compare.evaluate([row(1)],["0","1"])["eligible"])

    def test_grid_alignment(self):
        self.assertEqual(len(b.DAYS),11)
        self.assertTrue(max(b.GROUPS["earlier"])<min(b.i.DAYS)<max(b.i.DAYS)<min(b.GROUPS["later"]))
        self.assertRaises(ValueError,sources.paths,b.i.DAYS[-1],"trades")
        self.assertRaises(ValueError,sources.paths,b.DAYS[2],"spot")
        self.assertRaises(ValueError,sources.paths,b.DAYS[0].replace(day=25),"1m")

    def test_sealed_import(self):
        with patch.object(sources.src,"download") as call:
            self.assertRaisesRegex(ValueError,"sealed",asyncio.run,sources.acquire())
            call.assert_not_called()

    def test_extreme_prices_and_counts(self):
        v=(D(1),D(3),D(1),D(2))
        predict.check({0:[*v,4]},{0:v},{0:4})
        self.assertRaises(ValueError,predict.check,{0:[*v,5]},{0:v},{0:4})
        self.assertRaises(ValueError,predict.check,{0:[*v,4]},{0:v[::-1]},{0:4})
        self.assertRaises(ValueError,predict.check,{},{0:v},{0:4})
        self.assertRaises(ValueError,list,predict.reconcile([(1,1,b"NaN")],{},[]))

    def test_missing_inputs_and_links(self):
        with TemporaryDirectory() as tmp,patch.object(b,"DATA",Path(tmp).resolve()):
            dst=b.DATA/"example"
            self.assertRaises(ValueError,b.deliver,{dst:b"exact"})
            b.deliver({dst:b"exact"},True)
            self.assertRaises(ValueError,b.deliver,{dst:b"other"},True)
            alias=b.DATA/"alias"
            alias.symlink_to(dst)
            self.assertRaises(ValueError,b.deliver,{alias:b"exact"},True)
            self.assertEqual(dst.read_bytes(),b"exact")

    def test_model_and_equal_cut(self):
        v=baseline.run()
        self.assertEqual(v["a"]["train_flags"],141)
        self.assertEqual(v["r"]["train_flags"],141)
        x=baseline.features({"history_bp":v["past_p75"]})
        self.assertEqual(logit.predict(v["r"],x)[1],0)
        self.assertGreater(v["r"]["beta"][1],0)
        self.assertEqual(len(v["a"]["beta"]),12)
        self.assertEqual(len(v["r"]["beta"]),2)
