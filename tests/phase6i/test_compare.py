from itertools import product
import unittest
from monitor.phase6i import compare as c,score


def rows():
    return [dict(ms=i,marked_a=a,marked_b=b,high=y,p_a=.4,p_b=.6)
            for i,(a,b,y) in enumerate([(1,1,None),(1,0,None),(0,1,1),(0,1,None),(0,0,0)])]


class Evaluation(unittest.TestCase):
    def test_binary_bounds_by_enumeration(self):
        sample=rows()
        vals=[]
        for seq in product((0,1),repeat=3):
            it=iter(seq)
            filled=[dict(v,high=next(it)) if v["high"] is None else v for v in sample]
            vals.append(c.describe(filled)["delta_pp"])
        lo,hi=c.limits(sample)
        self.assertAlmostEqual(lo,min(vals))
        self.assertAlmostEqual(hi,max(vals))

    def test_identical_marks_same_unknown(self):
        sample=[dict(r,marked_b=r["marked_a"]) for r in rows()]
        self.assertEqual(c.limits(sample),[0,0])
        self.assertIsNone(c.describe(sample)["delta_pp"])

    def test_unknown_not_false(self):
        z=c.describe(rows())
        self.assertEqual((z['unknown'],z['high'],z['known']),(3,1,2))
        self.assertEqual(z["b"]["known"],1)
        self.assertEqual(z["b"]["false_alarms"],0)
        self.assertEqual(z["a"]["miss"],1)
        self.assertIsNone(z["a"]["rate"])
        self.assertAlmostEqual(z["brier_gain"],0)
        self.assertIsNone(c.describe([])["bounds_pp"][0])

    def test_duplicate_and_not_binary(self):
        self.assertRaises(ValueError,c.describe,rows()+rows())
        for vals in (dict(high=2),dict(marked_a=-1),dict(p_b=1.1)):
            self.assertRaises(ValueError,c.describe,[dict(rows()[0],**vals)])

    def test_guard_checks_independent(self):
        event=dict(known=49,marked=50,unknown=1,hits=10)
        o=dict(a=event,b=event,total=100,unknown=2,delta_pp=1,brier_gain=.2,bounds_pp=[.5,1])
        good=dict(delta_pp=.1)
        bad=dict(delta_pp=-.1)
        days=[good]*5
        def evaluate(x=o,d=days,k=days,t=days[:4]):
            return c.pass_conditions(x,d,k,t)
        self.assertTrue(all(evaluate().values()))
        self.assertFalse(evaluate(dict(o,unknown=3))["coverage"])
        self.assertFalse(evaluate(dict(o,b=dict(event,marked=49)))["coverage"])
        self.assertFalse(evaluate(dict(o,b=dict(event,hits=9)))["hit_count"])
        self.assertFalse(evaluate(dict(o,bounds_pp=[0,2]))["worst_case"])
        self.assertFalse(evaluate(dict(o,brier_gain=0))["brier"])
        self.assertFalse(evaluate(d=days[:3]+[bad,bad])["four_days"])
        self.assertFalse(evaluate(t=days[:3]+[bad])["omit_six_hours"])
        self.assertFalse(evaluate(k=days[:4]+[bad])["omit_day"])

    def test_actual_replay(self):
        from contextlib import redirect_stdout
        from io import StringIO
        with redirect_stdout(StringIO()):
            r=score.run()
        self.assertEqual(r["decision"],"stop_flow_trigger")
        full=r["all"]
        self.assertEqual((full["total"],full["high"],full["unknown"]),(945,234,0))
        self.assertEqual(full["both"]["n"],214)
        self.assertEqual(full["only_a"]["hits"],2)
        self.assertEqual(full["only_b"]["hits"],1)
        self.assertTrue(all(x["delta_pp"]<0 for x in r["omit_day"].values()))
        self.assertEqual(sum(x["total"] for x in r["omit_hour"].values()),3*945)
        self.assertEqual(sum(x["total"] for x in r["omit_day"].values()),4*945)
