import unittest
from monitor.phase6h import selection as s
from .test_reaction import T,tape_row,sample,grouped


def early(a):
    return next(s.pre([(T+t,i,str(p).encode(),b"1",m) for i,t,p,m in a],T,1))


class Denominator(unittest.TestCase):
    def test_zero_net_separate_from_empty_and_still(self):
        a=tape_row()
        a[2]=(12,1900,100,True)
        for v,state in [(a,"balanced"),(tape_row(),"ok")]:
            self.assertEqual(early(v)["status"],state)
            self.assertEqual(sample(v)["status"],state)
        self.assertEqual(s.counts(["empty","empty","ok"])["balanced"],0)
        self.assertEqual(early([(1,-10,1,True),(2,2050,1,False)])["status"],"empty")

    def test_detect_survival_with_missing_later_tape(self):
        a=tape_row()
        a.pop(-2)
        self.assertEqual(early(a)["status"],"ok")
        final=sample(a)
        self.assertEqual(final["status"],"id_gap")
        d=s.compare([early(a)],[final])["detail"]["small_still"]
        self.assertEqual((d["before"],d["after"],d["bounds_pct"]),(1,0,[0,100]))

    def test_separate_tape_and_book_status(self):
        books=("ok","balanced","trade_gap")
        self.assertEqual(s.counts(["ok","trade_gap"],books),dict(ok=1,balanced=0,trade_gap=1))
        self.assertRaises(ValueError,s.counts,["trade_gap"])
        self.assertRaises(ValueError,s.counts,["id_gap"],books)

    def test_late_right_bracket_is_visible(self):
        a=tape_row()[:3]+[(13,8000,100,True)]
        self.assertTrue(early(a)["late_boundary"])
        self.assertEqual(sample(a)["status"],"stale")
        self.assertEqual(early(a[:-1])["status"],"unbracketed")

    def test_no_grid_drift_or_relabel(self):
        a=tape_row()
        for values in (dict(ms=T+1),dict(net="10000"),dict(side="sell")):
            self.assertRaises(ValueError,s.compare,[early(a)],[dict(sample(a),**values)])
        self.assertRaises(ValueError,s.compare,[early(a)],[])

    def test_segment_retention(self):
        v=[grouped("a","buy","large","along","a")]*2+[grouped("a","buy","large","still","b")]*3
        x=s.by_segment(v)
        self.assertEqual(x["large"]["one_or_two"],1)
        self.assertEqual(x["large"]["segment_pct"],50)
        self.assertEqual(x["large"]["overall_pct"],40)
        self.assertEqual(x["large"]["three_pct"],0)
        self.assertIsNone(x["small"]["three_pct"])
