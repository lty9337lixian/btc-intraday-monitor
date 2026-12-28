import unittest
from decimal import Decimal as D
from monitor.phase6h import reaction as r,book_paths as b,movement as m,trade_paths as tape
from .test_h1 import pair,T


def sample(events):
    return next(tape.windows([(T+time,i,str(price).encode(),b"1",side) for i,time,price,side in events],
                             T,"day",1))


def tape_row():
    return [(10,-50,100,False),(11,0,100,False),(12,1900,100,False),
            (13,2000,101,True),(14,2999,102,False),(15,3000,103,False),
            (16,6999,99,False),(17,7000,200,True)]


def grouped(day,side,size,outcome,seg="one"):
    return dict(day=day,side=side,size=size,outcome=outcome,next_bp=1,
                initial="still",segment=seg,late=None,late_bp=None)


class Reaction(unittest.TestCase):
    def test_endpoints_and_net(self):
        for k in (-1,1):
            self.assertEqual(r.classify(D(100000*k),D(100),D("100.005"))["initial"],"still")
            self.assertEqual(r.classify(D(100000*k),D(100),D("99.995"))["initial"],"still")
            self.assertEqual(r.classify(D(100000*k),D(100),D(100))["size"],"large")
            self.assertEqual(r.classify(D(99999*k),D(100),D(100))["size"],"small")
        self.assertEqual(r.classify(D(-1),D(100),D("100.0051"))["initial"],"against")
        self.assertRaises(ValueError,r.classify,D(0),D(100),D(101))

    def test_predictor_cannot_see_outcome(self):
        a=r.moves(D(1),D(100),D(101),D(102))
        b0=r.moves(D(1),D(100),D(101),D("100.9"))
        self.assertEqual(a["initial"],b0["initial"])
        self.assertEqual(b0["outcome"],"against")
        self.assertAlmostEqual(b0["next_bp"],-1000/101)
        self.assertEqual(r.moves(D(-1),D(100),D(101),D("100.9"))["outcome"],"along")

    def test_gap_and_no_recovery_as_feature(self):
        x=pair(last="99.9",other="100")
        self.assertTrue(b.event(x)["outside7"])
        y=pair(last="100",other="100")
        self.assertEqual(b.event(y)["initial"],b.event(x)["initial"])
        self.assertFalse(b.event(y)["outside7"])
        for values in (dict(at7=T+7000),dict(side="sell"),dict(restored=False),
                       dict(max_gap_ms=900),dict(left_band=True),dict(at2=T+1499)):
            self.assertRaises(ValueError,b.event,dict(y,**values))

    def test_no_values_remain_missing(self):
        self.assertIsNone(r.book_stats([])["equal_segment_pct"])
        self.assertIsNone(r.stats([])["median_bp"])
        self.assertIsNone(r.compare([])["equal_pp"])
        self.assertEqual(r.stats([grouped("a","buy","large","along")],delayed=True)["excluded"],1)

    def test_cluster_weights(self):
        x=[grouped("a","buy","large","along","1")]*20+[grouped("a","buy","large","against","2")]
        self.assertEqual(r.clustered(x)["equal_segment_pct"],50)
        self.assertNotEqual(r.stats(x)["along_pct"],50)

    def test_daily_equal_and_missing(self):
        rows=[grouped("a","buy","large","along")]*8+[grouped("a","buy","small","still"),
              grouped("a","sell","large","still"),grouped("b","buy","large","still"),
              grouped("b","buy","small","along")]
        z=r.compare(rows)
        self.assertEqual((z["pairs"],z["positive"],z["equal_pp"]),(2,1,0))
        self.assertEqual(z["leave_day_out"],{"a":-100,"b":100})
        self.assertEqual(r.compare(rows,delayed=True)["pairs"],0)

    def test_conditional_denominator(self):
        a=[grouped("a","sell","large",k) for k in ("along","against","still","still")]
        v=m.describe(a)
        self.assertEqual([v["move_pct"],v["given_move_pct"]],[50,50])
        self.assertIsNone(m.describe(a[-1:])["given_move_pct"])
        self.assertEqual(m.strata(a)["move_strata"]["n"],0)
        self.assertIsNone(m.contrast(a)["given_move_diff_pp"])

    def test_no_direction_claim_from_higher_variation(self):
        v=[grouped("a","buy","large",k) for k in ("along","against")]+[
              grouped("a","buy","small",k) for k in ("along","against","still","still")]
        z=m.strata(v)
        self.assertEqual((z["move_diff_pp"],z["given_move_diff_pp"]),(50,0))
        self.assertEqual(z["move_strata"]["positive"],1)


class TradeWindows(unittest.TestCase):
    def test_exact_time_edges(self):
        z=sample(tape_row())
        self.assertEqual((z["p0"],z["p2"],z["p3"],z["p7"]),("100","100","102","99"))
        self.assertEqual((z["net"],z["n"],z["initial"],z["outcome"]),("200",2,"still","against"))

    def test_right_left_and_holes(self):
        a=tape_row()
        self.assertEqual(sample(a[1:])["status"],"unbracketed")
        self.assertEqual(sample(a[:-1])["status"],"unbracketed")
        for i in range(1,7):
            self.assertEqual(sample(a[:i]+a[i+1:])["status"],"id_gap")

    def test_single_second_limits(self):
        a=tape_row()
        for t,expected in ((-1000,"ok"),(-1001,"stale")):
            a[0]=(10,t,100,False)
            self.assertEqual(sample(a)["status"],expected)
        a=tape_row()
        a[3]=(13,3000,100,False)
        a[4]=(14,3000,100,False)
        z=sample(a)
        self.assertTrue(z["late"] is None and z["p3"] is None and z["status"]=="ok")

    def test_empty_and_balanced(self):
        a=tape_row()
        a[2]=(12,1999,100,True)
        self.assertEqual(sample(a)["status"],"balanced")
        self.assertEqual(sample([(0,-10,100,False),(1,7100,101,True)])["status"],"empty")

    def test_retain_event_across_windows(self):
        z=list(tape.windows([(T+t,i,b"123",b"1",False) for i,t in
                 enumerate([-1,1900,6900,9800,11900,16900,17000])],T,"day",2))
        self.assertEqual([x["status"] for x in z],["ok","ok"])
        self.assertEqual([x["net"] for x in z],["123","123"])

    def test_bad_id_or_day_even_in_unused_tail(self):
        raw=[tape.HEADER]+[f"{i},3,2,6,{T+v},false".encode() for i,v in
                            ((1,2000),(2,7000),(3,8000),(3,9000))]
        def scan():
            stream=tape.records(iter(raw),T,dict(trades=0,id_jumps=0))
            list(tape.windows(stream,T,"day",1))
        self.assertRaises(ValueError,scan)
        raw[-1]=f"4,3,2,6,{T+86400000},false".encode()
        self.assertRaises(ValueError,scan)

    def test_p3_counterfactual_does_not_relabel(self):
        a=tape_row()
        b0=sample(a)
        a[4]=(14,2999,98,True)
        after=sample(a)
        self.assertNotEqual(after["late"],b0["late"])
        for k in ("initial","net","side","size","outcome","next_bp"):
            self.assertEqual(after[k],b0[k])
