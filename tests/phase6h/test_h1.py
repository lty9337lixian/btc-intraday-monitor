"""No private inputs, network requests or persistent writes."""
from copy import deepcopy
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monitor.phase6h import precision as p, collect as c, h1
from monitor.phase6h.base import encoded,bucket,output
from monitor.phase6f.books import View
from monitor.phase6f.f2 import measure
from monitor.phase6g.fine import interval

T=c.START


def view(t,mid="100",n="100",age=200):
    mid=D(mid)
    bid,ask=mid-D(".001"),mid+D(".001")
    return View(t-age,bid,ask,D(90),D(110),{bid:D(n)},{ask:D(n)})


def pair(net=100000,last="100",other="100.02"):
    frames=[view(T),view(T+2000,other,"45"),view(T+7000,last,"101")]
    trade=[1,D(max(net,0)),D(max(-net,0))]
    row=measure(T,("a",250,frames),trade,False)
    return p.add_prices(row,frames,"session")


def old():
    return dict(generation="g",lastUpdateId=80,exchange=0,received=0,synced=False,
                bottom="1",top="2001",bids=[[str(1000-i),"1"] for i in range(1000)],
                asks=[[str(1002+i),"2"] for i in range(1000)])


class Historical(unittest.TestCase):
    def test_exact_prior_and_duplicates(self):
        h=old()
        b=p.checkpoint(h,None,"g")
        self.assertEqual(len(b.asks),1000)
        for key,value in (("bottom","0.5"),("top","3000"),("lastUpdateId",True),
                          ("generation","x"),("synced",0),("received",T),("exchange",True)):
            self.assertRaises(ValueError,p.checkpoint,dict(h,**{key:value}),None,"g")
        for r in (["2.0","2"],["1","0"],["1","-1"],["1"],["1","NaN"]):
            q=deepcopy(h)
            q["bids"][-1]=r
            self.assertRaises(ValueError,p.checkpoint,q,None,"g")

    def test_continuation_requires_full_matching_book(self):
        h=dict(old(),received=T,exchange=T-2,synced=True)
        b=p.books.Book.restore(h)
        self.assertRaises(ValueError,p.checkpoint,h,None,"g")
        self.assertTrue(p.checkpoint(h,b,"g").synced)
        for values in (dict(received=T+1),dict(exchange=T-1),dict(lastUpdateId=79),
                       dict(bottom=".5"),dict(top="2200")):
            self.assertRaises(ValueError,p.checkpoint,dict(h,**values),b,"g")
        h["asks"][-1][1]="5"
        self.assertRaises(ValueError,p.checkpoint,h,b,"g")

    def test_foreign_file_or_confirmation(self):
        with TemporaryDirectory() as tmp:
            src=Path(tmp).resolve()/"inside"
            src.write_text("marker")
            dst=src.with_name("other")
            dst.symlink_to(src)
            with patch("monitor.phase6h.base.DATA",src.parent):
                self.assertRaises(ValueError,output,src,b"x",True)
                self.assertRaises(ValueError,output,dst,b"marker",True)
                self.assertRaises(ValueError,output,src.with_name("missing"),b"x")
                self.assertEqual(src.read_text(),"marker")

    def test_trade_inclusion_and_boundaries(self):
        times=[T-1,T,T+1000,T+1999,T+2000,T+3000]
        for gap in range(1,len(times)):
            v=[(t,10+i+int(i>=gap),D(10),i==1) for i,t in enumerate(times)]
            self.assertEqual(interval(times,v,T),None if gap<=4 else [3,D(20),D(10)])
        self.assertIsNone(interval(times[1:],v[1:],T))
        self.assertIsNone(interval(times[:4],v[:4],T))

    def test_new_vs_original_disjoint(self):
        r=pair()
        h1.check_samples([r],set())
        for rows,older in (([r,r],set()),([r],{T}),([],set())):
            self.assertRaises(ValueError,h1.check_samples,rows,older)
        for values in (dict(max_age_ms=250),dict(max_gap_ms=751),dict(side="sell"),
                       dict(at0=T),dict(at7=T+6400),dict(net="9"),dict(session="europe"),
                       dict(group="small"),dict(drop=False),dict(restored=None)):
            self.assertRaises(ValueError,h1.check_samples,[dict(r,**values)],set())

    def test_day_and_universe(self):
        d=T//86400000*86400000
        base="asia"
        for hr,after in ((7,"europe"),(13,"us"),(21,"other"),(24,"asia")):
            edge=d+hr*3600000
            self.assertEqual([bucket(edge-1),bucket(edge)],[base,after])
            base=after

    def test_observed_vs_empty(self):
        a=h1.stats([])
        self.assertIsNone(a["max_gap_ms"])
        self.assertEqual(a["usable"],0)
        rows=[pair(),pair(-100000),pair(-99999),dict(status="trade_gap")]
        b=h1.stats(rows)
        self.assertEqual((b["candidates"],b["usable"],b["large"],b["large_sell"]),(4,3,2,1))
        self.assertEqual((b["fast"],b["fast_sell"],b["large_fast_sell"]),(3,2,1))
        self.assertFalse(pair(other="100.01999")["fast"])
        self.assertTrue(pair(other="99.98")["fast"])

    def test_three_frames_strictly_before(self):
        a=pair()
        self.assertEqual([a[f"at{k}"]-T for k in (0,2,7)],[-200,1800,6800])
        for k in (0,2,7):
            frames=[view(T+i*1000,age=0 if k==i else 200) for i in (0,2,7)]
            self.assertRaises(ValueError,p.add_prices,a,frames,"session")

    def test_real_gap_includes_last_bracket(self):
        ticks=list(range(T-20,T+7000,250))+[T+7800]
        views={T+i:view(T+i) for i in (0,2000,7000)}
        x=p.cases("case",ticks,views)
        self.assertEqual(x[T][1],820)
        self.assertEqual(measure(T,x[T],[1,1,0],False)["status"],"depth_gap")
        self.assertFalse(p.cases("short",ticks[:-1],views))

    def test_failed_segment_preserved(self):
        frames=[[T,"attempt",0],[T+300,"end","timeout"]]
        rows,note=p.local_piece(0,frames)
        self.assertEqual((rows,note["failure"],note["windows"]),([],"timeout",0))

    def test_plan_and_no_minute_reselection(self):
        expected=dict(c.PLAN,created=T)
        self.assertEqual(p.trial_plan(encoded(expected)),T)
        for values in (dict(created=T-1),dict(created=T+3600000),dict(seconds=5),dict(count=7),
                       dict(extra=1),dict(symbol="BTC"),dict(protocol="unlocked")):
            self.assertRaises(ValueError,p.trial_plan,encoded(dict(expected,**values)))

    def test_wall_clock_jump_and_wrong_id(self):
        a=[[T,"attempt",0],[T+1,"start",None],[T+90001,"end","ok"]]
        self.assertEqual(p.envelope(a,0,T),T+90001)
        for i,v in ((0,T-15001),(1,T),(0,T+1)):
            self.assertRaises(ValueError,p.envelope,a,i,v)
        for k,v in ((0,[T,"attempt",False]),(1,[T-1,"start",None]),
                    (2,[T+120001,"end","ok"]),(1,[T+1,"trades",dict(T=T-6000,E=T)])):
            b=deepcopy(a)
            b[k]=v
            self.assertRaises(ValueError,p.envelope,b,0,T)

    def test_output_has_each_denominator(self):
        row=pair()
        bad=dict(row,ms=T+10000,status="trade_gap")
        r=h1.summary([row,bad],[dict(windows=2)],{},set(),{})
        self.assertEqual(sum(x["candidates"] for x in r["by_day_source"]),2)
        self.assertEqual(sum(x["usable"] for x in r["by_direction"]),1)
        self.assertEqual(r["by_session"]["us"]["reasons"],dict(ok=1,trade_gap=1))
        self.assertEqual(r["by_session"]["other"]["usable"],0)
        self.assertRaises(ValueError,h1.summary,[row,bad],[dict(windows=1)],{},set(),{})
