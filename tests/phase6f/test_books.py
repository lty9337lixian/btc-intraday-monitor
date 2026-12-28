"""Event-time and depth evidence tests. No live input."""
from dataclasses import replace
from decimal import Decimal as D
import unittest
from monitor.phase6f.books import Book, View, aggregate, grid, segment
from monitor.phase6f.f2 import describe, measure, csv_bytes

T = 1797206410000


def view(s=0,buy="4",sell="5"):
    return View(T+s-200,D("9999"),D("10001"),D(9900),D(10100),
                {D(9999):D(buy),D(9994):D(80)},{D(10001):D(sell),D(10006):D(90)})


def calc(net=100000,views=None,gap=500,missing=False,n=2):
    return measure(T,("trial",gap,views or [view(),view(2000,"2","3"),view(7000,"3","5")]),
                   [n,D(max(net,0)),D(max(-net,0))],missing)


def trade(i,m,flag="false"):
    return f"{i},1.2,0.5,0.6,{T+m},{flag}\n".encode()


def book():
    return Book(dict(lastUpdateId=100,bids=[["10","1"],["9","2"]],
                     asks=[["11","3"],["12","4"]]),"test")


def update(t,i,pu,qty):
    return t+10,dict(T=t,E=t,s="BTCUSDT",e="depthUpdate",U=i,u=i,pu=pu,
                     b=[],a=[["11",qty]])


class Tests(unittest.TestCase):
    def test_exact_boundary_does_not_leak(self):
        ticks,values = segment(book(),[update(T-2,100,99,"2"),update(T,101,100,"3"),
                                      update(T+2000,102,101,"4"),update(T+4000,103,102,"4"),
                                      update(T+6000,104,103,"4"),update(T+7000,105,104,"5")],True)
        self.assertEqual(grid(ticks[0],ticks[-1]),[T])
        self.assertEqual([v.asks[D(11)] for v in values.values()],[2,3,4])

    def test_no_splice(self):
        self.assertEqual(grid(T,T+7000),[])
        self.assertEqual(grid(T-10,T+6999),[])
        self.assertEqual(grid(T-10,T+17000),[T,T+10000])

    def test_disconnected_book(self):
        self.assertRaises(ValueError,segment,book(),[update(T-2,100,99,"2"),update(T,102,101,"3")],True)

    def test_backwards_book_time(self):
        self.assertRaises(ValueError,segment,book(),[update(T,100,99,"2"),update(T-1,101,100,"3")],True)

    def test_official_day_direction_and_boundaries(self):
        tape=[trade(1,-1),trade(2,0),trade(3,1999,"true"),trade(4,2000)]
        rows,bad,info=aggregate(tape,T-10000,[T])
        self.assertEqual(rows[T],[2,D("0.6"),D("0.6")])
        self.assertFalse(bad)
        self.assertEqual(info["records"],4)

    def test_hole_and_unbounded_end(self):
        for tape in ([trade(1,-1),trade(3,2000)],[trade(1,0),trade(2,2001)],
                     [trade(1,-1),trade(2,1999)]):
            self.assertEqual(aggregate(tape,T-10000,[T])[1],{T})
        tape=[trade(1,-1),trade(2,2000),trade(4,5000)]
        self.assertFalse(aggregate(tape,T-10000,[T])[1])

    def test_conflict_in_day(self):
        self.assertRaises(ValueError,aggregate,[trade(1,-1),trade(1,0)],T-10000,[T])
        self.assertRaises(ValueError,aggregate,[trade(1,1),trade(2,0)],T-10000,[T])

    def test_large_inclusive_and_sides(self):
        a,b = calc(),calc(-99999)
        self.assertEqual((a["group"],a["removed_pct"],a["restored"]),("large",40,True))
        self.assertEqual((b["group"],b["removed_pct"],b["restored"]),("small",50,False))
        self.assertEqual(describe([a,b])["restored"],1)

    def test_same_band_when_mid_moves(self):
        x = replace(view(2000),bid=D(10006),ask=D(10008),asks={D(10008):D(99)})
        a = calc(views=[view(),x,view(7000)])
        self.assertEqual(a["after"],"0")
        self.assertTrue(a["left_band"])
        self.assertEqual(a["move2_bp"],7)
        self.assertEqual(calc(-500,views=[view(),x,view(7000)])["move2_bp"],-7)

    def test_nulls(self):
        x = calc(views=[view(),view(2000),view(7000)])
        self.assertIsNone(x["restored"])
        self.assertTrue(all(v is None for v in describe([])["median"].values()))
        self.assertEqual(calc(0,n=0)["status"],"empty")
        self.assertEqual(calc(0)["status"],"balanced")
        self.assertNotIn("net",calc(missing=True))
        self.assertIn(b"trade_gap",csv_bytes([x,calc(missing=True)]))

    def test_quality_filters(self):
        self.assertEqual(calc(gap=751)["status"],"depth_gap")
        self.assertEqual(calc(gap=750)["status"],"ok")
        for f,reason in [(replace(view(),at=T),"stale"),(replace(view(),at=T-501),"stale"),
                         (replace(view(),low=D("9995.1")),"uncovered"),
                         (replace(view(),high=D("10004.9")),"uncovered"),
                         (view(sell="0"),"empty_before")]:
            self.assertEqual(calc(views=[f,view(2000),view(7000)])["status"],reason)
