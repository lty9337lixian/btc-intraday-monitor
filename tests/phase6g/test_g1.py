"""Synthetic exchange-time checks and local study boundaries."""
from datetime import date
from decimal import Decimal as D
from io import BytesIO
import unittest

from monitor.phase6g import crossday as w, fine

T = w.midnight(date(2026,12,14))


def rows():
    return [(str(p),str(abs(p)*100),str(abs(p)*100*(99 if p<0 else 101)))
            for p in sorted(w.LEVELS)]


def book(t,qty):
    return (t,(D(qty[0]),D(qty[1])))


def frames():
    return dict(book(T+i,v) for i,v in [(2000,(2,3)),(32000,(1,1)),(63000,(1,4))])


def one(f=None):
    v = frames() if f is None else f
    return {T:w.schedule(v,T)[T]}


def trade(i,offset,m="false"):
    return f"{i},10,4,40,{T+offset},{m}\n".encode()


def values(lines):
    r = w.amounts(BytesIO(b"id,price,qty,quote_qty,time,is_buyer_maker\n"+b"".join(lines)),T,one())
    return r


class Crossday(unittest.TestCase):
    def test_band_sign_and_order(self):
        self.assertEqual(w.frame(rows()),(D(20),D(20)))
        z=rows()
        self.assertIsNone(w.frame(z+z[:1]))
        self.assertIsNone(w.frame(z[:-1]))
        z[6]=("0.20","20","900")
        self.assertIsNone(w.frame(z))
        z[6]=("0.20","102","10302")
        self.assertIsNone(w.frame(z))

    def test_slots_not_reconstituted(self):
        v=frames()
        self.assertEqual(one()[T]["seconds"],29)
        v[T+33000]=(3,4)
        self.assertEqual(one(v)[T]["status"],"multiple_frames")
        del v[T+32000]
        v[T+34000]=v.pop(T+33000)
        self.assertEqual(one(v)[T]["status"],"missing_or_mistimed")
        v[T+30000]=None
        self.assertEqual(one(v)[T]["status"],"invalid_frame")
        self.assertEqual(len(w.schedule(v,T)),720)

    def test_seconds_exclude_both_endpoints(self):
        s,b,n=values([trade(1,2999),trade(2,3000),trade(3,31999,"true"),trade(4,32000)])
        self.assertEqual(s[T],[2,D(40),D(40)])
        self.assertFalse(b)
        self.assertEqual(n["trades"],4)

    def test_unbounded_and_holes(self):
        for a in ([trade(1,3000),trade(2,33000)], [trade(1,2950),trade(2,31000)],
                  [trade(1,2950),trade(3,33000)]):
            self.assertEqual(values(a)[1],{T})
        self.assertEqual(values([trade(1,1000),trade(2,32000),trade(4,33000)])[1],set())
        self.assertRaises(ValueError,values,[trade(2,3000),trade(1,4000)])

    def test_multiple_blocks_for_gap(self):
        r={k:dict(start=k+1000,stop=k+30000) for k in [T,T+w.BLOCK]}
        bad=set()
        w.interval_hole(r,T+29999,T+w.BLOCK+1000,bad)
        self.assertEqual(bad,set(r))

    def test_buy_and_sell_different_sides(self):
        x=w.score(one(),frames(),{T:[2,1450000,0]},set())[0]
        y=w.score(one(),frames(),{T:[2,0,1449999]},set())[0]
        self.assertEqual((x["group"],x["before"],x["restored"]),("high","3",True))
        self.assertEqual((y["group"],y["before"],y["restored"]),("normal","2",False))

    def test_nonobservations(self):
        self.assertEqual(w.score(one(),frames(),{},set([T]))[0]["status"],"unbracketed_or_jump")
        self.assertEqual(w.score(one(),frames(),{T:[0,0,0]},set())[0]["status"],"empty")
        self.assertEqual(w.score(one(),frames(),{T:[2,10,10]},set())[0]["status"],"balanced")
        v=frames()
        v[T+32000]=(D(3),D(5))
        a=w.score(one(v),v,{T:[2,1,0]},set())[0]
        self.assertFalse(a["drop"])
        self.assertIsNone(a["restored"])

    def test_equal_strata_do_not_pool(self):
        def row(s,g,y):
            return dict(day="day",side=s,group=g,drop=y,restored=False,
                        removed_pct=0,status="ok",trades=1)
        v=[row("sell","high",True)]*10+[row("sell","normal",False),
            row("buy","high",False),row("buy","normal",True)]
        r=w.summary(v)
        self.assertEqual((r["strata"],r["positive_strata"],r["strata_diff_pp"]),(2,1,0))
        self.assertIsNone(w.summary(v[:10])["strata_diff_pp"])
        self.assertIsNone(w.describe([])["median"])


class ShortTrial(unittest.TestCase):
    def test_prefix_and_suffix(self):
        ts=[T-1,T,T+1999,T+2000]
        v=[(t,i,D(123),i%2==0) for i,t in enumerate(ts)]
        self.assertEqual(fine.interval(ts,v,T),[2,D(123),D(123)])
        self.assertIsNone(fine.interval(ts[1:],v[1:],T))
        self.assertIsNone(fine.interval(ts[:-1],v[:-1],T))
        self.assertIsNone(fine.interval(ts[:1]+ts[2:],v[:1]+v[2:],T))

    def test_gap_without_flows(self):
        ts=[T-1,T+2000]
        a=[(ts[0],1,1,False),(ts[1],2,1,True)]
        self.assertEqual(fine.interval(ts,a,T),[0,D(0),D(0)])
        a[1]=(ts[1],4,1,True)
        self.assertIsNone(fine.interval(ts,a,T))

    def test_disconnect_kept(self):
        self.assertEqual(fine.sample(0,[[T,"attempt",0],[T+4,"end","TimeoutError"]])[1]["windows"],0)
        self.assertRaises(ValueError,fine.sample,1,[[T,"attempt",0],[T+4,"end","TimeoutError"]])

    def test_snapshot_timestamp_and_ladder(self):
        x=dict(T=T,E=T+5,lastUpdateId=100,bids=[["99","2"],["98","4"]],asks=[["101","2"]])
        events = [(T+200,dict(T=T+100,U=99,u=101))]
        fine.snapshot_guard(x,T+70,events)
        for bad in [dict(T=T+200,E=T+201),dict(T=T+600000,E=T+600001),dict(E=T-1),
                    dict(lastUpdateId=True),dict(lastUpdateId=102),dict(lastUpdateId=98),
                    dict(bids=x["bids"]+x["bids"][-1:]),dict(asks=[["101","0"]]),
                    dict(bids=x["bids"][::-1]),dict(asks=x["asks"]*1001)]:
            self.assertRaises(ValueError,fine.snapshot_guard,dict(x,**bad),T+70,events)

    def test_missing_snapshot_and_failure_code(self):
        from monitor.phase6g.capture import failure
        f=[[T,"attempt",0],[T,"start",None],[T+90000,"end","ok"]]
        self.assertEqual(fine.sample(0,f)[1]["status"],"no_snapshot")
        self.assertEqual(failure(ExceptionGroup("test",[ValueError("stream closed")])),"disconnected")
        self.assertEqual(failure(ConnectionError("private info")),"capture_error")

    def test_excluded_fill_does_not_bridge(self):
        z = [[T+i,"trades",dict(e="trade",s="BTCUSDT",t=i,p="10",q="2",m=True,
                                T=T+i,E=T+i,X="MARKET" if i!=2 else "ADL")] for i in (1,2,3)]
        a,n=fine.tape(z)
        self.assertEqual((n,[v[1] for v in a]),(1,[1,3]))
        self.assertRaises(ValueError,fine.tape,z+z[:1])
