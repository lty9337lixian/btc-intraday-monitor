import unittest
from pathlib import Path
import tempfile
from unittest.mock import patch
from zipfile import ZipFile
from monitor.phase6h import bounds as b
from .test_h1 import T


def trade(i,ms,maker,lag=25):
    t=T+ms
    return [t+lag,"trades",dict(T=t,E=t+1,t=i,e="trade",s="BTCUSDT",p="10",q="2",
                                m=maker,X="MARKET")]


class Ingress(unittest.TestCase):
    def test_lost_id_or_empty_interval(self):
        x=dict(ms=T,status="trade_gap")
        self.assertIsNone(b.stamp(x,None,(T+2000,2),0,0,0)["missing_ids"])
        self.assertEqual(b.stamp(x,(T-1,9),(T+2000,11),0,0,0)["missing_ids"],1)
        self.assertRaises(ValueError,b.stamp,x,(T-1,1),(T+2000,2),0,0,0)
        y=dict(x,status="empty",trades=0,buy="0",sell="0")
        z=b.stamp(y,(T-1,1),(T+2000,2),0,0,0)
        self.assertEqual(z["missing_ids"],0)
        self.assertIsNone(z["receipt_lag_ms"])

    def test_both_edges_strict_and_recompute_amount(self):
        x=dict(ms=T,status="ok",trades=1,buy="3",sell="0")
        for v in [(T,T+2000,3),(T-1,T+1999,3),(T-1,T+2000,2)]:
            self.assertRaises(ValueError,b.stamp,x,(v[0],2),(v[1],4),1,v[2],0)

    def test_snapshot_tape_and_depth_barrier(self):
        for a,d,t in ((500,2100,200),(3000,2100,200),(200,3200,300)):
            x=dict(ms=T,status="ok",trades=2,buy="20",sell="20")
            frames=[[T+a,"snapshot",{}],[T+1999,"depth",dict(T=T+1990)],
                    [T+d,"depth",dict(T=T+2000)],trade(4,-5,False),trade(5,0,False),
                    trade(6,1999,True),trade(7,2000,False,t)]
            frames.sort(key=lambda z:z[0])
            b.received([x],frames)
            self.assertEqual(x["receipt_lag_ms"],max(a-2000,d-2000,t))
            self.assertEqual(x["right_id"],7)

    def test_archive_quote_and_separate_spans(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/b.c.NAME
            data="id,price,qty,quote_qty,time,is_buyer_maker\n"
            for i,t in enumerate([-1,0,1999,2000,9999,12000]):
                data+=f"{i+1},99,2,198,{T+t},{str(t==0).lower()}\n"
            with ZipFile(path,"w") as z:
                z.writestr(b.c.NAME[:-4]+".csv",data)
            a=dict(ms=T,status="ok",trades=2,buy="198",sell="198")
            e=dict(ms=T+10000,status="empty",trades=0,buy="0",sell="0")
            with patch.object(b.c,"ZIP",path):
                b.daily([a,e])
                self.assertEqual((a["left_id"],a["right_id"],e["left_id"],e["right_id"]),(1,4,5,6))
                a["buy"]="99"
                self.assertRaises(ValueError,b.daily,[a,e])
