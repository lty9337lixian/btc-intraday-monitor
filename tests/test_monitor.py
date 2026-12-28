from decimal import Decimal as D
import json
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from monitor.dashboard import snapshot
from monitor.decision import at_cutoff, resume, mature
from monitor.depth import Archive, Book, Gap, replay
from monitor.feed import Bar, STEP, SYMBOL, closed_kline, proxy
from monitor.rules import Gate, HOUR, MIN_OBS, VERSION, GRACE, bucket, flow, pairs, percentile, vwap
from monitor.storage import DB

T=1800000000000


def candle(t=T,q=100,b=60,price=100):
    return Bar(t,D(price),D(price),D(1),D(q),D(b))


def book(limit=1):
    return Book({"lastUpdateId":12,"bids":[["99.99","3"],[str(100-limit),"2"]],
                 "asks":[["100.01","1"],[str(100+limit),"2"]]},"test")


def diff(hi=14,lo=10,prev=9,ts=T,b=None,a=None):
    return dict(e="depthUpdate",s=SYMBOL,E=ts,u=hi,U=lo,pu=prev,b=b or [],a=a or [])


class FeedTests(unittest.TestCase):
    def test_no_auth_proxy(self):
        with patch.dict("os.environ",BTC_LOCAL_PROXY="http://test:dummy@127.0.0.1:2011"):
            self.assertIsNone(proxy())
        with patch.dict("os.environ",BTC_LOCAL_PROXY="http://example.org:3128"):
            self.assertIsNone(proxy())
        with patch.dict("os.environ",BTC_LOCAL_PROXY="http://127.0.0.1:1234"):
            self.assertEqual(proxy(),"http://127.0.0.1:1234")

    def test_ws_closed(self):
        k=dict(s=SYMBOL,i="5m",t=T-STEP,T=T-1,o="100",h="101",l="99",c="100",
               q="100",v="1",n=2,V=".6",Q="60",x=False)
        e=dict(s=SYMBOL,e="kline",k=k,E=T)
        self.assertIsNone(closed_kline(e))
        k["x"]=True
        self.assertEqual(closed_kline(e),candle())
        k["Q"]="100.001"
        with self.assertRaises(ValueError):closed_kline(e)
        k["Q"]="NaN"
        with self.assertRaises(ValueError):closed_kline(e)

    def test_ratio_is_weighted(self):
        bars={T:candle(q=10,b=10),T-STEP:candle(q=40,b=20),T-2*STEP:candle(q=50,b=10)}
        self.assertEqual(flow(bars,T),D("-.2"))
        del bars[T-STEP]
        self.assertIsNone(flow(bars,T))
        self.assertIsNone(flow({T-k*STEP:candle(q=0,b=0) for k in range(3)},T))

    def test_vwap_needs_whole_day(self):
        midnight=T//86400000*86400000
        self.assertIsNone(vwap({midnight+STEP*2:candle()},midnight+STEP*2))
        self.assertEqual(vwap({midnight+STEP:candle(q=115),midnight+STEP*2:candle(q=95)},midnight+STEP*2),"105.00")

    def test_quantile_and_strictness(self):
        self.assertIsNone(percentile(range(MIN_OBS-1),95,100))
        self.assertEqual(percentile(range(1,8641),95,100),8208)
        self.assertEqual(Gate().accept(T,.3,-.2,.3),"quiet")

    def test_cooldown_precedes_grouping(self):
        for x,g in [(None,"unknown"),(0,"zero"),(.3,"same"),(-.4,"opp")]:
            gate=Gate()
            self.assertEqual(gate.accept(T,.4,x,.2),g)
            self.assertEqual(gate.accept(T+STEP,.7,-.7,.1),"cooldown")
            self.assertEqual(gate.accept(T+HOUR,-.8,.3,.2),"opp")

    def test_gap_silence(self):
        g=Gate()
        self.assertEqual(g.accept(T,None,1,.4),"gap")
        self.assertEqual(g.accept(T+STEP,.2,1,None),"gap")
        self.assertEqual(g.accept(T+HOUR,.6,1,.2),"cooldown")
        self.assertEqual(g.accept(T+HOUR+STEP,.6,1,.2),"same")

    def test_pairs_unique(self):
        sample=[(2,"opp","a"),(1,"same","a"),(3,"same","a"),(1,"opp",None),(5,"opp","b")]
        self.assertEqual(pairs(sample),{1:2,2:1})
        self.assertIsNone(bucket(T,.2,.1,None,.1))


class DepthTests(unittest.TestCase):
    def test_bridge_drop_duplicate(self):
        b=book()
        self.assertFalse(b.apply(diff(10,8),T))
        self.assertTrue(b.apply(diff(),T))
        self.assertFalse(b.apply(diff(),T))
        self.assertEqual(b.last,14)

    def test_bad_first_and_gap(self):
        with self.assertRaises(Gap):book().apply(diff(16,13),T)
        b=book()
        b.apply(diff(),T)
        with self.assertRaises(Gap):b.apply(diff(20,15,13),T)

    def test_absolute_not_delta(self):
        b=book()
        b.apply(diff(b=[["99.99","4"]]),T)
        self.assertEqual(b.bids[D("99.99")],D(4))
        self.assertGreater(b.summary(T)["i10"],0)
        b.apply(diff(hi=20,prev=14,b=[["99.99","0"],["99.90","0"]]),T)
        self.assertNotIn(D("99.99"),b.bids)

    def test_cross_and_wrong_market(self):
        with self.assertRaises(Gap):book().apply(diff(a=[["99","5"]]),T)
        with self.assertRaises(Gap):book().apply(dict(diff(),s="ETHUSDT"),T)

    def test_missing_coverage_not_filled_by_far_update(self):
        b=book(.06)
        b.apply(diff(b=[["98","10"]],a=[["102","5"]]),T)
        self.assertNotIn(D("98"),b.bids)
        self.assertNotIn(D("102"),b.asks)
        self.assertTrue("i5" in b.summary(T))
        self.assertNotIn("i10",b.summary(T))
        self.assertNotIn("i5",b.summary(T+2001))

    def test_moving_price_invalidates_bands(self):
        b=book(.25)
        b.apply(diff(),T)
        self.assertGreater(b.margin_bp(),20)
        b.apply(diff(hi=15,lo=15,prev=14,b=[["99.99","0"],["100.18","3"]],
                     a=[["100.01","0"],["100.20","1"]]),T+1)
        self.assertLess(b.margin_bp(),10)
        self.assertNotIn("i10",b.summary(T+1))

    def test_snapshot_idempotent(self):
        b=book()
        b.apply(diff(),T)
        self.assertEqual(Book.restore(b.snapshot()).summary(T),b.summary(T))


class StoreTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db=DB(Path(temp.name))
        self.addCleanup(self.db.close)

    def test_hour_segments_independent(self):
        b=book()
        a=Archive(self.db)
        # Cross an hour boundary on a continuous socket, 200 ms apart.
        a.ingest(b,diff(ts=T+HOUR-100),T+HOUR-100)
        a.ingest(b,diff(20,15,14,T+HOUR+100,b=[["99.99","1"]]),T+HOUR+100)
        a.close()
        files=sorted(a.dir.glob("*.gz"))
        self.assertEqual([replay(f)[0] for f in files],[1,1])
        self.assertEqual(replay(files[-1])[1].snapshot(),b.snapshot())

    def test_cap_no_silent_loss(self):
        a=Archive(self.db,max_bytes=0)
        b=book()
        a.ingest(b,diff(),T)
        self.assertTrue(b.synced)
        self.assertTrue(a.full)
        self.assertEqual(self.db.status()["archive"]["state"],"full")

    def test_late_correction_no_lookahead(self):
        self.db.save_bars("perp",[candle()],"ws",T,clock=lambda:T+100)
        self.db.save_bars("perp",[candle(b=22)],"rest",T+20000,clock=lambda:T+20000)
        self.assertEqual(self.db.visible("perp",T,T,T+GRACE)[0][T].buy,60)
        self.assertEqual(self.db.visible("perp",T,T,T+25000)[0][T].buy,22)
        self.db.save_bars("perp",[candle(b=22)],"rest",T+30000)
        self.assertEqual(self.db.conn.execute("SELECT count(*) FROM bars").fetchone()[0],2)

    def test_replay_inputs_and_late_spot(self):
        xs=[candle(T-i*STEP) for i in range(8658)]
        self.db.save_bars("perp",xs,"rest",T,clock=lambda:T)
        a=at_cutoff(self.db,T)
        self.assertEqual(a[:3],(D(".2"),None,D(".2")))
        self.assertEqual(a[-1]["history_n"],8640)
        self.db.save_bars("spot",xs[:3],"ws",T+12000,clock=lambda:T+12000)
        self.db.save_bars("perp",[candle(T+STEP,b=0)],"ws",T+STEP,clock=lambda:T+STEP)
        self.assertEqual(at_cutoff(self.db,T),a)

    def test_book_requires_same_generation_and_60_seconds(self):
        for j in range(1,61):
            t=T-j*1000
            self.db.second(t,dict(i10=.25,sampled=t+2,generation="a" if j<60 else "b"))
        self.assertIsNone(at_cutoff(self.db,T)[3]["book_60s"])
        self.db.second(T,dict(i10=.25,sampled=T+1,generation="a"))
        self.assertEqual(at_cutoff(self.db,T+1000)[3]["book_60s"],.25)

    def test_restart_and_idempotent_alert(self):
        self.db.record(VERSION,T,"opp",T+HOUR,0,{},True)
        self.db.record(VERSION,T,"opp",T+HOUR,0,{},True)
        self.assertEqual(self.db.conn.execute("SELECT count(*) FROM outbox").fetchone()[0],1)
        self.assertEqual(resume(self.db,T+STEP-1)[1].until,T+HOUR)
        next_t,g=resume(self.db,T+2*STEP+GRACE+1)
        self.assertEqual(next_t,T+3*STEP)
        self.assertEqual(g.until,T+2*STEP+HOUR)
        self.assertEqual(self.db.conn.execute("SELECT count(*) FROM decisions").fetchone()[0],3)

    def test_no_fake_label_at_65_minutes(self):
        self.db.record(VERSION,T,"opp",T+HOUR,0,{"market":{"perp":{"ratio":-.1}}},True)
        self.db.save_bars("perp",[candle(T+2*STEP),candle(T+14*STEP,price=95)],"ws",T+14*STEP,clock=lambda:T+14*STEP)
        mature(self.db,T+13*STEP)
        self.assertIsNone(self.db.conn.execute("SELECT * FROM labels").fetchone())
        mature(self.db,T+14*STEP)
        self.assertEqual(json.loads(self.db.conn.execute("SELECT body FROM labels").fetchone()[0])["directional_change"],.05)

    def test_expired_display(self):
        self.db.record(VERSION,T,"opp",T+HOUR,0,{},True)
        self.assertFalse(snapshot(self.db,T+STEP)["rows"][0]["active"])
