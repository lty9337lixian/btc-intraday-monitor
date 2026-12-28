"""Public trade continuity and independent minute reference regressions."""
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, IsolatedAsyncioTestCase
from unittest.mock import patch
import sqlite3
import threading
import time

from monitor.feed import Public, now_ms
from monitor.flows import minute, tick_summary
from monitor.market import MINUTE
from monitor.quality import verify_minute, check_pages, summary
from monitor.storage import DB
from monitor.tape import Writer, Tape, Paused, poll_delay
from tests.test_tape import tick, T


def candle(count=2, amount="874.404"):
    return [T-MINUTE,1,1,1,1,".018",T-1,amount,count,".009","437.202","0"]


class PublicationTests(TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory()))
        self.db=DB(self.root)
        self.addCleanup(self.db.close)
        self.db.put_status("clock",{"state":"ok"})
        self.t=Tape(self.root,clock=lambda:T+1000)
        self.addCleanup(self.t.close)

    def store(self, ids=(1,2,3,4)):
        rows=[tick(i,t,j==2) for j,(i,t) in enumerate(zip(ids,(T-MINUTE-1,T-MINUTE,T-1,T)))]
        return self.t.append("perp",rows,T+1000,"poll")

    def test_new_writer_cannot_publish_unchecked_tail(self):
        self.store()
        with self.t.conn:
            self.t.conn.execute("UPDATE blocks SET ready=NULL")
        self.db.put_status("clock",{"state":"skew"})
        w=Writer(self.root)
        self.addCleanup(w.close)
        for failure in ("clock","reserve","full"):
            self.assertIsNone(self.t.conn.execute("select ready from blocks").fetchone()[0])
            with self.assertRaisesRegex(Paused,failure):
                w.tape.tail("perp")
            if failure=="clock":
                self.db.put_status("clock",{"state":"ok"})
                self.enterContext(patch("monitor.tape.can_store",return_value=False))
            if failure=="reserve":
                self.enterContext(patch("monitor.tape.can_store",return_value=True))
                cap=w.tape.cap
                w.tape.cap=1
        w.tape.cap=cap
        self.assertEqual(w.prepare("perp")[0],4)
        self.assertIsNotNone(self.t.conn.execute("select ready from blocks").fetchone()[0])

    def test_prior_run_is_not_an_initial_clock(self):
        start=now_ms()
        self.db.put_status("run",{"state":"active","start":start})
        self.db.put_status("clock",{"state":"ok","start":start-5000,
            "wall":start,"mono_ns":time.monotonic_ns()})
        w=Writer(self.root)
        self.addCleanup(w.close)
        with self.assertRaisesRegex(Paused,"clock"):
            w.write("spot",[tick(1)],now_ms(),True)
        self.assertIsNone(self.t.tail("spot"))

    def test_space_recovers_automatically_after_reader_lets_go(self):
        self.t.cap=1024**2
        reader=Tape(self.root,True)
        try:
            reader.conn.execute("BEGIN")
            reader.tail("spot")
            with self.assertRaises(OverflowError):
                for i in range(1,300):
                    self.t.append("spot",[tick(i)],T+1000,"poll")
        finally:
            reader.close()
        before=self.t.size()
        self.assertEqual(self.t.append("spot",[tick(i)],T+1000,"poll"),(1,0))
        self.assertLess(self.t.size(),before)
        self.assertEqual(self.t.conn.execute("select sum(n) from blocks").fetchone()[0],i)

    def test_publication_clock_taken_after_lock(self):
        self.store()
        with self.t.conn:
            self.t.conn.execute("update blocks set ready=null")
        held=threading.Event()
        release=[]
        def block():
            c=sqlite3.connect(self.t.path)
            c.execute("BEGIN IMMEDIATE")
            held.set()
            time.sleep(.045)
            release.append(time.monotonic_ns())
            c.close()
        worker=threading.Thread(target=block)
        worker.start()
        self.assertTrue(held.wait(1))
        self.t.clock=lambda:T+time.monotonic_ns()
        self.t.recover()
        worker.join()
        self.assertGreaterEqual(self.t.conn.execute("select ready from blocks").fetchone()[0],T+release[0])

    def test_spot_history_checks_both_anchors_and_keeps_source(self):
        self.t.append("spot",[tick(1)],T+1000,"startup")
        w=Writer(self.root)
        self.addCleanup(w.close)
        right=tick(4)
        for bad in ([tick(1),tick(2,T+650),tick(3,T+700),right],[tick(1),tick(3),right],[tick(1,price="20"),tick(2),tick(3),right],
                    [tick(1),tick(2),tick(3),tick(4,maker=True)]):
            with self.assertRaises(ValueError):
                w.repair_spot(bad,T+3000,1,right)
            self.assertEqual(w.tape.tail("spot")[0],1)
        self.assertEqual(w.repair_spot([tick(1),tick(2),tick(3),right],T+3000,1,right),2)
        self.assertEqual(w.write("spot",[right],T+2000,False)["gap"],0)
        self.assertEqual(list(w.tape.conn.execute("select source,n from blocks order by id"))[1],
                         ("spot_history",2))
        self.assertEqual(w.tape.tail("spot")[0],4)
        self.assertLess(poll_delay("perp",True),poll_delay("perp",False))

    def test_grade_requires_five_fields_and_two_boundaries(self):
        self.store()
        self.assertIsNone(verify_minute(self.t,"perp",T,T+999,candle()))
        self.assertEqual(verify_minute(self.t,"perp",T,T+2000,candle())["state"],"matched")
        for i in (8,7,10,5,9):
            k=candle()
            k[i]=3 if i==8 else "874.405" if i==7 else "0.010" if i==9 else "0.019" if i==5 else "437.20"
            r=verify_minute(self.t,"perp",T,T+2000,k)
            self.assertEqual(r["state"],"different")
        statuses={"verified_perp":{"at":T+3000,"minutes":[r]}}
        self.assertIsNone(tick_summary(self.root,T+2999,statuses)["perp"]["flow"]["reason"])
        self.assertEqual(tick_summary(self.root,T+3000,statuses)["perp"]["flow"],{"reason":"mismatch"})
        self.assertEqual(tick_summary(self.root,T+3000,statuses)["spot"]["flow"],{"reason":"waiting"})

    def test_jump_matching_candle_is_still_not_a_proven_minute(self):
        self.store((1,2,6,7))
        check=verify_minute(self.t,"perp",T,T+2000,candle())
        self.assertEqual((check["skipped"],check["state"]),(3,"jump_equal"))
        self.assertEqual(minute(self.t,"perp",T,T+2000),{"reason":"gap"})

    def test_bad_older_minute_does_not_hide_latest_difference(self):
        candles=[]
        self.t.append("perp",[tick(1,T-4*MINUTE-10)],T,"poll")
        for i in range(4):
            stop=T-(3-i)*MINUTE
            self.t.append("perp",[tick(2+2*i,stop-MINUTE),tick(3+2*i,stop-1,True)],T,"poll")
            k=candle()
            k[0]=stop-MINUTE
            k[6]=stop-1
            candles.append(k)
        self.t.append("perp",[tick(10,T)],T,"poll")
        candles[-1][8]=3
        for bad_candle in (True,False):
            candles[0][7]="NaN" if bad_candle else "874.404"
            if not bad_candle:
                with self.t.conn:
                    self.t.conn.execute("update blocks set digest='bad' where first_id=1")
            result=check_pages(self.root,"perp",T,T+1000,candles)
            self.assertEqual([r["state"] for r in result],["invalid","matched","matched","different"])
            status={"verified_perp":{"at":T+1200,"minutes":result}}
            review=summary(status,"perp",T,T+1800)
            self.assertEqual((review["different"],review["checked"]),(1,3))
            self.assertEqual(tick_summary(self.root,T+1800,status)["perp"]["flow"],{"reason":"mismatch"})
            result[-1]["state"]="invalid"
            self.assertEqual(tick_summary(self.root,T+1800,status)["perp"]["flow"],{"reason":"invalid"})

    def test_high_activity_with_more_than_64_blocks(self):
        for i in range(102):
            t=T-MINUTE-1 if i==0 else T if i==101 else T-MINUTE+i
            self.t.append("spot",[tick(i+1,t)],T+1000,"poll")
        self.assertEqual(minute(self.t,"spot",T,T+2000)["count"],100)


class RateTests(IsolatedAsyncioTestCase):
    async def test_retry_after_survives_client_recreation(self):
        calls=[]
        timer=[0]
        class Request:
            status=429
            headers={"Retry-After":"120"}
            async def __aenter__(self):return self
            async def __aexit__(self,*args):pass
        class Client:
            def get(self,*args,**kw):
                calls.append(timer[0])
                return Request()
        async def sleep(dt):timer[0]+=dt
        with patch.object(Public,"blocked_until",{}),patch("monitor.feed.asyncio.sleep",sleep),patch(
                "monitor.feed.time.monotonic",side_effect=lambda:timer[0]):
            for _ in range(2):
                api=Public()
                api.session=Client()
                with self.assertRaises(RuntimeError):
                    await api.get("perp","trades",limit=1000)
                timer[0]+=2
        self.assertEqual(calls,[i*120 for i in range(8)])
        with self.assertRaises(ValueError):
            await Public().get("perp","historicalTrades")
