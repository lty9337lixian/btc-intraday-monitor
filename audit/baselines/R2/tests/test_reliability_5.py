"""Offline coverage of 5E resource limits and the observed restart boundary."""
import asyncio
from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock, AsyncMock

from monitor import quality, capture, dashboard, review_store
from monitor.storage import DB
from monitor.depth import Archive
from monitor.tape import Tape,TAPE_LIMIT,RAW_RESERVE
from monitor.review_api import read
from tests.test_monitor import book,diff
from tests.test_tape import T,tick
from tests.test_review import page,M,CUT


class Limits(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root=Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.db=DB(self.root)
        self.addCleanup(self.db.close)

    def test_quota_pause_is_run_specific_and_time_bounded(self):
        run={"state":"active","start":T-90000}
        for state,age,want in [("full",0,True),("reserve",75000,True),("full",75001,False),
                               ("full",-1,False),("full",100000,False),("clock",1,False),("retry",0,False)]:
            status={"run":run,"ticks_perp":{"state":state,"at":T-age}}
            self.assertEqual(quality.quota_pause(status,"perp",T),want)
            self.assertFalse(quality.quota_pause(status,"spot",T))
            self.assertFalse(quality.quota_pause(dict(status,run={"state":"active","start":T+100}),"perp",T))
        self.assertFalse(quality.quota_pause({"run":True},"perp",T))

    async def test_capacity_retry_suppression_retains_unverified_minute(self):
        with closing(Tape(self.root)) as tape:
            self.assertEqual(tape.cap,TAPE_LIMIT)
            tape.append("perp",[tick(1,T-M-1000)],T-M,"ws")
            tape.cap=1
            with self.assertRaises(OverflowError):tape.append("perp",[tick(2,T)],T+1000,"ws")
            self.assertEqual(tape.tail("perp")[0],1)
        class End(Exception):pass
        for reason,want in [("retry",15),("full",60),("reserve",60)]:
            rev=review_store.Review(self.root,T-M)
            with patch("monitor.storage.now_ms",return_value=T+6500):
                self.db.put_status("run",{"state":"active","start":T-M})
                self.db.put_status("ticks_perp",{"state":reason})
            api=MagicMock()
            api.__aenter__=AsyncMock(return_value=api)
            api.get=AsyncMock(return_value=page())
            with patch.object(quality,"Public",return_value=api),patch.object(quality,"minute_horizon",return_value=T+4000), \
                patch.object(quality,"now_ms",return_value=T+6500),patch.object(quality.asyncio,"sleep",side_effect=End) as nap:
                with self.assertRaises(End):
                    await quality.monitor(self.db,"perp",lambda t:None,rev)
                nap.assert_awaited_once_with(want)
                api.get.assert_awaited_once()
            self.assertEqual(dict(rev.counts),{"perp_bar":1,"perp_check":1})
            self.assertFalse(self.db.status()["verified_perp"]["minutes"])
        rev.finish(T,CUT+1,True)
        with closing(review_store.ReviewStore(self.root,lambda:stamp)) as store:
            while not rev.queue.empty():
                _,(key,*args)=rev.queue.get_nowait()
                stamp=CUT+2 if key=="freeze" else T+7300
                getattr(store,key)(*args)
        item=read(self.root,CUT+3)["card"]["markets"]["perp"]
        self.assertEqual(item["grade"],"aggregate")
        self.assertEqual(item["reason"],"boundary")
        self.assertEqual(item["net"],"0")

    def test_full_depth_retains_index_and_live_book(self):
        original=Archive(self.db)
        original.ingest(book(),diff(ts=T),T)
        original.close()
        first=original.path.read_bytes()
        arc=Archive(self.db,max_bytes=len(first))
        b=book()
        self.assertTrue(arc.ingest(b,diff(ts=T+1),T+1))
        self.assertTrue(arc.full)
        self.assertEqual(self.db.status()["archive"]["state"],"full")
        self.assertTrue(arc.ingest(b,diff(hi=15,lo=15,prev=14,ts=T+2),T+2))
        self.assertEqual(b.last,15)
        self.assertIsNotNone(b.summary(T+2).get("i10"))
        self.assertEqual(original.path.read_bytes(),first)
        self.assertEqual(len(list(arc.dir.iterdir())),1)
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM files").fetchone(),(1,))
        self.assertEqual(capture.Capture(self.db,object(),T,None).raw.cap,RAW_RESERVE)

    def test_failed_review_worker_is_visible_and_preserves_primary(self):
        rev=review_store.Review(self.root,T-M)
        self.assertEqual(rev.health()["state"],"stopped")
        with patch.object(review_store,"capacity",return_value=False):
            rev.worker.start()
            try:
                rev.offer("perp","bar",T,T+6700,page())
                rev.queue.join()
                stats=rev.health()
                self.assertEqual((stats["state"],stats["fault"]),("blocked","OverflowError"))
                self.db.put_status("review_health",stats)
                self.assertEqual(dashboard.snapshot(self.db,T)["review_health"]["state"],"blocked")
                self.assertTrue(self.db.second(T,{"reason":"test"}))
                self.assertFalse((self.root/"review.sqlite").exists())
            finally:
                rev.stopping.set()
                rev.worker.join(3)
            self.assertFalse(rev.worker.is_alive())

    def test_restart_retains_real_id_bounds_not_reconstructed_prices(self):
        # Production IDs and event times only. Synthetic amounts to exercise restart behaviour.
        before,after=1798152727459,1798152728428
        with closing(Tape(self.root,clock=lambda:before+15)) as tape:
            tape.append("perp",[tick(8582914980,before)],before+10,"ws")
        with closing(Tape(self.root,clock=lambda:after+7600)) as tape:
            row=tick(8582915069,after)
            self.assertEqual(tape.append("perp",[row],after+7200,"startup"),(1,88))
            self.assertEqual(tape.append("perp",[row],after+7300,"recovery"),(0,0))
            self.assertEqual(tape.conn.execute("SELECT lo,hi,before_ms,after_ms FROM holes").fetchall(),
                             [(8582914981,8582915068,before,after)])
            self.assertEqual(tape.conn.execute("SELECT SUM(n) FROM blocks").fetchone(),(2,))

    def test_dashboard_rejects_old_paused_or_unavailable_trade_lanes(self):
        from monitor.capacity_status import warnings
        now=T+20000
        run=dict(state="active",start=T-5000,continuous=True)
        good=dict(state="ok",at=now,event=now-100,received=now-50,published=now-10,backlog=0)
        card=dict(state="running",at=now,end=T,visible=T+15100)
        s=dict(run=run,ticks_perp=good,ticks_spot=good,archive=good,review_health=card)
        self.assertEqual(warnings(s,now),[])
        for m in ("ticks_perp","ticks_spot"):
            for updates in ({"state":"reserve"},{"state":"full"},{"event":now-30001},{"at":T-6000},
                            {"published":None},{"received":T-6000},{"event":now+2000},{"backlog":10000}):
                x={**s,m:dict(good,**updates)}
                self.assertEqual(len(warnings(x,now)),1)
            self.assertTrue(warnings({k:v for k,v in s.items() if k!=m},now))
        for change in ({"visible":None},{"visible":now+1},{"end":T-120000},{"state":"blocked"}):
            self.assertIn("分钟复核待检查",warnings(dict(s,review_health=dict(card,**change)),now))
        with patch("monitor.storage.now_ms",return_value=now):
            for k,v in s.items():
                self.db.put_status(k,{a:b for a,b in v.items() if a!="at"})
            self.assertEqual(dashboard.snapshot(self.db,now)["recording_warnings"],[])
            self.db.put_status("ticks_perp",dict(state="full"))
            self.assertIn("永续逐笔已暂停",dashboard.snapshot(self.db,now)["recording_warnings"])

    def test_progress_needs_real_published_card_and_expires_even_on_successful_archives(self):
        rev=review_store.Review(self.root,T-M)
        original_init=review_store.ReviewStore.__init__
        with patch.object(review_store,"capacity",return_value=True), \
                patch("monitor.capacity_status.now_ms",side_effect=lambda:stamp), \
                patch.object(review_store,"now_ms",side_effect=lambda:stamp), \
                patch.object(review_store.ReviewStore,"__init__",autospec=True) as init:
            # Use a real DB and publication gate, only inject a deterministic clock.
            init.side_effect=lambda store,path:original_init(store,path,lambda:stamp)
            rev.worker.start()
            try:
                stamp=T+6700
                rev.offer("perp","bar",T,stamp,page())
                rev.queue.join()
                self.assertEqual(rev.health()["state"],"no_recent_card")
                stamp=T+15100
                rev.finish(T,stamp,True)
                rev.queue.join()
                self.assertEqual(rev.health()["state"],"running")
                self.assertEqual(rev.health()["visible"],stamp)
                stamp=T+100001
                rev.offer("perp","bar",T+M,stamp,page(T+M))
                rev.queue.join()
                self.assertEqual(rev.health()["state"],"no_recent_card")
            finally:
                rev.stopping.set()
                rev.worker.join(3)
