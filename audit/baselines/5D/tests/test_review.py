"""Phase 5A: deterministic cutoffs, locked inputs and independent market quality."""
import asyncio
from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase, IsolatedAsyncioTestCase
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from monitor.dashboard import make_app
from monitor.market import MINUTE as M
from monitor.minute_review import GRACE, VERSION, build, candle, facts, groups, missing
from monitor.quality import inspect_page, next_check
from monitor.review_api import read
from monitor.review_store import Review, ReviewStore, FILE, LIMIT, capacity
from monitor.storage import DB
from monitor.tape import Tape
from tests.test_tape import T, tick

CUT = T+GRACE


def bar(t=T, delta=0):
    buy = Decimal(4000+delta)/2
    return [t-M,"100","101","99","101","40",t-1,"4000",2,str(buy/100),str(buy),"0"]


def page(t=T, delta=0):
    return [bar(t-i*M,delta) for i in (3,2,1,0)]


def one(delta=0):
    return facts("perp", T, dict(seq=1,received=T+1,ready=T+2,raw=bar(T,delta)), None)


class CalculationTests(TestCase):
    def test_exact_net_side_and_price(self):
        v = one(-25)
        self.assertEqual((Decimal(v["net"]),v["share"],v["bps"],v["response"]),
                         (Decimal(-25),-.00625,100,-1))
        self.assertEqual(one(0)["side"],0)
        self.assertEqual(one(1)["response"],1)

    def test_empty_and_flat_are_distinct(self):
        k = [T-M,"100","100","100","100","0",T-1,"0",0,"0","0","0"]
        r = candle(k,"perp",T)
        self.assertIsNone(r["share"])
        self.assertIsNone(r["side"])
        self.assertEqual(build(T,dict(spot=one(),perp=r),[])["result"],"empty")
        self.assertEqual(build(T,dict(spot=one(),perp=one(10)),[])["compare"],0)
        self.assertIsNone(build(T,dict(spot=missing("no_bar"),perp=one()),[])["compare"])

    def test_invalid_prices_time_volume_and_market(self):
        for index,value in [(1,"NaN"),(1,"0"),(4,"0"),(4,"102"),(3,"101"),(2,"90"),
                            (6,T),(0,False),(7,"-1"),(7,"40100"),(5,"1000"),(8,True),
                            (10,"4001"),(9,"0"),(10,"0"),(9,"40"),(5,"-2"),(7,"1e20")]:
            k=bar()
            k[index]=value
            with self.subTest(index=index,value=value),self.assertRaises(ValueError):
                candle(k,"spot",T)
        with self.assertRaises(ValueError):
            candle(bar(),"other",T)

    def test_trailing_window_nearest_rank_and_strict_greater(self):
        h=[(T-i*M,str(-i)) for i in range(1,1427)]
        markets=dict(spot=one(-100),perp=one(1412))
        cold=build(T,markets,h[:-1]+[(T-1441*M,"2"),(T,"5"),(T+M,"80")])
        self.assertEqual((cold["history"],cold["result"]),(1425,"warming"))
        equal=build(T,markets,h)
        self.assertEqual((equal["threshold"],equal["result"],equal["compare"]),("1412","normal",-1))
        markets["perp"]=one(-1413)
        self.assertEqual(build(T,markets,h)["result"],"sell")
        markets["perp"]=one(1413)
        self.assertEqual(build(T,markets,h)["result"],"buy")
        h[-1]=(T-1440*M,"-1426")
        self.assertEqual(build(T,markets,h)["history"],1426)

    def test_display_grouping_without_merging_ledger(self):
        rows=[dict(end=T-i*M,result=x) for i,x in enumerate(
            ("buy","buy","sell","gap","sell","normal","sell"))]
        self.assertEqual([x["length"] for x in groups(rows)],[2,1,1,1])
        self.assertEqual(groups(rows)[0]["first"],T-M)
        self.assertNotIn("first",rows[0])
        self.assertEqual(len(groups([rows[2],rows[4]])),2)

    def test_retry_avoids_next_close(self):
        self.assertAlmostEqual(next_check(T,T+64106,False),2.394)
        self.assertEqual(next_check(T,T+10000,False),15)
        self.assertEqual(next_check(T,T+50000,False),16.5)
        self.assertEqual(next_check(T,T+70000,True),.5)


class LedgerTests(TestCase):
    def setUp(self):
        self.path=Path(self.enterContext(TemporaryDirectory()))
        self.rev=Review(self.path,T-M)
        self.when=T+7000
        self.db=ReviewStore(self.path,lambda:self.when)
        self.addCleanup(self.db.close)

    def apply(self,rev=None):
        _,(method,*args)=(rev or self.rev).queue.get_nowait()
        return getattr(self.db,method)(*args)

    def submit(self,delta=0,m="perp",received=T+6000):
        self.rev.offer(m,"bar",T,received,page(T,delta))
        self.apply()

    def seal(self,t=T,at=CUT+1,healthy=True,rev=None):
        self.when=at
        r=rev or self.rev
        r.finish(t,at,healthy)
        self.apply(r)
        return read(self.path,at,end=t)["card"]

    def test_freeze_immutable_and_recover_full_revisions(self):
        self.submit(5)
        self.submit(200)
        self.submit(-50,"spot")
        c=self.seal()
        self.assertEqual((c["compare"],c["markets"]["perp"]["net"]),(-1,"200"))
        self.assertIsNone(read(self.path,CUT,end=T)["card"])
        self.when=CUT+5000
        self.submit(-1200,received=CUT+4000)
        self.assertEqual(c,read(self.path,CUT+5500,end=T)["card"])
        self.assertEqual(self.db.c.execute("SELECT COUNT(*) FROM evidence").fetchone()[0],4)
        self.assertFalse(self.db.freeze("restart",T,{}))

    def test_last_1ms_and_publication_on_deadline(self):
        self.when=CUT-1
        self.submit(98,"spot",CUT-1)
        self.when=CUT
        self.submit(-44,"perp",CUT)
        c=self.seal()
        self.assertEqual(c["compare"],-1)
        self.assertEqual(c["markets"]["spot"]["ready"],CUT-1)
        self.assertEqual(c["markets"]["perp"]["ready"],CUT)

    def test_late_input_never_participates(self):
        self.when=CUT+1
        self.submit(1,received=CUT+1)
        self.submit(2,"spot",CUT-1)
        c=self.seal(at=CUT+2)
        self.assertEqual(c["markets"]["perp"]["reason"],"no_bar")
        self.assertEqual(c["markets"]["spot"]["reason"],"handoff")
        self.assertIsNone(c["compare"])

    def test_missing_middle_and_last_batch(self):
        self.submit(1)
        self.rev.offer("perp","bar",T,T+6001,page(T,2))
        self.rev.queue.get_nowait()
        self.submit(3)
        self.submit(1,"spot")
        self.rev.offer("spot","bar",T,T+6002,page(T,5))
        self.rev.queue.get_nowait()
        c=self.seal()
        self.assertEqual([x["reason"] for x in c["markets"].values()],["handoff","handoff"])

    def test_full_queue_is_visible_and_nonblocking(self):
        r=Review(self.path,T-M,size=1)
        r.offer("perp","bar",T,T+100,page())
        r.offer("perp","bar",T,T+101,page(T,50))
        self.assertEqual(r.fault,"queue_full")
        self.apply(r)
        c=self.seal(rev=r)
        self.assertEqual(c["markets"]["perp"]["reason"],"handoff")

    def test_missing_watermark_fails_closed(self):
        self.submit()
        self.rev.finish(T,CUT+1,True)
        _,(_,run,t,f)=self.rev.queue.get_nowait()
        del f["expected"]["perp_bar"]
        self.when=CUT+1
        self.db.freeze(run,t,f)
        self.assertEqual(read(self.path,self.when)["card"]["markets"]["perp"]["reason"],"handoff")

    def test_malformed_revision_does_not_fall_back(self):
        self.submit()
        p=page()
        p[-1][1]="-9"
        self.rev.offer("perp","bar",T,T+6000,p)
        self.apply()
        self.assertEqual(self.seal()["markets"]["perp"]["reason"],"invalid_bar")

    def test_clock_and_deadline_fail_closed(self):
        self.submit()
        c=self.seal(healthy=False)
        self.assertEqual(c["markets"]["perp"]["reason"],"clock")
        c=self.seal(T+M,CUT+M+2001)
        self.assertEqual(c["markets"]["spot"]["reason"],"deadline")

    def test_restart_gap_and_first_partial_minute(self):
        self.submit(5)
        self.seal()
        r=Review(self.path,T+3*M-9000)
        c=self.seal(T+3*M,CUT+3*M+1,rev=r)
        self.assertEqual(c["markets"]["spot"]["reason"],"startup")
        rows=read(self.path,self.when)["rows"]
        self.assertEqual([x["result"] for x in rows],["unknown","gap","gap","warming"])
        self.assertEqual(len(read(self.path,CUT+1)["rows"]),1)
        self.assertEqual(self.db.c.execute("SELECT first_end,last_end FROM interruptions").fetchone(),
                         (T+M,T+2*M))

    def test_independent_market_and_history(self):
        self.submit(12)
        c=self.seal()
        self.assertEqual(c["markets"]["perp"]["grade"],"aggregate")
        self.assertIsNone(c["compare"])
        self.assertEqual(self.seal(T+M,CUT+M+1)["history"],1)
        self.assertEqual(self.seal(T+2*M,CUT+2*M+1)["history"],1)

    def test_duplicate_second_does_not_get_later_marker(self):
        with closing(DB(self.path)) as db:
            self.assertTrue(db.second(T-1000,dict(i10=.2)))
            self.assertFalse(db.second(T-1000,dict(i10=.5)))
        self.rev.second(T-1000,T-900,T-880,"a",7)
        self.seal()
        fence=json.loads(self.db.c.execute("SELECT fence FROM cards").fetchone()[0])
        self.assertEqual(fence["depth"][str(T-1000)],[T-900,T-880,"a",7])

    def test_capacity_has_its_own_ceiling_and_protects_old_files(self):
        with patch("monitor.review_store.footprint",return_value=LIMIT):
            self.assertFalse(capacity(self.path,0))
        with patch("monitor.review_store.shutil.disk_usage") as disk:
            disk.return_value.free=18*1024**3
            self.assertFalse(capacity(self.path,0))
            disk.return_value.free=19*1024**3
            self.assertTrue(capacity(self.path,0))
        self.assertFalse((self.path/"record.sqlite").exists())
        self.assertFalse((self.path/"trades.sqlite").exists())


class IntegrationTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.path=Path(self.enterContext(TemporaryDirectory()))
        self.rev=Review(self.path,T-M)
        self.rec=DB(self.path)
        self.addCleanup(self.rec.close)

    async def inspect(self,market="perp",delta=0):
        with patch("monitor.quality.now_ms",return_value=T+7100):
            return await inspect_page(self.rec,market,T,T+6500,page(T,delta),lambda end:None,self.rev)

    def finish(self):
        self.rev.finish(T,CUT+1,True)
        with closing(ReviewStore(self.path,lambda:self.clock)) as store:
            while not self.rev.queue.empty():
                _,(key,*args)=self.rev.queue.get_nowait()
                self.clock=CUT+2 if key=="freeze" else T+7300
                getattr(store,key)(*args)
        return read(self.path,CUT+3)["card"]

    def ticks(self,ids=(1,2,3,4),market="perp"):
        with closing(Tape(self.path,clock=lambda:T+2000)) as tape:
            rows=[tick(i,t,maker=j==2,price="100",qty="20",quoteQty="2000")
                  for j,(t,i) in enumerate(zip((T-M-1,T-M,T-1,T),ids))]
            tape.append(market,rows,T+1000,"ws")

    async def test_closed_before_tape_and_bad_prices_quarantined(self):
        self.assertEqual(await self.inspect(),[])
        bad=page()
        bad[-1][4]="0"
        with patch("monitor.quality.now_ms",return_value=T+7000):
            await inspect_page(self.rec,"spot",T,T+6000,bad,lambda t:None,self.rev)
        c=self.finish()
        self.assertEqual(c["markets"]["perp"]["reason"],"no_tape")
        self.assertEqual(c["markets"]["perp"]["grade"],"aggregate")
        self.assertEqual(c["markets"]["spot"]["grade"],"unknown")
        self.assertFalse((self.path/"trades.sqlite").exists())

    async def test_grade_on_each_side_and_old_status_not_enlarged(self):
        self.ticks(market="spot")
        self.ticks(ids=(1,2,6,7))
        old=await self.inspect("spot")
        self.assertNotIn("digest",old[-1])
        await self.inspect()
        c=self.finish()
        a,b=c["markets"]["spot"],c["markets"]["perp"]
        self.assertEqual((a["grade"],a["check"]["sources"]),("verified",["ws"]))
        self.assertEqual((b["grade"],b["reason"],b["check"]["skipped"]),("aggregate","jump_equal",3))
        self.assertEqual(c["compare"],0)

    async def test_bad_block_and_reference_disagreement(self):
        self.ticks()
        self.ticks(market="spot")
        with closing(sqlite3.connect(self.path/"trades.sqlite")) as con,con:
            con.execute("UPDATE blocks SET digest='bad' WHERE market='spot'")
        await self.inspect("spot")
        await self.inspect(delta=-60)
        c=self.finish()
        self.assertEqual(c["markets"]["spot"]["reason"],"invalid")
        x=c["markets"]["perp"]
        self.assertEqual((x["grade"],x["reason"],x["net"]),("aggregate","different","-60"))

    async def test_source_change_without_recheck_invalidates_old_proof(self):
        self.ticks()
        await self.inspect()
        self.rev.offer("perp","bar",T,T+7102,page(T,35))
        x=self.finish()["markets"]["perp"]
        self.assertEqual((Decimal(x["net"]),x["grade"],x["reason"]),(Decimal(35),"aggregate","pending"))

    async def test_dropped_audit_does_not_disable_official_reference(self):
        self.ticks()
        await self.inspect()
        first=self.rev.queue.get_nowait()
        self.rev.queue.get_nowait()
        self.rev.queue.put_nowait(first)
        c=self.finish()
        x=c["markets"]["perp"]
        self.assertEqual((x["grade"],x["reason"]),("aggregate","check_lost"))

    async def test_open_or_clock_failure_does_not_publish(self):
        def reject(t):
            raise RuntimeError("unconfirmed")
        with self.assertRaises(RuntimeError):
            await inspect_page(self.rec,"perp",T,T+6500,page(),reject,self.rev)
        self.assertTrue(self.rev.queue.empty())

    async def test_unchanged_v1_tables_and_readonly_route(self):
        self.ticks()
        await self.inspect()
        self.finish()
        server=TestServer(make_app(self.path,8769))
        headers={"Host":"127.0.0.1:8769"}
        async with TestClient(server,headers=headers) as client:
            for suffix in ("minutes=1","version=x","end=5","end=abc","asof=9999999999999999",
                           "minutes=60&minutes=240","minutes=1440&extra=1"):
                self.assertEqual((await client.get("/api/review?"+suffix)).status,400)
            self.assertEqual((await client.post("/api/review")).status,405)
            self.assertEqual((await client.get("/api/review",headers={"Host":"example.com"})).status,403)
            self.assertEqual((await client.get(f"/api/review?asof={CUT}&end={T}")).status,404)
            res=await client.get(f"/api/review?minutes=1440&version={VERSION}&asof={CUT+2}")
            d=await res.json()
            self.assertEqual((d["card"]["end"],len(d["rows"])),(T,1))
            for n in (60,240,1440):
                response=await client.get(f"/api/review?asof={CUT+2}&minutes={n}&end={T}")
                self.assertEqual((await response.json())["card"],d["card"])
        for table in ("decisions","labels","outbox"):
            self.assertEqual(self.rec.conn.execute("SELECT COUNT(*) FROM "+table).fetchone()[0],0)

    async def test_no_db_waiting_and_no_creation(self):
        self.assertEqual(read(self.path,CUT)["phase"],"waiting")
        self.assertFalse((self.path/FILE).exists())

    async def test_low_space_and_writer_lock_are_isolated(self):
        with patch("monitor.review_store.capacity",return_value=False):
            self.rev.worker.start()
            await self.inspect()
            await self.rev.shutdown()
            self.assertFalse((self.path/FILE).exists())
        self.rev=Review(self.path,T-M)
        with closing(ReviewStore(self.path)) as store,patch("monitor.review_store.capacity",return_value=True):
            store.c.execute("BEGIN IMMEDIATE")
            self.rev.worker.start()
            self.rev.offer("spot","bar",T,T+6500,page())
            self.assertTrue(self.rec.second(T,{"i10":0}))
            await self.rev.shutdown()
            self.assertFalse(self.rev.worker.is_alive())
            self.assertEqual(self.rev.fault,"OperationalError")
            store.c.rollback()
            self.assertEqual(store.c.execute("SELECT count(*) FROM evidence").fetchone()[0],0)

    async def test_read_transactions_end_before_block_decode(self):
        from monitor import quality
        self.ticks()
        original=quality.replay_block
        checks=[]
        def verify(block):
            with closing(sqlite3.connect(self.path/"trades.sqlite",timeout=.05)) as other:
                other.execute("UPDATE blocks SET source='ws' WHERE market='perp'")
                other.commit()
                checks.append(other.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0])
            return original(block)
        with patch("monitor.quality.replay_block",side_effect=verify):
            await self.inspect()
        self.assertTrue(checks)
        self.assertFalse(any(checks))
        self.assertEqual(self.finish()["markets"]["perp"]["grade"],"verified")


class ReplayTests(TestCase):
    def test_repeatable_and_later_versions_are_separate(self):
        from monitor.review_replay import replay
        path=Path(self.enterContext(TemporaryDirectory()))
        rev=Review(path,T-M)
        rev.offer("perp","bar",T,T+6100,page(T,37))
        rev.finish(T,CUT+1,True)
        times=iter([T+6200,T+6201,CUT+2,CUT+3,CUT+5000,CUT+5001])
        with closing(ReviewStore(path,lambda:next(times))) as writer:
            for _ in range(2):
                _,(method,*args)=rev.queue.get_nowait()
                getattr(writer,method)(*args)
            first=replay(path)
            self.assertEqual(first["records"],1)
            self.assertFalse(first["mismatches"])
            self.assertEqual(first,replay(path))
            writer.archive(rev.run,"perp_bar",2,T,CUT+3000,None,page(T,-300))
            self.assertEqual(first,replay(path))
            with writer.c:
                writer.c.execute("UPDATE cards SET net='0'")
            self.assertEqual(replay(path)["mismatches"],[T])

    def test_full_window_sql_and_adjacent_hits(self):
        path=Path(self.enterContext(TemporaryDirectory()))
        rev=Review(path,T-M)
        clock=[T+6500]
        with closing(ReviewStore(path,lambda:clock[0])) as store:
            with store.c:
                for i in range(1440,0,-1):
                    end=T-i*M
                    store.c.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                    (VERSION,end,"seed",end+GRACE,end+GRACE+1,
                                     "normal",str(i),"0",0,"{}","{}"))
            for i,net in enumerate((1426,1428,1500,-1600)):
                t=T+i*M
                clock[0]=t+7100
                rev.offer("perp","bar",t,t+7000,page(t,net))
                _,(_, *args)=rev.queue.get_nowait()
                store.archive(*args)
                clock[0]=t+GRACE+1
                rev.finish(t,clock[0],True)
                _,(_, *args)=rev.queue.get_nowait()
                store.freeze(*args)
            d=read(path,CUT+1)
            self.assertEqual((d["card"]["threshold"],d["card"]["result"]),("1426","normal"))
            d=read(path,CUT+3*M+1,1440)
            self.assertEqual(len(d["rows"]),1440)
            self.assertEqual([x["length"] for x in d["events"]],[1,2])
            self.assertEqual([x["result"] for x in d["events"]],["sell","buy"])
            self.assertEqual(len(read(path,CUT+3*M+1,240)["rows"]),240)
            self.assertEqual(len(read(path,CUT+3*M+1,60)["rows"]),60)


class ReviewAuditTests(TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory()))
        self.rev=Review(self.root,T-M)

    def test_future_wall_never_advances_cursor_or_poisons_restart(self):
        r=self.rev
        r.advance(T-M+16000,True)
        r.advance(CUT+3_600_001,False)
        self.assertTrue(r.queue.empty())
        self.assertEqual(r.next_end,T)
        r.advance(T+1000,True)
        r.advance(CUT+1,True)
        _,(_,run,end,fence)=r.queue.get_nowait()
        self.assertEqual(end,T)
        self.assertEqual(fence["reason"],"clock")
        now=[CUT+2]
        with closing(ReviewStore(self.root,lambda:now[0])) as store:
            self.assertTrue(store.freeze(run,end,fence))
        other=Review(self.root,T)
        other.advance(T,True)
        other.advance(CUT+M+1,True)
        _,(_,run,end,fence)=other.queue.get_nowait()
        self.assertEqual(end,T+M)
        with closing(ReviewStore(self.root,lambda:CUT+M+2)) as store:
            self.assertTrue(store.freeze(run,end,fence))

    def test_untrusted_boot_and_reverse_step_realign(self):
        from monitor.quality import minute_horizon
        import time
        fast=T+3600000
        r=Review(self.root,fast)
        self.assertEqual(r.advance(fast,False),1)
        self.assertTrue(r.queue.empty())
        r.advance(T-M+16000,True)
        self.assertEqual(r.next_end,T)
        r.advance(T-M-6000,True)
        self.assertIsNone(r.trusted_at)
        r.advance(T-M,True)
        self.assertTrue(r.resumed)
        sample=dict(start=fast,at=T,wall=T,state="ok",mono_ns=time.monotonic_ns(),offset=0,rtt=30)
        status=dict(run={"start":fast},clock=sample)
        self.assertIsNotNone(minute_horizon(status,T))
        self.assertEqual(status["clock"]["start"],fast)
        self.assertIsNone(minute_horizon(status,T+3600000))
        sample["start"]=fast-1
        self.assertIsNone(minute_horizon(status,T))

    def test_conflicting_target_rejected_but_unrelated_bad_row_isolated(self):
        r=self.rev
        p=page(T,3800)
        p[-2]=bar(T,-3800)
        r.offer("spot","bar",T,T+5000,p)
        q=page(T,25)
        q[0][1]="NaN"
        r.offer("perp","bar",T,T+5000,q)
        now=[T+6000]
        with closing(ReviewStore(self.root,lambda:now[0])) as db:
            for _ in range(2):
                _,(_, *args)=r.queue.get_nowait()
                db.archive(*args)
            r.finish(T,CUT+1,True)
            now[0]=CUT+2
            _,(_, *args)=r.queue.get_nowait()
            db.freeze(*args)
        c=read(self.root,CUT+3)["card"]
        self.assertEqual(c["markets"]["spot"]["reason"],"conflict")
        self.assertEqual(c["markets"]["perp"]["side"],1)
        self.assertIsNone(c["compare"])

    def test_one_fill_must_have_one_price_and_one_side(self):
        k=bar()
        k[8]=1
        with self.assertRaises(ValueError):
            candle(k,"spot",T)
        k[1:5]=["100"]*4
        with self.assertRaises(ValueError):
            candle(k,"spot",T)
        k[9:11]=["40","4000"]
        self.assertEqual(candle(k,"spot",T)["side"],1)
        k[9:11]=["0","0"]
        self.assertEqual(candle(k,"spot",T)["side"],-1)

    def test_delayed_publication_marker_misses_cutoff_and_replays(self):
        from monitor.review_replay import replay
        r=self.rev
        now=[CUT-1]
        def delay(sql):
            if "UPDATE evidence SET ready" in sql:
                now[0]=CUT+1
        with closing(ReviewStore(self.root,lambda:now[0])) as db:
            db.c.set_trace_callback(delay)
            r.offer("spot","bar",T,T+6500,page())
            _,(_, *args)=r.queue.get_nowait()
            db.archive(*args)
            self.assertEqual(db.c.execute("select ready from evidence").fetchone()[0],CUT-1)
            r.finish(T,CUT+2,True)
            now[0]=CUT+3
            _,(_, *args)=r.queue.get_nowait()
            db.freeze(*args)
        self.assertEqual(read(self.root,CUT+4)["card"]["markets"]["spot"]["reason"],"handoff")
        self.assertFalse(replay(self.root)["mismatches"])

    def test_intermediate_unmarked_card_cannot_be_returned_as_missing(self):
        from monitor.review_store import publication
        with closing(ReviewStore(self.root)):
            with publication(self.root,writing=True):
                with self.assertRaises(BlockingIOError):
                    read(self.root,CUT+1)
        self.assertEqual(read(self.root,CUT+1)["phase"],"waiting")

    def test_latest_hit_is_indexed(self):
        with closing(ReviewStore(self.root)) as db:
            plan=db.c.execute("EXPLAIN QUERY PLAN SELECT end,result FROM cards "
                              "WHERE version=? AND end<=? AND visible<=? "
                              "AND result IN ('buy','sell') ORDER BY end DESC LIMIT 1",
                              (VERSION,T,CUT)).fetchall()
            self.assertIn("last_review_hit",str(plan))
