"""5B only operates on isolated, explicitly published cards and read-only raw data."""
import asyncio
from contextlib import closing
from decimal import Decimal as D
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from monitor.dashboard import make_app
from monitor.depth import Archive
from monitor.feed import Bar, STEP
from monitor.heatmap import project
from monitor.market import MINUTE as M, store
from monitor.minute_review import GRACE, VERSION
from monitor.quality import verify_minute
from monitor.review_detail import (Budget, Segments, background, read_detail, strongest,
                                   summarize, usable)
from monitor.review_store import Review, ReviewStore
from monitor.storage import DB
from monitor.tape import Tape
from tests.test_heatmap import second, seed
from tests.test_monitor import diff
from tests.test_tape import T, tick

START = T-M
CUT = T+GRACE
SHOWN = CUT+2


def bar(trades):
    prices = [D(x["price"]) for x in trades] or [D(100)]
    def total(quote, buy=False):
        return str(sum((D(x["qty"])*(D(x["price"]) if quote else 1)
                        for x in trades if not buy or not x["isBuyerMaker"]),D(0)))
    return [START,*map(str,[prices[0],max(prices),min(prices),prices[-1]]),
            total(False),T-1,total(True),len(trades),total(False,True),total(True,True),"0"]


def fills():
    return [tick(2,START,price="100",qty="0.1"),tick(3,START+4999,True,price="200",qty="0.05"),
            tick(4,START+5000,True,price="10",qty="2"),tick(5,START+15000,price="100",qty="0.25"),
            tick(6,START+19999,True,price="100",qty="0.05"),tick(7,T-1,price="101",qty="0.001")]


class Fixture:
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(DB(self.root)))
        self.rev = Review(self.root,START)
        with patch("monitor.storage.now_ms",return_value=START):
            self.db.track_context()
        self.rev.context_bounds=self.db.context_bounds
        self.frames = {}

    def minute(self, market="perp", trades=None, official=None, before=1, after=None):
        trades = fills() if trades is None else trades
        rows = [tick(before, START-1),*trades,tick(after or len(trades)+2,T)]
        raw = bar(trades) if official is None else official
        with closing(Tape(self.root,clock=lambda:T+1200)) as tape:
            for group in (rows[:1],rows[1:-1],rows[-1:]):
                if group:
                    tape.append(market,group,T+100,"ws")
            check = verify_minute(tape,market,T,T+5000,raw,evidence=True)
        seq = self.rev.offer(market,"bar",T,T+5000,[None]*3+[raw])
        self.rev.offer(market,"check",T,T+6000,[check],parent=seq)
        return check

    def depth(self, seal=True):
        b = seed()
        arc = Archive(self.db)
        self.addCleanup(arc.close)
        for j in range(60):
            t = START+j*1000
            delta = diff(14+j,14+j,13+j,t) if j else diff(ts=t)
            arc.ingest(b,delta,t)
            s = second(b,t)
            self.db.second(t,s)
            self.rev.second(t,s["sampled"],t+200,s["generation"],s["u"])
            if j%5==0:
                self.frames[t] = project(b,s)
        if seal:
            arc.close()
        return arc

    def freeze(self):
        self.rev.finish(T,CUT+1,True)
        with closing(ReviewStore(self.root,lambda:self.clock)) as ledger:
            while not self.rev.queue.empty():
                _,(key,*args)=self.rev.queue.get_nowait()
                self.clock = SHOWN if key=="freeze" else T+7000
                getattr(ledger,key)(*args)

    def read(self, **kwargs):
        return read_detail(self.root,T,SHOWN,**kwargs)

    def change(self, which, sql):
        with closing(sqlite3.connect(self.root/(which+".sqlite"))) as c,c:
            c.execute(sql)


class Breakdown(Fixture,unittest.TestCase):
    def test_aligned_half_open_bins_and_no_made_up_reaction(self):
        self.minute()
        self.freeze()
        result = self.read()
        rows = result["markets"]["perp"]["bins"]
        self.assertEqual([b["count"] for b in rows],[2,1,0,2,0,0,0,0,0,0,0,1])
        self.assertEqual([b["offset"] for b in rows], list(range(0,60,5)))
        self.assertEqual((rows[0]["bps"],rows[1]["bps"],rows[-1]["bps"]),(10000,None,None))
        self.assertEqual((rows[2]["largest"],rows[2]["bps"],D(rows[2]["net"])),(None,None,0))
        self.assertEqual(result["peak"],1)  # -20 and +20 tie
        self.assertIsNone(result["markets"]["spot"]["bins"])

    def test_exact_addback_both_sides_and_ties(self):
        self.minute()
        self.minute("spot")
        self.freeze()
        result=self.read()
        for m in ("perp","spot"):
            bins = result["markets"][m]["bins"]
            sums = [sum(D(b[k]) for b in bins) for k in ("buy","sell","buy_qty","sell_qty","net")]
            self.assertEqual(sums,list(map(D,["35.101","35","0.351","2.1","0.101"])))
            self.assertEqual(sum(b["count"] for b in bins),6)
            self.assertEqual(bins[0]["largest"]["id"],"2")
            self.assertEqual(bins[0]["largest"]["share"],.5)
            self.assertEqual(bins[3]["largest"]["share"],25/30)
            self.assertEqual(bins[1]["largest"]["side"],"sell")

    def test_empty_market_not_a_peak(self):
        self.minute(trades=[])
        self.freeze()
        d=self.read()
        self.assertIsNone(d["peak"])
        self.assertTrue(all(b["count"]==0 for b in d["markets"]["perp"]["bins"]))

    def test_gaps_never_show_a_peak_or_decode_unverified_market(self):
        chk=self.minute(after=198)
        self.assertEqual((chk["state"],chk["skipped"]),("jump_equal",190))
        self.freeze()
        with patch("monitor.review_detail.Tape",side_effect=AssertionError):
            r=self.read()
        self.assertEqual(r["markets"]["perp"],dict(reason="jump_equal",bins=None))
        self.assertIsNone(r["peak"])

    def test_190_missing_and_other_side_still_available(self):
        full=[tick(j+2,START+j,True,price="10",qty="1") for j in range(192)]
        chk=self.minute(trades=[full[0],full[-1]],official=bar(full),after=194)
        self.assertEqual((chk["state"],chk["skipped"],chk["differences"][0]),("different",190,"-190"))
        self.minute("spot")
        self.freeze()
        d=self.read()
        self.assertIsNone(d["peak"])
        self.assertIsNone(d["markets"]["perp"]["bins"])
        self.assertEqual(len(d["markets"]["spot"]["bins"]),12)

    def test_tampered_block_stops_one_market(self):
        self.minute()
        self.minute("spot")
        self.freeze()
        self.change("trades","UPDATE blocks SET body=X'00' WHERE market='perp'")
        d=self.read()
        self.assertIsNone(d["peak"])
        self.assertIsNone(d["markets"]["perp"]["bins"])
        self.assertEqual(len(d["markets"]["spot"]["bins"]),12)

    def test_missing_proof_or_altered_sources(self):
        self.minute()
        self.minute("spot")
        self.freeze()
        self.change("trades","UPDATE blocks SET source='recovery' WHERE market='perp'")
        self.change("review","DELETE FROM evidence WHERE channel='spot_check'")
        self.assertEqual([x['reason'] for x in self.read()['markets'].values()],["proof","proof"])

    def test_late_publication_and_missing_left_anchor(self):
        self.minute()
        self.minute("spot")
        self.freeze()
        self.change("trades",f"UPDATE blocks SET ready={T+5001} WHERE market='perp' AND last_id=8")
        self.change("trades","DELETE FROM blocks WHERE market='spot' AND last_id=1")
        self.assertTrue(all(x["bins"] is None for x in self.read()["markets"].values()))

    def test_price_path_additional_check(self):
        raw=bar(fills())
        raw[2]="201"
        self.assertEqual(self.minute(official=raw)["state"],"matched")
        self.freeze()
        self.assertIsNone(self.read()["peak"])

    def test_before_visible_not_returned(self):
        self.minute()
        self.freeze()
        self.assertIsNone(read_detail(self.root,T,SHOWN-1))
        self.assertEqual(self.read()["visible"],SHOWN)
        self.assertEqual(self.read(),read_detail(self.root,T,SHOWN+10*M))
        with self.assertRaises(ValueError):
            read_detail(self.root,T-1,SHOWN)

    def test_bounded_work_fail_closed(self):
        self.minute()
        self.freeze()
        d=self.read(budget=Budget(size=1))
        self.assertIsNone(d["peak"])
        self.assertEqual(d["markets"]["perp"]["reason"],"limit")
        b=Budget()
        b.stop.set()
        with self.assertRaises(TimeoutError):
            b.spend()

    def test_replay_reads_without_changing_strategy_tables(self):
        self.minute()
        self.freeze()
        before=list(self.db.conn.iterdump())
        self.assertEqual(self.read(),self.read())
        self.assertEqual(list(self.db.conn.iterdump()),before)
        self.assertIsNone(strongest(None))
        with self.assertRaises(ValueError):
            Segments(T,Budget()).add([1,T,"1","1",None,False,None])


class DepthAndTime(Fixture,unittest.TestCase):
    def test_full_series_and_one_missing_second(self):
        self.minute()
        self.depth()
        self.freeze()
        original=self.read()
        book=original["book"]
        self.assertEqual(book["n"],60)
        self.assertEqual(book["first10"],book["last10"])
        self.assertEqual(book["mean"],book["first10"])
        self.change("record",f"DELETE FROM seconds WHERE t={START+19000}")
        d=self.read()
        b=d["book"]
        self.assertEqual((b["n"],b["mean"],b["first10"],b["last10"]),(59,None,None,None))
        self.assertIsNone(b["bins"][3]["mean"])
        self.assertIsNotNone(b["bins"][4]["mean"])
        self.assertEqual(original["markets"],d["markets"])

    def test_do_not_cross_generation_or_update_regression(self):
        rows={START+j*1000:dict(generation='x' if j<17 else 'y',u=j,i10=.3) for j in range(60)}
        d=summarize(rows,T)
        self.assertEqual((d["reason"],d["bins"][3]["reason"]),("reset","reset"))
        self.assertIsNone(d["first10"])
        self.assertEqual(d["bins"][4]["mean"],.3)
        for x in rows.values():
            x['generation']='x'
        rows[START+17000]['u']=10
        self.assertIsNone(summarize(rows,T)["bins"][3]["mean"])

    def test_marker_must_match_committed_second(self):
        self.depth()
        self.freeze()
        for field in ("sampled","u","generation"):
            with self.subTest(field=field):
                self.change("record",f"UPDATE seconds SET body=json_set(body,'$.{field}',0) WHERE t={START+3000}")
                self.assertIsNone(self.read()["book"]["mean"])

    def test_staleness_coverage_late_or_inconsistent_imbalance(self):
        s=dict(sampled=START+100,received=START,exchange=START,generation="x",u=5,
               bid10=3,ask10=1,coverage=[10,10],i10=.5)
        marker=(s['sampled'],CUT,'x',5)
        self.assertTrue(usable(START,s,marker,CUT))
        for change in (dict(coverage=[10,9.999]),dict(coverage=[9,10]),dict(received=START-2000),
                       dict(exchange=START+2000),dict(bid10=-1),dict(i10=.1),dict(i10=None),
                       dict(bid10=0,ask10=0),dict(coverage=[float("nan"),12])):
            self.assertFalse(usable(START,dict(s,**change),marker,CUT))
        for m in (None,(START+100,CUT+1,'x',5),(START+1000,CUT,'x',5),(START+100,CUT,'y',5)):
            self.assertFalse(usable(START,s,m,CUT))

    def test_heat_at_15_uses_11_through_15_not_20(self):
        self.depth()
        self.freeze()
        frames=self.read(frames=self.frames)["frames"]
        self.assertIsNone(frames[0])  # no preceding proof
        self.assertEqual(frames[3]["at"],START+15100)
        self.assertNotEqual(frames[3]["u"],frames[4]["u"])
        self.change("record",f"DELETE FROM seconds WHERE t={START+11000}")
        d=self.read(frames=self.frames)
        self.assertIsNone(d['frames'][3])
        self.assertIsNotNone(d['book']['bins'][3]['mean'])
        self.assertIsNotNone(d['frames'][4])

    def test_live_frames_must_match_exact_markers(self):
        self.depth()
        self.freeze()
        self.frames[START+15000]["at"]+=1
        self.frames[START+20000]["u"]+=1
        self.assertEqual(self.read(frames=self.frames)['frames'][3:5],[None,None])

    def test_only_sealed_digest_verified_archives_in_separate_mode(self):
        arc=self.depth(seal=False)
        self.freeze()
        self.assertEqual(self.read(archive=True)["heat_error"],"unsealed")
        arc.close()
        d=self.read(archive=True)
        self.assertNotIn("markets",d)
        self.assertEqual(d["context"]["basis"],"later")
        self.assertEqual(d["frames"][3],dict(self.frames[START+15000],archived=True))
        self.assertFalse(any(self.read()["frames"]))
        self.assertEqual(self.read(archive=True,budget=Budget(size=1))["heat_error"],"limit")
        self.change('record',"UPDATE files SET sha256='broken'")
        self.assertEqual(self.read(archive=True)['heat_error'],'corrupt')
        self.assertFalse(any(self.read(archive=True)['frames']))

    def test_original_5_and_15_minute_context(self):
        for market,price in (("spot",101),("perp",105)):
            bars=[Bar(T-j*STEP,D(100),D(price),D(1),D(100),D(60)) for j in range(3)]
            self.db.save_bars(market,bars,'rest',T+200,clock=lambda:T+1000)
        store(self.db,"oi_5m",[(T,"120",{})],"history",T+900,lambda:CUT)
        store(self.db,"funding_live",[(T-1,"0.001",{}),(T,"0.01",{})],"live",T+10,lambda:CUT)
        store(self.db,"funding_settled",[(T-5000,"-0.003",{})],"rest",T+50,lambda:CUT)
        bounds=self.db.context_bounds(CUT)
        d=background(self.db,T,bounds)
        p=d["points"][-1]
        self.assertEqual((p['t'],p['oi'],p['basis']),(T,"120","4"))
        self.assertEqual(p["spot"]["5"]["net"],"20")
        self.assertEqual(p["perp"]["15"]["net"],"60")
        self.assertEqual(d["observed"],[[T-1,"0.001"]])
        self.assertEqual(d["settled"],[[T-5000,"-0.003"]])
        self.db.save_bars("spot",[Bar(T,D(100),D(88),D(1),D(100),D(5))],"later",CUT,clock=lambda:CUT+1)
        store(self.db,"oi_5m",[(T,"99",{})],"later",CUT,lambda:CUT+1)
        self.assertEqual(background(self.db,T,bounds),d)
        self.assertEqual(background(self.db,T-M,self.db.context_bounds(CUT-M))["points"][-1]["t"],T-STEP)
        self.change("record",f"DELETE FROM bars WHERE t={T-STEP} AND market='spot'")
        self.assertIsNone(background(self.db,T,bounds)["points"][-1]["spot"]["15"])
        self.change("record",f"DELETE FROM bars WHERE t={T} AND market='perp'")
        self.assertIsNone(background(self.db,T,bounds)["points"][-1]["basis"])


class DetailRoutes(Fixture,unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.minute()
        self.freeze()
        self.client=await self.enterAsyncContext(TestClient(TestServer(make_app(self.root,8769)),
            headers={"Host":"127.0.0.1:8769"}))
        self.url="/api/review/detail?end="+str(T)

    async def test_read_only_version_time_and_host(self):
        for p in ("","?version=x&end="+str(T),"?end=0","?end=你好","?end=1",
                  f"?end={T}&end={T}",f"?end={T}&asof=9999999999999999",
                  f"?end={T}&asof={T}",f"?end={T}&mode=archive"):
            self.assertEqual((await self.client.get("/api/review/detail"+p)).status,400)
        self.assertEqual((await self.client.post(self.url)).status,405)
        self.assertEqual((await self.client.get(self.url,headers={"Host":"other"})).status,403)
        self.assertEqual((await self.client.get(self.url+"&asof="+str(SHOWN-1))).status,404)
        res=await self.client.get(self.url+"&asof="+str(SHOWN)+"&version="+VERSION)
        self.assertEqual(res.status,200)
        self.assertEqual(res.headers["Cache-Control"],"no-store")
        self.assertEqual((await res.json())["peak"],1)

    async def test_archive_rejects_earlier_asof_and_cannot_fetch_arbitrary_files(self):
        url=self.url.replace("/detail","/archive")
        for opt in ("&asof="+str(SHOWN),"&file=other","&path=/","&version=bad"):
            self.assertEqual((await self.client.get(url+opt)).status,400)
        d=await (await self.client.get(url)).json()
        self.assertEqual(d["mode"],"archive")
        self.assertFalse(any(d["frames"]))

    async def test_no_read_queue_or_writer_lock(self):
        entered,release=threading.Event(),threading.Event()
        from monitor.tape import replay_block
        def paused(row):
            entered.set()
            release.wait(3)
            return replay_block(row)
        with patch("monitor.review_detail.replay_block",side_effect=paused):
            a=asyncio.create_task(self.client.get(self.url))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait,2))
                self.assertEqual((await self.client.get(self.url.replace("detail","archive"))).status,429)
                with closing(Tape(self.root,clock=lambda:T+30000)) as writer:
                    self.assertEqual(writer.append("perp",[tick(9,T+20000)],T+21000,"ws"),(1,0))
                    self.assertEqual(writer.conn.execute("pragma wal_checkpoint(truncate)").fetchone()[0],0)
                self.assertEqual((await self.client.get("/api/review?end="+str(T))).status,200)
            finally:
                release.set()
            self.assertEqual((await a).status,200)


class AuditRegression(Fixture, unittest.TestCase):
    def prices(self, clock):
        self.db.save_bars('perp',[Bar(T,D(100),D(105),D(1),D(100),D(60))],
                          "rest",T+1,clock=clock)
        store(self.db,"oi_5m",[(T,"120",{})],"history",T+10,clock=clock)

    def test_context_proof_is_post_commit_for_both_tables(self):
        calls=[]
        def clock():
            calls.append(self.db.conn.in_transaction)
            return CUT-1 if self.db.conn.in_transaction else CUT+1
        self.prices(clock)
        self.assertEqual(calls,[True,False,True,False])
        self.freeze()
        point=self.read()["context"]["points"][-1]
        self.assertIsNone(point["perp"]["5"])
        self.assertIsNone(point["oi"])
        later=self.read(archive=True)["context"]["points"][-1]
        self.assertEqual((later["perp"]["5"]["close"],later["oi"]),("105","120"))

    def test_prior_revision_wins_on_late_marker_commit(self):
        self.prices(lambda:T+50)
        def clock():
            return CUT-1 if self.db.conn.in_transaction else CUT+1
        self.db.save_bars('perp',[Bar(T,D(100),D(90),D(1),D(100),D(60))],
                          "rest",T+123,clock=clock)
        store(self.db,"oi_5m",[(T,"123",{})],"history",T+123,clock=clock)
        self.freeze()
        d=self.read()
        p=d["context"]["points"][-1]
        self.assertEqual((p["perp"]["5"]["close"],p["oi"]),("105","120"))
        self.prices(lambda:CUT-2)
        self.assertEqual(d,self.read())

    def test_legacy_no_background_except_retrospective(self):
        self.prices(lambda:CUT)
        self.minute()
        self.rev.context_bounds=None
        self.freeze()
        self.assertIsNone(self.read()["context"])
        self.assertEqual(self.read()["peak"],1)
        self.assertEqual(self.read(archive=True)["context"]["basis"],"later")

    def test_confirmed_at_deadline_and_settlement_at_exact_end(self):
        self.prices(lambda:CUT-1)
        store(self.db,"funding_settled",[(T-8*3600000,"0.01",{}),(T,"0.02",{})],
              "rest",T+5,clock=lambda:CUT)
        self.freeze()
        context=self.read()["context"]
        self.assertEqual(context["settled"],[[T-8*3600000,"0.01"],[T,"0.02"]])
        self.assertEqual(context["points"][-1]["oi"],"120")

    def test_pressure_disables_raw_replay_until_caught_up(self):
        self.minute()
        self.depth()
        self.freeze()
        self.db.put_status("ticks_perp",dict(state="ok",backlog=20000))
        with patch("monitor.review_detail.replay_block",side_effect=AssertionError), \
             patch("monitor.review_detail.read_segment",side_effect=AssertionError):
            d=self.read()
            self.assertEqual(d["markets"]["perp"]["reason"],"busy")
            self.assertIsNone(d["peak"])
            self.assertEqual(self.read(archive=True)["heat_error"],"busy")
        self.db.put_status("ticks_perp",dict(state="ok",backlog=0))
        self.assertEqual(self.read()["peak"],1)

    def test_abort_during_replay(self):
        self.minute()
        self.freeze()
        from monitor.tape import replay_block
        b=Budget()
        def backlog(row):
            self.db.put_status("ticks_spot",dict(state="ok",backlog=1))
            b.poll_at=0
            return replay_block(row)
        with patch("monitor.review_detail.replay_block",side_effect=backlog) as dec:
            data=self.read(budget=b)
        self.assertEqual(dec.call_count,1)
        self.assertEqual(data["markets"]["perp"]["reason"],"busy")
        self.assertIsNone(data["peak"])

    def test_late_previous_minute_cannot_validate_first_column(self):
        self.depth()
        self.freeze()
        # Use the first sample to create four consistent, earlier test records.
        from monitor.review_detail import heat_targets, samples
        from monitor.storage import encode
        import json
        with closing(ReviewStore(self.root,readonly=True)) as ledger:
            marks=json.loads(ledger.c.execute('select fence from cards').fetchone()[0])['depth']
        rows=samples(self.db,T,marks)
        prior={}
        for i in range(1,5):
            t=START-i*1000
            x=dict(rows[START],sampled=t+100,received=t,exchange=t,u=14-i)
            self.db.second(t,x)
            prior[str(t)]=[t+100,t+200,x['generation'],x['u']]
        with closing(sqlite3.connect(self.root/'review.sqlite')) as conn:
            at=CUT-M
            with conn:
                conn.execute("INSERT INTO cards(version,end,visible,generated,body,fence) "
                    "VALUES(?,?,?,?,?,?)",(VERSION,START,at+3003,at+3002,"{}",
                                          encode(dict(reason=None,at=at+1,depth=prior))))
            self.assertNotIn(START,heat_targets(self.db,self.root,T,rows))
            with conn:
                conn.execute("UPDATE cards SET generated=? WHERE end=?",(at+5,START))
            self.assertIn(START,heat_targets(self.db,self.root,T,rows))

    def test_peak_comparison_no_rounding(self):
        rows=[dict(count=1,net='0') for _ in range(12)]
        rows[0]["net"]="1.00000000000000000000000000001"
        rows[1]["net"]="-1.00000000000000000000000000002"
        self.assertEqual(strongest(rows),1)

    def test_clock_step_back_cannot_admit_a_late_prefix(self):
        self.prices(lambda:T+50)
        def late():
            return CUT-2 if self.db.conn.in_transaction else CUT+10
        def rollback():
            return CUT-1 if self.db.conn.in_transaction else CUT
        store(self.db,"oi_5m",[(T,"99",{})],"history",T+500,clock=late)
        store(self.db,"funding_live",[(T-1,"0.01",{})],"live",T+700,clock=rollback)
        self.freeze()
        ctx=self.read()["context"]
        self.assertEqual(ctx["points"][-1]["oi"],"120")
        self.assertEqual(ctx["observed"],[])
        self.assertEqual(ctx["confirmed"]["market"],[1,T+50])
        self.assertEqual(self.db.context_bounds(CUT+10)["market"],(3,CUT+10))

    def test_regressed_id_stays_unproven_until_restart(self):
        self.prices(lambda:T+50)
        self.db.confirm_context("market",1,lambda:T+51)
        self.db.confirm_context("market",2,lambda:T+52)
        self.freeze()
        ctx=self.read()["context"]
        self.assertIsNone(ctx["points"][-1]["oi"])
        self.assertEqual(ctx["points"][-1]["perp"]["5"]["close"],"105")
