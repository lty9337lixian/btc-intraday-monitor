"""Cross-stage regressions. Only synthetic clocks, isolated public trades and local DBs."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, IsolatedAsyncioTestCase
from unittest.mock import Mock, patch

from monitor.market import MINUTE
from monitor.publication import TapePrefix, tape_proof, tape_bound
from monitor.quality import verify_minute, inspect_page, _pages
from monitor.review_detail import Budget, strongest, market_detail
from monitor.storage import DB
from monitor.tape import Tape, Writer, Paused
from tests.test_review_detail import fills, bar
from tests.test_tape import tick, T


class PublishedTests(TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory()))
        self.clock=T+1000
        self.t=self.enterContext(closing(Tape(self.root,clock=lambda:self.clock)))
        self.t.prefix=TapePrefix(self.root,self.t.conn,self.t.clock)
        self.start=tick(1,T-MINUTE-1)
        self.end=tick(8,T)
        self.rows=fills()
        self.raw=bar(self.rows)
        self.t.append("perp",[self.start,*self.rows],T+100,"ws")

    def check(self,at,witness):
        with closing(Tape(self.root,True)) as r:
            return verify_minute(r,"perp",T,at,self.raw,evidence=True,published=witness)

    def test_two_connections_marker_committed_past_cutoff(self):
        cutoff=T+5000
        frozen=tape_proof(self.root,cutoff)
        self.assertIsNone(self.check(cutoff,frozen))
        self.t.clock=lambda:cutoff-1 if self.t.conn.in_transaction else cutoff+1
        self.t.append("perp",[self.end],T+2000,"ws")
        # The archived marker alone would have changed the verdict.
        self.assertEqual(self.check(cutoff,None)["state"],"matched")
        self.assertEqual(tape_proof(self.root,cutoff),frozen)
        self.assertIsNone(self.check(cutoff,frozen))
        new=tape_proof(self.root,cutoff+1)
        self.assertEqual(new,[2,cutoff+1])
        proof=self.check(cutoff+1,new)
        self.assertEqual(proof["tape_v1"],new)
        item=dict(grade="verified",check=proof,received=cutoff+1)
        self.assertEqual(len(market_detail(self.root,"perp",T,item,self.raw,Budget())["bins"]),12)
        proof["tape_v1"]=[1,cutoff+1]
        self.assertEqual(market_detail(self.root,"perp",T,item,self.raw,Budget())["reason"],"proof")

    def test_clock_rollback_and_detached_writer(self):
        self.clock=T+5001
        self.t.append("perp",[self.end],T+2000,"ws")
        self.clock=T+2000
        self.t.append("perp",[tick(9,T+1)],T+2000,"ws")
        self.assertEqual(tape_bound(self.root,T+5000),1)
        self.assertEqual(tape_proof(self.root,T+5001),[3,T+5001])
        self.t.prefix.close()
        self.assertIsNone(tape_bound(self.root,T+6000))

    def test_cross_market_rollback_during_commit(self):
        cutoff=T+6500
        self.t.clock=lambda:cutoff+1 if self.t.conn.in_transaction else cutoff-2
        self.t.append("spot",[self.start],T+1000,"ws")
        self.t.clock=lambda:cutoff-1 if self.t.conn.in_transaction else cutoff
        self.t.append("perp",[self.end],T+1100,"ws")
        self.assertEqual(tape_bound(self.root,cutoff),1)
        self.assertIsNone(self.check(cutoff,tape_proof(self.root,cutoff)))
        self.assertEqual(tape_proof(self.root,cutoff+1),[3,cutoff+1])

    def test_restart_and_recovery_not_backdated(self):
        self.t.append("perp",[self.end],T+1000,"ws")
        with self.t.conn:
            self.t.conn.execute("UPDATE blocks SET ready=NULL WHERE id=2")
        self.clock=T+3000
        old=self.t.prefix
        self.t.prefix=TapePrefix(self.root,self.t.conn,self.t.clock)
        old.close()
        self.assertIsNone(tape_proof(self.root,T+2999))
        self.assertEqual(tape_bound(self.root,T+3000),1)
        self.t.clock=lambda:T+3500 if self.t.conn.in_transaction else T+4000
        self.t.recover()
        self.assertEqual(tape_bound(self.root,T+3999),1)
        self.assertEqual(tape_bound(self.root,T+4000),2)

    def test_zero_peak_and_ties(self):
        rows=[dict(count=0,net="0") for _ in range(12)]
        rows[3]["count"]=2
        self.assertIsNone(strongest(rows))
        rows[3]["net"]="-0.00001"
        rows[8]=dict(count=1,net="0.00001")
        self.assertEqual(strongest(rows),3)

    def test_live_pressure_checked_between_blocks_without_status_poll(self):
        for pending in (True,None):
            probe=Mock(side_effect=[False,pending,False])
            b=Budget(live_probe=probe)
            b.spend()
            with self.assertRaises(TimeoutError):
                b.spend()
            self.assertTrue(b.pressure())
            self.assertEqual(probe.call_count,2)

    def test_invalid_previously_claimed_witness(self):
        self.clock=T+7000
        self.t.append("spot",[self.start],T+1000,"ws")
        for v in ([1,T+5001],[-1,T+1],[True,T],[1],{},[2**63,T],[2,T+4500],[999999,T+4500]):
            with self.assertRaises(ValueError):
                self.check(T+5000,v)

    def test_untrusted_start_does_not_poison_the_first_witness(self):
        root=Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(closing(DB(root)))
        writer=self.enterContext(closing(Writer(root)))
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        writer.tape.clock=lambda:T+86400000
        with self.assertRaises(Paused):
            writer.check()
        self.assertIsNone(tape_proof(root,T+86400000))
        writer.tape.clock=lambda:T
        with patch("monitor.tape.closed_horizon",return_value=T):
            writer.check()
        self.assertEqual(tape_proof(root,T),[0,T])
        with self.assertRaises(Paused):
            writer.check()
        self.assertIsNone(tape_proof(root,T+1))

    def test_sparse_page_work_is_independent_of_earlier_history(self):
        c=self.t.conn
        with c:
            c.executemany("INSERT INTO blocks SELECT ?,market,?,?,first_ms,last_ms,n,"
                          "received,ready,source,digest,body FROM blocks WHERE id=1",
                          ((i,i+10,i+10) for i in range(2,20002)))
        # A full-market sort would cost more than 100,000 VM instructions.
        c.set_progress_handler(lambda:1,10000)
        try:
            rows=list(_pages(c,"perp",19938,20001,T+1000))
        finally:
            c.set_progress_handler(None,0)
        self.assertEqual(len(rows),64)


class SourceTests(IsolatedAsyncioTestCase):
    async def test_unregistered_live_prefix_keeps_bar_and_refuses_fills(self):
        root=Path(self.enterContext(TemporaryDirectory()))
        db=self.enterContext(closing(DB(root)))
        self.enterContext(closing(Tape(root)))
        rev=Mock()
        with patch("monitor.quality.now_ms",return_value=T+8000), \
             patch("monitor.quality.check_pages",side_effect=AssertionError):
            found=await inspect_page(db,"perp",T,T+6000,[None]*3+[bar(fills())],
                                     lambda t:None,rev,live=True)
        self.assertEqual(found,[])
        self.assertEqual([x.args[1] for x in rev.offer.call_args_list],["bar","check"])
        self.assertEqual(rev.offer.call_args.args[4][-1]["state"],"unavailable")


class RecoveryTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory()))
        self.db=self.enterContext(closing(DB(self.root)))

    def test_only_contiguous_coverage_loss_gets_one_early_rebuild(self):
        from monitor.capture import CoverageGuard
        from tests.test_monitor import book, diff
        guard=CoverageGuard()
        b=book(.08)
        b.apply(diff(ts=T),T)
        for i in range(4):
            guard.observe(T+i*1000,b.summary(T+min(i,1)*1000))
            self.assertFalse(guard.due(b,T+i*1000,10+i))
        guard.observe(T+4000,{"reason":"sync"})
        bad=dict(reason="coverage",generation=b.generation)
        for i in range(5,10):
            guard.observe(T+i*1000,bad)
            guard.observe(T+i*1000,bad)
        self.assertFalse(guard.due(book(1),T+9100,19))  # margin recovered
        self.assertTrue(guard.due(b,T+9200,19.2))
        for i in range(10,15):
            guard.observe(T+i*1000,bad)
        self.assertFalse(guard.due(b,T+14100,24.1))
        self.assertFalse(guard.due(b,T+17000,80))
        for i in range(70,75):
            guard.observe(T+i*1000,bad)
        b.generation="another"
        self.assertFalse(guard.due(b,T+74100,84.1))
        b.generation=bad["generation"]
        self.assertTrue(guard.due(b,T+74100,84.1))

    async def test_clock_rollback_during_evaluation_never_emits(self):
        import asyncio
        from monitor.capture import Capture
        from monitor.rules import GRACE
        from monitor.feed import STEP
        app=Capture(self.db,None,T-STEP,60)
        cut=T+GRACE
        with patch("monitor.capture.now_ms",side_effect=[cut,cut,cut-1]), \
             patch.object(app,"clock_healthy",return_value=True), \
             patch("monitor.capture.compute_live",return_value=(1,-1,.5,{})), \
             patch("monitor.capture.asyncio.sleep",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await app.decide()
        self.assertEqual(app.gate.until,0)
        for name in ("decisions","outbox"):
            self.assertEqual(self.db.conn.execute("select count(*) from "+name).fetchone()[0],0)

    async def test_bad_start_never_writes_future_gaps_and_recovers(self):
        import asyncio
        import time
        from monitor.capture import Capture
        from monitor.rules import VERSION
        from monitor.feed import STEP, closed_horizon
        self.db.record(VERSION,T-STEP,"quiet",0,0,{},False)
        fast=T+86400000
        app=Capture(self.db,None,fast,None)
        self.assertEqual(self.db.conn.execute("select max(t) from decisions").fetchone()[0],T-STEP)
        with patch("monitor.capture.now_ms",return_value=fast), \
             patch("monitor.capture.asyncio.sleep",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await app.decide()
        self.assertIsNone(app.gate)
        sample=dict(start=fast,state="ok",at=T,wall=T,mono_ns=time.monotonic_ns())
        app.clock_ok_until=T+150000
        app.clock_sample=sample
        self.assertTrue(app.clock_healthy(T))
        self.assertIsNone(closed_horizon(dict(clock=sample,run=dict(start=fast+1)),T))
        with patch("monitor.capture.now_ms",return_value=T), \
             patch("monitor.capture.asyncio.sleep",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await app.decide()
        self.assertEqual(app.next_t,T)
        self.assertEqual(self.db.conn.execute("select max(t) from decisions").fetchone()[0],T-STEP)

    def test_revised_inputs_retract_banner_not_original_event(self):
        from monitor.dashboard import snapshot
        from monitor.feed import STEP
        from monitor.rules import GRACE, VERSION
        from tests.test_monitor import candle
        cut=T+GRACE
        with patch("monitor.storage.now_ms",return_value=cut):
            self.db.put_status("run",dict(state="active",continuous=True))
            self.db.put_status("clock",dict(state="ok"))
            ids=[]
            for m in ("perp","spot"):
                self.db.put_status(m,dict(state="ok",event=cut))
                rows=[candle(T-j*STEP,b=0 if m=="spot" else 100) for j in (2,1,0)]
                self.db.save_bars(m,rows,"ws",T,clock=lambda:cut)
                ids.append(list(self.db.visible(m,T-2*STEP,T,cut)[1].values()))
        self.db.record(VERSION,T,"opp",T+3600000,0,dict(recent_ids=ids,written=cut),True)
        original=self.db.conn.execute("SELECT * FROM decisions").fetchall()
        self.assertTrue(snapshot(self.db,cut)["rows"][0]["active"])
        self.db.save_bars("spot",[candle(T,b=100)],"rest",cut+1,clock=lambda:cut+2)
        self.assertTrue(snapshot(self.db,cut+1)["rows"][0]["active"])
        now=snapshot(self.db,cut+2)["rows"][0]
        self.assertFalse(now["active"])
        self.assertEqual(now["recent_input_status"],"revised")
        self.assertEqual(self.db.conn.execute("SELECT * FROM decisions").fetchall(),original)

    def test_exclusion_after_original_proof_only_downgrades_new_checks(self):
        writer=self.enterContext(closing(Writer(self.root)))
        self.enterContext(patch("monitor.tape.closed_horizon",return_value=T))
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        t=writer.tape
        t.clock=lambda:T+1000
        writer.prepare("perp")
        writer.write("perp",[tick(1,T-MINUTE-1),*fills(),tick(8,T)],T+500,True,"ws")
        raw=bar(fills())
        proof=tape_proof(self.root,T+2000)
        before=verify_minute(t,"perp",T,T+2000,raw,evidence=True,published=proof)
        self.assertEqual(before["exclusions_v1"],0)
        self.assertEqual(before["state"],"matched")
        t.clock=lambda:T+2500
        writer.exclude_perp({2:("ADL",T-1000,T+2400)})
        after=verify_minute(t,"perp",T,T+3000,raw,evidence=True,published=proof)
        self.assertEqual(after["state"],"excluded")
        self.assertEqual(after["exclusions_v1"],1)
        frozen=dict(grade="verified",check=before,received=T+2000)
        d=market_detail(self.root,"perp",T,frozen,raw,Budget())
        self.assertEqual(d["publication"],"post_commit_v1")
        self.assertEqual(len(d["bins"]),12)

    async def test_stop_request_uses_change_not_wall_clock_and_duration_uses_monotonic(self):
        import asyncio,os
        from monitor.capture import Capture
        request=self.root/"stop.request"
        request.touch()
        future=(T+86400000)*1000000
        os.utime(request,ns=(future,future))
        app=Capture(self.db,None,T,60)
        with patch("monitor.capture.now_ms",return_value=T+86400000), \
             patch("monitor.capture.asyncio.sleep",side_effect=asyncio.CancelledError), \
             patch("monitor.capture.shutil.disk_usage",return_value=Mock(free=12*1024**3)):
            with self.assertRaises(asyncio.CancelledError):
                await app.sample()
            self.assertFalse(app.stop.is_set())
        past=(T-86400000)*1000000
        os.utime(request,ns=(past,past))
        await asyncio.wait_for(app.sample(),1)
        self.assertTrue(app.stop.is_set())
        # A subsequent run does not inherit the old request.
        new=Capture(self.db,None,T,60)
        self.assertEqual(new.initial_stop,new.stop_stamp())

    def test_wall_clock_step_revokes_banner_even_when_quotes_are_fresh(self):
        from monitor.dashboard import snapshot
        from monitor.feed import STEP
        from monitor.rules import GRACE, VERSION
        from tests.test_monitor import candle
        cut=T+GRACE
        with patch("monitor.storage.now_ms",return_value=cut):
            self.db.put_status("run",dict(start=T-60000,state="active",continuous=True))
            self.db.put_status("clock",dict(start=T-60000,state="ok",wall=cut,mono_ns=1000000000))
            ids=[]
            for m in ("perp","spot"):
                self.db.put_status(m,dict(state="ok",event=cut))
                rows=[candle(T-j*STEP,b=0 if m=="spot" else 100) for j in (2,1,0)]
                self.db.save_bars(m,rows,"ws",T,clock=lambda:cut)
                ids.append(list(self.db.visible(m,T-2*STEP,T,cut)[1].values()))
        self.db.record(VERSION,T,"opp",T+3600000,0,dict(recent_ids=ids,written=cut),True)
        with patch("monitor.feed.time.monotonic_ns",return_value=1000000000):
            self.assertTrue(snapshot(self.db,cut)["rows"][0]["active"])
            changed=snapshot(self.db,cut+3000)
        self.assertFalse(changed["clock"])
        self.assertFalse(changed["rows"][0]["active"])

    def test_unsynced_future_exclusion_cannot_hide_real_late_conflict(self):
        from monitor.flows import tick_summary
        from monitor.tape import exclusion_bound
        writer=self.enterContext(closing(Writer(self.root)))
        clock=self.enterContext(patch("monitor.tape.closed_horizon",return_value=T))
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        tape=writer.tape
        tape.clock=lambda:T+1000
        writer.prepare("perp")
        writer.write("perp",[tick(1,T-MINUTE-1),*fills(),tick(8,T)],T+500,True,"ws")
        original=tape_proof(self.root,T+1500)
        ahead=T+86400000
        clock.return_value=None
        with self.assertRaises(Paused):
            writer.exclude_perp({999:("NA",T,ahead)})
        tape.clock=lambda:T+2000
        clock.return_value=T+2000
        writer.prepare("perp")
        self.assertEqual(tape.conn.execute(
            "SELECT received,confirmed,reanchored FROM perp_exclusions WHERE id=999").fetchone(),
            (ahead,T+2000,1))
        tape.clock=lambda:T+2500
        self.assertEqual(writer.exclude_perp({2:("ADL",T-1000,T+2400)}),[2])
        self.assertEqual(exclusion_bound(tape.conn,T+3000),2)
        self.assertEqual(exclusion_bound(tape.conn,T+2200),1)
        proof=tape_proof(self.root,T+3000)
        valid=verify_minute(tape,"perp",T,T+3000,bar(fills()),published=proof)
        self.assertEqual(valid["state"],"excluded")
        self.assertEqual(tick_summary(self.root,T+3000,{})["perp"]["flow"]["reason"],"excluded")
        self.assertEqual(verify_minute(tape,"perp",T,T+1500,bar(fills()),published=original,
                                       exclusions=0)["state"],"matched")

    async def test_slow_start_does_not_invent_prior_5m_slots(self):
        import asyncio,time
        from monitor.capture import Capture
        from monitor.feed import STEP
        old=T-86400000
        app=Capture(self.db,None,old,60)
        app.clock_sample=dict(start=old,state="ok",wall=T+100,mono_ns=time.monotonic_ns())
        app.clock_ok_until=T+150000
        with patch("monitor.capture.now_ms",return_value=T+100), \
             patch("monitor.capture.asyncio.sleep",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await app.decide()
        self.assertEqual(self.db.conn.execute("select count(*) from decisions").fetchone()[0],0)
        self.assertEqual(app.next_t,T+STEP)
        self.assertGreater(app.end,T+59000)
        self.assertEqual(app.gate.until,0)

    def test_same_inputs_after_clock_recovery_must_not_be_swallowed(self):
        from monitor.market import store,visible
        from tests.test_monitor import candle
        from monitor.feed import STEP
        for received in (T+86400000,T+3000,T+4000):
            self.db.save_bars("spot",[candle(T)],"rest",received,clock=lambda:received)
            store(self.db,"oi_5m",[(T,"123",{})],"rest_history",received,clock=lambda:received)
        self.assertEqual(self.db.visible("spot",T,T,T+STEP)[0][T],candle(T))
        self.assertEqual(visible(self.db,"oi_5m",T,T,T+STEP)[T][0],"123")
        for table in ("bars","market"):
            self.assertEqual(self.db.conn.execute("SELECT count(*) FROM "+table).fetchone()[0],2)

    def test_standalone_read_requires_explicitly_stopped_recorder(self):
        def allowed():
            b=Budget()
            b.watcher=self.db.conn
            b.require_stopped=True
            return not b.pressure()
        self.assertFalse(allowed())
        self.db.put_status("run",dict(state="active"))
        self.assertFalse(allowed())
        self.db.put_status("run",dict(state="stopped"))
        self.assertTrue(allowed())
