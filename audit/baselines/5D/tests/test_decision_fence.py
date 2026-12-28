"""5m commit timing, independent of the 1m review clock. Only isolated SQLite files."""
import asyncio
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from monitor.capture import Capture
from monitor.decision import at_cutoff, compute_live, mature
from monitor.feed import STEP
from monitor.market import DAY, store
from monitor.report import verify
from monitor.rules import GRACE, HOUR, VERSION, Gate
from monitor.storage import DB, DECISION_FENCE, encode
from tests.test_monitor import T, candle

CUT = T + GRACE


class DecisionFenceTests(TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(DB(self.path)))
        self.reader = self.enterContext(closing(DB(self.path,readonly=True)))
        with patch("monitor.storage.now_ms",return_value=T-90_000):
            self.db.track_context()

    def prepare(self, full=False):
        count = 8658 if full else 3
        perp = [candle(T-i*STEP,b=50 if i else 100) for i in range(count)]
        self.db.save_bars("perp",perp,"rest",T+1,clock=lambda:T+2)
        self.db.save_bars("spot",perp[1:3],"rest",T+1,clock=lambda:T+3)

    def latest(self, buy, marker, confirmed):
        self.db.save_bars("spot",[candle(b=buy)],"ws",marker-1,
                          clock=lambda:marker if self.db.conn.in_transaction else confirmed)

    def seconds(self, count):
        for t in range(T-60_000,T-60_000+count*1000,1000):
            self.db.second(t,dict(sampled=t+10,i10=.25,generation="a"),clock=lambda:t+20)

    def live(self):
        return compute_live(self.path,T,self.db.decision_fence(T,CUT))

    def store(self, result):
        f,s,q,d=result
        gate=Gate()
        kind=gate.accept(T,f,s,q)
        self.db.record(VERSION,T,kind,gate.until,gate.segment,dict(d,written=CUT+20),True)
        return kind

    def test_late_spot_marker_does_not_turn_unknown_into_alert(self):
        self.prepare(full=True)
        before = self.live()
        during=[]
        def trace(sql):
            if "UPDATE bars SET ready" in sql:
                during.append(self.reader.visible("spot",T,T,CUT)[1])
        self.db.conn.set_trace_callback(trace)
        self.latest(0,CUT-1,CUT+1)
        self.db.conn.set_trace_callback(None)
        self.assertEqual(during,[{}])
        # A query on the pre-commit marker alone would now see this revision.
        misplaced=self.reader.visible("spot",T,T,CUT)[1][T]
        actual=self.live()
        self.assertEqual(actual,before)
        self.assertEqual(actual[3]["history_n"],8640)
        self.assertEqual(actual[3]["input_fence"]["bars"][0],misplaced-1)
        self.assertEqual(self.store(actual),"unknown")
        self.assertFalse(self.db.conn.execute("SELECT 1 FROM outbox").fetchone())
        self.assertEqual(verify(self.reader)["confirmed_bar_prefixes"],1)

    def test_exact_cutoff_last_safe_revision_wins(self):
        self.prepare(full=True)
        self.latest(100,CUT-2,CUT-1)
        self.assertEqual(Gate().accept(T,*self.live()[:3]),"same")
        self.latest(0,CUT-1,CUT)
        exact=self.live()
        self.assertEqual(exact[3]["input_fence"]["bars"][1],CUT)
        self.latest(80,CUT,CUT+1)
        self.assertEqual(self.live(),exact)
        self.assertEqual(self.store(exact),"opp")
        self.assertEqual(self.reader.conn.execute("SELECT count(*) FROM outbox").fetchone()[0],1)

    def test_rollback_cannot_launder_late_prefix_and_exhaustion_fails_closed(self):
        self.prepare()
        self.latest(0,T+50,T+51)
        safe=self.live()
        self.latest(100,CUT-2,CUT+10)
        self.latest(70,CUT-1,CUT)
        self.assertEqual(self.live(),safe)
        for j in range(32):
            self.latest(70+j%2,CUT-1,CUT)
        current=self.live()
        self.assertEqual(current[:3],(None,None,None))
        self.assertEqual(current[3]["reason"],"unconfirmed_bars")
        self.assertEqual(self.store(current),"gap")
        self.assertEqual(verify(self.reader)["unconfirmed_bar_prefixes"],1)

    def test_precommit_time_also_bounds_a_reversed_confirmation(self):
        self.prepare()
        self.latest(0,CUT+1,CUT-1)
        self.latest(80,CUT-1,CUT)
        self.assertIsNone(self.live()[1])

    def test_sampled_time_before_a_rollback_also_bounds_later_candles(self):
        self.prepare()
        self.db.second(CUT,dict(sampled=CUT+12,generation="g",i10=.5),clock=lambda:CUT-2)
        self.latest(0,CUT-1,CUT)
        self.assertIsNone(self.live()[1])

    def test_market_ready_before_a_rollback_also_bounds_later_candles(self):
        self.prepare()
        store(self.db,"oi_5m",[(T,"100",{})],"rest_history",CUT+12,
              clock=lambda:CUT+12 if self.db.conn.in_transaction else CUT-2)
        self.latest(0,CUT-1,CUT)
        self.assertIsNone(self.live()[1])

    def test_lost_clock_cannot_poison_recovery_or_recertify_the_prior_window(self):
        self.seconds(60)
        self.prepare()
        self.latest(0,T+50,T+51)
        self.db.sync_context(False)
        self.db.second(T+DAY,dict(sampled=T+DAY+50,reason="clock"),clock=lambda:T+DAY+100)
        self.latest(80,T+DAY,T+DAY+50)
        self.assertIsNone(at_cutoff(self.db,T)[0])
        self.assertIsNone(self.db.context_bounds(T+2*DAY))
        with patch("monitor.storage.now_ms",return_value=CUT+1) as clock:
            self.db.sync_context(None)
            self.assertIsNone(self.db.context_bounds(T+2*DAY))
            self.db.sync_context(True)
            self.db.sync_context(True)
            self.assertEqual(clock.call_count,2)  # one max-ID check per table, once
        self.assertIsNone(self.db.decision_fence(T,CUT)["bars"])
        self.assertFalse(any(self.db.decision_fence(T,CUT)["seconds"]))
        for i in range(33):
            self.latest(50+i%2,CUT+2+i,CUT+3+i)
        self.assertEqual(self.db.decision_fence(T+STEP,CUT+STEP)["bars"][1],CUT+35)

    def test_untrusted_clock_sample_does_not_set_a_future_high_water_mark(self):
        self.prepare()
        self.db.second(T+DAY,dict(sampled=T+DAY+50,reason="clock"),clock=lambda:T+DAY+100)
        self.latest(0,CUT-1,CUT)
        self.assertIsNotNone(self.live()[1])

    def test_clock_recovery_during_grace_cannot_recertify_a_late_commit(self):
        self.prepare()
        self.latest(0,CUT-1,CUT+20)
        self.assertIsNone(self.live()[1])
        self.db.sync_context(False)
        with patch("monitor.storage.now_ms",return_value=CUT):
            self.db.sync_context(True)
        self.assertIsNone(self.live()[1])
        self.assertIsNotNone(self.db.decision_fence(T+STEP,CUT+STEP)["bars"])

    def test_clock_recovery_does_not_reverse_id_withdrawal(self):
        self.prepare()
        self.db.confirm_context("bars",1,lambda:T+20)
        self.latest(0,CUT-1,CUT)
        self.db.sync_context(False)
        with patch("monitor.storage.now_ms",return_value=CUT):
            self.db.sync_context(True)
        self.assertIsNone(self.db.decision_fence(T+STEP,CUT+STEP)["bars"])
        self.assertIsNotNone(self.db.context_bounds(CUT+STEP)["market"])

    def test_repeated_id_disables_the_bar_prefix(self):
        self.prepare()
        last=self.db.context_bounds(CUT)["bars"][0]
        self.db.confirm_context("bars",last,lambda:T+10)
        self.latest(0,T+20,T+21)
        self.assertIsNone(self.live()[3]["input_fence"]["bars"])

    def test_book_slot_confirmed_at_cutoff_and_duplicate_cannot_replace_it(self):
        self.seconds(59)
        last=dict(sampled=T-900,i10=.25,generation="a")
        def committed():
            self.assertFalse(self.db.conn.in_transaction)
            self.assertIsNotNone(self.reader.conn.execute("SELECT 1 FROM seconds WHERE t=?",(T-1000,)).fetchone())
            return CUT
        self.assertTrue(self.db.second(T-1000,last,clock=committed))
        self.assertFalse(self.db.second(T-1000,dict(last,i10=.75),clock=lambda:CUT+1))
        d=self.live()[3]
        self.assertEqual((d["book_valid_seconds"],d["book_60s"]),(60,.25))
        self.assertEqual(d["input_fence"]["seconds"][-1],CUT)

    def test_late_second_is_not_part_of_replay_or_a_filter_on_flows(self):
        self.seconds(59)
        self.prepare(full=True)
        self.latest(0,T+50,T+51)
        first=self.live()
        self.assertEqual(self.store(first),"opp")
        self.db.second(T-1000,dict(sampled=T-900,i10=.25,generation="a"),clock=lambda:CUT+1)
        self.latest(80,CUT-1,CUT)
        self.assertEqual(first,self.live())
        self.assertEqual(first,at_cutoff(self.reader,T))
        self.assertEqual((first[3]["book_valid_seconds"],first[3]["book_60s"]),(59,None))
        self.assertEqual(verify(self.reader)["recomputed_inputs"],1)

    def test_invalid_slot_or_pre_sample_commit_is_not_backdated(self):
        self.seconds(58)
        self.db.second(T-2000,dict(sampled=T-999,i10=.25,generation="a"),clock=lambda:T)
        self.db.second(T-1000,dict(sampled=T-900,i10=.25,generation="a"),clock=lambda:T-901)
        d=self.live()[3]
        self.assertEqual(d["book_valid_seconds"],58)
        self.assertEqual(d["input_fence"]["seconds"][-2:],[None,None])

    def test_restart_does_not_invent_old_second_marks_or_recertify_expired_bars(self):
        self.seconds(60)
        self.prepare()
        self.latest(0,T+50,T+51)
        saved=self.live()
        self.store(saved)
        with closing(DB(self.path)) as restarted:
            with patch("monitor.storage.now_ms",return_value=CUT-1):
                restarted.track_context()
            early=compute_live(self.path,T,restarted.decision_fence(T,CUT))
            self.assertEqual(early[:3],saved[:3])
            self.assertEqual(early[3]["book_valid_seconds"],0)
            with patch("monitor.storage.now_ms",return_value=CUT+1):
                restarted.track_context()
            self.assertIsNone(restarted.decision_fence(T,CUT)["bars"])
            self.assertEqual(at_cutoff(restarted,T),saved)
            self.assertEqual(verify(restarted)["legacy_inputs"],0)

    def test_untracked_or_wrong_version_and_time_fail_closed_in_live_path(self):
        self.prepare()
        self.latest(0,T+50,T+51)
        correct=self.db.decision_fence(T,CUT)
        for bad in (None,self.reader.decision_fence(T,CUT),dict(correct,end=T-STEP),
                    dict(correct,version="old"),dict(correct,cutoff=CUT+5000),
                    dict(correct,bars=[True,CUT]),dict(correct,bars=[10,CUT+1])):
            with self.subTest(fence=bad):
                f,s,q,d=compute_live(self.path,T,bad)
                self.assertEqual((f,s,q),(None,None,None))
                self.assertEqual(d["reason"],"unconfirmed_bars")
                self.assertEqual(d["input_fence"]["version"],DECISION_FENCE)

    def test_old_rows_keep_the_original_hash_and_are_reported_separately(self):
        self.prepare()
        self.latest(0,T+50,T+51)
        old=at_cutoff(self.reader,T)
        self.assertNotIn("input_fence",old[3])
        ids=[self.reader.visible(m,T-2*STEP,T,CUT)[1] for m in ("perp","spot")]
        self.assertEqual(old[3]["input_hash"],sha256(encode(ids).encode()).hexdigest())
        self.store(old)
        before=list(self.reader.conn.iterdump())
        check=verify(self.db)
        self.assertEqual((check["legacy_inputs"],check["confirmed_bar_prefixes"]),(1,0))
        self.assertEqual(at_cutoff(self.db,T),old)
        self.assertEqual(before,list(self.reader.conn.iterdump()))

    def test_proof_itself_is_bound_to_the_replay_hash(self):
        self.prepare()
        self.store(self.live())
        body=json.loads(self.db.conn.execute("SELECT body FROM decisions").fetchone()[0])
        body["input_fence"]["bars"][1]+=1
        with self.db.conn:
            self.db.conn.execute("UPDATE decisions SET body=?",(encode(body),))
        with self.assertRaisesRegex(ValueError,"replay mismatch"):
            verify(self.reader)

    def test_capture_freezes_the_writer_proof_before_starting_the_reader(self):
        with patch("monitor.storage.now_ms",return_value=T-90_000):
            capture=Capture(self.db,None,T-STEP,3600)
        self.prepare(full=True)
        self.latest(0,CUT-1,CUT+1)
        with patch("monitor.capture.now_ms",return_value=CUT+2), \
                patch.object(capture,"clock_healthy",return_value=True), \
                patch("monitor.capture.mature",side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(capture.decide())
        row=self.reader.conn.execute("SELECT result,body FROM decisions WHERE t=?",(T,)).fetchone()
        self.assertEqual(row[0],"unknown")
        self.assertEqual(json.loads(row[1])["input_fence"],self.db.decision_fence(T,CUT))
        self.assertEqual(verify(self.reader)["confirmed_bar_prefixes"],1)


class MatureLabelTests(TestCase):
    def setUp(self):
        path=Path(self.enterContext(TemporaryDirectory()))
        self.db=self.enterContext(closing(DB(path)))
        self.times=[T+i*2*HOUR for i in range(101)]
        self.now=self.times[-1]+14*STEP
        for t in self.times:
            self.db.record(VERSION,t,"same",t+HOUR,0,{"market":{"perp":{"ratio":1}}},False)

    def labels(self):
        return list(self.db.conn.execute("SELECT t,observed,body FROM labels ORDER BY t"))

    def endpoints(self,times,now):
        bars=[bar for t in times for bar in (candle(t+2*STEP),candle(t+14*STEP,price=95))]
        self.db.save_bars("perp",bars,"ws",now,clock=lambda:now)

    def test_first_hundred_missing_do_not_starve_the_next_event_or_change_its_label(self):
        last=self.times[-1]
        self.endpoints([last],self.now)
        mature(self.db,self.now-1)
        self.assertFalse(self.labels())
        mature(self.db,self.now)
        scored=self.labels()
        self.assertEqual([t for t,_,_ in scored],[last])
        self.assertEqual(json.loads(scored[0][2])["directional_change"],-.05)
        self.endpoints([T],self.now+1)
        self.db.save_bars("perp",[candle(last+14*STEP,price=105)],"rest",
                          self.now+1,clock=lambda:self.now+1)
        mature(self.db,self.now+1)
        self.assertEqual([t for t,_,_ in self.labels()],[T,last])
        self.assertEqual(self.labels()[1:],scored)

    def test_invalid_latest_revisions_are_skipped_without_scoring_older_revisions(self):
        self.endpoints(self.times,self.now)
        bad=[candle(t+2*STEP,price=0) for t in self.times[:-1]]
        self.db.save_bars("perp",bad,"rest",self.now,clock=lambda:self.now)
        mature(self.db,self.now)
        self.assertEqual([t for t,_,_ in self.labels()],self.times[-1:])

    def test_unusable_direction_neither_scores_nor_blocks_other_events(self):
        bodies=["{","{}",'{"market":null}']+[
            json.dumps({"market":{"perp":{"ratio":r}}}) for r in
            (None,"0.1",0,False,True,1.1,-1.1,float("inf"),float("nan"),-.25)]
        times=self.times[:len(bodies)]
        with self.db.conn:
            self.db.conn.executemany("UPDATE decisions SET body=? WHERE t=?",zip(bodies,times))
        self.endpoints(times,self.now)
        mature(self.db,self.now)
        labels=self.labels()
        self.assertEqual([t for t,_,_ in labels],times[-1:])
        self.assertEqual(json.loads(labels[0][2])["directional_change"],.05)

    def test_batch_still_takes_only_the_first_hundred_valid_events(self):
        self.endpoints(self.times,self.now)
        mature(self.db,self.now)
        self.assertEqual([t for t,_,_ in self.labels()],self.times[:100])
        mature(self.db,self.now+1)
        self.assertEqual([t for t,_,_ in self.labels()],self.times)
        self.assertEqual(self.labels()[-1][1],self.now+1)
