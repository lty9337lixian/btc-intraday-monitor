"""Calendar coverage and read-only trade replay on isolated local databases."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from monitor import flows
from monitor.market import MINUTE
from monitor.minute_review import GRACE
from monitor.review_replay import replay
from monitor.review_store import Review, ReviewStore
from monitor.storage import DB
from monitor.tape import Tape, Writer, replay_block
from tests.test_review import page
from tests.test_tape import T, tick

START = T-MINUTE
CUTOFF = T+3000


class FlowPrefixTests(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.tape = self.enterContext(closing(Tape(self.root, clock=lambda: T+2000)))

    def put(self, market, *rows):
        self.tape.append(market, list(rows), T+1000, "ws")

    def test_checkpoint_during_decode_and_one_prefix_for_both_markets(self):
        self.put("spot", tick(1,START-1))
        for i in range(2,72):
            self.put("spot", tick(i,START+i))
        self.put("spot", tick(72,T))
        self.put("perp", tick(1,START-1), tick(2,T-1))
        c = self.tape.conn
        c.execute("PRAGMA busy_timeout=10")
        observed = []

        def decode(block):
            if block[0] in (1,66):
                # Same cutoff timestamps, but committed after this particular read began.
                if not observed:
                    self.put("perp", tick(3,T))
                else:
                    self.put("spot", tick(75,T+1))
                observed.append(c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0])
            return replay_block(block)

        with patch("monitor.flows.replay_block", side_effect=decode):
            result = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(observed, [0,0])
        self.assertEqual(result["spot"]["flow"]["count"],70)
        self.assertEqual(result["spot"]["holes"],0)
        self.assertEqual(result["perp"]["flow"],{"reason":"waiting"})
        later = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(later["spot"]["holes"],2)
        self.assertEqual(later["perp"]["flow"]["count"],1)

    def test_unpublished_tail_cannot_appear_halfway_through_a_read(self):
        self.put("spot", tick(1,START-1), tick(2,T))
        self.put("perp", tick(1,START-1), tick(3,T))
        c = self.tape.conn
        with c:
            c.execute("UPDATE blocks SET ready=NULL WHERE market='perp'")

        def publish(block):
            self.tape.recover()
            return replay_block(block)

        with patch("monitor.flows.replay_block", side_effect=publish):
            result = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(result["perp"]["flow"],{"reason":"waiting"})
        self.assertEqual(result["perp"]["holes"],0)
        self.assertEqual(flows.tick_summary(self.root,CUTOFF,{})["perp"]["holes"],1)

    def test_upper_fences_both_edges_and_holes(self):
        self.put("perp", tick(1,START-1), tick(2,T-1))
        self.put("perp", tick(4,T))
        early = flows.tick_summary(self.root,CUTOFF,{},upper=1)["perp"]
        self.assertEqual((early["flow"],early["holes"]),({"reason":"waiting"},0))
        late = flows.tick_summary(self.root,CUTOFF,{},upper=2)["perp"]
        self.assertEqual((late["flow"],late["holes"]),({"reason":"gap"},1))
        self.assertEqual(flows.minute(self.tape,"perp",T,CUTOFF,upper=0),{"reason":"waiting"})
        for bound in (-1, True, "1"):
            with self.assertRaises(ValueError):
                flows.tick_summary(self.root,CUTOFF,{},upper=bound)

    def test_late_interior_block_and_gap_across_page_edge_never_pass(self):
        self.put("spot", tick(1,START-1))
        for i in range(2,65):
            self.put("spot", tick(i,START+i))
        self.put("spot", tick(66,T-1),tick(67,T))
        self.assertEqual(flows.minute(self.tape,"spot",T,CUTOFF),{"reason":"gap"})
        self.put("perp", tick(1,START-1))
        self.put("perp", tick(2,T-1))
        self.put("perp", tick(3,T))
        with self.tape.conn as c:
            c.execute("UPDATE blocks SET ready=? WHERE market='perp' AND first_id=2",(CUTOFF+1,))
        self.assertEqual(flows.tick_summary(self.root,CUTOFF,{})["perp"]["flow"],{"reason":"invalid"})

    def test_more_than_one_page_of_holes(self):
        self.put("perp", *(tick(2*i+1, START+i) for i in range(610)))
        self.assertEqual(flows.tick_summary(self.root,CUTOFF,{})["perp"]["holes"],609)

    def test_live_requires_witness_and_offline_copy_does_not(self):
        with closing(DB(self.root)):
            pass
        self.put("perp", tick(1,START-1), tick(2,T))
        def live():
            return flows.analysis(self.root,15,lambda:CUTOFF,require_tape_proof=True)
        with patch("monitor.publication.tape_bound",return_value=None):
            result = live()
        self.assertTrue(result["ticks"]["error"])
        self.assertIn("cvd",result)
        self.assertIn("quadrant",result)
        with patch("monitor.publication.tape_bound",return_value=0):
            self.assertEqual(live()["ticks"]["perp"]["flow"],{"reason":"waiting"})
        with patch("monitor.publication.tape_bound",return_value=1):
            self.assertEqual(live()["ticks"]["perp"]["flow"]["count"],0)
        self.assertEqual(flows.analysis(self.root,15,lambda:CUTOFF)["ticks"]["perp"]["flow"]["count"],0)

    def exclusion_writer(self):
        self.enterContext(closing(DB(self.root)))
        self.enterContext(patch("monitor.tape.closed_horizon",return_value=T))
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        w = self.enterContext(closing(Writer(self.root)))
        w.tape.clock = lambda: CUTOFF
        return w

    def test_late_exclusion_revokes_only_current_perp_detail(self):
        for m in ("spot","perp"):
            self.put(m,tick(1,START-1),tick(2,START+1),tick(3,T))
        writer = self.exclusion_writer()
        old = dict(end=T,received_by=T+2000,state="matched",expected=1,count=1)
        status = {"verified_perp":{"at":T+2100,"minutes":[old]}}
        earlier = flows.tick_summary(self.root,CUTOFF-1,status)
        self.assertEqual(earlier["perp"]["flow"]["count"],1)
        self.assertEqual(writer.exclude_perp({2:("ADL",START+1,CUTOFF-10)}),[2])
        current = flows.tick_summary(self.root,CUTOFF,status)
        self.assertEqual(current["perp"]["flow"],{"reason":"excluded"})
        self.assertEqual(current["spot"]["flow"]["count"],1)
        self.assertEqual(current["perp"]["review"]["latest"]["state"],"matched")
        self.assertEqual(old["state"],"matched")
        self.assertEqual(flows.tick_summary(self.root,CUTOFF-1,status),earlier)

    def test_new_lower_id_exclusion_does_not_change_a_read_in_progress(self):
        for m in ("spot","perp"):
            self.put(m,tick(1,START-1),tick(2,T-1),tick(3,T))
        writer = self.exclusion_writer()
        writer.exclude_perp({900:("NA",T+1,CUTOFF-5)})
        inserted = []

        def decode(block):
            if not inserted:
                inserted.extend(writer.exclude_perp({2:("ADL",T-1,CUTOFF-2)}))
                self.assertEqual(writer.tape.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0],0)
            return replay_block(block)

        with patch("monitor.flows.replay_block",side_effect=decode):
            first = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(inserted,[2])
        self.assertEqual(first["perp"]["flow"]["count"],1)
        self.assertEqual(flows.tick_summary(self.root,CUTOFF,{})["perp"]["flow"],{"reason":"excluded"})

    def test_first_exclusion_between_the_two_prefix_queries_uses_one_snapshot(self):
        self.put("perp",tick(1,START-1),tick(2,T-1),tick(3,T))
        writer = self.exclusion_writer()
        original = flows.exclusion_bound

        def after_block_bound(c,cutoff):
            # The optional table itself appears after reading the block prefix.
            self.assertEqual(writer.exclude_perp({2:("ADL",T-1,CUTOFF-2)}),[2])
            return original(c,cutoff)

        with patch("monitor.flows.exclusion_bound",side_effect=after_block_bound):
            first = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(first["perp"]["flow"]["count"],1)
        self.assertEqual(flows.tick_summary(self.root,CUTOFF,{})["perp"]["flow"],{"reason":"excluded"})

    def test_exclusion_at_either_anchor_also_invalidates_the_minute(self):
        writer = self.exclusion_writer()
        for ident, target in ((1,T),(6,T+2*MINUTE)):
            self.tape.clock = lambda:target+1000
            writer.tape.clock = lambda:target+1300
            self.tape.append("perp", [tick(i+(3 if ident==6 else 0),t)
                            for i,t in enumerate((target-MINUTE-1,target-1,target),1)],target+100,"ws")
            writer.exclude_perp({ident:("ADL",target if ident==6 else target-MINUTE-1,target+1100)})
            self.assertEqual(flows.minute(self.tape,"perp",target,target+1300),{"reason":"excluded"})

    def test_missing_exclusion_bound_keeps_spot_and_never_guesses_perp(self):
        for m in ("spot","perp"):
            self.put(m,tick(1,START-1),tick(2,T))
        with patch("monitor.flows.exclusion_bound",side_effect=ValueError):
            r = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(r["perp"]["flow"],{"reason":"unconfirmed"})
        self.assertEqual(r["spot"]["flow"]["count"],0)

    def test_lost_exclusion_evidence_after_prefix_does_not_certify_the_perpetual(self):
        for m in ("spot","perp"):
            self.put(m,tick(1,START-1),tick(2,T-1),tick(3,T))
        writer = self.exclusion_writer()
        writer.exclude_perp({2:("ADL",T-1,CUTOFF-2)})

        def decode(block):
            with writer.tape.conn as c:
                c.execute("UPDATE perp_exclusions SET confirmed=NULL WHERE id=2")
            return replay_block(block)

        with patch("monitor.flows.replay_block",side_effect=decode):
            result = flows.tick_summary(self.root,CUTOFF,{})
        self.assertEqual(result["perp"]["flow"],{"reason":"unconfirmed"})
        self.assertEqual(result["spot"]["flow"]["count"],1)
        self.assertEqual(flows.minute(self.tape,"perp",T,CUTOFF),{"reason":"unconfirmed"})


class CalendarReplayTests(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.ledger = self.enterContext(closing(ReviewStore(self.root,lambda:self.now)))
        self.rev = Review(self.root,START)

    def seal(self,t):
        self.rev.offer("perp","bar",t,t+1000,page(t,19))
        self.rev.finish(t,t+GRACE+1,True)
        while not self.rev.queue.empty():
            _, (method,*args) = self.rev.queue.get_nowait()
            self.now = t+(GRACE+2 if method=="freeze" else 2000)
            getattr(self.ledger,method)(*args)

    def test_short_history_is_not_a_complete_day(self):
        self.seal(T)
        r = replay(self.root)
        self.assertTrue(r["visible_cards_consistent"])
        self.assertFalse(r["window"]["complete"])
        self.assertEqual(r["window"]["before_archive"],1439)
        self.assertEqual(r["window"]["missing_ends"],[])
        self.assertEqual(r["consistent_card_grades"],{"spot":{"unknown":1},"perp":{"aggregate":1}})
        self.assertIn("trade_blocks",r["not_verified"])
        self.assertTrue(replay(self.root,1)["window"]["complete"])

    def test_invisible_last_card_and_missing_middle_are_not_replaced_by_older_rows(self):
        for t in (T,T+MINUTE,T+3*MINUTE):
            self.seal(t)
        with self.ledger.c as c:
            c.execute("UPDATE cards SET visible=NULL WHERE end=?", (T+3*MINUTE,))
        r = replay(self.root,3)
        self.assertEqual(r["records"],1)
        self.assertTrue(r["visible_cards_consistent"])
        self.assertEqual(r["window"]["missing_ends"],[T+2*MINUTE])
        self.assertEqual(r["window"]["unpublished_ends"],[T+3*MINUTE])
        self.assertFalse(r["window"]["complete"])

    def test_explicit_end_detects_both_outside_edges_even_on_empty_copy(self):
        empty = replay(self.root,2,end=T)
        self.assertFalse(empty["visible_cards_consistent"])
        self.assertEqual(empty["window"]["missing_ends"],[START,T])
        self.seal(T)
        r = replay(self.root,3,end=T+MINUTE)
        self.assertEqual(r["window"]["missing_ends"],[START,T+MINUTE])
        self.assertFalse(r["window"]["complete"])
        with self.assertRaises(ValueError):
            replay(self.root,1,end=T+1)

    def test_original_digest_covers_only_card_and_separate_fingerprint_includes_fence(self):
        self.rev.second(START,START+1,START+2,"abc",7)
        self.seal(T)
        before = replay(self.root,1)
        with self.ledger.c as c:
            c.execute("UPDATE cards SET fence=json_remove(fence,'$.depth')")
        after = replay(self.root,1)
        self.assertEqual(before["sha256"],after["sha256"])
        self.assertNotEqual(before["stored_cards_sha256"],after["stored_cards_sha256"])
        self.assertIn("book_seconds",after["not_verified"])

    def test_bad_visibility_and_malformed_evidence_are_reported_per_minute(self):
        self.seal(T)
        self.seal(T+MINUTE)
        with self.ledger.c as c:
            c.execute("UPDATE cards SET visible=generated-1 WHERE end=?", (T,))
            c.execute("UPDATE cards SET fence='{' WHERE end=?", (T+MINUTE,))
        result = replay(self.root,2)
        self.assertFalse(result["visible_cards_consistent"])
        self.assertEqual(result["mismatches"],[T,T+MINUTE])
