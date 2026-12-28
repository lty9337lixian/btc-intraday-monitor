"""Offline refresh rehearsal. Never open a socket."""
from hashlib import sha256
import gzip
import json
from unittest import TestCase

from monitor.depth import Gap
from monitor.depth_trial import Allowance,Preview,scan
from tests.test_monitor import T,book,diff


def newer(limit=.30,last=14):
    snap=book(limit).snapshot()
    if limit>.11:
        snap["bids"].insert(1,["99.89","2"])
        snap["asks"].insert(1,["100.11","2"])
    snap["lastUpdateId"]=last
    return snap


def start(limit=.11,allowance=None):
    p=Preview(book(limit),allowance or Allowance())
    token=p.push(T,diff(),1000)
    return p,token


class TrialTests(TestCase):
    def test_wider_matches_current_and_preserves_native_levels(self):
        p,k=start()
        old=p.book
        before=old.summary(T)
        self.assertEqual(p.finish(k,newer(),T+50,1050),"wider")
        self.assertGreater(p.book.margin_bp(),old.margin_bp())
        for key in ("generation","u","received","exchange","bid10","ask10","i10"):
            self.assertEqual(before[key],p.book.summary(T+50)[key])
        self.assertEqual(p.finish(k,newer(),T+60,1060),"discarded")

    def test_future_snapshot_cannot_run_ahead(self):
        p,k=start()
        self.assertEqual(p.finish(k,newer(last=16),T+10,1010),"waiting")
        self.assertEqual(p.book.last,14)
        p.push(T+150,diff(16,15,14,T+150),1150)
        self.assertEqual(p.finish(k,newer(last=16),T+160,1160),"wider")

    def test_old_thin_mismatch_or_duplicate_keeps_book(self):
        bad=newer()
        bad["bids"].append(["99.95","2"])
        dup=newer()
        dup["bids"].append(["99.990","3"])
        for snap in [bad,dup,newer(last=13),newer(.05),{},None]:
            p,k=start()
            old=p.book.snapshot()
            self.assertEqual(p.finish(k,snap,T+1,1001),"discarded")
            self.assertEqual(old,p.book.snapshot())

    def test_wrong_identity_or_time_rejected_before_wait(self):
        for extra in (dict(generation="stale"),dict(s="ETHUSDT"),dict(symbol="ETHUSDT"),
                      dict(E=T-3000),dict(T=T+3000),dict(E=T,T=T+1),dict(T=None)):
            p,k=start()
            self.assertEqual(p.finish(k,dict(newer(last=16),**extra),T+10,1010),"discarded")
        p,k=start()
        good={name:newer()[name] for name in ("bids","asks","lastUpdateId")}
        self.assertEqual(p.finish(k,dict(good,T=T,E=T+1),T+10,1010),"wider")

    def test_cancel_busy_expired_and_clock(self):
        for t,m,args in [(T+10,1010,{"busy":True}),(T+10,1010,{"trusted":False}),
                         (T-1,1001,{}),(T+2000,3000,{}),(T+1000,1010,{})]:
            p,k=start()
            self.assertEqual(p.finish(k,newer(),t,m,**args),"discarded")
            self.assertIsNone(p.pending)

    def test_wait_does_not_reset_deadline_or_change_response(self):
        for swap in (False,True):
            p,k=start()
            self.assertEqual(p.finish(k,newer(last=16),T+80,1080),"waiting")
            if swap:
                p.push(T+100,diff(16,15,14,T+100),1100)
                self.assertEqual(p.finish(k,newer(.4,16),T+140,1140),"discarded")
            else:
                self.assertEqual(p.finish(k,newer(last=16),T+10,1010),"discarded")

    def test_malformed_increment_cannot_confirm(self):
        for patch in (dict(pu=14.2),dict(U="15"),dict(u=True),dict(b={}),dict(a=""),
                      dict(b=[["99.99","0"],["99.990","3"]]),dict(a=["12"]),
                      dict(generation="other"),dict(T=T+99999),dict(T=T-3000)):
            p,k=start()
            self.assertEqual(p.finish(k,newer(last=16),T+10,1010),"waiting")
            with self.assertRaises(Gap):
                p.push(T+100,dict(diff(16,15,14,T+100),**patch),1100)
            self.assertTrue(p.invalid)
            self.assertEqual(p.finish(k,newer(last=16),T+120,1120),"discarded")

    def test_same_id_update_may_not_mask_bad_snapshot(self):
        for qty,expected in (("1","discarded"),("4","wider")):
            p,k=start()
            p.push(T+150,diff(16,15,14,T+150,b=[["99.99","4"]]),1150)
            snap=newer(last=16)
            snap["bids"][0][1]=qty
            self.assertEqual(p.finish(k,snap,T+160,1160),expected)

    def test_cannot_bridge_a_blind_interval(self):
        p,k=start()
        p.push(T+90,diff(16,15,14,T+90,b=[["99.99","0"]]),1090)
        self.assertLess(p.book.margin_bp(),10)
        p.push(T+100,diff(18,17,16,T+100,b=[["99.99","3"]]),1100)
        self.assertEqual(p.finish(k,newer(last=18),T+140,1140),"discarded")

    def test_rapid_contraction_does_not_use_future_events(self):
        for adaptive in (False,True):
            p=Preview(book(.20),Allowance(),adaptive=adaptive)
            self.assertIsNone(p.push(T,diff(),1000))
            k=p.push(T+300,diff(16,15,14,T+300,b=[["99.99","0"],["99.89","2"]]),1300)
            self.assertTrue(12<p.book.margin_bp()<18)
            self.assertEqual(bool(k),adaptive)

    def test_rate_limit_shared_across_socket_generations(self):
        a=Allowance()
        _,first=start(allowance=a)
        self.assertIsNotNone(first)
        for offset,allowed in ((59999,False),(60000,True)):
            b=book(.11)
            b.generation=str(offset)
            self.assertEqual(bool(Preview(b,a).push(T+offset,diff(ts=T+offset),1000+offset)),allowed)

    def test_broken_sequence_clock_and_stale_event_abandon_epoch(self):
        for offset,mono,patch in ((100,1100,dict(pu=12)),(-1,1100,{}),(50,900,{}),
                                  (3000,4000,{}),(100,1100,dict(E=T-2500))):
            p,k=start()
            with self.assertRaises(Gap):
                p.push(T+offset,dict(diff(16,15,14,T+offset),**patch),mono)
            self.assertTrue(p.invalid)
            self.assertEqual(p.finish(k,newer(),T+10,1010),"discarded")

    def test_segment_integrity_is_required(self):
        b=book(.11)
        b.generation="abcdefabcdef"
        data=(json.dumps(dict(schema=1,checkpoint=b.snapshot()))+"\n"+
              json.dumps([1,T,diff()])+"\n").encode()
        raw=gzip.compress(data)
        info=(f"{T}-{b.generation}.ndjson.gz",len(raw),sha256(raw).hexdigest())
        result=scan(info,raw,Allowance())
        self.assertEqual(result["signals"][0]["state"],"censored")
        same_time=gzip.compress(data+(json.dumps([2,T,diff(16,15,14,T,b=[["99.99","0"]])])+"\n").encode())
        same_info=(info[0],len(same_time),sha256(same_time).hexdigest())
        same=scan(same_info,same_time,Allowance())
        self.assertEqual(same["signals"][0]["next_observed_loss_ms"],0)
        with self.assertRaises(ValueError):
            scan(info,raw[:-1],Allowance())
        with self.assertRaises(Gap):
            scan((f"{T+1}-{b.generation}.ndjson.gz",*info[1:]),raw,Allowance())
