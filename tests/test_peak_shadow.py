"""Synthetic USD-M sequences, no socket, clock or production dependencies."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monitor.peak_shadow import Shadow, Budget, Gap, valid_rest, read_trace, replay, TRACE
from tests.test_monitor import book,diff,T
from tests.test_depth_trial import newer


def response(at=T+20,last=14):
    x=newer(.30,last)
    return dict(x,E=at,T=at-1)


def begin(budget=None):
    s=Shadow(book(.11),budget or Budget())
    ticket=s.push(T,1000,diff())
    return s,ticket


def exercise(mode,latency,fail=False):
    """Construct a rapid narrowing, followed by a real within-band mid-price shift.
    Extra levels below the initial snapshot are available only after a valid handover.
    """
    trial=Shadow(book(.20),Budget(),mode=mode)
    events=[
        (0,diff()),
        (300,diff(16,15,14,T+300,b=[["99.99","0"],["99.89","2"]])),
        (900,diff(18,17,16,T+900,a=[["100.01","0"],["99.94","2"]])),
        (1300,diff(20,19,18,T+1300,a=[["99.94","0"],["99.90","1"]],b=[["99.89","0"],["99.83","1"]])),
        (2300,diff(22,21,20,T+2300)),
    ]
    replies=[]
    for i,(dt,x) in enumerate(events):
        while replies and replies[0][0]<dt:
            t,k,y=replies.pop(0)
            trial.response(k,y,T+t,1000+t)
        req=trial.push(T+dt,1000+dt,x)
        if req:
            at=dt+latency
            snap=trial.trial.book.snapshot()
            snap.update(E=T+dt,T=T+dt)
            snap["bids"].append(["99.55","1"])
            snap["asks"].append(["100.45","1"])
            for key in ("bids","asks"):
                snap[key].sort(key=lambda item:float(item[0]),reverse=key=="bids")
            if fail:
                snap["bids"][0][1]="222"
            replies.append((at,req,snap))
    return trial.summary(T,T+3000)


class TestShadow(unittest.TestCase):
    def test_recovery_capacity_is_reserved_across_sockets(self):
        b=Budget()
        one,token=begin(b)
        self.assertTrue(token)
        one.close()
        self.assertFalse(b.take(1001))
        self.assertTrue(b.recover(1002))
        self.assertFalse(b.recover(1003))
        self.assertFalse(b.take(60999))
        self.assertTrue(b.take(61000))
        self.assertTrue(b.recover(61002))
        with self.assertRaises(ValueError):
            b.take(60000)

    def test_rate_limit_blocks_both(self):
        b=Budget()
        b.throttle(1000)
        self.assertFalse(b.recover(90000))
        self.assertFalse(b.take(91000))
        self.assertTrue(b.take(121000))

    def test_faster_only_when_justified(self):
        x=exercise("adaptive",550)
        y=exercise("fixed",550)
        self.assertEqual(x["states"],{"wider":1})
        self.assertEqual(y["states"],{"coverage_lost":1})
        self.assertGreater(x["samples"]["gain"],0)
        self.assertEqual(y["samples"]["gain"],0)
        self.assertEqual(x["samples"]["loss"],0)

    def test_bad_or_late_never_erases_missing(self):
        for result in (exercise("adaptive",200,True),exercise("adaptive",1200)):
            self.assertEqual(result["samples"]["gain"],0)
            self.assertEqual(result["samples"]["neither"],2)

    def test_widening_preserves_opposite_flank(self):
        from monitor.depth import Book
        data=book(.11).snapshot()
        data["asks"].extend([["100.3","2"],["100.50","2"]])
        s=Shadow(Book(data,"test"),Budget())
        req=s.push(T,1000,diff())
        self.assertEqual(s.response(req,response(),T+20,1020),"wider")
        self.assertEqual(s.requests[-1]["active_bounds"],["99.7","100.50"])
        s.push(T+1000,2000,diff(16,15,14,T+1000,b=[["100.22","2"]],
                               a=[["100.01","0"],["100.11","0"],["100.24","1"]]))
        self.assertEqual(s.summary(T,T+2000)["samples"]["both"],2)

    def test_equivalent_numeric_encoding(self):
        s,k=begin()
        r=response()
        r["bids"][0][0]="99.990"
        r["asks"][0][0]="100.010"
        self.assertEqual(s.response(k,r,T+80,1080),"wider")
        s.push(T+100,1100,diff(16,15,14,T+100))
        self.assertFalse(s.invalid)

    def test_bootstrap_same_id_conflict_buffered_and_unbuffered(self):
        for guard in ("bootstrap",None):
            s=Shadow(book(.11),Budget())
            with self.assertRaisesRegex(Gap,"contradicts"):
                s.push(T,1000,diff(12,b=[["99.99","999"]]),guard=guard)
            self.assertTrue(s.invalid)
            self.assertFalse(s.samples)

    def test_dispatch_moves_next_window_and_checks_rx(self):
        s,k=begin()
        s.dispatch(k,1100)
        with self.assertRaises(ValueError):
            s.dispatch(k,1100)
        with self.assertRaises(ValueError):
            s.response(k,response(),T+120,1120,rx=1099)
        self.assertFalse(s.budget.take(61000))
        self.assertTrue(s.budget.take(61100))

    def test_protected_frames_not_pressure(self):
        s=Shadow(book(.11),Budget())
        s.push(T,1000,diff(),guard="bootstrap")
        s.push(T+100,1100,diff(16,15,14,T+100),guard="closing")
        self.assertFalse(s.requests)
        self.assertEqual(s.pressure,0)
        self.assertEqual(s.guards,{"bootstrap":1,"closing":1})

    def test_increment_growth_after_switch_fails_closed(self):
        s,k=begin()
        self.assertEqual(s.response(k,response(),T+20,1020),"wider")
        with self.assertRaisesRegex(Gap,"level limit"):
            s.push(T+100,1100,diff(16,15,14,T+100,b=[[f"99.8{i:04d}","1"] for i in range(4100)]))
        self.assertTrue(s.invalid)
        self.assertEqual(s.updates,1)

    def test_private_transport_only(self):
        from types import SimpleNamespace
        from docs.runbooks.peak_20261220.record_local import single_attempt
        cc=lambda: SimpleNamespace(session=SimpleNamespace(_retry_connection=True))
        client,other=cc(),cc()
        single_attempt(client)
        self.assertIs(client.session._retry_connection,False)
        self.assertIs(other.session._retry_connection,True)
        with self.assertRaises(ValueError):
            single_attempt(SimpleNamespace(session=SimpleNamespace()))

    def test_timed_trace_fences(self):
        def short():
            rows=[]
            def add(kind,m,**extra):
                rows.append(dict(kind=kind,i=len(rows),m=m,wall=T+m,**extra))
            add("begin",0,mode="adaptive",seconds=12,symbol="BTCUSDT",version=TRACE)
            add("clock_start",1)
            add("clock",3,server=T+2)
            add("update",100,payload=diff(14,10,9,T+100,b=[["99.99","3"]]))
            add("request",110,ticket=0)
            snap=book(.11).snapshot()
            snap.pop("generation")
            add("response",200,ticket=0,rx=198,payload=dict(snap,lastUpdateId=14,E=T+170,T=T+160))
            add("update",400,rx=400,payload=diff(16,15,14,T+400))
            add("request",450,ticket=1)
            r=response(T+451,16)
            r.pop("generation")
            add("response",451,ticket=1,rx=451,payload=r)
            for j in range(1,12):
                dt=400+j*1000
                add("update",dt,rx=dt,payload=diff(16+j,16+j,15+j,T+dt))
            add("clock_start",12100)
            add("clock",12110,server=T+12105)
            add("end",12111,cpu_ms=30,rss_native=123)
            return rows
        sample=replay(short())
        self.assertEqual(sample["states"],{"wider":1})
        self.assertEqual(sample["requests"][0]["wire_ms"],1)
        for rx in (380,449,452):
            x=short()
            x[8]["rx"]=rx
            with self.assertRaises(ValueError):
                replay(x)
        x=short()
        x[5]["payload"]["bids"][0][1]="999"
        with self.assertRaisesRegex(Gap,"contradicts"):
            replay(x)
        x=short()
        x[0]["mode"]="calibration"
        with self.assertRaisesRegex(ValueError,"off-schedule"):
            replay(x)

    def test_wrong_market_stale_and_crossed_snapshot(self):
        for change in (dict(s="ETHUSDT"),dict(symbol="BTCUSD"),dict(T=T-3000),
                       dict(lastUpdateId=True),dict(asks=[["1","1"]]),dict(bids=[["99","0"]])):
            s,req=begin()
            self.assertEqual(s.response(req,dict(response(),**change),T+70,1070),"invalid_response")
            self.assertEqual(s.trial.book.snapshot(),s.control.snapshot())

    def test_pressure_and_generation_fences(self):
        s,k=begin()
        s.push(T+100,1100,diff(16,15,14,T+100),busy=True)
        self.assertEqual(s.response(k,response(),T+120,1120),"orphan")
        self.assertEqual(s.requests[0]["state"],"busy")
        other,n=begin()
        self.assertEqual(other.response(k,response(),T+80,1080),"orphan")
        self.assertIs(other.pending,n)
        self.assertEqual(other.response(n,response(),T+90,1090),"wider")

    def test_future_checkpoint_waits_and_does_not_replace_history(self):
        s,k=begin()
        old=deepcopy(s.samples)
        self.assertEqual(s.response(k,response(last=16),T+50,1050),"waiting")
        self.assertNotIn("after",s.requests[0])
        s.push(T+100,1100,diff(16,15,14,T+100))
        self.assertEqual(s.requests[0]["state"],"wider")
        self.assertEqual(s.requests[0]["completion_ms"],100)
        self.assertEqual(s.samples,old)

    def test_repeat_snapshot_rejected(self):
        s,k=begin()
        self.assertEqual(s.response(k,response(last=16),T+50,1050),"waiting")
        self.assertEqual(s.response(k,response(last=17),T+80,1080),"repeated_response")
        self.assertIsNone(s.pending)

    def test_busy_on_dispatch_and_clock_lapse(self):
        s=Shadow(book(.11),Budget())
        self.assertIsNone(s.push(T,1000,diff(),busy=True))
        req=s.push(T+100,1100,diff(16,15,14,T+100))
        self.assertIsNotNone(req)
        self.assertEqual(s.response(req,response(),T+110,1110,trusted=False),"clock")
        self.assertTrue(s.invalid)

    def test_same_update_wrong_quantity(self):
        s,k=begin()
        v=response()
        v["bids"][0][1]="17"
        self.assertEqual(s.response(k,v,T+100,1100),"discarded")
        self.assertEqual(s.control.snapshot(),s.trial.book.snapshot())

    def test_clock_loss_and_discontinuity_end_trial(self):
        for stamp,mono,msg in ((T+10,999,diff(16,15,14,T+10)),(T+100,1100,diff(16,15,10,T+100)),
                                (T+100,1100,dict(diff(),generation="other"))):
            s,k=begin()
            with self.assertRaises(Gap):
                s.push(stamp,mono,msg)
            self.assertTrue(s.invalid)
            self.assertEqual(s.response(k,response(),T+200,1200),"orphan")

    def test_missing_second_no_credit_and_exclusive_deadline(self):
        s,k=begin()
        self.assertEqual(s.response(k,response(at=T+2000),T+2000,3000),"timeout")
        self.assertEqual(s.summary(T,T+3000)["samples"]["absent"],2)

    def test_tampered_or_truncated_recording(self):
        with TemporaryDirectory() as folder:
            f=Path(folder)/"trace"
            for raw in (b'{"i":1,"m":2,"wall":1}\n',b"{}\n{}",b'{"i":0,"m":1,"wall":1}\n{"i":1,"m":0,"wall":2}\n'):
                f.write_bytes(raw)
                with self.assertRaises(ValueError):
                    read_trace(f,sha256(raw).hexdigest())
                with self.assertRaises(ValueError):
                    read_trace(f,"0"*64)

    def test_invalid_rest_shape(self):
        y=response()
        y["bids"].reverse()
        with self.assertRaises(ValueError):
            valid_rest(y,T+50,"test")
