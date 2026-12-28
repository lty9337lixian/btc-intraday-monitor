from copy import deepcopy
from unittest import TestCase
from monitor.depth import Gap
from monitor.peak_shadow import Budget
from monitor.phase5d.depth_recovery import Recovery
from tests.test_monitor import book,diff,T


def narrow(budget=None):
    s=Recovery(book(.11),budget or Budget())
    # A real change of the synthetic best bid puts the lower bound only 8.5 bp away.
    assert s.push(T,0,diff(b=[["99.99","0"],["99.94","1"]])) is None
    assert s.book.margin_bp()<10
    return s


def issue(budget=None):
    s=narrow(budget)
    return s,s.push(T+1000,1000,diff(16,15,14,T+1000))


def wide(s):
    data=s.book.snapshot()
    data.update(E=s.book.exchange,T=s.book.exchange)
    for side,p in [("bids","99.6"),("asks","100.4")]:
        data[side].append([p,"2"])
        data[side].sort(key=lambda x:float(x[0]),reverse=side=="bids")
    return data


class TestRecovery(TestCase):
    def test_join_and_visibility(self):
        s,q=issue()
        self.assertIn("reason",s.sample(T+1000))
        self.assertEqual(s.response(q,wide(s),T+1220,1220),"restored")
        self.assertIn("i10",s.sample(T+1220))
        self.assertNotIn("i10",s.sample(T+1219))
        self.assertEqual(s.response(q,wide(s),T+1220,1220),"orphan")
        self.assertEqual(s.attempts[0]["visible_from"],T+1220)
        self.assertEqual(s.book.received,T+1000)

    def test_future_then_confirm(self):
        s,q=issue()
        snap=wide(s)
        snap["lastUpdateId"]=18
        self.assertEqual(s.response(q,snap,T+1100,1100),"waiting")
        snap["asks"].clear()
        self.assertNotIn("i10",s.sample(T+1100))
        s.push(T+1300,1300,diff(18,17,16,T+1300))
        self.assertIn("i10",s.sample(T+1300))

    def test_conflicts_waiting_and_current(self):
        for change in (lambda x:x["asks"][1].__setitem__(1,"44"),
                       lambda x:x.update(generation="new"),lambda x:x.update(s="ETHUSDT"),
                       lambda x:x.update(market="spot"),lambda x:x.update(lastUpdateId=14),
                       lambda x:x.update(E=True),lambda x:x.update(T=T-5000),
                       lambda x:x["bids"].reverse()):
            s,q=issue()
            original=s.book.snapshot()
            snap=wide(s)
            change(snap)
            self.assertEqual(s.response(q,snap,T+1220,1220),"unproven")
            self.assertEqual(s.book.snapshot(),original)
        s,q=issue()
        self.assertEqual(s.response(q,dict(wide(s),lastUpdateId=18),T+1200,1200),"waiting")
        s.push(T+1300,1300,diff(18,17,16,T+1300,b=[["99.94","4"]]))
        self.assertEqual(s.attempts[-1]["outcome"],"unproven")

    def test_untrusted_pressure_gap_clock_and_timeout(self):
        for fault in [dict(busy=True),dict(busy=None)]:
            s,q=issue()
            self.assertEqual(s.response(q,wide(s),T+1200,1200,**fault),"busy")
        s,q=issue()
        self.assertEqual(s.response(q,wide(s),T+3000,3000),"timeout")
        for fault in (lambda s,q:s.push(T+1200,1200,diff(20,17,18,T+1200)),
                      lambda s,q:s.response(q,wide(s),T+1200,1200,trusted=False),
                      lambda s,q:s.push(T+1600,1100,diff(18,17,16,T+1600))):
            s,q=issue()
            with self.assertRaises(Gap):fault(s,q)
            self.assertTrue(s.invalid)
            self.assertEqual(s.response(q,wide(s),T+1800,1800),"orphan")
            self.assertNotIn("i10",s.sample(T+1800))

    def test_optional_budget_and_disconnect(self):
        b=Budget()
        s,q=issue(b)
        self.assertIsNotNone(q)
        self.assertTrue(b.recover(1000))
        s.close()
        other,late=issue(b)
        self.assertIsNone(late)
        self.assertEqual(other.response(q,wide(s),T+1300,1300),"orphan")
        self.assertFalse(b.take(60999))
        self.assertTrue(b.take(61000))
        s,q=issue()
        s.budget.throttle(1100)
        self.assertEqual(s.response(q,wide(s),T+1200,1200),"busy")

    def test_duplicates_never_extend_deadline(self):
        s,q=issue()
        s.push(T+1800,1800,diff(16,15,14,T+1000))
        self.assertEqual(s.updates,2)
        self.assertEqual(s.response(deepcopy(q),wide(s),T+1800,1800),"orphan")
        self.assertEqual(s.response(q,wide(s),T+3000,3000),"timeout")

    def test_already_contradicted_before_overwrite(self):
        s,q=issue()
        snap=wide(s)
        snap["asks"][1][1]="900"
        snap["bids"].insert(-1,["99.88","9999"])
        s.push(T+1200,1200,diff(18,17,16,T+1200,a=[["100.11","3"]]))
        self.assertEqual(s.response(q,snap,T+1300,1300),"unproven")

    def test_remember_outlying_price_and_deletion(self):
        for qty in ("0","2"):
            s=narrow()
            q=s.push(T+1000,1000,diff(16,15,14,T+1000,b=[["99.88",qty]]))
            s.push(T+1200,1200,diff(18,17,16,T+1200))
            response=wide(s)
            response["bids"].insert(-1,["99.88","9999"])
            self.assertEqual(s.response(q,response,T+1300,1300),"unproven")

    def test_monotonic_silence_and_relative_drift(self):
        s=narrow()
        with self.assertRaises(Gap):
            s.push(T+1900,2200,diff(16,15,14,T+1900))
        s=narrow()
        s.push(T+600,1000,diff(16,15,14,T+600))
        with self.assertRaises(Gap):
            s.push(T+1500,1100,diff(18,17,16,T+1500))

    def test_bounded_buffer(self):
        s,q=issue()
        for n in range(1,65):
            k=16+n*2
            s.push(T+1000+n,1000+n,diff(k,k-1,k-2,T+1000+n))
        self.assertEqual(s.attempts[-1]["outcome"],"overflow")
        self.assertEqual(s.response(q,wide(s),T+1100,1100),"orphan")

    def test_busy_resets_streak_and_no_refill_on_natural_recovery(self):
        s=narrow()
        for i,t in enumerate([800,1300,1800,2300],1):
            k=14+i*2
            q=s.push(T+t,t,diff(k,k-1,k-2,T+t),busy=t==800)
            self.assertEqual(bool(q),i==4)
        s.push(T+2400,2400,diff(24,23,22,T+2400,b=[["99.99","2"]]))
        self.assertEqual(s.attempts[-1]["outcome"],"natural")
