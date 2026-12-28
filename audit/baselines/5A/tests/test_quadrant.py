import tempfile
import unittest
from decimal import Decimal as D
from pathlib import Path

from monitor.flows import analysis
from monitor.market import store, MINUTE, DAY
from monitor.quadrant import classify, quadrants
from monitor.storage import DB
from tests.test_monitor import candle
from tests.test_tape import T


def point(p=100, oi=200, ready=T):
    return {"price":(D(p),ready),"oi":(D(oi),ready)}


class QuadrantTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db=DB(Path(folder.name))
        self.addCleanup(self.db.close)

    def send(self, t, p, oi, ready):
        if p is not None:
            self.db.save_bars("perp",[candle(t,price=p)],"ws",ready,clock=lambda:ready)
        if oi is not None:
            store(self.db,"oi_5m",[(t,str(oi),{})],"rest_history",ready,clock=lambda:ready)

    def test_all_directions_and_flat(self):
        for p,i,k in [(101,201,"up_more"),(101,199,"up_less"),(99,201,"down_more"),
                      (99,199,"down_less"),(99,200,"flat"),(100,199,"flat"),(100,200,"flat")]:
            self.assertEqual(classify(point(),point(p,i))["kind"],k)
        r=classify(point(),point(101,199,T+1000))
        self.assertEqual((r["price_change"],r["oi_change"],r["ready"]),(.01,-.005,T+1000))

    def test_missing_or_nonpositive_not_flat(self):
        for bad in ({},point(0,100),point(50,0),point(50,"NaN"),point(2,-3)):
            self.assertEqual(classify(point(),bad)["kind"],"missing")

    def test_counts_disjoint_and_missing_separate(self):
        for j in range(31):
            self.send(T-(30-j)*DAY,100+j,200-j,T)
        q=quadrants(self.db,T,1440,T)
        self.assertEqual((q["counts"]["up_less"],q["expected"]),(30,30))
        for m in (15,60,240,1440):
            q=quadrants(self.db,T,m,T)
            self.assertEqual(sum(q["counts"].values()),30*1440//m)
            if m<1440:
                self.assertEqual(q["counts"]["missing"],q["expected"])

    def test_exact_endpoints_no_fallback_to_live(self):
        self.send(T-60*MINUTE,100,101,T)
        self.send(T-5*MINUTE,103,107,T)
        self.send(T,104,None,T)
        store(self.db,"oi_live",[(T,"102",{})],"rest_live",T,clock=lambda:T)
        d=analysis(self.db.directory,60,lambda:T)
        self.assertEqual(d["quadrant"]["current"]["missing"],["end_oi"])

    def test_revised_oi_and_price_obey_publication(self):
        self.send(T-15*MINUTE,100,100,T)
        self.send(T,105,99,T+20000)
        self.send(T,98,110,T+40000)
        self.assertEqual(quadrants(self.db,T,15,T+10000)["current"]["kind"],"missing")
        self.assertEqual(quadrants(self.db,T,15,T+21000)["current"]["kind"],"up_less")
        q=quadrants(self.db,T,15,T+40000)
        self.assertEqual(q["current"]["kind"],"down_more")
        self.assertEqual(q["current"]["ready"],T+40000)
        self.assertEqual(q["counts"]["down_more"],1)
        self.assertEqual(q["counts"]["missing"],2879)

    def test_corrupt_latest_endpoint_never_revives_old_oi_or_breaks_cvd(self):
        for i in range(4):
            self.send(T-i*5*MINUTE,100+i,100+i,T)
        self.send(T,None,"invalid-number",T+1)
        self.assertEqual(quadrants(self.db,T,15,T)["current"]["kind"],"down_less")
        d=analysis(self.db.directory,15,lambda:T+1)
        self.assertEqual(d["quadrant"]["current"]["missing"],["end_oi"])
        self.assertEqual(d["cvd"]["perp"]["value"],"60")
        self.assertIn("ticks",d)

    def test_cold_start_first_endpoint_is_not_synthesized(self):
        for i in range(30):
            self.send(T-i*DAY,100+i,200+i,T)
        self.send(T-30*DAY,130,None,T)
        q=quadrants(self.db,T,1440,T)
        self.assertEqual((q["counts"]["missing"],q["counts"]["down_less"]),(1,29))
        for i in range(31):
            self.send(T+5*MINUTE-i*DAY,100+i,200+i,T+5*MINUTE)
        later=quadrants(self.db,T+5*MINUTE,1440,T+5*MINUTE)
        self.assertEqual((later["counts"]["missing"],later["counts"]["down_less"]),(0,30))

    def test_bad_period_or_future_rejected(self):
        for args in ((T,30,T),(T,60,T-1),(T-1,15,T)):
            with self.assertRaises(ValueError):
                quadrants(self.db,*args)
