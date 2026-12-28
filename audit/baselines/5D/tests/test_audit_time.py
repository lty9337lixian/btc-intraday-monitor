"""Independent cutoffs and cross-panel revision checks for the four-stage audit."""
import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from monitor.capture import Capture
from monitor.decision import at_cutoff
from monitor.depth import Gap
from monitor.feed import STEP, Public, closed_horizon
from monitor.flows import analysis
from monitor.market import store, paired
from monitor.storage import DB
from monitor.trends import trends, render
from tests.test_monitor import T, candle


class TimeAndRevisionAudit(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.path=Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db=DB(self.path)
        self.addCleanup(self.db.close)

    def save(self,m,rows,when=T):
        self.db.save_bars(m,rows,"ws",when,clock=lambda:when)

    def test_late_candle_never_backdated_in_chart_or_decision(self):
        for m in ("spot","perp"):
            self.save(m,[candle(T-2*STEP),candle(T-STEP)])
            self.db.save_bars(m,[candle()], "ws",T+12000,clock=lambda:T+9500)
        c=self.db.conn
        self.assertEqual(c.execute("select min(ready) from bars where t=?",(T,)).fetchone()[0],T+12000)
        # Also reproduce the old format without rewriting the real ledger.
        with c:
            c.execute("update bars set ready=? where t=?",(T+9500,T))
        d=analysis(self.path,15,lambda:T+10000)
        self.assertIsNone(d["cvd"]["spot"]["value"])
        self.assertIsNone(at_cutoff(self.db,T)[0])
        self.assertIsNone(at_cutoff(self.db,T)[1])
        self.assertEqual(analysis(self.path,15,lambda:T+12000)["cvd"]["perp"]["value"],"60")

    def test_direction_follows_late_correction_on_both_panels(self):
        a=T-12*STEP
        for t,p,oi in [(a,101,100),(T,105,107)]:
            self.save("spot",[candle(t)])
            self.save("perp",[candle(t,price=p)])
            store(self.db,"oi_5m",[(t,oi,{})],"rest_history",T,lambda:T)
            row=paired({t:candle(t)},{t:candle(t,price=p)})
            store(self.db,"basis_5m",row,"history_pair",T,lambda:T)
        self.save("perp",[candle(a,price=110)],T+1)
        for now,price,kind in [(T,101,"up_more"),(T+1,110,"down_more")]:
            points=trends(self.db,4,now)["basis_5m"]
            q=analysis(self.path,60,lambda:now)["quadrant"]["current"]
            self.assertEqual(q["kind"],kind)
            self.assertEqual(points[0][1:],[price-100,(price-100)*100,price,100])
            self.assertEqual([p[3] for p in points],list(map(float,q["price"])))

    def test_bad_latest_field_only_disables_that_input(self):
        for m in ("spot","perp"):
            self.save(m,[candle(T-i*STEP) for i in range(4)])
        for i in (0,3):
            store(self.db,"oi_5m",[(T-i*STEP,100,{})],"rest_history",T,lambda:T)
        store(self.db,"oi_5m",[(T,"bad",{})],"rest_history",T+1,lambda:T+1)
        with self.db.conn:
            self.db.conn.execute("update bars set c='bad' where market='perp' and t=?",(T,))
        d=analysis(self.path,15,lambda:T+1)
        self.assertEqual(d["quadrant"]["current"]["missing"],["end_price","end_oi"])
        self.assertTrue(all(x["value"]=="60" for x in d["cvd"].values()))
        self.assertEqual(len(trends(self.db,1,T+1)["oi_5m"]),1)
        with self.db.conn:
            self.db.conn.execute("update bars set quote='NaN' where market='perp' and t=?",(T,))
        self.assertIsNone(analysis(self.path,15,lambda:T+1)["cvd"]["perp"]["value"])
        self.save("perp",[candle()],T+2)
        store(self.db,"oi_5m",[(T,"101",{})],"rest_history",T+2,lambda:T+2)
        self.assertEqual(analysis(self.path,15,lambda:T+2)["cvd"]["perp"]["value"],"60")
        self.assertEqual(len(trends(self.db,1,T+2)["oi_5m"]),2)

    async def test_clock_margin_before_request_and_on_return(self):
        now=T+50
        app=Capture(self.db,Public(),T-5000,60)
        def status(kind="ok"):
            self.db.put_status("clock",dict(state=kind,offset=-900,rtt=100))
        with patch("monitor.capture.now_ms",return_value=now),patch("monitor.storage.now_ms",return_value=now):
            status()
            app.check_closed(T-STEP)
            with self.assertRaises(Gap):
                app.check_closed(T)
            async def pages(m,start,end):
                self.assertEqual(end,T-STEP)
                status("skew")
                yield [candle(end)]
            app.api.pages=pages
            with self.assertRaises(Gap):
                await app.warmup("perp")
            self.assertEqual(self.db.conn.execute("select count(*) from bars").fetchone()[0],0)
            self.assertIsNone(closed_horizon(self.db.status(),now))
            status()
            self.assertIsNone(closed_horizon(self.db.status(),now+150001))

    def test_monotonic_anchor_limits_forward_step(self):
        s=dict(run=dict(start=T-9000),clock=dict(state="ok",at=T-500,wall=T-500,
                mono_ns=2000000000,start=T-9000,offset=0,rtt=20))
        with patch("monitor.feed.time.monotonic_ns",return_value=2005000000):
            self.assertEqual(closed_horizon(s,T-495),T-2995)
            self.assertIsNone(closed_horizon(s,T+3500))
            self.assertIsNone(closed_horizon(s,T-9000))
            del s["clock"]["mono_ns"]
            self.assertIsNone(closed_horizon(s,T-495))
