import tempfile
import unittest
from pathlib import Path
from aiohttp.test_utils import TestClient, TestServer

from monitor.dashboard import make_app
from monitor.feed import STEP
from monitor.market import MINUTE
from monitor.flows import cvd, minute, analysis, tick_summary
from monitor.storage import DB
from monitor.tape import Tape
from tests.test_tape import tick, T
from tests.test_monitor import candle


class FlowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.db = DB(self.path)
        self.addCleanup(self.db.close)
        self.tape = Tape(self.path,clock=lambda:T+3000)
        self.addCleanup(self.tape.close)

    def put(self, rows, m="spot"):
        self.tape.append(m,rows,T+2000,"poll")

    def test_active_side_window_edges_and_exact_price_times_size(self):
        self.put([tick(1,T-MINUTE-1),tick(2,T-MINUTE,False),tick(3,T-1,True,qty="0.003"),
                  tick(4,T,True)])
        v = minute(self.tape,"spot",T,T+3000)
        self.assertEqual(v["count"],2)
        self.assertEqual(v["buy"],"437.202")
        self.assertEqual(v["sell"],"145.734")
        self.assertEqual(v["delta"],"291.468")
        self.assertEqual(v["btc"],"0.006")
        self.assertEqual(minute(self.tape,"spot",T,T+2999),{"reason":"waiting"})

    def test_no_left_boundary_no_statistic(self):
        self.put([tick(1,T-1),tick(2,T)])
        self.assertEqual(minute(self.tape,"spot",T,T+5000),{"reason":"partial"})

    def test_any_id_hole_including_right_and_left_invalidates(self):
        for m,keys in [("spot",[1,2,4]),("perp",[1,4,5])]:
            self.put([tick(i,x) for i,x in zip(keys,(T-MINUTE-1,T-1,T))],m)
            self.assertEqual(minute(self.tape,m,T,T+5000),{"reason":"gap"})

    def test_split_blocks_no_jump_across_missing_edge(self):
        self.put([tick(1,T-MINUTE-1)])
        self.put([tick(2,T-30000)])
        self.assertEqual(minute(self.tape,"spot",T,T+3000),{"reason":"waiting"})
        self.put([tick(3,T+1)])
        self.assertEqual(minute(self.tape,"spot",T,T+3000)["count"],1)

    def test_zero_needs_evidence_and_market_isolation(self):
        self.put([tick(1,T-MINUTE-1),tick(2,T)])
        self.assertEqual(minute(self.tape,"spot",T,T+3000)["count"],0)
        self.assertEqual(minute(self.tape,"perp",T,T+3000),{"reason":"waiting"})

    def test_holes_and_status_visible_only_at_publication(self):
        self.put([tick(1,T-MINUTE-1),tick(3,T)])
        for stamp in (T+2000,T+2999):
            self.assertEqual(tick_summary(self.path,stamp,{})["spot"]["holes"],0)
        self.assertEqual(tick_summary(self.path,T+3000,{})["spot"]["holes"],1)
        self.tape.conn.execute("UPDATE blocks SET ready=null")
        self.tape.conn.commit()
        status={"ticks_spot":{"state":"ok", "at":T+2000, "event":T}}
        data=tick_summary(self.path,T+4000,status)["spot"]
        self.assertEqual(data["holes"],0)
        self.assertEqual(data["state"],"stale")

    def test_bad_checksum_marks_only_one_market(self):
        self.put([tick(1,T-MINUTE-1),tick(2,T)])
        self.tape.conn.execute("update blocks set digest='bad'")
        self.tape.conn.commit()
        data=tick_summary(self.path,T+3000,{})
        self.assertEqual(data["spot"]["flow"]["reason"],"invalid")
        self.assertEqual(data["perp"]["flow"]["reason"],"waiting")

    def test_cvd_does_not_splice_over_hole_or_backdate_fix(self):
        self.db.save_bars("spot",[candle(T-2*STEP,b=70),candle(T,b=30)],"ws",T,clock=lambda:T)
        first=cvd(self.db,"spot",T,15,T)
        self.assertEqual(first["points"],[0,40,None,None])
        self.assertEqual(first["missing"],[T-STEP])
        self.assertIsNone(first["value"])
        self.db.save_bars("spot",[candle(T-STEP,b=45)],"rest",T+1,clock=lambda:T+500)
        self.assertEqual(cvd(self.db,"spot",T,15,T+499),first)
        self.assertEqual(cvd(self.db,"spot",T,15,T+500)["points"],[0,40,30,-10])
        self.assertIsNone(cvd(self.db,"perp",T,15,T+500)["value"])

    def test_asof_and_closed_bars_only(self):
        self.db.save_bars("perp",[candle(T+k*STEP,q=100,b=50) for k in range(-12,2)],
                          "rest",T,clock=lambda:T)
        data=analysis(self.path,60,lambda:T+STEP-1)
        self.assertEqual(data["end"],T)
        self.assertEqual(data["cvd"]["perp"]["points"],[0]*13)
        self.assertEqual(data["cvd"]["perp"]["value"],"0")
        with self.assertRaises(ValueError):
            cvd(self.db,"spot",T,60,T-1)

    async def test_loopback_endpoint_rejects_bad_ranges(self):
        app=make_app(self.path,8769)
        async with TestClient(TestServer(app),headers={"Host":"localhost:8769"}) as client:
            self.assertEqual((await client.get("/api/flow?minutes=999")).status,400)
            self.assertEqual((await client.get("/api/flow",headers={"Host":"example.org"})).status,403)
            d=await (await client.get("/api/flow?minutes=240")).json()
            self.assertEqual(d["minutes"],240)
            self.assertIsNone(d["cvd"]["spot"]["value"])
            self.assertEqual(len(d["cvd"]["perp"]["points"]),49)
