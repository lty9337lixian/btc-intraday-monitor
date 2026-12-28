import tempfile
import unittest
from pathlib import Path
from aiohttp.test_utils import TestClient, TestServer

from monitor.dashboard import make_app
from monitor.feed import STEP
from monitor.market import MINUTE
from monitor.rules import VERSION
from monitor.storage import DB
from monitor.trends import chart_view
from tests.test_monitor import T


class TrafficTests(unittest.IsolatedAsyncioTestCase):
    def test_long_view_retains_missing_intervals_and_exact_counts(self):
        rows = [[T-i*STEP, i] for i in reversed(range(25)) if i != 3]
        data = dict(hours=720, end=T, oi_live=[[T, 10]], oi_5m=rows,
                    basis_5m=[[t, v, v*.01, 100+v, 100] for t, v in rows],
                    funding_live=[[T-i*MINUTE+1, -.001] for i in reversed(range(121))],
                    funding_settled=[[T-3600000+1, 0]])
        result = chart_view(data)
        self.assertEqual(result["chart_step"], 3600000)
        self.assertEqual(result["counts"]["oi_5m"], 24)
        self.assertEqual(len(result["basis_5m"]), 3)
        self.assertEqual(result["breaks"]["basis_5m"], [T])
        self.assertEqual(result["breaks"]["oi_5m"], [T])
        self.assertFalse(result["breaks"]["funding_live"])
        self.assertEqual(result["funding_settled"], [[T-3600000+1, 0]])
        self.assertEqual(result["funding_live"][-1], [T+1, -.001])
        self.assertNotIn("oi_live", result)

    async def test_local_gzip_full_and_delta_responses(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = DB(root)
            self.addCleanup(db.close)
            server = TestServer(make_app(root, 8769))
            headers = {"Host": "127.0.0.1:8769", "Accept-Encoding": "gzip"}
            async with TestClient(server, headers=headers) as client:
                raw = await client.get("/api/state?view=chart")
                self.assertEqual(raw.headers["Content-Encoding"], "gzip")
                initial = await raw.json()
                self.assertEqual(initial["rows"], [])
                q = "/api/state?view=chart&known="+initial["ledger_id"]
                self.assertNotIn("rows", await (await client.get(q)).json())
                db.record(VERSION, T, "quiet", 0, 0, {}, False)
                changed = await (await client.get(q)).json()
                self.assertEqual(changed["rows"][0]["t"], T)
                self.assertNotEqual(changed["ledger_id"], initial["ledger_id"])
                self.assertIn("rows", await (await client.get("/api/state")).json())
                self.assertIn("oi_live", await (await client.get("/api/trends?hours=720")).json())
                chart = await (await client.get("/api/trends?hours=720&view=chart")).json()
                self.assertEqual(chart["chart_step"], 3600000)
                self.assertNotIn("oi_live", chart)
                self.assertEqual((await client.get("/api/trends?hours=800")).status, 400)
                self.assertEqual((await client.get("/api/state", headers={"Host":"example.com"})).status, 403)
