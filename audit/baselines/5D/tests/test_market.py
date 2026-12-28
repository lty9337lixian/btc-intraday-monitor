import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from monitor.market import (DAY, KINDS, LOOKBACK, fill_basis, fill_oi, fill_settled,
                            paired, parsed, recent, signed_rate, store, visible)
from monitor.feed import STEP, SYMBOL, Public
from monitor.storage import DB
from monitor.trends import trends, render, totals
from tests.test_monitor import T, candle


def oi(t):
    return dict(symbol=SYMBOL, timestamp=t, sumOpenInterest="5.101", sumOpenInterestValue="512")


def payment(t):
    return dict(symbol=SYMBOL, fundingTime=t, fundingRate="-0.000013", markPrice="101")


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.db = DB(self.directory)
        self.addCleanup(self.db.close)
        self.enterContext(patch("monitor.market.now_ms", return_value=T+1))

    def test_signed_and_invalid(self):
        self.assertEqual(signed_rate("-0.000031"), "-0.000031")
        self.assertEqual(signed_rate("0"), "0")
        for bad in ("NaN", "Infinity", "-Infinity", "-1.1"):
            with self.assertRaises(ValueError):
                signed_rate(bad)

    def test_funding_millisecond_and_unknown_mark(self):
        row = payment(T+1)
        del row["markPrice"]
        rows = parsed([row, row], "funding_settled", T, T+2)
        self.assertEqual(rows, [(T+1, "-0.000013", {"mark": None, "type": None})])

    def test_range_and_conflicts(self):
        for data in [[dict(oi(T), symbol="ETHUSDT")], [oi(T+1)], [oi(T-STEP)],
                     [oi(T), dict(oi(T), sumOpenInterest="1")],
                     [dict(oi(T), sumOpenInterest="-1")]]:
            with self.assertRaises(ValueError):
                parsed(data, "oi_5m", T, T+STEP)

    def test_revision_asof_and_idempotence(self):
        def put(val, when):
            return store(self.db, "oi_5m", [(T, val, {})], "rest_history",
                         when-1, lambda: when)
        self.assertEqual([put("10", T+100), put("10", T+200), put("11", T+300)], [1, 0, 1])
        view = lambda t: visible(self.db, "oi_5m", T, T, t)
        self.assertFalse(view(T+99))
        self.assertEqual(view(T+100)[T][0], "10")
        self.assertEqual(view(T+299)[T][0], "10")
        self.assertEqual(view(T+300)[T][0], "11")
        self.assertEqual(totals(self.db, T, T+1, T+300)["oi_5m"]["count"], 1)

    def test_partial_page_rollback_and_future(self):
        with self.assertRaises(ValueError):
            store(self.db, "oi_5m", [(T, "10", {}), (T+STEP, "1", {})], "rest_history", T)
        self.assertEqual(self.db.conn.execute("select count(*) from market").fetchone()[0], 0)

    def test_close_alignment_and_basis_direction(self):
        self.assertFalse(paired({T: candle()}, {T+STEP: candle(T+STEP)}))
        with self.assertRaises(ValueError):
            paired({T: candle()}, {T: candle(T+STEP)})
        self.assertEqual(paired({T: candle()}, {T: candle(price=98)})[0],
                         (T, "-2", {"spot": "100", "perp": "98", "bp": "-200"}))

    def put_live(self, event, receipt, r):
        with patch("monitor.storage.now_ms", return_value=receipt):
            self.db.put_status("clock", {"state": "ok"})
            self.db.put_status("oi", {"event": event, "state": "ok", "value": "21"})
            self.db.put_status("mark", {"event": event, "state": "ok", "price": "95",
                               "rate": r, "settlement": T+DAY})
            recent(self.db, receipt)

    def test_live_start_is_not_backfilled(self):
        self.put_live(T, T+1000, "0")
        self.put_live(T+3000, T+3500, ".0001")
        self.put_live(T+120000, T+120100, "-0.0001")
        self.put_live(T+180000, T+180200, None)
        self.put_live(T+240000, T+340001, "-0.0001")
        rows = trends(self.db, 1, T+350000)
        self.assertEqual(rows["funding_live"], [[T, 0.0], [T+120000, -.0001]])
        self.assertEqual(len(rows["oi_live"]), 4)
        self.assertFalse(rows["funding_settled"])
        self.assertFalse(rows["oi_5m"])

    def test_no_clock_no_data(self):
        self.db.put_status("clock", {"state": "skew"})
        self.assertFalse(recent(self.db, T))

    async def test_full_oi_pagination_and_hole_repair(self):
        class API:
            calls = 0
            async def get(api, m, resource, **kw):
                api.calls += 1
                self.assertEqual((m, resource, kw["period"]), ("perp", "openInterestHist", "5m"))
                lo, hi = kw["startTime"], kw["endTime"]
                self.assertLessEqual(hi-lo, 499*STEP)
                return [oi(t) for t in range(lo, hi+1, STEP) if api.calls != 2 or t != hi]
        api = API()
        with patch("monitor.market.asyncio.sleep"):
            await fill_oi(self.db, api, T, True)
            self.assertEqual(api.calls, 18)
            self.assertEqual(len(trends(self.db, 720, T+10)["oi_5m"]), 8639)
            await fill_oi(self.db, api, T, True)
            self.assertEqual(api.calls, 20)
            self.assertEqual(len(trends(self.db, 720, T+10)["oi_5m"]), LOOKBACK//STEP)

    async def test_basis_repair_does_not_modify_live_bars(self):
        class API:
            async def pages(api, m, lo, hi):
                p = 100 if m == "spot" else 101
                yield [candle(t, price=p) for t in range(lo+STEP, hi+1, STEP)]
        with patch("monitor.market.asyncio.sleep"):
            await fill_basis(self.db, API(), T, False)
        price = trends(self.db, 1, T+1)["basis_5m"]
        self.assertEqual(len(price), 12)
        self.assertEqual(price[-1], [T, 1, 100, 101, 100])
        self.assertEqual(self.db.conn.execute("select count(*) from bars").fetchone()[0], 0)
        self.assertEqual(self.db.conn.execute("select count(*) from decisions").fetchone()[0], 0)

    async def test_settlement_stays_outside_short_chart(self):
        class API:
            async def get(api, m, resource, **kw):
                self.assertEqual((m, resource), ("perp", "fundingRate"))
                return [payment(T-DAY+1)]
        await fill_settled(self.db, API(), T, True)
        chart = trends(self.db, 1, T+5)
        self.assertFalse(chart["funding_settled"])
        self.assertEqual(chart["last_settlement"], [T-DAY+1, -.000013])

    def test_missing_seconds_in_denominator(self):
        with self.db.conn:
            self.db.conn.execute("insert into runs(started) values (?)", (T,))
        self.db.second(T, {"i10": 0})
        self.db.second(T+1000, {})
        q = trends(self.db, 24, T+5000)["depth"]
        self.assertEqual((q["seconds"], q["good"], q["invalid"], q["missing"]), (5, 1, 1, 3))

    def test_valid_windows_readonly_and_gzip(self):
        with self.assertRaises(ValueError):
            render(self.directory, 5000, False)
        obj = json.loads(gzip.decompress(render(self.directory, 24, True)))
        self.assertTrue(all(obj[k] == [] for k in KINDS))
        self.assertEqual(obj["expected"], 288)

    async def test_no_private_or_spot_history_requests(self):
        for market, resource in (("perp", "order"), ("spot", "fundingRate"),
                                 ("spot", "openInterestHist"), ("perp", "userTrades")):
            with self.assertRaises(ValueError):
                await Public().get(market, resource)
