"""Run inside a built 5E tree only. No real sockets, feeds or long waits."""
from pathlib import Path
import asyncio
import sqlite3
import tempfile
import time
import types
import unittest
from unittest.mock import patch

from monitor import clock_guard as cg, capture, feed, tape
from monitor.storage import DB


class Clock(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp=self.enterContext(tempfile.TemporaryDirectory())
        self.path=Path(tmp)
        self.tick=1_800_000_000_000
        self.mono=50000000000
        self.enterContext(patch.object(feed,"time",types.SimpleNamespace(monotonic_ns=lambda:self.mono)))
        self.enterContext(patch.object(cg,"time",types.SimpleNamespace(monotonic_ns=lambda:self.mono)))
        for module in (tape,cg,capture):
            self.enterContext(patch.object(module,"now_ms",lambda:self.tick))
        self.enterContext(patch("monitor.storage.now_ms",lambda:self.tick))
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        self.db=DB(self.path)
        self.addCleanup(self.db.close)
        self.api=types.SimpleNamespace(get=self.request)
        self.owner=capture.Capture(self.db,self.api,self.tick,None)
        self.db.put_status("run",{"start":self.tick})
        self.writer=tape.Writer(self.path)
        self.addCleanup(self.writer.close)
        self.writer.tape.clock=lambda:self.tick

    def step(self,ms,wall_extra=0):
        self.tick+=ms+wall_extra
        self.mono+=ms*1000000

    async def request(self,market,res):
        self.assertEqual((market,res),("perp","time"))
        delay,skew,error,jump=self.input
        server=self.tick+delay//2+skew
        self.step(delay,jump)
        if error:
            raise error
        return {"serverTime":server}

    async def sample(self,delay=100,skew=0,error=None,jump=0):
        self.input=delay,skew,error,jump
        return await cg.probe(self.owner)

    async def test_slow_or_failed_probe_retains_trade_writes_but_no_sliding_ttl(self):
        await self.sample()
        anchor=self.db.status()["clock"]
        self.step(60000)
        n=0
        for error in (None,None,RuntimeError("HTTP 503"),TimeoutError()):
            x=await self.sample(2100 if error is None else 150,error=error)
            self.assertTrue(x["held"])
            self.assertEqual(self.db.status()["clock"],anchor)
            self.assertEqual(self.owner.clock_ok_until,anchor["wall"]+150000)
            for market in ("perp","spot"):
                rows=[dict(id=j,time=self.tick,price="46600.1",qty="0.01",isBuyerMaker=False)
                      for j in range(n+1,n+1001)]
                result=self.writer.write(market,rows,self.tick,not n,"ws")
                self.assertEqual((result["gap"],result["added"]),(0,1000))
            n+=1000
            self.step(10000)
        self.assertEqual(self.writer.tape.conn.execute("SELECT sum(n) FROM blocks").fetchone()[0],8000)
        self.assertEqual(self.db.conn.execute("SELECT count(*) FROM clock_probes_v1").fetchone()[0],5)
        self.step(anchor["wall"]+150001-self.tick)
        with self.assertRaises(tape.Paused):self.writer.check()
        self.assertFalse((await self.sample(2100))["held"])
        with self.assertRaises(tape.Paused):self.writer.check()
        await self.sample()
        self.writer.check()

    async def test_jump_and_true_offset(self):
        for delay,skew,jump in [(100,4000,0),(2200,7000,0),(2100,0,900),(80,0,-900)]:
            await self.sample()
            x=await self.sample(delay,skew,jump=jump)
            self.assertFalse(x["held"])
            with self.assertRaises(tape.Paused):self.writer.check()

    async def test_unanchored_or_monotonic_drift(self):
        self.assertFalse((await self.sample(2300))["held"])
        with self.assertRaises(tape.Paused):self.writer.check()
        await self.sample()
        self.step(4000,700)
        self.assertFalse((await self.sample(2100))["held"])
        with self.assertRaises(tape.Paused):self.writer.check()

    async def test_cancellation_and_storage_failure_are_not_probe_failures(self):
        await self.sample()
        for failure in (OSError(28,"capacity"),asyncio.CancelledError(),RuntimeError("bad logic")):
            with self.assertRaises(type(failure)):
                await self.sample(error=failure)

    async def test_corrupt_reply_revokes_anchor_and_leaves_diagnosis(self):
        import json
        from aiohttp import ContentTypeError
        for failure in (ContentTypeError(None,()),json.JSONDecodeError("bad","",0),
                        UnicodeDecodeError("utf-8",b"?",0,1,"invalid")):
            await self.sample()
            self.writer.check()
            r=await self.sample(error=failure)
            self.assertEqual((r["state"],r["error"],r["held"]),("invalid",type(failure).__name__,False))
            self.assertEqual(self.db.conn.execute("SELECT state FROM clock_probes_v1 ORDER BY id DESC LIMIT 1").fetchone(),("invalid",))
            with self.assertRaises(tape.Paused):self.writer.check()

    async def test_real_transport_does_not_mask_bad_mime_as_later_outage(self):
        import aiohttp
        from unittest.mock import AsyncMock,MagicMock
        await self.sample()
        api=feed.Public()
        api.blocked_until={}
        api.session=MagicMock()
        def step(status):
            r=MagicMock(status=status)
            r.json=AsyncMock(side_effect=aiohttp.ContentTypeError(None,()))
            ctx=MagicMock()
            ctx.__aenter__=AsyncMock(return_value=r)
            return ctx
        api.session.get.side_effect=[step(200),step(503),step(503),step(503)]
        self.owner.api=api
        with patch.object(feed,"time",types.SimpleNamespace(monotonic=lambda:0,monotonic_ns=lambda:self.mono)), \
                patch.object(feed.asyncio,"sleep",new_callable=AsyncMock):
            r=await cg.probe(self.owner)
        self.assertEqual(api.session.get.call_count,1)
        self.assertEqual((r["state"],r["held"]),("invalid",False))
        with self.assertRaises(tape.Paused):self.writer.check()

    async def test_clock_boundary(self):
        await self.sample()
        self.step(150000)
        self.writer.check()
        self.assertTrue(self.owner.clock_healthy(self.tick))
        self.step(1)
        self.assertFalse(self.owner.clock_healthy(self.tick))
        with self.assertRaises(tape.Paused):self.writer.check()

    async def test_invalid(self):
        await self.sample()
        for value in (None,True,1.0,"123",-2,2**65):
            self.assertEqual(cg.judge(1,200,199,value)["state"],"invalid")
        self.assertEqual(cg.judge(0,2000,2000,2000)["state"],"good")
        self.assertEqual(cg.judge(0,2001,2001,1000)["state"],"slow")
