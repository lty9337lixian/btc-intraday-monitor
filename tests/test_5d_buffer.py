from unittest import TestCase,IsolatedAsyncioTestCase
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock
from copy import deepcopy
import asyncio
from monitor.phase5d.clock_buffer import retained
from monitor.phase5d.incident import reconcile,load,PATH
from unittest import skipUnless
from monitor.tape import Paused


class ClockTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.queue=asyncio.Queue(3)
        self.time=0
        self.lane=SimpleNamespace(process=AsyncMock(),worker=AsyncMock(),writer=Mock(),market="perp",
                                  db=Mock(),name="ticks_perp",live=Mock())
        self.rows=[{"id":1}]
        self.ex={2:("ADL",3,4)}

    async def delay(self,t):
        self.time+=t

    async def apply(self,delay=None):
        return await retained(self.lane,self.rows,12,self.ex,self.queue,timer=lambda:self.time,
                              sleep=delay or self.delay)

    async def test_same_batch_preserved(self):
        self.lane.process.side_effect=[Paused("clock"),{"added":1}]
        self.lane.worker.side_effect=[Paused("clock"),None]
        self.assertEqual((await self.apply())["clock_wait_ms"],400)
        self.assertEqual(self.lane.process.await_count,2)
        for args in self.lane.process.await_args_list:
            self.assertEqual(args.args,(self.rows,12,"ws",self.ex))

    async def test_reserve_and_bad_payload_not_retried(self):
        for error in (Paused("reserve"),Paused("full"),OverflowError(),ValueError()):
            self.lane.process.reset_mock()
            self.lane.process.side_effect=error
            with self.assertRaises(type(error)):await self.apply()
            self.assertEqual(self.lane.process.await_count,1)

    async def test_deadline_and_backpressure(self):
        self.lane.process.side_effect=Paused("clock")
        self.lane.worker.side_effect=Paused("clock")
        for i in range(3):self.queue.put_nowait(i)
        with self.assertRaisesRegex(Paused,"clock"):await self.apply()
        self.assertGreaterEqual(self.time,15)
        self.assertEqual(self.queue.qsize(),3)
        self.assertEqual(self.lane.process.await_count,1)
        self.assertTrue(any("expired" in c.args[1] for c in self.lane.db.issue.call_args_list))

    async def test_cancel_never_retry(self):
        self.lane.process.side_effect=Paused("clock")
        with self.assertRaises(asyncio.CancelledError):
            await self.apply(AsyncMock(side_effect=asyncio.CancelledError()))
        self.assertIn("cancelled",self.lane.db.issue.call_args.args[1])


@skipUnless(PATH.is_file(),'local forensic fixture required')
class IncidentTests(TestCase):
    def test_aggregate_proof_not_fills(self):
        data=reconcile(load())
        self.assertEqual(data["missing"],2147)
        self.assertEqual(data["recovered_individuals"],0)
        self.assertEqual(data["span_ms"],6661)

    def test_reject_bad_boundary_or_quantity(self):
        source=load()
        for f in [lambda x:x["aggregates"].pop(3),lambda x:x["proofs"].pop(),
                  lambda x:x["aggregates"][6].update(q="99"),
                  lambda x:x.update(aggregate_left=[5,"0.418"])]:
            sample=deepcopy(source)
            f(sample)
            with self.assertRaises(ValueError):reconcile(sample)
