"""Offline A/B of real Lane.run with a synthetic socket, clocks and local SQLite."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import subprocess
import sys
from monitor.phase5d.candidate import build,require
from monitor.phase5d.incident import load,reconcile

CHILD=r'''
from tests.test_raw_trades import LaneTests,push,T,event,Paused
import asyncio, json, unittest, sys, monitor
from unittest.mock import patch
from pathlib import Path
assert Path(monitor.__file__).resolve().parent==Path.cwd()/"monitor"
stage=int(sys.argv[1])
class Trial(LaneTests):
    def perp_evidence(self):
        from monitor.tape import Tape,FIELDS,replay_block,_has_exclusions
        tape=Tape(self.root,True)
        try:
            conn=tape.conn
            ids=[r[0] for b in conn.execute(f"SELECT {FIELDS} FROM blocks ORDER BY id") for r in replay_block(b)]
            holes=list(conn.execute("SELECT lo,hi FROM holes ORDER BY lo"))
            return ids,holes,list(conn.execute("SELECT id FROM perp_exclusions")) if _has_exclusions(conn) else []
        finally:
            tape.close()

    async def buffered(self,i,at,exclude=None):
        from monitor.clock_buffer import retained
        async def resume(_):
            self.db.put_status("clock",{"state":"ok"})
        return await retained(self.lane,[push(i)],at,exclude or {},asyncio.Queue(),sleep=resume)

    async def test_future(self):
        from monitor.publication import tape_proof
        await self.lane.process([push(1)],T+6,"ws")
        self.db.put_status("clock",{"state":"skew"})
        future=self.now+3600000
        self.assertIsNone(await self.buffered(3,future,{2:("ADL",T+2,future)}))
        self.assertIsNone(await self.buffered(4,future))
        self.assertEqual(self.db.status()["ticks_perp"]["state"],"future_ws_receipt")
        self.assertEqual(self.perp_evidence(),([1],[],[(2,)]))
        await self.buffered(3,T+8)
        self.assertEqual(tape_proof(self.root,self.now+60000),[2,self.now])
        self.assertEqual(self.perp_evidence()[0],[1,3])

    async def test_retry_count(self):
        await self.lane.process([push(1)],T+6,"ws")
        def suspend(*args):
            self.writer.screen=original
            raise Paused("clock")
        original=self.writer.screen
        self.writer.screen=suspend
        await self.buffered(3,T+8,{2:("ADL",T+2,T+7)})
        self.assertEqual(self.lane.excluded,1)
        self.assertEqual(self.perp_evidence()[2],[(2,)])

    async def test_interrupted_commit(self):
        await self.lane.process([push(1)],T+6,"ws")
        original=self.writer.tape.guard
        def suspend():
            self.writer.tape.guard=original
            raise Paused("clock")
        self.writer.tape.guard=suspend
        result=await self.buffered(3,T+8)
        self.assertEqual(self.perp_evidence()[:2],([1,3],[(2,2)]))
        self.assertEqual((result["added"],result["gap"]),(1,1))

    async def test_mixed(self):
        far=self.now+3600000
        frames=[(json.dumps(event(n)),t) for n,t in [(1,T+20),(2,far),(3,T+21),(4,T+22),(5,T+23)]]
        frames+= [(json.dumps(event(4,X="ADL")),far),(json.dumps(event(5,q="80")),far)]
        with patch("monitor.raw_trades.batch",side_effect=[frames,asyncio.CancelledError]):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(asyncio.Queue())
        self.assertEqual(self.perp_evidence(),([1,3],[(2,2)],[(4,)]))
        self.assertEqual(self.blocks()[-1][4],T+21)
        self.assertEqual(self.lane.rejected,3)

    async def test_conflict_retry(self):
        from monitor.clock_buffer import retained
        await self.buffered(1,T+6)
        original=self.writer.tape.guard
        def suspend():
            self.writer.tape.guard=original
            raise Paused("clock")
        self.writer.tape.guard=suspend
        result=await retained(self.lane,[dict(push(1),price="20000"),push(2)],T+7,{},asyncio.Queue())
        self.assertEqual((result["added"],self.lane.rejected),(1,1))
        self.assertEqual(self.perp_evidence()[0],[1,2])

    async def test_interruption(self):
        await self.lane.process([push(1)],T+6,"ws")
        paused=asyncio.Event()
        async def socket(api,market,queue,db):
            db.put_status("clock",{"state":"skew"})
            for i in range(2,2150):
                await queue.put((json.dumps(event(i)),T+i+5))
            paused.set()
            await asyncio.Event().wait()
        with patch("monitor.raw_trades.read_socket",socket),patch("monitor.raw_trades.FLUSH_SECONDS",.04):
            task=asyncio.create_task(self.lane.run())
            try:
                async with asyncio.timeout(8):
                    await paused.wait()
                    if stage==1:
                        with self.assertRaisesRegex(Paused,"clock"):
                            await task
                    else:
                        while self.db.status().get("ticks_perp",{}).get("state")!="clock":
                            if task.done():await task
                            await asyncio.sleep(.01)
                    self.assertEqual(self.perp_evidence(),([1],[],[]))
                    self.db.put_status("clock",{"state":"ok"})
                    if stage==1:
                        # A new connection first sees the right anchor. No tail repair is available.
                        await self.lane.process([push(2149)],T+2154,"ws")
                    else:
                        while self.db.status().get("ticks_perp",{}).get("state")!="ok" or len(self.perp_evidence()[0])<2149:
                            if task.done():await task
                            await asyncio.sleep(.02)
            finally:
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)
        ids,holes,ex=self.perp_evidence()
        blocks=self.blocks()
        if stage==1:
            self.assertEqual((ids,holes,ex),([1,2149],[(2,2148)],[]))
        else:
            self.assertEqual((ids,holes,ex),(list(range(1,2150)),[],[]))
            self.assertTrue(all(s=="ws" and r==T+b+5 and t==T+10000 and r<t for s,n,a,b,r,t in blocks))
            self.assertEqual(self.api.calls,[])
        print(json.dumps(dict(stage=stage,ids=len(ids),holes=holes,rejected_clock_writes=True,
                              simulated_rest_calls=len(self.api.calls),blocks=blocks,tests=cases)))
cases=["test_interruption"]
if stage==3:
    cases.extend(["test_future","test_retry_count","test_interrupted_commit","test_mixed","test_conflict_retry"])
suite=unittest.TestSuite(Trial(name) for name in cases)
if not unittest.TextTestRunner().run(suite).wasSuccessful(): sys.exit(1)
'''


def simulate(stage):
    with TemporaryDirectory() as root:
        path=Path(root).resolve()/"candidate"
        info=build(path,stage=stage)
        result=subprocess.run([sys.executable,"-B","-c",CHILD,str(stage)],cwd=path,
                              capture_output=True,text=True,timeout=20)
        require(result.returncode==0,result.stderr[-1600:])
        return dict(version=info["version"],**json.loads(result.stdout))


if __name__=="__main__":
    print(json.dumps(dict(incident=reconcile(load()),simulation="synthetic WS, empty REST, injected skew",
                          runs=[simulate(1),simulate(3)]),indent=2))
