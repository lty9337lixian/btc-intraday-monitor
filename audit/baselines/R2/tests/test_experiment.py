"""Copied into the isolated model's tests, never imported by the recorder."""
from tempfile import TemporaryDirectory
import ast
import inspect
from textwrap import dedent
import json
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import patch
import sqlite3
from contextlib import closing
from monitor.capture import Capture
from monitor.storage import DB
from monitor.experiment_commit import attempt, recover_batch
from monitor import tape,quality
from monitor.rules import Gate, GRACE, VERSION
from monitor.feed import STEP
from monitor.decision import resume
from tests.test_monitor import T


class Stop(Exception):
    pass


class DecisionTiming(IsolatedAsyncioTestCase):
    async def run_one(self,offset,valid=True):
        db=self.enterContext(closing(DB(Path(self.enterContext(TemporaryDirectory())))))
        o=SimpleNamespace(next_t=T,gate=Gate(),db=db,clock_healthy=lambda when:when==T+GRACE or valid)
        async def stop(*args):raise Stop
        with patch("monitor.capture.now_ms",return_value=T+GRACE), \
             patch("monitor.experiment_commit.now_ms",return_value=T+GRACE+offset), \
             patch("monitor.capture.compute_live",return_value=(1,-1,.5,dict(cutoff=T+GRACE))), \
             patch("monitor.capture.mature"),patch("monitor.capture.asyncio.sleep",stop):
            with self.assertRaises(Stop):await Capture.decide(o)
        records=[(*x[:5],json.loads(x[5])) for x in db.conn.execute("SELECT * FROM decisions")]
        self.assertEqual(db.conn.execute("SELECT count(*) FROM outbox").fetchone()[0],
                         int(bool(records) and records[0][2]=="opp"))
        return records,o

    async def test_edge_and_overrun(self):
        records,_=await self.run_one(2000)
        self.assertEqual(records[0][2],"opp")
        records,_=await self.run_one(2001)
        self.assertEqual(records[0][2],"gap")
        self.assertEqual(records[0][5]["reason"],"deadline_missed")
        self.assertNotIn("market",records[0][5])

    async def test_clock_lost_or_backwards(self):
        for offset,valid in ((-1,True),(1,False)):
            records,o=await self.run_one(offset,valid)
            self.assertEqual(records,[])
            self.assertEqual((o.next_t,o.gate.until,o.gate.segment),(T,0,0))

    def test_busy_retry_rollback_and_late_gap(self):
        folder=Path(self.enterContext(TemporaryDirectory()))
        db=self.enterContext(closing(DB(folder)))
        other=self.enterContext(closing(sqlite3.connect(folder/"record.sqlite")))
        o=SimpleNamespace(next_t=T,gate=Gate(),db=db,clock_healthy=lambda when:True)
        cut=T+GRACE
        args=(o,T,cut,(1,-1,.5,dict(cutoff=cut)))
        other.execute("BEGIN IMMEDIATE")
        with patch("monitor.experiment_commit.now_ms",return_value=cut+1900):
            self.assertIsNone(attempt(*args))
        other.rollback()
        with patch("monitor.experiment_commit.now_ms",side_effect=[cut+1900,cut+2001]):
            self.assertIsNone(attempt(*args))
        self.assertEqual(o.gate,Gate())
        self.assertEqual(o.next_t,T)
        self.assertFalse(db.conn.execute("SELECT * FROM decisions").fetchall())
        self.assertEqual(db.conn.execute("PRAGMA busy_timeout").fetchone()[0],5000)
        with patch("monitor.experiment_commit.now_ms",return_value=cut+2030):
            self.assertEqual(attempt(*args),cut+2030)
        self.assertEqual(db.conn.execute("SELECT result FROM decisions").fetchall(),[("gap",)])
        self.assertFalse(db.conn.execute("SELECT * FROM outbox").fetchall())

    async def test_cold_start_cannot_score_with_wrong_clock(self):
        calls=ast.walk(ast.parse(dedent(inspect.getsource(Capture.run))))
        self.assertFalse(any(isinstance(n,ast.Name) and n.id in ("mature","resume") for n in calls))
        folder=Path(self.enterContext(TemporaryDirectory()))
        db=self.enterContext(closing(DB(folder)))
        async def stop(*args):raise Stop
        with patch("monitor.capture.resume",side_effect=AssertionError("early resume")), \
             patch("monitor.capture.mature",side_effect=AssertionError("early scoring")), \
             patch("monitor.capture.now_ms",return_value=T+86400000),patch("monitor.capture.asyncio.sleep",stop):
            owner=Capture(db,None,T+86400000,60)
            self.assertIsNone(owner.gate)
            with self.assertRaises(Stop):await owner.decide()
            self.assertFalse(db.conn.execute("SELECT * FROM labels").fetchall())
            self.assertFalse(db.conn.execute("SELECT * FROM decisions").fetchall())

    async def test_thirty_days_yields_before_rechecking_clock(self):
        folder=Path(self.enterContext(TemporaryDirectory()))
        db=self.enterContext(closing(DB(folder)))
        db.record(VERSION,T,"quiet",0,0,{},False)
        stamp=T+30*86400000
        owner=SimpleNamespace(db=db,gate=None,next_t=None,clock_healthy=lambda when:True)
        async def stop(delay):
            self.assertEqual(delay,0)
            raise Stop
        with patch("monitor.capture.now_ms",return_value=stamp),patch("monitor.capture.asyncio.sleep",stop), \
             patch("monitor.experiment_commit.now_ms",return_value=stamp):
            with self.assertRaises(Stop):await Capture.decide(owner)
        self.assertEqual(db.conn.execute("SELECT count(*) FROM decisions").fetchone()[0],17)
        self.assertIsNone(owner.gate)
        db.close()
        db=self.enterContext(closing(DB(folder)))
        batches=0
        while True:
            batches+=1
            t,g=resume(db,stamp,limit=16)
            if g is not None:break
            self.assertLess(batches,541)
        self.assertEqual((t,g.segment,batches),(stamp,8639,539))
        rows=db.conn.execute("SELECT t,result,segment FROM decisions ORDER BY t").fetchall()
        self.assertEqual(rows[1:],[(T+i*STEP,"gap",i) for i in range(1,8640)])
        self.assertFalse(db.conn.execute("SELECT * FROM outbox").fetchall())

    def test_resume_contention_and_clock_failure_commit_nothing(self):
        folder=Path(self.enterContext(TemporaryDirectory()))
        db=self.enterContext(closing(DB(folder)))
        db.record(VERSION,T,"quiet",0,0,{},False)
        other=self.enterContext(closing(sqlite3.connect(folder/"record.sqlite")))
        stamp=T+30*86400000
        owner=SimpleNamespace(db=db,gate=None,next_t=None,clock_healthy=lambda when:when==stamp)
        other.execute("BEGIN IMMEDIATE")
        self.assertIsNone(recover_batch(owner,stamp))
        self.assertEqual(db.conn.execute("PRAGMA busy_timeout").fetchone()[0],5000)
        other.rollback()
        with patch("monitor.experiment_commit.now_ms",side_effect=[stamp,stamp+1]):
            self.assertIsNone(recover_batch(owner,stamp))
        self.assertIsNone(owner.next_t)
        self.assertEqual(db.conn.execute("SELECT count(*) FROM decisions").fetchone()[0],1)
        with patch("monitor.experiment_commit.now_ms",return_value=stamp):
            self.assertEqual(recover_batch(owner,stamp),stamp)
        self.assertEqual(db.conn.execute("SELECT count(*) FROM decisions").fetchone()[0],17)


class IndexPlan(TestCase):
    def test_executed_page_sql(self):
        with closing(sqlite3.connect(":memory:")) as c:
            c.executescript(tape.SCHEMA)
            log=[]
            c.set_trace_callback(log.append)
            with self.assertRaises(ValueError):list(quality._pages(c,"perp",1,3,T))
            plan=[x[3] for x in c.execute("EXPLAIN QUERY PLAN "+log[0])]
            self.assertTrue(any("INTEGER PRIMARY KEY" in x for x in plan))
            self.assertFalse(any("TEMP B-TREE" in x for x in plan))
