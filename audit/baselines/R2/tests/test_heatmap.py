"""Independent fixtures for the read-only heatmap; no market or real database access."""
import gzip
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer
from monitor.dashboard import make_app
from monitor.depth import Book, Archive, Gap, refreshed
from monitor.heatmap import Heatmap, read_segment, recover, window, project, SLOT, HOUR
from monitor.storage import DB
from tests.test_monitor import diff, T


def seed():
    return Book(dict(lastUpdateId=12, bids=[["88.1","8"],["95","2"],["99.99","1"],
                ["100","2"],["101","2"]],asks=[["101.1","1"],["105","0.5"],
                ["119.99","12"]]), "a1234")


def second(book, t):
    return dict(book.summary(t+100), sampled=t+100)


def sample():
    b=seed()
    b.apply(diff(ts=T), T)
    return b, second(b,T)


class ProjectionTests(unittest.TestCase):
    def test_whole_bands_and_both_sides_at_mid(self):
        f=project(*sample())
        self.assertEqual((f['lo'],f['mid']),(90,101.05))
        self.assertEqual(f["b"],[0,28999,40200,0,0])
        self.assertEqual(f["a"],[0,0,10110,5250,0])
        self.assertFalse(f["archived"])

    def test_snapshot_bounds_do_not_expand_with_isolated_updates(self):
        b,s=sample()
        b.apply(diff(15,15,14,T+1000,b=[["35","500"],["101","0"],["100.96","1"]],a=[["150","50"]]), T+1000)
        f=project(b,second(b,T+1000))
        self.assertEqual((f["lo"],sum(f["b"]),sum(f["a"])),(90,59095,15360))
        self.assertEqual(len(f["b"]),5)

    def test_invalid_or_late_sample_rejected(self):
        b,s=sample()
        for change in (dict(sampled=T+2001), dict(sampled=T-1), dict(i10=None),
                       dict(generation="other"),dict(u=16),dict(received=T+1),dict(mid="101")):
            with self.assertRaises(Gap):
                project(b,dict(s,**change))

    def test_observer_bounded_and_does_not_mutate_book(self):
        b,s=sample()
        before=b.snapshot()
        hm=Heatmap(Path("/example"))
        hm.observe(b,dict(s,sampled=T+1100))
        hm.observe(None,{"sampled":T,"reason":"sync"})
        self.assertFalse(hm.recent)
        for _ in range(750):
            hm.observe(b,s)
        self.assertLessEqual(len(hm.recent),HOUR//SLOT+2)
        self.assertEqual(before,b.snapshot())
        hm.observe(b,dict(s,u=-1))
        self.assertEqual(hm.errors,1)


class ReplayTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.db=DB(self.root)
        self.addCleanup(self.db.close)

    def fill(self,omit=None,invalid=None,change=None):
        self.frames={}
        for i in range(21):
            t=T-20000+1000*i
            b=seed()
            b.apply(diff(ts=t),t)
            s=second(b,t)
            if t==change:s["generation"]="other"
            if t==invalid:s.pop('i10')
            if t!=omit:self.db.second(t,s)
            if t%SLOT==0 and t not in (invalid,change):self.frames[t]=project(b,s)
        return self.frames

    def read(self, minutes=5,now=T+1500,**kw):
        return json.loads(window(self.root,now,minutes,self.frames,**kw))

    def segment(self, seal=True):
        b=seed()
        arc=Archive(self.db)
        self.addCleanup(arc.close)
        arc.ingest(b,diff(ts=T),T)
        s=second(b,T)
        self.db.second(T,s)
        self.frame=project(b,s)
        arc.ingest(b,diff(15,15,14,T+200),T+200)
        if seal:arc.close()
        return arc

    def test_replay_matches_snapshot_requires_published_second(self):
        self.segment()
        frames,bad=recover(self.root,T+1000)
        self.assertEqual(bad,0)
        self.assertEqual(frames,{T:dict(self.frame,archived=True)})
        self.assertEqual(recover(self.root,T+50),({},0))
        with self.db.conn:
            self.db.conn.execute("update seconds set body=json_set(body,'$.bid10',0)")
        self.assertEqual(recover(self.root,T+1000),({},1))

    def test_legacy_read_only_preview_never_migrates_the_trial(self):
        from monitor.flows import analysis
        from monitor.trends import render
        with self.db.conn:
            self.db.conn.execute("drop table market")  # temporary test database only
        d=analysis(self.root,15,lambda:T)
        self.assertEqual(d["quadrant"]["current"]["kind"],"missing")
        self.assertEqual(json.loads(render(self.root,1,False,True))["counts"]["oi_5m"],0)
        self.assertIsNone(self.db.conn.execute("select 1 from sqlite_master where name='market'").fetchone())

    def test_unsealed_file_never_read(self):
        self.segment(False)
        self.assertEqual(recover(self.root,T+1000),({},0))

    def test_checksum_corruption_rejects_whole_segment(self):
        arc=self.segment()
        payload=arc.path.read_bytes()
        arc.path.write_bytes(payload[:-1]+bytes([payload[-1]^1]))
        self.assertEqual(recover(self.root,T+1000),({},1))

    def test_late_bad_sequence_disallows_earlier_frames_too(self):
        arc=self.segment()
        rows=gzip.decompress(arc.path.read_bytes()).splitlines()
        last=json.loads(rows[-1])
        last[0]=99
        payload=gzip.compress(b"\n".join(rows[:-1]+[json.dumps(last).encode()])+b"\n")
        arc.path.write_bytes(payload)
        with self.db.conn:
            self.db.conn.execute("update files set length=?,sha256=?",(len(payload),hashlib.sha256(payload).hexdigest()))
        self.assertEqual(recover(self.root,T+1000),({},1))

    def test_bad_header_or_event_isolated_from_good_segment(self):
        self.segment()
        source=next((self.root/"depth").glob("*.gz"))
        header=gzip.decompress(source.read_bytes()).splitlines()[0]
        for n,raw in enumerate((b"null\n",header+b"\n[1,"+str(T+2).encode()+b",null]\n"),1):
            name=f"{T+n}-a1234.ndjson.gz"
            body=gzip.compress(raw)
            (self.root/"depth"/name).write_bytes(body)
            with self.db.conn:
                self.db.conn.execute("insert into files values(?,?,?)",(name,len(body),hashlib.sha256(body).hexdigest()))
        frames,errors=recover(self.root,T+1000)
        self.assertEqual(errors,2)
        self.assertEqual(frames[T],dict(self.frame,archived=True))

    def test_path_outside_depth_disallowed(self):
        with self.assertRaises(Gap):
            read_segment(self.root,("../"+str(T)+"-a1234.ndjson.gz",1,"x"),{})

    def test_windows_use_only_endpoint_not_mean_or_future(self):
        self.fill()
        self.assertEqual(self.read()['columns'][-1]['at'],T+100)
        self.assertIsNone(self.read(now=T+50)['columns'][-1])
        for minutes,n,step in ((5,60,5000),(15,180,5000),(60,180,20000)):
            d=self.read(minutes)
            self.assertEqual((d["step"],len(d["columns"])),(step,n))
            self.assertFalse(d["live"])
            self.assertEqual(d["columns"][-1],self.frames[T])

    def test_missing_second_invalidates_only_affected_slot(self):
        self.fill(omit=T-3000)
        self.assertIsNone(self.read()['columns'][-1])
        self.assertIsNotNone(self.read()['columns'][-2])
        self.assertIsNone(self.read(60)['columns'][-1])

    def test_generation_boundary_breaks_even_when_all_seconds_valid(self):
        self.fill(change=T-2000)
        self.assertIsNone(self.read()['columns'][-1])

    def test_invalid_second_earlier_in_long_slot(self):
        self.fill(invalid=T-17000)
        self.assertIsNone(self.read(60)['columns'][-1])
        self.assertIsNotNone(self.read()['columns'][-1])

    def test_wrong_generation_or_timestamp_cannot_reuse_cached_frame(self):
        self.fill()
        for key,val in (("gen","other"), ("u",15), ("at",T+101)):
            before=self.frames[T]
            self.frames[T]=dict(before,**{key:val})
            self.assertIsNone(self.read()["columns"][-1])
            self.frames[T]=before

    def test_active_uses_completed_seconds_idle_is_historical(self):
        self.fill()
        with self.db.conn:
            for k in ("run","clock","book"):
                self.db.conn.execute("insert into status values(?,?,?)",(k,T-1000,json.dumps(
                    dict(state="active" if k=="run" else "ok", continuous=True,generation="a1234"))))
        self.assertEqual(self.read(now=T+900)["end"],T-5000)
        self.assertTrue(self.read()["live"])
        d=self.read(now=T+7100)
        self.assertFalse(d["live"])
        self.assertIsNone(d["columns"][-1])
        self.assertFalse(self.read(now=T+15000)["live"])

    def test_sync_loss_and_ended_budget_keep_history_but_disable_tracking(self):
        self.fill()
        def state(k, **fields):
            with self.db.conn:
                self.db.conn.execute("insert or replace into status values(?,?,?)",(k,T,json.dumps(fields)))
        state("run",state="active",end=T+1200)
        state("clock",state="ok")
        state("book",state="ok",generation="a1234")
        self.assertTrue(self.read(now=T+1100)["live"])
        self.assertFalse(self.read(now=T+1200)["live"])
        state("run",state="active",continuous=True)
        state("book",state="retry",generation="a1234")
        self.assertFalse(self.read()["live"])
        state("book",state="ok",generation="other")
        self.assertFalse(self.read()["live"])
        state("book",state="ok",generation="a1234")
        self.assertFalse(self.read(now=T+2000)["live"])
        self.db.second(T+1000,dict(reason="sync",sampled=T+1100))
        d=self.read(60,now=T+1800)
        self.assertIsNotNone(d["columns"][-1])
        self.assertFalse(d["live"])

    def test_new_segment_checkpoint_sample_before_first_diff(self):
        b=seed()
        arc=Archive(self.db)
        self.addCleanup(arc.close)
        first=diff(ts=T)
        arc.ingest(b,first,T)
        raw=seed().snapshot()
        raw["bids"].append(["80","1"])
        raw["asks"].append(["125","1"])
        fresh=refreshed(b,raw,[(T,first)])
        self.assertIsNot(fresh,b)
        arc.close()
        s=second(fresh,T)
        expected=project(fresh,s,True)
        self.db.second(T,s)
        # The first event of a new segment can arrive in the next second.
        self.db.second(T+1000,second(fresh,T+1000))
        arc.ingest(fresh,diff(15,15,14,T+1200),T+1200)
        arc.close()
        frames,bad=recover(self.root,T+1300)
        self.assertEqual(bad,0)
        self.assertEqual(frames[T],expected)
        self.assertEqual(frames[T]["lo"],80)

    def test_incremental_reads_and_stale_cursor(self):
        self.fill()
        self.assertEqual(self.read(after=T)["columns"],[])
        self.assertEqual(self.read(after=T-5000)["columns"],[self.frames[T]])
        for t in (T-300000,T+5000,T-1):
            d=self.read(after=t)
            self.assertEqual(len(d["columns"]),60)
            self.assertIsNone(d["after"])


class EndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_range_checks_restart_and_warmup_invalidate_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            db=DB(root)
            hm=Heatmap(root)
            server=TestServer(make_app(root,8769,hm))
            headers={"Host":"127.0.0.1:8769","Accept-Encoding":"gzip"}
            try:
                async with TestClient(server,headers=headers) as client:
                    q="/api/heatmap?"
                    for args in ("minutes=0","minutes=1440","after=-1","after=99999999999999999"):
                        self.assertEqual((await client.get(q+args)).status,400)
                    self.assertEqual((await client.get(q,headers={"Host":"invalid"})).status,403)
                    initial=hm.epoch
                    resp=await client.get(q)
                    self.assertEqual(resp.headers["Content-Encoding"],"gzip")
                    self.assertEqual(len((await resp.json())["columns"]),180)
                    await hm.task
                    self.assertNotEqual(hm.epoch,initial)
                    current=await (await client.get(q)).json()
                    self.assertEqual(current["phase"],"ready")
                    query=q+"after="+str(current["end"])+"&epoch="
                    other=await (await client.get(query+initial)).json()
                    self.assertIsNone(other["after"])
                    d=await (await client.get(query+hm.epoch)).json()
                    self.assertEqual(d["after"],current["end"])
            finally:
                db.close()

    async def test_replay_failure_does_not_disable_live_frames(self):
        hm=Heatmap(Path("missing"))
        with patch("monitor.heatmap.recover", side_effect=ValueError):
            await hm.warm()
        self.assertEqual(hm.phase,"failed")
        hm.observe(*sample())
        self.assertEqual(len(hm.recent),1)
