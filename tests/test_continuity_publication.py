"""Test real boundaries without opening live inputs or personal records."""
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from . import test_phase5f_recover as backup
from .test_phase6c_facts import Fixture,END,ASOF
from monitor import storage, supply_source as src
from monitor.phase5f import recover, cold
from monitor.phase6c import publish
from monitor.phase6c import store


def put(c,t,delay,**changes):
    body=dict(cutoff=t+10000,written=t+delay,input_hash='1'*64,
              market={'perp':dict(q='100',buy='55',delta='10',ratio=.1,price='100',change=0)},
              book_60s=None,book_signed=None,book_valid_seconds=0,recent_ids=[[1,2,3]]*2,
              vwap={},p95=.4,p975=.6,history_n=8640,rv=0.01,med=0.02,stratum=None)
    body.update(changes)
    c.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
              (src.DECISION_VERSION,t,"quiet",0,0,storage.encode(body)))


class Decisions(Fixture):
    def test_declared_5a_only_and_no_lookahead(self):
        from monitor.phase6c.publish import extract
        with self.record() as c,c,self.review() as v:
            for i,delay in enumerate([9999,10000,12000,12001,12150]):
                put(c,END-i*src.S,delay)
            with self.assertRaises(ValueError):
                extract(v,c,"lab",END-5*src.S,END,ASOF)
            data=extract(v,c,"lab",END-5*src.S,END,ASOF,legacy=True)
            self.assertEqual(len(data['points']),2)
            self.assertEqual(len(data['timing']),3)
            self.assertEqual(data['timing'][str(END)]['type'],'early')
            self.assertEqual(data['timing'][str(END-3*src.S)]['type'],'late')
            other=extract(v,c,'lab',END-src.S,END,END+9998,legacy=True)
            self.assertFalse(other['timing'])
            with self.assertRaises(ValueError):src.decision(c,END,ASOF)

    def test_no_broad_exception(self):
        from monitor.phase6c.publish import extract
        with self.record() as c,c,self.review() as v:
            for kw in [dict(input_fence={}),dict(cutoff=END),dict(market={}),dict(input_hash="bad")]:
                c.execute("DELETE FROM decisions")
                put(c,END,12001,**kw)
                with self.assertRaises(ValueError):
                    extract(v,c,"lab",END-src.S,END,ASOF,legacy=True)

    def test_unverified_cannot_publish_formally(self):
        with self.assertRaisesRegex(ValueError,'回执'):
            publish(self.source,ASOF)


class Receipts(TestCase):
    setUp=backup.Recovery.setUp

    def prepare(self,two=False):
        return recover.materialize(self.store,self.dbkey,None if two else self.rawkey,persist=True,databases_only=two)

    def test_same_db_newer_compatible_raw_has_own_directory(self):
        a=self.prepare()
        _,raw=self.store.history('raw',self.rawkey)
        other=self.store.commit(dict(raw,prior=self.rawkey))
        b=recover.materialize(self.store,self.dbkey,other,persist=True)
        self.assertNotEqual(a['path'],b['path'])
        self.assertEqual(cold.hashfile(Path(a['path'])/'recovery.json'),a['report_sha256'])

    def test_auto_does_not_self_sign_modified_report(self):
        from monitor.phase5f import daily
        from monitor.phase5f.wire import encode
        import json
        a=self.prepare()
        p=Path(a['path'])/'recovery.json'
        rec=json.loads(p.read_bytes())
        p.write_bytes(encode(dict(rec,gap_free=True,scope='forged',verified_at=rec['verified_at']-1)))
        with patch.object(daily,'BASE',self.store.root),patch('monitor.phase6c.publish') as emit:
            with self.assertRaisesRegex(ValueError,'receipt'):
                daily.checked_daily(self.store,*self.store.history('db'),*self.store.history('raw'),
                                    daily.publish_and_list)
            emit.assert_not_called()

    def test_named_and_tampered(self):
        from monitor.phase5f.release import verify_restored
        info=self.prepare()
        f=Path(info['path'])
        args=[self.store,'db',self.dbkey,self.rawkey,info['report_sha256']]
        detail=verify_restored(*args)
        self.assertEqual(detail['scope'],'full')
        self.assertEqual(detail['source_at'],info['source_at'])
        for i in (2,3,4):
            bad=args[:]
            bad[i]='0'*64
            with self.assertRaises((ValueError,FileNotFoundError)):verify_restored(*bad)
        (f/'depth'/self.rows[0][0]).write_bytes(b'changed')
        with self.assertRaises(ValueError):verify_restored(*args)

    def test_partial_no_upgrade_or_salvage(self):
        from monitor.phase5f.release import verify_restored
        info=self.prepare(True)
        detail=verify_restored(self.store,'db',self.dbkey,None,info['report_sha256'])
        self.assertEqual(detail['scope'],'two')
        self.assertIsNone(detail['times'].get('trades.sqlite'))
        self.assertIsNone(detail['raw_at'])
        saved=recover.materialize(self.store,self.dbkey,self.rawkey,persist=True,rescue=True)
        with self.assertRaises((ValueError,FileNotFoundError)):
            verify_restored(self.store,'db',self.dbkey,self.rawkey,saved['report_sha256'])


class LocalRelease(TestCase):
    def setUp(self):
        from .test_phase5f_flow import Flow
        from monitor.phase5f import db
        import importlib
        self.f=Flow("test_end_to_end_from_wire_to_closed_day")
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.store=self.f.store
        self.out=self.f.output
        self.enterContext(patch.object(importlib.import_module('monitor.phase6c.publish'),'HOME',self.out))
        self.enterContext(patch.object(importlib.import_module('monitor.phase6c.publish'),'ORIGIN',db.ORIGIN))
        self.enterContext(patch.object(cold,'Store',lambda **kw:self.store))
        self.enterContext(patch.object(cold,'BASE',self.store.root))
        self.enterContext(patch.object(store,'VERIFIED',self.store.verified))
        self.anchors=[]

    def snapshot(self):
        from monitor.phase5f import db
        key=db.database_run(self.store)['anchor']
        raw=cold.raw(self.store)['anchor']
        r=recover.materialize(self.store,key,raw,persist=True)
        self.anchors.append(('db',key,raw,r['report_sha256']))
        return Path(r['path']),r['source_at']

    def test_wrong_scope_does_not_replace_view(self):
        from monitor.phase6c.facts import Archive
        a,t=self.snapshot()
        first=publish(a,t,directory=self.out,selection=self.anchors[0])
        self.assertEqual(Archive(self.out).review()['coverage']['scope'],'full')
        self.assertEqual(publish(a,t,directory=self.out,selection=self.anchors[0])['added'],0)
        self.f.advance(1)
        b,u=self.snapshot()
        with self.assertRaises(ValueError):
            publish(b,u,directory=self.out,selection=self.anchors[0])
        with self.assertRaises(ValueError):
            publish(b,u+1,directory=self.out,selection=self.anchors[1])
        self.assertEqual(Archive(self.out).status(),first)
        (b/'depth'/next((b/'depth').iterdir()).name).write_bytes(b'bad')
        with self.assertRaises(ValueError):
            publish(b,u,directory=self.out,selection=self.anchors[1])
        self.assertEqual(Archive(self.out).status(),first)

    def test_offline_edition_then_next_and_time_quarantine(self):
        from monitor.phase6c.facts import Archive
        with self.f.b.writers["record.sqlite"] as c:
            put(c,END,12001)
        a,t=self.snapshot()
        publish(a,t,directory=self.out,selection=self.anchors[0])
        v=Archive(self.out)
        self.assertEqual(v.review()['timing'][0]['type'],'late')
        self.assertEqual(v.review(at=END+12000)['timing'],[])
        self.assertFalse(any(d['end']==END for d in v.review()['decisions']))
        self.f.advance(1)
        b,u=self.snapshot()
        publish(b,u,directory=self.out,selection=self.anchors[1])
        self.assertEqual(v.status()["days"],2)
        self.assertEqual(v.review("2026-12-14")['timing'][0]['type'],'late')

    def test_incremental_rejects_missing_or_text_written(self):
        a,t=self.snapshot()
        from monitor.phase6c.facts import Archive
        from monitor.phase6c.publish import ingest
        first=publish(a,t,directory=self.out,selection=self.anchors[0])
        import sqlite3
        from contextlib import closing
        for value in ({},{"written":"invalid"}):
            with closing(sqlite3.connect(a/'record.sqlite')) as c,closing(sqlite3.connect(a/'review.sqlite')) as v:
                c.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",(src.DECISION_VERSION,END,
                          "quiet",0,0,storage.encode(dict(value,cutoff=END+10000))))
                with self.assertRaises(ValueError),store.cache(self.out,write=True) as conn:
                    ingest(conn,v,c,t+100,first,True,"test",first["coverage"])
            self.assertEqual(Archive(self.out).status(),first)

    def test_future_timestamp_still_changes_digest_when_due(self):
        from monitor.phase6c.publish import evidence_digest
        with self.f.b.writers["record.sqlite"] as c:
            v=self.f.b.writers["review.sqlite"]
            old=evidence_digest(v,c,END-60000,END,END+12000)
            put(c,END,12001)
            self.assertEqual(evidence_digest(v,c,END-60000,END,END+12000),old)
            self.assertNotEqual(evidence_digest(v,c,END-60000,END,END+12001),old)
