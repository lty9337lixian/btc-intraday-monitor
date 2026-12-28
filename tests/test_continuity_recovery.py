"""仅小型隔离副本。禁止真实连接、自动重试和生产故障注入。"""
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from . import test_phase5f_recover as lab
from monitor.phase5f import cold, db, recover, snap, wire


class Rescue(unittest.TestCase):
    setUp = lab.Recovery.setUp

    def test_bad_tail_only_separate_rescue(self):
        self.b.capture()
        newer = sorted((self.store.books/'db').glob('*.json'))[-1]
        newer.write_bytes(b'{}')
        with self.assertRaises(ValueError):
            recover.materialize(self.store,self.dbkey,self.rawkey)
        out = recover.materialize(self.store,self.dbkey,self.rawkey,rescue=True,persist=True)
        self.assertTrue(out['rescue'])
        self.assertIn('rescue-',Path(out['path']).name)
        self.assertEqual(newer.read_bytes(),b'{}')
        with self.assertRaises(ValueError):
            self.store.history('db')
        with self.assertRaises(ValueError):
            self.store.prefix('db','0'*64)
        with self.assertRaises(ValueError):
            self.store.prefix('db','../')

    def test_bad_ancestor_not_ignored(self):
        key,_=self.b.capture()
        old=next((self.store.books/'db').glob('*'+self.dbkey+'.json'))
        old.write_bytes(b'{}')
        with self.assertRaises(ValueError):
            self.store.prefix('db',key)

    def test_bad_object_blocks_advertisement_before_io(self):
        p=self.store.object(self.rows[0][2])
        p.write_bytes(b'X'*p.stat().st_size)
        with patch.object(cold,'channel') as transfer:
            with self.assertRaisesRegex(ValueError,'local object'):
                cold.raw(self.store)
            transfer.assert_not_called()
        self.assertNotIn(self.rows[0][2], self.store.available('db'))
        self.assertNotIn(self.rows[0][2], self.store.available('pair'))
        self.assertEqual(p.read_bytes()[:1],b'X')

    def test_old_raw_same_names_still_refused(self):
        from unittest.mock import patch
        doc=self.store.history('db')[1]
        chain=self.store.history
        def wrong(kind,key):
            x,v=chain(kind,key)
            if kind=='raw': v=dict(v,at=doc['entries'][1]['stop']-1)
            return x,v
        with patch.object(self.store,'history',side_effect=wrong),self.assertRaisesRegex(ValueError,'older'):
            recover.materialize(self.store,self.dbkey,self.rawkey)

    def test_pair_does_not_depend_on_unrelated_trade_bytes(self):
        bad=self.store.history('db')[1]['entries'][2]['chunks'][0]
        self.store.object(bad).write_bytes(b'no')
        self.assertNotIn(bad,self.store.available('pair'))
        with self.assertRaisesRegex(ValueError,'local object'):self.store.available('db')
        self.explicit_pair()

    def test_explicit_pair_only(self):
        self.explicit_pair()

    def explicit_pair(self):
        stream=io.BytesIO()
        with patch.object(snap,'stable',wraps=snap.stable) as observe:
            self.b.tick+=500
            snap.send_db(stream,self.b.data,set(),self.b.guard,self.b.parent,pair_only=True)
            self.assertEqual([call.args[0].name for call in observe.call_args_list],list(wire.DBS[:2]))
        data=stream.getvalue()
        for raw in (data[:-1], data[:data.index(b'"done"')-1]):
            with self.assertRaises(ValueError):
                db.receive(io.BytesIO(raw),self.store,set(),pair_only=True)
        self.assertEqual(self.store.history('pair'),(None,None))
        with self.assertRaises(ValueError):
            db.receive(io.BytesIO(data),self.store,set())
        doc,n=db.receive(io.BytesIO(data),self.store,set(),pair_only=True)
        key=db.accept(self.store,None,None,doc)
        self.assertEqual(self.store.history('db')[0],self.dbkey)
        out=recover.materialize(self.store,key,None,kind='pair',databases_only=True,persist=True)
        self.assertFalse(out['trades_included'])
        self.assertIsNone(out['raw'])
        self.assertFalse((Path(out['path'])/'depth').exists())
        self.assertFalse((Path(out['path'])/'trades.sqlite').exists())
        self.assertEqual(out['scope'],'two_databases_only')
        self.assertIn(b'pair_main([])',cold.payload('pair',[]))

    def test_explicit_subset_and_private_temp(self):
        with db.restored(self.store,self.store.history('db')[1]) as (p,_):
            self.assertEqual(p.parent,self.store.verified)
        with self.assertRaises(ValueError):
            recover.materialize(self.store,self.dbkey,None)
        with self.assertRaises(ValueError):
            recover.materialize(self.store,self.dbkey,self.rawkey,databases_only=True)
        out=recover.materialize(self.store,self.dbkey,None,databases_only=True,persist=True)
        self.assertFalse(out['trades_included'])
        self.assertEqual(set(out['database_sha256']),set(wire.DBS[:2]))
        self.assertFalse((Path(out['path'])/'trades.sqlite').exists())
        self.assertTrue(recover.materialize(self.store,self.dbkey,self.rawkey,persist=True)['trades_included'])

    def test_truncated_third_db_not_a_pair(self):
        data=self.b.message()
        with self.assertRaises(ValueError):
            db.receive(io.BytesIO(data[:data.index(b'"trades.sqlite"')]),self.store,set())
        self.assertEqual(self.store.history('pair'),(None,None))

    def test_broken_receipt_never_starts_io(self):
        old=next((self.store.books/'db').glob('*.json'))
        old.write_bytes(b'{}')
        with patch.object(db,'channel') as transfer:
            with self.assertRaises((KeyError,ValueError)):db.database_run(self.store)
            transfer.assert_not_called()

    def test_concurrent_transfer_never_starts(self):
        with self.store.lock("transfer"):
            for fn in (db.database_run,cold.raw):
                with patch.object(db,'channel'),patch.object(cold,'channel'):
                    with self.assertRaises(BlockingIOError):fn(self.store)
