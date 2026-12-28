from contextlib import ExitStack, closing
import io
from pathlib import Path
import shutil
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from monitor.phase5f import cold,snap,db,wire


class Backup(unittest.TestCase):
    def setUp(self):
        self.parent=Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.data=self.parent/"data"
        self.data.mkdir(mode=0o700)
        self.store=cold.Store(self.parent/"store")
        src=Path(__file__).resolve().parents[1]/"runtime/phase5b/field01"
        self.writers={}
        for name in wire.DBS:
            self.assertEqual(Path(str(src/name)+"-wal").stat().st_size,0)
            shutil.copyfile(src/name,self.data/name)
            conn=self.enterContext(closing(sqlite3.connect(self.data/name)))
            self.assertEqual(conn.execute("PRAGMA journal_mode=WAL").fetchone(),("wal",))
            conn.execute("SELECT count(*) FROM sqlite_master").fetchall()
            self.writers[name]=conn
        self.tick=1797228409794
        with self.writers["record.sqlite"] as c:
            c.execute("UPDATE runs SET stopped=NULL WHERE id=1")
        v=self.writers["review.sqlite"]
        first=v.execute("SELECT min(end) FROM cards WHERE visible IS NOT NULL").fetchone()[0]
        item,_=db.card_row(v,first,self.tick)
        self.origin=db.ORIGIN
        self.enterContext(patch.object(db,"ORIGIN",(first,item["visible"],item["sha256"])))
        self.enterContext(patch.object(snap,"millis",lambda:self.tick))
        self.enterContext(patch.object(db,"timestamp",lambda:self.tick))
        self.guard=SimpleNamespace(poll=lambda **kwargs:None,send=lambda stream,b:stream.write(b))
        self.enterContext(patch.object(snap.os,"getloadavg",return_value=(0,0,0)))

    def message(self,skip=()):
        self.tick+=100
        b=io.BytesIO()
        snap.send_db(b,self.data,skip,self.guard,self.parent)
        return b.getvalue()

    def capture(self):
        skip=self.store.available()
        doc,n=db.receive(io.BytesIO(self.message(skip)),self.store,skip)
        prior,prev=self.store.history("db")
        return db.accept(self.store,prior,prev,doc),n

    def test_stale_inactive_or_wrong_origin_never_committed(self):
        with patch.object(db,"ORIGIN",self.origin),self.assertRaisesRegex(ValueError,"wrong BTC"):
            self.capture()
        with self.writers["record.sqlite"] as c:
            c.execute("UPDATE runs SET stopped=?",(self.tick,))
        with self.assertRaisesRegex(ValueError,"inactive recorder"):
            self.capture()
        self.tick+=120000
        with self.assertRaisesRegex(ValueError,"stale or future"):
            self.capture()
        self.assertEqual(self.store.history("db"),(None,None))

    def test_omit_tape_and_resume_without_destroying_last_full(self):
        from contextlib import contextmanager
        key,_=self.capture()
        stable=snap.stable
        def tight(src,*args):
            if src.name=="trades.sqlite":raise snap.WriterReserve()
            return stable(src,*args)
        @contextmanager
        def local(which,skip):
            yield io.BytesIO(self.message(skip))
        with patch.object(snap,"stable",tight),patch.object(db,"channel",local):
            result=db.database_run(self.store)
        self.assertEqual(result["kind"],"pair")
        self.assertEqual(key,self.store.history("db")[0])
        info=db.latest(self.store,lambda d,t:sorted(x.name for x in d.iterdir()))
        self.assertEqual(info["result"],sorted(wire.DBS[:2]))
        self.assertEqual(info["anchor"],result["anchor"])
        k,_=self.capture()
        self.assertEqual(db.most_recent(self.store)[0],k)
        self.assertNotEqual(key,k)
        self.assertEqual(self.store.history("pair")[0],result["anchor"])

    def test_writer_quota(self):
        for name,limit in (("review.sqlite",wire.GIB),("trades.sqlite",4*wire.GIB)):
            with self.assertRaisesRegex(ValueError,"quota reserve"):
                snap.budget(name,limit-43*wire.MIB,wire.MIB,32768)
            snap.budget(name,limit-64*wire.MIB,wire.MIB,32768)

    def test_round_trip_reuse_and_changed_history(self):
        key,n=self.capture()
        self.assertGreater(n,0)
        old=self.store.history("db")[1]
        writer=self.writers["record.sqlite"]
        with writer:writer.execute("INSERT INTO issues(stamp,source,reason) VALUES (12,'lab','extra')")
        key2,n2=self.capture()
        self.assertLess(n2,n)
        self.assertNotEqual(key,key2)
        def consume(d,t):
            self.assertEqual(sorted(p.name for p in d.iterdir()),sorted(wire.DBS))
            return t
        receipt=db.latest(self.store,consume)
        self.assertGreater(receipt["result"],old["at"])
        with writer:writer.execute("UPDATE issues SET reason='wrong' WHERE source='lab'")
        with self.assertRaisesRegex(ValueError,"historical row changed"):
            self.capture()
        self.assertEqual(self.store.history("db")[0],key2)

    def test_broken_wire_no_receipt(self):
        d=self.message()
        for body in [d[:60],d[:-1],d.replace(b"review.sqlite",b"trades.sqlite")]:
            with self.assertRaises(ValueError):db.receive(io.BytesIO(body),self.store,set())
        self.assertEqual(self.store.history("db"),(None,None))
        self.assertFalse(list(self.parent.glob("btc-5f-db-*")))

    def test_corrupt_retained_block_not_published(self):
        self.capture()
        key,doc=self.store.history("db")
        self.store.object(doc["entries"][0]["chunks"][0]).write_bytes(b"truncated")
        called=[]
        with self.assertRaises(ValueError):db.latest(self.store,lambda d,t:called.append(t))
        self.assertFalse(called)

    def test_fail_on_missing_or_changed_schema(self):
        with self.writers["record.sqlite"] as c:c.execute("DROP TABLE outbox")
        with self.assertRaisesRegex(ValueError,"missing BTC tables"):self.capture()
        self.assertEqual(self.store.history("db"),(None,None))

    def test_fail_on_bad_primary_key(self):
        with self.writers["record.sqlite"] as c:
            c.execute("ALTER TABLE seconds RENAME TO before_change")
            c.execute("CREATE TABLE seconds(t INTEGER,ok INTEGER,body TEXT)")
        with self.assertRaisesRegex(ValueError,"schema mismatch"):self.capture()

    def test_load_pressure_leaves_no_temp_and_pinned_transport(self):
        with patch.object(snap.os,"getloadavg",return_value=(1000,0,0)):
            with self.assertRaisesRegex(ValueError,"load pressure"):self.message()
        self.assertFalse(list(self.parent.glob("btc-5f-db-*")))
        src=cold.payload("db",[])
        self.assertIn(b"protect()\ndb_main([])",src)
