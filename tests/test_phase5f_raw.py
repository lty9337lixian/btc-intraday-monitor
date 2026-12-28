import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from monitor.phase5f import cold, remote
from monitor.phase5f.wire import *
from monitor.storage import DB


class Raw(unittest.TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.live=self.root/"data"
        self.db=DB(self.live)
        self.addCleanup(self.db.close)
        self.d=self.live/"depth"
        self.d.mkdir()
        self.obj=cold.Store(self.root/"target")
        self.guard=SimpleNamespace(poll=lambda **kw:None,send=lambda stream,data:stream.write(data))
        self.file="1797228300428-8cb48a187095.ndjson.gz"
        self.other="1797228301428-8cb48a187096.ndjson.gz"
        self.data=b"test-sealed"*200
        (self.d/self.file).write_bytes(self.data)
        (self.d/self.other).write_bytes(b"partial")
        with self.db.conn:
            self.db.conn.execute("INSERT INTO files VALUES(?,?,?)",(self.file,len(self.data),digest(self.data)))

    def transfer(self,skip=None):
        b=io.BytesIO()
        remote.send_raw(b,self.live,skip or set(),self.guard)
        return b.getvalue()

    def test_offline(self):
        d=self.transfer()
        doc,added=cold.receive_raw(io.BytesIO(d),self.obj,set(),None)
        self.assertEqual(doc["proof"],"sealed_bytes_only")
        self.assertEqual(len(self.data),added)
        self.assertEqual(doc["unregistered"],[[self.other,7]])
        key=self.obj.commit(dict(doc,prior=None))
        self.assertEqual(self.obj.history("raw")[0],key)
        self.assertEqual(len(self.obj.available()),1)
        skip=self.obj.available()
        doc,added=cold.receive_raw(io.BytesIO(self.transfer(skip)),self.obj,skip,doc)
        self.assertEqual(added,0)
        self.assertEqual(self.obj.get(digest(self.data),added+len(self.data)),self.data)
        self.assertEqual((self.d/self.other).read_bytes(),b"partial")

    def test_refuse_cutover_or_damage(self):
        d=self.transfer()
        for body in (d[:10],d[:-1],d.replace(b"test-sealed",b"bad!-sealed"),d.replace(b"raw",b"abc")):
            with self.assertRaises(ValueError):
                cold.receive_raw(io.BytesIO(body),self.obj,set(),None)
        with self.assertRaises(ValueError):
            cold.receive_raw(io.BytesIO(d),self.obj,set(),{"rows":[[self.other,1,"a"*64]]})
        self.assertEqual(self.obj.history("raw"),(None,None))

    def test_large_vault_advertisement_is_scoped(self):
        doc,_=cold.receive_raw(io.BytesIO(self.transfer()),self.obj,set(),None)
        self.obj.commit(dict(doc,prior=None))
        for x in (b"x",b"y",b"z"):self.obj.save(digest(x),x)
        with patch.object(cold,"ADVERTISE",2):
            self.assertEqual(len(self.obj.available("raw")),2)
            self.assertIn(digest(self.data),self.obj.available("raw"))
            self.assertEqual(len(self.obj.available("db")),2)

    def test_changed_source(self):
        (self.d/self.file).write_bytes(b"q"*len(self.data))
        with self.assertRaisesRegex(ValueError,"digest"):
            self.transfer()

    def test_refuse_link_private_and_store_conflict(self):
        dest=self.root/"alias"
        dest.symlink_to(self.obj.root)
        with self.assertRaises(ValueError):cold.Store(dest)
        wrong=self.obj.object(digest(self.data))
        wrong.write_bytes(b"x")
        with self.assertRaises(ValueError):self.obj.save(digest(self.data),self.data)
        self.assertEqual(wrong.read_bytes(),b"x")
        with self.obj.lock("raw"),self.assertRaises(BlockingIOError):
            with self.obj.lock("raw"):pass

    def test_guard_and_code(self):
        program=cold.payload("raw",[])
        self.assertIn(b"raw_main([])",program)
        with self.assertRaises(ValueError):cold.payload("raw",["bad"])
        hist=Path(__file__).resolve().parents[1]/"docs/runbooks/phase5e_20261225/followup.json"
        s=json.loads(hist.read_text())["telemetry"]
        remote.safe_now(s)
        with self.assertRaises(ValueError):remote.safe_now(s,9*GIB)
        s["ticks_spot"]["backlog"]=1100
        with self.assertRaises(ValueError):remote.safe_now(s)

    def test_bad_pressure_and_mount_isolation(self):
        hist=Path(__file__).resolve().parents[1]/"docs/runbooks/phase5e_20261225/followup.json"
        for key,k,v in [("clock","start",1),("book","state","error"),("archive","state","fault"),
                        ("ticks_perp","at",1),("ticks_spot","backlog",5000)]:
            s=json.loads(hist.read_text())["telemetry"]
            s[key][k]=v
            with self.assertRaises(ValueError):remote.safe_now(s)
        s=json.loads(hist.read_text())["telemetry"]
        s["lanes"]["perp"]=[t-600000 for t in s["lanes"]["perp"]]
        with self.assertRaises(ValueError):remote.safe_now(s)
        s=json.loads(hist.read_text())["telemetry"]
        s["seconds_span"]=100000
        with self.assertRaises(ValueError):remote.safe_now(s)
        with patch.object(os.path,"samefile",return_value=True),self.assertRaises(ValueError):
            remote.protect()

    def test_break_before_rename_can_retry(self):
        h=digest(self.data)
        with patch.object(os,"rename",side_effect=InterruptedError()),self.assertRaises(InterruptedError):
            self.obj.save(h,self.data)
        self.assertNotIn(h,self.obj.available())
        self.obj.save(h,self.data)
        self.assertEqual(self.obj.get(h,len(self.data)),self.data)
        self.assertEqual(self.obj.object(h).stat().st_nlink,1)

    def test_live_catalogue_identity(self):
        with self.db.conn:self.db.conn.execute("UPDATE files SET name='../etc'")
        with self.assertRaises(ValueError):self.transfer()
