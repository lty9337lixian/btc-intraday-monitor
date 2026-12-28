import io
import unittest
from unittest.mock import patch
from types import SimpleNamespace
from . import test_phase5f_db as fixtures
from monitor.phase5f import cold,wire,trial,remote,snap,db

BLOCK=128*1024
ID="b"*64


def guard():
    obj=SimpleNamespace(deadline=0,poll=lambda **kw:None)
    obj.send=lambda stream,data:remote.Guard.send(obj,stream,data)
    return obj


class Frames(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(remote,"WATCH_BINDING",ID))
        self.enterContext(patch("time.sleep"))
        self.out=io.BytesIO()

    def test_wire_identity_and_compatibility(self):
        for n in (1, BLOCK-1,BLOCK,BLOCK+1,BLOCK*4):
            data=(b'{"halt":"clock gap"}\n'*n)[:n]
            out=io.BytesIO()
            guard().send(out,data)
            stream=io.BytesIO(out.getvalue())
            self.assertEqual(cold.AttendedReader(stream).read(n),data)
            self.assertEqual(stream.read(),b"")
            with patch.object(remote,"WATCH_BINDING",None):
                out=io.BytesIO()
                guard().send(out,data)
                self.assertEqual(out.getvalue(),data)
        for name in ("db","pair","raw"):
            payload=cold.payload(name,[],tracking=ID)
            self.assertIn(b"if WATCH_BINDING is not None:head(stream,dict(part=len(chunk)))",payload)
        with self.assertRaisesRegex(ValueError,"unapproved"):
            cold.payload("continuation",[],tracking=ID)
        self.assertIn(b"continuation_main(",cold.payload("continuation",[]))

    def test_abort_after_first_chunk_keeps_reason(self):
        first=b"\0"*BLOCK
        guard().send(self.out,first)
        wire.head(self.out,dict(halt="host pressure"))
        with self.assertRaisesRegex(ValueError,"host pressure"):
            cold.AttendedReader(io.BytesIO(self.out.getvalue())).read(BLOCK+10)
        with self.assertRaisesRegex(ValueError,"truncated payload"):
            cold.AttendedReader(io.BytesIO(self.out.getvalue()[:BLOCK])).read(BLOCK)
        self.assertIn("truncated payload",trial.RETRYABLE)
        for n in (False,1.0,2,-1):
            with self.assertRaisesRegex(ValueError,"framing"):
                cold.AttendedReader(io.BytesIO(wire.encode(dict(part=n))+b"\nx")).read(1)

    def test_isolated_database_roundtrip(self):
        f=fixtures.Backup()
        f.setUp()
        self.addCleanup(f.doCleanups)
        for pair in (False,True):
            stream=io.BytesIO()
            snap.send_db(stream,f.data,[],guard(),f.parent,pair_only=pair)
            data=io.BytesIO(stream.getvalue())
            doc,n=db.receive(cold.AttendedReader(data),f.store,set(),pair_only=pair)
            self.assertGreater(n,0)
            self.assertEqual(doc["kind"],"pair" if pair else "db")
            self.assertEqual(data.read(),b"")
