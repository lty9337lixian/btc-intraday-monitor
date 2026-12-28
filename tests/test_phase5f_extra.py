import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from monitor.phase5f import cold,extra,secondary
from tests.test_phase5g_core import Ledger,begin,budget,frame,T


class Extra(unittest.TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.vault=cold.Store(self.root/"dest")
        self.d=self.root/"btc-depth-continuation"
        self.d.mkdir(mode=0o700)
        with Ledger(self.d,budget,lambda:0) as w:
            begin(w)
            w.push("ws",frame(1),T+2,2)
            w.seal()
            w.push("ws",frame(2),T+3,3)

    def stream(self,skip):
        stream=io.BytesIO()
        guard=SimpleNamespace(poll=lambda **kw:None,send=lambda stream,blob:stream.write(blob))
        extra.send_extra(stream,self.d,skip,guard)
        return stream.getvalue()

    def test_file_pair_and_absence(self):
        doc=secondary.take(io.BytesIO(self.stream(set())),self.vault,set(),None)
        self.assertEqual(len(doc["rows"]),2)
        self.vault.commit(dict(doc,prior=None))
        check=secondary.replay(self.vault)
        self.assertEqual(len(check["sessions"]),1)
        self.assertFalse(check["handoff_verified"])
        skip=self.vault.available()
        nextdoc=secondary.take(io.BytesIO(self.stream(skip)),self.vault,skip,doc)
        self.assertEqual(nextdoc["rows"],doc["rows"])
        with self.assertRaises(ValueError):
            secondary.take(io.BytesIO(b'{"absent":true}\n'),self.vault,skip,doc)

    def test_skip_must_not_hide_source_truncation(self):
        doc=secondary.take(io.BytesIO(self.stream(set())),self.vault,set(),None)
        (self.d/doc["rows"][0][3]).write_bytes(b"truncated")
        with self.assertRaisesRegex(ValueError,"changed continuation"):
            self.stream(self.vault.available("continuation"))

    def test_pending_receipt_is_not_final(self):
        import os
        latest=sorted(self.d.glob("*.seal.json"))[-1]
        os.link(latest,latest.with_suffix(".pending"))
        doc=secondary.take(io.BytesIO(self.stream(set())),self.vault,set(),None)
        self.assertEqual(len(doc["rows"]),1)
        self.assertEqual(doc["unregistered"],[latest.name.removesuffix(".seal.json")+".ndjson.gz"])
        self.assertEqual(latest.stat().st_nlink,2)

    def test_bad_or_incomplete_file(self):
        raw=self.stream(set())
        with self.assertRaises(ValueError):
            secondary.take(io.BytesIO(raw[:-1]),self.vault,set(),None)
        next(self.d.glob("*.gz")).write_bytes(b"bad")
        with self.assertRaises(ValueError):self.stream(set())
        self.assertIn(b"continuation_main([])",cold.payload("continuation",[]))
