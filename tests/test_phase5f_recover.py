from contextlib import closing
import io
from pathlib import Path
import shutil
import unittest
from monitor.phase5f import cold,recover,remote
from tests import test_phase5f_db as lab


class Recovery(unittest.TestCase):
    def setUp(self):
        b=lab.Backup("test_round_trip_reuse_and_changed_history")
        self.addCleanup(b.doCleanups)
        b.setUp()
        self.b=b
        self.store=b.store
        self.dbkey,_=b.capture()
        src=Path(__file__).resolve().parents[1]/"runtime/phase5b/field01/depth"
        shutil.copytree(src,b.data/"depth")
        stream=io.BytesIO()
        remote.send_raw(stream,b.data,set(),b.guard)
        stream.seek(0)
        doc,n=cold.receive_raw(stream,self.store,set(),None)
        self.rawkey=self.store.commit(dict(doc,prior=None))
        self.rows=doc["rows"]

    def test_older_db_after_a_new_generation(self):
        newer,_=self.b.capture()
        self.assertNotEqual(newer,self.dbkey)
        info=recover.materialize(self.store,self.dbkey,self.rawkey)
        self.assertEqual(info["registry_files"],len(self.rows))
        self.assertFalse(list(self.store.verified.iterdir()))
        out=recover.materialize(self.store,self.dbkey,self.rawkey,persist=True)
        self.assertEqual(out["bytes"],sum(r[1] for r in self.rows))
        for name,n,h in self.rows:
            self.assertEqual(cold.hashfile(Path(out["path"])/"depth"/name),h)
        with self.assertRaisesRegex(ValueError,"already exists"):
            recover.materialize(self.store,self.dbkey,self.rawkey,persist=True)

    def test_corrupt_missing_or_wrong_generation(self):
        with self.assertRaisesRegex(ValueError,"missing receipt"):
            recover.materialize(self.store,self.dbkey,"0"*64,persist=True)
        old=self.store.history("raw")[1]
        wrong=self.store.commit(dict(old,prior=self.rawkey,rows=self.rows[:-1]))
        with self.assertRaisesRegex(ValueError,"does not cover"):
            recover.materialize(self.store,self.dbkey,wrong,persist=True)
        self.store.object(self.rows[-1][2]).write_bytes(b"truncated")
        with self.assertRaises(ValueError):
            recover.materialize(self.store,self.dbkey,self.rawkey,persist=True)
        self.assertFalse(list(self.store.verified.iterdir()))
