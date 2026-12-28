"""5D-1 exact application-path validation."""
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import json
import sqlite3

from monitor.review_store import ReviewStore
from monitor.phase5d.candidate import build,transform,source,OLD,NEW
from docs.runbooks.phase5d_20261224.performance import imported
from tests.replay_foundation_samples import load


class IndexTests(TestCase):
    def setUp(self):
        self.folder=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.package=self.folder/"src"
        self.meta=build(self.package)
        self.cls=imported(self.package)

    def test_exact_change_and_no_replacement(self):
        for path in self.meta["files"]:
            v=(self.package/path).read_bytes()
            self.assertEqual(v.replace(NEW.encode(),OLD.encode()) if path=="monitor/review_store.py" else v,
                             source(path))
            self.assertFalse("runtime" in path or "venv" in path)
        with self.assertRaises(ValueError):build(self.package)
        with self.assertRaises(ValueError):transform("monitor/review_store.py",b"??")
        with self.assertRaises(ValueError):source("../external")

    def test_original_fences_and_same_minute_revisions(self):
        r=load()[0]
        t=r["card"]
        with closing(self.cls(self.folder)) as db:
            db.c.executemany("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",r["evidence"])
            db.c.commit()
            for flag in ("original","missing_expected","late_publish","dropped","other_run","late_revision"):
                f=deepcopy(json.loads(t[-1]))
                if flag=="missing_expected":f["expected"]["perp_bar"]=[]
                if flag=="late_publish":f["confirmed"]["perp_bar:568"]=t[1]+15001
                if flag=="dropped":f["dropped"]=["perp_bar"]
                if flag=="other_run":
                    db.c.execute("INSERT INTO evidence SELECT 'other',channel,seq,end,received,ready,parent,payload FROM evidence WHERE run=?",(t[2],))
                if flag=="late_revision":
                    db.c.execute("INSERT INTO evidence SELECT run,channel,seq+1,end,end+16000,end+16001,parent,payload FROM evidence WHERE run=?",(t[2],))
                db.c.commit()
                trial=db.reconstruct(t[2],t[1],f,t[3])
                with closing(ReviewStore(self.folder,readonly=True)) as old:
                    self.assertEqual(trial,old.reconstruct(t[2],t[1],f,t[3]))
                self.assertEqual(trial["markets"]["perp"]["grade"]=="verified",
                                 flag in ("original","other_run","late_revision"))

    def test_manifest_must_not_be_read_twice(self):
        with patch.object(Path,"read_text",return_value="0 requirements.txt"):
            built=build(self.folder/"second")
        self.assertEqual(built,self.meta)
        with patch.object(Path,"read_bytes",return_value=b"not a manifest"):
            with self.assertRaises(ValueError):
                build(self.folder/"third")
        self.assertFalse((self.folder/"third").exists())

    def test_real_freeze_and_missing_index(self):
        s=load()[-1]
        t=s["card"]
        f=json.loads(t[-1])
        with closing(self.cls(self.folder,lambda:t[3])) as db:
            db.c.executemany("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",s["evidence"])
            db.confirmed[t[2],t[1]]=f.pop("confirmed")
            self.assertTrue(db.freeze(t[2],t[1],f))
            self.assertFalse(db.freeze(t[2],t[1],f))
            stored=json.loads(db.c.execute("SELECT body FROM cards").fetchone()[0])
            self.assertEqual(stored["markets"],json.loads(t[-2])["markets"])
            db.c.execute("DROP INDEX evidence_time")
            with self.assertRaises(sqlite3.OperationalError):
                db._latest(t[2],"perp_bar",t[1],json.loads(t[-1]))
