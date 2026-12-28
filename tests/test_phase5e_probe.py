import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from monitor.phase5e import probe


class ProbeTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root=Path(d.name).resolve()
        for name,ddl in (
            ("record","""CREATE TABLE status(name PRIMARY KEY, stamp,body);
              CREATE TABLE seconds(t INTEGER PRIMARY KEY,ok,body);
              CREATE TABLE decisions(version,t,result,PRIMARY KEY(version,t));
              INSERT INTO status VALUES('clock',101,'{"rtt":13,"state":"ok","private":"hidden"}');
              INSERT INTO seconds VALUES(2000,0,'{"reason":"clock"}');
              INSERT INTO seconds VALUES(1000,1,'{}');
              INSERT INTO decisions VALUES('btc-5m-v1',1000,'same');"""),
            ("review","""CREATE TABLE cards(version,end,visible,PRIMARY KEY(version,end));
              INSERT INTO cards VALUES('btc-review-1m-v1',1000,1100);
              INSERT INTO cards VALUES('btc-review-1m-v1',2000,NULL);"""),
            ("trades","""CREATE TABLE blocks(market,last_id,last_ms,received,ready,PRIMARY KEY(market,last_id));
              INSERT INTO blocks VALUES('perp',1,1100,1200,1300);
              INSERT INTO blocks VALUES('perp',2,1500,1600,NULL);""")):
            db=sqlite3.connect(self.root/(name+".sqlite"))
            self.addCleanup(db.close)
            db.executescript("PRAGMA journal_mode=WAL;"+ddl)

    def test_visibility_and_minimization(self):
        before={p.name:p.stat().st_size for p in self.root.iterdir()}
        x=probe.inspect(self.root)
        self.assertEqual(x["lanes"],{"spot":None,"perp":(1100,1200,1300)})
        self.assertEqual(x["latest_card"],(1000,1100))
        self.assertEqual(x["last_clock_gaps"],[2000])
        self.assertEqual(x["valid_seconds"],1)
        self.assertNotIn("private",json.dumps(x))
        self.assertEqual(before,{p.name:p.stat().st_size for p in self.root.iterdir()})

    def test_live_database_identity(self):
        app=self.root/"app"
        app.mkdir()
        handles=self.root/"fds"
        handles.mkdir()
        (app/"runtime").mkdir()
        live=app/"runtime"/"live"
        live.symlink_to(handles)
        with self.assertRaisesRegex(ValueError,"another database"):
            probe.live_identity(app,self.root,handles)
        live.unlink()
        live.symlink_to(self.root)
        with self.assertRaisesRegex(ValueError,"does not hold"):
            probe.live_identity(app,self.root,handles)
        (handles/"7").symlink_to(self.root/"record.sqlite")
        main=(self.root/"record.sqlite").stat()
        self.assertEqual(probe.live_identity(app,self.root,handles),(main.st_dev,main.st_ino))

    def test_process_change_between_reads(self):
        from unittest.mock import patch
        changes=[(98,"test",0,(1,8)),(98,"test",0,(1,9))]
        with patch.object(probe,"service",side_effect=changes),patch.object(probe,"inspect",return_value={}):
            with self.assertRaisesRegex(ValueError,"changed"):
                probe.main()

    def test_wrong_directory_no_creation(self):
        wrong=self.root/"other"
        wrong.mkdir()
        with self.assertRaises(ValueError):
            probe.inspect(wrong)
        self.assertEqual(list(wrong.iterdir()),[])
