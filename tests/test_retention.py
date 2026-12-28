"""Hermetic active-WAL tests. No production files, network or environment required."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monitor import retention as r
from monitor.rules import VERSION, HOUR
from monitor.decision import at_cutoff
from monitor.storage import encode
from tests.test_review_detail import Fixture, T, START, seed


class Backup(Fixture,unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.root=self.root.resolve()
        parent=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.vault=parent/"store"
        self.output=parent/"out"
        self.receipts=parent/"receipts"
        for p in (self.vault,self.output,self.receipts):
            p.mkdir(mode=0o700)
        self.minute("spot")
        self.minute("perp")
        b=seed()
        b.generation="01acafe10123"
        with patch("tests.test_review_detail.seed",return_value=b):
            self.depth()
        self.freeze()
        c=self.db.conn
        with c:
            c.execute("INSERT INTO runs VALUES(1,?,NULL,0)",(START-1000,))
            if T%300000==0:
                body=at_cutoff(self.db,T)[3]
                body["written"]=T+10001
                c.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                          (VERSION,T,"gap",T+HOUR,1,encode(body)))
        self.writers={"record":c}
        for key in ("review","trades"):
            db=self.enterContext(closing(sqlite3.connect(self.root/(key+".sqlite"))))
            db.execute("SELECT count(*) FROM sqlite_master").fetchone()
            self.writers[key]=db

    def take(self,**kw):
        return r.take(self.root,self.vault,START,T,lab=True,receipts=self.receipts,**kw)

    def test_open_wal_committed_and_uncommitted(self):
        c=self.db.conn
        c.execute("INSERT INTO issues(stamp,source,reason) VALUES(1,'test','committed')")
        c.commit()
        c.execute("INSERT INTO issues(stamp,source,reason) VALUES(2,'test','pending')")
        receipt=self.take()
        c.rollback()
        copy=r.restore(self.vault,receipt["anchor"],self.output)
        self.assertEqual((copy/"REPLAY_WITH_GAPS.sha256").read_text(),receipt["anchor"])
        with closing(sqlite3.connect((copy/"record.sqlite").as_uri()+"?immutable=1&mode=ro",uri=True)) as db:
            self.assertEqual(db.execute("SELECT reason FROM issues").fetchall(),[("committed",)])
            self.assertIsNone(db.execute("SELECT stopped FROM runs").fetchone()[0])
        self.assertEqual(receipt["report"]["window"]["valid_seconds"],60)

    def test_writer_progress_during_stepped_backup(self):
        c=self.db.conn
        count=0
        def concurrent():
            nonlocal count
            count+=1
            if count==2:
                with c:
                    c.execute("INSERT INTO issues(stamp,source,reason) VALUES(3,'writer','after')")
            return False
        path=self.output/"cut.sqlite"
        with patch.object(r,"PAGES",1):
            r.snapshot(self.root/"record.sqlite",path,concurrent,5,lab=True)
        self.assertGreater(count,3)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM issues").fetchone()[0],1)
        self.assertEqual(c.execute("SELECT count(*) FROM issues").fetchone()[0],1)

    def test_cross_generation_fork_and_orphan_rejected(self):
        a=self.take()
        b=self.take(previous=a["anchor"])
        for prev in (None,a["anchor"]):
            with self.assertRaisesRegex(ValueError,"stale"):
                self.take(previous=prev)
        self.assertTrue(r.restore(self.vault,b["anchor"],self.output).is_dir())

    def test_bad_clocks_and_gap_forgery(self):
        with self.writers["review"] as c:
            c.execute("UPDATE cards SET visible=9999999999999")
        with self.assertRaisesRegex(ValueError,"publication after"):
            self.take()
        with self.writers["review"] as c:
            c.execute("UPDATE cards SET visible=generated+1")
        with self.db.conn as c:
            c.execute("UPDATE decisions SET body='{}',result='gap'")
        with self.assertRaisesRegex(ValueError,"cutoff"):
            self.take()

    def test_old_run_and_gate_state_rejected(self):
        with self.db.conn as c:
            c.execute("UPDATE runs SET stopped=1")
        with self.assertRaisesRegex(ValueError,"run timing"):
            self.take()
        with self.db.conn as c:
            c.execute("UPDATE runs SET stopped=NULL")
            c.execute("UPDATE decisions SET cooldown=-1,result='opp'")
        with self.assertRaisesRegex(ValueError,"decision state"):
            self.take()

    def test_tape_gap_not_erasable(self):
        from monitor.tape import Tape
        from tests.test_tape import tick
        with closing(Tape(self.root,clock=lambda:T+5000)) as t:
            t.append("spot",[tick(24,T+3000)],T+4000,"ws")
        with self.writers["trades"] as c:
            c.execute("DELETE FROM holes")
        with self.assertRaisesRegex(ValueError,"trade gap"):
            self.take()

    def test_capacity_and_source_protection(self):
        with self.assertRaisesRegex(ValueError,"read-only mount"):
            r.take(self.root,self.vault,START,T,receipts=self.receipts)
        with patch("shutil.disk_usage",return_value=type("Disk",(),{"free":300*1024**2})):
            with self.assertRaisesRegex(ValueError,"insufficient"):
                self.take()
        (self.root/"depth").chmod(0o777)
        with self.assertRaisesRegex(ValueError,"writable"):
            self.take()

    def test_checkpoint_can_run_between_steps(self):
        c=self.db.conn
        c.execute("PRAGMA wal_autocheckpoint=0")
        for i in range(20):
            with c:
                c.execute("INSERT INTO issues(stamp,source,reason) VALUES(3,'writer','checkpoint')")
        calls=0
        def guard():
            nonlocal calls
            calls+=1
            if calls==2:
                self.assertEqual(c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0],0)
            return False
        with patch.object(r,"PAGES",1):
            r.snapshot(self.root/"record.sqlite",self.output/"snap",guard,5,lab=True)
        self.assertGreater(calls,3)

    def test_repeat_reuses_chunks_and_new_generation_is_standalone(self):
        a=self.take()
        with self.db.conn as c:
            c.execute("UPDATE runs SET stopped=?",(T+32000,))
        b=self.take(previous=a["anchor"])
        self.assertGreater(b["reused_bytes"],0)
        self.assertGreater(b["new_bytes"],0)
        self.assertNotEqual(a["anchor"],b["anchor"])
        for x in (a,b):
            path=r.restore(self.vault,x["anchor"],self.output)
            self.assertTrue((path/"REPLAY_WITH_GAPS.sha256").is_file())

    def test_open_unregistered_archive_not_imported(self):
        extra="1797148855555-012345abcdef.ndjson.gz"
        (self.root/"depth"/extra).write_bytes(b"partial")
        x=self.take()
        self.assertNotIn("depth/"+extra,r.manifest(self.vault,x["anchor"])["files"])

    def test_linked_source_refused(self):
        file=self.root/"trades.sqlite"
        (self.output/"alias").hardlink_to(file)
        with self.assertRaises(ValueError):
            self.take()

    def test_malformed_sidecar_refused(self):
        alias=self.root/"trades.sqlite-journal"
        alias.symlink_to(self.output/"absent")
        with self.assertRaises(ValueError):
            self.take()

    def test_recorded_depth_corrupt(self):
        p=next((self.root/"depth").iterdir())
        p.write_bytes(b"x"*p.stat().st_size)
        with self.assertRaisesRegex(ValueError,"sealed"):
            self.take()
        self.assertFalse(list(self.vault.glob("*.json")))

    def test_missing_prior_block(self):
        db=self.writers["trades"]
        with db:
            db.execute("DELETE FROM blocks WHERE id=1")
        with self.assertRaisesRegex(ValueError,"trade proof"):
            self.take()

    def test_tampered_card_and_missing_seconds(self):
        with self.db.conn as db:
            db.execute("DELETE FROM seconds WHERE t=?",(START,))
        with self.assertRaisesRegex(ValueError,"referenced"):
            self.take()
        with self.writers["review"] as c:
            c.execute("UPDATE cards SET body='{}'")
        with self.assertRaisesRegex(ValueError,"card replay"):
            self.take()

    def test_deadline_pressure_and_wal_growth(self):
        for kw in ({"busy":lambda:True},{"busy":lambda:None},{"seconds":1e-12}):
            with self.assertRaises(TimeoutError):
                self.take(**kw)
        with patch.object(r,"MAX_WAL_GROWTH",-1),self.assertRaises(TimeoutError):
            self.take()
        self.assertFalse(list(self.vault.iterdir()))

    def test_disk_budget(self):
        with patch.object(r,"room",side_effect=OSError("capacity")),self.assertRaises(OSError):
            self.take()
        self.assertFalse(list(self.vault.iterdir()))

    def test_catch_up_refuses_history_rewrite(self):
        with self.db.conn as c:
            c.execute("INSERT INTO issues VALUES(1,0,'z','first')")
        key=self.take()["anchor"]
        with self.db.conn as c:
            c.execute("UPDATE issues SET reason='changed'")
        with self.assertRaisesRegex(ValueError,"historical row changed"):
            self.take(previous=key)
        self.assertTrue(r.restore(self.vault,key,self.output).is_dir())
        self.assertEqual(len(list(self.vault.glob("*.json"))),1)

    def test_no_anchor_on_interrupted_publication_reuses_data(self):
        publish=r.publish
        def interrupt(stage,target,expected):
            if target.suffix==".json":
                raise InterruptedError
            publish(stage,target,expected)
        with patch.object(r,"publish",interrupt),self.assertRaises(InterruptedError):
            self.take()
        self.assertFalse(list(self.vault.glob("*.json")))
        self.assertTrue(list(self.vault.iterdir()))
        self.assertEqual(self.take()["new_bytes"],0)

    def test_bad_anchor_and_corruption_cannot_mark_success(self):
        name=self.take()["anchor"]
        with self.assertRaises(ValueError):
            r.restore(self.vault,"../"+name,self.output)
        doc=r.manifest(self.vault,name)
        obj=self.vault/doc["files"]["trades.sqlite"]["chunks"][0]
        obj.write_bytes(b"0"*obj.stat().st_size)
        with self.assertRaisesRegex(ValueError,"object digest"):
            r.restore(self.vault,name,self.output)
        self.assertFalse(list(self.output.rglob("VERIFIED.sha256")))
        with self.assertRaises(ValueError):
            self.take(previous=name)

    def test_forged_manifest_bad_paths(self):
        key=self.take()["anchor"]
        doc=r.manifest(self.vault,key)
        doc["files"]["../outside"]=doc["files"].pop("review.sqlite")
        data=r.encode(doc)
        other=sha256(data).hexdigest()
        (self.vault/(other+".json")).write_bytes(data)
        with self.assertRaises(ValueError):
            r.restore(self.vault,other,self.output)
        self.assertFalse(list(self.output.iterdir()))

    def test_overlapping_directories_and_concurrent_runner(self):
        with self.assertRaises(ValueError):
            r.take(self.root,self.root,START,T,receipts=self.receipts,lab=True)
        with self.assertRaises(ValueError):
            r.take(self.root,self.root/"depth",START,T,receipts=self.receipts,lab=True)
        with r.exclusive(self.vault),self.assertRaises(BlockingIOError):
            self.take()
        self.vault.chmod(0o755)
        with self.assertRaises(ValueError):
            self.take()

    def test_pending_card_never_restored_as_visible(self):
        with self.writers["review"] as c:
            c.execute("UPDATE cards SET visible=NULL")
        with self.assertRaisesRegex(ValueError,"unpublished"):
            self.take()

    def test_lost_ack_has_independent_anchor(self):
        sync=r.sync_dir
        def interrupted(d):
            if d==self.vault and list(self.vault.glob("*.json")):
                raise OSError("lost ack")
            sync(d)
        with patch.object(r,"sync_dir",interrupted),self.assertRaises(OSError):
            self.take()
        key=next(self.receipts.glob("*.intent")).stem
        with self.assertRaises(ValueError):
            r.recover(self.vault,self.receipts,key,previous="b"*64)
        self.assertEqual(r.recover(self.vault,self.receipts,key),key)
        self.assertEqual(self.take(previous=key)["previous"],key)

    def test_prior_unclean_shutdown_remains_unknown(self):
        with self.db.conn as c:
            c.execute("INSERT INTO runs VALUES(2,?,NULL,0)",(T+2000,))
        r2=self.take()
        self.assertEqual(r2["report"]["watermarks"]["previous_runs_without_stop"],[1])
        self.assertEqual(r2["report"]["grade"],"partial")

    def test_changed_source_and_forged_views(self):
        key=self.take()["anchor"]
        for k,bad in (("pages",0),("view_end_ms",1)):
            doc=r.manifest(self.vault,key)
            doc["views"]["review.sqlite"][k]=bad
            data=r.encode(doc)
            other=sha256(data).hexdigest()
            (self.vault/(other+".json")).write_bytes(data)
            with self.assertRaisesRegex(ValueError,"invalid backup view"):
                r.restore(self.vault,other,self.output)

    def test_contended_pages_give_up_then_resume(self):
        c=self.db.conn
        def changes():
            with c:
                c.execute("INSERT INTO issues(stamp,source,reason) VALUES(3,'busy','write')")
            return False
        with patch.object(r,"PAGES",1),self.assertRaises(TimeoutError):
            r.snapshot(self.root/"record.sqlite",self.output/"churn",changes,.05,lab=True)
        self.assertFalse(list(self.vault.glob("*.json")))
        self.assertTrue(self.take()["anchor"])

    def test_veto_clock_and_reanchoring(self):
        from monitor.retention_check import check_vetoes
        c=self.writers["trades"]
        c.execute("CREATE TABLE perp_exclusions(seq,id,kind,event_ms,received,conflict,confirmed,reanchored)")
        c.execute("INSERT INTO perp_exclusions VALUES(1,7,'NA',200,201,0,190,1)")
        self.assertEqual(check_vetoes(c,200)["reanchored"],1)
        for patch_sql in ("reanchored=73","reanchored=0","confirmed=300","kind='UNKNOWN'","conflict=23"):
            c.execute("SAVEPOINT bad")
            c.execute("UPDATE perp_exclusions SET "+patch_sql)
            with self.assertRaises(ValueError):
                check_vetoes(c,200)
            c.execute("ROLLBACK TO bad")
            c.execute("RELEASE bad")

    def test_reencoded_forgery_with_plausible_page_size(self):
        index=r.manifest(self.vault,self.take()["anchor"])
        index["views"]["review.sqlite"]["pages"]*=2
        data=r.encode(index)
        key=sha256(data).hexdigest()
        (self.vault/(key+".json")).write_bytes(data)
        with self.assertRaisesRegex(ValueError,"page layout"):
            r.restore(self.vault,key,self.output)

    def test_high_price_disagreement_with_matching_amounts(self):
        import json
        with self.writers["review"] as db:
            body=db.execute("SELECT payload FROM evidence WHERE channel='spot_bar'").fetchone()[0]
            page=json.loads(body)
            page["rows"][-1][2]="201"
            db.execute("UPDATE evidence SET payload=? WHERE channel='spot_bar'",(encode(page),))
        with self.assertRaisesRegex(ValueError,"trade price mismatch"):
            self.take()

    def test_wrong_window_or_missing_archive(self):
        with self.assertRaises(ValueError):
            r.take(self.root,self.vault,START+1,T,receipts=self.receipts,lab=True)
        with self.db.conn as c:
            c.execute("DELETE FROM files")
        with self.assertRaisesRegex(ValueError,"empty"):
            self.take()
