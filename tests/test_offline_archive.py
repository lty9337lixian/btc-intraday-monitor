"""Only private, closed fixture directories. No live databases or external service."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from monitor.depth import Archive
from monitor import offline_archive as a
from monitor.review_store import ReviewStore
from monitor.storage import DB
from monitor.tape import Tape
from tests.test_monitor import T,book,diff
from tests.test_tape import tick


class ArchiveFixture(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        folder=Path(tmp.name).resolve()
        self.root,self.vault,self.out=[folder/n for n in ("closed","vault","out")]
        self.vault.mkdir()
        self.out.mkdir()
        with closing(DB(self.root)) as db:
            with db.conn:
                db.conn.execute("INSERT INTO runs VALUES(1,?,?,0)",(T,T+5000))
            b=book()
            b.generation="123456abcdef"
            with closing(Archive(db)) as arc:
                arc.ingest(b,diff(),T)
        with closing(Tape(self.root,clock=lambda:T+2000)) as tape:
            tape.append("spot",[tick(i) for i in (1,2,5)],T+1000,"poll")
        ReviewStore(self.root).close()
        self.segment=next((self.root/"depth").iterdir())

    def execute(self,db,stmt):
        with closing(sqlite3.connect(self.root/db)) as c,c:
            c.execute(stmt)

    def test_roundtrip_no_unrelated_files_and_no_overwrite(self):
        (self.root/"unrelated").write_text("excluded")
        before=a.files(self.root)
        key=a.seal(self.root,self.vault)
        self.assertEqual(len(list(self.vault.iterdir())),5)
        self.assertEqual(a.seal(self.root,self.vault),key)
        first=a.restore(self.vault,key,self.out)
        second=a.restore(self.vault,key,self.out)
        self.assertNotEqual(first,second)
        for root in (first,second):
            self.assertEqual(before,a.files(root))
            self.assertEqual((root/"VERIFIED.sha256").read_text(),key)
            self.assertFalse((root/"unrelated").exists())
            self.assertEqual(a.inspect(root)["stats"]["trades"],3)
        self.assertEqual(a.files(self.root),before)

    def test_partial_copy_not_published_and_resumable(self):
        def fail(stage,dest,expected):
            if len(list(self.vault.glob("?"*64)))==1:
                raise InterruptedError
            publish(stage,dest,expected)
        publish=a.publish
        with patch.object(a,"publish",fail),self.assertRaises(InterruptedError):
            a.seal(self.root,self.vault)
        self.assertFalse(list(self.vault.glob("*.json")))
        obj=next(self.vault.iterdir())
        info=obj.stat()
        key=a.seal(self.root,self.vault)
        self.assertEqual(obj.stat().st_ino,info.st_ino)
        self.assertTrue(a.restore(self.vault,key,self.out).exists())

    def test_corrupt_object_and_manifest_rejected(self):
        key=a.seal(self.root,self.vault)
        desc=a.manifest(self.vault,key)["files"]["record.sqlite"]
        obj=self.vault/desc[1]
        obj.write_bytes(b"x"*desc[0])
        with self.assertRaises(ValueError):
            a.restore(self.vault,key,self.out)
        self.assertEqual(list(self.out.iterdir()),[])
        with self.assertRaises(ValueError):
            a.seal(self.root,self.vault)
        self.assertEqual(obj.read_bytes()[:1],b"x")
        (self.vault/(key+".json")).write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError,"manifest"):
            a.restore(self.vault,key,self.out)

    def test_unsafe_manifest_never_materializes_a_file(self):
        key=a.seal(self.root,self.vault)
        data=a.manifest(self.vault,key)
        data["files"]["../outside"]=data["files"]["trades.sqlite"]
        raw=a.encode(data)
        fake=sha256(raw).hexdigest()
        (self.vault/(fake+".json")).write_bytes(raw)
        with self.assertRaises(ValueError):
            a.restore(self.vault,fake,self.out)
        self.assertFalse(list(self.out.iterdir()))
        with self.assertRaises(ValueError):
            a.restore(self.vault,"../foo",self.out)

    def test_unmerged_open_or_busy_inputs(self):
        (self.root/"review.sqlite-wal").write_bytes(b"1")
        with self.assertRaisesRegex(ValueError,"unmerged"):
            a.seal(self.root,self.vault)
        (self.root/"review.sqlite-wal").write_bytes(b"")
        self.execute("record.sqlite","UPDATE runs SET stopped=NULL")
        with self.assertRaisesRegex(ValueError,"not closed"):
            a.seal(self.root,self.vault)

    def test_unregistered_and_tampered_segments(self):
        name=self.segment.with_name(f"{T+1}-000000000000.ndjson.gz")
        name.write_bytes(self.segment.read_bytes())
        with self.assertRaisesRegex(ValueError,"registry"):
            a.seal(self.root,self.vault)
        name.unlink()
        self.segment.write_bytes(b"123")
        with self.assertRaisesRegex(ValueError,"registry"):
            a.seal(self.root,self.vault)

    def test_trade_digest_is_checked_beyond_sqlite_integrity(self):
        self.execute("trades.sqlite","UPDATE blocks SET digest='bad'")
        with self.assertRaisesRegex(ValueError,"digest"):
            a.seal(self.root,self.vault)

    def test_symlinks_overlap_and_out_of_space(self):
        with self.assertRaises(ValueError):
            a.seal(self.root,self.root/"depth")
        with patch.object(a.shutil,"disk_usage",return_value=SimpleNamespace(free=0)):
            with self.assertRaisesRegex(ValueError,"space"):
                a.seal(self.root,self.vault)
        name=self.root/"review.sqlite"
        other=name.rename(self.root/"other")
        name.symlink_to(other)
        with self.assertRaises(ValueError):
            a.seal(self.root,self.vault)
        self.assertFalse(list(self.vault.iterdir()))

    def test_changed_source_during_copy_fails_closed(self):
        copy=a.checked_copy
        def change(src,dst,desc):
            copy(src,dst,desc)
            if src.name=="record.sqlite":
                self.execute("record.sqlite","UPDATE runs SET budget=1")
        with patch.object(a,"checked_copy",change),self.assertRaisesRegex(ValueError,"source changed"):
            a.seal(self.root,self.vault)
        self.assertFalse(list(self.vault.glob("*.json")))

    def test_incomplete_restore_not_verified(self):
        key=a.seal(self.root,self.vault)
        with patch.object(a,"inspect",return_value={}),self.assertRaisesRegex(ValueError,"mismatch"):
            a.restore(self.vault,key,self.out)
        self.assertFalse(list(self.out.rglob("VERIFIED.sha256")))

    def test_destination_alias_and_live_variants(self):
        alias=self.root.with_name("CLOSED")
        if alias.exists() and alias.samefile(self.root):
            with self.assertRaises(ValueError):
                a.seal(self.root,alias)
            with self.assertRaises(ValueError):
                a.separate(self.root,alias/"depth")
        live=self.out/"LIVE"
        live.mkdir()
        with self.assertRaises(ValueError):
            a.seal(self.root,live)

    def test_failed_directory_flush_leaves_no_marker(self):
        key=a.seal(self.root,self.vault)
        for n in (0,1,2,3):
            with patch.object(a,"sync_dir",side_effect=[None]*n+[OSError()]),self.assertRaises(OSError):
                a.restore(self.vault,key,self.out)
            self.assertFalse(list(self.out.rglob("VERIFIED.sha256")))

    def test_committed_batch_does_not_need_new_capacity(self):
        key=a.seal(self.root,self.vault)
        with patch.object(a.shutil,"disk_usage",return_value=SimpleNamespace(free=0)):
            self.assertEqual(a.seal(self.root,self.vault),key)

    def test_manifest_retry_must_retry_directory_flush(self):
        def flush(folder):
            if list(folder.glob("*.json")):
                raise OSError("cannot flush")
        with patch.object(a,"sync_dir",flush):
            for _ in range(2):
                with self.assertRaisesRegex(OSError,"cannot flush"):
                    a.seal(self.root,self.vault)
        key=a.seal(self.root,self.vault)
        self.assertTrue(a.restore(self.vault,key,self.out).exists())

    def test_hardlinked_copy_is_not_an_independent_archive(self):
        source=self.root/"record.sqlite"
        obj=self.vault/a.fingerprint(source)[1]
        obj.hardlink_to(source)
        with self.assertRaisesRegex(ValueError,"independent"):
            a.seal(self.root,self.vault)
        self.assertFalse(list(self.vault.glob("*.json")))

    def test_residue_of_interrupted_object_or_proof_can_be_retained(self):
        key=a.seal(self.root,self.vault)
        stage=self.vault/".staging-abcdefgh"
        stage.mkdir(mode=0o700)
        obj=self.vault/a.fingerprint(self.root/"record.sqlite")[1]
        (stage/"0").hardlink_to(obj)
        (stage/"manifest").hardlink_to(self.vault/(key+".json"))
        self.assertEqual(a.seal(self.root,self.vault),key)
        self.assertTrue(a.restore(self.vault,key,self.out).exists())
        self.assertEqual(len(list(stage.iterdir())),2)
        (self.out/"foreign").hardlink_to(obj)
        with self.assertRaisesRegex(ValueError,"independent"):
            a.seal(self.root,self.vault)
