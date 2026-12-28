"""Backup/restore drills on a disposable fresh three-WAL fixture."""
import unittest
from tests import test_retention as old
from monitor.phase5e.restore_check import TABLES,verify_pair


class Restore(unittest.TestCase):
    def setUp(self):
        self.lab=old.Backup()
        self.addCleanup(self.lab.doCleanups)
        self.lab.setUp()
        self.c=self.lab.db.conn
        with self.c:
            for name,definition in TABLES.items():
                self.c.execute("CREATE TABLE "+name+"("+definition+")")
            self.c.execute("INSERT INTO clock_probes_v1 VALUES(1,10,100,4,4,3,'good',NULL,0,150100)")
            self.c.execute("INSERT INTO depth_unsealed_v1 VALUES('b.gz',24,'unverified_after_restart')")
        self.before=self.lab.take()["anchor"]

    def after(self):
        return self.lab.take(previous=self.before)["anchor"]

    def test_recover_private_copy_and_preserve_partial_grade(self):
        with self.c:
            self.c.execute("INSERT INTO clock_probes_v1 VALUES(2,10,201,5,5,0,'good',NULL,0,150201)")
            self.c.execute("INSERT INTO depth_unsealed_v1 VALUES('a.gz',35,'unverified_after_restart')")
        tip=self.after()
        x=verify_pair(self.lab.vault,self.before,tip)
        self.assertEqual(x["grades"],["partial","partial"])
        self.assertEqual(x["diagnostics"],{k:{"unchanged":1,"added":1} for k in TABLES})
        with self.assertRaisesRegex(ValueError,"not consecutive"):
            verify_pair(self.lab.vault,tip,self.before)

    def test_reject_rewriting_history_even_if_old_vault_accepts_it(self):
        with self.c:self.c.execute("UPDATE clock_probes_v1 SET offset=4 WHERE id=1")
        with self.assertRaisesRegex(ValueError,"rewritten"):
            verify_pair(self.lab.vault,self.before,self.after())

    def test_reject_missing_orphan(self):
        with self.c:self.c.execute("DELETE FROM depth_unsealed_v1")
        with self.assertRaisesRegex(ValueError,"rewritten"):
            verify_pair(self.lab.vault,self.before,self.after())

    def test_reject_active_or_shared_vault(self):
        from monitor.retention import exclusive
        tip=self.after()
        root=self.lab.vault
        with exclusive(root),self.assertRaises(BlockingIOError):
            verify_pair(root,self.before,tip)
        root.chmod(0o755)
        try:
            with self.assertRaisesRegex(ValueError,"private storage"):
                verify_pair(root,self.before,tip)
        finally:
            root.chmod(0o700)

    def test_reject_column_constraint_change(self):
        with self.c:
            self.c.execute("ALTER TABLE depth_unsealed_v1 RENAME TO prior")
            self.c.execute("CREATE TABLE depth_unsealed_v1(name TEXT PRIMARY KEY,"
                           "length INTEGER NOT NULL DEFAULT 0,state TEXT)")
            self.c.execute("INSERT INTO depth_unsealed_v1 SELECT * FROM prior")
        with self.assertRaisesRegex(ValueError,"missing or changed"):
            verify_pair(self.lab.vault,self.before,self.after())

    def test_reject_new_probe_with_only_id(self):
        with self.c:self.c.execute("INSERT INTO clock_probes_v1(id) VALUES(2)")
        with self.assertRaisesRegex(ValueError,"invalid clock probe"):
            verify_pair(self.lab.vault,self.before,self.after())

    def test_reject_new_unsealed_with_only_name(self):
        with self.c:self.c.execute("INSERT INTO depth_unsealed_v1(name) VALUES('c.gz')")
        with self.assertRaisesRegex(ValueError,"invalid unsealed record"):
            verify_pair(self.lab.vault,self.before,self.after())

    def test_held_timeout_and_corrupt_sample_keep_diagnostics(self):
        with self.c:
            self.c.execute("INSERT INTO clock_probes_v1 VALUES"
                           "(2,10,301,8,8,NULL,'unreachable','TimeoutError',1,150100),"
                           "(3,10,302,8,8,NULL,'invalid','ContentTypeError',0,0)")
        result=verify_pair(self.lab.vault,self.before,self.after())
        self.assertEqual(result["diagnostics"]["clock_probes_v1"],{"unchanged":1,"added":2})

    def test_reject_missing_schema(self):
        with self.c:self.c.execute("DROP TABLE clock_probes_v1")
        with self.assertRaisesRegex(ValueError,"missing or changed"):
            verify_pair(self.lab.vault,self.before,self.after())
