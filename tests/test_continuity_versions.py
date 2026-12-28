"""Exercise the independent local restore and upgrade shape on an isolated historic fixture."""
from contextlib import ExitStack,closing
import sqlite3
from dataclasses import replace
from types import SimpleNamespace
import unittest
from . import test_phase5f_db as lab
from monitor.phase5f import db,integration,version_lab as v
from monitor.phase5e import reliability


class Versions(unittest.TestCase):
    def setUp(self):
        self.assertEqual(integration.manifest()["fingerprint"],v.EXPERIMENT)
        code=integration.model()["monitor/clock_guard.py"]
        env={"__package__":"monitor"}
        exec(compile(code,"clock_guard.py","exec"),env)
        self.clock_guard=SimpleNamespace(**env)
        self.b=lab.Backup()
        self.b.setUp()
        self.addCleanup(self.b.doCleanups)
        self.c=self.b.writers['record.sqlite']
        self.stack=self.enterContext(ExitStack())

    def restore(self,i):
        key,_=self.b.capture()
        _,doc=self.b.store.history("db",key)
        folder,_=self.stack.enter_context(db.restored(self.b.store,doc))
        return v.bind(self.b.store,folder,i,key)

    def upgrade(self,i):
        clock_guard=self.clock_guard
        fixed=SimpleNamespace(conn=self.c,issue=lambda *a:None,put_status=lambda *a:None)
        folder=self.b.parent/"diagnostic_lab"
        folder.mkdir(exist_ok=True)
        (folder/(str(i)+".gz")).write_bytes(b"unverified")
        reliability.inventory(fixed,folder)
        model=SimpleNamespace(db=fixed,start=self.b.tick-10000,clock_sample={})
        clock_guard.apply_probe(model,clock_guard.judge(self.b.tick-2,self.b.tick,2,self.b.tick-1),i)

    def test_upgrade_twice_then_rollback(self):
        src=self.restore(0)
        with self.assertRaisesRegex(ValueError,"schema"):v.inspect(src.folder,*v.STAGES[1])
        for i in (1,2,3):
            if i<3:self.upgrade(i)
            else:
                with self.c:
                    self.c.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",
                                   (self.b.tick,"simulation","5A resumed"))
            dst=self.restore(i)
            self.assertEqual(v.transition(self.b.store,src,dst),{k:min(i,2) for k in v.DIAGNOSTICS})
            with self.assertRaisesRegex(ValueError,"unrecognised"):v.inspect(dst.folder,v.STAGES[i][0],"0"*64)
            with self.assertRaises(ValueError):v.transition(self.b.store,src,replace(src,index=i))
            with self.assertRaises(ValueError):
                v.transition(self.b.store,src,v.bind(self.b.store,src.folder,i,src.key))
            src=dst

    def test_reject_modified_diagnostic_and_wrong_shape(self):
        self.upgrade(1)
        src=self.restore(1)
        self.upgrade(2)
        dst=self.restore(2)
        with closing(sqlite3.connect(dst.folder/"record.sqlite")) as c, c:
            c.execute("UPDATE clock_probes_v1 SET offset=900 WHERE id=2")
        with self.assertRaisesRegex(ValueError,"swapped"):v.transition(self.b.store,src,dst)
        with closing(sqlite3.connect(dst.folder/"record.sqlite")) as c, c:
            c.execute("ALTER TABLE clock_probes_v1 ADD COLUMN other TEXT")
        with self.assertRaisesRegex(ValueError,"changed diagnostics"):v.inspect(dst.folder,*v.STAGES[2])

    def test_signed_newer_rewrite_of_old_diagnostic(self):
        self.upgrade(1)
        src=self.restore(1)
        self.upgrade(2)
        with self.c:
            self.c.execute("UPDATE clock_probes_v1 SET offset=900 WHERE id=1")
        dst=self.restore(2)
        with self.assertRaisesRegex(ValueError,"lost or changed"):v.transition(self.b.store,src,dst)
