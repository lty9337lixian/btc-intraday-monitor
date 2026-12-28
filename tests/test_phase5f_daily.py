from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from monitor.phase5f import daily,cold,wire


class Daily(unittest.TestCase):
    def setUp(self):
        d=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.store=cold.Store(d/"store")
        self.at=(1_800_000_000_000//daily.DAY)*daily.DAY
        self.blob=b"z"*100
        self.rows=[["1797228300428-8cb48a187095.ndjson.gz",100,wire.digest(self.blob)]]
        self.store.save(self.rows[0][2],self.blob)
        self.fail=False
        self.calls=[]
        self.enterContext(patch.object(daily,"database_run",self.new))
        self.enterContext(patch.object(daily,"latest",self.latest))
        self.enterContext(patch.object(daily,"raw",self.raw))
        self.enterContext(patch.object(daily.secondary,"pull",return_value={"state":"not_installed"}))
        self.enterContext(patch("builtins.print"))

    def new(self,store):
        self.calls.append("db")
        return dict(anchor=store.commit(dict(kind="db",at=self.at,release=cold.PIN,
                    prior=store.history("db")[0],proof="test")))

    def latest(self,store,consumer):
        self.calls.append("daily")
        return dict(anchor=store.history("db")[0],result=(dict(asof=self.at,latest="test",
                         cards=4,missing=2,added=1),self.rows))

    def raw(self,store):
        self.calls.append("raw")
        if self.fail:raise IOError("test")
        return dict(anchor=store.commit(dict(kind="raw",at=self.at,release=cold.PIN,
                    prior=store.history("raw")[0],proof="sealed_bytes_only",rows=self.rows,unregistered=[])))

    def test_retry_does_not_repeat_database_or_skip_days(self):
        self.fail=True
        with self.assertRaises(IOError):daily.run(self.store,self.at)
        self.fail=False
        daily.run(self.store,self.at)
        self.assertEqual(self.calls,["db","raw","daily","raw","daily"])
        self.assertEqual(daily.run(self.store,self.at)["state"],"already_done")
        self.at+=4*daily.DAY
        daily.run(self.store,self.at)
        self.assertEqual(self.calls.count("db"),2)
        self.assertEqual(daily.status(self.store)["last"]["state"],"completed")

    def test_failure_isolation_and_retry(self):
        with patch.object(daily,"latest",side_effect=ValueError("unavailable")), self.assertRaises(ValueError):
            daily.run(self.store,self.at)
        self.assertEqual(self.calls,["db","raw"])
        self.assertIsNone(daily.completed(self.store,daily.cycle(self.at)))
        self.assertEqual(daily.run(self.store,self.at)["state"],"completed")
        self.assertEqual(self.calls,["db","raw","daily"])
        self.at+=daily.DAY
        with patch.object(daily,"database_run",side_effect=IOError()),self.assertRaises(IOError):
            daily.run(self.store,self.at)
        self.assertEqual(self.calls[-1],"raw")
        self.fail=True
        self.at+=daily.DAY
        with patch.object(daily.secondary,"pull") as other,self.assertRaises(IOError):
            daily.run(self.store,self.at)
        other.assert_called_once()
        self.assertEqual(self.calls[-1],"daily")

    def test_completed_anchored_and_stable_order(self):
        with patch.object(daily,"timestamp",return_value=self.at):
            daily.run(self.store,self.at)
        self.assertEqual(daily.status(self.store)["last"]["state"],"completed")
        self.raw(self.store)
        self.assertEqual(daily.run(self.store,self.at)["state"],"already_done")
        p=next((self.store.root/"complete").glob("*.json"))
        p.write_bytes(p.read_bytes().replace(b"test",b"oops"))
        with self.assertRaises(ValueError):daily.run(self.store,self.at)

    def test_reused_data_gets_rehashed(self):
        with patch.object(daily,"latest",side_effect=ValueError()),self.assertRaises(ValueError):
            daily.run(self.store,self.at)
        self.store.object(self.rows[0][2]).write_bytes(b"x"*100)
        with self.assertRaisesRegex(ValueError,"bad object"):daily.run(self.store,self.at)
        self.assertIsNone(daily.completed(self.store,daily.cycle(self.at)))

    def test_pure_status(self):
        root=self.store.root/"no_receipts"
        self.assertEqual(daily.status(cold.Store(root,readonly=True)),dict(last=None,backups=[]))
        self.assertIn("还没有",daily.describe(cold.Store(root,readonly=True)))
        self.assertFalse(root.exists())
        daily.run(self.store,self.at)
        message=daily.describe(cold.Store(self.store.root,readonly=True))
        self.assertIn("本轮已完成",message)
        self.assertIn("已封口 1 段",message)

    def test_time_and_launch(self):
        turn=self.at-8*daily.HOUR+daily.WINDOW
        self.assertEqual(daily.cycle(turn)-daily.cycle(turn-1),1)
        spec=daily.plan()
        self.assertTrue(spec["RunAtLoad"])
        self.assertEqual(spec["StartInterval"],3600)
        self.assertEqual(spec["ProgramArguments"][-1],"--auto")

    def test_inventory_and_concurrency(self):
        with self.assertRaises(ValueError):daily.ensure_registry(self.rows,{"rows":[]})
        with self.store.lock("daily"),self.assertRaises(BlockingIOError):
            daily.run(self.store,self.at)
        self.assertFalse(self.calls)
