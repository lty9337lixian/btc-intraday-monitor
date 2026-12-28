"""Offline 5F -> 6C contract. The historical files are COPIES, with a simulated day and writer."""
from contextlib import contextmanager
from pathlib import Path
import io
import shutil
import tempfile
import unittest
from unittest.mock import patch
from monitor import phase6c
from monitor.phase6c.store import DAY, M, private_dir
from monitor.phase6c.facts import Archive
from monitor.phase5f import daily,cold,db,remote,snap,secondary,wire,recover
from tests import test_phase5f_db as lab
from tests.test_phase6c_facts import insert,END


class Flow(unittest.TestCase):
    def setUp(self):
        self.b=b=lab.Backup("test_round_trip_reuse_and_changed_history")
        self.addCleanup(b.doCleanups)
        b.setUp()
        self.store=b.store
        self.output=Path(self.enterContext(tempfile.TemporaryDirectory(dir=private_dir(phase6c.HOME))))/"viewer"
        src=Path(__file__).resolve().parents[1]/"runtime/phase5b/field01/depth"
        shutil.copytree(src,b.data/"depth")
        self.enterContext(patch.object(remote,"millis",lambda:b.tick))
        self.enterContext(patch.object(cold,"timestamp",lambda:b.tick))
        self.enterContext(patch.object(daily,"timestamp",lambda:b.tick))
        self.enterContext(patch.object(db,"channel",self.transfer))
        self.enterContext(patch.object(cold,"channel",self.transfer))
        self.enterContext(patch.object(secondary,"channel",self.transfer))
        publish=phase6c.publish
        self.enterContext(patch.object(phase6c,"publish",lambda folder,stamp:
                                       publish(folder,stamp,directory=self.output)))
        self.enterContext(patch("builtins.print"))
        self.sent=[]
        self.advance(0)

    def advance(self,day):
        self.b.tick=END+day*DAY+95*M+23000
        with self.b.writers["review.sqlite"] as v:
            insert(v,self.b.tick-23000,unknown=True)
        with self.b.writers["record.sqlite"] as c:
            c.execute("INSERT INTO seconds VALUES(?,0,?)",(self.b.tick-1000,'{"reason":"fixture"}'))

    @contextmanager
    def transfer(self,kind,skip):
        self.sent.append(kind)
        stream=io.BytesIO()
        if kind=="db":snap.send_db(stream,self.b.data,skip,self.b.guard,self.b.parent)
        elif kind=="raw":remote.send_raw(stream,self.b.data,skip,self.b.guard)
        elif kind=="continuation":wire.head(stream,{"absent":True})
        else:raise AssertionError(kind)
        stream.seek(0)
        yield stream
        self.assertEqual(stream.read(),b"")

    def test_end_to_end_from_wire_to_closed_day(self):
        first=daily.run(self.store,self.b.tick)
        self.assertEqual(first["state"],"completed")
        self.assertEqual(first["sealed"],2)
        self.assertEqual(first["latest"],"2026-12-14")
        view=Archive(self.output)
        self.assertEqual(view.review()["shown"],3)
        self.assertEqual(view.status()["missing"],606)
        self.assertEqual(daily.run(self.store,self.b.tick)["state"],"already_done")
        self.assertEqual(self.sent,["db","raw","continuation"])
        self.advance(3)
        later=daily.run(self.store,self.b.tick)
        self.assertEqual(later["latest"],"2026-12-17")
        self.assertEqual(view.review("2026-12-16")["shown"],0)
        self.assertEqual(view.review("2026-12-14")["shown"],3)
        self.assertEqual(recover.materialize(self.store,first["db"],later["raw"])["registry_files"],2)

    def test_near_full_does_not_certify_three_or_block_new_review(self):
        stable=snap.stable
        def limited(src,*args):
            if src.name=="trades.sqlite":raise snap.WriterReserve()
            return stable(src,*args)
        with patch.object(snap,"stable",limited):
            first=daily.run(self.store,self.b.tick)
        self.assertEqual(first["state"],"partial")
        self.assertEqual(first["deferred"],"trades.sqlite")
        self.assertNotIn("db",first)
        with self.assertRaisesRegex(ValueError,"missing receipt"):
            recover.materialize(self.store,first["pair"],first["raw"])
        pair=recover.materialize(self.store,first["pair"],first["raw"],kind="pair",persist=True)
        self.assertNotIn("db",pair)
        self.assertFalse(pair["trades_included"])
        self.assertFalse((Path(pair["path"])/"trades.sqlite").exists())
        self.assertEqual(pair["deferred"],"trades.sqlite")
        self.assertIsNone(daily.completed(self.store,daily.cycle(self.b.tick)))
        self.assertEqual(daily.run(self.store,self.b.tick)["state"],"partial")
        self.assertEqual(Archive(self.output).review()["shown"],3)
        self.advance(1)
        self.assertEqual(daily.run(self.store,self.b.tick)["state"],"completed")
        self.assertEqual(Archive(self.output).status()["latest"],"2026-12-15")
