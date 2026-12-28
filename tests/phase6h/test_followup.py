import gzip
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from contextlib import ExitStack
from monitor.phase6h import followup as f


class Calendar(unittest.TestCase):
    def setUp(self):
        self.a=f.calendar()[0]
        self.t=self.a["ms"]
        self.stack=ExitStack()
        self.addCleanup(self.stack.close)
        tmp=self.stack.enter_context(TemporaryDirectory())
        self.root=Path(tmp).resolve()/"agenda"
        self.stack.enter_context(patch.object(f,"ROOT",self.root))
        self.stack.enter_context(patch.object(f.c.capture,"now_ms",return_value=self.t))
        self.stack.enter_context(patch.object(f.c,"legacy",return_value={}))

    def test_exact_positions(self):
        plan=f.calendar()
        self.assertEqual(len({x["ms"] for x in plan}),9)
        self.assertEqual([x["session"] for x in plan],["asia","europe","us"]*3)
        self.assertEqual([x["bj"][-5:] for x in plan],["10:00","17:00","22:00"]*3)
        self.assertEqual(f.status(self.t-1)[0]["status"],"upcoming")
        self.assertEqual(f.status(self.t)[0]["status"],"open")
        self.assertEqual(f.status(self.t+59999)[0]["status"],"open")
        self.assertEqual(f.status(self.t+60000)[0]["status"],"missed")
        self.assertFalse(self.root.exists())

    def test_out_of_time_foreign_or_reused(self):
        for now in [self.t-1,self.t+60000,True]:
            self.assertRaises(ValueError,f.stamp,self.a,now)
        for a in [f.calendar()[1],dict(self.a,id=True),dict(self.a,ms=self.t+60)]:
            self.assertRaises(ValueError,f.reserve,a)
        self.assertFalse(self.root.exists())
        d=f.reserve(self.a)
        self.assertTrue((d/"opening").is_file())
        self.assertRaises(ValueError,f.reserve,self.a)
        self.assertEqual(f.status(self.t+86400000)[0]["status"],"incomplete")

    def test_partial_or_modified_closed(self):
        d=f.reserve(self.a)
        a=(d/"opening").read_bytes()
        raw=gzip.compress(f.encoded([self.t,"attempt",1])+f.encoded([self.t+50,"end","timeout"]))
        r=f.decode(self.a,a,raw)
        (d/"messages.gz").write_bytes(raw)
        self.assertEqual(f.status(self.t+500)[0]["status"],"incomplete")
        (d/"closed.json").write_bytes(f.encoded(r))
        self.assertEqual(f.status(self.t+500)[0]["status"],"capture_failed")
        self.assertRaises(ValueError,f.decode,f.calendar()[1],a,raw)
        (d/"closed.json").write_bytes(f.encoded(dict(r,detail={"status":"ok"})))
        self.assertRaises(ValueError,f.status,self.t+500)

    def test_interruption_at_opening_or_foreign_input(self):
        self.root.mkdir()
        (self.root/"1").symlink_to(self.root.parent)
        self.assertRaises(ValueError,f.reserve,self.a)
        self.assertRaises(ValueError,f.status,self.t)
        (self.root/"not-in-plan").mkdir()
        self.assertRaises(ValueError,f.status,self.t)

    def test_attempt_misses_minute(self):
        receipt=f.encoded(f.stamp(self.a,self.t+59000))
        raw=gzip.compress(f.encoded([self.t+60000,"attempt",1])+f.encoded([self.t+60010,"end","timeout"]))
        self.assertRaises(ValueError,f.decode,self.a,receipt,raw)
