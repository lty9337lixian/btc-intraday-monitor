import asyncio
import errno
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch, AsyncMock
from monitor import backfill, capture, run, reliability as rt
from monitor.depth import Archive
from monitor.storage import DB
from monitor.tape import number
from tests.test_monitor import book,diff,T


class Hardening(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.path=Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.db=DB(self.path)
        self.addCleanup(self.db.close)

    async def test_low_space_prevents_silent_exit(self):
        with patch("shutil.disk_usage",return_value=types.SimpleNamespace(free=5*1024**3)):
            with self.assertRaises(rt.LowSpace):
                rt.precheck(self.path,None)
            app=capture.Capture(self.db,object(),T,None)
            with self.assertRaises(rt.LowSpace):
                await asyncio.wait_for(app.sample(),timeout=1)
            self.assertEqual(self.db.conn.execute("SELECT reason FROM issues WHERE source='disk'").fetchone()[0],"low_space_stop")
        svc=(Path(__file__).resolve().parents[1]/"deploy/btc-intraday.service").read_text()
        self.assertIn("RestartPreventExitStatus=75",svc)

    async def test_port_busy_does_not_bypass_single_writer(self):
        old=os.umask(0o077)
        self.addCleanup(os.umask,old)
        with patch.object(run,"DATA",self.path),patch.object(run,"record",new_callable=AsyncMock) as rec, \
                patch.object(run.web.TCPSite,"start",new_callable=AsyncMock) as bind, \
                patch.object(run,"precheck"):
            bind.side_effect=OSError(errno.EADDRINUSE,"in use")
            await run.main(8769,None)
            rec.assert_awaited_once()
            rec.reset_mock()
            bind.side_effect=PermissionError(errno.EACCES,"forbidden")
            with self.assertRaises(PermissionError):await run.main(8769,None)
            rec.assert_not_awaited()

    def test_unsealed_segments_are_quarantined_and_idempotent(self):
        d=Archive(self.db)
        d.ingest(book(),diff(),T)
        d.close()
        raw=d.path.read_bytes()
        extra=d.dir/"old.ndjson.gz"
        extra.write_bytes(raw)
        truncated=d.dir/"short.ndjson.gz"
        truncated.write_bytes(raw[:-5])
        Archive(self.db)
        Archive(self.db)
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM depth_unsealed_v1").fetchone()[0],2)
        self.assertEqual(self.db.conn.execute("SELECT COUNT(*) FROM files").fetchone()[0],1)
        self.assertEqual(rt.inspect_sealed_copy(truncated),("broken_or_truncated",None))
        self.assertEqual(rt.inspect_sealed_copy(extra),("replayable_not_certified",1))
        self.assertEqual(extra.read_bytes(),raw)

    async def test_low_disk_check_survives_clock_reversal(self):
        app=capture.Capture(self.db,object(),T,None)
        step=0
        async def nap(delay):
            nonlocal step
            self.assertLessEqual(delay,1.1)
            step+=1
            self.assertLess(step,8)
        free=[types.SimpleNamespace(free=n*1024**3) for n in (7,5)]
        with patch.object(capture,"time",types.SimpleNamespace(monotonic_ns=lambda:step*10**9)), \
                patch.object(capture,"now_ms",side_effect=lambda:T+step*1000-(3600000 if step else 0)), \
                patch.object(capture.asyncio,"sleep",side_effect=nap),patch("shutil.disk_usage",side_effect=free):
            with self.assertRaises(rt.LowSpace):await app.sample()
        self.assertEqual(step,5)

    async def test_real_file_lock_with_port_in_use(self):
        import fcntl
        old=os.umask(0o077)
        self.addCleanup(os.umask,old)
        with (self.path/"capture.lock").open("a") as lock,patch.object(run,"DATA",self.path), \
                patch.object(run,"precheck"),patch.object(capture,"Public") as public, \
                patch.object(run.web.TCPSite,"start",new_callable=AsyncMock) as bind:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            bind.side_effect=OSError(errno.EADDRINUSE,"busy")
            with self.assertRaisesRegex(SystemExit,"已有采集进程"):await run.main(8769,None)
            public.assert_not_called()

    def test_symlink_folder_and_indexed_segment(self):
        link=self.path/"depth"
        dst=self.path/"other"
        dst.mkdir()
        link.symlink_to(dst)
        with self.assertRaises(ValueError):Archive(self.db)
        self.assertFalse(list(dst.iterdir()))
        link.unlink()
        link.mkdir()
        target=dst/"file"
        target.write_bytes(b"data")
        (link/"old.gz").symlink_to(target)
        with self.db.conn:self.db.conn.execute("INSERT INTO files VALUES('old.gz',4,'test')")
        with self.assertRaises(ValueError):Archive(self.db)

    def test_incomplete_and_corrupt_payloads(self):
        import gzip,json
        head={"schema":1,"checkpoint":book().snapshot()}
        x=self.path/"copy.gz"
        for ver,body in [(1,[]),(99,[[1,T,diff()]]),(1,[[1,T,None]]),(1,[[True,T,diff()]]),
                         (1,[[1,T,"x"*(2*1024**2)]])]:
            lines=[dict(head,schema=ver)]+body
            x.write_bytes(gzip.compress(b"".join((json.dumps(v)+"\n").encode() for v in lines)))
            self.assertEqual(rt.inspect_sealed_copy(x),("broken_or_truncated",None))

    def test_daily_quote_only(self):
        row=backfill.day_record(1,T,[b"1",b"45000",b"1",b"1.127652554E7",b"0",b"false"])
        self.assertEqual(row[4],"11276525.54")
        self.assertEqual(rt.daily_quote(b"2.1e-5"),"0.000021")
        with self.assertRaises(ValueError):number("1.127652554E7")
        for n in (b"-1e5",b"1e999999",b"1e99",b"0E2",b"1e2x",b"1.1.1e4",b"1e-35"):
            with self.assertRaises(ValueError):rt.daily_quote(n)
