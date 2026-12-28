"""No network, server, systemd calls or real data writes."""
import asyncio
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import aiohttp

from monitor.phase5g import build, launcher, probe, service, transport
from monitor.phase5g.guard import GiB, MiB, Paused, TRIGGER
from monitor.phase5g.ledger import DIRECTORY, Ledger, millis
from monitor.phase5g.replay import verify_session
from tests.test_phase5g_core import T, frame, snap, budget


class Files:
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.output = self.base/DIRECTORY
        self.output.mkdir(mode=0o700)
        self.live = self.base/"live"
        self.live.mkdir(mode=0o700)
        self.depth = self.live/"depth"
        self.depth.mkdir(mode=0o700)
        self.old = self.depth/f"{T}-123456789abc.ndjson.gz"
        self.old.write_bytes(b"placeholder-never-parsed")
        for k in ("record.sqlite", "record.sqlite-wal", "trades.sqlite", "review.sqlite"):
            (self.live/k).write_bytes(b"SYNTHETIC")
        self.uid = os.geteuid()
        self.device = self.output.stat().st_dev
        self.enterContext(patch.object(probe, "LIVE", self.live))


class Local(Files, unittest.TestCase):
    def test_measure_metadata_and_reject_alias(self):
        with patch("pathlib.Path.open", side_effect=AssertionError("no data reads")):
            self.assertEqual(probe.measure(self.depth, self.uid, self.device), self.old.stat().st_size)
        os.link(self.old, self.base/"link")
        with self.assertRaisesRegex(ValueError, "wrong_source_file"):
            probe.measure(self.depth, self.uid, self.device)

    def test_measure_rejects_wrong_layout_and_timeout(self):
        with self.assertRaises(ValueError):
            probe.measure(self.depth, self.uid+1, self.device)
        with patch.object(probe, "millis", side_effect=[0, 2001]), self.assertRaises(Paused):
            probe.measure(self.depth, self.uid, self.device)
        (self.depth/"unrelated").write_bytes(b"abc")
        with self.assertRaisesRegex(ValueError, "wrong_depth_name"):
            probe.measure(self.depth, self.uid, self.device)

    def test_low_frequency_standby_and_pressure(self):
        gate = probe.Probe(self.output)
        with (patch.object(probe, "alive"), patch.object(probe, "quiet", return_value=True) as quiet,
              patch.object(probe, "millis", return_value=10) as clock,
              patch.object(probe, "measure", return_value=TRIGGER-1) as measure,
              patch.object(gate, "primary") as primary):
            for t in (10, 600009):
                clock.return_value = t
                with self.assertRaisesRegex(Paused, "standby"):
                    gate(before_connect=True)
            self.assertEqual(measure.call_count, 1)
            primary.assert_not_called()
            quiet.return_value = False
            clock.return_value = 600010
            with self.assertRaisesRegex(Paused, "pressure"):
                gate(before_connect=True)
            self.assertEqual(measure.call_count, 1)

    def test_active_gate_and_stale_writer(self):
        gate = probe.Probe(self.output)
        space = SimpleNamespace(f_favail=9000, f_bavail=20*GiB//4096, f_frsize=4096)
        with (patch.object(probe, "alive") as active, patch.object(probe, "quiet", return_value=True),
              patch.object(probe, "millis", return_value=10) as clock,
              patch.object(probe, "measure", return_value=TRIGGER) as measure,
              patch("monitor.phase5g.probe.os.statvfs", return_value=space)):
            b = gate(before_connect=True)
            self.assertEqual((b.depth, b.trades, b.review), (TRIGGER,9,9))
            clock.return_value = 5009
            self.assertIs(gate(), b)
            self.assertEqual(active.call_count, 2)  # both sides of the initial measurement
            clock.return_value = 800010
            self.assertEqual(gate().checked_ms, 800010)
            self.assertEqual(measure.call_count, 1)
            os.utime(self.live/"record.sqlite-wal", (1,1))
            clock.return_value += 5000
            with self.assertRaisesRegex(Paused, "stale_primary"):
                gate()
            self.assertEqual(measure.call_count, 1)

    def test_psi_mem_available_and_invalid_samples(self):
        (self.base/"pressure").mkdir()
        for key in ("cpu", "io", "memory"):
            (self.base/"pressure"/key).write_text("some avg10=0.10 avg60=0.20\n")
        info = self.base/"meminfo"
        info.write_text("MemAvailable:   900000 kB\n")
        self.assertTrue(probe.quiet(self.base))
        info.write_text("MemAvailable:   200000 kB\n")
        self.assertFalse(probe.quiet(self.base))
        info.write_text("MemAvailable:   900000 kB\n")
        for bad in ("", "some avg10=nan avg60=0", "some avg10=2.00 avg60=1"):
            (self.base/"pressure/io").write_text(bad)
            self.assertFalse(probe.quiet(self.base))

    def test_linux_identity_preflight_without_new_output(self):
        release = self.base/"5a"
        release.mkdir()
        (self.base/"current").symlink_to(release)
        (release/"runtime").mkdir()
        (release/"runtime/live").symlink_to(self.live)
        self.enterContext(patch.object(probe, "alive"))
        (release/"SHA256SUMS").write_bytes(b"manifest")
        new = self.base/"nonexistent"
        with (patch.object(probe, "APP", self.base), patch.object(probe,"RELEASE",release),
              patch.object(probe,"PIN",hashlib.sha256(b"manifest").hexdigest()),
              patch.object(probe,"OUTPUT",new), patch.object(probe.sys,"platform","linux"),
              patch.object(probe.pwd, "getpwuid",return_value=SimpleNamespace(pw_name="btc-intraday")),
              patch.object(probe.os, "statvfs",return_value=SimpleNamespace(f_flag=os.ST_RDONLY)) as fs):
            if self.uid == 0:
                with self.assertRaisesRegex(ValueError,"wrong_service_identity"):
                    probe.deployment(preflight=True)
                return
            self.assertEqual(probe.deployment(preflight=True), self.live)
            self.assertFalse(new.exists())
            fs.return_value = SimpleNamespace(f_flag=0)
            with self.assertRaisesRegex(ValueError, "readonly_bind_or_uid"):
                probe.deployment(preflight=True)
            (release/"SHA256SUMS").write_bytes(b"other")
            with self.assertRaisesRegex(ValueError, "wrong_5a_manifest"):
                probe.deployment(preflight=True)

    def test_readonly_preflight_reports_standby_without_side_effects(self):
        before = {p:p.stat().st_mtime_ns for p in self.live.rglob("*")}
        with (patch.object(service, "deployment", return_value=self.live) as deployed,
              patch.object(service, "quiet", return_value=True),
              patch.object(service, "alive") as active,
              patch.object(service, "LIVE", self.live),
              patch("pathlib.Path.open", side_effect=AssertionError("data opened"))):
            result = service.preflight()
        deployed.assert_called_once_with(preflight=True)
        self.assertEqual(active.call_count, 2)
        self.assertFalse(result["handoff_verified"])
        self.assertEqual(result["old_depth_bytes"], self.old.stat().st_size)
        self.assertEqual(before, {p:p.stat().st_mtime_ns for p in self.live.rglob("*")})

    def test_candidate_excludes_capture_and_live_db(self):
        files = build.payload()
        self.assertEqual(len(files),14)
        for name in files:
            self.assertNotRegex(name,r"capture|storage|feed|sqlite|runtime|\.env")
        book = files["monitor/depth.py"]
        self.assertIn(b"class Book:", book)
        self.assertNotIn(b"class Archive:", book)
        self.assertNotIn(b".storage",book)
        self.assertNotIn(b".feed",book)
        for pre in (True, False):
            unit = build.unit(pre).decode()
            self.assertIn("BindReadOnlyPaths=/var/lib/private/btc-intraday/live:", unit)
            self.assertNotIn("Requires=",unit)
            self.assertNotIn("PartOf=",unit)
            self.assertNotIn("ExecStop=",unit)
            self.assertIn("ProtectSystem=strict",unit)
            self.assertIn("CPUQuota=8%",unit)
            self.assertIn("env -i",unit)
            self.assertEqual("PrivateNetwork=yes" in unit,pre)
            self.assertEqual("StateDirectory=" in unit,not pre)

    def test_isolated_manifest_verification_and_no_overwrite(self):
        with patch.object(build, "DEST", self.base):
            pin = build.build("candidate")
            path = self.base/"candidate"
            self.assertEqual(launcher.verify(path),pin)
            with self.assertRaises(FileExistsError):
                build.build("candidate")
            with self.assertRaises(ValueError):
                build.build("../elsewhere")
            args = [sys.executable, "-I", "-B", str(path/"launcher.py")]
            self.assertIn(pin,subprocess.check_output(args+["--verify-package"],text=True,cwd=path))
            self.assertIn("--preflight",subprocess.check_output(args+["--help"],text=True,cwd=path))
            (path/"monitor/depth.py").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError,"package_changed"):
                launcher.verify(path)

    def test_backoff(self):
        self.assertEqual([service.backoff(k,1)[1] for k in range(7)],
                         [60,120,240,480,900,900,900])
        self.assertEqual(service.backoff(4,300),(1,60))
        for status, retry, expected in ((418,"1",86400),(429,"x",900),(429,"3600",3600)):
            self.assertEqual(transport.Throttled(status,{"Retry-After":retry}).seconds,expected)


class Response:
    status = 200
    content_type = "application/json"
    content_length = None
    headers = {}
    def __init__(self, data):
        self.data = data
        self.content = self
    async def iter_chunked(self, n):
        for i in range(0,len(self.data),n):
            yield self.data[i:i+n]
    async def __aenter__(self):
        return self
    async def __aexit__(self, *_):
        pass


class Network(Files, unittest.IsolatedAsyncioTestCase):
    async def test_public_boundaries(self):
        for url in (transport.REST,transport.WS):
            args = SimpleNamespace(method="GET",url=url,headers={})
            await transport.check_request(None,None,args)
            for key in ("Authorization", "Cookie", "X-MBX-APIKEY", "Proxy-Authorization"):
                args.headers = {key:"blocked"}
                with self.assertRaises(ValueError):
                    await transport.check_request(None,None,args)
            args.headers = {}
            args.method = "POST"
            with self.assertRaises(ValueError):
                await transport.check_request(None,None,args)
            args.method = "GET"
            args.url = "https://invalid.example/"
            with self.assertRaises(ValueError):
                await transport.check_request(None,None,args)
        with self.assertRaises(ValueError):
            await transport.reject_redirect()

    async def test_snapshot_size_type_rate(self):
        api = Mock()
        out = Response(snap().encode())
        api.get.return_value = out
        self.assertEqual(await transport.snapshot(api), snap())
        api.get.assert_called_once_with(transport.REST,allow_redirects=False)
        out.data = b"x"*(transport.FRAME+1)
        with self.assertRaisesRegex(ValueError,"snapshot_limit"):
            await transport.snapshot(api)
        out.data = b"{}"
        out.content_type = "text/plain"
        with self.assertRaisesRegex(ValueError,"snapshot_response"):
            await transport.snapshot(api)
        out.status = 429
        out.headers = {"Retry-After":"1250"}
        with self.assertRaises(transport.Throttled) as rate:
            await transport.snapshot(api)
        self.assertEqual(rate.exception.seconds,1250)

    async def test_ordered_mock_traffic_and_shutdown(self):
        stop = asyncio.Event()
        events = asyncio.Queue()
        await events.put(SimpleNamespace(data=frame(),type=aiohttp.WSMsgType.TEXT))
        sock = SimpleNamespace(receive=events.get)
        api = Mock()
        api.get.return_value = Response(snap().encode())
        def write(out, kind, data):
            i = out.stream.seq
            out.push(kind, data, T+i, i)
            if kind == "snapshot":
                events.put_nowait(SimpleNamespace(data=frame(1),type=aiohttp.WSMsgType.TEXT))
            elif i:
                stop.set()
        with (patch.object(transport, "millis", return_value=0),
              patch.object(transport, "stamp", side_effect=write),
              Ledger(self.output,budget,lambda:0) as out):
            await asyncio.wait_for(transport.record(api,sock,out,stop),timeout=1)
        result = verify_session(list(self.output.glob("*.seal.json")))
        self.assertEqual((result["updates"],result["anchors"]),(2,1))
        api.get.assert_called_once()

    async def test_no_socket_on_standby_pressure_or_reserve(self):
        for reason in ("standby","pressure","reserve"):
            gate = Mock(side_effect=Paused(reason))
            stop = asyncio.Event()
            def finish(*args, **kwargs):
                stop.set()
            with (patch.object(service,"connect", new_callable=AsyncMock) as client,
                  patch.object(service,"progress",side_effect=finish)):
                self.assertEqual(await service.collect(self.output,gate,stop),0)
            client.assert_not_awaited()
            self.assertFalse(list(self.output.iterdir()))

    async def test_unbridged_socket_cannot_hide_throttling(self):
        stop = asyncio.Event()
        class Gate:
            depth = TRIGGER
            def __call__(self,**_):
                return budget(checked_ms=millis())
        async def fail(writer, _):
            writer.push("ws", frame(), T, 0)
            raise transport.Throttled(429,{"Retry-After":"1500"})
        log = []
        def progress(state,**info):
            log.append((state,info))
            if "retry_seconds" in info:
                stop.set()
        with (patch.object(service,"connect", side_effect=fail),
              patch.object(service,"progress", side_effect=progress)):
            self.assertEqual(await service.collect(self.output,Gate(),stop),0)
        self.assertIn(("public_rate_limit", {"retry_seconds":1500}),log)
        self.assertFalse(list(self.output.glob("*.seal.json")))


class Identity(Files, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.release = self.base/"original"
        (self.release/"runtime").mkdir(parents=True)
        self.source = self.release/"runtime/live"
        self.source.symlink_to(self.live)
        (self.base/"current").symlink_to(self.release)
        self.cgroup = self.base/"group"
        self.cgroup.mkdir()
        (self.cgroup/"cgroup.events").write_text("populated 1\nfrozen 0\n")
        self.pids = self.cgroup/"cgroup.procs"
        self.pids.write_text("912345\n")
        self.proc = self.base/"proc/912345"
        (self.proc/"fd").mkdir(parents=True)
        (self.proc/"cwd").symlink_to(self.release)
        (self.proc/"stat").write_text("912345 (python worker) S "+"0 "*18+"999 1 0\n")
        self.handle = self.proc/"fd/12"
        self.handle.symlink_to(self.live/"record.sqlite")
        self.enterContext(patch.object(probe,"PROC",self.base/"proc"))
        self.enterContext(patch.object(probe,"CGROUP",self.cgroup))
        self.enterContext(patch.object(probe,"APP",self.base))
        self.enterContext(patch.object(probe,"RELEASE",self.release))

    def make_gate(self):
        self.enterContext(patch.object(probe, "quiet", return_value=True))
        self.clock = self.enterContext(patch.object(probe,"millis", return_value=10))
        self.scans = self.enterContext(patch.object(probe,"measure", wraps=probe.measure))
        space = SimpleNamespace(f_favail=9000, f_bavail=14*GiB//4096, f_frsize=4096)
        self.enterContext(patch.object(probe.os, "statvfs", return_value=space))
        with self.old.open("ab") as f:
            f.truncate(8*GiB)  # sparse, synthetic file; no original archive touched
        gate = probe.Probe(self.output)
        initial = gate(before_connect=True)
        self.assertEqual((initial.depth,initial.free), (8*GiB,14*GiB))
        self.assertLess(initial.reserve,initial.free)
        self.assertGreater(budget(depth=1,trades=9,review=9).reserve,initial.free)
        self.assertEqual(self.scans.call_count,1)
        return gate

    def replace_directory(self):
        self.depth.rename(self.base/"previous-depth")
        self.depth.mkdir(mode=0o700)
        self.old.write_bytes(b"x")

    def assert_invalidated(self, gate, *, reconnect):
        with self.assertRaisesRegex(Paused,"source_changed"):
            gate(before_connect=reconnect)
        self.assertIsNone(gate.cached)
        self.assertIsNone(gate.depth)
        self.assertIsNone(gate.identity)
        self.assertIsNone(gate.depth_id)
        with self.assertRaisesRegex(Paused,"reconnect_required"):
            gate()
        self.assertEqual(self.scans.call_count,1)

    def test_active_depth_swap_invalidates_old_credit(self):
        gate = self.make_gate()
        self.replace_directory()
        self.clock.return_value = 800010
        self.assert_invalidated(gate,reconnect=False)
        with self.assertRaisesRegex(Paused,"standby"):
            gate(before_connect=True)
        self.assertEqual((self.scans.call_count,gate.depth), (2,1))

    def test_reconnect_depth_swap_and_primary_restart(self):
        gate = self.make_gate()
        self.replace_directory()
        (self.proc/"stat").write_text("912345 (python) S "+"0 "*18+"1000 1 0\n")
        self.clock.return_value = 61010
        self.assert_invalidated(gate,reconnect=True)
        with self.assertRaisesRegex(Paused,"standby"):
            gate(before_connect=True)
        self.assertEqual((self.scans.call_count,gate.depth), (2,1))

    def test_changed_db_without_directory_swap_forces_new_measurement(self):
        gate = self.make_gate()
        record = self.live/"record.sqlite"
        record.rename(self.base/"previous-db")
        record.write_bytes(b"new")
        self.clock.return_value = 61010
        self.assert_invalidated(gate,reconnect=True)
        self.assertEqual(gate(before_connect=True).depth,8*GiB)
        self.assertEqual(self.scans.call_count,2)

    def test_reconnect_inside_cache_window_cannot_bypass_directory_check(self):
        gate = self.make_gate()
        self.replace_directory()
        self.clock.return_value = 11
        self.assert_invalidated(gate,reconnect=True)
        with self.assertRaisesRegex(Paused,"standby"):
            gate(before_connect=True)

    def test_swap_during_measurement_invalidates_pending_result(self):
        gate = self.make_gate()
        def replace(*_):
            self.replace_directory()
            return 8*GiB
        self.scans.side_effect = replace
        self.clock.return_value = 600010
        with self.assertRaisesRegex(Paused,"source_changed"):
            gate(before_connect=True)
        self.assertIsNone(gate.cached)
        self.assertIsNone(gate.depth)
        self.assertIsNone(gate.identity)

    def test_mount_and_open_fd_binding(self):
        identity = probe.alive()
        self.assertEqual(identity[1],self.handle)
        self.assertEqual(identity[0][1],999)
        self.assertEqual(probe.alive(identity),identity)
        another = self.base/"another-live"
        another.mkdir(mode=0o700)
        self.source.rename(self.base/"old-link")
        self.source.symlink_to(another)
        with self.assertRaisesRegex(ValueError,"wrong_primary_bind"):
            probe.alive()

    def test_cgroup_population_without_pid_never_sufficient(self):
        for pids in ("", "912345\n912346\n"):
            self.pids.write_text(pids)
            with self.assertRaisesRegex(Paused,"primary_inactive"):
                probe.alive()

    def test_stale_fd_and_pid_reuse_rejected(self):
        original = probe.alive()
        (self.proc/"stat").write_text("912345 (python) S "+"0 "*18+"1000 1 0\n")
        with self.assertRaisesRegex(ValueError,"primary_instance_changed"):
            probe.alive(original)
        current = probe.alive()
        self.handle.rename(self.base/"old-handle")
        self.handle.symlink_to(self.live/"review.sqlite")
        with self.assertRaisesRegex(ValueError,"primary_database_changed"):
            probe.alive(current)
        with self.assertRaisesRegex(ValueError,"primary_database_not_open"):
            probe.alive()


class LaunchChecks(Files, unittest.TestCase):
    def setUp(self):
        super().setUp()
        with patch.object(build,"DEST",self.base):
            self.pin = build.build("test_release")
        self.path = self.base/"test_release"

    def test_extra_python_package_and_symlink_rejected(self):
        shadow = self.path/"monitor/phase5g/service"
        shadow.mkdir()
        (shadow/"__init__.py").write_text("# hidden")
        with self.assertRaisesRegex(ValueError,"unregistered_entry"):
            launcher.verify(self.path)
        shadow.rename(self.base/"not-in-package")
        shadow.symlink_to(self.base/"not-in-package")
        with self.assertRaisesRegex(ValueError,"unregistered_entry"):
            launcher.verify(self.path)

    def test_missing_manifest_items_and_changed_source_identity(self):
        import json
        manifest = self.path/"candidate.json"
        raw = json.loads(manifest.read_text())
        for field, bad in (("amount_sha256","a"*64), ("source_5a","b"*64),
                           ("files",{k:raw["files"][k] for k in
                                     ("launcher.py","monitor/phase5g/service.py")})):
            manifest.write_text(json.dumps(dict(raw,**{field:bad}),sort_keys=True,indent=2))
            with self.assertRaisesRegex(ValueError,"manifest_identity"):
                launcher.verify(self.path)

    def test_external_pin_required_for_installed_mode(self):
        with patch.object(launcher,"_readonly"):
            self.assertEqual(launcher.verify(self.path,self.pin), self.pin)
            with self.assertRaisesRegex(ValueError,"untrusted_manifest"):
                launcher.verify(self.path,"0"*64)
        with self.assertRaises(ValueError):
            launcher._readonly(self.path)

    def test_abbreviated_flags_and_direct_source_cli_never_dispatch(self):
        args = [sys.executable,"-I","-B",str(self.path/"launcher.py")]
        for flag in ("--c","--co","--col","--pre","--collect","--preflight"):
            status = subprocess.run(args+[flag],capture_output=True,timeout=5,check=False)
            self.assertEqual(status.returncode, 78 if flag in ("--collect","--preflight") else 2)
        with patch.object(service, "run",side_effect=AssertionError("dispatch")):
            with patch.object(sys,"argv",["launcher.py","--collect"]):
                self.assertEqual(service.main(),78)
