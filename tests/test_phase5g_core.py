"""No sockets. All mutating cases use dedicated temporary roots and synthetic inputs."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from monitor.phase5g.guard import BURST, CAP, FIXED, GiB, MiB, TRIGGER, Budget, Paused
from monitor.phase5g.ledger import DIRECTORY, Ledger, canonical, decode_seal, seal_name
from monitor.phase5g.replay import verify_session
from monitor.phase5g.sequence import Sequence

T = 1798155959697


def frame(i=0, **extra):
    return canonical(dict(dict(e="depthUpdate", E=T+i, T=T+i-1, s="BTCUSDT", st=1,
                               U=99+2*i, u=100+2*i, pu=98+2*i,
                               b=[["100", "2"]], a=[["101", "3"]]), **extra)).decode()


def snap(i=0, **extra):
    return canonical(dict(dict(lastUpdateId=100+2*i, E=T+i, T=T+i-1,
                               bids=[["100", "2"], ["99", "1"]],
                               asks=[["101", "3"], ["102", "1"]]), **extra)).decode()


def budget(**changes):
    return Budget(**dict(dict(depth=TRIGGER, trades=GiB, review=0, free=20*GiB,
                              checked_ms=0, quiet=True), **changes))


def begin(writer):
    writer.push("ws", frame(), T, 0)
    writer.push("snapshot", snap(), T+1, 1)


class Core(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()/DIRECTORY
        self.root.mkdir(mode=0o700)
        self.now = 0
        self.b = budget()

    def writer(self, root=None):
        return Ledger(root or self.root, lambda:self.b, lambda:self.now)

    def receipts(self):
        return sorted(self.root.glob("*.seal.json"))

    def make(self):
        with self.writer() as writer:
            begin(writer)
            writer.push("ws", frame(1), T+2, 2)
            writer.seal()
            writer.push("ws", frame(2), T+3, 3)
        return self.receipts()

    def test_credit_reserves_and_boundaries(self):
        b = self.b
        self.assertEqual(b.reserve, FIXED + GiB//2 + 3*GiB + GiB)
        self.assertEqual(budget(depth=9*GiB, trades=5*GiB, review=2*GiB).reserve, FIXED)
        for params, at, spent in [({"depth":TRIGGER-1}, 0, 0), ({"quiet":False}, 0, 0),
                                   ({"free":b.reserve+BURST}, 0, 0), ({}, 15001, 0),
                                   ({}, -1, 0), ({}, 0, BURST+1)]:
            with self.assertRaises(Paused):
                budget(**params).check(at, spent)
        budget(free=b.reserve+BURST+1).check(15000, BURST)
        for invalid in (None, -1, 1.2, True):
            with self.assertRaises(ValueError):
                budget(review=invalid)

    def test_decline_before_creating(self):
        self.b = budget(depth=TRIGGER-1)
        with self.assertRaisesRegex(Paused, "standby"), self.writer():
            self.fail()
        self.assertFalse(list(self.root.iterdir()))

    def test_lock_and_unsafe_directories(self):
        with self.writer(), self.assertRaises(BlockingIOError), self.writer():
            self.fail()
        sibling = self.root.parent/"depth"
        sibling.mkdir(mode=0o700)
        with self.assertRaises(ValueError), self.writer(sibling):
            self.fail()
        tmp = self.root.parent/"alias"
        tmp.symlink_to(self.root.parent, target_is_directory=True)
        with self.assertRaises(ValueError), self.writer(tmp/DIRECTORY):
            self.fail()
        self.root.chmod(0o755)
        with self.assertRaises(ValueError), self.writer():
            self.fail()

    def test_refuse_alias_and_unknown_files(self):
        private = self.root.parent/"private"
        private.write_bytes(b"untouched")
        (self.root/f"{T}-{'f'*32}-000001.ndjson.gz").symlink_to(private)
        with self.assertRaises(ValueError), self.writer():
            self.fail()
        self.assertEqual(private.read_bytes(), b"untouched")

    def test_previous_unsealed_counts_toward_cap(self):
        orphan = self.root/f"{T}-{'f'*32}-000001.ndjson.gz"
        with orphan.open("xb") as f:
            orphan.chmod(0o600)
            f.truncate(CAP)
        with self.assertRaisesRegex(Paused, "continuation_cap"), self.writer():
            self.fail()
        self.assertEqual(orphan.stat().st_size, CAP)

    def test_real_gzip_receipts_and_verification(self):
        receipts = self.make()
        captured = []
        report = verify_session(receipts, on_record=lambda *args:captured.append(args))
        self.assertEqual((report["updates"], report["parts"], report["snapshots"]), (3, 2, 1))
        self.assertIsNone(report["complete"])
        self.assertIsNone(report["coverage"])
        self.assertEqual(report["boundary"], "unverified")
        self.assertEqual([x[-1] for x in captured], [frame(), snap(), frame(1), frame(2)])
        self.assertEqual(report["last_seal"], hashlib.sha256(receipts[-1].read_bytes()).hexdigest())
        for bad in ([], receipts[1:], receipts[::-1], receipts+receipts[-1:]):
            with self.assertRaises(ValueError):
                verify_session(bad)

    def test_unsealed_crash_and_restart(self):
        with self.assertRaises(ValueError), self.writer() as writer:
            begin(writer)
            writer.push("ws", frame(4), T+4, 4)
        self.assertFalse(self.receipts())
        old = {p:p.read_bytes() for p in self.root.iterdir()}
        self.assertTrue(old)
        with self.writer() as writer:
            begin(writer)
        self.assertEqual(old, {p:p.read_bytes() for p in old})
        self.assertEqual(verify_session(self.receipts())["parts"], 1)

    def test_restart_distinct_even_same_timestamp(self):
        for _ in range(2):
            with self.writer() as writer:
                begin(writer)
        first, second = self.receipts()
        self.assertNotEqual(verify_session([first])["session"], verify_session([second])["session"])
        with self.assertRaises(ValueError):
            verify_session(self.receipts())

    def test_safety_on_partial_or_no_bridge(self):
        with self.assertRaisesRegex(ValueError, "unconfirmed_anchor"), self.writer() as writer:
            writer.push("ws", frame(), T, 0)
            writer.push("snapshot", snap(1), T+1, 1)
        self.assertFalse(self.receipts())

    def test_duplicate_preserved_exactly(self):
        with self.writer() as writer:
            begin(writer)
            writer.push("ws", frame(), T+2, 2)
            writer.push("ws", frame(1), T+3, 3)
        self.assertEqual(verify_session(self.receipts())["updates"], 3)

    def test_snapshot_before_and_after_update(self):
        with self.writer() as writer:
            writer.push("ws", frame(), T, 0)
            writer.push("snapshot", snap(1), T+1, 1)
            writer.push("ws", frame(1), T+2, 2)
            writer.push("ws", frame(2), T+3, 3)
            writer.push("ws", frame(3), T+4, 4)
            writer.push("snapshot", snap(2), T+5, 5)
        report = verify_session(self.receipts())
        self.assertEqual((report["anchors"], report["parts"]), (2, 2))

    def test_corrupt_data_and_wrong_receipt(self):
        first, _ = self.make()
        note = decode_seal(first.name, first.read_bytes())
        path = self.root/note["name"]
        self.assertEqual(seal_name(path.name), first.name)
        for k,v in (("name","../something"), ("updates", True), ("previous","a"*64),
                    ("session","a"*32), ("boundary","gapless"), ("unexpected",1),
                    ("last_ms", T-1), ("part",0), ("length",16*MiB+1)):
            with self.assertRaises(ValueError):
                decode_seal(first.name, canonical(dict(note, **{k:v})))
        with self.assertRaises(ValueError):
            decode_seal(first.name, first.read_bytes()+b"\n")
        raw = bytearray(path.read_bytes())
        raw[10] ^= 1
        path.write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "data_identity"):
            verify_session([first])

    def test_io_errors_never_publish(self):
        with self.assertRaises(OSError), self.writer() as writer:
            begin(writer)
            with patch("monitor.phase5g.ledger.os.fsync", side_effect=OSError("disk")):
                writer.seal()
        self.assertFalse(self.receipts())

    def test_pressure_and_expired_budget_block_seal(self):
        for reason in ("pressure", "stale_budget"):
            self.b = budget()
            self.now = 0
            with self.assertRaisesRegex(Paused, reason), self.writer() as writer:
                begin(writer)
                if reason == "pressure":
                    self.b = budget(quiet=False)
                else:
                    self.now = 15001
        self.assertFalse(self.receipts())

    def test_pinned_identity_and_time(self):
        for value in (frame(s="ETHUSDT"), frame(ps="X"), frame(st=True), frame(st=2),
                      frame(E=T+1001), frame(T=T-2001), frame(U=101), frame(pu=True),
                      frame(b=[["2.0","3"],["2","0"]]), frame(a=[["0","0"]]),
                      frame(a=[["2","NaN"]]), frame(a=[["2",1]]),
                      frame()[:-1]+',"u":100}', frame()[:-1]+',"u":NaN}', "x"*MiB):
            with self.assertRaises(ValueError):
                Sequence("x").accept("ws", value, T, 0)

    def test_bad_anchor_and_order(self):
        for value in (snap(-1), snap(s="ETHUSDT"), snap(bids=[["100","1"]]),
                      snap(asks=[["101","3"],["101","4"]]), snap(asks=[["100","1"]]),
                      snap(lastUpdateId=False), snap(asks=[["101","0"]])):
            stream = Sequence("x")
            stream.accept("ws", frame(), T, 0)
            with self.assertRaises(ValueError):
                stream.accept("snapshot", value, T+1, 1)
        for value, wall, mono in ((frame(2),T+1,1), (frame(b=[]),T+1,1),
                                  (frame(1), T-1,1), (frame(1), T+402,1),
                                  (frame(1),T+2001,2001)):
            stream = Sequence("x")
            stream.accept("ws", frame(), T, 0)
            with self.assertRaises(ValueError):
                stream.accept("ws", value, wall, mono)

    def test_rotation_on_load(self):
        with self.writer() as writer:
            begin(writer)
            for i in range(1,5001):
                writer.push("ws", frame(i), T+i, i)
        out = verify_session(self.receipts())
        self.assertEqual((out["parts"], out["updates"]), (3, 5001))

    def test_sync_failure_never_publishes_receipt(self):
        import os
        sync = os.fsync
        for failed_at in range(1, 5):
            calls = []
            def fault(fd):
                calls.append(fd)
                if len(calls) == failed_at:
                    raise OSError("injected_sync")
                sync(fd)
            with self.assertRaisesRegex(OSError, "injected_sync"), self.writer() as writer:
                begin(writer)
                with patch("monitor.phase5g.ledger.os.fsync", side_effect=fault):
                    writer.seal()
            self.assertEqual(len(calls), failed_at)
            self.assertFalse(self.receipts())
            with self.writer() as later:
                self.assertEqual(later.entries, len(list(self.root.iterdir())))
        self.assertEqual(len(list(self.root.glob("*.seal.pending"))), 2)

    def test_crash_with_two_links_remains_unconfirmed(self):
        with self.assertRaises(OSError), self.writer() as writer:
            begin(writer)
            with patch("monitor.phase5g.ledger.os.unlink", side_effect=OSError("crash")):
                writer.seal()
        receipt, = self.receipts()
        self.assertEqual(receipt.stat().st_nlink, 2)
        with self.assertRaises(ValueError):
            verify_session([receipt])
        with self.writer() as later:
            self.assertEqual(later.entries, 3)
            begin(later)
        self.assertEqual(receipt.stat().st_nlink, 2)

    def test_atomic_publication_does_not_replace_any_old_receipt(self):
        with self.assertRaises(FileExistsError), self.writer() as writer:
            begin(writer)
            name = seal_name(writer.row["name"])
            with (self.root/name).open("xb") as f:
                f.write(b"already here")
            writer.seal()
        self.assertEqual((self.root/name).read_bytes(), b"already here")

    def test_reusing_same_writer_is_rejected(self):
        writer = self.writer()
        with writer:
            begin(writer)
        with self.assertRaisesRegex(ValueError, "writer_already_used"), writer:
            self.fail()
        self.assertEqual(len(self.receipts()), 1)

    def test_monotonic_credit_across_reconnects(self):
        self.now = 10
        self.b = budget(checked_ms=10, free=budget().reserve+12*1024+1)
        with patch("monitor.phase5g.guard.BURST", 12*1024):
            with self.writer() as writer:
                begin(writer)
            self.b = budget(checked_ms=9, free=self.b.free)
            with self.assertRaisesRegex(Paused, "stale_budget"), self.writer():
                self.fail()
            self.b = budget(checked_ms=10, free=self.b.free)
            with self.assertRaisesRegex(Paused, "reserve"), self.writer() as writer:
                begin(writer)
            self.assertEqual(len(self.receipts()), 1)
            self.now = 11
            self.b = budget(checked_ms=11, free=self.b.free)
            with self.writer() as writer:
                begin(writer)
            self.assertEqual(len(self.receipts()), 2)

    def test_credit_cannot_regress_in_one_session(self):
        self.now = 10
        self.b = budget(checked_ms=10)
        with self.assertRaisesRegex(Paused, "stale_budget"), self.writer() as writer:
            begin(writer)
            writer.seal()
            self.b = budget(checked_ms=9)
            writer.push("ws", frame(1), T+2, 2)
        self.assertEqual(len(self.receipts()), 1)

    def test_crossed_prices_and_deletions(self):
        for bid in ("101", "102"):
            with self.assertRaisesRegex(ValueError, "crossed_levels"):
                Sequence("x").accept("ws", frame(b=[["99","1"],[bid,"1"]]), T, 0)
            Sequence("x").accept("ws", frame(b=[[bid,"0"]]), T, 0)
            Sequence("x").accept("ws", frame(b=[[bid,"1"]], a=[["101","0"]]), T, 0)

    def test_copied_pending_cannot_turn_into_final_receipt(self):
        import os
        import shutil
        sync = os.fsync
        for fail_sync in (True, False):
            name = "bad_sync" if fail_sync else "bad_cleanup"
            root = self.root.parent/name/DIRECTORY
            root.mkdir(mode=0o700, parents=True)
            calls = []
            def fault(fd):
                calls.append(fd)
                if fail_sync and len(calls) == 4:
                    raise OSError("io_after_link")
                sync(fd)
            with self.assertRaises(OSError), self.writer(root) as writer:
                begin(writer)
                with (patch("monitor.phase5g.ledger.os.fsync", side_effect=fault),
                      patch("monitor.phase5g.ledger.os.unlink", side_effect=OSError("crash"))):
                    writer.seal()
            copied = self.root.parent/("copy_"+name)
            shutil.copytree(root, copied)
            receipt, = copied.glob("*.seal.json")
            self.assertEqual(receipt.stat().st_nlink, 1)
            self.assertEqual(receipt.with_suffix(".pending").stat().st_nlink, 1)
            with self.assertRaisesRegex(ValueError, "pending_receipt"):
                verify_session([receipt])

    def test_dangling_staging_name_also_blocks_replay(self):
        receipts = self.make()
        receipts[0].with_suffix(".pending").symlink_to(self.root/"does_not_exist")
        with self.assertRaisesRegex(ValueError, "pending_receipt"):
            verify_session(receipts)
