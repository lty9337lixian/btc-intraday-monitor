"""One writer per private directory. Files and receipts are created once and never reopened for write."""
import fcntl
import hashlib
import os
from pathlib import Path
import re
import stat
import time
import uuid
import zlib

from .guard import CAP, MiB, Paused, natural, require
from .sequence import REST, WS, Sequence, canonical, parse

DIRECTORY = "btc-depth-continuation"
SCHEMA = "btc-depth-continuation-v1"
SEAL = "btc-depth-continuation-seal-v1"
STEM = r"([0-9]{13})-([0-9a-f]{32})-([0-9]{6})"
DATA = re.compile(STEM + r"\.ndjson\.gz")
RECEIPT = re.compile(STEM + r"\.seal\.json")
STAGING = re.compile(STEM + r"\.seal\.pending")
MAX_FILE = 16 * MiB
MAX_RAW = 64 * MiB
MAX_LINES = 4096
MAX_ENTRIES = 50000
MAX_SEAL = 4096
KEYS = {"schema", "name", "length", "sha256", "session", "part", "previous", "first_ms",
        "last_ms", "first_seq", "last_seq", "snapshots", "updates", "boundary"}


def seal_name(name):
    require(type(name) is str and DATA.fullmatch(name), "bad_name")
    return name.removesuffix(".ndjson.gz") + ".seal.json"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def decode_seal(filename, data):
    """Validate the receipt only. An independent content hash check is still mandatory."""
    require(type(data) is bytes and 0 < len(data) <= MAX_SEAL, "receipt_size")
    row = parse(data)
    require(type(row) is dict and set(row) == KEYS and canonical(row) == data
            and row["schema"] == SEAL and row["boundary"] == "unverified"
            and seal_name(row["name"]) == filename, "wrong_receipt")
    t, session, part = DATA.fullmatch(row["name"]).groups()
    def is_hash(value):
        return type(value) is str and re.fullmatch("[0-9a-f]{64}", value)
    require(all(natural(row[key]) for key in ("length", "first_ms", "last_ms", "part",
                                               "first_seq", "last_seq", "updates", "snapshots"))
            and row["session"] == session and row["part"] == int(part) > 0
            and 10**12 <= int(t) == row["first_ms"] <= row["last_ms"] < 10**13
            and 0 < row["length"] <= MAX_FILE and is_hash(row["sha256"])
            and 0 < row["first_seq"] <= row["last_seq"]
            and row["last_seq"] - row["first_seq"] + 1 == row["snapshots"] + row["updates"]
            and row["updates"] + row["snapshots"] <= MAX_LINES
            and ((row["part"] == 1 and row["first_seq"] == 1 and row["previous"] is None
                  and row["updates"] and row["snapshots"])
                 or (row["part"] > 1 and row["first_seq"] > 1 and is_hash(row["previous"]))),
            "receipt_metadata")
    return row


def header(row):
    return dict(schema=SCHEMA, symbol="BTCUSDT", market="USD-M", ws=WS, rest=REST,
                **{k:row[k] for k in ("session", "part", "first_seq", "first_ms",
                                      "previous", "boundary")})


def millis():
    return time.monotonic_ns() // 1_000_000


# One process, one service directory. Reconnecting the public socket must not
# reissue the same eight MiB credit. Directory flock serializes access per key.
# A new process has no cached probe and takes a fresh live sample under its lock.
_WINDOWS = {}


class Ledger:
    """The caller owns the low-frequency source probe. It cannot supply a wider cap."""

    def __init__(self, path, budget, clock=millis):
        self.root = Path(path)
        self.budget = budget
        self.clock = clock
        self.used = self.entries = 0
        self.entered = False
        self.directory = self.fd = None
        self.unsafe = False
        self.part = 0
        self.previous = None
        self.stream = Sequence(uuid.uuid4().hex)

    def __enter__(self):
        require(not self.entered, "writer_already_used")
        self.entered = True
        p = self.root
        require(p.is_absolute() and p.name == DIRECTORY and p.resolve(strict=True) == p,
                "private_directory_required")
        self.directory = os.open(p, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            d = os.fstat(self.directory)
            require(d.st_uid == os.geteuid() and stat.S_IMODE(d.st_mode) == 0o700
                    and os.path.samestat(d, p.lstat()), "unsafe_ownership")
            fcntl.flock(self.directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.key = self.root, d.st_dev, d.st_ino
            self.block = max(4096, os.fstatvfs(self.directory).f_frsize)
            with os.scandir(self.directory) as entries:
                for item in entries:
                    self.entries += 1
                    staged = STAGING.fullmatch(item.name)
                    receipt = RECEIPT.fullmatch(item.name)
                    require(self.entries <= MAX_ENTRIES and
                            (DATA.fullmatch(item.name) or receipt or staged), "unexpected_entry")
                    st = item.stat(follow_symlinks=False)
                    require(stat.S_ISREG(st.st_mode) and st.st_uid == d.st_uid
                            and st.st_dev == d.st_dev and not st.st_mode & 0o077, "unsafe_entry")
                    if st.st_nlink != 1:
                        # A power loss can leave both names. Neither is a confirmed receipt.
                        # Charge both conservatively. Never repair or discard a prior attempt.
                        require(st.st_nlink == 2 and (receipt or staged), "unsafe_entry")
                        other = item.name.rsplit(".", 1)[0] + (".json" if staged else ".pending")
                        peer = os.stat(other, dir_fd=self.directory, follow_symlinks=False)
                        require(os.path.samestat(st, peer), "unsafe_entry")
                    self.used += max(st.st_size, st.st_blocks * 512) + self.block
            self._permit(0)
            return self
        except BaseException:
            os.close(self.directory)
            self.directory = None
            raise

    def __exit__(self, exc_type, *_):
        try:
            if not self.unsafe and self.fd is not None:
                self.seal()
        finally:
            if self.fd is not None:
                os.close(self.fd)
                self.fd = None
            os.close(self.directory)
            self.directory = None

    def _permit(self, size):
        require(self.directory is not None and not self.unsafe, "writer_inactive")
        budget = self.budget()
        now = self.clock()
        last = _WINDOWS.get(self.key)
        if last is not None and (budget.checked_ms < last[0] or now < last[1]):
            raise Paused("stale_budget")
        baseline = last[2] if last and last[0] == budget.checked_ms else self.used
        budget.check(now, self.used - baseline + size)
        _WINDOWS[self.key] = budget.checked_ms, now, baseline
        if self.used + size > CAP or self.entries > MAX_ENTRIES:
            raise Paused("continuation_cap")

    def _create(self, name):
        self.entries += 1
        self._permit(self.block)
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=self.directory)
        self.used += self.block
        return fd

    def _write(self, fd, data):
        self._permit(len(data))
        if data and os.write(fd, data) != len(data):
            raise OSError("short_write")
        self.used += len(data)

    def _append(self, data):
        require(self.row["length"] + len(data) <= MAX_FILE, "compressed_limit")
        self._write(self.fd, data)
        self.sha.update(data)
        self.row["length"] += len(data)

    def _line(self, value):
        data = canonical(value) + b"\n"
        self.raw += len(data)
        require(len(data) <= MiB and self.raw <= MAX_RAW, "raw_limit")
        self._append(self.packer.compress(data))

    def _start(self, wall, mono, seq):
        self.part += 1
        require(self.part < 1_000_000, "part_limit")
        sid = self.stream.session
        name = f"{wall}-{sid}-{self.part:06d}.ndjson.gz"
        self.row = dict(name=name, length=0, session=sid, part=self.part, previous=self.previous,
                        first_ms=wall, first_seq=seq, snapshots=0, updates=0, schema=SEAL,
                        boundary="unverified")
        self.fd = self._create(name)
        self.raw = 0
        self.begin = self.flush_at = mono
        self.packer = zlib.compressobj(level=2, wbits=31)
        self.sha = hashlib.sha256()
        self._line(header(self.row))

    def push(self, kind, raw, wall, mono):
        try:
            self._permit(0)
            if self.fd is not None and self.stream.bridges and not self.stream.pending and (
                    kind == "snapshot" or mono - self.begin >= 300_000 or self.raw >= 32 * MiB
                    or self.row["length"] >= 8 * MiB
                    or self.row["updates"] + self.row["snapshots"] >= 2048):
                self.seal()
            seq = self.stream.accept(kind, raw, wall, mono)
            if self.fd is None:
                self._start(wall, mono, seq)
            require(seq - self.row["first_seq"] < MAX_LINES, "record_limit")
            self._line([seq, wall, mono, kind, raw])
            self.row["last_seq"] = seq
            self.row["last_ms"] = wall
            self.row["updates" if kind == "ws" else "snapshots"] += 1
            if mono - self.flush_at >= 2000:
                self._append(self.packer.flush(zlib.Z_SYNC_FLUSH))
                self.flush_at = mono
        except BaseException:
            # No seal after a parse, ordering, backpressure or I/O error. Keep the original.
            self.unsafe = True
            raise

    def _publish(self, name, data):
        # Readers require st_nlink == 1. Both names remain unconfirmed until the
        # receipt and its public directory entry have been synced successfully.
        pending = name.removesuffix(".json") + ".pending"
        if self.entries + 2 > MAX_ENTRIES:
            raise Paused("continuation_cap")
        fd = self._create(pending)
        try:
            self._write(fd, data)
            os.fsync(fd)
            written = os.fstat(fd)
        finally:
            os.close(fd)
        def is_ours(entry):
            current = os.stat(entry, dir_fd=self.directory, follow_symlinks=False)
            return os.path.samestat(current, written) and current.st_nlink == 2
        self._permit(0)
        os.link(pending, name, src_dir_fd=self.directory, dst_dir_fd=self.directory,
                follow_symlinks=False)  # Atomic and never replaces an earlier file.
        try:
            os.fsync(self.directory)
            require(is_ours(name) and is_ours(pending), "changed_receipt")
        except BaseException:
            # Withdraw only our own additional alias. The original staged bytes remain.
            # If withdrawal fails, two links are still unconfirmed on restart/replay.
            if is_ours(name) and is_ours(pending):
                os.unlink(name, dir_fd=self.directory)
            raise
        # A crash before this alias removal is persistent can only yield a
        # conservative two-link orphan. No subsequent write is needed for validity.
        os.unlink(pending, dir_fd=self.directory)

    def seal(self):
        require(self.fd is not None and self.stream.bridges and not self.stream.pending,
                "unconfirmed_anchor")
        try:
            self._append(self.packer.flush(zlib.Z_FINISH))
            os.fsync(self.fd)
            os.close(self.fd)
            self.fd = None
            os.fsync(self.directory)
            self.row["sha256"] = self.sha.hexdigest()
            data = canonical(self.row)
            name = seal_name(self.row["name"])
            decode_seal(name, data)
            self._publish(name, data)
            self.previous = digest(data)
            return self.row.copy()
        except BaseException:
            self.unsafe = True
            raise
