"""Linux unit preflight. Only stat old data files. Never open a collector database or a gzip."""
import hashlib
import os
from pathlib import Path
import pwd
import re
import stat
import sys
import time

from .guard import Budget, MiB, Paused, TRIGGER, require
from .ledger import DIRECTORY, MAX_ENTRIES, millis

LIVE = Path("/run/btc-depth-5a-input")
OUTPUT = Path("/var/lib") / DIRECTORY
APP = Path("/opt/btc-intraday-monitor")
RELEASE = APP / "releases/20261214T054740Z-minute5a"
PIN = "ea0d840d8295be0370e49ce20f7039b5bb78c8346cc0e90117ecf789f37d051c"
PROC = Path("/proc")
CGROUP = Path("/sys/fs/cgroup/system.slice/btc-intraday.service")
OLD_NAME = re.compile(r"[0-9]{13}-[0-9a-f]{12}\.ndjson\.gz")
SAMPLE_MS = 5000
RESCAN_MS = 600_000


def _regular(st, owner, device):
    require(stat.S_ISREG(st.st_mode) and st.st_uid == owner and st.st_dev == device
            and st.st_nlink == 1, "wrong_source_file")
    return st.st_size


def measure(directory, owner, device):
    """Single bounded metadata pass. The old collector never deletes or rotates files away."""
    root = directory.lstat()
    require(stat.S_ISDIR(root.st_mode) and root.st_uid == owner and root.st_dev == device
            and directory.resolve(strict=True) == directory, "wrong_depth_root")
    count = total = 0
    deadline = millis() + 2000
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        require(os.path.samestat(root, os.fstat(fd)), "changed_depth_root")
        with os.scandir(fd) as entries:
            for item in entries:
                count += 1
                require(count <= MAX_ENTRIES and OLD_NAME.fullmatch(item.name), "wrong_depth_name")
                if count % 128 == 0 and millis() >= deadline:
                    raise Paused("scan_budget")
                total += _regular(item.stat(follow_symlinks=False), owner, device)
        require(count and os.path.samestat(root, directory.lstat()), "missing_depth")
        if millis() >= deadline:
            raise Paused("scan_budget")
        return total
    finally:
        os.close(fd)


def quiet(proc=Path("/proc")):
    """Fail on missing pressure data. Leave CPU, memory and IO to the primary service."""
    info = (proc/"meminfo").read_text("ascii")
    found = re.search(r"^MemAvailable:\s+([0-9]+) kB$", info, re.MULTILINE)
    if not found or int(found[1])*1024 < 384*MiB:
        return False
    for key, threshold in (("cpu", 15), ("memory", .5), ("io", 2)):
        raw = (proc/"pressure"/key).read_text("ascii")
        sample = re.search(r"^some avg10=([0-9]+\.[0-9]+) ", raw, re.MULTILINE)
        if not sample or not 0 <= float(sample[1]) < threshold:
            return False
    return True


def deployment(*, preflight=False):
    """Pin the actual UID *inside* the service namespace. Never cache its numeric value on disk."""
    require(sys.platform == "linux" and sys.version_info[:2] == (3, 12)
            and os.geteuid() != 0 and pwd.getpwuid(os.geteuid()).pw_name == "btc-intraday",
            "wrong_service_identity")
    require((APP/"current").resolve(strict=True) == RELEASE
            and RELEASE.resolve(strict=True) == RELEASE, "wrong_release")
    manifest = RELEASE/"SHA256SUMS"
    require(manifest.resolve(strict=True) == manifest and stat.S_ISREG(manifest.lstat().st_mode)
            and manifest.stat().st_size <= 65536
            and hashlib.sha256(manifest.read_bytes()).hexdigest() == PIN, "wrong_5a_manifest")
    require(LIVE.resolve(strict=True) == LIVE and os.statvfs(LIVE).f_flag & os.ST_RDONLY
            and LIVE.is_dir() and LIVE.lstat().st_uid == os.geteuid(), "readonly_bind_or_uid")
    source_root()
    alive()
    if preflight:
        return LIVE
    root = OUTPUT.resolve(strict=True)
    require(root in (OUTPUT, OUTPUT.parent/"private"/DIRECTORY)
            and not os.statvfs(root).f_flag & os.ST_RDONLY, "isolation_missing")
    a, b = LIVE.lstat(), root.lstat()
    require(all(stat.S_ISDIR(x.st_mode) and x.st_uid == os.geteuid() for x in (a,b))
            and a.st_dev == b.st_dev and a.st_ino != b.st_ino
            and stat.S_IMODE(b.st_mode) == 0o700, "private_bind_or_uid")
    return root


def source_root():
    """No guessing via a configured path if the two mount views cannot be compared."""
    source = (RELEASE/"runtime/live").stat()
    bound = LIVE.lstat()
    require(stat.S_ISDIR(bound.st_mode) and os.path.samestat(source, bound)
            and bound.st_uid == os.geteuid(), "wrong_primary_bind")
    return bound


def running():
    require((APP/"current").resolve(strict=True) == RELEASE, "changed_release")
    values = dict(line.split() for line in (CGROUP/"cgroup.events").read_text("ascii").splitlines())
    ids = (CGROUP/"cgroup.procs").read_text("ascii").split()
    if values.get("populated") != "1" or values.get("frozen") != "0" or len(ids) != 1:
        raise Paused("primary_inactive")
    require(ids[0].isdigit() and int(ids[0]) > 1 and int(ids[0]) != os.getpid(), "primary_pid")
    path = PROC/ids[0]
    require(path.stat().st_uid == os.geteuid() and os.path.samestat(
        (path/"cwd").stat(), RELEASE.stat()), "primary_process")
    # Linux /proc/PID/stat field 22 is the process start tick, even if comm contains spaces.
    fields = (path/"stat").read_text("ascii").rsplit(") ",1)[-1].split()
    require(len(fields) >= 20 and fields[19].isdigit() and fields[0] not in ("Z","X"),
            "primary_start")
    return path, int(fields[19])


def alive(previous=None):
    """Metadata only. First find one open FD to the bound DB, then re-stat just that FD."""
    proc, tick = running()
    source = source_root()
    db = (LIVE/"record.sqlite").lstat()
    _regular(db, os.geteuid(), source.st_dev)
    identity = proc, tick, source.st_dev, source.st_ino, db.st_dev, db.st_ino
    if previous is None:
        handle = None
        with os.scandir(proc/"fd") as entries:
            for i, entry in enumerate(entries):
                require(i < 1024 and entry.name.isdigit(), "primary_fd_scan")
                try:
                    if os.path.samestat(db, entry.stat()):
                        handle = proc/"fd"/entry.name
                        break
                except FileNotFoundError:
                    continue  # normal unrelated socket turnover
        require(handle is not None, "primary_database_not_open")
    else:
        require(previous[0] == identity, "primary_instance_changed")
        handle = previous[1]
    require(os.path.samestat(db, handle.stat())
            and os.path.samestat(db, (LIVE/"record.sqlite").lstat())
            and (proc, tick) == running(), "primary_database_changed")
    return identity, handle


class Probe:
    """Never re-scan the old archive in the socket loop. Its last size is a lower bound."""

    def __init__(self, root):
        self.root = root
        self.device = root.stat().st_dev
        self.owner = os.geteuid()
        self.invalidate()

    def invalidate(self):
        self.cached = self.depth = self.identity = self.depth_id = None
        self.after = 0

    def depth_directory(self):
        node = (LIVE/"depth").lstat()
        require(stat.S_ISDIR(node.st_mode) and node.st_uid == self.owner
                and node.st_dev == self.device, "wrong_depth_root")
        return node.st_dev, node.st_ino

    def check_source(self):
        # The active socket and a reconnect inside RESCAN_MS share the exact same
        # source requirements. Never transfer a credit to a new PID, DB or directory.
        try:
            current = alive(self.identity)
            directory = self.depth_directory()
            if self.identity is not None:
                require(self.identity == current and self.depth_id == directory,
                        "source_replaced")
            self.identity, self.depth_id = current, directory
        except (OSError, ValueError, Paused) as exc:
            self.invalidate()
            raise Paused("source_changed") from exc

    def old(self, name):
        node = (LIVE/name).lstat()
        _regular(node, self.owner, self.device)
        return node

    def primary(self):
        trades, review = self.old("trades.sqlite"), self.old("review.sqlite")
        require(min(self.old("record.sqlite").st_size, review.st_size, trades.st_size) > 0,
                "empty_db")
        latest = self.old("record.sqlite-wal").st_mtime_ns
        if not -1_000_000_000 <= time.time_ns() - latest <= 90_000_000_000:
            raise Paused("stale_primary")
        return trades.st_size, review.st_size

    def __call__(self, *, before_connect=False):
        now = millis()
        if (not before_connect and self.cached is not None
                and 0 <= now - self.cached.checked_ms < SAMPLE_MS):
            return self.cached
        self.cached = None
        if self.identity is None and not before_connect:
            raise Paused("reconnect_required")
        self.check_source()
        if not quiet():
            raise Paused("pressure")
        if before_connect and (self.depth is None or now >= self.after):
            try:
                measured = measure(LIVE/"depth", self.owner, self.device)
                self.check_source()
            except (OSError, ValueError, Paused):
                self.invalidate()
                raise
            self.depth = measured
            self.after = now + RESCAN_MS
        if self.depth is None:
            raise Paused("reconnect_required")
        if self.depth < TRIGGER:
            raise Paused("standby")
        trades, review = self.primary()
        space = os.statvfs(self.root)
        if space.f_favail < 8192:
            raise Paused("inode_reserve")
        sample = Budget(self.depth, trades, review, space.f_bavail*space.f_frsize, now, True)
        sample.check(millis())
        self.cached = sample
        return sample
