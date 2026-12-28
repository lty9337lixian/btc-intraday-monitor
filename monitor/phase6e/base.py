"""Local replay files. No live database, network or process management."""
import json
import os
from pathlib import Path
import tempfile
from hashlib import sha256

from ..phase6d.daily import ensure, locked, DOC as PREVIOUS, M, DAY6, date6, FIRST, STOP

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs/runbooks/phase6e_20261226"
DATA = ROOT / "runtime/phase6e_20261226"
OLD_INDEX = "f48030a21ebab56ea318daba0542a6419f9c6ffcbca65b7d6f6b4570c9f60f95"


def inputs(protocol, pin):
    locked(DOC / protocol, pin, 32768)
    base = PREVIOUS.parents[2]
    index = locked(PREVIOUS / "SHA256SUMS", OLD_INDEX, 32768)
    for line in index.decode().splitlines():
        digest, name = line.split("  ")
        f = base / name
        ensure(f.resolve().is_relative_to(base), "source outside project")
        locked(f, digest, 4 * 1024 * 1024)


def encoded(x):
    return (json.dumps(x, sort_keys=True, ensure_ascii=False, allow_nan=False,
                       separators=(",", ":")) + "\n").encode()


def verify(files, record=False):
    missing = []
    for f, data in files.items():
        ensure(f.parent in (DOC, DATA) and f == f.resolve() and f.parent.is_dir()
               and not f.is_symlink(), "invalid local destination")
        if f.exists():
            locked(f, sha256(data).hexdigest(), len(data))
        else:
            ensure(record, "missing replay result " + f.name)
            missing.append(f)
    for f in missing:
        with tempfile.NamedTemporaryFile(dir=f.parent) as tf:
            tf.write(files[f])
            tf.flush()
            os.fsync(tf.fileno())
            os.link(tf.name, f)
        locked(f, sha256(files[f]).hexdigest(), len(files[f]))


def pretty(x, places=2):
    return "—" if x is None else f"{x:+.{places}f}"


def table(head, rows):
    def line(r):
        return "| " + " | ".join(map(str, r)) + " |"
    return "\n".join([line(head), line(["---"] + ["---:"] * (len(head)-1)), *map(line, rows)])
