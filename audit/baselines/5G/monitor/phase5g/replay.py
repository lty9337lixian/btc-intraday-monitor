"""Offline receipt and wire replay. Operate only on closed copies, in receipt order."""
import gzip
from io import BytesIO
import os
from pathlib import Path
import stat

from .guard import MiB, require
from .ledger import MAX_FILE, MAX_RAW, MAX_SEAL, RECEIPT, decode_seal, digest, header
from .sequence import Sequence, canonical, parse


def read_regular(path, size):
    require(path.resolve(strict=True) == path, "unexpected_link")
    fd = os.open(path, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
                and 0 < before.st_size <= size, "invalid_file")
        raw = stream.read(size + 1)
        after = path.lstat()
        require(os.path.samestat(before, after) and before.st_size == after.st_size == len(raw)
                and before.st_mtime_ns == after.st_mtime_ns, "unstable_file")
        return raw


def _confirmed(path):
    # Ordinary copies may split a hard link into two single-link files. Even a
    # dangling symlink with the staging name is evidence against confirmation.
    try:
        path.with_suffix(".pending").lstat()
    except FileNotFoundError:
        return
    raise ValueError("pending_receipt")


def verify_session(receipts, *, on_record=None):
    """Require a prefix starting at part one. Never certify the tail or a cross-source handoff."""
    chain = previous = None
    total = updates = snapshots = parts = 0
    for path in map(Path, receipts):
        require(RECEIPT.fullmatch(path.name), "wrong_name")
        _confirmed(path)
        data = read_regular(path, MAX_SEAL)
        row = decode_seal(path.name, data)
        if chain is None:
            chain = Sequence(row["session"])
        parts += 1
        require(row["part"] == parts and chain.session == row["session"]
                and row["previous"] == previous and row["first_seq"] == chain.seq + 1,
                "broken_receipt_chain")
        raw = read_regular(path.with_name(row["name"]), MAX_FILE)
        require(len(raw) == row["length"] and digest(raw) == row["sha256"], "data_identity")
        size = count = 0
        with gzip.GzipFile(fileobj=BytesIO(raw)) as f:
            line = f.readline(MiB + 1)
            require(line == canonical(header(row)) + b"\n", "wrong_header")
            size += len(line)
            for seq in range(row["first_seq"], row["last_seq"] + 1):
                line = f.readline(MiB + 1)
                size += len(line)
                require(0 < len(line) <= MiB and size <= MAX_RAW, "size_limit")
                record = parse(line)
                require(type(record) is list and len(record) == 5
                        and type(record[0]) is int and record[0] == seq
                        and line == canonical(record) + b"\n", "bad_line")
                _, wall, mono, kind, body = record
                require((seq != row["first_seq"] or wall == row["first_ms"])
                        and (seq != row["last_seq"] or wall == row["last_ms"])
                        and chain.accept(kind, body, wall, mono) == seq, "bad_range")
                count += kind == "ws"
                if on_record is not None:
                    on_record(*record)  # Use only after the whole call returns successfully.
            require(not f.read(1) and count == row["updates"] and chain.bridges
                    and chain.pending is None, "bad_trailer")
        _confirmed(path)
        total += len(raw)
        updates += count
        snapshots += row["snapshots"]
        previous = digest(data)
    require(parts, "empty_session")
    return dict(session=chain.session, parts=parts, updates=updates, snapshots=snapshots,
                anchors=chain.bridges, compressed_bytes=total, last_seal=previous,
                boundary="unverified", coverage=None, complete=None)
