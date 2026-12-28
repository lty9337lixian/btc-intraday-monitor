"""Separate local observer. Reads only a committed file, never accepts a timestamp argument."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import time


def publish(path,data):
    if path.is_symlink() or path.exists() or path.resolve()!=path:
        raise ValueError("file exists or is linked")
    # A crash may leave a private scratch file. It is never an official slot.
    stage = path.parent if path.name=="calendar" else path.parent.parent
    with tempfile.NamedTemporaryFile(dir=stage) as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
        os.link(f.name,path)
    fd = os.open(path.parent,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def blob(obj):
    return (json.dumps(obj,sort_keys=True,ensure_ascii=False,allow_nan=False,
                       separators=(",",":"))+"\n").encode()


def witness(folder,slot):
    if (not re.fullmatch(r"e3-local-[0-9a-f]{24}",folder.name)
            or not re.fullmatch("[0-9]{13}",slot) or folder.resolve()!=folder):
        raise ValueError("invalid location")
    src = folder/"decisions"/slot
    dst = folder/"receipts"/slot
    if src.resolve()!=src or not src.is_file() or src.stat().st_size>16384:
        raise ValueError("invalid entry")
    raw = src.read_bytes()
    f = json.loads(raw)
    if (blob(f)!=raw or f["t"]!=int(slot) or f["source"]!="observed"
            or f["version"]!="btc-research-calendar-e3-v1"):
        raise ValueError("wrong record")
    code = sha256(raw).hexdigest()
    at = time.time_ns()//1000000
    if at<f["seen"]:
        raise ValueError("clock rollback")
    publish(dst,blob(dict(t=int(slot),decision=code,source="observed",at=at)))


if __name__=="__main__":
    witness(Path(sys.argv[1]),sys.argv[2])
