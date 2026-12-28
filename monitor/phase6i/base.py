"""Inputs live in the original BTC repository. New evidence stays outside Git."""
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
from ..phase6h import base as h
from ..phase6f import base as f
import os
from tempfile import NamedTemporaryFile

ensure, encoded, locked, strict_json = h.ensure, h.encoded, h.locked, h.strict_json
ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT/"docs/runbooks/phase6i_20261226"
NAME = "btc-6i-local-20261226"
DATA = ROOT.parent/NAME
DAYS = tuple(date(2026,12,13)+timedelta(days=i) for i in range(8))
M = 60000
DAY = 1440*M
PROTOCOL = "76e1681c903537343ae25c35d4300d3eb76c096f9a88a69c56d3a497de7e366f"
PREVIOUS = "039d9a3b9920378b0562967ad895304935c82d5815f1bba2e91218f61d083fd3"


def epoch(d):
    return (d-date(1970,1,1)).days*DAY


def guard():
    ensure(DATA.resolve()==DATA and DATA.is_dir() and not DATA.is_symlink()
           and not DATA.is_relative_to(ROOT)
           and all(not (p/".git").exists() and not (p/".git").is_symlink()
                   for p in (DATA,*DATA.parents)),"expected separate data folder")
    locked(DOC/"PROTOCOL.md",PROTOCOL,20000)
    entries=locked(h.DOC/"SHA256SUMS",PREVIOUS,65536)
    for row in entries.decode().splitlines():
        pin,path=row.split("  ")
        if path.startswith("monitor/") or path.endswith(("/H2_selection.json","/trade_paths.csv")):
            locked(h.evidence_file(path),pin,16*1024**2)
    h.baseline()


def deliver(files,record=False):
    ensure(all(path.parent in (DATA,DOC,DATA/"minutes") and path.resolve()==path
               and not path.is_symlink() for path in files),"outside result folder")
    missing=[]
    for path,body in files.items():
        ensure(path.parent.is_dir(),"no output parent")
        if path.exists() or not record:
            locked(path,stamp(body),len(body))
        else:
            missing.append(path)
    for path in missing:
        with NamedTemporaryFile(dir=path.parent) as fp:
            fp.write(files[path])
            fp.flush()
            os.fsync(fp.fileno())
            os.link(fp.name,path)
        locked(path,stamp(files[path]),len(files[path]))


def stamp(blob):
    return sha256(blob).hexdigest()


def loc(name):
    parts=name.split("/")
    allowed=("monitor/phase6i/","tests/phase6i/","docs/runbooks/phase6i_20261226/")
    if name.startswith("../"+NAME+"/"):
        base,tail=DATA,parts[2:]
    else:
        ensure(name.startswith(allowed),"unexpected file group")
        base,tail=ROOT,parts
    ensure(all(x not in ("",".","..") for x in tail),"invalid relative name")
    path=base.joinpath(*tail)
    ensure(path.resolve()==path and path.is_relative_to(base),"linked file")
    return path


def verify_stage(number,digest):
    guard()
    lines=locked(DOC/f"I{number}.sha256",digest,32768).decode().splitlines()
    for line in lines:
        pin,name=line.split("  ")
        locked(loc(name),pin,64*1024**2)
