"""Only new files in four dedicated directories. Reject changes to the baseline."""
from datetime import date,timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
import os
from ..phase6i import base as i

ensure,locked,encoded,strict_json,stamp=i.ensure,i.locked,i.encoded,i.strict_json,i.stamp
epoch,M,DAY=i.epoch,i.M,i.DAY
ROOT=Path(__file__).resolve().parents[2]
DOC=ROOT/"docs/runbooks/phase6j_20261227"
NAME="btc-6j-local-20261227"
DATA=ROOT.parent/NAME
ORIGIN="29d6db18354c74f33d6df1ab53ae10c5bea573a0505b2f33993b92083d0fb2e1"
PROTOCOL="a18d59033e5eca025d2f43e72a11b3bd29d15600fd24bb641db0f01b3515cb2b"
GROUPS={"later":tuple(date(2026,12,21)+timedelta(days=k) for k in range(4)),
        "earlier":tuple(date(2026,11,8)+timedelta(days=k) for k in range(7))}
DAYS=sum(GROUPS.values(),())


def guard():
    ensure(DATA.resolve()==DATA and DATA.is_dir() and not DATA.is_relative_to(ROOT)
           and all(not (p/".git").exists() and not (p/".git").is_symlink()
                   for p in (DATA,*DATA.parents)),"expected private evidence directory")
    locked(DOC/"J1_PROTOCOL.md",PROTOCOL,24576)
    i.guard()
    rows=locked(i.DOC/"SHA256SUMS",ORIGIN,65536).decode().splitlines()
    ensure(len(rows)==96,"old release")
    for row in rows:
        pin,name=row.split("  ")
        if name.startswith("monitor/") or name.endswith(("/decisions.csv","/calibration.csv","/I2_model.json")):
            locked(i.loc(name),pin,16*1024**2)


def deliver(files,record=False):
    new=[]
    for p,data in files.items():
        ensure(p.parent in (DOC,DATA,DATA/"days",DATA/"pilot",DATA/"intake") and
               p.resolve()==p and p.parent.is_dir() and not p.is_symlink(),"unexpected path")
        if p.exists() or not record:
            locked(p,stamp(data),len(data))
        else:
            new.append(p)
    for p in new:
        with NamedTemporaryFile(dir=p.parent) as f:
            f.write(files[p])
            f.flush()
            os.fsync(f.fileno())
            os.link(f.name,p)
        fd=os.open(p.parent,os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        locked(p,stamp(files[p]),len(files[p]))


def stage(n,pin):
    guard()
    rows=locked(DOC/f"J{n}.sha256",pin,65536).decode().splitlines()
    for row in rows:
        digest,name=row.split("  ")
        if name.startswith("../"+NAME+"/"):
            root,tail=DATA,name.split("/")[2:]
        else:
            ensure(name.startswith(("monitor/phase6j/","tests/phase6j/","docs/runbooks/phase6j_20261227/")),"group")
            root,tail=ROOT,name.split("/")
        p=root.joinpath(*tail)
        ensure(all(v not in ("",".","..") for v in tail) and p.resolve()==p,"name")
        locked(p,digest,256*1024**2)
