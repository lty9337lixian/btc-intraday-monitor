"""Manual 6H continuation, using the original lock, ordered transport and ledgers."""
import argparse
import asyncio
from datetime import datetime,timezone
import fcntl
from . import base as b
from .base import ensure
from ..phase6h import holdout as h,custody as c

PROTOCOL="21ceca775c2984b49ce68e289476f7157b9aa11357c48ab8e85cc9db86dfffe5"
GATE="0cf7db262ec1bee581e94b2bdb5b4162ee77e4041e4ab7c194d819f1f3366fdb"
H_INDEX="039d9a3b9920378b0562967ad895304935c82d5815f1bba2e91218f61d083fd3"
MISSING="unavailable public archive page 404"


def guard():
    b.locked(b.DOC/"J3_PROTOCOL.md",PROTOCOL,8192)
    b.locked(b.DOC/"J2_DECISION.md",GATE,8192)
    raw=b.locked(c.DOC/"SHA256SUMS",H_INDEX,65536)
    for line in raw.decode().splitlines():
        pin,name=line.split("  ")
        if name.startswith("monitor/phase6h/"):
            b.locked(b.i.ROOT/name,pin,131072)
    c.guard()


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def checkpoint(s):
    return {k:s[k] for k in ("archives","recorded_files","head","utc_recorded","due_missing",
                             "next_utc","next_kind","basis_utc","sealed")}


def advance(anchor):
    # The caller holds the same exclusive lock as 6F, 6G and 6H.
    started=now()
    before,_,pending=h.stage(False,anchor)
    ensure(before["basis_utc"]==started[:10],"UTC date changed during preflight, start a new check")
    ensure(anchor==before["head"] and anchor is not None,"supply the latest saved receipt head")
    due=before["due_missing"]
    batch=pending[:due]
    ensure(len(batch)==due and all(str(d)<before["basis_utc"] for d,_,_ in batch),"unclosed day")
    # Reconcile any interrupted write before asking for the next archived pair.
    initial,_,remaining=h.stage(True,anchor)
    ensure(pending==remaining and initial["archives"]==initial["recorded_files"],"unexpected recovery")
    status="nothing_due"
    after=initial
    if batch:
        try:
            asyncio.run(h.g.advance(batch))
            status="received"
        except ValueError as exc:
            if exc.args!=(MISSING,):
                raise
            status="http_404"
        finally:
            after,_,_=h.stage(True,initial["head"])
    delta=after["archives"]-before["archives"]
    ensure(after["recorded_files"]==after["archives"] and after["utc_recorded"]==after["archives"]//3
           and 0<=delta<=due and (status=="http_404")==(delta<due),"unexpected progress")
    return dict(version="6J3-v1",protocol=PROTOCOL,started=started,finished=now(),
                before=checkpoint(before),after=checkpoint(after),added=delta,status=status,scored=False)


def update(anchor):
    guard()
    with h.LOCK.open("rb") as fp:
        fcntl.flock(fp,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return advance(anchor)


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--update",action="store_true",required=True)
    p.add_argument("--anchor",required=True)
    print(b.encoded(update(p.parse_args().anchor)).decode(),end="")
