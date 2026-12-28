"""Offline verification of the fixed 6J-3 observation, with an optional live local count."""
import argparse
from datetime import date
import fcntl
from . import base as b,calendar as cal,intake as ins
from .base import ensure
from ..phase6h import holdout as h,custody as c

RECEIPT="79e0f9d1c5c94afff5face05aeb98c4bad4fac0febf53ac8297cbbde0409595f"
HEAD="6488bcc241c03c0bf606fc4b86275d9e30e8a0b1bf7a8e1cd6d5e07485dfe7e1"


def snapshot(files,point):
    n=point["archives"]
    ensure(type(n) is int and 3<=n<=len(files),"missing original archive")
    prefix=files[:n]
    report,entries=c.ledger("holdout",prefix)
    ensure(c.digest(entries[2])==h.FIRST,"different starting receipt")
    head=c.digest(entries[-1])
    s=c.rollup(report,date.fromisoformat(point["basis_utc"]),n//3,n,head,n==90)
    ensure(ins.checkpoint(s)==point,"incorrect saved checkpoint")
    cal.audit(prefix,report)
    return s,report,entries


def read(current=False,anchor=None):
    ins.guard()
    event=b.strict_json(b.locked(b.DATA/"intake_receipt.json",RECEIPT,4096))
    ensure(event["after"]["head"]==HEAD,"wrong saved head")
    with h.LOCK.open("rb") as fp:
        fcntl.flock(fp,fcntl.LOCK_SH|fcntl.LOCK_NB)
        s,report,_=h.stage(False,HEAD)
        files=c.q.read_files("holdout")
        ensure(s["recorded_files"]==s["archives"]==len(files) and s["utc_recorded"]==len(files)//3,
               "incomplete receipts, verify before continuing")
        if anchor is not None:
            ensure(anchor==s["head"],"latest receipt differs")
        if current:
            _,entries=c.ledger("holdout",files)
            cal.audit(files,report)
            ensure(c.digest(entries[-1])==s["head"],"changed head")
            return s,report,entries,None
        before=snapshot(files,event["before"])[0]
        after,report,entries=snapshot(files,event["after"])
        cal.check_receipt(event,ins.PROTOCOL,ins.checkpoint(before),ins.checkpoint(after))
        return after,report,entries,event


def run(record=False):
    from .view import render
    s,report,entries,event=read()
    days=h.daily(report)
    pairs=list(cal.files_by_day(s,entries))
    info=dict(version="6J3-v1",progress=s,checked_utc=event["finished"],receipt=RECEIPT,
              attempted=event["status"],added=event["added"],first_day=days[0],
              last_bj=report["last"],tail_end=report["tail_end"],manual_review_only=True)
    b.deliver({b.DOC/"J3.json":b.encoded(info),b.DATA/"daily.csv":h.csv_bytes(days),
               b.DATA/"archives.csv":h.csv_bytes(pairs),b.DATA/"coverage.html":render(info,pairs)},record)
    return info


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    opts=p.add_mutually_exclusive_group()
    opts.add_argument("--current",action="store_true")
    opts.add_argument("--record",action="store_true")
    p.add_argument("--anchor")
    args=p.parse_args()
    ensure(args.current or args.anchor is None,"--anchor applies to --current only")
    result=read(True,args.anchor)[0] if args.current else run(args.record)["progress"]
    print(b.encoded(result).decode(),end="")
