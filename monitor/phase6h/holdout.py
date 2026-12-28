"""Serial, add-only access to the frozen 6F daily archive. No model invocation."""
import argparse
import asyncio
from datetime import date,datetime,timezone
import fcntl
from pathlib import Path
from tempfile import TemporaryDirectory
from . import custody as c
from .base import DOC,DATA,ensure,encoded,output
from ..phase6g import g3 as g
from ..phase6f.f2 import csv_bytes

FIRST="6488bcc241c03c0bf606fc4b86275d9e30e8a0b1bf7a8e1cd6d5e07485dfe7e1"
LOCK=g.source.DOC/"F3_PROTOCOL.md"


def utc_day():
    return datetime.now(timezone.utc).date()


def stage(write,anchor):
    # Caller already holds the same F3 protocol lock as both earlier collectors.
    raw=c.q.read_files("holdout")
    report,entries=c.ledger("holdout",raw)
    ensure(c.digest(entries[2])==FIRST,"different first intake")
    n,head=c.compare(c.FOLDER,entries,anchor=anchor)
    ensure(n>=3,"original receipts lost")
    last_day=entries[n-1]["checkpoint"]
    before,remaining=g.snapshot(False,last_day)
    ensure(all(before[k]==v for k,v in report.items()),"concurrent change")
    today=utc_day()
    summary=c.rollup(report,today,before["recorded"],n,head,before["sealed"])
    if write and n<90:
        state,pending=g.snapshot(True,last_day)
        ensure(pending==remaining and all(state[k]==v for k,v in report.items()) and
               state["recorded_head"]==entries[-1]["checkpoint"],"UTC ledger mismatch")
        ensure(len(entries)<90 or state["sealed"] is True,"cannot issue last receipt before seal")
        n,head=c.compare(c.FOLDER,entries,anchor=anchor,write=True)
        summary=c.rollup(report,today,state["recorded"],n,head,state["sealed"])
    return summary,report,remaining


def intake(update=False,anchor=None):
    c.guard()
    with LOCK.open("rb") as fp:
        fcntl.flock(fp,(fcntl.LOCK_EX if update else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        summary,report,pending=stage(update,anchor)
        if update and summary["due_missing"]:
            # Limit to the set already mature at entry, including across a UTC midnight.
            try:
                asyncio.run(g.advance(pending[:summary["due_missing"]]))
            finally:
                summary,report,_=stage(True,summary["head"])
        return summary,report


def daily(report):
    c.account(report)
    rows=[]
    for day,row in report["days"].items():
        cells={f"{k}_{key}":row["coverage"][k][key] for k in c.q.KINDS
               for key in ("expected",*c.COUNTERS)}
        rows.append(dict(beijing=day,complete=row["complete"],**cells))
    return rows


def rehearsal():
    c.guard()
    source=c.q.read_files("history")
    results=[]
    with TemporaryDirectory() as temp:
        path=Path(temp).resolve()/"history"
        saved=None
        for n in (3,4,5,6,9,87,88,89,90):
            report,rows=c.ledger("history",source[:n])
            n1,head=c.compare(path,rows,anchor=saved,write=True,init=saved is None)
            ensure((n1,head)==c.compare(path,rows,anchor=head,write=True),"duplicate receipt")
            x=c.rollup(report,date(2026,12,16),n//3,n1,head,n==90)
            results.append(dict(files=n1,days=x["utc_recorded"],bj=x["bj_complete"],
                                tail=x["tail"]["perp"]["verified"],state=x["state"],
                                head=head,scored=x["scored"]))
            saved=head
    return dict(study="history",simulated=True,trials=results)


def main(argv=None):
    q=argparse.ArgumentParser(allow_abbrev=False)
    mode=q.add_mutually_exclusive_group()
    mode.add_argument("--update",action="store_true")
    mode.add_argument("--rehearse",action="store_true")
    q.add_argument("--anchor")
    q.add_argument("--daily",action="store_true")
    a=q.parse_args(argv)
    if a.rehearse:
        ensure(a.anchor is None and not a.daily,"rehearsal is isolated")
        x=rehearsal()
        output(DOC/"H3_rehearsal.json",encoded(x))
    else:
        x,report=intake(a.update,a.anchor)
        if a.daily:
            x["days"]=daily(report)
    print(encoded(x).decode(),end="")


if __name__=="__main__":
    main()
