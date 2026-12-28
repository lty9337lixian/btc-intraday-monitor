"""Per-file local receipts and strict, price-free denominator accounting."""
from datetime import date,timedelta
import re
from .base import DOC,DATA,prior,locked,ensure,encoded,sha256,publish,baseline
from ..phase6g import calendar_quality as q

PIN="657a94f7ed6e7f2a7887e097373fe9f8537f458af77c21196c69c819f1e6d6c5"
GATE="e17f707de51342ebacfb67b1aac19de8f03e1246857853386aca4f8097060308"
ORIGINAL_HEAD="4cd1b472cd6acf07ef35a9e628de8657a8da6165c6dcaf2232f5d94184f42fe9"
FOLDER=DATA/"archive_receipts"
COUNTERS = ("verified","not_received","absent","unavailable")


def guard():
    refs=baseline()
    q.guard()
    locked(DOC/"H3_PROTOCOL.md",PIN,8192)
    locked(DOC/"H2_GATE.md",GATE,8192)
    for f in (prior.DOC/"G3_at_delivery.json",prior.DOC/"G3_PROTOCOL.md"):
        locked(f,refs[f],16384)


def digest(obj):
    return sha256(encoded(obj)).hexdigest()


def measure(c,n):
    ensure(set(c)=={"expected",*COUNTERS} and all(type(x) is int and x>=0 for x in c.values())
           and c["expected"]==n==sum(c[k] for k in COUNTERS),"coverage count mismatch")


def account(report):
    ensure(report["scored"] is False,"outcomes disabled")
    count=report["archive_count"]
    ensure(type(count) is int and 0<=count<=90 and report["remaining"]==90-count
           and report["complete_utc"]==count//3 and report["all_inputs"] is (count==90),
           "wrong number of inputs")
    t0=date.fromisoformat(report["start"])
    calendar=[(t0+timedelta(days=i)).isoformat() for i in range(28)]
    ensure(list(report["days"])==calendar and report["last"]==calendar[-1],"calendar change")
    days=list(report["days"].values())
    complete=0
    for row in days:
        v=row["coverage"]
        for k,n in (("spot",1440),("perp",1440),("oi",292)):
            measure(v[k],n)
        ok=all(v[k]["verified"]==v[k]["expected"] for k in q.KINDS)
        ensure(row["complete"] is ok,"incorrect completeness")
        complete+=ok
    ensure(complete==report["days_available"],"day total")
    for k in ("spot","perp"):
        measure(report["warmup"][k],1440)
        measure(report["tail"][k],62)
        measure(report["full"][k],41822)
        for metric in COUNTERS:
            ensure(report["full"][k][metric]==report["warmup"][k][metric]+
                   sum(row["coverage"][k][metric] for row in days)+report["tail"][k][metric],
                   "minute partitions disagree")
    measure(report["full"]["oi"],8068)
    if report["study"]=="holdout":
        ensure(calendar[0]=="2026-12-27" and calendar[-1]=="2027-01-23"
               and report["tail_end"]=="2027-01-24 01:02","holdout dates")


def ledger(study,files):
    status,days=q.report(study,files)
    account(status)
    prior_hash=digest([PIN,GATE,q.PIN,q.source.PIN,study])
    expected=[]
    tip=None
    for n,(d,kind,values,meta) in enumerate(files,1):
        ensure(meta["present"]==len(values) and meta["available"]==sum(values.values())
               and all(type(x) is bool for x in values.values()),"inconsistent source stats")
        if n%3==0:
            tip=digest(days[n//3-1])
        entry=dict(protocol=PIN,study=study,number=n,input=meta,previous=prior_hash,
                   checkpoint=tip,grid=digest(sorted(values.items())))
        expected.append(entry)
        prior_hash=digest(entry)
    if study=="holdout":
        ensure(len(expected)>=3 and expected[2]["checkpoint"]==ORIGINAL_HEAD,"lost seed day")
    return status,expected


def compare(folder,entries,*,anchor=None,write=False,init=False):
    ensure(folder.resolve()==folder and not folder.is_symlink(),"linked receipt folder")
    names=[f"{i:03}.json" for i in range(1,len(entries)+1)]
    if init:
        ensure(write and anchor is None and not folder.exists(),"not a new ledger")
        folder.mkdir(mode=0o700)
    ensure(folder.is_dir(),"missing receipt folder")
    seen=sorted(p.name for p in folder.iterdir())
    ensure(seen==names[:len(seen)],"lost input or noncontiguous ledger")
    hashes=[digest(v) for v in entries]
    for i,name in enumerate(seen):
        locked(folder/name,hashes[i],16384)
    if anchor is not None:
        ensure(type(anchor) is str and re.fullmatch("[0-9a-f]{64}",anchor)
               and anchor in hashes[:len(seen)],"previous head not found")
    if write:
        for i in range(len(seen),len(names)):
            path=folder/names[i]
            publish(path,encoded(entries[i]))
            locked(path,hashes[i],16384)
    n=len(names) if write else len(seen)
    return n,hashes[n-1] if n else None


def rollup(report,today,recorded,receipts,head,sealed):
    account(report)
    plan=q.source.names(report["study"])
    n=report["archive_count"]
    ensure(len(plan)==90 and all(d<today for d,k,f in plan[:n]),"UTC day not closed")
    ensure(type(receipts) is int and type(recorded) is int and 0<=receipts<=n
           and receipts//3<=recorded<=n//3 and (not sealed or n==90),"missing recorded UTC day")
    ensure(receipts<90 or sealed is True,"final seal lost after last receipt")
    ensure((head is None and receipts==0) or (receipts>0 and type(head) is str
           and re.fullmatch("[0-9a-f]{64}",head)),"missing receipt head")
    due=sum(d<today for d,_,_ in plan[n:])
    clear=all(v["verified"]==v["expected"] for v in report["full"].values())
    stage=("await_day" if not due else "await_archive") if n<90 else (
           "await_seal" if not sealed or receipts<90 or recorded<30 else
           "manual_quality_review" if clear else "review_gaps")
    end=(plan[n][0]+timedelta(days=1)).isoformat()+" 08:00" if n<90 else None
    return dict(state=stage,study=report["study"],basis_utc=str(today),expected_archives=90,
                archives=n,due_missing=due,day_not_closed=90-n-due,
                required_utc=30,utc_complete=report["complete_utc"],utc_recorded=recorded,
                required_bj=28,bj_complete=report["days_available"],next_cutoff_bj=end,
                next_kind=report["next_kind"],next_utc=report["next_utc"],sealed=sealed,
                recorded_files=receipts,head=head,warmup=report["warmup"],tail=report["tail"],
                full=report["full"],scored=False)
