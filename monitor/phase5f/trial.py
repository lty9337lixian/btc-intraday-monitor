"""One attended preservation step, never a scheduler or production deployer."""
import argparse
from contextlib import contextmanager
from pathlib import Path
import os
import json
import subprocess
from . import cold, db
from .wire import GIB, LINE, ensure, digest, encode, fetch, HEX, public_error


def beijing_day(t):
    return (t+8*3600000)//86400000


def local_volume(root):
    """Native local volume only. Refuse linked, ubiquitous or File Provider locations."""
    from ctypes import CDLL, c_void_p as P, c_char_p as S, c_bool as B, c_long as L, byref
    lib=CDLL('/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation')
    url=lib.CFURLCreateFromFileSystemRepresentation
    url.argtypes=[P,S,L,B]
    url.restype=P
    value=lib.CFURLCopyResourcePropertyForKey
    value.argtypes=[P,P,P,P]
    value.restype=B
    release=lib.CFRelease
    release.argtypes=[P]
    release.restype=None
    flag=lambda v:P.in_dll(lib,'kCFBoolean'+v).value
    ensure(root.resolve(strict=True)==root and root==cold.BASE, "unexpected local destination")
    for p in (root,*root.parents):
        if p==Path.home():break
        attrs=subprocess.check_output(["/usr/bin/xattr",str(p)],timeout=5,text=True).splitlines()
        ensure(not set(p.parts).intersection({'CloudStorage','Mobile Documents','.fileprovider'})
               and not any(k.lower().startswith(('com.apple.fileprovider','com.apple.icloud'))
                           for k in attrs), "sync provider detected")
        x=os.fsencode(p)
        ref=url(None,x,len(x),True)
        ensure(bool(ref),"unknown volume")
        try:
            for k,accepted in [('VolumeIsLocal',{flag('True')}),('IsUbiquitousItem',{flag('False'),None})]:
                obj=P()
                ensure(value(ref,P.in_dll(lib,'kCFURL'+k+'Key'),byref(obj),None),
                       "unknown storage provider")
                if obj.value:release(obj)
                ensure(obj.value in accepted,"cloud or nonlocal volume")
        finally:
            release(ref)


def overdue_cards(first,last,known):
    """Only require publication when the full 15–17 s allowance falls inside (first,last]."""
    start=(first-15000)//60000*60000+60000
    return [t for t in range(start,last-17000+1,60000) if t not in known]


def validate_window(rows,binding=None,*,full=False):
    ensure(rows and (not full or len(rows)>=30),"missing samples")
    expected=binding or rows[0]["binding"]
    ensure(type(expected) is str and HEX.fullmatch(expected),"bad identity")
    times=[x["ms"] for x in rows]
    ensure(all(0<=b-a<=45000 for a,b in zip(times,times[1:])),"monitoring interruption")
    if full:ensure(599000<=times[-1]-times[0]<=750000,"incomplete observation")
    ensure(not rows[-1].get("pending"),"unresolved trade gap")
    cards={}
    for x in rows:
        ensure(x["binding"]==expected and x["valid"]>=45 and max(x["backlog"])<1000,
               "monitor identity or pressure")
        ensure(x["cards"] and 0<=x["ms"]-x["cards"][0][0]<=100000,"stale card")
        for t,v,g in x["cards"]:
            ensure(t%60000==0 and t+15000<=g<=v<=min(x["ms"],t+17000)
                   and cards.setdefault(t,[v,g])==[v,g],"bad minute timing")
    ensure(max(cards)-min(cards)==(len(cards)-1)*60000,"missing minute")
    ensure(not overdue_cards(times[0],times[-1],cards),"minute delay or gap")
    return dict(binding=expected,first=times[0],last=times[-1],observations=len(rows),
                min_valid=min(x["valid"] for x in rows),max_queue=max(max(x["backlog"]) for x in rows),
                min_free=min(x["free"] for x in rows),max_load=max(x["load"] for x in rows),
                extra_ms=[[t,cards[t][0]-t-15000] for t in sorted(cards)])


def watch(store):
    rows=[]
    with store.lock("transfer"), cold.channel("watch",[]) as stream:
        for _ in range(50):
            row=fetch(stream)
            if "done" in row:
                ensure(row==dict(done=digest(encode(rows))),"bad watch digest")
                break
            rows.append(row)
            ensure(abs(cold.timestamp()-row["ms"])<=30000,"stale observation")
            if len(rows)%5==1:
                print("observation",len(rows),row["ms"],row["valid"],row["backlog"],flush=True)
        else:raise ValueError("watch too long")
    return rows


@contextmanager
def tracing(binding,rows):
    token=cold.TRACING.set((binding,rows))
    try:yield
    finally:cold.TRACING.reset(token)


def read_baseline(folder,key,*,limit=True):
    ensure(type(key) is str and HEX.fullmatch(key),"baseline digest required")
    raw=cold.read_file(folder/(key+".json"),LINE)
    ensure(digest(raw)==key,"baseline digest changed")
    item=json.loads(raw)
    ensure(item["action"]=="before" and raw==encode(item),"invalid baseline")
    summary=validate_window(item["rows"],full=True)
    ensure(item["slot"]==beijing_day(summary["first"])==beijing_day(summary["last"]),
           "cross-day observation")
    now=cold.timestamp()
    if limit:
        ensure(0<=now-summary["last"]<=4*3600000 and beijing_day(now)==beijing_day(summary["last"]),
               "expired baseline")
    return summary,item["rows"][-1]


def store_result(folder,item):
    data=encode(item)
    key=digest(data)
    cold.fresh(folder/(key+".json"),data)
    return key


RETRYABLE={"host pressure","memory pressure","load pressure","already busy WAL","WAL pressure",
           "disk guard","read view deadline","snapshot reserve","backup time","sqlite busy",
           "truncated or oversized header","truncated payload","remote transfer failed","recent trade gap",
           "unresolved trade gap","recent collector warning","clock gap","trade backlog or delay",
           "book or archive stale","minute delay or gap"}


def permit(folder,slot,kind,baseline,prior,retry):
    # Both channels stop together. An unclassified cut-off (including a killed
    # client) needs manual reconciliation, never an automatic retry.
    first=folder/"first-day"
    if not first.exists():cold.fresh(first,encode(slot))
    initial=json.loads(cold.read_file(first,64))
    ensure(slot in (initial,initial+1),"outside trial days")
    if slot!=initial:
        from .acceptance import check_prior
        ensure(check_prior(folder,initial)==prior["binding"],"baseline identity changed")
    if retry:
        ensure(not any(os.path.lexists(folder/f"{slot}-{part}.retry")
                       for part in ("databases","raw")),"attempt exhausted")
    for part in ("databases","raw"):
        other=folder/f"{slot}-{part}"
        if not os.path.lexists(other):continue
        if os.path.lexists(str(other)+".ok"):
            ensure(kind!=part,"step already completed")
            continue
        fail=json.loads(cold.read_file(Path(str(other)+".failed"),1024))
        ensure(kind==part and not os.path.lexists(str(other)+".retry") and fail["reason"] in RETRYABLE and
               fail["baseline"]!=baseline and prior["first"]>fail["at"],
               "check previous attempt before retry")
    attempt=folder/f"{slot}-{kind}"
    ensure(os.path.lexists(attempt)==retry,"check previous attempt before retry")
    if retry:attempt=Path(str(attempt)+".retry")
    ensure(not os.path.lexists(attempt),"attempt exhausted")
    return attempt


def run(store,action,baseline=None,*,retry=False):
    ensure(action in ("before","db","pair","raw","after"),"bad step")
    ensure((action=="before")== (baseline is None),"invalid baseline choice")
    with store.lock("trial"),store.lock("daily"):
        folder=cold.private(store.root/"trial")
        slot=beijing_day(cold.timestamp())
        if baseline:
            prior,last=read_baseline(folder,baseline,limit=action!="after")
            binding=prior["binding"]
        else:binding=None
        if action in ("before","after"):
            rows=[]
            with tracing(binding,rows):
                rows=watch(store)
            summary=validate_window(rows,binding,full=True)
            result={}
        else:
            need=last["raw"]+sum(last["sizes"].values())
            cold.room(store.root,2*need+10*GIB)
            kind="raw" if action=="raw" else "databases"
            attempt=permit(folder,slot,kind,baseline,prior,retry)
            cold.fresh(attempt,encode(dict(at=cold.timestamp(),action=action,baseline=baseline)))
            rows=[]
            try:
                with tracing(binding,rows):
                    if action=="raw":result=cold.raw(store)
                    else:result=db.database_run(store,pair_only=action=="pair")
                summary=validate_window(rows,binding)
            except Exception as exc:
                cold.fresh(Path(str(attempt)+".failed"),encode(dict(at=cold.timestamp(),
                           baseline=baseline,reason=public_error(exc))))
                raise
        item=dict(action=action,baseline=baseline,rows=rows,result=result,slot=slot)
        key=store_result(folder,item)
        if action not in ("before","after"):
            cold.fresh(folder/f"{slot}-{kind}.ok",encode(dict(digest=key,anchor=result["anchor"])))
        return dict(action=action,receipt=key,summary=summary,result=result)


def main():
    os.umask(0o077)
    cli=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    cli.add_argument("step",choices=("before","db","pair","raw","after"))
    cli.add_argument("--baseline")
    cli.add_argument("--retry",action="store_true",help="仅在排除可恢复故障并完成退避后使用一次")
    opt=cli.parse_args()
    try:
        store=cold.Store()
        local_volume(store.root)
        print(json.dumps(run(store,opt.step,opt.baseline,retry=opt.retry)),flush=True)
    except Exception as e:
        print("trial_halted",public_error(e),flush=True)
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
