"""Offline evidence for one attended generation. A pair or a rescue cannot qualify."""
import argparse
import json
import os
from . import cold, release, trial
from .wire import LINE, HEX, encode, digest, ensure


def document(path,limit=2048):
    raw=cold.read_file(path,limit)
    item=json.loads(raw)
    ensure(encode(item)==raw,"noncanonical receipt")
    return item


def evidence(store,slot,key,raw,report,after):
    folder=store.root/"trial"
    first=document(folder/"first-day")
    ensure(type(first) is int and slot in (first,first+1),"wrong trial day")
    cards={}
    def event(ref,action):
        ensure(type(ref) is str and HEX.fullmatch(ref),"invalid observation key")
        item=document(folder/(ref+".json"),LINE)
        ensure(digest(encode(item))==ref and item["slot"]==slot and item["action"]==action,
               "wrong observation")
        summary=trial.validate_window(item["rows"],full=action in ("before","after"))
        for x in item["rows"]:
            for t,v,g in x["cards"]:
                ensure(cards.setdefault(t,(v,g))==(v,g),"changed card between windows")
        ensure(trial.beijing_day(summary["first"])==trial.beijing_day(summary["last"])==slot,
               "cross-day observation")
        return item,summary

    proof=release.verify_restored(store,"db",key,raw,report)
    ensure(proof["scope"]=="full" and proof["raw"]==raw and proof["anchor"]==key,
           "incomplete recovery")
    binding=None
    previous=None
    windows=[]
    def note(ref,s):
        nonlocal previous
        ensure(s["binding"]==binding,"changed collector")
        gap=None if previous is None else s["first"]-previous
        ensure(gap is None or gap>=0,"overlapping observation")
        previous=s["last"]
        windows.append(dict(receipt=ref,first=s["first"],last=s["last"],gap_ms=gap))
    baseline=None
    for kind,action,anchor,stamp in [("databases","db",key,proof["source_at"]),
                                     ("raw","raw",raw,proof["raw_at"])]:
        done=document(folder/f"{slot}-{kind}.ok")
        ref=done["digest"]
        item,summary=event(ref,action)
        result=item["result"]
        ensure(done["anchor"]==result["anchor"]==anchor and result["at"]==stamp and
               summary["first"]<=stamp<=summary["last"] and len(item["rows"])>=2,
               "unbound transfer")
        if action=="db":
            ensure(result["kind"]=="db" and all(stamp<=a<=b<=summary["last"]
                   for a,b in proof["times"].values()),"unobserved copy")
        if item["baseline"]!=baseline or baseline is None:
            baseline=item["baseline"]
            before,pre=event(baseline,"before")
            if binding is None:binding=pre["binding"]
            ensure(before["baseline"] is None,"unexpected precondition")
            note(baseline,pre)
        ensure(0<=summary["first"]-pre["last"]<=4*3600000,"stale observation")
        note(ref,summary)
    ending,post=event(after,"after")
    ensure(ending["baseline"]==baseline and post["last"]<=cold.timestamp()+30000
           and 0<=post["first"]-previous<=120000,
           "unrelated end observation")
    note(after,post)
    return dict(slot=slot,restored=True,db=key,raw=raw,report=report,after=after,
                binding=binding,windows=windows,gap_free=None)


def check_prior(folder,slot):
    item=document(folder/f"{slot}.accepted",10000)
    ensure(item["slot"]==slot and item["restored"] is True,"unverified first day")
    store=cold.Store(folder.parent,readonly=True)
    ensure(item==evidence(store,slot,item["db"],item["raw"],item["report"],item["after"]),
           "changed trial evidence")
    return item["binding"]


def seal(store,slot,key,raw,report,after):
    with store.lock("trial"),store.lock("daily"),store.lock("db"),store.lock("raw"):
        item=evidence(store,slot,key,raw,report,after)
        folder=store.root/"trial"
        if slot!=document(folder/"first-day"):
            ensure(item["binding"]==check_prior(folder,slot-1),"baseline identity changed")
        data=encode(item)
        cold.fresh(folder/f"{slot}.accepted",data)
        return dict(sha256=digest(data),**item)


def main():
    os.umask(0o077)
    cli=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    cli.add_argument("--slot",type=int,required=True)
    for name in ("db","raw","report","after"):
        cli.add_argument("--"+name,required=True)
    a=cli.parse_args()
    print(json.dumps(seal(cold.Store(),a.slot,a.db,a.raw,a.report,a.after)))


if __name__=="__main__":
    main()
