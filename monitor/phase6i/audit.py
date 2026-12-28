"""Reconcile input-only decisions with 6H without using P7 to select candidates."""
from collections import Counter,defaultdict
import csv
from decimal import Decimal as D
from statistics import median
from .base import DOC,DATA,DAYS,deliver,encoded,ensure,guard,h,strict_json,stamp,epoch
from . import sampling as s


def contrast(rows,mode):
    blocks=defaultdict(lambda:[[],[]])
    for row in rows:
        t=int(row["ms"])
        cell=(row["day"],t//3600000%24,row["side"])
        n=int(row["n"])
        if mode=="bin":
            cell+=(n.bit_length()-1,)
        elif mode=="exact":
            cell+=(n,)
        else:
            ensure(mode=="hour","invalid stratum")
        blocks[cell][int(row["size"]=="small")].append(int(row["outcome"]!="still"))
    both=[(a,b) for a,b in blocks.values() if a and b]
    n=sum(len(a) for a,b in both)
    obs=sum(sum(a) for a,b in both)
    comp=sum(len(a)*sum(b)/len(b) for a,b in both)
    return dict(cells=len(both),large=n,small=sum(len(b) for a,b in both),
                one_peer=sum(len(a) for a,b in both if len(b)==1),
                large_pct=obs*100/n if n else None,
                weighted_control_pct=comp*100/n if n else None,
                diff_pp=(obs-comp)*100/n if n else None)


def old_check(rows):
    with (h.DATA/"trade_paths.csv").open(newline="") as f:
        old=list(csv.DictReader(f))
    early=Counter()
    history=[]
    previous=strict_json((h.DOC/"H2_selection.json").read_bytes())["trades"]
    for a,b in zip(rows,old,strict=True):
        ensure(a["ms"]==b["ms"] and a["day"]==b["day"],"different calendar")
        if a["p2"] and a["reason"]!="moved":
            early["large" if abs(D(a["net"]))>=100000 else "small"]+=1
        if b["status"]=="ok":
            ensure(a["p2"] and a["n"]==b["n"] and all(D(a[k])==D(b[k]) for k in ("p0","p2","net")),
                   "2-second reference mismatch")
            if b["initial"]=="still":
                ensure(a["reason"]!="moved","wrong initial label")
                history.append(b)
    report={}
    for group in ("large","small"):
        subset=[r for r in history if r["size"]==group]
        check=previous["detail"][group+"_still"]
        ensure(early[group]==check["before"] and len(subset)==check["after"],"filtered reference")
        report[group]=dict(before=early[group],observed=len(subset),
                           moved=sum(x["outcome"]!="still" for x in subset),
                           median_count=median(int(x["n"]) for x in subset))
    report["comparisons"]={k:contrast(history,k) for k in ("hour","bin","exact")}
    return report


def review(rows):
    ensure(len(rows)==69120,"full grid required")
    strata=[]
    for i,d in enumerate(DAYS):
        block=rows[8640*i:8640*(i+1)]
        for j,x in enumerate(block):
            ensure(x["day"]==str(d) and int(x["ms"])==epoch(d)+10000*j,"missing slot")
        chosen=[r for r in block if r["reason"]=="chosen"]
        ensure(all(int(b["ms"])>=int(a["end"]) for a,b in zip(chosen,chosen[1:])),"overlap")
        eligible=[r for r in block if r["reason"] in ("overlap","chosen")]
        delays=[int(r["delay"]) for r in chosen]
        strata.append(dict(utc=str(d),all=len(block),before_spacing=len(eligible),chosen=len(chosen),
                           large=sum(abs(D(x["net"]))>=100000 for x in chosen),
                           buy=sum(D(x["net"])>0 for x in chosen),
                           median_delay=median(delays) if delays else None,
                           max_delay=max(delays,default=None)))
    return dict(version="6I-1-v1",reasons=s.splits(rows),comparison=old_check(rows),
                days=strata,scored=False)


def run(record=False):
    from .inputs import calendar
    rows=calendar()
    x=review(rows)
    deliver({DOC/"I1.json":encoded(x)},record)
    print(encoded(x).decode())


if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    run(p.parse_args().record)
