"""Additional denominator audit requested at review. Primary outputs are unchanged."""
import argparse
from collections import Counter
import csv
from decimal import Decimal as D
from io import BytesIO,StringIO
from statistics import fmean
from zipfile import ZipFile
from datetime import date
from .base import DOC,DATA,prior,OLD,index,encoded,locked,output,ensure,strict_json
from . import reaction as r,trade_paths as tape,collect as c
from .movement import FIXED
from ..phase6f.archives import DAY,verify

PIN="e17f707de51342ebacfb67b1aac19de8f03e1246857853386aca4f8097060308"
STATES=("ok","empty","balanced","stale","unbracketed","id_gap")


def counts(values,states=STATES):
    a=Counter(values)
    ensure(set(a)<=set(states),"unknown exclusion")
    return {k:a[k] for k in states}


def pre(series,t0,count=8640):
    """No P7 requirement. Wait for the bounding trade at or after the second second."""
    it=iter(series)
    x=next(it,None)
    previous=None
    for t in range(t0,t0+10000*count,10000):
        while x is not None and x[0]<t:
            previous,x=x,next(it,None)
        left=previous
        n=0
        net=D(0)
        while x is not None and x[0]<t+2000:
            net+=tape.positive(x[2])*tape.positive(x[3])*(-1 if x[4] else 1)
            previous,x=x,next(it,None)
            n+=1
        if left is None or x is None:
            yield dict(ms=t,status="unbracketed")
        elif x[1]-left[1]!=n+1:
            yield dict(ms=t,status="id_gap")
        elif not n:
            yield dict(ms=t,status="empty")
        elif not net:
            yield dict(ms=t,status="balanced")
        elif t-left[0]>1000 or t+2000-previous[0]>1000:
            yield dict(ms=t,status="stale")
        else:
            yield dict(ms=t,status="ok",late_boundary=x[0]>=t+7000,net=net,
                       **r.classify(net,tape.positive(left[2]),tape.positive(previous[2])))
    for _ in it:
        pass


def raw_csv(name):
    f,h,_=FIXED[name]
    return list(csv.DictReader(StringIO(locked(DATA/f,h,32*1024**2).decode())))


def compare(pre_rows,final):
    by_condition={}
    for early,done in zip(pre_rows,final,strict=True):
        ensure(early["ms"]==int(done["ms"]),"grid difference")
        if done["status"]=="ok":
            ensure(early["status"]=="ok" and early["net"]==D(done["net"])
                   and all(early[k]==done[k] for k in ("initial","side","size")),"survivor changed")
        if early["status"]!="ok":
            continue
        key=early["size"]+"_"+early["initial"]
        by_condition.setdefault(key,[]).append(done)
    detail={}
    for k,rows in by_condition.items():
        n=len(rows)
        states=counts(x["status"] for x in rows)
        dropped=n-states["ok"]
        successes=sum(x["outcome"]=="along" for x in rows if x["status"]=="ok")
        detail[k]=dict(before=n,after=states["ok"],dropped=dropped,states=states,along=successes,
                       bounds_pct=[100*successes/n,100*(successes+dropped)/n])
    return dict(n=len(final),early=counts(x["status"] for x in pre_rows),
                late_boundary=sum(x.get("late_boundary",False) for x in pre_rows),
                final=counts(x["status"] for x in final),detail=detail)


def by_segment(rows):
    counts_by_size={}
    for size in r.SIZES:
        residual=[x for x in rows if x["size"]==size and x["initial"]=="still"]
        blocks=Counter(x["segment"] for x in residual)
        wins=Counter(x["segment"] for x in residual if x["outcome"]=="along")
        large=[v for v,n in blocks.items() if n>=3]
        def average(select):
            return fmean(wins[k]/blocks[k] for k in select)*100 if select else None
        counts_by_size[size]=dict(n=len(residual),along=sum(wins.values()),segments=len(blocks),
            overall_pct=100*sum(wins.values())/len(residual) if residual else None,
            one_or_two=len(blocks)-len(large),at_least_three=len(large),
            segment_pct=average(list(blocks)),three_pct=average(large))
    return counts_by_size


def book_check():
    f=index(prior.OLD/"docs/runbooks/phase6f_20261226/SHA256SUMS",prior.OLD_PIN)
    g=r.baseline()
    old=[]
    for path,refs in ((OLD/"runtime/phase6f_20261226/f2.csv",f),(prior.DATA/"fine.csv",g)):
        old.append(list(csv.DictReader(StringIO(locked(path,refs[path],300000).decode()))))
    with (DATA/"pairs.csv").open() as stream:
        current=list(csv.DictReader(stream))
    before=old[0]+old[1]+current
    final=raw_csv("books")
    keys={int(x["ms"]) for x in before}
    ensure(len(before)==len(keys)==435 and len(final)==433 and
           {x["ms"] for x in before if x["status"]=="ok"}=={x["ms"] for x in final},"book denominator")
    ages=[int(x["ms"])+j*1000-int(x[f"at{j}"]) for x in final for j in (0,2,7)]
    ensure(0<min(ages)<=max(ages)<=500,"old or late observation")
    return dict(batches=[len(a) for a in (*old,current)],n=len(before),
                reasons=counts((x["status"] for x in before),("ok","empty","balanced","trade_gap",
                       "depth_gap","stale","uncovered","empty_before")),max_age=max(ages),
                max_gap=max(int(x["max_gap_ms"]) for x in before if x["status"]=="ok"),
                by_size=by_segment(final))


def run(record=False):
    locked(DOC/"H2_GATE.md",PIN,8192)
    early=[]
    for day,f,q,h,k in tape.archives():
        raw=locked(f,h,100*1024**2) if h else c.contents(f,64*1024**2)
        verify(raw,locked(q,k,512) if k else c.contents(q,512),f.name)
        t=(day-date(1970,1,1)).days*DAY
        counter=dict(trades=0,id_jumps=0)
        with ZipFile(BytesIO(raw)) as z,z.open(f.stem+".csv") as stream:
            early.extend(pre(tape.records(stream,t,counter),t))
    ensure(len(early)==69120,"missing days")
    result=dict(trades=compare(early,raw_csv("trades")),books=book_check())
    output(DOC/"H2_selection.json",encoded(result),record)
    return result


if __name__=="__main__":
    q=argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--record",action="store_true")
    print(run(q.parse_args().record)["books"])
