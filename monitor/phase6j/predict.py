"""Reconcile full public tapes, then produce immutable forward-only decisions."""
import argparse
import csv
from collections import Counter
from decimal import Decimal as D,localcontext
from io import BytesIO,TextIOWrapper
from zipfile import ZipFile
from . import base as b,baseline,sources
from .base import ensure,M,epoch
from ..phase6i import sampling as sample,quality,slots
from ..phase6f import market

INPUTS="e0b8909ecc9cd2e88bf005dc5b5987f96ccca1d7aa92ce4f0f5c82191b151e1a"
FIELDS="group day ms right start end history_bp p_a marked_a p_r marked_r outside cap_a cap_r".split()


def index():
    sources.guard()
    pins=b.strict_json(b.locked(sources.INDEX,INPUTS,32768))
    ensure(set(pins)==set(map(str,b.DAYS)),"unexpected dates")
    return pins


def opened(z,name,limit):
    info,=z.infolist()
    ensure(0<info.file_size<=limit and info.filename==name[:-4]+".csv","bad zip member")
    return z.open(info)


def bars(day,pin):
    raw,_,_=sources.read(day,"1m",pin)
    prices,counts={},{}
    with ZipFile(BytesIO(raw)) as z,opened(z,sources.paths(day,"1m")[0].name,2**20) as fp:
        it=csv.reader(TextIOWrapper(fp,encoding="ascii",newline=""),strict=True)
        ensure(next(it)==market.KL,"header")
        for i,row in enumerate(it):
            end,bar=market.minute(row,"perp",epoch(day))
            ensure(bar and end==epoch(day)+(i+1)*M,"minute missing or invalid")
            prices[end-M]=bar.open,D(row[2]),D(row[3]),bar.close
            counts[end-M]=int(row[8])
    ensure(len(prices)==1440,"minute count")
    return prices,counts


def reconcile(ticks,agg,gaps):
    last=None
    for v in ticks:
        ts,key,p=v[:3]
        if last and key!=last[1]+1:
            gaps.append((last[0],ts))
        last=v
        price=D(p.decode("ascii"))
        ensure(price.is_finite() and 0<price<10**8,"trade price")
        start=ts//M*M
        a=agg.get(start)
        if a is None:
            agg[start]=[price,price,price,price,1]
        else:
            if price>a[1]:
                a[1]=price
            if price<a[2]:
                a[2]=price
            a[3]=price
            a[4]+=1
        yield v


def check(agg,prices,counts):
    ensure(agg.keys()==prices.keys()==counts.keys(),"bar coverage")
    for t,row in agg.items():
        ensure(tuple(row[:4])==prices[t] and row[4]==counts[t],"same-source prices or count differ")


def scan(day,pins):
    prices,counts=bars(day,pins["1m"])
    raw,_,_=sources.read(day,"trades",pins["trades"])
    info=Counter()
    agg,gaps={},[]
    with ZipFile(BytesIO(raw)) as z,opened(z,sources.paths(day,"trades")[0].name,2**30) as f,localcontext() as ctx:
        ctx.prec=50
        stream=reconcile(sample.stream(f,epoch(day),info),agg,gaps)
        rows=sample.select(sample.windows(stream,epoch(day)),prices,day)
    ensure(len(rows)==8640 and len(gaps)==info["id_jumps"],"incomplete grid")
    check(agg,prices,counts)
    exposed,removed=quality.affected(gaps,{r["ms"]:r["reason"] for r in rows})
    report=dict(trades=info["trades"],jumps=len(gaps),exposed_minutes=len(exposed),
                grid_gaps=len(removed),reasons=sample.splits(rows),checked_minutes=len(agg))
    return rows,sorted(exposed),report


def cap(rows):
    for k in ("a","r"):
        marked=[dict(ms=x["ms"],day=x["day"],marked_a=str(x["marked_"+k])) for x in rows]
        for x,decision in zip(rows,slots.choose(marked),strict=True):
            x["cap_"+k]=int(decision["reason"]=="show")
    return rows


def project(rows,params,group):
    taken=[]
    for x in rows:
        if x["reason"]=="chosen":
            ensure(not taken or x["ms"]>=taken[-1]["end"],"overlap")
            taken.append(dict(group=group,**{k:x[k] for k in FIELDS[1:7]},**baseline.marks(params,x)))
    return cap(taken)


def run(record=False):
    pins=index()
    params=baseline.run()
    grid=[]
    projected=[]
    damage={}
    report={}
    for group,days in b.GROUPS.items():
        current=[]
        for day in days:
            rows,bad,info=scan(day,pins[str(day)])
            current.extend(rows)
            damage[str(day)]=bad
            report[str(day)]=info
            print(day,info["trades"],info["reasons"]["chosen"],flush=True)
        grid.extend(current)
        projected.extend(project(current,params,group))
    ensure(len(grid)==len(b.DAYS)*8640 and len({x["ms"] for x in grid})==len(grid),"calendar")
    files={b.DATA/"grid.csv":sample.table(grid),b.DATA/"exposed.json":b.encoded(damage),
           b.DOC/"J1_quality.json":b.encoded(report),b.DATA/"predictions.csv":sample.table(projected,FIELDS)}
    b.deliver(files,record)
    print({p.name:b.stamp(raw) for p,raw in files.items()})
    return projected


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    run(p.parse_args().record)
