"""Reconcile two same-source products without constructing future windows."""
import argparse
from decimal import Decimal as D
from io import BytesIO
from zipfile import ZipFile
from collections import Counter
from .base import DOC,DATA,locked,encoded,epoch,M,ensure,deliver
from . import inputs,minutes,sampling as s

REV="99dcc7c0e2d304152c1e791e746f646382c26954f3d8f6fd03f7bbfe6be0b28b"
COLUMNS="utc minute_ms trades kline_count linked_gap grid_gap ohlc_equal count_equal".split()


def checks():
    locked(DOC/"I1_AMENDMENT.md",REV,16384)


def bucket(ticks):
    result={}
    gaps=[]
    previous=None
    for ts,seq,p,*_ in ticks:
        if previous and seq>previous[1]+1:
            gaps.append((previous[0],ts))
        previous=(ts,seq)
        at=ts//M*M
        price=D(p.decode("ascii"))
        if not price.is_finite() or price<=0:
            raise ValueError("invalid trade price")
        v=result.get(at)
        if v is None:
            result[at]=[price,price,price,price,1]
        else:
            if price>v[1]:
                v[1]=price
            if price<v[2]:
                v[2]=price
            v[3]=price
            v[4]+=1
    return result,gaps


def affected(gaps,calendar):
    marked=set()
    grid=set()
    for a,b in gaps:
        ensure(a<=b,"unsorted boundary")
        marked.update(range(a//M*M,b//M*M+M,M))
        for t in range(a//10000*10000,b//10000*10000+10000,10000):
            if a<t+2000 and b>=t and calendar[t]!="unbracketed":
                grid.add(t)
    ensure(grid=={t for t,r in calendar.items() if r=="id_gap"},"gap location mismatch")
    return marked,grid


def reconcile(day,raw,bars,decisions,minute_pin):
    with ZipFile(BytesIO(raw)) as pack,pack.open(pack.namelist()[0]) as f:
        info=Counter()
        built,gaps=bucket(s.stream(f,epoch(day),info))
    marked,grid=affected(gaps,decisions)
    z,_=minutes.files(day)
    body=locked(z,minute_pin,512*1024)
    with ZipFile(BytesIO(body)) as pack,pack.open(pack.namelist()[0]) as f:
        next(f)
        lookup={int(parts[0]):int(parts[8]) for parts in (line.split(b",") for line in f)}
    ensure(len(lookup)==len(bars),"missing bars")
    out=[]
    for at in range(epoch(day),epoch(day)+1440*M,M):
        v=built.get(at)
        same=bool(v and bars.get(at) and tuple(v[:4])==bars[at])
        equal=bool(v and lookup.get(at)==v[4])
        out.append(dict(utc=str(day),minute_ms=at,trades=v[4] if v else None,kline_count=lookup.get(at),
                        linked_gap=at in marked,grid_gap=sum(t in grid for t in range(at,at+M,10000)),
                        ohlc_equal=same,count_equal=equal))
    return out,dict(trades=info["trades"],id_jumps=len(gaps),grid_gaps=len(grid),exposed=len(marked),
                    price_diff=sum(not x["ohlc_equal"] for x in out),
                    count_diff=sum(not x["count_equal"] for x in out),
                    price_diff_exposed=sum(x["linked_gap"] and not x["ohlc_equal"] for x in out))


def run(record=False):
    decisions={int(r["ms"]):r["reason"] for r in inputs.calendar()}
    checks()
    ensure(len(decisions)==69120,"grid coverage")
    rows=[]
    info={}
    for d,tape,_,bars,meta in inputs.checked():
        daily={t:decisions[t] for t in range(epoch(d),epoch(d)+s.DAY,10000)}
        part,counts=reconcile(d,tape,bars,daily,meta["hashes"][2])
        z,_=minutes.files(d)
        locked(z,meta["hashes"][2],512*1024)
        rows.extend(part)
        info[str(d)]=counts
        print(d,counts,flush=True)
    total=dict(sum((Counter(v) for v in info.values()),Counter()))
    total={k:total.get(k,0) for k in next(iter(info.values()))}
    ensure(len(rows)==11520 and total["grid_gaps"]==909 and total["id_jumps"]==4912
           and total["trades"]==47409784,"input coverage")
    deliver({DATA/"minute_check.csv":s.table(rows,COLUMNS),
             DOC/"I1_quality.json":encoded(dict(days=info,total=total))},record)
    print(total)


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    run(p.parse_args().record)
