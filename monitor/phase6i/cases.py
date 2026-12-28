"""Enrich locked A selections after the display schedule has been fixed."""
import argparse
from bisect import bisect_left
import csv
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
from io import BytesIO,TextIOWrapper
from zipfile import ZipFile
from . import context,slots,minutes,inputs,forecast,sampling
from .base import DATA,DOC,M,ensure,deliver,encoded,epoch,locked,strict_json

PIN="7115b8bd4f9d333c4e692d89f298fd289a71264ebbdee6dfb18537358cc1e882"
BJ=timezone(timedelta(hours=8))


def clock(t,fmt="%H:%M:%S"):
    return datetime.fromtimestamp(t/1000,BJ).strftime(fmt)


def orderbook(t,frames,times):
    samples=[]
    prior=None
    for at in (t,t+30000,t+60000):
        i=bisect_left(times,at)-1
        key=times[i] if i>=0 else None
        if key is None or at-key>35000:
            why="unavailable"
        elif key==prior:
            why="no_new_frame"
        elif frames[key] is None:
            why="invalid"
        else:
            why="ok"
        bid,ask=frames[key] if why=="ok" else (None,None)
        samples.append(dict(at=at,stamp=key,reason=why,bid=bid,ask=ask))
        prior=key
    return samples


def context_at(t,markets,times):
    m=t//M*M
    g=t//(5*M)*(5*M)
    before=markets["oi"].get(g-15*M)
    now=markets["oi"].get(g)
    def info(k):
        bar=markets[k].get(m)
        return None if bar is None else dict(close=bar.close,flow=bar.flow)
    return dict(minute_end=m,spot=info("spot"),perp=info("perp"),oi_start=g-15*M,
                oi_end=g,oi_before=before,oi_now=now,
                oi_delta=(now-before if None not in (before,now) else None),
                depth=orderbook(t,markets["depth"],times))


def strings(obj):
    if isinstance(obj,D):
        return str(obj)
    if isinstance(obj,dict):
        return {k:strings(v) for k,v in obj.items()}
    if isinstance(obj,(list,tuple)):
        return list(map(strings,obj))
    return obj


def pair_sources():
    markets=context.load()
    locked(DOC/"I3_inputs.json",PIN,16384)
    markets["perp"]={}
    index=strict_json((DOC/"I1_inputs.json").read_bytes())
    for d,line in zip(forecast.TEST,index[3:],strict=True):
        z,_=minutes.files(d)
        body=locked(z,line["hashes"][2],524288)
        with ZipFile(BytesIO(body)) as pack,pack.open(pack.namelist()[0]) as f:
            reader=csv.reader(TextIOWrapper(f,encoding="ascii",newline=""),strict=True)
            values=minutes.market.parse(reader,"perp",epoch(d))
            ensure(markets["perp"].keys().isdisjoint(values),"repeated bar")
            markets["perp"].update(values)
    return markets


def make():
    picked=slots.run()
    markets=pair_sources()
    stamps=sorted(markets["depth"])
    calendar={int(x["ms"]):x for x in inputs.calendar() if x["reason"]=="chosen"}
    raw=inputs.price_days()
    with (DATA/"evaluated.csv").open(newline="") as stream:
        results=list(csv.DictReader(stream))
    scored={int(r["ms"]):r for r in results}
    ensure(len(scored)==len(results)==945,"bad score table")
    cut=D(strict_json((DOC/"I2_model.json").read_bytes())["cut_bp"])
    cases=[]
    for item in picked:
        t=item["ms"]
        x=calendar[t]
        y=scored[t]
        ensure(y["marked_a"]=="1" and all(x[k]==y[k] for k in ("ms","day","right","start","end")),
               "wrong event")
        m=t//M*M
        start=int(x["start"])
        bars=raw[x["day"]]
        bp=sampling.span(bars,start)
        high=None if bp is None else int(bp>cut)
        ensure((bp==D(y["range_bp"]) if y["range_bp"] else bp is None) and
               high==(int(y["high"]) if y["high"] else None),"display outcome mismatch")
        past=[bars.get(m+i*M) for i in range(-5,0)]
        future=[bars.get(start+i*M) for i in range(5)]
        fields="n buy sell net gross imbalance p0 p2 delay history_bp".split()
        node=dict(utc=x["day"],position=item["position"],t=t,right=int(x["right"]),
                  start=start,end=start+5*M,flow={k:x[k] for k in fields},
                  past=past,future=future,range_bp=bp,high=high,
                  touches_jump=y["exposed"]=="True",outside=y["outside"].split("|") if y["outside"] else [],
                  **context_at(t,markets,stamps))
        ensure(sampling.span(bars,m-5*M)==D(node["flow"]["history_bp"]),"background mismatch")
        cases.append(strings(node))
    return dict(version="6I-3-A-only",threshold=str(cut),cases=cases)


def run(record=False):
    result=make()
    rows=result["cases"]
    summary=dict(displayed=len(rows),evaluable=sum(r["high"] is not None for r in rows),
                 high=sum(r["high"]==1 for r in rows),jump=sum(r["touches_jump"] for r in rows),
                 outside=sum(bool(r["outside"]) for r in rows),
                 pairs=sum(None not in (r["spot"],r["perp"]) for r in rows),
                 oi=sum(r["oi_delta"] is not None for r in rows),
                 valid_frames=sum(y["reason"]=="ok" for r in rows for y in r["depth"]))
    deliver({DATA/"recap.json":encoded(result),DOC/"I3.json":encoded(summary)},record)
    return result,summary


if __name__=="__main__":
    q=argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--record",action="store_true")
    print(run(q.parse_args().record)[1])
