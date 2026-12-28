"""Model-free measurements. Wall time in ms, monotonic time in ns."""
from bisect import bisect_left
from math import ceil
from statistics import median
from time import monotonic_ns,time_ns
from . import base as b
from .base import ensure

PIN="4ad879ea368d277a6b3bc06f45ad0ec9344102fbeceb0856787180b6ba6a4037"
FIRST="dfd9575ed57f07ea89cb03cf9d588b983628991f97d0fa097f3893b3d1108fb9"
FEED="d2b0fb79ac1ce71b1a7a8508cc9fd88f10aed326d60ceecb4576a9374da36b9e"
URL="wss://fstream.binance.com/public/ws/btcusdt@trade"
ORIGIN="https://fapi.binance.com/fapi/v1/time"
FOLDER=b.DATA/"pilot"
N=12
UNIT=1_000_000
LIMIT=3000*UNIT
WINDOW=10000
TYPES={"MARKET","NA","ADL","INSURANCE_FUND"}


def guard():
    b.locked(b.DOC/"J2_PROTOCOL.md",PIN,16384)
    b.locked(b.DOC/"J1.sha256",FIRST,32768)
    b.locked(b.DOC/"J1_DECISION.md","e2892ebb767c45a46e804f51d941c67a1f27041c677adb0f4d8d4c403b91c519",8192)
    b.locked(b.i.ROOT/"monitor/feed.py",FEED,65536)
    ensure(b.DATA.is_dir() and b.DATA.resolve()==b.DATA and not b.DATA.is_relative_to(b.ROOT)
           and all(not (p/".git").exists() and not (p/".git").is_symlink()
                   for p in (b.DATA,*b.DATA.parents)),"private folder")


def now():
    return [time_ns()//UNIT,monotonic_ns()]


def valid(point):
    return type(point) is list and len(point)==2 and all(type(i) is int and i>0 for i in point)


def elapsed(a,z):
    ensure(valid(a) and valid(z) and z[1]>=a[1],"monotonic order")
    return (z[1]-a[1])/UNIT


def limits(handshake,i):
    ensure(type(i) is int and 0<=i<N and valid(handshake),"index")
    start=(handshake[0]//WINDOW+1+i)*WINDOW
    end=start+WINDOW
    return start,end,handshake[1]+(end-handshake[0])*UNIT+LIMIT


def parse(data,arrived):
    ensure(type(data) is dict and data.get("s")=="BTCUSDT" and data.get("e")=="trade" and
           data.get("X") in TYPES and valid(arrived),"envelope")
    k,t,e=(data.get(x) for x in ("t","T","E"))
    ensure(all(type(i) is int and i>0 for i in (t,e,k)) and 0<=e-t<=5000 and
           abs(e-arrived[0])<=60000,"tick clock")
    return [k,t,e,data["X"],arrived]


def ordered(ticks,v):
    return not ticks or (v[0]>ticks[-1][0] and v[1]>=ticks[-1][1])


def inspect(ticks,h,i):
    start,end,due=limits(h,i)
    a=bisect_left(ticks,start,key=lambda x:x[1])
    z=bisect_left(ticks,end,key=lambda x:x[1])
    if z==len(ticks) or ticks[z][4][1]>=due:
        return None
    jumps=sum(ticks[k][0]!=ticks[k-1][0]+1 for k in range(max(1,a),z+1))
    unusual=sum(v[3]!="MARKET" for v in ticks[a:z])
    status="no_left" if not a else "jump" if jumps else "empty" if a==z else "ok"
    return dict(status=status,n=z-a,left=a-1 if a else None,right=z,jumps=jumps,other=unusual)


def accept(out,kind,at):
    sent=out["sent"]
    ensure(kind in ("received","paint") and out[kind] is None and sent is not None,"bad receipt")
    ensure(0<=at[1]-sent[1]<LIMIT and valid(at),"late receipt")
    if kind=="paint":
        ensure(out["received"] is not None,"unpaired receipt")
        elapsed(out["received"],at)
    out[kind]=at


def bounds(pre,post,points):
    intervals=[]
    for group in (pre,post):
        ensure(len(group)==2,"two time attempts")
        witnesses=0
        for r in group:
            a,z=r["begin"],r["end"]
            gap=elapsed(a,z)
            t=r["server_ms"]
            if t is not None:
                ensure(type(t) is int and gap<=2500 and 0<=z[0]-a[0]<=2500 and
                       a[0]-750<=t<=z[0]+750,"clock sample")
                intervals.append((t-z[0]-100,t-a[0]+100))
                witnesses+=1
        if witnesses==0:
            return None
    offsets=[p[0]-p[1]/UNIT for p in points]
    if not offsets or max(offsets)-min(offsets)>100 or max(a for a,_ in intervals)>min(z for _,z in intervals):
        return None
    return [min(a for a,_ in intervals),max(z for _,z in intervals)]


def stats(values):
    v=sorted(x for x in values if x is not None)
    return dict(n=len(v),median=round(median(v),4) if v else None,
                p95=round(v[ceil(.95*len(v))-1],4) if v else None,
                max=round(v[-1],4) if v else None)
