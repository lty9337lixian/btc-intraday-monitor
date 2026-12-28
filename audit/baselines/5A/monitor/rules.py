"""Event sampling is deliberately independent of future prices and book features."""
from bisect import bisect_left, insort
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from math import log, sqrt

from .feed import STEP

VERSION = "btc-5m-v1"
WINDOW = 8640
MIN_OBS = 8554
GRACE = 10_000
HOUR = 12*STEP
EVENTS = {"opp","same","zero","unknown"}


def flow(bars,t):
    values=[bars.get(t-j*STEP) for j in (2,1,0)]
    if None in values:
        return None
    q=sum(b.quote for b in values)
    b=sum(b.buy for b in values)
    if q<=0 or b<0 or b>q:
        return None
    return (2*b-q)/q


def volatility(bars,t):
    # Thirteen closes, the final one at T-15 min.
    try:
        c=[float(bars[t-j*STEP].c) for j in range(15,2,-1)]
    except KeyError:
        return None
    return sqrt(sum(log(y/x)**2 for x,y in zip(c,c[1:])))


def percentile(ordered,numer,denom):
    if len(ordered)<MIN_OBS:
        return None
    return ordered[(len(ordered)*numer+denom-1)//denom-1]


def factors(perp,spot,first,stop):
    start=first-(WINDOW+2)*STEP
    f,r={},{}
    for t in range(start,stop,STEP):
        f[t]=flow(perp,t)
        r[t]=volatility(perp,t)
    fs=sorted(abs(f[t]) for t in range(start,first-2*STEP,STEP) if f[t] is not None)
    rs=sorted(r[t] for t in range(start,first-2*STEP,STEP) if r[t] is not None)
    for t in range(first,stop,STEP):
        yield (t, f[t], flow(spot,t), percentile(fs,95,100), percentile(fs,975,1000),
               r[t], percentile(rs,1,2), len(fs))
        for arr,series in ((fs,f),(rs,r)):
            old=series[t-(WINDOW+2)*STEP]
            new=series[t-2*STEP]
            if old is not None:
                arr.pop(bisect_left(arr,abs(old)))
            if new is not None:
                insort(arr,abs(new))


@dataclass
class Gate:
    until: int = 0
    segment: int = 0

    def unknown(self,t):
        self.until=t+HOUR
        self.segment+=1
        return "gap"

    def accept(self,t,f,s,q95):
        if f is None or q95 is None:
            return self.unknown(t)
        if t<self.until:
            return "cooldown"
        if abs(f)<=q95:
            return "quiet"
        self.until=t+HOUR
        if s is None:
            return "unknown"
        if s==0:
            return "zero"
        return "opp" if s*f<0 else "same"


def bucket(t,f,p975,rv,med):
    if None in (f,p975,rv,med) or not f:
        return None
    return (datetime.fromtimestamp(t/1000,timezone.utc).strftime("%Y-%m"),
            1 if f>0 else -1, int(abs(f)>p975),int(rv>med))


def pairs(events):
    """Input is (UTC end, group, stratum) only. Never use outcomes for matching."""
    pools=defaultdict(lambda:{"opp":[],"same":[]})
    for t,group,cls in events:
        if group in ("opp","same") and cls is not None:
            pools[cls][group].append(t)
    paired={}
    for pool in pools.values():
        edges=sorted((abs(a-b),min(a,b),a,b) for a in pool["opp"] for b in pool["same"])
        for _,__,a,b in edges:
            if a not in paired and b not in paired:
                paired[a]=b
                paired[b]=a
    return paired


def stats(bars, t, ratio):
    if ratio is None:
        return {}
    a=[bars[t-i*STEP] for i in (2,1,0)]
    q=sum(b.quote for b in a)
    b=sum(b.buy for b in a)
    return {"q":str(q),"buy":str(b),"delta":str(2*b-q),"ratio":float(ratio),
            "price":str(a[-1].c),"change":float(a[-1].c/a[0].o-1)}


def vwap(bars,t):
    day=(t-1)//86_400_000*86_400_000
    try:
        session=[bars[k] for k in range(day+STEP,t+1,STEP)]
    except KeyError:
        return None
    v=sum(b.volume for b in session)
    return str((sum(b.quote for b in session)/v).quantize(Decimal("0.01"))) if v else None
