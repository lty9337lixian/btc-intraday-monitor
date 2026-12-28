"""Cross-day check on a moving 0.20 percent band, not the 5 bp experiment."""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal as D
from math import fsum
from statistics import median
from zipfile import ZipFile

from .base import DATA, ensure
from .sources import days

BLOCK = 120000
DAY = BLOCK*720
LEVELS = {D(x) for x in ("-5","-4","-3","-2","-1","-0.20","0.20","1","2","3","4","5")}


def midnight(d):
    return (d-date(1970,1,1)).days*DAY


def frame(rows):
    levels = {}
    for label,q,notional in rows:
        p,b,a = D(label),D(q),D(notional)
        if (not all(x.is_finite() for x in (p,b,a)) or p not in LEVELS or p in levels or
                not (0<b<=10**10 and 0<a<=10**16)):
            return None
        levels[p] = b,a
    if set(levels)!=LEVELS:
        return None
    for sign in (-1,1):
        side = [levels[p] for p in sorted(LEVELS,key=abs) if sign*p>0]
        if any(x>y or p>q for (x,p),(y,q) in zip(side,side[1:])):
            return None
    bid,bid_quote = levels[D("-0.20")]
    ask,ask_quote = levels[D("0.20")]
    if bid_quote*ask>=ask_quote*bid:
        return None
    return bid,ask


def collect_frames(lines,day):
    ensure(next(lines).strip()==b"timestamp,percentage,depth,notional","depth schema")
    groups = defaultdict(list)
    for row in lines:
        stamp,p,q,a = row.decode("ascii").strip().split(",")
        groups[stamp].append((p,q,a))
    frames = {}
    for stamp,values in groups.items():
        dt = datetime.strptime(stamp,"%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        t = int(dt.timestamp())*1000
        ensure(day<=t<day+DAY and t not in frames,"depth timestamp")
        frames[t] = frame(values)
    return frames


def schedule(frames,day):
    by_block = defaultdict(list)
    for t in sorted(frames):
        by_block[t//BLOCK*BLOCK].append(t)
    rows = {}
    for b in range(day,day+DAY,BLOCK):
        out = dict(day=date.fromordinal(date(1970,1,1).toordinal()+day//DAY).isoformat(),
                   t=b,status="pending")
        rows[b] = out
        stamps = by_block[b]
        slots = [[t for t in stamps if j<=t-b<=j+3000] for j in (0,30000,60000)]
        if any(len(x)>1 for x in slots):
            out.update(status="multiple_frames")
            continue
        if not all(slots):
            out.update(status="missing_or_mistimed")
            continue
        a,m,z = [x[0] for x in slots]
        out.update(first=a,second=m,third=z)
        if not all(frames[t] for t in (a,m,z)):
            out.update(status="invalid_frame")
            continue
        low,high = a+1000,m
        ensure(26000<=high-low<=32000,"exposure duration")
        out.update(start=low,stop=high,seconds=(high-low)//1000)
    return rows


def interval_hole(rows,lo,hi,damaged):
    # A missing ID might fall anywhere between the two observed timestamps, inclusive.
    for b in range(lo//BLOCK*BLOCK,hi//BLOCK*BLOCK+1,BLOCK):
        r = rows.get(b)
        if r and "start" in r and r["start"]<=hi and lo<r["stop"]:
            damaged.add(b)


def amounts(lines,day,rows):
    ensure(next(lines).strip()==b"id,price,qty,quote_qty,time,is_buyer_maker","trade schema")
    damaged = set()
    sums = {t:[0,D(0),D(0)] for t,x in rows.items() if "start" in x}
    prior_t,prior_i = day,None
    n = jumps = 0
    for l in lines:
        key,p,q,_,timestamp,maker = l.rstrip().split(b",")
        i,t = int(key),int(timestamp)
        if not (0<i and prior_t<=t<day+DAY and maker in (b"true",b"false")):
            raise ValueError("trade time/type")
        if prior_i is None:
            interval_hole(rows,day,t,damaged)
        elif i!=prior_i+1:
            ensure(i>prior_i,"duplicate/reversed trade")
            interval_hole(rows,prior_t,t,damaged)
            jumps += 1
        prior_t,prior_i = t,i
        n += 1
        b = t//BLOCK*BLOCK
        r = rows[b]
        if "start" in r and r["start"]<=t<r["stop"]:
            price,qty = D(p.decode("ascii")),D(q.decode("ascii"))
            ensure(price.is_finite() and qty.is_finite() and 0<price<10**8 and 0<qty<10**8
                   and min(price.as_tuple().exponent,qty.as_tuple().exponent)>=-8,"bad quantity")
            value = sums[b]
            value[0] += 1
            value[2 if maker==b"true" else 1] += price*qty
    ensure(n>0,"empty trade source")
    interval_hole(rows,prior_t,day+DAY-1,damaged)
    return sums,damaged,dict(trades=n,jumps=jumps)


def score(rows,frames,sums,damaged):
    for b,r in rows.items():
        if r["status"]!="pending":
            continue
        if b in damaged:
            r.update(status="unbracketed_or_jump")
            continue
        n,buy,sell = sums[b]
        delta = buy-sell
        r.update(trades=n,net=str(delta))
        if not delta:
            r.update(status="balanced" if n else "empty")
            continue
        index = 1 if delta>0 else 0
        x,y,z = [frames[r[k]][index] for k in ("first","second","third")]
        r.update(status="ok",side="buy" if index else "sell",
                 group="high" if abs(delta)>=50000*r["seconds"] else "normal",
                 before=str(x),after=str(y),later=str(z),drop=y<x,
                 restored=z>=x if y<x else None,removed_pct=float((x-y)*100/x))
    return list(rows.values())


def member(z,f,cap):
    entry, = z.infolist()
    ensure(entry.filename==f.stem+".csv" and 0<entry.file_size<=cap,"unexpected day file")
    return z.open(entry)


def one(d,tape):
    path = DATA/"seven"/f"BTCUSDT-bookDepth-{d}.zip"
    day = midnight(d)
    with ZipFile(path) as z,member(z,path,8*1024**2) as raw:
        frames = collect_frames(raw,day)
    rows = schedule(frames,day)
    with ZipFile(tape) as z,member(z,tape,768*1024**2) as raw:
        sums,damaged,note = amounts(raw,day,rows)
    note.update(frames=len(frames),bad_frames=sum(v is None for v in frames.values()))
    return score(rows,frames,sums,damaged),note


def describe(rows):
    n = len(rows)
    drops = sum(x["drop"] for x in rows)
    return dict(n=n,trades=sum(x["trades"] for x in rows),drops=drops,
                restored=sum(x["restored"] is True for x in rows),
                pct=100*drops/n if n else None,
                median=median(x["removed_pct"] for x in rows) if n else None)


def summary(rows):
    ok = [r for r in rows if r["status"]=="ok"]
    def both(items):
        return {g:describe([r for r in items if r["group"]==g]) for g in ("high","normal")}
    by_day,levels = {},[]
    for d in sorted(set(r["day"] for r in rows)):
        sub = [r for r in ok if r["day"]==d]
        sides = {}
        for s in ("buy","sell"):
            pair = both([r for r in sub if r["side"]==s])
            sides[s] = pair
            if pair["high"]["n"] and pair["normal"]["n"]:
                levels.append(pair["high"]["pct"]-pair["normal"]["pct"])
        by_day[d] = dict(combined=both(sub),sides=sides)
    return dict(total=len(rows),reasons=dict(Counter(x["status"] for x in rows)),groups=both(ok),
                days=by_day,strata=len(levels),strata_diff_pp=fsum(levels)/len(levels) if levels else None,
                positive_strata=sum(x>0 for x in levels))
