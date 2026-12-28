"""Two fixed calendars. Primary and coarser OI clocks always reported separately."""
import argparse
from collections import Counter
from decimal import Decimal as D, localcontext
from math import fsum
from statistics import median

from ..phase6d.daily import date6
from ..phase6e.forward import Window
from ..phase6e.e2 import STATES, relation, state, sign
from .base import DOC, DATA, encoded, check, ensure
from .archives import calendar, M, DAY, DATES
from .market import load
from .f2 import csv_bytes

JOINT = ("均同向","均逆向","分歧","有持平","未知")


def pct(a,b):
    return (b-a)*10000/a


def price(bars,t):
    a = [bars.get(j) for j in range(t-15*M,t+M,M)]
    return pct(a[0].close,a[-1].close) if all(a) else None


def flows(bars,t):
    a = [bars.get(j) for j in range(t-14*M,t+M,M)]
    return sum(b.flow for b in a) if all(a) else None


def joint(p,f,s):
    a,b = relation(f,sign(p) if p is not None else None),relation(s,sign(p) if p is not None else None)
    return ("未知" if "未知" in (a,b) else "有持平" if "持平" in (a,b) else
            "分歧" if a!=b else "均"+a)


def context(oi,t,p):
    g = t//(5*M)*(5*M)
    old,now = oi.get(g-15*M),oi.get(g)
    delta = pct(old,now) if old is not None and now is not None else None
    return dict(grid_ms=g,age_s=(t-g)//1000,oi_then=str(old) if old is not None else None,
                oi_now=str(now) if now is not None else None,oi_bp=float(delta) if delta is not None else None,
                primary=state(p,delta if t-g<120000 else None),grid=state(p,delta))


def bucket(p):
    if not p:
        return None
    return (sign(p),0 if abs(p)<10 else 1 if abs(p)<30 else 2)


def control(t,p,ordinary,used):
    if not p:
        return None
    for lag in range(65,361,5):  # first multiple of five at least 62
        u = t-lag*M
        if date6(u-M)!=date6(t-M):
            break
        if u not in used and bucket(ordinary.get(u))==bucket(p):
            used.add(u)
            return u
    return None


def select(perp,start,stop):
    window = Window()
    selected,ordinary,used = [],{},set()
    release = start
    for t in range(start-DAY+M,stop+M,M):
        v = perp[t].flow
        if t>start:
            limit = window.threshold()
            ensure(limit is not None,"unformed threshold")
            p = price(perp,t)
            if abs(v)>limit:
                take = t>=release
                match = control(t,p,ordinary,used) if take else None
                selected.append(dict(t=t,day=date6(t-M),limit=str(limit),net=str(v),
                                     selected=take,match=match))
                if take:
                    release = t+60*M
            else:
                ordinary[t] = p
        window.advance(abs(v))
    return selected


def outcome(bars,t):
    values = [bars.get(t+j*M) for j in range(2,63)]
    return pct(values[0].open,values[-1].open) if all(values) else None


def attach(markets,ledger):
    # Freeze selection and matching before reading either OI or any future path.
    bars = markets["perp"]
    for row in ledger:
        t = row["t"]
        p = price(bars,t)
        f,s = (flows(markets[k],t) for k in ("perp","spot"))
        row.update(context(markets["oi"],t,p))
        row.update(price_bp=float(p) if p is not None else None,
                   perp_net15=str(f) if f is not None else None,
                   spot_net15=str(s) if s is not None else None,joint=joint(p,f,s))
    for row in ledger:
        y = outcome(bars,row["t"])
        p,u = row["price_bp"],row["match"]
        follow = float(y)*sign(p) if p and y is not None else None
        before = price(bars,u) if u is not None else None
        ref = outcome(bars,u) if u is not None else None
        baseline = float(ref)*sign(before) if before and ref is not None else None
        diff = follow-baseline if follow is not None and baseline is not None else None
        row.update(raw_bp=float(y) if y is not None else None,continuation_bp=follow,
                   normal_price_bp=float(before) if before is not None else None,
                   normal_continuation_bp=baseline,paired_diff_bp=diff)
    return ledger


def stats(rows,key="continuation_bp"):
    scored = [(r["day"],r[key]) for r in rows if r[key] is not None]
    days = sorted({d for d,_ in scored})
    v = [x for d,x in scored]
    def mean(group):
        return fsum(group)/len(group) if group else None
    leave = {day:mean([x for d,x in scored if d!=day]) for day in days}
    vals = [x for x in leave.values() if x is not None]
    return dict(total=len(rows),n=len(v),days=len(days),positive=sum(x>0 for x in v),
                flat=sum(x==0 for x in v),mean=mean(v),median=median(v) if v else None,
                low=min(vals) if vals else None,high=max(vals) if vals else None,
                sparse=len(v)<30 or len(days)<10,omit=leave)


def groups(chosen,col):
    ans = {}
    for tag in STATES:
        g = [r for r in chosen if r[col]==tag]
        pairs = [r for r in g if r["match"] is not None]
        ans[tag] = dict(all=stats(g),unmatched=len(g)-len(pairs),pairs=stats(pairs,"paired_diff_bp"),
                        joint={k:stats([r for r in g if r["joint"]==k]) for k in JOINT})
    return dict(classified=dict(Counter(r[col] for r in chosen)),states=ans)


def run(study):
    start,stop,_ = calendar(study)
    markets,coverage = load(study)
    with localcontext() as ctx:
        ctx.prec = 50
        raw = select(markets["perp"],start,stop)
        ledger = attach(markets,raw)
    chosen = [r for r in ledger if r["selected"]]
    ensure(all(b["t"]-a["t"]>=60*M for a,b in zip(chosen,chosen[1:])),"cooldown")
    report = dict(study=study,version="6F-3-v1",source="historical_public_archives",
                  start=start,stop=stop,coverage=coverage,certified=0,events=len(raw),
                  selected=len(chosen),matched=sum(r["match"] is not None for r in chosen),
                  days={date6(t):sum(x["day"]==date6(t) for x in chosen) for t in range(start,stop,DAY)},
                  **{k:groups(chosen,k) for k in ("primary","grid")})
    return report,ledger


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("study",choices=tuple(DATES))
    p.add_argument("--record",action="store_true")
    a = p.parse_args(argv)
    report,ledger = run(a.study)
    check(DATA/("f3_"+a.study+".csv"),csv_bytes(ledger),a.record)
    check(DOC/("F3_"+a.study+".json"),encoded(report),a.record)
    print(encoded({k:report[k] for k in ("study","events","selected","matched","certified")}).decode(),end="")


if __name__=="__main__":
    main()
