"""Paired binary bounds, shared labels and block omissions. No refitting."""
from fractions import Fraction as F
from math import fsum,isfinite
from .base import ensure,DAY,M

RULES=("a","b")


def validate(rows):
    ensure(len({r["ms"] for r in rows})==len(rows),"duplicate prediction")
    for r in rows:
        ensure(r["high"] is None or type(r["high"]) is int and r["high"] in (0,1),"invalid outcome")
        for k in RULES:
            y,p=r["marked_"+k],r["p_"+k]
            ensure(type(y) is int and y in (0,1) and type(p) in (int,float)
                   and isfinite(p) and 0<=p<=1,"bad mark")


def limits(rows):
    # Each unobserved window has one binary outcome shared by A and B.
    a,b=[sum(r["marked_"+k] for r in rows) for k in RULES]
    if min(a,b)==0:
        return [None,None]
    low=high=F()
    for r in rows:
        weight=F(r["marked_b"],b)-F(r["marked_a"],a)
        if r["high"] is None:
            low+=min(0,weight)
            high+=max(0,weight)
        elif r["high"]:
            low+=weight
            high+=weight
    return [float(low*100),float(high*100)]


def describe(rows):
    validate(rows)
    valid=[r for r in rows if r["high"] is not None]
    out=dict(total=len(rows),known=len(valid),unknown=len(rows)-len(valid),high=sum(r["high"] for r in valid))
    for k in RULES:
        n=sum(r["marked_"+k] for r in rows)
        seen=[r for r in valid if r["marked_"+k]]
        hits=sum(r["high"] for r in seen)
        out[k]=dict(marked=n,known=len(seen),unknown=n-len(seen),hits=hits,miss=out["high"]-hits,
                    false_alarms=len(seen)-hits,
                    rate=100*hits/len(seen) if seen else None,
                    share=100*n/len(rows) if rows else None,
                    brier=fsum((r["p_"+k]-r["high"])**2 for r in valid)/len(valid) if valid else None)
    for x,y,name in ((1,1,"both"),(1,0,"only_a"),(0,1,"only_b"),(0,0,"neither")):
        part=[r for r in rows if (r["marked_a"],r["marked_b"])==(x,y)]
        out[name]=dict(n=len(part),hits=sum(r["high"]==1 for r in part),
                       unknown=sum(r["high"] is None for r in part))
    a,b=out["a"],out["b"]
    out["delta_pp"]=b["rate"]-a["rate"] if a["known"] and b["known"] else None
    out["brier_gain"]=a["brier"]-b["brier"] if valid else None
    out["bounds_pp"]=limits(rows)
    return out


def positive(x):
    return x is not None and x>0


def pass_conditions(overall,days,omit,bands):
    a,b=overall["a"],overall["b"]
    enough=(overall["total"]>0 and overall["unknown"]*50<=overall["total"]
            and all(v["marked"]>0 and v["unknown"]*50<=v["marked"] for v in (a,b)))
    return dict(coverage=enough,
                both_daily=len(days)==5 and all(x["delta_pp"] is not None for x in days),
                overall=positive(overall["delta_pp"]),
                worst_case=positive(overall["bounds_pp"][0]),
                hit_count=b["hits"]>=a["hits"],
                four_days=sum(positive(x["delta_pp"]) for x in days)>=4,
                omit_day=len(omit)==5 and all(positive(x["delta_pp"]) for x in omit),
                omit_six_hours=len(bands)==4 and all(positive(x["delta_pp"]) for x in bands),
                brier=positive(overall["brier_gain"]))


def evaluate(rows,dates):
    ensure(len(dates)==5 and len(set(dates))==5 and all(r["day"] in dates for r in rows),"wrong test days")
    overall=describe(rows)
    days={d:describe([r for r in rows if r["day"]==d]) for d in dates}
    omit={d:describe([r for r in rows if r["day"]!=d]) for d in dates}
    bands={str(i*6):describe([r for r in rows if int(r["ms"])%DAY//(360*M)!=i]) for i in range(4)}
    checks=pass_conditions(overall,list(days.values()),list(omit.values()),list(bands.values()))
    return dict(all=overall,days=days,omit_day=omit,omit_hour=bands,checks=checks,
                decision="independent_recheck_only" if all(checks.values()) else "stop_flow_trigger",
                outside=sum(bool(r["outside"]) for r in rows),
                touches_jump_minute=describe([r for r in rows if r["exposed"]]),
                no_jump_minute=describe([r for r in rows if not r["exposed"]]))
