"""Two separate time blocks, identical labels and predeclared budget checks."""
from .base import ensure,M,DAY
from ..phase6i import compare as prior


def describe(rows,limited=False):
    # The generic two-rule code reports the SECOND minus the FIRST. Pass R first.
    col="cap_" if limited else "marked_"
    r=prior.describe([dict(ms=x["ms"],high=x["high"],p_a=x["p_r"],p_b=x["p_a"],
                           marked_a=x[col+"r"],marked_b=x[col+"a"]) for x in rows])
    r["r"],r["a"]=r.pop("a"),r.pop("b")
    r["only_r"],r["only_a"]=r.pop("only_a"),r.pop("only_b")
    if limited:
        for k in ("a","r"):
            del r[k]["brier"]
        del r["brier_gain"]
    return r


def close_counts(a,r):
    return min(a,r)>0 and abs(a-r)*10<=max(a,r)


def criteria(overall,limited,days,omitted,hours):
    a,r=overall["a"],overall["r"]
    ca,cr=limited["a"],limited["r"]
    def wins(v):
        return prior.positive(v["delta_pp"])
    return dict(complete=overall["total"]>0 and overall["unknown"]==0,
                comparable=close_counts(a["marked"],r["marked"]),
                daily_coverage=bool(days) and all(v["delta_pp"] is not None for v in days),
                precision=wins(overall),hits=a["hits"]>=r["hits"],
                brier=prior.positive(overall["brier_gain"]),
                majority=sum(map(wins,days))*2>len(days),
                omit_day=len(omitted)==len(days)>1 and all(map(wins,omitted)),
                omit_hours=len(hours)==4 and all(map(wins,hours)),
                limited_equal=ca["marked"]==cr["marked"]>0,
                limited_hits=ca["hits"]>=cr["hits"])


def evaluate(rows,dates):
    ensure(dates and len(set(dates))==len(dates) and all(r["day"] in dates for r in rows),"calendar")
    overall=describe(rows)
    capped=describe(rows,True)
    daily={d:describe([x for x in rows if x["day"]==d]) for d in dates}
    limited={d:describe([x for x in rows if x["day"]==d],True) for d in dates}
    omit={d:describe([x for x in rows if x["day"]!=d]) for d in dates}
    hours={str(i*6):describe([x for x in rows if x["ms"]%DAY//(360*M)!=i]) for i in range(4)}
    flags=criteria(overall,capped,list(daily.values()),list(omit.values()),list(hours.values()))
    return dict(all=overall,capped=capped,daily=daily,daily_capped=limited,omit_day=omit,omit_hour=hours,
                checks=flags,eligible=all(flags.values()),outside=sum(bool(x["outside"]) for x in rows),
                exposed=describe([x for x in rows if x["exposed"]]),
                clean=describe([x for x in rows if not x["exposed"]]))
