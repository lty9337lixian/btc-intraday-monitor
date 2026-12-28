"""Frozen direction labels with exact boundaries, used for both distinct price sources."""
from decimal import Decimal as D
from collections import Counter,defaultdict
from statistics import median,fmean
from .base import ensure,locked,evidence_file,DOC,index,baseline,prior
from ..phase6g import sources

PIN="72650d15ebc239130d196d2bb1277c0026d7180fa003e36994935b023b5124bc"
H1_PIN="478862bd45ab6641a1266db2dbf08abf86b6ee3423da3ccd75430df99741ef4a"
LABELS=("still","along","against")
SIZES=("large","small")
SIDES=("buy","sell")


def guards():
    locked(DOC/"H2_PROTOCOL.md",PIN,8192)
    manifest = locked(DOC/"H1.sha256",H1_PIN,16384)
    for row in manifest.decode().splitlines():
        h,n = row.split("  ")
        locked(evidence_file(n),h,64*1024**2)
    g = baseline()
    check = prior.DOC/"G1_inputs.sha256"
    return index(check,g[check]),g


def change(a,b,sign):
    ensure(a.is_finite() and b.is_finite() and a>0 and b>0 and sign in (-1,1),"price comparison")
    v = (b-a)*sign*10000
    label = "along" if v*2>a else "against" if v*2< -a else "still"
    return label,float(v/a)


def classify(net,p0,p2):
    ensure(net.is_finite() and net!=0,"net flow")
    sign = 1 if net>0 else -1
    label,value = change(p0,p2,sign)
    return dict(side="buy" if sign>0 else "sell",size="large" if abs(net)>=100000 else "small",
                initial=label,initial_bp=value)


def moves(net,p0,p2,p7,p3=None):
    r = classify(net,p0,p2)
    sign = 1 if net>0 else -1
    end,bp = change(p2,p7,sign)
    delayed,bp3 = (change(p3,p7,sign) if p3 is not None else (None,None))
    r.update(outcome=end,next_bp=bp,late=delayed,late_bp=bp3)
    return r


def stats(rows,*,delayed=False):
    label,metric = ("late","late_bp") if delayed else ("outcome","next_bp")
    valid = [x for x in rows if x[label] is not None]
    counts = Counter(x[label] for x in valid)
    n = len(valid)
    ensure(set(counts)<=set(LABELS),"bin")
    a = [x[metric] for x in valid]
    return dict(n=n,excluded=len(rows)-n,**{k:counts[k] for k in LABELS},
                mean_bp=round(fmean(a),6) if a else None,median_bp=round(median(a),6) if a else None,
                along_pct=round(100*counts["along"]/n,4) if n else None)


def clustered(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[r["segment"]].append(r)
    detail = {k:stats(v) for k,v in sorted(groups.items())}
    values = [v["along"]/v["n"] for v in detail.values()]
    return dict(segments=len(detail),equal_segment_pct=round(100*fmean(values),4) if values else None,
                detail=detail)


def book_stats(rows):
    drops = [r for r in rows if r["drop"]]
    return dict(**stats(rows),drops=len(drops),restored=sum(r["restored"] is True for r in drops),
                outside=sum(r["left_band"] for r in rows),**clustered(rows))


def panel(rows,fun=stats):
    r = {}
    for size in SIZES:
        subset = [v for v in rows if v["size"]==size]
        r[size] = {k:fun([v for v in subset if v["initial"]==k]) for k in LABELS}
    return r


def compare(rows,*,delayed=False):
    cells = defaultdict(list)
    for x in rows:
        if x["initial"]=="still" and (not delayed or x["late"] is not None):
            cells[x["day"],x["side"],x["size"]].append(x)
    days = sorted({r["day"] for r in rows})
    detail = []
    deltas = []
    for day in days:
        for side in SIDES:
            a,b = (stats(cells[day,side,key],delayed=delayed) for key in SIZES)
            d = None
            if a["n"] and b["n"]:
                d = (a["along"]/a["n"]-b["along"]/b["n"])*100
                deltas.append((day,d))
            detail.append(dict(day=day,side=side,large_n=a["n"],large_along=a["along"],small_n=b["n"],
                               small_along=b["along"],diff_pp=None if d is None else round(d,6)))
    leave = {}
    for day in days:
        rest = [d for k,d in deltas if k!=day]
        leave[day] = round(fmean(rest),6) if rest else None
    return dict(pairs=len(deltas),positive=sum(d>0 for _,d in deltas),
                equal_pp=round(fmean(d for _,d in deltas),6) if deltas else None,
                leave_day_out=leave,detail=detail)
