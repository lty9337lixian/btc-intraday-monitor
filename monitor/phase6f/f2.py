"""Frozen, descriptive fixed-band book response study. No network or live databases."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal as D, localcontext
import io
from statistics import median

from .base import DATA, DOC, check, encoded, ensure
from .books import inputs, index_windows, tapes


def measure(t,case,trade,damaged):
    label, gap, views = case
    times = [t,t+2000,t+7000]
    ages = [s-v.at for s,v in zip(times,views)]
    day = datetime.fromtimestamp(t//1000,timezone.utc).date().isoformat()
    out = dict(day=day,ms=t,segment=label,max_gap_ms=gap,max_age_ms=max(ages))
    if damaged:
        return dict(out,status="trade_gap")
    count,buy,sell = trade
    net = buy-sell
    out.update(trades=count,buy=str(buy),sell=str(sell),net=str(net))
    if not count:
        return dict(out,status="empty")
    if not net:
        return dict(out,status="balanced")
    sign = 1 if net>0 else -1
    out.update(side="buy" if sign>0 else "sell",group="large" if abs(net)>=100000 else "small")
    if gap>750:
        return dict(out,status="depth_gap")
    if not all(0<a<=500 for a in ages):
        return dict(out,status="stale")
    initial = views[0].mid
    width = initial*5/10000
    left,right = initial-width,initial+width
    if any(v.low>left or v.high<right for v in views):
        return dict(out,status="uncovered")
    q = [sum((qty for price,qty in (v.asks if sign>0 else v.bids).items()
              if left<=price<=right),D(0)) for v in views]
    if not q[0]:
        return dict(out,status="empty_before")
    q0,q2,q7 = q
    return dict(out,status="ok",band_left=str(left),band_right=str(right),
                before=str(q0),after=str(q2),later=str(q7),drop=q2<q0,
                restored=(q7>=q0) if q2<q0 else None,
                removed_pct=float((q0-q2)*100/q0),
                move2_bp=float(sign*(views[1].mid-initial)*10000/initial),
                move7_bp=float(sign*(views[2].mid-initial)*10000/initial),
                spread0_bp=float(views[0].spread),spread2_bp=float(views[1].spread),
                spread7_bp=float(views[2].spread),
                left_band=any(not left<=v.mid<=right for v in views[1:]))


def describe(rows):
    n = len(rows)
    def center(key):
        return round(median(x[key] for x in rows),6) if n else None
    return dict(n=n,buys=sum(x["side"]=="buy" for x in rows),
                drops=sum(x["drop"] for x in rows),
                restored=sum(x["restored"] is True for x in rows),
                outside=sum(x["left_band"] for x in rows),
                same_way=sum(x["move2_bp"]>0 for x in rows),
                median={k:center(k) for k in ("removed_pct","move2_bp","move7_bp",
                                              "spread0_bp","spread2_bp","spread7_bp")})


def results():
    files = inputs()
    cases,segments = index_windows(files)
    totals,gaps,days = tapes(files,cases)
    with localcontext() as ctx:
        ctx.prec = 50
        rows = [measure(t,cases[t],totals[t],t in gaps) for t in sorted(cases)]
    ensure(len(rows)==sum(x["windows"] for x in segments) and bool(rows),"lost windows")
    groups = {}
    for day in ["all",*sorted(days)]:
        sub = [x for x in rows if day=="all" or x["day"]==day]
        groups[day] = dict(reasons=dict(Counter(x["status"] for x in sub)),
                           **{key:describe([x for x in sub if x["status"]=="ok" and x["group"]==key])
                              for key in ("large","small")})
    return dict(version="6F-2-v1",segments=segments,archives=days,groups=groups),rows


def csv_bytes(rows):
    body = io.StringIO(newline="")
    writer = csv.DictWriter(body,fieldnames=list(dict.fromkeys(k for x in rows for k in x)),
                            lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return body.getvalue().encode()


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    a = p.parse_args(argv)
    report,rows = results()
    check(DATA/"f2.csv",csv_bytes(rows),a.record)
    check(DOC/"F2.json",encoded(report),a.record)
    print(encoded(report["groups"]).decode(),end="")


if __name__=="__main__":
    main()
