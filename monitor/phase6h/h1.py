"""Offline 6H-1 coverage by source, day, clock band and net trade direction."""
import argparse
from collections import Counter
import csv
from decimal import localcontext, Decimal as D
import io
from . import collect as c, precision
from .base import DATA, DOC, OLD, ensure, locked, encoded, output, prior, index, sha256, baseline, bucket
from ..phase6f.f2 import csv_bytes

TIMES = ("asia","europe","us","other")
ORIGINS = ("smoke","live","session")


def inputs():
    current = [c.ZIP,c.PROOF,c.FOLDER/"plan",*(c.FOLDER/f"{i}.jsonl.gz" for i in range(c.SLOTS))]
    lines = []
    for f in current:
        limit = 64*1024*1024 if f==c.ZIP else (4096 if f in (c.PROOF,c.FOLDER/"plan") else c.capture.MAX+65536)
        raw = c.contents(f,limit)
        lines.append(sha256(raw).hexdigest()+"  "+"../"+DATA.name+"/"+f.relative_to(DATA).as_posix()+"\n")
    return "".join(lines).encode()


def old_windows():
    f = index(prior.OLD/"docs/runbooks/phase6f_20261226/SHA256SUMS",prior.OLD_PIN)
    g = baseline()
    windows = set()
    per = {}
    for name,n,files in (("phase6f_20261226/f2.csv",173,f),("phase6g_20261226/fine.csv",34,g)):
        path = OLD/"runtime"/name
        rows = list(csv.DictReader(io.StringIO(locked(path,files[path],300000).decode())))
        keys = {int(r["ms"]) for r in rows if r["status"]=="ok"}
        ensure(len(rows)==len(keys)==n and not (windows & keys),"old results changed")
        windows.update(keys)
        per[name.split("/")[0]]=dict(Counter(bucket(t) for t in keys))
    return windows,per


def stats(rows):
    ok = [r for r in rows if r["status"]=="ok"]
    large = [r for r in ok if r["group"]=="large"]
    quick = [r for r in ok if r["fast"]]
    return dict(candidates=len(rows),usable=len(ok),reasons=dict(Counter(r["status"] for r in rows)),
                buys=sum(r["side"]=="buy" for r in ok),sells=sum(r["side"]=="sell" for r in ok),
                large=len(large),large_sell=sum(r["side"]=="sell" for r in large),
                fast=len(quick),fast_sell=sum(r["side"]=="sell" for r in quick),
                large_fast_sell=sum(r["fast"] and r["side"]=="sell" for r in large),
                trades=sum(r["trades"] for r in ok),
                max_age_ms=max((r["max_age_ms"] for r in ok),default=None),
                max_gap_ms=max((r["max_gap_ms"] for r in ok),default=None))


def check_samples(rows,old):
    keys = {r["ms"] for r in rows}
    ensure(keys and len(rows)==len(keys) and old.isdisjoint(keys),"overlap")
    for r in rows:
        t = r["ms"]
        ensure(type(t) is int and t%10000==0 and r["session"]==bucket(t) and
               r["source"] in ORIGINS,"non-grid observation")
        if r["status"]!="ok":
            continue
        ages = [t+j*1000-r[f"at{j}"] for j in (0,2,7)]
        buy,sell = D(r["buy"]),D(r["sell"])
        net = buy-sell
        q,p,y = (D(r[k]) for k in ("before","after","later"))
        ensure(0<min(ages)<=max(ages)==r["max_age_ms"]<=500 and 0<r["max_gap_ms"]<=750
               and r["trades"]>0 and min(buy,sell)>=0 and net==D(r["net"])!=0
               and r["side"]==("buy" if net>0 else "sell")
               and r["group"]==("large" if abs(net)>=100000 else "small")
               and q>0 and min(p,y)>=0 and r["drop"] is (p<q)
               and r["restored"] is ((y>=q) if p<q else None),"inconsistent pair")


def summary(rows,segments,archive,old,previous):
    check_samples(rows,old)
    ensure(sum(t["windows"] for t in segments)==len(rows),"lost observations")
    def grouped(key,values):
        return {x:stats([r for r in rows if r[key]==x]) for x in values}
    levels = [(r["day"],r["session"],r["source"]) for r in rows]
    split = [dict(day=d,session=k,source=s,**stats([r for r in rows if (r["day"],r["session"],r["source"])==(d,k,s)]))
             for d,k,s in sorted(set(levels))]
    direction = [dict(session=k,side=side,**stats([r for r in rows if r["status"]=="ok"
                       and r["session"]==k and r["side"]==side])) for k in TIMES for side in ("buy","sell")]
    return dict(version="6H-1-v1",daily_archive=archive,segments=segments,prior=previous,
                prior_windows=len(old),new=stats(rows),by_source=grouped("source",ORIGINS),
                by_session=grouped("session",TIMES),by_day_source=split,by_direction=direction,
                certified=0)


def run(record=False):
    old,prev = old_windows()
    raw = inputs()
    manifest = DOC/"H1_inputs.sha256"
    if manifest.exists() or not record:
        output(manifest,raw)
    with localcontext() as ctx:
        ctx.prec = 50
        historical,notes,archives = precision.historical()
        new,current = precision.session()
        rows = historical+new
        report = summary(rows,notes+current,archives,old,prev)
    ensure(inputs()==raw,"changed sample during replay")
    artifacts = [(manifest,raw),(DATA/"pairs.csv",csv_bytes(rows)),
                 (DATA/"coverage.csv",csv_bytes(report["by_day_source"])),
                 (DOC/"H1.json",encoded(report))]
    # Never pin an open final gzip. Only publish once the complete replay and both
    # scans of all inputs agree. Check every prior output before adding missing ones.
    for path,body in artifacts:
        ensure(path.resolve()==path and not path.is_symlink(),"invalid destination")
        if path.exists() or not record:
            output(path,body)
    if record:
        for path,body in artifacts:
            output(path,body,True)
    return report


if __name__=="__main__":
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    x = run(p.parse_args().record)
    print(encoded(x["new"]).decode(),end="")
