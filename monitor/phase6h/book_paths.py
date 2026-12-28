"""Exact midpoint changes after the first two seconds. Do not use later fills."""
import argparse
from collections import Counter
import csv
from decimal import Decimal as D
from gzip import GzipFile
from io import BytesIO,StringIO
from ..phase6f import books
from ..phase6f.f2 import csv_bytes,measure
from ..phase6g import fine
from . import reaction as r, precision as p
from .base import DOC, DATA, OLD,prior, ensure, encoded,output,locked,index,strict_json


def paired(old,x):
    for key in ("day","ms","trades","buy","sell","net","side","group","status","before","after",
                "later","left_band","drop","restored","max_gap_ms","max_age_ms","band_left","band_right"):
        v = x[key]
        ensure(old[key]==(str(v) if v is not None else ""),"price reconstruction differs "+key)


def originals():
    _,g = r.guards()
    f = index(prior.OLD/"docs/runbooks/phase6f_20261226/SHA256SUMS",prior.OLD_PIN)
    def read(path,pins):
        return list(csv.DictReader(StringIO(locked(path,pins[path],250000).decode())))
    a = read(OLD/"runtime/phase6f_20261226/f2.csv",f)
    b = read(prior.DATA/"fine.csv",g)
    cases,_ = books.index_windows(books.inputs())
    ensure(len(cases)==len(a)==173 and len(b)==34,"earlier samples")
    rows = []
    for item in a:
        t = int(item["ms"])
        case = cases[t]
        ensure(item["segment"]==case[0],"segment identity")
        trade = [int(item["trades"]),D(item["buy"]),D(item["sell"])]
        row = measure(t,case,trade,False)
        paired(item,row)
        rows.append(p.add_prices(row,case[2],"6F"))
    j = 0
    for i in range(4):
        path = prior.DATA/"samples"/f"{i}.jsonl.gz"
        with GzipFile(fileobj=BytesIO(locked(path,g[path],64*1024**2))) as z:
            raw = z.read(48*1024**2+2048)
        ensure(len(raw)<=48*1024**2+1024,"prior segment size")
        values,note = p.local_piece(i,[strict_json(line) for line in raw.splitlines()])
        ensure(note["status"]=="ok","missing original segment")
        for row in values:
            ensure(b[j]["segment"]==f"local-{i}","old session identity")
            paired(b[j],row)
            rows.append(dict(row,source="6G"))
            j+=1
    ensure(j==len(b),"lost local samples")
    return rows


def current():
    records = []
    with (DATA/"pairs.csv").open(newline="") as f:
        for x in csv.DictReader(f):
            if x["status"]!="ok":
                continue
            for key in ("ms","at0","at2","at7","max_age_ms","max_gap_ms"):
                x[key] = int(x[key])
            for key in ("drop","restored","left_band"):
                x[key] = {"True":True,"False":False,"":None}[x[key]]
            x["source"]="6H_"+x["source"]
            records.append(x)
    ensure(len(records)==226,"6H observation count")
    return records


def event(x):
    t = x["ms"]
    q0,q2,q7 = (D(x[k]) for k in ("before","after","later"))
    prices = [D(x[f"mid{k}"]) for k in (0,2,7)]
    ages = [t+k*1000-x[f"at{k}"] for k in (0,2,7)]
    net = D(x["net"])
    ensure(x["status"]=="ok" and t%10000==0 and 0<min(ages)<=max(ages)==x["max_age_ms"]<=500
           and 0<x["max_gap_ms"]<=750 and D(x["buy"])-D(x["sell"])==net,"sample timing")
    fields = r.moves(net,*prices)
    p0,p2,p7 = prices
    outside = [abs(v-p0)*10000>5*p0 for v in (p2,p7)]
    ensure(fields["side"]==x["side"] and fields["size"]==x["group"]
           and q0>0 and min(q2,q7)>=0 and x["drop"] is (q2<q0)
           and x["restored"] is ((q7>=q0) if q2<q0 else None)
           and x["left_band"] is any(outside),"book outcomes")
    keys=("ms","source","day","net","before","after","later","drop","restored","mid0","mid2",
          "mid7","at0","at2","at7","left_band")
    return dict({k:x[k] for k in keys},segment=x["source"]+"/"+x["segment"],
                outside2=outside[0],outside7=outside[1],**{k:v for k,v in fields.items()
                                                     if k not in ("late","late_bp")})


def summarize(rows):
    inside=[x for x in rows if not x["left_band"]]
    groups = {k:[v for v in rows if v["source"]==k] for k in sorted({x["source"] for x in rows})}
    return dict(version="6H-2-v1",source="midpoint",n=len(rows),
                segments=len({x["segment"] for x in rows}),days=dict(Counter(r0["day"] for r0 in rows)),
                outside=len(rows)-len(inside),outside7=sum(x["outside7"] for x in rows),
                panel=r.panel(rows,r.book_stats),inside=r.panel(inside,r.book_stats),
                by_source={k:r.panel(v,r.book_stats) for k,v in groups.items()},
                by_side={s:r.panel([x for x in rows if x["side"]==s],r.book_stats) for s in r.SIDES},
                contrast=r.compare(rows))


def run(record=False):
    rows = sorted([event(x) for x in originals()+current()],key=lambda z:z["ms"])
    ensure(len(rows)==len({x["ms"] for x in rows})==433,"duplicate precision window")
    result = summarize(rows)
    output(DATA/"midpoints.csv",csv_bytes(rows),record)
    output(DOC/"H2_books.json",encoded(result),record)
    return result


if __name__=="__main__":
    q=argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--record",action="store_true")
    result = run(q.parse_args().record)
    print(result["n"],result["outside"])
