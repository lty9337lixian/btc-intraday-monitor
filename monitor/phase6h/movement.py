"""Post-hoc decomposition of higher same-direction rates. No changes to primary groups."""
import argparse
from collections import Counter
import csv
from io import StringIO
from statistics import fmean
from .base import DATA,DOC,ensure,encoded,strict_json,locked,output
from .reaction import LABELS,SIDES,SIZES,PIN

EXTRA="6539c73b907ac1185dec8d13a65b10b7a4c32ac812bb921fc0a380750919bc66"
FIXED = {
    "trades":("trade_paths.csv","d460a4922035ae37a03ba0ac1d87b594447c8ed01dfe4ffc61c87f00616a4d26",
              "58d4c8aef1f0837d94a1c4ed0ca22559995cd6d640ae51249f9aa86dc53e7d9a"),
    "books":("midpoints.csv","911021cb16701302d50d39460ebc2dfb2b0e605af531910e4f12f6f9defde20a",
             "2492a5be8ac1e358ed5c88a87037fd555ec211d1887ec0cc7d2064eeebaba9e8")
}


def check(kind):
    locked(DOC/"H2_PROTOCOL.md",PIN,8192)
    locked(DOC/"H2_SUPPLEMENT.md",EXTRA,8192)
    f,h,ref = FIXED[kind]
    text = locked(DATA/f,h,32*1024**2)
    detail = strict_json(locked(DOC/f"H2_{kind}.json",ref,1024**2))
    return [x for x in csv.DictReader(StringIO(text.decode()))
            if x.get("status","ok")=="ok" and x["initial"]=="still"],detail


def describe(rows,key="outcome"):
    counts = Counter(row[key] for row in rows)
    ensure(set(counts)<=set(LABELS),"unknown outcome")
    n = len(rows)
    moved = counts["along"]+counts["against"]
    return dict(n=n,moved=moved,along=counts["along"],against=counts["against"],still=counts["still"],
                move_pct=100*moved/n if n else None,
                given_move_pct=100*counts["along"]/moved if moved else None)


def contrast(rows,key="outcome"):
    groups = {size:describe([x for x in rows if x["size"]==size],key) for size in SIZES}
    for suffix in ("move","given_move"):
        a,b = [groups[s][suffix+"_pct"] for s in SIZES]
        groups[suffix+"_diff_pp"] = a-b if a is not None and b is not None else None
    return groups


def strata(rows,key="outcome"):
    days = sorted({v["day"] for v in rows})
    cells = [dict(day=d,side=s,**contrast([x for x in rows if x["side"]==s and x["day"]==d],key))
             for d in days for s in SIDES]
    base = contrast(rows,key)
    for name in ("move","given_move"):
        a=[row[name+"_diff_pp"] for row in cells if row[name+"_diff_pp"] is not None]
        base[name+"_strata"]=dict(n=len(a),positive=sum(v>0 for v in a),equal_pp=fmean(a) if a else None)
    return dict(base,by_day_side=cells,by_side={s:contrast([x for x in rows if x["side"]==s],key)
                                            for s in SIDES})


def main_data():
    output = {}
    for kind in FIXED:
        rows,report = check(kind)
        for trial,key in (("panel","outcome"),("delayed","late")):
            if key=="late" and kind=="books":
                continue
            sample = [x for x in rows if x[key]!=""]
            summary = strata(sample,key)
            for s in SIZES:
                y = report[trial][s]["still"]
                ensure(all(summary[s][k]==y[k] for k in ("n",*LABELS)),"incorrect denominator")
            if kind=="books":
                summary["visible"] = {}
                for s in SIZES:
                    part = [x for x in rows if x["size"]==s]
                    ensure(all((x["drop"],x["restored"]) in (("True","True"),("True","False"),
                                                              ("False","")) for x in part),"recovery base")
                    drops = [x for x in part if x["drop"]=="True"]
                    other = [x for x in part if x["drop"]=="False"]
                    summary["visible"][s] = dict(thinned=describe(drops),not_thinned=describe(other),
                                                restored=sum(x["restored"]=="True" for x in drops))
            output[kind if trial=="panel" else "delayed"]=summary
    return output


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    output(DOC/"H2_movement.json",encoded(main_data()),p.parse_args().record)
