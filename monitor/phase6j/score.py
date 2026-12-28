"""Read new five-minute outcomes only after verifying the complete prediction grid."""
import argparse
import csv
from io import StringIO
from decimal import Decimal as D
from . import base as b,baseline,predict,compare
from .base import ensure,M
from ..phase6i import sampling

PRED="617296dc891ea17076dcc4ad84ecc1560b474349a4d47570d7a5327b412ae5b8"
GRID="3c2cce3d56811b9499fd69a0993ef458af24c50c7df1b6506dab413cfa7415c7"
DAMAGE="ed09bbd601b190e3650d73ba61fbc9fe456d1d067a251598f3eb72ced47fec53"
QUALITY="2bc41c98d868510e4affb354d4df8a7ace71d4d966ae6667ddc0bfbacb45e105"


def predictions():
    pins=predict.index()
    model=baseline.run()
    expected=b.locked(b.DATA/"predictions.csv",PRED,1024**2)
    damage=b.strict_json(b.locked(b.DATA/"exposed.json",DAMAGE,1024**2))
    quality=b.strict_json(b.locked(b.DOC/"J1_quality.json",QUALITY,65536))
    grid=b.locked(b.DATA/"grid.csv",GRID,32*1024**2)
    it=csv.DictReader(StringIO(grid.decode()))
    output=[]
    for group,days in b.GROUPS.items():
        batch=[]
        for day in days:
            part=[]
            for j in range(8640):
                row=next(it)
                for col in ("ms","start","end","right"):
                    if row[col]:
                        row[col]=int(row[col])
                ensure(row["day"]==str(day) and row["ms"]==b.epoch(day)+10000*j,"grid timestamp")
                part.append(row)
            ensure(quality[str(day)]["reasons"]==sampling.splits(part),"changed breakdown")
            batch.extend(part)
        output.extend(predict.project(batch,model,group))
    ensure(next(it,None) is None and sampling.table(output,predict.FIELDS)==expected,"prediction mismatch")
    return output,pins,D(model["cut_bp"]),damage


def outcome(row,bars,cut,damage):
    s=row["start"]
    ensure(s%M==0 and 30000<=s-row["right"]<90000 and row["end"]==s+5*M,"window")
    bp=sampling.span(bars,s)
    return dict(row,range_bp=bp,high=int(bp>cut) if bp is not None else None,
                exposed=any(s+j*M in damage for j in range(5)))


def run(record=False):
    rows,pins,cut,damage=predictions()
    prices={str(d):predict.bars(d,pins[str(d)]["1m"])[0] for d in b.DAYS}
    bad={d:set(v) for d,v in damage.items()}
    scored=[outcome(r,prices[r["day"]],cut,bad[r["day"]]) for r in rows]
    result={g:compare.evaluate([r for r in scored if r["group"]==g],list(map(str,days)))
            for g,days in b.GROUPS.items()}
    decision="new_prospective_request_only" if all(v["eligible"] for v in result.values()) else "do_not_promote"
    data=dict(groups=result,decision=decision,cut_bp=str(cut),predictions=PRED,version="6J1-v1")
    b.deliver({b.DOC/"J1.json":b.encoded(data),
               b.DATA/"scored.csv":sampling.table(scored,predict.FIELDS+["range_bp","high","exposed"])},record)
    return data


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    v=run(p.parse_args().record)
    print(v["decision"])
    for g,x in v["groups"].items():
        print(g,x["checks"],x["all"],x["capped"])
