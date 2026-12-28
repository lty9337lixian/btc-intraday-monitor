"""Reproduce the calibration labels and lock both rules without the new dates."""
import argparse
import csv
from decimal import Decimal as D
from math import log1p
from . import base as b
from ..phase6i import logit as model,forecast,score,inputs
from .base import ensure


def features(row):
    return [log1p(float(row["history_bp"]))]


def marks(params,row):
    x=model.features(row)[:-1]
    p,a=model.predict(params["a"],x)
    q,r=model.predict(params["r"],features(row))
    ensure(r==int(D(row["history_bp"])>D(params["past_p75"])),"threshold mismatch")
    beyond=[k for k,v,lo,hi in zip(model.NAMES[:-1],x,params["min"],params["max"],strict=True)
            if v<lo or v>hi]
    return dict(p_a=p,marked_a=a,p_r=q,marked_r=r,outside="|".join(beyond))


def run(record=False):
    b.guard()
    spec=b.strict_json(b.locked(b.i.DOC/"I2_model.json",score.MODEL,65536))
    rows=[x for x in inputs.calendar() if x["reason"]=="chosen" and x["day"] in set(map(str,forecast.TRAIN))]
    with (b.i.DATA/"calibration.csv").open(newline="") as f:
        old=list(csv.DictReader(f))
    ensure(len(rows)==len(old)==565 and all((x["day"],x["ms"])==(y["day"],y["ms"])
           for x,y in zip(rows,old)),"calibration scope")
    labels=[int(y["high"]) for y in old]
    fit=model.fit([features(x) for x in rows],labels)
    ensure(fit["beta"][1]>0,"not increasing")
    fit["train_flags"]=sum(model.predict(fit,features(x))[1] for x in rows)
    result=dict(version="6J1-v1",from_6i=score.MODEL,cut_bp=spec["cut_bp"],
                past_p75=str(model.quantile([D(x["history_bp"]) for x in rows])),
                a=spec["a"],r=fit,min=spec["minimum"][:-1],max=spec["maximum"][:-1])
    flags=[marks(result,r) for r in rows]
    ensure(all(sum(v["marked_"+k] for v in flags)==141 for k in ("a","r")),"calibration rate")
    b.deliver({b.DOC/"J1_models.json":b.encoded(result)},record)
    return result


if __name__=="__main__":
    parser=argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--record",action="store_true")
    spec=run(parser.parse_args().record)
    print(spec["past_p75"],spec["r"]["threshold"],b.stamp(b.encoded(spec)))
