"""Verify the whole prediction grid before opening any evaluation path."""
import argparse
from decimal import Decimal as D
import csv
from .base import DOC,DATA,locked,encoded,ensure,deliver,M
from . import forecast as pre,inputs,sampling as s,compare

PRED="02c7c4c65e5ff373582a02f0f1137d034cd57d6f92df774a5152ad3cf2c3351c"
MODEL="ec053f1c38ec55b2c8aaee3448c39131827e6d9bd6059cc803770c9f08a1991d"
CAL="af4b156ecc9ef289bb5bbe5ecdba4a230669adaac6cf4c5b2f496e18eae226f8"


def prediction_lock():
    fit,pred=pre.forecast(False)
    locked(DATA/"predictions.csv",PRED,1024*1024)
    locked(DOC/"I2_model.json",MODEL,65536)
    locked(DATA/"calibration.csv",CAL,1024*1024)
    return fit,pred


def outcomes(pred,cut,prices,affected):
    scored=[]
    for row in pred:
        start=int(row["start"])
        ensure(start+5*M==int(row["end"]) and start>=int(row["right"])+30000,"interval")
        value=s.span(prices[row["day"]],start)
        high=None if value is None else int(value>cut)
        scored.append(dict(row,range_bp=value,high=high,
                           exposed=any(start+j*M in affected for j in range(5))))
    return scored


def run(record=False):
    fit,pred=prediction_lock()
    with (DATA/"minute_check.csv").open(newline="") as f:
        covered={int(r["minute_ms"]) for r in csv.DictReader(f) if r["linked_gap"]=="True"}
    ensure(len(covered)==3058,"changed diagnostic")
    scored=outcomes(pred,D(fit["cut_bp"]),inputs.price_days(),covered)
    results=compare.evaluate(scored,list(map(str,pre.TEST)))
    results.update(version="6I-2-v1.1",prediction_pin=PRED,model_pin=MODEL,cut_bp=fit["cut_bp"])
    deliver({DATA/"evaluated.csv":s.table(scored,pre.COLUMNS+["range_bp","high","exposed"]),
             DOC/"I2.json":encoded(results)},record)
    print(results["decision"],results["checks"])
    print(results["all"])
    return results


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    run(p.parse_args().record)
