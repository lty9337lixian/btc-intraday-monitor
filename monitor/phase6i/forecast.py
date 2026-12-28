"""Create predictions with calibration labels only. Held-back prices are not loaded here."""
import argparse
from .base import M,DATA,DOC,DAYS,strict_json,verify_stage,deliver,encoded,ensure,epoch
from . import inputs,minutes,quality,logit as model,sampling as s

I1="a04bcf37cc6c2bbe83100be745048a89ad409f6f73f06805b92e910740ae1d60"
TRAIN=DAYS[:3]
TEST=DAYS[3:]
COLUMNS="day ms right start end p_a marked_a p_b marked_b outside".split()


def source_guard():
    verify_stage(1,I1)
    quality.checks()
    info=strict_json((DOC/"I1_quality.json").read_bytes())["total"]
    ensure(info["price_diff"]==info["count_diff"]==0,"unresolved bar discrepancy")


def data():
    selected=[r for r in inputs.calendar() if r["reason"]=="chosen"]
    train=[r for r in selected if r["day"] in {str(d) for d in TRAIN}]
    test=[r for r in selected if r["day"] in {str(d) for d in TEST}]
    ensure(len(train)==565 and len(test)==945 and train+test==selected and
           int(train[-1]["end"])<=epoch(TEST[0])<=int(test[0]["ms"]),"wrong split")
    ensure(all(int(a["end"])<=int(b["ms"]) for a,b in zip(selected,selected[1:])),"overlap")
    return train,test


def training_prices():
    index=strict_json((DOC/"I1_inputs.json").read_bytes())
    result={}
    for d,line in zip(TRAIN,index[:len(TRAIN)],strict=True):
        bars,pair=minutes.load(d)
        ensure(line["utc"]==str(d) and list(pair)==line["hashes"][2:],"calibration data drift")
        result[str(d)]=bars
    return result


def calibrate(rows,bars):
    ensure(set(bars)=={str(d) for d in TRAIN} and all(x["day"] in bars for x in rows),
           "wrong training dates")
    spans=[s.span(bars[r["day"]],int(r["start"])) for r in rows]
    ensure(None not in spans,"unknown calibration label")
    cut=model.quantile(spans)
    y=[int(v>cut) for v in spans]
    features=[model.features(r) for r in rows]
    stats=dict(train=len(rows),high=sum(y),cut_bp=str(cut),columns=model.NAMES,
               minimum=list(map(min,zip(*features))),maximum=list(map(max,zip(*features))))
    for k in ("a","b"):
        x=[v[:-1] for v in features] if k=="a" else features
        fitted=model.fit(x,y)
        fitted["train_flags"]=sum(model.predict(fitted,r)[1] for r in x)
        stats[k]=fitted
    ensure(stats["a"]["center"]==stats["b"]["center"][:-1] and
           stats["a"]["sd"]==stats["b"]["sd"][:-1],"basis mismatch")
    return stats,[dict(day=r["day"],ms=r["ms"],range_bp=v,high=flag)
                  for r,v,flag in zip(rows,spans,y,strict=True)]


def project(fit,r):
    row={k:r[k] for k in COLUMNS[:5]}
    x=model.features(r)
    row["p_a"],row["marked_a"]=model.predict(fit["a"],x[:-1])
    row["p_b"],row["marked_b"]=model.predict(fit["b"],x)
    row["outside"]="|".join(s for s,v,a,b in zip(model.NAMES,x,fit["minimum"],fit["maximum"],strict=True)
                            if not a<=v<=b)
    return row


def forecast(record=False):
    source_guard()
    train,test=data()
    stats,labels=calibrate(train,training_prices())
    forecasted=[project(stats,r) for r in test]
    deliver({DOC/"I2_model.json":encoded(stats),
             DATA/"calibration.csv":s.table(labels,["day","ms","range_bp","high"]),
             DATA/"predictions.csv":s.table(forecasted,COLUMNS)},record)
    return stats,forecasted


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    fit,rows=forecast(p.parse_args().record)
    print(fit["train"],fit["high"],fit["cut_bp"],len(rows))
    for rule in ("a","b"):
        print(rule,fit[rule]["threshold"],fit[rule]["train_flags"],fit[rule]["max_gradient"])
