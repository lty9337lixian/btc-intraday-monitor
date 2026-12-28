"""Read-only package checks. Python 3.12, standard library only.
No project imports, network, credentials, database or write operations.
"""
import ast, csv, json, math, statistics
from datetime import datetime, timezone
from collections import Counter
from decimal import Decimal as D
from hashlib import file_digest
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
DOC = BASE/"docs/runbooks"
REVIEW = BASE/"audit"
DATA = REVIEW/"evidence"

def need(ok, what):
    if not ok:
        raise ValueError(what)

def rows(p):
    with p.open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)

def sha(p):
    need(p.resolve() == p and p.is_file() and p.is_relative_to(BASE), "path: "+str(p))
    with p.open("rb") as f:
        return file_digest(f,"sha256").hexdigest()

def load(p):
    return json.loads(p.read_text(encoding="utf-8"))

def content():
    locked = {}
    for line in (BASE/"SHA256SUMS").read_text(encoding="utf-8").splitlines():
        h, key = line.split("  ",1)
        need(key not in locked and sha(BASE/key) == h, key)
        locked[key] = h
    counts=Counter()
    for item in rows(REVIEW/"source_index.csv"):
        key=item["relative_path"]
        need(locked[key]==item["sha256"] and (BASE/key).stat().st_size==int(item["size_bytes"]),key)
        counts[item["scope"]]+=1
    need(counts["project"]==750 and sum(v for k,v in counts.items() if k.startswith("derived-"))==42,"scope")
    print("SHA-256",len(locked),"files (excludes SHA256SUMS itself)")
    baseline=REVIEW/"baselines"
    for v,n in {"5A":50,"5D":56,"5E":56,"5G":14,"R2":59}.items():
        d=baseline/v
        if v=="5A":
            index={s.split()[1]:s.split()[0] for s in (DOC/"server_phase5a_20261214.sha256").read_text().splitlines()}
            diff=[name for name,h in index.items() if locked.get(name)!=h]
            need(len(diff)==17, "5A drift")
        else:
            index=load(d/"candidate.json")["files"]
        need(len(index)==n and all(sha(d/k)==h for k,h in index.items()),v)
    print("Baselines 5A 5D 5E 5G R2 checked. 5A vs current changed",len(diff))
    for stage in 'defghij':
        index=next(DOC.glob("phase6"+stage+"*/SHA256SUMS"))
        original={s.split("  ",1)[1]:s[:64] for s in index.read_text().splitlines()}
        for p in (DATA/("6"+stage.upper())).iterdir():
            need(any(name.endswith("/"+p.name) and h==sha(p) for name,h in original.items()),p.name)
    need(sha(DATA/"6B/day_2026-12-16.html")==load(DOC/"phase6b_20261225/evidence.json")["example_sha256"],"6B")
    src=[k for k in locked if k.endswith(".py")]
    for name in src:
        ast.parse((BASE/name).read_bytes(),filename=name)
    print("Python syntax",len(src),"including baseline copies. Original tree",sum(not k.startswith("audit/") for k in src))

def earlier():
    daily=list(rows(DOC/"phase6a_20261225/daily.csv"))
    need(len(daily)==1096,"6A days")
    for k,count,mean in [("h1",772,1.65),("h2_60_directional",17783,1.02),("h2_60_rv",17783,17.41)]:
        n=sum(int(r[k+"_bp_n"] or 0) for r in daily)
        bp=math.fsum(float(r[k+"_bp_sum"] or 0) for r in daily)/n
        need(n==count and abs(bp-mean)<.00501,k)
        print("6A",k,n,round(bp,4),"bp")
    n=Counter()
    for r in rows(DATA/"6H/trade_paths.csv"):
        if r["status"]=="ok" and r["initial"]=="still" and r["side"] in ("buy","sell"):
            n[r["size"],r["outcome"]]+=1
    for label,total,moved,along in [("large",4442,3193,1665),("small",25422,15877,8249)]:
        a=n[label,"along"]
        move=a+n[label,"against"]
        need((move+n[label,"still"],move,a)==(total,moved,along),"6H "+label)
        print("6H",label,"moved",move,"of",total,"aligned",a)
    gap=load(REVIEW/"gaps.json")
    need(len(gap)==2 and sum(g["missing"] for g in gap)==2235,"gap total")
    for g in gap:
        need(g["archive_count"]-g["reported_local_count"]==g["missing"]==g["id_end"]-g["id_start"]+1,"gap arithmetic")
    print("Gap arithmetic only. To verify original archives use check_gaps.py separately.")

def quantile(v):
    return sorted(v)[(3*len(v)+3)//4-1]

def vector(row):
    t=int(row["ms"])
    theta=math.tau*(t%86400000)/86400000
    return [math.sin(theta),math.cos(theta),math.log1p(float(row["history_bp"])),
            math.log1p(float(row["gross"])),math.log1p(int(row["n"])),
            *[float(t%60000==s*1000) for s in (10,20,30,40,50)],
            int(row["delay"])/1000,float(row["imbalance"])]

def prob(model,x):
    z=[1]+[(v-m)/s if s else 0 for v,m,s in zip(x,model["center"],model["sd"],strict=True)]
    arg=math.fsum(a*b for a,b in zip(z,model["beta"],strict=True))
    return 1/(1+math.exp(-arg))

def validate_windows(stage):
    is_i=stage=="6I"
    path=DATA/stage
    docs=DOC/("phase6i_20261226" if is_i else "phase6j_20261227")
    models=load(docs/("I2_model.json" if is_i else "J1_models.json"))
    summary=load(docs/("I2.json" if is_i else "J1.json"))
    cut=D(models["cut_bp"])
    cal=list(rows(DATA/"6I/calibration.csv"))
    need(len(cal)==565 and cut==quantile([D(x["range_bp"]) for x in cal])==D(summary["cut_bp"]),"threshold")
    chosen={}
    times=Counter()
    for x in rows(path/("decisions.csv" if is_i else "grid.csv")):
        d,t=x["day"],int(x["ms"])
        need(datetime.fromtimestamp(t/1000,timezone.utc).date().isoformat()==d and t%86400000==10000*times[d],"grid")
        times[d]+=1
        if x["reason"]=="chosen":
            need(t not in chosen and int(x["start"])==((int(x["right"])+89999)//60000)*60000,"start")
            need(int(x["end"])-int(x["start"])==300000 and int(x["right"])-t-2000==int(x["delay"]) and
                 0<=int(x["delay"])<=1000 and D(x["gross"])>=100000 and 0<abs(D(x["net"]))<=D(x["gross"]),"initial window")
            chosen[t]=x
    need(len(times)==(8 if is_i else 11) and set(times.values())=={8640},"grid length")
    fit={int(x["ms"]) for x in cal}
    if is_i:
        need(len(fit)==565 and fit==set(sorted(chosen)[:565]),"calibration")
        hist=quantile([D(chosen[t]["history_bp"]) for t in fit])
        need(hist==D(load(DOC/"phase6j_20261227/J1_models.json")["past_p75"]),"R cut")
    else:
        need(models["a"]==load(DOC/"phase6i_20261226/I2_model.json")["a"],"A parameters changed")
    pred=list(rows(path/"predictions.csv"))
    scored=list(rows(path/("evaluated.csv" if is_i else "scored.csv")))
    need(len(pred)==len(scored)==(945 if is_i else 1932),"batch size")
    need({int(x["ms"]) for x in scored}==set(chosen)-fit and len({x["ms"] for x in scored})==len(scored),"sample")
    keys="ab" if is_i else "ar"
    for p,y in zip(pred,scored,strict=True):
        need(all(y[k]==v for k,v in p.items()),"predictions vs outcomes")
        x=chosen[int(y["ms"])]
        need(all(x[k]==y[k] for k in ["day","ms","right","start","end"]),"time")
        need(int(y["high"])==int(D(y["range_bp"])>cut),"outcome")
        v=vector(x)
        for k in keys:
            vals={"a":v[:-1],"b":v,"r":[v[2]]}[k]
            probability=prob(models[k],vals)
            need(abs(probability-float(p["p_"+k]))<1e-12,"score "+k)
            need(int(p["marked_"+k])==int(probability>models[k]["threshold"]),"decision "+k)
            if k=="r":
                need(x["history_bp"]==p["history_bp"] and int(p["marked_r"])==int(D(x["history_bp"])>D(models["past_p75"])),"R")
    for group in (["all"] if is_i else ["later","earlier"]):
        batch=[r for r in scored if r.get("group","all")==group]
        rep=summary if is_i else summary["groups"][group]
        need(all(int(l["end"])<=int(r["ms"]) for l,r in zip(batch,batch[1:])),"overlap")
        print(stage,group,len(batch),"high",sum(int(r["high"]) for r in batch))
        for k in keys:
            result=rep["all"][k]
            flags=[x for x in batch if int(x["marked_"+k])]
            hits=sum(int(x["high"]) for x in flags)
            loss=math.fsum((float(x["p_"+k])-int(x["high"]))**2 for x in batch)/len(batch)
            need((hits,len(flags),len(flags)-hits)==(result["hits"],result["marked"],result["false_alarms"])
                 and abs(loss-result["brier"])<1e-12,"totals")
            print(" ",k,hits,"/",len(flags),"Brier",round(loss,6))
            last=-3600000
            used=Counter()
            selected=[]
            for r in batch:
                ts=int(r["ms"])
                take=bool(int(r["marked_"+k])) and used[r["day"]]<3 and ts-last>=3600000
                if not is_i:need(int(take)==int(r["cap_"+k]),"daily cap")
                if take:
                    used[r["day"]]+=1
                    last=ts
                    selected.append(r)
            if not is_i:
                c=rep["capped"][k]
                need((sum(int(x["high"]) for x in selected),len(selected))==(c["hits"],c["marked"]),"capped score")
            elif k=="a":
                need([r["ms"] for r in selected]==[x["ms"] for x in rows(path/"display_slots.csv") if x["reason"]=="show"],"display")
    need(summary["decision"]==("stop_flow_trigger" if is_i else "do_not_promote"),"decision")

if __name__=="__main__":
    content()
    earlier()
    validate_windows("6I")
    validate_windows("6J")
    sample=list(rows(DATA/"6J/timing.csv"))
    need(len(sample)==12 and statistics.median(int(x["end_T"]) for x in sample)==232 and
         abs(statistics.median(float(x["read_paint"]) for x in sample)-11.371)<.001,"timing")
    print("PASS: delivered snapshot and selected derived results. Not a live, deployment, raw data or full test certificate.")
