"""Offline BTC sample inventory. No server routes, decisions, alerts or database writes."""
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import gzip
from hashlib import sha256
from io import BytesIO
import json
import math
from pathlib import Path
import sys

from .minute_review import groups
from .rules import pairs, EVENTS
from .storage import observed_number, restored_bar
from .supply_source import DECISION_VERSION, FORMAT, M, MARKETS, S, window
from .supply_validation import (original_price as bar, proof, validate_card,
                                validate_decision, whole)

VERSION = "btc-supply-v1"
HORIZONS = (5,15,60)


def encode(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode()


def digest(obj):
    return sha256(encode(obj)).hexdigest()


def later_minute(cards,t,h,at):
    initial=t+2*M
    final=initial+h*M
    result=dict(end=t,horizon=h,due=final+15000)
    if at<result["due"]:
        return dict(result,state="pending")
    if cards[t]["visible"]>=t+M:
        return dict(result,state="late_event")
    prices=[]
    missing=[]
    for target,side in ((initial,"entry"),(final,"exit")):
        c=cards.get(target)
        price=bar(c["markets"]["perp"],target) if c and c["visible"]<=at else None
        if price is None:
            missing.append(side)
        else:
            prices.append(str(price))
    if missing:
        return dict(result,state="missing_"+ "_".join(missing))
    # No exposure or return estimate. Record which two observable cards made the sample usable.
    return dict(result,state="scorable",source=[cards[k]["sha256"] for k in (initial,final)],
                published=max(cards[k]["visible"] for k in (initial,final)))


def ratio(d,m):
    n=d.get("market",{}).get(m,{}).get("ratio")
    return n if type(n) in (int,float) and -1<=n<=1 else None


def event_class(t,d):
    cls=d.get("stratum")
    if d["result"] not in ("opp","same") or cls is None:
        return None
    f,s=ratio(d,"perp"),ratio(d,"spot")
    month=datetime.fromtimestamp(t/1000,timezone.utc).strftime("%Y-%m")
    if (not f or not s or (f*s<0)!=(d["result"]=="opp")
            or not isinstance(cls,list) or len(cls)!=4 or cls[0]!=month or cls[1]!=(1 if f>0 else -1)
            or not all(type(x) is int and x in (0,1) for x in cls[2:])):
        raise ValueError("contradictory pairing evidence")
    return tuple(cls)


def later_decision(t,d,later,at):
    due=t+14*S
    result=dict(end=t,due=due)
    if at<due:
        return dict(result,state="pending")
    if not ratio(d,"perp"):
        return dict(result,state="missing_direction")
    seen=later.get("observed")
    label=later.get("label")
    if seen is not None and (type(seen) is not int or not due<=seen<=at):
        return dict(result,state="invalid_observation")
    values,ids,missing=[],[],[]
    for raw,target,name in zip(later.get("prices",[None,None]),(t+2*S,due),("entry","exit"),strict=True):
        if (not raw or raw[1]!=target or not target<=raw[-2]<=raw[-1]<=(seen or at)
                or (p:=restored_bar(raw[1:7])) is None):
            missing.append(name)
        else:
            values.append(p.o)
            ids.append(raw[0])
    if missing:
        return dict(result,state="missing_"+"_".join(missing))
    if label is None or seen is None:
        return dict(result,state="unpublished_label")
    sign=1 if ratio(d,"perp")>0 else -1
    change=label.get("directional_change")
    if (ids!=label.get("input_ids") or values!=[observed_number(label.get(k)) for k in ("base","end")]
            or type(change) not in (float,int) or not math.isclose(change,
                float((values[1]/values[0]-1)*sign),abs_tol=1e-14,rel_tol=1e-12)):
        return dict(result,state="label_mismatch")
    return dict(result,state="scorable",observed=seen,input_ids=ids)


def pairing(decisions,start,stop):
    pool=[]
    for t,d in sorted(decisions.items()):
        if not start<t<=stop or t%S:
            raise ValueError("event outside window")
        if d and d["result"] in EVENTS:
            pool.append((t,d["result"],event_class(t,d)))
    selected=pairs(pool)
    matched=[[t,selected[t]] for t,k,_ in pool if k=="opp" and t in selected]
    return dict(version=DECISION_VERSION,first=(start//S+1)*S,after=(stop//S+1)*S,
                input_sha256=digest([[t,decisions[t]] for t,_,_ in pool]),pairs=matched,
                unpaired=[dict(end=t,group=k,reason="unclassified" if cls is None else "no_match")
                          for t,k,cls in pool if t not in selected])


def load(source):
    with gzip.open(source,"rb") as stream:
        for i,line in enumerate(iter(lambda:stream.readline(256*1024+1),b"")):
            if len(line)>256*1024 or i>5400:
                raise ValueError("excessive row")
            yield json.loads(line)


def unpack(reader):
    rows=iter(reader)
    meta=next(rows)
    if meta.get("kind")!="meta" or meta.get("version")!=FORMAT:
        raise ValueError("source format")
    start,stop,at=(meta[k] for k in ("start","stop","asof"))
    window(start,stop,at)
    minutes,points,endpoints={},{},{}
    for row in rows:
        k=row.get("kind")
        if k=="end":
            if next(rows,None) is not None or row["minutes"]!=len(minutes) or row["decisions"]!=len(points):
                raise ValueError("invalid footer")
            break
        rows_by_end={"minute":minutes,"decision":points,"endpoint":endpoints}.get(k)
        t=row["end"]
        if (rows_by_end is None or type(t) is not int or t in rows_by_end
                or (k=="endpoint" and not (stop<t<=min(stop+62*M,at-15000) and t%M==0))):
            raise ValueError("invalid or duplicate slot")
        rows_by_end[t]=row
    else:
        raise ValueError("missing source footer")
    if (sorted(minutes)!=list(range(start+M,stop+M,M)) or
            sorted(endpoints)!=list(range(stop+M,min(stop+62*M,at-15000)+1,M)) or
            sorted(points)!=list(range((start//S+1)*S,stop+1,S))):
        raise ValueError("incomplete natural grid")
    return start,stop,at,minutes,points,endpoints


def inventory(reader,locked=None):
    start,stop,at,minutes,points,extra=unpack(reader)
    cards={t:x["card"] for t,x in {**minutes,**extra}.items()}
    for t,c in cards.items():
        validate_card(c,t,at)
    facts=[]
    later=[]
    for t,row in sorted(minutes.items()):
        card=row["card"]
        book=row["book"]
        if (set(book)!={"full","seconds","bins"} or type(book["full"]) is not bool
                or not whole(book["seconds"]) or not whole(book["bins"])
                or not 0<=book["seconds"]<=60 or not 0<=book["bins"]<=book["seconds"]//5
                or book["full"] and book["bins"]!=12 or not card and book["seconds"]):
            raise ValueError("bad book totals")
        facts.append(dict(end=t,card=card,book=book))
        checks=row["revision"]
        for m,rev in checks.items():
            if (m not in MARKETS or not card or rev["proof"]["end"]!=t
                    or set(rev)!={"seq","parent","ready","batch_end","proof"}
                    or not whole(rev["seq"]) or rev["parent"] is not None and not whole(rev["parent"])
                    or rev["batch_end"]%M or not t<=rev["batch_end"]<=t+3*M
                    or not rev["batch_end"]<=rev["ready"]<=at):
                raise ValueError("wrong or future revision")
            proof(rev["proof"],t,rev["ready"])
        later.append(dict(end=t,checks=checks,physical=row["physical"]))
    decisions={}
    for t,row in sorted(points.items()):
        d=row["decision"]
        validate_decision(d,t,at)
        decisions[t]=d
    fixed=pairing(decisions,start,stop)
    if locked is not None and locked!=fixed:
        raise ValueError("locked membership changed")
    events={t:d for t,d in decisions.items() if d and d["result"] in EVENTS}
    scores={t:later_decision(t,d,points[t]["followup"],at) for t,d in events.items()}
    combined=[]
    for a,b in fixed["pairs"]:
        states=[scores[a]["state"],scores[b]["state"]]
        status="pending" if "pending" in states else "scorable" if states==["scorable"]*2 else "unscored"
        combined.append(dict(opp=a,same=b,state=status,reasons=states))
    hits=[dict(end=t,result=cards[t]["result"]) for t in sorted(minutes,reverse=True)
          if cards[t] and cards[t]["result"] in ("buy","sell")]
    clusters=groups(hits)
    outcomes=[later_minute(cards,r["end"],h,at) for r in hits for h in HORIZONS]
    return dict(version=VERSION,start=start,stop=stop,asof=at,minutes=facts,
                decisions=[dict(end=t,decision=d) for t,d in decisions.items()],
                later=later,minute_followup=outcomes,clusters=clusters,
                decision_followup=list(scores.values()),pairing=fixed,pair_followup=combined)


def coverage(inventory):
    rows=inventory["minutes"]
    outcomes=inventory["minute_followup"]
    folded={x["end"] for x in inventory["clusters"]}
    bands={g:Counter() for g in ("all","peak","other","unknown","top_abs_net")}
    first={m:Counter() for m in MARKETS}
    last={m:Counter() for m in MARKETS}
    amended={m:Counter() for m in MARKETS}
    totals=Counter()
    results=Counter()
    latencies=[]
    runs=set()
    baseline=[]
    values=sorted(Decimal(x["card"]["markets"]["perp"]["net"]).copy_abs()
                  for x in rows if x["card"] and x["card"]["markets"]["perp"].get("net") is not None)
    cut=values[(95*len(values)+99)//100-1] if values else None
    streak=longest=raw=0
    misses=Counter()
    for x,y in zip(rows,inventory["later"],strict=True):
        c=x["card"]
        if c:
            runs.add(c["run"])
            latencies.append(c["visible"]-x["end"])
            if c.get("threshold") is not None:
                baseline.append((x["end"],c["visible"],c["history"]))
        results[c["result"] if c else "unavailable"]+=1
        markets=c["markets"] if c else {}
        for m in MARKETS:
            fact=markets.get(m,{})
            old=fact.get("check") or {}
            if fact.get("count") is not None:
                totals[m]+=fact["count"]
            first[m][fact.get("reason","unavailable")]+=1
            latest=y["checks"].get(m)
            new=latest["proof"] if latest else {}
            last[m][new.get("state","unavailable")]+=1
            if (latest and latest["batch_end"]>x["end"] and
                    new.get("state") not in ("awaiting_check","missing_parent","invalid_evidence")):
                amended[m]["later_checks"]+=1
            if old.get("digest") and new.get("digest"):
                amended[m]["comparable"]+=1
                amended[m]["changed_digest"]+=int(old["digest"]!=new["digest"])
                amended[m]["official_count_delta"]+=new["expected"]-old["expected"]
                if old["state"]!=new["state"]:
                    amended[m][old["state"]+"_to_"+new["state"]]+=1
        book=x["book"]
        p=markets.get("perp",{})
        q=p.get("count")
        band="unknown" if q is None else "peak" if q>=10000 else "other"
        high=p.get("net") is not None and Decimal(p["net"]).copy_abs()>=cut
        ok=all(markets.get(m,{}).get("grade")=="verified" for m in MARKETS)
        for name in ["all",band]+(["top_abs_net"] if high else []):
            bands[name].update(minutes=1, verified=int(ok), book=int(book["full"]),
                               both=int(ok and book["full"]), seconds=book["seconds"],
                               bins=book["bins"],joint_bins=book["bins"] if ok else 0)
        physical=y["physical"]
        missing=set(physical["invalid_slots"])
        if (set(physical)!={"invalid_slots","seconds","missed"} or not whole(physical["seconds"])
                or not all(whole(v) for v in physical["invalid_slots"])
                or len(missing)!=len(physical["invalid_slots"]) or not missing<=set(range(60))
                or any(not whole(n) for n in physical["missed"].values())
                or 60-len(missing)!=physical["seconds"]
                or sum(physical["missed"].values())!=len(missing)
                or book["seconds"]>physical["seconds"]):
            raise ValueError("bad physical seconds")
        raw+=physical["seconds"]
        misses.update(physical["missed"])
        for i in range(60):
            streak=streak+1 if i in missing else 0
            longest=max(longest,streak)
    decisions=inventory["decisions"]
    def valid(d):
        return d is not None and d["written"]<=d["cutoff"]+2000 and all(
            ratio(d,m) is not None for m in MARKETS)
    def outcome_stats(items):
        counts=Counter(x["state"] for x in items)
        return dict(total=len(items),mature=len(items)-counts["pending"],
                    scorable=counts["scorable"],unscored=len(items)-counts["pending"]-counts["scorable"],
                    reasons=counts)
    def stamp(t):
        return datetime.fromtimestamp(t/1000,timezone.utc).date().isoformat()
    def hits(day=None):
        return {k:{str(h):outcome_stats([x for x in outcomes if x["horizon"]==h
                                     and (day is None or stamp(x["end"])==day)
                                     and (k=="raw" or x["end"] in folded)]) for h in HORIZONS}
                for k in ("raw","folded_latest")}
    days={}
    for day in sorted({stamp(x["end"]) for x in rows}):
        days[day]=dict(minutes=sum(stamp(x["end"])==day for x in rows),
                       points=sum(stamp(x["end"])==day for x in decisions),
                       hits=hits(day),
                       events=outcome_stats([x for x in inventory["decision_followup"] if stamp(x["end"])==day]),
                       pairs=outcome_stats([x for x in inventory["pair_followup"] if stamp(x["opp"])==day]))
    return dict(version=VERSION,start=inventory["start"],stop=inventory["stop"],asof=inventory["asof"],
                minutes=len(rows),cards=len(latencies),runs=len(runs),first_states=first,
                last_states=last,amendments=amended,first_counts=totals,results=results,
                first_comparable=baseline[0] if baseline else None,comparable=len(baseline),
                max_visible_ms=max(latencies,default=None),bands=bands,
                top_cut=str(cut) if cut is not None else None,
                physical=dict(good=raw,total=len(rows)*60,reasons=misses,longest_bad_seconds=longest),
                points=len(decisions),both_on_time=sum(valid(x["decision"]) for x in decisions),
                both_decidable=sum(valid(x["decision"]) and x["decision"]["result"]!="gap"
                                   for x in decisions),
                decision_results=Counter(x["decision"]["result"] if x["decision"] else
                                         "unavailable" for x in decisions),
                book60=sum(x["decision"] is not None and x["decision"]["book"] is not None
                           for x in decisions),
                events=outcome_stats(inventory["decision_followup"]),
                unpaired=len(inventory["pairing"]["unpaired"]),pairs=outcome_stats(inventory["pair_followup"]),
                pairing_sha256=digest(inventory["pairing"]),minute_hits=hits(),utc_days=days)


def export(source,destination,lock=None):
    fixed=json.loads(lock.read_bytes()) if lock else None
    with source.open("rb") as raw:
        payload=raw.read(64*1024**2+1)
    if len(payload)>64*1024**2:
        raise ValueError("excessive snapshot")
    fingerprint=sha256(payload).hexdigest()
    result=inventory(load(BytesIO(payload)),fixed)
    report=coverage(result)
    destination.mkdir(mode=0o700,exist_ok=False)
    checks={}
    for key in ("minutes","decisions","later","clusters","minute_followup","decision_followup",
                "pairing","pair_followup","summary"):
        path=destination/(key+".json")
        data=report if key=="summary" else result[key]
        encoded=encode(data)+b"\n"
        with path.open("xb") as f:
            f.write(encoded)
        checks[path.name]=sha256(encoded).hexdigest()
    # No completed manifest is present if a write failed.
    with (destination/"manifest.json").open("xb") as f:
        f.write(encode(dict(source_sha256=fingerprint,files=checks,version=VERSION))+b"\n")
    return report


if __name__=="__main__":
    if len(sys.argv) not in (3,4):
        raise SystemExit("python -m monitor.supply source.jsonl.gz NEW_DIRECTORY [locked_pairing.json]")
    print(json.dumps(export(*map(Path,sys.argv[1:])),indent=2))
