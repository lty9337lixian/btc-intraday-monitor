"""Separate later public-day evidence from original published continuity."""
from datetime import date
from decimal import Decimal as D
from hashlib import file_digest,sha256
from collections import Counter
import gzip
import json

from monitor.backfill import day_start,filename
from monitor.offline_archive import require
from docs.runbooks.check_20261220 import audit
from .daily_scan import BASE,DAYS,PINS
from .identity import run as identities

M=60000
CACHE=BASE/"runtime/labs_20261220/daily_v1.jsonl"
PIN="dcb16765310860abec3632f1e1d0e719863f571ef8079fade913845564ba5262"
ORIGINAL="1c6541c6b8db29a0cc4fde85bfaa5805a4d4e3d505648c84ba47f8154b9eacdb"


def minutes():
    require(sha256((audit.HERE/"inputs.sha256").read_bytes()).hexdigest()==ORIGINAL,"changed source set")
    audit.anchors()
    records={}
    for key in audit.SOURCES:
        with gzip.open(audit.DATA/key) as src:
            for s in src:
                x=json.loads(s)
                if x["kind"]!="minute":
                    continue
                t=x["end"]-M
                require(t not in records and x["card"]["end"]==t+M,"duplicate or shifted minute")
                records[t]=x
    require(list(records)==list(range(audit.BEGIN,audit.END,M)),"capture coverage")
    return records


def history():
    raw=CACHE.read_bytes()
    require(sha256(raw).hexdigest()==PIN,"rerun daily_scan from the original sealed inputs")
    result={}
    gaps=[]
    counts=[]
    prior=None
    for key,line in zip(sorted(PINS),raw.splitlines(),strict=True):
        d=date(2026,12,int(key))
        path=DAYS/(filename(d)+".zip")
        block=json.loads(line)
        with path.open("rb") as f:
            require(file_digest(f,"sha256").hexdigest()==block["sha256"]==PINS[key] and
                    path.stat().st_size==block["bytes"] and block["utc"]==d.isoformat(),"different day")
        rows=block["rows"]
        require([r[0] for r in rows]==list(range(day_start(d),day_start(d)+1440*M,M)),"day minute grid")
        if prior is not None:
            require(rows[0][1]==prior+1,"verify UTC boundary gap before use")
        prior=rows[-1][2]
        gaps.extend(block["gaps"])
        result.update((r[0],r) for r in rows)
        counts.append(dict(day=key,rows=sum(r[3] for r in rows),sha256=PINS[key]))
    return result,gaps,counts


def compare(row,before,after,proof,bar):
    t,first,last,n,*amounts=row
    require(t==bar[0] and proof["end"]==t+M and before[0]==t-M and after[0]==t+M,"unaligned")
    require(0<before[2]<first<=last<after[1] and n>=1,"invalid trade span")
    skipped=after[1]-before[2]-1-n
    require(skipped>=0,"negative skip")
    require([D(v) for v in (n,*amounts)]==[D(bar[i]) for i in (8,7,10,5,9,1,2,3,4)],
            "daily record disagrees with independent minute")
    require((before[2],after[1],n,skipped)==tuple(proof[k] for k in ("left","right","count","skipped")),
            "daily trade anchors, count or skipped differ")
    return skipped


def run():
    saved=minutes()
    daily,holes,volumes=history()
    bars=audit.public()["perp"]
    parents=audit.extract_parents()
    common=sorted(t for t in saved if t-M in daily and t in daily and t+M in daily)
    require(common==list(range(audit.BEGIN,max(daily),M)),"incomplete anchor grid")
    checks=[]
    stats=Counter()
    sample=[]
    first_publication=Counter()
    first_peak_skips=Counter()
    reclassified=[]
    for t in common:
        rec=saved[t]
        card=rec["card"]
        first=card["markets"]["perp"]
        revision=rec["revision"]["perp"]
        p=revision["proof"]
        bad,initial=audit.recheck_fields(card,"perp",revision,parents,bars[t])
        require(not bad and not initial,"saved sums changed")
        k=compare(daily[t],daily[t-M],daily[t+M],p,bars[t])
        checks.append(p)
        state=(first.get("check") or {}).get("state","unavailable")
        first_publication[state]+=1
        if state!="unavailable":
            require(all(first["check"][j]==p[j] for j in ("digest","count","skipped","left","right")),
                    "initial and later trade proofs differ")
        n=first.get("count")
        peak=n is not None and n>=10000
        stats["minutes"]+=1
        stats["trades"]+=p["count"]
        stats["with_skips"]+=int(k>0)
        stats["peak_minutes"]+=int(peak)
        stats["peak_with_skips"]+=int(peak and k>0)
        stats["peak_trades"]+=p["count"] if peak else 0
        stats["first_published_peak_count"]+=n if peak else 0
        later=daily[t][3]>=10000
        stats["daily_peak_minutes"]+=int(later)
        stats["daily_peak_with_skips"]+=int(later and k>0)
        stats["daily_peak_trades"]+=p["count"] if later else 0
        if peak!=later:
            reclassified.append(dict(start=t,first_count=n,daily_count=p["count"],skipped=k))
        if peak and k:
            first_peak_skips[state]+=1
        if peak:
            sample.append(dict(start=t,count=p["count"],skipped=k,first=daily[t][1],last=daily[t][2]))
    unique=audit.anchor_summary(checks)
    relevant=[(a,b) for a,b,_,_ in holes if checks[0]["left"]<a<=b<checks[-1]["right"]]
    require(sum(b-a+1 for a,b in relevant)==unique["unseen_ids"],"daily gap ledger mismatch")
    stats["outside_anchor_grid"]=len(saved)-len(common)
    stats["peak_outside"]=sum((v["card"]["markets"]["perp"].get("count") or 0)>=10000
                              for t,v in saved.items() if t>=max(daily))
    outside=max((x["revision"]["perp"]["proof"] for t,x in saved.items() if t>=max(daily)),
                key=lambda r:r["skipped"])
    return dict(version="btc-public-trade-crosscheck-v1",cache_sha256=PIN,sources=volumes,
                original_manifest=ORIGINAL,start=common[0],stop=common[-1]+M,
                comparable=dict(stats),first_states=dict(first_publication),boundaries=unique,
                first_states_for_peak_with_later_skips=dict(first_peak_skips),reclassified=reclassified,
                daily_gap_ranges=len(relevant),largest_by_trades=max(sample,key=lambda p:p["count"]),
                largest_by_skips=max(sample,key=lambda p:p["skipped"]),
                largest_outside=dict(start=outside["end"]-M,count=outside["count"],skipped=outside["skipped"]),
                exact_trades=identities())


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
