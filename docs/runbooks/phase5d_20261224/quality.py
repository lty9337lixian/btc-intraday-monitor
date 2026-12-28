"""Rebuild the offline evidence ledger. No writes to any earlier result, exporter or service."""
from collections import Counter,defaultdict
from dataclasses import replace
from datetime import date
from hashlib import sha256,file_digest
import json
import sys
import time
from monitor.backfill import day_start,filename
from monitor.phase5d.candidate import BASE,require
from monitor.phase5d.quality import M,VERSION,original,assess,incident,EXACT
from docs.runbooks.peak_20261220 import daily_check as old
from docs.runbooks.peak_20261220 import identity
from docs.runbooks.check_20261220 import audit
from .days import DAYS,EXTRA

ROOT=BASE/"runtime/phase5d_20261224"
CACHE="9f21da4a78b66b5df70118fa7d11a52e43adcc767f3ae2cd758d744a8a4165af"


def days():
    daily,gaps,volumes=old.history()
    blob=(ROOT/"extra1.json").read_bytes()
    require(sha256(blob).hexdigest()==CACHE,"changed extra scan")
    for number,record in zip(EXTRA,json.loads(blob),strict=True):
        day=date(2026,12,number)
        path=DAYS/(filename(day)+".zip")
        require(path.resolve()==path and path.stat().st_size==record["bytes"],"wrong file")
        with path.open("rb") as src:
            require(file_digest(src,"sha256").hexdigest()==record["sha256"]==EXTRA[number],"invalid day")
        first=day_start(day)
        rows=record["rows"]
        require(record["utc"]==day.isoformat() and [r[0] for r in rows]==list(range(first,first+1440*M,M))
                and daily[first-M][2]+1==rows[0][1] and first==max(daily)+M,"day boundary")
        daily.update((r[0],r) for r in rows)
        gaps.extend(record["gaps"])
        volumes.append(dict(day=str(number),rows=sum(r[3] for r in rows),sha256=EXTRA[number]))
    return daily,gaps,volumes


def run(*,save=False):
    saved=old.minutes()
    daily,holes,volumes=days()
    bars=audit.public()["perp"]
    parents=audit.extract_parents()
    raw=identity.run()
    exact={x["start"]:x for x in raw["minutes"]}
    require(exact.keys()==EXACT.keys() and len(raw["minutes"])==2,"exact selection")
    checks=[]
    comparisons=[]
    provisional=time.time_ns()//1000000
    for t,record in saved.items():
        card=record["card"]
        rev=record["revision"]["perp"]
        require(card["end"]==t+M,"wrong minute")
        bad,initial=audit.recheck_fields(card,"perp",rev,parents,bars[t])
        require(not bad and not initial,"different public bar or source")
        check=assess(original(card),rev,[daily[t-M],daily[t],daily[t+M]],bars[t],
                     audited=provisional,exact=exact.get(t))
        comparisons.append(check)
        checks.append(rev["proof"])
    unique=audit.anchor_summary(checks)
    relevant=[(a,b) for a,b,_,_ in holes if checks[0]["left"]<a<=b<checks[-1]["right"]]
    require(sum(b-a+1 for a,b in relevant)==unique["unseen_ids"],"daily skipped ledger")
    require(all(a[1]<b[0] for a,b in zip(relevant,relevant[1:])),"overlapping gaps")
    require(len(comparisons)==(audit.END-audit.BEGIN)//M==8753,"partial sample")
    audited=time.time_ns()//1000000
    require(audited>=provisional,"clock change")
    first=Counter()
    later=Counter()
    sources=Counter()
    cross=defaultdict(Counter)
    stats=Counter()
    lines=[]
    selected={}
    changes=[]
    for row in comparisons:
        result=replace(row,audited=audited)
        source=result.first
        require(result.at(source.visible-1) is None and result.at(audited-1)["retrospective"] is None,
                "evidence leaked through cutoff")
        report=result.at(audited)
        first[source.first]+=1
        later[result.classification]+=1
        sources["+".join(result.sources)]+=1
        cross[source.first][result.classification]+=1
        initial=report["original"]
        raw_first=saved[source.end-M]["card"]["markets"]["perp"]
        require(initial["count"]==raw_first.get("count") and
                initial["tape_count"]==(raw_first.get("check") or {}).get("count"),"published count changed")
        if source.count is not None:
            stats["first_known_minutes"]+=1
            stats["first_displayed_trades"]+=source.count
            stats["first_peak_minutes"]+=int(source.count>=10000)
            stats["first_peak_with_skips"]+=int(source.count>=10000 and result.skipped>0)
            if (source.count>=10000)!=(result.count>=10000):
                changes.append(dict(start=source.end-M,displayed=source.count,daily=result.count))
        if source.tape_count is not None:
            stats["first_tape_minutes"]+=1
            stats["first_tape_trades"]+=source.tape_count
        stats["trades"]+=result.count
        stats["with_skips"]+=int(result.skipped>0)
        stats["daily_peak_minutes"]+=int(result.count>=10000)
        stats["daily_peak_with_skips"]+=int(result.count>=10000 and result.skipped>0)
        if result.raw_identity:
            stats["exact_trades"]+=result.count
        if source.end-M in EXACT or source.end-M in (1797643740000,1797376920000):
            selected[source.end-M]=report
        lines.append((json.dumps(report,separators=(",",":"),sort_keys=True)+"\n").encode())
    problem=incident(audited,audited)
    payload=b"".join(lines)
    summary=dict(version=VERSION,market="perp",symbol="BTCUSDT",audited=audited,
                 original_manifest=old.ORIGINAL,history_cache=old.PIN,extra_cache=CACHE,
                 days=volumes,archive_trades=sum(x["rows"] for x in volumes),
                 start=audit.BEGIN,stop=audit.END,minutes=len(lines),stats=dict(stats),
                 changed_peak_group=changes,first=dict(first),retrospective=dict(later),sources=dict(sources),
                 first_vs_retrospective={k:dict(v) for k,v in cross.items()},
                 boundaries=unique,official_gap_ranges=len(relevant),selected=selected,
                 exact_proof=raw,separate_incident=problem,
                 ledger_sha256=sha256(payload).hexdigest(),original_changes=0)
    if save:
        target=ROOT/"quality_rows.jsonl"
        require(target.resolve()==target,"unsafe destination")
        with target.open("xb") as f:
            f.write(payload)
    return summary


if __name__=="__main__":
    require(sys.argv[1:] in ([],["--ledger"]),"usage: [--ledger]")
    print(json.dumps(run(save=len(sys.argv)==2),indent=2))
