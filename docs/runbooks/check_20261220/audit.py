"""Local acceptance of the fixed 5A period and the earlier 4.5 transition.
No server connection. Read existing exports only. Non-matches remain in the output.
"""
from bisect import bisect_left, insort
from collections import Counter, deque
from decimal import Decimal as D, localcontext
from hashlib import sha256
from pathlib import Path
import json
import gzip

from monitor import cohort_review as cohort
from monitor.supply_source import M, S
from docs.runbooks.acceptance_20261215.compare import integrity
from .make_probes import SAMPLE

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[2]
DATA=ROOT/"runtime/check_20261220"
PREV=HERE.parent/"acceptance_20261215"
BEGIN=1797227520000
PREFIX=1797219120000
DAY=1440*M
END=1797752700000
SEEN=1797752880000
G=1024**3
B=1024**2
MARKETS=("spot","perp")
SOURCES=("s1.gz","day4.gz","day5.gz","day6.gz","s3.gz")
BASE_SHA="b269dbd1211f392e55add54e8e610d323c29edbc3286bb433e237c107a65ad95"
RELEASE="ea0d840d8295be0370e49ce20f7039b5bb78c8346cc0e90117ecf789f37d051c"


def check(ok,why):
    if not ok:
        raise ValueError(why)


def anchors():
    hashes={}
    for line in (HERE/"inputs.sha256").read_text().splitlines():
        h,name=line.split()
        path=ROOT/name
        check(path.parent==DATA and path.resolve().parent==DATA and not path.is_symlink() and
              sha256(path.read_bytes()).hexdigest()==h and path.name not in hashes,"input pin")
        hashes[path.name]=h
    return hashes


def public():
    out={}
    for m in MARKETS:
        values=json.loads((DATA/f"minute_{m}_20261220.json").read_bytes())
        check([b[0] for b in values]==list(range(PREFIX,END,M)),"public grid")
        for b in values:
            check(len(b)==11 and b[6]==b[0]+M-1 and type(b[8]) is int and b[8]>0
                  and D(b[5])>=D(b[9])>=0 and D(b[7])>=D(b[10])>=0
                  and 0<D(b[3])<=min(D(b[1]),D(b[4]))<=max(D(b[1]),D(b[4]))<=D(b[2]),"public bar")
        out[m]={b[0]:b for b in values}
    return out


def sample(name,grid,bars):
    lines=[json.loads(s) for s in (DATA/name).read_bytes().splitlines()]
    check(len(lines)==len(grid)*2,"missing sample")
    report=[]
    for m in MARKETS:
        items=sorted((r for r in lines if r["market"]==m),key=lambda x:x["start"])
        check([x["start"] for x in items]==sorted(grid),"sample coverage")
        prev=None
        for x in items:
            integrity(x,prev if prev and prev["start"]+M==x["start"] else None)
            prev=x
            b=bars[m][x["start"]]
            wrong=[k for k,j in (("count",8),("qty",5),("quote",7),("buy_qty",9),("buy",10))
                   if D(x[k])!=D(b[j])]
            if not x["ohlc"] or list(map(D,x["ohlc"]))!=list(map(D,b[1:5])):
                wrong.append("ohlc")
            report.append(dict(start=x["start"],market=m,stored=x["count"],public=b[8],
                               skipped=x["skipped"],mismatch=wrong))
    return report


def validate_history(minutes):
    """First usable 5A minute follows an unscorable startup card. All previous eligible
    observations for this exact window must precede the next cutoff."""
    values=[]
    eligible=deque()
    validated=0
    for i,r in enumerate(minutes):
        t=BEGIN+(i+1)*M
        c=r["card"]
        check(t==r["end"],"history grid")
        if not c:
            continue
        while eligible and eligible[0][0]<t-DAY:
            _,old=eligible.popleft()
            values.pop(bisect_left(values,old))
        rank=(99*len(values)+99)//100
        threshold=values[rank-1] if len(values)>=1426 else None
        actual=None if c["threshold"] is None else D(c["threshold"])
        check(c["history"]==len(values) and actual==threshold,"prior-only p99 mismatch")
        check(t<=c["visible"]<=t+M+15000,"late history needs explicit visibility queue")
        validated+=1
        f=c["markets"]["perp"]
        if f["side"] is not None:
            v=D(f["net"]).copy_abs()
            eligible.append((t,v))
            insort(values,v)
    return validated


def quality_block(minutes,checks,decisions,bars,lo,hi):
    current=minutes[(lo-BEGIN)//M:(hi-BEGIN)//M]
    points=[d for d in decisions if lo<d["end"]<=hi]
    check(len(current)==(hi-lo)//M and len(points)==hi//S-lo//S,"window grid")
    good=valid=streak=longest=0
    reasons,labels=Counter(),Counter()
    for p in points:
        d=p["decision"]
        timely=d and d["written"]<=d["cutoff"]+2000 and all(
            cohort.supply.ratio(d,m) is not None for m in MARKETS)
        valid+=int(bool(timely))
    for r in current:
        x=checks[r["end"]]
        labels[r["card"]["result"] if r["card"] else "unavailable"]+=1
        good+=x["physical"]["seconds"]
        reasons.update(x["physical"]["missed"])
        missing=set(x["physical"]["invalid_slots"])
        for slot in range(60):
            streak=streak+1 if slot in missing else 0
            longest=max(longest,streak)
    total=len(current)*60
    visible=sum(r["book"]["seconds"] for r in current)
    peak=[r for r in current if cohort.quality(r)[0]=="peak"]
    return dict(start=lo,stop=hi,minutes=len(current),valid=good,total=total,longest=longest,
                visible=visible,peak_visible=sum(r["book"]["seconds"] for r in peak),
                peak_physical=sum(checks[r["end"]]["physical"]["seconds"] for r in peak),
                reasons=dict(reasons),points=len(points),on_time=valid,results=dict(labels),
                peak_public=sum(bars["perp"][r["end"]-M][8]>=10000 for r in current),
                availability=cohort.evidence(current),book_ok=good*100>=99*total,
                both_ok=valid*1000>=995*len(points) if points else None)


def extract_parents():
    parents={}
    with gzip.open(DATA/"parents.gz","rb") as src:
        for raw in src:
            t,m,run,last,seq,received,ready,bar=json.loads(raw)
            key=(t,m,run)
            check(key not in parents and m in MARKETS and BEGIN<t<=END and t%M==0 and
                  t<=last<=t+3*M and last%M==0 and last<=received<=ready<=SEEN and
                  len(bar)==11 and bar[0]==t-M and bar[6]==t-1 and type(bar[8]) is int,"invalid parent")
            parents[key]=(last,seq,received,ready,bar)
    return parents


def recheck_fields(card,m,revision,parents,fresh):
    p=revision["proof"]
    t=card["end"]
    last,seq,received,ready,bar=parents[t,m,card["run"]]
    check((last,seq,received)==(revision["batch_end"],revision["parent"],p["received_by"])
          and ready<=revision["ready"]<=SEEN and bar[8]==p["expected"] and
          t==p["end"] and len(p["differences"])==5,"wrong revision parent")
    fields=[8,7,10,5,9]  # count, quote, buy quote, BTC, buy BTC (quality.py)
    with localcontext() as ctx:
        ctx.prec=90
        values=[D(bar[j])+D(d) for j,d in zip(fields,p["differences"],strict=True)]
        check(values[0]==p["count"],"proof count")
        bad=[j for n,j in enumerate(fields) if values[n]!=D(fresh[j])]
        first=card["markets"][m]
        origin=first.get("check") or {}
        initial=None
        if origin.get("state") in ("matched","jump_equal","different"):
            initial=[j for n,(k,j) in enumerate((("count",8),("quote",7),("buy",10)))
                     if D(first[k])+D(origin["differences"][n])!=D(fresh[j])]
    return bad,initial


def anchor_summary(proofs):
    if not proofs or any(p.get("state") not in ("matched","jump_equal","different") for p in proofs):
        return None
    duplicated=prior_overlap=0
    for i,(a,b) in enumerate(zip(proofs,proofs[1:])):
        repeated=a["right"]-b["left"]-1
        check(b["end"]==a["end"]+M and 0<=repeated<=min(a["skipped"],b["skipped"]),
              "inconsistent neighboring anchors")
        check(a["count"]>0 and b["count"]>0 and prior_overlap+repeated<=a["skipped"],
              "overlapping anchor gaps exceed available IDs")
        if i>0 and a["count"]==1:
            check(proofs[i-1]["right"]==b["left"],"single-trade anchors disagree")
        prior_overlap=repeated
        duplicated+=repeated
    missing=sum(p["skipped"] for p in proofs)
    check(missing-duplicated==proofs[-1]["right"]-proofs[0]["left"]-1-sum(p["count"] for p in proofs),
          "span anchor discrepancy")
    return dict(sum_with_boundaries=missing,duplicated=duplicated,unseen_ids=missing-duplicated)


def exchange_checks(minutes,checks,bars,parents=None):
    result={}
    for m in MARKETS:
        stats=Counter()
        unknown=[]
        diffs=[]
        crossed=[]
        recheck_errors=[]
        proofs=[]
        for r in minutes:
            t=r["end"]
            b=bars[m][t-M]
            fact=r["card"]["markets"][m] if r["card"] else {}
            stats["official"]+=b[8]
            revision=checks[t]["checks"].get(m) or {}
            p=revision.get("proof",{})
            proofs.append(p)
            if p.get("state") not in ("matched","jump_equal","different"):
                unknown.append(t)
            else:
                stats["tape"]+=p["count"]
                stats["minutes_"+p["state"]]+=1
                for origin in p.get("sources",[]):
                    stats["minutes_with_"+origin]+=1
                stats["paired_official"]+=b[8]
                stats["positive_short"]+=max(b[8]-p["count"],0)
                stats["positive_excess"]+=max(p["count"]-b[8],0)
                if p["count"]!=b[8] or p["expected"]!=b[8] or any(D(v) for v in p["differences"]):
                    diffs.append(dict(end=t,tape=p["count"],check_expected=p["expected"],api=b[8],
                                      deltas=p["differences"]))
                else:
                    stats["original_batch_equal_and_fresh_count_equal"]+=1
                if parents is not None:
                    different,initial=recheck_fields(r["card"],m,revision,parents,b)
                    stats["five_against_fresh"]+=int(not different)
                    stats["initial_three_against_fresh"]+=int(initial==[])
                    stats["initial_three_unavailable"]+=int(initial is None)
                    if different or initial:
                        recheck_errors.append(dict(end=t,latest_fields=different,initial_fields=initial))
            if fact.get("count") is None:
                stats["no_initial_bar"]+=1
                continue
            if (fact["count"]>=10000)!=(b[8]>=10000):
                crossed.append([t,fact["count"],b[8]])
            stats["bar_added"]+=max(b[8]-fact["count"],0)
            stats["bar_removed"]+=max(fact["count"]-b[8],0)
            for k,j in (("count",8),("quote",7),("buy",10),("open",1),("close",4)):
                stats[k+"_changed"]+=int(D(fact[k])!=D(b[j]))
        result[m]=dict(totals=dict(stats),unresolved=unknown,discrepancies=diffs,
                       initial_vs_public_peak=crossed,public_differences=recheck_errors,
                       anchors=anchor_summary(proofs) if parents is not None else None)
    return result


def capacity(old,live,timeline):
    delta=(live["checked"]-old["checked"])/86400000
    check(5<=delta<6 and live["archive"]["state"]=="ok" and live["archive"]["cap"]==8*G,
          "unexpected growth baseline")
    day=held=0
    parts={}
    for k,cap in (("raw",8*G),("trades",4*G),("review",G-8*B),("record",None)):
        def n(x):
            return x["archive"]["bytes"] if k=="raw" else x["storage"][k]["total"]
        rate=(n(live)-n(old))/delta
        check(rate>0,"nonpositive rate")
        item=dict(bytes=n(live),daily_mib=round(rate/B,4))
        if cap:
            item.update(remaining_days=round((cap-n(live))/rate,3),
                        projected_at=int(live["checked"]+86400000*(cap-n(live))/rate))
        parts[k]=item
        day+=rate
        held+=n(live)
    raw_day=timeline["archive_day"]
    check([x[0] for x in raw_day]==list(range(7)),"archive day coverage")
    busy=max(x[2] for x in raw_day[:6])
    guard=6*G+max(0,8*G-n_raw(live))+max(0,4*G-parts["trades"]["bytes"])+264*B
    return dict(checked=live["checked"],days=delta,parts=parts,current_gib=held/G,
                review_min_free_gib=guard/G,headroom_gib=(live["free"]-guard)/G,
                root_free_gib=live["free"]/G,daily_gib=day/G,high_raw_mib=busy/B,
                days_if_high=(8*G-n_raw(live))/busy,
                single_copy_gib={str(factor):round((held+120*day*factor)*1.25/G,3) for factor in (1,1.5,2)})


def n_raw(live):
    return live["archive"]["bytes"]


def reconcile(snap,parts):
    """Independent query spans 72h even when the compressed transfer is split by day."""
    minutes=sum(p["minutes"] for p in parts)
    good=sum(p["physical"]["good"] for p in parts)
    absent=sum(p["physical"]["reasons"].get("absent",0) for p in parts)
    decisions=sum((Counter(p["decision_results"]) for p in parts),Counter())
    points=sum(p["points"] for p in parts)
    check(snap["manifest"]==RELEASE and (snap["start"],snap["stop"])==(parts[0]["start"],parts[-1]["stop"])
          and all(a["stop"]==b["start"] for a,b in zip(parts,parts[1:]))
          and minutes==(snap["stop"]-snap["start"])//M
          and snap["cards"][:2]==[sum(p["cards"] for p in parts)]*2 and
          snap["seconds"]==[minutes*60-absent,good] and snap["decisions"]==decisions and
          all(snap["ready_by_10s"][m]==points for m in MARKETS),"independent totals mismatch")


def bridge_45(minutes,checks,bars):
    """Old, already pinned 140-minute prelude plus the *overlapping* 5A subset.
    Pre-5A ledger has no original display guarantee. Never infer an on-time card."""
    blob=(ROOT/"runtime/acceptance_20261215/ledger45_03.jsonl").read_bytes()
    check(sha256(blob).hexdigest()=="399f76f75c92985c65f41a01eaac579ec7a9760e77e1cf8e3e5b885e2933f86e",
          "4.5 ledger changed")
    prior=[json.loads(line) for line in blob.splitlines()]
    span=minutes[:(PREFIX+3*DAY-BEGIN)//M]
    out={}
    for m in MARKETS:
        rows=[x for x in prior if x["market"]==m and PREFIX<=x["start"]<BEGIN]
        check([x["start"] for x in rows]==list(range(PREFIX,BEGIN,M)),"4.5 prelude coverage")
        initial=Counter()
        for i,x in enumerate(rows):
            integrity(x,rows[i-1] if i else None)
            b=bars[m][x["start"]]
            eq=all(D(x[k])==D(b[j]) for k,j in (("count",8),("qty",5),("quote",7),("buy_qty",9),("buy",10)))
            eq=eq and list(map(D,x["ohlc"]))==list(map(D,b[1:5]))
            initial.update(minutes=1,trades=x["count"],nine_equal=int(eq),
                           jump_anchor_minutes=int(x["skipped"]>0),peak=int(b[8]>=10000))
        during=Counter()
        for r in span:
            t=r["end"]
            p=(checks[t]["checks"].get(m) or {}).get("proof",{})
            n=bars[m][t-M][8]
            state=p.get("state","unavailable")
            confirmed=state in ("matched","jump_equal","different")
            during.update(minutes=1,official=n,peak=int(n>=10000))
            during[state]+=1
            if confirmed:
                during.update(checked_trades=p["count"],equal=int(n==p["expected"]==p["count"]
                              and all(not D(v) for v in p["differences"])))
        check(initial["minutes"]+during["minutes"]==4320,"4.5 minutes")
        out[m]=dict(ledger_prefix=dict(initial),five_a_later=dict(during))
    return out


def check_native(timeline,days):
    rows=timeline["bars_by_day"]
    check(timeline["start"]==BEGIN and timeline["stop"]==END and len(rows)==len(days),
          "WS span")
    for x,d in zip(rows,days,strict=True):
        check((x["start"],x["stop"],x["total"])==(d["start"],d["stop"],d["points"])
              and all(x[k]==d["points"] for k in ("spot","perp","both")) and not x["bad"],
              "WS cross-check")


def history_profile(minutes):
    count=validate_history(minutes)
    cards=[r["card"] for r in minutes if r["card"]]
    eligible={"normal","buy","sell"}
    check(all(c["threshold"] is not None for c in cards if c["result"] in eligible),
          "event without threshold")
    return dict(checked=count,with_threshold=sum(c["threshold"] is not None for c in cards),
                eligible=sum(c["result"] in eligible for c in cards),
                threshold_without_decision=sum(c["threshold"] is not None and c["result"] not in eligible
                                               for c in cards),
                warming=sum(c["result"]=="warming" for c in cards))


def service_receipt(before,after,timeline):
    check(after["start"]==END and after["stop"]>SEEN and
          after["stop"]+15000<=after["checked"] and after["stop"]%M==0,
          "postcheck window")
    same_keys=("MainPID","ExecMainStartTimestamp","NRestarts")
    same=all(before["service"][k]==after["service"][k]==timeline["service"][k] for k in same_keys)
    check(after["manifest"]==before["manifest"]==RELEASE,"release changed")
    return dict(identity_unchanged=same,release=before["release"],manifest=RELEASE,
                windows=[{k:snap[k] for k in ("start","stop","checked","service","memory_events","cpu",
                    "ntp","api","archive","free","cards","issues","seconds","ready_by_10s","decisions")}
                    for snap in (before,after)],
                timeline={k:timeline[k] for k in ("now","runs","lifecycle","last_second","tails","latest",
                    "bars_by_day","near_restart","interruptions","gap_points","holes","archive_day","service")})


def audit():
    hashes=anchors()
    for name in ("post.json","prefix45.json","live_01.json","first.json","second.json","timeline.json",
                 "parents.gz","peaks.jsonl","restart_ledger.jsonl","minute_spot_20261220.json","minute_perp_20261220.json"):
        check(name in hashes,"missing input digest")
    def read(name):
        return json.loads((DATA/name).read_bytes())
    src=[(DATA/n,hashes[n]) for n in SOURCES]
    base=(PREV/"first24.json").read_bytes()
    check(sha256(base).hexdigest()==BASE_SHA,"capacity baseline changed")
    bars=public()
    parents=extract_parents()
    parts,cards,minutes,later,points,scores=cohort.join(src,BEGIN,END,SEEN)
    checks={x["end"]:x for x in later}
    live,prefix,timeline=read("live_01.json"),read("prefix45.json"),read("timeline.json")
    check(prefix["manifest"]==RELEASE and prefix["seconds"][0]==8400 and sum(prefix["decisions"].values())==28
          and "gap" not in prefix["decisions"] and prefix["start"]==PREFIX and prefix["stop"]==BEGIN and prefix["ready_by_10s"]==dict(spot=28,perp=28),
          "pre-5A handover")
    reconcile(read("first.json"),parts[:1])
    reconcile(read("second.json"),parts[1:-1])
    reconcile(live,parts[-1:])
    def window(lo,hi):
        return quality_block(minutes,checks,points,bars,lo,hi)
    days=[window(t,min(END,t+DAY)) for t in range(BEGIN,END,DAY)]
    check_native(timeline,days)
    full=window(BEGIN,END)
    first,second=window(BEGIN,BEGIN+DAY*3),window(BEGIN+DAY*3,BEGIN+DAY*6)
    for k in ("valid","total","on_time","points"):
        check(full[k]==sum(d[k] for d in days),"daily coverage")
    lead=window(BEGIN,PREFIX+DAY*3)
    counts45=dict(valid=lead["valid"]+prefix["seconds"][1],total=lead["total"]+8400,
                  ready_ws_10s=sum(1 for d in points if BEGIN<d["end"]<=PREFIX+DAY*3)+28,
                  confirmed_5a_decisions=lead["on_time"],pre_5a_decisions=prefix["decisions"],
                  points=lead["points"]+28,markets=bridge_45(minutes,checks,bars))
    maxima=[max(range(d["start"],d["stop"],M),key=lambda t:bars["perp"][t][8]) for d in days]
    check(maxima==SAMPLE[:-1],"sample selection")
    a=sample("peaks.jsonl",SAMPLE,bars)
    b=sample("restart_ledger.jsonl",range(1797458880000,1797459360000,M),bars)
    failures=[x for x in a+b if x["mismatch"]]
    return dict(checked_at=SEEN,parts=parts,previous_45=counts45,first=first,second=second,
                monitoring=service_receipt(live,read("post.json"),timeline),
                full=full,days=days,last24=window(END-DAY,END),history=history_profile(minutes),
                checks=exchange_checks(minutes,checks,bars,parents),peaks=a,restart=b,sample_mismatches=failures,
                capacity=capacity(json.loads(base),live,timeline))


if __name__=="__main__":
    with localcontext() as ctx:
        ctx.prec=90
        print(json.dumps(audit(),indent=2,ensure_ascii=False))
