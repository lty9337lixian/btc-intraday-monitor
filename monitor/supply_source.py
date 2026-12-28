"""Bounded read-only source for offline coverage reports. Only standard-library imports.

Use time-stamped copies where possible. Output is a gzip JSON-lines stream for
monitor.supply, never a new signal source. Window convention is (start, stop] for
close times, i.e. [start, stop) for the underlying minute and second slots.
"""
from collections import Counter
from contextlib import closing
import gzip
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import sys
import time

M = 60_000
S = 5*M
MINUTE_VERSION = "btc-review-1m-v1"
DECISION_VERSION = "btc-5m-v1"
FORMAT = "btc-supply-source-v1"
MARKETS = ("spot", "perp")


def connect(path):
    db = sqlite3.connect(path.resolve(strict=True).as_uri()+"?mode=ro", uri=True, timeout=.25)
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA trusted_schema=OFF")
    return db


def window(start, stop, at):
    if (any(type(x) is not int for x in (start,stop,at))
            or not 0 < start < stop <= at-15000 or start % M or stop % M
            or stop-start > 3*1440*M):
        raise ValueError("expected one minute to three days of closed slots")


def recorded(t, x):
    """Physical evidence. This check alone never qualifies a second for a frozen card."""
    try:
        b, a, i = x["bid10"], x["ask10"], x["i10"]
        span = x["coverage"]
        return (type(x["sampled"]) is type(x["received"]) is type(x["exchange"]) is int
                and type(x["u"]) is int and x["u"]>0
                and isinstance(x["generation"],str) and bool(x["generation"])
                and isinstance(span,list) and len(span)==2
                and all(type(z) in (int,float) and math.isfinite(z) for z in (b,a,i,*span))
                and min(span)>=10 and min(a,b)>=0 and 0 < a+b < math.inf
                and abs(i)<=1 and math.isclose(i,(b-a)/(b+a),abs_tol=1e-12)
                and t<=x["sampled"]<t+1000 and 0<=x["sampled"]-x["received"]<=2000
                and -1000<=x["sampled"]-x["exchange"]<=2000)
    except (TypeError, KeyError, ArithmeticError):
        return False


def published(x, mark, cutoff):
    return (isinstance(mark,list) and len(mark)==4
            and type(mark[0]) is type(mark[1]) is type(mark[3]) is int
            and (x["sampled"],x["generation"],x["u"])==(mark[0],mark[2],mark[3])
            and mark[0]<=mark[1]<=cutoff)


def continuous(group):
    return (all(group) and len({x["generation"] for x in group})==1
            and all(a["u"]<=b["u"] for a,b in zip(group,group[1:])))


def depth(db, end, marks):
    rows = db.execute("SELECT t,ok,body FROM seconds WHERE t>=? AND t<? ORDER BY t",
                      (end-M,end)).fetchall()
    slots={}
    for t,ok,raw in rows:
        if t%1000:
            continue
        try:
            x=json.loads(raw)
            if not isinstance(x,dict) or not isinstance(x.get("reason",""),str):
                raise ValueError("invalid second")
            slots[t]=(ok,x)
        except (ValueError,TypeError):
            slots[t]=(0,{"reason":"invalid_json"})
    valid, physical, missed = [], 0, Counter()
    bad_seconds = []
    for j,t in enumerate(range(end-M,end,1000)):
        ok,x = slots.get(t,(None,{}))
        if ok != 1 or not recorded(t,x):
            cause = "absent" if ok is None else x.get("reason","invalid") if isinstance(x,dict) else "invalid"
            missed[cause]+=1
            bad_seconds.append(j)
            valid.append(None)
            continue
        physical+=1
        valid.append(x if published(x,marks.get(str(t)),end+15000) else None)
    good = sum(x is not None for x in valid)
    return (dict(seconds=good, full=continuous(valid),
                 bins=sum(continuous(valid[i:i+5]) for i in range(0,60,5))),
            dict(seconds=physical,missed=missed,invalid_slots=bad_seconds))


def card_row(v, end, at):
    row = v.execute("SELECT run,generated,visible,result,body,fence FROM cards "
                    "WHERE version=? AND end=? AND visible<=?",(MINUTE_VERSION,end,at)).fetchone()
    if not row:
        return None, {}
    run, made, visible, result, body, fence = row
    card = json.loads(body)
    if (card["end"]!=end or card["version"]!=MINUTE_VERSION or card["symbol"]!="BTCUSDT"
            or card["cutoff"]!=end+15000 or card["generated"]!=made or card["result"]!=result
            or not end+15000<=made<=visible<=at or card["run"]!=run):
        raise ValueError("inconsistent card identity or time")
    return dict(card, visible=visible, sha256=hashlib.sha256(body.encode()).hexdigest()), json.loads(fence)


def revision(v, market, run, end, at):
    """An unverified newer page invalidates any older check as the latest observation."""
    rows = v.execute("SELECT channel,seq,end,received,ready,parent,payload FROM evidence "
                     "WHERE run=? AND end BETWEEN ? AND ? AND channel IN (?,?) "
                     "AND ready<=? AND received<=? ORDER BY end DESC,seq DESC",
                     (run,end,end+3*M,market+"_bar",market+"_check",at,at)).fetchall()
    if not rows:
        return None
    bar=next((r for r in rows if r[0].endswith("_bar")),None)
    check=next((r for r in rows if r[0].endswith("_check")),None)
    def unavailable(row,state):
        return dict(seq=row[1],parent=row[5],ready=row[4],batch_end=row[2],
                    proof=dict(end=end,state=state))
    if not bar or check and (check[2],check[5])>(bar[2],bar[1]):
        return unavailable(check,"missing_parent")
    if not check or (check[2],check[5])!=(bar[2],bar[1]):
        return unavailable(bar,"awaiting_check")
    _,seq,last,received,ready,parent,payload=check
    try:
        if not last<=received<=ready or not last<=bar[3]<=bar[4]<=ready or (last-end)%M:
            return unavailable(check,"invalid_evidence")
        checks=[x for x in json.loads(payload)["rows"] if x.get("end")==end]
        if len(checks)!=1:
            return unavailable(check,"invalid_evidence")
        x=checks[0]
        if x.get("expected") is not None:
            raw=json.loads(bar[6])["rows"][3-(last-end)//M]
            if (raw[0]!=end-M or raw[6]!=end-1 or raw[8]!=x["expected"]
                    or x["received_by"]!=bar[3]):
                return unavailable(check,"invalid_evidence")
    except (ValueError, KeyError, TypeError, AttributeError, IndexError):
        return unavailable(check,"invalid_evidence")
    return dict(seq=seq,parent=parent,ready=ready,batch_end=last,proof=x)


def revisions(v,card,at):
    return {m:x for m in MARKETS if
            (x:=revision(v,m,card["run"],card["end"],at)) is not None}


def decision(db,t,at):
    row=db.execute("SELECT result,body FROM decisions WHERE version=? AND t=?",
                   (DECISION_VERSION,t)).fetchone()
    if not row:
        return None
    result,raw=row
    x=json.loads(raw)
    return decision_value(result,raw,x,t,at)


def decision_value(result,raw,x,t,at,*,isolate_early=False):
    # Restart-generated gaps lack a publication timestamp. Never infer historical visibility.
    if type(x.get("written")) is not int or x["written"]>at:
        return None
    if x["cutoff"]!=t+10000 or (not isolate_early and x["written"]<x["cutoff"]):
        raise ValueError("invalid decision clock")
    return dict(result=result,written=x["written"],cutoff=x["cutoff"],reason=x.get("reason"),
                market=x.get("market",{}), stratum=x.get("stratum"), book=x.get("book_60s"),
                input_hash=x.get("input_hash"), sha256=hashlib.sha256(raw.encode()).hexdigest())


def followup(db,t,at):
    due=t+14*S
    if at<due:
        return {}
    label=db.execute("SELECT observed,body FROM labels WHERE version=? AND t=? AND observed<=?",
                     (DECISION_VERSION,t,at)).fetchone()
    seen=at if not label else label[0]
    prices=[]
    for close in (t+2*S,due):
        # Compare the exact revision chosen by the original label writer at observation.
        bar=db.execute("SELECT id,t,o,c,volume,quote,buy,received,ready FROM bars WHERE "
                       "market='perp' AND t=? AND received<=? AND ready<=? ORDER BY id DESC LIMIT 1",
                       (close,seen,seen)).fetchone()
        prices.append(bar)
    return dict(observed=label[0] if label else None,label=json.loads(label[1]) if label else None,
                prices=prices)


def rows(root,start,stop,at):
    window(start,stop,at)
    if at>time.time_ns()//1000000:
        raise ValueError("future observation")
    with closing(connect(root/"record.sqlite")) as db, closing(connect(root/"review.sqlite")) as v:
        yield dict(kind="meta",version=FORMAT,start=start,stop=stop,asof=at)
        for end in range(start+M,stop+M,M):
            card, fence = card_row(v,end,at)
            proven = (card and not fence.get("reason") and
                      end+15000<=fence.get("at",0)<=card["generated"]<=end+17000)
            marks=fence.get("depth") if proven else None
            frozen, physical = depth(db,end,marks if isinstance(marks,dict) else {})
            yield dict(kind="minute",end=end,card=card,book=frozen,physical=physical,
                       revision=revisions(v,card,at) if card else {})
            if end%S==0:
                d=decision(db,end,at)
                later=followup(db,end,at) if d and d["result"] in ("opp","same","zero","unknown") else {}
                yield dict(kind="decision",end=end,decision=d,followup=later)
        # Future endpoint cards stay in an isolated layer and never create additional events.
        for end in range(stop+M,min(stop+62*M,at-15000)+1,M):
            extra,_=card_row(v,end,at)
            yield dict(kind="endpoint",end=end,card=extra)
        yield dict(kind="end",minutes=(stop-start)//M,decisions=stop//S-start//S)


def write(rows, dest):
    with gzip.GzipFile(fileobj=dest,mode="wb",filename="",mtime=0,compresslevel=3) as stream:
        for item in rows:
            stream.write((json.dumps(item,separators=(",",":"),allow_nan=False)+"\n").encode())


if __name__=="__main__":
    write(rows(Path(sys.argv[1]),*map(int,sys.argv[2:])),sys.stdout.buffer)
