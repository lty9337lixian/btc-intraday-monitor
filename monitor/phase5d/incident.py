"""Read-only gap investigation. An aggregate is never converted into individual trades."""
from decimal import Decimal as D
from hashlib import sha256
import json
from .candidate import BASE, require

PATH=BASE/"runtime/phase5d_20261224/incident.json"
PIN="59b836b29f873a54aaa1d372310139c869ef6ab2157c52363fc9cbe7a6bd2a9a"


def load():
    blob=PATH.read_bytes()
    require(sha256(blob).hexdigest()==PIN,"unexpected incident")
    return json.loads(blob)


def reconcile(x):
    require(x["symbol"]=="BTCUSDT" and x["market"]=="perp" and x["start"]==1798038000000,
            "incident scope")
    m,lo,hi,prev,nxt,noticed=x["gap"]
    require(m=="perp" and lo==8574732324 and hi==8574734470 and
            x["start"]<=prev<=nxt<=noticed<x["start"]+60000,"bad boundary")
    tape=x["recorded"]
    bar=x["official"]
    n=hi-lo+1
    require(tape[:2]==[m,x["start"]] and bar[0]==x["start"] and bar[6]==bar[0]+59999 and
            tape[7]==n==bar[8]-tape[2] and list(map(D,tape[8]))==list(map(D,bar[1:5])),
            "minute mismatch")
    require(len(x["proofs"])==4 and all(r[0]==bar[0]+(i+1)*60000 and
            r[1]>=r[0] and r[2:]==["different",tape[2],bar[8],n,str(-n)]
            for i,r in enumerate(x["proofs"])),"missing independent revisions")
    aggs=x["aggregates"]
    require(aggs and all(type(r["m"]) is bool and 0<r["f"]<=r["l"] and prev<=r["T"]<=nxt
                        and D(r["p"])>0 and D(r["q"])>0 for r in aggs)
            and all(a["l"]+1==b["f"] and a["a"]+1==b["a"] and a["T"]<=b["T"]
                    for a,b in zip(aggs,aggs[1:])),"discontinuous aggregate series")
    left,amount=x["aggregate_left"]
    require(aggs[0]["f"]+left==lo and aggs[0]["l"]==lo and aggs[0]["T"]==prev and
            D(aggs[0]["q"])>D(amount)>0 and any(a["l"]==hi for a in aggs)
            and any(a["f"]==hi+1 and a["T"]==nxt for a in aggs),"partial aggregate boundary")
    totals=[D(0)]*4
    for j,r in enumerate(aggs):
        if r["f"]>hi:
            break
        qty=D(r["q"])-(D(amount) if j==0 else 0)
        q=qty*D(r["p"])
        totals[0]+=q
        totals[2]+=qty
        if not r["m"]:
            totals[1]+=q
            totals[3]+=qty
    require(totals==[D(bar[b])-D(tape[i]) for i,b in enumerate((7,10,5,9),3)],
            "aggregate volumes contradict bar")
    return dict(verified_by="public_kline_and_aggregate_ranges",first=lo,last=hi,
                missing=n,from_ms=prev,to_ms=nxt,span_ms=nxt-prev,intervals=j,
                quote=str(totals[0]),buy_quote=str(totals[1]),qty=str(totals[2]),buy_qty=str(totals[3]),
                summaries=len(x["proofs"]),recovered_individuals=0,original_changed=False)
