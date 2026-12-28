"""Reject inconsistent offline supply evidence before any field can enter the exported layers."""
from decimal import Decimal, localcontext
from hashlib import sha256
from math import isclose, isfinite
import re

from .minute_review import MIN_HISTORY, WINDOW, sign
from .rules import EVENTS
from .storage import encode, observed_number
from .supply_source import MARKETS, MINUTE_VERSION

CARD = set("version symbol end cutoff markets compare result history required threshold generated run visible sha256".split())
BASE = set("grade reason side origin received ready exchange_ms batch".split())
FACT = BASE | set("count open close quote buy sell net share bps response check checked".split())
PROOF = set("end state count expected skipped received_by differences left right digest sources max_ready".split())
POINT = set("result written cutoff reason market stratum book input_hash sha256".split())
FIELDS = set("q buy delta ratio price change".split())
UNCONFIRMED = {"pending","boundary","invalid","no_tape","unavailable","invalid_bar",
               "missing_parent","invalid_evidence","awaiting_check"}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def whole(x):
    return type(x) is int and 0<=x<2**63


def number(x):
    check(isinstance(x,str) and (v:=observed_number(x)) is not None,"invalid decimal")
    return v


def finite(x):
    return type(x) in (int,float) and isfinite(x)


def checksum(x):
    return isinstance(x,str) and re.fullmatch("[0-9a-f]{64}",x)


def proof(x,t,checked):
    check(isinstance(x,dict) and x.get("end")==t and whole(checked),"wrong proof minute")
    if x.get("state") in UNCONFIRMED:
        check(set(x)<={"state","end","received_by"} and
              ("received_by" not in x or t<=x["received_by"]<=checked),"bad unavailable proof")
        return
    check(PROOF<=set(x)<=PROOF|{"tape_v1","exclusions_v1"} and checksum(x["digest"])
          and isinstance(x["sources"],list) and len(x["sources"])>0
          and all(v in ("startup","poll","recovery","spot_history","ws","rest_bridge","rest_partial")
                  for v in x["sources"]),"unrecognized proof")
    check(all(whole(x[k]) for k in ("count","expected","skipped","left","right","received_by","max_ready"))
          and 0<x["left"]<x["right"] and x["right"]-x["left"]-1==x["count"]+x["skipped"]
          and t<=x["received_by"]<=checked and 0<x["max_ready"]<=x["received_by"],"bad proof bounds")
    diffs=[number(v) for v in x["differences"]]
    check(len(diffs)==5 and diffs[0]==x["count"]-x["expected"],"bad proof delta")
    expected="different" if any(diffs) else "jump_equal" if x["skipped"] else "matched"
    check(x["state"]==expected or x["state"]=="excluded" and "exclusions_v1" in x,"false proof")
    if "tape_v1" in x:
        p=x["tape_v1"]
        check(isinstance(p,list) and len(p)==2 and all(whole(k) for k in p)
              and p[0]>0 and x["max_ready"]<=p[1]<=x["received_by"],"invalid commit witness")
    if "exclusions_v1" in x:
        check("tape_v1" in x and whole(x["exclusions_v1"]),"invalid exclusion witness")


def original_price(fact,t):
    if fact.get("grade") not in ("aggregate","verified"):
        return None
    v=observed_number(fact.get("open"))
    if (v is None or v<=0 or fact.get("origin")!="binance_1m" or fact.get("exchange_ms")!=t-1
            or not whole(fact.get("received")) or not whole(fact.get("ready"))
            or not t<=fact["received"]<=fact["ready"]<=t+15000):
        return None
    return v


def validate_fact(f,t):
    check(isinstance(f.get("reason"),str) and f.get("side") in (None,-1,0,1),"missing fact")
    if f["grade"]=="unknown":
        check(set(f)<=BASE and f["side"] is None,"unknown bar carries values")
        if "origin" in f:
            check(f["origin"]=="binance_1m" and t<=f["received"]<=f["ready"]<=t+15000,
                  "invalid unavailable bar")
        else:
            check(set(f)=={"grade","reason","side"},"unknown source")
        return
    check(FACT-{"checked","check"}<=set(f)<=FACT and whole(f["count"]) and whole(f["batch"])
          and original_price(f,t) is not None,"wrong price or publication time")
    with localcontext() as ctx:
        ctx.prec=80
        q,b,s,net,o,c=(number(f[k]) for k in ("quote","buy","sell","net","open","close"))
        check(0<=b<=q and q-b==s and net==2*b-q and o>0 and c>0 and bool(q)==bool(f["count"])
              and f["side"]==(sign(net) if q else None),"inconsistent minute turnover")
        change=(c/o-1)*10000
        check(((not q and o==c and f["bps"] is None)
               or q and finite(f["bps"]) and isclose(f["bps"],float(change),abs_tol=1e-12))
              and f["response"]==(sign(change)*sign(net) if q else None)
              and ((not q and f["share"] is None) or
                   (q and finite(f["share"]) and isclose(f["share"],float(net/q),abs_tol=1e-12))),
              "inconsistent minute direction")
    if "check" not in f:
        check(f["grade"]=="aggregate" and "checked" not in f and f["reason"] in ("pending","check_lost"),
              "missing proof")
        return
    x=f["check"]
    check(t<=f["checked"]<=t+15000 and x["state"]==f["reason"],"late or inconsistent check")
    proof(x,t,f["checked"])
    check(x.get("received_by",f["received"])==f["received"]
          and x.get("expected",f["count"])==f["count"]
          and (f["grade"]=="verified")== (x["state"]=="matched"),"mismatched bar and check")


def validate_card(c,t,at):
    if c is None:
        return
    check(set(c)==CARD and c["end"]==t and c["symbol"]=="BTCUSDT" and c["version"]==MINUTE_VERSION
          and c["cutoff"]==t+15000 and whole(c["generated"]) and whole(c["visible"])
          and t+15000<=c["generated"]<=c["visible"]<=at and set(c["markets"])==set(MARKETS),
          "invalid or future card")
    body={k:x for k,x in c.items() if k not in ("visible","sha256")}
    check(sha256(encode(body).encode()).hexdigest()==c["sha256"],"changed first card")
    for f in c["markets"].values():
        validate_fact(f,t)
    n=c["history"]
    check(whole(n) and n<=WINDOW and c["required"]==MIN_HISTORY and
          (c["threshold"] is None)==(n<MIN_HISTORY),"inconsistent history")
    gate=None if c["threshold"] is None else number(c["threshold"])
    check(gate is None or gate>=0,"negative threshold")
    p,s=c["markets"]["perp"],c["markets"]["spot"]
    side=p["side"]
    compare=None if side is None or s["side"] is None else side*s["side"]
    if side is None:
        tag="empty" if p.get("count")==0 else "unknown"
    elif gate is None:
        tag="warming"
    elif number(p["net"]).copy_abs()>gate:
        tag="buy" if side>0 else "sell"
    else:
        tag="normal"
    check(tag==c["result"] and compare==c["compare"],"contradictory event")


def validate_decision(d,t,at):
    if d is None:
        return
    validate_decision_fields(d,t,at)
    check(d["written"]>=t+10000 and (d["result"]=="gap" or d["written"]<=t+12000),
          "invalid decision record")


def validate_decision_fields(d,t,at):
    """All structural and economic checks, including for isolated old clock errors."""
    check(set(d)==POINT and checksum(d["sha256"]) and d["cutoff"]==t+10000
          and whole(d["written"]) and t<=d["written"]<=at
          and d["result"] in EVENTS|{"gap","quiet","cooldown"}
          and (d["book"] is None or finite(d["book"]) and abs(d["book"])<=1)
          and (d["reason"] is None or isinstance(d["reason"],str))
          and (d["input_hash"] is None or checksum(d["input_hash"]))
          and set(d["market"])<=set(MARKETS),"invalid decision record")
    cls=d["stratum"]
    check(cls is None or isinstance(cls,list) and len(cls)==4 and isinstance(cls[0],str)
          and re.fullmatch(r"[0-9]{4}-[0-9]{2}",cls[0]) and cls[1] in (-1,1)
          and all(whole(v) and v<=1 for v in cls[2:]),"invalid stratum")
    for item in d["market"].values():
        if item=={}:
            continue
        check(set(item)==FIELDS and finite(item["ratio"]) and finite(item["change"]),"invalid market fields")
        q,b,net,price=(number(item[k]) for k in ("q","buy","delta","price"))
        check(q>0 and 0<=b<=q and price>0 and net==2*b-q and abs(item["ratio"])<=1
              and isclose(item["ratio"],float(net/q),abs_tol=1e-12),"invalid five-minute turnover")
    if d["result"]!="gap":
        check(d["market"].get("perp"),"missing perpetual")
    if d["result"] in EVENTS:
        f=d["market"]["perp"]["ratio"]
        s=d["market"].get("spot",{}).get("ratio")
        check(f and d["result"]==("unknown" if s is None else "zero" if not s else
                                   "opp" if f*s<0 else "same"),"wrong event group")
