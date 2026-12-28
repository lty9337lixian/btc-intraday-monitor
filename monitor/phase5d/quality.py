"""Retrospective-only public evidence for BTCUSDT USD-M. No recorder, signal or DB output."""
from dataclasses import dataclass
from hashlib import sha256
import json
import re
from decimal import Decimal as D

from .candidate import require
from .incident import load,reconcile,PIN

VERSION="btc-5d5-evidence-v2"
M=60000
# Last acquisition in this sealed, retrospective sample. Never use UTC file dates as availability.
NOT_BEFORE=1798103691117
HEX=re.compile("[a-f0-9]{64}")
# Permit exact labels only for these sealed source card / reverified raw comparison pairs.
# A new episode requires a new, separately verified rule set.
EXACT={
    1797261420000:("d52abdc6f34ed6035a230b22810726445f282a706587f065abdc32f17ebfba0f",
                   "92e8f44f23f86dcc5a33e184658c4e324d11b19b0834ca96b98765f91959ac56"),
    1797287580000:("33e3b7771344b059c0df6c7cab0aa9d2081ee6c4497f8d4ff51d42d45729aa43",
                   "acdddbd04e2f4fb8201bbd8798e1fa7e045bd0aa7ae7fb92215b0e8c8499ff68"),
}


def digest(data,*,ordered=False):
    return sha256(json.dumps(data,separators=(",",":"),ensure_ascii=False,sort_keys=not ordered,
                             allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True,slots=True)
class Original:
    end:int
    visible:int
    card_sha:str
    first:str
    grade:str
    reason:str
    count:int|None
    tape_count:int|None
    skipped:int|None
    digest:str|None
    left:int|None
    right:int|None
    sources:tuple|None
    max_ready:int|None


def valid_sources(values):
    return (type(values) is list and bool(values) and all(type(s) is str for s in values)
            and values==sorted(set(values))
            and set(values)<={"ws","poll","rest_bridge","rest_partial","startup","recovery"})


def original(card):
    end,visible=card["end"],card["visible"]
    require(card["symbol"]=="BTCUSDT" and card["version"]=="btc-review-1m-v1"
            and all(type(v) is int for v in (end,visible,card["cutoff"],card["generated"]))
            and end>0 and end%M==0 and end<=card["cutoff"]<=card["generated"]<=visible,"card scope")
    body={k:v for k,v in card.items() if k not in ("sha256","visible")}
    require(digest(body,ordered=True)==card["sha256"],"changed first publication")
    market=card["markets"]["perp"]
    proof=market.get("check") or {}
    state=proof.get("state","unavailable")
    displayed=market.get("count")
    require(displayed is None or type(displayed) is int and displayed>=0,"invalid displayed count")
    if displayed is not None:
        require(market["origin"]=="binance_1m" and market["exchange_ms"]==end-1
                and all(type(market[k]) is int for k in ("received","ready"))
                and end<=market["received"]<=market["ready"]<=card["cutoff"],"bar not available")
    if proof:
        require(type(market["checked"]) is int and market["ready"]<=market["checked"]<=card["cutoff"]
                and proof["received_by"]==market["received"] and valid_sources(proof["sources"]),
                "proof not available")
        require(type(proof["expected"]) is int and proof["expected"]==displayed
                and len(proof["differences"])==5
                and D(proof["differences"][0])==proof["count"]-displayed,
                "different first count")
        require(market["reason"]==state and state==("different" if any(D(d) for d in proof["differences"])
                else "jump_equal" if proof["skipped"] else "matched")
                and market["grade"]==("verified" if state=="matched" else "aggregate"),"inconsistent first state")
        require(state in ("matched","jump_equal","different") and proof["end"]==end
                and all(type(proof[k]) is int for k in ("count","left","right","skipped","received_by","max_ready"))
                and proof["right"]-proof["left"]-1==proof["count"]+proof["skipped"]
                and proof["count"]>0 and proof["skipped"]>=0
                and end<=proof["max_ready"]<=proof["received_by"]<=card["cutoff"]
                and HEX.fullmatch(proof["digest"]),"first proof")
    elif displayed is not None:
        require(market["grade"]=="aggregate" and market["reason"] in ("pending","check_lost"),
                "invalid unverified publication")
        state=market["reason"]
    else:
        require(market["grade"]=="unknown","unknown cannot become zero")
    return Original(end,visible,card["sha256"],state,market["grade"],market["reason"],
                    displayed,proof.get("count"),proof.get("skipped"),proof.get("digest"),proof.get("left"),proof.get("right"),
                    tuple(proof["sources"]) if proof else None,proof.get("max_ready"))


@dataclass(frozen=True,slots=True)
class Assessment:
    first:Original
    audited:int
    classification:str
    digest:str
    count:int
    skipped:int
    sources:tuple
    raw_identity:str|None

    def at(self,asof):
        require(type(asof) is int and asof>=0,"invalid cutoff")
        x=self.first
        if asof<x.visible:
            return None
        result=dict(version=VERSION,market="perp",symbol="BTCUSDT",end=x.end,visible=x.visible,
                    original=dict(card=x.card_sha,state=x.first,grade=x.grade,reason=x.reason,
                                  count=x.count,tape_count=x.tape_count,skipped=x.skipped,digest=x.digest,
                                  sources=list(x.sources) if x.sources else None,max_ready=x.max_ready),retrospective=None)
        if asof>=self.audited:
            result["retrospective"]=dict(checked=self.audited,classification=self.classification,
                                         count=self.count,skipped=self.skipped,digest=self.digest,
                                         sources=list(self.sources),identity=self.raw_identity)
        return result


def assess(first,revision,day_triplet,bar,*,audited,exact=None):
    """Input contract: authenticated offline sources and already rechecked revision parent.
    A day summary can only support the aggregate category, even when no ID was skipped.
    """
    p=revision["proof"]
    require(type(audited) is int and type(revision["ready"]) is int
            and audited>=max(first.visible,revision["ready"],NOT_BEFORE) and first.end==p["end"]
            and all(type(p[k]) is int for k in ("left","right","count","skipped","end","received_by","max_ready"))
            and first.end<=p["max_ready"]<=p["received_by"]<=revision["ready"]
            and p["count"]>0 and p["skipped"]>=0 and 0<p["left"]<p["right"]
            and p["right"]-p["left"]-1==p["count"]+p["skipped"]
            and HEX.fullmatch(p["digest"]) and valid_sources(p["sources"]),"proof scope")
    if first.digest is not None:
        require(first.sources==tuple(p["sources"]) and first.max_ready==p["max_ready"],"changed block origin")
        require((first.digest,first.tape_count,first.skipped,first.left,first.right)==(p["digest"],p["count"],p["skipped"],p["left"],p["right"]),
                "first and later tapes differ")
    category="unverified"
    identity=None
    if day_triplet is not None:
        before,day,after=day_triplet
        require(all(len(r)==12 and all(type(v) is int for v in r[:4])
                    and 0<r[1]<=r[2] and 0<r[3]<=r[2]-r[1]+1 for r in day_triplet),"day shape")
        start=first.end-M
        n=after[1]-before[2]-1-day[3]
        require([before[0],day[0],after[0]]==[start-M,start,start+M]
                and all(type(bar[k]) is int for k in (0,6,8)) and type(p["expected"]) is int
                and bar[0]==start and bar[6]==first.end-1 and before[2]<day[1]<=day[2]<after[1]
                and n>=0 and (before[2],after[1],day[3],n)==(p["left"],p["right"],p["count"],p["skipped"])
                and [D(v) for v in day[3:]]==[D(bar[i]) for i in (8,7,10,5,9,1,2,3,4)]
                and p["expected"]==p["count"] and len(p["differences"])==5
                and all(D(d)==0 for d in p["differences"])
                and p["state"]==("jump_equal" if n else "matched"),"unresolved revision")
        category="aggregate_only"
    if exact is not None:
        require(category=="aggregate_only" and EXACT.get(first.end-M)==(first.card_sha,digest(exact))
                and first.digest is not None and p["sources"]==["ws"]
                and exact["original_state"]==first.first and exact["anchors"]==[p["left"],p["right"]]
                and exact["trades"]==p["count"] and exact["skipped"]==p["skipped"],"wrong identity receipt")
        category="shared_absent_ids" if p["skipped"] else "raw_match"
        identity=exact["identity_sha256"]
    return Assessment(first,audited,category,p["digest"],p["count"],p["skipped"],tuple(p["sources"]),identity)


def incident(asof,checked):
    """Separate incident. No captured original card hash, no raw daily file, no invented first proof."""
    data=load()
    require(type(asof) is int and type(checked) is int and checked>=max(data["proofs"][-1][1],NOT_BEFORE),"bad incident cutoff")
    if asof<checked:
        return None
    return dict(version=VERSION,market="perp",symbol="BTCUSDT",end=data["start"]+M,
                original=None,checked=checked,classification="confirmed_shortfall",source=PIN,
                **reconcile(data))
