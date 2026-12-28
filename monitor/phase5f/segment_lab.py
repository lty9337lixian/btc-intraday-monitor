"""In-memory specification for a future trade archive. No IO or collector hooks.

A synthetic trade is just (id, event_ms, fixture_value). The model examines visibility,
not real exchange payloads, filesystem durability, concurrency or SQLite performance.
"""
from dataclasses import dataclass,replace
from typing import NamedTuple
from .wire import digest,encode,ensure

DAY=86400000
ROOT=digest(b"btc-trade-model/v1")


class Batch(NamedTuple):
    market:str
    received:int
    ready:int|None
    rows:tuple
    fill:bool=False


class Seal(NamedTuple):
    seq:int
    previous:str
    batches:tuple
    sha:str


class Receipt(NamedTuple):
    count:int
    tail:str


def positive(n):
    return type(n) is int and 0<n<2**63


def measure(batches):
    # Synthetic serialized payload bytes only. Not a page-count or WAL bound.
    return len(encode(batches))


def entries(seq,previous,batches):
    return Seal(seq,previous,batches,digest(encode([seq,previous,batches])))


@dataclass(frozen=True)
class Log:
    limit:int=4096
    sealed:tuple=()
    active:tuple=()
    pending:Batch|None=None

    def batches(self):
        for s in self.sealed:yield from s.batches
        yield from self.active

    def anchor(self):
        return Receipt(len(self.sealed),self.sealed[-1].sha if self.sealed else ROOT)

    def seal(self):
        ensure(self.pending is None,"unpublished batch")
        if not self.active:return self
        count,tail=self.anchor()
        return replace(self,sealed=self.sealed+(entries(count+1,tail,self.active),),active=())

    def stage(self,market,received,rows,*,fill=False):
        ensure(self.pending is None,"unpublished batch")
        ensure(positive(self.limit) and positive(received) and type(fill) is bool and
               market in ("spot","perp") and type(rows) is tuple and 0<len(rows)<=1000,"invalid batch")
        # Serial fixture. Only published batches advance time. Duplicate retries are no-ops.
        prior=list(self.batches())
        ensure(not prior or received>=prior[-1].ready,"clock regression")
        known={}
        original={}
        for b in prior:
            if b.market!=market:continue
            for r in b.rows:
                known[r[0]]=r
                if not b.fill:original[r[0]]=r
        new=[]
        last=max(original,default=0)
        time=original[last][1] if last else 0
        seen=0
        for r in rows:
            ensure(type(r) is tuple and len(r)==3 and all(positive(k) for k in r) and
                   r[0]>seen and r[1]<=received+1000,"invalid row")
            seen=r[0]
            if seen in known:
                ensure(known[seen]==r,"conflicting duplicate")
                # A repair cannot silently swallow an out-of-order live arrival.
                ensure(fill==(seen not in original),"different provenance")
                continue
            if fill:
                before=max((i for i in known if i<seen),default=None)
                after=min((i for i in known if i>seen),default=None)
                ensure(before and after and known[before][1]<=r[1]<=known[after][1],"unbounded repair")
            else:
                ensure(seen>last and r[1]>=time,"late or regressing original")
                last,time=seen,r[1]
            new.append(r)
            known[seen]=r
        if not new:return self
        batch=Batch(market,received,None,tuple(new),fill)
        # Reserve space for the longest publication time before accepting a batch.
        worst=batch._replace(ready=2**63-1)
        ensure(measure((worst,))<=self.limit,"oversize batch")
        rotate=self.active and (self.active[-1].received//DAY!=received//DAY or
                                measure(self.active+(worst,))>self.limit)
        return replace(self.seal() if rotate else self,pending=batch)

    def publish(self,ready):
        ensure(self.pending is not None and positive(ready) and ready>=self.pending.received,"invalid publication")
        return replace(self,active=self.active+(self.pending._replace(ready=ready),),pending=None)

    def view(self,market,cutoff,*,with_fills=False):
        """Knowledge by receipt/publication, before filtering any exchange-time window."""
        ensure(positive(cutoff) and market in ("spot","perp") and type(with_fills) is bool,"invalid query")
        values=sorted(r for b in self.batches() if b.market==market and b.ready<=cutoff
                      and b.received<=cutoff and (not b.fill or with_fills) for r in b.rows)
        gaps=tuple((a[0]+1,b[0]-1) for a,b in zip(values,values[1:]) if b[0]>a[0]+1)
        return tuple(values),gaps


def restore(sealed,expected,limit=4096):
    """Reconstruct sealed prefix against an independent trusted receipt. No implicit latest."""
    ensure(type(sealed) is tuple and type(expected) is Receipt and type(expected.count) is int
           and expected.count==len(sealed) and positive(limit),"receipt mismatch")
    out=Log(limit)
    for s in sealed:
        ensure(type(s) is Seal and type(s.batches) is tuple and s.batches and type(s.seq) is int
               and s==entries(len(out.sealed)+1,out.anchor().tail,s.batches),"broken chain")
        for b in s.batches:
            ensure(type(b) is Batch,"invalid envelope")
            out=out.stage(b.market,b.received,b.rows,fill=b.fill)
            ensure(out.pending and out.pending==b._replace(ready=None),"ambiguous stored duplicate")
            out=out.publish(b.ready)
        out=out.seal()
        ensure(out.sealed[-1]==s,"illegal boundary")
    ensure(out.anchor()==expected,"invalid tail")
    return out
