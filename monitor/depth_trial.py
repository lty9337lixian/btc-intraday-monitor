"""Isolated, event-time experiment. This module has no recorder hook or HTTP client."""
from collections import deque
from dataclasses import dataclass
from copy import deepcopy
import gzip
from hashlib import sha256
from io import BytesIO
import json
import re

from .depth import Book, Gap, level, refreshed
from .feed import SYMBOL

VERSION = "btc-depth-lead-v1"
WINDOW_MS, DEADLINE_MS, INTERVAL_MS = 1000, 2000, 60000
NAME = re.compile(r"([0-9]{13})-([0-9a-f]{12})\.ndjson\.gz")
LIMIT = 64*1024**2


def validate_increment(event,generation,stamp):
    if (not isinstance(event,dict) or event.get("generation",generation)!=generation
            or event.get("symbol",SYMBOL)!=SYMBOL or type(event.get("E")) is not int
            or any(type(event.get(k)) is not int or event[k]<0 for k in ("u","U","pu"))
            or not -1000<=stamp-event["E"]<=2000):
        raise Gap("increment_identity_or_time")
    if "T" in event and (type(event["T"]) is not int or not stamp-2000<=event["T"]<=event["E"]):
        raise Gap("increment_transaction_time")
    for field in ("b","a"):
        rows=event.get(field)
        if not isinstance(rows,list) or len(rows)>20000:
            raise Gap("bad_increment")
        seen=set()
        for row in rows:
            if not isinstance(row,list) or len(row)!=2:
                raise Gap("bad_increment_level")
            p=level(row[0])
            level(row[1])
            if not p or p in seen:
                raise Gap("duplicate_increment_price")
            seen.add(p)


def check_touch(snapshot,events,generation):
    """An exact-id snapshot must already reflect an update ending at that id."""
    match=next((e for _,e in reversed(events) if e["u"]==snapshot["lastUpdateId"]),None)
    if match is None:
        return
    checkpoint=Book(snapshot,generation)
    for side,key in ((checkpoint.bids,"b"),(checkpoint.asks,"a")):
        for p,q in match[key]:
            price=level(p)
            if checkpoint.bottom<=price<=checkpoint.top and side.get(price,0)!=level(q):
                raise Gap("checkpoint_contradicts_exact_update")


@dataclass(frozen=True)
class Request:
    generation: str
    update: int
    received: int
    issued: int


class Allowance:
    """Share this across all generations and reconnects in a single experiment."""
    def __init__(self):
        self.after = 0

    def take(self, mono):
        if mono < self.after:
            return False
        self.after = mono+INTERVAL_MS
        return True


class Preview:
    """One sequential socket. The caller owns its book and starts a new preview on reset."""
    def __init__(self, book, allowance, *, adaptive=True):
        self.book = book
        self.allowance = allowance
        self.adaptive = adaptive
        self.samples = deque(maxlen=64)
        self.events = deque(maxlen=64)
        self.pending = None
        self.prev = None
        self.response = None
        self.invalid = False

    def invalidate(self):
        self.pending = None
        self.samples.clear()
        self.events.clear()
        self.invalid = True

    def push(self, stamp, event, mono, *, busy=False, trusted=True):
        if self.invalid or type(stamp) is not int or type(mono) is not int or min(stamp,mono)<0:
            self.invalidate()
            raise Gap("unusable_epoch")
        if self.prev is not None and (stamp<self.prev[0] or mono<self.prev[1]
                or mono-self.prev[1]>2000 or abs((stamp-self.prev[0])-(mono-self.prev[1]))>400):
            self.invalidate()
            raise Gap("time_discontinuity")
        self.prev = stamp,mono
        try:
            if trusted is not True:
                raise Gap("stale_or_clock")
            validate_increment(event,self.book.generation,stamp)
            if busy is not False:
                self.pending=None
                self.samples.clear()
            if not self.book.apply(event,stamp):
                return None
        except (TypeError,ValueError,KeyError,AttributeError,ArithmeticError):
            self.invalidate()
            raise
        self.events.append((stamp,deepcopy(event)))
        margin=self.book.margin_bp()
        if self.pending and (mono-self.pending.issued>=DEADLINE_MS or margin<10 or busy is not False):
            self.pending=None
        if margin<10 or busy is not False:
            self.samples.clear()
            return None
        while self.samples and mono-self.samples[0][0]>WINDOW_MS:
            self.samples.popleft()
        peak=max((m for _,m in self.samples),default=margin)
        self.samples.append((mono,margin))
        critical=margin<12
        rapid=self.adaptive and margin<18 and peak-margin>=4
        if not self.pending and (critical or rapid) and self.allowance.take(mono):
            self.response=None
            self.pending=Request(self.book.generation,self.book.last,stamp,mono)
            return self.pending
        return None

    def finish(self, ticket, snapshot, now, mono, *, busy=False, trusted=True):
        """Only an unbroken, equivalent, strictly wider checkpoint may replace the book."""
        if self.invalid or ticket is None or ticket is not self.pending:
            return "discarded"
        b=self.book
        if (busy is not False or trusted is not True or b.generation!=ticket.generation
                or type(now) is not int or type(mono) is not int
                or now<self.prev[0]
                or not self.prev[1]<=mono<ticket.issued+DEADLINE_MS
                or abs((now-ticket.received)-(mono-ticket.issued))>400
                or not 0<=now-b.received<=2000 or not -1000<=now-b.exchange<=2000
                or not b.synced or b.margin_bp()<10):
            self.pending=None
            return "discarded"
        try:
            self.prev=now,mono
            if self.response is not None and snapshot!=self.response:
                raise Gap("changed_response")
            if (not isinstance(snapshot,dict)
                    or snapshot.get("generation",b.generation)!=b.generation
                    or any(snapshot.get(k,SYMBOL)!=SYMBOL for k in ("s","symbol"))):
                raise Gap("response_identity")
            for name in ("E","T"):
                if name in snapshot and (type(snapshot[name]) is not int
                        or not -1000<=now-snapshot[name]<=2000):
                    raise Gap("response_time")
            if "E" in snapshot and "T" in snapshot and snapshot["T"]>snapshot["E"]:
                raise Gap("response_sequence")
            key=snapshot["lastUpdateId"]
            if type(key) is not int or key<ticket.update:
                raise Gap("old_checkpoint")
            for name in ("bids","asks"):
                side=snapshot[name]
                if not isinstance(side,list) or not 0<len(side)<=1000:
                    raise Gap("bad_snapshot")
                if any(not isinstance(x,list) or len(x)!=2 or not level(x[1]) for x in side):
                    raise Gap("bad_level")
                prices=[level(p) for p,_ in side]
                if (not min(prices) or prices!=sorted(set(prices),reverse=name=="bids")):
                    raise Gap("duplicate_level")
            if level(snapshot["bids"][0][0])>=level(snapshot["asks"][0][0]):
                raise Gap("crossed_snapshot")
            check_touch(snapshot,self.events,b.generation)
            candidate=refreshed(b,snapshot,self.events)
        except (ValueError,TypeError,KeyError,IndexError,ArithmeticError):
            self.pending=None
            return "discarded"
        if candidate is None:
            self.response=deepcopy(snapshot)
            return "waiting"
        self.pending=None
        if candidate is b:
            return "unchanged"
        self.book=candidate
        self.samples.clear()
        return "wider"


def decode_segment(info, raw):
    name,length,digest=info
    match=NAME.fullmatch(name)
    if not match or not 0<len(raw)==length<=LIMIT or sha256(raw).hexdigest()!=digest:
        raise ValueError("segment identity")
    with gzip.GzipFile(fileobj=BytesIO(raw)) as src:
        def read():
            line=src.readline(1024**2+1)
            if len(line)>1024**2 or (line and not line.endswith(b"\n")):
                raise Gap("invalid_line")
            return line
        header=json.loads(read())
        if header["schema"]!=1 or header["checkpoint"]["generation"]!=match[2]:
            raise Gap("wrong_segment")
        yield header["checkpoint"]
        n=0
        while line:=read():
            seq,stamp,event=json.loads(line)
            n+=1
            if (n>60000 or type(seq) is not int or type(stamp) is not int or seq!=n
                    or n==1 and stamp!=int(match[1])):
                raise Gap("sequence_or_timestamp")
            yield stamp,event
        if not n:
            raise Gap("empty_segment")


def scan(info, raw, allowances, *, adaptive=True):
    """Replay original events. Request times are opportunities, not reconstructed fills."""
    stream=decode_segment(info,raw)
    book=Book.restore(next(stream))
    probe=Preview(book,allowances,adaptive=adaptive)
    first=last=None
    signals=[]
    drops=[]
    previous=None
    count=0
    for stamp,event in stream:
        if first is None:
            first=stamp
        before=book.last
        synced=book.synced
        ticket=probe.push(stamp,event,stamp)
        if not book.synced or synced and book.last<=before:
            raise Gap("unapplied_event")
        if ticket:
            signals.append((count,stamp))
        level=book.margin_bp()
        if level<10 and (previous is None or previous>=10):
            drops.append((count,stamp))
        previous=level
        count+=1
        last=stamp
    result=[]
    for seq,t in signals:
        first_loss=next((k for j,k in drops if j>seq),None)
        lead=first_loss-t if first_loss is not None else None
        state="within_2s" if lead is not None and lead<=DEADLINE_MS else (
            "censored" if last<t+DEADLINE_MS else "no_loss_in_2s")
        result.append(dict(at=t,next_observed_loss_ms=lead,state=state))
    return dict(name=info[0],first=first,last=last,events=count,starts_below=bool(drops and drops[0][0]==0),
                loss_onsets=[stamp for _,stamp in drops],signals=result)
