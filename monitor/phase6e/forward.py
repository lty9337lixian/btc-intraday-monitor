"""One decision at a time. No access to a future tape, no E1/E2 signals."""
from bisect import bisect_left, insort
from collections import Counter, deque
from decimal import Decimal
from hashlib import sha256
from math import log, sqrt, fsum
from ..phase6d.input import integer, validate_market
from .base import DAY6,M,encoded,ensure,date6

PIN = "f6539a377de13e8fa98b0bfabc2c96b44e45bf63faeecdd11629e24e2a304d02"
VERSION = "btc-research-calendar-e3-v1"
RV = 55.96819814566877
RULES = ("flow","price")
HORIZONS = (5,15,30,60)
SHIFT = 8*60*M


def digest(obj):
    return sha256(encoded(obj)).hexdigest()


def plan_window(created):
    # Start with the next whole minute. Midnight is Beijing midnight, not UTC.
    ensure(integer(created),"bad initial time")
    first = (created//M+2)*M
    start = ((first-M+DAY6+SHIFT+DAY6-1)//DAY6)*DAY6-SHIFT
    return first, start, start+28*DAY6


def public(row):
    return dict(symbol="BTCUSDT",version="btc-review-1m-v1",end=row[0],visible=row[1],
                source="first",perp=row[5],spot=row[6])


def validate(card,t,seen):
    ensure(integer(seen) and seen >= t+15000, "too early")
    if card is None:
        ensure(seen >= t+M, "cannot predeclare a gap")
        return "gap"
    ensure(type(card) is dict and set(card)=={"end","visible","symbol","version","source","perp","spot"}
           and card["symbol"]=="BTCUSDT" and card["version"]=="btc-review-1m-v1"
           and card["source"]=="first" and integer(card["end"]) and card["end"]==t
           and integer(card["visible"]) and t+15000<=card["visible"]<=seen, "unusable first card")
    validate_market(card["spot"])
    validate_market(card["perp"])
    if seen >= t+M:
        return "late"
    n = card["perp"][0]
    return "unknown" if n is None else "empty" if n==0 else "valid"


class Window:
    def __init__(self):
        self.queue = deque()
        self.active = []

    def threshold(self):
        n = len(self.active)
        return None if n<1426 else self.active[(99*n+99)//100-1]

    def advance(self,x):
        if len(self.queue)==1440:
            old = self.queue.popleft()
            if old is not None:
                i = bisect_left(self.active,old)
                ensure(i<len(self.active) and self.active[i]==old,"incorrect rolling removal")
                self.active.pop(i)
        self.queue.append(x)
        if x is not None:
            insort(self.active,x)


def values(card):
    p = card["perp"]
    return {"flow":Decimal(p[5]),"price":log(float(Decimal(p[2])/Decimal(p[1])))}


def future(path,side,h):
    ensure(h in HORIZONS and len(path)==h+1 and side in (-1,1),"bad horizon")
    if None in path:
        return dict(status="missing")
    rv = sqrt(fsum(log(b/a)**2 for a,b in zip(path,path[1:])))*10000
    return dict(status="scored",signed=side*(path[-1]/path[0]-1)*10000,
                rv=rv,high=rv>RV if h==60 else None)


class Stream:
    """plan() is pure. Commit a canonical copy before calling accept()."""
    def __init__(self,first,start,stop,source,genesis):
        ensure(all(integer(v) and v%M==0 for v in (first,start,stop))
               and first<=start<stop and (start+SHIFT)%DAY6==0 and (stop-start)%DAY6==0
               and source in ("replay","observed"),"study calendar")
        self.t, self.start, self.stop = first,start,stop
        self.source, self.head = source,genesis
        self.last = 0
        self.windows = {k:Window() for k in RULES}
        self.next_allowed = dict.fromkeys(RULES,0)
        self.count = dict.fromkeys(RULES,0)
        self.day = ""
        self.events = []
        self.pending = {}
        self.path = deque(maxlen=61)
        self.days = {}
        self.quality = Counter()

    def plan(self,card,seen):
        t = self.t
        ensure(t<=self.stop+62*M and integer(seen) and seen>=self.last,"clock or study boundary")
        status = validate(card,t,seen)
        v = values(card) if status=="valid" else None
        day = date6(t-M)
        phase = "warm" if t<=self.start else "tail" if t>self.stop else "study"
        n = len(self.windows["flow"].active)
        by = {}
        for k in RULES:
            cut = self.windows[k].threshold()
            count = self.count[k] if self.day==day else 0
            label = phase
            side = None
            if phase=="study":
                if v is None:
                    label = status
                elif cut is None:
                    label = "insufficient"
                elif abs(v[k])<=cut:
                    label = "ordinary"
                else:
                    side = 1 if v[k]>0 else -1
                    label = ("budget" if count>=3 else "cooling" if t<self.next_allowed[k] else "sent")
            by[k] = dict(limit=str(cut) if cut is not None else None, status=label,
                         side=side,prior_count=count,release=self.next_allowed[k])
        return dict(version=VERSION,protocol=PIN,source=self.source,previous=self.head,
                    t=t,seen=seen,day=day,phase=phase,status=status,history=n,card=card,rules=by)

    def accept(self,frame,proof):
        t = self.t
        checked = self.plan(frame["card"],frame["seen"])
        ensure(encoded(checked)==encoded(frame),"decision mismatch")
        stamp = proof["at"]
        ensure(integer(stamp) and stamp>=frame["seen"] and
               encoded(proof)==encoded(dict(source=self.source,t=t,at=stamp,decision=digest(frame))),
               "receipt mismatch")
        self.head = digest(proof)
        self.last = stamp
        status = frame["status"]
        if status=="valid" and stamp>=t+M:
            status = "unconfirmed"
        ok = status=="valid"
        v = values(frame["card"]) if ok else None
        self.path.append(float(frame["card"]["perp"][1]) if ok else None)
        if self.day!=frame["day"]:
            self.day = frame["day"]
            self.count = dict.fromkeys(RULES,0)
        for k,decision in frame["rules"].items():
            self.windows[k].advance(abs(v[k]) if ok else None)
            if decision["status"]=="sent":
                self.count[k] += 1
                self.next_allowed[k] = t+60*M
            if decision["side"] is not None:
                event = dict(t=t,day=self.day,source=self.source,rule=k,side=decision["side"],
                             action=decision["status"],confirmed=ok,proof=self.head,
                             outcomes={str(h):dict(status="pending" if ok else "unconfirmed")
                                       for h in HORIZONS})
                self.events.append(event)
                if ok:
                    for h in HORIZONS:
                        self.pending.setdefault(t+(h+2)*M,[]).append((event,h))
        if frame["phase"]=="study":
            self.quality[status]+=1
            d = self.days.setdefault(self.day,dict(slots=0,usable=0,eligible=0))
            d["slots"]+=1
            d["usable"]+=int(ok)
            d["eligible"]+=int(ok and frame["history"]>=1426)
        for event,h in self.pending.pop(t,[]):
            result = future(list(self.path)[-h-1:],event["side"],h)
            event["outcomes"][str(h)] = dict(result,asof=stamp,end_proof=self.head)
        self.t += M

    def summary(self):
        def group(items,h):
            scores = [x["outcomes"][str(h)] for x in items]
            a = [s for s in scores if s["status"]=="scored"]
            counts = Counter(s["status"] for s in scores)
            n = len(a)
            hits = sum(x["high"] for x in a) if h==60 else None
            return dict(total=len(items),scored=n,pending=counts["pending"],missing=counts["missing"],
                        unconfirmed=counts["unconfirmed"],coverage=n/len(items) if items else None,
                        hits=hits,precision=hits/n if hits is not None and n else None,
                        positive=sum(x["signed"]>0 for x in a),
                        mean=fsum(x["signed"] for x in a)/n if n else None)
        days = {k:dict(d) for k,d in self.days.items()}
        totals = {}
        for k in RULES:
            all_events = [e for e in self.events if e["rule"]==k]
            sent = [e for e in all_events if e["action"]=="sent"]
            daily = {}
            for e in sent:
                daily.setdefault(e["day"],[]).append(e)
            for day,d in days.items():
                d[k] = group(daily.get(day,[]),60)
            totals[k] = dict(candidates=len(all_events),
                             actions=dict(Counter(x["action"] for x in all_events)),
                             limits={str(h):group(sent,h) for h in HORIZONS})
        return dict(version=VERSION,source=self.source,certified_forward=0,head=self.head,
                    next_t=self.t,complete=self.t==self.stop+63*M,quality=dict(self.quality),
                    rules=totals,days=days)
