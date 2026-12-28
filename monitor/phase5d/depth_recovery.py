"""USD-M offline shadow. Try one same-stream recovery after sustained thin coverage.

A ticket is an immediate simulated dispatch, not a reservation or network operation.
It spends the optional refresh lane only. The caller owns one Budget across generations
and supplies a snapshot only from this ticket's BTCUSDT USD-M stream.
"""
from copy import deepcopy
from ..depth import Gap,level
from ..depth_trial import Request, validate_increment, check_touch, DEADLINE_MS
from ..peak_shadow import valid_rest, LEVEL_LIMIT
from .candidate import require

VERSION="btc-5d4-recovery-v2"
MAX_EVENTS=64
MAX_CHANGES=16384
ERRORS=(ValueError,KeyError,TypeError,IndexError,AttributeError,ArithmeticError)


def consistent(current,fresh):
    def identity(b):
        return b.generation,b.last,b.last_digest,b.received,b.exchange,max(b.bids),min(b.asks)
    require(current.synced and fresh.synced and identity(current)==identity(fresh) and
            min(current.top,fresh.top)>=max(current.bottom,fresh.bottom),"different snapshots")
    low=max(current.bottom,fresh.bottom)
    high=min(current.top,fresh.top)
    def common(side):
        return {p:q for p,q in side.items() if low<=p<=high}
    for dest,src in [(current.bids,fresh.bids),(current.asks,fresh.asks)]:
        require(common(dest)==common(src),"different overlap")


def remember(out,book,event):
    for key in ("b","a"):
        for price,qty in event[key]:
            p=level(price)
            if not book.bottom<=p<=book.top:
                out[key,p]=level(qty)
                if len(out)>MAX_CHANGES:
                    return False
    return True


def verify_wings(fresh,touched):
    for (key,p),qty in touched.items():
        if fresh.bottom<=p<=fresh.top:
            require((fresh.bids if key=="b" else fresh.asks).get(p,0)==qty,"contradictory wing")


def proven(current,fresh):
    consistent(current,fresh)
    require(current.margin_bp()<10<=fresh.margin_bp(),"invalid recovery")
    out=deepcopy(current)
    out.bids.update(fresh.bids)
    out.asks.update(fresh.asks)
    out.bottom=min(current.bottom,fresh.bottom)
    out.top=max(current.top,fresh.top)
    out._check()
    require(len(out.bids)+len(out.asks)<=LEVEL_LIMIT and "i10" in out.summary(current.received),
            "insufficient depth")
    return out


class Recovery:
    def __init__(self,book,budget):
        require(len(book.bids)+len(book.asks)<=LEVEL_LIMIT,"initial depth limit")
        self.book=deepcopy(book)
        self.budget=budget
        self.pending=self.reply=self.since=self.now=self.origin=None
        self.invalid=False
        self.events=[]
        self.changes=0
        self.attempts=[]
        self.updates=0
        self.last_update=None
        self.anchor=self.anchor_wings=None
        self.wings={}
        self.exhausted=False

    def _end(self,reason):
        if self.pending is not None:
            self.attempts[-1].update(outcome=reason,ended=self.now[1])
        self.pending=self.reply=None
        self.events.clear()
        self.anchor=self.anchor_wings=None
        self.changes=0
        return reason

    def close(self,reason="disconnect"):
        self.invalid=True
        self.since=None
        self.book.synced=False
        return self._end(reason)

    def sample(self,wall):
        """Publish only current observations. No answer for earlier seconds."""
        if self.invalid or not self.now or type(wall) is not int or wall!=self.now[0]:
            return {"reason":"unavailable"}
        return self.book.summary(wall)

    def _clock(self,wall,mono,trusted):
        if (self.invalid or trusted is not True or type(wall) is not int or type(mono) is not int
                or min(wall,mono)<0 or self.last_update is not None and mono-self.last_update>2000
                or self.now and (wall<self.now[0] or mono<self.now[1] or
                    abs((wall-self.now[0])-(mono-self.now[1]))>400 or
                    abs((wall-self.origin[0])-(mono-self.origin[1]))>400)):
            self.close("clock")
            raise Gap("invalid depth clock")
        self.now=wall,mono
        self.origin=self.origin or self.now

    def _blocked(self,mono,busy):
        if busy is not False or mono<self.budget.blocked:
            self.since=None
            self._end("busy")
            return True
        if self.pending and mono-self.pending.issued>=DEADLINE_MS:
            self._end("timeout")
        return False

    def _try(self):
        wall,mono=self.now
        b=self.book
        try:
            require(b.synced and b.generation==self.pending.generation and 0<=wall-b.received<=2000
                    and -1000<=wall-b.exchange<=2000,"missing stream")
            fresh=valid_rest(self.reply,wall,b.generation)
            require(fresh.last>=self.pending.update,"old checkpoint")
            if fresh.last>b.last:
                return "waiting"
            check_touch(self.reply,self.events,b.generation)
            # Verify the first common update before any later overwrite can hide a contradiction.
            reference=deepcopy(self.anchor)
            touched=self.anchor_wings.copy()
            aligned=False
            for i,(stamp,event) in enumerate(self.events):
                if i:
                    require(reference.apply(event,stamp),"stale increment")
                    require(remember(touched,reference,event),"touch limit")
                if fresh.apply(event,stamp):
                    consistent(reference,fresh)
                    if not aligned:
                        verify_wings(fresh,touched)
                        aligned=True
            require(aligned,"no common update")
            joined=proven(b,fresh)
        except ERRORS:
            return self._end("unproven")
        self.book=joined
        self.wings={key:v for key,v in self.wings.items() if not joined.bottom<=key[1]<=joined.top}
        self.since=None
        self.attempts[-1].update(accepted_id=b.last,visible_from=wall)
        return self._end("restored")

    def response(self,ticket,snapshot,wall,mono,*,busy=False,trusted=True):
        if ticket is None or ticket is not self.pending or self.invalid:
            return "orphan"
        self._clock(wall,mono,trusted)
        self._blocked(mono,busy)
        if not self.pending:
            return self.attempts[-1]["outcome"]
        if self.reply is not None:
            return self._end("repeated")
        try:
            require(snapshot.get("market","perp")=="perp","wrong market")
            valid_rest(snapshot,wall,self.book.generation)
            self.reply=deepcopy(snapshot)
        except ERRORS:
            return self._end("unproven")
        return self._try()

    def push(self,wall,mono,event,*,busy=False,trusted=True):
        self._clock(wall,mono,trusted)
        b=self.book
        try:
            require(event.get("market","perp")=="perp","wrong market")
            validate_increment(event,b.generation,wall)
            blocked=self._blocked(mono,busy)
            if not b.synced and event["u"]==b.last:
                check_touch(b.snapshot(),[(wall,event)],b.generation)
            if not b.apply(event,wall):
                return None
            self.updates+=1
            self.last_update=mono
            if not self.exhausted and not remember(self.wings,b,event):
                self.exhausted=True
                self.wings.clear()
                self._end("touch_limit")
            require(len(b.bids)+len(b.asks)<=LEVEL_LIMIT,"depth limit")
            if blocked or self.exhausted or b.margin_bp()>=10:
                self._end("natural")
                self.since=None
                return None
            if self.since is None:
                self.since=mono
            ticket=None
            if (not self.pending and mono-self.since>=1000 and
                    len(event["a"])+len(event["b"])<=MAX_CHANGES and self.budget.take(mono)):
                self.anchor=deepcopy(b)
                self.anchor_wings=self.wings.copy()
                ticket=self.pending=Request(b.generation,b.last,wall,mono)
                self.attempts.append(dict(sent=mono,trigger=b.last,outcome="pending"))
            if self.pending:
                self.changes+=len(event["a"])+len(event["b"])
                if len(self.events)>=MAX_EVENTS or self.changes>MAX_CHANGES:
                    self._end("overflow")
                    return None
                self.events.append((wall,deepcopy(event)))
                if self.reply is not None:
                    self._try()
            return ticket
        except ERRORS:
            self.close("discontinuity")
            raise
