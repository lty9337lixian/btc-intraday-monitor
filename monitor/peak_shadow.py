"""Single-socket BTCUSD-M depth experiments, completely outside capture.py.

The control never switches checkpoints. The candidate may only switch at the
current, already observed update. Missing periods never earn a coverage gain.
"""
from collections import Counter
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path

from .depth import Book, Gap, level
from .depth_trial import Preview, Request, check_touch, validate_increment, DEADLINE_MS, INTERVAL_MS
from .feed import SYMBOL
from .offline_archive import require

VERSION="btc-shadow-depth-v2"
TRACE="btc-depth-timing-v1"
LIMIT=48*1024**2
LEVEL_LIMIT=4096


class Budget:
    """One optional and one reserved recovery attempt per rolling minute.
    The owner survives socket replacement. A true disconnect always invalidates both books.
    """
    def __init__(self):
        self.next={"refresh":0,"recovery":0}
        self.last=-1
        self.denied=Counter()
        self.blocked=0

    def allow(self,lane,mono):
        require(lane in self.next and type(mono) is int and mono>=0 and mono>=self.last,
                "invalid monotonic request")
        self.last=mono
        if mono<max(self.next[lane],self.blocked):
            self.denied[lane]+=1
            return False
        self.next[lane]=mono+INTERVAL_MS
        return True

    def take(self,mono):
        return self.allow("refresh",mono)

    def dispatched(self,issued,mono):
        # A reservation blocks other attempts immediately. The interval starts at dispatch.
        require(type(mono) is int and mono>=max(self.last,self.blocked) and
                self.next["refresh"]==issued+INTERVAL_MS and 0<=mono-issued<=100,
                "stale dispatch")
        self.last=mono
        self.next["refresh"]=mono+INTERVAL_MS

    def recover(self,mono):
        return self.allow("recovery",mono)

    def throttle(self,mono,delay=120000):
        require(type(mono) is int and mono>=self.last and type(delay) is int and delay>=60000,
                "bad exchange cooldown")
        self.last=mono
        self.blocked=max(self.blocked,mono+delay)


def valid_rest(snapshot,wall,gen):
    require(type(snapshot) is dict and type(snapshot.get("lastUpdateId")) is int and
            snapshot["lastUpdateId"]>0 and snapshot.get("generation",gen)==gen and
            all(snapshot.get(k,SYMBOL)==SYMBOL for k in ("symbol","s")),"bad market or snapshot")
    require(all(type(snapshot.get(k)) is int and wall-2000<=snapshot[k]<=wall+1000 for k in ("E","T"))
            and snapshot["T"]<=snapshot["E"],"stale snapshot")
    for k in ("bids","asks"):
        side=snapshot[k]
        require(type(side) is list and 0<len(side)<=1000,"snapshot depth")
        require(all(type(row) is list and len(row)==2 and all(type(v) is str for v in row)
                    and level(row[0])>0 and level(row[1])>0 for row in side),"bad level")
        prices=[level(x[0]) for x in side]
        require(prices==sorted(set(prices),reverse=k=="bids"),"bad price order")
    return Book(snapshot,gen)


def bounds(book):
    return [str(book.bottom),str(book.top)]


def merge_proven(old,new):
    """Only used on the output of refreshed(), which proves identical overlap."""
    def identity(b):
        return b.generation,b.last,b.last_digest,b.exchange,b.received,max(b.bids),min(b.asks)
    if not (old.synced and new.synced and identity(old)==identity(new) and
            old.margin_bp()>=10 and new.margin_bp()>old.margin_bp()):
        raise Gap("invalid widening")
    lo,hi=max(old.bottom,new.bottom),min(old.top,new.top)
    def overlap(side):
        return {k:v for k,v in side.items() if lo<=k<=hi}
    for left,right in ((old.bids,new.bids),(old.asks,new.asks)):
        if overlap(left)!=overlap(right):
            raise Gap("different quantities inside common interval")
    # Both intervals contain the same bid and ask. The union has no unknown middle.
    joined=deepcopy(old)
    joined.bids.update(new.bids)
    joined.asks.update(new.asks)
    if len(joined.bids)+len(joined.asks)>LEVEL_LIMIT:
        return None
    joined.bottom=min(old.bottom,new.bottom)
    joined.top=max(old.top,new.top)
    joined._check()
    return joined


class Shadow:
    def __init__(self,book,budget,*,mode="adaptive"):
        require(mode in ("fixed","adaptive","calibration"),"unknown mode")
        require(len(book.bids)+len(book.asks)<=LEVEL_LIMIT,"initial level limit")
        self.mode=mode
        self.budget=budget
        self.control=deepcopy(book)
        self.trial=Preview(deepcopy(book),budget,adaptive=mode=="adaptive")
        self.requests=[]
        self.pending=None
        self.reply=None
        self.invalid=False
        self.last=None
        self.samples={}
        self.updates=0
        self.triggers=0
        self.pressure=0
        self.guards=Counter()

    def close(self,reason="disconnect"):
        self.invalid=True
        self.trial.invalidate()
        if self.pending:
            self._end(reason)

    def _clock(self,wall,mono):
        if (self.invalid or type(wall) is not int or type(mono) is not int or min(wall,mono)<0 or
                self.last and (wall<self.last[0] or mono<self.last[1] or
                abs((wall-self.last[0])-(mono-self.last[1]))>400)):
            self.close("clock")
            raise Gap("lost time reference")
        self.last=(wall,mono)

    def _start(self,ticket):
        self.pending=ticket
        self.reply=None
        self.requests.append(dict(mode=self.mode,issued=ticket.issued,requested_at=ticket.received,
                                  trigger_id=ticket.update,margin=float(self.trial.book.margin_bp()),
                                  state="pending",response_ms=None,completion_ms=None))
        return ticket

    def calibrate(self,wall,mono):
        """Force only on a separately identified calibration trace."""
        self._clock(wall,mono)
        b=self.trial.book
        require(self.mode=="calibration" and not self.pending and b.synced and
                b.margin_bp()>=10 and 0<=wall-b.received<=2000 and
                -1000<=wall-b.exchange<=2000 and self.budget.take(mono),"calibration not allowed")
        self.trial.pending=Request(b.generation,b.last,wall,mono)
        return self._start(self.trial.pending)

    def dispatch(self,ticket,mono):
        require(ticket is self.pending and ticket is not None and
                "dispatch" not in self.requests[-1],"missing or repeated reservation")
        self.budget.dispatched(ticket.issued,mono)
        self.requests[-1].update(dispatch=mono,dispatch_ms=mono-ticket.issued)

    def _end(self,state):
        self.requests[-1].update(state=state,completion_ms=self.last[1]-self.pending.issued)
        self.pending=self.trial.pending=self.reply=None
        self.trial.response=None
        return state

    def _attempt(self,wall,mono):
        before=self.trial.book
        previous=float(before.margin_bp())
        state=self.trial.finish(self.pending,self.reply,wall,mono)
        if state=="waiting":
            return state
        if state=="wider":
            candidate=self.trial.book
            self.trial.book=before
            try:
                b=merge_proven(before,candidate)
            except Gap:
                self.close("bad_replacement")
                raise
            if b is None:
                return self._end("level_limit")
            self.trial.book=b
            self.requests[-1].update(previous=previous,after=float(b.margin_bp()),accepted_id=b.last,
                                      prior_bounds=bounds(before),proposed_bounds=bounds(candidate),
                                      active_bounds=bounds(b))
        return self._end(state)

    def response(self,ticket,snapshot,wall,mono,*,busy=False,trusted=True,rx=None):
        # Identity is a capability, not just an update number. Never disturb a new request.
        if not self.pending or self.pending is not ticket or self.invalid:
            return "orphan"
        self._clock(wall,mono)
        if self.reply is not None:
            return self._end("repeated_response")
        record=self.requests[-1]
        received=mono if rx is None else rx
        sent=record.get("dispatch",ticket.issued)
        require(type(received) is int and sent<=received<=mono and mono-received<=100,"impossible response")
        record.update(response_ms=mono-ticket.issued,wire_ms=received-sent,observer_ms=mono-received)
        if trusted is not True:
            self.close("clock")
            return "clock"
        if busy is not False:
            return self._end("busy")
        if mono-ticket.issued>=DEADLINE_MS:
            return self._end("timeout")
        try:
            valid_rest(snapshot,wall,ticket.generation)
        except (ValueError,KeyError,TypeError,IndexError,ArithmeticError):
            return self._end("invalid_response")
        self.reply=deepcopy(snapshot)
        return self._attempt(wall,mono)

    def push(self,wall,mono,event,*,busy=False,trusted=True,guard=None):
        self._clock(wall,mono)
        try:
            if trusted is not True:
                raise Gap("clock")
            validate_increment(event,self.control.generation,wall)
            if self.pending and mono-self.pending.issued>=DEADLINE_MS:
                self._end("timeout")
            if not self.control.synced and event["u"]==self.control.last:
                check_touch(self.control.snapshot(),[(wall,event)],self.control.generation)
            if guard is not None:
                require(guard in ("bootstrap","closing"),"bad observer guard")
                self.guards[guard]+=1
            if busy is not False:
                self.pressure+=1
            if guard or busy is not False:
                busy=True
                if self.pending:
                    self._end(guard or "busy")
            if not self.control.apply(event,wall):
                return None
            # Calibration is observational. Suppress automatic requests only in that mode.
            if self.mode=="calibration":
                self.trial.allowance=_NEVER
            req=self.trial.push(wall,event,mono,busy=busy,trusted=trusted)
            if any(len(b.bids)+len(b.asks)>LEVEL_LIMIT for b in (self.control,self.trial.book)):
                raise Gap("level limit")
            self.updates+=1
            if self.pending and self.pending is not self.trial.pending:
                self._end("coverage_lost")
            if self.pending and self.reply is not None:
                self._attempt(wall,mono)
            b=self.trial.book
            require(self.control.last==b.last and self.control.synced and b.synced,"socket identity")
            # Compare observable market state on every shared ten-basis-point interval.
            a0,a1=[x.summary(wall) for x in (self.control,b)]
            if "i10" in a0 and "i10" in a1:
                require(all(level(a0[k])==level(a1[k]) for k in ("bid","ask")) and
                        all(a0[k]==a1[k] for k in ("bid10","ask10","i10","u")),
                        "contradictory overlap")
            self.samples.setdefault(wall//1000,(int("i10" in a0),int("i10" in a1)))
            if req:
                self.triggers+=1
                return self._start(req)
        except (ValueError,KeyError,TypeError,IndexError,ArithmeticError):
            self.close("discontinuity")
            raise
        return None

    def summary(self,start,stop):
        # Count only closed whole seconds; sample the first received update in each.
        require(start<stop and start%1000==stop%1000==0,"expected whole seconds")
        slots=[self.samples.get(t) for t in range(start//1000,stop//1000)]
        groups=Counter({k:0 for k in ("both","loss","gain","neither","absent")})
        for row in slots:
            groups[{(1,1):"both",(1,0):"loss",(0,1):"gain",(0,0):"neither",None:"absent"}[row]]+=1
        return dict(version=VERSION,mode=self.mode,updates=self.updates,automatic=self.triggers,
                    requests=deepcopy(self.requests),states=dict(Counter(r["state"] for r in self.requests)),
                    invalid=self.invalid,pressure_frames=self.pressure,guard_frames=dict(self.guards),denied=dict(self.budget.denied),
                    start=start,stop=stop,seconds=len(slots),samples=dict(groups))


class _Never:
    def take(self,mono):
        return False


_NEVER=_Never()


def read_trace(path,pin):
    path=Path(path)
    require(path.is_file() and not path.is_symlink(),"regular trace required")
    with path.open("rb") as fh:
        blob=fh.read(LIMIT+1)
    require(len(blob)<=LIMIT and blob.endswith(b"\n") and sha256(blob).hexdigest()==pin,"changed trace")
    rows=[]
    for i,line in enumerate(blob.splitlines()):
        require(i<16000 and 0<len(line)<=1024**2,"trace overflow")
        r=json.loads(line)
        require(all(type(r[k]) is int and r[k]>=0 for k in ("i","m","wall")) and r["i"]==i,
                "bad trace identity")
        if i:
            dt,dw=r["m"]-rows[0]["m"],r["wall"]-rows[0]["wall"]
            require(r["m"]>=rows[-1]["m"] and r["wall"]>=rows[-1]["wall"] and
                    abs(dt-dw)<=400 and dt<=198000,"trace clock")
        rows.append(r)
    return rows


def replay(rows):
    head=rows[0]
    mode=head["mode"]
    require(head["kind"]=="begin" and head["version"]==TRACE and head["symbol"]==SYMBOL and
            type(head["seconds"]) is int and 12<=head["seconds"]<=180 and mode in ("calibration","adaptive") and
            rows[-1]["kind"]=="end","unsupported recording")
    clocks=[]
    for a,b in ((rows[1],rows[2]),(rows[-3],rows[-2])):
        require((a["kind"],b["kind"])==("clock_start","clock"),"missing time probe")
        rtt=b["m"]-a["m"]
        bound=abs(b["server"]-(a["wall"]+b["wall"])//2)+rtt//2
        require(type(b["server"]) is int and 0<=rtt<1500 and bound<950,"clock uncertainty")
        clocks.append(dict(rtt_ms=rtt,bound_ms=bound))
    control=None
    initial=[]
    next_ticket=0
    issue=None
    request=None
    boot=boot_wall=None
    triggered=None
    previous=None
    gen="a12ce3456789"
    last_rx=-1
    for i,row in enumerate(rows):
        require(row["i"]==i and all(type(row[k]) is int and row[k]>=0 for k in ("i","m","wall"))
                and (not i or row["m"]>=rows[i-1]["m"] and row["wall"]>=rows[i-1]["wall"]) and
                abs((row["m"]-head["m"])-(row["wall"]-head["wall"]))<=400,"record order")
    for row in rows[3:-3]:
        t,u,k=row["wall"],row["m"],row["kind"]
        if triggered is not None:
            require(k=="request","automatic request omitted")
        if k in ("response","update"):
            rx=row.get("rx") if mode=="adaptive" and (k=="response" or initial) else u
            require(type(rx) is int and last_rx<=rx and 0<=u-rx<=100,"unverified observer delay")
            last_rx=rx
        if k=="request":
            require(issue is None and row["ticket"]==next_ticket and type(row["ticket"]) is int and
                    initial and next_ticket<4,"request sequence")
            if not next_ticket or mode=="calibration":
                offset=(0,4000,65000,126000)[next_ticket]
                require(0<=u-initial[0]["m"]-offset<=100,"off-schedule calibration or bootstrap")
            issue=row
            next_ticket+=1
            if control:
                if mode=="calibration":
                    request=control.calibrate(t,u)
                else:
                    require(triggered is not None and 0<=u-triggered.issued<=100,
                            "request not caused by current market state")
                    request=triggered
                    triggered=None
                control.dispatch(request,u)
        elif k=="response":
            require(issue and type(row["ticket"]) is int and row["ticket"]==issue["ticket"]
                    and issue["m"]<=rx<=u and u-issue["m"]<DEADLINE_MS,"response without timely request")
            if not control:
                book=valid_rest(row["payload"],t,gen)
                boot=u-issue["m"]
                boot_wall=t
                control=Shadow(book,Budget(),mode=mode)
                for prior in initial:
                    control.push(prior["wall"],prior["m"],prior["payload"],guard="bootstrap" if mode=="adaptive" else None)
            else:
                control.response(request,row["payload"],t,u,rx=rx)
            issue=None
        else:
            require(k=="update","unexpected trace event")
            if previous is not None:
                require(u-previous<2000,"socket stalled")
            previous=u
            if control is None:
                require(len(initial)<64,"initial buffer full")
                initial.append(row)
            else:
                guard="closing" if mode=="adaptive" and initial[0]["m"]+head["seconds"]*1000-u<=2500 else None
                triggered=control.push(t,u,row["payload"],guard=guard)
    require(boot is not None and not issue and not triggered and control.control.synced and previous is not None and
            (mode!="calibration" or next_ticket==sum(delta<=head["seconds"]*1000-4000 for delta in (0,4000,65000,126000)))
            and 0<=rows[-3]["m"]-previous<=2000 and
            head["seconds"]*1000-100<=rows[-3]["m"]-initial[0]["m"]<=head["seconds"]*1000+2000,
            "incomplete observation")
    if control.pending:
        control._end("censored")
    start=(boot_wall//1000+1)*1000
    stop=rows[-3]["wall"]//1000*1000
    return dict(control.summary(start,stop),bootstrap_ms=boot,clocks=clocks,
                cpu_ms=rows[-1]["cpu_ms"],rss_native=rows[-1]["rss_native"])
