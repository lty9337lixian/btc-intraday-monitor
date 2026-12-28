"""Independently reconstruct bounded depth, never stitch windows across files."""
from bisect import bisect_left
from gzip import GzipFile
from io import BytesIO
from . import collect as c, bounds
from .base import ensure, locked, strict_json, encoded, bucket, legacy, OLD
from ..depth import level
from ..depth_trial import check_touch
from ..phase6f import books
from ..phase6f.f2 import measure
from ..phase6g import fine

DAY = 1797120000000
LIMIT = 8*1024**2
BAD = (ValueError, KeyError, TypeError, ArithmeticError, IndexError, EOFError, OSError)


def checkpoint(h,prior,label):
    ensure(type(h) is dict and type(h.get("synced")) is bool and h["generation"]==label,
           "generation")
    ensure(all(type(h[k]) is int and h[k]>=0 for k in ("lastUpdateId","received","exchange"))
           and h["lastUpdateId"]>0,"checkpoint identity")
    for side in ("asks","bids"):
        rows = h[side]
        ensure(type(rows) is list and 0<len(rows)<=20000,"checkpoint length")
        prices = set()
        for r in rows:
            ensure(type(r) is list and len(r)==2,"checkpoint row")
            p,q = map(level,r)
            ensure(p>0 and q>0 and p not in prices,"duplicate or zero checkpoint")
            prices.add(p)
    b = books.Book.restore(h)
    if h["synced"]:
        # The one continuation checkpoint must independently agree with the replayed end.
        attrs = ("generation","last","received","exchange","bids","asks","bottom","top")
        ensure(prior is not None and prior.synced and all(getattr(b,k)==getattr(prior,k)
               for k in attrs),"unmatched continuation")
    else:
        ensure(b.received==b.exchange==0 and b.bottom==min(b.bids) and b.top==max(b.asks)
               and len(b.bids)==len(b.asks)==1000,"initial coverage")
    return b


def old_segment(f,raw,prior):
    with GzipFile(fileobj=BytesIO(raw)) as z:
        header = z.readline(512*1024)
    head = strict_json(header)
    ensure(set(head)=={"schema","checkpoint"} and type(head["schema"]) is int
           and head["schema"]==1,"old segment format")
    name = f.name.split(".")[0]
    start,generation = name.split("-")
    b = checkpoint(head["checkpoint"],prior,generation)
    _,events = books.get_segment(raw,True)
    rows = list(events)
    ensure(rows and rows[0][0]==int(start),"first receipt")
    if not b.synced:
        check_touch(head["checkpoint"],rows,generation)
    ticks,views = books.segment(b,rows,True)
    ensure(ticks and DAY<=ticks[0]<=ticks[-1]<DAY+books.UTC_DAY,"wrong UTC day")
    return b,ticks,views


def cases(label,ticks,views):
    ensure(bool(ticks),"empty depth")
    result = {}
    for t in books.grid(ticks[0],ticks[-1]):
        lo,hi = bisect_left(ticks,t)-1,bisect_left(ticks,t+7000)
        ensure(0<=lo<hi<len(ticks),"bad brackets")
        gap = max(ticks[j]-ticks[j-1] for j in range(lo+1,hi+1))
        result[t] = (label,gap,[views[t+j] for j in (0,2000,7000)])
    return result


def add_prices(row,frames,source):
    out = dict(row,source=source,session=bucket(row["ms"]))
    for j,v in zip((0,2,7),frames,strict=True):
        ensure(0<v.bid<v.ask and v.at<row["ms"]+j*1000,"price observation")
        out.update({f"mid{j}":str(v.mid),f"at{j}":v.at})
    if row["status"]=="ok":
        p,q = frames[0].mid,frames[1].mid
        out["fast"] = abs(q-p)*10000>=2*p
    return out


def old_cases():
    notes = []
    seen = {}
    prior = None
    sources = {}
    files = legacy()
    ensure(len(files)==7,"legacy count")
    for f,pin in files.items():
        name = f.relative_to(OLD/"runtime").as_posix()
        src = name.split("/")[0]
        ensure(src in ("smoke","live"),"legacy path")
        raw = locked(f,pin,LIMIT)
        try:
            prior,ticks,views = old_segment(f,raw,prior)
            sub = cases(name,ticks,views)
        except BAD as exc:
            prior = None
            notes.append(dict(segment=name,source=src,status="invalid_"+type(exc).__name__,windows=0))
            continue
        ensure(seen.keys().isdisjoint(sub),"archive overlap")
        seen.update(sub)
        sources.update(dict.fromkeys(sub,src))
        notes.append(dict(segment=name,source=src,status="ok" if sub else "short",
                          updates=len(ticks),first=ticks[0],last=ticks[-1],windows=len(sub)))
    return seen,sources,notes


def historical():
    pairs,sources,notes = old_cases()
    raw = c.contents(c.ZIP,64*1024**2)
    pin = c.verify(raw,c.contents(c.PROOF,512),c.NAME)
    totals,gaps,report = books.tapes({c.ZIP:pin},pairs)
    result = []
    for t,case in sorted(pairs.items()):
        row = measure(t,case,totals[t],t in gaps)
        result.append(add_prices(row,case[2],sources[t]))
    bounds.daily(result)
    return result,notes,report


def trial_plan(raw):
    plan = strict_json(raw)
    start = plan["created"]
    ensure(type(start) is int and c.START<=start<c.START+3600000
           and raw==encoded(dict(c.PLAN,created=start)),"trial plan")
    return start


def envelope(frames,i,previous):
    ensure(frames and all(type(v) is list and len(v)==3 and type(v[0]) is int and
                          type(v[1]) is str for v in frames),"malformed frame")
    start,kind,number = frames[0]
    stop,end,status = frames[-1]
    ensure(kind=="attempt" and type(number) is int and number==i and end=="end"
           and isinstance(status,str) and previous<=start<=previous+15000
           and start<=stop<=start+120000,"trial chronology")
    ensure(all(a[0]<=b[0] for a,b in zip(frames,frames[1:])),"time reversed")
    for at,k,e in frames:
        if k in ("trades","depth"):
            ensure(type(e) is dict and all(type(e.get(x)) is int for x in ("T","E"))
                   and at-5000<=e["T"]<=e["E"]<=at+1000,"stream time")
    return stop


def local_piece(i,frames):
    rows,note = fine.sample(i,frames)
    label = f"session/{i}"
    detail = dict(note,source="session",segment=label)
    if note["status"]!="ok":
        return [],detail
    snapshot, = [e for _,k,e in frames if k=="snapshot"]
    events = [(stamp,e) for stamp,k,e in frames if k=="depth"]
    ticks,views = books.segment(books.Book(snapshot,str(i)),events,False)
    extra = cases(label,ticks,views)
    ensure([r["ms"] for r in rows]==list(extra),"reconstruction mismatch")
    extended = [add_prices(dict(r,segment=label),extra[r["ms"]][2],"session") for r in rows]
    bounds.received(extended,frames)
    return extended,detail


def session():
    d = c.FOLDER
    wanted = {"plan",*(f"{i}.jsonl.gz" for i in range(c.SLOTS))}
    ensure(d.resolve()==d and {p.name for p in d.iterdir()}==wanted,"unexpected session contents")
    previous = trial_plan(c.contents(d/"plan",4096))
    result,notes = [],[]
    for i in range(c.SLOTS):
        path = d/f"{i}.jsonl.gz"
        with GzipFile(fileobj=BytesIO(c.contents(path,c.capture.MAX+65536))) as g:
            body = g.read(c.capture.MAX+2048)
        ensure(len(body)<=c.capture.MAX+1024,"decompression budget")
        frames = [strict_json(line) for line in body.splitlines()]
        previous = envelope(frames,i,previous)
        try:
            rows,note = local_piece(i,frames)
        except BAD as exc:
            rows = []
            note = dict(segment=f"session/{i}",source="session",index=i,
                        status="invalid_"+type(exc).__name__,windows=0)
        notes.append(note)
        result.extend(rows)
    return result,notes
