"""Frozen offline USD-M depth segments and same-day public trade archives."""
from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal as D
from gzip import GzipFile
from io import BytesIO
from zipfile import ZipFile

from ..depth import Book
from ..depth_trial import validate_increment
from ..phase6e.base import ROOT as ORIGIN
from .base import DOC, ensure, locked, strict_json

PROTOCOL = "c9beb9164bb9da31fbc523d0d567ee6b21cfc205efecffedc951d0f042c1c85f"
INDEX = "4f5f8a0b8aa199c340af529345d28748be4806d2474468cf07f03cda998ca9e0"
GRID = 10_000
UTC_DAY = 86400000


def inputs():
    locked(DOC/"F2_PROTOCOL.md",PROTOCOL,8192)
    lines = locked(DOC/"F2_INPUTS.sha256",INDEX,8192).decode().splitlines()
    out = {}
    for row in lines:
        sha,name = row.split("  ")
        f = ORIGIN/name
        ensure(f.is_relative_to(ORIGIN) and f.resolve()==f, "foreign path")
        if name.startswith("monitor/"):
            locked(f,sha,131072)
        else:
            out[f] = sha
    return out


def get_segment(raw, archive):
    if archive:
        with GzipFile(fileobj=BytesIO(raw)) as g:
            items = g.read(32*1024*1024+1)
        ensure(len(items)<=32*1024*1024,"oversize segment")
        lines = items.splitlines()
        head = strict_json(lines[0])
        ensure(head["schema"]==1,"unknown depth schema")
        b = Book.restore(head["checkpoint"])
        def events():
            for n,line in enumerate(lines[1:],1):
                seq,received,event = strict_json(line)
                ensure(type(seq) is int and seq==n,"sequence")
                yield received,event
        return b,events()
    z = [strict_json(l) for l in raw.splitlines()]
    ensure(z[0]["kind"]=="begin" and z[0]["symbol"]=="BTCUSDT" and
           z[0]["version"]=="btc-depth-timing-v1" and
           all(q["i"]==i for i,q in enumerate(z)), "unexpected lab record")
    first = next((q for q in z if q["kind"]=="response"),None)
    if not first:
        return None,()
    b = Book(first["payload"],"first-response")
    return b,((q["wall"],q["payload"]) for q in z if q["kind"]=="update")


@dataclass(frozen=True)
class View:
    at: int
    bid: D
    ask: D
    low: D
    high: D
    bids: dict
    asks: dict

    @property
    def mid(self):
        return (self.bid+self.ask)/2

    @property
    def spread(self):
        return (self.ask-self.bid)*10000/self.mid


def frame(b,t):
    return View(t,max(b.bids),min(b.asks),b.bottom,b.top,b.bids.copy(),b.asks.copy())


def grid(first,last):
    start = (first//GRID+1)*GRID
    return list(range(start,last-7000+1,GRID))


def segment(b,events,archive):
    ticks,views = [],{}
    if b is None:
        return ticks,views
    marker = None
    for stamp,event in events:
        ensure(type(stamp) is int and event.get("ps","BTCUSDT")=="BTCUSDT","bad update")
        validate_increment(event,b.generation,stamp)
        t = event["T"]
        ensure(not ticks or ticks[-1]<=t,"transaction time reversed")
        # A depth event exactly at a sampling time belongs to the next interval.
        while marker is not None and marker<=t:
            views[marker] = frame(b,ticks[-1])
            marker += {0:2000,2000:5000,7000:3000}[marker%GRID]
        accepted = b.apply(event,stamp)
        if not accepted:
            ensure(not archive and not ticks and event["u"]<b.last,"non-initial stale increment")
            continue
        if marker is None:
            marker = (t//GRID+1)*GRID
        ticks.append(t)
    return ticks,views


def index_windows(files):
    cases,notes = {},[]
    for f,pin in files.items():
        if f.suffix==".zip":
            continue
        archive = f.suffix==".gz"
        label = f.relative_to(ORIGIN/"runtime").as_posix()
        b,events = get_segment(locked(f,pin,8*1024*1024),archive)
        ticks,views = segment(b,events,archive)
        note = dict(segment=label,updates=len(ticks),windows=0,status="no_snapshot_or_updates")
        if ticks:
            first,last = ticks[0],ticks[-1]
            schedule = grid(first,last)
            day = first//UTC_DAY
            expect = date(2026,12,14 if archive else 20)
            ensure(last//UTC_DAY==day and date.fromordinal(date(1970,1,1).toordinal()+day)==expect,
                   "depth day mismatch")
            note.update(windows=len(schedule),first=first,last=last,status="ok" if schedule else "short",
                        head_ms=schedule[0]-first if schedule else None,
                        tail_ms=last-(schedule[-1]+7000) if schedule else None)
            for t in schedule:
                ensure(t not in cases,"overlapping windows")
                lo,hi = bisect_left(ticks,t)-1,bisect_left(ticks,t+7000)
                ensure(0<=lo<hi<len(ticks), "unbracketed")
                gap = max(y-x for x,y in zip(ticks[lo:hi],ticks[lo+1:hi+1]))
                cases[t] = (label,gap,[views[t+i] for i in (0,2000,7000)])
        notes.append(note)
    return cases,notes


def aggregate(lines,day,windows):
    starts = {t:[0,D(0),D(0)] for t in windows}
    damaged = set()
    prior_id = prior_t = None
    count = 0
    holes = 0
    for raw in lines:
        trade,price,qty,_,stamp,flag = raw.rstrip().split(b",")
        i,t = int(trade),int(stamp)
        if not (0<i and day<=t<day+UTC_DAY and flag in (b"true",b"false")):
            raise ValueError("trade columns")
        if prior_id is not None:
            if i<=prior_id or t<prior_t:
                raise ValueError("trade order")
            if i!=prior_id+1:
                holes += 1
                damaged.update(s for s in starts if s<=t and prior_t<s+2000)
        else:
            damaged.update(s for s in starts if s<=t)
        prior_id,prior_t = i,t
        count += 1
        base = t//GRID*GRID
        if base in starts and t<base+2000:
            p,q = D(price.decode("ascii")),D(qty.decode("ascii"))
            ensure(p.is_finite() and q.is_finite() and 0<p<=10**8 and 0<q<=10**8
                   and min(p.as_tuple().exponent,q.as_tuple().exponent)>=-8,"trade amount")
            a = starts[base]
            a[0] += 1
            # Buyer is maker -> the seller initiated the trade.
            a[2 if flag==b"true" else 1] += p*q
    ensure(count>0,"empty day")
    damaged.update(s for s in starts if prior_t<s+2000)
    return starts,damaged,dict(records=count,id_jumps=holes)


def tapes(files,cases):
    totals,gaps,notes = {},set(),{}
    for f,pin in files.items():
        if f.suffix!=".zip":
            continue
        day = date.fromisoformat(f.stem[-10:])
        midnight = (day-date(1970,1,1)).days*UTC_DAY
        windows = [s for s in cases if s//UTC_DAY==midnight//UTC_DAY]
        with ZipFile(BytesIO(locked(f,pin,64*1024*1024))) as z:
            entry, = z.infolist()
            ensure(entry.filename==f.stem+".csv" and entry.file_size<=512*1024*1024,"archive")
            with z.open(entry) as g:
                ensure(g.readline().strip()==b"id,price,qty,quote_qty,time,is_buyer_maker","trade schema")
                d,bad,detail = aggregate(g,midnight,windows)
        ensure(not set(totals).intersection(d),"duplicate tape")
        totals.update(d)
        gaps.update(bad)
        notes[day.isoformat()] = detail
    ensure(set(totals)==set(cases),"missing day")
    return totals,gaps,notes
