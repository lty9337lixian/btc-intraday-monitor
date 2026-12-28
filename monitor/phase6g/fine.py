"""Reuse the frozen 6F-2 estimator on isolated, newly acquired raw segments."""
from bisect import bisect_left
from collections import Counter
from decimal import Decimal as D
import gzip

from ..phase6f.books import segment, grid, Book
from ..phase6f.f2 import measure, describe
from ..raw_trades import raw_fill
from ..depth_trial import check_touch
from ..depth import level
from .base import DATA, ensure, strict_json
from .capture import RUN, MAX


def tape(frames):
    out = []
    excluded = 0
    for arrived,key,e in frames:
        if key!="trades":
            continue
        ensure(type(arrived) is int and 0<=e["E"]-e["T"]<=5000,"trade transaction clock")
        row = raw_fill("perp",e,arrived)
        if row is None:
            excluded += 1
            continue
        v = (row["time"],row["id"],D(row["price"])*D(row["qty"]),row["isBuyerMaker"])
        ensure(not out or (v[0]>=out[-1][0] and v[1]>out[-1][1]),"trade sequence")
        out.append(v)
    return out,excluded


def interval(ts,values,start):
    left,right = bisect_left(ts,start),bisect_left(ts,start+2000)
    if left==0 or right==len(ts):
        return None
    # Both bounding trades are outside the summation but part of continuity.
    if any(values[i][1]!=values[i-1][1]+1 for i in range(left,right+1)):
        return None
    a = values[left:right]
    return [len(a),sum((x[2] for x in a if not x[3]),D(0)),
            sum((x[2] for x in a if x[3]),D(0))]


def snapshot_guard(snapshot,stamp,events):
    ensure(type(snapshot) is dict and type(stamp) is int and
           all(type(snapshot.get(k)) is int and snapshot[k]>0 for k in ("lastUpdateId","T","E"))
           and stamp-2000<=snapshot["T"]<=snapshot["E"]<=stamp+1000,"invalid_snapshot_time")
    bridge = next((e for _,e in events if e["u"]>=snapshot["lastUpdateId"]),None)
    ensure(bridge is not None and bridge["U"]<=snapshot["lastUpdateId"] and
           snapshot["T"]<=bridge["T"],"invalid_snapshot_bridge")
    for side in ("bids","asks"):
        values = snapshot.get(side)
        ensure(type(values) is list and 0<len(values)<=1000,"invalid_snapshot_depth")
        prior = None
        for r in values:
            ensure(type(r) is list and len(r)==2,"invalid_snapshot_level")
            p,q = level(r[0]),level(r[1])
            ensure(p>0 and q>0 and (prior is None or (p<prior if side=="bids" else p>prior)),
                   "invalid_snapshot_order")
            prior = p


def sample(i,frames):
    ensure(frames and frames[0][1:]==["attempt",i] and frames[-1][1]=="end",
           "incomplete segment")
    kinds = Counter(row[1] for row in frames)
    note = dict(index=i,status=frames[-1][2],windows=0,snapshots=kinds["snapshot"])
    if note["status"]!="ok":
        note.update(status="capture_failed",failure=frames[-1][2])
        return [],note
    if kinds["snapshot"]!=1:
        note.update(status="no_snapshot" if not kinds["snapshot"] else "multiple_snapshots")
        return [],note
    ensure(all(k in {"attempt","start","end","snapshot","depth","trades"} for k in kinds)
           and all(kinds[k]==1 for k in ("attempt","start","end","snapshot"))
           and frames[1][1]=="start","segment envelope")
    ensure(all(type(x[0]) is int and x[0]<=y[0] for x,y in zip(frames,frames[1:]))
           and 89900<=frames[-1][0]-frames[1][0]<=97000,"segment duration")
    (stamp,snapshot), = [(at,v) for at,k,v in frames if k=="snapshot"]
    events = [(at,e) for at,k,e in frames if k=="depth"]
    snapshot_guard(snapshot,stamp,events)
    check_touch(snapshot,events,str(i))
    ticks,views = segment(Book(snapshot,str(i)),events,False)
    ensure(ticks,"no bridge")
    trades,excluded = tape(frames)
    ts = [v[0] for v in trades]
    times = grid(ticks[0],ticks[-1])
    note.update(updates=len(ticks),trades=len(ts),excluded=excluded,windows=len(times),
                jumps=sum(b[1]!=a[1]+1 for a,b in zip(trades,trades[1:])),
                first=ticks[0],last=ticks[-1])
    result = []
    for t in times:
        lo,hi = bisect_left(ticks,t)-1,bisect_left(ticks,t+7000)
        ensure(0<=lo<hi<len(ticks),"unbracketed depth")
        gap = max(ticks[j]-ticks[j-1] for j in range(lo+1,hi+1))
        case = ("local-"+str(i),gap,[views[t+j] for j in (0,2000,7000)])
        trade = interval(ts,trades,t)
        result.append(measure(t,case,trade,trade is None))
    return result,note


def results():
    d = DATA/"samples"
    plan = strict_json((d/"plan").read_bytes())
    ensure(type(plan.pop("created")) is int and plan==RUN, "plan")
    rows,notes = [],[]
    for i in range(RUN["count"]):
        with gzip.open(d/(str(i)+".jsonl.gz"),"rb") as f:
            raw = f.read(MAX+2048)
        ensure(len(raw)<=MAX+1024,"decompression bound")
        frames = [strict_json(line) for line in raw.splitlines()]
        try:
            vals,note = sample(i,frames)
        except (ValueError,KeyError,ArithmeticError,TypeError,IndexError) as e:
            reason = str(e) if str(e) in {
                "discontinuous","depth_timeout","bad_bridge","conflicting_update",
                "transaction time reversed","trade sequence","trade transaction clock",
                "invalid_snapshot_time","invalid_snapshot_bridge","invalid_snapshot_depth",
                "invalid_snapshot_level","invalid_snapshot_order","no bridge",
                "checkpoint_contradicts_exact_update","segment duration","incomplete segment",
            } else "invalid_"+type(e).__name__
            note = dict(index=i,status=reason,windows=0)
            vals = []
        rows.extend(vals)
        notes.append(note)
    ensure(len(rows)==len({x["ms"] for x in rows}),"overlap")
    groups = {g:describe([r for r in rows if r["status"]=="ok" and r["group"]==g])
              for g in ("large","small")}
    return rows,dict(segments=notes,windows=len(rows),reasons=dict(Counter(x["status"] for x in rows)),
                     groups=groups)
