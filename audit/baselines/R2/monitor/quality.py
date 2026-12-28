"""Compare published public fills with independent closed minute candles, without repairing history."""
import asyncio
import hashlib
import sqlite3
import time
import zlib
from contextlib import closing
from decimal import Decimal

from .feed import Public, closed_horizon, now_ms
from .market import MINUTE
from .storage import observed_number
from .tape import FIELDS, Tape, replay_block


def reference(k, end):
    if (not isinstance(k,list) or len(k)<11 or k[0]!=end-MINUTE or k[6]!=end-1
            or type(k[8]) is not int or k[8]<0):
        raise ValueError("wrong minute")
    quote, buy, qty, taker = (observed_number(k[i]) for i in (7,10,5,9))
    if (None in (quote,buy,qty,taker) or not 0<=buy<=quote or not 0<=taker<=qty
            or bool(qty)!=bool(quote) or bool(k[8])!=bool(qty)):
        raise ValueError("wrong trade volumes")
    return (k[8], quote, buy, qty, taker)


def _pages(c, market, first, last, cutoff):
    # IDs, payloads and published timestamps are immutable. Freeze the upper ID, release
    # each short SQLite read before decompressing, and bound both bytes and time.
    deadline = time.monotonic()+3
    budget = 16*1024*1024
    while first <= last:
        # Force a rowid range. A market/last_ms index can scan and sort the
        # whole market at every page as the journal grows.
        chunk = c.execute(f"SELECT id,{FIELDS},source,received,ready FROM blocks NOT INDEXED "
                          "WHERE market=? AND id BETWEEN ? AND ? ORDER BY id LIMIT 64",
                          (market, first, last)).fetchall()
        if not chunk or time.monotonic() > deadline:
            raise ValueError("minute read incomplete")
        for row in chunk:
            budget -= len(row[6])
            if (budget < 0 or row[-1] is None or row[-1] > cutoff or row[-2] > cutoff
                    or row[-1] < row[-2] or time.monotonic() > deadline):
                raise ValueError("unpublished or over budget")
            yield row
        first = chunk[-1][0]+1


def verify_minute(tape, market, end, cutoff, kline, *, evidence=False):
    if end%MINUTE or end>cutoff:
        raise ValueError("open minute")
    expected=reference(kline,end)
    # Reading from the first block ending before the window proves the left edge,
    # even when a whole minute lies in one later block. Never infer a zero.
    c=tape.conn
    start=end-MINUTE
    anchor=c.execute("SELECT id FROM blocks WHERE market=? AND last_ms<? AND received<=? "
                     "AND ready<=? ORDER BY last_ms DESC,id DESC LIMIT 1",
                     (market,start,cutoff,cutoff)).fetchone()
    right=c.execute("SELECT id FROM blocks WHERE market=? AND last_ms>=? AND received<=? "
                    "AND ready<=? ORDER BY last_ms,id LIMIT 1",
                    (market,end,cutoff,cutoff)).fetchone()
    if not right:
        return None
    rows=_pages(c,market,anchor[0] if anchor else 0,right[0],cutoff)
    previous=last_stamp=left=None
    digest=hashlib.sha256()
    sources=set()
    max_ready=0
    skips=count=0
    cost=buy=volume=taker=Decimal(0)
    for block in rows:
        row=block[1:8]
        digest.update(row[-1].encode("ascii"))
        sources.add(block[-3])
        max_ready=max(max_ready,block[-1])
        for ident,stamp,p,q,_,maker,_ in replay_block(row):
            if last_stamp is not None and (stamp<last_stamp or ident<=previous):
                raise ValueError("cross block sequence")
            last_stamp=stamp
            if stamp<start:
                previous=left=ident
                continue
            if previous is None or stamp>cutoff:
                return None
            if ident<=previous or type(maker) is not bool:
                raise ValueError("bad boundary")
            skips+=ident-previous-1
            if stamp>=end:
                actual=(count,cost,buy,volume,taker)
                state="different" if expected!=actual else "jump_equal" if skips else "matched"
                result=dict(end=end, state=state, count=count, expected=expected[0], skipped=skips,
                            received_by=cutoff, differences=[str(a-b) for a,b in zip(actual,expected)])
                if evidence:
                    result.update(left=left, right=ident, digest=digest.hexdigest(),
                                  sources=sorted(sources), max_ready=max_ready)
                return result
            previous=ident
            n=Decimal(q)
            cost+=Decimal(p)*n
            volume+=n
            if not maker:
                buy+=Decimal(p)*n
                taker+=n
            count+=1
    return None


def check_pages(path, market, end, cutoff, klines, evidence=False):
    records=[]
    with closing(Tape(path,True)) as tape:
        tape.conn.execute("PRAGMA busy_timeout=100")
        for i,k in enumerate(klines):
            t=end-(len(klines)-1-i)*MINUTE
            try:
                result=verify_minute(tape,market,t,cutoff,k,evidence=evidence)
            except (ValueError,ArithmeticError,TypeError,IndexError,KeyError,zlib.error):
                result=dict(end=t,state="invalid",received_by=cutoff)
            if result is not None:
                records.append(result)
    return records


async def inspect_page(db,market,end,cutoff,pages,guard,review):
    """Hand off the independent minute input before touching the optional tape."""
    guard(end)
    valid_page=isinstance(pages,list) and len(pages)==4
    batch=review.offer(market,"bar",end,cutoff,pages if valid_page else [None]*4) if review else None
    if not valid_page:
        raise ValueError("minute coverage")
    failure="boundary"
    if not (db.directory/"trades.sqlite").is_file():
        failure="no_tape"
        found=[]
    else:
        try:
            found=await asyncio.to_thread(check_pages,db.directory,market,end,cutoff,pages,True)
        except (OSError,sqlite3.Error):
            found=[]
            failure="unavailable"
    guard(end)
    if now_ms()<cutoff:
        raise ValueError("clock moved")
    if review:
        by_end={r["end"]:r for r in found}
        checks=[by_end.get(t,dict(end=t,state=failure)) for t in range(end-3*MINUTE,end+1,MINUTE)]
        review.offer(market,"check",end,now_ms(),checks,parent=batch)
    # The old 60-minute status remains small; full proofs live only in the review DB.
    return [{k:v for k,v in r.items() if k not in ("left","right","digest","sources","max_ready")}
            for r in found]


def minute_horizon(status, now):
    # A process may have started with a fast clock. Only a newly authenticated
    # clock sample from that exact run can re-anchor the minute reader after a step back.
    clock = status.get("clock",{})
    started = status.get("run",{}).get("start")
    if (started is not None and clock.get("start") == started
            and clock.get("wall",started) < started and clock.get("state") == "ok"):
        status = dict(status,clock=dict(clock,start=clock["wall"]),run={"start":clock["wall"]})
    return closed_horizon(status,now)


def quota_pause(status, market, now):
    """Only suppress extra verification retries. Never synthesize a valid check or change its evidence."""
    run=status.get("run") or {}
    lane=status.get("ticks_"+market) or {}
    if not isinstance(run,dict) or not isinstance(lane,dict):
        return False
    start,at=run.get("start"),lane.get("at")
    return (run.get("state")=="active" and lane.get("state") in ("reserve","full")
            and type(start) is int and type(at) is int and type(now) is int
            and 0<start<=at<=now and now-at<=75000)


def next_check(end, now, valid):
    # Missing boundaries must not push the next candle's first request past T+15s.
    wait = (end+MINUTE+6500-now)/1000
    return 15 if not valid and wait > 20 else max(.5, wait)


async def monitor(db,market,guard,review=None):
    key="verified_"+market
    async with Public() as api:
        api.candle_guard=guard
        while True:
            status=db.status()
            horizon=minute_horizon(status,now_ms())
            if horizon is None:
                await asyncio.sleep(3)
                continue
            # A real print in the next minute is required to prove the right edge.
            end=(horizon-3500)//MINUTE*MINUTE
            old={x["end"]:x for x in status.get(key,{}).get("minutes",[])
                 if end-60*MINUTE<x["end"]<=end}
            pages=await api.get(market,"klines",interval="1m",startTime=end-4*MINUTE,
                                endTime=end-1,limit=4)
            cutoff=now_ms()
            found=await inspect_page(db,market,end,cutoff,pages,guard,review)
            for row in found:
                t=row["end"]
                if row["state"]=="different" and old.get(t,{}).get("state")!="different":
                    db.issue(key,"candle_mismatch")
                # Never replace a confirmed discrepancy with a transient invalid response.
                if row["state"]!="invalid" or old.get(t,{}).get("state")!="different":
                    old[t]=row
            db.put_status(key,{"minutes":[old[t] for t in sorted(old)]})
            valid=(end in old and old[end]["state"]!="invalid") or not (db.directory/"trades.sqlite").is_file()
            now=now_ms()
            paused=not valid and quota_pause(db.status(),market,now)
            await asyncio.sleep(next_check(end,now,valid or paused))


def summary(statuses,market,end,cutoff):
    evidence=statuses.get("verified_"+market,{})
    if evidence.get("at",cutoff+1)>cutoff:
        return None
    items=[row for row in evidence.get("minutes",[]) if end-60*MINUTE<row["end"]<=end
           and row["received_by"]<=cutoff]
    return dict(latest=next((row for row in items if row["end"]==end),None),
                **coverage(items))


def coverage(items):
    """Measure deficits separately per minute. Excess prints must not offset losses."""
    valid = [r for r in items if r["state"] in ("matched", "different", "jump_equal")]
    peak = [r for r in valid if r["expected"] >= 10000]
    expected = sum(r["expected"] for r in valid)
    missing = sum(max(0, r["expected"]-r["count"]) for r in valid)
    extra = sum(max(0, r["count"]-r["expected"]) for r in valid)
    return dict(checked=len(valid), invalid=len(items)-len(valid),
                different=sum(r["state"]=="different" for r in valid),
                jump_equal=sum(r["state"]=="jump_equal" for r in valid),
                expected=expected if valid else None, missing=missing if valid else None,
                extra=extra if valid else None,
                fraction=(expected-missing)/expected if expected else None,
                peak=len(peak), peak_different=sum(r["state"]=="different" for r in peak),
                peak_missing=sum(max(0, r["expected"]-r["count"]) for r in peak) if peak else None)
