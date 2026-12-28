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
from .publication import tape_proof
from .storage import observed_number
from .tape import FIELDS, Tape, replay_block, exclusion_bound, exclusion_conflict

_CURRENT = object()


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


def verify_minute(tape, market, end, cutoff, kline, *, evidence=False, decoder=None,
                  published=None, exclusions=_CURRENT):
    # An on-demand review may accumulate provisional bins during the same verified pass.
    # The collector and its evidence format keep the original replay path.
    decode = replay_block if decoder is None else decoder
    if end%MINUTE or end>cutoff:
        raise ValueError("open minute")
    expected=reference(kline,end)
    # Reading from the first block ending before the window proves the left edge,
    # even when a whole minute lies in one later block. Never infer a zero.
    c=tape.conn
    start=end-MINUTE
    if market=="perp" and exclusions is _CURRENT:
        exclusions=exclusion_bound(c,cutoff)
    if market=="perp" and published is not None and exclusions is None:
        raise ValueError("missing non-book evidence")
    # Old cards and isolated research retain their original evidence format.
    # For the recorder the upper block ID is witnessed after the ready COMMIT.
    upper = 2**63-1
    if published is not None:
        if (not isinstance(published,list) or len(published)!=2
                or any(type(n) is not int for n in published)
                or not 0 <= published[0] < 2**63 or not 0 <= published[1] <= cutoff):
            raise ValueError("invalid publication witness")
        upper = published[0]
        if upper:
            marker = c.execute("SELECT received,ready FROM blocks WHERE id=?",(upper,)).fetchone()
            if (not marker or any(type(n) is not int for n in marker)
                    or not 0 < marker[0] <= marker[1] <= published[1]):
                raise ValueError("missing or late publication block")
    anchor=c.execute("SELECT id FROM blocks WHERE market=? AND last_ms<? AND received<=? "
                     "AND ready<=? AND id<=? ORDER BY last_ms DESC,id DESC LIMIT 1",
                     (market,start,cutoff,cutoff,upper)).fetchone()
    right=c.execute("SELECT id FROM blocks WHERE market=? AND last_ms>=? AND received<=? "
                    "AND ready<=? AND id<=? ORDER BY last_ms,id LIMIT 1",
                    (market,end,cutoff,cutoff,upper)).fetchone()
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
        for ident,stamp,p,q,_,maker,_ in decode(row):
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
                if (market=="perp" and exclusions is not None and
                        exclusion_conflict(c,left,ident,cutoff,exclusions)):
                    state="excluded"
                result=dict(end=end, state=state, count=count, expected=expected[0], skipped=skips,
                            received_by=cutoff, differences=[str(a-b) for a,b in zip(actual,expected)])
                if evidence:
                    result.update(left=left, right=ident, digest=digest.hexdigest(),
                                  sources=sorted(sources), max_ready=max_ready)
                    if published is not None:
                        if max_ready > published[1]:
                            raise ValueError("publication clock")
                        result["tape_v1"] = published
                        if market=="perp":
                            result["exclusions_v1"] = exclusions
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


def check_pages(path, market, end, cutoff, klines, evidence=False, published=None):
    records=[]
    with closing(Tape(path,True)) as tape:
        tape.conn.execute("PRAGMA busy_timeout=100")
        for i,k in enumerate(klines):
            t=end-(len(klines)-1-i)*MINUTE
            try:
                result=verify_minute(tape,market,t,cutoff,k,evidence=evidence,published=published)
            except (ValueError,ArithmeticError,TypeError,IndexError,KeyError,zlib.error):
                result=dict(end=t,state="invalid",received_by=cutoff)
            if result is not None:
                records.append(result)
    return records


async def inspect_page(db,market,end,cutoff,pages,guard,review,*,live=False):
    """Hand off the independent minute input before touching the optional tape."""
    guard(end)
    valid_page=isinstance(pages,list) and len(pages)==4
    batch=review.offer(market,"bar",end,cutoff,pages if valid_page else [None]*4) if review else None
    if not valid_page:
        raise ValueError("minute coverage")
    failure="boundary"
    published=tape_proof(db.directory,cutoff) if live else None
    if not (db.directory/"trades.sqlite").is_file():
        failure="no_tape"
        found=[]
    elif live and published is None:
        failure="unavailable"
        found=[]
    else:
        try:
            found=await asyncio.to_thread(check_pages,db.directory,market,end,cutoff,pages,True,published)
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
    return [{k:v for k,v in r.items() if k not in ("left","right","digest","sources","max_ready","tape_v1","exclusions_v1")}
            for r in found]


def minute_horizon(status, now):
    # Use the same authenticated clock as candles, book and tape.
    return closed_horizon(status,now)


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
            found=await inspect_page(db,market,end,cutoff,pages,guard,review,live=True)
            for row in found:
                t=row["end"]
                if row["state"]=="different" and old.get(t,{}).get("state")!="different":
                    db.issue(key,"candle_mismatch")
                # Never replace a confirmed discrepancy with a transient invalid response.
                if row["state"]!="invalid" or old.get(t,{}).get("state")!="different":
                    old[t]=row
            db.put_status(key,{"minutes":[old[t] for t in sorted(old)]})
            valid=(end in old and old[end]["state"]!="invalid") or not (db.directory/"trades.sqlite").is_file()
            await asyncio.sleep(next_check(end,now_ms(),valid))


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
