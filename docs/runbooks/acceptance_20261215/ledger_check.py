"""Read immutable published blocks in short batches. Emit per-minute aggregates only."""
from contextlib import closing
from decimal import Decimal, getcontext
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
import time
import zlib

M = 60000
getcontext().prec = 80


def rows(c, market, start, stop, at):
    lhs = c.execute("SELECT id FROM blocks WHERE market=? AND last_ms<? "
                    "AND received<=? AND ready<=? ORDER BY last_ms DESC,id DESC LIMIT 1",
                    (market,start,at,at)).fetchone()
    rhs = c.execute("SELECT id FROM blocks WHERE market=? AND last_ms>=? "
                    "AND received<=? AND ready<=? ORDER BY last_ms,id LIMIT 1",
                    (market,stop,at,at)).fetchone()
    if not lhs or not rhs:
        raise ValueError("missing audit boundary")
    cursor, upper = lhs[0], rhs[0]
    while cursor <= upper:
        part = c.execute("SELECT id,first_id,last_id,first_ms,last_ms,n,received,ready,source,"
                         "digest,body FROM blocks NOT INDEXED WHERE market=? AND id BETWEEN ? AND ? "
                         "ORDER BY id LIMIT 32",(market,cursor,upper)).fetchall()
        if not part:
            raise ValueError("missing block")
        cursor=part[-1][0]+1
        for key,lo,hi,a,b,n,arrive,ready,source,digest,raw in part:
            if not (all(type(i) is int and i>0 for i in (key,lo,hi,a,b,n,arrive,ready))
                    and arrive<=ready<=at and n<=1000 and sha256(raw).hexdigest()==digest):
                raise ValueError("bad block integrity")
            unpack=zlib.decompressobj()
            payload=unpack.decompress(raw,256*1024)
            if not unpack.eof or unpack.unused_data:
                raise ValueError("oversize block")
            fills=json.loads(payload)
            if len(fills)!=n or fills[0][:2]!=[lo,a] or fills[-1][:2]!=[hi,b]:
                raise ValueError("bad metadata")
            # Validate the entire right anchor block even though roll stops at its first edge.
            prev_id=prev_ts=0
            for trade in fills:
                ident,stamp,px,qty,_,maker,rpi=trade
                if (type(ident) is not int or type(stamp) is not int or type(maker) is not bool
                        or (rpi is not None and type(rpi) is not bool)
                        or not (prev_id<ident and 0<stamp<=min(at,arrive+1000) and prev_ts<=stamp)
                        or any(not isinstance(k,str) or len(k)>28 or not k.isascii()
                               or k.count(".")>1 or not all(p.isdecimal() for p in k.split("."))
                               for k in (px,qty))):
                    raise ValueError("invalid block interior")
                prev_id,prev_ts=ident,stamp
            for trade in fills:
                yield trade,ready,key,digest,source
        time.sleep(.007)


def roll(c, market, start, stop, at):
    stream=rows(c,market,start,stop,at)
    prior=last_time=None
    reached=start
    count=0
    q=buy=v=buy_v=Decimal(0)
    o=h=l=close=None
    skipped=0
    left=None
    first_id=None
    blocks={}
    record=None
    for (ident,stamp,px,qty,_,maker,_),ready,key,digest,source in stream:
        if (type(ident) is not int or type(stamp) is not int or type(maker) is not bool
                or (prior is not None and (ident<=prior or stamp<last_time))):
            raise ValueError("bad sequence")
        if stamp<start:
            prior,left,last_time=ident,ident,stamp
            record=(key,digest,ready)
            continue
        if prior is None:
            raise ValueError("missing left trade")
        blocks[record[0]]=record[1:]
        blocks[key]=(digest,ready)
        while reached<stop and stamp>=reached+M:
            gaps=skipped+ident-prior-1
            yield dict(market=market, start=reached, count=count, qty=str(v), quote=str(q),
                       buy=str(buy), buy_qty=str(buy_v), skipped=gaps, left=left, right=ident,
                       first_id=first_id,last_id=prior if count else None,
                       ohlc=[str(x) for x in (o,h,l,close)] if count else None,
                       published=max(t for _,t in blocks.values()),
                       block_hash=sha256("".join(d for d,_ in blocks.values()).encode()).hexdigest())
            reached+=M
            left=prior
            first_id=None
            count=skipped=0
            q=buy=v=buy_v=Decimal(0)
            o=h=l=close=None
            blocks={record[0]:record[1:],key:(digest,ready)}
        if reached>=stop:
            return
        price,amount=Decimal(px),Decimal(qty)
        if not price.is_finite() or not amount.is_finite() or min(price,amount)<=0:
            raise ValueError("bad number")
        if not count:
            o=h=l=price
            first_id=ident
        h,l,close=max(h,price),min(l,price),price
        cost=price*amount
        count+=1
        v+=amount
        q+=cost
        if not maker:
            buy+=cost
            buy_v+=amount
        skipped+=ident-prior-1
        prior,last_time,record=ident,stamp,(key,digest,ready)
    raise ValueError("unclosed minute")


def sequence(data, start, stop):
    h=sha256()
    count=0
    first=last=prior=None
    for k,ms,p,q,buyer_maker in data:
        if not start<=ms<stop:
            continue
        if (last is not None and (k<=last or ms<prior)) or type(buyer_maker) is not bool:
            raise ValueError("bad order or side")
        price,size=Decimal(p),Decimal(q)
        if not (price.is_finite() and size.is_finite() and min(price,size)>0):
            raise ValueError("invalid price or size")
        h.update(f"{k},{ms},{price.normalize():f},{size.normalize():f},{int(buyer_maker)}\n".encode())
        if not count:
            first=k
        count+=1
        last,prior=k,ms
    if not count:
        raise ValueError("empty day comparison")
    return dict(start=start,stop=stop,count=count,first=first,last=last,sha256=h.hexdigest())


if __name__=="__main__":
    root=Path(sys.argv[1]).resolve()
    start,stop=map(int,sys.argv[2:4])
    at=time.time_ns()//1000000
    if not (0<start<stop<=at-15000 and start%M==stop%M==0 and stop-start<=3*1440*M):
        raise ValueError("expected a closed window")
    with closing(sqlite3.connect((root/'trades.sqlite').as_uri()+'?mode=ro',uri=True,timeout=.3)) as c:
        c.execute("PRAGMA query_only=ON")
        if sys.argv[4:]==["1"]:
            stream=( (x[0],x[1],x[2],x[3],x[5]) for x,*_ in rows(c,"spot",start,stop,at))
            print(json.dumps(sequence(stream,start,stop)))
            sys.exit(0)
        for m in ("spot","perp"):
            for line in roll(c,m,start,stop,at):
                print(json.dumps(line,separators=(',',':')))
