"""Temporary two-market rehearsal. No socket or external dependencies beyond installed code."""
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from aiohttp import WSMsgType
from monitor.feed import now_ms
from monitor.peak_check import NoRepair
from monitor.publication import tape_proof
from monitor.quality import check_pages
from monitor.raw_trades import Lane, replay_pressure, QUEUE_LIMIT
from monitor.review_detail import Budget, read_detail
from monitor.storage import DB
from monitor.tape import FIELDS, MARKETS, Writer, Tape, replay_block
from tests.replay_foundation_samples import load, seed

M=60000


async def until(t):
    remaining=t-now_ms()
    if remaining>0:
        await asyncio.sleep(remaining/1000)


def sequence_digest(data):
    h=sha256()
    for row in data:
        h.update((json.dumps(row,separators=(",",":"))+"\n").encode())
    return h.hexdigest()


class Feed(NoRepair):
    """A retained socket buffer. A stall here never synthesizes a repair or a new print."""
    def __init__(self,x,m,end):
        original=x["card"][1]
        self.kline=next(json.loads(r[-1])["rows"][-1] for r in x["evidence"]
                        if r[1]==m+"_bar" and r[3]==original)
        self.kline[0],self.kline[6]=end-M,end-1
        self.market=m
        self.break_at=end-35000 if m=="perp" else None
        self.index=self.high=self.latency=self.connected=0
        items=[]
        for _,market,lo,hi,left,right,n,_,_,_,digest,blob in sorted(x["blocks"]):
            if m!=market:
                continue
            for row in replay_block((lo,hi,left,right,n,blob,digest)):
                row[1]+=end-original
                items.append(row)
        left=max(i for i,r in enumerate(items) if r[1]<end-M)
        right=next(i for i,r in enumerate(items) if r[1]>=end)
        items=items[left:right+1]
        self.expected=sequence_digest(items)
        self.first,self.last=items[0][0],items[-1][0]
        self.frames=[]
        for k,ts,p,q,quote,maker,rpi in items:
            assert quote is None
            ev=dict(e="trade",s="BTCUSDT",E=ts,T=ts,t=k,p=p,q=q,m=maker)
            if m=="perp":
                ev["X"]="MARKET"
            if rpi is not None:
                ev["isRPITrade"]=rpi
            self.frames.append((ts,json.dumps(ev,separators=(",",":"))))

    @asynccontextmanager
    async def socket(self,name):
        assert name=="ticks_"+self.market
        self.connected+=1
        yield self

    async def receive(self,timeout):
        self.high=max(self.high,self.lane.live.qsize())
        if self.index==len(self.frames):
            await asyncio.sleep(timeout)
            raise TimeoutError()
        ts,raw=self.frames[self.index]
        await until(ts)
        if self.break_at and ts>=self.break_at:
            self.break_at=None
            raise ConnectionError("intentional one-second test interruption")
        self.latency=max(self.latency,now_ms()-ts)
        self.index+=1
        return SimpleNamespace(type=WSMsgType.TEXT,data=raw)


async def views(path,old,end):
    counts=Counter()
    for offset in range(2,61,2):
        await until(end-M+offset*1000)
        budget=Budget(live_probe=replay_pressure)
        result=await asyncio.to_thread(read_detail,path,old["card"][1],now_ms(),budget)
        data=result["markets"]["perp"]
        if data["reason"]=="busy":
            assert result["peak"] is None and data["bins"] is None
            counts["deferred"]+=1
        else:
            assert data["reason"] is None and result["peak"]==2
            counts["shown"]+=1
    return counts


async def exercise(path,db,pool,old,high):
    end=((now_ms()+6000)//M+2)*M
    streams={m:Feed(high,m,end) for m in MARKETS}
    print(json.dumps(dict(start=end-M,expected={m:len(s.frames) for m,s in streams.items()})),flush=True)
    await until(end-M-1500)
    assert now_ms()<end-M-600
    db.put_status("clock",{"state":"ok"})
    loop=asyncio.get_running_loop()
    w=await loop.run_in_executor(pool,Writer,path)
    tasks=[]
    try:
        for m,f in streams.items():
            f.lane=Lane(db,m,pool,w,f)
            tasks.append(asyncio.create_task(f.lane.run()))
        reader=asyncio.create_task(views(path,old,end))
        tasks.append(reader)
        await until(end+6500)
        for t in tasks[:-1]:
            if t.done():
                t.result()
                raise AssertionError("unexpected lane exit")
        cutoff=now_ms()
        prefix=tape_proof(path,cutoff)
        assert prefix and cutoff<end+15000
        audits=await asyncio.gather(*(asyncio.to_thread(check_pages,path,m,end,cutoff,
                                      [streams[m].kline],True,prefix) for m in MARKETS))
        elapsed=now_ms()-end
        assert elapsed<=15000
        result=dict(end=end,check_ms=elapsed,cutoff_ms=cutoff-end,last_commit_ms=prefix[1]-end,
                    reads=await reader,limit=QUEUE_LIMIT,markets={})
        with closing(Tape(path,True)) as tape:
            for m,checks in zip(MARKETS,audits,strict=True):
                f=streams[m]
                assert f.connected==(2 if m=="perp" else 1)
                assert f.index==len(f.frames) and not f.lane.rejected
                assert len(checks)==1
                proof=checks[0]
                assert proof["state"]==("matched" if m=="spot" else "jump_equal")
                assert proof["count"]==len(f.frames)-2 and proof["tape_v1"]==prefix
                blocks=tape.conn.execute("SELECT "+FIELDS+" FROM blocks WHERE market=? AND "
                                         "last_id>=? ORDER BY id",(m,f.first))
                digest=sequence_digest(r for block in blocks for r in replay_block(block))
                assert digest==f.expected
                result["markets"][m]=dict(frames=f.index,high=f.high,lag_ms=f.latency,
                           rejected=f.lane.rejected,connections=f.connected,sha256=digest,
                           status=proof["state"],count=proof["count"],skipped=proof["skipped"])
        print(json.dumps(result),flush=True)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        await loop.run_in_executor(pool,w.close)


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("verification disabled")
    old,high=load()
    with TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=1) as pool:
        path=Path(tmp)
        seed(path,old)
        with closing(DB(path)) as db:
            asyncio.run(exercise(path,db,pool,old,high))
