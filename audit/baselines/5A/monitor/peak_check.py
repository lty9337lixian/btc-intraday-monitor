"""Replay a sealed UTC minute through the bounded push queue, using an independent K-line."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from .backfill import day_lines, day_start
from .feed import Public, now_ms
from .market import MINUTE
from .quality import verify_minute
from .raw_trades import Lane, QUEUE_LIMIT
from .storage import DB
from .tape import Tape, Writer, replay_block, FIELDS


def event(row, market):
    key,ms,fields = row
    payload = dict(e="trade", s="BTCUSDT", t=key, E=ms, T=ms, p=fields[1].decode(),
                   q=fields[2].decode(), m=fields[5].lower()==b"true")
    if market=="perp":
        payload["X"]="MARKET"
    return json.dumps(payload,separators=(",",":"))


def sample(path, market, day, digest, start):
    if not day_start(day)<start<day_start(day)+86400000-MINUTE or start%MINUTE:
        raise ValueError("choose an interior UTC minute")
    before = after = None
    selected = []
    for row in day_lines(path,market,day,digest):
        if row[1]<start:
            before = row
        elif row[1]<start+MINUTE:
            selected.append(event(row,market))
        elif not after:
            after = row
    if not (before and after and selected):
        raise ValueError("missing replay boundary")
    return [event(before,market),*selected,event(after,market)]


class NoRepair:
    async def get(self,*args,**kwargs):
        # Historical replay must never repair gaps using the current public feed.
        raise TimeoutError("replay")


async def replay(frames,market,kline):
    """Push faster than wall time, including both boundary trades. Use an isolated DB."""
    target = json.loads(frames[-1])["t"]
    with TemporaryDirectory() as folder, ThreadPoolExecutor(max_workers=1) as pool:
        path = Path(folder)
        with closing(DB(path)) as db:
            db.put_status("clock",{"state":"ok"})
            loop = asyncio.get_running_loop()
            writer = await loop.run_in_executor(pool,Writer,path)
            lane = Lane(db,market,pool,writer,NoRepair())
            q = asyncio.Queue(maxsize=QUEUE_LIMIT)
            consumer = asyncio.create_task(lane.consume(q))
            start = time.monotonic()
            high = 0
            try:
                async with asyncio.timeout(60):
                    for frame in frames:
                        await q.put((frame,now_ms()))
                        high = max(high,q.qsize())
                    while db.status().get(lane.name,{}).get("id")!=target:
                        if consumer.done():
                            consumer.result()
                        await asyncio.sleep(.01)
            finally:
                consumer.cancel()
                await asyncio.gather(consumer,return_exceptions=True)
                await loop.run_in_executor(pool,writer.close)
            elapsed = time.monotonic()-start
            with closing(Tape(path,True)) as tape:
                audit = verify_minute(tape,market,kline[6]+1,now_ms(),kline)
                rows = tape.conn.execute(f"SELECT {FIELDS} FROM blocks WHERE market=? ORDER BY id",(market,))
                stored = (r for block in rows for r in replay_block(block))
                for frame in frames:
                    r = next(stored)
                    msg = json.loads(frame)
                    if (r[0],r[1],Decimal(r[2]),Decimal(r[3]),r[5]) != (
                            msg["t"],msg["T"],Decimal(msg["p"]),Decimal(msg["q"]),msg["m"]):
                        raise ValueError("replayed trade changed")
                if (next(stored,None) is not None or lane.rejected or not audit
                        or audit["state"] not in ("matched","jump_equal")):
                    raise ValueError("incomplete peak replay")
            return dict(market=market, frames=len(frames), max_queue=high, seconds=round(elapsed,3),
                        rejected=lane.rejected, **audit)


async def run(args):
    frames = sample(args.archive,args.market,args.day,args.sha256,args.start)
    async with Public() as api:
        bars = await api.get(args.market,"klines",interval="1m",limit=1,startTime=args.start,
                             endTime=args.start+MINUTE-1)
    if len(bars)!=1 or bars[0][0]!=args.start:
        raise ValueError("wrong official minute")
    result = await replay(frames,args.market,bars[0])
    print(json.dumps(dict(day=args.day.isoformat(),archive_sha256=args.sha256,**result)))


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--archive",type=Path,required=True)
    cli.add_argument("--day",type=date.fromisoformat,required=True)
    cli.add_argument("--market",choices=("spot","perp"),required=True)
    cli.add_argument("--start",type=int,required=True,help="UTC minute start in epoch milliseconds")
    cli.add_argument("--sha256",required=True)
    asyncio.run(run(cli.parse_args()))
