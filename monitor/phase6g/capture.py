"""Bounded public BTCUSDT depth and individual trades. Does not connect to production."""
import asyncio
import gzip
import os
import ssl
import time
import aiohttp
import certifi
from ..feed import HOST, STREAMS, SYMBOL, proxy, now_ms
from .base import DATA, DOC, ensure, locked, encoded, publish, strict_json, baseline

PIN = "058998ab5deb062d3eaab1f71c556a645de39599c746e629e408733d6d891c89"
RUN = dict(version="6G-1",symbol=SYMBOL,protocol=PIN,count=4,seconds=90)
MAX = 48*1024*1024


def guard():
    locked(DOC/"G1_PROTOCOL.md",PIN,8192)
    baseline()


async def collect_segment(session,ctx,write):
    async with (session.ws_connect(STREAMS["book"],proxy=proxy(),ssl=ctx,heartbeat=25) as depth,
                session.ws_connect(STREAMS["ticks_perp"],proxy=proxy(),ssl=ctx,heartbeat=25) as tape):
        stop = time.monotonic()+RUN["seconds"]
        write("start",None)
        async def consume(ws,key):
            while (left:=stop-time.monotonic())>0:
                try:
                    item = await asyncio.wait_for(ws.receive(),left)
                except asyncio.TimeoutError:
                    ensure(time.monotonic()>=stop-0.01,"early timeout")
                    break
                ensure(item.type==aiohttp.WSMsgType.TEXT,"stream closed")
                write(key,strict_json(item.data))
        async def snapshot():
            await asyncio.sleep(1.2)
            async with session.get(HOST["perp"]+"depth",params=dict(symbol=SYMBOL,limit=1000),
                                   ssl=ctx,proxy=proxy(),allow_redirects=False) as r:
                ensure(r.status==200,"snapshot")
                body = bytearray()
                async for piece in r.content.iter_chunked(65536):
                    body.extend(piece)
                    ensure(len(body)<=512*1024,"snapshot size")
                write("snapshot",strict_json(body))
        async with asyncio.TaskGroup() as tg:
            tg.create_task(consume(depth,"depth"))
            tg.create_task(consume(tape,"trades"))
            tg.create_task(snapshot())


def failure(exc):
    if isinstance(exc,BaseExceptionGroup):
        return failure(exc.exceptions[0])
    if isinstance(exc,asyncio.TimeoutError):
        return "timeout"
    if isinstance(exc,aiohttp.ClientError) or str(exc)=="stream closed":
        return "disconnected"
    if str(exc) in ("snapshot","snapshot size","frame budget","early timeout"):
        return str(exc)
    return "capture_error"


async def capture():
    guard()
    d = DATA/"samples"
    ensure(d.resolve()==d and not d.is_symlink(),"location")
    d.mkdir(mode=0o700)
    publish(d/"plan",encoded(dict(RUN,created=now_ms())))
    ctx = ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=12)) as session:
        for i in range(RUN["count"]):
            path = d/(str(i)+".jsonl.gz")
            with path.open("xb") as dest:
                with gzip.GzipFile(fileobj=dest,mode="wb",compresslevel=2,mtime=0) as g:
                    size = 0
                    def write(key,data):
                        nonlocal size
                        row = encoded([now_ms(),key,data])
                        size += len(row)
                        ensure(size<=MAX or key=="end","frame budget")
                        g.write(row)
                    write("attempt",i)
                    try:
                        async with asyncio.timeout(116):
                            await collect_segment(session,ctx,write)
                    except Exception as exc:
                        status = failure(exc)
                    else:
                        status = "ok"
                    write("end",status)
                dest.flush()
                os.fsync(dest.fileno())
            print(i,status,size,flush=True)


if __name__=="__main__":
    import argparse
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--new",action="store_true",required=True)
    p.parse_args()
    asyncio.run(capture())
