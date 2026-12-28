"""Time-limited local recording of public BTCUSDT USD-M depth for shadow replay.
The optional calibration queries are at fixed times, never evidence of natural demand.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import resource
import time
from hashlib import sha256

from monitor.feed import Public, HOST, SYMBOL, now_ms
from monitor.offline_archive import home, require

MAX_BYTES=48*1024**2
VERSION="btc-depth-timing-v1"


def mono():
    return time.monotonic_ns()//1_000_000


class Log:
    def __init__(self,fp):
        self.fp=fp
        self.hash=sha256()
        self.size=0
        self.lines=0

    def push(self,kind,**values):
        x=dict(i=self.lines,m=mono(),wall=now_ms(),kind=kind,**values)
        line=(json.dumps(x,separators=(",",":"),allow_nan=False)+"\n").encode()
        self.size+=len(line)
        require(len(line)<=1024**2 and self.size<=MAX_BYTES,"trace limit")
        self.fp.write(line)
        self.hash.update(line)
        self.lines+=1
        return x


def single_attempt(client):
    # Only the trial's private session. Refuse unfamiliar transports.
    session=client.session
    require(type(getattr(session,"_retry_connection",None)) is bool,"unknown retry policy")
    session._retry_connection=False
    require(session._retry_connection is False,"cannot disable transport retry")


async def read_public(client,endpoint,**params):
    # No automatic retries or redirects. A rate limit ends the experiment.
    require(client.session._retry_connection is False,"unexpected automatic retry")
    require(endpoint in {"time","depth"},"unsupported endpoint")
    async with client.session.get(HOST["perp"]+endpoint,params=params,proxy=client.proxy,
                                  allow_redirects=False) as response:
        require(response.status==200,"HTTP "+str(response.status))
        raw=bytearray()
        async for chunk in response.content.iter_chunked(65536):
            raw.extend(chunk)
            require(len(raw)<=1024**2,"response size")
        require(1<=len(raw)<=1024**2,"response size")
        return json.loads(raw)


async def clock(client,log):
    before=log.push("clock_start")
    result=await read_public(client,"time")
    after=log.push("clock",server=result["serverTime"])
    elapsed=after["m"]-before["m"]
    require(0<=elapsed<1500 and abs(after["wall"]-before["wall"]-elapsed)<100
            and abs(result["serverTime"]-(before["wall"]+after["wall"])//2)+elapsed//2<950,
            "clock not verified")


async def record(log,seconds):
    require(type(seconds) is int and 12<=seconds<=180,"choose 12..180 seconds")
    started=time.process_time_ns()
    log.push("begin",version=VERSION,symbol=SYMBOL,seconds=seconds,mode="calibration")
    async with asyncio.timeout(seconds+18), Public() as client:
        single_attempt(client)
        await clock(client,log)
        async with client.socket("book") as sock:
            first=await sock.receive_json(timeout=4)
            require(first.get("s")==SYMBOL,"market")
            begin=log.push("update",payload=first)["m"]
            stop=begin+seconds*1000
            async def receive():
                while True:
                    msg=await sock.receive_json(timeout=3)
                    require(msg.get("s")==SYMBOL,"market")
                    log.push("update",payload=msg)
            async def fetch():
                for j,offset in enumerate((0,4000,65000,126000)):
                    if offset>seconds*1000-4000:
                        break
                    when=begin+offset if j<2 else max(begin+offset,last+60000)
                    await asyncio.sleep(max(0,(when-mono())/1000))
                    if mono()+2500>=stop:
                        break
                    last=log.push("request",ticket=j)["m"]
                    async with asyncio.timeout(2):
                        value=await read_public(client,"depth",symbol=SYMBOL,limit=1000)
                    log.push("response",ticket=j,payload=value)
                await asyncio.sleep(max(0,(stop-mono())/1000))
            reader,requests=[asyncio.create_task(coro()) for coro in (receive,fetch)]
            try:
                done,_=await asyncio.wait([reader,requests],return_when=asyncio.FIRST_COMPLETED)
                if reader in done:
                    reader.result()
                    raise RuntimeError("disconnected")
                requests.result()
            finally:
                for task in (reader,requests):
                    task.cancel()
                await asyncio.gather(reader,requests,return_exceptions=True)
        await clock(client,log)
    log.push("end",cpu_ms=(time.process_time_ns()-started)//1_000_000,
             rss_native=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory",type=Path)
    cli.add_argument("--seconds",type=int,default=135)
    args=cli.parse_args()
    root=home(args.directory)
    require(not root.stat().st_mode&0o077,"private trace folder only")
    path=root/"depth.jsonl"
    with path.open("xb") as fp:
        log=Log(fp)
        asyncio.run(record(log,args.seconds))
        fp.flush()
        os.fsync(fp.fileno())
    print(json.dumps(dict(sha256=log.hash.hexdigest(),size=log.size,records=log.lines)))


if __name__=="__main__":
    main()
