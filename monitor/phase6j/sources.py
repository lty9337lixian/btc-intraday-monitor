"""One explicit import of public daily files. Replay never reaches a network."""
import argparse
import asyncio
from datetime import datetime,timezone
import ssl
import aiohttp
import certifi
from . import base as b,baseline
from .base import ensure
from ..phase6f import archives as src

MODEL="5c3854d60034c9d5799baa25b40f2426bc9c1762f2e29d4f1445a7d58d6b9423"
BRANCH={"trades":"trades/BTCUSDT/","1m":"klines/BTCUSDT/1m/"}
DIR=b.DATA/"days"
INDEX=b.DOC/"J1_inputs.json"


def guard():
    b.guard()
    ensure(DIR.is_dir() and DIR.resolve()==DIR,"day folder")
    b.locked(b.DOC/"J1_models.json",MODEL,16384)


def paths(day,k):
    ensure(day in b.DAYS and k in BRANCH,"wrong date/market")
    name=f"BTCUSDT-{k}-{day}.zip"
    z=DIR/name
    return z,z.with_suffix(".zip.CHECKSUM"),(256*1024**2 if k=="trades" else 524288)


def read(day,k,pins=None):
    z,p,limit=paths(day,k)
    proof=src.contents(p,512)
    raw=src.contents(z,limit)
    pair=[src.verify(raw,proof,z.name),b.stamp(proof)]
    ensure(pins is None or pair==pins,"different input")
    return raw,proof,pair


def inventory():
    names={f for d in b.DAYS for k in BRANCH for f in paths(d,k)[:2]}
    ensure(set(DIR.iterdir())==names,"partial or extra sources")
    return {str(d):{k:read(d,k)[2] for k in BRANCH} for d in b.DAYS}


async def acquire():
    guard()
    ensure(not INDEX.exists() and not INDEX.is_symlink(),"sealed inputs")
    baseline.run()
    ctx=ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=185,sock_connect=15,sock_read=35)) as session:
        async def fetch(day,k):
            ensure(day<datetime.now(timezone.utc).date(),"unclosed")
            z,p,limit=paths(day,k)
            ensure(not z.is_symlink() and not p.is_symlink(),"linked input")
            if not z.exists():
                url="https://data.binance.vision/data/futures/um/daily/"+BRANCH[k]+z.name
                proof=src.contents(p,512) if p.exists() else await src.download(session,ctx,url+".CHECKSUM",512)
                raw=await src.download(session,ctx,url,limit)
                src.verify(raw,proof,z.name)
                b.deliver({p:proof,z:raw},True)
            read(day,k)
            print(day,k,z.stat().st_size,flush=True)
        async def take(days):
            for d in days:
                for k in BRANCH:
                    for i in range(3):
                        try:
                            await fetch(d,k)
                            break
                        except (TimeoutError,aiohttp.ClientError) as e:
                            print(d,k,type(e).__name__,flush=True)
                            if i==2:
                                raise
                            await asyncio.sleep(1+i)
        await asyncio.gather(take(b.DAYS[::2]),take(b.DAYS[1::2]))
    payload=b.encoded(inventory())
    b.deliver({INDEX:payload},True)
    print("inputs",b.stamp(payload))


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--import-public",required=True,action="store_true")
    p.parse_args()
    asyncio.run(acquire())
