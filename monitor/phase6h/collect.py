"""One finite 6H-1 trial. No restart, server connection, persistent jobs or upload."""
import argparse
import asyncio
import gzip
import os
import ssl
from datetime import datetime, timezone
import aiohttp
import certifi

from .base import DATA, H1, LEGACY, legacy, ensure, publish, encoded
from ..phase6g import capture
from ..phase6f.archives import ORIGIN, download, verify, contents

START = int(datetime(2026,12,26,13,tzinfo=timezone.utc).timestamp()*1000)
SLOTS = 6
PLAN = dict(version="6H-1-v1",protocol=H1,legacy=LEGACY,count=SLOTS,seconds=90,symbol="BTCUSDT")
FOLDER = DATA/"session"
NAME = "BTCUSDT-trades-2026-12-13.zip"
ZIP = DATA/NAME
PROOF = DATA/(NAME+".CHECKSUM")


def setup():
    legacy()
    capture.guard()
    ensure(capture.RUN["seconds"]==90 and capture.SYMBOL=="BTCUSDT","collection policy")
    ensure(DATA.resolve()==DATA and DATA.is_dir(),"research root")
    return ssl.create_default_context(cafile=certifi.where())


async def run():
    ctx = setup()
    start = capture.now_ms()
    ensure(START<=start<START+3600000 and FOLDER.resolve()==FOLDER,"locked time or path")
    FOLDER.mkdir(mode=0o700)
    publish(FOLDER/"plan",encoded(dict(PLAN,created=start)))
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=12)) as session:
        for i in range(SLOTS):
            with (FOLDER/f"{i}.jsonl.gz").open("xb") as dest:
                with gzip.GzipFile(fileobj=dest,mode="wb",compresslevel=2,mtime=0) as g:
                    size = 0
                    def write(key,data):
                        nonlocal size
                        row = encoded([capture.now_ms(),key,data])
                        size += len(row)
                        ensure(size<=capture.MAX or key=="end","frame budget")
                        g.write(row)
                    write("attempt",i)
                    try:
                        async with asyncio.timeout(116):
                            await capture.collect_segment(session,ctx,write)
                    except Exception as exc:
                        status = capture.failure(exc)
                    else:
                        status = "ok"
                    write("end",status)
                dest.flush()
                os.fsync(dest.fileno())
            print("segment",i,status,size,flush=True)


async def archive():
    ctx = setup()
    url = ORIGIN+"futures/um/daily/trades/BTCUSDT/"+NAME
    limit = 96*1024*1024
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=150)) as session:
        proof = contents(PROOF,512) if PROOF.exists() else await download(session,ctx,url+".CHECKSUM",512)
        raw = contents(ZIP,limit) if ZIP.exists() else await download(session,ctx,url,limit)
        digest = verify(raw,proof,NAME)
        for p,x in ((PROOF,proof),(ZIP,raw)):
            if not p.exists():
                publish(p,x)
        print("public daily archive",len(raw),digest)


if __name__=="__main__":
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("action",choices=["session","archive"])
    a = p.parse_args()
    asyncio.run(run() if a.action=="session" else archive())
