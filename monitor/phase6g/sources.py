"""Pin official, read-only same-day files. Keep existing daily trades in place."""
import asyncio
from datetime import date
import ssl
import aiohttp
import certifi

from ..phase6f.archives import ORIGIN, download, verify
from .base import OLD, DATA, DOC, ensure, locked, publish, sha256, check
from .capture import guard, RUN


def days():
    for n in range(14,21):
        d = date(2026,12,n)
        first = "labs_20261220" if n<=18 else "phase5d_20261224"
        yield d,OLD/"runtime"/first/"days"/f"BTCUSDT-trades-{d}.zip"


async def acquire():
    guard()
    root = DATA/"seven"
    ensure(root.resolve()==root and not root.is_symlink(),"archive folder")
    root.mkdir(mode=0o700,exist_ok=True)
    ctx = ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=12)) as session:
        for d,tape in days():
            for key in ("trades","bookDepth"):
                name = f"BTCUSDT-{key}-{d}.zip"
                url = ORIGIN+"futures/um/daily/"+key+"/BTCUSDT/"+name
                z = tape if key=="trades" else root/name
                c = root/(name+".CHECKSUM")
                ensure(z.resolve()==z and c.resolve()==c,"linked files")
                if key=="trades":
                    ensure(z.is_file() and z.stat().st_size<100*1024*1024,"old public trades")
                proof = c.read_bytes() if c.exists() else await download(session,ctx,url+".CHECKSUM",512)
                raw = z.read_bytes() if z.exists() else await download(session,ctx,url,2097152)
                verify(raw,proof,name)
                if not c.exists():
                    publish(c,proof)
                if key!="trades" and not z.exists():
                    publish(z,raw)
            print(d,"ok",flush=True)


def source_index():
    root = DATA/"seven"
    files = []
    for d,tape in days():
        for z in (tape,root/f"BTCUSDT-bookDepth-{d}.zip"):
            proof = root/(z.name+".CHECKSUM")
            for path in (z,proof):
                ensure(path.resolve()==path and path.is_file() and path.stat().st_size<104857600,
                       "wrong input")
            code = verify(z.read_bytes(),proof.read_bytes(),z.name)
            files.extend([(code,z),(sha256(proof.read_bytes()).hexdigest(),proof)])
    for name in ("plan",*[str(i)+".jsonl.gz" for i in range(RUN["count"])]):
        path = DATA/"samples"/name
        ensure(path.resolve()==path and path.is_file() and path.stat().st_size<=64*1024*1024,"sample")
        files.append((sha256(path.read_bytes()).hexdigest(),path))
    return "".join(h+"  "+f.relative_to(OLD if f.is_relative_to(OLD) else DATA.parents[1]).as_posix()+"\n"
                   for h,f in files).encode()


if __name__=="__main__":
    import argparse
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--verify-and-add",action="store_true",required=True)
    p.parse_args()
    asyncio.run(acquire())
