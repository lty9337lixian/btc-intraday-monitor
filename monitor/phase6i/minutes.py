"""Minute OHLC and an optional fixed seven-file, foreground public import."""
import argparse
import asyncio
import csv
from decimal import Decimal as D
from io import BytesIO, TextIOWrapper
import ssl
from zipfile import ZipFile
from .base import DOC,DATA,DAYS,M,epoch,guard,deliver,ensure,stamp,locked,f
from ..phase6f import archives as src,market

FIRST=("53489db108a8e0567bc8fa8a17f8efd5f1d2b4d3cdefb9209a7860e7f35fcd2f",
       "4cbd601e54ca9f8e1b2f3374a0f7df53cde18a973b1a98c5953f71685c1aeed7")


def name(d):
    ensure(d in DAYS,"unexpected date")
    return f"BTCUSDT-1m-{d}.zip"


def files(d):
    n=name(d)
    path=(f.DATA/"archive_history"/("perp-"+n) if d==DAYS[0] else DATA/"minutes"/n)
    return path,path.with_suffix(".zip.CHECKSUM")


def read(d,raw,proof):
    n=name(d)
    ensure(len(raw)<=512*1024 and len(proof)<=512,"size")
    src.verify(raw,proof,n)
    with ZipFile(BytesIO(raw)) as z:
        info,=z.infolist()
        ensure(info.filename==n[:-4]+".csv" and 0<info.file_size<=1024**2,"entry")
        values={}
        last=-1
        with z.open(info) as body:
            rows=csv.reader(TextIOWrapper(body,encoding="ascii",newline=""),strict=True)
            ensure(next(rows,None)==market.KL,"minute header")
            for row in rows:
                end,bar=market.minute(row,"perp",epoch(d))
                ensure(end>last,"duplicate or unsorted minutes")
                last=end
                values[end-M]=None if bar is None else (bar.open,D(row[2]),D(row[3]),bar.close)
    ensure(0<len(values)<=1440,"empty day")
    return values


def load(d):
    z,p=files(d)
    raw=src.contents(z,512*1024)
    proof=src.contents(p,512)
    hashes=(stamp(raw),stamp(proof))
    if d==DAYS[0]:
        ensure(hashes==FIRST,"changed history")
    return read(d,raw,proof),hashes


async def acquire():
    import aiohttp,certifi
    guard()
    manifest=DOC/"I1_inputs.json"
    ensure(not manifest.exists() and not manifest.is_symlink(),"inputs already locked, no new download")
    ensure(src.ORIGIN+src.BRANCH["perp"]==
           "https://data.binance.vision/data/futures/um/daily/klines/BTCUSDT/1m/","public daily origin")
    folder=DATA/"minutes"
    ensure(folder.resolve()==folder and folder.is_dir(),"unavailable folder")
    ctx=ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=16)) as session:
        for d in DAYS:
            z,p=files(d)
            if d!=DAYS[0] and not z.exists():
                ensure(not z.is_symlink() and not p.is_symlink(),"link")
                url=src.ORIGIN+src.BRANCH["perp"]+name(d)
                raw=await src.download(session,ctx,url,512*1024)
                proof=await src.download(session,ctx,url+".CHECKSUM",512)
                read(d,raw,proof)
                deliver({p:proof,z:raw},True)
            bars,hashes=load(d)
            print(d,len(bars),hashes[0][:10],flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--import-public-minutes",action="store_true",required=True)
    p.parse_args()
    asyncio.run(acquire())
