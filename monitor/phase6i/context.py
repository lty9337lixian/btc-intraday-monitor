"""Read historical annotations only. One bounded public import, separate from replay."""
import argparse
import asyncio
import csv
from io import BytesIO,TextIOWrapper
from zipfile import ZipFile
from pathlib import Path
from .base import DOC,DATA,stamp,locked,ensure,encoded,epoch,deliver,h
from . import forecast,slots
from ..phase6f import archives as src,market
from ..phase6g import crossday

FOLDER=DATA/"context"
SLOTS="8c1dfce0d7e7fc606febdc78d3d76f77fbe15c3131bb6f765e91fcc280010362"
MARKETS=("spot","oi")


def folder_check():
    slots.run()
    locked(DATA/"display_slots.csv",SLOTS,1048576)
    ensure(FOLDER.is_dir() and FOLDER.resolve()==FOLDER,"not the context directory")


def release(d,k):
    ensure(d in forecast.TEST and k in MARKETS,"wrong public date/stream")
    n=f"BTCUSDT-{'1m' if k=='spot' else 'metrics'}-{d}.zip"
    path=FOLDER/(k+"-"+n)
    return n,path,path.with_suffix(".zip.CHECKSUM")


def decode(d,k,raw,proof):
    n,_,_=release(d,k)
    src.verify(raw,proof,n)
    with ZipFile(BytesIO(raw)) as z:
        x,=z.infolist()
        ensure(x.filename==n[:-4]+".csv" and 0<x.file_size<=1024*1024,"context ZIP")
        with z.open(x) as b:
            rows=csv.reader(TextIOWrapper(b,encoding="ascii",newline=""),strict=True)
            v=market.parse(rows,k,epoch(d))
        ensure(0<len(v)<=(1440 if k=="spot" else 288),"context rows")
        return v


def depth(d):
    manifest=locked(h.prior.DOC/"G1_inputs.sha256",
                    "252d77dd6417e91034306961260d217daa63ff726178e799cb0c6886baa3deb6",65536)
    pins={line[66:]:line[:64] for line in manifest.decode().splitlines()}
    path=h.prior.DATA/"seven"/f"BTCUSDT-bookDepth-{d}.zip"
    proof=path.with_suffix(".zip.CHECKSUM")
    values=[locked(x,pins[x.relative_to(h.OLD).as_posix()],2**21) for x in (path,proof)]
    src.verify(*values,path.name)
    with ZipFile(BytesIO(values[0])) as z:
        x,=z.infolist()
        ensure(x.filename==path.stem+".csv" and 0<x.file_size<=16*1024**2,"depth ZIP")
        with z.open(x) as raw:
            return crossday.collect_frames(raw,epoch(d)),list(map(stamp,values))


def load(record=False):
    folder_check()
    index={}
    all_data={"spot":{},"oi":{},"depth":{}}
    for d in forecast.TEST:
        audit={}
        for k in MARKETS:
            _,z,p=release(d,k)
            raw=src.contents(z,524288)
            proof=src.contents(p,512)
            v=decode(d,k,raw,proof)
            ensure(all_data[k].keys().isdisjoint(v),"duplicate source")
            all_data[k].update(v)
            audit[k]=dict(rows=len(v),valid=sum(x is not None for x in v.values()),pins=[stamp(raw),stamp(proof)])
        v,pair=depth(d)
        audit["depth"]=dict(rows=len(v),valid=sum(x is not None for x in v.values()),pins=pair)
        ensure(all_data["depth"].keys().isdisjoint(v),"duplicate depth")
        all_data["depth"].update(v)
        index[str(d)]=audit
    deliver({DOC/"I3_inputs.json":encoded(index)},record)
    return all_data


async def acquire():
    import ssl,aiohttp,certifi
    folder_check()
    manifest=DOC/"I3_inputs.json"
    ensure(not manifest.exists() and not manifest.is_symlink(),"context already locked")
    ctx=ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=16)) as session:
        for d in forecast.TEST:
            for k in MARKETS:
                n,z,p=release(d,k)
                ensure(not z.is_symlink() and not p.is_symlink(),"unexpected link")
                if not z.exists():
                    url=src.ORIGIN+src.BRANCH[k]+n
                    allowed="spot/daily/klines/BTCUSDT/1m/" if k=="spot" else "futures/um/daily/metrics/BTCUSDT/"
                    ensure(url=="https://data.binance.vision/data/"+allowed+n,"unexpected public source")
                    raw=await src.download(session,ctx,url,524288)
                    proof=await src.download(session,ctx,url+".CHECKSUM",512)
                    decode(d,k,raw,proof)
                    if p.exists():
                        locked(p,stamp(proof),512)
                    else:
                        h.publish(p,proof)
                    h.publish(z,raw)
                print(d,k,"ok",flush=True)
    load(True)


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--import-public-context",action="store_true",required=True)
    p.parse_args()
    asyncio.run(acquire())
