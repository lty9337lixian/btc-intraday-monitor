"""Explicit, foreground, add-only Binance public archive import. No running service."""
import argparse
import asyncio
from datetime import date, datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import re
import ssl

import aiohttp
import certifi

from ..feed import proxy
from .base import DATA, DOC, check, ensure, locked, publish

PIN = "efb9d099627538d6b1be871a21101e81d0595356b774c202144f2d16a812c625"
ORIGIN = "https://data.binance.vision/data/"
BRANCH = dict(perp="futures/um/daily/klines/BTCUSDT/1m/",
              spot="spot/daily/klines/BTCUSDT/1m/",
              oi="futures/um/daily/metrics/BTCUSDT/")
DATES = dict(history=date(2026,11,16),holdout=date(2026,12,27))
M = 60_000
DAY = M*1440


def calendar(study):
    locked(DOC/"F3_PROTOCOL.md",PIN,16384)
    start = (DATES[study]-date(1970,1,1)).days*DAY-8*60*M
    stop = start+28*DAY
    days = [date(1970,1,1)+timedelta(days=i)
            for i in range((start-DAY)//DAY,(stop+62*M-1)//DAY+1)]
    return start,stop,days


def names(study):
    return [(d,k,"BTCUSDT-"+("metrics" if k=="oi" else "1m")+"-"+d.isoformat()+".zip")
            for d in calendar(study)[2] for k in BRANCH]


def origin(study):
    ensure(study in DATES,"unknown study")
    f = DATA/("archive_"+study)
    ensure(f.resolve()==f and not f.is_symlink(),"linked input")
    return f


def verify(raw,proof,name):
    m = re.fullmatch(rb"([0-9a-f]{64})[ \t]+\*?"+re.escape(name.encode())+rb"\r?\n?",proof)
    ensure(m is not None and sha256(raw).hexdigest().encode()==m[1],"archive checksum")
    return m[1].decode()


def contents(f,limit):
    ensure(f.resolve()==f and f.is_file() and 0<f.stat().st_size<=limit,"invalid archive input")
    return f.read_bytes()


def require_mature(day):
    ensure(day<datetime.now(timezone.utc).date(),"UTC file day not finished")


def inventory(study,complete=False):
    root = origin(study)
    pending,lines,seen = [],[],set()
    ensure(not root.exists() or root.is_dir(),"bad archive folder")
    for d,k,name in names(study):
        z = root/(k+"-"+name)
        c = z.with_suffix(".zip.CHECKSUM")
        if not z.exists() and not c.exists():
            pending.append((d,k,name))
            continue
        require_mature(d)
        ensure(not pending and not z.is_symlink() and not c.is_symlink(),"noncontiguous import")
        proof = contents(c,512)
        if not z.exists():
            pending.append((d,k,name))
            seen.add(c)
            continue
        sha = verify(contents(z,512*1024),proof,name)
        for h,f in [(sha,z),(sha256(proof).hexdigest(),c)]:
            lines.append(h+"  "+f.relative_to(DATA.parents[1]).as_posix()+"\n")
            seen.add(f)
    ensure(not root.exists() or set(root.iterdir())==seen,"unexpected import files")
    ensure(not complete or not pending,"not a complete 28-day window")
    if not pending:
        require_mature(calendar(study)[2][-1])
    manifest = "".join(lines).encode()
    baseline = locked(DOC/("F3_history.sha256" if study=="history" else "F3_seed.sha256"),
                      "947e84095db658cc06e3dce0d2ee2c1bc0c38598923eed2b393f26694ae64a3a"
                      if study=="history" else
                      "9495b61574a67c9bf2a0be597fc2333ba53e7a5a2ddfba4bd27086b5502f19a1",65536)
    ensure(manifest.startswith(baseline),"original archive data changed or truncated")
    return pending,manifest


async def download(session,ctx,url,limit):
    ensure(url.startswith(ORIGIN),"not the archive")
    async with session.get(url,proxy=proxy(),ssl=ctx,allow_redirects=False) as response:
        ensure(response.status==200,"unavailable public archive page "+str(response.status))
        out = bytearray()
        async for part in response.content.iter_chunked(65536):
            out.extend(part)
            ensure(len(out)<=limit,"oversize download")
        ensure(out,"empty public file")
    return bytes(out)


async def extend(study):
    ensure(study=="holdout","sealed historical calendar")
    root = origin(study)
    pending,_ = inventory(study)
    now = datetime.now(timezone.utc).date()
    ensure(pending and pending[0][0]<now, "nothing mature to add")
    root.mkdir(mode=0o700,exist_ok=True)
    ctx = ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=15)) as session:
        for d,k,name in pending:
            if d>=now:
                break
            z = root/(k+"-"+name)
            c = z.with_suffix(".zip.CHECKSUM")
            url = ORIGIN+BRANCH[k]+name
            raw = await download(session,ctx,url,512*1024)
            proof = await download(session,ctx,url+".CHECKSUM",512)
            verify(raw,proof,name)
            if c.exists():
                ensure(contents(c,512)==proof,"changed unfinished checksum")
            else:
                publish(c,proof)
            publish(z,raw)
            if k=="oi":
                print(d,"verified",flush=True)
            await asyncio.sleep(0.12)


def seal(study,record=False):
    pending,manifest = inventory(study)
    index = DOC/("F3_"+study+".sha256")
    if pending:
        ensure(not index.exists() and not index.is_symlink(),"previously sealed input missing")
    else:
        require_mature(calendar(study)[2][-1])
        check(index,manifest,record)
    return dict(study=study,verified=len(names(study))-len(pending),
                needed=len(pending),next_utc=pending[0][0].isoformat() if pending else None)


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("study",choices=tuple(DATES))
    p.add_argument("--fetch",action="store_true",help="add mature days locally, no scheduling")
    a = p.parse_args(argv)
    with (DOC/"F3_PROTOCOL.md").open("rb") as guard:
        fcntl.flock(guard,(fcntl.LOCK_EX if a.fetch else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        pending,_ = inventory(a.study)
        if a.fetch and pending:
            ensure(not (DOC/("F3_"+a.study+".sha256")).exists(),"sealed window cannot reopen")
            asyncio.run(extend(a.study))
        print(seal(a.study,a.fetch))


if __name__=="__main__":
    main()
