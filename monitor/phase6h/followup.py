"""Optional, manual future repeats in nine predetermined slots. Default offline status only."""
import argparse
import asyncio
from datetime import datetime, timezone, timedelta
import gzip
from io import BytesIO
import os
import aiohttp
from . import collect as c, precision as p, h1
from .base import DATA, DOC, H1, bucket, locked, encoded, ensure, publish, strict_json, sha256

PIN="c41eac414ea05dc11457107c1d83b90fae3fa6ac1eadb8ecccc75ffce3c37073"
ROOT=DATA/"followup"
BJ=timezone(timedelta(hours=8))


def calendar():
    result = []
    for day in (27,28,29):
        for hour in (10,17,22):
            at = datetime(2026,12,day,hour,tzinfo=BJ)
            t = int(at.timestamp())*1000
            result.append(dict(id=len(result)+1,bj=at.strftime("%Y-%m-%d %H:%M"),
                               session=bucket(t),ms=t,protocol=PIN,base=H1))
    return result


def guard():
    locked(DOC/"H1_FOLLOWUP.md",PIN,8192)
    c.legacy()
    ensure(ROOT.resolve()==ROOT and not ROOT.is_symlink(),"unexpected folder")


def stamp(slot,now):
    ensure(type(now) is int and slot["ms"]<=now<slot["ms"]+60000,"not in the chosen minute")
    return dict(slot=slot,opened=now)


def path_for(slot):
    ensure(slot in calendar() and type(slot["id"]) is int,"calendar entry")
    return ROOT/str(slot["id"])


def reserve(slot):
    d = path_for(slot)
    guard()
    ensure(not d.exists() and not d.is_symlink(),"attempt already recorded")
    receipt = stamp(slot,c.capture.now_ms())
    ROOT.mkdir(mode=0o700,exist_ok=True)
    d.mkdir(mode=0o700)
    publish(d/"opening",encoded(receipt))
    return d


def decode(slot,opening,raw):
    expected = stamp(slot,strict_json(opening)["opened"])
    ensure(encoded(expected)==opening,"calendar or start changed")
    with gzip.GzipFile(fileobj=BytesIO(raw)) as f:
        data = f.read(c.capture.MAX+2048)
    ensure(len(data)<=c.capture.MAX+1024,"oversize")
    frames = [strict_json(line) for line in data.splitlines()]
    p.envelope(frames,slot["id"],expected["opened"])
    stamp(slot,frames[0][0])
    try:
        rows,note = p.local_piece(slot["id"],frames)
    except p.BAD as exc:
        rows,note = [],dict(status="invalid_"+type(exc).__name__)
    for row in rows:
        row.update(segment="followup/"+str(slot["id"]),source="followup")
    note.update(segment="followup/"+str(slot["id"]),source="followup")
    return dict(opening=sha256(opening).hexdigest(),raw=sha256(raw).hexdigest(),
                detail=note,summary=h1.stats(rows),rows=rows)


async def take(slot):
    ctx = c.setup()
    d = reserve(slot)
    path = d/"messages.gz"
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=12)) as session:
        with path.open("xb") as dest:
            with gzip.GzipFile(fileobj=dest,mode="wb",compresslevel=2,mtime=0) as g:
                size = 0
                def write(key,data):
                    nonlocal size
                    now = c.capture.now_ms()
                    if key=="attempt":
                        stamp(slot,now)
                    row = encoded([now,key,data])
                    size += len(row)
                    ensure(size<=c.capture.MAX or key=="end","frame budget")
                    g.write(row)
                write("attempt",slot["id"])
                try:
                    async with asyncio.timeout(116):
                        await c.capture.collect_segment(session,ctx,write)
                except Exception as exc:
                    code = c.capture.failure(exc)
                else:
                    code = "ok"
                write("end",code)
            dest.flush()
            os.fsync(dest.fileno())
    receipt = decode(slot,c.contents(d/"opening",4096),c.contents(path,c.capture.MAX+65536))
    publish(d/"closed.json",encoded(receipt))


def status(now):
    guard()
    times = calendar()
    if ROOT.exists():
        ensure(ROOT.is_dir() and {f.name for f in ROOT.iterdir()}<={str(x["id"]) for x in times},
               "unknown attempt")
    result = []
    for x in times:
        d = path_for(x)
        out = {k:x[k] for k in ("id","bj","session")}
        ensure(d.resolve()==d and not d.is_symlink(),"linked attempt")
        if not d.exists():
            out["status"] = ("upcoming" if now<x["ms"] else "open" if now<x["ms"]+60000 else "missed")
        else:
            ensure(d.is_dir(),"invalid attempt")
            names = {v.name for v in d.iterdir()}
            ensure(names<={"opening","messages.gz","closed.json"},"unexpected slot file")
            if "closed.json" not in names:
                out["status"] = "incomplete"
            else:
                z = decode(x,c.contents(d/"opening",4096),c.contents(d/"messages.gz",c.capture.MAX+65536))
                locked(d/"closed.json",sha256(encoded(z)).hexdigest(),131072)
                out.update(status=z["detail"]["status"],summary=z["summary"])
        result.append(out)
    return result


def main(argv=None):
    q = argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--take",type=int,choices=range(1,10),help="one explicit 90s trial in the named minute")
    args = q.parse_args(argv)
    if args.take:
        item = calendar()[args.take-1]
        stamp(item,c.capture.now_ms())
        asyncio.run(take(item))
    print(encoded(status(c.capture.now_ms())).decode(),end="")


if __name__=="__main__":
    main()
