"""One opt-in three-minute public rehearsal, or a read-only reconstruction."""
import argparse
import asyncio
import ssl
import time
from hashlib import sha256

import aiohttp
import certifi

from ..feed import HOST, SYMBOL, proxy
from ..minute_review import candle
from ..phase6e import record
from ..phase6e.base import M, ROOT as OLD
from ..phase6e.forward import digest
from ..phase6e.witness import publish
from .base import DATA, DOC, check, encoded, ensure, locked, strict_json

PIN = "adb0efa2c3041a6a5e820a038af0aa38c3f99e05cbfb668a051b8503fdf24d1b"
VERSION = "6F-1-v1"
MARKETS = ("spot", "perp")
COUNT = 3


def pins():
    locked(DOC/"F1_PROTOCOL.md", PIN, 8192)
    index = locked(OLD/"docs/runbooks/phase6e_20261226/SHA256SUMS",
                   "903051d5534272696a355bfd9c0215f42fa055b91674e1dc1a1a4d3cb72169e1", 32768)
    for line in index.decode().splitlines():
        code, path = line.split("  ")
        if path.startswith("monitor/") or path.endswith("E3_PROTOCOL.md"):
            locked(OLD/path, code, 1048576)
    locked(OLD/"monitor/feed.py", "d2b0fb79ac1ce71b1a7a8508cc9fd88f10aed326d60ceecb4576a9374da36b9e", 65536)
    locked(OLD/"monitor/minute_review.py", "0a297586e4244e97961a858d5161f8957e3222208d2b895d1e7800f94026064d", 65536)


def clock():
    return [record.millis(), time.monotonic_ns()//1_000_000]


def tick(x, origin):
    ensure(type(x) is list and len(x)==2 and all(type(i) is int and i>0 for i in x),
           "clock format")
    ensure(x[0]>=origin[0] and x[1]>=origin[1] and
           abs(x[0]-origin[0]-x[1]+origin[1])<=100, "wall/monotonic jump")
    return x[0]


def batch(rows, origin, earliest, latest, is_clock):
    ensure(set(rows)==set(MARKETS), "missing market")
    start, end, max_offset = latest, earliest, 0
    for row in rows.values():
        ensure(set(row)=={"begin","end","body"}, "unexpected data")
        a, b = tick(row["begin"], origin), tick(row["end"], origin)
        tick(row["end"], row["begin"])
        ensure(earliest<=a<=b<latest and b-a<=2500 and
               row["end"][1]-row["begin"][1]<=2500, "transport timing")
        if is_clock:
            v = row["body"]
            ensure(type(v) is dict and set(v)=={"serverTime"} and type(v["serverTime"]) is int,
                   "invalid time")
            remote = v["serverTime"]
            ensure(a-750<=remote<=b+750, "untrusted clock")
            max_offset = max(max_offset, abs(remote-a), abs(remote-b))
        end, start = max(end,b), min(start,a)
    return start, end, max_offset


def make_card(t, origin, pre, bars, ready):
    a, b, uncertainty = batch(pre, origin, t+15000, t+M, True)
    first, c, _ = batch(bars, origin, b, t+M, False)
    ensure(first-uncertainty-100>=t+15000, "early source request")
    visible = tick(ready, origin)
    ensure(c<=visible<t+M and a-uncertainty>=t, "out of bounds")
    card = dict(symbol=SYMBOL, version="btc-review-1m-v1", end=t, source="first", visible=visible)
    for market in MARKETS:
        data = bars[market]["body"]
        ensure(type(data) is list and len(data)==1, "need a single closed minute")
        row = candle(data[0],market,t)
        card[market] = [row[k] for k in ("count","open","close","quote","buy","net")]+["aggregate"]
    return card


def timeline(origin, slots):
    # Each concurrent group has two independent requests and a barrier at its end.
    previous = origin
    low = high = origin[0]-origin[1]
    for x in slots:
        for key in ("before","bars","ready","after","done"):
            spans = [(x[key],x[key])] if key in ("ready","done") else [
                (v["begin"],v["end"]) for v in x[key].values()]
            for a,b in spans:
                for point in (a,b):
                    tick(point,origin)
                    delta = point[0]-point[1]
                    low, high = min(low,delta), max(high,delta)
                    ensure(high-low<=100,"clock spread across entire pilot")
                ensure(all(previous[j]<=a[j]<=b[j] for j in (0,1)), "reversed phase clock")
            previous = [max(end[j] for _,end in spans) for j in (0,1)]


def validate(t, origin, x, frame, proof):
    ensure(set(x)=={"before","bars","ready","after","done"}, "evidence shape")
    card = make_card(t,origin,x["before"],x["bars"],x["ready"])
    ensure(frame["phase"]=="warm" and frame["status"]=="valid" and frame["t"]==t
           and encoded(frame["card"])==encoded(card) and
           card["visible"]<=frame["seen"]<=proof["at"] and proof["decision"]==digest(frame),
           "unmatched first observation")
    _, end, post = batch(x["after"], origin, proof["at"], t+M, True)
    _, _, pre = batch(x["before"], origin, t+15000, t+M, True)
    done = tick(x["done"],origin)
    bound = max(pre,post)+100
    first = min(row["begin"][0] for row in x["bars"].values())
    ensure(end<=done and done+bound<t+M and first-bound>=t+15000, "too near deadline")
    timeline(origin,[x])
    return dict(t=t, ready_ms=card["visible"]-t, witness_ms=proof["at"]-t,
                finish_ms=done-t, clock_bound_ms=bound, spare_ms=t+M-done-bound)


def one_attempt():
    # aiohttp can retry a disconnected persistent GET inside _request.
    sent = False

    async def once(request, handler):
        nonlocal sent
        ensure(not sent,"transparent request retry blocked")
        sent = True
        return await handler(request)
    return once


async def fetch(session, context, m, t):
    path = "time" if t is None else "klines"
    params = {} if t is None else dict(symbol=SYMBOL,interval="1m",startTime=t-M,endTime=t-1,limit=1)
    start = clock()
    async with session.get(HOST[m]+path,params=params,ssl=context,proxy=proxy(),
                           allow_redirects=False,middlewares=(one_attempt(),)) as response:
        ensure(response.status==200, "public source unavailable")
        raw = await small_body(response)
        obj = strict_json(raw)
    return dict(begin=start,end=clock(),body=obj)


async def small_body(response):
    raw = bytearray()
    async for chunk in response.content.iter_chunked(2048):
        raw.extend(chunk)
        ensure(len(raw)<=8192, "oversize public response")
    return raw


def plan(d, origin):
    conf = record.read(d/"calendar")
    tick(origin,origin)
    ensure(origin[0]<=conf["created"]<=origin[0]+2000,"start clock")
    return dict(origin=origin, first=conf["first"], count=COUNT, calendar=digest(conf),
                protocol=PIN, version=VERSION)


async def collect(base):
    pins()
    ensure(base.resolve()==base and not base.exists() and not base.is_symlink(), "new pilot only")
    base.mkdir(mode=0o700)
    origin = clock()
    d = record.create(base)
    cfg = plan(d,origin)
    publish(base/"schedule", encoded(cfg))
    context = ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3),
                                     cookie_jar=aiohttp.DummyCookieJar(),trust_env=False) as session:
        async def get(t=None):
            results = await asyncio.gather(*(fetch(session,context,m,t) for m in MARKETS))
            return dict(zip(MARKETS, results))
        with record.journal(d,write=True,anchor=cfg["calendar"]) as writer:
            captured = []
            for i in range(COUNT):
                t = cfg["first"]+i*M
                await asyncio.sleep(max(0,t+18000-record.millis())/1000)
                before = await get()
                _, _, uncertainty = batch(before,origin,t+15000,t+M,True)
                ensure(tick(clock(),origin)-uncertainty-100>=t+15000,"early source request")
                bars = await get(t)
                make_card(t,origin,before,bars,clock())
                ready = clock()
                card = make_card(t,origin,before,bars,ready)
                writer.submit(card)
                x = dict(before=before,bars=bars,ready=ready,after=await get(),done=clock())
                publish(base/str(t),encoded(x))
                captured.append(x)
                timeline(origin,captured)
                print(validate(t,origin,x,record.read(d/"decisions"/str(t)),
                               record.read(d/"receipts"/str(t))),flush=True)


def reconstruct(base, expected=None):
    pins()
    ensure(base.is_dir() and base.resolve()==base, "pilot folder")
    d, = [p for p in base.iterdir() if p.is_dir()]
    cfg = record.read(base/"schedule")
    ensure(encoded(cfg)==encoded(plan(d,cfg["origin"])), "changed plan")
    times = [cfg["first"]+i*M for i in range(COUNT)]
    ensure(set(p.name for p in base.iterdir())=={d.name,"schedule",*map(str,times)}
           and set(p.name for p in d.iterdir())=={"calendar","decisions","receipts"}, "foreign files")
    evidence = [cfg,record.read(d/"calendar")]
    rows = []
    with record.journal(d,anchor=cfg["calendar"]) as stream:
        ensure(stream.t==times[-1]+M and not stream.events, "incomplete or extended pilot")
        for t in times:
            x = record.read(base/str(t))
            frame = record.read(d/"decisions"/str(t))
            proof = record.read(d/"receipts"/str(t))
            rows.append(validate(t,cfg["origin"],x,frame,proof))
            evidence.append([x,frame,proof])
    timeline(cfg["origin"],[slot[0] for slot in evidence[2:]])
    summary = dict(version=VERSION,first_ms=times[0],last_ms=times[-1],count=len(rows),
                   sha256=sha256(encoded(evidence)).hexdigest())
    ensure(expected is None or expected==summary["sha256"], "external anchor mismatch")
    return summary, dict(timing=rows,warmup=len(rows),certified=0,events=0)


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--pilot",action="store_true",help="one new foreground three-slot rehearsal")
    p.add_argument("--anchor",help="independent evidence SHA-256")
    a = p.parse_args(argv)
    base = DATA/"pilot"
    if a.pilot:
        ensure(a.anchor is None,"cannot anchor a new pilot")
        asyncio.run(collect(base))
    receipt, stats = reconstruct(base,a.anchor)
    check(DATA/"receipt.txt",encoded(receipt),a.pilot)
    check(DOC/"F1.json",encoded(stats),a.pilot)
    print(encoded(receipt).decode(),end="")


if __name__=="__main__":
    main()
