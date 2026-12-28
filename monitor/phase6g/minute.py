"""A bounded three-slot rehearsal. Produces local evidence, has no upload path."""
import argparse
import asyncio
import ssl
from hashlib import sha256
import aiohttp
import certifi
from ..phase6e import record
from ..phase6f import pilot
from . import clockproof
from .base import DATA, DOC, baseline, ensure, locked, encoded, publish, strict_json, check

PIN = "0e221653bcfde3dfa6116902a10319b53fe45f07ad8db2417d38aae05f18c3e0"
VERSION = "6G-2-v1"
M = 60000
FOLDER = DATA/"minutes"
REPEAT = DATA/"minutes_b"
REPEAT_PIN = "fd3816aa0c1b7a928d4ea4339f1e02394112b4138c910f9ec4a1fc23a14c523e"
REPEAT_VERSION = "6G-2-v2"


def guard():
    baseline()
    pilot.pins()
    locked(DOC/"G2_PROTOCOL.md",PIN,12000)


def config(d,origin,enhanced=False):
    cfg = dict(version=VERSION,protocol=PIN,base=pilot.plan(d,origin))
    if enhanced:
        locked(DOC/"G2B_PROTOCOL.md",REPEAT_PIN,8192)
        cfg.update(version=REPEAT_VERSION,extra=REPEAT_PIN)
    return cfg


def receipt(cfg,n,t,slot,frame,proof,previous):
    payload = [cfg,n,t,slot,frame,proof,previous]
    return dict(version=cfg["version"],seq=n,minute=t,sha256=sha256(encoded(payload)).hexdigest())


def evidence(base,d,n,t):
    return (record.read(base/str(t)),record.read(d/"decisions"/str(t)),
            record.read(d/"receipts"/str(t)))


def register(cfg,state,n,t,slot,frame,proof):
    origin = cfg["base"]["origin"]
    ensure(1<=n<=3 and n==len(state["timeline"])+1 and t==cfg["base"]["first"]+(n-1)*M,
           "wrong minute")
    stats = clockproof.verify(t,origin,slot,frame,proof)
    timeline = state["timeline"]+[clockproof.extended(slot)]
    pilot.timeline(origin,timeline)
    result = receipt(cfg,n,t,slot,frame,proof,state["previous"])
    state.update(previous=result["sha256"],timeline=timeline)
    return result,stats


def blank(cfg):
    return dict(previous=pilot.digest(cfg),timeline=[])


def confirm_sync(cfg,state,stats,stamp):
    t = stats["t"]
    timeline = state["timeline"]
    prior = timeline[-1]["done"]
    origin = cfg["base"]["origin"]
    synced = pilot.tick(stamp,origin)
    pilot.tick(stamp,prior)
    # Include the original finish and the subsequent post-fsync sample.
    checked = dict(timeline[-1])
    checked["after"] = dict(checked["after"],finished=dict(begin=prior,end=prior))
    checked["done"] = stamp
    pilot.timeline(origin,timeline[:-1]+[checked])
    margin = t+M-synced-stats["all_clock_bound_ms"]
    ensure(margin>0,"receipt synchronized too late")
    timeline[-1] = checked
    stats.update(synced_ms=synced-t,sync_margin_ms=margin)


async def collect(base):
    guard()
    ensure(base.resolve()==base and not base.exists() and not base.is_symlink(),"unique trial")
    base.mkdir(mode=0o700)
    origin = pilot.clock()
    d = record.create(base)
    cfg = config(d,origin,base==REPEAT)
    publish(base/"schedule",encoded(cfg))
    state = blank(cfg)
    ctx = ssl.create_default_context(cafile=certifi.where())
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=3)) as session:
        with record.journal(d,write=True,anchor=cfg["base"]["calendar"]) as writer:
            for n in range(1,4):
                t = cfg["base"]["first"]+(n-1)*M
                await asyncio.sleep(max(0,t+20000-record.millis())/1000)
                before,pre = await clockproof.batch(session,ctx)
                bound = clockproof.agreement(clockproof.bounds(before,pre,origin,t+15000,t+M))
                ensure(pilot.tick(pilot.clock(),origin)-bound>=t+15000,"too early")
                bars = await clockproof.market(session,ctx,t)
                pilot.make_card(t,origin,before,bars,pilot.clock())
                ready = pilot.clock()
                writer.submit(pilot.make_card(t,origin,before,bars,ready))
                after,post = await clockproof.batch(session,ctx)
                core = dict(before=before,bars=bars,ready=ready,after=after,done=pilot.clock())
                slot = dict(core=core,pre=pre,post=post)
                publish(base/str(t),encoded(slot))
                text,stats = register(cfg,state,n,t,*evidence(base,d,n,t))
                publish(base/f"receipt-{n}.txt",encoded(text))
                if base==REPEAT:
                    stamp = pilot.clock()
                    publish(base/f"sync-{n}",encoded(stamp))
                    confirm_sync(cfg,state,stats,stamp)
                print(n,t,stats.get("sync_margin_ms",stats["deadline_margin_ms"]),flush=True)


def readback(base):
    guard()
    ensure(base.is_dir() and base.resolve()==base,"trial path")
    d, = [v for v in base.iterdir() if v.is_dir()]
    cfg = record.read(base/"schedule")
    ensure(encoded(cfg)==encoded(config(d,cfg["base"]["origin"],base==REPEAT)),"changed schedule")
    state = blank(cfg)
    entries = []
    files = {"schedule",d.name}
    first = cfg["base"]["first"]
    with record.journal(d,anchor=cfg["base"]["calendar"]) as stream:
        ensure(stream.t==first+3*M and not stream.events,"wrong count or non-warmup event")
        for n in range(1,4):
            t = first+(n-1)*M
            text,stats = register(cfg,state,n,t,*evidence(base,d,n,t))
            path = base/f"receipt-{n}.txt"
            ensure(encoded(text)==encoded(record.read(path)),"minute digest mismatch")
            if base==REPEAT:
                marker = base/f"sync-{n}"
                confirm_sync(cfg,state,stats,record.read(marker))
                files.add(marker.name)
            files.update([path.name,str(t)])
            entries.append(dict(stats,seq=n,digest=text["sha256"]))
    ensure({f.name for f in base.iterdir()}==files,"foreign or missing slot")
    return dict(version=cfg["version"],warmup=3,certified=0,timing=entries)


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--new",action="store_true")
    p.add_argument("--repeat",action="store_true")
    a = p.parse_args(argv)
    root = REPEAT if a.repeat else FOLDER
    if a.new:
        asyncio.run(collect(root))
    stats = readback(root)
    check(DOC/("G2B.json" if a.repeat else "G2.json"),encoded(stats),a.new)
    print(encoded(stats).decode(),end="")


if __name__=="__main__":
    main()
