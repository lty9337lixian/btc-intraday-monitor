"""A local, opt-in daily intake. No mid-study outcomes or changes to frozen code."""
import argparse
import asyncio
from datetime import datetime,timezone
import fcntl
import re
from tempfile import TemporaryDirectory
from pathlib import Path

import aiohttp
import certifi
import ssl

from .base import DATA,DOC,ensure,check,locked,encoded,publish,sha256
from .calendar_quality import source,guard,read_files,report,inspect

LEDGER = DATA/"utc_checks"


def compare(folder,ledger,*,write=False,anchor=None):
    ensure(folder.resolve()==folder and not folder.is_symlink(),"linked checkpoint path")
    if not folder.exists():
        ensure(write and not anchor,"no checkpoints")
        folder.mkdir(mode=0o700)
    expected = [entry["utc"]+".json" for entry in ledger]
    current = sorted(x.name for x in folder.iterdir())
    ensure(current==expected[:len(current)],"non-prefix, duplicate or lost source")
    heads = []
    for i,name in enumerate(current):
        head = sha256(encoded(ledger[i])).hexdigest()
        locked(folder/name,head,16384)
        heads.append(head)
    if anchor is not None:
        ensure(re.fullmatch("[0-9a-f]{64}",anchor) and anchor in heads,"saved checkpoint not present")
    if write:
        for i in range(len(current),len(expected)):
            path = folder/expected[i]
            raw = encoded(ledger[i])
            publish(path,raw)
            locked(path,sha256(raw).hexdigest(),16384)
        return len(expected)
    return len(current)


async def retrieve(s,ctx,d,k,name):
    url = source.ORIGIN+source.BRANCH[k]+name
    raw = await source.download(s,ctx,url,512*1024)
    proof = await source.download(s,ctx,url+".CHECKSUM",512)
    return raw,proof


def add_pair(root,d,k,name,raw,proof):
    source.require_mature(d)
    ensure(k in source.BRANCH and name=="BTCUSDT-"+("metrics" if k=="oi" else "1m")+"-"+str(d)+".zip",
           "source mismatch")
    ensure(root.resolve()==root and root.is_dir(),"source folder")
    ensure(0<len(proof)<=512,"checksum length")
    source.verify(raw,proof,name)
    inspect(raw,d,k,name)
    z = root/(k+"-"+name)
    c = z.with_suffix(".zip.CHECKSUM")
    ensure(z.resolve()==z and c.resolve()==c and not z.exists() and not z.is_symlink()
           and not c.is_symlink(),"refuse duplicate or linked archive")
    if c.exists():
        ensure(source.contents(c,512)==proof,"inconsistent prior checksum")
    else:
        publish(c,proof)
    publish(z,raw)
    locked(z,sha256(raw).hexdigest(),512*1024)


async def advance(pending):
    today = datetime.now(timezone.utc).date()
    if not pending or pending[0][0]>=today:
        return
    ctx = ssl.create_default_context(cafile=certifi.where())
    root = source.origin("holdout")
    async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                                     timeout=aiohttp.ClientTimeout(total=15)) as s:
        for d,k,name in pending:
            if d>=today:
                break
            raw,proof = await retrieve(s,ctx,d,k,name)
            add_pair(root,d,k,name,raw,proof)
            await asyncio.sleep(0.12)


def snapshot(write=False,anchor=None):
    files = read_files("holdout")
    progress,ledger = report("holdout",files)
    pending,_ = source.inventory("holdout")
    ensure(len(pending)==progress["remaining"],"archive progress changed")
    index = source.DOC/"F3_holdout.sha256"
    ensure(not index.is_symlink(),"unexpected seal")
    if pending or index.exists():
        source.seal("holdout")
    checked = compare(LEDGER,ledger,write=write,anchor=anchor)
    if not pending and write:
        source.seal("holdout",record=True)
    sealed = not pending and index.exists()
    tip = sha256(encoded(ledger[checked-1])).hexdigest() if checked else None
    progress.update(recorded=checked,recorded_head=tip,sealed=sealed,
                    ready_for_offline_review=bool(sealed and checked==len(ledger)
                                                   and progress["perp_usable"]))
    return progress,pending


def intake(update=False,anchor=None):
    guard()
    with (source.DOC/"F3_PROTOCOL.md").open("rb") as lock:
        fcntl.flock(lock,(fcntl.LOCK_EX if update else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        status,pending = snapshot(update,anchor)
        if not update or not pending:
            return status
        try:
            asyncio.run(advance(pending))
        finally:
            # A transport failure must not discard newly completed days.
            status,_ = snapshot(True,anchor)
        return status


def rehearsal():
    files = read_files("history")
    trials = []
    with TemporaryDirectory() as tmp:
        folder = Path(tmp).resolve()/"test-history"
        saved = None
        for n in (3,5,6,9,89,90):
            s,ledger = report("history",files[:n])
            count = compare(folder,ledger,write=True,anchor=saved)
            ensure(compare(folder,ledger,write=True)==count==n//3,"not idempotent")
            saved = s["head"]
            trials.append(dict(files=n,utc=count,complete=s["days_available"],
                               warm=s["warmup"]["perp"]["verified"],
                               tail=s["tail"]["perp"]["verified"],
                               all_inputs=s["all_inputs"],scored=s["scored"]))
    return dict(study="history",rehearsal=True,trials=trials)


def main(argv=None):
    p = argparse.ArgumentParser(allow_abbrev=False)
    group = p.add_mutually_exclusive_group()
    group.add_argument("--update",action="store_true",help="append published public inputs only")
    group.add_argument("--rehearse",action="store_true",help="validate progression on prior days")
    p.add_argument("--anchor",help="require a previously saved UTC checkpoint")
    p.add_argument("--full",action="store_true")
    a = p.parse_args(argv)
    if a.rehearse:
        ensure(a.anchor is None,"history exercise")
        x = rehearsal()
        check(DOC/"G3_rehearsal.json",encoded(x))
    else:
        x = intake(a.update,a.anchor)
        if not a.full:
            x = {k:v for k,v in x.items() if k not in ("days","full","tail","warmup")}
    print(encoded(x).decode(),end="")


if __name__=="__main__":
    main()
