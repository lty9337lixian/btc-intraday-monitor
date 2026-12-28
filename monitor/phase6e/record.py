"""Opt-in local journal. Consume explicit first cards or timed-out gaps, never fetch data."""
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

from .base import DATA,M,ensure,encoded,inputs
from .forward import PIN,VERSION,Stream,plan_window,digest,HORIZONS,RULES
from .witness import publish


def millis():
    return time.time_ns()//1000000


def session(folder):
    ensure(folder.resolve()==folder and folder.is_dir() and
           re.fullmatch("e3-local-[0-9a-f]{24}",folder.name)
           and (folder.stat().st_mode&0o077)==0,"invalid study directory")
    c = folder/"calendar"
    ensure(c.resolve()==c and c.is_file() and not c.is_symlink(),"missing or linked calendar")
    for key in ("decisions","receipts"):
        p = folder/key
        ensure(p.resolve()==p and p.is_dir() and (p.stat().st_mode&0o077)==0,"bad evidence folder")


def read(f):
    ensure(f.resolve()==f and f.is_file() and f.stat().st_size<=16384, "invalid file")
    data = f.read_bytes()
    v = json.loads(data)
    ensure(encoded(v)==data,"non-canonical record")
    return v


def config(name,created):
    first,start,stop = plan_window(created)
    return dict(name=name,created=created,first=first,start=start,stop=stop,protocol=PIN,
                source="observed",version=VERSION)


def create(base):
    ensure(base.is_dir() and base.resolve()==base,"private base missing")
    d = base/("e3-local-"+secrets.token_hex(12))
    d.mkdir(mode=0o700)
    for part in ("decisions","receipts"):
        (d/part).mkdir(mode=0o700)
    v = config(d.name,millis())
    publish(d/"calendar",encoded(v))
    return d


def observe(folder,t):
    # Neither event contents nor the parent clock are passed to the new interpreter.
    path = Path(__file__).resolve().with_name("witness.py")
    subprocess.run([sys.executable,"-I","-B","-S",str(path),str(folder),str(t)],
                   env={},stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                   check=True,timeout=8)
    return read(folder/"receipts"/str(t))


def names(d):
    out = set()
    for f in d.iterdir():
        ensure(re.fullmatch("[0-9]{13}",f.name) and f.is_file() and not f.is_symlink(),
               "unexpected evidence file")
        out.add(int(f.name))
    return out


def restore(folder,repair=False,anchor=None):
    session(folder)
    conf = read(folder/"calendar")
    ensure(encoded(conf)==encoded(config(folder.name,conf["created"])),"changed version or calendar")
    s = Stream(conf["first"],conf["start"],conf["stop"],"observed",digest(conf))
    frames = names(folder/"decisions")
    proofs = names(folder/"receipts")
    ensure(proofs<=frames and (not frames-proofs or frames-proofs=={max(frames)}),
           "orphan, missing or inconsistent receipt")
    anchored = anchor is None or anchor==s.head
    for t in sorted(frames):
        ensure(t==s.t, "gap in recorded sequence")
        f = read(folder/"decisions"/str(t))
        ensure(encoded(s.plan(f["card"],f["seen"]))==encoded(f),"damaged decision")
        if t not in proofs:
            ensure(anchored and repair,"unfinished decision awaiting independent witness")
            proof = observe(folder,t)
        else:
            proof = read(folder/"receipts"/str(t))
        s.accept(f,proof)
        anchored = anchored or anchor==s.head
    ensure(anchored,"previously witnessed checkpoint absent")
    ensure(millis()>=max(s.last,conf["created"]),"clock rollback")
    return s


class Writer:
    def __init__(self,folder,stream):
        self.folder = folder
        self.stream = stream
        self.failed = False
        self.active = True

    def submit(self,card):
        ensure(self.active and not self.failed,"reopen the locked writer")
        s = self.stream
        seen = millis()
        f = s.plan(card,seen)
        self.failed = True
        publish(self.folder/"decisions"/str(s.t),encoded(f))
        proof = observe(self.folder,s.t)
        s.accept(f,proof)
        self.failed = False
        scan = (max(HORIZONS)+3)*len(RULES)
        return dict(t=f["t"],witness=proof["at"],head=s.head,next_t=s.t,
                    matured=[deepcopy(e) for e in s.events[-scan:]
                             if any(x.get("end_proof")==s.head for x in e["outcomes"].values())])


@contextmanager
def journal(folder,write=False,anchor=None):
    session(folder)
    with (folder/"calendar").open("rb") as lock:
        fcntl.flock(lock,(fcntl.LOCK_EX if write else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        s = restore(folder,repair=write,anchor=anchor)
        if write:
            w = Writer(folder,s)
            try:
                yield w
            finally:
                w.active = False
        else:
            yield s


def main(argv=None):
    import argparse
    p = argparse.ArgumentParser(allow_abbrev=False)
    opt = p.add_mutually_exclusive_group(required=True)
    opt.add_argument("--init",action="store_true")
    opt.add_argument("--feed",metavar="RUN")
    opt.add_argument("--status",metavar="RUN")
    p.add_argument("--anchor",help="check an independently saved prior head before use")
    args = p.parse_args(argv)
    ensure(args.anchor is None or (not args.init and re.fullmatch("[0-9a-f]{64}",args.anchor)),
           "invalid anchor")
    inputs("E3_PROTOCOL.md",PIN)
    if args.init:
        f = create(DATA)
        conf = read(f/"calendar")
        print(encoded(dict(calendar=conf,head=digest(conf))).decode(),end="")
        return
    run = args.feed or args.status
    ensure(type(run) is str and re.fullmatch("e3-local-[0-9a-f]{24}",run),"invalid run")
    with journal(DATA/run,write=bool(args.feed),anchor=args.anchor) as handle:
        if args.status:
            print(encoded(dict(summary=handle.summary(),events=handle.events)).decode(),end="")
            return
        while (line:=sys.stdin.buffer.readline(16385)):
            ensure(len(line)<=16384 and line.endswith(b"\n"),"one complete small record required")
            def unique(kv):
                ensure(len(dict(kv))==len(kv),"duplicate field")
                return dict(kv)
            x = json.loads(line,object_pairs_hook=unique)
            card = None if x=={"gap":handle.stream.t} and type(x["gap"]) is int else x
            ensure(card is None and x is not None or type(card) is dict,"explicit gap required")
            print(encoded(handle.submit(card)).decode(),end="",flush=True)


if __name__=="__main__":
    main()
