"""Small bounded messages over a pinned SSH transport. Shared stdlib only."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import sys
import time
from contextlib import closing
from hashlib import sha256

GIB=1024**3
MIB=1024**2
CHUNK=MIB
LINE=16*MIB
HEX=re.compile("[0-9a-f]{64}")
SEG=re.compile(r"[0-9]{13}-[0-9a-f]{12}\.ndjson\.gz")
DBS=("review.sqlite","record.sqlite","trades.sqlite")


def ensure(value,why):
    if not value:
        raise ValueError(why)


# Only fixed codes are permitted across the transport and in the local status.
PUBLIC_FAILURES={
    "private view required","shared mount namespace","writable source",
    "collector health","invalid clock","clock gap","unhealthy trades","paused trades",
    "lane identity","trade backlog or delay","sampler delayed","book or archive stale",
    "archive limit unavailable","minute delay or gap","stale minute","recent trade gap",
    "recent collector warning","collector changed","baseline identity changed","unresolved trade gap",
    "database changed","unheld database","host pressure","memory pressure","load pressure",
    "already busy WAL","WAL pressure","disk guard","scratch volume mismatch","low disk",
    "read view deadline","writer quota reserve","snapshot reserve","backup time",
    "slow telemetry","stale telemetry","minute publication overdue","damaged rescue prefix",
    "truncated or oversized header","truncated payload","remote transfer failed","insufficient local space",
    "expired baseline","check previous attempt before retry","attempt exhausted",
    "step already completed","monitoring interruption","incomplete observation",
    "invalid baseline choice","cloud or nonlocal volume","sync provider detected",
    "database schema mismatch","wrong BTC review origin","stale or future review card",
    "sqlite integrity","historical row changed","untrusted clock","recent decision gap",
    "sqlite busy","source readonly failure","sqlite error","remote failure"
}


def public_error(exc):
    if isinstance(exc,sqlite3.Error):
        return {"SQLITE_BUSY":"sqlite busy","SQLITE_READONLY":"source readonly failure"}.get(
            getattr(exc,"sqlite_errorname",None),"sqlite error")
    return str(exc) if str(exc) in PUBLIC_FAILURES else "remote failure"


def exact(p):
    s=p.lstat()
    ensure(stat.S_ISREG(s.st_mode) and s.st_nlink==1 and p.resolve(strict=True)==p,"unsafe file")
    return s


def encode(o):
    return json.dumps(o,sort_keys=True,allow_nan=False,separators=(",",":")).encode()


def digest(b):
    return sha256(b).hexdigest()


def head(stream,obj):
    h=encode(obj)
    ensure(len(h)<LINE,"header size")
    stream.write(h+b"\n")
    stream.flush()


def fetch(stream):
    b=stream.readline(LINE+1)
    ensure(0<len(b)<=LINE and b.endswith(b"\n"),"truncated or oversized header")
    x=json.loads(b)
    if type(x) is dict and set(x)=={"halt"}:
        raise ValueError(x["halt"] if x["halt"] in PUBLIC_FAILURES else "remote failure")
    ensure(type(x) is dict and encode(x)+b"\n"==b,"bad frame")
    return x


def checked(item):
    ensure(type(item) in (tuple,list) and len(item)==3,"bad file record")
    key,n,h=item
    ensure(type(key) is str and SEG.fullmatch(key) and type(n) is int and 0<n<=64*MIB
           and type(h) is str and HEX.fullmatch(h),"invalid registered segment")
    return [key,n,h]


def catalogue(rows):
    ensure(type(rows) is list and 0<len(rows)<=75000,"segment count")
    items=[checked(r) for r in rows]
    ensure(all(a[0]<b[0] for a,b in zip(items,items[1:])),"unordered or duplicate segments")
    return items
