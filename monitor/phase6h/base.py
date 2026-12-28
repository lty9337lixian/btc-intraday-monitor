"""Common pins and create-only outputs for the isolated 6H study."""
from hashlib import sha256
from pathlib import Path
from ..phase6g import base as prior
from ..phase6g.base import ensure, locked, encoded, strict_json, publish

ROOT = Path(__file__).resolve().parents[2]
OLD = prior.ROOT
DOC = ROOT/"docs/runbooks/phase6h_20261226"
DATA_NAME = "btc-6h-local-20261226"


def data_location(root):
    directory = root.parent/DATA_NAME
    ensure(root.resolve()==root and root.is_dir()
           and (not directory.exists() or directory.is_dir())
           and not directory.is_symlink() and directory.resolve()==directory and directory!=root
           and all(not (p/".git").exists() and not (p/".git").is_symlink()
                   for p in (directory,*directory.parents)),"expected separate non-repository data directory")
    return directory


DATA = data_location(ROOT)


def evidence_file(name):
    # Resolve only the exact code, test, documentation and separate evidence prefixes.
    external = "../"+DATA_NAME+"/"
    if name.startswith(external):
        parent,tail=DATA,name[len(external):]
    else:
        ensure(name.startswith(("monitor/phase6h/","tests/phase6h/","docs/runbooks/phase6h_20261226/")),
               "unrecognized file group")
        parent,tail=ROOT,name
    ensure(all(part not in ("",".","..") for part in tail.split("/")),"noncanonical path")
    path=parent/tail
    ensure(path.is_relative_to(parent) and path.resolve()==path,"linked or outside file")
    return path


G_HASH = "8707820af1615d2a753dc9f045384832b39ceb219eefcd0f456e2c5350bfb74c"
H1 = "50d0df760ab67297fd1eb1e1139e2c179a0bcbc73bdbfdb5da7929234ee421b2"
LEGACY = "4f52939ce51033960e6ad9ec09e8a1ca126460df7b849d6ce4cb640838e0a9c9"


def index(path,pin):
    raw = locked(path,pin,65536)
    pairs = [s.split("  ") for s in raw.decode().splitlines()]
    result = {OLD/n:h for h,n in pairs}
    ensure(len(result)==len(pairs) and all(p.resolve()==p and p.is_relative_to(OLD)
                                          for p in result),"ambiguous or linked inputs")
    return result


def baseline():
    prior.baseline()
    entries = index(prior.DOC/"SHA256SUMS",G_HASH)
    for path,pin in entries.items():
        if path.is_relative_to(OLD/"monitor"):
            locked(path,pin,131072)
    return entries


def legacy():
    locked(DOC/"H1_PROTOCOL.md",H1,8192)
    baseline()
    files = index(DOC/"H1_legacy.sha256",LEGACY)
    for f,pin in files.items():
        if f.suffix==".py":
            locked(f,pin,131072)
    return {f:h for f,h in files.items() if f.suffix==".gz"}


def output(path,body,record=False):
    ensure(path.parent in (DOC,DATA) and path.resolve()==path and not path.is_symlink(),"output path")
    if path.exists():
        locked(path,sha256(body).hexdigest(),len(body))
    else:
        ensure(record,"missing artifact")
        publish(path,body)


def bucket(ms):
    hour = ms//3600000%24
    return "asia" if hour<7 else "europe" if hour<13 else "us" if hour<21 else "other"
