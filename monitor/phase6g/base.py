"""File guardrails shared by the three local studies."""
from hashlib import sha256
from pathlib import Path
from ..phase6f.base import ROOT as OLD, ensure, strict_json, encoded, locked, publish

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT/"docs/runbooks/phase6g_20261226"
DATA = ROOT/"runtime/phase6g_20261226"
OLD_PIN = "933b422d2cbcd1526d8a554ab97e04bbed766be6814bd4a863c692a2ac797c62"


def baseline():
    lines = locked(OLD/"docs/runbooks/phase6f_20261226/SHA256SUMS",OLD_PIN,65536)
    for row in lines.decode().splitlines():
        h,n = row.split("  ")
        if n.startswith("monitor/"):
            locked(OLD/n,h,131072)


def check(f,data,record=False):
    ensure(f.parent in (DOC,DATA) and f.resolve()==f and not f.is_symlink(),"path")
    if f.exists():
        locked(f,sha256(data).hexdigest(),len(data))
    else:
        ensure(record,"missing output")
        publish(f,data)
