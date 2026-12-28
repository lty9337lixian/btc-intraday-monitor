"""Local, add-only artefacts."""
from hashlib import sha256
import json
from pathlib import Path

from ..phase6e.base import encoded, ensure, locked
from ..phase6e.witness import publish

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs/runbooks/phase6f_20261226"
DATA = ROOT / "runtime/phase6f_20261226"


def strict_json(body):
    def unique(items):
        ensure(len(items) == len(dict(items)), "duplicate key")
        return dict(items)
    def reject(_):
        raise ValueError("nonfinite")
    return json.loads(body, object_pairs_hook=unique, parse_constant=reject)


def check(f, body, record=False):
    ensure(f.parent in (DOC, DATA) and f.resolve() == f and not f.is_symlink(), "location")
    if f.exists():
        locked(f, sha256(body).hexdigest(), len(body))
    else:
        ensure(record, "missing local result")
        publish(f, body)
