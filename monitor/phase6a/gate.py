"""Mandatory preflight for archive and study commands, independent of the frozen pilot."""
from hashlib import sha256
import json

from . import pilot

FREEZE = "4f6b5ad92a45db74d94b0a73c701756fea0caf03b02ecb05e36407be78411164"
RECEIPT = "6149e2418f9d8a5d7a773db9a1f6eb1132cd60b720a8e2042135b361e2de7c8b"


def pinned(name, expected):
    path = pilot.HERE / name
    if path.resolve() != path or not path.is_file():
        raise ValueError("invalid frozen path: " + name)
    data = path.read_bytes()
    if sha256(data).hexdigest() != expected:
        raise ValueError("frozen bytes differ: " + name)
    return data


def preflight():
    pinned("freeze.sha256", FREEZE)
    expected = json.loads(pinned("pilot.json", RECEIPT))
    result = pilot.replay()
    if result.get("freeze_sha256") != FREEZE or result != expected:
        raise ValueError("pilot rerun differs from the pinned pilot receipt")
    pinned("freeze.sha256", FREEZE)
    pinned("pilot.json", RECEIPT)
    return result


if __name__ == "__main__":
    print(json.dumps(preflight(), sort_keys=True, ensure_ascii=False, indent=2, allow_nan=False))
