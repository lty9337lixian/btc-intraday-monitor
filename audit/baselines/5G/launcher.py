"""Read-only isolated launcher. The installed manifest pin lives outside the payload."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

RELEASE = Path("/opt/btc-depth-continuation/releases/5g-v1")
TRUST = Path("/etc/btc-depth-continuation/5g-v1.sha256")
ORIGIN = "ea0d840d8295be0370e49ce20f7039b5bb78c8346cc0e90117ecf789f37d051c"
AMOUNT = "f24b3cc59a2c5ab3c514d0b3259ae2d4e6a8106b5b7d32dae97637b35feb935c"
MODULES = ("__init__", "guard", "sequence", "ledger", "replay", "probe", "transport", "service")
FILES = {"launcher.py", "requirements.txt", "monitor/__init__.py", "monitor/depth.py",
         "btc-depth-continuation.service", "btc-depth-preflight.service",
         *(f"monitor/phase5g/{name}.py" for name in MODULES)}
DIRS = {"monitor", "monitor/phase5g"}


def _readonly(path):
    st = path.lstat()
    if (st.st_uid != 0 or st.st_mode & 0o022 or path.resolve(strict=True) != path
            or not os.statvfs(path).f_flag & os.ST_RDONLY):
        raise ValueError("untrusted_installation")


def _file(path, maximum):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or not 0 < st.st_size <= maximum:
        raise ValueError("nonregular_package_file")
    return path.read_bytes()


def trust():
    for path in (TRUST.parent, TRUST, RELEASE.parent, RELEASE):
        _readonly(path)
    pin = _file(TRUST, 65)
    if not re.fullmatch(rb"[0-9a-f]{64}\n?", pin):
        raise ValueError("missing_independent_pin")
    return pin.strip().decode("ascii")


def verify(root, expected=None):
    """Without the independent pin this verifies a local inventory only, never launches."""
    if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir():
        raise ValueError("manifest_path")
    expected_tree = DIRS | FILES | {"candidate.json"}
    seen = set()
    for parent in (root, root/"monitor", root/"monitor/phase5g"):
        for path in parent.iterdir():
            key = path.relative_to(root).as_posix()
            if (key not in expected_tree or path.is_symlink()
                    or (path.is_dir() if key in DIRS else path.is_file()) is not True):
                raise ValueError("unregistered_entry")
            if expected is not None:
                _readonly(path)
            seen.add(key)
    if seen != expected_tree:
        raise ValueError("incomplete_tree")
    content = _file(root/"candidate.json", 65536)
    pin = hashlib.sha256(content).hexdigest()
    if expected is not None and pin != expected:
        raise ValueError("untrusted_manifest")
    data = json.loads(content)
    if (type(data) is not dict or set(data) != {"files","version","source_5a","amount_sha256"}
            or data["version"] != "btc-depth-continuation-v1" or data["source_5a"] != ORIGIN
            or data["amount_sha256"] != AMOUNT or type(data["files"]) is not dict
            or set(data["files"]) != FILES
            or json.dumps(data,sort_keys=True,indent=2).encode() != content):
        raise ValueError("manifest_identity")
    for key, recorded in data["files"].items():
        if hashlib.sha256(_file(root/key, 2**20)).hexdigest() != recorded:
            raise ValueError("package_changed")
    return pin


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--verify-package", action="store_true")
    modes.add_argument("--preflight", action="store_true")
    modes.add_argument("--collect", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    if args.verify_package:
        print("candidate_sha256", verify(root))
        return 0
    if (sys.argv[1:] not in (["--collect"], ["--preflight"]) or root != RELEASE
            or not sys.flags.isolated or not sys.dont_write_bytecode):
        return 78
    verify(root, trust())
    sys.path.insert(0, str(root))
    from monitor.phase5g.service import main as entry
    return entry()


if __name__ == "__main__":
    raise SystemExit(main())
