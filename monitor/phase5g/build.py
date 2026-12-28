"""Local only. No installer, package download, primary DB, hidden inputs or recursive copy."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path
import re

from .guard import require
from .probe import PIN

BASE = Path(__file__).resolve().parents[2]
DEST = BASE/"runtime/phase5g_20261225"
SOURCES = ("__init__", "guard", "sequence", "ledger", "replay", "probe", "transport", "service")
RELEASE = "/opt/btc-depth-continuation/releases/5g-v1"
AMOUNT = "f24b3cc59a2c5ab3c514d0b3259ae2d4e6a8106b5b7d32dae97637b35feb935c"


def source(key, expected=None):
    p = BASE/key
    require(p.resolve(strict=True) == p and p.is_file() and p.stat().st_size <= 2**20,
            "unexpected_source")
    data = p.read_bytes()
    require(expected is None or sha256(data).hexdigest() == expected, "source_changed")
    return data


def book_module(release):
    # Retain the exact published 5A Book implementation and its bounded number parser.
    # Drop Archive, database imports, and every 5A client/collector entry point.
    depth = source("monitor/depth.py", release["monitor/depth.py"]).decode()
    feed = source("monitor/feed.py").decode()
    amount, = [ast.get_source_segment(feed, n) for n in ast.parse(feed).body
               if isinstance(n, ast.FunctionDef) and n.name == "amount"]
    require(sha256(amount.encode()).hexdigest() == AMOUNT, "changed_amount")
    raw = depth[depth.index("class Gap("):depth.index("def refreshed(")]
    return ('import hashlib, json\nfrom decimal import Decimal\nSYMBOL = "BTCUSDT"\n\n'
            + amount + "\n\n" + raw).encode()


def unit(preflight):
    action = "preflight" if preflight else "collect"
    mode = ("Type=oneshot\nPrivateNetwork=yes\nRestrictAddressFamilies=AF_UNIX\n"
            if preflight else
            "Type=simple\nStateDirectory=btc-depth-continuation\nStateDirectoryMode=0700\n"
            "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6\nSocketBindDeny=any\n")
    return f"""[Unit]
Description=BTCUSDT USD-M depth continuation {action} (independent 5G)
After=btc-intraday.service network-online.target time-sync.target

[Service]
{mode}DynamicUser=yes
User=btc-intraday
WorkingDirectory={RELEASE}
ExecStart=/usr/bin/env -i PATH=/usr/bin:/bin LANG=C.UTF-8 /opt/btc-depth-continuation/venv/bin/python -I -B -u {RELEASE}/launcher.py --{action}
BindReadOnlyPaths=/var/lib/private/btc-intraday/live:/run/btc-depth-5a-input
ReadOnlyPaths=/opt/btc-intraday-monitor /var/lib/private/btc-intraday
ReadOnlyPaths=/etc/btc-depth-continuation /opt/btc-depth-continuation
InaccessiblePaths=-/run/credentials
Restart=no
TimeoutStopSec=20s
UMask=0077
Nice=19
CPUWeight=5
CPUQuota=8%
IOWeight=5
IOSchedulingClass=idle
OOMScoreAdjust=900
MemoryHigh=64M
MemoryMax=96M
TasksMax=16
LimitNOFILE=64
NoNewPrivileges=yes
CapabilityBoundingSet=
AmbientCapabilities=
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectClock=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectKernelLogs=yes
ProtectControlGroups=yes
ProtectProc=invisible
RestrictNamespaces=yes
RestrictSUIDSGID=yes
LockPersonality=yes
SystemCallArchitectures=native
""".encode()


def payload():
    published = source("docs/runbooks/server_phase5a_20261214.sha256", PIN)
    release = {name:h for h, name in (line.split() for line in published.decode().splitlines())}
    files = {f"monitor/phase5g/{k}.py":source(f"monitor/phase5g/{k}.py") for k in SOURCES}
    files.update({
        "launcher.py":source("monitor/phase5g/launcher.py"),
        "requirements.txt":source("requirements.txt", release["requirements.txt"]),
        "monitor/__init__.py":source("monitor/__init__.py", release["monitor/__init__.py"]),
        "monitor/depth.py":book_module(release),
        "btc-depth-preflight.service":unit(True),
        "btc-depth-continuation.service":unit(False),
    })
    for name, data in files.items():
        if name.endswith(".py"):
            compile(data, name, "exec")
    return files


def build(name):
    require(type(name) is str and re.fullmatch(r"[A-Za-z0-9_-]{1,48}", name), "bad_candidate_name")
    require(DEST.resolve(strict=True) == DEST and DEST.is_dir(), "unexpected_runtime")
    files = payload()
    meta = dict(version="btc-depth-continuation-v1", source_5a=PIN, amount_sha256=AMOUNT,
                files={key:sha256(value).hexdigest() for key,value in files.items()})
    manifest = json.dumps(meta, sort_keys=True, indent=2).encode()
    folder = DEST/name
    folder.mkdir(mode=0o700)
    for key, data in {**files, "candidate.json":manifest}.items():
        p = folder/key
        p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(p.parent.resolve(strict=True) == p.parent, "unsafe_destination")
        with p.open("xb") as f:
            f.write(data)
    return sha256(manifest).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name")
    print("candidate_sha256", build(parser.parse_args().name))
