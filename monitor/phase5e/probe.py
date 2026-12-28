"""5E-1. Bounded status queries for the pinned BTC release; emit only market telemetry.

Standalone stdlib script. No subprocess that changes the service, no network, no DB migrations.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time

UNIT = "btc-intraday.service"
LIVE = Path("/var/lib/private/btc-intraday/live")
APP = Path("/opt/btc-intraday-monitor/current")
RELEASE = "20261214T054740Z-minute5a"
PIN = "ea0d840d8295be0370e49ce20f7039b5bb78c8346cc0e90117ecf789f37d051c"
VERSION = "btc-5e-probe-v1"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def service():
    keys = "ActiveState,SubState,User,MainPID,NRestarts,WorkingDirectory,InvocationID"
    raw = subprocess.check_output(
        ["/usr/bin/systemctl", "show", UNIT, "--property="+keys], timeout=3, text=True)
    props = dict(line.split("=", 1) for line in raw.splitlines())
    require(props["User"] == "btc-intraday" and props["WorkingDirectory"] == str(APP)
            and APP.resolve(strict=True) == APP.parent / "releases" / RELEASE
            and hashlib.sha256((APP/"SHA256SUMS").read_bytes()).hexdigest() == PIN,
            "wrong service or release")
    pid = int(props["MainPID"])
    require(pid > 1 and props["ActiveState"] == "active" and props["SubState"] == "running"
            and Path(f"/proc/{pid}/cwd").resolve(strict=True) == APP.resolve()
            and props["InvocationID"], "collector not running")
    require(Path("/var/lib/btc-intraday/live").resolve(strict=True) == LIVE
            and LIVE.resolve(strict=True) == LIVE
            and LIVE.stat().st_uid == Path(f"/proc/{pid}").stat().st_uid, "wrong live folder")
    return pid, props["InvocationID"], int(props["NRestarts"]), live_identity(
        APP, LIVE, Path(f"/proc/{pid}/fd"))


def live_identity(app, root, handles):
    """Check how storage.DATA resolves and which main database the process actually has open."""
    require((app/"runtime"/"live").resolve(strict=True)==root, "release points to another database")
    db=root/"record.sqlite"
    require(db.resolve(strict=True)==db and db.is_file(), "unexpected primary database")
    identity=db.stat()
    for path in handles.iterdir():
        try:
            st=path.stat()
        except FileNotFoundError:
            continue  # normal turnover of unrelated sockets / epoll fds
        if (st.st_dev,st.st_ino)==(identity.st_dev,identity.st_ino):
            return st.st_dev,st.st_ino
    raise ValueError("collector does not hold the expected primary database")


def millis():
    return time.time_ns()//1_000_000


def inspect(root):
    """Fast WAL snapshots only, separately per DB. Never use immutable on changing data."""
    started = time.monotonic()
    out = {"version":VERSION, "release":RELEASE, "start_ms":millis(),
           "free":shutil.disk_usage(root).free, "sizes":{}, "lanes":{}}
    for name in ("record", "trades", "review"):
        path = root / (name+".sqlite")
        trio = [path, Path(str(path)+"-wal"), Path(str(path)+"-shm")]
        require(all(p.resolve() == p and p.is_file() and p.stat().st_uid == root.stat().st_uid
                    for p in trio), "expected existing WAL database and sidecars")
        out["sizes"][name] = sum(p.stat().st_size for p in trio)
        deadline = time.monotonic()+.15
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=.03)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.set_progress_handler(lambda: int(time.monotonic() > deadline), 500)
            db.execute("BEGIN")
            def one(sql, args=()):
                return db.execute(sql, args).fetchone()
            if name=="record":
                for key in ("run","archive","clock","ticks_spot","ticks_perp","book"):
                    row=one("SELECT stamp,body FROM status WHERE name=?", (key,))
                    if row:
                        value=json.loads(row[1])
                        out[key]={k:value.get(k) for k in
                                  ("state","bytes","cap","event","published","backlog","rtt",
                                   "offset","start","continuous") if k in value}
                        out[key]["at"]=row[0]
                out["last_decision"]=one("SELECT t,result FROM decisions WHERE version=? "
                                         "ORDER BY t DESC LIMIT 1",("btc-5m-v1",))
                rows=db.execute("SELECT t,ok FROM seconds ORDER BY t DESC LIMIT 60").fetchall()
                out["latest_second"]=rows[0][0] if rows else None
                out["seconds_count"]=len(rows)
                out["valid_seconds"]=sum(r[1]==1 for r in rows)
                out["seconds_span"]=rows[0][0]-rows[-1][0] if rows else None
                out["last_clock_gaps"]=[r[0] for r in db.execute(
                    "SELECT t,body FROM seconds ORDER BY t DESC LIMIT 60")
                    if json.loads(r[1]).get("reason")=="clock"]
            elif name=="trades":
                for market in ("spot","perp"):
                    out["lanes"][market]=one(
                        "SELECT last_ms,received,ready FROM blocks WHERE market=? "
                        "AND ready IS NOT NULL ORDER BY last_id DESC LIMIT 1",(market,))
            else:
                out["latest_card"]=one("SELECT end,visible FROM cards WHERE version=? "
                    "AND visible IS NOT NULL ORDER BY end DESC LIMIT 1",("btc-review-1m-v1",))
    out["end_ms"]=millis()
    out["elapsed_ms"]=round((time.monotonic()-started)*1000)
    return out


def main():
    ident=service()
    report=inspect(LIVE)
    require(ident==service(),"service changed during probe")
    report.update(pid=ident[0], restarts=ident[2], same_process=True, manifest=PIN)
    print(json.dumps(report, separators=(",",":"), allow_nan=False))


if __name__=="__main__":
    main()
