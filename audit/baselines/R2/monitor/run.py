"""One process owns the loopback dashboard and one bounded or continuous capture."""
import argparse
import errno
from .reliability import LowSpace, precheck
import asyncio
from datetime import datetime,timezone
import os
from aiohttp import web
from .storage import DATA, DB
from .dashboard import make_app
from .capture import record
from .heatmap import Heatmap
from .report import health
from .storage import encode


async def main(port,seconds):
    os.umask(0o077)
    precheck(DATA,seconds)
    heatmap = Heatmap(DATA)
    runner = web.AppRunner(make_app(DATA,port,heatmap), access_log=None)
    await runner.setup()
    try:
        try:
            await web.TCPSite(runner, "127.0.0.1", port).start()
        except OSError as exc:
            if exc.errno!=errno.EADDRINUSE:
                raise
            print("dashboard_unavailable: 地址已占用，采集保留，勿信任此端口的网页",flush=True)
        else:
            print(f"本机观察页 http://127.0.0.1:{port}/",flush=True)
        await record(DATA,seconds,heatmap)
    finally:
        await runner.cleanup()
    if seconds is None:
        return
    db=DB(DATA,readonly=True)
    try:
        folder=DATA/"reports"
        folder.mkdir(exist_ok=True)
        stamp=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        with (folder/(stamp+".json")).open("x") as f:
            f.write(encode(health(db))+"\n")
    finally:
        db.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--port",default=8769,type=int)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--seconds",default=86400,type=int)
    mode.add_argument("--continuous", action="store_true", help="server service with daily quality reports")
    args=parser.parse_args()
    if not 1<=args.seconds<=604800:
        parser.error("seconds must be 1..604800")
    try:
        asyncio.run(main(args.port,None if args.continuous else args.seconds))
    except LowSpace:
        print("low_space_stop: 磁盘保护停机，须人工核实可用空间",flush=True)
        raise SystemExit(75)
