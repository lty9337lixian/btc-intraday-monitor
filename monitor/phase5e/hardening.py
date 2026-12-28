"""Mechanical overlays for the pinned release only. No change to rule versions."""
from .build import replace, project_source


def harden(out):
    def patch(file,old,new):
        out[file]=replace(out[file].decode(),old,new).encode()
    out["monitor/reliability.py"]=project_source("reliability.py")
    patch("monitor/backfill.py",'quoteQty=fields[3].decode("ascii")',
          'quoteQty=daily_quote(fields[3])')
    patch("monitor/backfill.py","from .storage import DATA",
          "from .storage import DATA\nfrom .reliability import daily_quote")
    patch("monitor/depth.py",'        self.dir.mkdir(exist_ok=True)\n        self.written=sum(x.stat().st_size for x in self.dir.glob("*.gz"))',
          """        from .reliability import inventory
        self.written=inventory(db,self.dir)""")
    patch("monitor/capture.py","        checked=0","        checked=None")
    patch("monitor/capture.py","            if ts-checked>=5000:",
          """            check_at=time.monotonic_ns()
            if checked is None or check_at-checked>=5_000_000_000:""")
    patch("monitor/capture.py","                checked=ts","                checked=check_at")
    patch("monitor/capture.py","asyncio.sleep(max(.02,(ts//1000*1000+1100-now_ms())/1000))",
          "asyncio.sleep(min(1.1,max(.02,(ts//1000*1000+1100-now_ms())/1000)))")
    patch("monitor/capture.py",'''                    self.db.issue("disk","low_space_stop")
                    self.stop.set()
                    return''','''                    from .reliability import LowSpace
                    self.db.issue("disk","low_space_stop")
                    raise LowSpace()''')
    patch("monitor/run.py","import argparse","import argparse\nimport errno\nfrom .reliability import LowSpace, precheck")
    patch("monitor/run.py","    heatmap = Heatmap(DATA)","    precheck(DATA,seconds)\n    heatmap = Heatmap(DATA)")
    patch("monitor/run.py",'''        await web.TCPSite(runner, "127.0.0.1", port).start()
        print(f"本机观察页 http://127.0.0.1:{port}/",flush=True)''',
          '''        try:
            await web.TCPSite(runner, "127.0.0.1", port).start()
        except OSError as exc:
            if exc.errno!=errno.EADDRINUSE:
                raise
            print("dashboard_unavailable: 地址已占用，采集保留，勿信任此端口的网页",flush=True)
        else:
            print(f"本机观察页 http://127.0.0.1:{port}/",flush=True)''')
    patch("monitor/run.py","    asyncio.run(main(args.port,None if args.continuous else args.seconds))",
          '''    try:
        asyncio.run(main(args.port,None if args.continuous else args.seconds))
    except LowSpace:
        print("low_space_stop: 磁盘保护停机，须人工核实可用空间",flush=True)
        raise SystemExit(75)''')
    patch("deploy/btc-intraday.service","Restart=on-failure",
          "Restart=on-failure\nRestartPreventExitStatus=75")
    # Old test uses 2026-12-13 data with the day-of-execution clock. Keep assertions unchanged.
    patch("tests/test_raw_trades.py","    async def asyncSetUp(self):",
          '''    async def asyncSetUp(self):
        self.enterContext(patch("time.time_ns",return_value=(T+10000)*1000000))''')
