"""Read just BTC process counters, storage and fixed-window quality. No server writes."""
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.request

M=60000


def audit(root,start,stop):
    now=time.time_ns()//1000000
    if (start%M or stop%M or not 0<start<stop<=now-15_000 or stop-start>3*1440*M):
        raise ValueError("expected fixed closed minutes")
    unit="btc-intraday.service"
    def command(*args):
        return subprocess.check_output(args,text=True,timeout=10).strip()
    def counters(file):
        return {k:int(n) for k,n in (r.split() for r in file.read_text().splitlines())}
    def ro(name):
        c=sqlite3.connect((root/(name+'.sqlite')).as_uri()+"?mode=ro",uri=True,timeout=.3)
        c.execute("PRAGMA query_only=ON")
        return c
    def sizes(name):
        x={}
        for suffix in ("","-shm","-wal","-journal"):
            try:
                x[suffix or "main"]=(root/(name+".sqlite"+suffix)).stat().st_size
            except FileNotFoundError:
                if not suffix:
                    raise
        return dict(parts=x,total=sum(x.values()))
    if Path.cwd().resolve().parent!=Path("/opt/btc-intraday-monitor/releases"):
        raise ValueError("unexpected release directory")
    command("sha256sum","--quiet","-c","SHA256SUMS")
    identity=command("systemctl","show",unit,
                     "--property=MainPID,NRestarts,ActiveState,MemoryCurrent,MemoryPeak,"
                     "CPUUsageNSec,ExecMainStartTimestamp")
    service=dict(line.split("=",1) for line in identity.splitlines())
    cg=Path("/sys/fs/cgroup/system.slice")/unit
    snap=dict(start=start,stop=stop,checked=now,release=Path.cwd().name,service=service,
              manifest=hashlib.sha256(Path("SHA256SUMS").read_bytes()).hexdigest(),
              memory_events=counters(cg/"memory.events"),cpu=counters(cg/"cpu.stat"),
              ntp=command("timedatectl","show","-p","NTPSynchronized","--value"),
              free=shutil.disk_usage(root).free,storage={n:sizes(n) for n in ("review","record","trades")})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            "http://127.0.0.1:8769/api/state",timeout=4) as src:
        live=json.load(src)
    snap["api"]={k:bool(live.get(k)) for k in ("running","clock","primed","spot","perp","book","oi","mark")}
    with closing(ro("record")) as db:
        snap["runs"]=db.execute("SELECT started,stopped FROM runs WHERE started<? AND "
                                "(stopped IS NULL OR stopped>=?) ORDER BY started",(stop,start)).fetchall()
        snap["archive"]=json.loads(db.execute("SELECT body FROM status WHERE name='archive'").fetchone()[0])
        snap["registry"]=db.execute("SELECT count(*),sum(length) FROM files").fetchone()
        snap["issues"]={s+":"+r.split(":")[0]:n for s,r,n in db.execute(
            "SELECT source,substr(reason,1,instr(reason||':',':')-1),count(*) FROM issues "
            "WHERE stamp>=? AND stamp<? GROUP BY 1,2",(start,stop)).fetchall()}
        snap["seconds"]=[0,0]
        for lo in range(start,stop,15*M):
            n,g=db.execute("SELECT count(*),sum(ok) FROM seconds WHERE t>=? AND t<?",
                          (lo,min(stop,lo+15*M))).fetchone()
            snap["seconds"][0]+=n
            snap["seconds"][1]+=g or 0
        snap["decisions"]=dict(db.execute("SELECT result,count(*) FROM decisions WHERE version='btc-5m-v1' "
                                          "AND t>? AND t<=? GROUP BY 1",(start,stop)))
        snap["ready_by_10s"]={}
        for m in ("spot","perp"):
            snap["ready_by_10s"][m]=db.execute(
                "SELECT count(DISTINCT t) FROM bars WHERE market=? AND t>? AND t<=? AND origin='ws' "
                "AND t%300000=0 AND received>=t AND received<=ready AND ready<=t+10000",(m,start,stop)).fetchone()[0]
    with closing(ro("review")) as db:
        snap["cards"]=db.execute("SELECT count(*),count(visible),max(visible-end) FROM cards "
                                 "WHERE version='btc-review-1m-v1' AND end>? AND end<=?",(start,stop)).fetchone()
    return snap


if __name__=="__main__":
    print(json.dumps(audit(Path(sys.argv[1]),*map(int,sys.argv[2:])),indent=2))
