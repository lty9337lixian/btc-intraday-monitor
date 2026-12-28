"""Read small BTC-only recovery, timing and resource counters. No on-host files written."""
from contextlib import closing
from pathlib import Path
from collections import Counter
import json
import sqlite3
import sys
import time
import subprocess

root=Path(sys.argv[1])
start,stop=map(int,sys.argv[2:])
M=60000
now=time.time_ns()//1000000
if not (0<start<stop<now and stop-start<=7*86400000 and start%M==stop%M==0):
    raise ValueError("fixed closed slots only")

def open_db(name):
    db=sqlite3.connect((root/(name+'.sqlite')).as_uri()+'?mode=ro',uri=True,timeout=.25)
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA trusted_schema=OFF")
    return closing(db)

def command(*words):
    return subprocess.check_output(words,text=True,timeout=10)

out=dict(start=start,stop=stop,now=now)
with open_db("record") as c:
    out["runs"]=c.execute("SELECT started,stopped FROM runs WHERE started<? AND (stopped IS NULL OR stopped>=?) ORDER BY started",(stop,start)).fetchall()
    out["last_second"]=c.execute("SELECT t,ok FROM seconds ORDER BY t DESC LIMIT 1").fetchone()
    out["bars_by_day"]=[]
    for lo in range(start,stop,86400000):
        hi=min(stop,lo+86400000)
        both=[]
        for market in ("spot","perp"):
            both.append(set(row[0] for row in c.execute(
                "SELECT DISTINCT t FROM bars WHERE market=? AND t>? AND t<=? AND origin='ws' "
                "AND t%300000=0 AND t<=received AND received<=ready AND ready<=t+10000",
                (market,lo,hi)).fetchall()))
        slots=set(range((lo//300000+1)*300000,hi+1,300000))
        out["bars_by_day"].append(dict(start=lo,stop=hi,total=len(slots),spot=len(both[0]),perp=len(both[1]),
                                      both=len(both[0]&both[1]),bad=sorted(slots-(both[0]&both[1]))))
    out["archive_day"]=list(c.execute("SELECT (CAST(substr(name,1,13) AS INTEGER)-?)/86400000,count(*),sum(length) "
                                    "FROM files WHERE name>=? AND name<? GROUP BY 1",(start,str(start),str(stop))))
    out["gap_points"]=list(c.execute("SELECT t FROM decisions WHERE version='btc-5m-v1' AND result='gap' AND t>? AND t<=? ORDER BY t",
                                      (start,stop)))
    out["near_restart"]=[]
    for new,_ in out["runs"][1:]:
        prev=c.execute("SELECT t FROM seconds WHERE t<? ORDER BY t DESC LIMIT 1",(new//1000*1000,)).fetchone()
        after=c.execute("SELECT t FROM seconds WHERE t>=? AND ok=1 ORDER BY t LIMIT 1",(new//1000*1000,)).fetchone()
        out["near_restart"].append(dict(started=new,prior=prev,next_good=after))
with open_db("review") as c:
    out["latest"]=c.execute("SELECT end,visible FROM cards WHERE version='btc-review-1m-v1' ORDER BY end DESC LIMIT 1").fetchone()
    out["interruptions"]=list(c.execute("SELECT first_end,last_end,observed FROM interruptions WHERE version='btc-review-1m-v1' AND first_end<=? AND last_end>?",(stop,start)))
    out["plan"]=[x[3] for x in c.execute("EXPLAIN QUERY PLAN SELECT channel,seq,end,received,ready,parent,payload FROM evidence WHERE run=? AND end BETWEEN ? AND ? AND channel IN (?,?) AND ready<=? AND received<=? ORDER BY end DESC,seq DESC",("x",start,start+3*M,"spot_bar","spot_check",now,now))]
with open_db("trades") as c:
    out["tails"]={m:c.execute("SELECT last_ms,ready FROM blocks WHERE market=? ORDER BY last_ms DESC LIMIT 1",(m,)).fetchone() for m in ("spot","perp")}
    out["holes"]=list(c.execute("SELECT market,count(*),sum(hi-lo+1),max(hi-lo+1) FROM holes WHERE noticed>=? AND noticed<? GROUP BY market",(start,stop)))
    out["largest"]={m:list(c.execute("SELECT before_ms,after_ms,hi-lo+1 FROM holes WHERE market=? AND noticed>=? AND noticed<? ORDER BY hi-lo DESC LIMIT 5",(m,start,stop))) for m in ("spot","perp")}
out["boot_ms"]=int(next(line.split()[1] for line in Path("/proc/stat").read_text().splitlines() if line.startswith("btime ")))*1000
unit="btc-intraday.service"
out["service"]=dict(line.split("=",1) for line in command("systemctl","show",unit,"--property=MainPID,NRestarts,ActiveState,ExecMainStartTimestamp,MemoryPeak,MemoryHigh,MemoryMax").splitlines())
out["lifecycle"]=[]
for line in command("journalctl","-u",unit,"--since","@"+str(start//1000),"--no-pager","-q","-o","json","--output-fields=MESSAGE,_COMM","--grep=^(Starting |Started |Stopped |Stopping |Failed |.*(Deactivated successfully|Main process exited|Failed with result|Scheduled restart job))","-n","64").splitlines():
    x=json.loads(line)
    if x.get("_COMM")=="systemd":
        msg=x.get("MESSAGE","")
        tag=next((k for k in ("Starting ","Started ","Stopping ","Stopped ","Failed ","Deactivated successfully","Main process exited","Failed with result","Scheduled restart job") if k in msg),None)
        if tag: out["lifecycle"].append([int(x["__REALTIME_TIMESTAMP"])//1000,tag.strip()])
print(json.dumps(out,indent=2))
