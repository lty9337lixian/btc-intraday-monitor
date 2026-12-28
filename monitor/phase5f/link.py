"""Bounded same-peer check after a slow link. Synthetic bytes only, no backup or resumption."""
import argparse
import json
import os
from pathlib import Path
import random
import subprocess
import time

from . import cold,trial
from .wire import ensure,digest,fetch,public_error,HEX,MIB

SIZES=(256*1024,2*MIB)
LIMIT=45
REMOTE="""
import random
from pathlib import Path
def remnants(old):
    # Only our scratch prefix and the time of this trial. No file contents or names returned.
    tmp=Path("/var/tmp")
    ensure(tmp.resolve(strict=True)==tmp and tmp.is_dir(),"scratch volume mismatch")
    with os.scandir(tmp) as entries:
        return sum(1 for e in entries if e.name.startswith("btc-5f-db-")
                   and e.stat(follow_symlinks=False).st_ctime_ns//1000000>=old-30000)

class ProbeGuard(Guard):
    def poll(self,*args,**kwargs):
        super().poll(*args,**kwargs)
        ensure(not WATCH_ROWS[-1]["pending"],"unresolved trade gap")

def probe():
    protect()
    ident=service()
    ensure(check_owner(ident)==EXPECTED,"baseline identity changed")
    count=remnants(STARTED)
    head(sys.stdout.buffer,dict(scratch_since_start=count))
    if count:return
    g=ProbeGuard(passive=True)
    ensure(g.binding==EXPECTED,"baseline identity changed")
    data=random.Random(20261226).randbytes(LENGTH)
    head(sys.stdout.buffer,dict(size=LENGTH))
    g.send(sys.stdout.buffer,data)
    g.poll(force=True)
    ensure(g.binding==EXPECTED,"baseline identity changed")
    head(sys.stdout.buffer,dict(complete=digest(data),rows=WATCH_ROWS))

try:probe()
except Exception as e:
    head(sys.stdout.buffer,dict(halt=public_error(e)))
    raise SystemExit(2)
"""


def source(binding,start,n):
    ensure(type(binding) is str and HEX.fullmatch(binding) and type(start) is int and start>0
           and type(n) is int and n in SIZES,"invalid link request")
    parts=[cold.source_text("monitor/phase5e/probe.py",cold.PROBE_SHA)]
    for part in ("wire","watch","remote"):
        parts.append(cold.source_text("monitor/phase5f/"+part+".py",cold.SOURCE_LOCK[part]))
    parts.extend([f"EXPECTED=WATCH_BINDING={binding!r}",f"STARTED={start}",f"LENGTH={n}",REMOTE])
    body="\n".join(parts).encode()
    compile(body,"bounded-diagnostic","exec")
    return body


def invocation(neutral):
    # One connection only. Host, authentication, QoS of other clients, and route are untouched.
    needle="/usr/bin/ssh "
    timer="/usr/bin/timeout 14400 "
    ensure(type(neutral) is bool and cold.COMMAND.count(needle)==cold.COMMAND.count(timer)==1,
           "unexpected transport")
    # No remote temporary output exists in this diagnostic. Bound both ends separately.
    cmd=cold.COMMAND.replace(timer,"/usr/bin/timeout -s KILL 40 ")
    return cmd.replace(needle,needle+"-o IPQoS=none ") if neutral else cmd


def measure(stream,n,binding):
    first=fetch(stream)
    ensure(type(first.get("scratch_since_start")) is int and first=={"scratch_since_start":0},
           "unresolved temporary copy")
    ensure(fetch(stream)==dict(size=n),"unexpected test size")
    start=time.monotonic()
    data=cold.AttendedReader(stream).read(n)
    elapsed=time.monotonic()-start
    ensure(elapsed>0 and data==random.Random(20261226).randbytes(n),"test bytes changed")
    end=fetch(stream)
    ensure(end["complete"]==digest(data) and len(end["rows"])>=2,"incomplete link test")
    ensure(all(row["pending"]==0 for row in end["rows"]),"unresolved trade gap")
    summary=trial.validate_window(end["rows"],binding)
    return dict(size=n,elapsed=round(elapsed,4),KiB_s=round(n/1024/elapsed,2),
                scratch_since_start=0,min_valid=summary["min_valid"],max_queue=summary["max_queue"],
                at=summary["last"],binding=binding,transfer_authorised=False)


def run(store,*,neutral=False,large=False):
    from threading import Timer,Event
    ensure(store.root==cold.BASE and cold.digest(cold.read_file(cold.ROOT/"deploy/client.zsh",65536))
           ==cold.CLIENT_SHA,"unverified transport")
    with store.lock("trial"),store.lock("daily"),store.lock("transfer"):
        folder=store.root/"trial"
        slot=trial.beijing_day(cold.timestamp())
        prior=folder/f"{slot}-databases"
        ensure(not os.path.lexists(str(prior)+".ok") and not os.path.lexists(str(prior)+".retry"),
               "not an interrupted first attempt")
        item=json.loads(cold.read_file(prior,1024))
        fail=json.loads(cold.read_file(Path(str(prior)+".failed"),1024))
        ensure(item["baseline"]==fail["baseline"] and item["action"]=="db"
               and fail["reason"] in {"truncated payload","remote transfer failed"}
               and item["at"]<=fail["at"]<cold.timestamp(),"wrong failure type")
        previous,_=trial.read_baseline(folder,item["baseline"],limit=False)
        ensure(trial.beijing_day(previous["first"])==slot,"wrong date")
        binding=previous["binding"]
        n=SIZES[int(large)]
        payload=source(binding,item["at"],n)
        expired=Event()
        with subprocess.Popen(["/bin/zsh","-f","-c",invocation(neutral)],stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,cwd=cold.ROOT) as proc:
            def stop():
                expired.set()
                proc.kill()
            timer=Timer(LIMIT,stop)
            timer.start()
            try:
                proc.stdin.write(payload)
                proc.stdin.close()
                result=measure(proc.stdout,n,binding)
                ensure(not proc.stdout.read(1) and proc.wait(timeout=5)==0 and not expired.is_set(),
                       "remote transfer failed")
            except BaseException:
                proc.kill()
                raise
            finally:
                timer.cancel()
                timer.join()
        result["neutral"]=neutral
        key=trial.store_result(folder,dict(action="synthetic_link",slot=slot,result=result))
        return dict(result,receipt=key)


def main():
    os.umask(0o077)
    cli=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    cli.add_argument("--neutral",action="store_true")
    cli.add_argument("--large",action="store_true")
    a=cli.parse_args()
    try:
        print(json.dumps(run(cold.Store(),neutral=a.neutral,large=a.large)))
    except Exception as exc:
        code="unresolved temporary copy" if str(exc)=="unresolved temporary copy" else public_error(exc)
        print("link_halted",code)
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
