"""Attended, single-connection, redacted diagnostic. No live DB copies or permanent changes."""
import argparse
import csv
import io
import json
import math
import os
import random
import re
import subprocess
import tempfile
import threading
import time
import zlib
from pathlib import Path

from . import cold,link,trial,remote
from .wire import digest,encode,ensure,fetch,public_error,MIB,HEX

WORK=cold.ROOT/"runtime/link_storage_20261226"
PRE="820f5ed2633ba531bbcefa344022be8302fc0ed0ad4a1682569d7e6e494cddcf"
PIN="eaf32e14085f821018fa1c145ab093f00863beb9eeae5d253ce555f73e734fb3"
MODES=("inspect","burst","paced","small")
SIZE=131072


def script(mode,binding):
    ensure(mode in MODES and HEX.fullmatch(binding),"bad mode")
    parts=[cold.source_text("monitor/phase5e/probe.py",cold.PROBE_SHA)]
    for name in ("wire","watch","remote"):
        parts.append(cold.source_text(f"monitor/phase5f/{name}.py",cold.SOURCE_LOCK[name]))
    parts.append(cold.source_text("monitor/phase5f/path_sample.py",PIN))
    parts.extend([f"WATCH_BINDING={binding!r}","try:","    protect()",
                  f"    sample({mode!r},WATCH_BINDING,{SIZE})",
                  "except Exception as e:","    head(sys.stdout.buffer,dict(halt=public_error(e)))",
                  "    raise SystemExit(2)"])
    src="\n".join(parts).encode()
    compile(src,"btc-link","exec")
    return src


def command():
    cmd=link.invocation(False)
    suffix="/usr/bin/python3 -I -B -'\n"
    ensure(cmd.endswith(suffix),"bad reader invocation")
    return cmd[:-len(suffix)]+"""/usr/bin/python3 -I -B - "$SSH_CONNECTION"'
"""


def mac_fields(text):
    it=csv.reader(io.StringIO(text))
    keys=next(it)
    matches=[dict(zip(keys,v)) for v in it if "Established" in v]
    if len(matches)!=1:return None
    record=matches[0]
    result={}
    for k in ("bytes_in","bytes_out","rx_ooo","rx_dupe","re-tx","rcvsize"):
        if record.get(k,"").isdecimal():result[k]=int(record[k])
    for k in ("rtt_avg","rtt_var"):
        m=re.fullmatch(r"(\d+(?:\.\d+)?) ms",record.get(k,""))
        if m:result[k+"_ms"]=float(m[1])
    return result if "bytes_in" in result else None


def local_observe(proc,done,rows):
    start=time.monotonic()
    for due in (0,1.,3.,6.,10.,16.,23.,30.):
        if done.wait(max(0,due+start-time.monotonic())) or proc.poll() is not None:break
        try:
            text=subprocess.check_output(["/usr/bin/nettop","-x","-L","1","-p",str(proc.pid),
                 "-m","tcp"],stderr=subprocess.DEVNULL,text=True,timeout=2)
            result=mac_fields(text)
            if result:rows.append(dict(dt_ms=round((time.monotonic()-start)*1000),**result))
        except (OSError,subprocess.SubprocessError,csv.Error,StopIteration,ValueError):
            pass


def validated(stream,mode,binding,callback):
    n=0 if mode=="inspect" else SIZE
    start=fetch(stream)
    ensure(start==dict(plan=mode,n=n),"wrong sample")
    callback()
    expected=digest(random.Random(7123).randbytes(n))
    ensure(fetch(stream)==dict(begin=expected),"invalid start")
    begin=time.monotonic()
    chunks=[]
    for i in range(n//16384):
        chunk=stream.read(16384)
        ensure(len(chunk)==16384,"truncated payload")
        chunks.append((time.monotonic(),chunk))
    duration=chunks[-1][0]-begin if chunks else None
    ensure(digest(b"".join(v for _,v in chunks))==expected,"wrong bytes")
    end=fetch(stream)
    ensure(end["end"]==expected and len(end["rows"])>=2
           and all(row["pending"]==0 for row in end["rows"]),"unresolved trade gap")
    stats=trial.validate_window(end["rows"],binding)
    last=end["rows"][-1]
    ensure(abs(cold.timestamp()-last["ms"])<=30000,"stale observation")
    def natural(x):
        return type(x) is int and 0<=x<2**63
    def real(x):
        return type(x) in (int,float) and 0<=x<2**63 and math.isfinite(x)
    disk=end["disk"]
    ensure(set(disk)=={"total","fs","same_scratch_device","main","inodes","available_inodes","readonly"}
           and disk["fs"] in ("ext2/ext3","xfs","btrfs","zfs","overlayfs","other")
           and disk["readonly"] is True and type(disk["same_scratch_device"]) is bool
           and all(natural(disk[k]) for k in ("total","inodes","available_inodes"))
           and disk["available_inodes"]<=disk["inodes"]
           and all(real(end[k]) for k in ("pipe_ms","generated_ms")),"bad disk or timings")
    for sizes in (last["sizes"],disk["main"]):
        ensure(set(sizes)=={"trades","review","record"} and all(natural(x) for x in sizes.values()),
               "bad sizes")
    ensure(all(natural(last[k]) for k in ("pid","restarts","started","raw","free","ms"))
           and all(r["archive"] in ("ok","full") and real(r["load"]) for r in end["rows"]),
           "bad guard data")
    allowed={"sendq","dt_ms","bytes_sent","bytes_acked","bytes_retrans","segs_out","data_segs_out",
             "unacked","lost","sacked","pmtu","mss","advmss","snd_wnd","cwnd","rto","backoff",
             "reord_seen","dsack_dups","notsent","rcv_space","retrans_total","rtt_ms","min_rtt_ms",
             "unavailable"}
    ensure(1<=len(end["tcp"])<=9 and all(set(s)<=allowed and
           all((v is True if k=="unavailable" else real(v)) for k,v in s.items())
           for s in end["tcp"]),"wrong metrics")
    info={k:last[k] for k in ("pid","restarts","started","archive","raw","sizes","free","ms")}
    return dict(mode=mode,size=n,observed=info,disk=end["disk"],binding=binding,
           guard=dict(first=stats["first"],last=stats["last"],samples=stats["observations"],
                      min_valid=stats["min_valid"],max_queue=stats["max_queue"],
                      load_max=stats["max_load"],archive_states=sorted({r["archive"] for r in end["rows"]})),
           read_ms=round(duration*1000,3) if duration else None,
           arrivals_16k_ms=[round(1000*(t-begin)) for t,_ in chunks],
           KiB_s=round(n/1024/duration,2) if duration else None,
           server_tcp=end["tcp"],server_pipe_ms=end["pipe_ms"],generation_ms=end["generated_ms"])


def run(mode):
    ensure(cold.digest(cold.read_file(cold.ROOT/"deploy/client.zsh",65536))==cold.CLIENT_SHA,
           "unverified transport")
    for k,h in [("link","25efce07f81bb2a4e33e3aa96c2d341cec17dbe71d4983b69a844d457392d2e1"),
                ("cold","fd48bf4b46007f9a71dd9e55aff31f49145ef4fcd3701156d7da32d5eb8cf893"),
                ("trial","b2af6e2016754c83f5fddceac3d539117bd37a4ade164f56d860ca8f338f7e3f")]:
        cold.source_text(f"monitor/phase5f/{k}.py",h)
    store=cold.Store()
    trial.local_volume(store.root)
    with store.lock("trial"),store.lock("daily"),store.lock("transfer"):
        base,_=trial.read_baseline(store.root/"trial",PRE,limit=False)
        payload=script(mode,base["binding"])
        rows=[]
        done=threading.Event()
        start=time.monotonic()
        with subprocess.Popen(["/bin/zsh","-f","-c",command()],stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,cwd=cold.ROOT) as p:
            killer=threading.Timer(55,p.kill)
            observer=threading.Thread(target=local_observe,args=(p,done,rows))
            killer.start()
            try:
                p.stdin.write(payload)
                p.stdin.close()
                out=validated(p.stdout,mode,base["binding"],observer.start)
                ensure(not p.stdout.read(1) and p.wait(timeout=5)==0,"remote transfer failed")
            except BaseException:
                p.kill()
                raise
            finally:
                done.set()
                killer.cancel()
                killer.join()
                if observer.ident is not None:observer.join()
        return dict(out,mac_tcp=rows,session_s=round(time.monotonic()-start,2))


def local():
    root=cold.private(WORK/"lab")
    rng=random.Random(7123)
    start=time.monotonic()
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        for i in range(8):
            raw=rng.randbytes(MIB)
            blob=zlib.compress(raw,1)
            p=Path(tmp)/str(i)
            cold.fresh(p,zlib.decompress(blob))
            ensure(cold.hashfile(p)==digest(raw),"local data error")
    elapsed=time.monotonic()-start
    class G:
        deadline=0
        def poll(self):pass
    start=time.monotonic()
    remote.Guard.send(G(),io.BytesIO(),raw)
    return dict(mode="local",verified_bytes=8*MIB,disk_and_cpu_s=round(elapsed,5),
                loop_one_mib_s=round(time.monotonic()-start,5))


def main():
    cli=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    cli.add_argument("mode",choices=(*MODES,"local"))
    mode=cli.parse_args().mode
    os.umask(0o077)
    try:
        folder=cold.private(WORK)
        out=local() if mode=="local" else run(mode)
        data=encode(out)
        key=digest(data)
        cold.fresh(folder/(key+".json"),data)
        summary={k:v for k,v in out.items() if k not in ("binding","server_tcp","mac_tcp","observed")}
        for name in ("server_tcp","mac_tcp"):
            if name in out:summary[name]=[out[name][i] for i in sorted({0,len(out[name])-1})] if out[name] else []
        print(json.dumps(dict(receipt=key,**summary)))
    except Exception as exc:
        print("sample_halted",public_error(exc))
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
