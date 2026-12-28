"""Linux-side, bounded BTC diagnostic. Observes only its own SSH connection."""
import ipaddress
import random
import re
import shutil
import subprocess
import sys
import os
import time
from pathlib import Path
if __package__:
    from .wire import ensure,digest,head,MIB
    from .remote import Guard,LIVE,WATCH_ROWS,check_owner,service

# No endpoint names, addresses, authentication data, or other sockets are returned.
def peer_args(peer):
    remote,rport,local,lport=peer.split()
    a,b=ipaddress.ip_address(remote),ipaddress.ip_address(local)
    ensure(a.version==b.version and "%" not in remote+local and all(
        s.isascii() and s.isdecimal() and 0<int(s)<65536 for s in (rport,lport)),"bad endpoint")
    return ["-Hnti","-"+str(a.version),"state","established","src",str(b),
            "and","sport","=",":"+lport,"and","dst",str(a),"and","dport","=",":"+rport]


def tcp_fields(output):
    lines=output.splitlines()
    # 'ss state established' may omit the TCP state column.
    ensure(len(lines)==2 and lines[1][:1].isspace(),"ambiguous tcp result")
    fields=lines[0].split()
    if fields and fields[0]=="ESTAB":fields=fields[1:]
    ensure(len(fields)==4 and all(s.isdecimal() for s in fields[:2]),"unexpected socket")
    info=dict(sendq=int(fields[1]))
    for name in ("bytes_sent","bytes_acked","bytes_retrans","segs_out","data_segs_out",
                 "unacked","lost","sacked","pmtu","mss","advmss","snd_wnd","cwnd",
                 "rto","backoff","reord_seen","dsack_dups","notsent","rcv_space"):
        match=re.search(r"(?:^|\s)"+name+r":(\d+)(?=\s|$)",lines[1])
        if match:info[name]=int(match[1])
    for key,pattern in [("retrans_total",r"\bretrans:\d+/(\d+)"),
                        ("rtt_ms",r"\brtt:(\d+(?:\.\d+)?)/"),
                        ("min_rtt_ms",r"\bminrtt:(\d+(?:\.\d+)?)\b")]:
        m=re.search(pattern,lines[1])
        if m:info[key]=float(m[1]) if key.endswith("_ms") else int(m[1])
    return info


def own_tcp(peer):
    exe=next((p for p in ("/usr/bin/ss","/usr/sbin/ss") if os.path.isfile(p)),None)
    if not exe:return {"unavailable":True}
    try:
        out=subprocess.check_output([exe,*peer_args(peer)],stderr=subprocess.DEVNULL,
                                    text=True,timeout=1.5,env={"LC_ALL":"C"})
        return tcp_fields(out)
    except (OSError,ValueError,subprocess.SubprocessError):
        return {"unavailable":True}


def disk_sample():
    st=os.statvfs(LIVE)
    ensure(st.f_flag&os.ST_RDONLY,"writable source")
    total,_,_=shutil.disk_usage(LIVE)
    kind=subprocess.check_output(["/usr/bin/stat","-f","-c","%T",str(LIVE)],
                                 text=True,timeout=2).strip()
    return dict(total=total,fs=kind if kind in ("ext2/ext3","xfs","btrfs","zfs","overlayfs") else "other",
        same_scratch_device=LIVE.stat().st_dev==Path("/var/tmp").stat().st_dev,
        main={k:(LIVE/(k+".sqlite")).stat().st_size for k in ("record","trades","review")},
        inodes=st.f_files,available_inodes=st.f_favail,readonly=True)


class SafeSample(Guard):
    def poll(self,*args,**kwargs):
        super().poll(*args,**kwargs)
        ensure(WATCH_ROWS and not WATCH_ROWS[-1]["pending"],"unresolved trade gap")


def sample(mode,binding,n):
    ensure(mode in ("burst","paced","small","inspect") and n==131072,"invalid experiment")
    guard=SafeSample(passive=True)
    ensure(guard.binding==binding,"baseline identity changed")
    peer=sys.argv[1]
    peer_args(peer)
    out=sys.stdout.buffer
    stamp=time.monotonic
    disk=disk_sample()
    start=stamp()
    data=random.Random(7123).randbytes(n if mode!="inspect" else 0)
    generated=stamp()-start
    head(out,dict(plan=mode,n=len(data)))
    time.sleep(.7)
    trace=[]
    def observe_send():
        s=own_tcp(peer)
        trace.append(dict(dt_ms=round((stamp()-t)*1000),**s))
        return s
    t=stamp()
    first=observe_send()
    guard.poll(force=True)
    head(out,dict(begin=digest(data)))
    writing=stamp()
    quantum=1024 if mode=="small" else 4096 if mode=="paced" else 131072
    pace=32*1024 if mode in ("small","paced") else 8*MIB
    for i in range(0,len(data),quantum):
        guard.poll()
        pause=writing+i/pace-stamp()
        if pause>0:time.sleep(pause)
        out.write(data[i:i+quantum])
        out.flush()
    written=stamp()-writing
    for delay in (.35,1.8,4.0,8.,13.,19.,26.,31.):
        if not data:break
        time.sleep(max(0,writing+delay-stamp()))
        guard.poll()
        now=observe_send()
        if now.get("unavailable") or (now["sendq"]==0 and
                now.get("bytes_acked",0)-first.get("bytes_acked",0)>=len(data)):break
    guard.poll(force=True)
    ensure(check_owner(service())==binding,"baseline identity changed")
    head(out,dict(end=digest(data),tcp=trace,disk=disk,rows=WATCH_ROWS,
                  generated_ms=round(1000*generated,3),pipe_ms=round(1000*written,3)))
