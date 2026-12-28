"""Read sealed BTC segments only. No modification of the collector or its configuration."""
if __package__:
    from .wire import *
    from ..phase5e.probe import service, inspect, millis, LIVE, PIN
    from .watch import bounded_status, observe, WATCH_ROWS, WATCH_BINDING, check_owner


def protect():
    """A read-only bind mount only inside our own non-propagating mount namespace."""
    ensure(not os.path.samefile("/proc/self/ns/mnt","/proc/1/ns/mnt"),"private view required")
    mounts=Path("/proc/self/mountinfo").read_text().splitlines()
    ensure(mounts and not any("shared:" in m.partition(" - ")[0].split(" / ")[-1]
                              for m in mounts),"shared mount namespace")
    ensure(LIVE.resolve(strict=True)==LIVE,"storage mismatch")
    vol=str(LIVE)
    for args in (["--bind",vol,vol],["-o","remount,bind,ro",vol]):
        subprocess.run(["/usr/bin/mount","-n","-i",*args],check=True,timeout=4)
    ensure(os.statvfs(LIVE).f_flag&os.ST_RDONLY,"writable source")


def safe_now(info,extra=0):
    last=info["end_ms"]
    ensure(info["run"]["state"]=="active" and info["run"]["continuous"] is True
           and 0<=last-info["run"]["at"]<=12000 and info["clock"]["state"]=="ok"
           and 0<=last-info["clock"]["at"]<=150000,"collector health")
    run=info["run"]["start"]
    clock=info["clock"]
    ensure(type(run) is int and 0<run<=clock["at"]<=last and
           clock["start"]==run and abs(clock["offset"])<=1000 and 0<=clock["rtt"]<=2000,
           "invalid clock")
    ensure(info["book"]["state"]=="ok" and run<=info["book"]["at"]<=last and
           last-info["book"]["at"]<=15000 and info["seconds_span"]==59000 and
           info["archive"]["state"] in ("ok","full") and run<=info["archive"]["at"]<=last
           and last-info["archive"]["at"]<=15000 and info["archive"]["cap"]==8*GIB,
           "book or archive stale")
    for market in ("perp","spot"):
        d=info["ticks_"+market]
        ensure(d["at"]>=run and d["cap"]==4*GIB,"lane identity")
        if d["state"] in ("reserve","full"):
            # Retaining already published history remains useful after quota exhaustion.
            ensure(0<=last-d["at"]<=75000,"stale lane")
        else:
            event,recv,ready=info["lanes"][market]
            ensure(run<=recv<=ready<=last and last-recv<=20000 and
                   last-20000<=event<=recv+1000,"unhealthy trades")
            ensure(d["state"]=="ok" and 0<=d["backlog"]<1000 and 0<=last-d["at"]<20000,
                   "trade backlog or delay")
    ensure(0<=last-info["latest_second"]<6000 and info["seconds_count"]==60 and
           info["valid_seconds"]>=45,"sampler delayed")
    need=6*GIB+max(0,8*GIB-info["archive"]["bytes"])+max(0,4*GIB-info["sizes"]["trades"])
    ensure(info["free"]>need+GIB+extra,"snapshot reserve")
    if extra:
        end,vis=info["latest_card"]
        ensure(end%60000==0 and end+15000<=vis<=last<=end+100000,
               "minute publication overdue")
    return need+GIB


class Guard:
    """Bound network, file traffic and inspection rate. Stop under pressure."""
    def __init__(self,passive=False):
        self.passive=passive
        self.ident=service()
        self.binding=check_owner(self.ident)
        self.since=millis()-120000
        self.deadline=self.last=0
        self.poll(force=True)

    def poll(self,force=False,extra=0,pinned=False):
        t=time.monotonic()
        ensure(not self.last or t-self.last<=40,"monitoring interruption")
        if force or t-self.last>=18:
            load=os.getloadavg()[0]
            ensure(load<max(1,(os.cpu_count() or 1)*.8),"host pressure")
            mem={line.split()[0]:int(line.split()[1]) for line in Path("/proc/meminfo").read_text().splitlines()
                 if line.startswith("MemAvailable:")}
            ensure(mem["MemAvailable:"]>=256*1024,"memory pressure")
            ensure(service()==self.ident,"collector changed")
            details=bounded_status(pinned=pinned)
            self.floor=safe_now(details,extra)
            sample=observe(self.ident,max(self.since,details["end_ms"]-300000),details,load,mem["MemAvailable:"])
            ensure(sample["binding"]==self.binding,"database changed")
            WATCH_ROWS.append(sample)
            self.last=t
            if sample["pending"] and not self.passive:
                ensure(not pinned,"unresolved trade gap")
                until=t+150
                while WATCH_ROWS[-1]["pending"]:
                    ensure(time.monotonic()<until,"unresolved trade gap")
                    time.sleep(10)
                    self.passive=True
                    try:self.poll(force=True,extra=extra)
                    finally:self.passive=False

    def send(self,stream,data):
        for start in range(0,len(data),128*1024):
            self.poll()
            chunk=data[start:start+128*1024]
            delay=self.deadline-time.monotonic()
            if delay>0:time.sleep(delay)
            self.deadline=time.monotonic()+len(chunk)/(8*MIB)
            # Only the attended protocol is framed. A safety halt between
            # chunks must never look like part of an unfinished market object.
            if WATCH_BINDING is not None:head(stream,dict(part=len(chunk)))
            stream.write(chunk)
        stream.flush()


def inventory(root):
    directory=root/"depth"
    ensure(directory.resolve(strict=True)==directory and directory.is_dir(),"depth root")
    p=root/"record.sqlite"
    for suffix in ("","-wal","-shm"):
        exact(Path(str(p)+suffix))
    with closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True,timeout=.04)) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA trusted_schema=OFF")
        limit=time.monotonic()+.45
        c.set_progress_handler(lambda:int(time.monotonic()>limit),1000)
        rows=catalogue(c.execute("SELECT name,length,sha256 FROM files ORDER BY name LIMIT 75001").fetchall())
    known={r[0] for r in rows}
    other=[]
    for path in directory.glob("*.gz"):
        if path.name not in known:
            ensure(SEG.fullmatch(path.name),"unexpected extra file")
            other.append([path.name,exact(path).st_size])
    return rows,sorted(other)


def send_raw(stream,root,skip,guard):
    rows,extra=inventory(root)
    anchor=millis()
    hdr=dict(kind="raw",release=PIN,at=anchor,rows=rows,unregistered=extra)
    head(stream,hdr)
    count=0
    for k,size,h in rows:
        guard.poll()
        p=root/"depth"/k
        s=exact(p)
        ensure(s.st_size==size and s.st_uid==root.stat().st_uid,"wrong registered file")
        if h in skip:
            continue
        guard.poll()
        with p.open("rb") as fp:
            ensure(os.path.samestat(os.fstat(fp.fileno()),s),"file replaced")
            data=fp.read(size+1)
        ensure(len(data)==size and digest(data)==h,"sealed digest mismatch")
        head(stream,dict(item=k,bytes=size,sha256=h))
        guard.send(stream,data)
        count+=1
    guard.poll(force=True)
    head(stream,dict(done=digest(encode(hdr)),sent=count))


def raw_main(skip):
    send_raw(sys.stdout.buffer,LIVE,set(skip),Guard())
