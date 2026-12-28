"""One disposable private backup at a time. Never transfer a live database file."""
import fcntl
import signal
import tempfile
import zlib
if __package__:
    from .wire import *
    from .remote import Guard,LIVE,PIN,millis


def held_by_owner(path,pid):
    want=exact(path)
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            if os.path.samestat(fd.stat(),want):return
        except FileNotFoundError:
            continue
    raise ValueError("collector does not hold database")


class WriterReserve(ValueError):
    pass


def budget(name,base,wal,shm):
    # Keep 32 MiB available to the writer in addition to 10 MiB of WAL growth.
    cap={"review.sqlite":GIB,"trades.sqlite":4*GIB}.get(name)
    if cap is not None:
        if base+wal+shm+42*MIB>=cap:raise WriterReserve("writer quota reserve")


def stable(src,out,guard):
    '''Pin one short WAL read on a read-only mount. No network inside the read transaction.'''
    wal=Path(str(src)+"-wal")
    shm=Path(str(src)+"-shm")
    initial=[exact(x) for x in (src,wal,shm)]
    budget(src.name,*(s.st_size for s in initial))
    ensure(initial[1].st_size<=24*MIB,"already busy WAL")
    guard.poll(force=True,extra=initial[0].st_size+128*MIB)
    t=time.monotonic()
    last=t
    def pressure(*args):
        nonlocal last
        tick=time.monotonic()
        ensure(tick-t<=24,"read view deadline")
        if tick-last>.05 or not args:
            s=exact(wal)
            ensure(s.st_size<=initial[1].st_size+10*MIB and os.path.samestat(initial[1],s),
                   "WAL pressure")
            ensure(os.getloadavg()[0]<max(1,(os.cpu_count() or 1)*.8),"load pressure")
            ensure(shutil.disk_usage(out.parent).free>getattr(guard,"floor",7*GIB),"disk guard")
            last=tick
        if args and tick-t>=10 and hasattr(guard,"last") and tick-guard.last>=10:
            guard.poll(force=True,pinned=True)
            ensure(time.monotonic()-t<=24,"read view deadline")
    ensure(not os.path.lexists(out),"backup destination exists")
    with closing(sqlite3.connect(src.as_uri()+"?mode=ro",uri=True,timeout=.04)) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA trusted_schema=OFF")
        ensure(c.execute("PRAGMA journal_mode").fetchone()==("wal",),"no WAL mode")
        with closing(sqlite3.connect(out,timeout=.04)) as target:
            target.execute("PRAGMA trusted_schema=OFF")
            c.execute("BEGIN")
            try:
                start=millis()
                pages=c.execute("PRAGMA page_count").fetchone()[0]
                size=pages*c.execute("PRAGMA page_size").fetchone()[0]
                ensure(0<size<=8*GIB and size<=initial[0].st_size+64*MIB,"database size")
                budget(src.name,max(initial[0].st_size,size),initial[1].st_size,initial[2].st_size)
                pressure()
                c.backup(target,pages=256,progress=pressure,sleep=.005)
            finally:
                c.rollback()
            stop=millis()
            pressure()
            ensure(start<=stop and (stop-start)<=25000,"backup time")
            ensure(target.execute("PRAGMA journal_mode=DELETE").fetchone()==("delete",),
                   "standalone database")
    ensure(all(os.path.samestat(f,exact(p)) for p,f in zip((src,wal,shm),initial)),
           "source replaced")
    ensure(exact(out).st_size==size and not any(os.path.lexists(str(out)+s)
           for s in ("-shm","-wal","-journal")),"unexpected backup sidecar")
    guard.poll(force=True)
    return dict(name=src.name,start=start,stop=stop,size=size)


def send_db(stream,live,skip,guard,tmp,*,pair_only=False):
    start=millis()
    head(stream,dict(kind="pair" if pair_only else "db",release=PIN,at=start))
    entries=[]
    for name in (DBS[:2] if pair_only else DBS):
        guard.poll(force=True)
        with tempfile.TemporaryDirectory(dir=tmp,prefix="btc-5f-db-") as scratch:
            copy=Path(scratch)/name
            if live==LIVE:
                held_by_owner(live/name,guard.ident[0])
            try:
                meta=stable(live/name,copy,guard)
            except WriterReserve:
                if name!="trades.sqlite":raise
                head(stream,dict(deferred=name,reason="writer_quota_reserve"))
                break
            if live==LIVE:
                held_by_owner(live/name,guard.ident[0])
            head(stream,meta)
            keys=[]
            overall=sha256()
            with copy.open("rb") as f:
                while data:=f.read(CHUNK):
                    guard.poll()
                    h=digest(data)
                    keys.append(h)
                    overall.update(data)
                    body=b"" if h in skip else zlib.compress(data,1)
                    head(stream,dict(sha256=h,length=len(data),stored=len(body)))
                    if body:guard.send(stream,body)
            entries.append(dict(meta,chunks=keys,sha256=overall.hexdigest()))
            head(stream,dict(finished=entries[-1]["sha256"]))
    guard.poll(force=True)
    head(stream,dict(done=digest(encode(entries)),at=start))


def pair_main(skip):
    db_main(skip,pair_only=True)


def db_main(skip,*,pair_only=False):
    import socket
    def stop(signum,frame):
        raise InterruptedError("session ended")
    for sig in (signal.SIGTERM,signal.SIGHUP):
        signal.signal(sig,stop)
    os.umask(0o077)
    tmp=Path("/var/tmp")
    ensure(tmp.resolve()==tmp and tmp.is_dir() and tmp.stat().st_dev==LIVE.stat().st_dev,
           "scratch volume mismatch")
    with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as lock:
        lock.bind("\0btc-5f-single-snapshot-v1")
        send_db(sys.stdout.buffer,LIVE,set(skip),Guard(),tmp,pair_only=pair_only)
