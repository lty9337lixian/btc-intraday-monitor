"""Local BTC WAL backup, content-addressed storage and read-only replay acceptance.

Explicit calls only. No timer, SSH, cleanup of archives, live destination or collector hook.
Use separate, trusted private directories. A manifest is the commit record.
"""
from contextlib import closing, contextmanager
from hashlib import sha256, file_digest
import argparse
import fcntl
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
from tempfile import TemporaryDirectory, mkdtemp
import time

from .offline_archive import (DATABASES, RAW, SHA, encode, fingerprint, home, publish, regular,
                              require, room, separate, sync_dir)
from .retention_check import extends, inspect, registry

VERSION="btc-wal-archive-v1"
CHUNK=256*1024
MAX_FILE=16*1024**3
MAX_TOTAL=256*1024**3
MAX_PROOF=64*1024**2
MAX_WAL_GROWTH=16*1024**2
PAGES=64
ORDER=("review.sqlite","record.sqlite","trades.sqlite")


def writable(root):
    path=home(root)
    require(path.stat().st_uid==os.getuid() and not path.stat().st_mode & 0o077,
            "private storage directory required")
    return path


def file_stat(path):
    s=path.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink==1 and 0<=s.st_size<=MAX_FILE,
            "unsafe or oversized source")
    return s


def identity(path):
    s=file_stat(path)
    return s.st_dev,s.st_ino


def active_files(root):
    """An existing WAL/SHM pair is mandatory. Do not initialize missing sidecars."""
    files={}
    for name in DATABASES:
        p=root/name
        require(not os.path.lexists(str(p)+"-journal"),"rollback journal present")
        for suffix in ("","-wal","-shm"):
            q=root/(name+suffix)
            files[q]=identity(q)
    require(len(set(files.values()))==len(files),"aliased database")
    return files


def now_ms():
    return time.time_ns()//1_000_000


def protected_source(root,lab):
    # mode=ro alone can create WAL sidecars if the last writer exits mid-open.
    # Only explicitly isolated labs may model a writer owned by this same user.
    require(not root.stat().st_mode&0o022 and not home(root/"depth").stat().st_mode&0o022,
            "source directories writable by other users")
    if lab is not True:
        require(not os.access(root,os.W_OK) and
                all(not os.access(p,os.W_OK) for p in active_files(root)),
                "use a read-only mount or a restricted reader identity")


def snapshot(src,dest,busy,seconds,*,lab=False):
    """Short backup steps. Only the interval bounding the actual view is known."""
    protected_source(src.parent,lab)
    wal=src.with_name(src.name+"-wal")
    initial=file_stat(wal).st_size
    started=time.monotonic()
    def guard(status=None,remaining=None,total=None):
        if (busy() is not False or time.monotonic()-started>=seconds or
                file_stat(wal).st_size>initial+MAX_WAL_GROWTH):
            raise TimeoutError("backup stopped for time, WAL growth or recorder pressure")
        if status is not None and status!=sqlite3.SQLITE_DONE and remaining:
            time.sleep(.0003)
    guard()
    require(not os.path.lexists(dest),"scratch already exists")
    with closing(sqlite3.connect(src.as_uri()+"?mode=ro",uri=True,timeout=.05)) as c:
        c.execute("PRAGMA trusted_schema=OFF")
        c.execute("PRAGMA query_only=ON")
        require(c.execute("PRAGMA journal_mode").fetchone()==("wal",),"active WAL required")
        # No outer read transaction. SQLite releases the read lock between pages
        # and restarts its internal copy when another connection commits.
        estimate=c.execute("PRAGMA page_count").fetchone()[0]*c.execute("PRAGMA page_size").fetchone()[0]
        require(0<estimate<=MAX_FILE,"snapshot too large")
        room(dest.parent,estimate+MAX_WAL_GROWTH)
        lo=now_ms()
        with closing(sqlite3.connect(dest,timeout=.1)) as out:
            c.backup(out,pages=PAGES,progress=guard,sleep=.01)
            hi=now_ms()
            guard()
            require(hi>=lo,"unstable wall clock")
            pages=out.execute("PRAGMA page_count").fetchone()[0]
            size=pages*out.execute("PRAGMA page_size").fetchone()[0]
            require(0<size<=MAX_FILE,"backup size")
    elapsed=round((time.monotonic()-started)*1000)
    # Normalize only the isolated copy. Never checkpoint or change source journal mode.
    with closing(sqlite3.connect(dest)) as tmp:
        tmp.execute("PRAGMA trusted_schema=OFF")
        require(tmp.execute("PRAGMA journal_mode=DELETE").fetchone()==("delete",),"unmerged backup")
    require(file_stat(dest).st_size==size and not any(os.path.lexists(str(dest)+s)
            for s in ("-wal","-shm","-journal")),"unexpected snapshot sidecar")
    return dict(view_begin_ms=lo,view_end_ms=hi,elapsed_ms=elapsed,pages=pages,bytes=size)


@contextmanager
def exclusive(root):
    fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def copy_sealed(source,target,busy):
    folder=home(source/"depth")
    out=target/"depth"
    out.mkdir(mode=0o700)
    entries=registry(target)
    room(target,sum(n for _,n,_ in entries))
    for name,n,digest in entries:
        if busy() is not False:
            raise TimeoutError("recorder pressure")
        p=folder/name
        original=file_stat(p)
        require(original.st_size==n,"sealed source length")
        with p.open("rb") as src,(out/name).open("xb") as dst:
            require(os.path.samestat(original,os.fstat(src.fileno())),"sealed source replaced")
            shutil.copyfileobj(src,dst,CHUNK)
        require(fingerprint(out/name)==[n,digest] and os.path.samestat(original,file_stat(p)),
                "sealed source changed")
    return ["depth/"+item[0] for item in entries]


def manifest(store,key):
    """Supply a trusted digest from outside this vault, not a filename discovery result."""
    require(type(key) is str and SHA.fullmatch(key),"bad external anchor")
    p=store/(key+".json")
    require(regular(p)<=MAX_PROOF,"oversize manifest")
    data=p.read_bytes()
    require(sha256(data).hexdigest()==key,"bad manifest digest")
    doc=json.loads(data)
    require(doc["version"]==VERSION and encode(doc)==data and doc["chunk_size"]==CHUNK
            and set(doc["views"])==set(DATABASES),"unexpected manifest")
    require(doc["previous"] is None or (type(doc["previous"]) is str and
            SHA.fullmatch(doc["previous"]) and doc["previous"]!=key),"invalid predecessor")
    last=0
    for db in ORDER:
        view=doc["views"][db]
        require(set(view)=={"view_begin_ms","view_end_ms","elapsed_ms","pages","bytes"}
                and all(type(v) is int for v in view.values()) and
                0<view["view_begin_ms"]<=view["view_end_ms"] and last<=view["view_begin_ms"] and
                0<=view["elapsed_ms"]<=61000 and view["pages"]>0 and view["bytes"]>0 and
                view["bytes"]%view["pages"]==0 and view["bytes"]//view["pages"] in
                {512,1024,2048,4096,8192,16384,32768,65536},"invalid backup view")
        last=view["view_end_ms"]
    require(doc["report"]["window"]["stop"]+15000<=doc["views"][ORDER[0]]["view_begin_ms"],
            "premature snapshot")
    entries=doc["files"]
    require(set(DATABASES)<set(entries) and len(entries)<=250003,"missing files")
    total=0
    for name,entry in entries.items():
        n=entry["size"]
        require((name in DATABASES or RAW.fullmatch(name)) and type(n) is int and 0<n<=MAX_FILE
                and SHA.fullmatch(entry["sha256"]) and len(entry["chunks"])==(n+CHUNK-1)//CHUNK
                and all(type(k) is str and SHA.fullmatch(k) for k in entry["chunks"]),"invalid object layout")
        if name in DATABASES:
            require(n==doc["views"][name]["bytes"],"inconsistent DB size")
        total+=n
    require(total<=MAX_TOTAL and total==doc["total"],"invalid total")
    return doc


def output_file(path,data):
    with path.open("xb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())


def save_object(store,tmp,data,key,*,proof=False):
    p=store/(key+".json" if proof else key)
    expected=[len(data),key]
    if os.path.lexists(p):
        require(fingerprint(p)==expected,"damaged existing object")
        return False
    stage=tmp/("manifest" if proof else "0")
    room(store,len(data))
    output_file(stage,data)
    publish(stage,p,expected)
    return True


def ingest(store,tmp,root,names,busy):
    entries={}
    total=added=0
    for name in names:
        p=root/name
        n=file_stat(p).st_size
        total+=n
        require(0<n and total<=MAX_TOTAL,"capture size limit")
        whole=sha256()
        keys=[]
        with p.open("rb") as f:
            while data:=f.read(CHUNK):
                if busy() is not False:
                    raise TimeoutError("recorder pressure")
                key=sha256(data).hexdigest()
                if save_object(store,tmp,data,key):
                    added+=len(data)
                keys.append(key)
                whole.update(data)
        entries[name]=dict(size=n,sha256=whole.hexdigest(),chunks=keys)
    return entries,total,added


def assemble(store,root,doc,*,databases_only=False):
    """Restore to a fresh private directory, verifying every reference and the final bytes."""
    entries=doc["files"]
    names=list(DATABASES) if databases_only else list(entries)
    room(root,sum(entries[n]["size"] for n in names))
    (root/"depth").mkdir(mode=0o700)
    for name in names:
        dest=root/name
        entry=entries[name]
        left=entry["size"]
        with dest.open("xb") as f:
            for key in entry["chunks"]:
                p=store/key
                size=min(CHUNK,left)
                require(regular(p)==size,"object size mismatch")
                data=p.read_bytes()
                require(len(data)==size and sha256(data).hexdigest()==key,"object digest mismatch")
                f.write(data)
                left-=size
            f.flush()
            os.fsync(f.fileno())
        with dest.open("rb") as src:
            require(left==0 and file_stat(dest).st_size==entry["size"] and
                    file_digest(src,"sha256").hexdigest()==entry["sha256"],
                    "restored file mismatch")
    sync_dir(root/"depth")
    sync_dir(root)


def verify_copy(root,doc):
    require(set(doc["files"])==set(DATABASES)|{"depth/"+n for n,_,_ in registry(root)},
            "restore registry membership")
    window=doc["report"]["window"]
    got=inspect(root,window["start"],window["stop"],doc["views"])
    require(encode(got)==encode(doc["report"]),"restored evidence mismatch")


def idle():
    return False


def check_head(store,previous):
    # Only one chain per vault, with an externally supplied predecessor.
    generations={p.stem for p in store.glob("*.json")}
    seen=set()
    while previous is not None:
        require(previous in generations and previous not in seen,"not a valid archive predecessor")
        seen.add(previous)
        previous=manifest(store,previous)["previous"]
    require(seen==generations,"missing or stale archive predecessor")


def write_intent(receipts,previous,key):
    ticket=receipts/(key+".intent")
    data=encode(dict(anchor=key,previous=previous))
    # Store the independently held anchor before the publish point. An intent
    # alone is not a commit or an instruction to pick a directory's newest file.
    if os.path.lexists(ticket):
        require(regular(ticket)==len(data) and ticket.read_bytes()==data,"receipt conflict")
    else:
        output_file(ticket,data)
    sync_dir(receipts)


def recover(vault,receipts,key,previous=None):
    """Recover a lost acknowledgement only from a trusted, separately kept intent."""
    store,folder=separate(vault,receipts)
    writable(store)
    writable(folder)
    require(type(key) is str and SHA.fullmatch(key),"external receipt key")
    ticket=folder/(key+".intent")
    data=encode(dict(anchor=key,previous=previous))
    require(regular(ticket)==len(data) and ticket.read_bytes()==data,"receipt mismatch")
    with exclusive(store),TemporaryDirectory(dir=store) as scratch:
        check_head(store,key)
        doc=manifest(store,key)
        require(doc["previous"]==previous,"different parent")
        root=Path(scratch)
        assemble(store,root,doc)
        verify_copy(root,doc)
        sync_dir(store)
    return key


def take(source,vault,start,stop,*,receipts,previous=None,busy=idle,seconds=20,lab=False):
    """Seal all registered history. Only [start,stop) has full cross-store replay checks."""
    root,store=separate(source,vault)
    writable(store)
    receipts=writable(receipts)
    separate(root,receipts)
    separate(store,receipts)
    require(type(seconds) in (int,float) and 0<seconds<=60,"invalid read budget")
    with exclusive(store), TemporaryDirectory(dir=store,prefix=".staging-") as temp:
        tmp=Path(temp)
        new=tmp/"backup"
        new.mkdir(mode=0o700)
        check_head(store,previous)
        prior=manifest(store,previous) if previous is not None else None
        protected_source(root,lab)
        same_disk=root.stat().st_dev==store.stat().st_dev
        require(lab is True or not same_disk and busy is not idle and callable(busy),
                "active capture requires separate storage and pressure monitoring")
        # 6 GiB floor + 8/4/1 GiB budgets, plus local scratch and WAL growth.
        reserve=(19*1024**3 if same_disk else 0)+MAX_WAL_GROWTH*3
        estimate=sum(file_stat(root/name).st_size+file_stat(root/(name+"-wal")).st_size for name in DATABASES)
        estimate+=sum(file_stat(p).st_size for p in home(root/"depth").iterdir()
                      if RAW.fullmatch("depth/"+p.name))
        room(store,reserve+estimate*3+(prior["total"] if prior else 0)+MAX_PROOF)
        signal=busy
        def busy():
            return (signal() is not False or
                    shutil.disk_usage(store).free<reserve+256*1024**2 or
                    any(file_stat(root/(k+"-wal")).st_size>32*1024**2 for k in DATABASES))
        before=active_files(root)
        views={name:snapshot(root/name,new/name,busy,seconds,lab=lab) for name in ORDER}
        windows=[views[n] for n in ORDER]
        require(all(a["view_end_ms"]<=b["view_begin_ms"] for a,b in zip(windows,windows[1:]))
                and stop+15000<=windows[0]["view_begin_ms"],"unstable or premature snapshot")
        raw=copy_sealed(root,new,busy)
        require(before==active_files(root),"source identity changed")
        if prior:
            require(prior["report"]["window"]["stop"]<=stop,"replay window regressed")
            # Validate the previous generation before committing a descendant.
            with TemporaryDirectory(dir=tmp) as previous_dir:
                old=Path(previous_dir)
                assemble(store,old,prior)
                verify_copy(old,prior)
                for name in DATABASES:
                    extends(old/name,new/name,name)
        report=inspect(new,start,stop,views)
        entries,total,added=ingest(store,tmp,new,[*DATABASES,*raw],busy)
        doc=dict(version=VERSION,previous=previous,views=views,chunk_size=CHUNK,files=entries,
                 total=total,report=report)
        data=encode(doc)
        require(len(data)<=MAX_PROOF,"manifest too large")
        key=sha256(data).hexdigest()
        sync_dir(store)
        # Only commit after an independent restore from the actual objects.
        with TemporaryDirectory(dir=tmp) as verification:
            candidate=Path(verification)
            assemble(store,candidate,doc)
            verify_copy(candidate,doc)
        if busy() is not False:
            raise TimeoutError("recorder pressure")
        write_intent(receipts,previous,key)
        save_object(store,tmp,data,key,proof=True)
        sync_dir(store)
        return dict(anchor=key,previous=previous,total=total,new_bytes=added,reused_bytes=total-added,
                    registered=len(raw),views=views,report=report)


def restore(vault,key,output):
    store,parent=separate(vault,output)
    writable(store)
    writable(parent)
    with exclusive(store):
        doc=manifest(store,key)
        root=Path(mkdtemp(dir=parent,prefix="replay-"))
        assemble(store,root,doc)
        verify_copy(root,doc)
        # The receipt is only for offline inspection, never a restart instruction.
        sync_dir(parent)
        pending=root/".pending"
        marker=root/("VERIFIED.sha256" if doc["report"]["grade"]=="complete"
                     else "REPLAY_WITH_GAPS.sha256")
        output_file(pending,key.encode())
        os.link(pending,marker)
        try:
            pending.unlink()
            sync_dir(root)
        except BaseException:
            marker.unlink()
            raise
        return root


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    commands=parser.add_subparsers(dest="command",required=True)
    p=commands.add_parser("take")
    for key in ("source","vault"):
        p.add_argument(key,type=Path)
    for key in ("start","stop"):
        p.add_argument(key,type=int)
    p.add_argument("--receipts",type=Path,required=True)
    p.add_argument("--previous")
    p.add_argument("--isolated-lab",action="store_true",required=True,help="disposable rehearsal copies only")
    r=commands.add_parser("restore")
    r.add_argument("vault",type=Path)
    r.add_argument("anchor")
    r.add_argument("output",type=Path)
    a=commands.add_parser("recover")
    a.add_argument("vault",type=Path)
    a.add_argument("receipts",type=Path)
    a.add_argument("anchor")
    a.add_argument("--previous")
    args=parser.parse_args()
    if args.command=="take":
        print(json.dumps(take(args.source,args.vault,args.start,args.stop,receipts=args.receipts,
                              previous=args.previous,lab=args.isolated_lab)))
    elif args.command=="recover":
        print(recover(args.vault,args.receipts,args.anchor,args.previous))
    else:
        print(restore(args.vault,args.anchor,args.output))


if __name__=="__main__":
    main()
