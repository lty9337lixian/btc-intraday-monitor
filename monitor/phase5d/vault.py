"""Append-only offload rehearsal for registered depth segments on private, closed copies.
Objects are immutable. Copying a batch neither frees nor raises the collector's quota.
"""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory,mkdtemp
import os
import json
import sqlite3
import time
from math import ceil

from ..offline_archive import (home,regular,separate,encode,require,SHA,RAW,room,
                               sync_dir,fingerprint,publish)
from ..retention import (exclusive,writable,output_file,write_intent,save_object,
                         file_stat,CHUNK)
from ..depth import Book
from ..depth_trial import decode_segment, LIMIT, validate_increment, check_touch

VERSION="btc-5d2-sealed-v1"
GiB=1024**3
MiB=1024**2
MAX_ITEMS=250000
MAX_BATCH=256
MAX_BYTES=256*MiB
MAX_NOTE=MiB


def plan(used,per_day,raw_used,raw_day,*,days=120):
    """Positive byte quantities, independent working copies and disaster recovery excluded."""
    require(all(type(x) is int and x>0 for x in (used,per_day,raw_used,raw_day,days))
            and raw_used<=used and raw_day<=per_day and days<=3660,"invalid capacity input")
    left=max(0,8*GiB-raw_used)
    return dict(remaining_bytes=left,
                days_to_limit=left/raw_day,
                single_copy_with_25pct={str(k):ceil((used+per_day*k*days)*1.25)
                                        for k in (1,1.5,2)})


def checked_row(row):
    require(type(row) in (tuple,list) and len(row)==3 and type(row[0]) is str
            and RAW.fullmatch("depth/"+row[0]) and type(row[1]) is int and
            0<row[1]<=LIMIT and type(row[2]) is str and SHA.fullmatch(row[2]),"invalid registry")
    return tuple(row)


def catalogue(source):
    """Same immutable-copy precondition as offline_archive. Never open a live SQLite DB."""
    root=home(source)
    path=root/"record.sqlite"
    home(root/"depth")
    def closed():
        stat=file_stat(path)
        for suffix in ("-wal","-journal"):
            side=root/("record.sqlite"+suffix)
            require(not os.path.lexists(side) or file_stat(side).st_size==0,"open source")
        return (stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns)
    key=closed()
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        items=[checked_row(row) for row in db.execute(
            "SELECT name,length,sha256 FROM files ORDER BY name LIMIT ?",(MAX_ITEMS+1,))]
    require(key==closed() and 0<len(items)<=MAX_ITEMS and
            all(x[0]<y[0] for x,y in zip(items,items[1:])),"registry changed")
    return items


def lineage(store,anchor,*,tip=False):
    parts=[]
    seen=set()
    key=anchor
    total=0
    while key is not None:
        require(type(key) is str and SHA.fullmatch(key) and key not in seen,"bad external key")
        seen.add(key)
        path=store/(key+".json")
        require(regular(path)<=MAX_NOTE,"large receipt")
        data=path.read_bytes()
        note=json.loads(data)
        require(sha256(data).hexdigest()==key and encode(note)==data and
                set(note)=={"version","previous","segments"} and note["version"]==VERSION
                and type(note["segments"]) is list and 0<len(note["segments"])<=MAX_BATCH,"bad receipt")
        part=[checked_row(x) for x in note["segments"]]
        total+=len(part)
        require(total<=MAX_ITEMS and sum(x[1] for x in part)<=MAX_BYTES,"excessive batch")
        parts.append(part)
        key=note["previous"]
    if tip:
        require(seen=={p.stem for p in store.glob("*.json")},"old head or fork")
    rows=[r for part in reversed(parts) for r in part]
    require(all(a[0]<b[0] for a,b in zip(rows,rows[1:])),"duplicate or unordered batch")
    return rows


def replay(path,row,guard):
    require(regular(path)==row[1],"bad segment length")
    stream=decode_segment(row,path.read_bytes())
    book=Book.restore(next(stream))
    n=0
    for t,event in stream:
        if n%32==0:
            guard()
        validate_increment(event,book.generation,t)
        if not book.synced and event["u"]==book.last:
            check_touch(book.snapshot(),[(t,event)],book.generation)
        require(book.apply(event,t),"duplicate event")
        n+=1
    return n


def transfer(source,vault,receipts,*,previous=None,byte_limit=64*MiB,items=64,
             busy=lambda:False,seconds=30):
    """One bounded batch. The caller persists the successful anchor outside the object store."""
    root,store=separate(source,vault)
    writable(store)
    receipts=writable(receipts)
    separate(root,receipts)
    separate(store,receipts)
    require(type(items) is int and 1<=items<=MAX_BATCH and type(byte_limit) is int and
            0<byte_limit<=MAX_BYTES and type(seconds) in (float,int) and 0<seconds<=120,"budget")
    deadline=time.monotonic()+seconds
    def guard():
        if busy() is not False or time.monotonic()>=deadline:
            raise TimeoutError("pressure or time budget")
    guard()
    with exclusive(store),TemporaryDirectory(dir=store,prefix=".staging-") as temp:
        old=lineage(store,previous,tip=True)
        def metadata():
            # Old bytes live on the independent store. The batch receipt never certifies
            # the full chain. Restoration re-hashes and replays every segment.
            for i,(_,size,key) in enumerate(old):
                if i%64==0:
                    guard()
                require(regular(store/key)==size,"lost previous object")
        metadata()
        indexed=catalogue(root)
        require(indexed[:len(old)]==old,"source no longer extends sealed history")
        staged=[]
        total=events=written=0
        for row in indexed[len(old):len(old)+items]:
            if total+row[1]>byte_limit:
                break
            staged.append(row)
            total+=row[1]
        pending=len(indexed)-len(old)-len(staged)
        require(staged or not pending,"first segment exceeds batch")
        reserve=19*GiB if root.stat().st_dev==store.stat().st_dev else 0
        room(store,reserve+total+MAX_NOTE)
        for name,size,key in staged:
            guard()
            src=root/"depth"/name
            dest=store/key
            expected=[size,key]
            stat=file_stat(src)
            require(stat.st_size==size,"source length")
            if os.path.lexists(dest):
                require(fingerprint(dest)==expected and fingerprint(src)==expected,"corrupt reuse")
            else:
                tmp=Path(temp)/"0"
                h=sha256()
                with src.open("rb") as inp,tmp.open("xb") as out:
                    require(os.path.samestat(stat,os.fstat(inp.fileno())),"changed source")
                    count=0
                    while data:=inp.read(CHUNK):
                        guard()
                        count+=len(data)
                        require(count<=size,"unsealed source")
                        h.update(data)
                        out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                require(count==size and h.hexdigest()==key,"changed segment")
                publish(tmp,dest,expected)
                written+=size
            require(os.path.samestat(stat,file_stat(src)),"source swapped")
            events+=replay(dest,(name,size,key),guard)
        guard()
        anchor=previous
        if staged:
            note=encode(dict(version=VERSION,previous=previous,segments=staged))
            anchor=sha256(note).hexdigest()
            sync_dir(store)
            require(catalogue(root)==indexed,"registry changed during copy")
            guard()
            metadata()
            guard()
            write_intent(receipts,previous,anchor)
            save_object(store,Path(temp),note,anchor,proof=True)
            sync_dir(store)
        return dict(anchor=anchor,previous=previous,batch=len(staged),added=written,
                    checked_updates=events,registered=len(indexed),pending=pending,
                    scope="new segments only",full_chain_verified=False,quota_released=0)


def recover_tip(vault,receipts,key,previous):
    """Lost acknowledgement: require the independent intent and recheck all bytes first."""
    store,box=separate(vault,receipts)
    require(type(key) is str and SHA.fullmatch(key),"invalid key")
    with exclusive(store):
        rows=lineage(store,key,tip=True)
        note=json.loads((store/(key+".json")).read_bytes())
        intent=box/(key+".intent")
        require(note["previous"]==previous and regular(intent)<=4096 and
                intent.read_bytes()==encode(dict(anchor=key,previous=previous)),"foreign receipt")
        for row in rows:
            replay(store/row[2],row,lambda:None)
        sync_dir(store)
    return key


def restore_depth(vault,anchor,output):
    store,parent=separate(vault,output)
    writable(parent)
    with exclusive(store):
        rows=lineage(store,anchor)
        require(rows,"missing segments")
        room(parent,19*GiB+sum(row[1] for row in rows))
        dest=Path(mkdtemp(dir=parent,prefix="depth-replay-"))
        for row in rows:
            name,size,key=row
            src=store/key
            require(regular(src)==size,"altered object")
            output_file(dest/name,src.read_bytes())
            replay(dest/name,row,lambda:None)
        sync_dir(dest)
        sync_dir(parent)
        # Only restored *segments* are verified; this says nothing about day coverage.
        output_file(dest/"_pending",anchor.encode())
        os.link(dest/"_pending",dest/"_receipt")
        try:
            (dest/"_pending").unlink()
            sync_dir(dest)
        except BaseException:
            (dest/"_receipt").unlink()
            raise
        return dest
