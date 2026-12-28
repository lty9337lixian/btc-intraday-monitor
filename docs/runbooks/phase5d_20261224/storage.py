"""One-GiB synthetic WAL stress plus sealed, real, two-batch restore. No production paths."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from hashlib import file_digest
import json
import time
import sqlite3

from monitor.phase5d import vault as v
from monitor.retention import snapshot
from monitor.offline_archive import require,room,files
from monitor.phase5d.candidate import BASE


def stress(folder,rows=2048):
    src=folder/"synthetic.sqlite"
    (folder/"depth").mkdir(mode=0o700)
    room(folder,19*v.GiB+3*rows*524288)
    with closing(sqlite3.connect(src)) as writer:
        writer.execute("CREATE TABLE stress(id INTEGER PRIMARY KEY,body BLOB)")
        with writer:
            writer.executemany("INSERT INTO stress VALUES(?,zeroblob(524288))",((i,) for i in range(rows)))
        require(writer.execute("PRAGMA journal_mode=WAL").fetchone()==("wal",),"WAL")
        writer.execute("CREATE TABLE changes(id INTEGER PRIMARY KEY)")
        calls=[0]
        def abort():
            calls[0]+=1
            return calls[0]>12
        try:
            snapshot(src,folder/"aborted",abort,30,lab=True)
        except TimeoutError:
            pass
        else:
            raise ValueError("pressure not honored")
        calls[0]=0
        def busy():
            calls[0]+=1
            if calls[0] in (8,64,128):
                with writer:
                    writer.execute("INSERT INTO changes VALUES(?)",(calls[0],))
            return False
        dest=folder/"finished"
        receipt=snapshot(src,dest,busy,60,lab=True)
        with closing(sqlite3.connect(dest.as_uri()+"?immutable=1&mode=ro",uri=True)) as reader:
            require(reader.execute("PRAGMA integrity_check").fetchall()==[("ok",)],"bad pages")
            require(reader.execute("SELECT count(*),sum(length(body)) FROM stress").fetchone()==
                    (rows,rows*524288),"size mismatch")
            require(list(reader.execute("SELECT id FROM changes ORDER BY id"))==[(8,),(64,),(128,)],"late write loss")
        with dest.open("rb") as fp:
            receipt["sha256"]=file_digest(fp,"sha256").hexdigest()
        return dict(copy=receipt,commits=3,pressure_cancelled=True,synthetic_payload=rows*524288)


def run():
    original=BASE/"runtime/phase5b/field01"
    old=files(original)
    with TemporaryDirectory() as temp:
        base=Path(temp).resolve()
        box,receipts,out=[base/p for p in ("store","acks","out")]
        for p in (box,receipts,out):
            p.mkdir(mode=0o700)
        x=v.transfer(original,box,receipts,items=1)
        y=v.transfer(original,box,receipts,previous=x["anchor"])
        z=v.transfer(original,box,receipts,previous=y["anchor"])
        restored=v.restore_depth(box,y["anchor"],out)
        for row in v.catalogue(original):
            require(v.fingerprint(restored/row[0])==list(row[1:]),"restore error")
        require(old==files(original) and z["added"]==0,"unexpected change")
        wal=stress(base)
    # Observation from 2026-12-24 16:51:01; the caller should refresh rates before deployment.
    usage=5875080012+477810528+291119104+1453580288
    growth=round((usage-3869671609-306220656-175202304-952467456)*86400000/(1798102261733-1797752931969))
    capacity=v.plan(usage,growth,5875080012,round(473.022*v.MiB))
    return dict(version=v.VERSION,segments=[x,y,z],original_unchanged=True,wal=wal,
                sizes_at_20261224_1651=capacity,raw_bytes_per_day=round(473.022*v.MiB),total_bytes_per_day=growth)


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
