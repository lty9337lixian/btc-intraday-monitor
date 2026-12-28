"""Exercise two active local copies. No source SQL writes, cleanup or server access."""
from contextlib import closing, ExitStack
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import shutil
import sqlite3
import time

from monitor.offline_archive import DATABASES, files, encode, inspect as closed, require, database
from monitor.retention import take, restore, manifest, snapshot

BASE=Path(__file__).resolve().parents[3]
EVIDENCE=BASE/"docs/runbooks/offline_20261215/archive_result.json"


def stream(name,lo,cut,stop):
    source=BASE/"runtime/phase5b"/name
    prior=json.loads(EVIDENCE.read_bytes())
    expected=next(x["manifest"] for x in prior["results"] if x["capture"]==name)
    require(sha256(encode(closed(source))).hexdigest()==expected,"not the approved field capture")
    original=files(source)
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        base=Path(tmp).resolve()
        data,store,out=(base/p for p in ("active","vault","restores"))
        receipts=base/"receipts"
        for d in (data,store,out,receipts):
            d.mkdir(mode=0o700)
        (data/"depth").mkdir(mode=0o700)
        for p in original:
            shutil.copyfile(source/p,data/p)
        writers={}
        for db in DATABASES:
            c=stack.enter_context(closing(sqlite3.connect(data/db)))
            require(c.execute("PRAGMA journal_mode=WAL").fetchone()==("wal",),"WAL required")
            c.execute("PRAGMA wal_autocheckpoint=0")
            writers[db]=c
        r,v,t=(writers[n+".sqlite"] for n in ("record","review","trades"))
        with r:
            r.execute("UPDATE runs SET stopped=NULL")
        # All withheld data are real future rows in disposable copies, not synthetic repairs.
        staged=[]
        if cut<stop:
            for c,table,condition,args in (
                (r,"files","substr(name,1,13)>=?",(str(cut),)),
                (r,"seconds","t>=?",(cut,)),(v,"cards","end>?",(cut,)),
                (v,"evidence","end>?",(cut,)),(t,"blocks","received>?",(cut+14000,)),
                (t,"holes","noticed>?",(cut+14000,))):
                rows=c.execute("SELECT * FROM "+table+" WHERE "+condition,args).fetchall()
                with c:
                    c.execute("DELETE FROM "+table+" WHERE "+condition,args)
                if rows:
                    staged.append((c,table,rows))
        # Real WAL commit from another connection between backup page steps. SQLite restarts its view on this commit.
        written=[]
        def concurrent():
            if not written:
                with r:
                    r.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",
                              (cut+1,"lab","committed_after_cut"))
                written.append(True)
            return False
        ticks=[0]
        def step():
            ticks[0]+=1
            return False if ticks[0]<2 else concurrent()
        probe=base/"writer.sqlite"
        snapshot(data/"record.sqlite",probe,step,10,lab=True)
        with closing(database(probe)) as db:
            require(written and ticks[0]>3 and
                    db.execute("SELECT 1 FROM issues WHERE source='lab'").fetchone() and
                    r.execute("SELECT 1 FROM issues WHERE source='lab'").fetchone(),
                    "concurrent write visibility error")
        a=take(data,store,lo,cut,lab=True,receipts=receipts)
        for c,table,rows in staged:
            with c:
                c.executemany("INSERT INTO "+table+" VALUES("+",".join(["?"]*len(rows[0]))+")",rows)
        with r:
            r.execute("INSERT INTO issues(stamp,source,reason) VALUES(?,?,?)",(stop+3,"lab","catch_up"))
        b=take(data,store,lo,stop,previous=a["anchor"],lab=True,receipts=receipts)
        require(b["reused_bytes"]>0 and b["new_bytes"]>0,"not an incremental update")
        for receipt,n in ((a,1),(b,2)):
            dbdir=restore(store,receipt["anchor"],out)
            marker="VERIFIED.sha256" if receipt["report"]["grade"]=="complete" else "REPLAY_WITH_GAPS.sha256"
            require((dbdir/marker).read_text()==receipt["anchor"],"restore receipt")
            with closing(database(dbdir/"record.sqlite")) as db:
                require(db.execute("SELECT count(*) FROM issues WHERE source='lab'").fetchone()==(n,),
                        "incorrect update count")
        require(files(source)==original,"original changed")
        return dict(name=name,source=expected,source_unchanged=True,concurrent_commit=True,
                    later_appended={k:len(rows) for _,k,rows in staged},generations=[a,b])


if __name__=="__main__":
    report=dict(scope="isolated WALS on copies",started=int(time.time()),
                captures=[stream("field01",1797228240000,1797228300000,1797228360000),
                          stream("field02",1797228480000,1797228540000,1797228540000)])
    print(json.dumps(report,indent=2))
