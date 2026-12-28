"""Offline migration rehearsal with synthetic version labels. Never sign a production receipt."""
from contextlib import closing
import os
from dataclasses import dataclass
from . import cold,db
from .wire import ensure,digest,encode,DBS
from ..offline_archive import database
from ..retention_check import extends,tables

EXPERIMENT="54965456b0d0e4634709267c3997ab3dd8319a8ce42d7efb5c24f8f5f9fd9c1b"
STAGES=(("original",cold.PIN),("candidate-1",EXPERIMENT),
        ("candidate-2",EXPERIMENT),("rollback",cold.PIN))
DIAGNOSTICS={"clock_probes_v1":[("id","INTEGER"),("run","INTEGER"),("wall","INTEGER"),
    ("rtt","INTEGER"),("elapsed","INTEGER"),("offset","INTEGER"),("state","TEXT"),
    ("error","TEXT"),("held","INTEGER"),("expires","INTEGER")],
    "depth_unsealed_v1":[("name","TEXT"),("length","INTEGER"),("state","TEXT")]}


def inspect(folder,stage,source):
    ensure((stage,source) in STAGES,"unrecognised model")
    counts={}
    for name in DBS:
        p=folder/name
        cold.exact(p)
        ensure(not any(os.path.lexists(str(p)+ext) for ext in ("-wal","-shm","-journal")),
               "open or ambiguous source")
        with closing(database(p)) as c:
            known=db.REQUIRED[name]
            extra=DIAGNOSTICS if name=="record.sqlite" and stage!="original" else {}
            ensure(tables(c)==known|set(extra) and not c.execute(
                "SELECT 1 FROM sqlite_master WHERE type IN ('view','trigger')").fetchone(),"unapproved schema")
            layout={k:c.execute("PRAGMA table_xinfo("+k+")").fetchall() for k in known}
            ensure(digest(encode(layout))==db.SCHEMA[name],"changed base schema")
            for table,cols in extra.items():
                observed=c.execute("PRAGMA table_xinfo("+table+")").fetchall()
                expected=[(i,key,kind,0,None,int(i==0),0) for i,(key,kind) in enumerate(cols)]
                ensure(observed==expected,"changed diagnostics schema")
                counts[table]=c.execute("SELECT count(*) FROM "+table).fetchone()[0]
    return counts


@dataclass(frozen=True)
class Witness:
    folder: object
    index: int
    key: str
    attestation: str


def bind(store,folder,index,key):
    ensure(type(index) is int and 0<=index<len(STAGES),"wrong lab stage")
    stage,source=STAGES[index]
    _,doc=store.history("db",key)
    db.validate(doc)
    ensure(doc["proof"]==db.PROOFS["db"] and digest(encode(doc))==key,"wrong lab receipt")
    hashes={e["name"]:e["sha256"] for e in doc["entries"]}
    body=dict(source=source,stage=stage,receipt=key,at=doc["at"],hashes=hashes)
    ensure(folder.resolve(strict=True)==folder and folder.is_relative_to(store.verified),
           "not a restored lab directory")
    ensure(all(cold.hashfile(folder/n)==h for n,h in hashes.items()),"swapped lab content")
    return Witness(folder,index,key,digest(encode(body)))


def transition(store,old_ref,new_ref):
    for ref in (old_ref,new_ref):
        ensure(bind(store,ref.folder,ref.index,ref.key)==ref,"lab witness changed")
    a,b=STAGES[old_ref.index],STAGES[new_ref.index]
    left=(old_ref.folder,*a)
    right=(new_ref.folder,*b)
    _,old_doc=store.history("db",old_ref.key)
    _,new_doc=store.history("db",new_ref.key)
    ensure(left[0]!=right[0] and old_doc["at"]<new_doc["at"]
           and new_doc["prior"]==old_ref.key,"reused or unrelated generation")
    ensure(a in STAGES and b in STAGES and STAGES.index(b)==STAGES.index(a)+1,
           "nonsequential model")
    previous=inspect(*left)
    current=inspect(*right)
    for name in DBS:extends(left[0]/name,right[0]/name,name)
    if previous:
        with closing(database(left[0]/"record.sqlite")) as old,closing(
                database(right[0]/"record.sqlite")) as new:
            for table in DIAGNOSTICS:
                one=old.execute("SELECT * FROM "+table+" ORDER BY 1")
                two=iter(new.execute("SELECT * FROM "+table+" ORDER BY 1"))
                r=next(two,None)
                for saved in one:
                    while r and r[0]<saved[0]:
                        ensure(table=="depth_unsealed_v1","inserted below clock high water")
                        r=next(two,None)
                    ensure(r==saved,"lost or changed diagnostic")
                    r=next(two,None)
        if b[0]=="rollback":ensure(previous==current,"unexpected diagnostic write after rollback")
    return current
