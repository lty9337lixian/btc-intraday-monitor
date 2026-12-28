"""Local 6C publication bound to one independently restored generation. No network."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
from . import cold, db
from .daily import ensure_registry
from .wire import catalogue, DBS, LINE, ensure, encode, digest, exact, HEX
from ..offline_archive import database
from ..phase6c.store import identity


def folder_for(store,key,raw):
    ensure(type(key) is str and HEX.fullmatch(key),"invalid database anchor")
    ensure(raw is None or type(raw) is str and HEX.fullmatch(raw),"invalid raw anchor")
    return store.verified/("two-"+key if raw is None else key+"-"+raw)


def saved_report(store,key,raw):
    folder=folder_for(store,key,raw)
    ensure(folder.resolve(strict=True)==folder and folder.is_dir(),"wrong recovery folder")
    cold.writable(folder)
    index=store.root/"recovery_receipts"
    cold.writable(index)
    ref=cold.read_file(index/folder.name,1024)
    expected=json.loads(ref)["report"]
    ensure(type(expected) is str and HEX.fullmatch(expected)
           and ref==encode(dict(report=expected,db=key,raw=raw))
           and digest(cold.read_file(folder/"recovery.json",LINE))==expected,
           "recovery receipt changed")
    return expected


def verify_restored(store,kind,key,raw_key,report,*,witness=None):
    """The separately held report digest authorises the exact subset, never salvage."""
    ensure(kind in db.PROOFS and type(report) is str and HEX.fullmatch(report),"bad proof selector")
    folder=folder_for(store,key,raw_key)
    ensure(saved_report(store,key,raw_key)==report,"wrong recovery receipt")
    def pin(p):
        if witness is not None:witness[p]=identity(p)
    receipt=folder/"recovery.json"
    pin(receipt)
    body=cold.read_file(receipt,LINE)
    ensure(digest(body)==report,"recovery receipt changed")
    proof=json.loads(body)
    ensure(encode(proof)==body and proof["rescue"] is False and proof[kind]==key
           and proof["raw"]==raw_key,"wrong recovery identity")
    _,doc=store.history(kind,key)
    db.validate(doc)
    ensure(doc["proof"]==db.PROOFS[kind] and doc["at"]==proof["source_at"]
           and type(proof["verified_at"]) is int
           and doc["at"]<=proof["verified_at"]<=cold.timestamp()+1000,"generation mismatch")
    entries=doc["entries"] if raw_key is not None else doc["entries"][:2]
    trade=len(entries)==3
    hashes={e["name"]:e["sha256"] for e in entries}
    scope="full" if trade else "pair_and_depth" if raw_key else "two"
    expected_scope={"full":"sqlite_and_its_registered_bytes_only",
                    "pair_and_depth":"two_databases_and_registered_bytes",
                    "two":"two_databases_only"}
    ensure(proof["scope"]==expected_scope[scope] and proof["gap_free"] is None,
           "wrong recovery status")
    ensure(proof["trades_included"] is trade and proof["raw_verified"] is (raw_key is not None)
           and proof["database_sha256"]==hashes and
           proof["counts"]=={name:doc["counts"][name] for name in hashes},"wrong recovery scope")
    for e in entries:
        p=folder/e["name"]
        pin(p)
        ensure(exact(p).st_size==e["size"] and cold.hashfile(p)==e["sha256"],"changed restored database")
        ensure(not any(os.path.lexists(str(p)+ext) for ext in ("-wal","-shm","-journal")),
               "unexpected sidecar")
    raw_at=None
    count=0
    if raw_key is not None:
        ensure(type(raw_key) is str and HEX.fullmatch(raw_key),"bad raw anchor")
        _,raw=store.history("raw",raw_key)
        raw_at=raw["at"]
        ensure(raw["proof"]=="sealed_bytes_only" and raw_at==proof["raw_at"]
               and entries[1]["stop"]<=raw_at<=proof["verified_at"]+1000,"old or mismatched inventory")
        catalogue(raw["rows"])
        with closing(database(folder/"record.sqlite")) as c:
            rows=catalogue(c.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall())
        ensure_registry(rows,raw)
        count=len(rows)
        ensure(count==proof["registry_files"] and sum(x[1] for x in rows)==proof["bytes"],
               "wrong file count")
        for name,n,h in rows:
            p=folder/"depth"/name
            pin(p)
            ensure(exact(p).st_size==n and cold.hashfile(p)==h,"changed restored segment")
        registry=cold.digest(encode(rows))
    else:
        registry=None
    return dict(scope=scope,kind=kind,anchor=key,raw=raw_key,proof=report,source_at=doc["at"],
                times={e["name"]:[e["start"],e["stop"]] for e in entries},
                raw_at=raw_at,raw_count=count,registry=registry,verified_at=proof["verified_at"],
                source_digest=digest(b"".join(bytes.fromhex(hashes[n]) for n in DBS[:2])))


def check_selection(source,stamp,selection,witness):
    store=cold.Store(readonly=True)
    kind,key,raw,report=selection
    ensure(source==folder_for(store,key,raw),"unselected recovery source")
    result=verify_restored(store,*selection,witness=witness)
    ensure(result["source_at"]==stamp,"wrong source time")
    return result


def publish_selected(store,kind,key,raw,report):
    from ..phase6c import publish
    ensure(store.root==cold.BASE,"not formal vault")
    with store.lock("daily"),store.lock("db"),store.lock("raw"):
        _,doc=store.history(kind,key)
        return publish(folder_for(store,key,raw),doc["at"],selection=(kind,key,raw,report))


def main():
    os.umask(0o077)
    p=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    a=p.add_mutually_exclusive_group(required=True)
    a.add_argument("--db")
    a.add_argument("--pair")
    b=p.add_mutually_exclusive_group(required=True)
    b.add_argument("--raw")
    b.add_argument("--databases-only",action="store_true")
    p.add_argument("--report",required=True)
    opt=p.parse_args()
    print(json.dumps(publish_selected(cold.Store(),"db" if opt.db else "pair",
                                     opt.db or opt.pair,opt.raw,opt.report),ensure_ascii=False))


if __name__=="__main__":
    main()
