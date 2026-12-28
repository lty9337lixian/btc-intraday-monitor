"""Materialise a chosen immutable DB and its registered raw files, without touching live data."""
import argparse
import os
import json
from pathlib import Path
import tempfile
from contextlib import closing
from .wire import catalogue, encode, digest, HEX, ensure, DBS
from .cold import Store, hashfile, room, private, fresh
from .db import assemble, PROOFS, subset, validate
from .daily import ensure_registry
from ..offline_archive import database


def materialize(store,db_key,raw_key,*,persist=False,kind="db",rescue=False,databases_only=False):
    """A subset is a deliberate choice. Rescue never repairs, appends to, or publishes a chain."""
    with store.lock("daily"):
        return _locked(store,db_key,raw_key,persist=persist,kind=kind,rescue=rescue,
                       databases_only=databases_only)


def _locked(store,db_key,raw_key,*,persist=False,kind="db",rescue=False,databases_only=False):
    ensure(kind in PROOFS,"database channel required")
    ensure((raw_key is None)==databases_only,"choose either raw or two-database recovery")
    for key in ([db_key] if databases_only else [db_key,raw_key]):
        ensure(type(key) is str and HEX.fullmatch(key),"explicit anchors required")
    lookup=store.prefix if rescue else store.history
    with store.lock("db"),store.lock("raw"):
        _,doc=lookup(kind,db_key)
        ensure(doc["proof"]==PROOFS[kind],"unexpected proof level")
        validate(doc)
        from .release import folder_for
        target=folder_for(store,db_key,raw_key)
        if rescue:target=target.with_name("rescue-"+target.name)
        private(store.verified)
        ensure(not persist or not os.path.lexists(target),"destination already exists")
        if databases_only:
            doc=subset(doc)
        else:
            _,raw=lookup("raw",raw_key)
            ensure(raw["proof"]=="sealed_bytes_only","unexpected raw proof")
            ensure(type(raw["at"]) is int and raw["at"]>=doc["entries"][1]["stop"],
                   "raw inventory older than record snapshot")
            catalogue(raw["rows"])
        with tempfile.TemporaryDirectory(dir=store.verified,prefix=".check-") as tmp:
            stage=private(Path(tmp)/"restored")
            counts=assemble(store,doc,stage)
            ensure(counts==doc["counts"],"snapshot counts changed")
            with closing(database(stage/"record.sqlite")) as conn:
                rows=catalogue(conn.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall())
            evidence=dict(raw=raw_key,source_at=doc["at"],registry_files=len(rows),
                          database_sha256={e["name"]:e["sha256"] for e in doc["entries"]},
                          counts=counts,rescue=rescue,scope="two_databases_only",gap_free=None,
                          trades_included=doc["kind"]=="db",raw_verified=False)
            evidence[kind]=db_key
            if not evidence["trades_included"]:evidence["deferred"]="trades.sqlite"
            if not databases_only:
                ensure_registry(rows,raw)
                total=sum(r[1] for r in rows)
                room(stage,total)
                folder=private(stage/"depth")
                for name,size,key in rows:
                    fresh(folder/name,store.get(key,size))
                    ensure(hashfile(folder/name)==key,"restored bytes changed")
                evidence.update(bytes=total,additional_sealed=len(raw["rows"])-len(rows),
                                unregistered_at_raw_inventory=len(raw["unregistered"]),
                                raw_verified=True,raw_at=raw["at"],
                                scope="sqlite_and_its_registered_bytes_only" if kind=="db" else
                                      "two_databases_and_registered_bytes")
            from .cold import timestamp
            evidence["verified_at"]=timestamp()
            if persist:
                receipt=encode(evidence)
                fresh(stage/"recovery.json",receipt)
                ensure(not os.path.lexists(target),"destination occupied")
                fd=os.open(stage,os.O_RDONLY|os.O_DIRECTORY)
                try:os.fsync(fd)
                finally:os.close(fd)
                os.rename(stage,target)
                fd=os.open(store.verified,os.O_RDONLY|os.O_DIRECTORY)
                try:os.fsync(fd)
                finally:os.close(fd)
                # Independent of the restored tree. An interrupted write here
                # leaves an unpublishable directory, never a trusted new head.
                index=private(store.root/"recovery_receipts")
                fresh(index/target.name,encode(dict(report=digest(receipt),db=db_key,raw=raw_key)))
                evidence.update(path=str(target),report_sha256=digest(receipt))
            return evidence


def main():
    os.umask(0o077)
    cli=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    generation=cli.add_mutually_exclusive_group(required=True)
    generation.add_argument("--db",help="三库回执摘要")
    generation.add_argument("--pair",help="双库回执摘要，不含逐笔")
    scope=cli.add_mutually_exclusive_group(required=True)
    scope.add_argument("--raw",help="完整盘口回执摘要")
    scope.add_argument("--databases-only",action="store_true",help="只恢复主库和分钟库，不核盘口")
    cli.add_argument("--rescue",action="store_true",help="隔离救回，须使用独立保存的可信摘要，不发布")
    cli.add_argument("--keep",action="store_true",help="在 verified 独立目录保留还原结果，默认只验后释放临时副本")
    opt=cli.parse_args()
    print(json.dumps(materialize(Store(),opt.db or opt.pair,opt.raw,persist=opt.keep,
                                 kind="db" if opt.db else "pair",rescue=opt.rescue,
                                 databases_only=opt.databases_only),indent=2))


if __name__=="__main__":
    main()
