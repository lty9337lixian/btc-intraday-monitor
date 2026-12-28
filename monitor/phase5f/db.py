"""Receive, reconstruct and validate independent, sequential SQLite snapshots locally."""
from contextlib import contextmanager
import tempfile
import zlib
from .wire import *
from .cold import Store, private, channel, hashfile, room, timestamp, PIN
from ..retention_check import extends, tables
from ..offline_archive import database
from ..phase6c.store import ORIGIN
from ..supply_source import card_row, MINUTE_VERSION

# Exact 5A column types, defaults, hidden fields and composite primary key order.
SCHEMA={"record.sqlite":"b12fcf650a924df7869fbaa37689dc75db9fb0660595b5cf4e3d703ead8ea10c","trades.sqlite":"68d49dc1e4baea6adaf540172e7bb11fba5b769b321ea7130aad09addcc90072","review.sqlite":"2ad408066705efd1efd17af55f154d8aeaf693e5cbfe8c24a35750d56c9244f7"}
REQUIRED={"review.sqlite":{"cards","evidence","interruptions"},
          "record.sqlite":{"files","seconds","decisions","runs","bars","market","issues","labels","status","outbox"},
          "trades.sqlite":{"blocks","holes"}}


PROOFS={"db":"reconstructed_sqlite_only","pair":"two_databases_no_trades"}


def most_recent(store):
    return max((store.history(k) for k in PROOFS),key=lambda x:(x[1] or {}).get("at",0))


def validate(doc):
    ensure(doc["kind"] in PROOFS and doc["release"]==PIN and type(doc["at"]) is int and doc["at"]>0
           and [x["name"] for x in doc["entries"]]==list(DBS if doc["kind"]=="db" else DBS[:2]),
           "unexpected database set")
    last=doc["at"]
    for e in doc["entries"]:
        ensure(type(e["start"]) is int and type(e["stop"]) is int and
               last<=e["start"]<=e["stop"]<=e["start"]+25000 and
               e["stop"]-doc["at"]<=14400000 and type(e["size"]) is int
               and 0<e["size"]<=8*GIB and HEX.fullmatch(e["sha256"]),"bad database view")
        ensure(type(e["chunks"]) is list and len(e["chunks"])==(e["size"]+CHUNK-1)//CHUNK
               and all(HEX.fullmatch(k) for k in e["chunks"]),"bad database index")
        last=e["stop"]
    return doc


def receive(stream,store,skip,*,pair_only=False):
    hello=fetch(stream)
    t=hello["at"]
    ensure(hello==dict(kind="pair" if pair_only else "db",release=PIN,at=t) and type(t) is int and
           abs(t-timestamp())<=300000,"wrong database reader or clock")
    entries=[]
    added=0
    for db in (DBS[:2] if pair_only else DBS):
        e=fetch(stream)
        if db=="trades.sqlite" and e==dict(deferred=db,reason="writer_quota_reserve"):
            hello["kind"]="pair"
            break
        ensure(set(e)=={"start","stop","name","size"} and e["name"]==db
               and type(e["size"]) is int and 0<e["size"]<=8*GIB,"wrong DB")
        room(store.root,e["size"]*2)
        keys=[]
        full=sha256()
        for at in range(0,e["size"],CHUNK):
            obj=fetch(stream)
            size=min(CHUNK,e["size"]-at)
            key,n=obj["sha256"],obj["stored"]
            ensure(obj==dict(sha256=key,length=size,stored=n) and type(n) is int and
                   type(key) is str and HEX.fullmatch(key) and 0<=n<=CHUNK+2048,"bad block")
            if n:
                blob=stream.read(n)
                decoder=zlib.decompressobj()
                data=decoder.decompress(blob,size+1)
                ensure(len(blob)==n and decoder.eof and not decoder.unused_data
                       and not decoder.unconsumed_tail and len(data)==size,"compressed block")
                store.save(key,data)
                added+=n
            else:
                ensure(key in skip,"unadvertised block")
                data=store.get(key,size)
            full.update(data)
            keys.append(key)
        h=full.hexdigest()
        ensure(fetch(stream)==dict(finished=h),"whole DB hash")
        entries.append(dict(e,chunks=keys,sha256=h))
        print("snapshot_received",db,e["size"],flush=True)
    ensure(fetch(stream)==dict(done=digest(encode(entries)),at=t),"missing database proof")
    return validate(dict(hello,entries=entries)),added


def assemble(store,doc,folder):
    validate(doc)
    room(folder,sum(x["size"] for x in doc["entries"]))
    out={}
    for e in doc["entries"]:
        p=folder/e["name"]
        with p.open("xb") as f:
            left=e["size"]
            for h in e["chunks"]:
                data=store.get(h,min(left,CHUNK))
                f.write(data)
                left-=len(data)
            f.flush()
            os.fsync(f.fileno())
        ensure(left==0 and hashfile(p)==e["sha256"],"reconstruction mismatch")
        with closing(database(p)) as c:
            ensure(REQUIRED[p.name]<=tables(c),"missing BTC tables")
            layout={name:c.execute("PRAGMA table_xinfo("+name+")").fetchall()
                    for name in REQUIRED[p.name]}
            ensure(digest(encode(layout))==SCHEMA[p.name],"database schema mismatch")
            out[p.name]={name:c.execute("SELECT count(*) FROM "+name).fetchone()[0]
                         for name in sorted(REQUIRED[p.name])}
            if p.name=="record.sqlite":
                rows=c.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall()
                catalogue(rows)
                run=c.execute("SELECT started,stopped FROM runs ORDER BY id DESC LIMIT 1").fetchone()
                sec=c.execute("SELECT max(t) FROM seconds").fetchone()[0]
                ensure(run and run[1] is None and type(run[0]) is int and type(sec) is int
                       and 0<run[0]<=sec<=e["stop"] and e["start"]-sec<=12000,
                       "inactive recorder in snapshot")
            if p.name=="review.sqlite":
                first,_=card_row(c,ORIGIN[0],doc["at"])
                ensure(first and (first["end"],first["visible"],first["sha256"])==ORIGIN,
                       "wrong BTC review origin")
                last=c.execute("SELECT end,visible FROM cards WHERE version=? AND visible IS NOT NULL "
                               "ORDER BY end DESC LIMIT 1",(MINUTE_VERSION,)).fetchone()
                ensure(last and all(type(x) is int for x in last) and last[0]%60000==0 and
                       last[0]+15000<=last[1]<=e["stop"] and e["start"]-last[0]<=100000,
                       "stale or future review card")
                card_row(c,last[0],e["stop"])
            if p.name=="trades.sqlite":
                for market in ("perp","spot"):
                    latest=c.execute("SELECT received,ready FROM blocks WHERE market=? AND ready IS NOT NULL "
                                     "ORDER BY id DESC LIMIT 1",(market,)).fetchone()
                    ensure(latest and all(type(x) is int for x in latest) and
                           0<latest[0]<=latest[1]<=e["stop"],"missing or future tape")
    return out


@contextmanager
def restored(store,doc):
    with tempfile.TemporaryDirectory(dir=private(store.verified),prefix="btc-verified-") as tmp:
        d=Path(tmp).resolve()
        counts=assemble(store,doc,d)
        if "counts" in doc:ensure(counts==doc["counts"],"stored counts changed")
        yield d,counts


def subset(doc):
    validate(doc)
    return dict(doc,kind="pair",entries=doc["entries"][:2],
                counts={k:doc["counts"][k] for k in DBS[:2]})


def accept(store,prior,old,doc):
    validate(doc)
    ensure(doc["at"]<=timestamp()+300000 and doc["entries"][-1]["stop"]<=timestamp()+300000,
           "snapshot from future")
    if old:ensure(old["at"]<doc["at"],"non advancing backup")
    with restored(store,doc) as (p,counts):
        # The reduced receipt is separate. Resume a full generation against the
        # last full tape AND the most recent review, never against a stale pair.
        other=store.history("pair" if doc["kind"]=="db" else "db")[1]
        for earlier in (old,other):
            if earlier:
                ensure(earlier["at"]<doc["at"],"non advancing generation")
                selected=subset(earlier) if doc["kind"]=="pair" else earlier
                with restored(store,selected) as (q,_):
                    for name in DBS if doc["kind"]==earlier["kind"]=="db" else DBS[:2]:
                        extends(q/name,p/name,name)
    return store.commit(dict(doc,prior=prior,counts=counts,proof=PROOFS[doc["kind"]]))


def database_run(store=None,*,pair_only=False):
    store=store or Store()
    with store.lock("transfer"),store.lock("db"):
        previous={k:store.history(k) for k in PROOFS}
        skip=store.available("pair" if pair_only else "db")
        with channel("pair" if pair_only else "db",skip) as stream:
            doc,n=receive(stream,store,skip,pair_only=pair_only)
        ensure(previous=={k:store.history(k) for k in PROOFS},"receipt changed during pull")
        prior,old=previous[doc["kind"]]
        key=accept(store,prior,old,doc)
    return dict(anchor=key,kind=doc["kind"],at=doc["at"],transferred_zlib=n,
                views_ms=[x["stop"]-x["start"] for x in doc["entries"]])


def latest(store,consumer):
    # Keep the database generation and its stamp together. Never open an active DB.
    with store.lock("db"):
        key,doc=most_recent(store)
        ensure(doc and doc["proof"]==PROOFS[doc["kind"]],"no verified generation")
        ensure(key==digest(encode(doc)),"anchor changed")
        with restored(store,doc) as (d,counts):
            result=consumer(d,doc["at"])
        return dict(anchor=key,counts=counts,result=result)


if __name__=="__main__":
    os.umask(0o077)
    import argparse
    parser=argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--pair-only",action="store_true",help="只取分钟和主库，独立部分回执")
    print(json.dumps(database_run(pair_only=parser.parse_args().pair_only)))
