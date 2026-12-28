"""Offline audit of two retained public BTC minutes. Writes only to temporary databases."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import gzip
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic
from statistics import median

from monitor.quality import verify_minute
from monitor.review_detail import Budget, read_detail
from monitor.review_store import ReviewStore
from monitor.storage import DB, encode
from monitor.tape import Tape, replay_block

FIXTURE = Path(__file__).resolve().parents[1]/"runtime/foundation_20261215/pair_01.json.gz"
SHA = "2052d6d053495b32bc897fd12c20cad30170e69e49ed78eaa46a2dda279d5c67"


def load():
    if hashlib.sha256(FIXTURE.read_bytes()).hexdigest() != SHA:
        raise ValueError("unexpected sample")
    with gzip.open(FIXTURE) as stream:
        rows=json.load(stream)
    for row in rows:
        for block in row["blocks"]:
            block[-1]=base64.b64decode(block[-1],validate=True)
    return sorted(rows,key=lambda r:r["card"][1])


def seed(root,x):
    with closing(DB(root)) as db, closing(ReviewStore(root)) as s, closing(Tape(root)) as t:
        with db.conn, s.c, t.conn:
            db.conn.executemany("INSERT INTO seconds VALUES(?,?,?)",x["seconds"])
            s.c.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",x["card"])
            s.c.executemany("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",x["evidence"])
            t.conn.executemany("INSERT INTO blocks VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",x["blocks"])


def original(x):
    end=x["card"][1]
    with TemporaryDirectory() as directory:
        root=Path(directory)
        seed(root,x)
        card=json.loads(x["card"][-2])
        out=dict(end=end,markets={})
        with closing(Tape(root,True)) as tape:
            for m,item in card["markets"].items():
                raw=next(json.loads(e[-1])["rows"][-1] for e in x["evidence"]
                         if e[1]==m+"_bar" and e[2]==item["batch"])
                proof=verify_minute(tape,m,end,item["received"],raw,evidence=True)
                if proof!=item["check"]:
                    raise AssertionError("published proof changed")
                out["markets"][m]={k:proof[k] for k in ("state","skipped","count","differences","digest")}
        durations=[]
        signatures=set()
        for _ in range(3):
            before=monotonic()
            d=read_detail(root,end,x["card"][4])
            durations.append(round((monotonic()-before)*1000,1))
            signatures.add(hashlib.sha256(encode(d).encode()).hexdigest())
            for m,item in card["markets"].items():
                bins=d["markets"][m]["bins"]
                assert (bins is not None)==(item["grade"]=="verified")
                if bins is not None:
                    assert len(bins)==12 and sum(z["count"] for z in bins)==item["count"]
                    assert d["markets"][m]["publication"]=="legacy"
        assert len(signatures)==1
        if card["markets"]["perp"]["grade"]!="verified":
            assert d["peak"] is None
        return dict(out,book_seconds=d["book"]["n"],
                    book_bins=sum(q["mean"] is not None for q in d["book"]["bins"]),
                    peak=d["peak"],read_ms=durations,detail_sha256=signatures.pop())


def race(seed_row, incoming, mode):
    """Replay of 205 blocks at maximum local speed, including the boundary blocks."""
    with TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=1) as pool:
        root=Path(directory)
        seed(root,seed_row)
        ready,loaded=Event(),Event()
        def reader():
            def permitted():
                ready.set()
                return mode=="cancel" and loaded.is_set()
            d=read_detail(root,seed_row["card"][1],seed_row["card"][4],
                          budget=Budget(live_probe=permitted))
            return d["markets"]["perp"]["reason"],d["peak"]
        with closing(Tape(root)) as tape:
            tape.cap=tape.size()+3*1024**2
            if mode!="baseline":
                future=pool.submit(reader)
                assert ready.wait(5)
            stamp=monotonic()
            latencies=[]
            n=high=0
            for i,block in enumerate(sorted(incoming["blocks"],key=lambda r:r[0])):
                if i==1:
                    loaded.set()
                tic=monotonic()
                key,m,lo,hi,start,end,count,received,published,source,digest,blob=block
                assert source=="ws"
                rows=replay_block((lo,hi,start,end,count,blob,digest))
                raw=[dict(id=j,time=t,price=p,qty=q,isBuyerMaker=maker,isRPITrade=rpi)
                     for j,t,p,q,_,maker,rpi in rows]
                tape.clock=lambda:published
                added,_=tape.append(m,raw,received,"ws")
                assert added==count
                n+=added
                high=max(high,(Path(str(tape.path)+"-wal")).stat().st_size)
                latencies.append((monotonic()-tic)*1000)
            elapsed=round((monotonic()-stamp)*1000,1)
            if mode!="baseline":
                reason,peak=future.result(timeout=5)
                assert (reason,peak)==(("busy",None) if mode=="cancel" else (None,original_peak))
            # Every new compressed block must agree with its original payload.
            new=tape.conn.execute("SELECT digest FROM blocks ORDER BY id DESC LIMIT ?",
                                  (len(incoming["blocks"]),)).fetchall()
            assert [r[0] for r in new]==[r[10] for r in sorted(incoming["blocks"],key=lambda r:-r[0])]
            checkpoint=tape.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            assert checkpoint==(0,0,0)
            return dict(mode=mode,blocks=len(latencies),writes_including_edges=n,
                        wall_ms=elapsed,p95_batch_ms=round(sorted(latencies)[int(.95*len(latencies))],2),
                        wal_peak=high,checkpoint=list(checkpoint))


if __name__=="__main__":
    old,high=load()
    samples=[original(old),original(high)]
    original_peak=samples[0]["peak"]
    assert original_peak is not None and samples[1]["peak"] is None
    runs=[race(old,high,m) for modes in (("baseline","concurrent","cancel"),
          ("concurrent","cancel","baseline"),("cancel","baseline","concurrent")) for m in modes]
    medians={m:median(r["wall_ms"] for r in runs if r["mode"]==m)
             for m in ("baseline","concurrent","cancel")}
    print(json.dumps(dict(sample_sha256=SHA,samples=samples,runs=runs,median_ms=medians),indent=2))
