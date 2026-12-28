"""Use the real store classes and two closed pressurized minutes in a disposable database."""
from contextlib import closing
from hashlib import sha256
from importlib.util import spec_from_file_location,module_from_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns
from statistics import median
import json
import sqlite3
import resource

from monitor.phase5d.candidate import build,require,VERSION
from monitor.review_store import ReviewStore,FILE
from tests.replay_foundation_samples import load


def imported(folder):
    location=folder/"monitor/review_store.py"
    spec=spec_from_file_location("monitor._query_trial",location)
    module=module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.ReviewStore


def shape(cls,folder,r):
    card=r["card"]
    f=json.loads(card[-1])
    plan=[]
    with closing(cls(folder,readonly=True)) as store:
        c=store.c
        c.execute("PRAGMA cache_size=-1536")
        c.execute("PRAGMA mmap_size=0")
        sql=[]
        c.set_trace_callback(sql.append)
        obj=store.reconstruct(card[2],card[1],f,card[3])
        c.set_trace_callback(None)
        statements=[s for s in sql if "FROM evidence " in s]
        require(len(statements)==4,"missing query")
        for query in statements:
            plan.append([row[3] for row in c.execute("EXPLAIN QUERY PLAN "+query)])
        for m in ("spot","perp"):
            require(obj["markets"][m]==json.loads(card[-2])["markets"][m],"market proof changed")
        calls=[0]
        def count():
            calls[0]+=1
            return 0
        c.set_progress_handler(count,100)
        runs=[]
        for _ in range(3):
            t=monotonic_ns()
            check=store.reconstruct(card[2],card[1],f,card[3])
            runs.append(round((monotonic_ns()-t)/1e6,3))
            require(check==obj,"replay changed")
        c.set_progress_handler(None,0)
        sig=sha256(json.dumps(obj,sort_keys=True).encode()).hexdigest()
        return dict(result=sig,median_ms=median(runs),runs_ms=runs,vm100=calls[0],plan=plan[0],
                    indexed=all(any("evidence_time" in detail for detail in p) for p in plan))


def run(days=(10,30,90)):
    rows=load()
    r=rows[-1]
    with TemporaryDirectory() as temp:
        lab=Path(temp).resolve()
        package=lab/"offline"
        meta=build(package)
        candidate=imported(package)
        result=[]
        with closing(ReviewStore(lab)) as store:
            c=store.c
            with c:
                for sample in rows:
                    c.executemany("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",sample["evidence"])
            for sample in rows:
                card=sample["card"]
                require(shape(ReviewStore,lab,sample)["result"]==shape(candidate,lab,sample)["result"],
                        "original and candidate differ")
            prev=0
            # Cardinality stress. Historical payloads are compact filler, never market evidence.
            # Use the same connection generation, increasing sequence numbers and four lanes.
            # Keep two real endpoints untouched by adding older rows with disjoint positive seqs.
            for d in days:
                n=d*1440
                for base in range(prev,n,1800):
                    with c:
                        c.executemany("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?)",
                            ((r["card"][2],channel,j+2000,r["card"][1]-(j+1500)*60000,
                             0,0,None,'x'*336) for j in range(base,min(base+1800,n))
                            for channel in ("spot_bar","spot_check","perp_bar","perp_check")))
                prev=n
                original=shape(ReviewStore,lab,r)
                indexed=shape(candidate,lab,r)
                require(indexed["indexed"] and indexed["result"]==original["result"],"index/equality")
                result.append(dict(days=d,evidence_rows=c.execute("SELECT count(*) FROM evidence").fetchone()[0],
                                   page_bytes=c.execute("PRAGMA page_count").fetchone()[0]*
                                              c.execute("PRAGMA page_size").fetchone()[0],
                                   original=original,candidate=indexed))
        return dict(version=VERSION,sqlite=sqlite3.sqlite_version,review_sha=meta["files"]["monitor/review_store.py"],
                    real_cards=len(rows),sizes=result,peak_rss_native=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
