"""Inspect observed duration and optional replay, never extrapolate a completed trial."""
import argparse
import hashlib
import json
from .storage import DATA, DB
from .feed import now_ms, floor_bar, STEP
from .rules import GRACE, VERSION
from .decision import at_cutoff
from .depth import replay


def health(db, window=None):
    con=db.conn
    if window is None:
        start,stop,seconds=con.execute("SELECT started,stopped,budget FROM runs ORDER BY id DESC LIMIT 1").fetchone()
    else:
        start,stop=window
        seconds=(stop-start)//1000
    end=stop or now_ms()
    if seconds is not None:
        end=min(end,start+seconds*1000)
    elapsed=max(0,(end-start)//1000)
    first=start//1000*1000
    valid,total=con.execute("SELECT coalesce(sum(ok),0),count(*) FROM seconds WHERE t>=? AND t<?",
                             (first,first+elapsed*1000)).fetchone()
    # A fixed daily window counts the decisions whose deadlines fall in (start, end].
    t0=floor_bar(start if window is None else start-GRACE)+STEP
    last=floor_bar(end-GRACE)
    expected=max(0,(last-t0)//STEP+1)
    results=list(con.execute("SELECT t,result,body FROM decisions WHERE version=? AND t BETWEEN ? AND ?",
                             (VERSION,t0,last)))
    good=0
    for _,kind,payload in results:
        d=json.loads(payload)
        if kind!="gap" and all(d.get("market",{}).get(m,{}).get("ratio") is not None for m in ("spot","perp")):
            good+=1
    reasons=list(con.execute("SELECT source,reason,count(*) FROM issues WHERE stamp BETWEEN ? AND ? GROUP BY 1,2",
                                (start,end)))
    return dict(start=start,stop=stop,budget_seconds=seconds,observed_seconds=elapsed,
                full_duration=bool(stop and seconds is not None and elapsed>=seconds),expected_points=expected,
                written_points=len(results),both_usable=good,missing_points=expected-good,
                alerts=sum(k=="opp" for _,k,_ in results),seconds_recorded=total,book_ok=valid,
                book_fraction=valid/elapsed if elapsed else None,issues=reasons,
                raw_bytes_directory=sum(p.stat().st_size for p in (db.directory/"depth").glob("*.gz")))


def verify(db):
    n_files=0
    n_events=0
    n_decisions=0
    legacy=unconfirmed=0
    for name,expected,sha in db.conn.execute("SELECT name,length,sha256 FROM files ORDER BY name"):
        if "/" in name or not name.endswith(".ndjson.gz"):
            raise ValueError("invalid archive reference")
        path=db.directory/"depth"/name
        with path.open("rb") as fh:
            if path.stat().st_size!=expected or hashlib.file_digest(fh,"sha256").hexdigest()!=sha:
                raise ValueError("archive checksum failed")
        count,_=replay(path)
        n_files+=1
        n_events+=count
    for t,payload in db.conn.execute("SELECT t,body FROM decisions WHERE version=? ORDER BY t",(VERSION,)):
        d=json.loads(payload)
        if "input_hash" not in d and "input_fence" not in d:
            continue
        d.pop("written",None)
        if "input_fence" in d:
            values=at_cutoff(db,t,fence=d["input_fence"])[-1]
            if values["input_fence"]["bars"] is None:
                unconfirmed+=1
        else:
            # Old rows can still be reproduced with their original timing convention.
            # Reproduction does not grant them post-commit visibility retroactively.
            values=at_cutoff(db,t)[-1]
            legacy+=1
        if json.loads(json.dumps(values))!=d:
            raise ValueError(f"replay mismatch at {t}")
        n_decisions+=1
    integrity=db.conn.execute("PRAGMA integrity_check").fetchone()[0]
    if integrity!="ok":
        raise ValueError("database integrity check failed")
    return dict(sealed_segments=n_files,replayed_updates=n_events,recomputed_inputs=n_decisions,
                legacy_inputs=legacy,confirmed_bar_prefixes=n_decisions-legacy-unconfirmed,
                unconfirmed_bar_prefixes=unconfirmed,integrity=integrity)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--verify",action="store_true")
    args=p.parse_args()
    db=DB(DATA.parent/"smoke" if args.smoke else DATA,readonly=True)
    try:
        out=health(db)
        if args.verify:
            out["verification"]=verify(db)
        print(json.dumps(out,indent=2))
    finally:
        db.close()
