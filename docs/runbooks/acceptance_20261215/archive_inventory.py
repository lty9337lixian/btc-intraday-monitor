"""Verify the compressed bytes of a closed, bounded cohort. Never hash the active gzip."""
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import sys
import time


def inventory(root,byte_limit):
    root=root.resolve(strict=True)
    started=time.time_ns()//1000000
    if not 0<byte_limit<=2*1024**3 or (root/"depth").is_symlink():
        raise ValueError("expected a private archive under 2 GiB")
    with closing(sqlite3.connect((root/"record.sqlite").as_uri()+"?mode=ro",uri=True,timeout=.3)) as db:
        db.execute("PRAGMA query_only=ON")
        rows=db.execute("SELECT name,length,sha256 FROM files ORDER BY name LIMIT 10001").fetchall()
    if (len(rows)>10000 or any(type(r[1]) is not int or r[1]<=0 for r in rows)
            or sum(r[1] for r in rows)>byte_limit):
        raise ValueError("audit budget exceeded")
    valid=[]
    bad=[]
    for name,size,digest in rows:
        path=root/"depth"/name
        if (not re.fullmatch(r"[0-9]{13}-[0-9a-f]{12}\.ndjson\.gz",name)
                or path.is_symlink() or not 0<size<=64*1024**2 or not path.is_file()
                or path.stat().st_size!=size):
            bad.append([name,"identity_or_size"])
            continue
        h=sha256()
        length=0
        with path.open("rb") as f:
            while chunk:=f.read(min(1024**2,size+1-length)):
                h.update(chunk)
                length+=len(chunk)
                time.sleep(.04*len(chunk)/1024**2)
        if length==size and h.hexdigest()==digest:
            valid.append([name,size,digest])
        else:
            bad.append([name,"size_or_sha256"])
    registry={k for k,_,_ in rows}
    extra=[p.name for p in (root/"depth").glob("*.gz") if p.name not in registry]
    return dict(started=started,ended=time.time_ns()//1000000,registered=len(rows),
                checked=len(valid),bytes=sum(r[1] for r in valid),failures=bad,
                registry_sha256=sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest(),
                outside_initial_registry=len(extra),old_outside=sum(n[:13].isdigit() and
                    int(n[:13])<started-3600_000 for n in extra),entries=valid)


if __name__=="__main__":
    print(json.dumps(inventory(Path(sys.argv[1]),int(sys.argv[2])),separators=(",",":")))
