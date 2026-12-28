"""Second read of the sealed file registry and sample identities, without reading any .gz."""
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys


def index(root, stamps):
    if not 1<=len(stamps)<=3 or len(set(stamps))!=len(stamps):
        raise ValueError("expected one to three distinct segment timestamps")
    items=[]
    with closing(sqlite3.connect((root/"record.sqlite").resolve().as_uri()+"?mode=ro",uri=True,timeout=.3)) as c:
        c.execute("PRAGMA query_only=ON")
        for stamp in sorted(stamps):
            rows=c.execute("SELECT name,length,sha256 FROM files WHERE name LIKE ?",
                           (str(stamp)+"-%",)).fetchall()
            if len(rows)!=1:
                raise ValueError("unknown segment")
            generation=rows[0][0].split("-",1)[1].split(".")[0]
            raw=c.execute("SELECT body FROM seconds WHERE ok=1 AND t BETWEEN ? AND ? ORDER BY t",
                          (stamp//1000*1000,stamp+59999)).fetchall()
            samples=[x for (v,) in raw if (x:=json.loads(v))["generation"]==generation
                     and x["received"]>=stamp]
            if not samples:
                raise ValueError("no eligible samples")
            encoded=json.dumps(samples,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
            items.append(dict(info=list(rows[0]),samples=len(samples),sample_sha256=sha256(encoded).hexdigest()))
    return items


if __name__=="__main__":
    print(json.dumps(index(Path(sys.argv[1]),[int(s) for s in sys.argv[2:]]),indent=2))
