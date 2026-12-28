"""Export up to three sealed depth fragments and their contemporaneous samples. Read only."""
import base64
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import sys

LIMIT=4*1024**2
NAME=re.compile(r"([0-9]{13})-([a-f0-9]{12})\.ndjson\.gz")


def sample(root, stamps):
    root=root.resolve(strict=True)
    folder=root/"depth"
    if folder.is_symlink() or not 1<=len(set(stamps))==len(stamps)<=3:
        raise ValueError("invalid sample selection")
    remaining=LIMIT
    with closing(sqlite3.connect((root/"record.sqlite").as_uri()+"?mode=ro",uri=True,timeout=.3)) as db:
        db.execute("PRAGMA query_only=ON")
        for stamp in sorted(stamps):
            info=db.execute("SELECT name,length,sha256 FROM files WHERE name>=? AND name<?",
                            (str(stamp),str(stamp+1))).fetchall()
            if len(info)!=1:
                raise ValueError("expected a single sealed file")
            name,n,digest=info[0]
            match=NAME.fullmatch(name)
            if not match or int(match[1])!=stamp or not 0<n<=remaining:
                raise ValueError("file not eligible")
            file=folder/name
            if not file.is_file() or file.is_symlink() or file.stat().st_size!=n:
                raise ValueError("unexpected file")
            with file.open("rb") as f:
                body=f.read(n+1)
            if len(body)!=n or sha256(body).hexdigest()!=digest:
                raise ValueError("archive digest or size")
            remaining-=n
            valid=[]
            for t,raw in db.execute("SELECT t,body FROM seconds WHERE t>=? AND t<? AND ok=1 ORDER BY t",
                                    (stamp//1000*1000,stamp+60000)).fetchall():
                x=json.loads(raw)
                if x["generation"]==match[2] and x["received"]>=stamp and t<=x["sampled"]<t+1000:
                    valid.append(x)
            yield dict(info=info[0],samples=valid,raw=base64.b64encode(body).decode("ascii"))


if __name__=="__main__":
    for row in sample(Path(sys.argv[1]),[int(s) for s in sys.argv[2:]]):
        print(json.dumps(row,separators=(",",":")))
