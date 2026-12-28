"""BTC 5A bar evidence only. Pick the latest visible parent per run, market and minute.
No account access, file output, temporary table, or long-lived read transaction."""
from contextlib import closing
from pathlib import Path
import gzip
import json
import sqlite3
import sys
import time

M=60000


def read(root,start,stop,at):
    if not (start==1797227520000 and stop==1797752700000 and at==1797752880000 and
            at<=time.time_ns()//1000000):
        raise ValueError("only the specified 20 Dec acceptance")
    target=(root/"review.sqlite").resolve(strict=True)
    with closing(sqlite3.connect(target.as_uri()+"?mode=ro",uri=True,timeout=.25)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        for lo in range(start,stop,30*M):
            hi=min(lo+30*M,stop)
            time.sleep(.04)
            page=db.execute(
                "SELECT run,channel,seq,end,received,ready,payload FROM evidence INDEXED BY evidence_time "
                "WHERE end>? AND end<=? AND channel IN ('spot_bar','perp_bar') AND ready<=? AND received<=?",
                (lo,hi+3*M,at,at)).fetchall()
            current={}
            for run,channel,seq,last,received,ready,payload in page:
                if last%M or not last<=received<=ready<=at:
                    raise ValueError("invalid parent clock")
                batch=json.loads(payload)
                if len(batch["rows"])!=4:
                    raise ValueError("parent size")
                for i,b in enumerate(batch["rows"]):
                    end=last-(3-i)*M
                    if not lo<end<=hi:
                        continue
                    if len(b)!=12 or b[0]!=end-M or b[6]!=end-1 or batch["valid"][i] is not True:
                        raise ValueError("invalid bar")
                    key=(end,channel.split("_")[0],run)
                    row=(last,seq,received,ready,b[:11])
                    if key not in current or current[key][:2]<row[:2]:
                        current[key]=row
            for key,row in sorted(current.items()):
                yield (*key,*row)


if __name__=="__main__":
    with gzip.GzipFile(fileobj=sys.stdout.buffer,filename="",mode="wb",compresslevel=2,mtime=0) as out:
        for item in read(Path(sys.argv[1]),*map(int,sys.argv[2:])):
            out.write((json.dumps(item,separators=(",",":"),allow_nan=False)+"\n").encode())
