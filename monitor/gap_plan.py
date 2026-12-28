"""Export only the two published anchors of each recorded hole. Standard library, read only."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time
import zlib


def anchor(conn, market, ident, cutoff):
    block = conn.execute(
        """SELECT first_id,last_id,n,body,digest,received,ready FROM blocks
        WHERE market=? AND last_id>=? AND ready<=? AND received<=? ORDER BY last_id LIMIT 1""",
        (market, ident, cutoff, cutoff)).fetchone()
    if not block or block[0] > ident or block[5] > block[6]:
        raise ValueError("missing published anchor")
    if hashlib.sha256(block[3]).hexdigest() != block[4]:
        raise ValueError("corrupt anchor")
    rows = json.loads(zlib.decompress(block[3]))
    if (len(rows) != block[2] or rows[0][0] != block[0] or rows[-1][0] != block[1]
            or any(a[0]>=b[0] or a[1]>b[1] for a,b in zip(rows, rows[1:]))):
        raise ValueError("invalid anchor sequence")
    row = next((r for r in rows if r[0] == ident), None)
    if row is None:
        raise ValueError("anchor ID absent")
    return row, block[5], block[6]


def plan(directory, since=0):
    path = directory.resolve()/"trades.sqlite"
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=3)) as conn:
        conn.execute("PRAGMA query_only=ON")
        cutoff = time.time_ns()//1000000
        result = []
        # Published blocks never mutate. Do not pin the WAL for the entire export.
        holes = list(conn.execute("""SELECT h.market,lo,hi,before_ms,after_ms,noticed
            FROM holes h WHERE noticed BETWEEN ? AND ? AND EXISTS(
                SELECT 1 FROM blocks b WHERE b.market=h.market AND b.first_id<=h.hi+1
                AND b.last_id=(SELECT min(x.last_id) FROM blocks x
                               WHERE x.market=h.market AND x.last_id>h.hi)
                AND b.received=h.noticed AND b.ready<=?)
            ORDER BY h.market,lo""", (since, cutoff, cutoff)))
        for market,lo,hi,start,end,noticed in holes:
            left,_,_ = anchor(conn,market,lo-1,cutoff)
            right,received,ready = anchor(conn,market,hi+1,cutoff)
            if (market not in ("spot","perp") or hi<lo or start>end or received!=noticed
                    or left[1]!=start or right[1]!=end):
                raise ValueError("inconsistent gap")
            result.append(dict(market=market, left=left, right=right, noticed=noticed, ready=ready))
    return dict(version=1, symbol="BTCUSDT", asof=cutoff, since=since, gaps=result)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory",type=Path)
    cli.add_argument("--since",type=int,default=0,help="Earliest discovery, epoch ms")
    args = cli.parse_args()
    print(json.dumps(plan(args.directory,args.since),separators=(",",":")))
