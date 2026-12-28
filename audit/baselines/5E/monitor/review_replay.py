"""Audit 5A evidence in a read-only, isolated copy. Never contacts an exchange."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path

from .minute_review import VERSION
from .review_store import ReviewStore
from .storage import encode


def replay(path, limit=1440):
    if not 1 <= limit <= 1440:
        raise ValueError("choose 1..1440 records")
    digest = hashlib.sha256()
    failures = []
    with closing(ReviewStore(path,readonly=True)) as db:
        # Do not keep a long read transaction while verifying the immutable records.
        ends = db.c.execute("SELECT end FROM cards WHERE version=? AND visible IS NOT NULL "
                            "ORDER BY end DESC LIMIT ?",(VERSION,limit)).fetchall()
        for (t,) in reversed(ends):
            run,generated,fence,body,net,spot,comp,result = db.c.execute(
                "SELECT run,generated,fence,body,net,spot,compare_side,result FROM cards "
                "WHERE version=? AND end=?", (VERSION,t)).fetchone()
            card = db.reconstruct(run,t,json.loads(fence),generated)
            encoded = encode(card)
            amounts = [x["net"] if x["side"] is not None else None
                       for x in (card["markets"]["perp"],card["markets"]["spot"])]
            if (encoded != body or amounts != [net,spot] or card["compare"] != comp
                    or card["result"] != result):
                failures.append(t)
            digest.update(encoded.encode())
    return dict(version=VERSION, records=len(ends), mismatches=failures, sha256=digest.hexdigest())


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    parser.add_argument("--minutes",type=int,default=1440)
    args=parser.parse_args()
    result=replay(args.directory,args.minutes)
    print(encode(result))
    if result["mismatches"] or not result["records"]:
        raise SystemExit(1)
