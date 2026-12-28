"""Reconstruct minute cards from the review journal in an isolated, read-only copy."""
import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path

from .market import MINUTE
from .minute_review import GRACE, VERSION
from .review_store import ReviewStore, publication
from .storage import encode
from .tape import MARKETS


def _window(db, limit, end):
    """Pin the calendar window, including cards whose publication never completed."""
    explicit = end is not None
    # Take the publisher's lock only to copy the index, never during reconstruction.
    with publication(db.path):
        first, latest = db.c.execute(
            "SELECT (SELECT min(end) FROM cards WHERE version=?), "
            "(SELECT max(end) FROM cards WHERE version=?)", (VERSION,VERSION)).fetchone()
        if end is None:
            end = latest
        if end is not None and (type(end) is not int or not MINUTE <= end < 2**63 or end % MINUTE):
            raise ValueError("expected a UTC minute end in milliseconds")
        start = end-(limit-1)*MINUTE if end is not None else None
        rows = dict(db.c.execute(
            "SELECT end,visible FROM cards WHERE version=? AND end BETWEEN ? AND ? ORDER BY end",
            (VERSION,start,end)).fetchall())

    # A short archive does not prove pre-start outages. For an explicitly requested
    # window, however, missing rows at either end are part of the denominator.
    before = limit if end is None else 0
    missing, unpublished, visible = [], [], []
    if end is not None:
        for t in range(start, end+1, MINUTE):
            if not explicit and t < first:
                before += 1
            elif t not in rows:
                missing.append(t)
            elif rows[t] is None:
                unpublished.append(t)
            else:
                visible.append((t, rows[t]))
    info = dict(anchor="explicit" if explicit else "latest_stored",
                first_end=start, last_end=end, expected=limit, visible=len(visible),
                before_archive=before, missing_ends=missing, unpublished_ends=unpublished,
                complete=len(visible)==limit)
    return info, visible


def replay(path, limit=1440, *, end=None):
    """Return card consistency and calendar coverage separately. No raw files are read."""
    if type(limit) is not int or not 1 <= limit <= 1440:
        raise ValueError("choose 1..1440 minutes")
    digest = hashlib.sha256()
    stored = hashlib.sha256()
    failures = []
    grades = {m:Counter() for m in MARKETS}
    with closing(ReviewStore(path,readonly=True)) as db:
        window, visible = _window(db, limit, end)
        for t, shown in visible:
            row = db.c.execute(
                "SELECT run,generated,fence,body,net,spot,compare_side,result FROM cards "
                "WHERE version=? AND end=?", (VERSION,t)).fetchone()
            try:
                # Fingerprint the stored fence (including depth and context markers)
                # separately. A fingerprint alone cannot authenticate the source files.
                stored.update(encode([t,shown,row]).encode())
                run,generated,fence,body,net,spot,comp,result = row
                card = db.reconstruct(run,t,json.loads(fence),generated)
                encoded = encode(card)
                digest.update(encoded.encode())
                amounts = [x["net"] if x["side"] is not None else None
                           for x in (card["markets"]["perp"],card["markets"]["spot"])]
                if (type(shown) is not int or type(generated) is not int
                        or not t+GRACE <= generated <= shown or encoded != body
                        or amounts != [net,spot] or card["compare"] != comp or card["result"] != result):
                    failures.append(t)
                    continue
                for m in MARKETS:
                    grades[m][card["markets"][m]["grade"]] += 1
            except (ValueError, TypeError, ArithmeticError, KeyError, IndexError, AttributeError):
                failures.append(t)
    return dict(version=VERSION, records=len(visible), mismatches=failures, sha256=digest.hexdigest(),
                stored_cards_sha256=stored.hexdigest(), window=window,
                visible_cards_consistent=bool(visible) and not failures,
                consistent_card_grades={m:dict(counts) for m,counts in grades.items()},
                scope="review.sqlite: visible minute cards reconstructed from journal and prior nets",
                not_verified=["trade_blocks", "book_seconds", "depth_archives", "bars_and_market_context"])


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    parser.add_argument("--minutes",type=int,help="Require this many consecutive minutes (1..1440)")
    parser.add_argument("--end",type=int,help="Last expected minute end, UTC milliseconds")
    args=parser.parse_args()
    result=replay(args.directory,1440 if args.minutes is None else args.minutes,end=args.end)
    print(encode(result))
    window=result["window"]
    if (not result["visible_cards_consistent"] or window["missing_ends"] or window["unpublished_ends"]
            or (args.minutes is not None and not window["complete"])):
        raise SystemExit(1)
