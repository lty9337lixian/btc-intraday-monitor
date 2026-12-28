"""Run the preregistered offline study. Default mode recomputes and verifies without writing."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import gzip
from io import BytesIO
import json
import sys

from ..history import ROOT
from ..rules import Gate
from .archives import AUDIT, MANIFEST, bounds, study_month, verify_audit
from .events import candidate_minutes, match_minutes, score_five, score_minutes, select_five
from .gate import FREEZE, pinned
from .pilot import HERE
from .ranges import HOUR, observation, walk_forward
from .reporting import summarise
from .source import (CACHE, MINUTE as M, START, STOP, checked_file, digest, encode, months,
                     require, snapshot, store)
from .statistics import SEED, REPLICATES

CLARIFICATION = "da409a843969965018a4e8d8c012dad5b70dee72c851a013fe0c13d7d72a7e68"
SELECTED = tuple(months())[1:-1]


def code_inventory():
    package = ROOT / "monitor/phase6a"
    paths = (list(package.glob("*.py")) +
             [ROOT / "monitor" / name for name in ("__init__.py", "feed.py", "history.py", "rules.py", "replay.py")] +
             [HERE / name for name in ("PROTOCOL.md", "CLARIFICATION.md", "pilot.json",
                                       "freeze.sha256", "archives.json")])
    return {str(p.relative_to(ROOT)): digest(checked_file(p, 1024**2)) for p in sorted(paths)}


def check_lock(sha):
    pinned("CLARIFICATION.md", CLARIFICATION)
    data = checked_file(HERE / "research.json", 64*1024)
    require(digest(data) == sha, "wrong research lock")
    require(data == encode(code_inventory()), "study implementation or input lock changed")


def calendar(index):
    """Keep 30 days plus warm-up margins, one active month and one next-month page."""
    require(len(SELECTED) == 36 and bounds(SELECTED[0])[0] == START
            and bounds(SELECTED[-1])[1] == STOP, "study dates")
    all_months = tuple(months())
    tail = study_month(index, all_months[0])
    current = study_month(index, SELECTED[0])
    for i, month in enumerate(SELECTED):
        start, stop = bounds(month)
        following = study_month(index, all_months[i+2])
        inputs = {}
        for market, size, history, extra in (("perp", 5, 8658, 13), ("spot", 5, 3, 0),
                                              ("perp", 1, 1502, 61)):
            key = market, size
            available = tail[key][-history:] + current[key]
            require(len(available) == history+(stop-start)//(size*M)
                    and available[0].t == start-(history-1)*size*M and available[-1].t == stop,
                    "insufficient start-of-month history")
            tail[key] = available[-history:]
            data = available + following.get(key, [])[:extra]
            require(data[-1].t == stop+extra*size*M, "insufficient label boundary")
            inputs[key] = {c.t: c for c in data}
        yield month, start, stop, inputs
        current = following


def evaluate(index):
    gate = Gate()
    all_five, all_minutes, all_hours, monthly = [], [], [], []
    for month, start, stop, data in calendar(index):
        perp, spot, one = data["perp", 5], data["spot", 5], data["perp", 1]
        count5, five = select_five(perp, spot, gate, start, stop)
        count1, minute = match_minutes(candidate_minutes(one, start, stop))
        # No prices passed to either matching function. Never rematch after looking at a label.
        score_five(five, perp, stop+65*M)
        score_minutes(minute, one, stop+61*M)
        hours = [observation(one, t, stop+61*M) for t in range(start, stop, HOUR)]
        monthly.append(dict(month=month, start=start, h1=count5, h2=count1,
                            h3=Counter(r["state"] for r in hours)))
        all_five.extend(five)
        all_minutes.extend(minute)
        all_hours.extend(hours)
    windows = [(month, *bounds(month)) for month in SELECTED[12:]]
    folds, passed = walk_forward(all_hours, windows)
    summary, daily = summarise(monthly, all_five, all_minutes, all_hours, folds, passed)
    return summary, {"daily.csv": daily, "h1_events.jsonl.gz": pack(all_five),
                     "h2_events.jsonl.gz": pack(all_minutes), "h3_hours.jsonl.gz": pack(all_hours)}


def pack(records):
    target = BytesIO()
    with gzip.GzipFile(filename="", fileobj=target, mode="wb", compresslevel=6, mtime=0) as f:
        for r in records:
            f.write((json.dumps(r, sort_keys=True, separators=(",", ":"), allow_nan=False)+"\n").encode())
    return target.getvalue()


def compute(lock):
    check_lock(lock)
    verify_audit()
    index = snapshot(MANIFEST)
    summary, data = evaluate(index)
    check_lock(lock)
    summary["provenance"] = dict(version="btc-history-6a-v1", freeze_sha256=FREEZE,
                                 clarification_sha256=CLARIFICATION, research_sha256=lock,
                                 source_sha256=MANIFEST, audit_sha256=AUDIT, seed=SEED,
                                 blocks_days=7, replicates=REPLICATES, history_only=True,
                                 artifacts={name: digest(raw) for name, raw in data.items()})
    data["results.json"] = encode(summary)
    return data


def compare(data, lock, record=False):
    root = CACHE / "runs" / lock
    for name, raw in data.items():
        if record:
            store(root / name, raw)
        else:
            require(checked_file(root / name, len(raw)) == raw, "failed to reproduce " + name)
    if not record:
        for name in ("results.json", "daily.csv"):
            buf = checked_file(HERE / name, len(data[name]))
            require(buf == data[name], "published output changed: " + name)
    return {name: digest(raw) for name, raw in data.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lock", required=True, help="registered SHA-256 of research.json")
    parser.add_argument("--record", action="store_true", help="create immutable local derivative files")
    args = parser.parse_args()
    payload = compute(args.lock)
    fingerprints = compare(payload, args.lock, args.record)
    print(json.dumps(dict(mode="recorded" if args.record else "verified",
                          python=sys.version.split()[0], at_utc=datetime.now(timezone.utc).isoformat(),
                          files=fingerprints), indent=2))


if __name__ == "__main__":
    main()
