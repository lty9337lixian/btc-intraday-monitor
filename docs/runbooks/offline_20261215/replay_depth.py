"""Audit closed local samples only. No server access or forward-filled books."""
import base64
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from monitor.depth_trial import VERSION, Allowance, scan

ROOT=Path(__file__).resolve().parents[3]
ARCH=ROOT/"runtime/acceptance_20261215"
EVIDENCE=ROOT/"docs/runbooks/acceptance_20261215"
TRIALS=["phase45/trial01","phase45/trial02","phase45/trial03",
        "phase5a/field01","phase5a/field02","phase5a/field03","phase5b/field01","phase5b/field02"]


def segments():
    for subset in TRIALS:
        root=ROOT/"runtime"/subset
        db=root/"record.sqlite"
        if any(p.is_file() and p.stat().st_size for p in (root/"record.sqlite-wal",root/"record.sqlite-journal")):
            raise ValueError("closed copies required")
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro&immutable=1",uri=True)) as c:
            for info in c.execute("SELECT name,length,sha256 FROM files ORDER BY name"):
                if Path(info[0]).name!=info[0] or (root/"depth"/info[0]).is_symlink():
                    raise ValueError("invalid archive name")
                yield subset,info,(root/"depth"/info[0]).read_bytes()
    registry=json.loads((EVIDENCE/"archive_index.json").read_bytes())
    with (ARCH/"archive_01.jsonl").open() as stream:
        for idx,line in zip(registry,stream,strict=True):
            row=json.loads(line)
            if row["info"]!=idx["info"]:
                raise ValueError("cold snapshot changed")
            yield "peak_0633",idx["info"],base64.b64decode(row["raw"],validate=True)


def run():
    reports=[]
    gates={}
    last={}
    for folder,info,raw in segments():
        # Trial folders are separate experiments and may overlap in wall time.
        pair=gates.setdefault(folder,{False:Allowance(),True:Allowance()})
        reference,early=[scan(info,raw,pair[policy],adaptive=policy) for policy in (False,True)]
        if reference["first"]<=last.get(folder,0) or reference["loss_onsets"]!=early["loss_onsets"]:
            raise ValueError("unordered or inconsistent cohort")
        last[folder]=reference["last"]
        reports.append(dict(cohort=folder,sha256=sha256(raw).hexdigest(),name=info[0],
                            updates=reference["events"],starts_below=reference["starts_below"],
                            below_10bp=reference["loss_onsets"],
                            fixed=reference["signals"],adaptive=early["signals"]))
    return dict(version=VERSION,segments=len(reports),events=sum(x["updates"] for x in reports),
                below_10bp=sum(len(x["below_10bp"]) for x in reports),
                fixed_signals=sum(len(x["fixed"]) for x in reports),
                adaptive_signals=sum(len(x["adaptive"]) for x in reports),rows=reports)


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
