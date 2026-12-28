"""Push a real busy public minute through the isolated collector at queue saturation.
Measures local replay, never the original server's reception or Internet capacity.
"""
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from hashlib import sha256
import json
import subprocess
import sys

from docs.runbooks.check_20261220 import audit
from docs.runbooks.peak_20261220.daily_check import ORIGINAL
from monitor.phase5d.candidate import build,require
from monitor.backfill import filename
from .days import DAYS,EXTRA

START=1797643740000
CHILD=r'''
from pathlib import Path
from datetime import date
import asyncio, json,sys
from monitor import peak_check
assert Path(peak_check.__file__).resolve().parent.parent==Path.cwd()
path,day,pin,start,bar=json.load(sys.stdin)
frames=peak_check.sample(Path(path),"perp",date.fromisoformat(day),pin,start)
answer=asyncio.run(peak_check.replay(frames,"perp",bar))
print(json.dumps(answer))
'''


def run():
    require(sha256((audit.HERE/"inputs.sha256").read_bytes()).hexdigest()==ORIGINAL,"unexpected inputs")
    audit.anchors()
    bar=audit.public()["perp"][START]
    day=date(2026,12,19)
    file=DAYS/(filename(day)+".zip")
    require(file.is_file() and file.resolve()==file,"invalid public ZIP")
    with TemporaryDirectory() as temp:
        folder=Path(temp).resolve()/"lab"
        meta=build(folder,stage=3)
        result=subprocess.run([sys.executable,"-B","-c",CHILD],cwd=folder,timeout=150,
                               input=json.dumps([str(file),day.isoformat(),EXTRA[19],START,bar]),
                               capture_output=True,text=True)
        require(result.returncode==0,result.stderr[-1400:])
        row=json.loads(result.stdout)
        require(row["count"]==row["expected"]==row["frames"]-2==79615 and row["skipped"]==242
                and row["rejected"]==0 and row["state"]=="jump_equal"
                and row["max_queue"]==20000,"unexpected replay")
        return dict(replay_only=True,day_sha=EXTRA[19],version=meta["version"],
                    candidate=sha256((folder/"candidate.json").read_bytes()).hexdigest(),result=row)


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
