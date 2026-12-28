"""Local validation of the overlap with an exchange-provided spot daily archive."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sys

from monitor.backfill import day_lines, day_start, DAY
from .ledger_check import sequence

DAY_UTC=date(2026,12,14)
DIGEST="c268e2494860133d453d4423068c1903f5071150dc1cf19e6567136c37089813"
START=1797219120000


def exchange(path):
    daily=day_lines(path,"spot",DAY_UTC,DIGEST)
    flat=((k,stamp,a[1].decode("ascii"),a[2].decode("ascii"),a[5].lower()==b"true")
          for k,stamp,a in daily)
    return sequence(flat,START,day_start(DAY_UTC)+DAY)


if __name__=="__main__":
    print(json.dumps(exchange(Path(sys.argv[1]))))
