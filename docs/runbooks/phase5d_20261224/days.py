"""Recompute the two newly available UTC archives. No network client or live database."""
from datetime import date
from decimal import localcontext
import json
from monitor.backfill import day_lines,filename
from monitor.phase5d.candidate import BASE,require
from docs.runbooks.peak_20261220.daily_scan import scan

DAYS=BASE/"runtime/phase5d_20261224/days"
EXTRA={
    19:"41fc6f6221b4eed1a1c4b5c975908f0e4e73e391cd4b6615836a7d8efb328b43",
    20:"81d5735908e009291d906b8286d7b4702f6d1ace19bce167bfaac38936dfadc7",
}


def run():
    with localcontext() as ctx:
        ctx.prec=50
        for number,key in EXTRA.items():
            day=date(2026,12,number)
            file=DAYS/(filename(day)+".zip")
            require(file.resolve()==file and file.is_file(),"sealed daily ZIP required")
            result=scan(day,day_lines(file,"perp",day,key))
            yield dict(result,sha256=key,bytes=file.stat().st_size)


if __name__=="__main__":
    print(json.dumps(list(run()),separators=(",",":")))
