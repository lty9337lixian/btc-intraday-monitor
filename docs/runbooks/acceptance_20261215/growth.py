"""Storage forecast only. The current caps, including the review admission margin, do not change."""
from datetime import datetime
import json
from pathlib import Path
import sys

MiB=2**20
GiB=2**30
CAP={"record":None,"trades":4*GiB,"review":GiB,"raw":8*GiB}


def estimate(now):
    docs=Path(__file__).resolve().parents[1]
    last=json.loads((docs/"phase_5a_release_20261214.json").read_bytes())
    prior=json.loads((docs/"phase_5a_overnight_20261215.json").read_bytes())["disk"]
    initial=int(datetime.fromisoformat(last["ts"]).timestamp()*1000)
    if now["archive"]["cap"]!=CAP["raw"] or now["archive"]["state"]!="ok":
        raise ValueError("unexpected archive status")
    rates={}
    for name,cap in CAP.items():
        raw=name=="raw"
        start=last["before"]["stamp"] if raw else initial
        first=prior[name]["previous_bytes"]
        value=now["archive"]["bytes"] if raw else now["storage"][name]["total"]
        days=(now["checked"]-start)/86400000
        if not .95<=days<=1.1 or value<=first:
            raise ValueError("expected a growing, roughly 24-hour cohort")
        per_day=(value-first)/days
        usable=cap-8*MiB if name=="review" else cap
        rates[name]=dict(first=first,started=start,now=value,days=round(days,6),cap=cap,
                         mib_per_day=round(per_day/MiB,2),
                         remaining_days=round(max(0,usable-value)/per_day,2) if cap else None,
                         gib_growth={str(d):round(d*per_day/GiB,3) for d in (4,30,90,120)})
    present=sum(v["now"] for v in rates.values())
    day=sum((v["now"]-v["first"])*86400000/(now["checked"]-v["started"]) for v in rates.values())
    return dict(asof=now["checked"],free_gib=round(now["free"]/GiB,3),rates=rates,
                total_gib_per_day=round(day/GiB,3),current_gib=round(present/GiB,3),
                all_120d_plus_current_gib=round((present+120*day)/GiB,3),
                plus_25_percent_gib=round(1.25*(present+120*day)/GiB,3))


if __name__=="__main__":
    print(json.dumps(estimate(json.loads(Path(sys.argv[1]).read_bytes())),indent=2))
