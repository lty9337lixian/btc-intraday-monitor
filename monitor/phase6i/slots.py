"""Choose in time order using only the locked A marks. No outcome is read for ranking."""
import argparse
import csv
from collections import Counter
from io import StringIO
from .base import DOC,DATA,M,DAY,ensure,locked,encoded,verify_stage,deliver,epoch,strict_json
from . import forecast,score,sampling

PIN="d93eaf801a916d1a7a77e6e494bf5d57ea36692cf98ea53408ff7be7053c2494"
METHOD="dd46dd447832efb9f264e75103c2de38a57fd2ff8d8afc790de2eb061d758bff"
COLS="ms day position reason".split()


def gate():
    forecast.source_guard()
    verify_stage(2,PIN)
    locked(DOC/"I3_METHOD.md",METHOD,12288)
    result=strict_json((DOC/"I2.json").read_bytes())
    ensure(result["decision"]=="stop_flow_trigger" and not all(result["checks"].values()),
           "requires the frozen A-only branch")


def choose(rows):
    previous=last=None
    used=Counter()
    picked=[]
    for r in rows:
        t=int(r["ms"])
        d=t//DAY
        ensure(previous is None or t>previous,"order")
        previous=t
        mark=r["marked_a"]
        ensure(mark in ("0","1"),"unknown mark")
        rank=None
        if mark=="0":
            reason="unmarked"
        elif used[d]>=3:
            reason="full"
        elif last is not None and t-last<60*M:
            reason="cooldown"
        else:
            reason="show"
            last=t
            used[d]+=1
            rank=used[d]
        picked.append(dict(ms=t,day=r["day"],position=rank,reason=reason))
    return picked


def run(record=False):
    gate()
    raw=locked(DATA/"predictions.csv",score.PRED,1024*1024)
    selected=choose(csv.DictReader(StringIO(raw.decode())))
    days={str(d):epoch(d) for d in forecast.TEST}
    ensure(len(selected)==945 and all(days[r["day"]]==r["ms"]//DAY*DAY for r in selected),"calendar")
    stats={d:dict(Counter(r["reason"] for r in selected if r["day"]==d)) for d in days}
    deliver({DATA/"display_slots.csv":sampling.table(selected,COLS),
             DOC/"I3_selection.json":encoded(stats)},record)
    return [r for r in selected if r["reason"]=="show"]


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    print(len(run(p.parse_args().record)))
