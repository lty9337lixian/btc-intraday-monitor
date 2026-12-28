"""Offline pilot acceptance. Compute from the market feed before opening expected labels."""
import json
import math
from collections import Counter
from datetime import datetime,timezone
from .history import load, ROOT, START, END
from .rules import factors, bucket, pairs, Gate, EVENTS


def iso(t):
    return datetime.fromtimestamp(t/1000,timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def compute(perp,spot):
    g=Gate()
    events=[]
    count=Counter()
    for t,f,s,q,p,rv,med,n in factors(perp,spot,START,END):
        count["points"]+=1
        if f is not None and q is not None and abs(f)>q:
            count["exceed"]+=1
        kind=g.accept(t,f,s,q)
        count[kind]+=1
        if kind in EVENTS:
            events.append((t,kind,bucket(t,f,p,rv,med),[float(x) for x in (f,s,q,p,rv,med)]))
    matches=pairs((t,k,b) for t,k,b,_ in events)
    rows=[[iso(t),*a,k,iso(matches[t]) if t in matches else None] for t,k,b,a in events]
    return rows,dict(count,events=len(events),pairs=len(matches)//2)


def main():
    rows,count=compute(load("perp"),load("spot"))
    expected=json.loads((ROOT/"tests/fixtures/pilot.json").read_text())["events"]
    errors=[]
    for r,e in zip(rows,expected,strict=True):
        if (r[0]!=e[0] or r[7:9]!=e[7:9] or
                any(not math.isclose(a,b,abs_tol=1e-10,rel_tol=0) for a,b in zip(r[1:7],e[1:7]))):
            errors.append(r[0])
    baseline=dict(points=26208,exceed=1146,events=526,opp=103,same=423,pairs=103)
    ok=not errors and all(count.get(k)==v for k,v in baseline.items())
    print(json.dumps(dict(ok=ok,counts=count,mismatches=len(errors),first=errors[:3])))
    if not ok:
        raise SystemExit(1)


if __name__=="__main__":
    main()
