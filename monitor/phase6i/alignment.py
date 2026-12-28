"""Post-selection audit. Historical period ends are not publication or arrival times."""
from collections import Counter
import csv
from decimal import Decimal as D
from io import StringIO
from . import base as b,forecast,context,cases

PERIODS="dfff3d2cb8ef2df6976b3977a2445e236b034eb3645daa53d04c1b29bad8bde1"
FIVE=5*b.M


def phase(r,t,s):
    key=r["stamp"]
    if r["reason"]!="ok":
        return "unknown"
    b.ensure(key is not None and 0<r["at"]-key<=35000,"depth age")
    if key<t:
        return "before_t"
    return "result" if key>=s else "between"


def check_periods():
    raw=b.locked(b.DATA/"oi_periods.csv",PERIODS,65536)
    rows=csv.reader(StringIO(raw.decode("ascii")),strict=True)
    b.ensure(next(rows)==["timestamp","sumOpenInterest"],"OI clock header")
    actual={}
    for i,(stamp,value) in enumerate(rows):
        t=b.epoch(forecast.TEST[0])+FIVE*i
        v=D(value)
        b.ensure(int(stamp)==t and v.is_finite() and v>0,"unexpected interval/value")
        actual[t]=v
    b.ensure(len(actual)==len(forecast.TEST)*288,"OI coverage")
    index=b.strict_json(b.locked(b.DOC/"I3_inputs.json",cases.PIN,16384))
    archive={}
    for d in forecast.TEST:
        _,z,p=context.release(d,"oi")
        a,c=index[str(d)]["oi"]["pins"]
        v=context.decode(d,"oi",b.locked(z,a,524288),b.locked(p,c,512))
        b.ensure(archive.keys().isdisjoint(v),"duplicate OI period")
        archive.update(v)
    b.ensure(archive==actual,"historical period alignment differs")
    return actual


def audit(data,record=False):
    periods=check_periods()
    output=[]
    count=Counter()
    pairs=0
    for x in data["cases"]:
        t,s=x["t"],x["start"]
        g=t//FIVE*FIVE
        b.ensure(g==x["oi_end"] and g-3*FIVE==x["oi_start"],"OI label")
        for label,v in ((x["oi_start"],x["oi_before"]),(x["oi_end"],x["oi_now"])):
            if v is not None:
                b.ensure(periods.get(label)==D(v),"mismatched OI observation")
                pairs+=1
        snaps=[]
        for i,r in enumerate(x["depth"]):
            b.ensure(r["at"]==t+i*30000,"reference clock")
            slot=phase(r,t,s)
            count[slot]+=1
            snaps.append(dict(reference_ms=r["at"],stamp_ms=r["stamp"],phase=slot,
                              relative_to_s_ms=r["stamp"]-s if slot!="unknown" else None))
        output.append(dict(t=t,s=s,oi_period_ends=[x["oi_start"],x["oi_end"]],
                           oi_sampled_at=None,oi_published_at=None,oi_received_at=None,
                           snapshots=snaps))
    details=dict(context_only=True,used_for_selection=False,observed_at_t=None,
                 oi_times="period_end_only",cases=output)
    summary=dict(periods_compared=len(periods),archive_equals_history=True,ends_compared=pairs,
                 minus_five_equal=sum(periods.get(t-FIVE)==v for t,v in periods.items()),
                 plus_five_equal=sum(periods.get(t+FIVE)==v for t,v in periods.items()),
                 frame_phase=dict(count),oi_arrival_verified=False,context_only=True)
    b.deliver({b.DATA/"timing.json":b.encoded(details),b.DOC/"I3_timing.json":b.encoded(summary)},record)
    return summary
