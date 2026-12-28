"""Independent reference using trade prices only. A single forward cursor per UTC day."""
from collections import Counter
from datetime import date
from decimal import Decimal as D
from io import BytesIO
from zipfile import ZipFile
import argparse
from ..phase6f.archives import verify,DAY
from ..phase6f.f2 import csv_bytes
from ..phase6g import sources
from . import collect as c, reaction as r
from .base import DOC, DATA, encoded, output, ensure, locked, prior

HEADER = b"id,price,qty,quote_qty,time,is_buyer_maker"


def archives():
    pins,_ = r.guards()
    yield date(2026,12,13),c.ZIP,c.PROOF,None,None
    for day,f in sources.days():
        q = prior.DATA/"seven"/(f.name+".CHECKSUM")
        yield day,f,q,pins[f],pins[q]


def records(lines,midnight,info):
    ensure(next(lines).strip()==HEADER,"daily schema")
    old_id = 0
    old_t = midnight
    for line in lines:
        i,p,q,_,stamp,maker = line.rstrip().split(b",")
        n,t = int(i),int(stamp)
        if not (n>old_id and old_t<=t<midnight+DAY and maker in (b"true",b"false")):
            raise ValueError("daily sequence")
        if old_id and n!=old_id+1:
            info["id_jumps"]+=1
        old_id,old_t=n,t
        info["trades"]+=1
        yield t,n,p,q,maker==b"true"


def positive(raw):
    value = D(raw.decode("ascii"))
    ensure(value.is_finite() and 0<value<=10**8 and value.as_tuple().exponent>=-8,"trade price/size")
    return value


def windows(series,midnight,day,count=8640):
    it = iter(series)
    x,last = next(it,None),None
    for t in range(midnight,midnight+count*10000,10000):
        while x is not None and x[0]<t:
            last,x = x,next(it,None)
        left = last
        net = D(0)
        used = total = 0
        for edge in (2000,3000,7000):
            while x is not None and x[0]<t+edge:
                if edge==2000:
                    amount = positive(x[2])*positive(x[3])
                    net += -amount if x[4] else amount
                    used += 1
                total += 1
                last,x = x,next(it,None)
            if edge==2000:
                middle = last
            elif edge==3000:
                delay = last
        row = dict(day=day,ms=t)
        if left is None or x is None:
            yield dict(row,status="unbracketed")
        elif x[1]-left[1]!=total+1:
            yield dict(row,status="id_gap")
        elif not used:
            yield dict(row,status="empty")
        elif not net:
            yield dict(row,status="balanced")
        elif t-left[0]>1000 or t+2000-middle[0]>1000 or t+7000-last[0]>1000:
            yield dict(row,status="stale")
        else:
            p0,p2,p7 = [positive(v[2]) for v in (left,middle,last)]
            p3 = positive(delay[2]) if t+3000-delay[0]<=1000 else None
            yield dict(row,status="ok",net=str(net),n=used,p0=str(p0),p2=str(p2),
                       p3=str(p3) if p3 is not None else None,p7=str(p7),**r.moves(net,p0,p2,p7,p3))
    for _ in it:
        pass


def one(day,f,q,h,k):
    raw = locked(f,h,100*1024**2) if h else c.contents(f,64*1024**2)
    proof = locked(q,k,512) if k else c.contents(q,512)
    ensure(f.name==f"BTCUSDT-trades-{day}.zip","trade file day")
    pin = verify(raw,proof,f.name)
    info = dict(trades=0,id_jumps=0,sha256=pin)
    t = (day-date(1970,1,1)).days*DAY
    with ZipFile(BytesIO(raw)) as z:
        member, = z.infolist()
        ensure(member.filename==f.stem+".csv" and 0<member.file_size<=1024**3,"daily entry")
        with z.open(member) as lines:
            rows = list(windows(records(lines,t,info),t,str(day)))
    ensure(info["trades"]>0 and len(rows)==8640,"unexpected day")
    info["reasons"] = dict(Counter(x["status"] for x in rows))
    return rows,info


def summarize(rows):
    ok = [x for x in rows if x["status"]=="ok"]
    return dict(total=len(rows),reasons=dict(Counter(x["status"] for x in rows)),
                panel=r.panel(ok),delayed=r.panel(ok,lambda v:r.stats(v,delayed=True)),
                by_side={s:r.panel([x for x in ok if x["side"]==s]) for s in r.SIDES},
                contrast=r.compare(ok),later_contrast=r.compare(ok,delayed=True))


def run(record=False):
    all_rows,days = [],{}
    for args in archives():
        rows,info = one(*args)
        days[str(args[0])] = info
        all_rows.extend(rows)
        print(args[0],info["trades"],info["reasons"],flush=True)
    ensure(len(days)==8 and len({x["ms"] for x in all_rows})==len(all_rows)==69120,"calendar count")
    result = dict(version="6H-2-v1",source="trade",days=days,**summarize(all_rows))
    output(DATA/"trade_paths.csv",csv_bytes(all_rows),record)
    output(DATA/"by_day_side.csv",csv_bytes(result["contrast"]["detail"]),record)
    output(DOC/"H2_trades.json",encoded(result),record)
    return result


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    run(p.parse_args().record)
