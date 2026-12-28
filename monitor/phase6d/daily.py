"""Build independent Beijing-day views. No access to an online database or a diary."""
from collections import Counter
from datetime import datetime,timedelta,timezone
from decimal import Decimal as D
from pathlib import Path
import io
import json

from ..phase6b import facts as sealed
from .input import DATA, DOC, M, DAY6, encode, digest, ensure, fetch, receive6, validate_market
from .extract import DEC20, project6

BJ=timezone(timedelta(hours=8))
FIRST=DEC20-5*DAY6
STOP=DEC20+6*DAY6
PROTOCOL="5c30efe36464aed710e1086330cbd21c4307c1eb916f7f75a5adcda53e5778ee"


def date6(t,fmt="%Y-%m-%d"):
    return datetime.fromtimestamp(t/1000,BJ).strftime(fmt)


def hh(t):
    return date6(t,"%H:%M")


def locked(path,pin,limit):
    ensure(path.resolve()==path and path.is_file() and path.stat().st_size<=limit,"unexpected file")
    data=path.read_bytes()
    ensure(digest(data)==pin,"input digest mismatch")
    return data


def check_protocol():
    locked(DOC/"PROTOCOL.md",PROTOCOL,32768)


def unpack(raw,day):
    # A locally locked frame was separately checked at acquisition. Verify its own time bounds again.
    stream=io.BytesIO(raw)
    head=fetch(stream)
    stream.read(head["size"])
    tail=fetch(stream)
    return receive6(io.BytesIO(raw),day,tail["end"])


def add_rows(rows,more):
    count=0
    for row in more:
        t=row[0]
        if t in rows:
            ensure(rows[t][:7]==row[:7] and (len(rows[t])==7 or rows[t]==row),"overlap conflict")
            count+=1
        rows[t]=row
    return count


def load():
    from .pins import FRAMES
    check_protocol()
    old=sealed.Archive()
    rows={}
    for t,c in old.cards.items():
        if c is None:continue
        r=project6(t,c['visible'],c['result'],c)
        validate_market(r[5])
        validate_market(r[6])
        rows[t]=r
    books={t:r["book"] for t,r in old.rows.items() if t in rows}
    info={}
    for day,pin in sorted(FRAMES.items()):
        path=DATA/("cards-%02d.msg"%day)
        block,meta=unpack(locked(path,pin,220000),day)
        info[str(day)]=dict(meta,overlap=add_rows(rows,block),receipt=pin)
    return dict(sorted(rows.items())),books,info


def pct(a,b):
    return 100*float(D(b)/D(a)-1) if a is not None and b is not None else None


def market(items,idx):
    xs=[r[idx] if r and r[idx][0] else None for r in items]
    good=[x for x in xs if x]
    start=xs[0][1] if xs[0] else None
    end=xs[-1][2] if xs[-1] else None
    def total(j):
        return str(sum(D(x[j]) for x in good)) if good else None
    return dict(minutes=len(good),empty=sum(bool(r) and r[idx][0]==0 for r in items),
        unknown=sum(bool(r) and r[idx][0] is None for r in items),first=start,last=end,change_pct=pct(start,end),
        quote=total(3),buy=total(4),net=total(5),verified=sum(x[6]=='verified' for x in good),
        aggregate=sum(x[6]=='aggregate' for x in good),count=sum(x[0] for x in good) if good else None)


def dayview(rows,books,start,*,asof=None):
    ensure(type(start) is int and (start-DEC20)%DAY6==0,"bad Beijing midnight")
    stop=start+DAY6
    ensure(asof is None or type(asof) is int and asof>=start,"bad cutoff")
    ends=range(start+M,stop+M,M)
    xs=[rows.get(t) if asof is None or t in rows and rows[t][1]<=asof else None for t in ends]
    shown=[r for r in xs if r]
    hits=[r for r in shown if r[2] in ('buy','sell')]
    states=dict(Counter(r[2] for r in shown))
    b=[books[r[0]] for r in shown if r[0] in books]
    due=1440 if asof is None else min(1440,max(0,(asof-start-15000)//M))
    return dict(day=date6(start),start=start,asof=asof,slots=1440,due=due,shown=len(shown),
        missing=due-len(shown),not_due=1440-due,status=states,
        ready=sum(states.get(k,0) for k in ('buy','sell','normal')),
        unknown=states.get('unknown',0),events=len(hits),late=sum(r[1]>=r[0]+M for r in shown),
        perp=market(xs,5),spot=market(xs,6),
        book_sample=len(b),book_complete=sum(x['full'] for x in b) if b else None,
        peak=max((r[0] for r in hits),key=lambda t:abs(D(rows[t][5][5])),default=None))


def timeline(rows,books):
    return [dayview(rows,books,a) for a in range(FIRST,STOP,DAY6)]
