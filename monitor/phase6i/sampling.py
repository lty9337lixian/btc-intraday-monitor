"""One stream per exchange UTC day. Selection never consults subsequent prices."""
from collections import Counter
from decimal import Decimal as D,localcontext
from io import BytesIO, StringIO
import csv
from zipfile import ZipFile
from .base import M,DAY,ensure,epoch,stamp
from ..phase6h import trade_paths as tape
from ..phase6f.archives import verify

COLUMNS="day ms reason n buy sell gross net imbalance p0 p2 right delay history_bp start end".split()
STATES="unbracketed id_gap empty balanced stale moved light late warmup past_missing tail overlap chosen".split()


def table(rows,columns=COLUMNS):
    w=StringIO(newline="")
    writer=csv.DictWriter(w,fieldnames=columns,lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return w.getvalue().encode()


def span(bars,start):
    # Missing any minute -> unknown, even if the visible range is already wide.
    rows=[bars.get(start+j*M) for j in range(5)]
    if None in rows:
        return None
    with localcontext() as ctx:
        ctx.prec=40
        return (max(x[1] for x in rows)-min(x[2] for x in rows))*10000/rows[0][0]


def stream(file,day,info):
    ensure(next(file).strip()==tape.HEADER,"schema")
    last=0
    last_time=day
    for line in file:
        seq,p,q,amt,clock,flag=line.rstrip().split(b",")
        key,t=int(seq),int(clock)
        if not (last<key and last_time<=t<day+DAY and flag in (b"true",b"false")):
            raise ValueError("trade order, day or side")
        if last and key!=last+1:
            info["id_jumps"]+=1
        info["trades"]+=1
        last,last_time=key,t
        yield t,key,p,q,amt,flag==b"true"


def windows(ticks,begin,count=8640):
    it=iter(ticks)
    x,prev=next(it,None),None
    for t in range(begin,begin+10000*count,10000):
        while x and x[0]<t:
            prev,x=x,next(it,None)
        left=prev
        n=0
        buy=sell=D(0)
        while x and x[0]<t+2000:
            value=tape.positive(x[2])*tape.positive(x[3])
            ensure(value==tape.positive(x[4]),"quote mismatch")
            if x[5]:
                sell+=value
            else:
                buy+=value
            n+=1
            prev,x=x,next(it,None)
        row=dict(ms=t)
        if left is None or x is None:
            reason="unbracketed"
        elif x[1]-left[1]!=n+1:
            reason="id_gap"
        elif not n:
            reason="empty"
        elif buy==sell:
            reason="balanced"
        elif t-left[0]>1000 or t+2000-prev[0]>1000:
            reason="stale"
        else:
            reason="ok"
            total=buy+sell
            net=buy-sell
            row.update(n=n,buy=buy,sell=sell,net=net,gross=total,imbalance=abs(net)/total,
                       p0=tape.positive(left[2]),p2=tape.positive(prev[2]),right=x[0],
                       delay=x[0]-t-2000)
        yield dict(row,reason=reason)
    for _ in it:
        pass


def decide(r,bars,begin,available):
    if r["reason"]!="ok":
        return r["reason"]
    t=r["ms"]
    if abs(r["p2"]-r["p0"])*20000>r["p0"]:
        return "moved"
    if r["gross"]<100000:
        return "light"
    if r["delay"]>1000:
        return "late"
    back=t//M*M-5*M
    if back<begin:
        return "warmup"
    r["history_bp"]=span(bars,back)
    if r["history_bp"] is None:
        return "past_missing"
    start=((r["right"]+30000+M-1)//M)*M
    r.update(start=start,end=start+5*M)
    if r["end"]>begin+DAY:
        return "tail"
    return "overlap" if t<available else "chosen"


def select(iterator,bars,day):
    start=epoch(day)
    result=[]
    available=start
    for i,v in enumerate(iterator):
        ensure(v["ms"]==start+i*10000,"grid missing")
        r=dict(v,day=day.isoformat())
        r["reason"]=decide(r,bars,start,available)
        if r["reason"]=="chosen":
            ensure(r["start"]>=r["right"]+30000 and r["ms"]>=available,"not prospective")
            available=r["end"]
        result.append(r)
    return result


def one(day,raw,proof,bars):
    name=f"BTCUSDT-trades-{day}.zip"
    digest=verify(raw,proof,name)
    info=dict(zip=digest,check=stamp(proof),trades=0,id_jumps=0)
    with ZipFile(BytesIO(raw)) as z, localcontext() as ctx:
        ctx.prec=50
        member,=z.infolist()
        ensure(member.filename==name[:-4]+".csv" and 0<member.file_size<=1024**3,"daily member")
        with z.open(member) as file:
            rows=select(windows(stream(file,epoch(day),info),epoch(day)),bars,day)
    ensure(len(rows)==8640 and info["trades"]>0,"empty day")
    return rows,info


def splits(rows):
    reasons=Counter(x["reason"] for x in rows)
    ensure(set(reasons)<=set(STATES),"unknown code")
    return {k:reasons[k] for k in STATES}
