"""Small, historical 5A projections. The production service never imports this file."""
from decimal import Decimal
import re
import json
import time
import zlib
import os
if __package__:
    from ..phase5f.wire import ensure, encode, digest
    from ..phase5f.watch import recent

M6=60000
DEC20=1797696000000
DAY6=1440*M6
VER6="btc-review-1m-v1"


def window6(day):
    ensure(type(day) is int and 20<=day<=25,"bad date")
    begin=DEC20+(day-20)*DAY6
    return begin,begin+DAY6+(62*M6 if day==25 else 0)


def facts6(m):
    return [m.get(k) for k in ("count","open","close","quote","buy","net","grade")]


def project6(t,v,r,c):
    ensure(c["version"]==VER6 and c["symbol"]=="BTCUSDT" and c["end"]==t and
           c["result"]==r and c["cutoff"]==t+15000 and t+15000<=c["generated"]<=v,"bad card")
    for m in ("spot","perp"):
        f=c["markets"][m]
        if f.get("grade")!="unknown":
            ensure(f["origin"]=="binance_1m" and f["exchange_ms"]==t-1 and
                   t<=f["received"]<=f["ready"]<=t+15000 and c["generated"]<=t+17000,
                   "late or alien bar")
            if f["grade"]=="verified":
                proof=f["check"]
                ensure(proof["state"]=="matched" and proof["end"]==t and
                       proof["count"]==proof["expected"]==f["count"] and not proof["skipped"]
                       and len(proof["differences"])==5 and all(Decimal(x)==0 for x in proof["differences"])
                       and type(proof.get("right")) is int and type(proof.get("left")) is int
                       and 0<proof["left"]<proof["right"] and proof["right"]-proof["left"]==f["count"]+1
                       and re.fullmatch("[0-9a-f]{64}",proof.get("digest") or "")
                       and proof["max_ready"]<=proof["received_by"]==f["received"]
                       and f["ready"]<=f["checked"]<=t+15000,"bad trade proof")
    return [t,v,r,c["threshold"],c["history"],facts6(c["markets"]["perp"]),facts6(c["markets"]["spot"])]


def context6(t):
    def value(kind,end):
        source="rest_live" if kind=="oi_live" else "ws"
        rows=recent("record.sqlite","SELECT t,received,ready,value FROM market "
            "WHERE kind=? AND t>? AND t<=? AND source=? AND received<=ready AND ready<=? "
            "ORDER BY t DESC,id DESC LIMIT 1",(kind,end-120000,end,source,end+15000))
        return list(rows[0]) if rows else None
    return [value("oi_live",t-15*M6),value("oi_live",t),value("funding_live",t)]


def export6(day,expected):
    a,b=window6(day)
    ensure(b+300000<millis(),"unfinished")
    guard=Guard(passive=True)
    def health6():
        guard.poll(force=True)
        w=WATCH_ROWS[-1]
        ensure(guard.binding==expected and not w["pending"] and w["valid"]==60 and
               max(w["backlog"])<50 and w["archive"]=="ok","collector health")
    health6()
    start=time.monotonic()
    data=[]
    prior=a
    contexts=0
    for lo in range(a,b,40*M6):
        ensure(time.monotonic()-start<8 and os.getloadavg()[0]<max(1,(os.cpu_count() or 1)*.8),
               "host pressure")
        hi=min(b,lo+40*M6)
        # PK ranges only. All WAL snapshots closed before waits, parsing and transmission.
        block=recent("review.sqlite","SELECT end,visible,result,body,run,generated FROM cards "
              "WHERE version=? AND end>? AND end<=? AND visible IS NOT NULL ORDER BY end LIMIT 40",
              (VER6,lo,hi))
        for t,v,r,body,run,made in block:
            ensure(prior<t<=hi and lo<t and t%M6==0 and v<=WATCH_ROWS[0]["ms"],"card time")
            c=json.loads(body)
            ensure(c["run"]==run and c["generated"]==made,"wrong publication")
            row=project6(t,v,r,c)
            if r in ("buy","sell") and t<=a+DAY6:
                contexts+=1
                ensure(contexts<=96,"limited events")
                row.append(context6(t))
            data.append(row)
            prior=t
        time.sleep(.018)
        if time.monotonic()-guard.last>=2:health6()
    health6()
    ensure(data and time.monotonic()-start<9,"slow telemetry")
    body=zlib.compress(encode(data),2)
    ensure(len(body)<=200*1024,"compressed length")
    before=WATCH_ROWS[0]["ms"]
    head(sys.stdout.buffer,dict(size=len(body),sha=digest(body),day=day,begin=before,rows=len(data)))
    for i in range(0,len(body),16384):
        if time.monotonic()-guard.last>=5:health6()
        sys.stdout.buffer.write(body[i:i+16384])
        sys.stdout.buffer.flush()
        time.sleep(.04)
    health6()
    ensure(service()==guard.ident and check_owner(guard.ident)==expected,"collector changed")
    head(sys.stdout.buffer,dict(end=WATCH_ROWS[-1]["ms"],valid=min(w["valid"] for w in WATCH_ROWS),
         max_queue=max(max(w["backlog"]) for w in WATCH_ROWS),checks=len(WATCH_ROWS),
         sha=digest(body),day=day,elapsed_ms=round((time.monotonic()-start)*1000)))
