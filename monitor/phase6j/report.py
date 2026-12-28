"""Reconstruct every ten-second slot offline and separate clocks from receipts."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from . import base as b, timing as t
from .timing import ensure
from ..phase6i.sampling import table


def validate(data):
    start,stop=data["attempt"],data["stop"]
    h,ticks=data["handshake"],data["ticks"]
    pre,post=data["pre"],data["post"]
    terminal=data["terminal"]
    ensure(terminal in ("finished","expired","disconnected","invalid","out_of_order","budget","internal_error")
           and data["version"]=="6J2-v1" and data["protocol"]==t.PIN,"unknown recording")
    ensure(len(data["slots"])==t.N and len(ticks)<=240000 and type(data["invalid_acks"]) is int
           and data["invalid_acks"]>=0 and (terminal!="budget" or len(ticks)==240000),"size")
    ensure(len(pre) in (0,2) and len(post) in (0,2) and (pre or not post)
           and (h is not None or not ticks) and (h is None or pre)
           and (terminal!="finished" or (h and post)),"missing time context")
    first=[start]+[r[k] for r in pre for k in ("begin","end")]
    if h:
        first.append(h)
    last=[r[k] for r in post for k in ("begin","end")]+[stop]
    points=first[:]
    seq=[]
    bad=data["disorder"]
    ensure((bad is not None)==(terminal=="out_of_order"),"order fault")
    for tick in [*ticks,*([bad] if bad is not None else [])]:
        k,stamp,event,kind,at=tick
        t.parse(dict(e="trade",s="BTCUSDT",t=k,T=stamp,E=event,X=kind),at)
        ensure(t.ordered(seq,tick)==(tick is not bad),"order")
        seq.append(tick)
        points.append(at)
    points.extend(last)
    for a,z in zip(points,points[1:]):
        t.elapsed(a,z)
    previous=first[-1]
    interrupted=False
    for index,item in enumerate(data["slots"]):
        check=item["check"]
        done=item["done"]
        ensure(type(item["index"]) is int and item["index"]==index and item["human"] is None,"slot identity")
        t.elapsed(previous,done)
        found=t.inspect(ticks,h,index) if h else None
        if found:
            ensure(not interrupted and b.encoded(found)==b.encoded(check),"boundary mismatch")
            t.elapsed(ticks[found["right"]][4],done)
            t.elapsed(done,last[0])
        elif check==dict(status="timeout"):
            ensure(not interrupted and h and done[1]>=t.limits(h,index)[2],"false timeout")
            t.elapsed(done,last[0])
        else:
            interrupted=True
            ensure(terminal!="finished" and check==dict(status=terminal),"missing outcome")
            t.elapsed(last[-2] if post else first[-1],done)
        previous=done
        if item["sent"] is not None:
            t.elapsed(done,item["sent"])
            previous=item["sent"]
        t.elapsed(previous,stop)
        points.append(done)
        replay=dict(sent=item["sent"],received=None,paint=None)
        if replay["sent"] is not None:
            points.append(replay["sent"])
        for kind in ("received","paint"):
            if (at:=item[kind]) is not None:
                t.accept(replay,kind,at)
                points.append(at)
                t.elapsed(at,stop)
    return t.bounds(pre,post,points) if pre and post else None

def iso(ms):
    if ms is None:
        return None
    return datetime.fromtimestamp(ms/1000,timezone.utc).isoformat(timespec="milliseconds")


def span(a,z):
    return None if a is None or z is None else round(t.elapsed(a,z),6)


def lines(data,offset):
    h=data["handshake"]
    for i,item in enumerate(data["slots"]):
        left,end,_=t.limits(h,i) if h else (None,None,None)
        c=item["check"]
        done,sent,receive,paint=(item[k] for k in ("done","sent","received","paint"))
        tick=data["ticks"][c["right"]] if "right" in c else [None]*5
        _,trade,event,_,read=tick
        row=dict(slot=i+1,start_utc=iso(left),end_utc=iso(end),status=c["status"],n=c.get("n"),
                 jumps=c.get("jumps"),other=c.get("other"),right_T=trade,right_E=event,
                 read=read and read[0],done=done[0],sent=sent and sent[0],
                 received=receive and receive[0],paint=paint and paint[0],human=None,
                 end_T=trade-end if read else None,T_E=event-trade if read else None,
                 read_done=span(read,done),done_sent=span(done,sent),read_received=span(read,receive),
                 read_paint=span(read,paint),sent_received=span(sent,receive),sent_paint=span(sent,paint))
        for key,point,ref in (("event_read",read,event),("end_read",read,end),("end_done",done,end),
                              ("end_received",receive,end),("end_paint",paint,end)):
            for j,suffix in enumerate(("_low","_high")):
                row[key+suffix]=point[0]+offset[j]-ref if point and read and offset else None
        yield row


def summarize(data):
    offset=validate(data)
    rows=list(lines(data,offset))
    valid=[r for r in rows if r["status"]=="ok"]
    def receipts(seq):
        return {k:sum(r[k] is not None for r in seq) for k in ("sent","received","paint","human")}
    measures=list(rows[0])[list(rows[0]).index("end_T"):]
    stats={k:t.stats(r[k] for r in valid) for k in measures}
    info=dict(version=data["version"],terminal=data["terminal"],all_slots=len(rows),valid=len(valid),
              ticks=len(data["ticks"]),all_receipts=receipts(rows),valid_receipts=receipts(valid),
              invalid_acks=data["invalid_acks"],status=dict(Counter(r["status"] for r in rows)),
              first_utc=rows[0]["start_utc"],end_utc=rows[-1]["end_utc"],clock_ms=offset,
              clock_valid=[sum(r["server_ms"] is not None for r in g) for g in (data["pre"],data["post"])],
              valid_ms=stats,human_elapsed_ms=None)
    return info,rows


SAMPLE="714fc3145110fbf81cc9f765bc8e8c290c5f309554001a5ec0206b251c19a47c"
ATTEMPT="82f97743688ecf58bc4b524bfaeb81ba83452fbf685074e3fa49e875233ba75f"


def recording():
    t.guard()
    attempt=b.locked(t.FOLDER/"attempt.json",ATTEMPT,4096)
    data=b.strict_json(b.locked(t.FOLDER/"sample.json",SAMPLE,64*1024**2))
    ensure(attempt==b.encoded(dict(version="6J2-v1",count=t.N,url=t.URL,protocol=t.PIN,
                                  created=data["attempt"])),"unexpected attempt")
    return data


def run(record=False):
    info,rows=summarize(recording())
    info.update(recording=SAMPLE,attempt=ATTEMPT,protocol=t.PIN)
    b.deliver({b.DOC/"J2.json":b.encoded(info),b.DATA/"timing.csv":table(rows,list(rows[0]))},record)
    return info


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    x=run(p.parse_args().record)
    print(x["terminal"],x["status"],x["all_receipts"],x["clock_ms"],x["valid_ms"]["read_paint"])
