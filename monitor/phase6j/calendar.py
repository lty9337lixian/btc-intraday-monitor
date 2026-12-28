"""Independent accounting by requested clock, before the 6H summary is accepted."""
from datetime import date,datetime,timedelta,timezone
from .base import ensure
from ..phase6h import custody as c

BJ=timezone(timedelta(hours=8))
DAY=86400000
M=60000
KINDS=("perp","spot","oi")
DATES=tuple(date(2026,12,27)+timedelta(days=i) for i in range(28))
BEGIN=int(datetime(2026,12,27,tzinfo=BJ).timestamp()*1000)
END=BEGIN+28*DAY


def utc_of(ms):
    return datetime.fromtimestamp(ms//1000,timezone.utc).date()


def counts(parts,k,grid):
    out=dict(verified=0,not_received=0,absent=0,unavailable=0,expected=0)
    for stamp in grid:
        out["expected"]+=1
        # A bin closing at midnight belongs to the previous day. A point does not.
        d=utc_of(stamp if k=="oi" else stamp-1)
        values=parts.get((d,k))
        if values is None:
            out["not_received"]+=1
        elif stamp not in values:
            out["absent"]+=1
        elif values[stamp] is True:
            out["verified"]+=1
        else:
            ensure(values[stamp] is False,"not boolean")
            out["unavailable"]+=1
    return out


def audit(files,report):
    c.account(report)
    ensure(report["study"]=="holdout" and len(files)==report["archive_count"],"study")
    plan=c.q.source.names("holdout")
    parts={}
    for i,(day,k,presence,meta) in enumerate(files):
        ensure((day,k)==plan[i][:2] and (day,k) not in parts and
               meta["utc"]==str(day) and meta["kind"]==k,"source order")
        parts[day,k]=presence
    def verify(row,k,grid):
        ensure(row[k]==counts(parts,k,grid),"coverage does not match timestamps")
    union=set()
    for i,d in enumerate(DATES):
        row=report["days"][str(d)]["coverage"]
        start=BEGIN+i*DAY
        for k in KINDS[:2]:
            verify(row,k,range(start+M,start+DAY+1,M))
        grid=range(start-15*M,start+DAY+1,5*M)
        verify(row,"oi",grid)
        union.update(grid)
    ensure(len(union)==8068 and min(union)==BEGIN-15*M and max(union)==END,"OI denominator")
    verify(report["full"],"oi",union)
    for k in KINDS[:2]:
        verify(report["warmup"],k,range(BEGIN-DAY+M,BEGIN+1,M))
        verify(report["tail"],k,range(END+M,END+62*M+1,M))
        verify(report["full"],k,range(BEGIN-DAY+M,END+62*M+1,M))


def files_by_day(summary,entries):
    plan=c.q.source.names("holdout")
    today=date.fromisoformat(summary["basis_utc"])
    ensure(summary["archives"]==len(entries) and tuple(c.q.KINDS)==KINDS,"wrong ledger")
    ready=waiting=future=0
    for i,(d,k,_) in enumerate(plan):
        if i<len(entries):
            ensure(d<today,"archive before cutoff")
            entry=entries[i]
            row=entry["input"]
            ensure(row["utc"]==str(d) and row["kind"]==k and entry["number"]==i+1,"wrong input")
            state="verified_pair"
            ready+=1
        else:
            row={}
            if d<today:
                state="due_not_local"
                waiting+=1
            else:
                state="not_closed"
                future+=1
        yield dict(sequence=i+1,utc=d.isoformat(),kind=k,cutoff_bj=str(d+timedelta(days=1))+" 08:00",
                   state=state,rows=row.get("present"),usable=row.get("available"),
                   expected=288 if k=="oi" else 1440,receipt=c.digest(entries[i]) if row else None)
    ensure((ready,waiting,future)==tuple(summary[s] for s in ("archives","due_missing","day_not_closed"))
           and ready+waiting+future==90,"day totals")


def check_receipt(v,protocol,before,after):
    ensure(v["version"]=="6J3-v1" and v["protocol"]==protocol and v["scored"] is False
           and v["before"]==before and v["after"]==after,"incorrect receipt")
    a,z=(datetime.fromisoformat(v[k]) for k in ("started","finished"))
    ensure(a.utcoffset()==z.utcoffset()==timedelta(0) and a<=z and a.date().isoformat()==
           before["basis_utc"]<=after["basis_utc"]<=z.date().isoformat(),"receipt clock")
    n=after["archives"]-before["archives"]
    due=before["due_missing"]
    reason="nothing_due" if not due else "received" if n==due else "http_404"
    ensure(type(v["added"]) is int and 0<=n<=due and v["added"]==n and v["status"]==reason,
           "incorrect intake status")
