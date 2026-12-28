"""Coverage only. Do not compute a return or select events from the holdout."""
from datetime import date,timedelta
import csv
from io import BytesIO,TextIOWrapper
from zipfile import ZipFile

from ..phase6f import archives as source
from ..phase6f.market import parse
from ..phase6d.daily import date6
from .base import DOC,baseline,ensure,locked,sha256,encoded

M,DAY = source.M,source.DAY
PIN = "7c028a6fccb1cdb398e878e59aa0c82807d8e1a1ee40c966b0942ae4a704e69e"
KINDS = ("perp","spot","oi")


def guard():
    baseline()
    locked(DOC/"G3_PROTOCOL.md", PIN, 12288)
    ensure(tuple(source.BRANCH)==KINDS,"provider order")


def inspect(raw,utc,k,name):
    ensure(0<len(raw)<=512*1024,"archive size")
    with ZipFile(BytesIO(raw)) as z:
        info, = z.infolist()
        ensure(info.filename==name[:-4]+".csv" and 0<info.file_size<=1024**2,"archive entry")
        with z.open(info) as f:
            lines = csv.reader(TextIOWrapper(f,encoding="ascii",newline=""),strict=True)
            values = parse(lines,k,(utc-date(1970,1,1)).days*DAY)
    expected = 288 if k=="oi" else 1440
    ensure(0<len(values)<=expected,"file record count")
    # Keep availability, never retain a price, flow or interest value in the progress ledger.
    return {t:v is not None for t,v in values.items()}


def read_files(study):
    guard()
    pending,manifest = source.inventory(study)
    plan = source.names(study)
    ready = plan[:len(plan)-len(pending)]
    lines = manifest.decode().splitlines()
    ensure(len(lines)==2*len(ready),"source index length")
    files = []
    for j,(d,k,name) in enumerate(ready):
        z = source.origin(study)/(k+"-"+name)
        proof = z.with_suffix(".zip.CHECKSUM")
        code,rel = lines[2*j].split("  ")
        pc,pr = lines[2*j+1].split("  ")
        ensure(source.DATA.parents[1]/rel==z and source.DATA.parents[1]/pr==proof,"index path")
        raw = locked(z,code,512*1024)
        source.verify(raw,locked(proof,pc,512),name)
        slots = inspect(raw,d,k,name)
        meta = dict(utc=d.isoformat(),kind=k,sha256=code,checksum_sha256=pc,
                    present=len(slots),available=sum(slots.values()))
        files.append((d,k,slots,meta))
    ensure(source.inventory(study)==(pending,manifest),"concurrent archive change")
    return files


def sequence(study,files):
    ensure(len(files)<=90,"too many source files")
    plan = source.names(study)
    slots = {k:{} for k in KINDS}
    present = set()
    prev = sha256(encoded([PIN,source.PIN,study])).hexdigest()
    ledger = []
    for i,(d,k,values,meta) in enumerate(files):
        ensure((d,k)==plan[i][:2] and (d,k) not in present and meta["utc"]==d.isoformat()
               and k==meta["kind"],"noncontiguous or mixed calendar")
        ensure(slots[k].keys().isdisjoint(values),"duplicate coverage")
        slots[k].update(values)
        present.add((d,k))
        if i%3==2:
            entry = dict(study=study,version="6G-3-v1",protocol=PIN,base=source.PIN,
                         utc=d.isoformat(),previous=prev,inputs=[x[3] for x in files[i-2:i+1]])
            prev = sha256(encoded(entry)).hexdigest()
            ledger.append(entry)
    return slots,present,ledger,prev


def coverage(slots,present,k,points):
    counts = dict(expected=len(points),verified=0,not_received=0,absent=0,unavailable=0)
    epoch = date(1970,1,1)
    for t in points:
        # A 00:00 close belongs to the preceding minute; OI is timestamped at the point itself.
        d = epoch+timedelta(days=(t if k=="oi" else t-M)//DAY)
        key = ("not_received" if (d,k) not in present else "absent" if t not in slots[k] else
               "verified" if slots[k][t] else "unavailable")
        counts[key] += 1
    return counts


def report(study,files):
    start,stop,utc = source.calendar(study)
    slots,present,ledger,tip = sequence(study,files)
    def minutes(a,b):
        return {k:coverage(slots,present,k,range(a+M,b+M,M)) for k in ("perp","spot")}
    daily = {}
    for a in range(start,stop,DAY):
        day = minutes(a,a+DAY)
        day["oi"] = coverage(slots,present,"oi",range(a-15*M,a+DAY+M,5*M))
        daily[date6(a)] = dict(coverage=day,complete=all(v["expected"]==v["verified"] for v in day.values()))
    warm,tail = minutes(start-DAY,start),minutes(stop,stop+62*M)
    full = minutes(start-DAY,stop+62*M)
    full["oi"] = coverage(slots,present,"oi",range(start-15*M,stop+M,5*M))
    n = len(files)
    pending = source.names(study)[n:]
    next_day = pending[0][0].isoformat() if pending else None
    return dict(version="6G-3-v1",study=study,start=date6(start),last=date6(stop-M),
                tail_end=date6(stop+62*M,"%Y-%m-%d %H:%M"),utc_last=utc[-1].isoformat(),
                archive_count=n,remaining=90-n,days_available=sum(x["complete"] for x in daily.values()),
                complete_utc=len(ledger),next_utc=next_day,next_kind=pending[0][1] if pending else None,
                all_inputs=(n==90),perp_usable=(full["perp"]["verified"]==full["perp"]["expected"]),
                warmup=warm,tail=tail,full=full,days=daily,head=tip,scored=False),ledger
