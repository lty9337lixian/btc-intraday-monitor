"""Validated point-in-time market summaries, never official backup receipts."""
import json
import re
import zlib
from pathlib import Path
from decimal import Decimal as D, localcontext
from ..phase5f.wire import encode, ensure, digest, fetch
from .extract import window6, DAY6, M6 as M

ROOT=Path(__file__).resolve().parents[2]
DATA=ROOT/'runtime/phase6d_20261226'
DOC=ROOT/'docs/runbooks/phase6d_20261226'
PIN='2564bdc8b9f5b598b660f4b4535378a718353d2c3f17e55e7ed5b7468409ff6f'


def integer(x):
    return type(x) is int and 0<=x<2**63


def decimal(x):
    ensure(type(x) is str and re.fullmatch(r'-?[0-9]{1,18}(?:\.[0-9]{1,18})?(?:[Ee]-?[0-9]{1,2})?',x),
           "invalid number")
    v=D(x)
    ensure(abs(v)<=10**18 and v.as_tuple().exponent>=-18,"amount outside bounds")
    return v


def validate_market(fields):
    ensure(type(fields) is list and len(fields)==7,"bad fields")
    n,o,c,q,b,d,g=fields
    if g=="unknown":
        ensure(all(k is None for k in fields[:6]),"mixed missing")
        return None
    ensure(g in ("aggregate","verified") and integer(n),"unknown quality")
    with localcontext() as ctx:
        ctx.prec=80
        o,c,q,b,d=map(decimal,(o,c,q,b,d))
        ensure(min(o,c)>0 and 0<=b<=q and 2*b-q==d and bool(n)==bool(q),"inconsistent amounts")
    return d if n else None


def validate6(day,rows,at):
    a,b=window6(day)
    ensure(integer(at) and at>b+300000 and type(rows) is list and 0<len(rows)<=(b-a)//M,"bad snapshot")
    prior=a
    for row in rows:
        ensure(type(row) is list and len(row) in (7,8),"row length")
        t,v,label,cut,n,p,s=row[:7]
        ensure(integer(t) and prior<t<=b and t%M==0 and integer(v) and t+15000<=v<=at and
               integer(n) and n<=1440,"invalid time")
        net=validate_market(p)
        validate_market(s)
        threshold=decimal(cut) if cut is not None else None
        ensure((n<1426)==(threshold is None) and (threshold is None or threshold>=0),"bad threshold")
        tag=("empty" if p[0]==0 else "unknown") if net is None else (
            "warming" if threshold is None else "normal" if net.copy_abs()<=threshold else
            "buy" if net>0 else "sell")
        ensure(label==tag and len(row)==7+int(tag in ("buy","sell") and t<=a+DAY6),"tag mismatch")
        if len(row)>7:
            ensure(type(row[7]) is list and len(row[7])==3,"context")
            for i,z in enumerate(row[7]):
                if z is None:continue
                end=t-15*M if i==0 else t
                ensure(type(z) is list and len(z)==4 and all(integer(x) for x in z[:3]) and
                       end-120000<z[0]<=end and z[0]-1000<=z[1]<=z[2]<=end+15000 and
                       (decimal(z[3])>0 if i<2 else abs(decimal(z[3]))<=1),"invalid context")
        prior=t
    return rows


def receive6(stream,day,now):
    h=fetch(stream)
    ensure(set(h)=={"size","sha","day","begin","rows"} and integer(h['size']) and
           0<h['size']<=200*1024 and integer(h['day']) and h['day']==day and
           integer(h['begin']) and integer(h['rows']),"bad header")
    blob=stream.read(h['size'])
    ensure(len(blob)==h['size'] and digest(blob)==h['sha'],"short or changed message")
    f=fetch(stream)
    ensure(not stream.read(1) and set(f)=={"end","valid","max_queue","checks","sha","day","elapsed_ms"}
           and all(integer(v) for k,v in f.items() if k!="sha")
           and f['day']==day and f['sha']==h['sha'] and h['begin']<=f['end']<=h['begin']+40000 and
           abs(now-f['end'])<=30000 and f['valid']==60 and f['checks']>=4 and f['max_queue']<50
           and f['elapsed_ms']<=40000,"bad footer")
    decoder=zlib.decompressobj()
    raw=decoder.decompress(blob,1024*1024)
    ensure(decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail,"bad data")
    rows=validate6(day,json.loads(raw),h['begin'])
    ensure(encode(rows)==raw and len(rows)==h['rows'],"bad rows")
    return rows,dict(h,**f)


def payload(day,bind):
    """Reconstruct the final reader for offline inspection only. Does not run it."""
    from ..phase5f import cold
    window6(day)
    ensure(type(bind) is str and re.fullmatch('[0-9a-f]{64}',bind),"wrong identity")
    parts=[cold.source_text("monitor/phase5e/probe.py",cold.PROBE_SHA)]
    for name in ("wire","watch","remote"):
        parts.append(cold.source_text(f"monitor/phase5f/{name}.py",cold.SOURCE_LOCK[name]))
    path=Path(__file__).with_name('extract.py')
    src=cold.read_file(path,32000)
    ensure(digest(src)==PIN,"unreviewed reader")
    parts.extend([src.decode(),f"WATCH_BINDING={bind!r}","try:","    protect()",
                  f"    export6({day},WATCH_BINDING)","except Exception as e:",
                  "    head(sys.stdout.buffer,dict(halt=public_error(e)))","    raise SystemExit(2)"])
    raw="\n".join(parts).encode()
    compile(raw,'daily-check','exec')
    return raw
