"""The eight dated pairs are fixed. No external access on replay."""
from .base import DOC,DAYS,DATA,guard,ensure,stamp,locked
from . import minutes
from ..phase6h.trade_paths import archives
from ..phase6f.archives import contents,verify

PIN="c65574918e1151e960e362b1dc82dd2b54230760e652ece9fc22d7ca405d9ae7"


GRID="bb1933f409d736551687c241cae91875d294ba1c4bab070cef390f4c95e85264"


def calendar():
    from io import StringIO
    import csv
    guard()
    blob=locked(DATA/"decisions.csv",GRID,16000000)
    rows=list(csv.DictReader(StringIO(blob.decode())))
    ensure(len(rows)==69120 and len({int(x["ms"]) for x in rows})==len(rows),"duplicate or missing slot")
    return rows


def sources():
    guard()
    for pos,(d,z,p,h,k) in enumerate(archives()):
        ensure(d==DAYS[pos] and z.name==f"BTCUSDT-trades-{d}.zip","wrong archive")
        bars,pair=minutes.load(d)
        raw=locked(z,h,104857600) if h else contents(z,104857600)
        proof=locked(p,k,512) if k else contents(p,512)
        pins=(verify(raw,proof,z.name),stamp(proof),*pair)
        info=dict(utc=str(d),hashes=pins,bars=len(bars),usable=sum(x is not None for x in bars.values()))
        yield d,raw,proof,bars,info


def checked():
    from .base import encoded,strict_json
    index=strict_json(locked(DOC/"I1_inputs.json",PIN,16384))
    ensure(len(index)==len(DAYS),"incomplete sources")
    for (d,raw,proof,bars,info),entry in zip(sources(),index,strict=True):
        ensure(encoded(info)==encoded(entry),"different daily archive")
        yield d,raw,proof,bars,info


def price_days():
    from .base import strict_json
    index=strict_json(locked(DOC/"I1_inputs.json",PIN,16384))
    res={}
    for d,line in zip(DAYS,index,strict=True):
        bars,pair=minutes.load(d)
        ensure(line["utc"]==str(d) and tuple(line["hashes"][2:])==pair,"minute inputs changed")
        res[str(d)]=bars
    return res
