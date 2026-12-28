"""5C2 descriptive BTCUSDT perpetual price paths. No callbacks into the recorder."""
from collections import Counter
from datetime import datetime, timezone
from decimal import Context, Decimal, localcontext
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path

from .minute_review import GRACE, groups
from .supply import HORIZONS, coverage, inventory, later_minute, load
from .supply_source import M
from .supply_validation import original_price

VERSION="btc-after-minute-v1"
LIMIT=64*1024**2


def text_number(x):
    return format(x,"f") if x else "0"


def outcome(cards,t,h,at):
    label=later_minute(cards,t,h,at)
    if label["state"].startswith("missing_"):
        label["missing"]={}
        for key,when in (("entry",t+2*M),("exit",t+(h+2)*M)):
            if key not in label["state"]:
                continue
            label["missing"][key]="price_unavailable" if when in cards else "card_unavailable"
    if label["state"]!="scorable":
        return label
    a=t+2*M
    z=a+h*M
    p,q=(original_price(cards[j]["markets"]["perp"],j) for j in (a,z))
    if p is None or q is None or label["published"]>at:
        raise ValueError("missing or future endpoint")
    with localcontext() as ctx:
        ctx.prec=90
        delta=(q-p)*10000/p
        signed=delta if cards[t]["result"]=="buy" else -delta
        relation="flat" if q==p else "same" if signed>0 else "opposite"
        return dict(label,start_open_at=a-M,end_open_at=z-M,
                    base=text_number(p),last=text_number(q),
                    price_bp=text_number(delta),directional_bp=text_number(signed),
                    relation=relation,endpoint_grades=[cards[j]["markets"]["perp"]["grade"] for j in (a,z)],
                    endpoint_counts=[cards[j]["markets"]["perp"]["count"] for j in (a,z)])


def stats(values,h):
    cases=[r["outcomes"][str(h)] for r in values]
    states=Counter(x["state"] for x in cases)
    good=[x for x in cases if x["state"]=="scorable"]
    overlap=sum(b["start_open_at"]<a["end_open_at"] for a,b in zip(good,good[1:]))
    relation=Counter(x["relation"] for x in good)
    with localcontext() as ctx:
        ctx.prec=90
        def mean(field):
            if not good:
                return None
            return text_number(sum(Decimal(x[field]) for x in good)/len(good))
        mature=len(cases)-states["pending"]
        return dict(total=len(cases),mature=mature,scorable=len(good),unscored=mature-len(good),
                    with_empty_endpoint=sum(0 in x["endpoint_counts"] for x in good),
                    overlapping_previous=overlap,
                    states=dict(sorted(states.items())),
                    same=relation["same"],opposite=relation["opposite"],flat=relation["flat"],
                    mean_price_bp=mean("price_bp"),mean_directional_bp=mean("directional_bp"))


def summary(values):
    return {side:{str(h):stats([x for x in values if side=="all" or x["result"]==side],h)
                  for h in HORIZONS} for side in ("all","buy","sell")}


def daily(start,last,events,chosen):
    def day(t):
        return datetime.fromtimestamp(t//1000,timezone.utc).date().isoformat()
    slots=Counter(day(t) for t in range(start+M,last+1,M))
    table={}
    for d,n in slots.items():
        raw=[x for x in events if day(x["end"])==d]
        folded=[x for x in raw if x["end"] in chosen]
        table[d]=dict(minutes=n,raw={str(h):stats(raw,h) for h in HORIZONS},
                      folded_latest={str(h):stats(folded,h) for h in HORIZONS})
    return table


def report(reader,at=None):
    """Internal projection for an already authenticated reader. File callers must use read()."""
    with localcontext(Context(prec=90)):
        return _project(reader,at)


def _project(reader,at):
    records=list(reader)
    source=inventory(records)
    coverage(source)  # includes the 5C1 consistency checks for the physical second counts
    start,stop,observed=(source[k] for k in ("start","stop","asof"))
    at=observed if at is None else at
    if type(at) is not int or not start<=at<=observed:
        raise ValueError("cutoff outside captured evidence")
    visible={r["end"]:r["card"] for r in records if r["kind"] in ("minute","endpoint")
             and r["card"] and r["card"]["visible"]<=at}
    last=max(start,min(stop,(at-GRACE)//M*M))
    statuses=Counter()
    events=[]
    for t in range(start+M,last+1,M):
        c=visible.get(t)
        tag=c["result"] if c else "unavailable"
        statuses[tag]+=1
        if tag not in ("buy","sell"):
            continue
        f=c["markets"]["perp"]
        if type(f["side"]) is not int or f["side"]!=(1 if tag=="buy" else -1):
            raise ValueError("event sign")
        events.append(dict(end=t,result=tag,visible=c["visible"],event_sha256=c["sha256"],
                           grade=f["grade"],reason=f["reason"],net=f["net"],count=f["count"],
                           outcomes={str(h):outcome(visible,t,h,at) for h in HORIZONS}))
    # Groups are solely a display and sensitivity check, recomputed at each reporting cutoff.
    folds=groups([dict(end=r["end"],result=r["result"]) for r in reversed(events)])
    chosen={r["end"] for r in folds}
    return dict(version=VERSION,symbol="BTCUSDT",market="perp",start=start,stop=last,asof=at,
                minutes=sum(statuses.values()),eligible=statuses["normal"]+len(events),
                statuses=dict(sorted(statuses.items())),
                utc_days=daily(start,last,events,chosen),
                events=events,groups=folds,raw=summary(events),
                folded_latest=summary([r for r in events if r["end"] in chosen]))


def read(source,at=None,*,expected_sha256):
    path=Path(source)
    if not path.is_file() or path.is_symlink():
        raise ValueError("regular capture required")
    with path.open("rb") as fp:
        data=fp.read(LIMIT+1)
    if len(data)>LIMIT:
        raise ValueError("capture too large")
    if not isinstance(expected_sha256,str) or sha256(data).hexdigest()!=expected_sha256:
        raise ValueError("capture does not match the independently recorded digest")
    return report(load(BytesIO(data)),at)


def export(source,folder,at=None,*,expected_sha256):
    from .followup_page import page
    result=read(source,at,expected_sha256=expected_sha256)
    data=json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+"\n"
    html=page(result)
    dest=Path(folder)
    dest.mkdir(mode=0o700,exist_ok=False)
    files={}
    for name,body in (("observations.json",data),("review.html",html)):
        payload=body.encode("utf-8")
        with (dest/name).open("xb") as fp:
            fp.write(payload)
        files[name]=sha256(payload).hexdigest()
    # This receipt only covers the projection. A historical view never exposes a future input digest.
    with (dest/"manifest.json").open("x",encoding="utf-8") as fp:
        json.dump(dict(version=VERSION,asof=result["asof"],files=files),fp,indent=2)
        fp.write("\n")
    return result


if __name__=="__main__":
    import argparse
    parser=argparse.ArgumentParser(description="从已封存的 5C1 压缩样本生成离线复盘")
    parser.add_argument("source",type=Path)
    parser.add_argument("destination",type=Path)
    parser.add_argument("--sha256",required=True,help="采样时另外保存的压缩文件 SHA-256")
    parser.add_argument("--asof",type=int,help="按毫秒时间戳重放当时已经可见的结果")
    args=parser.parse_args()
    export(args.source,args.destination,args.asof,expected_sha256=args.sha256)
