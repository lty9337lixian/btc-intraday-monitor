"""Closed BTC trial folders only. Verify every object on a separate local restore."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from monitor.offline_archive import files, manifest, restore, seal, require, VERSION

ROOT=Path(__file__).resolve().parents[3]
BEFORE=Path(__file__).resolve().parents[1]/"acceptance_20261215"/"growth.json"
GIB=1024**3


def capacity(raw):
    g=json.loads(raw)
    rates=g["rates"]
    require(set(rates)=={"trades","record","review","raw"} and
            all(g["asof"]>x["started"] and x["now"]>x["first"]>0 for x in rates.values()),
            "unusable growth sample")
    per_day={k:(x["now"]-x["first"])*86400000/(g["asof"]-x["started"]) for k,x in rates.items()}
    held=sum(x["now"] for x in rates.values())
    scenarios=[]
    for factor in (1,1.5,2):
        daily=sum(per_day.values())*factor
        planned=(held+120*daily)*1.25
        sizes=[size for size in (128,192,256) if size*GIB>=planned]
        raw_left=rates["raw"]["cap"]-rates["raw"]["now"]
        scenarios.append(dict(speed=factor,daily_gib=round(daily/GIB,4),
                              raw_remaining_days=round(max(0,raw_left)/per_day["raw"]/factor,2),
                              days_120_with_25pct_gib=round(planned/GIB,3),
                              min_usable_option_gib=min(sizes,default=None)))
    return dict(growth_sha256=sha256(raw).hexdigest(),asof=g["asof"],scenarios=scenarios)


def run():
    results=[]
    with TemporaryDirectory() as temp:
        lab=Path(temp).resolve()
        vault,out=lab/"vault",lab/"restored"
        vault.mkdir(mode=0o700)
        out.mkdir(mode=0o700)
        for name in ("field01","field02"):
            source=ROOT/"runtime/phase5b"/name
            originals=files(source)
            key=seal(source,vault)
            before={path.name:path.stat().st_ino for path in vault.iterdir()}
            require(key==seal(source,vault) and before=={path.name:path.stat().st_ino for path in vault.iterdir()},
                    "non-idempotent batch")
            copy=restore(vault,key,out)
            require(files(copy)==originals==files(source) and (copy/"VERIFIED.sha256").read_text()==key,
                    "restore proof changed")
            results.append(dict(capture=name,manifest=key,files=len(originals),
                                bytes=sum(v[0] for v in originals.values()),
                                idempotent=True,identical=True,stats=manifest(vault,key)["stats"]))
        for r in results:
            manifest(vault,r["manifest"])
    return dict(version=VERSION,scope="temporary_local_only",results=results,
                capacity=capacity(BEFORE.read_bytes()))


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
