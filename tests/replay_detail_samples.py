"""Optional, offline 5B checks using the locally retained public samples. No live DB."""
from contextlib import closing
from datetime import date
from decimal import Decimal as D
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from monitor.market import MINUTE as M
from monitor.minute_review import facts
from monitor.peak_check import sample
from monitor.quality import verify_minute
from monitor.review_detail import market_detail, read_detail, Budget, strongest
from monitor.review_store import ReviewStore
from monitor.storage import DB, encode
from monitor.tape import FIELDS, Tape, replay_block
from tests.test_review_detail import bar

OLD = Path("runtime/phase45").resolve()
NEW = Path("runtime/phase5a/field03").resolve()


def bar_from_fills(rows):
    # Synthetic reference from real trades only for pre-5A samples. The old 4.5
    # independent official comparison was retained separately, without raw OHLC.
    raw = bar(rows[1:-1])
    end = rows[-1]["time"]//M*M
    raw[0],raw[6] = end-M,end-1
    return raw


def isolated(m, rows, raw):
    end = raw[6]+1
    with TemporaryDirectory() as tmp:
        with closing(Tape(Path(tmp),clock=lambda:end+4000)) as tape:
            for i in range(0,len(rows),1000):
                tape.append(m,rows[i:i+1000],end+3000,"ws")
            check = verify_minute(tape,m,end,end+5000,raw,evidence=True)
        item=facts(m,end,dict(seq=1,received=end+5000,ready=end+6000,raw=raw),
                   dict(parent=1,ready=end+7000,result=check))
        started=time.monotonic()
        view=market_detail(Path(tmp),m,end,item,raw,Budget())
        elapsed=round((time.monotonic()-started)*1000,2)
        assert (check["state"]=="matched") == bool(view["bins"])
        return dict(count=check["count"],skips=check["skipped"],grade=check["state"],
                    elapsed_ms=elapsed,peak=strongest(view["bins"])),view["bins"]


def historical():
    root = OLD/"trial02"
    result=[]
    with closing(Tape(root,True)) as tape, closing(DB(root,True)) as db:
        for end in range(1797218580000,1797218700001,M):
            for m in ("spot","perp"):
                status=db.status()["verified_"+m]["minutes"]
                saved=next(r for r in status if r["end"]==end)
                assert saved["state"]=="matched" and all(D(x)==0 for x in saved["differences"])
                blocks=tape.conn.execute(f"SELECT {FIELDS} FROM blocks WHERE market=? "
                    "AND last_ms>=? AND first_ms<? ORDER BY id",(m,end-M-3000,end+3000))
                all_rows=[dict(id=i,time=t,price=p,qty=q,isBuyerMaker=b)
                          for block in blocks for i,t,p,q,_,b,_ in replay_block(block)]
                mid=[x for x in all_rows if end-M<=x["time"]<end]
                assert len(mid)==saved["count"]==saved["expected"]
                left=next(x for x in reversed(all_rows) if x["time"]<end-M)
                right=next(x for x in all_rows if x["time"]>=end)
                rows=[left,*mid,right]
                raw=bar_from_fills(rows)
                rec,bins=isolated(m,rows,raw)
                assert rec["grade"]=="matched" and len(bins)==12
                rec.update(market=m,end=end)
                if m=="perp" and end==1797218700000:
                    assert rec["peak"]==3 and D(bins[3]["net"])==D("4505743.3743")
                    assert D(bins[3]["largest"]["value"])==D("3277473")
                    assert D(bins[5]["net"])==D("-3279355.0669")
                    rec.update(peak_net=bins[3]["net"],max_fill=bins[3]["largest"]["value"],
                               later_net=bins[5]["net"],later_max=bins[5]["largest"]["value"])
                    cut=[x for x in rows if not 8515234006<=x["id"]<=8515234195]
                    rec["lost_190"],empty=isolated(m,cut,raw)
                    assert not empty and rec["lost_190"]["count"]==4438
                result.append(rec)
    return result


def field():
    result=[]
    with closing(ReviewStore(NEW,readonly=True)) as store:
        for end,shown in store.c.execute("select end,visible from cards order by end"):
            data=read_detail(NEW,end,shown)
            assert data==read_detail(NEW,end,shown+86400000)
            archive=read_detail(NEW,end,shown,archive=True)
            assert archive==read_detail(NEW,end,shown,archive=True)
            check=dict(end=end,peak=data["peak"],book_seconds=data["book"]["n"],
                       sealed_images=sum(f is not None for f in archive["frames"]),
                       sha256=hashlib.sha256(encode(data).encode()).hexdigest())
            for m,market in data["markets"].items():
                if market["bins"] is not None:
                    check[m]=sum(b["count"] for b in market["bins"])
            result.append(check)
    assert sum(r.get(m,0) for r in result for m in ("spot","perp"))==9932
    return result


def peaks():
    result=[]
    for m,d,t,n in [("spot","2026-12-13",1797202980000,17339),
                    ("perp","2026-12-11",1797004440000,50450)]:
        p=OLD/(m+"-BTCUSDT-trades-"+d+".zip")
        frames=sample(p,m,date.fromisoformat(d),Path(str(p)+".CHECKSUM").read_text().split()[0],t-M)
        rows=[dict(id=x["t"],time=x["T"],price=x["p"],qty=x["q"],isBuyerMaker=x["m"])
              for x in map(json.loads,frames)]
        rec,bins=isolated(m,rows,bar_from_fills(rows))
        assert rec["count"]==n and (bins is not None)==(m=="spot")
        result.append(dict(rec,market=m,end=t))
    return result


if __name__=="__main__":
    print(encode(dict(trial=historical(),field=field(),peaks=peaks())))
