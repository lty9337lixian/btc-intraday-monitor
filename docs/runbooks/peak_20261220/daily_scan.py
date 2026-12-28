"""Recompute USD-M public trade totals without any collector access."""
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from monitor.offline_archive import require
from monitor.backfill import day_lines,day_start,filename

BASE=Path(__file__).resolve().parents[3]
DAYS=BASE/"runtime/labs_20261220/days"
PINS={
    "14": "38bf2d3b0fb504abb8a48d12cd4737189c5ebbb492693c9c28b49a8bef3d7c09",
    "15": "10ab6cf5fb9c1e3b4f0bc32272115ffa4a4efa1cd5fa91f0f1792af9cd665642",
    "16": "38bc00ffa3beed31055050d1d49770986ddb42cc2835ae77eef2a701b6cb2f21",
    "17": "5de662c838bf77b9f9d63f8f83a2f3055ae81ee92748b23c09b8d37714cdd578",
    "18": "c35629321a204248a38ccdd69a63b3fa92bcb44e7ec5ca0b6ee949af7f5c645f"
}


def scan(day,rows):
    # Exact base-10 price times size, independent of the archived quote column.
    start=day_start(day)
    minute=start
    gaps=[]
    first=prev=0
    chunks=[]
    count=0
    cost=active=volume=taker=Decimal(0)
    for ident,stamp,fields in rows:
        if not minute<=stamp<minute+60000:
            require(count and minute+60000<=stamp<minute+120000,"empty or backwards minute")
            chunks.append([minute,first,prev,count,str(cost),str(active),str(volume),str(taker),
                           str(op),str(high),str(low),str(last)])
            minute+=60000
            count=0
            cost=active=volume=taker=Decimal(0)
        if prev and ident!=prev+1:
            require(ident>prev+1,"duplicate")
            gaps.append([prev+1,ident-1,prior_stamp,stamp])
        prev=ident
        prior_stamp=stamp
        p=Decimal(fields[1].decode("ascii"))
        q=Decimal(fields[2].decode("ascii"))
        if not (p.is_finite() and q.is_finite() and 0<p<10**8 and 0<q<10**7 and
                p.as_tuple().exponent>=-6 and q.as_tuple().exponent>=-8):
            raise ValueError("unsupported decimal precision")
        amount=p*q
        if not count:
            first=ident
            op=high=low=p
        elif p>high:
            high=p
        elif p<low:
            low=p
        last=p
        count+=1
        cost+=amount
        volume+=q
        if fields[5].lower()==b"false":
            active+=amount
            taker+=q
    require(count and len(chunks)==1439 and minute==start+1439*60000,"incomplete day")
    chunks.append([minute,first,prev,count,str(cost),str(active),str(volume),str(taker),
                   str(op),str(high),str(low),str(last)])
    return dict(utc=day.isoformat(),rows=chunks,gaps=gaps)


def day_summary(number):
    d=date(2026,12,number)
    path=DAYS/(filename(d)+".zip")
    require(path.is_file() and not path.is_symlink(),"daily data missing")
    pin=PINS[str(number)]
    result=scan(d,day_lines(path,"perp",d,pin))
    return dict(result,sha256=pin,bytes=path.stat().st_size)


if __name__=="__main__":
    from decimal import localcontext
    with localcontext() as context:
        context.prec=50
        for number in sorted(map(int,PINS)):
            print(json.dumps(day_summary(number),separators=(",",":")),flush=True)
