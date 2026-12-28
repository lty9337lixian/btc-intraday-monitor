"""A second count based on bounding trade IDs and the daily quote field."""
from decimal import Decimal as D
from zipfile import ZipFile
from bisect import bisect_left
from .base import ensure
from . import collect as c
from ..raw_trades import raw_fill


def stamp(row,left,right,count,buy,sell):
    t = row["ms"]
    if left is not None:
        ensure(left[0]<t,"bad left edge")
    if right is not None:
        ensure(right[0]>=t+2000,"bad right edge")
    lost = None if left is None or right is None else right[1]-left[1]-1-count
    ensure(lost is None or lost>=0,"wrong ID range")
    ensure((row["status"]=="trade_gap")== (lost!=0),"boundary disagrees")
    if lost==0:
        ensure((row["trades"],D(row["buy"]),D(row["sell"]))==(count,buy,sell),
               "independent quantity mismatch")
    return dict(left_ms=left[0] if left else None,left_id=left[1] if left else None,
                right_ms=right[0] if right else None,right_id=right[1] if right else None,
                missing_ids=lost,receipt_lag_ms=None)


def daily(rows):
    # Original aggregation is by 10-second bins. This pass advances a single cursor.
    ordered = iter(sorted(rows,key=lambda row:row["ms"]))
    row = next(ordered,None)
    last = left = None
    count = buy = sell = 0
    with ZipFile(c.ZIP) as z, z.open(c.NAME[:-4]+".csv") as f:
        ensure(f.readline().strip()==b"id,price,qty,quote_qty,time,is_buyer_maker","columns")
        for line in f:
            if row is None:
                break
            key,_,_,amount,time,flag = line.split(b",")
            event = int(time),int(key)
            while row is not None and event[0]>=row["ms"]+2000:
                row.update(stamp(row,left,event,count,buy,sell))
                row = next(ordered,None)
                count = buy = sell = 0
                left = last
            if row is not None:
                if event[0]<row["ms"]:
                    left = event
                else:
                    count += 1
                    size = D(amount.decode("ascii"))
                    ensure(size.is_finite() and size>0,"quote amount")
                    if flag.strip()==b"true":
                        sell += size
                    else:
                        buy += size
            last = event
    ensure(row is None,"missing trailing trade")


def received(rows,frames):
    if not rows:
        return
    arrivals = []
    depth = []
    for at,k,e in frames:
        if k=="trades" and raw_fill("perp",e,at) is not None:
            arrivals.append((e["T"],e["t"],at,D(e["p"])*D(e["q"]),e["m"]))
        if k=="depth":
            depth.append((e["T"],at))
    snapshot, = [at for at,k,_ in frames if k=="snapshot"]
    for row in rows:
        t = row["ms"]
        i,j = bisect_left(arrivals,(t,)),bisect_left(arrivals,(t+2000,))
        left = arrivals[i-1] if i else None
        right = arrivals[j] if j<len(arrivals) else None
        values = arrivals[i:j]
        row.update(stamp(row,left,right,j-i,sum(z[3] for z in values if not z[4]),
                         sum(z[3] for z in values if z[4])))
        if row["status"]=="ok":
            synced = next(at for tick,at in depth if tick>=t+2000)
            row["receipt_lag_ms"] = max(snapshot,synced,right[2])-t-2000
