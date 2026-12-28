"""Compare retained trade blocks to a *later* public minute-bar observation."""
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

M = 60000
MARKETS = ("spot", "perp")


def integrity(x, prev):
    if (any(type(x[k]) is not int or x[k]<0 for k in
            ("start","count","left","right","skipped","published"))
            or not x["left"]>0 or not x["start"]>0 or x["published"]<x["start"]+M-1000
            or not re.fullmatch("[0-9a-f]{64}",x["block_hash"])
            or x["count"]+x["skipped"]!=x["right"]-x["left"]-1):
        raise ValueError("anchor or ID accounting")
    a,b=x["first_id"],x["last_id"]
    if x["count"]:
        if not (type(a) is type(b) is int and x["left"]<a<=b<x["right"]
                and b-a+1>=x["count"] and (a==b)==(x["count"]==1)):
            raise ValueError("invalid minute interior")
    elif a is not None or b is not None:
        raise ValueError("empty minute has trade IDs")
    if prev and (x["left"]!=(prev["last_id"] or prev["left"])
                 or prev["right"]!=(a or x["right"])):
        raise ValueError("adjacent anchors disagree")


def compare(directory, ledgers, start, stop):
    if start >= stop or start % M or stop % M:
        raise ValueError("bad range")
    files = {}
    def load(p):
        buf = p.read_bytes()
        files[p.name] = sha256(buf).hexdigest()
        return buf
    ticks = {}
    for path in ledgers:
        for line in load(path).splitlines():
            x = json.loads(line)
            k = x["market"], x["start"]
            if k in ticks or k[0] not in MARKETS or k[1] % M:
                raise ValueError("duplicate or invalid minute")
            ticks[k] = x
    answer = {}
    mismatches = []
    for market in MARKETS:
        bars = {}
        for p in sorted(directory.glob(f"minute_{market}_*.json")):
            for b in json.loads(load(p)):
                if (b[0] in bars or len(b) != 11 or b[0] % M or b[6] != b[0]+M-1
                        or type(b[8]) is not int or b[8] < 0):
                    raise ValueError("invalid bar")
                bars[b[0]] = b
        stats = Counter()
        prev=None
        for t in range(start, stop, M):
            x = ticks[market, t]
            b = bars[t]
            integrity(x,prev)
            prev=x
            wrong = [k for k, i in [("qty",5),("quote",7),("buy_qty",9),("buy",10)]
                     if Decimal(x[k]) != Decimal(b[i])]
            if x["count"] != b[8]:
                wrong.append("count")
            if x["count"] and list(map(Decimal,x["ohlc"])) != list(map(Decimal,b[1:5])):
                wrong.append("ohlc")
            if not x["count"]:
                wrong.append("no_trades_to_verify")
            stats.update(minutes=1, stored=x["count"], exchange=b[8],
                         short=max(b[8]-x["count"],0), extra=max(x["count"]-b[8],0),
                         exact=int(not wrong), exact_with_id_gaps=int(not wrong and x["skipped"]>0))
            if wrong:
                mismatches.append(dict(market=market,start=t,fields=wrong,
                                       stored=x["count"],official=b[8],skipped=x["skipped"]))
        stats["unique_id_gaps_between_anchors"]=prev["right"]-ticks[market,start]["left"]-1-stats["stored"]
        answer[market]=stats
    return dict(start=start, stop=stop, markets=answer, discrepancies=mismatches, inputs=files)


if __name__ == "__main__":
    d=Path(sys.argv[1])
    print(json.dumps(compare(d, [d/name for name in sys.argv[4:]], *map(int,sys.argv[2:4])), indent=2))
