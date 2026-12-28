"""Local per-segment replay of retained bytes. Never promotes a session to gap-free."""
from .cold import Store, fresh, private
from .wire import *
from ..depth_trial import decode_segment, validate_increment, check_touch
from ..depth import Book, level
import zlib


def checkpoint(row):
    ensure(type(row) is dict and type(row["synced"]) is bool and
           type(row["lastUpdateId"]) is int and row["lastUpdateId"]>0 and
           all(type(row[k]) is int for k in ("exchange","received")),"checkpoint types")
    if row["synced"]:
        ensure(row["received"]>0 and row["exchange"]>0 and
               -1000<=row["received"]-row["exchange"]<=2000 and
               HEX.fullmatch(row["last_digest"]),"synced checkpoint")
    else:
        ensure(row["received"]==row["exchange"]==0 and row.get("last_digest") is None,
               "unsynced checkpoint")
    for side in ("bids","asks"):
        prices=set()
        ensure(type(row[side]) is list,"checkpoint side")
        for pair in row[side]:
            ensure(type(pair) is list and len(pair)==2 and all(type(x) is str for x in pair),
                   "checkpoint level")
            p,q=map(level,pair)
            ensure(p>0 and q>0 and p not in prices,"duplicate or empty price")
            prices.add(p)
    return Book.restore(row)


def replay(item,data):
    """Decode gzip through EOF and replay every registered update, including its bridge."""
    try:
        stream=decode_segment(checked(item),data)
        b=checkpoint(next(stream))
        total=0
        for stamp,event in stream:
            validate_increment(event,b.generation,stamp)
            ensure(event["pu"]<event["U"]<=event["u"] and
                   event.get("ps","BTCUSDT")=="BTCUSDT" and
                   ("st" not in event or (type(event["st"]) is int and event["st"]==1)),
                   "wrong sequence or contract")
            if not b.synced and event["u"]==b.last:
                check_touch(b.snapshot(),[(stamp,event)],b.generation)
            ensure(type(event) is dict and b.apply(event,stamp),"invalid update")
            total+=1
        ensure(total>0,"empty stream")
        return total
    except (ValueError,TypeError,IndexError,AttributeError,KeyError,ArithmeticError,
            StopIteration,EOFError,OSError,zlib.error,RecursionError):
        return None


def check_raw(store):
    with store.lock("raw"):
        key,doc=store.history("raw")
        ensure(doc and doc["proof"]=="sealed_bytes_only","no sealed byte receipt")
        verdict=[]
        for item in catalogue(doc["rows"]):
            k,n,h=item
            verdict.append([k,h,replay(item,store.get(h,n))])
        result=dict(raw=key,segments=len(verdict),updates=sum(x[-1] or 0 for x in verdict),
                    failed=[x[0] for x in verdict if x[-1] is None],
                    unregistered=doc["unregistered"],scope="within_segments_only")
        folder=private(store.root/"replays")
        record=encode(dict(result,rows=verdict))
        fresh(folder/(digest(record)+".json"),record)
        return result


if __name__=="__main__":
    print(json.dumps(check_raw(Store())))
