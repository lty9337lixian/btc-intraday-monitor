"""Separate receipt chain for signed-off segments of the optional depth recorder."""
from collections import defaultdict
from tempfile import TemporaryDirectory
from .wire import *
from .cold import Store,channel,PIN,timestamp,room
from ..phase5g.ledger import RECEIPT,DATA,decode_seal
from ..phase5g.replay import verify_session


def take(stream,store,skip,prior):
    info=fetch(stream)
    if info=={"absent":True}:
        ensure(prior is None,"continuation folder gone")
        return None
    ensure(info["kind"]=="continuation" and info["release"]==PIN and
           type(info["at"]) is int and abs(timestamp()-info["at"])<300000,"reader identity")
    names=info.pop("names")
    ensure(type(names) is list and names==sorted(set(names)) and len(names)<=25000 and
           all(RECEIPT.fullmatch(k) for k in names),"bad index")
    rows=[]
    for name in names:
        row=fetch(stream)["row"]
        ensure(len(row)==6 and row[0]==name and HEX.fullmatch(row[1]) and type(row[2]) is int
               and 0<row[2]<=4096,"bad transfer")
        receipt=stream.read(row[2])
        parsed=decode_seal(name,receipt)
        ensure(len(receipt)==row[2] and row[3:]==[parsed["name"],parsed["sha256"],parsed["length"]],
               "file substitution")
        store.save(row[1],receipt)
        if row[4] not in skip:
            data=stream.read(row[5])
            ensure(len(data)==row[5],"truncated")
            store.save(row[4],data)
        else:
            store.get(row[4],row[5])
        rows.append(row)
    done=fetch(stream)
    unregistered=done["unregistered"]
    ensure(done["done"]==digest(encode(rows)) and type(unregistered) is list and
           all(DATA.fullmatch(k) for k in unregistered),"wrong footer")
    now={r[0]:r for r in rows}
    ensure(not set(r[3] for r in rows).intersection(unregistered),"ambiguous segments")
    if prior:ensure(all(now.get(r[0])==r for r in prior["rows"]),"changed older segment")
    return dict(info,rows=rows,unregistered=unregistered,proof="sealed_bytes_only")


def pull(store):
    with store.lock("transfer"),store.lock("continuation"):
        key,prior=store.history("continuation")
        skip=store.available("continuation")
        with channel("continuation",skip) as stream:
            doc=take(stream,store,skip,prior)
        if doc is None:return {"state":"not_installed"}
        h=store.commit(dict(doc,prior=key))
        return dict(anchor=h,segments=len(doc["rows"]),unregistered=len(doc["unregistered"]))


def replay(store):
    with store.lock("continuation"):
        key,doc=store.history("continuation")
        ensure(doc and doc["proof"]=="sealed_bytes_only","no continuation receipt")
        groups=defaultdict(list)
        for row in doc["rows"]:
            record=decode_seal(row[0],store.get(row[1],row[2]))
            groups[record["session"]].append((record["part"],row))
        summaries=[]
        for group in groups.values():
            with TemporaryDirectory() as d:
                root=Path(d).resolve()
                room(root,sum(x[1][5] for x in group))
                receipts=[]
                for part,r in sorted(group):
                    for k in (0,3):
                        ensure((RECEIPT if not k else DATA).fullmatch(r[k]),"unexpected name")
                        with (root/r[k]).open("xb") as out:
                            out.write(store.get(r[k+1],r[k+2]))
                    receipts.append(root/r[0])
                summaries.append(verify_session(receipts))
        return {"anchor":key,"sessions":summaries,"handoff_verified":False}
