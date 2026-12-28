"""Independent comparison of two pinned high-activity minutes, including both anchors."""
from datetime import date
from decimal import Decimal as D
from hashlib import sha256
import json
from monitor.backfill import day_lines,filename
from monitor.offline_archive import require
from monitor.tape import replay_block
from tests.replay_foundation_samples import load,SHA
from .daily_scan import DAYS,PINS


def read_saved(sample):
    end=sample["card"][1]
    check=json.loads(sample["card"][-2])["markets"]["perp"]["check"]
    require(end==check["end"] and check["count"]>=10000,"unmatched original card")
    rows=[]
    blocks=sha256()
    for b in sample["blocks"]:
        if b[1]!="perp":
            continue
        require(b[-3]=="ws" and b[7]<=b[8]<=check["received_by"],"unexpected source or future record")
        blocks.update(b[-2].encode("ascii"))
        for ident,t,p,q,_,maker,_ in replay_block([*b[2:7],b[-1],b[-2]]):
            if check["left"]<=ident<=check["right"]:
                require(type(maker) is bool,"unknown side")
                rows.append((ident,t,D(p),D(q),maker))
    require(blocks.hexdigest()==check["digest"] and check["sources"]==["ws"],"changed source blocks")
    require(len(rows)==check["count"]+2 and rows[0][0]==check["left"] and rows[-1][0]==check["right"]
            and rows[0][1]<end-60000<=rows[1][1]<=rows[-2][1]<end<=rows[-1][1]
            and all(a[0]<b[0] and a[1]<=b[1] for a,b in zip(rows,rows[1:])),
            "invalid anchor or count")
    return end,check,rows


def paired(end,check,old,actual):
    require(len(old)==len(actual) and all(a==b for a,b in zip(old,actual,strict=True)),
            "daily identity mismatch")
    gaps=[[a[0]+1,b[0]-1] for a,b in zip(old,old[1:]) if b[0]!=a[0]+1]
    require(sum(b-a+1 for a,b in gaps)==check["skipped"],"wrong skipped ledger")
    witness=sha256()
    for key,ms,p,q,maker in old:
        witness.update(f"{key}|{ms}|{p.normalize()}|{q.normalize()}|{int(maker)}\n".encode("ascii"))
    return dict(start=end-60000,trades=len(actual)-2,anchors=[old[0][0],old[-1][0]],
                skipped=check["skipped"],shared_absent_ranges=gaps,fields_match=True,
                identity_sha256=witness.hexdigest(),original_state=check["state"])


def run():
    samples=[read_saved(sample) for sample in load()]
    require([s[0] for s in samples]==[1797261480000,1797287640000],"unexpected selection")
    daily=[[] for _ in samples]
    day=date(2026,12,14)
    pin=PINS["14"]
    i=0
    for ident,ms,f in day_lines(DAYS/(filename(day)+".zip"),"perp",day,pin):
        if i==len(samples):
            continue  # consume entire member through the CRC
        end,c,old=samples[i]
        if ident<c["left"]:
            require(ms<end-60000,"additional trade before anchor")
            continue
        require(ident<=c["right"],"missing anchor")
        daily[i].append((ident,ms,D(f[1].decode()),D(f[2].decode()),f[5].lower()==b"true"))
        if ident==c["right"]:
            i+=1
    require(i==len(samples),"incomplete day")
    return dict(day=pin,source=SHA,minutes=[paired(*s,d) for s,d in zip(samples,daily,strict=True)])


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
