"""Independent offline comparison for two known gaps. No download or write.
Supply an explicit folder of the two UTC days of public futures archives and checksums.
The original live-count and endpoint IDs come from the 5D and 5E incident reports.
"""
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal as D
from hashlib import file_digest
import csv, io, json, sys, zipfile

DOC=Path(__file__).resolve().parents[1]/"docs/runbooks/phase6j_20261227"
CASES=[
 ("2026-12-23T23:00:00+08:00",8574732324,8574734470,28220,30367,"104.551","4874496.1758",6661),
 ("2026-12-25T06:52:00+08:00",8582914981,8582915068,4819,4907,"2.982","146477.0570",969)
]
def check(ok,what):
    if not ok:raise ValueError(what)

def rows(folder,day,kind,pins):
    stem=f"BTCUSDT-{kind}-{day}"
    path=folder/(stem+".zip")
    proof=folder/(stem+".zip.CHECKSUM")
    for p,h in zip((path,proof),pins[day][kind],strict=True):
        check(p.resolve()==p and p.is_file(),"missing or indirect archive")
        with p.open("rb") as f:check(file_digest(f,"sha256").hexdigest()==h,"source digest")
    check(proof.read_text().split()[0]==pins[day][kind][0],"published digest")
    with zipfile.ZipFile(path) as z:
        check(z.namelist()==[stem+".csv"],"member")
        with z.open(stem+".csv") as raw:
            reader=csv.reader(io.TextIOWrapper(raw,encoding="ascii",newline=""))
            head=next(reader)
            check(head[0]==("id" if kind=="trades" else "open_time"),"header")
            yield from reader

def run(folder):
    pins=json.loads((DOC/"J1_inputs.json").read_text())
    out=[]
    for bj,left,right,received,expected,vol,quote,delta in CASES:
        t=datetime.fromisoformat(bj)
        start=int(t.timestamp())*1000
        day=t.astimezone(timezone.utc).date().isoformat()
        k,=(x for x in rows(folder,day,'1m',pins) if int(x[0])==start)
        n=0
        totals=[D(0)]*4
        qty=money=active=D(0)
        times=[]
        ids=[]
        for r in rows(folder,day,'trades',pins):
            stamp=int(r[4])
            if start<=stamp<start+60000:
                ident=int(r[0])
                base=D(r[2])
                notional=D(r[1])*base
                check(r[5].lower() in ("true","false"),"maker")
                buy=r[5].lower()=="false"
                n+=1
                totals[0]+=base
                totals[1]+=notional
                if buy:
                    totals[2]+=base
                    totals[3]+=notional
                if left-1<=ident<=right+1:
                    ids.append(ident)
                    times.append(stamp)
                    if left<=ident<=right:
                        qty+=base
                        money+=notional
                        if buy:active+=base
        check(n==int(k[8])==expected and totals==[D(k[i]) for i in [5,7,9,10]],"minute totals")
        check(ids==list(range(left-1,right+2)) and n-received==right-left+1,"gap IDs")
        check(times[-1]-times[0]==delta and qty==D(vol) and money==D(quote),"gap values")
        out.append(dict(beijing=bj,utc_archive_day=day,reported_local_count=received,
                        archive_count=n,id_start=left,id_end=right,missing=n-received,
                        btc=str(qty),usdt=str(money),aggressive_buy_btc=str(active),
                        between_adjacent_anchors_ms=delta,archive_and_minute_totals_agree=True))
    return out

if __name__=="__main__":
    if len(sys.argv)!=2:raise SystemExit("Expected path to original 6J-1 days folder. No files will be downloaded.")
    print(json.dumps(run(Path(sys.argv[1]).resolve()),indent=2))
