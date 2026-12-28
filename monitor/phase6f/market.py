"""Normalize public UTC files. Never infer an on-time observation from a daily file."""
from collections import namedtuple
import csv
from datetime import date,datetime,timezone
from decimal import Decimal as D
from io import BytesIO,TextIOWrapper
import re
from zipfile import ZipFile

from ..minute_review import candle
from .archives import DAY, M, calendar, names, origin, inventory
from .base import ensure, locked, DOC

Bar = namedtuple("Bar","open close flow")
KL = ("open_time,open,high,low,close,volume,close_time,quote_volume,count,"
      "taker_buy_volume,taker_buy_quote_volume,ignore").split(",")
METRICS = ("create_time,symbol,sum_open_interest,sum_open_interest_value,"
           "count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,"
           "count_long_short_ratio,sum_taker_long_short_vol_ratio").split(",")


def minute(columns,k,midnight):
    ensure(k in ("spot","perp") and len(columns)==12,"kline columns")
    step = 1000 if k=="spot" else 1
    raw = columns[:]
    for i in (0,6,8):
        ensure(re.fullmatch("[0-9]{1,18}",raw[i]),"bad integer")
        raw[i] = int(raw[i])
    ensure(raw[0]%(M*step)==0 and raw[6]==raw[0]+M*step-1,"wrong resolution or minute")
    end = raw[0]//step+M
    ensure(midnight<end<=midnight+DAY,"wrong kline day")
    raw[0],raw[6] = end-M,end-1
    parsed = candle(raw,k,end)
    if not parsed["count"]:
        return end,None
    return end,Bar(D(parsed["open"]),D(parsed["close"]),D(parsed["net"]))


def interest(columns,midnight):
    ensure(len(columns)==len(METRICS) and columns[1]=="BTCUSDT", "OI symbol or columns")
    stamp = datetime.strptime(columns[0],"%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    t = int(stamp.timestamp())*1000
    ensure(midnight<=t<midnight+DAY and t%(5*M)==0 and
           stamp.strftime("%Y-%m-%d %H:%M:%S")==columns[0],"OI day or grid")
    value = columns[2]
    if not value:
        return t,None
    ensure(re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,18})?",value) and D(value)>0,"invalid OI")
    return t,D(value)


def parse(content,k,midnight):
    if k!="spot":
        ensure(next(content,None)==(KL if k=="perp" else METRICS),"archive header")
    seen = {}
    for columns in content:
        stamp,value = interest(columns,midnight) if k=="oi" else minute(columns,k,midnight)
        ensure(stamp not in seen,"duplicate timestamp")
        seen[stamp] = value
    return seen


def load(study):
    start,stop,_ = calendar(study)
    _,manifest = inventory(study,complete=True)
    index = DOC/("F3_"+study+".sha256")
    ensure(index.resolve()==index and index.is_file() and index.read_bytes()==manifest,
           "archive not sealed")
    lookup = {s.split("  ")[1].split("/")[-1]:s[:64] for s in manifest.decode().splitlines()}
    markets = {k:{} for k in ("perp","spot","oi")}
    for d,k,name in names(study):
        f = origin(study)/(k+"-"+name)
        body = locked(f,lookup[f.name],512*1024)
        with ZipFile(BytesIO(body)) as package:
            entry, = package.infolist()
            ensure(entry.filename==name[:-4]+".csv" and 0<entry.file_size<=1024*1024,"member")
            with package.open(entry) as raw:
                lines = csv.reader(TextIOWrapper(raw,encoding="ascii",newline=""),strict=True)
                day = parse(lines,k,(d-date(1970,1,1)).days*DAY)
        ensure(markets[k].keys().isdisjoint(day),"duplicate day")
        markets[k].update(day)
    coverage = {}
    for k,values in markets.items():
        grid = (range(start-DAY+M,stop+63*M,M) if k!="oi"
                else range(start-15*M,stop+M,5*M))
        coverage[k] = dict(expected=len(grid),absent=sum(t not in values for t in grid),
                           unavailable=sum(t in values and values[t] is None for t in grid))
    ensure(not coverage["perp"]["absent"] and not coverage["perp"]["unavailable"],
           "perpetual minute or warm-up gap, do not change event selection")
    return markets,coverage
