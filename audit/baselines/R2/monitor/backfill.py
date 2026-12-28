"""Offline BTCUSDT recovery. Never imports a live writer or opens a production DB."""
import argparse
import asyncio
import gzip
import hashlib
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
import re
import tempfile
import zipfile

from .feed import Public, now_ms
from .raw_trades import HISTORY_LIMIT, NETWORK_ERRORS, BAD_DATA, history_pages
from .storage import DATA
from .reliability import daily_quote
from .tape import integer, normalize, same_trade

DAY = 86400000
MAX_ZIP = 512*1024**2
MAX_CSV = 4*1024**3
FOLDER = DATA.parent/"backfill"


def select(plan, market):
    if (plan["version"] != 1 or plan["symbol"] != "BTCUSDT" or
            market not in ("spot", "perp") or integer(plan["asof"]) > now_ms()):
        raise ValueError("invalid snapshot")
    result = []
    for gap in plan["gaps"]:
        if gap["market"] != market:
            continue
        a,b = gap["left"], gap["right"]
        if (len(a) != 7 or len(b) != 7 or integer(b[0]) <= integer(a[0])+1
                or integer(b[1]) < integer(a[1]) or b[1] > gap["noticed"]+1000
                or not 0 < gap["noticed"] <= gap["ready"] <= plan["asof"]
                or (result and a[0] < result[-1]["right"][0])):
            raise ValueError("overlapping or invalid anchors")
        result.append(gap)
    return result


def recovery(gap, rows, obtained, source):
    a,b = gap["left"],gap["right"]
    if not rows or obtained < gap["ready"]:
        raise ValueError("unavailable evidence")
    left,right = list(a),list(b)
    if source == "daily" and gap["market"] == "perp":
        # Perpetual daily quote_qty has more precision than REST quoteQty.
        # Compare ID, time, exact price and size, and maker side at both ends.
        left[4] = right[4] = None
    if (not same_trade(rows[0],left) or not same_trade(rows[-1],right) or
            any(r[0]>=s[0] or r[1]>s[1] for r,s in zip(rows,rows[1:]))):
        raise ValueError("inconsistent recovery")
    unresolved = b[0]-a[0]+1-len(rows)
    if source == "spot_history" and unresolved:
        raise ValueError("incomplete spot history")
    return dict(**gap, source=source, obtained=obtained, rows=rows[1:-1],
                unresolved_ids=unresolved, state="sparse" if unresolved else "contiguous")


async def get_spot(api, gaps):
    for gap in gaps:
        left,right = gap["left"][0],gap["right"][0]
        if right-left+1 > HISTORY_LIMIT:
            yield dict(**gap,state="unresolved",reason="over_budget",rows=[],unresolved_ids=right-left-1)
            continue
        try:
            async with asyncio.timeout(25):
                rows = await history_pages(api,left,right)
            obtained = now_ms()
            record = recovery(gap,[normalize(r,obtained) for r in rows],obtained,"spot_history")
        except (*NETWORK_ERRORS, *BAD_DATA) as exc:
            record = dict(**gap,state="unresolved",reason=type(exc).__name__,
                          rows=[],unresolved_ids=right-left-1)
        yield record
        await asyncio.sleep(.30)


def day_start(day):
    return int(datetime.fromisoformat(day.isoformat()).replace(tzinfo=timezone.utc).timestamp())*1000


def filename(day):
    return "BTCUSDT-trades-"+day.isoformat()


async def download(api, market, day, target):
    if market not in ("spot","perp") or day_start(day)+DAY > now_ms():
        raise ValueError("only sealed UTC trading days")
    name = filename(day)+".zip"
    prefix = "spot" if market == "spot" else "futures/um"
    url = f"https://data.binance.vision/data/{prefix}/daily/trades/BTCUSDT/{name}"
    async with api.session.get(url+".CHECKSUM",proxy=api.proxy,allow_redirects=False) as r:
        if r.status == 404:
            raise FileNotFoundError("public daily file not yet available")
        if r.status != 200:
            raise RuntimeError("checksum HTTP "+str(r.status))
        data = bytearray()
        async for chunk in r.content.iter_chunked(256):
            data.extend(chunk)
            if len(data) > 300:
                raise ValueError("oversized checksum")
        parts = data.decode("ascii").split()
        if len(parts)!=2 or not re.fullmatch("[0-9a-f]{64}",parts[0]) or parts[1]!=name:
            raise ValueError("invalid official checksum")
    async with api.session.get(url,proxy=api.proxy,allow_redirects=False,timeout=180) as r:
        if r.status!=200:
            raise RuntimeError("archive HTTP "+str(r.status))
        size = 0
        with target.open("xb") as fp:
            async for chunk in r.content.iter_chunked(256*1024):
                size += len(chunk)
                if size>MAX_ZIP:
                    raise ValueError("archive too large")
                fp.write(chunk)
    return parts[0], now_ms()


def day_lines(path, market, day, digest):
    """Stream a pinned, single-member ZIP without extracting paths or retaining a full day."""
    if market not in ("spot", "perp") or path.stat().st_size>MAX_ZIP:
        raise ValueError("invalid day input")
    with path.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!=digest:
            raise ValueError("daily file checksum")
        f.seek(0)
        with zipfile.ZipFile(f) as z:
            if z.namelist()!=[filename(day)+".csv"] or z.infolist()[0].file_size>MAX_CSV:
                raise ValueError("daily file layout")
            first = day_start(day)
            scale = 1000 if market=="spot" and day>=date(2025,1,1) else 1
            last_id, last_native = 0,first*scale
            with z.open(z.infolist()[0]) as csv:
                for j,line in enumerate(iter(lambda:csv.readline(512), b"")):
                    if len(line)>=512:
                        raise ValueError("oversized archive line")
                    if market=="perp" and not j and line.strip()==b"id,price,qty,quote_qty,time,is_buyer_maker":
                        continue
                    fields = line.strip().split(b",")
                    if (len(fields)!=(6 if market=="perp" else 7)
                            or fields[5].lower() not in (b"true",b"false")):
                        raise ValueError("bad daily record")
                    key,native = integer(int(fields[0])),integer(int(fields[4]))
                    if key<=last_id or not last_native<=native<(first+DAY)*scale:
                        raise ValueError("bad daily sequence")
                    last_id,last_native = key,native
                    yield key,native//scale,fields
            if not last_id:
                raise ValueError("empty archive")


def day_record(key,ms,fields):
    return normalize(dict(id=key,time=ms,price=fields[1].decode("ascii"),qty=fields[2].decode("ascii"),
                          quoteQty=daily_quote(fields[3]),isBuyerMaker=fields[5].lower()==b"true"),ms)


def get_day(path,market,day,digest,obtained,gaps):
    # Require two same-day anchors. Cross-day and sparse holes remain explicitly unresolved.
    start = day_start(day)
    active = [g for g in gaps if start<=g["left"][1] and g["right"][1]<start+DAY]
    index = 0
    rows = []
    result = []
    for key,ms,fields in day_lines(path,market,day,digest):
        if index>=len(active):
            continue  # Validate full sequence and ZIP CRC before publishing any correction.
        gap = active[index]
        if key < gap["left"][0]:
            continue
        if key > gap["right"][0] or len(rows) >= 200000:
            raise ValueError("missing archive anchor or excessive interval")
        row = day_record(key,ms,fields)
        rows.append(row)
        if key == gap["right"][0]:
            result.append(recovery(gap,rows,obtained,"daily"))
            index += 1
            rows = [row] if index<len(active) and active[index]["left"][0]==key else []
    if index!=len(active):
        raise ValueError("unverified daily range")
    return result


def save(output, report):
    """Atomic create-only publication in an independent local research directory."""
    output.mkdir(mode=0o700,parents=True,exist_ok=True)
    dest = output/(report["market"]+"-"+str(report["verified"])+"-"+report["plan_sha256"][:10]+".json.gz")
    with tempfile.TemporaryDirectory(dir=output) as folder:
        tmp = Path(folder)/"new.gz"
        with gzip.open(tmp,"xt",encoding="utf-8") as f:
            json.dump(report,f,separators=(",",":"),allow_nan=False)
        os.link(tmp,dest)
    return dest


async def run(args):
    raw = args.plan.read_bytes()
    plan = json.loads(raw)
    market = args.market
    gaps = select(plan,market)
    digest = None
    if args.spot_rest:
        if market!="spot":
            raise ValueError("only spot offers public ID lookup")
        async with Public() as api:
            records = [r async for r in get_spot(api,gaps)]
    else:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"day.zip"
            async with Public() as api:
                digest,obtained = await download(api,market,args.day,path)
            records = get_day(path,market,args.day,digest,obtained,gaps)
    report = dict(version=1, market=market, symbol="BTCUSDT", plan_sha256=hashlib.sha256(raw).hexdigest(),
                  snapshot=plan["asof"], day=args.day.isoformat() if args.day else None,
                  archive_sha256=digest, verified=now_ms(), records=records)
    dest = save(FOLDER,report)
    print(json.dumps(dict(file=str(dest),verified_ranges=sum(r["state"]=="contiguous" for r in records),
                          recovered=sum(len(r["rows"]) for r in records),
                          sparse=sum(r["state"]=="sparse" for r in records),
                          unresolved=sum(r["state"]=="unresolved" for r in records),
                          outside_window=len(gaps)-len(records))))


if __name__=="__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--plan",type=Path,required=True)
    cli.add_argument("--market",choices=("spot","perp"),required=True)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--day",type=date.fromisoformat,help="UTC date of public daily archive")
    source.add_argument("--spot-rest",action="store_true")
    asyncio.run(run(cli.parse_args()))
