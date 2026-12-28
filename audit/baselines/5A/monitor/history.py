"""Fetch just the public pilot input, storing closed bars separately from live state."""
import asyncio
import csv
import gzip
import hashlib
from datetime import datetime, timezone
from pathlib import Path
from .feed import Bar, Public, STEP

ROOT = Path(__file__).resolve().parent.parent
PILOT = ROOT / "runtime" / "pilot"
DAY = 86_400_000


def utc(day):
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp()*1000)


START = utc("2026-09-01")
END = utc("2026-12-01")
FIRST = {"perp":START-8658*STEP, "spot":START-3*STEP}


def load(market):
    data = {}
    with gzip.open(PILOT / (market+".csv.gz"), "rt") as f:
        for row in csv.reader(f):
            b = Bar.restore(row)
            if b.t != FIRST[market]+(len(data)+1)*STEP or not 0 <= b.buy <= b.quote:
                raise ValueError("invalid pilot page")
            data[b.t] = b
    if not data or max(data) != END:
        raise ValueError("short pilot")
    return data


async def fetch(api, market):
    file = PILOT / (market+".csv.gz")
    if not file.exists():
        tmp = file.with_suffix(".partial")
        with gzip.open(tmp, "wt", newline="") as f:
            writer = csv.writer(f)
            async for page in api.pages(market, FIRST[market], END):
                writer.writerows(b.fields() for b in page)
        tmp.rename(file)
    print(market, len(load(market)), hashlib.sha256(file.read_bytes()).hexdigest(), flush=True)


async def main():
    PILOT.mkdir(parents=True,exist_ok=True)
    async with Public() as api:
        await asyncio.gather(*(fetch(api,m) for m in FIRST))


if __name__=="__main__":
    asyncio.run(main())
