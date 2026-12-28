"""Fail-closed monthly validation. Only the study iterator trims the verified tail."""
from collections import Counter
from dataclasses import dataclass, fields
from decimal import Decimal, localcontext
from io import BytesIO
import json
import re
import sys
from zipfile import ZipFile

from ..history import utc
from .source import (Archive, MINUTE, SOURCES, START, STOP, checked_file, digest, encode, months,
                     read_zip, require, snapshot)
from .pilot import HERE

MANIFEST = "c592fb7ec95c966c79205c3b0dca239552f5d53d84bc71977ea7852ae9da8e1b"
HEADER = ("open_time,open,high,low,close,volume,close_time,quote_volume,count,"
          "taker_buy_volume,taker_buy_quote_volume,ignore")
NUMBER = re.compile(r"[0-9]{1,16}(?:\.[0-9]{1,12})?")
INTEGER = re.compile(r"[0-9]{1,16}")
MAX_CSV = 16 * 1024**2


def bounds(month):
    year, m = map(int, month.split("-"))
    return utc(month + "-01"), utc(f"{year + m // 12:04d}-{m % 12 + 1:02d}-01")


def unit(source):
    return 1000 if source.market == "spot" and source.month >= "2025-01" else 1


def cutoff(source):
    if source.market == "spot":
        return STOP
    return STOP + MINUTE * (65 if source.minutes == 5 else 61)


@dataclass(frozen=True, slots=True)
class Candle:
    t: int
    o: Decimal
    high: Decimal
    low: Decimal
    c: Decimal
    volume: Decimal
    quote: Decimal
    count: int
    taker: Decimal
    buy: Decimal


def parse(line, start, step, scale):
    row = line.split(",")
    end = start + step
    if (len(row) != 12 or row[0] != str(start * scale) or row[6] != str(end * scale - 1)
            or not INTEGER.fullmatch(row[8]) or not NUMBER.fullmatch(row[11])):
        raise ValueError(f"wrong time grid, unit or row: {start}")
    values = [row[i] for i in (1, 2, 3, 4, 5, 7, 9, 10)]
    if not all(NUMBER.fullmatch(v) for v in values):
        raise ValueError(f"invalid decimal: {start}")
    o, h, low, c, volume, quote, qty, buy = map(Decimal, values)
    count = int(row[8])
    if (not 0 < low <= min(o, c) <= max(o, c) <= h or count <= 1 and low != h
            or not 0 <= qty <= volume or not 0 <= buy <= quote
            or bool(count) != bool(volume) or count == 1 and qty not in (0, volume)):
        raise ValueError(f"invalid candle: {start}")
    for base, amount in ((volume, quote), (qty, buy), (volume - qty, quote - buy)):
        if bool(base) != bool(amount) or not low * base <= amount <= h * base:
            raise ValueError(f"invalid notional: {start}")
    return Candle(end, o, h, low, c, volume, quote, count, qty, buy)


def decode(source, data):
    first, stop = bounds(source.month)
    step, scale = source.minutes * MINUTE, unit(source)
    with ZipFile(BytesIO(data)) as z:
        items = z.infolist()
        require(len(items) == 1 and items[0].filename == source.name[:-4] + ".csv"
                and not items[0].is_dir() and items[0].file_size <= MAX_CSV,
                "unexpected zip member: " + source.key)
        candles = []
        with z.open(items[0]) as raw, localcontext() as ctx:
            ctx.prec = 64
            if source.market == "perp":
                require(raw.readline(512).decode("ascii").rstrip("\r\n") == HEADER,
                        "unexpected archive header")
            for stamp in range(first, stop, step):
                line = raw.readline(512)
                require(0 < len(line) < 512, "truncated/oversized row: " + source.key)
                candles.append(parse(line.decode("ascii").rstrip("\r\n"), stamp, step, scale))
            require(raw.read(1) == b"", "extra row: " + source.key)
    return candles


def reconcile(five, one):
    """Independent monthly native 5m vs five native 1m candles. Never synthesize study inputs."""
    require(len(five) * 5 == len(one), "different cross-resolution coverage")
    different = []
    for i, b in enumerate(five):
        part = one[i*5:i*5+5]
        combined = Candle(part[-1].t, part[0].o, max(x.high for x in part),
                          min(x.low for x in part), part[-1].c,
                          sum(x.volume for x in part), sum(x.quote for x in part),
                          sum(x.count for x in part), sum(x.taker for x in part), sum(x.buy for x in part))
        if b != combined:
            changed = {f.name: [str(getattr(b, f.name)), str(getattr(combined, f.name))]
                       for f in fields(Candle) if getattr(b, f.name) != getattr(combined, f.name)}
            different.append(dict(close_exclusive=b.t, native5m_vs_aggregated1m=changed))
    return different


def verified_month(index, month):
    data = {}
    for source in SOURCES:
        if source.month == month:
            data[source.market, source.minutes] = decode(source, read_zip(source, index[source.key]))
    return data


def study_month(index, month):
    data = verified_month(index, month)
    for (market, minutes), bars in data.items():
        limit = cutoff(Archive(market, minutes, month))
        if bars[-1].t > limit:
            data[market, minutes] = [bar for bar in bars if bar.t <= limit]
    return data


def audit():
    index = snapshot(MANIFEST)
    entries = {}
    totals = Counter()
    conflicts = []
    for month in months():
        data = verified_month(index, month)
        totals["native_5m_crosschecks"] += len(data["perp", 5])
        conflicts.extend(reconcile(data["perp", 5], data["perp", 1]))
        for (market, size), bars in data.items():
            archive = Archive(market, size, month)
            field = market + "_" + str(size) + "m"
            limit = cutoff(archive)
            used = sum(b.t <= limit for b in bars)
            empty = sum(b.count == 0 for b in bars)
            scale = "us" if unit(archive) == 1000 else "ms"
            entries[archive.key] = dict(unit=scale, first_open=bars[0].t - size * MINUTE,
                                         last_close_exclusive=bars[-1].t, bars=len(bars), zero_trades=empty,
                                         available=used, last_available=bars[used-1].t,
                                         **index[archive.key])
            totals["raw_" + field] += len(bars)
            totals["visible_" + field] += used
            totals["empty_" + field] += empty
            totals["archives_" + scale] += 1
            totals["archive_bytes"] += index[archive.key]["bytes"]
    require(set(entries) == set(index), "partial verification")
    return dict(version="btc-history-6a-archives-v1", source_sha256=MANIFEST, files=entries,
                totals=totals, start=START, stop=STOP, resolution_conflicts=conflicts)


AUDIT = "8f6f7dfd7a28accefa287f30c90ad94f8b0321084003f71ce335bb401ced3342"


def verify_audit():
    locked = checked_file(HERE / "archives.json", 512 * 1024)
    require(digest(locked) == AUDIT, "unexpected audit receipt")
    current = audit()
    require(encode(current) == locked, "archive audit changed, including cross-resolution differences")
    return current


if __name__ == "__main__":
    if len(sys.argv) != 1:
        raise SystemExit("python -m monitor.phase6a.archives")
    result = verify_audit()
    report = encode(result)
    print(json.dumps(result["totals"], indent=2))
    print("cross-resolution differences", len(result["resolution_conflicts"]))
    print("audit", digest(report))
