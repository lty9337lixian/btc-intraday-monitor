"""Versioned public archive downloads. No credentials, redirects or live endpoints."""
import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import ssl
import sys
import tempfile

import aiohttp
import certifi

from ..feed import proxy
from ..history import ROOT, utc
from .gate import FREEZE, preflight

CACHE = ROOT / "runtime/phase6a_20261225"
START = utc("2023-09-01")
STOP = utc("2026-09-01")
MINUTE = 60_000
ORIGIN = "https://data.binance.vision/data/"
MAX_ZIP = 8 * 1024**2


def require(condition, text):
    if not condition:
        raise ValueError(text)


def months():
    year, month = 2023, 8
    while (year, month) <= (2026, 9):
        yield f"{year:04d}-{month:02d}"
        year, month = year + month // 12, month % 12 + 1


@dataclass(frozen=True)
class Archive:
    market: str
    minutes: int
    month: str

    def __post_init__(self):
        require(type(self.minutes) is int and (self.market, self.minutes) in {("spot", 5), ("perp", 1), ("perp", 5)}
                and self.month in months() and (self.market, self.month) != ("spot", "2026-09"),
                "archive outside registered scope")

    @property
    def key(self):
        return f"{self.market}-{self.minutes}m-{self.month}"

    @property
    def name(self):
        return f"BTCUSDT-{self.minutes}m-{self.month}.zip"

    @property
    def url(self):
        prefix = "spot" if self.market == "spot" else "futures/um"
        return f"{ORIGIN}{prefix}/monthly/klines/BTCUSDT/{self.minutes}m/{self.name}"


SOURCES = tuple(Archive(market, size, month) for month in months()
                for market, size in (("spot", 5), ("perp", 5), ("perp", 1))
                if (market, month) != ("spot", "2026-09"))


def digest(data):
    return sha256(data).hexdigest()


def encode(obj):
    return (json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False,
                       indent=2) + "\n").encode()


def checksum(source, raw):
    m = re.fullmatch(rb"([a-f0-9]{64}) [ *]" + re.escape(source.name.encode()) + rb"(?:\r?\n)?", raw)
    require(m, "wrong checksum or archive identity: " + source.key)
    return m[1].decode("ascii")


def checked_file(path, limit):
    require(path.resolve() == path and path.is_file() and path.stat().st_size <= limit,
            "missing/oversized/linked input: " + path.name)
    with path.open("rb") as handle:
        data = handle.read(limit + 1)
    require(0 < len(data) <= limit, "bad file length")
    return data


def store(path, data):
    """Publish by create-if-absent. Never replace a previous archive or manifest."""
    require(path.resolve() == path and path.is_relative_to(CACHE), "unsafe cache path")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not path.exists():
        with tempfile.NamedTemporaryFile(dir=path.parent) as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
            try:
                os.link(handle.name, path)
            except FileExistsError:
                pass
    require(checked_file(path, len(data)) == data, "existing immutable object changed")


def archive_path(source, fingerprint):
    require(re.fullmatch("[0-9a-f]{64}", fingerprint), "invalid content digest")
    return CACHE / "archives" / source.key / (fingerprint + ".zip")


def read_zip(source, record):
    require(record["url"] == source.url, "unexpected public source")
    expected = checksum(source, record["checksum"].encode("ascii"))
    raw = checked_file(archive_path(source, expected), MAX_ZIP)
    require(digest(raw) == record["sha256"] == expected and len(raw) == record["bytes"],
            "archive digest mismatch: " + source.key)
    return raw


def snapshot(fingerprint):
    preflight()
    require(re.fullmatch("[0-9a-f]{64}", fingerprint), "invalid manifest digest")
    buf = checked_file(CACHE / "sources" / (fingerprint + ".json"), 512 * 1024)
    require(digest(buf) == fingerprint, "changed manifest")
    meta = json.loads(buf)
    require(meta["freeze_sha256"] == FREEZE and set(meta["files"]) == {s.key for s in SOURCES},
            "incomplete source inventory")
    return meta["files"]


async def get(session, url, cap):
    for attempt in range(4):
        try:
            async with session.get(url, allow_redirects=False, proxy=proxy()) as response:
                if response.status in (500, 502, 503, 504):
                    raise RuntimeError("HTTP " + str(response.status))
                require(response.status == 200 and str(response.url) == url,
                        "unexpected public archive response " + str(response.status))
                buf = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    require(len(buf) + len(chunk) <= cap, "oversized archive response")
                    buf.extend(chunk)
                require(buf, "empty response")
                return bytes(buf)
        except (TimeoutError, aiohttp.ClientError, RuntimeError):
            if attempt == 3:
                raise
            await asyncio.sleep(2**attempt)


async def fetch_one(session, source):
    check = await get(session, source.url + ".CHECKSUM", 512)
    fingerprint = checksum(source, check)
    path = archive_path(source, fingerprint)
    if not path.exists():
        data = await get(session, source.url, MAX_ZIP)
        require(digest(data) == fingerprint, "download SHA-256 mismatch: " + source.key)
        store(path, data)
    record = dict(url=source.url, checksum=check.decode("ascii"), sha256=fingerprint, bytes=path.stat().st_size)
    read_zip(source, record)
    return record


async def fetch():
    preflight()
    files = {}
    semaphore = asyncio.Semaphore(3)
    async def one(source):
        async with semaphore:
            files[source.key] = await fetch_one(session, source)
            if len(files) % 10 == 0:
                print("verified", len(files), "/", len(SOURCES), flush=True)

    async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()), limit=3),
            trust_env=False, timeout=aiohttp.ClientTimeout(total=45), cookie_jar=aiohttp.DummyCookieJar(),
            auto_decompress=False) as session:
        async with asyncio.TaskGroup() as group:
            for source in SOURCES:
                group.create_task(one(source))
    data = encode(dict(freeze_sha256=FREEZE, files=files))
    key = digest(data)
    store(CACHE / "sources" / (key + ".json"), data)
    snapshot(key)
    receipt = encode(dict(manifest=key, fetched_utc=datetime.now(timezone.utc).isoformat()))
    store(CACHE / "receipts" / (digest(receipt) + ".json"), receipt)
    print("manifest", key, "files", len(files), "bytes", sum(r["bytes"] for r in files.values()))


if __name__ == "__main__":
    if sys.argv[1:] != ["fetch"]:
        raise SystemExit("python -m monitor.phase6a.source fetch")
    asyncio.run(fetch())
