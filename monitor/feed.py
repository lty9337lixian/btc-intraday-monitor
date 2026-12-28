"""Strictly public BTCUSDT transport and closed-candle parsing."""
from __future__ import annotations

import asyncio
import os
import ssl
import time
from dataclasses import dataclass
from decimal import Decimal
from urllib.parse import urlsplit

import aiohttp
import certifi

STEP = 300_000
SYMBOL = "BTCUSDT"
HOST = {"spot": "https://api.binance.com/api/v3/", "perp": "https://fapi.binance.com/fapi/v1/"}
STREAMS = {
    "spot": "wss://stream.binance.com:443/ws/btcusdt@kline_5m",
    "perp": "wss://fstream.binance.com/market/ws/btcusdt@kline_5m",
    "book": "wss://fstream.binance.com/public/ws/btcusdt@depth",
    "ticks_spot": "wss://stream.binance.com:443/ws/btcusdt@trade",
    "ticks_perp": "wss://fstream.binance.com/public/ws/btcusdt@trade",
    "mark": "wss://fstream.binance.com/market/ws/btcusdt@markPrice@1s",
}


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def floor_bar(t):
    return t // STEP * STEP


def proxy():
    # Do not use netrc, .env or proxy credentials. Only an existing local HTTP proxy.
    value = os.getenv("BTC_LOCAL_PROXY", os.getenv("HTTPS_PROXY", os.getenv("https_proxy", "")))
    if not value:
        return None
    url = urlsplit(value)
    if (url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost")
            and url.port and not url.username and not url.password
            and url.path in ("", "/") and not url.query and not url.fragment):
        return f"http://{url.hostname}:{url.port}"
    return None


def amount(s):
    n = Decimal(str(s))
    if not n.is_finite() or n < 0:
        raise ValueError("invalid nonnegative decimal")
    return n


@dataclass(frozen=True, slots=True)
class Bar:
    t: int  # exclusive UTC end in milliseconds
    o: Decimal
    c: Decimal
    volume: Decimal
    quote: Decimal
    buy: Decimal

    @classmethod
    def parse(cls, raw, bound):
        start, end = int(raw[0]), int(raw[6]) + 1
        if start % STEP or end != start + STEP or end > bound or start < 0:
            raise ValueError("misaligned/unclosed candle")
        o, h, low, c, vol, q, bv, buy = [amount(raw[i]) for i in (1,2,3,4,5,7,9,10)]
        if not (0 < low <= min(o, c) <= max(o, c) <= h and buy <= q and bv <= vol):
            raise ValueError("invalid candle fields")
        if bool(vol) != bool(q):
            raise ValueError("inconsistent volumes")
        return cls(end, o, c, vol, q, buy)

    def fields(self):
        return (self.t, *map(str, (self.o, self.c, self.volume, self.quote, self.buy)))

    @classmethod
    def restore(cls, r):
        return cls(int(r[0]), *map(Decimal, r[1:6]))


def closed_kline(event):
    k = event["k"]
    if event.get("e") != "kline" or event.get("s") != SYMBOL or k["s"] != SYMBOL or k["i"] != "5m":
        raise ValueError("wrong stream")
    if k["x"] is not True:
        return None
    return Bar.parse([k[a] for a in ("t","o","h","l","c","v","T","q","n","V","Q")],
                     int(event["E"]) + 1)


def closed_horizon(status, stamp):
    """Earliest plausible exchange clock, with a margin for a boundary in flight."""
    clock = status.get("clock", {})
    run = status.get("run", {})
    at = clock.get("at",0)
    start = run.get("start",0)
    # Clock correction can precede the recorded wall time of startup. Only an
    # authenticated sample from this very run can anchor the corrected clock.
    rebound = (clock.get("start")==start and type(clock.get("wall")) is int
               and clock["wall"] <= at < start)
    if (clock.get("state")!="ok" or not 0<=stamp-at<=150000
            or (at<start and not rebound) or clock.get("start",run.get("start"))!=run.get("start")
            or abs(clock.get("offset",0))>1000 or not 0<=clock.get("rtt",0)<=2000):
        return None
    # A recent wall-clock sample alone cannot detect a sudden forward jump.
    if "start" in run or "start" in clock or "mono_ns" in clock:
        anchor=clock.get("mono_ns")
        wall=clock.get("wall")
        if type(anchor) is not int or type(wall) is not int:
            return None
        elapsed=(time.monotonic_ns()-anchor)//1_000_000
        if not 0<=elapsed<=150000 or abs((wall+elapsed)-stamp)>400:
            return None
        stamp=min(stamp,wall+elapsed)
    return stamp-2500


class Public:
    # Rebuilding a session on a retry must not erase the exchange's cooldown.
    blocked_until = {}

    def __init__(self):
        self.proxy = proxy()
        self.candle_guard = None

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()),limit=14),
            trust_env=False, timeout=aiohttp.ClientTimeout(total=15), cookie_jar=aiohttp.DummyCookieJar())
        return self

    async def __aexit__(self, *args):
        await self.session.close()

    def socket(self, name):
        return self.session.ws_connect(STREAMS[name], proxy=self.proxy, heartbeat=25,
                                       max_msg_size=1024 if name.startswith("ticks_") else 2**20)

    async def get(self, market, resource, **params):
        if market == "spot" and resource == "historicalTrades":
            url = HOST["spot"]+resource
        elif resource in {"fundingRate", "openInterestHist"} and market == "perp":
            url = ("https://fapi.binance.com/futures/data/openInterestHist"
                   if resource == "openInterestHist" else HOST["perp"]+resource)
        elif resource in {"time", "klines", "depth", "openInterest", "trades"}:
            url = HOST[market]+resource
        else:
            raise ValueError("not an allowed data resource")
        if resource != "time":
            params["symbol"] = SYMBOL
        for k in range(4):
            while (wait := self.blocked_until.get(market,0)-time.monotonic())>0:
                await asyncio.sleep(wait)
            if resource == "klines" and self.candle_guard:
                self.candle_guard(params["endTime"]+1)
            try:
                async with self.session.get(url, params=params,
                                            allow_redirects=False, proxy=self.proxy) as r:
                    if r.status in (418,429):
                        try:
                            retry = max(60, int(r.headers.get("Retry-After", "120")))
                        except (TypeError,ValueError):
                            retry = 120
                        self.blocked_until[market] = max(self.blocked_until.get(market,0),
                                                         time.monotonic() + retry)
                    if r.status != 200:
                        raise RuntimeError(f"HTTP {r.status}")
                    result = await r.json()
                    if resource == "klines" and self.candle_guard:
                        self.candle_guard(params["endTime"]+1)
                    return result
            except (TimeoutError, aiohttp.ClientError, RuntimeError):
                if k == 3:
                    raise
                await asyncio.sleep(2**k)

    async def pages(self, market, first_open, last_end):
        if first_open % STEP or last_end % STEP:
            raise ValueError("use complete bars")
        while first_open < last_end:
            upper = min(first_open + 1000 * STEP, last_end)
            raw = await self.get(market, "klines", interval="5m", startTime=first_open,
                                 endTime=upper-1, limit=(upper-first_open)//STEP)
            result = [Bar.parse(k, upper) for k in raw]
            expected = range(first_open+STEP, upper+1, STEP)
            if [b.t for b in result] != list(expected):
                raise ValueError(f"{market}: non-contiguous REST page at {first_open}")
            yield result
            first_open = upper
            await asyncio.sleep(0.14)
