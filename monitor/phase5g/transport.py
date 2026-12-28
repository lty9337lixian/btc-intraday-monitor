"""Fixed public USD-M depth endpoints only. No proxy, credentials, API keys or redirects."""
import asyncio
from email.utils import parsedate_to_datetime
from math import ceil
import ssl
import time

import aiohttp
import certifi

from .guard import require
from .ledger import millis
from .sequence import WS, REST, FRAME

REFRESH = 900


class Throttled(RuntimeError):
    def __init__(self, status, headers):
        # An absent/malformed Retry-After must never trigger a tight retry loop.
        self.seconds = 86400 if status == 418 else 900
        value = (headers or {}).get("Retry-After", "")
        if isinstance(value, str) and 0 < len(value) <= 128:
            try:
                seconds = (int(value) if value.isascii() and value.isdigit()
                           else ceil(parsedate_to_datetime(value).timestamp() - time.time()))
            except (ValueError, TypeError, OverflowError, OSError):
                pass
            else:
                self.seconds = max(self.seconds, seconds)
        super().__init__("public_rate_limit")


async def check_request(_session, _context, params):
    require(params.method == "GET" and str(params.url) in (WS, REST)
            and not {"authorization", "cookie", "x-mbx-apikey", "proxy-authorization"}
            .intersection(key.lower() for key in params.headers), "request_blocked")


async def reject_redirect(*_):
    # aiohttp's WebSocket upgrade uses an ordinary HTTP request internally.
    raise ValueError("redirect_blocked")


def public_session():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(cafile=certifi.where())
    trace = aiohttp.TraceConfig()
    trace.on_request_start.append(check_request)
    trace.on_request_redirect.append(reject_redirect)
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=ctx, limit=2),
        trust_env=False, cookie_jar=aiohttp.DummyCookieJar(),
        auto_decompress=False, headers={"Accept-Encoding":"identity"},
        timeout=aiohttp.ClientTimeout(total=5, connect=4, sock_read=4),
        trace_configs=[trace], read_bufsize=65536)


async def snapshot(client):
    async with client.get(REST, allow_redirects=False) as response:
        if response.status in (418, 429):
            raise Throttled(response.status, response.headers)
        require(response.status == 200 and response.content_type == "application/json"
                and response.headers.get("Content-Encoding", "identity") == "identity"
                and (response.content_length is None or response.content_length <= FRAME),
                "snapshot_response")
        data = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            require(len(data)+len(chunk) <= FRAME, "snapshot_limit")
            data.extend(chunk)
        return data.decode("ascii")


def stamp(writer, kind, raw):
    writer.push(kind, raw, time.time_ns()//1_000_000, millis())


async def record(client, sock, writer, stop):
    """One event loop serializes actual WS and REST arrivals. No detached input queue."""
    first = asyncio.Event()

    async def receive():
        while True:
            msg = await asyncio.wait_for(sock.receive(), timeout=2)
            require(msg.type == aiohttp.WSMsgType.TEXT, "socket_closed")
            stamp(writer, "ws", msg.data)
            first.set()

    async def anchors():
        await first.wait()
        while True:
            # Re-check primary pressure and the current budget before every public GET.
            writer.budget().check(millis())
            stamp(writer, "snapshot", await asyncio.wait_for(snapshot(client), timeout=4))
            await asyncio.sleep(REFRESH)

    tasks = [asyncio.create_task(f()) for f in (anchors, receive, stop.wait)]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in tasks:
            if task in done:
                task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def connect(writer, stop):
    async with public_session() as client:
        try:
            async with client.ws_connect(WS, max_msg_size=FRAME, heartbeat=25, compress=0,
                    timeout=aiohttp.ClientWSTimeout(ws_receive=2, ws_close=2)) as sock:
                await record(client, sock, writer, stop)
        except aiohttp.WSServerHandshakeError as exc:
            if exc.status in (418, 429):
                raise Throttled(exc.status, exc.headers) from None
            raise
