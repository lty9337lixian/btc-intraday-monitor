"""Loopback, read-only, one bounded review job at a time. No queue of obsolete selections."""
import asyncio

from aiohttp import web

from .feed import now_ms
from .market import MINUTE
from .minute_review import GRACE, VERSION
from .review_detail import Budget, ERRORS, read_detail
from .storage import DATA, encode


def window(params, now, archive):
    allowed = {"version","end"} if archive else {"version","end","asof"}
    if (set(params)-allowed or any(len(params.getall(k))!=1 for k in params)
            or params.get("version",VERSION)!=VERSION or "end" not in params):
        raise ValueError()
    for k in ("end","asof"):
        if k in params and (not params[k].isascii() or not params[k].isdecimal() or len(params[k])>16):
            raise ValueError()
    end, at = int(params["end"]), int(params.get("asof",now))
    if end < MINUTE or end%MINUTE or not end+GRACE <= at <= now:
        raise ValueError()
    return end, at


def install(app, path, heatmap, *, historical=False):
    job = None
    probe = None
    if not historical and path.resolve() == DATA.resolve():
        from .raw_trades import replay_pressure
        probe = replay_pressure

    async def handle(request):
        nonlocal job
        archive = request.path.endswith("/archive")
        try:
            end, at = window(request.query,now_ms(),archive)
        except ValueError:
            raise web.HTTPBadRequest(text="invalid detail window")
        if (job is not None and not job.done()) or (archive and heatmap.archive_lock.locked()):
            raise web.HTTPTooManyRequests(text="review busy")
        budget = Budget(5,32*1024**2,live_probe=probe) if archive else Budget(live_probe=probe)
        budget.require_stopped = historical
        # Never mix frames restored later from an archive into the point-in-time view.
        cache = {} if archive else {f["at"]//1000*1000:f for f in heatmap.recent
                                    if end-MINUTE <= f["at"] < end}

        def respond():
            data = read_detail(path,end,at,budget,cache,archive=archive)
            return encode(data) if data is not None else None

        if archive:
            await heatmap.archive_lock.acquire()
        task = job = asyncio.create_task(asyncio.to_thread(respond))
        if archive:
            task.add_done_callback(lambda _:heatmap.archive_lock.release())
        # Keep the concurrency slot until the actual worker is done, even after disconnect.
        task.add_done_callback(lambda f: None if f.cancelled() else f.exception())
        try:
            while not task.done():
                await asyncio.wait({task},timeout=.06)
                if request.transport is None or request.transport.is_closing():
                    raise web.HTTPServiceUnavailable(text="client closed")
            body = task.result()
            if body is None:
                raise web.HTTPNotFound(text="unavailable minute")
            return web.Response(text=body,content_type="application/json")
        except ERRORS:
            raise web.HTTPServiceUnavailable(text="replay unavailable")
        finally:
            budget.stop.set()

    app.router.add_get("/api/review/detail",handle)
    app.router.add_get("/api/review/archive",handle)
