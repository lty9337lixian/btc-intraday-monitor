"""Read-only views of frozen minute cards. No tape, decision or order access."""
import asyncio
from contextlib import closing
import json
import sqlite3

from aiohttp import web

from .feed import now_ms
from .market import MINUTE
from .minute_review import GRACE, VERSION, groups
from .review_store import FILE, publication


def _card(c, end, at):
    row = c.execute("SELECT body,visible FROM cards WHERE version=? AND end=? AND visible<=?",
                    (VERSION,end,at)).fetchone()
    return dict(json.loads(row[0]), visible=row[1]) if row else None


def read(path, at, minutes=60, end=None):
    """An as-of read never joins today's latest status, repairs or outcome labels."""
    due = (at-GRACE)//MINUTE*MINUTE
    response = dict(version=VERSION, asof=at, due=due, next=due+MINUTE+GRACE, minutes=minutes)
    db = path/FILE
    if not db.is_file():
        return dict(response, card=None, rows=[], events=[], latest_hit=None, phase="waiting")
    with closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro", uri=True, timeout=.2)) as c:
        c.execute("PRAGMA query_only=ON")
        with publication(path):
            c.execute("BEGIN")
            c.execute("SELECT 1 FROM cards LIMIT 1").fetchone()
        if end is not None:
            return dict(response, card=_card(c,end,at))
        card = _card(c,due,at)
        start = due-(minutes-1)*MINUTE
        stored = c.execute("SELECT end,result,net,spot,compare_side FROM cards "
                           "WHERE version=? AND end BETWEEN ? AND ? AND visible<=? ORDER BY end DESC",
                           (VERSION,start,due,at))
        rows_by_end = {t:dict(end=t,result=result,net=net,spot=spot,compare=comp)
                       for t,result,net,spot,comp in stored}
        first = c.execute("SELECT end FROM cards WHERE version=? AND visible<=? "
                          "ORDER BY end LIMIT 1", (VERSION,at)).fetchone()
        rows = []
        if first:
            for t in range(due, max(first[0],start)-MINUTE, -MINUTE):
                rows.append(rows_by_end.get(t, dict(end=t,result="gap",net=None,spot=None,compare=None)))
        hit = c.execute("SELECT end,result FROM cards WHERE version=? AND end<=? AND visible<=? "
                        "AND result IN ('buy','sell') ORDER BY end DESC LIMIT 1",
                        (VERSION,due,at)).fetchone()
        return dict(response, card=card, rows=rows, events=groups(rows),
                    latest_hit=dict(end=hit[0],result=hit[1]) if hit else None,
                    phase="ready" if card else ("gap" if first else "waiting"))


def install(app, path):
    lock = asyncio.Lock()

    async def handler(request):
        q = request.query
        now = now_ms()
        try:
            if (set(q)-{"version","asof","minutes","end"} or any(len(q.getall(k)) != 1 for k in q)
                    or q.get("version", VERSION) != VERSION
                    or q.get("minutes","60") not in {"60","240","1440"}):
                raise ValueError()
            for key in ("asof","end"):
                if key in q and not (q[key].isascii() and q[key].isdecimal() and len(q[key]) <= 16):
                    raise ValueError()
            at = int(q.get("asof",now))
            end = int(q["end"]) if "end" in q else None
            if not GRACE <= at <= now or (end is not None and
                                           (end < MINUTE or end % MINUTE or end+GRACE > at)):
                raise ValueError()
        except ValueError:
            raise web.HTTPBadRequest(text="invalid review window")
        try:
            async with lock:
                data = await asyncio.to_thread(read,path,at,int(q.get("minutes","60")),end)
                if end is not None and data["card"] is None:
                    raise web.HTTPNotFound(text="unavailable minute")
                data["read_at"] = now_ms()
                body = await asyncio.to_thread(json.dumps,data,separators=(",",":"),allow_nan=False)
        except (sqlite3.Error,OSError,ValueError):
            raise web.HTTPServiceUnavailable(text="minute review unavailable")
        return web.Response(text=body,content_type="application/json")

    app.router.add_get("/api/review",handler)
