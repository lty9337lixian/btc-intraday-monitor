"""个人复盘的独立回环服务。仅使用已固定的封存样本和隔离的个人库。"""
from pathlib import Path
import re
import secrets
import sqlite3

from aiohttp import web

from .facts import ASOF, DAYS, DEFAULT, Archive, bounds
from .journal import Conflict, Journal, LIMIT, check, decode, encode

WEB = Path(__file__).resolve().parent
HOST = "127.0.0.1"
PORT = 8776
ADDRESS = f"{HOST}:{PORT}"
ORIGIN = "http://" + ADDRESS
SECURITY = {
    "Content-Security-Policy": "default-src 'none'; style-src 'self'; script-src 'self'; "
                               "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; "
                               "form-action 'none'; img-src 'self' data:",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Cross-Origin-Opener-Policy": "same-origin",
}


def document(obj, status=200):
    return web.Response(body=encode(obj), content_type="application/json", status=status)


def allowed(req, token):
    def headers(name):
        return req.headers.getall(name, [])

    if headers("Host") != [ADDRESS]:
        return False
    if req.method not in ("GET", "POST"):
        return False
    if headers("Origin") not in ([], [ORIGIN]):
        return False
    if req.path.startswith("/api/"):
        if (headers("Sec-Fetch-Site") not in ([], ["same-origin"]) or
                headers("X-Review-Key") != [token]):
            return False
    if req.method == "POST":
        return (headers("Origin") == [ORIGIN] and
                headers("Content-Type") == ["application/json"] and
                not headers("Content-Encoding") and not req.query_string)
    return True


def project(archive, journal, query):
    check(set(query).issubset({"day", "mode", "at", "reveal"}) and
          len(set(query)) == len(query), "查询字段无效")
    day = query.get("day", DEFAULT)
    mode = query.get("mode", "first")
    check(mode in ("first", "final"))
    raw = query.get("at")
    check(raw is None or mode == "first" and re.fullmatch(r"[0-9]{13}", raw), "时点无效")
    at = None if raw is None else int(raw)
    show = query.get("reveal", "0")
    check(show in ("0", "1"))
    page = archive.review(day, at, final=mode == "final")
    journal_state = journal.view(day, mode, page["first_cutoff"])
    if show == "1":
        if not journal_state["locked"] or journal_state["hidden"]:
            raise Conflict("请先锁定这天的判断，并进入锁定时可见的复盘版本")
        page["events"] = [archive.event(e["end"], page["first_cutoff"], True)
                          for e in page["events"]]
    page["journal"] = journal_state
    page["calendar"] = {d: list(bounds(d)) for d in DAYS}
    page["asof"] = ASOF
    return page


def make_app(archive=None, journal=None):
    archive = archive if archive is not None else Archive()
    journal = journal if journal is not None else Journal()
    token = secrets.token_urlsafe(32)

    @web.middleware
    async def local(req, handler):
        if not allowed(req, token):
            result = document({"error": "仅接受本机复盘页面请求"}, 403)
        else:
            try:
                result = await handler(req)
            except Conflict as exc:
                result = document({"error": str(exc)}, 409)
            except (ValueError, TypeError, OverflowError, RecursionError) as exc:
                msg = str(exc) if type(exc) is ValueError and not str(exc).isascii() else "请求格式无效"
                result = document({"error": msg}, 400)
            except (OSError, sqlite3.Error):
                result = document({"error": "本机文件不可用，请检查目录和磁盘空间"}, 503)
            except web.HTTPException as exc:
                result = document({"error": "资源不存在或请求超出限制"}, exc.status)
        result.headers.update(SECURITY)
        return result

    async def home(_):
        body = (WEB/"index.html").read_text("utf-8").replace("__REVIEW_KEY__", token)
        return web.Response(text=body, content_type="text/html")

    async def asset(req):
        name = req.path[1:]
        if name not in ("daily.css", "daily.js"):
            raise web.HTTPNotFound()
        return web.Response(body=(WEB/name).read_bytes(),
                            content_type="text/css" if name.endswith("css") else "text/javascript")

    async def daily(req):
        return document(project(archive, journal, req.query))

    async def record(req):
        check(req.content_length is not None and 0 < req.content_length <= 16_384, "记录过长")
        item = journal.append(decode(await req.read()))
        return document(dict(seq=item["seq"], created=item["created"]))

    async def backup(_):
        body = journal.export()
        name = "btc-review-" + secrets.token_hex(4) + ".json"
        return web.Response(body=body, content_type="application/json",
                            headers={"Content-Disposition": f'attachment; filename="{name}"'})

    async def restore(req):
        obj = decode(await req.read())
        return document({"added": journal.restore(obj)})

    app = web.Application(middlewares=[local], client_max_size=LIMIT+1)
    app.add_routes([web.get("/", home), web.get("/daily.css", asset), web.get("/daily.js", asset),
                    web.get("/api/day", daily), web.get("/api/backup", backup),
                    web.post("/api/record", record), web.post("/api/restore", restore)])
    return app


def main():
    import os
    os.umask(0o077)
    web.run_app(make_app(), host=HOST, port=PORT, access_log=None,
                print=lambda _: print(f"BTC 日复盘已就绪，请在浏览器访问 {ORIGIN}/\n"
                                      "仅使用本机历史样本。按 Ctrl+C 停止本窗口的复盘服务。"))


if __name__ == "__main__":
    main()
