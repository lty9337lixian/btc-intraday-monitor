"""只读本机派生行情，个人记录另存。监听本机回环，更新无需重启。"""
from pathlib import Path
import os
import re
import secrets
import sqlite3

from aiohttp import web

from ..phase6b.server import SECURITY, document
from .facts import Archive
from .journal import Conflict, Journal, LIMIT, check, decode, encode, wall_ms

WEB = Path(__file__).resolve().parent
HOST, PORT = "127.0.0.1", 8777
ADDRESS = f"{HOST}:{PORT}"
ORIGIN = "http://" + ADDRESS


def allowed(req, token):
    def headers(name):
        return req.headers.getall(name, [])
    if headers("Host") != [ADDRESS] or req.method not in ("GET","POST"):
        return False
    if headers("Origin") not in ([], [ORIGIN]):
        return False
    if req.path.startswith("/api/"):
        if headers("Sec-Fetch-Site") not in ([], ["same-origin"]) or headers("X-Review-Key") != [token]:
            return False
    if req.method == "POST":
        return (headers("Origin") == [ORIGIN] and headers("Content-Type") == ["application/json"]
                and not headers("Content-Encoding") and not req.query_string)
    return True


def project(archive, journal, query):
    check(set(query).issubset({"day","mode","at","reveal"}) and len(set(query)) == len(query),
          "查询字段无效")
    mode, raw, show = query.get("mode","first"), query.get("at"), query.get("reveal","0")
    check(mode in ("first","final") and show in ("0","1"))
    check(raw is None or mode == "first" and re.fullmatch("[0-9]{13}",raw), "时点无效")
    page = archive.review(query.get("day"), None if raw is None else int(raw),
                          final=mode == "final", reveal=show == "1")
    state = journal.view(page["day"], mode, page["first_cutoff"], page["asof"])
    if show == "1" and (not state["locked"] or state["hidden"]):
        raise Conflict("请先锁定这天的判断，并进入锁定时可见的复盘版本")
    page["journal"] = state
    return page


def make_app(archive=None, journal=None):
    archive = archive if archive is not None else Archive()
    journal = journal if journal is not None else Journal(archive.directory)
    token = secrets.token_urlsafe(32)

    @web.middleware
    async def local(req, handler):
        if not allowed(req, token):
            result = document({"error":"仅接受本机复盘页面请求"},403)
        else:
            try:
                result = await handler(req)
            except Conflict as exc:
                result = document({"error":str(exc)},409)
            except (ValueError, TypeError, OverflowError, RecursionError) as exc:
                msg = str(exc) if type(exc) is ValueError and not str(exc).isascii() else "请求格式无效"
                result = document({"error":msg},400)
            except (OSError, sqlite3.Error):
                result = document({"error":"本机文件不可用，请检查同步状态和磁盘空间"},503)
            except web.HTTPException as exc:
                result = document({"error":"资源不存在或请求超出限制"},exc.status)
        result.headers.update(SECURITY)
        return result

    async def home(_):
        body = (WEB/"index.html").read_text("utf-8").replace("__REVIEW_KEY__", token)
        return web.Response(text=body, content_type="text/html")

    async def asset(req):
        name = req.path[1:]
        if name not in ("daily.css","daily.js"):
            raise web.HTTPNotFound()
        data = (WEB/name).read_bytes()
        if name.endswith("css"):
            data = (WEB.parent/"phase6b/daily.css").read_bytes() + b"\n" + data
        return web.Response(body=data, content_type="text/css" if name.endswith("css")
                            else "text/javascript")

    async def daily(req):
        return document(project(archive, journal, req.query))

    async def status(_):
        info = archive.status()
        return document(dict(asof=info["asof"],latest=info["latest"],now=wall_ms()))

    async def record(req):
        check(req.content_length is not None and 0 < req.content_length <= 16_384, "记录过长")
        item = journal.append(decode(await req.read()))
        return document(dict(seq=item["seq"], created=item["created"]))

    async def backup(_):
        body = journal.export()
        name = "btc-review-6c-" + secrets.token_hex(4) + ".json"
        return web.Response(body=body, content_type="application/json",
                            headers={"Content-Disposition": f'attachment; filename="{name}"'})

    async def restore(req):
        return document({"added":journal.restore(decode(await req.read()))})

    app = web.Application(middlewares=[local],client_max_size=LIMIT+1)
    app.add_routes([web.get("/",home), web.get("/daily.css",asset), web.get("/daily.js",asset),
                    web.get("/api/day",daily), web.get("/api/status",status),
                    web.get("/api/backup",backup), web.post("/api/record",record),
                    web.post("/api/restore",restore)])
    return app


def main():
    os.umask(0o077)
    archive = Archive()
    try:
        status = archive.status()
    except (OSError, sqlite3.Error, ValueError):
        raise SystemExit("尚无可读的 6C 行情。请确认首次冷备与本机复盘发布已经完成。")
    web.run_app(make_app(archive),host=HOST,port=PORT,access_log=None,
                print=lambda _: print(f"本机日复盘已就绪，请打开 {ORIGIN}/\n"
                                      f"启动时最新北京日 {status['latest']}，新数据无需重启。"
                                      "按 Ctrl+C 仅停止本窗口的复盘服务。"))


if __name__ == "__main__":
    main()
