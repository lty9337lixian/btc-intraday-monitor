"""Read-only loopback view. Historical and live databases cannot be mixed."""
from aiohttp import web
import argparse
import asyncio
import json
import hashlib
from pathlib import Path
from .feed import STEP,closed_horizon,now_ms
from .storage import DATA,DB
from .rules import VERSION, GRACE
from .trends import WINDOWS, render
from .flows import add_routes
from .heatmap import Heatmap
from . import detail_api, review_api

INDEX=Path(__file__).with_name("static")/"index.html"


def recent_inputs(db, t, now, original):
    """Only control the live banner. Never mutate the observed event or cooldown."""
    current=[]
    for market in ("perp","spot"):
        _,refs=db.visible(market,t-2*STEP,t,now)
        current.append([refs.get(t-i*STEP) for i in (2,1,0)])
    if (not isinstance(original,list) or len(original)!=2
            or any(not isinstance(x,list) or len(x)!=3 or
                   any(type(k) is not int for k in x) for x in original)
            or any(None in ids for ids in current)):
        return "unknown"
    return "same" if current==original else "revised"


def snapshot(db,now):
    statuses=db.status()
    run=statuses.get("run",{})
    in_budget=(run.get("continuous") is True and run.get("end") is None) or now<(run.get("end") or 0)
    running=run.get("state")=="active" and 0<=now-run.get("at",0)<12000 and in_budget
    def price(name,ttl):
        v=statuses.get(name,{})
        if not running or v.get("state")!="ok" or not -1000<=now-v.get("event",0)<=ttl:
            return None
        return v
    clock_ok=running and closed_horizon(statuses,now) is not None
    sec=db.conn.execute("SELECT t,body FROM seconds ORDER BY t DESC LIMIT 1").fetchone()
    book=None
    if sec and clock_ok:
        v=json.loads(sec[1])
        if (0<=now-v.get("received",0)<2000 and v.get("generation")==statuses.get("book",{}).get("generation") and -1000<=now-v.get("exchange",0)<2000
                and statuses.get("book",{}).get("state")=="ok"):
            book=v
    points={t:json.loads(b) for t,b in db.conn.execute(
        "SELECT t,body FROM seconds WHERE t>=? AND ok=1 ORDER BY t",(now-62000,))}
    end=now//1000*1000
    trend=[points.get(t,{}) for t in range(end-60000,end,1000)]
    continuous=book is not None and all(x.get("generation")==book["generation"] for x in trend)
    series=[x.get("i10") for x in trend] if book else []
    avg=sum(series)/60 if continuous and None not in series else None
    rows=[]
    for t,k,b,label,expiry in db.conn.execute("""
        SELECT d.t,d.result,d.body,l.body,o.expiry FROM decisions d
        LEFT JOIN labels l USING(version,t) LEFT JOIN outbox o USING(version,t)
        WHERE d.version=? ORDER BY d.t DESC LIMIT 80""",(VERSION,)):
        d=json.loads(b)
        live=bool(k=="opp" and expiry and t+GRACE<=d.get("written",t+GRACE)<=now<expiry)
        if live:
            d["recent_input_status"]=recent_inputs(db,t,now,d.get("recent_ids"))
        d.update(t=t,result=k,label=json.loads(label) if label else None,
                 active=bool(live and d["recent_input_status"]=="same" and clock_ok
                             and price("spot",13000) and price("perp",13000)))
        rows.append(d)
    hist=db.conn.execute("""SELECT count(*),sum(result='opp'),sum(result='gap') FROM decisions
                             WHERE version=?""",(VERSION,)).fetchone()
    issues=db.conn.execute("SELECT stamp,source,reason FROM issues ORDER BY id DESC LIMIT 6").fetchall()
    return {"now":now,"running":running,"clock":clock_ok,"run":run,"book":book,"avg":avg,"series":series,
            "perp":price("perp",13000),"spot":price("spot",13000),"oi":price("oi",120000),
            "mark":price("mark",10000),"rows":rows,"counts":[x or 0 for x in hist],
            "archive":statuses.get("archive"),"issues":issues,"version":VERSION,
            "primed":all(statuses.get(k,{}).get("state")=="ok" for k in ("perp_rest","spot_rest"))}


def make_app(path,port,heatmap=None,*,historical=False):
    @web.middleware
    async def local(request,handler):
        if request.host not in {f"127.0.0.1:{port}",f"localhost:{port}"}:
            raise web.HTTPForbidden()
        r=await handler(request)
        if request.path in ("/", "/api/state", "/api/review", "/api/review/detail", "/api/review/archive"):
            r.enable_compression()
            r.headers["Vary"] = "Accept-Encoding"
        r.headers.update({"Cache-Control":"no-store","X-Content-Type-Options":"nosniff",
                          "Content-Security-Policy":"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"})
        return r
    app=web.Application(middlewares=[local])
    async def home(request):
        return web.Response(text=INDEX.read_text(),content_type="text/html")
    async def api(request):
        if not (path/"record.sqlite").exists():
            raise web.HTTPServiceUnavailable(text="waiting")
        db=DB(path,True)
        try:
            db.conn.execute("BEGIN")
            data=snapshot(db,now_ms())
            data["mode"]=path.name
            if request.query.get("view") == "chart":
                # Re-send the ledger on any change, including late outcomes and alert expiry.
                digest = hashlib.blake2s(json.dumps(data["rows"], sort_keys=True).encode(),
                                         digest_size=16).hexdigest()
                data["ledger_id"] = digest
                if request.query.get("known") == digest:
                    del data["rows"]
            return web.json_response(data)
        finally:
            db.close()
    # Isolate longer history queries and compression from the depth socket.
    history_lock = asyncio.Lock()
    cache = {}
    async def history(request):
        raw = request.query.get("hours", "24")
        if raw not in {str(n) for n in WINDOWS}:
            raise web.HTTPBadRequest(text="invalid hours")
        if not (path/"record.sqlite").exists():
            raise web.HTTPServiceUnavailable(text="waiting")
        compressed = "gzip" in request.headers.get("Accept-Encoding", "")
        key = (int(raw), compressed, request.query.get("view") == "chart")
        async with history_lock:
            stamp, body = cache.get(key, (0, None))
            if body is None or not 0 <= now_ms()-stamp < 15000:
                body = await asyncio.to_thread(render, path, *key)
                cache[key] = (now_ms(), body)
        headers = {"Vary": "Accept-Encoding"}
        if compressed:
            headers["Content-Encoding"] = "gzip"
        return web.Response(body=body, content_type="application/json", headers=headers)
    add_routes(app, path)
    review_api.install(app, path)
    heatmap = heatmap or Heatmap(path)
    heatmap.install(app)
    detail_api.install(app,path,heatmap,historical=historical)
    app.router.add_get("/api/trends",history)
    app.router.add_get("/",home)
    app.router.add_get("/api/state",api)
    return app


async def serve(port,path,seconds):
    runner=web.AppRunner(make_app(path,port,historical=True))
    await runner.setup()
    try:
        await web.TCPSite(runner,"127.0.0.1",port).start()
        print(f"http://127.0.0.1:{port}/",flush=True)
        await asyncio.sleep(seconds)
    finally:
        await runner.cleanup()


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--port",type=int,default=8769)
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--seconds",type=int,default=86400)
    args=p.parse_args()
    try:
        asyncio.run(serve(args.port,DATA.parent/"smoke" if args.smoke else DATA,args.seconds))
    except KeyboardInterrupt:
        pass
