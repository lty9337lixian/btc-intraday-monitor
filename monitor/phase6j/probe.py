"""One foreground local trial. The server cannot access any path other than this page."""
import argparse
import asyncio
import ssl
import socket
import time
import aiohttp
from aiohttp import web
import certifi
from ..feed import proxy
from . import base as b,timing as t,panel
from .timing import ensure,now,N


async def server_time(client,ctx):
    a=now()
    value=None
    try:
        async with client.get(t.ORIGIN,ssl=ctx,proxy=proxy(),allow_redirects=False,
                              headers={"Cache-Control":"no-cache, no-store"},
                              timeout=aiohttp.ClientTimeout(total=3)) as response:
            raw=await response.content.read(1024)
            z=now()
            ensure(response.content.at_eof() and response.status==200 and len(raw)<1024
                   and "Age" not in response.headers and "Location" not in response.headers
                   and all("HIT" not in response.headers.get(k,"").upper() and
                           "STALE" not in response.headers.get(k,"").upper()
                           for k in ("X-Cache","CF-Cache-Status","Cache-Status","X-Proxy-Cache")),"time source")
            v=b.strict_json(raw)
            ensure(set(v)=={"serverTime"} and type(v["serverTime"]) is int and
                   t.elapsed(a,z)<=2500 and 0<=z[0]-a[0]<=2500 and
                   a[0]-750<=v["serverTime"]<=z[0]+750,"time interval")
            value=v["serverTime"]
    except (TimeoutError,aiohttp.ClientError,ValueError,KeyError,TypeError):
        z=now()
    return dict(begin=a,end=z,server_ms=value)


class Sample:
    def __init__(self):
        self.browser=None
        self.ready=asyncio.Event()
        self.data=dict(version="6J2-v1",protocol=t.PIN,attempt=now(),handshake=None,
                       pre=[],post=[],ticks=[],slots=[],invalid_acks=0,terminal=None,disorder=None)

    async def handler(self,request):
        if request.host!=self.host or request.query_string:
            raise web.HTTPNotFound()
        if request.path=="/":
            return web.Response(body=panel.HTML,content_type="text/html",charset="utf-8",
                headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer",
                         "Content-Security-Policy":"default-src 'none'; style-src 'unsafe-inline'; "
                         "script-src 'unsafe-inline'; frame-ancestors 'none'; connect-src ws://"+self.host})
        if request.path!="/measure" or self.browser is not None or request.headers.get("Origin")!="http://"+self.host:
            raise web.HTTPForbidden()
        ws=web.WebSocketResponse(max_msg_size=256,timeout=1,compress=False)
        self.browser=ws
        await ws.prepare(request)
        self.ready.set()
        async for msg in ws:
            at=now()
            try:
                ensure(msg.type==aiohttp.WSMsgType.TEXT,"receipt")
                ack=b.strict_json(msg.data)
                ensure(type(ack) is dict and set(ack)=={"index","kind"} and
                       type(ack["index"]) is int and 0<=ack["index"]<len(self.data["slots"]),"index")
                t.accept(self.data["slots"][ack["index"]],ack["kind"],at)
            except (ValueError,TypeError,IndexError,KeyError):
                self.data["invalid_acks"]+=1
        return ws

    async def finish(self,result):
        done=now()
        seq=len(self.data["slots"])
        item=dict(index=seq,check=result,done=done,sent=None,received=None,paint=None,human=None)
        self.data["slots"].append(item)
        if self.browser is not None and not self.browser.closed:
            item["sent"]=now()
            try:
                await asyncio.wait_for(self.browser.send_json(dict(index=seq)),.4)
            except (TimeoutError,ConnectionError,aiohttp.ClientError,RuntimeError):
                if item["received"] is None:
                    item["sent"]=None
        print("window",seq+1,result["status"],flush=True)

    async def tape(self,stream):
        data=self.data
        h=data["handshake"]=now()
        ticks=data["ticks"]
        while (i:=len(data["slots"]))<N:
            _,_,due=t.limits(h,i)
            wait=(due-time.monotonic_ns())/1e9
            if wait<=0:
                await self.finish(dict(status="timeout"))
                continue
            try:
                item=await asyncio.wait_for(stream.receive(),wait)
            except TimeoutError:
                continue
            arrived=now()
            if item.type!=aiohttp.WSMsgType.TEXT:
                return "disconnected"
            try:
                tick=t.parse(b.strict_json(item.data),arrived)
            except (ValueError,KeyError,TypeError):
                return "invalid"
            if not t.ordered(ticks,tick):
                data["disorder"]=tick
                return "out_of_order"
            if len(ticks)>=240000:
                return "budget"
            ticks.append(tick)
            while (i:=len(data["slots"]))<N:
                row=t.inspect(ticks,h,i)
                if row is None:
                    break
                await self.finish(row)
        return "finished"

    async def capture(self):
        ctx=ssl.create_default_context(cafile=certifi.where())
        async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar(),trust_env=False,
                    timeout=aiohttp.ClientTimeout(total=12,sock_connect=8)) as client:
            self.data["pre"]=[await server_time(client,ctx) for _ in range(2)]
            try:
                async with client.ws_connect(t.URL,ssl=ctx,proxy=proxy(),heartbeat=20,
                                             max_msg_size=8192,compress=0) as ws:
                    status=await self.tape(ws)
            except (TimeoutError,OSError,aiohttp.ClientError):
                status="disconnected"
            self.data["post"]=[await server_time(client,ctx) for _ in range(2)]
            return status

    async def run(self):
        app=web.Application(client_max_size=1024)
        app.router.add_get("/",self.handler)
        app.router.add_get("/measure",self.handler)
        runner=web.AppRunner(app,access_log=None,shutdown_timeout=1)
        await runner.setup()
        sock=socket.socket()
        sock.bind(("127.0.0.1",0))
        self.host="127.0.0.1:"+str(sock.getsockname()[1])
        await web.SockSite(runner,sock).start()
        print("http://"+self.host+"/",flush=True)
        try:
            await asyncio.wait_for(self.ready.wait(),90)
            status=await asyncio.wait_for(self.capture(),175)
        except TimeoutError:
            status="expired"
        except Exception:
            status="internal_error"
            raise
        finally:
            self.data["terminal"]=status
            while len(self.data["slots"])<N:
                await self.finish(dict(status=status))
            await asyncio.sleep(3.05)
            if self.browser is not None and not self.browser.closed:
                try:
                    await self.browser.send_json(dict(end=True))
                    await self.browser.close()
                except (OSError,RuntimeError,aiohttp.ClientError):
                    pass
            await runner.cleanup()
            self.data["stop"]=now()


async def once():
    t.guard()
    ensure(t.FOLDER.resolve()==t.FOLDER and not t.FOLDER.exists(),"trial already attempted")
    t.FOLDER.mkdir(mode=0o700)
    sample=Sample()
    b.deliver({t.FOLDER/"attempt.json":b.encoded(dict(version="6J2-v1",count=N,url=t.URL,
               protocol=t.PIN,created=sample.data["attempt"]))},True)
    try:
        await sample.run()
    finally:
        raw=b.encoded(sample.data)
        b.deliver({t.FOLDER/"sample.json":raw},True)
        print("terminal",sample.data["terminal"],len(sample.data["ticks"]),b.stamp(raw),flush=True)


if __name__=="__main__":
    q=argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--once",action="store_true",required=True)
    q.parse_args()
    asyncio.run(once())
