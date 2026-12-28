"""Bounded local adaptive run on an independent public stream. No collector hook."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import resource
import time

from monitor.offline_archive import home,require
from monitor.feed import Public, SYMBOL
from monitor.peak_shadow import Shadow,Budget,valid_rest,TRACE
from .record_local import Log,clock,mono,read_public,single_attempt


async def run(log,seconds):
    require(12<=seconds<=180,"choose 12..180 seconds")
    cpu=time.process_time_ns()
    log.push("begin",version=TRACE,symbol=SYMBOL,mode="adaptive",seconds=seconds)
    async with asyncio.timeout(seconds+20), Public() as client:
        single_attempt(client)
        await clock(client,log)
        async with client.socket("book") as sock:
            first=await sock.receive_json(timeout=4)
            require(first.get("s")==SYMBOL,"market")
            init=[log.push("update",payload=first)]
            stop=init[0]["m"]+1000*seconds
            q=asyncio.Queue(32)
            budget=Budget()
            async def reader():
                while True:
                    ev=await sock.receive_json(timeout=3)
                    q.put_nowait((mono(),"update",ev))
            async def request(number,token,started):
                try:
                    sent=log.push("request",ticket=number)["m"]
                    if token is not None:
                        controller.dispatch(token,sent)
                    else:
                        require(0<=sent-init[0]["m"]<=100,"late bootstrap")
                finally:
                    started.set()
                async with asyncio.timeout(1.95):
                    payload=await read_public(client,"depth",symbol=SYMBOL,limit=1000)
                q.put_nowait((mono(),"response",payload))
            tasks=[asyncio.create_task(reader())]
            async def dispatch(number,token):
                started=asyncio.Event()
                worker=asyncio.create_task(request(number,token,started))
                tasks.append(worker)
                await started.wait()
                if worker.done():
                    worker.result()
            controller=None
            counter=0
            pending=None
            try:
                await dispatch(0,None)
                while mono()<stop:
                    for task in tasks:
                        if task.done():
                            task.result()
                    try:
                        rx,kind,payload=await asyncio.wait_for(q.get(),min(.5,max(.001,(stop-mono())/1000)))
                    except TimeoutError:
                        continue
                    require(0<=mono()-rx<100,"observer backlog")
                    if kind=="response":
                        r=log.push(kind,ticket=counter,payload=payload,rx=rx)
                        if controller is None:
                            b=valid_rest(payload,r["wall"],"a12ce3456789")
                            controller=Shadow(b,budget)
                            for x in init:
                                # No prefetched observation may initiate a new live request.
                                controller.push(x["wall"],x["m"],x["payload"],guard="bootstrap")
                        else:
                            controller.response(pending,payload,r["wall"],r["m"],rx=rx)
                            pending=None
                        continue
                    require(payload.get("s")==SYMBOL,"market")
                    r=log.push(kind,payload=payload,rx=rx)
                    if controller is None:
                        require(len(init)<64,"bootstrap overflow")
                        init.append(r)
                        continue
                    token=controller.push(r["wall"],r["m"],payload,guard="closing" if stop-r["m"]<=2500 else None)
                    if token:
                        require(pending is None and counter<3,"request overlap")
                        pending=token
                        counter+=1
                        await dispatch(counter,pending)
                require(controller and controller.control.synced and pending is None,"unfinished trace")
                for task in tasks:
                    if task.done():
                        task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
        await clock(client,log)
    log.push("end",cpu_ms=(time.process_time_ns()-cpu)//1_000_000,
             rss_native=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory",type=Path)
    p.add_argument("--seconds",type=int,default=135)
    args=p.parse_args()
    folder=home(args.directory)
    require(not folder.stat().st_mode & 0o077,"private trace folder only")
    with (folder/"depth.jsonl").open("xb") as fp:
        log=Log(fp)
        asyncio.run(run(log,args.seconds))
        fp.flush()
        os.fsync(fp.fileno())
    print(json.dumps(dict(sha256=log.hash.hexdigest(),size=log.size,records=log.lines)))
