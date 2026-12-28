"""Run a bounded, local-only recorder. No API account, messaging or order support."""
import argparse
from collections import deque
import asyncio
import fcntl
import os
import shutil
import signal
import time
import uuid

from .decision import compute_live, mature, resume
from .depth import Book, Archive, Gap, refreshed
from .feed import STEP, SYMBOL, Public, amount, closed_kline, closed_horizon, floor_bar, now_ms
from .rules import GRACE, VERSION
from .review_store import Review
from . import market, tape, quality
from .storage import DB, DATA


def refresh_due(book, age):
    return age > 60000 and book.margin_bp() < 12


class CoverageGuard:
    """Allow one early resync per monotonic minute after five consecutive bad seconds."""
    def __init__(self):
        self.last = self.generation = None
        self.streak = self.next_attempt = 0

    def observe(self, sec, sample):
        generation=sample.get("generation")
        if not generation or sample.get("reason")!="coverage":
            self.streak=0
        elif self.last==sec and generation==self.generation:
            return
        elif self.last==sec-1000 and generation==self.generation:
            self.streak+=1
        else:
            self.streak=1
        self.last,self.generation=sec,generation

    def due(self, book, ts, mono):
        if (self.streak<5 or mono<self.next_attempt or self.generation!=book.generation
                or not 0<=ts-self.last<2000 or book.margin_bp()>=10):
            return False
        self.streak=0
        self.next_attempt=mono+60
        return True


class Capture:
    def __init__(self,db,api,start,seconds,heatmap=None):
        self.heatmap=heatmap
        self.db,self.api,self.start=db,api,start
        self.initial_stop=self.stop_stamp()
        self.born_ns=time.monotonic_ns()
        self.deadline=self.born_ns/1e9+seconds if seconds is not None else None
        self.end=start+seconds*1000 if seconds is not None else None
        self.book=None
        self.raw=Archive(db, max_bytes=8*1024**3) if seconds is None else Archive(db)
        self.clock_ok_until=0
        self.clock_sample={}
        if isinstance(api,Public):
            api.candle_guard=self.check_closed
        self.last_warm={}
        self.stop=asyncio.Event()
        self.failures={}
        self.run_id=None
        self.review=Review(db.directory,start)
        db.track_context()
        self.review.context_bounds=db.context_bounds
        self.seconds=seconds
        self.coverage=CoverageGuard()
        # resume() can write missed decisions. Never do so before clock authentication.
        self.next_t,self.gate=floor_bar(start)+STEP,None

    def stop_stamp(self):
        try:
            info=(self.db.directory/"stop.request").stat()
        except FileNotFoundError:
            return None
        return info.st_dev,info.st_ino,info.st_mtime_ns,info.st_ctime_ns,info.st_size

    def trusted_start(self, stamp):
        """Project the first authenticated clock back by the actual process age."""
        if not self.clock_sample:
            return min(stamp,self.start)
        projected=stamp-max(0,time.monotonic_ns()-self.born_ns)//1_000_000
        if abs(projected-self.start)>400:
            if self.seconds is not None:
                self.end=projected+self.seconds*1000
            return projected
        return min(stamp,self.start)

    async def retry(self,key,fn,*args):
        while not self.stop.is_set():
            since=time.monotonic()
            try:
                await fn(*args)
                if not self.stop.is_set():
                    raise ConnectionError("unexpected exit")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc,OSError) and exc.errno in (28,30):
                    self.stop.set()
                    raise
                reason=type(exc).__name__
                if isinstance(exc,Gap):
                    reason+=":"+str(exc)
                if isinstance(exc,RuntimeError) and str(exc).startswith("HTTP "):
                    reason+=":"+str(exc)[:8]
                if key=="clock":
                    self.clock_ok_until=0
                self.db.issue(key,reason)
                self.db.put_status(key,{"state":"retry","reason":reason})
                # A scheduled re-centre is already limited to once a minute.
                # A real connection error still follows the normal retry backoff.
                if isinstance(exc,Gap) and str(exc) in ("refresh_coverage","sustained_coverage"):
                    self.failures[key]=0
                    continue
                self.failures[key]=1 if time.monotonic()-since>60 else self.failures.get(key,0)+1
                await asyncio.sleep(min(45,2**min(self.failures[key],6)))

    async def sync_clock(self):
        while True:
            start=now_ms()
            mono=time.monotonic_ns()
            response=await self.api.get("perp","time")
            end=now_ms()
            anchor=time.monotonic_ns()
            elapsed=(anchor-mono)//1_000_000
            offset=int(response["serverTime"])-(start+end)//2
            good=(abs(offset)<=1000 and 0<=end-start<=2000 and
                  0<=elapsed<=2000 and abs(elapsed-(end-start))<=100)
            self.clock_ok_until=end+150000 if good else 0
            self.clock_sample={"state":"ok" if good else "skew","start":self.start,
                               "offset":offset,"rtt":end-start,"mono_ns":anchor,"wall":end}
            self.db.put_status("clock",self.clock_sample)
            await asyncio.sleep(60 if good else 10)

    def clock_healthy(self,stamp):
        return (stamp<=self.clock_ok_until and
                closed_horizon({"clock":dict(self.clock_sample,at=self.clock_sample.get("wall",0)),
                                "run":{"start":self.start}},stamp) is not None)

    def minute_healthy(self, stamp):
        clock = dict(self.clock_sample, at=self.clock_sample.get("wall",0))
        return stamp<=self.clock_ok_until and quality.minute_horizon(
            {"clock":clock,"run":{"start":self.start}},stamp) is not None

    def check_minute_closed(self, end):
        horizon=quality.minute_horizon(self.db.status(),now_ms())
        if horizon is None or end>horizon:
            raise Gap("unconfirmed_close")

    def check_closed(self,end):
        horizon=closed_horizon(self.db.status(),now_ms())
        if horizon is None or end>horizon:
            raise Gap("unconfirmed_close")

    async def warmup(self,market):
        while True:
            horizon=closed_horizon(self.db.status(),now_ms())
            if horizon is None:
                await asyncio.sleep(1)
                continue
            end=floor_bar(horizon)
            # Fetch a little more than 30 days of non-overlapping cutoffs for F and RV.
            start=self.last_warm.get(market,end-(8670 if market=="perp" else 290)*STEP)
            start=min(start,end-4*STEP)
            self.check_closed(end)
            async for page in self.api.pages(market,start,end):
                received=now_ms()
                self.check_closed(end)
                if received<end+2500 or any(b.t>end for b in page):
                    raise Gap("unconfirmed_close")
                self.db.save_bars(market,page,"rest",received)
                self.last_warm[market]=page[-1].t
            self.db.put_status(market+"_rest",{"state":"ok","end":end})
            # Routine repairs always occur after the live decision deadline.
            await asyncio.sleep(max(1,(end+STEP+30000-now_ms())/1000))

    async def candles(self,market):
        async with self.api.socket(market) as sock:
            last=0
            while True:
                event=await sock.receive_json(timeout=18)
                received=now_ms()
                bar=closed_kline(event)
                if bar and self.clock_healthy(received):
                    if bar.t>received+1000:
                        raise Gap("future_kline")
                    self.db.save_bars(market,[bar],"ws",received,int(event["E"]))
                if bar or received-last>=2500:
                    fresh=-1000<=received-int(event["E"])<=10000
                    self.db.put_status(market,{"state":"ok" if fresh else "stale","event":event["E"],
                        "price":str(amount(event["k"]["c"])),"closing":int(event["k"]["T"])+1})
                    last=received

    async def reference(self):
        async with self.api.socket("mark") as sock:
            while True:
                d=await sock.receive_json(timeout=12)
                if d["s"]!=SYMBOL or d["e"]!="markPriceUpdate":
                    raise Gap("wrong_mark")
                self.db.put_status("mark",{"state":"ok","price":str(amount(d["p"])),
                    "index":str(amount(d["i"])) if d.get("i") is not None else None,
                    "rate":market.signed_rate(d["r"]) if d.get("r") not in (None, "") else None,"settlement":int(d["T"]),"event":d["E"]})

    async def interest(self):
        while True:
            d=await self.api.get("perp","openInterest")
            if d.get("symbol")!=SYMBOL:
                raise Gap("wrong_oi")
            self.db.put_status("oi",{"state":"ok","value":str(amount(d["openInterest"])),"event":int(d["time"])})
            await asyncio.sleep(60)

    async def depth(self):
        """Socket reader starts ahead of the snapshot. A bounded queue protects memory."""
        q=asyncio.Queue(256)
        generation=uuid.uuid4().hex[:12]
        async with self.api.socket("book") as sock:
            async def read():
                while True:
                    e=await sock.receive_json(timeout=4)
                    q.put_nowait((now_ms(),e))
            reader=asyncio.create_task(read())
            pending=None
            recent=deque(maxlen=64)
            refreshes=0
            try:
                snap=await self.api.get("perp","depth",limit=1000)
                b=Book(snap,generation)
                born=now_ms()
                old=0
                while True:
                    if reader.done():
                        reader.result()
                        raise Gap("reader_stopped")
                    wait=2.0 if not b.synced else max(.001,(b.received+2000-now_ms())/1000)
                    ts,e=await asyncio.wait_for(q.get(),timeout=wait)
                    # Skip buffered pre-snapshot events and exact duplicates.
                    if not b.synced and int(e["u"])<b.last:
                        continue
                    if not -1000<=now_ms()-int(e["E"])<=2000:
                        raise Gap("stale_depth")
                    if not self.raw.ingest(b,e,ts):
                        continue
                    if b.synced:
                        recent.append((ts,e))
                        if pending is not None:
                            if ts-requested>5000:
                                raise Gap("refresh_coverage")
                            if pending.done():
                                replacement=refreshed(b,pending.result(),recent)
                                if replacement is not None:
                                    if replacement is not b:
                                        self.raw.close()  # Next segment starts from the verified checkpoint.
                                        b=replacement
                                        refreshes+=1
                                    pending=None
                                    born=ts
                        self.book=b
                        if (pending is None and ts-born<=60000 and
                                self.coverage.due(b,ts,time.monotonic())):
                            # Do not stitch through a blind interval. The next reader
                            # opens a new socket with a new generation and checkpoint.
                            raise Gap("sustained_coverage")
                        if ts-old>=4000:
                            # A refresh uses the same live socket. Never stitch across a real gap.
                            if pending is None and refresh_due(b, ts-born):
                                if b.margin_bp()<10:
                                    raise Gap("refresh_coverage")
                                requested=ts
                                pending=asyncio.create_task(self.api.get("perp","depth",limit=1000))
                            self.db.put_status("book",{"state":"ok","generation":generation,
                                                       "u":b.last,"refreshes":refreshes})
                            old=ts
            finally:
                self.book=None
                tasks=[reader] if pending is None else [reader,pending]
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
                self.raw.close()

    async def sample(self):
        checked=None
        while True:
            ts=now_ms()
            healthy=self.clock_healthy(ts)
            self.db.sync_context(healthy)
            if not healthy:
                d={"reason":"clock"}
            else:
                d=self.book.summary(ts) if self.book else {"reason":"sync"}
            d["sampled"]=ts
            sec=ts//1000*1000
            if healthy and self.db.second(sec,d):
                self.review.second(sec,ts,now_ms(),d.get("generation"),d.get("u"))
            self.coverage.observe(sec,d)
            if self.heatmap is not None:
                self.heatmap.observe(self.book,d)
            mono=time.monotonic()
            if checked is None or mono-checked>=5:
                raw=self.raw
                n=raw.written+(raw.path.stat().st_size if raw.fp else 0)
                self.review.raw_bytes=n
                self.db.put_status("archive",{"state":"full" if raw.full else "ok","bytes":n,"cap":raw.cap})
                self.db.put_status("run",{"state":"active","start":self.start,"end":self.end,"next":self.next_t,"continuous":self.end is None})
                request=self.stop_stamp()
                if request is not None and request!=self.initial_stop:
                    self.db.issue("run","manual_stop")
                    self.stop.set()
                    return
                if self.deadline is not None and mono>=self.deadline:
                    self.stop.set()
                    return
                floor_gib=6 if self.end is None else 2
                if shutil.disk_usage(self.db.directory).free<floor_gib*1024**3:
                    self.db.issue("disk","low_space_stop")
                    self.stop.set()
                    return
                checked=mono
            await asyncio.sleep(min(1.1,max(.02,(ts//1000*1000+1100-now_ms())/1000)))

    async def decide(self):
        while True:
            stamp=now_ms()
            if not self.clock_healthy(stamp):
                await asyncio.sleep(.5)
                continue
            if self.gate is None:
                self.next_t,self.gate=resume(self.db,self.trusted_start(stamp))
                if stamp<self.next_t+GRACE:
                    mature(self.db,stamp)
            t=self.next_t
            if stamp<t+GRACE:
                await asyncio.sleep(min(1,(t+GRACE-stamp)/1000))
                continue
            stamp=now_ms()
            healthy=self.clock_healthy(stamp)
            if not healthy or stamp < t+GRACE:
                await asyncio.sleep(.1)
                continue
            if stamp<=t+GRACE+2000:
                fence=self.db.decision_fence(t,t+GRACE)
                f,s,q,d=await asyncio.to_thread(compute_live,self.db.directory,t,fence)
                stamp=now_ms()
                if stamp<t+GRACE or not self.clock_healthy(stamp):
                    # No mutation of the cooldown, outbox or label clock on a failed read.
                    await asyncio.sleep(.1)
                    continue
            if stamp>t+GRACE+2000:
                result=self.gate.unknown(t)
                d={"reason":"deadline_missed","cutoff":t+GRACE}
            else:
                result=self.gate.accept(t,f,s,q)
            d["written"]=stamp
            self.db.record(VERSION,t,result,self.gate.until,self.gate.segment,d,
                           d["written"]<t+STEP and self.clock_healthy(d["written"]))
            self.next_t+=STEP
            if self.clock_healthy(d["written"]):
                mature(self.db,d["written"])
            await asyncio.sleep(0)

    async def context(self):
        async with Public() as history_api:
            history_api.candle_guard=self.check_closed
            async with asyncio.TaskGroup() as group:
                for key in ("oi_5m", "basis_5m", "funding_settled"):
                    group.create_task(self.retry(key, market.history, self.db, history_api, key))

    async def run(self):
        with self.db.conn:
            self.run_id=self.db.conn.execute("INSERT INTO runs(started,budget) VALUES(?,?)",
                                             (self.start,self.seconds)).lastrowid
        self.db.put_status("clock",{"state":"waiting","start":self.start})
        self.db.put_status("run",{"state":"active","start":self.start,"end":self.end,
                                  "next":self.next_t,"continuous":self.end is None})
        jobs=[("context",self.context),("observations",market.observe,self.db),
              ("clock",self.sync_clock),("book",self.depth),("mark",self.reference),
              ("oi",self.interest),("spot",self.candles,"spot"),("perp",self.candles,"perp"),
              ("spot_rest",self.warmup,"spot"),("perp_rest",self.warmup,"perp")]
        jobs.append(("ticks",tape.streams,self.db,self.retry))
        jobs.extend(("minute_check_"+m,quality.monitor,self.db,m,self.check_minute_closed,self.review)
                    for m in tape.MARKETS)
        if self.end is None:
            from .daily import schedule
            jobs.append(("daily",schedule,self.db.directory))
        tasks=[asyncio.create_task(self.retry(*job)) for job in jobs]
        # Do not join analysis to the critical FIRST_COMPLETED group.
        review_task=None
        try:
            self.review.worker.start()
            review_task=asyncio.create_task(self.review.schedule(self))
        except RuntimeError:
            self.db.issue("review","worker_unavailable")
        tasks.extend([asyncio.create_task(fn()) for fn in (self.sample,self.decide,self.stop.wait)])
        try:
            done,_=await asyncio.wait(tasks,timeout=self.seconds,return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            self.stop.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            if review_task:
                review_task.cancel()
                await asyncio.gather(review_task,return_exceptions=True)
            await self.review.shutdown()
            self.raw.close()
            self.db.put_status("run",{"state":"stopped","start":self.start,"end":self.end,"continuous":self.end is None})
            with self.db.conn:
                self.db.conn.execute("UPDATE runs SET stopped=? WHERE id=?",(now_ms(),self.run_id))


async def record(directory,seconds,heatmap=None):
    directory.mkdir(mode=0o700,parents=True,exist_ok=True)
    with (directory/"capture.lock").open("a") as handle:
        try:
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("此数据库已有采集进程，跳过重复启动")
        db=DB(directory)
        try:
            async with Public() as api:
                app=Capture(db,api,now_ms(),seconds,heatmap)
                for sig in (signal.SIGINT,signal.SIGTERM):
                    asyncio.get_running_loop().add_signal_handler(sig,app.stop.set)
                print("BTCUSDT · public data only · seconds",seconds,flush=True)
                await app.run()
        finally:
            db.close()


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser()
    parser.add_argument("--seconds",type=int,default=86400)
    parser.add_argument("--smoke",action="store_true",help="isolate trial in runtime/smoke")
    args=parser.parse_args()
    if not 1<=args.seconds<=604800:
        parser.error("seconds must be 1..604800")
    asyncio.run(record(DATA.parent/"smoke" if args.smoke else DATA,args.seconds))


if __name__=="__main__":
    main()
