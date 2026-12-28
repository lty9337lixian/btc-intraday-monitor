"""Read one frozen 5A minute. No timers, network requests, writes or decision-engine imports."""
from contextlib import closing
from decimal import Decimal, localcontext
import json
import math
import sqlite3
import threading
import time
import zlib

from .feed import STEP, floor_bar, now_ms
from .heatmap import HOUR, NAME, SLOT, WIDTH, read_segment
from .market import MINUTE
from .minute_review import GRACE, VERSION, facts
from .quality import reference, verify_minute
from .review_store import ReviewStore, publication
from .storage import DB, observed_number, restored_bar
from .tape import MARKETS, Tape, replay_block

DETAIL = "btc-review-5s-v1"
ERRORS = (OSError, sqlite3.Error, ValueError, TypeError, ArithmeticError, IndexError,
          KeyError, zlib.error, EOFError, AttributeError, RecursionError)


class Budget:
    """One shared deadline and byte limit for the two markets, or one archive read."""
    def __init__(self, seconds=3.0, size=16*1024**2, *, live_probe=None):
        self.live_probe = live_probe
        self.require_stopped = False
        self.stop = threading.Event()
        self.deadline = time.monotonic()+seconds
        self.remaining = size
        self.busy = False
        self.watcher = None
        self.poll_at = 0.0

    def pressure(self):
        if self.live_probe is not None and not self.busy:
            # The queue may fill while a slow bridge request still shows backlog=0
            # in SQLite. An absent recorder cannot certify safe replay either.
            self.busy = self.live_probe() is not False
        if self.watcher is not None and time.monotonic() >= self.poll_at and not self.busy:
            self.poll_at = time.monotonic()+.05
            try:
                now = now_ms()
                if self.require_stopped:
                    row = self.watcher.execute("SELECT body FROM status WHERE name='run'").fetchone()
                    if not row or json.loads(row[0]).get("state")!="stopped":
                        self.busy = True
                        return True
                rows = self.watcher.execute("SELECT stamp,body FROM status "
                    "WHERE name IN ('ticks_perp','ticks_spot')").fetchall()
                self.busy = any(-1000 <= now-t <= 15000 and json.loads(raw).get("backlog",0)>0
                                for t,raw in rows)
            except ERRORS:
                self.busy = True
        return self.busy

    def expired(self):
        return self.stop.is_set() or time.monotonic() >= self.deadline

    def spend(self, size=0):
        self.remaining -= size
        if self.expired() or self.remaining < 0 or self.pressure():
            raise TimeoutError("review limit")

    def wait(self, delay):
        # read_segment checks this between batches. Yield the GIL to the recorder.
        return self.expired() or self.pressure() or self.stop.wait(min(.001, delay))

    def limit(self, c):
        c.execute("PRAGMA busy_timeout=60")
        c.set_progress_handler(self.expired, 1000)
        c.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 512*1024)


def empty_bin(i):
    return dict(offset=i*5,count=0,buy=Decimal(0),sell=Decimal(0),
                buy_qty=Decimal(0),sell_qty=Decimal(0),first=None,last=None,largest=None)


class Segments:
    """Accumulate in one pass, discard all provisional numbers if either boundary fails."""
    def __init__(self, end, budget):
        self.end, self.budget = end, budget
        self.rows = [empty_bin(i) for i in range(12)]
        self.high = self.low = self.first = self.last = None

    def decode(self, block):
        self.budget.spend(len(block[5]))
        if not 1 <= block[4] <= 1000:
            raise ValueError("invalid block size")
        # The writer bounds each block to 1000 short, normalized rows.
        unpack = zlib.decompressobj()
        unpack.decompress(block[5], 256*1024)
        if not unpack.eof or unpack.unused_data:
            raise ValueError("oversized or truncated trade block")
        for row in replay_block(block):
            if self.end-MINUTE <= row[1] < self.end:
                self.add(row)
            yield row

    def add(self, row):
        ident, stamp, price, qty, _, maker, _ = row
        offset = stamp-(self.end-MINUTE)
        if (not 0 <= offset < MINUTE or type(stamp) is not int or type(ident) is not int
                or ident <= 0 or type(maker) is not bool):
            raise ValueError("bad fill")
        p, q = observed_number(price), observed_number(qty)
        if p is None or q is None or min(p,q) <= 0:
            raise ValueError("bad price or quantity")
        b = self.rows[offset//SLOT]
        side = "sell" if maker else "buy"
        value = p*q
        b["count"] += 1
        b[side] += value
        b[side+"_qty"] += q
        if self.first is None:
            self.first = self.high = self.low = p
        self.last, self.high, self.low = p, max(self.high,p), min(self.low,p)
        if b["first"] is None:
            b["first"] = price
        b["last"] = price
        if b["largest"] is None or value > b["largest"]["value"]:
            b["largest"] = dict(id=str(ident),at=stamp,price=price,qty=qty,side=side,value=value)

    def finish(self, raw):
        count = sum(b["count"] for b in self.rows)
        buy, sell, buys, sells = (sum(b[k] for b in self.rows)
                                  for k in ("buy","sell","buy_qty","sell_qty"))
        if (count,buy+sell,buy,buys+sells,buys) != reference(raw,self.end):
            raise ValueError("segment totals")
        if count and (self.first,self.high,self.low,self.last) != tuple(map(Decimal,raw[1:5])):
            raise ValueError("trade price mismatch")
        for b in self.rows:
            gross = b["buy"]+b["sell"]
            b["net"] = str(b["buy"]-b["sell"])
            b["bps"] = (float((Decimal(b["last"])/Decimal(b["first"])-1)*10000)
                        if b["count"] >= 2 else None)
            if b["largest"]:
                x = b["largest"]
                x.update(share=float(x["value"]/gross),value=str(x["value"]))
            for k in ("buy","sell","buy_qty","sell_qty"):
                b[k] = str(b[k])
        return self.rows


def market_detail(path, market, end, item, raw, budget):
    if item["grade"] != "verified":
        return dict(reason=item["reason"],bins=None)
    try:
        budget.spend()
        if raw is None:
            return dict(reason="proof", bins=None)
        bins = Segments(end,budget)
        with closing(Tape(path,True)) as tape, localcontext() as ctx:
            budget.limit(tape.conn)
            ctx.prec = 90
            proof = verify_minute(tape,market,end,item["received"],raw,
                                  evidence=True,decoder=bins.decode,
                                  published=item["check"].get("tape_v1"),
                                  exclusions=item["check"].get("exclusions_v1"))
            if not proof or proof["state"] != "matched" or proof != item["check"]:
                return dict(reason="proof",bins=None)
            rows = bins.finish(raw)
        budget.spend()
        return dict(reason=None,bins=rows,
                    publication="post_commit_v1" if "tape_v1" in proof else "legacy")
    except TimeoutError:
        return dict(reason="busy" if budget.busy else "limit", bins=None)
    except ERRORS:
        return dict(reason="limit" if budget.expired() else "unreadable", bins=None)


def strongest(rows):
    # No directional peak exists when all nonempty intervals cancel exactly.
    candidates = (i for i,b in enumerate(rows or ()) if b["count"] and Decimal(b["net"]))
    return max(candidates,key=lambda i:Decimal(rows[i]["net"]).copy_abs(),default=None)


def snapshot(path, end, at, budget):
    """Copy the selected minute and its latest confirmed references before opening the tape."""
    if end % MINUTE or end < MINUTE or end+GRACE > at:
        raise ValueError("invalid time")
    with closing(ReviewStore(path,readonly=True)) as store:
        c = store.c
        budget.limit(c)
        with publication(path):
            c.execute("BEGIN")
            row = c.execute("SELECT body,fence,visible,run,generated FROM cards "
                            "WHERE version=? AND end=? AND visible<=?",(VERSION,end,at)).fetchone()
        if not row:
            return None
        body, fence, shown, run, generated = row
        card, fence = json.loads(body), json.loads(fence)
        if (card["version"] != VERSION or card["end"] != end or card["run"] != run
                or card["cutoff"] != end+GRACE or card["generated"] != generated
                or not end+GRACE <= generated <= shown):
            raise ValueError("invalid review timestamp")
        raw = {}
        valid = not fence.get("reason") and end+GRACE <= fence.get("at",0) <= generated <= end+GRACE+2000
        for m, item in card["markets"].items():
            if valid and item["grade"] == "verified":
                try:
                    bar, fault = store._latest(run,m+"_bar",end,fence)
                    check, lost = store._latest(run,m+"_check",end,fence)
                    if not fault and not lost and facts(m,end,bar,check) == item:
                        raw[m] = bar["raw"]
                except ERRORS:
                    pass
        return (card, shown, (fence.get("depth") or {}) if valid else {}, raw,
                fence.get("context_v1") if valid else None)


def usable(t, sample, marker, cutoff):
    """One exact sample only. A late, stale or one-sided record is not a neutral book."""
    try:
        ts,ready,gen,update = marker
        b, a, i = (sample[k] for k in ("bid10","ask10","i10"))
        coverage = sample["coverage"]
        return (type(ts) is type(ready) is type(update) is int and update>0
                and isinstance(gen,str) and bool(gen) and len(coverage)==2
                and all(type(x) in (int,float) and math.isfinite(x) for x in (b,a,i,*coverage))
                and min(coverage)>=10 and min(a,b)>=0 and 0 < a+b < math.inf
                and abs(i)<=1 and math.isclose(i,(b-a)/(b+a),abs_tol=1e-12)
                and (sample["sampled"],sample["generation"],sample["u"])==(ts,gen,update)
                and t <= ts < t+1000 and ts <= ready <= cutoff
                and 0 <= ts-sample["received"] <= 2000 and -1000 <= ts-sample["exchange"] <= 2000)
    except ERRORS:
        return False


def samples(db, end, markers):
    rows = db.conn.execute("SELECT t,body FROM seconds WHERE t>=? AND t<? AND ok=1",
                           (end-MINUTE,end)).fetchall()
    result = {}
    for t, raw in rows:
        if t%1000:
            continue
        try:
            item = json.loads(raw)
            if usable(t,item,markers.get(str(t)),end+GRACE):
                result[t] = item
        except ERRORS:
            continue
    return result


def continuous(rows):
    return (all(rows) and len({r["generation"] for r in rows})==1 and
            all(a["u"]<=b["u"] for a,b in zip(rows,rows[1:])))


def summarize(samples_by_t, end):
    def metrics(rows):
        n = sum(x is not None for x in rows)
        if not continuous(rows):
            return dict(n=n,mean=None,reason="missing" if n<len(rows) else "reset")
        return dict(n=n,mean=math.fsum(x["i10"] for x in rows)/n,reason=None)

    rows = [samples_by_t.get(t) for t in range(end-MINUTE,end,1000)]
    data = metrics(rows)
    good = data["mean"] is not None
    data.update(first10=metrics(rows[:10])["mean"] if good else None,
                last10=metrics(rows[-10:])["mean"] if good else None,
                bins=[metrics(rows[i:i+5]) for i in range(0,60,5)])
    return data


def background(db, end, bounds=None, *, retrospective=None):
    """Only IDs proven committed by the cutoff. Legacy data require explicit later mode."""
    cutoff = end+GRACE

    def upper(table):
        if retrospective is not None:
            return 2**63-1, retrospective
        marker = bounds.get(table) if isinstance(bounds,dict) else None
        if (not isinstance(marker,(list,tuple)) or len(marker)!=2 or
                any(type(v) is not int or v<0 for v in marker) or marker[1]>cutoff):
            return -1,0
        return marker

    bar_id,bar_at = upper("bars")
    market_id,market_at = upper("market")
    if bar_id<0 and market_id<0:
        return None

    def values(kind,lo,hi):
        records = db.conn.execute(
            "SELECT t,value FROM market WHERE kind=? AND t BETWEEN ? AND ? AND id<=? "
            "AND received<=ready AND ready<=? ORDER BY t,id",(kind,lo,hi,market_id,market_at))
        return {t:observed_number(v) for t,v in records}

    edge = floor_bar(end)
    start = edge-12*STEP
    ticks = list(range(start,edge+1,STEP))
    markets = {}
    for market in MARKETS:
        rows = db.conn.execute(
            "SELECT t,o,c,volume,quote,buy FROM bars WHERE market=? AND t BETWEEN ? AND ? "
            "AND id<=? AND received<=ready AND ready<=? ORDER BY t,id",
            (market,start-2*STEP,edge,bar_id,bar_at))
        bars = {r[0]:restored_bar(r) for r in rows}
        series = []
        for t in ticks:
            line = {}
            for n in (1,3):
                part = [bars.get(t-i*STEP) for i in range(n)]
                if all(part):
                    net = sum(2*b.buy-b.quote for b in part)
                    line[str(n*5)] = dict(net=str(net),close=str(part[0].c),
                        bps=float((part[0].c/part[-1].o-1)*10000))
                else:
                    line[str(n*5)] = None
            series.append(line)
        markets[market] = series

    oi = values("oi_5m",start,edge)
    points = []
    for j,t in enumerate(ticks):
        row = dict(t=t, **{m:markets[m][j] for m in MARKETS})
        s,p = row["spot"]["5"],row["perp"]["5"]
        diff = Decimal(p["close"])-Decimal(s["close"]) if s and p else None
        qty = oi.get(t)
        row.update(basis=str(diff) if diff is not None else None,
                   oi=str(qty) if qty is not None and qty>0 else None)
        points.append(row)

    def rates(kind, lo, hi):
        result = []
        for t,v in values(kind,lo,hi).items():
            result.append([t,str(v) if v is not None and abs(v)<=1 else None])
        return result
    # A historical payment is labeled with its own time. Never forward-fill a missing minute.
    return dict(points=points,observed=rates("funding_live",end-HOUR,end-1),
                settled=rates("funding_settled",end-24*HOUR,end),
                basis="later" if retrospective is not None else "frozen",
                confirmed=None if retrospective is not None else bounds)


def heat_targets(db, path, end, by_t):
    # The heatmap's t column is sampled at t, after checking [t-4s, t].
    # For :00 the four preceding samples need their own publication markers.
    previous = {}
    try:
        with closing(ReviewStore(path,readonly=True)) as store:
            r = store.c.execute("SELECT fence,generated,visible FROM cards WHERE version=? AND end=? AND visible<=?",
                                (VERSION,end-MINUTE,end+GRACE)).fetchone()
            if r:
                f = json.loads(r[0])
                cutoff = end-MINUTE+GRACE
                if (not f.get("reason") and cutoff<=f.get("at",0)<=r[1]<=cutoff+2000
                        and r[1]<=r[2]):
                    previous = samples(db,end-MINUTE,f["depth"])
    except ERRORS:
        pass
    all_seconds = {**previous,**by_t}
    wanted = {}
    for t in range(end-MINUTE,end,SLOT):
        if continuous([all_seconds.get(s) for s in range(t-4000,t+1,1000)]):
            wanted[t] = by_t[t]
    return wanted


def matching(frames, targets, end):
    output = []
    for t in range(end-MINUTE,end,SLOT):
        sample, f = targets.get(t),frames.get(t)
        if not (sample and f and (f["at"],f["gen"],f["u"]) ==
                (sample["sampled"],sample["generation"],sample["u"])):
            f = None
        output.append(f)
    return output


def archived_frames(path, db, end, targets, budget):
    """Post-event view only. Date and generation bound the indexed list of sealed files."""
    if not targets:
        return {}, "samples"
    files = db.conn.execute("SELECT name,length,sha256 FROM files WHERE name>=? AND name<? "
                            "ORDER BY name DESC LIMIT 129",(str(end-MINUTE-HOUR),str(end+SLOT))).fetchall()
    if len(files)>128:
        return {}, "limit"
    wanted = {(s["generation"],s["u"]):s for s in targets.values()}
    generations = {g for g,_ in wanted}
    frames, failure = {}, None
    for info in files:
        match = NAME.fullmatch(info[0])
        if not match or match[2] not in generations:
            continue
        try:
            budget.spend(info[1])
            rows = read_segment(path,info,wanted,budget)
            budget.spend()
            frames.update(rows)
        except (InterruptedError, TimeoutError):
            return ({}, "busy") if budget.busy else (frames, "limit")
        except ERRORS:
            failure = "corrupt"
    if not targets.keys() <= frames.keys():
        failure = failure or "unsealed"
    return frames, failure


def read_detail(path, end, at, budget=None, frames=None, *, archive=False):
    budget = budget or Budget()
    with closing(sqlite3.connect((path/"record.sqlite").resolve().as_uri()+"?mode=ro",
                                  uri=True,timeout=.05)) as watch:
        budget.watcher = watch
        try:
            return _read(path,end,at,budget,frames,archive)
        finally:
            budget.watcher = None


def _read(path,end,at,budget,frames,archive):
    saved = snapshot(path,end,at,budget)
    if saved is None:
        return None
    card, shown, markers, raw, bounds = saved
    result = dict(version=DETAIL,card_version=VERSION,end=end,cutoff=end+GRACE,visible=shown,
                  mode="archive" if archive else "frozen",width=WIDTH)
    valid, targets, context = {}, {}, None
    error = None
    try:
        with closing(DB(path,True)) as db:
            budget.limit(db.conn)
            valid = samples(db,end,markers)
            targets = heat_targets(db,path,end,valid)
            if archive:
                context = background(db,end,retrospective=at)
                frames, error = archived_frames(path,db,end,targets,budget)
            else:
                context = background(db,end,bounds)
    except ERRORS:
        error = "limit" if budget.expired() else "unreadable"
    result.update(frames=matching(frames or {},targets,end),heat_error=error)
    if archive:
        return dict(result,context=context,read_at=at)
    markets = {m:market_detail(path,m,end,card["markets"][m],raw.get(m),budget)
               for m in ("perp","spot")}
    return dict(result,markets=markets,peak=strongest(markets["perp"]["bins"]),
                book=summarize(valid,end),context=context)
