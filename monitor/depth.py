"""USD-M local depth. Known bounds never grow from isolated remote updates."""
import gzip
import hashlib
import json
from decimal import Decimal
from .feed import amount, SYMBOL
from .storage import encode


class Gap(ValueError):
    pass


def level(raw):
    """Keep malformed or unrepresentable book levels off the shared recording loop."""
    try:
        value = amount(raw)
    except (ValueError, ArithmeticError, TypeError):
        raise Gap("invalid_level") from None
    if (value > Decimal("1e14") or len(value.as_tuple().digits) > 32
            or abs(value.as_tuple().exponent) > 18):
        raise Gap("invalid_level")
    return value


class Book:
    def __init__(self,snapshot,generation):
        self.generation=generation
        self.last=int(snapshot["lastUpdateId"])
        self.bids={}
        self.asks={}
        self.synced=False
        self.received=self.exchange=0
        self.last_digest=None
        self._set(self.bids,snapshot["bids"])
        self._set(self.asks,snapshot["asks"])
        if not self.bids or not self.asks:
            raise Gap("empty")
        self.bottom=min(self.bids)
        self.top=max(self.asks)
        self._check()

    def _set(self,side,rows,bounded=False):
        for p,q in rows:
            p,q=level(p),level(q)
            if bounded and not self.bottom<=p<=self.top:
                if q and ((side is self.bids and p>self.top) or
                          (side is self.asks and p<self.bottom)):
                    raise Gap("crossed_boundary")
                continue
            if not p:
                raise Gap("price_zero")
            if q:
                side[p]=q
            else:
                side.pop(p,None)

    def _check(self):
        if not self.bids or not self.asks or max(self.bids)>=min(self.asks):
            raise Gap("crossed_or_empty")
        if max(self.bids)<self.bottom or min(self.asks)>self.top:
            raise Gap("unknown_best")

    def apply(self,e,received):
        try:
            return self._apply(e, received)
        except (ValueError, KeyError, TypeError, ArithmeticError):
            self.synced=False
            raise

    def _apply(self,e,received):
        if e.get("e")!="depthUpdate" or e.get("s")!=SYMBOL:
            raise Gap("symbol")
        lo,hi=int(e["U"]),int(e["u"])
        if lo>hi:
            raise Gap("inverted_sequence")
        digest=hashlib.sha256(json.dumps(e, sort_keys=True, separators=(",",":"),
                                          allow_nan=False).encode()).hexdigest()
        if self.synced:
            if not 0<=received-self.received<=2000:
                raise Gap("depth_timeout")
            if hi==self.last:
                if digest!=self.last_digest:
                    raise Gap("conflicting_update")
                return False
            if hi<self.last or int(e["pu"])!=self.last:
                raise Gap("discontinuous")
        else:
            if hi<self.last:
                return False
            if not lo<=self.last<=hi:
                raise Gap("bad_bridge")
        # Incremental messages include isolated prices far outside the snapshot.
        # They cannot extend the known interval. Retain only the continuous part.
        self._set(self.bids,e["b"],bounded=True)
        self._set(self.asks,e["a"],bounded=True)
        self._check()
        self.last=hi
        self.last_digest=digest
        self.received=received
        self.exchange=int(e["E"])
        self.synced=True
        return True

    def margin_bp(self):
        mid=(max(self.bids)+min(self.asks))/2
        return min(mid-self.bottom,self.top-mid)*10000/mid

    def snapshot(self):
        return {"lastUpdateId":self.last, "bottom":str(self.bottom),"top":str(self.top),
                "bids":[[str(k),str(v)] for k,v in self.bids.items()],
                "asks":[[str(k),str(v)] for k,v in self.asks.items()],
                "generation":self.generation, "exchange":self.exchange, "received":self.received,
                "synced":self.synced, "last_digest":self.last_digest}

    @classmethod
    def restore(cls,d):
        b=cls(d,d["generation"])
        b.bottom,b.top=level(d["bottom"]),level(d["top"])
        if not 0<b.bottom<=min(b.bids)<max(b.asks)<=b.top:
            raise Gap("invalid_bounds")
        b.last_digest=d.get("last_digest")  # Legacy checkpoints carry no duplicate proof.
        b.exchange,b.received,b.synced=d["exchange"],d["received"],d["synced"]
        return b

    def summary(self,at):
        if not self.synced or not 0<=at-self.received<=2000 or not -1000<=at-self.exchange<=2000:
            return {"reason":"stale"}
        bid,ask=max(self.bids),min(self.asks)
        mid=(bid+ask)/2
        low=(mid-self.bottom)*10000/mid
        high=(self.top-mid)*10000/mid
        out={"bid":str(bid),"ask":str(ask),"mid":str(mid),"spread":str(ask-bid),
             "coverage":[float(low),float(high)],"u":self.last,"generation":self.generation,
             "exchange":self.exchange,"received":self.received}
        for bp in (5,10,20):
            if min(low,high)<bp:
                continue
            d=mid*bp/10000
            bv=sum((p*q for p,q in self.bids.items() if p>=mid-d),Decimal(0))
            av=sum((p*q for p,q in self.asks.items() if p<=mid+d),Decimal(0))
            out["bid"+str(bp)]=float(bv)
            out["ask"+str(bp)]=float(av)
            if bv+av:
                out["i"+str(bp)]=float((bv-av)/(bv+av))
        if "i10" not in out:
            out["reason"]="coverage"
        return out


def refreshed(current, snapshot, events):
    """Prove the new checkpoint belongs to the still-unbroken socket sequence."""
    if not current.synced or current.margin_bp() < 10:
        raise Gap("refresh_coverage")
    if int(snapshot["lastUpdateId"]) > current.last:
        return None  # The stream has not reached the new snapshot yet.
    fresh = Book(snapshot, current.generation)
    for ts, event in events:
        fresh.apply(event, ts)
    if not fresh.synced or (fresh.last, fresh.received, fresh.exchange) != (
            current.last, current.received, current.exchange):
        raise Gap("refresh_sequence")
    if fresh.margin_bp() < 10:
        raise Gap("refresh_coverage")
    bottom, top = max(current.bottom, fresh.bottom), min(current.top, fresh.top)
    if (max(current.bids), min(current.asks)) != (max(fresh.bids), min(fresh.asks)):
        raise Gap("refresh_mismatch")
    def overlap(side):
        return {p: q for p, q in side.items() if bottom <= p <= top}
    if (overlap(current.bids) != overlap(fresh.bids)
            or overlap(current.asks) != overlap(fresh.asks)):
        raise Gap("refresh_mismatch")
    return fresh if fresh.margin_bp() > current.margin_bp() else current


class Archive:
    """One gzip stream per hour or generation, starting with a replayable checkpoint."""
    def __init__(self,db,max_bytes=3*1024**3):
        self.db=db
        self.dir=db.directory/"depth"
        self.dir.mkdir(exist_ok=True)
        self.written=sum(x.stat().st_size for x in self.dir.glob("*.gz"))
        self.cap=max_bytes
        self.fp=None
        self.hour=None
        self.path=None
        self.full=False
        self.seq=0

    def _line(self,value):
        self.fp.write((encode(value)+"\n").encode())

    def ingest(self,b,e,t):
        rotate=self.fp is None or self.hour!=t//3600000
        before=b.snapshot() if (rotate and not self.full) else None
        if not b.apply(e,t):
            return False
        if self.full:
            return True
        if rotate:
            self.close()
            if self.written>=self.cap:
                self.limit()
                return True
            self.hour=t//3600000
            self.path=self.dir/f"{t}-{b.generation}.ndjson.gz"
            self.fp=gzip.open(self.path,"xb",compresslevel=2)
            self.seq=0
            self._line({"schema":1,"checkpoint":before})
        self.seq+=1
        self._line([self.seq,t,e])
        if self.seq%20==0:
            self.fp.flush()
            if self.written+self.path.stat().st_size>=self.cap:
                self.close()
                self.limit()
        return True

    def limit(self):
        self.full=True
        self.db.issue("archive","raw_capacity")
        self.db.put_status("archive",{"state":"full","bytes":self.written})

    def close(self):
        if self.fp:
            self.fp.close()
            self.fp=None
            n=self.path.stat().st_size
            self.written+=n
            with self.path.open("rb") as f:
                sha=hashlib.file_digest(f,"sha256").hexdigest()
            with self.db.conn:
                self.db.conn.execute("INSERT INTO files VALUES(?,?,?)",(self.path.name,n,sha))


def replay(path):
    with gzip.open(path,"rt") as f:
        header=json.loads(next(f))
        b=Book.restore(header["checkpoint"])
        count=0
        for count,line in enumerate(f,1):
            seq,t,e=json.loads(line)
            if seq!=count or not b.apply(e,t):
                raise Gap("bad_archive")
    return count,b
