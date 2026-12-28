import hashlib, json
from decimal import Decimal
SYMBOL = "BTCUSDT"

def amount(s):
    n = Decimal(str(s))
    if not n.is_finite() or n < 0:
        raise ValueError("invalid nonnegative decimal")
    return n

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


