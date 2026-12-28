"""BTCUSDT closed-minute observations. No imports from the decision engine."""
from decimal import Decimal, localcontext

from .feed import SYMBOL
from .market import MINUTE
from .quality import reference
from .storage import observed_number
from .tape import MARKETS

VERSION = "btc-review-1m-v1"
GRACE = 15_000
WINDOW = 1440
MIN_HISTORY = 1426
CHANNELS = tuple(m+"_"+kind for m in MARKETS for kind in ("bar", "check"))


def candle(raw, market, end):
    """The caller pins the BTCUSDT endpoint. A malformed row invalidates only that minute."""
    if (market not in MARKETS or end % MINUTE or end < MINUTE or not isinstance(raw, list)
            or len(raw) != 12 or type(raw[0]) is not int or type(raw[6]) is not int
            or any(not isinstance(raw[i], str) or len(raw[i]) > 32
                   or not raw[i].isascii() or not all(p.isdecimal() for p in raw[i].split("."))
                   or raw[i].count(".") > 1 for i in (1,2,3,4,5,7,9,10))):
        raise ValueError("minute format")
    n, quote, buy, volume, taker = reference(raw, end)
    o, high, low, c = (observed_number(raw[i]) for i in (1,2,3,4))
    if (None in (o, high, low, c) or not 0 < low <= min(o,c) <= max(o,c) <= high
            or n > 2**53-1 or (n <= 1 and high != low)
            or (n == 1 and (buy not in (0, quote) or taker not in (0, volume)))):
        raise ValueError("minute prices")
    with localcontext() as ctx:
        ctx.prec = 80
        for amount, qty in ((quote,volume),(buy,taker),(quote-buy,volume-taker)):
            if bool(amount) != bool(qty) or not low*qty <= amount <= high*qty:
                raise ValueError("minute quantities")
        delta = 2*buy-quote
        change = (c/o-1)*10_000
        side = None if not n else sign(delta)
        return dict(count=n, open=str(o), close=str(c), quote=str(quote), buy=str(buy),
                    sell=str(quote-buy), net=str(delta), side=side,
                    share=float(delta/quote) if n else None,
                    bps=float(change) if n else None,
                    response=sign(change)*side if side is not None else None)


def sign(x):
    return int(x > 0) - int(x < 0)


def missing(reason):
    return dict(grade="unknown", reason=reason, side=None)


def facts(market, end, bar, check):
    """Both inputs must be fenced before calling. A check only certifies its own page."""
    if not bar:
        return missing("no_bar")
    source = dict(origin="binance_1m", received=bar["received"], ready=bar["ready"],
                  exchange_ms=end-1, batch=bar["seq"])
    try:
        f = candle(bar["raw"], market, end)
    except (ValueError, ArithmeticError, TypeError, IndexError):
        return {**missing("invalid_bar"), **source}
    f.update(source, grade="aggregate", reason="pending")
    if not check or check["parent"] != bar["seq"]:
        return f
    proof = check["result"]
    state = proof["state"]
    f.update(reason=state, check=proof, checked=check["ready"])
    if state == "matched":
        if (proof["end"] == end and proof["count"] == proof["expected"] == f["count"]
                and proof["skipped"] == 0 and len(proof["differences"]) == 5
                and all(observed_number(v) == 0 for v in proof["differences"])
                and proof["right"]-proof["left"] == f["count"]+1
                and proof["received_by"] == bar["received"]
                and proof["max_ready"] <= proof["received_by"] and proof["digest"]):
            f["grade"] = "verified"
        else:
            f["reason"] = "invalid"
    return f


def build(end, markets, history):
    """history only contains eligible, already frozen, previous market minutes."""
    spot, perp = markets["spot"], markets["perp"]
    s, p = spot["side"], perp["side"]
    compare = None if s is None or p is None else s*p
    previous = sorted(Decimal(net).copy_abs() for t,net in history
                      if end-WINDOW*MINUTE <= t < end)
    count = len(previous)
    threshold = previous[(99*count+99)//100-1] if count >= MIN_HISTORY else None
    if p is None:
        result = "empty" if perp.get("count") == 0 else "unknown"
    elif threshold is None:
        result = "warming"
    elif Decimal(perp["net"]).copy_abs() > threshold:
        result = "buy" if p > 0 else "sell"
    else:
        result = "normal"
    return dict(version=VERSION, symbol=SYMBOL, end=end, cutoff=end+GRACE, markets=markets,
                compare=compare, result=result, history=count, required=MIN_HISTORY,
                threshold=str(threshold) if threshold is not None else None)


def groups(rows):
    """Newest first. Only adjacent, same-side hits can share a display row."""
    result = []
    for row in rows:
        if row["result"] not in ("buy", "sell"):
            continue
        if (result and result[-1]["result"] == row["result"]
                and result[-1]["first"] == row["end"]+MINUTE):
            group = result[-1]
            group["first"] = row["end"]
            group["length"] += 1
        else:
            result.append(dict(row, first=row["end"], length=1))
    return result
