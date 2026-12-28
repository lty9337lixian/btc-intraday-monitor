"""Validate wire order and REST anchors. No claim about coverage between anchors or runs."""
from collections import deque
import json
import re

from ..depth import Book, level
from .guard import MiB, natural, require

WS = "wss://fstream.binance.com/public/ws/btcusdt@depth"
REST = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000"
FRAME = 512 * 1024
MAX_WAIT = 5000
DECIMAL = re.compile(r"[0-9]{1,15}(?:\.[0-9]{1,16})?")


def canonical(obj):
    return json.dumps(obj, ensure_ascii=True, allow_nan=False, sort_keys=True,
                      separators=(",", ":")).encode("ascii")


def parse(raw):
    def pairs(items):
        out = dict(items)
        require(len(out) == len(items), "duplicate_key")
        return out

    def invalid(_):
        raise ValueError("invalid_number")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid, parse_float=invalid)


def _market(raw, wall, snapshot):
    require(type(raw) is str and raw.isascii() and 0 < len(raw) <= FRAME, "frame_size")
    d = parse(raw)
    require(type(d) is dict and all(d.get(k, "BTCUSDT") == "BTCUSDT"
                                    for k in ("s", "ps", "symbol")), "wrong_market")
    require(natural(d.get("E")) and natural(d.get("T"))
            and wall - 2000 <= d["T"] <= d["E"] <= wall + 1000, "stale_event")
    common = {"s", "ps", "symbol", "E", "T", "st"}
    require("st" not in d or (type(d["st"]) is int and d["st"] == 1), "wrong_instrument")
    if snapshot:
        require(d.keys() <= common | {"lastUpdateId", "bids", "asks"}
                and natural(d.get("lastUpdateId")) and d["lastUpdateId"], "snapshot_identity")
        sides = ("bids", "asks")
    else:
        require(d.keys() <= common | {"e", "U", "u", "pu", "b", "a"}
                and d.get("e") == "depthUpdate" and d.get("s") == "BTCUSDT"
                and all(natural(d.get(k)) for k in ("U", "u", "pu"))
                and d["pu"] < d["U"] <= d["u"], "wrong_update")
        sides = ("b", "a")
    bid = ask = None
    for key in sides:
        rows = d.get(key)
        require(type(rows) is list and (1 <= len(rows) <= 1000 if snapshot
                                        else len(rows) <= 10000), "bad_levels")
        prices = set()
        last = None
        for row in rows:
            require(type(row) is list and len(row) == 2 and all(
                type(x) is str and DECIMAL.fullmatch(x) for x in row), "bad_level")
            p, q = map(level, row)
            require(p > 0 and p not in prices, "repeated_price")
            if snapshot:
                require(q > 0 and (last is None or (last > p if key == "bids" else last < p)),
                        "unsorted_snapshot")
            if q:
                if key == sides[0]:
                    bid = p if bid is None else max(bid, p)
                else:
                    ask = p if ask is None else min(ask, p)
            prices.add(p)
            last = p
    require(bid is None or ask is None or bid < ask, "crossed_levels")
    return d


class Sequence:
    """Bounded lookback for snapshot validation. Full raw messages stay in the archive."""

    def __init__(self, session):
        self.session = session
        self.recent = deque()
        self.buffered = self.bridges = self.seq = 0
        self.started = self.last = self.prev_ws = self.pending = self.anchor = None

    def _join(self, wall, event):
        book, _ = self.pending
        if event["u"] < book.last:
            return
        require(event["U"] <= book.last, "bad_bridge")
        if event["u"] == book.last:
            for side, key in ((book.bids, "b"), (book.asks, "a")):
                for p, q in event[key]:
                    px = level(p)
                    if book.bottom <= px <= book.top:
                        require(side.get(px, 0) == level(q), "snapshot_contradiction")
        require(book.apply(event, wall), "bad_bridge")
        self.pending = None
        self.bridges += 1

    def accept(self, kind, raw, wall, mono):
        require(kind in ("ws", "snapshot") and natural(wall) and 10**12 <= wall < 10**13
                and natural(mono), "bad_stamp")
        if self.started is None:
            require(kind == "ws", "socket_first")
            self.started = wall, mono
        if self.last:
            require(wall >= self.last[0] and mono >= self.last[1] and
                    abs(wall - self.started[0] - (mono - self.started[1])) <= 400,
                    "clock_jump")
        if self.prev_ws:
            require(max(mono - self.prev_ws[1], wall - self.prev_ws[0]) <= 2000,
                    "stream_timeout")
        if not self.bridges or self.pending:
            origin = self.pending[1] if self.pending else self.started[1]
            require(mono - origin <= MAX_WAIT, "anchor_timeout")
        d = _market(raw, wall, kind == "snapshot")
        if kind == "ws":
            duplicate = False
            if self.prev_ws:
                _, _, end, exchange, previous = self.prev_ws
                if d["u"] == end:
                    require(raw == previous, "conflicting_duplicate")
                    duplicate = True
                else:
                    require(d["pu"] == end and d["E"] >= exchange, "discontinuity")
            if not duplicate:
                if self.pending:
                    self._join(wall, d)
                self.prev_ws = wall, mono, d["u"], d["E"], raw
                self.recent.append((wall, raw))
                self.buffered += len(raw)
                while len(self.recent) > 32 or self.buffered > 2 * MiB:
                    self.buffered -= len(self.recent.popleft()[1])
        else:
            require(self.pending is None and (self.anchor is None or d["lastUpdateId"] > self.anchor),
                    "stale_anchor")
            self.anchor = d["lastUpdateId"]
            self.pending = Book(d, self.session), mono
            for stamp, text in self.recent:
                self._join(stamp, parse(text))
                if not self.pending:
                    break
        self.last = wall, mono
        self.seq += 1
        return self.seq
