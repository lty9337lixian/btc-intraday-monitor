"""只读历史日视图。首封按可见时刻截断，事后公开线须显式请求。"""
from bisect import bisect_left, insort
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from hashlib import sha256
import json
from pathlib import Path

from .. import cohort_review, followup
from ..minute_review import GRACE, MIN_HISTORY, WINDOW, candle
from ..supply import HORIZONS
from ..supply_source import M, MARKETS

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "runtime/check_20261220"
PIN = "1c6541c6b8db29a0cc4fde85bfaa5805a4d4e3d505648c84ba47f8154b9eacdb"
PARTS = ("s1.gz", "day4.gz", "day5.gz", "day6.gz", "s3.gz")
PREFIX, START, STOP, ASOF = 1797219120000, 1797227520000, 1797752700000, 1797752880000
BJT = timezone(timedelta(hours=8))
DAY = 1440 * M
VERSION = "btc-bjt-review-v1"
EVENTS = ("buy", "sell")


def stamp(ms):
    return datetime.fromtimestamp(ms / 1000, BJT).date().isoformat()


DAYS = tuple(stamp(t) for t in range(START, STOP, DAY))
DEFAULT = "2026-12-16"


def bounds(day):
    if day not in DAYS:
        raise ValueError("日期超出封存样本")
    t = int(datetime.fromisoformat(day).replace(tzinfo=BJT).timestamp()) * 1000
    return t, max(START, t), min(STOP, t + DAY)


def pinned(path, expected):
    if path.resolve() != path or not path.is_file() or path.stat().st_size > 8 * 1024**2:
        raise ValueError("只接受本机固定样本文件")
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != expected:
        raise ValueError("封存样本与原始清单不符")
    return raw


def pins():
    manifest = pinned(ROOT / "docs/runbooks/check_20261220/inputs.sha256", PIN)
    return {Path(name).name: digest for digest, name in
            (line.split() for line in manifest.decode().splitlines())}


def public_bars(market, digests):
    name = f"minute_{market}_20261220.json"
    items = json.loads(pinned(SOURCE / name, digests[name]))
    if [x[0] for x in items] != list(range(PREFIX, STOP, M)):
        raise ValueError("事后分钟线时间轴不连续")
    result = {}
    for row in items:
        t = row[0] + M
        f = candle(row + ["0"], market, t)  # 文件省去交易所保留的第 12 列
        result[t] = dict(f, high=row[2], low=row[3])
    return result


def recompute(bars):
    """独立事后版本。过去 24 小时只用早于本分钟的公开线，包括额外的预热段。"""
    window, ranked, tags = deque(), [], {}
    for t, f in bars.items():
        x = D(f["net"])
        n = len(ranked)
        if t > START:
            tag = "warming"
            if n >= MIN_HISTORY:
                cut = ranked[(99 * n + 99) // 100 - 1]
                tag = ("buy" if x > 0 else "sell") if abs(x) > cut else "normal"
            tags[t] = tag
        window.append(abs(x))
        insort(ranked, abs(x))
        if len(window) > WINDOW:
            ranked.pop(bisect_left(ranked, window.popleft()))
    return tags


def change(a, b):
    return float((D(b) / D(a) - 1) * 100) if a and b else None


def amount(items, field):
    return str(sum(D(f[field]) for f in items)) if items else None


def market_summary(points, final):
    valid = [(t, f) for t, f in points if f.get("close") is not None]
    facts = [f for _, f in valid]
    a = points[0][1].get("open") if points else None
    b = points[-1][1].get("close") if points else None

    def extreme(field, fn):
        if not valid:
            return None
        k = field if final else "close"
        t, f = fn(valid, key=lambda x: D(x[1][k]))
        return dict(start=t-M, value=f[k])

    return dict(minutes=len(valid), open=a, close=b, pct=change(a, b),
                high=extreme("high", max), low=extreme("low", min),
                extrema="ohlc" if final else "close",
                count=sum(f["count"] for f in facts) if facts else None,
                quote=amount(facts, "quote"), net=amount(facts, "net"),
                buy=amount(facts, "buy"), sell=amount(facts, "sell"),
                peak=sum(f["count"] >= 10_000 for f in facts) if facts else None)


def stretches(points):
    """可见区段内连续 60 分钟，缺一根即断开。"""
    window, turnover, best, worst = deque(), D(0), None, None
    for t, f in points:
        if "net" not in f or (window and t != window[-1][0] + M):
            window.clear()
            turnover = D(0)
        if "net" not in f:
            continue
        window.append((t, f))
        turnover += D(f["net"])
        if len(window) == 60:
            first, initial = window.popleft()
            sample = dict(start=first-M, end=t, pct=change(initial["open"], f["close"]),
                          net=str(turnover))
            if best is None or sample["pct"] > best["pct"]:
                best = sample
            if worst is None or sample["pct"] < worst["pct"]:
                worst = sample
            turnover -= D(initial["net"])
    return dict(best=best, worst=worst)


def label(cards, end, horizon, at):
    """只有已公布的两端才可计算。待公布时不给出终值、摘要、真实公布时刻。"""
    due = end + (2 + horizon) * M + GRACE
    base = dict(horizon=horizon, start=end+M, stop=end+(horizon+1)*M, due=due)
    if at < due or cards[end]["visible"] > at:
        return dict(base, state="pending")
    # 预计时间已过但原卡仍未出现时，历史界面不能区分稍后到达和永久缺失。
    ends = (end + 2*M, end + (2+horizon)*M)
    if any(not cards.get(t) or cards[t]["visible"] > at for t in ends):
        return dict(base, state="awaiting" if at < ASOF else "missing")
    val = followup.outcome(cards, end, horizon, at)
    if val["state"] != "scorable":
        return dict(base, state=val["state"])
    return dict(base, state="scorable", published=val["published"],
                entry=val["base"], exit=val["last"], relation=val["relation"],
                bp=val["price_bp"], grades=val["endpoint_grades"])


class Archive:
    """仅装入校验通过的 5C3 文件和同窗公开线。没有采集库入口。"""

    def __init__(self):
        hashes = pins()
        if SOURCE.resolve() != SOURCE:
            raise ValueError("采样路径不可重定向")
        sources = [(SOURCE / name, hashes[name]) for name in PARTS]
        _, self.cards, rows, later, points, _ = cohort_review.join(sources, START, STOP, ASOF)
        self.rows = {r["end"]: r for r in rows}
        self.physical = {r["end"]: r["physical"] for r in later}
        self.points = {r["end"]: r["decision"] for r in points}
        self.public = {m: public_bars(m, hashes) for m in MARKETS}
        self.tags = recompute(self.public["perp"])
        self.hits = [t for t in self.rows if self.cards[t] and self.cards[t]["result"] in EVENTS]

    def event(self, t, at, reveal):
        if type(reveal) is not bool:
            raise ValueError("标签开关须为布尔值")
        r = self.rows[t]
        c = r["card"]
        if c["visible"] > at or c["result"] not in EVENTS:
            raise ValueError("异动未公布")
        p, s = (c["markets"][m] for m in ("perp", "spot"))
        out = dict(start=t-M, end=t, visible=c["visible"], side=c["result"], net=p["net"],
                   pct=change(p["open"], p["close"]), spot_net=s.get("net"), count=p["count"],
                   history=c["history"], threshold=c["threshold"], reason=p["reason"],
                   book_seconds=r["book"]["seconds"], full=r["book"]["full"],
                   tape=all(x["grade"] == "verified" for x in (p, s)))
        if reveal:
            out["labels"] = [label(self.cards, t, h, at) for h in HORIZONS]
        return out

    def review(self, day, at=None, *, final=False, reveal=False):
        """at 是北京时间选点转换的 epoch ms。事后版从不接受历史时点。"""
        if type(final) is not bool or type(reveal) is not bool:
            raise ValueError("定稿与标签开关须为布尔值")
        midnight, lo, hi = bounds(day)
        if final and at is not None:
            raise ValueError("公开定稿不能用于历史时点")
        if at is None:
            at = ASOF if final else min(ASOF, hi + M)
        if type(at) is not int or not lo <= at <= ASOF:
            raise ValueError("时点超出可复盘范围")
        last = min(hi, (at-GRACE)//M*M)
        ends = list(range(lo+M, last+1, M))
        shown = {t: self.rows[t] for t in ends
                 if self.cards[t] and self.cards[t]["visible"] <= at}
        statuses = Counter(r["card"]["result"] for r in shown.values())
        reasons = Counter(r["card"]["markets"]["perp"]["reason"] for r in shown.values())

        def fact(t, m):
            if final:
                return self.public[m][t]
            return shown[t]["card"]["markets"][m] if t in shown else {}

        markets = {m: [(t, fact(t, m)) for t in ends] for m in MARKETS}
        perp = markets["perp"]
        curve = [[t-M, f.get("close"), f.get("net"), fact(t, "spot").get("net")]
                 for t, f in perp]
        visible_hits = [t for t in self.hits if t <= hi and self.cards[t]["visible"] <= at]
        events = [self.event(t, at, reveal) for t in visible_hits if lo < t <= hi]
        books = [r["book"] for r in shown.values()]
        tape = [all(m["grade"] == "verified" for m in r["card"]["markets"].values())
                for r in shown.values()]
        points = [d["book"] for t, d in self.points.items()
                  if lo < t <= hi and d and d["written"] <= at]
        diffs = [x for x in points if x is not None]
        result = dict(version=VERSION, day=day, mode="final" if final else "first",
                      first_cutoff=at, midnight=midnight, sample_start=lo, sample_stop=hi,
                      slots=(hi-lo)//M, due=len(ends), shown=len(shown), day_slots=1440,
                      first_events_to_date=len(visible_hits), statuses=dict(statuses),
                      reasons=dict(reasons), eligible=sum(statuses[k] for k in ("normal", *EVENTS)),
                      markets={m: market_summary(items, final) for m, items in markets.items()},
                      oi=None, funding_rate=None, chart=curve, swings=stretches(perp), events=events,
                      book=dict(seconds=sum(b["seconds"] for b in books),
                                full=sum(b["full"] for b in books), tape=sum(tape),
                                joint=sum(b["full"] and ok for b, ok in zip(books, tape)),
                                event_full=sum(e["full"] for e in events),
                                event_joint=sum(e["full"] and e["tape"] for e in events),
                                samples=len(diffs), points=len(points),
                                imbalance=sum(diffs)/len(diffs) if diffs else None))
        if final:
            initial = {t: r["card"]["markets"]["perp"] for t, r in shown.items()}
            changed = [dict(start=t-M, original=f["count"], revised=self.public["perp"][t]["count"])
                       for t, f in initial.items() if f.get("count") is not None
                       and f["count"] != self.public["perp"][t]["count"]]
            result["audit"] = dict(
                prefix_minutes=(START-PREFIX)//M,
                public_events_to_date=sum(t <= hi and tag in EVENTS for t, tag in self.tags.items()),
                public_events=sum(self.tags[t] in EVENTS for t in ends),
                public_warming=sum(self.tags[t] == "warming" for t in ends),
                physical_seconds=sum(self.physical[t]["seconds"] for t in ends),
                revised_counts=changed,
                revised_closes=sum(f.get("close") is not None
                                   and D(f["close"]) != D(self.public["perp"][t]["close"])
                                   for t, f in initial.items()),
                first_perp_minutes=sum("close" in f for f in initial.values()))
        return result
