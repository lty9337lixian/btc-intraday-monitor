"""从同一 SQLite 读事务投影一天。首封、实收背景、事后修订分别取时。"""
from collections import Counter
from decimal import Decimal

from .. import followup
from ..minute_review import GRACE
from ..phase6b import facts as base
from ..phase6b.journal import check
from ..supply import HORIZONS
from ..supply_source import MARKETS, S
from .store import HOME, M, VERSION, cache, calendar, current, edition, unpacked


def label(cards, end, horizon, at, asof):
    due = end+(2+horizon)*M+GRACE
    meta = dict(horizon=horizon, start=end+M, stop=end+(horizon+1)*M, due=due)
    if at < due:
        return dict(meta, state="pending")
    if any(t not in cards or cards[t]["visible"] > at
           for t in (end+2*M, end+(2+horizon)*M)):
        return dict(meta, state="awaiting" if at < asof else "missing")
    item = followup.outcome(cards, end, horizon, at)
    if item["state"] != "scorable":
        return dict(meta, state=item["state"])
    return dict(meta, state="scorable", published=item["published"],
                entry=item["base"], exit=item["last"], relation=item["relation"],
                bp=item["price_bp"], grades=item["endpoint_grades"])


def observation(rows, at):
    latest = None
    seen = set()
    for _, event, received, ready, value in rows:
        if max(event, received, ready) <= at:
            seen.add(event)
            latest = dict(event=event, received=received, ready=ready, value=value,
                          observations=len(seen))
    return latest


def audit(data, shown, public):
    initial = {t:r["card"]["markets"]["perp"] for t, r in shown.items()
               if "close" in r["card"]["markets"]["perp"]}
    comparable = sorted(initial.keys() & public.keys())
    changes = [dict(start=t-M, original=initial[t]["count"], revised=public[t]["count"])
               for t in comparable if initial[t]["count"] != public[t]["count"]]
    versions = data["revisions"]["perp"].values()
    return dict(physical_seconds=data["physical"], first_perp_minutes=len(initial),
                comparable=len(comparable), revised_counts=changes,
                revised_closes=sum(Decimal(initial[t]["close"]) != Decimal(public[t]["close"])
                                   for t in comparable),
                last_revision=max((x["order"][0] for x in versions), default=None),
                invalid_revisions=sum(not x["valid"] for x in versions))


class _FirstEvents(base.Archive):
    def __init__(self, rows):
        self.rows = rows


class Archive:
    """每次请求打开本地派生库，更新期间旧页面仍读取同一代。"""

    def __init__(self, directory=HOME):
        self.directory = directory

    def status(self):
        with cache(self.directory) as conn:
            info = current(conn)
            check(info is not None, "还没有已发布的复盘")
            return info

    def review(self, day=None, at=None, *, final=False, reveal=False):
        check(type(final) is bool and type(reveal) is bool, "版本与标签开关须为布尔值")
        check(not final or at is None, "事后修订不能指定历史时点")
        with cache(self.directory) as conn:
            info = current(conn)
            check(info is not None, "尚无通过校验的本地行情")
            days, asof = calendar(info["stop"]), info["asof"]
            if day is None:
                day = info["latest"]
            check(type(day) is str and day in days, "只能查看已过的北京日")
            midnight, lo, hi = days[day]
            if at is None:
                at = asof if final else min(asof, hi+M)
            check(type(at) is int and lo <= at <= asof, "时点超出可复盘范围")
            data = edition(conn, day)
            prior = conn.execute("SELECT COUNT(*) FROM originals WHERE event=1 AND t<=? "
                                 "AND visible<=?", (hi, at)).fetchone()[0]
            extra = {}
            if reveal and at >= hi + M + GRACE:
                if hi == info["stop"]:
                    extra = unpacked(*conn.execute("SELECT tail,seal FROM generations WHERE asof=?",
                                                   (asof,)).fetchone())
                else:
                    nxt = edition(conn, base.stamp(hi))
                    extra = {k:v["card"] for k, v in nxt["rows"].items() if int(k) <= hi+62*M}
        last = min(hi, (at-GRACE)//M*M)
        ends = list(range(lo+M, last+1, M))
        rows = {int(t):r for t, r in data["rows"].items()}
        shown = {t:rows[t] for t in ends if t in rows and rows[t]["card"]["visible"] <= at}
        statuses = Counter(r["card"]["result"] for r in shown.values())
        reasons = Counter(r["card"]["markets"]["perp"]["reason"] for r in shown.values())
        cards = {t:r["card"] for t, r in shown.items()}
        cards.update({int(k):x for k,x in extra.items() if x["visible"] <= at})
        events = []
        # 沿用 6B 的原卡事件字段，后续标签改用本代截止与跨日原卡。
        event_set = _FirstEvents(shown)
        for t, row in shown.items():
            if row["card"]["result"] in base.EVENTS:
                item = event_set.event(t, at, False)
                if reveal:
                    item["labels"] = [label(cards, t, h, at, asof) for h in HORIZONS]
                events.append(item)

        def fact(t, market):
            if final:
                return data["revised"][market].get(str(t), {})
            return shown[t]["card"]["markets"][market] if t in shown else {}

        markets = {m:[(t, fact(t, m)) for t in ends] for m in MARKETS}
        perp = markets["perp"]
        chart = [[t-M, f.get("close"), f.get("net"), fact(t, "spot").get("net")]
                 for t, f in perp]
        books = [r["book"] for r in shown.values()]
        tape = [all(m["grade"] == "verified" for m in r["card"]["markets"].values())
                for r in shown.values()]
        points = [dict(end=int(t), written=d["written"], result=d["result"], book=d["book"])
                  for t, d in data["points"].items() if d["written"] <= at]
        diffs = [d["book"] for d in points if d["book"] is not None]
        context = {k:observation(v, at) for k, v in data["observed"].items()}
        result = dict(
            version=VERSION, day=day, mode="final" if final else "first", asof=asof, calendar=days,
            latest=info["latest"], coverage=info.get("coverage"), first_cutoff=at, midnight=midnight, sample_start=lo,
            timing=[dict(end=int(t),type=v["type"],written=v["written"])
                    for t,v in data.get("timing",{}).items() if v["written"]<=at],
            sample_stop=hi, slots=(hi-lo)//M, due=len(ends), shown=len(shown), day_slots=1440,
            first_events_to_date=prior, statuses=dict(statuses), reasons=dict(reasons),
            eligible=sum(statuses[k] for k in ("normal", *base.EVENTS)),
            markets={m:base.market_summary(items, final) for m, items in markets.items()},
            decisions=points, decision_due=max(0, min(hi, at-10_000)//S-lo//S),
            context=context, oi=(context["oi_live"] or {}).get("value"),
            funding_rate=(context["funding_live"] or {}).get("value"),
            chart=chart, swings=base.stretches(perp), events=events,
            book=dict(seconds=sum(b["seconds"] for b in books), full=sum(b["full"] for b in books),
                      tape=sum(tape), joint=sum(b["full"] and ok for b, ok in zip(books, tape)),
                      event_full=sum(e["full"] for e in events),
                      event_joint=sum(e["full"] and e["tape"] for e in events),
                      samples=len(diffs), points=len(points),
                      imbalance=sum(diffs)/len(diffs) if diffs else None))
        if final:
            public = {int(t):f for t,f in data["revised"]["perp"].items()}
            result["audit"] = audit(data, shown, public)
        return result
