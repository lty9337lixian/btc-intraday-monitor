"""本机离线复算 6B 截面和所有原卡端点。不读取个人库。"""
from decimal import Decimal as D, localcontext
from hashlib import sha256
import json

from monitor.phase6b.facts import (Archive, ASOF, DAYS, DEFAULT, GRACE, HORIZONS, M,
                                  VERSION, label)
from monitor.phase6b.sample import EXAMPLE, example


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify():
    archive = Archive()
    days = {}
    for d in DAYS:
        historical = archive.review(d)
        final = archive.review(d, final=True)
        a = final["audit"]
        days[d] = dict(cards=historical["shown"], first_prices=historical["markets"]["perp"]["minutes"],
                       eligible=historical["eligible"], warming=historical["statuses"].get("warming", 0),
                       first_events=len(historical["events"]), first_total=historical["first_events_to_date"],
                       later_total=a["public_events_to_date"], later_events=a["public_events"],
                       first_book=historical["book"]["seconds"], physical_book=a["physical_seconds"],
                       revised_closes=a["revised_closes"], revised_counts=len(a["revised_counts"]))
        require("audit" not in historical and historical["events"] == final["events"]
                and all("labels" not in e for e in historical["events"]), "首封和定稿边界变化")
    require(sum(d["cards"] for d in days.values()) == 8753 and
            sum(d["eligible"] for d in days.values()) == 7325 and
            (days[DEFAULT]["first_total"], days[DEFAULT]["later_total"]) == (24, 28),
            "样本计数不符")
    cards, verified = archive.cards, 0
    latest = None
    for end in archive.hits:
        for h in HORIZONS:
            left, right = end+2*M, end+(2+h)*M
            ready = max(right+GRACE, cards[left]["visible"], cards[right]["visible"])
            before = label(cards, end, h, ready-1)
            now = label(cards, end, h, ready)
            require(ready <= ASOF and before["state"] in ("pending", "awaiting")
                    and not set(before).intersection(("exit", "entry", "bp", "published", "grades"))
                    and now["state"] == "scorable" and now["published"] == ready,
                    "原卡公布时点不符")
            with localcontext() as ctx:
                ctx.prec = 90
                p, q = (D(cards[t]["markets"]["perp"]["open"]) for t in (left, right))
                require(D(now["bp"]) == (q-p)*10000/p, "后续价格变化不符")
            verified += 1
            if end == 1797434760000 and h == 60:
                latest = ready
    require(verified == 219 and latest == 1797438495027, "跨日观察边界变化")
    data = example(archive).encode()
    require(EXAMPLE.read_bytes() == data, "样页与当前实现不一致")
    return dict(version=VERSION, capture_asof=ASOF, days=days, labels_checked=verified,
                last_20261216_60m_visible=latest, example_sha256=sha256(data).hexdigest())


if __name__ == "__main__":
    print(json.dumps(verify(), ensure_ascii=False, indent=2))
