"""离线复核，真实样本在 runtime/ 下。"""
from collections import Counter
from datetime import datetime
from decimal import Decimal as D
import json
from unittest import TestCase, skipUnless

from monitor.phase6b.facts import (ASOF, BJT, DAY, DAYS, DEFAULT, M, ROOT, SOURCE, START,
                                  Archive, bounds, label, market_summary, pinned, stretches)


def ms(time):
    return round(datetime.fromisoformat("2026-12-" + time).replace(tzinfo=BJT).timestamp()*1000)


class Basics(TestCase):
    def test_gaps_and_null(self):
        self.assertEqual(bounds(DEFAULT)[0], ms("16 00:00"))
        self.assertEqual(bounds(DAYS[0])[1], START)
        self.assertEqual((bounds(DAYS[-1])[2] - bounds(DAYS[-1])[1])//M, 945)
        self.assertIsNone(market_summary([(0, {})], False)["net"])
        facts = dict(open="12", close="13", net="3")
        points = [(i*M, facts) for i in range(60)]
        self.assertEqual(stretches(points)["best"]["net"], "180")
        points[30] = (30*M, {})
        self.assertIsNone(stretches(points)["best"])
        self.assertIsNone(stretches(points[:30] + points[31:])["worst"])

    def test_pins(self):
        with self.assertRaises(ValueError):
            pinned(ROOT/"AGENTS.md", "0"*64)


@skipUnless((SOURCE/"s1.gz").is_file(), "仅本机固定原始样本")
class Review(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.archive = Archive()

    def test_totals(self):
        a = self.archive
        pages = [a.review(day, final=True, reveal=True) for day in DAYS]
        self.assertEqual(sum(p["shown"] for p in pages), 8753)
        self.assertEqual(sum(p["eligible"] for p in pages), 7325)
        self.assertEqual(sum(p["statuses"].get("warming", 0) for p in pages), 1426)
        self.assertEqual(sum(p["book"]["seconds"] for p in pages), 521102)
        self.assertEqual(sum(p["audit"]["physical_seconds"] for p in pages), 521208)
        self.assertEqual(sum(p["audit"]["revised_closes"] for p in pages), 57)
        self.assertEqual(sum(len(p["audit"]["revised_counts"]) for p in pages), 96)
        self.assertEqual(sum(p["book"]["event_joint"] for p in pages), 5)
        self.assertEqual([len(x["events"]) for x in pages], [0, 12, 12, 13, 15, 9, 12])
        self.assertEqual([x["slots"] for x in pages], [608, *([1440]*5), 945])
        self.assertEqual(pages[-1]["first_events_to_date"], 73)
        ev = [e for x in pages for e in x["events"]]
        self.assertEqual(Counter(e["side"] for e in ev), {"buy": 43, "sell": 30})
        ref = json.loads((ROOT/"docs/runbooks/check_20261220/results/events.json").read_bytes())
        for e, source in zip(ev, ref["events"], strict=True):
            self.assertEqual(e["end"], source["end"])
            for score in e["labels"]:
                x = source["outcomes"][str(score["horizon"])]
                self.assertEqual((score["published"], score["bp"]), (x["published"], x["price_bp"]))

    def test_original_and_later_are_separate(self):
        a = self.archive
        first, final = a.review(DEFAULT), a.review(DEFAULT, final=True)
        self.assertEqual(first["first_events_to_date"], 24)
        self.assertEqual(final["audit"]["public_events_to_date"], 28)
        self.assertEqual(first["events"], final["events"])
        self.assertNotIn("audit", first)
        self.assertNotIn("labels", first["events"][-1])
        self.assertEqual(first["book"]["event_full"], 2)
        self.assertIsNone(first["oi"])
        self.assertIsNone(first["funding_rate"])
        p, q = first["markets"]["perp"], final["markets"]["perp"]
        self.assertEqual((p["peak"], q["peak"]), (129, 130))
        self.assertEqual(p["extrema"], "close")
        self.assertEqual(q["high"], dict(value="45848.20", start=ms("16 02:07")))
        self.assertEqual(q["low"], dict(value="42638.90", start=ms("16 23:42")))
        self.assertEqual(D(q["net"]), D("-87415030.52070"))
        self.assertEqual(D(p["net"]), D("-88171665.72220"))
        self.assertEqual(final["swings"]["worst"]["start"], ms("16 06:32"))
        self.assertIn(dict(start=ms("16 07:22"), original=9838, revised=10050),
                      final["audit"]["revised_counts"])

    def test_first_unknown_stays_unknown(self):
        a = self.archive
        page = a.review("2026-12-17")
        self.assertEqual(page["statuses"]["unknown"], 2)
        self.assertEqual(page["markets"]["perp"]["minutes"], 1438)
        self.assertEqual([r[0] for r in page["chart"] if r[1:] == [None]*3],
                         [ms("17 02:24"), ms("17 06:11")])
        self.assertEqual(a.review("2026-12-17", final=True)["markets"]["perp"]["minutes"], 1440)

    def test_cross_midnight_release(self):
        a = self.archive
        event = ms("16 23:26")
        visible = ms("16 23:26:15.025")
        before = a.review(DEFAULT, visible-1, reveal=True)
        self.assertEqual(len(before["events"]), 11)
        self.assertEqual(before["chart"][-1][1:], [None]*3)
        self.assertNotIn("38847", json.dumps(before["events"]))
        self.assertEqual(len(a.review(DEFAULT, visible)["events"]), 12)
        release = ms("17 00:28:15.027")
        for at, state in [(ms("17 00:27"), "pending"), (release-1, "awaiting")]:
            x = a.review(DEFAULT, at, reveal=True)["events"][-1]["labels"][-1]
            self.assertEqual(x["state"], state)
            self.assertFalse({"entry", "exit", "bp", "published", "grades"} & x.keys())
        y = label(a.cards, event, 60, release)
        self.assertEqual((y["start"], y["stop"]), (ms("16 23:27"), ms("17 00:27")))
        self.assertEqual((y["state"], y["published"], y["exit"]), ("scorable", release, "42700.00"))
        cards = dict(a.cards)
        del cards[event+2*M]
        self.assertEqual(label(cards, event, 60, ASOF)["state"], "missing")

    def test_strict_switches_and_separate_book_clock(self):
        a = self.archive
        for bad in ("false", "0", 1, None, []):
            with self.assertRaises(ValueError):
                a.review(DEFAULT, final=bad)
            with self.assertRaises(ValueError):
                a.review(DEFAULT, reveal=bad)
            with self.assertRaises(ValueError):
                a.event(a.hits[0], ASOF, bad)
        empty = a.review(DAYS[0], START+M+15000)
        self.assertEqual((empty["due"], empty["shown"]), (1, 0))
        self.assertIsNone(empty["markets"]["perp"]["peak"])
        point = ms("14 13:55:10.242")
        self.assertEqual(a.review(DAYS[0], point-1)["book"]["points"], 0)
        self.assertEqual(a.review(DAYS[0], point)["book"]["points"], 1)

    def test_time_boundaries(self):
        a = self.archive
        empty = a.review(DAYS[0], START, reveal=True)
        self.assertEqual(empty["shown"], 0)
        self.assertIsNone(empty["markets"]["perp"]["quote"])
        self.assertEqual(empty["chart"], [])
        self.assertIsNone(empty["book"]["imbalance"])
        first = a.review(DEFAULT, ms("16 02:00"))
        self.assertEqual(first["shown"], 119)
        self.assertEqual(first["first_events_to_date"], 12)
        self.assertEqual(first["chart"][-1][0], ms("16 01:58"))
        self.assertLess(first["swings"]["best"]["end"], ms("16 02:00"))
        midnight = a.review(DEFAULT, ms("17 00:00"))
        self.assertEqual(midnight["shown"], DAY//M - 1)
        with self.assertRaises(ValueError):
            a.review(DEFAULT, ASOF, final=True)
        for at in (ASOF+1, START, False, 1.0):
            with self.assertRaises(ValueError):
                a.review(DEFAULT, at)
        with self.assertRaises(ValueError):
            a.review("2026-12-21")
