"""Offline cross-check of released evidence tables and report."""
import csv
from decimal import Decimal as D
from html.parser import HTMLParser
import unittest

from monitor.phase6g.base import DATA, strict_json
from monitor.phase6g.book_view import render


class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.radios = []
        self.sections = []
        self.external = False

    def handle_starttag(self,tag,attrs):
        a = dict(attrs)
        if tag=="input":
            self.radios.append(a["id"])
        if tag=="div" and a.get("class","").startswith("panel "):
            self.sections.append(a["class"].split()[1])
        if tag in ("script","iframe","img","form") or "src" in a:
            self.external = True


class Evidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with (DATA/"wide.csv").open() as f:
            cls.rows = list(csv.DictReader(f))
        cls.wide = strict_json((DATA/"wide.json").read_bytes())

    def test_seven_dates(self):
        self.assertEqual(len({x["t"] for x in self.rows}),5040)
        for day,a in self.wide["days"].items():
            selected=[r for r in self.rows if r["day"]==day]
            self.assertEqual(len(selected),720)
            for group in ("high","normal"):
                for side in ("buy","sell"):
                    y=[r for r in selected if r["side"]==side and r["group"]==group]
                    n=a["sides"][side][group]
                    self.assertEqual(n["n"],len(y))
                    self.assertEqual(n["drops"],sum(D(x["before"])>D(x["after"]) for x in y))
                    self.assertEqual(n["restored"],sum(D(x["before"])>D(x["after"]) and
                                                       D(x["later"])>=D(x["before"]) for x in y))

    def test_timing_and_net(self):
        for r in self.rows:
            if r["status"]!="ok":
                self.assertFalse(r["drop"])
                continue
            seconds = (int(r["second"])-int(r["first"]))//1000-1
            self.assertEqual(int(r["seconds"]),seconds)
            self.assertEqual(r["side"]=="buy",D(r["net"])>0)
            self.assertEqual(abs(D(r["net"]))>=seconds*50000,r["group"]=="high")

    def test_report_controls(self):
        blank=dict(n=0,drops=0,restored=0)
        html=render(self.wide,dict(windows=0,groups=dict(large=blank,small=blank))).decode()
        p=Page()
        p.feed(html)
        self.assertEqual(p.radios,["both","buy","sell"])
        self.assertEqual(p.sections,p.radios)
        self.assertFalse(p.external)
