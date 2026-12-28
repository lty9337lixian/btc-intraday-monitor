from decimal import Decimal as D
import asyncio
import csv
import unittest
from unittest.mock import patch
from monitor.phase6i import inputs, minutes, audit, sampling as s, base as b


class RealGrid(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        b.guard()
        with (b.DATA/"decisions.csv").open(newline="") as f:
            cls.grid=list(csv.DictReader(f))
        cls.chosen=[x for x in cls.grid if x["reason"]=="chosen"]

    def test_dated_headers(self):
        daily=inputs.price_days()
        self.assertEqual([len(z) for z in daily.values()],[1440]*8)
        for d in b.DAYS:
            self.assertEqual(sorted(daily[str(d)]),list(range(b.epoch(d),b.epoch(d)+b.DAY,b.M)))

    def test_sealed_source_no_download(self):
        with patch.object(minutes.src,"download") as fetch:
            self.assertRaisesRegex(ValueError,"inputs already locked",asyncio.run,minutes.acquire())
            fetch.assert_not_called()

    def test_calendar_no_selection_on_outcome(self):
        self.assertEqual(len(self.grid),69120)
        self.assertFalse({"p7","outcome","high","range","future"} & set(self.grid[0]))
        self.assertEqual([sum(r["day"]==str(d) for r in self.chosen) for d in b.DAYS],
                         [177,190,198,196,195,198,181,175])
        self.assertEqual(sum(int(r["delay"])<=1000 for r in self.chosen),1510)
        self.assertTrue(all(int(r["start"])%b.M==0 and
                         30000<=int(r["start"])-int(r["right"])<90000 and
                         int(r["end"])-int(r["start"])==5*b.M for r in self.chosen))
        self.assertTrue(all(int(q["ms"])>=int(p["end"]) for p,q in zip(self.chosen,self.chosen[1:])))

    def test_amount_and_foreground(self):
        for r in self.chosen:
            self.assertEqual(D(r["gross"]),D(r["buy"])+D(r["sell"]))
            self.assertEqual(D(r["net"]),D(r["buy"])-D(r["sell"]))
            self.assertGreaterEqual(D(r["gross"]),100000)
            self.assertLessEqual(abs(D(r["imbalance"])),1)
            self.assertGreater(abs(D(r["imbalance"])),0)

    def test_guard_non_grid(self):
        self.assertRaises(ValueError,audit.review,self.grid[:-1])
        self.assertRaises(ValueError,audit.review,[self.grid[1]]+self.grid[1:])
        self.assertRaises(ValueError,s.splits,[dict(reason="silent omission")])
