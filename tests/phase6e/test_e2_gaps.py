"""Freeze the two distinct exceptions raised in the E2 desktop review."""
import unittest
import json
from monitor.phase6e.e2 import DATA, STATES, date6, M, load, events, follow


@unittest.skipUnless((DATA/"e2.json").exists(),"requires fixed research files")
class Exceptions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows, books, _ = load()
        cls.original = [x for x in events(cls.rows,books) if x["status"]=="入选"]
        cls.classified = [e for e in json.loads((DATA/"e2.json").read_bytes())
                          if e["status"]=="入选" and e["state"] in STATES]

    def test_unscored_is_not_flat(self):
        self.assertEqual(len(self.classified),47)
        gap, = [x for x in self.classified if x["outcome"]["60"] is None]
        self.assertEqual(date6(gap["t"]-M,"%F %T"),"2026-12-25 06:16:00")
        self.assertEqual(gap["state"],"涨减")
        self.assertEqual(gap["outcome"],follow(self.rows,gap))
        self.assertIsNotNone(gap["outcome"]["30"])
        j = [gap["t"]+k*M for k in range(2,63)]
        self.assertEqual([(date6(t-M,"%H:%M"),self.rows[t][2]) for t in j if not self.rows[t][5][0]],
                         [("06:51","unknown"),("06:52","unknown")])

    def test_both_causes_of_uncertainty(self):
        case, = [x for x in self.original if x["uncertain"]]
        kept, = [x for x in self.classified if x["uncertain"]]
        self.assertEqual(case["end"],kept["t"])
        self.assertIsNotNone(kept["outcome"]["60"])
        self.assertTrue(case["prior_gap"] and case["ambiguous"])
        t = case["end"]
        self.assertEqual(date6(t-M,"%F %T"),"2026-12-23 23:52:00")
        prior = range(t-59*M,t,M)
        self.assertEqual([(date6(j-M,"%H:%M"),self.rows[j][2] if j in self.rows else "missing")
                          for j in prior if j not in self.rows or not self.rows[j][5][0]],
                         [("22:59","missing"),("23:00","unknown")])
