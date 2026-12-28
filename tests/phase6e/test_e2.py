import unittest
import io
import csv
from monitor.phase6e.e2 import *


def samples(t):
    def row(i):
        v = [10,str(100+i*.1),str(120+i*.1),100,60,str(i),None]
        return [t+i*M,t+i*M+15000,"normal",None,None,v,v[:]]
    rows = {t+i*M:row(i) for i in range(-15,63)}
    rows[t].append([[t-15*M]*3+["50"],[t]*3+["60"],[t]*3+["0"]])
    return rows


class StateTests(unittest.TestCase):
    def test_quadrants(self):
        self.assertEqual([state(p,q) for p in (1,-1) for q in (1,-1)],list(STATES))
        self.assertEqual([state(0,1),state(None,1),state(1,None),state(None,None)],list(OTHER))
        self.assertEqual(state(1,0),"持平")

    def test_context_endpoints(self):
        t = 2000000
        self.assertEqual(valid([t-119999,t,t+15000,"5"],t),5)
        for changes in ((t-120000,t,t,"5"),(t+1,t,t,"5"),(t,t,t+15001,"5"),(t,t,t,"0")):
            self.assertIsNone(valid(changes,t))
        self.assertEqual(valid([t,t,t,"0"],t,False),0)

    def test_windows(self):
        t = 2000000
        rows = samples(t)
        p,f = lag(rows,t,rows[t][1],5)
        self.assertAlmostEqual(float(p),120/118.5-1)
        self.assertEqual(f,-105)
        del rows[t-15*M]
        self.assertEqual(lag(rows,t,rows[t][1],5),(None,-105))
        rows[t-M][1] = t
        self.assertEqual(lag(rows,t,rows[t][1],5),(None,None))

    def test_two_markets(self):
        t = 2000000
        rows = samples(t)
        def get():
            return describe(rows,dict(end=t,status="入选",uncertain=False))
        x = get()
        self.assertEqual((x["state"],x["joint"],x["rate"]),("涨增","均逆向","零"))
        rows[t][6][5] = "120"
        self.assertEqual(get()["joint"],"分歧")
        rows[t][6][5] = "105"
        self.assertEqual(get()["joint"],"有持平")
        rows[t][6][0] = 0
        self.assertEqual(get()["joint"],"未知")
        self.assertEqual(get()["state"],"涨增")

    def test_continuation(self):
        t = 2000000
        r = samples(t)
        a = follow(r,dict(t=t,side=-1))
        self.assertAlmostEqual(a["60"]["continuation"],(1-106.2/100.2)*1e4)
        self.assertEqual(a["5"]["raw"],-a["5"]["continuation"])
        del r[t+32*M]
        self.assertIsNone(follow(r,dict(t=t,side=1))["30"])
        self.assertIsNotNone(follow(r,dict(t=t,side=1))["15"])
        self.assertIsNone(follow(r,dict(t=t,side=0))["15"]["continuation"])

    def test_empty(self):
        z = summarize([])
        self.assertIsNone(z["mean"])
        self.assertTrue(z["sparse"])
        self.assertEqual(z["n"],0)

    @unittest.skipUnless((DATA/"e2.json").exists(),"local sample")
    def test_offline(self):
        a,b = study()
        verify(files(a,b))
        csvrows = list(csv.reader(io.StringIO(export(b).decode("utf-8-sig"))))
        self.assertEqual(len(csvrows),167)
        self.assertEqual({len(r) for r in csvrows},{23})
        self.assertEqual(a["chosen"]["classified"],47)
        self.assertEqual(a["chosen"]["unknown_clock"],1)
        for j,x in enumerate(a["states"].values()):
            n = x["h"]["60"]["n"]
            self.assertEqual(n,[9,13,10,14][j])
            for k in ("joint","rate"):
                self.assertEqual(sum(g["n"] for g in x[k].values()),n)
                self.assertEqual(sum(g["total"] for g in x[k].values()),x["h"]["60"]["total"])
