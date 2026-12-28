import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from monitor.phase6e.impact import *
from monitor.phase6e import base
from monitor.phase6e.e1 import files


class Impact(unittest.TestCase):
    def test_direction_and_ramp(self):
        before = [(k,(1.,0.)) for k in range(58)] + [(58,(-2.,-3.)),(59,(-3.,-2.))]
        e = feature(60,(100.,99.99,-4.),before)
        self.assertEqual(e["ramp"],"fading")
        self.assertEqual(e["response"],"aligned")
        self.assertEqual(feature(60,(100.,101.,-4.),before)["response"],"opposed")
        self.assertEqual(feature(60,(100.,100.,-4.),before)["response"],"flat")
        self.assertAlmostEqual(e["pre"],sqrt(13))
        self.assertAlmostEqual(e["push"],-1e4*log(.9999))
        e = feature(60,(100.,99.,-4.),before)
        self.assertEqual(e["ramp"],"rest")
        self.assertEqual(feature(60,(100.,99.,4.),before)["ramp"],"other")
        self.assertRaises(ValueError,feature,60,(1,2,0),before)

    def test_time_eligibility(self):
        before = [(j*M,(1.,.1)) for j in range(60)]
        rows = {k*M:[k*M,k*M+15000] for k in range(61)}
        def now():
            return feature(60*M,(100.,99.,-4.),before,rows)
        self.assertIsNotNone(now()["pre"])
        rows[59*M][1] = 60*M
        self.assertIsNone(now()["pre"])
        self.assertEqual(now()["ramp"],"missing")
        del rows[59*M]
        self.assertIsNone(now()["pre"])

    def test_no_current_in_baseline_and_dont_release(self):
        def ticks():
            for i in range(-1439,1440+63):
                z = (100,101,100 if i in (1,3,61,121) else 1)
                yield START+i*M,None if i in (-10,4) else z
        a,p,r = schedule(ticks(),START,START+DAY6,START)
        self.assertEqual([e["t"]-START for e in a],[M,61*M,121*M])
        self.assertIsNone(a[0]["pre"])
        self.assertIsNone(outcomes(p,START,a[0])["5"])
        self.assertRaises(ValueError,schedule,list(ticks())[:-1],START,START+DAY6,START)

    def test_stratum_rank(self):
        self.assertEqual(ranks(range(1,7),3),[2,4])
        ev = [dict(side=1,amount=3,pre=1,push=x) for x in range(1,41)]
        m = fit(ev)
        classify(ev,m)
        self.assertEqual([ev[i]["group"] for i in (9,10,29,30)],["weak","middle","middle","strong"])
        self.assertEqual(ev[0]["layer"],"1/0/0")
        classify(ev,fit(ev[:29]))
        self.assertTrue(all(x["group"]=="missing" for x in ev))
        for x in ev:x["push"]=0
        self.assertIsNone(fit(ev)["cut"]["1/0/0"]["q"])

    def test_price_window(self):
        prices = list(range(100,163))
        e = dict(t=START+M,side=-1)
        result = outcomes(prices,START,e)
        self.assertAlmostEqual(result["60"]["signed"],(1-162/102)*10000)
        self.assertAlmostEqual(result["30"]["signed"],(1-132/102)*10000)
        prices[8] = float("nan")
        got = outcomes(prices,START,e)
        self.assertIsNotNone(got["5"])
        self.assertIsNone(got["15"])
        self.assertRaises(ValueError,outcomes,prices[:-1],START,e)

    def test_matching_calendar_and_calipers(self):
        def event(t,g="weak",a=20,v=2,k="1/1/1"):
            return dict(t=START+t,amount=a,pre=v,group=g,layer=k)
        candidates = [event(M),event(2*M),event(7*DAY6,"strong",25,3),
                      event(3*M,"strong",25.01),event(4*M,"strong",20,3.01),
                      event(5*M,"strong",20,2,"1/2/1"),event(7*DAY6+M,"strong")]
        self.assertEqual(match(candidates,START,START+8*DAY6),(2,[(0,START+2*M,START+7*DAY6)]))
        self.assertEqual(scale(0,0),1.)
        self.assertGreater(scale(0,1),1.50)
        self.assertEqual(match(list(reversed(candidates)),START,START+8*DAY6),
                         match(candidates,START,START+8*DAY6))

    def test_bootstrap(self):
        self.assertIsNone(bootstrap([[(1,1)]*19]))
        self.assertEqual(bootstrap([[(1,1)]*10,[(-2,1)]*10]),[-.5,-.5])

    def test_record_conflict(self):
        with TemporaryDirectory() as root,patch.object(base,"DATA",Path(root).resolve()):
            a,b = base.DATA/"one",base.DATA/"two"
            self.assertRaises(ValueError,base.verify,{a:b"e"})
            base.verify({a:b"e"},True)
            self.assertRaises(ValueError,base.verify,{b:b"b",a:b"d"},True)
            self.assertFalse(b.exists())
            self.assertEqual(a.read_bytes(),b"e")

    @unittest.skipUnless((base.DATA/"e1.json").is_file(),"offline deliveries required")
    def test_delivered(self):
        a = json.loads((base.DOC/"E1.json").read_bytes())
        b = json.loads((base.DATA/"e1.json").read_bytes())
        base.verify(files(a,b))
        self.assertEqual(len(b["local"]),82)
        self.assertEqual(len(b["test"]),4747)
        self.assertEqual(a["combined"]["60"]["n"],197)
        self.assertFalse(a["keep"])
        self.assertEqual(len({j for _,x,y in b["pairs"] for j in (x,y)}),2*len(b["pairs"]))
