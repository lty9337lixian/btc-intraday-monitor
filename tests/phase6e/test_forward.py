import json
import os
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from copy import deepcopy
from monitor.phase6e import record
from monitor.phase6e.forward import *
from monitor.phase6e.e3 import step,files,exercise,DATA,replay_card

T = 1798128000000+M


def entry(t,burst=False):
    p = [4,"100","102" if burst else "100","100","90" if burst else "51",
         "80" if burst else "2","aggregate"]
    return dict(version="btc-review-1m-v1",symbol="BTCUSDT",source="first",end=t,
                visible=t+15000,perp=p,spot=p[:])


def warm():
    s = Stream(T-DAY6,T-M,T-M+2*DAY6,"replay",PIN)
    s.t = T
    for _ in range(1440):
        s.windows["flow"].advance(Decimal("2"))
        s.windows["price"].advance(0.)
    return s


def feed(s,burst=False,delay=None):
    t = s.t
    f = s.plan(entry(t,burst),t+15000)
    s.accept(f,dict(source=s.source,t=t,decision=digest(f),at=t+(delay or 15001)))
    return f


class Forward(unittest.TestCase):
    def test_start_and_clock(self):
        first,start,stop = plan_window(T+3000)
        self.assertEqual(first,T+2*M)
        self.assertGreaterEqual(start-first+M,DAY6)
        self.assertEqual(date6(start,"%H:%M"),"00:00")
        self.assertEqual(stop-start,28*DAY6)
        s = warm()
        with self.assertRaises(ValueError):s.plan(None,T+M-1)
        with self.assertRaises(ValueError):s.plan(entry(T),T+14999)
        f,_ = step(s,None,T+M)
        self.assertEqual(f["status"],"gap")
        self.assertRaises(ValueError,s.plan,entry(T),T+2*M)
        self.assertEqual(s.plan(entry(T+M),T+2*M)["status"],"late")

    def test_late_archive_not_laundered_as_a_gap(self):
        self.assertEqual(replay_card({},T),(None,T+M))
        self.assertRaises(ValueError,replay_card,{T:[T,T+M]},T)

    def test_inputs(self):
        for x in (dict(source="backfill"),dict(end=T+M),dict(visible=T+20000),
                  dict(symbol="X"),dict(oi=0),dict(version="future"),dict(spot=[None])):
            with self.assertRaises(ValueError):validate(dict(entry(T),**x),T,T+15000)
        x = entry(T)
        x["perp"]=[None]*6+["unknown"]
        self.assertEqual(validate(x,T,T+15000),"unknown")
        x["perp"]=[0,"100","100","0","0","0","aggregate"]
        self.assertEqual(validate(x,T,T+15000),"empty")

    def test_pure_plan_order_and_action(self):
        s = warm()
        f = s.plan(entry(T,True),T+15000)
        self.assertEqual(s.t,T)
        self.assertNotIn("outcomes",str(f))
        changed = deepcopy(f)
        changed["rules"]["price"]["status"]="cooling"
        self.assertRaises(ValueError,s.accept,changed,dict(source="replay",t=T,decision=digest(changed),at=T+15000))
        for diff in (dict(at=T),dict(source="observed"),dict(t=T+M),dict(decision="0"*64)):
            bad = dict(source="replay",t=T,decision=digest(f),at=T+15000)
            self.assertRaises(ValueError,s.accept,f,dict(bad,**diff))
        feed(s,True)
        self.assertEqual(len(s.events),2)
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"cooling")
        self.assertRaises(ValueError,s.plan,entry(T,True),T+15000)

    def test_freeze_then_score(self):
        s = warm()
        feed(s,True)
        for _ in range(6):feed(s)
        e = s.events[0]
        self.assertTrue(all(g["status"]=="pending" for g in e["outcomes"].values()))
        feed(s)
        self.assertEqual(e["outcomes"]["5"]["status"],"scored")
        self.assertEqual(e["outcomes"]["5"]["signed"],0.)
        self.assertIsNone(e["outcomes"]["5"]["high"])
        step(s,None,s.t+M)
        while s.t<=T+61*M:feed(s)
        self.assertEqual(e["outcomes"]["60"]["status"],"pending")
        feed(s)
        for h in ("15","30","60"):self.assertEqual(e["outcomes"][h]["status"],"missing")
        self.assertEqual(s.summary()["rules"]["flow"]["limits"]["60"]["precision"],None)

    def test_late_witness_does_not_restore_budget(self):
        s = warm()
        feed(s,True,M)
        self.assertEqual(s.quality["unconfirmed"],1)
        self.assertEqual(len(s.windows["price"].active),1439)
        self.assertEqual(s.events[0]["outcomes"]["60"]["status"],"unconfirmed")
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"cooling")
        self.assertEqual(s.count["price"],1)
        s.last=s.t+50000
        self.assertRaises(ValueError,s.plan,entry(s.t),s.t+30000)

    def test_caps_and_midnight(self):
        s = warm()
        s.t = T+1439*M
        feed(s,True)
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"cooling")
        self.assertEqual(s.count["flow"],0)
        for j in (60,120,180):
            while s.t<T+(1439+j)*M:feed(s)
            self.assertEqual(feed(s,True)["rules"]["price"]["status"],"sent")
        while s.t<T+(1439+240)*M:feed(s)
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"budget")

    def test_eligible_history(self):
        s = Stream(T-DAY6,T-M,T-M+DAY6,"replay",PIN)
        s.t = T
        for v in s.windows.values():
            for _ in range(1425):v.advance(0)
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"insufficient")
        self.assertEqual(feed(s,True)["rules"]["flow"]["status"],"sent")

    def test_equal_prices_and_missing(self):
        p = list(range(100,106))
        self.assertAlmostEqual(future(p,-1,5)["signed"],-500)
        self.assertEqual(future([None]+p[1:],1,5)["status"],"missing")
        self.assertFalse(future([1.]*61,1,60)["high"])


class Journal(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        # Only synthetic gaps. Never feed a historical price as an actual input.
        with patch.object(record,"millis",return_value=record.millis()-10*M):
            self.folder = record.create(self.root)

    def test_process_restart_and_exclusion(self):
        with record.journal(self.folder,True) as w:
            with self.assertRaises(BlockingIOError):
                with record.journal(self.folder,True):pass
            result = w.submit(None)
            self.assertGreaterEqual(result["witness"],result["t"]+M)
            self.assertTrue((self.folder/"receipts"/str(result["t"])).exists())
        with self.assertRaises(ValueError):w.submit(None)
        with record.journal(self.folder,anchor=result["head"]) as s:
            self.assertEqual(s.t,result["next_t"])
            self.assertEqual(s.summary()["certified_forward"],0)
            self.assertRaises(ValueError,step,s,None,s.t+M)
        with record.journal(self.folder,True,anchor=result["head"]) as w:
            w.submit(None)
        self.assertRaises(ValueError,record.restore,self.folder,anchor="f"*64)

    def test_returned_maturity_is_a_snapshot(self):
        s = warm()
        w = record.Writer(self.folder,s)
        def fake(folder,t):
            f = record.read(folder/"decisions"/str(t))
            return dict(t=t,source="replay",decision=digest(f),at=t+15005)
        with patch.object(record,"observe",side_effect=fake), patch.object(
                record,"millis",side_effect=lambda:s.t+15000):
            for j in range(8):
                first = w.submit(entry(s.t,burst=(j==0)))
            frozen = first["matured"][0]["outcomes"]
            self.assertEqual(frozen["5"]["status"],"scored")
            self.assertEqual(frozen["15"]["status"],"pending")
            for _ in range(10):
                last = w.submit(entry(s.t))
            self.assertEqual(frozen["15"]["status"],"pending")
            self.assertEqual(last["matured"][0]["outcomes"]["15"]["status"],"scored")
            frozen["5"]["status"]="altered"
            self.assertEqual(s.events[0]["outcomes"]["5"]["status"],"scored")

    def test_rollback_needs_last_anchor(self):
        with record.journal(self.folder,True) as w:
            x = w.submit(None)
            y = w.submit(None)
        for sub in ("decisions","receipts"):
            (self.folder/sub/str(y["t"])).unlink()
        self.assertRaises(ValueError,record.restore,self.folder,True,y["head"])
        self.assertEqual(record.restore(self.folder,anchor=x["head"]).head,x["head"])

    def test_crash_between_files(self):
        with record.journal(self.folder,True) as w:
            with patch.object(record,"observe",side_effect=OSError):
                self.assertRaises(OSError,w.submit,None)
                self.assertRaises(ValueError,w.submit,None)
        self.assertRaises(ValueError,record.restore,self.folder)
        with record.journal(self.folder,True) as w:
            self.assertEqual(len(list((self.folder/"receipts").iterdir())),1)
            w.submit(None)
        self.assertEqual(len(list((self.folder/"receipts").iterdir())),2)

    def test_changes_detected(self):
        with record.journal(self.folder,True) as w:
            a = w.submit(None)
            w.submit(None)
        p = self.folder/"receipts"/str(a["t"])
        orig = p.read_bytes()
        p.write_bytes(orig+b" ")
        self.assertRaises(ValueError,record.restore,self.folder)
        p.write_bytes(orig)
        p.unlink()
        self.assertRaises(ValueError,record.restore,self.folder,True)
        self.assertRaises(ValueError,record.publish,self.folder/"calendar",b"x")

    def test_symlink_refused(self):
        q = self.root/"other"
        q.symlink_to(self.folder)
        self.assertRaises(ValueError,record.restore,q)
        p = self.folder/"receipts"/str(T)
        p.symlink_to(self.folder/"calendar")
        self.assertRaises(ValueError,record.restore,self.folder)

    def test_future_data_cannot_be_relabelled(self):
        fresh = record.create(self.root)
        with record.journal(fresh,True) as w:
            self.assertRaises(ValueError,w.submit,entry(T))
            self.assertRaises(ValueError,w.submit,entry(w.stream.t))
            self.assertRaises(ValueError,w.submit,None)
        self.assertFalse(list((fresh/"decisions").iterdir()))


@unittest.skipUnless((DATA/"e3.json").exists(),"requires private replay files")
class Replay(unittest.TestCase):
    def test_replay(self):
        z,log,tape = exercise()
        self.assertEqual(len(tape.splitlines()),17342)
        self.assertEqual(len(log),342)
        self.assertTrue(all(x["source"]=="replay" for x in log))
        self.assertEqual(z["certified_forward"],0)
        self.assertEqual([z["rules"][k]["limits"]["60"]["hits"] for k in RULES],[23,21])
        self.assertEqual(sum(x["eligible"] for x in z["days"].values()),15016)
        from monitor.phase6e.base import verify
        verify(files(z,log,tape))
