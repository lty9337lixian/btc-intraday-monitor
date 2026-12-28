"""Offline parser, date, selection, contamination and stability tests."""
import asyncio
from datetime import date
from decimal import Decimal as D
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monitor.phase6f import archives as a, f3 as f, market as m

T = 1797206400000
M = a.M


def bar(i=100,v=1):
    return m.Bar(D(i),D(i),D(v))


def metric(hh,qty="15"):
    return ["2026-12-14 "+hh,"BTCUSDT",qty,"909","1","1","1","1"]


class Calendar(unittest.TestCase):
    def test_calendars(self):
        for study,first,last in [("history","2026-11-16","2026-12-13"),
                                 ("holdout","2026-12-27","2027-01-23")]:
            start,stop,days = a.calendar(study)
            self.assertEqual((f.date6(start),f.date6(stop-M)),(first,last))
            self.assertEqual(len(days),30)
            self.assertEqual(stop-start,28*a.DAY)
            self.assertEqual(len(a.names(study)),90)
        self.assertLess(a.calendar("history")[1]+62*M,a.calendar("holdout")[0]-a.DAY)

    def test_sha_binds_name(self):
        raw = b"ok"
        proof = sha256(raw).hexdigest().encode()+b"  test.zip\n"
        a.verify(raw,proof,"test.zip")
        self.assertRaises(ValueError,a.verify,raw,proof,"other.zip")
        self.assertRaises(ValueError,a.verify,b"edited",proof,"test.zip")
        self.assertRaises(ValueError,a.verify,raw,proof+proof,"test.zip")

    def test_archives_cannot_reopen(self):
        self.assertRaises(ValueError,asyncio.run,a.extend("history"))
        self.assertRaises(ValueError,a.origin,"../")
        self.assertEqual(a.seal("history")["verified"],90)

    def test_truncated_seed_and_symlink(self):
        with TemporaryDirectory() as tmp, patch.object(a,"DATA",Path(tmp).resolve()):
            self.assertRaises(ValueError,a.inventory,"holdout")
            self.assertRaises(ValueError,a.inventory,"holdout",True)
            (a.DATA/"archive_holdout").symlink_to(a.DATA)
            self.assertRaises(ValueError,a.origin,"holdout")

    def test_dates_not_yet_mature(self):
        with patch.object(a,"inventory",return_value=([(date(2099,1,1),"oi","a")],b"")):
            self.assertRaises(ValueError,asyncio.run,a.extend("holdout"))

    def test_cannot_seal_early_even_with_preloaded_files(self):
        from datetime import datetime,timezone
        with patch.object(a,"datetime") as timer, patch.object(a,"inventory",return_value=([],b"")):
            timer.now.return_value = datetime(2027,1,23,23,59,59,tzinfo=timezone.utc)
            self.assertRaises(ValueError,a.seal,"holdout",True)
            timer.now.return_value = datetime(2027,1,24,0,0,tzinfo=timezone.utc)
            a.require_mature(date(2027,1,23))
            self.assertRaises(ValueError,a.require_mature,date(2027,1,24))

    def test_existing_file_must_also_be_mature(self):
        from datetime import datetime,timezone
        with patch.object(a,"datetime") as timer:
            timer.now.return_value = datetime(2026,12,25,23,59,tzinfo=timezone.utc)
            self.assertRaisesRegex(ValueError,"UTC file day not finished",a.inventory,"holdout")
            self.assertRaisesRegex(ValueError,"UTC file day not finished",m.load,"holdout")

    def test_utc_resolution(self):
        z=["","100","100","100","100","3","","300","2","1","100","0"]
        for k,scale in [("spot",1000),("perp",1)]:
            z[0]=str(T*scale)
            z[6]=str((T+M)*scale-1)
            self.assertEqual(m.minute(z,k,T),(T+M,bar(100,-100)))
            self.assertRaises(ValueError,m.minute,z,"spot" if k=="perp" else "perp",T)
            z[6]=str(int(z[6])-1)
            self.assertRaises(ValueError,m.minute,z,k,T)

    def test_oi_shuffled_and_missing(self):
        x = [m.METRICS,metric("00:05:00"),metric("00:00:00","12"),metric("00:15:00","")]
        v = m.parse(iter(x),"oi",T)
        self.assertEqual(v,{T:D(12),T+5*M:D(15),T+15*M:None})
        self.assertRaises(ValueError,m.parse,iter(x+[x[1]]),"oi",T)
        for col,value in [(0,"2026-12-14 00:02:00"),(1,"ETHUSDT"),(2,"0"),(2,"NaN")]:
            z = metric("00:00:00")
            z[col]=value
            self.assertRaises(ValueError,m.interest,z,T)

    def test_age_just_before_and_at_expiry(self):
        oi={T-15*M:D(10),T:D(12),T+5*M:D(2)}
        self.assertEqual(f.context(oi,T+M,D(10))["primary"],"涨增")
        x = f.context(oi,T+2*M,D(-1))
        self.assertEqual((x["grid_ms"],x["age_s"],x["primary"],x["grid"]),(T,120,"缺持仓","跌增"))
        self.assertEqual(f.context(oi,T+5*M,D(1))["grid"],"缺持仓")
        self.assertEqual(f.context(oi,T,D(0))["grid"],"持平")

    def test_select_before_threshold_update_and_cooldown(self):
        z = {T+i*M:bar() for i in range(-1439,121)}
        for i in (1,2,60,61,120):
            z[T+i*M] = bar(100,-2)
        ledger = f.select(z,T,T+120*M)
        self.assertEqual([e["selected"] for e in ledger],[True,False,False,True,False])
        self.assertEqual([e["limit"] for e in ledger],["1"]*5)

    def test_cross_midnight(self):
        start = a.calendar("history")[0]
        z = {start+i*M:bar() for i in range(-1439,1501)}
        for i in (1440,1441,1500):
            z[start+i*M] = bar(100,3)
        ledger = f.select(z,start,start+1500*M)
        self.assertNotEqual(ledger[0]["day"],ledger[1]["day"])
        self.assertEqual([e["selected"] for e in ledger],[True,False,True])

    def test_matching(self):
        old={T-i*M:D(p) for i,p in [(62,10),(65,-10),(70,30),(75,14),(80,10),(360,10)]}
        used=set()
        for offset in (75,80,360):
            self.assertEqual(f.control(T,D(10),old,used),T-offset*M)
        self.assertIsNone(f.control(T,D(10),old,used))
        start=a.calendar("history")[0]
        self.assertIsNone(f.control(start+M,D(10),{start-64*M:D(10)},set()))

    def test_all_path_samples_and_one_minute_delay(self):
        z = {T+i*M:bar() for i in range(1,63)}
        z[T+M]=bar(33)
        z[T+62*M]=bar(101)
        self.assertEqual(f.outcome(z,T),D(100))
        z[T+14*M]=None
        self.assertIsNone(f.outcome(z,T))

    def test_previous_flow_exact_range_and_missing(self):
        z = {T-i*M:bar() for i in range(16)}
        z[T-15*M]=bar(99,999)
        self.assertEqual(f.flows(z,T),D(15))
        self.assertGreater(f.price(z,T),0)
        del z[T-15*M]
        self.assertIsNone(f.price(z,T))
        self.assertEqual(f.joint(1,15,-2),"分歧")
        self.assertEqual(f.joint(1,None,2),"未知")
        self.assertEqual(f.joint(1,-3,-2),"均逆向")

    def test_omissions_are_days(self):
        rows=[dict(day=str(i),continuation_bp=x) for i,x in [(1,1),(1,3),(2,-1),(3,None)]]
        s = f.stats(rows)
        self.assertEqual((s["days"],s["n"],s["mean"],s["low"],s["high"]),(2,3,1,-1,2))
        self.assertTrue(s["sparse"])
        self.assertIsNone(f.stats(rows[:2])["low"])
        self.assertIsNone(f.stats([])["mean"])

    def test_complete_history_reproduction(self):
        report,ledger = f.run("history")
        self.assertEqual((report["events"],report["selected"],report["matched"]),(452,183,162))
        self.assertEqual(report["primary"]["classified"]["缺持仓"],101)
        self.assertEqual(sum(report["days"].values()),183)
        matches = [e["match"] for e in ledger if e["match"]]
        self.assertEqual(len(matches),len(set(matches)))
        self.assertTrue(set(matches).isdisjoint(e["t"] for e in ledger))
        self.assertFalse(any(e["match"] and not e["selected"] for e in ledger))
        f.check(f.DATA/"f3_history.csv",f.csv_bytes(ledger))
        f.check(f.DOC/"F3_history.json",f.encoded(report))
