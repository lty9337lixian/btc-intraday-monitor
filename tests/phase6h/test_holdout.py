import fcntl
import unittest
from copy import deepcopy
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch,AsyncMock
from monitor.phase6h import custody as c,holdout as h
from monitor.phase6h.base import strict_json,encoded

D=date(2026,12,26)


class Coverage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.history=c.q.read_files("history")
        cls.src=c.q.read_files("holdout")[:3]

    def test_first_day_actual(self):
        report,entries=c.ledger("holdout",self.src)
        self.assertEqual(c.digest(entries[2]),h.FIRST)
        self.assertEqual(entries[2]["checkpoint"],c.ORIGINAL_HEAD)
        a=c.rollup(report,D,1,3,h.FIRST,False)
        self.assertEqual(a,strict_json((c.DOC/"H3_at_delivery.json").read_bytes()))
        self.assertEqual(h.csv_bytes(h.daily(report)),(c.DATA/"daily_coverage.csv").read_bytes())
        self.assertEqual(a["full"]["oi"]["expected"],8068)
        self.assertEqual(a["full"]["oi"]["verified"],0)
        self.assertEqual([a[x] for x in ("due_missing","day_not_closed","bj_complete")],[0,87,0])

    def test_prior_midnight_and_last(self):
        report,_=c.ledger("holdout",self.src)
        self.assertRaises(ValueError,c.rollup,report,date(2026,12,25),1,3,h.FIRST,False)
        for dt,n in ((date(2026,12,27),3),(date(2027,1,24),87)):
            a=c.rollup(report,dt,1,3,h.FIRST,False)
            self.assertEqual(a["due_missing"],n)
            self.assertEqual(a["state"],"await_archive")
            self.assertEqual(a["next_cutoff_bj"],"2026-12-27 08:00")

    def test_loss_of_recorded_day_and_false_seal(self):
        z,_=c.ledger("holdout",self.src)
        for bad in [(0,3,h.FIRST,False),(1,4,h.FIRST,False),(1,3,None,False),(1,3,h.FIRST,True)]:
            self.assertRaises(ValueError,c.rollup,z,D,*bad)

    def test_calendar_and_arithmetic(self):
        z,_=c.ledger("holdout",self.src)
        for k,v in (("scored",True),("archive_count",True),("days_available",1),("start","2026-12-26"),
                    ("last","2027-01-22"),("tail_end","2027-01-24 01:01")):
            self.assertRaises(ValueError,c.account,dict(z,**{k:v}))
        for k in ("perp","spot","oi"):
            copy=deepcopy(z)
            copy["full"][k]["expected"]+=1
            self.assertRaises(ValueError,c.account,copy)
        copy=deepcopy(z)
        copy["full"]["spot"]["not_received"]+=10
        copy["full"]["spot"]["verified"]-=10
        self.assertRaises(ValueError,c.account,copy)

    def test_receipt_tail_and_partial(self):
        with TemporaryDirectory() as tmp:
            d=Path(tmp).resolve()/"evidence"
            _,entries=c.ledger("history",self.history[:6])
            n,a=c.compare(d,entries[:3],write=True,init=True)
            self.assertEqual(n,3)
            n,b=c.compare(d,entries[:4],anchor=a,write=True)
            self.assertEqual(n,4)
            self.assertEqual(entries[3]["checkpoint"],entries[2]["checkpoint"])
            self.assertEqual(entries[5]["checkpoint"]!=entries[2]["checkpoint"],True)
            self.assertEqual(c.compare(d,entries,anchor=b),(4,b))
            self.assertRaises(ValueError,c.compare,d,entries[:3],write=True)
            self.assertRaises(ValueError,c.compare,d,entries,anchor="f"*64,write=True)
            self.assertEqual(len(list(d.iterdir())),4)
            (d/"004.json").unlink()
            self.assertRaises(ValueError,c.compare,d,entries,anchor=b,write=True)
            self.assertFalse((d/"004.json").exists())

    def test_tampered_and_foreign_receipt(self):
        _,entries=c.ledger("holdout",self.src)
        with TemporaryDirectory() as tmp:
            d=Path(tmp).resolve()/"test"
            c.compare(d,entries,write=True,init=True)
            f=d/"002.json"
            before=f.read_bytes()
            f.write_bytes(before+b" ")
            self.assertRaises(ValueError,c.compare,d,entries,write=True)
            f.unlink()
            self.assertRaises(ValueError,c.compare,d,entries)
            f.symlink_to(d/"001.json")
            self.assertRaises(ValueError,c.compare,d,entries)

    def test_oi_missing_vs_no_record(self):
        src=deepcopy(self.history)
        a,b=c.q.source.calendar("history")[:2]
        i=next(i for i,(d,k,v,m) in enumerate(src) if k=="oi" and a in v)
        d,k,v,m=src[i]
        v[a]=False
        del v[a+300000]
        m.update(present=len(v),available=sum(v.values()))
        report,rows=c.ledger("history",src)
        z=c.rollup(report,D,30,90,c.digest(rows[-1]),True)
        self.assertEqual(z["state"],"review_gaps")
        self.assertEqual(z["full"]["oi"],dict(expected=8068,verified=8066,absent=1,
                                               unavailable=1,not_received=0))
        self.assertFalse(report["days"][report["start"]]["complete"])
        self.assertFalse(z["scored"])

    def test_89_vs_90_and_no_auto_score(self):
        a,rows=c.ledger("history",self.history[:89])
        z=c.rollup(a,D,29,89,c.digest(rows[-1]),False)
        self.assertEqual((z["bj_complete"],z["tail"]["perp"]["verified"]),(27,62))
        report,rows=c.ledger("history",self.history)
        self.assertRaisesRegex(ValueError,"final seal lost",c.rollup,report,D,30,90,
                               c.digest(rows[-1]),False)
        for sealed,n,state in ((False,89,"await_seal"),(True,89,"await_seal"),
                               (True,90,"manual_quality_review")):
            z=c.rollup(report,D,30,n,c.digest(rows[n-1]),sealed)
            self.assertEqual(z["state"],state)
            self.assertFalse(z["scored"])

    def test_lost_seal_is_distinct_from_interrupted_initial_seal(self):
        report,entries=c.ledger("history",self.history)
        pre=dict(report,recorded=30,recorded_head=entries[-1]["checkpoint"],sealed=False)
        final=dict(pre,sealed=True)
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()/"evidence"
            _,anchor=c.compare(folder,entries[:89],write=True,init=True)
            with patch.object(c,"FOLDER",folder),patch.object(h,"FIRST",c.digest(entries[2])), \
                 patch.object(c.q,"read_files",return_value=self.history), \
                 patch.object(c,"ledger",return_value=(report,entries)),patch.object(h.g,"snapshot") as snap:
                snap.return_value=(pre,[])
                self.assertRaisesRegex(ValueError,"before seal",h.stage,True,anchor)
                self.assertFalse((folder/"090.json").exists())
                snap.side_effect=[(pre,[]),(final,[])]
                x,_,_=h.stage(True,anchor)
                self.assertEqual(x["state"],"manual_quality_review")
                self.assertTrue((folder/"090.json").is_file())
                snap.side_effect=None
                for update in (False,True):
                    snap.reset_mock()
                    snap.return_value=(pre,[])
                    self.assertRaisesRegex(ValueError,"final seal lost",h.stage,update,x["head"])
                    snap.assert_called_once_with(False,entries[-1]["checkpoint"])
                snap.reset_mock()
                snap.return_value=(final,[])
                self.assertEqual(h.stage(True,x["head"])[0],x)
                snap.assert_called_once_with(False,entries[-1]["checkpoint"])

    def test_completed_day_then_partial_retains_two_independent_receipts(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()/"records"
            expected=[]
            for n in (3,4,5,6):
                report,entries=c.ledger("history",self.history[:n])
                self.assertEqual(entries[:len(expected)],expected)
                old_head=c.digest(expected[-1]) if expected else None
                x,tip=c.compare(folder,entries,anchor=old_head,write=True,init=n==3)
                self.assertEqual(x,n)
                self.assertEqual(tip,c.digest(entries[-1]))
                self.assertEqual(len(list(folder.iterdir())),n)
                expected=entries
            changed=deepcopy(expected)
            changed[3]["input"]["sha256"]="0"*64
            self.assertRaises(ValueError,c.compare,folder,changed,write=True)

    def test_grid_binding(self):
        files=deepcopy(self.src)
        v=files[0][2]
        v[min(v)]=False
        self.assertRaises(ValueError,c.ledger,"holdout",files)

    def test_historical_copy_rehearsal(self):
        z=h.rehearsal()
        self.assertEqual(z,strict_json((h.DOC/"H3_rehearsal.json").read_bytes()))
        self.assertTrue(all(not x["scored"] for x in z["trials"]))
        self.assertEqual([x["bj"] for x in z["trials"]],[0,0,0,0,1,27,27,27,28])


class Boundaries(unittest.TestCase):
    def test_read_only_real_no_request(self):
        with patch.object(h.g,"advance",new_callable=AsyncMock) as download:
            x,z=h.intake(False,h.FIRST)
            download.assert_not_awaited()
        self.assertGreaterEqual(x["archives"],3)
        self.assertFalse(x["scored"])

    def test_lock_contention(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)/"lock"
            with p.open("wb") as holder,patch.object(h,"LOCK",p),patch.object(h,"stage") as step:
                fcntl.flock(holder,fcntl.LOCK_EX|fcntl.LOCK_NB)
                self.assertRaises(BlockingIOError,h.intake,False)
                self.assertRaises(BlockingIOError,h.intake,True)
                step.assert_not_called()

    def test_partial_recovery_and_no_queries_to_future(self):
        v=dict(due_missing=2,head=h.FIRST)
        with patch.object(h,"stage",return_value=(v,{},[1,2,3])) as step, \
             patch.object(h.g,"advance",new_callable=AsyncMock,side_effect=TimeoutError) as advance:
            self.assertRaises(TimeoutError,h.intake,True,h.FIRST)
            advance.assert_awaited_once_with([1,2])
            self.assertEqual(step.call_count,2)
            step.assert_called_with(True,h.FIRST)

    def test_prior_head_checked_before_download(self):
        with patch.object(h.g,"advance",new_callable=AsyncMock) as advance:
            self.assertRaises(ValueError,h.intake,True,"e"*64)
            advance.assert_not_awaited()
