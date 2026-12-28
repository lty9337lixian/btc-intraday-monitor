"""No networking or new archive writes. Simulate incomplete days and interruptions."""
from copy import deepcopy
from datetime import date
import fcntl
import unittest
from unittest.mock import AsyncMock,patch
from monitor.phase6j import calendar as cal,intake as ins
from monitor.phase6h import holdout as h, custody as c

PLAN=c.q.source.names("holdout")


def fake(n,day="2026-12-27"):
    due=sum(d<date.fromisoformat(day) for d,_,_ in PLAN)-n
    data=dict(archives=n,recorded_files=n,head=str(n),utc_recorded=n//3,due_missing=due,
              next_utc=str(PLAN[n][0]),next_kind=PLAN[n][1],basis_utc=day,sealed=False)
    return data,{},PLAN[n:]


class Continuation(unittest.TestCase):
    def setUp(self):
        clock=patch.object(ins,"now",return_value="2026-12-27T12:00:00.000+00:00")
        self.clock=clock.start()
        self.addCleanup(clock.stop)

    def test_partial_and_unavailable(self):
        for n in (3,4,5,6):
            error=ValueError(ins.MISSING) if n<6 else None
            task=AsyncMock(side_effect=error)
            with patch.object(h,"stage",side_effect=[fake(3),fake(3),fake(n)]) as stage, \
                 patch.object(h.g,"advance",task):
                item=ins.advance("3")
                task.assert_awaited_once_with(PLAN[3:6])
                self.assertEqual(stage.call_count,3)
                self.assertEqual(item["status"],"http_404" if n<6 else "received")
                self.assertEqual(item["added"],n-3)
                self.assertEqual(item["after"]["head"],str(n))

    def test_fail_closed(self):
        for error in (ValueError("checksum mismatch"),ValueError("unavailable public archive page 403"),
                      ValueError(ins.MISSING+" "),OSError("no network")):
            with patch.object(h,"stage",side_effect=[fake(3),fake(3),fake(4)]) as stage, \
                 patch.object(h.g,"advance",AsyncMock(side_effect=error)),self.assertRaises(type(error)):
                try:
                    ins.advance("3")
                finally:
                    self.assertEqual(stage.call_count,3)

    def test_no_early_attempt(self):
        with patch.object(h,"stage",side_effect=[fake(6),fake(6)]),patch.object(h.g,"advance") as call:
            result=ins.advance("6")
            self.assertEqual(result["status"],"nothing_due")
            self.assertFalse(result["scored"])
            call.assert_not_called()

    def test_preflight_crossing_can_never_write(self):
        self.clock.return_value="2026-12-26T23:59:59.997+00:00"
        with patch.object(h,"stage",return_value=fake(3)) as stage,patch.object(h.g,"advance") as call:
            self.assertRaisesRegex(ValueError,"UTC date changed",ins.advance,"3")
            stage.assert_called_once_with(False,"3")
            call.assert_not_called()

    def test_clock_advance(self):
        # A date boundary after preflight must not grow the initial batch.
        self.clock.side_effect=["2026-12-27T23:59:59.995+00:00","2026-12-28T00:00:01.000+00:00"]
        with patch.object(h,"stage",side_effect=[fake(3),fake(3,"2026-12-28"),fake(6,"2026-12-28")]), \
             patch.object(h.g,"advance",AsyncMock()) as call:
            outcome=ins.advance("3")
            call.assert_awaited_once_with(PLAN[3:6])
            self.assertEqual(outcome["after"]["due_missing"],3)
            cal.check_receipt(outcome,ins.PROTOCOL,fake(3)[0],fake(6,"2026-12-28")[0])

    def test_stale_receipt(self):
        with patch.object(h,"stage",return_value=fake(5)) as stage,patch.object(h.g,"advance") as call:
            self.assertRaises(ValueError,ins.advance,"3")
            self.assertEqual(stage.call_count,1)
            call.assert_not_called()

    def test_common_lock(self):
        with h.LOCK.open("rb") as fp,patch.object(ins,"advance") as call:
            fcntl.flock(fp,fcntl.LOCK_SH|fcntl.LOCK_NB)
            self.assertRaises(BlockingIOError,ins.update,h.FIRST)
            call.assert_not_called()


class Calendar(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.seed=c.q.read_files("holdout")[:3]
        cls.report,cls.entries=c.ledger("holdout",cls.seed)

    def test_utc_midnight(self):
        t=cal.BEGIN+8*60*cal.M
        stamp=cal.utc_of(t)
        self.assertEqual(str(stamp),"2026-12-27")
        source={(stamp,"oi"):{t:True},(cal.utc_of(t-1),"perp"):{t:False}}
        self.assertEqual(cal.counts(source,"perp",[t])["unavailable"],1)
        self.assertEqual(cal.counts(source,"oi",[t])["verified"],1)
        self.assertEqual(cal.counts(source,"oi",[t+300000])["absent"],1)
        self.assertEqual(cal.counts(source,"spot",[t])["not_received"],1)

    def test_dates(self):
        s=c.rollup(self.report,date(2026,12,27),1,3,h.FIRST,False)
        pairs=list(cal.files_by_day(s,self.entries))
        self.assertEqual([sum(x["state"]==k for x in pairs) for k in
                         ("verified_pair","due_not_local","not_closed")],[3,3,84])
        self.assertEqual(pairs[-1]["cutoff_bj"],"2027-01-24 08:00")
        self.assertIsNone(pairs[3]["usable"])
        with self.assertRaises(ValueError):
            list(cal.files_by_day(dict(s,due_missing=0),self.entries))

    def test_deduplicated_oi(self):
        cal.audit(self.seed,self.report)
        obj=deepcopy(self.report)
        obj["full"]["oi"].update(verified=1,not_received=8067)
        self.assertRaises(ValueError,cal.audit,self.seed,obj)

    def test_synthetic_partial_and_complete(self):
        # Synthetic boolean grids only, never outcome data.
        files=[]
        for i,(d,k,_) in enumerate(PLAN):
            zero=(d-date(1970,1,1)).days*cal.DAY
            offset=0 if k=="oi" else 1
            slots={zero+(j+offset)*cal.M:True for j in range(0,1440,5 if k=="oi" else 1)}
            files.append((d,k,slots,dict(utc=str(d),kind=k)))
            if i+1 in (4,5,6,9,89,90):
                report,_=c.q.report("holdout",files)
                cal.audit(files,report)
                expectation={4:0,5:0,6:0,9:1,89:27,90:28}
                self.assertEqual(report["days_available"],expectation[i+1])
                if i+1==6:
                    self.assertEqual(report["days"]["2026-12-27"]["coverage"]["oi"]["verified"],99)
                if i+1==90:
                    self.assertEqual(report["full"]["oi"]["verified"],8068)
                    self.assertEqual(report["tail"]["perp"]["verified"],62)
                    self.assertFalse(report["scored"])
