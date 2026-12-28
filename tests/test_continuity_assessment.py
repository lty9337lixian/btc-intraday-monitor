import unittest
from unittest.mock import Mock
from monitor.phase5f.assessment import window,calendar_summary
from monitor.phase5f import trial
from .test_continuity_watch import row,B,T


class Summaries(unittest.TestCase):
    def test_lookback_is_not_backup_time(self):
        readings=[]
        for i in range(4):
            r=row(i)
            m=r["ms"]
            readings.append(dict(r,archive="ok",rtt=96,available_kib=300000,
               lanes={market:[m-12,m-10,m-3] for market in ("spot","perp")},
               pending=int(i==1),jump_equal=int(i==2)))
        current=window(dict(action="db",rows=readings),B)
        self.assertEqual(current["cards"],1)
        self.assertEqual(current["max_extra_ms"],10)
        self.assertEqual(current["pending_samples"],1)
        self.assertEqual(current["receive_ready_age_max_ms"]["spot"],[10,3])
        with self.assertRaisesRegex(ValueError,"unresolved"):
            window(dict(action="raw",rows=readings[:2]),B)
        short=window(dict(action="raw",rows=readings[:3]),B)
        self.assertEqual(short["cards"],0)
        self.assertIsNone(short["max_extra_ms"])

    def test_last_minute_must_be_observed(self):
        rows=[row(i) for i in range(31)]
        rows[-1]["cards"]=rows[-2]["cards"]
        observed={t for r in rows for t,_,_ in r["cards"]}
        self.assertEqual(trial.overdue_cards(rows[0]["ms"],rows[-1]["ms"],observed),[T+600000])
        with self.assertRaisesRegex(ValueError,"minute delay"):
            trial.validate_window(rows,full=True)
        self.assertEqual(trial.overdue_cards(T,T+16999,{}),[])
        self.assertEqual(trial.overdue_cards(T,T+17000,{}),[T])

    def test_shared_endpoint_only_counts_once(self):
        readings=[]
        for i in range(5):
            r=row(i)
            m=T+75010 if i==3 else r["ms"]
            readings.append(dict(r,ms=m,archive="ok",rtt=96,available_kib=300000,
               lanes={market:[m-12,m-10,m-3] for market in ("spot","perp")},
               pending=0,jump_equal=0))
        a=window(dict(action="db",rows=readings[:4]),B)
        b=window(dict(action="raw",rows=readings[3:]),B)
        self.assertEqual((a["cards"],b["cards"]),(1,0))

    def test_consistent_calendar(self):
        a=Mock()
        proof=dict(source_at=T,source_digest=B)
        day="2026-12-25"
        a.status.return_value=dict(asof=T,coverage=proof,source_digest=B,latest=day,days=1,slots=2,cards=1,events=1,missing=1)
        a.review.return_value=dict(coverage=proof,asof=T,mode="first",day=day,calendar={day:[]},
           timing=[dict(type="early")],book=dict(seconds=30,full=0,joint=0),shown=1,due=2,
           first_cutoff=T,slots=2,statuses={"buy":1},reasons={"matched":1},events=[dict(end=T)])
        s=calendar_summary(a,proof)
        self.assertEqual(s["isolated_times"],{"early":1})
        self.assertEqual(s["missing"],1)
        a.review.assert_called_once_with(day,at=T)
        a.status.return_value["source_digest"]="a"*64
        with self.assertRaisesRegex(ValueError,"wrong calendar"):calendar_summary(a,proof)
        a.status.return_value["source_digest"]=B
        a.status.return_value["cards"]=2
        with self.assertRaisesRegex(ValueError,"calendar counts"):calendar_summary(a,proof)
        a.status.return_value["cards"]=1
        a.review.return_value["first_cutoff"]=T-65000
        with self.assertRaisesRegex(ValueError,"advanced"):calendar_summary(a,proof)
        a.review.return_value["first_cutoff"]=T
        a.review.return_value["coverage"]=None
        with self.assertRaisesRegex(ValueError,"advanced"):calendar_summary(a,proof)

    def test_changed_seal_stops_before_reading_calendar(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from monitor.phase5f import assessment as mod
        with TemporaryDirectory() as root:
            s=mod.cold.Store(Path(root).resolve()/"vault")
            path=mod.cold.private(s.root/"trial")/"10.accepted"
            mod.cold.fresh(path,mod.encode(dict(slot=10)))
            archive=Mock()
            with self.assertRaisesRegex(ValueError,"untrusted"):
                mod.report(s,10,B,archive)
            archive.status.assert_not_called()
