"""Generation proof tests. In-memory observations, private test vault, no transport."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monitor.phase5f import acceptance as a, cold, trial, wire
from tests.test_continuity_watch import T,row


class Acceptance(unittest.TestCase):
    def setUp(self):
        root=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.s=cold.Store(root/"vault")
        self.f=cold.private(self.s.root/"trial")
        self.slot=trial.beijing_day(T)
        self.enterContext(patch.object(cold,"timestamp",return_value=row(100)["ms"]))
        self.db,self.raw,self.report=[k*64 for k in "abc"]
        self.proof=dict(scope="full",anchor=self.db,raw=self.raw,source_at=row(32)["ms"],
                        raw_at=row(46)["ms"],times={"review":[row(32)["ms"],row(33)["ms"]]})
        self.verify=self.enterContext(patch.object(a.release,"verify_restored",return_value=self.proof))
        cold.fresh(self.f/"first-day",wire.encode(self.slot))
        self.baseline=self.make("before",0,30)
        self.leg("databases","db",31,44,self.db,self.proof["source_at"],kind="db")
        self.leg("raw","raw",45,54,self.raw,self.proof["raw_at"])
        self.after=self.make("after",55,85)

    def make(self,action,start,end,**updates):
        item=dict(action=action,slot=self.slot,baseline=getattr(self,"baseline",None),
                  rows=[row(i) for i in range(start,end+1)],result={})
        item.update(updates)
        return trial.store_result(self.f,item)

    def leg(self,channel,action,start,end,anchor,stamp,**updates):
        result=dict(anchor=anchor,at=stamp,**updates)
        receipt=self.make(action,start,end,result=result)
        cold.fresh(self.f/f"{self.slot}-{channel}.ok",wire.encode(dict(digest=receipt,anchor=anchor)))

    def seal(self,after=None):
        return a.seal(self.s,self.slot,self.db,self.raw,self.report,after or self.after)

    def test_good_stable_and_next_day_rechecked(self):
        r=self.seal()
        self.assertEqual(r,self.seal())
        self.assertIsNone(r["gap_free"])
        self.assertEqual(len(r["windows"]),4)
        args=(self.f,self.slot+1,"databases","x",dict(binding=row(0)["binding"]),False)
        trial.permit(*args)
        with self.assertRaisesRegex(ValueError,"identity changed"):
            trial.permit(*args[:4],dict(binding="e"*64),False)
        self.verify.side_effect=ValueError("bad content")
        with self.assertRaisesRegex(ValueError,"bad content"):trial.permit(*args)
        with self.assertRaises(ValueError):trial.permit(self.f,self.slot+2,*args[2:])

    def test_weak_flag_fails(self):
        cold.fresh(self.f/f"{self.slot}.accepted",wire.encode(dict(slot=self.slot,restored=True)))
        with self.assertRaises((ValueError,KeyError)):
            trial.permit(self.f,self.slot+1,"db","x",{},False)

    def test_no_pair_or_wrong_transfer(self):
        for changes in (dict(scope="two"),dict(raw="a"*64),dict(anchor="d"*64),
                        dict(times={"t":[row(33)["ms"],row(47)["ms"]]}),
                        dict(raw_at=row(80)["ms"])):
            with patch.dict(self.proof,changes),self.assertRaises(ValueError):self.seal()
        self.assertFalse((self.f/f"{self.slot}.accepted").exists())

    def test_wrong_or_damaged_evidence(self):
        mixed=[dict(row(i),binding="a"*64) for i in range(55,86)]
        for ref in [self.baseline,self.make("after",55,80),self.make("after",32,62),
                    self.make("after",55,85,rows=mixed),self.make("after",55,85,baseline="e"*64),
                    self.make("after",55,85,slot=self.slot+1)]:
            with self.assertRaises(ValueError):self.seal(ref)
        path=self.f/(self.after+".json")
        item=json.loads(path.read_bytes())
        item["result"]["unauthorised"]=True
        path.write_bytes(wire.encode(item))
        with self.assertRaises(ValueError):self.seal()

    def test_one_retry_across_both_channels(self):
        for kind in ("databases","raw"):
            cold.fresh(self.f/f"{self.slot}-{kind}",b"original")
        cold.fresh(self.f/f"{self.slot}-databases.retry",b"retry")
        with self.assertRaisesRegex(ValueError,"exhausted"):
            trial.permit(self.f,self.slot,"raw","x",{},True)

    def test_overnight_baseline_stops_before_copy(self):
        midnight=(self.slot+1)*86400000-8*3600000
        i=(midnight-T)//20000
        ref=self.make("before",i-15,i+15,baseline=None)
        with patch.object(cold,"timestamp",return_value=midnight+400000),self.assertRaisesRegex(
                ValueError,"cross-day"):
            trial.read_baseline(self.f,ref)

    def test_cross_window_cards_and_tail(self):
        with self.assertRaisesRegex(ValueError,"unrelated"):
            self.seal(self.make("after",61,91))
        rows=[row(i) for i in range(55,86)]
        for x in rows:
            for card in x["cards"]:
                if card[0]==row(54)["cards"][0][0]:card[1]+=5
        with self.assertRaisesRegex(ValueError,"changed card"):
            self.seal(self.make("after",55,85,rows=rows))
