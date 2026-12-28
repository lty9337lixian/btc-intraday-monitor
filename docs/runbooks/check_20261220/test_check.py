"""Private, offline fixtures for the 20 December acceptance calculations."""
import unittest
from .audit import RELEASE, history_profile, anchor_summary, reconcile, recheck_fields, check_native
from .audit import BEGIN, END, M, DAY, exchange_checks, capacity, validate_history, quality_block


def minute(t, ok=True):
    return dict(end=t,card=None,book=dict(full=ok,seconds=60 if ok else 59))


class Acceptance(unittest.TestCase):
    def test_streak_and_full_missing_denominator(self):
        times=[BEGIN+M,BEGIN+2*M]
        minutes=[minute(t,False) for t in times]
        checks={t:dict(physical=dict(seconds=59,missed={"absent":1},invalid_slots=[slot]))
                for t,slot in zip(times,(59,0))}
        bars={"perp":{t-M:[None]*8+[10000] for t in times}}
        q=quality_block(minutes,checks,[],bars,BEGIN,BEGIN+2*M)
        self.assertEqual((q["valid"],q["total"],q["longest"]),(118,120,2))
        self.assertFalse(q["book_ok"])
        self.assertIsNone(q["both_ok"])
        self.assertEqual(q["peak_public"],2)

    def test_unresolved_never_becomes_zero_shortfall_evidence(self):
        t=BEGIN+M
        row=minute(t,False)
        p=dict(state="jump_equal",count=10000,expected=10000,differences=["0"]*5)
        checks={t:dict(checks=dict(perp=dict(proof=p)))}
        bars={m:{BEGIN:[0]*8+[10000]} for m in ("spot","perp")}
        out=exchange_checks([row],checks,bars)
        self.assertEqual(out["spot"]["unresolved"],[t])
        self.assertNotIn("positive_short",out["spot"]["totals"])
        self.assertEqual(out["perp"]["totals"]["original_batch_equal_and_fresh_count_equal"],1)

    def test_different_sides_cannot_cancel_shortfall(self):
        times=[BEGIN+M,BEGIN+2*M]
        rows=[minute(t) for t in times]
        checks={t:dict(checks={m:dict(proof=dict(state="different",count=n,expected=10,
                     differences=[str(n-10),"0","0","0","0"])) for m in ("spot","perp")})
                for t,n in zip(times,(7,13))}
        bars={m:{t-M:[0]*8+[10] for t in times} for m in ("spot","perp")}
        out=exchange_checks(rows,checks,bars)
        self.assertEqual(out["spot"]["totals"]["positive_short"],3)
        self.assertEqual(out["spot"]["totals"]["positive_excess"],3)
        self.assertEqual(len(out["spot"]["discrepancies"]),2)

    def test_cannot_overstate_history(self):
        rows=[minute(BEGIN+M)]
        rows[0]["card"]=dict(visible=BEGIN+M+15012,markets={"perp":{"side":None}},history=1,threshold=None)
        with self.assertRaisesRegex(ValueError,"p99"):
            validate_history(rows)
        rows[0]["card"]["history"]=0
        self.assertEqual(validate_history(rows),1)

    def test_discontinuous_history_and_wrong_capacity_denied(self):
        with self.assertRaisesRegex(ValueError,"grid"):
            validate_history([minute(BEGIN+2*M)])
        with self.assertRaisesRegex(ValueError,"growth"):
            capacity(dict(checked=BEGIN),dict(checked=BEGIN+5*DAY,archive=dict(state="full")),{})

    def test_unknown_cannot_be_counted_as_a_classified_minute(self):
        records=[]
        for i in range(1427):
            t=BEGIN+(i+1)*M
            eligible=i<1426
            c=dict(result="warming" if eligible else "unknown",history=i,visible=t+15000,
                   threshold=None if eligible else "2",markets=dict(perp=dict(side=1 if eligible else None,net="2")))
            records.append(dict(card=c,end=t))
        self.assertEqual(history_profile(records),dict(checked=1427,with_threshold=1,
                          eligible=0,threshold_without_decision=1,warming=1426))

    def test_complete_push_window_required(self):
        d=[dict(start=BEGIN,stop=END,points=1751)]
        timeline=dict(start=BEGIN,stop=END,bars_by_day=[])
        with self.assertRaisesRegex(ValueError,"WS"):
            check_native(timeline,d)
        timeline["bars_by_day"]=[dict(start=BEGIN,stop=END,spot=1751,perp=1751,both=1751,total=1751,bad=[])]
        check_native(timeline,d)
        timeline["bars_by_day"][0]["perp"]=1750
        with self.assertRaisesRegex(ValueError,"WS"):
            check_native(timeline,d)

    def test_independent_bar_changed_despite_equal_count(self):
        t=BEGIN+M
        b=[BEGIN,"1","1","1","1","10",t-1,"10",3,"6","6"]
        first=dict(count=2,quote="7",buy="3",check=dict(state="different",differences=["1","3","3","3","3"]))
        c=dict(end=t,run="r",markets=dict(perp=first))
        p=dict(end=t,count=3,expected=3,received_by=t+5000,differences=["0"]*5)
        rev=dict(batch_end=t,parent=7,ready=t+6200,proof=p)
        parents={(t,"perp","r"):(t,7,t+5000,t+6000,b)}
        self.assertEqual(recheck_fields(c,"perp",rev,parents,b),([],[]))
        new=b.copy()
        new[5],new[9]="11","7"
        self.assertEqual(recheck_fields(c,"perp",rev,parents,new),([5,9],[]))
        new[10]="7"
        self.assertEqual(recheck_fields(c,"perp",rev,parents,new),([10,5,9],[10]))
        rev["parent"]=8
        with self.assertRaisesRegex(ValueError,"wrong revision"):
            recheck_fields(c,"perp",rev,parents,new)

    def test_id_gaps_between_neighboring_minutes_are_counted_once(self):
        a=dict(end=BEGIN+M,state="jump_equal",left=100,right=105,count=3,skipped=1)
        b=dict(end=BEGIN+2*M,state="jump_equal",left=103,right=108,count=3,skipped=1)
        self.assertEqual(anchor_summary([a,b]),dict(sum_with_boundaries=2,duplicated=1,unseen_ids=1))
        self.assertIsNone(anchor_summary([a,{}]))
        c=dict(end=BEGIN+3*M,state="jump_equal",left=106,right=111,count=3,skipped=1)
        with self.assertRaisesRegex(ValueError,"overlapping"):
            anchor_summary([a,b,c])
        b["left"]=101
        with self.assertRaisesRegex(ValueError,"neighboring"):
            anchor_summary([a,b])

    def test_single_trade_minute_must_have_identical_first_and_last_id(self):
        payload=[dict(end=BEGIN+i*M,state="jump_equal" if gap else "matched",
                      left=left,right=right,count=n,skipped=gap)
                 for i,(left,right,n,gap) in enumerate([(100,104,3,0),(103,106,1,1),(105,109,3,0)],1)]
        with self.assertRaisesRegex(ValueError,"single-trade"):
            anchor_summary(payload)

    def test_same_ratio_cannot_hide_changed_prices(self):
        from .verify import check_prices
        t=BEGIN+M
        r=dict(end=t,event_sha256="event",visible=t+15000,result="buy")
        p=dict(source=["a","b"],published=t+7*M+15005,base="20",last="21")
        cards={t:dict(sha256="event",visible=t+15000,result="buy"),
               t+2*M:dict(sha256="a",visible=t+2*M+15004,markets=dict(perp=dict(open="20.00"))),
               t+7*M:dict(sha256="b",visible=t+7*M+15005,markets=dict(perp=dict(open="21.0")))}
        check_prices(r,p,5,cards)
        with self.assertRaisesRegex(ValueError,"sources"):
            check_prices(r,dict(p,base="40",last="42"),5,cards)

    def test_absence_is_part_of_total(self):
        p=dict(minutes=1,cards=1,points=0,start=BEGIN,stop=BEGIN+M,physical=dict(good=59,
               reasons={"absent":1}),decision_results={})
        snap=dict(manifest=RELEASE,start=BEGIN,stop=BEGIN+M,cards=[1,1,15018],seconds=[59,59],
                  decisions={},ready_by_10s=dict(spot=0,perp=0))
        reconcile(snap,[p])
        snap["seconds"][0]=60
        with self.assertRaisesRegex(ValueError,"independent totals"):
            reconcile(snap,[p])

if __name__=="__main__":
    unittest.main()
