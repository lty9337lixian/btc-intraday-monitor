"""Offline 5C1: natural denominators, publication cutoffs and outcome-independent pairs."""
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from monitor.minute_review import build, facts, VERSION
from monitor.review_detail import usable
from monitor.review_store import ReviewStore
from monitor.rules import bucket
from monitor.storage import DB, encode
from monitor.supply import (coverage, export, inventory, later_decision, pairing, load)
from monitor.supply_source import (DECISION_VERSION, M, S, decision, depth, followup, rows,
                                   write, window)
from tests.test_review import bar

T=1797148800000//S*S


def label_input(t,direction=1):
    return dict(label=dict(base="100",end="101",input_ids=[1,2],directional_change=direction*.01),
                observed=t+14*S+2,
                prices=[[i,t+offset*S,o,"100","40","4000","2000",t+offset*S,t+offset*S+1]
                        for i,offset,o in ((1,2,"100"),(2,14,"101"))])


def decision_body(t,group):
    month=datetime.fromtimestamp(t/1000,timezone.utc).strftime("%Y-%m")
    def market(buy):
        return dict(q="100",buy=str(buy),delta=str(2*buy-100),ratio=(2*buy-100)/100,
                    price="100",change=.01)
    return dict(cutoff=t+10000,written=t+10100,
                market={"perp":market(75),"spot":market(35 if group=="opp" else 65)},
                stratum=[month,1,0,0],book_60s=.12)


class SupplyTests(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.db=DB(self.root)
        self.addCleanup(self.db.close)
        self.v=ReviewStore(self.root)
        self.addCleanup(self.v.close)

    def card(self,t,hit=False,delay=0,zero=None):
        empty=[t-M,"100","100","100","100","0",t-1,"0",0,"0","0","0"]
        items={m:facts(m,t,dict(received=t+2000,ready=t+2050,seq=1,raw=empty if m==zero else bar(t,50)),None)
               for m in ("spot","perp")}
        c=build(t,items,[(t-j*M,"1") for j in range(1,1428)] if hit else [])
        c.update(run="a",generated=t+15000)
        with self.v.c:
            self.v.c.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                             (VERSION,t,"a",t+15000,t+15001+delay,c["result"],"50","50",1,encode(c),"{}"))

    def point(self,t,g="opp"):
        self.db.record(DECISION_VERSION,t,g,t+12*S,0,decision_body(t,g),False)

    def event(self,t,**kwargs):
        return inventory(rows(self.root,t-M,t,kwargs.get("at",t+80*M)))

    def test_downtime_and_midnight_count_the_full_grid(self):
        x=inventory(rows(self.root,T-10*M,T+10*M,T+80*M))
        report=coverage(x)
        self.assertEqual((report["minutes"],report["cards"],report["points"],report["both_on_time"]),
                         (20,0,4,0))
        self.assertEqual(report["physical"]["longest_bad_seconds"],1200)
        self.assertEqual(report["bands"]["unknown"]["minutes"],20)
        self.assertEqual(sum(z["points"] for z in report["utc_days"].values()),4)
        self.assertIsNone(report["top_cut"])

    def test_asof_visibility_and_natural_deadline(self):
        self.card(T,True)
        self.assertIsNone(self.event(T,at=T+15000)["minutes"][0]["card"])
        self.assertEqual(self.event(T,at=T+15001)["minutes"][0]["card"]["result"],"buy")
        with self.assertRaises(ValueError):
            self.event(T,at=T+14999)
        for start,stop in ((T,T),(T+1,T+2*M),(T,T+4321*M)):
            with self.assertRaises(ValueError):
                window(start,stop,T+4400*M)

    def test_later_open_is_t_plus_one_not_current_or_nearest(self):
        self.card(T,True)
        self.card(T+M)
        self.card(T+7*M)
        self.card(T+8*M)
        before=self.event(T,at=T+7*M+14999)
        self.assertEqual(before["minute_followup"][0]["state"],"pending")
        self.assertEqual(self.event(T,at=T+7*M+15000)["minute_followup"][0]["state"],
                         "missing_entry_exit")
        self.assertEqual(self.event(T)["minute_followup"][0]["state"],"missing_entry")
        self.card(T+2*M)
        after=self.event(T,at=T+7*M+15001)
        self.assertEqual([x["state"] for x in after["minute_followup"]],["scorable","pending","pending"])
        self.assertEqual(after["minutes"],before["minutes"])
        self.assertNotIn("followup",after["minutes"][0])

    def test_late_event_cannot_be_assessed_as_observable(self):
        self.card(T,True,45000)
        self.card(T+2*M)
        self.card(T+7*M)
        self.assertEqual(self.event(T)["minute_followup"][0]["state"],"late_event")

    def test_zero_trade_market_or_endpoint_preserves_empty_state(self):
        self.card(T,zero="perp")
        self.card(T+M,zero="spot")
        self.card(T+2*M,zero="perp")
        r=inventory(rows(self.root,T-M,T+M,T+20*M))
        self.assertEqual(coverage(r)["results"],{"empty":1,"warming":1})
        self.assertIsNone(r["minutes"][0]["card"]["markets"]["perp"]["bps"])
        self.assertEqual(r["minutes"][0]["card"]["markets"]["perp"]["count"],0)

    def test_fold_counts_are_not_added_to_raw(self):
        for t in (T,T+M,T+3*M):
            self.card(t,True)
        result=inventory(rows(self.root,T-M,T+3*M,T+9*M))
        hits=coverage(result)["minute_hits"]
        self.assertEqual([r["length"] for r in result["clusters"]],[1,2])
        self.assertEqual(hits["raw"]["5"]["total"],3)
        self.assertEqual(hits["folded_latest"]["5"]["total"],2)
        self.assertEqual(hits["folded_latest"]["5"]["mature"],1)
        self.assertEqual(hits["raw"]["15"]["mature"],0)

    def test_late_label_and_future_market_data_do_not_change_pair(self):
        for offset,kind in ((0,"opp"),(12,"same"),(24,"same")):
            self.point(T+offset*S,kind)
        a=inventory(rows(self.root,T-M,T+24*S,T+25*S))
        self.assertEqual(a["pairing"]["pairs"],[[T,T+12*S]])
        self.assertEqual(a["pair_followup"][0]["state"],"pending")
        b=inventory(rows(self.root,T-M,T+24*S,T+41*S),a["pairing"])
        self.assertEqual(b["pair_followup"][0]["state"],"unscored")
        self.assertEqual(b["decisions"],a["decisions"])
        self.assertEqual(len(b["pairing"]["unpaired"]),1)
        with self.assertRaisesRegex(ValueError,"locked"):
            inventory(rows(self.root,T-M,T+24*S,T+41*S),dict(a["pairing"],pairs=[]))

    def test_label_dates_revision_identity_and_direction(self):
        self.point(T)
        later=label_input(T)
        with self.db.conn:
            self.db.conn.executemany("INSERT INTO bars(id,t,o,c,volume,quote,buy,received,ready,market) "
                                    "VALUES(?,?,?,?,?,?,?,?,?,'perp')",later["prices"])
            self.db.conn.execute("INSERT INTO labels VALUES(?,?,?,?)",
                                 (DECISION_VERSION,T,later["observed"],encode(later["label"])))
        at=T+14*S+2
        self.assertEqual(self.event(T,at=at-3)["decision_followup"][0]["state"],"pending")
        self.assertEqual(self.event(T,at=at-1)["decision_followup"][0]["state"],"unpublished_label")
        self.assertEqual(self.event(T,at=at)["decision_followup"][0]["state"],"scorable")
        with self.db.conn:
            self.db.conn.execute("INSERT INTO bars(id,t,o,c,volume,quote,buy,received,ready,market) "
                                 "VALUES(3,?,'99','100','40','4000','2000',?,?,'perp')",(T+14*S,at+1,at+2))
        d=decision(self.db.conn,T,at)
        self.assertEqual(followup(self.db.conn,T,at+2)["prices"][1][0],2)
        for key,value in (("base","95"),("input_ids",[1,3]),("directional_change",-.01)):
            fake=deepcopy(later)
            fake["label"][key]=value
            self.assertEqual(later_decision(T,d,fake,at)["state"],"label_mismatch")
        self.assertEqual(later_decision(T,d,later,at-1)["state"],"invalid_observation")

    def test_gap_and_late_decision_never_restore_eligibility(self):
        self.db.record(DECISION_VERSION,T,"gap",T+12*S,0,{"reason":"offline","cutoff":T+10000},False)
        self.assertIsNone(self.event(T)["decisions"][0]["decision"])
        self.point(T+S)
        self.assertIsNone(decision(self.db.conn,T+S,T+S+10099))
        x=list(rows(self.root,T,T+S,T+2*S))
        next(r for r in x if r["kind"]=="decision")["decision"]["written"]=T+S+12001
        with self.assertRaises(ValueError):
            inventory(x)

    def test_physical_samples_do_not_replace_proof(self):
        marks={}
        for t in range(T-M,T,1000):
            x=dict(sampled=t+3,generation="g",u=t,exchange=t,received=t,
                   bid10=1,ask10=1,i10=0,coverage=[11,11])
            self.db.second(t,x)
            marks[str(t)]=[t+3,t+4,"g",t]
            self.assertTrue(usable(t,x,marks[str(t)],T+15000))
        z,raw=depth(self.db.conn,T,marks)
        self.assertEqual((z["seconds"],z["full"],z["bins"],raw["seconds"]),(60,True,12,60))
        marks[str(T-1000)][1]=T+15001
        self.assertFalse(usable(T-1000,x,marks[str(T-1000)],T+15000))
        z,raw=depth(self.db.conn,T,marks)
        self.assertEqual((z["seconds"],z["full"],z["bins"],raw["seconds"]),(59,False,11,60))

    def test_reject_incomplete_or_mixed_grid(self):
        body=list(rows(self.root,T-M,T,T+80*M))
        for damaged in (body[:-1],body+[body[-1]],[body[0],*body[2:]],body[:2]+body[1:]):
            with self.assertRaises(ValueError):
                inventory(damaged)
        self.card(T)
        body=list(rows(self.root,T-M,T,T+80*M))
        body[1]["card"]["visible"]=T+81*M
        with self.assertRaises(ValueError):
            inventory(body)

    def test_publication_asof_changes_only_later_evidence(self):
        self.card(T)
        self.v.clock=lambda:T+M+200
        raw=[bar(T+M-i*M,50) for i in (3,2,1,0)]
        self.v.archive("a","perp_bar",2,T+M,T+M+100,None,raw)
        self.v.clock=lambda:T+M+300
        checks=[dict(end=r[6]+1,state="pending") for r in raw]
        self.v.archive("a","perp_check",2,T+M,T+M+250,2,checks)
        first=self.event(T,at=T+M+299)
        second=self.event(T,at=T+M+300)
        self.assertEqual(first["minutes"],second["minutes"])
        self.assertEqual(first["later"][0]["checks"]["perp"]["proof"]["state"],"awaiting_check")
        self.assertEqual(second["later"][0]["checks"]["perp"]["proof"]["state"],"pending")

    def test_deterministic_read_only_export(self):
        self.card(T,True)
        self.point(T)
        before=self.db.conn.total_changes,self.v.c.total_changes
        src=self.root/"source.jsonl.gz"
        with src.open("xb") as f:
            write(rows(self.root,T-M,T,T+80*M),f)
        left,right=self.root/"first",self.root/"second"
        self.assertEqual(export(src,left),export(src,right,left/"pairing.json"))
        self.assertEqual((left/"manifest.json").read_bytes(),(right/"manifest.json").read_bytes())
        with self.assertRaises(FileExistsError):
            export(src,left)
        self.assertEqual(before,(self.db.conn.total_changes,self.v.c.total_changes))
        self.assertEqual(len(list(load(src))),4+62)

    def test_original_pilot_pair_identities(self):
        fixture=Path(__file__).with_name("fixtures")/"pilot.json"
        if not fixture.exists():
            self.skipTest("offline pilot fixture is not part of the server candidate")
        def epoch(date):
            return int(datetime.fromisoformat(date.replace("Z","+00:00")).timestamp()*1000)
        decisions={}
        expected=[]
        for date,f,s,q,p,rv,med,group,partner,*_ in json.loads(fixture.read_bytes())["events"]:
            t=epoch(date)
            if group=="opp":
                expected.append([t,epoch(partner)])
            decisions[t]=dict(result=group,stratum=list(bucket(t,f,p,rv,med)),
                              market={"perp":{"ratio":f},"spot":{"ratio":s}})
        result=pairing(decisions,epoch("2026-09-01T00:00Z")-S,epoch("2026-12-01T00:00Z")-S)
        self.assertEqual((len(decisions),len(expected)),(526,103))
        self.assertEqual(result["pairs"],expected)


    def test_stale_clock_and_untrusted_fence_only_count_physical(self):
        for slot,(reason,late) in enumerate((("startup",False),("clock",False),(None,True),(None,False))):
            end=T+slot*M
            marks={}
            for t in range(end-M,end,1000):
                x=dict(sampled=t+3,generation="g",u=t,exchange=t,received=t,
                       bid10=1,ask10=1,i10=0,coverage=[11,11])
                self.db.second(t,x)
                marks[str(t)]=[t+3,t+4,"g",t]
            self.v.clock=lambda:end+(17001 if late else 15001)
            self.v.freeze("a",end,dict(depth=marks,at=end+15000,reason=reason,dropped=[],expected={}))
            r=coverage(self.event(end))
            self.assertEqual(r["physical"]["good"],60)
            self.assertEqual(r["bands"]["all"]["seconds"],60 if slot==3 else 0)

    def test_card_tampering_and_injected_future_fields(self):
        self.card(T)
        a=list(rows(self.root,T-M,T,T+80*M))
        for changes in ({"result":"buy"},{"followup":{"observed":T+90*M}},{"sha256":"f"*64},
                        {"threshold":"1"}):
            src=deepcopy(a)
            c=src[1]["card"]
            c.update(changes)
            if "sha256" not in changes:
                c["sha256"]=sha256(encode({k:v for k,v in c.items() if k not in ("visible","sha256")}).encode()).hexdigest()
            with self.assertRaises(ValueError):
                inventory(src)
        src=deepcopy(a)
        src[1]["card"]["markets"]["perp"]["net"]="-10"
        with self.assertRaises(ValueError):
            inventory(src)

    def test_late_or_contradictory_revision(self):
        self.card(T)
        a=list(rows(self.root,T-M,T,T+80*M))
        x=dict(end=T,state="matched",received_by=T+5000,max_ready=T+1000,count=2,expected=2,
               skipped=0,differences=["0"]*5,left=1,right=4,sources=["ws"],digest="d"*64)
        a[1]["revision"]={"spot":dict(seq=3,parent=3,ready=T+6000,batch_end=T,proof=x)}
        self.assertEqual(coverage(inventory(a))["last_states"]["spot"]["matched"],1)
        for changes in (dict(max_ready=T+90*M),dict(received_by=T+90*M),dict(skipped=1,right=5),
                        dict(differences=["0","1","0","0","0"]),dict(tape_v1=[1,T+8000])):
            a[1]["revision"]["spot"]["proof"]=dict(x,**changes)
            with self.assertRaises(ValueError):
                inventory(a)

    def test_market_and_book_types_directions_locks(self):
        self.point(T)
        a=list(rows(self.root,T-M,T,T+80*M))
        fixed=inventory(a)["pairing"]
        for update in (dict(book=999),dict(input_hash="bad"),dict(result="same",stratum=None)):
            b=deepcopy(a)
            b[2]["decision"].update(update)
            with self.assertRaises(ValueError):
                inventory(b)
        b=deepcopy(a)
        b[2]["decision"]["market"]["spot"]["q"]="-1"
        with self.assertRaises(ValueError):
            inventory(b)
        b=deepcopy(a)
        b[2]["decision"]["book"]=.01
        with self.assertRaisesRegex(ValueError,"locked"):
            inventory(b,fixed)
        a[1]["book"]["full"]=50
        with self.assertRaises(ValueError):
            inventory(a)

    def test_physical_damage_and_missing_bar_isolated(self):
        self.card(T)
        with self.db.conn:
            self.db.conn.execute("INSERT INTO seconds VALUES(?,1,'{')",(T-1000,))
        self.v.clock=lambda:T+5500
        self.v.archive("a","spot_check",5,T,T+5000,4,[{"end":T,"state":"boundary"}])
        r=coverage(self.event(T))
        self.assertEqual(r["physical"]["reasons"],{"absent":59,"invalid_json":1})
        self.assertEqual(r["last_states"]["spot"],{"missing_parent":1})

    def test_no_prior_check_when_newer_bar_is_unverified(self):
        self.card(T)
        self.v.clock=lambda:T+5000
        self.v.archive("a","spot_bar",1,T,T+3000,None,[bar(T-i*M) for i in (3,2,1,0)])
        self.v.clock=lambda:T+6000
        self.v.archive("a","spot_check",1,T,T+5500,1,[dict(end=T,state="boundary")])
        self.assertEqual(coverage(self.event(T))["last_states"]["spot"],{"boundary":1})
        self.v.clock=lambda:T+M+5000
        self.v.archive("a","spot_bar",2,T+M,T+M+3000,None,[bar(T+M-i*M) for i in (3,2,1,0)])
        quality=coverage(self.event(T))
        self.assertEqual(quality["last_states"]["spot"],{"awaiting_check":1})
        self.assertEqual(quality["amendments"]["spot"]["later_checks"],0)

    def test_input_availability_distinct_from_baseline(self):
        d=decision_body(T,"quiet")
        self.db.record(DECISION_VERSION,T,"gap",0,0,dict(d,reason="insufficient_baseline"),False)
        result=coverage(self.event(T))
        self.assertEqual((result["both_on_time"],result["both_decidable"]),(1,0))

    def test_source_replaced_after_read_and_missing_terminal_slot(self):
        a=list(rows(self.root,T-M,T,T+80*M))
        with self.assertRaisesRegex(ValueError,"grid"):
            inventory(a[:-2]+a[-1:])
        src=self.root/"input.gz"
        with src.open("xb") as f:
            write(a,f)
        expected=sha256(src.read_bytes()).hexdigest()
        def replace(data):
            (self.root/"second").write_bytes(b"unrelated")
            (self.root/"second").replace(src)
            return coverage(data)
        with patch("monitor.supply.coverage",side_effect=replace):
            export(src,self.root/"report")
        manifest=json.loads((self.root/"report"/"manifest.json").read_bytes())
        self.assertEqual(manifest["source_sha256"],expected)
