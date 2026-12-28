"""5C3 uses pinned local captures, including endpoints shared by consecutive batches."""
from copy import deepcopy
from decimal import localcontext
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from monitor.cohort_review import publish, review, thin, trade_checks
from monitor.supply_source import M, rows, write
from monitor.supply import inventory, coverage
from monitor.storage import DB
from monitor.review_store import ReviewStore
from tests import test_followup as fixture
from tests.test_supply import T, decision_body, DECISION_VERSION


class CohortReview(TestCase):
    put = fixture.FollowupTests.put

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.db = DB(self.root)
        self.v = ReviewStore(self.root)
        self.addCleanup(self.v.close)
        self.addCleanup(self.db.close)
        self.a,self.b,self.c,self.at = T-2*M,T,T+9*M,T+85*M
        self.i = 0

    def pin(self, data):
        self.i += 1
        path = self.root/f"{self.i}.gz"
        with path.open("xb") as fp:
            write(data,fp)
        return path,sha256(path.read_bytes()).hexdigest()

    def batch(self, a=None, b=None, at=None):
        return self.pin(rows(self.root,a or self.a,b or self.c,at or self.at))

    def split(self):
        return [self.batch(self.a,self.b),self.batch(self.b,self.c)]

    def view(self, sources, **kw):
        return review(sources,self.a,self.c,self.at,**kw)

    def test_join_invariant_to_cut_and_extension_hits(self):
        for i in (0,1,2,5,6,8,10,13,62):
            self.put(T+i*M,-1)
        r,q,m = self.view(self.split())
        same,w,n = self.view([self.batch()])
        self.assertEqual((r,m,q["combined"]),(same,n,w["combined"]))
        self.assertEqual(r["raw"]["all"]["5"]["total"],6)
        self.assertEqual(r["folded_latest"]["all"]["5"]["total"],3)
        self.assertEqual(r["chronological"]["5"]["accepted"],[T,T+5*M])
        self.assertEqual(r["chronological"]["5"]["overlapping_previous"],0)
        self.assertEqual(len(r["events"]),6)

    def test_absent_card_and_unknown_price_are_distinct(self):
        from monitor.followup_page import page
        self.put(T,1)
        self.put(T+2*M,kind="unavailable")
        r,_,_=self.view(self.split())
        for h in ("5","15","60"):
            q=r["events"][0]["outcomes"][h]
            self.assertEqual(q["missing"],dict(entry="price_unavailable",exit="card_unavailable"))
        self.assertIn("起点价格不可用、终点原卡未见",page(r))

    def test_endpoints_are_not_new_signals(self):
        self.put(self.c+M,1)
        r,q,m = self.view(self.split())
        self.assertEqual(r["events"],[])
        self.assertEqual(r["minutes"],11)
        self.assertEqual(q["combined"]["physical"]["total"],660)
        self.assertEqual(m["events"],[])
        self.assertIsNone(r["chronological"]["5"]["mean_price_bp"])

    def test_endpoint_mismatch_even_if_other_part_is_valid(self):
        self.put(T+M,1)
        early=list(rows(self.root,self.a,self.b,self.at))
        early_index=next(x for x in early if x.get("end")==T+M)
        for value in (None,dict(early_index["card"],visible=early_index["card"]["visible"]+1)):
            early_index["card"]=value
            with self.assertRaisesRegex(ValueError,"endpoint mismatch"):
                self.view([self.pin(early),self.batch(self.b,self.c)])

    def test_gaps_duplicates_truncation_and_changed_clock_rejected(self):
        x,y=self.split()
        for sources in ([x],[y],[y,x],[x,x,y],[x,self.batch(self.b+M,self.c)],
                        [x,self.batch(self.b-M,self.c)],[x,self.batch(self.b,self.c,self.at+1)],[]):
            with self.assertRaises(ValueError):
                self.view(sources)

    def test_external_pin_and_grid(self):
        x,y=self.split()
        with self.assertRaisesRegex(ValueError,"changed snapshot"):
            self.view([(x[0],y[1]),y])
        x[0].write_bytes(x[0].read_bytes()[:-1])
        with self.assertRaisesRegex(ValueError,"changed snapshot"):
            self.view([x,y])
        data=list(rows(self.root,self.a,self.c,self.at))
        with self.assertRaises(ValueError):
            self.view([self.pin(data[:-1])])
        with self.assertRaises(ValueError):
            review([y],self.b,self.b+8*1440*M,self.at)

    def test_non_overlap_reserves_missing_and_never_looks_ahead(self):
        self.put(T,1)
        self.put(T+M,-1)
        self.put(T+3*M)
        self.put(T+8*M)
        r,q,m=self.view(self.split())
        self.assertEqual(r["raw"]["all"]["5"]["scorable"],1)
        self.assertEqual(r["chronological"]["5"]["scorable"],0)
        self.assertEqual(r["chronological"]["5"]["withheld"],1)
        self.assertEqual(m["chronological"]["5"],[T])
        self.assertNotIn("outcomes",m["events"][0])

    def test_late_event_not_admitted_to_chronological(self):
        self.put(T,1,delay=M-15001)
        self.put(T+M,1)
        r,q,m=self.view(self.split())
        self.assertEqual(r["chronological"]["5"]["late"],1)
        self.assertEqual(m["chronological"]["5"],[T+M])
        self.assertEqual(thin([],15),[])

    def test_pairing_recomputed_across_boundary(self):
        for i,d in ((0,"opp"),(5,"same")):
            t=T+i*M
            self.db.record(DECISION_VERSION,t,d,t+3600000,0,decision_body(t,d),False)
        r,q,m=self.view(self.split())
        self.assertEqual(m["pairing"]["pairs"],[[T,T+5*M]])
        self.assertEqual(q["combined"]["pairs"]["total"],1)
        self.assertEqual(q["combined"]["pairs"]["scorable"],0)
        self.assertEqual(q["combined"]["decision_results"],{"same":1,"opp":1})
        self.assertEqual(self.view([self.batch()])[2],m)

    def test_locked_identity_and_no_outcome_inclusion(self):
        self.put(T,1)
        _,_,lock=self.view(self.split())
        self.put(T+2*M)
        self.put(T+7*M,price="100.4")
        r,q,_=self.view(self.split(),locked=lock)
        self.assertEqual(r["raw"]["all"]["5"]["scorable"],1)
        wrong=deepcopy(lock)
        wrong["events"][0]["event_sha256"]="a"*64
        with self.assertRaisesRegex(ValueError,"membership"):
            self.view(self.split(),locked=wrong)

    def test_quality_keeps_unknown_checks(self):
        self.put(T,1)
        r,q,_=self.view(self.split())
        self.assertEqual(q["first_and_later"]["perp"]["totals"]["unresolved"],11)
        self.assertEqual(q["availability"]["all"]["neither"],11)
        self.assertEqual(q["event_availability"]["all"]["neither"],1)
        expected=coverage(inventory(rows(self.root,self.a,self.c,self.at)))
        self.assertEqual(q["combined"],expected)

    def test_generation_deadline_not_visibility_deadline(self):
        from monitor.storage import encode
        self.put(T,1)
        records=list(rows(self.root,self.a,self.c,self.at))
        line=next(x for x in records if x.get("end")==T and x["kind"]=="minute")
        c=line["card"]
        c["visible"]=T+18051
        self.assertEqual(len(self.view([self.pin(records)])[0]["events"]),1)
        c["generated"]=T+18050
        def sign():
            body={k:v for k,v in c.items() if k not in ("sha256","visible")}
            c["sha256"]=sha256(encode(body).encode()).hexdigest()
        sign()
        with self.assertRaisesRegex(ValueError,"late card"):
            self.view([self.pin(records)])
        c.update(result="unknown",compare=None)
        c["markets"]={k:dict(grade="unknown",reason="deadline",side=None) for k in ("spot","perp")}
        sign()
        self.assertEqual(self.view([self.pin(records)])[0]["statuses"]["unknown"],1)
        line["book"]["seconds"]=1
        with self.assertRaisesRegex(ValueError,"late card"):
            self.view([self.pin(records)])

    def test_inconsistent_label_or_price_identity(self):
        from tests.test_supply import label_input
        self.db.record(DECISION_VERSION,T,"opp",T+3600000,0,decision_body(T,"opp"),False)
        data=list(rows(self.root,self.a,self.c,self.at))
        point=next(x for x in data if x["kind"]=="decision" and x["end"]==T)
        for ids in ([1,1],[True,2],[0,2],[1,2.0]):
            f=point["followup"]=label_input(T)
            f["label"]["input_ids"]=ids
            f["prices"][0][0],f["prices"][1][0]=ids
            with self.assertRaises(ValueError):
                self.view([self.pin(data)])
        point["followup"]=label_input(T)
        self.assertEqual(self.view([self.pin(data)])[1]["combined"]["events"]["scorable"],1)

    def test_export_repeatable_without_overwriting(self):
        self.put(T,1)
        a,b=self.root/"A",self.root/"B"
        args=(self.split(),self.a,self.c,self.at)
        with localcontext() as ctx:
            ctx.prec=6
            one=publish(*args,a)
        self.assertEqual(one,publish(*args,b))
        for key,h in one["files"].items():
            self.assertEqual(sha256((a/key).read_bytes()).hexdigest(),h)
            self.assertEqual((a/key).read_bytes(),(b/key).read_bytes())
        with self.assertRaises(FileExistsError):
            publish(*args,a)
        self.assertEqual(one,json.loads((a/"manifest.json").read_bytes()))
