"""Closed-card follow-up projection: cutoff and cross-window checks."""
from contextlib import closing
from copy import deepcopy
from decimal import Decimal, ROUND_CEILING, localcontext
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from monitor.followup import export, report
from monitor.followup_page import page, pct
from monitor.minute_review import build, facts, missing, VERSION, GRACE
from monitor.review_store import ReviewStore
from monitor.storage import DB, encode
from monitor.supply import coverage, inventory
from monitor.supply_source import rows, M, write
from tests.test_review import bar
from tests.test_supply import T


class FollowupTests(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name).resolve()
        with closing(DB(self.root)):
            pass
        self.v=ReviewStore(self.root)
        self.addCleanup(self.v.close)

    def put(self,t,sign=0,price="100",delay=0,kind=None):
        data=bar(t,-50 if sign<0 else 50)
        data[1]=price
        if kind=="zero":
            data=[t-M,"100","100","100","100","0",t-1,"0",0,"0","0","0"]
        marks={m:facts(m,t,dict(seq=1,received=t+1,ready=t+2,raw=data),None) for m in ("spot","perp")}
        if kind=="unavailable":
            marks["perp"]=missing("no_bar")
        c=build(t,marks,[(t-j*M,"1") for j in range(1,1428)] if sign else [])
        c.update(run="x",generated=t+GRACE)
        with self.v.c:
            self.v.c.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (VERSION,t,"x",c["generated"],t+GRACE+1+delay,c["result"],
                 c["markets"]["perp"].get("net"),"50",1,encode(c),"{}"))

    def sample(self,stop=T,at=T+80*M):
        return list(rows(self.root,T-M,stop,at))

    def test_changes_are_price_moves_and_sign_is_separate(self):
        self.put(T,-1)
        self.put(T+M,price="99.9")
        self.put(T+2*M)
        for h,p in ((5,"99"),(15,"101"),(60,"100")):
            self.put(T+(h+2)*M,price=p)
        r=report(self.sample())
        self.assertEqual(len(r["events"]),1)
        results=r["events"][0]["outcomes"]
        self.assertEqual([q["relation"] for q in results.values()],["same","opposite","flat"])
        self.assertEqual(Decimal(results["5"]["price_bp"]),-100)
        self.assertEqual(Decimal(results["5"]["directional_bp"]),100)
        self.assertEqual(results["5"]["start_open_at"],T+M)
        self.assertEqual(results["5"]["end_open_at"],T+6*M)
        self.assertEqual(r["raw"]["sell"]["60"]["flat"],1)
        self.assertEqual(r["raw"]["sell"]["60"]["same"],0)
        self.assertIn("主动卖出异动",page(r))

    def test_one_millisecond_before_visibility_for_every_horizon(self):
        self.put(T,1)
        self.put(T+2*M)
        for h in (5,15,60):
            self.put(T+(h+2)*M,price="100.78",delay=98)
        s=self.sample()
        for h in (5,15,60):
            due=T+(h+2)*M+GRACE
            for diff,reason in ((-1,"pending"),(98,"missing_exit"),(99,"scorable")):
                r=report(s,due+diff)
                data=r["events"][0]["outcomes"][str(h)]
                self.assertEqual(data["state"],reason)
                if diff<99:
                    self.assertLessEqual(set(data),{"end","state","horizon","due","missing"})
                else:
                    self.assertEqual(Decimal(data["price_bp"]),78)
                    self.assertEqual(data["published"],due+99)

    def test_future_event_and_price_not_in_html_or_projection(self):
        self.put(T,-1)
        self.put(T+2*M,-1)
        self.put(T+7*M,price="100.81")
        s=self.sample(T+2*M)
        early=report(s,T+GRACE)
        self.assertFalse(early["events"])
        self.assertNotIn("主动卖出异动",page(early))
        self.assertEqual(len(report(s,T+GRACE+1)["events"]),1)
        t=T+7*M+GRACE
        late=report(s,t)
        self.assertNotIn("100.81",page(late))
        self.assertNotIn("100.81",json.dumps(late))
        self.assertNotIn(next(x["card"]["sha256"] for x in s if x.get("end")==T+7*M),json.dumps(late))
        self.assertIn("100.81",page(report(s,t+1)))

    def test_no_future_dependence_even_with_extra_endpoint_hits(self):
        self.put(T,1)
        self.put(T+2*M,1)
        self.put(T+7*M,1,price="100.3")
        early=T+7*M+GRACE
        original=report(self.sample(at=early))
        later=report(self.sample(),early)
        self.assertEqual(original,later)
        self.assertEqual(len(later["events"]),1)
        self.assertEqual(page(later),page(original))

    def test_missing_does_not_take_neighbor_or_zero(self):
        self.put(T,1)
        for n in (1,3,6,7,8):
            self.put(T+n*M)
        x=report(self.sample())
        case=x["raw"]["all"]["5"]
        self.assertEqual(case["states"],{"missing_entry":1})
        self.assertIsNone(case["mean_price_bp"])
        self.assertEqual(case["flat"],0)
        self.assertIn("起点原卡未见",page(x))

    def test_event_published_at_entry_is_late(self):
        self.put(T,1,delay=M-GRACE-1)
        self.put(T+2*M)
        self.put(T+7*M)
        self.assertEqual(report(self.sample())["raw"]["all"]["5"]["states"],{"late_event":1})

    def test_distinct_missing_price_and_official_zero_trade_endpoint(self):
        self.put(T,1)
        self.put(T+2*M)
        self.put(T+7*M,kind="unavailable")
        self.put(T+17*M,kind="zero")
        r=report(self.sample())
        self.assertEqual(r["raw"]["all"]["5"]["unscored"],1)
        self.assertEqual(r["raw"]["all"]["15"]["flat"],1)
        self.assertEqual(r["raw"]["all"]["15"]["with_empty_endpoint"],1)
        self.assertIn("终点价格不可用",page(r))
        self.assertIn("终点原卡未见",page(r))
        self.assertIn("（零成交）",page(r))

    def test_eligible_minutes_and_physical_evidence(self):
        self.put(T)
        self.put(T+M,kind="unavailable")
        self.put(T+2*M,kind="zero")
        self.put(T+3*M,1)
        s=self.sample(T+4*M)
        r=report(s)
        self.assertEqual((r["eligible"],r["minutes"]),(1,5))
        for reason in ("基准积累","行情未知","零成交","原卡未见"):
            self.assertIn(reason+" 1 分钟",page(r))
        s[1]["physical"]["seconds"]=-1
        with self.assertRaisesRegex(ValueError,"physical"):
            report(s)

    def test_minuscule_changes_do_not_look_flat(self):
        for bp in ("0.005","-0.005","0.00001","-0.00001"):
            self.assertNotIn("0.0000%",pct(bp))
        self.assertEqual(pct("0"),"0.0000%")

    def test_html_rounding_is_independent_of_host_context(self):
        self.put(T,-1)
        x=report(self.sample())
        x["events"][0]["net"]="-31895720.40870"
        default=page(x)
        self.assertIn("-31,895,720.41",default)
        with localcontext() as ctx:
            ctx.rounding=ROUND_CEILING
            self.assertEqual(page(x),default)

    def test_anchor_binds_publication_time_outside_card_digest(self):
        self.put(T,1,delay=10)
        data=self.sample()
        path=self.root/"original.gz"
        with path.open("xb") as dst:
            write(data,dst)
        sig=sha256(path.read_bytes()).hexdigest()
        changed=self.root/"altered.gz"
        data[1]["card"]["visible"]=T+GRACE
        with changed.open("xb") as dst:
            write(data,dst)
        with self.assertRaisesRegex(ValueError,"digest"):
            export(changed,self.root/"bad",T+GRACE,expected_sha256=sig)
        self.assertFalse((self.root/"bad").exists())

    def test_overlaps_and_groups_do_not_inflate_counts(self):
        for i,sign in ((0,1),(1,1),(2,-1),(4,-1)):
            self.put(T+i*M,sign)
        for i in (3,6,7,8,9,11):
            self.put(T+i*M)
        s=self.sample(T+4*M)
        x=report(s)
        self.assertEqual(x["groups"],inventory(iter(s))["clusters"])
        self.assertEqual(x["raw"]["all"]["5"]["total"],4)
        self.assertEqual(x["folded_latest"]["all"]["5"]["total"],3)
        self.assertEqual(x["raw"]["all"]["5"]["overlapping_previous"],3)
        self.assertEqual(x["folded_latest"]["buy"]["5"]["total"],1)
        self.assertEqual(x["folded_latest"]["sell"]["5"]["total"],2)
        self.assertEqual(report(s,T+M+GRACE)["groups"][0]["end"],T)
        self.assertEqual(report(s,T+M+GRACE+1)["groups"][0]["end"],T+M)
        self.assertIn("已有观察区间重叠",page(x))

    def test_empty_result_does_not_report_zero_return(self):
        x=report(self.sample())
        self.assertEqual(x["minutes"],1)
        self.assertEqual(x["statuses"],{"unavailable":1})
        self.assertEqual(x["raw"]["all"]["60"]["total"],0)
        self.assertIsNone(x["raw"]["all"]["60"]["mean_directional_bp"])
        self.assertIn("后续价格变化无样本",page(x))

    def test_source_corruption_or_late_cutoff_rejected(self):
        self.put(T,1)
        self.put(T+7*M,price="99")
        s=self.sample()
        original=deepcopy(s)
        for at in (T-M-1,T+80*M+1,False):
            with self.assertRaises(ValueError):
                report(s,at)
        self.assertEqual(s,original)
        with self.assertRaises(ValueError):
            report(s[:-1])
        q=next(x for x in s if x.get("end")==T+7*M)
        q["card"]["markets"]["perp"]["open"]="100"
        with self.assertRaises(ValueError):
            report(s)

    def test_decimal_context_and_cross_midnight(self):
        self.put(T,1)
        self.put(T+2*M,price="99")
        self.put(T+7*M,price="101")
        s=self.sample()
        with localcontext() as ctx:
            ctx.prec=7
            x=report(s)
        self.assertEqual(x,report(s))
        self.assertGreater(Decimal(x["raw"]["buy"]["5"]["mean_price_bp"]),Decimal("202.02"))

    def test_utc_day_group_rollover_matches_supply_denominators(self):
        midnight=T//86400000*86400000
        for t in (midnight-M,midnight):
            self.put(t,1)
        self.put(midnight+2*M)
        self.put(midnight+7*M,price="100.5")
        s=list(rows(self.root,midnight-2*M,midnight+M,midnight+10*M))
        days=report(s)["utc_days"]
        pinned=coverage(inventory(s))["utc_days"]
        self.assertEqual(len(days),2)
        self.assertEqual([d["minutes"] for d in days.values()],[1,2])
        self.assertEqual([d["folded_latest"]["5"]["total"] for d in days.values()],[0,1])
        for key,d in days.items():
            for group in ("raw","folded_latest"):
                for h,v in d[group].items():
                    for metric in ("total","mature","scorable","unscored"):
                        self.assertEqual(v[metric],pinned[key]["hits"][group][h][metric])

    def test_export_has_no_scripts_remote_resources_or_silent_overwrite(self):
        self.put(T,1)
        path=self.root/"sealed.gz"
        with path.open("xb") as dst:
            write(self.sample(),dst)
        sig=sha256(path.read_bytes()).hexdigest()
        r=export(path,self.root/"a",expected_sha256=sig)
        export(path,self.root/"b",expected_sha256=sig)
        with self.assertRaises(FileExistsError):
            export(path,self.root/"a",expected_sha256=sig)
        self.assertEqual(sig,sha256(path.read_bytes()).hexdigest())
        receipt=json.loads((self.root/"a"/"manifest.json").read_bytes())
        for name in ("review.html","observations.json","manifest.json"):
            self.assertEqual((self.root/"a"/name).read_bytes(),(self.root/"b"/name).read_bytes())
            if name!="manifest.json":
                self.assertEqual(receipt["files"][name],sha256((self.root/"a"/name).read_bytes()).hexdigest())
        html=page(r)
        for word in ("<script","http://","https://","<details open"):
            self.assertNotIn(word,html)
        self.assertIn("default-src 'none'",html)
