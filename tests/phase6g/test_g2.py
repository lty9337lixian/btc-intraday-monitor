"""No socket, Drive or live study is required to run these tests."""
from copy import deepcopy
from datetime import datetime,timezone
from email.utils import format_datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
from multidict import CIMultiDict
from monitor.phase6g import clockproof as c,minute as m,attest as a
from tests.phase6f.test_pilot import T,ORIGIN,sample,decision,fixture,at
from monitor.phase6e.forward import Stream


def date_text(t):
    return format_datetime(datetime.fromtimestamp(t//1000,timezone.utc),usegmt=True)


def slot(t):
    s=sample(t)
    def x(k):
        v=deepcopy(s[k]["perp"])
        v["date"]=date_text(v.pop("body")["serverTime"])
        return v
    return dict(core=s,pre=x("before"),post=x("after"))


def synthetic():
    stamps = [T+j*60000 for j in range(3)]
    local=dict(version=m.VERSION,warmup=3,certified=0,timing=[])
    replies=[]
    for n,t in enumerate(stamps,1):
        digest=sha256(str(t).encode()).hexdigest()
        text=dict(version=m.VERSION,seq=n,minute=t,sha256=digest)
        raw=m.encoded(text)
        h=sha256(raw).hexdigest()
        local["timing"].append(dict(seq=n,t=t,digest=digest,all_clock_bound_ms=1000,finish_ms=20000))
        replies.append(dict(text,file_sha256=h,size=len(raw),created=t+25000,modified=t+25000,
                            observed=t+30000,owner_only=True,private_root=True,
                            readback_sha256=h,unique_object=sha256(str(n).encode()).hexdigest()))
    return local,replies


class Clock(unittest.TestCase):
    def setUp(self):
        self.slot=slot(T)
        self.frame,self.proof=decision(Stream(T,T+86400000,T+172800000,"observed","0"*64),self.slot["core"])

    def verify(self):
        return c.verify(T,ORIGIN,self.slot,self.frame,self.proof)

    def test_approximate_second_is_accounted(self):
        self.assertGreaterEqual(self.verify()["all_clock_bound_ms"],1100)
        self.assertEqual(c.parse_date(date_text(T+999)),T)

    def test_cache_and_redirect(self):
        h=CIMultiDict(Date=date_text(T))
        self.assertEqual(c.public_stamp(204,h),date_text(T))
        for k,v in (("Age","0"),("Location","elsewhere"),("CF-Cache-Status","HIT"),("Date",date_text(T))):
            z=h.copy()
            z.add(k,v)
            self.assertRaises(ValueError,c.public_stamp,204,z)
        self.assertRaises(ValueError,c.public_stamp,200,h)

    def test_auxiliary_cache_headers(self):
        for k,v in (("Cache-Status","cache; hit"),("X-Cache","HIT from upstream"),
                    ("CDN-Cache-Status","hit"),("X-Cache-Hits","0,1"),("X-Cache-Status","STALE")):
            h=CIMultiDict(Date=date_text(T))
            h.add(k,v)
            self.assertRaises(ValueError,c.public_stamp,204,h)

    def test_external_skew_stale_or_future(self):
        for v in (0,90000):
            self.slot["post"]["date"]=date_text(T+v)
            self.assertRaises(ValueError,self.verify)

    def test_two_sides_disagree(self):
        self.assertRaises(ValueError,c.agreement,[(-600,-500),(0,100),(-1000,1000)])
        self.slot["core"]["before"]["spot"]["body"]["serverTime"]=T+17500
        self.assertRaises(ValueError,self.verify)

    def test_wall_and_monotonic(self):
        self.slot["post"]["end"][1]+=101
        self.assertRaises(ValueError,self.verify)
        self.slot=slot(T)
        self.slot["pre"]["end"]=at(18600)
        self.assertRaises(ValueError,self.verify)

    def test_independent_deadline(self):
        self.slot["core"]["done"]=at(59700)
        self.assertRaises(ValueError,self.verify)

    def test_full_chain_replay(self):
        with TemporaryDirectory() as tmp:
            base=Path(tmp).resolve()
            d=fixture(base)
            cfg=m.config(d,ORIGIN)
            state=m.blank(cfg)
            (base/"schedule").write_bytes(m.encoded(cfg))
            for n in range(1,4):
                t=T+(n+1)*m.M
                (base/str(t)).write_bytes(m.encoded(slot(t)))
                text,_=m.register(cfg,state,n,t,*m.evidence(base,d,n,t))
                (base/f"receipt-{n}.txt").write_bytes(m.encoded(text))
            with patch.object(m.record,"millis",return_value=T+500000):
                z=m.readback(base)
                self.assertEqual(z["warmup"],3)
                f=base/"receipt-2.txt"
                original=f.read_bytes()
                f.write_bytes((base/"receipt-1.txt").read_bytes())
                self.assertRaises(ValueError,m.readback,base)
                f.write_bytes(original)
                q=base/str(T+2*m.M)
                x=m.record.read(q)
                x["core"]["bars"]["perp"]["body"][0][2]="103"
                q.write_bytes(m.encoded(x))
                self.assertRaises(ValueError,m.readback,base)

    def test_sync_late_or_clock_rollback(self):
        stats=self.verify()
        cfg={"base":{"origin":ORIGIN}}
        state={"timeline":[c.extended(self.slot)]}
        for stamp in (at(19499),at(59999),[T+20000,ORIGIN[1]+20200]):
            self.assertRaises(ValueError,m.confirm_sync,cfg,state,stats,stamp)
        m.confirm_sync(cfg,state,stats,at(20100))
        self.assertEqual(stats["synced_ms"],20100)
        self.assertEqual(stats["sync_margin_ms"],60000-20100-stats["all_clock_bound_ms"])

    def test_prev_bound(self):
        x=slot(T)
        args=({"version":m.VERSION},1,T,x,self.frame,self.proof)
        first=m.receipt(*args,"a"*64)
        self.assertNotEqual(first,m.receipt(*args,"b"*64))
        self.assertEqual(set(first),{"seq","minute","sha256","version"})


class Attestation(unittest.TestCase):
    def setUp(self):
        self.local,self.r=synthetic()

    def test_missing_and_simulated(self):
        self.assertEqual(a.assess(self.local,[])["timely"],0)
        report=a.assess(self.local,self.r,simulation=True)
        self.assertEqual(report["timely"],0)
        self.assertEqual(report["certified"],0)
        self.assertTrue(all(v["timely"] for v in report["timing"]))
        self.assertRaises(ValueError,a.assess,self.local,self.r[:2])

    def test_default_simulation_and_required_reconstruction(self):
        self.assertEqual(a.assess(self.local,self.r)["documented"],0)
        self.assertRaises(ValueError,a.assess,self.local,self.r,simulation="")
        with patch.object(m,"readback",return_value=dict(self.local,warmup=4)) as called:
            self.assertRaises(ValueError,a.assess,self.local,self.r,simulation=False)
            called.assert_called_once_with(m.FOLDER)

    def test_local_clock_cannot_be_forged_to_allow_late_read(self):
        self.r[0]["observed"]=T+61000
        for key,value in (("all_clock_bound_ms",-2000),("t",T+1),("seq",True),
                          ("finish_ms",59000),("digest","not-valid")):
            z=deepcopy(self.local)
            z["timing"][0][key]=value
            self.assertRaises(ValueError,a.assess,z,self.r)

    def test_deadline_strict_and_late_read(self):
        row=self.r[0]
        row["observed"]=T+59000
        self.assertFalse(a.verify_one(self.local["timing"][0],row))
        row["observed"]-=1
        self.assertTrue(a.verify_one(self.local["timing"][0],row))
        row["observed"]=T+61000
        row["created"]=row["modified"]=T+59000
        self.assertFalse(a.verify_one(self.local["timing"][0],row))

    def test_repeat_receipt_after_sync(self):
        self.local["version"]=m.REPEAT_VERSION
        for item,x in zip(self.r,self.local["timing"]):
            item["version"]=m.REPEAT_VERSION
            x["synced_ms"]=21500
            raw=m.encoded({k:item[k] for k in ("version","minute","seq","sha256")})
            item["file_sha256"]=item["readback_sha256"]=sha256(raw).hexdigest()
        self.assertEqual(a.assess(self.local,self.r)["timely"],0)
        self.local["timing"][0]["synced_ms"]=28000
        self.assertRaises(ValueError,a.assess,self.local,self.r)

    def test_metadata(self):
        for k,v in (("size",42),("private_root",False),("owner_only",1),("file_sha256","f"*64),
                    ("readback_sha256","f"*64),("minute",T+1),("seq",True),("modified",T+100),
                    ("version","other"),("unique_object","invalid"),("created",True)):
            item=dict(self.r[0],**{k:v})
            self.assertRaises(ValueError,a.verify_one,self.local["timing"][0],item)

    def test_repeat_object_and_order(self):
        self.assertRaises(ValueError,a.assess,self.local,list(reversed(self.r)))
        self.r[2]["unique_object"]=self.r[0]["unique_object"]
        self.assertRaises(ValueError,a.assess,self.local,self.r)
