import unittest
from datetime import date
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from io import BytesIO
from zipfile import ZipFile
from monitor.phase6i import base as b, sampling as s, minutes as m, audit as a
from monitor.phase6i.base import M,DAY,DAYS
from monitor.phase6h import trade_paths as tape

Z=b.epoch(DAYS[0])
T=Z+10*M
BAR=(D(100),D(102),D(99),D(101))
PAST={T-i*M:BAR for i in range(1,6)}


def event(time,seq,px=b"100",qty=b"1000",amt=b"100000",sell=False):
    return time,seq,px,qty,amt,sell


def basic(t=T):
    return [event(t-1,1),event(t,2),event(t+1999,3),event(t+2000,4)]


def candidate(t=T):
    return next(s.windows(basic(t),t,1))


class Sampling(unittest.TestCase):
    def test_interval(self):
        data=basic()
        data[2]=event(T+1999,3,qty=b"500",amt=b"50000",sell=True)
        row=next(s.windows(data,T,1))
        self.assertEqual((row["gross"],row["net"],row["n"]),(150000,50000,2))
        self.assertEqual(row["imbalance"],D(1)/3)
        self.assertEqual(row["right"],T+2000)

    def test_gap_either_boundary(self):
        for i in (1,2,3):
            data=[event(x[0],x[1]+int(j>=i)) for j,x in enumerate(basic())]
            self.assertEqual(next(s.windows(data,T,1))["reason"],"id_gap")

    def test_stale_empty_and_balanced(self):
        for data,reason in ((basic()[:-1],"unbracketed"),(basic()[1:],"unbracketed"),
                            ([event(T-1,1),event(T+2000,2)],"empty"),
                            ([event(T-1001,1)]+basic()[1:],"stale"),
                            ([event(T-1,1),event(T+999,2),event(T+2000,3)],"stale"),
                            (basic()[:2]+[event(T+1999,3,sell=True),basic()[-1]],"balanced")):
            self.assertEqual(next(s.windows(data,T,1))["reason"],reason)

    def test_quote_crosscheck(self):
        x=basic()
        x[1]=event(T,2,amt=b"9")
        with self.assertRaises(ValueError):
            list(s.windows(x,T,1))

    def test_exact_limits(self):
        for extra,reason in [({"p2":D("100.005"),"gross":D(100000)},"chosen"),
                             ({"p2":D("99.99499")},"moved"),({"gross":D("99999.99")},"light"),
                             ({"right":T+3000,"delay":1000},"chosen"),
                             ({"right":T+3001,"delay":1001},"late")]:
            row=dict(candidate(),**extra)
            self.assertEqual(s.decide(row,PAST,Z,Z),reason)

    def test_cannot_use_partial_bar(self):
        self.assertEqual(s.decide(candidate(),{**PAST,T-M:None,T:BAR},Z,Z),"past_missing")
        v=candidate()
        self.assertEqual(s.decide(v,{**PAST,T:None},Z,Z),"chosen")
        self.assertEqual(v["history_bp"],D(300))
        self.assertEqual((v["start"],v["end"]),(T+M,T+6*M))

    def test_rounding_and_utc(self):
        r=candidate(T+30000)
        self.assertEqual(s.decide(r,PAST,Z,Z),"chosen")
        self.assertEqual(r["start"],T+2*M)
        self.assertEqual(s.decide(candidate(Z),{},Z,Z),"warmup")
        back=Z+DAY-5*M
        self.assertEqual(s.decide(candidate(back),{back-i*M:BAR for i in range(1,6)},Z,Z),"tail")

    def test_spacing(self):
        self.assertEqual(s.decide(candidate(),PAST,Z,T+1),"overlap")
        self.assertEqual(s.decide(candidate(),PAST,Z,T),"chosen")

    def test_not_using_future(self):
        a=candidate()
        c=candidate()
        self.assertEqual(s.decide(a,PAST,Z,Z),s.decide(c,{**PAST,T+M:None,T+2*M:BAR},Z,Z))
        self.assertEqual(a,c)

    def test_trade_clock(self):
        template=b"1,100,1000,100000,%d,false\n"
        for times in ((Z-1,),(Z+DAY,),(Z,Z)):
            data=[tape.HEADER]+[template%j for j in times]
            with self.assertRaises(ValueError):
                list(s.stream(iter(data),Z,{"trades":0,"id_jumps":0}))

    def test_small_strata(self):
        rows=[dict(ms=str(T),day="a",side="buy",n="16",size="large",outcome="along"),
              dict(ms=str(T+10000),day="a",side="buy",n="20",size="small",outcome="still")]
        self.assertEqual(a.contrast(rows,"bin")["diff_pp"],100)
        self.assertIsNone(a.contrast(rows,"exact")["diff_pp"])

    def test_zero_vs_missing(self):
        flat=(D(99),)*4
        self.assertEqual(s.span({T+i*M:flat for i in range(5)},T),0)
        self.assertIsNone(s.span({T+i*M:flat for i in range(4)},T))


class Inputs(unittest.TestCase):
    def packet(self,rows,entry="BTCUSDT-1m-2026-12-13.csv"):
        buf=BytesIO()
        with ZipFile(buf,"w") as z:
            z.writestr(entry,",".join(m.market.KL)+"\n"+"\n".join(rows))
        raw=buf.getvalue()
        return raw,(b.stamp(raw)+"  "+m.name(DAYS[0])).encode()

    def test_minute_checks(self):
        row=f"{Z},100,100,100,100,2,{Z+M-1},200,2,1,100,0"
        packet=self.packet([row])
        self.assertEqual(m.read(DAYS[0],*packet)[Z],(D(100),)*4)
        for body in (self.packet([row,row]),self.packet([row],"wrong.csv"),
                     self.packet([row.replace("100,100,100","100,90,100")]),(packet[0],b"broken")):
            self.assertRaises(ValueError,m.read,DAYS[0],*body)

    def test_paths_and_preservation(self):
        for n in ("../other/any","../"+b.NAME+"/../escape","/root","tests/phase6i/./invalid"):
            self.assertRaises(ValueError,b.loc,n)
        with TemporaryDirectory() as tmp, patch.object(b,"DATA",Path(tmp).resolve()):
            p=b.DATA/"present"
            p.write_bytes(b"original")
            q=b.DATA/"not-created"
            self.assertRaises(ValueError,b.deliver,{q:b"new",p:b"conflict"},True)
            self.assertFalse(q.exists())
            self.assertEqual(p.read_bytes(),b"original")
            q.symlink_to(p)
            self.assertRaises(ValueError,b.deliver,{q:b"original"},True)
            self.assertRaises(ValueError,b.deliver,{b.DATA.parent/"other":b"original"},True)
