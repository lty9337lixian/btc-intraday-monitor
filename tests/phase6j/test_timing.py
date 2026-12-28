"""All fault cases are synthetic or in-memory edits. Never connect to the exchange."""
import asyncio
import unittest
from unittest.mock import patch
from monitor.phase6j import base as b,timing as t,report as r,probe


def point(ms):
    return [ms,ms*t.UNIT]


def tick(i,trade,delay=0):
    return [i,trade,trade,"MARKET",point(trade+delay)]


class SlotTests(unittest.TestCase):
    h=point(10000)
    rows=[tick(101,19999),tick(102,20000),tick(103,29999),tick(104,30000)]

    def test_boundaries(self):
        self.assertEqual(t.limits(self.h,0),(20000,30000,33000*t.UNIT))
        self.assertEqual(t.inspect(self.rows,self.h,0),
                         dict(status="ok",left=0,right=3,n=2,jumps=0,other=0))
        self.assertIsNone(t.inspect(self.rows[:-1],self.h,0))
        self.assertIsNone(t.inspect(self.rows[:-1]+[tick(104,30000,3000)],self.h,0))
        self.assertEqual(t.inspect(self.rows[:-1]+[tick(104,30000,2999)],self.h,0)["status"],"ok")

    def test_edges(self):
        for change,tag in ((self.rows[1:],"no_left"),(self.rows[1:3]+[tick(104,30000)],"no_left"),
                           (self.rows[:-1]+[tick(105,30000)],"jump"),
                           (self.rows[:1]+self.rows[2:],"jump"),
                           ([self.rows[0],tick(102,30002)],"empty")):
            self.assertEqual(t.inspect(change,self.h,0)["status"],tag)
        batch=[list(v) for v in self.rows]
        batch[2][3]="ADL"
        self.assertEqual(t.inspect(batch,self.h,0)["other"],1)

    def test_wire(self):
        row=dict(s="BTCUSDT",e="trade",X="MARKET",T=100,E=101,t=5)
        self.assertEqual(t.parse(row,point(110))[0],5)
        for change in (dict(X="unknown"),dict(s="ETHUSDT"),dict(e="aggTrade"),dict(T=102),
                       dict(t=True),dict(E=5101),dict(E=0)):
            with self.assertRaises(ValueError):
                t.parse(dict(row,**change),point(110))
        with self.assertRaises(ValueError):
            t.parse(row,point(70000))
        self.assertFalse(t.ordered(self.rows,tick(105,29999)))
        self.assertFalse(t.ordered(self.rows,tick(104,30000)))

    def test_receipts(self):
        q=dict(sent=point(1),received=None,paint=None)
        for k,ms in (("anything",12),("paint",12),("received",3001)):
            with self.assertRaises(ValueError):
                t.accept(q,k,point(ms))
        t.accept(q,"received",point(5))
        for k,ms in (("received",7),("paint",4),("paint",3001)):
            with self.assertRaises(ValueError):
                t.accept(q,k,point(ms))
        t.accept(q,"paint",point(3000))

    def test_clock(self):
        attempt=dict(begin=point(1000),end=point(1100),server_ms=1060)
        pre=[attempt,dict(attempt,server_ms=None)]
        post=[dict(attempt,server_ms=1050)]*2
        self.assertEqual(t.bounds(pre,post,[point(1000)]),[-150,160])
        self.assertIsNone(t.bounds(pre,[pre[1]]*2,[point(1000)]))
        self.assertIsNone(t.bounds(pre,[dict(attempt,server_ms=1550)]*2,[point(1000)]))
        self.assertIsNone(t.bounds(pre,post,[point(1000),[1210,1100*t.UNIT]]))
        with self.assertRaises(ValueError):
            t.bounds(pre,[dict(attempt,end=point(3501))]*2,[point(1000)])
        self.assertEqual(t.stats([None,None]),dict(n=0,median=None,p95=None,max=None))
        self.assertEqual(t.stats(range(1,21))["p95"],19)

    def test_clock_response_failures(self):
        from unittest.mock import AsyncMock,MagicMock
        for headers,code in (({},200),({"Age":"0"},200),({"X-Cache":"HIT"},200),
                             ({"CF-Cache-Status":"STALE"},200),({"Location":"x"},200),({},302)):
            client=MagicMock()
            http=client.get.return_value.__aenter__.return_value
            http.status=code
            http.headers=headers
            http.content.read=AsyncMock(return_value=b'{"serverTime":1020}')
            http.content.at_eof.return_value=True
            with patch.object(probe,"proxy",return_value=None),patch.object(probe,"now",side_effect=[
                    point(1000),point(1100),point(1101)]):
                sample=asyncio.run(probe.server_time(client,None))
            self.assertIs(client.get.call_args.kwargs["allow_redirects"],False)
            self.assertEqual(sample["server_ms"],None if headers or code!=200 else 1020)

    def test_cutoff_after_disorder(self):
        data=r.recording()
        end=data["slots"][0]["check"]["right"]+1
        data["ticks"]=data["ticks"][:end]
        data["disorder"]=data["ticks"][-1][:]
        data["terminal"]="out_of_order"
        for s in data["slots"][1:]:
            s.update(check=dict(status="out_of_order"),done=data["stop"],sent=None,received=None,paint=None)
        info,rows=r.summarize(data)
        self.assertEqual(info["status"],dict(ok=1,out_of_order=11))
        self.assertEqual(info["valid_ms"]["read_done"]["n"],1)
        self.assertIsNone(rows[-1]["read"])

    def test_missing_connection(self):
        data=dict(version="6J2-v1",protocol=t.PIN,attempt=point(1),stop=point(200),
                  handshake=None,pre=[],post=[],ticks=[],invalid_acks=0,terminal="expired",disorder=None,
                  slots=[dict(index=i,check=dict(status="expired"),done=point(100+i),sent=None,
                              received=None,paint=None,human=None) for i in range(12)])
        result,rows=r.summarize(data)
        self.assertEqual(result["status"],{"expired":12})
        self.assertEqual(result["valid"],0)
        self.assertIsNone(rows[0]["start_utc"])
        self.assertTrue(all(v["n"]==0 for v in result["valid_ms"].values()))

    def test_missing_witness_and_ack(self):
        data=r.recording()
        for v in data["pre"]:
            v["server_ms"]=None
        data["slots"][2].update(received=None,paint=None)
        info,rows=r.summarize(data)
        self.assertIsNone(info["clock_ms"])
        self.assertIsNone(rows[0]["event_read_high"])
        self.assertEqual(info["valid_ms"]["read_received"]["n"],11)
        self.assertEqual(info["all_receipts"]["paint"],11)
        self.assertIsNone(rows[2]["sent_received"])

    def test_altered_evidence(self):
        for k,v in (("human",point(1)),("paint",point(1)),("received",None),("index",True),
                    ("check",dict(status="timeout"))):
            data=r.recording()
            data["slots"][1][k]=v
            with self.assertRaises(ValueError):
                r.validate(data)
        with patch.object(r,"SAMPLE","0"*64),self.assertRaises(ValueError):
            r.recording()
        with patch.object(probe.Sample,"run",side_effect=AssertionError("network disabled")),self.assertRaises(ValueError):
            asyncio.run(probe.once())

    def test_replay(self):
        info=r.run()
        self.assertEqual(info["ticks"],5079)
        self.assertEqual(info["status"],dict(ok=12))
        self.assertEqual(info["valid_receipts"],dict(sent=12,received=12,paint=12,human=0))
        self.assertIsNone(info["human_elapsed_ms"])
        self.assertEqual(info["clock_ms"],[-286,1285])
        self.assertEqual(info["valid_ms"]["read_paint"]["median"],11.3709)
        self.assertEqual(info["valid_ms"]["end_T"]["max"],1321)
