import json
from pathlib import Path
from unittest.mock import patch
import unittest
from monitor.phase5e import health

class Health(unittest.TestCase):
    def setUp(self):
        path=Path(__file__).resolve().parents[1]/"docs/runbooks/phase5e_20261225/observation.json"
        self.s=json.loads(path.read_text())["telemetry"]
        self.t=self.s["end_ms"]

    def test_real_capacity(self):
        r=health.evaluate(self.s,self.t)
        self.assertEqual(r,{"level":1,"alerts":["原始盘口按压力预算不足七天"]})
        self.s["archive"]["bytes"]=3*health.GIB
        self.assertEqual(health.evaluate(self.s,self.t)["level"],0)

    def test_stalls(self):
        for path,value in [(("latest_card",0),self.t-150000),(("lanes","perp",2),self.t-31000),
                           (("lanes","spot",0),self.t-31000),(("clock","rtt"),2100),
                           (("seconds_count",),None),(("run","at"),self.t-16000),
                           (("archive","state"),"full"),(("valid_seconds",),0),
                           (("free",),6*health.GIB),(("last_decision",1),"gap"),
                           (("sizes","review"),health.GIB),(("manifest",),"x"),
                           (("pid",),True),(("same_process",),False)]:
            with self.subTest(path=path):
                x=json.loads(json.dumps(self.s));ref=x
                for k in path[:-1]:ref=ref[k]
                ref[path[-1]]=value
                self.assertEqual(health.evaluate(x,self.t)["level"],2)

    def test_invalid_records(self):
        self.s["archive"]["bytes"]=3*health.GIB
        for path,value in [(("last_decision",1),None),(("last_clock_gaps",),None),
                           (("last_clock_gaps",),["gap"]),(("last_decision",0),self.t-70),
                           (("sizes","review"),0),(("sizes","trades"),0),
                           (("clock","at"),self.s["run"]["start"]-1),
                           (("lanes","spot",1),self.t-29000),(("restarts",),None)]:
            with self.subTest(path=path):
                x=json.loads(json.dumps(self.s));ref=x
                for k in path[:-1]:ref=ref[k]
                ref[path[-1]]=value
                self.assertEqual(health.evaluate(x,self.t)["level"],2)

    def test_bad_snapshot_cannot_poison_restart_detection(self):
        self.s["archive"]["bytes"]=3*health.GIB
        x=self.s.copy()
        del x["restarts"]
        with patch.object(health,"millis",return_value=self.t),patch.object(health,"query",side_effect=[x,self.s,self.s,self.s]):
            prev,r=health.check_once()
            self.assertEqual((prev,r["level"]),(None,2))
            prev,r=health.check_once(prev)
            self.assertEqual((prev,r["level"]),(self.s,0))
            prev,r=health.check_once(x)
            self.assertEqual((prev,r["level"]),(self.s,2))
            self.assertEqual(health.check_once(prev)[1]["level"],0)

    def test_unobservable(self):
        with patch.object(health,"query",side_effect=TimeoutError()):
            self.assertEqual(health.check_once(self.s)[1]["level"],2)
        for value in (None,{},[],self.s):
            self.assertEqual(health.evaluate(value,self.t+400000)["level"],2)

    def test_restart_and_quota(self):
        r=health.evaluate(self.s,self.t,dict(self.s,pid=1234))
        self.assertIn("进程发生变更，核对交接缺口",r["alerts"])
        self.s["sizes"]["trades"]=4*health.GIB
        self.assertEqual(health.evaluate(self.s,self.t)["level"],2)
