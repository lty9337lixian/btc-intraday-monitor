"""Fixed custody receipt, independent of later appended source pairs."""
from html.parser import HTMLParser
from unittest import TestCase
from unittest.mock import patch
from monitor.phase6j import base as b,calendar as cal,coverage as cov,intake as ins
from monitor.phase6h import custody as c


class Observation(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.local=c.q.read_files("holdout")[:3]
        cls.saved=b.strict_json(b.locked(b.DATA/"intake_receipt.json",cov.RECEIPT,4096))

    def test_archive_replay(self):
        info=cov.run()
        self.assertEqual(info["progress"]["head"],cov.HEAD)
        self.assertEqual(info["progress"]["due_missing"],3)
        self.assertEqual(info["attempted"],"http_404")
        self.assertEqual(info["progress"]["bj_complete"],0)
        self.assertEqual(info["progress"]["full"]["oi"]["verified"],0)
        self.assertFalse(info["progress"]["scored"])

    def test_no_external_read(self):
        with patch.object(ins.h.g,"advance",side_effect=AssertionError("no downloads")), \
             patch.object(ins.h.g,"retrieve",side_effect=AssertionError("no downloads")):
            s,_,_,v=cov.read(True)
            self.assertIsNone(v)
            self.assertGreaterEqual(s["recorded_files"],3)
            self.assertEqual(s["archives"],s["recorded_files"])
            self.assertRaises(ValueError,cov.read,True,"f"*64)

    def test_replay_with_later_appends(self):
        d,k,_=c.q.source.names("holdout")[3]
        future=(d,k,{},dict(utc=str(d),kind=k,present=0,available=0))
        a=cov.snapshot(self.local,self.saved["before"])
        self.assertEqual(a,cov.snapshot(self.local+[future],self.saved["after"]))
        self.assertRaises(ValueError,cov.snapshot,self.local[:2],self.saved["before"])
        self.assertRaises(ValueError,cov.snapshot,self.local,dict(self.saved["after"],head="1"*64))

    def test_malformed_tally_or_date(self):
        for patch1 in (dict(added=True),dict(added=1),dict(scored=True),dict(status="received"),
                       dict(started=self.saved["finished"],finished=self.saved["started"]),
                       dict(started="2026-12-26T23:59:59.997+00:00"),
                       dict(started="2026-12-28T01:29:00+00:00"),dict(protocol="0"*64)):
            v=dict(self.saved,**patch1)
            self.assertRaises(ValueError,cal.check_receipt,v,ins.PROTOCOL,self.saved["before"],self.saved["after"])

    def test_wrong_digest(self):
        with patch.object(cov,"RECEIPT","0"*64):
            self.assertRaises(ValueError,cov.read)

    def test_offline_html(self):
        class Check(HTMLParser):
            def __init__(self):
                super().__init__()
                self.tags=[]
            def handle_starttag(self,tag,attrs):
                self.tags.append((tag,dict(attrs)))
        check=Check()
        check.feed((b.DATA/"coverage.html").read_text())
        self.assertFalse(any(k in ("script","iframe","img","link","form") for k,_ in check.tags))
        self.assertEqual([x["href"] for k,x in check.tags if k=="a"],
                         ["archives.csv","daily.csv","intake_receipt.json"])
        tiles=[x["class"] for k,x in check.tags if k=="i"]
        self.assertEqual(tiles,["done"]*3+["wait"]*3+["later"]*84)
        self.assertEqual(sum(k=="tr" for k,x in check.tags),4)
