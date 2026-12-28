from pathlib import Path
import unittest
from monitor.phase5f import verify
from monitor.phase5f.wire import digest

class Replay(unittest.TestCase):
    def test_bad_update(self):
        import gzip,json
        from tests.test_monitor import book,diff
        name="1797228300428-8cb48a187095.ndjson.gz"
        at=1797228300428
        b=book()
        b.generation="8cb48a187095"
        for case in [dict(U="10"),dict(pu=None),dict(pu=1000000),dict(st=2),
                     dict(st=True),dict(ps="ETHUSDT"),dict(U=0,pu=0),dict(generation="x"),dict(T=at+10000),
                     dict(b=[["99","1"],["99","1"]]),dict(u=12,b=[["99.99","10"]])]:
            data=gzip.compress(b"".join((json.dumps(row)+"\n").encode() for row in
                 [dict(schema=1,checkpoint=b.snapshot()),[1,at,dict(diff(ts=at),**case)]]))
            self.assertIsNone(verify.replay([name,len(data),digest(data)],data))

    def test_malformed_checkpoint(self):
        import gzip,json
        from tests.test_monitor import book,diff
        at=1797228300428
        b=book()
        b.generation="8cb48a187095"
        for change in ({},{"synced":0},{"received":"bad"},{"exchange":True},{"lastUpdateId":"12"},
                       {"bids":b.snapshot()["bids"]*2},{"last_digest":"a"*64}):
            header=dict(schema=1,checkpoint=dict(b.snapshot(),**change))
            data=gzip.compress((json.dumps(header)+"\n"+json.dumps([1,at,diff(ts=at)])+"\n").encode())
            actual=verify.replay([str(at)+"-"+b.generation+".ndjson.gz",len(data),digest(data)],data)
            self.assertEqual(actual,None if change else 1)

    def test_registered_segment_and_non_gzip_have_different_receipts(self):
        sample=Path(__file__).resolve().parents[1]/"runtime/phase5b/field01/depth/1797228300428-8cb48a187095.ndjson.gz"
        raw=sample.read_bytes()
        for data in (b"not gzip",raw[:-2],raw):
            v=verify.replay([sample.name,len(data),digest(data)],data)
            if data==raw:self.assertGreater(v,0)
            else:self.assertIsNone(v)
