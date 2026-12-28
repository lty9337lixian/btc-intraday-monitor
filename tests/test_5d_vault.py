from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import gzip
import json
import sqlite3

from monitor.phase5d import vault as v
from tests.test_monitor import T,book,diff


class Sealed(TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory())).resolve()
        self.copy,self.box,self.receipts,self.out=[self.root/x for x in ["data","store","acks","output"]]
        for p in (self.copy,self.box,self.receipts,self.out,self.copy/"depth"):
            p.mkdir(mode=0o700)
        self.file=self.copy/"record.sqlite"
        with closing(sqlite3.connect(self.file)) as db:
            db.execute("CREATE TABLE files(name TEXT PRIMARY KEY,length INTEGER,sha256 TEXT)")
            for j in range(3):
                ts=T+j*1000
                name=f"{ts}-123456abcdef.ndjson.gz"
                header=book().snapshot()
                header["generation"]="123456abcdef"
                raw=gzip.compress((json.dumps(dict(schema=1,checkpoint=header))+"\n"+
                                   json.dumps([1,ts,diff(ts=ts)])+"\n").encode())
                (self.copy/"depth"/name).write_bytes(raw)
                db.execute("INSERT INTO files VALUES(?,?,?)",(name,len(raw),sha256(raw).hexdigest()))
            db.commit()
        (self.copy/"depth"/"not-sealed").write_bytes(b"never include")

    def save(self,**kw):
        return v.transfer(self.copy,self.box,self.receipts,**kw)

    def test_batches_restore_and_idempotent_tip(self):
        first=self.save(items=1)
        self.assertEqual((first["pending"],first["batch"]),(2,1))
        b=self.save(previous=first["anchor"])
        self.assertEqual(b["batch"],2)
        self.assertEqual(self.save(previous=b["anchor"])["batch"],0)
        for item,n in [(first,1),(b,3)]:
            root=v.restore_depth(self.box,item["anchor"],self.out)
            self.assertEqual(len(list(root.glob("*.gz"))),n)
            self.assertEqual((root/"_receipt").read_text(),item["anchor"])
            for p in root.glob("*.gz"):
                self.assertEqual(p.read_bytes(),(self.copy/"depth"/p.name).read_bytes())
        with self.assertRaises(ValueError): self.save(previous=first["anchor"])

    def test_pressure_mid_batch_then_resume(self):
        ticks=[0]
        def busy():
            ticks[0]+=1
            return ticks[0]>4
        with self.assertRaises(TimeoutError): self.save(busy=busy)
        self.assertFalse(list(self.box.glob("*.json")))
        self.assertEqual(self.save()["batch"],3)

    def test_space_and_budget(self):
        with patch.object(v,"room",side_effect=ValueError("disk")):
            with self.assertRaises(ValueError):self.save()
        for n in (True,-1,1,2**40):
            with self.assertRaises(ValueError):self.save(byte_limit=n)
        self.assertFalse(list(self.box.glob("*.json")))

    def test_invalid_source_and_link(self):
        (self.copy/"record.sqlite-wal").write_bytes(b"bad")
        with self.assertRaises(ValueError):self.save()
        (self.copy/"record.sqlite-wal").unlink()
        p=next((self.copy/"depth").glob("*.gz"))
        p.unlink()
        p.symlink_to(self.file)
        with self.assertRaises(ValueError):self.save()

    def test_stale_and_corrupt_receipt(self):
        x=self.save(items=1)["anchor"]
        with closing(sqlite3.connect(self.file)) as db:
            db.execute("UPDATE files SET length=length+1")
            db.commit()
        with self.assertRaises(ValueError):self.save(previous=x)
        (self.box/(x+".json")).write_bytes(b'{}')
        with self.assertRaises(ValueError):v.restore_depth(self.box,x,self.out)

    def test_crash_after_publish_no_ack(self):
        send=v.save_object
        def die(*args,**kw):
            send(*args,**kw)
            raise RuntimeError("dropped ACK")
        with patch.object(v,"save_object",side_effect=die):
            with self.assertRaises(RuntimeError):self.save()
        key=next(self.receipts.glob("*.intent")).stem
        self.assertEqual(v.recover_tip(self.box,self.receipts,key,None),key)
        with self.assertRaises(ValueError):v.recover_tip(self.box,self.receipts,key,"0"*64)
        p=self.box/v.catalogue(self.copy)[0][2]
        p.write_bytes(b"broken")
        with self.assertRaises(ValueError):v.recover_tip(self.box,self.receipts,key,None)
        with self.assertRaises(ValueError):v.restore_depth(self.box,key,self.out)
        self.assertFalse(list(self.out.glob("*/_receipt")))

    def test_overlap_and_unsafe_names(self):
        with self.assertRaises(ValueError):v.transfer(self.copy,self.box,self.copy)
        with self.assertRaises(ValueError):v.restore_depth(self.box,None,self.out)
        with closing(sqlite3.connect(self.file)) as db:
            db.execute("UPDATE files SET name='../evil' WHERE name=(SELECT min(name) FROM files)")
            db.commit()
        with self.assertRaises(ValueError):self.save()

    def test_older_object_lost_or_same_size_corrupt(self):
        x=self.save(items=1)["anchor"]
        item=v.catalogue(self.copy)[0]
        p=self.box/item[2]
        p.unlink()
        with self.assertRaises((OSError,ValueError)):self.save(previous=x)
        self.assertEqual(len(list(self.box.glob("*.json"))),1)
        p.write_bytes(b"x"*item[1])
        receipt=self.save(previous=x)
        self.assertIs(receipt["full_chain_verified"],False)
        with self.assertRaises(ValueError):v.restore_depth(self.box,receipt["anchor"],self.out)
        self.assertFalse(list(self.out.glob("*/_receipt")))

    def test_same_id_contradiction(self):
        name=v.catalogue(self.copy)[0][0]
        p=self.copy/"depth"/name
        h,event=[json.loads(s) for s in gzip.decompress(p.read_bytes()).splitlines()]
        h["checkpoint"]["lastUpdateId"]=event[2]["u"]
        event[2]["b"]=[["99.99","888"]]
        raw=gzip.compress((json.dumps(h)+"\n"+json.dumps(event)+"\n").encode())
        p.write_bytes(raw)
        with closing(sqlite3.connect(self.file)) as db:
            db.execute("UPDATE files SET length=?,sha256=? WHERE name=?",(len(raw),sha256(raw).hexdigest(),name))
            db.commit()
        with self.assertRaisesRegex(ValueError,"contradicts"):
            self.save()
        self.assertFalse(list(self.box.glob("*.json")))

    def test_output_floor(self):
        key=self.save()["anchor"]
        with patch("shutil.disk_usage") as disk:
            disk.return_value.free=v.GiB
            with self.assertRaises(ValueError):v.restore_depth(self.box,key,self.out)
        self.assertFalse(list(self.out.iterdir()))

    def test_capacity(self):
        a=v.plan(10*v.GiB,v.GiB,8*v.GiB,v.MiB)
        self.assertEqual(a["days_to_limit"],0)
        self.assertEqual(a["single_copy_with_25pct"]["2"],int(312.5*v.GiB))
        with self.assertRaises(ValueError):v.plan(10,0,5,2)
