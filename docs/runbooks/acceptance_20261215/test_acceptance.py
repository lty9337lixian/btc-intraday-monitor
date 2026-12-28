import hashlib
import json
import sqlite3
import unittest
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory
from .archive_inventory import inventory
from .compare import integrity
from .ledger_check import roll
from .restore import restore


class AcceptanceTests(unittest.TestCase):
    def test_inventory_rejects_negative_cancellation(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            db=sqlite3.connect(root/"record.sqlite")
            with db:
                db.execute("CREATE TABLE files(name,length,sha256)")
                db.executemany("INSERT INTO files VALUES (?,?,'bad')",[("first",2000),("second",-1000)])
            db.close()
            with self.assertRaisesRegex(ValueError,"budget"):
                inventory(root,1000)

    def db(self, right):
        c = sqlite3.connect(":memory:")
        self.addCleanup(c.close)
        c.execute("CREATE TABLE blocks(id INTEGER PRIMARY KEY,market,first_id,last_id,first_ms,"
                  "last_ms,n,received,ready,source,digest,body)")
        for i, times in enumerate(([59000],[61000],right),1):
            fills=[[i+j,t,"1","2",None,False,None] for j,t in enumerate(times)]
            raw=zlib.compress(json.dumps(fills).encode())
            c.execute("INSERT INTO blocks VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                      (i,"spot",i,i+len(times)-1,times[0],times[-1],len(times),120001,120002,
                       "ws",hashlib.sha256(raw).hexdigest(),raw))
        return c

    def test_bad_right_anchor_rejected_before_yield(self):
        for tail in ([120000,119999,120001],[190000],[120000,120001,150001]):
            with self.subTest(tail=tail), self.assertRaises(ValueError):
                next(roll(self.db(tail),"spot",60000,120000,150000))

    def test_anchors(self):
        r=next(roll(self.db([120000]),"spot",60000,120000,150000))
        integrity(r,None)
        after=dict(r,start=120000,published=180002,left=2,right=4,first_id=3,last_id=3)
        integrity(after,r)
        for invalid in [dict(left=102,right=104,first_id=103,last_id=103),
                        dict(skipped=-1,right=3),dict(block_hash=""),dict(published=0)]:
            with self.assertRaises(ValueError):
                integrity(dict(after,**invalid),r)
        # A real gap across the shared boundary belongs to both adjoining windows.
        integrity(dict(after,first_id=4,last_id=4,right=5,skipped=1),dict(r,right=4,skipped=1))

    def test_empty_or_resigned_restore(self):
        with self.assertRaises(ValueError):
            restore([],[],[])
        stamp=1797287613068
        manifest=dict(info=[f"{stamp}-07e9b7a8c13b.ndjson.gz",1,"a"*64],
                      samples=3,sample_sha256="b"*64)
        for rows in ([],[1],[1,2,3]):
            raw=dict(info=manifest["info"],samples=rows,raw="YQ==")
            with self.assertRaisesRegex(ValueError,"independent"):
                restore([json.dumps(raw)],[stamp],[manifest])
