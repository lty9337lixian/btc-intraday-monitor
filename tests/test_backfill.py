import asyncio
import gzip
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import date
import unittest
from zipfile import ZipFile

from monitor.backfill import day_lines, get_day, get_spot, filename, day_start, select, recovery, save
from monitor.feed import now_ms
from monitor.gap_plan import plan
from monitor.tape import Tape, normalize
from tests.test_tape import tick,T


class BackfillTests(unittest.TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(TemporaryDirectory()))
        self.day=date(2026,12,11)
        self.start=day_start(self.day)
        self.archive=self.root/"day.zip"
        self.tape=Tape(self.root,clock=lambda:T+2000)
        self.addCleanup(self.tape.close)
        for market in ("spot","perp"):
            self.tape.append(market,[tick(i,self.start+i,quoteQty="437.202" if market=="spot" else "437.2")
                                      for i in (1,4)],T+1000,"poll")

    def make(self,market,ids=(1,2,3,4),name=None,side="false",scale=None):
        scale=scale or (1 if market=="perp" else 1000)
        header="id,price,qty,quote_qty,time,is_buyer_maker\n" if market=="perp" else ""
        suffix=",True" if market=="spot" else ""
        rows=[f"{i},48578,0.009,437.202,{(self.start+i)*scale},{side}{suffix}\n" for i in ids]
        with ZipFile(self.archive,"w") as z:
            z.writestr(name or filename(self.day)+".csv",header+"".join(rows))
        return hashlib.sha256(self.archive.read_bytes()).hexdigest()

    def test_old_tape_remains_untouched_and_publication_separate(self):
        snapshot=plan(self.root)
        for market in ("spot","perp"):
            gaps=select(snapshot,market)
            self.assertEqual(len(gaps),1)
            digest=self.make(market)
            result=get_day(self.archive,market,self.day,digest,T+3000,gaps)
            self.assertEqual([r[0:2] for r in result[0]["rows"]],[[2,self.start+2],[3,self.start+3]])
            self.assertEqual(result[0]["unresolved_ids"],0)
            self.assertEqual(self.tape.tail(market),(4,self.start+4,T+1000))
        self.assertEqual(self.tape.conn.execute("SELECT sum(n) FROM blocks").fetchone()[0],4)
        self.assertEqual(len(plan(self.root)["gaps"]),2)
        report=dict(market="perp",verified=T+5000,plan_sha256="a"*64,records=result)
        dest=save(self.root/"offline",report)
        with self.assertRaises(FileExistsError):save(self.root/"offline",report)
        with gzip.open(dest,"rt") as f:self.assertEqual(json.load(f),report)

    def test_sparse_day_not_treated_as_contiguous(self):
        records=get_day(self.archive,"perp",self.day,self.make("perp",[1,3,4]),T+3000,
                        select(plan(self.root),"perp"))
        self.assertEqual((records[0]["state"],records[0]["unresolved_ids"]),("sparse",1))

    def test_bad_digest_wrong_day_shape_and_clock_fail_closed(self):
        gaps=select(plan(self.root),"perp")
        self.make("perp")
        with self.assertRaises(ValueError):
            get_day(self.archive,"perp",self.day,"b"*64,T+3000,gaps)
        for args in (dict(name="../bad.csv"),dict(ids=[1,2,2,4]),dict(ids=[1,2,3]),
                     dict(side="yes"),dict(side="true"),dict(scale=1000)):
            with self.subTest(args=args),self.assertRaises(ValueError):
                get_day(self.archive,"perp",self.day,self.make("perp",**args),T+3000,gaps)
        with self.assertRaises(ValueError):
            get_day(self.archive,"perp",self.day,self.make("perp"),T,gaps)

    def test_unpublished_or_invalid_hole(self):
        self.assertEqual(plan(self.root,T+2000)["gaps"],[])
        with self.tape.conn:
            self.tape.conn.execute("UPDATE blocks SET ready=NULL WHERE market='spot'")
        self.assertEqual(select(plan(self.root),"spot"),[])
        with self.tape.conn:
            self.tape.conn.execute("UPDATE blocks SET digest='invalid' WHERE market='perp'")
        with self.assertRaises(ValueError):plan(self.root)

    def test_unknown_symbol_overlap_wrong_quantity_and_timestamp_rejected(self):
        snapshot=plan(self.root)
        with self.assertRaises(ValueError):select(dict(snapshot,symbol="ETHUSDT"),"spot")
        with self.assertRaises(ValueError):select(dict(snapshot,asof=now_ms()+60000),"spot")
        gap=select(snapshot,"spot")[0]
        with self.assertRaises(ValueError):select(dict(snapshot,gaps=[gap,gap]),"spot")
        rows=[normalize(tick(i,self.start+i,quoteQty="437.202"),T+500) for i in range(1,5)]
        self.assertEqual(len(recovery(gap,rows,T+3000,"spot_history")["rows"]),2)
        with self.assertRaises(ValueError):recovery(gap,rows[::3],T+3000,"spot_history")
        rows[-1][3]="0.001"
        with self.assertRaises(ValueError):recovery(gap,rows,T+3000,"spot_history")

    def test_spot_requires_quote_and_microsecond_order(self):
        gap=select(plan(self.root),"spot")[0]
        gap["left"][4]="99999"
        with self.assertRaises(ValueError):
            get_day(self.archive,"spot",self.day,self.make("spot"),T+3000,[gap])
        with ZipFile(self.archive,"w") as z:
            z.writestr(filename(self.day)+".csv","".join(
                f"{i},48578,0.009,437.202,{self.start*1000+us},false,True\n"
                for i,us in [(1,1999),(2,1001)]))
        digest=hashlib.sha256(self.archive.read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError,"sequence"):
            list(day_lines(self.archive,"spot",self.day,digest))

    def test_live_budget_does_not_cancel_later_offline_ranges(self):
        class Api:
            async def get(self,market,resource,fromId,limit):
                return [tick(i) for i in range(fromId,fromId+limit)]
        def hole(a,b):
            return dict(market="spot",left=normalize(tick(a),T+15000),
                        right=normalize(tick(b),T+15000),ready=T+15000)
        async def check():
            return [r async for r in get_spot(Api(),[hole(1,12001),hole(12002,12004)])]
        first,second=asyncio.run(check())
        self.assertEqual((first["state"],first["reason"]),("unresolved","over_budget"))
        self.assertEqual(second["rows"][0][0],12003)

    def test_day_boundary_is_not_assumed_complete(self):
        gap=select(plan(self.root),"spot")[0]
        gap["left"][1]=self.start-1
        self.assertEqual(get_day(self.archive,"spot",self.day,self.make("spot"),T+3000,[gap]),[])
