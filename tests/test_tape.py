import sqlite3
import tempfile
import unittest
from pathlib import Path

from monitor.tape import FIELDS, Tape, can_store, normalize, replay_block

T = 1797148800000


def tick(i, stamp=None, maker=False, **kw):
    d = {"id":i, "time":stamp if stamp is not None else T+i,
         "price":"48578.00","qty":"0.009","quoteQty":"437.20","isBuyerMaker":maker}
    return dict(d, **kw)


class TapeTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.tape = Tape(self.root, clock=lambda:T+2000)
        self.addCleanup(self.tape.close)

    def put(self, ids, market="spot"):
        return self.tape.append(market, [tick(i) for i in ids], T+1000, "poll")

    def test_replay_and_deduplication(self):
        self.assertEqual(self.put([1,2,3]), (3,0))
        self.assertEqual(self.put([2,3,4]), (1,0))
        self.assertEqual(self.put([1,2,3,4]), (0,0))
        self.assertEqual(self.put([1,2]), (0,0))
        self.assertEqual(self.put([1,2], "perp"), (2,0))
        c = self.tape.conn
        blocks = list(c.execute(f"select {FIELDS} from blocks where market='spot' order by id"))
        self.assertEqual([t[0] for b in blocks for t in replay_block(b)], [1,2,3,4])
        self.assertEqual(c.execute("select count(*) from blocks where ready<=?", (T+1500,)).fetchone()[0], 0)
        self.assertEqual(self.tape.tail("perp"), (2,T+2,T+1000))

    def test_holes_and_restart(self):
        self.put([1,2,4,5])
        other = Tape(self.root, clock=lambda:T+3000)
        try:
            self.assertEqual(other.append("spot", [tick(9),tick(11)], T+2000, "recovery"), (2,4))
            self.assertEqual(list(other.conn.execute("select lo,hi from holes order by lo")),
                             [(3,3),(6,8),(10,10)])
        finally:
            other.close()

    def test_bad_batch_never_changes_tail(self):
        self.put([1,2])
        for page in ([tick(3),tick(3)], [tick(4),tick(3)], [tick(3,T)],
                     [tick(2,price="21")], [tick(3),tick(4,qty="NaN")], []):
            with self.assertRaises(ValueError):
                self.tape.append("spot", page, T+4000, "poll")
            self.assertEqual(self.tape.tail("spot")[0], 2)
        self.assertEqual(list(self.tape.conn.execute("select * from holes")), [])

    def test_flags_price_and_reported_quote(self):
        row = normalize(tick(3, maker=True, isRPITrade=True), T+4)
        self.assertEqual(row[2:], ["48578","0.009","437.2",True,True])
        for x in (tick(1, maker=1),tick(True),tick(1, T+1001),tick(1, price="0"),
                  tick(1, qty="inf"),tick(2, quoteQty="-1"),tick(1, isRPITrade=0)):
            with self.assertRaises(ValueError):
                normalize(x, T)

    def test_corruption_is_detected(self):
        self.put([1,2])
        block = self.tape.conn.execute(f"select {FIELDS} from blocks").fetchone()
        with self.assertRaises(ValueError):
            replay_block((*block[:-1],"bad"))
        with self.assertRaises(ValueError):
            replay_block((2,*block[1:]))

    def test_crash_between_commit_and_publish(self):
        self.put([5])
        self.tape.conn.execute("update blocks set ready=null")
        self.tape.conn.commit()
        with sqlite3.connect(self.tape.path) as reader:
            self.assertEqual(reader.execute("select count(*) from blocks where ready is not null").fetchone()[0],0)
        tape = Tape(self.root, clock=lambda:T+5000)
        try:
            self.assertEqual(tape.conn.execute("select ready from blocks").fetchone()[0],T+5000)
            self.assertEqual(tape.tail("spot")[0],5)
        finally:
            tape.close()

    def test_second_commit_failure_same_writer_retry(self):
        self.put([1])
        lock = sqlite3.connect(self.tape.path)
        def block_publication():
            lock.execute("BEGIN IMMEDIATE")
            return T+2000
        self.tape.clock = block_publication
        try:
            with self.assertRaises(sqlite3.OperationalError):
                self.put([2])
            self.assertEqual(self.tape.conn.execute(
                "select count(*) from blocks where ready is null").fetchone()[0],1)
        finally:
            lock.close()
        self.tape.clock = lambda:T+4000
        self.assertEqual(self.put([2,3]),(1,0))
        restarted = Tape(self.root)
        try:
            rows = restarted.conn.execute(f"select {FIELDS} from blocks where ready is not null order by id")
            self.assertEqual([r[0] for b in rows for r in replay_block(b)],[1,2,3])
        finally:
            restarted.close()

    def test_capacity_protects_old_files_and_readonly(self):
        self.put([1])
        self.tape.cap = self.tape.size()
        with self.assertRaises(OverflowError):
            self.put([2])
        self.assertFalse(can_store(14*1024**3,0))
        self.assertTrue(can_store(15*1024**3,0))
        ro = Tape(self.root, True)
        try:
            self.assertEqual(ro.tail("spot")[0],1)
            with self.assertRaises(sqlite3.OperationalError):
                ro.conn.execute("insert into holes values ('spot',1,2,3,4,5)")
        finally:
            ro.close()

    def test_reject_any_conflicting_overlap(self):
        self.put([1,2,3])
        page = [tick(1,price="123"),tick(2),tick(3),tick(4)]
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.tape.append("spot",page,T+1000,"poll")
        self.assertEqual(self.tape.tail("spot")[0],3)

    def test_held_reader_and_wal_have_one_shared_budget(self):
        self.tape.cap = 1024**2
        reader = Tape(self.root, True)
        try:
            reader.conn.execute("begin")
            reader.conn.execute("select count(*) from blocks").fetchone()
            with self.assertRaises(OverflowError):
                for i in range(1,301):
                    self.put([i])
            self.assertGreater(self.tape.size(),500000)
            self.assertLessEqual(sum(f.stat().st_size for f in self.root.glob("trades.sqlite*")),
                                 self.tape.cap)
        finally:
            reader.close()


class IsolatedWriterTests(unittest.IsolatedAsyncioTestCase):
    async def test_clock_loss_between_request_and_response(self):
        from monitor.tape import Writer, Paused, clock_valid, now_ms
        from monitor.storage import DB
        self.assertFalse(clock_valid({"state":"ok","at":T+1},T))
        with tempfile.TemporaryDirectory() as folder:
            db = DB(Path(folder))
            db.put_status("clock",{"state":"ok"})
            writer = Writer(Path(folder))
            try:
                writer.check()
                db.put_status("clock",{"state":"skew"})
                with self.assertRaisesRegex(Paused,"clock"):
                    writer.write("spot",[tick(1,now_ms())],now_ms(),True)
                self.assertIsNone(writer.tape.tail("spot"))
            finally:
                writer.close()
                db.close()

    async def test_lock_does_not_block_collector(self):
        import asyncio
        from concurrent.futures import ThreadPoolExecutor
        from monitor.tape import Writer, now_ms
        from monitor.storage import DB
        loop = asyncio.get_running_loop()
        with tempfile.TemporaryDirectory() as folder, ThreadPoolExecutor(1) as pool:
            db = DB(Path(folder))
            db.put_status("clock",{"state":"ok"})
            writer = await loop.run_in_executor(pool, Writer, Path(folder))
            lock = sqlite3.connect(Path(folder)/"trades.sqlite")
            try:
                lock.execute("BEGIN IMMEDIATE")
                task = loop.run_in_executor(pool,writer.write,"spot",[tick(1,now_ms())],now_ms(),True)
                n=0
                while not task.done():
                    await asyncio.sleep(.01)
                    n+=1
                with self.assertRaises(sqlite3.OperationalError):
                    await task
                self.assertGreater(n,2)
            finally:
                lock.close()
                await loop.run_in_executor(pool,writer.close)
                db.close()
