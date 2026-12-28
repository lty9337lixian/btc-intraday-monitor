import asyncio
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock, patch

from monitor.feed import Public, STREAMS
from monitor.flows import minute, tick_summary
from monitor.market import DAY
from monitor.quality import coverage, verify_minute
from monitor.peak_check import replay
from monitor.raw_trades import (Lane, batch, decode_batch, history_pages, raw_fill,
                                recent_prefix, replay_pressure, validate_recent, QUEUE_LIMIT)
from monitor.storage import DB
from monitor.tape import (FIELDS, Paused, Tape, Writer, exclusion_bound, exclusion_conflict,
                          replay_block)
from tests.test_tape import tick,T
from tests.test_audit_tape import candle


def event(i, **changes):
    e = dict(s="BTCUSDT",e="trade",t=i,T=T+i,E=T+i,p="48578.00",q="0.009",m=False,X="MARKET")
    e.update(changes)
    return e


def push(i):
    return raw_fill("perp",event(i),T+i+5)


class FrameTests(unittest.TestCase):
    def test_raw_only(self):
        self.assertTrue(STREAMS["ticks_perp"].endswith("/public/ws/btcusdt@trade"))
        self.assertTrue(STREAMS["ticks_spot"].endswith("/ws/btcusdt@trade"))
        for bad in [dict(e="aggTrade"),dict(s="ETHUSDT"),dict(X="unknown"),dict(p="NaN"),
                    dict(q="0"),dict(m=1),dict(t=True),dict(T=T+2000),dict(E=T+2000)]:
            with self.assertRaises(ValueError):
                raw_fill("perp", event(1,**bad), T)
        for t in ("ADL","NA","INSURANCE_FUND"):
            self.assertIsNone(raw_fill("perp",event(1,X=t,p="0",q="0"),T))
        spot=event(2)
        del spot["X"]
        self.assertNotIn("quoteQty",raw_fill("spot",spot,T))
        self.assertNotIn("isRPITrade",push(2))

    def test_mixed_bad_duplicate_and_non_market(self):
        frames=[event(4),event(3,p="0",X="NA"),event(1),event(1,p="48578"),event(2),
                event(2,m=True),event(2),event(5,q="n/a"),event(6)]
        rows,skip,errors=decode_batch("perp",[(json.dumps(e),T+20) for e in frames]+[("bad",T+20)])
        self.assertEqual([r["id"] for r in rows],[1,4,6])
        self.assertEqual(skip,{3})
        self.assertGreaterEqual(errors,3)

    def test_conflicting_type_in_either_order_never_permits_market(self):
        for kind in ("NA","ADL","INSURANCE_FUND"):
            for pair in [(event(2),event(2,X=kind)),(event(2,X=kind),event(2))]:
                frames = [event(1),*pair,event(3)]
                rows,skip,errors = decode_batch("perp",[(json.dumps(e),T+20) for e in frames])
                self.assertEqual(([r["id"] for r in rows],skip,errors),([1,3],{2},1))

    def test_no_tail_overtake(self):
        page=[tick(i) for i in range(1,8)]
        self.assertEqual(recent_prefix(page,push(4),T+20),page[:3])
        for bad in [page[:3],[tick(4,maker=True)],[tick(3,T+10),tick(4)],[tick(2),tick(1),tick(4)]]:
            with self.assertRaises(ValueError):
                recent_prefix(bad,push(4),T+20)
        for bad in [[],[tick(1),tick(1)],[tick(2,T+9),tick(3,T+6)]]:
            with self.assertRaises(ValueError):
                validate_recent(bad,T+20)

    def test_coverage_excludes_invalid_and_does_not_net_overcounts(self):
        self.assertIsNone(coverage([])["fraction"])
        self.assertIsNone(coverage([dict(state="invalid")])["missing"])
        stats=coverage([dict(state="different",expected=10000,count=9900),
                        dict(state="different",expected=10,count=110),
                        dict(state="jump_equal",expected=90,count=90),dict(state="invalid")])
        self.assertEqual((stats["missing"],stats["extra"],stats["peak_missing"]),(100,100,100))
        self.assertEqual((stats["checked"],stats["peak_different"],stats["jump_equal"]),(3,1,1))
        self.assertAlmostEqual(stats["fraction"],10000/10100)

    def test_metadata_cross_source_and_conflicting_ids(self):
        with tempfile.TemporaryDirectory() as folder:
            tape=Tape(Path(folder))
            self.addCleanup(tape.close)
            tape.append("perp",[push(1)],T+50,"ws")
            stored=tape.conn.execute(f"select {FIELDS} from blocks").fetchone()
            self.assertEqual(replay_block(stored)[0][4:], [None,False,None])
            self.assertEqual(tape.append("perp",[tick(1,isRPITrade=True),tick(2)],T+60,"poll"),(1,0))
            self.assertEqual(tape.append("perp",[push(2),push(3)],T+70,"ws"),(1,0))
            with self.assertRaisesRegex(ValueError,"conflicting"):
                tape.append("perp",[dict(push(1),qty="1")],T+90,"ws")
            with self.assertRaisesRegex(ValueError,"conflicting"):
                tape.append("perp",[tick(2,quoteQty="5.01")],T+90,"poll")

    def test_dense_minute_over_old_block_limit(self):
        with tempfile.TemporaryDirectory() as root:
            tape=Tape(Path(root),clock=lambda:T+2000)
            try:
                for i in range(2302):
                    t=T-60001 if not i else T if i==2301 else T-60000+i
                    tape.append("perp",[tick(i+1,t,maker=bool(i%2))],T+1000,"poll")
                k=candle(2300,"1005564.600")
                k[5],k[9],k[10]="20.700","10.350","502782.300"
                self.assertEqual(minute(tape,"perp",T,T+2500)["count"],2300)
                self.assertEqual(verify_minute(tape,"perp",T,T+2500,k)["state"],"matched")
            finally:
                tape.close()


class FakeAPI:
    def __init__(self):
        self.calls=[]
        self.recent=[]
        self.corrupt=None

    async def get(self,market,resource,**params):
        self.calls.append((market,resource,params))
        if resource=="trades":
            return self.recent
        if market!="spot" or resource!="historicalTrades":
            raise AssertionError("unapproved endpoint")
        i=params["fromId"]
        return [tick(j,maker=j==self.corrupt) for j in range(i,i+params["limit"])]


class LaneTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root=Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db=DB(self.root)
        self.addCleanup(self.db.close)
        # Fixtures use T for exchange and receive times. Keep publication, repair
        # and query timestamps on that same clock, regardless of the test date.
        self.now = T+10_000
        for name in ("storage", "raw_trades", "tape", "peak_check"):
            self.enterContext(patch(f"monitor.{name}.now_ms", return_value=self.now))
        self.db.put_status("clock",{"state":"ok"})
        self.enterContext(patch("monitor.tape.can_store",return_value=True))
        self.pool=self.enterContext(ThreadPoolExecutor(max_workers=1))
        self.writer=await asyncio.get_running_loop().run_in_executor(self.pool,Writer,self.root)
        self.writer.tape.clock = lambda:self.now
        self.addAsyncCleanup(self.close_writer)
        self.api=FakeAPI()
        self.lane=Lane(self.db,"perp",self.pool,self.writer,self.api)

    async def close_writer(self):
        await self.lane.worker(self.writer.close)

    def blocks(self):
        t=Tape(self.root,True)
        try:
            return list(t.conn.execute("select source,n,first_id,last_id,received,ready from blocks order by id"))
        finally:
            t.close()

    def perp_evidence(self):
        t = Tape(self.root, True)
        try:
            blocks = t.conn.execute(f"SELECT {FIELDS} FROM blocks WHERE market='perp' ORDER BY id")
            ids = [row[0] for block in blocks for row in replay_block(block)]
            holes = list(t.conn.execute("SELECT lo,hi FROM holes WHERE market='perp' ORDER BY lo"))
            excluded = list(t.conn.execute(
                "SELECT id,kind,event_ms,received FROM perp_exclusions ORDER BY id"))
            return ids, holes, excluded
        finally:
            t.close()

    async def test_holes_roll_off_at_exactly_one_day_after_notice(self):
        noticed = T+200
        await self.lane.process([push(1),push(4)],noticed,"ws")
        def holes(cutoff):
            return tick_summary(self.root,cutoff,{})["perp"]["holes"]
        self.assertEqual(holes(self.now-1),0)  # right anchor not yet published
        self.assertEqual(holes(self.now),2)
        self.assertEqual(holes(noticed+DAY-1),2)
        self.assertEqual(holes(noticed+DAY),0)
        self.assertEqual(holes(noticed+DAY+1),0)

    async def test_exclusions_survive_mixed_repair_and_cached_page(self):
        self.api.recent = [tick(i) for i in range(1,10)]
        events = [event(1), event(2,X="ADL"), event(4), event(5,X="NA"), event(7), event(9)]
        frames = [(json.dumps(e), T+20) for e in events]
        rows,excluded,errors = decode_batch("perp",frames,True)
        await self.lane.process(rows,T+20,"ws",excluded)
        self.assertEqual(errors,0)
        self.assertEqual(len(self.api.calls),1)
        self.assertEqual(self.perp_evidence(),(
            [1,3,4,6,7,8,9], [(2,2),(5,5)], [(2,"ADL",T+2,T+20),(5,"NA",T+5,T+20)]))
        self.assertEqual((self.lane.partial,self.lane.repaired),(2,1))
        self.assertEqual(tick_summary(self.root,self.now,{})["perp"]["holes"],2)

    async def test_lone_exclusion_survives_writer_restart_fallback_and_future_ws(self):
        await self.lane.process([push(1)],T+10,"ws")
        frame = json.dumps(event(2,X="INSURANCE_FUND",q="0",p="0"))
        with patch("monitor.raw_trades.batch", side_effect=[[(frame,T+22)],asyncio.CancelledError]):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(asyncio.Queue())
        self.assertEqual(self.perp_evidence(),([1],[],[(2,"INSURANCE_FUND",T+2,T+22)]))
        await self.close_writer()
        self.writer = await self.lane.worker(Writer,self.root)
        self.writer.tape.clock = lambda:self.now
        self.lane = Lane(self.db,"perp",self.pool,self.writer,self.api)
        self.api.recent = [tick(i) for i in (1,2,3,4)]
        with patch("monitor.raw_trades.batch",side_effect=[[],asyncio.CancelledError]):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(asyncio.Queue())
        await self.lane.process([push(2),push(5)],T+50,"ws")
        self.assertEqual(self.perp_evidence(),(
            [1,3,4,5],[(2,2)],[(2,"INSURANCE_FUND",T+2,T+22)]))
        # The same numeric trade ID remains eligible on the independent spot tape.
        spot = Lane(self.db,"spot",self.pool,self.writer,self.api)
        await spot.process([push(1),push(2)],T+30,"ws")
        self.assertEqual(self.blocks()[-1][:4],("ws",2,1,2))

    async def test_exclusion_on_reconnect_applies_before_bridge_and_never_restores_id(self):
        await self.lane.process([push(1)],T+10,"ws",{2})
        resumed = Lane(self.db,"perp",self.pool,self.writer,self.api)
        self.api.recent = [tick(i) for i in (1,2,3,4)]
        await resumed.process([push(4)],T+50,"ws")
        self.assertEqual(self.perp_evidence()[:2],([1,3,4],[(2,2)]))
        self.assertEqual((resumed.repaired,resumed.partial),(0,1))

    async def test_bridge_disclosing_conflict_does_not_admit_queued_market_copy(self):
        self.api.recent = [tick(1),tick(2),tick(3),tick(4,X="NA"),tick(5)]
        await self.lane.process([push(i) for i in (1,3,4,5)],T+50,"ws")
        self.assertEqual(self.perp_evidence()[:2],([1,2,3,5],[(4,4)]))

    async def test_late_exclusion_is_reported_without_modifying_existing_fill(self):
        await self.lane.process([tick(1),tick(2),tick(3)],T+10,None)
        before = self.blocks()
        await self.lane.process([],T+20,"ws",{2:("NA",T+2,T+20)})
        self.assertEqual(self.blocks(),before)
        self.assertEqual(self.perp_evidence(),([1,2,3],[],[(2,"NA",T+2,T+20)]))
        issues = list(self.db.conn.execute("SELECT reason FROM issues WHERE source='ticks_perp'"))
        self.assertIn(("late_exclusion:2:1",),issues)

    async def test_exclusion_table_respects_capacity_before_creating_or_appending(self):
        original_cap = self.writer.tape.cap
        def limit():
            tape = self.writer.tape
            tape.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            tape.cap = tape.size()+256*1024+500
        await self.lane.worker(limit)
        with self.assertRaisesRegex(Paused,"full"):
            await self.lane.process([push(1),push(3)],T+20,"ws",{2})
        self.assertEqual(self.blocks(),[])
        with self.assertRaisesRegex(Paused,"full"):
            await self.lane.process([tick(1),tick(2),tick(3)],T+30,None)
        t = Tape(self.root,True)
        try:
            with self.assertRaisesRegex(ValueError,"pending"):
                exclusion_bound(t.conn,self.now)
        finally:
            t.close()
        await self.lane.worker(setattr,self.writer.tape,"cap",original_cap)
        await self.lane.process([tick(1),tick(2),tick(3)],T+40,None)
        self.assertEqual(self.perp_evidence()[:2],([1,3],[(2,2)]))

    async def test_pending_exclusion_survives_writer_recreation_after_clock_pause(self):
        self.db.put_status("clock",{"state":"skew"})
        with self.assertRaisesRegex(Paused,"clock"):
            await self.lane.process([],T+20,"ws",{2:("NA",T+2,T+20)})
        await self.close_writer()
        self.db.put_status("clock",{"state":"ok"})
        self.writer = await self.lane.worker(Writer,self.root)
        self.writer.tape.clock = lambda:self.now
        self.lane = Lane(self.db,"perp",self.pool,self.writer,self.api)
        await self.lane.worker(self.writer.prepare,"perp")
        await self.lane.process([tick(1),tick(2),tick(3)],T+40,None)
        self.assertEqual(self.perp_evidence(),([1,3],[(2,2)],[(2,"NA",T+2,T+20)]))

    async def test_exclusion_prefix_distinguishes_late_conflict_from_real_hole(self):
        t = Tape(self.root,True)
        self.addCleanup(t.close)
        c = t.conn
        self.assertEqual(exclusion_bound(c,self.now),0)
        await self.lane.process([push(1),push(3),push(4)],T+10,"ws",{2})
        self.assertEqual(exclusion_bound(c,self.now-1),0)
        first = exclusion_bound(c,self.now)
        self.assertEqual(first,1)
        self.assertFalse(exclusion_conflict(c,1,4,self.now,first))
        # A newly observed conflict with the middle of an immutable block.
        await self.lane.process([],T+30,"ws",{3:("ADL",T+3,T+30)})
        second = exclusion_bound(c,self.now)
        self.assertEqual(second,2)
        self.assertFalse(exclusion_conflict(c,1,4,self.now,first))
        self.assertTrue(exclusion_conflict(c,3,4,self.now,second))
        self.assertTrue(exclusion_conflict(c,1,3,self.now,second))
        self.assertFalse(exclusion_conflict(c,1,2,self.now,second))
        for seq in (True,-1,3):
            with self.assertRaises(ValueError):
                exclusion_conflict(c,1,4,self.now,seq)
        with self.assertRaises(ValueError):
            exclusion_conflict(c,1,4,self.now-1,second)
        await self.lane.process([],T+40,"ws",{3:("ADL",T+3,T+40)})
        self.assertEqual(exclusion_bound(c,self.now),second)

    async def test_exclusion_content_without_confirmation_recovers_after_restart(self):
        await self.lane.process([push(1)],T+10,"ws",{2})
        def interrupt():
            with self.writer.tape.conn as c:
                c.execute("UPDATE perp_exclusions SET confirmed=NULL")
        await self.lane.worker(interrupt)
        await self.close_writer()
        t = Tape(self.root,True)
        self.addCleanup(t.close)
        with self.assertRaisesRegex(ValueError,"unpublished"):
            exclusion_bound(t.conn,self.now+30)
        self.writer = await self.lane.worker(Writer,self.root)
        self.writer.tape.clock = lambda:self.now+1
        self.lane = Lane(self.db,"perp",self.pool,self.writer,self.api)
        await self.lane.worker(self.writer.prepare,"perp")
        self.assertEqual(exclusion_bound(t.conn,self.now),0)
        self.assertEqual(exclusion_bound(t.conn,self.now+1),1)
        await self.lane.process([push(2),push(3)],T+40,"ws")
        self.assertEqual(self.perp_evidence()[:2],([1,3],[(2,2)]))

    async def test_live_pressure_visible_before_slow_bridge_publishes_status(self):
        self.assertIsNone(replay_pressure())
        qs = {}
        pending = asyncio.Event()
        async def reader(api,market,queue,db):
            qs[market] = queue
            await queue.put((json.dumps(event(1)),T+5))
            await asyncio.Event().wait()
        async def bridge(*args,**kwargs):
            pending.set()
            await asyncio.Event().wait()
        self.api.get = bridge
        spot = Lane(self.db,"spot",self.pool,self.writer,self.api)
        with patch("monitor.raw_trades.read_socket",reader),patch("monitor.raw_trades.FLUSH_SECONDS",.01):
            tasks = [asyncio.create_task(lane.run()) for lane in [self.lane,spot]]
            try:
                async with asyncio.timeout(2):
                    while replay_pressure() is not False:
                        for task in tasks:
                            if task.done():
                                task.result()
                        await asyncio.sleep(.005)
                perp = qs["perp"]
                self.assertIs(await asyncio.to_thread(replay_pressure),False)
                await perp.put((json.dumps(event(3)),T+5))
                await asyncio.wait_for(pending.wait(),1)
                self.assertTrue(perp.empty())
                self.assertIs(replay_pressure(),True)  # pending HTTP, no queue yet
                for i in range(QUEUE_LIMIT):
                    perp.put_nowait(i)
                self.assertTrue(perp.full())
                self.assertEqual(self.db.status()["ticks_perp"]["backlog"],0)
                self.assertIs(await asyncio.to_thread(replay_pressure),True)
                qs["spot"].lost()
                self.assertIsNone(replay_pressure())
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
        self.assertIsNone(replay_pressure())

    async def test_reconnect_repairs_interior_but_never_appends_later_rest_rows(self):
        self.api.recent=[tick(i,isRPITrade=False) for i in range(1,10)]
        await self.lane.process([push(1),push(2),push(6),push(7)],T+10,"ws")
        blocks=self.blocks()
        self.assertEqual([b[:4] for b in blocks],[("ws",2,1,2),("rest_bridge",3,3,5),("ws",2,6,7)])
        self.assertTrue(all(b[4]<=b[5] for b in blocks))
        self.assertGreater(blocks[1][4],blocks[2][4])
        self.assertEqual(self.lane.repaired,3)
        await self.lane.process([push(7),push(8)],T+20,"ws")
        self.assertEqual(sum(b[1] for b in self.blocks()),8)

    async def test_recent_cannot_cover_whole_outage(self):
        self.api.recent=[tick(i) for i in range(3000,4000)]
        await self.lane.process([push(1)],T+100,"ws")
        await self.lane.process([push(3500)],T+4000,"ws")
        self.assertEqual((self.lane.repaired,self.lane.partial),(0,500))
        self.assertEqual(self.blocks()[1][0],"rest_partial")
        self.assertEqual(tick_summary(self.root,self.now+10,{})["perp"]["holes"],2998)

    async def test_multi_page_spot_endpoints_and_no_half_repair(self):
        self.lane.market="spot"
        await self.lane.process([push(1)],T+100,"ws")
        self.api.corrupt=2502
        with patch("monitor.raw_trades.asyncio.sleep",new_callable=AsyncMock):
            await self.lane.repair(1,push(2502))
            self.assertEqual(len(self.blocks()),1)
            self.api.corrupt=None
            self.lane.rest_after=0
            await self.lane.process([push(2502),push(2503)],T+3000,"ws")
        self.assertEqual(self.lane.repaired,2500)
        self.assertEqual([b[0] for b in self.blocks()],["ws","spot_history","spot_history","spot_history","ws"])
        self.assertEqual(sum(b[1] for b in self.blocks()),2503)
        self.assertEqual([p["fromId"] for _,_,p in self.api.calls],[1,1001,2001]*2)

    async def test_history_aborts_on_invalid_page_and_excess(self):
        with self.assertRaises(ValueError):
            await history_pages(self.api,1,12001)
        self.api.get=AsyncMock(return_value=[tick(1),tick(1),tick(3)])
        with self.assertRaises(ValueError):
            await history_pages(self.api,1,3)

    async def test_perp_inaccessible_or_conflicting_right_records_real_gap(self):
        self.api.recent=[tick(1),tick(2),tick(3,maker=True)]
        await self.lane.process([push(1),push(3)],T+5,"ws")
        self.assertEqual([b[1] for b in self.blocks()],[1,1])
        self.assertEqual(self.lane.repaired,0)
        with patch.object(Public,"blocked_until",{"perp":float("inf")}):
            await self.lane.process([push(7)],T+9,"ws")
        self.assertEqual(len(self.api.calls),1)
        self.assertEqual(tick_summary(self.root,self.now+1,{})["perp"]["holes"],4)

    async def test_socket_reader_failure_reaches_restart_loop(self):
        with patch("monitor.raw_trades.read_socket",side_effect=ValueError("broken reader")):
            with self.assertRaisesRegex(ValueError,"broken reader"):
                await self.lane.run()

    async def test_clock_and_storage_stop_the_lane(self):
        self.db.put_status("clock",{"state":"skew"})
        with self.assertRaisesRegex(Paused,"clock"):
            await self.lane.run()
        self.db.put_status("clock",{"state":"ok"})
        with patch("monitor.tape.can_store",return_value=False):
            with self.assertRaisesRegex(Paused,"reserve"):
                await self.lane.run()
        self.assertEqual(self.blocks(),[])

    async def test_rest_idle_fallback_then_ws_dedup(self):
        self.api.recent=[tick(1),tick(2)]
        q=asyncio.Queue(maxsize=QUEUE_LIMIT)
        values=[[],[(json.dumps(event(2)),T+10),(json.dumps(event(3)),T+10)]]
        async def source(*args):
            if not values:raise asyncio.CancelledError
            return values.pop(0)
        with patch("monitor.raw_trades.batch",side_effect=source):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(q)
        self.assertEqual([b[:2] for b in self.blocks()],[("startup",2),("ws",1)])
        self.assertEqual(self.db.status()["ticks_perp"]["origin"],"ws")

    async def test_queue_has_priority_during_slow_rest(self):
        q=asyncio.Queue()
        async def late(*args,**kwargs):
            q.put_nowait((json.dumps(event(2)),T+5))
            return [tick(i) for i in range(1,9)]
        self.api.get=late
        with patch("monitor.raw_trades.batch",side_effect=[[],asyncio.CancelledError]):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(q)
        self.assertEqual(self.blocks(),[])

    async def test_do_not_erase_gap_without_stored_left_anchor(self):
        for i in (1,4):
            self.api.recent=[tick(i) for i in (2,3,4)]
            await self.lane.process([push(i)],T+10,"ws")
        self.assertEqual((self.lane.repaired,self.lane.partial),(0,0))
        self.assertEqual(tick_summary(self.root,self.now+2,{})["perp"]["holes"],2)

    async def test_cache_one_rest_page_for_all_interior_gaps(self):
        self.api.recent=[tick(i) for i in range(1,10)]
        await self.lane.process([push(i) for i in (1,3,5,7)],T+10,"ws")
        self.assertEqual(len(self.api.calls),1)
        self.assertEqual(self.lane.repaired,3)
        self.assertEqual(sum(b[1] for b in self.blocks()),7)
        self.assertEqual(tick_summary(self.root,self.now+1,{})["perp"]["holes"],0)

    async def test_bad_duplicate_and_regression_leave_good_neighbours(self):
        await self.lane.process([push(1)],T+10,"ws")
        rows=[dict(push(1),qty="2"),dict(push(2),time=T),push(3),push(4)]
        await self.lane.process(rows,T+40,"ws")
        self.assertEqual(self.lane.rejected,2)
        self.assertEqual([r[:4] for r in self.blocks()],[("ws",1,1,1),("ws",2,3,4)])
        self.assertEqual(tick_summary(self.root,self.now+1,{})["perp"]["holes"],1)

    async def test_duplicate_probe_cannot_change_real_tail_age_or_origin(self):
        initial=await self.lane.process([tick(1),tick(2)],T+10,None)
        repeat=await self.lane.process([push(2)],T+500,"ws")
        self.assertEqual(repeat["origin"],"startup")
        self.assertEqual(repeat["probe_origin"],"ws")
        self.assertEqual(repeat["probed"],T+500)
        self.assertEqual(repeat["published"],initial["published"])
        self.assertEqual(repeat["received"],T+10)

    async def test_guard_reserves_room_for_ready_transaction(self):
        def near_cap():
            t=self.writer.tape
            for i in range(1,25):
                self.writer.write("spot",[tick(i)],T+500,False)
            t.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            t.cap=t.size()+256*1024+800
            with self.assertRaises(OverflowError):
                self.writer.write("spot",[tick(25)],T+500,False)
            self.assertEqual(t.conn.execute("select count(*) from blocks where ready is null").fetchone()[0],0)
            self.assertEqual(t.tail("spot")[0],24)
        await self.lane.worker(near_cap)

    async def test_malformed_fallback_does_not_drop_next_push(self):
        self.api.recent=[tick(2),tick(1)]
        with patch("monitor.raw_trades.batch",side_effect=[[],[(json.dumps(event(7)),T+9)],asyncio.CancelledError]):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(asyncio.Queue())
        self.assertEqual([b[:4] for b in self.blocks()],[("ws",1,7,7)])
        self.assertEqual(self.lane.rejected,1)

    async def test_malformed_json_fallback_keeps_waiting_ws(self):
        q=asyncio.Queue()
        async def malformed(*args,**kwargs):
            q.put_nowait((json.dumps(event(7)),T+10))
            return json.loads("{")
        self.api.get=malformed
        async def consume_queued(queue,idle):
            if self.lane.rejected==0:return []
            if queue.empty():raise asyncio.CancelledError
            return [queue.get_nowait()]
        with patch("monitor.raw_trades.batch",side_effect=consume_queued):
            with self.assertRaises(asyncio.CancelledError):
                await self.lane.consume(q)
        self.assertEqual(self.lane.rejected,1)
        self.assertEqual(self.blocks()[0][:4],("ws",1,7,7))

    async def test_spot_single_history_query_multiple_anchored_intervals(self):
        self.lane.market="spot"
        await self.lane.process([push(i) for i in (1,3,5,7,8)],T+10,"ws")
        self.assertEqual(self.api.calls,[("spot","historicalTrades",dict(fromId=1,limit=7))])
        self.assertEqual(self.lane.repaired,3)
        self.assertEqual([b[:2] for b in self.blocks()],
                         [("ws",1),("spot_history",1)]*3+[("ws",2)])
        self.assertEqual(tick_summary(self.root,self.now+10,{})["spot"]["holes"],0)

    async def test_one_forward_outlier_does_not_discard_rest_of_batch(self):
        await self.lane.process([push(1)],T+5,"ws")
        rows=[dict(push(2),time=T+900)]+[push(i) for i in range(3,100)]
        await self.lane.process(rows,T+100,"ws")
        self.assertEqual(self.lane.rejected,1)
        self.assertEqual([b[:4] for b in self.blocks()],[("ws",1,1,1),("ws",97,3,99)])

    async def test_peak_replay_rejects_price_swap_even_if_totals_match(self):
        prices=["48578","48577","48579","48578"]
        frames=[json.dumps(event(j+1,p=prices[j],T=t,E=t)) for j,t in enumerate((T-60001,T-60000,T-1,T))]
        k=candle()
        k[9],k[10]=k[5],k[7]
        def corrupt(frames):
            for row in replay_block(frames):
                if row[0] in (2,3):
                    row[2]=prices[4-row[0]]
                yield row
        with patch("monitor.raw_trades.FLUSH_SECONDS",.005),patch("monitor.peak_check.replay_block",corrupt):
            with self.assertRaisesRegex(ValueError,"replayed trade changed"):
                await replay(frames,"perp",k)

    async def test_bounded_batch_keeps_all_messages(self):
        q=asyncio.Queue(maxsize=QUEUE_LIMIT)
        for i in range(2001):q.put_nowait(i)
        self.assertEqual(await batch(q,.1),list(range(1000)))
        self.assertEqual(await batch(q,.1),list(range(1000,2000)))
        self.assertEqual(q.get_nowait(),2000)
