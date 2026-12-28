"""Versioned isolated package. No write into the original package or its captured database."""
from .candidate import BASE,require
VERSION="btc-5d3-buffer-v3"


def modify(payload):
    # The original test used a different clock in the replay producer than in its writer.
    fixture="tests/test_raw_trades.py"
    target=b'("storage", "raw_trades", "tape")'
    require(payload[fixture].count(target)==1,"fixture mismatch")
    payload[fixture]=payload[fixture].replace(target,b'("storage", "raw_trades", "tape", "peak_check")')
    compile(payload[fixture],fixture,"exec")
    name="monitor/raw_trades.py"
    src=payload[name].decode()
    edits=[
        ("def decode_batch(market, frames, details=False):",
         "def decode_batch(market, frames, details=False, receipts=False):"),
        ("                unique[key] = row",
         '''                if receipts:
                    row["_received"]=received
                unique[key] = row'''),
        ("self.worker(decode_batch, self.market, frames, True)",
         "self.worker(decode_batch, self.market, frames, True, True)"),
        ("        prev,rows,conflicts = await self.worker(",
         '''        if origin=="ws" and received>now_ms():
            # Check the full veto set first. Filter only after the writer trusts its clock.
            await self.worker(self.writer.prepare,self.market)
            rows,received=timed(self,rows,received,now_ms())
        prev,rows,conflicts = await self.worker('''),
        ("            self.rejected += len(blocked)\n            self.db.issue(self.name, f\"excluded_conflict:{min(blocked)}:{len(blocked)}\")",
         '''            rejected_ids(self,"excluded_conflict",blocked)'''),
        ("                self.rejected += len(conflicts)\n                self.db.issue(self.name, f\"excluded_conflict:{min(conflicts)}:{len(conflicts)}\")",
         '''                rejected_ids(self,"excluded_conflict",conflicts)'''),
        ("            self.excluded += len(events)",
         '''            ledger=getattr(self,"ws_seen",None)
            self.excluded += len(events) if ledger is None else len(events.keys()-ledger)
            if ledger is not None:
                ledger.update(events)'''),
        ("        if conflicts:\n            self.rejected += conflicts",
         '''        if origin=="ws":
            if received>now_ms():
                raise Paused("future_ws_receipt")
            if getattr(self,"ws_seen",None) is not None and self.ws_mark is None:
                self.ws_mark=(prev,self.repaired,self.partial)
        conflicts=fresh_count(self,"trade_conflict",conflicts)
        if conflicts:
            self.rejected += conflicts'''),
        ("from .feed import Public, SYMBOL, now_ms","from .feed import Public, SYMBOL, now_ms\nfrom .clock_buffer import retained, timed, fresh_count, rejected_ids"),
        ('result = await self.process(rows, max(r[1] for r in frames), "ws", excluded)',
         'result = await retained(self, rows, max(r[1] for r in frames), excluded, queue)'),
        ('if not frames or time.monotonic()-max(last_advance,last_rest) >= 3:',
         'if queue.empty() and (not frames or time.monotonic()-max(last_advance,last_rest) >= 3):'),
        ('                result = await self.process(page, received, None)',
         '''                try:
                    result = await self.process(page, received, None)
                except Paused as exc:
                    if str(exc) != "clock":
                        raise
                    # A stale REST tail cannot overtake pushes received while waiting.
                    self.db.put_status(self.name, {"state":"clock","probe_origin":"poll"})
                    if self.live is not None:
                        self.live.published("clock")
                    await asyncio.sleep(.2)
                    continue'''),
        ("        now = time.monotonic()\n        historical =",
         '''        if self.market=="perp" and right["id"]-left+1>1000:
            self.db.issue(self.name, "gap_over_recent_page:"+str(right["id"]-left-1))
        now = time.monotonic()
        historical ='''),
    ]
    for old,new in edits:
        require(src.count(old)==1,"source mismatch")
        src=src.replace(old,new)
    payload[name]=src.encode()
    tape=payload["monitor/tape.py"].decode()
    before="        last = self.tape.tail(market)\n        source = origin"
    require(tape.count(before)==1,"writer mismatch")
    tape=tape.replace(before,'''        if origin=="ws" and received>now_ms():
            raise Paused("future_ws_receipt")
        last = self.tape.tail(market)
        source = origin''')
    payload["monitor/tape.py"]=tape.encode()
    path=BASE/"monitor/phase5d/clock_buffer.py"
    require(path.resolve()==path and path.is_file(),"invalid local module")
    payload["monitor/clock_buffer.py"]=path.read_bytes()
    for name in ("monitor/clock_buffer.py","monitor/raw_trades.py","monitor/tape.py"):
        compile(payload[name],name,"exec")
