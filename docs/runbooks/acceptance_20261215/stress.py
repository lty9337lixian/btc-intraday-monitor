"""Offline only, fresh databases under private temporary storage, two public samples."""
import asyncio
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from monitor.feed import now_ms
from monitor.peak_check import replay
from monitor.raw_trades import QUEUE_LIMIT
from monitor.storage import DB
from monitor.tape import Paused, TAPE_LIMIT, Writer, replay_block
from tests.replay_foundation_samples import load, seed


def push(sample, market):
    t = sample["card"][1]
    evidence = next(json.loads(x[-1])["rows"][-1] for x in sample["evidence"]
                    if x[1] == market + "_bar" and x[3] == t)
    partial = []
    before = after = None
    for _, m, lo, hi, start, stop, n, _, _, source, digest, blob in sorted(sample["blocks"]):
        if m != market:
            continue
        assert source == "ws"
        for k, tm, p, q, _, maker, rpi in replay_block((lo,hi,start,stop,n,blob,digest)):
            ev = dict(e="trade", s="BTCUSDT", t=k, E=tm, T=tm, p=p, q=q, m=maker)
            if rpi is not None:
                ev["isRPITrade"] = rpi
            if m == "perp":
                ev["X"] = "MARKET"
            line = json.dumps(ev, separators=(",",":"))
            if tm < t-60000:
                before = line
            elif tm < t:
                partial.append(line)
            elif after is None:
                after = line
    assert before and after and len(partial) == evidence[8]
    partial.insert(0,before)
    partial.append(after)
    result = asyncio.run(replay(partial, market, evidence))
    assert result["max_queue"] <= QUEUE_LIMIT and result["count"] == len(partial)-2
    return result


def capacity(row, spare):
    # Only the disposable directory created here can be used. No real data file is padded.
    assert sys.platform == "linux"
    with TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        seed(root,row)
        with closing(DB(root)) as db, closing(Writer(root)) as w:
            db.put_status("clock", {"state":"ok"})
            tape = w.tape
            assert tape.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (0,0,0)
            assert tape.path == root / "trades.sqlite" and not tape.path.is_symlink()
            first = tape.tail("spot")
            n = tape.conn.execute("SELECT count(*) FROM blocks").fetchone()[0]
            with tape.path.open("r+b") as stream:
                stream.truncate(TAPE_LIMIT-spare)
            logical = tape.size()
            allocated = tape.path.stat().st_blocks*512
            assert allocated < 12*1024**2 and TAPE_LIMIT-spare <= logical < TAPE_LIMIT
            now = now_ms()
            page = [dict(id=first[0]+1, time=now, price="100", qty="1", isBuyerMaker=True)]
            try:
                addition = w.write("spot",page,now,False,"ws")["added"]
            except Paused as e:
                assert str(e) == "full"
                addition = 0
            assert addition == int(spare >= 3*1024**2)
            assert tape.conn.execute("SELECT count(*) FROM blocks").fetchone()[0] == n+addition
            assert tape.tail("spot")[0] == first[0]+addition
            assert tape.conn.execute("PRAGMA quick_check").fetchone() == ("ok",)
            return dict(logical_before=logical,allocated=allocated,logical_after=tape.size(),
                        synthetic_rows=addition,original_blocks=n,integrity="ok")


def compat(row):
    # The legacy process is given a disposable copy prepared by the candidate writer.
    root=Path.cwd()/"compat_copy"
    root.mkdir(mode=0o700)
    seed(root,row)
    with closing(DB(root)) as db, closing(Writer(root)) as w:
        db.put_status("clock",{"state":"ok"})
        now=now_ms()
        w.exclude_perp({w.tape.tail("perp")[0]+1:("NA",now,now)})
        key=w.tape.tail("spot")[0]+1
        assert w.write("spot",[dict(id=key,time=now,price="100",qty="1",isBuyerMaker=False)],
                       now,False,"ws")["added"]==1
    return dict(blocks=len(row["blocks"])+1,seconds=len(row["seconds"]),
                body=sha256(row["card"][-2].encode()).hexdigest(),tail=key)


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in ([], ["--private-linux"]):
        raise RuntimeError("expected a normal Python process")
    old, high = load()
    for m in ("spot", "perp"):
        print(json.dumps(dict(peak=push(high,m),limit=QUEUE_LIMIT)))
    if sys.argv[1:]:
        for size in [1024*1024*3,1024*128]:
            print(json.dumps(dict(capacity=capacity(old,size))))
        print(json.dumps(dict(expect_legacy=compat(old))))
