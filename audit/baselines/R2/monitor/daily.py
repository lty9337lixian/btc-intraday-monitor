"""Persist fixed 24-hour quality windows without restarting the feed."""
import asyncio
import os
import tempfile

from .audit import audit
from .feed import now_ms
from .trends import totals
from .storage import DB, encode

DAY_MS = 86400000


def checkpoint(directory, now):
    db = DB(directory, readonly=True)
    try:
        db.conn.execute("BEGIN")
        anchor = db.conn.execute("SELECT min(started) FROM runs WHERE budget IS NULL").fetchone()[0]
        if anchor is None:
            return 0
        folder = directory / "reports"
        folder.mkdir(mode=0o700, exist_ok=True)
        pending = 0
        for start in range(anchor, now-DAY_MS+1, DAY_MS):
            dest = folder / f"quality-{start}.json"
            if dest.exists():
                continue
            data = audit(db, (start, start+DAY_MS))
            data["mode"] = "fixed_24h"
            data["market_published_by_window_end"] = totals(db, start, start+DAY_MS, start+DAY_MS)
            data["raw_accounting"] = "Snapshot bytes of segments starting in this window"
            data["process_starts"] = db.conn.execute(
                "SELECT count(*) FROM runs WHERE started>=? AND started<? AND budget IS NULL",
                (start, start+DAY_MS)).fetchone()[0]
            # Never label a calendar window as proof of an uninterrupted process.
            data["state"] = "window_closed"
            with tempfile.NamedTemporaryFile("w", dir=folder, prefix=".quality-") as f:
                f.write(encode(data)+"\n")
                f.flush()
                os.fsync(f.fileno())
                os.link(f.name, dest)
            pending += 1
        return pending
    finally:
        db.close()


async def schedule(directory):
    while True:
        await asyncio.to_thread(checkpoint, directory, now_ms())
        await asyncio.sleep(60)
