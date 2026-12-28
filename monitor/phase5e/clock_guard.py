"""Probe quality and clock validity are independent. Never renew a failed anchor."""
import asyncio
import errno
import json
import time

from aiohttp import ClientError, ContentTypeError

from .feed import now_ms

TTL_MS = 150000


def judge(start, end, elapsed, server, network_error=None):
    rtt = end-start
    value_ok = type(server) is int and 0 < server < 2**63
    offset = server-(start+end)//2 if value_ok else None
    if elapsed < 0 or rtt < 0 or abs(rtt-elapsed)>100:
        state = "wall_step"
    elif network_error:
        state = "unreachable"
    elif not value_ok:
        state = "invalid"
    elif rtt>2000 or elapsed>2000:
        state = "slow" if start-1000 <= server <= end+1000 else "skew"
    else:
        state = "good" if abs(offset)<=1000 else "skew"
    return dict(state=state, wall=end, rtt=rtt, elapsed=elapsed, offset=offset, error=network_error)


def apply_probe(owner, report, mono_ns):
    when, state = report["wall"], report["state"]
    # Never write 'clock' on hold: put_status also resets 'at'. Wall/mono TTL must not slide.
    held = (state in {"slow","unreachable"} and owner.clock_sample.get("state")=="ok"
            and owner.clock_healthy(when))
    if not held:
        ok = state=="good"
        anchor = dict(state="ok" if ok else "skew", start=owner.start,
                      wall=when, rtt=report["rtt"], offset=report["offset"], mono_ns=mono_ns)
        owner.clock_ok_until = 0
        owner.clock_sample = anchor
        owner.db.put_status("clock", anchor)
        if ok:
            owner.clock_ok_until = when+TTL_MS
    result=dict(report, held=held, expires=owner.clock_ok_until,
                anchor_wall=owner.clock_sample.get("wall") if owner.clock_ok_until else None)
    owner.db.put_status("clock_probe", result)
    # Separate from the dashboard issue list. One tiny append per attempt; no raw errors.
    c=owner.db.conn
    with c:
        c.execute("""CREATE TABLE IF NOT EXISTS clock_probes_v1(
          id INTEGER PRIMARY KEY, run INTEGER, wall INTEGER, rtt INTEGER, elapsed INTEGER,
          offset INTEGER, state TEXT, error TEXT, held INTEGER, expires INTEGER)""")
        c.execute("INSERT INTO clock_probes_v1 VALUES(NULL,?,?,?,?,?,?,?,?,?)",
                  (owner.start,when,report["rtt"],report["elapsed"],report["offset"],
                   state,report["error"],int(held),owner.clock_ok_until))
    if state!="good":
        owner.db.issue("clock","probe_"+state+("_held" if held else "_paused"))
    return result


async def probe(owner):
    before, begin = now_ms(), time.monotonic_ns()
    server = error = invalid = None
    try:
        response = await owner.api.get("perp","time")
        if isinstance(response,dict):
            server = response.get("serverTime")
    except asyncio.CancelledError:
        raise
    except (ContentTypeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        invalid=type(exc).__name__
    except (TimeoutError, ConnectionError, ClientError, RuntimeError, OSError) as exc:
        if isinstance(exc,OSError) and exc.errno in (errno.ENOSPC,errno.EROFS):
            raise
        # The transport uses RuntimeError for HTTP errors. Programming errors fail closed.
        if isinstance(exc,RuntimeError) and not str(exc).startswith("HTTP "):
            raise
        error=type(exc).__name__
    end, mono = now_ms(), time.monotonic_ns()
    quality=judge(before,end,(mono-begin)//1_000_000,server,error)
    if invalid:
        quality['error']=invalid
    return apply_probe(owner,quality,mono)


async def sync(owner):
    while True:
        d=await probe(owner)
        await asyncio.sleep(60 if d["state"]=="good" else 10)
