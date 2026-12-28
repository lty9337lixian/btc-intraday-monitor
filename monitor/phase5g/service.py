"""No listener. Identity-only preflight and separately selected foreground collection."""
from pathlib import Path
import sys
import asyncio
import json
import os
import signal
import time

import aiohttp

from .guard import CAP, MiB, Paused, TRIGGER
from .ledger import Ledger, MAX_ENTRIES
from .probe import LIVE, RESCAN_MS, Probe, alive, deployment, measure, quiet
from .transport import connect, Throttled


def preflight():
    # Deliberately does not require, create or enter any new state directory.
    root = deployment(preflight=True)
    ident = alive()
    if not quiet():
        raise Paused("pressure")
    probe = Probe(root)
    trades, review = probe.primary()
    depth = measure(LIVE/"depth", os.geteuid(), probe.device)
    alive(ident)
    return dict(mode="read_only_identity_only", trigger=TRIGGER, old_depth_bytes=depth,
                trades_base=trades, review_base=review, handoff_verified=False)


def backoff(failures, elapsed):
    failures = 1 if elapsed >= 300 else min(5, failures + 1)
    return failures, min(900, 60 * 2**(failures-1))


def progress(state, **counts):
    # Never log wire bodies, environment variables, credentials or exception text.
    print(json.dumps(dict(state=state, boundary="unverified", **counts),
                     separators=(",", ":")), flush=True)


async def collect(root, probe, stop):
    failures = 0
    while not stop.is_set():
        started = time.monotonic()
        try:
            probe(before_connect=True)
            probe.cached = None  # fresh free-space observation after obtaining the directory lock
            with Ledger(root, probe) as writer:
                if CAP - writer.used < 2*MiB or writer.entries + 3 > MAX_ENTRIES:
                    raise Paused("continuation_cap")
                progress("opening", old_depth_bytes=probe.depth, charged=writer.used)
                try:
                    await connect(writer, stop)
                except Throttled:
                    writer.unsafe = True  # a later seal error must not shorten the cooldown
                    raise
                finally:
                    if not writer.stream.bridges or writer.stream.pending:
                        writer.unsafe = True  # never hide a rate limit behind a missing anchor
            if stop.is_set():
                break
            raise ValueError("socket_ended")
        except Paused as exc:
            state = str(exc)
            if state == "continuation_cap":
                progress(state)
                return 75
            delay = RESCAN_MS//1000 if state == "standby" else 300
        except Throttled as exc:
            state, delay = "public_rate_limit", exc.seconds
        except (OSError, aiohttp.ClientError, ValueError, ArithmeticError, RecursionError):
            failures, delay = backoff(failures, time.monotonic()-started)
            state = "session_interrupted"
        if stop.is_set():
            break
        progress(state, retry_seconds=delay)
        # Small waits also accommodate unusually long Retry-After values.
        while delay > 0 and not stop.is_set():
            wait = min(900, delay)
            try:
                await asyncio.wait_for(stop.wait(), timeout=wait)
            except TimeoutError:
                delay -= wait
    progress("stopped")
    return 0


async def run():
    root = deployment()
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    return await collect(root, Probe(root), stop)


def main():
    release = Path("/opt/btc-depth-continuation/releases/5g-v1")
    if (Path(__file__).resolve() != release/"monitor/phase5g/service.py"
            or Path(sys.argv[0]).resolve() != release/"launcher.py"
            or not sys.flags.isolated or not sys.dont_write_bytecode
            or sys.argv[1:] not in (["--collect"], ["--preflight"])):
        return 78
    try:
        if sys.argv[1:] == ["--preflight"]:
            print(json.dumps(preflight()))
            return 0
        return asyncio.run(run())
    except (KeyError, ValueError, OSError, Paused):
        progress("identity_or_preflight_blocked")
        return 78


if __name__ == "__main__":
    raise SystemExit(78)  # Only the verified launcher can select a mode.
