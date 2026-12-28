"""Candidate-only handling for short clock interruptions. No second input or actor."""
import asyncio
from time import monotonic
from monitor.tape import Paused

HOLD_SECONDS=15.0


def fresh_count(lane,key,count):
    # Old-ID screening reports a count. A retry screens the same WS batch again.
    ledger=getattr(lane,"ws_counts",None)
    if ledger is None:
        return count
    prior=ledger.get(key,0)
    ledger[key]=max(prior,count)
    return max(0,count-prior)


def rejected_ids(lane,reason,identifiers):
    keys=set(identifiers)
    record=getattr(lane,"ws_counts",None)
    if record is not None:
        seen=record.setdefault(reason,set())
        keys-=seen
        seen.update(keys)
    if keys:
        lane.rejected+=len(keys)
        lane.db.issue(lane.name,f"{reason}:{min(keys)}:{len(keys)}")


def timed(lane,rows,received,now):
    """The decoder has already checked duplicates and retained explicit vetoes."""
    valid=[r for r in rows if r.get("_received",received)<=now]
    if not valid:
        raise Paused("future_ws_receipt")
    rejected_ids(lane,"future_ws_receipt",[r["id"] for r in rows if r.get("_received",received)>now])
    return valid,max(r.get("_received",received) for r in valid)


def _settled(writer,market,previous):
    """This lane alone advances this market. Count durable rows even after interrupted publication."""
    rows=writer.tape.conn.execute(
        "SELECT first_id,last_id,n,source FROM blocks WHERE market=? AND last_id>? "
        "AND ready IS NOT NULL ORDER BY last_id",(market,previous))
    added=gap=repaired=partial=0
    for left,right,n,source in rows:
        added+=n
        gap+=right-(previous or left-1)-n
        previous=right
        if source in ("rest_bridge","spot_history"):
            repaired+=n
        elif source=="rest_partial":
            partial+=n
    return added,gap,repaired,partial


async def retained(lane,rows,received,excluded,queue,*,timer=monotonic,sleep=asyncio.sleep):
    """Retry the same WS batch. Never change the real reception or publication time.
    Only volatile frames still present in the finite queue can be preserved.
    """
    start=timer()
    suspended=False
    full=False
    lane.ws_counts={}
    lane.ws_seen=set()
    lane.ws_mark=None
    try:
        while True:
            if suspended and timer()-start>=HOLD_SECONDS:
                lane.db.issue(lane.name,f"clock_hold_expired:{len(rows)}:{queue.qsize()}")
                raise Paused("clock")
            try:
                if suspended:
                    # Recheck all preconditions before retry, including free space and exclusions.
                    await lane.worker(lane.writer.prepare,lane.market)
                    if timer()-start>=HOLD_SECONDS:
                        continue
                result=await lane.process(rows,received,"ws",excluded)
            except Paused as error:
                if str(error)=="future_ws_receipt":
                    lane.rejected+=len(rows)
                    lane.db.issue(lane.name,f"future_ws_receipt:{len(rows)}")
                    lane.db.put_status(lane.name,{"state":"future_ws_receipt","discarded":len(rows)})
                    if lane.live is not None:
                        lane.live.published("future_ws_receipt")
                    return None
                if str(error)!="clock":
                    raise
                if not suspended:
                    suspended=True
                    lane.db.issue(lane.name,f"clock_hold:{len(rows)}")
                    lane.db.put_status(lane.name,{"state":"clock","held":len(rows)})
                    if lane.live is not None:
                        lane.live.published("clock")
                if queue.full() and not full:
                    lane.db.issue(lane.name,"clock_queue_full")
                    full=True
                await sleep(.2)
                continue
            if suspended:
                lane.db.issue(lane.name,f"clock_retry_finished:{len(rows)}:{queue.qsize()}")
                if result is not None:
                    if lane.ws_mark is not None:
                        previous,prior_repaired,prior_partial=lane.ws_mark
                        added,gap,repaired,partial=await lane.worker(_settled,lane.writer,lane.market,previous)
                        lane.repaired=prior_repaired+repaired
                        lane.partial=prior_partial+partial
                        result.update(added=added,gap=gap,scope="clock_batch")
                        if gap:
                            lane.db.issue(lane.name,f"clock_retry_id_gap:{gap}")
                    result["clock_wait_ms"]=int((timer()-start)*1000)
            return result
    except asyncio.CancelledError:
        if suspended:
            lane.db.issue(lane.name,f"clock_hold_cancelled:{len(rows)}:{queue.qsize()}")
        raise
    finally:
        lane.ws_mark=lane.ws_seen=lane.ws_counts=None
