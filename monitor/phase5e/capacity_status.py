"""Dashboard guard. The worker's own evidence must advance, independent of sampler health."""
from .feed import now_ms


def review_health(review):
    card=review.last_card
    end,visible=card if card else (None,None)
    fault=review.fault
    alive=review.worker.is_alive()
    now=now_ms()
    published=(card is not None and end+15000<=visible<=now<=end+100000
               and visible>=review.start)
    state=("stopped" if not alive else "blocked" if fault else
           "running" if published else "no_recent_card")
    return {"state":state,"queue":review.queue.qsize(),"fault":fault,"end":end,"visible":visible}


def warnings(statuses,now):
    start=statuses.get("run",{}).get("start")
    def current(d,ttl):
        at=d.get("at")
        return (type(start) is int and type(at) is int and 0<start<=at<=now
                and now-at<=ttl)
    issues=[]
    arc=statuses.get("archive") or {}
    if not current(arc,15000) or arc.get("state")!="ok":
        issues.append("原始盘口归档已暂停" if arc.get("state")=="full" and current(arc,15000)
                      else "原始归档待检查")
    for market,name in (("spot","现货"),("perp","永续")):
        d=statuses.get("ticks_"+market) or {}
        event,received,published=(d.get(k) for k in ("event","received","published"))
        if current(d,75000) and d.get("state") in ("full","reserve"):
            issues.append(name+"逐笔已暂停")
        elif not (current(d,30000) and d.get("state")=="ok"
                  and all(type(x) is int for x in (event,received,published))
                  and start<=received<=published<=d["at"] and event<=received+1000
                  and now-30000<=event and now-30000<=received and now-30000<=published
                  and type(d.get("backlog")) is int and 0<=d["backlog"]<10000):
            issues.append(name+"逐笔待检查")
    r=statuses.get("review_health") or {}
    end,vis=r.get("end"),r.get("visible")
    if not (current(r,15000) and r.get("state")=="running"
            and type(end) is int and type(vis) is int and end%60000==0
            and start<=vis<=r["at"] and end+15000<=vis<=now<=end+100000):
        issues.append("分钟复核待检查")
    return issues
