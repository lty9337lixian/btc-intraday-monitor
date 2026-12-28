"""Independent HTTPS Date sanity checks around a pair of Binance time requests."""
import asyncio
from email.utils import format_datetime, parsedate_to_datetime
from datetime import timezone
from ..phase6f import pilot
from ..feed import proxy
from .base import ensure

URL = "https://cp.cloudflare.com/generate_204"


def parse_date(s):
    d = parsedate_to_datetime(s)
    ensure(d and d.tzinfo==timezone.utc and s==format_datetime(d,usegmt=True),
           "noncanonical HTTPS Date")
    return int(d.timestamp())*1000


def public_stamp(status,headers):
    dates = headers.getall("Date",[])
    for key in ("Cache-Status","X-Cache","X-Cache-Status","CDN-Cache-Status","X-Proxy-Cache"):
        ensure(not any("hit" in value.lower() or "stale" in value.lower()
                       for value in headers.getall(key,[])),"cache evidence")
    for value in headers.getall("X-Cache-Hits",[]):
        ensure(all(part.strip()=="0" for part in value.split(",")),"cache hit count")
    ensure(status==204 and len(dates)==1 and not headers.getall("Age",[])
           and not headers.getall("Location",[])
           and all(x.upper() in ("DYNAMIC","BYPASS","MISS") for x in headers.getall("CF-Cache-Status",[])),
           "cached, redirected or missing external time")
    parse_date(dates[0])
    return dates[0]


async def independent(session,context):
    begin = pilot.clock()
    async with session.head(URL,ssl=context,proxy=proxy(),allow_redirects=False,
                            headers={"Cache-Control":"no-store, no-cache"},
                            middlewares=(pilot.one_attempt(),)) as r:
        stamp = public_stamp(r.status,r.headers)
    return dict(begin=begin,end=pilot.clock(),date=stamp)


async def market(session,context,t=None):
    vals = await asyncio.gather(*(pilot.fetch(session,context,m,t) for m in pilot.MARKETS))
    return dict(zip(pilot.MARKETS,vals))


async def batch(session,context):
    x,y = await asyncio.gather(market(session,context),independent(session,context))
    return x,y


def bounds(x,y,origin,start,end):
    pilot.batch(x,origin,start,end,True)
    ensure(set(y)=={"begin","end","date"},"invalid external source")
    intervals = []
    for r in [*x.values(),y]:
        a = pilot.tick(r["begin"],origin)
        b = pilot.tick(r["end"],origin)
        pilot.tick(r["end"],r["begin"])
        ensure(start<=a<=b<end and b-a<=2500 and r["end"][1]-r["begin"][1]<=2500,
               "clock transport")
        if r is y:
            d = parse_date(y["date"])
            intervals.append((d-1000-b,d+1000-a))
        else:
            d = r["body"]["serverTime"]
            intervals.append((d-b,d-a))
    agreement(intervals)
    return intervals


def agreement(intervals):
    lower = max([-750]+[a-100 for a,_ in intervals])
    upper = min([750]+[b+100 for _,b in intervals])
    ensure(lower<=upper,"no common external clock offset")
    return max(abs(n) for interval in intervals for n in interval)+100


def verify(t,origin,slot,decision,proof):
    ensure(set(slot)=={"core","pre","post"},"source set")
    x = slot["core"]
    stats = pilot.validate(t,origin,x,decision,proof)
    pre = bounds(x["before"],slot["pre"],origin,t+15000,t+60000)
    post = bounds(x["after"],slot["post"],origin,proof["at"],t+60000)
    limit = agreement(pre+post)
    earliest = min(v["begin"][0] for v in x["bars"].values())
    ensure(earliest-limit>=t+15000 and x["done"][0]+limit<t+60000,"external clock deadline")
    seq = extended(slot)
    pilot.timeline(origin,[seq])
    return dict(stats,all_clock_bound_ms=limit,deadline_margin_ms=t+60000-x["done"][0]-limit,
                independent_pre=slot["pre"]["date"],independent_post=slot["post"]["date"])


def extended(slot):
    x = slot["core"]
    return dict(x,before=dict(x["before"],external=slot["pre"]),
                after=dict(x["after"],external=slot["post"]))
