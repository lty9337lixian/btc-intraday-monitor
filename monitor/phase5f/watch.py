"""Read-only, bounded probes. Included by digest in the pinned 5A reader."""
if __package__:
    from .wire import *
    from ..phase5e.probe import LIVE, inspect, service, millis, PIN

WATCH_BINDING = None
WATCH_ROWS = []


def check_owner(ident):
    # Never export the invocation identifier, file handles or host details.
    files = [exact(LIVE / name) for name in DBS]
    wanted = {(v.st_dev, v.st_ino) for v in files}
    ensure(len(wanted) == len(DBS), "aliased databases")
    for p in Path(f"/proc/{ident[0]}/fd").iterdir():
        try:
            v = p.stat()
        except FileNotFoundError:
            continue
        wanted.discard((v.st_dev, v.st_ino))
        if not wanted:
            break
    ensure(not wanted, "unheld database")
    return digest(encode([ident, [(v.st_dev, v.st_ino) for v in files], PIN]))


def recent(name, sql, args=()):
    path = LIVE / name
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=.035)) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("PRAGMA trusted_schema=OFF")
        deadline = time.monotonic()+.10
        conn.set_progress_handler(lambda: int(time.monotonic()>deadline), 400)
        return conn.execute(sql, args).fetchall()


def bounded_status(*,pinned=False):
    d = inspect(LIVE)
    # Only 5A's short transition to full can receive a single bounded reread.
    if not pinned and d.get("archive", {}).get("state") == "full" and "cap" not in d["archive"]:
        time.sleep(5.2)
        d = inspect(LIVE)
    ensure(d.get("archive", {}).get("cap") == 8*GIB, "archive limit unavailable")
    return d


def timely(d, cards, holes, incidents, start):
    now = d["end_ms"]
    ensure(0 <= now-d["start_ms"] < 3000, "slow telemetry")
    ensure(not d["last_clock_gaps"], "clock gap")
    t,kind=d["last_decision"]
    ensure(0<=now-t<=330000 and kind!="gap","recent decision gap")
    ensure(all(d["ticks_"+m]["state"]=="ok" for m in ("spot","perp")), "paused trades")
    ensure(not any(t >= start for t in holes), "recent trade gap")
    ensure(not incidents, "recent collector warning")
    ensure(len(cards)>=2 and tuple(cards[0][:2])==tuple(d["latest_card"])
           and 0<=now-cards[0][0]<=100000, "stale minute")
    for idx,(end,visible,made) in enumerate(cards):
        ensure(end%60000==0 and end==cards[0][0]-idx*60000 and
               end+15000<=made<=visible<=min(end+17000,now),"minute delay or gap")


def reconcile(holes,start,now,minutes):
    """A single skipped perp ID is not a proven missing public fill.
    Require an independent comparison of every affected minute. No gap is erased.
    """
    from decimal import Decimal
    by_end={m['end']:m for m in minutes}
    selected={after//60000 for _,_,after,noticed in holes if noticed>=start}
    affected={}
    pending=equal=0
    for count,before,after,noticed in holes:
        if after//60000 not in selected:continue
        ensure(count==1 and 0<=after-before<=2000 and before//60000==after//60000
               and after-1000<=noticed<=after+5000,"recent trade gap")
        end=(after//60000+1)*60000
        affected[end]=affected.get(end,0)+1
    for end,n in affected.items():
        proof=by_end.get(end)
        if proof is None or proof['state']=='invalid':
            ensure(now<=end+90000,"unresolved trade gap")
            pending+=n
            continue
        ensure(proof['state']=='jump_equal' and proof['count']==proof['expected']
               and proof['skipped']==n and len(proof['differences'])==5
               and all(Decimal(x)==0 for x in proof['differences']),"recent trade gap")
        equal+=n
    return pending,equal


def observe(ident, start, d, load, memory):
    binding = check_owner(ident)
    if WATCH_BINDING is not None:
        ensure(binding==WATCH_BINDING, "baseline identity changed")
    # Check the last three closed cards. Read the same prefix even during a card commit.
    cards = recent("review.sqlite","SELECT end,visible,generated FROM cards "
                   "WHERE version=? AND end<=? AND visible IS NOT NULL ORDER BY end DESC LIMIT 3",
                   ("btc-review-1m-v1",d["latest_card"][0]))
    holes=[r[0] for r in recent("trades.sqlite",
           "SELECT noticed FROM holes WHERE market='spot' ORDER BY lo DESC LIMIT 1")]
    perps=recent("trades.sqlite","SELECT hi-lo+1,before_ms,after_ms,noticed FROM holes "
                 "WHERE market='perp' ORDER BY lo DESC LIMIT 128")
    ensure(len(perps)<128 or perps[-1][3]<start-65000,"recent trade gap")
    evidence={}
    for market in ("spot","perp"):
        body=recent("record.sqlite","SELECT body FROM status WHERE name=?",("verified_"+market,))[0][0]
        minutes=json.loads(body)["minutes"]
        ensure(minutes and 0<=d["end_ms"]-minutes[-1]["end"]<=125000
               and not any(x["end"]>=start and x["state"]=="different" for x in minutes),
               "recent collector warning")
        evidence[market]=minutes
    pending,equal=reconcile(perps,start,d["end_ms"],evidence["perp"])
    # A periodic book refresh may be routine. Other recent faults require investigation.
    issues = recent("record.sqlite","SELECT stamp,source,reason FROM issues ORDER BY id DESC LIMIT 128")
    ensure(len(issues)<128 or issues[-1][0]<start,"recent collector warning")
    incidents = [t for t,k,v in issues if t>=start and not (k=="book" and v=="Gap:refresh_coverage")
                 and not (k=="ticks_perp" and v=="id_gap:1"
                          and any(0<=t-noticed<5000 for _,_,_,noticed in perps))]
    timely(d,cards,holes,incidents,start)
    ensure(service()==ident and check_owner(ident)==binding,"changed while inspecting")
    ensure(0<=millis()-d["end_ms"]<3000,"stale telemetry")
    return dict(ms=d["end_ms"], binding=binding, pid=ident[0], restarts=ident[2],
                started=d["run"]["start"], sizes=d["sizes"], free=d["free"],
                raw=d["archive"]["bytes"], archive=d["archive"]["state"],
                valid=d["valid_seconds"], cards=cards, rtt=d["clock"]["rtt"],
                pending=pending, jump_equal=equal,
                lanes=d["lanes"], backlog=[d["ticks_"+m]["backlog"] for m in ("spot","perp")],
                load=round(load,3), available_kib=memory, decision=d["last_decision"])


def watch_main(skip):
    ensure(not skip, "bad watch request")
    guard = Guard(passive=True)
    stop = time.monotonic()+600
    while True:
        head(sys.stdout.buffer,WATCH_ROWS[-1])
        remaining = stop-time.monotonic()
        if remaining<=0 and not WATCH_ROWS[-1]["pending"]:
            break
        ensure(remaining>=-120,"unresolved trade gap")
        time.sleep(min(20,remaining) if remaining>0 else 10)
        guard.poll(force=True)
    head(sys.stdout.buffer, dict(done=digest(encode(WATCH_ROWS))))
