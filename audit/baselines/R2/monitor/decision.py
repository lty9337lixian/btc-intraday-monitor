"""UTC cutoff decisions, replayable against immutable bar revisions."""
from contextlib import closing
from hashlib import sha256

from .feed import STEP, floor_bar
from .rules import Gate, VERSION, GRACE, HOUR, EVENTS, WINDOW, factors, bucket, stats, vwap
from .storage import DB, encode
import json


def at_cutoff(db,t):
    cutoff=t+GRACE
    perp, pi=db.visible("perp",t-(WINDOW+17)*STEP,t,cutoff)
    spot, si=db.visible("spot",t-288*STEP,t,cutoff)
    # Hash the ordered revision IDs and retain enough metadata to reconstruct the full set.
    ids=[pi,si]
    digest=sha256(encode(ids).encode()).hexdigest()
    _,f,s,q,p,rv,med,n=next(factors(perp,spot,t,t+STEP))
    d={"cutoff":cutoff,"input_hash":digest,"recent_ids":[[seq.get(t-j*STEP) for j in (2,1,0)] for seq in ids],
       "market":{"spot":stats(spot,t,s),"perp":stats(perp,t,f)},
       "vwap":{"spot":vwap(spot,t),"perp":vwap(perp,t)},
       "p95":float(q) if q is not None else None,"p975":float(p) if p is not None else None,
       "history_n":n,"rv":rv,"med":med,"stratum":bucket(t,f,p,rv,med)}
    secs=db.conn.execute("SELECT t,body FROM seconds WHERE t>=? AND t<? AND ok=1 ORDER BY t",
                         (t-60000,t)).fetchall()
    values=[json.loads(b) for _,b in secs]
    full=(len(values)==60 and len({x["generation"] for x in values})==1
          and [k for k,_ in secs]==list(range(t-60000,t,1000))
          and all(x.get("sampled",t)<t for x in values))
    d["book_valid_seconds"]=len(values)
    d["book_60s"]=sum(x["i10"] for x in values)/60 if full else None
    d["book_signed"]=d["book_60s"]*(1 if f>0 else -1) if full and f else None
    if f is None:
        d["reason"]="missing_perp"
    elif q is None:
        d["reason"]="insufficient_baseline"
    elif s is None:
        d["reason"]="missing_spot"
    return f,s,q,d


def compute_live(directory,t):
    db=DB(directory,readonly=True)
    try:
        return at_cutoff(db,t)
    finally:
        db.close()


def resume(db,started,*,limit=None):
    prev=db.conn.execute("SELECT t,cooldown,segment FROM decisions WHERE version=? ORDER BY t DESC LIMIT 1",
                         (VERSION,)).fetchone()
    seed=db.directory/"handover.json"
    if seed.is_file():
        h=json.loads(seed.read_text())
        event,last,until=(h[k] for k in ("event_t","last_t","until"))
        if (h["version"]!=VERSION or h["kind"] not in EVENTS
            or any(type(n) is not int or n%STEP for n in (event,last,until))
            or not 0<event<=last<until or until-event!=HOUR or last>started):
            raise ValueError("invalid cooldown handover")
        if not prev:
            prev=(last,until,0)
        elif prev[0]>=last:
            prev=(prev[0],max(prev[1],until),prev[2])
    if not prev:
        # A fresh observer never issues a retrospective notification.
        return floor_bar(started)+STEP,Gate()
    t=prev[0]+STEP
    g=Gate(*prev[1:])
    if limit is not None and (type(limit) is not int or limit<=0):
        raise ValueError("positive batch size required")
    while t+GRACE<started:
        if limit is not None:
            if not limit:return t,None
            limit-=1
        db.record(VERSION,t,g.unknown(t),g.until,g.segment,{"reason":"offline","cutoff":t+GRACE},False)
        t+=STEP
    return t,g


def mature(db,now):
    # The batch limit applies to scorable events, not to the oldest missing rows.
    # Unscored decisions remain eligible. Window-level missing counts belong to 5C.
    sql="""SELECT d.t,d.body FROM decisions d LEFT JOIN labels l USING(version,t)
           WHERE d.version=? AND d.t<=? AND d.result IN ('opp','same','zero','unknown') AND l.t IS NULL
           AND EXISTS (SELECT 1 FROM bars WHERE market='perp' AND t=d.t+? AND received<=? AND ready<=?)
           AND EXISTS (SELECT 1 FROM bars WHERE market='perp' AND t=d.t+? AND received<=? AND ready<=?)
           ORDER BY d.t"""
    pending=[]
    args=(VERSION,now-14*STEP,2*STEP,now,now,14*STEP,now,now)
    with closing(db.conn.execute(sql,args)) as rows:
        for t,body in rows:
            try:
                ratio=json.loads(body)["market"]["perp"]["ratio"]
            except (ValueError,KeyError,TypeError):
                continue
            if type(ratio) not in (int,float) or not 0<abs(ratio)<=1:
                continue  # No defensible direction. Keep this event unscored.
            bars,refs=db.visible("perp",t+2*STEP,t+14*STEP,now)
            if t+2*STEP not in bars or t+14*STEP not in bars:
                continue
            a=bars[t+2*STEP].o  # bar opens at T+5
            b=bars[t+14*STEP].o  # bar opens at T+65
            result={"base":str(a),"end":str(b),"input_ids":[refs[t+2*STEP],refs[t+14*STEP]],
                    "directional_change":float((b/a-1)*(1 if ratio>0 else -1))}
            pending.append((VERSION,t,now,encode(result)))
            if len(pending)==100:
                break
    if pending:
        with db.conn:
            db.conn.executemany("INSERT OR IGNORE INTO labels VALUES(?,?,?,?)",pending)
