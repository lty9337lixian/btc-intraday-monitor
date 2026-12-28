"""UTC cutoff decisions, replayable against immutable bar revisions."""
from contextlib import closing
from hashlib import sha256

from .feed import STEP, floor_bar
from .rules import Gate, VERSION, GRACE, HOUR, EVENTS, WINDOW, factors, bucket, stats, vwap
from .storage import DB, DECISION_FENCE, encode
import json

_AUTO = object()
_LEGACY = object()


def _proof(fence, t):
    """A missing prefix disables candles. A missing slot disables only that book second."""
    cutoff=t+GRACE
    if (not isinstance(fence,dict) or fence.get("version")!=DECISION_FENCE
            or fence.get("end")!=t or fence.get("cutoff")!=cutoff):
        fence={}
    bars=fence.get("bars")
    if not (isinstance(bars,list) and len(bars)==2 and all(type(x) is int for x in bars)
            and 0<=bars[0]<2**63 and 0<bars[1]<=cutoff):
        bars=None
    slots=fence.get("seconds")
    if not isinstance(slots,list) or len(slots)!=60:
        slots=[None]*60
    ready=[r if type(r) is int and t-60_000+i*1000<=r<=cutoff else None
           for i,r in enumerate(slots)]
    return dict(version=DECISION_FENCE,end=t,cutoff=cutoff,bars=bars,seconds=ready)


def at_cutoff(db,t,*,fence=_AUTO):
    """Replay the saved proof. Keep unversioned calculations for old rows and fixtures only."""
    cutoff=t+GRACE
    if fence is _AUTO:
        row=db.conn.execute("SELECT body FROM decisions WHERE version=? AND t=?",(VERSION,t)).fetchone()
        if row:
            fence=json.loads(row[0]).get("input_fence",_LEGACY)
        elif db.context_tracking is not None:
            fence=db.decision_fence(t,cutoff)
        else:
            fence=_LEGACY
    if fence is _LEGACY:
        max_id, bar_at=None,cutoff
    else:
        fence=_proof(fence,t)
        max_id, bar_at=fence["bars"] or (0,0)
    perp, pi=db.visible("perp",t-(WINDOW+17)*STEP,t,bar_at,max_id=max_id)
    spot, si=db.visible("spot",t-288*STEP,t,bar_at,max_id=max_id)
    # Hash the ordered revision IDs and retain enough metadata to reconstruct the full set.
    ids=[pi,si]
    _,f,s,q,p,rv,med,n=next(factors(perp,spot,t,t+STEP))
    d={"cutoff":cutoff,"recent_ids":[[seq.get(t-j*STEP) for j in (2,1,0)] for seq in ids],
       "market":{"spot":stats(spot,t,s),"perp":stats(perp,t,f)},
       "vwap":{"spot":vwap(spot,t),"perp":vwap(perp,t)},
       "p95":float(q) if q is not None else None,"p975":float(p) if p is not None else None,
       "history_n":n,"rv":rv,"med":med,"stratum":bucket(t,f,p,rv,med)}
    rows=db.conn.execute("SELECT t,body FROM seconds WHERE t>=? AND t<? AND ok=1 ORDER BY t",
                         (t-60000,t))
    marked=None
    if fence is not _LEGACY:
        d["input_fence"]=fence
        marked=dict(zip(range(t-60_000,t,1000),fence["seconds"]))
    secs=[]
    for k,body in rows:
        if marked is not None and marked.get(k) is None:
            continue
        value=json.loads(body)
        if marked is not None:
            sampled=value.get("sampled")
            if type(sampled) is not int or not k<=sampled<k+1000 or sampled>marked[k]:
                continue
        secs.append((k,value))
    # Bind the publication proof and the actual seconds used. Later inserts in a
    # previously unconfirmed slot cannot affect either the mean or its replay hash.
    inputs=ids if fence is _LEGACY else [ids,fence,secs]
    d["input_hash"]=sha256(encode(inputs).encode()).hexdigest()
    values=[v for _,v in secs]
    full=(len(values)==60 and len({x["generation"] for x in values})==1
          and [k for k,_ in secs]==list(range(t-60000,t,1000))
          and all(x.get("sampled",t)<t for x in values))
    d["book_valid_seconds"]=len(values)
    d["book_60s"]=sum(x["i10"] for x in values)/60 if full else None
    d["book_signed"]=d["book_60s"]*(1 if f>0 else -1) if full and f else None
    if fence is not _LEGACY and fence["bars"] is None:
        d["reason"]="unconfirmed_bars"
    elif f is None:
        d["reason"]="missing_perp"
    elif q is None:
        d["reason"]="insufficient_baseline"
    elif s is None:
        d["reason"]="missing_spot"
    return f,s,q,d


def compute_live(directory,t,fence=None):
    """Live calls fail closed without the recorder's post-commit proof."""
    db=DB(directory,readonly=True)
    try:
        return at_cutoff(db,t,fence=fence)
    finally:
        db.close()


def resume(db,started):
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
    while t+GRACE<started:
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
