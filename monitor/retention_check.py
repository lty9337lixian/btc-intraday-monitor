"""Checks performed on private, closed snapshot copies, never on an active source."""
from collections import Counter, defaultdict
from contextlib import closing
from decimal import Decimal, localcontext
from types import SimpleNamespace
import json
import zlib

from .offline_archive import database, require, DATABASES, RAW, SHA
from .review_store import ReviewStore
from .minute_review import VERSION, GRACE
from .quality import verify_minute
from .review_detail import Segments, Budget
from .storage import DB, encode
from .offline_archive import encode as canonical
from .decision import at_cutoff
from .rules import VERSION as DECISION, Gate, EVENTS
from .supply_source import M, S, recorded, published
from .tape import MARKETS, FIELDS, replay_block
from .depth import Book
from .depth_trial import decode_segment, LIMIT

# Only these fields may make a one-way transition after a snapshot.
KEYS = {
    "record.sqlite": {"runs":"id","files":"name","seconds":"t","market":"id","bars":"id",
                      "issues":"id","decisions":"version,t","labels":"version,t"},
    "review.sqlite": {"cards":"version,end","evidence":"run,channel,seq",
                      "interruptions":"version,first_end"},
    "trades.sqlite": {"blocks":"id","holes":"market,lo","perp_exclusions":"seq"},
}
PENDING = {"runs":"stopped","bars":"ready","market":"ready","blocks":"ready",
           "evidence":"ready","cards":"visible","perp_exclusions":"confirmed"}


def tables(c):
    return {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def extends(old, new, name):
    """Ordered merge, checking every previously archived stable row incl. unknowns.
    Operational outbox and status are per-snapshot state. They are never replayed here.
    """
    with closing(database(old)) as prior, closing(database(new)) as later:
        for table, keys in KEYS[name].items():
            if table=="perp_exclusions" and table not in tables(prior):
                continue
            sql=f"SELECT {keys},* FROM {table} ORDER BY {keys}"
            left,right=prior.execute(sql),later.execute(sql)
            require(left.description==right.description,"schema changed")
            columns=[x[0] for x in left.description]
            n=len(keys.split(","))
            current=next(right,None)
            for record in left:
                while current and current[:n]<record[:n]:
                    require(table not in ("runs","issues","bars","market","blocks","perp_exclusions",
                                          "seconds","cards","decisions"),"insertion below saved high water")
                    current=next(right,None)
                require(current and current[:n]==record[:n],"lost historical row: "+table)
                if record!=current:
                    field=PENDING.get(table)
                    require(field is not None and record[columns.index(field)] is None and
                            type(current[columns.index(field)]) is int and
                            current[columns.index(field)]>0,"historical row changed: "+table)
                    allow={field}
                    if table=="perp_exclusions":
                        allow.add("reanchored")
                    require(all(a==b or k in allow for k,a,b in zip(columns,record,current)),
                            "changed payload during publication")
                current=next(right,None)


def registry(root):
    with closing(database(root/"record.sqlite")) as c:
        rows=list(c.execute("SELECT name,length,sha256 FROM files ORDER BY name"))
    require(0<len(rows)<=250000,"empty or oversized sealed set")
    require(all(RAW.fullmatch("depth/"+k) and type(n) is int and 0<n<=LIMIT and SHA.fullmatch(h)
                for k,n,h in rows),"invalid registered depth")
    return rows


def check_vetoes(db,upper):
    if "perp_exclusions" not in tables(db):
        return dict(present=False)
    prior=published=pending=reset=0
    for seq,ident,kind,stamp,received,conflict,confirmed,reanchored in db.execute(
            "SELECT seq,id,kind,event_ms,received,conflict,confirmed,reanchored FROM perp_exclusions ORDER BY seq"):
        require(seq==prior+1 and type(ident) is int and ident>0 and
                kind in ("NA","ADL","INSURANCE_FUND","excluded") and type(received) is int
                and received>0 and (stamp is None or type(stamp) is int and 0<stamp<=received+1000)
                and conflict in (0,1) and reanchored in (0,1),"invalid exclusion event")
        if confirmed is None:
            require(not reanchored,"unpublished exclusion marker")
            pending+=1
        else:
            require(not pending and type(confirmed) is int and 0<confirmed<=upper
                    and published<=confirmed and (reanchored or received<=confirmed),
                    "invalid exclusion clock")
            published=confirmed
            reset+=reanchored
        prior=seq
    return dict(present=True,count=prior,pending=pending,reanchored=reset)


def scan_tape(c):
    totals={}
    hole_count=0
    for market in MARKETS:
        holes=iter(c.execute("SELECT market,lo,hi,before_ms,after_ms,noticed FROM holes "
                             "WHERE market=? ORDER BY lo",(market,)))
        origins=Counter()
        previous=None
        trades=blocks=unpublished=0
        for row in c.execute(f"SELECT {FIELDS},id,received,ready,source FROM blocks WHERE market=? ORDER BY id",
                             (market,)):
            require(0<row[4]<=1000 and len(row[5])<=262144,"oversized trade block")
            u=zlib.decompressobj()
            u.decompress(row[5],262144)
            require(u.eof and not u.unused_data,"invalid trade block")
            fills=replay_block(row[:7])
            for trade in fills:
                require(len(trade)==7 and type(trade[0]) is type(trade[1]) is int and trade[0]>0
                        and 0<trade[1]<=row[8]+1000 and type(trade[5]) is bool and
                        all(Decimal(v).is_finite() and Decimal(v)>0 for v in trade[2:4]),"invalid fill")
                if previous:
                    require(previous[0]<trade[0] and previous[1]<=trade[1],"trade sequence")
                    if trade[0]>previous[0]+1:
                        require(next(holes,None)==(market,previous[0]+1,trade[0]-1,previous[1],trade[1],row[8]),
                                "missing or wrong trade gap")
                        hole_count+=1
                previous=trade[0],trade[1]
            require(row[10] in ("startup","poll","recovery","spot_history","ws","rest_bridge","rest_partial")
                    and (row[10]!="spot_history" or market=="spot"),"invalid trade origin")
            origins[row[10]]+=len(fills)
            blocks+=1
            trades+=len(fills)
            if row[9] is None:
                unpublished+=1
            else:
                require(row[9]>=row[8],"invalid block publication time")
        require(previous is not None,"missing market")
        require(next(holes,None) is None,"extra trade gap")
        totals[market]=dict(sources=dict(origins),blocks=blocks,trades=trades,last_id=previous[0],last_ms=previous[1],
                            unpublished=unpublished)
    require(sum(x["blocks"] for x in totals.values())==c.execute("SELECT count(*) FROM blocks").fetchone()[0],
            "unexpected market")
    require(hole_count==c.execute("SELECT count(*) FROM holes").fetchone()[0],"unexpected trade gaps")
    return totals


def replay_raw(root,registered,targets):
    # One update can support more than one natural second. Check each, including checkpoints.
    missing=set(targets)
    index=defaultdict(list)
    for t,x in targets.items():
        index[x["generation"],x["u"]].append(t)
    def match(book):
        if book.synced:
            for t in index.get((book.generation,book.last),()):
                sample=targets[t]
                found=dict(book.summary(sample["sampled"]),sampled=sample["sampled"])
                if found==sample:
                    missing.discard(t)
    events=0
    for row in registered:
        path=root/"depth"/row[0]
        require(path.stat().st_size==row[1],"wrong depth length")
        stream=decode_segment(row,path.read_bytes())
        book=Book.restore(next(stream))
        match(book)
        for ts,event in stream:
            require(book.apply(event,ts),"raw update rejected")
            match(book)
            events+=1
    require(not missing,"unsealed or mismatched book seconds")
    return events


def replay_decisions(db,start,stop,upper):
    expected=list(range((start//S+1)*S,stop+1,S))
    prev=db.conn.execute("SELECT t,cooldown,segment FROM decisions WHERE version=? AND t<=? "
                         "ORDER BY t DESC LIMIT 1",(DECISION,start)).fetchone()
    if prev:
        require(prev[1]>=0 and prev[2]>=0 and (not expected or prev[0]+S==expected[0]),
                "missing decision predecessor")
    gate=Gate(*prev[1:]) if prev else Gate()
    seen={}
    labels=gaps=legacy=0
    for t,kind,until,segment,body in db.conn.execute(
            "SELECT t,result,cooldown,segment,body FROM decisions WHERE version=? AND "
            "t>? AND t<=? ORDER BY t",(DECISION,start,stop)):
        old=json.loads(body)
        cut=t+10000
        require(old.get("cutoff")==cut and cut<=upper,"wrong decision cutoff")
        if old.get("reason")=="offline":
            require(old=={"reason":"offline","cutoff":cut},"bad offline decision")
            result=gate.unknown(t)
        else:
            written=old.get("written")
            require(type(written) is int and cut<=written<=upper,"invalid decision clock")
            if old.get("reason")=="deadline_missed":
                require(written>cut+2000 and set(old)=={"reason","cutoff","written"},"bad missed deadline")
                result=gate.unknown(t)
            else:
                f,s,q,data=at_cutoff(db,t)
                legacy+=int("input_fence" not in old)
                require(written<=cut+2000 and canonical(dict(data,written=written))==canonical(old),
                        "decision input mismatch")
                result=gate.accept(t,f,s,q)
        require((kind,until,segment)==(result,gate.until,gate.segment),"decision state mismatch")
        seen[t]=(kind,old)
        gaps+=int(kind=="gap")
    require(list(seen)==expected,"missing five minute decision")
    for t,observed,body in db.conn.execute("SELECT t,observed,body FROM labels WHERE version=? AND t>? AND t<=?",
                                           (DECISION,start,stop)):
        kind,detail=seen[t]
        ratio=detail.get("market",{}).get("perp",{}).get("ratio")
        require(kind in EVENTS and type(ratio) in (int,float) and 0<abs(ratio)<=1 and
                type(observed) is int and t+14*S<=observed<=upper,"ineligible label")
        bars,refs=db.visible("perp",t+2*S,t+14*S,observed)
        a,b=bars[t+2*S].o,bars[t+14*S].o
        label=dict(base=str(a),end=str(b),input_ids=[refs[t+2*S],refs[t+14*S]],
                   directional_change=float((b/a-1)*(1 if ratio>0 else -1)))
        require(canonical(label)==canonical(json.loads(body)),"label reference mismatch")
        labels+=1
    return dict(points=len(seen),gaps=gaps,labels=labels,legacy=legacy)


def replay_window(c,rc,tc,start,stop,bounds):
    # Adapters use only the immutable copy connections. Never call writer constructors.
    review=ReviewStore.__new__(ReviewStore)
    review.c=rc
    db=DB.__new__(DB)
    db.conn=c
    targets={}
    reasons=Counter()
    runs=set()
    stats={m:Counter() for m in MARKETS}
    provenance={m:Counter() for m in MARKETS}
    usable=[]
    repeated=[]
    for end in range(start+M,stop+1,M):
        row=rc.execute("SELECT run,generated,visible,fence,body,result,net,spot,compare_side FROM cards "
                       "WHERE version=? AND end=?",(VERSION,end)).fetchone()
        require(row and type(row[2]) is int and end+GRACE<=row[1]<=row[2]<=bounds['review.sqlite'],"absent or unpublished card")
        run,made,visible,raw,body,result,net,spot,side=row
        fence=json.loads(raw)
        card=review.reconstruct(run,end,fence,made)
        amounts=[card["markets"][m].get("net") if card["markets"][m]["side"] is not None else None
                 for m in ("perp","spot")]
        require(encode(card)==body and result==card["result"] and card["compare"]==side and
                amounts==[net,spot],"card replay mismatch")
        runs.add(run)
        for table,mark in (fence.get("context_v1") or {}).items():
            require(table in ("bars","market"),"unknown context reference")
            if mark is not None:
                anchor,stamp=mark
                require(type(anchor) is type(stamp) is int and anchor>=0 and 0<stamp<=end+GRACE,
                        "context marker")
                if not anchor:  # DB.track_context uses zero as the explicitly empty prefix.
                    continue
                ref=c.execute(f"SELECT received,ready FROM {table} WHERE id=?",(anchor,)).fetchone()
                require(ref and ref[0]<=ref[1]<=stamp<=end+GRACE,"context anchor missing")
        markets=verified=0
        for m,x in card["markets"].items():
            proof=x.get("check") or {}
            state=proof.get("state","unavailable")
            stats[m][state]+=1
            if state not in ("matched","jump_equal","different","excluded"):
                continue
            bar,fault=review._latest(run,m+"_bar",end,fence)
            require(bar and not fault,"missing minute parent")
            with localcontext() as ctx:
                ctx.prec=90
                bins=Segments(end,Budget())
                rebuilt=verify_minute(SimpleNamespace(conn=tc),m,end,x["received"],bar["raw"],evidence=True,
                                      decoder=bins.decode,
                                      published=proof.get("tape_v1"),exclusions=proof.get("exclusions_v1"))
                require(rebuilt==proof,"trade proof mismatch")
                provenance[m]["post_commit" if "tape_v1" in proof else "legacy"]+=1
                if state in ("matched","jump_equal"):
                    bins.finish(bar["raw"])
                    provenance[m]["nine_equal" if proof["count"] else "five_equal_no_trades"]+=1
            markets+=1
            verified+=int(state=='matched' and x['grade']=='verified')
        marks=fence.get("depth",{})
        count=0
        previous=None
        continuous=True
        for t in range(end-M,end,1000):
            sample=c.execute("SELECT ok,body FROM seconds WHERE t=?",(t,)).fetchone()
            mark=marks.get(str(t))
            if sample and sample[0]==1:
                x=json.loads(sample[1])
                require(recorded(t,x),"invalid depth sample")
                targets[t]=x
                if mark is not None:
                    require(published(x,mark,end+GRACE),"wrong depth marker")
                    count+=1
                    if previous and (x["generation"]!=previous[0] or x["u"]<previous[1]):
                        continuous=False
                    previous=x["generation"],x["u"]
                else:
                    reasons["not_published"]+=1
            else:
                require(mark is None,"missing referenced second")
                reasons["absent" if not sample else "invalid"]+=1
        if markets==2 and count==60 and continuous and not fence.get("reason"):
            repeated.append(end)
            if verified==2:
                usable.append(end)
    require(repeated,"no cross-store replay in selected interval")
    return dict(start=start,stop=stop,minutes=(stop-start)//M,card_runs=sorted(runs),
                proof_type={m:dict(x) for m,x in provenance.items()},
                tape_proofs={m:dict(x) for m,x in stats.items()},reconstructed_minutes=usable,
                replayed_with_any_grade=repeated,
                missing_or_late=dict(reasons),valid_seconds=len(targets),
                decisions=replay_decisions(db,start,stop,bounds["record.sqlite"])),targets


def inspect(root,start,stop,views):
    require(type(start) is type(stop) is int and 0<start<stop and start%M==stop%M==0
            and stop-start<=1440*M,"expected 1..1440 whole minutes")
    registered=registry(root)
    with closing(database(root/"record.sqlite")) as c, closing(database(root/"review.sqlite")) as rc, \
         closing(database(root/"trades.sqlite")) as tc:
        for name,db in zip(DATABASES,(c,tc,rc)):
            page_count=db.execute("PRAGMA page_count").fetchone()[0]
            page_size=db.execute("PRAGMA page_size").fetchone()[0]
            require(views[name]["pages"]==page_count and views[name]["bytes"]==page_count*page_size,
                    "snapshot page layout mismatch")
            require(set(KEYS[name])-{"perp_exclusions"}<=tables(db),"missing history table")
        bounds={name:views[name]["view_end_ms"] for name in DATABASES}
        for db,table,field,name in ((rc,"cards","visible","review.sqlite"),
                (rc,"evidence","ready","review.sqlite"),(tc,"blocks","ready","trades.sqlite"),
                (c,"market","ready","record.sqlite"),(c,"bars","ready","record.sqlite"),
                (c,"labels","observed","record.sqlite")):
            require(not db.execute(f"SELECT 1 FROM {table} WHERE {field}>? LIMIT 1",
                                   (bounds[name],)).fetchone(),"publication after snapshot")
        for db,table in ((rc,"evidence"),(c,"market"),(c,"bars"),(tc,"blocks")):
            require(not db.execute(f"SELECT 1 FROM {table} WHERE received<=0 OR ready<received LIMIT 1").fetchone(),
                    "invalid publication chronology")
        window,targets=replay_window(c,rc,tc,start,stop,bounds)
        watermarks=dict(
            runs=[list(r) for r in c.execute("SELECT id,started,stopped FROM runs ORDER BY id")],
            last_second=c.execute("SELECT max(t) FROM seconds").fetchone()[0],
            last_decision=c.execute("SELECT max(t) FROM decisions WHERE version=?",(DECISION,)).fetchone()[0],
            last_card=list(rc.execute("SELECT end,visible FROM cards WHERE version=? AND visible IS NOT NULL "
                                      "ORDER BY end DESC LIMIT 1",(VERSION,)).fetchone()),
            blocks=scan_tape(tc),exclusions=check_vetoes(tc,bounds["trades.sqlite"]),
            holes=tc.execute("SELECT count(*) FROM holes").fetchone()[0],
            last_published_blocks={m:list(tc.execute("SELECT id,last_ms,ready FROM blocks WHERE market=? AND "
                "ready IS NOT NULL ORDER BY id DESC LIMIT 1",(m,)).fetchone()) for m in MARKETS},
            evidence=rc.execute("SELECT count(*) FROM evidence").fetchone()[0])
    require(watermarks["runs"] and watermarks["last_second"]>=stop-1000,"missing run or seconds")
    prior=0
    unconfirmed=[]
    for i,(run_id,started,stopped) in enumerate(watermarks["runs"]):
        require(type(started) is int and 0<started<=bounds["record.sqlite"] and started>=prior
                and (type(stopped) is int and started<=stopped<=bounds["record.sqlite"]
                     or stopped is None),"invalid run timing")
        if stopped is None and i<len(watermarks["runs"])-1:
            unconfirmed.append(run_id)
        prior=stopped or started
    watermarks["previous_runs_without_stop"]=unconfirmed
    complete=(not unconfirmed and len(window["reconstructed_minutes"])==window["minutes"] and not window["decisions"]["gaps"])
    return dict(grade="complete" if complete else "partial",window=window,watermarks=watermarks,segments=len(registered),
                updates=replay_raw(root,registered,targets))
