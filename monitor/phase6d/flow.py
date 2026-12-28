"""Frozen minute tags, observable windows, separate after-the-fact context and outcomes."""
from bisect import bisect_left,insort
from collections import Counter
from decimal import Decimal as D
from math import log,fsum,sqrt
from statistics import median
from .daily import FIRST, STOP, M, date6, ensure

H=(5,15,60)


def recheck(rows):
    """Require sequential availability or explicitly exclude late rows from previous thresholds."""
    ranked=[]
    pending={}
    checked=0
    for t in range(min(rows),max(rows)+M,M):
        for j,x in pending.pop(t,[]):
            if j>=t-1440*M:insort(ranked,x)
        r=rows.get(t)
        if r:
            n=len(ranked)
            cut=ranked[(99*n+99)//100-1] if n>=1426 else None
            ensure(n==r[4] and cut==(D(r[3]) if r[3] is not None else None),"first-card threshold divergence")
            checked+=1
            if r[5][0]:
                available=max(t+M,((r[1]-15000+M-1)//M)*M)
                pending.setdefault(available,[]).append((t,D(r[5][5]).copy_abs()))
        old=rows.get(t-1440*M)
        if old and old[5][0] and old[1]<=t+15000:
            x=D(old[5][5]).copy_abs()
            idx=bisect_left(ranked,x)
            ensure(idx<len(ranked) and ranked[idx]==x,"bad rolling window")
            ranked.pop(idx)
    return checked


def path(rows,t,h,side=1,asof=None):
    ensure(h in H and side in (-1,1),"outcome parameter")
    if asof is not None:
        if t not in rows:return dict(state='missing')
        if rows[t][1]>asof or asof<t+(h+2)*M+15000:return dict(state='pending')
    prices=[]
    for j in range(2,h+3):
        r=rows.get(t+j*M)
        if r is None:return dict(state='missing')
        if asof is not None and r[1]>asof:return dict(state='pending')
        if not r[5][0]:return dict(state='missing')
        prices.append(float(r[5][1]))
    rv=sqrt(fsum(log(b/a)**2 for a,b in zip(prices,prices[1:])))*10000
    return dict(state='scored',direction=side*(prices[-1]/prices[0]-1)*10000,rv=rv)


def sign(x):
    return (x>0)-(x<0)


def describe(row,books):
    t,v,label,cut,n,p,s=row[:7]
    side=1 if label=='buy' else -1
    spot=sign(D(s[5]))*side if s[0] else None
    relation={1:"同向",-1:"异向",0:"持平",None:"缺失"}[spot]
    response=sign(D(p[2])-D(p[1]))*side
    oi0,oi1,rate=row[7] if len(row)>7 else (None,None,None)
    change=float(D(oi1[3])/D(oi0[3])-1)*100 if oi0 and oi1 else None
    funding=10000*float(D(rate[3])) if rate else None
    direction={1:"增仓",-1:"减仓",0:"持平"}
    return dict(end=t,minute=date6(t-M,'%m-%d %H:%M'),visible=v,perp_net=p[5],spot_net=s[5] if s[0] else None,
        threshold=cut,side='净买' if side>0 else '净卖',spot=relation,
        reaction={1:'顺向',-1:'逆向',0:'持平'}[response],
        tape=('双市核验' if p[6]==s[6]=='verified' else '部分聚合' if s[0] else '缺现货'),
        oi_pct=change,oi=direction[sign(change)] if change is not None else '无记录',
        funding_bp=funding,funding=('正' if funding>0 else '负' if funding<0 else '零') if funding is not None else '无记录',
        book=('完整' if books[t]['full'] else '不完整') if t in books else '无记录')


def events(rows,books):
    out=[]
    release=FIRST
    possible={FIRST}
    for t in range(FIRST+M,STOP+M,M):
        row=rows.get(t)
        # A missing trigger may change which later triggers consume cooldown, even after an hour.
        possible={max(t,x) for x in possible}
        if not row or row[2]=='unknown':
            if t in possible:possible.add(t+60*M)
            continue
        if row[2] not in ('buy','sell'):continue
        d=describe(row,books)
        previous=(rows.get(j) for j in range(t-59*M,t,M))
        d['prior_gap']=any(not v or v[2] in ('unknown','empty') or v[1]>=v[0]+M for v in previous)
        d['status']='迟到' if row[1]>=t+M else '冷却' if t<release else '入选'
        d['ambiguous']=row[1]<t+M and t in possible and len(possible)>1
        d['uncertain']=d['prior_gap'] or d['ambiguous']
        if row[1]<t+M and t in possible:
            possible.remove(t)
            possible.add(t+60*M)
        if d['status']=='入选':release=t+60*M
        out.append(d)
    # The eligibility list is fixed before looking at any outcomes.
    for d in out:
        side=1 if d['side']=='净买' else -1
        d["outcomes"]={str(h):path(rows,d['end'],h,side) for h in H}
    return out


def summarize(items,h=60):
    a=[d['outcomes'][str(h)] for d in items if d['outcomes'][str(h)]['state']=='scored']
    x=[d['direction'] for d in a]
    n=len(x)
    return dict(alerts=len(items),scored=n,unscored=len(items)-n,positive=sum(v>0 for v in x),
        flat=sum(v==0 for v in x),negative=sum(v<0 for v in x),
        mean=fsum(x)/n if n else None,median=median(x) if n else None,
        win_pct=100*sum(v>0 for v in x)/n if n else None,rv=fsum(d['rv'] for d in a)/n if n else None)


def analysis(rows,books):
    audit=recheck(rows)
    log=events(rows,books)
    accepted=[d for d in log if d['status']=='入选']
    groups={}
    for field in ('side','spot','reaction','tape','oi','funding','book'):
        groups[field]={name:summarize([d for d in accepted if d[field]==name])
                      for name in sorted({d[field] for d in accepted})}
    return dict(recalculated=audit,counts=dict(Counter(e['status'] for e in log)),groups=groups,
                prior_uncertain=sum(d['uncertain'] for d in accepted),
                certain_only=summarize([d for d in accepted if not d['uncertain']]),
                all_overlapping=summarize(log),horizons={str(h):summarize(accepted,h) for h in H},
                context_all=sum(e['oi_pct'] is not None for e in log),events=log)
