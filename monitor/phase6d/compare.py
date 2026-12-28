"""Chronological, same-budget alert replay. Plain stdlib, no fitting on outcomes."""
from array import array
from bisect import bisect_left,insort
from collections import deque
from datetime import datetime
from decimal import Decimal as D
from math import fsum,log,sqrt,isfinite
from statistics import median

from ..phase6a import archives
from ..phase6a.statistics import interval
from ..phase6a.source import snapshot, read_zip, SOURCES
from .daily import M,DAY6,BJ,FIRST,STOP,check_protocol,date6,ensure

def midnight(s):
    return int(datetime.fromisoformat(s).replace(tzinfo=BJ).timestamp())*1000

TRAIN=midnight('2023-09-01')
START=midnight('2024-09-01')
SPLIT=midnight('2025-09-01')
END=midnight('2026-09-01')
NAMES=('flow','price')


def history():
    check_protocol()
    index=snapshot(archives.MANIFEST)
    for s in SOURCES:
        if s.market!='perp' or s.minutes!=1:continue
        data=archives.decode(s,read_zip(s,index[s.key]))
        for b in data:
            if TRAIN-DAY6<b.t<=END+62*M:
                yield b.t, (b.o,b.c,2*b.buy-b.quote) if b.count else None


def actual(rows):
    for t in range(FIRST-DAY6+M,STOP+62*M+1,M):
        r=rows.get(t)
        yield t,tuple(D(r[5][k]) for k in (1,2,5)) if r and r[5][0] else None


class Percentile:
    def __init__(self):
        self.window=deque()
        self.sorted=[]

    def compare(self,x):
        # The previous 1440 slots only. Empty minutes are not compressed out of time.
        n=len(self.sorted)
        yes=None if x is None or n<1426 else x>self.sorted[(99*n+99)//100-1]
        if len(self.window)==1440:
            old=self.window.popleft()
            if old is not None:
                i=bisect_left(self.sorted,old)
                ensure(i<n and self.sorted[i]==old,"rolling history mismatch")
                self.sorted.pop(i)
        self.window.append(x)
        if x is not None:insort(self.sorted,x)
        return yes


class Rule:
    def __init__(self):
        self.day=-1
        self.count=0
        self.release=0

    def allow(self,day,t):
        if day!=self.day:self.day,self.count=day,0
        if self.count>=3:return 'budget'
        if t<self.release:return 'cooling'
        self.count+=1
        self.release=t+60*M
        return 'sent'


def day_record(t):
    return dict(day=date6(t),eligible=0,scored=0,high=0,late=0,
                **{name:dict(candidates=0,sent=0,scored=0,hits=0,cooling=0,budget=0)
                   for name in NAMES})


def select(stream,first,start,stop,rows=None):
    """Freeze both schedules before joining future prices. Input covers 24h of warm-up."""
    ensure(first<=start<stop and (start-first)%DAY6==0 and (stop-start)%DAY6==0,
           'bad study interval')
    days=[day_record(t) for t in range(start,stop,DAY6)]
    rules=[Rule(),Rule()]
    p,q=Percentile(),Percentile()
    ledger=[]
    mask=bytearray((stop-start)//M)
    prices=array('d')
    prior=first-DAY6
    for t,tick in stream:
        ensure(t==prior+M and t<=stop+62*M,'broken input grid')
        prior=t
        if t>first:prices.append(float(tick[0]) if tick else float('nan'))
        if t>stop:continue
        prompt=rows is None or (t in rows and rows[t][1]<t+M)
        if tick and prompt:
            o,c,d=tick
            ensure(o>0 and c>0,'unusable price')
            amount=abs(d)
            change=log(float(c/o))
        else:amount=change=None
        flow=p.compare(amount)
        price=q.compare(abs(change) if change is not None else None)
        if t<=start:continue
        i=(t-start)//M-1
        day=i//1440
        stats=days[day]
        if not prompt:
            if t in rows:stats['late']+=1
            continue
        if flow is None or price is None:continue
        if rows is not None:
            # Old published outcome, never a revised K-line. Require shared eligibility.
            if rows[t][2] not in ('buy','sell','normal'):continue
            flow=rows[t][2] in ('buy','sell')
        mask[i]=1
        stats['eligible']+=1
        for k,yes in enumerate((flow,price)):
            if not yes:continue
            tag=NAMES[k]
            state=rules[k].allow(day,t)
            stats[tag]['candidates']+=1
            stats[tag][state]+=1
            if state=='sent':
                side=1 if (d if k==0 else change)>0 else -1
                ledger.append(dict(day=day,t=t,rule=tag,side=side))
    ensure(prior==stop+62*M and len(prices)==(stop-first)//M+62,'missing scoring tail')
    return days,ledger,mask,prices


def squares(prices):
    """Index i is the return from open[i] to open[i+1]."""
    return array('d',(log(b/a)**2 if min(a,b)>0 and isfinite(a) and isfinite(b) else float('nan')
                      for a,b in zip(prices,prices[1:])))


def future(rv2,i):
    # T indexes the bar ending at T. Open of bar i+2 occurs one minute AFTER T.
    points=rv2[i+2:i+62]
    ensure(len(points)==60,"insufficient horizon")
    x=fsum(points)
    return sqrt(x)*10000 if isfinite(x) else None


def calibrate(rv2,slots):
    # i=59 is 01:00 on the first Beijing day. Last observed close is i+62.
    values=sorted(x for i in range(59,slots-62,60) if (x:=future(rv2,i)) is not None)
    ensure(values,"no calibration")
    return dict(count=len(values),due=len(range(59,slots-62,60)),p75=values[(75*len(values)+99)//100-1])


def score(days,ledger,mask,prices,offset,rv2,threshold):
    for i,selected in enumerate(mask):
        if selected:
            v=future(rv2,offset+i)
            if v is not None:
                days[i//1440]['scored']+=1
                days[i//1440]['high']+=int(v>threshold)
    for event in ledger:
        day=days[event['day']]
        j=(event['t']-midnight(day['day']))//M-1
        i=event['day']*1440+j
        ensure(0<=j<1440 and mask[i],"event without common eligibility")
        k=offset+i
        v=future(rv2,k)
        event['rv']=v
        if v is None:continue
        event['direction']=event['side']*(prices[k+62]/prices[k+2]-1)*10000
        event['high']=v>threshold
        charge=day[event['rule']]
        charge['scored']+=1
        charge['hits']+=int(event['high'])


def ratio(a,b):
    return a*100/b if b else None


def summary(days,events,*,ci=False):
    n=len(days)
    ensure(n>0,'no calendar')
    r=dict(days=n,first=days[0]['day'],last=days[-1]['day'],slots=n*1440,
           **{k:sum(d[k] for d in days) for k in ('eligible','scored','high','late')})
    r['timeline_pct']=ratio(r['eligible'],r['slots'])
    r['window_pct']=ratio(r['scored'],r['eligible'])
    for key in NAMES:
        total={k:sum(d[key][k] for d in days) for k in days[0][key]}
        data=[x for x in events if x['rule']==key and x['rv'] is not None]
        m=len(data)
        ensure(total['sent']<=3*n and m==total['scored'] and
               total['hits']==sum(x['high'] for x in data) and
               total['candidates']==total['sent']+total['budget']+total['cooling'],"denominator")
        total.update(unevaluable=total['sent']-m,coverage=ratio(m,total['sent']),
            precision=ratio(total['hits'],m),missed_high=r['high']-total['hits'],
            recall=ratio(total['hits'],r['high']),per_day=total['hits']/n,
            rv=fsum(x['rv'] for x in data)/m if m else None)
        if key=='flow':
            dirs=[x['direction'] for x in data]
            total.update(positive=sum(x>0 for x in dirs),flat=sum(x==0 for x in dirs),
                         direction_pct=ratio(sum(x>0 for x in dirs),m),
                         direction_median=median(dirs) if m else None,
                         cost_means={str(c):fsum(x-c for x in dirs)/m if m else None for c in (0,5,10)})
        r[key]=total
    daily=[(d['flow']['hits']-d['price']['hits'],1) for d in days]
    delta=sum(i for i,_ in daily)
    # A common T has one future path. An unknown outcome at that T cancels in the difference.
    unknown={key:{x['t'] for x in events if x['rule']==key and x['rv'] is None} for key in NAMES}
    ensure(all(len(unknown[k])==r[k]['unevaluable'] for k in NAMES),'missing window ledger')
    u,v=unknown['flow'],unknown['price']
    r.update(diff=delta/n,ci=interval(daily) if ci else None,shared_unknown=len(u&v),
             bounds=[(delta-len(v-u))/n,(delta+len(u-v))/n])
    return r


def replay(stream,first,start,stop,rows=None,threshold=None):
    days,events,mask,prices=select(stream,first,start,stop,rows)
    rv2=squares(prices)
    offset=(start-first)//M
    if threshold is None:
        cal=calibrate(rv2,offset)
        threshold=cal['p75']
    else:cal=None
    score(days,events,mask,prices,offset,rv2,threshold)
    r=summary(days,events,ci=cal is not None)
    return dict(calibration=cal,threshold=threshold,summary=r,days=days,events=events)


def historical():
    r=replay(history(),TRAIN,START,END)
    split=(SPLIT-START)//DAY6
    e=r['events']
    r['years']=[summary(r['days'][:split],[x for x in e if x['day']<split]),
                summary(r['days'][split:],[x for x in e if x['day']>=split])]
    s=r['summary']
    r['criteria']=dict(both_years=all(v['diff']>0 for v in r['years']),effect=s['diff']>=.10,
        interval=s['ci'][0]>0,coverage=all((s[k]['coverage'] or 0)>=95 for k in NAMES),
        precision=all(s[k]['precision'] is not None for k in NAMES)
        and s['flow']['precision']>=s['price']['precision'])
    r['keep']=all(r['criteria'].values())
    return r


def field(rows,threshold):
    return replay(actual(rows),FIRST,FIRST,STOP,rows,threshold)
