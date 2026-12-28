"""Recompute the fixed 5A audit window from the three unmodified SQLite databases.
Prefer a consistent isolated copy. No writes, archive extraction or remote calls.
Run with python -B inspect_window.py /path/to/isolated-copy.
"""
import sqlite3, time, pathlib, sys, json, collections

root=pathlib.Path(sys.argv[1]).resolve()
now=int(time.time()*1000)
def ro(n):
    conn=sqlite3.connect((root/(n+'.sqlite')).as_uri()+'?mode=ro',uri=True,timeout=.25)
    conn.execute("PRAGMA query_only=ON")
    return conn
v=ro('review')
c=ro('record')
b=ro('trades')
from collections import Counter
first=1797227520000
stop=1797296400000  # 15 Dec 09:00 CST
assert stop+20000<now
M=60000
result=dict(start=first,stop=stop,observed=now)
runs=set()
grades={m:Counter() for m in ('spot','perp')}
bands={k:Counter() for k in ('all','peak','other','top5pct_abs_net')}
reasons=Counter()
statuses=Counter()
amount=Counter()
latencies=[]
events=[]
for start in range(first,stop,60*M):
 e=min(stop,start+60*M)
 for end,run,visible,body,fence in v.execute("select end,run,visible,body,fence from cards where version='btc-review-1m-v1' and end>? and end<=? order by end",(start,e)).fetchall():
  if visible is None: continue
  row=json.loads(body)
  runs.add(run)
  latencies.append(visible-end)
  ma=row['markets']
  for m,it in ma.items():
   grades[m][it['reason']]+=1
   if 'count' in it: amount[m]+=it['count']
  events.append((end,ma,json.loads(fence)['depth']))
assert len(set(t for t,_,_ in events))==len(events)
top=sorted(abs(float(x[1]['perp']['net'])) for x in events if x[1]['perp'].get('net') is not None)
cut=top[(len(top)*95+99)//100-1]
for t,markets,markers in events:
 samples=c.execute("select t,body from seconds where t>=? and t<? and ok=1",(t-M,t)).fetchall()
 obs={}
 for ts,body in samples:
  x=json.loads(body); k=markers.get(str(ts))
  if k and k==[x['sampled'],k[1],x['generation'],x['u']] and ts<=k[0]<ts+1000 and k[0]<=k[1]<=t+15000: obs[ts]=x
 def cont(a,z):
  rows=[obs.get(i) for i in range(a,z,1000)]
  return all(rows) and len(set(x['generation'] for x in rows))==1 and all(a['u']<=b['u'] for a,b in zip(rows,rows[1:]))
 p=markets['perp']
 ok=all(markets[m]['grade']=='verified' for m in ('spot','perp'))
 high=p.get('count',0)>=10000
 book=cont(t-M,t)
 pieces=sum(cont(j,j+5000) for j in range(t-M,t,5000))
 for name in ['all','peak' if high else 'other']+(['top5pct_abs_net'] if abs(float(p.get('net') or 0))>=cut else []):
  bands[name].update(dict(minutes=1,trades=int(ok),book=int(book),both=int(ok and book),good_seconds=len(obs),book_bins=pieces,joint_bins=pieces if ok else 0))
for _,reason,n in c.execute("select source,reason,count(*) from issues where stamp>=? and stamp<? and source='book' group by 1,2",(first,stop)).fetchall(): reasons[reason]=n
for res,n in c.execute("select result,count(*) from decisions where version='btc-5m-v1' and t>? and t<=? group by 1",(first,stop)).fetchall(): statuses[res]=n
result.update(cards=len(events),expected=(stop-first)//M,runs=len(runs),max_visible_ms=max(latencies),grades=grades,counts=amount,bands=bands,top_cut=cut,issues=reasons,decisions=statuses,expected_decisions=stop//300000-first//300000)
result['footprint']={n:sum(x.stat().st_size for x in root.glob(n+'.sqlite*')) for n in ['review','trades','record']}
result['raw']=json.loads(c.execute("select body from status where name='archive'").fetchone()[0])
result['free']=__import__('shutil').disk_usage(root).free
result['excluded_at_check']={m:json.loads(c.execute("select body from status where name=?",('ticks_'+m,)).fetchone()[0]).get('excluded') for m in ('spot','perp')}
frozen=result
import math
start,stop=1797227520000,1797296400000
prev=None; seq=[]; bad=collections.Counter(); spans=[]; from_valid_ts=None; pending=0
gcount=0; unknown=0; instant=0
for lo in range(start,stop,900000):
 rows=c.execute("select t,ok,body from seconds where t>=? and t<? order by t",(lo,min(lo+900000,stop))).fetchall()
 for t,ok,raw in rows:
  x=json.loads(raw); reason=x.get('reason','ok'); g=x.get('generation')
  if reason!='ok': bad[reason]+=1
  if ok: 
   a,bid=x['ask10'],x['bid10']; assert x['u']>0 and abs(x['i10'])<=1 and math.isclose(x['i10'],(bid-a)/(bid+a),abs_tol=1e-12) and min(x['coverage'])>=10 and t<=x['sampled']<t+1000 and 0<=x['sampled']-x['received']<=2000 and -1000<=x['sampled']-x['exchange']<=2000
  if reason=='coverage':
   if prev and prev[0]=='coverage' and prev[1]==g and prev[2]+1000==t: seq[-1][1]+=1
   else:
    h=prev[3] if prev and prev[1]==g else None
    seq.append([t,1,h])
  if prev and prev[0]=='coverage' and reason!='coverage':
   spans.append((seq[-1][1],reason,g==prev[1]))
  prev=(reason,g,t,min(x['coverage']) if 'coverage' in x else None)
out=dict(reasons=bad,runs=len(seq),lengths=collections.Counter(n for _,n,_ in seq),max_streak=max(n for _,n,_ in seq),boundary_count_ge5=sum(n>=5 for _,n,_ in seq),seconds_in_streaks_ge5=sum(n for _,n,_ in seq if n>=5),after=collections.Counter(str((r,eq)) for n,r,eq in spans),short_same_book=sum(n for n,r,eq in spans if eq and r=='ok' and n<5),before_12to15=sum(p is not None and 12<=p<15 for _,n,p in seq),before_ge15=sum(p is not None and p>=15 for _,n,p in seq))
depth=out
from decimal import Decimal
from collections import Counter
first,stop,M=1797227520000,1797296400000,60000
run=v.execute("select distinct run from cards where end>? and end<=?",(first,stop)).fetchall()
assert len(run)==1
latest={'spot':{},'perp':{}}
for start in range(first,stop+3*M,60*M):
 end=min(stop+3*M,start+60*M)
 qs=v.execute("select channel,payload from evidence where run=? and end>? and end<=? and channel in ('spot_check','perp_check') and ready is not null order by end,seq",(run[0][0],start,end)).fetchall()
 for channel,raw in qs:
  for x in json.loads(raw)['rows']:
   if first<x['end']<=stop:latest[channel[:-6]][x['end']]=x
orig={'spot':{},'perp':{}}
for start in range(first,stop,60*M):
 for (raw,) in v.execute("select body from cards where version='btc-review-1m-v1' and end>? and end<=?",(start,min(start+60*M,stop))).fetchall():
  card=json.loads(raw)
  for m in orig: orig[m][card['end']]=card["markets"][m]["check"]
out={}
for m,checks in latest.items():
 n=Counter()
 for t,x in checks.items():
  old=orig[m][t]
  n[x["state"]]+=1
  if x.get('count') is None:continue
  n['total']+=x['count']
  n['skipped']+=x['skipped']
  n['missing']+=max(0,x['expected']-x['count'])
  n['extra']+=max(0,x['count']-x['expected'])
  n['any_delta']+=int(any(Decimal(d) for d in x['differences']))
  n['changed_digest']+=int(old.get('digest')!=x['digest'])
  if old['state']!=x['state']:n[old['state']+' to '+x['state']]+=1
  n['official_count_change']+=x["expected"]-old["expected"]
 n['checked_minutes']=len(checks)
 out[m]=n
rows=c.execute("select t,result,body from decisions where version='btc-5m-v1' and t>? and t<=?",(first,stop)).fetchall()
out['both_usable']=sum(r!='gap' and all(json.loads(body).get('market',{}).get(m,{}).get('ratio') is not None for m in orig) for t,r,body in rows)
out['book60_valid']=sum(json.loads(body).get('book_60s') is not None for t,r,body in rows)
out['observed']=now
latest_checks=out
print(json.dumps(dict(frozen=frozen,depth=depth,latest=latest_checks), indent=2))
