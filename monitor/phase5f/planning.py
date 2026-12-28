"""Read-only, reproducible version comparison and retention projections. No remote actions."""
from datetime import datetime, timezone, timedelta
import argparse
import json
from . import cold
from .wire import ensure, GIB, MIB, digest, LINE
from ..phase5e import build

DAY=86400000
BJ=timezone(timedelta(hours=8))
QUOTA={"trades":4*GIB,"review":GIB,"raw":8*GIB}
# Estimates only. The main database stress assumption is deliberately explicit.
STRESS={"trades":180*MIB,"review":40*MIB,"record":80*MIB,"raw":640*MIB}


def versions():
    baseline=build.original()
    candidate=cold.read_file(build.DATA/"accept02/candidate.json",LINE)
    ensure(digest(candidate)=="603f9176a42fa2a5b213e7108f6c03e04792476a05c83a76c411b5375235049b",
           "unverified candidate manifest")
    manifest=json.loads(candidate)
    ensure(manifest["release_manifest"]==build.PIN and manifest["mode"]=="offline_candidate"
           and manifest["stage"]==5,"unknown candidate")
    reproduced=build.candidate(5)
    hashes={k:digest(b) for k,b in reproduced.items()}
    ensure(hashes==manifest["files"] and len(hashes)==56,"nonreproducible candidate")
    for k,h in hashes.items():
        ensure(digest(cold.read_file(build.DATA/"accept02"/k,2000000))==h,"changed candidate")
    current={k:digest(cold.read_file(build.BASE/k,2000000)) for k in baseline}
    return dict(deployed_baseline=build.RELEASE,manifest=build.PIN,original_files=len(baseline),
                same_candidate_files=len(hashes),additional=sorted(hashes.keys()-baseline.keys()),
                changed_in_5e=sorted(k for k,b in baseline.items() if digest(b)!=hashes[k]),
                changed_in_worktree=sorted(k for k,b in baseline.items() if digest(b)!=current[k]),
                local_only=sorted(k for k,b in baseline.items() if digest(b)==hashes[k]!=current[k]))


def snapshot(row):
    usage={k:row['sizes'][k] for k in ('record','trades','review')}
    usage['raw']=row['raw'] if 'raw' in row else row['archive']['bytes']
    stamp=row.get('ms',row.get('end_ms'))
    ensure(all(type(x) is int and x>0 for x in [*usage.values(),stamp,row['free']]),"bad sample")
    return stamp,usage,row['free']


def forecast(previous,current):
    begin,old,_=snapshot(previous)
    now,used,free=snapshot(current)
    ensure(now-begin>=3600000,"interval too short")
    def pid(x):
        return x.get("pid"),x.get("started",x.get("run",{}).get("start")),x.get("restarts")
    same=pid(previous)==pid(current) and all(type(i) is int for i in pid(current))
    if "pid" in previous or "pid" in current:
        ensure(same,"discontinuous process samples")
    ensure(used['raw']>=old['raw'],"archive reset or mixed samples")
    change={k:round((used[k]-old[k])*DAY/(now-begin)) for k in old}
    rates={k:max(change[k],STRESS[k]) for k in used}
    from .horizon import runway
    def lines(key,rate):
        margin=0 if key=='raw' else 42*MIB
        remain=max(0,QUOTA[key]-margin-used[key])
        if not remain:return 0
        return round(remain/rate,3) if rate>0 else None
    def up(x):return (x*1000+GIB-1)//GIB/1000
    scenarios=[]
    for days in (30,90):
        for keep in (False,True):
            future={k:v+days*rates[k] for k,v in used.items()}
            if not keep:future['raw']=max(used['raw'],min(future['raw'],QUOTA['raw']))
            grow=sum(future.values())-sum(used.values())
            biggest=max(future[k] for k in ('record','trades','review'))
            scratch=biggest+128*MIB
            # Strict writer inequality. Increase only in whole MiB, never lower a quota.
            limits={k:max(QUOTA[k],((future[k]+42*MIB)//MIB+1)*MIB) for k in ('trades','review')}
            limits['raw']=max(QUOTA['raw'],(future['raw']//MIB+1)*MIB) if keep else QUOTA['raw']
            unused=sum(max(0,limits[k]-future[k]) for k in ('raw','trades'))
            need=grow+scratch+7*GIB+unused+1
            scenarios.append(dict(days=days,continue_depth=keep,
                growth_gib=round(grow/GIB,3),scratch_gib=up(scratch),unused_bytes=unused,
                free_required_gib=up(need),extra_gib=up(max(0,need-free)),
                min_copy_mib_s=round(biggest/MIB/24,2),
                over_8gib=[k for k in ('record','review','trades') if future[k]>8*GIB],
                minimum_caps_mib={k:n//MIB for k,n in limits.items()},
                minimum_caps_gib={k:up(n) for k,n in limits.items()}))
    protected=7*GIB+sum(max(0,QUOTA[k]-used[k]) for k in ('raw','trades'))
    largest=max(used[k] for k in ('record','trades','review'))
    return dict(observed_bjt=datetime.fromtimestamp(now/1000,BJ).isoformat(),interval_hours=round((now-begin)/3600000,3),
                usage_bytes=used,free_bytes=free,protected_bytes=protected,same_process=same,
                room_after_largest_snapshot_gib=round((free-protected-largest-128*MIB)/GIB,3),
                net_mib_day={k:round(v/MIB,3) for k,v in change.items()},
                stress_mib_day={k:round(v/MIB,3) for k,v in rates.items()},
                days_to_gate={k:dict(measured=lines(k,change[k]),stress=lines(k,rates[k])) for k in QUOTA},
                scenarios=scenarios,joint_forecast=runway(current,rates))


def main():
    parser=argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--observation',help='已留存的观测摘要')
    opts=parser.parse_args()
    info=dict(source_versions=versions())
    if opts.observation:
        from .trial import read_baseline
        prior=json.loads(cold.read_file(build.DOC/'phase5f_20261225/observations.json',LINE))
        _,current=read_baseline(cold.BASE/'trial',opts.observation,limit=False)
        info["capacity"]=forecast(prior["first_collector_observation"],current)
    print(json.dumps(info,indent=2,ensure_ascii=False))


if __name__=="__main__":
    main()
