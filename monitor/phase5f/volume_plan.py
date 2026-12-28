"""Read-only sizing for 5A onward. All extra capacity is usable binary bytes, not a purchase."""
from datetime import datetime
import argparse
import json
from . import cold,planning
from .wire import GIB,MIB,ensure,digest,LINE,HEX

HISTORY=cold.ROOT/"docs/runbooks/continuity_20261226/CAPACITY.json"
PREVIOUS_SHA="527f6b5e8c576feb46464dabf49cbcbea4c3f5b9593215e575459f50fc26ae80"
PERIODS=(30,90)
OVERLAP=2*GIB
FLOOR=7*GIB
SEGMENT=GIB
OTHER_MINIMUM=64*MIB


def ceild(n,d):
    return (n+d-1)//d


def protected(total):
    return max(FLOOR,ceild(total,5))


def minimum(free,total,cost):
    """Find least additional usable bytes. Budget includes essential spare space exactly once."""
    ensure(all(type(v) is int and v>=0 for v in (free,total,cost)) and free<=total,"invalid volume")
    # free + x > cost + max(7 GiB, ceil((total + x)/5)).
    return max(0,cost+FLOOR+1-free,ceild(5*(cost+1-free)+total,4))


def provision(free,total,cost,percent=95):
    """Whole GiB added to total. Only percent of that addition is credited to free."""
    ensure(type(percent) is int and 20<percent<=100,"invalid yield")
    n=ceild(minimum(free,total,cost),GIB)
    def passes(x):
        return free+x*GIB*percent//100-cost>protected(total+x*GIB)
    while not passes(n):n+=1
    return n


def plan(data):
    raw=cold.read_file(HISTORY,LINE)
    ensure(digest(raw)==PREVIOUS_SHA,"historical input changed")
    history=json.loads(raw)
    previous=history["first_reading"]
    current=data["observed"]
    disk=data["disk"]
    now,used,free=planning.snapshot(current)
    start,old,then_free=planning.snapshot(previous)
    total=disk["total"]
    prev_time,prev_used,_=planning.snapshot(history["last_reading"])
    ensure(now>=prev_time and used["raw"]>=prev_used["raw"] and
           (now!=prev_time or used["raw"]==prev_used["raw"]),"archive or time regressed")
    ensure(disk["readonly"] is True and disk["same_scratch_device"] is True and
           type(total) is int and 0<free<total and sum(used.values())+free<=total and
           type(now) is int and now-start>=3600000,"unverified filesystem")
    ensure(current["archive"] in ("ok","full") and current["pid"]==previous["pid"] and
           current["started"]==previous["started"] and current["restarts"]==previous["restarts"],
           "different collector")
    prior=planning.forecast(previous,current)
    residual=then_free-free-(sum(used.values())-sum(old.values()))
    other=max(OTHER_MINIMUM,ceild(residual*planning.DAY,now-start))
    rates={k:max(v,ceild((used[k]-old[k])*planning.DAY,now-start)) for k,v in planning.STRESS.items()}
    ensure(set(used)==set(rates) and all(type(disk["main"][k]) is int and
           0<disk["main"][k]<=used[k] for k in current["sizes"]),"bad database sizes")
    nominal=planning.QUOTA
    cases=[]
    # Keep the historical 5A databases. No in-place split and no credit for reclaiming any of them.
    scratch=max(SEGMENT,*current["sizes"].values())+128*MIB
    for days in PERIODS:
        for continuous in (False,True):
            for percent in (100,150):
                growth={k:ceild(rate*days*percent,100) for k,rate in rates.items()}
                if not continuous:growth["raw"]=min(growth["raw"],max(0,nominal["raw"]-used["raw"]))
                end={k:used[k]+v for k,v in growth.items()}
                # Total retained capacity by stream, not PRAGMA max_page_count.
                budgets={k:max(nominal.get(k,0),ceild(
                    used[k]+ceild(11*v,10)+(42*MIB if k!="raw" else 0),GIB)*GIB)
                         for k,v in growth.items()}
                if not continuous:budgets["raw"]=max(used["raw"],nominal["raw"])
                extra=sum(budgets.values())-sum(used.values())
                cost=extra+days*other+OVERLAP+scratch
                addition=minimum(free,total,cost)
                # Separate volume: write new segments only. No migration of old data.
                # Existing root retains old immutable files and its own scratch budget.
                secondary=minimum(0,0,extra+OVERLAP+SEGMENT+128*MIB)
                root=minimum(free,total,days*other+scratch)
                largest=max(v for k,v in end.items() if k!="raw")
                cases.append(dict(days=days,continuous=continuous,pressure_pct=percent,
                    growth_bytes=growth,projected_bytes=end,total_growth_gib=round(sum(growth.values())/GIB,3),
                    retained_budget_gib={k:v/GIB for k,v in budgets.items()},
                    budget_increase_bytes=extra,other_bytes=days*other,staging_bytes=OVERLAP,
                    peak_copy_bytes=scratch,total_increment_with_scratch_bytes=cost,
                    min_root_increase_bytes=addition,min_root_increase_gib=ceild(addition,GIB),
                    root_addition_at_95_gib=provision(free,total,cost),
                    separate_new_at_95_gib=provision(0,0,extra+OVERLAP+SEGMENT+128*MIB),
                    separate_root_addition_at_95_gib=provision(free,total,days*other+scratch),
                    net_margin_95_bytes={str(n):free+n*GIB*95//100-cost-protected(total+n*GIB)
                                         for n in (32,48,64,100,128,150,160,192,200)},
                    add_usable_gib_options={str(n):free+n*GIB-cost-protected(total+n*GIB)
                                           for n in (32,64,100,120,128,150,160,200)},
                    separate_min_new_gib=ceild(secondary,GIB),separate_min_extra_root_gib=ceild(root,GIB),
                    single_file_peak_mib_s=round(largest/MIB/24,2),
                    single_file_incompatible=[k for k,v in end.items() if k!="raw" and v>8*GIB]))
    return dict(observed_at=datetime.fromtimestamp(now/1000,planning.BJ).isoformat(),
                current_bytes=used,volume_bytes=total,free_bytes=free,filesystem=disk["fs"],
                other_net_bytes=residual,other_planned_mib_day=round(other/MIB,4),
                stressed_mib_day={k:round(v/MIB,4) for k,v in rates.items()},
                baseline_yield_pct=100,planning_yield_pct=95,
                unsegmented_forecast=prior,scenarios=cases,actions=[])


def main():
    parser=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    parser.add_argument("receipt")
    key=parser.parse_args().receipt
    ensure(HEX.fullmatch(key),"bad receipt")
    data=cold.read_file(cold.ROOT/"runtime/link_storage_20261226"/(key+".json"),LINE)
    ensure(digest(data)==key,"untrusted observation")
    print(json.dumps(dict(source=key,**plan(json.loads(data))),indent=2))


if __name__=="__main__":
    main()
