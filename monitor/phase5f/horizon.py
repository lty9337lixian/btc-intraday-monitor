"""Offline only. Same-volume reserve projections. Nothing here can start a collector."""
from .wire import ensure, GIB, MIB
from .planning import STRESS, QUOTA, snapshot
from ..phase5g.guard import Budget, BURST, TRIGGER, CAP

MINUTES=1440


def up(n,d):
    return (n+d-1)//d


def envelope(free,sizes,depth,*,main=None,allocated=0):
    """5F uses size including sidecars, 5G only main files. Never authorise from estimates."""
    keys={"record","review","trades"}
    ensure(set(sizes)==keys and all(type(v) is int and v>0 for v in sizes.values()),"bad sizes")
    ensure(all(type(i) is int and i>=0 for i in (free,depth,allocated)),"bad forecast")
    exact=main is not None
    if not exact:main=sizes
    ensure(set(main)==keys and all(type(main[k]) is int and 0<main[k]<=sizes[k] for k in keys),
           "unknown primary sizes")
    tmp=max(main.values())+128*MIB
    ensure(allocated<=tmp,"unattributed scratch")
    f=7*GIB+max(0,8*GIB-depth)+max(0,4*GIB-sizes["trades"])
    g=Budget(depth,main["trades"],main["review"],free,0,False).reserve+BURST
    margin=free-max(f,g)-(tmp-allocated)
    return dict(approximate_5g=not exact,floor_f=f,floor_g=g,scratch_left=tmp-allocated,
                joint_margin=margin,single_margin=free-f-(tmp-allocated),
                joint_with_4gib=free-max(f,g)-max(tmp,4*GIB+128*MIB)+allocated)


def runway(row,rates):
    stamp,used,free=snapshot(row)
    ensure(set(used)==set(rates)==set(STRESS) and
           all(type(rates[k]) is int and rates[k]>=STRESS[k] for k in STRESS),"bad rates")
    keys=("record","review","trades")
    def until(target):
        return up(max(0,target-used["raw"])*MINUTES,rates["raw"])
    delay=until(TRIGGER)
    full=until(QUOTA["raw"])
    def state(m):
        size={k:used[k]+up(m*rates[k],MINUTES) for k in keys}
        depth=used["raw"]+min(max(0,QUOTA["raw"]-used["raw"]),up(m*rates["raw"],MINUTES))
        growth=depth-used["raw"]+sum(size[k]-used[k] for k in keys)
        cash=free-growth
        env=envelope(max(0,cash),size,depth)
        return env,min(0,cash)
    def fails(m):
        env,debt=state(m)
        return env["single_margin"]+debt<=0
    # Margin is monotone while the base files grow. Round all demand up.
    left,right=0,90*MINUTES
    if not fails(right):
        blocked=None
    else:
        while left<right:
            mid=(left+right)//2
            if fails(mid):right=mid
            else:left=mid+1
        blocked=left
    # Optimistic, fresh recount of the original stream. The new stream would
    # need to cover the overlap AND a full day beyond the old quota.
    stop=full+MINUTES
    # Do not subtract two independently rounded durations.
    extra=max(0,QUOTA["raw"]-max(TRIGGER,used["raw"]))+rates["raw"]
    budget,debt=state(stop)
    return dict(observed_ms=stamp,live_permission=False,estimated_bytes=state(0)[0],
                minutes_to_5f_free_guard=blocked,minutes_to_7_5_gib=delay,
                minutes_to_8_gib=full,overlap_plus_day_bytes=extra,
                secondary_cap_excess=max(0,extra-CAP),
                joint_after_overlap_and_day=budget["joint_margin"]+debt-extra,
                conditions="same device, no other growth, optimistic 5G reserve, fixed rates; no deployment")
