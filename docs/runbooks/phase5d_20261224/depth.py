"""Replay closed originals. Synthetic replies are confined to synthetic streams."""
from copy import deepcopy
from hashlib import sha256
import json
from monitor.depth import Book
from monitor.capture import CoverageGuard
from monitor.depth_trial import decode_segment
from monitor.peak_shadow import Budget
from monitor.phase5d.candidate import BASE,require
from monitor.phase5d.depth_recovery import Recovery,VERSION
from docs.runbooks.offline_20261215.replay_depth import segments
from tests.test_5d_recovery import narrow,wide,T,diff


def frozen(path,pin):
    data=(BASE/"docs/runbooks"/path).read_bytes()
    require(sha256(data).hexdigest()==pin,"changed historical sample")
    return json.loads(data)


def historical():
    prior=frozen("offline_20261215/depth_result.json",
                 "58bcfa83cfdf3614ba73c9f164268523393031bde9a852e57b7617596f94fb5b")
    budgets={}
    rows=[]
    for (label,info,raw),known in zip(segments(),prior["rows"],strict=True):
        require(label==known["cohort"] and info[0]==known["name"] and info[2]==known["sha256"],"wrong segment")
        source=decode_segment(info,raw)
        original=Book.restore(next(source))
        experiment=Recovery(original,budgets.setdefault(label,Budget()))
        thin=0
        for wall,event in source:
            original.apply(event,wall)
            experiment.push(wall,wall,event)
            require(original.last==experiment.book.last and original.synced==experiment.book.synced
                    and original.margin_bp()==experiment.book.margin_bp(),"unexpected historical change")
            thin+=int(original.margin_bp()<10)
        experiment.close()
        require(known["updates"]==experiment.updates and original.bids==experiment.book.bids
                and original.asks==experiment.book.asks,"history mismatch")
        rows.append(dict(label=label,source=info[0],updates=experiment.updates,
                         below_10bp_updates=thin,opportunities=len(experiment.attempts)))
    return dict(segments=len(rows),updates=sum(x["updates"] for x in rows),
                below_10bp_updates=sum(x["below_10bp_updates"] for x in rows),
                opportunities=sum(x["opportunities"] for x in rows),
                real_recovery_gain=None,rows=rows)


def synthetic(delay,bad=False):
    trial=narrow()
    control=deepcopy(trial.book)
    guard=CoverageGuard()
    guard.observe(T,control.summary(T))
    q=None
    sent=due=at=None
    outcome=None
    for i in range(1,26):
        dt=i*200
        if q and at<=dt and outcome is None:
            outcome=trial.response(q,snapshot,T+at,at)
        n=14+2*i
        e=diff(n,n-1,n-2,T+dt)
        control.apply(e,T+dt)
        ticket=trial.push(T+dt,dt,e)
        if ticket:
            sent=dt
            q=ticket
            snapshot=wide(trial)
            if bad:
                snapshot["asks"][0][1]="789"
            at=sent+delay
        if dt%1000==0:
            guard.observe(T+dt,control.summary(T+dt))
        if due is None and guard.due(control,T+dt,dt/1000):
            due=dt
    require(due==4000 and sent==1000 and len(trial.attempts)==1,"unexpected trigger")
    ok=not bad and delay<2000
    require(("i10" in trial.sample(T+5000))==ok and (outcome=="restored")==ok,"false recovery")
    return dict(delay_ms=delay,fault="conflicting_level" if bad else None,
                fifth_bad_sample_guard_ms=due,trial_sent_ms=sent,first_possible_ms=at if ok else None,
                outcome=trial.attempts[0]["outcome"])


if __name__=="__main__":
    old=frozen("peak_20261220/results.json","eb036132615960e21c2c3fe3aab93268171f8e03b27fdeae1dd334b89ae45ef1")
    timings=[x["completion_ms"] for x in old["traces"]["calibration01"]["requests"]]
    require(timings==[277,554,597],"changed calibration")
    print(json.dumps(dict(version=VERSION,historical=historical(),
                          synthetic=[synthetic(d) for d in timings+[2000]]+[synthetic(554,True)]),indent=2))
