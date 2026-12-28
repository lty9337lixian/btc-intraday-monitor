"""Replay two fixed, publicly observable USD-M sessions and prior pressure samples."""
import subprocess
import sys
from time import monotonic_ns
import json
from pathlib import Path
from hashlib import sha256
from monitor.peak_shadow import Shadow, Budget, read_trace, replay, VERSION
from monitor.depth_trial import decode_segment
from monitor.depth import Book
from monitor.offline_archive import require
from docs.runbooks.offline_20261215.replay_depth import segments
from tests.test_peak_shadow import exercise
from tests.replay_foundation_samples import original,load

BASE=Path(__file__).resolve().parents[3]
HERE=Path(__file__).resolve().parent
CAPTURES={"calibration01":"44c2bbdf680c621d1c11359e20fec587112bebc20c4af547225b751ac415f225","natural01":"f6135d6acbfd9c4f2a16314c44c1d102f7519194f4b52d1e0c954c9723981377"}


def historical():
    old=HERE.parent/"offline_20261215/depth_result.json"
    require(sha256(old.read_bytes()).hexdigest()=="58bcfa83cfdf3614ba73c9f164268523393031bde9a852e57b7617596f94fb5b","previous report changed")
    entries=json.loads(old.read_bytes())["rows"]
    gates={}
    output=[]
    for (name,info,raw),entry in zip(segments(),entries,strict=True):
        require(info[0]==entry["name"] and info[-1]==entry["sha256"] and name==entry["cohort"],
                "prior segment identity")
        stream=decode_segment(info,raw)
        b=Book.restore(next(stream))
        trials={m:Shadow(b,gates.setdefault((name,m),Budget()),mode=m) for m in ("fixed","adaptive")}
        n=0
        for wall,ev in stream:
            for exp in trials.values():
                exp.push(wall,wall,ev)
            n+=1
        row=dict(cohort=name,name=info[0],events=n)
        for mode,exp in trials.items():
            # Only observed opportunities. No response to a historical hypothetical request exists.
            require(n==entry["updates"]==exp.updates and
                    [r["requested_at"] for r in exp.requests]==[k["at"] for k in entry[mode]],
                    "trigger replay changed")
            require(all(a==b for a,b in exp.samples.values()),"unobserved historical replacement")
            row[mode]=entry[mode]
        output.append(row)
    return output


def check_counts(traces):
    raw=(HERE/"counts.json").read_bytes()
    require(sha256(raw).hexdigest()=="324b90ae9187b8fd7671e8880e13c88e372f432aa85d3295bb83b92d105c03fe",
            "minute count evidence changed")
    reference=json.loads(raw)
    rows=reference["counts"]
    require(all(type(t) is int and t%60000==0 and type(n) is int and n>0 for t,n in rows) and
            len(dict(rows))==len(rows),"minute identity")
    require(reference["symbol"]=="BTCUSDT" and reference["market"]=="perp","market")
    result={}
    for name,row in traces.items():
        grid=list(range(((row["start"]+59999)//60000)*60000,row["stop"]-59999,60000))
        counts={int(t):n for t,n in reference["counts"] if t in grid}
        require(sorted(counts)==grid and all(type(v) is int and v>0 for v in counts.values()),"count grid")
        result[name]={"minutes":len(counts),"at_least_10000":sum(n>=10000 for n in counts.values()),
                      "values":list(counts.items())}
    require(sorted(t for t,n in rows)==sorted(t for x in result.values() for t,n in x["values"]),
            "unexpected or overlapping minute")
    return result


def proofs():
    require(__debug__,"proof assertions disabled")
    spans=[]
    times=[]
    results=[]
    for row in load():
        start=monotonic_ns()
        data=original(row)
        spans.append((start,monotonic_ns()))
        times.append(data.pop("read_ms"))
        results.append(data)
    require(len(times)==2 and all(len(x)==3 and max(x)<3000 for x in times),"read budget exceeded")
    return dict(results=results,times=times,spans=spans)


def compare_in_processes():
    baseline=proofs()
    # A separate interpreter prevents the accelerated CPU loop starving SQLite callbacks.
    # Run the ORIGINAL fixture with its normal deadline. Any degradation fails this trial.
    command=[sys.executable,"-B","-m","docs.runbooks.peak_20261220.compare","--proofs"]
    with subprocess.Popen(command,cwd=BASE,stdout=subprocess.PIPE) as job:
        try:
            start=monotonic_ns()
            episodes=historical()
            finish=monotonic_ns()
            data,_=job.communicate(timeout=30)
            require(job.returncode==0 and len(data)<1024**2,"concurrent proof failed")
        finally:
            if job.poll() is None:
                job.kill()
                job.wait()
    parallel=json.loads(data)
    require(all(start<=a<b<=finish for a,b in parallel["spans"]) and len(parallel["spans"])==2,
            "proof not inside playback interval")
    require(parallel["results"]==json.loads(json.dumps(baseline["results"])),
            "detail or trade discrepancy under pressure")
    return episodes,baseline["results"],dict(baseline_ms=baseline["times"],concurrent_ms=parallel["times"],
        fully_overlapping=True,limit_ms=3000,overruns=0)


def run():
    samples={}
    for name,key in CAPTURES.items():
        sample=read_trace(BASE/"runtime/labs_20261220"/name/"depth.jsonl",key)
        samples[name]=dict(replay(sample),source=key)
    records=samples["calibration01"]["requests"]
    require(len(records)==3 and all(x["state"] in ("wider","unchanged") for x in records),
            "missing calibration")
    delays=[x["completion_ms"] for x in records]
    episodes,before,timing=compare_in_processes()
    simulated={str(d):{kind:exercise(kind,d) for kind in ("fixed","adaptive")}
               for d in sorted(set(delays+[2000]))}
    return dict(version=VERSION,traces=samples,closed_minutes=check_counts(samples),prior=episodes,
                historical_updates=sum(x["events"] for x in episodes),concurrent_repeat_equal=True,
                pressure_checks=before,timing=timing,synthetic_trials=simulated)


if __name__=="__main__":
    require(sys.argv[1:] in ([],["--proofs"]),"unsupported argument")
    print(json.dumps(proofs() if sys.argv[1:] else run(),indent=2))
