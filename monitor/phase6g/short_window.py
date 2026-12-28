"""Offline audit of a separately authorized three-minute exercise. No cloud client."""
from . import minute as m, attest
from .base import DATA, DOC, locked, ensure, check, encoded, sha256, strict_json

ROOT = DATA/"minutes_c"
PIN = "34dce56d7a34d8887890547259f0ba021cac43743d88ab949b907089a813f3d6"


def extend(origin,slot,phase,stamp,sample):
    """Add barriers for local sync, manual start and readback to the two-clock trace."""
    ensure(type(sample) is dict and set(sample)=={"item","before","after"},"invalid observation")
    before,after,r = sample["before"],sample["after"],sample["item"]
    m.pilot.tick(stamp,origin)
    m.pilot.tick(before,stamp)
    m.pilot.tick(after,before)
    ensure(stamp[0]==slot["t"]+slot["synced_ms"] and r["observed"]==after[0]
           and r["created"]+slot["all_clock_bound_ms"]>=before[0],"wrong readback interval")
    # Keep each barrier separate so cross-minute order and total spread are rechecked.
    return [phase,dict(before={"sync":dict(begin=stamp,end=stamp)},
                       bars={"request":dict(begin=before,end=before)},
                       ready=before,after={"read":dict(begin=after,end=after)},done=after)]


def audit():
    ensure(m.REPEAT==ROOT,"run as a dedicated offline process")
    m.locked(DOC/"G2C_PROTOCOL.md",PIN,8192)
    local = m.readback(ROOT)
    check(DOC/"G2C.json",encoded(local))
    origin = m.record.read(ROOT/"schedule")["base"]["origin"]
    history,replies = [],[]
    for x in local["timing"]:
        n = x["seq"]
        phase = m.clockproof.extended(m.record.read(ROOT/str(x["t"])))
        stamp = m.record.read(ROOT/f"sync-{n}")
        file = DATA/f"readback-{n}.json"
        ensure(file.resolve()==file and file.is_file() and 0<file.stat().st_size<=4096,"readback")
        sample = strict_json(file.read_bytes())
        locked(file,sha256(encoded(sample)).hexdigest(),4096)
        history.extend(extend(origin,x,phase,stamp,sample))
        replies.append(sample["item"])
    m.pilot.timeline(origin,history)
    result = attest.assess(local,replies,simulation=False)
    for stat,slot in zip(result["timing"],local["timing"],strict=True):
        stat["margin_ms"] = 60000-max(stat["write_ms"],stat["read_ms"])-slot["all_clock_bound_ms"]
    return result


if __name__=="__main__":
    # Reuse the strict v2 reader in this one-shot CLI without altering the original trial.
    m.REPEAT = ROOT
    result = audit()
    check(DOC/"G2C_EXTERNAL.json",encoded(result))
    print(encoded(result).decode(),end="")
