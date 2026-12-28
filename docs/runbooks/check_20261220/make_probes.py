"""Create local only copies to pipe to a low-priority read-only Python process."""
from pathlib import Path
from hashlib import sha256
import sys

ROOT=Path(__file__).resolve().parents[3]
SAMPLE=[1797287580000,1797337980000,1797412680000,1797519240000,1797643740000,1797735780000,1797747180000,1797376920000]


def build(out):
    def pinned(path,sha):
        raw=(ROOT/path).read_bytes()
        if sha256(raw).hexdigest()!=sha:
            raise ValueError("original script changed")
        return raw.decode()
    supply=pinned("monitor/supply_source.py","6138bc2545ee6dc39cc2ad55abb424ffb4eb3e0eeb6d85009519ff107b767647")
    supply=supply.replace('payload FROM evidence "', 'payload FROM evidence INDEXED BY evidence_time "').replace(
        'for end in range(start+M,stop+M,M):','for end in range(start+M,stop+M,M):\n            time.sleep(.003)')
    if supply.count("INDEXED BY evidence_time")!=1 or supply.count("time.sleep(.003)")!=1:
        raise ValueError("index change")
    ledger=pinned("docs/runbooks/acceptance_20261215/ledger_check.py",
                  "c298a61ce3879c7d670ee5a623f810c3d3dfcd77d9218d3f5f3771805f128c1e")
    ledger=ledger.split('if __name__=="__main__":')[0]+"""
if __name__=="__main__":
    root=Path(sys.argv[1]).resolve()
    minutes="""+repr(SAMPLE)+"""
    at=time.time_ns()//1000000
    if min(minutes)<1797227520000 or max(minutes)+M+15000>at or any(t%M for t in minutes):
        raise ValueError("not a closed slot")
    with closing(sqlite3.connect((root/'trades.sqlite').as_uri()+'?mode=ro',uri=True,timeout=.25)) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA trusted_schema=OFF")
        for t in minutes:
            for m in ("spot","perp"):
                result=list(roll(c,m,t,t+M,at))
                if len(result)!=1:raise ValueError("invalid sample")
                print(json.dumps(result[0],separators=(',',':')))
            time.sleep(.3)
"""
    for name,data in (("indexed.py",supply),("peak_read.py",ledger)):
        compile(data,name,"exec")
        dest=out/name
        if dest.exists():
            if dest.is_symlink() or dest.read_bytes()!=data.encode():
                raise ValueError("existing local copy differs")
        else:
            with dest.open("x") as fp:
                fp.write(data)


if __name__=="__main__":
    build(Path(sys.argv[1]))
