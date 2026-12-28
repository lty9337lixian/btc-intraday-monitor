"""Build an isolated experiment in memory only. Has no live release identity or deploy action."""
import ast
from textwrap import indent
from . import cold, planning
from .wire import digest, encode, ensure
from ..phase5e import build

LOCKS={
    "mature":"4237b409b1520d36eebf4228c6f828f0a613f2a0475ad3874d9eecc3dd1c4324",
    "_pages":"f3b13369ede26a1460686bf3f1e8719d1647e119b81cdb8c4614ae8d014c0017",
    "MatureLabelTests":"cf2ae16189593006e89c3248427f00fa32459d7286b25acd6c5d8d3787e3e11f",
}


def span(text,name,parent=None):
    def one(nodes,n):
        items=[x for x in nodes if getattr(x,"name",None)==n]
        ensure(len(items)==1 and not items[0].decorator_list,"ambiguous overlay")
        return items[0]
    tree=ast.parse(text)
    node=one((one(tree.body,parent) if parent else tree).body,name)
    return node.lineno-1,node.end_lineno


def extract(path,name):
    text=cold.read_file(build.BASE/path,2_000_000).decode()
    i,j=span(text,name)
    s="".join(text.splitlines(keepends=True)[i:j]).rstrip()
    ensure(digest(s.encode())==LOCKS[name],"unverified function")
    return s


def overlay(original,name,replacement,parent=None):
    s=original.decode()
    i,j=span(s,name,parent)
    lines=s.splitlines(keepends=True)
    lines[i:j]=[replacement+"\n"]
    return "".join(lines).encode()


# Keep the original 5A factor inputs. Do not transplant the newer fence/schema.
# Clock failure, a rollback while computing, or late completion cannot issue an event.
LOOP="""async def decide(self):
    from .experiment_commit import attempt,recover_batch
    while True:
        stamp=now_ms()
        if not self.clock_healthy(stamp):
            await asyncio.sleep(.2)
            continue
        if self.gate is None:
            if recover_batch(self,stamp) is None:
                await asyncio.sleep(.05)
                continue
            if self.gate is None:
                await asyncio.sleep(0)
                continue
            now=now_ms()
            if stamp<=now<self.next_t+GRACE and self.clock_healthy(now):
                mature(self.db,now)
            continue
        t=self.next_t
        cutoff=t+GRACE
        if stamp<cutoff:
            await asyncio.sleep(min(.5,(cutoff-stamp)/1000))
            continue
        inputs=None
        if stamp<=cutoff+2000:
            inputs=await asyncio.to_thread(compute_live,self.db.directory,t)
        ready=attempt(self,t,stamp,inputs)
        if ready is None:
            await asyncio.sleep(.05)
            continue
        if self.clock_healthy(ready):
            mature(self.db,ready)
        await asyncio.sleep(0)"""


def model():
    planning.versions()
    out=build.candidate(5)
    # Re-read only the frozen 5E tree, verify it again before transplanting.
    import json
    manifest=cold.read_file(build.DATA/"accept02/candidate.json",2_000_000)
    ensure(digest(manifest)=="603f9176a42fa2a5b213e7108f6c03e04792476a05c83a76c411b5375235049b"
           and json.loads(manifest)["files"]=={k:digest(v) for k,v in out.items()},"changed input")
    for path,fn in [("monitor/decision.py","mature"),("monitor/quality.py","_pages")]:
        out[path]=overlay(out[path],fn,extract(path,fn))
    out["monitor/decision.py"]=build.replace(out["monitor/decision.py"].decode(),
            "from hashlib import sha256","from contextlib import closing\nfrom hashlib import sha256").encode()
    # Bound the startup catch-up per event-loop turn. Reload the last committed
    # cooldown on the next turn so a cancellation can never skip an offline row.
    partial=build.replace(out["monitor/decision.py"].decode(),"def resume(db,started):",
                          "def resume(db,started,*,limit=None):")
    out["monitor/decision.py"]=build.replace(partial,"    while t+GRACE<started:",
        """    if limit is not None and (type(limit) is not int or limit<=0):
        raise ValueError("positive batch size required")
    while t+GRACE<started:
        if limit is not None:
            if not limit:return t,None
            limit-=1""").encode()
    path="monitor/capture.py"
    basis=build.replace(out[path].decode(),"self.next_t,self.gate=resume(db,start)",
                        "self.next_t,self.gate=None,None")
    basis=build.replace(basis,"\n        mature(self.db,now_ms())\n","\n")
    out[path]=overlay(basis.encode(),"decide",indent(LOOP,"    "),"Capture")
    out["monitor/experiment_commit.py"]=cold.read_file(build.BASE/"monitor/phase5f/experiment_commit.py",100000)
    tests="""from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from monitor.decision import mature
from monitor.feed import STEP
from monitor.rules import HOUR, VERSION
from monitor.storage import DB
from tests.test_monitor import T, candle

"""
    out["tests/test_maturity.py"]=(tests+extract("tests/test_decision_fence.py","MatureLabelTests")+"\n").encode()
    out["tests/test_experiment.py"]=cold.read_file(build.BASE/"monitor/phase5f/experiment_cases.py",100000)
    for k,v in out.items():
        if k.endswith(".py"):compile(v,k,"exec")
    return out


def manifest():
    out=model()
    files={k:digest(v) for k,v in out.items()}
    return dict(mode="isolated_experiment_only",base=build.PIN,files=files,
                fingerprint=digest(encode(files)),production_accepted=False)
