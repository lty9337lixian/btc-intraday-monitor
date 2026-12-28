"""Make an isolated 5E candidate from a verified *deployed* 5A, not the 5B worktree."""
from hashlib import sha256
import json
from pathlib import Path
from io import BytesIO
from tarfile import open as open_tar
from .probe import PIN, RELEASE

BASE=Path(__file__).resolve().parents[2]
DOC=BASE/"docs/runbooks"
DATA=BASE/"runtime/phase5e_20261225"
SRC=Path(__file__).resolve().parent
ARCHIVE=BASE/"runtime"/"phase5a"/RELEASE/"code.tar.gz"
ARCHIVE_SHA="9df7b14525037285e17464050edfd51e96f36680d05d153741aa3f31038501e8"


def require(x,what):
    if not x:
        raise ValueError(what)


def digest(b):
    return sha256(b).hexdigest()


def project_source(name):
    p=SRC/name
    require(p.resolve(strict=True)==p and p.parent==SRC and p.is_relative_to(BASE)
            and p.is_file() and p.stat().st_nlink==1 and p.stat().st_size<=2_000_000,
            "unsafe overlay")
    return p.read_bytes()


def original():
    manifest=DOC/"server_phase5a_20261214.sha256"
    for p in (manifest,ARCHIVE):
        require(p.resolve(strict=True)==p and p.is_relative_to(BASE) and p.is_file()
                and p.stat().st_nlink==1 and p.stat().st_size<=4*1024**2,"unsafe input")
    raw=manifest.read_bytes()
    require(digest(raw)==PIN,"unverified input list")
    expected=dict((k,h) for h,k in (s.split() for s in raw.decode().splitlines()))
    require(len(expected)==50,"release size")
    # Only the 50 published members can be read. No extraction of credentials, DBs or scripts.
    out={}
    archive=ARCHIVE.read_bytes()
    require(digest(archive)==ARCHIVE_SHA,"unverified 5A package")
    with open_tar(fileobj=BytesIO(archive),mode="r:gz") as z:
        entries=z.getmembers()
        require(len(entries)==51 and {e.name for e in entries}==set(expected)|{"SHA256SUMS"}
                and all(e.isreg() and e.size<=2_000_000 for e in entries),"wrong 5A members")
        require(z.extractfile("SHA256SUMS").read()==raw,"manifest mismatch")
        for k,h in expected.items():
            d=z.extractfile(k).read()
            require(digest(d)==h,"modified source "+k)
            out[k]=d
    return out


def replace(src,old,new):
    require(src.count(old)==1,"unexpected source context: "+old[:50])
    return src.replace(old,new)


def candidate(stage=2):
    require(stage in (2,4,5),"unknown candidate stage")
    out=original()
    src=out["monitor/capture.py"].decode()
    a=src.index("    async def sync_clock(self):")
    b=src.index("    def clock_healthy(",a)
    out["monitor/capture.py"]=(src[:a]+"""    async def sync_clock(self):
        from .clock_guard import sync
        await sync(self)

"""+src[b:]).encode()
    out["monitor/clock_guard.py"]=project_source("clock_guard.py")
    out["monitor/feed.py"]=replace(out["monitor/feed.py"].decode(),
        "            except (TimeoutError, aiohttp.ClientError, RuntimeError):",
        """            except (TimeoutError, aiohttp.ClientError, RuntimeError) as exc:
                if resource=="time" and isinstance(exc,aiohttp.ContentTypeError):
                    raise""").encode()
    if stage>=4:
        from .hardening import harden
        harden(out)
    if stage>=5:
        from .capacity import amend
        amend(out)
    for test in (2,4,5):
        if test<=stage:
            out[f"tests/test_reliability_{test}.py"]=project_source(f"cases{test}.py")
    for k,data in out.items():
        if k.endswith(".py"):
            compile(data,k,"exec")
    return out


def build(name,stage=2):
    require(name.isascii() and name.replace("_","").isalnum(),"simple local name required")
    require(DATA.resolve()==DATA,"untrusted directory")
    out=candidate(stage)
    folder=DATA/name
    folder.mkdir(mode=0o700,parents=True,exist_ok=False)
    for k,d in out.items():
        path=folder/k
        path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        with path.open("xb") as f:
            f.write(d)
    info={"release_manifest":PIN,"stage":stage,"mode":"offline_candidate",
          "files":{k:digest(v) for k,v in out.items()}}
    with (folder/"candidate.json").open("x") as f:
        json.dump(info,f,indent=2)
    return info


if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("name")
    p.add_argument("stage",type=int,choices=(2,4,5))
    a=p.parse_args()
    print("offline build",a.name,len(build(a.name,a.stage)["files"]))
