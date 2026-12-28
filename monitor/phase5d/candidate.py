"""Build a source-only, offline candidate. The frozen foundation stays byte-identical."""
from hashlib import sha256
from pathlib import Path
import json
import os

BASE=Path(__file__).resolve().parents[2]
INPUT=BASE/"docs/runbooks/foundation_20261215/local.sha256"
PIN="f0b38c3e1fff56d8081e26564d88460543a9c543edde539d626931b1a610e9f6"
VERSION="btc-5d1-index-v1"
OLD="FROM evidence WHERE end=? AND channel=? "
NEW="FROM evidence INDEXED BY evidence_time WHERE end=? AND channel=? "


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def digest(blob):
    return sha256(blob).hexdigest()


def verified_manifest():
    manifest=INPUT.read_bytes()
    require(digest(manifest)==PIN,"changed foundation manifest")
    pins={name:h for h,name in (line.split() for line in manifest.decode().splitlines())}
    require(len(pins)==57 and {"monitor/capture.py","monitor/run.py","monitor/review_store.py"}<=pins.keys(),
            "incomplete foundation")
    return pins


def source(path,pins=None):
    if pins is None:
        pins=verified_manifest()
    require(path in pins,"unlisted input")
    p=BASE/path
    require(p.resolve()==p and p.is_file(),"untrusted input")
    data=p.read_bytes()
    require(digest(data)==pins[path],"foundation differs: "+path)
    return data


def transform(path,blob):
    if path=="monitor/review_store.py":
        require(blob.count(OLD.encode())==1,"ambiguous query change")
        blob=blob.replace(OLD.encode(),NEW.encode())
    return blob


def build(destination,*,stage=1):
    """Create a new private tree; never copy runtime, virtualenv, service or client config."""
    folder=Path(destination).absolute()
    require(folder.resolve()==folder and not os.path.lexists(folder),"fresh destination required")
    if folder.is_relative_to(BASE):
        require(folder.parent==BASE/"runtime/phase5d_20261224","only isolated build location")
    require(folder.parent.is_dir() and folder.parent.stat().st_uid==os.getuid() and
            not folder.parent.stat().st_mode & 0o077,"private parent required")
    pins=verified_manifest()
    payload={}
    for name in pins:
        if name.startswith(("monitor/","tests/")):
            data=transform(name,source(name,pins))
            if name.endswith(".py"):
                compile(data,name,"exec")
            payload[name]=data
    require(len(payload)==55,"incomplete build")
    require(type(stage) is int and stage in (1,3),"unsupported candidate stage")
    version=VERSION
    if stage==3:
        from . import stream_build
        stream_build.modify(payload)
        version=stream_build.VERSION
    info=dict(version=version,base=PIN,files={k:digest(v) for k,v in payload.items()})
    folder.mkdir(mode=0o700)
    for name,raw in payload.items():
        target=folder/name
        target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        with target.open("xb") as stream:
            stream.write(raw)
    with (folder/"candidate.json").open("x") as stream:
        json.dump(info,stream,indent=2)
    return info
