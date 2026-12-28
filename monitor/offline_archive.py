"""Closed, trusted local BTC captures only. No online snapshot or deployment entry point."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
from tempfile import TemporaryDirectory, mkdtemp

from .heatmap import read_segment
from .tape import FIELDS, replay_block

VERSION = "btc-closed-lab-v1"
DATABASES = ("record.sqlite","trades.sqlite","review.sqlite")
RAW = re.compile(r"depth/[0-9]{13}-[a-f0-9]{12}\.ndjson\.gz")
SHA = re.compile("[a-f0-9]{64}")
CAP = 512*1024**2
RESERVE = 256*1024**2
MAX_MANIFEST = 2*1024**2


def require(ok, why):
    if not ok:
        raise ValueError(why)


def home(path):
    p=Path(path).absolute()
    require(p.is_dir() and p==p.resolve(strict=True)
            and "live" not in {k.casefold() for k in p.parts}, "isolated directory required")
    return p


def separate(a,b):
    x,y=home(a),home(b)
    require(not any(x.samefile(p) for p in (y,*y.parents))
            and not any(y.samefile(p) for p in x.parents),"overlap")
    return x,y


def residual_links(file,stat):
    # A killed writer may leave both names for the same object. Count only exact,
    # private staging names in this vault, never another source or a symlink.
    proof=file.name.endswith(".json")
    if not SHA.fullmatch(file.name[:-5] if proof else file.name):
        return False
    count=1
    for folder in file.parent.glob(".staging-*"):
        if (not re.fullmatch(r"\.staging-[a-z0-9_]{8}",folder.name)
                or folder.is_symlink() or not folder.is_dir() or folder.stat().st_mode & 0o077):
            continue
        for p in folder.iterdir():
            if ((p.name=="manifest" if proof else re.fullmatch("[0-9]{1,4}",p.name))
                    and not p.is_symlink() and p.is_file() and file.samefile(p)):
                count+=1
    return count==stat.st_nlink


def regular(file):
    require(not file.is_symlink() and file.is_file(),"expected regular file")
    stat=file.stat()
    require(stat.st_nlink==1 or residual_links(file,stat),"non-independent file")
    size=stat.st_size
    require(0<size<=CAP,"invalid size")
    return size


def fingerprint(file):
    size=regular(file)
    with file.open("rb") as src:
        digest=sha256()
        while part:=src.read(1024**2):
            digest.update(part)
    return [size,digest.hexdigest()]


def closed(root):
    for db in DATABASES:
        regular(root/db)
        for suffix in ("-wal","-journal"):
            path=root/(db+suffix)
            require(not path.is_symlink() and (not path.exists() or
                    path.is_file() and path.stat().st_size==0),"unmerged transaction")
    folder=home(root/"depth")
    require(folder.parent==root,"depth outside source")
    names=sorted("depth/"+p.name for p in folder.iterdir())
    require(0<len(names)<=4096 and all(RAW.fullmatch(k) for k in names),"unexpected segment")
    return [*DATABASES,*names]


def files(root):
    names=closed(root)
    require(sum(regular(root/k) for k in names)<=CAP,"lab batch too large")
    return {k:fingerprint(root/k) for k in names}


def database(path):
    c=sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True)
    try:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA trusted_schema=OFF")
        require(c.execute("PRAGMA integrity_check").fetchall()==[("ok",)]
                and not c.execute("PRAGMA foreign_key_check").fetchone(),"sqlite integrity")
        return c
    except BaseException:
        c.close()
        raise


def inspect(root):
    """Immutable input is a hard precondition. Never checkpoint, repair or vacuum here."""
    root=home(root)
    items=files(root)
    with closing(database(root/DATABASES[0])) as db:
        runs=db.execute("SELECT started,stopped FROM runs ORDER BY started").fetchall()
        require(runs and all(type(a) is type(b) is int and 0<a<=b for a,b in runs),"run not closed")
        registered=list(db.execute("SELECT name,length,sha256 FROM files ORDER BY name"))
        require([("depth/"+k,n,h) for k,n,h in registered]==
                [(k,*items[k]) for k in sorted(items) if k.startswith("depth/")],"raw registry mismatch")
        for entry in registered:
            read_segment(root,entry,{})
        seconds=db.execute("SELECT count(*),min(t),max(t) FROM seconds").fetchone()
        decisions=db.execute("SELECT count(*) FROM decisions").fetchone()[0]
        labels=db.execute("SELECT count(*) FROM labels").fetchone()[0]
    with closing(database(root/DATABASES[1])) as db:
        blocks=trades=0
        for row in db.execute(f"SELECT {FIELDS} FROM blocks ORDER BY id"):
            trades+=len(replay_block(row))
            blocks+=1
        holes=db.execute("SELECT count(*) FROM holes").fetchone()[0]
    with closing(database(root/DATABASES[2])) as db:
        cards=db.execute("SELECT count(*),min(end),max(end) FROM cards").fetchone()
        evidence=db.execute("SELECT count(*) FROM evidence").fetchone()[0]
    require(items==files(root),"source changed")
    stats=dict(segments=len(registered),seconds=list(seconds),trades=trades,blocks=blocks,holes=holes,
               cards=list(cards),evidence=evidence,decisions=decisions,labels=labels,
               runs=[list(r) for r in runs])
    return dict(version=VERSION,files=items,stats=stats)


def encode(batch):
    return json.dumps(batch,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def room(folder,needed):
    require(shutil.disk_usage(folder).free>=needed+RESERVE,"insufficient local space")


def checked_copy(source,dest,expected):
    require(regular(source)==expected[0],"wrong source length")
    with source.open("rb") as src,dest.open("xb") as out:
        shutil.copyfileobj(src,out,1024**2)
        out.flush()
        os.fsync(out.fileno())
    require(fingerprint(dest)==expected,"bad copy")


def sync_dir(directory):
    fd=os.open(directory,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish(stage,target,expected):
    # Atomic create, never replace. On retry even an existing object must be read back.
    try:
        os.link(stage,target)
    except FileExistsError:
        pass
    else:
        # Drop only this call's own scratch link before validating link count.
        stage.unlink()
    require(fingerprint(target)==expected,"conflicting existing object")


def seal(source,vault):
    root,store=separate(source,vault)
    batch=inspect(root)
    data=encode(batch)
    key=sha256(data).hexdigest()
    require(len(data)<=MAX_MANIFEST,"oversize manifest")
    entries=batch["files"]
    proof=store/(key+".json")
    if proof.exists() or proof.is_symlink():
        require(encode(manifest(store,key))==data and files(root)==entries,"committed batch changed")
        sync_dir(store)
        return key
    missing={}
    for desc in entries.values():
        dest=store/desc[1]
        if dest.exists() or dest.is_symlink():
            require(fingerprint(dest)==desc,"object collision")
        else:
            missing[desc[1]]=desc[0]
    room(store,sum(missing.values())+len(data))
    with TemporaryDirectory(dir=store,prefix=".staging-") as scratch:
        tmp=Path(scratch)
        for i,(name,desc) in enumerate(entries.items()):
            target=store/desc[1]
            if target.exists() or target.is_symlink():
                require(fingerprint(target)==desc,"object collision")
                continue
            stage=tmp/str(i)
            checked_copy(root/name,stage,desc)
            publish(stage,target,desc)
        sync_dir(store)
        require(files(root)==entries,"source changed during copy")
        require(all(fingerprint(store/d[1])==d for d in entries.values()),"changed archive")
        last=tmp/"manifest"
        with last.open("xb") as fp:
            fp.write(data)
            fp.flush()
            os.fsync(fp.fileno())
        publish(last,proof,[len(data),key])
        sync_dir(store)
    return key


def manifest(vault,key):
    """The caller supplies the anchor from outside the archive, never from a directory listing."""
    require(type(key) is str and SHA.fullmatch(key),"invalid anchor")
    path=vault/(key+".json")
    require(regular(path)<=MAX_MANIFEST,"oversize manifest")
    data=path.read_bytes()
    require(sha256(data).hexdigest()==key,"wrong manifest")
    batch=json.loads(data)
    require(batch["version"]==VERSION and encode(batch)==data,"bad version or encoding")
    entries=batch["files"]
    require(isinstance(entries,dict) and set(DATABASES)<set(entries) and len(entries)<=4099,
            "incomplete archive")
    total=0
    for k,d in entries.items():
        require((k in DATABASES or RAW.fullmatch(k)) and type(d) is list and len(d)==2
                and type(d[0]) is int and d[0]>0 and isinstance(d[1],str) and SHA.fullmatch(d[1]),
                "bad object definition")
        total+=d[0]
        require(total<=CAP and fingerprint(vault/d[1])==d,"damaged archive")
    return batch


def restore(vault,key,output):
    """Return only an independently verified new directory. Failed attempts remain unmarked."""
    store,parent=separate(vault,output)
    batch=manifest(store,key)
    entries=batch["files"]
    room(parent,sum(d[0] for d in entries.values())+len(key))
    root=Path(mkdtemp(dir=parent,prefix="trial-"))
    (root/"depth").mkdir(mode=0o700)
    for name,d in entries.items():
        checked_copy(store/d[1],root/name,d)
    sync_dir(root/"depth")
    require(encode(inspect(root))==encode(batch),"restoration mismatch")
    sync_dir(root)
    sync_dir(parent)
    pending=root/".pending"
    verified=root/"VERIFIED.sha256"
    with pending.open("xb") as fp:
        fp.write(key.encode())
        fp.flush()
        os.fsync(fp.fileno())
    os.link(pending,verified)
    try:
        pending.unlink()
        sync_dir(root)
    except BaseException:
        verified.unlink()
        raise
    return root
