"""Mac private, append-only object store. Never delete or rotate a source file."""
import fcntl
import gzip
import subprocess
import tempfile
from contextlib import contextmanager
from contextvars import ContextVar
from .wire import *
from ..phase5e.probe import PIN
from ..retention import writable,exclusive

ADVERTISE=100000
TRACING=ContextVar("btc_local_observations",default=None)
ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/"runtime/phase5f_20261225"
PROBE_SHA="37fc46499af362a6b2cba1e7b98b1b0d649a8ab31f71abc1ce0c9ecc86160805"
CLIENT_SHA="8b0a5014b48568585e07f02cf4d27ee4d0b2b57b437f49319a3b791de4824a3f"
COMMAND="""set -eu
source deploy/client.zsh
exec /usr/bin/ssh "${btc_opts[@]}" -T -o ControlMaster=no -o ControlPath=none -o ClearAllForwardings=yes -o ServerAliveInterval=20 -o ServerAliveCountMax=3 -o UpdateHostKeys=no "$target" 'test "$(id -un)" = admin && sudo -n /usr/bin/nice -n 18 /usr/bin/ionice -c 3 /usr/bin/timeout 14400 /usr/bin/unshare --mount --propagation private -- /usr/bin/python3 -I -B -'
"""


def private(p):
    ensure(p.is_absolute() and p.resolve()==p,"storage link")
    p.mkdir(mode=0o700,exist_ok=True)
    return writable(p)


def room(p,need):
    ensure(shutil.disk_usage(p).free>=max(20*GIB,need+12*GIB),"insufficient local space")


def read_file(p,n):
    s=exact(p)
    ensure(s.st_size<=n,"oversize")
    return p.read_bytes()


def fresh(p,raw):
    """Stage and publish without replacing a prior object, even after an interrupted run."""
    if os.path.lexists(p):
        ensure(read_file(p,len(raw))==raw,"immutable object conflict")
        return
    room(p.parent,len(raw))
    with tempfile.NamedTemporaryFile(dir=p.parent,prefix=".incoming-",delete=False) as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    ensure(Path(f.name).read_bytes()==raw,"local verification failed")
    fd=os.open(p.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX)
        ensure(not os.path.lexists(p),"would overwrite previous data")
        # Same-volume rename while serialised in a private directory. An interrupted
        # pre-publication file never creates a second name for an accepted object.
        os.rename(f.name,p)
        os.fsync(fd)
    finally:
        os.close(fd)


def hashfile(p):
    exact(p)
    with p.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def source_text(rel,expected=None):
    path=ROOT/rel
    data=read_file(path,500000)
    if expected:ensure(digest(data)==expected,"source lock mismatch")
    return data.decode().split('if __name__=="__main__":')[0]


def payload(which,skip,*,tracking=None):
    ensure(not (which=="continuation" and tracking is not None),"unapproved continuation trial")
    ensure(which in ("raw","db","pair","continuation","watch") and len(skip)<=150000
           and all(type(x) is str and HEX.fullmatch(x) for x in skip),"wrong request")
    code=[source_text("monitor/phase5e/probe.py",PROBE_SHA)]
    parts=["wire","watch","remote"]
    if which in ("db","pair"):parts.append("snap")
    if which=="continuation":parts.append("extra")
    for part in parts:
        code.append(source_text("monitor/phase5f/"+part+".py",SOURCE_LOCK[part]))
    if tracking is not None:
        ensure(type(tracking) is str and HEX.fullmatch(tracking),"bad baseline binding")
        code.append("WATCH_BINDING="+repr(tracking))
    code.append("protect()")
    code.append(which+"_main("+json.dumps(sorted(skip))+")")
    if tracking is not None and which!="watch":
        code.append("head(sys.stdout.buffer,dict(observations=WATCH_ROWS))")
    if tracking is not None or which=="watch":
        entry=code.index("protect()")
        code[entry:]=["try:"]+["    "+line for line in code[entry:]]+[
            "except Exception as exc:", "    head(sys.stdout.buffer,dict(halt=public_error(exc)))",
            "    raise SystemExit(2)"]
    result="\n".join(code)
    compile(result,"btc-read","exec")
    return result.encode()


class AttendedReader:
    """Keep control messages distinct from binary payloads until the entire object verifies."""
    def __init__(self,stream):
        self.stream=stream

    def readline(self,n):
        return self.stream.readline(n)

    def read(self,n):
        ensure(type(n) is int and 0<n<=64*MIB,"invalid payload size")
        data=bytearray()
        while len(data)<n:
            take=min(n-len(data),128*1024)
            frame=fetch(self.stream)
            ensure(type(frame.get("part")) is int and frame==dict(part=take),"invalid payload framing")
            part=self.stream.read(take)
            ensure(len(part)==take,"truncated payload")
            data.extend(part)
        return bytes(data)


@contextmanager
def channel(which,skip):
    ensure(digest(read_file(ROOT/"deploy/client.zsh",65536))==CLIENT_SHA,"unverified transport")
    trace=TRACING.get()
    src=payload(which,skip,tracking=trace[0] if trace else None)
    with subprocess.Popen(["/bin/zsh","-f","-c",COMMAND],stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL,cwd=ROOT) as proc:
        try:
            proc.stdin.write(src)
            proc.stdin.close()
            yield (AttendedReader(proc.stdout) if trace and trace[0] is not None
                   and which in ("db","pair","raw") else proc.stdout)
            if trace and which!="watch":
                rows=fetch(proc.stdout)["observations"]
                ensure(type(rows) is list and len(rows)>=2 and all(
                    x["binding"]==trace[0] for x in rows),"missing guard observations")
                from .trial import validate_window
                validate_window(rows,trace[0])
                trace[1].extend(rows)
            ensure(proc.stdout.read(1)==b"" and proc.wait(timeout=30)==0,"remote transfer failed")
        except BaseException:
            proc.terminate()
            raise


def timestamp():
    return time.time_ns()//1_000_000


class Store:
    def __init__(self,root=BASE,*,readonly=False):
        self.readonly=readonly
        self.root=self.area(root)
        self.obj=self.area(root/"objects")
        self.books=self.area(root/"receipts")
        self.verified=self.area(root/"verified")
        self.locks=self.area(root/"locks")

    def area(self,p):
        if not self.readonly:return private(p)
        ensure(p.is_absolute() and p.resolve()==p,"storage link")
        if os.path.lexists(p):writable(p)
        return p

    def lock(self,name):
        ensure(not self.readonly,"read only")
        ensure(name in ("db","raw","continuation","daily","jobs","transfer","trial"),"lock id")
        return exclusive(private(self.locks/name))

    def object(self,key):
        ensure(type(key) is str and HEX.fullmatch(key),"bad digest")
        return self.obj/key

    def get(self,key,n):
        p=self.object(key)
        b=read_file(p,n)
        ensure(len(b)==n and digest(b)==key,"bad object")
        return b

    def save(self,key,data):
        ensure(not self.readonly,"read only")
        ensure(digest(data)==key,"incorrect payload")
        fresh(self.object(key),data)

    def available(self,kind=None):
        # Never let a bad local block suppress re-transfer or be overwritten.
        # An unrelated damaged archive must not prevent a two-database pull.
        keys=self._candidates(kind)
        bad=set()
        for key in keys:
            p=self.object(key)
            try:
                if exact(p).st_size>64*MIB or hashfile(p)!=key:bad.add(key)
            except (OSError,ValueError):
                bad.add(key)
        if bad:
            print("damaged_local_objects",len(bad),flush=True)
            ensure(kind is not None and bad.isdisjoint(self._required(kind)),
                   "damaged local object; preserve vault and investigate")
        return keys-bad

    def _required(self,kind):
        keep=set()
        for channel in (("db","pair") if kind in ("db","pair") else (kind,)):
            _,doc=self.history(channel)
            if not doc:continue
            if channel in ("db","pair"):
                keep.update(h for e in doc["entries"][:2 if kind=="pair" else 3] for h in e["chunks"])
            else:
                keep.update(row[2 if channel=="raw" else 4] for row in doc["rows"])
        return keep

    def _candidates(self,kind=None):
        # Reuse the channel's own latest inventory first. Deduplication is optional,
        # and even a partial upload or a large historical vault cannot stall a pull.
        ensure(kind in (None,"db","pair","raw","continuation"),"unknown channel")
        names={p.name for p in self.obj.iterdir() if HEX.fullmatch(p.name)}
        if len(names)<=ADVERTISE:return names
        keep=set()
        if kind:keep=self._required(kind).intersection(names)
        if len(keep)>=ADVERTISE:return set(sorted(keep)[:ADVERTISE])
        return keep | set(sorted(names-keep,reverse=True)[:ADVERTISE-len(keep)])

    def prefix(self,kind,anchor):
        """Offline salvage only. The caller must independently hold the trusted digest.
        Walk backwards by exact names. A damaged suffix never authorises a new tip.
        """
        ensure(kind in ("db","pair","raw") and type(anchor) is str and HEX.fullmatch(anchor),
               "invalid rescue anchor")
        folder=self.area(self.books/kind)
        matches=list(folder.glob("*-"+anchor+".json"))
        ensure(len(matches)==1 and re.fullmatch(r"[0-9]{8}-[0-9a-f]{64}\.json",matches[0].name),
               "missing or ambiguous rescue receipt")
        number=int(matches[0].name[:8])
        ensure(number>0,"bad rescue index")
        key=anchor
        last=None
        for i in range(number,0,-1):
            ensure(type(key) is str and HEX.fullmatch(key),"bad prior")
            raw=read_file(folder/f"{i:08d}-{key}.json",LINE)
            ensure(digest(raw)==key,"damaged rescue prefix")
            val=json.loads(raw)
            ensure(type(val) is dict and raw==encode(val) and val.get("kind")==kind
                   and val.get("release")==PIN and type(val.get("at")) is int
                   and 0<val["at"] and (not last or val["at"]<=previous_at),"bad rescue receipt")
            if last is None:last=val
            key,previous_at=val["prior"],val["at"]
        ensure(key is None,"bad rescue origin")
        return anchor,last

    def history(self,kind,anchor=None):
        ensure(kind in ("db","pair","raw","continuation"),"unknown archive")
        prior=None
        last=found=None
        folder=self.area(self.books/kind)
        for i,p in enumerate(sorted(folder.glob("*.json")),1):
            raw=read_file(p,LINE)
            val=json.loads(raw)
            key=digest(raw)
            ensure(p.name==f"{i:08d}-{key}.json" and val["prior"]==prior and raw==encode(val)
                   and val["kind"]==kind and val["release"]==PIN,"receipt chain mismatch")
            if key==anchor:found=val
            prior,last=key,val
        if anchor is not None:
            ensure(found is not None,"missing receipt in history")
            return anchor,found
        return prior,last

    def commit(self,doc):
        ensure(not self.readonly,"read only")
        prior,prev=self.history(doc["kind"])
        ensure(doc["prior"]==prior and (not prev or prev["at"]<=doc["at"]),"stale generation")
        raw=encode(doc)
        ensure(len(raw)<=LINE,"manifest too large")
        h=digest(raw)
        f=private(self.books/doc["kind"])
        n=len(list(f.glob("*.json")))+1
        fresh(f/f"{n:08d}-{h}.json",raw)
        return h


def receive_raw(stream,store,skip,previous):
    info=fetch(stream)
    ensure(set(info)=={"kind","release","at","rows","unregistered"}
           and info["kind"]=="raw" and info["release"]==PIN and type(info["at"]) is int
           and abs(info["at"]-timestamp())<300000,"raw identity or time")
    rows=catalogue(info["rows"])
    extra=info["unregistered"]
    ensure(type(extra) is list and all(type(n) is int and n>=0 and SEG.fullmatch(k)
            for k,n in extra),"bad unregistered file")
    names={k:(n,h) for k,n,h in rows}
    ensure(not set(names).intersection(k for k,_ in extra),"overlapping status")
    ensure(extra==sorted(extra) and len(extra)==len({k for k,_ in extra}),"duplicate unregistered")
    if previous:
        ensure(rows[:len(previous["rows"])]==previous["rows"],"lost or altered archive")
    added=count=0
    room(store.root,sum(n for k,n,h in rows if h not in skip))
    for k,n,h in rows:
        if h not in skip:
            frame=fetch(stream)
            ensure(frame==dict(item=k,bytes=n,sha256=h),"wrong object header")
            data=stream.read(n)
            ensure(len(data)==n,"incomplete object")
            store.save(h,data)
            added+=n
            count+=1
            if count%100==0:print("raw_objects",count,"bytes",added,flush=True)
        else:
            store.get(h,n)
    ensure(fetch(stream)==dict(done=digest(encode(info)),sent=count),"missing final proof")
    info["proof"]="sealed_bytes_only"
    return info,added


def raw(store=None):
    store=store or Store()
    with store.lock("transfer"),store.lock("raw"):
        prior,prev=store.history("raw")
        skip=store.available("raw")
        with channel("raw",skip) as stream:
            doc,n=receive_raw(stream,store,skip,prev)
        doc["prior"]=prior
        key=store.commit(doc)
        return dict(anchor=key,added=n,files=len(doc["rows"]),at=doc["at"],
                    unregistered=len(doc["unregistered"]))


SOURCE_LOCK={"watch":"3398131119a4571a0752ab20b97aea98ad50d502330ffcb374eb14c3da6da60a","wire":"5592aa82fe918c5e2105d5c42347355eda84ac0687cdc5c3ee143a5409a20878","remote":"9e8e1d41ecd50f5e769bea34527c7da73f199a0b95dbcc26f38303bdaa86b192","snap":"483ab5b8b9ca96ef4741efa3586ee4ef3497b3c2e61b5054ca325c2d093c4035","extra":"43ae422769af175b176003728f847027b2c6f5bbdb6cac7a4b04aa974007451e"}


if __name__=="__main__":
    os.umask(0o077)
    print(json.dumps(raw()))
