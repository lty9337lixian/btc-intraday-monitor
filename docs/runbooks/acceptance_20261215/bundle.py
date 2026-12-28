"""Create an explicit, hash-pinned non-production rehearsal bundle in ignored storage."""
from hashlib import sha256
import io
from pathlib import Path
import sys
import tarfile

root = Path(__file__).resolve().parents[3]
here = Path(__file__).resolve().parent
pin = here.parent/"foundation_20261215"/"local.sha256"
expected = "f0b38c3e1fff56d8081e26564d88460543a9c543edde539d626931b1a610e9f6"
fixture = "runtime/foundation_20261215/pair_01.json.gz"
sample = "2052d6d053495b32bc897fd12c20cad30170e69e49ed78eaa46a2dda279d5c67"


def bundle(path, dual=False):
    if sha256(pin.read_bytes()).hexdigest()!=expected:
        raise ValueError("different candidate")
    files = {name:digest for digest, name in (s.split() for s in pin.read_text().splitlines())}
    if len(files)!=57:
        raise ValueError("manifest length")
    files[fixture]=sample
    for name in ("tests/replay_foundation_samples.py",str((here/"stress.py").relative_to(root))):
        files[name]=sha256((root/name).read_bytes()).hexdigest()
    if dual:
        name=str((here/"dual.py").relative_to(root))
        files[name]=sha256((root/name).read_bytes()).hexdigest()
    data={}
    for name,digest in files.items():
        src=root/name
        if src.resolve()!=src or not src.is_file():
            raise ValueError("unexpected source")
        data[name]=src.read_bytes()
        if sha256(data[name]).hexdigest()!=digest:
            raise ValueError(name)
    data["CANDIDATE.sha256"]=pin.read_bytes()
    data["SHA256SUMS"]="".join(sha256(b).hexdigest()+"  "+k+"\n" for k,b in data.items()).encode()
    with tarfile.open(path,"x:gz") as tar:
        for name,raw in data.items():
            entry=tarfile.TarInfo(name)
            entry.size,entry.mode=len(raw),0o600
            tar.addfile(entry,io.BytesIO(raw))
    print(sha256(path.read_bytes()).hexdigest(),len(data),path.stat().st_size)


if __name__=="__main__":
    bundle(root/"runtime"/here.name/("trial_"+str(int(sys.argv[1]))+".tgz"),
           dual=sys.argv[2:]==["--dual"])
