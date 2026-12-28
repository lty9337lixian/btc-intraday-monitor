"""Replay every exponent-form trade amount in the local seven-day pinned archive."""
from decimal import Decimal
from hashlib import sha256,file_digest
from pathlib import Path
from zipfile import ZipFile
import json
import re
import sys

if __name__!="scan":
    from .build import DATA, candidate, require


def run(name):
    require(name.isascii() and name.isalnum(),"candidate name")
    root=DATA/name
    require(root.resolve()==root,"unexpected tree")
    files=candidate(5)
    for key,d in files.items():
        path=root/key
        require(path.resolve()==path and path.read_bytes()==d, "unexpected candidate")
    # Import only the built release through its real package and test its production parser.
    import subprocess
    result=subprocess.run([sys.executable,"-B","-c",
        "from monitor.backfill import day_record; import runpy; "
        "runpy.run_path("+repr(str(Path(__file__).resolve()))+",run_name='scan',init_globals={'parser':day_record})"],
        cwd=root,check=True,stdout=subprocess.PIPE,text=True)
    return json.loads(result.stdout)


def scan(parser):
    source=Path(__file__).resolve().parents[2]
    listing=(source/"docs/runbooks/phase5d_20261224/inputs.sha256").read_bytes()
    if sha256(listing).hexdigest()!="f9e44f421c9f373b30fb50bcc97d22048ea3b9f9e8a31b6f8fa7c874bb6ca1dc":
        raise ValueError("input list")
    report={}
    for line in listing.decode().splitlines():
        digest,member=line.split(maxsplit=1)
        if not re.fullmatch(r"runtime/(labs_20261220|phase5d_20261224)/days/BTCUSDT-trades-2026-12-(1[4-9]|20)\.zip",member):
            continue
        p=source/member
        if p.resolve()!=p:raise ValueError("unexpected path")
        with p.open("rb") as f:
            if file_digest(f,"sha256").hexdigest()!=digest:raise ValueError("wrong file")
            f.seek(0)
            with ZipFile(f) as z:
                if z.namelist()!=[p.stem+".csv"]:raise ValueError("wrong member")
                with z.open(z.namelist()[0]) as csv:
                    if csv.readline(200).strip()!=b"id,price,qty,quote_qty,time,is_buyer_maker":
                        raise ValueError("unexpected format")
                    total=scientific=0
                    while chunk:=csv.read(2**20):
                        if not chunk.endswith(b"\n"):
                            chunk+=csv.readline(512)
                        total+=chunk.count(b"\n")+int(not chunk.endswith(b"\n"))
                        for match in re.finditer(rb"[eE][+-]?\d",chunk):
                            i=chunk.rfind(b"\n",0,match.start())+1
                            j=chunk.find(b"\n",match.end())
                            fields=chunk[i:j if j!=-1 else len(chunk)].strip().split(b",")
                            if len(fields)!=6 or b"e" not in fields[3].lower():
                                raise ValueError("unexpected exponent column")
                            row=parser(int(fields[0]),int(fields[4]),fields)
                            if Decimal(row[4])!=Decimal(fields[3].decode("ascii")):
                                raise ValueError("lost precision")
                            scientific+=1
                    report[p.stem[-10:]]={"rows":total,"exponent_quotes":scientific,"sha256":digest}
    if len(report)!=7:raise ValueError("incomplete inputs")
    return {"perpetual_utc":report,"total_rows":sum(x["rows"] for x in report.values()),
            "exponents_verified":sum(x["exponent_quotes"] for x in report.values())}


if __name__=="scan":
    print(json.dumps(scan(parser),indent=2))
elif __name__=="__main__":
    print(json.dumps(run(sys.argv[1]),indent=2))
