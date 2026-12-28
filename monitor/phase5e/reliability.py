"""5E-4, local-only candidate. Keep crash remnants out of the verified index."""
from decimal import Decimal
import re
import shutil


class LowSpace(Exception):
    pass


def precheck(root,seconds):
    p=root
    while not p.exists():
        p=p.parent
    if shutil.disk_usage(p).free<(6 if seconds is None else 2)*1024**3:
        raise LowSpace()


def daily_quote(raw):
    """Only a public daily archive's quoteQty may use exponent form."""
    if not isinstance(raw,bytes) or not 1<=len(raw)<=32:
        raise ValueError("bad daily quote")
    text=raw.decode("ascii")
    if "E" not in text and "e" not in text:
        return text
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]{1,2}",text):
        raise ValueError("bad daily exponent")
    v=Decimal(text)
    if not v.is_finite() or v<=0 or abs(v.as_tuple().exponent)>24:
        raise ValueError("invalid daily amount")
    value=format(v,"f")
    if len(value)>28:
        raise ValueError("oversize daily amount")
    return value


def inventory(db,folder):
    """Startup metadata scan only. No deletion, repair, decompression or implicit promotion."""
    table = "CREATE TABLE IF NOT EXISTS depth_unsealed_v1(name TEXT PRIMARY KEY,length INTEGER,state TEXT)"
    if folder.is_symlink():
        raise ValueError("unexpected depth directory")
    folder.mkdir(exist_ok=True)
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("unexpected depth directory")
    total=0
    known={x[0] for x in db.conn.execute("SELECT name FROM files")}
    unsealed=[]
    for p in folder.glob("*.gz"):
        if p.is_symlink() or not p.is_file():
            raise ValueError("unexpected depth path")
        total+=p.stat().st_size
        if p.name in known:
            continue
        unsealed.append((p.name,p.stat().st_size,"unverified_after_restart"))
    with db.conn:
        db.conn.execute(table)
        db.conn.executemany("INSERT OR IGNORE INTO depth_unsealed_v1 VALUES(?,?,?)",unsealed)
    if unsealed:
        db.issue("archive","unsealed:"+str(len(unsealed)))
    db.put_status("depth_unsealed",{"count":len(unsealed)})
    return total


def inspect_sealed_copy(path):
    """For a private, offline copy only. A complete replay does not prove its original tail."""
    import gzip
    import json
    from .depth import Book
    from zlib import error
    if path.is_symlink() or not path.is_file():
        raise ValueError("expected sealed copy")
    # Fail closed on atypically large individual messages or oversized offline copies.
    try:
        limit=2*1024**2
        remaining=2*1024**3
        with gzip.open(path,"rb") as f:
            def read():
                nonlocal remaining
                line=f.readline(limit+1)
                remaining-=len(line)
                if len(line)>limit or remaining<0 or (line and not line.endswith(b"\n")):
                    raise ValueError("invalid line")
                return line
            header=json.loads(read())
            if type(header.get("schema")) is not int or header["schema"]!=1:
                raise ValueError("unsupported archive")
            b=Book.restore(header["checkpoint"])
            count=0
            while line:=read():
                row=json.loads(line)
                if (type(row) is not list or len(row)!=3 or type(row[0]) is not int
                    or row[0]!=count+1 or type(row[1]) is not int or row[1]<=0
                    or type(row[2]) is not dict or not b.apply(row[2],row[1])):
                    raise ValueError("invalid event")
                count+=1
            if not count:
                raise ValueError("empty archive")
    except (ValueError,KeyError,ArithmeticError,TypeError,IndexError,AttributeError,RecursionError,
            EOFError,OSError,UnicodeError,error):
        return "broken_or_truncated",None
    return "replayable_not_certified",count
