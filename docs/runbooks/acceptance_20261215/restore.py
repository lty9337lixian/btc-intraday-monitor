"""Restore sealed public segments into a new temporary directory; no integration with live paths."""
import base64
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from monitor.depth import replay
from monitor.heatmap import read_segment
from .archive_sample import NAME, LIMIT


def restore(stream, expected, manifest):
    if (not 1<=len(expected)<=3 or len(set(expected))!=len(expected)
            or len(manifest)!=len(expected)
            or sorted(int(v["info"][0].split("-")[0]) for v in manifest)!=sorted(expected)):
        raise ValueError("invalid selection or missing manifest")
    trusted={x["info"][0]:x for x in manifest}
    reports=[]
    remaining=LIMIT
    with TemporaryDirectory() as tmp:
        d=Path(tmp)
        (d/"depth").mkdir()
        for line in stream:
            row=json.loads(line)
            name,n,digest=row["info"]
            match=NAME.fullmatch(name)
            if (not match or not 0<n<=remaining or int(match[1]) not in expected
                    or len(row["raw"]) > (n+2)//3*4):
                raise ValueError("unrequested or oversized archive")
            reference=trusted.get(name)
            samples=json.dumps(row["samples"],sort_keys=True,separators=(",",":"),allow_nan=False).encode()
            if (not reference or reference["info"]!=row["info"] or
                    reference["samples"]!=len(row["samples"]) or
                    reference["sample_sha256"]!=hashlib.sha256(samples).hexdigest()):
                raise ValueError("independent registry or second evidence mismatch")
            encoded=base64.b64decode(row["raw"],validate=True)
            if len(encoded)!=n or hashlib.sha256(encoded).hexdigest()!=digest:
                raise ValueError("copy damaged")
            remaining-=n
            path=d/"depth"/name
            with path.open("xb") as f:
                f.write(encoded)
            events,book=replay(path)
            targets={(x["generation"],x["u"]):x for x in row["samples"]}
            if not targets or len(targets)!=len(row["samples"]):
                raise ValueError("no unique second-level evidence")
            found=read_segment(d,row["info"],targets)
            if set(found)!={x["sampled"]//1000*1000 for x in row["samples"]} or len(found)!=len(targets):
                raise ValueError("unreconciled depth")
            reports.append(dict(name=name,bytes=n,digest=digest,events=events,last_update=book.last,
                                samples=len(targets),reproduced=len(found)))
    if sorted(int(x["name"].split("-")[0]) for x in reports)!=sorted(expected):
        raise ValueError("incomplete set")
    return reports


if __name__=="__main__":
    with Path(sys.argv[1]).open("rb") as source:
        registry=json.loads(Path(sys.argv[2]).read_bytes())
        print(json.dumps(restore(source,[int(k) for k in sys.argv[3:]],registry),indent=2))
