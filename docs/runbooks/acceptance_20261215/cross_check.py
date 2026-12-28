"""Cross-check natural 5A denominators and original card history against later observations."""
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys

M=60000


def read(path):
    return json.loads(path.read_bytes())


def run(base, ledger, snapshot):
    receipt=read(base/"manifest.json")
    if not {"minutes.json","later.json","summary.json"}<=set(receipt["files"]):
        raise ValueError("unbound export")
    for file,h in receipt["files"].items():
        if Path(file).name!=file or sha256((base/file).read_bytes()).hexdigest()!=h:
            raise ValueError("export file changed")
    original={}
    published={}
    for name,h in ledger["inputs"].items():
        if Path(name).name!=name:
            raise ValueError("invalid ledger input")
        raw=(base.parent/name).read_bytes()
        if sha256(raw).hexdigest()!=h:
            raise ValueError("retained comparison input changed")
        if name.startswith("ledger") and name.endswith(".jsonl"):
            for line in raw.splitlines():
                x=json.loads(line)
                key=x["market"],x["start"]+M
                if key in original:
                    raise ValueError("duplicate retained minute")
                original[key]=x
        elif name.startswith("minute_"):
            m=name.split("_")[1]
            for b in json.loads(raw):
                if (m,b[0]+M) in published:
                    raise ValueError("duplicate public bar")
                published[m,b[0]+M]=b
    rows=read(base/"minutes.json")
    checks=read(base/"later.json")
    summary=read(base/"summary.json")
    axis=list(range(summary["start"]+M,summary["stop"]+M,M))
    if (not axis or [r["end"] for r in rows]!=axis or [r["end"] for r in checks]!=axis
            or summary["minutes"]!=len(axis)
            or summary["cards"]!=sum(r["card"] is not None for r in rows)
            or summary["physical"]["total"]!=len(axis)*60 or summary["points"]!=
            summary["stop"]//(5*M)-summary["start"]//(5*M)
            or any(ledger["markets"][m]["minutes"]!=len(axis) for m in ("spot","perp"))):
        raise ValueError("natural time grid mismatch")
    if (snapshot["cards"][:2]!=[summary["cards"]]*2 or snapshot["start"]!=summary["start"]
            or snapshot["stop"]!=summary["stop"] or snapshot["seconds"][1]!=summary["physical"]["good"]
            or snapshot["decisions"]!=summary["decision_results"] or ledger["discrepancies"]
            or ledger["start"]!=summary["start"] or ledger["stop"]!=summary["stop"]):
        raise ValueError("rollup and independent observation disagree")
    counts={m:Counter() for m in ("spot","perp")}
    known=[]
    verified=0
    for row,late in zip(rows,checks,strict=True):
        c=row["card"]
        if not c:
            for x in counts.values():
                x["missing_card"]+=1
                x["missing_check"]+=1
            continue
        t=c["end"]
        if t!=late["end"] or t!=row["end"]:
            raise ValueError("unaligned card and later page")
        history=sorted(v for e,a,v in known if t-1440*M<=e<t and a<=t+15000)
        rank=(99*len(history)+99)//100
        threshold=history[rank-1] if len(history)>=1426 else None
        if (c["history"]!=len(history) or threshold!=
                (None if c["threshold"] is None else Decimal(c["threshold"]))):
            raise ValueError("prior-only 99th percentile mismatch")
        if threshold is not None:
            verified+=1
        p=c["markets"]["perp"]
        if p["side"] is not None:
            known.append((t,c["visible"],Decimal(p["net"]).copy_abs()))
        for m,x in counts.items():
            f=c["markets"][m]
            if f.get("count") is None:
                x["unknown_volume"]+=1
            elif f["count"]>=10000:
                x["peak"]+=1
                x["verified_peak"]+=int(f["grade"]=="verified")
            z=(late["checks"].get(m) or {}).get("proof") or {}
            if z.get("count") is None:
                x["missing_check"]+=1
                continue
            x["checks"]+=1
            x["tape"]+=z["count"]
            x["exchange"]+=z["expected"]
            x["different"]+=int(any(Decimal(v) for v in z["differences"]))
            x["minutes_count_diff_vs_ledger"]+=int(z["count"]!=original[m,t]["count"])
            x["minutes_count_diff_vs_public"]+=int(z["expected"]!=published[m,t][8])
    for m,x in counts.items():
        other=ledger["markets"][m]
        if x["checks"]==len(rows):
            x["vs_ledger_trade_count_delta"]=x["tape"]-other["stored"]
            x["vs_public_bar_count_delta"]=x["exchange"]-other["exchange"]
    if verified!=summary["comparable"] or counts["perp"]["peak"]!=summary["bands"]["peak"].get("minutes",0):
        raise ValueError("baseline or peak count mismatch")
    return dict(source=receipt["source_sha256"],dates=[summary["start"],summary["stop"]],
                independently_recomputed_thresholds=verified,latest=counts)


if __name__=="__main__":
    print(json.dumps(run(Path(sys.argv[1]),read(Path(sys.argv[2])),read(Path(sys.argv[3]))),indent=2))
