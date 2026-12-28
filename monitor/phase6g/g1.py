"""Verify and replay the two disjoint resolutions. No network or database connections."""
import argparse
from .base import DATA,DOC,ensure,encoded,check,locked,sha256
from .capture import guard
from .fine import results
from .sources import source_index,days
from .crossday import one,summary
from ..phase6f.f2 import csv_bytes


def run(record=False):
    guard()
    manifest = source_index()
    check(DOC/"G1_inputs.sha256",manifest,record)
    fine,short = results()
    check(DATA/"fine.csv",csv_bytes(fine),record)
    rows,notes = [],{}
    for d,path in days():
        batch,info = one(d,path)
        rows.extend(batch)
        notes[str(d)] = info
    wide = dict(summary(rows),inputs=notes)
    ensure(len(rows)==5040 and sum(wide["reasons"].values())==5040,"incomplete days")
    ensure(source_index()==manifest,"input changed during computation")
    check(DATA/"wide.csv",csv_bytes(rows),record)
    check(DATA/"wide.json",encoded(wide),record)
    report = dict(version="6G-1",manifest=sha256(manifest).hexdigest(),fine=short,
                  wide={k:v for k,v in wide.items() if k not in ("days","inputs")})
    check(DOC/"G1.json",encoded(report),record)
    return report


if __name__=="__main__":
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    print(encoded(run(p.parse_args().record)).decode(),end="")
