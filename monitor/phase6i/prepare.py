"""Build the decision grid first. No outcomes are read by selection."""
from .base import DOC,DATA,encoded,ensure,deliver
from . import sampling as s,inputs


def build(record=False):
    rows=[]
    trace={}
    for d,raw,proof,bars,info in inputs.checked():
        selected,stats=s.one(d,raw,proof,bars)
        trace[str(d)]=dict(**stats,reasons=s.splits(selected))
        print(d,stats["trades"],trace[str(d)]["reasons"]["chosen"],flush=True)
        rows.extend(selected)
    ensure(len(rows)==69120 and sum(i["trades"] for i in trace.values())==47409784
           and sum(i["id_jumps"] for i in trace.values())==4912,"wrong input scope")
    result=s.table(rows)
    deliver({DATA/"decisions.csv":result,DOC/"I1_counts.json":encoded(trace)},record)


if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    build(p.parse_args().record)
