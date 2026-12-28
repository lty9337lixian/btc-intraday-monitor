"""Verify a saved report offline. No server, exchange, account or network access."""
from decimal import localcontext
from fractions import Fraction
import json
from collections import Counter
from html.parser import HTMLParser
from tempfile import TemporaryDirectory
from pathlib import Path

from .audit import audit, anchors, BEGIN, END, SEEN, SOURCES, DATA, HERE, M, MARKETS, check
from monitor.cohort_review import publish


class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.events=0

    def handle_starttag(self,tag,attrs):
        check(tag not in ("script","iframe","img","object","link","form") and
              not any(k.startswith("on") or k in ("src","href") for k,_ in attrs),
              "unexpected content in local page")
        if tag=="article":
            self.events+=1


def check_prices(row,label,h,cards):
    t=row["end"]
    a=cards[t+2*M]
    b=cards[t+(h+2)*M]
    check(row["event_sha256"]==cards[t]["sha256"] and row["visible"]==cards[t]["visible"] and
          row["result"]==cards[t]["result"] and label["source"]==[a["sha256"],b["sha256"]] and
          label["published"]==max(a["visible"],b["visible"]) and
          Fraction(label["base"])==Fraction(a["markets"]["perp"]["open"]) and
          Fraction(label["last"])==Fraction(b["markets"]["perp"]["open"]),"original price sources")


def check_events(events,cards):
    rows=events["events"]
    check(sum(events["statuses"].values())==events["minutes"]==(END-BEGIN)//M and
          len(rows)==sum(events["statuses"].get(k,0) for k in ("buy","sell")) and
          [r["end"] for r in rows]==sorted(set(r["end"] for r in rows)),
          "event grid")
    count=0
    for h in (5,15,60):
        labels=Counter()
        group=events["chronological"][str(h)]
        chosen=[]
        for r in rows:
            t=r["end"]
            if r["visible"]<t+M and (not chosen or t>=chosen[-1]+h*M):
                chosen.append(t)
            y=r["outcomes"][str(h)]
            check(y["end"]==t and y["due"]==t+(h+2)*M+15_000,"endpoint time")
            if y["state"]!="scorable":
                check(not set(y)&{"price_bp","directional_bp","base","last","relation"},"unpublished price")
                continue
            check(t+M==y["start_open_at"] and y["end_open_at"]==t+(h+1)*M
                  and y["due"]<=y["published"]<=SEEN,"price clock")
            check_prices(r,y,h,cards)
            a,b=Fraction(y["base"]),Fraction(y["last"])
            change=(b-a)*10_000/a
            signed=change if r["result"]=="buy" else -change
            label="same" if signed>0 else "opposite" if signed<0 else "flat"
            check(y["relation"]==label and abs(change-Fraction(y["price_bp"]))<Fraction(1,10**65)
                  and abs(signed-Fraction(y["directional_bp"]))<Fraction(1,10**65),"price recomputation")
            labels[label]+=1
            count+=1
        total=events["raw"]["all"][str(h)]
        check(all(total[k]==labels[k] for k in ("same","opposite","flat")) and
              total["scorable"]==sum(labels.values()) and total["total"]==len(rows) and
              chosen==group["accepted"] and group["overlapping_previous"]==0 and
              group["withheld"]+group["late"]+len(chosen)==len(rows),"observation denominator")
    return count


def verify():
    target=HERE/"results"
    def read(name):
        return json.loads((target/name).read_bytes())
    pins=anchors()
    sources=[(DATA/n,pins[n]) for n in SOURCES]
    with localcontext() as ctx:
        ctx.prec=90
        report=audit()
    check(report==json.loads((HERE/"evidence.json").read_bytes()),"local evidence mismatch")
    with TemporaryDirectory() as tmp:
        dest=Path(tmp)/"new"
        result=publish(sources,BEGIN,END,SEEN,dest,locked=read("members.json"))
        check(result==read("manifest.json"),"manifest mismatch")
        for name in [*result["files"],"manifest.json"]:
            check((dest/name).read_bytes()==(target/name).read_bytes(),"output mismatch")
    q=read("quality.json")
    e=read("events.json")
    full=report["full"]
    check(q["availability"]==full["availability"] and
          q["combined"]["both_on_time"]==full["on_time"] and
          q["combined"]["physical"]["good"]==full["valid"] and
          e["statuses"]==full["results"] and e["eligible"]==report["history"]["eligible"] and
          q["combined"]["comparable"]==report["history"]["with_threshold"],
          "cross-check mismatch")
    from monitor.cohort_review import authenticated
    cards={}
    for path,pin in sources:
        for row in authenticated(path,pin):
            if row["kind"] in ("minute","endpoint") and row["card"]:
                cards[row["end"]]=row["card"]
    score_count=check_events(e,cards)
    parser=Page()
    parser.feed((target/"review.html").read_text())
    parser.close()
    check(parser.events==len(e["events"]),"event detail count")
    return dict(segments=len(SOURCES),minutes=e["minutes"],events=len(e["events"]),
                scored=score_count,html_events=parser.events,identical_files=1+len(result["files"]),
                five_fields={m:report["checks"][m]["totals"].get("five_against_fresh",0) for m in MARKETS})


if __name__=="__main__":
    print(json.dumps(verify(),ensure_ascii=False))
