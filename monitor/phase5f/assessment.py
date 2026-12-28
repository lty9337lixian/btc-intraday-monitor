"""Summarise a sealed observation trial and its public calendar. Never open a journal."""
from collections import Counter
from datetime import datetime
import argparse
import json
from . import acceptance, cold, release, trial
from .planning import BJ
from .wire import digest, encode, ensure, LINE


def time_at(t):
    return datetime.fromtimestamp(t/1000,BJ).isoformat(timespec="milliseconds")


def window(item,binding):
    rows=item["rows"]
    action=item["action"]
    result=trial.validate_window(rows,binding,full=action in ("before","after"))
    first,last=result["first"],result["last"]
    # The three-card lookback can include older cards. Attribute only the
    # ones that became visible within the actual sampled interval.
    cards={t:v-t-15000 for row in rows for t,v,g in row["cards"] if first<v<=last}
    ages={m:[max(row["ms"]-row["lanes"][m][1] for row in rows),
             max(row["ms"]-row["lanes"][m][2] for row in rows)] for m in ("spot","perp")}
    return dict(step=action,first=time_at(first),last=time_at(last),duration_ms=last-first,
                samples=len(rows),valid_min=result["min_valid"],queue_max=result["max_queue"],
                free_min_bytes=result["min_free"],load_max=result["max_load"],
                available_kib_min=min(r["available_kib"] for r in rows),
                max_rtt_ms=max(r["rtt"] for r in rows),receive_ready_age_max_ms=ages,
                archive_states=sorted(set(r["archive"] for r in rows)),
                pending_samples=sum(r["pending"]>0 for r in rows),
                reconciled_samples=sum(r["jump_equal"]>0 for r in rows),
                cards=len(cards),max_extra_ms=max(cards.values(),default=None),
                due_unobserved=trial.overdue_cards(first,last,cards),
                per_card_ms=[[time_at(t),cards[t]] for t in sorted(cards)])


def calendar_summary(archive,expected):
    info=archive.status()
    ensure(info.get("coverage")==expected and info["asof"]==expected["source_at"]
           and info["source_digest"]==expected["source_digest"],"wrong calendar")
    summary={k:info[k] for k in ("latest","days","slots","cards","events","missing")}
    anomalies=Counter()
    cutoff=expected["source_at"]
    latest=archive.review(info["latest"],at=cutoff)
    days=latest["calendar"]
    ensure(len(days)==info["days"] and max(days)==info["latest"],"calendar length mismatch")
    totals=Counter()
    for day in days:
        page=latest if day==info["latest"] else archive.review(day,at=cutoff)
        ensure(page.get("coverage")==expected and page["asof"]==expected["source_at"]
               and page["mode"]=="first" and page["day"]==day and page["calendar"]==days
               and page["first_cutoff"]==cutoff,"calendar advanced")
        ensure(page["due"]==page["slots"] and page["shown"]==sum(page["statuses"].values())
               and 0<=page["shown"]<=page["slots"] and len(page["events"])==
               sum(page["statuses"].get(s,0) for s in ("buy","sell")),"invalid day counts")
        totals.update(dict(slots=page["slots"],cards=page["shown"],events=len(page["events"]),
                           missing=page["slots"]-page["shown"]))
        anomalies.update(row["type"] for row in page["timing"])
        if day in ("2026-12-25",info["latest"]):
            summary[day]=dict(shown=page["shown"],due=page["due"],statuses=page["statuses"],
                              reasons=page["reasons"],book_seconds=page["book"]["seconds"],
                              book_full=page["book"]["full"],joint=page["book"]["joint"],
                              events=[time_at(r["end"]-60000) for r in page["events"]])
    ensure(all(info[k]==totals[k] for k in ("slots","cards","events","missing")),"calendar counts")
    ensure(archive.status()==info,"calendar advanced")
    summary["isolated_times"]=dict(anomalies)
    return summary


def report(store,slot,seal,archive):
    folder=store.root/"trial"
    selection=acceptance.document(folder/f"{slot}.accepted",10000)
    ensure(digest(encode(selection))==seal,"untrusted trial digest")
    acceptance.check_prior(folder,slot)
    cuts=[]
    for w in selection["windows"]:
        event=acceptance.document(folder/(w["receipt"]+".json"),LINE)
        ensure(digest(encode(event))==w["receipt"],"altered observation")
        cuts.append(dict(gap_ms=w["gap_ms"],**window(event,selection["binding"]),
                         transfer=event["result"]))
    key,raw=selection["db"],selection["raw"]
    proof=release.verify_restored(store,"db",key,raw,selection["report"])
    calendar=calendar_summary(archive,proof)
    recovered=acceptance.document(release.folder_for(store,key,raw)/"recovery.json",LINE)
    ensure(digest(encode(recovered))==selection["report"],"changed report")
    _,doc=store.history("db",key)
    _,depth=store.history("raw",raw)
    return dict(accepted=seal,slot=slot,windows=cuts,restored=recovered,calendar=calendar,
                unregistered=depth["unregistered"],sealed_bytes=sum(n for _,n,_ in depth["rows"]),
                max_snapshot_bytes=max(e["size"] for e in doc["entries"]),
                database_sizes={e["name"]:e["size"] for e in doc["entries"]},
                p99_tested=False,complete_capture=None)


def main():
    from ..phase6c.facts import Archive
    p=argparse.ArgumentParser(allow_abbrev=False,description=__doc__)
    p.add_argument("--slot",type=int,required=True)
    p.add_argument("--seal",required=True)
    a=p.parse_args()
    print(json.dumps(report(cold.Store(readonly=True),a.slot,a.seal,Archive()),indent=2,ensure_ascii=False))


if __name__=="__main__":
    main()
