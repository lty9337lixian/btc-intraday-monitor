"""Daily Mac pull. Closed local views only, no writes to any collector file."""
import argparse
from datetime import datetime,timezone,timedelta
import json
import os
from pathlib import Path
import plistlib
import sys
import tempfile
from .wire import ensure, encode, digest, HEX
from .cold import Store, ROOT, BASE, raw, timestamp, fresh, private, read_file
from .db import database_run, latest, most_recent
from . import secondary
from ..offline_archive import database
from contextlib import closing

DAY=86400000
ZONE=timezone(timedelta(hours=8))
LABEL="local.btc-intraday.retention-v1"
WINDOW=90*60000
HOUR=3600000


def cycle(t):
    return (t+8*HOUR-WINDOW)//DAY


def plan():
    """One non-root process on login and every hour while logged in. No other service."""
    runner=ROOT/".venv/bin/python"
    args=[str(runner),"-I","-B","-c",
          "import runpy,sys;sys.path.insert(0,"+repr(str(ROOT))+
          ");runpy.run_module('monitor.phase5f.daily',run_name='__main__')","--auto"]
    return dict(Label=LABEL,ProgramArguments=args,WorkingDirectory=str(ROOT),RunAtLoad=True,
                StartInterval=3600,ProcessType="Background",Nice=12,LowPriorityIO=True,
                StandardOutPath="/dev/null",StandardErrorPath="/dev/null")


def event(store,state,**kw):
    entry=dict(state=state,local_ms=timestamp(),**kw)
    b=encode(entry)
    folder=private(store.root/"jobs")
    with store.lock("jobs"):
        n=1+max((int(p.name.split("-",1)[0]) for p in folder.glob("*.json")),default=0)
        fresh(folder/f"{n:012d}-{digest(b)}.json",b)
    print(json.dumps(entry,ensure_ascii=False),flush=True)


def status(store):
    rows=[]
    for name in ("db","pair","raw","continuation"):
        key,last=store.history(name)
        if last:
            rows.append(dict(kind=name,at=last["at"],anchor=key,scope=last["proof"]))
    jobs=sorted(store.area(store.root/"jobs").glob("*.json"))
    last=None
    for p in jobs[-8:]:
        b=read_file(p,1048576)
        ensure(p.stem.split("-",1)[1]==digest(b),"invalid job record")
        last=json.loads(b)
    return dict(last=last,backups=rows)


def describe(store):
    """只说明最后一次已记账的结果，不从磁盘总余量推测采集上限。"""
    report=status(store)
    at=lambda t:datetime.fromtimestamp(t/1000,ZONE).strftime("%Y-%m-%d %H:%M:%S")
    if not report["backups"] and not report["last"]:return "本机还没有正式归档记录。"
    lines=["本机留存回执（北京时间）。未连接小妮，文件内容需另做还原校验。"]
    last=report["last"]
    if last:
        message={"partial":"部分完成，逐笔新快照暂缓","completed":"本轮已完成",
                 "deferred":"本轮未完成，将在下次触发时重试","failed":"有分项失败",
                 "started":"有开始记录，尚未见结束记录"}.get(last["state"],"尚未见完成记录")
        lines.append(at(last["local_ms"])+"  "+message)
        if last.get("latest"):lines.append("复盘日历截至 "+last["latest"])
    for row in report["backups"]:
        label={"db":"三库","pair":"双库（不含逐笔）","raw":"原盘口","continuation":"独立接续段"}[row["kind"]]
        lines.append(at(row["at"])+"  "+label+"  "+row["anchor"])
        if row["kind"]=="raw":
            _,doc=store.history("raw",row["anchor"])
            n=sum(r[1] for r in doc["rows"])
            extra=sum(r[1] for r in doc["unregistered"])
            lines.append(f"已封口 {len(doc['rows']):,} 段，占 {n/2**30:.3f} GiB。"
                         f"另有 {len(doc['unregistered'])} 份未登记文件，未算入备份。")
            lines.append(f"该次清点的原盘口约 {(n+extra)/2**30:.3f} / 8 GiB。"
                         "复制到本机不释放服务器配额。")
    return "\n".join(lines)


def publish_and_list(folder,stamp):
    from ..phase6c import publish
    with closing(database(folder/"record.sqlite")) as db:
        rows=db.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall()
    return publish(folder,stamp),rows


def ensure_registry(rows,raw_doc):
    mapping={k:(n,h) for k,n,h in raw_doc["rows"]}
    ensure(rows and all(mapping.get(k)==(n,h) for k,n,h in rows),
           "sealed depth does not cover the database catalogue")


def checked_daily(store,prior,doc,key,reg,consumer):
    """Called under daily lock. The regular CLI never silently publishes a subset."""
    def checked(folder,stamp):
        ensure(reg is not None and stamp==doc["at"],"missing publication receipts")
        with closing(database(folder/"record.sqlite")) as c:
            rows=c.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall()
        ensure_registry(rows,reg)
        return consumer(folder,stamp)
    if store.root!=BASE:
        return latest(store,checked)
    from .recover import _locked
    from .release import folder_for, saved_report
    from .cold import hashfile
    from .wire import exact
    from ..phase6c import publish
    ensure(consumer is publish_and_list and reg is not None,"incomplete automatic source")
    kind=doc["kind"]
    target=folder_for(store,prior,key)
    if not os.path.lexists(target):
        _locked(store,prior,key,persist=True,kind=kind)
    with store.lock("db"),store.lock("raw"):
        ensure(most_recent(store)[0]==prior and store.history("raw")[0]==key,"source changed")
        report=saved_report(store,prior,key)
        record=doc["entries"][1]
        ensure(exact(target/"record.sqlite").st_size==record["size"] and
               hashfile(target/"record.sqlite")==record["sha256"],"bad restored catalogue")
        with closing(database(target/"record.sqlite")) as c:
            rows=c.execute("SELECT name,length,sha256 FROM files ORDER BY name").fetchall()
        ensure_registry(rows,reg)
        brief=publish(target,doc["at"],selection=(kind,prior,key,report))
        return dict(anchor=prior,result=(brief,rows))


def recheck_bytes(store,doc):
    ensure(doc["proof"]=="sealed_bytes_only","wrong object proof")
    if doc["kind"]=="raw":
        for name,n,h in doc["rows"]:store.get(h,n)
    else:
        ensure(doc["kind"]=="continuation","unknown object receipt")
        for row in doc["rows"]:
            info=secondary.decode_seal(row[0],store.get(row[1],row[2]))
            ensure(row[3:]==[info["name"],info["sha256"],info["length"]],"bad continuation index")
            store.get(row[4],row[5])


def completed(store,slot):
    files=list(private(store.root/"complete").glob(f"{slot}-*.json"))
    if not files:return None
    ensure(len(files)==1,"ambiguous cycle")
    b=read_file(files[0],32768)
    obj=json.loads(b)
    ensure(files[0].name==f"{slot}-{digest(b)}.json" and obj["slot"]==slot and
           obj["proof"]=="sqlite_plus_registered_bytes","damaged cycle receipt")
    for name in ("db","raw","continuation"):
        key=obj[name]
        if name=="continuation" and key is None:
            ensure(obj["extra_state"]=="not_installed","missing continuation receipt")
            continue
        ensure(type(key) is str and HEX.fullmatch(key),"bad receipt reference")
        _,doc=store.history(name,key)
        ensure(doc and doc["at"]>0,"empty receipt")
        if name=="db":
            ensure(doc["at"]==obj["source_at"] and cycle(doc["at"])==slot,"wrong day")
    return obj


def partial(store,slot):
    files=list(private(store.root/"partial").glob(f"{slot}-*.json"))
    ensure(len(files)==1,"ambiguous partial receipt")
    b=read_file(files[0],32768)
    item=json.loads(b)
    ensure(files[0].name==f"{slot}-{digest(b)}.json" and item["slot"]==slot
           and item["proof"]=="two_databases_and_registered_bytes" and
           item["deferred"]=="trades.sqlite","invalid partial receipt")
    for channel in ("pair","raw","continuation"):
        if channel=="continuation" and item[channel] is None:
            ensure(item["extra_state"]=="not_installed","missing receipt")
            continue
        ensure(type(item[channel]) is str and HEX.fullmatch(item[channel]),"missing receipt")
        _,saved=store.history(channel,item[channel])
        if channel=="pair":
            ensure(saved["at"]==item["source_at"] and cycle(saved["at"])==slot,"wrong pair slot")
    return dict(item,state="partial")


def run(store,now,consumer=publish_and_list):
    with store.lock("daily"):
        slot=cycle(now)
        if completed(store,slot):
            return {"state":"already_done","slot":slot}
        if list(private(store.root/"partial").glob(f"{slot}-*.json")):
            # A writer-quota deferral is recorded as PARTIAL only, never counted as full.
            # Recheck its bound receipts. Next day's cycle checks capacity again.
            return partial(store,slot)
        event(store,"started",slot=slot)
        errors=[]
        def failed(part,exc):
            errors.append(exc)
            event(store,"failed",slot=slot,part=part,category=type(exc).__name__)

        # One network operation at a time. A broken channel never suppresses another.
        data=doc=reg=tail=None
        try:
            prior,doc=most_recent(store)
            if not doc or cycle(doc["at"])<slot:
                outcome=database_run(store)
                event(store,"db_recovered",slot=slot,**outcome)
                prior,doc=store.history(outcome.get("kind","db"),outcome["anchor"])
            ensure(cycle(doc["at"])==slot,"local date regression")
        except Exception as exc:
            doc=None
            failed("db",exc)

        try:
            key,reg=store.history("raw")
            needed=doc["entries"][1]["stop"] if doc and "entries" in doc else (doc or {}).get("at",0)
            if not reg or cycle(reg["at"])<slot or reg["at"]<needed:
                first=raw(store)
                key,reg=store.history("raw",first["anchor"])
                event(store,"sealed_bytes_saved",slot=slot,**first)
            else:
                recheck_bytes(store,reg)
            ensure(reg["at"]>=needed and cycle(reg["at"])>=slot,"old raw inventory")
        except Exception as exc:
            reg=None
            failed("raw",exc)

        try:
            h,prev=store.history("continuation")
            if prev and cycle(prev["at"])==slot:
                recheck_bytes(store,prev)
                tail=dict(anchor=h,unregistered=len(prev["unregistered"]))
            else:
                tail=secondary.pull(store)
                event(store,"continuation_checked",slot=slot,detail=tail)
        except Exception as exc:
            failed("continuation",exc)

        if doc:
            try:
                data=checked_daily(store,prior,doc,key if reg else None,reg,consumer)
                brief,rows=data["result"]
                ensure(prior==data["anchor"] and brief["asof"]==doc["at"],
                       "database generation changed")
                event(store,"review_published",slot=slot,db=data["anchor"],latest=brief["latest"],
                      cards=brief["cards"],missing=brief["missing"],added=brief["added"])
            except Exception as exc:
                data=None
                failed("review",exc)
        if data and reg:
            try:
                ensure_registry(rows,reg)
            except Exception as exc:
                failed("registry",exc)
        if errors:raise errors[0]
        report=dict(slot=slot,db=data["anchor"],raw=key,continuation=tail.get("anchor"),
                    source_at=brief["asof"],latest=brief["latest"],sealed=len(reg["rows"]),
                    unregistered=len(reg["unregistered"]),extra_state=tail.get("state","bytes_only"),
                    extra_unregistered=tail.get("unregistered"),proof="sqlite_plus_registered_bytes")
        if doc["kind"]=="pair":
            report.update(proof="two_databases_and_registered_bytes",deferred="trades.sqlite",
                          pair=report.pop("db"))
            note=encode(report)
            fresh(private(store.root/"partial")/f"{slot}-{digest(note)}.json",note)
            event(store,"partial",**report)
            return dict(report,state="partial")
        raw_report=encode(report)
        fresh(private(store.root/"complete")/f"{slot}-{digest(raw_report)}.json",raw_report)
        completed(store,slot)
        event(store,"completed",**report)
        return dict(report,state="completed")


def main():
    os.umask(0o077)
    p=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    options=p.add_mutually_exclusive_group(required=True)
    for arg in ("auto","status","summary","plist","restore-review"):
        options.add_argument("--"+arg,action="store_true")
    args=p.parse_args()
    if args.plist:
        sys.stdout.buffer.write(plistlib.dumps(plan()))
        return 0
    store=Store(readonly=args.status or args.summary)
    if args.summary:
        print(describe(store))
        return 0
    if args.status:
        print(json.dumps(status(store),indent=2,ensure_ascii=False))
        return 0
    try:
        if args.restore_review:
            with store.lock("daily"):
                prior,doc=most_recent(store)
                key,reg=store.history("raw")
                ensure(doc and reg,"need both database and raw archives")
                result=checked_daily(store,prior,doc,key,reg,publish_and_list)
                print(json.dumps(result["result"][0],ensure_ascii=False))
        else:
            outcome=run(store,timestamp())
            if outcome["state"]=="partial":
                print("本轮只保留两库和封口盘口，逐笔库接近配额，未做新快照。")
                return 75
            if outcome["state"]=="already_done":print("本轮已完成，不重复传输。")
    except BlockingIOError:
        print("本机归档任务正忙，本轮暂缓。")
        return 75
    except Exception as exc:
        # Do not log connection metadata or raw errors. No success marker on failure.
        event(store,"deferred",category=type(exc).__name__)
        return 1
    return 0


if __name__=="__main__":
    raise SystemExit(main())
