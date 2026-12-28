"""Deterministic E3 simulation. Never creates or reads a future-observation journal."""
import argparse
import csv
import io
import json
from ..phase6d.daily import load, DATA as OLD
from .base import DATA,DOC,FIRST,STOP,M,DAY6,date6,ensure,inputs,encoded,verify,table,pretty
from .forward import PIN, Stream, public, digest, RULES, HORIZONS, RV


def step(s,card,at):
    ensure(s.source=="replay","simulation only")
    f = s.plan(card,at)
    witness = dict(source="replay",t=s.t,at=at,decision=digest(f))
    s.accept(f,witness)
    return f,witness


def replay_card(rows,t):
    row = rows.get(t)
    if row is None:
        return None,t+M
    # A later release must not be mislabeled a missing card, or silently backdated.
    ensure(row[1]<t+M, "late publication outside the pinned replay contract")
    return public(row),row[1]


def exercise():
    inputs("E3_PROTOCOL.md",PIN)
    rows,_,_ = load()
    s = Stream(FIRST-DAY6+M,FIRST,STOP,"replay",PIN)
    records = io.BytesIO()
    while s.t <= STOP+62*M:
        t = s.t
        f,ack = step(s,*replay_card(rows,t))
        records.write(encoded([f,ack]))
    ref = json.loads((OLD/"history.json").read_bytes())["local"]
    ensure(ref["threshold"]==RV,"changed high volatility label")
    chosen = [x for x in s.events if x["action"]=="sent"]
    ensure(len(chosen)==len(ref["events"]),"different schedule size")
    for old,new in zip(ref["events"],chosen):
        ensure(all(new[k]==old[k] for k in ("t","rule","side")),"different selection")
        y = new["outcomes"]["60"]
        if old["rv"] is None:
            ensure(y["status"]=="missing","changed missing result")
        else:
            ensure((old["rv"],old["direction"],old["high"])==
                   (y["rv"],y["signed"],y["high"]),"different path")
    totals = s.summary()
    ensure(totals["complete"] and not s.pending and
           sum(d["eligible"] for d in totals["days"].values())==ref["summary"]["eligible"],
           "different availability")
    return totals,s.events,records.getvalue()


def export(log):
    f = io.StringIO(newline="")
    w = csv.writer(f)
    w.writerow(["来源","开始_北京","规则","处理","当分钟方向","模拟见证摘要",
                *[f"{h}分_{k}" for h in HORIZONS for k in ("状态","顺向_bp","波动_bp","模拟可评时刻")],
                "一小时高波动"])
    for x in log:
        row = ["历史演练",date6(x["t"]-M,"%F %T"),x["rule"],x["action"],x["side"],x["proof"]]
        for h in HORIZONS:
            z = x["outcomes"][str(h)]
            row.extend([z["status"],z.get("signed"),z.get("rv"),
                        date6(z["asof"],"%F %T.%f")[:-3] if "asof" in z else ""])
        w.writerow([*row,x["outcomes"]["60"].get("high")])
    return f.getvalue().encode("utf-8-sig")


def render(z):
    rows = []
    for k,label in zip(RULES,("主动成交","仅看价格")):
        r = z["rules"][k]
        for h in map(str,HORIZONS):
            g = r["limits"][h]
            rows.append([label,h,r["candidates"],g["total"],g["scored"],g["pending"],
                         g["missing"],g["positive"],pretty(g["mean"]),g["hits"] if h=="60" else "—"])
    byday = [[d,q["slots"],q["usable"],q["eligible"],
              *[f'{q[k]["total"]} / {q[k]["scored"]} / {q[k]["hits"]}' for k in RULES]]
             for d,q in z["days"].items()]
    return f"""# 6E-3　逐分钟决定与事后核对

**仅为首封历史演练。真实前瞻认证数为 0。** 没有启动常驻进程、接入线上数据或发送提醒。下表用 6D 已见过的同一批首封记录检查实现是否一致，不作为新证据。

## 如何核对

每分钟先按之前可用的记录计算阈值，固定空白、无触发、冷却、超额、入选等决定。之后沿记录时钟走到结果实际可评的分钟。两个规则分别每日最多 3 次，最短间隔 60 分钟。每个过阈时点都保留后续路径，主表仅统计各自按时序入选的事件。按事件结束后一分钟开盘开始，以各自方向计顺向变动，单位 bp。价格规则的顺向指沿当分钟价格方向。高波动口径只用于一小时。

{table(["规则","分钟","所有触发","入选","可评","待评","缺价","顺向","顺向均值","高波动"],rows)}

逐次比对上一阶段 6D 同等次数限制的两规则入选时刻、规则、方向、缺价、波动和顺向变化。全部一致。没有把 6E-1 的弱推进或 6E-2 的价仓分组带入规则。高波动命中和方向正确是两个不同统计量。

## 逐日结果

两条规则的最后两列按入选、可评、随后高波动的顺序显示。缺口和等待都不算低波动。

{table(["北京日","时间槽","有效","有门槛","主动成交","仅看价格"],byday)}

[全量事件 CSV](../../../runtime/phase6e_20261226/e3.csv) · [逐时点决定与模拟回读](../../../runtime/phase6e_20261226/replay.jsonl) · [核对结果](../../../runtime/phase6e_20261226/e3.json) · [逐日统计](E3.json) · [预先约定](E3_PROTOCOL.md)
"""


def files(z,log,receipts):
    return {DOC/"E3.md":render(z).encode(),DOC/"E3.json":encoded(z),
            DATA/"replay.jsonl":receipts,DATA/"e3.json":encoded(log),DATA/"e3.csv":export(log)}


def main():
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    args = p.parse_args()
    verify(files(*exercise()),args.record)
    print("E3 closed replay OK · forward certification 0")


if __name__=="__main__":
    main()
