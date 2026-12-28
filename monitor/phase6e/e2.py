"""Descriptive 15-minute price/OI states. Only first-publication records, no E1 labels."""
import argparse
import csv
import io
from collections import Counter
from decimal import Decimal as D
from math import fsum
from statistics import median

from ..phase6d.daily import load
from ..phase6d.flow import events, recheck
from .base import M, DATA, DOC, date6, ensure, encoded, inputs, verify, pretty, table

PIN = "cfa6046d4734ee41eb93ecf870a56fad0948eefcdc6a6db95c18b9276c3a6d2c"
STATES = ("涨增","涨减","跌增","跌减")
OTHER = ("持平","缺价格","缺持仓","两项缺")
MARKETS = ("均同向","均逆向","分歧","有持平","未知")
RATES = ("正","负","零","未知")
H = (5,15,30,60)


def sign(x):
    return (x>0)-(x<0)


def amount(rows, j, index, cutoff):
    row = rows.get(j)
    if row and row[1] <= cutoff and row[1] < j+M and row[index][0]:
        return row[index]
    return None


def lag(rows, t, cutoff, index):
    window = [amount(rows,j,index,cutoff) for j in range(t-15*M,t+M,M)]
    price = None
    if all(window):
        price = D(window[-1][2])/D(window[0][2])-1
    net = sum(D(x[5]) for x in window[1:]) if all(window[1:]) else None
    return price, net


def valid(z, end, oi=True):
    if z is None:
        return None
    stamp,received,ready,value = z
    if not (end-120000 < stamp <= end and stamp-1000 <= received <= ready <= end+15000):
        return None
    v = D(value)
    if not v.is_finite() or (v <= 0 if oi else abs(v)>1):
        return None
    return v


def state(p,q):
    if p is None:
        return "两项缺" if q is None else "缺价格"
    if q is None:
        return "缺持仓"
    if p == 0 or q == 0:
        return "持平"
    return ("涨" if p>0 else "跌")+("增" if q>0 else "减")


def relation(net,side):
    if net is None or not side:
        return "未知"
    return ("同向" if sign(net)==side else "逆向") if net else "持平"


def describe(rows, event):
    t = event["end"]
    row = rows[t]
    p, flow = lag(rows,t,row[1],5)
    _, spot = lag(rows,t,row[1],6)
    x,y,r = row[7] if len(row)>7 else (None,None,None)
    a,b,rate = valid(x,t-15*M),valid(y,t),valid(r,t,False)
    oi = b/a-1 if a is not None and b is not None else None
    side = sign(p) if p is not None else None
    side_f,side_s = relation(flow,side),relation(spot,side)
    both = (side_f,side_s)
    joint = ("未知" if "未知" in both else "有持平" if "持平" in both else
             "分歧" if side_f!=side_s else "均"+side_f)
    return dict(t=t,day=date6(t-M),visible=row[1],status=event["status"],
                uncertain=event["uncertain"],state=state(p,oi),side=side,
                p_bp=float(p*10000) if p is not None else None,
                oi_pct=float(oi*100) if oi is not None else None,
                oi_seconds=(y[0]-x[0])/1000 if oi is not None else None,
                flow=str(flow) if flow is not None else None,spot=str(spot) if spot is not None else None,
                perp_relation=side_f,spot_relation=side_s,joint=joint,
                rate_bp=float(rate*10000) if rate is not None else None,
                rate=("正" if rate>0 else "负" if rate<0 else "零") if rate is not None else "未知")


def follow(rows,e):
    t = e["t"]
    values = {}
    for h in H:
        path = [rows.get(t+j*M) for j in range(2,h+3)]
        if any(not r or not r[5][0] for r in path):
            values[str(h)] = None
            continue
        raw = (float(path[-1][5][1])/float(path[0][5][1])-1)*10000
        values[str(h)] = dict(raw=raw, continuation=e["side"]*raw if e["side"] else None)
    return values


def summarize(items,h=60):
    scored = [(e["day"],e["outcome"][str(h)]) for e in items if e["outcome"][str(h)]
              and e["outcome"][str(h)]["continuation"] is not None]
    a = [r["continuation"] for d,r in scored]
    n = len(a)
    days = len({d for d,r in scored})
    return dict(total=len(items),n=n,days=days,positive=sum(v>0 for v in a),flat=sum(v==0 for v in a),
                mean=fsum(a)/n if n else None,median=median(a) if n else None,
                raw=fsum(r["raw"] for d,r in scored)/n if n else None,sparse=n<30 or days<10)


def study():
    inputs("E2_PROTOCOL.md", PIN)
    rows,books,_ = load()
    recheck(rows)
    origin = events(rows,books)
    # The 6D selector fixes its ledger before evaluating paths. No attached outcomes used.
    ledger = [describe(rows,e) for e in origin]
    for e in ledger:
        e["outcome"] = follow(rows,e)
    chosen = [e for e in ledger if e["status"]=="入选"]
    states = {}
    for name in STATES:
        g = [x for x in chosen if x["state"]==name]
        states[name] = dict(h={str(h):summarize(g,h) for h in H},
                            certain=summarize([x for x in g if not x["uncertain"]]),
                            joint={k:summarize([x for x in g if x["joint"]==k]) for k in MARKETS},
                            rate={k:summarize([x for x in g if x["rate"]==k]) for k in RATES})
    def coverage(group):
        span = [x["oi_seconds"] for x in group if x["oi_seconds"] is not None]
        return dict(total=len(group),counts={s:sum(x["state"]==s for x in group) for s in STATES+OTHER},
                    oi=len(span),span=[min(span),median(span),max(span)] if span else None,
                    unknown_clock=sum(x["uncertain"] for x in group),
                    classified=sum(x["state"] in STATES for x in group))
    return dict(protocol=PIN,all=coverage(ledger),chosen=coverage(chosen),
                selection=dict(Counter(x["status"] for x in ledger)),states=states),ledger


def export(ledger):
    f = io.StringIO(newline="")
    out = csv.writer(f)
    out.writerow(["开始_北京","公布_北京","筛选","前窗或冷却不明","价仓","15分价格_bp","持仓变化_pct",
                  "持仓取样间隔_秒","永续主动净额_USDT","现货主动净额_USDT","永续方向与价","现货方向与价",
                  "两市与价","费率_bp","费率符号",*[f"{h}分_{s}_bp" for h in H for s in ("涨跌","延续")]])
    for x in ledger:
        out.writerow([date6(x["t"]-M,"%F %T"),date6(x["visible"],"%F %T.%f")[:-3],
                      *[x[k] for k in ("status","uncertain","state","p_bp","oi_pct","oi_seconds","flow",
                                       "spot","perp_relation","spot_relation","joint","rate_bp","rate")],
                      *[(x["outcome"][str(h)] or {}).get(k) for h in H for k in ("raw","continuation")]])
    return f.getvalue().encode("utf-8-sig")


def render(a):
    def lines(label,x):
        p = f'{x["positive"]}/{x["n"]}' if x["n"] else "—"
        return [label,x["total"],x["n"],x["days"],p,x["flat"],pretty(x["raw"]),
                pretty(x["mean"]),pretty(x["median"]),"稀少" if x["sparse"] else "描述"]
    def detail(rows):
        return table(["分组","入选","可评","可评天数","延续/可评","持平","原涨跌","延续均值","延续中位","样本"],rows)
    s = a["states"]
    w = a["chosen"]
    allrows = a["all"]
    sections = ["# 6E-2　价格变化和增减仓是否能一起看",
        "仅描述北京时间 2026 年 12 月 15 至 25 日的 BTCUSDT 主动成交异常。增减仓代表全部未平仓合约存量变化，不知道账户身份或开平仓。持仓量与费率缺独立的最终提交证明，只用于事后描述。没有把 6E-1 的推进标签带入本项。",
        f'共 {allrows["total"]} 条异常，双端持仓量齐全 {allrows["oi"]} 条。先按事件顺序冷却 60 分钟后入选 {w["total"]} 条，持仓量齐全 {w["oi"]} 条，其中 {w["classified"]} 条能同时判断价格与存量方向。上下文只覆盖 20 到 25 日。两次持仓观测真实间隔的最小值、中位数和最大值为 {w["span"]} 秒。从 15 分钟前到当前收盘价计算价格方向，要求 16 根首封记录完整。价格与持仓观测可能相差接近两分钟。',
        table(["范围",*STATES,*OTHER],([name,*[v["counts"][k] for k in STATES+OTHER]]
             for name,v in (("全体",allrows),("冷却后",w)))),
        "## 一小时后的价格变化",
        "事件分钟结束后等 1 分钟起算，要求连续开盘价。原涨跌和延续均值、中位数均为 bp，1 bp 等于 0.01%。延续指相对之前 15 分钟价格方向的表现，跌后再跌计为正，持平不计延续。单格的 0 条表示没有可评价的观测。各组均不足以支持独立交易判断。",
        detail([lines(k,s[k]["h"]["60"]) for k in STATES]),
        "## 剔除前窗或冷却不确定的事件",
        detail([lines(k,s[k]["certain"]) for k in STATES]),
        "## 各观察期限",
        detail([lines(k+f" · {h} 分钟",s[k]["h"][str(h)]) for k in STATES for h in H]),
        "## 两市主动成交和价格方向",
        "两市分别合计此前 15 个分钟含当分钟的主动买额减主动卖额。均同向、均逆向以永续价格变化为基准。任一缺失归未知。不能用单分钟的净额符号代替整段。",
        detail([lines(k+" · "+v,s[k]["joint"][v]) for k in STATES for v in MARKETS]),
        "## 同期资金费率",
        detail([lines(k+" · "+v,s[k]["rate"][v]) for k in STATES for v in RATES]),
        "同一批事件在不同分组下重复展示。样本来自发生过异常的分钟，不能代表普通行情。低于 30 个可评或 10 个可评日标为稀少。没有筛选最优组合，未作因果或收益推断。尚无证据表明加入持仓量会优于单独观察价格。",
        "[研究协议](E2_PROTOCOL.md) · [逐次明细](../../../runtime/phase6e_20261226/e2.csv) · [逐次 JSON](../../../runtime/phase6e_20261226/e2.json) · [完整汇总](E2.json)"]
    return "\n\n".join(sections)+"\n"


def files(a,b):
    return {DOC/"E2.md":render(a).encode(), DOC/"E2.json":encoded(a),
            DATA/"e2.csv":export(b), DATA/"e2.json":encoded(b)}


def main():
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    verify(files(*study()),p.parse_args().record)
    print("E2 offline reproduction OK")


if __name__ == "__main__":
    main()
