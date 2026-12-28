"""Offline report on market response to exceptional flow."""
import argparse
import csv
import io

from .base import DATA, DOC, M, encoded, verify, pretty, table, date6
from .impact import study, HORIZONS

LABELS = dict(weak="弱", middle="中", strong="强", missing="缺资料")
NAMES = {"group":LABELS, "side":{"1":"净买","-1":"净卖"},
         "amount":{"0":"金额低档","1":"金额中档","2":"金额高档"},
         "pre":{"0":"事前波动低档","1":"事前波动中档","2":"事前波动高档"},
         "response":{"opposed":"当分钟逆向","aligned":"当分钟顺向","flat":"当分钟持平"},
         "ramp":{"fading":"净额增、推进减","rest":"净额增、其他反应",
                 "other":"未连续放大","missing":"缺少三分钟"}}


def csv_bytes(log):
    buf = io.StringIO(newline="")
    out = csv.writer(buf)
    out.writerow(["北京分钟开始","公布时刻","主动方向","净额绝对值_USDT","事前波动_bp",
                  "推进_bp","每千万推进_bp","相对推进","当分钟价格反应","分层","三分钟形态",
                  *[f"{h}m_{name}_bp" for h in HORIZONS for name in ("顺向","波动")]])
    for e in log:
        out.writerow([date6(e["t"]-M,"%F %T"),date6(e["visible"],"%F %T.%f")[:-3],
                      NAMES["side"][str(e["side"])],e["amount"],e["pre"],e["push"],
                      e["per10m"],LABELS[e["group"]],NAMES["response"][e["response"]],e.get("layer"),NAMES["ramp"][e["ramp"]],
                      *[(e["result"][str(h)] or {}).get(k) for h in HORIZONS for k in ("signed","rv")]])
    return buf.getvalue().encode("utf-8-sig")


def profile(groups):
    data = []
    for axis, labels in NAMES.items():
        for key, name in labels.items():
            x = groups[axis][key]
            y = x["60"]
            data.append([name,x["n"],y["n"],pretty(x["push"]),pretty(x["per10m"]),
                         pretty(y["mean"]),pretty(y["median"]),pretty(y["rv"])])
    return table(["分组","入选","可评","当时推进中位","每千万推进中位","后续均值","后续中位","平均波动"],data)


def render(a):
    z = a["combined"]
    m = a["calibration"]
    ci = " 至 ".join(map(pretty,a["ci"])) if a["ci"] else "未估计"
    parts = []
    for label, bundle in zip(["2024.09 至 2025.08","2025.09 至 2026.08","两年"],
                             [*a["annual"],dict(groups=a["groups"],paired=z)]):
        p = bundle["paired"]
        q = p["60"]
        g = bundle["groups"]["group"]
        parts.append([label,g["weak"]["n"]-p["n"],g["strong"]["n"]-p["n"],p["n"],q["n"],f'{q["coverage"]:.2%}' if q["coverage"] is not None else "—",
                      pretty(q["weak"]),pretty(q["strong"]),pretty(q["mean"]),pretty(q["median"])])
    balance = []
    for name in ("weak","strong"):
        for title,x in [("配对前",a["groups"]["group"][name]), ("配对后",z[name])]:
            balance.append([title+LABELS[name],x["n"],pretty(x["amount"]/1e6),pretty(x["pre"]),
                            pretty(x["push"])])
    conclusion = "值得独立复验" if a["keep"] else "未达到预定研究门槛"
    return f"""# 6E-1　同样的大额主动成交，推不动价格意味着什么

**{conclusion}。** 比较方向相同、净额和事前波动相近的事件，观察一小时。弱推进减强推进的顺向变动均值为 {pretty(z["60"]["mean"])} bp，95% 条件区间为 {ci} bp。未发现弱推进组随后一小时的平均顺向变动更小。没有检验反转概率。1 bp 等于 0.01%。这是价格变化，未模拟交易。

## 比较范围

校准期为 2023 年 9 月至 2024 年 8 月，共 {m["fitted"]} 个可分层事件。金额分界约为 {m["amount"][0]/1e6:.2f}、{m["amount"][1]/1e6:.2f} 百万 USDT，事前波动分界为 {m["pre"][0]:.2f}、{m["pre"][1]:.2f} bp。方向与两组分界构成 18 个层。各层按校准期推进的第 25 和第 75 百分位分组，弱推进仍可能是正数。推进等于当分钟开收对数变动乘净额方向，按基点计。金额按绝对净额计。

两年有 {a["triggers"]["after"]:,} 次异常，间隔至少一小时保留 {sum(x["n"] for x in a["groups"]["group"].values()):,} 次。只在同一年度的同一七天块、同层内匹配，金额比不超过 1.25，事前波动比不超过 1.50。配对在检查未来价格前完成，允许后发生的对照，不能用作当时信号。

{table(["时段","弱未配","强未配","已配对","共同可评","共同可评率","弱均值","强均值","弱减强","差的中位数"],parts)}

{table(["范围","事件","净额中位，百万","事前波动中位 bp","当时推进中位 bp"],balance)}

第一年度共同可评不足 100 对。配对覆盖有限，特别是第一年。只匹配金额和前一小时的波动，未精确控制交易时段、趋势与深度。以两个年度分层重采样各自的日历块 5,000 次，保留空块，固定校准和配对。区间不能涵盖重新挑选规则的不确定性。此前研究已使用这些月档。

## 从事件结束一分钟后开始观察

{table(["时长","共同可评","弱推进均值 bp","强推进均值 bp","差值 bp","差的中位数 bp"],([h,z[str(h)]["n"],*[pretty(z[str(h)][k]) for k in ("weak","strong","mean","median")]] for h in HORIZONS))}

## 全部历史入选事件

{profile(a["groups"])}

## 12 月 15 至 25 日首封，单独观察

{profile(a["local"])}

每种分组重复观察同一批事件，不能跨分组相加。上两表后续指标均为 60 分钟，单位 bp，按各组可评事件计算。净额增指连续三分钟同向且金额严格放大，推进减指同一方向的价格反应连续变小。缺资料单列，前置一分钟缺失也不能计算完整事前波动。分层缺资料的事件不进金额和事前波动分档，仍可描述后续路径。月档和首封的强弱比例差异很大，沿用旧界值在新市场环境中可能产生偏移。

**应用边界**　可以查出大额买入后没有明显上涨或大额卖出后没有明显下跌的时段。未见盘口深度和委托方身份，不能认定为吸筹、出货或止损。没有提出追随或反向交易建议。

[研究协议](E1_PROTOCOL.md) · [首封逐次明细](../../../runtime/phase6e_20261226/e1.csv) · [分层统计](E1.json) · [完整配对和路径](../../../runtime/phase6e_20261226/e1.json)
"""


def files(a,b):
    return {DOC/"E1.md":render(a).encode(),DOC/"E1.json":encoded(a),
            DATA/"e1.csv":csv_bytes(b["local"]),DATA/"e1.json":encoded(b)}


def main():
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    args = p.parse_args()
    verify(files(*study()), args.record)
    print("E1 offline reproduction OK")


if __name__ == "__main__":
    main()
