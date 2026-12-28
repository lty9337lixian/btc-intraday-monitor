"""Offline status for this receipt. No market values, scripts, or network requests."""
from datetime import datetime
from .calendar import BJ,KINDS
from .base import ensure

LABELS=dict(perp="永续分钟",spot="现货分钟",oi="未平仓量")
COLORS=dict(verified_pair=("done","已核验","✓"),due_not_local=("wait","已到期未取得","…"),
            not_closed=("later","UTC 日未结束","·"))

CSS="""
*{box-sizing:border-box}html{background:#f5f5f0;color:#153b3b}
body{margin:auto;max-width:1080px;padding:42px 5vw 56px;font:16px/1.65 system-ui,sans-serif;font-variant-numeric:tabular-nums}
header,footer,.row,.key{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
header{font-size:13px;border-bottom:1px solid #c8d6ce;padding-bottom:12px;letter-spacing:.04em}
h1{font-size:clamp(27px,4vw,42px);line-height:1.3;margin:32px 0 12px;letter-spacing:-.02em}
p{margin:8px 0;color:#425858}h2{margin:0;font-size:19px}small{font-size:13px;color:#45605d}
section{margin:23px 0;background:#fff;border:1px solid #ccd8d1;padding:23px;border-radius:16px}
.cards{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:25px}
article{border-top:3px solid #187368;padding:14px 0}article:nth-child(2){border-color:#b56518}
article:nth-child(3){border-color:#93a99f}strong{display:block;font-size:32px;line-height:1.3}
strong span{font-size:18px;font-weight:440}b{font-weight:640}
.key{font-size:12px;justify-content:flex-start}.key span{border-radius:5px;padding:3px 9px}
.grid{display:grid;grid-template-columns:repeat(10,minmax(0,1fr));gap:6px;margin-top:15px}
.tile{text-align:center;min-width:0}.tile b{font-size:12px;font-weight:510}
i{font-style:normal;text-align:center;font-size:13px;border-radius:4px;line-height:25px}
.cells{display:grid;grid-template-columns:repeat(3,1fr);gap:2px}.done{background:#116d60;color:#fff}
.wait{background:#ffe1b4;color:#754208}.later{background:#e9edea;color:#586c6b}
.hint{font-size:14px;margin-top:17px}table{border-collapse:collapse;width:100%;font-size:14px;margin:12px 0}
td,th{text-align:right;padding:10px 6px;border-bottom:1px solid #e3e9e4;white-space:nowrap}
th{font-size:13px;color:#475e60}td:first-child,th:first-child{text-align:left}.scroll{overflow-x:auto}
a{color:#075e57;text-decoration-thickness:1px;text-underline-offset:4px}
footer{font-size:14px;justify-content:flex-start;gap:20px}
@media(max-width:720px){.grid{grid-template-columns:repeat(5,minmax(0,1fr))}section{padding:13px}body{padding-top:22px}
strong{font-size:25px}strong span{font-size:16px}article,small{font-size:12px}.cards{gap:8px}}
@media print{body{padding:0}section{break-inside:avoid}*{print-color-adjust:exact}}
"""


def render(info,pairs):
    s=info["progress"]
    ensure(info["version"]=="6J3-v1" and info["attempted"]=="http_404" and s["scored"] is False
           and len(pairs)==90 and s["archives"]==3 and s["next_utc"]=="2026-12-26" and
           s["next_kind"]=="perp" and s["bj_complete"]==0,"only this frozen snapshot")
    at=datetime.fromisoformat(info["checked_utc"]).astimezone(BJ).strftime("%Y-%m-%d %H:%M:%S")
    legend="".join(f'<span class="{color}">{mark} {title}</span>' for color,title,mark in COLORS.values())
    blocks=[]
    for a in range(0,90,3):
        day=pairs[a]["utc"]
        items=[]
        for v in pairs[a:a+3]:
            color,label,mark=COLORS[v["state"]]
            name=day+" "+LABELS[v["kind"]]+" "+label
            items.append(f'<i class="{color}" title="{name}" aria-label="{name}">{mark}</i>')
        blocks.append(f'<div class="tile"><b>{day[5:]}</b><div class="cells">{"".join(items)}</div></div>')
    table=[]
    for k in KINDS:
        x=s["full"][k]
        nums="".join(f"<td>{x[key]:,}</td>" for key in ("expected","verified","not_received","absent","unavailable"))
        table.append(f"<tr><td>{LABELS[k]}</td>{nums}</tr>")
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>BTC 价仓研究 · 留样进度</title><style>{CSS}</style></head>
<body><header><b>BTCUSDT　/　6J-3　留样进度</b><span>离线快照 · 北京时间 {at}</span></header>
<main><h1>等待 12 月 26 日的永续分钟档</h1>
<p>该 UTC 日已结束。本次向币安请求第一对文件时收到 HTTP 404，按顺序停在第 4 份。
同日现货和持仓量尚未请求。这里记录本机公开日档的进度，不反映服务器采集状态。</p>
<div class="cards"><article>已核验的日档<strong>{s['archives']} <span>/ 90 份</span></strong>含官方校验文件</article>
<article>已过日界待取得<strong>{s['due_missing']} <span>份</span></strong>另有 {s['day_not_closed']} 份未到期</article>
<article>完整北京观察日<strong>{s['bj_complete']} <span>/ 28 天</span></strong>仅核对资料，未评分</article></div>
<section><div class="row"><h2>30 个 UTC 日</h2><div class="key">{legend}</div></div>
<p class="hint">每天从左到右依次为永续、现货、未平仓量。每份含原始压缩包和校验文本。</p>
<div class="grid">{"".join(blocks)}</div>
<p class="hint">每个 UTC 日在次日北京时间 08:00 结束，公开日档可能更晚发布。首个完整北京观察日最早可在 12 月 28 日 08:00 后核对。</p></section>
<section><h2>原定研究窗口的覆盖情况</h2>
<p class="hint">已核验的两市分钟均位于预热期，各 480 分钟。已有的持仓量档覆盖更早时段，尚未进入研究网格。</p>
<div class="scroll"><table><thead><tr><th>数据</th><th>应有</th><th>已核实</th><th>日档未到</th><th>已到缺行</th><th>行无可用值</th></tr></thead>
<tbody>{"".join(table)}</tbody></table></div>
<small>北京观察日为 2026 年 12 月 27 日至 2027 年 1 月 23 日。分钟含预热和末尾 62 分钟。持仓量按五分钟时点去重。
整窗最早在 1 月 24 日 08:00 后核验，仍需等待公开日档和人工质量复核。</small></section></main>
<footer><a href="archives.csv">逐份清单</a><a href="daily.csv">逐日覆盖</a>
<a href="intake_receipt.json">本次续收记录</a><small>静态快照，不会联网或自动刷新</small></footer></body></html>""".encode()
