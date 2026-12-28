"""Standalone, script-free Chinese report rendered from validated 5C2 observations."""
from datetime import datetime, timedelta, timezone
from decimal import Context, Decimal, localcontext
from html import escape

from .supply import HORIZONS
from .supply_source import M

ZONE=timezone(timedelta(hours=8))
STATES={"pending":"观察时间未到","late_event":"异动公布太晚"}
QUALITY={"verified":"逐笔已核对","aggregate":"分钟汇总","unknown":"证据不足"}
DIRECTION={"buy":"主动买入异动","sell":"主动卖出异动"}
RELATION={"same":"同向","opposite":"反向","flat":"持平"}
STYLE="""
:root{color-scheme:light;--ink:#132f36;--muted:#52666b;--line:#d5e1e0;--accent:#076458}
*{box-sizing:border-box}
body{margin:0;background:#f5f7f4;color:var(--ink);font:16px/1.65 system-ui,"PingFang SC",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:980px;margin:auto;padding:42px 26px 60px}header{border-top:4px solid var(--accent);padding:24px 0 8px}
h1{font-size:clamp(28px,5vw,42px);margin:8px 0;letter-spacing:-.04em;line-height:1.2}h2{font-size:21px;margin:32px 0 12px}
p{margin:8px 0 12px}small,.quiet,footer{font-size:14px;color:var(--muted)}
.key{color:var(--accent);font-size:13px;letter-spacing:.09em;font-weight:650}
.strip{display:grid;grid-template-columns:repeat(4,1fr);background:#103c40;color:#fff;border-radius:12px;margin:16px 0;padding:17px 20px;gap:16px}
.strip b{display:block;font-size:28px}.strip span{font-size:14px;color:#c2dedc}
aside{border-left:3px solid #a6731e;padding:4px 14px;color:#624813;margin:22px 0;background:#f9f1de}
article,details{border-radius:12px;background:white;border:1px solid var(--line);margin:14px 0;padding:17px 21px}
article details{padding:12px 0 0;border:0;border-top:1px solid var(--line);margin-bottom:0;border-radius:0}
summary{cursor:pointer;font-weight:650;color:var(--accent)}summary:focus-visible{outline:3px solid #a6731e}
h3{font-size:19px;margin:0 0 6px}.scroller{overflow-x:auto;margin:12px 0}table{font-size:15px;min-width:610px;border-collapse:collapse;width:100%}
th,td{white-space:nowrap;border-bottom:1px solid var(--line);padding:10px 8px;text-align:right}
th:first-child,td:first-child{text-align:left}th{font-size:13px;color:var(--muted);font-weight:550;background:#f5f8f7}
footer{margin-top:30px;border-top:1px solid var(--line);padding-top:15px}code{overflow-wrap:anywhere}
@media(max-width:620px){main{padding:22px 14px 40px}.strip{grid-template-columns:1fr 1fr}article,details{padding:14px}h3{font-size:17px}}
@media print{body{background:white}main{padding:0}.scroller{overflow:visible}article,table{break-inside:avoid}}
"""


def stamp(t,full=False):
    dt=datetime.fromtimestamp(t//1000,ZONE)
    return dt.strftime("%Y-%m-%d %H:%M:%S" if full else "%m-%d %H:%M")


def pct(bp):
    if bp is None:
        return "—"
    with localcontext(Context(prec=90)):
        x=Decimal(bp)/100
        if x and abs(x)<=Decimal(".00005"):
            return ("上涨" if x>0 else "下跌")+"不足 0.0001%"
        return f"{x:+.4f}%" if x else "0.0000%"


def table(headers,rows):
    def cells(tag,values):
        return "<tr>"+"".join(f"<{tag}>{escape(str(v))}</{tag}>" for v in values)+"</tr>"
    return ('<div class="scroller" tabindex="0"><table><thead>'+cells("th",headers)+
            "</thead><tbody>"+"".join(cells("td",row) for row in rows)+"</tbody></table></div>")


def aggregate(totals,title):
    rows=[]
    for h in HORIZONS:
        x=totals["all"][str(h)]
        n=x["scorable"]
        waiting=x["states"].get("pending",0)
        rows.append((f"{h} 分钟",f'{n} / {x["total"]}',waiting,x["total"]-waiting-n,x["overlapping_previous"],
                     f'{x["same"]} / {x["opposite"]} / {x["flat"]}',pct(x["mean_price_bp"])))
    return (f"<details><summary>{title}</summary>"+
            table(("间隔","可核 / 总数","待观察","不可评","与上次重叠","同向 / 反向 / 平","平均价格变化"),rows)+
            '<small>重叠数按本次观察与上一次可核观察的时间交集统计。待观察和不可评的样本计入总数，均值只用可核样本。</small></details>')


def day_table(days):
    rows=[]
    for day,data in days.items():
        for h in HORIZONS:
            def counts(name):
                q=data[name][str(h)]
                return f'{q["total"]} / {q["mature"]} / {q["scorable"]} / {q["unscored"]}'
            rows.append((day,data["minutes"],f"{h} 分钟",counts("raw"),counts("folded_latest")))
    return ('<details><summary>查看每日统计与缺失情况</summary>'
            '<p class="quiet">按异动分钟结束时刻归入 UTC 日期。各列顺序为总数、已到观察时间、可核、到时仍不可评。窗口首尾可能只覆盖部分日期。</p>'+
            table(("UTC 日期","覆盖分钟","间隔","原始","合并后"),rows)+"</details>")


def detail(row):
    t=row["end"]
    quality="逐笔有跳号，汇总相符" if row["reason"]=="jump_equal" else QUALITY[row["grade"]]
    facts=f'{quality} · {row["count"]:,} 笔 · 主动净额 {Decimal(row["net"]):+,.2f} USDT'
    rows=[]
    for h in HORIZONS:
        q=row["outcomes"][str(h)]
        if q["state"]!="scorable":
            if "missing" in q:
                reason="、".join(("起点" if name=="entry" else "终点")+
                                ("原卡未见" if why=="card_unavailable" else "价格不可用")
                                for name,why in q["missing"].items())
            else:
                reason=STATES[q["state"]]
            rows.append((f"{h} 分钟","—","—","—",reason,"—"))
            continue
        def price(k,clock):
            return f'{stamp(q[clock])}  {Decimal(q[k]):,.2f}'
        rows.append((f"{h} 分钟",price("base","start_open_at"),price("last","end_open_at"),
                     pct(q["price_bp"]),RELATION[q["relation"]],
                     " / ".join(QUALITY[v]+("（零成交）" if n==0 else "")
                                for v,n in zip(q["endpoint_grades"],q["endpoint_counts"],strict=True))))
    return (f'<article><h3>{stamp(t-M)} 至 {stamp(t)}　{DIRECTION[row["result"]]}</h3>'
            f'<p>{escape(facts)}</p><small>首张卡公布于 {stamp(row["visible"],True)}.{row["visible"]%1000:03d}</small>'
            '<details><summary>查看后来发生了什么</summary>'+
            table(("间隔","起点时间与价格","终点时间与价格","价格变化","相对方向","两端证据"),rows)+
            '<small>起终点使用对应分钟的开盘价，单位为 USDT。横向滚动可查看完整证据。</small></details></article>')


def page(x):
    with localcontext(Context(prec=90)):
        return _page(x)


def _page(x):
    total=len(x["events"])
    source=x["statuses"]
    headline=[(x["minutes"],"已到核对时间的分钟"),(x["eligible"],"可判定异动的分钟"),
              (total,"原始异动"),(len(x["groups"]),"连续同向合并后")]
    strip="".join(f"<div><b>{v:,}</b><span>{description}</span></div>" for v,description in headline)
    cards="".join(detail(r) for r in reversed(x["events"]))
    if not cards:
        cards="<article>这个窗口没有已可见的异动，后续价格变化无样本。</article>"
    overlap=any(s["overlapping_previous"] for s in x["raw"]["all"].values())
    note="本组异动已有观察区间重叠。" if overlap else "相近异动的观察区间可能重叠。"
    return f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>BTCUSDT 异动后价格复盘</title><style>{STYLE}</style></head>
<body><main><header><div class="key">BTCUSDT　/　U 本位永续　/　离线复盘</div>
<h1>主动成交异动后，价格怎么走？</h1>
<p>观察窗口为 {stamp(x['start'],True)} 至 {stamp(x['stop'],True)}，北京时间。</p>
<div class="quiet">结果截至 {stamp(x['asof'],True)}.{x['asof']%1000:03d}。仅纳入当时已可见的原始分钟卡。</div></header>
<div class="strip">{strip}</div>
<p class="quiet">可判定的分钟中有 {source.get('normal',0):,} 分钟正常。其余时段按原因分为基准积累 {source.get('warming',0):,} 分钟、行情未知 {source.get('unknown',0):,} 分钟、零成交 {source.get('empty',0):,} 分钟、原卡未见 {source.get('unavailable',0):,} 分钟。</p>
<aside><p>这是指定时间段的工程复核。{note}不能把每个结果当成独立试验，也不能据此判断胜率或收益。</p></aside>
<h2>异动记录</h2><p class="quiet">主动成交净额不代表资金净流入。记录按时间倒序排列，展开可查看后续价格。</p>
{cards}
<h2>窗口统计</h2>
{aggregate(x["raw"],"展开全部异动的统计")}
{aggregate(x["folded_latest"],"展开连续同向异动合并后的统计")}
{day_table(x["utc_days"])}
<footer><p>异动分钟结束后，留出一分钟等待原卡公布。以这时开始的分钟开盘价为起点，比较再过 5、15、60 分钟的开盘价。两张原卡都可见后才计算。缺失时不借用相邻价格。</p>
<p>同向表示买入异动后价格上涨或卖出异动后价格下跌。连续且方向相同的异动合为一组，取最后一分钟作展示对照，两种口径不能相加。分钟汇总允许核对价格，不代表逐笔都已核实。零成交分钟若有有效的官方开盘价，保留该报价并单列标记，不能据此认定可以成交。</p>
<p>数据来自币安 BTCUSDT 公开行情。未模拟成交、费用、滑点或资金费。<code>{escape(x["version"])}</code></p></footer>
</main></body></html>"""
