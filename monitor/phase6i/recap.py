"""A local, reproducible booklet. Native radio controls and details. No JavaScript."""
import argparse
from decimal import Decimal as D
from html import escape
from . import cases,forecast,alignment
from .base import M,DATA,deliver,ensure
from .cases import clock
from .graphics import candle_plot,depth_plot
from .style import CSS


def fmt(v,digits=2,signed=False):
    if v is None:
        return "缺数据"
    n=D(v)
    return f"{n:+,.{digits}f}" if signed and n else f"{n:,.{digits}f}"


def interval(start,end):
    pattern="%H:%M" if clock(start,"%m%d")==clock(end,"%m%d") else "%m/%d %H:%M"
    return f"{clock(start,pattern)} – {clock(end,pattern)}"


def depth_rows(rows,t,s):
    why={"unavailable":"缺帧或超时","no_new_frame":"无新快照","invalid":"快照无效"}
    result=[]
    for tag,r in zip(("① T","② T + 30 秒","③ T + 60 秒"),rows,strict=True):
        key=r["stamp"]
        at=clock(key) if key is not None else "缺时间"
        age=f'<small>早 {(r["at"]-key)//1000} 秒</small>' if key is not None else ""
        group=alignment.phase(r,t,s)
        phase_name={"before_t":"事件前","between":"事件与等待","result":"已进入结果期","unknown":"时序未知"}[group]
        offset="" if group=="unknown" else f' · S {(key-s)//1000:+d} 秒'
        label=f'<small class="ph-{group}">{phase_name}{offset}</small>'
        values=(f'<td>{fmt(r["bid"],3)}</td><td>{fmt(r["ask"],3)}</td>'
                if r["reason"]=="ok" else f'<td colspan="2">{why[r["reason"]]}</td>')
        result.append(f'<tr><th scope="row">{tag}{label}</th><td>{at}{age}</td>{values}</tr>')
    return "".join(result)


def comparison(x):
    def market(k,tag):
        entry=x[k] or {}
        return (f'<tr><th scope="row">{tag}</th><td>{fmt(entry.get("close"))}</td>'
                f'<td>{fmt(entry.get("flow"),2,True)}</td></tr>')
    note="同分钟资料不足"
    if x["spot"] and x["perp"]:
        sign=D(x["spot"]["flow"])*D(x["perp"]["flow"])
        note="净额方向相反" if sign<0 else ("净额方向相同" if sign else "有一侧或两侧净额为零")
    return f"""<section><h3>现货和永续的主动成交</h3>
<p class="sub">{interval(x["minute_end"]-M,x["minute_end"])} · {note}</p>
<table><thead><tr><th>市场</th><th>收盘价</th><th>净额 / USDT</th></tr></thead>
<tbody>{market("spot","现货")}{market("perp","永续")}</tbody></table>
<p>只取 T 前最近结束的一整分钟。净额为主动买入额减主动卖出额，与上方两秒统计分开看。</p>
<h3>永续未平仓量 · 仅供事后复盘</h3><p class="sub">统计期末 {clock(x["oi_start"])} 与 {clock(x["oi_end"])} · 合约数量</p>
<div class="oi">{fmt(x["oi_before"],3)} → {fmt(x["oi_now"],3)}<b>变化 {fmt(x["oi_delta"],3,True)}</b></div>
<p>这两个期末值相隔 15 分钟。实际采样、发布和本机到达时刻未知，无法确认 T 时可见。未用于筛选，也不能指明谁开仓或平仓。</p></section>"""


def fact(k,v):
    return f'<div><dt>{k}</dt><dd>{v}</dd></div>'


def article(x):
    t,f=x["t"],x["flow"]
    amount=fmt(abs(D(f["net"])),2)
    side="净买入" if D(f["net"])>0 else "净卖出"
    state={1:"超过分界",0:"未超过",None:"结果未知"}[x["high"]]
    theme="hot" if x["high"]==1 else "plain"
    future=x["future"]
    if x["high"] is None:
        span="缺少完整的五根分钟线，保留未知"
    else:
        low=fmt(min(D(v[2]) for v in future))
        high=fmt(max(D(v[1]) for v in future))
        span=f'首根开盘 {fmt(future[0][0])}，最低 {low}，最高 {high} USDT'
    flags=[]
    if x["touches_jump"]:
        flags.append("结果期触及逐笔编号跳变的分钟。仅同源交叉核对一致，不能证明逐笔无损。")
    if x["outside"]:
        flags.append("超出校准范围的特征为 "+"、".join("日内时刻余弦值" if k=="cos_utc" else escape(k) for k in x["outside"]))
    alert='<p class="flags">'+"　·　".join(flags)+'</p>' if flags else ""
    row="".join((fact("成交笔数",fmt(f["n"],0)),fact("总额",fmt(f["gross"])),
                 fact("主动买入",fmt(f["buy"])),fact("主动卖出",fmt(f["sell"])),
                 fact("两秒前后价格",f'{fmt(f["p0"])} → {fmt(f["p2"])}')))
    stamp=clock(t,"%m/%d %H:%M:%S")
    wait=fmt(D(x["start"]-x["right"])/1000,3)
    opened=" open" if x["position"]==1 else ""
    return f"""<details{opened}><summary>
<span class="time"><span class="seq">{x["position"]:02}</span>{stamp}</span>
<span class="trade">{side} <b>{amount}</b> USDT</span>
<span class="result"><b>{fmt(x["range_bp"])+" 基点" if x["range_bp"] is not None else "缺数据"}</b><span class="badge {theme}">{state}</span></span>
</summary><div class="inside">
<h3>起点 T 后两秒的永续成交 <small>金额和价格均为 USDT</small></h3><dl class="strip">{row}</dl>
<div class="plotrow"><div class="plot">{candle_plot(x)}</div>
<div class="reading"><h3>五分钟波幅</h3><div class="change">{fmt(f["history_bp"])} → <strong>{fmt(x["range_bp"])+" 基点" if x["range_bp"] is not None else "缺数据"}</strong></div>
<p>左为背景，右为结果。结果期{span}。</p>
<p>第二秒结束后 {fmt(f["delay"],0)} 毫秒出现下一笔成交。再等 {wait} 秒开始计量。黄色区域含事件与等待，不连线补价。</p>
<p class="key"><i></i>收盘不低于开盘　<i></i>收盘低于开盘</p></div></div>
{alert}<div class="observations">{comparison(x)}
<section><h3>三个时点的盘口厚度</h3>
<p class="sub">动态 ±0.20% 价格带 · BTC　图中按实际快照时间定位</p>
<div class="timeline">{depth_plot(x)}</div>
<table><thead><tr><th>参照</th><th>快照时间</th><th>买侧</th><th>卖侧</th></tr></thead>
<tbody>{depth_rows(x["depth"],t,x["start"])}</tbody></table>
<p>只取参照时刻之前、相差不超过 35 秒的最近快照。S 是五分钟结果起点。后两次均为事后观察，以实际时间区分所处区间。盘口不参与筛选。价格带随行情移动，变化不能归为撤单或补单。</p>
<p>原始日档不能证明现场送达时间。本页不复原逐档委托。</p></section></div>
</div></details>"""


def render(data,stats):
    days={str(d):[] for d in forecast.TEST}
    for r in data["cases"]:
        days[r["utc"]].append(r)
    inputs,labels,panels,styles=[],[],[],[]
    for i,(day,items) in enumerate(days.items()):
        checked=" checked" if not i else ""
        inputs.append(f'<input type="radio" name="utc" class="switch" id="day{i}" aria-controls="panel{i}"{checked}>')
        labels.append(f'<label for="day{i}">{day[5:7]}/{day[8:]} <small>{len(items)} 段</small></label>')
        count=sum(x["high"]==1 for x in items)
        unknown=sum(x["high"] is None for x in items)
        body="".join(map(article,items)) or "<p>当日无可展示片段</p>"
        panels.append(f"""<section id="panel{i}" class="day"><div class="line">
<h2>{day} <small>UTC</small></h2><span>{count} 段超过分界　{len(items)-count-unknown} 段未超过　{unknown} 段未知</span></div>
<p class="sub">北京时间 · 两秒主动净额 · 随后五分钟波幅　<span>展开查看逐段证据</span></p>{body}</section>""")
        target=f'~nav label[for="day{i}"]'
        styles.append(f'#day{i}:checked~#panel{i}{{display:block}}#day{i}:checked{target}{{background:#103f46;color:white}}'
                      f'#day{i}:focus-visible{target}{{outline:3px solid #dc882b;outline-offset:3px}}')
    ensure(len(data["cases"])==stats["displayed"],"wrong recap")
    summary="".join([fact("复盘片段",str(stats["displayed"])),fact("超过分界",str(stats["high"])),
                     fact("未超过",str(stats["evaluable"]-stats["high"])),
                     fact("结果未知",str(stats["displayed"]-stats["evaluable"]))])
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>BTC 日内复盘 · 2026 年 12 月 16–20 日</title><style>{CSS}{"".join(styles)}</style></head>
<body><header><div class="wrap"><div class="top"><b>BTCUSDT　/　行情研究</b><span>6I-3　·　离线历史回放</span></div>
<div class="lead"><div><h1>BTC 日内复盘</h1><p>2026 年 12 月 16–20 日　·　按 UTC 日分组</p></div>
<dl class="totals">{summary}</dl></div></div></header>
<main class="wrap"><section class="intro"><h2>两秒成交至少 10 万 USDT，价格几乎没动，随后呢？</h2>
<p>起初两秒的价格变化不超过 0.5 基点。基础规则 A 用时刻、过去波幅、成交总额、笔数和等待时间打标。加入净额绝对值占比只改变了 7 个标记，少命中 1 次。本页用 A 选片段，主动净额仅作说明。</p>
<p>五分钟波幅为最高价减最低价，再除以该段首个开盘价。严格超过 <b>{fmt(data["threshold"],6)} 基点</b> 才计为高波动，约为 0.34461%。计算用未舍入值。波幅不说明涨跌方向。</p>
<div class="warning"><b>展示偏早</b>　从 945 个检验窗中按 A 标记的时间顺序取样，每个 UTC 日最多三段，跨日间隔也至少一小时。前四天都在北京时间中午前取满。以下片段不能用来估算全天命中率。</div></section>
{"".join(inputs)}<nav aria-label="选择 UTC 日期">{"".join(labels)}</nav>{"".join(panels)}
<section class="method"><h2>资料与限制</h2><p>币安公开历史档案 · 现货与 U 本位永续。卡片时钟均为北京时间。右界按交易所时间估算，留足 30 秒再取整分。盘口和事后补充数据都未用于选片段。</p>
<p>{stats["jump"]} 段结果触及逐笔编号跳变的分钟。仅同源交叉核对一致，不能排除上游共同缺失。{stats["outside"]} 段超出校准特征范围。旧样本只用于研究，不自动更新、提醒或下单。</p>
<p>未平仓量的 1,440 个统计期末值均与历史接口一致，无法据此确认现场送达。45 帧盘口有 9 帧已进入结果期。</p>
<footer><a href="timing.json">核对时间</a><a href="display_slots.csv">945 个窗口的取舍</a><a href="evaluated.csv">逐窗检验</a><a href="recap.json">片段原值</a>
<a href="../btc-intraday-monitor/docs/runbooks/phase6i_20261226/I2.md">完整 A / B 结果</a></footer></section>
</main></body></html>
""".encode()


def run(record=False):
    data,stats=cases.run()
    timing=alignment.audit(data,record)
    ensure(timing["periods_compared"]==1440 and timing["frame_phase"].get("result")==9 and
           stats["valid_frames"]==45,"fixed time evidence")
    payload=render(data,stats)
    deliver({DATA/"recap.html":payload},record)
    return len(payload)


if __name__=="__main__":
    p=argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--record",action="store_true")
    print(run(p.parse_args().record))
