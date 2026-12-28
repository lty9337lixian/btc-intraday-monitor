"""Offline HTML with native radio controls. Never opens a socket."""
import argparse
from .movement import main_data
from .base import DATA,DOC,encoded,output,locked,sha256,ensure

CSS="""
*{box-sizing:border-box}body{margin:0;background:#f3f4ee;color:#162f36;font:16px/1.62 -apple-system,BlinkMacSystemFont,"PingFang SC",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:955px;padding:34px 24px 64px;margin:auto}h1{font-size:clamp(26px,4vw,43px);letter-spacing:-.035em;line-height:1.25;margin:18px 0}
.eyebrow{color:#40616a;display:flex;justify-content:space-between;flex-wrap:wrap;font-size:12px;letter-spacing:.1em;font-weight:650}
.header{border-top:4px solid #163745;padding-top:16px}.lede{max-width:770px;color:#40555b}
input{position:absolute;opacity:0;width:1px;height:1px}label{cursor:pointer;display:inline-block;border:1px solid #a5b5b5;border-radius:24px;padding:7px 18px;font-size:14px;font-weight:520;margin:4px 6px 4px 0}
input:focus-visible+label,summary:focus-visible{outline:3px solid #956414;outline-offset:2px}input:checked+label{background:#173945;color:white;border-color:#173945}
.panel{display:none}.block{background:#fffefa;border:1px solid #d2dad5;padding:24px;border-radius:16px;margin:17px 0}
h2{font-size:20px;margin:0 0 8px}h3{margin:0;font-size:16px}.cards{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-top:18px}
.card{background:#143c45;color:#fff;border-radius:15px;padding:20px 22px}.card:last-child{background:#e0e9e4;color:#183840}
.figure{font-size:34px;line-height:1.3;font-weight:700;margin-top:6px;display:inline-block}.unit{font-size:13px;margin-left:5px}small,.sub{font-size:13px}
.sub{color:#567078}.caption{display:flex;align-items:baseline;justify-content:space-between;margin:22px 0 6px;gap:8px}
.track{border-radius:6px;overflow:hidden;display:flex;height:40px}.track span{display:flex;align-items:center;justify-content:center;font-weight:650;color:#fff;font-size:14px}
.a{background:#076e68}.b{background:#a04428}.track .c,.c{background:#dae0e1;color:#284448}
.key{display:flex;flex-wrap:wrap;gap:12px;font-size:13px;align-items:center;padding-top:10px}.key i{display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:6px}
.table{overflow-x:auto}table{font-size:14px;width:100%;border-collapse:collapse;white-space:nowrap}td,th{text-align:right;padding:9px;border-bottom:1px solid #dee4e2}td:first-child,th:first-child{text-align:left}
summary{cursor:pointer;font-weight:600;padding:5px 0}p{margin:8px 0 14px}a{color:#07635d;text-underline-offset:3px;margin-right:15px}footer{font-size:14px}
#trades:checked~#v-trades,#delayed:checked~#v-delayed,#books:checked~#v-books{display:block}
@media(max-width:600px){main{padding:20px 14px}label{padding:6px 10px;font-size:13px}.cards{gap:8px}.block,.card{padding:14px}.figure{font-size:26px}.unit,small,.sub,.track span{font-size:12px}h3{font-size:14px}.caption{flex-wrap:wrap}.key{gap:9px}.table{margin:0 -5px}}
"""


def pct(x):
    return "未定义" if x is None else f"{x:.2f}%"


def card(title,a,b,key):
    delta = None if a[key] is None or b[key] is None else a[key]-b[key]
    value = "—" if delta is None else f"{delta:+.2f}"
    return (f'<div class="card"><h3>{title}</h3><span class="figure">{value}</span>'
            f'<span class="unit">个百分点</span><div><small>大额 {pct(a[key])}　一般 {pct(b[key])}</small></div></div>')


def bar(title,x):
    n = x["n"]
    ensure(n>0 and n==sum(x[k] for k in ("along","against","still")),"empty chart")
    parts = (("a","along","同向"),("b","against","反向"),("c","still","近乎不动"))
    spans = "".join(f'<span class="{k}" style="width:{100*x[field]/n:.7f}%" '
                    f'title="{name} {x[field]:,} / {n:,}">{x[field]/n:.1%}</span>' for k,field,name in parts)
    return (f'<div class="caption"><strong>{title}　{n:,} 窗</strong>'
            f'<span class="sub">同向 {x["along"]:,}　反向 {x["against"]:,}　近乎不动 {x["still"]:,}</span></div>'
            f'<div class="track">{spans}</div>')


def panel(name,obj,heading,comment):
    a,b = obj["large"],obj["small"]
    def row(label,v):
        x,y = v["large"],v["small"]
        return (f'<tr><td>{label}</td><td>{x["along"]:,} / {x["n"]:,}</td><td>{y["along"]:,} / {y["n"]:,}</td>'
                f'<td>{pct(x["given_move_pct"])}</td><td>{pct(y["given_move_pct"])}</td></tr>')
    details = "".join(row(v["day"][5:]+(" 净买" if v["side"]=="buy" else " 净卖"),v)
                      for v in obj["by_day_side"])
    sides = "".join(row(label,obj["by_side"][key]) for label,key in (("净买","buy"),("净卖","sell")))
    first = obj["move_strata"]
    second = obj["given_move_strata"]
    return (f'<section class="panel" id="v-{name}"><div class="cards">'
            +card("后续有明显移动",a,b,"move_pct")+card("移动后同向的占比",a,b,"given_move_pct")
            +f'</div><div class="block"><h2>{heading}</h2><p class="sub">{comment}</p>'
            +'<div class="key"><span><i class="a"></i>沿主动方向</span><span><i class="b"></i>逆主动方向</span>'
             '<span><i class="c"></i>近乎不动</span></div>'+bar("大额",a)+bar("一般",b)
            +'<p class="sub">上图分母包含未明显移动的窗口。第二张指标卡仅看同向和反向两组，事前无法知道哪些会移动。</p>'
            +f'<p>同向和反向合计，大额组 {a["moved"]:,} / {a["n"]:,}，一般组 {b["moved"]:,} / {b["n"]:,}。'
            +f'只在已移动的窗口里比较同向，大额组为 {a["along"]:,} / {a["moved"]:,}，一般组为 {b["along"]:,} / {b["moved"]:,}。</p></div>'
            +'<div class="block"><h2>按净买、净卖分别核对</h2><p class="sub">前两列为同向数 / 有效数，后两列为只看已移动样本时的同向占比。</p>'
            +'<div class="table"><table><thead><tr><th>方向</th><th>大额</th><th>一般</th><th>大额已移动</th><th>一般已移动</th></tr></thead>'
            +f'<tbody>{sides}</tbody></table></div><details><summary>展开逐日和方向明细</summary>'
            +'<div class="table"><table><thead><tr><th>日期 UTC</th><th>大额</th><th>一般</th><th>大额已移动</th><th>一般已移动</th></tr></thead>'
            +f'<tbody>{details}</tbody></table></div></details><p>分日期和方向比较，大额组移动更多的有 {first["positive"]} / {first["n"]} 组，'
            +f'已移动后同向占比更高的有 {second["positive"]} / {second["n"]} 组。</p></div></section>')


TABS = (("trades","八日逐笔","第 2 秒至第 7 秒 · 成交价","2026 年 12 月 13 至 20 日 UTC。69,120 个候选中有 62,373 个有效，下图只取其中前两秒近乎不动的窗口。"),
        ("delayed","推迟一秒","第 3 秒至第 7 秒 · 成交价","同样的初始分组。第三秒价格不够新时排除该窗，因此样本数有变化。"),
        ("books","精细盘口","第 2 秒至第 7 秒 · 盘口中价","取自 4 天的 32 段盘口，共 433 个有效窗。下图大额仅 45 个，日期集中。两种价格口径的部分事件重合。"))


def render(data):
    controls = "".join(f'<input type="radio" name="view" id="{k}"'+(" checked" if j==0 else "")
                       +f'><label for="{k}">{title}</label>' for j,(k,title,_,_) in enumerate(TABS))
    content = "".join(panel(k,data[k],heading,note) for k,_,heading,note in TABS)
    return ('<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>BTC · 大额成交后，价格更容易往哪走？</title><style>'+CSS+'</style></head><body><main>'
            '<header class="header"><div class="eyebrow"><b>BTCUSDT　/　6H-2</b><span>2026.12.26　·　历史复盘</span></div>'
            '<h1>大额成交后，价格更容易往哪走？</h1>'
            '<p class="lede">先看两秒内净主动成交额很大、价格却近乎不动的情形。八天成交记录显示，随后五秒更常出现波动，'
            '但在发生波动的窗口中，两组的方向差异很小。</p></header>'
            +controls+content+'<footer><p>两秒净主动额绝对值达到 10 万 USDT 为大额。净买看上涨，净卖看下跌。'
            '正负 0.5 基点内计为近乎不动，1 基点为 0.01%。各卡数值为大额组减一般组。'
            '按是否已移动拆分属于补充检查。窗口有相关性，未计延迟、费用或滑点。</p>'
            '<a href="midpoints.csv">逐窗盘口</a><a href="by_day_side.csv">逐日对照</a>'
            '<a href="../btc-intraday-monitor/docs/runbooks/phase6h_20261226/H2.md">研究方法与限制</a></footer></main></body></html>\n').encode()


def run(record=False):
    content=main_data()
    body=encoded(content)
    locked(DOC/"H2_movement.json",sha256(body).hexdigest(),len(body))
    output(DATA/"reaction.html",render(content),record)


if __name__=="__main__":
    q=argparse.ArgumentParser(allow_abbrev=False)
    q.add_argument("--record",action="store_true")
    run(q.parse_args().record)
