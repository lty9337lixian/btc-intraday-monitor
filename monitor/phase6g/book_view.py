"""Self-contained local report. No scripts, credentials or remote dependencies."""
from .base import DATA,strict_json,ensure,check


def fraction(num,den):
    return f"{num}/{den} · {100*num/den:.1f}%" if den else "无样本"


def section(group,label):
    def bar(x,style):
        n,d = x["n"],x["drops"]
        width = 100*d/n if n else 0
        return (f'<div class="line {style}"><div class="rail"><i style="width:{width:.3f}%"></i>'
                f'</div><b>{fraction(d,n)}</b></div>')
    a,b = group["high"],group["normal"]
    gap = (f'{a["pct"]-b["pct"]:+.1f}' if a["n"] and b["n"] else "—")
    return (f'<div class="row"><div>{label}</div><div>{bar(a,"high")}{bar(b,"normal")}</div>'
            f'<div class="gap">{gap}</div></div>')


def render(wide,small):
    tabs,panels = [],[]
    for key,label in (("both","全部方向"),("buy","净主动买入"),("sell","净主动卖出")):
        active = " checked" if key=="both" else ""
        tabs.append(f'<input type="radio" name="side" id="{key}"{active}><label for="{key}">{label}</label>')
        groups = [(d[5:],v["combined"] if key=="both" else v["sides"][key])
                  for d,v in sorted(wide["days"].items())]
        content = "".join(section(g,d) for d,g in groups)
        total = {g:{k:sum(r[g][k] for _,r in groups) for k in ("drops","n","restored")}
                 for g in ("high","normal")}
        for v in total.values():
            v["pct"] = 100*v["drops"]/v["n"] if v["n"] else None
        if key=="both":
            ensure(all(wide["groups"][k][j]==total[k][j] for k in total for j in ("n","drops","restored")),
                   "day counts do not add up")
        content += section(total,"七天")
        recovery = "，".join(k+fraction(total[j]["restored"],total[j]["drops"])
                            for j,k in (("high","高强度组 "),("normal","一般组 ")))
        panels.append(f'<div class="panel {key}">{content}<p>变薄后，第三帧恢复到首帧数量的比例。{recovery}。</p></div>')
    marks = []
    for key,title in (("large","大额净成交"),("small","较小净成交")):
        x = small["groups"][key]
        marks.append(f'<p>{title}　变薄 <strong>{fraction(x["drops"],x["n"])}</strong>　'
                     f'恢复 <strong>{fraction(x["restored"],x["drops"])}</strong></p>')
    r = wide["reasons"]
    return ("""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'">
<title>BTCUSDT · 盘口对照</title><style>
*{box-sizing:border-box}body{background:#f3f5f3;margin:0;color:#1a343d;font:16px/1.65 -apple-system,BlinkMacSystemFont,"PingFang SC",sans-serif;font-variant-numeric:tabular-nums}
main{width:min(880px,94%);margin:3rem auto}section{background:white;border-radius:16px;border:1px solid #dee6e2;padding:clamp(14px,3.3vw,30px);margin:22px 0}
h1,h2{line-height:1.3;margin:.45em 0}h1{font-size:clamp(26px,5vw,40px)}h2{font-size:22px}
p{margin:12px 0}.eyebrow,small{color:#48666d;font-size:14px}.eyebrow{letter-spacing:.09em}strong,a{color:#00685b}
.row,.head{display:grid;grid-template-columns:65px auto 72px;gap:15px;align-items:center;padding:10px 0;border-bottom:1px solid #e4eae6}
.head{font-size:13px;color:#54686f;margin-top:18px}.line{display:grid;grid-template-columns:1fr 144px;gap:16px;align-items:center}
.rail{background:#eff1f2;border-radius:4px;height:9px}.rail i{height:100%;border-radius:4px;display:block}
.high i{background:#007d70}.normal i{background:#8497b8}.normal b{color:#425d87}
.line b,.gap{font-size:14px;text-align:right;font-weight:500}.gap{font-weight:700}
.row:last-of-type{background:#f2f7f5;font-weight:700}.panel{display:none}
#both:checked~.both,#sell:checked~.sell,#buy:checked~.buy{display:block}
input{position:absolute;opacity:0}label{cursor:pointer;display:inline-block;background:#ecf0ef;padding:7px 14px;margin:4px 5px 4px 0;border-radius:8px;font-size:14px}
input:checked+label{color:white;background:#155854}input:focus-visible+label{outline:3px solid #c08426}a{margin-right:12px}
@media(max-width:600px){.row,.head{grid-template-columns:46px auto 40px;gap:4px}.line{grid-template-columns:1fr auto;gap:8px}
.line b,.gap{font-size:12px}label{font-size:13px;padding:7px}main{margin:1.5rem auto}.head div:last-child{font-size:11px}}
</style></head><body><main><div class="eyebrow">BTCUSDT　/　6G-1　/　2026 年 12 月</div>
<h1>成交越集中，挂单越容易变薄吗？</h1>
<p>在七天的可用片段里，高强度成交组更常出现对手侧深度下降。两个组里，这种情况都不到一半。切换买卖方向可以看到各天的差异。</p>
<section><h2>七日快照 · 对手侧可见量下降比例</h2>
<p><small>每秒净主动额绝对值达到 5 万 USDT 为高强度组。每个日期上方为高强度组，下方为一般组。净买看卖方，净卖看买方。日期按 UTC 计算。</small></p>"""
        +"".join(tabs)+'<div class="head"><div>日期</div><div>高强度与一般组 · 变薄次数 / 有效窗口</div><div>差值<br>百分点</div></div>'
        +"".join(panels)
        +f'<p>共 {wide["total"]:,} 个候选窗口，{r["ok"]:,} 个可用。'
         f'{r["missing_or_mistimed"]:,} 个缺帧或超时，{r["unbracketed_or_jump"]:,} 个成交边界或序号不全，'
         f'{r["invalid_frame"]} 个档位异常。</p>'
        +'<small>三次均取各自 ±0.20% 档，间隔约 30 秒。各帧价格范围会移动，不能推断具体订单去向或未来价格。</small></section>'
        +'<section><h2>另一次本地短窗 · 固定价格带</h2>'
        +f'<p>北京时间 12 月 26 日。独立新收 {small["windows"]} 个完整候选窗。按两秒净主动额绝对值 10 万 USDT 分组。取原中价上下 5 基点，第二秒看变薄，第七秒看恢复。</p>'
        +"".join(marks)
        +'<small>恢复只在曾变薄的窗口中计算。与上图的时间尺度和深度范围不同，样本分别保留。</small></section>'
        +'<p><a href="fine.csv">精细逐窗表</a><a href="wide.csv">七日逐窗表</a><a href="../../docs/runbooks/phase6g_20261226/G1.md">方法与局限</a></p>'
        +'</main></body></html>\n').encode()


def build(record=False):
    from .base import DOC
    group = strict_json((DOC/"G1.json").read_bytes())
    wide = strict_json((DATA/"wide.json").read_bytes())
    check(DATA/"book.html",render(wide,group["fine"]),record)
