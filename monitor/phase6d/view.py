"""Self-contained local HTML. No URL requests, tracking, JS, account or private diary."""
from html import escape
from decimal import Decimal as D
from .daily import M,DAY6,hh,date6

BASE_CSS="""
*{box-sizing:border-box}body{margin:0;background:#f4f6f6;color:#132f3b;font:15px/1.7 -apple-system,BlinkMacSystemFont,"PingFang SC",sans-serif;font-variant-numeric:tabular-nums}main{width:min(1120px,94%);margin:auto;padding:34px 0 90px}h1,h2,h3,p{margin:0}h1{font-size:clamp(27px,4.4vw,42px);letter-spacing:-.8px;line-height:1.35;margin:13px 0}h2{font-size:22px;margin:28px 0 13px}h3{font-size:16px;margin:20px 0 10px}header{border-top:4px solid #146e70;padding:19px 0 12px}header small{font-weight:750;color:#146e70;letter-spacing:1px}small,.muted,figcaption{color:#506876;font-size:13px}p{max-width:82ch}a{color:#075f67;text-decoration-thickness:1px;text-underline-offset:3px}nav{display:flex;gap:8px;flex-wrap:wrap;margin:14px 0 20px}nav a{display:block;background:white;border:1px solid #d5e0e1;padding:5px 12px;border-radius:8px;text-decoration:none}nav a:hover,nav a:focus-visible{background:#d7efea}.metrics{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:16px 0}.metrics div,article,figure,.panel{background:white;border:1px solid #dce5e7;border-radius:13px;padding:18px}article{margin-top:18px;scroll-margin:16px}article:target{border-color:#137f77;box-shadow:0 0 0 2px #137f7730}article h2{margin:0}article .metrics div{background:#f7f9fa;border:0}strong{font-weight:700}.metrics strong{display:block;font-size:clamp(19px,2.1vw,28px);line-height:1.5;overflow-wrap:anywhere}figure{margin:16px 0 0;padding:12px}svg{display:block;width:100%;height:auto}.scroll{overflow:auto;border-radius:9px;border:1px solid #dce5e7;background:white}table{width:100%;font-size:14px;border-collapse:collapse;white-space:nowrap}th,td{padding:9px 13px;text-align:right;border-bottom:1px solid #e8eeef}th:first-child,td:first-child{text-align:left}thead{background:#e8eff0;color:#294650}tbody tr:hover{background:#f0f8f8}tr:last-child td{border-bottom:0}summary{cursor:pointer;font-weight:650;padding:12px 0;color:#0b5961}.notice{background:#e0efed;border-left:4px solid #18857e;padding:13px 18px;margin:14px 0;border-radius:4px 10px 10px 4px}footer{font-size:13px;color:#506876;margin-top:23px} .row{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap}.up{color:#007667}.down{color:#ad4926} @media(max-width:780px){.metrics{grid-template-columns:1fr 1fr;gap:7px}.metrics div,article,figure{padding:10px}main{padding-top:14px}.graph{overflow-x:auto}.graph svg{min-width:700px}} @media print{article{break-before:page}nav{display:none}body{background:white}main{width:100%}}
"""


def document(title,desc,body):
    return '<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src \'none\'; style-src \'unsafe-inline\'; base-uri \'none\'; form-action \'none\'"><title>'+escape(title)+'</title><style>'+BASE_CSS+'</style></head><body><main id="top"><header><small>BTCUSDT　 /　 日内监控　·　研究版 6D　 /　 北京时间</small><h1>'+escape(title)+'</h1><p>'+escape(desc)+'</p></header>'+body+'<footer>离线研究快照　·　2026 年 12 月 26 日生成　·　不接账户，不执行交易。　<a href="#top">返回页首 ↑</a></footer></main></body></html>'


def fmt(n,unit='',digits=2,sign=False):
    if n is None:return '—'
    return format(D(str(n)),('+' if sign else '')+',.'+str(digits)+'f')+unit


def money(n):
    return fmt(D(n)/1000000,'',2,True) if n is not None else '—'


def cards(pairs):
    return '<div class="metrics">'+''.join('<div><small>'+escape(label)+'</small><strong>'+escape(str(value))+'</strong></div>' for label,value in pairs)+'</div>'


def table(head,rows):
    return '<div class="scroll"><table><thead><tr>'+''.join('<th>'+escape(str(h))+'</th>' for h in head)+'</tr></thead><tbody>'+''.join('<tr>'+''.join('<td>'+escape(str(x))+'</td>' for x in row)+'</tr>' for row in rows)+'</tbody></table></div>'


def chart(rows,start):
    xs=[rows.get(t) for t in range(start+M,start+DAY6+M,M)]
    close=[float(r[5][2]) if r and r[5][0] else None for r in xs]
    vals=[v for v in close if v is not None]
    if not vals:return '<p>当日没有可用的永续价格。</p>'
    low,high=min(vals),max(vals)
    def y(v):return 30+145*(high-v)/(high-low) if high!=low else 100
    parts=['<figure><div class="graph"><svg viewBox="0 0 1000 214" role="img" aria-label="永续分钟收盘价与主动成交异动">']
    for v in ([high,(low+high)/2,low] if high!=low else [low]):
        parts.append(f'<path d="M84 {y(v):.1f}H974" stroke="#dce4e7"/><text x="2" y="{y(v)+5:.1f}" font-size="13" fill="#455c66">{v:,.2f}</text>')
    for i in range(0,25,4):
        parts.append(f'<text x="{84+i/24*890:.1f}" y="204" text-anchor="middle" fill="#455c66" font-size="13">{i:02d}:00</text>')
    line=[]
    dots=[]
    for i,v in enumerate(close):
        x=84+i/1440*890
        if v is None:
            parts.append(f'<path d="M{x:.1f} 27v150" stroke="#c5a155" stroke-width="1.5"/>')
            continue
        line.append(('L' if i and close[i-1] is not None else 'M')+f'{x:.1f} {y(v):.1f}')
        r=xs[i]
        if r[2] in ('buy','sell'):
            color='#008778' if r[2]=='buy' else '#ce582b'
            dots.append(f'<circle cx="{x:.1f}" cy="{y(v):.1f}" r="4.2" fill="{color}" stroke="white"><title>{hh(r[0]-M)}　主动净额 {money(r[5][5])} 百万 USDT</title></circle>')
    return ''.join(parts)+'<path fill="none" stroke="#244e69" stroke-width="1.55" d="'+' '.join(line)+'"/>'+''.join(dots)+'</svg></div><figcaption>永续分钟收盘价（USDT）　<span class="up">● 主动净买异常</span>　<span class="down">● 主动净卖异常</span>　金色竖线为缺价。横轴按分钟开始时刻。</figcaption></figure>'


def daypage(days,rows):
    if any(d["asof"] is not None for d in days):
        raise ValueError("本页面仅接受整日快照，不能混用时点回放")
    text='<nav>'+''.join(f'<a href="#d{d["day"]}">{d["day"][5:]}</a>' for d in reversed(days))+'</nav>'
    text+='<div class="notice">数字来自首次发布的分钟卡。金额单位为百万 USDT，正值表示主动买入较多，负值表示主动卖出较多。没有数据的地方保留空缺，展开异常分钟可查原公布时刻。日内涨跌只看首尾价格。</div>'
    text+=table(['北京日','卡片','有效永续分钟','首尾涨跌','永续净额','现货净额','净买异常','净卖异常','预热','未知','无成交','缺卡'],
        [[d['day'],d['shown'],d['perp']['minutes'],fmt(d['perp']['change_pct'],'%',2,True),money(d['perp']['net']),money(d['spot']['net']),*[d['status'].get(k,0) for k in ('buy','sell','warming','unknown','empty')],d['missing']] for d in reversed(days)])
    for d in reversed(days):
        p,s=d['perp'],d['spot']
        a=d['start']
        text+=f'<article id="d{d["day"]}"><div class="row"><h2>{d["day"]}</h2><a href="#top">日期索引 ↑</a></div>'
        text+=cards([('永续首尾涨跌',fmt(p['change_pct'],'%',2,True)),('永续净额 · 百万',money(p['net'])),('现货净额 · 百万',money(s['net'])),('异常分钟 / 可判',str(d['events'])+' / '+str(d['ready']))])
        text+=chart(rows,a)
        text+='<h3>当日已记录的成交</h3>'+table(['市场','首分钟开盘','末分钟收盘','主动买额','主动卖额','成交笔数','可用分钟','无成交','未知','原卡逐笔核验分钟'],
            [[name,fmt(f['first']),fmt(f['last']),money(f['buy']),money(D(f['quote'])-D(f['buy'])) if f['buy'] is not None else '—',fmt(f['count'],digits=0),f['minutes'],f['empty'],f['unknown'],f['verified']] for name,f in [('永续',p),('现货',s)]])
        text+=f'<p class="muted">仅汇总有成交且有价格的分钟。共 {d["shown"]} 张首封，{d["missing"]} 分钟缺卡，永续 {d["unknown"]} 分钟未知，{d["perp"]["empty"]} 分钟无成交，{d["status"].get("warming",0)} 分钟预热。逐笔核验沿用原卡标签。</p>'
        events=[rows[t] for t in range(a+M,a+DAY6+M,M) if t in rows and rows[t][2] in ('buy','sell')]
        text+=f'<details><summary>展开 {len(events)} 个异常分钟，按当时的先后顺序查看</summary>'
        text+=table(['开始','公布时间','方向','永续净额','当时门槛','现货净额','现货方向','永续核验'],
            [[hh(t-M),date6(v,'%m-%d %H:%M:%S.%f')[:-3],'净买' if side=='buy' else '净卖',money(p[5]),fmt(D(cut)/1000000),money(s[5]) if s[0] else '—',
             ('无成交' if s[0]==0 else '缺失' if not s[0] else '持平' if D(s[5])==0 else '同向' if D(s[5])*D(p[5])>0 else '异向'),
             '通过' if p[6]=='verified' else '仅聚合'] for t,v,side,cut,n,p,s,*rest in events])
        text+='</details></article>'
    return document('BTC 每日行情复盘','2026 年 12 月 15 日至 25 日。选择日期，查看当天价格、主动成交和异常记录。异常指永续主动净额绝对值超过此前 24 小时的第 99 百分位，至少需要 1,426 个有效分钟。',text)
