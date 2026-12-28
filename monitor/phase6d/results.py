"""Human-readable reports from the two frozen schedules. Never selects an alert."""
from decimal import Decimal

from .daily import M,date6
from .view import document,fmt,cards,table
from .compare import ratio

NAMES={'flow':'净主动成交异常','price':'仅看价格变化'}
LINK='../../../runtime/phase6d_20261226/'


def signed(v,k=2):
    return fmt(v,'',k,True)


def pc(v):
    return fmt(v,'%')


def span(pair):
    return ' 至 '.join(signed(v,4) for v in pair)


def metric_rows(group):
    for label,s in group:
        for k,title in NAMES.items():
            r=s[k]
            yield [label,title,r['candidates'],r['cooling'],r['budget'],r['sent'],r['scored'],
                   r['hits'],pc(r['precision']),pc(r['coverage']),fmt(r['per_day'],digits=3)]


def mdtable(headers,rows):
    def line(row):
        return '| '+' | '.join(map(str,row))+' |'
    return [line(headers),line(['---']+['---:']*(len(headers)-1)),*map(line,rows)]


def history_report(archive,local,flow):
    c,s,l=archive['calibration'],archive['summary'],local['summary']
    a,b=s['flow'],s['price']
    u,v=l['flow'],l['price']
    g=flow['horizons']['60']
    group=[(y['first'][:7]+' 至 '+y['last'][:7],y) for y in archive['years']]
    group.extend([('合计',s),('小妮首封，单列',l)])
    gate='只进入后续独立验证' if archive['keep'] else '未通过，暂不增加成交提醒'
    out=['# 历史检验 · 成交异常和价格异动，哪种提醒能捕捉更多高波动窗口','',
        f'**研究判断为{gate}。** 在同样的每日上限和最短间隔下，{s["days"]} 天内，成交规则确认了 {a["hits"]} 个高波动窗口，价格规则确认了 {b["hits"]} 个。两者每天平均相差 {signed(s["diff"],4)} 个，95% 区间为 {span(s["ci"])}。区间包含零，现有证据不能确认哪一方有稳定优势。','',
        '## 比较方法','',
        '交易对为 BTCUSDT，使用 U 本位永续。北京时间 2023 年 9 月至 2024 年 8 月为校准期，随后两个年度分别列示。只读本机已核验的一分钟月档。原档没有当时的到达时刻，且样本曾用于 6A，结论属于探索。小妮数据来自每分钟首次公布的记录，另作一次回放，不与月档相加。','',
        '每条规则独立依时间先后选取，每个北京日最多 3 次，间隔至少 60 分钟，跨日继续冷却。当天第一条不要求是最大值。超过上限优先计为已满。两者都对比此前 1,440 分钟的第 99 百分位，至少要有 1,426 个有效值。成交规则看主动买减主动卖成交额的绝对值，价格规则看同分钟收盘除开盘的对数绝对值。遇到小妮数据，要求卡片在分钟结束 T 后不到 60 秒可见，成交规则用当时原标签。','',
        f'从 T 加 1 分钟到 T 加 61 分钟，取连续 61 个一分钟开盘价。相邻对数变动平方和开方再乘 10,000，严格超过 {c["p75"]:.6f} bp 才算高波动。门槛用校准期共 {c["due"]:,} 个到期整点中的 {c["count"]:,} 条完整路径确定，取第 75 百分位。每条提醒在查看结果前就占用名额。路径缺价单列未评，不补价、不退名额。高波动可以向上、向下或反复震荡。','',
        '## 预算相同，实际次数可以不同','',
        *mdtable(['样本','规则','过阈','冷却','已满','模拟提醒','可评','高波动','高波动 / 可评','可评 / 提醒','确认数 / 日'],metric_rows(group)),'',
        '主指标是两个规则在同一北京日确认的高波动数之差，成交减价格。把所有天放回，包括零提醒日。固定 7 天循环分块，成对重采样 5,000 次，种子 20261213。该区间仅描述固定比较在这段样本中的日间不确定性。它不覆盖选规则、调参数、校准以及线上延迟的不确定性。','',
        *mdtable(['样本','可选分钟 / 总分钟','完整路径','高波动分钟','高波动占比','同刻共同缺价','主差 / 日','缺价敏感性 / 日'],
             ([label,f'{x["eligible"]:,} / {x["slots"]:,}',f'{x["scored"]:,}',f'{x["high"]:,}',pc(ratio(x['high'],x['scored'])),
               x['shared_unknown'],signed(x['diff'],4),span(x['bounds'])] for label,x in group)),'',
        '缺价敏感性只表示标签未知带来的变化。同一时刻共用一个结果，差值中抵消。其余缺价窗口按整窗未知给出保守范围，未根据已知片段追认命中。这一范围不反映抽样不确定性。','',
        f'历史中，若把每个可评高波动起点都单独计数，只认同一分钟的提醒，成交覆盖 {a["hits"]:,} / {s["high"]:,}，漏掉 {a["missed_high"]:,}，价格覆盖 {b["hits"]:,} / {s["high"]:,}，漏掉 {b["missed_high"]:,}。连续分钟的未来路径大量重叠，不能把它们视为独立行情或独立交易机会。','',
        '## 顺着主动成交方向看价格','',
        '净买后上涨、净卖后下跌均记顺向。按起止价的简单变动乘以净额方向计算，1 bp 为 0.01%。下表的 5 和 10 bp 是每次假设的往返总成本，直接从每个可评价格变动中扣除。未模拟成交、手续费档位、冲击、资金费、延迟、可成交价和仓位，无法从中推算实际盈利或反向交易价值。','',
        *mdtable(['样本','顺向 / 可评','持平','顺向比例','中位 bp','毛均值 bp','减 5 bp','减 10 bp'],
            ([label,f'{x["positive"]} / {x["scored"]}',x['flat'],pc(x['direction_pct']),signed(x['direction_median']),
              *[signed(x['cost_means'][str(i)]) for i in (0,5,10)]] for label,x in ((k,w['flow']) for k,w in group))),'',
        '## 为什么近期看上去更好','',
        f'小妮 12 月 15 至 25 日的每条规则只有 {u["scored"]} / {u["sent"]} 次可以评分。成交确认 {u["hits"]} 次，价格确认 {v["hits"]} 次。首日仍有预热，近期全部可评分钟中有 {pc(ratio(l["high"],l["scored"]))} 随后出现高波动，历史为 {pc(ratio(s["high"],s["scored"]))}，两段行情的背景明显不同。','',
        f'每日最多 3 次时，近期顺向均值为 {signed(u["cost_means"]["0"])} bp。仅做 60 分钟冷却、不设每日次数上限时，可评 {g["scored"]} 次，均值为 {signed(g["mean"])} bp，中位数为 {signed(g["median"])} bp。两种筛选分开执行，不能根据结果切换口径。','',
        '## 研究门槛','',
        *mdtable(['按事先约定逐项核对','结果'],([text,'通过' if archive['criteria'][k] else '未过'] for k,text in [
           ('both_years','两个年度的成交减价格差值都为正'),('effect','合计每天至少多确认 0.10 个'),
           ('interval','合计差值区间下界大于零'),('coverage','两规则历史可评率均至少 95%'),
           ('precision','成交高波动命中比例不低于价格')])), '',
        '此前 [6A 的 H2](../phase6a_20261225/REPORT.md) 以同类普通分钟作对照，异常后的一小时已实现波动平均多 17.41 bp。本轮把有限的提醒名额交给两种规则分别使用，考察额外提醒价值。普通分钟对照得到的差异不能回答这次比较。没有检验每次波动的提前量，也没有验证盘口失衡或更复杂的联合规则。','',
        f'[预先固定的研究口径](PROTOCOL.md) · [每日与逐次计分 JSON]({LINK}history.json) · [资金分组](FLOW.md) · [研究总览](REPORT.md)']
    return '\n'.join(out)+'\n'


def overview(days,flow,archive,local):
    s,l=archive['summary'],local['summary']
    a,b=s['flow'],s['price']
    h=flow['horizons']['60']
    diff=a['hits']-b['hits']
    decision='保留，继续独立验证' if archive['keep'] else '未通过研究门槛'
    text='<nav><a href="daily.html">逐日回看 ↗</a><a href="#case">成交案例</a><a href="#compare">两年验证</a><a href="#recent">近期差异</a><a href="events.csv">导出全部异常 CSV</a></nav>'
    text+=cards([('北京日 · 首次公布',len(days)),('异常分钟',len(flow['events'])),('冷却后一小时可评',h['scored']),('顺向占比',pc(h['win_pct']))])
    text+=f'<div class="notice"><strong>先用来复盘，方向信号仍待验证。</strong> 小妮记录的异常中，按时间顺序每小时最多保留一次，{h["scored"]} 次可以观察完整一小时，{h["positive"]} 次顺向。平均顺向变动 {signed(h["mean"])} bp，中位数 {signed(h["median"])} bp。1 bp 为 0.01%。</div>'
    text+='<h2 id="case">大额主动买入后，价格也可能回落</h2><p>按入选事件的永续净额绝对值排序，列出最大的五次。右列均为一分钟后开始观察的一小时价格变动，正数表示价格沿主动净额方向移动。点击时间查看当日全图。</p>'
    largest=sorted((x for x in flow['events'] if x['status']=='入选'),key=lambda x:-abs(float(x['perp_net'])))[:5]
    for e in largest:
        t=e['end']-M
        text+=f'<div class="row panel" style="margin-top:8px"><a href="daily.html#d{date6(t)}">{e["minute"]} ↗</a><strong>{e["side"]} {fmt(abs(Decimal(e["perp_net"]))/1000000)} 百万 USDT</strong><span>现货{e["spot"]}</span><strong>{signed(e["outcomes"]["60"].get("direction"))} bp</strong></div>'
    text+='<h2 id="compare">同样每天最多三次，哪条规则抓住更多高波动窗口？</h2><p>两条规则独立依次选取，相邻至少 60 分钟。每条色带表示该年度确认的窗口数，从零开始，同一刻度。高波动指随后一小时的价格路径起伏超过校准期整点样本的第 75 百分位。</p>'
    scale=max(1,max(x[k]['hits'] for x in archive['years'] for k in NAMES))
    for y in archive['years']:
        text+=f'<figure><strong>{y["first"]}　至　{y["last"]}</strong>'
        for key,color in [('flow','#147472'),('price','#41668b')]:
            hit=y[key]['hits']
            text+=f'<div style="display:grid;grid-template-columns:108px 1fr 42px;gap:6px;align-items:center;margin-top:7px"><small>{NAMES[key]}</small><div style="background:#f2f5f6"><div style="width:{hit/scale*100:.3f}%;height:15px;background:{color}"></div></div><strong>{hit}</strong></div>'
        text+='</figure>'
    text+=f'<div class="notice"><strong>{decision}。</strong> 成交规则在 {s["days"]} 天内确认 {a["hits"]} 次，价格规则确认 {b["hits"]} 次，二者相差 {diff:+d} 次。每天平均差 {signed(s["diff"],4)} 个，95% 区间为 {span(s["ci"])}，包含零。尚无证据证明成交规则能稳定增加有效提醒。</div>'
    text+=table(['历史规则','模拟提醒','可评','高波动','命中比例','平均波动 bp'],[[title,s[k]['sent'],s[k]['scored'],s[k]['hits'],pc(s[k]['precision']),fmt(s[k]['rv'])] for k,title in NAMES.items()])
    text+=f'<h3>方向另算</h3><p>沿净额方向观察，历史上 {a["positive"]:,} / {a["scored"]:,} 次顺向，均值 {signed(a["cost_means"]["0"])} bp，中位数 {signed(a["direction_median"])} bp。未模拟成交或费用。两个历史年度已用于早期研究，无法据此认定跟随或反向操作有效。</p>'
    text+=f'<h2 id="recent">为什么不能只看最近 {len(days)} 天</h2><p>小妮在同样上限下两条规则各有 {l["flow"]["scored"]} / {l["flow"]["sent"]} 次可评，成交规则捕捉 {l["flow"]["hits"]} 个高波动窗口，价格规则捕捉 {l["price"]["hits"]} 个。近期所有可评分钟中，高波动占 {pc(ratio(l["high"],l["scored"]))}，两年历史为 {pc(ratio(s["high"],s["scored"]))}。短期结果受行情环境和筛选次数影响很大。</p>'
    text+='<h3>两个数据来源</h3><p>12 月 15 至 25 日仅用小妮首次公布的分钟记录。两年对照使用已核验的事后永续月档。缺失不补零，价格路径中断时不评分。主动净额无法识别账户、开平仓或真实资金流入流出。未对盘口方向做检验。</p>'
    return document('BTC 成交异常有多少参考价值？','2026 年 12 月 15 至 25 日的小妮行情复盘，另用两年历史对比仅看价格的规则。',text)
