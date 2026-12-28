"""Chinese readout and machine-auditable event table."""
import csv
import io
from .view import fmt,money
from .daily import date6

TITLES={'side':'永续方向','spot':'现货与永续','reaction':'当分钟价格反应','tape':'原卡逐笔核验',
        'oi':'15 分钟未平仓量','funding':'资金费率','book':'首封盘口覆盖'}


def export(log):
    buf=io.StringIO(newline='')
    out=csv.writer(buf)
    out.writerow(['分钟开始_北京时间','首封可见_北京时间','永续净额_USDT','P99_USDT','现货净额_USDT',
        '净额方向','现货关系','分钟价格反应','原卡核验','原盘口覆盖','事后OI变化_pct','事后费率_bp',
        '筛选状态','前窗或冷却不明',*[str(h)+'m_'+x for h in (5,15,60) for x in ('状态','顺向变化_bp','实现波动_bp')]])
    for e in log:
        out.writerow([date6(e['end']-60000,'%F %T'),date6(e['visible'],'%F %T.%f')[:-3],
                      *[e[k] for k in ('perp_net','threshold','spot_net','side','spot','reaction','tape',
                                       'book','oi_pct','funding_bp','status','uncertain')],
                      *[e['outcomes'][str(h)].get(k) for h in (5,15,60) for k in ('state','direction','rv')]])
    return buf.getvalue()


def line(label,g):
    return '| '+' | '.join([label,str(g['alerts']),str(g['scored']),str(g['positive']),str(g['flat']),
            fmt(g['win_pct'],'%',1),fmt(g['mean'],'',2,True),fmt(g['median'],'',2,True),fmt(g['rv'])])+' |'


def report(a):
    header=['| 分组 | 样本 | 可评 | 顺向 | 持平 | 顺向占比 | 均值 bp | 中位数 bp | 波动 bp |',
            '|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    out=['# 资金行为与后续价格 · 小妮原卡', '',
        '窗口为北京时间 2026 年 12 月 15 至 25 日。原卡逐分钟公布。用主动买成交额减主动卖成交额衡量哪一边更主动。它无法直接识别资金进出交易所、账户身份、开仓或平仓。','',
        f'含预热和跨日尾部共复算 {a["recalculated"]:,} 张原卡的历史有效数量与异常门槛。研究期共有 {len(a["events"])} 个异常分钟，首个合格异常入选后冷却 60 分钟。冷却过滤 {a["counts"].get("冷却",0)} 个，迟到 {a["counts"].get("迟到",0)} 个。每个入选时点在查看事后价格之前确定。','',
        '## 从公布之后再观察','',
        'T 为事件分钟结束，起点取 T 加 1 分钟开始的首封开盘价，观察 5、15、60 分钟。净买后上涨、净卖后下跌都记作顺向。波动是整条路径相邻开盘对数收益平方和的平方根。1 bp 等于 0.01%。路径缺一根不计分，均值按未舍入结果计算。','',*header]
    for h,g in a['horizons'].items():out.append(line(h+' 分钟',g))
    out.extend([line('60 分钟，剔除前窗或冷却不明',a['certain_only']),line('60 分钟，全部含重叠',a['all_overlapping']),'',
        f'有 {a["prior_uncertain"]} 个入选时点的前 59 分钟不完整或受更早缺卡影响。对缺卡和未知时点同时保留有、无异常时可能的冷却结束时间，直到分支重新一致。上表另列剔除这些时点的敏感性。最后一行保留重叠，同一段行情可能被算多次。','',
        '## 同一批异常按不同特征分组','',
        '各组按 60 分钟结果计算。每种分法重复观察同一批事件，不能把各行相加。无记录与部分聚合单列。没有将最好的组用作制定新信号的依据。','',*header])
    for k,group in a['groups'].items():
        for label,g in group.items():out.append(line(TITLES[k]+' · '+label,g))
    out.extend(['',f'在全部异常中，{a["context_all"]} 个有未平仓量差分。12 月 20 至 25 日只在异常发生时取当期与 15 分钟前的存量，以及当期资金费率。每个参考点只允许交易所时间不晚于该点且向前不到 120 秒、ready 在其后 15 秒内或更早的记录。5A 没有最终提交上界的独立见证，未将它们用于实时筛选或方向检验。更早的原卡样本没有这组信息。盘口覆盖来自旧版封存样本，仅反映能否还原 60 秒，不能代表买卖盘倾向。','',
        '现货方向按对应分钟主动净额的正负确定。价格反应比较当分钟开收价方向与永续主动净额方向。原卡逐笔核验沿用原标签，聚合可用仍可能伴有跳号或后续修订。结果为价格变化，未计交易成本与可成交性。','',
        '## 逐个核对最大的五个已入选异常','','| 分钟开始 | 方向 | 永续净额，百万 USDT | 现货 | 60 分钟顺向 bp | 波动 bp |','|---|---|---:|---|---:|---:|'])
    for e in sorted((e for e in a['events'] if e['status']=='入选'),key=lambda e:-abs(float(e['perp_net'])))[:5]:
        g=e['outcomes']['60']
        out.append('| '+' | '.join([e['minute'],e['side'],money(e['perp_net']),e['spot'],fmt(g.get('direction'),'',2,True),fmt(g.get('rv'))])+' |')
    out.extend(['','缺少完整一小时路径的已入选分钟包括 '+('、'.join(e['minute'] for e in a['events'] if e['status']=='入选' and e['outcomes']['60']['state']!='scored') or '无')+'。详见[全部异常明细](../../../runtime/phase6d_20261226/events.csv)。','',
        '币安字段定义可查[现货 K 线](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market)及[永续与未平仓量](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)。'])
    return '\n'.join(out)+'\n'
