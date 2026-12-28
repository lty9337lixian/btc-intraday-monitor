"""Static, dependency-free SVG with true minute spacing and a shared price scale."""
from .cases import clock
from .base import M
from .alignment import phase


def candle_plot(case):
    past=case["minute_end"]-5*M
    future=case["start"]
    bars=[(start+j*M,bar) for start,part in ((past,case["past"]),(future,case["future"]))
          for j,bar in enumerate(part)]
    available=[v for _,v in bars if v is not None]
    if not available:
        return '<p>本段价格缺失</p>'
    lo=min(float(v[2]) for v in available)
    hi=max(float(v[1]) for v in available)
    padding=max((hi-lo)*.08,.1)
    low,high=lo-padding,hi+padding
    step=608/((case["end"]-past)/M)
    def y(v):
        return 214-156*(float(v)-low)/(high-low)
    def x(t):
        return 14+(t-past)/M*step
    l=x(case["minute_end"])
    r=x(future)
    label=f'永续分钟K线，前五分钟与后五分钟共用价格轴。可见最低 {lo:,.1f}，最高 {hi:,.1f} USDT'
    parts=[f'<svg viewBox="0 0 720 259" role="img" aria-label="{label}" xmlns="http://www.w3.org/2000/svg">',
           f'<title>{label}</title><rect x="14" y="38" width="{l-14}" height="183" fill="#f1f5f8"/>',
           f'<rect x="{l}" y="38" width="{r-l}" height="183" fill="#fbf0db"/>',
           f'<rect x="{r}" y="38" width="{622-r}" height="183" fill="#eaf5f0"/>',
           '<g font-size="14" font-weight="550" fill="#365363">',
           f'<text x="16" y="24">背景 · {clock(past,"%H:%M")} – {clock(case["minute_end"],"%H:%M")}</text>',
           f'<text x="{r+4}" y="24">结果 S · {clock(future,"%H:%M")} – {clock(case["end"],"%H:%M")}</text>',
           '<text x="709" y="24" text-anchor="end">USDT</text></g>']
    for j in range(5):
        v=high-(high-low)*j/4
        parts.append(f'<path d="M14 {y(v)}H622" stroke="#cddad9" stroke-dasharray="3 4"/>'
                     f'<text x="710" text-anchor="end" y="{y(v)+5}" font-size="14" fill="#465c64">{v:,.1f}</text>')
    parts.append(f'<path d="M{r} 38V221" stroke="#103f46" stroke-width="1.7" stroke-dasharray="5 3"/>')
    center=(l+r)/2
    parts.append(f'<text x="{center}" y="135" text-anchor="middle" font-size="14" fill="#90632a">间隔</text>')
    for i,(t,bar) in enumerate(bars):
        px=x(t)+step/2
        if bar is None:
            parts.append(f'<text x="{px}" y="130" font-size="12" text-anchor="middle">缺</text>')
        else:
            o,h,lw,c=map(float,bar)
            color="#087968" if c>=o else "#bf5937"
            parts.append(f'<g fill="{color}" stroke="{color}"><title>{clock(t,"%H:%M")} 开 {o:,.1f} 高 {h:,.1f} 低 {lw:,.1f} 收 {c:,.1f}</title>'
                         f'<path d="M{px} {y(h)}V{y(lw)}" stroke-width="2"/>'
                         f'<rect x="{px-step*.225}" y="{min(y(o),y(c))}" width="{step*.45}" '
                         f'height="{max(1,abs(y(o)-y(c)))}" rx="1"/></g>')
        if i in (0,2,4,5,7,9):
            parts.append(f'<text x="{px}" y="245" text-anchor="middle" font-size="13" fill="#516a72">{clock(t,"%H:%M")}</text>')
    return "".join(parts)+"</svg>"


def depth_plot(case):
    # Use a separate, enlarged time scale for actual frame timestamps, not their targets.
    t,s=case["t"],case["start"]
    def x(key):
        return 153+3.7*(key-t)/1000
    caption=f'实际盘口时间。事件 T {clock(t)}，结果起点 S {clock(s)}。编号对应下表。'
    parts=[f'<svg viewBox="0 0 560 108" role="img" aria-label="{caption}" xmlns="http://www.w3.org/2000/svg">',
           f'<title>{caption}</title><rect x="16" y="35" width="137" height="39" fill="#ebf2f5"/>',
           f'<rect x="153" y="35" width="{x(s)-153}" height="39" fill="#fbf0db"/>',
           f'<rect x="{x(s)}" y="35" width="{544-x(s)}" height="39" fill="#dcf1ea"/>',
           f'<path d="M153 25V78M{x(s)} 25V78" stroke="#143c45" stroke-width="1.5" stroke-dasharray="4 2"/>',
           '<g fill="#294650" text-anchor="middle" font-size="15">',
           f'<text x="153" y="18">T {clock(t)}</text><text x="{x(s)}" y="18">S {clock(s)}</text>',
           f'<text x="84" y="99">事件前</text><text x="{(153+x(s))/2}" y="99">事件与等待</text>',
           f'<text x="{(544+x(s))/2}" y="99">结果期</text></g>']
    for i,r in enumerate(case["depth"],1):
        group=phase(r,t,s)
        if group=="unknown":
            continue
        px=x(r["stamp"])
        color={"before_t":"#38535b","between":"#946017","result":"#087968"}[group]
        parts.append(f'<g><title>快照 {i} · {clock(r["stamp"])}</title>'
                     f'<circle cx="{px}" cy="54" r="12" fill="{color}"/>'
                     f'<text x="{px}" y="59" fill="white" font-size="15" text-anchor="middle">{i}</text></g>')
    return "".join(parts)+"</svg>"
