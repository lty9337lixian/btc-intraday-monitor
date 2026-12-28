(() => {
'use strict';
const $ = id => document.getElementById(id);
const key = document.querySelector('meta[name="review-key"]')?.content;
const snapshot = $('review-snapshot');
const offline = !!snapshot;
const M = 60000, DAY = 1440*M, OFFSET = 480*M;
const colors = {buy:'#087660',sell:'#bd532d'};
const trades = {none:'没有交易',followed:'遵守规则',breach:'违反规则'};
const verdicts = {yes:'符合',no:'不符合',unsure:'证据不足'};
const reasons = {matched:'逐笔连续相符',jump_equal:'编号跳跃，汇总相符',different:'首封汇总有差异',
                 pending:'尚待核对',clock:'时钟未就绪',startup:'启动交接',boundary:'缺少边界'};
let page, busy = false, viewVersion = 0, reveal = false, active = null, direction = 'all', pin = null;
let resizeTimer, chartObserver, noticeTimer;
const drafts = new Map();
const esc = x => String(x ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[c]));
const iso = t => new Date(t + OFFSET).toISOString();
const hm = t => iso(t).slice(11,16);
const short = t => iso(t).slice(5,10).replace('-','/') + ' ' + hm(t);
const exact = t => short(t) + iso(t).slice(16,23);
const nextDate = d => new Date(Date.parse(d+'T00:00:00Z')+DAY).toISOString().slice(0,10);
const dayName = day => `${Number(day.slice(5,7))} 月 ${Number(day.slice(8))} 日`;
const weekday = day => '周' + '日一二三四五六'[new Date(day+'T00:00:00Z').getUTCDay()];
const sign = x => Number(x) > 0 ? '+' : '';
const val = (x,n=0) => x == null ? '—' : Number(x).toLocaleString('en-US',{minimumFractionDigits:n, maximumFractionDigits:n});
const usd = (x,n=1) => x == null ? '—' : val(x,n);
const pct = x => x == null ? '—' : sign(x)+val(x,2)+'%';
const flow = x => x == null ? '—' : sign(x)+(Math.abs(x)>=10000?val(x/10000,0)+' 万':val(x,0));
const turns = x => x == null ? '—' : Math.abs(x)>=1e8?val(x/1e8,2)+' 亿':flow(x).replace('+','');
const tone = x => x == null || Number(x)===0 ? '' : Number(x)>0?'buy':'sell';
const fg = (x,fmt=flow) => `<span class="${tone(x)}">${fmt(x)}</span>`;
const showNum = n => n == null?'—':val(n);
const dayEnd = t => t===page.midnight+DAY?'24:00':hm(t);
const stat = (label,value) => `<div class="stat"><span>${label}</span><b>${value}</b></div>`;
const detail = (k,v) => `<div class="row detail"><span>${k}</span><b>${v}</b></div>`;
const tag = (text,cls='') => `<span class="tag ${cls}">${text}</span>`;
const panel = (heading,caption='') => `<div class="row panel-title"><h2>${heading}</h2>${caption}</div>`;
function note(msg, error=false) {
    clearTimeout(noticeTimer);
    const box=$('notice');
    box.hidden=!msg;
    box.textContent=msg;
    box.className=error?'error':'';
    if (!error && msg) noticeTimer=setTimeout(()=>{box.hidden=true},4500);
}
async function request(path,body) {
    const opts={headers:{'X-Review-Key':key},cache:'no-store',referrerPolicy:'same-origin'};
    if (body!=null) {
        opts.method='POST';
        opts.headers['Content-Type']='application/json';
        opts.body=body;
    }
    const r=await fetch(path,opts);
    if (!r.ok) {
        let msg='本机服务暂不可用，请检查启动窗口。';
        try { msg=(await r.json()).error || msg; } catch (_) {}
        throw new Error(msg);
    }
    return r;
}
function draftKey() { return [page.day,page.mode,page.first_cutoff].join('/'); }
function remember(field) {
    const form=field.closest('form[data-kind]');
    if (!form || !field.name || !page || offline) return;
    delete form.dataset.req;
    const scope=draftKey(), values=drafts.get(scope)||{};
    const edited=values[form.dataset.kind]??={};
    edited[field.name]=field.value;
    drafts.set(scope,values);
}
function fill() {
    for (const form of document.querySelectorAll('#notes form[data-kind]')) {
        const fields=drafts.get(draftKey())?.[form.dataset.kind]||{};
        for (const [name, value] of Object.entries(fields)) {
            if (form.elements.namedItem(name)) form.elements.namedItem(name).value=value;
        }
    }
}
function current(visible=reveal) {
    const opt={day:page.day,mode:page.mode,reveal:visible?'1':'0'};
    if(page.mode==='first') opt.at=page.first_cutoff;
    return opt;
}
async function load(opt={}, target=null, keep=false) {
    if (offline) return;
    const version=++viewVersion;
    if (!keep) { active=null; direction='all'; pin=null; }
    $('content').setAttribute('aria-busy','true');
    $('content').inert=true;
    $('heading').inert=true;
    try {
        const r=await request('/api/day?'+new URLSearchParams(opt));
        const data=await r.json();
        if(version!==viewVersion) return;
        page=data;
        reveal=opt.reveal==='1';
        render();
        note('');
        if(target) $(target)?.scrollIntoView({block:'start'});
        else if (!keep) window.scrollTo(0,0);
        return true;
    } catch (e) {
        if (version!==viewVersion) return;
        note(e.message,true);
        if (page) heading();
        else $('content').innerHTML='<p class="waiting">请检查复盘服务窗口，重新载入此页。</p>';
    } finally {
        if(version===viewVersion) {
            $('content').setAttribute('aria-busy','false');
            $('content').inert=false;
            $('heading').inert=false;
        }
    }
}
function heading() {
    const p=page, isFinal=p.mode==='final';
    const name=`${dayName(p.day)} <span>${weekday(p.day)}</span>`;
    const badge=p.slots<1440?tag('非完整采样日','amber'):'';
    const heading=`<div class="eyebrow">2026 年 · BTCUSDT 永续 · 北京时间</div>`;
    document.title=`${p.day} · BTC 日内手记`;
    if (offline) {
        $('offline').textContent='静态样页';
        $('heading').innerHTML=`<div class="topline"><div>${heading}<h1>${name}</h1></div>
          <div class="demo">事后公开定稿 · 异动沿用当时首封<br>双击项目中的 <b>daily-review.command</b> 选日、回放和记录</div></div>`;
        return;
    }
    $('backup-open').hidden=false;
    const days=Object.keys(p.calendar), i=days.indexOf(p.day);
    const queue=p.journal.due_days;
    const dt=t=>iso(t).slice(0,23);
    $('heading').innerHTML=`<div class="topline">
        <div>${heading}
          <div class="pickday">
            <button type="button" class="arrow" data-day="${days[i-1]||''}" ${i===0?'disabled':''} aria-label="前一天">‹</button>
            <label class="day-picker"><h1>${name}</h1>
              <select id="day" aria-label="选择复盘日期">${days.map(d=>`<option value="${d}" ${d===p.day?'selected':''}>${d} · ${weekday(d)}</option>`).join('')}</select>
            </label>
            <button type="button" class="arrow" data-day="${days[i+1]||''}" ${i===days.length-1?'disabled':''} aria-label="后一天">›</button>
            ${badge}
          </div>
        </div>
        <div class="controls">
          <div class="seg" aria-label="行情版本">
            <button id="first" aria-pressed="${!isFinal}">当时首封</button>
            <button id="final" aria-pressed="${isFinal}">事后定稿</button>
          </div>
          ${isFinal?'<span class="sub">后验公开分钟线 · 首封异动保留原判</span>':`<button id="time-toggle" type="button" class="quiet" aria-expanded="false">截至 ${short(p.first_cutoff)}${iso(p.first_cutoff).slice(16,p.first_cutoff%1000?23:19)}　⌄</button>`}
        </div>
      </div>
      ${isFinal?'':`<form id="time-panel" class="time-panel" hidden>
        <label>北京时点 <input type="datetime-local" name="at" step="0.001" required min="${dt(p.sample_start)}" max="${dt(p.asof)}" value="${dt(p.first_cutoff)}"></label>
        <button class="primary">按此时回放</button>
        <div class="quick">
          ${p.midnight+DAY<=p.asof?`<button type="button" data-time="${p.midnight+DAY}">当日结束</button>`:''}
          <button type="button" data-time="${Math.min(p.asof,p.sample_stop+M)}">等末卡公布</button>
          ${p.sample_stop+90*M<=p.asof?`<button type="button" data-time="${p.sample_stop+90*M}">再看 90 分钟后</button>`:''}
          <button type="button" data-time="${p.asof}">样本截止</button>
        </div>
        <span class="sub">只显示当时已公布的卡。跨日后仅更新本日异动的后续观察。</span>
      </form>`}
      ${queue.length?`<div class="queue">已有 ${queue.length} 天的判断待核对 ${queue.map(d=>`<button data-queue="${d}">${dayName(d)} →</button>`).join('')}</div>`:''}`;
}
function hero() {
    const p=page, m=p.markets.perp;
    const complete=m.minutes===1440, first=p.mode==='first';
    const limits=`${hm(p.sample_start)}–${p.chart.length?dayEnd(p.chart.at(-1)[0]+M):'尚无已到期分钟'}`;
    const stamp=first?'原卡收盘':'公开定稿';
    const extreme=(field)=>m[field]?`${usd(m[field].value)} <small>${hm(m[field].start)}</small>`:'—';
    const wave=(x,label)=>x?`<div class="wave"><span>${label}</span><strong>${fg(x.pct,pct)}</strong>
       <small>${hm(x.start)}–${dayEnd(x.end)} · 净额 ${flow(x.net)}</small></div>`:'';
    return `<section class="card hero" aria-label="永续行情概览">
      <div class="row"><div class="market">BTC<span> / USDT</span></div>${tag(`${stamp} · ${limits}`)}</div>
      <div class="price"><strong>${usd(m.close)}</strong>${m.pct!=null?`<span class="delta ${tone(m.pct)}">${pct(m.pct)}</span>`:''}
        <span class="sub">${complete?'全日变动':'区间变动'}</span></div>
      <div class="statline">${stat('区间开盘',usd(m.open))}${stat(first?'分钟收盘最高':'最高价',extreme('high'))}${stat(first?'分钟收盘最低':'最低价',extreme('low'))}</div>
      ${complete?'':`<p class="attention">${val(m.minutes)} / 1,440 分钟可见。${p.slots<1440?'样本仅覆盖本日部分时段。':''}${p.due>m.minutes?'缺失处断线，净额只汇总可用分钟。':''}区间数据不可代替全天。</p>`}
      <div id="chart" class="chart" role="group" aria-label="永续分钟收盘价与主动净额，左右键逐分钟移动" tabindex="0"></div>
      <div class="row legend"><div><span class="buy">▲</span> 首封净买　<span class="sell">▼</span> 首封净卖</div><span>下图仅显示完整 15 分钟的永续主动净额</span></div>
      ${p.swings.best?`<div class="waves">${wave(p.swings.best,'最强 60 分钟')}${wave(p.swings.worst,'最弱 60 分钟')}</div>
      <p class="fine">仅在当前可见范围内滚动比较，按连续 60 分钟的开盘到收盘计算。</p>`:'<p class="fine">收齐连续 60 分钟后可比较区间涨跌。</p>'}
    </section>`;
}
function timeline() {
    const p=page;
    const rows=p.events.filter(e=>direction==='all'||e.side===direction);
    return `${panel('异动时间线',tag(`首封 ${p.events.length} 次`))}
      <div class="row filter">
        <div class="seg tiny">${[['all','全部'],['buy','净买 '+(p.statuses.buy||0)],['sell','净卖 '+(p.statuses.sell||0)]].map(([key,label])=>`<button data-filter="${key}" aria-pressed="${direction===key}">${label}</button>`).join('')}</div>
        <span class="sub">USDT</span>
      </div>
      <div class="event-head"><span>分钟起点</span><span>永续净额</span><span>当分钟</span></div>
      <div id="event-scroll">${rows.map(e=>`<div class="event-wrap ${active===e.start?'active':''}" id="wrap-${e.start}">
          <button class="event" data-event="${e.start}" aria-expanded="${active===e.start}">
            <span><i class="${e.side}">${e.side==='buy'?'▲':'▼'}</i> ${hm(e.start)}</span><b class="${e.side}">${flow(e.net)}</b>${fg(e.pct,pct)}
          </button>
          ${active===e.start?`<div class="event-detail">
            ${detail('现货净额',fg(e.spot_net))}
            ${detail('永续成交',val(e.count)+' 笔')}
            ${detail('前 24 小时阈值',flow(e.threshold).replace('+',''))}
            ${detail('首封盘口',e.book_seconds+' / 60 秒')}
            <p>${reasons[e.reason]||'证据不足'} · ${exact(e.visible).split(' ')[1]} 可见</p>
            ${offline?'':`<button class="text-button" data-time="${e.visible}">回到这张卡公布时 →</button>`}
          </div>`:''}
        </div>`).join('')||`<p class="empty">${p.eligible?'这个范围内没有匹配的首封异动。':p.statuses.warming?'基准仍在预热，尚无可判定分钟。':'暂无可判定的分钟。'}</p>`}</div>
      <p class="fine">${p.eligible?`已判定 ${val(p.eligible)} 分钟。`:'可判定分钟为 0。'}永续主动净额绝对值超过此前 24 小时的第 99 百分位时标记。点开一行查看当时证据。</p>`;
}
function draw() {
    const host=$('chart');
    if (!host) return;
    const p=page, data=p.chart, known=data.filter(r=>r[1]!=null);
    if(!known.length) {
        host.innerHTML='<div class="empty">暂无可见的分钟收盘价</div>';
        return;
    }
    const w=Math.max(host.clientWidth,230), narrow=w<520;
    const h=narrow?235:278, top=18, bottom=h-77, x0=4, x1=w-(narrow?48:62), mid=h-47;
    const min=Math.min(...known.map(r=>Number(r[1]))),max=Math.max(...known.map(r=>Number(r[1])));
    const margin=Math.max((max-min)*.08,.1),lo=min-margin,hi=max+margin;
    const x=t=>x0+(t-p.midnight+M*.5)/DAY*(x1-x0);
    const y=v=>top+(hi-Number(v))/(hi-lo)*(bottom-top);
    const line=(a,b,c,d,cls='guide')=>`<line x1="${a}" y1="${b}" x2="${c}" y2="${d}" class="${cls}"/>`;
    const text=(a,b,s,anchor='start')=>`<text x="${a}" y="${b}" text-anchor="${anchor}">${s}</text>`;
    const path=v=>v.toFixed(2);
    let svg=`<svg viewBox="0 0 ${w} ${h}" width="${w}" height="${h}" role="img" aria-label="永续分钟收盘走势，价格单位 USDT">
       <defs><linearGradient id="wash" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#2b8f87" stop-opacity=".19"/><stop offset="100%" stop-color="#2b8f87" stop-opacity=".02"/></linearGradient></defs>`;
    for(let i=0;i<=4;i++){
        const v=lo+(hi-lo)*i/4;
        svg+=line(x0,y(v),x1,y(v))+text(w-1,y(v)+4,val(v,hi-lo<6?1:0),'end');
    }
    for(const hour of narrow?[0,6,12,18,24]:[0,4,8,12,16,20,24]){
        const a=x0+hour/24*(x1-x0);
        svg+=text(a,h-4,String(hour).padStart(2,'0')+':00',hour===0?'start':hour===24?'end':'middle');
    }
    let prev=null, segment=[];
    function flush() {
        if (!segment.length) return;
        const d='M'+segment.map(([a,b])=>`${path(a)},${path(b)}`).join(' L');
        svg+=`<path d="${d} L${path(segment.at(-1)[0])},${bottom} H${path(segment[0][0])} Z" fill="url(#wash)"/>
              <path d="${d}" fill="none" stroke="#164e53" stroke-width="1.65" stroke-linejoin="round"/>`;
        if (segment.length===1) svg+=`<circle cx="${segment[0][0]}" cy="${segment[0][1]}" r="2.5" fill="#164e53"/>`;
        segment=[];
    }
    const buckets=new Map(), prices=new Map();
    for (const [t,close,net] of data) {
        if (close==null || prev!==t-M) flush();
        if (close!=null) {
            segment.push([x(t),y(close)]);
            prices.set(t,close);
            const start=Math.floor(t/(15*M))*15*M;
            if(!buckets.has(start)) buckets.set(start,{n:0,net:0});
            const b=buckets.get(start);
            if(net!=null) { b.net+=Number(net); b.n++; }
        }
        prev=t;
    }
    flush();
    const bars=[...buckets].filter(([,b])=>b.n===15);
    const big=Math.max(1,...bars.map(([,b])=>Math.abs(b.net)));
    svg+=line(x0,mid,x1,mid);
    for (const [t,b] of bars) {
        const size=Math.max(1,Math.abs(b.net)/big*21);
        const width=(x1-x0)/96;
        svg+=`<rect x="${x(t)-width/30+.5}" y="${b.net>=0?mid-size:mid}" width="${Math.max(1,width-1)}" height="${size}" rx=".6" fill="${b.net>=0?colors.buy:colors.sell}" opacity=".67"/>`;
    }
    svg+=text(w-1,mid+4,'净额','end');
    for (const e of p.events) {
        if (!prices.has(e.start)) continue;
        const a=x(e.start),b=y(prices.get(e.start)),d=e.side==='buy'?1:-1;
        svg+=`<path d="M ${a} ${b+3*d} l -5 ${9*d} h 10 z" fill="${colors[e.side]}" stroke="white" stroke-width="1"/>`;
    }
    const last=known.at(-1);
    svg+=`<circle cx="${x(last[0])}" cy="${y(last[1])}" r="3.5" stroke="white" stroke-width="1.4" fill="#164e53"/>
          <g id="pointer" opacity="0"><line id="cross" y1="${top}" y2="${mid+23}" stroke="#809792" stroke-dasharray="3 3"/>
          <circle id="mark" r="4.5" fill="#143c42" stroke="white" stroke-width="2"/></g></svg>`;
    host.innerHTML=svg+'<div id="tooltip" hidden></div>';
    const px = t => data[Math.round((t-data[0][0])/M)];
    function cursor(t) {
        const r=px(t), tip=$('tooltip'), point=$('pointer');
        if(t==null||!r){tip.hidden=true; point.style.display='none';return;}
        const [when,price,net,spot]=r,a=x(when);
        tip.hidden=false;
        tip.innerHTML=`<b>${hm(when)}　${usd(price)}</b><br>永续净额 ${fg(net)}<br>现货净额 ${fg(spot)}`;
        tip.style.left=Math.max(0,Math.min(w-tip.offsetWidth,a+tip.offsetWidth+15>w?a-tip.offsetWidth-10:a+12))+'px';
        point.setAttribute('opacity','1'); point.style.display='';
        $('cross').setAttribute('x1',a);
        $('cross').setAttribute('x2',a);
        $('mark').style.display=price==null?'none':'';
        $('mark').setAttribute('cx',a);
        if(price!=null) $('mark').setAttribute('cy',y(price));
    }
    const when=ev=>{
        const client=ev.clientX-host.getBoundingClientRect().left;
        return p.midnight+Math.floor((client-x0)/(x1-x0)*1440)*M;
    };
    host.onpointermove=e=>{ if (e.pointerType==='mouse') cursor(when(e)); };
    host.onpointerleave=()=>cursor(pin);
    host.onclick=e=>{
        const t=when(e);
        const nearest=p.events.slice().sort((a,b)=>Math.abs(a.start-t)-Math.abs(b.start-t))[0];
        if(nearest && Math.abs(x(nearest.start)-x(t))<6) return selectEvent(nearest.start,true);
        pin=t===pin||!px(t)?null:t;
        cursor(pin);
    };
    host.onkeydown=e=>{
        if(e.key==='Escape') {pin=null;cursor(null);return;}
        if(!['ArrowLeft','ArrowRight'].includes(e.key)) return;
        e.preventDefault();
        const candidate=(pin??last[0])+(e.key==='ArrowLeft'?-1:1)*M;
        pin=Math.min(data.at(-1)[0],Math.max(data[0][0],candidate));
        cursor(pin);
    };
    cursor(pin);
}
function selectEvent(t,fromChart=false) {
    active=active===t?null:t;
    pin=active;
    if(fromChart) direction='all';
    const position=$('event-scroll').scrollTop;
    $('moves').innerHTML=timeline();
    $('event-scroll').scrollTop=position;
    draw();
    if(active!=null) {
        const wrap=$('wrap-'+t), list=$('event-scroll');
        const rect=wrap.getBoundingClientRect(), box=list.getBoundingClientRect();
        if(rect.top<box.top||rect.bottom>box.bottom) list.scrollTop+=rect.top-box.top-5;
        if(fromChart && window.innerWidth<860) $('moves').scrollIntoView({block:'start'});
    }
}
function finance() {
    const p=page, m=p.markets, bk=p.book;
    const row=(label,k,fmt)=>`<tr><th>${label}</th><td>${fmt(m.perp[k])}</td><td>${fmt(m.spot[k])}</td></tr>`;
    return `<section class="card">
      ${panel('价量与资金',tag(p.mode==='first'?'当时首封':'事后定稿'))}
      <table class="numbers"><thead><tr><th>单位 USDT</th><th>永续</th><th>现货</th></tr></thead><tbody>
      ${row('可用分钟','minutes',showNum)}
      ${row('区间涨跌','pct',x=>fg(x,pct))}
      ${row('成交笔数','count',showNum)}
      ${row('成交额','quote',turns)}
      ${row('主动买入','buy',turns)}
      ${row('主动卖出','sell',turns)}
      ${row('主动净额','net',x=>fg(x))}
      ${row('万笔分钟','peak',showNum)}
      </tbody></table>
      <p class="fine">主动净额按主动买入减主动卖出计算，不能直接推断资金流入、开仓或平仓。</p>
      <hr>
      ${panel('持仓与盘口',tag('首封证据'))}
      ${detail('持仓量 OI',tag('样本未提供','amber'))}
      ${detail('资金费率',tag('样本未提供','amber'))}
      ${detail('完整盘口分钟',`${val(bk.full)} / ${val(p.shown)}`)}
      ${detail('异动中盘口完整',`${bk.event_full} / ${p.events.length}`)}
      ${detail('盘口不平衡均值',bk.imbalance==null?'—':fg(bk.imbalance*100,pct))}
      <p class="fine">每 5 分钟取前 60 秒完整盘口，中价两侧 10 个基点内买卖深度差占总和的比例。${val(bk.samples)} / ${val(bk.points)} 个采样点可用。无法据此判断撤单。</p>
    </section>`;
}
function quality() {
    const p=page, b=p.book, s=p.statuses, r=p.reasons, a=p.audit;
    const unknown=(s.unknown||0)+(s.empty||0);
    const expanded=a?`<div class="audit">
      <h3>事后公开线单独复算</h3>
      ${detail('从采样起至本日 · 首封',p.first_events_to_date+' 次异动')}
      ${detail('从采样起至本日 · 定稿',a.public_events_to_date+' 次异动')}
      <p>定稿多使用 ${a.prefix_minutes} 分钟历史预热，且含后续修订。当天定稿复算 ${a.public_events} 次，首封 ${p.events.length} 次。时间线与后续价格判定始终沿用首封。</p>
      ${detail('首封可用永续行情',`${val(a.first_perp_minutes)} / ${val(p.slots)} 分钟`)}
      ${detail('永续收盘价有修订',`${a.revised_closes} 分钟`)}
      ${detail('事后可查的盘口有效秒',val(a.physical_seconds))}
      <details><summary>永续笔数修订 · ${a.revised_counts.length} 分钟</summary>
        ${a.revised_counts.map(x=>detail(hm(x.start),`${val(x.original)} → ${val(x.revised)}`)).join('')||'<p>没有笔数变化。</p>'}</details>
      </div>`:`<p class="fine">首封卡只保留开盘和收盘价。最高、最低取可见的分钟收盘，不包含事后修订。定稿页可对照修订和预热差异。</p>`;
    return `<section class="card" id="quality">${panel('数据可信度',tag('当时可见'))}
      <p class="context">本日采样 ${hm(p.sample_start)}–${dayEnd(p.sample_stop)}，覆盖 ${val(p.slots)} / 1,440 分钟。${unknown?`有 ${unknown} 张卡无法判定，保留未知。`:''}</p>
      <div class="statline confidence">
        ${stat('已公布 / 到期',`${val(p.shown)} / ${val(p.due)}`)}
        ${stat('预热中',val(s.warming||0))}
        ${stat('可判定',val(p.eligible))}
      </div>
      ${detail('采样起至所选日内可见范围 · 首封异动',`${p.first_events_to_date} 次`)}
      ${detail('首封盘口有效秒',`${val(b.seconds)} / ${val(p.shown*60)}`)}
      ${detail('逐笔连续且盘口完整',`${val(b.joint)} / ${val(p.shown)} 分钟`)}
      ${detail('异动中两者均完整',`${b.event_joint} / ${p.events.length} 次`)}
      <details><summary>查看首封逐笔等级及预热口径</summary>
        ${Object.entries(r).map(([k,n])=>detail(reasons[k]||'其他未确认',`${val(n)} 分钟`)).join('')}
        <p>上表为永续逐笔对照。跳号但汇总一致，仍不足以证明每笔身份。两市逐笔都连续且盘口 60 秒完整，才计入联合可用。</p>
        <p>首封基准至少需过去 24 小时的 1,426 个有效分钟。预热期没有异动判定。首封可见时间沿用原样本记录，未追认新版提交见证。</p>
      </details>${expanded}</section>`;
}
function answers() {
    const p=page, ev=p.events;
    if(!ev.length) return '<p class="fine">此时点尚无异动可供复核。</p>';
    const label=x=>{
        if (x.state==='scorable') return `<td><abbr title="${short(x.start)} → ${short(x.stop)} 开盘 ${usd(x.entry)} → ${usd(x.exit)}，${exact(x.published)} 已公布">${fg(Number(x.bp)/100,pct)}</abbr></td>`;
        const pending=['pending','awaiting'].includes(x.state);
        return `<td class="muted" title="最早 ${exact(x.due)}，还须两端原卡公布">${pending?(x.state==='pending'?'未到期':'等原卡'):'不可核'}</td>`;
    };
    const n=ev.map(e=>e.labels[2]).filter(x=>x.state==='scorable');
    const waiting=ev.find(e=>e.labels.some(x=>x.state==='pending'||x.state==='awaiting'));
    const x=waiting?.labels.at(-1);
    return `<div class="results">
      <div class="row"><h3>后来怎么走</h3><button class="text-button" id="hide-labels">收起结果</button></div>
      <p>按永续开盘价计算实际涨跌。60 分钟已核对 ${n.length} / ${ev.length} 次，其中 ${n.filter(x=>x.relation==='same').length} 次与净额方向一致。</p>
      <table><thead><tr><th>异动</th><th>5 分</th><th>15 分</th><th>60 分</th></tr></thead><tbody>
          ${ev.map(e=>`<tr><th><span class="${e.side}">${e.side==='buy'?'▲':'▼'}</span> ${hm(e.start)}</th>${e.labels.map(label).join('')}</tr>`).join('')}
      </tbody></table>
      ${x?`<p class="attention">${hm(waiting.start)} 的 60 分钟比较 ${short(x.start)} 和 ${short(x.stop)} 的开盘价。最早 ${exact(x.due)}，还需等待两端原卡可见。</p>
        <button class="text-button" data-later="1">到样本截止时查看可核结果 →</button>`:''}
      <p class="fine">异动分钟结束后留出 1 分钟，再从下一分钟开盘起算。未到期、缺少原卡或缺价均不计入可核结果。观察窗口可能重叠，未计交易成本。</p></div>`;
}
function journal() {
    const p=page, j=p.journal;
    if (offline) return `${panel('先写判断，再看结果',tag('静态样页'))}
        <p>这份样页没有个人记录和事后标签。启动本机应用后，可以在任一首封时点锁定自己的判断，再逐项核对。</p>
        <ol class="steps"><li>记录今天是否遵守规则。</li><li>写下一句复盘和一个能验证的问题。</li><li>选择未来的核对日，锁定后只追加补充。</li></ol>`;
    const head=panel('我的判断',tag(j.locked?'原文已锁定':'只保存在本机',j.locked?'jade':''));
    if(j.hidden) return `${head}<p>锁定判断时使用了更晚的时点或定稿行情。当前回放已隐藏个人原文与后续结果。</p>
         <button data-queue="${p.day}" class="quiet">进入定稿查看原文</button>`;
    if(!j.locked) {
        const date=nextDate(j.today);
        return `${head}
        <p class="context">先写下自己的判断，再看异动后的价格。这是历史练习，本机会另外记录真实锁定时间。</p>
        <form data-kind="lock">
          <fieldset><legend>这天是否遵守了自己的规则？</legend>
            ${Object.entries(trades).map(([v,t])=>`<label class="radio"><input type="radio" name="trade" required value="${v}"> ${t}</label>`).join('')}
          </fieldset>
          <label>我的规则 <small>下次自动沿用最近一个早于本日的可见版本</small>
            <textarea name="rules" required maxlength="600" rows="2" placeholder="写下自己需要遵守的规则">${esc(j.rules)}</textarea></label>
          <label>一句话复盘<textarea name="reflection" rows="2" required maxlength="600" placeholder="哪一点看对了，哪一点看错了？"></textarea></label>
          <label>以后能核对的判断<textarea name="question" required maxlength="600" rows="2" placeholder="写成可以回答“是”或“否”的问题，并写清条件"></textarea></label>
          <div class="row confirm"><label>核对日 · 北京时间<input type="date" name="due" required min="${date}" value="${date}"></label>
            <button class="primary">锁定判断</button></div>
          <p class="fine">每个样本日只锁定一次，不能修改原文。核对日须晚于本机今天 ${j.today}。草稿只暂存于当前页面的同一版本和时点。</p>
        </form>`;
    }
    const item=j.records[0], a=item.action;
    const checked=j.records.some(x=>x.action.kind==='check');
    const add=j.complete?`<hr><h3>补充与核对</h3>
      ${j.records.slice(1).map(r=>`<div class="entry"><small>${exact(r.created)} · ${r.action.kind==='note'?'补充':'核对 · '+verdicts[r.action.verdict]}</small><p>${esc(r.action.text||r.action.evidence)}</p></div>`).join('')}
      ${!checked && j.today>=a.due?`<form data-kind="check"><label>到期核对<select name="verdict" required>
               <option value="">选择结论</option>${Object.entries(verdicts).map(([v,t])=>`<option value="${v}">${t}</option>`).join('')}</select></label>
              <label>核对依据<textarea name="evidence" maxlength="1000" rows="3" required></textarea></label>
              <button class="primary">锁定核对结果</button></form>`:''}
      <form data-kind="note"><label>追加说明<textarea name="text" maxlength="1000" rows="2" required></textarea></label>
        <button class="quiet">保存补充</button></form>`:`<p class="fine">为避免带入后写的内容，早期回放隐藏补充和到期核对。</p>
           <button class="text-button" data-complete="1">前往样本截止时点，查看补充与核对 →</button>`;
    return `${head}
        <p class="context">${trades[a.trade]} · ${a.mode==='final'?'事后定稿':'首封截至 '+exact(a.at)}<br>
          实际锁定于 ${esc(new Date(item.created+OFFSET).toISOString().slice(0,10))} ${iso(item.created).slice(11,23)} · 北京时间</p>
        <div class="entry"><small>我的规则</small><p>${esc(a.rules)}</p>
          <small>一句话复盘</small><p>${esc(a.reflection)}</p><small>我的判断 · ${a.due} 核对</small><p>${esc(a.question)}</p>
        </div>
        ${reveal?answers():`<button class="primary" id="show-labels">查看当时已到期的结果</button>`}
        ${add}`;
}
function render() {
    const p=page;
    heading();
    $('content').innerHTML=`
      <div class="layout overview">${hero()}<section class="card" id="moves">${timeline()}</section></div>
      <div class="layout secondary"><div class="stack">${finance()}${quality()}</div>
        <section class="card" id="notes">${journal()}</section></div>`;
    fill();
    draw();
    if (chartObserver) chartObserver.disconnect();
    if (typeof ResizeObserver!=='undefined'){
        let width=$('chart').clientWidth;
        chartObserver=new ResizeObserver(()=>{
            const next=$('chart').clientWidth;
            if(Math.abs(width-next)>1) {width=next; clearTimeout(resizeTimer);resizeTimer=setTimeout(draw,60);}
        });
        chartObserver.observe($('chart'));
    }
    $('content').setAttribute('aria-busy','false');
}
async function save(form) {
    if (busy || offline) return;
    const kind=form.dataset.kind;
    if(kind!=='note' && !window.confirm(kind==='lock'
       ? `锁定 ${page.day} 的判断？原文与核对日保存后不能修改。`
       : '保存本次核对？核对结果只能锁定一次。')) return;
    const rand=Array.from(crypto.getRandomValues(new Uint8Array(16)),b=>b.toString(16).padStart(2,'0')).join('');
    const data=Object.fromEntries(new FormData(form));
    const action={...data,kind,day:page.day,id:form.dataset.req||rand};
    if(kind==='lock') Object.assign(action,{mode:page.mode,at:page.first_cutoff});
    form.dataset.req=action.id;
    const button=form.querySelector('button');
    busy=button.disabled=form.inert=true;
    try {
        await request('/api/record',JSON.stringify(action));
        const draft=drafts.get(draftKey());
        if(draft && form.dataset.req===action.id) delete draft[kind];
        const loaded=await load(current(),'notes',true);
        if(!loaded) return note('记录已保存，刷新视图失败，请重新加载本页。',true);
        note(kind==='lock'?'判断已锁定，原文将保留。':kind==='check'?'核对结果已锁定。':'补充已追加。');
    } catch(e) { note(e.message,true); }
    finally { busy=button.disabled=form.inert=false; }
}
function events() {
    document.addEventListener('click',e=>{
        const b=e.target.closest('button');
        if(!b || busy || b.disabled) return;
        const d=b.dataset;
        if (d.event) return selectEvent(Number(d.event));
        if (d.filter) {
            direction=d.filter; active=pin=null;
            $('moves').innerHTML=timeline();
            draw();
            return;
        }
        if (offline) return;
        if (d.day) return load({day:d.day,mode:page.mode});
        if (d.queue) return load({day:d.queue,mode:'final'},'notes');
        if (d.time) return load({day:page.day,mode:'first',at:d.time});
        if (d.later || d.complete) return load({day:page.day,mode:'first',at:page.asof,reveal:d.later?'1':'0'},'notes');
        if (b.id==='time-toggle') {
            $('time-panel').hidden=!$('time-panel').hidden;
            b.setAttribute('aria-expanded',String(!$('time-panel').hidden));
        }
        if (b.id==='final' || b.id==='first') {
            if (b.id!==page.mode) load({day:page.day,mode:b.id});
        }
        if (b.id==='show-labels' || b.id==='hide-labels') load(current(!reveal),'notes');
        if (b.id==='backup-open') { $('backup-info').textContent=''; $('backup').showModal(); }
    });
    if (offline) return;
    document.addEventListener('change',e=>{
        if (e.target.id==='day' && !busy) load({day:e.target.value,mode:page.mode});
    });
    document.addEventListener('input',e=>{
        remember(e.target);
    });
    document.addEventListener('submit',e=>{
        const f=e.target;
        if (f.method==='dialog') return;
        e.preventDefault();
        if(busy) return;
        if(f.id==='time-panel') {
            const dt=new FormData(f).get('at');
            const at=Date.parse(dt+'+08:00');
            if(!Number.isSafeInteger(at)) return note('请选择有效的北京时点。',true);
            return load({day:page.day,mode:'first',at});
        }
        if(f.dataset.kind) save(f);
    });
    $('save-all').onclick=async()=>{
        const status=$('backup-info');
        try {
            const r=await request('/api/backup');
            const url=URL.createObjectURL(await r.blob()),link=document.createElement('a');
            link.href=url;
            link.download=`btc-review-${iso(Date.now()).slice(0,19).replaceAll(':','-')}.json`;
            document.body.append(link);link.click();link.remove();
            setTimeout(()=>URL.revokeObjectURL(url),10000);
            status.textContent='已请求下载，请核对浏览器的下载记录。';
        } catch (e) {status.textContent=e.message;}
    };
    $('restore-file').onchange=()=>{
        $('restore').disabled=!$('restore-file').files[0];
    };
    $('restore').onclick=async()=>{
        const file=$('restore-file').files[0],status=$('backup-info');
        if(!file) return;
        if (file.size>4*1024*1024) {status.textContent='超过 4 MiB 上限。';return;}
        if (!window.confirm('将备份中缺少的记录追加到本机？现有内容会保留，恢复的锁定记录不能修改。')) return;
        $('restore').disabled=true;
        try {
            const r=await request('/api/restore',await file.arrayBuffer());
            const value=await r.json();
            status.textContent=`检查通过，追加 ${value.added} 条记录。`;
            $('restore-file').value='';
            await load(current(false));
        } catch (e) {
            status.textContent=e.message;
            $('restore').disabled=false;
        }
    };
}
events();
if(offline) {
    page=JSON.parse(snapshot.textContent);
    render();
} else load();
})();
