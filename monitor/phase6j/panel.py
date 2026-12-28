"""A neutral local display. Times for both receipts are recorded by the Python process."""
HTML="""<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>BTC · 本机页面时延测试</title>
<style>
body{background:#f3f6f5;color:#163938;font:16px/1.6 system-ui;margin:0}
main{max-width:650px;margin:8vh auto;padding:6%}b{font-size:13px;letter-spacing:1px;color:#096754}
h1{font-size:clamp(26px,5vw,36px);margin:.35em 0}p{color:#455d65}
article{background:white;border-radius:18px;border:1px solid #d9e3e1;padding:22px;margin:25px 0}
output{font-weight:620;font-size:22px}#bars{display:flex;gap:5px;margin:18px 0}
i{border-radius:6px;background:#e8edeb;height:20px;flex:1}.on{background:#137767}
small{color:#52656a}
</style><main><b>BTCUSDT　/　6J-2　本机试验</b><h1>页面收到测试消息了吗？</h1>
<p>每十秒检测一次，共 12 次。页面自动记录接收回执和可见状态下的绘制回调。无需操作。</p>
<article><output id="note" aria-live="polite">正在连接本机测量程序…</output>
<div id="bars"></div><small>绿色表示浏览器收到进度消息。数据质量和时延另行核验。</small></article>
<p>仅测本机传递时间。页面不会给出交易信号，也不会向外发送通知。测试结束后自动断开。</p>
</main><script>
const bars=document.querySelector('#bars'),note=document.querySelector('#note');
for(let i=0;i<12;i++)bars.append(document.createElement('i'));
let finished=false,generation=0;
document.addEventListener('visibilitychange',()=>generation++);
const socket=new WebSocket('ws://'+location.host+'/measure');
socket.onopen=()=>{note.textContent='已连接，等待第一段完成'};
socket.onmessage=e=>{
 const slot=JSON.parse(e.data);
 if(slot.end){finished=true;note.textContent='测试已结束，正在核对记录';return}
 const i=slot.index,now=generation;
 const ack=kind=>{if(socket.readyState===1)socket.send(JSON.stringify({index:i,kind}))};
 ack('received');
 bars.children[i].className='on';
 note.textContent='已收到第 '+(i+1)+' 段 / 共 12 段';
 if(document.visibilityState==='visible')requestAnimationFrame(()=>requestAnimationFrame(()=>{
   if(document.visibilityState==='visible' && generation===now)ack('paint');
 }));
};
socket.onclose=()=>{if(!finished)note.textContent='连接已结束，未收到的时段会保留为空'};
</script></html>""".encode()
