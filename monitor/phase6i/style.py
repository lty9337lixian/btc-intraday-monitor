"""Print and screen layouts for the offline booklet."""
CSS="""
*{box-sizing:border-box}html{color:#17343b;background:#f5f6f2;font:16px/1.62 system-ui,"PingFang SC",sans-serif;font-variant-numeric:tabular-nums}
body,dl,dd,h1,h2,h3,p{margin:0}.wrap{width:min(1140px,92%);margin:auto}header{background:#103b41;color:#fff}
.top,.lead,.line,footer,nav,.oi{display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap}
.top{font-size:.82rem;letter-spacing:1px;border-bottom:1px solid #ffffff40;padding:19px 0;color:#d4eae1}
.lead{padding:30px 0 34px}.lead p{color:#c6dfdc;font-size:.95rem}h1{font-size:clamp(2rem,4.5vw,2.85rem);line-height:1.3;margin-bottom:8px}
h2{font-size:1.33rem;line-height:1.45}h3{font-size:1.02rem}small{font-size:.8rem;font-weight:400}h2 small,h3 small{color:#526c70}
.totals,.strip{display:grid;grid-template-columns:repeat(4,1fr);gap:14px}.totals div{border-left:1px solid #ffffff42;padding:0 17px}
.totals dt{font-size:.83rem;color:#c6dfdc}.totals dd{font-size:1.88rem;font-weight:600;line-height:1.3}.totals div:nth-child(2) dd{color:#f6cb85}
.intro{padding:28px 0 24px}p,.warning{margin-top:9px;font-size:.94rem;color:#425a60}.warning,.flags{padding:11px 16px;border-left:3px solid #d69b48;background:#fbf0db;color:#724b20;margin-top:16px;border-radius:0 6px 6px 0}
.switch{position:absolute;clip-path:inset(50%);height:1px;width:1px;margin:0}.day{display:none}
nav{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:10px}
label{border:1px solid #c5d5d2;border-radius:9px;background:#fff;text-align:center;padding:10px 0;font-weight:650;cursor:pointer}
label small{margin-left:6px;opacity:.88}label:hover{background:#e7f1ef}
.line{margin-top:24px;font-size:.91rem}.sub{font-size:.86rem;color:#526970}.day>.sub{margin:5px 0 14px}.day>.sub span{float:right}
details{margin:0 0 14px;border:1px solid #d4dedb;background:white;border-radius:14px;overflow:hidden}
summary{list-style:none;display:grid;grid-template-columns:1fr 1.22fr 1fr 20px;align-items:center;padding:18px 22px;cursor:pointer;gap:10px}
summary::-webkit-details-marker{display:none}summary:hover{background:#f0f6f4}summary:focus-visible{outline:3px solid #dc882b;outline-offset:-4px}
summary:after{content:"＋";font-size:20px}details[open] summary:after{content:"−"}details[open] summary{border-bottom:1px solid #d9e4e0}
.time,.result{display:flex;align-items:center;gap:12px;font-weight:650}.time{white-space:nowrap}.seq,.badge{background:#e9f0ef;border-radius:5px;padding:4px 8px;font-size:.8rem;color:#38535b}
.trade{color:#405c60;font-size:.94rem}.result{justify-content:flex-end;padding-right:8px}.hot{background:#fbe8cc;color:#774914}.badge{white-space:nowrap}
.inside{padding:20px 23px 24px}.strip{margin-top:12px;background:#f3f7f6;border-radius:8px;padding:14px 17px;grid-template-columns:1fr 1.2fr 1.2fr 1.2fr 2fr}
.strip dt{font-size:.81rem;color:#4b666b}.strip dd{font-weight:630;white-space:nowrap}.plotrow,.observations{display:grid;gap:24px;grid-template-columns:minmax(0,2.15fr) minmax(235px,1fr);align-items:center;margin:20px 0 0}
.plot{overflow-x:auto}.plot svg{width:100%;min-width:505px;display:block}.change{font-size:1.15rem;font-weight:600;margin:5px 0}.reading p,.observations p,.flags{font-size:.87rem}
.key i{display:inline-block;width:9px;height:12px;background:#087968;margin-right:4px}.key i+i{background:#bf5937}
.timeline svg{display:block;width:100%;margin:14px 0 0}.observations th small{display:block;font-size:.76rem;color:#496369}.observations th small.ph-result{color:#05695c;font-weight:700}
.observations{grid-template-columns:minmax(0,1fr) minmax(0,1fr);align-items:start;gap:4%;padding-top:19px;border-top:1px solid #dfe7e5}
table{width:100%;border-collapse:collapse;margin-top:12px;font-size:.9rem}th,td{text-align:right;padding:8px 3px;border-bottom:1px solid #dfe7e5}
thead th{background:#f3f7f6;font-weight:500;font-size:.8rem}th:first-child{text-align:left;padding-left:8px}td:last-child,th:last-child{padding-right:8px}td small{display:block;color:#516c70}
p+h3{margin-top:17px}.oi{margin-top:10px;font-size:.92rem;gap:4px}.method{padding:18px 0 42px}.method p{font-size:.88rem}footer{justify-content:flex-start;gap:8px 22px;margin-top:14px}a{color:#05695c;text-underline-offset:4px;font-size:.9rem}
@media(max-width:920px){.strip{grid-template-columns:repeat(4,1fr)}.strip div:last-child{grid-column:span 2}.plotrow,.observations{grid-template-columns:1fr;gap:16px}
.totals div{padding:0 12px}.totals div:first-child{border:0;padding-left:0}summary{grid-template-columns:1fr 1fr 16px;gap:7px}.trade{grid-row:2;grid-column:1/3}.result{grid-column:2;grid-row:1}.inside{padding:17px}}
@media(max-width:620px){html{font-size:15px}.wrap{width:94%}.top{gap:3px;font-size:.7rem;letter-spacing:0}.lead{padding:18px 0}.totals{width:100%;gap:4px}.totals div{padding:0 0 0 8px}
.intro{padding:19px 0}.warning{padding:10px 12px}nav{gap:4px}label{font-size:.91rem}label small{display:block;margin:0}.line{gap:6px;align-items:flex-start;flex-direction:column}
.day>.sub span{float:none;display:block}summary{grid-template-columns:1fr 14px;padding:13px}.result{grid-column:1;grid-row:3;justify-content:flex-start}.trade{grid-column:1}.inside{padding:14px 10px}.strip{grid-template-columns:repeat(2,1fr);padding:12px}
.observations table{font-size:.81rem}.observations th small{font-size:.73rem}.timeline{overflow-x:auto}.timeline svg{min-width:380px}th,td{padding:8px 2px}.reading:before{content:"横向滑动可查看完整价格轴";font-size:.78rem;color:#526970}.plotrow{gap:5px}}
@media print{.switch,nav,.day>.sub span{display:none}.day,details,details:not([open])>.inside{display:block}details::details-content{content-visibility:visible;display:block}
html{font-size:11px}.plot svg{min-width:0}.wrap{width:100%}details{break-inside:avoid}.day{break-before:page}.lead,.top,.totals dt,.lead p{color:#17343b}.totals div:nth-child(2) dd{color:#774914}}
"""
