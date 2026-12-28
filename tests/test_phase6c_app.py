"""6C-2 日记、内存 HTTP、前端计算及热更新。不会启动浏览器、网络或真实日记。"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import os
import re
from shutil import which
from subprocess import run
from unittest import skipUnless
from unittest.mock import AsyncMock, Mock

from aiohttp.test_utils import make_mocked_request
from multidict import CIMultiDict, MultiDict

from monitor.phase6b import journal as legacy
from monitor.phase6b.facts import ASOF as OLD, stamp
from monitor.phase6c.journal import Conflict, Journal, decode, digest, encode
from monitor.phase6c.server import ADDRESS, ORIGIN, WEB, allowed, make_app, project
from monitor.phase6c.store import DAY, M, ROOT
from tests.test_phase6c_facts import ASOF, DAY1, END, Fixture

NOW = END+10*DAY


def action(i=1, kind="lock", **kw):
    fields = dict(lock=dict(trade="none",rules="只记录",reflection="测试",question="观察是否延续？",
                            due=stamp(NOW+DAY),mode="first",at=END,generation=ASOF),
                  note=dict(text="补充"), check=dict(verdict="unsure",evidence="无法判断"))
    result = dict(kind=kind,day=DAY1,id=f"{i:032x}",**fields[kind])
    result.update(kw)
    return result


def old_backup():
    data = action()
    data.pop("generation")
    body = dict(seq=1,prev=legacy.GENESIS,created=NOW,action=data)
    return legacy.pack([dict(body,digest=digest(body))])


class Notebook(Fixture):
    def setUp(self):
        super().setUp()
        self.update()
        self.now = NOW
        self.j = Journal(self.out,lambda:self.now)

    def test_import_6b_then_6c_restore(self):
        data = old_backup()
        self.assertEqual(self.j.restore(data),1)
        self.assertEqual(self.j.restore(data),0)
        self.assertEqual(decode(self.j.export())["entries"],data["entries"])
        self.j.append(action(2,"note"))
        self.update(ASOF+DAY)
        self.j.append(action(3,at=ASOF+DAY,day="2026-12-15",generation=ASOF+DAY,mode="final"))
        later = decode(self.j.export())
        self.assertEqual(later["entries"][0],data["entries"][0])
        with self.assertRaises(Conflict):
            self.j.restore(data)
        altered = deepcopy(later)
        altered["entries"][-1]["action"]["rules"] = "错"
        with self.assertRaises(ValueError):
            self.j.restore(altered)
        other = Journal(self.path/"other",lambda:self.now)
        self.assertEqual(other.restore(later),3)
        self.assertEqual(other.export(),self.j.export())
        self.assertEqual(self.j.path.parent.stat().st_mode&0o077,0)
        self.assertEqual(self.j.path.stat().st_mode&0o077,0)

    def test_retains_edit_on_generation_change_and_hidden_notes(self):
        self.update(ASOF+DAY)
        self.j.append(action())
        self.assertEqual(self.j.append(action())["seq"],1)
        with self.assertRaises(Conflict):
            self.j.append(action(2))
        self.j.append(action(3,"note",text="不应提前出现"))
        before=project(self.viewer,self.j,MultiDict(day=DAY1,at=str(END-1)))
        self.assertTrue(before["journal"]["hidden"])
        self.assertFalse(before["journal"]["records"])
        with self.assertRaises(Conflict):
            project(self.viewer,self.j,MultiDict(day=DAY1,at=str(END-1),reveal="1"))
        early=project(self.viewer,self.j,MultiDict(day=DAY1,at=str(ASOF),reveal="1"))
        self.assertNotIn("不应提前出现",str(early))
        self.assertEqual(early["journal"]["records"][0]["action"]["generation"],ASOF)
        with self.assertRaises(ValueError):
            self.j.append(action(4,"check"))
        self.now += DAY
        due=project(self.viewer,self.j,MultiDict(day=DAY1,mode="final"))
        self.assertIn("不应提前出现",str(due))
        self.assertEqual(due["journal"]["due_days"],[DAY1])
        self.j.append(action(4,"check"))
        with self.assertRaises(Conflict):
            self.j.append(action(5,"check"))
        self.assertEqual(self.j.view(DAY1,"final",ASOF+DAY,ASOF+DAY)["due_days"],[])
        self.assertEqual(self.j.view("2026-12-15","first",ASOF+DAY,ASOF+DAY)["rules"],"只记录")

    def test_invalid_timestamp_or_input(self):
        for kwargs in (dict(generation=ASOF-1), dict(at=ASOF+1),dict(mode="final"),
                       dict(day="2026-12-15"),dict(at=True),dict(due=stamp(self.now)),
                       dict(question=""),dict(rules="x"*601)):
            with self.assertRaises(ValueError):
                self.j.append(action(**kwargs))
        with self.assertRaises(ValueError):
            self.j.append(old_backup()["entries"][0]["action"])
        self.j.append(action(mode="final",at=ASOF))
        self.assertTrue(self.j.view(DAY1,"first",ASOF,ASOF)["hidden"])
        self.assertEqual(self.j.view(DAY1,"final",ASOF,ASOF)["records"][0]["action"]["at"],ASOF)
        with self.assertRaises(ValueError):
            project(self.viewer,self.j,MultiDict([("day",DAY1),("day",DAY1)]))

    def test_concurrent_append_and_read(self):
        self.j.append(action())
        def call(i):
            if i%5==0:
                return self.j.append(action(i+2,"note"))
            return decode(self.j.export())
        with ThreadPoolExecutor(max_workers=5) as pool:
            self.assertEqual(len(list(pool.map(call,range(50)))),50)
        self.assertEqual(len(decode(self.j.export())["entries"]),11)


class App(Fixture):
    def setUp(self):
        super().setUp()
        self.update()
        self.j=Journal(self.out,lambda:NOW)

    def test_local_http_and_hot_update(self):
        async def exercise():
            app = make_app(self.viewer,self.j)
            app.freeze()
            key = None
            async def call(url,status=200,body=None,origin=ORIGIN):
                headers = {"Host":ADDRESS,"Sec-Fetch-Site":"same-origin"}
                if key:
                    headers["X-Review-Key"]=key
                payload=Mock()
                data=encode(body) if body is not None else b""
                payload.readany=AsyncMock(side_effect=[data,b""])
                if body is not None:
                    headers.update({"Origin":origin,"Content-Type":"application/json",
                                    "Content-Length":str(len(data))})
                req=make_mocked_request("POST" if body is not None else "GET",url,
                                        headers=headers,payload=payload,app=app)
                resp=await app._handle(req)
                self.assertEqual(resp.status,status,resp.body[:200])
                self.assertEqual(resp.headers["Cache-Control"],"no-store")
                return decode(resp.body) if resp.content_type=="application/json" else resp.body.decode()

            await call("/api/status",403)
            html=await call("/")
            key = re.search('name="review-key" content="([A-Za-z0-9_-]+)"',html).group(1)
            self.assertGreater(len(key),30)
            self.assertIn("每日复盘",html)
            for url in ("/daily.js","/daily.css"):
                self.assertTrue(await call(url))
            await call("/personal.sqlite3",404)
            await call("/api/day?reveal=1",409)
            await call("/api/day?mode=final&at=1797264000000",400)
            self.assertEqual((await call("/api/day"))["day"],DAY1)
            self.assertEqual(set(await call("/api/status")),{"latest","asof","now"})
            await call("/api/record",403,action(),"https://example.invalid")
            await call("/api/record",body=action())
            await call("/api/record",409,action(2))
            await call("/api/record",body=action(3,"note",text="NOTE-SECRET"))
            early=await call("/api/day?reveal=1")
            self.assertNotIn("NOTE-SECRET",str(early))
            self.assertEqual(early["events"][-1]["labels"][-1]["state"],"pending")
            later=await call(f"/api/day?at={ASOF}&reveal=1")
            self.assertIn("NOTE-SECRET",str(later))
            self.assertEqual(later["events"][-1]["labels"][-1]["state"],"scorable")
            backup=await call("/api/backup")
            await call("/api/restore",403,backup,"null")
            self.assertEqual(await call("/api/restore",body=backup),{"added":0})
            self.update(ASOF+DAY)
            self.assertEqual((await call("/api/status"))["latest"],"2026-12-15")
            self.assertEqual((await call("/api/day"))["day"],"2026-12-15")
            self.assertTrue((await call("/api/day?day=2026-12-14"))["journal"]["locked"])
        asyncio.run(exercise())

    def test_csrf_and_private_origin(self):
        async def run_check():
            headers={"Host":ADDRESS, "Origin":ORIGIN,"Content-Type":"application/json",
                     "Sec-Fetch-Site":"same-origin","X-Review-Key":"key"}
            def ok(h):
                return allowed(make_mocked_request("POST","/api/record",headers=h),"key")
            self.assertTrue(ok(headers))
            for k in headers:
                dup=CIMultiDict(headers)
                dup.add(k,headers[k])
                self.assertFalse(ok(dup))
            for k,v in (("Host","localhost:8777"),("Origin","null"),("X-Review-Key","bad"),
                        ("Sec-Fetch-Site","cross-site"),("Content-Encoding","gzip")):
                self.assertFalse(ok({**headers,k:v}))
        asyncio.run(run_check())

    @skipUnless(which("node"),"本机 Node 纯函数测试")
    def test_browserless_rendering_and_poll(self):
        run(["node","--check",WEB/"daily.js"],check=True)
        self.assertTrue(os.access(ROOT/"daily-updated.command",os.X_OK))
        if which("zsh"):
            run(["zsh","-n",ROOT/"daily-updated.command"],check=True)
        self.j.append(action(reflection="<img src=x onerror=alert(1)>"))
        self.update(ASOF+2*DAY)
        pages=[project(self.viewer,self.j,q) for q in
               (MultiDict(day=DAY1),MultiDict(day=DAY1,mode="final",reveal="1"),MultiDict())]
        js=(WEB/"daily.js").read_text().split("\nevents();\n",1)[0]
        harness="""
const boxes={};
global.document={
    querySelector(){return null}, querySelectorAll(){return []}, hidden:false,
    getElementById(id){
      return boxes[id]??={style:{},setAttribute(){},classList:{toggle(){}},clientWidth:280,offsetWidth:140};
    }
};
""" + js + """
const pages=JSON.parse(require('fs').readFileSync(0,'utf-8'));
for(const p of pages){
    page=p;
    reveal=p.mode==='final';
    for(const w of [280,410,760]){
        $('chart').clientWidth=w; heading(); updateBanner(); draw();
        const html=[$('heading').innerHTML,$('chart').innerHTML,hero(),timeline(),finance(),quality(),journal()].join('');
        if(/NaN|undefined|<img src=x onerror/.test(html)) throw Error('非法数值或原文未转义');
        if(p.journal.locked && !html.includes('&lt;img')) throw Error('原文缺失');
    }
}
page=pages[0];reveal=false;
$('time-panel').hidden=true;
if(!safeToAdvance()) throw Error('空闲时不能推进');
const form={dataset:{kind:'lock'}};
remember({name:'rules',value:'A',closest(){return form}});
if(safeToAdvance()) throw Error('覆盖编辑中的草稿');
page=pages[1];
if(dirty()) throw Error('草稿从首封串入事后版本');
page=pages[0];
if(!dirty()) throw Error('首封草稿丢失');
drafts.clear();
for(const opt of ['busy','manual','input','dialog']){
    busy=opt==='busy';followLatest=opt!=='manual';$('backup').open=opt==='dialog';
    document.activeElement={closest:()=>opt==='input'};
    if(safeToAdvance()) throw Error('不安全的自动切换 '+opt);
}
busy=false;followLatest=true;$('backup').open=false;
let advances=0;
load=async()=>{advances++};
global.fetch=async()=>({ok:true,json:async()=>({asof:page.asof+DAY,latest:'2026-12-17',now:page.asof})});
(async()=>{
    await poll();
    if(advances!==1) throw Error('更新后未切换');
    followLatest=false;
    await poll();
    if(advances!==1) throw Error('覆盖手动历史页面');
})().catch(e=>{console.error(e);process.exitCode=1});
})();
"""
        run(["node","-e",harness],input=encode(pages),check=True)

    @skipUnless(which("node"),"需要 Node 模拟跨代更新与草稿恢复")
    def test_new_generation_drafts_and_partial_windows(self):
        self.j.append(action())
        due = Journal(self.out,lambda:NOW+DAY)
        def day(**kw):
            return project(self.viewer,due,MultiDict(day=DAY1,**kw))
        old = day(mode="final")
        old_first = day(at=str(ASOF))
        self.j.append(action(2,"note",text="测试已保存"))
        self.update(ASOF+2*DAY)
        new = day(mode="final",reveal="1")
        early = day(at=str(ASOF))
        complete = day(at=str(ASOF+2*DAY))
        partial = day(at=str(END+M+15020),reveal="1")
        self.assertEqual([x["state"] for x in partial["events"][0]["labels"]],
                         ["awaiting","awaiting","scorable"])
        missing = project(self.viewer,due,MultiDict())
        self.assertEqual((missing["slots"],missing["due"],missing["shown"]),(1440,1440,0))
        js=(WEB/"daily.js").read_text().split("\nevents();\n",1)[0]
        harness="""
const boxes={};
const fields={verdict:{value:''},evidence:{value:''},text:{value:''}};
const fakeForm=kind=>({dataset:{kind},scrollIntoView(){},querySelector(){return {}},
    elements:{namedItem(name){return fields[name]}}});
const forms={check:fakeForm('check'),note:fakeForm('note')};
let accept=false;
global.window={scrollTo(){},confirm(){return accept}};
global.FormData=class{*[Symbol.iterator]() {yield ['text','测试已保存']}};
global.document={
    querySelector(q){return q.includes('data-kind="check"')?forms.check:null},
    querySelectorAll(){return Object.values(forms)},hidden:false,
    getElementById(id){return boxes[id]??={style:{},setAttribute(){},scrollIntoView(){},
        classList:{toggle(){}},clientWidth:320,offsetWidth:140}}
};
""" + js + """
const [old,oldFirst,fresh,early,complete,partial,missing]=JSON.parse(require('fs').readFileSync(0,'utf-8'));
const edit=(kind,name,value)=>remember({name,value,closest(){return forms[kind]}});
const must=(ok,msg)=>{if(!ok)throw Error(msg)};
const secret='A<img src=x onerror=alert(1)>';
(async()=>{
    page=old;
    edit('check','verdict','yes');
    edit('check','evidence',secret);
    edit('note','text','测试已保存');
    const oldKey=draftKey();
    let saves=0;
    request=async path=>{
        if(path==='/api/record') saves++;
        return {json:async()=>fresh};
    };
    await save(forms.note);
    must(saves===1 && page.asof===fresh.asof && dirty(),'保存补充后其他草稿不可找回');
    must(earlierDrafts().length===1 && !drafts.get(oldKey).note,'已保存草稿仍在');
    must(!fields.evidence.value && !fields.verdict.value,'未经同意绑定到新代');
    must(journal().includes('找回核对草稿') && journal().includes('A&lt;img') &&
         !journal().includes('A<img'),'旧草稿缺失或未转义');
    recoverDraft(oldKey,'check');
    must(!fields.evidence.value && dirty(),'取消恢复后旧稿被覆盖');
    accept=true;
    recoverDraft(oldKey,'check');
    must(fields.evidence.value===secret && fields.verdict.value==='yes' && !drafts.has(oldKey),
         '显式找回的内容不完整');
    must(saves===1,'恢复草稿不能自动提交');
    drafts.clear();
    page=old;
    edit('check','evidence','EXPLICIT');
    await load(current(true),'notes');
    must(dirty() && draftShelf().includes('EXPLICIT'),'查看结果后找不到草稿');
    await load(current(false),'notes');
    must(dirty() && draftShelf().includes('EXPLICIT'),'收起结果后找不到草稿');
    edit('check','evidence','NEWER');
    recoverDraft(oldKey,'check');
    must(drafts.get(draftKey()).check.evidence==='NEWER' && drafts.has(oldKey),'覆盖了本页新草稿');
    page=early;
    must(!draftShelf().includes('EXPLICIT'),'事后内容串到首封');
    drafts.clear();
    page=oldFirst;
    edit('note','text','LATER-NOTE');
    page=early;
    must(dirty() && draftShelf().includes('找回草稿') && !draftShelf().includes('LATER-NOTE'),
         '首封截止转为早期回放时漏出补充或丢失入口');
    page=complete;
    must(draftShelf().includes('LATER-NOTE'),'首封最新截止无法找回补充');
    page=missing;
    must(quality().includes('计划窗口') && quality().includes('实际可见 0 张首封卡')
         && !quality().includes('覆盖 1,440 / 1,440'),'整日缺卡被写成完整覆盖');
    page={...partial,events:[partial.events[0]]};
    must(answers().includes('22:58 的 5 分钟比较') && answers().includes('22:58 的 15 分钟比较')
         && !answers().includes('22:58 的 60 分钟比较') && answers().includes('data-later'),
         '混合状态误报等待窗口');
    page={...partial,first_cutoff:partial.asof};
    must(!answers().includes('data-later'),'到达冷备截止后仍提示跳转');
})().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>clearTimeout(noticeTimer));
})();
"""
        run(["node","-e",harness],input=encode([old,old_first,new,early,complete,partial,missing]),
            check=True)
