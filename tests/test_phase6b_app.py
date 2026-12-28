"""对应用路由、锁定后可见范围和静态样页做离线集成检查。"""
import asyncio
import json
import os
from pathlib import Path
import re
from shutil import which
from subprocess import run
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import AsyncMock, Mock

from aiohttp.test_utils import make_mocked_request

from monitor.phase6b.facts import Archive, ASOF, DEFAULT, ROOT, SOURCE
from monitor.phase6b.journal import Journal, HOME, decode, encode
from monitor.phase6b.sample import example
from monitor.phase6b.server import ADDRESS, ORIGIN, make_app
from tests.test_phase6b_journal import action


@skipUnless((SOURCE/"s1.gz").is_file(), "仅本机固定原始样本")
class Application(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.archive = Archive()

    def setUp(self):
        HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
        temp = TemporaryDirectory(dir=HOME)
        self.addCleanup(temp.cleanup)
        self.journal = Journal(Path(temp.name), lambda: 1798128000000)

    def test_request_cycle(self):
        async def cycle():
            app = make_app(self.archive, self.journal)
            app.freeze()
            key = None

            async def call(path, status=200, body=None, origin=ORIGIN):
                head = {"Host": ADDRESS, "Sec-Fetch-Site": "same-origin"}
                if key:
                    head["X-Review-Key"] = key
                data = encode(body) if body is not None else b""
                if body is not None:
                    head.update({"Origin": origin, "Content-Type": "application/json",
                                 "Content-Length": str(len(data))})
                payload = Mock()
                payload.readany = AsyncMock(side_effect=[data, b""])
                req = make_mocked_request("POST" if body is not None else "GET", path,
                                          headers=head, app=app, payload=payload)
                resp = await app._handle(req)
                self.assertEqual(resp.status, status, resp.body[:250])
                self.assertEqual(resp.headers["Cache-Control"], "no-store")
                if resp.content_type == "application/json":
                    return decode(resp.body)
                return resp.body.decode()

            await call("/api/day", 403)
            html = await call("/")
            key = re.search('name="review-key" content="([A-Za-z0-9_-]+)"', html).group(1)
            self.assertGreater(len(key), 30)
            for url in ("/daily.css", "/daily.js"):
                self.assertTrue(await call(url))
            await call("/personal.sqlite3", 404)
            await call("/api/day?mode=final&at=1797436800000", 400)
            await call("/api/day?reveal=1", 409)
            p = await call("/api/day")
            self.assertEqual((p["day"], p["mode"], p["journal"]["locked"]), (DEFAULT, "first", False))
            self.assertNotIn("labels", p["events"][-1])
            self.assertNotIn("audit", p)
            await call("/api/record", 403, action(), "https://example.invalid")
            self.assertEqual((await call("/api/backup"))["entries"], [])
            await call("/api/record", body=action())
            await call("/api/record", 409, action(2))
            await call("/api/record", body=action(3, "note", text="test-only-42700.00"))
            p = await call("/api/day?reveal=1")
            self.assertEqual(p["events"][-1]["labels"][-1]["state"], "pending")
            self.assertNotIn("test-only-42700.00", str(p))
            p = await call(f"/api/day?reveal=1&at={ASOF}")
            self.assertEqual(p["events"][-1]["labels"][-1]["state"], "scorable")
            self.assertIn("test-only-42700.00", str(p))
            p = await call("/api/day?mode=final")
            self.assertEqual((p["audit"]["public_events_to_date"], p["first_events_to_date"]), (28, 24))
            saved = await call("/api/backup")
            await call("/api/restore", 403, saved, "null")
            self.assertEqual(await call("/api/restore", body=saved), {"added": 0})
            saved["entries"][1]["action"]["text"] = "changed"
            await call("/api/restore", 400, saved)
            self.assertEqual(len((await call("/api/backup"))["entries"]), 2)

        asyncio.run(cycle())

    def test_sample_is_portable(self):
        html = example(self.archive)
        self.assertNotIn("__REVIEW_KEY__", html)
        self.assertNotIn('src="/', html)
        self.assertNotIn('href="/', html)
        data = json.loads(re.search(r'id="review-snapshot">(.*?)</script>', html).group(1))
        self.assertEqual((data["day"], data["mode"]), (DEFAULT, "final"))
        self.assertEqual(len(data["chart"]), 1440)
        self.assertNotIn("journal", data)
        self.assertNotIn("labels", data["events"][0])
        self.assertIn("default-src 'none'", html)
        self.assertTrue(os.access(ROOT/"daily-review.command", os.X_OK))
        if which("zsh"):
            run(["zsh", "-n", ROOT/"daily-review.command"], check=True)

    @skipUnless(which("node"), "需要本机 Node 做纯计算层检查")
    def test_markup_numbers_and_escaping(self):
        # 仅执行局部渲染函数，模拟固定容器宽度。布局和真实交互由宿主浏览器另验。
        source = (ROOT/"monitor/phase6b/daily.js").read_text()
        run(["node", "--check", ROOT/"monitor/phase6b/daily.js"], check=True)
        js = source.split("\nevents();\n", 1)[0]
        pages = []
        for day, at in [(DEFAULT, None), ("2026-12-17", ASOF), ("2026-12-14", 1797227520000)]:
            p = self.archive.review(day, at, reveal=True)
            p.update(calendar={day: [p["midnight"], p["sample_start"], p["sample_stop"]]},
                     journal=self.journal.view(day, "first", p["first_cutoff"]), asof=ASOF)
            pages.append(p)
        self.journal.append(action(reflection="<img src=x onerror=alert(1)>"))
        later = self.archive.review(DEFAULT, final=True, reveal=True)
        later.update(journal=self.journal.view(DEFAULT, "final", ASOF), asof=ASOF,
                     calendar={DEFAULT: [later["midnight"], later["sample_start"], later["sample_stop"]]})
        pages.append(later)
        harness = """
const boxes={};
global.document={
    querySelector(){return null},
    getElementById(id){
       if(id==='review-snapshot')return null;
       return boxes[id]??=( {style:{}, setAttribute(){},clientWidth:320,offsetWidth:140} );
    }
};
""" + js + """
const pages=JSON.parse(require('fs').readFileSync(0,'utf-8'));
const field={name:'rules',value:'ONLY-FINAL',closest(){return form}};
const form={dataset:{kind:'lock'},elements:{namedItem(){return field}}};
document.querySelectorAll=()=>[form];
page=pages.at(-1);
fill();
if(drafts.size) throw Error('继承值未经编辑进入草稿');
remember(field);
page=pages[0];
field.value='';
fill();
if(field.value) throw Error('定稿草稿串入首封');
remember({...field,value:'LATER'});
page={...pages[0],first_cutoff:pages[0].first_cutoff-1};
fill();
if(field.value) throw Error('晚时点草稿串入更早页面');
page=pages.at(-1);
fill();
if(field.value!=='ONLY-FINAL') throw Error('同一时点的已编辑草稿丢失');
for(const p of pages){
    page=p;
    reveal=true;
    for(const w of [280,400,750]){
        $('chart').clientWidth=w; heading(); draw();
        const content=[$('heading').innerHTML,$('chart').innerHTML,hero(),timeline(),finance(),quality(),journal()].join('');
        if (/NaN|undefined|<img src=x onerror/.test(content)) throw Error('渲染出现非法数字或未转义文字');
        if(p.journal.locked && !content.includes('&lt;img')) throw Error('未保留个人原文');
    }
}
})();
"""
        run(["node", "-e", harness], input=encode(pages), check=True)
