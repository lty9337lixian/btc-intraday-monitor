"""隔离 6C 界面验收。只取 6B 真正封存的原卡，不重建未封存的秒表、修订和市场背景。"""
from argparse import ArgumentParser
from contextlib import closing, contextmanager
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from aiohttp import web

from monitor import review_store, storage
from monitor.phase6b import facts as sample
from monitor.phase6c import HOME, publish
from monitor.phase6c.facts import Archive
from monitor.phase6c.server import HOST, PORT, make_app
from monitor.phase6c.store import M, midnight, private_dir

DAY = "2026-12-16"
STOP = sample.bounds(DAY)[2]
ASOF = STOP+65*M
BANNER = (
    "隔离验收 · 6B 原卡与可见时间取自真实封存样本。仅验首封和交互。"
    "未载入原始盘口秒、事后线、五分钟决策、OI 或费率，不使用对应零值和缺口评估质量。"
    "临时日记随本次服务退出释放，请勿写入私人内容。"
)


@contextmanager
def trial():
    private_dir(HOME)
    with TemporaryDirectory(dir=HOME) as tmp:
        work = Path(tmp)
        source = work/"fixture"
        source.mkdir(mode=0o700)
        data = sample.Archive()  # 6B 自带的原始清单与对齐校验
        with closing(sqlite3.connect(source/"record.sqlite")) as db:
            db.executescript(storage.DDL)
        with closing(sqlite3.connect(source/"review.sqlite")) as v, v:
            v.executescript(review_store.DDL)
            for t, card in data.cards.items():
                if not card or card["visible"] > ASOF:
                    continue
                raw = storage.encode({k:x for k,x in card.items() if k not in ("visible","sha256")})
                if sha256(raw.encode()).hexdigest() != card["sha256"]:
                    raise ValueError("6B 首封原文摘要不匹配")
                # 原清单没有记录 fence 原文，使用空证据容器。不能因此推断真实盘口缺失。
                v.execute("INSERT INTO cards VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                          (card["version"], t, card["run"], card["generated"], card["visible"],
                           card["result"], None, None, card["compare"], raw, "{}"))
        output = work/"viewer"
        report = publish(source, ASOF, directory=output)
        viewer = Archive(output)
        old = data.review(DAY, ASOF, reveal=True)
        page = viewer.review(DAY, ASOF, reveal=True)
        for field in ("markets","chart","statuses","first_events_to_date","shown","eligible"):
            if old[field] != page[field]:
                raise ValueError("首封展示与原样本不符")
        for left, right in zip(old["events"], page["events"], strict=True):
            for field in ("start","visible","side","net","count","labels"):
                if left[field] != right[field]:
                    raise ValueError("首封事件或到期标签与原样本不符")
        print(BANNER, flush=True)
        print(f"默认北京日 {report['latest']}，可见 {page['shown']} 张，异动 {len(page['events'])} 次。"
              "与 6B 逐项对照通过。", flush=True)
        del data
        yield viewer


@web.middleware
async def banner(request, handler):
    response = await handler(request)
    if request.path == "/" and response.status == 200:
        response.text = response.text.replace(
            '<section id="sync"', '<aside class="sync warn">'+BANNER+'</aside><section id="sync"')
    return response


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true", help="仅比较结果，不启动 HTTP 服务")
    args = parser.parse_args()
    os.umask(0o077)
    with trial() as viewer:
        if not args.verify:
            app = make_app(viewer)
            app.middlewares.append(banner)
            web.run_app(app,host=HOST,port=PORT,access_log=None)


if __name__ == "__main__":
    main()
