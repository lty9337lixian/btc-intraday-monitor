"""个人记录的生命周期及 HTTP 边界。使用 6B 私有临时目录，HTTP 走内存。"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
import os
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless

from aiohttp.test_utils import make_mocked_request
from multidict import CIMultiDict, MultiDict

from monitor.phase6b.facts import ASOF, DEFAULT, SOURCE, Archive, bounds
from monitor.phase6b.journal import (Conflict, HOME, Journal, decode, encode, pack)
from monitor.phase6b.server import (ADDRESS, ORIGIN, allowed, make_app, project)


def action(i=1, kind="lock", **changes):
    fields = dict(lock=dict(mode="first", at=bounds(DEFAULT)[2], trade="none", rules="固定规则",
                            reflection="复盘感想", question="是否延续？", due="2026-12-26"),
                  note=dict(text="补充说明"), check=dict(verdict="unsure", evidence="缺少观察证据"))
    item = dict(kind=kind, id=f"{i:032x}", day=DEFAULT, **fields[kind])
    item.update(changes)
    return item


class Notebook(TestCase):
    def setUp(self):
        HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
        temp = TemporaryDirectory(dir=HOME)
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.now = 1798128000000  # 北京时间 2026-12-25 00:00
        self.j = Journal(self.work, lambda: self.now)

    def test_lock_retry_reopen_check(self):
        original = self.j.append(action())
        self.assertEqual(original["created"], self.now)
        self.assertEqual(self.j.append(action()), original)
        with self.assertRaises(Conflict):
            self.j.append(action(2))
        with self.assertRaises(Conflict):
            self.j.append(action(reflection="试图修改"))
        with self.assertRaises(ValueError):
            self.j.append(action(2, "check"))
        reopened = Journal(self.work, lambda: self.now)
        self.assertEqual(reopened.append(action(3, "note"))["seq"], 2)
        earlier = reopened.view(DEFAULT, "first", bounds(DEFAULT)[2]-1)
        self.assertTrue(earlier["hidden"])
        self.assertEqual(earlier["records"], [])
        self.assertEqual(reopened.view(DEFAULT, "first", ASOF)["due_days"], [])
        self.now += 86_400_000
        self.assertEqual(reopened.view(DEFAULT, "first", ASOF)["due_days"], [DEFAULT])
        reopened.append(action(4, "check"))
        self.assertEqual(reopened.view(DEFAULT, "first", ASOF)["due_days"], [])
        with self.assertRaises(Conflict):
            reopened.append(action(5, "check"))
        self.assertEqual(reopened.view("2026-12-17", "first", ASOF)["rules"], "固定规则")
        self.now -= 1000
        with self.assertRaises(ValueError):
            self.j.export()

    def test_later_text_is_off_replay_and_nearest_day_wins(self):
        self.j.append(action())
        self.j.append(action(2, "note", text="42700.00"))
        self.now += 86_400_000
        self.j.append(action(3, "check", evidence="后验数字 42700.00"))
        early = self.j.view(DEFAULT, "first", bounds(DEFAULT)[2])
        self.assertFalse(early["complete"])
        self.assertEqual(len(early["records"]), 1)
        self.assertNotIn("42700.00", str(early))
        self.assertEqual(len(self.j.view(DEFAULT, "first", ASOF)["records"]), 3)
        self.j.append(action(4, day="2026-12-15", rules="旧规则", due="2026-12-27"))
        self.assertEqual(self.j.view("2026-12-17", "first", ASOF)["rules"], "固定规则")

    def test_sidecar_safety_and_concurrent_reads(self):
        def rw(i):
            return self.j.append(action(i + 2, "note")) if i % 7 == 0 else self.j.export()
        self.j.append(action())
        with ThreadPoolExecutor(max_workers=7) as workers:
            self.assertEqual(len(list(workers.map(rw, range(126)))), 126)
        self.assertEqual(len(decode(self.j.export())["entries"]), 19)
        os.symlink("missing", str(self.j.path) + "-journal")
        with self.assertRaises(ValueError):
            self.j.export()

    def test_export_recover_and_reject_conflicts(self):
        self.j.append(action())
        first = decode(self.j.export())
        self.j.append(action(2, "note"))
        latest = decode(self.j.export())
        spare = Journal(self.work/"recovery", lambda: self.now)
        self.assertEqual(spare.restore(first), 1)
        self.assertEqual(spare.restore(latest), 1)
        self.assertEqual(spare.restore(latest), 0)
        self.assertEqual(spare.export(), self.j.export())
        with self.assertRaises(Conflict):
            spare.restore(first)
        corrupt = deepcopy(latest)
        corrupt["entries"][1]["action"]["text"] = "被篡改"
        for data in (corrupt, pack(corrupt["entries"]), {}, {"abc": 4}):
            with self.assertRaises(ValueError):
                spare.restore(data)
        conflict = Journal(self.work/"different", lambda: self.now)
        conflict.append(action(3))
        with self.assertRaises(Conflict):
            conflict.restore(latest)
        self.assertEqual(spare.export(), self.j.export())

    def test_integrity(self):
        self.j.append(action())
        with sqlite3.connect(self.j.path) as db:
            for sql in ("DELETE FROM journal", "UPDATE journal SET body=NULL"):
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(sql)
            db.execute("DROP TRIGGER no_removal")
        with self.assertRaises(ValueError):
            Journal(self.work, lambda: self.now)
        self.assertEqual(self.j.path.stat().st_mode & 0o077, 0)

    def test_rules_and_bad_input(self):
        for bad in (dict(due="2026-12-25"), dict(due="2026-02-30"), dict(at=True),
                    dict(rules=" "), dict(trade="xyz"), dict(created=self.now-1),
                    dict(at=ASOF+1), dict(reflection="a"*601), dict(mode="final")):
            with self.assertRaises(ValueError):
                self.j.append(action(**bad))
        with self.assertRaises(ValueError):
            self.j.append(action(2, "note"))
        for data in (b'{"x":1,"x":2}', b'{"x":Infinity}', b'{"x":NaN}'):
            with self.assertRaises(ValueError):
                decode(data)
        self.j.append(action(mode="final", at=ASOF))
        self.assertTrue(self.j.view(DEFAULT, "first", ASOF)["hidden"])
        self.assertFalse(self.j.view(DEFAULT, "final", ASOF)["hidden"])

    def test_concurrent_lock(self):
        def attempt(i):
            try:
                return self.j.append(action(i))["seq"]
            except Conflict:
                return None
        with ThreadPoolExecutor(max_workers=2) as workers:
            self.assertEqual(list(workers.map(attempt, (4, 5))).count(1), 1)
        self.assertEqual(len(decode(self.j.export())["entries"]), 1)

    @skipUnless((SOURCE/"s1.gz").is_file(), "仅本机固定原始样本")
    def test_api_and_time(self):
        source = Archive()
        q = MultiDict(day=DEFAULT, reveal="1")
        with self.assertRaises(Conflict):
            project(source, self.j, q)
        self.j.append(action())
        q["at"] = str(bounds(DEFAULT)[2])
        page = project(source, self.j, q)
        self.assertEqual(page["events"][-1]["labels"][-1]["state"], "pending")
        q["at"] = str(ASOF)
        self.assertEqual(project(source, self.j, q)["events"][-1]["labels"][-1]["state"], "scorable")
        q["at"] = str(bounds(DEFAULT)[2]-1)
        with self.assertRaises(Conflict):
            project(source, self.j, q)
        q.add("day", DEFAULT)
        with self.assertRaises(ValueError):
            project(source, self.j, q)

    def test_csrf_and_rebinding(self):
        headers = {"Host": ADDRESS, "Origin": ORIGIN, "Content-Type": "application/json",
                   "Sec-Fetch-Site": "same-origin", "X-Review-Key": "key"}

        async def probe():
            def ok(head, method="POST", uri="/api/record"):
                return allowed(make_mocked_request(method, uri, headers=head), "key")
            self.assertTrue(ok(headers))
            for field in ("Host", "Origin", "Content-Type", "X-Review-Key"):
                copy = dict(headers)
                del copy[field]
                self.assertFalse(ok(copy))
                dup = CIMultiDict(headers)
                dup.add(field, headers[field])
                self.assertFalse(ok(dup))
            for field, value in (("Origin", "null"), ("Host", "localhost:8776"),
                                 ("Origin", "http://evil.invalid"), ("Sec-Fetch-Site", "cross-site"),
                                 ("Content-Type", "text/plain"), ("X-Review-Key", "wrong")):
                self.assertFalse(ok({**headers, field: value}))
            self.assertFalse(ok(headers, "OPTIONS"))
            self.assertFalse(ok(headers, uri="/api/record?x=1"))
            self.assertFalse(ok({"Host": ADDRESS}, "GET", "/api/backup"))
            app = make_app(object(), self.j)
            doc = await app.middlewares[0](make_mocked_request("POST", "/api/restore",
                                          headers={"Host": ADDRESS}), None)
            self.assertEqual(doc.status, 403)
            self.assertEqual(doc.headers["Cache-Control"], "no-store")
            self.assertEqual(doc.headers["X-Frame-Options"], "DENY")

        asyncio.run(probe())
