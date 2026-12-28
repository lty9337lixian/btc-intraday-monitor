"""日复盘私人账。仅写独立目录，按顺序追加，备份只能补齐已知前缀。"""
from contextlib import contextmanager
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from threading import RLock

from .facts import ASOF, DAYS, ROOT, bounds, stamp

HOME = ROOT / "runtime/phase6b_20261225"
FORMAT = "btc-personal-notebook-v1"
GENESIS = "0" * 64
LIMIT = 4 * 1024**2
# 本机单用户服务，共享锁覆盖权限核验到 SQLite 关闭，避免同进程写入切换临时文件。
_STORAGE = RLock()
SCHEMA = (
    "CREATE TABLE journal(seq INTEGER PRIMARY KEY, body BLOB NOT NULL, digest TEXT NOT NULL UNIQUE)",
    "CREATE TRIGGER no_changes BEFORE UPDATE ON journal BEGIN SELECT RAISE(ABORT,'locked'); END",
    "CREATE TRIGGER no_removal BEFORE DELETE ON journal BEGIN SELECT RAISE(ABORT,'locked'); END",
)


class Conflict(ValueError):
    """写入将与已有记录冲突。"""


def check(ok, reason="记录格式不正确"):
    if not ok:
        raise ValueError(reason)


def encode(x):
    return json.dumps(x, ensure_ascii=False, allow_nan=False, separators=(",", ":"),
                      sort_keys=True).encode("utf-8")


def decode(raw):
    def unique(pairs):
        out = dict(pairs)
        check(len(out) == len(pairs))
        return out

    def reject(_):
        raise ValueError("非法数值")

    check(type(raw) is bytes and len(raw) <= LIMIT, "文件过大")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=reject)


def digest(obj):
    return sha256(encode(obj)).hexdigest()


def text(value, limit):
    check(type(value) is str and value.strip() and len(value) <= limit and
          all(c in "\n\t" or c.isprintable() or c == "\u3000" for c in value),
          "请完整填写文字并检查长度")


def inspect_action(action, now, by_day):
    check(type(action) is dict and action.get("day") in DAYS)
    day, kind = action["day"], action.get("kind")
    check(type(action.get("id")) is str and re.fullmatch("[0-9a-f]{32}", action["id"]))
    common = {"id", "day", "kind"}
    history = by_day.get(day, [])
    if kind == "lock":
        if history:
            raise Conflict("这天的判断已经锁定，只能追加")
        check(set(action) == common | {"mode", "at", "trade", "rules", "reflection", "question", "due"})
        at = action["at"]
        check(type(at) is int and bounds(day)[1] <= at <= min(ASOF, now), "复盘时点无效")
        check(action["mode"] == "first" or action["mode"] == "final" and at == ASOF)
        check(action["trade"] in ("none", "followed", "breach"))
        for field in ("rules", "reflection", "question"):
            text(action[field], 600)
        due = action["due"]
        check(type(due) is str and len(due) == 10 and date.fromisoformat(due).isoformat() == due
              and due > stamp(now), "核对日须晚于本机今天（北京时间）")
    elif kind in ("note", "check"):
        check(history, "先锁定判断")
        if kind == "note":
            check(set(action) == common | {"text"})
            text(action["text"], 1000)
        else:
            check(set(action) == common | {"verdict", "evidence"})
            check(action["verdict"] in ("yes", "no", "unsure"))
            text(action["evidence"], 1000)
            check(stamp(now) >= history[0]["action"]["due"], "尚未到核对日")
            if any(r["action"]["kind"] == "check" for r in history):
                raise Conflict("已核对，只能追加补充说明")
    else:
        raise ValueError("未知记录类型")


def validate(entries, now):
    check(type(entries) is list)
    grouped, seen = {}, set()
    previous, last = GENESIS, 0
    for i, row in enumerate(entries, 1):
        check(type(row) is dict and set(row) == {"seq", "prev", "action", "created", "digest"})
        at = row["created"]
        check(type(row["seq"]) is int and row["seq"] == i and row["prev"] == previous
              and type(at) is int and last <= at <= now, "记录顺序、时间或本机时钟异常")
        check(digest({k: v for k, v in row.items() if k != "digest"}) == row["digest"],
              "记录校验失败")
        action = row["action"]
        inspect_action(action, at, grouped)
        check(action["id"] not in seen, "重复请求编号")
        seen.add(action["id"])
        grouped.setdefault(action["day"], []).append(row)
        previous, last = row["digest"], at
    return grouped


def pack(rows):
    body = dict(format=FORMAT, entries=rows)
    obj = dict(body, checksum=digest(body))
    check(len(encode(obj)) <= LIMIT, "记录已达备份容量上限")
    return obj


def unpack(obj, now):
    check(type(obj) is dict and set(obj) == {"format", "entries", "checksum"}
          and obj["format"] == FORMAT, "不支持的备份格式")
    entries = obj["entries"]
    check(pack(entries)["checksum"] == obj["checksum"], "备份校验失败")
    validate(entries, now)
    return entries


def wall_ms():
    return time.time_ns() // 1_000_000


class Journal:
    def __init__(self, directory=HOME, clock=wall_ms):
        directory = Path(directory)
        check(directory == HOME or directory.is_relative_to(HOME))
        check(directory.resolve() == directory and HOME.resolve() == HOME,
              "个人记录目录不可重定向")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path = directory / "personal.sqlite3"
        self.clock = clock
        with self.transaction(create=True) as conn:
            objects = conn.execute("SELECT sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' "
                                   "ORDER BY rowid").fetchall()
            if not objects:
                for sql in SCHEMA:
                    conn.execute(sql)
            else:
                check([r[0] for r in objects] == list(SCHEMA), "个人库结构异常")
            self._read(conn, self.clock())

    @contextmanager
    def transaction(self, *, create=False, write=True):
        with _STORAGE, self._connection(create, write) as conn:
            yield conn

    @contextmanager
    def _connection(self, create, write):
        p = self.path
        check(p.parent.resolve() == p.parent and p.parent.stat().st_mode & 0o077 == 0,
              "个人记录目录须仅本机本人可读写")
        if create and not p.exists():
            try:
                os.close(os.open(p, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
            except FileExistsError:
                pass
        for ext in ("", "-journal", "-shm", "-wal"):
            file = p.with_name(p.name + ext)
            try:
                info = file.lstat()
            except FileNotFoundError:
                if ext:
                    continue
                raise
            check(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_mode & 0o077 == 0,
                  "个人库须为独立私有文件")
        mode = "rw" if write else "ro"
        conn = sqlite3.connect(p.as_uri() + "?mode=" + mode, uri=True, timeout=2, isolation_level=None)
        try:
            conn.execute("PRAGMA trusted_schema = OFF")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield conn
            conn.commit()
        finally:
            conn.close()  # 未提交写入自动回滚

    @staticmethod
    def _read(conn, now):
        rows = []
        for seq, body, seal in conn.execute("SELECT seq,body,digest FROM journal ORDER BY seq"):
            data = decode(body)
            check(type(data) is dict and data.get("seq") == seq and "digest" not in data)
            rows.append(dict(data, digest=seal))
        return rows, validate(rows, now)

    @staticmethod
    def _insert(conn, row):
        body = encode({k: v for k, v in row.items() if k != "digest"})
        conn.execute("INSERT INTO journal VALUES(?,?,?)", (row["seq"], body, row["digest"]))

    def append(self, action):
        check(type(action) is dict and type(action.get("id")) is str)
        with self.transaction() as conn:
            now = self.clock()
            rows, grouped = self._read(conn, now)
            for row in rows:
                if row["action"]["id"] == action["id"]:
                    if encode(row["action"]) != encode(action):
                        raise Conflict("请求编号重复且内容不同")
                    return row
            inspect_action(action, now, grouped)
            body = dict(seq=len(rows)+1, prev=rows[-1]["digest"] if rows else GENESIS,
                        created=now, action=action)
            row = dict(body, digest=digest(body))
            pack(rows + [row])
            self._insert(conn, row)
            return row

    def export(self):
        with self.transaction(write=False) as conn:
            rows, _ = self._read(conn, self.clock())
            return encode(pack(rows))

    def restore(self, obj):
        with self.transaction() as conn:
            now = self.clock()
            rows, _ = self._read(conn, now)
            incoming = unpack(obj, now)
            if incoming[:len(rows)] != rows:
                raise Conflict("备份与现有记录冲突或更旧，未覆盖任何记录")
            for row in incoming[len(rows):]:
                self._insert(conn, row)
            return len(incoming)-len(rows)

    def view(self, day, mode, at):
        """早于原锁定时点或从定稿回退首封时，不把后写的个人文字塞进历史页。"""
        with self.transaction(write=False) as conn:
            now = self.clock()
            rows, groups = self._read(conn, now)
        today = stamp(now)
        items = groups.get(day, [])
        lock = items[0]["action"] if items else None
        hidden = bool(lock and mode != "final" and (lock["mode"] == "final" or at < lock["at"]))
        past_rules = [r for r in rows if r["action"]["kind"] == "lock" and
                      r["action"]["day"] < day and (mode == "final" or
                      r["action"]["mode"] == "first" and r["action"]["at"] <= at)]
        queue = sorted([d for d, group in groups.items()
                        if group[0]["action"]["due"] <= today
                        and not any(r["action"]["kind"] == "check" for r in group)])
        # 笔记和到期核对可能含有看完后续行情才写下的文字，只在完整复盘时提供。
        complete = mode == "final" or at == ASOF
        visible = [] if hidden else items if complete else items[:1]
        inherited = max(past_rules, key=lambda r: r["action"]["day"], default=None)
        return dict(today=today, locked=bool(items), hidden=hidden, due_days=queue,
                    complete=complete, records=[dict(created=r["created"], action=r["action"])
                                                for r in visible],
                    rules=inherited["action"]["rules"] if inherited else "")
