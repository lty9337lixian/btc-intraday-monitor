"""6C 的独立私人账。复用 6B 事务、只追加结构和内容校验，支持原备份前缀。"""
from datetime import date
import re

from ..minute_review import GRACE
from ..phase6b import journal as legacy
from ..phase6b.facts import stamp
from ..phase6b.journal import (Conflict, GENESIS, LIMIT, SCHEMA, check, decode, digest, encode,
                               text, wall_ms)
from .store import HOME, START, cache, midnight, private_dir

FORMAT = "btc-personal-notebook-v2"


def inspect(action, now, groups, *, new=False):
    check(type(action) is dict and type(action.get("day")) is str)
    day, kind = action["day"], action.get("kind")
    check(len(day) == 10 and stamp(START) <= day < stamp(now)
          and date.fromisoformat(day).isoformat() == day, "复盘日期无效")
    check(type(action.get("id")) is str and re.fullmatch("[0-9a-f]{32}", action["id"]))
    history = groups.get(day, [])
    common = {"day", "kind", "id"}
    if kind == "lock":
        if history:
            raise Conflict("这天的判断已经锁定，只能追加")
        if not new and "generation" not in action:
            # v1 原文连同历史摘要原样保留，不改写当初的采样边界。
            legacy.inspect_action(action, now, groups)
            return
        check(set(action) == common | {"generation","mode","at","rules","trade","reflection",
                                        "question","due"})
        at, generation = action["at"], action["generation"]
        check(type(generation) is int and type(at) is int and START <= at <= generation <= now
              and day <= stamp(at) and day < stamp(generation-GRACE), "复盘时点或冷备日期不符")
        check(action["mode"] == "first" or action["mode"] == "final" and at == generation)
        check(action["trade"] in ("none", "followed", "breach"))
        for field in ("rules","reflection","question"):
            text(action[field],600)
        due = action["due"]
        check(type(due) is str and len(due) == 10 and date.fromisoformat(due).isoformat() == due
              and due > stamp(now), "核对日须晚于本机今天（北京时间）")
    elif kind in ("note","check"):
        check(history, "先锁定判断")
        if kind == "note":
            check(set(action) == common | {"text"})
            text(action["text"],1000)
        else:
            check(set(action) == common | {"verdict","evidence"})
            check(action["verdict"] in ("yes","no","unsure"))
            text(action["evidence"],1000)
            check(stamp(now) >= history[0]["action"]["due"], "尚未到核对日")
            if any(r["action"]["kind"] == "check" for r in history):
                raise Conflict("已核对，只能追加补充说明")
    else:
        raise ValueError("未知记录类型")


def validate(rows, now):
    check(type(rows) is list)
    groups, seen = {}, set()
    prev, last = GENESIS, 0
    for i, row in enumerate(rows, 1):
        check(type(row) is dict and set(row) == {"seq","created","action","prev","digest"})
        at, action = row["created"], row["action"]
        check(type(row["seq"]) is int and row["seq"] == i and row["prev"] == prev
              and type(at) is int and last <= at <= now, "记录顺序、写入时间或本机时钟异常")
        check(row["digest"] == digest({k:v for k,v in row.items() if k!="digest"}), "记录校验失败")
        inspect(action, at, groups)
        check(action["id"] not in seen, "重复请求编号")
        groups.setdefault(action["day"], []).append(row)
        seen.add(action["id"])
        prev, last = row["digest"], at
    return groups


def pack(rows):
    data = dict(format=FORMAT, entries=rows)
    result = dict(data, checksum=digest(data))
    check(len(encode(result)) <= LIMIT, "记录已达备份容量上限")
    return result


def unpack(obj, now):
    check(type(obj) is dict and set(obj) == {"format","entries","checksum"})
    if obj["format"] == legacy.FORMAT:
        return legacy.unpack(obj, now)
    check(obj["format"] == FORMAT, "不支持的备份格式")
    rows = obj["entries"]
    check(pack(rows)["checksum"] == obj["checksum"], "备份校验失败")
    validate(rows, now)
    return rows


class Journal(legacy.Journal):
    def __init__(self, directory=HOME, clock=wall_ms):
        self.source = private_dir(directory)
        self.path = private_dir(self.source/"notebook")/"personal.sqlite3"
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

    @staticmethod
    def _read(conn, now):
        rows = []
        for seq, body, seal in conn.execute("SELECT seq,body,digest FROM journal ORDER BY seq"):
            data = decode(body)
            check(type(data) is dict and data.get("seq") == seq and "digest" not in data)
            rows.append(dict(data, digest=seal))
        return rows, validate(rows, now)

    def append(self, action):
        check(type(action) is dict and type(action.get("id")) is str)
        with self.transaction() as conn:
            now = self.clock()
            rows, groups = self._read(conn, now)
            for row in rows:
                if row["action"]["id"] == action["id"]:
                    if encode(row["action"]) != encode(action):
                        raise Conflict("请求编号重复且内容不同")
                    return row
            inspect(action, now, groups, new=True)
            if action["kind"] == "lock":
                # 浏览器仍可能在编辑上一代。允许锁定本人实际打开过的旧代次。
                with cache(self.source) as data:
                    check(data.execute("SELECT 1 FROM generations WHERE asof=?",
                                       (action["generation"],)).fetchone(), "复盘代次不存在")
            body = dict(seq=len(rows)+1, prev=rows[-1]["digest"] if rows else GENESIS,
                        created=now, action=action)
            row = dict(body, digest=digest(body))
            pack(rows+[row])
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
            validate(incoming, now)
            if incoming[:len(rows)] != rows:
                raise Conflict("备份与现有记录冲突或更旧，未覆盖任何记录")
            pack(incoming)
            for row in incoming[len(rows):]:
                self._insert(conn, row)
            return len(incoming)-len(rows)

    def view(self, day, mode, at, asof):
        with self.transaction(write=False) as conn:
            now = self.clock()
            rows, groups = self._read(conn, now)
        today = stamp(now)
        items = groups.get(day, [])
        lock = items[0]["action"] if items else None
        hidden = bool(lock and (lock["at"] > at or lock["mode"] == "final" and mode != "final"))
        complete = mode == "final" or at == asof
        past_rules = [r for r in rows if r["action"]["kind"] == "lock"
                      and r["action"]["day"] < day and r["action"]["at"] <= at
                      and (mode == "final" or r["action"]["mode"] == "first")]
        inherited = max(past_rules, key=lambda r:r["action"]["day"], default=None)
        queue = sorted(d for d, group in groups.items() if d < stamp(asof-GRACE)
                       and group[0]["action"]["due"] <= today
                       and not any(r["action"]["kind"] == "check" for r in group))
        visible = [] if hidden else items if complete else items[:1]
        return dict(today=today, locked=bool(items), hidden=hidden, due_days=queue,
                    complete=complete, records=[dict(created=r["created"],action=r["action"])
                                                 for r in visible],
                    rules=inherited["action"]["rules"] if inherited else "")
