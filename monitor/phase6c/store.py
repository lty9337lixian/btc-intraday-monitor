"""北京日复盘的私有派生库。只接受同项目已验证冷备，绝不打开运行库。"""
from contextlib import closing, contextmanager
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import zlib

from ..phase6b.facts import DAY, M, ROOT, START as OLD_START, stamp as date_of
from ..phase6b.journal import check, encode

START = OLD_START - M  # 13:51 交接分钟也保留
HOME = ROOT / "runtime/phase6c_20261225"
VERIFIED = ROOT / "runtime/phase5f_20261225/verified"
VERSION = "btc-bjt-review-v2"
ORIGIN = (1797227580000, 1797227595004,
          "efb9e0ee96b36fe4cc8b0f4f5bad69ac53512c2ea22e4949431b5353ee794385")
OFFSET = 480*M
SQL = (
    "CREATE TABLE generations(asof INTEGER PRIMARY KEY, receipt BLOB, tail BLOB, seal TEXT)",
    "CREATE TABLE editions(day TEXT, asof INTEGER, body BLOB, seal TEXT, evidence TEXT, PRIMARY KEY(day,asof)) WITHOUT ROWID",
    "CREATE TABLE originals(t INTEGER PRIMARY KEY, visible INTEGER, event INTEGER, seal BLOB)",
    "CREATE INDEX event_count ON originals(t,visible) WHERE event=1",
)


def midnight(at):
    return (at + OFFSET) // DAY * DAY - OFFSET


def calendar(stop):
    return {date_of(t): [t, max(t, START), t+DAY]
            for t in range(midnight(START), stop, DAY)}


def packed(obj):
    data = zlib.compress(encode(obj), 3)
    return data, sha256(data).hexdigest()


def unpacked(data, seal):
    import json
    check(sha256(data).hexdigest() == seal, "本地行情派生数据校验失败")
    return json.loads(zlib.decompress(data))


def identity(path, *, private=False):
    info = path.lstat()
    check(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size >= 0,
          "须为独立普通文件")
    if private:
        check(info.st_uid == os.getuid() and info.st_mode & 0o077 == 0, "本地行情文件必须私有")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def source_files(source):
    source = Path(source)
    check(source.is_absolute() and source.resolve(strict=True) == source and source.is_dir(),
          "冷备目录须为原始绝对路径")
    temporary = Path(tempfile.gettempdir()).resolve()
    # 测试与临时恢复也必须位于独立子目录，防止误用本项目的采集/试采目录。
    approved = (source.parent == VERIFIED or HOME in source.parents or
                temporary in source.parents or Path("/private/tmp") in source.parents)
    check(approved and not set(source.parts) & {"live", "server", "current"}, "仅接受本地冷备目录")
    check(not any(os.path.lexists(source/n) for n in ("capture.lock", "review.publish")),
          "拒绝有采集标记的目录")
    out = {}
    for name in ("review.sqlite", "record.sqlite"):
        path = source / name
        check(not any(os.path.lexists(str(path)+x) for x in ("-wal", "-shm", "-journal")),
              "冷备不能带有运行时旁车文件")
        out[path] = identity(path)
    return out


@contextmanager
def sources(source):
    files = source_files(source)
    def connect(path):
        return sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True, timeout=1)
    review, record = files
    with closing(connect(review)) as v, closing(connect(record)) as db:
        for conn, required in ((v, {"cards", "evidence"}), (db, {"market", "seconds", "decisions"})):
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA trusted_schema=OFF")
            tables = dict(conn.execute("SELECT name,type FROM sqlite_master"))
            check(all(tables.get(t) == "table" for t in required), "冷备缺少必要的历史表")
        yield v, db
    check(source_files(source) == files, "冷备在处理期间发生变化")


def private_dir(directory):
    path = Path(directory)
    check(path.is_relative_to(HOME) and path.resolve() == path, "本机目录不可重定向")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    check(path.stat().st_uid == os.getuid() and path.stat().st_mode & 0o077 == 0,
          "本地复盘目录必须私有")
    return path


@contextmanager
def cache(directory=HOME, *, write=False):
    path = private_dir(directory)/"daily.sqlite3"
    if write:
        try:
            os.close(os.open(path, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600))
        except FileExistsError:
            pass
    identity(path, private=True)
    for ext in ("-journal", "-shm", "-wal"):
        try:
            identity(path.with_name(path.name+ext), private=True)
        except FileNotFoundError:
            pass
    uri = path.as_uri() + ("?mode=rw" if write else "?mode=ro")
    with closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as conn:
        conn.execute("PRAGMA trusted_schema=OFF")
        if write:
            check(conn.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",))
            conn.execute("PRAGMA synchronous=FULL")
        else:
            conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        schema = [s for s, in conn.execute(
            "SELECT sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY rowid")]
        if not schema and write:
            for sql in SQL:
                conn.execute(sql)
        else:
            check(schema == list(SQL), "本地行情派生库结构不正确")
        yield conn
        conn.commit()


def current(conn):
    from ..phase6b.journal import decode
    row = conn.execute("SELECT asof,receipt FROM generations ORDER BY asof DESC LIMIT 1").fetchone()
    if row is None:
        return None
    info = decode(row[1])
    check(info["asof"] == row[0] and info["version"] == VERSION
          and info["stop"] == midnight(row[0]-15000), "本地行情代次不匹配")
    return info


def edition(conn, day):
    row = conn.execute("SELECT body,seal FROM editions WHERE day=? ORDER BY asof DESC LIMIT 1",
                       (day,)).fetchone()
    check(row is not None, "本地缺少整日派生数据")
    obj = unpacked(*row)
    check(obj["day"] == day, "派生数据与所选日期不符")
    return obj
