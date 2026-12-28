"""从已经由上游验真的同代冷备追加北京日。只在事务末尾发布代次。"""
from decimal import Context, localcontext
from hashlib import file_digest, sha256
import json
from pathlib import Path
from struct import Struct
import time

from .. import supply_source as src
from ..minute_review import GRACE, candle
from ..phase6b.facts import EVENTS, MARKETS, stamp as date_of
from ..phase6b.journal import check, encode, decode
from ..storage import observed_number
from ..supply_validation import validate_card, validate_decision, validate_decision_fields
from .store import (HOME, M, ORIGIN, START, VERSION, cache, calendar, current, edition,
                    midnight, packed, sources, identity)

LIVE = {"oi_live": "rest_live", "funding_live": "ws"}
TAIL = 62*M


def index_cards(conn, v, stamp, limit, refresh):
    """对照既有全部原卡，防止不同来源、截断或重写。只给新增分钟做重解析。"""
    old = iter(conn.execute("SELECT t,seal FROM originals ORDER BY t"))
    previous = next(old, None)
    additions = []
    query = ("SELECT end,visible,result,generated,run,body,fence FROM cards "
             "WHERE version=? AND end>? AND end<=? AND visible<=? ORDER BY end")
    for t, visible, result, made, run, body, fence in v.execute(
            query, (src.MINUTE_VERSION, START, limit, stamp)):
        check(type(t) is int and t % M == 0, "首封分钟错位")
        seal = sha256(encode([t, visible, result, made, run]))
        seal.update(body.encode())
        seal.update(b"\0")
        seal.update(fence.encode())
        code = seal.digest()
        if previous and previous[0] <= t:
            check(previous == (t, code), "冷备缺失或改写过往首封，已保留原代次")
            previous = next(old, None)
            continue
        card, _ = src.card_row(v, t, stamp)
        validate_card(card, t, stamp)
        if made > t+GRACE+2000:
            check(all(f == {"grade":"unknown","reason":"deadline","side":None}
                      for f in card["markets"].values()), "超时卡含有早期行情")
        additions.append((t, visible, int(result in EVENTS), code))
        refresh.add(date_of(t-M))
    check(previous is None, "冷备缺失历史尾部，已保留原代次")
    conn.executemany("INSERT INTO originals VALUES(?,?,?,?)", additions)


def observed(db, lo, hi, at):
    """只读实际采集来源。保留修订顺序，选择时再按 ready 截断，坏值不回退。"""
    result = {k: [] for k in LIVE}
    for kind, origin in LIVE.items():
        sql = ("SELECT id,t,received,ready,value FROM market WHERE kind=? AND source=? "
               "AND t>=? AND t<? AND received<=ready AND ready<=? ORDER BY t,ready,received,id")
        for seq, t, received, ready, value in db.execute(sql, (kind, origin, lo, hi, at)):
            check(all(type(i) is int and i > 0 for i in (seq, t, received, ready))
                  and t <= received+1000, "实时补充资料时间异常")
            n = observed_number(value)
            valid = n is not None and (n > 0 if kind == "oi_live" else abs(n) <= 1)
            result[kind].append([seq, t, received, ready, str(n) if valid else None])
    return result


def revised(v, lo, hi, at):
    """证据页保留分钟及其后 3 次重读，按 ready 取已观察到的最新版。"""
    latest = {m: {} for m in MARKETS}
    query = ("SELECT channel,end,received,ready,seq,run,payload FROM evidence "
             "WHERE end>? AND end<=? AND channel IN ('spot_bar','perp_bar') "
             "AND ready<=? AND received<=ready AND end<=received "
             "ORDER BY ready,received,end,seq,run")
    for channel, end, received, ready, seq, run, body in v.execute(query, (lo, hi+3*M, at)):
        market = channel.split("_")[0]
        check(all(type(v) is int for v in (end, received, ready)) and end % M == 0,
              "事后行情时间异常")
        order = [ready, received, end, seq, run]
        revision = sha256(body.encode()).hexdigest()
        rows = json.loads(body)["rows"]
        check(type(rows) is list and len(rows) == 4, "事后行情页长度异常")
        for j, raw in enumerate(rows):
            t = end-(3-j)*M
            if lo < t <= hi:
                latest[market][t] = raw, order, revision
    bars = {m: {} for m in MARKETS}
    revisions = {m: {} for m in MARKETS}
    for market, data in latest.items():
        for t, (raw, order, revision) in data.items():
            mark = dict(order=order, digest=revision, valid=False)
            revisions[market][str(t)] = mark
            try:
                f = candle(raw, market, t)
            except (ValueError, TypeError, ArithmeticError, IndexError):
                # 新版不合格，不能拿上一版冒充最后一版。
                continue
            mark["valid"] = True
            bars[market][str(t)] = dict(f, high=raw[2], low=raw[3], ready=order[0])
    return bars, revisions


OLD_KEYS = set("cutoff input_hash recent_ids market vwap p95 p975 history_n rv med stratum "
               "book_valid_seconds book_60s book_signed written".split())


def legacy_point(db, t, stamp, timing):
    """Only used on sources proven to be from the pinned 5A release."""
    row=db.execute("SELECT result,body FROM decisions WHERE version=? AND t=?",
                   (src.DECISION_VERSION,t)).fetchone()
    if not row:return None
    kind,raw=row
    item=decode(raw.encode())
    if "written" not in item:
        check(kind=="gap" and item.get("reason")=="offline" and item.get("cutoff")==t+10000,
              "缺发布时间的非离线判定")
        return None
    check(type(item["written"]) is int,"五分钟写入时间非法")
    point=src.decision_value(kind,raw,item,t,stamp,isolate_early=True)
    if not point:return None
    written=point["written"]
    if written<t+10000 or (kind!="gap" and written>t+12000):
        fields=set(item)-{"reason"}
        check((fields==OLD_KEYS and item["input_hash"] is not None)
              or (kind=="gap" and fields=={"written","cutoff"}
                  and item.get("reason") in {"clock","deadline_missed"}),"旧版判定格式不符")
        validate_decision_fields(point,t,stamp)
        timing[str(t)]=dict(type="early" if written<t+10000 else "late",
                            written=written,sha256=point["sha256"])
        return None
    return point


def extract(v, db, day, lo, hi, stamp, *, legacy=False):
    timing={}
    rows, points, physical, valid_seconds = {}, {}, 0, []
    for t in range(lo+M, hi+1, M):
        card, fence = src.card_row(v, t, stamp)
        proven = (card and not fence.get("reason") and
                  t+GRACE <= fence.get("at", 0) <= card["generated"] <= t+GRACE+2000)
        marks = fence.get("depth") if proven else None
        book, counted = src.depth(db, t, marks if isinstance(marks, dict) else {})
        physical += counted["seconds"]
        valid_seconds.append((1 << 60)-1-sum(1 << j for j in counted["invalid_slots"]))
        if card:
            rows[str(t)] = dict(card=card, book=book)
        if t % src.S == 0:
            point = legacy_point(db,t,stamp,timing) if legacy else src.decision(db, t, stamp)
            if point:
                validate_decision(point, t, stamp)
                points[str(t)] = point
    bars, revisions = revised(v, lo, hi, stamp)
    return dict(day=day, rows=rows, points=points, timing=timing, physical=physical, valid_seconds=valid_seconds,
                observed=observed(db, lo, hi, stamp), revised=bars, revisions=revisions)


def consistent(old, new):
    """未封全的尾日可能补齐。已公布的证据不可在后续代次中消失。"""
    check(all(a & b == a for a,b in zip(old["valid_seconds"],new["valid_seconds"],strict=True)),
          "事后可查的历史盘口秒发生缺失")
    for market in MARKETS:
        for t, before in old["revisions"][market].items():
            after = new["revisions"][market].get(t)
            check(after and (after == before or after["order"] > before["order"]),
                  "事后行情修订丢失、改写或回退")
    for key in ("rows", "points", "timing"):
        check(all(new[key].get(k) == item for k, item in old.get(key,{}).items()),
              "历史已公布的卡、盘口或决策发生变化")
    for kind in LIVE:
        newer = {row[0]:row for row in new["observed"][kind]}
        check(all(newer.get(row[0]) == row for row in old["observed"][kind]),
              "旧持仓量或费率观测发生变化")


def extra(v, stop, limit, stamp):
    tail = {}
    for t in range(stop+M, limit+1, M):
        card, _ = src.card_row(v, t, stamp)
        if card:
            tail[str(t)] = card
    return tail


def evidence_digest(v, db, lo, hi, stamp):
    """按事件日对比输入，不能假定 ready 时间较早的行一定已在上一代出现。"""
    h = sha256()
    def update(rows):
        for row in rows:
            h.update(encode(row))
            h.update(b"\n")
    update(db.execute("SELECT id,kind,t,received,ready,value,source FROM market "
                      "WHERE kind IN ('oi_live','funding_live') AND t>=? AND t<? "
                      "AND received<=ready AND ready<=? ORDER BY kind,t,id", (lo, hi, stamp)))
    update(db.execute("SELECT t,result,body FROM decisions WHERE version=? AND t>? AND t<=? "
                      "AND (json_type(body,'$.written') IS NOT 'integer' "
                      "OR json_extract(body,'$.written')<=?) ORDER BY t",
                      (src.DECISION_VERSION, lo, hi, stamp)))
    update(v.execute("SELECT end,channel,run,seq,received,ready,payload FROM evidence "
                     "WHERE end>? AND end<=? AND channel IN ('spot_bar','perp_bar') "
                     "AND ready<=? ORDER BY end,channel,run,seq", (lo, hi+3*M, stamp)))
    # 必须给整条记录定序并计入内容，汇总计数无法识别原位改值或秒槽互换。
    header = Struct(">qBI")
    for t, ok, body in db.execute(
            "SELECT t,ok,CAST(body AS BLOB) FROM seconds WHERE t>=? AND t<? ORDER BY t",
            (lo, hi)):
        check(type(t) is int and ok in (0,1) and type(body) is bytes, "历史盘口秒结构异常")
        h.update(header.pack(t, ok, len(body)))
        h.update(body)
    return h.hexdigest()


def ingest(conn, v, db, stamp, old, formal, source_digest, coverage=None):
    stop = midnight(stamp-GRACE)
    days = calendar(stop)
    check(days, "尚无已过的北京日")
    if formal:
        first, _ = src.card_row(v, ORIGIN[0], stamp)
        check(first and (first["end"], first["visible"], first["sha256"]) == ORIGIN,
              "首封来源与原封存样本不符")
    last = old["stop"] if old else midnight(START)
    refresh = {d for d, (_, _, hi) in days.items() if hi > last}
    added = len(refresh)
    limit = min(stop+TAIL, (stamp-GRACE)//M*M)
    index_cards(conn, v, stamp, limit, refresh)
    changed = []
    for day, (_,lo,hi) in days.items():
        evidence = evidence_digest(v, db, lo, hi, stamp)
        if hi <= last and day not in refresh:
            previous = conn.execute("SELECT evidence FROM editions WHERE day=? "
                                    "ORDER BY asof DESC LIMIT 1", (day,)).fetchone()
            check(previous is not None, "已发布的历史日期缺失")
            if previous[0] == evidence:
                continue
        data = extract(v, db, day, lo, hi, stamp, legacy=coverage is not None)
        if hi <= last:
            consistent(edition(conn, day), data)
        conn.execute("INSERT INTO editions VALUES(?,?,?,?,?)", (day, stamp, *packed(data), evidence))
        changed.append(day)
    check(conn.execute("SELECT COUNT(DISTINCT day) FROM editions").fetchone()[0] == len(days),
          "本地派生库缺少日期")
    n, events, last_card = conn.execute(
        "SELECT COUNT(*),COALESCE(SUM(event),0),MAX(t) FROM originals WHERE t<=?", (stop,)
    ).fetchone()
    check(n > 0, "冷备中没有可见的历史首封卡")
    total = (stop-START)//M
    result = dict(version=VERSION, source_digest=source_digest, asof=stamp, start=START, stop=stop, latest=next(reversed(days)),
                  days=len(days), slots=total, cards=n, events=events, missing=total-n,
                  last_card=last_card, added=added, changed=changed, previous=old["asof"] if old else None,
                  added_start=max(last, START) if added else None, added_stop=stop if added else None)
    if coverage is not None:result['coverage']=coverage
    conn.execute("INSERT INTO generations VALUES(?,?,?,?)",
                 (stamp, encode(result), *packed(extra(v, stop, limit, stamp))))
    return result


def publish(source: Path, stamp: int, *, directory: Path = HOME, selection=None) -> dict:
    """A formal edition always starts from explicitly selected verified receipts."""
    coverage=None
    witness={}
    if Path(directory).resolve()==HOME:
        check(selection is not None,"正式发布须指定可核验回执")
        from ..phase5f.release import check_selection
        coverage=check_selection(Path(source),stamp,selection,witness)
    check(type(stamp) is int and START < stamp <= time.time_ns()//1_000_000,
          "冷备截止必须为已过的 UTC 毫秒")
    with localcontext(Context(prec=90)), cache(directory, write=True) as conn:
        old = current(conn)
        check(not old or stamp >= old["asof"], "拒绝回退到较旧冷备")
        with sources(source) as (review, record):
            # 同一截止必须对应同一份输入。只散列本地两份不可变副本。
            digests = []
            for name in ("review.sqlite", "record.sqlite"):
                with (Path(source)/name).open("rb") as stream:
                    digests.append(file_digest(stream, "sha256").digest())
            source_digest = sha256(b"".join(digests)).hexdigest()
            if coverage:
                check(source_digest==coverage["source_digest"],"复盘库与恢复摘要不符")
            if old and old["asof"] == stamp:
                check(old["source_digest"] == source_digest and old.get("coverage")==coverage,
                      "同一观察截止对应不同冷备")
                result=dict(old, added=0, changed=[], added_start=None, added_stop=None)
            else:
                result=ingest(conn,review,record,stamp,old,Path(directory)==HOME,source_digest,coverage)
            check(all(identity(p)==sig for p,sig in witness.items()),"恢复证据在发布期间变化")
            return result
