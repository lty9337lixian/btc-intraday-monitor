"""Read a consistent snapshot of the most recent trial and expose coverage gaps."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json

from .feed import STEP, floor_bar, now_ms
from .report import health
from .rules import VERSION, GRACE
from .storage import DATA, DB

BEIJING = timezone(timedelta(hours=8))


def local(t):
    return datetime.fromtimestamp(t / 1000, BEIJING).isoformat(timespec="milliseconds")


def distribution(values):
    if not values:
        return {"n": 0, "median": None, "p95": None, "max": None}
    s = sorted(values)
    return {"n": len(s), "median": s[(len(s)-1)//2],
            "p95": s[(len(s)*95-1)//100], "max": s[-1]}


def interruptions(con, first, duration):
    """Count both bad samples and entirely absent seconds in the denominator."""
    end = first + 1000 * duration
    cursor = first
    gaps = []
    for (t,) in con.execute(
            "SELECT t FROM seconds WHERE ok=1 AND t>=? AND t<? ORDER BY t", (first, end)):
        if t > cursor:
            gaps.append([local(cursor), (t-cursor)//1000])
        cursor = t + 1000
    if cursor < end:
        gaps.append([local(cursor), (end-cursor)//1000])
    return gaps


def latency(con, market, lo, hi):
    rows = con.execute("""
        SELECT t,received,ready FROM bars WHERE market=? AND origin='ws'
        AND t BETWEEN ? AND ? AND ready IS NOT NULL ORDER BY t,id""", (market, lo, hi))
    distinct = {}
    for t, received, ready in rows:
        distinct.setdefault(t, (received - t, max(received, ready) - t))
    return {"first_received_ms": distribution([v[0] for v in distinct.values()]),
            "first_ready_ms": distribution([v[1] for v in distinct.values()]),
            "ready_scope": "publication_marker_only",
            "ready_by_cutoff": sum(v[1] <= GRACE for v in distinct.values())}


def audit(db, window=None):
    con = db.conn
    r = health(db, window)
    run = db.status().get("run", {})
    is_current = run.get("state") == "active" and 0 <= now_ms() - run.get("at", 0) < 12000
    state = ("finished" if r["full_duration"] else "stopped") if r["stop"] else (
        "running" if is_current else "no_fresh_heartbeat")
    start = r["start"]
    n = r["observed_seconds"]
    first = floor_bar(start if window is None else start-GRACE) + STEP
    last = first + (r["expected_points"]-1)*STEP
    gaps = interruptions(con, start//1000*1000, n)
    decisions = {t: (k, json.loads(v)) for t, k, v in con.execute(
        "SELECT t,result,body FROM decisions WHERE version=? AND t BETWEEN ? AND ?",
        (VERSION, first, last))}
    missing = []
    totals = Counter()
    for t in range(first, last+1, STEP):
        kind, item = decisions.get(t, ("absent", {}))
        totals[kind] += 1
        if kind in ("absent", "gap") or any(
                item.get("market", {}).get(m, {}).get("ratio") is None for m in ("spot", "perp")):
            missing.append([local(t), item.get("reason", kind)])
    size = 0
    for path in (db.directory / "depth").glob("*.ndjson.gz"):
        stamp = path.name.split("-", 1)[0]
        if stamp.isdigit() and int(stamp) >= start and (not window or int(stamp) < window[1]):
            size += path.stat().st_size
    have_day = (r["full_duration"] or r["budget_seconds"] is None) and n >= 86400 and r["book_ok"] >= n*.99
    four_days = round(size * 345600/n) if have_day and not any(
        src == "archive" for src, _, _ in r["issues"]) else None
    due = r["expected_points"]
    r.update(state=state, started_beijing=local(start),
             scheduled_end_beijing=local(start + 1000*r["budget_seconds"]) if r["budget_seconds"] else None,
             completed_beijing=local(r["stop"]) if r["stop"] else None,
             both_fraction=r["both_usable"]/due if due else None,
             ws={m: latency(con, m, first, last) for m in ("perp","spot")},
             results=dict(totals), unavailable_decisions=missing,
             book_invalid_seconds=n-r["book_ok"], book_gap_windows=gaps,
             raw_bytes_this_run=size, estimated_raw_bytes_72h_plus_24h=four_days)
    return r


def human(r):
    status = {"running": "采集中", "finished": "已到计划时长", "stopped": "提前停止",
              "no_fresh_heartbeat": "未检测到新鲜心跳"}[r["state"]]
    print(f"BTCUSDT 只读试采  ·  {status}  ·  北京时间")
    if r["budget_seconds"] is None:
        print("服务器持续采集，本次启动", r["started_beijing"], r["completed_beijing"] or "")
        print(f'本进程已观察 {r["observed_seconds"]:,} 秒，跨重启覆盖率请查 reports 目录的独立日报。')
    else:
        print("启动", r["started_beijing"], "  实际结束" if r["stop"] else "  计划结束",
              r["completed_beijing"] or r["scheduled_end_beijing"])
        print(f'已观察 {r["observed_seconds"]:,} / {r["budget_seconds"]:,} 秒')
    print(f'双市场判定可用 {r["both_usable"]} / {r["expected_points"]}，'
          f'异向 {r["alerts"]} 次，缺失或不可用 {r["missing_points"]} 次')
    for m, title in (("spot", "现货"), ("perp", "永续")):
        s = r["ws"][m]
        d = s["first_received_ms"]
        if d["n"]:
            print(f'{title} WS 首次收线延迟  中位数 {d["median"]} ms，P95 {d["p95"]} ms，'
                  f'最大 {d["max"]} ms，10 秒内标记发布 {s["ready_by_cutoff"]} / {d["n"]}（提交完成时间需另核）')
        else:
            print(f"{title}  本轮暂无已到判定时间的 WS 收盘记录")
    pct = "待采样" if r["book_fraction"] is None else f'{r["book_fraction"]:.2%}'
    gaps = r["book_gap_windows"]
    print(f'10 基点盘口有效 {pct}，缺失 {r["book_invalid_seconds"]:,} 秒，'
          f'共 {len(gaps)} 段，最长 {max((n for _, n in gaps), default=0)} 秒')
    for stamp, duration in gaps[-5:]:
        print("  ", stamp, "起", duration, "秒不可用")
    for stamp, why in r["unavailable_decisions"][-5:]:
        print("  ", stamp, "判定不可用", why)
    for source, why, count in r["issues"]:
        print("  ", source, why, count, "次")
    print(f'本轮盘口压缩数据 {r["raw_bytes_this_run"]/1048576:.2f} MiB')
    size = r["estimated_raw_bytes_72h_plus_24h"]
    if size is not None:
        print(f"按本轮速率估计，72 小时加 24 小时余量约需 {size/1048576:.1f} MiB，仅含盘口压缩数据。")
    else:
        print("尚无完整且录制充分的日样本，暂不估算下一阶段空间。")
    print("仅衡量数据质量。完整回放校验请使用 monitor.report --verify。")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--json", action="store_true")
    args = p.parse_args()
    path = DATA.parent/"smoke" if args.smoke else DATA
    if not (path/"record.sqlite").is_file():
        raise SystemExit("尚无试采数据库。")
    db = DB(path, readonly=True)
    try:
        db.conn.execute("BEGIN")
        if not db.conn.execute("SELECT 1 FROM runs LIMIT 1").fetchone():
            raise SystemExit("等待第一轮采集开始。")
        result = audit(db)
    finally:
        db.close()
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        human(result)


if __name__ == "__main__":
    main()
