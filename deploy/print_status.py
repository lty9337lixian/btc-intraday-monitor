"""Print only telemetry for the BTC public feed from the private SSH channel."""
import json
import sys
from datetime import datetime, timedelta, timezone


def beijing(ms):
    return datetime.fromtimestamp(ms/1000, timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")


def show(d, report):
    if not d.get("run", {}).get("continuous"):
        raise SystemExit("当前接口不是服务器版。")
    print("BTCUSDT 服务器采集    北京时间", beijing(d["now"]))
    print("本进程启动", beijing(d["run"]["start"]), "   心跳", "正常" if d["running"] else "过期")
    feeds = {"校时": d["clock"], "预热": d["primed"], "现货": d["spot"], "永续": d["perp"],
             "10 基点盘口": (d["book"] or {}).get("i10") is not None, "持仓量": d["oi"], "标记价格": d["mark"]}
    print("    ".join(name+("正常" if value else "待恢复") for name,value in feeds.items()))
    total, opposite, gaps = d["counts"]
    print(f"服务器库累计判定 {total} 次，异向观察 {opposite} 次，判定缺口 {gaps} 次")
    raw = d.get("archive")
    if raw:
        print(f'原始盘口 {raw["bytes"]/1048576:.1f} MiB / {raw.get("cap",0)/1048576:.0f} MiB',
              "已到上限，暂停原始录制" if raw.get("state") == "full" else "")
    if d.get("rows"):
        print("最近一条判定", beijing(d["rows"][0]["t"]))
    for t, source, reason in d.get("issues", [])[:3]:
        print("最近记录", beijing(t), source, reason)
    if not report:
        print("尚未生成首份完整日报。日报按服务器首次采集起点每满 24 小时统计。")
        return
    print("\n最近一份完整质量日报")
    print(report["started_beijing"], "至", report["completed_beijing"])
    print(f'双市场可用 {report["both_usable"]}/{report["expected_points"]}，'
          f'判定不可用 {report["missing_points"]} 次，异向 {report["alerts"]} 次')
    print(f'10 基点盘口可用率 {report["book_fraction"]:.2%}，缺失 {report["book_invalid_seconds"]} 秒')
    print("盘口原始段按起始时间统计，约", round(report["raw_bytes_this_run"]/1048576,1), "MiB")
    print("完整日报含离线区间。上述数字只反映数据质量。")


if __name__ == "__main__":
    lines = [json.loads(line) for line in sys.stdin if line.strip()]
    if not lines:
        raise SystemExit("未获取到服务器状态。")
    show(lines[0], lines[1] if len(lines)>1 else None)
