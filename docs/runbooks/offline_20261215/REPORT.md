# BTC 日内监控　等待 72 小时数据期间的三项开发

2026 年 12 月 15 日，北京时间。三项均已在本机实现、经三位未参与相应开发的独立 Agent 分别审查、修复及复核。在各自的离线验收范围内，没有剩余阻断项。**小妮继续沿用原版采集。** 本轮仅通过原有只读工具低优先级取了一次已封存的小窗口，未部署、重启、写库、改配置、迁移历史、调整额度或购买空间。

## 可以直接查看

- [两次真实主动卖出异动的复盘页](events/review.html)能展开查看原卡、后续 5、15、60 分钟的价格走势和证据等级。[首日复盘页](day/review.html)显示预热和无异动时如何统计。两份 HTML 均可单独在本机打开，数据固定在各自的观察截止时间。
- [高峰盘口试验](DEPTH.md)给出 15 段共 6,187 条增量的逐段结果。固定阈值与快速收窄条件各触发 5 次，唯一一次不同的触发提前 718 毫秒。真实请求时延、快照接管和减少缺秒的效果尚无实测。
- [留存与恢复](STORAGE.md)给出两个停采样本的完整恢复检查和三档空间预算。10 个文件逐一恢复相符，保留 30,878 条成交记录及原来的跳号证据。按首日增速的 1.5 倍预估，建议先把 192 GiB 可用独立空间作为预算参考。当前未建立在线或异地备份。
- [复盘计算与边界](FOLLOWUP.md)列出计时规则及重叠。首日 1,440 分钟中仅 14 分钟具备筛选基准，均为正常。另一个指定窗口出现两次异动。后续同一段行情被多次观察，无法由此判断方向预测能力。

## 验收状态

| 工作 | 专项单测 | 独立审查后的处理 | 尚未验证 |
| --- | ---: | --- | --- |
| 高峰盘口提前刷新 | 13 | 明示身份、时钟、同毫秒下穿、增量结构、同编号价量冲突均已复核 | 真实网络时延和高峰改善 |
| 长期留存准备 | 16 | 路径隔离、链接、恢复标记、重试空间与刷盘问题已复核，强制中止后两种场景恢复通过 | 活动库一致快照、异地恢复、真实扩盘 |
| 5C2 后续复盘 | 17 | 可用分母、输入摘要、公布时间、零成交、缺价、精度和舍入均已复核 | 大样本效果、生产页面集成 |

本机全量 **375 项测试通过**，已包含以上 46 项和原 5C1 的 22 项。另有 4 项前期验收脚本测试通过。两条分析库写入告警来自隔离故障注入。热力图 80 组网格、554,112 个色块通过。原历史 26,208 个时点、526 个事件、103 对配对复现，差异 0。此前的 57 个候选文件和 4 个 5C1 文件摘要均未变化。新增代码没有接入采集循环、原提醒、标签或交易接口。首日实样只代表对应时段，未对本轮查询之后的实时健康重新做全天认证。

## 下一次判断

北京时间 **2026 年 12 月 17 日 13:55:30 后**，原 5A 的首个完整 72 小时窗口达到[约定复查时间](../acceptance_20261215/REPORT.md)。届时按 4,320 个自然分钟、864 个五分钟时点和 259,200 个自然秒核对。至少 860 个五分钟时点双边按时可用，至少 256,608 秒盘口有效。单列万笔高峰、逐笔与盘口联合覆盖、重连、时钟、服务资源和档案余量，再重新选择容量。完整窗口末尾异动的 60 分钟结果仍需等终点卡发布，可以先列待到。

保留原 8 GiB 盘口、4 GiB 逐笔、1 GiB 分析库和原历史。达标不会自动发布。后续部署、扩盘、购买或迁移均需明确范围。未设置后台唤醒或定时部署。研究仍处于工程观察阶段，未启动正式样本外检验，未生成 AI 交易建议。

## 本机复查入口

在 BTC 项目根目录执行。真实试采数据与压缩输入保存在本机被忽略的 runtime 目录，只有复核结果和摘要列入本次文档。下列命令为复核运行时新建隔离输出目录，不会覆盖原回执。清单核对通过后再使用结果。

```sh
set -eC
umask 077
d=docs/runbooks/offline_20261215
shasum -a 256 --quiet -c docs/runbooks/foundation_20261215/local.sha256
shasum -a 256 --quiet -c docs/runbooks/acceptance_20261215/supply.sha256
shasum -a 256 --quiet -c "$d/sources.sha256"
shasum -a 256 --quiet -c "$d/deliverables.sha256"
out=$(mktemp -d runtime/offline-confirm-XXXXXXXX)
.venv/bin/python -B -m docs.runbooks.offline_20261215.replay_depth > "$out/depth.json"
cmp "$d/depth_result.json" "$out/depth.json"
.venv/bin/python -B -m docs.runbooks.offline_20261215.archive_trial > "$out/archive.json"
cmp "$d/archive_result.json" "$out/archive.json"
for kind in day events; do
  if [ "$kind" = day ]; then
    src=runtime/acceptance_20261215/supply24_01.jsonl.gz
  else
    src=runtime/offline_20261215/event4_01.jsonl.gz
  fi
  sig=$(awk -v file="$src" '$2==file {print $1}' "$d/sources.sha256")
  .venv/bin/python -B -m monitor.followup "$src" "$out/$kind" --sha256 "$sig"
  for item in observations.json review.html manifest.json; do
    cmp "$d/$kind/$item" "$out/$kind/$item"
  done
done
.venv/bin/python -B -m unittest discover -s tests -t . -q
.venv/bin/python -B -m unittest docs.runbooks.acceptance_20261215.test_acceptance -q
node tests/heatmap_geometry.cjs
.venv/bin/python -B -m monitor.replay
```
