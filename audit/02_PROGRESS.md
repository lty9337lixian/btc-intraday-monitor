# 02　从立项到 6J 的逐阶段账目

[首页](../README.md) · [上一页](01_ARCHITECTURE.md) · [下一页](03_REVIEW.md)

整理日为 2026 年 12 月 28 日，北京时间。只核对现有资料，本版没有重新访问服务器。下文的“发布”只指有对应切换回执，“演练”对应特定样本或故障注入，“研究”对应特定日期和协议。三者不能互代。

## 12 月 13–14 日　先把采集与可追溯性建立起来

前四阶段的早期材料按功能记录，部分能力交叉交付。下表按其职责整理，具体发布时间以各回执为准。

| 范围 | 工作与证据 | 尚缺或已经纠正的判断 |
| --- | --- | --- |
| 1　基础记录和看板 | [首批开发](../docs/runbooks/DEVELOPMENT_20261213.md) 与 [部署](../docs/runbooks/DEPLOYMENT_20261213.md)。本机原型后由服务器持续采公开行情。加入校时、五分钟规则、盘口及记录状态 | 本机关闭不直接结束服务器服务。远端运行不保证 Mac 更新或告警 |
| 2　行情背景 | [历史序列](../docs/runbooks/MARKET_HISTORY_20261213.md)。持仓量、基差、费率、标记价格与两市行情 | 实时观测、历史拉取和结算费率口径不同 |
| 3　主动成交 | [订单流](../docs/runbooks/ORDER_FLOW_20261213.md)。逐笔、买卖方向、累计差额、价仓四象限，保留缺口 | 交易编号与成交时间要分别对账。不能从吃单方向推出交易者身份 |
| 4　盘口和初审 | [热力图](../docs/runbooks/HEATMAP_20261213.md) · [容量](../docs/runbooks/CAPACITY_20261213.md) · [第三方复查](../docs/runbooks/AUDIT_1_4_20261213.md)。原始段上限从最初较小的设置提高到 8 GiB | 原先 110 项测试通过，但 40 分钟抽样仍少了现货 516 笔、永续 5,425 笔。它们来自早期版本，不能外推为现在的漏采率 |
| 4.5　逐笔改造 | [实施与验收](../docs/runbooks/PHASE_4_5_20261214.md)。将推送接收与写入拆开、双锚点校验、两市分别补查、五项汇总对账，曾发布 | 有限页、短时缓存和网络故障仍有边界。后来的两起差异见[专项](03_REVIEW.md) |

## 12 月 14–24 日　分钟复盘、回放和高峰验收

- **5A 已有发布记录。** [设计](../docs/runbooks/PHASE_5_DESIGN_20261214.md) · [本机复核](../docs/runbooks/PHASE_5A_20261214.md) · [正式切换](../docs/runbooks/PHASE_5A_RELEASE_20261214.md)。12 月 14 日 13:51:25 切换，原主库、逐笔库和盘口保留，加入独立分钟库。分钟首封与后来的成交核对、价格和盘口覆盖分离。主界面每五分钟与每分钟各有独立逻辑。
- **5B 已经隔离验证。** [五秒详情](../docs/runbooks/PHASE_5B_20261214.md) 将一分钟分成 12 片，查看主动成交、最大单笔和盘口反应，缺证据时留空。[基础修复](../docs/runbooks/foundation_20261215/REPORT.md) 处理可得时间与重放，不能视为已入生产。
- **5C1** [样本清单](../docs/runbooks/acceptance_20261215/SUPPLY.md) 区分首封与后验数据。**5C2** [事件回看](../docs/runbooks/offline_20261215/FOLLOWUP.md) 延后展开 5、15、60 分钟路径。**5C3** [跨窗复盘](../docs/runbooks/check_20261220/REPORT.md) 保留有效与缺失的所有分母。这些是离线工具。
- **首日与两轮 72 小时。** [首日](../docs/runbooks/acceptance_20261215/REPORT.md) 1,440 张卡，10 bp 盘口有效 85,757 / 86,400 秒。完整联合回看的万笔分钟只有 13 / 74。12 月 14 日 13:52 至 20 日 15:45 的总窗口含额外 113 分钟，两个 72 小时基础供数通过。万笔分钟仅 101 / 627 可在当时同时回看两市逐笔和盘口，全部 73 个实际异动仅 5 个满足联合条件。不能将其余 68 个都叫作漏掉成交。
- **等数据期间的工程。** [盘口与存储试验](../docs/runbooks/offline_20261215/REPORT.md)、[四代恢复](../docs/runbooks/retention_20261220/REPORT.md)、[高峰核查](../docs/runbooks/peak_20261220/REPORT.md) 在停采样本、临时副本及既有档案上验证。没有证明持续运行的三库已在异机恢复，也没有量出生产高峰覆盖改善。

### 5D 实验为何没有整包上线

[五项原始报告](../docs/runbooks/phase5d_20261224/REPORT.md) · [代码](../monitor/phase5d/) · [v3 候选](baselines/5D/)

| 项目 | 试验结论 | 审查边界 |
| --- | --- | --- |
| 5D-1 查询 | 90 天等量证据，单次重建中位 48.580 → 0.062 毫秒 | 局部查询速度，不能代表线上整体延迟 |
| 5D-2 留存 | 两段盘口 725 次更新，1 GiB 临时库并发备份与恢复 | 未覆盖当前完整生产体量 |
| 5D-3 缓冲 | 在 2,147 笔缺口模拟中，15 秒候选能保存已接收队列 | 多次慢响应、过期、断流与强停仍可能损失 |
| 5D-4 盘口 | 15 段仅两次恢复尝试机会 | 真实高峰快照延迟和收益未知，保持实验状态 |
| 5D-5 分级 | 8,753 分钟汇总，只有 2 分钟有原始逐条比对证据 | 保留证据等级。汇总对上不能认证每一笔 |

## 12 月 25–26 日　保全与复盘分开推进

| 交付 | 完成程度 | 下一道实际验收 |
| --- | --- | --- |
| [5E](../docs/runbooks/phase5e_20261225/REPORT.md) | 只读身份与健康探针、150 秒可信锚点、Mac 前台轮询、低盘/端口保护、未封段诊断、容量展示和校验，候选 accept02 | 5A 未自动获得修复。Mac 关机时前台轮询不可用。R2 仍待同限额故障测试及跨版恢复 |
| [5F](../docs/runbooks/phase5f_20261225/REPORT.md) | 三库、降级双库、封口盘口、分块对象、恢复与本机任务代码 | 正式取数未过首代，旧报告关于原盘口失败时仍发布的表述与后续正式入口不一致 |
| [5G](../docs/runbooks/phase5g_20261225/REPORT.md) | 独立盘口采集、封段与退出保护的候选 | 同盘预算不足，未启用。没有无损接管的实测证据 |
| [连续性专项](../docs/runbooks/continuity_20261226/REPORT.md) | 原代、相邻代及回退演练，明确不同版本身份，B1 在第一库阶段中止 | 仅 7 个 1 MiB 块，无合格库或原始段回执。B2 无首代验收依据。须保留失败证据 |
| [网络与容量](../docs/runbooks/link_storage_20261226/REPORT.md) | 短测观察到重传，原卷增容与分段方案已测算 | 未定位唯一故障路段，未调整网络、扩容、改配额或实施分库 |

## 12 月 25–27 日　研究与用户界面

| 阶段 | 交付和结论 | 本次复核所需证据 |
| --- | --- | --- |
| [6A](../docs/runbooks/phase6a_20261225/REPORT.md) | 三年历史，主检验不支持原假设。异常与波动有关，增量仍不足 | [方案](../docs/runbooks/phase6a_20261225/PROTOCOL.md) · [逐日表](../docs/runbooks/phase6a_20261225/daily.csv) |
| [6B](../docs/runbooks/phase6b_20261225/REPORT.md) | 固定历史页、记录与锁定、到期核对、导入导出 | [无个人内容静态示例](evidence/6B/day_2026-12-16.html)，历史练习不能认证当时预测 |
| [6C](../docs/runbooks/phase6c_20261225/REPORT.md) | 正式日历、首封与修订、草稿与手记隔离、检查新版本 | [正式发布代码](../monitor/phase6c/publish.py)，首次正式恢复及无人值守未验收 |
| [6D](../docs/runbooks/phase6d_20261226/REPORT.md) | 11 日复盘、异常行为拆分、730 天提醒预算比较 | [逐日页](evidence/6D/daily.html) · [异常表](evidence/6D/events.csv) |
| [6E](../docs/runbooks/phase6e_20261226/REPORT.md) | 价格是否推进、价仓方向、逐分钟决定后再评分的演练 | [E1](evidence/6E/e1.csv) · [E2](evidence/6E/e2.csv) · [E3](evidence/6E/e3.csv) |
| [6F](../docs/runbooks/phase6f_20261226/REPORT.md) | 两组短窗、原始盘口 173 窗、早期 28 日价仓与另一个留样日历 | [历史事件](evidence/6F/f3_history.csv)，新日历尚未评分 |
| [6G](../docs/runbooks/phase6g_20261226/REPORT.md) | 粗快照与新增精细窗、独立授时和三份分钟摘要回读、UTC 检查点 | [盘口表](evidence/6G/wide.csv)，机外只是短时验证 |
| [6H](../docs/runbooks/phase6h_20261226/REPORT.md) | 精细盘口共 433 窗、八日成交价反应、留样收据链 | [反应图](evidence/6H/reaction.html) · [逐窗](evidence/6H/trade_paths.csv) |
| [6I](../docs/runbooks/phase6i_20261226/REPORT.md) | 固定 565 个校准与 945 个检验窗。净额占比未证明增益，复盘保留 15 段 | [检验表](evidence/6I/evaluated.csv) · [五日复盘](evidence/6I/recap.html) |
| [6J](../docs/runbooks/phase6j_20261227/REPORT.md) | A 对简单规则 R、通用本机数据通道短测、价仓留样进度核对。三项旧分项验收结束 | [逐窗](evidence/6J/scored.csv) · [分段时间](evidence/6J/timing.csv) · [进度](evidence/6J/coverage.html) |

旧 6J `PROGRESS.md` 和 `CANDIDATE.sha256` 记录待审时点。交付状态以最后的 [REPORT](../docs/runbooks/phase6j_20261227/REPORT.md)、[J3_DECISION](../docs/runbooks/phase6j_20261227/J3_DECISION.md) 和 [SHA256SUMS](../docs/runbooks/phase6j_20261227/SHA256SUMS) 为准。此前报告记录 44 项分项测试和 290 项串行回归通过。本次打包单独核验交付物，不把历史测试写成本次重跑，也不将重叠用例跨阶段相加。
