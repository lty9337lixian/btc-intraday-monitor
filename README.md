# BTC 日内监控 · 独立复核包

**2026 年 12 月 28 日整理｜开发截至 6J｜审核期间暂停推进**

先回答一个实际问题。看过昨天的价格走势后，再看永续和现货的主动成交、盘口、持仓量和费率，能否帮助使用者解释行情、复查当时的判断，或更准确地决定什么时候值得打开行情？

**现阶段可用于历史复盘。实时提醒的新增价值没有得到证实。** 最近可追溯的服务器版本是 5A。跨机首代备份没有完成，正式日历尚未完成首次发布验收。当前采集状态、剩余容量均须重新观测。本次打包没有登录服务器或继续开发。

[给 Claude 的审查任务](CLAUDE_REVIEW.md) · [本次完整 ZIP 与校验值](https://github.com/lty9337lixian/btc-intraday-monitor/releases/tag/review-20261228-6j) · [12 月 24 日旧包](https://github.com/lty9337lixian/btc-intraday-monitor/releases/tag/review-20261224-1727)

## 推荐阅读路线

| 关心的问题 | 入口 | 读完应能核对 |
| --- | --- | --- |
| 最初想做什么，数据怎么流动 | [设计与架构](audit/01_ARCHITECTURE.md) · [12 月 13 日原计划](docs/runbooks/PLAN.md) | 三库、盘口段、首封、修订与时间边界 |
| 每一阶段做完了什么 | [逐阶段账目](audit/02_PROGRESS.md) | 1–4.5、5A–5G、6A–6J，分开看发布、试验和研究 |
| Claude 上次提出的问题还剩哪些 | [前次 17 项及本轮交叉审查](audit/03_REVIEW.md) | 两次实际漏采、容量、备份中断、误绿与审查分歧 |
| 这些数据有没有决策价值 | [研究结论和逐窗证据](audit/04_RESEARCH.md) | 原假设、对照、时序、样本重用、命中和误报 |
| 后续先做什么 | [后续建议及验收条件](audit/05_NEXT.md) | 保全优先级、恢复门槛、复盘日更、暂缓事项 |
| 怎样独立核对 | [证据说明及复算范围](audit/06_VERIFY.md) · [全包校验表](SHA256SUMS) | 哪些可以复算，哪些必须取得额外材料 |

## 审查前先选对代码

- [monitor](monitor/) 和 [tests](tests/) 是本地开发目录。完整的本地项目原说明保留在 [audit/source_README.md](audit/source_README.md)。原操作说明按历史资料阅读。
- [5A 发布源码](audit/baselines/5A/) 来自已校验的历史发布包。**50 个文件中有 17 个与开发目录的同名文件不同。** [5D](audit/baselines/5D/)、[5E](audit/baselines/5E/)、[5G](audit/baselines/5G/) 和 [R2](audit/baselines/R2/) 仅供逐版比较。[逐文件对照表](audit/version_comparison.csv) 可直接查版本。
- [历次方案及回执](docs/runbooks/) 保留原文和原日期。[派生证据](audit/evidence/) 另列 42 份静态样页、事件表、特征、评分和进度。旧报告中的本机相对路径按[索引](audit/06_VERIFY.md)定位。
- [静态样页](audit/evidence/6B/day_2026-12-16.html) · [11 日复盘](audit/evidence/6D/daily.html) · [盘口变化](audit/evidence/6H/reaction.html) · [15 个历史片段](audit/evidence/6I/recap.html) · [留样进度快照](audit/evidence/6J/coverage.html)。GitHub 主要显示 HTML 源码，可下载 ZIP 后离线查看。

## 最短复核方式

在干净副本的根目录，用 Python 3.12 标准库执行以下只读检查。先审脚本也可以直接查表。无需配置服务器、虚拟环境、密钥或行情账户。

```sh
python3 -I -B audit/verify.py
```

不包含运行库、原始逐笔与盘口、未评分留样原件、个人手记、凭证和真实连接目标。原始数据级别的全量重放与运行现场必须另取证。请勿运行项目内的启动、部署、同步或补档入口。历史文档的授权只对应当时。

**审查进度**　桌面 Antigravity 的前两卷已有完整反馈。第三、四卷因额度中断，仍待独立审查。本次没有把缺失的意见写成通过。6J 分项验收与全项目审查各有范围。

[旧首页与旧版历史](https://github.com/lty9337lixian/btc-intraday-monitor/tree/a7fc5abe41e0e8521202e65c9391a03d1d9f7b49) · [原始方案 PDF](docs/runbooks/PLAN.pdf) · [本次交接清单](audit/source_index.csv)
