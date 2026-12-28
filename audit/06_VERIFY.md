# 06　如何复核，以及包里没有什么

[首页](../README.md) · [给 Claude 的任务](../CLAUDE_REVIEW.md) · [后续讨论](05_NEXT.md)

## 版本来源

公开仓库此前的 `main` 只保留下载说明，12 月 24 日的文件在 [原 Release](https://github.com/lty9337lixian/btc-intraday-monitor/releases/tag/review-20261224-1727)。本次审查版本标签为 `review-20261228-6j`，直接阅读该版本文件树即可。旧版保留用于历史比较，不需要把旧文件解压覆盖新版。打包前本机工作树没有可追溯的 Git 提交历史，本次独立快照无法复原逐日提交。

[来源表](source_index.csv) 逐行列相对路径、类别、长度和 SHA-256。`project` 为本地开发目录原文共 750 个文件，其中 373 个 Python 源文件分别在 monitor 214、tests 117、docs 41、deploy 1。包括原项目根级脚本、说明、依赖、测试夹具和全部 runbooks。原本机 README 原字节放在 [source_README.md](source_README.md)，其中相对路径按项目根解读。GitHub 首页改为复审导航。

[基线矩阵](version_comparison.csv) 给出同路径的实际摘要。空栏代表对应清单没有这个文件。`changed` 仅代表与 5A 不同，不能由此判断哪一版正确。以下只提取按名单校验的源码、随包测试、依赖及服务模板。没有复制运行目录或导出机器环境。

| 存放目录 | 文件数，不含清单 | 可复核标识 |
| --- | ---: | --- |
| [5A](baselines/5A/) | 50 | 原发布归档 SHA-256 `9df7b14525037285e17464050edfd51e96f36680d05d153741aa3f31038501e8`，内外清单一致，包中附解出后的文件和清单 |
| [5D](baselines/5D/) | 56 | [原 v3 清单](../docs/runbooks/phase5d_20261224/candidate.json) |
| [5E](baselines/5E/) | 56 | accept02 的 [candidate.json](baselines/5E/candidate.json)，摘要前缀 `603f9176a42f` |
| [5G](baselines/5G/) | 14 | accept03 的 [candidate.json](baselines/5G/candidate.json)，独立接续方案 |
| [R2](baselines/R2/) | 59 | [原 R2 清单](../docs/runbooks/continuity_20261226/CANDIDATE_R2.json)，内嵌指纹前缀 `54965456b0d0`。清单文件自身的哈希与指纹是两种值 |

## 本次自带的离线验算

先比对 Release 给出的 ZIP 大小、SHA-256 与下载文件。解压后在包含 `monitor` 和 `audit` 的目录中运行。脚本仅需 Python 3.12 标准库，不导入采集器、不打开数据库、不创建文件、不联网。可以先读代码再运行。

```sh
python3 -I -B audit/verify.py
```

1. [verify.py](verify.py) 检查根 [SHA256SUMS](../SHA256SUMS) 列出的每个交付文件、五套基线、42 份派生成果与原始清单关系、全部 Python 语法。清单不列自身，也不校验额外添加的文件。请使用干净副本。哈希用于核对一致性，不能独立证明谁在何时生成。
2. 6A 按日复核 H1、H2 三个均值与总分母。6H 统计后五秒移动和同向次数。两起缺口在默认流程中只核算首尾编号、笔数差与合计。
3. 6I 和 6J 核对共 164,160 个十秒候选格的时间网格，确认已选时间窗、565 个校准窗、量价阈值、结果起点和不重叠。按打包的特征与冻结逻辑回归系数再次计算 A/B/R 概率、标记和 Brier。检查 945、780、1,152 个已评分窗与预测表、每日最多三次、至少一小时的选择，并验证 6J 短窗两项中位时间。
4. 预期末行以 `PASS` 开始。它不重新生成所有预筛选原因，不从原始成交重建价格路径，不重新训练模型或复算所有置信区间，不运行完整项目测试，也不证明线上连续性。若只有 GitHub 只读网页，请直接比较下列 CSV、协议与代码。

## 证据目录与原链接的对应

保持历史报告原文，旧正文中指向 `runtime` 或项目外并列文件夹的链接未改写。请按阶段和文件名在本表找对应材料。未列入的本机文件不会随包自动取得。旧命令可能会启动服务或写文件，不是本包核验步骤。

| 资料 | 本包路径 | 用法 |
| --- | --- | --- |
| 6B 历史静态页 | [6B](evidence/6B/) | 按 [example_sha256](../docs/runbooks/phase6b_20261225/evidence.json) 校验。只读行情示例，不能保存个人内容 |
| 6D 复盘与两年对照 | [6D](evidence/6D/) | 先看 daily.html 和 events.csv，再看 field_events.json 与 history.json |
| 6E 价格推进、价仓与延后评分 | [6E](evidence/6E/) | e1、e2、e3 各有 CSV 与 JSON，另有 index.html |
| 6F 盘口、价仓 | [6F](evidence/6F/) | f2.csv、f3_history.csv 与固定总览。仅较早历史窗 |
| 6G 盘口 | [6G](evidence/6G/) | wide.csv 和 fine.csv 使用不同定义，book.html 给出图示 |
| 6H 盘口和成交反应 | [6H](evidence/6H/) | reaction.html、pairs.csv、midpoints.csv、trade_paths.csv、分组与覆盖 |
| 6I 入选和检验 | [6I](evidence/6I/) | decisions.csv 全网格 → calibration.csv → predictions.csv → evaluated.csv → display_slots.csv。另含分钟核对、页面与案例 |
| 6J 反证、分段计时与档案进度 | [6J](evidence/6J/) | grid.csv、predictions.csv、scored.csv、exposed.json、timing.csv 与仅含覆盖数字的进度页和表 |

大型 CSV 在网页可能只展示前几行。请用 ZIP 解压后离线读取。原始阶段文件清单包含当时使用的外置原件和旧版文件，以本版根校验表验证当前交付。原始清单留作溯源，不能把历史路径全部当成本仓目录。

## 两起事故的可选深度核对

[check_gaps.py](check_gaps.py) 另需 6J-1 已评分历史的 UTC 2026-12-23 与 12-24 两天，各自的 BTCUSDT U 本位永续 trades、1m ZIP 和配套 .CHECKSUM，共八个文件。对持有这些已校验原件的审查者，参数为这八个文件所在目录。没有原件时只读 [gaps.json](gaps.json) 和两份事故报告。脚本不会自取外部文件。本次打包已在本机实际使用原件执行。

```sh
python3 -I -B audit/check_gaps.py /path/to/already-verified-6J-history/days
```

## 刻意不发布的范围

真实账户或服务器连接文件、密钥、环境文件、虚拟环境、个人手记与导出、原始行情、运行数据库与日志、未封段、备份块、云盘原件或访问链接、尚在保管的 28 日留样原件均未纳入。固定进度报告允许说明已经收到几份，不能据此计算未揭示的表现。两个已评分历史日档的摘要和缺口统计可公开复核。所有本机图表为静态副本，旧页的动态入口或原件链接不一定能在副本中打开。
