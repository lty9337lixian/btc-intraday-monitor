# 三个子阶段的独立审查和验证

2026 年 12 月 26 日，北京时间。三位审查员各自独立于对应实现。审查只用 BTC 项目本地源码、合成输入和脱敏结果，未让审查员登录小妮、读取凭证或操作在线数据。现场只读诊断由主执行者在工具复审通过后串行完成。测试计数有交叉，未合并成夸大的总数。

## A1 传输诊断

- 范围包括[小妮端临时观测逻辑](../../../monitor/phase5f/path_sample.py)、[Mac 接收与保护](../../../monitor/phase5f/path_check.py)、[测试](../../../tests/test_link_path.py)及[结果解读](NETWORK.md)。
- 独审后补强磁盘、时间、采集状态与 TCP 元数据验证。只接受列明的数值和状态，错误或超出约束的结果不进入正常回执。核对单连接过滤、原入口和内容摘要、超时及健康保护。复审通过，审查员复跑 17 项相关测试，另做 32 组隔离模拟和 6 组异常元数据检查。
- 实测后再次复算三组速度、计数差分、15 个状态样本、4 小时门槛与预留。修正了“合成载荷不读行情”和“保护检查只读近期记录”的区别，明确两端均有采样，收缩的是拥塞窗口。复审确认 24 个时点里有 19 个仅为 1 至 2 个报文段。
- 五份本机私有回执均按内容摘要核对，脱敏后的统计与[证据表](LINK_EVIDENCE.json)逐项一致。原主机与 Mac 之间的具体故障位置、其他接入线路、真实大库速度和长期持续吞吐未验证。用户选择保持现有网络。

## A2 扩容测算

- 范围包括[容量模型](../../../monitor/phase5f/volume_plan.py)、[模型用例](../../../tests/test_volume_plan.py)、[八情景结果](BUDGET.json)和[实施约束](CAPACITY.md)。
- 初审查出早于最近可信读数或原始档倒退仍可能混入、已用与可用合计超过卷容量未拒绝、扩入总量与净得空间未区分。现校验最近历史时点与盘口量、总盘约束，分开列出 100% 与 95% 两种假设，同盘和分盘分别计算。
- 复审通过。6 项模型用例、5 万组随机输入、378 个临界点和 48 个选型阈值复算一致。选用现场只读输入重新生成的输出与交付文件逐字节一致。文档复审另核对主卷、单独新盘、5G 联合余量、6 个推算时刻以及脱敏摘要的复现限制。
- 未验证云厂商价格、在线扩容、真实可用率、峰值磁盘吞吐和跨盘切换。模型中的增长、余量及安全区是假设，不能据此直接执行。

## A3 逐笔分段设计

- 范围包括[串行模型](../../../monitor/phase5f/segment_lab.py)、[合成案例](../../../tests/test_segment_lab.py)和[分段协议](SEGMENTS.md)。
- 初审复现了补档先到后，同编号同值的迟到实收会被误判为普通重发，混合批还可能只留下后续行。已改为实收与独立修订跨类别碰撞时整批拒绝，同类同值重发保持幂等。新增单行、混合批、跨封段恢复、同毫秒及重试时钟用例。
- 模型复审通过。11 个用例、28,800 次视图与缺口对照、300 次恢复、3,300 次异常拒绝及 1,787 次跨类别混合批拒绝均符合预期。另核对整批容量边界、编号范围和不可见批。空缺口列表只说明已见编号内部没有空洞。
- 文档按原 5A 源码与 5F、6C 对照，修正同小时同代重新定中心可以多段、桥接左右锚的实际写入、原冲突筛选与新模型不同、60 个连续秒槽和复盘正式截止采用会话头时间。独审另以假写者在内存复核左端已存、右端由线上批写入一次的顺序。
- 当前模型只研究串行合成场景。没有做真实数据库轮转、断电、跨盘、并发写入、双代恢复或网络接续验收。整批隔离是待验证的候选行为，不替换 5A 在线逻辑。

## 本机回归与复核入口

从 BTC 项目根运行。以下只做本地测试和校验，命令不含正式备份或现场测速入口。运行测试使用隔离临时目录，安装依赖和创建正式运行目录不在本次范围内。

```sh
umask 077
export TMPDIR="$PWD/runtime/link_storage_20261226/lab"
.venv/bin/python -B -m unittest tests.test_link_path tests.test_volume_plan tests.test_segment_lab \
  tests.test_continuity_link tests.test_continuity_assessment tests.test_continuity_transport \
  tests.test_continuity_versions tests.test_continuity_integration tests.test_continuity_horizon \
  tests.test_continuity_acceptance tests.test_continuity_recovery tests.test_continuity_watch \
  tests.test_continuity_publication tests.test_continuity_planning tests.test_phase5f_raw \
  tests.test_phase5f_flow tests.test_phase5f_db tests.test_phase5f_daily \
  tests.test_phase5f_recover tests.test_phase5f_verify tests.test_phase5f_extra \
  tests.test_phase5e_health tests.test_phase5e_probe tests.test_phase5e_restore \
  tests.test_phase6c_app tests.test_phase6c_facts tests.test_supply \
  tests.test_phase5g_core tests.test_phase5g_service tests.test_retention \
  tests.test_decision_fence tests.test_5d_quality -b
shasum -a 256 -c docs/runbooks/continuity_20261226/SHA256SUMS
shasum -a 256 -c docs/runbooks/link_storage_20261226/SHA256SUMS
```

本轮相关回归 296 项全部通过，用时 35.754 秒，其中本轮新增 22 项。上一轮交付清单的 49 个文件验证一致。独立随机检查与各轮子集不再累加。清单本身不纳入自己的摘要。私有回执、临时目录、虚拟环境和原始行情不进入交付校验表。

有原始回执的本机可在项目根离线重新计算容量。没有该回执时可以用脱敏表复核字节和公式，不能由它重新证明进程身份。

```sh
.venv/bin/python -B -m monitor.phase5f.volume_plan f6c2625c47b43c1ec0a86a8f45d8370e30ac7b469bafc2285a69234f2bca757d | cmp - docs/runbooks/link_storage_20261226/BUDGET.json
```
