# 6J-1 · 源码与数值复核

独立审查者只读核对 22 份日档与对应校验。另从 11 月 8 日和 12 月 21 日两个原始逐笔压缩包扫描 6,850,729 笔。独立重建 17,280 个十秒位置的取舍、两秒主动额与价格、跳号、2,880 根分钟开高低收及计数，全部一致。对全部 1,932 个入选时刻重算背景、结果、标记、两套各自的限额与时间分组删除统计。单因子 R 独立拟合系数差小于 1.82 × 10⁻¹²，A 和 R 概率最大差分别约为 2.22 × 10⁻¹⁶ 和 5.69 × 10⁻¹³。未发现未来特征混入，两个日期组都应停止升级 A。

开发者执行 16 项测试通过。审查者在只读范围运行 15 项，其余临时目录写入和链接拒绝用例阅读了源码。独立审查结论通过，无必修。已采纳建议，区分重算和只核对锁定表。

## 离线复算顺序

在 BTC 项目根执行，不带写入参数。baseline 只重建校准。predict 从原始逐笔开始复算，核对同源分钟档、全格和决策。score 核对锁定表和预测后检查目标，单独执行不复扫逐笔。整体文件清单和重算相互补充。

```sh
.venv/bin/python -B -m monitor.phase6j.baseline
.venv/bin/python -B -m monitor.phase6j.predict
.venv/bin/python -B -m monitor.phase6j.score
.venv/bin/python -B -m unittest tests.phase6j.test_j1_rules tests.phase6j.test_j1_real -b
```
