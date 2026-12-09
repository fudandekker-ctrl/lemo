# Q23 标量 Cross Join 的广播与裁列

本文记录 Q23 的一次历史诊断及当时的策略修正。当前广播资格、阈值和源码入口见[优化器框架](../reference/optimizer-framework.md#初始自动广播的选择合同)。

## 问题和范围

main `4675a83` 加显式 filesystem 头文件的 Linux 制品，在原三节点 SF10、默认 MapJoin on 下，
Q23 单次44.7071秒；历史 Spark 热轮中位数14.2310秒。Stage14仅一个Task，
22.6736秒（拉取11.3213秒、执行10.8159秒）。规划器固定广播右侧，左侧全局聚合仅一行，
导致右侧28800991行、23列、1428172298字节集中进一个Task，实际只需要其中三列。
证据在 `runs/q23-analysis-20261029/after/`；这不是同期稳态性能比较。

## 实现合同

- 仅为 Auto 下 NestedLoopJoin / 非等值 InnerJoin 识别左侧全局 Aggregate 的至多一行证明。
  可穿过不增加行数的 Project、Filter、Sort、Limit；不以Single分区属性或估计选择率代替证明。
  右侧也有该证明时继续广播右侧；显式BroadcastRight与Shuffle策略原行为保留。
- 逻辑决策广播左侧时，物理片段镜像输入及表达式关系绑定，保持现有“流式输入在左、完整广播在右”的
  LocalPlan与验证协议；输出字段身份、Schema及顺序保持。保留流式侧Single/可直接映射的Hash属性。
- NestedLoopJoin复用现有prune-columns需求传播、输出裁剪及输入Project。条件引用、checked表达式、
  非零宽度袋计数、共享根及来源描述不变；不删除生产者checked计算，不改来源统计。
- 没有新增运行时状态、wire版本、内存容量证明或恢复机制；原查询失败、取消与清理路径保留。

## 上游源码与差异

实际检查 Spark 4.0.1，固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- [SparkStrategies.scala JoinSelection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)：
  非等值InnerLike按build侧选择BNLJ，保留显式提示。
- [BroadcastNestedLoopJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala)：
  build/streamed输入、IdentityBroadcast分布、流式侧分区属性与inner逐分区完整配对；空build不产生inner行。
- [JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)：
  build侧与显式hint反例。
- [Optimizer.scala ColumnPruning](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：
  消费者与算子引用并集决定输入投影。采用这一需求传播机制，保留lemo更保守的checked求值边界。

另外检查同一提交的 `ColumnPruningSuite.scala` 无条件Inner Join裁列与冗余Project反例。

本批只采用已有广播链路上的标量证明，不迁移Spark通用sizeInBytes选择、CartesianProduct后备、
outer/semi状态、codegen或恢复实现。上游测试未执行；未审计上游完整故障恢复机制。

## 验证

选择 `bound_plan`、`typed_execution`，先通过统一runner预览注册，再准备Linux Release与执行。
计划反例覆盖Single不等于scalar、显式右广播、流式Hash映射、Cross裁列保留条件和checked输出。
Worker执行覆盖原有重复/NULL/空输入组合，并增加全局聚合左侧在有/无条件、空左/空右时的袋语义对照，
包含保存计划codec往返以及广播完整性损坏拒绝。

最终Linux Release聚焦验证 `20261029T130344Z-64c716f1`：2/2通过，
`bound_plan` 2.24秒、`typed_execution` 62.45秒，90秒上限不变。
原始报告 `runs/q23-analysis-20261029/rewrite/linux-test-report.json`。
本机计划验证 `20261029T144934Z-a0751944` 通过。

## Q23 实测结果

原三节点与配置、同一SF10数据，仅替换本批制品（CLI SHA256 `46d34220380ef34a43ef7f65791adb33f3672da5c3287d5330dd7a948d7e3ba3`），
PG模块复用 `c12d5053…`，三台Worker使用相同新CLI。单次 **44.7071秒 → 16.6438秒**，
减少 **62.77%**。100行逐值逐行一致；对历史Spark中位数为1.17倍，非同期、非稳态结论。
24个Stage与400个Task总量不变；原Stage14由1个Task变为24个，最慢Task由22.6736秒降为1.0319秒。
该Stage读取23列固定来源后先Project到3列，再和广播标量做Cross Join；扫描与Join融合在各分区，
原独立宽表Stage物化的1428172298字节不再产生。广播侧为完整聚合的一行（289字节发布结果），
未修改Parquet原文件或来源Schema。

原始计时、计划、统计、三机Worker轨迹、制品身份及差距摘要在
`runs/q23-analysis-20261029/rewrite/`。收尾三台Worker均为0活动任务/0预留，停止本任务容器；
没有清理共享数据、依赖、其他任务容器。只跑Q23，没有重跑Spark或99条。
