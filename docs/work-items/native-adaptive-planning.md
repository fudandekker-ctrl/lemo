# 物化输入上的原生物理修订

当前合同由[物理读取设计](../design/planning/adaptive.md#物化输入上的物理-join-修订)、[master 内存状态](../design/master.md#adaptive-plan-evolution)和[Task v37](../reference/protocols/task.md#task-v37-分区配对读取资格)维护。旧 scope9/格式18/Task27继续退役，不恢复旧 Join inspector。

## 固定上游依据与保留差异

Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际阅读 `AdaptiveSparkPlanExec.scala` 的阶段物化事件、`replaceWithQueryStagesInLogicalPlan`、`reOptimize`、成本接纳及失败清理；`QueryStageExec.scala::computeStats` 和 `LogicalQueryStage.scala::computeStats` 的有效运行时统计/物理结果关联；`AQEOptimizer.scala` 的专用逻辑规则批次；`DynamicJoinSelection.scala` 的 Join 资格及分区统计选择。

实际阅读 `CoalesceShufflePartitions.scala::apply/collectCoalesceGroups`、`AQEShuffleReadExec.scala` 的读取规格和输出属性，以及 `OptimizeSkewedJoin.scala::tryOptimizeJoinChildren` 的热点阈值、块子集、单侧复制和双侧 Cartesian 配对。测试阅读 `AdaptiveQueryExecSuite.scala` 的 SPARK-33933、SPARK-30524、SPARK-29544，核对物化顺序、分布要求及 Join 类型限制。上游测试未运行。

采用物化统计驱动、保留计算与输出身份、阶段启动前调整、完整配对证明及独立开关；lemo 的物理准备/编码、选中 Attempt/generation、固定文件 Shuffle 和串行安装继续沿已有所有者。本工作项的物理修订路径直接重证有界 Join 前沿，保留原输出 Exchange，不迁移完整 Catalyst 逻辑重优化、任意 Stage 增删、Spark HashedRelation 或 JVM。Hash 算法、局部 Join 执行仍归固定 DuckDB v2.0.0；本次没有新增 DuckDB 算子或更改其 Hash/聚合实现。完整 Spark 恢复、一般统计成本模型与全类型 skew 超出本工作项的范围。后续源计划重规划、Exchange 准备 action 及其运行证据见 [Spark AQE 参考](../reference/spark-aqe.md)。

## 验证边界

`native_physical_adaptive` 观察冻结物理前沿、连续执行区域、动态广播及规则/总开关，合并原有 coalesce 和初始广播场景；还覆盖单侧/双侧配对、编解码、旧 Worker 能力门禁、失效证明、篡改计算与重复配对拒绝，以及实际 Outer payload 不能伪造 Inner 资格。区域内配对叶节点仍要求Task37，降级信封拒绝；超出计划编解码容量的候选保守回退原计划，其他合同错误继续报错。`native_physical_skew` 使用真实超过64MiB的热点 Shuffle，保留 8 桶和规则开关下实际 8 / 超过 8 个 Join Task 的断言，先将 Join 正式结果物化，再通过独立的正常状态聚合查询计算 BLOB max/计数并对照原始输入 oracle。两次执行边界不冒称同一 DAG 的下游 Gather；不等同于双侧大数据、多机、容量或性能验证。测试代码存在不表示任意制品已经运行通过。
