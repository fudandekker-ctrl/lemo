# 已有 Exchange 的语义去重

基线 `55517b0`，分支 `codex/exchange-semantic-reuse`。本轮采用已有独立执行与结果发布边界上的生产者输出复用，当前只覆盖已经由物理规划选出的 Exchange；不为任意相同子图新增 shared_materialization 或中性物化 Stage，不做成本选择或不同分布要求合并。

## 固定 Spark 调用链与落点

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

1. [QueryExecution.preparations](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala) 先执行 EnsureRequirements 等物理准备，最后执行 ReuseExchangeAndSubquery（子查询另由该规则递归处理）。
2. [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala) 对已有 Exchange 按 canonicalized 计划查询本次查询内的复用表。
3. [ReusedExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala) 保留引用方输出属性，执行委托给同一个 child Exchange；按属性映射更新分区和排序。它没有把任意重复关系算子提升成新的 Exchange。
4. [SparkPlan](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 的执行值延迟保存；[ShuffleExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 复用已有 shuffleDependency/输出读取，[BroadcastExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala) 走广播输出。
5. AQE 的 [AdaptiveSparkPlanExec.createNonResultQueryStages](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 在 Exchange 分支按 canonicalized 计划查询 stageCache；[QueryStageExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala) 负责对应阶段物化。不是任意子图缓存。

先前未交付候选虽然读了复用规则，却没有把该落点作为实现约束，自动插入了任意安全子图的中性物化；该候选已撤回。补丁、失败和开发样本保留在 `runs/q14-q64-stage-comparison/rejected-arbitrary-materialization/` 及原目录，102 Stage 的数字不属于本次交付证据。

## C++ 对应实现

- `rdd.cpp` 保留既有同一RDD/相同布局的Exchange身份去重。
- `relational.cpp` 在来源Schema/快照通过原有校验后，为Dataset附编译期来源身份（表名及固定SourceSnapshot）；`rdd.cpp` 传给RDD。该值不进入Task、执行计划或恢复wire；没有身份的旧入口不做新的跨RDD语义去重。
- `exchange_reuse.hpp` 仅构造已有Hash/Broadcast Exchange的等价键：完整来源身份、Schema/NULL、具体文件/URI/重复输入/读取范围、分区域、生产LocalPlan、子依赖/分区映射及Exchange种类/桶数/分发字段。输入端口和局部节点编号归一化；完整编码比较，不依赖摘要碰撞假设。
- 派生输出按位置归一化字段ID/名称，来源Schema的稳定字段身份保持；类型、NULL、值顺序与分区域必须一致。命中后在原消费Task内用列Project恢复每个引用的字段身份，Hash分发字段按位置对应；仅对输入域/类型/NULL一致的逐列恒等Project折叠其等价键，不改原求值边界。不同Hash键、桶数、分发种类、读取范围或不能证明的字段/排序映射不合并；Range/Gather保留原身份复用。
- 可失败表达式及其祖先、顺序敏感算子、一般聚合等证明不足的生产者保持独立；当前只开放安全算子及Count/Min/Max生产片段。规范化单片段100000表达式步/64层、累计16MiB，预算不足保守不合并。显式共享根保持既有身份边界。
- `compute_graph.cpp` 扩展现有 `StagePlanner::shuffle` 缓存。命中后沿用同一个已有Exchange生产Stage/输出端口，消费方保留原逻辑读边界和字段Schema，引用规范Exchange编号。字段别名读取保留编译期只读原始RDD图证据，重验两个Exchange等价键、实际Input读契约及逐列恢复Project；内部生成的分区键投影按原图Column来源追到预期公共关系，其他公共关系仍是硬边界。缺失证据或交换同类型字段都会拒绝。没有新增materialize调用或shared_materialization赋值，不改PG、Worker、调度/Attempt、输出权威或持久图恢复。

## 自动复用点验收不变量

[边界审计](../../runs/q14-q64-stage-comparison/exchange-boundary-audit.json)逐条核对两条SQL最终保留的Exchange编号及端口/种类/桶数/分发字段均已存在于基线，非Exchange Stage均保持2个；没有新增中性物化Stage。每个自动命中必须来自原始RDDGraph.exchanges中的既有Exchange，StagePlanner只跳过重复生产Stage并重定向读取；没有新增Exchange、materialize调用或共享根。属性映射仅是原消费Task内Project，不创建Task/Stage。等价键和分发契约不匹配时仍执行原生产者。只读证据是编译验证输入，不是第二套运行/恢复图；执行和恢复只使用已有ExecutionPlan与输出权威。

字段映射迭代最初被现有直接字段来源校验拒绝（Q14/Q64均未执行），原因是私有分区键投影遮住了原公共关系；补原图Column证明并加入复合键反例后重验通过，未放松其他字段来源校验。该失败报告保留在exchange-alias-q14-q64/，不作为正确性通过记录。

## 本轮基本验证

按用户后续要求只检查基本功能，不运行复杂矩阵或完整99条回归。

- `typed_execution_test --exchange-reuse-only`：九个执行场景覆盖相同Hash生产者、不同谓词、不同Hash键、不同来源、字段别名布局、同类型列重排、NULL安全Join、复合分区键及重复Broadcast；另检查同计算同时要求Hash/Broadcast时不合并。重复来源文件、NULL值/键、重复行袋结果与DuckDB双向EXCEPT ALL一致；执行图编码往返、公共BoundPlan不变；断言Stage数仅为已有Exchange生产者加结果Stage，Dataset无新增共享物化。
- Q14/Q64 原始SQL、原Schema和同一SF0.01数据，AQE off及默认AQE on、双单槽Worker、本地macOS ARM64：均ordered_equal；下表计数采用AQE off。默认AQE样本来自最后一次编译期读边界证据补齐前的制品；最终两条完整execution.plan文本仅规范Query身份后与该前序制品一致（[核对](../../runs/q14-q64-stage-comparison/exchange-wire-equality.json)），执行层/协议未变，因此复用该默认AQE运行证据。
- 模块边界及diff检查通过。未运行当前制品完整CTest、复杂恢复矩阵、全部99条SQL或物理多主机/容量验收。

|SQL|基线Stage/Task|本轮Stage/Task|结果|
|---|---:|---:|---|
|Q14|137 / 185|65 / 101|ordered_equal，100行|
|Q64|83 / 125|56 / 92|ordered_equal，0行|

只以本次图和结果作基本功能证据。本次开发样本有聚焦测试并行，单次墙钟不作性能对比，不据Stage减少宣称性能收益。Q64小数据结果为空，不证明规模性能。

制品及日志位于[本地证据目录](../../runs/q14-q64-stage-comparison/)：`exchange-final-artifacts/`、`exchange-all-reads-basic.log`、`exchange-final-q14-q64/report.json`、原始执行图与trace。前一候选首轮34/36及两个连接超时复验因范围纠正被停止，不能复用为本次代码验收；后续未启动原99条回归。

已有独立执行并发布最终结果的执行子查询可按其Schema/参数/基数/排序/NULL及结果生命周期契约逐步支持；本轮尚未实现。聚合、子查询和其他算子的缺口属于证明/实现尚缺，不是原则上不能复用。尚融合在消费Task内的子图不假定可以无代价共享。后续仍以已有独立执行/发布边界为不变量，不扩展任意子图物化。成本选择与完整AQE另行讨论。
