# 原生 Hash Exchange 接入现有 Stage

本篇记录早期 Hash Stage 的覆盖证明和测试。当前生产入口及分布式编译见[规划总览](../design/planning.md)和[编译合同](../design/planning/compilation.md)。

2026-10-29。本树基线 `9bdde71`，前置未提交切片见
[网络片段](duckdb-native-network.md)和[分布需求](duckdb-native-distribution.md)。
本次授权范围是接入现有 Stage、证明分区覆盖并验证跨分区 Join。

## 实现与边界

- 原生序列化时计算保守执行合同 Single/RowLocal/HashJoin，Join 键沿原生
  ColumnBinding、Projection 和 LogicalGet 列裁剪映射到来源列。
  值协议使用来源字段 ID；Worker 在反序列化后、输入替换前重算核对，防止合同与图不符。
- `native_hash_join_stages` 接受显式编译的两侧逐行片段和一个普通等值 Join，
  构造既有 ExecutionPlan：每个源文件一个生产 Task、两侧各一个 Hash Exchange、
  每桶一个 Join Task。来源数组位置定义调用方左右输入，来源 port 绑定图内身份；
  不把优化器交换后的 Join 子树顺序当作来源顺序。无文件使用 typed empty 生产者。
- PlanStage 增加互斥 native_fragment；本步要求全图原生、不混合 LocalPlan/表输出。
  输出 Schema、TaskSpec 生成、描述和保存格式 v13 支持新载荷，旧格式编码选择不变。
- 在 `validate_typed_execution_plan` 复用已有输出、依赖、覆盖和 DAG 校验：
  Exchange/Task 布局一致、块属于声明生产者、每桶仅一个消费任务、全生产者/全桶覆盖、
  无重复块。原生 Join 另证两侧键/类型/桶数/拥有桶集合一致。
  Single 只允许一个完整 Task，RowLocal 允许分片并行。
- Task v7 对应原生格式 2，增加执行合同、允许 Hash 输出；Task v6/格式 1 保留 Single。
  Worker 广告 7，Registry 允许旧 5/6 和新 7，但 incarnation 内不变；客户端先检查能力。
- Worker 仍用原有 ShuffleWriter、DuckDB VectorOperations::Hash、Parquet writer、
  Manifest 验收和发布围栏。空桶发布带 Schema 文件，不新增输出或 Attempt 权威。
- 现有 NetworkCoordinator、DAGScheduler、TaskScheduler 和物化选择直接消费新 Stage。
  AQE 对没有 LocalPlan 的 Stage 明确返回 UnsupportedShape，旧图行为保持。

不是任意完整原生图自动切分，也没有 PG 接入、广播、倾斜、聚合状态或新 AQE。
当前 HashJoin 合同只证明可追溯到两个不同来源的直接同类型整数等值键；
其他图保持 Single。用户正常 SQL 入口仍沿旧编译器。

## 源码依据与差异

项目实际检查：`plan/{typed_execution,plan,plan_codec}.cpp`、
`master/query/coordinator.cpp` 的 DAG 准备/派发/结果路径、
`worker/{task_execution,native_fragment,shuffle_io}.cpp`、
`executor/output_writer.cpp`、`protocol/{task,remote_task}.cpp`，
以及既有 typed_execution、task_protocol、native_fragment_network 测试。
复用选中完整 Attempt 的物化权威和既有失败/取消流程；本片不改变这些状态转移。

Spark 固定 4.0.1，登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- `sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`：
  需求与实际分布分离、两侧 ShuffleSpec 相容再消费。
- 同目录 `ShuffleExchangeExec.scala`：Exchange 身份、桶数及 shuffle 依赖边界；
  `sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala` 的
  UnsafeRow 交换、HashPartitioning 桶数/键变化与 sameResult 测试。
- 前置已读 ShuffledJoin、EnsureRequirementsSuite 的列键及分区兼容场景，
  详见[前置记录](duckdb-native-distribution.md#实际检查的源码采用及差异)。

采用输入需求、Exchange 依赖、布局相容和完整覆盖；保留 C++ 既有 Stage/Attempt 调度。
没有引入 Spark JVM、UnsafeRow 或 Spark 哈希。没有声称本次迁移其取消/恢复/AQE 全机制。

DuckDB 固定 2.0.0，源码包 SHA-256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：
本次读 `modules/foundation/common/src/vector_operations/vector_hash.cpp` 的 NULL_HASH、常量/字典/普通向量
Hash 路径，`src/planner/operator/logical_get.cpp` 的列索引/投影映射；
JoinCondition、LogicalJoin、局部 Join 选择及上游 NULL/表达式测试沿用前置源码审计。
路由沿现有 VectorOperations::Hash % buckets，真实 Join 比较仍由 DuckDB 完成，
NULL-safe 等值共桶但不删 NULL；只接受同类型整数，避免未经证明的规范化/排序规则。
未改依赖源，也未执行上游完整测试套件。

## 验证选择及实际结果

所有准备/注册/执行通过统一 runner，从 `--list` 开始；本树 build，
只读固定 DuckDB 与 `pg-test-20261028-91a68f1e`，build/jobs 各 4。

- 新 Stage 验证用真实两个 Worker 子进程与现有 NetworkCoordinator：两侧各两个源文件、
  每侧两个生产 Task、5 桶/5 个 Join Task，共 9 个 Attempt；12002 行左侧输入。
- INNER/LEFT/RIGHT/FULL/SEMI/ANTI，各测 `=` 和 `IS NOT DISTINCT FROM`，共 12 组；
  NULL、重复键、负数、未匹配行和空桶，逐组与单 DuckDB 的 EXCEPT ALL 双向比较。
  另测无文件 typed empty 的右侧，LEFT Join 保留全部 12002 行。
- v13 encode/decode 后再执行；错误键、错桶数、两侧桶归属不同、重复消费、漏整桶、
  漏桶内一个生产者、外来生产任务和 Schema 不符均拒绝。
- Task v7 Hash 往返、错误键/桶上限/缺失 Join 键、降级头拒绝；Worker 拒绝原生图与
  合同不符且不发布结果，旧 Task 5/6 Worker 在提交前拒绝格式 2。

首次构建失败是本片使用错误的 BoundTableFunction 成员，已按固定 API 修正，未进入测试体；
runner 将构建失败归 environment-failure，但原因是本片编译错误，不是依赖/bootstrap。
首次 5 项中 4 通过、网络失败：计划诊断仍解引用旧 LocalPlan；修复后网络 1/1 通过。
再补不同左右字段 ID、Worker 合同核对和 Task v7 反例，聚焦 2/2 通过：
`runs/test-runner/20261029T051031Z-651bc9f6/report.json`。

最终一次范围回归 **11/11 通过**，精确选择为：
`native_fragment native_fragment_network native_plan task_protocol typed_execution worker_node
worker_local_plan cluster_registry scheduler_retry network_lifecycle module_boundaries`。
覆盖新计算/交接、Stage 保存格式/覆盖、旧类型化执行和 Worker/Registry/调度交互；
无需追加无关 PG、表格式或全仓引擎测试。

报告 `runs/test-runner/20261029T051452Z-8d6b1fc3/report.json`，
执行明细 `command-005.log`；最终源码指纹
`7db093eac767ec1d413208ec7d0aec09eb2bfb9ea363f035c75e6560b2ae6df7`。
文档本地文件链接/代码围栏及 `git diff --check` 通过；收尾仅补文档，无重复引擎回归。
未验证 master 崩溃恢复、新图的故障重算或物理多机。
编码往返只证明保存格式校验，不代表恢复运行能力。当前改动未提交、未推送。
