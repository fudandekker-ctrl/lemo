# 原生 Join 分布复用与完整聚合融合

日期：2026-10-29。实现基线为 `013b339` 的原生 partial/final 聚合；本批验证与提交状态待最终制品核对。
当前入口与限制见[frontend](../design/frontend.md#原生-query-入口)，协议见
[Task v10](../reference/protocols/task.md#task-v10-join-分布复用的完整聚合)和
[ExecutionPlan](../reference/protocols/execution-plan.md)。

## 目标与最小实现

已有原生单 INNER Join 的两个来源分别 Hash Exchange，Join 消费 Stage 逐桶执行。
当普通 GROUP BY 的任一键继承该 Join 的 Hash 等值键时，相同完整分组必在同一 Join 桶。
本批把原完整 Aggregate、HAVING 和结果投影留在 Join 消费 Stage 3：两个来源 Stage
加一个 Join/完整聚合 Stage，不再生成第二次 Hash Exchange、Stage 4 或不必要的局部状态。

这里复用的是既有 Join lowering 已落实的分布：证明和 lowering 必须使用相同需求及桶数。
不能仅从 LogicalOperator 图推断任意执行输出的实际 Hash 事实。本批不新增输出分区事实、
Narrow 边、调度状态权威或恢复协议。不满足证明时仍走原有四 Stage partial→Hash/Gather→final；
不具备状态合同的聚合仍保留完整组 Hash 或全局 Gather。原 partial 状态合同见
[前一批记录](pg-native-partial-aggregate.md)。

## 证明与执行边界

`native_partitioned_group_key(LogicalOperator &, buckets)` 返回根输出可见的已证明分组列位置。
入口先剥离顶层 Project/HAVING Filter 找到 Aggregate，再在 Aggregate 层证明，因此 SELECT
未输出分组键不妨碍完整聚合融合。使用真实 `GetColumnBindings` 跟踪字段身份：直接属性投影、
alias、列重排及 Filter 保留身份；INNER 等值键的左右任一侧都可证明。普通多键分组中任意键
满足即可，不要求第一键命中。computed/cast 不推测等价；外连接、全局聚合、多重或不完整分组集、
未知图形状不获得证明。保守范围不扩展 PG 首片 SQL 准入。

新增 `HashJoinAggregate(5)`，仅用原生格式 4、Task v10；格式 4 与格式 2 字段布局相同，
无状态 codec。Worker 从实际图重做组共同定位证明，再提取两个 Join 整数输入键。
Stage 沿用 paired Shuffle 的同类型键、一致桶域、每桶唯一消费者及全部生产者覆盖检查。
空桶与结果发布沿原有契约，无新 Attempt/输出权威。旧格式 1/2/3 与 Task v6..v9 保持；
Worker 最大 Task 能力 10，Registry 接受兼容的 5..10，Remote 仍为 7。

## 已检查的开源依据与差异

DuckDB 2.0.0 固定归档 SHA256：
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。
实际检查 `src/planner/operator/logical_{join,aggregate,filter,projection}.cpp` 及相应头文件的
`GetColumnBindings`、`ResolveTypes` 和 Join projection maps，用于跟踪真实字段身份。
完整聚合仍由固定 DuckDB 绑定和执行；本批没有自建聚合语义或状态表示。

Spark 本轮实际参考本地 3.1.3，commit
`d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala`：
  `HashPartitioning.satisfies0` 允许 Hash 表达式是 ClusteredDistribution 分组键的子集。
- `sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`：
  子输出已满足所需分布时保留 child，不插入 Exchange。
- `sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/DistributionSuite.scala`：
  Hash 子集满足与不满足的正负用例。
- `sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala` 中
  ProjectExec 的 AliasAwareOutputPartitioning，以及 Catalyst `AliasAwareOutputExpression.scala`
  的直接 AttributeReference aliasMap/normalizeExpression：直接属性别名可以保留分布表达式身份。

本批采用“已建立分布满足需求则省 Exchange”、分组键子集和直接别名身份的保守子集。
适配点是 C++ 原生图绑定与现有 Stage 桶合同；没有引入 JVM 依赖、Spark 进程布局，
也没有迁移全部属性传播、成本选择、倾斜或 AQE 机制。目标 Spark 4.0.1 commit
`29434ea766b0fc3c3bf6eaadb43a8f931133649e` 本轮未检查，不能声称完成其全部分布满足规则迁移。
正常路径减少一个 Exchange；证明失败保留既有路径，非法片段及覆盖缺失按既有失败路径拒绝，
不引入新的恢复语义。

## 验证与交付

最终实现源码摘要：`fe0c5483585a35a2893198c3ec3e7b16fe7be88e496e5c0996999e74785aa9d1`。
通过统一入口选择 native_fragment、native_fragment_network、task_protocol、typed_execution、
cluster_registry、worker_local_plan、pg_native_query、pg_network_frontend、module_boundaries，9/9 通过。
报告：`runs/test-runner/20261029T091517Z-ef55039d/report.json`；独立构建及注册预检报告：
`runs/test-runner/20261029T091415Z-616f69d5/report.json`。

本批覆盖左右 Join 键、多键非首键、别名/列重排、隐藏分组键、payload/计算键/cast/outer/global
证明拒绝，以及 Task v10 往返、降级拒绝、旧 Worker v9 预分发拒绝。网络用例验证 5 个桶、
三 Stage、9 次 Task attempt，并通过 EXCEPT ALL 对照 DuckDB 袋语义；既有桶域/覆盖校验及状态输出丢失恢复回归保持通过。
仅支持单层完整聚合，嵌套 Aggregate 不作分布复用证明。
开发期间集中完成后统一聚焦验证；未运行全仓回归。默认开关仍关闭，验证限本机 loopback，
未宣称多主机、容量或生产 HA 验证。实现与文档尚未提交，未推送；前阶段已提交为 `013b339`。

后续提交状态：本阶段已随 `46b13e1` 统一本地提交，未推送；上述验证记录不因此重复运行。
