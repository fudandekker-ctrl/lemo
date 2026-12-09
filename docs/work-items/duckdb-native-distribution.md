# DuckDB 原生图的分布需求分析

本篇记录早期 DuckDB 原生树上的需求分析。现行全局分布要求及准备步骤见[物理计划](../design/physical-plan.md)。

2026-10-29。基线为 `9bdde71` 加本树尚未提交的
[网络片段实现](duckdb-native-network.md)。这是 Hash Exchange 接入的前置切片，
不代表原生 Stage 编译或分区 Join 执行已经完成。

## 实现

`native_planning/distribution.hpp` 遍历固定 DuckDB 原生图，输出各算子的输入需求，
不改图。子节点索引路径仅标识这张图内的算子；不是 wire/恢复身份，改图后必须重算。
没有把需求当作实际分布属性，也没有新增调度、输出选择或恢复权威。

- Projection/Filter 输入为 Any；其余有输入的算子默认 Single。
- 普通 INNER/LEFT/RIGHT/FULL/SEMI/ANTI 及右侧 semi/anti 比较 Join：
  直接列、同类型 8/16/32/64 位整数的 `=` 或 `IS NOT DISTINCT FROM` 条件，
  产生两侧相同桶数的 Hash 需求。一个等值键足以保证共同定位；其他谓词原样保留。
- 用子节点 `GetColumnBindings()` 找实际输出位置，并核对 depth/类型，避免源字段序号
  与优化后输出位置混淆。未证明的表达式、类型和 MARK/SINGLE/ASOF 保持 Single。
- 不推断输出 Hash、不消除 Exchange、不实现广播/倾斜；桶数 1..4096 是本地 API 限制。

Task v6 仍仅允许原生 Single 输出；公共 Stage 校验与恢复格式仍依赖 LocalPlan。
下一步需扩展现有 Stage 原生合同、能力协商和分区覆盖校验，再消费本分析结果。
当前没有接 PG、自动切图或改变普通查询入口。

## 实际检查的源码、采用及差异

Spark 固定 4.0.1，登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- `sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala`：
  `requiredChildDistribution` 与 `outputPartitioning` 分开描述需求和事实。
- 同目录 `exchange/EnsureRequirements.scala` 的 `ensureDistributionAndOrdering`：
  需求满足与两侧 ShuffleSpec 兼容性核对。
- `sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala`：
  阅读 PartitioningCollection、键顺序及向另一侧分区回退的测试。

采用需求/事实分离与两侧兼容约束；本步没有迁移 Exchange 插入、分布复用或排序策略。

DuckDB 固定 2.0.0，源归档 SHA-256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/include/duckdb/planner/joinside.hpp`、`expression/bound_columnref_expression.hpp`：
  左右比较表达式、ColumnBinding 和 depth。
- `src/include/duckdb/planner/operator/logical_{comparison_join,join}.hpp` 及
  `src/planner/operator/logical_join.cpp`：子节点绑定与 Join 输出投影映射。
- `modules/query/execution/src/physical_plan/plan_comparison_join.cpp` 的 `PlanComparisonJoin`，
  读取到局部 Hash Join 选择分支：等值、范围及任意比较分路。
- `test/sql/join/comparison_operand_extraction.test` 与
  `test/sql/join/mark/distinct_comparison.test`：不可分离操作数及 MARK/NULL 边界。

保留 DuckDB 原生表达式、类型、全部谓词和局部算法，没有复制局部 Hash Join。
未重新审计调度失败、恢复、AQE 或上游全部 Join 测试；本步不改变运行时状态转移。

## 验证与制品状态

统一 runner 从 `--list` 开始，使用本树 build、只读固定 DuckDB 与
`pg-test-20261028-91a68f1e`，build/jobs 各 4。
`native_fragment` 新增六类 Join、NULL-safe 等值、额外范围谓词、非安全键保守回退、
投影重排、MARK、优化器裁列、全局排序/LIMIT、非法桶数及 payload 不变检查。

初次聚焦 2/2 通过，报告 `runs/test-runner/20261029T045828Z-86347b44/report.json`。
补充投影重排与 MARK 后，最终选择 `native_fragment native_fragment_network module_boundaries`，
**3/3 通过**，报告 `runs/test-runner/20261029T045927Z-de5047ed/report.json`。
复用上一片协议/资源/调度 10/10 证据；这些实现未在本步改变。
不是全仓回归、自动 Hash Exchange 或跨分区 Join 正确性证据。
本步及上一网络切片尚未提交；无推送。
