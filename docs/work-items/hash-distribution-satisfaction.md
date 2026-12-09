# 已有单键 Hash 分布满足

基线 `79a8c43`，分支 `codex/exchange-semantic-reuse`。该次交付复用满足要求的单键 Hash 分布，验证限于基本功能及 Q14/Q64。当前分布属性及多输入兼容证明见 [Catalyst 物理属性](../reference/catalyst-physical-properties.md)和[算子合同](../design/planning/operators.md)。

## 固定源码与职责

设计参照 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：

- [EnsureRequirements.ensureDistributionAndOrdering](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)：先检查子输出是否满足要求，随后检查多输入 ShuffleSpec 的共同分区兼容性。
- [partitioning.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)：区分 Distribution 要求与 Partitioning 保证，检查分区数和键语义。

本轮迁移该满足机制，不迁移 Spark 的 Hash 算法。该次制品使用固定 DuckDB 1.4.3 VectorOperations::Hash 后对桶数取模，NULL 路由和类型语义不变。实际 Spark 对照安装为3.5.2，与设计参照版本分开。

DatasetInput 已表达 Hash 等分布要求；RelationalProperties 已有有限抽象属性，本轮不再新增一套 Dataset/RDD 结构或 wire。具体保证在 master 的 RDD 降低中从已选输入依赖推导；来源文件数、标签或早期关系层的属性声明都不能当成已有 Hash 的证明。

## 实现与边界

- `plan/rdd.hpp::rdd_field_origins` / `plan/dataset_graph.cpp` 从既有 RDD 校验提取纯字段来源推导，规划和公共校验共用；不改变原校验含义，不持有角色、Task/Attempt 或物化状态。
- `master/planning/rdd.cpp` 维护本次编译的可证明 Hash 字段集合。只有真实 HashExchange 建立初始保证；每个字段代表一种单列 Hash 保证，不把集合解释为复合分区键。
- 只在 Input、InnerJoin、Filter、直接列 Project 组成的片段中传播。字段来源必须对应同一输入端口、稳定字段和完整类型；重命名可映射，计算/裁剪的键没有保证。
- Join 输入仍保留原 Dataset Hash 要求。仅当已有保证包含所需字段、父分区恰为本次要求的 `[0,N)`、固定 Hash 规则/桶数相同，才选 Narrow。传播仅限父子分区域完全一致且没有 Union 重分配的一对一边；其他情况保留原 HashExchange。
- 两边分别判断：都满足时两边 Narrow，只有一边满足时另一边仍按相同 N 建立交换。原 `validate_rdd_graph` 继续沿字段来源/实际依赖检查两侧桶数和分区→桶集合匹配，不因规划命中而跳过。
- `strategy_reason` 有界记录 Hash 要求、字段、桶数及选择 Narrow/HashExchange 的理由。原来源/逻辑理由保留。
- 不改变业务 SQL、来源类型、输出字段/NULL/行袋、协议、恢复格式或输出权威，不新增物化边界。Exchange 省略可能融合多个 Join；现有单 Join AQE 仍保守拒绝此形状。

当前不传播聚合、外连接、Union 或复合计算键属性，不根据单分区/来源文件数推断外部分桶。不同键、域改变、计算键、隐藏复合 Hash 值丢失和其他未知情况保留交换。磁盘 Bucket 元数据接入、自动广播选择、复合键等价及排序消除均未实现。

## 基本验证

- 构建 `lemo`、`lemo_pg`、`dataset_test`、`bound_plan_test`、`typed_execution_test`。
- `dataset` / `bound_plan` 两个 CTest 通过，覆盖原图校验和关系层基本契约。
- `typed_execution_test --exchange-reuse-only` 保留原九个 Exchange 语义复用执行场景，并增加五个串联 Join 场景：单边满足、NULL安全相等、不同键、计算替换键、双边满足。正例 Hash Exchange 为3/3/2个，两个反例为4个；来源使用不同稳定身份，防止语义复用掩盖满足判断。
- 新场景在真实本地 Worker 执行、保存/重读执行计划，用 DuckDB 双向 EXCEPT ALL 比较重复文件、重复行、NULL 的行袋结果。交换桶对应关系、改变桶数的图仍被原校验拒绝；融合多 Join 的图仍不被单 Join 广播 AQE 接受。
- 初次新增双边场景误保留了未使用的第三来源，被 LocalPlan 校验拒绝；已修正 fixture，未放松校验。此前测试助手类名的编译错误亦已修正。失败日志保留，不计入通过。
- 模块边界、文档本地链接及 diff 检查通过。未运行全量 CTest、完整99条、复杂恢复、物理多主机或容量测试；未宣称完整 Spark 分布属性迁移。

本轮最终制品 Q14/Q64 原始 SQL、原 Schema、同一 SF0.01 manifest、本机双单槽 Worker、AQE off：

| SQL | 上轮 Stage / Task | 本轮 Stage / Task | 本轮请求秒 | 精确结果 |
|---|---:|---:|---:|---|
| Q14 | 65 / 101 | 65 / 101 | 4.587 | ordered_equal，100行 |
| Q64 | 56 / 92 | 56 / 92 | 3.577 | ordered_equal，0行 |

两条 SQL 未命中当前精确单键沿用规则，Stage/Task 没有进一步下降。本轮只证明支持形状中的交换消除已可执行，不证明 Q14/Q64 提速。单次样本包含开发测试并行影响，不作性能收益或 Spark 耗时排名；Q64空结果也不证明大规模效果。

当前证据在 `runs/q14-q64-stage-comparison/`：`hash-satisfaction-core.log`、`hash-satisfaction-final-basic3.log`、`hash-satisfaction-final-q14-q64/report.json`、对应原始 execution.plan 与 `hash-satisfaction-summary.json`，最终二进制副本在 `hash-satisfaction-final-artifacts/`。早期开发运行保留在同目录，不替代上述最终制品记录。
