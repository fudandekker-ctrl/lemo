# PG 原生分组 Hash 完整聚合

2026-10-29，基线 `a77ac38`。用户授权将普通分组从全域 Gather 改为按分组键 Hash，
无 GROUP BY 的查询保留 Gather；不在本阶段拆分 partial/final 或传输聚合状态。

下文的准入、开关与测试范围属于上述历史切片。现行完整组与可合并状态的资格见[聚合状态与结果参考](../reference/aggregation.md#原生规划的状态路径)。

## 实现与不变量

`lower_native_aggregate` 在优化后的 Aggregate 输入边界保留所有旧绑定，并附加第一个分组
表达式的物化列。将 Aggregate 的该分组引用改为新 proxy 字段，其余分组/聚合/HAVING
按既有 ColumnBindingReplacer 替换。只有普通完整分组集、支持的类型、直接输入键可以
证明 HashAggregate；全局、多个 grouping sets、未证明的键保持 Single/Gather。
源已被优化消去的图继续走前阶段单 Task，不造空输入的分组结果行。

```text
两侧来源 → 原有 Hash Join 的各桶
         → Hash(物化分组键) 的全部桶输出
         → 每桶一个完整 Aggregate/HAVING/Project Task
```

现有 Hash 输出一次只支持一列。选择一个分组键已经足够保证同一完整组同桶；其余组键仍
由 DuckDB 比较，Hash 碰撞不等于组相等。没有增加复合键 wire 或另一套 Hash 实现。
这可能比使用完整键向量更倾斜，尚不复用已满足的 Join 输出分布，也不消除第二次 Exchange。
第一组键在边界物化会增加一列（包括原来就是列的键）；不扩大 SQL 表达式白名单。

新增 NativePartitionScope::HashAggregate(3)，单来源/单字段键。编译和 Worker restore 从
实际原生图推导合同，不能将全局聚合标记为 Hash 或选择非分组字段。旧完整 Gather 聚合
声明 Single 的片段保持兼容：Single 对可证明的分组图施加更强的完整域要求；只有这个
保守兼容例外，其他图/声明不符仍拒绝。

Stage 继续复用 Hash Exchange、ShuffleWriter、ResultManifest、OutputTracker 与选中 Attempt。
每桶一个消费所有上游 Join Task 输出的聚合 Task，包含空桶。既有覆盖校验拒绝漏生产者、
漏桶、重复/拆分桶、错误键和错误 Schema。没有新增调度、恢复或 AQE 状态权威。
数据仍是原始行，不是局部标量聚合或聚合 buffer；AVG 在完整组上一次执行。

Task v8 仅承载 HashAggregate，旧 v6/v7 编码保持。Worker 公布最大 Task 能力 8，
Registry 接受 5/6/7/8、Remote 仍为 7；客户端先查能力，Task 7 Worker 不收到新分组任务。
混合集群未增加能力感知的放置策略，遇旧 Worker 明确失败，不 Gather 降级重提。
PG Query v3、默认关闭开关、权限/缓存/Describe 和现有单 Join 形状限制不变。

## 实际源码与采用差异

项目实际检查 native query/distribution/fragment/split、Task codec/validation、Stage 输入和
完整覆盖校验、Worker native_fragment→ShuffleWriter→ParquetOutputWriter、库存/Registry/
NetworkClient、原生/PG/协议/Registry 测试。正常阶段、取消和输出失效继续原路径，
本阶段不改变其状态转移，也未重新审计整个恢复实现。

- Spark 4.0.1 固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际读取
  `EnsureRequirements.ensureDistributionAndOrdering` 的需求满足/Exchange 插入和键分布
  检查分支；BaseAggregateExec 的普通分组/全局需求沿[前阶段源码证据](pg-native-aggregate-gather.md)。
  本轮抓取 BaseAggregateExec 和 partitioning.scala 遇 TLS 超时，不声称已重新读取后者。
  补充实际读取本地 Spark 3.1.3 `d1f8a503a26bcfb4e466d9accc5fa241a7933667` 的
  BaseAggregateExec、EnsureRequirements、HashPartitioning.satisfies0，以及 DistributionSuite
  中 Hash 键为 clustering 子集的成功/失败断言。采用普通分组共同定位与分布要求/事实分离；
  不宣称完整迁移 Spark 4.0.1 的全部分布满足配置或 Exchange 复用策略。
- DuckDB 2.0.0，归档 SHA-256
  `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：实际读取
  LogicalAggregate/GroupByNode 的 groups/grouping_sets/ColumnBinding，
  `aggregate_hashtable.cpp` 的 groups.Hash、`data_chunk.cpp::DataChunk::Hash`、
  `vector_hash.cpp` 的 NULL_HASH、物理类型分发和 VectorOperations::Hash、
  `types/hash.cpp` 的浮点正负零与 NaN 规范化。现有 Writer 使用同一 VectorOperations::Hash，
  同类型键的相等类与 NULL 定位不引入自有算法。读取
  `test_group_by_multi_column.test`、`test_group_null.test` 的多键/NULL 聚合断言。
  非默认文本 collation 与复杂原生类型不证明 Hash；PG 前端仍保持原 C collation 约束。

保留差异：按一个键共同定位、未做全键成本/倾斜优化；完整组直接调用 DuckDB，未导出状态，
未迁移 Spark JVM 类或调度实现。19 种公共类型可作为协议字段，不等于其所有 PG 分组表达式
均已准入；实际验收键为整数、BOOLEAN、文本、DECIMAL、DOUBLE（含 NaN/正负零）。

## 验证选择与记录

统一 runner、当前树 build、固定只读依赖、build/jobs 各 4，从 --list 开始。
首次注册选择误写 task，runner 拒绝；改为 task_protocol，未运行测试体。
首轮 4/4 通过报告 `20261029T070825Z-a037a74a`。
扩展测试时 `20261029T071031Z-67949612` 构建失败：fixture 误用 set_handler，
改为已有 set_rpc_handler；属于测试代码编译错误，不是依赖/bootstrap 故障。
修正后 `native_fragment native_fragment_network task_protocol pg_native_query` 4/4 通过，
报告 `20261029T071122Z-8e7f27df`。随后补旧 Single 兼容、全局 Gather/Grouping Sets 保守
证明及参数化分组场景，最终制品另行验收。

直接场景：5/7 桶的分组 Task、全局 Gather、跨文件/跨 Join 桶的重复行、NULL、多个组键、
表达式/隐藏组键、未投影聚合的 HAVING、HAVING 无结果、空输入、typed empty 来源、
参数化分组和缓存 GUC 切换；同 pinned DuckDB 用 EXCEPT ALL/Counter 对照。
契约场景：计划/Task v8 往返、降为 v7 拒绝、缺键、错误 Hash 字段、漏生产者、桶跨消费者、
伪造载荷与键不符、旧 Single 完整聚合兼容、旧 Worker 在派发前能力拒绝。

最终范围选择 native_fragment、native_fragment_network、task_protocol、typed_execution、
cluster_registry、worker_local_plan、pg_native_query、pg_network_frontend、pg_adapter、
pg_gateway、module_boundaries。库存版本的真实消费者和改动过的断言均覆盖；
未修改 PG Query 值协议或默认 BoundPlan lowering，复用前阶段 bound_plan 证据。
共享调度/输出选择状态机未修改，不重复全仓恢复和表格式回归。
最终范围回归报告 `runs/test-runner/20261029T072123Z-bc77974a/report.json` 为 10/11 通过。
新增 Grouping Sets fixture 在优化阶段被 DuckDB 重写为范围外的 CTE，尚未进入待检查的
分组契约。仅将该 fixture 改为在关闭优化器时直接检查原生分组图的 Single 证明，产品代码
未改；不扩展 CTE 准入。补验 native_fragment 通过，报告
`runs/test-runner/20261029T072255Z-4d2f1a13/report.json`。

因此选定的 **11 项全部取得通过证据**，不声称单次运行 11/11。核对初次范围回归中其余
制品 SHA-256 与当前文件完全一致：cluster_registry_test、native_fragment_network_test、
pg_adapter_test、pg_gateway_test、lemo、lemo_pg.so、task_test、typed_execution_test、
worker_local_plan_test。仅 native_fragment_test 的 fixture 制品变化，按范围补验，不重跑
其余已通过项；module_boundaries 对应的运行源码/依赖亦未变化。
补验源码指纹 `246a6149a718cacdc4fea3f36ac3ea70db24b5df6dcc2f5975753f16843db3a6`。
Python 语法、文档本地链接/围栏和 diff 检查通过；补验后仅更新本记录。
未覆盖物理多机、混合集群自动放置、生产倾斜容量或 master 崩溃恢复。
本阶段随本记录提交，无推送。
