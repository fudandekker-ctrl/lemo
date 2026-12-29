# develop-execute 设计与任务进度

**固定来源读查询可以直接从 DuckDB 片段和端口生成现有 ExecutionPlan。** 对两表等值内连接后的普通分组，分支编译器现在能从优化后的 LP [判断是否需要分组交换](#optimized-group)。分布式层决定哪些行必须到达同一个任务，DuckDB 在每个任务里完成计算。

[任务看板](spark-tracker/index.html#execute-tasks)中选择 `EPIC-DUCKDB-EXECUTION`，或搜索 `EXEC-`。目标分支为 `develop-execute`。本页维护任务边界、依据和交接结果，[总账](spark-tracker/spark-work-tracker.json)的 `issue_model` 维护状态、依赖、下一步及验收记录。Spark 迁移和本分支分别核验，不共用完成结论。

<a id="scope"></a>
## 范围与已有交付

设计基线 `2dfb0d00b` 已进入本地 `develop-execute`，相对 `4a3956fa9` 只改文档。该基线的 `documentation` 检查通过 12 项，报告标识为 `20261229T030351Z-d61d20c5`。当前生产入口仍走 Catalyst、SparkPlan 和 RDD。分支实验从固定 NativeQuery 进入，尚未替换生产链。

| 已确定的边界 | 仍须用证据回答的问题 |
|---|---|
| [DuckDB LP 统一关系计算表示](../design/planning.md#duckdb-distributed-planning)，保留前端权限、方言和固定来源 | 现有绑定信息能否无损恢复？哪些扩展确实必要？ |
| [分布式 PP 由片段和 Exchange 组成](../design/physical-plan.md#fragment-dag)，片段可以包含多条本地 Pipeline | 哪些输入保证足以省掉交换？局部优化会不会破坏端口约定？ |
| [按分区依赖展开任务](../design/planning/compilation.md#fragment-task-mapping)，运行时继续负责选中输出和恢复 | 是否还需要独立 RDD 或执行计划（EP）表示？哪些信息只在这些层中存在？ |

本 Epic 的交付目标是作出有运行证据的架构取舍。先限定为固定来源的只读查询。默认入口切换、移除现有规划链、变更公共协议、表写入迁移、全量 SQL 兼容与合入 `main` 均另行决定。现有能力与未实现目标分开记录，不能以代码减少量推断性能收益。

<a id="evidence"></a>
## 首批实验

本地 `develop-execute` 包含 `bb85e8e9b` 的静态调查、`ad729166a` 的单片段、`1eab8c585` 的分组、`d53d3c6cb` 和 `12e0150ac` 的连接与换键、`b940379b4` 的重算与取消用例、`a1927c0a0` 的读取组，`e7c7c60de` 的构建和报告修正，以及 `ee68f8f14` 的稀疏来源端口修正和补充用例。

通过源码注册检查后，以本地 runner 执行以下选择。代码版本 `ee68f8f14` 的报告 `20261229T054748Z-b8c284db` 记录 15 个具名集成用例、1 项模块边界检查和 12 项文档检查全部通过。

```sh
python3 scripts/run_tests.py --tests fragment_read module_boundaries documentation --jobs 2 --build-jobs 2
```

| 验证对象 | 在本次测试中观察到的行为 | 证据边界 |
|---|---|---|
| 单片段 | 销毁规划实例，编解码计划，通过协调器与一个本地 Worker 执行。重复投影、重复行、NULL 和空表计数符合预期。过期的字段 ID 被拒绝 | 另查计划列序和类型。恢复时新连接采纳 PostgreSQL 方言，已冻结的冲突连接拒绝且环境不变。未注入跨版本错配 |
| 分组 | 空表分组返回零行。相同行袋在单任务下无中间交换，两个文件时按字段 17 交换一次。四个读者各读一桶的全部 map。少读一个 map 被拒绝 | 文件内同键集中也保留交换，仍缺可信的多任务共置证明 |
| 连接 | 完整输入、双侧 Hash 和右侧广播分别得到相同的五行。等桶数但右侧改用错误字段被拒绝。使用来源编号 1 和 3，增加一条客户记录后按地区换键得到 `(10,27)` 和 `(20,3)` | 首批只验证了显式派生表边界，单层对照见[后续实验](#optimized-group) |
| 共享与失败 | 两个探测任务共用广播。派发前删除一个已选中块，该生产任务重算一次，其他生产任务没有重算，结果行袋未变。查询预取消未派发且未发布结果 | 未注入旧 Attempt 迟到或运行中取消 |
| 合并读取 | 双侧四个桶合为 `[0,2)`、`[2,4)` 后仍返回同一行袋。缺桶和右侧旧计划摘要均被拒绝 | 规划清单由夹具构造，候选计划独立执行。未验证在途切换 |

测试使用固定预期和双向 `EXCEPT ALL` 比较无序行袋。覆盖范围限于分支入口，无生产 SQL 前端、多机网络、全量 SQL、上游测试或性能结论。

<a id="sequence"></a>
## 如何展开

```mermaid
flowchart TD
    A["EXEC-00 设计基线"] -. 提供依据 .-> B["EXEC-01 查明片段接入点"]
    B --> C["EXEC-02 单片段跨实例执行"]
    C --> D["EXEC-03 分组交换"]
    D --> E["EXEC-04 双输入与连续交换"]
    D --> F["EXEC-05 共享输出与恢复"]
    E --> G["EXEC-06 读取修订"]
    F --> G
    G --> H["EXEC-07 架构取舍"]
```

下列任务保留完整验收目标。首批结果见[实测记录](#evidence)。每步可以单独交付反例。若反例表明必须改变状态权威、公共协议或执行阶段，先记录最小替代和影响，再决定后续范围。

<a id="exec-00"></a>
### EXEC-00 · 明确计算与编排的边界

交付依据见[设计基线](#scope)。验收时用[按地区汇总取前十](../design/physical-plan.md#沿一次查询确定切分点)解释为什么 Join 内部的 Pipeline 可以留在一个片段、地区相同的订单却可能需要重分布。只验收设计表述。

<a id="exec-01"></a>
### EXEC-01 · 找出第一个可复用的接入点

以 `2dfb0d00b` 为基线静态追踪固定来源的过滤与投影查询。下表列出生产路径和核对问题。

| 路段 | 已见事实 | 要追踪的生产者和消费者 |
|---|---|---|
| [QueryExecution](../../modules/query/execution/src/query_execution.cpp) 到[读规划](../../modules/query/integration/src/native_read_planning.cpp) | 优化后的关系计划经物理准备生成 RDD | 来源版本、方言、列身份和可空性在哪里固定？跨实例恢复依赖哪些上下文？ |
| [RDD 展开](../../modules/query/integration/src/native_rdd_lowering.cpp) 到[执行区域](../../modules/query/lowering/physical/src/physical_regions.cpp) | 现有编译器已能沿窄依赖合并计算，展开端口、分区和任务 | 去掉逐算子描述后，谁仍能证明父分区覆盖、重复引用与任务归属？ |
| [Task 载荷](../../modules/cluster/protocol/include/lemo/protocol/native_fragment.hpp) 到[片段恢复](../../modules/query/native_fragment/src/task.cpp)和 [Worker](../../modules/cluster/worker/src/fragment_execution.cpp) | 已有版本、构建身份、输入、输出 Schema 及原生计算载荷 | 哪些字段可原样使用？缺失、错序或版本不兼容时在哪里拒绝？哪些对象只在连接存活期有效？ |

对照[区域选择断言](../../modules/query/lowering/physical/tests/region_selection_test.cpp)中同一生产者被同一任务重复引用和被两个任务消费的差异。再核对[网络夹具](../../modules/cluster/worker/tests/native_fragment_network_test.cpp)如何直接构造原生片段，标明它绕过的生产规划步骤。已有测试源码只提供参照。

#### 接入结论

| 必需事实 | 产生与保留 | 最后消费者与缺失后果 |
|---|---|---|
| 关系出现、Schema、固定快照 | [bind_sources](../../modules/query/native_planning/src/query/query_sources.cpp) 经 [require_fixed_native_source](../../modules/query/native_planning/src/fixed_source/fixed_source.cpp) 比较来源签名，以端口关联出现位置 | 生成文件任务时必须引用同一已固定目录。重新按名称发现文件会改变重试输入 |
| 方言、类型与输出位置 | `configure_native_query_dialect` 后用 [build_query](../../modules/query/native_planning/src/query/query.cpp) 和 DuckDB Planner 绑定，保留环境与列序 | [任务编译](../../modules/query/native_fragment/src/task_compilation.cpp)核对输出签名。按列名去重会丢失重复投影 |
| 计算域和路由键 | [原生片段序列化](../../modules/query/native_fragment/src/fragment_serialization.cpp)从实际 DuckDB 树推导分区合同，任务编译将键位置映射为字段 ID | [执行计划校验](../../modules/query/plan/src/typed_execution.cpp)核对完整输入或分组共置。文件数、文件顺序均无法证明共置 |
| 分片与消费映射 | [固定来源分区](../../modules/query/plan/src/physical_rdd.cpp)按出现次数划分，[端口绑定](../../modules/query/plan/src/source_inputs.cpp)保留 URI、范围、空输入和物理 Schema | 调度器根据 PlanTask 绑定选中输出。按路径去重会减少行数，少读一个生产分区会丢组 |

最小接入点在 query 的 `bind_sources` 和 `build_query` 之后。对已固定的只读输入使用 DuckDB Planner，编码受检模板，复用 PlanStage、PlanTask 和 `validate_plan` 交接现有调度器。网络夹具直接解析局部 SQL，绕过 NativeQuery 和固定关系的核对，不能充当新入口。复用它覆盖的 Worker 交接方式，并在集成测试中从 NativeQuery 进入。保持生产默认入口不变。

DuckDB v2.0.0 的 `src/planner/planner.cpp` 在 CreatePlan 绑定语句，Optimize 执行原生优化。`test/api/test_plan_serialization.cpp` 覆盖计划复制与再优化，不能单独证明跨实例执行。Spark 4.0.1 [ShuffledRowRDD.compute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L175-L199)区分完整 reducer 区间与受限 map 范围。整桶消费必须覆盖全部 map，沿用现有 SharedShuffleRead 表达范围。

<a id="exec-02"></a>
### EXEC-02 · 一个片段，零次中间交换

分支入口 [compile_fragment_read](../../modules/query/native_planning/src/query/fragment_read.cpp) 使用现有来源代理、DuckDB Planner 和原生片段合同，直接生成受检 ExecutionPlan。[fragment_read 集成测试](../../modules/query/runtime/master/tests/fragment_read_test.cpp)在销毁规划实例后通过现有协调器向真实 Worker 派发。此入口要求调用方已完成授权和固定读取，不承担 SQL 前端或租约管理。

从已绑定的固定来源生成模板，在另一 DuckDB 实例上绑定实际输入。使用 `SELECT k, v AS a, v AS b FROM t WHERE v > 0` 检查同一列的两个输出位置、重复行、NULL 和空输入。核对实际片段和交换数量、类型、列序与行袋，绑定环境或输入 Schema 与模板不兼容时必须拒绝。再用单任务可完整读取的分组，检查 DuckDB 内部出现多条 Pipeline 时不会增加分布式边。必须说明测试实际经过的入口，直接构造载荷只能证明恢复环节。

<a id="exec-03"></a>
### EXEC-03 · 同一查询，对照零次和一次 Hash Exchange

```sql
SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t GROUP BY k;
```

首批实验使用单个完整输入对照双文件分散布局。当前固定文件合同没有多任务共置凭证，因此第一种双文件布局也要交换。按多任务共置证明消除交换仍待验证。

固定两列为可空整数。关闭预聚合，先让 DuckDB 对完整的组执行聚合。两个布局使用相同的行袋。

| 输入布局 | 分片 0 | 分片 1 | 要观察的计划 |
|---|---|---|---|
| 来源提供可验证的按键共置保证 | (1, 2)、(1, 2)、(1, NULL) | (2, NULL)、(NULL, 5)、(NULL, 7) | 保持完整组时可省去分组交换 |
| 同键分散在不同任务 | (1, 2)、(2, NULL)、(NULL, 5) | (1, 2)、(1, NULL)、(NULL, 7) | 在多任务分组方案中按 k 交换一次 |

期望无序结果为 `(1, 3, 4)`、`(2, 1, NULL)`、`(NULL, 2, 12)`。再移除第一种布局的分布证明，确认规划不能依靠样本巧合省略必要准备。另查空桶和空表。记录每个消费者实际读到的生产分区、桶和选中输出，区分分组交换与最终结果交付。

<a id="exec-04"></a>
### EXEC-04 · 双输入与连续交换

分支先覆盖一个完整任务、双侧 Hash 及显式右侧广播。广播使用既有 MapPipeline 合同，按逻辑右子树确定来源，保留 DuckDB 自行选择物理 Join 方向的自由。

<a id="optimized-group"></a>
#### 从优化后的 LP 决定分组交换

```sql
SELECT c.v AS region, SUM(o.v) AS total
FROM orders o JOIN customers c ON o.k = c.k
GROUP BY c.v;
```

[分支编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)先绑定和优化完整查询。同一任务可以完整读取两侧时，自动策略保留整棵树。需要分布式连接时，`group_boundary` 穿过结果投影和过滤，检查普通聚合的输入。派生表是否出现在原查询中不再决定交换位置。

| 输入组织 | 分组要求 | 分支实际计划 |
|---|---|---|
| 两侧输入完整，自动策略 | 地区 | 一个任务完成连接和汇总，无中间交换 |
| 按客户键双侧 Hash | 客户 | 两侧各一次 Hash，Join 和聚合共用末段 |
| 按客户键双侧 Hash | 地区 | 两侧各一次 Hash，Join 结果再按地区 Hash，四个 Stage |
| 右侧广播，左侧按文件分片 | 客户 | 一次广播和一次 Hash。同一客户的订单可能跨文件 |
| 多任务 Join，无分组键 | 全部行 | 在规划时拒绝。该入口尚未为全局聚合生成 Gather |

[分布证明](../../modules/query/native_fragment/src/distribution.cpp)追踪真实连接等值键及其投影。需要换键时，`detach_input` 取出聚合的子树作为生产片段，按输出位置建立中间 Schema，在同一 Binder 的表索引空间内绑定新的输入代理。按位置核对宽度、类型和排序规则后，只改聚合对原子树的列引用。两个片段分别经过原生签名和分区校验，实际路由字段由消费片段给出。未复制表达式求值逻辑或新增协议。

本次对照 DuckDB v2.0.0 的 `src/planner/binder.cpp`、`src/planner/planner.cpp`、`src/optimizer/column_binding_replacer.cpp` 和 `test/api/test_plan_serialization.cpp`。沿用子 Binder 共享表索引、按位置替换绑定及计划验证。分布判断沿用[现有 Spark 4.0.1 对照原则](../design/physical-plan.md#fragment-dag)，未移植新的调度或恢复机制。上游测试未运行。

代码 `3b4f4eca4`、用例 `36b3bec81` 已进入本地分支。执行 `python3 scripts/run_tests.py --tests fragment_read module_boundaries --jobs 2 --build-jobs 2`，报告 `20261229T055922Z-2a4b5165` 记录 21 个集成用例及模块边界检查通过。[具名用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)对照单层写法和派生表写法，地区总额均为 `(10,27)`、`(20,3)`。另查过滤、HAVING、NULL 分组、重复输出列和无可用分组键的拒绝路径。覆盖范围仍是固定来源、一个本地 Worker，未验证任意复杂子树。

沿设计中的订单例子对照广播、兼容共置和双侧重分布。固定为等值内连接，覆盖客户键重复、NULL、两侧桶数相同但路由不兼容，以及下游按地区重新聚集。验收看输入配对、行数和分组总额。多表 Join 重排、全局 TopN 优化和其他 Join 类型留作独立取舍。

<a id="exec-05"></a>
### EXEC-05 · 共享输出与失败恢复

两个探测任务完整复用右侧广播。测试沿用 typed_execution 的磁盘输出配置和调度钩子，在首个探测任务派发前删除一份已选中输出，要求仅重算丢失的生产任务。另查派发前取消。

共享输出丢失的结果见[双读口实验](#shared-cte)。旧 Attempt 迟到、运行中取消与清理见[后续设计和待运行用例](#shared-recovery)。故障注入限于测试宿主。

<a id="shared-cte"></a>
#### 两个读口共用一个物化 CTE

[分支编译入口](../../modules/query/native_planning/src/query/fragment_read.cpp)接受单一固定来源上的显式物化 CTE，生产端限于可按行处理的投影和过滤。自动策略下，完整输入保留在一个 DuckDB 计划内。跨分区处理时，先在优化后的 LP 中确认定义、两处引用和完整消费需求，再取出生产子树。引用分别绑定新端口，按位置校验字段。相同表名不足以证明共享。

| 两处引用的用法 | 生成的执行计划 | [集成用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)观察结果 |
|---|---|---|
| 同键等值内连接 | 两个生产任务共用一个 Hash Exchange。四个消费任务各用两个读口读取本桶，两口均覆盖全部生产任务 | 与单任务一样得到 14 行，保留重复配对，NULL 键不匹配。少读一个 map、两侧换用不同路由字段均被拒绝 |
| 自连接后按其他字段分组 | 连接后使用新端口重新分桶 | 三个 Stage，分组计数为 `(5,4)`、`(7,2)`、`(4,2)` |
| 两个过滤分支做 UNION ALL | 每个分区一个任务，原生执行区域内共享一个定义，无 Exchange | 两条 `k=2` 的输入各命中两个分支，共保留四条。去掉共享标记或给分支加 LIMIT 均被拒绝 |

在自连接消费任务派发前删除一个已选中的块。原调度器仅重算丢块的生产任务一次，两个读口得到正确结果。正常路径按第一个 Stage 的任务核对首次执行和重试次数。该证据能区分一份和两份生产任务，尚未测量 DuckDB 内逐表达式求值次数，也未覆盖任意多个独立下游 Stage、易变表达式、旧 Attempt 迟到或运行中取消。

DuckDB v2.0.0 对照 `src/planner/operator/logical_cteref.cpp`、`logical_materialized_cte.cpp`、`src/execution/operator/set/physical_cte.cpp` 的 `BuildPipelines` 及 `test/sql/cte/materialized/test_cte_hash_join_exchange.test`、`test/optimizer/materialized_cte_sibling_column_pruning.test`。沿用定义身份与各读者列绑定分离的语义，任务内物化由 DuckDB 执行。Spark 4.0.1 对照 [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala)、[ReusedExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala) 和 [SPARK-32041 用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala)。保留共享输出与独立读口，限定为同一个显式定义，未引入规范化子树缓存。上游测试未运行。

本地提交 `6322ac301`、`38d90532f`、`98084442b`。以 `98084442b` 执行 `python3 scripts/run_tests.py --tests fragment_read module_boundaries --jobs 2 --build-jobs 2`，报告 `20261229T061654Z-ee0fcc9d` 记录 29 个集成用例和模块边界检查通过。范围为固定 NativeQuery 和一个本地 Worker。

<a id="shared-recovery"></a>
#### 共享输出失效、取消与释放（设计及用例源码，待运行）

沿用[执行交接](../design/distributed-execution.md#端到端执行交接)。分布式 PP 只固定生产 Stage、输出端口、map 范围和桶范围。选中哪个 Attempt、哪些读者还在用它、何时可删除文件，都留给运行时。两个读口属于同一消费 Stage，[DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 按下游 Stage 计数。这里不能据读口数推断多个下游 Stage 的回滚行为。

以两个 map 共同供给自连接为例，两个读口最初都读快照 `[A0, B0]`。A0 丢失后，第二个读口在补算期间报告同一故障时只能指向待修复的 Stage。补算完成后，新读取绑定 `[A1, B0]`。旧快照仍能描述 A0 的位置，但 A0 已撤销，不能再选用。旧读者退出后，旧令牌失效。保留旧元数据的目的在于识别在途请求，不能凭它续用旧输出。

| 触发时点 | 期望与判错依据 | 本地提交和具名用例 |
|---|---|---|
| 新任务回执已到，DAG 尚未收取 | 重放上一轮完成事件，不应提前提交或消耗新回执。处理新回执后再次重放，健康 map 和下游均只派发一次 | `fa2482e8f` · [LateMapCompletionCannotCollectThePendingRepair](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp) |
| 两个读口先后报告 A0 丢失，修复后又收到 A0 成功和失败 | [输出跟踪器](../../modules/query/runtime/master/src/query/output_tracker.cpp)拒绝旧回执。两个读口的迟到失败均不能撤销 A1。两个旧视图引用依次释放，最后一个退出后旧快照不可查询 | `17b7ccffc` · [LateSharedAttemptCannotReplaceOrRevokeTheRepairedMap](../../modules/query/runtime/master/tests/fragment_read_test.cpp) |
| Worker 已请求共享块的元数据，首个响应尚未回送 | [测试 RPC 宿主](../../tests/registered_cluster_fixture.hpp)调用协调器取消。要求查询以取消结束，无结果、无重试。收到 Worker 关闭确认后检查活动任务与尝试目录 | `6c303fc86` · [CancelDuringSharedJoinReadFencesPublicationAndDrainsAttempts](../../modules/query/runtime/master/tests/fragment_read_test.cpp) |
| 两个独立消费者已打开同一块，生产端开始回收 | 阻止新借读。取消并关闭第一个句柄只归还它的内存，第二个仍可读原内容。末个句柄关闭后才通知一次排空，额度归零 | `c440338c4` · [CancellingOneBorrowKeepsTheSharedOutputUntilTheLastHandleCloses](../../modules/cluster/worker/tests/input_budget_test.cpp) |

[Master 的选择与提交](../design/master.md#异步工作与有效输出的交接)、[Shuffle 读者](../design/execution/shuffle.md#块输入副本与读取许可的生命周期)和 [Worker 退出](../design/worker.md#资源退出与活性边界)分别判定。元数据用例采用真实编译计划和合成回执。Worker 借读用例隔离两个独立消费者的取消上下文，不假设同一自连接任务内的两个端口能分别取消。运行中取消用例检查接纳取消后的收尾，未覆盖发布已胜出、远端失联或进程崩溃。

上游对照 Spark 4.0.1 [DAGScheduler.handleTaskCompletion](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1908-L1956)、[cancelRunningIndependentStages](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2774-L2817) 和 [DAGSchedulerSuite 的迟到失败及完成用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1444-L1610)。沿用按轮次过滤迟到事件、避免重复补算的约束。这里用 TaskSet、轮次、精确 Attempt 和 Worker 实例识别旧事件，未引入 Spark 的多 Job 取消流程。读取侧对照 [ShuffleBlockFetcherIterator.cleanup](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala#L184-L236) 和[提前结束用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala#L578-L620)，本地用句柄持有借读和额度，沿用原有取消与回收路径。

本轮按要求只写代码和设计。未编译、未执行注册检查、项目或上游测试。统一验证时选择 `dag_recovery_contract`、`fragment_read`、`worker_input_budget`、`module_boundaries` 和 `documentation`，逐项核对上述断言。上一轮 29 例不覆盖本节。

<a id="shared-stages"></a>
#### 一个 Hash 输出供两个独立 Stage 消费（已写代码，待运行）

[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)仍从固定 NativeQuery 进入。下面的 SQL 说明用例语义，不经过生产 SQL 入口。

```sql
WITH s AS MATERIALIZED (SELECT k, v FROM events)
SELECT k, count(*) AS n FROM s WHERE v <= 5 GROUP BY k
UNION ALL
SELECT k, count(*) AS n FROM s WHERE v >= 5 GROUP BY k
```

```text
                            ┌─ S1 按 k 分组 ── 同号分区 ─┐
S0 固定分片 ── Hash(k) ─────┤                            ├─ S3 UNION ALL
                            └─ S2 按 k 分组 ── 同号分区 ─┘
```

完整输入沿用单任务。跨分区时，S0 只写一套桶。编译器从优化后的 DuckDB LP 取出两棵分组子树，分别核对它们对同一物化定义的引用，以及原生 `HashAggregate` 合同映射回生产端的字段序列。S1 和 S2 都要读取各自桶内的全部 map。S3 用原 `UNION ALL` 的两处输入分别连接 S1、S2 的同号任务，保留重复行。每个分支的过滤、分组和计数都在 DuckDB 中执行。

两个独立的分组结果要经任务输出交接给 S3。窄依赖省去再次分桶，仍有物化和读取成本。此切分用于考察独立消费和恢复，未比较与本地融合的性能。只有过滤与投影时仍按[双读口设计](#shared-cte)在同一任务共享。多分区下，分组键不同、全局聚合或一支分组一支逐行处理的组合不走这条路径。未增加第二套写出、公共协议或调度状态。

| 情形 | 预期行为 | 用例入口 |
|---|---|---|
| 两文件、四桶，含 NULL 键、重复值和过滤条件交集 | 与完整输入一样得到六行。`(1,2)` 和 `(NULL,1)` 各两次，`(2,2)`、`(2,3)` 各一次。第二支漏读一个 map、汇合时交换两个桶、分组键不兼容都须拒绝 | [fragment_read](../../modules/query/runtime/master/tests/fragment_read_test.cpp) 的独立分组、完整输入和异键用例 |
| 首个分组任务派发前删除 S0 的一个块 | 原生产任务仅补算一次，健康任务不重跑，两支汇合行袋不变 | `LostSharedMapFeedsBothIndependentGroupsAfterOneRepair` |
| 共享结果已被两支消费，汇合已选中但尚未对外发布 | 撤销两个直接消费者与汇合结果。独立旁支和健康 map 保持原选择。检查重派请求实际使用的输入 key | [dag_recovery_contract](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp) 的 `SharedMapLossRevokesBothBranchesAndMergeButPreservesIndependentInputs` |
| 汇合回执已接纳，DAG 尚未收取 | 撤销待收取的回执，迟到完成事件不能提交。汇合任务两次派发，只产生一个有效代次 | `SharedMapLossFencesAnAcceptedButUncollectedMerge` |

前两行使用分支编译入口和本地 Worker 夹具。后两行在 DAG 夹具中另加一个与 S0 无关的旁支，使用合成回执隔离调度顺序。该图的 S3 是旁支，S4 是汇合点。失效规则沿用[原调度器](../reference/spark-scheduler.md#native-fetch-recovery)。一个 Stage 内两次引用与两个 Stage 各读一次对恢复范围的影响不同。

DuckDB v2.0.0 对照 `LogicalSetOperation::GetColumnBindings/ResolveTypes`、`column_binding_replacer.cpp`、`materialized_cte_sibling_column_pruning.test` 和 `test_moderate_union_all.test`，保留集合节点的独立输出绑定和分支列序。Spark 4.0.1 对照 [Exchange 复用](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala#L36-L47)、[SPARK-32041](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala#L26-L63)、[共享 Stage 查找](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L430-L451)、[后继收集](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2165-L2185) 和 [SPARK-25341](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2990-L3033)。沿用一份生产身份和按依赖追踪受影响后继的方式。本项目以显式 CTE 和相同路由为前提，沿用跨 Stage 共享的撤销规则，未引入 Spark 的子树缓存或不确定性分类。

本地提交 `ff4d45285`、`84c1f4be7`、`e12fa59ad`、`2a8f21f94`。仅做源码审阅，未编译或运行任何测试。四个集成用例和两个 DAG 用例与[上轮待验证项](#shared-recovery)一并留待统一验证。任意分支数、跨机恢复、结果对外发布后的行为不在本轮范围。

<a id="exec-06"></a>
### EXEC-06 · 只修订未执行的读取

[首批实验](#evidence)用合成清单生成候选，再从实际文件执行修订计划。双输入 4 桶按 `[0,2)` 和 `[2,4)` 读取，校验缺桶、过期摘要和原计划不变。该记录没有覆盖运行中安装。

#### 在线修订和恢复（已写用例，待运行）

沿用[桶映射](../design/planning/compilation.md#fragment-task-mapping)与[自适应规划](../design/planning/adaptive.md)。[片段编译器](../../modules/query/native_planning/src/query/fragment_read.cpp)在 `finish_plan` 声明读取组。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)在父 Stage 提交后取得已选物化，按读取组计算大小。[AdaptivePlanState](../../modules/query/runtime/master/src/recovery/execution_context.cpp)准备候选，经 Worker 能力检查后，由 [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)检查所有待替换 Stage 尚未尝试，再安装输出跟踪器和任务映射。分支直接提交现有 ExecutionPlan，沿用原生合并规则。DuckDB 的局部计算、生产入口、公共协议和状态归属保持不变。

| 任务 | 场景与验收条件 | 本地提交 |
|---|---|---|
| EXEC-06-03 | 同一份双输入 Join 计划分别关闭和开启 AQE。小输入下，期望两侧各保留两个 map，结果任务从四个减到一个。单输入分组也要合并。每侧仍覆盖两个 map 的全部四桶，包含空桶，行袋及原计划不变 | `6eb36d836` |
| EXEC-06-04 | 替换集合含已启动 Stage 时，不进入安装回调。读取 Stage 运行中、提交后、结果丢失重新等待时均拒绝替换。重试沿用原任务编号和有效父输出 | `0a8b5ea97` |
| EXEC-06-05 | 自连接两个端口共用一个 Hash 输出，可合在一个任务中读取。独立分组后按同号分区汇合的 `UNION ALL` 无法单侧缩减，[合并规则](../../modules/query/adaptive/native/src/shuffle_reads.cpp)应拒绝候选，两支和汇合各保留四个任务 | `02ea2f8d4` |
| EXEC-06-06 | 合并后丢失共享块，要求只补算丢失的 map，读取任务换轮次和快照，仍读完整区间。另用合成回执模拟末桶迟到失败与旧成功，检查两个读口的旧通知和旧视图释放。首个元数据响应前取消时检查无结果、无重试和 Worker 排空 | `98539fc7a` |

[片段用例](../../modules/query/runtime/master/tests/fragment_read_test.cpp)按已派发任务和 Worker 请求的元数据核对覆盖，用双向 `EXCEPT ALL` 比较结果。相同快照可命中缓存，RPC 次数不能证明读口数。元数据证明请求范围，结果比较另查漏行与重复行。[DAG 用例](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)使用测试后端控制事件交付，单独检查替换时机。

对照 Spark 4.0.1 [读取分组](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala#L63-L166)、[连续区间合并](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L214-L304)和 [AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L1851-L1911) 中的保留原计划与 Union 用例。采用同组区间对齐和无法合并时保留原计划的约束。Spark 的 Union 可分组处理子计划，本例的双输入 Narrow 汇合要求同号任务配对，暂不支持独立修订。[DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1908-L1975) 和 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L1142-L1205) 用于核对失败轮次和重试。本分支继续按选中 Attempt 和快照判断失效，恢复边界见[共享读者](#shared-recovery)。

本批仅静态审阅，未编译、运行测试或执行注册检查。相对 `98084442b`，EXEC-05 和 EXEC-06 累计新增 13 个待运行用例，其中 `fragment_read` 8 个、`dag_event_contract` 1 个、`dag_recovery_contract` 3 个、`worker_input_budget` 1 个。统一验证时运行这四项及 `module_boundaries`、`documentation`，包含已加强断言的旧用例。仍未覆盖多机运行、多个分支联合修订和生产 SQL 控制器。

<a id="exec-07"></a>
### EXEC-07 · 决定哪些表示可以收敛

建议在上述范围内继续沿用片段和端口，保留执行计划交接。对照 [EXEC-01](#exec-01)，可作出以下取舍。

| 信息 | 初步取舍 | 依据 |
|---|---|---|
| 局部表达式、过滤、连接与聚合算法 | 片段已有 | 原生模板可恢复，分支路径没有为每个算子再建 SparkPlan 或 RDD |
| 输入出现、固定范围、字段身份、键和桶覆盖 | 端口和任务已有，须保留校验 | 同桶数换错键与少读一个 map 都会破坏正确性 |
| 任务依赖、结果归属、计划快照 | 保留 ExecutionPlan | 现有校验器、派发和修订直接消费这份定义。未验证删除 EP 的替代方案 |
| 选中输出、重算与取消 | 保留运行时权威 | 两个探测者共用一个生产输出，丢失后由原调度器恢复 |
| 物化 CTE 的两个引用 | 保留生产者身份和独立读口 | [同键自连接与分区内 UNION ALL](#shared-cte) 都可复用既有片段和端口，无需另建 RDD |
| 两个分组 Stage 复用同一输出 | 沿用独立读口和各自任务映射，待运行 | [跨 Stage 共享](#shared-stages)只写一次 Hash，两支独立读取，汇合按任务编号配对 |
| 未启动读取的调整 | 暂保留读取组、区间和运行时计划快照 | [在线修订](#exec-06)沿用现有调度入口，需用实际派发核对两侧覆盖、窄依赖回退和重试时的快照切换 |
| 通用子树切分、任意多消费者、关联子查询、窗口、全局排序 | 证据不足 | 当前入口限制查询形态，拒绝一种形态只能说明这个编译入口尚未支持它 |

连接后分组和双读口共享均未扩展 LP。[恢复设计](#shared-recovery)仍由既有运行时管理选择、取消和释放。跨 Stage 共享的切分与失效用例已写，待统一核对重派时的输入身份与最终行袋。多表代价选择与生产入口切换仍需独立决策。[验证边界](roadmap.md#fragment-design-validation)之外的能力保持未验收。

## 如何更新

按[统一事项流程](../README.md#issue-recording-workflow)沿原编号更新看板及 JSON。每次交接写明目标分支包含的提交、实际验证入口、报告标识、未覆盖范围和下一步。遇到阻塞时补充可复现反例、影响及最小替代。设计变更回到对应设计正文，只有任务范围或证据变化才更新本页。
