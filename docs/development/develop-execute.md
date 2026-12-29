# develop-execute 设计与任务进度

**先证明一份 DuckDB 计算定义能跨实例执行，再证明同一份分组查询只在必要时增加 Exchange。** 这两次验证能分开回答两个问题。片段能否独立执行？分布式层能否只改变输入组织方式，就让多个片段算出正确结果？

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

从 [EXEC-01](#exec-01) 开始。先沿真实调用方查出哪些信息必须保留，然后用同一组输入逐次增加一种分布式要求。每步可以单独交付反例。若反例表明必须改变状态权威、公共协议或执行阶段，先记录最小替代和影响，再决定后续范围。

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

已编写的分支实现使用单个完整输入对照双文件分散布局。当前固定文件合同没有多任务共置凭证，因此第一种双文件布局也要交换。按多任务共置证明消除交换仍待验证。

固定两列为可空整数。关闭预聚合，先让 DuckDB 对完整的组执行聚合。两个布局使用相同的行袋。

| 输入布局 | 分片 0 | 分片 1 | 要观察的计划 |
|---|---|---|---|
| 来源提供可验证的按键共置保证 | (1, 2)、(1, 2)、(1, NULL) | (2, NULL)、(NULL, 5)、(NULL, 7) | 保持完整组时可省去分组交换 |
| 同键分散在不同任务 | (1, 2)、(2, NULL)、(NULL, 5) | (1, 2)、(1, NULL)、(NULL, 7) | 在多任务分组方案中按 k 交换一次 |

期望无序结果为 `(1, 3, 4)`、`(2, 1, NULL)`、`(NULL, 2, 12)`。再移除第一种布局的分布证明，确认规划不能依靠样本巧合省略必要准备。另查空桶和空表。记录每个消费者实际读到的生产分区、桶和选中输出，区分分组交换与最终结果交付。

<a id="exec-04"></a>
### EXEC-04 · 双输入与连续交换

分支先覆盖一个完整任务、双侧 Hash 及显式右侧广播。广播使用既有 MapPipeline 合同，按逻辑右子树确定来源，保留 DuckDB 自行选择物理 Join 方向的自由。

对于显式两层查询，内层 Join 输出金额和地区，外层按地区分组。第二次按外层合同路由，完整单任务保留整个查询。未引入通用 LP 切树器。

沿设计中的订单例子对照广播、兼容共置和双侧重分布。固定为等值内连接，覆盖客户键重复、NULL、两侧桶数相同但路由不兼容，以及下游按地区重新聚集。验收看输入配对、行数和分组总额。多表 Join 重排、全局 TopN 优化和其他 Join 类型留作独立取舍。

<a id="exec-05"></a>
### EXEC-05 · 共享输出与失败恢复

两个探测任务完整复用右侧广播。测试沿用 typed_execution 的磁盘输出配置和调度钩子，在首个探测任务派发前删除一份已选中输出，要求仅重算丢失的生产任务。另查派发前取消。

让两个消费者引用同一生产输出。分别检查选中输出丢失、旧 Attempt 迟到、取消与清理。按[执行交接](../design/distributed-execution.md#端到端执行交接)核对既有调度器的选择、重算范围和读者释放，确认已验收的下游结果未被重复计入。故障注入限于测试宿主。

<a id="exec-06"></a>
### EXEC-06 · 只修订未执行的读取

已有用例以合成的已选清单驱动候选生成，从实际文件执行修订计划。检查双输入 4 桶合为两个区间、缺桶和旧计划摘要拒绝、原快照未变。运行中安装和并发隔离需另验。

沿用[桶映射示例](../design/planning/compilation.md#fragment-task-mapping)，对比原始读取和合并读取。核对每个桶的全部生产输出、双侧对齐及旧轮次隔离。缺少覆盖或使用过期统计时不能激活错误映射。本项限定于读取修订，不更换 AQE 控制器。

<a id="exec-07"></a>
### EXEC-07 · 决定哪些表示可以收敛

逐项回填 EXEC-01 的对照表。对每份 RDD 或 EP 信息做出“片段或端口已有、仍需保留、证据不足”三选一。用共享 CTE、关联子查询、窗口和全局排序寻找结论边界。列出仍需决策的 LP 扩展与全局优化时点，给出继续、缩小范围或保留现行方案的理由。[验证边界](roadmap.md#fragment-design-validation)之外的能力保持未验收。

## 如何更新

按[统一事项流程](../README.md#issue-recording-workflow)沿原编号更新看板及 JSON。每次交接写明目标分支包含的提交、实际验证入口、报告标识、未覆盖范围和下一步。遇到阻塞时补充可复现反例、影响及最小替代。设计变更回到对应设计正文，只有任务范围或证据变化才更新本页。
