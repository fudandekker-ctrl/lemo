# Spark AQE：阶段与运行统计交接

本页维护固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AQE 移植合同与当前证据。[固定目录](spark-porting.md#adaptive)维护来源全集，[框架设计](../design/planning/spark-framework.md)维护长期职责；现有生产 master 负责候选激活、输出选择和失败恢复。现行候选生成、读取映射及激活合同见[物化输入上的物理计划修订](../design/planning/adaptive.md)。本页的组件证据按各次运行范围解读。

完整交付目标及任务取舍见[AQE迁移原则](../design/planning/spark-framework.md#aqe-migration-goal)；[看板](../development/spark-tracker/index.html)中的 `EPIC-AQE` 同时跟踪控制链和具体自适应能力。规则、抽象Stage和真实控制链证据分别核实，沿既有运行时与owner/GC边界推进，不按局部通过数判断整体完成。

除以下 Exchange 准备增量外，后续历史合同按迁移快照 `9dcc3a67` 说明接口及生产拥有边。`native_read_planning` 与 `native_aqe_rdd_execution` 是限定读入口和 AQE 网络交接的复现入口；历史局部构建/运行不能认证当前整图、全部 Catalyst/Spark 夹具、heap/失败合同、正式 PG 或完整 AQE。Exchange 准备增量的实际运行见下一节，当次未重跑这两个完整入口；LogicalQueryStage 回链保护保留。

## Exchange 准备 action 与混合图接入

准备编译的内部入口 `lower_native_exchange_preparation` 直接交回已拥有的 `CompiledQuery`，沿公共路径完成输入分析、区域编译、依赖/端口及执行计划验证，但不生成 Result 专用绑定、公共输出元数据、分区裁剪结果和 AQE 观察附件。必要 Shuffle 读取策略仍在原边界验证，真实 RDD/Job 捕获和无害 Result 描述保留。Shuffle/Broadcast 宿主移动计划，绑定实际 writer、现有 `ExchangePreparation` action 及精确目标后发布；执行端核验后直接执行。完整 Result、Range 采样、子查询和 cache-fill 使用原入口。共享 SQL 域、物化回执、取消及失败恢复权威不变，不增加缓存、执行阶段或 Worker wire 协议。此处描述源码边界；验证和性能变化以对应制品的报告为准。

**状态：限定范围实现、聚焦验证及最终 Release SF10 Q2 通过。** 本增量承接 Q2 的准备 Job、分区合并及自适应连接交接。最终制品为 `20261204t000035z-fc7477ef`，运行 `20261204t000928z-3690bdde`，包含 LocalKeys 复用准入限制。完整 AQE 及稳定性能收益未获认证，`EPIC-AQE` 保持开放。

| 交付边界 | 完成条件 | 当前证据及剩余范围 |
|---|---|---|
| 原生 Exchange 准备 action | 原 DAG 只执行指定生产域及依赖，原 OutputTracker 交回当前选中物化；不派发或发布 Result，SQL 域继续持有输出 | 已运行回执认证、准备后继续执行、真实文件丢失后的精确 map 重试及运行中取消；完整故障矩阵未覆盖 |
| 原生合并读取 | 保留原 Writer、dependency 和 reducer 坐标；完整连续区间不丢桶、不重叠；下游任务数消费实际读取域 | 保留原桶坐标的读取视图已接线；本节的 Exchange 准备入口接纳既有单 reducer Gather、普通读取或单个完整合并读取，其余候选保留先前合法计划。普通 source Hash action 的多读取组合并及 local/skew 边界见下文，不由本节历史专项认证 |
| Broadcast 计算键 | checked 算术保留在 DuckDB Join 内，不能提前投影成为路由键；NULL、重复、空输入及错误语义保持 | 使用既有完整谓词和复制输入合同描述此计算域；双侧构建、NULL/重复/空输入及 checked 溢出已通过双 Worker 聚焦验证 |
| 混合图自适应推进 | 上游物化、运行统计、读取合并、连接转换、Range 采样及最终 Result 在现有 owner 间连续交接 | 沿原 ASPE 规则、成本与 Stage 创建顺序接入普通全局 Range Sort 的混合 Single/Hash/Broadcast 图；聚合后 Range 已通过 AQE 开启、AQE 关闭、仅关闭合并三种模式的完整结果与顺序校验；Window、有限 Limit 与执行子查询暂不接入此准备路径 |

`PlanningJobExecutor::run_exchanges` 和 `NativeJobCompilation::Action::ExchangePreparation` 属于[内部准备接口](../../modules/query/api/execution/include/lemo/query/compiled_query.hpp)，沿用 Worker 协议。[规划端](../../modules/query/integration/src/native_read_planning.cpp)提交编译结果和目标 Exchange，经过[元信息读取包装](../../modules/query/integration/src/read/metadata_read_scope.cpp)时沿用固定来源版本。[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp)承接准备作业，[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)调用 [DAGScheduler::run_exchanges](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)。回执只描述原物化与版本。继续执行及 FetchFailed 修复仍由 SQL 执行域、DAG 和 OutputTracker 负责。

准备编译使用常量 INTEGER 投影作为不执行的 Result 后缀，实际只提交 Exchange 生产域；聚合状态继续使用原 Shuffle 内部传输合同，公开 Result 的状态载体拒绝校验不豁免。普通 Result、编码往返及 snapshot 重放均不得将内部状态暴露为结果。Range 准备恢复使用原 ASPE 的 `with_new_children` 行为保留未变化 Exchange 的身份，避免丢失待接纳见证。

普通 QueryStage 执行后可能返回输入对齐后的原生 RDD 视图。 已登记原生 reader 的 ShuffleQueryStage 普通和列式入口复用同一个缓存视图；无登记 reader 时，列式入口仍委托原 plan。固定 Spark QueryStage 的两种入口均委托 plan，本项目在已有原生 reader 分支保留 Stage 身份和复用别名，不新增物化或转换。Stage／reuse 两种入口的顺序断言已补，未编译或运行。Range 绑定保留原 Exchange 身份；结构不同时验证原 child 返回精确同一 parent RDD，并继续核对输出、排序、Schema、依赖及原桶域。最终 source Result 候选保留 QueryStages，原生视图独立通过 lowering 身份和计算等价认证，不能把编译视图写回 source 候选而破坏完成事件中的 Shuffle ID 交接。Result 注册认证实际 Submission outcome，Handler Stage 的空固定 outcome 不作为来源。普通 Stage 的原生视图经过输入对齐时，AQE reader 另核原 Exchange 返回精确同一 reader；已物化 Stage、read_source、dependency、handle、Schema 及原 reducer 域仍须逐项匹配。

<a id="terminal-coalesced-sort"></a>
**合并读取后的终端排序。** 固定 Spark 4.0.1 的 `AdaptiveSparkPlanExec.newQueryStage` 在创建 Exchange Stage 前优化子树，`AQEShuffleReadExec` 仍以合并后的 Hash 分区描述读取。全局 `SortExec` 要求 OrderedDistribution。Lemo 的有限适配发生在 [Range 采样提交前](../../modules/query/integration/src/native_read_planning.cpp)。只读查询的根为全局 Sort，自动 Range 下方沿确定性的投影、过滤及已物化构建侧的广播哈希内连接，追溯到流式侧的确定性分组 Hash 聚合。聚合须直接读取已物化的自动 Hash Stage，唯一合并区间须从 0 覆盖全部原始 reducer，实际输入 RDD 也须恰有一个分区。

[广播哈希连接](../../modules/query/execution/src/joins/broadcast_hash_join_exec.cpp)保留流式侧的分区范围。每层只接受直接 BroadcastExchange 对应的已物化 BroadcastQueryStage，拒绝 NULL-aware anti join、非内连接、含执行子查询或非确定性连接表达式的路径。连接条件可以改变行数，不能把行移到另一分区。不会从广播分区数、估计基数或最终空结果推断单分区。沿用 Spark 4.0.1 的 BroadcastHashJoinExec.outputPartitioning 和 BroadcastJoinSuite 的流式分布约束。Spark 在创建 Exchange 阶段时保留该 Exchange，Lemo 在已有终端排序优化中用完整读取证明决定是否省去自动 Range。原有广播与 Hash 的生产、校验和恢复继续由其各自的阶段管理。[GroupedSort 的物化广播用例](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)检查两个构建方向、NULL 和重复键、全局排序及关闭最终阶段优化后的采样回退。

[原 AQE 控制器](../../modules/query/integration/src/native_adaptive_spark_plan.cpp)只处理唯一待接纳且尚未创建 Stage 的终端 Range。沿用窄依赖 Coalesce(1) 证明 SinglePartition，保留全局 Sort 和原 Hash 读取。只有最终规则、分布及原生准备校验通过，才转入已有 Result 接纳流程。缺少证明、关闭 AQE、关闭合并或关闭最终阶段 Shuffle 优化均保留原路径。没有替换显式重分区、跨请求物化或新增恢复状态。

`native_range_shuffle_execution` 与 `native_nested_distinct_aqe_fallback` 覆盖双 Worker 有序结果、NULL、重复输入、Union 和复用。分别在结果和回退采样计划检查缺少 Map、缺少桶及重复覆盖被拒绝，并检查运行中取消不发布结果。参考 Spark 的 `AdaptiveQueryExecSuite` 空输入及 SPARK-34899 回退用例。

Range 采样与重采样替换 Result 时，移除原 Result 的读取域，按采样 Job 的验证凭据重新绑定其余读取权限。中间 Hash 生产者的 source-only 读取域仍只允许源计划控制，不能因采样没有原 Result 观察器就改用通用合并规则。后续 Job 复用同一 Stage 身份仍须通过完整定义检查。广播输入处的 Exchange 与实际生产其数据的 RDD 可属于不同物理节点；只有对应的双输入 Join 节点可按左右侧匹配计算输入。

当前所选验证分开保留制品边界：`runs/test-runner/q2-aqe-aligned-final-execute-20261204` 的 Exchange 回执、Gather、Hash、计算键 Broadcast、source graph、普通 Shuffle Join、Broadcast 缓存和转发八项通过；其 Range 新夹具当时未通过。后续仅修改相关夹具并补齐 Range 输入适配后，`q2-aqe-empty-pruning-execute-20261204` 的 Range 全场景通过，`q2-aqe-grouped-range-port-execute-20261204` 的独立 `native_range_key_ports` 通过。早期 `q2-aqe-final-seven-execute-20261204` 为前一实现的七项证据，不外推为最终整仓或完整 AQE 通过。以上运行均核对所属容器清理成功。最新边界补验见下文，早期报告整体失败时只引用其实际通过子项。

QueryStage 和 ReusedExchange 通过同一 `execute_broadcast_payload` 缓存传递封闭原生值，兼容裸值读取只在最终 API 解包；不扩大 `from_any` 白名单。原生 Broadcast Join 只在原 child 返回精确同一 stream RDD 且输出一致时对齐编译视图；原 build Exchange、mode 和 payload 保留。构建侧亦核原 child 返回精确 parent、同输出、context/services 及 payload core/Schema；零分区 Coalesce(1) 核其原零分区 parent。Cartesian 的两侧亦在同 query/context/services 认证后，沿同一 exact-return 与同输出证明对齐，再保留原 map 准备、分区对、容量与空输入校验，不改其执行算法。当前 PreparedRuntime 的普通 Shuffle Stage 和 AQEShuffleRead 均支持位置 Alias 视图：先核原 read_source、Exchange 精确返回、handle/dependency、mapper/reducer 域，再保留类型/注释及保守 nullable。普通执行通过既有四参 reader hook 的空 specs 分支取得视图，SparkPlan 缓存结果；不重写原 read_source。generic provider 仍转发经 Stage/shuffle/source 身份核对的同一 RDD。

生产准备入口同时把调用者已指定的分区预算冻结到 `spark.sql.shuffle.partitions`。初始 NativeRead requirements 与 ASPE 的 `num_shuffle_partitions/default_num_shuffle_partitions` 因而读取同一预算；此前前者已指定而后者仍为默认 200，实测中间版出现三段各 200 个 Task。准入日志记录两个读取值，不改变运行入口的预算参数。`q2-aqe-cartesian-budget-execute-20261204` 的 Range、Gather、source graph 三项通过，Range 另强检生产入口预算为 4 及 AQE 开/关、合并开/关的结果。Cartesian 组合使用普通 `SHUFFLE_REPLICATE_NL` hint，并由实际 `PartitionPairs` 输入证明选中路径；Single 在左、右或两侧及全部空输入组合均以独立有序 oracle 校验。该批补验不代替其余已限定复用的测试或全仓回归。

复用 Alias 的两个适配器在通过同类型/注释且只允许保守 nullable 放宽后，使用已验证目标 nullable 的原列引用构造 Alias。固定 Spark `namedExpressions.scala`:155–181 明确 Alias 输出继承 child.nullable；保留原 nonnull 引用会丢失已接纳的可空声明。`q2-aqe-reuse-nullability-execute-20261204` 的 Range/source graph 通过，新增四组合核对 task-plan 视图完整输出身份和非法收窄拒绝；这不是每种实际复用读路径的单独运行认证。普通输入对齐仍核精确 RDD 和完整输出，失败信息补 node/child/actual、精确返回及首个不同输出属性，不放宽拒绝。

Range 键包装器现在在当前 DuckDB 连接的未占用本地端口 `1..1023` 中绑定内部代理；其注册、SQL 函数及 rebind 使用同一端口。原来源、身份检查和 `>=1024` 的外部输入空间不变，不新增 Worker wire 或第二套读取权威。新增反例预占端口 1、2，检查 sketch/resample/map 的独立 DuckDB 键值、NULL/重复值，确认原来源可重复注册且伪造身份仍拒绝。实读本项目固定 DuckDB 2.0.0 来源包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `client_context_state.hpp` 中 RegisteredStateManager、`bind_table_function.cpp` 的当前 context 绑定，以及 `test/api/capi/v1/capi_table_functions.cpp` 的 bind/init 数据和注册测试；端口选择是本项目私有适配，不称为 DuckDB 同名算法迁移。端口池耗尽目前只有拒绝路径静态核查，未运行耗尽压力用例。

`native_fragment_codec` 的 field-mapping 失败在隔离同 HEAD 基线 `runs/review/q2-aqe-baseline-20261204/runs/test-runner/baseline-fragment-codec-execute` 同样复现；基线独立 ports 合同通过。原八项大夹具失败及另查的 SparkPlan clone、QueryStage DPP 失败仍保留，不在本轮修复。Codec 失败后的后续项目不记为已验证。

Single/Gather 沿既有 ConstantPartitioner 和单 reducer 合同接入同一个准备 action。`q2-aqe-single-execute-r2-20261204` 的 Gather/Hash 验证准备后续跑、真实文件丢失后 FetchFailed 与仅重跑丢失 map；`q2-aqe-single-execute-r5-20261204` 的固定 Parquet Single→Union→分组 Hash→Range 验证正常/空输入与 AQE 开关、完整独立结果及顺序，并核对采样输入 1/4 个任务。空数据案例不等于已覆盖所有零 mapper 聚合默认值边界。

混合 Broadcast 夹具覆盖 Single 位于 stream、build 或两侧，分别检查左空、右空、双空及正常输入，AQE 开/关和独立完整有序结果。为保证 Range 准备真实可达，显式四分区 Hash 位于 grouped Aggregate 之前；`REPARTITION_BY_NUM` 不参与合并，因此保留四个采样输入。若运行时将已认证空结果的 Range 子树省略，允许无采样，但仍核对 oracle 与实际准备事实；不据此指定是哪一条空传播规则已执行。普通 Single→Union→聚合 Hash 场景保留原 1/4 合并对照及严格状态重放断言。Broadcast 准备保留该夹具真实的公开 BIGINT build Schema；只有 Shuffle 的不执行 Result 后缀要求常量 INTEGER，公开状态载体拒绝合同无豁免。

剩余组合限制：裸 Shuffle reader 直接进入 Range 的旧配方分类与校验不匹配，`physical_regions.cpp` 的单 source RowLocal 分类与 `typed_execution.cpp` 的 external Range 仅 Source 约束在基线均已存在。`q2-aqe-reachable-broadcast-execute-20261204` 留有该拒绝证据；本轮保留严格校验，未顺带扩展 general/external 配方。本轮经过验证的聚合后 Range 不能证明全部合法混合图均可执行。完整 AQE、所有零 mapper 全局聚合默认值和完整故障矩阵仍未闭合。

普通不同 producer 的 Join 也沿各侧确切 reader.parent、原输出布局及实际 Project/Filter/Sort 链追踪别名，再形成当前 Join 的列来源；同 producer 的两侧继续分配独立输出 ValueId。比较事实只沿已经证明的直接别名传播，不把相同 ExprId 当作同一数据行。一次真实 Q2 曾在 SortMergeJoin 的 `357/358` 与原 Union writer 的 `324/325` 之间被拒绝；修正后跨过该处。后续 Range 降低暴露普通/AQE 两个 reader 视图拥有同一 dependency、却在 Union 消费域内重复描述 map producer 的问题；编译期生产域缓存改用实际 `NativeBatchShuffleDependency` 身份，reader 的区间、原 handle 和 producer 校验保留。不同依赖在同一消费 scope 指向同一 parent 的既有组合仍未认证；不能把 Union 的独立消费域反例外推到该组合。

`LocalKeys` 的 GlobalKeys 绑定目前要求原 local producer 的完整属性身份。native Stage 复用准入在该产物需要改变输出属性时返回既有 `Create` 选择，创建候选自己的 Stage；属性一致的读取及其他角色沿原准入。原缓存、Source Stage outcome、物化和 GlobalKeys producer 检查均保留，未添加别名 producer 见证。`native_nested_distinct_aqe_fallback` 对照源准备关闭/开启、SQL AQE 关闭/开启、正常/空输入；开启准备时检查两个独立三-map Hash writer、实际合并输入和独立 DuckDB 有序结果。该限制拒绝不兼容的复用候选，继续 AQE 准备。先前整图静态回退实验没有纳入最终实现。

本轮末段证据（均为实际报告，不表示全仓通过）：

- source graph、Range、普通 Shuffle Join（`runs/test-runner/q2-aqe-join-provenance-execute-20261204/nightly.html`） 三项通过；这组主要验证兼容性，具体不同 producer＋Alias＋Sort＋SMJ 路径由真实 Q2 覆盖。
- Hash reader 身份及原 Hash 网络重放（`runs/test-runner/q2-aqe-reader-identity-null-roles-execute-20261204/nightly.html`） 通过。真实三个 reader、两个依赖共享同一 upstream，Union 独立消费域恰有两个 map producer；此新增断言是元数据验证，未执行新 Union 的数据路径。
- LocalKeys 复用拒绝、Range 与 source graph（`runs/test-runner/q2-aqe-local-keys-reuse-execute-20261204/nightly.html`） 三项通过。Range 的 Single 复用使用同一个 `share_fixed_scans=true` provider，确保真实 Batch 相同、绑定 ExprId 不同，核对一次 Gather writer、NULL/重复/空输入及完整顺序。
- 普通 reader 拒绝验证（`runs/test-runner/q2-aqe-ordinary-reader-execute-20261204/nightly.html`） 中 `spark_shuffle_stage_reader`/source graph 通过，整体当时因 Range 夹具失败；该 reader 子项实际执行普通 Stage/复用并拒绝外来 source、Stage、Shuffle 及非空 specs，未提交数据 Job。

最终正式 Q2 的逐 SQL 报告（`runs/nightly/20261204t000928z-3690bdde/nightly.html`）确认 2513 行、完整行袋及顺序相等，74 个 Task、无失败重试；初始/默认预算均为 16。此前中间版的拒绝和失败时长均不计收益。以下是带 trace/CPU profiling 的单轮 R0 观察；该包包含最终 LocalKeys 准入增量，所属四个容器清理成功：

| 同口径记录 | 原 Lemo `154730z-ae22bd6c` | 最终新 Lemo `000928z-3690bdde` |
|---|---:|---:|
| Q2 总墙钟（秒） | 10.268 | 7.453 |
| query.compile（含准备，秒） | 6.208 | 7.095 |
| 可见准备 Job 窗口（秒） | 4.202 | 4.556 |
| compile 中窗口外墙钟（秒） | 2.006 | 2.539 |
| 准备 action 数 | 2 | 13 |
| Task 数 | 654 | 74 |

准备窗口按 Master `planning_job_started` 至下一个 action/compile 结束前最后一个非空 Stage 完成事件取值，毫秒精度。窗口外还包含提交、清理、未单独计时的等待及 trace 开销，不能叫作规划 CPU。新 compile 将真实 Exchange 物化提前，和原先两个采样 Job 的工作边界不同；本次只观察到总耗时减少约 27.4%，没有证明规划/框架墙钟下降。`executed_plan` 累计约 0.649 秒、14 批 native region compile 约 0.609 秒、Range complete 约 0.285 秒；阶段存在嵌套，不相加。CPU profile 未用于热点归因。该次独立 EXPLAIN 诊断仍因缺少 preparation Job executor 被拒绝；真实 SQL 与 oracle 通过，不把该诊断缺口写成已修复。准备 action 当前串行消费，保留了与 Spark 异步物化推进不同的调度时序。

历史 Spark 为 3.5.2 的 R1–R3：5.702/5.467/5.521 秒、40 个 Task。构建镜像和 CPU 绑定编号不同已获用户授权复用，仅作历史参考；单轮 Lemo R0 与这些历史轮次不构成稳定、同时段 benchmark。完整 AQE、多组合并、local/skew、零 mapper 全局聚合默认值和完整故障矩阵继续归 `EPIC-AQE`，本轮不闭合父问题。

补充实读固定 [ShuffleExchangeExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的 mapOutputStatisticsFuture、SinglePartition→ConstantPartitioner 及 Shuffle 读取；[AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的 active Session 全局 SUM、SPARK-35239 空输入及 SPARK-44040 空聚合场景。补充核读 [CartesianProductExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala):67–91 的两个实际子 RDD、分区对及条件过滤；[JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala) 的 cross/hint 选择与多重匹配断言。另核固定 QueryStageExec/Exchange 的类型化 Broadcast 委托，HashJoin.scala:61–76 的 stream 分区保留、CoalesceShufflePartitions 的显式分区来源限制及 AQEPropagateEmptyRelation 的运行统计空传播。保留本项目原生批次、物化认证和恢复 owner；未移植 JVM 行对象或全量上游 suite。

补充实读固定 [Exchange.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala) 的 ReusedExchange 输出映射、[SortMergeJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala):110–145/158–166/459 和 [BoundAttribute.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/BoundAttribute.scala):62–87；Join 按当前 child 输出绑定，缺失引用仍拒绝。测试实读 [InnerJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/InnerJoinSuite.scala) 的 SMJ 构造、NULL 和 multiple matches。DAGScheduler:434–446 以实际 shuffle dependency 的 ID 共享 map stage；本项目用当前已认证依赖对象的身份限定同次 lowering 的生产域缓存，不增加跨执行缓存。ASPE:749–776 的不适用候选保留原计划语义是准入适配的参考；本项目额外保留 LocalKeys 的 native producer 约束，未声称移植该原生别名见证。

源码依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler.submitMapStage / handleMapStageSubmitted](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 和 [CoalesceShufflePartitions](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala)。采用 map-stage action 在下游提交前取得统计及完整兼容读取组的机制；保留本项目的选中 Attempt、物化 generation、原生片段和 SQL 执行域围栏，不引入 JVM 运行时。

## PG SQL 的普通 Hash Shuffle 共享

Spark 规划路径默认开启 Exchange 复用，包括启用 AQE 的查询。可用 `--query-exchange-reuse-enabled off` 关闭。已安装的 Broadcast Stage 保留已提交的 Shuffle 读取布局。复用的 Broadcast 以已认证的生产者槽位绑定消费者字段身份。同一实际且已物化的广播输入保留一个物化生产者。AQE 在不变的投影或其他算子下为同一 Shuffle Stage 加入读取视图时，继续使用原 Broadcast，不改变已安装的输入。启用复用时，普通非 skew 的 SortMerge Inner Join 可以共享两侧局部 Sort 下规范化等价的 requirements Hash Exchange。非 skew Inner ShuffledHashJoin 的直接 requirements Hash 输入也可在同一个查询的多个 Inner Join 分支之间复用规范化等价的 Exchange；仍逐位置核对实际输出属性与确定性，不跨查询共享。固定扫描身份来自同一个查询的已校验文件或快照和相同 split 策略，两侧仍保留独立的输出属性和输入端口。Join 键必须沿原位直接列回到实际 Hash 读取位置；来自同一生产者的两侧行在 Join 输出上获得各自的值身份。要求输入属性和类型逐项核对，允许物理 Filter 证明的非空收紧。当 AQE 也开启时，PG 入口沿下文的通用 Shuffle 图认证选择 source AQE；共享输入仍按现有 lowerer witness 复核，不再以总 Stage 数或必须存在共享输入作为准入条件。确定性、规范化等价且各自通过输出位置检查的 Join 输入，也可在同一次计划遍历内跨 Union 分支共享生产者。Union 分支保留独立求值域，lowering 对同一实际 Shuffle dependency 的读取视图复用 map 生产域，各 reader 保留自己的读取区间。PG 的 UNION ALL 自连接聚焦用例已验证两个独立 Join Stage 读取同一 Exchange、source AQE 准入及 DuckDB 行袋一致。

`pg_resident_shared_aqe_recovery` 通过真实 PG Portal 提交同一条 `UNION ALL` SQL。夹具在查询 SQLConf 中关闭初始和自适应广播阈值，使两条 SortMergeJoin 分支保留 Hash Shuffle 输入，并用 Session 扩展调整两个下游 Hash Exchange 的分区数。Coordinator 安装新图后，夹具删除两条新分支共同读取的一个已物化 Shuffle 文件。用例核对 FetchFailed、原共享生产者仅补算缺失 map 一次、两条新分支全部任务选中，以及 PG 与 DuckDB 完整行袋一致。 Master 选中新 map Attempt 并把该物化交给 AQE 观察者后，夹具在同一观察者入口重放旧 Attempt 的失效通知，核对替代物化仍为当前来源，且旧通知未再次传给 source revision driver。首次 FetchFailed 来自真实 Worker 读取，迟到通知由 Master 夹具重放。普通生产入口对这条 SQL 的自发换图未由该夹具验证。

`pg_resident_shared_aqe_rejection` 使用同一条 SQL，在原有候选校验通过后注入一次拒绝。夹具核对拒绝回执、原图全部任务选中、新图零派发、原图零重试，以及 PG 与 DuckDB 完整行袋一致。注入点位于安装前，覆盖候选拒绝后的继续执行。

`pg_resident_shared_aqe_install_abort` 沿用同一条 PG SQL。候选通过准入、Native Job 和 DAG 的安装准备以及物化围栏检查后，在第一次写入前中止一次。Coordinator 将本次安装报告为 `installed=false`，沿当前图继续调度。夹具核查新图零派发、旧图全部任务选中、共享 Shuffle 零补算及与 DuckDB 完整行袋一致。

`pg_resident_shared_aqe_install_cancel` 在同一写入前位置暂停，等 Master 确认接受 PG CancelRequest 后释放暂停点。Coordinator 在写入前沿原取消路径退出。夹具核对 PG 的 SQLSTATE `57014`、查询未返回结果、无新图安装事件、暂停点后无任务派发或重试，以及同一 PG 连接仍可查询。

`pg_resident_shared_aqe_post_install_cancel` 沿用这条 PG SQL，等安装后的两条新 Stage 引用同一已物化 Shuffle 后，暂存实际 Worker 上报的一条新分支任务成功通知。通过 PG 发起取消，观察到 Master 接受后才把这条通知交给 Master。用例检查 PG 返回 `57014` 且没有结果、两台 Worker 的占用和预留归零、迟到任务未被选中、取消后无新派发、共享 Shuffle 无补算。注入控制的是通知送达时机，Worker 在暂存通知前已完成该任务。

`pg_resident_shared_aqe_result_retention` 沿用同一条 PG SQL。新图的 Result Stage 选中多个输出后，夹具移除一个非空分区的 Worker 文件，触发远端 Result 保留失败。用例核对仅该 Result 分区补跑一次、两个分支和共享 Shuffle 不补算、交付清单引用新的 Attempt、Master 成功发布一次及 PG 与 DuckDB 完整行袋一致。

`pg_resident_shared_aqe_result_read_loss` 沿用同一条 PG SQL。Portal 先分批读取第一个已发布分区，夹具再等长破坏下一个已确认的 WebHDFS 归档对象。用例检查后续 Execute 返回 `08006` 且没有重复或额外数据行，故障注入后无新增派发或补算，Master 游标关闭，消费者脱离已提交的结果。此时查询未被释放，归档对象仍在，后续清理由[结果保留规则](result-storage.md)管理。

`pg_resident_shared_aqe_sibling_forward` 和 `pg_resident_shared_aqe_sibling_reverse` 使用同一条 PG SQL。夹具暂存一个新分支的真实 Worker 成功通知，等另一分支在 Master 完成才转发。两种顺序分别检查 Result 的 AQE 准备只能在两个分支的物化齐备后进入、各 Stage 完成一次、两台 Worker 无重复执行，以及与 DuckDB 的完整行袋一致。

`pg_resident_shared_branches_aqe_off` 与 `pg_resident_shared_branches_reuse_off` 使用相同的 PG 双分支 SQL，显式关闭初始自动广播以固定 Shuffle 输入，分别设置 AQE 关闭且 Exchange 复用开启、AQE 开启且 Exchange 复用关闭。用例区分两个 Join 共同读取一个 Hash Shuffle 生产者和各自绑定独立 Shuffle 生产者，检查实际选中物化与 DuckDB 完整行袋，并在 AQE 关闭时核对无自适应修订及原图全部任务。仅关闭复用时，独立 source producer 仍须完整执行；AQE 可以退役并替换初始 Join Stage，不能要求这些旧消费者也执行。

换图后的 Join 沿实际 Shuffle 列位追踪直接引用和别名。引用校验沿用已有绑定规则，允许保守可空性和无关 qualifier 差异，继续核对 ExprId、类型及原输入位置。`UnionExec` 在 RDD 构造时对齐实际执行子节点，并验证子 RDD 身份和输出属性。

<a id="pg-单-hash-source-aqe-入口"></a>
## PG Shuffle 图 source AQE 入口

Spark 规划入口分别冻结 AQE 总开关与 coalesce 开关。生产自动准入沿真实 NativeRDD/物理子节点和 lowering 签发的 Shuffle binding 认证图，不再按终端算子或总 Stage 数选择控制器。每个实际 cut 必须对应唯一生产 Stage，Result 不产生 Exchange，图中不得有表写入。当前沿用普通 Hash（无独立 advisory）及既有 round-robin rebalance cut 的适配；非该范围的 Exchange、尚无共享生产者证明的等价独立 cut 保留普通 Result action。Session/QE、lowering 证明及 Shuffle cut 签发身份损坏仍报错，不作为优化不适用吞掉。合法的原生多阶段算子（例如 Local/Gather/Final）不保证 RDD 输入与物理 child 逐位置相等；不满足该 source AQE profile 的直接对应要求时保留已认证的普通 Result action，不能仅由形状差异判定身份损坏。

通过准入后使用已有 source controller、AQEOptimizer、Planner 和重规划 driver。CoalesceShufflePartitions 按 Spark 的兼容读取组选择 partition specs；动态 Join 等规则仍按本次 SQLConf 和各自资格运行。每个候选继续经过 native lowering、当前物化和未启动前沿校验及安装回执，不因图准入扩大而放宽候选的具体执行能力。不支持的候选保留原图；这不表示任意广播、skew、DPP 或混合图已经可执行。

候选缺少完整 Hash grouping/bucket 证明时，类型化校验仍拒绝该候选；source replan 仅捕获具名的 `NativePartitionProofUnavailable` 并保留最后已验证的计算。矛盾的桶数、外来身份、Schema 或绑定错误继续报错。换图后中间 coalesce 对照已认证 NativeJob 的实际 Stage/输出端口父边，不把 Broadcast 或历史域误当成未绑定 Hash Stage；候选不得改变这些父边。

多分区、使用直接键的 Inner Broadcast Hash Join 可通过原有 computed input 路径进入 Sort Merge Join 或单键 Inner Shuffled Hash Join。分区键须能沿 Project、Filter 和局部 Sort 回溯至实际 probe 输出，沿用原有同查询、输出属性、完整有序 Hash 元组、分区数及原生 Hash 合同校验。原生执行图逐层保留 probe 属性，未从等价的 build 列推断分桶。仅有 build 侧等值展开、缺少完整分桶键、对侧计算不适用或不支持的广播形态仍按 `UnsupportedNativePreparation` 拒绝；身份或依赖损坏仍报错。固定 Spark 的 [BroadcastHashJoinExec.outputPartitioning](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) 可保留或展开 probe 分区属性，[ShuffledHashJoinExec.doExecute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) 按实际 RDD 分区配对；这不替代 Lemo 对 computed cutoff、列位和原生 Hash 域的额外证明。`native_join_rdd` 覆盖 probe 复用和 build 扩展的反例；`native_sort_merge_join_rdd_execution` 覆盖相同键、变化键与空输入的双 Worker 执行和重复行核对。

已安装 Broadcast 的多个 source Stage 提交共享同一 outcome/runtime，分别登记并接收就绪事件，不重复执行生产者。嵌套 Broadcast 的 child 替换仅允许已登记的精确 Exchange 或其已认证视图被真实 QueryStage 包装。保留携带这些 child 的 Exchange 视图并向原 runtime 登记精确身份，使已完成 Stage 在当前计划可见并可替换对应逻辑子树；不得丢掉包装而触发重复重规划。保守 Result 回退替换子 Stage 时也使用同一个受控 Broadcast 重建入口，不能由通用树变换创建未登记副本。已冻结 writer 未接纳新 Task 域时，后来新增的 Local/Coalesced Read 仍保留原读法。视图不按 canonical 名称匹配，不新增生产者或物化权威。跨规划回调只保留字节数和行数，在当前回调重建 Statistics，避免保留包含 frame 局部 AttributeMap 的对象。依据为固定 Spark `QueryStageExec.newReuseInstance` 共享结果/错误及 `AdaptiveSparkPlanExec` 为每个新 Stage 登记完成事件；Lemo 继续使用本机 runtime、物化信号和已有原生输出权威，未运行上游测试。

换图保留 historical Broadcast 时仍要求当前选中的 build 物化。仅修改读取区间的修订保持历史成员和完整 Stage 定义不变，不要求再次把无关 Broadcast 物化放进该读修订的 source 证据列表。保守 Result 重建进入真实 Shuffle/Broadcast Stage 的子树寻找已认证 Shuffle cut，不以 QueryStage 叶节点遍历遗漏其物化祖先。

原生 Window 在建立 RDD 时以实际输入区域对齐 source child，并保留输出属性与 RDD 身份校验。keyed consumer 的显式 selected cutoff 来自实际 RDD task inputs，输入布局属于该读取 RDD，不能复用其上游 writer 的布局。`AQEShuffleReadExec` 与固定 Spark 的 `AQEShuffleReadExec.shuffleRDD/doExecute` 一样，直接消费实际 Stage runtime 的 RDD，不使用普通算子 backend。整树 backend 绑定跳过该读取视图自身，继续校验其实际子计划；真实算子执行后禁止改变 backend 的围栏不变，不从 Session 另选 backend 注入已经执行的读取视图。

native batch preparation 的通用 `adaptive_execution` wrapper 仍关闭；本入口复用现有真实 QueryExecution/RDD 上的专用 Result action，不增加第二条执行链。无 Shuffle、AQE 关闭或资格不满足时保留普通执行。已选择 fixed terminal plan 的请求沿实际准备及降低的 RDD 执行，不为探测 source Hash AQE 再执行 QueryExecution 的原始 Range 计划。coalesce 子开关关闭不关闭整个 AQE controller，其他规则仍由自己的配置决定。

自动准入的两层 Hash 聚合对照复用 `source_chained_application_entry`，检查启用、入口关闭、AQE 关闭、coalesce 关闭和运行侧 AQE 关闭，以及独立 DuckDB 完整行袋。2026-12-16 本 checkout 的 `runs/test-runner/20261216T090337Z-1ea2c116/report.html` 记录 source drivers、source graph、两项 graph loss、动态 Inner/Right Join 和投影 skew 共 7 项 IT，以及文档和模块边界检查通过。探针反例区分等价独立 cut 的能力不适用与损坏 lowering proof 的错误。

正式 PG 入口 `pg_resident_direct_join_aqe`、`pg_resident_shared_aqe_rejection`、`pg_resident_shared_branches_aqe_off`、`pg_resident_shared_aqe_recovery` 在 `runs/test-runner/20261216T090815Z-5a99c808/report.html` 全部通过，覆盖双输入读取合并、共享图拒绝后继续、关闭开关及 FetchFailed。首次 PG 尝试因夹具使用已退役前端参数而未进入查询，报告 `20261216T090654Z-20f560d6` 保留；同报告的 application bridge 命令 UT 通过。前端夹具现使用正式参数名；application 的编译期 bridge 默认值使用 CMake 已定义的宏，运行时环境变量不变。C++/PG 准备通过记录为 `runs/dev-prepare/75eaaea8abb1-prepare-only/report.html`。

本次重新核对固定 Spark 的 CoalesceShufflePartitions 分组、AdaptiveSparkPlanExec 重规划/成本采用、DynamicJoinSelection 和 OptimizeSkewedJoin，以及 AdaptiveQueryExecSuite 的多 Join、空分区广播拒绝和 skew 断言；未运行上游测试。采用已有规则和 controller，不新增规则或执行阶段。Lemo 保留实际 native cut、选中 Attempt/generation、未启动前沿和安装回执围栏；这些本机聚焦结果不证明完整 Spark AQE、全部图形状、物理多机或性能收益。

单输入中间融合聚合沿用 Spark 4.0.1 `newQueryStage` 对 Exchange child 运行 coalesce 的机制，选择策略与 partition specs 不变。native 适配允许已校验的封闭线性 format 2/3 聚合区域：一个直接消费当前物化的 grouped HashAggregate Final，上方接确定性的 Project/Filter 与 grouped Partial。区域不得共享、多输入、多输出、携带独立计算域或全局/有序边界；source driver 重新核对实际 PP 的阶段、函数确定性与非 distinct/非顺序依赖资格。布局证明不解码或合并聚合状态，计算继续由 DuckDB 执行。

中间读取合并保留原输出 Hash Exchange 的键与桶数，仅缩减生产 Task 域，并沿既有安装流程重绑唯一完整 map 消费者。物化 Attempt/generation、未启动前沿和候选拒绝不变；额外消费者及不满足证明的融合区域继续保守跳过；中间双输入 Join 的独立范围见下段。普通 PG 多层聚合用例要求中间及末端均实际缩减，不再只证明末端合并。布局 UT 拒绝共享/外部输入混入/多输出/独立计算域及全局或有序计算；实际语义由 PG 与独立 DuckDB 全行袋对照。

中间双输入 ShuffledHashJoin 复用 Spark 的同组 coalesce 选择。两侧必须是完整 requirements Hash 读取，实际 reducer 数与共同连续区间一致，并逐侧核对选中 Attempt/generation；可以是两个独立生产者，也可以是同一实际 Exchange 的两个读取位置。混合 skew/local read、表写入或未证明的域保守跳过。支持现有直接 HashJoin 片段，及其后接确定性 Project/Filter、非 distinct 且非顺序依赖 grouped Partial 的封闭线性区域。不会增加 Join 策略或改变原输出 Hash Exchange 的键、桶数和 Schema。

读取合同保留两个输入端口，物化证据按实际 producer 去重。同一 producer 的两侧必须绑定同一个选中集合与 generation，Coordinator 只接收一份当前物化围栏；不会为复用读取创建第二个输出权威。安装登记记录同一消费者的完整输入 Exchange 及其出现次数。恢复逐位置匹配已认证 Exchange、拒绝缺失/多余/外来输入，并重放同一已安装区间；任何一侧补算不授权重新选择区间或撤销另一侧当前物化。下游仍沿原完整 map 域修复路径消费缩减后的生产者。`pg_resident_join_aggregate_loss_first/second` 通过真实 PG、双 Worker 和原 source driver，在安装后分别移除两侧某个已选非空 Shuffle 文件；核对 FetchFailed、仅丢失的上游 map 补算一次、中间 Task 最终选中及完整 DuckDB 行袋。旧 Attempt 失效通知由测试夹具在替代物化发布后重放，确认不撤销新物化。故障夹具不注入重规划规则；正常 `join_aggregate_on` 独立使用普通生产 master。

共享自连接的 `pg_resident_join_aggregate_reuse_on/off/aqe_off/coalesce_off` 分别验收复用开启、仅关闭复用、关闭 AQE 和仅关闭 coalesce；`reuse_terminal_on` 覆盖直接 Join Result。两侧相同投影及谓词仍保留独立输出值身份，非空场景核对实际 producer/Exchange 数与读取端口，结果多重集对照独立 DuckDB。`reuse_loss_first` 在联合合并安装后删除两个端口共用的已选块，检查只有一个上游 map 重试、两个读取位置恢复、中间 Task 选中与旧通知围栏，并拒绝同一 producer 的两份不同 generation 证据。多个独立中间消费者可以分别登记同一输入 Exchange 的 coalesced read。读取认证使用实际消费者 Stage；恢复按各消费者已安装区间及输入出现次数重放。下游完整 map 域修复沿统一 Task 域重放，按受影响 Exchange 更新各消费者的 mapper 域，不授予下游新的 coalesce 权限。共享图故障夹具使用允许合并的按列 repartition，断言两个消费者均已安装 coalesce、一个共享上游 map 补算及完整结果袋。不同区间专项通过现有 stage optimizer 测试扩展给同一共享输入的两个消费者分别提供 `[0,4]` 与 `[0,2,4]` 完整区间，实际桶字节来自当前 MapStats；这是 native 适配与恢复合同验收，不代表默认大小策略会在相同统计下选择不同区间。安装后核对本消费者读取可接纳、另一布局及外来消费者身份均拒绝；真实块丢失恢复后核对两个原区间、一次上游 map 补算及独立结果多重集。一个兄弟分支已完成后发生共享输入丢失时，沿既有共享 generation 恢复合同失效下游并重建分支，不保留旧分支输出。读取认证搜索会进入已登记 Shuffle Stage 的历史 child，并使用该 Stage 的消费者身份；恢复变换仍保留健康 Stage 的原有边界，不能把 AQE read 重建到裸 Exchange 上。故障断言要求丢失的共享 map 仅补算一次、已完成兄弟分支重建一次且仅替代 Attempt 当前选中，完整结果袋不变。Spark 依据为固定提交的 ReuseExchangeAndSubquery、QueryStageExec.newReuseInstance、CoalesceShufflePartitions 及 AdaptiveQueryExecSuite 的 Exchange reuse 用例；保留 native Project/Alias 与实际 RDD/cut 证明，不迁入 JVM 的 ReusedExchange 执行方式，未运行上游套件。

普通连续 reducer coalesce 的 native 交接统一使用 `ExecutionPlanSnapshot::shuffle_read_analysis` 与 `replay_source_shuffle_read_boundaries`。Spark 规则根据实际 MapStats、目标大小与运行容量产生区间，adapter 认证实际 Stage/runtime/reader 和选中 generation，再逐读取组匹配这些区间；协同输入必须有相同边界，独立组分别重放。重放保留计算及输出 Exchange 的原桶坐标，同时沿已有 Task 域修订更新所有受影响下游的完整 map 读取，不要求只有一个下游或一个读取组。安装及恢复仍沿原 Coordinator、Registry 和 OutputTracker；Registry 按消费 Stage 的各组保存并恢复已安装区间。没有增加规则、Stage、wire 字段或输出选择权威。

固定上游依据为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads`、`ShufflePartitionsUtil.coalescePartitionsWithoutSkew` 和 `ShuffledRowRDD.getPartitions/compute`，以及 `AdaptiveQueryExecSuite` 的 SPARK-34980 Union 独立合并、SPARK-34899 无缩减保留原计划和 SPARK-42101 混合非 Shuffle 分支断言。采用按兼容组统一选择区间、逐读取节点消费原 Shuffle 的机制；Lemo 将读取安排重放为固定 native Task，并继续使用原有物化围栏。上游测试仅阅读，未执行。

此入口仍只接纳经过 native 计算/完整读取域认证的连续完整 reducer 合并，local/skew 使用既有独立路径；部分 map 读取不能因 map 数变化被当作完整域改写。普通读取编译保存实际 RDD 消费路径及 lowering 发出的 Stage/Task/输入端口/read_group 证明；source graph 安装后按已认证的 prefix 重映射这些坐标。coalesce 按原物理计算中的消费路径匹配读取组，同一个实际 Exchange 在一个消费者内可有不同完整区间；协同端口仍要求同一读取组边界一致。没有实际位置证明时只允许不存在冲突的既有 cut 匹配，冲突或不完整证明保守保留原计划。Registry 将各位置的已安装区间与原消费 Stage 一起保存，恢复按位置及 Exchange 重建读取；不能用另一个位置的合法区间替代当前读取。这些边界不通过算子名称或 SQL 文本放行。

`native_aqe_read_occurrences`、`native_aqe_read_occurrences_loss`、`native_aqe_read_occurrences_coalesce_off` 和 `native_aqe_read_occurrences_missing_proof` 分别验收正常安装、文件丢失、关闭 coalesce 和缺少位置证明的回退。两个 Union 分支在同一消费 Stage 内执行 Join，每支的协同端口保持相同边界，两个分支读取同一个实际四桶 Hash cut。测试 Stage optimizer 为两个分支分别指定 `[0,4]` 与 `[0,2,4]`，字节取自实际 MapStats；这只认证 native 位置绑定，不声称默认大小策略会对相同输入自发选出不同区间。专项检查三个读取 Task、位置/布局错配拒绝、关闭 coalesce 的原域，以及安装后删除实际共享块时仅补算一个 map、恢复各自区间和独立 DuckDB 结果袋。


native 初始准备与 lowering 共享同一配置快照。`NativeReadSession` 构造时将显式 SQLConf 的 Project/Sort 清理、Hash→Sort 聚合、Limit/Offset 顺序及分区要求解析到 query-owned native profile；未显式指定的项保留已有 native 配置。普通准备和 AQE 的准备规则使用同一解析结果，不在后一个阶段覆盖为另一套默认值。用户 repartition 的保留还受 Spark 的 requiredDistribution 保护，native 显式关闭 optimize-out 时继续保留。

`QueryExecution::executed_plan` 在 AQE 开启时，先完成普通 native 准备，再调用共享的 `prepare_initial_physical_plan` 执行 post-planner 扩展、键物化、AQE 初始准备及 native Window 适配，最后才展开 RDD、lowering 和签发 Exchange 身份。native 复用的 Project/Alias 冗余视图也在此边界前完成清理。带 Registry 的 source controller 直接使用其已签发输入，不再次运行初始树变换；运行时 QueryStage 优化和重规划继续执行原准备规则。未登记来源的 prepared action 保留原准备入口。Registry 仍只接受 lowering 原对象及自行登记的派生对象，计划相等不能签发运行身份。

依据为固定 Spark 4.0.1 的 `QueryExecution.lazyExecutedPlan/lazyToRdd`、`AdaptiveSparkPlanExec.initialPlan/queryStagePreparationRules`、`AQEUtils.getRequiredDistribution` 与 `RemoveRedundantProjects`。实读 `RemoveRedundantProjectsSuite` 的启停对照及 `AdaptiveQueryExecSuite` 的初始/最终计划、独立 AQE 关闭结果对照；上游套件未运行。采用初始物理准备先于实际执行展开的顺序，保留 native Project/Alias、文件 Shuffle 和非阻塞 Result action，不迁入 JVM 节点执行，也不改变物化失败、取消及选中输出权威。

`native_aqe_initial_preparation_profile_off/conf_off/conf_on` 核对 native 默认与显式 SQLConf 的解析结果；`native_aqe_initial_preparation_extension/post_planner` 的测试规则复制实际物理对象并保留共享边，核对扩展在 lowering 前执行一次、完整结果及重复 Result action 不重跑初始准备。场景继续使用普通按列 repartition 的共享输入，独立 DuckDB `2*count(*)` 行袋覆盖重复与 NULL。外来 Exchange 副本拒绝由原 source driver 反例覆盖。具名用例及断言已接入，运行结果以实际报告为准。

`native_aqe_repartition_shared`、`native_aqe_repartition_shared_loss`、`native_aqe_repartition_shared_coalesce_off` 和 `native_aqe_repartition_shared_reuse_off` 使用普通按列 repartition 的两个 Union 引用，不注入 Join 或 AQE 读取区间。场景以独立 DuckDB 行袋核对重复与 NULL，检查实际共享/独立生产域、source 控制器完成、默认 coalesce 的 Task 缩减及开关；丢块场景在共享中间消费者派发前删除已选块，核对只补算该 map 一次。具名用例与断言已接入，运行结果以实际报告为准。

普通 PG 的 `pg_resident_cross_join_reuse_on/off/coalesce_off` 使用两个 UNION ALL 分支，各自执行等值 SHJ、按两侧 amount 分组，再按左侧 amount 求和。两侧都保留所需输出列，一支使用完整右输入，另一支过滤右侧 amount；共享左输入必须实际对应同一 producer/Exchange。固定数据包含重复文件 occurrence、NULL 和分布均衡的 BIGINT，初始六桶。默认 source coalesce 规则接收实际 MapStats 和调度容量，不注入规则或分区规格；开启时核对两个中间消费者分别选中一和两个 Task，并核对实际安装事件。关闭 reuse 时输入域独立；关闭 coalesce 时不缩减 Task。过程事件以普通 Observe 采集，定期保留 revision 事件，避免最终结果阶段的有限日志尾部覆盖早期安装证据；完整结果多重集独立对照 DuckDB。`pg_resident_cross_join_direct_reuse_on/off/coalesce_off` 省去外层聚合，直接把两个 Join 分支的分组结果汇入 UNION ALL，额外核对 Result 的多个独立读取组也减少任务。两个形态共用下述读取组交接，不以 SQL 形态选择安装路径。

绑定新的重规划后缀时，持有实际 `read_source` 的 native ShuffleQueryStage 是固定执行边界：沿原 runtime 返回已签发读取，不重新绑定该 Stage 或其历史计划的 backend。普通未绑定 native 来源的 Stage 和算子继续使用原绑定校验，真实后缀的冲突及已执行节点重绑定仍拒绝。相关 Stage UT 在执行后核对来源 identity 不变、历史 backend 不被替换；PG reuse 关闭但 AQE 开启的对照覆盖独立输入在重规划中的实际交接。

普通 PG SQL 的多层覆盖使用 `pg_resident_multi_hash_on/off/coalesce_off` 与 `pg_resident_join_aggregate_on/off/coalesce_off` 六个独立 E2E 入口。前者是按 user_id 计数再按计数分组；后者为显式 Shuffle 策略下的等值 Join，再按不同于连接键的 amount 分组。使用正式 master、PG Portal 与双注册 Worker，不注入规划扩展或候选。每个入口包含 normal/nulls/empty 三条 SQL，固定来源含重复文件 occurrence、重复行和 NULL，完整行袋由独立 DuckDB 查询对照。

非空输入认证初始图至少两个实际 Shuffle cut；开启时要求真实 source 安装事件、Task 缩减及对应实际选中 Task 数，关闭总开关时保留原任务身份且无修订；仅关闭 coalesce 时非空输入不得合并读取或缩减任务数，允许保留 reducer 数量的其他合法重规划。空输入继续核对完整空结果；coalesce 子开关关闭时允许其他合法空传播，不把其当成整个 AQE 关闭。每次查询在 live Portal 内采集执行图、选中任务与安装事件，证据保存为夹具的 `composition-aqe.json`。只支持这些已登记查询形状的证据，不据此外推任意聚合/Join 组合或性能收益。

`adaptive_source_revision` 仅在原 Coordinator 已安装 source 候选并完成回执后记录，包含 `stage_id/tasks_before/tasks_after`；日志不成为安装或恢复权威。具名 PG 场景 `spark-aqe`、`spark-aqe-off`、`spark-aqe-coalesce-off` 核对真实 Portal、三份固定文件 occurrence、COUNT 及 BIGINT 输入 SUM/MIN/MAX 的单独与混合聚合、全 NULL 分组、空输入、重复值完整行袋、选中 Task 域和 source 安装事件；运行证据须以实际报告为准。下文较早切片中的默认关闭及未验证结论仅对应各自快照。

PG LP 转换后的 Aggregate 与结果槽使用 DuckDB 实际绑定的返回类型，PG 临时聚合返回描述不决定内部计算类型。整数 SUM 保持 `HUGEINT` 计算与状态；派生输入与其字段引用继承子 LP 的真实类型，仅在最外层公开结果投影复用已有 `HUGEINT` → 有界 `NUMERIC` / `DECIMAL(38,0)` 导出桥，其他公共类型不一致仍拒绝。该桥不代表完整 HUGEINT 公共输出域已支持；HUGEINT 集合分支尚未接入原生公共类型绑定，保持明确拒绝。Cast 若被优化器合入 Aggregate 结果表达式，其校验通过真实类型探针重绑定，并递归验证原聚合；不把未提取的 AggregateExpression 交给局部标量编译器。PG 场景同时核对 NUMERIC/BIGINT 返回 OID。

## 来源、结构与当前实现

| 固定源码 / 类 | 当前C++ / 合同 |
|---|---|
| `QueryStageExec.scala:47–157` / QueryStageExec | [接口](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp)、[实现](../../modules/query/execution/src/adaptive/query_stage_exec.cpp)为真实抽象LeafExecNode：保留query stage id、non-child plan、名字、物化future、独立Outcome/Stage Publication与运行统计。SparkPlan.id保留动态覆盖，以免经基类读取时错用一般physical plan id |
| 同文件166–185 / ExchangeQueryStageExec | 同一模块真实抽象基类：cancel委托、冻结的pre-optimization canonical plan和new_reuse_instance接口；没有伪造具体Shuffle/Broadcast作业提交 |
| `LogicalPlan.scala:236–258` / logical.LogicalQueryStage | [Catalyst抽象节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_query_stage.hpp)：logical_plan、physical_plan、is_materialized/is_direct_stage，保留LOGICAL_QUERY_STAGE pattern；不依赖execution |
| `LogicalQueryStage.scala:38–85` / execution.adaptive.LogicalQueryStage | [接口](../../modules/query/execution/include/lemo/execution/adaptive/logical_query_stage.hpp)、[实现](../../modules/query/execution/src/adaptive/logical_query_stage.cpp)为正式LP叶：持有原LP及PP、复用物理运行统计、全局聚合空输入修正、maxRows及materialized/direct判定；Repartition额外保留REPARTITION_OPERATION pattern |
| 源`QueryPlan[_]`存在类型 | [QueryPlanNode](../../modules/query/catalyst/include/lemo/catalyst/plans/query_plan.hpp)是同一个QueryPlan对象的C++类型视图，as_tree_node返回其原对象；不是第二套树、转换副本或执行器。所有LP/PP继续使用同一QueryPlan模板，Catalyst不反向包含SparkPlan |

隔离迁移中的materialize只委托do_materialize，返回有效的owner-local `MaterializationFuture`，不加once flag，也不自行写Stage完成事实。具体Exchange拥有原提交/取消机制；源AdaptiveSparkPlanExec.scala的future回调先投事件，再由事件消费者发布。当前受限Shuffle适配沿既有DAG完成回调在同owner结算Outcome、再经Completion发布独立Publication，不另起map作业；完整Spark事件循环仍未移植。接口及外部等待边界见[物化Future](#planning-materialization-future-proposal)。

结果存在与payload为null严格区分：pending表示Outcome尚未完成，typed null仍为成功值；Stage是否materialized只读Publication，不能从Future ready推断。受管Outcome/Publication持封闭native结果或真实Member失败记录；native promise仅持void唤醒信号，不存any结果或exception_ptr。只读结果快照共享同一不可变native backing，不拷贝payload；所有GC访问由单owner串行执行，不再将GC字段声明为原子引用。

reuse共享同一个Outcome和Publication，并保实际ReusedExchange输出映射；普通clone沿原构造语义复用原提交Outcome、重建fresh Publication，不复制完成事实。具体Shuffle及原测试已接入隔离源码，尚待本次运行验证。Broadcast、Result、TableCache具体Stage和完整生产AQE reuse仍未接入，抽象夹具不能替代验收。

输出、分区/排序、supportsRowBased/supportsColumnar与三类执行入口委托内部plan；cleanup先处理plan再调用原SparkPlan清理。没有在普通遍历中展开内部plan，也不因Stage边界增加DuckDB导入、导出或物化。collect/take/tail/iterator及源专用generateTreeString展示仍待其原模块接入，不用inner_children将内部plan伪装成可遍历孩子。

## 统计与LP交接

- QueryStage.compute_stats未物化时返回None且不访问runtimeStatistics；已物化后将负字节/负行数裁到0，保留attributeStats并设is_runtime=true。没有从future是否ready猜测已物化，也不以has_failed代替结果是否存在。
- LogicalQueryStage按普通PP树collectFirst：先遇到全局BaseAggregate（grouping为空）时，在其内部找首个QueryStage；该阶段0行修正成1行。C++覆盖Hash与Sort两种BaseAggregate模板组合。分组聚合不修正；未知rowCount仍未知。源明确承认阶段上还有其它物理算子时估算不完全准确，本实现保留该机制。
- collectFirst匹配到未物化stage就停止，不继续寻找后续兄弟的统计；没有可用运行统计则回退原logical_plan.stats。is_materialized则是任一普通树内可见QueryStage已物化，两者不能混为同一条件。is_direct_stage只判断物理根本身是不是QueryStage。
- max_rows读取既有LP stats缓存，rowCount超过Long.MaxValue时裁到该上限。StatisticsOptions是查询快照适配，用于原LP统计回退。阶段完成事实变化不自动改写LP缓存；AQE owner必须依源逻辑替换/既有invalidate_stats_cache合同刷新，不能在Completion发布时另造统计失效权威。

<a id="logical-query-stage-source-contract"></a>
### LogicalQueryStage 抽象与双字段叶合同

本次逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 LogicalPlan.scala:236–258、LogicalQueryStage.scala:38–85 全节点及 TreeNode.argString/clone、AnalysisHelper.clone，核读 LogicalQueryStageStrategy 返回实际 physicalPlan 和 QueryStageExec.computeStats 的消费前提；九个相关源码/测试文件与固定清单 SHA256 一致。[Catalyst 抽象](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_query_stage.hpp)已有 LeafNode、LOGICAL_QUERY_STAGE 和四个纯虚访问合同，本次保留，无 Catalyst→execution 反向依赖。physical_plan 是同一 QueryPlanNode 的存在类型视图，非复制计划或新执行引擎。

[具体节点](../../modules/query/execution/include/lemo/execution/adaptive/logical_query_stage.hpp)保 logicalPlan/physicalPlan 两个 Product 字段，均为 traced non-child Member；普通 children/expressions 为空，不将保留 LP 或 PP 纳入普通树遍历/表达式改写。output 普通方法委托原 LP，isStreaming 和 outputOrdering 按源在构造时冻结；本项仅检查 batch，不开放 streaming。RepartitionOperation 原根保第二个 pattern；非该角色不凭 shuffle 形状推断。原生 StatisticsOptions 是既有统计上下文适配，不进入 Product equality/hash。

保留上节已有首匹配/全局聚合修正/回退/缓存/物化/直接 Stage 元数据机制，不重写 AQE 算法或发布权威。maxRows 补源 BigInt.min(Long.MaxValue).toLong 的低 64 位转换；运行 Stage 已将负数裁零，但没有该限制的原 LP 回退值低于 Long.MinValue 时也不能用 boost 饱和窄化代替源转换。普通 clone/make_copy 重建当前节点、共享两个隐藏原对象，两者保 origin/tags；只有 AnalysisHelper.clone 另保 analyzed，make_copy 重建的 analyzed 为 false。不克隆保留 Stage 的 transient Publication，也不把 analyzed 标记递归到隐藏 LP。补原短诊断遗漏：TreeNode.argString 对没有普通/inner children 的该叶依 Product 顺序分别显示 LP 和 PP 的 simpleString，即使 maxFields=0 也不按两字段本身截断；原完整 code/JSON 已保两字段，继续沿 native 子节点诊断格式，不承诺 JVM 字节互通。

已登记的断言覆盖抽象角色、双字段短/完整诊断、普通叶遍历/表达式域、clone 身份/相等/hash/tag/analyzed、已分析 make_copy 重置标记且保隐藏对象/tag、非法 null/child、无 Stage 的物化 false、输出和排序快照及不触发执行；metadata-only LP 夹具另覆盖普通负数、Long.MinValue、下溢及负模数的低 64 位转换。既有 logical_stats 断言覆盖 first pending Stage 不读后续统计、全局 Sort/Hash 聚合空输入、grouped 不修正、任一 Stage 物化、未知/超上限 rowCount、Repartition pattern 及回链门禁。实读 TreeNodeSuite collectFirst/leaf clone 原始断言、AdaptiveQueryExecSuite SPARK-35888 非负运行统计场景；在固定的 1278 个上游测试文件中未找到直接引用 LogicalQueryStage 的独立单测，不能将这些一般/端到端断言称为节点完整认证。

普通 native Analyzer/Optimizer Before/After 现在按 Catalyst LogicalQueryStage 实际角色明确抛缺 qualified AQE replanning/physical-plan lifecycle scope；原节点与 clone 同拒绝。该入口此前只报未知 family，本项精确化边界，不开放任意 retained PP。现有 LogicalQueryStageStrategy、ASPE.reOptimize 的专用 AQEOptimizer 和精确对象回链 scope 保留；本项不增加 PP、controller、Stage/Task、公开协议、运行依赖或恢复职责。

实现与断言源码已补。独立上下文对固定 23 路径作共享 checkout 只读静态审查，初轮指出 clone/make_copy 的 analyzed 文案混写，已按上述源差异修正并补断言；定向复审无剩余可操作问题，前后 scoped diff 哈希一致，只有审查状态文档随后更新。未作源码或机器隔离。按用户要求未编译、未运行测试/模块或文档检查器；只有源码对照与 diff 空白检查。负回退统计低 64 位转换、GC/ABI、真实回链/重规划/统计失效和当前集成运行仍未验证，不增加既有历史通过数量。

<a id="native-rdd-read-coalesce"></a>
## NativeRDD 的首个受限 AQE read-policy 交接

当前兼容实现已接入正式源码，产品构建及限定运行通过，最终fixture/文档delta独立复审完成。本批前NativeRDD→EP入口不填stage.shuffle_reads且query.adaptive为空；即使NetworkOptions默认AQE/coalesce开启，Coordinator也找不到可适配read group。这是尚未接线，未确认当前会改变显式REPARTITION_BY_NUM的分区数；不能把旧全PP入口的完整分析无条件复制到新链。

首域为终端普通FinalAggregate→实际ENSURE_REQUIREMENTS Hash Shuffle（现native结果支持域为grouped COUNT）。从真实NativeShuffledPlanningRDD.region读取ShuffleExchangeExec的Origin，并绑定本次编译唯一ExchangeId；只在一个stage的完整analyze_physical_shuffle_reads结果全部命中该实际资格时登记groups，否则整stage静态，不能登记eligible子集。显式REPARTITION_BY_NUM、未知映射、混合或其它未资格域不启用。lower已进入SQLExecutionRDD捕获的真实SQLConf scope，在此沿原typed registry冻结adaptive/coalesce、final-stage优化开关、advisory/min/parallelismFirst；不在SessionOptions再造配置权威。实际Exchange自带advisory也须消费或拒绝该候选，不能被query默认覆盖。

沿CompiledQuery.adaptive→QueryExecutionDefinition.adaptive交付不可变pure-value policy，master不依赖Spark类。参数/许可read domains与opaque ExecutionPlanValidation绑定；定义匹配由proof所属plan模块直接核原header、唯一stage集合和完整stage定义，不通过缓存命中计数或重复序列化推测身份。groups改变后先用原验证入口重建有效proof，再冻结policy；初始接纳核定义一次，合法revision/FetchFailed不拿旧task vector冒充当前有效性。Network/AQE rule/SQLConf任一关闭均为禁止条件，不能互相重新开启；旧DuckDB路径无此新policy时保持原机制。

原Coordinator继续唯一prepare_revision→Worker admission→commit_revision→DAG/OutputTracker安装，selected/generation/失效仍归原owner。首read-policy批只接已有连续coalesce算法的真实候选入口，未创建第二控制器、QueryStage future、LP重规划或新wire；候选不合格/拒绝时保持合法静态计划。后继真实completed→ShuffleQueryStage stats消费已接入并通过限定验证，见[observer合同](#native-shuffle-query-stage-observer)；首read-policy运行证据不认证该后继实现。LogicalQueryStage回链及规划图寿命仍受下一节全图验收门槛约束。

实际核读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的SQLConf.scala:745–841/5909/5918、CoalesceShufflePartitions.scala:30–154、ShufflePartitionsUtil目标公式、ShuffleExchangeExec Origin约束，以及AdaptiveSparkPlanExec/QueryStageExec的物化/失败/取消段。production minimum可大于advisory，保源target=max(minimum,min(advisory,ceil(total/minPartitions)))，不误套testing-only夹取。旧 minPartitionNum 配置及集成层专项拒绝已移除，当前策略沿 parallelismFirst/defaultParallelism 与大小配置。未运行JVM suites。拟验证eligible on减少reducers而全袋不变，Network/规则/各SQLConf off、显式分区数/不合格域静态、重复执行及旧admission/selected/generation保护；首批实现/运行证据与未覆盖范围见本节下方。

主线程另将Coordinator改为保活immutable policy owner后借只读指针，避免复制整permission域；Final之上的P/F若有非确定表达式则保守不登记资格。query coalesce的size策略采用捕获SQLConf，Network全局及rule bool为禁止上界；旧DuckDB size策略不变，不把两者混作同一配置权威。

[新网络测试](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)已注册并运行8场景+首次EP重放共9执行/54selected：eligible on与parallelismFirst分支、Network AQE/rule off、SQLConf adaptive/coalesce/final-stage off、显式REPARTITION_BY_NUM。上述8场景及首次重放共9执行/54selected已实际通过，正常on与parallelismFirst场景3map+1reducer，关闭/显式数保3+4；核完整NULL/重复袋、owners释放和重放原制品不变。原静态聚合suite仅显式adaptive=false，保12场景+重放13执行/64selected；不删原COUNTSTAR-only组合。SQLConf、read-policy/opaque proof匹配及foreign/duplicate/missing/header/payload/shared-read单元反例均已运行通过。

产品源码未因此改变；未变15项执行按首轮范围复用，不声称首轮或最终整仓一次全绿。75a9c65c完整21文件独立固定快照审查未发现可操作问题（未自行运行测试），6ba3b622完整3文件delta独立复审未发现可操作问题，已只读核对实际report终态（未自行运行测试）。

保留证据缺口：新policy路径未直接故障注入Worker admission拒绝、安装异常或FetchFailed，相关既有检查不扩成新路径的实证。两种parallelismFirst在小数据均为1 reducer，不直接证明数值效果差异；minimum>advisory、per-Exchange advisory静态未在本网络矩阵覆盖；已退出的 minPartitionNum 不再是待补能力。字节按本项目实际存储/传输口径，不声称与Spark UnsafeRow逐值相等；后继QueryStage完成/statistics adapter已接入并通过限定验证，真正LP重规划仍未接。

<a id="native-shuffle-query-stage-observer"></a>
## 原生 ShuffleQueryStage 完成与数值消费

**受管observer已接入，并通过本次限定生产交接验证。** 上述正式报告仅选择native_read_planning与原native_aqe_rdd_execution，两个目标构建及两个IT通过；不能据此宣布全部Future/Stage单元或全图回归通过。真实AQE保留原袋/NULL/重复、重放、collection后observer复建与统计、selected失效恢复、取消、close及末根操作。下面的旧observer报告仍归各自旧制品，不用于替代当前报告。资格继续限于终端grouped Final/actual ENSURE_REQUIREMENTS Hash，不扩大Broadcast、多输入或完整AQE重规划。

[ShuffleQueryStageExec](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp)保留actual ShuffleExchangeLike，或actual ReusedExchange内的同一个Shuffle及冻结canonical plan。runtime保持native，signal只唤醒、不存GC引用；创建源时显式生成唯一受管Outcome并交给Stage，不能按signal另查registry或生成另一份Outcome。每次materialize仍委托原runtime；Completion只接受该Outcome已ready的同一typed MapStats来源。pending、错类型、foreign payload及相反晚到完成拒绝，相同结果/同失败记录重复幂等；clone/reuse及typed null合同见上节。

[MapOutputStatistics](../../modules/query/rdd/include/lemo/rdd/map_output_statistics.hpp)继续是低层不可变shuffle ID/字节向量，不含行值或selected权限。`NativeMaterializationMapStats`封闭工厂同时创建原值与标准控制块；Future结果和Completion核同pointer及同control-block，不能只比数值或any_cast。固定依据仍为Spark QueryStageExec、ShuffleExchangeExec、MapOutputStatistics及AdaptiveSparkPlanExec的显式完成发布；C++受管Outcome与外部Root是寿命适配，不是上游同名API，未声称移植完整Spark事件循环。

[普通入口factory与observer](../../modules/query/integration/src/aqe_observer/observer.cpp)（共同 Factory/Submission 定义归私有 [internal.hpp](../../modules/query/integration/src/aqe_observer/internal.hpp)）从实际NativeShuffledPlanningRDD的Exchange与同一native core的ShuffleHandle核唯一producer Stage、port和bucket映射。managed Factory持Exchange Member，managed ObserverState持同Factory及Stage Member；外部native envelope显式持Root/dispatcher，producer guard独立保Outcome，内部不反持该envelope。每次Coordinator执行建立独立状态，generation更新新建Submission/Stage/Outcome。原DAG完整selected物化发布后通知，owner依次结算Outcome和发布Stage；不提交map作业、不调用网络或新增调度状态权威。

失效通知只是提示。每次候选从原OutputTracker重新取得current共享snapshot，host核query/plan/stage/selected manifests/generation及完整bucket统计，从具体stage.map_stats取出向量。master的pure AdaptiveShuffleStatistics借用该同一snapshot及MapStats向量，原coalesce数值内核再次核完整bucket值和输入域，用向量实际计算prefix/read字节及连续边界；不复制Materialization来替换统计，也不另建输出事实。首observer消费者只接受完整map域SharedShuffleRead，matching port的显式逐map或partial-map读明确拒绝；无observer的旧路径保持原支持域。

原生读降低把实际查询的 PlanningRequestContext 交给普通 Shuffle observer。创建、完成、失效、统计和关闭在原规划 owner 上恢复捕获的线程属性及 SQLConf，作用域退出时还原。Exchange 规范化和计划复制可以在该作用域内激活节点持有的 Session。对应固定 Spark 4.0.1 的 ShuffleExchangeLike.triggerFuture 和 SQLExecution.withThreadLocalCaptured，仍由原 Coordinator 派发任务并处理物化和恢复。

runtime statistics的rowCount来自Shuffle实际写出行数，Partial聚合时为Partial输出，不能冒用Scan输入行数。close在原outputs释放前结算pending/error cells并释放当前snapshot；取消/FetchFailed/Attempt选择、generation有效性和修订安装仍由原查询/DAG/OutputTracker仲裁。当前adapter独立map-stage cancel明确不支持；query owner继续拥有真实取消，不能把此接口或单元夹具当作任意stage取消、网络恢复已经迁移。

managed Factory Root保留实际NativeShuffledPlanningRDD.region中的detached Exchange及必要输入元数据。backend的shuffle_exchange沿原node->clone()构造region；新SparkPlan只复制树和tags，不复制backend/cache，因此不能从原prepared PP有backend推断clone也有。sealed NativeJob metadata不保编译services；当前真实夹具在owner帧退出、collection后要求编译NativePlanningRuntime释放，同时仍能从Factory重新创建observer并消费统计/恢复/取消。测试修订e6193d14纠正了相反的Runtime保活断言，09d8de65撤掉诊断时强制求值lazy的旁路，未给产品另加清链或Runtime保活。外部factory/observer/Outcome根仍保同heap Control及可达元数据直到释放，App facade可先销毁；原NativeRDD core若单独外发并持合法native services，其寿命仍由该native执行持有者决定。

该旧版构建与审查不认证当前Member/Future实现。

旧observer制品已运行断言：具体stage的pending/typed-null/foreign/重复/clone/reuse/取消委托与逃逸future寿命；typed_execution的真实数值边界及foreign/stale/value/domain拒绝；原8网络场景+首次重放共9执行/54selected、actual consumer spy、执行间cells/MapStats隔离、真实selected snapshot的重复/foreign/stale/invalidation/close(error)/late边界，以及末根释放。该observer首批未直接注入新generation网络FetchFailed；后继精确文件丢失证据见下段。Worker故障取消/admission/安装失败仍未直接注入，不能由静态代码或负面probe计作验证通过。

失败报告保留，不称首轮全绿。

旧observer后继generation恢复制品已接入且网络及documentation通过，3c1240e9完整5文件delta经独立固定源码快照审查，未发现可操作问题（仅只读核实际报告，未自行运行），产品未改：保原9执行/54selected矩阵，另加一次file-backed真实Shuffle块丢失执行。仅Worker构造时临时设memory=0/direct后恢复环境，在原reserve扩展精确删除一份实际已选中非空块；断言原coalesced reducer FetchFailed、精确map Attempt1、reducer Attempt1、完整NULL/重复袋、当前物化generation增长/新MapStats owner及旧source拒绝。完成回调只做metadata观察；原checked_stages保留，恢复后不二次coalesce，不能把新completed统计probe写成第二轮生产数值决策。原DAG/OutputTracker/Worker正常机制不变；managed-memory介质丢失、物理多机、取消/admission/安装失败仍缺直接新路径证据。

<a id="planning-graph-lifetime"></a>
## 规划图生命周期：已核实约束与待决适配

这部分维护C++规划图迁移约束。独立[heap宿主基础](#planning-heap-host)已有具名有限验证；Tree/Expression/LP/PP/QE及真实入口已在隔离分支切换受管接口、集中收敛，尚未完成同快照全图验收。原回链拒绝保护继续保留，不能因shared_ptr拥有边已替换或局部环可回收就解除。

| 固定源码证据 | 已确认关系与影响 |
|---|---|
| LogicalQueryStage.scala:38–40；LogicalQueryStageStrategy.scala:64–65；SparkStrategies.scala:71–78；SparkPlan.scala:119–135 | 策略返回同一retained PP，planner将logicalLink设为当前LogicalQueryStage；PP↔LogicalQueryStage是源允许的普通对象引用环，不是保留原logical_plan就可等价替代的映射 |
| AdaptiveSparkPlanExec.scala:759–783,793–801,828–841,913–920 | TEMP_LOGICAL_PLAN_TAG保存重规划前的原映射，因为复用PP的普通logical link可被覆盖；采用新plan后的cleanup只删除TEMP tag。没有据此认定普通logicalLink会恢复到原LP或由临时tag清理拆环 |
| QueryExecution.scala:231–244,271–274；AdaptiveSparkPlanExec.scala:69–74,949–964 | QE保留执行plan，AQE wrapper保留context，context保留主QE。QE→wrapper→context→QE是第二种明确持有环；只处理LogicalQueryStage不能解决它 |
| InsertAdaptiveSparkPlan.scala:64–71,133–157；PlanAdaptiveSubqueries.scala:27–54；ReuseAdaptiveSubquery.scala:34–38 | 主查询及递归子查询使用同一context，共享stage/subquery caches；不能给各子查询随意拆成不相干的生命周期或复用权威 |
| SharedState.scala:94–97；CacheManager.scala:131–147；InMemoryRelation.scala:206–211,235–240,332–352,372–380 | 缓存创建自己的QE，并从其executedPlan构造CachedRDDBuilder.cachedPlan。缓存可保留AQE wrapper/context/QE供未来查询使用；clearCache清RDD并不清cachedPlan。因此“语句执行结束”或“cache builder清RDD”都不足以推定规划图可以回收 |

以上为源码静态关系，不是JVM GC或生产泄漏实验。尚未穷尽listener、所有RDD闭包、session关闭及全部外部根；后续生命周期验收不能省略这些消费者。

[spark_query_stage](../../modules/query/execution/tests/query_stage_test.cpp)的pinned_back_link_lifetime已迁为真实Member环：测试通过typed tag构造同一PP↔LogicalQueryStage关系，局部帧结束后collect核无根环回收，再以物理Root→逻辑Root交接验证同一对象跨GC仍存活，最后撤根回收。测试直接写tag只用于源形状寿命反例，生产set_logical_link保护不变；本版断言尚未运行，不再把原shared_ptr计数/手工拆环实验写成当前GC证明。

### 必须保留的合同

1. 内部semantic引用与对象身份保持源关系：LogicalQueryStage.physicalPlan、阶段复用及物理片段引用不能用克隆普通QueryStage来替换；普通clone会重建transient完成引用，newReuseInstance有另一套源合同。
2. logicalLink仍表达当前规划映射，TEMP tag表达重规划前映射；不能把新LogicalQueryStage链接换成其logical_plan或一个统计摘要，也不能清理普通link来模拟TEMP cleanup。
3. 外部LP/PP句柄、共享子查询、缓存和未完成future可能延长规划图寿命。正常结束与取消不是统一强制失效点；每条所有权边都要有可核查的存活根和释放条件。
4. 当前两种环及通过表达式子查询、复用cache、临时tag形成的间接持有关系都必须覆盖；不能只证明一个局部scope样例能释放，便宣称全图无环或与GC等价。
5. 新适配只处理规划元数据寿命，不新增Task/Attempt/generation或数据有效性状态，不改变DuckDB计算/内存/spill与Shuffle传输职责，不将持有关系伪装成普通children。

### 已定位的字段与容器

这张表区分源semantic边和C++内存拥有根；“待适配”不表示已经将该边改成weak或引入arena。当前只是明确需要哪些永久接口覆盖。

| 对象 / 字段或容器 | 当前定义与必须保留的语义 | 生命周期适配必须证明 |
|---|---|---|
| QueryExecution / logical_及各LazyTry LP/PP缓存 | [C++字段](../../modules/query/execution/include/lemo/execution/query_execution.hpp)为shared_ptr；查询是阶段权威，缓存持有原计划/优化计划/执行计划 | 明确执行对象、外部plan句柄及缓存保留者的根，不能让内部回指再拥有整个自身query；返回子树/元信息后仍保留需要的寿命 |
| SparkPlan / LOGICAL_PLAN_TAG、LOGICAL_PLAN_INHERITED_TAG | [C++声明](../../modules/query/execution/include/lemo/execution/spark_plan.hpp)和[setter](../../modules/query/execution/src/spark_plan.cpp)保留具体LP身份及inherited停止边界；现在不接受阶段域 | 既保留重规划后可覆盖的当前映射，也可回收互持图；必须覆盖root、inherited传播、复制tag及先前持有的PP句柄 |
| AdaptiveSparkPlanExec / TEMP_LOGICAL_PLAN_TAG | 固定源828–841,913–920；[阶段创建切片](#adaptive-stage-creation-translation)已实现读取优先级，重规划标签写入/清理仍未迁入 | TEMP保留被覆盖前的LP映射，删除TEMP不能误删普通link；两种tag均属于规划元信息，不能把TEMP当通用拆环操作 |
| LogicalQueryStage / logical_、physical_ | [当前C++](../../modules/query/execution/include/lemo/execution/adaptive/logical_query_stage.hpp)为non-child强引用，physical对象可被多轮规划复用 | 保持同对象、同完成cell的可见性；外部仅保留LP或PP时均不能悬空；内部边不能意外反过来保活所有外部拥有根 |
| QueryStageExec / plan_、canonicalized_、共享result/error引用 | [当前C++](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp)保留非普通孩子plan、冻结canonical身份及共享完成事实 | 图寿命与任务/物化句柄寿命分别证明；普通clone与reuse不得混用；future/事件仍存活时不能释放其访问对象 |
| AdaptiveExecutionContext / session、qe | 固定源949–964；受管 context/共享缓存已实现，默认控制主体接入和完整图验收未闭合 | 处理第二种QE/wrapper/context环，并保留共享子查询及缓存访问主QE/会话元信息的合法期，不能仅用weak消掉边后依赖偶然其它owner |
| AdaptiveExecutionContext / stageCache、subqueryCache | 固定源strong canonical key和值，跨主/子查询共享；已迁owner内受管缓存并通过限定身份/环寿命测试，生产控制器共享接线仍缺 | cache属于复用而非Attempt状态；保留键/值/复用stage的寿命，明确共享context整体释放条件 |
| CacheManager.cachedData / relation→CachedRDDBuilder.cachedPlan | 固定源长期根；当前QueryExecutionSession只定义use_cached_data交接，真实缓存尚未接入 | 正确跨越创建缓存的局部QE及后续查询；uncache/RDD unpersist与最后一个plan/reader根释放不是同一个事件 |
| SubqueryExpression/ExecSubqueryExpression / 内部plan字段 | 现有[PlanExpression桥](catalyst-query-plan.md)跨LP/PP家族而不成为普通child；后续AQE共享执行子查询未完成 | 作用域、异步回调及句柄逃逸均须携带正确寿命，不能只遍历普通children便认定没有持有边 |
| TreeNode / children、non-child参数、plan-valued tags及缓存 | [当前TreeNode](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp)以shared_ptr和typed tag/std::any承载，未更换指针模型 | 若选择新的内部边/外部根模型，必须覆盖构造器、clone/map/copy、容器、标签及对外getter；未遍历的字段不能靠“同一query”假设自动安全 |

新增固定runtime源证据见[ShuffleDependency注册对应](rdd-core.md#shuffle-dependency-port-map)：`Dependency.scala:103–104`持有shuffleHandle，`BaseShuffleHandle.scala:25–28`反向持有同一dependency，形成另一类强互持环。当前C++尚未实现该对象对；该环不能由现有规划回链保护自动覆盖，也不代表规划heap候选已获准管理运行对象。若移植BaseShuffleHandle，须先明确该环的保活与回收；源抽象ShuffleHandle不要求反向持有dependency，原生后端可沿同一注册机制使用必要不可变描述/租约而避免此环，具体边界见链接。不能把这类可选后端环当作所有Shuffle注册的统一阻塞。

字段表尚未覆盖全部listener、RDD闭包、写入/取消及session结束消费者。尤其不能把带owner的外部句柄直接储回内部字段再宣称无环，也不能让移出原query的计划默默丢掉会话/绑定元信息；这些是后续候选接口的审查点，不是已经验证的能力。

### 候选边界与下一步

- 全局改weak logicalLink/context.qe：单独实施不合格。普通PP当前可独立保留原LP；缓存新增QE的源入口又依赖wrapper/context保留该QE。弱化后必须额外证明相同外部根的寿命，否则可能静默丢失元信息。
- 在QE析构、SQL结束或取消时遍历清链接：尚不能采用。长期缓存、外部plan句柄和异步回调仍可能需要这些源对象；此外TEMP cleanup不等于普通logicalLink cleanup。
- 复制PP或返回一个简化stage视图：不能据此宣称源合同完成。需要证明同一物化对象/输出绑定、复用cell、逻辑映射及canonical身份，现有普通clone测试已证明它不是reuse。
- 已确认的Root/Borrow/Member方向区分外部根和内部semantic引用，保留同一LP/PP及源身份关系；实际共享接口和真实消费者已在隔离分支集成。当前待完成的是全家族、两类源关系及长期根的验收，不是重新选型。shared_ptr换名、query arena或alias句柄不构成图迁移。

字段/容器级持有关系已列于上表；下一步形成具体永久接口候选及影响清单，再以最小可核证模型验证：同对象重规划链接、重复覆盖、普通/inherited/TEMP三种tag、clone/reuse、LP/PP子树句柄逃逸、主/子查询共享、缓存跨查询存活、取消后迟到回调，以及最后一个有效根释放后图回收。候选必须说明旧接口影响和兼容适配；涉及核心生命周期职责或公共合同变化时先按架构变更规则讨论，不以通过当前拒绝测试作为解除保护的依据。

<a id="planning-lifetime-candidate"></a>
### 永久接口候选：显式外部根与可追踪内部引用

**状态：统一图迁移仍待闭合，独立宿主基础已实现并通过限定验证。** 对象级可达性管理的职责如下，不把一个查询的全部节点永久绑成一个arena。它适配的是JVM对象寿命，不改变Spark的TreeNode、RuleExecutor、AQE或Stage机制。不能据本节将当前shared_ptr合同标成已替换，也不能直接启用阶段回链。

现有接口影响已经核读：[TreeNode](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp)的Ptr同时用于children、Rule返回值、self/shared_from_this、clone、延迟候选及对外查找；[PlanExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/plan_expression.hpp)另有硬编码shared_ptr与跨家族转换；[QueryExecution](../../modules/query/execution/include/lemo/execution/query_execution.hpp)的阶段getter返回独立拥有的LP/PP。[QueryPlan](../../modules/query/catalyst/include/lemo/catalyst/plans/query_plan.hpp)还持有表达式/子查询/canonical缓存；[Expression](../../modules/query/catalyst/src/expressions/expression.cpp)目前专门避免canonical self强环。因此仅替换Ptr别名、两个back-link字段或普通children均不是完整适配。

下表定义完整规划图所需职责；当前已实现的宿主接口和未迁移边界见[heap宿主基础](#planning-heap-host)，不将同名候选视作全部已交付：

| 候选接口 | 精确职责与限制 |
|---|---|
| PlanningHeap / make<T> | 分配稳定身份的规划对象，登记可追踪对象与外部根，按可达性回收不可达对象。不能因同一个heap中有缓存根就保留全部其它查询。它不是Task内存池，也不分配DuckDB行/聚合状态或Shuffle块 |
| PlanningRoot<T> | 栈上规划结果、返回给调用方的LP/PP/Expression、缓存入口及跨异步交接的显式拥有根。复制/销毁对应根登记/撤销；从内部引用取得根时目标必须仍可达，并与回收同步。不能把这种根保存回受管理对象的字段/标签/内部回调中，造成永久自保活 |
| PlanningMember<T> | 对象字段、容器及可变元数据内的强语义引用；保持目标对象身份，通过源对象的可达性保活目标，允许构成环。它不是weak_ptr；源仍可达时不得静默丢失目标，也不得独立充当外部根 |
| trace(visitor) / TraceTraits<T> | 枚举所有内部规划对象引用，包括普通children、表达式、非child计划、canonical/lazy已计算缓存、共享context与tag。该遍历仅供内存寿命，不调用规则、不计算lazy、不改变普通树遍历及作用域 |
| 根取得/成员发布/回收的同步边界 | 工厂、根转换、弱观察者升级、tag/cache发布与回收需要同一个可证明协议。禁止用shared_ptr.use_count快照判断外部根，禁止让未登记裸指针或异步捕获跨越有效访问期。现有节点metadata_mutex只保护局部元数据，不等于已经提供该协议 |

两个源环在此模型下的处理应当是：外部保留任一LP或PP根，就沿普通link、stage非child字段和context继续保留同一对象；最后一个外部根消失后，内部互持不再构成根，整个不可达环可被回收。CacheManager只对仍登记的缓存入口提供根；后续查询引用该入口时保留可达子图，不能通过合并整批query arena让无关旧计划随长期缓存永久存活。取消仅改变既有运行状态及其持有者；迟到回调的根在其终态释放，不把cancel当强制清空对象图操作。

**标签与延迟值是实施门槛。** 当前map<string,std::any>没有可追踪描述；候选需要为tag payload同时携带类型化trace与复制操作，保留“目标tags非空不合并”的源合同。含规划引用的容器、内嵌结构及lambda捕获均须明确追踪，未知payload不允许隐藏内部根或裸指针；仅约定“写代码时注意”不能作为完成证据。LazyTry/LazySequence中的已缓存值与未消费闭包也须覆盖。原生类型、绑定附件及result/error opaque句柄不因引入此模型就自动变成受管理对象；其中是否持有规划对象必须逐项核查。

**析构与执行资源分开。** 受管理对象不可依赖环内其它对象的析构顺序，不能在finalizer中访问可能同时被回收的计划。Task/Attempt、future、Shuffle输出和原生内存仍由原owner显式取消、完成、释放；规划对象持有其合法句柄，GC不得代替这些状态转换。进程或heap退出时仍存活的外部根如何排空、诊断，属于此接口的必验边界。

#### 成熟机制的参照及未核实项

除固定Spark关系外，本候选核读了V8 **12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1** 的cppgc接口作为C++寿命机制参照，并不改变Spark移植基线：

| 实际读取的固定文件 | 本次仅取证的机制 |
|---|---|
| [member.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/member.h)、[persistent.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/persistent.h) | 内部Member与外部Persistent分离，后者登记根；成员赋值有屏障职责，不能把成员等同普通裸指针 |
| [visitor.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/visitor.h)、[garbage-collected.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/garbage-collected.h) | 对象显式Trace、基类/mixin链及受控分配；完整字段枚举是正确性要求 |
| [heap.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/heap.h)、[cross-thread-persistent.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/cross-thread-persistent.h) | 区分回收模式与跨线程根；跨线程句柄不证明任意线程可以并发访问所有对象 |
| [member-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/member-unittest.cc)、[persistent-family-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/persistent-family-unittest.cc)、[garbage-collected-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/garbage-collected-unittest.cc) | 实际查看类型/多继承、根登记与释放、Member屏障及工厂测试；未运行、未移植其suite |

上述API取证本身不证明本项目接入闭合。固定cppgc的standalone依赖与单owner宿主基础已实现，构建/运行验收状态见[宿主合同](#planning-heap-host)；不得外推为完整规划图或其它平台/多mutator支持，也不自造只通过局部样例的collector。当前DuckDB LogicalOperator的unique_ptr children/expressions已核读；它表达的独占树不直接满足本处同对象共享与回链，因此不能只照搬其指针类型。

固定 commit 的实际 collector/platform 实现及测试已作源码核对。same-thread pointer policies核heap创建线程，cross-thread-persistent.h:434–443明确不支持其它线程沿对象图传递访问且根不阻止heap Terminate；heap-base仅登记owner栈，background concurrent marking不等于多mutator。BUILD.gn cppgc_base仍依赖heap_base/libbase/libplatform及平台task runner，standalone配方与单owner适配的实施状态见[宿主合同](#planning-heap-host)。不能用metadata mutex包装后声称支持多mutator；受管对象仅owner访问、外部opaque根交接，不代替现有TreeNode图迁移及保护门槛。

实际AQE主干的下一依赖也已核实：当前 AdaptiveExecutionContext 已有真实受管实现，AdaptiveSparkPlanExec 已进入[抽象阶段创建切片](#adaptive-stage-creation-translation)，InsertAdaptiveSparkPlan 尚未实现。固定ASPE.scala:275–405/875–909的current/final plan和失败取消依赖真实wrapper当前图及阶段事件；InsertAdaptiveSparkPlan.scala:44–157成功出口依赖共享context/subquery和wrapper。抽象方法翻译不开放默认执行，不能绕开规划寿命门槛把 helper 或现受限 observer 当作完整控制主体。


#### 采纳前必须闭合的基础接口

本候选的可达性模型可表达源关系，但目前还不足以直接批准句柄迁移。独立静态审查明确了以下三项；它们是方案成立条件，不是可以推迟到节点细节待办的事项。

| 未决边界 | 具体反例与下一步必须给出的答案 |
|---|---|
| heap拓扑及自身寿命 | 查询级heap中，缓存或后续查询的Member可能指向旧heap；共享heap中，又必须处理独立查询并发。Root不能只向会先析构的heap登记。须固定一种允许的拓扑，明确跨heap边是否允许、根怎样保留heap、关闭时怎样排空；不能借合并整个query arena回避对象回收 |
| 隐藏引用的表示与约束 | 当前[LazySequence](../../modules/query/catalyst/include/lemo/catalyst/trees/lazy_sequence.hpp)的producer/cache/error，以及[LazyTry](../../modules/query/catalyst/include/lemo/catalyst/util/lazy_try.hpp)的initializer/value/exception_ptr，都可能延长引用寿命。C++无法通用枚举std::function捕获或exception_ptr内容。须具体选择可追踪闭包/负载表示与允许类型，并证明非法内部Root嵌入如何发现；保持原异常身份的既有合同也须兼容，不能吞异常或一律转文字 |
| 并发、安全点与析构 | 须明确对象构造期间保活、根升级与转移、成员发布、回收触发和析构规则。跨线程根不等于对象并发访问安全；回收与局部metadata_mutex还须有可证明锁序，不允许析构复活/重入回收造成悬空或死锁。线程封闭heap加明确安全点可作较小比较模型，但不能据此擅自串行化现有主执行链 |

另一项需要比较的候选是**受控安全点下保留引用计数、仅回收不可达循环**。它可能少改部分公共返回类型，但尚未证明更小：仍须完整识别内部拥有边及隐藏负载，确保所有根转移、weak升级和成员变化在采样/拆环期间不能竞态。现有std::shared_ptr接口允许未经统一协议的复制与升级，仅一次use_count扫描不是安全点，也不能据此清理一个调用方仍能访问的对象。完整可追踪模型与循环回收模型须以相同源反例比较后再选型，不先认定替换全部shared_ptr是唯一方案。

<a id="planning-failure-lifetime-decision"></a>
#### 失败缓存与外部异常句柄的接口适配（方向已批准，未实施）

进一步实际取证：`catalyst/util/lazy_try.hpp`的failure_永久缓存原exception_ptr，`trees/lazy_sequence.hpp`失败后虽清producer，State.error仍缓存原异常。`ExtendedAnalysisException::plan_`强持实际LogicalPlan，CheckAnalysis直接失败及dangling CTE出口均构造它；HybridAnalyzer还把固定分析错误作为外层AnalysisException.cause，外层另保single-pass计划。lazy_try/analyzer_lifecycle/hybrid_analyzer测试要求重复/嵌套异常身份、子类型、共享payload、非标准异常和error.plan()==actual计划。固定Spark LazyTry/ExtendedAnalysisException/QueryExecution同样保留失败与实际计划，不可用clone或文字替代。

因此只给failure_套一个可追踪holder仍不充分：C++17 std::exception_ptr不提供任意payload遍历、外部复制通知或可移植计数；同一异常既在内部lazy缓存又被外部保存时，不能从holder知道哪些planning引用应当成为外部根。仅枚举自有异常直接plan/cause可以补边，但不会自动解除payload内的强Root。任意插件/非标准异常若可暗藏planning对象，也不能宣称追踪完整。

推荐先讨论一个明确的语言适配边界：**规划域引入可追踪失败记录与显式外部失败句柄**，记录原structured错误、cause及同一实际plan成员；内部lazy只持失败记录的Member，外部失败句柄持Root。重复访问返回同一失败记录身份，类型/参数/嵌套cause/plan身份继续保留；但任意raw std::exception_ptr在规划域跨API保存原异常对象身份的合同需要显式迁移。禁止静默转文字或所有错误统一包装后声称兼容。现执行Task/Worker错误、取消及native引擎异常仍由原owner保留原exception_ptr，不能借此改运行错误协议。

规划API的显式失败记录及外部Handle方向已确认并在隔离源码接入。允许的structured plan/cause存Member，native错误按已核exact来源保存原eptr；未知Root-bearing payload不自动准入。旧raw facade任意持有无法由通用GC Trace完整表达的约束仍成立，不能用weak plan、清lazy缓存、use_count或query arena绕过；当前剩余是这些真实消费者的同快照验收，而非重新决定是否采用失败记录。

已核实的第一批接口消费者必须成批迁移：

| 位置 | 必要交接 | 保留的源合同 |
|---|---|---|
| LazyTry / LazySequence | 内部failure Member；失败读取时安全提升外部Root | 单次失败缓存、bad_alloc重试、sequence已缓存前缀及失败后清producer |
| AnalysisException / ExtendedAnalysisException | typed failure记录、cause Member、actual plan Member；外部typed facade持同一Root | 分类/SQLSTATE/参数/Origin/simple message、实际plan身份和嵌套cause |
| CheckAnalysis::PreemptedError及两个注释出口 | 延迟错误槽持Member，立即/延迟错误统一记录 | 立即错误优先、deferred清理顺序、dangling CTE实际inlined计划 |
| HybridAnalyzer / QueryCompilationErrors | 双失败槽及仲裁输入统一failure记录 | fixed错误优先、single-pass计划及原cause链，不统一降为字符串 |
| QueryExecutionSession::analysis_error / ColumnResolutionHelper | 外部失败Root及显式NameResolutionError适配 | 实际Session通知与名称解析分类，不能从ambient重新造错误 |

PlanningFailure须由真正统一heap提供稳定身份；重复传播比较记录identity，外部plan()/cause()返回Root。内部缓存不得存持Root facade的exception_ptr。native错误叶必须经显式适配器保证不含规划拥有边，未知插件/非标准payload不能自动当安全叶；现泛型LazyTry其它用途应显式选择规划策略，不全局修改Task错误。以上是已核接口义务，尚非可用代码；若没有真实Member发布/Root提升/trace基础，先写shared_ptr失败wrapper不能算实现本目标。
验收必须覆盖原两类真实环、缓存跨query、嵌套异常逃逸、最后外部失败根释放、并发根交接与取消后迟到回调；小型循环样例不认证完整方案。

<a id="planning-lifetime-comparison"></a>
#### 与引用计数循环回收的具体比较

循环回收的成熟参照实际核读CPython **3.13.0 / v3.13.0** 的[gc.c](https://github.com/python/cpython/blob/v3.13.0/Python/gc.c)中update_refs/subtract_refs/deduce_unreachable、finalize_garbage/handle_resurrected_objects及delete_garbage，和[gc_free_threading.c](https://github.com/python/cpython/blob/v3.13.0/Python/gc_free_threading.c)的gc_collect_internal。前者按tp_traverse描述扣除内部计数、从外部可达者恢复其子图，最终经tp_clear拆环；后者在定位不可达对象时暂停其它Python线程，并将finalizer/weak回调放到恢复线程之后，再处理复活对象。已查看[test_gc.py](https://github.com/python/cpython/blob/v3.13.0/Lib/test/test_gc.py)的list/dict/tuple自环及legacy finalizer场景，未运行Python上游suite。此处只比较机制，不引入Python运行时，不把Python对象头、GIL或其暂停设施视为本项目已有能力；版本固定到tag，远端commit解析失败，未声称另核实了提交哈希。

| 必须处理的边界 | 显式根＋可追踪成员 | 保留引用计数＋循环回收 |
|---|---|---|
| 外部根 | 根登记明确区分栈/外部容器和内部字段；不能将Root储回内部形成自保活 | 从真实总引用计数扣除所有内部持有及collector观察引用。采样须一致；漏记内部边保守泄漏，错扣/重复扣可能误回收 |
| 隐藏负载 | tag、闭包、已计算lazy与异常所含内部引用须可追踪，否则可能漏保活 | 同样须追踪拥有边并按实际持有次数计数；不支持枚举的负载不能声称完整循环回收。保持原异常身份仍是约束 |
| 可变元数据及线程 | 根与成员发布、回收之间须有屏障或安全点协议；根登记自身不证明对象线程安全 | 安全点必须覆盖所有相关根复制/转移/weak升级及成员变化，不能只暂停优化规则或锁住两个循环节点 |
| 回收与不可变字段 | 不可达后回收对象，内部成员析构不再增减根；仍须定义finalizer和外部资源释放 | 识别不可达还不等于释放。旧模型节点有const shared_ptr字段，不能通用const_cast清空；须定义合法拆环边、clear协议及析构/复活处理 |
| 缓存与域 | 根保留其可达子图及必要heap寿命，不能将同heap全部对象当可达 | CacheManager等真实外部持有必须仍计入根；所有关联域及跨域持有均须进入快照或保守保留。不能只扫描当前QE |

原引用计数反例表明：两次读取之间合法外部根从PP转到LP时，拼接的局部剩余计数可能误报无根。它是比较两种模型时的一致性理由，不是collector实现或当前测试运行证明；当前pinned_back_link_lifetime已改为上一节的真实Member环与显式Root交接。生产setter保护仍不变。

**比较结论：不能把“保留std::shared_ptr类型”当作“无需改变公共寿命合同”。** 循环回收仍需限制或登记根转移，且要对现有const字段定义合法拆环。显式根模型暴露了这项职责，迁移面更明确，但尚未通过完整heap拓扑、隐藏负载与多线程适配验收；当前独立宿主采用固定cppgc，不据局部反例将现有shared_ptr全图迁移标为完成。后续图迁移须以这三项基础合同和已有源环为共同验收边界，不再比较一个完整追踪方案与一个省略安全点/clear的引用计数方案。

#### 最小完整调整范围与决定点

1. 固定cppgc及单owner宿主基础已获准接入；完整TreeNode shared_ptr公共合同迁移仍须按上述边界推进，不能当作普通AQE节点配套改动悄悄实施。本项不授权另增核心运行依赖。
2. 模型确认后，先闭合分配、根/成员、类型转换、完整字段描述、标签和复制、延迟缓存/闭包、并发与析构合同，再按Expression→LP/PP→QueryExecution/context的依赖批次迁移。禁止长期并存两套互不保活的计划句柄，禁止alias_ptr/no-op deleter将旧shared_ptr伪装成已迁移对象。
3. 按一个完整寿命批次验证两种环、元数据重复覆盖、tag复制、clone/reuse差异、仅保留子树/延迟候选、跨查询缓存、外部异步根与取消迟到完成、并发根交接及最后有效根撤销后的回收；保留尚有缓存根时回收其它旧版本计划的反例。之后才能解除当前保护，继续具体AQE模块接线。

若采纳候选，须同步修订[框架的首批永久接口](../design/planning/spark-framework.md#首批永久接口与调整顺序)和[当前TreeNode的shared_ptr合同](catalyst-trees.md#c-表达与适配边界)，并明确旧调用接口的迁移批次；当前仍按既有合同执行。

standalone依赖与独立宿主已有有限验证，Tree/Expression/LP/PP/QE及失败缓存已接入隔离迁移源码，正式 NativeRead/受限 AQE 的局部验证基线及范围见本页对应合同。完整规划图回收、吞吐、暂停、内存峰值及长期cache仍未获得完整验收；不能由“仅元数据”推定成本可忽略。

<a id="planning-heap-host"></a>
#### 独立heap宿主基础（已实现并通过限定验证）

受管图内部访问：同一AccessFrame以canonical地址复用一个native BorrowPin及Borrow根，typed view仅首次通过completed对象索引和matcher认证，之后复用相同pin。对象始终由原根表中的Persistent保活，pin及缓存不持frame/Control/managed对象的强引用。BorrowPin记录frame内只追加的pin槽索引与原opaque token，每次使用保留活帧、owner线程、当前scope和mutator检查，再以槽位/token作常数时间核验；Borrow根仅在frame先失效后统一撤销。foreign/incomplete视图仍须首次认证，过期或跨frame访问仍拒绝；同pin复制/比较合并重复认证，公开Borrow接口不变。

最外层 owner 回调由栈上 `FrameScope` 保持当前帧。守卫安装前核对当前线程与帧及堆的不变 owner 身份，安装后的线程局部指针只对该线程可见。每次访问从当前线程取守卫并检查帧仍然有效。同一宿主同步重入复用外层守卫，正常和异常退出均先失效并解除指针，再撤根。检查借用时将弱帧身份与守卫持有的强引用按控制块核对，无需每次升级弱引用。显式 Access 还核对帧地址。配对操作在一次同步检查中核对两端的身份和各自槽位。守卫只复用 cppgc 的稳定 HeapHandle，每次仍查询原生清理、GC 暂停及 owner 清扫状态。即使外帧有效，内联原生清理期间也拒绝访问。

同步读取自身或子节点时，私有读取路径直接使用当前守卫持有的帧，显式 Access 仍先核对自身的帧。子节点视图先验证父借用再访问存储。帧检查结果只在同一次无回调、无分配的同步读取中有效，不跨 GC 边界。命中仍核对槽位和 token，未命中仍认证对象并登记根。依据为 V8 12.4.254.21（`8ab91836885699b9ef686c3a30df4778501ef7d1`）的 `include/cppgc/member.h`、`src/heap/cppgc/heap-state.cc` 及 `HeterogeneousInterface`、`TraceStrong` 用例。Spark 4.0.1 的 `TreeNode.scala` 和 `TreeNodeSuite` 提供子树遍历与顺序语义的参照，借用失效与所有者检查由 Lemo 负责。

作用域参考 Spark 4.0.1 [Task.run](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/Task.scala) 对 TaskContext 的安装和 finally 清理，以及 DuckDB 2.0.0 `src/main/http/http_transport_manager.cpp` 的线程局部 `HTTPTransportCapacityGuard`。这里复用已有规划帧，禁止桥接不同宿主，未引入任务上下文或 HTTP 容量管理。

同一规划堆的 owner 串行执行最外层帧，嵌套回调共享该帧。已完成对象的原生记录直接保存本帧的 BorrowPin，省去按对象地址另建的帧内哈希表。帧槽保留根表插入位置，对象记录保留对象索引插入位置。两张有序表的其他插入或删除均不改变这些位置。退帧先失效，再核对 token、根角色和对象，清空记录上的 pin 后才删除对应 Persistent。外部根或服务根仍保活的对象在下次回调中重新登记。对象终结时按原位置移除已完成记录。位置只在 owner 内使用，不作为跨帧身份。每个对象记录和借用槽增加固定存储，代价随存活对象和当前帧的借用数增长。

同一帧的类型视图索引只追加，随帧销毁。索引按候选地址和类型匹配函数共同查找，哈希仅选择起始槽，冲突必须继续核对完整键。连续槽位和递增步长探测参考 Spark 4.0.1 的 [AppendOnlyMap](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/util/collection/AppendOnlyMap.scala) 与 [AppendOnlyMapSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/util/collection/AppendOnlyMapSuite.scala)，地址混合参考 DuckDB 2.0.0 的 `common/types/hash.hpp`。本地以空 pin 表示空槽，按需分配，装载率上限为 3/4。扩容先分配新表再迁移引用，不移动真实根。首次认证失败不发布视图，原有有效项不受影响。帧内保留峰值容量，扩容期间短暂同时持有新旧槽数组。

同一回调内用 256 项记录最近访问的完整键和指向原槽位 pin 的非持有指针。参考 V8 12.4.254.21 的 `src/objects/lookup-cache-inl.h` 中 DescriptorLookupCache 的定长索引与完整键比较，以及 `test/cctest/test-descriptor-array.cc` 的哈希冲突用例。Lemo 在首次认证和插入成功后或在完整索引中命中时更新提示。提示命中仍比对地址与匹配函数并检查 pin 槽位和令牌。冲突回到完整索引，扩容换表前清空全部提示。提示仅在活帧内有效，常见 64 位布局下每帧占 6 KiB，不保留额外根。

[不可变子节点视图](../../modules/foundation/planning_memory/heap/include/lemo/execution/planning_member_view.hpp)创建时直接保留已认证的父借用，构造迭代器时通过复制父借用检查活帧，先校验再读取长度。迭代器比较在同一次帧检查内核对双方的 pin 和存储身份。按下标或迭代器取值时，先核对当前线程的活帧、GC 状态和父 pin，再在同一次操作内检查下标、执行 `Member::Get` 并查找子节点的类型视图。该区间不经过外部回调。首次认证仍只对本堆已完成的对象执行匹配，匹配返回后在登记 pin 前再次校验帧。不同操作不共享校验结论。


[PlanningHeap](../../modules/foundation/planning_memory/heap/include/lemo/execution/planning_heap.hpp)使用固定V8 12.4.254.21的真实cppgc Heap、Persistent、Member与Trace；外部PlanningRoot只持native控制块和opaque token，owner registry保留Persistent，PlanningBorrow为可复制/移动的frame-bound局部lease，副本只共享weak native pin-cell；真实Persistent由最外层同Host帧统一登记并在退出时撤销。工厂、借用、成员提升、回收和销毁均由独立owner串行执行，不以shared_ptr别名承载受管对象。close拒绝仍有准入工作、外部根或借用的状态；最后根撤销后，在独立安全栈边界atomic GC并核受管计数归零，再销毁heap，进程设施寿命覆盖所有heap。

**受管构造必须不抛异常。** 当前[PlanningHeap 宿主基础](../../modules/foundation/planning_memory/heap/include/lemo/execution/planning_heap.hpp)的公开工厂拒绝可能抛出的受管构造及参数移动；payload 复制、校验与 native 记账记录分配在 GC 分配前完成，受管构造只接收 prepared 值的不抛移动，基类记账只链接预分配记录并计数。固定 cppgc `allocation.h:223–226` 在分配后执行 placement new，再标记 fully constructed，没有构造异常撤销；sweeper 仍可将未标记对象交给 finalizer，因此不能靠 catch/rethrow 恢复。`ConstructionScope` 在 GC 前建立独立记录，既有对象的 finalizer 不消费新对象的待构造记录；对象析构只摘除自己的记录。[宿主测试](../../modules/foundation/planning_memory/heap/tests/planning_heap_test.cpp)覆盖 throwing constructor/move 的编译期拒绝及 preparation 失败后再创建、回收的场景，已纳入下述真实宿主验证。该宿主合同不表示 TreeNode/LP/PP 已完成迁移；未来节点同样需要先准备再作不抛构造。

Expression私有canonical缓存的空态使用`optional<Member<const Expression>>`，在placement中只默认构造disengaged optional；首次成功canonical计算在构造外emplace真实Member，Trace只跟踪engaged结果，保留self/canonical身份和失败重试。固定V8 `member.h:85`默认BasicMember经MemberBase默认RawStorage构造，`internal/member-storage.h:78`的CompressedPointer默认构造未声明noexcept；因此实际编译的Member默认不抛trait为false，不能删除门禁或给上游/包装构造强贴noexcept。标准optional默认构造真不抛、Member move已由固定上游声明noexcept，本适配保原真实Member/屏障，不新增collector机制。该r5编译修复尚未重新编译/执行；原Expression测试已有self cache、重复canonical同identity及GC保活/撤根场景，本次未以实现镜像测试取代这些真实消费者。

**整图切换新增布局门禁（heap范围已验证，全图未验证）。** 固定V8 `8ab91836885699b9ef686c3a30df4778501ef7d1`的`include/cppgc/internal/gc-info.h:110–145`在virtual析构基类且未启object names时折叠GCInfo到ParentMost；`allocation.h:181`实际采用该类型。由于非Mixin Trace/finalizer从payload直接转该类型，Base位于内部偏移的对象不能登记为Persistent<Base>，且在旧配置下placement后拒绝也不能承诺安全回收。现正式配方采用官方`cppgc_enable_object_names=true`（`gni/v8.gni:122`、`BUILD.gn:956`），使GCInfo保留具体T的Trace/finalizer；版本、来源hash、CLT/RTTI和atomic full/non-generational模式均不变。此配置增加类型/名字metadata与具体callback条目，不宣称性能更优，不放行任意offset布局。

`construct<T>`静态要求T*能唯一public无歧义转换PlanningHeapObject*；MakeGarbageCollected正常返回后、native completed及任何Persistent登记前，比较实际T payload起址与该GC基地址，非零偏移在placement之外明确拒绝，不抛穿受管构造、不手动析构。拒绝对象保持native未completed，self/Member升格不可发布；官方具体类型回调允许它在后续正常GC析构并摘除记录。新增真实多态prefix与virtual-GC-base反例及拒绝后正常Mixin创建/collect/close测试，已在固定快照7c3d37a4通过planning_heap记录。有效类仍须唯一非虚主GC链加officialMixin能力接口，开关只使错误布局拒绝路径可安全终结。

本门禁依赖正式environment-only记录构建的immutable SDK `ac62fd59cfc544565a728ec6`，原d16旧包保留。最初配置因root漏新测试owner标签而停止，未执行任何测试，原记录保留；r2补登记后单项通过。报告JSON迁入本checkout便于导航，实际root/制品及日志仍在原collector checkout，未冒充本checkout重跑。独立隔离review固定7c3d37a4，检查35b2c4eb七文件及固定V8实际callbacks、完整构造/发布/销毁路径，未发现可操作代码缺陷，未自行运行测试。该有限证据不覆盖Tree/LP/PP全家族或其它平台。

配方identity/ABI key、GN args、逐cppgc translation unit实际命令校验、public CMake定义与manifest回执统一要求object names；不能仅给主工程补-D模拟新库。旧`d16b644f77836e2de9e79381`包保留，下面原基础报告只覆盖其原构建制品，不认证本次新flag或布局门禁。后续准备由主线程沿正式入口在原collector checkout复用既有源码material生成新身份包，不复制build或改其它checkout依赖。

当前[依赖消费测试](../../modules/query/catalyst/tests/planning_collector_test.cpp)、[宿主测试](../../modules/foundation/planning_memory/heap/tests/planning_heap_test.cpp)及owner测试已在macOS arm64 / CLT 14.3.1 / SDK 13.3下通过真实C++17构建与链接及3项合同执行。固定collector的完整静态闭包使用匹配主工程的RTTI，保留上游禁exceptions约束；配方按实际能力适配CLT SDK探测及一个LLVM backend调优参数，来源、配置、宏和对象摘要归[正式依赖入口](../testing/runner.md)。本次不证明其它平台、完整上游suite或生产LP/PP图回收；没有据底层对象环夹具解除LogicalQueryStage回链保护。typed tag、lazy/Iterator闭包、失败记录及TreeNode全图的生产消费者仍按本节门槛逐批迁移。

<a id="planning-graph-api-proposal"></a>
### 贯穿迁移：局部句柄、封闭字段与真实消费者（整图验收待完成）

本节维护已确认的隔离全图合同。外部move-only opaque Root、copyable frame-bound Borrow、内部真实Member与生产HeapHost唯一owner均已有共享实现；Tree/字段/真实家族及生产入口正在同一快照集中构建。原main `146b64b7`/同owner报告是迁移起点，不能当作当前全图证据；不允许用旧shared图桥接新接口。


#### 句柄职责及copy冲突

旧Tree接口以同一copyable shared_ptr表示局部值和持有字段，self依赖shared_from_this，无法直接改成move-only Root。当前迁移将两种职责分开：局部算法仍复制Borrow，内部缓存、孩子、tag和闭包捕获存Member；Iterator与规则返回保持原逐需语义，不靠批量std::move或shared别名维持接口。


外部Root保持move-only、不提供解引用；隔离迁移的TreeNode::Ptr已采用copyable/movable `PlanningBorrow<const Base>`，内部字段使用cppgc::Member。Borrow只持弱native帧身份，真实Persistent统一归当前owner frame；副本不拥有GC对象，不作为持久字段。帧结束后所有pin撤销，存活副本不能续帧借用。

共享公共操作与Tree/字段接线采用以下合同；源码存在不替代同快照全家族验收：

| 操作 | 必须保留的行为 |
|---|---|
| `Access.borrow(Root)` / `Access.local(Member)` / `self()` | 核同heap，在当前owner帧登记临时pin；self取得同一对象，不创建外部Root、不clone。节点方法所用current Access仅能来自实际Host入口的受检帧，不能有无owner fallback |
| `Access.cast<U>(Borrow)` / `same_identity` | 先校验当前帧和 pin。空借用返回空。对目标为 C++ `final` 类且不能隐式转换的指针，动态类型不符时直接返回空。其余情况仍由 `dynamic_cast` 检查可访问性并调整多继承视图偏移。转换成功保留同一对象和 pin，const 视图只增加只读限制。身份比较在有效pin下比较对象身份，不比较root/slot token，不用地址复用或结构相等替代引用身份 |
| `Access.member(Borrow)` / 受限字段发布 | 仅同heap内部强语义边，不能隐式接受Root或任意raw pointer；用cppgc Member/visitor，不注册外部根 |
| `Access.export_root(Borrow)` / Host与Dispatcher的`retain_root/cast_root/export_root`入口 | 显式登记独立外部Root，完成发布后才能撤帧pin；返回既有对象而非clone。继续保留generic invoke的reviewed native结果边界，Root发布需显式接口，不能把任意图类型加进通用结果白名单 |
| `children()` / 字段读取 | 优先以持父pin的owner-bound不可变view代替内部Member容器的const引用；index/迭代/转换均核帧。view仅用于不可变孩子存储，可变tag/cache读取交付受检值而非容器引用。`get()`用途逐项改为受检cast/identity或实现内短暂访问，不导出可跨调用使用的裸指针 |


#### Borrow的完整帧协议

1. 每个最外层同Host调用建立一个AccessFrame；同Host inline重入复用它，只有最外层退出清理，避免内层返回撤掉外层仍在用的pin。其它Host不得加入该帧，跨heap Member和同步图访问桥均拒绝。
2. FramePin表由owner拥有真实Persistent；pin-cell只存弱native帧身份/slot，不持Control、dispatcher、Persistent或GC对象拥有句柄。Borrow复制/移动/赋值、解引用、cast、identity均检查同一活帧、owner线程和heap；非空目标赋值还要核目标所属帧。检查失败在触及对象前拒绝；析构/reset不解引用对象。
3. 帧退出（包括异常）先将帧标为失效，再在owner撤销**全部**FramePin及借用计数，随后才发布完成/进入安全点。pins不依赖最后一份Borrow副本释放；逃逸副本只剩失效cell，不能在新帧续用。
4. 失效cell不保Control，也不计活borrow；它最后在非owner析构时仅释放native存储，不dispatch、不读GC、不阻止close。需要跨调用保留对象，必须在原帧显式export Root，在新帧重新borrow。异步factory/callback只允许外部native envelope持Root/dispatcher，managed字段不得反向持该envelope。
5. pin按**调用帧**保留，不是query或全图arena。长变换中的死临时节点可能保留到调用边界，规划峰值和暂停需实际测量；不得宣称及时回收。任何允许的入口取得目标后，先登记pin再交给局部算法；GC构造的新对象在返回局部句柄前亦先pin，发布失败只能留下可回收的fully-constructed对象。
6. public结果及managed字段默认拒绝Borrow/Root，view不泄出Member容器；普通C++代码仍不得保存实现内raw pointer跨有效期。实际转换/visitor/闭包调用点必须审查，不能声称一个trait能枚举任意C++回调的副作用或捕获。

包1实际API还包括 `Access.make_local`（复用既有不抛构造路径）、`local(Member)`、`member(Borrow)`、受检`cast<U>`与`same_identity`。动态cast不匹配返回空，const视图不可向可写视图转换，retain/cast不按token判断对象相等。Host和Dispatcher仅在显式Root返回入口注册外部根，通用invoke结果白名单不变；旧`root(Member)`入口由`export_root(local(Member))`取代。包1不提供TreeNode shadow节点、GCArgs准入或typed tag假包装，后续实际字段结构仍须满足下述封闭描述。

固定机制依据仍为V8 **12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1**：实际核读`include/cppgc/persistent.h:73–89,127`的真实root node登记/清理，以及`member.h:112–145`的成员复制/转换/移动；本适配不改变其collector或写屏障。当前副本共享native cell而非复制Persistent，帧结束由owner统一调用真实Persistent清理；这是源JVM局部引用寿命的C++受限适配，不是上游另有同名Borrow类型。新增真实heap测试覆盖复制/移动、const/identity、外部retain/cast/export、同Host重入及嵌套异常、跨heap/跨帧/异线程拒绝、失效副本存活仍可collect/close和caller析构。**本包未运行构建/测试**，既有3项基础报告仅认证原版本，不能据此宣布新帧协议或规划全图已验证。

#### prepared构造与封闭字段描述

[已验证的不抛构造合同](#planning-heap-host)覆盖实际基类链。旧AnyTreeNode/FixedArity/QueryPlan会在构造中复制Origin、分配容器或创建lazy producer，不能把这些工作留在GC placement之后。迁移源码由私有prepare先完成校验/载荷准备，GC构造与参数移动必须noexcept；Literal/类型注解不因“原生值”名称跳过资格审查。

实际工厂为`NodeFactory<T>::make(PlanningOwnerAccess&, ...)`：先在placement之外调用私有prepare，取得exact GCArgs或私有`.args` wrapper，再调用Access.make_local返回受检Borrow。输入目标由同一活frame的pins保留；GC构造只接准备值的不抛移动，不把Root/Borrow或native guard存进对象。Literal单例归同Host服务根，最后关闭沿原Host终态撤根，不能由服务facade反持自身Control。

GCArgs与typed tag/闭包payload使用同一**封闭字段描述**：实际拥有存储即描述tuple，节点只能持该状态与受审基类，不得另加未描述的拥有字段；图字段只允许Member及递归的vector/optional/pair等已登记容器，生成/核对Trace与复制操作；无图字段只允许明确的标量、文本、原生类型/annotations等经核读的叶类型。不因类“有Trace方法”就默认准入未知结构；std::any、任意std::function、Root、Borrow、dispatcher/Control lease、可能藏规划引用的shared_ptr及其嵌套容器默认拒绝。每个新叶附件必须证明没有图或host拥有回指，不能只靠改trait为true。临时guard不是GCArgs字段。该规则同时保证构造目标在分配触发GC时存活、完整字段可trace，并防内部根自保活。

#### caches、lazy和非规划附件

- QueryPlan的output/references/expressions/subqueries/canonical缓存及Expression的AttributeSet/canonical均须存Member或可追踪容器；成功缓存同一对象，BestEffort失败重试与LazyTry失败永久缓存分开。可把仅捕获this的compute移为普通owner方法，不能保留不透明std::function后声称可trace；canonical计划仍独立并标记，表达式canonical self允许内部边而不成为根。
- TreeNode tag存储保typed trace/copy，仍遵守目标已有任意tag即不合并。实际Project.hidden_output与processedJoinCondition消费者同包迁移，不能只做标量tag或只遍历children。
- QueryPlanner真正使用单次共享cursor的Iterator，不是LazySequence。其input/inner/buffer与producer捕获要显式字段化；map.has_next不提前执行mapper。LazySequence继续replay cache/已缓存前缀及逐需计算。TreeNode multi-transform的root/after/child捕获一并覆盖。外部cursor持opaque Root，内部State及捕获用Member，不能缓存Root或将任意C++ lambda改名为traced closure。
- QE逻辑/阶段缓存存Member；owner getter返回局部Borrow，外部getter显式export Root。planning LazyTry的failure槽同批接PlanningFailure Member及外部失败Root，保actual plan/cause身份，不能暂留持Root facade的exception_ptr；Task/Worker原异常、Materialization/MapStats/RDD完成事实继续由原owner管理。Session、tracker、backend及opaque any不自动算安全叶，均核其是否回持图或Host。
- 每次默认NativeRead编译及其observer接同一查询级HeapHost owner，独立编译使用不同Host。SQLExecutionRDD与Task iterator保持原并发执行；实际NativeBatchRDD.region/observer所需PP元数据只在owner访问，外发执行制品须为既有不可变native描述或opaque操作，不能把可解引用LP/PP/Borrow留在Task闭包。未来共享cache应选同一Host域并按可达子图保留；当前禁cache注册不能认证跨query缓存。

#### PlanningRDD与原生执行制品交接（已接线，验证范围见正文）

`execution::PlanningRDD`是受管的owner局部拥有附件，`Ptr=PlanningBorrow<const PlanningRDD>`，不是第二个RDD/Stage图。`region()`返回实际PP Borrow；`inputs()`精确为`PlanningChildrenView<const PlanningRDD>`，其中Member父边只对应原native core的真实依赖；`core()`返回同一个已核graph-free的原RDD。view不分配RDD ID、不生成分区、不重建依赖和调度。`SparkPlan::execute/do_execute`、backend各typed方法及`QueryExecution::to_rdd`返回局部view，内部缓存存Member；backend自身是owner规划协作者，持图则真实managed，不将其开放shared接口当native叶。

`SQLPlanningRDD`持实际父view的Member，以及同一个真实`SQLExecutionRDD`原生wrapper；wrapper保原一次创建的RDD ID、one-to-one依赖、captured SQLConf及LocalProperties，不反持view。`lower_native_rdd_execution`消费view及实际core，继续原EP/DAG/NativeJob来源身份。外部执行出口单列`export_execution_rdd(view)`：先在owner完成view的`seal_for_execution()`，再返回同一SQLExecutionRDD core，不让`to_rdd`混合局部规划与外发执行两种语义。

所有PP/Expression及资格证据从native core/binding迁入view/受管binding的Member；native core不得持PP Root/Member/Borrow或回指view。`NativeRDDSealedCompute`仅保存既有sealed TaskComputationBase、source port/ports、纯Schema/layout与执行角色。Range、LocalTable及原支持的单固定源非Shuffle direct compute在owner预seal；Task沿原Context/取消/分区身份校验和输入租约并发消费sealed值，不再编译或访问规划图。原Window/Coalesce/Union/本地Shuffle IO缺失的拒绝边界保持，不能新增Unsupported替代原支持域。Task/Job/Attempt与输出选择发布权威不变，也不把整个RDD迁入GC。

view/core swap、具体binding、owner compiler/lower、App与observer根消费者已接入迁移分支；原NativeRDD UNIT、PP/QE与CLI迁移包亦已提交，仍须逐项确认原registered消费者实际进入同一快照，不能以提交存在代替集成。当前仅正式NativeRead和原真实AQE交接两IT有上述新报告，原所有UNIT、其它CLI分支及完整失败/闭包/两类源环验收仍待同快照覆盖。不能由这两个通过项解除LogicalQueryStage回链保护或宣称完整规划图验收。

#### 可实施分包与首次生产切换门槛

| 包 / 唯一责任 | 精确核心文件与配套范围 | 依赖及可独立交付边界 |
|---|---|---|
| 0. 生产owner贯穿（另一独立包，已有限验证） | planning_heap/owner基础的dispatcher生命周期；`native_read_planning.{hpp,cpp}`、`native_aqe_observer.{hpp,cpp}`、`native_rdd_execution.{hpp,cpp}`及其正式入口接线 | 统一Host、native lease和显式资源释放；可独立生产消费，但旧shared图仍私有，不计GC迁移。本图包不并发修改这些公共入口 |
| 1. owner局部句柄/发布协议（已实现未验证） | `execution/planning_heap.{hpp,cpp}`、`planning_heap_test.cpp` | 公共签名已确认；在包0基线上串行实现。实际copy/move/失效帧/异线程析构/同Host重入/Root导出测试已补，尚未编译运行，不复用前一版绿测认证 |

| 2. TreeNode与字段存储 | `trees/tree_node.hpp`、`trees/origin.hpp`、当前typed tag存储及新增封闭字段描述；`modules/query/catalyst/tests/trees_test.cpp` | prepared基类、Member孩子/view、self/cast/identity和tag Trace/copy。依赖1；不混入Expression/QE实现。全局虚children/AnyTreeNode变更需与派生家族在同一可构建切换快照集成 |
| 3. Expression家族及集合 | `include/lemo/catalyst/expressions/`与`modules/query/catalyst/src/expressions/`内现可构造节点、AttributeSet/ExpressionSet/AttributeMap；真实表达式工厂与`modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp`调用方 | 依赖1/2；Literal/AttributeReference/And只是第一消费者闭包，所有会被构建的派生构造/clone/native附件均由此owner覆盖，不允许未迁类shared_ptr桥入GC图 |
| 4. LP/PP与QueryPlan | `plans/query_plan.hpp`、`plans/expression_fields.hpp`、LP `include/lemo/catalyst/plans/logical/`、`modules/query/catalyst/src/plans/logical/`与PP `include/lemo/execution/`、`modules/query/execution/src/`中的节点字段/构造/复制（不与包0/1基础文件重叠） | 包3供表达式边；LP/PP owner可按家族并行，但共享QueryPlan caches统一一人负责。LogicalQueryStage/QueryStage非child plan、PlanExpression跨家族及SparkPlan tags不能遗漏；暂不解除back-link保护 |
| 5. 迭代/惰性/失败 | `util/iterator.hpp`、`trees/lazy_sequence.hpp`、`util/lazy_try.hpp`规划策略、best-effort规划缓存、AnalysisException/CheckAnalysis/HybridAnalyzer失败出口 | 与2–4统一内部表示；泛型非规划lazy不改。不能把永久失败语义或原始Task错误顺带改掉；未知插件payload不默认准入 |
| 6. QE与实际生产返回 | `execution/query_execution.{hpp,cpp}`、`cli/native_read_session.{hpp,cpp}`、`spark_task/native_rdd.{hpp,cpp}`、`spark_task/native_window_rdd.{hpp,cpp}`、NativeRead构建/prepare/lower实际调用方及observer根存储 | 依赖0–5；同一次切换完成返回Root、内部Member、实际失败缓存和不可变native制品交接。只迁happy-path QE或单个stage不构成闭合 |

包2–6不是可任意混用指针模型的长期中间态；同一AnyTreeNode/Ptr/虚接口的可构造闭包必须在隔离分支成批集成后进入生产。prepared工厂若先被原shared_ptr生产构造消费，可独立提交为准备工作，但仍明确是旧图，不能报GC已迁。首条真实证明消费者选 `CombineFilters → Filter/And → AttributeReference/Literal + 实际输入LP`，覆盖same-object无改写返回、ExpressionSet去重、throwable剩余谓词、Origin/tags和canonical；它是验收入口，不把Filter/And小环当作全派生家族或QE/AQE验收。

包1之后的children/view就绪队列：现QueryPlan等实际使用`all_of(children().begin(), children().end(), ...)`，两次调用不能返回两个Borrow vector临时值，否则iterator不属于同一容器。view的iterator必须自身持父pin与底层不可变容器身份，不引用临时view对象；同一孩子存储的两个临时view所得begin/end仍须合法配对，frame外拒绝。Unary.child等现const引用getter必须改为受检值/稳定view协议，不能返回临时Borrow的引用。该项与全派生家族切换同包，prepared旧图包和当前heap句柄包均不预先改此接口。

#### Tree字段切换合同（已确认，整图验证待完成）

包1已由主线程集成为`bd10b6d8`，本节不变更其实现或借用验证结论。下一包不能先给shared节点挂GC外壳：`AnyTreeNode`成为唯一managed基类，去掉`enable_shared_from_this`，所有可实例化派生节点在同一隔离快照使用真实受管分配。prepared旧图前置仍由独立owner完成；下面只定义其后接缝，不覆盖正在修改的Tree文件。

**实际字段而非镜像描述。** 建议`PlanningFields<Ts...>`实际只拥有`std::tuple<Ts...> values_`；构造只接已准备tuple的不抛移动，`Trace(visitor)`用`std::apply`逐字段调用封闭`PlanningFieldTraits<T>::trace`。准入同时递归检查tuple/vector/optional/pair及明确叶类型，未登记类型编译拒绝；Member调用visitor原生Trace，vector逐元素枚举，native叶无边。禁止另列一份指向隐藏成员的描述tuple再保留原成员。每一继承层各拥有一个实际fields状态，并显式先Trace基类、再Trace该层状态；最终节点不能另有未描述拥有字段。`const`节点逻辑不变性与mutable缓存分开，不能把cppgc写屏障需要的Member存储强制cast成可写。

描述tuple只保存内部表示：children为`vector<Member<const Base>>`，condition/project_list/plan/canonical cache同样按实际表达式或计划类型持Member。局部`Children=vector<Ptr>`仍是算法工作集，不能被字段trait接受。Origin、bitset及明确纯值缓存是native叶；现`once_flag`属于owner独占同步状态而非图边。QueryPlan七缓存、Expression canonical、PlanExpression跨族字段和QE lazy失败须分别列进其真实状态，不能因为基类Trace了children便跳过。开放`std::any`和任意producer闭包不在准入域内。

**固定cppgc对native存储的限定。** 已核V8 `8ab91836885699b9ef686c3a30df4778501ef7d1` 的`test/unittests/heap/cppgc/member-unittest.cc:627–637`：上游真实测试构造`std::vector<Member<LinkedNode>>`，并验证off-heap slot首次关联heap后，跨heap重新赋值必须失败；`src/heap/cppgc/pointer-policies.cc:44–64`同时要求同heap及创建线程。这证明Member可存在native存储，不证明vector或native多态entry自动可追踪。父对象Trace须直接遍历vector并对每个Member调用`visitor->Trace(member)`；native entry由父Trace直接调用`entry->Trace(visitor)`再逐边枚举。不能用`visitor->Trace(native_entry)`或`TraceMultiple(native_vector.data(), ...)`冒充支持：`include/cppgc/visitor.h:143–177`这两个泛型入口要求managed布局并执行对象构造状态核查。

`include/cppgc/internal/write-barrier.h:244–269`对cage外slot返回无barrier，因此上述native backing候选严格限定现Host的atomic full-heap模式，且不开启generational GC；ABI编有`CPPGC_YOUNG_GENERATION`并不等于运行时已开启。`heap-handle.h:39`默认false，`heap.cc:181–188,224–228`只有显式EnableGenerationalGC后才启用；现Host只选atomic marking/sweeping，未调该入口。不能据此承诺增量/并发/分代模式下native容器写屏障正确；若以后改变模式，须先接成熟managed backing/正确barrier协议并验证，不能只沿用本trait。所有store入口仍在release构建显式核同heap，不能依赖上游debug断言；GC前准备期间靠输入帧pins，native中间Member自身不是根。

native叶准入继续逐型取证。[planning_native_values.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/planning_native_values.hpp)已对固定DuckDB LogicalType、Value、TypeAnnotations及嵌套字段实施精确资格与自有载荷规范化，未知扩展/用户附件不因同type id自动准入；Origin文本/stack亦归自有复制。这里不再把实际已有的资格接口写成尚待首次实现，也不将本次两IT外推为所有native值域运行验收。

**children和引用getter。** 建议公共`Ptr=PlanningBorrow<const Base>`、`Children=vector<Ptr>`，`virtual ChildrenView children() const=0`；`copy_with_children(Children)`/Rule仍接受局部Borrow算法值。`PlanningChildrenView<const Base>`只持父Borrow和不可变Member存储地址，提供size/empty/index/begin/end，index与iterator解引用按值返回Borrow。iterator自身保存父Borrow、storage身份和index，不保存view地址；复制/移动/比较/步进/解引用先核活帧，再读storage，比较核同一底层容器（不能比较不同pin token）。同一对象两次`children()`的begin/end可配对，异容器不可配对；临时view析构不影响iterator。采用forward iterator即可覆盖当前any_of/all_of、range-for和vector范围构造，不预先承诺随机访问或可写reference；`operator*`的reference类型就是Borrow值，禁止导出Member引用。`Unary.child/Binary.left/right/Ternary/Quaternary`按Ptr值返回；AnyTreeNode.display_children/inner_children、Alias.child、BaseSubqueryExec.child、QueryStage.plan/canonicalized_plan及LogicalQueryStage两计划getter须同期改为Borrow值或等价稳定view。当前`tree_node.hpp`的contains_child/display_children和`query_plan.hpp`的children_resolved已证明两临时view兼容是实际要求。

**self与隐式调用帧。** 建议仅树基类可调用受限`CurrentAccess::local_self(const PlanningHeapObject&)`，从包1 TLS当前frame取得access，先验证同线程/活帧，再用native对象登记核同heap和真实对象身份，最后登记帧pin并返回const Borrow；无帧、错owner、构造尚未发布对象均拒绝。不提供公共raw pointer或任意reference转Borrow入口，也不靠shared_from_this或在对象中保存Access/Root/Borrow。`self()`只经此入口；受检cast/identity替换原`.get()`的类型转换/指针集合键，普通值比较仍保持fast_equals/semantic_equals原语义。节点工厂及规则必须已处于显式Host/Dispatcher invoke，CurrentAccess不能悄悄创建heap/延长frame。

**typed tag的生产闭包。** 建议`TreeNodeTag<Local>`绑定封闭`TagCodec<Local>`，codec公开Local、内部Stored及prepare/store/load/trace/copy；节点实际map为name到独占native typed entry，entry只拥有已准入Stored tuple并提供虚Trace/clone，绝不保存Local Borrow、Root、任意std::any或shared图。图Local在GC前逐项转同heap Member，读出逐项转帧Borrow；native entry的分配/clone可抛但在map提交前完成。`set_tag_value/get_tag_value/unset_tag_value`保留名字与类型不匹配的明确失败，owner内读值不返回entry/容器引用。copy_tags_from先检查目标任意tag非空则完全不合并；空目标先完整clone源entries，成功才一次提交，复制的是Member身份边而非深克隆节点，失败目标不变。实际必迁`Project::hidden_output_tag`（Attributes向量，resolve_natural_and_using_join.cpp:91写，basic_logical_operators.cpp:34读）与`processedJoinCondition`（push_extra_predicate_through_join.cpp:21,44,88附近，Expression单边）；后者防规则重复执行的semantic_equals比较及前者存在空向量的含义均保留。仅支持标量tag不构成这个包完成。

**prepared工厂与首个可构造闭包。** 复用prepared组的校验顺序和native载荷；工厂`make_node<T>(CurrentAccess&, PreparedInput)`先完成Origin/arity/null/类型与同heap检查、所有容器/载荷分配，将局部Borrow转Member组成实际fields tuple，输入pins持续到`Access.make_local<T>(move(gc_args))`成功发布。GCArgs准入递归封闭，最终构造及整条基类链仅不抛移动；不把原shared节点或shared children存入native附件，make_shared不再构造任何迁移节点。clone/with_new_children/canonical路径走同一工厂，原生Literal值附件须证明无规划引用；全局Literal静态shared实例改Host缓存根。

首个真实规则闭包仍为CombineFilters，但不能只迁Filter/And：输入的具体LP叶、AttributeReference/Literal及其父链、Alias/表达式集合、Filter条件/输出字段和会参与canonical/clone的实际节点都必须可由该工厂构造。模块构建中其余同一Ptr家族的具体派生构造/签名也须在隔离分支同期切换或明确保持该分支不可集成，禁止用legacy shared桥维持编译。跨族PlanExpression使表达式、QueryPlan、LP、PP并非四个可独立上线的heap岛；第一规则闭包是验收入口，不是免除余下可构造节点的依据。

| 同期负责人 | 必须随共享基座修改的真实接口/状态 |
|---|---|
| Tree共享基座 | AnyTreeNode managed继承/Trace，tuple字段准入与typed entry，children view/iterator、self和ref identity；trees_test真实派生夹具，禁止新增无消费者shadow树 |
| Expression | 全派生prepared工厂/child getter，AttributeSet/ExpressionSet/Map的Borrow局部键，canonical Member，Literal Host缓存；PlanExpression与subquery plan字段和类型转换与LP/PP协同 |
| QueryPlan与LP | 七个lazy缓存实际状态/Trace，expression_fields读取不泄Member容器，所有LP copy/输出映射/非child字段；Project hidden_output和Join processed tag的分析/规则读写消费者 |
| PP | SparkPlan继承/clone、表达式和LP tag、BaseSubqueryExec/QueryStage getter与非child plan、物理子查询以及stage缓存；保持现回链拒绝保护 |
| QE/生产入口及lazy | 阶段getter外部Root、内部Member，observer registry根替换，规划Iterator/Sequence显式捕获状态、LazyTry失败记录；native制品与图对象边界不保legacy shared图 |

上述共享字段/TagCodec/CurrentAccess/view公共接口与真实家族已分工集成，不再是尚未编码的提案。验收仍须覆盖跨临时view的iterator、失效frame拒绝、tag隐藏边Trace/复制原子失败、self同identity及未发布构造拒绝，再覆盖真实规则与QE两类源环；局部类型或小环不能代替全字段漏边检查。

#### 共享基座的源码责任与接缝

整图隔离分支基线采用主线程当前集中验证**终态之后**的固定main，包含已审包1、同owner生产包及prepared旧图完整前置；不从本提案分支直接复制旧Tree覆盖prepared改动。先cherry-pick必要owner修订再分派，同一分支集成各族不可构建的中间提交只供协作，不进入main；最终一次完整构建快照须同时闭合所有共享虚接口与生产返回。

| 文件归属 | 直接实施内容与公共接缝 |
|---|---|
| Tree共享负责人新增`include/lemo/catalyst/trees/planning_fields.hpp` | 实际`PlanningFields<Ts...>` tuple、封闭`PlanningFieldTraits`、Member与明确容器逐边Trace、字段copy；没有旧shared图适配器，也不预先放行未知leaf |
| 同负责人新增`planning_children_view.hpp` | `PlanningChildrenView<T>`与forward iterator；构造仅Tree/字段存储可调用，父pin+const storage身份+index，value_type/解引用为Borrow值，跨临时view同storage配对 |
| 同负责人新增`planning_tags.hpp` | `TreeNodeTag<Local>`/`TagCodec<Local>`、独占native entry实际Stored tuple、prepare/read/clone/Trace；两个实际图tag与LP/规则owner同期接入，禁止只交空codec框架 |
| 同负责人修改`execution/planning_heap.hpp/.cpp` | 仅受限CurrentAccess self/当前frame校验接缝和必要friend；沿现Host/分配ConstructionScope，不增heap、通用raw-pin或invoke结果通道 |
| Tree切换批次才修改`trees/tree_node.hpp` | AnyTreeNode唯一managed基、各层实际fields/Trace、view虚接口、self、tag copy、factory/copy_with_children；与prepared负责人串行解决同文件，不在其当前包预改 |
| 真实验证归现有`modules/query/catalyst/tests/trees_test.cpp`及heap test | 改现真实派生夹具与规则消费者；父view临时寿命/错容器/frame失效、hidden tag Trace/原子copy、构造触发GC与self发布门禁；不新增shadow节点证明生产已迁 |

**需要先统一的factory精确形状。** 推荐每个具体节点`T`私有声明`struct GCArgs`与`static Prepared prepare(Access&, PublicArgs...)`；`Prepared`只在工厂实现内拥有GCArgs及输入pin guard，不作为public返回类型。唯一受审`NodeFactory<T>::make(Access&, PublicArgs...) -> PlanningBorrow<const T>`是该节点friend：调用private prepare，在GC前处理可抛校验/分配，然后调用既有`Access.make_local<T>(std::move(prepared.args))`。`GCArgs`具有public不抛move、删除copy，内容只能为该节点/父链封闭fields；它的类型本身private，任何public API均不交付实例。保留现`make_local`的`is_nothrow_constructible<T, Access&, GCArgs&&>`门禁，故`T(Access&, GCArgs&&) noexcept`需是public构造函数，但其**准确参数类型private且无公开产生途径**，不用通用模板构造或可获取的公共passkey规避门禁。cppgc经模板推导可调用public精确构造，无需friend cppgc内部模板、不改上游allocation机制。

此设计不提供独立的可二次消费构造token：caller只拿到Borrow，Prepared/GCArgs不返回；friend工厂局部prepare一次、move一次，构造后不再使用moved args。GCArgs没有public默认工厂、转换构造或提取函数；不抛构造只移动fields并链式调用各private prepared基类构造，不执行“检查是否已消费再抛错”。`PlanningHeapObject`仍由原ConstructionScope核受控分配，不能让用户stack/new构造managed对象。若需将不同节点的prepared基类状态组合，由具体节点friend内部使用private父链prepared入口，不能把完整Prepared与guard传入GC构造。private类型/访问控制不能证明恶意friend正确，factory实现必须逐节点受审；这比公开token后声称一次性安全有明确更小的权限面。

NodeFactory不是无消费者通用框架包：第一份实现须与Literal/AttributeReference/And及实际输入LP/Filter工厂同snapshot落地；Tree基座负责人拥有factory准入协议，各族负责人拥有其private GCArgs/prepare/构造和所有new/make_shared/clone调用替换。上述新增头可先在隔离工作区准备，但Tree/Expr/QueryPlan签名切换等主线程建立整图分支并完成文件分工后才编码；本轮仅提交可实施合同。

#### 整图隔离分支的共享基座实施状态

共享基座已在`codex/planning-graph-tree`的`4104e893`及后续同包修订开始实际切换；这是全图隔离开发快照，**未构建/测试、不能独立集成main**，不将现main的原句柄验证认证为本次Tree切换通过。AnyTreeNode现在唯一继承真实PlanningHeapObject；TreeNode::Ptr为Borrow、FixedArity实际tuple存Member children、getter返回parent-pin view，Origin按纯值返回。tags从std::any变为typed独占entry，实际Stored字段由PlanningFields承载，Trace从父直接枚举；copy先完整clone后提交，非空目标仍不合并。

现同包新增`Access::host_service<T>(std::string native_key, factory) -> Borrow<const T>`：type+key限定同Host服务身份，miss即时执行factory(access)，不存producer/captures；key先预分配pending，异常/递归/空返回撤reservation，成功后仅同一root registry登记Service角色。服务Persistent不计外部Root/borrow、不持Control；Lifecycle stop在原callback/lease/root已终结后先撤service键和根，再atomic full GC核live0。因此Literal/VirtualColumn/Lambda等身份服务可以同Host复用，跨Host独立，不用globalRoot/每次新建代替。host_service的factory仍在mutator门禁内，finalizer/native cleanup不能重入；原NativeRead/AQE限定路径已运行，整个服务/全图合同仍须同快照验收。Access::dispatcher沿同Control/checked frame提供无close native lease，只供外部Failure等envelope，不能放进managed字段。

四个新增头已具实际实现：`planning_fields.hpp`包含封闭字段递归Trace/pin、NodeFactory、FieldRead与FrameLocal；`planning_native.hpp`提供未知默认拒绝的validate/QualifiedNative；`planning_children_view.hpp`提供父pin/稳定storage身份forward iterator；`planning_tags.hpp`提供Borrow图tag、递归vector及明确纯值codec。FrameLocal只保存native Stored及weak stamp，所有复制/移动/读取/消费核同一活frame，load先逐Member pin再copy，GCArgs消费只move。unordered容器保原hash/collision机制，policy必须显式资格；不同步引入TraceClosure或开放lambda字段。

heap同时实现CurrentAccess、weak frame stamp、原生record完成阶段与官方GarbageCollectedMixin视图。仅MakeGarbageCollected正常返回后标completed；self拒构造中对象。Mixin local通过本heap completed对象的原生有序地址索引，定位候选地址之前最近的分配起点，再仅对该可信canonical对象做一次dynamic_cast并精确匹配候选地址，绝不先对foreign Member指向对象作cast或解引用。已有GC-base布局门禁保证canonical对象位于分配起点，各存活分配不重叠，因此合法内部Mixin视图也能定位到所属对象。索引节点在ConstructionScope进入cppgc分配前预分配；MakeGarbageCollected与布局校验成功后用C++17 node handle无分配发布，构造中或布局拒绝的对象不进入索引，析构同步撤销索引。索引不增加Persistent或对象身份权威，收尾核索引为空；Persistent registry始终仅存canonical PlanningHeapObject。Borrow协变只允许指针可转换的向上/加const，跨view身份比较canonical对象。成熟机制固定源码为V8 `8ab91836885699b9ef686c3a30df4778501ef7d1`的`garbage-collected.h:80–101`、`trace-trait.h:119–122`以及`garbage-collected-unittest.cc`/`member-unittest.cc`的多继承Mixin夹具；没有复制GC header私有状态或修改collector。

外线程普通invoke在atomic collection期间沿原Control/原executor等待GC后执行，owner finalizer/atomic pause/native cleanup重入仍立即拒绝，跨owner调用仍拒绝。该接缝不新增cleanup/settle入口：外部admit先计入原admitted，再在同collecting标志的condition variable等待，防止GC预留准入与实际入队之间被普通callback抢先；计数同时阻止close。owner GC task退出前RAII撤collection标志并唤醒，故后续callback即使早于外部collect调用者唤醒也可nested invoke/Root reset；原外层finish只减一次计数并幂等清标志，兼顾enqueue前异常。它到达前旧collection仍占admitted，新collection不能开始，因而不会误清下一轮标志，不需generation/第二状态权威。新增CollectionGate测试覆盖外invoke阻塞、GC后同帧借根/重入/撤根与后续collect/close，原owner拒绝域保留；本次实现和测试尚未运行。

外部native Submission的来源核验沿原exact对象相等合同，现共享基座提供`PlanningObjectIdentity`及`Access.identity_key(Borrow)` / `matches_identity(key,Borrow)`，不是plan id、结构hash或新的图引用。每个native ObjectRecord在首次发行时延迟创建唯一空IdentityCell（只在已完成owner帧、placement以外分配），record独占其shared所有权，key只持weak marker；cell不含GC地址、record/state/Control/frame回指，也无解引用或回Borrow/Root入口。记录终结后key失效，控制块身份防止同地址新对象的ABA误命中；匹配不分配、先核liveowner/mutator及canonical completed同heap对象，合法empty/null返回false，null发行明确拒绝，foreign key对本heap对象false但foreign Borrow仍拒绝。key逃逸不保对象或heap，任意线程销毁只处理native弱引用；不开放generic invoke图结果或managed字段资格。实际跨帧/GC、cast/mixin、foreignHost、根撤销/新对象及native key寿命测试已补，尚未运行；PP/observer原source-pointer适配由其owner接入，本模块不改其生命周期。

native资格接口已在`4551d2ab`进一步落实`prepare(T)->T`前置规范化和非nothrowmove附件的准备期独占backing，既不伪标AnnotatedType等原T移动不抛，也不按最终pointee类型豁免外来shared控制块。Tree的`prepare_origin`对sql_text与stack_trace内容建立自有shared分配，capture_origin和SQLQueryContext构造都调用；新增实际Root藏在外来附件deleter的反例覆盖该接缝。`Access.identity_hash`及显式BorrowIdentityHash/Equal仅为帧内集合提供受检canonical对象身份，不暴露raw对象或建立新根。

通用view现归heap所有的`execution/planning_member_view.hpp` / `execution::PlanningMemberView`；Catalyst的`PlanningChildrenView`只是alias薄头，heap不再forward声明或friend任何Catalyst类型。Tree self与metadata检查沿自身继承的protected `local_self<T>()`，generic view构造仅friend PlanningHeapObject，保持原parent-pin/storage/index与完整帧校验，不新增raw入口。`PlanningHeapObject::member_view`为非Tree真实managed RDD/Failure等提供同一protected view接缝，构造仍不公开；拒绝临时vector传入，以免存储早于view销毁。CurrentAccess::get不创owner，返回当前帧门面；门面失效后不可访问，现Access沿原shared frame表示，失效门面若显式逃逸可暂保native Control（不计roots/borrows、不阻显式close），Borrow/stamp均为weak。Tree多变换已对接deferred包的真实PlanningSequence/PlanningClosure：MultiRule返回optional序列，MultiCondition为受管闭包，递归provider/map/flat_map捕获全部经tuple codec存内部Member，不再持久捕获Borrow/std::function；普通同步Rule/Condition仍仅在调用栈执行。原lazy测试的共享同步生成cache也改为显式受管状态，新增真实序列State Root跨GC/新帧继续和旧Borrow捕获拒绝测试；这些尚未执行，不外推其它iterator/lazy或全家族完成。Expression/LP/PP/QE的同快照闭合由其owner继续完成。

#### 全家族采用的声明与准入约束（共享接口已实现）

以下声明属于`lemo::catalyst`（heap已有类型仍在其现execution命名空间，调用方按现include引用），不另加Member包装别名。`Access`下列缩写专指现`PlanningOwnerAccess`，非新类型。NodeFactory实现放`planning_fields.hpp`；实际节点private prepare可沿prepared前置的具体参数顺序，不要求统一公开Prepared布局。NodeFactory优先接受exact private GCArgs直接返回，也严格接受private wrapper.args为exact GCArgs并带局部guard的形状；无guard的新节点不另包wrapper。

```cpp
// trees/planning_fields.hpp
// 默认未定义：未知类型不得通过准入。
template<class T> struct PlanningFieldTraits;
template<class... Ts> class PlanningFields {
public:
    explicit PlanningFields(std::tuple<Ts...> &&) noexcept;
    template<std::size_t I> decltype(auto) get() &;
    template<std::size_t I> decltype(auto) get() const &;
    void Trace(cppgc::Visitor *) const;
private:
    std::tuple<Ts...> values_; // 唯一实际存储，禁止镜像原字段
};
template<class T> struct NodeFactory {
    template<class... Args>
    static PlanningBorrow<const T> make(PlanningOwnerAccess &, Args &&...);
};
// 每个T：friend struct NodeFactory<T>; private GCArgs/Prepared/prepare;
// public: T(PlanningOwnerAccess &, GCArgs &&) noexcept;
// Fields.get仅在节点内部读真实Stored，公开getter转换为Borrow/view/纯值。

// trees/planning_children_view.hpp
// T可以是const Base；存储就是vector<Member<T>>，无Borrow字段。
template<class T> class PlanningChildrenView {
public:
    class const_iterator; // forward: value_type/reference = PlanningBorrow<T>
    std::size_t size() const;
    bool empty() const;
    PlanningBorrow<T> operator[](std::size_t) const;
    PlanningBorrow<T> front() const;
    PlanningBorrow<T> back() const;
    const_iterator begin() const;
    const_iterator end() const;
    // 构造仅Tree共享基类friend可用，要求父Borrow与存储均属同一对象。
};
// TreeNode<Base>::Ptr = PlanningBorrow<const Base>;
// Children=vector<Ptr>; virtual PlanningChildrenView<const Base> children() const=0;
// Ptr self() const; virtual Ptr copy_with_children(Children) const=0;

// trees/planning_tags.hpp
// 现TreeNodeTag<T>迁此头；Local为算法值，Stored是封闭内部图表示。
template<class Local> struct TagCodec; // 默认未定义
// 每个显式codec必须具有：
// using Stored = ...;
// static Stored prepare(PlanningOwnerAccess &, const Local &);
// static Local read(PlanningOwnerAccess &, const Stored &);
// static void trace(cppgc::Visitor *, const Stored &);
// static Stored copy(const Stored &); // 可抛native分配，提交前完成
// AnyTreeNode保set/get/unset_tag_value、copy_tags_from原方法名/optional语义。

// trees/planning_native.hpp
// 由附件owner显式specialize；validate必须拒绝未知动态类型/附件域。
template<class T> struct NativeQualification; // 默认未定义，无safe=true后门
// specialization: static T prepare(T); // 重建自有native backings/控制块
// specialization: static void validate(const T &); // 不合格抛明确unsupported错误
// specialization需要源码证据且不能只验证对象指针非空。
template<class T> class QualifiedNative; // 只含T；private构造，无任意unwrap修改
// get() const返回const T&；wrapper move真正nothrow，copy能力随T。
// T非nothrowmove时，qualify准备期独占unique_ptr<constT>，GC构造不搬T。
template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&);
// validate发生在GC前；不抛move不等于validate通过或图封闭。
```

`PlanningFields`构造仅在实际Ts/tuple不抛移动时存在，不能在noexcept构造里执行可抛copy。FieldTraits逐边覆盖Member及受审容器，纯值和native叶逐型准入，未知shared_ptr不通配；QualifiedNative须由其owner审定来源。NativeScalarFunction/Callable及持Literal default的NativeAggregateDefinition已是实际managed协作者，使用Borrow/Member，不能把开放base包装成shared native叶或仅按动态名字放行。

受限self接缝由Tree基类friend使用，建议`CurrentAccess::local_self<T>(const T&) -> PlanningBorrow<const T>`，CurrentAccess无public构造/自由raw转借用。实现先取既有TLS活frame，再核对象native ObjectRecord的同heap与**完成发布阶段**；不能仅凭Base构造已登记判定安全。`PlanningOwnerAccess::construct`在cppgc::MakeGarbageCollected正常返回（即上游MarkFullyConstructed之后）更新同一native record为completed，再允许local_self；记录状态更新纯赋值不分配且不抛，不读cppgc内部header。发布外部/局部pin失败不回滚对象完成状态，该对象仍是正常可GC对象。构造内self拒绝；现native ObjectRecord登记/析构与ConstructionScope保持原职责。

owner方法内需要当前Access时用受限CurrentAccess提供的受检按值access（不存到字段、不创建新frame）；NodeFactory显式传access，普通规则可调用`NodeFactory<T>::make(CurrentAccess::get(), ...)`的准确重载应由共享基座收敛为`make(PlanningOwnerAccess, ...)`或先具名局部access，不让各族各造TLS。为保持当前make/access引用合同，采用后者：`auto access = CurrentAccess::get(); NodeFactory<T>::make(access, ...)`。CurrentAccess::get只交付当前帧门面，帧退出后照包1失效，不延长帧有效期。

仍须在最终快照验收：帧复制/重入与失效副本、foreign/异线程拒绝、prepared失败与分配触发GC时保活、clone/cache/tag及真实规则身份、Iterator单次与Sequence replay、失败record/plan/cause、跨query子图根及取消迟到/末根回收。本次NativeRead和原AQE交接只覆盖其中实际生产路径；不代替全部UNIT、heap/失败合同、PG或长期cache验收，回链保护继续保留。

## 运行状态权威与尚未接线的边界

当前有两个不同的开关层：显式Spark入口在[cluster](../../modules/application/src/cluster.cpp)关闭`NativeBatchPreparationOptions.adaptive_execution`，因此尚未安装Spark AQE控制主体；既有[NetworkOptions](../../modules/query/runtime/master/include/lemo/master/scheduling.hpp)的`aqe_enabled`默认仍开启，[coordinator prepare](../../modules/query/runtime/master/src/query/coordinator.cpp)继续按该选项调用原EP AQE策略。`--aqe off`使这一prepare入口直接保留静态计划。不能把Spark wrapper关闭称为整个运行时AQE关闭，也不能据旧EP策略执行称新Spark AQE已迁入。

新控制主体接入前须确定唯一策略owner：原运行时继续拥有提交、Attempt选择、失效与安装；不能让新Spark控制器和旧AdaptivePlanState同时自主修改同一计划。现`prepare_revision/commit_revision`及`replace_unstarted_tasks`只支持尚未尝试且父依赖集合不变的安装；同组reader coalesce可作为候选，动态Join/Stage增删不能先行计入。该职责/安装扩大及前述规划图寿命仍须讨论，尚未实现；QueryStage成功引用也不能替代现generation当前有效性检查。

既有DAGScheduler拥有Stage运行状态/round/TaskSet，OutputTracker拥有Attempt选择和失效，Materialization发布完整selected输出后的generation与不可变ready快照。AQE阶段的result/error是规划阶段消费的完成通知，不是另一套Task/Attempt/generation或当前输出有效性账本。

当前受限Exchange/Future adapter只投影原owner确认的完整物化结果，原Completion是Stage publication唯一写口，不能自行宣告数据有效。generation/round、FetchFailed/取消、失效与释放仍由既有DAG/OutputTracker仲裁；本次原真实AQE交接通过不增加另一份有效性账本，也不认证尚未接入的完整Spark控制器。

实际核读既有`master/materialization.hpp`、`master/query/materialization.cpp`中selected验证/发布，以及`master/dag_scheduler.hpp`、`master/query/dag_scheduler.cpp`中round与TaskSet匹配；未据此宣称旧runtime已完整满足固定Spark机制。完整调用链及失效/取消/恢复专项仍待后续交接验证。

| 所属模块 / 待办或阻塞 | 影响与完成条件 |
|---|---|
| execution/exchange / Shuffle、Broadcast QueryStage具体类 | 具体ShuffleQueryStage及execution-local runtime/typed completion、actual reuse映射和原生完成observer已接入并通过限定验证，见[合同](#native-shuffle-query-stage-observer)。BroadcastQueryStage同模型节点/合格runtime/typed completion及完整策略分支已获下文限定集中验证；独立map-stage取消、完整失败/恢复、Broadcast生产source/runtime接线仍待完成，不能由节点夹具代替 |
| adaptive / AdaptiveExecutionContext | 已按固定源真实定义与stageCache消费实现owner内受管类型，session/qe、canonical subquery/stage两类缓存和shuffleIds均由同一图持有；单owner替代TrieMap并发访问，缓存first-writer保持原对象，不发布Completion或Attempt事实。首包及缓存命中/first-writer/查询隔离/Context↔Stage环寿命已获下述集中验证；QE原保留阶段夹具通过context Root保活，真实跨子查询控制器共享及第二类QE/context环、控制器实际消费者仍待后继，生产回链保护不变 |
| adaptive / AdaptiveSparkPlanExec与插入规则 | [阶段创建递归](#adaptive-stage-creation-translation)已在抽象源控制主体实现现有 Shuffle/Broadcast 分支，未默认安装；事件队列、成功/失败发布、Broadcast优先启动、逻辑stage替换、重规划/安装、失败取消仍未迁入；固定InsertAdaptiveSparkPlan源码已核读入口及资格，但未以抽象stage验收这些机制。按原模块完成后才能放行默认preparations/AQE |
| adaptive / TableCache、ResultQueryStage | 这两类 Stage 尚未实现；保留其独立lazy缓存与结果线程上下文/完成异常解包职责，不借Exchange基类模拟。先核对runtime/RDD及结果所有者再接入与验证 |
| execution/query ownership / PP→LP回链 | JVM GC允许PP→LogicalQueryStage→PP环；隔离迁移已采用Member，但完整源关系和长期根验收尚未闭合。SparkPlan.set_logical_link对普通树、表达式子查询以及EmptyRelation.logical保留字段中含typed LogicalQueryStage的输入在改动任何tag前明确拒绝；因此尚不能执行AQE重规划回链。先按[规划图生命周期约束](#planning-graph-lifetime)确定外部根与内部引用交接，覆盖第二种QE/context环和长期缓存，再启用该路径；不以全局弱化普通logical link换取表面无环 |
| planner / LogicalQueryStageStrategy | 固定源为独立策略，普通stage返回retained physicalPlan，Broadcast stage还参与三类Join选择且须先于普通Join策略。完整四分支策略已实现并配原Stage夹具、限定集中验证通过，尚未安装进生产AQE重规划器；复用现有DefaultLiteralFactory及同一JoinSelectionConfig快照，不把普通stage分支塞进BasicOperators或用hint替代广播Stage身份 |
| optimizer / LogicalQueryStage消费者 | 类型及统计桥已存在，但AQEOptimizer、运行阶段空/非空证明及PropagateEmptyRelation中的特定stage分支仍未接线。原规则按typed节点补齐、验证materialized/empty资格后关闭，不用node_name识别 |
| execution / 非阻塞诊断与结果接口 | collect/take/tail/iterator、指标和专用stage树排版未完成。按对应原模块和原生数据所有权补齐；不以它们全部完成阻塞其它主干接口推进，不将当前展示或空RDD夹具写成真实数据执行 |

## 测试与证据范围

[spark_query_stage](../../modules/query/execution/tests/query_stage_test.cpp)使用明确的抽象stage/物理plan夹具，覆盖stage id多态、叶边界、重复materialize委托但不自动发布、Some(null)、共享结果/错误引用、runtime统计裁剪与属性保留、不拷贝payload的快照读取、执行/清理委托、clone与reuse区别、同步失败留给事件owner、并发完整值发布，以及typed LP/PP视图、未完成生命周期回链的原子拒绝、统计回退/缓存失效、两类全局Aggregate、collectFirst与任一物化区别、未知/超大行数和repartition pattern。Hash类型资格字段仅作统计元信息夹具，不用于原生计算。

源码测试依据来自AdaptiveQueryExecSuite中的SPARK-30291（同步物化异常）、SPARK-47148（取消后不迟到提交Shuffle）、SPARK-33933（Broadcast先启动）、SPARK-42778（supportsRowBased）、SPARK-44040（全局聚合空输入）、SPARK-49979（失败计划再次collect仍失败）及Result/TableCache相关测试。旧报告只验证本页声明的抽象接口/统计行为；新增具体Shuffle/observer与网络断言已通过限定验证，见上节，未运行JVM suite。实际异步Broadcast与完整AQE重规划仍未验证；原真实AQE夹具的query取消已纳入本次限定交接，不能外推任意独立Stage取消；受限observer的file-backed单块失效重算已有上节具名证据，不扩成所有介质/恢复验收。

固定Spark Stage/ActiveJob另有运行回链，正常DAGScheduler cleanup会解除，但停服/onError不能由该证据推定同样闭合。具体源码、共享map反例及待确认的终态适配归[运行Stage/Job唯一owner](spark-scheduler.md#runtime-job-lifetime)。规划图本页门槛继续保留；运行环既不能随意weak化，也不默认要求由PlanningHeap管理。当前C++未建立该运行图，不以元数据析构样例放行。

`planning_failure_value.hpp`继续只描述原错误结构值与深复制Origin，不持plan/cause/eptr。实际[PlanningFailure](../../modules/query/catalyst/include/lemo/catalyst/analysis/planning_failure.hpp)已接入规划缓存及失败出口：actual AnyTreeNode/cause为Member，typed façade只在外部持显式Handle，原native错误仅经精确资格保存。原registered planning_failure_value、failure_record及native_materialization_failure夹具保留各自职责，不能相互替代；当前迁移版均待集中运行。未知派生/native错误不会自动降为分析错误，Task/Worker原协议不变。

当前共享PlanningClosure、PlanningIterator、PlanningSequence及规划LazyTry已接真实Member捕获/失败记录，PP的广播分区扩展也持真实Member映射、保原惰性limit；不再以未消费草稿描述这些源码。QueryPlanner仍使用单次共享Iterator，Sequence保持replay语义，两者没有互换；未知捕获或函数体隐藏全局根仍须逐来源审查，尚未完成全家族运行验收。

<a id="planning-materialization-future-proposal"></a>
### 规划物化 Future 与 Stage 共享单元（已接线，限定生产验证通过）

**状态与必要性。** 已批准合同落实为[MaterializationFuture/Outcome/Publication](../../modules/query/execution/include/lemo/execution/adaptive/materialization_future.hpp)和[普通 observer](../../modules/query/integration/src/aqe_observer/observer.cpp) / [source observer](../../modules/query/integration/src/aqe_observer/source_observer.cpp)，接入原Stage/NativeRead消费者；本次两IT验证了其受限生产接线，尚不认证全部Future单元与整图。原native optional<any>/exception_ptr可写cells及promise.set_exception已移除：Coordinator原catch-all可能交出携Root的规划facade，GC内部须存同一PlanningFailure Member，不能把facade塞回native promise或外部Handle。

**固定源依据与保留差异。** Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `QueryStageExec.materialize/doMaterialize` 仅委托，`ShuffleQueryStageExec.newReuseInstance` 共享原 result/error 单元；`ShuffleExchangeExec` 保留 lazy 提交、同 Promise、提交前后取消；`AdaptiveSparkPlanExec` 的 Future callback 排入 StageSuccess/StageFailure，之后才由事件消费者发布 Stage 单元，失败保原 Throwable，ResultStage 解除 CompletionException cause。root实际读取本地固定tar的三个完整源码并核 Git blob，分别为 `0a5bdefea7bc550e64f654cf51e8e1d379385dc2`、`31a3f53eb7191cc72288dc97eefc2573614e7ed6`、`07d215f8a186f7a9f02c4de1f87ab7b3a63ed254`。现有取证另覆盖 AdaptiveQueryExecSuite 的同步提交失败、提交前取消、reuse结果及真实子查询等待；未发现上游直接证明 C++ Future外逃/GC或Throwable对象身份的测试。C++现有重复幂等/相反晚到拒绝属于本地加强，不声称逐行照搬。显式 owner、Member、外部句柄是C++寿命适配，不是Spark原生API。

**实现保留两个原职责层次。**

| 层次 | 拥有的数据与读写边界 | 不可混淆的事实 |
|---|---|---|
| Submission outcome | 受管结果节点持封闭结果或同一 `Member<PlanningFailure>`；native promise只发布唤醒信号，不持规划facade。真实runtime/observer producer完成该层 | Future ready不等于Stage已materialized；保成功typed-null与pending区别，不加Stage once或再提交Job |
| Stage publication | 原Completion/AQE事件消费者仍是唯一写口；共享单元改可追踪内部字段，reuse共享同一单元，普通copy沿原fresh单元语义 | 接纳后才更新is_materialized/has_failed；不改变DAG、Attempt、结果发布或恢复权威 |

owner-local `MaterializationFuture` 仅借用 outcome 并读取纯native readiness，允许ready、零等待轮询和get_ready；pending时不得阻塞owner等待需要该owner派发的完成。外线程通过显式导出的 `MaterializationHandle`（Root outcome、同Control dispatcher、native readiness）等待；get经owner读取同记录，复用 `PlanningFailureHandle` 重抛原错误类型、参数、cause与actual plan identity。内部节点、闭包及codec只存Member，不保存外部handle/Root；native Task/runtime错误保原exception_ptr身份和显式来源资格，不改Task/Worker错误合同。

收回单元的任意public set/可写引用，仅保留原Completion写权；结果使用可扩展的封闭typed来源资格，当前MapStats由标准控制块的实际producer发证，核future与事件的同pointer及同control-block，不能凭any_cast或相同数值认定同一结果。未知插件结果/错误仍须显式适配，不把任意any/exception_ptr当native安全域。此处是规划结果元数据，不是Task行值编码，不新增codec、Shuffle物化、执行阶段、wire或库。

[终态错误适配](../../modules/query/integration/src/native_materialization_failure.cpp)对真实Coordinator/Task错误逐型保留原exception_ptr与完整对象：Cancelled、WorkerCapabilityError、NetworkError、RetryableNetworkError、WorkerBusy、DuckDBQueryError、ClusterQueryError及RpcStatusError；filesystem_error仅stock generic/system类别，future_error、ios failure及实际bad_any_cast/bad_optional_access按各自精确资格。普通规划capture仍将Cancelled/bad_alloc作控制流；仅显式认证的终态capture可记录Cancelled，bad_alloc仍不替换。结构化错误复用PlanningFailureSource同record；未知派生、nested payload或自定义error_category不自动准入，扩展须显式适配，不能把它们当正常支持域。外部FailureHandle先在owner导出原native eptr或无capture typed adapter，再在调用线程重抛，避免owner executor的future暂存携Root facade。

`MaterializationProducerGuard`属于实际外部source controller，持Root Outcome及同Control dispatcher；显式close或析构先在owner结算、通知signal，再释放根。普通外部invoke撞atomic collection沿同Control等待后执行，owner finalizer重入仍拒绝；不借release_native分配/借用GC对象。无error关闭用预先准备的Member关闭记录；有error关闭按实际来源捕获，不能以native marker或fallback冒充原OOM/typed错误。无法履行结算的OOM或被违反的扩展协议保持原错误并按明确终止合同处理，不能把漏适配的正常错误称为支持。GC finalizer不结算promise、不调listener、不复活根；活外部handle使close拒绝，最后根和lease退出后仍沿原OwnerLifecycle排空终结。

**范围、替代与验收。** 最小范围为 `execution/adaptive/query_stage_exec.hpp/.cpp`、`cli/native_aqe_observer.hpp/.cpp`、必要同模块类型/构建登记，以及原query_stage、native_aqe网络和NativeRead外部寿命场景；保当前Result/Broadcast/TableCache其它能力边界，不借此实现整个Future家族。直接拒绝规划错误或抛native marker会破原错误域/分类；保raw facade仍有Root环；改所有Task/Worker/runtime futures会扩大范围。建议方案只适配规划Future。

源码闭合范围已包括Outcome/Publication/局部与外部Future、实际Submission/observer、显式MapStats来源以及原消费者；剩余关闭条件是同一最终快照的完整构建、范围匹配回归和独立审查。原正常/NULL/重复/late/cancel/reuse断言继续保留，并已补同record/cause/actual plan身份、跨frame GC、逃逸Future、App先放、pending owner拒阻塞、双close、collection期间关闭及最后根回收断言。测试存在不表示这些条件已通过；尚无理由另起第二调度器或改Task/Worker Future。

<a id="planning-owner-executor-decision"></a>
#### 单owner规划访问边界（正式入口通过限定交接验证）

固定cppgc线程限制要求真实owner归属，不可仅锁住当前shared_ptr。当前native_read_planning::compile已将完整Connection/LP/Session/QE/to_rdd/lower同步派发到owner，继续返回NativeRDDExecution并沿现SQL异常映射交付。已核该入口返回的TaskComputationBase只保原生协议片段，实际AQE observer的PP拥有边由owner代理隔离；此结论限定当前生产组装，不替任意CompiledQuery闭包背书。

| 具体消费者 | 必要适配与保留合同 |
|---|---|
| NativeReadPlanningApplication / SessionActivation | 捕获实际LocalProperties、SQLConf与callsite，在owner上建立合法bootstrap/Session作用域；不能跨线程搬ActiveScope或把callsite替为executor栈 |
| QueryExecution logical/tracker及analyzed/optimized/spark/executed getters | 外部返回opaque root或值快照，真实引用和节点指针仅owner内访问；owner调用dispatch必须inline重入，不能向自身队列提交再等 |
| SparkPlan并发execute与HashJoin lazy属性 | 外围同步完成/一次发布可排队保持，但原12线程直接解引用API须迁移；operator->透明代理无法约束children/字段引用/lambda逃逸 |
| SQLExecutionRDD / NativeBatchRDD region | TaskContext内并发iterator及DuckDB执行保留原线程；受管region不得逃逸到Task/computation闭包，需转不可变原生执行描述，不把整个RDD直接托管GC |
| QueryStage future与SparkPlan子查询prepare/wait | 当前真实future是QueryStageExec::MaterializationFuture及原Shuffle runtime；迁移时完成值和opaque根交回owner，运行发布权威保持。SparkPlan子查询只有abstract update_result，尚无Concrete SubqueryExec future，不能将其列为现有迁移消费者；后续具体实现仍须证明不形成owner等待环 |
| cache及heap host | 当前NativeRead禁cache注册不能认证长期缓存；最后外部root/回调退出前非GC host不得Terminate，跨query只保可达子图 |

必须禁止三类等待环：owner等待需要自己处理消息的future；owner等外线程而该线程同步回调owner；外线程持应用锁同步dispatch、owner再取同锁。不能用全局串行锁承诺无死锁。这里具体确认的是规划图访问线程归属、外部opaque API、原生制品隔离和异步完成交接；collector依赖及heap关闭另按下节合同；不改Task/Worker调度/计算。

同owner入口、Root/Member、PlanningRDD制品与失败/Future交接已经在隔离源码贯穿，原NativeRead/AQE有上述限定验证。两类源关系、长期cache及全家族同快照验收仍是解除旧回链保护的门槛；不能以基础绿测或一个小环提前放行，也不新增第二shutdown/调度权威。

NativeReadPlanningApplication默认只持共享原生Runtime/Context及其服务，每次compile新建查询级PlanningHeapHost；catalog/hints/experimental/diagnostics在该查询owner创建并作为局部显式外部Root。advanced组装显式提供Host及同Host Roots时保留该指定域，不自动搬迁受管对象。caller只捕获原请求上下文，Connection/LP/Session/QE/to_rdd/lower在owner内执行；配置callback在owner调用并释放，其局部Borrow不存回外部。Session持真实Members及受控同Connection/SQLConf租约，不反持App/Root/dispatcher。lower只消费PlanningRDD局部view，成功出口seal后交同一native core和不可变制品；dispatcher没有close/collect/executor出口，也不创建跨owner同步桥。

observer不再使用legacy native registry、token索引或release_native清理GC图。外部FactoryEnvelope/ObserverEnvelope持实际managed Factory/State的Root与同Control dispatcher，managed字段只存Member；native Runtime保存原snapshot/generation事实及producer guards，Submission无回指。App facade可先释放，活factory/observer/Future根与leases继续保heap；close在根、借用、lease或admitted工作尚存时拒绝并保持可用。显式observer关闭先结算pending Outcome并由原Completion发布，释放producer根后才撤State根；最终停止仍只有原OwnerLifecycle一个权威。

固定依据为Spark 4.0.1 QueryExecution的查询级惰性规划、AdaptiveSparkPlanExec实例锁/物化事件队列、SQLExecution上下文捕获与ShuffleQueryStage物化。DAGScheduler EventLoop只作为共享调度状态串行化依据，不作为跨查询SQL规划串行化依据；C++同步调用采用close-drain、owner inline重入及显式根适配。Task/Worker错误和并发执行协议没有迁入GC。下面具名报告认证各自旧切片，不能替代本次view/core、Member/Future与原消费者的集中验证。

覆盖请求并发恢复、close排空/重入、observer独立实例/关闭及原恢复场景；不将其外推为成熟GC或完整AQE控制已完成。固定collector取证确认公开atomic marking/sweeping可用，但Heap析构不是全图终结；后续必须先撤所有根/消息捕获，在owner独立teardown安全栈边界回收并确认归零。后继已加入固定依赖配方及正式HeapHost。首轮测试缺完整类型include导致编译失败，已补头并静态复审；本轮未重跑PG，不沿旧PG报告外推当前制品正式入口全覆盖。

<a id="query-planning-owner-isolation"></a>
**查询间规划隔离（实现已修改，未运行验收）。** 默认SELECT与写入输入共用上述查询级编译入口，独立请求不再排入一个应用级owner队列；同次编译的准备子查询、Session/QE、RDD元数据和AQE观察者仍属于同一域。Runtime持不可变实例配置，每次编译独立Connection；Context的RDD/Shuffle编号使用原子分配，LocalProperties沿既有线程上下文捕获/恢复，原生服务不保存规划根。没有新增执行阶段、wire协议、调度器、跨heap引用或长期缓存注册。

局部Host facade在compile返回或失败展开时释放；construction和协作者外部根按作用域撤销，返回制品的factory/observer/Future通过既有Root/dispatcher lease继续保留原Control，最后持有退出才由原OwnerLifecycle排空终结。一次编译的取消或失败不关闭其他域或共享Runtime；不把整个Task/Worker执行迁入owner。每个仍存活的域保留独立heap/线程，其总量随现有查询/结果/观察者生命周期变化；本次没有新增规划线程池或heap配额，也未测量吞吐、延迟和资源开销。

固定依据为Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`QueryExecution.scala`的lazyAnalyzed/lazyOptimizedPlan/lazySparkPlan/executePhase，`LazyTry.scala`的包装实例初始化锁，`Analyzer.scala`的AnalysisContext ThreadLocal，`AdaptiveSparkPlanExec.scala`的实例lock、withFinalPlanUpdate及查询级AdaptiveExecutionContext，以及`SQLExecutionSuite.scala`的并发查询和fork-join用例。保留差异是standalone cppgc每heap单mutator，因此以每次编译独立owner适配；没有声称完整迁移Spark的所有并发机制。

本项完成条件及断言依据：阻塞一个真实配置owner回调时，另一写入输入编译与先前查询factory仍可完成；取消阻塞请求后独立制品有效；失败保留SQLSTATE且下一请求可编译；释放App后factory及Shuffle observer仍可使用原域，最后制品释放不再保留Runtime。前两项依据上述Spark查询/实例隔离，其余沿本节Root/lease及错误合同。配套源为`native_read_planning_test.cpp::independent_query_planning_owners`与既有`application_release_keeps_actual_observer_owner`，原advanced同Host及foreign-root拒绝断言继续保留。按用户要求未编译、未运行测试或文档检查；真实并发、AQE完成/取消/迟到事件与正式PG入口的运行验收仍待补，不能用测试源码或旧报告宣布本项通过。


<a id="planning-collector-dependency-proposal"></a>
#### 成熟collector依赖与owner heap宿主（基础已验证，整图未完成验收）

新增固定V8 standalone依赖及终结类型合同已获批准，正式配方、C++17/RTTI/SDK适配、真实库与宿主验证均见[唯一heap-host合同](#planning-heap-host)及其实际collector工作区报告；不再作为待确认或尚未构建的提案。报告仍保留原artifact路径，主线程仅迁移小型证据到main的对应runs路径，不复制build/依赖大制品。后续TreeNode、typed payload、lazy及失败缓存迁移按[贯穿接口提案](#planning-graph-api-proposal)推进，不把基础验证外推为完整规划图回收、生产cache或AQE控制已完成。

executor捕获释放合同新增修复（已实现，集中r2中planning_owner_executor通过）：packaged_task完成发布不保证其callable已析构，因此invoke将真实请求存一次性unique_ptr，owner执行时移入局部作用域，正常返回/异常展开先销毁捕获，再发布future结果。future共享状态仅余空请求包装及原返回值/错误，不将请求捕获留到caller释放。测试源覆盖move-only捕获的成功/原异常/close期间inline路径与析构线程/完成顺序；不提前认证heap关闭hook。依据固定Spark EventLoop与本机libc++ future的callable/完成共享状态合同，未改Task并发。


### AdaptiveExecutionContext 受管迁移首包

实际重读固定Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 AdaptiveSparkPlanExec.scala 中 AdaptiveExecutionContext（当前raw源894–907），以及createNonResultQueryStages:553–584的canonical key查找/再次getOrElseUpdate、reuseQueryStage:663–669。共享范围为同一查询及其子查询，key为实际canonical PP，cache只保first-writer计划对象，shuffleIds只记录观察到的原ID；不能成为物化成功或Stage有效性的新权威。对AdaptiveQueryExecSuite的stageCache词项检索未命中，未据此宣称上游没有复用覆盖，也未运行JVM suite。

C++首包新增同名类于原spark-execution owner，真实Session/QE和缓存key/value全部Member，容器参与统一Trace；NodeFactory.prepare先验证实际QE/session身份与heap成员，再不抛构造。没有native Root/dispatcher/TLS句柄回持图；canonical key用真实fast_equals，不用展示字符串。原并发TrieMap适配为已确认的owner串行访问，首次登记返回原值；当前使用可追踪向量保存canonical键值，未声称大缓存性能，后继可在同一权威内增加非拥有索引。DuckDB Task原并发和Stage物化publication不变。

原QueryExecution保留阶段夹具现从context Root跨帧/GC取得同一QE/session，保全部原阶段缓存/不重算断言，新增shuffle ID去重/存活、空cache miss、非canonical/空值/错Session拒绝。此实现及夹具尚未构建/运行；完整两类cache实际命中、equivalent canonical key、同查询子查询共享、无根QE/context环及控制器接线仍在本owner后续队列，不能据空cache与root保活宣称AQE闭合。下一完整工作包为cache实际消费者与LogicalQueryStageStrategy/回链生命周期，随后集中构建、范围匹配测试与模块边界检查；不以每个提交触发回归。

Context缓存实际对象夹具已补：以原ExchangeQueryStageExec/BaseSubqueryExec派生元数据对象，核不同但fast_equals的canonical键命中、两cache保首次实际对象、独立查询不共享、插入不发布materialization；以Context↔Stage Member环验证跨frame/GC保活、Context Root→Stage Root交接和最后撤根回收。所有对象禁止任务提交/取消及假物化，Stage生命周期计数只用于回收断言。此证明范围是cache环及持有的QE/session，不替代尚未实现的AdaptiveSparkPlanExec→Context→QE实际控制器环。首包与此夹具将集中验证，当前尚未构建/运行。

Context/cache集中首轮在源码编译阶段停止、零测试执行（runner标签environment-failure不作为环境归因）：QE.session为私有访问器，context身份校验现通过限定AdaptiveExecutionContext友元保原封装，未公开通用getter；原保留阶段夹具从Context取回基类QE后显式cast原Query派生类型再读原prepare/planner计数。测试构造时用原Session实参核两者身份，不绕过prepare身份检查；原阶段不重算断言保持。首轮报告 `20261125-aqe-context-cache-lifetime-r1/report.json` 保留，待同组选项重验。

新增实际缓存对象/等价canonical key/首次对象/独立查询/无假publication、Context↔Stage环跨GC/Root交接/末根释放，以及原QE阶段保活和不重算断言通过。首轮新增访问控制/基类fixture编译失败报告保留；本结果只证明受管context基础，不证明生产AQE安装、真正控制器QE环或跨子查询cache接线，未新增独立审查。

下一公共消费者依据已实读固定 LogicalQueryStageStrategy.scala 全文（33–60）：顺序为带Broadcast stage的等值Join、单列null-aware anti、一般Join，最后才是LogicalQueryStage物理计划返回，且须先于普通Join策略。现BroadcastQueryStageExec缺失，BroadcastExchangeLike亦明确缺真实relation/completion/submission/cancel角色。不能只迁普通stage分支并宣称该策略完整；下一工作包先核并接Broadcast stage及其原future/复用/publication交接，再迁完整策略。继续复用已确认的受管outcome/显式外部句柄，新增runtime合同如需扩展原权威或核心方向，按AGENTS先讨论；不默认放开受保护back-link。


### BroadcastQueryStageExec 首包：节点与受控 runtime 协作

实读固定Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e QueryStageExec.scala:223–249、BroadcastExchangeExec.scala:43–109及relation/completion future定义：接受真实BroadcastExchangeLike或ReusedExchangeExec；提交/取消/运行统计交原Exchange，复用重映射output并共享publication。另核AdaptiveQueryExecSuite的findReusedExchange（161–165）和SPARK-33933广播优先启动（1826–1849）；当前未实现控制器启动顺序，不用本包宣称该suite语义完成，未运行JVM suite。尝试BroadcastExchangeSuite路径未找到，不据此称不存在专属测试。

本包沿既有ShuffleQueryStage适配新增BroadcastQueryStageExec及BroadcastExchangeRuntime：runtime只有被调用时接收owner局部Borrow，字段为经exact concrete资格认证的native provider；不持Root/Control/PP。prepare先核真实Exchange角色及runtime signal与同一managed outcome来源。重复materialize仍委托原runtime的幂等提交，不加第二个once/job登记；submit signal只是唤醒，AQE completion在ready后核同一NativeMaterializationResult backing及现有受审NativeBroadcastPayload类型，再写原publication。等值但独立结果、错payload域、pending及失败后晚成功均拒绝；失败保原PlanningFailure/cause身份。clone共享source outcome但重置publication，reuse共享同一runtime/outcome/publication并保实际Broadcast和输出属性。没有新wire、serde、EP Stage、Attempt或输出账本，DuckDB Task并发不变。

原QueryStage夹具新增实际BroadcastExchangeExec与source-issued native provider/outcome/producer对象，覆盖无提交构造、重复提交单job、ready不等于publication、reuse/clone/canonical/改名输出、相等伪结果/错payload/错source拒绝、typed失败共享、取消reason、同步提交失败及native control-block资格。它们仍是元数据/协作夹具，不实际创建广播表或执行子Task。本包与完整LogicalQueryStageStrategy消费者已完成下述限定集中验证，未新增独立审查。生产BroadcastExchangeLike的trigger/relation/completion job、超时/job tag与实际DAG/native广播产物交接仍在本owner待办，原do_execute_broadcast保护未改；控制器最终安装/共享context及生产回链仍待完整验收。


### LogicalQueryStageStrategy 完整源分支迁移

沿已核读固定 LogicalQueryStageStrategy.scala:33–60 新增同名SparkStrategy，顺序保普通等值提取→右侧广播null-aware anti→一般Join→返回LogicalQueryStage实际PP。只认直接typed BroadcastQueryStageExec，左广播优先（含两侧广播），子LP通过原plan_later延迟规划；完整左右键、NULL-safe Coalesce/IsNull双键、residual condition及null-aware标志保持。不依据大小/hint重新挑广播侧，不启动Task或发布AQE状态。C++普通类型默认值复用原DefaultLiteralFactory受管闭包，原query JoinSelectionConfig供null-aware开关和BHJ展开上限，不引入另一份配置权威；无Broadcast Stage时不调用未使用的native默认值服务，正常交后续策略。

重规划保留上述 Spark 候选顺序。Lemo 按原生 Broadcast Hash Join 的构建侧合同校验候选，在生成物理节点前拦截非法组合，避免后续物理准备读取非法的分布或排序属性。例如 LeftOuter 只能在右侧构建，左侧即使已有广播 Stage 也会以 `InvalidAQEPlanException` 拒绝该候选，沿既有重规划回退保留当前计划。 普通等值广播 Hash Join 的左右键也经过与普通 JoinSelection 共享的 backend 能力判定。任一提取键不合格时拒绝整次修订，真实表达式绑定错误继续传播。

原Stage夹具新增实际Broadcast stage LP包装和四分支输入，检查左右/双侧广播、actual PlanLater孩子、NULL-safe双键、null-aware on/off、residual条件、原PP对象返回、普通/间接包裹Stage不误认及不提交工作。source factory仅为INTEGER夹具供应固定默认Literal，不声明其他类型已对齐。此包与Broadcast Stage实现已获下述限定集中验证，未新增独立审查；不自动装入默认Planner或解除set_logical_link保护，实际AdaptiveSparkPlanExec重规划/控制器环仍是后继主干。

Broadcast Stage/完整策略集中首轮 `20261125-aqe-broadcast-stage-strategy-r1` 产品库编译成功，新增null-aware夹具未直接包含null_expressions.hpp导致IsNull不可见，零测试执行；现补直接头，不改产品、断言或验证选择。runner的environment-failure标签不作为依赖环境归因，首轮报告保留，待同组六项重验。

collector 5a7ba59ad 的六项r2全部构建，QE/JoinSelection/Planner/reuse/module边界五项通过；Stage停新增null-aware断言。BinaryComparison::deterministic在无原生绑定时按合同为false，ExtractSingleColumnNullAwareAntiJoin的semantic_equals因而保守拒绝，不是生产extractor缺陷。夹具现按原join_selection_test的已绑定INTEGER域补consistent/nonvolatile/no-throw等比较事实，并独立核deterministic前置；NULL-safe与ordering绑定各保正确角色，不改原null-aware断言/产品/类型覆盖声明。后续只补验Stage，复用同产品制品的其余五项，不以重复回归填表。

Broadcast Stage/完整策略里程碑验证：collector dab273bf3 的Stage补验r3通过；r2六项中QE/JoinSelection/Planner/reuse/module边界五项通过，Stage新夹具未带绑定失败。r3仅测试/文档变化，核src/include/CMakeLists相对r2无差异，复用五项证据；不把r2报告写成全绿。r1新增IsNull头缺失仅编译失败、零执行，报告保留。当前证据覆盖节点真实对象角色、来源/信号/typed payload、submission与publication两层、reuse/clone/取消/失败，以及策略四分支与既有相邻消费者；不覆盖生产Broadcast relation/trigger job、真正物化广播或控制器安装/回链。后继按原owner实际广播source/backend、Result stage/事件推进和完整context环收敛，不新增状态权威。


<a id="native-result-query-stage-publication-proposal"></a>
### ResultQueryStage 与真实 Native Result Job 交接（已批准，实施中）

用户已明确接受本提案；实施不再因该公共合同等待确认。本项只收敛实际结果 action 的完成交接，沿已确认的 Result Job 交接与规划物化 Future；不新增 Job、Stage、Attempt、结果选择、wire 或物化。原 NativeJobCompilation 缺少整个结果 action 的成功通知；下述首包已增加该观察入口，ResultQueryStage 及其生产消费者尚未接入，不能以观察入口或已有 Broadcast/Shuffle 节点验证代替完整控制器。

**固定上游与本地事实。** 本次重读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [QueryStageExec.scala:285–320](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L285)：ResultQueryStageExec 在捕获的 SQLExecution 上下文执行实际 resultHandler(plan)，由 handler 返回/抛错结算 future，解包 CompletionException cause；统计使用 DUMMY。此处不复制 JVM 线程池，规划对象仍只在已批准 owner executor 内访问，DuckDB Task 并发保持。尚未完成实际 C++ resultHandler 提交入口及完整控制器调用链，不宣称这一源码机制已迁移；本次未运行 JVM suite。

本地 `modules/query/runtime/master/src/query/coordinator.cpp` 先通过 finish/finish_remote_partitioned/finish_table 赢得结果发布，再调用 NativeJobExecution::published。`modules/query/runtime/master/src/query/native_job.cpp` 记录每个 outputId；最后一个 output 先 unlink/发 JobEnd，再调用最终 task_succeeded。listener 异常保存在既有首个 action_error 并通知 action_failed，不撤销已提交结果；其余回调仍按原循环执行。close 只在 TaskScheduler detach 后释放注册及原始物化引用。因此，仅在 listener 收齐分区时结算成功，会早于最终 listener 的异常；等 close 才结算又会令未来等待结果的控制器依赖查询释放。make_listener 直接替换默认 LoggingListener，也不能借包装悄悄丢失原诊断。

**建议的最小公共扩展。** 为每次真实 NativeJobExecution 提供可选的结果 action 终态观察入口，沿 NativeJobCompilation 工厂建立每次执行独立的观察者。它只消费原 Job/结果 owner 已确定的事实：正常路径在 published 完成全部原 listener 尝试之后通知；失败路径在 detach 后 close 对尚未结算的观察者通知原执行错误或已有 action_error；未发布且无原始错误的关闭明确为未完成失败，绝不合成成功。published 的前置校验失败也必须进入失败交接，不能留下永不唤醒的等待者。观察通知不能抛出并覆盖原查询结果；观察端自身交接失败记录为既有 action failure，失败记录与已提交结果保持可区分。终态防重仅约束观察交付，不成为 DAG/Attempt/完成或发布的第二权威。

成功证据绑定本次实际 immutable execution snapshot、源 ResultStage 的真实 native round、结果发布 fingerprint 与 local/remote 形态；具体结果值沿原结果 owner 的明确句柄交接，不能只交统计值冒充 resultHandler 返回值，也不把任意共享指针或 std::any 直接认作可 GC 叶子。最终 payload 及 handler 启动接口须先核对真实消费者后落地。取消复用查询 owner，不另设 Result Stage cancel 状态机。现有默认/自定义 listener、registered/action_failed 行为与锁外调用顺序均保留。

**图寿命与状态。** 规划侧沿受管 Outcome/Member failure 和外部显式生产者句柄结算，native promise 只唤醒；原异常类型、cause、计划身份保留。外部查询 attachment 持显式句柄至 detach 排空；受管节点、qualified native runtime、RDD core 不得反持包含 Root/dispatcher/Control 的 compilation 或闭包。结果 action ready 与 AQE Publication 仍为两层；实际控制器消费 ready 后发布，不能由 native 回调直接宣布 AQE Stage 成功。完整 handler 驱动/控制器集成是关闭条件，单独观察既有执行不等于已实现 handler 提交。

**真实消费者核查与边界。** `query/api/execution/include/lemo/query/query_result.hpp` 的 DeliveredQueryResult 明确携带本地 artifact 或远程 RemoteResultFile 集合及 fingerprint；NetworkCoordinator::execute_result_impl 在 run 完成后才组装该返回值。`modules/query/runtime/master/src/query/query_service.cpp` 的生产路径先 bind_execution，再 execute_result，之后建立远程租约续期、登记本地 server key，必要时 archive_result，最后更新 QueryService 消费状态。因此 Native Result Job 通知只代表既定 native action 边界，不代表后续游标/归档成功；ResultQueryStage 的实际 handler 返回值必须由真实启动方绑定，不能在 published 内捏造一个完整 DeliveredQueryResult 或提前复制转移远程租约所有权。表写入路径另行 execute_table，再由 PreparedClusterWrite::publish 提交及校验 WriteResult，不能用这个观察入口宣称事务已提交。

还须区分两个现有 close：NetworkCoordinator::run 在成功/失败路径先 close_materialization_observer，随后 cleanup 才 detach TaskScheduler 并 NativeJobExecution::close。前者当前不是排空证明，不能借其无错误关闭提前撤 Result graph Root。execute_result 的外层 ReleaseNativeJob/ReleasePlanning 守卫在 run 返回或抛出后释放 external attachment；后继接线必须逐一证明成功、异常和 detach 失败时句柄仍由正确 owner 持有，不以普通 scope-exit 推断 scheduler 已排空。以上为本次静态调用链核查，未修改或运行生产代码。 后续沿TaskSchedulerQuery::detach/drain_work核对：detach先撤readiness、停中央推进，再等待preparation/send/read/confirm等future，最后清task_sets及其input factories；当前Shuffle observer的completed/invalidated/statistics调用来自Coordinator控制流，尚未发现pool callback直接访问它的证据。因此close早于detach本身不证明现有Shuffle有悬垂缺陷；但不能把这种当前调用局限当作新增Result handler外部句柄的排空合同。

**替代与验收。** 不扩展接口时只能保留当前缺口；分区计数存在最终 callback 错误竞态，close-only 存在等待释放环，故不采用。实现后集中覆盖真实本地/远程/空行结果发布、最终 listener 抛错、action_failed 抛错、发布前执行失败/取消、未完成关闭、重复与外来来源拒绝、owner 收集及 detach 前根存活；复用原 Native Job 和 native 执行测试，不削弱结果 oracle。先核定具体测试入口再按 runner 列表选择，不预先声称完整生产或端到端通过。该公共完成/失败交接扩展已获用户确认，下面首包实现与尚未接入的消费者明确分开。


Result action 首包（已实现，组件里程碑限定验证见下）：NativeJobCompilation增加可选的每执行make_result_observer工厂，NativeJobExecution在验证定义后创建独立observer；无observer的默认路径不增加publication receipt构造。published保留原选中输出、source JobEnd及全部listener顺序，最后才交NativeResultActionPublication（真实snapshot/round/fingerprint/local-remote）及原首个action_error，二者允许共存。Receipt不是DeliveredQueryResult，不携带或另持远程租约，也不宣布QueryService游标、归档或表事务成功。observer异常仅进入原action_failed；一次通知防重只约束交付。未发布close使用原执行错误、已有action_error或构造期准备的incomplete failure结算；publication前置拒绝由原action_error在close交接，不留下pending源。Observer保持到显式post-detach close才释放，通知期间另持局部shared引用以承受重入close，不在GC native leaf/RDD core内建立Root。装有observer却未显式close即析构时沿现规划producer的fail-stop原则终止，不在析构器结算/伪造detach或悄悄撤根；未装observer的原析构诊断行为保持。receipt复制失败保已提交publication并走action failure，不从noexcept边界漏异常。原native_job_test保全部旧断言并增无observer、local/remote、首个/最终listener异常、action_failed抛错、通知抛错、提前close/重复/无原始错误close及句柄保留观察；这些是metadata/ownership夹具，不是实际Result handler/物化GC证明。下一包接规划受管Outcome/显式外部producer与真实启动方，完整Result Stage/控制器和最终范围验证仍开放；按用户要求到主干里程碑集中验证，不为此提交单跑。


Result action 规划桥第二包（已实现，组件里程碑限定验证见下）：`cli/native_result_action`沿每执行工厂收到实际初始snapshot，owner内创建原MaterializationOutcome、显式MaterializationHandle和外部MaterializationProducerGuard。Observer只在外部执行attachment中持dispatcher/producer及expected snapshot，不进入受管节点、qualified native provider或RDD core。正常通知验证实际查询/result stage/result port、非零真实round及发布fingerprint，复制成private构造的NativeResultActionReceipt；其内容只有owned字符串/数值，不资格化snapshot共享块或任意std::any。该receipt仅证明native action完成，不是最终handler值或远程租约。错误先经原capture_native_materialization_failure及PlanningFailureHandle入同owner，再结算原Outcome；native promise仍只唤醒。可表示的receipt/adapter错误也先结算失败再重抛给原action_failed，不留下pending；无法表示的错误保既有Shuffle observer fail-stop边界，不能改造成synthetic close成功/错误。Observer及producer至实际post-detach close释放，Outcome ready仍不自动写AQE Publication。

原native_job_test新增通过真实NativeJobExecution工厂创建该桥的成功/取消交接，保原Job/输出断言，检查原取消exception_ptr经GC后不变、实际snapshot/round/fingerprint/local-remote字段、句柄在observer关闭与GC后仍读取同一native backing；借用的outcome留在构造frame，只把显式handle和observer交给外部。CMake沿原lemo_entry登记，不新增模块或反向依赖。新增夹具已在下述组件里程碑构建/运行；不单凭本包metadata夹具认证真实DuckDB结果handler。下一关闭条件是ResultQueryStage及真实resultHandler启动/返回值接线、同owner失败/GC边界和控制器Publication消费，不能用本bridge就绪宣称整个Result stage或端到端完成。


真实resultHandler入口第三包（已实现，组件里程碑限定验证见下）：`execute_native_result_handler`由外部执行owner的既有线程同步调用原NetworkCoordinator::execute_result，不创建线程池、Job或Task。先通过原dispatcher取得owner线程身份并拒绝在该线程阻塞，再为本次QueryExecutionDefinition复制外部NativeJobCompilation附件，组合原可选observer及第二包bridge；原listener、注册、source Job/Stage和OutputTracker不变。组合observer尝试双方通知，原observer抛错也进入bridge失败并交回原action_failed；不会让另一通知因前一回调抛错而永久pending。工厂仅弱引用本次外部执行上下文，运行期间由handler强持上下文，避免Coordinator保留已关闭的NativeJob metadata时额外保住handle/dispatcher。

只有原execute_result实际返回后，入口才读取已就绪的action凭据（不等待缺失通知），核query、local/remote、bytes/sha256与真实DeliveredQueryResult一致，并返回private构造的NativeResultHandlerValue。其标准make_shared backing只拥有实际返回的path、RemoteResultFile原生字段及fingerprint；不存规划facade/Root/Control/回调，也不另行登记/续期/释放Worker租约。原执行抛错直接传播；已提交结果上的listener/action错误由bridge保原异常交给handler，不能据此撤销原publication。该真实handler返回值与前述action receipt严格分开，尚未装成默认QueryService入口或AQE控制器。

原native_aqe_rdd_execution首个真实双Worker用例现经该入口执行，并保原完整NULL/重复行袋及source Job/恢复断言；先在owner回调核阻塞执行被拒绝，再在原外部线程接入实际执行，检查真实local delivery及GC后可读。其余用例继续原Coordinator入口，未改变强度、网络/AQE配置、结果oracle或错误预期。本新增local delivery用例已在下述原网络入口实际通过；remote handler分支尚无本包独立实际执行证据，不以metadata remote凭据夹具替代。下一包ResultQueryStage应消费实际handler Future及返回值；源码通用基类目前假定固定Outcome，须兼容Result源每次调用resultHandler可产生独立Future的事实，不加Stage once标记或用action receipt冒充结果。完整控制器Publication和默认装配仍未关闭。


ResultQueryStage 与逐次提交第四包（已实现，组件里程碑限定验证见下）：固定QueryStageExec.scala:285–314的resultHandler(plan)每次调用语义要求可返回独立Future，不能沿Exchange的固定Outcome加once/重提交流水。因此QueryStageExec新增受保护prepare_handler_stage路径：此路径无固定Outcome，materialize只接受当前owner的有效handler Future；原prepare_stage/prepare_exchange仍要求真实固定Outcome，Shuffle/Broadcast的信号与固定Outcome拒绝均保留。ResultQueryStageExec用PlanningClosure的Member捕获及裸函数指针委托handler，返回实际Future并供DUMMY统计；clone保handler/实际plan而重置Publication，相等/hash保handler对象身份。回调只能在owner发起/派发，不能在该线程同步运行第三包的阻塞Coordinator。当前SparkPlan没有完整resetMetrics/SQLExecution线程上下文适配，本包不伪造这些能力。

ResultQueryStageSubmission是外部事件/controller句柄，start仅对实际Result Stage调用一次materialize，绑定该次返回的Outcome显式handle与同Stage Root；不同start可有独立Future，不在Stage增提交账本。publish只从私有绑定的已就绪Future读取原结果/同PlanningFailure Member，写原Publication；它不再次materialize、不执行Task、不等待pending，也不把action receipt当成handler值。相同事件重复发布同一backing/同failure可重复，冲突成功/失败明确拒绝。MaterializationHandle仅给submission新增私有friend的owner-local读取口，仍走原Root/Control检查，不向普通调用方暴露任意可写Outcome。

原Stage夹具新增handler Member捕获实际plan与两个source Outcome，核两次调用及独立就绪、pending事件拒绝、clone/handler身份、ready不等于materialized、跨frame/GC、冲突发布、原failure exception_ptr及最后submission根释放。此为节点/事件句柄合作夹具，不是完整控制器或生产Stage→handler派发证明；第三包双Worker夹具则独立覆盖真实Coordinator handler入口，尚未把两者拼成同一端到端。累计四包已在下述同一组件快照集中构建原native_job、Stage、真实native_aqe_rdd_execution及module边界；之后仍需真实控制器创建与事件推进、线程上下文和默认装配，不得以组件通过关闭整体目标。

该制品与迁移实现分支当时HEAD一致；使用collector自有受管构建与固定native/cppgc包、4 build jobs/2资源槽，未改变原超时或故障强度。原完整AQE网络入口包含本包实际local handler交接及既有行袋/source Job/恢复边界，Stage/Job组件夹具覆盖前述handler独立Future与原终态顺序；metadata、GC合作及实际网络证据分别成立，未拼成同一默认生产控制器。Observer未close析构的fail-stop未做death验证，remote handler交付与完整SQLExecution线程上下文/metrics仍保留缺口。无新增独立审查；真实Result Stage→handler派发→事件消费、默认装配及最终主分支集成仍开放，不宣称整图/全LP→EP完成。


Result Stage实际派发的上下文配套已实现：[显式捕获作用域](spark-scheduler.md#captured-thread-context-scope)为已有执行线程增加临时安装/恢复，不改变原严格bind/activate，也不启动线程池。源依据为本次实际核读SQLExecution.scala:291–317；完整Active Session与默认Result控制器接线尚未完成。两原夹具已扩展，当前未构建/运行，不复用前一组件里程碑的绿色结果认证新增ThreadContext行为。下一包继续把实际Stage submission、外部producer、原Coordinator handler和事件Publication接成同一生产交接；native source只存不保活身份/唤醒数据，外部执行owner持Root/dispatcher，禁止将真实执行对象或producer强引用藏进受管闭包。


生产Result交接驱动包（已实现，限定同链验证见下）：NativeResultStageExecution为外部执行/controller owner，显式Root真实Result Stage和原QueryExecutionSession，持原dispatcher、捕获请求作用域及本次native compilation；不进入受管字段或qualified native provider。lower_native_rdd_execution新增私有构造的NativeResultPlanBinding，只关联实际SQLPlanningRDD.region的非保活identity与该次validation；Stage创建由实际view及这一绑定核PP→已验证EP关系，执行前再核同native compilation/control block及实际初始snapshot计划，拒绝不同附件后才允许handler提交。sealed artifact不因该绑定保活PP/Runtime，binding不拥有Stage完成/选中输出权威。

受管handler仅捕获源工厂发证的native Dispatch，后者只保存弱PP身份、标准控制块weak-self及NativeMaterializationSignal序列，无producer/Root/dispatcher/执行回调。materialize创建实际Outcome并发出请求；外部driver核该请求signal与submission实际Future同源后才创建producer（沿原guard新增显式handle+source检查入口）。owner作用域激活捕获Context/SQLConf及实际Session，然后返回既有执行线程调用原Coordinator handler，结算Future，最后消费同submission的Publication；无新调度器/线程池/Attempt选择或结果物化。正常与错误期间driver本地强持外部state，释放原生执行/worker detach之前不撤graph Root；错误捕获保原PlanningFailure及exception_ptr，不用close marker代换不可表示错误。完整AdaptiveSparkPlanExec的事件循环/重规划仍未实现，该驱动只是同一Result链的生产组合入口，尚未装成默认QueryService。

普通 Result 工厂在准备时完整核对 lowering 证明、实际 source 和 Job definition，随后仅保存私有绑定中的计划身份、原生 Job 与原验证凭据引用，不再按值复制完整 `NativeRDDExecution`、Stage/Task 容器、血缘映射或无关 preparation 附件。每次 `create()` 仍经原 owner 检查 source 计划身份和 Job definition，创建独立 Result Stage；执行时继续核对传入的实际 Job、验证凭据及完整执行定义。source/Session Root、捕获请求上下文和共享 Stage-id controller 按原职责保留，不提前关闭连接。工厂本身不跨请求保存，另见[单阶段只读定义复用](#bound-native-result)。需要血缘重建的 source AQE 工厂按下一段保留必要证明。

source AQE 动作工厂同样不再复制完整 `NativeRDDExecution`：保留 lowering 签发的 `NativeResultPlanBinding`、实际原生 Job 与原 QueryExecution/source/services Root。动作启动消费 Coordinator 传入的已有不可变执行快照，以原证明核对完整定义、真实 source/reader/Exchange 身份及 Shuffle 映射，再创建每执行独立 registry/controller；两次血缘遍历及失败收尾保持。保留接收完整 lowering 的兼容入口，仍先完整校验再交快照入口，不从快照反向重建编译产物。`native_aqe_rdd_execution` 的 source Result driver 夹具补充无关 preparation 附件释放及外来 Job definition 拒绝断言；原重复动作、重规划与取消用例保留。本增量未编译或运行，不证明 GC 时点、内存或耗时收益。

该持有范围适配固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ResultQueryStageExec.doMaterialize` 与 `AdaptiveSparkPlanExec.withFinalPlanUpdate/createQueryStages`：每次动作保留实际计划/Session，完成后清除本次结果引用，再次动作使用新的 Result Stage；并核读 `AdaptiveQueryExecSuite` 的 SPARK-30291 物化失败和 SPARK-47148 取消场景。不引入 Spark JVM Future 线程池或改变原失败/清理权威。既有 `native_aqe_rdd_execution --result-actions` 构造夹具补充无关 preparation 闭包可释放及外来 Job definition 拒绝断言，保留重复动作、完整结果与最终 owner 释放用例。该裁剪尚未编译或运行；下列历史报告不覆盖本增量，也未证明峰值内存或耗时收益。

原native_aqe_rdd_execution另增独立的双Worker成功/预取消场景：实际Session/PP活跃期间Runtime必须被显式owner保留；校验外国lowering证书/编译附件在状态变化前拒绝，实际Result Stage→handler→原DAG/Task→Future→Publication同链、完整NULL/重复行袋、原source Job、取消原异常身份、成功后再次执行在dispatch前拒绝，以及最后外部owner释放后Runtime失效。原全部sealed-artifact编译Runtime立即释放场景和54 selected Attempts总量断言未改，新增执行分开统计，不削弱原oracle。新增场景和captured上下文包已按下述r2/r3获得限定证据；这不是默认装配或全LP→EP闭合。

Result生产同链集中r1固定collector e2333c61d，产品native_result_stage.cpp闭包捕获以raw shared_ptr<Dispatch>交FieldCodec，触发原“explicit closed field codec”编译门禁；keep-going完成其余可构建目标，零测试执行。虽runner标environment-failure，属于真实源码适配错误。现只改为显式QualifiedNative<shared_ptr<Dispatch>>捕获，复用源工厂standard control-block资格与纯native字段核查；不增加共享指针泛化codec或放宽GC门禁，原全部测试/断言及范围不变。首轮记录保留，待同组六项重验。

同链r2固定dd974fed2六项全部构建，module_boundaries/native_job/planning_request_context/spark_query_stage/thread_context五项实际通过；native_aqe_rdd_execution已完成新驱动真实map/reducer，新增成功场景的参考SQL漏写GROUP BY key，Binder在行袋比较前拒绝。现仅补原聚合语义必需的GROUP BY，保全部实际结果/完整NULL重复行袋和生命周期断言，不改产品或准入。r2记录保留，后续只补网络入口；相同产品制品的五项证据复用，不称r2全绿。

相对r2只有网络oracle/文档变化，核src/include/CMakeLists无差异；复用r2六项中五项通过：module_boundaries、native_job、planning_request_context、spark_query_stage、thread_context，不写r2全绿。r1原共享指针捕获编译错误及r2缺GROUP BY参考SQL均保报告；未放宽GC字段门禁、源身份/输入域保护或结果断言。网络原整项实际包含新增成功/预取消同链、真实Session/PP显式保留和最后owner释放Runtime，以及原全部NULL/重复行袋、54 selected Attempts和恢复/取消场景。首包至驱动的当前产品源码已集中构建；context正常/异常/嵌套恢复和组件事件边界获得上述范围验证。

剩余关闭条件仍为默认QueryService/NativeRead组合安装、完整AdaptiveSparkPlanExec重规划/事件循环与共享Context寿命、各QueryStage ID的统一调用方分配及完整图回链，不把外部driver当完整控制器。driver接受调用方给定Result QueryStage ID，不根据EP Stage/RDD ID推导，也不新增分配权威；当前native Shuffle observer的局部metadata ID不能替代后继完整AQE共享身份合同。同链本包实际跑的是local delivery；remote handler/driver、未close和错误线程scope的fail-stop death未补专项验证。无新增独立审查；原三个注册全范围失败及最终主分支集成保原owner，当前绿测不外推到全注册族或完整LP→EP。


QueryStage ID归属核正与首包（已实现，限定验证见下）：本次实际重读固定AdaptiveSparkPlanExec.scala:205、504–535、613–668，currentStageId是单个AdaptiveSparkPlanExec实例字段；Result、Shuffle/Broadcast、TableCache和reuse都沿同一实例递增，重复执行创建新Result Stage仍继续此序列。它不属于共享AdaptiveExecutionContext.stageCache，更不是进程全局或由EP/RDD ID转换。新增owner-local受管QueryStageIdGenerator移植这一角色；原native Shuffle ObserverState以Member持该实例并在fresh分配，删除Runtime局部计数器。默认observer仍每执行创建自身实例，prepare已可注入同owner生成器，尚未与外部Result driver统一，不据此声称共享控制器已实现。保原native no-wrap边界，不新增ID恢复/输出选择或Stage状态账本。Stage夹具补同controller跨frame/GC、4 caller线程向原owner串行分配不重复、另controller独立从0开始，已由下述remote/ID组件里程碑通过；尚未默认统一Result与Shuffle controller来源。

<a id="default-result-action-factory-proposal"></a>
### 原生读路径 Result factory／控制器上下文

本切片已获实现授权。固定源为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AdaptiveSparkPlanExec.scala`（`currentStageId`、`createQueryStages` 重复 action 分支、Result/Exchange 创建与终态事件处理）、`QueryStageExec.scala` 的 `ResultQueryStageExec.doMaterialize`；同时核读 `AdaptiveQueryExecSuite.scala` 正常 collect 与非 AQE 独立结果对照入口。未运行 JVM suite。沿用每 action 创建新 Result Stage、单 controller ID 序列、捕获请求上下文及成功/失败原结果传播；线程执行继续使用本项目现有查询调用线程和规划 owner，不新增 Spark JVM 线程池或第二个 Job。

**实际调用链。** `NativeReadPlanningApplication::compile` 在真实 Session/RDD 仍活跃时安装 `make_native_result_action_factory`。`CompiledQuery::bind_execution` 将可选非 wire factory 附件交给 QueryService；读调用点先取出 factory，再创建一次性 action，调用同一个已安装取消入口的 NetworkCoordinator，取得原 `DeliveredQueryResult`。无 factory 的查询保留原路径，表执行/事务提交保留原分支，不切换全局规划引擎。master 仅依赖 `ResultActionFactory` / `ResultAction` 与 `AdaptiveControllerContext` 抽象角色，不链接 CLI/规划 GC 实现。

**ID 与来源。** 外部 `NativeAQEControllerContext` 拥有原 `QueryStageIdGenerator` Root 和原 lowering 校验证明。每次 factory.create 都在原 owner 及捕获 Session scope 中创建新 ResultQueryStage；observer 工厂显式接收同一个 controller，并检查 native 角色、实际 heap 和 EP 定义，使用该 generator 创建各次 Shuffle metadata Stage。重复 action 延续 controller 序列，observer 的 Outcome/Publication/运行统计仍逐执行独立。诊断和恢复包装传递上下文，不替换原 observer；缺少 Result factory 的独立 observer 沿原每执行 controller 逻辑，不替换已传入的 context，也不使用 TLS、any 或共享缓存计数器传递身份。

**寿命与职责。** factory 为显式外部拥有者，保留本次 source RDD/PP 或[重新绑定的结果节点](#bound-native-result)、Session 和捕获请求；其 native artifact 副本在安装 factory 前捕获，不形成回指 factory 的环，sealed EP/RDD core 仍不存图 Root。action 保留实际 Result Stage 与必要根至 handler 返回及 observer 排空。QueryService 在结果消费前释放 action/factory 临时所有权，外部 consumer 仍沿原游标和 Worker 租约协议消费原交付结果。原 DAGScheduler、Attempt、OutputTracker、取消、ExecutionLifecycle、结果发布和表提交权威不变，不在规划层新增租约或结果编码。

**该首批适配边界（历史）。** 本包最初只接外层 native Result driver，handler 驱动原完整 Coordinator action。后继[阶段创建主体](#adaptive-stage-creation-translation)及串联 Hash native 接线已包含 child 就绪/Result 顺序、事件消费和重规划，不能继续把这些源码整体列为未翻译。当前全图缺口归[Hash DAG 交接包](#native-hash-dag-stage-handoff)；默认全域安装、其余 runtime 资格及运行验收仍不能据首批 Result 证据关闭。

<a id="bound-native-result"></a>
#### 单阶段只读定义的重新绑定

[ScopedQueryCompiler](../../modules/query/integration/src/query_preparation.cpp) 每次先鉴权、固定源和读取版本，再以主体、完整绑定查询编码、分区数、SQLConf 和固定表定义精确匹配。表定义包括快照、列与物理读映射、按原顺序保留重复项的文件和统计值。[清单列汇总](metadata-service.md#manifest-column-costs)按固定表顺序逐项比较并计入预算，带独立缓存 NDV 估计的查询跳过复用和登记。编译选项随 compiler 固定。变更后的键不会使用旧定义。PG 会话计划命中不能代替这些检查。[Master 进程开关](configuration.md)关闭时跳过查找和登记。

[Result factory](../../modules/query/integration/src/native_result_stage.cpp) 只从实际 lowering 的确定性终端、原 Job 和同一份已校验定义签发不可变值。限无父 Stage、无 Exchange、无额外物化和请求指标绑定的固定源 Result。写入、共享规划域、动态裁剪、子查询、采样、窗口、外部回调、复杂列统计和未覆盖表达式等继续正常编译。每个 compiler 最多 16 项，先进先出。查询编码上限 64 KiB，设置和固定表合计权重 128 KiB，谱系名称和父索引 32 KiB。两份任务定义各按 256 KiB 限制，逐文件计入展开的读列。共享校验计算树另计 1 MiB，逐层按编码长度八倍加对象和子节点引用计费。这些是准入权重，实际内存另受容器、分配器和在途引用影响。超限只放弃登记。

[规划入口](../../modules/query/integration/src/native_read_planning.cpp) 在当前 owner 上运行一次配置回调，创建当次连接、Session 和取消作用域。候选命中后还要核对本次连接与原编译会话的[冻结语义环境](planning-kernel.md#查询语义环境的固定与执行交接)，环境描述计入保留预算。相同前端请求遇到不同原生设置时继续普通编译，连接冻结被破坏则报错。环境匹配后在当前 heap 上按输出槽重建表达式身份和只供 Result 使用的叶节点，保留重复槽关系。[Job 绑定](../../modules/query/integration/src/native_job_compilation.cpp) 从原窄依赖重建 RDD ID、调用点、属性及指标工厂。属性或资源档案不兼容时沿同一次配置继续编译。执行仍检查实际节点、Job 和校验证明，使用本次读取事务、controller、Result Stage 和 Coordinator。不会沿用上次的连接、规划根、回调、Attempt、数据行或结果租约。会话追踪事件 `bound_result_reused` 标志本次绑定成功。

依据 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `AdaptiveSparkPlanExec.withFinalPlanUpdate`、`ResultQueryStageExec.doMaterialize` 和 `SQLExecution.withThreadLocalCaptured`，每次 action 新建结果处理及上下文，沿原 Future 传播失败。Spark 在同一自适应计划上重复执行。这里独立 SQL 请求只共享已核对的原生定义。对应检查包括 `QueryPreparation.ResultReuseChargesEveryFileSchema`、`native_execution_path` 的淘汰与跨会话身份、`parameterized_cancel` 和 `worker_replacement`。这些检查不涵盖任意多阶段图的跨请求复用。


已批准范围内的remote驱动验证补齐（已由下述同链里程碑运行）：原独立Result Stage同链场景扩为local/remote成功和预取消四组，保原全部本地/取消、行袋、54 Attempts和恢复断言。remote成功要求实际Worker descriptors且无Master result文件；核每个descriptor对应原选中source输出，先释放Result owner/GC并确认Session/PP Runtime失效，再由外部consumer续租、下载及核bytes/SHA，完成同一NULL/重复完整行袋，最后沿原RPC释放实际Worker租约。异常路径用test-only RAII回收已取得的remote key；规划层不加入租约管理或新结果编码。此包只扩原fixture，未改默认QueryService；ID生成器首包及remote夹具已由下述同一范围里程碑集中验证，不用前一local绿测替代remote证据。该历史批次未编译测试默认 factory 基础接线，后续适配见上节。

后者保原整项并实际执行local/remote成功与预取消，remote在真实规划owner释放后仍能续租、下载、核SHA及完整行袋，并由原消费者RPC释放租约；原54 Attempts/恢复及sealed-artifact释放断言保持。前者Stage实际核每controller ID跨frame/GC、64 owner排队分配唯一及新controller从0独立开始。该历史证据不认证本节新增的默认 Result factory/observer 上下文接线，也不证明全局事件重规划或跨子查询共享缓存；新旧制品的证据分别判断。该历史批次未增加独立审查。默认 factory 的后续适配见上节，完整控制器的验收另计。


<a id="aqe-propagate-empty-relation"></a>
### AQE 空关系传播（限定规则已验证，默认控制器未接入）

按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AQEPropagateEmptyRelation.scala`、Catalyst `PropagateEmptyRelation.scala` 及对应 suite 移植。沿用原规则基类，只有实际已发布 QueryStage 的运行时行数才参与判定；保留直接 Stage、unknown、全局聚合、紧邻 Stage 的分组聚合、根显式重分区和 Broadcast 幸存侧约束。根重分区标记按原源码穿透 Project、Filter、DeserializeToObject；运行时就绪状态变化不使用 ineffective-rule 缓存，EmptyRelation 保留原 LP/输出身份。

广播全 NULL 键事实由显式受管 PlanningClosure 适配；无 provider 时跳过可选 NAAJ 改写，不导入 JVM HashedRelation 或新增物化、计算和状态权威。规则及普通传播已有本地限定验证，正式 PG 代表读也已验证现有 Lemo 接线；最新远端整合版按用户要求跳过编译和测试。上述证据不等于默认 AQEOptimizer 安装、完整重规划控制器或原生 Broadcast producer 已完成，未运行 JVM suite；额外的 REPARTITION_BY_COL/自动 Shuffle 对照和非紧邻聚合矩阵仍待验证。

可复现入口为正式 runner 的 `spark_query_stage`、`catalyst_propagate_empty` 和 `pg_resident --case spark-read`；断言分别见[阶段夹具](../../modules/query/execution/tests/query_stage_test.cpp)、[普通传播夹具](../../modules/query/catalyst/tests/propagate_empty_relation_test.cpp)和[PG 场景](../../scripts/pg_spark_read.py)。原始运行报告保留在实际执行 worktree，交付聊天提供链接；不将临时报告作为仓库文档的可交付目标。


<a id="aqe-optimizer-translation"></a>
### AQEOptimizer 与 DynamicJoinSelection（已翻译组装，未接入默认重规划）

验收准备发现 execution 直接包含 configuration helper，违反现有模块边界。排除规则的逗号解析现由 SQLConf 的 `adaptive_optimizer_excluded_rule_names()` 提供，继续复用同一 ConfigHelpers、实时读取同一配置；AQEOptimizer 仅消费规则名，不增加跨模块依赖。该修复本身不代表规则或完整控制器已运行通过。

2026-11-25 独立验收：远端快照 `9a4a6a8a1` 存在编译及模块边界阻塞；本地修补候选的 `spark_aqe_optimizer`、`spark_query_stage` 与 `module_boundaries` 均通过，见 `runs/test-runner/20261125-acceptance-local-fix-final/report.json`。通过限于所测规则批次、统计资格与抽象阶段合同；完整控制器和默认重规划尚未接入，不把本地候选等同于远端原制品。以下开始基线与初始未验证说明保留为原交付背景。

本轮开始基线为 `885dfff28e8d16c020f331d8cac8a66f555c8338`，本 worktree 无未提交改动；期间远端并发更新，先保存本轮修改，再 fetch / fast-forward 到最新核对的 `origin/develop-spark` / `e7e43ab95de8814e05f283910525f2fcce8cd6aa` 并完整恢复修改。未使用 `origin/main`，新增接口统一为 `lemo`。默认 Result action 的现状与运行证据缺口仍以上节[默认入口](#default-result-action-factory-proposal)为准：factory/QueryService/共享 controller ID 已接线，尚未编译运行；handler 仍驱动原完整 Coordinator action，不能算作 Spark 的完整 Stage 就绪创建顺序。

**最小完整切片及源对应。** 实际核读 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [AQEOptimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala)、[DynamicJoinSelection.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala)、SQLConf.scala 对应三个配置和 [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的空分区广播、SPARK-37753、SPARK-32717、SPARK-35264 场景。没有核读不存在的独立 AQEOptimizerSuite / DynamicJoinSelectionSuite，也没有执行 JVM suite。

[实现](../../modules/query/execution/src/adaptive/aqe_optimizer.cpp)保留四个默认 batch 加用户 runtime extension batch 的原顺序，直接组装原 AQEPropagateEmptyRelation、ConvertToLocalRelation、UpdateAttributeNullability、DynamicJoinSelection、EliminateLimits、OptimizeOneRowPlan。复用原 RuleExecutor，不注入替代默认规则表、不静默跳过缺少的本地 evaluator。FixedPoint 次数在构造时捕获；排除项在每次 batches 读取同一 SQLConf，按完整 ruleName 过滤，保留原本为空的 extension batch，仅删除被全部排除的非空 batch；完整和轻量校验分别调用 LogicalPlanIntegrity。

[DynamicJoinSelection 实现](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp)读取直接 LogicalQueryStage 中已 materialized 的 ShuffleQueryStageExec 发布统计。Lemo 的物理输入可以保留一层仅透传列或列别名的 Project，读取的是原 Shuffle 的分桶统计。pending、失败及 mapStats=None 不参与。保留非空分区数大于零、严格小于 ratio、广播可构建侧、outer/LeftAnti 自侧优先于对侧、advisory 不大于 threshold 及所有分区上界判断；提示顺序为 SHUFFLE_HASH、NO_BROADCAST_HASH、PREFER_SHUFFLE_HASH。已有策略 hint 按侧保留，仅改写 ExtractEquiJoinKeys 匹配的 Join，不缓存随 publication 变化的无效匹配。ratio 默认 0.2、仅要求非负（允许大于 1）；threshold 默认 0、无新增非负限制；excludedRules 为 optional string。

**保留的 native 适配。** [AQEOptimizerInputs](../../modules/query/execution/include/lemo/execution/adaptive/aqe_optimizer.hpp)提供已有 DuckDB LocalRelation evaluator、常量/类型/default literal、广播全 NULL 键事实及受管日志闭包，不导入 JVM 本地计算或 HashedRelation。既有 AQEPropagateEmptyRelation 的 NAAJ 开关仍由输入显式传入，无 fact provider 时不执行该可选改写；这不是新增默认 Broadcast producer 或完整 SQLConf-to-provider 安装。显式 NativeSQLConfLease 保留同一配置身份，execute 的词法 scope 让规则和 executor 一致读取它，并在退出时恢复调用者环境。MapStats 复用既有非负 uint64 字节域，对有符号 threshold 显式判断，避免负数转为巨大上界。没有新公共 wire、Stage/Attempt 状态、输出发布或恢复权威；DuckDB 继续拥有任务内计算。

**验收条件及当前证据。** 新增[批次夹具](../../modules/query/execution/tests/aqe_optimizer_test.cpp)，注册正式 runner suite `spark_aqe_optimizer`；在[原阶段夹具](../../modules/query/execution/tests/query_stage_test.cpp)补入 DynamicJoinSelection 分支，沿用 `spark_query_stage`。应核验五批次及原规则顺序、构造次数预算、动态排除/空 batch、真实 EliminateLimits 执行、两种完整性入口、配置 scope 恢复及缺 evaluator 拒绝；Join 夹具覆盖发布门禁、None/零/空统计、严格 ratio 边界、outer/anti 判断顺序、广播资格、三个 hint 优先级、advisory/单分区上界、用户策略和非等值反例。夹具不是实际 AQE 重规划执行 oracle。按用户要求，本轮不编译、不跑测试（包括 `--list`、文档和模块检查）；仅做源码对照、diff 静态检查和独立源码审查。上述均不能记为运行通过；未来授权验证仍用 `python3 scripts/prepare_dev.py` 和 `python3 scripts/run_tests.py` 正式入口。

**真实依赖与后续范围。** 已核读同一固定版本 AdaptiveSparkPlanExec 的 optimizer 构造、createQueryStages、事件与 reOptimize 路径，InsertAdaptiveSparkPlan 的入口/递归共享 context，以及 LogicalQueryStage.scala 中的 stage strategy。此包只提供重优化所需真实 optimizer 模块，尚无 AdaptiveSparkPlanExec / InsertAdaptiveSparkPlan 控制主体的默认安装。非 Result 子阶段 ready 门禁与创建的现有类型分支已进入下节抽象切片；仍须补完整阶段规则/native 安装及 TableCache，再沿源补完成/失败事件、LogicalQueryStage 替换与统计失效、ReturnAnswer 重规划和 preparation、成本比较后安装及失败/取消终态。LogicalQueryStageStrategy 已有独立实现，其在完整新循环的消费与生命周期仍待验收；不得把该模块或旧受限 coalesce/恢复证据写成完整 AQE 完成。任何需要改变公共协议、DAG/Attempt/OutputTracker 权威或恢复语义的接缝，必须先讨论，不能用新控制账本绕开。


<a id="adaptive-stage-creation-translation"></a>
### AdaptiveSparkPlanExec 阶段创建递归（源码主体与历史切片）

当前源码与 native 消费范围以[Stage 主干核对](#native-hash-dag-stage-handoff)为准；下述为当时抽象切片的范围及证据，不作为现状仍缺整个创建主体的依据。

此切片从已推送 `d10da1e32` 开始；保护修改后已同步并恢复至最新核对的 `origin/develop-spark` / `bef76d24beb67cb9d76be08c8011a0b63f1453e5`。继续固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读 AdaptiveSparkPlanExec.scala:223–234、531–728、863–870，以及 QueryStageExec.scala 中 Shuffle/Broadcast 的 reuse/publication、TableCache 分支和 Result handler；对照 AdaptiveQueryExecSuite.scala 的 Exchange reuse、子查询共享复用场景。上游 TableCache 还要求 InMemoryTableScanLike、baseCacheRDD 和独立缓存物化 job；这些角色在本项目尚不存在，本轮不扩展缓存执行，也不将该源分支记为已迁入。

**本轮最小切片。** [原名 AdaptiveSparkPlanExec 抽象主体](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_exec.hpp)承载[源方法实现](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)，保持 LeafExecNode、真实 inputPlan/context/每 controller ID 引用。`create_query_stages` / `create_non_result_query_stages` 对当前物理节点域保留源顺序：Exchange canonical cache 快查先于子树遍历；递归到底、仅在所有子 Stage 已发布物化后创建父 Exchange Stage；再以新 Stage 的实际 plan canonical 做 cache get-or-insert；遇到竞争缓存代表先丢弃新 Stage，再分配 reuse 的新 ID。已物化的复用不返回新 materialization 工作，未物化的复用进入 newStages；已有 QueryStage 先检查原 typed failure，generic parent 保子节点及 newStages 顺序。

Result 创建严格要求 newStages 为空且全部子阶段已物化。已有 Result 在同 action 后续轮次原样返回状态；重复 action 的 firstRun 为相同 optimizedPlan/新 handler 分配新 Result，不再次优化该计划。newQueryStage/newResultQueryStage 保留 optimize→post-stage rules→真实 typed Stage 构造→递增 ID→设 logical link 的顺序，并检查自定义规则没有将 Shuffle/Broadcast 根改成其它角色。新逻辑回链依次选当前 TEMP tag、当前 logicalLink、深度优先子树中首个 TEMP/logicalLink；沿用 SparkPlan 现有 LogicalQueryStage 回链拒绝门槛，不放开生产图寿命限制。

**阶段创建切片的历史范围。** `optimize_query_stage` 已由[分区合并切片](#aqe-shuffle-coalescing-translation)翻译其原执行/校验逻辑；完整默认 queryStageOptimizerRules 已按[阶段优化组](#adaptive-stage-optimizer-dpp)装配；`apply_post_stage_creation_rules` 及真实 Shuffle/Broadcast runtime/outcome 适配仍为必需的 protected 抽象依赖，无 production identity/空规则实现，无可实例化默认 controller，也未增加事件循环或第二份调度/输出账本。列式 transitions/codegen、TableCache 与生产 preparations/事件/重规划安装仍须按其源模块继续完成，不能把本轮抽象方法计为整个 AdaptiveSparkPlanExec 迁完。仅夹具提供明确的 identity 规则依赖，用于核查算法调用顺序，不代表默认规则已迁入。运行时 binding 只提供已受审 native provider/outcome；Stage 构造、canonical 来源和逻辑 link 由本体持有。`QueryStageIdGenerator.current_id` 为同一原计数器增加只读观察，使构造失败不消耗 ID，构造成功后在 logical link 断言前递增；保原 no-wrap 界限，未另设 ID 权威。新增原 SQLConf `spark.sql.exchange.reuse`（internal、2.0.0、默认 true），每次原判断点读取实际 context Session 配置。

**验收条件与状态。** [原 spark_query_stage 夹具](../../modules/query/execution/tests/query_stage_test.cpp)增加嵌套 Shuffle 的 child publication 门禁、ready future 与 published Stage 区分、Result 最后创建/重复 action、不重复优化、根角色变更拒绝、ID 构造/回链失败顺序、TEMP link 优先、typed failure、快缓存绕过失败子树、reuse 关闭、第二次 cache 插入竞争、已完成复用同轮创建 Result、Broadcast 和 generic sibling 顺序。生产 DAG、Attempt、OutputTracker、Worker、恢复、默认 Result factory 接线均未改变。按用户要求未编译、未跑测试或 runner 检查；源码静态检查和固定完整 Git tree 的独立审查不等于夹具运行通过。后续获准验证时沿正式 prepare_dev.py / run_tests.py，并须另补跨 frame/GC、异常 scope、取消/真实物化和默认 PG/QueryService 接线证据。


<a id="aqe-shuffle-coalescing-translation"></a>
<a id="shuffle-分区合并链规则与属性已翻译默认控制器rdd-未安装未验证"></a>
### Shuffle 分区合并链与属性

本切片从 `37d9a0644` 开始，保护本轮修改后 fetch / fast-forward 并恢复至最新核对的 `origin/develop-spark` / `eedd8b12ac686cb5c2346c0a1c703f082f56a069`。固定上游仍为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读 [AQEShuffleReadExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEShuffleReadExec.scala)、AQEShuffleReadRule.scala、ShuffledRowRDD.scala 的四种 PartitionSpec、[CoalesceShufflePartitions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala)、ShufflePartitionsUtil.scala 的 coalescePartitions 调用闭包、SQLConf 对应配置及 AdaptiveSparkPlanExec.scala:166–197。测试依据实际读取 ShufflePartitionsUtilSuite.scala 的单/多 Shuffle、零大小、最小并行度、skew 保留及反例，CoalesceShufflePartitionsSuite.scala 的独立分组/Union/exploding join、显式重分区等场景；未执行 JVM suite。

**已翻译的完整行为边界。** [ShufflePartitionsUtil](../../modules/query/execution/src/adaptive/shuffle_partitions_util.cpp)仅迁入 `coalescePartitions` 所需的普通/已有 skew 两条路径、区间打包及 attachDataSize，新 skew 切片生成及数值来源适配见[Rebalance skew](#rebalance-skew-translation)，不计独立 MapOutputTracker 实现已迁入。保留 `target=max(minimum,min(advisory,ceil(total/minNum)))`、跨 Shuffle 共同边界、不同 reducer 数不合并、None 统计的空分区占位、零大小区间跳过、向较小相邻分区强制合并及末尾小分区合并。已有 skew 切片原样保留，仅合并其外部区间；缺统计/规格、类型或对应索引不一致保持原计划。源 Long 包装求和、Double→Long 饱和转换和按组 Math.round/toInt 明确适配为 C++ 运算，避免 unsigned 字节存储或有符号溢出改变判断。

[CoalesceShufflePartitions](../../modules/query/execution/src/adaptive/coalesce_shuffle_partitions.cpp)保留 Session 的实际 SQLConf 身份及源判断顺序：开关关闭立即返回；parallelismFirst 才请求实际 defaultParallelism，否则最小任务数为 1；按源 Union/Cartesian/BHJ/BNLJ 独立分组，普通兼容组必须全部叶子为 ExchangeQueryStage 且全部 Shuffle 支持。保留 ENSURE_REQUIREMENTS、REPARTITION_BY_COL、两种 REBALANCE Origin，排除 SinglePartition 和显式 REPARTITION_BY_NUM；按组数据量分配最小任务数，exploding join 用最小大小作 advisory，单 Shuffle 读取自身 advisory；testing-only 最小大小夹取只在实际 testing host 为 true 时生效。弃用 minPartitionNum 与 targetPostShuffleInputSize 的注册、fallback、警告及调用已删除；advisoryPartitionSizeInBytes 独立提供 64MB 默认及正值校验。defaultParallelism 是显式受管 native 事实 provider，不另设值/配置权威；AdaptiveSparkPlanExec 通过受管 closure 读取实际 runtime_default_parallelism；独立规则缺 provider 且需要该值时必须拒绝，不能偷偷取 1。

[AQEShuffleReadExec](../../modules/query/execution/src/adaptive/aqe_shuffle_read_exec.cpp)及四种 PartitionSpec 增加源描述、复制/值等价、nonempty/all-PartialMapper 约束、local/coalesced/skew 标记、源 partitionDataSizes、原输出身份、Hash/Range/RoundRobin/Single/custom 输出属性判断与 local reuse 的属性重映射。PartitionSpecs 保持低层纯值；进入规划图前只深拷贝四个 exact final 类型，受管字段保存封闭 native snapshot，不保留外来控制块/任意 graph capture。outputPartitioning 与读取 RDD 沿既有 owner 缓存/Trace。UI SQLMetric 及 driver metric posting 尚未迁入，不计完整 AQEShuffleReadExec 模块完成；目前保留执行前 dataSize 的源校验，没有用指标缺失跳过必要检查。

[optimize_query_stage](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)保留原 foldLeft 顺序：最终阶段开关只过滤 AQEShuffleReadRule；只有该类规则实际改变计划才校验分布；非最终阶段用 Unspecified，最终阶段读取 requiredDistribution/Unspecified；ValidateRequirements 拒绝时保留上一个合法计划，再执行后继规则。完整原默认 queryStageOptimizerRules 列表及 requiredDistribution 来源现已有实际默认实现，见[阶段优化组](#adaptive-stage-optimizer-dpp)和[装配依赖](#adaptive-controller-assembly-dependencies)；未把仅 Coalesce 的夹具规则表当作完整组。沿原 PlanChangeLogger 调用规则/batch 记录，原生输出 sink 接线另行保留，未声称日志/UI 已完整迁入。

**执行权威与当前接线。** AQE Read 执行要求既有 ShuffleExchangeRuntime 提供 owner-local `get_shuffle_rdd(actualShuffle, specs)`，相当于源 `stage.shuffle.getShuffleRDD` 的 native 接缝；无实际 provider 时明确拒绝，不能忽略规格委托原静态读，也不新建 Job、Attempt、OutputTracker 或安装账本。本轮未安装实际 native 分区规格 RDD consumer，未改既有 DAG/恢复、Coordinator 准入/安装或 Worker/公共 wire；Task 内计算继续交 DuckDB。已有受限 Coordinator coalesce 的历史运行证据不能外推为本源模块链已接线或已运行。

**验收与证据状态。** 新[数值夹具](../../modules/query/execution/tests/shuffle_partitions_util_test.cpp)注册正式 runner `spark_shuffle_partitions_util`，按原测试独立列出边界、大小和保留 skew 预期；[原阶段夹具](../../modules/query/execution/tests/query_stage_test.cpp)补读节点约束/属性、复制/canonical、local reuse、关闭/Origin/Single/混合叶子反例、Union 分组、exploding advisory、testing 与 production 夹取、显式 minimum/缺 defaultParallelism、最终阶段过滤和分布拒绝。source-free None、更多 group 权重、完整 join 组合、跨 frame/GC 和实际 RDD/默认 PG 调用仍需补验，不能把静态夹具记为运行通过。按用户要求未编译、不运行测试（包括 --list、文档/模块检查器）；仅源码对照、git diff 静态检查和完整 Git tree 独立审查。后续获准验证仍用正式 prepare_dev.py / run_tests.py。

**后续接线。** [OptimizeShuffleWithLocalRead](#local-shuffle-read-translation) 与合并规则现已进入[阶段优化组](#adaptive-stage-optimizer-dpp)。原切片未验证 requiredDistribution、native defaultParallelism、实际 getShuffleRDD、列式和 codegen 后处理、TableCache、阶段事件与重新规划、失败和取消终态。


<a id="local-shuffle-read-translation"></a>
<a id="optimizeshufflewithlocalread规则与计数适配已翻译默认rdd-未安装未验证"></a>
### OptimizeShuffleWithLocalRead 与分区计数

本轮开始工作区干净，从 `08ecb5c5f` 同步到 `aaaf54212`；期间保护本轮修改后再 fetch / fast-forward 并恢复至最新核对的 `origin/develop-spark` / `5330204c0e0427785510fedff8c0309444e8f032`。固定上游为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读 [OptimizeShuffleWithLocalRead.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala)、ShuffleExchangeExec.scala 的 numMappers/numPartitions/getShuffleRDD 角色及实际 getter、SQLConf.scala 对应配置，以及 AdaptiveQueryExecSuite.scala:193–207、258–312 的已有 coalesced 并行度/缺省 reducer 并行度与 preferredLocations 断言。没有运行 JVM suite，也没有将其非空 preferredLocations 断言算成本项目的物理本地读取证据。

**本轮最小完整规则切片。** [规则实现](../../modules/query/execution/src/adaptive/optimize_shuffle_with_local_read.cpp)沿原 AQEShuffleReadRule 模块复用 [AQEShuffleReadExec](../../modules/query/execution/include/lemo/execution/adaptive/aqe_shuffle_read_exec.hpp) 与两个 mapper Spec。原开关 `spark.sql.adaptive.localShuffleReader.enabled`（3.0.0、非 internal、默认 true）关闭时立即返回；直读 Stage 必须 mapStats 定义且 Origin 为 ENSURE_REQUIREMENTS / REBALANCE_PARTITIONS_BY_NONE，排除 SinglePartition。已有 AQE Read 还要求底层 Origin 为 ENSURE_REQUIREMENTS。保留 mapStats 检查先于 Origin 的顺序，未发布统计沿原断言拒绝，不把 pending 误当成 None。

根为合格 Shuffle 时直接生成 local read；其它树只通过 transformDown 处理 BroadcastHashJoin 的 probe 侧，不随意改写一般父节点下的 Shuffle。按原左侧 extractor→BuildRight、右侧 extractor→BuildLeft 顺序检查；使用已有 Join copy/withNewChildren 保留左右键、JoinType、build side、residual、NAAJ 标志与 options。源类注释提及 EnsureRequirements，但实际规则体不调用它；分布安全仍由原 optimizeQueryStage 的 ValidateRequirements 决定，不额外插入 Shuffle，也不新建安装权威。

getPartitionSpecs 保留 numMappers→正值断言→实际 numPartitions→advisoryParallelism 的顺序。没有旧 arrangement 时用实际 reducer 数作 expected parallelism；已有 arrangement 时用其长度。expected≥mappers 时用整数商 equallyDivide(reducers, expected/mappers)，按 map 顺序产生 PartialMapperPartitionSpec；expected<mappers 时 equallyDivide(mappers, expected)，产生 CoalescedMapperPartitionSpec。保留前部余数分配、整数向下取整、重复/空 reducer 区段，不使用 ceil、去重或自定最小切片数；显式保留 Int.MaxValue/单 bucket 的加一环绕以及零 bucket 除法失败语义。

**实际计数来源与职责。** 上游 `numMappers = shuffleDependency.rdd.getNumPartitions`，`numPartitions = shuffleDependency.partitioner.numPartitions`；后者不能一概用 outputPartitioning 的规划请求值代替，RangePartitioner 可能返回更少分区。本轮在既有 ShuffleExchangeRuntime 增加同一 actual Exchange 的只读 getter；未知 provider 明确拒绝，不用 bytes 向量长度、并行度配置或 1 兜底。[既有 native producer](../../modules/query/integration/src/aqe_observer/internal.hpp)从已核验 immutable ExecutionPlanSnapshot 的原 producer Stage.tasks.size 与其绑定 Exchange 的 bucket 数提供 Int 域计数，每次读取仍检查原 Exchange 身份。现 observer 只适配其已有受限 Hash 绑定；没有据此宣称完整 Range producer 已接入。Source plan/task/layout 与完整 selected manifests 的既有认证不变；新字段仅为原定义的常量事实，不选择 Attempt、不增 Task/Job、不复刻 OutputTracker，也不改变 generation/恢复语义。生产计数接线当前只有静态审查证据，未运行取证。

**验收条件及边界。** [原 spark_query_stage 夹具](../../modules/query/execution/tests/query_stage_test.cpp)补显式 RDD/partitioner 计数 provider、2 map/5 reducer 的 4 个顺序切片、沿用 coalesced 1/2/3 并行度、mapper 多于 reducer、empty local slices、Int.MaxValue/单 bucket、实际 reducer 少于 Range 请求数、None/pending/零 mapper/缺 provider、全部排除 Origin、直读与 wrapped REBALANCE 区别、SinglePartition、开关短路、左右 BHJ probe 及残余参数保留、错误 build 侧/嵌套一般节点反例、最终 requiredDistribution 回退和 final-stage 开关。还用显式夹具规则序列执行原 Coalesce→LocalRead→ValidateRequirements 方法链的断言代码；这不是默认规则组安装。实际 native producer getter 经过哪一次真实执行仍待验证；未用夹具计数值证明生产事实来源已跑通。

该切片只做源码对照、git diff 静态检查及固定完整 Git tree 独立审查，未编译或运行测试。[阶段优化组](#adaptive-stage-optimizer-dpp)已包含本规则。实际 getShuffleRDD、Block preferredLocations 与调度器的 locality 消费、UI metrics、PG 和阶段事件重规划都超出该次验证。Task 内计算仍由 DuckDB 承担。


<a id="rebalance-skew-translation"></a>
<a id="optimizeskewinrebalancepartitions规则与派生数值接线已翻译默认rdd-未安装未验证"></a>
### OptimizeSkewInRebalancePartitions 与派生数值

本切片起点为 `d9048a02c`，保护全部本轮未提交修改后 fast-forward 到核对的 `origin/develop-spark` / `b66bf7835c7b4bd718581957a2fb293ac72dc114` 并恢复。固定上游仍为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读 [OptimizeSkewInRebalancePartitions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewInRebalancePartitions.scala)、[ShufflePartitionsUtil.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala) 的 splitSizeListByTargetSize/createSkewPartitionSpecs/getMapSizesForReduceId，以及 SQLConf.scala 两项声明。测试依据为 [ShufflePartitionsUtilSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ShufflePartitionsUtilSuite.scala) 的八组切分数值与缺失 map 反例，及 AdaptiveQueryExecSuite.scala 的 SPARK-35725、SPARK-37063、SPARK-37357；未执行 JVM suite。

**已翻译。** [原规则模块](../../modules/query/execution/src/adaptive/optimize_skew_in_rebalance_partitions.cpp)保持开关短路、transformUp、仅 REBALANCE_BY_NONE/COL、default advisory → Stage advisory → mapStats 的判断顺序。此规则不排除 SinglePartition。只有 reducer bytes 严格大于目标才读取逐 map 大小；负数表示缺失 map，不能切分时保留普通 CoalescedPartitionSpec，最终规格数未改变则返回原 Stage。small factor 默认 0.2、严格范围 (0,1)，enabled 默认 true；保留源配置名称、版本和非 internal 属性。切分工具保留 1.2 合并阈值、小分区严格比较、尾段合并、map 顺序及源 Long 环绕加法；不按均匀字节估算分片。源 debug 日志未迁入，不计诊断模块完成。

**已接线的数值来源及必要差异。** 规则通过既有 ShuffleExchangeRuntime 的只读 getter 取同一 actual Exchange 的 per-map block bytes；通用 provider 缺失明确拒绝。上游由 MapOutputTracker 的 MapStatus 读取压缩大小，本项目沿既有 OutputTracker 认证的选中 Materialization 提取实际 stored_bytes，未另建 MapOutputTracker 或 Attempt 选择器。[native 派生快照](../../modules/query/integration/include/lemo/cli/native_shuffle_map_sizes.hpp)只保存数值，map 槽位遵循 immutable producer.tasks 的原布局顺序，不以 Task ID 大小或 manifest 到达顺序重排；未来实际 RDD reader 必须消费同一 map 槽位合同。缺失 map 为 -1；只有已有完整 dense 文件或 compact-empty 证明才可得到零，不将未记录块猜为零。快照构造在原完整认证之后，不替代认证；元数据空间随选中 block 元数据增长，未测性能。

native Submission 不保存 manifest、文件、租约、外来 shared owner 或图根；沿既有失效、换代、关闭事件仅撤销派生数值，撤销后读到全 -1，不修改输出选择、generation、恢复或调度状态。现 observer 仍只适配既有受限 Hash 绑定；不能据此宣称生产 REBALANCE/RDD 已接通。DuckDB 保留 Task 内计算职责，DAG、Attempt 与 OutputTracker 保留唯一执行权威。

**验收条件与证据缺口。** 已补原数值夹具、spark_query_stage 的开关/Origin/SinglePartition、缺统计/pending/缺 provider/缺 map、advisory 与 small factor、非根节点、最终分布拒绝和显式 Skew→Coalesce→LocalRead 组合断言；[native 数值夹具](../../modules/query/integration/tests/native_shuffle_map_sizes_test.cpp)已注册正式 CMake/CTest，覆盖原布局顺序、缺 map、foreign/missing block 及解除 manifest owner 后数值稳定。compact-empty、实际 observer 换代撤销/关闭和生产 RDD 切分读取尚无运行证据。测试代码存在不表示通过；该阶段只保留源码核对，没有编译、测试或静态检查运行证据。只做源码对照、diff 检查和固定完整 Git tree 独立静态审查；运行验收仍须后续获准使用 prepare_dev.py / run_tests.py。

**验证范围。** 本规则已进入[阶段优化组](#adaptive-stage-optimizer-dpp)。原切片未验证实际 getShuffleRDD 与切分后的原生读取、分布约束与运行时并行度、TableCache、事件和广播提交顺序、逻辑替换与统计失效、重规划、成本比较、失败或取消终态。


<a id="adaptive-subquery-reuse-translation"></a>
<a id="reuseadaptivesubquery规则与共享缓存消费者已翻译默认未安装未验证"></a>
### ReuseAdaptiveSubquery 与共享缓存

本切片起点为 `294c7b923`，开始时工作区干净，先同步核对的 `origin/develop-spark` / `3e08db32b2092961aa59597245d5e625c1122178`，期间保护本轮修改后同步并恢复。固定上游 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；实际核读 [ReuseAdaptiveSubquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ReuseAdaptiveSubquery.scala) 全文、AdaptiveSparkPlanExec.scala 的默认规则顺序和 AdaptiveExecutionContext.subqueryCache、SQLConf.scala 的 SUBQUERY_REUSE_ENABLED 声明/getter，以及 [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala):579–598 的 Subquery reuse 与 3027–3041 的 SPARK-43376。未执行 JVM suite；表缓存场景只作为上游共享缓存语义依据，不计本项目 TableCache 已支持。

**最小完整切片与已接线范围。** [ReuseAdaptiveSubquery](../../modules/query/execution/src/adaptive/reuse_adaptive_subquery.cpp)保持原开关短路、transformAllExpressionsWithPruning(PLAN_EXPRESSION)、ExecSubqueryExpression 匹配、实际 plan.canonicalized → getOrElseUpdate、指针身份比较及 withNewPlan(ReusedSubqueryExec(first)) 顺序。同一对象命中返回原表达式；不同对象但 canonical 相等时包装原代表，保留表达式 ExprId。遍历普通物理 children 的表达式，不递归进入表达式所保留的子查询计划；不能改用普通 ReuseExchangeAndSubquery 的递归语义。配置 `spark.sql.execution.reuseSubquery` 沿源 internal/3.0.0/default true 接入实际 SQLConf，不在构造时冻结为 bool。

复用既有 AdaptiveExecutionContext.cache_subquery 作为上游 reuseMap 的 owner-local 门面，继续由该 Context 持有 canonical key 和首个 BaseSubqueryExec；规则以受管 Member 保留同一个 Context，没有另建 map、弱化计划寿命或保存 native graph capture。上游 TrieMap 并发 first-writer 由既有 planning owner 串行访问适配；first-writer 行为和不同查询 Context 隔离不变。这里只复用计划，未增加物化成功、取消、Attempt、选中输出或恢复状态，也未执行子查询数据计算。未知原始计划/缓存合同错误保持传播，未吞异常伪装成优化不适用。

**验收条件与现有证据。** [既有 spark_reuse_exchange_and_subquery 夹具](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)已补原代表/表达式身份、不同对象 canonical 相等、同一 Context 跨规则实例/调用复用、查询隔离、不等 canonical、开关关闭不写缓存、物理 child 表达式遍历、保留子查询内部不递归、已有 Reused 包装及跨 frame/GC 保活断言；未新增数据后端。新 cpp 已纳入原 lemo_spark_execution，沿用原正式 CMake/CTest 注册。按用户要求不编译、不跑测试（包括 --list、文档/模块检查器），夹具存在不是通过证据。交付仅含源码对照、diff 检查与固定完整 Git tree 独立静态审查；后续获准验证仍须使用 prepare_dev.py / run_tests.py。没有本轮运行报告。

**验证范围。** [阶段优化组](#adaptive-stage-optimizer-dpp)已将本规则放在 PlanAdaptiveDynamicPruningFilters 之后并传入共享 context。规则的独立验证未覆盖生产子查询的结果计算和收集、跨控制器共享寿命、TableCache、阶段事件、逻辑替换、重规划或默认 Result action。


<a id="adaptive-broadcast-subquery-placeholder"></a>
### DPP 前置：SubqueryAdaptiveBroadcastExec（中间节点源码已接，完整DPP运行未闭合）

本轮从 `0778c15e1` 的干净工作区开始，保护本轮修改后同步核对的 `origin/develop-spark` / `c1de59d04a1b02a1925f384417490e3a09818250` 并恢复。固定上游仍为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读 [PlanAdaptiveDynamicPruningFilters.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/PlanAdaptiveDynamicPruningFilters.scala)、[SubqueryAdaptiveBroadcastExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SubqueryAdaptiveBroadcastExec.scala)、SubqueryBroadcastExec.scala、DynamicPruning.scala、subquery.scala 中 InSubqueryExec，以及 QueryPlan.scala 表达式字段枚举；读取 AdaptiveSparkPlanHelper.scala 确认控制器遍历依赖。测试依据实际读取 [DynamicPartitionPruningSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala):1217 起 SPARK-32509 canonicalization/exchange reuse 和紧接的广播复用资格用例；这些是完整 DPP 场景，未运行、未据此声称当前节点已有端到端证据。

**本轮最小完整切片。** 完整 DPP rule 依赖尚缺的 InSubqueryExec 结果状态、SubqueryBroadcastExec 的键收集/结果去重、AdaptiveSparkPlanExec.executedPlan/copy 和 prepareExecutedPlan 的真实共享控制器。未用抽象空实现绕过。本轮只迁入源文件中完整的不可执行中间节点 [SubqueryAdaptiveBroadcastExec](../../modules/query/execution/include/lemo/execution/subquery_adaptive_broadcast_exec.hpp)，保留 name、indices、onlyInBroadcast、逻辑 buildPlan、buildKeys、物理 child；它继承 BaseSubqueryExec 并具有一个普通物理 child。output/partitioning/ordering 沿 Base 委托，buildKeys 进入表达式改写，buildPlan 作为受管逻辑字段保存，不伪装成普通物理 child 或 Expression。

canonicalization 按源先以实际 child.output 规范每个 key，再 copy(name="dpp", keys=normalized, child=child.canonicalized)；indices、onlyInBroadcast 和原逻辑 buildPlan 保持原值，不擅自 canonicalize 或删除 buildPlan。普通复制/表达式改写保留其它字段，结构相等/hash 比较完整字段。源 @transient buildPlan 仍保留在本地规划图中，诊断 JSON 不将其宣称为可传输定义。所有计划/表达式边由 Member/Trace 持有，未增加 native owner/Attempt/输出缓存。doExecute 沿上游拒绝执行，未引入 UnsafeRow、逐行计算或广播数据后端；原生具体错误以 C++ logic_error 适配，未宣称 JVM 错误类一致。

**验收条件和证据。** 原 [spark_reuse_exchange_and_subquery 夹具](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)补字段/普通 children/表达式边界、输出属性委托、name/ExprId 规范、flag/indices/buildPlan 反例、子节点复制与 key 改写、执行拒绝、空键不增加规则级资格限制及跨 frame/GC 保活断言。新 cpp 纳入 lemo_spark_execution，沿用原正式 CMake/CTest 入口。夹具未运行；按用户要求未编译、未跑测试或 --list、文档/模块检查器。本轮仅源码对照、diff 检查和完整固定 Git tree 独立静态审查；后续获准验证使用 prepare_dev.py / run_tests.py，没有本轮运行报告。

**后继与剩余范围。** DPP 三分支、两类具体子查询规划节点及共享 prepareExecutedPlan 已接[阶段优化组](#adaptive-stage-optimizer-dpp)；[DynamicPruningExpression](#dynamic-pruning-expression-marker)和 InSubqueryExec 的[状态/native provider](#in-subquery-exec-state)继续复用。生产广播键提取/普通子查询完成收集、具体 controller copy provider 及 InsertAdaptiveSparkPlan 的完整子查询准备组仍未安装；默认规则表已装配不代表 DPP 数据执行可用；DuckDB 的 Task 内计算与 DAG/Attempt/OutputTracker 唯一执行权威不变。涉及原生键收集公共合同或核心当前计划/结果状态扩展时，须先列固定源码与必要适配再讨论。


<a id="dynamic-pruning-expression-marker"></a>
### DynamicPruningExpression（表达式与原生委托已接线，默认未安装、未验证）

本轮从 `aa0cfadf3` 的干净工作区同步 `origin/develop-spark` / `0b28a223de49ec012cadca65b93808c1cdfd742a`，期间保护修改后同步并恢复。固定上游 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；实际重读 DynamicPruning.scala 的 DynamicPruning trait / DynamicPruningExpression、subquery.scala 的完整 InSubqueryExec 结果状态，及已有 DynamicPartitionPruningSuite.scala 的 SPARK-32509 canonicalization/reuse 用例。源标记节点本身的直接委托定义是 true/false/NULL 断言依据，suite 仅说明完整 DPP 使用背景，不作为本项目已跑通的证据。

**已翻译及已接线。** [DynamicPruningExpression](../../modules/query/catalyst/include/lemo/catalyst/expressions/dynamic_pruning.hpp)保留 Predicate Boolean 类型、UnaryExpression 的 foldable/nullable、单 child、DYNAMIC_PRUNING_EXPRESSION pattern、复制及 canonical 结构。DynamicPruning 的 trait 角色用无状态 marker 配合现有 Predicate 模板表达，保持单个 Expression 子对象。源 eval/genCode 直接委托 child，本项目在原 CatalystExpressionCompiler.compile_bound 中直接编译同一 child 和原 CompilationScope，返回原 DuckDB 表达式，不制造新函数、求值器或值传输；child 不支持时继续原错误路径。没有把标记误当常量 true，也没有在编译时消除 child 的求值或 NULL 行为。源 JVM codegen API 不迁入生产。

**验收条件与证据。** 原 expressions 夹具补属性/pattern/复制/canonical 断言；原 catalyst_expression 夹具补 true/false/Boolean NULL、原生表达式定义一致及绑定 Attribute 输入域委托断言。沿用已有正式 CMake/CTest 登记，没有新增构建入口。按用户要求未编译、不跑任何测试或检查器（含 --list）；只做固定源码对照、diff 检查与完整 Git tree 独立静态审查，夹具存在不是验证通过。本轮无运行报告；后续获准验证用 prepare_dev.py / run_tests.py。

**结果合同与后续范围。** BaseSubqueryExec 的[原生完成结果接口](#collected-subquery-result-interface)与 InSubqueryExec 的[状态节点/显式 native provider](#in-subquery-exec-state)已接入。原生 result owner、Member/Trace 和本地完成值交接已按后续授权实现，未使用空数组/假 ready 或通用 codec。InSet 的 NativeLiteralValueSetPayload 仍只表示不可变 membership 描述，不是可写结果账本；marker 本身不持有结果。生产 collect、广播传输、默认表达式编译/prepare、DynamicPruningSubquery、SubqueryBroadcastExec 键收集及完整 DPP 三分支/default controller 仍未安装或完成，不计完整 DPP 已验收。


<a id="in-subquery-native-result-proposal"></a>
### InSubqueryExec 原生结果交接方案（已确认，完成结果接口及状态节点已实施，默认未接）

固定上游仍为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 subquery.scala:117–181。再次核对本项目 SparkPlan.prepare_subqueries/wait_for_subqueries、BaseSubqueryExec、PlanningRDD、原生结果 action 与广播 payload，及 NativeLocalRelationData / NativeLocalRelationSnapshot / catalyst_local_relation_data。已读取固定 DuckDB 2.0.0 ColumnDataCollection 的 types/count/append/scan 接口；它提供原生存储，不等于现有分布式子查询收集器。现项目只有 Broadcast 泛型前置角色及有限 payload/后端入口，没有可直接装配为 InSubqueryExec.resultBroadcast 的完整生产对象。用户已确认此最小公共进程内合同；完成结果接口与下节显式状态/provider 已实施，生产控制器与广播仍为后续。

**建议交接。** 增加受管的子查询结果角色，表达准确列类型、行数及封闭 native backing 身份；底层复用已有受控 Connection + immutable ColumnDataCollection backing 的实现和快照资格核验，不创建另一套存储或通用行 codec。不要把 LocalRelation LP 身份本身充当运行时子查询，也不把不可变常量 InSet 容器改成可写结果账本。BaseSubqueryExec 增加原 executeCollect 角色的 native collect 接口，ReusedSubqueryExec 委托同一 child；默认缺失 provider 明确拒绝。执行库只依赖规划/结果抽象，具体 DuckDB 收集、投影和 membership 仍在原生适配层，不让 execution 反向链接 master 或 CLI。

**保留原状态顺序。** InSubqueryExec 保留 child、plan、ExprId、isDynamicPruning、resultBroadcast、result；updateResult 先取得实际 collect 结果，再按 output.length>1 保留行值、否则取列0，赋值 result 后仅在 !isDynamicPruning 时发布 resultBroadcast。values 只反映本地 result 是否存在，已完成空集合与未完成严格区分。prepareResult 先检查 result/resultBroadcast 至少一个存在，仅 result 缺失且 broadcast 存在时读取其值；不引入额外 ready 位、Stage once 或新 generation。withNewPlan/withNewChild 保留源复制字段语义，canonicalization 规范 child/plan、ExprId=0 并清空两种结果。原 lazy inSet 的初始化时机和后续重复 update 行为应独立核对后保留，不顺手改成另一套刷新规则。

**不能跳过的两个边界。** 一是当前 SparkPlan.wait_for_subqueries 在 planning owner 内调用 update_result，不能在此新增阻塞 collect 或等待 Task 回调；实际执行等待须沿原外部 Result action/已完成 Future 交接，owner 只消费实际就绪数据。为完成该交接可能需要原有控制器事件入口配套，必须先核清可用调用方，不能以假 ready/空结果替代。二是 !isDynamicPruning 的 resultBroadcast 没有完整生产实现；不能把进程内 snapshot 直接命名成 Broadcast 后宣称跨 Worker 可见。生产广播的发布/句柄/释放与现有 runtime 的最小兼容接法仍须明确，缺 provider 必须拒绝，不删除源分支来声称完整 InSubqueryExec 迁完。

**验收范围。** 新增进程内接口需要原 executeCollect 委托、未完成/完成空集、单列/多列、NULL/重复值、失败和取消、broadcast-only 恢复本地 result、反复复制/canonical 清空、跨 frame/GC 及最后根释放的断言。原生 membership 必须用 DuckDB 定义/原生执行核对，不能在 planning 库实现 SQL 值比较。实际生产收集与广播需分别取证；夹具 provider 不能充当它们已接线的证明。用户仍禁止编译/测试，因此本方案不产生运行通过声明，也不扩大测试执行授权。已确认上述公共结果角色和 collect 接口范围；Worker wire、DAG/Attempt/OutputTracker、恢复及默认完整 AQE 不在此方案中授权改变。


<a id="collected-subquery-result-interface"></a>
### 已完成原生子查询结果接口（普通标量准备已接，生产广播仍未安装、未验证）

本包在保留上一包 marker 未提交工作的基础上保护修改后同步 `origin/develop-spark` / `d1f2260cb873ba3b85fdd4510b715a8c7784643a` 并恢复；用户已明确确认前节结果接口方案，仍不编译/测试。实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 subquery.scala:117–181，以及 basicPhysicalOperators.scala:901–916 的 ReusedSubqueryExec.executeCollect 精确委托。实际核读 SubquerySuite.scala 的 SPARK-27279 和 whole-plan reuse 对实际代表身份的断言，未运行 JVM suite。原方案中的结果接口本次落地，未计完整 InSubqueryExec 状态流完成。

[CollectedSubqueryResult](../../modules/query/execution/include/lemo/execution/collected_subquery_result.hpp)是仅代表已完成结果的受管角色，保存准确 types、row_count 和既有 LocalRelationData 存储对象；不创建 LocalRelation LP，不增加 Future、ready 位、发布单元或 Attempt 选择状态。非空对象可以表示真实零行结果，未就绪不能用零行对象代替。[BaseSubqueryExec](../../modules/query/execution/include/lemo/execution/spark_plan.hpp)增加 owner-local execute_collect 角色，缺 provider 默认明确拒绝；[ReusedSubqueryExec](../../modules/query/execution/src/reused_subquery_exec.cpp)沿源直接调用实际 child.execute_collect，不经过 execute/prepare、不添加缓存或调度。provider 必须只读取实际完成结果，不得在 planning owner 等待外部 Task；普通 SubqueryExec 已由 [B01 正式入口准备链](catalyst-rules.md#optimizer-basic-sql-closure)供给实际完成结果；通用/DPP生产广播收集不由该链补齐。

[组合适配器](../../modules/query/integration/include/lemo/cli/native_subquery_result.hpp)用已有 catalyst_local_relation_data / NativeLocalRelationSnapshot 封闭资格交接复用 NativeLocalRelationData 的原生不可变 backing。它只组合执行角色与原生适配角色，留在两者之上的入口层，不使 lemo_catalyst_duckdb 反向依赖 lemo_spark_execution；没有新增生产库依赖边。复用已有受控 Connection、精确类型校验和标准封闭 wrapper，原任意 shared Connection 仍拒绝；不扫描/投影/比较行、不引入 codec。结果与 backing 由 Member/Trace 和既有 native 资格生命周期保留，最后根释放后沿原收集机制回收。

原 spark_reuse_exchange_and_subquery 夹具补真实 DuckDB 两列含 NULL/重复的 collection 身份/行数、完成 typed 空集、not-ready 拒绝、复用/复制精确委托、失败传播、placeholder 缺 provider 拒绝、任意 Connection 拒绝，以及仅复用计划外根跨 frame/GC 保活与最后根释放。测试目标增加既有 lemo_catalyst_duckdb 链接以创建真实 native backing，仅测试链接，不修改生产依赖。没有声称上述数据完成了 InSubqueryExec 成员查询：此处保留原完整行数据，单列提取/多列行值、lazy inSet、resultBroadcast、canonical 清结果和原生 membership 已由[后继状态切片](#in-subquery-exec-state)接入显式 provider；生产广播/安装仍未完成。

本包与仍未提交的 marker 组成同一固定完整 Git tree 做独立静态审查。按要求未编译、不运行测试、--list 或文档/模块检查器；git diff 检查及源码对照不等于编译/运行通过，后续获准验证仍走 prepare_dev.py / run_tests.py。普通 SubqueryExec 的 Result action→collection 数据交接已在 [B01](catalyst-rules.md#optimizer-basic-sql-closure)接入，尚未运行；非 DPP 广播与完整 DPP/default controller 仍保留。DAG/Attempt/OutputTracker 权威、Worker wire 和恢复语义未改变。


<a id="in-subquery-exec-state"></a>
### InSubqueryExec 状态与显式原生 provider（已翻译，默认/生产广播未安装、未验证）

本轮保留前两包未提交代码，保护后同步核对 `origin/develop-spark` / `7d8d9aa0035af7040e9241e823866ec08e186537`，期间保护/同步并恢复。固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际重读 subquery.scala:117–181 全部 InSubqueryExec、DynamicPruning.scala planned marker、basicPhysicalOperators.scala ReusedSubqueryExec、SubquerySuite.scala 的复用/whole-plan 身份断言及原 DPP suite 的 canonical/reuse 主题；未运行 JVM suite。DuckDB 2.0.0 实际核读 DataChunk.GetValue、StructType 的列类型/名称接口及现有 native LocalRelationEvaluator.project/ExpressionExecutor、InSet 的精确 native IN 绑定闭包。

**已翻译的完整状态边界。** [InSubqueryExec](../../modules/query/execution/include/lemo/execution/in_subquery_exec.hpp)保留 child、plan、ExprId、isDynamicPruning、resultBroadcast、result 与独立 lazy InSet；Predicate Boolean、nullable=child.nullable、默认 foldable=false、PLAN_EXPRESSION/IN_SUBQUERY_EXEC pattern 不改变。update_result 保留 collect→按 plan.output.length>1 选择行值/否则列0→赋值 result→仅非 DPP broadcast 的顺序。collect/select/broadcast 的实际错误直接传播；broadcast 失败时已赋 result 保留，不擅自回滚。values 只查看本地 result，不读取 broadcast。prepare_result 先拒绝两者都缺失，然后仅本地缺失时读取 broadcast.value。prepared_in_set 在此后初始化一次；后续 update_result 不刷新已有 lazy 对象，与源一致。

with_new_plan/普通 child 复制保留结果、广播及原 ExprId，创建新实例时 lazy cache 重新初始化；canonicalized 规范 child/plan、ExprId=0 并清空 result、broadcast 和 lazy cache。所有图边经 Member/Trace，包括原生 provider 和 broadcast 角色，未存任意 native 图 capture。结果/广播使用引用身份参与普通结构比较，runtime 依赖不成为逻辑计划字段；不将 mutable 状态哈希当结果身份。原 JVM Array/Broadcast 改为前节已确认的受管完成结果与显式 broadcast 角色，没有新增第二份 ready/generation/Attempt 状态。

**原生适配与必要差异。** [NativeInSubqueryRuntime](../../modules/query/integration/include/lemo/cli/native_in_subquery_runtime.hpp)处于 execution 与 native adapter 之上的组合层，复用受控 Connection 和现有 native LocalRelationEvaluator.project；单列分支读取列0，已单列时共享原 backing，多列分支保留原 rows，在建立 InSet 时由 DuckDB 原生 struct 投影生成匹配 child 类型的行值。只在有限 collect→result.toSet 边界读取 DuckDB Value，沿已有 LiteralValueSet/NativeInBinding 形成不可变 membership 描述；值比较、SQL IN/NULL 和类型绑定仍由固定 DuckDB 实现，不另写 C++ SQL 比较/hash 内核或通用 codec。该边界有结果大小相关的拷贝/规划成本，未测性能、不宣称大型结果可扩展性。

多列类型/宽度与 child 不一致明确拒绝，不隐式 CAST。Spark 的 UnsafeRow/Scala SQL 求值器没有迁入；native NULL/复合值计算以项目固定 DuckDB 语义为准，Spark 仅为机制/状态 oracle。prepared_in_set 是显式 native 编译入口，调用方取得原 bound InSet 后用现有 CatalystExpressionCompiler 编译；未让 lemo_catalyst_duckdb 反向依赖 execution，也未将 InSubqueryExec 安装到默认 compiler/preparations。缺 collect/runtime/membership/broadcast provider 一律拒绝，不能以 fake empty/ready 代替。

**广播边界。** SubqueryResultBroadcast 和 SubqueryBroadcastPublisher 是明确的受管依赖角色；local snapshot 不自动变成 Broadcast。NativeInSubqueryRuntime 没有默认 publisher，因此非 DPP update_result 会在已写本地 result 后拒绝缺失真实广播。只有测试提供受管 fixture publisher/value，验证源状态顺序与身份，不证明 Worker 发布、传输、恢复或释放已接通。实际生产广播、外部 Result action→native collection 及默认控制器仍保留后续。

**验收条件和证据。** 原 spark_reuse_exchange_and_subquery 夹具补 not-ready 拒绝、nullable/pattern、原生标量 NULL/重复与完成空集、同对象 lazy cache、withNewPlan/child复制、canonical 清状态、broadcast 缺失后的 result 状态、显式 fixture 发布、broadcast-only 恢复及本地值优先、多列真实 native struct 投影、列0分支，以及独立 frame/GC 中 result/runtime/lazy cache 保活与最终根释放。新 cpp 编入原 lemo_spark_execution，无新增生产链接边。所有前包和本包组成同一完整 Git tree 独立静态审查；用户仍禁止编译/测试（含 --list、文档/模块检查器）。夹具存在不是通过；无本轮运行报告，后续获准验证仍走 prepare_dev.py / run_tests.py。

**剩余范围。** 本包不是完整 DPP：SubqueryBroadcastExec 键收集、SubqueryExec 真实完成数据、生产 broadcaster、默认表达式编译/prepare、PlanAdaptiveDynamicPruningFilters 三分支及共享 controller 当前计划/copy/重规划安装仍未接。现有 DAG/Attempt/OutputTracker 和 Task 内 DuckDB 权威不变，未改 wire、恢复、调度或默认生产路径。


<a id="adaptive-replanning-core-translation"></a>
### AQE 核心重规划方法组（原翻译批次；当前接线见控制链复核）

优先级已按用户要求转向首次真实重规划核心，暂停扩展 DPP 依赖；DPP/TableCache 仍属于完整 AQE 的待办。起点 `1c37aac29` 工作区干净，先同步核对的 `origin/develop-spark` / `4dabacfa55db26ccebc2d05791817aab14ca9f80`，期间保护本轮修改后同步并恢复。固定上游 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 [AdaptiveSparkPlanExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala):275–390、759–844 的完成后处理/采用与三方法、costing.scala、simpleCosting.scala、InvalidAQEPlanException.scala，以及 AdaptiveQueryExecSuite.scala:658 起成本增加拒绝、2385 起 SPARK-35794 自定义成本主题、3140 起 test evaluator。未运行 JVM suite。源码 cost 文件实际为 costing.scala，不以此前 CostEvaluator.scala 路径未找到推断上游缺实现。

**本轮最小完整切片。** 在原 [AdaptiveSparkPlanExec](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)内迁入 replaceWithQueryStagesInLogicalPlan、reOptimize、setTempTagRecursive、cleanUpTempTags 及源349–380的单次成本采用分支。currentPhysicalPlan/currentLogicalPlan/stagesToReplace 仍由同一受管 wrapper 持有：初始化取原 inputPlan.logicalLink，记录阶段创建结果按源把 newStages 前置。未另造控制器、Job、Attempt 或选中输出账本；这些是源方法跨 owner turn 的计划图字段，不是原 master AdaptivePlanState 的替代物。

替换先按当前物理树的 Stage 对象身份确认仍存在，再按 TEMP tag 优先/普通 link 次之取原逻辑节点，按物理 pre-order 首个身份/tag/link 命中节点处理部分逻辑子树。向选中物理普通 children 递归设置 temp tag，按逻辑对象身份 transformDown 替换为原 LogicalQueryStage；不按结构等价误替换其它 LP，不重复下降已包装 Stage 的非 child plan。统计失效复用原 invalidate_stats_cache，随后实际 AQEOptimizer.execute → Session SparkPlanner.plan(ReturnAnswer).next → post-planner strategy rules → preprocessing ++ queryStagePreparationRules。保留 inputPlan 为 Broadcast 而候选不是时恢复外层 Broadcast 的分支。仅类型化 InvalidAQEPlanException 返回 None；其它错误原样传播。

<a id="adaptive-native-stage-output"></a>
**原生物理键槽与逻辑 Stage 输出（源码已写入，未运行）。** [必要键槽准备](spark-plan.md#native-null-safe-set-keys)可以在物化 Exchange 前增加原生计算列；这些列不改变原 LP 身份。`replace_with_query_stages_in_logical_plan` 仍按原 TEMP/link 及对象身份选中逻辑/物理节点。若实际物理输出与原逻辑输出不完全一致，先逐个核原 ExprId、原生类型/annotation 及安全 NULL 性，再构造真实 ProjectExec 选择原字段/顺序，作为 LogicalQueryStage 的 physical_plan；缺字段、改类型或不安全 NULL 性直接失败。不能只让 LogicalQueryStage.output 返回窄 Schema、却仍把宽 Stage 原样交 Planner，也不为隐藏槽另造不能在原逻辑树中命中的 link。

该 Project 只影响重规划消费视图，选中的原 Stage 及其实际宽 Schema、物化/Attempt/恢复状态不变。新物理计划如需计算键仍走同一必要 native 准备；精确物理输出本来就匹配时不加投影。沿源 `computeStats/isMaterialized` 遍历真实物理 Stage；有 Project 的视图不伪装成 `isDirectStage=true`，依赖直接 Stage 的可选策略仍走原保守分支。没有承诺该视图能保留已裁隐藏列的全部分布优化或准确列宽估算。

本包实际补读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AdaptiveSparkPlanExec.scala::replaceWithQueryStagesInLogicalPlan/reOptimize 与 LogicalQueryStage.scala::output/computeStats/isMaterialized/isDirectStage；保留源身份、回链及统计路径，附加 Project 是物理键外置到原生槽位后的必要边界适配。未编译、测试或独立 review；隐藏槽 Stage 的实际重规划、选择/安装、取消及恢复仍未验收，不复用既有不含此适配的结果证明。

默认 [SimpleCostEvaluator](../../modules/query/execution/src/adaptive/cost_evaluator.cpp)保留普通物理树中 ShuffleExchangeLike 计数；forceOptimizeSkewedJoin 时沿源把负 skew Join 计数放 signed Long 高32位，保留 JVM Int/Long 位运算，不用 bytes 估值替代。Cost/SimpleCost/CostEvaluator 角色已提供受管扩展点；SimpleCost 与其它 cost 类型比较拒绝。原 JVM class-name 插件反射未迁入；默认 config→SimpleCostEvaluator 与显式 custom provider 选择已接入，见[装配依赖](#adaptive-controller-assembly-dependencies)；实际自定义实现仍须由 Session 提供，缺失明确拒绝，不偷偷选择另一个模型。

采用先评估旧成本再评估新成本；Cost.compare 与 Cost.equals 分开，保留源自定义成本的相等语义，不以 compare=0 替代 equals。更低成本，或等成本且物理计划结构不等时采用（不是比较指针是否不同）。采用前清候选普通物理树 temp tags，再成对更新 LP/PP、清 stagesToReplace；更高成本、等价计划或安全拒绝保留旧 LP/PP 与待替换列表。source 将部分共享节点的普通 logicalLink 在 replanning 中改写，源 temp link 机制保留，并不在拒绝分支自行还原/清除 temp tags。本方法组之后的事件提交与批处理见[阶段事件推进](#adaptive-stage-event-processing)；withFinalPlanUpdate 的非阻塞 action 主流程已接入，见[最终 action](#adaptive-final-plan-action)；完整默认装配及生产安装仍未接。

**回链与错误记录适配。** SparkPlan.set_logical_link 原保护继续在一般入口拒绝任何含 LogicalQueryStage 的逻辑图。本包只由同一 wrapper 的 re_optimize 创建私有栈作用域，收集本次 optimized LP 中实际 LogicalQueryStage 的同 owner Borrow，允许这些精确对象在当前 frame 的 planner/准备期间形成受管回链；退出或异常立即撤销，不是全局 bool 绕过，不为其它查询/任意 LQS 发证。隐藏 LP 的 EmptyRelation.logical/表达式子查询遍历保持。实际 LP↔PP/Stage 的环仍由原 Member/Trace 收集，scope 不进入受管/native长期字段。新 InvalidAQEPlanException 沿原 PlanningFailureSource/typed adapter 保存 actual plan 和 source 类型；增加内部 InvalidAQE 分类，不将图塞进 native exception_ptr，不改 wire/恢复错误协议。源诊断日志保留 hook 和原规则/batch logger，实际 UI/日志sink安装未据此宣称闭合。

**必要依赖与剩余阻塞。** actual AQEOptimizer、cost evaluator 与 post-planner 扩展已有原 wrapper 的默认装配，见[装配依赖](#adaptive-controller-assembly-dependencies)；完整 Stage preparation 已按[阶段准备组](#adaptive-stage-preparations)装配；preprocessing 仍是默认 throws 的明确依赖，不提供空规则生产装配。完整 queryStageOptimizerRules 与 DPP 规划已按[阶段优化组](#adaptive-stage-optimizer-dpp)装配，具体 copy/subquery preparations/defaultParallelism/collection backend 仍要求真实 provider。它们阻塞完整默认 controller，不授权用夹具 identity 规则替代。当前组件夹具仍提供实际执行依赖，不能用默认规则表完整宣称生产 controller 完整。源 master 的 AdaptivePlanState.prepare_revision/commit_revision、Coordinator 的未启动工作与输出围栏保持唯一执行安装权威；本包成本采用只更新 wrapper 计划图，未把它宣称为已安装 EP revision 或已继续真实 Task。

**验收条件与证据。** 原 spark_query_stage 夹具组合实际 AQEOptimizer、实际 QueryPlanner 迭代/ReturnAnswer 接线与实际 LogicalQueryStageStrategy，明确的 fixture strategy/物理规则仅隔离尚未安装的默认依赖。补完整/部分子树映射、已不在当前树的 Stage 跳过、publication 后统计失效、准备规则顺序、更低/更高/等成本不同结构/不同对象相同结构分支、InvalidAQE 安全回退与真实错误传播、Broadcast 根保留/不双包、接受后清tag/列表、实际 createQueryStages 后继 Result 创建、force-skew位成本，以及跨 frame/GC 的真实 LP↔PP 回链、typed failure actual plan 和最后根释放断言。测试目标仅为使用真实 native LocalRelationEvaluator 增加原 lemo_catalyst_duckdb 链接，生产模块未增加反向依赖。

按用户要求未编译、不跑测试或任何 --list/文档/模块检查器；源码对照、diff 检查和完整固定 Git tree 独立静态审查不构成运行通过。无本轮运行报告。后续获准验证仍用 prepare_dev.py / run_tests.py。当前交付为核心方法组与显式组合接线，**不是首次真实重规划执行闭环已完成**；下一关才是同一 wrapper 的 Stage 完成/失败事件、与真实 runtime/原执行安装围栏交接及继续执行。DPP/TableCache 暂停扩展，确有源调用阻塞时另列最小范围讨论。


<a id="adaptive-stage-event-processing"></a>
### AQE 阶段事件推进（原翻译批次；当前接线见控制链复核）

**范围与源码对应。** 在保留前一方法组未提交修改后，同步 `origin/develop-spark` 至 `ecfa08ae2` 并恢复，未改其它 worktree。本切片沿同一 AdaptiveSparkPlanExec 推进提交、完成批次、失败取消及下一次 createQueryStages。固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 AdaptiveSparkPlanExec.scala:290–380、879–907、969–979，QueryExecutionErrors.scala:1935 的多失败构造及 error-conditions.json 的 `_LEGACY_ERROR_TEMP_2235`；对照 AdaptiveQueryExecSuite 的 SPARK-30291 eager failure 和 SPARK-33933 Broadcast 优先主题。未运行上游测试。

**已翻译与已接线。** materialize_new_stages 按源记录新阶段并优先提交 Broadcast，绑定每次 materialize 返回的实际 Future；不以 Stage 缓存结果替代本次 Result action Future。每次 action 初始化自己的受管事件队列，Submission 持有实际 Stage/Outcome/原队列/共享 Context。deliver_ready 是显式 owner 适配入口，只接受真实完成 Outcome，不扫描和排序 readiness；成功时从实际 Shuffle runtime 读取既有 shuffle_id 并登记，随后入队，最后 cleanup_resources。重复投递不重复清理；cleanup 抛错仍保留已入队的真实事件。已有 native runtime 仅补只读实际 shuffle_id 访问，未知 provider 拒绝，未用 plan.id 猜测。

process_materialization_events 一次 drain 按到达顺序发布所有成功/失败；没有事件不推进。失败批次先取消当前普通物理树中的 Exchange Stage，再抛错，禁止继续重规划；eager materialize 失败先发布错误，取消时跳过该 Stage id。取消使用上游原因文字，普通取消异常记录而不替换原失败。单失败原样 rethrow；多失败保留首错误为 cause、其余按到达顺序作为 suppressed，源错误条件和消息保持。PlanningFailure 的 suppressed 图边沿原 Member/Trace 保存，typed exception 仅持原显式外部 handle，不以 native exception_ptr 隐藏计划图。成功批次调用原 replace/reOptimize/成本采用，再调用 createQueryStages(firstRun=false)，将新阶段结果交还下一 owner turn 提交；Result Stage 不再重规划。

**必要适配及尚未接线。** Spark 的阻塞 take/onComplete 由现有单 owner 上的显式完成投递和非阻塞 drain 承接；本包没有 watcher、轮询控制器或 native graph capture。实际异步回调注册/唤醒尚未安装，必须保留真实回调到达顺序。旧 action 完成仍入原队列，不污染新 action。C++ bad_alloc 保持 fail-fast，普通取消异常按 std::exception 处理；Scala SparkFatalException 解包和 JVM Throwable 完整层级未迁入，不宣称异常层级完全一致。最终结果取出/清引用与 isFinalPlan 已由[最终 action](#adaptive-final-plan-action)接入；实际执行 ID/UI 更新适配仍未安装。

现有 NativeAQEObserver 仍直接发布原 Shuffle 完成；新队列尚未安装到该生产路径，未引入同时生效的第二发布者。后续真实接线必须明确转交发布职责，不能并行双写。wrapper 成本采用仍只更新规划图；既有 AdaptivePlanState/Coordinator 的 revision 准备/提交、DAG、Attempt、OutputTracker 仍是唯一执行权威，实际 EP 安装与继续 Task 未完成。默认准备规则、DPP/TableCache 仍按前节保留，不用空规则补成完整默认组。

**验收条件和证据。** 原 spark_query_stage 夹具补 Broadcast 优先与实际提交绑定、pending/重复投递、到达顺序、发布前状态、实际 Shuffle id、成功批次进入真实核心重规划方法与下一 Result Stage、空队列不推进、旧 action 隔离、Result 完成绕过重规划、eager failure 跳过自身取消、多失败 cause/suppressed 及取消异常不替换原失败；同步 Cancelled 通过原精确 native qualification 发布并清理先前已提交阶段后原样重抛，通用 planning capture 的取消豁免不变。另补独立 frame/GC 的 Submission/队列/结果存活和 grouped failure suppressed 计划图保活与最后根释放。以上为已写断言，未运行。按用户要求不编译、不跑测试、不执行 --list 或文档/模块检查器，无本轮测试报告；仅源对照、diff 检查和固定完整源码快照独立静态审查。后续获准运行仍使用 prepare_dev.py / run_tests.py。

本项尚未运行验收；提交/发布身份以 Git 历史和交付记录为准，总览状态待统筹核定同步。关闭此组件切片不等于完整 AQE 或首次真实重规划执行闭环完成；下一关是实际完成回调与现有发布者的单一交接，再对接原 EP 安装围栏和继续执行。


<a id="adaptive-final-plan-action"></a>
### 最终 action：withFinalPlanUpdate 的 owner 回合适配

[AdaptiveSparkPlanExec](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_exec.hpp) 的 `begin_final_plan_update(handler)` / `advance_final_plan_update()` 将固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `initialPlan` 和 `withFinalPlanUpdate` 接到已有阶段创建、提交、事件批处理及重规划方法。实际核读 AdaptiveSparkPlanExec.scala:205–405 与 AdaptiveQueryExecSuite.scala 的 runAdaptiveAndVerifyResult / SPARK-30291；没有执行上游 suite。

首次 action 按原 post-planner strategy → queryStagePreparationRules 顺序准备并保留 initialPlan；初始准备不加入只属于重规划的 preprocessing。为避免 C++ 基类构造期调用未构造的派生 provider，准备发生在首个 action 的同 owner 回合，成功后复用。每次 action 从 inputPlan.logicalLink 初始化逻辑状态，从当前物理计划开始 firstRun 阶段创建，并保留该 action 的真实 handler。`ActionProgress.submissions` 返回本回合实际提交记录；外部调用方保留跨 frame 记录时必须导出 Root，按实际完成顺序调用 deliver_ready 后再 advance。无事件回合不重规划、不重复提交、不把 ready Future 当作已发布 Stage。该接口没有安装异步回调或等待器，也不是另一个策略控制器。

最终 Result Stage 发布完成后设置 is_final_plan，按源 lazy-once 语义调用 final-plan 通知 hook，然后取出并清除该 Result publication 的实际结果。typed null 仍是完成值；Exchange publication 保持。下一 action 保留当前物理计划和物化 Exchange，沿 firstRun 创建新 Result Stage、新 handler 和持续递增的 controller Stage ID，不重复初始准备。普通失败释放本 action 的 handler、逻辑局部状态、待替换列表和事件队列；失败 Stage 与当前物理计划保留原事实，晚到 Submission 继续指向旧队列。最终通知抛错时保留源设置后的 final-plan 标志及尚未取出的结果，下次 action 可重试 lazy 通知。单 owner 回合内拒绝重复 action 和重入推进，替代源同步 action 调用的串行边界。

默认阶段准备和优化列表已按原顺序装配；preprocessing 和 runtime provider 仍是明确依赖，没有用空规则或假完成补齐。默认 controller、真实完成回调注册、与 NativeAQEObserver 的单一发布交接、EP revision 安装及后续真实 Task 尚未安装；UI/execution-ID 通知仅留 hook，不声明实际事件已发布。当前接口消费的是原 action handler 返回值，不把 native completion receipt 当作结果数据。DAG/Attempt/OutputTracker、Worker wire、恢复语义及 DuckDB Task 内计算职责不变。

原 spark_query_stage 夹具增加初始准备与重规划的不同顺序、实际 Shuffle 完成→重规划→Result action、pending/no-event、重复 action/新 handler、typed null、Result 引用清除而 Exchange 保留、失败/eager failure、通知失败和重入保护，以及跨 frame/GC 的 action/handler/队列保活与末根释放断言。夹具提供明确规则和 runtime 依赖，不作为完整默认装配。代码及断言未编译、未运行；未执行 --list、文档或模块检查器，无运行报告。源码审阅不替代运行验证，完整 AQE 状态不升级。


<a id="adaptive-controller-assembly-dependencies"></a>
### 默认 controller 装配依赖：Session 扩展、optimizer、cost 与分布校验

固定来源为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AdaptiveSparkPlanExec.scala:84–146、AdaptiveRulesHolder.scala、AQEUtils.scala、ValidateSparkPlan.scala、partitioning.scala 的 ClusteredDistribution 默认参数及 SQLConf 对应声明。实际读取 AdaptiveQueryExecSuite 的用户 repartition/required distribution、SPARK-35794 自定义成本、SPARK-39551 invalid broadcast 与 SPARK-48155 空传播主题；没有执行上游测试。默认阶段准备与阶段优化组均已接；生产 controller 仍未安装。

- [AdaptiveRulesHolder](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_rules_holder.hpp)保存四类有序扩展：stage preparation、runtime optimizer、stage optimizer、post-planner strategy；全部图边经 Member/Trace，空扩展是合法的源默认值，不代表空默认规则。QueryExecutionSession 提供稳定的默认空 holder；NativeReadSessionOptions 可传入实际 holder，由同 Session 保留。现 controller 默认消费 runtime optimizer、post-planner、stage preparation 和 stage optimizer 四组扩展，均追加在对应源默认组之后。
- 同一 AdaptiveSparkPlanExec 默认创建并保留实际 AQEOptimizer，追加该 Session 的 runtimeOptimizerRules；NativeReadSession 的本地关系、CAST、投影、常量/Least、grouping 与日志依赖复用现有受控 DuckDB 规划服务。NULL-safe 键 default factory 沿原 native planner 明确拒绝，广播 all-null-key 特例的事实 provider 仍缺；不据此扩大原 native 语义支持域。
- 默认成本使用原 SimpleCostEvaluator；typed SQLConf 接入 forceOptimizeSkewedJoin（3.3.0、默认 false）与 customCostEvaluatorClass（3.2.0、optional）。显式 class 配置只交 Session 的 C++ provider，缺 provider 或返回空对象拒绝，不能回落到默认模型；未迁入 JVM 反射或宣称 NativeReadSession 有实际自定义插件。optimizer、cost、required distribution 由单 owner 在首次 action 初始准备前依源顺序建立并保留，适配 C++ 构造期间不能调用派生 provider 的约束；首次直接访问也初始化同一缓存。
- [AQEUtils](../../modules/query/execution/src/adaptive/aqe_utils.cpp)在当前已有 PP 类型域保留 root Hash repartition 的列键/显式分区数，经 Filter、local Sort 和保留键的 Project 递归；Project 隐藏键返回 None，其余节点返回 Some(Unspecified)。ClusteredDistribution 消费 Session 的 requireAllClusterKeysForDistribution（3.3.0、internal、默认 false）。subquery 总是 Some(Unspecified)，None 与 Unspecified 独立缓存。CollectMetricsExec 以实际类型递归 child；指标执行合同见[指标包](#collect-metrics-translation-design)。
- [ValidateSparkPlan](../../modules/query/execution/src/adaptive/validate_spark_plan.cpp)保留源递归：BroadcastQueryStage 只允许是 BHJ/BNLJ 直接 build child，probe 侧和普通子树继续验证，非法 Stage 抛原 InvalidAQEPlanException 并保留 actual plan。合法直接 build Stage 不展开内部 plan。该规则要求位于 EnsureRequirements 后；默认阶段准备组已将其放在原位置，不以单独调用替代完整装配。

现有 spark_query_stage、native_read_session、sql_conf 夹具补 holder/Session 接入、真实默认 AQEOptimizer 与扩展运行、成本默认/配置/缺 provider/单实例、分区要求与隐藏键/子查询、BHJ/BNLJ 合法与非法位置、Session 配置捕获、跨 frame/GC 与最后根释放的断言。新源文件编入既有 lemo_spark_execution；未新增生产库依赖边、Job、Attempt、输出发布者、wire 或恢复语义。按用户要求未编译、未运行测试、--list 或文档/模块检查器；断言存在不是通过，无本次运行报告。

阶段准备组见下节，剩余默认装配依赖为具体 controller copy、完整自适应子查询准备、preprocessing 和 native post-stage/provider；随后才能接 InsertAdaptiveSparkPlan、真实完成回调的单一发布交接及 EP revision。当前没有使用缩减规则表、identity provider 或源规则未接的默认开关宣称完整 controller 可用。


<a id="optimize-skewed-join-translation"></a>
### OptimizeSkewedJoin 规则翻译与阶段准备

当前原生准入与端到端验证范围见[终端单键 Shuffle Join 热点拆分](#aqe-terminal-skew-join)。

固定来源为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的完整 OptimizeSkewedJoin.scala、EnsureRequirements.scala、Utils.scala::median、SQLConf 的三个 skewJoin 声明及既有 ShufflePartitionsUtil。测试依据实际核读 AdaptiveQueryExecSuite 的 SPARK-30524 额外 Shuffle 回退、SPARK-29544 SMJ/SHJ 与不同 JoinType、SPARK-33832 force/required distribution；未执行上游测试。查找单独 OptimizeSkewedJoinSuite.scala 的官方固定路径返回 404，因此使用上述实际存在的 suite，不宣称上游没有其它测试。

[规则](../../modules/query/execution/src/adaptive/optimize_skewed_join.cpp)保留 transformUp 的两个源形状：未标 skew 的 SMJ 两侧 Sort→ShuffleStage，及未标 skew 的 SHJ 两侧直接 ShuffleStage。Stage 必须已发布物化、mapStats 定义且实际 Origin 为 ENSURE_REQUIREMENTS。Lemo 的终端单等值键 Inner／Cross SHJ 可在每侧 Shuffle 上保留一层仅含输入列或列别名的 Project，同样核对原 Stage 的物化与 Origin。JoinType 按源决定允许切分的左右侧；两侧 reducer 数必须相同，未知 mapper 大小沿原 utility 返回不可切分，provider 缺失/损坏仍传播真实错误。

阈值为 max(字节门槛, median×factor 的 JVM Double.toLong)，median 按源对排序后的 signed Long 求中位数、偶数项加法保留 wrapping，再至少夹到 1。切分目标是 max(query advisory, 非 skew reducer 的 wrapping sum/count)，不改用 per-Exchange advisory。复用实际 Stage runtime 的只读 map_sizes_for_reduce_id 和现有 create_skew_partition_specs；以 mapper 边界拆分，不能拆开的 reducer 保留原规格。一侧拆分时复制另一侧 reducer；两侧拆分按左外层/右内层生成全部配对；保留 native PartitionSpec 的数据大小，不创建 Job、Attempt 或第二份选中输出。

新增源 [SkewJoinChildWrapper](../../modules/query/execution/include/lemo/execution/adaptive/optimize_skewed_join.hpp)为纯规划 Leaf，实际 plan 通过 non-child Member/Trace 保留，分区/顺序/输出委托原 plan，直接执行明确拒绝。候选先按同一 EnsureRequirements 的 requiredDistribution 调用 ValidateRequirements；通过后去 wrapper；失败且 force=true 时用该同一 EnsureRequirements 重做必要准备再去 wrapper；否则返回整个原计划。wrapper 阻止重做准备时下降到已配好的切分输入，不是新执行阶段、RDD 或物化边界。SMJ/SHJ 的必要 copy 适配保留键、类型、residual、build side、require-all、Sort 元信息和计划 tags，并只改变孩子及 isSkewJoin。

typed SQLConf 增加 skewJoin.enabled（3.0.0、默认 true）、skewedPartitionFactor（3.0.0、非负、默认 5.0）、skewedPartitionThresholdInBytes（3.0.0、默认 256MB）；复用已接 forceOptimizeSkewedJoin 和 advisory。未添加额外阈值或自己的代价/切分策略；原日志/UI 的 debug 展示未映射。

现有 spark_query_stage 和 sql_conf 夹具补 4→9 对齐配对、左右/单侧/不可切分 JoinType、SMJ/SHJ copy、Origin/pending/None/间接节点排除、缺 mapper/缺 provider/不可分单 map、门槛相等、零 median/偶数 overflow、非 skew 平均目标、Double 饱和、额外 Shuffle 回退与 force 恢复，以及 wrapper 的 leaf/拒绝执行/clone/跨 frame GC/末根释放断言。新源文件编入原 lemo_spark_execution；无新增生产链接依赖。所有断言尚未编译或运行；按用户要求未执行 --list、文档/模块检查器或回归，无本次运行报告。

后续阶段准备切片已安装完整默认 queryStagePreparationRules；未改变 native SHJ/SMJ 或 AQEShuffleReadExec 的实际 RDD/provider 支持域，不构成真实倾斜 Join 执行、完整 AQE 或性能收益的证明。后续仍需沿原 owner 补齐其它默认依赖、实际 PartitionSpec RDD 消费及 controller/生产安装交接，不增加数据路径编解码或调度权威。


<a id="adaptive-stage-preparations"></a>
### 阶段准备与统一扫描

独立 Hive/V1 扫描执行体系已移除；来源经统一固定来源和 BatchScan 进入 DuckDB 读取，不再补齐旧 reader。裁剪、统计和布局证明仍按统一读取合同保留。本次未编译、未运行测试。

CoalesceBucketsInJoin 与 DisableUnnecessaryBucketedScan 仅消费已删除的 FileSourceScanExec，已从普通与 AQE 准备列表移除；不将其旧 bucketSpec 声明迁成统一 Scan 的真实布局证明。现有 Shuffle 分区配置及 EnsureRequirements 的分布/排序要求继续保留。

<a id="dataset-shuffle-adjustment"></a>
Spark 4.0.1 的 `AdjustShuffleExchangePosition` 只把 Shuffle 移到对象转换之前，以免普通 SQL 算子收到对象行。Lemo 已移除 [Dataset 对象执行](spark-plan.md#deserialize-codegen-definition)、该准备规则及 AQEUtils 的物理对象递归分支。逻辑层根重分区标记、通用分布要求和其余准备规则顺序保留。统一扫描的 Source/Schema/分片、统计、裁剪和 Task 资格仍由既有 owner 校验。

<a id="adaptive-stage-optimizer-dpp"></a>
### 阶段优化组与 PlanAdaptiveDynamicPruningFilters

独立 DPP 回退按 Spark 4.0.1 的三参数 `prepareExecutedPlan` 契约保留现有查询上下文。该入口通过普通 `InsertAdaptiveSparkPlan.apply` 使用物理属性判定 AQE 资格，回退验收要求控制器类型和上下文身份，控制器可以沿用普通插入的标志。测试使用要求按键聚集的物理聚合，覆盖广播复用关闭且允许独立计算的分支。

[读规划入口](../../modules/query/integration/src/native_read_planning.cpp)在首次创建自适应上下文时检查独立 DPP 的条件。需要启用准备阶段的 AQE、具备 Stage ID 分配器、打开 AQE 和动态分区裁剪、关闭 Exchange 复用，并允许在不能复用广播时独立计算。[NativeReadSession](../../modules/query/integration/src/native_read_session.cpp) 绑定 PrepareIndependentPruningSubquery，只向同一查询上下文返回该规则。固定快照下的 PG 和双 Worker 验证见[生产消费者](#dpp-与缓存-querystage-的生产消费者)。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际读取 PlanAdaptiveDynamicPruningFilters.scala 全文、AdaptiveSparkPlanHelper.find/allChildren、AdaptiveSparkPlanExec.queryStageOptimizerRules、QueryExecution.prepareExecutedPlan 三参数版本、SubqueryBroadcastExec.scala 全文、basicPhysicalOperators.scala 的 SubqueryExec、subquery.scala 的 InSubqueryExec 默认参数、HashJoin.rewriteKeyExpr/extractKeyExprAt 和 SQLConf 的 DPP 声明。测试依据读取 DynamicPartitionPruningSuite 的可复用广播、only-broadcast/probe/build、SPARK-35568；未执行上游测试。

[规则](../../modules/query/execution/src/adaptive/plan_adaptive_dynamic_pruning_filters.cpp)使用 root controller 的真实 Session SQLConf，DPP 开关默认 true（3.0.0）。只改写 DynamicPruningExpression→InSubqueryExec→SubqueryAdaptiveBroadcastExec→AdaptiveSparkPlanExec 的原形状，保留 pattern 剪枝及三分支：

1. 将 build keys 绑定到实际 executedPlan.output，建立候选 BroadcastExchange；仅在 exchange reuse 打开且 keys 非空、root 当前树中 BHJ 的实际 build child 与候选 sameResult 时复用。查找沿原 helper 穿过 Adaptive.executedPlan 和 QueryStage.plan，不搜索表达式子查询，也不把 BNLJ 当 BHJ。候选保留真实 logicalLink，经原具体 controller copy 接线建立新 wrapper，再创建 SubqueryBroadcastExec。
2. 无法复用且 onlyInBroadcast 时返回仍包在 DynamicPruningExpression 内的 true。
3. 否则按 indices 创建 Alias，并将同一 Alias 列表同时用于逻辑 Aggregate 的 grouping/output；通过实际 Session planner 与共享 context 准备独立自适应子查询，再创建普通 SubqueryExec。prepareExecutedPlan 直接 clone→createSparkPlan→完整子查询 preparations→fold，不额外调用 Analyzer/Optimizer。结果必须是使用同一 context 的 Adaptive 控制器。新 InSubquery 保留 value/exprId/native runtime，重置为 dynamic=true 且无旧结果/广播。

键布局采用现有 native BHJ 相同的 typed slots；不导入 JVM LongHashedRelation 的积分键打包/解包，也不创建 C++ hash table。两种 [Subquery 节点](../../modules/query/execution/include/lemo/execution/subquery_exec.hpp)提供源字段、copy/canonical 和输出属性。Broadcast 节点按 indices 报告原键类型/NULL 和 NamedExpression/Cast 名称，规范名 dpp；普通节点规范名 Subquery，支持可选最大行数。实际收集通过既有 SparkPlanRDDBackend 的提交和 completed-result 方法适配：prepare 只提交，execute_collect 只取得已完成 native collection，校验列数/类型/最大行数并用 Member 保留结果；缺 backend、未完成、失败不能当作空结果，canonicalized 收集明确拒绝。外部 backend 仍须实际执行普通 collect/take、广播键投影及必要 DISTINCT，拥有真实异步工作和失败结果；此处的节点夹具未执行真实数据，独立 DPP 的限定验证见[生产消费者](#dpp-与缓存-querystage-的生产消费者)。JVM 线程池、UnsafeRow、指标/UI 不迁入，不新增结果/Attempt 选择权威或数据 codec。

[AdaptiveSparkPlanExec::query_stage_optimizer_rules](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp) 按源保留 DPP → ReuseAdaptiveSubquery(shared context) → OptimizeSkewInRebalancePartitions → CoalesceShufflePartitions(actual Session) → OptimizeShuffleWithLocalRead，最后追加该 Session stage optimizer 扩展。合并规则的 defaultParallelism 通过受管 closure 延迟读取同 Session 的实际运行时参数，仅原配置 fallback 需要时访问，不猜常数；默认 provider 缺失明确拒绝。controller 与其 DPP 规则的互相引用均经 Member/Trace。最终 Stage 关闭 shuffle 优化时仍沿既有规则类型过滤和分布校验逻辑，不屏蔽 DPP/子查询复用。

具体 controller 的 copy_with_input_plan、Session 的 adaptive_subquery_preparations(context)、defaultParallelism 和 collection backend 为必要内部适配依赖，默认缺失 throws；没有用空/缩减准备组代替尚缺的 InsertAdaptiveSparkPlan。copy 包装核对新身份、输入/初始 executedPlan、共享 context、isSubquery、columnar 和无活动/最终 action 状态。具体 controller copy 现见后文 native factory；原验证使用夹具提供的 Aggregate 规划和子查询包装，未验证完整入口、后处理、真实完成回调与 EP revision 交接。

spark_query_stage 夹具补三分支、开关、同 context、新 predicate 状态、缺执行 backend 拒绝、五规则与扩展顺序/实例保留及跨 frame GC；reuse_exchange_and_subquery 夹具补具体节点提交一次/完成结果保留、row limit、广播输出/结果形状、canonical 名称及 native backing 的最后根释放。它们只提供明确 fixture provider，不冒称真实广播提取或子查询计算。定向 `spark_adaptive_dpp_planning` 已验证三分支、共享 context 和无执行 backend 的拒绝，`spark_data_source_v2_scan` 已验证扫描计划与运行时过滤夹具。全量 `spark_query_stage` 尚有其他失败，生产独立子查询与性能仍待验证。


<a id="adaptive-production-integration-scope"></a>
### 生产 controller 接入边界（范围已确认，接入进行中）

本节范围已由用户确认；候选准入、Coordinator 分流与显式 source Shuffle 投递组件代码已接，完整默认生产 controller/observer/backend 组合尚未安装，生产门禁未放开。前述规则/节点实现与本节生产安装分开计证。固定依据仍为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读 InsertAdaptiveSparkPlan.scala 的 applyInternal/shouldApplyAQE/supportAdaptive/buildSubqueryMap/compileSubquery，以及 AdaptiveSparkPlanExec.withFinalPlanUpdate 的阶段提交、完成事件发布和失败清理。源 controller 使用同一 context 递归准备子查询，完成回调只入队，controller 按事件更新其所创建 Stage 的 result/error 后重规划；不是另一 observer 再创建同一 Exchange 的 Stage。

**当前主链接缝。** `integration/src/aqe_observer/observer.cpp::ObserverState.fresh/observe` 为真实 Exchange 自行创建 ShuffleQueryStageExec，建立 submission/outcome 并发布 completion；原生 generation 失效会撤销 map-size 可用性，下次物化创建新 Stage。`master/query/coordinator.cpp` 在 DAG 完成回调调用 observer，并通过 `AdaptivePlanState.prepare_revision` 进入现有 native 候选选择，再以 `commit_revision` 将同一已验收快照交给 DAG/OutputTracker/Coordinator 安装。直接把新 AdaptiveSparkPlanExec 插在旁边，会形成不同 Stage/publication 和不同候选决策链。`NativeReadSession` 当前提供 native batch profile，`native_preparations.cpp` 明确拒绝 adaptive/subquery；`NativeSparkPlanRDDBackend` 尚无实际 collection provider。不能仅删除这些拒绝或增加成功占位方法就称接入完成。

**拟纳入的最小完整范围。** 这一步必须同时修改 entry/session/backend、原 observer、Coordinator 及 AdaptivePlanState 的候选交接，属于主执行路径和内部公共合同的接入：

1. 接入具体 controller、InsertAdaptiveSparkPlan/子查询准备和原生 post-stage 适配；由 query/result-action 生命周期保留其外部根。子查询沿同一 context，复制建立新的 wrapper 局部状态；不能保留跨 frame Borrow 或在 planning owner 同步执行 Job。
2. Spark 路径只有 controller 创建 Stage/接收 completion。observer 转为原生真实 materialization 的认证与投递适配，不为同一 Spark 查询另建可发布 Stage；旧非 Spark 路径保留自己的现有入口。OutputTracker 继续唯一选择 Attempt/输出，observer/controller 都不新增选择权威。
3. Spark controller 唯一决定 PP 重规划与成本采用；其候选经既有 native lowering 形成 EP 候选，交 AdaptivePlanState 统一 admission/当前版本和 generation 围栏，再沿原 commit_revision 安装。相同 Spark 查询不同时运行原 native 候选选型；保留 AdaptivePlanState/DAG/OutputTracker/Coordinator 的安装、预算和未启动任务约束，不在 wrapper 自行安装 EP。
4. 普通子查询 collect/take 和广播键 projection/必要 DISTINCT 由真实 native 执行提供。复用现有 PlanningJobExecutor/执行线程与 managed continuation 的运行位置，完成后回同一 owner 保存 CollectedSubqueryResult；广播复用必须来自同一实际广播物化，不能为了补结果另跑 build 查询或复制出第二份广播状态。不把 Range sampling 的专用文本键编解码扩成通用结果 codec。
5. 取消、失败、query close 和 generation 失效必须覆盖两侧：关闭实际工作并交 source failure 路径，撤销旧统计/读取资格，晚到事件不得发布给新 action。现有 observer 的 generation 行为与 source Stage/cache 的衔接仍需在实现时逐项核实；本方案不授权通过静默沿用旧 Stage 结果或削弱现有恢复校验来绕过该缺口。

最小替代方案是仅继续翻译入口/准备规则并保持生产拒绝，但它不完成本次生产接入目标。上述主链接入需独立静态审查，并补写单次发布/决策、同 context 子查询、collect 空/NULL/重复/多列、关闭/取消/失败/失效与晚事件、优化关闭的合法原计划及 EP 版本围栏断言；当前约束仍为不编译、不运行测试或检查器，故不能形成运行验收结论。本节没有新增 wire、执行阶段或恢复权威的方案；如实际接线需要这些扩展，仍须单独说明证据和影响。


<a id="source-adaptive-revision-admission"></a>
### Source 候选与唯一 EP 准入（代码已接，未编译/运行）

沿上述已确认接入边界，新增内部 `SourceAdaptiveRevision` 保存源候选、其精确 base snapshot、声明的 computation 变更 Stage 和实际 selected Materialization snapshot。它只是候选输入，不是可自行签发的选中输出或安装证明。`AdaptiveMaterializationObserver` 增加明确的 source-controls 模式及非阻塞候选入口；原 observer 默认保持 legacy 模式。此处尚无生产 source observer override，不将该入口存在写成生产 AQE 已开启。

Coordinator 在 consumer Stage 的 prepare 回合优先检查该模式；source 返回无候选、Worker 拒绝或预算拒绝时保留当前 EP，不落入原 native 选型。source 路径不先经过旧 coalesce policy/read-group 选型分支。候选必须针对当前 callback 的 consumer。source 准备为 provisional，其 adapter 必须保留上次已准入计划，待 finish_source_revision 的 installed/rejected 结果再确认或丢弃本候选；默认缺 outcome provider 明确拒绝。成功通知发生在 native commit 完成之后，通知失败沿查询错误路径传播，不能撤销已安装状态；拒绝通知不得改变当前 EP。两条路径共用原 Worker TaskBase 准入和 DAG/OutputTracker/Coordinator 安装回调；后者仍只替换未启动任务，共用相同 immutable snapshot，运行中 Task 继续保留旧基底。

`AdaptivePlanState.prepare_source_revision` 不选规则：核对 exact current base/query/original definition，认证每个 source 为 runtime lookup 返回的同一 snapshot、实际 generation 和 selected 集；核对 primary/secondary 绑定、revised/computation 声明域。当前 native 安装只支持固定 EP Stage 集、header、producer layout 和 table action；未声明 Stage/计算必须逐项相同，声明变更不能覆盖 absent Stage。候选 snapshot 仍经过既有完整 plan validation，原 revision 次数/字节预算、能力拒绝和 admission 后重入/源失效核对保留。新增 commit source fence 保存源指针、stage/generation/selected，在安装回调前再次向同一 OutputTracker lookup 核对；缺 lookup、失效、换代或 stale base 均拒绝。native 老入口调用合同保留。

固定来源仍为上述 Spark withFinalPlanUpdate 的 source 成本采用/事件回合，以及项目现有 AdaptivePlanState prepare/commit、observer authentication 和 Coordinator install；这里采用 Spark 决策与 native admission/安装分离，不迁入 JVM 同步等待，不新增文件/wire 编码、Stage 类型或恢复账本。已读取现有 typed_execution 的真实 EP coalesce/materialization 断言，并补 source Worker 拒绝、伪造 base/复制 source、generation 错误、声明缺失、admission 中 source 变化、commit 前失效、单次安装和 stale proposal 拒绝断言。未编译、未运行测试/--list/文档或模块检查器；断言存在不是通过，没有本批运行报告。

实际 Stage registry/completion queue 现已接下述[同实例投递组件](#source-shuffle-stage-registry)，普通 coalesced PP→EP lowering 已有[显式适配](#native-coalesced-revision)，默认生产安装和 NativeSparkPlanRDDBackend collection 仍未闭合。现有 observer 仍为原 native 路径建 Stage，source 模式不能同时复用该建 Stage 行为。后续必须提供实际单一 Stage/publication 接线并完成 generation/close/late event 合同，才能启用 source 模式和移除相应 native 准备拒绝；不得用空候选或 fake completion 宣称已经完成该接入。


<a id="source-shuffle-stage-registry"></a>
### Controller-owned Shuffle Stage registry 与完成投递（源码已接，集中验收受阻）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际读取 AdaptiveSparkPlanExec.withFinalPlanUpdate 的 materialize.onComplete、StageSuccess/StageFailure、offer-before-cleanup 与 owner 消费发布；已有 StageMaterializationSubmission/Queue 是该机制的原生适配。本批另核读 DAGScheduler.resubmitFailedStages、FetchFailed 的过期 attempt 排除、unregisterMapOutput，以及 ShuffleMapStage.isAvailable/findMissingPartitions；保留运行时选择/失效/重试所有权，不把观察到 Future ready 当作 Stage publication。

[NativeSourceShuffleStageRegistry](../../modules/query/integration/include/lemo/cli/native_source_aqe_observer.hpp)限定一次查询执行，按实际 EP、Exchange 绑定、原 mapper Task 顺序、shuffle ID 和 reducer 数发行 native runtime/outcome；当前只接正 mapper、Hash、多 bucket 的既有 native 域。它不分配 Stage ID、不创建 QueryStage、不决定 Attempt 或输出。实际 controller 在 source new_query_stage 中取得该 runtime，创建 Stage 并 materialize；调用方把真实 StageMaterializationSubmission 登记进 registry。登记核对 exact Exchange、同一 issued runtime、同一 outcome，保留 Stage/Submission Member；相同记录重复登记幂等，同 outcome 的实际 source reuse 记录可分别保留。Future 已 ready 而 Stage 尚未发布时，后登记记录也会入其自己的原队列。

`make_native_source_shuffle_query_stage_observer` 为显式 source 工厂，必须提供实际 source decision-owner factory；缺 provider、legacy provider 或另一 query 定义拒绝，不安装空决策 provider。registry 单次 claim，第二次/foreign claim 的失败不能关闭已经运行的第一实例。它是一个执行域的外部 Root lease，重放必须构造新的 controller/registry；不会把 native ProducerGuard、外部 Root、dispatcher 或 EP snapshot 放进 managed 字段。managed registry 仅保存原闭合布局数字/字符串及 Member 图边，外部 envelope 持有实际 ProducerGuard 和 immutable EP。

真实完成继续复用原 native observer 的完整选中物化认证：query/original definition、Stage、完整 Task/Attempt、manifest、empty-bucket/layout、各 port/bucket rows/bytes 与原 mapper 域。普通活动 cell 通过后只填充对应 outcome，再调用已登记 Submission.deliver_ready，将事件投递到该 source action 队列并沿源清理顺序执行；已退休历史域和已交接 Result 的完成仅认证替换元数据，不能填充旧 cell，见[恢复边界](#native-result-read-recovery)。多记录投递逐条捕获 cleanup 异常并继续其它 source 队列，最后重抛首个实际错误；同一 runtime/outcome 的清理失败不能截断其它已登记 Submission 的完成事件。没有第二份 Stage 或 ShuffleQueryStageCompletion 的直接发布；只有 controller 消费原队列后，实际 Stage 才成为 materialized/failed。数值读取不隐式观察或发布，须匹配 current snapshot 且 source Stage 已发布。源候选准备/安装回执转给同一个实际 decision owner，并保留既有非重入边界；本 registry 未覆盖的同 query Native Stage 完成提示继续转给对应 source adapter，不吞掉其独立完成域，foreign query/Stage 则拒绝。

失效撤销匹配 selected identity 的 native runtime/派生统计并通知 source driver。registry 保留按旧 outcome 的实际 Stage 失效历史，某一 controller 换代不能消费其它 controller 尚需处理的记录；重复旧通知不能撤销已经发行的新 runtime，旧 publication 不改写。需要重建的可见域由 controller 沿原创建路径取得新 runtime、登记新 Submission；observer 不自行建替代 Stage。只有已认证历史隔离域或 Result 交接域允许不重建旧 source cell 而接收严格更新的 native generation。历史替换见证可在后来创建新 cell 时重放，但新事件仍经原队列发布，旧代/重复完成不能填充新 Future。显式 controller/Result 接线和未验证边界统一见[恢复 owner](#native-result-read-recovery)，不据此声称默认生产安装或完整恢复已验证。

关闭时对 pending 的精确 outcome 投递真实失败（正常未完成关闭用预先创建的 close failure），仍只入原队列；全部 native runtime 即使 cleanup 抛错也撤销。source decision owner 仅关闭一次，原实际工作取消仍归 query/runtime owner；已成功的历史结果不改写成失败。关闭后晚到 completed/invalidated 不再通知 driver、不触碰新的 action；启动在 observer 构造前失败时可由 owner 调 abort_before_observer，不能让已提交 Future 永远 pending。构造失败保留实际原因，未取得 claim 的失败不会关闭另一实例。

现有 typed_execution 夹具补实际 ASPE 阶段创建/提交、同实例 Future→队列→source publication、Source Stage ID 计数、ready 后 reuse 登记、pending reuse 的 cleanup 异常 fanout、重复 claim/完成、其它 Stage 提示与 foreign query 拒绝、伪造摘要拒绝、失效撤销、显式 controller 换代与旧事件隔离、决策/回执转发、pending close 原因与启动 abort。夹具的具体 controller 只提供明确的规划/runtime 依赖，并在 source 发布后停止重规划；同 context 的退休/换代断言现见下一节，仍不证明生产 cache 恢复。生产模块依赖、Task wire、DAG/OutputTracker 权威未变；源码中存在这些断言不代表当前运行通过。

<a id="source-stage-logical-link-validation"></a>
**复用 Shuffle 的逻辑链接交接（修复已通过专项断言，待同步总览）。** 旧的复用 QueryStage 持有其逻辑链接，但原生恢复重建时查找的是未保存链接的内层 ReusedExchange。恢复现在创建新的复用 leaf，从外层 Stage 取得原链接并走原链接校验。正式 runner 的 `typed_execution` 中，`source_stage_observer_contract` 已通过双控制器依次换代、复用输出和逻辑身份保留、替换代统计与退役代拒绝断言。整项随后在独立的 `source_partition_spec_contract`（Range 输入 Stage 同时包含 Exchange）处失败。相同报告中的 `spark_query_stage` 与两个 source graph loss 专项通过。证据为 `runs/test-runner/20261209T154631Z-4051cc66/report.json`。

该显式 source observer 工厂尚未由 NativeReadSession/生产 Result action 默认安装；旧工厂仍供原 native 路径并保留其原 Stage 行为，二者不能对同一 source 查询重复挂接。concrete controller 和同 action 当前图/cache 退休见[下一节](#native-source-controller-factory)；默认安装与 collection backend 仍是后续接线；单 Hash row services 已由显式入口组装；显式 Result driver、PartitionSpec RDD 和单 terminal coalesced candidate 见后文，生产 AQE 门禁未放开。

<a id="native-source-controller-factory"></a>
### Native source controller factory 与同 context 失效退休（代码已接，未编译/运行）

`NativeAdaptiveSparkPlanExec` 是 entry 层实际 concrete ASPE；沿用完整默认准备/阶段优化规则、AQEOptimizer、cost evaluator、planner 和 Stage 创建/复用算法。`make_native_adaptive_spark_plan` 核对实际 lowering 签发的 NativeResultPlanBinding、原 EP validation 和已有 NativeAQEControllerContext 的身份，再为该执行发行新 registry，沿真实 Result controller 的同一 Stage ID 域创建 controller。绑定保留 lowering 原 Exchange 身份；source 装配及 Stage 子节点替换通过 `exchange_with_child` 请求 registry 从已签发 Exchange 实际创建派生对象，记录精确原域映射。registry 不接收调用方构造的等值 clone，不按 canonical 名称将新计算指向旧 EP 输出。普通 source backend 的该 hook 保持源 withNewChildren 行为。

`NativeAdaptivePlanServices` 是必须显式提供的 managed 协作者，负责实际 preprocessing、非 JVM post-stage 执行适配、真实 broadcast runtime 和非 Shuffle Submission 对接。managed 字段仅保留 Member 图边；它不能捕获外部 Root、dispatcher、Result driver 或 ProducerGuard。缺 services 拒绝构造，服务缺实现的真实异常沿源失败边界传播，不安装空规则、identity post-stage 或空候选 provider。source 每次 materialize 生成真实 Submission 后，在同一源异常边界内调用提交钩子，Shuffle 自动登记 exact registry，Result/Broadcast 转给真实 services。source copy 保留 context、共享 Stage IDs 和 services/registry，创建全新的 controller/action 状态；实际执行只能由外部非阻塞 action driver 调 begin/advance，不能阻塞 planning owner。

本批源依据为固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ASPE initialPlan、postStageCreationRules、createNonResultQueryStages 两次 cache lookup、materialize/onComplete 和 Stage 事件消费，及 AdaptiveQueryExecSuite 的 SPARK-30291/SPARK-47148 失败/取消断言；DAGScheduler.FetchFailed 的旧 attempt 排除和精确 map output 撤销亦已核读。Spark JVM 由同一 Shuffle dependency/DAGScheduler 补 map 输出；本项目 native 物化按 generation 固定，旧 runtime 已由 observer 撤销，因此适配为退休 source 当前图/cache 的旧 outcome 并新建 source Stage，保持已有 native DAG/OutputTracker 选择与补算权威，不增加 Attempt 调度或另一个输出账本。

`recover_invalidated_shuffles` 仅从该 registry 获取实际被撤销的 Stage。它要求 source action 处于挂起回合；evict 同一 context 中共享旧 outcome 的 stage cache 项，将当前可见的失效 Shuffle wrapper 还原为其实际 Exchange，再沿源创建/提交新 Stage。历史 publication 不改写，健康的下游 Stage 作为叶子保留，其历史子计划提到失效上游不意味着下游输出失效。恢复使用同一 action queue，保留其它 pending Stage 的事件；恢复从退役的外层 QueryStage 取得该复用 occurrence 的逻辑链接，在新建的 ReusedExchange leaf 上通过现有链接校验登记，再按原 output/ExprIds 新建复用 Stage 并接入新 outcome。每个 controller 记录自己退休的 outcome，后续恢复不会再次处理同一旧代；退休 outcome 的旧队列事件（含 failure）被排除，整批只有退休事件时不触发重规划。logical 回合从原始输入重新建立，保留当前健康 Stage 的替换链接，避免旧 LogicalQueryStage 继续提供撤销的统计。新 Stage/outcome 仍须由 registry 接收严格更新的 native generation。

依赖失效 Stage 的既有 AQEShuffleRead 会在变更图/cache 前明确拒绝，不能沿用旧 PartitionSpec 或把 Exchange 直接塞入旧 reader；reader 重建仍属后续范围。直接重建已进入 ResultQueryStage 的图仍明确拒绝，避免重提正在运行的 handler；实际 driver 对已准入的普通完整读域通过[Result 读取恢复交接](#native-result-read-recovery)接到同一 native runtime，完整默认组合尚未提供。共享 context 中其它 controller/subquery 的当前图仍需各自 driver 调用恢复；cache eviction 不等于其它 controller 已恢复。关闭、实际工作取消和 provisional PP 候选的 installed/rejected 回执仍由现有 observer/外部 driver/唯一 native admission 拥有；本类不擅自安装 EP；实际 Result driver 见下一节，普通 coalesced 候选 lowering 见[准入适配](#native-coalesced-revision)。

typed_execution 补 concrete controller 构造/copy/缺 services 拒绝，以及两个共享 registry/context 的 fixture controller 依次退休/换代、cache/各自 queue、复用 wrapper 输出保留、重复旧失效、新 Stage 创建、历史 publication 保留和旧事件隔离断言；恢复夹具仍显式隔离优化器和后端，不证明完整 factory→Result driver→Worker 执行。未编译、未运行测试、--list 或文档/模块检查器。显式 Result driver 现见下一节；默认安装、其它读域的 Result 提交后恢复、跨 controller/subquery 驱动、其它 candidate 家族和 collection 仍未闭合；显式单 Hash row services 见后文。


<a id="native-source-result-driver"></a>
### Source Result action driver（代码已接，未编译/运行）

`make_native_adaptive_result_action_factory` 是显式 entry 组合：核对实际 lowering/NativeResultPlanBinding、exact QueryExecution.toRDD/source、captured request 与该 Session 的 SQLConf shared identity、原 native Job 和完整 services/候选适配工厂；缺失则拒绝。每次 create 的 action 仅执行一次，native Job 的实际对象及 shared owner、执行定义、query 和 controller 域均须匹配；重放建立新的 AdaptiveExecutionContext、registry 和 concrete controller，共享的仅是原 Result controller 的 Stage ID 发行域，不跨执行复用旧选中结果。默认 NativeReadSession/原 Result 工厂尚未切到本入口。

driver 在同一规划 owner 的 captured request/Session 内调用 source begin；已登记 Shuffle 完成回调只推进同一 source advance，失效回调沿已有同 action recovery。源规则、成本选择、Stage 创建与 Publication 均仍归 ASPE。外部执行线程只调用一次原 `execute_native_result_handler`，沿既有 Coordinator/native Job 取得真实 DeliveredQueryResult 与 terminal receipt；没有嵌套执行、另建线程池/Job、轮询 Future 或阻塞规划 owner。进入 action 的线程检查先于执行互斥锁，防止重入 owner 等待执行线程。

Source Result handler 只发行真实 signal/outcome，向 source-issued native outbox 写入不可解引用的弱 plan identity 和 signal。managed DriverServices 转发实际 preprocessing/post-stage/broadcast providers，仅接管本 driver 的真实 Result Submission，不转给另一个 Result provider；其它非 Shuffle 提交沿原 services。外部 state 从实际 ActionProgress 导出 exact Submission Root、取得同 signal 的 ProducerGuard，先绑定失败结算资格再校验 Result plan。真实 `NativeAdaptiveRevisionDriver` 必须认证当前已准入 EP 对应的 Result PP；prepare/finish 委派同一实际适配器，保留 provisional/安装回执合同。它不在 driver 内选规则或签发输出，缺候选 lowering 不替代为空候选。

Coordinator 会在原生 handler 返回前关闭 observer，因此正常 observer detach 与 Result terminal 分开：正常 detach 不关闭 pending Result Future；原生返回后，driver 将唯一真实 NativeResultHandlerValue 填入该 Future、经实际 Submission 入源队列，再调 advance，由 source 发布/消费同一 payload instance，最后关闭候选适配器。没有对应 Result Submission、未收到正常 detach 或 source 未消费实际值均明确失败。源 controller 的最终标记只能来自真实 Result 事件，而非 native completed 提示或数值统计。

原生执行失败或取消沿实际 exception_ptr 回到同一 Future/源失败队列，保持 Cancelled 的原类型；失败 abort 也恢复同一 captured request/Session，关闭/revisions close 单次执行，cleanup/适配器关闭错误不替代原失败；适配器 terminal close 仅为清理通知，其异常也不能覆盖已发布的成功。尚未创建 observer 的启动失败由 registry.abort_before_observer 结算已登记的 Shuffle；已 claim 的执行由既有 observer close 管理。成功 observer detach 后晚事件由原 registry 围栏，不再驱动 source。外部 state/observer factory 使用 weak 连接，managed 图不持有 dispatcher、外部 Root、ProducerGuard 或 revision driver；释放 factory/action 后才能回收其必要 Session/PP 根。源 registry 允许真实无 Shuffle 执行的空绑定，原 legacy Shuffle observer 的空绑定拒绝保留；source observer 从 factory registry 显式重新 export Root，不复制不可复制的 Root facade。

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：已核读 ASPE.withFinalPlanUpdate 的 handler→materialize→StageSuccess/Failure→take result、QueryStageExec.scala 的 ResultQueryStageExec captured-thread-local handler/Future 完成，以及 AdaptiveQueryExecSuite 的 SPARK-30291/SPARK-47148 失败/取消边界。适配保留原 native 执行线程和已存在 PlanningRequestContext，使用 owner 分回合推进代替 JVM blocking queue/thread pool；实际 Worker 计算、取消裁决、结果租约与 receipt 认证沿既有实现。未核对/迁入 JVM UI、codegen 或线程池。

native_aqe_rdd_execution 增写实际 no-Shuffle NativeReadSession→QE→lowering→factory→Coordinator 的 local/remote、factory replay fresh context、单 action/单 Job、真实取消、Result-plan 拒绝先于 native dispatch、缺 revision provider/foreign QE/foreign request 拒绝、成功失败关闭的 actual Session/request、source final、单次 close/close 异常保留成功及 Root/Runtime 释放断言。fixture 明确只提供已降低固定 PP 的 post-stage 适配，网络 AQE 修订关闭时其候选 provider 若被调用即抛错；它不证明 Shuffle 后重规划、candidate lowering、完整 preprocessing/broadcast/collection 或跨 controller 恢复。所有断言未编译、未运行，未运行 --list 或任何文档/模块检查器，无本批运行报告。默认生产门禁保留；PartitionSpec 的 RDD/选中输入域见[读取域接线](#native-partition-spec-reader)；普通 coalesced lowering 与显式 row services 见[准入适配](#native-coalesced-revision)，其它候选/输出模式的 services 仍未提供，不能据显式 driver 的存在宣称完整生产 AQE 已启用。

<a id="plan-adaptive-subqueries"></a>
### PlanAdaptiveSubqueries 完整模块

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `PlanAdaptiveSubqueries.scala` 全文已实际读取并按移植索引核验 SHA256 `c85cb389cadd9e7f7bf139010ec0868c8cd366dcf57deb1eec833c72d489ca6a`。实现按源依赖于正式 ScalarSubquery、InSubqueryExec、DynamicPruningSubquery 及 SubqueryAdaptiveBroadcastExec，不用 pattern 或显示名称伪造缺失节点。

三分支保持原职责：Scalar 从 ExprId.id 精确取得已编译物理计划，包装两行收集工厂；IN 保留单值或 `col_i` 多值结构，标记非 DPP；DynamicPruningSubquery 保留原 build plan、build keys、广播键索引和 onlyInBroadcast，产生原自适应广播占位及 DynamicPruningExpression。map 缺项明确失败，不按 SQL、名称或 canonical 相似性猜计划，不在改写规则内重新调用 planner。C++ map、Session 与返回节点均沿 Member/Trace 保活，不新增执行结果或 Attempt 权威。

必要适配限于由实际查询 Session 提供 DuckDB 单值/结构绑定和已完成 collection 的 typed runtime；原生编译器保持既有依赖边。实际读取固定 `AdaptiveQueryExecSuite.scala:353–387,963–970` 的普通及后续阶段标量、IN 子查询主题；这些上游端到端测试未执行，也不等于本项目已有相同覆盖。`spark_plan_subqueries` 负责本模块的 map/身份、三分支、拒绝和规划图生命周期断言，当前较大模块批次尚未构建运行。InsertAdaptiveSparkPlan 的真实调用、完整 source controller 与 Worker 执行仍按前文剩余门槛推进，不以此模块存在宣称完整 AQE 已接通。

<a id="ordinary-dpp-translation"></a>
### DynamicPruning 与普通 DPP 规划模块

`CORE-EXECUTION-PREPARATIONS` 依固定 Spark 4.0.1 的 `DynamicPruning.scala`、`PlanDynamicPruningFilters.scala` 全文，补正式 DynamicPruningSubquery 及普通规划规则。节点保留 pruning key、build plan/keys、广播键索引、onlyInBroadcast、ExprId/hint、原 resolved 单键资格、copy/canonical 和子查询改写合同。它与原 DynamicPruningExpression marker 分层，未以显示名称或 TreePattern 代替真实节点。

普通规则保留源三分支：可复用真实 BHJ build 时建立广播子查询；onlyInBroadcast 且无法复用时形成 TRUE 剪枝标记；否则建立按所选键聚合的逻辑 IN 子查询，继续交由后续 PlanSubqueries。Hash 广播键沿原生 typed key slots 适配，不迁入 JVM Long 打包或另一套键计算。是否成功广播、真实 collection 及 Worker 读取仍由原 runtime 拥有，不由改写规则伪造完成。

实际读取固定 `DynamicPartitionPruningSuite.scala:758–818,1241–1280` 的广播复用、退 TRUE、独立子查询及复用资格主题，suite SHA256 `9138e98afc65e40555d1d6d3b8a217e5c69fec69a46097ba039ddd0d375fe65f` 与移植索引匹配；没有执行上游测试。`spark_plan_dynamic_pruning_filters` 已有逻辑节点、三分支、左右 build、禁用、失败及 GC 断言，当前模块批次尚未构建运行。规则由普通 QueryExecution static preparations 按源位置消费，通用默认入口、完整 InsertAdaptiveSparkPlan 与实际 DPP 后端仍未据此关闭。

<a id="logical-partition-pruning"></a>
### DPP 逻辑插入与清理源码模块

固定 `PartitionPruning.scala` 与 `CleanupDynamicPruningFilters.scala` 全文已译入原 dynamicpruning 模块，依[真实文件关系](spark-plan.md#v1-file-relation)、HiveTableRelation 和 V2 SupportsRuntimeV2Filtering 的实际分区/过滤引用资格判断。PredicateHelper 补源 Project/Aggregate alias、Leaf、Union ordinal 和其余子树追踪；选择性判断为元信息启发式，未在 C++ 执行业务表达式。

插入保相关 Subquery/streaming 排除、已有 DPP 不重复插入、左右 Join 合法侧、真实 Join keys 和 onlyInBroadcast；统计收益沿 NDV/fallback ratio 与缓存/叶子开销，exchange reuse 和无收益回退按源顺序。Cleanup 保可确定过滤/常量等值下不必要 DPP 清理、合法 leaf 过滤链停止和其余位置 TRUE 替换，不把尚未执行的 DPP 当作已经过滤了业务数据。优化关闭保留原合法计划。

HiveTableRelation 保五字段、data/partition schema 断言、规范化与 ExprId/newInstance，以及 catalogStats→tableStats→明确失败的原序；CatalogTablePartition 为六字段元信息，不引入 Hive 读取引擎。V2 named-ref 复用公共 V2ExpressionUtils，不复制解析器。JVM 字节方法的 StaticInvoke 没有本项目 producer，选择性资格使用现有 typed 原生字符串谓词；native 默认 Literal 和统计解析仍遵守各自真实 provider 能力。

SparkOptimizer 已按源用实际 PartitionPruning → RowLevelOperationRuntimeGroupFiltering(OptimizeSubqueries) 组装完整 PartitionPruning batch，后者源码状态见下方 owner；Cleanup 批次已按源由 CleanupDynamicPruningFilters/BooleanSimplification/PruneFilters 组装。[SparkOptimizer 的批次装配](catalyst-rules.md#spark-optimizer)与生产 Join、DPP 及扫描后端的实际执行分别核验。本包仅源码，未编译、测试、增加 tests 或 review，不将上游测试阅读当成执行证据。

固定源码实读 PartitionPruning/CleanupDynamicPruningFilters 全文、predicates.scala 117–150/291–302、SupportsRuntimeV2Filtering 全文以及 Hive/catalog 上述源段；前两规则和 DynamicPartitionPruningSuite 摘要已对固定清单。测试源码实读 DynamicPartitionPruningSuite 286–333、361–418、455–486、1118–1154、1621–1689 的禁用、收益、ExprId、非确定过滤、Union 常量键及 streaming 主题，未运行。原生分区选择与重装、DPP Task 消费、完整广播/子查询 runtime、HiveCatalog/serde 和 CatalogTablePartition.toRow 不在本源码包的运行实现声明中。

<a id="native-partition-spec-reader"></a>
### Native PartitionSpec RDD 与选中读取域（代码已接，未编译/运行）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：已核读 ShuffleExchangeExec.getShuffleRDD 的同 dependency 构造，以及 ShuffledRowRDD 的四类 spec→getReader 区间、分区顺序、partitioner 与 preferred-locations 分支；对应规则测试沿已读 ShufflePartitionsUtilSuite、CoalesceShufflePartitionsSuite 的合并/切分边界。采用源 mapper/reducer 半开区间，不重选规则、不按字节估算 map、不合并/去重重复的分区；native 仅提前拒绝未知 spec 和越出实际 Int 布局的区间。当前 registry 仍限定正 mapper 的 Hash/multi-bucket 原生域；无 mapper、Range、Gather 等其它注册域不因此放行。

`NativeShuffleQueryStageBinding.reader` 是可选的 exact NativeShuffledPlanningRDD 来源；source registry 核对原 EP producer storage schema、actual Exchange identity、真实 shuffle handle/ID、原 mapper 数及 reducer 数后绑定。本次 registry 的 reader map 和 source Stage 用 managed Member 保存原 reader lineage，reuse/copy 保留该 Member。runtime.get_shuffle_rdd 的新增 owner-local 参数显式传入它，native runtime 不持有或恢复规划对象；不把 lineage 放入共享 Exchange tag，避免延长 legacy 根的资源寿命。每次 action 均重新核对当前 EP 布局。legacy 工厂仍丢弃这个新增字段，仅 source Result factory 显式保存 reader Root，保留原 legacy metadata-only Runtime 释放边界。

真实 `completed` 完整认证原 materialization 后，为具备 reader lineage 的 source Submission 发行一个 generation 对象；按原 EP mapper Task 顺序映射实际选中 Task/Attempt，复制该 port 的非空 payload 元数据。稀疏缺项只有在该完整认证已证明布局完整、对应坐标为空后才代表空桶；不从缺失 producer 推导空数据。每代元数据由该代全部 spec RDD 共享，保留完整 OutputFile（URI/指纹/packed Parquet 顺序等）与实际 producer 身份，不搬运行数据，也不另选 Attempt。没有 reader lineage 的 source/legacy 路径不额外复制这些 payload 元数据，缺 provider 继续拒绝。

source Runtime.get_shuffle_rdd 生成真实 `NativeAQEShuffleReadRDD` 和 owner-local PlanningRDD 视图。native core 保留原 Context、同一 ShuffleDependency/handle 的原 RDD lineage、owned spec 值和可撤销的原生 generation 元数据，不保留 managed graph、dispatcher、Root、ProducerGuard 或 Master Materialization snapshot。视图用 Member 保留原 planning reader。Coalesced 读取所有原 maps 的 reducer 区间；PartialReducer 读取指定 maps 的单 reducer；PartialMapper 读取单 map 的 reducer 区间；CoalescedMapper 读取指定 maps 的全部原 reducers，后者 reducer 数须与原依赖一致。partition 数/顺序完全来自 spec 数组；仅全 Coalesced 且 start 不重复时沿源建立 CoalescedPartitioner，其它情况没有 partitioner，不增加全覆盖、排序或均匀分片猜测。

`selected_inputs` 严格核对真实 RDD Partition 对象，返回原 mapper 顺序的 reducer-domain slices 及该区间内实际非空 payloads；空桶保持区间中的隐式已认证空坐标，避免按 maps×reducers 展开。spec 与 partitioner/partition 数是历史声明；实际输入选取在前后核对该代当前资格。invalidation 和 query close 撤销同一 generation，释放其 payload snapshot（在途选择仅保留自己的临时 shared view），旧缓存/外发 core 后续选取均失败。显式新 Stage/新 native generation 使用新对象，旧 DTO 不会被重新激活；现有 registry 对旧完成/重复通知的围栏保留。失效不会改写历史 Source Stage publication。

实际数据通道仍是原 Worker EP Shuffle IO。该 RDD 是规格/选中输入域视图，四类 specs 中仅普通完整 coalesced 区间有[消费 Task lowering](#native-coalesced-revision)，其余规格尚未降低；数据读取未运行验证；native direct compute 和 locality lookup 保留明确拒绝，不提供第二个行 reader、Codec、任务执行阶段或 SparkEnv IO 后端。已有普通 coalesced PP→EP candidate lowering 消费此域，并复用原 SourceAdaptiveRevision 的 exact snapshot/generation/selected fences 和 Worker TaskBase admission；这些 owned descriptors 本身不签发调度/读取权限。默认生产入口和其它 AQEShuffleRead 恢复拒绝仍保留，不能把构造 RDD/选取元数据写成 SQL 或 Worker 行读取已通过。

typed_execution 增写 actual native Range→Hash RDD/原 EP lowering→source controller/Future→materialization 认证→runtime.get_shuffle_rdd 的静态夹具；选中 manifest 是明确的元数据夹具，不实际生成/读取这些 Parquet payload。断言覆盖四类 spec 的实际 map/reducer 区间、重排 manifest 不改变 mapper slot、empty 坐标、原依赖同实例、coalesced/重复 starts partitioner、越界/foreign Partition 拒绝、失效/新代 Attempts/关闭后旧 core 拒绝，以及不携 planning lease 的外发 core 跨 heap close。fixture 在实际 Source publication 后停止优化器，不证明完整 AQE replan 或 reader-aware candidate 安装。所有新增断言未编译/运行，未执行 --list、文档/模块检查器，无本批运行报告。


<a id="native-coalesced-revision"></a>
### 普通 coalesced 候选 lowering 与 Result 准入（代码已接，未编译/运行）

`make_native_coalesced_revision_driver_factory` 为显式 source Result action 提供实际候选适配器：接受一个 terminal Hash consumer，或下述[中间 consumer](#native-intermediate-coalescing)，两者都要求一个已声明普通 read group、完整原始 map 域和有序连续全覆盖的 CoalescedPartitionSpec。Spark 已翻译规则选择 reducer 区间；entry 不再运行 native 字节/并行度策略。`coalesce_shuffle_reads_to_boundaries` 只按该区间合并原 Task 输入，保留计算、producer Exchange、原 TaskId/Attempt 和 table/result 契约，输出 SourceAdaptiveRevision 交原 Coordinator→AdaptivePlanState→Worker TaskBase admission。其它非 terminal 形态、双输入、skew/local-read、带空区间/省略空 reducer 的 specs 及其它计算改写保留原合法计划，不扩成本批已支持域。

实际 lowering 在 NativeResultPlanBinding 中额外签发不保活的原 reader/Exchange 身份及最终 EP exchange/stage/port 映射，独立于可选 coalescing 开关。source factory 沿同一次实际 PlanningRDD 的 child 位置递归收集 Hash cuts，再通过同一 registry 重组物理祖先；每一 child 必须与真实父 RDD 的原 region 相符，禁止按名称、canonical hash、schema 或 Task 数猜映射。首次入口仍先验证原 Result 计划/EP 同次 lowering。基础装配按实际 lineage 递归接入串联 Hash（不在第一层停止）；无精确 child 对应、未降低的 Exchange 类型或重复共享绑定仍拒绝。原 coalesced Session 入口仍限单 Hash；候选适配器也可由两级链显式入口用于末端 consumer，见[两级 Hash Result](#native-chained-hash-result)，不据此开放多 Shuffle 联合修订。Native reader generation 仅额外保存实际物化的 weak ownership 标记，以拒绝等值拷贝；不保活全量 Master snapshot，不产生新的输出选择权。

串联链中，source 仍按下层完成后创建上层的原顺序提交 Stage；registry 只将各 producer 的已认证 completion 投递到对应原队列。派生 Exchange runtime 认证实际 source 对象，同时以单独的不保活身份核对原 lowering reader，不能将任意同 schema reader 接入。子节点替换要求计算结构保持，内含的 Shuffle 边必须已有精确签发身份，QueryStage 必须持有该域未撤销的 runtime/outcome。生产 Stage 内的普通 coalesced read 已通过下述[中间门控](#native-intermediate-coalescing)接入普通确定性 row-local、PartialAggregate 与普通 grouped Hash/Sort Final consumer；其它读域或未启用门控的 controller 仍在完整源规则后保留原 producer 计划。final Result 继续走既有门控。

可见上游/下游 Stage 的失效沿同一 retire/recreate 路径处理；Exchange 祖先重建也经过上述派生身份 hook。晚到旧代不能填充新 Future。Result 提交前，已藏在实际下游 QueryStage 中的上游失效按[历史读域退休与重放](#native-result-read-recovery)隔离旧统计，保留健康/运行中的下游；需要重建时重放已认证替换代。提交后则沿同一读域交接保留原 Result，补算始终归原 native Job。依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ASPE.createNonResultQueryStages 子阶段就绪检查/withNewChildren、DAGScheduler.resubmitFailedStages，以及已读取的 AQE suite 物化失败/取消边界；native 仍使用原 generation 和选中 Attempt 权威，不迁入 JVM 调度实现。

`native_aqe_rdd_execution_test` 的 Repartition→grouped Aggregate→两 Hash/三 EP Stage 元数据夹具覆盖逐级 publication、上下层可见失效重建、健康上游保留、旧代隔离、等值 foreign Exchange 拒绝、派生 outer reader 接线、原错误传播和 Result 提交前历史上游隔离、就绪重放与健康下游保留。基础分支在 provisional Result 停止；后继 Result 分支使用夹具自己的真实信号/handler，见[读取恢复](#native-result-read-recovery)。不生成/读取 Worker payload，不安装多 Shuffle 修订。所有新增断言未编译/运行，未执行 --list、文档/模块检查器，无运行报告。

source Result 的最终优化和 post-stage 准备先产生 provisional PP，native adapter 启用的提交门控暂不创建 Result Stage、handler future 或 native Job。消费 Stage prepare 生成候选后，installed/rejected 回执必须匹配 exact base/proposed snapshot。安装后提交已准入的同一个 PP；拒绝/不适用时使用原始 lowering 计算与当前已物化 source Stage 重建保守 PP，保留必需 post-stage 准备，再提交唯一一次 handler。Coordinator AQE 开关关闭时仍完成此保守提交；SQL coalescing 关闭时也不需要可选 read-group 才能绑定 Stage。source 仍拥有 Stage/ID/队列与结果 publication；native DAG/OutputTracker/TaskBase admission 保留安装与 selected Attempt 的唯一权威。门控前的 generation invalidation 清除 provisional 候选并沿原恢复入口换代；普通完整读域的 Result 提交后恢复已接[同 Job 交接](#native-result-read-recovery)，其它读域、默认安装、其它输出模式/collection 和其它候选家族仍未闭合。

上游依据为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际读取 CoalesceShufflePartitions.apply 的 specsMap/updateShuffleReads、ShuffledRowRDD 的 dependency/spec 解释、AdaptiveSparkPlanExec.newResultQueryStage 的 optimize/post-stage→handler 顺序，以及 ShufflePartitionsUtilSuite 的 `1 shuffle` 和 `do not create partition spec for 0-size partitions`。保留 source 决策和原依赖语义；native 差异是现有 EP 安装先于唯一 Result handler 提交。源允许省略零字节 reducer 的非全覆盖 specs，本批明确保守拒绝，不擅自填补或重选边界。未读取或迁移其它家族的完整 lowering/recovery。

新增静态断言覆盖 source 指定 `{0,2,5}` 与 native size 策略不同、非法/无变化边界、原 SourceAdaptiveRevision 的拒绝/失效/安装围栏，以及实际 native Session/QE/Hash 聚合 source action 的候选前无 Result Stage、安装回执、一 Job/一 Result、Coordinator/SQL 开关关闭的保守路径、oracle 结果与资源释放。no-Shuffle driver 仍使用显式夹具 services；单 Hash source 场景已替换为下述实际 row services，但均未运行。所有断言均未编译或运行；未执行 --list、文档/模块检查器，无本批测试报告。application 共用入口的断言还覆盖两级链 normal、配置关闭、SQL AQE/coalescing 关闭和 Coordinator AQE 关闭，核对只合并末端 Task、producer Task 数保持与 NULL/重复值袋结果；以公开 optimizer extension 提供真实 Repartition→Aggregate LP，继续使用实际 application/Session/lowering/Result action，未将其写成 PG 描述已支持显式 Repartition。保留单 Hash application 和不支持 scan 的原拒绝断言，并补 foreign lowering/QE 拒绝。默认生产入口未启用，不能据静态代码宣称 SQL/Worker 闭环已验证。


<a id="native-row-aqe-services"></a>
### 显式单 Hash source 入口与 row services（代码已接，未编译/运行）

`NativeReadSession::make_source_coalesced_result_action` 接受该 Session 的 exact QueryExecution 与同次 NativeResultPlanBinding/原 EP。支持两 Stage、单 requirements Hash Exchange、grouped Final，以及上方确定性 Project/Filter、Final 输入的 ordering-only Sort；拒绝其它 source shape、table action、外来 QE/reader 或独立 advisory Exchange，不在不适用或失败后转入另一决策策略。SQL adaptive.enabled 关闭时按 InsertAdaptiveSparkPlan 的禁用分支直接使用原保守 Result action，而非运行失败后的回退。`NativeReadPlanningConfiguration::source_coalesced_aqe=true` 将普通 application compile 接到 `NativeReadSession::make_source_hash_result_action`，默认 false。共用入口先核对 exact Session/QE、同次 lowering 和实际 final reader 的签发身份；final reader 的真实上游含其它 Shuffle cut 时进入串联入口，再按每个原 reader/Exchange 的签发身份和物理/RDD child 位置认证单条分布式 lineage；没有其它 cut 时进入原单 Hash 专用入口。两条入口继续执行各自完整资格校验，不按 Stage 数或 SQL 文本选择，不捕获资格错误后尝试另一分支。SQL adaptive.enabled 关闭先跳过 source wrapping；配置关闭继续原 Result action。

`make_native_row_adaptive_plan_services` 属 entry，绑定实际 NativeReadSession、QueryExecution、NativeSparkPlanRDDBackend 和原 native preparation profile。preflight 遍历表达式/inner subplans，确认没有子查询、DPP、对象 UDF 或其它未支持执行域后，装配并实际应用 PlanAdaptiveSubqueries 的空 map 分支；同一真实规则由 preprocessing_rules 提供给该 QE/context 的 source 重规划，foreign context 拒绝。空 map 是已核对无子查询后的真实源输入，不是空规则列表或缺失子查询实现的替身。

post_stage_creation 仅支持 source row-mode 契约：使用共用 `native_adaptive_task_plan` 规范化 Shuffle Stage/AQEShuffleRead 外壳，保留原 Exchange 与计算树，执行原生 preparation 能力及分布/排序后验；另在实际带 AQE 外壳的计划上验证 ValidateRequirements。规范化不把 source Stage 的 tags 复制回原 Exchange。通过校验后保留同一 PP 身份，不插入 JVM RowToColumnar/ColumnarToRow/WholeStageCodegen wrapper。实际列批次、表达式编译、聚合状态、内存/spill 仍由已有 DuckDB Task 编译器拥有；固定计算和 Task 变体须继续通过 source candidate driver 与 Worker TaskBase 准入。该实现是本项目已有单 engine 边界的原生 post-stage 适配，不声称迁移 JVM codegen 或任意 columnar plugin。

source `re_optimize` 完成 preprocessing、Stage preparation 和必要 Broadcast 包装后，在成本比较、采纳以及新 Stage 创建之前调用 backend 的 `validate_reoptimized_plan`。通用 source backend 默认不增加限制；native controller 只接受规范化后与当前已降低计算结构相同、且 Exchange 为当前图中实际对象的候选。空输入传播得到的 EmptyRelationExec、其它计算改写及新 Exchange 暂无新 native lowering，沿 source InvalidAQEPlanException 的专用拒绝路径保留当前 PP/LP、待替换 Stage 与同一物化队列；结构相等的新 Exchange 也不能别名到旧输出。候选含外来 QueryStage、规则真实异常或合同损坏继续失败，不笼统吞异常。该检查不替代成本选择、后续 exact snapshot/generation 校验或 Worker 准入，也不启用新的计算/Exchange 家族。

该拒绝边界依据固定 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）AdaptiveSparkPlanExec.scala 的 reOptimize 专用异常分支，以及 AdaptiveQueryExecSuite 的 SPARK-35585、SPARK-35442 空关系传播断言；本项目保留已有 EP 计算是当前 lowering 能力的适配限制。`native_aqe_rdd_execution_test` 新增元数据夹具断言：零行选中输出、新 Exchange 扩展候选均不新增/提交 Shuffle Stage，保守 Result 仍能经原队列完成；真实扩展规则错误向外传播。这些断言未编译、未运行，不代表真实空数据 Worker 执行已经验证。

source CoalesceShufflePartitions 的 defaultParallelism 沿 source controller 的 runtime hook 获取。实际 Result driver 从同一 NetworkCoordinator/TaskSchedulerQuery 读取 schedulable slots 快照，在 begin 和 completed/invalidation 回调进入规划 owner 前取值，随后只更新该 action 的 managed DriverServices 整数。规划 owner 不调用调度器或持其锁；没有 managed callback/Coordinator 指针、第二份容量状态权威或本地 CPU/固定 leaf parallelism 代替。源 rule 的并行度/最小分区策略未变；大于 source Int 域的容量明确拒绝。初始尚未发现资源时沿现有 scheduler 的 minimum-one 事实，map 完成后决策使用该回调的实际当前容量。observer 关闭和 action 执行域限定外部 Coordinator 引用寿命。

上游仍固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核对 InsertAdaptiveSparkPlan.applyInternal 的禁用分支及 PlanAdaptiveSubqueries preprocessing、PlanAdaptiveSubqueries.scala 全文、AdaptiveSparkPlanExec.postStageCreationRules/newResultQueryStage、CoalesceShufflePartitions 默认并行度策略，以及 SparkContext.defaultParallelism 到 taskScheduler 的委派；另读取 Columnar.scala 的 ApplyColumnarRulesAndInsertTransitions 与 WholeStageCodegenExec.scala 的 CollapseCodegenStages，明确上述 JVM-local 适配差异。既有 PlanAdaptiveSubqueries 的 plain-plan/缺 map ExprId 断言、ShufflePartitionsUtilSuite 的普通 coalescing/零字节分区断言提供静态语义依据，未运行上游测试。

native_aqe_rdd_execution 新增/更新断言：真实 row services 及 PlanAdaptiveSubqueries 装配、缺失 Hash 分布/columnar 输出/foreign context 拒绝、parallelismFirst、Coordinator 与 SQL 开关、Session exact QE、公开 application 配置到实际 Result action/原 Coordinator/Oracle、单 terminal Task 域与 Runtime 释放。所有断言未编译、未运行；未执行 --list、文档/模块检查器，无本批测试报告。非 row 输出、子查询/DPP/broadcast、其它 candidate 家族、默认 source AQE 安装及其它读域的 Result 提交后恢复仍未闭合，不能据显式入口代码宣称完整生产 AQE 或运行正确性已验证。


<a id="native-chained-hash-result"></a>
### 串联 Hash 的末端 coalescing 与保守 Result（代码已接，未编译/运行）

`NativeReadSession::make_source_chained_hash_result_action` 是显式有界入口：实际 Session/QE/同次 lowering、grouped Final/requirements Hash 和实际 Partial producer；沿真正 NativeBatch/Shuffle reader 的 child 位置递归认证至少两个 Hash cuts，每个 cut 都必须有 exact lowering 凭据、唯一 producer Stage 和 Exchange ID，EP 的非 Result Stage 必须全部由这些 Hash cuts 覆盖。两级以上不再使用固定“三 Stage/两 cut”上限；含分布式输入的多分支、Gather/Range/Broadcast、未签发或重复 cut 仍拒绝。终端确定性 Project/Filter 和 Final 输入 ordering-only Sort 沿用单 Hash 的资格校验。table action、缺失/外来 lowering 或无法认证为同一串联 lineage 的 Exchange 拒绝。SQL adaptive.enabled 关闭时与原入口一样跳过 source 包装，使用原 Result action。该 API 已由 application 的显式 opt-in 共用入口按实际 reader/lowering 身份接入；配置默认 false，单 Hash 专用 API 的范围保持。它使用同一个 coalesced revision driver，由 Spark 选择各 Stage 的 reducer 区间，再沿已支持的 consumer 域独立降低；末端候选只改末端 Task 输入，末端合并时各 producer Stage、Exchange 和计算保持原样；中间 consumer 合并及其下游输入域修正见[中间门控](#native-intermediate-coalescing)。候选仍经原 Coordinator/AdaptivePlanState/Worker 准入，关闭、拒绝或失效时沿原门控走保守路径，不开放上游和末端联合修订。

`make_native_conservative_revision_driver_factory` 复用现有候选适配器的实际 Result 门控和校验，以显式保守模式运行。它通过 registry 的原 Exchange 对象将原计算中每个可见 cut 绑定到当前已物化 source Stage，再核对原 reader/dependency 和规范化后的实际计算；派生 outer Exchange 不用 PP 指针相等或结构相等猜 producer。回执只产生一次 no-change/rejected，永不返回 EP revision；未知 finish 回执、未消费回执、provisional/coalesced PP 或等值复制的 fallback 不能提交为其 Result。原单 Hash 候选路径也沿该精确原域映射重建 fallback。

消费 Stage 准备后，同一 `NativeAdaptiveResultAction` 消费回执，完成必需 post-stage 准备，再调用唯一的 source Result handler。保守执行保留原 EP 和 consumer Task 数；已安装的末端合并只调整 consumer Tasks，二者都保留同一 native Job、调度器和 OutputTracker；Coordinator AQE 开关关闭时由已有 disabled-admission 分支完成同样保守提交，SQL coalescing 关闭也不移除必要准备。source 的最终值仍只能来自原 execute_native_result_handler 返回、同一 Future/Submission/队列的 publication，不以 Shuffle 完成冒充 Result。`result_submitted` 请求 registry 认证全部串联读域，成功后接入下述 Result 读取恢复；提交前历史上游退休与重放同样沿下节现有 registry/队列接线。

固定依据为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ASPE.createQueryStages/newResultQueryStage（子阶段全部就绪后创建 Result）、withFinalPlanUpdate 的 handler/Future→队列→resultOption，以及 AdaptiveQueryExecSuite 的 SPARK-30291/SPARK-47148 失败/取消边界。native 差异是原 EP 无可安装修订时先认证保守 PP 并消费 no-change 回执，不引入第二个 Job 或 JVM 执行后端。

`native_aqe_rdd_execution_test` 的元数据门控断言覆盖一次回执、foreign/equal-copy PP 和未知 finish 拒绝；实际 Worker 场景包含独立关闭 SQL coalescing/Coordinator AQE、真实 Session API、SQL AQE 关闭，共五种模式检查原 Task 数或已安装的末端合并 Task 数、单 Job、NULL/重复值结果袋等价。带记录的 source 模式检查单 Result 提交、各 producer 的初始 completion、同一最终 publication、单次 close 和 Runtime 释放；恢复场景另见下节。所有新增/修改断言未编译、未运行；未执行 --list、文档/模块检查器，无本批运行报告。完整多 Shuffle 联合修订、更多读域和生产默认安装仍未闭合。

<a id="native-intermediate-coalescing"></a>
### 逐 Stage 中间 consumer 的 coalescing（代码已接，未编译/运行）

显式 coalesced driver 在已认证、至少两 Hash cuts 的串联链上启用中间门控。完整 Spark query-stage 规则先选择 PartitionSpecs；包含可选 AQEShuffleRead 的新 Shuffle 暂存 before/optimized PP，不创建该 Stage、ID、runtime、Submission 或 Future。原 Coordinator 的 consumer prepare 回调产生候选，继续由 AdaptivePlanState、OutputTracker/DAG 和 Worker TaskBase 准入安装。exact installed/rejected 回执消费后，source 才创建唯一中间 Shuffle。拒绝、关闭 SQL coalescing、关闭 Coordinator AQE 或 controller 未启用该门控时保留原合法计划；绑定或合同错误仍传播，不以异常回退掩盖。

实际 RDD lowering 为单 Hash 输出、单输入且覆盖原始 reducer 域的中间 Stage 登记普通 read group。允许 EnsureRequirements 和未指定桶数的 `REPARTITION_BY_COL`，沿用 Spark 4.0.1 `CoalesceShufflePartitions.supportedShuffleOrigins`。中间证明只供上述 source controller 使用，候选仍经过同一门控与下游 mapper 域验证。显式桶数、单独 advisory size 和未启用门控的计划沿用原路径。

本域接受已有完整普通 read group、单个 Hash output Exchange 的普通 RowLocal consumer；其实际 source child 只允许确定性 Project/Filter 后接真正 ShuffleQueryStage，native region 各节点限无 state codec、无 variant 的普通 RowLocal format <= 2。带排序、TopN、offset、window 或非确定性计算的形态仍拒绝。PartialAggregate consumer 同样可位于更早位置，仍采用已有 native Partial 能力、计算和聚合状态契约；下一 consumer 可以是串联单输入 Hash Stage 或终端，必须完整覆盖当前 mapper 域且没有已改写 read group。纯 helper 仅采用 Spark 给出的连续全覆盖 reducer 区间，合并当前中间 Tasks 并保留 surviving TaskId；同一候选修正下一 consumer shared read 的 mapper anchor/end，保持其 Task 数、reducer 区间、计算、聚合状态和 Exchange。普通中间 FinalAggregate 也可逐次独立合并：entry 要求真正 HashAggregateExec、非空 grouping 和 aggregate calls、所有 call 为 Final 且无 physical DISTINCT、无顺序相关函数，分组/结果/外层 Project/Filter 均确定；其 child 必须是当前 source read 的 exact ShuffleQueryStage。helper 限无 variant 的普通 native HashAggregate format 2/3，已声明的键来自唯一输入 port。若 format 3 用 Partial scope 承载状态合并及标量投影，仍按实际物理 Final 校验。既有 native Final 绑定及 EP 校验继续认证真实 Hash 分组字段、完整 mapper 与桶归属；每个源 reducer 桶完整读入，仅合并桶集合，保留聚合状态 combine/finalize 和 Hash writer。普通 SortAggregate Final 限单键、同一封闭串行 region：可选真实 Hash reader(21/28)→输入 local Sort(66)→Final core(54，或带单键 lineage 的状态核心 56)→输出 local Sort(66)，节点无共享/分区 recipe/variant，保完整 native state 与 lineage。entry 认证真正 SortAggregateExec 及其 exact source Stage 上的实际非 global Sort，排序满足 required_child_ordering；确定性、Final calls 等要求与 Hash 路径一致。现有 Hash-backed Sort Final 输出改用已有66排序证明，其输入原已要求同一能力版本，不新增 format/Task protocol。只有这个 region 的未发布内部节点可以保留已声明 revision=1 read group 对应 Task 的 exact 连续 reducer 集；发布输出及其它 lineage 仍保原单桶检查。纯 helper、read analysis 与 typed validation 共用该封闭构成资格，不将39/40通用 pipeline 当排序证明。其它 phase、无 grouping、其它特殊 codec/region 及不合格计算仍保守拒绝。下一 Stage 物化前再独立运行源规则并准入，直至末端；每个候选只有一个源决策，不构造跨 Stage 联合优化。任一级拒绝或关闭都保留此前已安装版本，并让当前级使用合法保守域。显式 mapper 引用、部分 mapper 覆盖、其它输出/分支或改变计算仍保守拒绝。

末端候选的 exact base 是中间安装后的当前 EP，原查询 digest 仍取该 execution 的初始不可变快照。`coalesce_shuffle_reads_to_boundaries` 接收显式 original snapshot：其 query/digest 必须匹配实际物化，完整当前 producer Task 集、布局和统计则按当前 base 校验；省略 original 仍要求 base 就是原始 definition，不把修订 digest 当成物化的原始身份。Driver 保留真实 initial/admitted/pending 三个角色，AdaptivePlanState 继续校验原始 query digest、当前 base 指针、exact selected snapshot 和 prepare/commit 两次围栏。后续修订只合并其自身 Task/read group 及必要的下一 consumer mapper 输入，未声明 Stage 的当前执行契约保持；旧 base、等值复制回执或重复 finish 均拒绝。

registry 按 consumer Stage → input Exchange 记录已安装域，保持最新不可变 EP snapshot；不另设输出选择或 Attempt 权威。只在 exact installed receipt 后、该 consumer 尚无 cell/record 时接收新 snapshot 和原 TaskId 子集，各已装域不得共享输入 Exchange。物化仍要求原 query/definition digest、完整当前 Task 集、exact selected snapshot、generation 和真实布局；原始完整 Task 集不能填充合并后的源 cell。source runtime/MapStats 使用当前 mapper 槽数；原 lowering reader/dependency 身份另行保留，不把当前槽数当成原始 RDD 父分区数。native read generation 由 registry 签发实际 mapper 集及原 lowering mapper 数，完整 map 规格解释使用实际槽数，原 dependency 仍只承担原 lineage 认证；payload 读取继续由现有 Worker EP Shuffle 执行。

准入前失效清除候选和旧回执，重建真实源 Stage 后再准入。安装后发生 FetchFailed 时，不对已尝试中间 Stage 再做优化修订；source 仍运行完整规则，但重建 reader 时按该 consumer 已安装 read group 的区间恢复；若先前拒绝且已提交 source cell，则重用该保守 Exchange，不因重试再次打开可选准入。退休只允许解开经 registry 认证的中间 AQEShuffleRead，禁止把撤销 reader 沿用到新代；新源 publication/队列照旧创建，历史上游和 Result 提交后恢复沿原同 Job 路径。Result handoff 在任意已认证嵌套深度递归到 inner 时，只允许精确匹配已安装中间 read group 的 full-map/连续完整 coalesced 读域，不放行其它 skew/local/partial-map 规格。

固定依据：Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；Sort 路径另实读 SortAggregateExec.requiredChildOrdering/doExecute、ReplaceHashWithSortAgg 的输入 ordering 门禁，以及 ReplaceHashWithSortAggSuite 的开关比较、有/无排序和无 grouping 用例。Stage/coalescing 依据为 AdaptiveSparkPlanExec.newQueryStage/newResultQueryStage（分别优化 Exchange child 和最终 root、post-stage 准备，再创建各自 Stage）、CoalesceShufflePartitions 的 supportedShuffleOrigins/apply，以及 CoalesceShufflePartitionsSuite 的 aggregate 和“Do not reduce the number of shuffle partition for repartition”。REPARTITION_BY_COL 可参与源合并，指定分区数的 REPARTITION_BY_NUM 沿源保持不合并。native 差异是预先降低的 EP 必须先完成原子安装与 downstream mapper 输入域修正，然后 source 才提交中间 Shuffle；没有新增执行阶段、网络协议或输出选择权威。

新增未运行断言包括：Session 测试规划扩展选择内层真实 SortAggregate Final，保原 Partial/Hash cut 和真实输入 Sort，source 重规划后仍沿 post-requirements 规则恢复该选择；四/六 cuts 验证其 region、连续区间合并、能力拒绝与保守重试、待准入失效、Result 换代，以及缺失认证输出 Sort/共享节点/缺失已声明区间的拒绝。网络复用正常/关闭、Final 执行前及 Result 后丢块/耗尽/取消、全链级联和独立 COUNT→MAX 袋 oracle。四/六 cuts 的内层 COUNT 聚合→再分区→外层 BIGINT MAX 聚合（保留内层 COUNT 数值），认证较早 Partial 和中间 Final 的真实 native scope、逐次合并及下一 consumer mapper 修正；元数据情形覆盖逐 Stage 回执/Partial 拒绝/Final 能力拒绝后保守重试/两处待准入源失效/双区间/末端拒绝/取消，以及 Final variant 的保守拒绝。网络夹具复用开关、较早 Partial 与中间 Final 执行前丢块/耗尽/取消、Result 提交后恢复和六 cuts 全链级联，并用独立嵌套 SQL 比较袋结果。较早 RowLocal consumer 的三/五 cuts 顺序独立安装、逐 Stage exact base/receipt 与未声明 Stage 保持；元数据夹具覆盖全部接受、首个 row-local 拒绝后保守重试、后一候选待准入时前源失效、各级 `[0,2,4]` 非连续 surviving TaskId、末端拒绝保留各中间域，以及同一 Result 的全部读域换代和取消。网络夹具覆盖较早各级合并后的袋结果、开关、提交前后丢块/耗尽/取消和五 cuts 全链级联。既有断言包括：元数据夹具的 Stage/ID/Future 门控、exact/copy 回执、安装/Worker 能力拒绝、旧候选失效、新 mapper 集物化认证、源规则选择 `[0,2,4]` 后两个非连续 surviving TaskId 的实际 mapper 槽选取、中间/末端两次 exact version 安装、第二次能力拒绝或 SQL coalescing 关闭保留中间版本、末端待准入时 outer 失效/inner 历史失效后的旧回执拒绝及重新准入、同 Result 的两级换代及 Cancelled；原网络夹具新增可合并中间域及五种开关分支，核对中间 mapper 减少、末端后续独立合并/关闭保守路径、两次安装的版本连续性与袋结果等价，并复用直接/级联丢块、两次 Attempt 预算耗尽、取消及提交前历史上游恢复场景。三/五 Hash cuts 的新增夹具通过正式 SQLConf 排除 CollapseRepartition，保留实际合法串联 cuts，不改生产默认优化器；元数据断言覆盖每一级 frontier、任意深度历史退休、全祖先已认证替换代无第二次通知的就绪重放、重放后再失效、同一 Result 的所有读域换代与 Cancelled。网络夹具按 terminal 实际输入确定 frontier/mapper 域，覆盖深链的开关、顺序 coalescing、直接/邻层级联/全链选中块丢失、预算耗尽和取消，继续比较 NULL/重复值袋结果。元数据夹具只用合成 manifest/测试准入回调，不证明真实 Worker 运行；文件钩子只操作其夹具的选中块。全部新断言未编译/运行，未执行 --list、文档/模块检查器，无本批运行报告；真实恢复时序、资源释放和性能仍待验证。

<a id="native-result-read-recovery"></a>
### 历史上游与 Result 读取恢复（代码已接，未编译/运行）

恢复按实际 Result Submission 划分阶段。入口和注册不再固定两个 Hash 域，仍限一条分布式依赖链；以下递归认证不开放多输入分布式 Join。提交前沿原 recover_invalidated_shuffles 退休 source outcome/cache、清除 provisional PP/候选回执并创建新 Shuffle Stage；替换代完整选中物化到达后重新运行 source 规则、lowering 和原准入。旧候选仍受 exact source/base/generation/selected 围栏约束，失效后不得安装；旧完成不能填充新代 Future。

提交前两级链的历史上游由 `preserve_historical_stage` 认证：必须是本 registry 已注册、已发布且已撤销的原 upstream cell，并确实藏在唯一实际 downstream Stage 的 Shuffle child 中；从唯一可见 frontier 的实际 shuffle child 逐层认证隐藏 Stage 的原绑定、注册 record、runtime/outcome、reader 及内层 publication；要求域不重复且 depth 等于已访问域数。下游读域须未改写或精确匹配已安装的中间 read group；任何深度的历史 cell 都不得恢复旧统计。source 仍沿原 retire 路径退休旧 outcome/cache，保留 outer 的原 Future/健康输出。历史代只接受原 query/plan/selected 认证及严格增大的 native generation，旧 cell 的统计和 reader 永不复活，不把替换代发布到旧 Future。outer 已完成时，即使原 DAG 暂无重算 inner 的需要，也允许保守 Result 用健康 outer 输出继续执行；交接只认可嵌套 upstream 的已退休身份，不恢复其旧读取资格。

如果 outer 随后失效需要重建，registry 从已撤销 native Submission 的弱引用见证取得已认证替换 snapshot，为新 source cell 生成原 MapStats/reader，并在真实 Submission 登记后投递原队列。controller 只排空这些已就绪事件，不轮询网络、不等待第二次 native 完成；原生 DAG 仍决定哪些 Attempt 需要补算。外部 Runtime 同步到重放后的 cell 再处理失效，因此再次丢失会撤销新 reader。弱引用不选取或保活 Master 输出；失效/关闭即撤销，历史数字接口拒绝提供旧统计。尚无替换代时保留 pending source Future，等待原 native 完成，错误/取消沿原关闭路径传播。

提交后由 NativeAdaptiveRevisionDriver.result_submitted 显式声明读域兼容 native 重试，默认 provider 不声明；ordinary coalesced 或保守 driver 在真实唯一 Result record、当前已准入 PP 和回执认证后请求冻结。controller/registry 的 handoff_result_reads 核对 pending Result、实际注册且已发布的 Shuffle Stage/runtime/outcome、lowering reader lineage 和当前已认证 read generation。单域接受普通完整 map 域及连续完整 Coalesced reducer 区间，或同一原域的保守 reader；串联域仅接受一个可见 outer Stage 及其实际 Shuffle child 中逐层出现的已注册 Stage；域必须各出现一次且实际深度等于完整注册域数，拒绝分叉/重复/遗漏。inner 默认保持原读域；已安装中间合并时，只接受已安装 read group 的 exact 连续完整区间。outer 可使用已安装的末端连续完整 Coalesced 区间。递归沿已认证 Stage 的 shuffle child 查找历史依赖，拒绝原始未物化 Shuffle、遗漏/重复域、并列分支及未获中间准入的 inner AQEShuffleRead。串联域 outer 的 AQEShuffleRead 还必须有实际 revision driver 在消费 installed 回执并校验 PP 后确认的 exact Result record；未安装候选即使手工越过 source 门控也不能交接。registry 只短暂持有该 record 见证，交接/关闭即释放，不拥有 EP 安装或输出选择权。不把 skew/local-read/partial-map 规格作为可冻结域；不按 Stage 名、数量或未签发 reader 猜资格。

同一 native DAG 的 FetchFailed/选中输出丢失继续由原 OutputTracker 和调度器撤销、补算/重试。source registry 先撤销旧代 read permit/derived statistics；controller 仅退休旧 source outcome 的 cache/晚事件资格，保留同一 Result Stage、handler/Future、queue 和现有 PP。replacement completed 仍完整认证 query/original definition、Stage/Task/Attempt、布局及统计，并要求严格更新的 native generation；只更新外部 native 当前物化视图，不创建 source Stage、不再次填旧 Future、不发布新 source MapStats 或改变历史 publication。source 新 runtime/Stage 登记及数值 statistics 接口在 handoff 后封闭。后续重复失效/旧完成沿实际当前 selected 身份和 generation 围栏处理。

已安装的普通 reducer 区间只引用稳定原始 map/reducer 坐标；实际 Worker 每次仍从同一 native 输出选择权威解析当前 Attempt。Result 提交后不重新选择边界或改装正在执行的 EP；source driver 不再准备候选，已有 healthy native 消费结果是否可复用及缺失依赖是否需要补算仍由原 DAG 判定。最终 PP 中的 source Stage/规格是历史声明，撤销的 native reader 不会重新获得读取资格。只有原 execute_native_result_handler 的真实最终值能完成这一个 Result Future；重试耗尽、取消和 cleanup 继续走原异常结算，不能用新 Shuffle completion 冒充 Result 成功。

固定上游仍为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取 DAGScheduler.scala 的 FetchFailed attempt 排除、map output 注销及 resubmitFailedStages，同 Job 内重提 Stage 而非新 Result action；ASPE 的 materialize/onComplete→队列→resultOption 顺序；AdaptiveQueryExecSuite 的 SPARK-30291/SPARK-47148；DAGSchedulerSuite 的 late FetchFailed 不产生并发 Stage attempt、SPARK-17644 持续失败与单次可恢复失败用例。Native 差异是本项目的 selected materialization 资格按代撤销：source 已进入 Result 后保持历史 Stage，两级链的 inner/outer 分别沿同一 exact selected/generation 认证替换代并撤销旧 reader，实际补算只沿已有 native DAG，不把新 native 代重包装为旧 source outcome。未迁移其它读域、联合修订或跨 controller/subquery 的完整恢复。

新增静态断言分开覆盖：metadata-only 夹具使用真实 Session/controller/规则/registry/native reader/AdaptivePlanState，验证 provisional 撤回、旧候选拒绝、换代再准入、Result 提交后不增 Stage ID/Submission、不提前结算、晚旧完成/等值拷贝拒绝、统计/runtime 封闭，以及同一 Future 的成功值/Cancelled 原类型；该夹具仅使用合成 manifest 和测试准入回调，不读取 payload。两级元数据分支用夹具 handler/Future 完成 inner/outer 独立换代、历史 publication 保留、健康 outer 无需重算 inner 的 Result 交接、无第二次完成通知的就绪重放、重放后再失效及 pending outer 取消，并拒绝未准入的双域 coalesced PP；其手工 Cancelled 只证明类型/结算交接，不冒称真实取消竞争。

文件后端网络场景写入了单域和两级链的精确选中 Worker 块丢失断言。两级链覆盖 outer 直接丢失、按原 Task 输入及 shared map bounds 选择配对 inner/outer 块以触发级联 FetchFailed、现有两次 Attempt 预算耗尽，以及 Result 重试派发前由独立线程请求真实 Coordinator 取消。提交前另覆盖 outer mapper 读取 inner 时丢块、原两次预算耗尽及取消，失败时要求尚未提交任何 Result；正常恢复要求同一 Job 返回原袋结果。成功路径检查两级 producer 的原生补算/新代、各自实际消费者的 FetchFailed、同一 Job/Result、原 consumer 或源规则合并后的 Task 数、NULL/重复值 oracle；失败/取消路径检查原 Result 失败、单次 close 与 Runtime 释放。测试钩子只删除自身夹具的已选中文件，不改变调度/恢复实现。所有新增断言未编译、未运行；未执行 --list、文档/module 检查器，无本批测试报告。默认 source 入口未启用，实际恢复、取消时序及性能尚无本批运行验证。

<a id="row-level-runtime-group-filtering"></a>
### Row-level operation runtime group filtering（仅源码）

按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 RowLevelOperationRuntimeGroupFiltering.scala 全文翻译，复用[共享 extractor 与 scan planning](spark-plan.md#group-based-row-level-scan)。仅 ReplaceData 有非 TRUE 的 groupFilterCondition、原 Scan 实现 SupportsRuntimeV2Filtering 且 filterAttributes 非空、对应 SQLConf 开启时进入；独立配置 `spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled` 保 3.4.0/default true/public，与普通 DPP 开关分开。

规则按实际同一 Scan 身份遍历 query；从 RowLevelOperationTable 取原表构造普通 batch relation。DELETE 保原条件，UPDATE 先按真实 resolver 重映射各 UNION 分支 ExprId，MERGE 先交实际 RewritePredicateSubquery。随后只 clone 当前关系 occurrence，生成 fresh ExprId 并通过 transformUpWithNewOutput 传播。filterAttributes 分别解析到匹配子查询与原扫描，保源 Attribute 要求；构造 Aggregate(buildKeys) → ListQuery → InSubquery → DynamicPruningExpression → Filter，再由拥有本优化器的真实 OptimizeSubqueries 继续优化 query。无映射保 `_LEGACY_ERROR_TEMP_3075`；不按表名共享扫描，不复用冲突属性。

SparkOptimizer 的 PartitionPruning batch 按源固定顺序注册两条真实规则，受管 Member/Trace 保 owning optimizer 和 predicate rewrite 服务寿命。这里不调用 scan.filter、不执行物化、不发布 ready 或改动调度/AQE 状态权威；实际 subquery collection、native runtime scan 与行级写提交仍是后续集成依赖，[批次装配](catalyst-rules.md#spark-optimizer)不证明 DML 生产链已闭合。固定测试源码核读 GroupBasedDeleteFromTableSuite 的 IN、subquery 及 DPP/AQE 开关场景；本包仅写代码，未编译、测试、新增测试或独立 review。

两级末端 coalescing 本批另补静态断言：元数据夹具覆盖 installed/rejected 回执、待准入 outer 失效后旧候选拒绝与重新准入、未安装候选交接拒绝；网络夹具分别保留保守矩阵并新增末端合并矩阵，核对两个 producer 的完整执行契约未变，按已安装 EP 的实际 consumer 输入删除精确选中块，覆盖直接/级联丢失、预算耗尽、取消及提交前历史上游恢复。沿用 Spark 4.0.1 CoalesceShufflePartitions.apply 与 ShufflePartitionsUtilSuite 的完整连续区间依据；未接上游 Stage 内 coalescing、partial-map 或联合修订。证据限于静态差异检查与独立源码审查，尚无编译、测试或检查器的运行报告。

<a id="native-hash-dag-stage-handoff"></a>
## 原 Stage 主体与 native Hash DAG 交接（源码已写入，待验收）

2026-11-26 `9c11bb909` 已发布 main。用户确认完整包后，沿固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实现。ASPE.createQueryStages:531–573 / createNonResultQueryStages:586–649 的 C++ 主体已存在：Exchange cache 快查先于孩子遍历；child Stage 均发布物化后才创建父 Stage；二次 canonical cache/复用；泛型父按 children 顺序组合 newStages；Result 仅在无新非结果 Stage 且 child 均就绪时创建，重复 action 创建新 Result。原 materialize/event/replan、稳定 Broadcast 优先提交、失败清理继续复用，本包补实际 native 消费者，不重写这些机制。

**入口与依赖身份。** NativeReadSession 保留既有 make_source_chained_hash_result_action 方法名，实际 source_hash_graph 已沿真实 NativeBatchPlanningRDD 的所有输入位置认证普通 Hash cuts，允许多个已有资格的分布式分支汇入 Join/聚合；按实际 RDD 身份去重共享 cut，主动拒绝循环、模糊 producer、未签发/非 Hash Exchange、外来 child 和多余 EP Stage。通用 make_source_hash_result_action 按真实已降低图准入，不再要求末端 grouped Final/Partial；显式 make_source_coalesced_result_action 与 legacy chained 方法仍保留各自专用形态限制。不扩大本地算子、Broadcast/Range runtime 或表写入。bind_source_lineage 在同一次 owner frame 内复用实际 RDD 到 source PP 的映射，确保同一真实 cut 只签发一次 binding/derived Exchange；不以名字、canonical equality 或相等 clone 冒充 lowering 身份。这里的共享域是 lowering 实际复用同一 RDD/EP cut，不声称能合并两个分别签发的相等 native producer。source Exchange reuse 开启时，入口额外比较独立 cut 的 canonical key；若同 key 对应不同 lowering producer，在创建任何 source Stage 前明确拒绝，避免原 source cache 复用到另一 native 输出权威。真正共享 RDD 在此前已按实际身份去重，不受该门禁影响；关闭 reuse 仍允许独立相等 cut 的保守执行。

**根结果入口（2026-11-26 `22bf012cd` 已发布 main，待验收）。** application 既有 source_coalesced_aqe opt-in 现在直接交给原通用 Result action，不再依据 source_final_reader 的 grouped Final 根形态分派。make_source_hash_result_action 先核同一 Session/QueryExecution、实际 to_rdd 和冻结 result_plan.matches，再由共用 qualify_source_hash_graph 证明实际 SQLPlanningRDD、至少一个真实签发 Hash cut、每 cut 一个 EP producer 以及唯一无 Exchange Result；无表写入、多余 Stage、非 Hash/外来 child、独立 canonical 冲突等旧拒绝保持。legacy chained 复用该证明但仍要求 grouped Final/Partial 及至少两个 cut。由已有 native backend/Task 编译器资格限定本地计算，通用入口不另造 Join 白名单或放宽 native 资格；没有 cut 的查询也不进入本入口。

多个 Hash 分支的直接 Join 结果因而可进入同一 source Stage 创建/物化/Result 交接，省去末端聚合的附加条件。原 driver 的 fallback 从原 PP 仅替换 registry 认证且实际已物化的 Exchange；Result 根前沿及所有源域仍由原 registry 与冻结 EP 逐项对账。多读候选仍整体拒绝，单读候选仍须通过原 reducer 区间、真实 Task 输入端口和完整 mapper 覆盖证明才可能安装；不把入口准入解释为联合 coalescing 已支持。AQE 关闭沿明确普通 Result 配置路径，不新增错误后的旧链回退。本包只扩既有 source_coalesced_aqe 显式通用入口；远端 a057eb2fd 的正式 PG source_single_hash_aqe 仍按其原两 Stage/单 read-policy 资格选专用入口，不据此宣称 PG 已默认开放 Hash DAG。取消/失败/FetchFailed 与 Result 后读取恢复沿原 owner，本次未改 wire、调度或状态权威。实读固定 ASPE.scala:531–573、633–650 的通用 child/Result 创建，以及 AdaptiveQueryExecSuite.scala:890–935 的物化异常/取消片段；采纳其与根算子无关的 Result 创建机制，仅在既有 native lowering 边界证明可执行域。该补充未新增或运行测试、未编译或独立 review，直接 Join 结果、相关优化关闭和故障恢复仍需集中运行验收。

**PG 直接 Join 根验收。** 在显式启用通用 source AQE 的 PG 夹具中，真实两侧 Hash Shuffle 完成后，Result 准备生成并安装新 EP。Worker trace 将正字节读取关联到原始 map Attempt 和 reducer 桶，12 个实际读取块与安装后 EP 的非空块范围一致，PG 的 29 行与 DuckDB 完整行袋一致。Join 两侧真实 Sort 证书补齐候选局部计算的比较事实。注入同类型的 `InvalidPhysicalPlan` 时，PG 收到本查询的 `XX000`，随后同一个 Master 成功执行该 SQL。Worker 仍使用 DuckDB 执行任务。

**兄弟 Stage 准入。** NativeAdaptiveSparkPlanExec 用受管且逐项 Trace 的 Exchange 候选队列取代唯一 pending 槽；保原 before/provisional/chosen、post-stage 规则及 exact receipt，按原 source 遍历顺序逐项结清，不预分配 Stage ID，也不在 child 未就绪时创建父 Stage。同遍多个候选和无优化后续兄弟均不会覆盖队首；同一已签发 cut 的多个 source 出现共用首个准入项，启用 Exchange reuse 时，后续出现沿原 canonical cache 复用真实 Stage。关闭该优化时仍按源创建各出现的 Stage；registry 只为同一签发 cut 的原 Exchange/自身构造 clone 记录 exact alias，共用原 runtime/outcome，不以 equality 放宽外来 clone。已构造 cell 见证本 cut 已结清准入，后续出现不重新排候选；不靠开启可选 reuse 才能运行共享图。native 若先请求后一个待准入兄弟，Result action 先通过实际 revision driver 的 prepare/false finish/一次性回执结清其 source 前缀；这些前置候选可合法拒绝，EP 不安装，然后才处理当前 consumer。这样保 Stage ID 创建点和注册先于 native completion；不把外来 consumer 的候选交给当前 Coordinator gate，也不改变原 DAG 就绪/提交顺序。未关联当前 pending 队列的独立 Stage 不消费队首回执。关闭 native replanning 时循环结清全部保守回执，不依赖额外完成事件。

**依赖及恢复见证。** registry 从原 EP 的实际 Task producer/port 关系冻结每个 consumer Stage 的最近 Hash 父域集合；多域要求每个实际 producer 恰好一个已签发 Hash 输出、恰好一个 Result，读改写安装还须保同一依赖图。历史 upstream 和 Result 读域遍历从真实 QueryStage 追踪其实际 shuffle child，每次出现都核注册 Stage、runtime、outcome、原 reader；按实际 outcome 去重祖先递归、按域检测循环，逐 Stage 的父域集合与冻结图相等。Result 还核完整源域集合及实际根前沿，替代旧 visible==1/链深度断言。隐藏且被撤销的旧 publication 只能在实际健康下游之下充当历史见证，不能恢复 reader 权限/统计或填回旧 Future。同一共享 cut 可同时有新可见 publication 和健康下游保存的旧 publication；后者只能以 registry 已认证并记录的 retired Stage 身份、撤销 runtime 和原 reader 证明历史边，不能借新 runtime 冒认旧 outcome。原 controller 只退休可见失效 outcome 并重建需要的 Stage，健康兄弟保持原 publication；Result 提交后仍由既有 native DAG 恢复输入。

**优化资格保守保留。** 原 AQE 规则继续运行，native driver 仍只安装已有完整单输入 reducer 区间的 row-local/Partial/grouped Final 等资格。联合 Join 多读候选整体拒绝，保原计算、共置及 mapper/bucket 覆盖；同一共享上游已获中间合并合同时，另一 consumer 的合并在 EP 提交前拒绝，避免安装后才触发 registry 的域唯一性断言。末端独立合并仍沿原资格与 exact Result 见证。图生命周期泛化不表示联合 coalescing、skew/local/partial-map 或更多 Join 算法已接通。

职责与依赖不变：entry 持实际 lowering 身份、候选/回执和图见证；execution 持 ASPE/QueryStage/物化队列；Coordinator/OutputTracker/Attempt/Shuffle/TaskScheduler 独占 EP 安装、选中输出、FetchFailed 补算、取消及清理。未增加 Worker wire、Stage 类型、执行阶段、跨 execution 句柄、输出账本或本地计算器。旧串联包的历史报告只覆盖原制品；本节是其普通 Hash DAG 后继源码，不把旧串联验收外推到本包。

**来源与验证边界。** 实读上述固定 ASPE 段、DAGScheduler.getMissingParentStages:764–802 的真实依赖遍历，以及 AdaptiveQueryExecSuite 的 SPARK-30291 物化异常、SPARK-47148 取消相关片段；采纳 source Stage 就绪/创建顺序与真实父域约束，native 队列/候选拒绝/EP 身份证明是 PG+DuckDB 既有运行时边界适配，不照搬 JVM 执行。未核读该 suite 全部用例，未运行 JVM suite。初始发布 `9c11bb909` 未编译、测试、新增测试或独立 review。以 main `69e8c6b66` 为基线整合时保留该版兄弟准入、exact runtime alias 及 retired publication 恢复；没有带回另一版“图中间候选全部拒绝”的实现。补充独立 canonical cut 的入口门禁及以下未运行断言，T29 运行验收仍开放。

`native_aqe_rdd_execution_test` 新增两侧双 Hash 分支 Join 后聚合。元数据夹具使用真实 source controller/driver/registry 和合成 manifest，断言后到 sibling 不能消费队首回执、各项顺序创建 ID、pending 分支失效保留健康兄弟、隐藏祖先失效、末端旧候选拒绝、Result 后全域换代及原 Future 结算/Cancelled。真实共享 PP/同一 native backend 经 lowering 的夹具另覆盖 shared leaf、exchange reuse 关闭的嵌套共享 cut，以及 `J(S, B(S))` 可见新代与 B 内旧代共存；这不是公开 Session SQL 共享计划的运行证明。独立相等 cut 则经真实 QueryExecution 在 preparation reuse 关闭时降低，分别断言 source reuse 关闭的工厂可构造、开启时按指定身份门禁拒绝。

网络夹具新增五种开关/准入模式、Result 前后精确选中块丢失、预算耗尽、取消及五 cut 全图级联，保同一 Job/Result、健康输出和独立 Join/COUNT SQL 袋 oracle。其断言沿远端已有 helper 资格：两侧 RowLocal consumer 的下一 Stage 为双输入 Join，mapper 域修正尚不支持，因此该形态中间拒绝；这不是对整个 Hash DAG 禁用中间准入。全图故障选择按真实 Task producer 依赖回溯，候选失败时回滚已积累的路径见证。所有新增断言未编译、未运行；未执行 --list、文档/模块检查器，无本批测试报告。静态复审结果另按最终交付报告，不能据代码或断言存在宣称 Worker payload、恢复时序、GC 或端到端执行正确。


<a id="aqe-class-translation-audit"></a>
## AQE 全类翻译核对

固定源为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；[固定清单](spark-porting-inventory.json)的 adaptive 包共 26 个源文件、49 条声明（包括 trait/object、伴生对象和内部类型）。本轮以 native `b6fe63ed8` 为基线，读取全部 26 文件并逐文件核对清单 SHA256，再沿现有 C++ 方法、消费者和断言对照。下表逐声明记录源码状态；“已有翻译/本轮补齐”均不表示生产接线完整或运行验证通过。对应 `.cpp` 与头文件同名，少量合并类型的位置在表中单列。

| 固定源文件、行及声明 | Native 声明位置 | 源码核对与剩余边界 |
|---|---|---|
| `AQEOptimizer.scala:32` `class AQEOptimizer` | [aqe_optimizer.hpp](../../modules/query/execution/include/lemo/execution/adaptive/aqe_optimizer.hpp) | 已核对默认 batches、排除规则与完整/轻量完整性检查；已有翻译，未新增策略。 |
| `AQEPropagateEmptyRelation.scala:36` `object AQEPropagateEmptyRelation` | [aqe_propagate_empty_relation.hpp](../../modules/query/execution/include/lemo/execution/adaptive/aqe_propagate_empty_relation.hpp) | 已核对运行时空关系、join/filter 条件与单分区保留；全 null key 的事实仍由实际 broadcast 后端提供。 |
| `AQEShuffleReadExec.scala:41` `class AQEShuffleReadExec` | [aqe_shuffle_read_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/aqe_shuffle_read_exec.hpp) | 已核对 specs、属性、canonicalization、RDD 惰性读取；本轮补 metrics 与 sendDriverMetrics。通用四类读域的 Worker 接线仍未闭合。 |
| `AQEShuffleReadRule.scala:28` `trait AQEShuffleReadRule` | [aqe_shuffle_read_rule.hpp](../../modules/query/execution/include/lemo/execution/adaptive/aqe_shuffle_read_rule.hpp) | 已核对受支持 ShuffleOrigin 与 SinglePartition 限制；已有翻译。 |
| `AQEUtils.scala:24` `object AQEUtils` | [aqe_utils.hpp](../../modules/query/execution/include/lemo/execution/adaptive/aqe_utils.hpp) | 已核对分布保持递归和 Project 属性映射；已补 CollectMetricsExec 的直接类型透传分支；指标执行与未验证边界见[指标包](#collect-metrics-translation-design)。 |
| `AdaptiveRulesHolder.scala:35` `class AdaptiveRulesHolder` | [adaptive_rules_holder.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_rules_holder.hpp) | 已核对四组扩展规则的保存/读取；已有翻译，安装由 Session 控制。 |
| `AdaptiveSparkPlanExec.scala:69` `class AdaptiveSparkPlanExec` | [adaptive_spark_plan_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_exec.hpp) | 已核对初始准备、Stage 创建/复用、事件批处理、统计重规划、成本接纳、清理/失败与 finalPlan；本轮补 reset、诊断 innerChildren 和源 equals/hash。**部分完成**：UI 更新/通用结果收集宿主仍缺，不能标整个类已闭合。 |
| `AdaptiveSparkPlanExec.scala:228` `class CreateStageResult` | [adaptive_spark_plan_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_exec.hpp) | 已核对 newPlan/allChildStagesMaterialized/newStages 三项；对应同名结构，已有翻译。 |
| `AdaptiveSparkPlanExec.scala:908` `object AdaptiveSparkPlanExec` | [adaptive_spark_plan_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_exec.hpp) | 已核对 TEMP_LOGICAL_PLAN_TAG、applyPhysicalRules 与执行上下文；本轮补公共有序规则执行及 PlanChangeLogger；JVM 专属线程池由既有非阻塞 owner 驱动替代。 |
| `AdaptiveSparkPlanExec.scala:949` `class AdaptiveExecutionContext` | [adaptive_execution_context.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_execution_context.hpp) | 已核对 Session/QE、共享 Stage cache、Subquery cache；保留同 owner 身份，已有翻译。 |
| `AdaptiveSparkPlanExec.scala:969` `trait StageMaterializationEvent` | [stage_materialization_event.hpp](../../modules/query/execution/include/lemo/execution/adaptive/stage_materialization_event.hpp) | 已核对 Stage 绑定及成功/失败二选一；由受管事件统一表达，原 owner 排队，不引入第二完成权威。 |
| `AdaptiveSparkPlanExec.scala:974` `class StageSuccess` | [stage_materialization_event.hpp](../../modules/query/execution/include/lemo/execution/adaptive/stage_materialization_event.hpp) | 已核对 Stage+result；对应同一受管事件的成功分支，由实际物化 Future 产生。 |
| `AdaptiveSparkPlanExec.scala:979` `class StageFailure` | [stage_materialization_event.hpp](../../modules/query/execution/include/lemo/execution/adaptive/stage_materialization_event.hpp) | 已核对 Stage+error；对应同一受管事件的 PlanningFailure 分支，原失败身份保留。 |
| `AdaptiveSparkPlanHelper.scala:28` `trait AdaptiveSparkPlanHelper` | [adaptive_spark_plan_helper.hpp](../../modules/query/execution/include/lemo/execution/adaptive/adaptive_spark_plan_helper.hpp) | 本轮补齐 allChildren、find、前/后序遍历、map/flatMap、collect/first/leaves、subqueriesAll/collectWithSubqueries、stripAQEPlan；普通 TreeNode 仍按原叶子语义。 |
| `AdjustShuffleExchangePosition.scala:28` `object AdjustShuffleExchangePosition` | 范围外 | 仅匹配 [Dataset 对象转换](#dataset-shuffle-adjustment)，已随物理节点移除。 |
| `CoalesceShufflePartitions.scala:34` `class CoalesceShufflePartitions` | [coalesce_shuffle_partitions.hpp](../../modules/query/execution/include/lemo/execution/adaptive/coalesce_shuffle_partitions.hpp) | 已核对分组发现、并行度/目标大小、stats 与 spec 更新；已有翻译。 |
| `CoalesceShufflePartitions.scala:213` `class ShuffleStageInfo` | [coalesce_shuffle_partitions.hpp](../../modules/query/execution/include/lemo/execution/adaptive/coalesce_shuffle_partitions.hpp) | 已核对 Stage 与可选已有 specs 的数据模型；已有翻译。 |
| `CoalesceShufflePartitions.scala:217` `object ShuffleStageInfo` | [coalesce_shuffle_partitions.hpp](../../modules/query/execution/include/lemo/execution/adaptive/coalesce_shuffle_partitions.hpp) | 已核对 ShuffleQueryStageExec/AQEShuffleReadExec 两种 extractor 输入与已有 specs 保留；合入同名结构的匹配入口。 |
| `CoalesceShufflePartitions.scala:228` `class CoalesceGroup` | [coalesce_shuffle_partitions.hpp](../../modules/query/execution/include/lemo/execution/adaptive/coalesce_shuffle_partitions.hpp) | 已核对分组内 stages 与 explode 扩张条件；已有翻译。 |
| `DynamicJoinSelection.scala:38` `object DynamicJoinSelection` | [dynamic_join_selection.hpp](../../modules/query/execution/include/lemo/execution/adaptive/dynamic_join_selection.hpp) | 已核对空分区比例、每分区大小、build side 与 outer/anti hint 限制；已有翻译。 |
| `InsertAdaptiveSparkPlan.scala:44` `class InsertAdaptiveSparkPlan` | [insert_adaptive_spark_plan.hpp](../../modules/query/execution/include/lemo/execution/adaptive/insert_adaptive_spark_plan.hpp) | 本轮补齐配置/命令分支、shouldApply/supportAdaptive、子查询去重编译、预处理和专用异常回退；forceApply 默认 false。具体 controller 由受管构造工厂提供，尚未接通用生产安装。 |
| `InsertAdaptiveSparkPlan.scala:167` `class SubqueryAdaptiveNotSupportedException` | [insert_adaptive_spark_plan.hpp](../../modules/query/execution/include/lemo/execution/adaptive/insert_adaptive_spark_plan.hpp) | 本轮补专用回退异常；native 异常保存诊断字符串，避免把受管 LP Borrow 留在跨帧异常中；其它失败原样传播。 |
| `InvalidAQEPlanException.scala:29` `class InvalidAQEPlanException` | [invalid_aqe_plan_exception.hpp](../../modules/query/execution/include/lemo/execution/adaptive/invalid_aqe_plan_exception.hpp) | 已核对仅拒绝可选 AQE 改写的异常用途；受管 PlanningFailure 保留原异常及计划身份，已有翻译。 |
| `LogicalQueryStage.scala:38` `class LogicalQueryStage` | [logical_query_stage.hpp](../../modules/query/execution/include/lemo/execution/adaptive/logical_query_stage.hpp) | 已核对运行时 stats、全局空聚合修正、maxRows/maxRowsPerPartition、patterns；已有翻译。 |
| `LogicalQueryStageStrategy.scala:37` `object LogicalQueryStageStrategy` | [logical_query_stage_strategy.hpp](../../modules/query/execution/include/lemo/execution/adaptive/logical_query_stage_strategy.hpp) | 已核对 equi/null-aware anti/non-equi Join 的实际 broadcast Stage 保留；已有翻译。 |
| `OptimizeShuffleWithLocalRead.scala:36` `object OptimizeShuffleWithLocalRead` | [optimize_shuffle_with_local_read.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp) | 已核对本地读条件、equallyDivide、mapper specs、broadcast 两侧及 EnsureRequirements 回退；已有规则翻译，生产读域接线另计。 |
| `OptimizeShuffleWithLocalRead.scala:123` `object BroadcastJoinWithShuffleLeft` | [optimize_shuffle_with_local_read.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp) | 已核对 extractor 的左 Shuffle 及 broadcast build side 条件；合入规则模式匹配。 |
| `OptimizeShuffleWithLocalRead.scala:131` `object BroadcastJoinWithShuffleRight` | [optimize_shuffle_with_local_read.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp) | 已核对 extractor 的右 Shuffle 及 broadcast build side 条件；合入规则模式匹配。 |
| `OptimizeSkewInRebalancePartitions.scala:37` `object OptimizeSkewInRebalancePartitions` | [optimize_skew_in_rebalance_partitions.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_skew_in_rebalance_partitions.hpp) | 已核对目标分区大小、小分区合并系数、skew 切分与 origin 限制；已有规则翻译。 |
| `OptimizeSkewedJoin.scala:56` `class OptimizeSkewedJoin` | [optimize_skewed_join.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_skewed_join.hpp) | 已核对 median/threshold、join type、左右交叉切分、分布检查与强制修复分支；已有翻译，生产 skew 读域未闭合。 |
| `OptimizeSkewedJoin.scala:248` `object ShuffleStage` | [optimize_skewed_join.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_skewed_join.hpp) | 已核对仅非 skew join 且已物化的 Shuffle Stage 匹配；对应规则 extractor。 |
| `OptimizeSkewedJoin.scala:261` `class SkewJoinChildWrapper` | [optimize_skewed_join.hpp](../../modules/query/execution/include/lemo/execution/adaptive/optimize_skewed_join.hpp) | 已核对对子节点的分布/ordering 透传及最后拆 wrapper；已有翻译。 |
| `PlanAdaptiveDynamicPruningFilters.scala:33` `class PlanAdaptiveDynamicPruningFilters` | [plan_adaptive_dynamic_pruning_filters.hpp](../../modules/query/execution/include/lemo/execution/adaptive/plan_adaptive_dynamic_pruning_filters.hpp) | 已核对实际 broadcast 复用、TRUE 回退及 aggregate fallback；本轮复用正式 helper 遍历。键打包沿 DuckDB typed slots 适配，不引入 JVM 行编码。 |
| `PlanAdaptiveSubqueries.scala:27` `class PlanAdaptiveSubqueries` | [plan_adaptive_subqueries.hpp](../../modules/query/execution/include/lemo/execution/adaptive/plan_adaptive_subqueries.hpp) | 已核对 scalar/IN/DPP 三分支、ExprId map 与无关表达式保留；已有翻译，本轮 Insert 消费真实规则。 |
| `QueryStageExec.scala:47` `class QueryStageExec` | [query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp) | 已核对惰性 materialize、结果/失败、runtime stats、leaf 行为；本轮补诊断 innerChildren，Future 由同 owner Outcome/Publication 适配。 |
| `QueryStageExec.scala:166` `class ExchangeQueryStageExec` | [query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp) | 已核对 Exchange stats/canonicalization 与 reuse 合同；已有翻译，复用不得替换选中输出权威。 |
| `QueryStageExec.scala:195` `class ShuffleQueryStageExec` | [query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp) | 已核对 MapOutputStatistics、物化/取消/清理、reuse 与 runtime stats；已有翻译，事实取自实际 native runtime。 |
| `QueryStageExec.scala:244` `class BroadcastQueryStageExec` | [broadcast_query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/broadcast_query_stage_exec.hpp) | 已核对 broadcast relation、物化/取消、reuse 与统计；已有翻译，native backend 保留实际结果。 |
| `QueryStageExec.scala:281` `class TableCacheQueryStageExec` | [query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/query_stage_exec.hpp) | 已核对缓存物化、取消和已物化判定；已有显式 scan/cache backend，不能据接口存在断言默认宿主已安装。 |
| `QueryStageExec.scala:312` `class ResultQueryStageExec` | [result_query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/result_query_stage_exec.hpp) | 已核对 handler 每次物化、非取消/清理、runtime stats；本轮补 resetMetrics 委托。结果提交仍走既有 installed/rejected 门控。 |
| `QueryStageExec.scala:346` `object ResultQueryStageExec` | [result_query_stage_exec.hpp](../../modules/query/execution/include/lemo/execution/adaptive/result_query_stage_exec.hpp) | 已核对结果异步执行作用域；JVM executor service 适配为已有 owner-local Handler/Future，不迁入线程池。 |
| `ReuseAdaptiveSubquery.scala:26` `class ReuseAdaptiveSubquery` | [reuse_adaptive_subquery.hpp](../../modules/query/execution/include/lemo/execution/adaptive/reuse_adaptive_subquery.hpp) | 已核对配置、canonical key、共享 Context 缓存及 ReusedSubqueryExec；已有翻译。 |
| `ShufflePartitionsUtil.scala:26` `object ShufflePartitionsUtil` | [shuffle_partitions_util.hpp](../../modules/query/execution/include/lemo/execution/adaptive/shuffle_partitions_util.hpp) | 已核对无/有 skew 合并、attachDataSize、splitSizeListByTargetSize、map sizes 与 skew specs；保留 Spark Int/Long 数值语义，已有翻译。 |
| `ValidateSparkPlan.scala:30` `object ValidateSparkPlan` | [validate_spark_plan.hpp](../../modules/query/execution/include/lemo/execution/adaptive/validate_spark_plan.hpp) | 已核对 plan 输出/分布合法性检查与 InvalidAQEPlanException；已有翻译。 |
| `costing.scala:33` `trait Cost` | [cost_evaluator.hpp](../../modules/query/execution/include/lemo/execution/adaptive/cost_evaluator.hpp) | 已核对有序成本比较合同；已有抽象接口。 |
| `costing.scala:41` `trait CostEvaluator` | [cost_evaluator.hpp](../../modules/query/execution/include/lemo/execution/adaptive/cost_evaluator.hpp) | 已核对 evaluateCost；本轮补伴生 instantiate 经实际 Session 的成本加载接口，未引入 JVM 反射。 |
| `costing.scala:45` `object CostEvaluator` | [cost_evaluator.hpp](../../modules/query/execution/include/lemo/execution/adaptive/cost_evaluator.hpp) | 本轮补 instantiate；沿实际 Session provider 保留成本类配置与加载失败，未引入 JVM Utils.loadExtensions。 |
| `simpleCosting.scala:28` `class SimpleCost` | [cost_evaluator.hpp](../../modules/query/execution/include/lemo/execution/adaptive/cost_evaluator.hpp) | 已核对同类型 compare/equals 和异类拒绝；已有翻译。 |
| `simpleCosting.scala:42` `class SimpleCostEvaluator` | [cost_evaluator.hpp](../../modules/query/execution/include/lemo/execution/adaptive/cost_evaluator.hpp) | 已核对 Shuffle 数量及 forceOptimizeSkewedJoin 的有符号位成本；已有翻译。 |

**采用的语义及适配。** 保留 Spark 原规则顺序、Stage 物化/事件批处理、成本接纳、失败与取消边界；不新增优化策略。C++ 的受管 owner/frame、Outcome/Publication 与非阻塞 Result handler 承接 JVM Future/线程池；Coordinator、OutputTracker、Worker 的准入/Attempt/选中输出权威保持既有合同。新 Insert 仅构造源 controller，工厂必须保留同 input/context/subquery/preprocessing 身份；没有自动安装完整 AQE。SQLConf 的 `spark.sql.adaptive.forceApply` 保留 internal、默认 false。新增 ShuffleRead 指标消费现有 SQLMetrics/SparkContext，不承担 CollectMetrics 的表达式聚合。

**包外依赖与明确剩余项。** CollectMetricsExec、AggregatingAccumulator 及 AQEUtils 的指标透传已写入，实际完成交接与资格限制见[指标包](#collect-metrics-translation-design)，尚未编译/运行验证。ASPE 的 onUpdatePlan 依赖缺失的 SparkPlanInfo、SQLAdaptiveExecutionUpdate 和 SQLAdaptiveSQLMetricUpdates，UI 依赖继续单独设计。通用插入工厂、通用结果收集宿主以及 Local/Skew/Rebalance 的完整 native 读域安装仍需后续整合；现有 opt-in ordinary coalesced Hash DAG 接线不外推为任意 AQE 查询。

直接依赖还包括 SparkPlan/QueryExecution 准备和 Session、Exchange/Reuse/Broadcast、四类 Shuffle PartitionSpec/ShuffledRowRDD、子查询/DPP 与缓存 scan backend；本轮沿 AQE 实际调用边界核对，未全面审计包外 Catalyst、调度、Shuffle 或 SQL listener 实现。默认 `source_coalesced_aqe=false` 未改变。

**断言依据与验证状态。** 对照固定源 AdaptiveSparkPlanHelper、InsertAdaptiveSparkPlan、AQEShuffleReadExec、QueryStageExec、AdaptiveSparkPlanExec、costing 的方法和已有 `AdaptiveQueryExecSuite` / `CoalesceShufflePartitionsSuite` 相关测试片段，扩展 `modules/query/execution/tests/query_stage_test.cpp`：配置门控、子查询去重/不支持回退/真实错误传播、遍历顺序、Result reset、源 equals 以及分区/倾斜/字节指标。期望值取自固定源合同；没有读取或迁移两套上游 suite 的全部测试。本轮不编译、不运行测试、注册或文档检查器；独立源码审查结果另行报告，运行验收仍缺，原 T15/T29 等父任务不关闭。
<a id="native-zero-map-shuffle"></a>
## 零 map Hash Shuffle 的 source 交接（源码已写入，待验收）

2026-11-26 `65f6dde65` 已发布 main；后继 Hash DAG 包沿现有 source registry、standalone observer、原 Materialization 与 QueryStage 完成队列接通冻结零 mapper 域。此前 registry 构造要求 producer.tasks 非空；通用 authenticate_source 又要求从 mapper manifest 汇总出所有 Hash 桶。原 OutputTracker 已能完成空 TaskSet，但其真实空选中集合和空 bucket summary 会被上述适配拒绝，不是运行中丢失 mapper 的情形。

现在仍先核同一 query/原计划 SHA/Stage、正 generation、冻结 Task 数、完整选中身份、manifest、summary 与原 Exchange/reader。只有实际 Stage.tasks 为空，完整选中集合与 summary 也都为空时，才无需 mapper 桶见证；非空 Stage 的缺 mapper、缺桶或不符摘要继续拒绝。registry 接受该真实零 Task 布局，保 Exchange、原 reducer 桶数及 reader 父域身份，既有 MapSizes 和 selected reader generation 持零 map 坐标，不构造 mapper、TaskIdentity、Attempt 或文件。

同一个 selected_shuffle_statistics 供 source/standalone 两个宿主消费：零 map 的已完成结果是 NativeMaterializationMapStats::null，运行时 bytes/rows 为已认证的零；非空 maps 全部产出空桶时仍返回有原 reducer 长度的 MapStats，不能混成 None。source CoalesceShufflePartitions、QueryStage 和物化 Future 直接消费原 typed-null 状态。旧 native 数字策略接口若读取这个已完成的零 map 物化，获得原桶域全零的只读 DTO；这不向 source publication 填造 MapStats，也不把未物化/非空域缺统计改成零。该转换沿既有接口，无 wire/Stage 类型、输出选择账本或第二完成权威。

零 map Stage 的真实完成仍由原 TaskSetManager/DAGScheduler/OutputTracker 交接；Result 等到原 source publication，读取恢复和撤销继续使用原 registry/driver。当前 native 候选安装只接受原完整普通 reducer 区间；源 None 可能产生的 `[0,0)` coalesced 候选仍可按原门禁拒绝并执行原计算，不在本包开放新的 read-spec/wire。AQE 的 EmptyRelation 计算改写仍须 fresh lowering，原 replan 身份门禁保留。原 Gather、表写入、缓存/检查点和默认广域 AQE 不因此开放。

固定来源：实际核读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` ShuffleExchangeExec.scala:213–227 的零 inputRDD 分区→Future.successful(null)，QueryStageExec.scala:224–234 的完成后 Option(stats)，以及 ShufflePartitionsUtilSuite.scala:268–283 的非空 maps 全零桶规格；并核本项目 query_stage_test 的 typed-null 完成断言、shuffle_partitions_util_test 的 None/全零/零长统计区别。采纳源完成/None 语义，native sparse summary 和数字 DTO 是既有边界适配。未核读上游全部用例，未运行 JVM suite。本包未新增测试、未编译/测试/review，无运行报告；零 map 单 Hash、混合空/非空分支、相关优化关闭、取消及 Result 读取生命周期仍须集中验收，T29 不关闭。

<a id="native-source-replan-graph"></a>
## Source 候选图重新降低与安装（共用生产编译接线待验收，原 Hash 路径有聚焦证据）

2026-11-26 当前端到端任务已授权实施、构建与聚焦验证。下述 Hash 图网络夹具及 PG 三种开关配置的通过证据对应合并前 `e0ca21d7c`（r5 内容）；相关回归的实际失败另列，不声明整仓或完整 AQE 验收通过，T15/T29 保持开放。随后整合 main `d54d9713d` 时保留双侧 NativeJob/registry 接口和同一 owner，并补齐退休域、指标完成 adapter 及 compilation 原子发布的交接。按用户明确要求不继续编译验证，集成 runner `runs/test-runner/aqe-main-integration-r2-20261126/report.json` 为 interrupted、无测试结果；当前合并交付只完成差异及静态审查，不能将原通过报告外推为合并制品已验收。固定 Stage/父域是旧读区间修订的限制，下一不可变版本可以重新降低未启动后缀，不能修改已派发 Task、重新执行上游来冒充物化复用，或增加输出选择权威。

**范围与入口。** 首个执行域为已有 native 资格的纯读、普通 Hash 图，包含无剩余 Shuffle 的空/本地结果，以及原已绑定的 Join、聚合和窄链。现有 source Hash action 组合使用重新 lowering 的 revision driver；原 PG 自动资格和 SQLConf/Master 独立开关保持。这里不扩 PG 解析、类型/UDF 策略、Broadcast/Range runtime、表写入、缓存/检查点，也不默认开启新的入口资格。Worker 计算、内存和 spill 仍归 DuckDB。

**Source 选择与回执。** ASPE 仍按物化事件替换 LogicalQueryStage，执行原 AQEOptimizer、SparkPlanner、preprocessing/preparations 与成本比较。改变计算结构的获胜候选先留在同一 controller 的 provisional PP/LP 中；native lowering、准入和安装回执成功后才采用，再由原创建点分配 QueryStage ID、建立后续 Stage。关闭、拒绝、失效时沿最后安装的计划恢复推进。原不支持的 Broadcast/Range 候选仍在 native 门禁保守拒绝，真实绑定/合同错误不被吞成优化不适用。

**重新 lowering。** 候选通过同一 Session 的实际 native RDD 后端和 SQLExecutionRDD 包装编译，使用真实 QueryStage 的原 read_source，保留 RDD/Shuffle 身份。固定输入 snapshot 与外部 PlanInput 必须来自已安装固定域，输出 ExprId、类型及 Result schema 不能改变。实际 lowering 签发新 cut 的 reader/Exchange 对应关系；adapter 依实际 RDD 子位置连接 source，不按 canonical equality、文件名或统计冒认 cut。保留已创建 cut 及其上游的完整 Stage 定义；新后缀使用单调新 Stage/Exchange 身份，旧未启动后缀明确退休，Result 身份保留。普通完整 map 读取按实际保留生产域修正；不冒充局部/skew/local read 的通用实现。

Native 后端在普通窄链、Hash Exchange、聚合及已支持 Shuffle Join 的输入位置，对不等的 Source 包装子节点先核验其 `execute()` 返回实际交入的同一 RDD 及原输出属性，再用该 RDD 的 region 构造编译视图；不以结构相等签发 reader。registry 绑定导出携带其实际持有的 reader。安装后保留 Source 身份图用于 Result fallback 查找，解包 QueryStage 的临时视图只用于计算比较，不能作为新的 Exchange 身份。

用户确认后，本包另将现有 EP 保存格式升为 v26，显式记录不可达但保留的 `historical_stages`，解决空/本地候选与旧“全 Stage 从 Result 可达”合同的冲突。初始执行仍拒绝历史域声明，SourceReplan 只可沿原 base 证明保留未改写的旧 cut；定义及拒绝域归 [执行计划协议](protocols/execution-plan.md#aqe-历史-stage-域v26)。

**同版本安装。** 已发布的 `5d27c295e` 增加 SourceReplan、退休域和 graph 替换内核，本包把它接入 Coordinator。AdaptivePlanState 保留 base、选中物化的 prepare/commit 双围栏、声明计算域、限额与累计退休 ID；Worker 仍通过现有 TaskBase 准入。DAGScheduler、OutputTracker/MaterializationState 只替换 Waiting、round 0、未建 TaskSet 的域，保留真实选中对象和 generation。prepare 改变 graph generation 后按新拓扑重新遍历。Coordinator 先调用 `NativeJobExecution::prepare_plan` 核对当前版本并准备安装凭据，再在 DAG 安装回调中调用 `install_plan`。已创建的 source Stage 保留原 provenance、父域、Shuffle 和 Task domain，原 Job 继续持有 action 回调。安装异常仍终结查询，不承诺强原子回滚。

`prepare_revision` 按 NativeJob 父依赖计算 Result 需要的 Exchange 集合，`bind_compiled_aliases` 逐项核对编译器提供的绑定、别名和 required 标记。候选版本共享保留 cut 的原 runtime、outcome、注册记录和 reader。收到成功回执后，driver 复核候选，`install_revision` 检查基准版本仍有效后切换 registry 状态。StageStatistics 始终携带原 query definition digest，认证实际 Task/layout 时使用当前 EP。Result handoff 按当前可达 cut 校验，保留但已不再读取的历史输出不是新 Result 的必读输入。失效、取消、迟到回执及关闭继续沿原 owner/队列；无关历史输出导致撤回 provisional 时也须恢复当前已安装 PP 的合法推进。退休 TaskBase 随成功版本切换释放。

**上游依据与保留差异。** Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实读 AdaptiveSparkPlanExec.scala:330–375、556–568、639–647、793–817，保留完成事件、错误收束、reOptimize、源成本采用及 Stage/Result 创建职责；QueryStageExec.scala:110–120 保留实际 Stage 委托原 RDD 的语义；DAGScheduler.scala:764–802 保留按实际依赖与可用 Shuffle 求 missing parents 的语义。实读 AdaptiveQueryExecSuite 的 SPARK-47148 取消及空关系传播用例；未核读全部上游新图恢复测试。C++ Coordinator 安装屏障、不可变 EP 身份重映射及 native Job/registry 见证是既有架构适配，不导入 JVM 执行、不新增逐值 serde。

**验证状态。** `runs/test-runner/aqe-source-conservative-root-20261126/report.json` 的 `native_aqe_source_graph` 通过：正式 Result action 组合真实双注册 Worker，覆盖运行时空关系、SQLConf/Master/合并规则独立关闭、成本获胜的新 Hash cut/旧 cut 退休，以及新 cut 完成后再次换图至空 Result，结果对照独立 DuckDB 行袋。`aqe-source-final-contracts-r2-20261126` 中 `native_job`、`shared_shuffle`、`native_insert_contract` 通过；`native_job` 覆盖当前图见证、零/非零 Result 域、保留物化、过期回执、provenance/Result 身份拒绝、准入 callback 拒绝、安装 callback 抛出和 Result 已开始后拒绝换图。callback 不等同于真实 Worker 能力拒绝或 Coordinator 部分安装故障。

正式 PG `spark-aqe`、`spark-aqe-off`、`spark-aqe-coalesce-off` 分别由 `aqe-source-pg-typed-filter-20261126`、`aqe-source-pg-off-20261126`、`aqe-source-pg-rule-off-20261126` 报告通过；每项含 12 条 live Portal SQL 与 7 条原路径回退 SQL，独立比较公开类型和完整 NULL/重复行袋。启用时普通聚合 Result 3→1，运行时空结果 3→0 且实际 `graph_replacement=1`；两种关闭保持 3 Tasks、无 source 修订事件。空过滤常量显式写 `::bigint`，与既有同类型比较绑定域一致；首轮不带类型标注在 ingress 报 identically typed operands，未扩展隐式类型对齐能力。

上述 contracts 报告整体是失败：`spark_native_rdd` 在新输入身份拒绝断言所在的 `actual_lineage` 完成后，后续既有 Expand 夹具报 unsupported region computation format；其 Region 编解码未在本包修改。`module_boundaries` 保留 function_properties 的 yyjson include、v2_writes 的 configuration 依赖，以及 v1_function 两条 Catalyst 依赖共 4 项错误。另有 `aqe-source-graph-focused-r3-20261126` 中 `spark_query_stage` 的 DPP fallback context 及 `typed_execution` 的原 LP 链接运行失败。这些失败均未记成通过或纳入相邻能力修复。新图的多分支/共享、相关失效/取消仍缺本制品运行证据；独立审查曾发现 Result fallback 丢失 Exchange 身份，已修复并由上述链式通过补验，最终审查记录随交付报告。旧安装内核批次“不编译/测试/review”的限制仅描述该历史交付，不能套用到当前授权。

### 换图与恢复交接中的迟到失效通知

2026-11-26 基于 `28aa3b6b7` 的静态核查确认：registry 原本已按当前选中 `TaskIdentity` 及 invalidated 标志忽略旧 Attempt、未选中 Attempt 和重复通知，但 `SourceOwnerObserver` 仍无条件转交通知；`CoalescedRevisionDriver` 又仅按 Stage ID 清除来源和待决候选/回执。因而 registry 中未发生失效的迟到通知仍可能使当前 Source 候选被撤回。此结论来自调用链核查，未运行复现。

本次最小修正让原 registry 返回“实际改变当前失效状态”的结果，observer 只在改变时通知原恢复 owner；driver 独立核对原 query 和当前来源的完整选中 TaskIdentity，再撤回候选。关闭或 Result 已提交后，driver 不重新开启规划，既有 DAG 继续拥有 Result 读取补算。没有改变选中输出权威、恢复规则、EP/Worker 协议或安装失败语义。

断言依据与范围：

| 触发 | 生产交接 | 应有行为 | 独立依据 |
|---|---|---|---|
| 同 Stage 的旧/未选中 Attempt 失效 | registry → SourceOwnerObserver → revision driver | 不发送恢复回调，保留当前来源、候选和已产生的单次回执 | Shuffle 的当前选中 Attempt/统计见证合同；具体通知身份不等于当前来源身份 |
| 当前选中输出第一次/重复失效 | 同上 | 第一次撤销实际见证并通知；重复通知不重复恢复 | 原 registry 的 invalidated 去重和真实 generation 更新约束 |
| 不同 query 的通知 | registry/driver 的输入核验 | 明确拒绝，不能清除本查询候选 | 查询身份作用域合同 |

已在现有 `source_result_recovery_boundaries` 元数据夹具补充：实际失效与重复通知计数、来源更新后的旧/未选中 Attempt、外来 query、准入前候选保留、安装后回执保留及 Result 读取期间重复失效。夹具沿真实 controller/registry/driver，不代表 Worker 故障已运行。拒绝和取消路径本轮静态核对原 receipt 验证、conservative fallback、原错误保留与 action release；没有据此声明完整恢复矩阵已闭合。

上游实读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DAGScheduler.scala:2007–2030（indeterminate 旧 Stage attempt/失效 executor epoch 的完成过滤）、2737–2781（按 failure epoch 去重失效）、AdaptiveSparkPlanExec.scala:330–354、874–891（实际 Stage 事件、失败收束和取消），以及 AdaptiveQueryExecSuite.scala 的 SPARK-47148 取消用例片段。采用身份有效性先于状态推进、失效去重与原取消 owner；native 按既有选中 TaskIdentity 认证，不把 Spark 的 epoch 判断直接替换成本地 generation，也不声称所有 Spark 旧 attempt 均被忽略。未取得本地 DAGSchedulerSuite 源文件，未核读其失效用例；未运行 JVM suite。

按用户要求，本轮不编译、不运行测试或文档检查器；新增断言及修正仅有源码和静态审查证据。新图的共享/多分支、真实失效/取消与安装中途失败恢复仍需后续验收，T15/T29 保持开放。

### 准入等待期间的 source 事件与同一 Stage 围栏续接

2026-11-26 在同步 `3706c48e9` 后，沿实际 ASPE → Native controller → action observer → registry observer → Coordinator 链核对：异步 Shuffle/Result 准入已把源 createQueryStages 拆成多个 owner turn，但 advance_final_plan_update 原先仍可消费这段期间到达的 source 事件。新的成本获胜 replan 可能与旧 read 候选同时挂起，而 action 以当前 provisional 类型分派单次回执；这是静态可达性结论，未运行复现。

本批沿原队列补 awaiting_plan_admission：任一 source replan、Shuffle 或 Result 准入挂起时，advance 不 drain、不发布该队列中的完成/失败，也不开始另一轮成本选择。完成消息仍由原 StageMaterializationQueue 持有，没有另建事件缓存。原 installed/rejected 回执先恢复 Stage 创建，再在同一 owner turn 调用原 advance 消费已排队事件；如果创建过程又到下一个准入屏障，事件继续留在原队列。失败随后仍通过原 StageFailure、取消和 action release 收束；本批没有新增失败恢复或回滚承诺。native OutputTracker 的失效通知仍沿原认证/恢复链处理，不被这个 source 队列等待替代。

消费旧回执后可能暴露新候选，不能带着它直接离开当前 Task 派发围栏。原 AdaptiveMaterializationObserver 的 source_revision_pending 只观察“这个 Stage 围栏是否还有候选”，由 registry observer 转交实际 action owner；它不报告输出可用、选择 Attempt 或安装图。Coordinator 沿原 prepare/admit/commit/finish 在同一未启动 Stage 围栏继续处理读域修订/拒绝后的候选，最多 64 轮，与既有 source adapter 的有界准备保持一致；超限明确失败。新图一旦实际安装则退出该回调，原 DAG graph_generation 重启遍历/就绪检查，避免继续使用已退休 Stage 引用。关闭原可选优化时仍通过同一 conservative receipt 流程，不走另一套事件推进路径。

固定上游实读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ASPE.scala:330–382：实际队列批处理、失败取消、成本比较、PP/LP 同步采用及随后的 createQueryStages；QueryStageExec.scala:209–220 的共享 result/error，以及既已实读 AdaptiveQueryExecSuite 的 Exchange reuse 断言。采用其“上一轮 Stage 创建完成后才消费下一批事件”的顺序，异步 native 准入等待与原 Coordinator 围栏续接属于 C++ 边界适配。本项目 source_result_recovery_boundaries 的实际 controller/receipt 拒绝断言及新图 driver/Coordinator prepare 调用已静态核对；未核读完整上游取消/并发 suite。

源码已以 `0e5c5fba8` 发布远端 main；按本 chat 授权未新增或修改测试、未编译、未执行测试或独立 review，无本批运行报告。前述聚焦网络/PG 证据属于其原 SHA，不覆盖本批队列边界；同轮不同分支完成、连续准入、拒绝后新图、排队失败、优化关闭与失效/取消须在后续集中验证。

### 生产换图的源 Job 依赖与零 Task 域

2026-11-26 基于 `802dcfda1` 核对生产 lower_source_replan / prepare_revision：独立 Prefix API 已沿原 NativeJob 父域保留零 Task 祖先，但生产 driver 仍只从 EP Task 输入求保留前缀；registry prepared revision 也从这些输入推导 parents/required。零 Task Stage 没有 Task input，实际 source Job 父边因此可能被遗漏，导致真实 Stage 父关系在 Result handoff 认证失败，或在 required_source / invalidation 分类中被误作无关域。这是当前调用链的静态缺口，未运行复现。

本批将生产 driver 的保留域扩为“实际 NativeJob parents 与 EP Task 输入祖先”的闭包，使用显式工作栈保留深链；每个原 Job 父 ID 须实际存在，不能以 source ID 等于 EP ID 猜测。prepared registry 必须消费最终 NativeJobCompilation，不再独自猜测源依赖。它复用已有 source_dependency_graph：核 exact typed definition、Shuffle/Result/port 角色、完整 EP 域、每条真实 Task edge、闭合无环 Job 父域，再产生当前 source parents 与 Result 所需 cut 闭包。独立 Prefix API 继续核其 required 见证，生产准备路径由同一校验器直接签发 required；没有通过 optional flag 绕过图或角色校验。

source_graph 版本的 required_source 随后读取上述认证闭包，供旧/新 source 物化、失效分类及 Result handoff 使用；初始旧路径仍保原资格。EP historical_stages 继续以实际 EP Task 依赖可达性分类，source Job 的父依赖不能冒充 EP 行输入或改变原历史域 wire 合同。保留但不参与 EP Result 的源祖先仍保有原 runtime/outcome/registration，并由原 Job/registry 生命周期持有；本批不新建输出选择、就绪或尝试状态，也不修改 DuckDB 计算。

依据实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DAGScheduler.scala:764–802 按真实 RDD/ShuffleDependency 查缺失父 Stage、ASPE.scala:585–623 的先 child 物化再建 Stage/缓存复用，以及 QueryStageExec.scala:224–233 对无 mapper 分区时 MapStats=None 的区别；已有 AdaptiveQueryExecSuite.scala:258–284 断言只涉及零字节桶和非零 mapper 的并行度，不能当作零 Task 父边证明。本项目实读原 Prefix 的 Job 祖先保留、NativeJob 的未启动版本交接及 native_job_test 空 Result 对 historical_stages 的拒绝断言；未核读完整上游零 Task 恢复 suite。

源码已以 `6fcfc4aae` 发布远端 main；没有新增或修改测试，按本 chat 约束未编译、未运行测试或独立 review，无本批报告。源缓存选择和两条 lowering 路径尚未完全合流，不因本次依赖交接宣称该范围闭合；零 Task source 父域、非零 mapper 全零字节、空 Result、共享祖先及相关失效/关闭仍需后续集中验证。

### 生产换图与候选编译的身份预算共用

2026-11-26 基于 `f227da849`，生产 CoalescedRevisionDriver 的三套窄整数计数器现改为消费已有 NativeSourceReplanIds。该外部、按查询持有的预算以原 typed snapshot/NativeJob 初始化，EP Stage、Exchange、NativeJob Stage 分域取号；它跨候选、拒绝、失效和安装持续持有，不能从 admitted snapshot 重建并回收已消耗身份。前缀编译器与生产 driver 现在使用同一预算实现，后续合流可传同一个执行 owner 实例，不再维护互不一致的初始化/容量规则。当前两条 lowering 的计算、缓存选择和见证交接仍未完全合流。

原 driver 的 stage.id+1 / Job id+1 在窄整数中先求和，再更新同宽计数器，存在末端回绕或有符号溢出风险；公共预算在 uint64_t 中观察已用最大值，再在目标域边界检查后转换，耗尽时明确拒绝，不复用0/退休身份。公开取号方法只返回数字，不创建 Stage、runtime 或 binding；源 AQE QueryStageIdGenerator 继续在原 newQueryStage/reuseQueryStage 创建点取号，与此 native EP/Job 预算分开。没有扩大查询资格、改变 source 成本/缓存或原 Coordinator 安装权威。

实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` ASPE.scala:650–685 的实际 Stage 创建/currentStageId，以及 QueryStageExec.scala:209–220 的复用新身份与共享结果，AdaptiveQueryExecSuite.scala:520–536 的实际 Exchange reuse 断言；本项目 QueryStageIdGenerator 的 no-wrap 约束、原前缀预算实现及 NativeJob 版本元数据/退休身份校验。native 三个数字域是 C++ 安装边界适配，不声称 JVM 源已有此预算类；未读取覆盖全部整数极值的上游测试。

源码已以 `6323150e6` 发布远端 main。按本 chat 约束未编译、未新增或修改测试、未执行测试或独立 review，无本批报告；身份末端、拒绝后再次提案、连续安装、保留 Result 和独立查询预算需后续集中验证。CollectMetrics 身份和 input-domain 限制仍是直接切换两条编译路径前的真实差异，不能以共用预算宣称完整切换。

### CollectMetrics 原生输入对齐与观测身份

2026-11-26 基于 `8d430a7c2` 的实际调用链核对：NativeSparkPlanRDDBackend::actual_input_regions 在 AQE wrapper 返回原 native reader 时，会用该 reader.region 重连物理 child；原先它对 CollectMetrics 也调用普通 make_copy。初次 bind_source_lineage 及换图 lower_source_replan 的 source 图重连同样可能复制 collector。普通副本有自己的 lazy accumulator，因此 Task 编译记录的观测对象与最终 source PP 读取的观测对象可能分离。静态触发为 collector 的 child 需要替换成实际 reader/lineage，未运行复现。

本批增加显式 CollectMetricsExec::with_native_input，三个上述实际消费者已接入。它逐项核完整 child output 的 ExprId/类型/nullability/metadata 等身份，保原 name/metricExpressions；同一 child 直接返回原节点，否则创建独立编译视图。视图通过 traced Member 引用原 observation 并压平视图链，复制原 tags，在相同 immutable backend 下绑定新输入。创建视图不调用 accumulator 或强制注册；首次取 accumulator 时只在原 backend 上取得同一个原 observation 的 sealed handle/lease，不另调 backend 工厂或 register。外来 backend 沿原 bind_rdd_backend 合同拒绝。数据来源仍由调用方原 actual-RDD/reader 证明负责，此方法的 output 相等不能单独签发输入来源。

普通 copy_with_children/copy_with_expressions 保持固定 Spark 的新节点/独立 lazy accumulator 语义，不将原生编译视图规则扩到通用 optimizer copy。Native RDD 的 clone_native_region 继续保留实际 collector 节点；原 Task recipe、SQLContext 注册与 MetricsCompletion 完成账本仍持原 graph-free accumulator，不加入规划 Root、观测别名表或新的完成权威。观测结果的 append/重复成功 Attempt/Result 输出去重和失败计数语义均沿原 Task 完成合同。

固定依据实读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` CollectMetricsExec.scala 的 lazy accumulator、withNewChildInternal=copy、copyAndReset/TaskCompletionListener/setState/merge 与 collect 最终 PP 观测；AggregatingAccumulatorSuite.scala:133–156 的真实 Job 注册/更新和既有 copy/reset/merge 断言。项目实读 AggregatingAccumulatorLease、native actual_input_regions、clone_native_region、metrics Job capture 与 MetricsCompletion 的原 handle/动态登记查找，以及原 native_rdd_execution_test 的原 accumulator/Task 配方断言。采用源观测/完成语义；显式视图是 C++ native 输入对齐适配，不冒称上游通用 copy 会共享 accumulator。

源码已以 `8b917d374` 发布，合并 main `28704e68e` 保留共享 Hash Shuffle 恢复；未新增或修改测试、未编译、未执行测试或独立 review，无本批运行报告。独立 NativeSourceReplanCompilation 的 CollectMetrics 门禁保留：该路径仍需成批使用上述视图并将指标配方/版本交接接通；此处覆盖已有生产重连。两条 lowering 的统一仍待验证。后续集中验证须覆盖 AQE wrapper 对齐、collector 位于 Project/Join 下、换图接受/拒绝、普通 copy 独立性、空输入、失败/关闭和 GC 保活。

### 已校验计算产物的指标访问

`TaskComputationBase` 在校验构造时持有不可变指标绑定。Job 捕获通过 `checked_stage_computation` 取得实际主 fragment 和各 variant 的绑定；该入口核对内容，不能以旧产物遮蔽已改变的载荷。首次 Job 登记及 AQE 替换登记从各自不可变 `ExecutionPlanSnapshot::task_base` 取得相同事实，不再为判断有无指标而递归解码原始计算载荷。没有匹配计算产物的编译输入仍走原校验构造，原始 wire 解析和指标定义校验不变。这是消费已有所有者的事实，不新增缓存或第二份指标权威；原 accumulator 身份认证、completion adapter、回执幂等和失败恢复合同继续保留。

### 候选编译器的指标视图、配方与安装后保活

2026-11-26 基于 `7df8a9ab7`，NativeSourceReplanCompilation 的 CollectMetrics 旧拒绝分支已移除。归一化使用 with_native_input 保留原 source observation，在同一 Session/backend 下构造 Task 视图；compiler 通过显式 Roots 记录 source/normalized 两侧，在 compile、prefix/read replay/registry binding 的原输入复核入口核它们仍共享同一个 accumulator。源物理节点和指标表达式未被替换为另一个用户观测。实际 recipe 仍由原 native lowerer 与 capture_native_job_compilation 签发，Task 指标 ID/definition 仍指向真实登记的 sealed handle，不在 entry 复制状态或执行聚合。

前缀产物必须独立于 compiler 的 PP Roots 保活新指标目标：存在指标 Task 时，原 completion adapter 与 fresh lowering 的目标持有工厂都必须存在；合并 Job metadata 以共享的不可变 factory 持有双方原生目标，返回原 adapter 的 preparation，不调用 fresh factory 创建第二账本。前缀合并和 NativeJobExecution::prepare_plan 通过同一[工厂包装](../../modules/query/api/execution/include/lemo/query/detail/native_metric_targets.hpp)保留新增目标。正在运行的 impl_->prepare_metrics、Attempt completed/Result output 去重、原选中输出与回滚/失败合同都不替换。MetricsCompletion 沿既有登记查找认证新 ID/definition；工厂保活只持既有 graph-free handles，不将 PP、Root 或任意行值带入 Task/NativeJob。共享 factory 节点避免逐版本深复制回调树，历史指标随原查询 owner 结束释放。

[NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp) 在首次安装和换图时按执行 Stage 汇总来源角色，广播构建与最终结果使用 Result 规则，其余使用 Map 规则。多个同类来源可共享一个执行 Stage。带指标的 Stage 若缺少来源或混合两种角色，在安装校验时拒绝。来源定义、角色索引与编译结果作为同一不可变版本原子交接。只调整读取规格时沿用原版本。结果池每次准备指标只查该版本的角色索引，仍拒绝缺失或混合的映射。

同一索引按编译顺序保存每个执行 Stage 的所有来源。启动时复核计划位置对应的 Stage ID，位置变化时按 ID 查找当前定义。完成时先校验组内全部来源的轮次，再记录普通来源完成时间，最后按原顺序交接广播结果。重规划前缀合并和 Master 的指标检测均使用最终计划快照已校验的主定义与变体，任一含指标即需保留指标目标。

merge_prefix 还在 typed validation 前按最终 EP 的真实 Task inputs 重算 historical_stages，保留恢复前缀可继续持有但不再参与 Result 的域；不将 source Job 父域当作行输入。最终普通规格重放和 registry 绑定仍沿原流程，mapper/split、特殊输入布局及两条生产/候选 lowering 的完整合流没有由本次自动完成。

实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` CollectMetricsExec.scala 的原 observation、TaskCompletionListener/setState/merge/最终 collect，以及 AggregatingAccumulatorSuite.scala:56–88 的 copyAndReset、setState 和重复 merge 断言；本项目原 registered accumulator capture、MetricsCompletion 的原账本与动态 ID/definition 查找、NativeJob prepare/install 和 prefix typed 定义/历史域合同。采用源贡献及观测身份；native factory 保活是 C++ 资源生命周期适配，没有改变源重复成功 attempt 的 append 语义。未核读全部上游指标取消 suite。

源码已以 `8368f79f2` 及合并 `5bda1f454` 发布远端 main；未编译、未执行测试或独立 review，无本批报告。现有 source_result_recovery_boundaries 仍有针对旧“CollectMetrics identity handoff”拒绝消息的断言，现有断言尚待更新，目标是验证共享 observation/recipe ID 与原 Stage ID 不变，不能把旧断言或旧通过报告当作新合同证据。还需验证 compiler 释放/GC 后目标保活、接受/拒绝/安装异常、连续版本及排队的旧 Task 指标回执；当前仅说明实现，T15/T29 仍开放。

### 生产 SourceReplan 使用共用 compiler / prefix

2026-11-26 基于 `38e826f49`，生产 CoalescedRevisionDriver 的 SourceReplan 分支已切到 NativeSourceReplanCompilation::compile → merge_prefix → prepare_revision(prefix)，移除另一套 fresh lowering、Stage/Exchange/Job 取号与拼图实现。原只改普通 coalesced 读域的分支保留；没有新增查询入口或改变可选优化开关。source 成本获胜 PP/LP 仍留在原 controller，未提前分配源 QueryStage ID。compiler 持真实 AdaptiveExecutionContext，缓存前置命中/未命中、实际 Stage 输入、指标视图、读取位置与普通规格重放现在进入生产准备链；prefix 的新/保留/退休域和 NativeJob metadata 一起形成 SourceAdaptiveRevision。

执行 owner 以原 registry 已签发 runtime/已安装读域和当前真实物化记录提供保留域，prefix 再沿 EP 与 source Job 的真实祖先闭包保留；最终是否已尝试/可替换仍由原 DAG 安装围栏裁定。公共 registry 准备入口只消费私有构造的 sealed prefix；raw binding/Job 准备函数收为私有。prepared registry 除原角色、typed definition、父域/required 校验外，还消费 prefix 的实际 source alias → canonical cut/reader 见证，逐项核 cut、port、buckets、shuffle 和 required。未签发/未启动而被退休的旧 cut alias 不带入新版本；已签发域仍必须完整保留原 runtime/outcome/registration。source child 替换与真实签发 canonical cut 的计算视图对账，而不是把 alias 的临时 child 形状当作降低证明。

Worker 准入后，原 Coordinator 调用 source observer 的 validate_source_revision，再进入原 AdaptivePlanState 的物化围栏/提交；action owner 委托原 driver 复核 exact base/proposed、成本获胜 PP、compiler 输入和完整 prefix。validate_prefix 同时复核填补空 reducer 的实际 MapStats 对象；无统计证明只允许真实零 mapper 域，不把 pending 当作物化成功。已知 UnsupportedQueryExecutionPath / UnsupportedNativePreparation 资格或输入域问题拒绝可选提案并沿最后安装计划继续，身份/schema/owner 契约错误不吞成优化不适用。回执成功后、registry/source 采用前再次复核；若此时观察已变化，沿现有安装异常终结查询，不能撤回已提交 native 版本或静默运行不匹配 PP。原 SourceOwnerObserver 不安装图，原 Coordinator/DAG/OutputTracker/NativeJob 仍持安装、尝试、输出和失败权威。

固定输入 snapshot 子集核验继续在共用合并器；生产旧路径的外部 URI/PlanInput 完整合同对账也迁入该处，不能因为换编译器就引入另一固定数据源。graph decision 以保持不变的实际 Result Stage 为 consumer anchor，旧 prepare 触发 Stage 可以被合法退休；日志和版本判断不借用已退休触发域。compiler/prefix/prepared registry 的显式 Roots 随待决 proposal 持有，安装/拒绝后释放；active source PP 与原 Job/registry 接管其各自寿命，不向 Task wire 增加规划图、输出账本或行级 codec。

固定依据实读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` ASPE.scala:362–381 的成本选择/PP-LP 采用、585–616 的两次源缓存选择和 QueryStageExec.scala:209–220 的实际复用；AdaptiveQueryExecSuite.scala:520–536 的 Exchange reuse 断言。本项目原 compiler/prefix/read replay、registry 原 runtime/alias/版本安装、原 NativeJob 和 Coordinator 的 prepare/admit/commit/finish 已静态对账；未核读完整上游重规划/取消 suite。保持 source 创建与缓存选择权威，额外预备元数据和复核是 C++ Worker 准入边界适配，不宣称上游有本项目的 version-install API。

源码已以 `194c2f4d0` 及合并 `c91137895` 发布远端 main；未编译、未运行测试或独立 review，无本批报告。原聚焦 PG/网络报告只对应旧 SHA，不能外推为这次路径替换通过。旧 CollectMetrics 拒绝断言仍待集中维护；后续源缓存选择准入代码见下节，尚未验收；mapper/split 与特殊属性输入域仍未闭合。本批是共用准备链和回执的代码接线，不宣称完整 AQE 验收完成；需后续集中验证原代表性查询、多个/共享输入、零域、缓存开启/关闭、Worker 拒绝、安装异常、失效/取消及 GC 生命周期。

### 源缓存选择与 native 图准入

普通 Hash source 的两次缓存选择继续由固定 ASPE 创建流程拥有：原 Exchange 的 quick lookup 在遍历 child 前，`cache_stage(stage.plan.canonicalized, stage)` 在实际 `new_query_stage` 后。两处共用 `select_stage_reuse`；通用 execution 默认仍直接复用，native 对同一个已认证 cut 也直接复用。若缓存选中了另一实际 cut，native 在任何本轮新 Stage materialize/submit 前暂停遍历，把当前完整 PP 中该 cut 的所有 occurrence 替换为选中 producer；位置 Alias 保每个分支的 ExprId/类型/nullability/metadata。这个替换按真实指针复制祖先，不能用会丢弃结构相等替换的通用 TreeNode transform；CollectMetrics 祖先沿原 native view 保同一观测。每个 source occurrence 复制选中 Exchange 并保原消费位置的逻辑链接/tags，不改共享缓存 producer；位置 Project 与并发 main `4c80eda18` 的 NATIVE_SHUFFLE_OCCURRENCE/全列 Alias 合同对齐，原 ASPE 能将复用后的实际分支关联到原逻辑 occurrence；compiler 在截断该 producer 子树时仍收集这个原 Exchange 的 alias 见证，随原 prefix/registry 认证。不同输出 ExprId 的位置 Project 留在 Exchange 外；裸 cached occurrence 的输出身份若不同，编译明确拒绝，不能把它登记成无效 native alias。

该候选保当前 LP，通过原 pending_replan、SourceReplan compiler/prefix、prepared registry、Coordinator 原图/Job 安装和 source 回执采用，不触发另一次成本选择，不创建第二安装器。 cache-only 提案保留当前 LP 尚未消费的 Stage 替换记录；成本重规划仍按原规则在采用已改写 LP 后清空记录。暂停时不记录/提交这轮未完成的 Stage 创建结果；兄弟分支不继续创建，原队列等待同一准入屏障。源 Stage ID 已消耗即不归还，native 身份预算仍由原查询 owner 单调签发。已经签发的 runtime 和原物化/Attempt 不撤销；未被采用的创建对象由原 registry close 沿原 cell 关闭/撤销。

缓存可能持有已创建但尚未提交的实际 Stage。registry 的 `replan_input(stage, source_cache)` 仅为这种边界接受原 context 中按 `stage.plan.canonicalized` 找到的同一 Stage；它仍逐项核实际 signed Exchange、runtime、outcome、reader、非失败和非撤销状态。普通输入继续要求真实 source submission 记录；compiler 持实际 context/cache probe 的 Roots，并在 Worker 准入后及安装回执处重核缓存选择、reuse 开关与原边界身份，不把 canonical 等价当作 native cut 身份，也不把 pending Stage 写成已物化。

已安装回执采用候选后，重新沿原 source Stage 创建/缓存命中/提交流程继续。拒绝只记该原 cut 与该实际缓存 Stage 的组合；恢复原已安装 PP，允许为该 occurrence 创建原 producer，缓存条目与查询级 reuse 配置不改，避免相同选择无穷申请或 source PP 偷换到另一个 native cut。没有 graph-admission backend、重规划关闭或首个真实物化围栏尚未出现时，同样保原 producer；这是现有 C++ 已安装 EP 与物化围栏适配，区别于 JVM 可以直接按缓存 Stage 的 Future 调度。后续 cache 选中别的实际对象仍能重新提案。失效恢复清除待决选择及旧拒绝；成功/失败/取消的原 action close 释放新提案与拒绝 Roots，原 registry/observer 保运行时收尾权威。

本包经用户明确确认扩大现有准入状态转换后实现，初始源码提交 `2f28e9556`，合并并发模块拆分 `5c2e81f8c`；occurrence alias/LP 记录交接随同完成。实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` ASPE.scala:585–642 的两次缓存选择、QueryStageExec.scala:200–220 的真实 Shuffle 与复用 outcome，以及 AdaptiveQueryExecSuite.scala:520–536 的 reuse 断言；项目实读原 action receipt/close、registry runtime/record/close、compiler 输入复核与 TreeNode transform 的 equal-copy 行为，并读取 reuse_exchange_and_subquery_test.cpp 的实际 fixture。未核读完整上游失败/取消 suite。未新增或执行测试、未编译或独立 review，无本包运行报告；仍需集中覆盖不同 cut 的第一次/第二次命中、未提交缓存 Stage、共享分支、同 cut 直接复用、首次无物化围栏、关闭优化、Worker 拒绝、缓存变化、失效/取消与 GC。mapper/split、特殊属性输入域及旧 CollectMetrics 断言不在本次新增支持范围。

### Mapper／split 输入域：下一完整工作包

当前取证基线 `240cb85a9`。`NativeAQEShuffleReadGeneration::select` / `read_range` 已把四种 source PartitionSpec 映射为半开 mapper×reducer 矩形；`PlanInput::shuffle` 已携带 Task-ID 排序 mapper 范围及 reducer 范围，原 Worker Shuffle 路径可以承接这些坐标。这个事实不证明 source candidate 已可采用：`PhysicalShuffleReadGroup` / `shuffle_read_analysis.hpp` 仍只证明完整 mapper 域下的连续 reducer 分组，`replay_source_shuffle_read_boundaries` 只合并既有 reducer Task。typed validation 的 MapRange 目前限定 probe 能力，普通 Shuffle 覆盖要求每个 reducer 的完整 mapper 域，且拒绝重复输入；不能只移除 source replay 的 mapper/split 拒绝分支。

拟议完整包扩展原输入合同及其证明，沿原模块实现，不新增 Worker 数据协议、Stage 类型、执行引擎或运行时输出权威。source compiler 保存四种 specs 的实际二维域、原 mapper Task-ID 排序及真实 read occurrence；原 plan 层区分独立 row/probe 覆盖与 Join 的联合配对覆盖，签发 typed 结果；master replay 从原计算模板生成对应 Task 输入/分区身份，并同步后续完整 mapper 域与 immutable Job definition；entry prefix/registry 保存原 specs 和来源围栏，source 回执/恢复消费同一已认证版本。mapper 序号绝不能当作 Task ID；改变后缀 Task 个数须继续保原 Result/source Job、冻结域、输入输出 schema 与现有取消/安装失败合同。

覆盖证明须区分两类语义。local／单侧 split 的矩形并集必须覆盖原输入不重不漏；普通 coalesced reducers 继续用原紧凑边界路径。skew Join 不能要求两侧 specs 相等，也不能把重复 partner 判成多读错误：按 source 顺序将左右 specs 配对，证明每个 reducer 的左右 mapper 配对空间恰好覆盖，并按 join type 限制可拆的一侧，避免 outer/semi/anti 重复产生未匹配结果。物理属性与本地计算能力仍由原 source ValidateRequirements／native fragment contract 判定；不能用放宽验证把本地不支持的计算签发为可执行。零 mapper、真实全零、被统计省略的空域分别证明；未知统计不等于空数据，不逐 cell 展开大矩阵。

固定上游已实读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShuffledRowRDD.scala:175–226 四种 reader 坐标、OptimizeShuffleWithLocalRead.scala 的 PartialMapper 生成与 OptimizeSkewedJoin.scala:100–190 的按 join type 分侧拆分和笛卡尔配对；AdaptiveQueryExecSuite.scala:258–282 的 local read 分区计数及 817–845 的 SMJ/SHJ join-type suite 入口。尚未核读完整用例和 MapOutputTracker preferred-location 合同，不能据输入矩形已有源码宣称 locality 或端到端 skew 已迁移。需要集中验非连续 Task ID、共享输入独立布局、不同侧分片数、配对重复/遗漏、零域、关闭规则、Worker 拒绝、输入失效和取消/GC。

用户已确认按固定 Spark 实现推进；不再将普通源码机制翻译／必要适配列为待确认阻塞。当前已写入共用 `execution::shuffle_partition_range`，严格按 ShuffledRowRDD 四种规格生成半开 mapper×reducer 区间；原 NativeAQE reader 与 candidate compiler 共用这一转换，不再各自解释规格。compiler 为每个真实输入记录原 mapper 基数及数值矩形，在既有输入围栏复核基数不变；坐标仍是排序域序号，不转成或冒充 Task ID。

`plan/shuffle_read_layout.hpp` 提供值类型覆盖证明：独立读取用矩形边界扫描证明覆盖不重不漏，Join 配对按 source 顺序检查两侧 reducer 域一致，再证明 mapper 配对空间覆盖，并显式限制可拆侧；空 partner 不能用空笛卡尔积掩盖 outer 未匹配行重复。存储只随规格数增长，不展开 mapper×reducer 块矩阵。普通 reducer replay 已消费独立覆盖证明，省略桶只能加入原实际 MapStats／零 mapper 证明的 padding。终端单键 Inner/Cross 与 LEFT/RIGHT OUTER SHJ 的 source 安装已消费该配对证明，见[终端 Skew Join](#aqe-terminal-skew-join)。

当前模块完成的是规格转换、输入域捕获/围栏与覆盖证明原语；完整 mapper/split Task 重放、真实 Join 类型到允许拆分侧的签发、后续 mapper 域重绑及 registry 恢复接线仍未完成，旧 mapper/split 执行资格拒绝保留。source LP/PP、Worker 数据协议和原调度／输出权威未改变。用户要求本模块收尾推送 main 后停下，后续接线不在本次停止前启动。未新增或执行测试、未编译或独立 review，无本模块运行报告；未验证任何新的运行支持范围。

### 共享 producer 的见证与消费位置

当前 native qualified reuse 在 `ReuseExchangeAndSubquery::apply` 中用同一个实际 Hash Exchange 加各 occurrence 的 Project/Alias 表达共享；一般 `ReusedExchangeExec` 叶子仍被 native preparation 明确拒绝。本次不扩展隐藏 child 的叶子遍历，也不增加 Stage 创建、缓存或调度权威。候选归一化已有按实际节点的 memo；cut 见证收集现在同样按节点身份只遍历一次，避免共享子图随消费路径重复展开和重复持有同一 producer 的 Roots。读取路径收集继续逐 occurrence 运行，保留各分支独立位置、输出身份和 read specs；不能把 producer 去重移到消费路径收集。

依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ReuseExchangeAndSubquery.scala` canonical-key 选择实际 producer/独立 occurrence 输出，以及 `AdaptiveSparkPlanExec.scala:585–642` 的源缓存/Stage 创建边界；实读 `AdaptiveQueryExecSuite.scala:520–536` 的 reuse 断言。C++ qualified native 模式使用共享节点与位置 Project 适配现有原生计算合同，不冒称通用 ReusedExchange 叶子已经可执行。本次仅消除同一实际节点的重复见证遍历，不改 canonical 等价选择，不合并不同物理对象；未编译、测试或独立 review，无本批运行报告。

### 主干编译组件的独立交付记录

以下为主干各组件在对应提交时的交付记录，其中“尚未接通/未验收”描述当时的组件状态。当前生产 Source 主链和运行证据以本节上面的端到端记录为准；独立 NativeSourceReplanCompilation/prefix 编译 API 的细分能力和限制仍保留，不能把当前普通 Hash 主链验证外推为这些 API 全部验收。


2026-11-26 下一完整主干包，按既定完整 Spark AQE 迁移目标推进。固定 Stage/父域是当前读区间修订的实现限制，不能作为目标架构约束：下一不可变版本可以重新降低尚未启动的后缀，保已物化输出、已派发 Task 契约和原状态权威。此方向已明确，无需再次选择架构方向。当前先完成下面的执行版本安装内核源码；候选输入边界和临时编译亦已有源码；真实前缀合并已有编译期模块，普通 reducer 规格重放已有编译期源码；mapper/split 域、registry 版本入口的 live 回执消费和 source 采用仍未接通；NativeJob/Coordinator 安装交接已有源码，不将这些组件存在作为完整能力。固定源仍为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。

**执行版本安装内核（2026-11-26 `5d27c295e` 已发布 main，未验收）。** SourceAdaptiveRevision/AdaptivePlanRevision 增加明确退休域，SourceReplan 使用独立候选类别，不冒充 Coalesce；原四类候选仍走固定图合同。AdaptivePlanState 按当前 immutable base 认证增删域、已选中输入、未声明 Stage、原 cut/结果 schema、完整 source 围栏和新 Stage 身份；累计退休 ID 在后续版本不得复用。ValidatedAdaptivePlan 携带私有签发的 graph 标记、base 与退休域，prepare 阶段预建 ID 集，commit 沿原双围栏及限额发布。

DAGScheduler::replace_unstarted_graph 对所有修改/退休现有 Stage 核 Waiting、round0、无 TaskSet；Result 亦须从未提交。它预建新增/修订域和拓扑顺序，保其它 Stage 的状态/轮次及定义，原输出/Job 安装 callback 成功后才以无额外分配的节点合并和 swap 切换；安装异常仍终结查询，不新增回滚承诺。submit_ready 在 prepare 改变 graph generation 时放弃旧 Stage 引用和旧 required/order，立即按新图重新检查；可选准备的旧 deadline 提示不泄漏到已退休图。

StageOutputTracker/OutputTracker/MaterializationState 的对应入口预检 pending/selected/ready 数据、保实际完整 prefix 的共享选中对象和 generation，拒绝退休 ID 再入，重建原 Shuffle 注册并保原 Result header/schema。未启动空 Stage 可以作为新版本中的真实零 Task 域，不伪造 Attempt 或结果。原 Task-only API 保持原边界。Coordinator 已按私有证明的 graph 标记选择对应 DAG/输出安装入口，并在同一 callback 更新 NativeJob；原 source 工厂尚不会提交新类别。后续必须将候选 native lowering、registry 的同版本见证及 source 采用/回执接到该完整内核，不能提前删除 validate_reoptimized_plan 的拒绝条件。

本内核的原生图替换是 ASPE 在物化后选择新 PP 并创建后续 Stage 的 C++ Coordinator 边界适配，未改变 Spark Stage 创建职责或修改运行中 Stage 的 parents。实读固定 DAGScheduler.scala:764–802 按真实依赖/可用 Shuffle 求 missing parent 的片段，以及已记载的 ASPE 完成/replan/create 源码；未核读全部上游新图恢复用例。按用户要求未新增测试、未编译/测试/review、未运行检查器，无运行报告；内核拒绝域、prepare 重入、零 Task、安装异常及与 Job/registry 的真实交接仍待集中验收。

**原 NativeJob 与 Coordinator 的版本交接（2026-11-26 `c31ec58ed`、合并交接 `b55f9e3b2` 已发布 main，未验收）。** SourceAdaptiveRevision/AdaptivePlanRevision 同版本携带 graph-free NativeJobCompilation。NativeJobExecution::replace_unstarted_plan 核 exact installed/base、当前输出作用域及候选 definition 的原验证证据；保所有已实例化源 Stage 的分区域、坐标、原父依赖与 provenance 对象。未启动后缀允许替换，退休源 Stage ID 不可再入；新 metadata 须覆盖实际 EP 域并具备唯一 Result、普通 Hash 绑定、闭合无环父域。Result 已创建/提交、已有 collection Job 或 prepared result 时拒绝图替换。新编译只提供 Stage 图与 definition；原 properties、listener/action 回调和已创建的 result observer 始终归原 owner，不重注册 action。并发 result I/O 以原子 shared snapshot 借用 compilation 的 Task 角色元数据；安装保原 metrics completion adapter/ledger，不重置成功去重历史，并重新校验新版本指标的唯一源 Task 角色。普通 read revision 同步推进 installed snapshot 而保 compilation metadata；before_begin/prepare_result 消费 exact installed snapshot，不能用旧版见证继续派发/交付。

Coordinator 对新 Stage 从候选 snapshot 取 TaskBase 并进行原 Worker 准入，不再要求旧图已有其 ID。graph 安装沿原 AdaptivePlanState 双物化围栏→DAG 预检→原输出/Shuffle 与 NativeJob→active_plan/TaskBase 发布；保原安装异常终结查询边界，无新增回滚承诺。退休域的 TaskBase 清除，旧 checked_stages 在改图后重置；日志允许触发准备的旧 Stage 被退休，以新版本声明的 consumer 记录安装结果。此分支已有调用方，但真实 source 编译器尚不发 SourceReplan，因此不宣称新计算/拓扑已实际安装。

本批实读固定 DAGScheduler.scala:764–802 的真实 Shuffle 父依赖/输出可用性、ASPE.scala:540–572 的 Result 延后创建，以及 DAGSchedulerSuite.scala:2689–2737 的共享 Stage/FetchFailed 重试片段、2884–2904 的直接 Shuffle 父域断言；本项目 native_job_test.cpp:137–253 的稀疏 Task、零 Result、同一 Job 和选中 Attempt 恢复断言。采用已启动 Stage 的原对象与可用性权威、最终结果域在实际启动时冻结；EP 安装和 graph-free provenance 为现有 C++ 调度边界适配。未核读完整上游用例，未新增或执行测试、未编译或独立 review，无本批运行报告。

**候选输入边界与编译（2026-11-26 `5b2062ed6` 已发布 main，未验收）。** lemo_entry 的 native_source_replan.hpp/.cpp 提供外部 revision driver 持有的 NativeSourceReplanCompilation。registry 新增 validate_replan_base/replan_input：只认证已 claim、未关闭/未交接 Result 的 exact snapshot，以及实际登记的 Stage/runtime/outcome/reader；拒绝外来、退休和撤销见证。允许已登记但尚 pending 的 Stage 作为依赖边界，不把 pending 解释为物化完成。绑定仍取原始签发 Exchange 和真实 reader，不按 canonical equality 或名称寻找生产者。

编译器同时保 source PP、原 Session/registry、normalized Task PP 和真实 SQLPlanningRDD 的显式 Roots；原 source 输入节点、normalized 节点、Stage/reader 身份及每次读取的完整 PartitionSpecs 独立记录。共享同一 Exchange 不会因此丢弃不同读取节点/规格。按源 ReusedExchange 的位置语义，用直接引用/Alias 保 source occurrence 的 ExprId、类型、metadata/qualifier；只允许保守 nullable 弱化，annotations 与最终 output 身份重新证明，不做名字解析。普通节点按真实 children 位置复制，QueryStage 只以已认证原 Exchange 为 Task 编译边界，不递归编译其历史 publication 来冒认当前输入；原 native lowerer 仍会构造其原始上游的编译期定义，因此输出明确为 baseline/provisional，尚未裁去这些计算。

normalized PP 经原 native profile/物理要求校验及同一 backend 绑定，沿原 execute→SQLPlanningRDD→lower_native_rdd_execution 实际生成 typed 定义/Job provenance；每个原 reader 再从本次 lowering 取签发 binding，保存原域与临时域的对应。源、normalized 和最终 output ExprId 均复核，编译完成再次核 registry/输入。此模块没有另起本地计算器、读取用户行或派发 Job；只暴露临时 snapshot、graph-free compiled Stage 元数据和 owner-local 规划视图，不暴露可直接派发的 CompiledQuery/ResultAction，也不产生 SourceAdaptiveRevision。

**该独立交付时的指标身份限制。** 当时可见的 CollectMetricsExec 由临时编译器明确拒绝（后续接线见上方当前段）：Stage child 归一化会调用普通 make_copy 创建新懒注册 accumulator，而原 candidate 仍持有原观测身份。完整重规划包须成批交接这个身份后才能开放；不得借 native RDD snapshot 的 clone 适配推断候选归一化也已等价。已物化 QueryStage 内部历史观测不穿透重编。

**真实输入前缀合并与版本身份（2026-11-26 `9d22d986f` 已发布 main，未验收）。** native_source_replan_graph.cpp 的 merge_prefix 消费当前 base、原 Job metadata、已认证输入 cut 和执行 owner 提供的 frozen Stage 域，产出仍不可派发的 NativeSourceReplanPrefix。它同时遍历原 EP Task 依赖与原 source Job 父域，保留冻结域、输入 cut 及其恢复祖先；在临时结果反向遍历时遇到真实 cut 就停止，裁掉它的临时 producer 上游。cut 绑定逐项核真实 Stage/Exchange/port/shuffle、完整 schema 和 Hash 域，不按数字相等、SQL 文本或 canonical equality 猜测身份。尚 pending 的实际 source cut 可以作为依赖，不能由本模块宣称物化完成；live DAG 仍是尝试/冻结事实的最终核验者。

NativeSourceReplanIds 是外部执行 owner 持有的单调分配预算，以原验证过的 Job 初始化，并跨成功/拒绝提案保留已消耗 ID；新 EP Stage、Exchange 与 native Job Stage 分域分配，保原 query/header/Result ID，不代分配源 AQE QueryStage ID。合并器重映射后缀全部 ProducerPartition、input port、Shuffle read 声明与 Job 父引用；Task ID 仍只属于各自 Stage。完整共享 map 范围按当前前缀 Task-ID 排序域重新绑定，包含零 map 的 anchor0；不把临时 mapper 编号当成当前事实，不以部分 map 范围冒充完整读取。显式 mapper 输入仅在两个实际 Task 域完全一致时原样重绑定；需要域改写时明确拒绝，普通 native Hash lowering 原本使用共享完整范围。所有保留 Stage/Job provenance/父域直接沿原对象；新后缀用实际 fresh lowering 的 provenance，合并后重新取得 typed plan validation 和匹配 Job definition，并复核当前 registry 输入。退休域为本次未保留的旧非 Result Stage，其是否真正未尝试仍由原 DAG 安装围栏裁定。

source read 的每个真实使用位置记录从候选根开始的 children 索引路径；同一 read 节点在共享图中的多个使用位置分别保留。相同输出直接保原 Shuffle 输入，不为身份标记插透明 Project；只有真实输出身份变化才用位置 Project/Alias。原 SparkPlan.execute 的真实懒 RDD 给 normalized 输入签发身份，但同一 producer 的不同读取位置可以共享该 RDD，必须结合结构路径证明。显式 Roots 持物理节点和 RDD，input_rdd 只在原规划 owner 借用；未给 Task/Job/RDD core 新增受管图，无新增物化或逐行编解码。

本模块已有 compiler 调用接口，尚未由 source revision driver 调用；它输出前缀合并后的编译产物；普通 coalesced reducer 规格现已由下述 replay_reads 在 merge_prefix 返回前重放，仍未生产 SourceAdaptiveRevision、更新 registry 或开放 gate。原生输入域不满足所选物理要求时仍明确拒绝，完整域重放和源 receipts 继续属于同一主干包。实读固定 ASPE.scala:301–345 的实际提交/完成事件、576–623 的真实子 Stage/复用边界、AQEShuffleReadExec.scala:250–263 的 lazy RDD/specs、AdaptiveQueryExecSuite.scala:520–536 的重规划后 Exchange 复用断言；本项目 source metadata 恢复夹具、native lowering 的 attach_exchange/shuffle_read/最终 source binding、原 Job capture 父域和 typed region 分区域校验。只采用输入身份、Stage 创建/复用及既有边界适配，未核读完整上游恢复用例；未编译、未新增或执行测试、未独立 review，无本批运行报告。

**读取位置到最终 Task 输入的编译证明（2026-11-26 `967b558f3`，合并 `85fac257d` 已发布 main，未验收）。** 候选编译器把上述结构路径交给原 native lowerer。locate_read 只沿真实 RDD inputs 位置与既有 Region.parents 走图：Union 使用实际分支 evaluation scope，Join 保实际左右输入角色，其它窄链跟随原区域边界。相同 producer/RDD 身份不因此合并读取位置；缺实际 Shuffle 消费域或角色歧义时明确拒绝。修正上一批为相同输出插透明 Project 的实现，因为现有 NativeJoinPlanningRDD::prepare 的 SHJ 及 Final 聚合依赖直接 Shuffle 输入；输出不变时保持源已有调用结构。

原 execution region 编译器增加纯内存 ComputationInputOrigin/PhysicalTaskInputTrace。singleton、窄链/Union 融合和 multi-output 合成在重排外部输入时，逐端口保原 computation、partition 和 native port；最终 Stage 编号发布后才输出最终 Stage/Task/port/read_group。该事实随实际端口重建产生，不用 fragment equality、字段名、原/新 Stage 数字相等或展开校验图反推。它不进入 Task 编码、运行时状态、选中输出或恢复记录，也不持受管图；普通编译产物消费后释放该暂存元数据。

NativeResultPlanBinding::source_read 按本次实际路径/输入 RDD 签发读取证明，并要求 exact validation 对象及完整执行定义仍匹配。候选编译器已是其消费者：每个输入保存全部真实使用路径和签发的最终 native_reads，含原 computation/port、原 reducer partition 及最终端口。mint 时复核实际 Task 存在、普通 Shuffle read kind、Exchange 与 read_group；调用时再核真实 RDD 身份，外来路径/reader/变更后定义不能复用。此证明供 source PartitionSpecs 逐 occurrence 重放；它本身不选择规格。下述 replay_reads 已是其 Task 域消费者。

固定来源实读 ShuffledRowRDD.scala:150–165 的规格到真实 partition 索引、UnionRDD.scala:27–43/77–105 的 parent RDD/partition 身份，以及已记录 AQEShuffleReadExec 的 lazy RDD/specs 和 AdaptiveQueryExecSuite 的重规划后 Exchange 复用断言；本项目 source compiler、NativeJoinPlanningRDD::prepare、validate_aggregate、原 Region 选择/融合/multi-output 及 native Union 的分支/重复值/replay 断言。上游机制保真实输入位置与 partition specs，这里实现 C++ 编译坐标交接，不新增 source 状态 authority 或任务执行算法。尚未核读完整上游 suite；按用户要求未新增或执行测试、未编译或独立 review，无本批运行报告。普通 reducer 规格重放已有后继编译模块；mapper/split 域与 registry/source 安装回执继续推进，原 gate 未开放。

**按 source 普通 reducer 规格重放（2026-11-26 `1fcb4c4d4`，合并 `9a57251d6` 已发布 main，未验收）。** merge_prefix 返回前调用 native_source_replan_reads.cpp::replay_reads，消费签发的 native_reads 和原 source PartitionSpecs。每个真实输入位置按本次 Stage/Task/port/exchange/read_group 与原 reducer 坐标匹配既有 certified read group；独立 Union 分支分别重放，共享 producer 的多个位置不按 Exchange 合并。联合输入须选择相同有效 reducer 布局并完整提供位置证据，不能只改 Join 的一侧。原始 singleton 规格是严格 no-op；mapper/split spec 当前明确拒绝，仍需原 native 输入域资格，未借数字 DTO 已支持四类规格推断完整 Task lowering。

Master 的 replay_source_shuffle_read_boundaries 只消费已选数值边界，沿既有 assemble_coalesced_tasks 重建对应 Task 输入，不读取字节统计或重选 coalesce 策略。单成员/未变 Task 原样保留，独立固定 Source 分支亦不被合并；多成员沿完整来源去重/合并同一 Shuffle 区间，保同一 native variant、原输出布局和 Task anchor。所有修改域属于新后缀，原保留前缀逐项比较不许改变。按基线拓扑处理多个 reader/writer 域，将后续完整共享 map 范围重绑当前 mapper 数量和排序锚点，显式引用只去重本次重绑后真正相同的块；不改无关输入或重新执行 producer。显式 Narrow 后继、部分 mapper 子域和无法表达的空显式 map 输入仍明确拒绝，不插新 Stage 绕过；普通 native Hash lowering 已在真实 Shuffle 边界间融合窄计算。原 typed validation 重新核验全部改动，opaque definition 与 snapshot/Job metadata 一同更新；没有重新编译 DuckDB recipe 或新增 Task 协议。

空域区分 `PartitionSpecs=[]` 的零 Task 和 `[CoalescedPartitionSpec(0,0)]` 的一个空 Task，二者只在实际 producer Task 域为零时成立。后者使用已有 typed empty Source 读取合同，清除该空输入的 dependency/read_group，不伪造 bucket 或 Attempt；其它输入不受影响。非零 mappers 但全零字节仍走 source 给出的普通完整范围，不能据行数/字节为零改成零 map。最终是否满足相应原生计算的输入/布局合同仍由 typed validation 裁定，不把源码已写当成所有空计算已验收。

Spark 还会省略实际零字节 reducer。原 source 规格逐项保留；只有当前真实已发布 MapStats（或实际零 map 域）证明所省略桶为空，adapter 才把它们补入相邻 native 区间，保 source 分区个数与实际输入行集合，同时满足既有完整 bucket 覆盖合同。非空桶、过期/缺失统计不能补齐。NativeSourceReplanPrefix.empty_reducer_padding 单列原 input、空桶和实际统计对象，**只是编译证据，不是输出可用性权威**；后续 live 提案必须重核实际源 publication/选中物化围栏，不能凭此缓存跳过 SourceAdaptiveRevision 的安装证明。

固定来源实读 ShufflePartitionsUtil.scala:80–105 的零 map/共同规格、233–304 的零输入省略与最少分区，以及 ShufflePartitionsUtilSuite.scala:265–306 对全零五 reducer、双 Shuffle 和中间/尾部空桶的断言；ShuffledRowRDD.scala:149–165/192–230 的规格分区与读取坐标，CoalesceShufflePartitions.scala:96–119 的联合规则输出。采用源已选规格与共同输入对齐；完整区间对已证明空桶的补齐、typed empty 和 native Task anchor 是现有 C++ 计算/验证边界适配。未核读全部上游恢复用例；未新增/执行测试、未编译或独立 review，无本批报告。当前只闭合普通规格的编译期交接，source driver 尚不调用合并器；registry 版本、source 采用/安装回执、mapper/split 输入域及不满足 normalized 原始物理要求的候选仍待同包完成，不开放 gate 或默认入口。

**候选最终 registry 绑定见证（2026-11-26 `55d2080c9` 已发布 main，未验收）。** merge_prefix 在普通规格重放后调用 bind_registry：保留域从当前 exact registry 取原 canonical Exchange、真实 reader 和已签发 derived alias；新域从本次 lowering 的真实 reader 取签发 binding，按本次 Stage/Exchange 映射重定位到最终图。编译器在归一化时保 source 原始 Exchange 与实际 normalized reader 的明确对应，不以 fastEquals/canonical equality 猜一个生产者。source alias 的输出 ExprId/类型/metadata 完整复核；复用保留 cut 时恢复原真实 output port，不能把临时 port0 当成当前 port。每个最终 Hash cut 必须恰好有一份与最终 schema、buckets、shuffle 和 native Job 对应的见证，同一物理对象不能被分配给两个 cut。

NativeSourceReplanPrefix.registry_bindings 只在原规划 owner 借用这些见证，并核最终 typed definition 与 Job validation 仍一致。Prefix 与 compiler 都是外部 owner 对象，canonical/source alias/reader 以显式 Roots 保活；snapshot、native Job、Task 和封闭 RDD core 仍不持受管图。registry 新的 replan_bindings 只导出当前版本的实际签发信息，不更新 Factory、runtime、outcome、registration、选中输出或 Stage。该产物尚不能直接作为新版本安装回执。

每个绑定另有 required 标记，按最终 native Job 从 Result 的真实父域闭包派生；正在执行但已离开新结果链的保留域仍有所有权见证，却不冒充必要 Result 输入。零 Task/typed empty 的真实 source Job 父关系也保留，不凭 EP 没有行输入就删去 source 依赖。这是不可变依赖描述，不是第二份就绪、尝试或物化状态。后续 registry 版本安装必须分别保留旧 runtime/registration/历史发布与当前 Result 所需闭包，再由原状态权威处理失效和释放。

固定来源实读 ASPE.scala:585–616 的两次真实 stageCache 检查和源创建点、QueryStageExec.scala:209–220 的 ReusedExchange 输出与共享 result/error，以及已记载 AdaptiveQueryExecSuite.scala:520–536 的重规划后复用断言；本项目初次 Factory、registry 原 derived alias/reader/registration、observer 同步与候选归一化/最终 Job 绑定。保实际对象与源创建/复用职责，不创建新 QueryStage、不占源 ID 或移交运行时权威。**源 stageCache 的候选预探测已有下述源码**；Stage 创建后的第二次缓存选择仍须与 provisional source 采用、registry prepare/install/回执共同接线，不能把 fresh binding 当成最终 source 选择。未核读全部上游缓存失效用例；未编译、未新增或执行测试、未独立 review，无本批运行报告，原 gate 保留。

**源 Stage 缓存预探测（2026-11-26 `901cdfb74`，合并 `2e75a357b` 已发布 main，未验收）。** NativeSourceReplanCompilation 接受原控制器的实际 AdaptiveExecutionContext，在普通 raw Hash Exchange 遍历 child 前按固定源 quick check 查询其 canonical key。缓存命中仍须由当前 registry 认证实际 Stage/runtime/outcome/reader，再作为输入 cut；其历史 producer 子树不进入候选归一化和新 Exchange 收集，不重编该子树。缓存未命中才继续原 fresh lowering。关闭 exchange reuse 时不要求 context，也不查询缓存；开启时 raw Exchange 缺真实 context 则明确拒绝，不能以空缓存替代真实源选择。

编译对象通过外部 Roots 保留实际 context、canonical key 及命中 Stage，并记录未命中；compile、merge/replay/bind 现有输入复核入口同时核捕获的 reuse 开关与每次缓存观察。观察发生变化时以 UnsupportedQueryExecutionPath 拒绝该临时候选，待 source driver 按实际状态重新准备；该记录不是物化完成、Attempt 选择或安装回执。pending 缓存 Stage 仍只是经认证的依赖；不由本模块把它标记物化。没有写 stageCache、创建 reuse instance、分配源 Stage ID 或发布输出。实读固定 ASPE.scala:585–616、QueryStageExec.scala:209–220、AdaptiveQueryExecSuite.scala:520–536，以及本项目 create_non_result_query_stages、AdaptiveExecutionContext、query_stage_test 中共享 runtime/outcome 与 publication 的断言。采用源的前置缓存查询及位置输出语义；native registry 认证和提案观察复核是本项目执行边界适配，未核读全部上游缓存失效用例。

本步尚无生产 driver 调用。源创建点第二次 cache_stage 可能选择不同 Stage，仍须在完整 source 采用协议中协调，不能靠此预探测跳过源创建/复用职责；缓存复核还须由 live driver 在 Worker 准入后、提交前消费。未新增或执行测试、未编译、未独立 review，无运行报告，完整包保持开放。

**registry 同版本元数据安装（2026-11-26 `d1d865803`，合并 `b8475ddcd` 已发布 main，未验收）。** install_source_revision 接受私有构造的 NativeSourceReplanPrefix 和调用方在原 Coordinator 安装回执后传入的 exact snapshot。先核原 registry/base、所选定义/Result 身份、普通 read replay 与匹配 NativeJob validation；保留 cut 必须仍为原 canonical Exchange/reader/shuffle/EP/port/buckets，新 cut 不能重用当前或历史 map 中的 ID。snapshot 参数是回执的元数据见证，本入口不自行证明 Worker 准入、DAG 安装或 source 已采用，也不替代原状态权威。Factory/maps/readers/derived alias/parents 与 required 闭包全部检查和分配完成后才在同一 owner 更新；原 State、原 query/output digest、runtime/outcome、registration、失效集、历史 publication 与 observer completion ledger 均不替换。

新版本依赖证据来自实际 NativeJob 的 parents，逐一核 source Shuffle 角色、Result/端口、EP Task edge、闭合性与全图无环，再从 Result 求 required 闭包并核编译见证。零 Task EP 缺少 Task input 时仍保 source Job 的真实父关系；图遍历使用显式容器，不递归展开深链。Result handoff 从“访问所有当前绑定”改为与该版本 required 集逐项相等，并核真实根前沿；不再参与结果的运行/冻结域仍由原 owner 持有，不被冒认为必需输入。初始旧路径仍沿原全部绑定与固定图合同；source Factory 接受普通单桶 Hash，legacy 可选 coalesce Factory 仍保原多桶资格。

旧 Factory 仅作为 traced 历史身份保活；旧 mapper/reader、runtime 和登记 cell 继续留在同一 State，退休 cut 不能经当前 binding 再创建 runtime，迟到退休完成不转发为当前 source 决策。未完成 cell 在原 observer close 中失败/关闭并 revoke；保留域沿原 generation/invalidation/reader fence 恢复。没有复制选中输出或重建 listener/action，也未给 sealed NativeJob/Task/RDD 增加受管对象。当前仍没有生产 driver 调用；完整包还须在原 Worker 准入和 master commit 前准备必要源见证，消费真实安装回执后更新 registry 并采用 source PP/LP。安装异常仍沿原终结查询边界，不增加跨 owner 强回滚承诺。

固定依据实读 ASPE.scala:585–623 的源创建/两次复用、QueryStageExec.scala:190–220 的实际 Shuffle 与共享 publication，DAGScheduler.scala:764–802 的真实 dependency/可用 Shuffle 遍历及既已读取的 AdaptiveQueryExecSuite 复用断言；项目 NativeJob::replace_unstarted_plan、registry 完成/失效/close、Result handoff 与 native_aqe_rdd_execution_test 拒绝未安装 Result 的断言。采用源依赖/复用与 publication 身份，版本绑定元数据是原 C++ Coordinator 边界适配；未核读完整上游取消/恢复 suite。未编译、未新增或执行测试、未独立 review，无本批运行报告。

**编译产物尚不是可安装图。** merge_prefix 已提供真实 cut 替换、版本 ID/退休域与匹配 Job baseline；普通 reducer 的 Task 域重放已接到合并器；mapper/split 输入域、合并器 live 接线、registry 安装入口的真实回执消费及 source 采用尚待后续同包接线。原 producer 定义仍存在于未合并临时图中，不能直接运行而重算其输入；合并后的产物仍不能越过实际 registry/source 安装证明。normalized 原始域不能满足源所选布局的物理要求时，当前以 UnsupportedQueryExecutionPath 明确拒绝，仍需完成相应 native input-domain lowering，不能以忽略 source 规格、另插无依据 Exchange 或回退原图冒充完成。未接到生产 gate，不宣称已安装新计算/拓扑。

固定来源实读 Exchange.scala:43–84 的 ReusedExchange 输出 ID、RDD 委托及分布/排序重映射，AQEShuffleReadExec.scala:250–263 的真实 Stage Shuffle/PartitionSpecs 读取，ReuseExchangeAndSubquerySuite.scala:29–65 的实际 producer 复用身份断言；并读本项目 exchange_test 的 output/partitioning/ordering 映射断言和实际 registry/lowering/SQLPlanningRDD/后端绑定调用。采用原 source 读取节点和生产者身份语义。Spark 翻译链路显式开启 Exchange 复用时，两个带有 `RepartitionByExpression` 逻辑链接且规范化后相等的普通 Hash Exchange 可以共享同一个生产者。位置 Project 保留每个消费者的输出属性和逻辑位置，AQE 据此将每次引用接到实际物化 Stage。未核读完整上游 suite，未新增或运行测试、未编译或独立 review，无本批报告。

**实际断点。** NativeAdaptiveSparkPlanExec::validate_reoptimized_plan 允许当前图中的实际 QueryStage，但对新 Exchange 抛 InvalidAQEPlanException，并要求展开后的 Task 计算与旧图 fast_equals；因此 EmptyRelation 等真实计算改写也会拒绝。原 ASPE.re_optimize 已执行统计失效、AQEOptimizer、SparkPlanner、preprocessing/preparations，replan_and_adopt 保持源成本比较；问题在候选图到 native 执行的交接，不是还缺一次 optimizer.apply。native_coalesced_revision 仅支持原 cut 上的普通完整 reducer 读取修订。原 metadata 边界断言实际覆盖空计算候选、新身份 Exchange 和规则异常时保持旧图且不分配新 Stage，这些断言是现有限制的证据，不能当成重规划计算已执行的证明。

**下游合同必须成包修改。** 原读域修订分支虽已有 changed_computations、Worker 准入和 selected materialization 的 prepare/commit 两次围栏，仍要求相同 Stage/header 集、保全部原 Exchange/table layout；原 replace_unstarted_tasks 入口也继续要求固定 Stage/父域。上述 SourceReplan 与 replace_unstarted_graph 是并存的新内核，Coordinator 已有条件安装分支，source 工厂尚不产出该候选。NativeJob 已支持经验证的同版本 metadata 交接，候选合并器已生成经普通规格重放的同版本 metadata；最终 registry binding 见证已随产物生成，registry 的 Factory/父域版本安装已有上述入口，但尚无 live driver 消费真实回执；source 缓存采用仍未接通。候选、原 Job/registry 及实际 source 回执必须随同版本接线，不能仅让 master 内核接受新 Stage 就声明完整交接。

**完整实施包。** 保持现有 source cost/规则选择与 Coordinator 安装权威，按以下依赖实现同一个 native replan 模块，而非给 EmptyRelation、Join 分别开旁路：

1. 候选 PP/LP 的真实 source QueryStage 边界和选中物化认证；沿已有 native Task compiler 重新降低既有资格的计算。已物化 Stage 是实际带身份的输入 cut，不能按 canonical equality、文件名或行数冒认，不能重新执行其上游来代替复用。固定输入、输出 ExprId/Schema、原分布/排序与 reducer 坐标仍须证明。新 cut 只在真实 lowering 后获得身份。
2. 产出持有明确 base/candidate、未启动后缀、保留/新增/退休 Stage、真实源物化围栏、Task/Exchange/provenance 与 compilation 对应关系的版本化提案。候选计算及 Hash 拓扑作为同一完整图提交；不伪装为 Coalesce 决策。保原 query/action/Result 身份，未声明和已派发的执行域不得被改写；新增源 QueryStage ID 仍由原创建点分配，不能预占 ID 伪造已创建。
3. 扩展现有 SourceAdaptiveRevision/AdaptivePlanState 及原 DAG/OutputTracker/native Job 的兼容安装合同，使尚未启动的普通 Hash 后缀能增删 Stage、改变必要依赖和 Task 计算，并能安装真实零 Task 结果。保留物化、正在执行域、选中 Attempt 及健康输出；过期 base/物化、循环、外来 cut、输出 schema 改变与不合格 Worker 在提交前拒绝。保持现有准备/提交围栏、限额和安装异常终结查询边界，不承诺新增强原子回滚。
4. source 成本选择、候选 provisional 生命周期、native 安装回执及后续 source Stage 创建共同接线；拒绝时保最后已安装版本，成功后所有 reader/registry/Job 见证消费同一版本。失效、取消、迟到回执、Result 前后恢复和释放必须随同版本交接，不另设恢复/输出选择权威。原 EP/Task 编码能表达的内容直接复用；若确有编码缺事实，应在同包记录并版本化现有定义，禁止另建协议或逐值 serde。

首个完整执行域为已有 native 资格的纯读、普通 Hash 图（含无剩余 Shuffle 的空/本地结果），覆盖现有 PG 已绑定输入、Join/聚合/窄链；不是只接空结果或某一个 Join 特例。复用现有 source 算法，不扩 PG 解析/名字/star/View，不新增类型/UDF 策略、Broadcast/Range runtime、表提交、缓存/检查点或默认切换。Worker 计算、内存和 spill 始终归 DuckDB。新算法家族与上述运行时扩展仍归原 owner。

**来源、替代与验收。** 实读固定 ASPE.scala:330–355 的完成事件/错误收束与重规划入口、793–817 的 reOptimize，以及 556–568/639–647 的通用 Stage/Result 创建；本项目 ASPE.re_optimize/replan_and_adopt、NativeAdaptiveSparkPlanExec 原门禁、NativeAdaptiveRevisionDriver、AdaptivePlanState.prepare_source_revision/commit_revision、DAGScheduler.replacement_tasks、MaterializationState.replace_unstarted_tasks 和 native Job compilation/Stage 对应关系。已读 native_aqe_rdd_execution_test 的 rewrite/异常保守边界；尚未逐项核读上游所有新图恢复测试。最小兼容替代是继续拒绝新计算/新 cut，保持现在已安装图的正确执行，但它不能闭合完整 AQE 主干，因此不作为目标终态。此包按上述既定职责成包演进原安装合同，不把解除当前固定图门禁再次作为待选择方向；不能仅删除门禁而缺失新版本证明和完整安装/恢复交接。集中验收需覆盖真实物化→LP/PP 改写→新 native 计算/新 cut→同一 Job/Result 继续执行，多分支/共享、无拓扑变化与拓扑变化、空域、优化关闭、Worker 拒绝、安装异常和相关失效/取消/生命周期。按用户当前要求仍不编译/测试/review；当前只有安装内核、临时编译、前缀合并与 NativeJob/Coordinator 交接源码，尚无候选新图的完整真实交接或运行报告，T15/T29 保持开放。


<a id="collect-metrics-translation-design"></a>
## CollectMetrics 指标包与 Task 完成交接

本包对应源类、属性收集、原生聚合状态及 Task 完成回执。实现与断言已写入；按用户约束未编译、未跑测试，不能据此声称端到端验收完成。UI 依赖仍保留。

**固定源码与采用语义。** 已读取并按清单 SHA256 核验 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CollectMetricsExec.scala`、`AggregatingAccumulator.scala`、`AggregatingAccumulatorSuite.scala`，并读取同版本 `Task.scala::collectAccumulatorUpdates`、`TaskSetManager.scala::handleSuccessfulTask`、`DAGScheduler.scala::handleTaskCompletion/updateAccumulators` 相关正文（未审计上述调度文件全部行为）。

| 源码行为 | 翻译必须保留的约束 |
|---|---|
| CollectMetricsExec 的 output/partitioning/ordering | 透传原 child；AQEUtils 遇到此类继续向 child 查用户分布，不用节点名推断 |
| updater = copyAndReset，逐行 add，完成 listener 才 setState/merge | native 按 DataChunk 输入、DuckDB 更新状态；原批次及顺序直接传递。读取完一个批次不等于 Task 完成，不发布半成品；不移植 JVM row eval |
| excludeFromHeartbeat=true；register 默认 countFailedValues=false | 不在 heartbeat 暴露状态；失败/取消不能把本次未成功贡献加到用户指标 |
| isZero = buffer 未创建 | 无输入与 sum=0/count=0 是不同状态；value 的空输入默认值不能改变 isZero |
| copy/copyAndReset/reset/setState | copy 不共享可变状态；copyAndReset 保留定义并清空数据；setState 仅允许空目标或同一状态；重复 merge 是追加，**不幂等** |
| schema、resultExpressions、带 SQLConf 的 driver value/merge | 保留真实命名/类型/nullability；由 DuckDB 对状态求值和合并，结果表达式不在 master 另写解释器 |
| companion collect | 使用 AdaptiveSparkPlanHelper 穿过 AQE/Stage/子查询，并递归 cachedPlan；同名指标按源遍历的后项覆盖 |

**源码对恢复语义的限制。** Spark 不是“所有指标对逻辑 Task 永远 exactly-once”。固定 `DAGScheduler.scala:1920–1937` 对 ResultTask 仅在 active job 的 outputId 尚未 finished 时合并；其它成功任务直接调用 updateAccumulators。`Task.scala:212–220` 负责过滤失败外部 accumulator；CollectMetrics 默认不计失败值。新的 native 回执必须区分重复递送同一 completion 与不同成功 attempt，不能在 AggregatingAccumulator.merge 内偷偷去重。若选择只聚合当前选中输出、在重算后替换/撤回历史贡献，那是有意改变 Spark 的观测语义，需要单独确认，不能借“恢复正确”默认引入。

**实现与职责。**

- [CollectMetricsExec](../../modules/query/execution/src/collect_metrics_exec.cpp)保留 child 属性、命名指标 schema、懒注册 accumulator、reset 与 companion collect。BasicOperators 接 logical CollectMetrics；AQEUtils 按实际类型透传。原 accumulator 以关闭的 native lease 保存，不在 engine 状态里保留受管计划。
- [AggregatingAccumulator](../../modules/query/execution/src/aggregating_accumulator.cpp)沿原 AccumulatorV2 合同提供 copy/reset/setState、driver value、typed executor update 和 heartbeat 排除。native 完成候选是独立 TaskContext registry，不调用 NativeExecution 域禁止的 source register_accumulator。只有实际成功且未取消的完成状态允许收集；source Task::collect_accumulator_updates 由原始 accumulator 签发同类型 update。
- [指标编译](../../modules/query/spark_task/src/metrics.cpp)冻结三个已校验 native 程序：EXPORT_STATE 更新、combine_aggr 合并和 finalize 后的结果表达式。编译器复用三个已校验 TaskComputationBase 的规范编码，按同一状态 schema 分别核对更新、合并的输出签名，再由[协议层](../../modules/cluster/protocol/src/metrics.cpp)检查大小、嵌套与跨程序 schema 并生成一次定义摘要。指标定义在隔离连接编译，输入与状态采用不同 source port，保持外层业务连接的不可变 source 注册；每个聚合都须通过现有真实函数/状态资格证明；无输入列以私有 BOOLEAN 行载体保行数，纯常量指标用隐藏 count 状态标识观察到输入。不存在通用逐行求值器或自写聚合状态格式。
- [DuckDB 批次适配](../../modules/query/native_fragment/src/metrics.cpp)直接使用 engine 的 Global/LocalUngroupedAggregateState 与 UngroupedAggregateExecuteState，负责状态、内存和表达式运算。每个 NativeMetricsAggregation 实例构造时独立核验传入定义的摘要、解码并检查三个程序，实例内只复用不可变的程序描述。恢复计划时仍在实际连接中校验和绑定，聚合状态按原有生命周期单独创建。规划时使用具名 TRUE Filter，冻结精确 child path 和指标定义；restore 在源替换前校验路径，再于 Region 完成复制后、优化前装入透传 native batch operator。operator finalize 只记录不可变候选，不选择/发布 Task。
- [Worker Task](../../modules/cluster/worker/src/task_execution.cpp)在原 Task 完成边界前封存候选并写单行原生状态文件，未执行的指标标记有显式 zero 回执。文件复用 NativeBoundaryEncoder、完整状态/build 元信息与现有列式文件合同，和业务输出、Shuffle port、表写入布局分开。Worker 在原完成 listener、取消和注册围栏通过后才发布独立 metric artifact；释放仍由原 Task artifact 生命周期管理。
- [完成适配](../../modules/query/integration/src/metrics_completion.cpp)由应用侧 Job 编译捕获真实原始 accumulator，按每次 NativeJobExecution 创建独立 ledger。Coordinator 在原 result I/O pool [准备指标输入](../../modules/query/runtime/master/src/query/metric_inputs.hpp)。没有状态文件时直接借用原回执。有文件时，优先复用尚未发布的候选清单，若稀疏 Shuffle 已压缩空桶才另取完整副本，以便核验全部输出。每个文件仍按原序号核对对象键、字节数和摘要。合并准备结束或抛错时恢复远端路径，清理本次下载的文件和新建的空目录。原成功/注册围栏内只做非阻塞版本检查和状态交换，冲突重新在该结果池准备。它不改变 Coordinator/OutputTracker/Worker 的准入和选中输出权威，不新增执行阶段。

**回执、恢复与兼容。** Task103 封装完整指标定义与严格一致的普通 Task 编码，protobuf 的定义缓存亦保留标记；旧 Worker 明确拒绝，legacy 回退保留同一合同。ResultManifest 增加独立 metric 列表；legacy 使用带版本外层封装，protobuf 使用 typed 字段。候选数量、定义摘要、原输入宽度、程序长度、状态文件 SHA/字节数及实际输出一并校验；不得用 advisory heartbeat 代替完成回执。重复投递同 query/Stage/task/attempt 的相同 receipt 不重复合并，冲突回执拒绝；ResultTask 以逻辑 output 完成身份去重，非 Result 成功重算保留追加，不撤回旧成功贡献。native scheduler 未新增推测执行能力。driver 状态 merge 的非致命异常按 Spark updateAccumulators 记录后跳过该 accumulator；认证、身份、文件损坏仍拒绝回执。

**固定 native 来源与适配差异。** 已核验现有 DuckDB **2.0.0** 归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，读取 physical_ungrouped_aggregate.cpp 的 Sink/Combine/Finalize、state 头、LogicalExtensionOperator 和 ColumnBindingResolver 对应正文。[patch 0016](../../patches/duckdb/0016-export-ungrouped-metrics-state.patch)仅导出现有 state API，进入原依赖 recipe；本轮未准备/构建依赖。JVM 的 InternalRow/UnsafeProjection 适配为 native DataChunk，原聚合状态资格及函数限制继续有效；不是全部 Spark imperative/typed aggregate、分区相关非确定表达式均已取得 native 等价证明。未审计 DuckDB 全部 aggregate export 测试或 Spark 调度器全部行为。

**原生提前消费的资格边界。** 固定 [Spark limit.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 的 BaseLimit/CollectLimit 使用 iterator.take/slice；TakeOrdered 的已排序多分区候选也可 take。它们可能只消费指标节点产生的部分批次。当前 native tap 按 engine 批次更新。直接相邻、同一 Region 内的正数 LocalLimit 在 lowering 时将同一 accumulator 的观察点置于 DuckDB Limit 输出，按各分区裁剪后的批次更新；PP 树和成功 Task 完成回执保留原合同。嵌套指标、跨实际 Region 输入边界、LIMIT 0、GlobalLimit、CollectLimit 和 TakeOrdered 仍使用既有提前消费门禁；检查遇到真实 Shuffle/Broadcast Exchange 才停止，允许独立物化上游 Stage。新增断言覆盖每个分区只交付一行时的指标计数与求和，以及 LIMIT 0 拒绝，未编译或运行。

**断言依据与验证边界。** AggregatingAccumulatorSuite 的空聚合、copy/reset/setState、重复 merge 追加和 Task/DAGScheduler 的计数合同作为独立依据。[native_rdd_test](../../modules/engine/duckdb/tests/native_rdd_test.cpp)增加真实 Range 流水线在规划 heap 关闭后的 count=6/sum=15/avg=2.5、组合结果、属性透传、全 NULL 与空默认值、copy/reset/重复 merge、版本冲突、编译连接/source port 隔离、定义拒绝及上游指标/有限 Limit 拒绝；[native_rdd_execution_test](../../modules/query/integration/tests/native_rdd_execution_test.cpp)增加固定含 NULL/重复输入的 count=6/sum=90/avg=22.5、本地 Task103/legacy/protobuf 往返、重复投递/成功重算/ResultTask 身份及注册 Worker 完成链；[task_context_test](../../modules/query/rdd/tests/task_context_test.cpp)增加成功前不可见、失败/取消不可收集和封存后拒绝写入。task_result_metadata_test另补 typed metadata 的 zero 指标身份往返。以上均为已写但未运行的断言；缓存/子查询与同名覆盖需后续运行验收补证。未执行编译、runner 列表、注册检查、文档/模块检查或测试。

合并交互断言另在 [native_aqe_rdd_execution_test](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)核对临时重规划编译器对 CollectMetrics 身份交接缺口的明确拒绝；该断言未运行。


<a id="aqe-control-chain-audit-20261207"></a>
### 第五包默认控制链及恢复覆盖复核（2026-12-07）

本轮静态阅读当前Spark默认链及已有断言，未编译、运行、核验历史报告或重新审计完整固定上游AQE源码。原翻译批次中的“控制器/事件/安装未接”须按下面已接的限定native路径解释，其余策略/输入域不能因此升级为已支持。

| 环节 | 实际调用与状态边界 | 已有覆盖与剩余范围 |
|---|---|---|
| 物化完成 | AdaptiveSparkPlanExec.process_materialization_events drain实际事件，忽略退休outcome，发布成功/失败，错误进入cleanup；无pending replan时调用replan_and_adopt | query_stage_test已有Stage identity、成功/失败与阶段替换断言；网络场景覆盖选中输出/generation。未认证任意外部provider。 |
| 重规划与成本接纳 | replace stages→re_optimize→cost evaluator；更低成本或成本相同但结构不同才候选接纳，结构相等不因指针不同重规划 | query_stage_test覆盖更低/同成本、结构相等、真实planner错误传播；这属于现有Spark式cost合同，不能宣称已校准网络/CPU/内存收益。 |
| 候选等待安装 | native source defer pending PP/LP，installed回执前保持原executed plan；awaiting_plan_admission停止action推进，stage reuse另核实际registry/cache身份 | 原controller/Session/registry测试与网络拒绝场景继续复用；候选生成不等于已发布。 |
| Worker准入与图安装 | Coordinator的source prepare回调捕获exact active base，AdaptivePlanState.prepare_source_revision核实际materialization并调用admit/validate；install_candidate后才finish_source_revision回执 | 新图回执后重新开始原DAG遍历；普通read/rejection先完成同Stage fence再派发。源码不另建调度/输出权威。 |
| native采用与继续 | native revision finish核exact pending base/proposed；成功后重验input、安装registry及broadcast binding并bind candidate；resume_reoptimized_plan(true)才采用PP/LP，false保旧计划 | registry/LP/PP/实际图必须同一修订；提交后input失效报安装失败，不执行不匹配旧PP。未完整重审多对象异常原子性。 |
| 广播、连续修订与恢复 | source_broadcast_join_replan已有八mode，包括关闭AQE、接纳/拒绝、广播丢失修复、第二修订及live Broadcast保留/拒绝；另有source recovery与PG安装取消/abort场景 | 已读断言，不代表当前制品运行通过；不能外推skew/mapper-split/local-read/DPP等独立能力。 |

定位依据为 [ASPE](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)、[native controller](../../modules/query/integration/src/native_adaptive_spark_plan.cpp)、[revision driver](../../modules/query/integration/src/native_coalesced_revision.cpp)、[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)、[控制器夹具](../../modules/query/execution/tests/query_stage_test.cpp)及[网络夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)。PG shared branches的安装前取消、提交后取消、abort及Result保留/丢失沿原scripts/pg_spark_aqe.py和正式runner入口维护。

**第五包首轮出口。** 当前限定控制主链和恢复已有接线及断言，本轮没有确认可直接修复的主链缺陷。父AQE完整验收保留，原历史标题不再代表当前限定source路径全部未接。下一项按coalesce、动态Join、skew、local read、reuse、DPP逐策略核实际默认安装、规格→RDD/Task消费者及已有错误/关闭场景，先形成可执行策略矩阵，再确定首个确认缺口。已完成广播/连续修订网络场景直接复用，不因未运行本轮测试重复新增。


<a id="aqe-strategy-consumer-matrix"></a>
### AQE 策略与执行入口

判断 AQE 是否生效时，先区分准备阶段准入、规则执行、候选安装三件事。

- [读规划入口](../../modules/query/integration/src/native_read_planning.cpp)在尚无控制器时记录 `source_preparation_aqe_admission`。`configured`、`has_job_executor` 和 `aqe_enabled` 同时满足后，还要检查具体物理计划与缓存运行时才能得到 `eligible`。这条记录只说明准备阶段的资格。后续独立的 source Hash 路径另查读写模式、控制器、固定终端计划和 Hash 入口条件。表写入编译要求静态执行策略。
- [AQEOptimizer](../../modules/query/execution/src/adaptive/aqe_optimizer.cpp)使用会话提供的 SQLConf。它依次组装空关系传播、动态 Join 选择、消除 Limit、单行计划优化及用户运行时扩展。动态 Join 选择执行一次，其余批次按构造时捕获的迭代上限求固定点。`spark.sql.adaptive.optimizer.excludedRules` 单独按规则名排除，并移除因排除而变空的批次。原本为空的扩展批次仍保留。
- 规则产出候选后，还须校验读域、输出属性和物化代次，并核对安装回执。有效输出与恢复权威见[自适应修订合同](../design/planning/adaptive.md)。下表列出源码和具名夹具覆盖的入口，运行结论按各自制品和用例限定。

| 策略 | 已接入的执行入口 | 剩余边界 |
|---|---|---|
| Coalesce | Source graph 安装普通连续 reducer 区间。Prepared AQE 接受完整普通 reducer 序列或一个完整输入组。 | 多组 prepared read 仍需证明分区覆盖与消费端对齐。 |
| 动态 Join | [逻辑提示及生产消费](#动态-join-的生产消费与验收)使用实际 Shuffle 统计，候选经现有 source graph 安装。 | 已有阈值、稀疏 build、广播改写和恢复断言。其他 Join 类型与算法组合仍需分别验收。 |
| Skew Join 与 Rebalance | [终端单键 SHJ](#aqe-terminal-skew-join)安装配对读域。[终端 Rebalance](#终端-rebalance-热点拆分)安装单输入拆分，并可在既有条件下[供给新 Hash writer](#source-graph-矩形读取供给新-hash-writer)。 | 多输入及其他下游消费者仍须确保完整读域和合法输出属性。 |
| Local Shuffle Read | [终端广播 Join probe](#aqe-broadcast-probe-local-read)与已支持的矩形读入口使用实际选择的 mapper 范围。[Worker offer](#shuffle-读取位置偏好)按选中 mapper 的进程身份给出位置偏好。 | 保留远程读取和原恢复路径。终端 Inner 和带等值键的 Cross 支持两个广播 build 方向，LeftOuter 与 RightOuter 已接各自的保留侧 probe，普通 LeftSemi 与 LeftAnti 已接左侧 probe。其他 Join 类型及多层后缀尚未覆盖。 |
| Stage / Exchange 复用 | 已选生产者的身份、输出位置和当前 registry 均参与准入。已物化 Broadcast 可以保留到后续修订。 | 复用受实际发布和安装回执围栏约束。 |
| 自适应子查询复用 | [终端标量复用](#aqe-prepared-scalar-reuse)沿同一 AQE context 收集并共用自适应子查询。 | 跨子查询 Exchange 复用仍待接入。 |
| DPP | [V2 connector](#dpp-与缓存-querystage-的生产消费者)消费已完成的 IN 谓词。受管 Iceberg 支持固定快照上的单 INTEGER 或 BIGINT identity 分区与普通 Inner、LeftSemi BHJ 的同类型直接等值键。 | 其他分区类型、Join 和 connector 需要分别认证。 |
| 缓存 QueryStage | [冷填充及回执](#dpp-与缓存-querystage-的生产消费者)沿原 RDD 和准备作业交接，封存世代可供热阶段完成及统计接纳。 | 显式共享原生宿主支持跨查询热读。默认 PostgreSQL 缓存命令尚待接通。 |

定位入口为 [ASPE默认组](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)、[AQEOptimizer](../../modules/query/execution/src/adaptive/aqe_optimizer.cpp)、[Session供给](../../modules/query/integration/src/native_read_session.cpp)、[prepared读域](../../modules/query/integration/src/native_read_adaptive_preparations.cpp)、[source driver](../../modules/query/integration/src/native_coalesced_revision.cpp)、[规格范围捕获](../../modules/query/integration/src/native_source_replan.cpp)和[普通Join资格](../../modules/query/spark_task/src/native_rdd_planning.cpp)。本页旧节“规则默认未安装”的标题若指通用ASPE装配已不完整；其native消费者/输入域未接部分仍保留，具体判断以本矩阵限定范围和原owner源码依据为准。

<a id="aqe-mapper-split-consumers"></a>
#### mapper/split 执行消费者核查

四种规格的值复制与半开 map×reducer 范围校验已在 [ShufflePartitionSpec](../../modules/query/execution/include/lemo/execution/shuffle_partition_spec.hpp) 实现。固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffledRowRDD.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala) 实读 getPartitions、getPreferredLocations、compute，四类规格分别传递原 mapper/reducer 坐标给 Shuffle reader。Lemo 用 Worker EP 承载数据执行，保留选中 Attempt/generation 权威。本轮未读到上游对应测试，未复核完整 FetchFailed 链，不能据此宣称完整迁移。

| 交接 | 当前源码事实 | 已确认边界 |
|---|---|---|
| 规格→普通 RDD | NativeShuffledPlanningRDD 把 specs 复制给 [NativeShuffledRDD](../../modules/query/spark_task/src/native_rdd_core.cpp)；其构造和分区要求完整连续 Coalesced reducer 覆盖 | mapper/split 在普通 RDD 构造即不合格，并非只差配置 |
| 规格→选中输出切片 | [NativeAQEShuffleReadRDD](../../modules/query/integration/src/native_aqe_shuffle_read.cpp) 可为四类规格生成分区，generation.select 根据实际 mapper slots 选择 producer 身份和 reducer 文件；撤销后拒绝消费 | compute 明确要求现有 Worker EP lowering，preferred locations 亦要求真实位置 tracker；切片存在不等于 Task 已执行，也不能承诺本地放置 |
| source 候选→Task 读域 | [source replay](../../modules/query/integration/src/native_source_replan_reads.cpp) 的 ordinary_boundaries 对非 Coalesced 显式抛 UnsupportedQueryExecutionPath；仅完整普通覆盖及当前统计证明的空桶补齐进入 replay | 此处是 source 路径明确缺失的消费者。不能删检查后直接把 mapper 范围当 reducer 边界 |
| Task 修改→输出布局 | [native replay](../../modules/query/adaptive/native/src/shuffle_reads.cpp) 按已认证 read group 的 reducer boundaries 合并 Task，并保护 retained prefix；已有 map 子域重绑定检查 | 现有协议/矩形完整性工具不等于任意 mapper 子域的 Task、下游布局和恢复已接通；需逐个能力证明 |
| 双输入 Join | [Join 资格](../../modules/query/spark_task/src/native_rdd_planning.cpp) 要求两侧完整连续 reducer 覆盖、相同区间，并限制普通非 skew Join；[布局工具](../../modules/query/plan/include/lemo/plan/shuffle_read_layout.hpp) 已有 complete_shuffle_join_layout | [终端 Skew Join](#aqe-terminal-skew-join) 使用双侧配对覆盖。其他 Join 形态和下游读仍待接线。 |
| 准入、安装、恢复 | prepared services 仅准普通桶或一个完整组；coalesced revision driver 只接连续完整 Coalesced；source replay 也保守拒绝 mapper/split | 当前安装/拒绝和 generation 失效链可复用；尚无本轮核实的 mapper/split Task 安装后丢失修复证据 |

已有 native_aqe_rdd_execution_test 的非连续 mapper TaskId 场景，证明当前 coalesce 后 selected_inputs 使用已接纳 mapper 域并仍认证原 lowering dependency；该断言不能算作 PartialMapper/PartialReducer 执行验收。本轮只读相关断言，未运行。

<a id="aqe-round-robin-prerequisite"></a>
#### RoundRobin Shuffle 前置包

前置包的源码接线覆盖多分区、无键且未指定分区数的 REPARTITION，使用原 Native RDD/Task lowering 和 Worker 输出，运行验收待完成。首批以 AQE 关闭的普通执行为边界。AQE 的独立 Exchange 准备入口已在下述 Local Shuffle Read 包内接入根 RoundRobin，运行验收待完成。单 Hash source AQE 入口要求分组 Final，无法覆盖本场景。入口依据见 [Exchange 准备](../../modules/query/integration/src/native_read_adaptive_preparations.cpp)和[单 Hash source AQE](../../modules/query/integration/src/native_adaptive_plan_services.cpp)。

固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffleExchangeExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala#L354) 使用稳定 mapper 分区身份决定起点，逐行轮转。多分区在启用 `sortBeforeRepartition` 时先做分区内排序，关闭排序时标记顺序敏感。首包须证明补算保持逐桶内容，沿用 DuckDB 的 Task 内计算与现有 Attempt/选中输出权威。Lemo 由现有 Worker Task 在 DuckDB 内按所有输出列做 ASC NULLS FIRST 排序，使用稳定 Task ID 派生起桶，以独立桶号向量交给原 Parquet writer。首批准入有符号整数、布尔和无排序规则的 VARCHAR；其它类型保守拒绝。Task114 参与 Worker 能力准入。Spark 的 [SPARK-35650 用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L2072) 验证同类 REPARTITION 能在后续 AQE 采用 Local Shuffle Read。上游测试未运行。

前置包以 AQE 关闭时的真实 Worker 执行为出口，核对分区数、含 NULL 和重复行的结果多重集、输入顺序改变后补算的逐桶结果，以及既有 Gather/Hash/Range 路径。通过后复用同一个生产入口验收下述 mapper 读取包。带键分区、倾斜拆分和 Worker 位置偏好另行处理。

<a id="aqe-local-read-minimal-design"></a>
#### 单输入 local read 最小方案

首批源码接线落在 prepared Result 路径，运行验收待完成。根 RoundRobin 通过原 Exchange 准备发布统计，默认阶段规则所选的两类 mapper 规格通过真实 Stage 与 native reader 绑定。终端 Result lowering 直接按规格构造 RDD 分区、Task 和共享读矩形，复用原准备动作与最终 Job 的输出权威。首批限定一个已物化 Shuffle 输入、无必需分布或顺序、直接产出 Result 的未执行 RowLocal 后缀。资格须同时查实际 PP、RDD、fragment 和消费要求，不能只凭 RowLocal 枚举。保留公开 Schema、ExprId、NULL 性及结果多重集。Join、聚合、Window、Limit/TopN、表写入及后续 Shuffle 保持独立范围。只消费原规则合法产出的 PartialMapperPartitionSpec / CoalescedMapperPartitionSpec，不新增并行度策略。

**固定上游依据。** 实读固定 Spark 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 OptimizeShuffleWithLocalRead.scala，以及 [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 中复用 coalesced/default 并行度、SPARK-35650 local read 和 SPARK-33494 用户 repartition 边界。保留原规则的 Shuffle origin、Single 排除、并行度算法与物理要求校验。未运行上游测试，未审完上游恢复套件。Lemo 仍由 Worker DuckDB 执行；实际本地放置和性能收益须另有 tracker/调度及测量证据。

| 交付部分 | 最小改动与不变量 |
|---|---|
| 编译期请求 | prepared Result 直接消费原 AQEShuffleReadExec 的 mapper 规格和实际 Stage 绑定。原 source 后缀重放继续使用 reducer 边界，不参与此入口 |
| 完整读域 | complete_shuffle_read_layout 证明所有非空 map×reducer 单元恰好一次覆盖。拒绝越界、重复、遗漏和不支持的混合规格。slot 映射当前 producer 的 Task-ID 排序域，anchor 使用真实 TaskId；分别认证原 lowering mapper 数和已接纳 mapper 域 |
| RDD 与 Task | 复用 NativeAQEShuffleReadRDD 的不可变 specs、分区及 generation 切片能力，保留普通 NativeShuffledRDD 的完整桶合同。从真实 row-local 模板生成每个 spec 的 Task，使用现有 SharedShuffleRead 的 map_begin/map_end/bucket_end 和 producer.partition；核至少一个真实默认候选可达生产消费者，不能只加孤立 helper |
| Result 与属性 | 同步重建 Task、Result 分区、validation、native_job 与 PP/RDD 分区数证据。不冒用原 reducer Hash 保证，也不随意覆盖 Spark 已证明可保留的上游分区属性 |
| 安装与恢复 | 复用 exact base/source/pending 和 Coordinator 回执，只改未执行后缀，保 producer/retained prefix/选中 Attempt。逐段核共享输入解析、FetchFailed 精确块身份、补算后 generation 重绑定、取消及旧回执围栏。不支持候选保留旧计划；身份损坏仍报错。需要改变核心恢复语义时先讨论 |

现有 prefix merge 明确只接完整 provisional map 域，所以 mapper 请求应在导入实际 source 域后回放，不能把部分 provisional 范围按总数缩放。SharedShuffleRead 与 PlanShuffleDomains 已有 mapper 坐标/anchor 校验，尚不能据此宣称 Worker 与所有恢复消费者已验证。实际本地位置偏好继续独立，不作为本包完成条件。

**实施及验证出口。** 同一行为包内完成编译期请求、资格证明、Task/Result 改写、source 准入、已有夹具及独立源码审查，不能先单独放开门禁。扩展 native_aqe_rdd_execution_test 的真实 source/Worker 场景，分别触发 advisory parallelism 大于等于和小于 mapper 数两类规格，核 Task 声明及独立 DuckDB 多重集结果；覆盖 NULL/重复、空桶、零 mapper 原路径、非连续 TaskId、关闭规则、用户 repartition 不适用、非法覆盖、安装拒绝、选中输出丢失修复、取消和第二修订。若真实默认候选无法到达限定后缀，先报告入口依据和最小范围调整。[现有准备执行夹具](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)包含两种 mapper 规格、规则关闭、矩形缺口拒绝、含 NULL 和重复行的结果断言。两类 mapper 规格各删除一个实际读取的选中块，核对原 Result 分区触发 FetchFailed、只重算对应 mapper 并重试消费。合并 mapper 规格还在真实 Worker 写出第一批 Result 后取消，检查 Worker 退场、TaskContext 释放和结果文件未发布。断言尚未编译或运行。

<a id="aqe-broadcast-probe-local-read"></a>
### 广播 Join probe 侧 Local Shuffle Read

源码已接入终端 Inner BroadcastHashJoin 的 BuildRight 和 BuildLeft，安装按实际 build 方向认证另一侧的 mapper 规格。运行验收待完成。复用固定 Spark 4.0.1 的 [OptimizeShuffleWithLocalRead](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala#L89)。默认阶段规则选择 probe 规格，已有按成本决定的广播转换仍负责 Join 选型。经真实广播 Stage 与物化 probe 认证后，现有 Result 准入用 MapRange 重放规格。完整广播端口、原计算、Stage 依赖和输出选择继续使用原定义。若 probe 经原生 Region 的逐行叶子进入，则校验该叶子唯一地馈入实际广播 probe 端口。未扩大 Worker 协议或恢复所有权。

Lemo 的源计划可以在 probe 的 Shuffle Stage 外保留一层列投影。规则允许穿过一层仅含输入列或输入列别名的 Project，保留原投影及 Join 键，仅替换其下的 Shuffle 读取。原生准入沿同一条件核对实际 probe；计算投影及多层投影保持原读取。规则场景由 `spark_local_shuffle_read` 执行；安装、DuckDB 结果对照和同一 Result 的选中块补算由 `native_aqe_projected_broadcast_probe` 执行。

[源 AQE 集成夹具](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)保留关闭规则和仅转换广播的对照，补上 probe 读布局采用、广播 build 保持、独立结果多重集及一个真实 probe 块丢失后的对应 mapper 补算断言。未编译或执行这些场景。BuildLeft 夹具另核对同一右侧 probe 的块丢失、单 mapper 补算与结果袋。Worker 位置偏好见对应章节。终端 LeftOuter 的左侧和 RightOuter 的右侧按相同证明安装 mapper 读取。新增夹具比较未匹配行与完整结果袋，并删除一个实际选中的 probe 块核对单 mapper 补算。固定 Spark 4.0.1 的 OptimizeShuffleWithLocalRead 根据 build 方向选择 probe，AdaptiveQueryExecSuite 的 SPARK-37753 覆盖外连接的动态广播改写。未编译或运行。多级 probe、复合源和后续 Shuffle 尚待接入。

带等值键的 Catalyst Cross 与 Inner 共享现有 DuckDB 广播 Hash Join，按实际 build 方向安装左或右侧 probe 的 mapper 读取。双 Worker 夹具覆盖两个方向、完整结果袋与选中块丢失后的单 mapper 补算。未编译或运行。

普通 LeftSemi 和 LeftAnti 从唯一的左侧 probe 读取完整 mapper 矩形，每个消费 Task 都读取同一份完整右侧广播。匹配与未匹配判定由原 DuckDB Join 完成。null-aware anti 使用其专用执行契约。双 Worker 夹具分别核对 semi 和 anti 的结果袋、原广播保留及选中 probe 块丢失后的单 mapper 补算。未编译或运行。 [Spark 的 probe 侧匹配](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala#L42)

<a id="aqe-terminal-rebalance-split"></a>
### 终端 Rebalance 热点拆分

源码接入无键 RoundRobin 和有键 Hash 的单输入已物化读，Result 支持直出及确定性 Project／Filter。无键和有键 `RebalancePartitions` 都可携带 Exchange 专属 advisory 大小。有键入口要求真实的 `REBALANCE_PARTITIONS_BY_COL`，沿用固定版本 [SparkStrategies](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala#L976) 的来源标记和 Exchange 专属 advisory 大小。沿固定 Spark 4.0.1 的 [OptimizeSkewInRebalancePartitions](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewInRebalancePartitions.scala#L34) 选择 PartialReducer 与普通 Coalesced 规格。沿用原阈值、逐 map 大小、无法拆分时保持原规格和规则关闭行为。Spark 的 [SPARK-35725](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L2087) 用结果对照和实际规格数验证拆分。未运行上游测试。Source 重规划和最终 Stage 优化可先后运行这条规则，已带分区规格的 AQE reader 保持原样，其子节点仍是实际 Shuffle Stage。

prepared Result 按 [ShuffledRowRDD.compute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L192) 将规格转为原 Shuffle 坐标，再按坐标证明覆盖并生成现有 Task 输入。一份规格生成一个 Result 分区，普通和热点桶的所有非空 mapper × reducer 单元恰好覆盖一次。既有调度处理块失效与精确补算。这条路径沿用现有 Stage、协议和状态权威。现有网络夹具添加选中 PartialReducer 时的 Task 数、矩形和结果袋断言，有键场景覆盖 Exchange 专属 advisory 大小、NULL 和重复键。无键 Filter 场景覆盖同一 advisory 覆盖后仍保留普通读桶与拆分桶，并由 DuckDB 对照过滤后的结果袋。本轮未单独复核前述 advisory、NULL 和 Filter 场景。`native_aqe_rebalance_rectangles` 独立验证终端有键 Rebalance 的 source 图重规划、默认拆分与关闭规则三个场景。下游 Hash writer 由完整矩阵单独覆盖。

<a id="aqe-terminal-skew-join"></a>
### 终端单键 Shuffle Join 热点拆分

固定 Spark 4.0.1 的 [OptimizeSkewedJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L58) 按侧判断热点，配对同一 reducer 的左右规格。Lemo 由现有 source 规则选择规格，安装时证明整个 mapper 对的覆盖，保留原规格顺序和原 Hash producer 身份。准入终端单等值键 Inner/Cross、LEFT OUTER 和 RIGHT OUTER SHJ，以及能编入同一 HashJoin fragment 的确定性 Project／Filter。单键 Inner SMJ 也可安装配对读域。其他 Join 类型和 Join 下游的 Shuffle 消费继续留在原路径。

[Source replay](../../modules/query/integration/src/native_source_replan_reads.cpp) 对 Inner/Cross 使用现有 format27／Task37 和 PartitionPairs。安装仍走 source graph 的选中输出栅栏，拒绝时执行原计划。Result 提交时逐对核对 source 规格和已安装读取，读取丢失继续由现有 DAG 补算。网络夹具包含规则关闭、实际安装、拒绝安装和选中块丢失四个场景，用独立 DuckDB 比对结果袋和检查双侧拆分数量。

终端单等值键 Inner／Cross SHJ 的 Result 若是一层列投影，原生回放可用真实 Result RDD 将两节点 Region 编译为一个 Hash Join 片段。在输入端口、输入与输出 schema 和原 Hash 契约一致后，仍用现有 format27／Task37 安装配对域。规则边界由 `spark_skew_join` 验证，Inner 的关闭、安装、拒绝、块丢失恢复以及等值 Cross 的安装由 `native_aqe_projected_skew_join` 验证。

显式 Catalyst Cross 带一个等值键时沿用 Inner 的两侧拆分、format27 与 DuckDB Inner Hash Join。无等值键的笛卡尔积继续由原笛卡尔积路径处理。双 Worker 定向用例通过现有 Session 扩展保留实际 Cross SHJ，并已核对投影形状、安装后的热点配对数和 DuckDB 结果袋。


LEFT OUTER 只拆左侧，RIGHT OUTER 只拆右侧。每个 Task 读取同一 reducer 的完整非保留侧，Master 在安装时核对这一约束和两侧 mapper 配对的完整覆盖。两种 Join 分别用 fragment 103／104 标明保留侧，均要求 Worker 支持 Task115。Worker 恢复原生 fragment 时核对实际 DuckDB Join 类型。Result 提交仍核对已安装读域，选中块丢失沿原 DAG 恢复。固定 Spark 4.0.1 的实现和测试分别覆盖拆分资格及配对、两种外连接的拆分数量及结果袋。[OptimizeSkewedJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L77) · [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L766)

终端单等值键外连接 SHJ 沿用列投影折叠，经原输入端口、schema 和 Hash 契约校验后安装 format103／104。两种外连接可用 `native_aqe_skew_outer_join` 独立运行，检查非保留侧完整读取、反向声明拒绝、残余条件下的未匹配行和选中块恢复。结果袋使用独立 DuckDB SQL 对照。

终端 Inner SMJ 同样按 reducer 和左右 mapper 范围生成配对。Source 保留两侧原局部 Sort 和其下的纯列投影，Result 的纯列投影可在验证输入端口、schema 和 Hash 契约后折叠入有序 Join。Worker 用现有 ordered Join 契约核对真实 Inner、输入排序键和输出排序，Task116 的 fragment 105 只允许终端配对。固定 Spark 4.0.1 在原两侧 Sort 下替换 Shuffle reader，验证 requirements 后采用候选。[OptimizeSkewedJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L178) · [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L766)

`native_aqe_skew_merge_join` 独立运行实际 SMJ 起步的双侧热点、选中块丢失和独立结果袋对照，并检查提交的物理计划仍持有两侧 Sort。Inner SHJ、两种 Outer SHJ 和 Inner SMJ 的单块故障场景共用恢复断言，核对 Result 发生 FetchFailed、恰好补算并选中被失效的 mapper、原 Result 只提交一次。该断言对应 Spark 的确定性普通 Shuffle 单 map 失效与重提交流程。 [Spark DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2042) · [Spark DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2686)

### Shuffle 读取位置偏好

MapRange 和 Skew Join 通过[现有 Master offer 路径](../design/master.md#shuffle-process-locality)使用当前选中输出的位置。完整 mapper 域按各 reducer 的选中块字节分布给出偏好。Skew Join 优先选择两侧共同偏好的 Worker，无交集时使用并集。远程读取仍沿用相同快照和恢复路径。运行验收待完成。

<a id="aqe-prepared-scalar-reuse"></a>
### Prepared AQE 终端标量复用

终端 Rebalance 或单个普通 Hash Exchange 上的 Project／Filter 可使用实际 SubqueryExec 的单列、两行上限标量子查询。Prepared services 用现有物理子查询和 ExprId 装配 PlanAdaptiveSubqueries，并通过同一 controller 的 [ReuseAdaptiveSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ReuseAdaptiveSubquery.scala#L34) 选取共享代表。Exchange 前缀完成后，现有独立收集 Job 只准备代表一次，复用节点由原代表读取发布结果，各标量仍保留自身 ExprId 和输出绑定。关闭复用后分别收集。准备失败沿原异常出口关闭待处理的 prepared action，SQLSTATE 仍由原标量收集处理。Exchange producer 内的标量、IN／DPP、子查询内部的自适应阶段与跨查询复用仍是独立范围。

固定 Spark 的 AdaptiveQueryExecSuite 的 Subquery reuse 及关闭复用分支已核读。Lemo 网络夹具加入重复标量的开关对照，断言收集 Job 数从两次降为一次、Result 保持结果袋。普通 Hash 夹具同时确认实际发布 Hash Exchange，Result 继续使用普通 reducer 读取。多行标量场景断言复用代表只收集一次，并在构造 Result 前返回 SQLSTATE 21000。未编译或运行。


### 动态 Join 的生产消费与验收

实际 Shuffle 发布进入 LogicalQueryStage 后，[DynamicJoinSelection](../../modules/query/execution/src/adaptive/dynamic_join_selection.cpp) 从该 Stage 的 MapStats 推导提示。JoinSelectionHelper 消费 NO_BROADCAST_HASH、PREFER_SHUFFLE_HASH 和 SHUFFLE_HASH，生成的候选由现有 source graph 安装链处理。核对固定 Spark 4.0.1 的 [DynamicJoinSelection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala)：advisory 与逐桶上限同时满足时才偏好 SHJ，已有明确 hint 优先。现有规则级断言覆盖小桶和稀疏区。网络夹具新增从实际 SMJ 起步的阈值开关对照，检查最终提交的 SMJ／SHJ、保持一次 Result 提交并比对结果袋。Inner 阈值对照可用 `native_aqe_dynamic_inner_join` 独立运行，核对两侧 Shuffle producer 保持原定义，允许 Result 列重绑定。同一网络夹具还补入稀疏 build 的广播抑制对照，核对已发布字节确实低于广播上限，并分别检查保留 SMJ 与组合提示转 SHJ。稀疏 build 的两种场景可用 `native_aqe_broadcast_demotion` 单独运行。普通 SHJ 保留执行后实际返回的原生输入 RDD，可接收实际 Shuffle reader 上的一层列投影。原生准入继续核对两侧实际 reader、完整配对的 reducer 域和精确 Hash 键。两侧 Shuffle producer 保持原定义，Result 可重绑定投影。

动态 Join 为普通 RightOuter 选择 BuildRight 时，原生执行接收同一 reducer 的两侧完整输入，由现有 DuckDB RIGHT Join 产生匹配和未匹配行。Spark 的 ShuffledHashJoinExec 对保留侧为 build 的 RightOuter 使用额外未匹配行输出并清空输出排序，Lemo 沿用原右侧分区属性与空排序声明。RDD 与双 Worker 对照夹具已增加源码断言。无 hint 的场景从实际 SMJ 起步，以发布的逐桶大小区分两侧，检查安装 RightOuter BuildRight、删除实际消费的选中块后的失效修复，以及包含未匹配右行的结果袋。`native_aqe_dynamic_right_join` 单独执行该场景，允许 Result 重绑定并核对两侧 Shuffle producer 保持原定义。 [Spark ShuffledHashJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala#L113)

对称的 LeftOuter 夹具交换两侧输入，使左侧低于动态 SHJ 阈值，并从实际 SMJ 起步。断言安装 LeftOuter BuildLeft，保留无匹配键和 NULL 键的左行，删除已选块后仅补算该 mapper，并对照独立结果袋。Spark 两种保留侧 build 共用未匹配行处理。未编译或运行。 [Spark SHJ 保留侧 build](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala#L110) · [Spark 动态 SHJ 用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L2153)

### DPP 与缓存 QueryStage 的生产消费者

本地 `pg_iceberg_master_scan` 通过 PostgreSQL 协议和受管 Iceberg 固定快照执行独立 DPP 开关对照。两组均返回同一结果袋，关闭时 Worker 打开 3 个探测文件，开启时只打开匹配的 1 个，Master 发布一个独立子查询键。后续三表 Join 回归一并通过，见 [SHJ 分区输入](rdd-core.md#双输入-shuffledhashjoin-的-native-rdd-与编译边界)。

独立 DPP 在固定 V2 扫描缺少逻辑大小且有已知行数时，仅为收益判断应用 Spark 的行宽估算。普通扫描统计仍按原合同发布。原生准备在独立 DPP 启用、Exchange 复用关闭时，先把动态谓词编译成已标记 DPP 的 IN 子查询，再运行既有物理准备；普通双 Hash Shuffle Join 由既有准备作业执行器收集去重后的键。扫描随后按该结果缩小固定快照文件域。新增 `native_independent_dpp_execution` 双 Worker 夹具对比策略开启与关闭，核对 INTEGER 和 BIGINT 的准备作业次数、最终文件域和独立结果袋。该双 Worker 用例已在本地正式 runner 通过。 [Spark FileScan](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/FileScan.scala#L182) · [Spark QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L534)

DPP 已有逻辑插入、普通与自适应物理改写，以及 DynamicPruningExpression 子表达式的本地编译。V2 物理计划将顶层动态裁剪谓词放入 [BatchScanExec](../../modules/query/execution/src/datasources/v2/batch_scan_exec.cpp)，业务过滤仍由 FilterExec 消费。扫描通过已有准备链读取完成的子查询成员，向声明 SupportsRuntimeV2Filtering 的 connector 下推字段或嵌套字段上的 IN，再调用 toBatch 重新规划输入。未准备的子查询拒绝执行，恒真裁剪沿用原输入，分区规划失败可重试并保留原 Batch 身份。计划比较沿 Spark 的谓词合取规范化处理，消除谓词次序和恒真标记对比较的影响。未接入的存储分区 Join 与报告排序分支仍按原边界拒绝。

独立 DPP 的探测键与子查询键须同为 INTEGER 或同为 BIGINT。扫描按实际列类型接收 IN 字面量，将 INTEGER 无损扩展为 64 位以比较 manifest 分区值。固定文件扫描在显式提供匹配快照的 INTEGER 或 BIGINT identity 分区值时，可消费 V2 的运行时 IN 谓词。过滤只缩小同一快照的有效文件范围，原目录、快照、Schema 和保留的文件出现次数不变。扫描以有效范围切分，RDD 与 Task 对该范围核对完整覆盖，全部排除时保留一个有类型的空输入。缺失分区值的文件继续读取。定向夹具覆盖文件子集、全空和不同扫描实例的隔离。元信息固定读取与现有广播派发裁剪共享该快照的 manifest 分区值。编译入口在启用 DPP、允许独立回退且关闭 Exchange 复用时传递经快照校验的分区值。原生读优化校验只接受直接位于该扫描上的顶层独立 DPP 合取，核对同类型整数键、扫描输出身份和声明的分区字段，并单独校验无外层引用的 build 计划。生产入口将同一个 Exchange 复用开关传给普通物理准备、AQE Stage 缓存和 DPP；关闭时，三处均按关闭状态规划。DPP 仍默认仅允许复用广播。Master 可用 [DPP 开关](configuration.md#master-查询规划)显式允许独立子查询，首次编译与缓存回退共用该设置。Spark 的独立子查询分支在原上下文准备按键聚合，测试包含整数分区键。新增断言覆盖 INTEGER、BIGINT 的单个已完成子查询键经 V2 IN 翻译到固定扫描，核对保留文件和缺失分区值的处理。子查询结果在夹具内构造。固定扫描与双 Worker 两个定向用例均已通过。 [Spark 独立 DPP 准备](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/PlanAdaptiveDynamicPruningFilters.scala#L72) · [Spark 整数分区键用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala#L780)

受管扫描的独立 AQE 准备入口限定为单 BIGINT 键。原生读 Session 用父查询的 Context 准备去重键聚合，支持单个普通 Hash 或 Single Shuffle，以及无需 Exchange 的键计划。超出该准备范围时退回原扫描。子控制器通过原准备 Job 执行 Result，原生准备链在完整本地结果读回后按 SubqueryExec 身份发布键，再由 V2 扫描规划有效范围。原生准备与普通标量回归可验证原路径，受管 SQL 夹具另行比较开关下的结果袋和 Worker 打开的实际文件，并检查独立键发布事件及广播派发裁剪未介入。

核对固定 Spark 4.0.1 的 [DataSourceV2Strategy](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala#L131)、[BatchScanExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/BatchScanExec.scala#L60) 和 [DynamicPartitionPruningSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala#L1201) 的空结果及 V2 connector 分支。Lemo 的 `spark_data_source_v2_scan` 与 `native_fixed_scan_runtime_pruning` 已验证恒真、未完成、空成员、重规划失败重试及固定扫描有效范围。仍需实际生产数据源验证开启与关闭时结果一致及扫描分区数变化。

受管 Iceberg 的 master 扫描可将单 INTEGER 或 BIGINT identity 分区连接到同一 Task 内普通 Inner 或 LeftSemi BroadcastHashJoin 的同类型直接等值键。原生 RDD 降低器在执行区域融合后证明扫描端口来自固定文件、探测输入没有其他消费者且只经过确定、不会抛错的 Project／Filter、各 Task 完整读取该 Join 的同一份广播。文件选择使用相同固定快照的 manifest 分区值；Master 从选中广播提取键并把被排除的文件槽替换为带类型的空输入。禁用 AQE 或分区裁剪、身份不符、广播取键超限或不可用时执行原文件读取。选中广播丢失沿用版本化扫描的后继阶段失效处理。范围覆盖原路径的资源上限。新增源码夹具覆盖普通 Inner 与保留侧 Outer 的准入对照，以及空广播替换旧 generation。未编译或运行。Spark 4.0.1 的 [PlanAdaptiveDynamicPruningFilters](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/PlanAdaptiveDynamicPruningFilters.scala#L46) 和 [SubqueryBroadcastExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SubqueryBroadcastExec.scala#L80) 复用同样的广播决定裁剪键。

原生广播 Join 的扫描裁剪按实际 stream 侧调用与逻辑 DPP 共用的 JoinSelectionHelper。LeftSemi 的左侧保留匹配行，因此可用右侧已选广播键裁剪左侧固定输入。LeftAnti 和保留侧 Outer 需要无匹配行，源码夹具继续断言拒绝裁剪。对照 Spark 4.0.1 的 PartitionPruning 及 DynamicPartitionPruningSuite 的 LeftSemi 和 LeftOuter 查询。Lemo 继续要求完整广播覆盖及固定快照证明。INTEGER manifest 值与已选广播键均无损扩展为有符号 64 位值，未知的 manifest 分区仍保留。夹具未编译或运行。 [Spark PartitionPruning](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PartitionPruning.scala)

缓存读失败并按原固定快照重新编译时，DPP 绑定使用重编译签发的扫描和广播坐标。原 manifest selector 继续按表、metadata URI、catalog revision、snapshot ID 和 identity 字段匹配。缺少当前合格广播或关闭 DPP 时保留原文件，旧计划的键和 Stage 坐标不会进入回退执行。此路径沿用普通编译的绑定逻辑。允许独立 DPP 子查询且关闭 Exchange 复用时，回退编译也从同一快照重新绑定 manifest 分区值，独立子查询由回退计划重新准备。未编译或运行。 [Spark 自适应 DPP](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/PlanAdaptiveDynamicPruningFilters.scala#L43)

多键广播 Join 为每个符合条件的直接等值键建立单列候选，从已选广播读取同一键位置对应的存储列。执行准备仍按固定快照和 manifest 的单一整数 identity 字段选择匹配候选。同一源字段重复出现在等值键中时保留一个候选。16 个名额按通过物理验证的候选扫描计数，同一扫描的候选字段共用一个名额。源码夹具检查两个等值键各自对应的源字段与广播列，并检查同一扫描可提供 17 个等值字段。未编译或运行。 [Spark 多键广播 DPP 测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala#L876)

缓存 QueryStage 已实现已加载快速完成与冷缓存等待两个分支。已完成的缓存 future 直接进入当前 AQE action 的事件队列，由消费事件发布阶段和运行统计。提交当轮可继续消费已排队的缓存事件并创建下游阶段，到达待完成作业或安装接纳点时交回原驱动。待完成的 future 仍由实际提交者登记。Lemo 的冷缓存分支要求实际 baseCacheRDD 和全分区异步提交，prepared AQE 的 handler 将真实缓存 RDD 降低并在规划线程之外执行冷填充。仅能提供 Worker 缓存世代的 runtime 参与。完整发布后在原查询 Session 的作用域内接纳同一世代的回执，再通知原 AQE action。共享同一缓存 RDD 填充的阶段共用一个完成结果，成功或失败都交付给各自的原提交。准备阶段提前失败时，已经登记的缓存提交在原 Session 中收尾，并保留原规划错误。无外部 Exchange 的计划在包含自适应缓存扫描且运行时支持 Worker 填充时可通过 prepared AQE 的计划形状门禁。显式启用 spark.sql.adaptive.forceApply 后，同一门禁也接纳普通 DISK_ONLY 缓存扫描。共享宿主夹具分别编译并执行冷读和热读的 AQE Result，断言两个查询复用同一封存世代且只填充一次。另一个场景删除该世代的实际 Worker 文件，核对只有该世代退役，并从同一固定快照填充新世代和对照结果袋。Task 校验检查底层实际缓存扫描的输出、表达式及分布。单副本 DISK_ONLY 扫描仅在所属 runtime 证明实际缓存 RDD 的当前世代已封存时使用运行统计，并可跳过缓存内部历史生产计划。未封存或退役时使用原统计估算并检查原计划。默认 PostgreSQL 入口尚未安装共享缓存宿主，下文记录原生共享宿主的登记和执行路径。Spark 的 [TableCacheQueryStageExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L264) 通过原 SparkContext 提交全部缓存分区，由真实物化完成推动阶段更新。此处的前置工作是接通真实缓存 runtime 的持久化、分区执行和完成发布，由原 CacheManager 继续拥有登记失效。现有 Shuffle 选中输出或扫描统计均不能签发缓存完成。


Master 的磁盘缓存填充入口复用普通执行图和 OutputTracker，按完整 Result Stage 的输出位置将选中输出发布到 Worker。位置取自已校验 Result Task 列表，Task 上用于读取的父 RDD 分区号保留原义。产物在原 SQL 结果合并前交接，缓存接纳失败按原计算回退。提交前要求 Result Task 与缓存分区一一对应。填充 Job 沿接纳时的执行计划运行，普通 Attempt 重试与输出丢失恢复仍由原调度器处理。整个分区域在原取消栅栏下完成后才对缓存消费者可见，并随同一缓存世代公开选中输出的总行数与 Parquet 文件字节数。两项统计在发布前校验溢出，退役时与分区坐标一同关闭。退役立即阻止未完成的填充转为可读。Worker 释放与在途填充串行，忙时保留义务并由缓存持有者重试。暂存失败的 Worker 登记保留在缓存实例的释放任务里，拒绝新增读取后可重试释放。新增源码夹具核对查询结束后缓存文件指纹、结果袋和释放。QueryService 的准备作业执行器提供冷填充入口，沿用查询的取消登记和固定快照读生命周期，填充作业独立清理普通输出。原生降低入口核对实际扫描的 baseCacheRDD 对象及完整分区顺序，沿普通 Result 降低后签发绑定这份计划校验结果的凭证。QueryService 以此准入冷填充。运行时未提供当前缓存世代时，在派发该轮准备作业之前走原计算回退。填充或回执被拒绝时也使用同一回退，在原 Session 中基于原逻辑计划重新准备一次，跳过缓存替换，沿用固定输入绑定和取消检查。真实执行异常仍按原失败路径交接。未编译或运行。

热读的执行交接允许 Source Task 用世代与分区坐标声明缓存输入。协调器只能从当前 Session 随计划交付的进程内世代获取已封存文件和指纹。缓存引用纳入计划校验，含缓存引用的计划使用 v27，无缓存引用的计划继续使用 v26。缓存文件按现有文件读取和资源预算进入 Worker。已绑定缓存分区不可用时，查询服务只重编译一次原查询，跳过缓存替换，新读作用域在释放旧作用域前固定原快照。回退不使当前查询的 Shuffle 输出失效。对照 Spark 4.0.1 的 [RDD.getOrCompute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/RDD.scala#L381) 及 [BlockManager.getOrElseUpdateRDDBlock](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockManager.scala#L1371)，两者都在缓存数据不可用时沿原计算域回退。Lemo 目前在查询边界重试一次，Spark 在 RDD 分区读取时执行原计算。已补充计划编解码与校验证明的源码夹具。生产 CacheRuntime 和从缓存扫描到 Task 的降级逻辑仍待接通。

协调器收到已派发 Task 的绑定缓存读失败后，关闭对应封存世代的 Master 分区引用和统计，使后续消费者无法再次采用该世代。派发前读取不到世代只触发当前查询回退，仍在进行的填充可以继续发布。关闭只修改逻辑可见状态，Worker 释放仍交给缓存世代的持有者处理。源码夹具在同一 Worker 登记期内检查封存后的结果袋，并在删除缓存文件后检查读失败类型和世代退役。尚未编译或运行。

封存世代还发布实际 Native Result 端口的存储 Schema，热读绑定会核对原生输入端口是否读取同一 Schema，再将带指纹的分区交给 Worker。缓存输入使用文件原有列名和类型，计划校验拒绝外部 Parquet 字段 ID 映射。后续投影按 Spark 的缓存扫描语义从完整缓存输出选择列，存储 Schema 与用户请求的投影分别由各自的算子约束。 [Spark InMemoryTableScanExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/columnar/InMemoryTableScanExec.scala)

原生共享规划宿主可为已绑定的读显式登记单副本 DISK_ONLY 缓存。缓存生产 Session 在同一注册表下复制 SQLConf，并关闭 Spark 缓存生产计划指定的优化开关。匹配沿 CacheManager 的归一化计划比较，对原生固定扫描核对快照、实际文件与 Schema。缓存比较用的临时关系不进入执行计划。普通读在首次使用时由准备 Job 填充，支持的自适应计划继续使用缓存 QueryStage。缓存被接受后，扫描按表达式身份映射物理存储列，执行计划携带实际缓存世代。准备作业或最终查询遇到已绑定缓存分区不可用时，可在原快照上跳过缓存重试。退役后的不可变 Schema 可供已经开始的规划使用，文件访问和统计随退役关闭。该入口通过显式共享宿主配置接收登记，默认 PostgreSQL 应用尚未提供缓存命令。新增网络夹具覆盖普通冷读、跨查询热读和快照切换，未编译或运行。 [Spark CacheManager](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/CacheManager.scala)

### Rebalance 拆分供给下游 Hash Exchange

固定 Spark 4.0.1 的 [AdaptiveSparkPlanExec.newQueryStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 等待子阶段物化后才优化 Exchange 的实际 child。Lemo 沿 prepared AQE 的同一阶段创建路径，接收原 Rebalance 的完整矩形域，通过确定性逐行计算交给单个新 Hash writer。每个已选矩形成为新 writer 的一个 mapper，重新按实际键分桶，旧 producer 保留原 Task-ID 顺序和输出身份。执行计划校验继续拒绝漏读或重叠。保留现有 Shuffle Job、Worker Task 合同和输出恢复 owner。网络夹具额外断言两次实际 Exchange 准备、新 mapper 数、缺矩形拒绝，以及 DuckDB 结果袋一致性。未编译或运行。通用 source replay 和其他非终端消费者仍待接入。

### Source graph 重放终端矩形

[Source compiler](../../modules/query/integration/src/native_source_replan_reads.cpp) 对单个已物化 Hash 输入的终端 RowLocal Result 重放四类 PartitionSpec 的矩形坐标。沿固定 Spark 4.0.1 的 [ShuffledRowRDD.compute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L192)，每份规格保留一个 Task。仅重建新 Result 后缀。从实际读取位置核对原 reducer Task，再证明所有矩形完整且不重复，旧 Shuffle 的已选输出与 mapper 顺序仍由原 owner 管理。现有 source graph 准入负责安装和拒绝，Result 边界按 Task 顺序核对物理规格与已安装输入，并沿用原补算机制。

现有网络夹具通过阶段准备扩展点调用真实 Rebalance 拆分规则，补充实际 graph 安装、Task 规格及结果袋断言。未编译或运行。默认最终阶段规则也可通过原 Result 准入回执安装同一种坐标。这个入口针对已有的终端单输入 RowLocal 计算，直接更新 Task 读取和分区数。已添加默认规则开启／关闭对照，保留原扩展点图安装覆盖。非终端 source graph 后缀重绑以及其他消费者仍需后续接线。


### Source graph 矩形读取供给新 Hash writer

同一次 source graph 安装可在尚未提交的 Hash writer 上，以已物化 Hash 或无键 RoundRobin Rebalance 的选中矩形替换原 reducer Task，并重绑下游对该 writer 的完整 mapper 域读取。旧 producer 保留原 Task 与输出，下游若引用旧 mapper 子域则拒绝修订。Master 仅在原 Stage 完整保留、选中物化仍为当前代且候选提供 native Job 证明时，允许安装保留 RoundRobin cut 的图。新 writer 每个矩形产出一个 mapper 并逐行按真实 Hash 键重新分桶。沿 Spark 4.0.1 的 [AdaptiveSparkPlanExec.newQueryStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 等待上游物化与选择读取形状的顺序，Lemo 由现有 source graph 安装回执同时发布 writer 和下游读域。恢复核对所属 writer 和已安装坐标，继续使用原规格以及替换后的实际 Shuffle 阶段。网络夹具新增嵌套 Hash writer、下游完整 mapper 域和结果袋断言。故障场景在新 writer 预留时删除它实际读取的一个选中上游块，要求失效通知指向原 Attempt、只补算该 mapper，并重试已安装域上的同一 writer Task。RoundRobin 夹具让三个 mapper 都向四个桶写入数据，核对 12 个矩形、下游重绑、实际输入 Exchange 类型和单 mapper 修复。Worker 沿用为 RoundRobin 重试提供稳定分桶的本地排序。未编译或运行。
