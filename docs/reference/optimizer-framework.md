# 优化器框架与当前入口

Spark目标链的迁移目标及任务取舍见[优化器迁移原则](../design/planning/spark-framework.md#optimizer-migration-goal)，规则必须消费已绑定的目标方言事实；[看板](../development/spark-tracker/index.html)中的 `EPIC-OPTIMIZER` 跟踪完整优化器目标，不仅跟踪语义保护修补。下文兼容生产链的入口与证据不自动证明目标链已接入或验收。

正常查询使用 PG-owned NativeQuery → 固定 DuckDB Binder/Planner/Optimizer → lemo 分布式 PhysicalPlan → RDD → Stage/Task。源码入口为 [query.cpp](../../modules/query/native_planning/src/query/query.cpp)、[optimizer.cpp](../../modules/query/native_fragment/src/optimizer.cpp) 和 [编译组合](../../modules/query/integration/src/query_planning.cpp)。职责与配置见[规划复用设计](planning-kernel.md)及[集群配置](../guides/deployment/cluster.md)。

旧 BoundPlan 关系优化器、手写语义降低、成本估计/反馈模型以及专属测试库已删除。本页原有实现清单和验收结论属于已退役实现，不能作为 NativeQuery 的能力证明。当时的固定上游阅读范围见[原生接入源码依据](../work-items/native-planning-completion.md)；当前支持范围见[能力矩阵](../development/capabilities.md)，运行验收须读取实际报告。

Join 请求策略和旧便利入口默认值由 `cli/query_planning.cpp` 适配为 `NativeJoinConstruction`；原生桥接仅提供事实、调用已注入选择器并做能力证明，不持有 JoinStrategy 分支。完整查询沿现有优化器选择器，固定外连接侧和便利 API 的默认值保持原行为。

必要物理属性准备与 RDD 展开由 master 负责；独立优化库在原生桥接构造 Join 时提供实现选择，已有 Exchange 复用在必要准备后由独立优化库选择代表引用，分别见[数据描述设计](../design/data-description.md)与[master 设计](../design/master.md)。实际输出统计由 StageStatistics 的 `port_partitions` 按 `(port, partition)` 唯一存储；port 0 不再另存一份。统计文本仍对 port 0 输出 `partition` 行、其他端口输出 `port ... partition` 行。普通 SQL 的分支/兼容输入 coalesce 已沿显式[物理读取修订](../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)接入；旧 Join AQE 辅助路线及未接入生产的 inspector 已删除，运行时广播/skew 通过新的[有界物理前沿](../design/planning/adaptive.md#物化输入上的物理-join-修订)接入；现行 Shuffle coalesce 的选中输出、generation 与摘要核验继续保留。旧 optimizer-feedback 模型已删除，服务、恢复与证据脚本不再读取或复制其文件；当前计划通过内存观测接口或 EXPLAIN 查看，AQE 行为由所选输出统计、实际 Task 域及结果核对，不依赖内部阶段 trace 或服务端计划文件，不提供预计与实际逻辑节点的自动关联。
## 独立 PP 优化模块

`lemo_physical_optimizer` 的公开入口为 `optimizer/physical.hpp`，只链接 `lemo_plan`。`modules/query/optimizer/src/broadcast.cpp` 拥有 `select_broadcast_join`、`select_equi_join`、`select_non_equi_join` 和只读诊断 `log_physical_join_choices`；`modules/query/optimizer/src/exchange_reuse.cpp` 拥有 `select_physical_exchange_reuse`；`hash_partitioning.cpp` 和 `window_group_limit.cpp` 分别拥有 Hash 利用与局部排名选择，`join_order.cpp` 拥有等值边优先的有限 Query 候选、既有代价公式及严格优胜比较。保留 `lemo::physical` 名字空间、原选择顺序、大小阈值、开关、诊断及拒绝行为，不增加总开关或动态插件 ABI。

查询规划组合层 `cli/query_planning.cpp` 显式调用优化库，并统一组织物理准备、RDD/Stage 展开及编译附件装配。必需的 `prepare_physical_plan`、RDD/Stage 展开不依赖优化库；基础 plan 与原生桥接也不能反向链接它。`BroadcastSelection` 等已有计划诊断值继续归 plan。`validate_physical_exchange_reuse_analysis` / `validate_physical_exchange_reuse` 归 `plan/physical_reuse.cpp`：选择时和展开前均按原条件验证，关闭选择不关闭合同校验。原生计算等价分析及同步 proof verifier 继续归 native_planning。

Join 选择输入为构造中的节点描述、Join 规格、借用的两侧规模估计和 PhysicalOptimizerOptions，输出为 build 侧及选择原因。桥接在加入 DraftPhysicalPlan 前构造所选节点。后置复用入口接收 PreparedPhysicalPlan、PartitionedPhysicalPlan、ExchangeReuseAnalysis 及同步证明回调，输出只读 PhysicalExchangeReusePlan。未知规模保留 Hash，损坏合同报错，不吞异常回退。既有混合 Join 顺序启发式使用桥接返回的 `JoinOrderStatistics`，由优化库计算行对与传输列量代价；候选编译及会话归组合层。资格、公式、有限候选数量和开关沿用原实现。

Hash 利用与 WindowGroupLimit 决策归独立优化库，下述值合同交接给必要准备/原生构造；连续物理区域的 Stage 生成仍在执行编译阶段，AQE coalesce、广播与热点读取安排仍在运行时入口，广播合法侧由组合层注入纯选择回调。长期边界及扩展目标见[独立优化器设计](../design/physical-plan.md#独立的分布式-pp-优化器)。

`physical_optimizer` 独立测试仅链接优化库，维护广播选择的默认值、合法侧、阈值、未知、显式策略与关闭反例，以及 Hash 选择范围/身份和 Window 上界/并列首次选择；真实编译/执行及复用证明继续由 `native_physical_contract`、`native_physical_adaptive`、`native_physical_reuse` 和相关物理管线维护。运行结果需读取 runner 报告，不以构建目标独立代替执行验证。

## 可选优化的独立开关

原生逻辑优化配置直接应用各规则开关；JoinOrder 与 BuildSideProbeSide 由各自开关控制。为保留分布式证明所需的逻辑 Window，`WINDOW_SELF_JOIN` 和 `TOP_N_WINDOW_ELIMINATION` 固定禁用。

每项可选优化必须能独立关闭；关闭后仍由必要物理准备生成合法的保守计划。不能关闭输入要求、Exchange 补齐、冻结计算核验或实际分区域校验，也不能让 RDD/Stage 重新选择策略。开关作用于新查询，不撤销运行中的已选计划。

## Exchange 复用候选证明

本节的开关控制不同 Exchange 的可选等价复用；同一个实际物化 Shuffle 的生产身份，以及 PG 物化 CTE 的必须共享，不依赖该开关。native CTE 的限定接线、保守 Gather 及验证边界见 [CTE owner](planning-kernel.md#bound-materialized-cte-lp)。

`analyze_native_exchange_reuse` 在必要准备及实际分区具体化后，为同一编译会话的已有 Hash/Broadcast Exchange 形成等价候选及字段映射；master `select_physical_exchange_reuse` 将重新验证的候选安装为只读 `PhysicalExchangeReusePlan`。`NativePlanningOptions::exchange_reuse` / master `--exchange-reuse on|off` 默认开启，独立于默认开启的 `reuse_hash_partitioning`。开启命中后，任务展开沿代表 Exchange 引用前进，复用其实际 Stage/Exchange/输出坐标，不生成重复独占祖先的任务；仍被其他路径使用的祖先保持执行。诊断为 `exchange-reuse applied=N pruned-nodes=M`，只计实际访问的共享引用。关闭输出 disabled、跳过候选及共享安装，各分支保持原独立执行；必要准备与正确性校验始终保留。

计算等价由 `analyze_native_computations` 统一生成查询内规范化类，Exchange 规则只消费该结果及布局合同，不再自行解释表达式语义。当前覆盖固定来源、单步 PartitionLocal Filter/Project、普通 Hash/Broadcast 比较 Join 和 Hash/Broadcast Exchange。输入引用规范为端口/列位置；固定 DuckDB v2.0.0 的完整 Expression::Equals 比较类型、函数身份/bind-data、常量和子表达式；Hash 仅索引候选，不能授权等价。Join 类型、完整条件（含残余/NULL 模式）、输出字段映射、选中 Hash 合同/键/桶数和广播角色均参与。只有显示别名和局部绑定编号可消除，不用 SQL、RegionId、统计或整个 payload 摘要证明等价。

来源继续比较完整身份、已有快照、文件/URI/行范围及重复次数、物理文件 Schema/列位置和实际扫描切分；无快照不编造稳定性保证。未支持算子、易变/不一致或可失败表达式、副作用、相关/非局部求值、未知祖先和预算耗尽不形成证明；诊断保留原因。表达式无法序列化用于预算核算时也保守跳过，不能使可选复用成为查询合法性的条件。默认证明记录16MiB、表达式100000步、深度64。Gather/完整聚合、排序/切片/窗口、共享CTE、Range、跨桶数/源重打包和跨查询缓存仍未准入；这是计算身份适配范围，不是 SQL 特判。

分析结果携带 PlanIdentity/SessionId，候选保留代表方和请求方各自的 OutputRef/ValueId，按输出位置保留重复字段；`remap_exchange_reuse_properties` 严格校验类型/NULL/比较域，重绑主分区、全部候选分区和排序键。可修改的诊断记录不能直接授权共享：选择和最终展开都通过同步原生 proof 回调，针对当时实际 PreparedPhysicalPlan/PartitionedPhysicalPlan 重新计算等价性，并核对类型、NULL、字段覆盖、Hash/桶域、输出属性和有效依赖无环。外来会话、旧来源版本/范围、缺少证明及篡改映射均拒绝。回调只在编译栈上借用会话，不进入返回计划或 Task。

原冻结 PhysicalPlan 和 RDD 合同图保留，用来校验全部原始计算和消费者输入；选中的代表引用是 master 的显式物理选择，Stage 展开只落实选择。引用方保留自己的逻辑 RDD/字段/绑定，实际输出坐标来自代表；重复引用为虚拟叶，不新增投影/物化 Stage。文件 Schema 已按位置编码且必须严格相同，所以原生消费者模板和冻结 SlotBinding 无需放宽或交换 ValueId。LoweringResult 记录实际共享引用及被裁剪节点，保存的执行图只包含被访问的真实 Stage/Task 和代表生产者依赖，编码/解码继续核验完整输入域与桶归属。不扩展Task协议、选中 Attempt、输出生命周期、AQE或恢复权威。

共享输出沿现有 Query-owned `DAGScheduler` → `TaskSchedulerQuery` → `StageOutputTracker` / `OutputTracker` 恢复，不引入复用专属恢复权威。消费者固定读取代表生产者的选中 Attempt；FetchFailed 先匹配原 Task 的真实输入索引，再按远端 key/owner 核对当前选中输出，仅使匹配的生产者任务失效。补算只提交缺失任务，保留健康任务及已经取得输入的运行中消费者；同一生产者运行中的补算不重复启动，后续损失在该轮收集后按缺失集合继续处理。消费者旧 TaskSet/Stage round 事件忽略，旧输出的迟到失效或 FetchFailed 不得撤销替代 Attempt。取消沿既有派发/选择栅栏和 Query 清理执行，补算前取消不得发送新 Attempt，补算中取消不得产生最终完成结果；远端取消确认边界仍由原 Coordinator 负责。开关仅影响初始物理共享，关闭不绕开原恢复及取消检查。

故障测试分层：`native_physical_pipeline` 的 `exchange_reuse_recovery.hpp` 使用实际编译并保存重读后的 Hash/Broadcast 图，在测试 Worker backend 控制输出丢失、旧失败事件跨补算轮次重放、精确任务补算及补算前/中取消；复用开关均执行，校验替代输出权威、健康生产者任务不重做、清理和冻结图不变。它模拟输出/状态，不是实际网络删文件实验。双 Worker 的真实 DuckDB 执行另验证开关、行袋与保存重读；`master_control` 的两个共享消费者同时/迟到 FetchFailed、补算期间取消及受管/独立事件驱动验证既有调度闭环；`typed_execution` 的真实共享 diamond 文件丢失验证 FetchFailed 后只补缺失任务及结果行袋。后两者是通用共享执行恢复证据，不声称它们经由原生优化器选出候选。

上游依据：Spark **v4.0.1** [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala) 的查询内规范化与独立开关、[ReusedExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala) 的引用方属性映射、[QueryPlan](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala) 的sameResult保守充分条件，以及[ReuseExchangeAndSubquerySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ReuseExchangeAndSubquerySuite.scala)/PlannerSuite的已有Exchange和属性引用断言；旧实现依据为 `8629f103`、`79a8c439`。DuckDB v2.0.0 沿固定源归档的 Expression/BoundColumnRef/BoundConstant/BoundConjunction/BoundComparison、LogicalOperator的副作用/易变接口适配，使用内核比较工厂而非按函数名称猜测。故障对照另实际读取 Spark v4.0.1 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 `FetchFailed`、`cancelRunningIndependentStages` / `failJobAndIndependentStages`，以及 [DAGSchedulerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的 late/extremely late fetch failures 与共享 Stage 取消场景。采用精确输出失效、缺失任务补算、运行轮次去重、陈旧事件隔离和取消清理约束，通过本项目已有 C++ 状态所有者适配；Broadcast 仍是本项目文件 Exchange，与 Spark 广播对象物化不同。查询内共享不引入 Spark 跨 Job 共享生命周期、Barrier、push-based Shuffle 或 Executor 丢失策略。未运行上游测试，未迁移完整Spark规范化、子查询复用或全部Spark运行恢复机制。当前验证入口为 `native_physical_pipeline` 的 `exchange_reuse_contracts.hpp` 及双 Worker Hash/Broadcast 复用执行场景：开关组合、重复行/NULL/别名、Stage/Task减少、计划保存重读、活跃祖先保留，以及篡改/陈旧引用拒绝。

## Join 的复合等值键路由

JoinSpec 按固定 DuckDB 优化后比较条件的顺序收集全部合格等值键，保留左右逐项对应及 Ordinary/NotDistinct 模式；残余条件仍由原生 Join 执行。键必须是两侧同类型、同比较域且支持原生 Hash 的直接列；安全、无异常且不易变的局部键表达式先按既有原生投影机制物化为隐藏列，多项表达式在同一侧投影中保留次序，不跨谓词做 CSE。不合格表达式保留在原生谓词中，不因路由键不足丢弃条件。

必要准备对两侧使用完整有序键元组、同一 Hash 合同和桶数；逐项类型可不同，但左右同位置必须相同。Shuffle writer 沿既有批次边界调用 DuckDB `VectorOperations::Hash` 后按顺序 `CombineHash`，不拼接字符串、不引入逐行 UDF 或新 Task I/O 编码。Join 保留侧可声明完整元组事实，删除任一必要键不能保留该元组保证；FULL 不推导多分区 Hash。自动/显式广播保留原合法侧和大小策略，支持同一复合比较图；关闭自动广播仍能选择合法 Shuffle。

复合 HashJoin 可在独立 Hash 沿用开关下消费已有完整有序元组，并保留合法侧输出的元组事实；Filter/直接列 Project 保留全部键时继续传播。格式60/Task71分别证明实际原生键元组、输出来源以及沿真实 Shuffle/Narrow 链的共同桶域，见[Task协议](protocols/task.md#task71复合-hash-join-沿用)。格式51/Task62仍只接显式Shuffle/合法Broadcast，复合Broadcast输出、AQE桶组、跨来源混合元组和含歧义重复值槽的初始Exchange不取得新省交换资格。未改变单键AQE广播/热点修订资格。

实际阅读 Spark v4.0.1 `ExtractEquiJoinKeys`、`ShuffledJoin.requiredChildDistribution`、`ClusteredDistribution/HashPartitioning`、`EnsureRequirements`，以及 `PlannerSuite` 的 SPARK-24495、SPARK-27485：采用成对有序键序列、类型/布局兼容及重复键边界。保留 DuckDB Hash 与 NULL 语义，不复制 Spark Murmur3/NULL-safe 展开，复合布局沿用另受显式来源证明约束，不为沿用重排键。DuckDB v2.0.0 固定归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 中已读 `vector_hash.cpp` 的 Hash/CombineHash、`hash_join_residual_predicates.test` 和 `hash_join_dictionary_probe.test`；采用原生批次 Hash 与局部完整谓词，失败仍由既有 Task/Attempt 路径报告，不增加恢复状态。上游测试仅读取，未执行。

## 普通 Window 的复合路由

普通 Window 首选所有可证明分区键的有序元组；只有全组键均为支持的原生 Hash 直接列时启用，任意不支持项保留既有单键/完整域回退。它是完整窗口组之间的分布改进，不能拆分同一个热点窗口组；不扩展DISTINCT/集合或AQE；窗口输出沿用由独立证明合同覆盖，见下文。

实际读取 Spark4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WindowExecBase.requiredChildDistribution、ClusteredDistribution.createPartitioning/areAllClusterKeysMatched，以及 DataFrameWindowFunctionsSuite 的 SPARK-38237（要求全部窗口分区键）、多规格窗口和 NaN/正负零分区键测试。采用完整元组共置和严格重证；保留 lemo 固定桶数及不支持类型的合法回退，局部排序由 DuckDB Window 自行负责，不复制 Spark 外部 Sort 或 Murmur3。已读固定 DuckDBv2.0.0 `vector_hash.cpp::VectorOperations::Hash/CombineHash`，复用已有 Shuffle 批次 writer，不新增逐行函数、数据编码或计算阶段。上游测试仅读取，未运行；错误、失败、恢复和取消继续沿既有 Task/Attempt 状态权威。

## 普通 DISTINCT 的完整元组路由

所有目标均为受支持的直接输入键时，普通DISTINCT沿完整有序元组路由；任一不支持项保留原单键/完整域回退，局部去重仍由DuckDB执行。没有新增执行阶段、逐行函数或编码层；同一完整元组仍须共置，不能解决单组热点。固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ReplaceDistinctWithAggregate`/`ReplaceOperatorSuite` 全列分组测试、`BaseAggregateExec`/`EnsureRequirements` 已读；固定DuckDB v2.0.0归档的 `plan_distinct.cpp`/`test_distinct.test` 保留每个distinct_target作为原生组。采用完整组共置，保留DuckDB原生Hash/CombineHash与比较；不迁入Spark一般表达式或DISTINCT ON选行规则。上游测试未执行。格式57/Task68、键顺序与桶域校验见[Task协议](protocols/task.md#task68普通-distinct-复合路由)。

## DISTINCT ON 的完整目标元组路由

DISTINCT ON 在完整目标元组可证明时使用多键Shuffle；目标以外的载荷不加入Hash，选行排序继续留在原生FIRST，不从文件顺序推断。隐藏排序字段、删除/重排公开列和原有宽载荷codec不改变目标键身份；不支持的目标保留单键/完整域。固定DuckDB v2.0.0归档的 `PhysicalPlanGenerator::CreatePlan(LogicalDistinct)` 对每个distinct_target建组、非目标列使用带原order_by的FIRST，以及 `test_distinct_on.test` 的多目标、隐藏排序列及别名用例已读。采用完整目标组共置，不迁移新的局部选行算法；Spark的batch Deduplicate/FIRST只作概念对照，不能等同DISTINCT ON排序语义，上游测试未执行。格式58/Task69见[Task协议](protocols/task.md#task69distinct-on-复合路由)。

## INTERSECT/EXCEPT 的完整对应元组路由

ALL和DISTINCT的Set节点按左完整元组、右完整对应元组建立同一Hash合同与桶数；每个位置的类型、比较域、来源和字段槽都重证，不能单边重排或少键。两侧合计仍受10000键预算约束，任一类型不支持或宽度超限保留原单键/完整域。局部ALL的次数、NULL安全相等及非ALL去重留在DuckDB，不在master拆分或重写其内核算法，外层DISTINCT继续作为独立PP区域。

固定DuckDB v2.0.0 `plan_set_operation.cpp::CreatePlan/CreatePartitionedRowNumExpression/CreateNotDistinctComparison/GetComparisonTypes`、`test_setops.test` 和 `except_intersect_collation.test` 已读：全部列NOT DISTINCT比较、ALL全元组编号、ANTI/SEMI及去重/比较collation；不支持的collation不作为新Hash资格。固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的Optimizer集合改写和DataFrameSetOperationsSuite的ALL重复/NULL、空侧测试已读。采用完整等价组共置与次数守恒，保留DuckDB执行和现有Hash，未迁移Spark集合改写或Doris执行器；上游测试未执行。格式59/Task70见[Task协议](protocols/task.md#task70intersectexcept-完整对应元组)。

## 状态聚合开关

编译 API 的 `NativePlanningOptions::state_aggregates` 和物理规划入口的 `PhysicalBuildOptions::state_aggregates` 默认均为 `true`。master 参数与部署默认值见[优化开关使用手册](../guides/deployment/cluster.md#优化开关使用手册)。

<a id="已有单键-hash-分区利用"></a>

## 已有 Hash 分区利用

普通分组聚合也可以作为既有Hash分布的消费者：Complete、Merge/Final 仍逐项要求当前键身份、固定引擎 Hash 合同和桶数完全满足，Partial 的 Any 输入不变。选择器只授权省略冗余 Exchange，prepare 独立满足必要分布；关闭复用保留保守 Exchange。Stage 从实际消费者沿 Narrow 祖先登记既有输出 lineage，Worker 和执行图校验继续重证，不借助节点名或相似表达式猜测。复合组键通过格式62/Task73重证完整元组；桶组修订及计算替换键不借用原输入证明。依据固定 Spark4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `BaseAggregateExec.requiredChildDistribution`、`EnsureRequirements.ensureDistributionAndOrdering` 及 PlannerSuite 的已有分布满足/不匹配和 SPARK-40086 测试；保留本项目精确键/桶域证明及 DuckDB Hash，不迁入 Spark 一般子集聚簇或 Murmur3。上游测试未执行。

`NativePlanningOptions::reuse_hash_partitioning` 默认开启，master `--reuse-hash-partitioning on|off` 独立控制。组合层调用 `select_hash_partitioning_reuse`，将带 PlanIdentity/SessionId 的输出与消费者选择记录放入 `PhysicalPreparationOptions::hash_reuse`；准备层先验证身份/准入，再从实际输入推导保证。直接调用底层 prepare 而不提供记录时采用保守准备，不隐式调用优化器。开关不改变任何算子的属性推导；关闭时对计算输出保留保守 Exchange，真实 HashExchange 的事实与必要检查保持生效。选择输出只表示可省略 Exchange 的范围，并不授予属性。本功能与自动广播开关独立，未知属性补 HashExchange，不用统计信息证明布局。

从真实 HashExchange 建立固定 DuckDB 2.0.0 Hash 合同，沿 Filter、保留直接列身份的 Project、HashJoin 的合法保留侧、BroadcastJoin的probe、普通分组聚合、普通 Window、普通DISTINCT及INTERSECT/EXCEPT输出传播。LEFT、LEFT SEMI/ANTI 保留左侧，RIGHT、RIGHT SEMI/ANTI 保留右侧；FULL 不推导多分区 Hash 保证。直接列改名保留 ValueId；删除或计算替换的键不传播。Inner Join 可保留两侧分别成立的完整有序元组候选，`proven_alternatives` 表示各自独立的分布证明，不将两侧键拼成联合键。满足检查同时核对键身份、原生类型/比较语义、Hash 版本/算法/映射、桶数及普通完整桶域；两侧按同一固定合同分别满足，不满足的一侧继续补 Shuffle。Narrow 具体化仍检查完整分区身份与覆盖。

实际省略 Exchange 的依赖链上，本地/Inner Join 片段携带格式21直接输出列来源证明，Task最低能力30；经过非 INNER 合法保留侧的证明使用格式50/Task61，Worker 从实际 Join 类型重新核验保留侧；旧格式21/28不接纳扩展证明；保存格式和 Protobuf 均保留它。Task校验沿来源和实际 Shuffle 读取追踪桶归属，Worker从原生树重新推导列来源，拒绝伪造字段、计算列或不支持算子的传播。关闭此优化不生成该附加证明；普通末端 Join 和旧任务最低能力不变。已有 AQE inspector 在恢复核验后保守拒绝带此证明的上游片段，不新增对省略 Shuffle 链的运行期改选。不新增 Stage 融合、中间结果等价复用、排序保证、FULL/非等值Join输出复用、build等价键扩展、Union、外部分桶或AQE桶域适配。属性事实、证明与策略边界详见[PP 职责对照](../design/physical-plan.md#pp-职责与-spark-对照审视)。

迁移依据为旧提交 `9f56c573` 的真实 HashExchange → Filter/直接 Project/Inner Join 证明，以及 Spark **v4.0.1** 的 [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)、[partitioning.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)、[AliasAwareOutputExpression](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/AliasAwareOutputExpression.scala)、[ShuffledJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala) 和 [PlannerSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala)。另核对 Spark v4.0.1 `HashJoin.outputPartitioning`、`BroadcastHashJoinExec.outputPartitioning`，以及 `JoinSuite` 的 SPARK-32330、SPARK-34593、SPARK-45882 测试。采用先满足后补交换、保留直接列、Inner 两侧候选和合法保留侧机制；沿本项目 owned ValueId、固定桶数及 DuckDB Hash/比较语义适配，不迁移 Spark JVM 对象、一般表达式别名枚举、桶数重选或旧 Stage 融合。未运行上游测试，也未迁移上游全部分区优化。

普通分组聚合的 Complete/Partial/Merge/Final 在输入已有普通完整桶 Hash、路由键为完整有序组键且仍全部可见、类型与比较语义相同时保留输出事实；局部聚合不从未知输入制造 Hash。聚合输出可接入同元组Hash Join或普通分组聚合消费者，输入始终按原分布要求准备；只在已有证明完全满足时省略交换。复用关闭仍推导事实，但不授予省 Exchange 的选择。聚合输出使用格式54/Task65：Worker 从真实普通单组键 LogicalAggregate 及直接投影重证输出到来源键映射；全图沿实际 Hash Exchange/已证明 Narrow 链核对桶域和 Task 身份。SUM/COUNT等计算结果、键删除/计算替换、GroupingSets及桶组不取得本证明。复合元组使用格式62/Task73，不借用旧单键格式。局部grouping-only的PartialGroups只在已有完整匹配Hash输入时沿用同一规则，不放宽完整组要求。

对应源码证据为 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `BaseAggregateExec::requiredChildDistribution/outputExpressions`、`PartitioningPreservingUnaryExecNode::outputPartitioning`、Catalyst `AliasAwareOutputExpression::projectExpression` 和 `EnsureRequirements::ensureDistributionAndOrdering`；已读 PlannerSuite 的聚合别名后 Join（Hash/ObjectHash/Sort）仅两次 Exchange、SPARK-40086，以及 DataFrameAggregateSuite SPARK-22223 的级联聚合仅一次 Exchange 测试。采用输入分布保留、合法输出映射及消费者独立满足要求，首批不迁移一般表达式等价/别名枚举或所有聚合消费者。已读固定 DuckDB v2.0.0 `LogicalAggregate::GetColumnBindings`：组输出与聚合结果属于独立 binding 域；仅沿组 binding 回溯直接输入。未运行上游测试，执行、失败和恢复继续归 DuckDB 与既有 Task/Attempt 机制，没有新执行阶段或状态权威。

验证入口：`native_physical_contract` 的候选/键/Hash合同边界，`native_physical_pipeline` 的连续 Join 开关对照及双 Worker 行袋，`task_protocol` 的格式21/Task30编解码和降级拒绝；真实验证结果以本次 runner 报告为准。

## WindowGroupLimit 的独立选择接口

`plan/physical_optimization.hpp` 定义 `WindowGroupLimitCandidate`（调用内窗口编号、函数序号、已证明上界）和同步 `WindowGroupLimitSelector`。桥接 `collect_window_limits` 负责原生安全证明与绑定，`select_window_group_limits` 在独立优化库中选每窗口最小上界、相同上界保留首次候选，不增加 row_number 优先或成本阈值；现有 1..1000 上界资格保持。

`PhysicalBuildOptions::window_group_limit_selector` 由生产组合层按原 `NativeOptimizerRule::WindowGroupLimit` 开关注入；未注入时底层 build 保留完整 Window，不自行执行规则。`validate_window_group_limit_selection` 在 plan 中核对每个返回项来自当前候选、每窗口至多一次，拒绝虚构窗口/函数/上界；桥接验证后才构造并冻结局部候选区域。最终 Window/Filter、Task/Worker 的真实树验证和传输版本均不变。

`native_window_group_limit` 保留原多 Worker 结果/开关/不支持形状反例，并验证无选择器的保守图、真实选择器交接及篡改选择拒绝。完整语义资格见下节。

### WindowGroupLimit 的候选裁剪合同

LP→PP 使用 `select_window_limits` 从已优化的原生 LP 收集候选。桥接层检查窗口输出上的合取排名上界，按字段绑定穿过纯列投影定位原生 Window。独立优化库选择候选，桥接层核对返回的窗口身份、函数位置和上界均来自本次候选，并拒绝重复选择。只有通过核验的选择才进入 PP 节点构造。
对固定内核的 rank / dense_rank（含 rank_dense 别名）/ row_number，要求非空排序、相同分组/顺序、
UNBOUNDED PRECEDING 到 CURRENT ROW 的帧且无 EXCLUDE；DuckDB 的 CURRENT ROW RANGE 对这些
不依赖帧的排名函数同样允许。当前同一 Window 中仅接纳这些排名函数；含 percent_rank/cume_dist、
聚合、导航或其他依赖完整/未来输入的函数时不裁剪。额外过滤须确定、无副作用且不报错。
识别正整数常量的 `<=`、`<`、`=` 及反向等价比较；严格上界减一，候选阈值为 1..1000。
非正界、超阈值、OR、下界、动态参数或无法证明的投影/窗口维持既有路径。

编译结果显式新增 O30 `WindowGroupLimitNode`，保存分组键、排序/NULL 方向、排名函数、上界与
冻结计算区域。Partial 保留输入列/ValueId/重复 occurrence，不输出局部排名、不声称完整排名或排序保证。
每个既有输入分区由 DuckDB 计算局部排名、按上界保留全部合法并列候选，再丢掉临时排名列。
最终仍使用现有完整域 Window 重新排名及原 Filter；不把局部排名当最终结果。
原生 Window 继续按已选策略要求完整组，具备 Hash 资格时由公共准备满足聚集要求，适用 Single 合同时满足完整单分区。当前没有独立的 Final WindowGroupLimit 节点。Partial 可以位于既有执行区域内；AQE 仅在同一原生变体、同一分支 occurrence 的完整连续 Hash 桶读取域内合并任务。扩大局部候选输入后仍按原上界保留候选，最终 Window/Filter 在原输出 Exchange 后重新计算，不能把局部排名当最终结果。全局 Single、排序/lineage 边界及未证明形态仍拒绝合并；AQE 不改来源切片、已物化生产桶、原生计算或输出布局。关闭 AQE、coalesce 或编译读取组声明保留合法原计划。

`--native-optimizer-rule window-group-limit=off` 只关闭候选选择，仍形成合法的保守计划；
独立于窄链、Exchange 复用与其他优化开关。私有状态/宽整数输入当前不参与该选择，不据 BLOB 猜测排序域。

固定源码实际检查：Spark **v4.0.1** 的 `InferWindowGroupLimit.scala`（上界抽取、保留原过滤、函数/
帧准入）、`WindowGroupLimitExec.scala`（Partial/Final 分布要求、RankLimitIterator 与并列边界）
及 `InferWindowGroupLimitSuite.scala` 的常量比较、多个排名、关闭开关、非法函数和 SPARK-46941
分区大小依赖反例。采用其安全候选与最终重算机制；本项目拒绝所有非排名混合函数、保留
现有 Single Final，不迁移成本/已知 maxRows 启发式及 row_number 特殊 TopN 选择。
AQE 接入另核对 Spark **v4.0.1** `CoalesceShufflePartitions.collectCoalesceGroups` 的独立分支与大小预算、`ShufflePartitionsUtil` 的连续区间，及 `AdaptiveQueryExecSuite` 的 SPARK-34980 / SPARK-42101；`WindowGroupLimitExec.requiredChildDistribution` 的 Partial 不要求完整分区，Final 保留 AllTuples/ClusteredDistribution，`InferWindowGroupLimitSuite` 保留最终 Window/Filter 及不支持函数反例。lemo 复用既有读取组预算和有效物化/generation 校验，不迁移 Spark JVM、stageCache 或恢复机制；未运行上游测试。来源切片与初始生产桶数量是独立边界，不以本次读取合并声称已优化。

DuckDB **v2.0.0** 的固定依赖归档提供原生 Window 输出绑定、排名语义与逻辑树重绑；
不增加手写排名执行器或替代 DuckDB 的排序/spill。

原生格式25、Task35 用 scope16 `PartialWindow` 显式区分候选域。编码前、Worker 恢复后均从实际树
重证：单固定来源、纯投影、单个有效排名上界、同规格纯排名窗口、完整保留原输入槽；不只信任 scope。
旧 Worker 能力门禁拒绝新任务。输出仍走已有 Manifest/Attempt 选择、取消、失败及重试路径，
不新增恢复状态或结果权威。上游测试仅作源码依据，项目验证入口为 `native_window_group_limit`，
相关协议/物理合同与既有原生管线另按影响选择；运行证据由统一 runner 报告维护。

## 初始自动广播的选择合同

`select_broadcast_join` 沿用 Spark **v4.0.1** `JoinSelectionHelper` 的大小及合法侧选择。生产 NativeQuery 路径在构造等值 Join 时同步调用 `select_equi_join`，按绑定后的物理输入 `OutputRef` 取得[规模估计](optimizer-statistics.md#原生物理计划的统计交接)。桥接直接构造所选 HashPartitionedJoin 或 BroadcastJoin，保留 NodeId、Dataset/ValueId、逻辑左右输入和完整谓词。组图后按 Join NodeId 记录 `broadcast_candidates()` 供诊断，实际节点 Spec 是实现权威。普通非等值 Inner/Cross 同样在节点构造时调用 `select_non_equi_join`，选择完整复制或双侧分区配对。`log_physical_join_choices` 只读构造时登记的选择并输出诊断。必要准备按所选 build/probe 插入 BroadcastExchange，并保留 probe 的完整分区域。

- 默认开启，默认阈值为 10MiB，大小等于阈值允许；负阈值关闭自动候选。只读取可选的估计 bytes，不要求 rows，不以 stored_bytes、行数上界或默认零替代未知规模。
- 自动选择还须满足现有 native 编码能力：输入/输出带 AggregateState 或 NativeValue 私有信封时保留 Hash（unsupported-native-codec），不因估计变得可用而绕过广播编码器的拒绝边界。显式广播仍沿原有严格校验拒绝不支持的载荷。
- 两侧分别判断，未知侧不成为候选；另一侧已知且合法仍可选择。两侧均合格选较小侧，相等选右侧；无合格侧保留 Hash。旧策略的8MiB、10万行和按桶数传输量门槛不接入本合同。
- 对本项目已有等值 Hash Join：Inner 可选择任一侧，Left/LeftSemi/LeftAnti 只选择右侧，Right 只选择左侧；Full、RightSemi/RightAnti 及不支持的键不自动广播。不扩展非等值、NULL-aware anti 或其他新算子。
- 显式 Shuffle 优先于自动开启和阈值。显式 BroadcastRight 保留已有节点及角色，不因自动关闭、负阈值或统计未知而被取消；非法显式侧/键仍沿已有严格校验拒绝。`JoinSelectionPolicy` 由入口显式传递，不能从 Hash 节点猜测它来自 Auto 还是强制 Shuffle。
- 诊断随 clone 和必要准备保留；修改估计或通用节点替换清除已有诊断。本规则仅改变分布实现，经过合同校验后保留关系规模估计。开关作用于新查询的初始选择，不撤销已经构造的显式或已选广播节点；必要准备和 AQE 仍各自负责。

冻结计算只额外允许 HashJoin→BroadcastJoin：Join 类型、完整谓词区域、键及 NULL 相等模式、Hash 合同、桶数、输入端口/字段/槽和输出身份均须一致，仅输入域变为 ReplicatedBuild/PerPartition；已有 BroadcastJoin 的角色冻结仍保留。编码后按原生树真实左右来源核验 roles，Inner 可广播任一侧，Right 只广播左侧，Left/Semi/Anti 只广播右侧；不交换原生逻辑树、不改变公开输出顺序。Task 读取继续要求 build 的完整 Broadcast 输入、probe 的原分区和原读取种类，不能靠交换角色绕过完整域校验。节点内 Join 算法仍由 DuckDB 负责，不迁移 Spark JVM HashedRelation 或对象广播。

配置：master `--auto-broadcast on|off`，`--auto-broadcast-threshold-bytes N`；API 对应 `NativePlanningOptions` 和 `PhysicalOptimizerOptions`。未知或非法开关值拒绝，阈值接受有符号整数（负值关闭自动选择）。关闭初始自动广播不关闭显式策略或 AQE 广播。

非等值 Inner/Cross 的自动左右广播选边用行数乘估算输入行宽比较字节阈值，并独立比较 `--non-equi-broadcast-max-rows`，两项均通过才是候选，保留等字节选右，不伪造 Hash 键；显式策略、未知回退及完整行为合同见[物理 Join 选型](../design/planning/operators.md#分区非等值-inner-join)，新方向的门禁见[Task76](protocols/task.md#task76innercross-左侧完整复制)。其他 Join 的合法侧不随此扩展。

实际读取 Spark v4.0.1 的 [JoinSelectionHelper](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)、[SparkStrategies.JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)、[SQLConf](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala) 及 [JoinSelectionHelperSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/JoinSelectionHelperSuite.scala) 的单侧、双侧、无提示和禁止候选场景。采用大小/合法性及显式优先机制；本项目明确保留 optional 未知与合法 Hash 回退，不迁移 Spark 其他 Join 算法回退、通用 SQL Hint 解析、AQE 运行时阈值或广播对象物化。左右物理转换另实际读取 Spark v4.0.1 的 [BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala)、[HashJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的 build/stream 与原输出顺序分离、合法侧和单侧广播分布，以及 `JoinHintSuite` 的 BuildLeft/BuildRight 和非法 outer 侧反例。未运行上游测试；不新增运行期失败改选 Hash、广播内存保证或恢复机制。

当前验证入口为 `native_physical_pipeline`：变长字段 source 的自动广播开关、重复/NULL 行袋、Semi Join 大小传播，以及生产编译与片段冻结拒绝检查、双 Worker 下的左右自动广播、未知/关闭/显式策略、重复来源袋、多 probe 分区、NULL 安全键、残余条件、左右外连接及空 build。独立片段编解码/规则开关由 `native_fragment_codec` 验证，Worker 读写/资源边界由 `worker_execution` 验证；旧入口及迁移对应见[测试归属](../testing/README.md#退役入口的断言归属)。

<a id="优先原则"></a>
<a id="源码边界审计"></a>
<a id="rbo已有能力及暂缓项"></a>
<a id="可关闭的安全投影规范化"></a>
<a id="基础-rbo-规则的适用边界"></a>
<a id="建议实施顺序与验收"></a>
<a id="spark-401对照"></a>
<a id="规则执行与诊断契约"></a>
<a id="cbo候选决策与诊断契约"></a>
<a id="预计与实际反馈关联"></a>
<a id="多分组域的共同输入"></a>

以上历史专题的实现与专属测试均已退役；保留定位锚点，以便既有引用落到本页的当前入口说明。

### 分布式 GROUPING SETS 与 IN 表达式

原生分布式规划默认开启 `distributed-grouping-sets`：在固定 DuckDB 的节点内 grouping_sets 级联改写之前保留分组集合，再按其显式分支算法构造共享输入 CTE、独立普通聚合、合成 NULL/GROUPING 常量和 UNION ALL。各 occurrence（包括重复集合和空集合）独立保留；易变输入沿固定 `AggregateRewriteHelper::StageVolatileAggregateInputs` 提前求值，所有分支通过精确 ColumnBinding 重绑读取同一输入。普通分布式聚合和必要 Exchange 继续由既有 PP/RDD/Stage 合同承担，未新增 Worker 算子、线协议或调度权威。超过既有 1024 展开界限的集合可进入完整原生分组路径。若该路径需要将多个输入分区的业务数据经直接 Gather 送入一个原生 GroupingSets Task，Stage 生成前报能力错误；一个输入分区可继续执行。关闭该开关保留 DuckDB 的原始级联/保守分组路径，仍执行相同的分布准备和校验。

分组集直接消费带窗口的单输入闭合区域时，若区域先从扫描、过滤、投影或这些来源的 UNION ALL Gather 多个分区的行再执行窗口，同样在 Stage 生成前拒绝。窗口后保留的 LIMIT 不改变窗口读取完整输入的要求。已在窗口前进行归约的输入、聚合状态汇总和实际单生产分区按各自的分布合同判断。

分布式展开在 DuckDB 的初始优化之后创建普通聚合分支。新分支含 DISTINCT 聚合时，沿 DuckDB 的 DISTINCT 重写配置调用同一个 `MultiStageAggregateRewriter`，再交给物理规划。固定 DuckDB v2.0.0 的 `optimizer.cpp` 将该重写排在分组集展开之后，`multi_stage_aggregate_rewriter.cpp::CreateDistinctBranch` 将 FILTER 谓词保留在去重键中，使没有合格输入的分组仍能进入最终聚合。对应上游断言见 `test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`。lemo 将同一重写限定在新生成的分支内，集合出现次数、合成 NULL、HAVING 及物理分布校验沿原路径处理。

`build_native_logical_query` 在交出拥有会话和优化后树的 `NativeLogicalBuild` 前完成上述展开。`build_native_physical_plan` 消费该对象，将展开后的共享读、普通聚合和 UNION ALL 交给各自的 PP 构造器，聚合分支沿普通规划合同选择 Partial/Final 或 Complete。仍为原生分组集的节点在 Draft PP 以 `GroupingSetsSpec` 冻结集合、绑定键和合成 NULL 输出，声明单个完整输入。`prepare_physical_plan` 按此输入要求补齐 Gather，`lower_physical_partitions` 生成实际分区读取，`validate_partitioned_execution` 用 Prepared PP 和 RDD 检查完整输入后备的收集边界。通过后，Stage 展开按已选读取映射生成 EP，片段编码复核冻结的区域绑定。

Spark **v4.0.1** 的 Analyzer 先生成 Expand 和普通 Aggregate。SparkStrategies 将 Expand 映射为 ExpandExec，后者在子 RDD 的各分区求值并声明未知输出分布。AggUtils 选择 Partial 和 Final，EnsureRequirements 满足 Final 的分布要求。生产 Catalyst 读取对应保留 LP 展开、PP 选择聚合实现和物理准备三个边界，其空分组语义由[单输入展开](spark-plan.md#native-count-grouping-sets)补齐。上文的共享输入独立分支描述 DuckDB 逻辑计划路径。核对了上游空集合、计算键、GROUPING 和重复集合场景，未运行上游测试。[Analyzer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala) · [SparkStrategies](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) · [ExpandExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ExpandExec.scala) · [AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) · [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) · [grouping_set.sql](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/resources/sql-tests/inputs/grouping_set.sql)

如果原生分组集后备的输入已经是 Single，校验沿已知的单输入物理链检查局部投影/过滤、共享 CTE 的转发节点、Sort、Top-N 和 Limit，找到第一个接收多个真实生产分区的 Gather 后核查其输入。已在 Single 上执行的局部候选及只读取一个分区的 Gather 可以继续向上追溯。只有通过扫描、局部计算、共享 CTE 的转发节点和 UNION ALL 证明该 Gather 集中多分区业务原始行时才拒绝。局部 Top-N/Limit 候选、聚合状态和实际单生产分区保留各自的合同。其他算子或多路输入在证明范围之外。分区证据来自 Prepared PP/RDD，检查在 Stage 生成前进行。

此处参考 Spark v4.0.1 的 [TakeOrderedAndProjectExec.doExecute](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 和 Doris 3.0.3-rc01 的 [LogicalTopNToPhysicalTopN.twoPhaseSort](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalTopNToPhysicalTopN.java)。前者先按分区保留有界候选，后者显式区分 `LOCAL_SORT → MERGE_SORT` 和完整输入的 `GATHER_SORT`。lemo 复用既有候选合同，仅对原生分组集后备检查完整输入收集。核对了 Spark 的 `TakeOrderedAndProjectSuite`，未运行上游测试。

原生分组集保留 DuckDB 压缩后的键及其恢复投影。固定 DuckDB v2.0.0 的 `compressed_materialization.cpp::CMHelper::CreateIntegralCastCompress` 根据统计范围选择无损窄整数 CAST 并以 `CMUtils::MarkCast` 标记，`compress_aggregate.cpp::CompressedMaterialization::CompressAggregate` 保留键绑定和恢复投影。lemo 复用已标记的直接窄整数 CAST 追溯原始物理输入列，窄化及恢复继续在 Worker 原生区域内执行。上游 `compressed_materialization_grouping_sets.test` 提供合成 NULL、结果类型恢复与压缩计划依据。

分布式规划默认关闭节点内 `in-clause` 优化，将 IN/NOT IN 保留为原生表达式执行，避免常量列表变成 MARK/CHUNK_GET 后扩大完整子查询域；不是把 MARK 当作 INNER Join 或丢弃 NULL 语义。显式 `in-clause=on` 可恢复原有节点内改写，原完整子查询封闭与标量基数守卫继续生效。仅分布式规划连接采用这些默认值，独立 DuckDB oracle 和任务局部配置不改动。`grouping-sets` 控制原生内核规则；启用分布式展开时由后者优先保留集合，关闭分布式展开后才沿内核配置处理。

源码依据：实际读取固定 DuckDB v2.0.0 `grouping_sets_optimizer.cpp::TryExpandGroupingSets/TryRewriteGroupingSets`、`aggregate_rewrite_helper.hpp`、`in_clause_rewriter.cpp`，以及 `grouping_sets_optimizer.test` 的开关、NULL、重复/空集合场景。显式分支展开适配其原算法；不复制级联 state CTE。另读取 Spark commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala::constructExpand/constructAggregate`、`DataFrameAggregateSuite`，Doris `3.0.3-rc01` 的 `NormalizeRepeat::normalizeRepeat` 与 `NormalizeRepeatTest` 的 NULL 保留断言。采用分组输入与合成键分离、出现次数及 NULL 保留语义；此实现是共享输入后的独立聚合分支，并非 Spark Expand 或 Doris Repeat 算子的移植。空输入由各分支普通全局聚合负责，聚合失败、取消、重试和物化仍沿既有路径。未执行上游测试，未验证远端性能。

### 有限求值域的安全输入前置

`closed-input-pushdown` 默认开启：有限求值闭合域内，仅 Filter/Projection 候选可沿既有普通 PP 提前物化；整个候选子树须通过 `closed_input(..., false)` 的类型、ColumnBinding、CTE 所有权及非易变、不会抛错证明。证明不继承父级 LIMIT 的完整输入假设。可能抛错的 CAST、聚合最终化、标量基数守卫及 LIMIT 留在原闭合域；不开启聚合状态传输或共享等价中间结果。关闭此开关保留原来仅来源/既有共享输入外置的有限域计划，仍执行完整的分布准备和校验。

源码参照为固定 DuckDB v2.0.0 的 `modules/query/optimizer/src/pushdown/pushdown_projection.cpp`：检查易变性及 `CanThrow`，保留求值屏障并按 ColumnBinding 精确重绑；同时阅读 `test/sql/filter/test_throwing_filter_pushdown.test` 中已过滤坏值、有限读取与真正到达坏值的反例。lemo 适配的是已有物理域的安全输入切分，不复制内核过滤改写，也不改变任务调度、恢复或内核算子。未执行上述上游测试。

## 计划派生结果的复用

AQE 候选接纳与后续派发共用每个 Stage/variant 的不可变 `StageTaskBase`。只有片段全部字段和表写动作相同时才沿用基版本；任务输入、范围、输出布局及 Worker 能力仍逐 Task 检查。候选被拒不改变当前基底，安装成功后沿用已接纳的基底；在途 Task 保持原计算版本。原生规划保留 lowering 前后两份实际不同图的校验，移除仅追加策略说明后的第三次整图校验；AQE Join envelope 保存已解析的 owned 区域，每次候选修改独立副本，片段判等直接比较全部字段，外部 codec 校验不变。

实现参照 Spark v4.0.1 `QueryStageExec.newReuseInstance` 对物化结果和错误引用的复用、`AdaptiveSparkPlanExec` 对当前/候选内存计划的比较及安装，以及 `AdaptiveQueryExecSuite` 的 Exchange reuse 与 AQE 开关结果对照。lemo 复用的是任务计算基底，不新增 Exchange 等价复用规则；保留自己的协议能力接纳、图校验、generation/Attempt 围栏及恢复权威，未运行上游测试。


### 分布式 TopN 候选

`distributed-topn` 默认开启，选择分区内 N+offset 候选与最终完整 TopN；关闭只省略该候选，保留必要准备及全局 TopN 的物理准入，已证明的多分区源记录集中在 Stage 前拒绝。它独立于 DuckDB 的 `top-n` 关系改写，后者关闭后不再假定实际树含 TopN；也不扩充窗口排名或 WITH TIES 的资格。字段、数量、作用域及版本合同见[物理设计](../design/planning/operators.md#topn-的局部候选与最终选择)。

### 复合 Hash 沿用的上游依据与边界

固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ShuffledJoin.requiredChildDistribution/outputPartitioning`、`basicPhysicalOperators.scala` 的Project/Filter属性传播、`EnsureRequirements` 及PlannerSuite的SPARK-33399/SPARK-33758别名与键不可见反例已读。采用完整键共置、合法保留侧和投影可见性规则；保留本项目精确有序键/固定DuckDBHash/桶数要求，不引入Spark一般表达式等价、子集键匹配或PartitioningCollection跨来源组合。DuckDB保有局部Join/Filter/Project和Hash；无新增执行阶段、逐行函数或状态编码。上游测试未运行；本项目验证范围由C02修复记录中的实际报告给出。

### 普通 Hash Window 输出沿用

已满足完整窗口分区组的普通Window保留输入普通Hash元组，要求全部路由键仍以相同ValueId/类型/比较语义可见；窗口结果列不充当输入键，删除或计算替换键失去本事实。选择器只授权不含AggregateState的普通Hash Window输出，不授予Window消费者省交换资格；内部combine_aggr状态窗口继续独立格式49。下游HashJoin/普通分组聚合消费者仍独立满足键序、Hash和完整桶域，复用关闭保留Exchange；本项不宣称输出物化顺序。

格式61/Task72用Worker从实际LogicalWindow重建的输入列映射证明输出来源，全图继续追溯真实Shuffle/Narrow域。固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的WindowExecBase输出保留child.partitioning，以及DataFrameWindowFunctionsSuite SPARK-38237完整键分布测试已读；固定DuckDB2.0.0 LogicalWindow::GetColumnBindings/ResolveTypes、plan_window.cpp原输入列/窗口附加列及test_basic_window.test已读。采用分布保留、完整组和原列身份约束；保留DuckDB局部排序/帧和本项目精确有序Hash键，不迁入Spark外部Sort、子集匹配或一般别名等价。上游测试未运行，无新阶段/值计算/编码层；执行恢复继续归既有Task/Attempt权威。

### 复合聚合输出与消费者

格式62/Task73同时携带完整输入组键序列及直接组输出来源。对于PartialAggregate和PartialGroups，声明的是当前已证明的Hash输入域，不是把所有局部聚合升级为必须先Hash；未选复用的旧局部聚合继续Any输入、旧格式不变。Worker按实际普通LogicalAggregate重证组索引与直接输入，聚合结果索引和GroupingSets不能冒充组键；全图以完整元组追溯实际Shuffle/Narrow桶域。状态导出、combine、finalize继续使用固定DuckDB原生函数。

沿用已读固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的BaseAggregateExec分布/输出映射、EnsureRequirements、PlannerSuite的聚合别名与分布测试；本次复读BaseAggregateExec及对应PlannerSuite路径。已读固定DuckDB2.0.0 LogicalAggregate::GetColumnBindings/ResolveTypes，组列与聚合结果属于不同binding域。采用完整组与合法输出属性保留；不引入Spark一般表达式等价、组键子集/重排匹配或改变DuckDB状态求值与失败/恢复权威。上游测试未执行，无新增阶段或中间状态编码。

### 普通 DISTINCT 与 Set 输出沿用

普通DISTINCT在全部既有路由键仍以直接列身份可见时保留输入普通Hash；INTERSECT/EXCEPT的ALL/DISTINCT从左输入同位置原值映射输出Hash键，输出ValueId可以不同，类型/比较域仍须精确匹配。双侧完整桶域、原生全部列比较与次数语义保持；不声明输出有序，不把UnionAll或DISTINCT ON纳入本证明。

格式63/Task74仅接纳普通HashDistinct或HashSet，Worker从实际LogicalDistinct/LogicalSetOperation及投影重证来源；Set只允许左值来源，不能用右侧同类型列冒充。下游已有HashJoin/普通分组聚合消费者可在完整匹配时省交换，源Shuffle/Narrow仍独立追溯；Distinct/Set自身尚未加入省输入Exchange的消费者选择。复用关闭保留保守交换，桶组、无法证明的键序/别名仍不沿用。

沿用已读固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的ReplaceDistinctWithAggregate/ReplaceIntersectWithSemiJoin/ReplaceExceptWithAntiJoin、BaseAggregateExec与ShuffledJoin保留侧，以及对应ReplaceOperatorSuite/DataFrameSetOperationsSuite。已读固定DuckDB2.0.0 LogicalDistinct保留child bindings、LogicalSetOperation生成新位置bindings、plan_distinct.cpp及plan_set_operation.cpp，采用原值来源和完整组/次数约束；保留DuckDB局部实现，不迁移Spark集合改写。上游测试未执行，无新阶段、I/O编码或恢复权威。

## Runtime Filter 的选择与扫描辅助

本节描述独立可选优化的基础接口与首期实现边界，不代表远端 SF10 性能验收。Runtime Filter 默认开启，通过 `--native-optimizer-rule runtime-filter=off` 可显式关闭；关闭时不安装准备工厂、不增加等待或辅助输入。Q58 的半连接下推是业务逻辑计划的独立等价改写，不随 Runtime Filter 开关变化。AQE 更换活动计划后，行过滤辅助输入仍停用；受管文件裁剪仅在重新核对目标计算、来源文件集合、生产端输出 Schema 和原业务 Broadcast exchange 的完整消费关系后复用当前计划的已选输出，否则保守扫描。

跨角色准备、期限与物化视图合同见[执行准备](../design/distributed-execution.md#可选扫描准备与-runtime-filter)；本节维护具体选择及消费边界。

Worker 恢复真实输入后，先将已选比较 Join 包装为 `LogicalMapJoin`，保留 Join 顺序与 build/probe 角色。固定 DuckDB 2.0.0 的后置 `OptimizerExtension` 在本地列裁剪和投影调整完成后，为这些 Join 调用原生 `JoinFilterPushdownOptimizer`；独立 Map、组合执行区域和扫描键域准备使用同一入口。临时原生 Join 视图以投影保持包装的输出绑定，规则完成或抛错后按逆序恢复包装，不重新优化 Join 顺序、不新增分布式依赖、辅助输入或协议。过滤目标在物理生成前核对最终扫描的绑定、列位置、过滤集合身份和存储类型，真实内部失配明确报错。不能在列裁剪之前保存位置编号，再期待普通表达式重写同步维护包装内部的过滤元数据。

原生规则决定 Join 类型、比较条件和扫描端的适用性；关闭 `join_filter_pushdown`、`extension` 或整个本地优化器时跳过可选后置规则，原业务 Join 仍执行。实例只注册无 Task 状态的回调，过滤对象由当前查询计划持有。依据为固定上游 `optimizer.cpp` 的列裁剪与 Join filter 顺序、`optimizer_extension.hpp`/`loadable_extension_optimizer_demo.cpp` 的后置接口、`join_filter_pushdown_optimizer.cpp`、`physical_hash_join.cpp` 和 `multi_file_column_mapper.cpp` 的位置消费，以及 `test/optimizer/pushdown/join_filter_pushdown.test`；未运行上游测试。项目合同夹具核对优化开关、重复/NULL/空 build、outer/semi/anti 行袋，以及宽表高编号连接键经列裁剪/重排和共享执行区域后的过滤与独立 SQL 结果。

### 独立模块的支持范围

纯选择规则在 `optimizer/runtime_filter.cpp`；原生表达式证明在 `native_planning/filter_proof.cpp`；Stage 映射、环检查与有限等待策略在独立 `runtime_filter` 模块；入口层仅组合。master 不包含 Runtime Filter 规则或键集合，生命周期仍由原有输出与查询所有者维护。扩展通过每次读取当前完整域响应失效，不缓存已失效的选中事实。

首期只接纳 Inner 普通等值业务 Join、同类型有符号整数直接键和已选小型广播 build。单跳基础路径及多跳扩展均要求来源证明；仅经过已证明安全的逐行 Filter/Project、Inner Join、Exchange，外连接只允许沿保留侧追踪直接字段。对重复值槽、共享输出、多消费域、未知/超预算规模、派生键或键类型转换、函数计算、聚合、外连接补NULL侧、Anti、LIMIT、窗口与不明确映射保守跳过。build 接受可证明重复读取语义稳定的固定来源及简单 Filter/Project；受管文件裁剪还可使用已选且完整的 RightSemi 输出作为过滤后的业务键域，仍须核对实际业务 Join 的 Broadcast 消费和固定快照字段。生产 Stage 依赖目标扫描 Stage 时不接纳，禁止增加循环等待。

跨 Stage 多跳传播复用已存在的小广播输出：规划器沿普通 Inner 等值键建立字段来源关系，以具有业务谓词的小维表为起点，允许已被键域限制的小维表从另一整数列继续发布键域。独立起点须估算不超过1MiB；每个中间来源须是已经选中的、估算解码大小不超过8MiB的单来源 Filter/Project 广播输出，实际完整域传输仍受原有1MiB存储字节上限约束；不复制业务 Join 子树、不增加业务 Stage 或公共协议。目标来源及字段路径要求单消费者；键的只读来源追踪与提前裁剪目标分开证明，来自另一生产分支的可能抛错表达式不因此被删除或重排；无法提前裁剪的生产路径必须已位于现有Exchange物化边界后，防止过滤后的空对端跳过其求值；目标裁剪路径仍保留异常求值屏障。只允许穿过安全 Filter/Project、Inner Join，或外连接的保留侧，不穿过外连接的补 NULL 侧、聚合、窗口、LIMIT 或共享求值屏障。表达式证明沿DuckDB的不会抛错、非易变且一致的求值合同接受安全残余表达式；这不把计算后的派生键当作来源直通列。

选择器的工作队列只扩展从有效过滤来源可达的路径，不把未过滤小表独立当作新起点。编译器同时核对业务依赖和已接纳的辅助依赖，拒绝环、同 Stage、自依赖和多义映射。完整输出的选择/租约仍由原有运行时拥有；没有新增派发或恢复权威。中间过滤未就绪或被省略时，其完整业务输出仍是安全的键域超集，不得误当空集。

收益准入先采用保守的有效过滤来源策略：小型 build 还必须在自己的安全来源链上具有原生 owner 可识别的业务过滤谓词。owner 通过只读回调提供事实，独立 optimizer 规则决定准入；probe 的过滤不能当作 build 的过滤。首期按原始 owned Query 的直接来源实例及当前作用域输入序号，识别 WHERE 中列与常量（包括仅包裹常量的 `CAST`）的比较以及保守的 AND/OR 组合；此处只证明常量侧不引用来源列，不预先求值或吞掉转换错误。不以优化后谓词的存在代替来源证明，Join 推导的值域条件和 `IS NOT NULL`、常量条件不算独立起点；可选动态过滤仅作为从已准入起点继续传播的路径依据。同一输入来源端口重复出现、子查询结果再过滤或无法识别时保守跳过，不能把一个别名的过滤借给另一个别名；无回调也跳过。`runtime_filter_admission` 记录 `skipped_no_reduction` 和后续候选数量。该策略不构造缺失的 NDV，不把存在谓词等同于已测净收益；未筛选但实际键域很窄的 build 也会保守跳过。列统计交集、完整成本模型、运行时暂停及原生过滤对象跨 Task 接入不在此范围。关闭开关仍完全不调用准入回调，不改变固定执行图。

编译附件保留业务 Join，只额外声明 build 输出到原始 Scan 的完整键域限制。单跳有限等待100ms；多跳按已接纳辅助链深度给予100ms/跳、最多1000ms的固定等待期限，重复轮询不续期，超时后照常提交；就绪的过滤输入由当前选中输出绑定到请求。Worker 能力不足时客户端去掉可选扫描准备，仍提交原业务 Task。

普通扫描 SEMI 的候选映射还要求已证明的业务 Join 与目标 Source 不在同一个 Stage；同 Stage 的受管文件裁剪有下述单独条件。Join 身份来自物理候选、执行区域来自 lowering trace；同一 Stage 已能由 DuckDB 沿原有业务 Join 提供本地过滤，不重复添加扫描 SEMI。缺失或多义的 Join 映射保守跳过；此规则只决定可选附件，不修改 Stage/Task 图或业务 Join。`runtime_filter_selection` 记录候选、安装、同区域及多义跳过数量，Worker 的 `optional_scan_input_ready` 记录实际辅助输入准备；采集容器日志必须保留 stdout 和 stderr。

直接日期条件的常量侧即使被识别为有效来源，同 Stage 的文件裁剪仍要求目标受管快照的分区字段匹配，并证明每个目标 Task 都消费这一完整广播；条件不满足时保守跳过。跨查询块的 UNION/CTE 来源也不由该直接来源证明追踪。来源准入、附件安装和实际减少扫描文件是三个独立的验收事实。

<a id="runtime-filter-subquery-partition-pruning"></a>
### 子查询约束的日期广播裁剪

Q58 的三个销售分支用嵌套标量子查询和 `IN` 求目标周。基线 `5073c84d` 在物理规划阶段把普通 Join 封入无流输入的 `ClosedSubquery`；修复后，已有分布式构造支持的 ComparisonJoin 在封闭子查询子节点输出处分界。原样执行随后暴露另一层缺口：三个业务广播来自完整 `date_dim`，不是目标周的 `date_sk` 键域；仅放宽[来源谓词识别](../../modules/query/native_planning/src/query/filter_proof.cpp)会得到错误的裁剪依据。

当前[原生逻辑改写](../../modules/query/native_planning/src/query/physical.cpp)仅在 RightSemi 的普通等值键直接属于下层纯 Inner Join 的一个输入、输出列编号和类型保持一致时，把半连接移到该输入上；生产侧标量子查询仍由原计划求值。过滤后的日期维表输出成为事实表业务 Join 的实际 Broadcast build，[选择器](../../modules/query/optimizer/src/runtime_filter.cpp)将已选完整 RightSemi 输出视为候选键域。受管文件裁剪沿现有可选准备读取选中输出；AQE 修订后逐项重核目标计算、来源文件、生产 Schema 和原业务 Broadcast exchange 的完整覆盖，失配或版本失效则扫描原文件。编译与修订重核共用[完整广播消费判定](../../modules/query/plan/include/lemo/plan/broadcast_coverage.hpp)，不能把来自相同 Stage 的另一条广播误认作业务 Join 的键域。固定 Spark 4.0.1 `PartitionPruning.scala`/`PlanDynamicPruningFilters.scala` 提供“过滤侧完整域、可复用广播或独立子查询、无收益则放弃”的依据；本项目只复用业务侧真实过滤输出，不复制子查询或增加业务 Stage。DuckDB 2.0.0 `filter_pushdown.cpp`/`pushdown_semi_anti_join.cpp` 的过滤下推发生在 Join 重排前，尚不处理重排后出现的 RightSemi；本项目补此窄范围重排。上游源码已静态阅读，未运行上游测试。

验收以原样 Q58、同一快照和资源对照开关核对三表实际打开文件及有序结果；空域、NULL、标量子查询错误和广播版本失效属于本机制的失败边界，未经相应验证前不能外推为完整覆盖。

<a id="runtime-filter-shared-aggregate-partition-pruning"></a>
### 共享周聚合的日期分区裁剪

**未实现目标，已接受待实施。** Q59 的两个分支分别用月份条件筛选周，随后消费同一个 `wss` 聚合。当前 [Runtime Filter 选择器](../../modules/query/optimizer/src/runtime_filter.cpp) 在聚合和共享求值路径停止追踪，原样 Q59 记录 `candidates=0`、`installed=0`。本地开关对照均打开 151 个分区、181 个文件，100 行与 DuckDB 同序一致。复现用统一 runner 的 `pg_iceberg_master_scan`，设置 `LEMO_MASTER_SCAN_DAILY_QUERY=q59`。

Spark 4.0.1 本地对照使用同一批 75,500 行销售数据，按 `ss_sold_date_sk` 重写为 151 个 Parquet 日期分区，并显式保留该键的 BIGINT 类型。原样 Q59 在 DPP 关闭、DPP 开启及 DPP+AQE 开启时均返回相同的 100 行；前两组销售 Scan 均读取 151/151 个分区和文件，AQE 最终计划中的两个销售 Scan 也只有 `IS NOT NULL` 分区条件，没有动态裁剪表达式。Spark 将共享聚合展开为两个销售分支，常规 DPP 未从下游月份条件推导出完整日期键域。因此本目标是超出该对照中 Spark 常规 DPP 的跨聚合约束推导，不能当作既有 DPP 规则的遗漏来修。该对照重写了物理文件布局，不用于比较 Spark 与 lemo 的文件数或耗时。

后续证明共享聚合所有消费者所需分组的并集，将周键映射成完整日期键域，再评估能否复用已有固定快照的 Split 裁剪。跨月周须保留参加该周聚合的完整日期，任一消费者缺少安全约束时保留原扫描。验收覆盖原样 Q59、两个分支的不同月份条件、跨月周及存在未受约束消费者的反例。

<a id="runtime-filter-partition-pruning-validation"></a>
### 受管分区裁剪的性能与恢复验证

**证据缺口，待专项验证。** 2026-11-16 本地 SF10 先关后开各执行原样 99 条 SQL 一轮，共用构建、双 Worker 配置及三张销售表的销售日期快照。两轮各成功 99 条，按该次要求记录了返回行数，省略 DuckDB 结果比对。开启时 41 条触发裁剪，其中 40 条实际少打开 Parquet 文件。累计 SQL 耗时为关闭 571.7 秒、开启 548.1 秒。未触发裁剪的 58 条累计从 339.2 秒变为 344.7 秒。本轮报告位于 `runs/pg-iceberg-vcph_nx3/pruning-sf10-comparison.html`，单轮先后顺序和本地缓存波动仍需控制。

验证优先核对首次 manifest 保留分区值及派发取键成本，使用固定快照交替运行开关，分别比较全量与触发裁剪的查询。真实 HDFS 仍需补同配置测量和广播失效故障注入，核对旧 Attempt 输出撤销、新版本重筛及无法取键时的保守扫描与查询正确性。本次销售日期布局的 Q62 使用发货日期过滤，发货日期分区已有独立小样本对照。

### 原生消费及成本

首期传输复用完整的小型广播输出，而不是自定义 Bloom 二进制或 master 构造的 IN 数组。扫描 Worker 以这些已核验文件绑定 DuckDB 原生 SEMI 键域限制，保留探测行的重复数、普通等值的 NULL 语义和完整空域语义，再在最终 Worker 逻辑计划上调用固定 DuckDB `JoinFilterPushdownOptimizer` 连接原生 Join/Scan。所有匹配、哈希构造、扫描过滤及 spill 由 DuckDB 执行；不添加逐行回调或 Task I/O 编解码层，不重新解析业务 SQL。该额外 SEMI 是原生键域消费适配，不替代后面的业务 Join。

完整小输入可能在多个 Worker 上重复准备，并增加下载、绑定、原生哈希构造和扫描等待；缓存命中不等于这些成本消失。`optional_scan_input_ready` 记录准备耗时与目标位置，跳过记录说明原因。收益须比较扫描/Exchange 输出与端到端成本，不能由过滤器生成或绑定成功推断 Parquet 裁剪成功。首期不承诺 Bloom、分区 build 合并、运行中推送或迟到更新，也不移植 Doris 的全部执行恢复机制。

已取得的辅助输入绑定具体生产 Attempt、incarnation、端口/分区、Schema 和摘要，租约覆盖扫描执行。后续生产位置丢失不改变已验证不可变内容；未取得的可选输入可以省略。正在计算时发生的本地读取错误不伪装成已过滤成功；业务输入恢复仍只由原有数据依赖驱动。

### 上游依据与验证边界

多跳选择对照 Spark v3.5.2 的 `InjectRuntimeFilter.scala`（等值键、选择性来源和成本准入）与 `InferFiltersFromConstraintsSuite.scala` 的多表 Inner、Full Outer 反例；消费对照固定 DuckDB v2.0.0 的 `join_filter_pushdown_optimizer.cpp`、`pushdown_inner_join.cpp` 和 `join_filter_pushdown.test`、`join_filter_build_side.test`。采用安全键关系和原生SEMI消费；保留区别是复用已有小广播输出逐跳传播，不复制Spark子查询、不跨进程传递DuckDB动态过滤对象。未执行上游测试。

实际核对 Doris `3.0.8-rc01` 提交 `09b0cc49a60ffdd444df3e40e5f3dc180299b561` 的 `RuntimeFilterGenerator`、`RuntimeFilterPushDownVisitor`、`IRuntimeFilter::publish`、`RuntimeFilterMgr` 与 `RuntimeFilterConsumer`：采用规划证明过滤关系、只使用完整生产域、过滤可选和有界等待的语义。不同之处是本项目不从引擎内部抽取哈希状态、不设置独立过滤合并服务，首期复用现成的小广播文件且只在启动前绑定。

收益准入另核对同提交的 `RuntimeFilterPruner::visitPhysicalHashJoin/visitPhysicalFilter/isEffectiveRuntimeFilter`，采用有效业务过滤来源准入及无依据时保守裁剪的策略。Doris 的列统计 NDV 交集分支和有效过滤器传播未移植；本项目使用更窄的原生谓词识别，并排除仅由 Join 产生的非空守卫，不承诺与 Doris 选择相同候选。未运行 Doris 上游测试。

实际阅读固定 DuckDB v2.0.0（源码归档 SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `join_filter_pushdown_optimizer.cpp`、`physical_hash_join.cpp` 和对应头文件，以及 `test/optimizer/pushdown/join_filter_pushdown.test`、`test/sql/join/external/external_join_runtime_filter.test`。复用原生动态过滤的类型/Join 限制，保留 build spill 与错误估算不能丢失匹配行的约束；未运行上游测试，也未证明完整 Doris 机制迁移。仓库聚焦测试入口为 `runtime_filter_contract`、`physical_optimizer`、`task_protocol`、`master_control`、`master_control_recovery` 和 `native_runtime_filter`；实际报告才是运行证据。


<a id="metadata-only-query"></a>
## 元信息查询优化源码与原生物化

固定 Spark 4.0.1 OptimizeMetadataOnlyQuery 已按源组装进 SparkOptimizer 的同名 batch，保分区列/过滤/aggregate 资格、Hive 预剪/按谓词列目录/直接列目录三个分支和精确关系替换。typed optimizerMetadataOnly 保固定源默认 false 及其弃用状态；未借本迁移启用该策略或改变源对空文件的语义。

SessionCatalog 的 listPartitions/listPartitionsByFilter 为真实目录 provider 边界，默认明确拒绝。Session 提供 MetadataOnlyQueryHost，NativeReadSession 使用实际受控 NativePlanningConnection 装配 native host；目录常量由 DuckDB DataChunk/原 NativeLocalRelationData 承载，Cast 交现原生 binder/ExpressionExecutor，不引入业务行 evaluator 或 Task codec。支持的非 distinct 聚合以实际 Min/Max/First/Last builtin binding、回调和返回类型认证，未知 provider 保原计划，已识别 binding 的恢复错误传播；不按函数名或泛化 duplicate_agnostic 猜资格。

TIMESTAMP_TZ 目录常量要求实际 TimeZone 与源要求相同，缺失/不同时明确拒绝，不修改共享连接 setting。Hive 的真实目录 provider 尚未装配；FS 来源依实际 FileIndex，未提供假分区列表。原生 materializer 是已有边界的具体代码，不等于生产元信息查询已验收。

实际实读固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` OptimizeMetadataOnlyQuery 全文（SHA256 `80c50f41c0cead9d5857c6962bf9d955204f17e173ed2f16250721032f7e1aef`）及对应 suite 全文（SHA256 `22a75dba5133ce25c5ad59cf0aa641c57e9a1470b48eb06e2b94f336de47089a`），均核 inventory。测试源码主题包括开关、partition/distinct、Min/Max/First/Last、非分区/普通聚合/GroupingSet/Union 排除、子查询过滤、分区列顺序与千分区边界；未运行。固定 DuckDB 2.0.0 first_last_any/minmax 实际 factory 与原生常量 Cast/collection.Append 已核读。本包只写代码，未编译、测试、新增 tests 或 review，真实 catalog/文件生产链及相关运行验证未关闭。

<a id="runtime-filter-injection"></a>
## 固定 Spark 运行时 Bloom 注入规则（仅源码）

按固定 Apache Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 InjectRuntimeFilter.scala 全文翻译。该规则拥有选择创建侧/应用侧、等值 join 传递、便宜表达式资格、统计阈值、已有 DPP/Bloom 去重和单查询计数；不会拥有调度、Attempt、物化 ready 或数据源元信息提交。它与本页既有广播文件 + Native SEMI 生产路径分别核验；既有生产路径的结果不能证明本源码批次的 Bloom 实现。

| 源决策 | 当前源码合同 |
|---|---|
| 选择性创建侧 | Project 只传播过滤实际引用的便宜表达式；Filter 要求简单表达式和至少一次 isLikelySelective；join 重置旧谓词引用，仅在 join type 允许时沿等价键取另一侧的超集，stream 创建侧拒绝 |
| 应用侧成本 | 先确认键 lineage 可追至单一 leaf；取应用侧各 leaf scan 的最大字节数，未知默认大小当 0，不把 UNION 多个小扫描相加；creation plan 另按实际 sizeInBytes 与阈值判断 |
| Shuffle 条件 | 复用 JoinSelectionHelper 的 broadcast hints/大小与运行时 adaptive threshold；当前 join 或下方 Join/Aggregate/Window 需有可能的 shuffle |
| 防重复与预算 | 根 Filter 链按源检查同键 DynamicPruningSubquery；全子树按源 conjunct 检查已有真实 Bloom+单键 hash；左侧成功后不再尝试右侧，只有计划实际改变才增加计数 |
| 子查询 | 创建侧 hash → native Bloom AggregateExpression → Alias(bloomFilter) → Aggregate → ColumnPruning → ConstantFolding → 无相关 ScalarSubquery；应用侧 hash/membership 形成 Filter，沿原 ScalarSubquery 物化准备链消费 |

统计 rowCount 只在源 BigInt.longValue 的有符号低 64 位大于 0 时作为 estimatedNumItems，未定义/非正则使用源默认构造路径；不做有溢出 UB 的 C++ 截断或把未知行数伪装成 1。源参数策略通过 RuntimeBloomFilterSizing 传给实际原生绑定：expectedNumItems=1,000,000、maxNumItems=4,000,000、numBits=8,388,608、maxNumBits=67,108,864。typed 配置还保 runtimeFilter.number.threshold=10 且 >=0、bloomFilter.enabled=true、creationSideThreshold=10MB、applicationSideScanSizeThreshold=10GB，以及普通 broadcast=10MB/adaptive optional fallback；其版本/internal 性质按固定 SQLConf 登记。新 typed broadcast getter 本批只为该规则判定接线，不据此声称所有 planner 配置消费者已重接。

Bloom 的构建、NULL/空输入、merge、最终二进制、成员查询和 hash 必须由同一经资格确认的 DuckDB 内核族承担。RuntimeFilterBackend 只绑定真实表达式/聚合并报告已有谓词的实际 pre-hash key；不能按函数显示名字猜测 XxHash64/might_contain，不能用不兼容的 hash 或序列化造成 false negative。源 unary XxHash64 默认 seed=42；BloomFilterAggregate 忽略 NULL 更新、空集合结果为 NULL，MightContain 的空 filter/空 value 仍为 NULL。源码已读取这些约束，没有复制 JVM BitSet/Bloom bytes、C++ 逐行聚合或另加 Task codec。

SparkOptimizer 的原 InjectRuntimeFilter/FixedPoint(1) 批次现无条件装入真实规则，移除无 Join read-profile 的空批次替代。规则保顶层 correlated Subquery/配置关闭分支；当前实际 native RuntimeFilterBackend 未安装，或键域不获资格时保原合法计划，不生成假 filter、不消费预算、不宣称创建/应用成功。provider 声明可绑定后，错误的 hash/聚合/谓词类型与实际绑定异常不能吞成优化不适用。ScalarSubquery 的真实 collection backend、原生 Bloom/Hash family 及 Worker 执行仍未据此验收，MergeScalarSubqueries 的后续源码已接入，见[合并 owner](#scalar-subquery-merging)，其他默认优化器依赖仍在推进。

来源实际核读固定 InjectRuntimeFilter 全文、BloomFilterAggregate.scala 的构造/检查/NULL/merge/输出段、BloomFilterMightContain.scala 的输入/NULL/lookup 合同、hash.scala 的 XxHash64/seed，以及 common/sketch/BloomFilter.java 的 sizing 算法。固定源码 bare cache 的 HEAD 已核为上述精确 commit；没有引入 JVM 生产依赖。测试源码实读 sql/core 的 InjectRuntimeFilterSuite 300–331、390–420、421–443、444–520、520–558 的基本/传递 join、预算/DPP/阈值/复杂表达式/LeftSemi/Aggregate/Window 主题；BloomFilterAggregateQuerySuite 64–86/354–378 的参数、空输入/NULL/局部聚合主题。仅源码阅读，未运行上游 suites。

按用户要求本批仅写代码，未编译、测试、新增 tests 或独立 review；不把规则存在、缺 provider 时返回原计划或历史 Native SEMI 结果登记为生产 Bloom 闭合。

<a id="scalar-subquery-merging"></a>
## MergeScalarSubqueries 与临时引用（仅源码）

按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 MergeScalarSubqueries.scala 全文翻译规则、Header 缓存和 ScalarSubqueryReference。缓存只活在一次 apply 的当前 owner frame，保存输出属性、计划、独立 merged 标记及传递 reference 集合；不成为跨查询缓存、调度状态、已完成结果或新的物化权威。

第一遍按 transformUpWithSubqueries / transformExpressionsUp 访问确定、非相关 ScalarSubquery，先查 canonical-identical 计划，再尝试递归合并；缓存索引与 header ordinal 由临时叶子表达式保留，原 ExprId/native type/annotations 不丢失。候选在自身直接或传递 reference 集合中时不合并；相同计划只复用映射，真正结构合并才更新 merged 和属性集合。merged 不能由属性数量推断：不同 Project 可合并成只有一个成员的 header。临时引用无执行/eval API，不得成为 EP 计算表达式。

| 递归合并 | 源约束 |
|---|---|
| canonical-identical | 新输出与 cached 输出按位置建立 AttributeMap，复用原 cached plan |
| Project/两侧只一侧 Project | 先合并 child，再应用属性映射；只去掉一层 Alias 做 semanticEquals，cached 列优先，未出现的表达式追加 |
| Aggregate | 先证明两计划同一实现类别，随后合并 child；映射后的 grouping canonical 序列必须逐项且顺序一致，不为合并重排分组键；结果列表按同一 named-expression 算法合并 |
| Filter | child 合并后映射 new condition，再与 cached condition canonical 比较；不同谓词拒绝 |
| Join | join type 与 hint 相同；左右分别合并、按源合并 output maps，再比较可选 condition canonical 值；保 cached join 其余字段 |

第二遍按源缓存顺序移除临时引用；merged header 包装为 CreateNamedStruct(name/value...) AS mergedValue 的 Project，再生成 underSubquery=true 的 CTERelationDef。引用恢复为 GetStructField(ScalarSubquery(CTERelationRef(...), 原 ExprId), headerOrdinal)，未合并项恢复普通 ScalarSubquery；最后仅在存在 merged defs 时包装 WithCTE。CTE ID 用原 CTERelationDef.new_id 分配，不用缓存 index 假扮 CTE ID。保源临时 hint 丢弃范围，非相关 scalar 不因此转 Join。

规则保 subqueryReuse 禁用、顶层 Subquery 和顶层 WithCTE 的源跳过条件。SparkOptimizer 的 Once 批次现按源装配 MergeScalarSubqueries → RewriteDistinctAggregates，移除此前 read-profile 仅含后一条规则的替代；这不代表完整默认优化器其余缺口或实际子查询 collection 已关闭。

原 CreateNamedStruct 的计算类型由 DuckDB 绑定，本批复用既有 normalize_floating_numbers.bind_named_struct 服务，不另造计算器/类型表/codec。缺该可选 binder 时保原计划；已安装 binder 必须返回保持字段顺序、原属性身份且匹配实际 native binding 的 struct，实际错误不吞成优化不适用。Source supportsHashAggregate/支持 ObjectHash 的 UnsafeRow/JVM 对象条件不能当成 DuckDB 状态证据；Session 可提供 ScalarSubqueryAggregateSupport 的 Hash/ObjectHash/Sort 分类事实，规则只比较相等，不选择物理算子。unknown 不当作 Sort；当前该原生分类 provider 未装，需实现分类比较的结构 Aggregate 合并保守拒绝，canonical-identical 及其他可证明分支不据此伪造资格。聚合阶段与状态继续由原 planner/DuckDB 拥有。

来源实读固定 MergeScalarSubqueries 全文、basicLogicalOperators.scala 1175–1207 的实现支持条件、SparkOptimizer.scala 64–66 的批次顺序，以及本项目 QueryPlan 的子查询遍历、CTE、属性映射、ScalarSubquery 和原生 struct 绑定合同。测试源码核读 MergeScalarSubqueriesSuite 53–137、203–213、254–298、329–346、403–498、548–623 的 Project/Aggregate、混合实现/顺序、条件/类型差异、非确定性和不同位置合并主题。仅源码阅读，未执行上游 tests。

本批按用户要求仅写代码，未编译、测试、新增 tests 或独立 review；嵌套 reference 图寿命、默认 PG/多 Worker、实际 CTE/ScalarSubquery collection 和 native 分类适配未由此验收。不将源码两遍改写或可选分支未命中登记为生产重复计算已消除。


<a id="python-join-condition-extraction"></a>
## Python scalar 描述与 Join 条件提取

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `PythonUDF.scala` scalar 部分与 `optimizer/joins.scala:245–282` 已翻译到 `expressions/python_udf.hpp/.cpp` 和 `optimizer/extract_python_udf_from_join_condition.hpp/.cpp`。PythonUDF 保 name、function identity、实际 AnnotatedType、children、evalType、udfDeterministic、完整 resultId；结果 nullable，deterministic 要求声明及所有 children 确定，禁止普通表达式求值。canonicalized 只把 resultId 改为 ExprId(-1) 并 canonicalize children，复制不重新分配结果身份；result_attribute 沿原 AttributeReference 保 resultId 与类型附件。scalar 分类严格使用源 100/101/200/204 四项，不用名字或数值区间猜测。

PythonFunction 仅在既有原生边界适配为 NativeScalarFunction 描述符，比较/hash 委托其原合同；不导入 PythonFunction 的命令、pickle、进程或 JVM，对应计算与绑定继续由 DuckDB/插件负责。描述符可为空以表示尚未绑定的源规划描述，不因此授予执行资格；该表达式没有计算入口，也不替代普通 ApplyFunctionExpression。已解析 PythonUDTF 描述及其提取/逻辑节点已接续；PythonUDAF、多态 UDTF 分析与专用物理节点仍待后续完整模块翻译，本节不宣称整个 PythonUDF.scala 已完成。

规则以 PYTHON_UDF+JOIN 剪枝并自底向上遍历。只有 scalar PythonUDF 自身的引用同时不属于任一子侧时才外提；外层比较同时引用两侧而 UDF 仅用一侧时不外提。保 splitConjunctivePredicates 的源顺序，以整个 conjunct 分组，绝不拆开 OR；余下条件留在 Join，待提条件合取成 Join 上的 Filter，保原 join type/左右节点/hint。没有剩余条件时仅清空 condition 并警告，后继 CheckCartesianProducts 根据原 crossJoinEnabled 决定拒绝；不强制改变 joinType 为 Cross。非 InnerLike 在改写前抛 UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE，避免外连接与 Semi/Anti 的结果语义被 Filter 改坏。

PredicateHelper.can_evaluate_within_join 已保源 PythonUDF 的专用延后提取分支，仍先执行非确定性拒绝。现有 read-profile 批次装入真实提取规则，紧随 CheckCartesianProducts；Aggregate/Grouping 两条提取规则已按源接在其后，通用 UDF/UDTF 提取已接续，完整 Once 批次按固定源装配；逻辑装配不代表实际原生执行已验收。其他 Python 专用优化与物理消费者尚未因 scalar 描述加入而全部迁移。

来源实读 PythonUDF.scala scalar 定义、PythonRunner.scala:PythonEvalType、predicates.scala 的 canEvaluateWithinJoin、joins.scala 提取规则、SparkOptimizer.scala 批次及 QueryCompilationErrors 对应错误；实读 ExtractPythonUDFFromJoinConditionSuite 全部案例，包括单侧 UDF、跨侧、AND/OR、混合可求值、outer/semi/anti 拒绝及笛卡尔积开关。仅阅读测试源码，未执行。按用户要求未编译、测试、新增 tests 或独立 review；实际原生函数绑定、物理执行、PG/多 Worker、collector 寿命和全部 Python 提取链仍未验收。


<a id="python-aggregate-extraction"></a>
## Aggregate 与 Grouping Python UDF 提取

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `execution/python/ExtractPythonUDFs.scala` 中 `ExtractPythonUDFFromAggregate` 与 `ExtractGroupingPythonUDFFromAggregate` 两个完整 rule 已翻译到 `execution/python/extract_python_udfs.hpp/.cpp`，保持 execution 层所有权。批次顺序为 Join-condition 提取 → CheckCartesianProducts → Aggregate 提取 → Grouping 提取 → 后续 UDF/UDTF 提取；通用 UDF/UDTF 已接续，Once 批次不再受旧 read-profile 限制；原生物理绑定仍待接线验收。

Aggregate 规则只在 aggregateExpressions 中含 scalar PythonUDF，且该 UDF 无引用或子树含 AggregateExpression/与 grouping expression 语义相等的表达式时改写。逐输出依源 transformDown，把只能在 Aggregate 内求值的子表达式提为原 NamedExpression 或 Alias(..., "agg")，加入新的 aggregateExpressions，Project 中换为对应 attribute；未命中的原输出继续在 Aggregate 求值，Project 只引用其属性。保原 grouping、child、hint 和外层输出身份。源规则在这里不做 canonical 去重，不能把多个出现位置折叠成另一组列。

Grouping 规则随后处理含 scalar PythonUDF 的 grouping key。逐 grouping expression 自顶向下替换 PythonUDF，保源对 udfDeterministic 声明的断言；违反时抛内部错误，不在 release 构建静默绕过，也不自行补一遍 PullOutNondeterministic。canonicalized PythonUDF 的结构相等/hash 作为本次局部 map 的键，第一次出现建立 Alias(..., "groupingPythonUDF")，后续出现复用相同 attribute。再自底向上替换 aggregateExpressions 中命中 map 的确定性 PythonUDF；未命中者保留。新 child Project 严格按新增别名后接原 child.output 的顺序，不按集合去重或重新分配已有属性身份。Aggregate 保 grouping 顺序、输出别名和 hint。

两规则只改永久逻辑图，不增加执行阶段、协议、函数调用器或聚合状态权威；map/临时列表只活在当前 planning frame，实际字段由既有节点的 Member/Trace 承接。对表达式族的适配与原生函数资格沿[scalar 描述 owner](#python-join-condition-extraction)，此处不授予新计算资格。

来源实读固定 ExtractPythonUDFs.scala 两个 rule 全文（35–158）、SparkOptimizer.scala 的不可排除列表与批次顺序，本项目 Aggregate/Project/Alias/Expression canonical/transform 与 PullOutNondeterministic 接口；测试源码实读 PythonUDFSuite.scala:38–74 的 SPARK-28445 四种分组/输出、嵌套分组依赖与聚合参数位置，不把这些上游测试算成本项目结果。按用户要求未编译、测试、新增 tests 或独立 review；实际原生绑定/计算、PG、多 Worker、collector 寿命及剩余 ExtractPythonUDFs/ExtractPythonUDTFs 的整体提取链仍未验收。


<a id="python-scalar-udf-extraction"></a>
## 通用 scalar UDF 递归提取与逻辑 Eval 节点

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ExtractPythonUDFs.scala:163–343` 整规则已翻译，连同 `pythonLogicalOperators.scala:233–279` 的 BaseEvalPython/BatchEvalPython/ArrowEvalPython。节点拥有 udfs/resultAttrs/child，Arrow 另保 evalType；输出严格为 child.output 后接 resultAttrs，producedAttributes 只含结果属性，表达式引用沿既有 QueryPlan 扣除 producedAttributes。复制保字段身份，所有图边使用 Member/Trace；没有函数求值、Python 进程、行 codec 或第二个状态所有者。

规则保顶层 correlated Subquery 跳过和既有 Batch/Arrow 节点防重复提取。单 UDF child 只有修正 evalType 相同时可链；其他参数不能含 scalar PythonUDF。按 plan.expressions 的源遍历顺序确定本轮第一个可提取 evalType，其他调用须同类型；iterator 类型 204 本轮只收第一个，剩余调用留给递归。ExpressionSet 只对确定性表达式 canonical 去重，非确定性保独立 occurrence/原 resultId；先过滤 references 不属于 plan.inputSet 的旧聚合阶段调用，再分别放到唯一能满足引用的 child 下方。

每个 child 的结果属性依 validUdfs 顺序新建 pythonUDF0...，保实际原生类型与附件；source evalType 100 用 Batch，101/200/204 用 Arrow，检查同批类型一致。canonicalizeDeterministic 仅用于确定性 map 键；不具备任一合法 child 的调用明确抛错，不生成跨子侧计算或隐式笛卡尔积。替换当前算子的表达式后递归提取剩余 UDF；输出变化时 Project 回原完整 output，保列顺序及身份，不泄漏仅用于 Filter 的临时 UDF 结果。

源 containsUDT 的递归类型事实由可插拔 PythonUDFTypeSupport 提供（须覆盖嵌套 ARRAY/STRUCT/MAP 与扩展类型），Session getter 沿既有规划服务注入；规则不把 DuckDB 类型别名或显示名字猜成 Spark UDT。101 的输入或结果含 UDT 时按源降为100并警告；缺 provider 时明确拒绝这条分类路径，不能把 unknown 当 false。当前实际 provider 未安装；这属于原生类型适配待办，不能据逻辑 Batch/Arrow 描述宣称 Arrow 计算已接通。

read-profile 批次已按源在 Aggregate/Grouping 后装入通用提取。新 Eval 节点直接配套固定 Optimizer.scala 的四个 LocalLimit（含中间 Project）下推分支与 Batch/Arrow 谓词下推白名单；只对这两个具体节点放行，不让未来 BaseEvalPython 子类自动继承资格。ColumnPruning 复用源已有通用 Project/child.references/producedAttributes 路径，无需另造 Python 列裁剪规则。ExtractPythonUDTFs 已接续，完整 Once 批次按固定源装配；物理 PythonEvals/四类节点已按[物理 owner](spark-plan.md#python-evals)接续，scalar 原生 lowering 已按[限定 owner](spark-plan.md#native-scalar-eval)接续，尚未运行验收。

来源实读固定 ExtractPythonUDFs 全 rule、[pythonLogicalOperators.scala 固定源码](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/pythonLogicalOperators.scala)233–279、Optimizer.scala:884–891/1048–1076/1918–1958；本项目 QueryPlan/ExpressionSet/属性与子查询/下推消费路径。测试源码核读 ExtractPythonUDFsSuite 的同类链、混合/交替依赖分批、确定性与非确定性去重、V1/V2 剪枝/过滤以及 LocalLimit 案例；仅阅读，未运行。本批按用户要求未编译、测试、新增 tests 或独立 review；物理执行、实际类型 provider、PG、多 Worker、collector 寿命与整条提取链仍未验收。


<a id="python-udtf-extraction"></a>
## UDTF 描述与提取批次装配

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的已解析 PythonUDTF、PythonUDTFPartitionColumnIndexes、BaseEvalPythonUDTF/BatchEvalPythonUDTF/ArrowEvalPythonUDTF 及完整 ExtractPythonUDTFs 已翻译。表达式保 name、function identity、带附件的真实 STRUCT elementSchema、可选分析结果 bytes、children、evalType、udfDeterministic、完整 resultId 和可选分区索引；None 与空数组保持区分，复制保字段，canonicalized 只改 resultId 为 -1 并 canonicalize children。计算 nullable=true，deterministic 为声明与所有 children 的合取，foldable=false；没有解释分析 bytes、执行函数或对行数据编码。

PythonFunction 在原生边界分为 scalar/table 具体描述符，共用 NativeFunctionDefinition 的 identity equals/hash；各族 typed equals 保原合同，跨族不相等。PythonFuncExpression 仍提供公共 function 身份访问，具体节点另提供 scalar_function/table_function，避免将表函数作为标量计算器。PythonFuncExpression 与 UserDefinedGenerator 虚继承同一个 UserDefinedExpression，作为 Scala trait 组合的 C++ 表达，使 UDTF 在原 PullOutNondeterministic/one-row lateral 校验等消费者中保有唯一的用户函数身份；不新增执行状态或改变 DuckDB 的计算职责。NativeTableFunction 只定义身份，实际绑定和计算 provider 未接。

UDTF 逻辑节点复用既有 BaseEvalUDTF 的输出/PlanHelper 合同：output=requiredChildOutput++resultAttrs，producedAttributes 仅含 resultAttrs；不错误继承 scalar Eval 的全部 child.output。节点保 typed UDTF、两份有序属性列表及 Arrow evalType，使用 Member/Trace，复制不产生新结果身份。rule 保顶层 correlated Subquery 跳过，并按 GENERATE 剪枝自底向上改写。仅已解析 PythonUDTF 的 evalType300 生成 Batch、301 生成 Arrow，传递原 Generate.requiredChildOutput、generatorOutput 和 child；不按显示名称识别函数，不重建 schema 或自行添加外连接语义。未知 evalType 明确失败，对应源封闭 match 的不可匹配分支，不静默保留旧执行链。

SparkOptimizer 的 Extract Python UDFs Once 批次现在完整装配源 11 条规则：Join-condition → CheckCartesianProducts → Aggregate → Grouping → scalar UDF → UDTF → ColumnPruning → LimitPushDown → PushPredicateThroughNonJoin → PushProjectionThroughLimit → RemoveNoopOperators。已移除该批次旧 read-profile 分支及缺规则抛错；这只说明源码规则装配，不证明完整 SparkOptimizer 其他依赖、物理生成或实际执行完成。UDTF 行数可变，不因本批节点接入而继承仅对 BatchEvalPython/ArrowEvalPython 放行的 Limit/谓词下推资格。

实读固定 PythonUDF.scala 的 PythonUDTF/索引字段及 canonical/复制，pythonLogicalOperators.scala:245–314 的 UDTF 合同，ExtractPythonUDFs.scala 最后一条规则及 SparkOptimizer.scala 原 Once 顺序；核对现有 Generator、ResolveGenerate、BaseEvalUDTF、PlanHelper、PullOutNondeterministic/子查询验证与函数身份消费者。测试源码实读 PythonUDTFSuite.scala:121–177 的基础、Lateral、相关子查询、Arrow 和非确定性准入案例，仅作源码依据，未执行。多态 UDTF/Analyze 元数据产生、TABLE 参数分析与执行、实际原生 provider、物理 Eval lowering、PG/多 Worker 与 collector 寿命仍未验收。按用户要求未编译、测试、新增 tests 或独立 review，不将该批次装配登记为 Python 运行环境或生产计算已支持。


PythonEvals、四类物理 Eval 和纯参数布局的接续范围见[物理 owner](spark-plan.md#python-evals)。其策略/描述源码接入不等于原生计算 provider 或 TABLE/多态分析已闭合。


TABLE 参数表达式、计划生成及 AnalyzeResult 属性合并已按[Analyzer owner](catalyst-rules.md#function-table-argument)接续；多态 analyze 调用、完整 TVF 解析与 UDTF 原生执行仍未接通，提取/物理节点状态不因此升级。
