# 优化器框架与当前入口

正常查询使用 PG-owned NativeQuery → 固定 DuckDB Binder/Planner/Optimizer → cspark 分布式 PhysicalPlan → RDD → Stage/Task。源码入口为 [query.cpp](../../src/native_planning/query.cpp)、[optimizer.cpp](../../src/native_planning/optimizer.cpp) 和 [编译组合](../../src/cli/query_planning.cpp)。职责与配置见[规划复用设计](../design/duckdb-distributed-planning.md)及[集群配置](../guides/deployment/cluster.md)。

旧 BoundPlan 关系优化器、手写语义降低、成本估计/反馈模型以及专属测试库已删除。本页原有实现清单和验收结论属于已退役实现，不能作为 NativeQuery 的能力证明。当时的固定上游阅读范围见[原生接入源码依据](../work-items/native-planning-completion.md)；当前支持范围见[能力矩阵](../development/capabilities.md)，运行验收须读取实际报告。

Join 请求策略和旧便利入口默认值由 `cli/query_planning.cpp` 适配为 `NativeJoinConstruction`；原生桥接仅提供事实、调用已注入选择器并做能力证明，不持有 JoinStrategy 分支。完整查询沿现有优化器选择器，固定外连接侧和便利 API 的默认值保持原行为。

必要物理属性准备与 RDD 展开由 master 负责；独立优化库在原生桥接构造 Join 时提供实现选择，已有 Exchange 复用在必要准备后由独立优化库选择代表引用，分别见[数据描述设计](../design/data-description.md)与[master 设计](../design/master.md)。实际输出统计由 StageStatistics 的 `port_partitions` 按 `(port, partition)` 唯一存储；port 0 不再另存一份。统计文本仍对 port 0 输出 `partition` 行、其他端口输出 `port ... partition` 行。普通 SQL 的分支/兼容输入 coalesce 已沿显式[物理读取修订](../design/physical-plan.md#单输入-shuffle-coalesce-的物理读取修订)接入；旧 Join AQE 辅助路线及未接入生产的 inspector 已删除，运行时广播/skew 通过新的[有界物理前沿](../design/physical-plan.md#物化输入上的物理-join-修订)接入；现行 Shuffle coalesce 的选中输出、generation 与摘要核验继续保留。旧 optimizer-feedback 模型已删除，服务、恢复与证据脚本不再读取或复制其文件；当前计划通过内存观测接口或 EXPLAIN 查看，AQE 行为由所选输出统计、实际 Task 域及结果核对，不依赖内部阶段 trace 或服务端计划文件，不提供预计与实际逻辑节点的自动关联。
## 独立 PP 优化模块

`cspark_physical_optimizer` 的公开入口为 `optimizer/physical.hpp`，只链接 `cspark_plan`。`src/optimizer/broadcast.cpp` 拥有 `select_broadcast_join`、`select_equi_join`、`select_non_equi_join` 和只读诊断 `log_physical_join_choices`；`src/optimizer/exchange_reuse.cpp` 拥有 `select_physical_exchange_reuse`；`hash_partitioning.cpp` 和 `window_group_limit.cpp` 分别拥有 Hash 利用与局部排名选择，`join_order.cpp` 拥有等值边优先的有限 Query 候选、既有代价公式及严格优胜比较。保留 `cspark::physical` 名字空间、原选择顺序、大小阈值、开关、诊断及拒绝行为，不增加总开关或动态插件 ABI。

查询规划组合层 `cli/query_planning.cpp` 显式调用优化库，并统一组织物理准备、RDD/Stage 展开及编译附件装配。必需的 `prepare_physical_plan`、RDD/Stage 展开不依赖优化库；基础 plan 与原生桥接也不能反向链接它。`BroadcastSelection` 等已有计划诊断值继续归 plan。`validate_physical_exchange_reuse_analysis` / `validate_physical_exchange_reuse` 归 `plan/physical_reuse.cpp`：选择时和展开前均按原条件验证，关闭选择不关闭合同校验。原生计算等价分析及同步 proof verifier 继续归 native_planning。

Join 选择输入为构造中的节点描述、Join 规格、借用的两侧规模估计和 PhysicalOptimizerOptions，输出为 build 侧及选择原因。桥接在加入 DraftPhysicalPlan 前构造所选节点。后置复用入口接收 PreparedPhysicalPlan、PartitionedPhysicalPlan、ExchangeReuseAnalysis 及同步证明回调，输出只读 PhysicalExchangeReusePlan。未知规模保留 Hash，损坏合同报错，不吞异常回退。既有混合 Join 顺序启发式使用桥接返回的 `JoinOrderStatistics`，由优化库计算行对与传输列量代价；候选编译及会话归组合层。资格、公式、有限候选数量和开关沿用原实现。

Hash 利用与 WindowGroupLimit 决策归独立优化库，下述值合同交接给必要准备/原生构造；连续物理区域的 Stage 生成仍在执行编译阶段，AQE coalesce、广播与热点读取安排仍在运行时入口，广播合法侧由组合层注入纯选择回调。长期边界及扩展目标见[独立优化器设计](../design/physical-plan.md#独立的分布式-pp-优化器)。

`physical_optimizer` 独立测试仅链接优化库，维护广播选择的默认值、合法侧、阈值、未知、显式策略与关闭反例，以及 Hash 选择范围/身份和 Window 上界/并列首次选择；真实编译/执行及复用证明继续由 `native_physical_contract`、`native_physical_adaptive`、`native_physical_reuse` 和相关物理管线维护。运行结果需读取 runner 报告，不以构建目标独立代替执行验证。

## 可选优化的独立开关

原生逻辑优化配置直接应用各规则开关；JoinOrder 与 BuildSideProbeSide 由各自开关控制。为保留分布式证明所需的逻辑 Window，`WINDOW_SELF_JOIN` 和 `TOP_N_WINDOW_ELIMINATION` 固定禁用。

每项可选优化必须能独立关闭；关闭后仍由必要物理准备生成合法的保守计划。不能关闭输入要求、Exchange 补齐、冻结计算核验或实际分区域校验，也不能让 RDD/Stage 重新选择策略。开关作用于新查询，不撤销运行中的已选计划。

## Exchange 复用候选证明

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

实际读取 Spark4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WindowExecBase.requiredChildDistribution、ClusteredDistribution.createPartitioning/areAllClusterKeysMatched，以及 DataFrameWindowFunctionsSuite 的 SPARK-38237（要求全部窗口分区键）、多规格窗口和 NaN/正负零分区键测试。采用完整元组共置和严格重证；保留 cspark 固定桶数及不支持类型的合法回退，局部排序由 DuckDB Window 自行负责，不复制 Spark 外部 Sort 或 Murmur3。已读固定 DuckDBv2.0.0 `vector_hash.cpp::VectorOperations::Hash/CombineHash`，复用已有 Shuffle 批次 writer，不新增逐行函数、数据编码或计算阶段。上游测试仅读取，未运行；错误、失败、恢复和取消继续沿既有 Task/Attempt 状态权威。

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

`native_window_group_limit` 保留原多 Worker 结果/开关/不支持形状反例，并验证无选择器的保守图、真实选择器交接及篡改选择拒绝。完整语义资格见[窗口合同](../work-items/native-window.md#windowgrouplimit-的候选裁剪合同)。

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

非等值 Inner/Cross 的自动左右广播选边用行数乘估算输入行宽比较字节阈值，并独立比较 `--non-equi-broadcast-max-rows`，两项均通过才是候选，保留等字节选右，不伪造 Hash 键；显式策略、未知回退及完整行为合同见[物理 Join 选型](../design/physical-plan.md#分区非等值-inner-join)，新方向的门禁见[Task76](protocols/task.md#task76innercross-左侧完整复制)。其他 Join 的合法侧不随此扩展。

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

分布式展开在 DuckDB 的初始优化之后创建普通聚合分支。新分支含 DISTINCT 聚合时，沿 DuckDB 的 DISTINCT 重写配置调用同一个 `MultiStageAggregateRewriter`，再交给物理规划。固定 DuckDB v2.0.0 的 `optimizer.cpp` 将该重写排在分组集展开之后，`multi_stage_aggregate_rewriter.cpp::CreateDistinctBranch` 将 FILTER 谓词保留在去重键中，使没有合格输入的分组仍能进入最终聚合。对应上游断言见 `test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`。cspark 将同一重写限定在新生成的分支内，集合出现次数、合成 NULL、HAVING 及物理分布校验沿原路径处理。

`build_native_logical_query` 在交出拥有会话和优化后树的 `NativeLogicalBuild` 前完成上述展开。`build_native_physical_plan` 消费该对象，将展开后的共享读、普通聚合和 UNION ALL 交给各自的 PP 构造器，聚合分支沿普通规划合同选择 Partial/Final 或 Complete。仍为原生分组集的节点在 Draft PP 以 `GroupingSetsSpec` 冻结集合、绑定键和合成 NULL 输出，声明单个完整输入。`prepare_physical_plan` 按此输入要求补齐 Gather，`lower_physical_partitions` 生成实际分区读取，`validate_partitioned_execution` 用 Prepared PP 和 RDD 检查完整输入后备的收集边界。通过后，Stage 展开按已选读取映射生成 EP，片段编码复核冻结的区域绑定。

Spark **v4.0.1** 的 Analyzer 先生成 Expand 和普通 Aggregate。SparkStrategies 将 Expand 映射为 ExpandExec，后者在子 RDD 的各分区求值并声明未知输出分布。AggUtils 选择 Partial 和 Final，EnsureRequirements 满足 Final 的分布要求。cspark 对应保留 LP 展开、PP 选择聚合实现和物理准备三个边界，展开实现沿用共享输入和独立普通聚合分支。核对了上游空集合、计算键、GROUPING 和重复集合场景，未运行上游测试。[Analyzer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala) · [SparkStrategies](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) · [ExpandExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ExpandExec.scala) · [AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) · [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) · [grouping_set.sql](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/resources/sql-tests/inputs/grouping_set.sql)

如果原生分组集后备的输入已经是 Single，校验沿已知的单输入物理链检查局部投影/过滤、共享 CTE 的转发节点、Sort、Top-N 和 Limit，找到第一个接收多个真实生产分区的 Gather 后核查其输入。已在 Single 上执行的局部候选及只读取一个分区的 Gather 可以继续向上追溯。只有通过扫描、局部计算、共享 CTE 的转发节点和 UNION ALL 证明该 Gather 集中多分区业务原始行时才拒绝。局部 Top-N/Limit 候选、聚合状态和实际单生产分区保留各自的合同。其他算子或多路输入在证明范围之外。分区证据来自 Prepared PP/RDD，检查在 Stage 生成前进行。

此处参考 Spark v4.0.1 的 [TakeOrderedAndProjectExec.doExecute](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 和 Doris 3.0.3-rc01 的 [LogicalTopNToPhysicalTopN.twoPhaseSort](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalTopNToPhysicalTopN.java)。前者先按分区保留有界候选，后者显式区分 `LOCAL_SORT → MERGE_SORT` 和完整输入的 `GATHER_SORT`。cspark 复用既有候选合同，仅对原生分组集后备检查完整输入收集。核对了 Spark 的 `TakeOrderedAndProjectSuite`，未运行上游测试。

原生分组集保留 DuckDB 压缩后的键及其恢复投影。固定 DuckDB v2.0.0 的 `compressed_materialization.cpp::CMHelper::CreateIntegralCastCompress` 根据统计范围选择无损窄整数 CAST 并以 `CMUtils::MarkCast` 标记，`compress_aggregate.cpp::CompressedMaterialization::CompressAggregate` 保留键绑定和恢复投影。cspark 复用已标记的直接窄整数 CAST 追溯原始物理输入列，窄化及恢复继续在 Worker 原生区域内执行。上游 `compressed_materialization_grouping_sets.test` 提供合成 NULL、结果类型恢复与压缩计划依据。

分布式规划默认关闭节点内 `in-clause` 优化，将 IN/NOT IN 保留为原生表达式执行，避免常量列表变成 MARK/CHUNK_GET 后扩大完整子查询域；不是把 MARK 当作 INNER Join 或丢弃 NULL 语义。显式 `in-clause=on` 可恢复原有节点内改写，原完整子查询封闭与标量基数守卫继续生效。仅分布式规划连接采用这些默认值，独立 DuckDB oracle 和任务局部配置不改动。`grouping-sets` 控制原生内核规则；启用分布式展开时由后者优先保留集合，关闭分布式展开后才沿内核配置处理。

源码依据：实际读取固定 DuckDB v2.0.0 `grouping_sets_optimizer.cpp::TryExpandGroupingSets/TryRewriteGroupingSets`、`aggregate_rewrite_helper.hpp`、`in_clause_rewriter.cpp`，以及 `grouping_sets_optimizer.test` 的开关、NULL、重复/空集合场景。显式分支展开适配其原算法；不复制级联 state CTE。另读取 Spark commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Analyzer.scala::constructExpand/constructAggregate`、`DataFrameAggregateSuite`，Doris `3.0.3-rc01` 的 `NormalizeRepeat::normalizeRepeat` 与 `NormalizeRepeatTest` 的 NULL 保留断言。采用分组输入与合成键分离、出现次数及 NULL 保留语义；此实现是共享输入后的独立聚合分支，并非 Spark Expand 或 Doris Repeat 算子的移植。空输入由各分支普通全局聚合负责，聚合失败、取消、重试和物化仍沿既有路径。未执行上游测试，未验证远端性能。

### 有限求值域的安全输入前置

`closed-input-pushdown` 默认开启：有限求值闭合域内，仅 Filter/Projection 候选可沿既有普通 PP 提前物化；整个候选子树须通过 `closed_input(..., false)` 的类型、ColumnBinding、CTE 所有权及非易变、不会抛错证明。证明不继承父级 LIMIT 的完整输入假设。可能抛错的 CAST、聚合最终化、标量基数守卫及 LIMIT 留在原闭合域；不开启聚合状态传输或共享等价中间结果。关闭此开关保留原来仅来源/既有共享输入外置的有限域计划，仍执行完整的分布准备和校验。

源码参照为固定 DuckDB v2.0.0 的 `src/optimizer/pushdown/pushdown_projection.cpp`：检查易变性及 `CanThrow`，保留求值屏障并按 ColumnBinding 精确重绑；同时阅读 `test/sql/filter/test_throwing_filter_pushdown.test` 中已过滤坏值、有限读取与真正到达坏值的反例。cspark 适配的是已有物理域的安全输入切分，不复制内核过滤改写，也不改变任务调度、恢复或内核算子。未执行上述上游测试。

## 计划派生结果的复用

AQE 候选接纳与后续派发共用每个 Stage/variant 的不可变 `StageTaskBase`。只有片段全部字段和表写动作相同时才沿用基版本；任务输入、范围、输出布局及 Worker 能力仍逐 Task 检查。候选被拒不改变当前基底，安装成功后沿用已接纳的基底；在途 Task 保持原计算版本。原生规划保留 lowering 前后两份实际不同图的校验，移除仅追加策略说明后的第三次整图校验；AQE Join envelope 保存已解析的 owned 区域，每次候选修改独立副本，片段判等直接比较全部字段，外部 codec 校验不变。

实现参照 Spark v4.0.1 `QueryStageExec.newReuseInstance` 对物化结果和错误引用的复用、`AdaptiveSparkPlanExec` 对当前/候选内存计划的比较及安装，以及 `AdaptiveQueryExecSuite` 的 Exchange reuse 与 AQE 开关结果对照。cspark 复用的是任务计算基底，不新增 Exchange 等价复用规则；保留自己的协议能力接纳、图校验、generation/Attempt 围栏及恢复权威，未运行上游测试。


### 分布式 TopN 候选

`distributed-topn` 默认开启，选择分区内 N+offset 候选与最终完整 TopN；关闭只省略该候选，保留必要准备及全局 TopN 的物理准入，已证明的多分区源记录集中在 Stage 前拒绝。它独立于 DuckDB 的 `top-n` 关系改写，后者关闭后不再假定实际树含 TopN；也不扩充窗口排名或 WITH TIES 的资格。字段、数量、作用域及版本合同见[物理设计](../design/physical-plan.md#topn-的局部候选与最终选择)。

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
