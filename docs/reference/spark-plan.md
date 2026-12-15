# SparkPlan 物理树与执行生命周期

固定底稿：Spark 4.0.1，提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e。源码来自已校验归档，来源与模块清单见 [Spark 移植对照](spark-porting.md#physical-core)。本页记录已移植部分，不表示物理核心或生产框架完成。

<a id="basic-pp-behavior-20261203"></a>
## 基础 PP 行为补齐（代码未验证）

2026-12-03 继续写入下列非 streaming 行为；仅做源码静态核对，**没有编译、运行测试、独立审查、提交或发布**，不据此关闭 PP 整体验收。

| 节点 | 本轮代码 | 剩余边界 |
|---|---|---|
| RDDScanExec | 补 output/rdd/name/partitioning/ordering/stream 字段、InputRDDCodegen 角色、复制/比较/hash、canonicalize 清除 stream、lazy 指标与 inputRDD。BasicOperators 接 LogicalRDD；受控 NativeExistingRDDDescription 引用实际原生 RDD，核对 Context、查询 services、槽位类型/NULL/注解及分布排序证明，经既有 DuckDB alias Project 适配。OneRow 独立路径保留。 | 任意 JVM/对象 RDD、跨查询输入和 streaming 未接入；任务侧 numOutputRows 更新未闭合，指标定义不代表实际统计。既有消费者资格仍约束输入域。 |
| LocalTableScanExec | collect/take/tail 直接引用已认证不可变原生集合及 slice，无需新 Job；核对类型、行数、NULL 和来源，按返回行数累加指标并发送 driver metric update。inputRDD 缓存及 Codegen 角色已补。 | 直接结果不要求分片 parallelism/fragment-cell 预算；分区执行原预算不变。任务侧融合扫描指标仍待接入，不认证所有取消/失败组合。 |
| EmptyRelationExec | collect/take/tail 返回保留完整原生类型的零行结果；inputRDD 缓存、columnar 空输入和 Codegen 角色已补；树打印保留 logical provenance。 | 不重新执行 provenance；完整 AQE 与相邻算子的零域仍由各自 owner 验收。 |
| Add/Drop/Rename/TruncatePartitionExec | 用实际 catalog 接口替换直接拒绝；保留存在性/ignore/purge、原子批量限制、部分 spec 枚举、成功变更后的刷新；副作用前准备 typed-empty 命令结果。 | 真实 catalog provider 和默认 V2CommandStrategy 尚未安装；两个 SHOW 的原生格式化仍明确拒绝。错误类别已保留，但分区值文本仍为明确占位，legacy 错误 SQLSTATE 使用 0A000 适配，尚非完整 1:1。 |

源码入口：[RDDScan](../../modules/query/execution/src/rdd_scan_exec.cpp)、[原生接缝](../../modules/query/spark_task/src/native_rdd.cpp)、[LocalTable](../../modules/query/execution/src/local_table_scan_exec.cpp)、[EmptyRelation](../../modules/query/execution/src/empty_relation_exec.cpp)、[分区命令](../../modules/query/execution/src/batch_pp_definitions.cpp)。空结果采用现有 LocalRelationData 合同；非空结果复用既有 NativeLocalRelationData/ColumnDataCollection，未引入行 codec、新执行阶段或提交权威。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ExistingRDD、LocalTableScanExec、EmptyRelationExec、SparkStrategies、上述四个分区命令及分区管理接口；测试依据仅为已有 LocalTableScan/CommandResult 断言的静态阅读。核读固定 DuckDB 2.0.0 的 ColumnDataCollection Scan/InitializeScan 和 DataChunk Slice；归档 SHA256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。保留 DuckDB 原生存储与生命周期，不移植 JVM UnsafeRow/projection 引擎。未核实的运行、恢复、跨语言和 catalog 集成不计为已移植完成。


<a id="batch-pp-definitions-20261203"></a>
## 非 streaming PP 缺失定义与必要依赖

2026-12-03 源码批次按固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 补入原缺失的 **26 个具体 PP 定义**。本批不涉及 streaming，不把定义存在记为算子执行完成；按用户要求仅写代码，没有编译、运行测试或独立 review，未提交/发布。

| 源码族 | 本批写入 | 明确剩余边界 |
|---|---|---|
| 扫描与生成（4） | RowDataSourceScan、ExternalRDDScan、Generate、HiveTableScan；源字段和实际父类/角色，V1 Filter Set去重/无序比较，eager扫描metadata，metrics定义、canonicalize和Hive输出ExprId回溯。 | V1/Hive读取、对象RDD仍明确拒绝；数组/Map Generator后续已补[原生接线](#native-collection-generate)，其余通用Generator仍拒绝；没有从V2固定扫描或ReplicateRows推导完整等价。DataSourceScan公共展示/redact及原生metric回传仍沿既有缺口。 |
| V2分区命令（6） | Add/Drop/Rename/Show/ShowTable/TruncatePartition；SupportsPartitionManagement/SupportsAtomicPartitionManagement接口保留native单行分区身份、原子批量合同和默认拒绝。 | 后续已写四个命令控制流程及 typed-empty 原生结果，见[行为批次](#basic-pp-behavior-20261203)；两个 SHOW 格式化、真实 provider 和默认策略仍未接通。 |
| V2写入（6） | Append/OverwriteByExpression/OverwritePartitionsDynamic/ReplaceData/WriteDelta/WriteToDataSourceV2；复用原写父类及eager指标，保留DeltaWrite类型；三类row-level writing任务角色及Replace/Delta选择、Delta lazy身份。 | writeWithV2、postDriverMetrics及行级任务write依赖仍未闭合；未新增通用行对象、codec、Task协议或提交权威。 |
| 对象/R（4） | MapElements及三类R PP；函数/数组身份、Schema、输出、分布/排序和必要CodegenSupport角色。 | 实际对象、R和Arrow执行未安装；代码生成/行执行缺口保持明确。 |
| 批处理Python（6） | MapInPandas/Arrow、FlatMapGroupsInPandas/Arrow、FlatMapCoGroupsInPandas/Arrow及三个共享父类；PythonSQLMetrics、空group的AllTuples、分组排序、双侧输入、eval type、Arrow STRUCT envelope及barrier/profile元信息。 | 实际batch/group/cogroup evaluator、runner配置及作业制品承接仍未安装；没有宣称任意Python函数可执行。 |

BasicOperators顺手接入上述11类LP选择：Generate（保留ReplicateRows专项）、ExternalRDD、三类R及六类批处理Python。仅建立对应PP选择；原Analyzer/native-ready和Worker能力门禁未放宽。MapElements的函数描述→实际函数、V1/Hive扫描及V2命令/写入的完整策略不在本批接通。

实现集中在[新增PP实现单元](../../modules/query/execution/src/batch_pp_definitions.cpp)、对应execution公共头及[原构建声明](../../modules/query/physical/execution.cmake)；元描述/connector仍归Catalyst，未增加库依赖。重复字段处理、属性及原生运行态沿既有所有者；source Write字段只由公共父类持有一次，Task不持有PP/LP。

**实际源码依据：** 核读归档内对应25个源文件，覆盖DataSourceScanExec/ExistingRDD/GenerateExec/HiveTableScanExec、六个分区命令、WriteToDataSourceV2Exec、objects及批处理Python节点；共同Planner/SparkStrategies/QueryPlan与分区管理Java接口、DataSourceMetricsMixin/ExternalEngineDatasourceRDD亦按固定源核读。上游测试依据为PlannerSuite、DataFrameSuite、DatasetSuite和DataSourceV2SQLSuite相关断言/入口；没有执行或穷尽这些测试，跨语言运行器、Hive reader和DuckDB完整等价机制未在本批迁移。源对象/UnsafeRow执行适配为既有native批次交接；不以源码定义、方法声明或旧报告认证新节点执行。

<a id="basic-operator-contract-matrix"></a>
## 基础算子的输入、组合、属性与空域

本节的有界核查覆盖六类来源、Project/Filter/Union/Coalesce/Sort、行数边界及 Expand/Sample，共 19 个节点或降低职责。邻接的 Exchange、聚合、Join、Window 只检查既有交接，不认证其完整实现；树、表达式、Analyzer、Optimizer、调度恢复及全部批处理算子不属于本节的完整覆盖声明。核查起点为 `07148c5b2`，后续兼容修改的具体边界分别归下文和 [RDD 组合合同](rdd-core.md)。源码和测试断言均为静态阅读，本节不提供编译、运行或全部 SQL 支持证明。

共同链路为实际调用方 → Analyzer/Optimizer 读域校验 → SparkPlanner/必要准备 → QueryExecution 准入 → SparkPlan 的实际子节点 → native PlanningRDD → 原生区域编译 → 既有 Stage/Task。以下组合必须同时满足入口准入、实际父 occurrence、同查询 context/services、完整分区域、布局及绑定证明；局部 compiler 能构造某节点不等于生产入口已接通。`UnknownPartitioning(0)` 是属性未知，不能据此推断 RDD 没有分区。零分区、有分区零行及零列行袋分别保留；公开零列结果仍未开放。

| 算子/职责 | 输入来源与上下游组合 | 输出属性 | 空域、保守路径与明确限制 |
|---|---|---|---|
| BatchScan | 固定来源 → NativeFixedScan/Batch/InputPartition → NativeDataSourcePlanningRDD；普通 P/F 包在实际 Scan 外。生产 Scan 要求完整 positional layout，不能用独立 Task 投影测试证明任意裁剪读。 | 未声明排序，分布未知；精确类型、NULL 性、来源及映射在绑定时核验。 | 固定 empty_source 保留一个 typed-empty 输入分区。runtime filter、SPJ/key grouping、reported ordering 及 columnar execute 未接通，非法来源不静默换源。 |
| FileSourceScan | 当前是 V1 relation 元数据及 bucket 属性节点；native backend 没有真实 V1 reader provider。固定文件 V2 路径不是本节点执行。 | 满足桶布局证明才报告 Hash；旧排序推导已移除，outputOrdering始终为空。不适用或关闭bucketing则Unknown分区。 | 没有可声明的 V1 执行空域；属性计数 0 不是零 Task 证据。认证实际文件布局的 provider 是独立未实现目标。 |
| RDDScan / OneRow | BasicOperators 保留 OneRowRelation → NativeOneRowPlanningRDD/DummyScan，并补 LogicalRDD → 受控原生输入适配，见[行为批次](#basic-pp-behavior-20261203)。P/F、已绑定 Limit/Sort、collector、Union/Coalesce、Exchange 的准入见各自 owner。 | 默认 Unknown(0)，保留真实 singleton；不能改写为已证明 Single。 | 零业务列、一行、一个分区；false Filter 变为一分区零行。仅接同一查询 services 内已认证原生 RDD；任意用户 RDD、stream 和无实际证明的属性声明不开放。 |
| LocalTableScan | 原生 ColumnDataCollection → query-owned parallelism → 连续 slices → Task 内 ColumnDataGet；P/F、合格 Limit/Sort 与实际输出 Exchange 使用既有来源资格。 | Unknown、无排序；集合的存储顺序不是全局排序保证。 | 空集合零分区；非空为 min(rows,parallelism)。非空零列、stream、缺失配置、超过准入预算或不满足类型/NULL 证明均拒绝。 |
| Range | 固定起止/步长 → RangeExec → 原生分片 generator；P/F、合格 Limit/Sort、实际输出 Exchange 保持片号和范围身份。 | 非空单片 Single；多片 RangePartitioning；按步长报告方向，原生局部排序兑现保证。 | 真正空 Range 零分区；非空稀疏 Range 可有零行分片，不裁掉片号。缺省分片数来自查询配置；stream、分区预算和原生 signed ordinal 容量之外拒绝。 |
| EmptyRelation | 空传播的 frozen output → typed empty RDD；logical provenance 不是执行 child。 | Unknown(0)、无序，完整 Schema 保留。 | 零行、零分区，允许零列；不重新绑定/读取 provenance。collector 的独立空结果分区与本叶子不是同一域。 |
| Project | 实际 child → backend.narrow → 原生投影；来源与已完成输出须通过自身 region/cutoff 资格。 | 输出由 NamedExpression 定义；别名映射分布/排序，无法证明则 Unknown(原计数)/空排序。 | 一对一保持真实分区；零列用私有 carrier，不删行。非确定性求值仍服从实际 occurrence/分支，不能共享或跨组移动。 |
| Filter | 实际 child → backend.narrow → 原生条件；Union/Coalesce/Window/Expand 等前缀另保完整域证明。 | 保持分布/排序；IsNotNull 等 NULL 收紧必须能证明对应的实际槽，不能只凭重复 ExprId 推断所有槽。 | false 条件产生有分区零行；不自动折为零分区。NULL 收紧与重复槽的共享校验见下文，不将缺少证明伪装成优化不适用。 |
| Union | 每个实际 branch occurrence 独立求值，按位置拼接；同查询、精确类型/注解、真实依赖及布局须核验；不是按名称自动对齐或 cast。 | 第一分支的字段身份、各分支 NULL 并集；Unknown、无排序。 | 各分支的零行/零分区域保留；零列依赖 row-domain carrier。逻辑读入口要求至少两个分支，与底层物理空 Union 接口分开。独立分支的相同 ExprId 不证明各槽值相同；不按 metadata 相同自动复用。 |
| Coalesce | 实际父分区组成 many-parent narrow groups；可内联的确定性 Scan P/F 用组内编译，其余必须消费完整 computed cutoff。 | 请求 1 为 Single，其余 Unknown(requested)；清除顺序，不凭原分区布局保留排序。 | 非扩张；通常 min(request,parent)，零父且请求 1 保留一个空组，其余零分区。Sort/LocalLimit 不能越过组边界；不能在失败后改为临时物化。 |
| Sort | 本地一对一绑定；全局须先满足 OrderedDistribution。普通 Range 采样消费合格固定 Scan 或 Local/Range 的实际标量槽；已认证隐藏计算键由真实 Project 生成槽，原 BIGINT offset 的必要物理准备继续保留。 | 本地保持分布并声明绑定排序；全局顺序依赖已经准备好的完整 Range/Single 域。 | 零行分片保留。计算键的表达式接入见[B03](catalyst-rules.md#optimizer-basic-sql-closure)；Union/Coalesce/Join/Aggregate 的一般 Range 组合及 forced-spill hook 仍按既有资格，不能由槽构造推导已执行。受控键范围与未运行状态见[terminal owner](planning-kernel.md#native-pg-terminal-clauses)。 |
| LocalLimit | INTEGER literal → 实际 child → NativeLimitBinding → 原生 LogicalLimit；不做 Gather。 | 透传输出、分布、顺序；one-to-one。 | bound 0 保留实际分区而输出零行；零分区不增片，零列保留 carrier。叠加边界必须使用实际 cutoff，不能在一个 local codec 中重复套用。 |
| GlobalLimit | 中间 Limit/Offset 降低，必要时 LocalLimit → Single；必须是实际单分区且满足 AllTuples 的父域。 | 输出/顺序透传，完整全局域。 | upper/offset 规范化为 count/skip；offset-only 的 -1 表示 unlimited。未知/多分区先由 EnsureRequirements 准备，不能以局部 limit 充当全局 limit。 |
| Offset | 无独立 PP；根 ReturnAnswer → CollectLimit(-1,offset)，中间 → GlobalLimit(-1,offset)。 | 由对应执行 owner 声明。 | Final/Global 只应用一次 offset，Candidate 不提前 drop。普通 NativeQuery 的 offset-only 入口尚未接通，PP 路径不等于 PG/CLI 可达。 |
| CollectLimit | 根 SpecialLimits；单分区直接 Final，多分区按需 Candidate → Single Shuffle → Final，读取实际 computed parent。 | Single，不声明 child ordering。 | 空 bound/零分区产生一个独立空结果分区；offset-only 不做 Candidate reduction。是 TopK 不匹配/超阈值的根回退；Final 上方一般 P/F 尚不等于普通中间算子。 |
| TakeOrderedAndProject | Sort(+Project)+Limit/Offset 的六种提取；完整 payload 进入 Candidate，仅 Final 做最终投影；phase/布局/排序证明重验。 | Single，alias-aware ordering。 | 空域走独立空结果，空 ordering 可用 bounded slice。执行绑定要求实际 direct slot；单固定来源受控 BIGINT 加减键先经必要 Project，Candidate 保留内部键至 Final。超阈值保留普通 Sort+Collect/Global，回退也须满足 Range 能力，不能吞绑定错误。 |
| CollectTail | 根 Tail → 分区 Candidate → Single Shuffle → Final；一分区直接 Final，DuckDB 执行 tail。 | Single，不声明 ordering；保留实际迭代域。 | bound 0/零分区独立空结果；零列保留 carrier；内部 Gather 不得冒充 Final。NativeQuery/Analyzer 的普通 Tail API 尚未接通。 |
| Expand | BasicOperators/DISTINCT 改写 → 实际完整 seed cutoff → 原82 list/struct/UNNEST body；来源、零域及 P/F/Limit/局部 Sort/Single或Hash Exchange 组合见[执行资格](#native-expand-codec-decision)。 | Unknown(0)、无排序；生成值使用 fresh identity。 | 零分区保留零 Task，有分区零行不裁片，零业务列由私有 marker+最终 row-domain proof 保留。确定性且原生不可失败投影；空组、非标量输出、一般 Range 采样及新聚合族不开放。源码接入尚未编译/运行。 |
| Sample | LP→SampleExec、默认 Analyzer/QE 和受限 typed backend/Task Bernoulli 接线已写入。 | 固定扫描及确定性 P/F，lower=0、合法概率和非负无溢出分区 seed；Sample 透传分布、不声明排序，上方接 P/F、分区内 Sort/LocalLimit。 | **未编译/运行**；与 Spark RNG 不逐行等价，放回、非零 lower 和其余来源/消费者仍未资格，见[原生执行](#sample-native-execution)。 |

实际核读固定 Spark 的 `basicPhysicalOperators.scala`（Project/Filter/Union/Coalesce/Range/Sample）、`LocalTableScanExec.scala`、`ExistingRDD.scala`、`EmptyRelationExec.scala`、`DataSourceScanExec.scala`、V2 `BatchScanExec.scala`、`limit.scala`、`ExpandExec.scala`、`SparkStrategies.scala` 及 `QueryExecution.scala`/`SparkPlan.scala` 的准备/执行交接。测试依据包括 DataFrameRangeSuite、ConvertToLocalRelationSuite、DataSourceV2Suite、TakeOrderedAndProjectSuite、PlannerSuite、InsertSortForLimitAndOffsetSuite、ResolveGroupingAnalyticsSuite 和 DataFrameSuite 的相关场景；没有执行上游测试，也未审完 V1/V2 reader、SPJ/runtime filter 或全部失败恢复分支。文件版本统一沿用[固定源码索引](spark-porting.md)，不以类名相同作为等价证据。

本地取证入口为 [strategies](../../modules/query/execution/src/spark_strategies.cpp)、[QE 准入](../../modules/query/execution/src/query_execution.cpp)、[RDD backend](../../modules/query/spark_task/src/native_rdd.cpp)、[实际 RDD 与输入校验](../../modules/query/spark_task/src/native_rdd_planning.cpp)、[绑定及输出布局](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)、[region 编译](../../modules/query/spark_task/src/native_rdd_planning_compile.cpp)、[图编译入口](../../modules/query/integration/src/native_rdd_execution.cpp)、[计算描述](../../modules/query/integration/src/rdd_graph/computations.cpp) 和 [Stage/附件组装](../../modules/query/integration/src/rdd_graph/attachments.cpp)、[NativeQuery 入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)。对应 `modules/engine/duckdb/tests/native_*_rdd_test.cpp`、`modules/query/execution/tests/query_execution_native_test.cpp` 与 `modules/query/integration/tests/native_*_rdd_execution_test.cpp` 的断言仅是待运行验证材料，旧报告不认证新增组合。

<a id="native-array-generate"></a>
<a id="native-collection-generate"></a>
### 内建 Generate 的原生执行

GenerateExec 的数组/Map Explode/PosExplode、数组结构体 Inline 及已绑定 Stack 已写入 typed backend 与 DuckDB 编译接线。BasicOperators 继续保留原 generator、requiredChildOutput、outer、qualifiedGeneratorOutput 和 child；必要准备与 QueryExecution 仅放行 resolved、确定性的 LIST/ARRAY/MAP Explode/PosExplode，以及 LIST/ARRAY<STRUCT/TUPLE> Inline；Stack 单独要求 resolved、确定性值参数及正的 foldable INTEGER 行数绑定，不把 Stack 改成 CollectionGenerator 父类。实际 backend 再验证父 RDD 的 Context/services、完整输出、原生类型、嵌套注解、NULL 性及 generated ExprId 不与输入或彼此重叠。自定义/非确定性 Generator 保持明确拒绝，不由集合展开推导其能力。

默认 native read Analyzer 的入口校验现已接纳上述 Explode/PosExplode/Inline Generate LP：child 与集合参数须已解析、确定性且能针对真实 child 槽位原生编译，Explode/PosExplode 输入限 LIST/ARRAY/MAP，Inline 限 LIST/ARRAY<STRUCT/TUPLE>。输出尚未建立或只有未解析别名时，沿原 ResolveGenerate 创建字段；已有 resolved 输出则复核类型、嵌套注解、源 schema 的 NULL 性和 generated ExprId 唯一且不与输入重叠。pos 与 Map key 在 generatorOutput 中保持非 NULL，outer 仅沿 Generate.output 放宽；Inline 继续保留字段 metadata 和 nullable struct 元素触发的递归 NULL 放宽。保留父列及 unrequiredChildIndex 沿原 LP 字段传递。本次只补现有集合执行域的 Analyzer 准入，不注册 PG SQL 函数、不接入 single-pass/未解析参数的全域解析，也不放行 subquery 参数、自定义或非确定性 generator；PP、Task 执行协议和消费者范围沿既有合同。**代码未编译、未运行。**

原生编译对每个输入行计算一次集合表达式：数组保持列表（定长 ARRAY 原生 cast 到 LIST），Map 先经原生 map_entries 转为 entry 列表；捕获该列表和需要保留的父槽，再用固定 DuckDB 2.0.0 的流式 `generate_series(0, length-1, 1)` 产生下标，通过原生 `list_extract(array, index+1)` 提取元素。PosExplode 输出为零基 INTEGER；原生 checked cast 限定数组长度在 Spark Int 容量内，不允许位置回绕。非空数组保留重复值及 NULL 元素；NULL/空数组在普通模式下不输出，在 outer 模式下各输出一行，位置和元素均 NULL。无输入行或零分区不因 outer 制造一行。定长 ARRAY 沿原生 ARRAY→LIST cast 保留原 NULL 域；没有 C++ 行迭代或单值 Vector 取数。

Map 沿同一个零基下标提取完整 entry，再用原生 struct_extract 分别读取 key/value，不按键独立查找、不排序、不去重。位置对应该输入 Map 的物理条目顺序，不声明跨行或全局排序。正常条目 key 的非 NULL 合同和 value 的嵌套类型/NULL 注解取自固定 ExplodeBase schema；outer 在 NULL/空 Map 上补出的 position（如有）、key、value 全为 NULL，NULL value 不触发补行。保留的父 Map 列不变为 entry 列。Map 构造、键合法性和重复键策略继续由已有表达式/原生输入所有者承担，本节点不新增 map 构造或清洗逻辑。map_entries 的实现复制列表 offsets/validity 并引用原键值子向量，未引入 C++ 逐条遍历或行 codec。

Inline 复用同一份已捕获数组和整数下标，对每个原生 struct/tuple 元素按字段位置提取：named STRUCT 用 struct_extract_at，unnamed TUPLE 用 numeric struct_extract，均为原生一基字段索引。输出沿 LP 的 generatorOutput 保留字段顺序、ExprId、别名、qualifier、metadata、原生类型和嵌套 NULL 注解，不按输出名称查找原始字段。数组中的 NULL struct 元素仍占一行，所有字段为 NULL；NULL/空数组只在 outer 时补一行。nullable struct 元素通过原有 Inline.elementSchema.asNullable 递归放宽字段及嵌套 NULL 性，backend 拒绝输出声明中的不合法收紧。字段全被上层 Project 裁掉时保持真实行数；Generate 的合法零业务列输出纳入已有 NativeRowDomainBinding/私有 BIGINT witness 与完整输出交接，原生类型本身仍受现有存储资格约束，不新增空 struct 类型适配。

<a id="native-generate-sort-aggregate"></a>
Generate → SortAggregate 的局部 Partial 接缝已写入，**未编译/运行**。backend 仅对实际 Generate 完整输出及其既有合格窄链放行；源 grouping 顺序、实际 child/layout、原生状态身份与非 DISTINCT Partial 条件仍由 NativeAggregatePhaseBinding 验证。分组前需原有合格局部 Sort；不从 Generate 继承排序，也不放行未排序或伪造字段身份。直接 Expand 门禁和其他消费者规则未放宽，Complete/Final/PartialMerge 在此局部展开链上不作为新支持范围。

编译先消费 Generate→P/F→局部 Sort 的完整结果，再复用 compile_native_aggregate_core 与 compile_native_aggregate_output_sort，把 Partial core 和必要的输出 Sort 接入同一现有 Task region。后继只读取完整父输出，不回编 seed 或重复 Generate；输出 Sort 保持 SortAggregate 声明顺序，原生状态/NULL 分组/重复输入累计及内存、spill 仍归 DuckDB。没有新 RDD、Stage、Task 协议或自定义状态编解码；Hash 保守路径及可选 Hash→Sort 开关保持原有边界。完整 Shuffle/Final 链的源码接线与待运行断言见[最终聚合交接](#native-generate-final-chain)；不认证全部 Generate 类型/消费者或取消恢复组合。

新增断言源码位于 [native_sort_aggregate_rdd_test.cpp](../../modules/engine/duckdb/tests/native_sort_aggregate_rdd_test.cpp)：Range 稀疏分区/零分区/OneRow、Explode 与 Stack 的重复/NULL 值输入、outer、P/F 重命名后局部排序、Partial 状态/layout 与单次 Generate 组成的完整 region、Hash 替代保留，以及缺排序、外来 ExprId、DISTINCT 和 Complete 拒绝。断言只覆盖对应构造与编译合同，尚未运行；重复计数/NULL 结果、跨 Worker 与 owner 释放后重试还需实际执行验证。源码取证为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` SortAggregateExec 的 requiredChildOrdering/空输入处理、SortBasedAggregationIterator 的初始化/相邻键分组相关片段，以及 DataFrameAggregateSuite 的 nullable/重复分组与排序场景；固定 DuckDB 2.0.0 PhysicalHashAggregate 构造/分组类型与已有 native aggregate phase/core/output-sort 调用链。保留源输入排序和输出语义，采用 DuckDB 局部聚合及原生状态，不迁 JVM iterator/行缓冲；未据本次片段阅读声称完整失败恢复机制已迁移。

<a id="native-generate-final-chain"></a>
Generate → SortAggregate Partial → Hash Shuffle → 局部 Sort → SortAggregate Final 的执行图入口已补源码，**构建未完成、未运行验证**。沿用原 NativeAggregatePhaseBinding 对实际 Partial producer、buffer ordinal、state identity、完整 grouping tuple 与 Hash reader 的重验，不新增状态格式或放宽 Final 输入校验。此前 RDD→EP 的 region 枚举、computation 描述及编码 owner 只承接 Expand/ReplicateRows，现把已有内建 Generate 纳入同一个完整 immediate-parent 切点：以既有 GeneratorNode 的 partitioned seed 与 generate_series 角色消费真实父输出，由既有 format41/42 编译恢复证明约束原生函数及布局；不按函数名称单独授予执行资格。Generate 输出沿既有生成值规则分配 ValueId；Partial 后的原生状态经原 Hash writer/reader 进入 Final，core 与输出 Sort 仍沿同一 SortAggregate owner 的既有内部窄边交接，不新增 Stage、公共协议、调度或恢复权威。

[native_sort_aggregate_rdd_test.cpp](../../modules/engine/duckdb/tests/native_sort_aggregate_rdd_test.cpp) 补完整 Hash Exchange/Final 状态 identity 与 buffer ordinal、四 reducer、零 map 分区及错误 buffer offset 的断言源码；保留既有 Partial 排序与非法阶段拒绝。[native_sort_aggregate_fixture.hpp](../../tests/native_sort_aggregate_fixture.hpp) 在原固定文件来源上构造 Explode(key,key,NULL)、空集合或 NULL 集合，并把实际生成字段作为分组键；原来的普通输入默认行为不变。[native_sort_aggregate_rdd_execution_test.cpp](../../modules/query/integration/tests/native_sort_aggregate_rdd_execution_test.cpp) 包含 12 种直接展开形状，以及 24 种 Generate→Filter→Project 组合（Hash/Sort、inner/outer、重复/NULL元素/空数组/NULL数组，重命名生成列或仅保留父列），另有 2 次同制品重放断言；逐 Task 检查源端恰好一次 Generate、Final 不重复展开，沿已有两 Worker fixture 与独立 DuckDB UNNEST SQL 的 EXCEPT ALL 袋对照核验 FILTER COUNT/COUNT(*)，检查公开输出顺序、owner/runtime 释放、真实 selected receipts 及原两 Stage/七 Task。新增断言已完成独立静态审查，尚未执行；本次构建未完成并按用户要求停止，实际状态见 `runs/explode-build-resume/report.json`。不能宣称重复计数、NULL 分组、跨 Worker 或重放已通过；网络 fixture 的正分区空输入和引擎 fixture 的零 map 分区分开计账，未把两者互相代替。

源码依据另核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` AggUtils.planAggregateWithoutDistinct（Partial/input buffers/Final）、EnsureRequirements.ensureDistributionAndOrdering（先分布再顺序）和 ReplaceHashWithSortAggSuite 的局部/最终替换相关用例。采用源阶段关系及分布/顺序约束，局部原生聚合状态、更新、合并、内存与 spill 沿已有 DuckDB 2.0.0 适配；本次不改聚合算法，也未重新完整审查 Worker 故障、取消或 Shuffle 恢复分支。

<a id="native-stack-generate"></a>
Stack 沿现有 CatalystExpressionCompiler.bind_stack 的行数描述与 StackTypeCoercion 的 NULL literal 类型处理。默认 native read Analyzer 已安装查询所属连接的 Stack binder；在子参数已解析的 Generate LP 上，固定点 StackCoercion 对无 NULL 参数也绑定 INTEGER 折叠行数，NULL literal 继续按同列类型与注解生成 typed NULL，再由原 ResolveGenerate 建立输出字段/别名/qualifier。首参数改写使旧描述失效，下轮重新绑定。入口前置校验允许尚未绑定的 Stack 描述，检查实际输入引用和参数原生编译；有绑定时与真实连接重验，有 resolved 输出时核对 schema 和唯一 ExprId。PP 入口仍要求已绑定、已 resolved。未增加 PG SQL 的 Stack 函数注册/构造、未解析参数的全域解析或 single-pass generator 支持；非法行数伴随未定型 NULL 的源诊断差异仍未资格。执行编译会再次用真实查询连接求值当前首参数，核对 INTEGER、非 NULL、正数和已存 numRows，拒绝过期/伪造绑定。源 numFields=ceil(valueCount/numRows)、同列精确类型及嵌套注解检查继续由 Stack 描述负责，不在 PP 内隐式扩大类型；纯 SQLNULL 等未获原生存储资格的输出仍明确失败。

Stack 原生编译先按源 tail 参数顺序捕获每个值一次，再从已捕获槽按列组成 list_value；第 row 行、第 col 列取原参数 row*numFields+col，list_extract 的越界 NULL 实现不足补空。不同列可以不同类型，同列不因 native binder 偷做 widening。generate_series(0,numRows-1,1) 流式产生行下标，计划/list 元素数取决于实际参数数而非请求行数，未预造 numRows 张行；这仍会使用 DuckDB 原生列表向量，未声称零成本或测得性能收益。父列跟随每个输入发生次数保留，空关系/零分区不造行；合法 Stack 对每个输入固定生成至少一行，outer 不再额外补一行。JVM 的 50 行 codegen 上限不是执行语义限制，本原生路径不导入它。值求值/列表/补空/内存与失败仍交给 DuckDB，无 JVM InternalRow 求值或新协议/Stage。

RDD 保留源分区和真实一对一依赖，不声明输出排序；上方普通 P/F 走已有实际槽位与完整输出证明。Generate 属于行数扩展节点，接入现有 `has_local_expand/native_expand_input` 交接，以完整父输出为 Task 内输入，后续编译不得递归回原输入并重复展开。多层 Generate 也需各自取得完整直接父输出。局部 Sort/Limit 沿已有资格；SortAggregate 的局部 Partial 接缝见[完整展开输出消费](#native-generate-sort-aggregate)。Shuffle/聚合等其他组合继续受已有行扩展门禁约束，没有认证全部消费者。

采用现有 `serialize_native_seeded_generator_fragment` 与 format41/42、RowLocal、单源合同；Worker 恢复复核固定整数序列的实际回调和输入结构，不以函数名称授予资格。没有新增协议版本、Task/Stage 或调度状态权威，没有改动通用 UNNEST 准入。中间列批次、嵌套类型的原生存储视图及 Task 内 region 交接复用既有边界，不新增 BLOB 信封或行 codec。内存、批次、取消与流式算子清理由 DuckDB 和既有 Task 迭代器/完成监听器承担。数组/Map Explode/PosExplode、Inline 与 Stack 的任务计数与完成回传已写入源码、未编译/运行，其余 generator 指标仍未接通；合同与接线范围见[输出行数指标](#generate-output-rows-metric)。

实现入口：[集合编译与资格](../../modules/query/spark_task/src/generate.cpp)、[PP执行](../../modules/query/execution/src/batch_pp_definitions.cpp)、[backend](../../modules/query/spark_task/src/native_rdd.cpp)、[完整输出交接](../../modules/query/spark_task/src/native_rdd_compile_narrow.cpp)、[region编译](../../modules/query/spark_task/src/region.cpp)。原生编译失败不变为空结果；跨查询/错误槽位/不支持的 generator 明确失败。

源码依据实际核读 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 GenerateExec（outer、required child 裁剪、terminate）、generators.scala 的数组/Map ExplodeBase/PosExplode、Inline 的 NULL struct/elementSchema.asNullable 语义及 Stack 的 numRows/numFields/类型检查、tail 求值和行优先排列/补 NULL、GeneratorExpressionSuite 与 GeneratorFunctionSuite 的数组/outer/位置、Map aliases/outer、Inline empty/literal/column、Stack 的多列/补空/同列类型拒绝和保留父列断言；固定 DuckDB 2.0.0 的 table/range.cpp（逐输入行参数、inclusive end、跨批次 state）、scalar/list/list_extract.cpp（1-based 索引、NULL/OOB 及 native slice）、scalar/string/length.cpp 与 BoundCase/Comparison 定义；默认 Analyzer 接线另核读 Spark 的 generators.scala（ExplodeBase/Inline schema）、GeneratorExpressionSuite 的 explode/posexplode/inline 与 GeneratorFunctionSuite 的 inline_outer/outer lateral view 断言；Stack 另核读 StackTypeCoercion.scala、TypeCoercionBase.StackCoercion、Analyzer.ResolveGenerate 与 TypeCoercionSuite 的 Stack NULL 类型断言，采用原固定点顺序，原生绑定描述替代 JVM lazy eval；Stack 另核读 extension/core_functions/scalar/list/list_value.cpp 的列批次构造及 list_value_arrays.test 的相应断言；Map 适配另核读 extension/core_functions/scalar/map/map_entries.cpp、src/function/scalar/nested_functions.cpp 的 MapUtil::ReinterpretMap、src/function/scalar/struct/struct_extract.cpp（包含 struct_extract_at/numeric index 的一基校验）及 test/sql/types/nested/map/test_map_entries.test；静态阅读 range_function_lateral.test、generate_series_null.test 与 test_list_extract.test 的相应断言。DuckDB 源归档 SHA256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。数组/Map/Inline/Stack 内建 generator 没有自定义 terminate 输出，故本适配不实现通用初始化/terminate evaluator；对应自定义能力保留未实现。

已有 [spark_expand_test.cpp](../../modules/engine/duckdb/tests/spark_expand_test.cpp) 补入独立 DuckDB 实例间序列化/恢复、四种 explode 模式、保留数组父列、重复/NULL、空输入、5000 元素跨批次、定长 ARRAY、错误 schema/非法 Inline 输入拒绝断言；Map 断言另覆盖未排序键的位置对应、NULL value/NULL与空Map、重复value、保留原Map、嵌套列表value、5000条目跨批次及既有format42恢复；[native_rdd_test.cpp](../../modules/engine/duckdb/tests/native_rdd_test.cpp) 对数组、Map和Inline共同覆盖 Range 稀疏分区、零分区、OneRow 上的 Generate→Filter→Project、owner 释放后两次 Attempt 和资源计数断言。Inline 断言另含字段别名与原字段名交叉、metadata/递归NULL注解、NULL struct 与全NULL字段区别、nested LIST字段、跨实例恢复、5000元素跨批次、unnamed TUPLE与定长ARRAY，以及真实 RDD 上的零分区/owner释放后两次Attempt/上层零列Project行数保留。Stack 断言另含已解析 LP→BasicOperators→GenerateExec、computed Int 首参数、异构列、重复嵌套LIST值/typed NULL、同列类型拒绝、NULL literal coercion、缺参数补空、重复输入、空输入/outer、5000行跨批次、Int.MaxValue 仅编译不执行，以及绑定不一致拒绝；真实 RDD 覆盖稀疏/零分区、OneRow、P/F与零列裁剪、owner 释放后重试和资源计数。[analyzer_settings_test.cpp](../../modules/query/native_planning/tests/analyzer_settings_test.cpp) 另补真实默认 Analyzer 在 ANSI 开/关、computed INTEGER 行数、有/无 NULL、别名/qualifier、改写后重绑及伪造绑定拒绝的断言源码。同一默认 Analyzer 断言文件另补 ANSI 开/关下的 LIST/ARRAY/Map Explode/PosExplode、Inline、NULL/空集合参数类型、默认名/别名/qualifier、父列裁剪、outer 与嵌套 NULL 注解/metadata；并覆盖已有输出类型/NULL 收紧/嵌套注解错误、ExprId 冲突、错误别名数量、越界引用和非法集合输入的拒绝。这里只核对解析与准入，不把 NULL/空集合的解析断言记为已执行行数证明。**只写入代码，未编译、未运行这些断言或上游测试、未独立审查、未提交/发布**；这些源码不证明运行通过。PG SQL 前端的数组 SRF/UNNEST 映射不属于本批，当前接线入口为已解析的 Catalyst Generate LP；嵌套类型与所有上层消费者仍受其既有资格约束。

<a id="generate-output-rows-metric"></a>
### Explode/PosExplode、Inline 与 Stack 的 numOutputRows 原生接线（未编译、未运行）

本项已写入数组/Map Explode/PosExplode（LIST/ARRAY/MAP）及 Inline（LIST/ARRAY<STRUCT>）、已绑定正整数行数的 Stack 普通/outer 的指标计数与完成适配；只做源码和独立静态审查，**未编译、未运行验证**。其他 generator 及算子的任务指标不由本项开放；SQL UI/listener 展示亦不在本项接通。

**固定源及计数位置。** 实际核读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `GenerateExec.scala:78–133,148–299`、`generators.scala` 的 ExplodeBase/PosExplode/Inline/Stack 及 `GeneratorFunctionSuite` 的 single posexplode/posexplode_outer、explode on map、explode_outer on map/with aliases、inline on literal、SPARK-37947/39061/39496 的 outer/NULL struct 用例及 stack 的行列/补空/NULL/重复生成断言、`SQLMetrics.scala:30–145`、`limit.scala:192–237`、`WholeStageCodegenExec.scala:153–206`、`Task.scala:209–221`、`DAGScheduler.scala:1773–1790,1918–1937` 及 `SQLMetricsSuite` 的 Filter/Range 与 LIMIT 指标断言；归档 SHA256 为 `62d6cf79217d2b08990210848c5f7aab8d3df9925bd2169547c3b2b67dc8404a`。上述测试只读未执行，Filter/Range 用例不是 Generate 专项验收。

Spark 的 iterator 路径在 `rows.map` 中逐行累加；collection codegen 路径则在内层生成循环每轮先 `numOutput.add(1)`，再调用父算子的 consume，父 Limit 仅限制自身接收。后者内层没有相同的 limit/stop 检查，停止条件沿输入外层处理。因此指标描述**实际执行路径在 Generate 输出位置产生的行数**；不能用最终结果行数定义，也不能要求 iterator、codegen 与原生引擎在提前结束时数值恒等。原生实现只统计实际执行送出的批次，不统计未执行集合的理论长度，不为指标补读输入，不新增跨区域 demand 反馈或查询拒绝。

**现有链路内的实现。**

- [GenerateExec](../../modules/query/execution/include/lemo/execution/generate_exec.hpp)继续拥有原 Session 注册的 SQLMetric。`native_output_rows_metric` 只为已解析数组/Map Explode/PosExplode、Inline 及 Stack 获取该指标；具体类白名单与集合类型检查继续排除其他 generator，Inline 另复用其 LIST/ARRAY<STRUCT> 输入校验；Stack 沿既有输入绑定和正整数行数校验准入，native 编译仍复核实际控制表达式，并在 backend 入口核对实际 SparkContext；无创建 Session 的独立 PP fixture 不制造替代 Context/指标。[native region 复制](../../modules/query/spark_task/src/native_rdd_planning.cpp)保留实际观察节点，[输入对齐](../../modules/query/spark_task/src/native_rdd.cpp)经 `with_native_input` 保留原指标与 Trace；普通 PP copy 仍建立冷缓存，不共享运行值。
- [region 编译](../../modules/query/spark_task/src/region.cpp)在实际 Generate 输出后、父级 Filter/Project/Limit 前插入原有认证 TRUE marker。[指标编译](../../modules/query/spark_task/src/metrics.cpp)复用固定 DuckDB COUNT(*)、EXPORT_STATE/combine/finalize 和原批次 tap；定义不消费业务列，沿原私有 BOOLEAN 行载体保留 outer 补行、NULL 元素、重复行及零业务列发生次数，没有 C++ 逐行求值或自写状态编码。
- [Generator 资格](../../modules/query/native_fragment/src/fragment_partition.cpp)只透明穿越已通过真实 binding/path 认证的 TRUE marker；序列化、恢复采用同一检查，不放行任意 Filter。region 编译切点不等于必然完整物化，计数仍以实际引擎执行为准。
- [SQLMetric](../../modules/query/execution/src/metric/sql_metrics.cpp)保留唯一数值，只附带不可变 COUNT 状态解码 kernel/定义身份；不保存规划根或 Task。native executor update 保留注册 metadata，得到独立数值更新；driver 只在完成阶段合并。状态必须解码成单行非 NULL、非负 BIGINT；定义冲突及非法状态明确拒绝。
- [Job 原指标捕获](../../modules/query/integration/src/native_job_compilation.cpp)保留 canonical SQLMetric；[完成适配](../../modules/query/integration/src/metrics_completion.cpp)沿原 Task103/ResultManifest 状态回执、成功/注册围栏和去重账本准备计数。prepare 阶段不更新 driver；所有原聚合状态成功提交后才以无抛错加法应用 SQLMetric 增量，不增加第二份 Attempt 或输出权威。不修改 wire、Stage、Worker 发布及取消协议。

PosExplode 位置沿既有原生生成路径保留零基 INTEGER；Map 的 key/value 从同一 entry 位置配对读取，位置不按 key 排序；outer 补行的位置、key 和元素/value 均为 NULL。指标仍是输出位置的 COUNT(*)，不改为对 position 或 element 计非 NULL 值；位置列被投影裁掉也不能丢失该行发生次数。Inline 的 NULL struct 元素与字段全 NULL 的非 NULL struct 均产生一行；空/NULL 数组只在 outer 补一行。COUNT(*) 不依赖展开字段的非 NULL 值，全部生成列被裁掉也保留行发生次数。Stack 按实际生成行计数，参数不足补出的 NULL 和全 NULL 行仍各计一行；合法 Stack 的正行数不因 outer 再追加一行。Stack 的控制参数求值、值捕获顺序及原生列抽取仍归既有编译器。本项只扩大既有指标入口的具体 generator/集合类型准入，不修改生成、状态解码、Task 协议或完成账本。

**成功、重算和取消。** SQLMetric 注册保持 `countFailedValues=false`。TaskContext 的私有候选只有实际成功且未取消的完成状态可收集；同一 query/Stage/task/attempt 的重复完成回执不追加，冲突回执拒绝。ResultTask 按逻辑输出去重，其余成功重算按固定源追加，不把所有重试都改成永久 exactly-once；未执行 tap 的 zero 回执保持原合同。

[断言源码](../../modules/query/integration/tests/native_rdd_execution_test.cpp)为 Explode、PosExplode 各写入十二种 LIST/ARRAY、普通/outer、重复含 NULL 元素、空 LIST、NULL 数组及 LocalLimit(0/1) 组合，共二十四种；Map Explode、PosExplode 各新增八种非空/空/NULL、普通/outer 及 LocalLimit(0/1) 组合，共四十种；Inline 新增二十种 LIST/ARRAY、普通/outer、混合普通/NULL/全 NULL 字段 struct、单独 NULL struct、单独全 NULL 字段 struct、空 LIST、NULL 数组及 LocalLimit(0/1) 组合，共六十种；Stack 新增十种普通/outer、多行补空、全 NULL 行、单行和 LocalLimit(0/1) 组合，总计七十种。Stack 多行完整消费计十八行，按第二字段过滤后结果十二行；两行全 NULL 参数组计十二行，单行组计六行；补空组不加过滤，outer 保留两列并用独立 LATERAL VALUES 行袋核对参数次序和缺失字段的 NULL，普通组合裁掉所有生成列。完整消费的 Inline 混合数组在生成后按 right_value 过滤，指标固定计十八行而结果六行；单独 NULL struct 和全 NULL 字段 struct 无过滤，各产生六行。普通组合裁掉全部生成列，outer 保留两个字段并用独立 struct_pack/UNNEST 行袋比较，列名按字段绑定。Map 非空输入使用未排序的 z/a/q 键、两个重复来源值与一个 NULL value；普通组合裁掉全部生成列，outer 组合保留 key/value 与可选位置，独立 SQL 以 map_entries/UNNEST 复核配对和 NULL 补行。复用固定 a/b/a 来源和实际源 Filter，重复元素组合按实际 element 槽位过滤；普通 PosExplode 组合裁掉位置列，outer 组合保留位置列，以 WITH ORDINALITY 的一基序号减一并转 INTEGER 独立核对零基位置及 NULL 补行；完整消费用独立固定值核对指标，并用 UNNEST/EXCEPT ALL 核对结果行袋，LocalLimit(1) 按合法行袋子集和实际产出计数上下界检查，不把原生批次停止点硬写成 Spark iterator 的数值；检查 native view/普通 copy 身份、规划 heap 退出后的状态读取、Task103 往返、prepare 不发布、失败/取消候选不可收集、重复/冲突完成回执、ResultTask 与 map 重算差异及本机双 Worker 完成交接。**断言未执行**，不以源码存在认证 LIMIT/TopK 的全部停止时机、所有消费组合、混合 CollectMetrics 同回执、多个 Generate 或真实多机恢复；相关文档/模块检查器亦未运行。

<a id="project-filter-native-contract"></a>
### Project/Filter 的源角色与原生执行边界

ProjectExec 已组合唯一 CodegenSupport、PartitioningPreservingUnaryExecNode 和 OrderPreservingUnaryExecNode；FilterExec 已组合唯一 CodegenSupport 与 GeneratePredicateHelper self-type。两者的 inputRDDs 委托真实 child 的相同角色，缺角色明确失败；doProduce 委托 child.produce，并传入自身角色。Project 的 usedInputs 继续只标识重复引用；Filter 的 usedInputs 继续为空，输出 NULL 性、分布、排序及实际槽位 NULL 证明保持原合同。EXPLAIN 分别展示实际投影表达式/输入与条件/输入，不以 alias 的输出 Attribute 隐去计算表达式。

Filter 的 lazy numOutputRows 沿实际构造 Session/SparkContext 注册，经现有 sealed SQLMetricMapLease 保持同一 cell；异常时不安装缓存。Session 和 metric lease 均 Trace，普通 copy 通过已有 copy_context_session 激活原 Session，复制节点的指标保持冷态且独立，不将运行缓存加入结构 key。**这里只补指标声明与生命周期，Task 输出计数、Attempt 合并和 UI 回传仍未接入**，不能将零值当成运行统计。

两者的 LP 选择和 doExecute → typed backend.project/filter → native narrow region → DuckDB LogicalProjection/LogicalFilter 已有实现。代码生成角色用于源合同表达；doConsume 明确拒绝 JVM 代码生成，公共 CodegenSupport.produce/consume 与 GeneratePredicateHelper 的生成方法仍未迁移。QueryExecution 明确不安装 JVM CollapseCodegenStages，本批不因角色存在而开启 JVM WholeStage，也不新增行 evaluator、codec、Task 协议或 Stage。

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala 中 ProjectExec/FilterExec/GeneratePredicateHelper，ProjectEvaluatorFactory、FilterEvaluatorFactory，以及 WholeStageCodegenSuite 的 range/filter 断言。采用角色/委托、重复引用、属性和 lazy metric 语义；JVM UnsafeProjection/Predicate 执行交现有 DuckDB compiler。上述源实现和断言已静态阅读，这些新增断言尚无编译、运行或独立审查证据。

入口：[PP 定义](../../modules/query/execution/include/lemo/execution/basic_physical_operators.hpp)、[方法实现](../../modules/query/execution/src/basic_physical_operators.cpp)、[原生 lowering](../../modules/query/spark_task/src/unary.cpp)、[执行区域](../../modules/query/spark_task/src/region.cpp)、[实际槽位证明](../../modules/query/spark_task/src/native_rdd_compile_support.cpp)。

本次关系型 PP 对账限于策略/执行入口及明确门禁，不是九个算子族的完整语义验收：

| 算子族 | 静态核对结果 | 剩余边界 |
|---|---|---|
| Project / Filter | BasicOperators、typed backend、native region 的投影/过滤已接入；源角色与 Filter lazy 指标在本批补入。 | 任意表达式/父族组合不自动开放，JVM生成与任务指标仍不完整。 |
| Join | SHJ/SMJ/BHJ/BNLJ/Cartesian 的 PP 执行均有实际 backend 路径。 | 类型/build side/skew、真实广播或 Shuffle 输入有显式门禁；未在本批核实所有 NULL/失败/重试分支。 |
| Aggregate | Hash/SortAggregate 均有 actual phase binding 和 DuckDB 编译。 | Hash 的普通函数入口主要为一致 Partial/Final；Sort 还承接经认证 Complete；key-only 单独认证，非任意 mode/distinct 混用。ObjectHash/MergingSessions/UpdatingSessions 仍直接拒绝执行。 |
| Sort | typed backend、实际 sort binding 和 DuckDB lowering 已接入。 | 全局分布、来源与键资格仍受门禁；Spark forced-spill 测试钩子及 JVM 生成未迁移。 |
| Limit / TopK / Tail | BaseLimit、CollectLimit、TakeOrderedAndProject、CollectTail 均有 typed 执行入口及原生 phase 交接。 | 本地/候选/最终域不可混用；普通入口及来源资格仍按各自 owner，未由静态入口存在证明全部组合可运行。 |
| Window | WindowExec → backend.window → 已认证输入 → DuckDB 窗口编译存在。 | 需实际完整 Single/Hash 输入及排序；函数/frame、重复身份、NULL/失败组合尚非完整验收。 |
| Generate | BasicOperators 已选择 GenerateExec，ReplicateRows 有独立专项执行。 | 数组/Map Explode/PosExplode、Inline 的默认 Analyzer 准入及 Stack 自动行数绑定已补，沿[原生接线](#native-collection-generate)，未编译/运行；PG SQL Stack 注册/构造、自定义初始化/terminate 和所有消费者组合仍未闭合。 |

### 同根因工作的完整交付边界

以下是相关算子事项的合包边界，不另建按 SQL 形状拆分的待办或替代算子 Feature；实现和运行验收分别记录。不同包只有在文件所有权与公共交接已固定时并发，共享布局改动须先统一接口。

| 根因/目标 | 必须一并交付的行为边界 | 归属、依赖及必要断言 |
|---|---|---|
| 重复 ExprId 的槽位 NULL 证明 | 实际父槽绑定、共享 Filter 校验、跨透传/分组后的重验、合法同槽重复引用与独立槽拒绝；不按来源家族补防线。 | 下文 Project/Filter 合同；断言覆盖 Union→Coalesce→Filter、无 NULL 强化、真实同槽投影、clone 与透传链。不能把合同失实外推为已复现错误结果。 |
| 基础算子的组合资格 | QE 节点局部递归、实际父 RDD/依赖/布局资格、Union 分支 occurrence、Coalesce 分组、分区敏感算子的完整 computed cutoff、Stage 编译一起闭合。 | [RDD owner](rdd-core.md)；断言覆盖混合来源、嵌套 Union/Coalesce、空域、组内/组后 Limit/Sort、可选准备关闭及非法绑定。Expand/Window 的独立资格不由此自动开放。 |
| 排序键及保守排序路径 | 入口计算键、语义绑定、必要隐藏键布局/属性映射、TopK Candidate/Final、普通 Sort/Range 采样及恢复重验。 | 单固定来源的受控 BIGINT 加减键已由[terminal owner](planning-kernel.md#native-pg-terminal-clauses)承接，尚未运行验收；其余表达式/来源仍为未实现目标。依赖真实输入布局，一起覆盖 TopK 选中/不适用、阈值与关闭优化，不能只改 strategy 后仍在 Range 回退失败，不将剩余能力目标误报为普通 SQL 错误结果缺陷。 |
| Expand 来源与完整输出域 | 来源准入、零分区/零列、row carrier、region/cutoff、上下游 P/F/Limit/Sort/Exchange、COUNT 阶段身份及逐 projection 求值合同。 | 复用基础组合交接；局部 UNNEST 测试不能证明生产域。放宽前须补原生非确定性/异常及类型资格证据，不把相邻聚合族一起纳入。 |
| 终端 API 与 collector 输出交接 | offset-only/Tail 的入口与 Analyzer/Optimizer、根/中间选择、Final 输出资格、后继消费与一次规范化。 | 保留 Candidate/Shuffle/Final owner；断言覆盖空域、NULL/重复、顺序、offset 只应用一次及伪造 phase 拒绝。当前 PP/RDD 实现不等于普通 SQL API 已开放。 |
| Sample | [受限原生无放回执行](#sample-native-execution)源码已接。 | 放回、非零区间、负 seed、其他来源/消费者、统计回传及运行验证仍待补；不以 Range 采样或任意 random Filter 替代。 |

V1 reader provider、任意外部 RDDScan、非空零列 LocalTable 及 V2 runtime filtering/SPJ 各有独立来源合同，保留为矩阵中的未实现目标，不因基础组合修订顺带开放。

<a id="operator-migration-register"></a>
## 算子完善：目标、盘点与事项

Epic `EPIC-OPERATORS`（Spark 批处理算子完善）：覆盖固定 Spark 4.0.1 的批处理算子；streaming 明确不翻译，批处理跨语言能力必须解决。默认按固定源码 1:1 翻译；与 DuckDB 实现或计算语义冲突时以 DuckDB 为准。逐项记录 Spark 行为、冲突、DuckDB 等价方式、影响及验证，不能静默跳过。全局分布式合同仍须与局部计算等价，不能兑现的候选明确拒绝并登记缺口。目标不预先缩为常用子集；不另搬 Spark JVM 本地计算内核。

关闭条件：完整源清单核对完成，排除明确不翻译的 streaming 后，范围内每项都有翻译或有依据的等价承接、真实消费者和匹配范围的验收；未解决项不能靠同名节点或局部编译掩盖。记录格式及状态核定遵守[统一流程](../README.md#issue-recording-workflow)。

范围依据见[流处理排除与跨语言必做目标](../design/planning/spark-framework.md#算子翻译范围流处理排除跨语言必须承接)。全源具体节点157个，19个纯streaming节点保留排除记录、不计活动或未完成；138个范围内具体节点继续推进，其中27个批处理跨语言/对象/辅助节点为必做目标。纯流式Python有状态节点按streaming排除；共享接口及批处理session-window不按目录或名称整体排除。范围排除不是验收完成。

本 Epic 的算子 Feature 按基本实现证据进一步区分状态：没有基本实现，或尚未确认本节点的基本实现/等价承接，放在**待讨论**，两者在卡片中分别标明；已经确认本节点主体或有依据的等价实现、仍需接线/完善的，放在**方案成型**。目标明确或列为必做，不能单独证明方案成型；邻接基础和同名声明也不足以证明本节点的基本实现。待讨论不撤销跨语言必做目标，已获授权的调查和设计可继续推进。交付待验收与验收完成仍按统一流程；本规则不把分析、盘点或缺陷任务一律按算子是否有主体来归类。

102个基本实现待核节点已继续沿实际消费者复核：限定等价基础已确认14项；已有底座，算子主链未接58项；确认当前主链缺少承接28项；等价映射仍需裁定2项。这里的“算子主链未接”保留已有LP、目录、变量、原生函数或表写底座，不表示全部产品能力不存在；限定等价承接保留差异和具体输入域，不认证整个节点。逐卡源码位置、固定源职责、入口门禁、反证和具名报告见总览 basic_followup 字段。

### 算子任务的委托与推进

每个具体算子作为 Epic 下的同层 Feature。创建时给出任务目标、完成条件及本节设计原则即可，具体适配方案、分支拆解、源码依据和验证细节由接任务的人在过程中补齐，不要求统筹预先想清所有算子的做法。沿[任务委托与执行记录](../README.md#task-delegation)推进，详细合同仍归本页及相关 owner。

算子目标为承接该节点的固定 Spark 职责并接入真实执行；默认逐项翻译，与 DuckDB 冲突时由 DuckDB 承接局部计算并记录差异及影响，保留全局分布、排序、字段身份和输出合同。普通兼容适配由执行者自主决定；不能兑现的候选明确拒绝并保留缺口，拒绝本身不等于任务完成。超出现有批处理产品范围、需要新增运行时或改变核心边界时，提交依据和建议讨论，不静默缩小 Epic，也不自行扩大实现授权。

接手时先核已有实现、限定通过范围和剩余工作，避免重做或重置历史证据；已有任务目标与原则内的完整实现授权时，自主完成调查、设计、实现及必要验证。推进中将关键取舍、依赖和阻塞回填到原任务，完成后补齐实际消费者、提交、匹配制品的验证与剩余范围。派单必须明确操作授权，不能从看板登记、负责人或“待讨论”字样推定已经授权或必须等待详细设计。

### 全量物理节点清单与核对方法

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。完整归档SHA256 `62d6cf79217d2b08990210848c5f7aab8d3df9925bd2169547c3b2b67dc8404a` 与既有索引一致。扫描归档全部src/main Scala class/trait声明，沿extends/with求SparkPlan继承闭包，区分abstract class/trait与具体类；包含sql/hive，不再按Exec后缀或execution单目录截断。下表列157个具体类；另有53个抽象基础。该物理节点口径包括占位、包装、命令、流处理及跨语言类，不表示都属于已开放批处理产品范围；逻辑计划节点及非SparkPlan表达式不混计。

本表替代旧27/30/31主干计数及158条Exec后缀声明表。新增非后缀节点包括PlanLater、InputAdapter、SkewJoinChildWrapper、AppendDataExecV1、OverwriteByExpressionExecV1；Hive节点也已纳入。InSubqueryExec为表达式，不计入物理节点清单。

名单与实现分别核对。本轮已对 157 个具体节点逐卡记录固定源、实现/邻接承接、实际消费者或门禁、既有报告和待核部分；特殊域仅核声明/入口与调用摘录，未完整审阅的辅助类、失败路径及专项测试明确保留，不能把本轮回填写成所有机制已审完。53 个抽象基础本轮仅保留导航。详证、报告 source_sha256 与状态依据在总览各 Issue.audit。已有完成范围保留：LeftOuter SHJ历史专项通过；其它主干owner记录的限定执行进展不因本次全量对账而重置。未核证据不冒称完整算子通过。C++列的同名声明不等于语义或消费者闭合。本轮当前实现核查基线为 `ecfa08ae23efa39fc4c9b724e87cfcf4d01fd972`；分支交付只核本地已登记引用 `caa92ce4fe2d`，未联网刷新；具名报告各按 source_sha256 对应制品解释，未提交增量不算发布。

#### 按清单顺序推进

按编号自上而下核对。登记状态取自 [Spark 迁移看板](../development/spark-tracker/index.html)，反映任务当前记录；每行的实现范围和运行证据见右列及其 owner。流处理行保留编号并跳过实施，抽象基础按具体节点的依赖处理。遇到源码已接待验的节点，记录证据缺口后继续下一项。发现实际实现或接线缺口时，在原卡明确 LP→PP、PP→RDD/Task、Task→DuckDB 的首个阻塞和最小改动，完成源码交付后更新该卡及本行。

首轮已走到 157。035–157 的粗体前缀标记下一处工作边界，原条目继续保存历史范围和证据：123 项中，19 项为流处理排除项，25 项已有源码主链并需按输入域验收，3 项本轮补齐节点执行但仍待生产策略。其余沿目录、事务、缓存、变量、调试或对象／跨语言宿主分别推进；EXPLAIN 展示节点保留源不可执行合同。首轮为清单和关键接缝静态核对，未重新审计所有消费者及失败路径。

| 顺序 | 登记状态 | 具体节点 | 固定源码:行 | 父类/合同 | 已有范围与待办 |
|---|---|---|---|---|---|
| 001 | 方案成型 | CollectMetricsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/CollectMetricsExec.scala:33 | UnaryExecNode | 源节点、AggregatingAccumulator、BasicOperators/native-ready/Region 与 Task103 完成交接已写入；真实聚合须有 DuckDB 状态资格。直接相邻、同 Region 的正数 LocalLimit 已补裁剪后观察接线，新增断言未运行。成功重算与 ResultTask 计数按固定源区分，详细合同及未运行断言见[指标包](spark-aqe.md#collect-metrics-translation-design)。指标代码提交 `5193b3868`，未编译/测试；OPERATOR-CollectMetricsExec |
| 002 | 待讨论 | ColumnarToRowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/Columnar.scala:68 | ColumnarToRowTransition, CodegenSupport | [单 child 的源定义与 codegen/输入/指标合同已补](#columnar-to-row-definition)，定义保留，执行与代码生成仍明确拒绝。默认 DuckDB 批次链无中间行式消费者；当前无需插入转换，等出现具体消费者再评估适配；OPERATOR-ColumnarToRowExec |
| 003 | 方案成型 | RowToColumnarExec | sql/core/src/main/scala/org/apache/spark/sql/execution/Columnar.scala:445 | RowToColumnarTransition | 普通执行和认证广播已按固定源职责委托子节点，复用其缓存及错误处理。实际转换与转换指标仍显式拒绝；新增断言未运行。见[定义和执行边界](#row-to-columnar-definition)。 OPERATOR-RowToColumnarExec |
| 004 | 方案成型 | CommandResultExec | sql/core/src/main/scala/org/apache/spark/sql/execution/CommandResultExec.scala:34 | LeafExecNode, InputRDDCodegen | 已核 eager 命令结果和原生 completed-result RDD 接缝。直接 collect/take/tail 消费完成结果并更新 driver 指标；RDD 路径尚缺源节点的任务侧逐输出行计数。通用运行宿主和监听器另属原任务。见[命令执行与结果](#sql-command-execution)。 OPERATOR-CommandResultExec |
| 005 | 方案成型 | RowDataSourceScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala:110 | DataSourceScanExec, InputRDDCodegen | 已接扫描描述与属性，当前缺 V1 行扫描生产者和默认策略接线。需要先明确实际 V1 来源、输入域及原生 DuckDB 适配；固定文件 V2 扫描不能证实该 V1 路径。见[扫描定义批次](#batch-pp-definitions-20261203)。 OPERATOR-RowDataSourceScanExec |
| 006 | 方案成型 | FileSourceScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala:607 | FileSourceScanLike | 固定文件已由 NativeFixedScan → BatchScanExec → RDD → Worker 承接。V1 reader、分桶文件组、运行时裁剪和列式插件仍需真实来源与消费者；阶段准备的分桶属性不证明文件读取已接。见[阶段准备](spark-aqe.md#adaptive-stage-preparations)。 OPERATOR-FileSourceScanExec |
| 007 | 方案成型 | EmptyRelationExec | sql/core/src/main/scala/org/apache/spark/sql/execution/EmptyRelationExec.scala:31 | LeafExecNode, InputRDDCodegen | 已接 typed-empty collect/take/tail、普通和列式空 RDD 与规范化；原 logical 只保留来源和输出身份。当前未见基础空关系缺实现，AQE 和相邻算子的零域组合仍待验。见[基础 PP 行为](#basic-pp-behavior-20261203)。 OPERATOR-EmptyRelationExec |
| 008 | 待讨论 | ExternalRDDScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/ExistingRDD.scala:64 | LeafExecNode, ObjectProducerExec | BasicOperators 已把 ExternalRDD 选为 ExternalRDDScanExec，执行仍缺实际外部对象 RDD 消费者及其到本地计算的类型边界。受控原生 RDDScan 是独立入口。见[扫描定义批次](#batch-pp-definitions-20261203)。 OPERATOR-ExternalRDDScanExec |
| 009 | 方案成型 | RDDScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/ExistingRDD.scala:276 | LeafExecNode, StreamSourceAwareSparkPlan, InputRDDCodegen | 受控同查询原生 RDD 已经校验 Context、服务、列身份和布局，经别名 Project 交给 Task。任务侧输出行数仍待接；外部对象 RDD 和 streaming 属独立范围。 OPERATOR-RDDScanExec |
| 010 | 方案成型 | ExpandExec | sql/core/src/main/scala/org/apache/spark/sql/execution/ExpandExec.scala:36 | UnaryExecNode, CodegenSupport | BasicOperators、QueryExecution 资格、typed Expand RDD 与 DuckDB 原生展开已接。逐组表达式确定性、输出域及各消费组合仍受原门禁。完整 Worker 组合证据见[消费者边界](#native-expand-consumers)。 OPERATOR-ExpandExec |
| 011 | 待讨论 | GenerateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/GenerateExec.scala:59 | UnaryExecNode, CodegenSupport | 数组／Map Explode、PosExplode、Inline 和 Stack 的原生 lowering 与任务完成行数指标已有源码。PG 入口的 Stack 构造和自定义 evaluator 仍缺。[生成器与指标](#generate-output-rows-metric)。 OPERATOR-GenerateExec |
| 012 | 方案成型 | LocalTableScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/LocalTableScanExec.scala:34 | LeafExecNode, StreamSourceAwareSparkPlan, InputRDDCodegen | 已接原生 collection 扫描与分片，以及 collect／take／tail 的 driver 行数指标。融合 Task 内的扫描行数指标及取消／失败运行证据仍待补。 OPERATOR-LocalTableScanExec |
| 013 | 方案成型 | MultiResultExec | sql/core/src/main/scala/org/apache/spark/sql/execution/MultiResultExec.scala:24 | SparkPlan | 节点源码已接普通执行：非空选择末 child，空输入复用实际 native EmptyRelation 后端。BasicOperators 已接有序子计划规划，SQL scripting 生产入口仍待装配；新增断言未运行。[执行边界](#multi-result-definition)。 OPERATOR-MultiResultExec |
| 014 | 方案成型 | SortExec | sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala:40 | UnaryExecNode, BlockingOperatorWithCodegen | 局部排序、Single 全局排序及限定 Range Shuffle 路径已接。12 月 4 日 Q2 制品有聚合后 Range 的结果、顺序和 AQE 开关证据；其他输入域和当前版本仍分别核实。[Q2 证据](spark-aqe.md#exchange-准备-action-与混合图接入)。 OPERATOR-SortExec |
| 015 | 待讨论 | SparkScriptTransformationExec | sql/core/src/main/scala/org/apache/spark/sql/execution/SparkScriptTransformationExec.scala:38 | BaseScriptTransformationExec | 保留脚本节点、输入输出字段和所需属性；执行仍需实际脚本宿主、Serde、失败与取消合同。 参见 [定义边界](#script-transformation-definition)。 OPERATOR-SparkScriptTransformationExec |
| 016 | 已完成 | PlanLater | sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala:59 | LeafExecNode | 占位节点已被 SparkPlanner／QueryPlanner 递归替换，Region 拒绝遗留占位；维持已完成。 OPERATOR-PlanLater |
| 017 | 方案成型 | SubqueryAdaptiveBroadcastExec | sql/core/src/main/scala/org/apache/spark/sql/execution/SubqueryAdaptiveBroadcastExec.scala:35 | BaseSubqueryExec, UnaryExecNode | DPP 中间描述已有实际规划消费者，由 PlanAdaptiveDynamicPruningFilters 替换为具体子查询或原规则允许的替代。节点自身执行拒绝符合源职责。 参见 [阶段优化组](spark-aqe.md#adaptive-stage-optimizer-dpp)。 OPERATOR-SubqueryAdaptiveBroadcastExec |
| 018 | 待讨论 | SubqueryBroadcastExec | sql/core/src/main/scala/org/apache/spark/sql/execution/SubqueryBroadcastExec.scala:46 | BaseSubqueryExec, UnaryExecNode | 已有具体广播子查询节点、异步收集接口与规则构造；生产端提取广播键的 provider 待接。普通 scalar／IN 子查询运行时不等于该 provider。 参见 [阶段优化组](spark-aqe.md#adaptive-stage-optimizer-dpp) · [B01/B04](catalyst-rules.md#optimizer-basic-sql-closure)。 OPERATOR-SubqueryBroadcastExec |
| 019 | 方案成型 | InputAdapter | sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala:504 | UnaryExecNode, InputRDDCodegen | 现有 child 普通／列式委托、raw broadcast hook 及透明展示符合源接口；真正 JVM 代码生成无 native 消费者。 参见 [节点合同](#input-adapter-definition)。 OPERATOR-InputAdapter |
| 020 | 方案成型 | WholeStageCodegenExec | sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala:633 | UnaryExecNode, CodegenSupport | 列式入口已委托 child；WholeStage 行式 Java 代码生成保持定义边界。默认 native 准备直接交付 DuckDB Task 区域。 参见 [节点 owner](#whole-stage-codegen-definition)。 OPERATOR-WholeStageCodegenExec |
| 021 | 方案成型 | AQEShuffleReadExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEShuffleReadExec.scala:41 | UnaryExecNode | 实际 Stage runtime 消费 partition specs 并缓存同一个读 RDD，普通／列式共用；prepared runtime 有限定生产接线。local／skew 多种域分别取证。 OPERATOR-AQEShuffleReadExec |
| 022 | 方案成型 | AdaptiveSparkPlanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala:69 | LeafExecNode | NativeAdaptiveSparkPlanExec 具体类已有生产准备与 Result action 消费者，限定物化／复用／修订已接；完整规则覆盖、缓存 provider 与恢复矩阵仍开放。 OPERATOR-AdaptiveSparkPlanExec |
| 023 | 待讨论 | SkewJoinChildWrapper | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala:261 | LeafExecNode | OptimizeSkewedJoin 已在 Stage 准备序列构造，规则为合格 SHJ／SMJ 构造临时 wrapper 并在校验后去除；wrapper 执行拒绝符合源合同。实际 skew 域由 reader 和 Join backend 决定。 OPERATOR-SkewJoinChildWrapper |
| 024 | 方案成型 | ShuffleQueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:195 | ExchangeQueryStageExec | 生产 runtime 已供给 Shuffle Stage，普通读取认证原 lineage 和复用视图；列式入口已补共用同一个已登记 reader 与缓存。新增断言未运行。 OPERATOR-ShuffleQueryStageExec |
| 025 | 方案成型 | BroadcastQueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:244 | ExchangeQueryStageExec | NativeAdaptiveSparkPlanExec 已供给实际 Broadcast runtime，Stage 保留原认证广播载荷；已有 Q2 限定验证，完整故障／取消矩阵仍开放。 OPERATOR-BroadcastQueryStageExec |
| 026 | 待讨论 | TableCacheQueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:281 | QueryStageExec | Stage 具备已物化／异步提交状态机，NativeAdaptiveSparkPlanExec 委托 services 的 handler；仍需实际缓存服务提供全分区提交。 参见 [缓存生命周期](#sql-cache-lifecycle)。 OPERATOR-TableCacheQueryStageExec |
| 027 | 方案成型 | ResultQueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:312 | QueryStageExec | NativeAdaptiveResultAction 已消费正式 Result submission，按原围栏处理完成、失败和读取恢复交接；其他 Result action 及恢复场景分别核验。 OPERATOR-ResultQueryStageExec |
| 028 | 方案成型 | HashAggregateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/HashAggregateExec.scala:52 | AggregateCodegenSupport | 原生策略已直接构造并资格校验 HashAggregate，合格原生状态走 Task；普通及分阶段聚合已有消费者。多 DISTINCT、顺序敏感及对象状态仍按原资格。 参见 [RewriteDistinctAggregates](catalyst-rules.md#rewrite-distinct-aggregates)。 OPERATOR-HashAggregateExec |
| 029 | 待讨论 | MergingSessionsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/MergingSessionsExec.scala:41 | BaseAggregateExec | 节点属性和所需顺序已有定义；真实 session interval 合并、聚合状态与 AggUtils 接线仍缺。 参见 [定义边界](#merging-sessions-definition)。 OPERATOR-MergingSessionsExec |
| 030 | 待讨论 | ObjectHashAggregateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/ObjectHashAggregateExec.scala:60 | BaseAggregateExec | 定义及指标元信息已接，ReplaceHashWithSortAgg 当前只消费 HashAggregate；通用对象状态及 ObjectHash 执行仍待原生等价设计。 参见 [定义边界](#object-hash-aggregate-definition)。 OPERATOR-ObjectHashAggregateExec |
| 031 | 方案成型 | SortAggregateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/SortAggregateExec.scala:34 | AggregateCodegenSupport, OrderPreservingUnaryExecNode | 原生 SortAggregate 已有绑定与执行；原生准备可由 ReplaceHashWithSortAgg 在已满足排序时转换合格 Hash 节点。不能据此扩大分组键、DISTINCT 或完整阶段资格。 OPERATOR-SortAggregateExec |
| 032 | 待讨论 | UpdatingSessionsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/UpdatingSessionsExec.scala:39 | UnaryExecNode | 批处理节点定义保留；session 更新、实际输入排序、buffer／spill 和 AggUtils 接线仍待。流式分布规则不计入本项。 参见 [定义边界](#updating-sessions-definition)。 OPERATOR-UpdatingSessionsExec |
| 033 | 方案成型 | ProjectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:42 | UnaryExecNode, CodegenSupport, PartitioningPreservingUnaryExecNode, OrderPreservingUnaryExecNode | 默认策略、实际窄 RDD 和 DuckDB Project 已接；已有普通扫描投影证据。复杂表达式、错误激活及任意父子域按既有资格。 参见 [节点合同](#project-filter-native-contract)。 OPERATOR-ProjectExec |
| 034 | 方案成型 | FilterExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:220 | UnaryExecNode, CodegenSupport, GeneratePredicateHelper | 默认策略、窄 RDD 和 DuckDB Filter 已接，原生谓词保留过滤与 NULL 语义；numOutputRows 仍只有定义。接任务指标前需区分实际输出与提前停止消费。 参见 [节点合同](#project-filter-native-contract)。 OPERATOR-FilterExec |
| 035 | 进行中 | SampleExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:313 | UnaryExecNode, CodegenSupport | **源码已接，逐输入域验收。** **定义与受限原生执行接线已写入，未编译/运行**；五字段、角色、输出/分布与 lazy 指标保留；doConsume 仍 mock。范围与差异见[Sample](#sample-definition)及[原生执行](#sample-native-execution)；采样后 Filter 已补直接 RDD 断言，未运行；OPERATOR-SampleExec |
| 036 | 方案成型 | RangeExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:416 | LeafExecNode, CodegenSupport | **源码已接，逐输入域验收。** BigInt 边界/正负 step/空片、实际 num_slices、原生 range Task、自然分片及 P/F/Limit 接线存在；不可重置为“Range 多片未实现”。 registered-consumers-r5 的 native_range_rdd_execution 与 spark_native_range 已通过各自原场景。 确认缺口：单片 native ordinal 超 INT64_MAX 仍拒绝；原生顺序保护保留额外本地 Sort；其它父/消费者按原资格限制。 待核：新增分片 TopK/local Sort、极端容量及完整失败/取消边界的当前制品报告未对齐。；已核实际默认入口从本次分区预算传入 leaf 并行度。宽整体范围逐分片原生编译断言已补，未运行。 OPERATOR-RangeExec |
| 037 | 方案成型 | UnionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:686 | SparkPlan | **源码已接，逐输入域验收。** 位置类型/nullable 输出、真实 union_all backend、RangeDependency 与 BranchProjection/Concatenate 已实现；当前源码补空/单孩子、零分区域、嵌套及已认证原生计算父、零业务列。扩展未编译或运行；direct compute、partitioner-aware、columnar、取消恢复/AQE 仍未闭合。；根 Union 与上方 P/F 有具名历史证据；当前合法 Worker 路径保位置和每次分支身份，direct compute 仍保实际父分区身份门禁。 OPERATOR-UnionExec |
| 038 | 方案成型 | CoalesceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:731 | UnaryExecNode | **源码已接，逐输入域验收。** 真实多父窄依赖、连续分组与固定源 P/F 首域已有实现和历史限定证据；当前补零父 Single 特例、零列及通用计算父同 Task 组合，详见 RDD owner。新增扩展未编译或运行；locality、direct compute、完整恢复仍未闭合。；Worker 路径保实际分组合并，零父输入 Coalesce(1) 保留一个空分区；direct compute 与通用父恢复按原边界。 OPERATOR-CoalesceExec |
| 039 | 待讨论 | SubqueryExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:818 | BaseSubqueryExec, UnaryExecNode | **源码已接，逐输入域验收。** **普通标量限定链已接，未运行**；显式Spark读入口沿[B01/B04](catalyst-rules.md#optimizer-basic-sql-closure)装PlanSubqueries、实际SubqueryExec/CollectLimit(2)、准备Job与原生完成结果；0/1/>1基数合同保持。通用/广播key provider、DPP及复用包装不据此放开，Worker整链结果与失败证据待授权验证。；实际 native preparation 收集原生结果，限定标量保留最多两行作基数检查；普通 RDD execute 继续拒绝。 OPERATOR-SubqueryExec |
| 040 | 方案成型 | ReusedSubqueryExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:901 | BaseSubqueryExec, LeafExecNode | **源码已接，逐输入域验收。** 永久复用包装、canonical/属性身份映射和委托、ReuseExchangeAndSubquery 实际规则消费者存在；最新限定复用规则测试通过。 确认缺口：普通具体 Subquery/Broadcast-key 收集和默认完整 AQE 不能由包装节点或规则通过推定接通。 待核：真实多消费者数据执行、缓存共享生命周期与失败取消尚未逐项核实。；复用节点继续委托原子查询完成结果；原生默认配置中的 subquery reuse 关闭，不能由包装存在推定默认生产复用。 OPERATOR-ReusedSubqueryExec |
| 041 | 方案成型 | InMemoryTableScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/columnar/InMemoryTableScanExec.scala:53 | InMemoryTableScanLike | **缓存运行宿主待接。** **源码节点与策略已接，生产缓存runtime未供给**；保实际relation/builder、属性映射、统计、原生编码/裁剪/扫描角色及全部剩余行谓词；持久化与跨query输入仍缺。见[缓存生命周期](#sql-cache-lifecycle)。本包未编译/测试/新增测试/review。；缓存节点已选出，持久化及跨查询/cache RDD 实际运行宿主仍是下一处阻塞。 OPERATOR-InMemoryTableScanExec |
| 042 | 方案成型 | ExecutedCommandExec | sql/core/src/main/scala/org/apache/spark/sql/execution/command/commands.scala:64 | LeafExecNode | **源码已接，逐输入域验收。** **源码主链已接，未编译/未运行**；BasicOperators 将实现 RunnableCommandRole 的逻辑命令交给 ExecutedCommandExec，包括已分析的 CreateViewCommand 和 AlterViewAsCommand；未分析的分析型命令由工厂拒绝。真实run成功及Schema校验后才发布普通lazy结果，失败可重试；QueryExecution.commandExecuted另按LazyTry缓存失败。具体生产命令provider仍须装配，见[命令执行与结果](#sql-command-execution)。；RDD 入口先取已绑定后端，再执行有副作用的命令；直接收集仍可使用原 Session。新增断言未运行。 OPERATOR-ExecutedCommandExec |
| 043 | 方案成型 | DataWritingCommandExec | sql/core/src/main/scala/org/apache/spark/sql/execution/command/commands.scala:110 | UnaryExecNode | **写入／事务 provider 与策略待接。** **公共命令编排已接，具体生产写入仍缺**；DataWritingCommand/Exec、真实child传递、输出重命名、指标/写统计与根目录检查已有源码；BasicOperators已选择本Exec。既有PG写入→Worker→metadata commit仍沿原路径，未由此切换Spark写入；完整planned-write、writer/commit消费者未补齐，见[命令执行与结果](#sql-command-execution)。该实现尚无编译或运行证据。RDD 入口先取已绑定后端，再执行写入命令；未接具体生产 V2 writer。新增断言未运行。 OPERATOR-DataWritingCommandExec |
| 044 | 待讨论 | CreateVariableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/command/v2/CreateVariableExec.scala:33 | LeafV2CommandExec, ExpressionsEvaluator | **变量命令及会话接线待补。** **定义已翻译，run mock**；保留 ResolvedIdentifier、DefaultValueExpression、replace 三字段、非 child 标识符与空输出；配套 ExpressionsEvaluator 接口/无 SE 准备已补，运行依赖明确 mock。真实变量初始化/规范化/manager 创建及生产 COMMAND 未接，见[定义边界](#create-variable-definition)。；实际 BoundCatalogManager 拒绝变量管理，ExpressionsEvaluator 没有默认值的完整原生求值宿主。需要明确会话变量与脚本局部变量的持有者和评估接口。 OPERATOR-CreateVariableExec |
| 045 | 待讨论 | DropVariableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/command/v2/DropVariableExec.scala:32 | LeafV2CommandExec, DataTypeErrorsBase | **变量命令及会话接线待补。** **定义已翻译，run mock**；保留原始 String name 与 ifExists 两字段，实际 LeafV2CommandExec + 完整 DataTypeErrorsBase 接口；变量删除、缺失变量诊断与生产 COMMAND 未接，见[定义边界](#drop-variable-definition)。；生产变量管理尚未供给；删除还需沿真实 Session 的 case-sensitive 配置与同一名称规范化路径，并区分 IF EXISTS 与缺失变量错误。 OPERATOR-DropVariableExec |
| 046 | 待讨论 | SetVariableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/command/v2/SetVariableExec.scala:35 | V2CommandExec, UnaryLike | **变量命令及会话接线待补。** **定义已翻译，run mock**；保留 Seq[VariableReference] 和 query 两字段，实际 V2CommandExec + UnaryLike 组合，不替成 UnaryExecNode；所需 VariableReference 五字段已补。查询收集/行数约束/赋值及生产 COMMAND 未接，见[定义边界](#set-variable-definition)。；需要实际 Session 变量持有者和一次有界收集的结果交接，校验基数、列类型及更新顺序后才能写入。 OPERATOR-SetVariableExec |
| 047 | 待讨论 | WriteFilesExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/WriteFiles.scala:72 | WriteFilesExecBase | **写入／事务 provider 与策略待接。** **已有底座，算子主链未接**；现PG INSERT、限定copy-on-write DELETE/UPDATE、plan_table_output→Worker原生写出→独立metadata commit/回执已存在；不是产品没有写入。 实际写入输入默认走Spark查询翻译，显式DuckDB保留兼容；通过既有TableOutput与native表action交接，见[受管写入合同](../design/managed-tables.md#与前端计算的交接)。这不是WriteFilesExec本体的生产接线。 确认缺口：SparkPlan::do_execute_write默认拒绝；默认物理策略无V1/V2 writer/MergeRows消费者，COMMAND未接。对write source的普通SELECT规划成功不等于上述写入算子已翻译；CTAS还被PG utility_guard显式拒绝。 待核：按本节点具体mode、原operation、选中Attempt集合与源staged/row-level语义逐项接线；旧链写入及Task codec报告只保原适用范围。；WriteFilesExec 的具体 do_execute_write 已能封存实际 child 并使用原 writer runtime 生成 Task RDD；默认生产写入接线和实际 writer provider 尚未由此闭合。 OPERATOR-WriteFilesExec |
| 048 | 待讨论 | AddPartitionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AddPartitionExec.scala:31 | LeafV2CommandExec | **目录 provider 或命令接线待补。** 已写实际catalog委托控制流程、原子性门禁、条件缓存刷新及副作用前typed-empty结果。 真实catalog provider、默认策略、完整分区值错误文本及运行验收尚未完成。 **未编译/测试**；见[行为批次](#basic-pp-behavior-20261203)；已核先查存在性、再按单项／原子批量路径委托，成功时刷新；剩余为真实目录 provider 与生产策略。 OPERATOR-AddPartitionExec |
| 049 | 方案成型 | AlterNamespaceSetPropertiesExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AlterNamespaceSetPropertiesExec.scala:27 | LeafV2CommandExec | **节点已接，生产策略待接。** 已接既有 SupportsNamespaces provider：每个属性生成一个 SetProperty 描述，按原 namespace 提交；空 map 同样委托，异常传播。生产增量目录 provider 和默认策略仍待接。 新增断言未运行。见[执行边界](#alter-namespace-set-properties-definition)。 OPERATOR-AlterNamespaceSetPropertiesExec |
| 050 | 方案成型 | AlterTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/AlterTableExec.scala:29 | LeafV2CommandExec | **节点已接，生产策略待接。** 已接既有 TableCatalog：保留提交序列的顺序、重复项和空序列。非结构化 invalid_argument 适配为固定 Spark 的 _LEGACY_ERROR_TEMP_2045，本项目用 0A000 表示不支持的变更并保存原因；已有结构化异常直接传播。生产 provider 与默认策略仍待接。 新增断言未运行。见[执行边界](#alter-table-definition)。 OPERATOR-AlterTableExec |
| 051 | 方案成型 | BatchScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/BatchScanExec.scala:37 | DataSourceV2ScanExecBase | **源码已接，逐输入域验收。** 固定 BatchScan 描述、Scan.to_batch/输入分片缓存、DataSourceV2Strategy→NativeDataSourcePlanningRDD→EP/Worker 固定来源读已接通。 动态裁剪消费范围见 [AQE DPP](spark-aqe.md#dpp-与缓存-querystage-的生产消费者)。存储分区 Join 与报告排序的非空输入在 prepare 明确拒绝。 待核：完整 connector 家族及 columnar 执行尚未确认；现有 PG 文件读取不证明全部数据源兼容。；固定 NativeQueryTable 的读取带实际分片和位置布局证明；列式入口仍显式拒绝，不能把原生 Task 批次等同通用 connector reader。当前未发现同一固定路径需要再实现扫描。 OPERATOR-BatchScanExec |
| 052 | 方案成型 | CacheTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CacheTableExec.scala:78 | BaseCacheTableExec | **缓存运行宿主待接。** **源码LP/PP与命令编排已接，生产action host未供给**；保原AnalysisOnlyCommand分析边界、cache登记、storage选项及非LAZY count失败uncache；不认定PG命令入口可用。见[缓存生命周期](#sql-cache-lifecycle)。本包未编译/测试/新增测试/review。；已将宿主空结果校验提前到缓存登记与 eager count 之前；生产 count 和 cache manager 宿主仍待接。 OPERATOR-CacheTableExec |
| 053 | 方案成型 | CacheTableAsSelectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CacheTableExec.scala:88 | BaseCacheTableExec | **缓存运行宿主待接。** **源码LP/PP与命令编排已接，生产view/count host未供给**；保建临时view、缓存和失败时删view，以及实际临时函数依赖；不将现有结果保留当表缓存。见[缓存生命周期](#sql-cache-lifecycle)。本包未编译/测试/新增测试/review。；已将宿主空结果校验提前到临时视图创建之前；实际 view/count 宿主及取消后的资源边界仍待对接。 OPERATOR-CacheTableAsSelectExec |
| 054 | 方案成型 | UncacheTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CacheTableExec.scala:127 | LeafV2CommandExec | **缓存运行宿主待接。** **源码命令与manager交接已接，生产释放provider未供给**；保actual relation/cascade和原UncacheTable节点/ifExists分析，manager失效与runtime释放分别负责。见[缓存生命周期](#sql-cache-lifecycle)。本包未编译/测试/新增测试/review。；已将宿主空结果校验提前到 uncache 之前；实际缓存释放仍由 CacheManager 及其 provider 承担。 OPERATOR-UncacheTableExec |
| 055 | 范围外（流处理） | ContinuousScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ContinuousScanExec.scala:31 | DataSourceV2ScanExecBase | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-ContinuousScanExec |
| 056 | 待讨论 | CreateIndexExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CreateIndexExec.scala:35 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 SupportsIndex、indexName、indexType、ignoreIfExists、有序 columns/列属性对、properties 六字段；重复列保留，构造不覆盖 type 或转 map。实际创建、已有索引异常忽略和生产策略未接，见[定义边界](#create-index-definition)。；现有 SupportsIndex 已定义逐键属性和创建委托。业务目录尚无实际 provider，也未定义可识别的既有索引冲突类型；不能用 index_exists 预查替代源并发冲突合同。 OPERATOR-CreateIndexExec |
| 057 | 方案成型 | CreateNamespaceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CreateNamespaceExec.scala:34 | LeafV2CommandExec | **节点已接，已解析 LP 策略已接。** 存在性门禁、当前用户 owner、结构化并发冲突处理及原生空结果已接。新增断言未运行。[执行边界](#create-namespace-definition)。 V2 策略已接已解析命令，生产入口及 provider 待接；OPERATOR-CreateNamespaceExec |
| 058 | 方案成型 | CreateTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CreateTableExec.scala:32 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 catalog、identifier、Column 数组、connector Transform 序列、TableSpec、ignoreIfExists 六字段；按源构造时生成 tableProperties。catalog 调用、并发存在性处理及生产策略未接，既有 PG 创建底座独立，见[定义边界](#create-table-definition)。；实际接线阻塞是 PP 的受管 connector::Transform 与目录 create_table 所需原生 Transform 的交接；暂无保留字段语义和寿命的转换，不能丢弃分区变换来建表。 OPERATOR-CreateTableExec |
| 059 | 方案成型 | DeleteFromTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DeleteFromTableExec.scala:25 | LeafV2CommandExec | **节点已接，生产策略待接。** 已按当前谓词数组的顺序委托 delete_where，provider 成功后刷新缓存。空谓词列表仍由 provider 解释；含空槽的列表在删除前拒绝，以免歧义。生产策略和实际业务 provider 待接。 新增断言未运行。见[执行边界](#delete-from-table-definition)。 OPERATOR-DeleteFromTableExec |
| 060 | 待讨论 | DescribeColumnExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DescribeColumnExec.scala:30 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 output、目标 column Attribute、isExtended、Table 引用，目标列与结果列独立参与表达式映射；沿源 V2 自产属性合同不把目标列标为结果列。真实列描述/统计行及策略接入未实现，见[定义边界](#describe-column-definition)。；首个阻塞是按 output Schema 构造原生描述结果行的宿主接口；扩展统计还需映射实际 SupportsReportStatistics 的列统计。 OPERATOR-DescribeColumnExec |
| 061 | 方案成型 | DescribeNamespaceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DescribeNamespaceExec.scala:31 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 output、SupportsNamespaces、namespace、isExtended 四字段，output 按原列序/身份作为表达式参与重写。元信息读取、保留属性/extended 脱敏排序及行结果未实现，既有 metadata describe 底座仍独立，见[定义边界](#describe-namespace-definition)。；首个阻塞是原生描述结果行构造及属性脱敏策略；SupportsNamespaces 已提供读取接口。 OPERATOR-DescribeNamespaceExec |
| 062 | 方案成型 | DescribeTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DescribeTableExec.scala:34 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 output、Table 引用及 isExtended，沿现有 V2 命令基类持有 Session；输出槽、复制及自产属性合同已写入。既有 metadata-describe-v2 通路仍存在，不视为本节点的 extended/嵌套/统计行格式已执行；见[定义边界](#describe-table-definition)。；首个阻塞是原生描述结果行构造。已有 PG metadata-describe 路径的结果合同不作为本 V2 节点的行布局实现。 OPERATOR-DescribeTableExec |
| 063 | 待讨论 | DropIndexExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DropIndexExec.scala:30 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 SupportsIndex、indexName、ignoreIfNotExists 三字段及空输出；配套接口保留四个源方法和 PROP_TYPE，TableIndex 返回类型仅前向声明。业务索引删除、缺失索引异常处理和生产策略未接，见[定义边界](#drop-index-definition)。；仍需业务 SupportsIndex provider 以及可识别的缺失索引错误；不能用 index_exists 前置查询替代源 DROP 冲突合同。 OPERATOR-DropIndexExec |
| 064 | 方案成型 | DropNamespaceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DropNamespaceExec.scala:29 | LeafV2CommandExec | **节点已接，生产策略待接。** 运行时验证 SupportsNamespaces，按存在性委托 drop_namespace 并保留 cascade；缺失按 IF EXISTS 决定正常空结果或带目录名的结构化错误。Provider 的非空或其它失败直接传播。生产分派仍待接。 新增断言未运行。见[执行边界](#drop-namespace-definition)。 OPERATOR-DropNamespaceExec |
| 065 | 待讨论 | DropPartitionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DropPartitionExec.scala:29 | LeafV2CommandExec | **目录 provider 或命令接线待补。** 已写实际catalog委托控制流程、原子性门禁、条件缓存刷新及副作用前typed-empty结果。 真实catalog provider、默认策略、完整分区值错误文本及运行验收尚未完成。 **未编译/测试**；见[行为批次](#basic-pp-behavior-20261203)；已核实际目录委托：单个分区直接调用，多项要求原子 provider，已修改才刷新缓存；生产分派和真实目录能力仍待接。 OPERATOR-DropPartitionExec |
| 066 | 方案成型 | DropTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DropTableExec.scala:29 | LeafV2CommandExec | **节点已接，生产策略待接。** 已接表存在性检查、缓存失效、独立 drop/purge 分派及缺表错误。空成功结果由原节点缓存，实际 provider 和生产策略仍待接。 新增断言未运行。见[执行边界](#drop-table-definition)。 OPERATOR-DropTableExec |
| 067 | 方案成型 | ExplainOnlySparkPlan | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ExplainOnlySparkPlan.scala:27 | SparkPlan, LeafLike | **规划展示节点，按源拒绝执行。** **定义已翻译，按源不可执行**；保存 toExplain，output 为空，simpleString 委托原 LP；直接组合 SparkPlan/LeafLike，不改为 LeafExecNode。既有 PG EXPLAIN 路径不等于此占位已接入 V2 策略；具体 catalog 命令展示仍待承接，见[定义边界](#explain-only-definition)。；原节点只承载 EXPLAIN 的 LP，执行继续显式拒绝；V2 策略和展示入口仍待接。 OPERATOR-ExplainOnlySparkPlan |
| 068 | 待讨论 | MergeRowsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/MergeRowsExec.scala:38 | UnaryExecNode | **写入／事务 provider 与策略待接。** 已接原生 RDD 和 Task111 片段编译、恢复路径。按动作顺序选择 Keep、Discard、Split 并在需要时检查目标行重复匹配。生产 Iceberg 行级写入消费者及运行证据仍待补齐，见[定义边界](#merge-rows-definition)。 OPERATOR-MergeRowsExec |
| 069 | 范围外（流处理） | MicroBatchScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/MicroBatchScanExec.scala:31 | DataSourceV2ScanExecBase, StreamSourceAwareSparkPlan | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-MicroBatchScanExec |
| 070 | 方案成型 | RefreshTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/RefreshTableExec.scala:24 | LeafV2CommandExec | **节点已接，生产策略待接。** 命令执行先调用已绑定 catalog 的 invalidate_table，再调用缓存刷新闭包，成功后返回原生空结果。生产单表失效／recache provider 与策略接线仍待确认。 新增断言未运行。见[执行边界](#refresh-table-definition)。  已复核失效与回调顺序及成功结果缓存；缺的是实际目录失效和缓存 recache 宿主。 OPERATOR-RefreshTableExec |
| 071 | 待讨论 | RenamePartitionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/RenamePartitionExec.scala:28 | LeafV2CommandExec | **目录 provider 或命令接线待补。** 已写实际catalog委托控制流程、原子性门禁、条件缓存刷新及副作用前typed-empty结果。 真实catalog provider、默认策略、完整分区值错误文本及运行验收尚未完成。 **未编译/测试**；见[行为批次](#basic-pp-behavior-20261203)； 已复核 provider 返回 true 才刷新，false 保留正常空结果；实际分区 provider 和生产分派仍是阻塞。 OPERATOR-RenamePartitionExec |
| 072 | 方案成型 | RenameTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/RenameTableExec.scala:32 | LeafV2CommandExec | **节点已接，生产策略待接。** 已接旧缓存失效、目标 namespace 补齐、目录重命名以及按原 StorageLevel 选择性重新加载和登记缓存；失败直接传播。实际生产 provider 与分派仍待接。 新增断言未运行。见[执行边界](#rename-table-definition)。 OPERATOR-RenameTableExec |
| 073 | 待讨论 | ReplaceTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ReplaceTableExec.scala:32 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留七字段、构造时 tableProperties、三参数 invalidateCache；直接 LeafV2，未继承 CreateTableExec。真实存在性判断、失效/drop/create 及生产策略未接，见[定义边界](#replace-table-definition)。； 与 058 共享受管分区变换到 TableCatalog 原生分区描述的接缝；必须先解决创建输入交接，避免旧表已删除后才发现新表描述无法提交。 OPERATOR-ReplaceTableExec |
| 074 | 待讨论 | AtomicReplaceTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ReplaceTableExec.scala:58 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留七字段、StagingTableCatalog 类型、eager tableProperties/commitMetrics，独立于普通 ReplaceTable；所需 staging 接口及全部重载已补，非空指标工厂仍明确 mock。stage/commit/abort 和原子发布未接，见[定义边界](#atomic-replace-table-definition)。； StagingTableCatalog 已有 stage_replace 和 stage_create_or_replace；仍需既有事务 owner 给出 staged commit 成功、失败或未知结果与 abort 的交接，不能把所有异常都当作可回滚。 OPERATOR-AtomicReplaceTableExec |
| 075 | 方案成型 | SetCatalogAndNamespaceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/SetCatalogAndNamespaceExec.scala:27 | LeafV2CommandExec | **节点已接，生产策略待接。** 命令依次委托现有 CatalogManager 设置 catalog 和 namespace，保留 None 与 Some(empty) 的差异；默认生产选择仍待接。 新增断言未运行。见[执行边界](#set-catalog-and-namespace-definition)。  现有 CatalogManager setter 与选项顺序已接；当前生产 BoundCatalogManager 明确拒绝会话 catalog／namespace 修改。 OPERATOR-SetCatalogAndNamespaceExec |
| 076 | 待讨论 | ShowColumnsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowColumnsExec.scala:28 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **两字段定义已翻译，run mock**；真实 V2CommandExec + LeafExecNode 单根组合，保留独立 output/ResolvedTable、复制/表达式和默认合同；所需四字段 ResolvedTable 及 create schema factory mock 见[定义边界](#show-columns-definition)。尚无命令结果或生产策略接线； 源列顺序可从 ResolvedTable 取得；需要输出 Schema 对齐的单列原生结果构造后才能交付。 OPERATOR-ShowColumnsExec |
| 077 | 待讨论 | ShowCreateTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowCreateTableExec.scala:36 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **两字段定义与十个 private helper 签名已翻译，run/helper mock**；独立 V2CommandExec + LeafExecNode，复用真实 ResolvedTable，保留复制、表达式及默认合同，见[定义边界](#show-create-table-definition)。尚未生成业务表 DDL 或安装生产命令； 除最终结果构造，仍需列注解、分区变换、表属性及 SerDe 的完整 DDL 格式化合同。 OPERATOR-ShowCreateTableExec |
| 078 | 待讨论 | ShowFunctionsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowFunctionsExec.scala:34 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **六字段定义与 private applyPattern 签名已翻译，run/helper mock**；真实 V2CommandExec + LeafExecNode，保留 FunctionCatalog、namespace、两个 scope 与可选 pattern，见[定义边界](#show-functions-definition)。函数列举、过滤及生产命令尚未接线； 仍缺 Spark pattern 的等价过滤器和 Session 内置／用户函数的合并枚举；不能用简单前缀或只枚举永久函数替换。 OPERATOR-ShowFunctionsExec |
| 079 | 方案成型 | ShowNamespacesExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowNamespacesExec.scala:32 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **四字段定义已翻译，run mock**；真实 V2CommandExec + LeafExecNode，保留 SupportsNamespaces、原 namespace 和 Option pattern，见[定义边界](#show-namespaces-definition)。既有 metadata namespace RPC/CLI 能力独立，未接本节点的列表/legacy/过滤结果或生产策略； SupportsNamespaces 已提供分层枚举；待接 pattern 和按 SQL 结果合同保留多段 namespace 的输出。 OPERATOR-ShowNamespacesExec |
| 080 | 待讨论 | ShowPartitionsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowPartitionsExec.scala:33 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；分区管理provider、原生命令结果构造及分区显示格式化未安装，run明确拒绝；未执行表操作。见[本批边界](#batch-pp-definitions-20261203)； 实际分区标识可通过 provider 获得；缺类型感知的分区值转义／路径表示及原生结果交接。 OPERATOR-ShowPartitionsExec |
| 081 | 待讨论 | ShowTablePropertiesExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablePropertiesExec.scala:27 | LeafV2CommandExec | **目录 provider 或命令接线待补。** **定义已翻译，run mock**；保留 output、实际 catalogTable、独立 tableName、Option propertyKey，None 与空键不同；输出、复制/表达式映射、相等/hash 保持四参数边界。属性读取、脱敏、保留键过滤、排序及结果行未实现，见[定义边界](#show-table-properties-definition)。； 表属性读取已具备；待接隐藏属性规则、指定键缺失行和对应原生结果列布局。 OPERATOR-ShowTablePropertiesExec |
| 082 | 方案成型 | ShowTablesExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablesExec.scala:32 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **四字段定义与 private isTempView 签名已翻译，run/helper mock**；真实 V2CommandExec + LeafExecNode，保留 TableCatalog/namespace/pattern，见[定义边界](#show-tables-definition)。既有 ListTables RPC/CLI 独立，未接本节点结果/临时标记或生产策略； 目录表列表接口已存在；仍需 Session 临时视图归属、pattern 及含 isTemporary 的原生输出。 OPERATOR-ShowTablesExec |
| 083 | 待讨论 | ShowTablesExtendedExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablesExtendedExec.scala:39 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **四字段定义与 private getTableDetails 签名已翻译，run/helper mock**；独立 V2CommandExec + LeafExecNode，pattern 为必填 String，见[定义边界](#show-tables-extended-definition)。持久表详情/追加临时视图与格式化未接；同文件 ShowTablePartitionExec 仍独立未实现； 需要同一快照下的表详情与临时视图识别，以及预计的四列原生描述结果。 OPERATOR-ShowTablesExtendedExec |
| 084 | 待讨论 | ShowTablePartitionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablesExtendedExec.scala:130 | V2CommandExec, LeafExecNode | **目录 provider 或命令接线待补。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；分区管理provider、原生命令结果构造及分区显示格式化未安装，run明确拒绝；未执行表操作。见[本批边界](#batch-pp-definitions-20261203)； 待确定 ResolvedPartitionSpec 到实际目录分区详情的读取、格式化和结果所有权。 OPERATOR-ShowTablePartitionExec |
| 085 | 待讨论 | TruncatePartitionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/TruncatePartitionExec.scala:29 | LeafV2CommandExec | **目录 provider 或命令接线待补。** 已写实际catalog委托控制流程、原子性门禁、条件缓存刷新及副作用前typed-empty结果。 真实catalog provider、默认策略、完整分区值错误文本及运行验收尚未完成。 **未编译/测试**；见[行为批次](#basic-pp-behavior-20261203)； 完整分区直接 truncate，部分分区仅原子 provider；已复核 false 不刷新。剩余真实 provider 与分派。 OPERATOR-TruncatePartitionExec |
| 086 | 方案成型 | TruncateTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/TruncateTableExec.scala:27 | LeafV2CommandExec | **节点已接，生产策略待接。** 命令调用已绑定 TruncatableTable，只在 provider 返回 true 时刷新缓存，正常返回原生空结果。生产原子清空能力和策略仍待接。 新增断言未运行。见[执行边界](#truncate-table-definition)。  已复核正／负布尔分支和只刷新成功变更的原合同；生产原子清空能力仍由实际表 provider 决定。 OPERATOR-TruncateTableExec |
| 087 | 待讨论 | AppendDataExecV1 | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V1FallbackWriters.scala:35 | V1FallbackWriters, SupportsV1Write | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留 SupportsWrite table、LogicalPlan plan、refreshCache、V1Write 四字段及 sealed V1FallbackWriters 实际组合；eager 自定义指标接口保留，非空指标工厂明确 mock。实际写入、刷新和 finally 回报未接，见[定义边界](#append-data-v1-definition)。 本轮源码核对：V1Write 已声明 to_insertable_relation，但 InsertableRelation 只有前置声明；追加缺实际 relation 与 query 消费宿主，SupportsV1Write 默认拒绝。；OPERATOR-AppendDataExecV1 |
| 088 | 待讨论 | OverwriteByExpressionExecV1 | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V1FallbackWriters.scala:52 | V1FallbackWriters, SupportsV1Write | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留 table、plan、refreshCache、write 四字段及独立 Overwrite 类型，不新增 filter/overwrite 字段；复用 sealed V1FallbackWriters 的 eager 指标与明确 mock，见[定义边界](#overwrite-by-expression-v1-definition)。实际覆盖/刷新/finally 指标与生产入口未接。 本轮源码核对：与追加共用 V1FallbackWriters，覆盖由传入的 V1Write 决定；缺可消费查询的 relation 和实际覆盖 provider，不能用普通 append 代替。；OPERATOR-OverwriteByExpressionExecV1 |
| 089 | 待讨论 | CreateTableAsSelectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:67 | V2CreateTableAsSelectBaseExec | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留七字段，query 是 LogicalPlan 字段而非物理 child，writeOptions 与 TableSpec options 独立；完整父类两个 protected helper 签名保留且明确 mock，见[定义边界](#create-table-as-select-definition)。建表/写入/失败删除和生产入口未接。 本轮源码核对：get_v2_columns 与 write_to_table 均为占位；缺查询 schema 转列与建表后 V2 写入入口，当前无法覆盖写失败后的新表清理。；OPERATOR-CreateTableAsSelectExec |
| 090 | 待讨论 | AtomicCreateTableAsSelectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:102 | V2CreateTableAsSelectBaseExec | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留七字段与实际 StagingTableCatalog，query 是 LP 非物理 child，properties/commitMetrics eager，独立于普通 CTAS；父 helper 与非空 custom 工厂继续 mock。stageCreate/写入/commit/abort 未接，见[定义边界](#atomic-create-table-as-select-definition)。 本轮源码核对：有 StagingTableCatalog 接口；缺 staged table 的实际 writer 与发布实现，必须先能写入暂存目标并由同一 provider 处理 commit/abort。；OPERATOR-AtomicCreateTableAsSelectExec |
| 091 | 待讨论 | ReplaceTableAsSelectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:141 | V2CreateTableAsSelectBaseExec | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留八字段及三参数 invalidateCache，query 是 LP 非物理 child，properties eager，orCreate 与 CTAS ifNotExists 不混用；普通替换/drop-create-write 及清理未执行，见[定义边界](#replace-table-as-select-definition)。 本轮源码核对：缺 V2 schema/分区转换与写入链；不能在后续 create/write 仍然不可用时启用前置 drop。；OPERATOR-ReplaceTableAsSelectExec |
| 092 | 待讨论 | AtomicReplaceTableAsSelectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:190 | V2CreateTableAsSelectBaseExec | **写入／事务 provider 与策略待接。** **定义已翻译，run mock**；保留八字段、实际 StagingTableCatalog、原三参数 invalidateCache 和 eager properties/commitMetrics；query 保持 LP 非物理 child。stage/写入/commit/abort 未接，父 helper 与非空指标工厂仍 mock，见[定义边界](#atomic-replace-table-as-select-definition)。 本轮源码核对：缺 staged replace/create 后写入、发布及失败处置的实际 provider；普通替换不能承担该节点的暂存与原子发布。；OPERATOR-AtomicReplaceTableAsSelectExec |
| 093 | 待讨论 | AppendDataExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:237 | V2ExistingTableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：run 已执行 to_batch→write_with_v2、finally 指标回报、成功后刷新；缺 BatchWrite Task/提交消费者与生产 post_driver_metrics。；OPERATOR-AppendDataExec |
| 094 | 待讨论 | OverwriteByExpressionExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:255 | V2ExistingTableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：复用 V2 写入命令顺序；缺由覆盖 Write 生成的 BatchWrite 的生产消费者及 driver 指标发布，普通追加不能替代覆盖。；OPERATOR-OverwriteByExpressionExec |
| 095 | 待讨论 | OverwritePartitionsDynamicExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:272 | V2ExistingTableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：复用 V2 写入命令顺序；缺动态分区覆盖 Write 的生产消费者及 driver 指标发布，分区替换边界仍由 provider 承担。；OPERATOR-OverwritePartitionsDynamicExec |
| 096 | 待讨论 | ReplaceDataExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:283 | V2ExistingTableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：writing_task 已按 metadata projection 选择 DataAndMetadataWritingSparkTask 或 DataWritingSparkTask；缺 BatchWrite 路径及 Worker 对所选 writing task 的执行。；OPERATOR-ReplaceDataExec |
| 097 | 待讨论 | WriteDeltaExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:308 | V2ExistingTableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：writing_task 已缓存带 projections 的 delta task；缺 Worker 对 delta operation/projected row 的消费及 BatchWrite commit/abort。；OPERATOR-WriteDeltaExec |
| 098 | 待讨论 | WriteToDataSourceV2Exec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:329 | V2TableWriteExec | **写入／事务 provider 与策略待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；既有writeWithV2/driver metrics及新row-level writing任务执行仍未安装；本批不新增Task/wire/提交权威。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：run 已尝试 write_with_v2(batch_write())，成功后刷新；当前直接落入父类默认拒绝，缺既有 BatchWrite 到 writer factory、选中 attempt 回执与 commit/abort 的生产绑定。；OPERATOR-WriteToDataSourceV2Exec |
| 099 | 待讨论 | DebugExec | sql/core/src/main/scala/org/apache/spark/sql/execution/debug/package.scala:232 | UnaryExecNode, CodegenSupport | **调试消费与统计合同待接。** **单 child 定义/派生指标状态及接口已翻译**；行执行与 dumpStats 明确 mock，codegen 输入/生成/消费、列式/广播保源委托；未安装 debug 用户入口或 evaluator，见[定义边界](#debug-exec-definition)。 本轮源码核对：列式和广播已委托 child；行执行和 dump_stats 明确拒绝，缺采集行数和每列运行时类型并由调试入口汇总的执行宿主。；OPERATOR-DebugExec |
| 100 | 方案成型 | BroadcastExchangeExec | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala:125 | BroadcastExchangeLike | PP 委托 native backend 生成同查询的 build 声明；原 DAG 选中输出后由 NativeJobExecution 收集元数据，DuckDB 在 Worker 消费。现有失败通知用例原先未启用日志尾部缓存，已修正夹具，关闭后的通知次数仍待运行确认。超时、容量及 null-aware Join 准入待独立核验。；OPERATOR-BroadcastExchangeExec |
| 101 | 方案成型 | ReusedExchangeExec | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala:48 | LeafExecNode | 复用规则生成包装，包装重写输出属性并委托同一 Exchange 的普通、列式和广播入口。真实多消费者共享同一 Task 输出、失败取消及保留期限仍需匹配制品验证。；OPERATOR-ReusedExchangeExec |
| 102 | 方案成型 | ShuffleExchangeExec | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala:188 | ShuffleExchangeLike | native backend 支持 Single、合资格 Hash，以及安装采样绑定并校验原 Exchange 与实际 parent 的 Range；AQE 有 CoalescedPartitionSpec 读取链。无键 RoundRobin 的限定准入与 Hash 单桶边界见[编译合同](../design/planning/compilation.md#pp-输入合同与-stage-读取方式)。任意键、其他分区规格及重试/FetchFailed/取消组合尚未验收。OPERATOR-ShuffleExchangeExec |
| 103 | 方案成型 | BroadcastHashJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala:40 | HashJoin | JoinSelection 已接 hashed broadcast；RDD 校验 mode 与 null-aware 标志一致，Task 编译能传递该标志，DuckDB 使用 MARK 路径。当前 Catalyst read 已准入普通 Semi/Anti；普通、null-aware、空 build 与关闭通知仍需分别验收。；OPERATOR-BroadcastHashJoinExec |
| 104 | 方案成型 | BroadcastNestedLoopJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala:34 | JoinCodegenSupport | JoinSelection 已接 identity broadcast；RDD 校验完整 build 与 streamed 侧，DuckDB 编译完整 ON。Inner/Cross 双 build、LeftOuter/Semi/Anti BuildRight 和 RightOuter BuildLeft 有源码路径。FullOuter 仍超出该 RDD 的准入，需要跨 streamed 分区汇总 build 侧未匹配行的执行职责。；OPERATOR-BroadcastNestedLoopJoinExec |
| 105 | 方案成型 | CartesianProductExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala:60 | BaseJoinExec | JoinSelection 生成双输入 PP；RDD graph 按左右分区对构造 Task，DuckDB 编译完整 ON 或无条件 CROSS。历史本地断言覆盖 NULL、重复和空输入；实际 M×N Worker 行袋与失败恢复仍待验收。；OPERATOR-CartesianProductExec |
| 106 | 方案成型 | ShuffledHashJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala:38 | HashJoin, ShuffledJoin | Task 仍校验同一 Hash 家族、精确键出现位置与相同 reducer 区间；当前 Catalyst read 已准入普通 Semi/Anti。历史精确键断言失败仍待针对当前制品定位；本轮保留身份校验。FullOuter 两种 build 和 Semi/Anti 需要对应验收。；OPERATOR-ShuffledHashJoinExec |
| 107 | 方案成型 | SortMergeJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala:39 | ShuffledJoin | 当前生产 orderable_keys 已检查可路由键并调用 DuckDB 排序绑定。Task 接受普通 Inner/Cross、Left/Right/Full Outer、Semi/Anti；Right/Full 已有对应 Task 格式断言源码。局部算法由 DuckDB 选择并保留 PP 输出顺序合同。Skew 仍明确拒绝；旧网络和协议失败需用当前制品复核。；OPERATOR-SortMergeJoinExec |
| 108 | 方案成型 | CollectLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:48 | LimitExec | SpecialLimits 从 ReturnAnswer 选型；多分区有界输入先裁候选再 Single 汇聚，offset-only 跳过候选，最终 DuckDB LogicalLimit 才应用 offset。空域可直接生成空 RDD；跨 Worker 恢复仍待验收。；OPERATOR-CollectLimitExec |
| 109 | 方案成型 | CollectTailExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:121 | LimitExec | ReturnAnswer Tail 已由 SpecialLimits 选型；单分区直接进入 Final，多分区走局部取尾和 Single 汇聚。Task 明确要求输入顺序并保留存储行布局；跨 Worker 的输入顺序与失败恢复仍待验收。；OPERATOR-CollectTailExec |
| 110 | 方案成型 | LocalLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:244 | BaseLimitExec | BasicOperators 保留 LocalLimit；Task 用窄依赖保持父分区，DuckDB LogicalLimit 对每个分区应用界限。OneRow、零列与指标边界的新增组合待实际验收。；OPERATOR-LocalLimitExec |
| 111 | 方案成型 | GlobalLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:253 | BaseLimitExec | LP 的 GlobalLimit/Offset 已有策略；PP 声明 AllTuples，Task 校验真实单分区，DuckDB 使用上界减偏移或 offset-only 无上界切片。新增边界未运行验收。；OPERATOR-GlobalLimitExec |
| 112 | 方案成型 | TakeOrderedAndProjectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:310 | OrderPreservingUnaryExecNode | SpecialLimits 在全局 Sort 和阈值条件下选型；Task 绑定原输入的直接属性排序键，DuckDB 用 TopN 或空排序切片，投影仅在 Final。复杂排序键仍不满足 Task 绑定；恢复和组合范围待验收。；OPERATOR-TakeOrderedAndProjectExec |
| 113 | 待讨论 | DeserializeToObjectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:72 | UnaryExecNode, ObjectProducerExec, CodegenSupport | BasicOperators 已保留 deserializer、输出对象属性和 child；do_execute 调用 typed backend，缺生产对象反序列化执行者和对象输入生命周期。；OPERATOR-DeserializeToObjectExec |
| 114 | 待讨论 | SerializeFromObjectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:108 | ObjectConsumerExec, CodegenSupport | BasicOperators 已按固定 Spark 4.0.1 SparkStrategies.scala 的 SerializeFromObject 分支原样传递 serializer 与待规划 child。PP 的 do_execute 和 do_consume 仍明确拒绝；对象执行 provider 与 Worker 接线待定义。；OPERATOR-SerializeFromObjectExec |
| 115 | 待讨论 | MapPartitionsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:186 | ObjectConsumerExec, ObjectProducerExec | **对象输入、宿主或跨语言执行待接。** **定义已翻译，执行 mock**；保留 Iterator[Any]→Iterator[Any] 函数、outputObjAttr、child 三字段及 consumer/producer 组合；单对象输入/输出、全孩子引用、分区透传与空排序沿源。迭代器仅名义类型，LP/策略、对象/R/Worker 执行未接，见[定义边界](#map-partitions-definition)。 本轮源码核对：LP 持 IteratorMappingFunctionDescription，PP 需要 ObjectIteratorFunction1。缺保持函数身份和逐分区对象迭代生命周期的执行绑定；AnyIterator 目前只有名义接口。；OPERATOR-MapPartitionsExec |
| 116 | 待讨论 | MapPartitionsInRWithArrowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:213 | UnaryExecNode | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际对象函数及R/Arrow分组执行provider未安装，do_execute明确拒绝；未创建解释器、进程或行编解码。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：BasicOperators 已传递函数、包名、广播变量、输入 schema、输出和 child。PP 执行明确拒绝，尚缺实际 R 批执行 provider 和 Arrow batch 生命周期。；OPERATOR-MapPartitionsInRWithArrowExec |
| 117 | 待讨论 | MapElementsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:273 | ObjectConsumerExec, ObjectProducerExec, CodegenSupport | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。默认Planner对应选择仍未安装；实际对象函数及R/Arrow分组执行provider未安装，do_execute明确拒绝；未创建解释器、进程或行编解码。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：LP 持 ElementMappingFunctionDescription，PP 目前只接受 AnyFunction1。固定源策略直接保留函数，支持 Java MapFunction 与 Scala Function1；当前两端缺共同函数身份及执行绑定，do_consume 和 do_execute 均为占位。；OPERATOR-MapElementsExec |
| 118 | 待讨论 | AppendColumnsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:324 | UnaryExecNode | **对象输入、宿主或跨语言执行待接。** **定义已翻译，执行 mock**；保留 Any=>Any 函数、deserializer、NamedExpression serializer 序列、child 四字段；output 保留孩子后追加序列，透传分区且不声明输出排序。LP native callable 适配、生产策略和 Worker 执行未接，见[定义边界](#append-columns-definition)。 本轮源码核对：LP 持 NativeFunctionDefinition，PP 需要 AnyFunction1。缺把输入反序列化绑定到实际函数并将新增列按 serializer 投影的生产执行链。；OPERATOR-AppendColumnsExec |
| 119 | 待讨论 | AppendColumnsWithObjectExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:357 | ObjectConsumerExec | **对象输入、宿主或跨语言执行待接。** **定义已翻译，执行 mock**；保留 func、inputSerializer、newColumnsSerializer、child 四字段；直接 ObjectConsumer，构造检查孩子恰有一列，引用按孩子全输出；output 仅拼接两组 serializer，分区透传而排序默认空。LP/策略与对象执行未接，见[定义边界](#append-columns-with-object-definition)。 本轮源码核对：LP 持 NativeFunctionDefinition，PP 需要 AnyFunction1；固定源保留输入和新增列两组 serializer。缺对同一对象输入求值、分开绑定两组输出以及 Worker 执行。；OPERATOR-AppendColumnsWithObjectExec |
| 120 | 待讨论 | MapGroupsExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:394 | UnaryExecNode, ObjectProducerExec | **对象输入、宿主或跨语言执行待接。** **定义已翻译，执行 mock**；保留八字段、键排序前缀、ClusteredDistribution 和 child 分区透传；companion 的批状态回调保留 timeout/watermark 快照，状态创建明确 mock。见[定义边界](#map-groups-definition)，生产策略/对象执行未接。 本轮源码核对：LP 持 GroupMappingFunctionDescription，PP 需要 MapGroupsFunction2。PP 已声明分组分布和键排序；缺按分组键打开受管迭代器并调用实际回调的执行绑定。；OPERATOR-MapGroupsExec |
| 121 | 待讨论 | FlatMapGroupsInRExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:461 | UnaryExecNode, ObjectProducerExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际对象函数及R/Arrow分组执行provider未安装，do_execute明确拒绝；未创建解释器、进程或行编解码。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：BasicOperators 已传递键和值的反序列化、分组和数据列，以及 R 函数描述。缺按组调用实际 R provider 并以声明的对象输出交付下一算子。；OPERATOR-FlatMapGroupsInRExec |
| 122 | 待讨论 | FlatMapGroupsInRWithArrowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:533 | UnaryExecNode | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际对象函数及R/Arrow分组执行provider未安装，do_execute明确拒绝；未创建解释器、进程或行编解码。见[本批边界](#batch-pp-definitions-20261203) 本轮源码核对：BasicOperators 已传递分组属性、键反序列化、R 函数和输出 schema。缺 R provider 消费分组 Arrow 批并校验输出及资源生命周期。；OPERATOR-FlatMapGroupsInRWithArrowExec |
| 123 | 待讨论 | CoGroupExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:617 | BinaryExecNode, ObjectProducerExec | **对象输入、宿主或跨语言执行待接。** **定义已翻译，执行 mock**；保留十三字段、binary/producer 组合和独立左右分组/数据/排序序列；两侧 ClusteredDistribution 与分组键 ASC 前缀排序沿源，输出分区默认 Unknown。回调/集合域仅声明名义类型，LP/策略/对象与 Worker 执行未接，见[定义边界](#co-group-definition)。 本轮源码核对：LP 持 CoGroupMappingFunctionDescription，PP 需要 CoGroupFunction3。物理节点已经声明两侧分布和排序；缺对齐两侧键域并向实际回调提供两组对象迭代器的执行者。；OPERATOR-CoGroupExec |
| 124 | 待讨论 | AggregateInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/AggregateInPandasExec.scala:45 | UnaryExecNode, PythonSQLMetrics | Aggregation 已对纯 PythonUDAF 分支保留分组、聚合、输出和 child，混合 SQL/Python 聚合明确拒绝。实际 grouped aggregate provider 尚未接入。；OPERATOR-AggregateInPandasExec |
| 125 | 待讨论 | ArrowEvalPythonExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/ArrowEvalPythonExec.scala:64 | EvalPythonExec, PythonSQLMetrics | **源码已接，逐输入域验收。** **源码策略与限定原生计算已接线，未运行验收**；物理身份保留 Eval，qualified NativeScalarFunction 经原 narrow RDD→Task 内参数/函数链/输出投影；Named 参数和非实际 eager native binding 仍拒绝。未编译/测试/review，PG 生产函数映射未验收。详见[原 owner](#native-scalar-eval)。 本轮源码核对：PythonEvals 保留 eval type；合资格 NativeScalarFunction 通过 narrow 投影交给 DuckDB，普通 Python Arrow callable 缺 provider。；OPERATOR-ArrowEvalPythonExec |
| 126 | 待讨论 | ArrowEvalPythonUDTFExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/ArrowEvalPythonUDTFExec.scala:42 | EvalPythonUDTFExec, PythonSQLMetrics | **对象输入、宿主或跨语言执行待接。** **源码物理节点与策略已接入，原生计算未接**；PythonEvals 按固定源映射逻辑节点，保字段、输出身份、复制与 execute→typed RDD 边界；函数链/具名参数/偏移元数据已翻译。实际 NativeSparkPlanRDDBackend 尚未提供 Eval Task lowering，缺 provider 明确失败，未编译/测试/review；不计运行验收。详见[原 owner](#python-evals)。 本轮源码核对：PythonEvals 保留 eval type 与 child 输出选择；缺 Arrow UDTF provider、逐输入输出关联和终结。；OPERATOR-ArrowEvalPythonUDTFExec |
| 127 | 待讨论 | AttachDistributedSequenceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/AttachDistributedSequenceExec.scala:36 | UnaryExecNode | BasicOperators 已接序号属性与 child；缺按分区计数并分配全局连续偏移的执行能力。；OPERATOR-AttachDistributedSequenceExec |
| 128 | 待讨论 | BatchEvalPythonExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/BatchEvalPythonExec.scala:37 | EvalPythonExec, PythonSQLMetrics | **源码已接，逐输入域验收。** **源码策略与限定原生计算已接线，未运行验收**；物理身份保留 Eval，qualified NativeScalarFunction 经原 narrow RDD→Task 内参数/函数链/输出投影；Named 参数和非实际 eager native binding 仍拒绝。未编译/测试/review，PG 生产函数映射未验收。详见[原 owner](#native-scalar-eval)。 本轮源码核对：PythonEvals 已选型；合资格 NativeScalarFunction 通过 narrow 投影交给 DuckDB，普通 Python 批回调缺 provider。；OPERATOR-BatchEvalPythonExec |
| 129 | 待讨论 | BatchEvalPythonUDTFExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/BatchEvalPythonUDTFExec.scala:46 | EvalPythonUDTFExec, PythonSQLMetrics | **对象输入、宿主或跨语言执行待接。** **源码物理节点与策略已接入，原生计算未接**；PythonEvals 按固定源映射逻辑节点，保字段、输出身份、复制与 execute→typed RDD 边界；函数链/具名参数/偏移元数据已翻译。实际 NativeSparkPlanRDDBackend 尚未提供 Eval Task lowering，缺 provider 明确失败，未编译/测试/review；不计运行验收。详见[原 owner](#python-evals)。 本轮源码核对：PythonEvals 保留 UDTF、child 列和结果属性；缺批 UDTF provider、逐输入输出关联和终结。；OPERATOR-BatchEvalPythonUDTFExec |
| 130 | 待讨论 | FlatMapCoGroupsInArrowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapCoGroupsInArrowExec.scala:44 | FlatMapCoGroupsInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：BasicOperators 保留两侧分组属性；缺共同键域合并与两侧 Arrow 批的 evaluator。；OPERATOR-FlatMapCoGroupsInArrowExec |
| 131 | 待讨论 | FlatMapCoGroupsInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapCoGroupsInPandasExec.scala:44 | FlatMapCoGroupsInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：BasicOperators 保留两侧有序分组；缺按联合键域配对和运行 Pandas 回调的 evaluator。；OPERATOR-FlatMapCoGroupsInPandasExec |
| 132 | 待讨论 | FlatMapGroupsInArrowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapGroupsInArrowExec.scala:44 | FlatMapGroupsInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：PP 已声明分组分布、排序和 Arrow STRUCT 包装；缺实际分组 evaluator。；OPERATOR-FlatMapGroupsInArrowExec |
| 133 | 待讨论 | FlatMapGroupsInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapGroupsInPandasExec.scala:42 | FlatMapGroupsInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：PP 已声明分组分布和排序；缺消费分组并按声明 schema 返回的 Pandas evaluator。；OPERATOR-FlatMapGroupsInPandasExec |
| 134 | 待讨论 | MapInArrowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/MapInArrowExec.scala:29 | MapInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：BasicOperators 保留 barrier 和资源 profile；缺 Arrow 分区批执行与 barrier/profile 运行约束。；OPERATOR-MapInArrowExec |
| 135 | 待讨论 | MapInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/MapInPandasExec.scala:29 | MapInBatchExec | **对象输入、宿主或跨语言执行待接。** **定义与必要依赖已补，执行未闭合；未编译/测试**；固定源字段、实际父类/角色、children/expressions/output、复制/相等/hash及诊断已写入。BasicOperators已接对应LP→PP选择；实际grouped/cogrouped/map batch evaluator、runner配置及作业制品承接未安装；barrier/profile仅保留元描述，执行明确拒绝。见[本批边界](#batch-pp-definitions-20261203)； 本轮源码核对：BasicOperators 保留 barrier 和资源 profile；缺 Pandas 批执行与 barrier/profile 运行约束。；OPERATOR-MapInPandasExec |
| 136 | 待讨论 | WindowInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/WindowInPandasExec.scala:72 | WindowExecBase, PythonSQLMetrics | Window 策略已按 Python 类型选型；缺 Python 窗口帧 evaluator 与 Worker 接线。；OPERATOR-WindowInPandasExec |
| 137 | 范围外（流处理） | FlatMapGroupsInPandasWithStateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/streaming/FlatMapGroupsInPandasWithStateExec.scala:57 | UnaryExecNode, FlatMapGroupsWithStateExecBase | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-FlatMapGroupsInPandasWithStateExec |
| 138 | 范围外（流处理） | TransformWithStateInPandasExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/streaming/TransformWithStateInPandasExec.scala:67 | BinaryExecNode, StateStoreWriter, WatermarkSupport, TransformWithStateMetadataUtils | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-TransformWithStateInPandasExec |
| 139 | 范围外（流处理） | EventTimeWatermarkExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/EventTimeWatermarkExec.scala:94 | UnaryExecNode | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-EventTimeWatermarkExec |
| 140 | 范围外（流处理） | UpdateEventTimeColumnExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/EventTimeWatermarkExec.scala:135 | UnaryExecNode | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-UpdateEventTimeColumnExec |
| 141 | 范围外（流处理） | FlatMapGroupsWithStateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/FlatMapGroupsWithStateExec.scala:403 | FlatMapGroupsWithStateExecBase, BinaryExecNode, ObjectProducerExec | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-FlatMapGroupsWithStateExec |
| 142 | 范围外（流处理） | StreamingRelationExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/StreamingRelation.scala:112 | LeafExecNode | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingRelationExec |
| 143 | 范围外（流处理） | StreamingSymmetricHashJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/StreamingSymmetricHashJoinExec.scala:132 | BinaryExecNode, StateStoreWriter | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingSymmetricHashJoinExec |
| 144 | 范围外（流处理） | TransformWithStateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/TransformWithStateExec.scala:57 | BinaryExecNode, StateStoreWriter, WatermarkSupport, ObjectProducerExec, TransformWithStateMetadataUtils | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-TransformWithStateExec |
| 145 | 范围外（流处理） | WriteToContinuousDataSourceExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/continuous/WriteToContinuousDataSourceExec.scala:34 | UnaryExecNode, Logging | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-WriteToContinuousDataSourceExec |
| 146 | 范围外（流处理） | StateStoreRestoreExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:603 | UnaryExecNode, StateStoreReader | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StateStoreRestoreExec |
| 147 | 范围外（流处理） | StateStoreSaveExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:671 | UnaryExecNode, StateStoreWriter, WatermarkSupport | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StateStoreSaveExec |
| 148 | 范围外（流处理） | SessionWindowStateStoreRestoreExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:877 | UnaryExecNode, StateStoreReader, WatermarkSupport | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-SessionWindowStateStoreRestoreExec |
| 149 | 范围外（流处理） | SessionWindowStateStoreSaveExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:974 | UnaryExecNode, StateStoreWriter, WatermarkSupport | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-SessionWindowStateStoreSaveExec |
| 150 | 范围外（流处理） | StreamingDeduplicateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:1278 | BaseStreamingDeduplicateExec | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingDeduplicateExec |
| 151 | 范围外（流处理） | StreamingDeduplicateWithinWatermarkExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:1329 | BaseStreamingDeduplicateExec | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingDeduplicateWithinWatermarkExec |
| 152 | 范围外（流处理） | StreamingGlobalLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/streamingLimits.scala:40 | UnaryExecNode, StateStoreWriter | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingGlobalLimitExec |
| 153 | 范围外（流处理） | StreamingLocalLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/streamingLimits.scala:124 | LimitExec | **流处理，排除。** **范围外：用户明确streaming不翻译**；保留固定源身份与原核查，不计活动、未完成或验收分母；OPERATOR-StreamingLocalLimitExec |
| 154 | 方案成型 | WindowExec | sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala:87 | WindowExecBase | Window 策略生成 SQL PP，Task 验证实际输入的 Single/完整 Hash 分区、排序与 frame，DuckDB 编译已绑定的 ranking、Lead/Lag、NthValue 及受限聚合窗口。已有 ranking 证据保留；新增函数和 frame、上层组合与恢复仍需对应制品验收。见[聚合窗口范围](catalyst-rules.md#optimizer-basic-sql-closure)。；OPERATOR-WindowExec |
| 155 | 方案成型 | WindowGroupLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowGroupLimitExec.scala:44 | UnaryExecNode | 策略生成 Partial 和 Final，Final 要求完整 Single/Hash 输入；Task 以 DuckDB LogicalWindow 计算 RowNumber、Rank 或 DenseRank，并过滤后保持顺序。键须为直接列且 bound 为正；跨 Worker ties、候选/最终组合与恢复仍待验收。；OPERATOR-WindowGroupLimitExec |
| 156 | 待讨论 | HiveScriptTransformationExec | sql/hive/src/main/scala/org/apache/spark/sql/hive/execution/HiveScriptTransformationExec.scala:50 | BaseScriptTransformationExec | 固定 Spark Hive 分支通过脚本进程和 SerDe 消费分区数据；当前四字段与 IOSchema 已定义。缺 Hive 专用规划选择、脚本进程的错误/取消/关闭管理与实际 SerDe，process_iterator 和输出迭代均明确拒绝。见[定义边界](#hive-script-transformation-definition)。；OPERATOR-HiveScriptTransformationExec |
| 157 | 待讨论 | HiveTableScanExec | sql/hive/src/main/scala/org/apache/spark/sql/hive/execution/HiveTableScanExec.scala:55 | LeafExecNode, CastSupport | HiveTableRelation LP 与 HiveTableScanExec 已存在，PP 可以解析请求属性和保留分区裁剪表达式；缺将 catalog relation/分区裁剪绑定到生产扫描策略的入口，以及 Hive 输入格式、分区解析和向 Worker 交付原生批的 reader。do_execute 明确拒绝。；OPERATOR-HiveTableScanExec |

<details><summary>53个抽象基础类/trait（不计具体算子）</summary>

| 名称 | 固定源码:行 | 父合同 |
|---|---|---|
| PartitioningPreservingUnaryExecNode | sql/core/src/main/scala/org/apache/spark/sql/execution/AliasAwareOutputExpression.scala:29 | UnaryExecNode, AliasAwareOutputExpression |
| OrderPreservingUnaryExecNode | sql/core/src/main/scala/org/apache/spark/sql/execution/AliasAwareOutputExpression.scala:73 | UnaryExecNode, AliasAwareQueryOutputOrdering |
| BaseScriptTransformationExec | sql/core/src/main/scala/org/apache/spark/sql/execution/BaseScriptTransformationExec.scala:44 | UnaryExecNode；[物理 I/O schema](#script-io-schema-definition)及[基类/具体 PP 定义](#script-transformation-definition)已翻译，执行/helper mock |
| ColumnarToRowTransition | sql/core/src/main/scala/org/apache/spark/sql/execution/Columnar.scala:58 | UnaryExecNode |
| RowToColumnarTransition | sql/core/src/main/scala/org/apache/spark/sql/execution/Columnar.scala:426 | UnaryExecNode  [定义已翻译](#row-to-columnar-definition) |
| DataSourceScanExec | sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala:50 | LeafExecNode, StreamSourceAwareSparkPlan |
| FileSourceScanLike | sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala:220 | DataSourceScanExec |
| LeafExecNode | sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala:589 | SparkPlan, LeafLike |
| UnaryExecNode | sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala:618 | SparkPlan, UnaryLike |
| BinaryExecNode | sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala:639 | SparkPlan, BinaryLike |
| StreamSourceAwareSparkPlan | sql/core/src/main/scala/org/apache/spark/sql/execution/StreamSourceAwareSparkPlan.scala:29 | SparkPlan |
| CodegenSupport | sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala:48 | SparkPlan；[接口与默认合同已翻译](#codegen-support-definition)，生成代码 helper mock；已由随后 SampleExec 定义组合，其他节点待逐个补齐 |
| BlockingOperatorWithCodegen | sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala:429 | CodegenSupport；[抽象与四项默认合同已翻译](#blocking-codegen-definition)，具体 Sort/Aggregate 角色组合待逐个补 |
| InputRDDCodegen | sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala:453 | CodegenSupport；[抽象/单输入默认合同已翻译](#input-rdd-codegen-definition)，doProduce mock；具体 PP 待逐个组合 |
| QueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:47 | LeafExecNode |
| ExchangeQueryStageExec | sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala:166 | QueryStageExec |
| AggregateCodegenSupport | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggregateCodegenSupport.scala:37 | BaseAggregateExec, BlockingOperatorWithCodegen, GeneratePredicateHelper |
| BaseAggregateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala:30 | UnaryExecNode, PartitioningPreservingUnaryExecNode |
| BaseSubqueryExec | sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala:774 | SparkPlan |
| InMemoryTableScanLike | sql/core/src/main/scala/org/apache/spark/sql/execution/columnar/InMemoryTableScanExec.scala:35 | LeafExecNode |
| WriteFilesExecBase | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/WriteFiles.scala:61 | UnaryExecNode |
| BaseCacheTableExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/CacheTableExec.scala:38 | LeafV2CommandExec |
| DataSourceV2ScanExecBase | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2ScanExecBase.scala:35 | LeafExecNode |
| V1FallbackWriters | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V1FallbackWriters.scala:59 | LeafV2CommandExec, SupportsV1Write |
| SupportsV1Write | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V1FallbackWriters.scala:91 | SparkPlan；[抽象定义已翻译，写入 mock](#supports-v1-write-definition) |
| V2CommandExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2CommandExec.scala:32 | SparkPlan |
| LeafV2CommandExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2CommandExec.scala:72 | V2CommandExec, LeafLike |
| V2ExistingTableWriteExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:349 | V2TableWriteExec |
| V2TableWriteExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:384 | V2CommandExec, UnaryExecNode |
| V2CreateTableAsSelectBaseExec | sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala:669 | LeafV2CommandExec |
| BroadcastExchangeLike | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala:47 | Exchange |
| Exchange | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala:36 | UnaryExecNode |
| ShuffleExchangeLike | sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala:49 | Exchange |
| BaseJoinExec | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BaseJoinExec.scala:27 | BinaryExecNode |
| HashJoin | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala:43 | JoinCodegenSupport |
| JoinCodegenSupport | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/JoinCodegenSupport.scala:28 | CodegenSupport, BaseJoinExec |
| ShuffledJoin | sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala:28 | JoinCodegenSupport |
| LimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:36 | UnaryExecNode |
| BaseLimitExec | sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:192 | LimitExec, CodegenSupport |
| ObjectProducerExec | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:49 | SparkPlan |
| [ObjectConsumerExec](#object-consumer-definition) | sql/core/src/main/scala/org/apache/spark/sql/execution/objects.scala:63 | UnaryExecNode, ReferenceAllColumns |
| EvalPythonExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/EvalPythonExec.scala:61 | UnaryExecNode |
| EvalPythonUDTFExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/EvalPythonUDTFExec.scala:37 | UnaryExecNode |
| FlatMapCoGroupsInBatchExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapCoGroupsInBatchExec.scala:34 | SparkPlan, BinaryExecNode, PythonSQLMetrics |
| FlatMapGroupsInBatchExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/FlatMapGroupsInBatchExec.scala:35 | SparkPlan, UnaryExecNode, PythonSQLMetrics |
| MapInBatchExec | sql/core/src/main/scala/org/apache/spark/sql/execution/python/MapInBatchExec.scala:36 | UnaryExecNode, PythonSQLMetrics |
| FlatMapGroupsWithStateExecBase | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/FlatMapGroupsWithStateExec.scala:43 | StateStoreWriter, WatermarkSupport ；纯流处理抽象明确不翻译 |
| StatefulOperator | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:106 | SparkPlan ；纯流处理抽象明确不翻译 |
| StateStoreReader | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:149 | StatefulOperator, Logging ；纯流处理抽象明确不翻译 |
| StateStoreWriter | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:168 | StatefulOperator, PythonSQLMetrics, Logging ；纯流处理抽象明确不翻译 |
| WatermarkSupport | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:439 | SparkPlan ；纯流处理抽象明确不翻译 |
| BaseStreamingDeduplicateExec | sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/statefulOperators.scala:1181 | UnaryExecNode, StateStoreWriter, WatermarkSupport ；纯流处理抽象明确不翻译 |
| WindowExecBase | sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala:27 | UnaryExecNode |

</details>

### 独立事项与下一步

按查询形态跟踪 LP→PP、PP→Task 和 DuckDB 执行的首批记录见 [Window 输入组合进度](rdd-core.md#pp-window-progress)，对应现有看板任务 `CORE-GENERAL-WINDOW-INPUT`。

以下均为 Task，Component=算子，Epic=EPIC-OPERATORS，负责工作线=算子迁移；当前状态与逐项依据在总览任务卡维护，普通实现细节待核不单独构成待讨论理由。详细正文为本节，不授权实施/测试。已接算子的语义/build-side 分支作为 Feature 同层关联，不重复计为新物理算子。

| 稳定编号 | 范围与当前依据 | 下一步 / 完成条件 |
|---|---|---|
| OP-INVENTORY | 157 具体节点名单已建立，本轮逐卡补实现/消费者/报告/未知边界；53 抽象基础仅保留导航 | 继续核特殊域的等价映射、辅助机制与失败路径；未知不算未实现，逐卡回填不等于全部机制审阅完成 |
| OP-EXPAND | 来源、空域、零列载体及局部组合的完整源码包已接入，未编译/未测试；见[执行资格](#native-expand-codec-decision) | 运行验收[完整输出组合](#native-expand-consumers)及原 COUNT；保留确定/不可失败投影、直接标量存储和一般 Range 采样等边界；完整分组集/Distinct 组合不据此关闭 |
| OP-CARTESIAN | 源码接入固定 Source/P/F 的双 Shuffle 准备、M×N 配对及纯表达式完整 ON；未编译/未运行测试 | 验证真实 M×N Worker 行袋与恢复；验证零分区空结果；有副作用/易变 ON 仍不在资格内 |
| OP-WINDOW-GROUP-LIMIT | Partial/Final 分布排序合同、策略和冗余清理已有；单键直接列 ROW_NUMBER 的有序候选/RDD/Task 接线已写入源码，未编译或测试 | 验收单键 ROW_NUMBER 首域；其它函数/分组键/输入域保持单独资格，普通 WindowExec 历史证据不代替本批验证 |
| OP-COLLECT-TAIL | SpecialLimits 已选择永久 Tail 节点；do_execute 明确要求 distributed native collection/Task lowering | 按固定源 takeRight→Single→takeRight 及零域/顺序合同接通；现有 CollectLimit/TopK 不等价于 Tail |
| OP-ADAPTATION-GAPS | Generate 逻辑 producer、Subquery 结果状态/provider、通用原生聚合均已有；Sample 专用映射、Generate 物理消费、具体 Subquery 收集与 ObjectHash 等价尚未闭合 | 四项分别沿现有消费者补证；不要求复制 JVM 对象内核，也不以无同名类或未对齐专项报告判全部能力缺失 |

上述事项尚无本次运行报告；已有局部报告不扩大为这些事项通过。完成后移出活动待办，保留当前对应关系、适配合同与必要证据；统一状态在HTML总览维护。

## 源码、当前结构与必要适配

| 固定文件/类 | 当前实现 | 保留合同与必要适配 |
|---|---|---|
| execution/SparkPlan.scala：SparkPlan | [spark_plan.hpp](../../modules/query/execution/include/lemo/execution/spark_plan.hpp)、[实现](../../modules/query/execution/src/spark_plan.cpp) | 真实 QueryPlan<SparkPlan>、原子 Int id、模式标记、逻辑链接、分布/排序默认要求、准备与缓存生命周期；不把旧整图 PhysicalPlan 作为该类的执行返回值 |
| SparkPlan.LOGICAL_PLAN_TAG/LOGICAL_PLAN_INHERITED_TAG | 同名 TreeNodeTag<LogicalPlan> | 直接标签优先；继承传播遇到具有直接链接的后代即停止整个后代子树；普通 clone 保留标签但重新分配物理 id 和执行缓存 |
| outputPartitioning/requiredChildDistribution/requiredChildOrdering | 已有永久 Partitioning/Distribution/SortOrder | 默认 UnknownPartitioning(0)，每孩子 UnspecifiedDistribution 与空排序；保留源默认未知宽度，不把它改成单 task |
| prepare/prepareSubqueries/waitForSubqueries/executeQuery | 原节点持有准备锁、prepared 和 runningSubqueries | 每次先 children.prepare，再在可重入锁内检查 prepared、准备子查询、doPrepare，成功后才置位；wait 在同一锁内按出现序 updateResult，全部成功才清空；准备/等待失败不进入执行缓存 |
| execute/executeColumnar/executeBroadcast | 三个独立 LazyTry；execute_broadcast_value 为原生泛型擦除桥 | prepare → wait → canonicalized 拒绝 → 缓存 doExecute；普通失败缓存，分配失败沿已迁入 LazyTry 合同可重试；广播使用 std::any 表达源码的泛型擦除及消费端类型检查 |
| executeWrite/cleanupResources | 同名入口与递归 hook | write 在 prepare/wait 后调用 doExecuteWrite，不使用执行缓存；默认 cleanup 递归普通 children。写入运行、资源真实释放尚无消费者验证 |
| LeafExecNode/UnaryExecNode/BinaryExecNode | 实际零/单/双子树族 | Leaf 的 producedAttributes=outputSet；格式化解释分别打印 Output/Input/Left output/Right output；Unary companion 按任意 SparkPlan 的孩子数匹配，不要求继承 UnaryExecNode |
| basicPhysicalOperators.scala：BaseSubqueryExec | 实际抽象节点 | name/child 及 child 的 output、partitioning、ordering 委托；具体 SubqueryExec future、格式化子查询排除与收集尚待移植 |
| execution/subquery.scala：ExecSubqueryExpression | [subquery.hpp](../../modules/query/execution/include/lemo/execution/subquery.hpp) | 实际 PlanExpression<BaseSubqueryExec>、抽象 updateResult、hasSubquery；[物理 ScalarSubquery](#scalar-subquery-execution) 沿原生结果交接，不引入 Spark Any 值单元或 C++ 计算内核 |

execute/doExecute 与 executeColumnar/doExecuteColumnar 保留两条源调用路径，数据元素适配为 DuckDB 原生 DataChunk 批次；row-based 是源规划能力标记，不增加 C++ 逐行解释器。[RDD[T] 元数据主类与检查点状态](rdd-core.md)已接入，SparkPlan 单向依赖 lemo_rdd；Broadcast<T>、WriterCommitMessage 和 WriteFilesSpec 仍为对应角色的前置声明，具体计算、序列化或 Worker 交接尚未实现。它们不是 PhysicalRDDGraph 的别名。RDD 元数据组合测试已有真实对象，但仍不能宣称已有分布式数据计算。

当前实现不依赖旧 planner、master/worker/executor 或 DuckDB 绑定服务。新库 lemo_spark_execution 单向依赖永久 lemo_catalyst_plans、lemo_catalyst_optimizer 与 lemo_rdd；optimizer 依赖 plans，后两层不反向依赖 execution。HashJoin 复用 source optimizer.BuildSide 的归属，不在物理层复制另一份构建侧身份。现有端口图与 PhysicalRDDGraph 继续属于旧执行链；移入新的 RDD/Task backend 前须逐项核对源机制。

## PlanExpression 的子类型遍历

固定 QueryPlan.scala 使用 PlanExpression[_] 发现任意具体子类型的计划，再转换到所属计划族。C++ 原模板的精确 dynamic_cast<PlanExpression<PlanType>> 会漏掉 SparkPlan 中的 PlanExpression<BaseSubqueryExec>。新增 PlanExpressionNode 提供类型检查的计划遍历/替换桥，保留原来的 PlanExpression<T> 强类型访问；QueryPlan 的子查询发现、上下改写、规范化和外部引用改写使用同一桥。跨计划族或把 BaseSubqueryExec 替换为普通 SparkPlan 会拒绝，不能静默丢失或接受错误类型。无数据和运行状态经过该接口。

## 已核读依据与验证边界

实际核读固定 SparkPlan.scala 全文、subquery.scala 的 ExecSubqueryExpression/ScalarSubquery/IN 依赖、basicPhysicalOperators.scala 的 BaseSubqueryExec、QueryPlan.scala 的子查询发现/改写与 generateFieldString，以及 SparkPlanSuite 的 canonicalized 拒绝、反序列化、列式和 LocalTableScan 主题。当前采用 canonicalized/模式/生命周期合同；未移植其 UnsafeRow 压缩字节、JVM Row 收集、列行转换或单机计算代码。

[spark_plan](../../modules/query/execution/tests/spark_plan_test.cpp)消费真实 SparkPlan、BaseSubqueryExec 和 ExecSubqueryExpression；覆盖链接边界、复制新 id/缓存、默认物理要求、准备失败重试、三缓存分离、普通执行失败缓存、分配失败重试、canonicalized 拒绝、子查询发现/改写/类型拒绝、等待失败重试、prepare 失败后保留并追加子查询出现项、并发初始化与 cleanup 遍历。探针只记录回调并返回空 RDD 句柄，不能提供数据正确性、调度/取消、Broadcast、写入、真实资源清理或恢复证据。通用 QueryPlan 及原逻辑子查询回归另行覆盖基础改动；未执行上游 JVM suites。

SQLExecution 的 Session/配置作用域、SQLMetric 与命令完成结果当前范围统一见[命令执行与结果](#sql-command-execution)。仍待完成完整 SparkPlan active session/RDDOperationScope、具体 Broadcast/写入角色、通用 runJob collector 与 take/tail 分区探测、完整物理子查询交付、[QueryExecution完整阶段接线](#query-execution)、默认策略/准备及生产切换。局部 Native Task backend 不代表整个 SparkPlan/physical-core 模块完成。


## Exchange 公共层与复用包装

固定 `execution/exchange/Exchange.scala` 已核读全文；[exchange.hpp](../../modules/query/execution/include/lemo/execution/exchange/exchange.hpp)及[实现](../../modules/query/execution/src/exchange/exchange.cpp)按原分层实现 Exchange 与 ReusedExchangeExec，归 lemo_spark_execution。Exchange 是真实 UnaryExecNode，output 委托普通 child，节点 pattern 固定 EXCHANGE，解释包含 plan_id；具体 Shuffle/Broadcast 子类仍未迁入。

ReusedExchangeExec 是真实 LeafExecNode：原始 Exchange 保存为构造字段而非普通 tree child，不递归复制或遍历它。output 保留调用方自己的属性；supportsColumnar 委托原 Exchange，canonicalized 直接返回原 Exchange 的 canonicalized。execute/executeColumnar/executeBroadcast 委托原 Exchange 的对应正式入口，继续使用原准备/等待/拒绝 canonicalized/独立 LazyTry 缓存；没有新增数据副本、单 task 执行器或物化边界。SparkPlan 增加 execute_broadcast_value 作为已有 std::any 广播擦除值的受控委托入口，强类型 execute_broadcast<T> 仍检查消费类型，不引入新的广播数据格式。

updateAttr 的惰性 AttributeMap 按原 Exchange.output 与新 output 的位置 zip 构造，保持源码短序列截断及重复 ExprId 后项覆盖；映射按 ExprId 命中时替换完整 Attribute，未命中的引用保留。若 outputPartitioning 是 Expression，递归改写其中属性并保持 Partitioning 类型；非 Expression（包括 Unknown/Single/Broadcast 描述）直接委托。outputOrdering 对每个 SortOrder 进行相同改写，保留方向、NULL 顺序及 sameOrderExpressions。Hash/Range/混合集合的属性映射只改变表达式引用，不改变分区数、分区值、实际 hash 算法或已有布局身份。复制时更新 output 表达式字段、保留同一 Exchange 引用，按永久 TreeNode 规则获得新物理 id/生命周期；code/JSON/explain 仅描述计划字段，不承担 Task wire。

对应固定 `ExchangeSuite.scala` 的 sameResult 与列式委托主题已核读；属性映射、短 zip 和重复 ExprId 断言直接来自固定 Exchange.scala 实现。另核读 ShuffleExchangeExec.scala 的根 trait、origin 与异步/执行入口，以及 EnsureRequirements.scala 的分布/共分区准备入口，以确认后续依赖，未据此宣称其机制完成。

[spark_exchange](../../modules/query/execution/tests/exchange_test.cpp)覆盖 Unary/EXCHANGE、Leaf 复用身份、完整属性改写与未命中引用、Hash/Range/混合集合、短 zip/重复 ExprId、输出表达式遍历/复制/hash、sameResult 双向等价、首次并发惰性映射、operator id 解释和计划 JSON；执行委托返回同一真实三分区 RDD 元数据，验证多个包装共享原 Exchange 的准备和 row/columnar 缓存，普通失败缓存以及 canonicalized 拒绝。广播测试仅用已有前置 Broadcast 角色的空 typed 句柄证明擦除类型/缓存/委托，不证明实际广播数据。RDD 的 compute 明确拒绝数据计算，未执行真实 Shuffle/采样/广播、生产 Worker、故障重算、复用选择规则或上游 JVM suites。

[普通 EnsureRequirements 与 Broadcast 描述](#ensure-requirements)、[Shuffle 描述](#shuffle-exchange-plan)及[Sort 原生编译](#native-unary-operators)已有独立范围证据；[具体 SMJ/SHJ 描述与普通键重排](#concrete-shuffled-joins)已接入；KeyGrouped/V2 准备、Exchange runtime、ReuseExchangeAndSubquery 默认安装及生产 Task backend 仍待闭合；本节不能登记 exchange 模块全部完成，也不能据属性相等省略尚无原生布局证明的 Shuffle。


## BaseJoinExec 与 ShuffledJoin 规划合同

固定 `execution/joins/BaseJoinExec.scala` 与 `ShuffledJoin.scala` 已核读全文；对应 [base_join_exec.hpp](../../modules/query/execution/include/lemo/execution/joins/base_join_exec.hpp)、[shuffled_join.hpp](../../modules/query/execution/include/lemo/execution/joins/shuffled_join.hpp)及 [BaseJoin 实现](../../modules/query/execution/src/joins/base_join_exec.cpp)、[ShuffledJoin 实现](../../modules/query/execution/src/joins/shuffled_join.cpp)，归 lemo_spark_execution。它们是实际 BinaryExecNode 抽象类，使用永久 JoinType、Expression/Attribute、Distribution/Partitioning；具体 SortMerge/Hash Join 与完整 DuckDB Task backend 尚未实现。

| 固定源码合同 | 已移植行为 |
|---|---|
| BaseJoinExec | joinType/condition/leftKeys/rightKeys 保留独立抽象字段；解释显示 Join 类型、operator id，存在任一侧 key 时显示两侧 key，条件缺失显示 None |
| requiredChildDistribution | 普通路径分别创建 ClusteredDistribution(leftKeys/rightKeys)，不指定必需分区数；requireAllClusterKeys 使用查询配置快照，默认 false。空 key 沿 ClusteredDistribution 的源前置条件报错，不替换为 AllTuples。isSkewJoin 为 true 时两侧 Unspecified，不能把它解释为 Single 或一般 Join 的免 Shuffle 证明 |
| outputPartitioning | InnerLike 为两侧原 partitioning 的 PartitioningCollection；LeftOuter/LeftSingle 与 LeftExistence（semi/anti/existence）保留左侧；RightOuter 保留右侧；FullOuter 为 UnknownPartitioning(left.numPartitions)，保留未知或并行宽度。Inner 两侧数量不一致时沿集合不变量报错，不制造 Gather |
| output | Inner/Cross 左右原字段拼接；LeftOuter/LeftSingle 只将右字段 root nullable 置 true，RightOuter 对左侧处理，FullOuter 两侧处理；字段 ExprId、原生类型、metadata、qualifier 和内部 type annotations 保留。ExistenceJoin 追加其 exists 属性，semi/anti 只输出左侧；Natural/Using 等尚未降低的类型明确拒绝 |
| nodeName/ordering | isSkewJoin 仅增加源 skew=true 名称后缀；共享 trait 不额外推导 Hash 或 SortMerge 的 ordering，仍等待对应具体类；不宣称共同分区已由单侧 required distribution 保证 |

固定 ShuffledJoin 通过 JoinCodegenSupport 继承 BaseJoinExec。当前 C++ ShuffledJoin 仍直接继承 BaseJoinExec，这是尚未消除的继承差异；新增 [JoinCodegenSupport 定义](#join-codegen-support-definition)不自动补齐该 consumer。源 codegen 辅助签名与执行实现分别计账，定义阶段允许明确 mock；没有因此引入 JVM/C++ 局部行计算，具体局部 Join 仍由完整 native Task 交接承担。source super.nodeName 的自动类名改为具体 C++ 类提供的命名 hook；SQLConf 值显式捕获于不可变查询快照，尚无生产 session 接线。

[JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)的 SPARK-32330（保留 shuffled hash join 两侧分区）与 SortMergeJoin ordering 主题已核读，并核读具体 SortMergeJoinExec/ShuffledHashJoinExec 的规划与执行入口，确认后者明确选择 ShuffledJoin 的 output/outputPartitioning。具体运行算法、HashJoin 后续方法、完整类型门禁与所有 Join suites 尚未逐项迁移，不能报告这些具体算子完成。

[spark_shuffled_join](../../modules/query/execution/tests/shuffled_join_test.cpp)使用只会拒绝数据 compute 的物理夹具，直接消费上述真实公共合同。覆盖两侧 Clustered/严格全键开关/skew Unspecified、空键拒绝、不同键类型不在此 trait 生成 AllTuples、各 JoinType 的输出/根可空性/身份和分区属性、两侧不同宽度拒绝与未知宽度保留、Natural/Using 拒绝、实际表达式遍历/引用/复制及解释字段。类型不一致的描述用例只证明公共 trait 没有单点兜底，不证明该输入是合法完整物理计划或 SQL 已能执行；所需类型协调/绑定与语义证明仍归 Analyzer、策略及原生 backend。未验证 Join 行结果、Shuffle 路由、AQE skew 重排、失效重算、真实 PG 或上游 JVM suites。


## ValidateRequirements：物理要求的实际校验

固定 `execution/exchange/ValidateRequirements.scala` 与 `execution/exchange/ValidateRequirementsSuite.scala` 已核读全文，对应 [校验入口](../../modules/query/execution/include/lemo/execution/exchange/validate_requirements.hpp)及 [实现](../../modules/query/execution/src/exchange/validate_requirements.cpp)，归 lemo_spark_execution。它消费真实 SparkPlan 的 requiredChildDistribution/Ordering、child outputPartitioning/Ordering 及永久 ShuffleSpec；不会改写计划、插入 Exchange/Sort、调整分区数或创建 Task。

执行顺序保留固定源码：先按普通 children 自底向上短路校验；孩子全部通过后，读取当前节点两组 required 数组并断言长度与 children 一致；逐侧先检查分布，再检查 orderingSatisfies。单侧条件全部满足，且有多个孩子、所有孩子的要求都是 ClusteredDistribution 时，才为每侧创建 ShuffleSpec，并检查每个 tail spec 对首 spec 的 isCompatibleWith。不能用各侧满足分布、同样分区数或相同 hash 类型代替共分区兼容。混合要求列表不进入这个全孩子共分区分支，与 EnsureRequirements 中选择 clustered 子集的准备逻辑是两个不同合同，不能混为一谈。

validate(plan, requiredDistribution) 先完整执行普通树校验，通过后才检查根的 outputPartitioning.satisfies；子树失败不调用父 getter 或根输出 getter。普通不满足返回 false，source assert 与底层 getter/spec 的错误则传播；C++ 将源数组长度 assert 适配为带 origin 的 CatalystInternalError，不能在 Release 下跳过，也不能吞成优化不适用或改走 Gather。源 debug logging 尚未接入，不影响返回值或异常顺序。该方法只沿普通 children 递归，不自行穿透 PlanExpression 子查询或 ReusedExchange 的非树引用；它是分布/排序校验，不代替类型分析、字段/布局/原生算法证明、物化身份校验或整个查询的合法性验收。

[spark_validate_requirements](../../modules/query/execution/tests/validate_requirements_test.cpp)移植固定 suite 的子集分区键、相同重排、不同 key 顺序/长度、缺 key、不同分区数、Hash(1)/Single 以及嵌套 PartitioningCollection 正反例；以显式属性夹具替代尚未实现的真实 SortMergeJoin/Sort/Shuffle 执行，夹具的 compute 明确拒绝。另覆盖 root distribution、排序前缀/方向/NULL 顺序、两类 required 数组长度错误、子树失败短路、底层异常传播、Unknown 非 Single 及源混合要求分支。[spark_shuffled_join](../../modules/query/execution/tests/shuffled_join_test.cpp)通过真实 ShuffledJoin 的输入要求和输出属性调用本入口，验证共分区通过/宽度不兼容拒绝，以及 FullOuter 的根 Clustered 保证丢失。检查不执行数据计算或 Shuffle，不证明 EnsureRequirements 已能修复计划、原生 hash/排序可用、实际 SQL 正确或 AQE 已接通；上游 JVM suites 未运行。


## 物理单输入节点的别名与属性传播

固定 `execution/AliasAwareOutputExpression.scala` 已核读全文；[alias_aware_output_expression.hpp](../../modules/query/execution/include/lemo/execution/alias_aware_output_expression.hpp)移植 PartitioningPreservingUnaryExecNode 与 OrderPreservingUnaryExecNode，归 lemo_spark_execution。它复用既有 Catalyst AliasAwareOutputExpression/AliasAwareQueryOutputOrdering、真实 Expression/Attribute/ExprId 与 Partitioning；没有另一份别名模型或逐值执行器。

outputPartitioning 保持源分支：有别名时递归展平 child 的 PartitioningCollection，逐个 Expression 型分区进行惰性 projectExpression，按 canonicalized 表达式在该原始分区内去重，再按 aliasCandidateLimit 截断，所有分区合并后的总数另受同一上限约束；非 Expression 候选也计入总数并保持原序。去重集合对每个原始分区重新创建，不能把不同来源候选额外合并。没有别名时按 outputExpressions.toAttribute 构建 outputSet，只保留引用全部可见的表达式分区和所有非表达式分区，不施加候选上限。两条路径均先展平嵌套集合；没有候选时返回 UnknownPartitioning(child.numPartitions)，一个候选直接返回，多个候选返回 PartitioningCollection。失去保证不会改变原并行宽度或创建 Gather。

C++ 用模板基类表达源 trait 的线性组合：默认 PartitioningPreservingUnaryExecNode<> 只保留分区；OrderPreservingUnaryExecNode 只提供已有别名感知排序；组合为 PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>，只有一份 AliasAwareOutputExpression 的配置、别名缓存与输出描述，避免多继承菱形导致两份状态。组合方式不让只需分区的 Aggregate 获得未证明排序，也不让只需排序的节点获得分区保证。具体类仍须提供 outputExpressions 与（需要排序时的）orderingExpressions，并按永久 TreeNode 规则复制源构造字段。投影候选若意外不再是 Partitioning 会明确抛错，不静默丢弃或回退 Single。

固定 `ProjectedOrderingAndPartitioningSuite.scala` 已核读全文，采用 SPARK-42049 的多别名/复杂子表达式/裁列与 SPARK-46609 的展开上限合同；对应 [spark_projected_properties](../../modules/query/execution/tests/projected_properties_test.cpp)验证上限 0/1/2/5、反序别名候选、部分排序前缀、复合 Coalesce 引用展开、每原始分区的 canonical 去重与不做全局去重、嵌套集合/非表达式候选及全局截断、裁掉 Hash 键后保持原宽度 Unknown、未知 -1 保留、独立/组合 trait 和复制，以及理论 2^40 种别名组合在上限 2 时只请求所需候选。Coalesce 是非交换表达式，因此保留四种不同组合，不冒称迁入上游 Add 的三种交换等价结果；该去重规则继续使用永久表达式的实际 canonicalization 语义。真实 ValidateRequirements 直接消费输出的 Clustered 保证。

夹具只提供 owned 属性和真实永久表达式，compute 明确拒绝；没有运行真正的 ProjectExec/FilterExec、原生表达式值计算、Shuffle、SQL、上游 JVM suite 或性能基准。具体 Project/Filter、聚合物理策略消费、完整原生 pipeline 及生产属性证明仍待接入；有限候选展开的合同测试不代表生产性能收益或整个物理模块完成。


<a id="v2-batch-scan"></a>
## V2批扫描与完整native Task输入

Catalyst的[SupportsRead](../../modules/query/catalyst/include/lemo/catalyst/catalog/supports_read.hpp)、ScanBuilder/Scan/Batch/InputPartition和[DataSourceV2ScanRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp)保留原角色、Schema、输出ExprId和独立builder。ScanRelation是原leaf而非MultiInstanceRelation；clone不另分配输出身份。纯 LP 构造只保存源字段，不读取 provider schema；已有 native read 准入与 BatchScan 物理边界继续执行 readSchema/输出的 collation、递归类型附件及 NULL 性核验，普通重命名按位置保留。未知统计保留size-only；LP报告及固定来源列统计转换见[统计owner](optimizer-statistics.md#catalyst-v2-source-statistics)，LP 现可完整保存非空 keyGrouped/ordering，现有 native read/物理 BatchScanExec 仍拒绝相应执行；None/Some(empty)/Some(nonempty) 保留原 Product 区别。原Batch.createReaderFactory的读取职责由完整DuckDB Task适配承担，不引入逐行reader或假factory。

[V2ScanRelationPushDown](../../modules/query/execution/src/datasources/v2/v2_scan_relation_push_down.cpp)现按固定源七阶段管理每个 relation occurrence 的独立 builder，详见[扫描下推主体](#v2-scan-pushdown-driver)。可选 provider 不接受下推时保留相应算子/残余谓词；本轮源码没有重新验证历史保守读取快照。实际[DataSourceV2Strategy](../../modules/query/execution/src/datasources/v2/data_source_v2_strategy.cpp)由默认SparkPlanner在原位置消费ScanRelation，保留残余Project/Filter。[BatchScanExec](../../modules/query/execution/src/datasources/v2/batch_scan_exec.cpp)按源普通lazy val分别缓存Batch和分片成功值，初始化失败可重试，空集合与失败不混同；不按路径或同Table合并occurrence，不从split数量谎报Hash/Single。非空runtime/DPP/SPJ/ordering、V1/LocalScan/stream/写入尚未承接，不能用回退reader补缺。物理do_execute仍明确等待生产运行图接线。

<a id="v2-scan-reported-properties"></a>

### V2 扫描报告的分区与排序

`V2ScanPartitioningAndOrdering` 按固定源分两次 transformDown：先读取 SupportsReportPartitioning 的 KeyGroupedPartitioning/UnknownPartitioning，再读取 SupportsReportOrdering。转换结果只记录源规则允许的 LP 属性，分区表达式引用必须属于当前扫描输出；未知分区描述保守忽略，ordering 转换错误不能吞成任意无序执行。connector 表达式/分区描述与报告 mixin 保持受管元信息，不改变 Scan 基类或安装数据读取器。

规则所需 resolved V2ExpressionUtils 转换沿实际 FunctionCatalog/UnboundFunction.bind 取得 BoundFunction，TransformExpression 保函数 canonical 身份、bucket 参数和 reducer 兼容关系。实际 ScalarFunction 通过已有 NativeScalarFunction → ApplyFunctionExpression → DuckDB 编译，非 ScalarFunction 不因此获得 eval 能力；不新增 C++ 计算器或 JVM 反射。纯 BoundFunction 默认 canonicalName 实现从 catalog 分析文件原样拆入 expressions 库，避免新表达式反向链接 analyzer。

限定 read profile 中规则接在 V2ScanRelationPushDown 后，完整通用 SparkOptimizer 仍因其他未移植依赖明确拒绝。BatchScanExec 继续拒绝非空 keyGrouped/ordering，storage-partition join、公共分区值下推和实际报告 provider 未接通。本包只完成源码，未编译、未测试、未新增 tests、未 review；不能据 LP 属性转换宣称物理分区布局已成立。

源码证据：固定 `V2ScanPartitioningAndOrdering.scala` 全文 SHA256 `80e963ffb2206ce5f2935278d85302cf40c1096bb1dbac7029c75f5dc8b5ab2e` 与 `TransformExpression.scala` 全文 SHA256 `6b94c5e725cc059070308d40fbf38d2cbb65ae6c693748fa4b9c3b7d0b6ed4d5` 已核 inventory；resolved `V2ExpressionUtils.scala:40–169` 迁入本规则帮助函数，unresolved/general-scalar/math 转换未迁。connector_expressions 仅本包 literal/field/sort/transform 相关段，parser/rewritable/DDL 家族未迁。固定 `BoundFunction.java` 及 DataSourceV2Relation 的 funCatalog 段已实读，不宣称重新核过各自 inventory 摘要；默认 canonicalName 仍每次生成 UUID。测试源码实读 `V2ExpressionUtilsSuite.scala` 全文的 SPARK-39313（已核 inventory），`KeyGroupedPartitioningSuite.scala:68–242` 的函数与 LP 属性主题（固定官方源码，本包未单核该项 inventory）；其后的物理 SPJ 场景未读，所有测试均未运行。未知报告的源 warning 尚未接日志，未新增日志框架。


[spark_task/scan](../../modules/query/spark_task/include/lemo/spark_task/scan.hpp)在同Task Binder索引域绑定既有metadata proxy，按显式位置映射保列顺序/重复，交compile_native_task_region融合完整本地原生树。复用既有serialize/finalize/restore；路径和范围只在原PlanInput/Worker NativeFileInput，不放入计算payload、不另造codec或文件读取器。Worker原fixed-input读取仍由DuckDB完成。新增lemo_spark_task对纯lemo_native_query_analysis的依赖仅复用该接缝；execution公共层不依赖native/plan或服务角色。

历史 ec00d62b 快照的固定依据实际核读Spark4.0.1的SupportsRead/ScanBuilder/Scan/Batch/InputPartition、DataSourceV2Relation/ScanRelation、V2ScanRelationPushDown/PushDownUtils、DataSourceV2Strategy/BatchScanExec及DataSourceV2Suite相关读/裁剪/残余过滤场景；DataSourceV2StrategySuite的翻译检查不当整链读取证明。metadata代理的父子Binder共享索引核对固定DuckDB2.0.0 binder.cpp:55–62、248–249。新增三组专属测试、ingress、默认Planner、必要准备及模块边界共七项通过本批检查；固定快照ec00d62b的独立审查未发现可操作finding。首轮新helper头缺Connection声明而编译失败，修正并去除直接protocol头依赖后重验；不将首轮当产品断言失败。当前仍未宣称生产Session/Stage/Worker贯通。

## 原生批处理的必要物理准备

[接口](../../modules/query/execution/include/lemo/execution/native_preparations.hpp)及[实现](../../modules/query/execution/src/native_preparations.cpp)提供`prepare_native_batch_plan`：能力预检→必需原生表达式键槽→复用QueryExecution原顺序折叠/日志→ValidateRequirements后检。键槽在普通与AQE准备入口共用，范围见[NULL-safe集合键 owner](#native-null-safe-set-keys)。原QueryExecution.scala:531–563中六条已迁规则按相对顺序装配：RemoveRedundantProjects、EnsureRequirements、InsertSortForLimitAndOffset、ReplaceHashWithSortAgg、RemoveRedundantSorts、RemoveRedundantWindowGroupLimits。可选清理关闭仍保留EnsureRequirements；未安装AQE/subquery reuse请求明确拒绝，main既有可选Hash Exchange复用按原资格执行。公开低层build仅供装配检查，不是替代安全准备入口。

预检递归普通树、表达式及inner children，拒绝PlanLater、逻辑/外来/未限定物理子查询、streaming、未承接的JVM/Python/DPP、QueryStage/reused及未知内部节点；仅允许已降低的单列ScalarSubquery/SubqueryExec(maxNumRows=2)，并递归核验其真实子树；固定扫描叶子的具体来源/Task provider由后续lowering核验。后检只证明必要分布和排序满足，不证明输入覆盖、Task可执行或生产调度。Session的PlanSubqueries在此低层入口之前装入，见[B04接缝](catalyst-rules.md#optimizer-basic-sql-closure)；低层入口不自行构造子查询或收集结果。InsertAdaptiveSparkPlan/JVM代码生成不由该profile承接，普通计算继续由完整DuckDB Task承担。完整通用准备与限定native路径分开，不把前后分布检查当作执行验收。

[专属测试](../../modules/query/execution/tests/native_preparations_test.cpp)覆盖固定顺序、关闭可选项仍有Range Shuffle、Join共分区/local Sort、Limit的Single Shuffle后排序补偿及上述拒绝边界。实际核读固定六规则及对应suite相关段落；本批专属组合及相邻规则/Planner/QueryExecution/模块共七项已通过集中检查，该报告另有历史证据缺失导致的documentation失败。独立审查发现的streaming Range防线漏检已补实际字段门禁及正反例；不把本批结果外推为生产接线完成。

## SparkStrategy、PlanLater 与 SparkPlanner 公共路径

固定 SparkStrategies.scala 的 SparkStrategy、PlanLater 与 SparkStrategies.plan 入口，以及 SparkPlanner.scala 全文已核读；对应 [spark_strategies.hpp](../../modules/query/execution/include/lemo/execution/spark_strategies.hpp)、[实现](../../modules/query/execution/src/spark_strategies.cpp)、[spark_planner.hpp](../../modules/query/execution/include/lemo/execution/spark_planner.hpp)及 [公共钩子实现](../../modules/query/execution/src/spark_planner.cpp)，归 lemo_spark_execution。它们直接消费永久 GenericStrategy/QueryPlanner、LogicalPlan 与 SparkPlan，使用已有单次候选 Iterator，没有增加第二个规划器或旧 DuckDB 全局规划 fallback。

SparkStrategy.planLater 创建真实 PlanLater。PlanLater 是 LeafExecNode，其 plan 是 owned LP 构造字段，output 原样委托 LP；它没有普通物理孩子或表达式字段，不把 LP 当作 PlanExpression 子查询。案例相等/hash 包含 LP，两个相等占位仍有不同物理对象身份；复制保留 LP 字段而刷新物理 id/生命周期。源 doExecute 的“不支持执行”在 C++ 以明确 logic_error 表达，不能当作可执行单 task；列式/广播路径也沿源基础拒绝合同。

SparkPlanner.collectPlaceholders 沿物理普通树 collect 所有 PlanLater，保留出现顺序、每个原对象与原 LP，包括根占位和重复引用；prunePlans 按固定源码直接返回输入 cursor，不新增成本排序或默认裁剪。由通用 QueryPlanner 的原 fold/单次 childPlans 机制递归规划并按指针身份替换，不能用结构相等或 LP 相等替代身份。

SparkStrategies.plan 先调用通用规划，再对候选的 next 懒执行 setLogicalLink。普通根链接原 LP；ReturnAnswer 根链接其 child。子计划自己的直接链接先建立，随后祖先的继承标签不越过该边界；hasNext 只判断可用性，不提前写逻辑链接。所需 [ReturnAnswer 正式 LP](catalyst-logical-plan.md#returnanswer-规划根标记)已按 basicLogicalOperators.scala 接入。

SparkPlanner现可由不可变`SparkPlannerSettings`、typed `SparkPlannerBackend`及`ExperimentalMethods`具体构造。原扩展优先级为extraStrategies→extraPlanningStrategies→已迁默认策略；当前默认相对顺序固定为DataSourceV2Strategy、SpecialLimits、Aggregation、Window、WindowGroupLimit、JoinSelection、BasicOperators。后端只提供聚合节点构造、键归一及Join资格/提示协作者，不能替换整个默认列表或退回DuckDB全局规划。保留protected默认构造供原测试/派生策略扩展，未配置的基类settings/默认策略访问明确拒绝。

`prune_filter_project`按固定SparkPlanner.scala:87–114保留原project/filter引用集合、reduceLeftOption(And)顺序及列裁剪：纯属性覆盖过滤引用时沿原投影列顺序扫描；其余扫描完整引用集合并保留Project，Alias不可悄悄改变公开输出身份。ScanBuilder是本helper的扫描节点构造协作者，不负责优化、Task或数据读取。原`numPartitions`由快照提供；正式SQLConf映射仍属于后续Session装配。

这是七项已迁策略域的装配，V2普通批扫描角色已在原位置接入（本包待验证）；尚未安装LogicalQueryStage、V1/文件/内存扫描、Python/Script等源角色；没有空占位策略，无法规划的输入明确拒绝。生产Session、Scan及完整默认链仍待真实接入，不以测试构造的Planner或本地ScanBuilder宣称完成。新增装配/helper已通过本批七项C++/模块检查；同报告documentation因新worktree未带入历史证据单独失败，未将其记为全绿。独立固定源码审查未发现Planner代码缺陷，旧文档同步问题已修正。

[spark_planner](../../modules/query/execution/tests/spark_planner_test.cpp)使用测试策略子类和拒绝数据 compute 的真实 SparkPlan 夹具，消费上述真实公共路径：ReturnAnswer 委托、PlanLater 表达式/孩子边界、相等与身份、root/重复占位收集、不可执行拒绝、递归 Project/Filter/OneRow LP 替换、next 时逻辑链接与子树边界、候选策略延迟/顺序、不支持子计划及策略错误传播、共享 planner 的 cursor 生命周期。固定 QueryPlanner.scala 与 SparkPlanner/SparkStrategies 入口决定这些断言；检索固定 PlannerSuite 没有找到专门的 planLater/collectPlaceholders 独立测试，不冒称移植完整 PlannerSuite。该段历史验证未执行真实SQL、原生Task、默认策略集合、生产入口或上游JVM suites；新增已迁策略集合的测试与待验证状态见上段。


## HashJoin 公共规划合同

固定 execution/joins/HashJoin.scala 的 output、outputPartitioning/Ordering、simpleStringWithNodeId、buildPlan/streamedPlan、buildKeys/streamedKeys 与 buildOutput/streamedOutput 段已实际核读；[hash_join.hpp](../../modules/query/execution/include/lemo/execution/joins/hash_join.hpp)按原职责接入实际 BaseJoinExec 家族。它复用 optimizer.BuildSide，因此 lemo_spark_execution 的长期单向依赖包含 lemo_catalyst_optimizer；没有反向边或第二份 BuildSide 模型。

output 按原 HashJoin 支持的 JoinType 保留左右逻辑列顺序并执行所需 root null extension；FullOuter 在通用 HashJoin 上拒绝，不把 ShuffledHashJoin 的独立支持提前扩大到通用基类。buildSide=BuildLeft 时，InnerLike/RightOuter 的分区与排序来自右侧；BuildRight 时 InnerLike/LeftOuter/LeftSingle/LeftSemi/LeftAnti/Existence 来自左侧；不支持的组合明确抛错。requiredChildDistribution 仍由具体 Broadcast/Shuffled 物理类提供，通用 HashJoin 不增加 AllTuples 或假定所有输入已共分区。解释继续显示 JoinType、BuildSide 和 operator id。

三组源惰性 tuple 各自以 once 初始化：构建/流式计划、构建/流式键、构建/流式输出。访问 plan/output 不会提前读取或绑定 key。键先检查长度，长度不等立即拒绝；长度相等时按源顺序读取全部左侧 native types，再读取全部右侧，再比较；成功缓存定向后的键序列，getter/校验异常不发布成功，可沿源 lazy val 语义重试。原源码以 Spark DataType.equalsStructurally(ignoreNullability=true) 比较；此处遵循项目既有 BinaryOperator.same_type 的 DuckDB EqualsIncludingCollation 合同，忽略另行表示的根/嵌套 NULL annotations，保留 native 字段名与 collation 的类型身份。原生 Binder/Analyzer 负责必要转换，类型失败不修改分区数或回退单 task。这是已确定的 DuckDB 类型边界适配，不宣称 Spark 与 DuckDB 的所有 struct/collation 类型规则相同。

C++ 模板 HashJoin<PlanBase=BaseJoinExec> 表达源 trait 线性组合，可用 HashJoin<ShuffledJoin> 获得唯一 BaseJoinExec。具体 shuffled hash 类仍应像固定 ShuffledHashJoinExec 一样显式选择 ShuffledJoin.output/outputPartitioning，并覆盖 build-side outer/FullOuter 的排序；不靠继承顺序隐式猜测哪个保证优先。source [JoinCodegenSupport 抽象定义](#join-codegen-support-definition)已独立补齐，但 HashJoin 尚未组合该角色；整数键打包/rewriteKeyExpr、UnsafeProjection/HashedRelation、condition/result 行投影、逐行 hash 算法、指标、内存/spill 和真实 RDD/Task lowering 的该抽象层移植仍未完成；不以该抽象规划层宣布 hash join 可执行。HashJoin 的这些本地算法未逐段核读，后续需要核对具体 native backend 交接；固定 DuckDB PhysicalHashJoin/JoinHashTable 只做局部导航核读，不据此证明原生接线或全类型能力。

固定 JoinSuite 的 SPARK-32383 流式侧 ordering 与 SPARK-32330 shuffled 两侧分区主题、ShuffledHashJoinExec 的显式父 trait 属性选择已核读。[spark_hash_join](../../modules/query/execution/tests/hash_join_test.cpp)验证左右映射、输出顺序/NULL 性/身份、合法与拒绝的属性组合、三 lazy tuple 的独立性、原生键类型和嵌套 NULL annotations、长度/类型错误及 getter 重试/读取顺序、空键源合同、并发读取和解释；另以仅提供固定 FullOuter 属性且拒绝 compute 的组合夹具验证唯一 BaseJoinExec 和显式 ShuffledJoin 分派。没有运行 HashJoin 行计算、实际广播/Shuffle、BuildSide 决策性能、生产 SQL、恢复或上游 JVM suites。实际 DuckDB hash pipeline 在并行/外部 hash/spill 下能否维持源声明的流式侧 ordering 仍须验证或由原生计划保证；未证明前不能据本元数据声明省略生产下游 Sort。

<a id="aggregate-exec"></a>
## BaseAggregateExec 与 SortAggregateExec 规划合同

固定 Spark 4.0.1 `execution/aggregate/BaseAggregateExec.scala`、`SortAggregateExec.scala` 已实际核读全文，并核对 `AggregateCodegenSupport.scala` 的继承及本地 codegen 责任。[BaseAggregateExec](../../modules/query/execution/include/lemo/execution/aggregate/base_aggregate_exec.hpp) 保留公共字段/方法、输出及 producedAttributes、输入 buffer 属性重绑定、分布要求和 toSortAggregate；[SortAggregateExec](../../modules/query/execution/include/lemo/execution/aggregate/sort_aggregate_exec.hpp)与[实现](../../modules/query/execution/src/aggregate/sort_aggregate_exec.cpp)保留对应构造字段、排序要求、别名感知分区/排序、表达式字段复制与结构身份。归 lemo_spark_execution；没有新增角色依赖、执行阶段、状态 codec 或数据通路。

| 固定机制 | 当前 C++ 对应与边界 |
|---|---|
| requiredChildDistributionExpressions | None → Unspecified，Some(empty) → AllTuples，Some(keys) 批处理 → Clustered；不能将局部聚合或普通有组聚合改成单分区要求 |
| inputAttributes / SPARK-31620 | 存在 Final/PartialMerge 时，使用**当前函数实例**的 inputAggBufferAttributes 替换 child.output 尾部；只展开这两类 mode，保留聚合顺序，不按 initialInputBufferOffset 截取。其他 mode 直接使用 child.output |
| aggregateBufferAttributes / producedAttributes | 全部函数 buffer 按顺序展开；合并 aggregateAttributes、resultExpressions.diff(groupingExpressions).toAttribute、buffer 和 child.output 中结构不存在的输入 buffer。diff 保留 Scala Seq 的多重集差语义，contains 使用结构相等；不能以 ExprId/语义集合代替 |
| output / outputExpressions | 由结果 NamedExpression 顺序生成属性；继承公共 references / canonicalization，不虚构 BaseAggregate 专属算法。allAttributes 扩展由具体节点提供；ObjectHash 本次定义见[对应边界](#object-hash-aggregate-definition) |
| 分区/排序 trait 组成 | BaseAggregateExec 模板默认只有分区保留；Sort 线性组成 PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>，只有一份树和 AliasAware 缓存。Sort 的 requiredChildOrdering 为各 grouping 的 ASC/NULLS FIRST，输出排序经结果别名投影；丢失保证仍保留原宽度 Unknown，而非 Gather |
| toSortAggregate / 复制 | 保留所有公共字段及 child；C++ 工厂桥接只解决前置声明/trait 组成，捕获的别名投影配置也随复制保留。表达式字段按构造声明顺序收集/重写，序列边界、optional 与标量参数参加结构身份 |

Scala 构造期间的 buffer val 通过实例级 call_once 在首次访问时形成不可变快照，避免 C++ 基类构造调用尚未建立的虚方法；新复制节点有独立快照。SortOrder 当前生成规划要求，原生排序定型与实际引擎算法约束仍由后续准备/backend 接线完成。isStreaming/numShufflePartitions 字段保留；空键/None 仍沿公共分支，非空键的有状态流分布明确拒绝，缺 partitions 保留源错误约束。StatefulOperatorPartitioning/流式状态存储不属于既定批处理迁移范围。

JVM AggregateCodegenSupport、SortBasedAggregationIterator、MutableProjection、UnsafeRow 与本地 spill/fallback 没有移植；这些是既定 DuckDB 计算责任。SortAggregate 保永久规划节点及真实 typed backend；未安装 backend 的直接 execute 仍拒绝，已接 native 后端的限定 Partial/Final/Complete 路径见[生产交接](#sort-aggregate-native-handoff-proposal)，该新路径尚未构建或运行验证，不据节点名宣称固定了 DuckDB 的本地排序聚合算法。全局空输入的默认聚合值、实际状态 combine/finalize、内存/spill、表/Shuffle 输入输出和跨实例恢复尚无本模块执行证据。

实际核读的上游测试包括 `PlannerSuite.scala` 的聚合别名不增加 shuffle/sort、`DataFrameAggregateSuite.scala` 的 SPARK-31620 函数含子查询复制后 buffer 身份；C++ [spark_aggregate_exec](../../modules/query/execution/tests/aggregate_exec_test.cpp)覆盖对应**规划合同**：三种分布、必要单分区边界、混合 mode 输入列替换、结构 diff/contains、别名属性投影、排序要求、已有 ValidateRequirements 消费、toSort/clone/表达式改写、无函数分组计划跨 ExprId/别名显示名的规范化、解释及未安装执行 backend 的拒绝。夹具仅描述函数/输入元信息，不模拟聚合计算；没有执行这些上游 SQL、Subquery 重写链或 JVM suite。

### 后续分阶段聚合依赖

实际核读固定 `SparkStrategies.scala::Aggregation` 和 `AggUtils.scala` 的批处理正文。普通聚合是 Partial→Final；单 DISTINCT 集合为扩展分组 Partial→PartialMerge→混合 merge/DISTINCT Partial→Final。FILTER 只在 Partial/Complete 适用；merge/final 必须移除。原生 Hash/排序能力不能由 Spark UnsafeRow / TypedImperativeAggregate 的资格条件推定。原生稳定性/异常/顺序事实及状态恢复证据见[原生聚合前置](planning-kernel.md#native-aggregate-facts)；状态导出不充当 Hash 或 DISTINCT 全局去重资格。[Aggregation 批处理策略](#aggregation-strategy)已交接提取器和 AggUtils；接下来仍须补 Hash/ObjectHash 的适用描述与原生能力、AggUtils 的原生实现选择接线、浮点 grouping/DISTINCT 后端适配及 RewriteDistinctAggregates 生产前置批次和完整 Task backend；批处理入口调用的 session-window helper 必须单独处理，不能忽略后声称完整迁移。流式/Python 执行不迁成本地 C++ 计算器。

<a id="agg-utils-batch"></a>
## AggUtils 批处理分阶段编排

固定 Spark 4.0.1 `execution/aggregate/AggUtils.scala` 的 `planAggregateWithoutDistinct`、`planAggregateWithOneDistinct`、`mayRemoveAggFilters` 全文已实际核读。[接口](../../modules/query/execution/include/lemo/execution/aggregate/agg_utils.hpp)与[实现](../../modules/query/execution/src/aggregate/agg_utils.cpp)移植这两个批处理计划构造路径及 FILTER 分 mode 处理，归 lemo_spark_execution；使用永久 SparkPlan、AggregateFunction/AggregateExpression、NamedExpression/ExprId 和 canonicalization，不经过旧小型 LP 或 DuckDB 全局关系规划。

记 G 为 grouping attributes、D 为 normalized DISTINCT attributes，N 为非 DISTINCT 函数。源码字段布局保持如下：

| 阶段 | 分布要求 / 分组 | aggregateAttributes | offset / 输出 |
|---|---|---|---|
| 普通 Partial | None / 原 grouping expressions | 函数 aggBufferAttributes 展开 | 0 / G + inputAggBufferAttributes |
| 普通 Final | Some(G) / G | 函数 resultAttribute | \|G\| / 原 resultExpressions |
| 单 DISTINCT Partial | None / 原 grouping + normalized D | N 的 resultAttribute，**不是普通 Partial 的 buffer attributes** | 0 / G+D+N input buffers |
| PartialMerge | Some(G+D) / G+D | N 的 resultAttribute | \|G+D\| / G+D+N input buffers |
| 混合 PartialMerge / DISTINCT Partial | None / G | N resultAttributes + 原 DISTINCT resultAttributes | \|G+D\| / G+N input buffers+新 DISTINCT input buffers |
| Final | Some(G) / G | N resultAttributes + 原 DISTINCT resultAttributes | \|G\| / 原 resultExpressions |

普通函数按 mode 复制时保留 resultId；DISTINCT 改写后的 Partial/Final wrapper 分别获得 fresh resultId，但 aggregateAttributes 特意绑定原 DISTINCT resultAttribute。该差别不能统一成“所有阶段沿用同一个 wrapper id”。DISTINCT 参数通过 canonicalized 表达式的结构 map 替换为已计算属性，重复 key 最后值覆盖，保留函数自己的参数顺序；常量参数不会因为不在 lookup 中而被另行删掉。各层 FILTER 只在 Partial/Complete 保留，PartialMerge/Final 移除。新 wrapper 的 isDistinct 保留源解释身份，不能据此在状态 Final 中再次对部分状态作 DISTINCT；后端须按 mode、输入域及原状态合同执行。

### 本地实现选择与前置条件

原 `createAggregate` 内基于 UnsafeRow/TypedImperativeAggregate 的 Hash/ObjectHash/Sort 资格不直接移为 DuckDB 能力。C++ `NodeFactory` 是**显式且必需**的后端选择接缝；`AggregateExecRequest` 仅把源构造字段分组为 C++ 命名实参，不是新 LP/PP 节点、Task 协议或状态格式。它逐层接收完整分布、grouping/aggregate/result 表达式、属性、offset 与 child；没有默认 Hash/Sort、Gather 或旧 Planner 回退。空 factory 或返回空计划明确报错。生产资格判定和完整 Task 聚合实现尚未接线，不能据测试 factory 选择 Sort 就宣称已能选择/执行本地排序聚合。

当前 API 是既定上游优化/策略后的低层路径，调用方仍须完成 DISTINCT 集合归一化、移除 foldable lookup 参数、浮点语义规范化及多集合重写。实际核读固定 `RewriteDistinctAggregates.scala::mustRewrite`：带 FILTER 的 DISTINCT，以及无 grouping 且存在全 foldable 参数的 DISTINCT，必须先重写；直接走四层路径会丢过滤或在空输入上出错。这两种输入在构造任何阶段前明确拒绝，要求先由[RewriteDistinctAggregates](catalyst-rules.md#rewrite-distinct-aggregates)默认装配和原生消费者完成重写（本轮源码已接，未运行）；withDistinct 列表中出现非 DISTINCT、属性映射长度不符也报错，不生成误导计划。该拒绝不是 Gather fallback。session-window 按 `SessionWindow.marker = "spark.sessionWindow"` 的 metadata **存在性**检查，标记值 false 也不忽略；MergingSessions 和 UpdatingSessions 已有[定义节点](#merging-sessions-definition)，两者实际执行及 AggUtils session 阶段接线仍未完成，因此继续明确拒绝。streaming、Python 和 Spark testing-only 本地算法强制开关未纳入本增量。

[spark_agg_utils](../../modules/query/execution/tests/agg_utils_test.cpp) 采用真实永久 SortAggregateExec 描述及 PlanLater 输入，逐字段覆盖两层/四层、局部与必要全局收尾、展开分布键、两状态字段布局、FILTER、fresh/original 结果身份、复杂/cosmetic/重复 DISTINCT key、同一 DISTINCT 集合的参数重排、常量保留、原树不变和拒绝边界。函数夹具只提供状态元信息，不计算 COUNT/SUM；未运行数据或将结构通过视为 SQL 执行通过。上游依据包括 `PlannerSuite.scala` 的两层/四层及相同 DISTINCT 集合不 Expand 用例，内部 offset/身份断言另外直接来自已读实现；上游 JVM suite 未执行。[RewriteDistinctAggregates](catalyst-rules.md#rewrite-distinct-aggregates)已有独立规则与调用交接验证；下述批处理 Aggregation 策略和原生 Max/First/Count/Sum 描述已有交接验证；生产优化批次、实现选择与 Task backend、最终 SQL/恢复验收仍待完成。

<a id="aggregation-strategy"></a>
## Aggregation 批处理策略

[Aggregation](../../modules/query/execution/include/lemo/execution/spark_strategies.hpp)及[实现](../../modules/query/execution/src/spark_strategies.cpp)对应固定 Spark 4.0.1 `SparkStrategies.scala::Aggregation` 的批处理关系分支。实际核读该分支全文、`NormalizeFloatingNumbers.scala` 全文，以及 `SQLQuerySuite.scala` / `AggregationQuerySuite.scala` 中同一 DISTINCT 参数集合与普通聚合混合用例；上游 suite 未运行。策略消费真实 PhysicalAggregation，按 isDistinct 稳定分组，先对非 foldable 参数构造 ExpressionSet 并检查集合唯一，再取首个 DISTINCT 函数的非 foldable 参数，剥 SortOrder 后用于 AggUtils lookup。不同参数集合未先重写时在生成物理节点前报错；不降为单 Task。

分组键与 DISTINCT 键均经过必需的 NormalizeKey 接缝，没有默认 identity。固定源码解释其 NormalizeNaNAndZero 是为 UnsafeRow 的二进制比较服务；本项目不能把它移为自制 DuckDB 值计算。后端提供者须证明其 equality/hash 与分布键相容，[原生键准备](planning-kernel.md#native-grouping-keys)已验证浮点/嵌套键及 collation 的代表值要求；永久 Aggregate 的代表值适配已有局部验证；默认 native 策略提供者已在 PhysicalAggregation 提取前接入必要语义准备，本轮生产消费者接线仅源码、未编译或运行。接缝拒绝缺失、未解析及改变精确类型/嵌套 annotations 的结果。若规范化返回非 NamedExpression，grouping Alias 保留源 name/ExprId，DISTINCT Alias 保留源名但分配 fresh ExprId，保持源码区别。

无 DISTINCT 调用 AggUtils 两层路径；一个 DISTINCT 集合调用四层路径；仅提取的 child 由 PlanLater 延迟规划。NodeFactory 仍必须显式提供；策略不添加 Exchange、Gather 或强制普通算子物化。Python/JVM 聚合分支不在当前后端覆盖中，默认策略序列、生产 key 适配、实现选择、完整 Task lowering 仍待接通。

[spark_agg_utils](../../modules/query/execution/tests/agg_utils_test.cpp) 验证策略与真实提取器/编排/永久物理节点交接、分组与全局要求、多集合拒绝、非聚合不消费和 Alias 身份。[catalyst_native_aggregate](../../modules/engine/duckdb/tests/native_aggregate_function_test.cpp) 进一步用真实 Count/Sum 定义交接四层路径，并将多 DISTINCT 重写后的外层交接两层路径；各 phase 保留已解析的原生定义。测试显式选择 SortAggregate 描述和整数 identity key provider，只证明规划交接；不能视作完整重写树执行、生产本地算法选择或分布式 SQL 已完成。

<a id="native-aggregate-phase"></a>
## 原生聚合阶段编译

[compile_native_aggregate_phase](../../modules/query/spark_task/include/lemo/spark_task/aggregate.hpp)及[实现](../../modules/query/spark_task/src/aggregate.cpp)消费已规划的 AggregateExecRequest 构造字段、原生 child 和整个 Task 分配的表索引，构造完整的原生 LogicalAggregate/Projection 树。源码归独立 lemo_spark_task，单向依赖 lemo_spark_execution 与 lemo_catalyst_duckdb；规划基础库不依赖该后端。该 helper 不新增另一种计划节点、数据 codec、调度阶段或全局规划权威，不在普通本地节点间强制物化。

实际核读固定 Spark 4.0.1 `AggregationIterator.scala` 全文以及 `SortAggregateExec.scala::doExecute`。保留 source mode 两族：仅 Partial/PartialMerge 或仅 Final/Complete，空函数列表合法；不能跨族混用。merge 输入属性按 BaseAggregateExec 替换 child 尾部 buffer 身份，实际状态列从 initialInputBufferOffset 按 merge 函数顺序读取；raw-update 函数不消耗这一 offset。原生 AggregateFunction 的每个 state 是一个完整引擎列，不能按 Spark 内部缓冲字段数解码。普通参数及 FILTER 通过永久 scalar compiler 绑定到原生 child，保留派生参数。

| Mode | 原生聚合 / 阶段结果 |
|---|---|
| Partial | 原始冻结函数 EXPORT_STATE，应用原始 FILTER，输出 grouping + 原生状态 |
| PartialMerge | combine_aggr(state)，保持完整 state 身份，不 finalize |
| Final | combine_aggr(state) 后用原生 finalize 生成值 |
| Complete | 原始冻结函数直接生成值，应用原始 FILTER |

实际核读固定 DuckDB v2.0.0 `aggregate_export.cpp` 的 ExportAggregateFunction::Bind/SetStateExport、CombineAggrBind/Update/Finalize 及 finalize 路径，并复核 `test_combine_aggr.test` / `count_export_state.test` 的空及 NULL state 约束。全部 init/update/import/combine/finalize/清理仍由 DuckDB 执行。merge FILTER 必须已由 AggUtils 移除，残留时明确报错。Partial 系依 source 按位置输出状态，不把 resultExpressions 内的 input-buffer 属性当原始行求值；Final/Complete 的结果投影使用 groupingAttributes + **aggregateAttributes**，不擅自改用 fresh wrapper resultAttribute；grouping-only 执行 resultExpressions。

DISTINCT 标记依 source 不在该内核重新去重，但入口只在调用方显式声明 PreparedByPlanner 时接受该标记；未准备的 DISTINCT 明确拒绝。该声明不是去重证明，whole-Task planner 仍须验证来自 AggUtils/必要重写的输入域和物理分布。NativeAggregateIndexes 来自整个 Task 的唯一分配者；helper 检查其相互不同，不自行设立分配器，调用者保证不与 child 子树碰撞。输入宽度/精确类型、状态身份/offset、结果宽度/类型都检查；同状态类型的列位置正确性仍由上游布局合同负责，不能仅凭相同类型证明列可以交换。

[spark_native_aggregate](../../modules/engine/duckdb/tests/spark_aggregate_phase_test.cpp) 由真实 AggUtils 请求逐阶段构造原生树并执行，覆盖普通两层、单 DISTINCT 四层的 PartialMerge/Partial、Final/Complete 混合、原结果属性与 fresh wrapper 身份区别、global/grouped 空输入、grouping-only 结果投影、offset/不同状态身份及未准备 DISTINCT/非法 mode 拒绝；另执行真实永久 LP→PhysicalAggregation→Aggregation→AggUtils→原生阶段编译交接。SQL 仅用于夹具输入。阶段测试在一个本地原生树中组成，不构成跨 Task/Worker 分区、Shuffle、失败恢复、物理 SortAggregate 输出排序或生产 whole-Task 执行证明。SortAggregate.execute 及默认生产入口仍未接通该 helper，不能据本节将完整 Task backend 标为完成。

<a id="native-unary-operators"></a>
规划图迁移分支已完整适配原spark_native_aggregate注册夹具：AggUtils/真实Aggregation共用受管Backend，阶段观察保实际SortAggregateExec Member，编译前在同owner从实际节点读回Request；不在native回调容器持有长期Borrow。原9处check、5处rejects及全部字符串预期保持，包括普通两阶段、DISTINCT四阶段、global/grouped空域、Complete混合及offset/状态身份拒绝。未改产品聚合phase与状态合同；collector3fe3b2921的剩余原生消费者四项记录四项构建及实际执行全部通过，原phase/empty/offset/状态身份场景保持；新独立审查未执行，不替代跨Task聚合恢复验收。

## ProjectExec / FilterExec / SortExec 与原生连续树

[ProjectExec / FilterExec](../../modules/query/execution/include/lemo/execution/basic_physical_operators.hpp)及[实现](../../modules/query/execution/src/basic_physical_operators.cpp)对应固定 Spark 4.0.1 `basicPhysicalOperators.scala`；[SortExec](../../modules/query/execution/include/lemo/execution/sort_exec.hpp)及[实现](../../modules/query/execution/src/sort_exec.cpp)对应 `SortExec.scala`。实际核读各类全文、PredicateHelper 的 isNullIntolerant/outputWithNullability、SortSuite 的基本/NULL 排序，以及 DataFrameSuite 的 SPARK-17957 和 PlannerSuite 的 Project 别名/Shuffle 用例。上游 JVM suite 未执行。

Project 保留 projectList/child 及 output=toAttribute，用与 SortAggregate 相同的 C++ trait 线性组合维持唯一 AliasAware 状态，投影 child 的分区与排序保证；删掉键时只忘记保证，保留分区数，不降为单分区。usedInputs 按源 ExprId 出现次数保留重复引用元信息；该方法不充当 DuckDB 求值安排。Filter 只从顶层 AND 拆出的 IsNotNull 提取事实：孩子必须自身 nullIntolerant 且所有孩子递归成立，引用须属于 child.outputSet，按 ExprId 收紧相应 nullable，其他输出元信息/顺序保留；OR、Coalesce 等不能据根 nullable 推导所有引用非空。Filter 保留 child 的分区/排序。

原生 RDD 的所有 Filter 在共享 narrow 输入资格中逐位置核对上述 NULL 强化，不按叶子或 SQL 形状分派防线。AttributeSeq 只绑定同 ExprId 的首槽；其他 nullable 槽被一并声明为非 NULL 时，须由实际父 RDD 证明与首槽取同一个输入位置，否则在 backend 创建时拒绝。证明仅识别实际 Project 中剥去 Alias 后的直接 AttributeReference 的绑定 ordinal 相同，以及 Filter/Sort/BaseLimit/Coalesce 的原位置透传；每次从实际 owner 重新推导，不保存跨 clone 的凭证，不以 ExprId 或一般表达式等价推定 Union/Expand 的独立槽值相等。没有 NULL 强化的重复引用、仅首槽需强化及已有上述同槽证明的重复投影保持合法；既有 cutoff、分区域和输出布局校验仍分别执行。共享防线覆盖 Union 经 Coalesce 后的 Filter，不再依赖 find_native_union_input 能否穿过分组边界。新增/调整断言见 [native_union_rdd](../../modules/engine/duckdb/tests/native_union_rdd_test.cpp) 与 [native_window_rdd](../../modules/engine/duckdb/tests/native_window_rdd_test.cpp)，本次仅静态核对，未编译、未运行；不据此宣称错误结果已复现或所有输入组合已验收。

Sort 保存 sortOrder/global/child/testSpillFrequency。输出字段及分区不变，outputOrdering 为 sortOrder；global 的 requiredChildDistribution 是 OrderedDistribution，local 为 UnspecifiedDistribution。复制与表达式改写保留所有构造字段和具体表达式类型。JVM CodegenSupport/GeneratedPredicate、UnsafeExternalRowSorter/radix-prefix、指标和 spill/fallback 不迁为 C++计算；这些节点直接 RDD execute 仍明确要求完整 DuckDB Task backend，不能据永久描述宣称生产执行已接通。

[compile_native_project/filter/sort](../../modules/query/spark_task/include/lemo/spark_task/unary.hpp)及[实现](../../modules/query/spark_task/src/unary.cpp)归 lemo_spark_task，消费上述节点和其精确 child 原生树，检查输入宽度/类型，复用永久标量编译及原生排序 key 绑定，生成连续 LogicalProjection/LogicalFilter/LogicalOrder。准备及执行依据固定 DuckDB v2.0.0 的 logical_projection.cpp、physical_projection.cpp、plan_projection.cpp / plan_filter.cpp / plan_order.cpp；内存与排序 spill 仍归引擎。普通节点间无强制导出、导入或物化。Project 表索引由 whole-Task 唯一分配者提供，helper 不自设分配器。

原生 Filter 仅保留 TRUE，FALSE/NULL 均过滤。Sort 在构造本地排序前检查 child 已满足声明的分布；不能在 Task 内补 Exchange 或把 global 偷换成单点排序。正数 testSpillFrequency 请求明确拒绝，不能把保存源字段当作 DuckDB 强制 spill 已实现。输入子树与物理 child 的真实对应关系、完整绑定环境、全局范围分区布局与跨 Task 排序仍是上游及 whole-Task builder 的合同。

[spark_native_unary](../../modules/engine/duckdb/tests/spark_unary_test.cpp) 执行真实连续 Project→Filter→Sort，检查别名绑定、FALSE/NULL 谓词、四种 ASC/DESC×NULL FIRST/LAST、已有 SinglePartition 证明的 global Sort、未满足 OrderedDistribution 拒绝、强制 spill 钩子拒绝。元信息测试覆盖 Project 别名/丢键属性、Filter 非空正反例、原生 Cast 链与 OR 边界、复制字段；零列 Project 以真实下游原生 CountStar 验证保留 4 行。测试输入 SQL 仅创建夹具；没有真实多分区 global Sort、spill、非确定性表达式求值次数或生产 Worker 证据。全树 Task lowering、默认物理策略/EnsureRequirements 和运行入口仍待闭合。

<a id="native-task-region"></a>
规划图迁移分支已完整适配原spark_native_unary注册夹具：输入/策略/Planner保实际Member与属性，Sort/Hash后端均为同owner显式角色，Hash观察保存实际PP节点并从该节点读回原请求字段，不在native vector长期持Borrow；native资格仍取同一受控Connection。原55处check、15处rejects与全部字符串预期保留，包括IN/InSet、无额外Sort、NULL/重复/FILTER、Partial/Final→Complete、准备开关对照、原边界身份/索引/资格失败及collation代表值；未改产品Unary/聚合机制；collector b8cb9390e的Unary/Limit/Scan集中记录三项构建及原完整场景均通过，含准备规则开关、真实聚合/IN/InSet/NULL行袋及资格/边界拒绝。新独立审查未执行，不等于完整默认准备族或分布式恢复验收。

## 封闭 Task 区域编译

[compile_native_task_region](../../modules/query/spark_task/include/lemo/spark_task/region.hpp)及[实现](../../modules/query/spark_task/src/region.cpp)在 lemo_spark_task 中消费永久 SparkPlan 及显式 Task 输入绑定，递归组合已移植的 Project/Filter/Sort/SortAggregate、[HashAggregate](#hash-aggregate-exec)、Expand 及[普通原生 Join](#native-shuffled-join)。它只构造一棵 DuckDB 原生树，不选择任务数/Exchange/Attempt，不执行用户 SQL、不搬运行数据、不在普通算子间添加导出导入/物化。其作用是后端 lowering，不能用作另一套 LP/PP 或全局关系规划入口。

输入边界由 Stage/Task 所有者按**物理对象身份**指定；provider 为扫描/Shuffle 输入构造新的原生子树，必须保留边界布局和已声明的分布/排序，不能作为未知算子的整段 SQL fallback。相等但不同实例不会误命中。重复绑定、未使用绑定、空 provider、布局/类型不符明确拒绝；PlanLater 无论是否有绑定都拒绝。未绑定的未知节点报告具体算子，不包单点区域。当前内部算子还支持 [Expand](#expand-basic-operators)，其余节点须按模块补齐。

区域在显式输入边界停止，不遍历边界外已经物化的生产者。内部节点复用既有 ValidateRequirements 的单节点检查；新公开的 validate_node 仅暴露相同源码合同，原 full validate 的递归语义不变。分布/排序未准备时失败，不在 Task 内运行 EnsureRequirements 或补 Gather。每个输入 occurrence 必须构造独立原生树；整个 Task 的索引分配回调与原生输入子树纳入统一碰撞登记，provider 预留的索引仅供本次 provider 使用，既有 native binder 索引也须无冲突。

SortAggregate 输出排序有明确后端差异：固定 Spark 4.0.1 `SortBasedAggregationIterator.scala` 全文按有序输入连续分组并输出，固定 DuckDB v2.0.0 `plan_aggregate.cpp` 可能选择 partitioned/perfect/hash aggregate。区域 lowering 因而在聚合之后按该永久节点实际声明的 outputOrdering 构造原生 LogicalOrder，使用原生排序绑定；不把输入有序误当哈希输出有序。键已从输出裁掉而排序合同为空时不额外排序。该操作在同一 Task 内，没有新 Shuffle；额外本地排序成本未测量，不能声称性能等价。

[spark_native_unary](../../modules/engine/duckdb/tests/spark_unary_test.cpp) 进一步执行真实 LP→SparkPlanner 的聚合策略及 PlanLater 替换→SortAggregate 两阶段→封闭区域→DuckDB，验证有序分组结果，并验证自动组合 Project/Filter/Sort、单次显式输入构造、对象身份错配、未知内部节点、PlanLater、分布未满足、索引碰撞、重复/未使用输入及 provider 共用分配器；另以边界外故意未满足要求的生产者夹具，验证区域消费显式物化输入而不递归重跑生产者。输入 SQL 只生成测试原生来源；测试使用满足声明的本地输入性质，不能外推真实多 Worker/Shuffle。生产 Scan/Shuffle provider、Task 信封与冻结环境、输出写入、Worker/RDD 安装、失败恢复及其余算子仍待接通；本节不是整个 Task backend 已完成的证明。

<a id="native-state-boundary-input"></a>
### Task 输入代理的原生状态身份

[compile_native_boundary_input](../../modules/query/spark_task/src/input.cpp)沿现有输入签名，在注册metadata source前按实际永久PP输出和positional mapping恢复完整native类型。每列先验证实际native类型经原[native_boundary_storage_type](../../modules/query/native_fragment/src/state.cpp)得到的carrier与wire schema相符，并保留NULL资格；重复映射必须具有相同完整native类型，private列另比较原serialized类型身份。不同函数/参数的state即使storage carrier相同也不能互换，不通过去alias、BLOB cast或函数显示名模拟状态。

含private/state列时mapping须覆盖完整source布局，允许重排/重复；缺列明确拒绝，storage schema不能推测未映射state的身份。普通Scan的局部/重复映射仍沿原入口。所有资格检查在register前完成，失败不发布半个source定义。公共API、Task协议和既有payload格式未变；原payload携带完整native types，finalize/task_sources按carrier复验，Worker仍由原NativeBoundaryDecoder校验完整metadata并交DuckDB combine/finalize，没有新row/value serde、计算器或IO权威。

固定Spark 4.0.1 `AggUtils.scala:69–120,126–172`与`BaseAggregateExec.scala:51–76,96–114`是Partial输出buffer身份/Final merge输入的依据；本地执行适配核固定DuckDB v2.0.0 `ExportAggregateFunction::Bind`、`BindAggregateStateInternal`、`CombineAggrBind`及原combine/bind-data测试。保留DuckDB opaque state/full serialized type和原native boundary adapter，不搬Spark UnsafeRow/Tungsten计算。[native_boundary_input_test](../../modules/engine/duckdb/tests/native_boundary_input_test.cpp)定义普通/state混列、同carrier不同COUNT状态冲突、完整重排/重复、错carrier/nullable/foreign Binder/缺覆盖拒绝、失败后同port合法注册，以及producer销毁后新DB的payload恢复/批次metadata解码/Final combine与独立SQL袋结果（group/global×空/非空）。最终输入单项通过，复用六项选择中的其余五项；首轮SDK夹具编译、负例错误文字及2.0异步扫描返回标记已在同包修正，产品实现未因夹具失败放宽校验。6d18fa2e固定快照独立静态审查未发现可操作问题（未自行运行测试）。该夹具不读写Parquet或调度Worker，不证明聚合RDD、EP或PG聚合已接通。

<a id="hash-aggregate-exec"></a>
## HashAggregateExec 与原生资格

[HashAggregateExec](../../modules/query/execution/include/lemo/execution/aggregate/hash_aggregate_exec.hpp)及[实现](../../modules/query/execution/src/aggregate/hash_aggregate_exec.cpp)承接固定 Spark 4.0.1 `HashAggregateExec.scala` 的九个构造字段、BaseAggregateExec 分布/状态合同、字段复制与 Explain 描述。实际核读其公开构造、allAttributes、doExecute 空输入分支、普通 Explain、withNewChildInternal，以及 `AggregateCodegenSupport` 继承角色、`Aggregate.supportsHashAggregate` 与 `AggUtils.createAggregate` 选择正文；JVM hash/codegen 内核只做导航，未迁入本项目。相关上游证据读取 PlannerSuite 的 Hash/别名用例和 ReplaceHashWithSortAggSuite 的描述转换及结果比较；上游 suite 未运行。

Hash 使用默认 BaseAggregateExec 分区保持基类，不混入排序保持：不要求 child 排序，也不声明 outputOrdering。all_attributes 严格按 source 拼接 child.output、aggBufferAttributes、aggregateAttributes 和**全部函数**的 inputAggBufferAttributes。Source Hash-to-Sort 描述转换沿用公共 Base helper；这不是已经实现 ReplaceHashWithSortAgg 优化规则或内存不足时的排序 fallback。

源构造器的 UnsafeRow buffer mutable / grouping binary-stable 资格在本后端由 [qualify_native_hash_aggregate](../../modules/query/spark_task/src/aggregate.cpp)提供原生事实：实际原生比较/collation/hash 资格、已冻结原生函数恢复与 combine、opaque AGGREGATE_STATE 缓冲。不可变 HashAggregateSupport 只保存 grouping/buffer AnnotatedType、固定 engine build/dialect 和资格结果，不持有 Connection、函数指针或状态值。节点构造和复制要求事实与实际类型/annotations 匹配；Task 区域编译在当前上下文重新资格对照。类型/环境改变明确要求重绑或重规划，不回退 Gather 或旧 Planner。全 BindingEnvironment 尚未闭合，资格也不证明整个计划、DISTINCT 域或跨 Worker 布局合法。

批处理 HashAggregate 在 [QueryExecution](../../modules/query/execution/src/query_execution.cpp) 核对单输入和实际子节点分布，再由 [NativeAggregatePhaseBinding](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp) 校验具体阶段。单 DISTINCT 键集合沿 AggUtils 四阶段处理，局部键阶段保留普通聚合状态，跨分区合并阶段证明完整键已全局去重，混合阶段分别合并普通状态和更新 DISTINCT 状态，Final 消费对应的 Partial 状态。绑定验明实际生产者、键和状态身份后才编译 Task。片段分类将 DuckDB 的状态导出和已绑定、输入输出状态类型一致的单参数 `system.main.combine_aggr` 都识别为中间状态计算。是否已完成去重及分布是否满足要求，仍由实际 RDD 绑定证明。

带 collation 的原始 group 必须先经过已有必要 LP 键/代表值适配。准备后键在后续 PartialMerge/Final 属性中可能仍带 collation 类型标记，不能凭类型当作原始列；资格沿永久 PP 的分组/Project ExprId 及身份保持的 unary 输出追溯准备事实，名称或同物理类型不构成证明。原始未准备键拒绝；已准备的跨 phase 属性接受，完整函数定义仍由标量/聚合恢复验证。

区域编译复用相同原生 Partial/PartialMerge/Final/Complete 机制；Hash 不附加 Sort，SortAggregate 仍兑现其实际排序合同。原生算法、内存、spill 与错误清理归 DuckDB；没有迁入 UnsafeFixedWidthAggregationMap、TungstenAggregationIterator、JVM metrics、controlled fallback、forceSort/forceObjectHash 或 ObjectHash 选择机制。当前只有显式规划 factory 的资格与运行证据，默认生产实现选择/SQLConf 及相关优化规则仍待迁入。

[spark_native_unary](../../modules/engine/duckdb/tests/spark_unary_test.cpp) 通过真实 LP→SparkPlanner/AggUtils→Hash 两阶段→封闭区域→DuckDB 执行无序输入分组，检查原生树无额外 Order、全局/分组空输入、allAttributes、复制/canonicalization、资格过期/类型改写拒绝、三分区别名属性及 Hash-to-Sort 描述转换。还以固定 threads=1 验证准备后的 nocase 键合组并保留 Z 原值，原始未准备键拒绝。该本地 fixture 不证明性能收益、native fallback/spill、真实多分区 Shuffle/Worker 或默认生产入口已接通。

<a id="expand-basic-operators"></a>
## ExpandExec 与 BasicOperators 已支持分支

[ExpandExec](../../modules/query/execution/include/lemo/execution/expand_exec.hpp)及[实现](../../modules/query/execution/src/expand_exec.cpp)按固定 Spark 4.0.1 `ExpandExec.scala` 全文移植 projections/output/child、仅来自 projections 的 references、嵌套字段复制及 needCopyResult 元信息。outputPartitioning 严格为 UnknownPartitioning(0)，outputOrdering 为空；这里的 0 是未知分区数标记，不是零 Task，也不把 child 的 SinglePartition 冒充为展开后的已证明分布。JVM UnsafeProjection/codegen/sameOutput 计算及指标不迁成 C++ evaluator。

[BasicOperators](../../modules/query/execution/include/lemo/execution/spark_strategies.hpp)及[实现](../../modules/query/execution/src/spark_strategies.cpp)接入固定 `SparkStrategies.scala::BasicOperators` 的 Sort/Project/Filter/Expand 四个关系分支，每个仅按原字段构造对应永久节点并 planLater(child)。Distinct、Intersect/Except、ResolvedHint 和非 streaming Deduplicate 保留应先经过优化器降低的错误边界；其余未移植分支返回无候选，不转换成整段单 Task SQL。该策略由当前 SparkPlanner 默认序列消费；实际执行仍受 QueryExecution/native backend 的逐项资格约束，不能据四分支宣称完整 batch 或 streaming backend 已迁入。

[compile_native_expand](../../modules/query/spark_task/include/lemo/spark_task/expand.hpp)及[实现](../../modules/query/spark_task/src/expand.cpp)以原生 struct_pack/list_value、LogicalUnnest 和 struct_extract_at Projection 构造连续树；输入只编译一次，所有行生成、NULL 及值计算由 DuckDB 执行。实际核读固定 DuckDB v2.0.0 LogicalUnnest 的绑定/类型输出及 plan_unnest.cpp 的 PhysicalUnnest 接线；引擎内核没有复制为 C++行循环。零列但非空投影集合用原生常量 list 作为内部 UNNEST 行载体，再丢弃载体列，外部保持零列 Schema，不暴露假列或新增物化。输入/投影/输出宽度、原生精确类型及 annotations 检查，索引使用 whole-Task 分配域。

空 projections 集合目前明确拒绝：固定 Spark 的 iterator 在非空输入下会访问 groups(0)，而 codegen 的零次循环行为不同，不能据一个路径推定完整合同。该限制不影响 DISTINCT 重写生成的非空集合。结果行序不承诺；非确定性求值次数、错误惰性及性能未作通用验证。

Expand 可改变同一输出位置的值，准备键资格不能套普通 unary 透传。Hash 资格对匹配输出位置逐个检查全部投影：直接 NULL 可保留该域，所有其他表达式都须可追溯为已准备键；混入原始列拒绝。普通透传仅识别 Filter/Sort/Exchange。ReusedExchange 为专用 child/ExprId 映射的 leaf，准备事实透传尚未接通，不能将它当普通 unary。资格仍不代替完整计划或数据布局校验。

实际读取 `RewriteDistinctAggregatesSuite.scala` 的 multiple distinct groups、混合普通聚合及三域 Expand 结构用例。[spark_native_expand](../../modules/engine/duckdb/tests/spark_expand_test.cpp)执行普通两投影、NULL 域、全 NULL 投影、空输入、零列三投影的 CountStar=9、复制/references、空集合拒绝及准备/原始键混合资格；还验证真实 LP Project/Filter/Sort→BasicOperators→区域执行，以及真实多 DISTINCT rewrite→SparkPlanner/Hash/Expand 和展开九行。未准备的 DISTINCT 物理树仍因 requirements 不满足而拒绝；接入[普通 EnsureRequirements](#ensure-requirements)后，真实多 DISTINCT 物理树通过完整 ValidateRequirements：键控 Shuffle 保持 7 分区，只有最终全局聚合使用必要 SinglePartition。实际 Exchange/Stage 输入输出未接通，原生封闭区域仍拒绝未绑定 Exchange，不能据计划准备或展开成功宣称全局去重数据执行完成。完整多 DISTINCT 的生产数据执行仍待接通。

<a id="shuffle-exchange-plan"></a>
规划图迁移分支已适配原spark_native_expand注册夹具：输入/策略/Planner持真实Member，原max/first/equality绑定显式捕获受控Connection与实际输入属性，Aggregation由同一受管Backend构造原HashAggregateExec与native资格，未建立第二套聚合状态。原19处check、6处rejects及全部字符串预期保持，覆盖空/零列Expand行袋、prepared key/NULL证明、多DISTINCT原Rewrite到Expand、真实七桶Shuffle及仅最终Single Gather。未改产品Expand/Distinct/Shuffle机制；collector1ea3bd1d5的分布属性/Expand集中记录两项构建及原场景执行均通过，包括原生Expand行袋、prepared key资格、真实多DISTINCT到Expand和七桶/单Gather交接。新独立审查未执行，不作为完整聚合Task、Stage恢复或PG能力认证。

## ShuffleExchange 永久计划描述

[ShuffleExchangeExec/ShuffleExchangeLike](../../modules/query/execution/include/lemo/execution/exchange/shuffle_exchange_exec.hpp)及[实现](../../modules/query/execution/src/exchange/shuffle_exchange_exec.cpp)按固定 Spark 4.0.1 `ShuffleExchangeExec.scala:188–193,263–264` 移植四个构造字段：outputPartitioning、child、shuffleOrigin、advisoryPartitionSize。保留原继承角色，当前 ShuffleExchangeLike 仅有规划部分；提交、MapOutputStatistics Future、Shuffle ID、实际 mapper/reducer 数、取消及 getShuffleRDD 尚未移植，不能把目标分区数当作运行时实测 reducer 数。

六种 ShuffleOrigin 原样区分必要准备、用户按列/数量重分区、两种 rebalance 和 stateful 要求，不在描述节点内执行合并/拆分。origin 与 advisory 都保留在结构相等、hash、复制和 canonical identity 中；固定 QueryPlan.scala:649–669,684 的默认规范化不会删除这两个非表达式字段。advisory 没有新增本地数值约束。

Partitioning 本身不是 Expression：Hash/Range 按实际 Expression 身份进入 QueryPlan 表达式遍历、改写和 canonicalization；Single/RoundRobin/Unknown/Broadcast 作为不透明字段保留，不能强制转成表达式或丢失分区数。键顺序和重复键影响结构身份。output 沿用 child，outputOrdering 为空，Range 目标也不意味着 Shuffle 输出已经排好序；后续 Sort 仍履行自己的排序要求。普通执行当前明确拒绝，不执行 child，不回退 SinglePartition，也不引入 row serde。

实际核读固定 `ExchangeSuite.scala:100–125` 的 Hash 同结果/不同分区数/重复键/复用断言，以及 `EnsureRequirementsSuite.scala:633–671` 对既有 Exchange 重新协调目标分区数的计划断言；[普通 EnsureRequirements](#ensure-requirements)已消费同一永久描述，KeyGrouped/V2 分支仍待移植；具体 SMJ/SHJ 的普通键重排已有[独立接线](#concrete-shuffled-joins)。上游 runtime prepareShuffleDependency 的支持域与计划构造域不同，构造 Broadcast/Unknown 等描述不证明其可执行。源 async/AQE/取消机制未在本轮移植或验证。

[spark_exchange](../../modules/query/execution/tests/exchange_test.cpp)覆盖四字段、六种 origin、advisory None/0/4096、Hash/Range 树改写、非表达式描述、目标分区数/键顺序/重复键身份、ReusedExchange 等价、排序隔离及缺失后端拒绝；RangeExchange→global Sort 通过现有 ValidateRequirements 的元信息校验。它不证明真实 Shuffle 数据布局、EnsureRequirements 插入/协调、AQE 或生产 Stage/Task 已闭合。

<a id="ensure-requirements"></a>

<a id="native-expand-codec-decision"></a>
### Expand 的版本化 native 执行资格

**状态：来源、空域与组合的源码已成批接入，未编译、未运行测试，尚未验收。** 本节承接 `OP-EXPAND`。Expand 消费真实 immediate-parent 的完整输出，来源包括既有固定 Scan、Range、LocalTable、OneRow、typed Empty 及已认证的计算输出；各来源、P/F、Limit、排序与 Exchange 仍分别经过原资格，不能借 Expand 绕过。保留非空投影组、精确字段类型/注解/NULL 性、确定性与原生不可失败投影；空投影组仍明确拒绝。公开零列结果、任意外部 RDD/V1 provider、非标量存储输出、一般 Range 采样来源、表输出、非确定投影与新聚合函数/阶段不在本项。

执行沿 `ExpandExec::do_execute → typed backend → NativeNarrowPlanningRDD → SQLExecutionRDD → native_rdd_execution → Worker/DuckDB`。OneToOne 依赖保留实际父 Partition 和分区数，不表示行数不变；N 行输入、G 个投影组生成 N×G 行。Expand 继续发布 `UnknownPartitioning(0)` 和空排序，不继承 seed 的 Hash/Range；每个生成槽使用 fresh ValueId，即使 ExprId 相同也不能继承 seed 值身份。Analyzer/Optimizer/QE 按局部节点合同递归，位置、真实 parent、同查询 context/services、完整布局和最终物理要求分别校验。

EP 使用既有 `GeneratorSpec(function="spark_expand", seed=PerSeedRow, partitioned_seed=true)`，输入为完整实际 parent 的 PerPartition cutoff。seed computation、82 body 和后继计算由现有窄依赖/Region 融合成同一个 Task，不新增 Stage、wire 字段、一般 UNNEST、物化、数据 serde 或状态权威。Range/Collection 的分片 recipe 保留在其原计算节点中，不能把来源 flags 塞入82。

[fragment_expand.cpp](../../modules/query/native_fragment/src/fragment_expand.cpp) 的 `format82 / Task93` 仍只证明一个 typed proxy 输入、ordinal-only 封口 Projection、按位置抽取 Projection、单一 LogicalUnnest、非空同类型 builtin list_value/struct_pack 投影组。三个 builtin 按 system/main 原定义核对并重绑私有 bind data；类型、字段索引、确定性及字段 `!CanThrow()` 在编译与 Worker 恢复两端重验。82 不承接 Range/Collection recipe、Sort/Limit、Join、聚合或混合能力本身；这些保留独立原生计算节点。旧 Worker92 仍拒绝82，包含既有 V4 recipe 的总 Region 按实际能力要求 Task99；见 [Task owner](protocols/task.md#native-expand)。

零分区 seed 保留零个 Expand Task；有分区零行仍保留原 Task，由原生 UNNEST 产生零行。非空组的零业务列输出不等于零行：内部82 producer 为每个组生成固定 BIGINT=1 的单字段 STRUCT，只承担行数、不创建 Catalyst Attribute/ExprId。Generator metadata 仅允许规范唯一非 NULL BIGINT RowWitness，不能混 Business/其它角色或继承 seed ValueId。随后普通零业务 Projection 调用 `retain_native_row_domains`，对其真实最终 root 颁发并校验 NativeRowDomainBinding；marker producer 不得冒领该证明。两个既有物理计算仍融合在同一 Task。

默认优化不能把合法零字段投影折成当前来源层不支持的非空零列 LocalTable。通用 `ConvertToLocalRelation` 默认仍按固定 Spark 完整折叠；native profile 通过冻结的结果物化资格保留非空 `Project({})→原 LocalRelation`，空零列及普通非零列仍可物化。它不依赖 Expand 祖先或 SQL 形状，不恢复 ColumnPruning 的保全列特判，也不开放整个非空零列 LocalTable 源。新增真实 QE 断言在 ConvertToLocalRelation 启用下覆盖零列 Expand 后公开投影、COUNTSTAR 及可选准备关闭路径。

直接 RDD 计算沿实际 split/TaskContext 选择原 seed 分片。无源 Region 的唯一 Range/Collection recipe 由 sealed computation 认证原 computation_identity、family 和分区总数，恢复器只用本次局部选择值绑定该节点；不修改共享 payload、固定节点或 Worker wire 语义，也不把外层 range/collection 参数冒充内部 recipe。原固定文件输入仍经同一来源租约读取。Union/Coalesce/Shuffle 等原本要求 Worker EP 的 direct 边界继续保留。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ExpandExec.scala、RDD.scala split 交接，以及 ResolveGroupingAnalyticsSuite、DataFrameAggregateSuite 和 PlannerSuite 的有关断言。固定 DuckDB 2.0.0 的归档 SHA256 仍为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，实际读取 physical_unnest.cpp、execute_function.cpp、expression_executor.cpp、list_value.cpp、struct_pack.cpp、struct_extract.cpp 及 NULL/empty/struct UNNEST 测试。

必要差异：Spark interpreted Expand 可逐行/逐投影拉取，DuckDB 在 UNNEST 输出之前对整个 chunk 计算 list 参数。为不因新接 Limit 提前执行后续会失败/不稳定的投影，本适配仅接确定且原生不可失败的 Expand 字段；不把 no-throw 限制扩大到普通 seed P/F 或整个 Task。所有计算、NULL、内存和 spill 仍归 DuckDB，不移植 JVM iterator/codegen，也不承诺逐表达式求值顺序完全一致。上游测试均未运行。

已补现有低层/真实交接夹具的源码断言：来源与空域矩阵、NULL/重复、生成槽身份、私有 marker/最终 row-domain proof、错类型/ordinal/绑定、非确定/可失败投影拒绝、V4 稀疏分片及重放/owner 回收、默认/关闭可选准备、完整 QE→RDD→EP 交接及原 COUNT。**这些都是待运行断言，不是通过报告；本项没有编译、运行、取消/恢复/AQE 或性能验收结论。**

<a id="native-expand-consumers"></a>
### Expand 的消费者与完整输出 cutoff

确定性 P/F、LocalLimit、已满足 Single/AllTuples 的 GlobalLimit、局部 Sort 及已有 Single/Hash Exchange 消费真实 Expand 完整输出，不能把 Limit/Sort 移进投影组或 seed 原片段。全局排序只有经既有完整分布准备的域可消费；本项不新增 Expand 的一般 Range 采样。collector、聚合及其它节点的原身份/阶段门禁继续独立生效。

`native_expand_input` 仅穿过 P/F，遇到 Sort/Limit 就停止，令分区敏感消费者拥有真实 immediate-parent cutoff；`native_expand_in_local_lineage` 只用于语义资格和既有 COUNT 限制，不用来跨编译边界移动节点。来源、82 body、普通消费者分别编译，再按实际 typed edge 在同 Task 组合。共享 Filter NULL 逐槽证明继续适用，重复 ExprId 不授权强化独立槽的 NULL 性。零列 P/F/Limit/Sort 仍需规范私有 carrier 与 exact-root proof，公开零列结果继续拒绝。

<a id="native-expand-count"></a>
### Expand 后的普通 COUNT 分阶段聚合

**源码已接入，未编译、未运行测试，尚未验收。** 在经本节资格认证的来源→Expand 及局部消费者之上，保留普通 Hash Partial→Hash Shuffle（标量分组键元组）或 Gather（全局）→Final。允许原生 COUNT(*) 与 COUNT(column)，拒绝 DISTINCT、聚合 FILTER、其它聚合函数、SortAggregate 及多层聚合；不宣称完整 GroupingSets 已接通。

Analyzer/Optimizer 限定单层逻辑聚合，复合键只开放实际确定性 P/F→Expand 输入；非 Expand 的多键聚合入口保持原拒绝。QueryExecution 递归检查实际物理节点，backend 与 NativeAggregatePhaseBinding 用冻结原生定义的 `native_count_role` 认证 COUNT 身份，不能凭函数名或 BIGINT 状态认定。Partial 复用原 AggUtils 状态布局，Final 继续认证实际 Partial producer；Spark 只描述分阶段计划、分组及分布。DuckDB 2.0.0 继续拥有 NULL/空输入语义、状态生成、combine/finalize、内存与 spill；不在 C++ 重新计数或加和结果。

Expand 与上层 P/F、Partial 通过已有计算 cutoff 独立编译，EP 的既有窄依赖融合为原 map Task，再跨真实 Exchange 交给 Final。direct Partial export 将已有两片段 P/F Region 展平后追加 Partial 叶子；不嵌套 Region、不扩旧 UNNEST proof、不增加协议或 Stage 类型。仍使用 Region26、Expand format82 和最低 Task93。实际分区域沿真实来源；空结果不能据行数裁掉 map/reducer，COUNT 的状态身份继续独立于共同载体类型。

复合分组键沿现有 vector 表示、逐槽标量类型资格和 NativeHashShuffleBinding 核对，不把 `(key, grouping_id)` 包成 STRUCT 或自定义行编码。Partial 保持无继承 Hash 承诺的 PartialAggregate，真实 writer 按完整元组重新分桶；Final 核对实际 Partial 的分组身份/顺序、所有状态及偏移，并按完整 Hash 元组读取。需要保留分组值身份的 Final 选用已有 `attach_native_aggregate_lineage(..., true)` / format62 证明，不能只证明首键；未增加 codec 或 Task 版本，Expand 叶子仍要求 Task93。NULL 分组键与展开产生的 NULL 由 grouping_id 区分；本批接通的是显式 Expand 与普通多键 COUNT；限定单键 GroupingSets COUNT 入口及其 DuckDB 空输入语义见[后续接缝](#native-count-grouping-sets)，不宣称完整 GROUPING SETS/ROLLUP/CUBE。

全局 COUNT(*) 不引用输入列，固定 Spark ColumnPruning 可生成零列 Project/Expand。零业务行袋现由私有 marker 与最终 row-domain proof 保留，原先为躲避零列能力缺口而保留完整 Expand child 的特殊绕过退出，列裁剪沿固定源正常规则，不删除 Expand 的 cardinality。

本批读取 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AggUtils.scala `planAggregateWithoutDistinct`（分组元组及 initialInputBufferOffset）、ExpandExec.scala 的 UnknownPartitioning/mapPartitions、Optimizer.scala `prunedChild`，以及 DataFrameAggregateSuite.scala 的 count/null count/zero count 和 grouping/grouping_id；采用 Partial 状态布局及 Final 必需分布，保留 DuckDB 原生状态替代 Spark JVM buffer 的既定差异。DuckDB 2.0.0 实际核读 `src/function/aggregate/distributive/count.cpp` 的 CountFunction/CountStarFunction、NULL 过滤、Combine/Finalize 与状态布局，`src/planner/binder/query_node/plan_select_node.cpp` 的分组表达式元组与原生 LogicalAggregate 构造，以及 `test/sql/aggregate/aggregate_state_export/count_export_state.test` 的状态合并、NULL/空状态和 COUNT/COUNT-star 身份拒绝断言。上游测试未运行；未新增取消、AQE 或恢复机制。

原 `native_aggregate_rdd_execution` 用例源码补充原三 map、四 hash reducer/单 Gather reducer，NULL/重复键、空输入、Expand 上层 P/F、独立 COUNT(*)、直接 Partial export、owner 释放、同 EP 重放和独立 DuckDB UNION ALL/COUNT 行袋 oracle；复合键补充 `(key, grouping_id)` 的 bare/重复标签投影、P/F/空输入、同 EP 重放、真实 NULL 与 subtotal NULL 分离、完整 Hash 键元组与状态偏移、已有 format62 lineage 资格；同时保留 DISTINCT/FILTER/MAX 和非 Expand 复合聚合的拒绝。**新增与受影响用例均未编译、未执行**，运行正确性及故障边界仍待验证。

<a id="native-count-grouping-sets"></a>
### GroupingSets 的单输入展开

[PG 到初始 LP 合同](planning-kernel.md#nativequery-grouping-sets-的-lp-接入)保留集合顺序和重复 occurrence。生产读取通过 `NativeReadSession::execute_plan` 准备该 LP 后才执行优化器入口校验。`lower_native_grouping_sets` 采用 Spark 4.0.1 的 `ResolveGroupingAnalytics` 结构，用一个 Expand 读取输入，再按分组键、`grouping_id` 及必要的 occurrence 位置聚合。真实 NULL 与合成 NULL 由分组位标记区分。

Spark 的分组聚合在零行输入时返回零行。为保持 DuckDB 2.0.0 的空集合总计语义，Lemo 在 Expand 输出后通过 UNION ALL 为每个空集合附加一条组标记。标记参与分组，布尔槽将其排除在每个聚合的 FILTER 外，条件表达式也屏蔽其参数和原 FILTER 的求值。聚合的初始化、合并和 finalize 继续由 DuckDB 完成。公开输出恢复 ExprId、名称、顺序和 metadata。原生 GROUPING 返回 BIGINT，PG 通过已有显式转换返回 INTEGER。

参考 Spark 的 [Analyzer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala#L682-L710)、[HashAggregateExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/HashAggregateExec.scala#L84-L123) 及 DataFrameAggregateSuite 的 ROLLUP 和重复使用分组键场景。DuckDB 固定源码测试 `test/optimizer/grouping_sets_optimizer.test` 覆盖空表上的合成 NULL、COUNT 为 0 和 SUM 为 NULL。此适配沿用现有 Expand、Union、聚合阶段和 Task 合同。

## EnsureRequirements 普通分布与排序准备

[EnsureRequirements](../../modules/query/execution/include/lemo/execution/exchange/ensure_requirements.hpp)及[实现](../../modules/query/execution/src/exchange/ensure_requirements.cpp)移植固定 Spark `EnsureRequirements.scala:56–230,740–788` 中当前已表示类型可达的普通路径：自底向上准备 child 分布、协调 Clustered 子集的 ShuffleSpec、补本地 Sort、保留/消除用户 Hash repartition，以及独立根 requiredDistribution。不是先给每个 child 各建一个 Exchange 就停止，也不是复用 ValidateRequirements 的“所有 child 均 Clustered”触发条件；后者是校验规则自己的合同。

候选选择严格区分 canCreatePartitioning、现有 ShuffleExchangeLike、最低并行度过滤、优先无 Exchange 候选和最大分区数。既有具体 ShuffleExchangeExec 不兼容时原位替换目标，保留原 child/origin/advisory；其他 child 外包新 Exchange。Range/Single spec 不作为创建对侧分区的候选。PartitioningCollection 沿已有 ShuffleSpecCollection 的全部可创建合同与键位置映射，严格/非严格共同分区配置分别验证。键类型问题不会被此规则改成 Gather。

AllTuples 的明确要求创建 SinglePartition；Clustered 多侧仅在全部 SinglePartition 且各 logicalLink 的 stats.sizeInBytes 不超过阈值时保留现状。没有 logicalLink 沿用 source forall=true。该静态阈值判断与运行时 AQE 合并/拆分分离。SQLConf 值按既有规则边界适配为不可变 EnsureRequirementsOptions：新建/fallback 使用 numShufflePartitions，候选下限使用 defaultNumShufflePartitions，二者不可混为一个参数；默认值从固定 SQLConf 核对为 200 与 128MiB。完整 SQLConf/QueryExecution 的会话接线未完成。

用户 Hash repartition 只有来源为 BY_COL/BY_NUM 且 optimizeOutRepartition 开启时，才递归检查 child Hash/PartitioningCollection 的完整 semanticEquals 并消除；内部 Exchange 不套此消除。该优化关闭时必要分布/排序准备仍执行。根 requiredDistribution 独立再准备一次，根据是否有 requiredNumPartitions 选 BY_NUM/BY_COL，不能省略。

[BroadcastExchangeExec/BroadcastExchangeLike](../../modules/query/execution/include/lemo/execution/exchange/broadcast_exchange_exec.hpp)及[实现](../../modules/query/execution/src/exchange/broadcast_exchange_exec.cpp)按固定 `BroadcastExchangeExec.scala:125–141,248–267` 保留 mode/child、BroadcastPartitioning 与专用 mode.canonicalized/child.canonicalized 机制。mode 为非 Expression 字段；普通执行不支持，广播执行缺后端明确拒绝，不假装普通 SinglePartition Task。BroadcastExchangeLike 当前仅继承角色，runId/jobTag、Future、超时/取消、collect/build/发送和统计的完整runtime尚未移植；[HashedRelationBroadcastMode规划身份及BHJ分布消费者](#broadcast-hash-join)已有，native transform/backend仍缺。此处不将规划mode已有扩大成广播状态机或payload已迁。

未移植的 source 分支明确保留：KeyGroupedPartitioning/KeyGroupedShuffleSpec、BatchScanExec 的分区值/顺序/公共信息下推、storage-partition join、StatefulOpClusteredDistribution。具体 SortMergeJoinExec/ShuffledHashJoinExec 及普通 Hash/Collection predicate/key 重排已按[具体 Join 规划合同](#concrete-shuffled-joins)接入。当前 PP 没有前述 KeyGrouped/V2/stateful 分布和 scan 类型，它们进入永久树前必须补原分支，不能将本节记为完整 EnsureRequirements。生产默认物理 preparation 序列、AQE re-prepare、真实 Shuffle/广播布局与 Task/恢复也未接通。

实际核读固定 `EnsureRequirementsSuite.scala:180–244,396–550,555–671,677–770` 的普通 Hash/Range/Collection、现有 Exchange 替换、两种默认并行度、SPARK-40703 Single 与 SPARK-41986 统计阈值用例，以及固定 SQLConf 的默认值与 defaultNumShufflePartitions/numShufflePartitions 区分。上游 suite 未运行。[spark_ensure_requirements](../../modules/query/execution/tests/ensure_requirements_test.cpp)覆盖这些普通准备合同、混合要求的 Clustered 子集、根要求、消除开关、Broadcast 描述/canonicalization、重复应用和不合法 arity/config 拒绝；fixture 只声明属性和统计，不实现 Shuffle/Join/排序计算。[spark_native_expand](../../modules/engine/duckdb/tests/spark_expand_test.cpp)补充真实 rewrite→SparkPlanner→多 DISTINCT 物理树→EnsureRequirements→ValidateRequirements 的接线证据；数据执行只覆盖原有 Expand 本地部分。

<a id="concrete-shuffled-joins"></a>
## SortMergeJoinExec / ShuffledHashJoinExec 规划合同

[SortMergeJoinExec](../../modules/query/execution/include/lemo/execution/joins/sort_merge_join_exec.hpp)及[实现](../../modules/query/execution/src/joins/sort_merge_join_exec.cpp)按固定 `SortMergeJoinExec.scala:39–99,1021–1023` 移植七个构造字段与 ShuffledJoin 继承角色；[ShuffledHashJoinExec](../../modules/query/execution/include/lemo/execution/joins/shuffled_hash_join_exec.hpp)及[实现](../../modules/query/execution/src/joins/shuffled_hash_join_exec.cpp)按固定 `ShuffledHashJoinExec.scala:38–65,658–660` 另保留 buildSide，以 HashJoin<ShuffledJoin> 线性化原 mixin。requireAllClusterKeys 是已有 query-conf 快照边界，复制和重排同时保留；没有新增全局会话或重叠规划权威。

SMJ 两侧要求按 Join keys ASC/default NULL FIRST。本节点 outputOrdering 按源 getKeyOrdering 构造：child 顺序满足时使用 ExpressionSet(childOrder.children)-key 保留额外等价项，主表达式仍为当前 key；不满足则取要求的键排序。Inner 再合并左 sameOrderExpressions 与右 SortOrder 全部 children，输出可同时满足左右键；左右外连接/LeftExistence 只保留合法侧，FullOuter 无排序。LeftSingle 虽受公共 ShuffledJoin 输出/分区描述支持，不在源 SMJ outputOrdering 支持域，访问时拒绝，不能自行扩展该承诺。

SHJ 显式采用 ShuffledJoin.output/outputPartitioning，避免错误采用 HashJoin 的 streamed-only 分区或对 FullOuter 的拒绝。其排序在 FullOuter、LeftOuter+BuildLeft、RightOuter+BuildRight 时为空，其余严格沿 HashJoin 的 JoinType/buildSide 合法性选择 streamed ordering。skew 两侧 Unspecified 的分布合同、JoinType 对应 nullable 扩展和分区保证沿现有公共 trait；不同 key 类型不会在描述构造时变成 AllTuples。类型一致性、原生算法资格及所有 key 的绑定仍须在对应原生规划边界完成。

EnsureRequirements 按固定 `232–290,314–374` 接入具体两类 Join 的普通 Hash/PartitioningCollection 键重排：两侧 keys 全部 deterministic 才尝试，直接左 Hash 优先、再直接右 Hash、再按原集合顺序递归回退。canonical key 映射至全部可用索引，每次消耗最小尚未使用位置，并同步移动左右同一 occurrence；目标长度或重复次数不匹配返回无方案，不去重、复用位置或改 Join 条件。重建保留 condition/buildSide/children/skew/conf 后，才运行已有完整普通分布/共同分区/排序准备。KeyGrouped 重排分支仍依赖 V2 类型模块，未接入。

实际核读固定 `EnsureRequirementsSuite.scala:47–89,134–175,246–303,362–391` 普通重排/重复键主题，`PlannerSuite.scala:702–743` 的 SPARK-24495 与 SPARK-27485 重复 occurrence，以及 `JoinSuite.scala:919–976` 连续 Inner SMJ 的双侧输出排序主题；源非确定性门禁证据来自实现，未找到专项上游测试。上游 suites 未运行。[spark_concrete_shuffled_join](../../modules/query/execution/tests/concrete_shuffled_join_test.cpp)与既有 spark_ensure_requirements 验证排序等价项、外连接保证、FullOuter、LeftSingle 拒绝、字段复制/改写、具体 Join→EnsureRequirements→ValidateRequirements、直接 Hash 与 Collection 优先、重复次数不足、成功 occurrence 配对及非确定性门禁。元信息夹具无 Join/排序/Shuffle 数据计算。

本节未迁入 SortMergeJoinScanner、ShuffledHashJoin HashedRelation、JVM codegen、ignoreDuplicatedKey 的计算优化、metrics/内存/spill 或本地算法。两节点直接 RDD 执行仍明确拒绝；[封闭 Task 的普通原生 Join](#native-shuffled-join)已接入六类 Join，并通过原生 Order 兑现声明的排序合同，不能据此宣称 Exchange/Stage 输入分布已经执行验证。[JoinSelection 选型分支](#join-selection)已接入；其生产默认安装、真实 Shuffle/Task Join 与恢复尚待闭合。

<a id="native-shuffled-join"></a>
## 普通 Join 的完整原生 Task 编译

[compile_native_shuffled_join](../../modules/query/spark_task/include/lemo/spark_task/join.hpp)及[实现](../../modules/query/spark_task/src/join.cpp)消费具体 SMJ/SHJ 的永久描述和两棵完整 DuckDB 原生输入树，当前支持 InnerLike、LeftOuter、RightOuter、FullOuter、LeftSemi、LeftAnti，以及[ExistenceJoin/LeftSingle 的资格路径](#native-existence-single)。region 在输入边界之外按真实二叉 children 递归，先检查当前物理要求，再独立构造左右输入，纳入现有 whole-Task 索引域。普通 Join、Project/Filter/Sort 间不新增导出/导入、SQL 重规划、row serde、物化或 C++ 计算内核。

输入宽度/精确 native 类型、左右 ExprId 域和可见 table-index 冲突检查；key 必须是非空成对序列，类型/collation/annotations 一致且只引用自己的输入。类型不匹配要求前端 LP 完成原生转换/重绑，不生成 Gather。普通 equality 经现有 native comparison binder，包括 DuckDB PushCollation，再取其原生比较操作数形成 JoinCondition；不能只给原始字符串接一个裸 hash equality 而忽略 nocase。独立 helper 只检查两侧可见 table bindings；全部内部索引唯一性仍由封闭区域和输入 owner 保证。

规划图迁移的 `native_join_rdd` 原夹具在 collector `d88922ce0` 出现段错误，系统 crash 栈定位 `compile_native_join_impl` 的 Expression Borrow 访问。`BaseJoinExec::left_keys/right_keys` 按值返回 vector，从临时 vector 的 `operator[]` 取得引用会在分号处悬垂；同函数从临时 condition optional 取引用也有相同生命周期问题。当前修复只在同 owner frame 保存两侧键列表及条件 Borrow 值，保原键顺序、ExprId/类型/引用域校验和 native 构造；未更改物理要求、分布或 Task 合同。重新核读固定 Spark `29434ea` 的 `ShuffledHashJoinExec.scala:34–42,113–126`（实际字段与 zipPartitions）、`JoinSuite.scala:48–54,222–250`（配对键/Join 结果）；C++ 仍沿本节既有 DuckDB 局部 Join 适配，不迁入 Spark 行计算。修复及夹具已在 collector `3edd57d7e` 通过三项原场景：`native_join_rdd`、`spark_native_join`、`native_read_planning`，实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261124-planning-graph-join-lifetime-r3/report.json`。原 `spark_native_join` 夹具完整迁移 Input 的 traced 属性/分区/排序、实际 HintHandler 与 JoinSelection backend 到 NodeFactory/Member，同 owner frame 执行；原43处check、24处expect、13处rejects文本计数及全部原字符串预期保留。随后同快照正式 PG `spark-read` 原场景整项通过（实际报告 `/Users/dekker/.codex/worktrees/spark-lp-ep-collector/lemo/runs/test-runner/20261124-planning-graph-join-pg/report.json`），覆盖原Join的0A000拒绝与后续正常读；不能据此声称PG无hint Join生产支持或完整规划图族验收。首两轮回归因旧夹具构造及HintHandler const签名编译失败，报告保留，不记环境故障。作者自检未发现额外问题；依用户停止新增代理要求，本次新修复独立审查未执行，保留待审，不以自检替代。

完整 ON 表达式作为 native arbitrary JoinCondition 保存，通过固定 DuckDB `LogicalComparisonJoin::CreateJoin(type,REGULAR,left,right,conditions)` 构造原生树；比较与 residual 都由引擎求值，外连接 FALSE/NULL 或单侧 ON 不成为 Join 后过滤。特别保留候选 pair 域：另一个 context-taking CreateJoin 重载会在 `plan_joinref.cpp:188–214` 按引用侧把单侧条件推到 child，且该处没有 volatility 门禁，会改变 volatile ON 的调用域。本适配复用原生 vector<JoinCondition> 重载 `242–342`，不调用该初始提取入口；但引擎后续 optimizer 也可能重新提取 ON，所以对原生 ExpressionBarrier::Required（CanThrow/IsVolatile/HasSubquery）的条件使用现有 native ExpressionBarrier 包裹，保留求值域，不关闭整个局部优化器或强制物化。已核读的 InnerJoin→CrossProduct 直接优化路径对 barrier 的保护链不能仅由局部静态判断确认，因此本节只登记下述实际执行证据，不宣称所有计划的 observable 求值次数闭合。该原生 barrier 的实现/相关下推入口已核读；不在 C++ 中实现谓词或复制一个 Join evaluator。Spark 相应 pair 内 condition 依据为 SMJ evaluator 与 HashJoin 的匹配分支。

原生算法不受 SMJ/SHJ 名字或 buildSide 强制决定。DuckDB 拥有物理算法、内存、spill 和状态；输出若有声明顺序，统一加一个原生 LogicalOrder，防止 DuckDB hash/并发算法选择使源 outputOrdering 失真。该 Order 是 Task 内连续算子，没有强制物化。EnsureRequirements 新插入的未绑定 SortOrder 也在原生 Sort 编译边界资格绑定；已有 binding 不覆盖，仍由 compile_order 检查当前类型/准备类型事实。Join 输出 Order 使用相同规则。完整环境/default-collation 身份和跨 Worker 恢复仍属于未闭合依赖。

实际核读固定 DuckDB v2.0.0 `plan_joinref.cpp` 的两个 CreateJoin/ExtractJoinConditions 路径、`logical_join.cpp` 的输出类型/binding、`plan_comparison_join.cpp` 的选择入口、`plan_any_join.cpp`、blockwise 及 outer marker 相关匹配入口；测试依据为 semianti 多条件/单侧 pushdown 与 full_outer complex 条件主题。核读 Spark SMJ doExecute/evaluator 和 HashJoin outer/semi/anti 的 ON 匹配位置，没有迁入它们的行循环或 hash state。

[ExistenceJoin/LeftSingle](#native-existence-single) 已在非空 equi keys 的 native comparison/hash 路径补齐资格及运行验证；固定 native arbitrary-ON blockwise 路径不支持 MARK/SINGLE，不能外推为 keyless/任意 fallback 支持。未支持类型或配置明确拒绝，不降级为单 Task SQL。没有 JoinSelection 默认安装/完整统计依赖闭合、跨 Worker hash/collation 布局、真实 Shuffle、AQE/重算/恢复或生产入口切换的完成证据；native 计算算法及性能不作 Spark 同算法/同成本承诺。复杂类型、完整 UDF 环境、所有 JoinType 的非确定性短路次数和错误惰性也未作通用验证。

[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)以 DuckDB LogicalExpressionGet/LogicalDummyScan 原生常量行扫描（两个索引均从 Task allocator 获取）直接执行六类 Join×SMJ/SHJ、重复键/NULL、残余比较/任意 OR/单侧/恒 FALSE/NULL ON、两侧空输入、nocase 匹配、原生输出 Order 和连续 Join→Project→Filter。还验证 native setseed 的 volatile ON 具有原生 barrier 且运行产生三条匹配，以及 native error 在无 key 匹配时不求值、匹配时确实报错，并检查不合格类型/身份/要求与过期排序绑定拒绝。另外独立的原生 SQL barrier/nextval 夹具使用两条不同取值的左输入和三个匹配右输入，在正常优化开启时确认三条结果和 currval=3；它是原生优化路径证据，并非通过 callable 绑定 nextval（其常量参数绑定尚无此接口）。这些是特定 Inner fixture 的求值域证据，不证明所有 semi/anti/outer 的短路或异常求值次数一致。单分区 native Task 证据不能代替真实多分区 Shuffle 数据验证。

<a id="native-existence-single"></a>
## ExistenceJoin 与 LeftSingle 的原生降低

生产物理选型对 `ExistenceJoin` 先提取等值键。已选普通非 skew SMJ 复用两侧同序 Hash Shuffle 与局部排序，EP 从左输入继承字段，并为非空 Boolean 标记分配新的值身份。Worker 通过[格式102/Task113](protocols/task.md#ordered-mark-join)复验两输入及标记。Spark 4.0.1 的 `SortMergeJoinExec::codegenExistence` 和 `ExistenceJoinSuite` 保留每条左行一次，仅将完整条件为 TRUE 的候选计入匹配。此处沿用 DuckDB MARK 计算并通过原生投影归一成两值，计算内存与 spill 继续由 DuckDB 管理。生产验收范围为有等值键的 SMJ；NullableMarkJoin 和 LeftSingle 保留各自路径。


在同一[原生 Join 编译器](../../modules/query/spark_task/src/join.cpp)中，ExistenceJoin 对应 native MARK，按 Task owner 分配的 NativeJoinIndexes.mark 设置 mark_index，关闭 mark-to-semi 转换，并用 NativeJoinIndexes.projection 的原生 Projection 输出 left + COALESCE(mark,FALSE)。MARK 的 UNKNOWN 不能直接当作 Spark existence 输出：Spark `HashJoin.scala:268–294` 对每个流式输入总是输出布尔值，NULL key、无匹配、ON 为 FALSE/UNKNOWN 或空 RHS 都是 FALSE。SMJ 及 SHJ 的 Existence 都沿相同语义降低，并通过已有原生 Order 兑现各自输出排序。两个索引来自现有 whole-Task 域；helper 独立调用仍要求调用方保证其与输入内部索引不冲突。

LeftSingle 对应 native SINGLE，完整 ON 仍在 JoinCondition 内。固定 `HashJoin.scala:192–239,326–343` 将它作为 singleJoin=true 的 outerJoin：没有满足完整 ON 的记录则补右侧 NULL；多条 raw key 候选但仅一条 ON 匹配不能报错；第二条真正匹配才报多行错误。固定 DuckDB `join_hashtable.cpp:90–92,2225–2244` 从 scalar_subquery_error_on_multiple_rows 读取错误模式，并在后续 ResolvePredicates 后检测第二条匹配。本适配要求该设置为 true；false 时明确拒绝编译，不静默接受任意一条记录，也不临时改会话设置。当前 native LogicalJoin 没有 per-operator 覆盖字段，该配置资格及编译到执行间的上下文稳定性由 Task owner 保证；per-operator 覆盖能力未实现。SMJ 的 LeftSingle 输出排序仍按源类不支持，不能因 native SINGLE 可用而扩展该 PP 合同。

实际核读固定 DuckDB LogicalJoin 的 MARK 输出 schema/binding/table-index、comparison plan 的 equality→hash 选择与 mark 分支、native JoinHashTable 的残余条件/重复键及 SINGLE 错误模式；固定 Spark ExistenceJoinSuite 的 SHJ/SMJ 与 exists→Filter→Project 检验结构，以及 DuckDB test_scalar_exists 的非空布尔结果主题。没有把 blockwise MARK/SINGLE 的限制绕成一个 C++ kernel。这里的资格仍要求非空配对 equi keys；keyless Existence/Single、完整相关子查询降低/去相关、环境恢复、所有算法配置及跨 Worker 证据未闭合。

[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)新增实际运行：SMJ/SHJ Existence 的 TRUE/FALSE/NULL key/ON、重复候选、空两侧与始终非 NULL 的结果；exists 列进入后续 Filter/Not/Project 时与 semi/anti 行袋一致；无 residual 与 FALSE/NULL residual 均验证。SHJ LeftSingle 覆盖唯一匹配、raw key 重复但 ON 仅匹配一条、两条满足 ON 时错误、空两侧、未知 ON 及错误模式 false 的资格拒绝，随后恢复设置。不证明所有非确定性条件的短路次数、运行中配置改变、spill、真实 Shuffle/Stage/恢复或生产入口已接通。

<a id="cartesian-product"></a>
## CartesianProductExec 与 keyless Inner Task

[CartesianProductExec](../../modules/query/execution/include/lemo/execution/joins/cartesian_product_exec.hpp)及[实现](../../modules/query/execution/src/joins/cartesian_product_exec.cpp)按固定 `CartesianProductExec.scala:60–108` 保留 left/right/optional condition 三字段、固定 Inner、空左右 keys 和 left.output++right.output。outputPartitioning/ordering 沿 SparkPlan 默认 UnknownPartitioning(0)/空顺序，两侧 Unspecified，不制造 Gather，也不把已有任一输入分区或顺序当作输出保证。复制、表达式改写、结构/canonical 身份和诊断字段在永久树上处理；do_execute 已调用 typed Cartesian 后端；直接 compute 仍封闭在 Worker EP/Shuffle 执行域。

[compile_native_cartesian_product](../../modules/query/spark_task/include/lemo/spark_task/join.hpp)复用内部 BaseJoinExec 原生绑定实现，但公开接口和永久节点仍与 shuffled equi join 分离。无 condition 直接构造 native LogicalCrossProduct；有 condition 保留完整原生 arbitrary JoinCondition，使用 native Any/Comparison Join 选择、现有 observable barrier 及同一 schema/ExprId/索引域检查。没有 equi key 时不套 shuffled join 的 paired-key 要求，不增加临时 LP、通用 evaluator 或单 Task SQL fallback。区域编译识别真实二叉输入。

固定 Spark `UnsafeCartesianRDD:30–56` 缓存右分区，以免为每个左行重新计算 RHS，尤其是非确定性输入。实际核读固定 DuckDB `plan_cross_product.cpp` 和 `physical_cross_product.cpp`：GlobalSinkState 持有 rhs_materialized，Sink Append 一次，执行器 Reset 重扫该集合。Task 内计算/缓存/内存仍由 DuckDB 拥有，没有搬入 ExternalAppendOnlyUnsafeRowArray、UnsafeRowJoiner 或自建 spill。本地行缓存不是 adapter 在普通算子之间加导出/导入或强制物化。spill、压力表现和取消释放未在本轮验证。

本轮混合 INTEGER/VARCHAR 实际暴露了裸 native CrossProduct 根的输出顺序问题。按固定 native `plan_select_node.cpp:216–239` 的 SELECT 输出 Projection 机制，[封闭区域编译器](../../modules/query/spark_task/src/region.cpp)现在统一在 Task 根捕获既定 ColumnBindings、类型和名称，构造原生输出 Projection，避免局部 join 重排改变对外列序。该索引来自同一 Task allocator；它不执行值转换、serde 或物化。原生低层 helper 仍返回可组合子树，完整 Task owner 负责输出锚定。混合类型回归同时防止“metadata 仍按原类型、数据却被交换”的错误；非仅检查行数。

实际核读固定 Spark `sql/core/.../sql/JoinSuite.scala` 的 CartesianProduct 候选/普通 Inner 非等值选型主题；没有找到独立 CartesianProductSuite，未宣称运行上游 suite。模块对应测试为 [spark_concrete_shuffled_join](../../modules/query/execution/tests/concrete_shuffled_join_test.cpp) 的永久字段、空 keys、Unknown/Unspecified、复制/改写/身份，以及两个多分区输入在 EnsureRequirements 后保持原样；[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)执行 3×2 行、NULL、非等值谓词、FALSE/UNKNOWN、空两侧和混合类型输出。带标签的原生 random() RHS 在三个左行下保持每个右行的同一随机值，覆盖非确定性 RHS 的复用；不是用 C++ 生成或计算随机值。

本批源码接入：两个同查询的固定 Source，可带确定性 Project/Filter，业务列非空且左右分区数为正，乘积不超过 execution capacity。采用 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CartesianRDD.scala` 分区编号 `left*N+right` 及两个 NarrowDependency（`id/N`、`id%N`）；核读 `RDDSuite.scala` 的空 RDD、普通 Cartesian 和 SPARK-48656 溢出案例。零分区分支核验真实左右 RDD 的同查询身份、物理子树及输出列，任意一侧为零时保留 Cartesian 输出 schema，沿 NativeEmptyPlanningRDD 裁掉执行依赖，不登记 Shuffle 或配对 Task；非零分支保持原准入。已写入左零/右零/两侧零的规划断言，未编译/未运行验证。

两个真实 Native ShuffleDependency 各自保留原 map 域、写 bucket 0；已有 Gather Exchange 只承担 Shuffle 传输，Cartesian Task 通过 SharedShuffleRead 逐 map 读取，并未先把每侧逻辑 Gather 成一个分区。M×N Task 沿现有 PartitionPairs/format53 的完整配对校验，Job capture 从真实依赖提取两个准备 Stage。没有新增 wire 版本、行 codec、Attempt/输出选择权威或本地行循环。DuckDB 2.0.0 `physical_cross_product.cpp` 的原生 RHS materialization 和 CROSS PRODUCT 执行继续拥有计算、批次与内存。上方仅接现有 Project/Filter 计算边界。

带条件 Cartesian 现沿同一 M×N 域传入完整 ON。固定 Spark `CartesianProductExec.scala:85–100` 在配对分区中对 joined row 判断条件，`JoinSuite.scala` 的 cartesian product join 覆盖 NULL 数据及不等式；这里不迁入其 JVM Predicate evaluator。已有 `compile_native_cartesian_product` 校验 resolved BOOLEAN、完整绑定左右槽并保留 ON，随后 DuckDB 2.0.0 `src/planner/binder/tableref/plan_joinref.cpp` 的 CreateJoin overload 选择原生 Any/Comparison Join；`physical_blockwise_nl_join.cpp:126–175` 在原生候选块上执行 SelectExpression。核读上游 `test/sql/join/inner/test_lt_join.test` 与 `test_join_filter_precedence.test`，采用其不等式及完整布尔条件语义，不在 C++ 分离等值键或计算谓词。FALSE/UNKNOWN 不产出匹配、重复行袋、空数据侧均归 DuckDB；不改变分区配对覆盖、输入端口或 Shuffle 所有权。原 serializer 与 Worker 恢复继续重证 `nested_loop_contract` 的纯 binary Inner/Any/Cross 图，拒绝有副作用/易变表达式及其它未认证能力；删除“无条件”入口限制不放宽这些 codec 资格。

该实现尚无编译或运行证据。已有分区身份、窄依赖、三 Stage、逐 map 读取及缺失配对拒绝的测试源码；新增双 Worker 条件行袋源码覆盖不等式、AND/OR、TRUE/FALSE/NULL、重复、空数据 RHS、上方投影、同 EP 重放及非 BOOLEAN ON 拒绝。Worker 行袋、空数据、重试/取消/恢复、完整条件、零分区父与默认生产入口尚未本批运行验证；JoinSelection CBO/其余统计依赖与默认生产安装仍未完成。Unspecified 是输入要求，不证明应把全部数据交给一个 Task，也不证明跨分区执行已经接通。

原生输入的完整 statement properties 也属于未闭合的 Task 执行依赖：本轮 nextval 输入夹具在直接 LogicalPlanStatement 路径暴露了只读事务与序列写属性未交接的问题。不能把该夹具登记为 Cartesian 算法失败，或通过放宽事务约束掩盖；完整执行 owner 需传递 native Binder 的语句依赖/写属性和对应事务要求。本轮最终非确定性夹具采用原生 random()，不宣称已支持该序列写入路径。该缺口与完整 BindingEnvironment/Task 执行上下文一并处理，不能据本地查询跑通关闭生产读写验收。

<a id="broadcast-nested-loop"></a>
## BroadcastNestedLoopJoinExec 规划与局部执行资格

[永久节点](../../modules/query/execution/include/lemo/execution/joins/broadcast_nested_loop_join_exec.hpp)及[实现](../../modules/query/execution/src/joins/broadcast_nested_loop_join_exec.cpp)按固定 `BroadcastNestedLoopJoinExec.scala:34–107,597–599` 保留 left/right/buildSide/joinType/optional condition 五字段与空 keys。源 JoinCodegenSupport 的关系角色保留为 BaseJoinExec；JVM codegen/行计算归 DuckDB，不引入空 codegen 实现。两侧要求为 build 的 IdentityBroadcastDistribution 与 streamed 的 Unspecified；不是 AllTuples。输出保持 SQL left++right/nullable 扩展，semi/anti/existence 按源 schema 分支处理。

分区/排序属性严格按源 tuple 分支：InnerLike 任意 build，LeftOuter/LeftSingle/Semi/Anti+BuildRight，以及 RightOuter+BuildLeft 保留 streamed；其他组合 UnknownPartitioning(0)/无排序。Existence 不自行扩展为属性保持分支。五字段、表达式边界、结构/canonical 身份、复制及 buildSide Explain 已接入。EnsureRequirements 只在 build 侧建立 Identity Broadcast，streamed 输入仍可多分区。

[原生编译器](../../modules/query/spark_task/src/join.cpp)当前资格为 InnerLike 两种 build、LeftOuter+BuildRight、RightOuter+BuildLeft、LeftSemi/LeftAnti+BuildRight。它们的输出可在每个 streamed partition 与完整 broadcast snapshot 上独立计算，再合并行袋；region 仍要求显式 broadcast 输入证明/绑定。完整 ON、observable barrier、schema/索引域和 Task 输出 Projection 复用现有机制。无 ON 时仅 Inner 使用 CrossProduct；Outer/Semi/Anti 仍构造正确 JoinType 的 native AnyJoin(TRUE)，不能错误地一律变成 CrossProduct。native 运算、缓存和内存归 DuckDB，不迁入 JVM 数组 nested loop。

不能将全部 BNLJ 组合直接降低成上述局部 join：固定 `defaultJoin:300–351` 对 FullOuter、LeftOuter+BuildLeft、RightOuter+BuildRight 将 streamed 匹配输出与全局未匹配 broadcast 输出 union；`getMatchedBroadcastRowsBitSetRDD:366–387` 每分区计算匹配集，随后 reduce/fold。BuildLeft 的 Semi/Anti/Existence 也依赖全流式输入的匹配信息，或无条件时的 executeTake(1) 全局存在性判定。每 Task 自行输出未匹配 broadcast 行会产生重复/错误结果，不能通过给整个 SQL 加 Gather 代替源机制。

其中受限 FullOuter 已沿独立的全域匹配路径接入，在编号后保留实际 build 侧，详见[算子合同](../design/planning/operators.md#非等值与任意条件-joindistinct-on)。其余需要全域匹配的组合仍按各自准入判断，历史方案见 [FullOuter 广播接入设计](../design/distributed-execution.md#full-outer-broadcast-proposal)。数据/摘要的计算、读写和序列化仍由 DuckDB/Shuffle 拥有，不在 planner/Master 中新增逐行谓词或通用 row serde。

BuildRight keyless Existence/LeftSingle 虽可按流式分区独立判断，固定 native Any/blockwise 路径不支持 MARK/SINGLE，目前另以明确资格错误拒绝；已有 equi-mark/single 降低不能外推为任意 ON 的 keyless 实现。LeftSingle+BuildLeft 按源执行分派本身不合法，单独拒绝。完整节点定义不等于全部执行模式已闭合。

实际核读源 `doExecute:389–415`、`leftExistenceJoin:212–252`、existence/global match、defaultJoin 与匹配 bitset 分支；对应上游测试核读 `JoinSuite.scala:1451–1492` 的 SPARK-34593 保留/不保留属性及 Shuffle 数断言，`ExistenceJoinSuite.scala:182–195` 的 BNLJ→exists Filter/Project 结构；上游 suites 未运行。[spark_concrete_shuffled_join](../../modules/query/execution/tests/concrete_shuffled_join_test.cpp)覆盖两种 build×各 JoinType 的属性/广播要求/复制身份、Outer nullability 和 EnsureRequirements；[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)把 streamed 数据拆成两段分别执行，合并后检查上述合格模式的精确行袋，以及无 ON、空 broadcast、FALSE/UNKNOWN ON、缺广播证明、全局协调模式和 keyless MARK/SINGLE 拒绝。它们不是实际多 Worker broadcast 传输、全局匹配阶段、AQE 或生产安装证据。


<a id="broadcast-hash-join"></a>
## BroadcastHashJoinExec 与 HashedRelationBroadcastMode

[永久节点](../../modules/query/execution/include/lemo/execution/joins/broadcast_hash_join_exec.hpp)及[实现](../../modules/query/execution/src/joins/broadcast_hash_join_exec.cpp)按固定 Spark 4.0.1 `BroadcastHashJoinExec.scala:40–121` 保留八个字段与 HashJoin 继承角色。NULL-aware 分支严格要求单 key、LeftAnti、BuildRight、无附加 condition。输出和排序沿 HashJoin；outputPartitioning 按 BHJ override 直接取 streamed 属性。只有 InnerLike 且展开上限大于零时，对 HashPartitioningLike 使用原 multiTransformDown 的有界惰性组合；canonical streamed key 到 build keys 是保留重复项的一对多映射。PartitioningCollection 中 Hash 展开项平铺、嵌套集合保留层级、其他属性原样保留。关闭展开只保留 streamed 属性，不关闭必要的输入准备。

[HashedRelationBroadcastMode](../../modules/query/execution/include/lemo/execution/joins/hashed_relation_broadcast_mode.hpp)对应固定 `HashedRelation.scala:1150–1170` 的 keys、isNullAware、canonicalized 身份；requiredChildDistribution 将 build keys 绑定到 build output 的槽位，以该 mode 要求 build 侧广播，streamed 侧仍为 Unspecified。EnsureRequirements 消费同一 mode，仅为 build 侧补 BroadcastExchange；没有增加 Gather。mode 是非 Expression 的规划对象，其 canonicalized 由 BroadcastExchange 显式调用，不冒充 QueryPlan 可遍历的普通表达式字段。

必要适配：Spark HashJoin.buildBoundKeys 会先用 rewriteKeyExpr 对 UnsafeRow 整数键打包，本后端保留原生带类型槽位，由 DuckDB 构造自己的哈希表示；不宣称 JVM packed layout 可复用。源 SQLConf 的 outputPartitioningExpandLimit 默认 8、非负、0 关闭，C++ 通过不可变 BroadcastHashJoinOptions 快照传入；为避免不同快照混用，复制及结构身份同时保留该值，源 case class 则从外部 SQLConf 读取。HashedRelationBroadcastMode 只迁入规划身份，尚无 C++ transform/HashedRelation 或跨 Task 共享 native hash state。

[完整 Task 编译器](../../modules/query/spark_task/src/region.cpp)接入该永久节点，并调用[公共原生 Join lowering](../../modules/query/spark_task/src/join.cpp)。普通模式沿完整 ON、原生 equality/collation、schema/索引域及输出排序合同；Existence/LeftSingle 复用已有 MARK/SINGLE 资格。NULL-aware anti 使用 native MARK → Filter(NOT mark) → 左侧 Projection，不将 UNKNOWN COALESCE 为 FALSE：空 RHS 保留全部左行（含 NULL），非空 RHS 下 NULL probe 被过滤，RHS 含 NULL 时未匹配 probe 为 UNKNOWN。计算及三值逻辑全部由 DuckDB 执行，不在 C++ 增加逐行判断。对应 Spark `BroadcastHashJoinExec.scala:123–158` 的 Empty/AllNull/lookup 分支已核读，但没有迁入 JVM 行循环或 TaskMetrics。

实际核读固定 `BroadcastJoinSuite.scala:627–644` 的展开上限 1–4 及精确前缀顺序、`JoinSuite.scala:1226–1258` 的单列 NAAJ 正例/多列和附加条件边界；另核读 `AdaptiveQueryExecSuite.scala:659–675` 的展开开关相关断言，仅作为后续依赖，不宣称 AQE 已迁入或运行上游 suites。[spark_concrete_shuffled_join](../../modules/query/execution/tests/concrete_shuffled_join_test.cpp)覆盖绑定槽位/mode 身份、重复键展开、源前缀顺序、嵌套集合、0 关闭、构造限制、复制与 Ensure 的单侧广播准备。[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)覆盖普通六类中的 BHJ 合法组合、两个独立 streamed 输入片段与完整 broadcast 的合并结果，以及 Existence、LeftSingle 和 NAAJ 的空/NULL/重复 RHS。

<a id="native-broadcast-join-rdd"></a>
#### Inner 双 build side、LeftOuter/LeftSemi/LeftAnti BuildRight 与 RightOuter BuildLeft 的真实 RDD/EP 广播交接（实现接入，未编译/未测试）

已接通普通 Inner + BuildLeft/BuildRight、LeftOuter/LeftSemi/LeftAnti + BuildRight，以及 RightOuter + BuildLeft 的源码链路，输入限定正分区域、无缓存/Checkpoint 的固定 Scan 与确定性 Project/Filter 链、非零业务列、已资格直接标量等值键，保留复合键、残余 ON 和上方 Project/Filter。`BroadcastExchangeExec::do_execute_broadcast` 沿原 executeBroadcast 缓存发布闭合 `NativeBroadcastBuild`，内容仅为实际 graph-free build RDD 与封存 Schema，没有表行、哈希表、GC plan 或 ready 状态。`BroadcastHashJoinExec::do_execute` 按源先取 build 广播声明，再执行 streamed 侧；`NativeBroadcastJoinRDD` 只保留 streamed 的 OneToOne 依赖与原分片对象，build 通过独立原生声明关联 collection Job，不伪造 ShuffleDependency 或普通广播 RDD。

`NativeBroadcastJoinPlanningRDD` 复验同查询 Context/services、实际左右 physical child、原 HashedRelationBroadcastMode、完整输出布局与有序等值键。Task 编译使用原 `compile_native_broadcast_hash_join` 与现有 BroadcastJoin fragment；EP 从真实 source 域生成 build 的 Broadcast Exchange，所有 streamed Task 以完整 map 范围读取同一逻辑 build 域。probe 保原分片，不引入 probe Hash Shuffle；本地 source/Join/上层 P/F 由原 selector 同 Task 融合。Worker 直接读取选中的 build 产物，局部哈希构建、内存和 spill 归 DuckDB，数据不经 Master 收集。尚未迁入 Spark 的 Driver-side HashedRelation、跨 Task 共享 hash、源行数/8GiB 硬限制、广播专用统计和超时参数；本路径沿现有资源准入、查询/Task 期限和取消治理，不据此声称这些 Spark 控制项等价。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 [BroadcastHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) 的 requiredChildDistribution、doExecute、重复匹配分支，以及 [BroadcastExchangeExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala) 的异步收集、模式构建、大小限制、成功/异常完成及超时取消；[BroadcastJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/BroadcastJoinSuite.scala) 的 timeout、probe 不新增 Shuffle 与输出属性断言。采用完整 build 准备先于消费、stream 分区独立计算和失败沿原 owner 返回；必要的 native 差异是 EP 承载广播数据、Master 只接收元数据，原 DAG/OutputTracker 唯一决定物化与 Attempt，collection ResultStage 的登记和退出见[调度交接](spark-scheduler.md#native-broadcast-collection-job)。未运行上游 suites。

新增 `native_broadcast_join_rdd_execution` 定义双 Worker 行袋/重放断言，复用原资源预算与180秒超时；预期为一个完整 build Stage 和一个 streamed Stage，独立 SQL INNER JOIN 的双向 EXCEPT ALL 核 NULL、重复文件/键、复合键、ON 全失败、空左/右/双侧和投影/过滤。metadata 子场景定义未完成 build 拒绝收尾、实际选中 Attempt 失效后重新准备、准备中取消的失败通知只发生一次，以及消费后取消的 Job/Stage backlink 清理；准备中取消的 collection 对象未单独暴露给夹具，其 backlink 退出仍仅做静态核查。`native_join_rdd` 增补真实 executeBroadcast value、单 streamed 依赖、Task 广播资格、伪造/外来 build、错误 mode/保留 broadcast 侧组合的拒绝。**以上是未运行的测试代码；按用户要求未编译、未执行测试或文档检查，不能据静态接线宣称运行验收通过。**


LeftOuter 增量只扩展原 BHJ execute、QueryExecution native-ready、RDD 输入边界/类型复验及 EP `JoinSpec::Left` 映射；不新增 Stage、Job、wire 或 codec。固定 Spark `HashJoin.scala::output/outputPartitioning/outerJoin` 保左属性、右属性根 nullable=true、仅左分区；完整 ON 存在匹配才输出候选，全部失败时输出一次右侧 NULL 扩展，重复成功匹配按行袋保留。实读同一 pinned commit 的 [HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala) 及 [OuterJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 BuildRight BHJ、重复键/残余条件与 NULL 样例；任务仍复用原 `compile_native_broadcast_hash_join` 的 DuckDB LEFT lowering。DuckDB 2.0.0 `join_hashtable.cpp::NextLeftJoin` 先产出所有匹配，再选择 found_match=false 的 probe 行并将 RHS 向量设 NULL；不在中间层另写 Join 循环。既有 EP 输出映射在右列 nullable 改变时分配新的物理 ValueId，不能把 NULL 扩展结果继续作为非空输入值事实。

新增 `native_left_outer_broadcast_join_rdd_execution`（原双 Worker/资源预算/180秒）定义9场景及基础场景重放，使用独立 SQL LEFT JOIN 双向 EXCEPT ALL；覆盖完整匹配/未匹配、NULL 键/值、重复文件/键、复合键、残余 ON 全失败、上方 IS NULL、左右及双侧 typed-empty 来源、非空 build 的公开 NULL 扩展。核一个 build Stage＋一个 streamed Stage、完整 build map 域、probe 无 Shuffle、实际 LeftOuter 物理类型与仅左侧 partitioning。`native_join_rdd` 增补输出身份/nullable、广播 Task 资格及 LeftOuter BuildLeft/FullOuter 拒绝。Inner BHJ 及原 LeftOuter SHJ 测试模式保留；源码及测试代码已修改，按用户要求未编译、未执行测试/检查器，不能宣称这些场景已通过。


普通 LeftSemi/LeftAnti 广播增量复用同一输入资格与 build collection Job，只扩展 BHJ execute、QE、RDD 类型准入及 EP `JoinSpec::LeftSemi/LeftAnti` 映射，仍要求 BuildRight、非 null-aware。仅输出左侧原属性/类型/nullable，保留左分区；右侧重复匹配不放大左行，左侧重复按行袋保留。以固定 Spark 4.0.1 的 [HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala) `semiJoin/antiJoin/output/outputPartitioning` 及 [ExistenceJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/ExistenceJoinSuite.scala) 的 BuildRight BHJ、重复/NULL/残余 ON 分支为依据：Semi 判断存在完整 ON 匹配，普通 Anti 判断不存在；NULL 左键在普通 Anti 保留，空 RHS 时 Semi 为空、Anti 返回左侧。`NOT IN` 的 null-aware anti 继续拒绝，不把 UNKNOWN 当 FALSE 匹配。任务仍沿既有 DuckDB SEMI/ANTI lowering，实读固定 DuckDB 2.0.0 `NextSemiJoin/NextAntiJoin/NextSemiOrAntiJoin` 按 found_match 选择原 probe 向量；不提前按等值键丢弃重复 build 候选，不新增 C++ 计算、Stage、wire 或 codec。

新增 `native_left_semi_broadcast_join_rdd_execution` / `native_left_anti_broadcast_join_rdd_execution` 沿原双 Worker、资源预算与180秒超时，各定义9场景及基础重放：BIGINT NULL 键/值、重复文件/键、复合键、残余 ON 全失败、左侧 P/F、空左右/双侧及非空 build。使用独立 SQL SEMI/ANTI JOIN 双向 EXCEPT ALL 核完整行袋，同时断言仅左输出与分区、完整 build map 域及无 probe Shuffle；Semi 的上方 IS NULL 场景不叠加必然拒绝 NULL 的残余 '<'，Anti 则保留该组合观察 UNKNOWN 非匹配。RDD 单测定义左属性/分区域、广播 Task 资格、BuildLeft 及 null-aware anti 拒绝；Inner/LeftOuter BHJ 与原 SHJ 入口保留。测试代码已接入，**按用户要求未编译、未运行测试或检查器**，不宣称执行结果或生命周期验收通过。

剩余：本批限定之外的 build/stream 父族、其他 JoinType/BuildLeft、null-aware anti、共享哈希状态、广播专用统计/限制/期限、AQE 和宽域取消/恢复实证；无 hint PG Join 仍无本批验收。完整 statement properties、BindingEnvironment 与类型/函数全域资格沿现有 Task 依赖；PG 源码和 DuckDB 内核未改。


RightOuter BHJ 只准入 BuildLeft、非 null-aware；复用同一固定 Scan/确定性 P/F 资格。`do_execute` 根据实际 build side 先取得左 BroadcastExchange 的闭合声明，再执行右 stream；backend、RDD 的 physical child/完整键及封存 Schema 复验跟随实际角色。`logical_input` 将逻辑左右与 stream/build 区分，RDD 仍只依赖右 stream，build collection ResultStage 指向完整左来源。EP 左右输入不互换，`JoinSpec::Right` 保原输出次序，左输入为 ReplicatedBuild、右输入为 PerPartition；Task source port 1 为 build、port 2 为 probe，现有 `NativeBroadcastJoin{1,2}` proof 在编码和恢复时复验。无新 Stage、公共协议、数据 codec 或状态权威；RightOuter BuildRight、LeftOuter/LeftSemi/LeftAnti BuildLeft、FullOuter 与 null-aware 继续拒绝；RightOuter BNLJ 接缝见下节。

本次实际核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BroadcastHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) `requiredChildDistribution/outputPartitioning/doExecute/multipleOutputForOneInput`、[HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala) 的 RightOuter 输出/stream 属性与 `outerJoin`，以及 [OuterJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 RightOuter BuildLeft BHJ、重复、残余 ON 和空输入场景。采用先完整 build 再按 stream 分片消费、完整 ON 才算匹配、右行保留与左 NULL 扩展；本地仍使用现有 DuckDB RIGHT lowering，不移植 JVM HashedRelation、逐行循环或 spill。失败、取消、重建及资源退出仍沿原 build Job、OutputTracker 与 Task/RAII；本次未改变这些状态转换，也未实测。

配套 `native_join_rdd` 断言真实左 build 声明、右 OneToOne/分片、nullable/身份、Task build/probe 端口及错误 build 声明拒绝。新增 `native_right_outer_broadcast_join_rdd_execution`（`--broadcast-right-join`）复用双 Worker、原资源预算/180 秒超时，按真实左 build / 右 stream 文件域核 Stage/Task，独立 RIGHT JOIN SQL 双向 EXCEPT ALL 覆盖 NULL、重复、复合键、残余 ON、上方左值 IS NULL、左右/双侧 typed-empty、非空左输入 NULL 扩展与 EP 重放；原 collection Job 生命周期夹具继续使用实际 build provenance。**源码已接入，以上为未执行断言；按用户要求未编译、未运行测试或文档检查。** PG 与 DuckDB 内核未改，不承诺无 hint PG 默认选型。

广播左右侧共享合同：`execution/joins/native_broadcast_join.hpp::NativeBroadcastJoinSides` 只保存逻辑 build/stream 两侧索引和限定的支持矩阵；Inner 任意侧，RightOuter 仅左 build，LeftOuter/Semi/Anti 仅右 build。BHJ/BNLJ execute、QE、RDD boundary/validate 使用同一准入；BHJ 仍额外拒绝 null-aware，Hash/Identity mode 仍按具体算法分别复验。`NativeBroadcastJoinPlanningRDD::sides/logical_input/key_ordinals` 统一实际 owner 与逻辑键映射；EP 消费域、真实 build collection、Task source 端口由这两个索引派生，逻辑输出左右不交换，只有 stream RDD 拥有 OneToOne 依赖。该值对象不是新状态权威，不登记/选择输出或缓存 ready 状态。

Inner BuildLeft BHJ 使用已有 broadcast codec 及 source build1/probe2；Inner BuildLeft BNLJ 使用已有 **format64 / Task76**（原 encoder、Worker proof 和 dispatch 门禁保持），RightOuter BuildLeft BNLJ 保持 format34。没有新增公共协议、Stage、逐行数据编码或匹配状态机制；PG/DuckDB 内核不改。局部 Join/内存/spill 继续由 DuckDB 承担，完整 build 准备先于 stream 消费、失败/取消/重建/回收沿原 Job/OutputTracker/Task/RAII。

本批实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BHJ](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) 的双侧 required distribution、build 广播先于 stream、Inner 重复匹配/输出分区；[BNLJ](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 的侧角色、innerJoin/outerJoin、doExecute、输出属性和 defaultJoin 全局匹配边界；[InnerJoinSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/InnerJoinSuite.scala) 的左右 build BHJ/BNLJ、重复/NULL/匹配场景，并复核此前 RightOuter 的固定 OuterJoinSuite 依据。采用角色、完整输入域和完整 ON 行袋语义，不迁移 JVM 行数组/哈希表、codegen、Driver 收集或 Spark 专属广播资源控制，保留前述适配差异。FullOuter 广播及保留 build 侧的相反组合留作后续，不因已有 FullOuter SHJ 而开放。

新增 `native_inner_build_left_broadcast_join_rdd_execution`（`--broadcast-build-left-join`，11场景/基础重放）与 `native_inner_build_left_broadcast_nested_loop_join_rdd_execution`（`--nested-build-left-join`，15场景/基础重放），沿原资源4/180秒双 Worker。覆盖独立 INNER JOIN SQL 双向 EXCEPT ALL、NULL/重复、复合键/残余 ON、空左/右/双侧、全候选失败、上方 P/F 与重复标签、输入 P/F 及左投影重排、完整左 build map 域/右 stream 分片/2Stage；BNLJ 额外覆盖比较/OR/闭区间。原 BuildRight 与 RightOuter BuildLeft 模式保留；`native_join_rdd` 增补 Inner 两种算法的真实依赖/分片/逻辑输出/端口与现有 format64、错误 mode/外来声明/错误 stream 拒绝。**现有证据限于源码与静态核对。编译、网络执行、重放和生命周期均缺少匹配制品的运行证据。**

<a id="native-broadcast-nested-loop-rdd"></a>
#### 普通 Inner 双 build side、LeftOuter/LeftSemi/LeftAnti BuildRight 与 RightOuter BuildLeft BroadcastNestedLoopJoin（源码接入，未编译/未测试）

`BroadcastNestedLoopJoinExec::do_execute` 按固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的广播先于 streamed 初始化顺序，经原 backend、`NativeBroadcastJoinPlanningRDD` 和 `NativeBroadcastJoinRDD` 进入真实 EP。开放普通 Inner + BuildLeft/BuildRight、LeftOuter/LeftSemi/LeftAnti + BuildRight，以及 RightOuter + BuildLeft；两侧仍要求正分区域、非零业务列、无缓存/Checkpoint、固定 Scan 与确定性 Project/Filter。`IdentityBroadcastMode` 与 BHJ 的 `HashedRelationBroadcastMode` 分别复验，不借等值键或伪造 Hash family 来表示非等值 Join。LeftOuter/LeftSemi/LeftAnti BuildLeft、RightOuter BuildRight、Cross 类型及 FullOuter/LeftSingle/Existence 等 BNLJ 仍在 execute 边界拒绝；本增量不实现全局 build-match 协调。

上游实际核读 `BroadcastNestedLoopJoinExec.scala` 的 requiredChildDistribution/output 属性、boundCondition、innerJoin、doExecute 和 defaultJoin 的 matched-bitset/fold 分界；`sql/catalyst/.../physical/broadcastMode.scala` 的 Identity 原始行数组；`BroadcastExchangeExec.scala` 的 collect→mode.transform→broadcast、异常 promise 与超时取消；`InnerJoinSuite.scala` 的 BuildRight BNLJ、单匹配、重复匹配、无匹配及 NULL fixture。采用完整 build 输入、逐 streamed 分区独立计算、完整 ON/NULL 非 TRUE 不匹配、重复行袋和 streamed 分区域。未运行上游测试，也未迁移 JVM 数组、逐行嵌套循环、codegen/numOutputRows metrics、Driver 数据收集及 Spark 专属广播行数/大小/超时控制；这些控制项与已有广播适配的差异保持。本地算法、内存及 spill 仍归 DuckDB。

EP 使用已有 `PartitionedNestedLoopJoinNode`（BuildRight 为 stream0/replica1，RightOuter BuildLeft 为 stream1/replica0，cartesian=false）与原 Broadcast Exchange，Task 编译复用 `compile_native_broadcast_nested_loop_join` 和现有 partitioned nested-loop codec（BuildRight 的 native ports probe1/build2，RightOuter BuildLeft 为 probe2/build1）。没有新增 wire、Stage、数据编码或匹配状态权威；广播 collection ResultStage/ActiveJob、选中完整 map 域、失败/取消与释放沿[既有 collection Job](spark-scheduler.md#native-broadcast-collection-job)。Master 不收集业务表行，Worker 消费完整选中 build 输入；probe 保留原源分片且无 Shuffle。

配套源码用例：`native_join_rdd` 覆盖实际 identity 声明、单 streamed 依赖、无 Hash 键的 Task 资格、伪造/外来 build、BNLJ 错误 hashed mode、BHJ 错误 identity mode 和越界 Join 类型；`native_broadcast_nested_loop_join_rdd_execution` 复用资源4/180秒双 Worker fixture，定义13场景与基础场景重放（`<`、`>`、`<=`、复合/残余 ON、OR、闭区间、NULL/重复、空左右/双侧、上方 Project/IS NULL），用独立 SQL 双向 EXCEPT ALL 核行袋、完整 build map 域与2Stage。还复用本次计划上的 collection 生命周期断言。本批网络用例通过逻辑 BROADCAST hint 选择 BNLJ；不宣称无 hint/PG Join 的运行覆盖。以上全部用例均未运行；当前无编译或运行正确性、性能证据。PG 源码与 DuckDB 内核未改。

LeftOuter 增量沿相同 `do_execute`、QE、RDD 资格和 EP 类型映射，使用已有 native LEFT lowering 与扩展非等值 codec34，不新增协议/Stage。实读上述 pinned Spark `BroadcastNestedLoopJoinExec.scala::outerJoin`（133–190）、`output/outputPartitioning`、`doExecute` 的 LeftOuter/BuildRight 分支，以及 `OuterJoinSuite.scala` 的 BuildRight BNLJ、重复匹配、完整残余 ON 与空输入期望。每条左行只把完整 ON 为 TRUE 的候选计为匹配；全部为 FALSE/UNKNOWN 或空右侧时补一次右侧 NULL，成功重复匹配仍按行袋输出。保留左侧属性/分区，右侧属性保持身份/类型但 nullable=true；不采用需全局 bitset/fold 的保留 build 侧路径。现有 `compile_native_join_impl` 将完整 ON 留在候选对域，再由 DuckDB 执行 LEFT；没有新增 C++ 逐行匹配或本地内存/spill 实现。

新增 `native_left_outer_broadcast_nested_loop_join_rdd_execution` 沿资源4/180秒及双 Worker，定义14场景与基础重放，除上述非等值/OR/区间外，增加所有候选完整 ON 均失败的独立场景，并保留上方 IS NULL、空左右/双侧、非空输入列的公开 NULL 扩展、完整 build map 域和2Stage检查。RDD 用例增补 nullable/身份/左分区及 codec34/角色断言，继续拒绝 LeftOuter BuildLeft、RightOuter BuildRight 和 FullOuter。所有用例均未编译/未运行；不声称网络、取消/重试、性能或 PG 无 hint Join 已验收。

普通 LeftSemi/LeftAnti BuildRight 增量沿同一广播 RDD/collection Job，把 EP 类型映射到已有 `LeftSemi` / `LeftAnti`，复用 native SEMI/ANTI 与扩展 codec34；无新协议、Stage、数据编码或匹配权威。实读固定 Spark `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `BroadcastNestedLoopJoinExec.scala::leftExistenceJoin`（195–234）、doExecute/output 属性和 `ExistenceJoinSuite.scala` 的 BuildRight、无条件、重复、非等值复合条件与 NULL 样例。采用完整 ON 为 TRUE 的存在性：Semi 有匹配则保留原左行，普通 Anti 无匹配才保留；右侧重复不放大输出，左侧重复按行袋保留。FALSE/UNKNOWN 均不算匹配，空 RHS 时 Semi 为空、Anti 保留左行；输出仅原左属性/类型/nullable 与左分区。本批不移植 JVM exists/filter 或 BuildLeft 全局匹配位图，不开放 ExistenceJoin、LeftSingle 或 null-aware NOT IN，单机计算和资源仍归 DuckDB。

新增 `native_left_semi_broadcast_nested_loop_join_rdd_execution` / `native_left_anti_broadcast_nested_loop_join_rdd_execution` 沿资源4/180秒双 Worker，各定义14场景与基础重放：完整非等值/复合/残余/OR/区间 ON、全候选 ON 失败、NULL/重复、空左/右/双侧、上方 Project/IS NULL、仅左输出、完整 build map 域和2Stage。所有额外场景携带真实 Semi/Anti 类型，SQL SEMI/ANTI 双向 EXCEPT ALL 提供独立行袋期望；Semi 的 IS NULL 去掉必然拒绝 NULL 左值的残余比较，Anti 保留该 UNKNOWN 分支。RDD 用例补充有/无 ON 的 codec34/左右角色、仅左元数据/分区与 BuildLeft 拒绝。全部用例未编译/未运行，静态接通不代表网络、恢复/取消或性能已验证；本批网络选择使用逻辑 BROADCAST hint，PG 源码和 DuckDB 内核不改。

RightOuter BuildLeft 增量沿上述 Identity 广播路径，`do_execute`、QE 和 backend 选择真实左 BroadcastExchange，RDD 的 build/stream 与逻辑左右映射复用 BHJ 已有接缝。仅右 stream 保留 OneToOne 依赖/原分片，左 build 通过原 collection Job 完整准备；EP 映射 `JoinSpec::Right`，使用原 extended nested-loop **format34**，native build/probe 为1/2，无新增协议/Stage/匹配状态。完整 ON 为 TRUE 才算匹配，FALSE/UNKNOWN/空左输入为每条未匹配右行补一次左 NULL；重复匹配按行袋保留，左侧保 ExprId/类型但 nullable 扩展，右侧属性/partitioning 不变。局部仍由现有 DuckDB RIGHT lowering 计算，不移植 JVM 数组、逐行循环或内存/spill；PG 和 DuckDB 内核不改。FullOuter 和保留 build 侧的相反组合继续拒绝，不引入全局 matched-bitset/fold。

本次实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BroadcastNestedLoopJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 的 stream/broadcast、Identity 分布、输出属性、`outerJoin` 和 `doExecute` RightOuter BuildLeft 分支，以及 [OuterJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 BuildLeft BNLJ、RightOuter、重复/完整残余 ON 与空输入期望。采用先 build 再分 stream 消费和保留侧语义；失败、取消、重建、退出仍沿既有 Job/OutputTracker/Task/RAII，未改变其状态转换。

新增 `native_right_outer_broadcast_nested_loop_join_rdd_execution`（`--nested-right-join`）沿资源4/180秒双 Worker 夹具，定义14场景及基础重放：`<`、`>`、`<=`、复合/残余 ON、OR、闭区间、全候选失败、NULL/重复、空左/右/双侧、上方左 IS NULL、非空左输入的 NULL 扩展；核真实完整左 build 域、右 stream 分片、2Stage 和独立 RIGHT JOIN SQL 双向 EXCEPT ALL。`native_join_rdd` 增补实际左 Identity build、右依赖/分片、输出属性、format34/端口及错误 mode/外来 build 拒绝；原 RightOuter BuildRight 和 FullOuter 负例保留。**源码已接入，按用户要求未编译、未运行测试或文档检查，尚无运行验收证据。**

<a id="join-selection"></a>
## SparkStrategies.JoinSelection

[JoinSelection 接口](../../modules/query/execution/include/lemo/execution/spark_strategies.hpp)及[实现](../../modules/query/execution/src/join_selection.cpp)按固定 Spark 4.0.1 `SparkStrategies.scala:174–418` 移植完整选型分支，复用永久 Join LP、ExtractEquiJoinKeys、ExtractSingleColumnNullAwareAntiJoin、JoinSelectionHelper 和五种具体 Join PP。每次匹配返回一个候选，左右输入通过 planLater 延迟规划；没有自建整查询 native 算子或 Gather fallback。

等值分支先判 hash 资格；有 hint 时按 BHJ → hinted SMJ → SHJ → hinted Cartesian 的源顺序尝试，不适用时进入普通顺序 BHJ → SHJ → SMJ → Cartesian → BNLJ。LeftSingle 不允许 SMJ。BHJ/SHJ/SMJ 接收提取后的 otherCondition，Cartesian 和最终 BNLJ 接收原始完整 ON（包括已提取的等值条件）。单列 NAAJ 保持独立模式分支，固定 LeftAnti/BuildRight/无 residual/NAAJ=true；其源分支不受自动广播阈值或普通 hash 资格判断约束。关闭该优化后保留普通 anti 的完整条件。

非等值分支先按 JoinType/大小计算 desiredBuildSide，随后按 hinted Broadcast NL、hinted Cartesian、普通 Broadcast NL、普通 Cartesian、最终 Broadcast NL 的源流程选型；NO_BROADCAST_AND_REPLICATION 的两侧排除及 requiredBuildSide 复用 helper。特别保留代码实际行为：只有一侧符合广播条件时直接采用该侧，不根据上方源注释另加 outer-side 过滤。所选 BNLJ 的全局匹配协调/局部执行资格仍以[BNLJ 合同](#broadcast-nested-loop)为准；选型存在不代表该执行分支已经接入。

JoinSelectionConfig 保存 JoinSelectionOptions、BHJ 展开配置和 shuffled requireAllClusterKeys 的查询配置快照；尚无全局 session/config 权威。Spark UnsafeRowUtils 的 hash 稳定性与 RowOrdering.isOrderable 分别由必需的 HashKeySupport(key)、OrderableKeys(keys) 后端事实接口替代；Literal.default 沿既有显式原生工厂，不能在 planner 中计算值或假定所有 native 类型可哈希/排序。默认原生能力工厂及完整 BindingEnvironment 未安装。提供者缺失在构造时拒绝，提供者/统计异常传播，不吞异常伪装成普通 fallback。左右统计的读取及分支短路按源保留：等值单侧显式 hint 可避免大小读取，双侧 hint 需选较小侧；非等值 desiredBuildSide 仍按源提前求值。

hint 诊断复用既有 HintErrorHandler：hint-only 无可用 build side 时报告对应左/右提示；hash 不支持则按源跳过该 build-side 诊断；非等值 Merge/ShuffleHash/PreferShuffleHash 报告 no equi-join keys，选择 leftHint.orElse(rightHint) 的源优先级。QueryPlanner 继续拥有候选展开、占位替换和逻辑链接；默认 SparkPlanner 策略序列、Analyzer/Optimizer 前置与生产入口仍未安装。 固定 `SparkStrategies.scala:177–199` 的 joinType.sql 在真正匹配的非法 hint 诊断函数内才求值；无关算法的空候选不能提前读取内部 ExistenceJoin 的 SQL 名称。[选型回归](../../modules/query/execution/tests/join_selection_test.cpp)覆盖合法 SHUFFLE_HASH/MERGE 不触发无关诊断，以及实际非法 BROADCAST 仍传播源错误。

实际核读固定 `JoinHintSuite.scala:437–467,605–633,694–707` 的优先级、不适用 hint 回退、非法 build side 单次诊断、非等值诊断；`JoinSuite.scala:153–204,1222–1258` 的普通节点选择与 NAAJ 模式。源 unsortable 测试在 200–204 是注释，不能作为有效覆盖；hash/orderable 同时不合格的回退以源码分支衍生的能力夹具验证，不冒称来自已运行上游测试。上游 JVM suites 未运行。

[spark_join_selection](../../modules/query/execution/tests/join_selection_test.cpp)覆盖五种选型、hint 优先级/两侧选择/非法侧诊断、NULL-safe 两组 keys、完整 ON 与 residual 区别、LeftSingle 禁用 SMJ、禁广播/复制、NAAJ 独立分支/关闭路径、类型及统计错误传播。真实 SparkPlanner 的嵌套显式 hint 路径完成递归占位替换，再经 EnsureRequirements/ValidateRequirements 验证；[spark_native_join](../../modules/engine/duckdb/tests/spark_join_test.cpp)另验证 LP → JoinSelection → 输入准备 → 完整原生 Task 的 LeftOuter BHJ 与空/NULL RHS 的 NAAJ 结果。输入由测试提供给已声明的广播边界，尚不是实际传输/跨 Worker 证明。

[Join size-only 统计与 distinct-key 传播](catalyst-logical-plan.md#join-statistics)已按源接入，无 hint 的嵌套 Join 及嵌套 NULL-safe 的选型/必要准备已有测试覆盖；同一 Literal 工厂由 JoinSelection 贯穿到统计快照。CBO JoinEstimation 和其他未迁统计节点仍未闭合；默认 session/type provider、完整 Optimizer/JoinSelection 安装、Exchange runtime、AQE/恢复和生产切换继续保留为依赖，不能宣称端到端 SQL 规划闭合。


<a id="query-execution"></a>
## QueryExecution：阶段权威与准备交接

[永久接口](../../modules/query/execution/include/lemo/execution/query_execution.hpp)与[实现](../../modules/query/execution/src/query_execution.cpp)按固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `QueryExecution.scala:61–280,492–517,569–594,660–681` 接入阶段链。该类归既有 `lemo_spark_execution`，调用真实 Analyzer、Optimizer 和 SparkPlanner；不是旧 DuckDB 全局规划器的包装，也未切换生产入口。完整默认 Analyzer/Optimizer、默认物理准备及 RDD/backend 仍未完成。

| 源码合同 | 当前C++交接 |
|---|---|
| 96–121 / analyzed | 使用原logical身份进入Analyzer.execute_and_check，不在分析前clone；在analysis phase成功后通知analyzed。普通失败通知analysis_failed并保留原异常；bad_alloc和原生Cancelled透传，不作为普通analysis_failed |
| 123–170 / commandExecuted | 保留SKIP/NON_ROOT/ALL模式。SKIP直接保留analyzed；NON_ROOT只处理普通树children，保留根Command；ALL处理根及嵌套Command。eager先ready、再由Session.execute_plan构造内部QE，经真实SQLExecution scope收集完成结果并构造CommandResult；全Command Union选SKIP、单Command选NON_ROOT。实现与未接生产范围见[命令执行与结果](#sql-command-execution) |
| 173–190 / normalized与withCachedData | normalization按原扩展规则顺序fold并记tracker调用及PlanChangeLogger；cache前执行assert_analyzed/assert_supported。原生会话的缓存登记表为空、没有归一化规则且normalized与已校验的analyzed是同一节点时，保留阶段clone并省略空查找；优化器仍校验自己的输入。其余情况在active session scope中将normalized.clone交给应用planning heap共享的CacheManager。登记/替换与剩余边界见[缓存生命周期](#sql-cache-lifecycle) |
| 194–212 / optimizedPlan | commandExecuted在optimization计时之前完成；phase内调用optimizer.execute_and_track(with_cached_data.clone, tracker)，对结果set_analyzed，避免后续重复分析 |
| 216–229 / sparkPlan | 先完成optimizedPlan再计planning；对优化LP副本构造ReturnAnswer，调用真实SparkPlanner并取首个候选，不另写策略选择器；保留源protected planner动态覆盖点 |
| 231–250 / executedPlan | 先assert_optimized，planning内依源参数顺序求preparations，再clone候选并顺序应用物理规则。成功后才ready；失败保留原异常，不发布ready。普通sparkPlan完成本身不代表可执行 |
| 252–254 / lazyToRdd | 本批先executedPlan.execute、再读取typed session SQLConf，构造正式SQLExecutionRDD；源码参数顺序在C++显式顺序求值。成功/普通失败由独立LazyTry缓存；不直接返回父RDD绕过配置包装 |
| 569–580 / prepareForExecution | 原foldLeft及逐规则/Preparations日志；返回物理树仍归后续SparkPlan/Task执行，不插入算子间导入、导出或物化 |
| 73–76 / isLazyAnalysis | 普通lazy初始化，仅查主查询普通树和表达式中的LazyExpression，不进入表达式子查询；与阶段LazyTry区分 |
| 68,500–517 / 身份及模式 | 原子query id、CommandExecutionMode及ShuffleCleanupMode三值描述；cleanup目前仅保留元信息，没有据此声明执行后文件删除或节点迁移能力 |

各阶段使用已有LazyTry分别缓存成功结果和普通失败；多次getter不重做该阶段或重复副作用。assert_analyzed仍按每次调用向会话的analysis-error事件接口交付当前QueryExecution身份及AnalysisException，区别于只初始化一次的analysis_failed通知。分析、优化、候选与准备之间使用正式TreeNode.clone，保留输出身份/分析状态并隔离阶段后写入的tag。计时仍归QueryPlanningTracker，不额外创建另一份阶段状态表。

`QueryExecutionSession`是固定源码SparkSession/SessionState/SharedState协作者的PG查询上下文适配面：提供typed Analyzer/Optimizer/SparkPlanner/SQLConf、原normalization扩展、active scope、cache owner交接、batch支持检查和analysis-error事件。`activate_query()`在真实`activate()`范围外安装/恢复generic active Session，`execute_plan()`与`spark_context()`对应源同包协作者；这些接口不证明NativeReadSession已安装完整生产命令运行时。它没有替换整阶段的通用回调列表；默认缓存路径消费真实共享manager，空registry为实际miss，checker不默认假成功。阶段顺序、clone位置、LazyTry和ready时点均只归QueryExecution；真正PG session、目录/绑定配置及缓存生产provider仍待入口组合层装配，缓存源码职责与缺口归[唯一说明](#sql-cache-lifecycle)。C++既有异常身份直接传播；不伪造JVM NullPointer/Assertion/MatchError分类、可修改调用栈或监听器执行环境，具体原生内部错误分类与事件交付另列待办。

本次源码与测试依据：实际核读上述QueryExecution范围、SessionState.scala:71–139，以及QueryExecutionSuite的SPARK-28346阶段tag隔离、execution日志、SPARK-35378 eager命令、SPARK-44145两类ready案例与其tracker callback。补读LazyTry.scala及Utils.scala:1376–1405确认普通失败的Try缓存；不宣称JVM caller stacktrace已移植。QueryExecutionSuite未据此证明normalize/cache顺序、完整preparations名单或失败初始化次数；这些边界由本地聚焦断言补充，而非冒称上游已有对应测试。

[spark_query_execution](../../modules/query/execution/tests/query_execution_test.cpp)使用明确标记的Analyzer/会话/物理叶夹具、源允许的custom Optimizer/QueryExecution扩展，实际组合BooleanSimplification、SparkPlanner和EnsureRequirements，覆盖阶段惰性、原分析身份、LP/PP clone及tag隔离、首候选、普通ready时点、active scope退出、normalization计量/准备日志、分析/归一化/候选/准备失败缓存；命令模式与真实结果的新增集成断言见[本批验证边界](#command-execution-validation)。没有执行生产PG、完整默认分析/优化/准备链、数据Task、分布式命令或缓存命中，也没有以可计算的fixture替代DuckDB。

| 所属模块 / 待办或真正阻塞 | 影响与完成条件 |
|---|---|
| query-context / SQLConf与SQLExecutionRDD | [固定源/当前结构/首批永久接口](catalyst-catalog.md#sqlconf-core-port-map)已核对；SQLConf专属registry与普通实例已实施；Task只读/get/scope限定宿主机制已实施，API桥/17项typed声明已有，generic active Session词法绑定已接，完整API/scheduler宿主仍未接入。SQLExecutionRDD已按当前配置原语接入原捕获/父iterator scope，真实API/会话宿主和完整preparations仍阻塞默认组合，不能用Options快照冒充该宿主 |
| execution / 完整preparations | [三个物理规则](#physical-preparation-rules)及[Limit/Offset排序补偿](#limit-offset)已接入当前节点域，默认preparations仍明确拒绝。须按531–563保留AQE插入、bucket/DPP/子查询、冗余Project、EnsureRequirements、Limit/Offset sort、聚合替换、冗余Sort/WindowGroupLimit、bucket scan及reuse顺序；列式转换/codegen由DuckDB完整Task机制做必要适配，不照搬JVM行计算，也不跳过分布要求。对应规则与native资格接入后才能允许默认executedPlan |
| execution / CommandResult与eager执行 | 分类、内部QE模式、ready前置、CommandResult与真实原生结果所有权已接；尚缺通用Union/runJob collector、完整生产命令与Session装配，见[唯一范围说明](#sql-command-execution)。不改变表写提交权威 |
| execution/runtime / SQLExecutionRDD与cleanup | [SQLExecutionRDD配置捕获与iterator scope](#sql-execution-rdd)已由QueryExecution.to_rdd实际构造并有native Task夹具；SQLExecution ID/root/registry、配置传播与native事件源码已接；生产listener绑定、Session tags/artifacts及非默认Shuffle cleanup仍缺，见[SQLExecution范围](#sql-command-execution)。原生RDD/Task与真实Session/默认preparations的完整组合仍缺。没有直接返回父RDD，也没有由包装器接管Shuffle清理或提交权威 |
| integration / 会话与默认内核 | PG/native查询快照、batch checker及analysis-error事件仍需核完整装配，默认Analyzer/Optimizer也未闭合。共享cache manager与typed options已写入，生产CacheRuntime及Session/catalog/action hosts仍缺，见[缓存生命周期](#sql-cache-lifecycle)。提供这些真实所有者并验证完整链后才能切换生产，不能以fixture为入口 |
| execution / 非阻塞覆盖细节 | SQL scripting、observed metrics、explain/redaction/debug输出、JVM专属错误诊断映射尚未移植。分别按原模块补齐并验证；当前未声明支持，不以它们全部完成作为下一主干结构推进的前提 |
| util / 原生取消分类 | QueryExecution分析层不把Cancelled通知为普通analysis_failed；已有通用LazyTry仍会缓存Cancelled，原生取消与Scala NonFatal/Task取消的对应及重试条件尚未完整核实。后续按固定取消源机制统一验证，不以当前普通失败测试宣称取消/恢复合同完成 |


<a id="sql-command-execution"></a>
## SQLExecution、命令副作用与完成结果

本节记录源码已接入范围，**本批尚未编译、运行测试或完成独立 review**。不表示 SQLExecution、commands、SparkPlan collection 或生产 PG→EP 已整模块闭合；既有读查询/表写报告不覆盖本批制品。固定来源统一为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，文件身份沿[移植清单](spark-porting.md)核对。

| 固定源码与职责 | 当前源码交接与必要适配 |
|---|---|
| `SQLExecution.scala` 全文；`SQLConf.scala` 的 interruptOnCancel 声明 | [SQLExecution](../../modules/query/execution/src/sql_execution.cpp) 保留独立原子 execution ID、嵌套 root ID、执行到 QE 的登记期、withNew/withExecutionId、spark 前缀 SQLConf 传播及成功/失败事件。ID 不借用 QE.id；registry 是 planning owner 的 managed host service，以 Member/Trace 持有查询，不在 native global map 保存 Borrow/Root。generic active Session 为同步词法作用域。 |
| `QueryExecution.scala` 的 `commandExecuted/eagerlyExecuteCommands`；`CommandResult.scala` / `CommandResultExec.scala` | [QE](../../modules/query/execution/src/query_execution.cpp) 保留 ALL/NON_ROOT/SKIP 与单命令/全命令 Union 分类，ready 位于内部 QE 创建之前；真实 SQLExecution scope 内收集后才构造[CommandResult](../../modules/query/execution/include/lemo/execution/command_result.hpp)，持有原 output、command LP/PP 和完成结果。BasicOperators 选择[CommandResultExec](../../modules/query/execution/src/command_result_exec.cpp)，不把副作用改成普通关系计算重放。 |
| `command/commands.scala`、`DataWritingCommand.scala`、`datasources/v2/V2CommandExec.scala` | RunnableCommand/Leaf/Unary、[ExecutedCommandExec](../../modules/query/execution/src/command/executed_command_exec.cpp)、[DataWritingCommandExec](../../modules/query/execution/src/command/data_writing_command_exec.cpp)、[V2CommandExec](../../modules/query/execution/src/datasources/v2/v2_command_exec.cpp) 保留 run、普通 lazy 成功缓存、真实 Session/child、输出 Schema 校验与 collect/iterator/take/tail。失败不发布普通 lazy 结果，可再次执行；外围 QE 阶段另由 LazyTry 缓存普通失败，二者不能合并成一个缓存政策。 |
| `commands.scala` 的 Explain/External；DataWritingCommand 辅助职责 | Explain 保留 supervising leaf 与 executePlan(SKIP)，输出经原生 VARCHAR collection；解释格式由 typed formatter 适配。ExternalCommandRunner 由 typed native registry 替代 JVM class loading，未安装插件不假执行。DataWritingCommand 的输出重命名、写指标、统计 tracker 与非空 CTAS root 检查沿实际 filesystem inspector；远程路径须提供真实 provider，局部 filesystem inspector 不冒充 HDFS。 |
| `metric/SQLMetrics.scala`、`datasources/BasicWriteStatsTracker.scala` 与写统计接口 | [SQLMetric/SQLMetrics](../../modules/query/execution/src/metric/sql_metrics.cpp) 保留原累加器注册身份、初值/reset/add/merge、average 定点缩放与 native driver accumulator 事件；managed metric map 只接受经专属factory封装的 native metric。 [BasicWriteJobStatsTracker](../../modules/query/execution/src/datasources/basic_write_job_stats_tracker.cpp) 沿文件状态/XAttr、分区去重、Task output metrics、Task/job commit timing 汇总并投递同一 Context listener bus；统计不拥有写提交或选中 Attempt 权威。 |
| `SparkPlan.scala` 的 executeCollect/Iterator/Take/Tail；`RDD.scala` 的 parallel collection 消费角色 | [CollectedPlanResult](../../modules/query/execution/include/lemo/execution/collected_plan_result.hpp) 统一原计划/子查询完成结果，持有既有 LocalRelationData；[native adapter](../../modules/query/integration/include/lemo/cli/native_plan_result.hpp) 组合原 DuckDB collection，不新增行/值 serde。SparkPlan 入口委托 typed backend；CommandResult 与各 command 可直接消费自身已完成结果。 [completed_result.cpp](../../modules/query/spark_task/src/completed_result.cpp) 提供不可变 native snapshot 的真实切片RDD，native core不持有规划图，managed view持有PP；原生计算及内存仍归 DuckDB。 |

### 作用域、事件与异常顺序

默认 DoNotCleanup 路径按固定源码执行：body/规划失败保留为 end-event 的 failure；内层 end-event finally 完成后执行 SQLConf finally，最后 outer finally 依次移除 registry、恢复 execution ID、清除属于本 execution 的 root ID、恢复 interrupt。显式 finally helper 保存 pending exception，cleanup 失败替换原 body 或前层失败；外层 finally 仍执行，同层首个恢复失败即停止后续语句。interrupt 初始化在 outer try 之前，SQLConf 属性安装在自身 try 之前；不能用事务式 rollback 或析构中 throw/terminate 改写这些边界。

SQLExecutionStart/End 及 driver accumulator 事件只保存自有标量/字符串元数据，沿实际 `SparkContext.listener_bus()` 投递，不持有 QE 原生裸指针或另建事件状态权威。当前 **NativeSparkContext 尚未提供生产 listener_bus 绑定，ExecutionListenerManager/UI consumer 也未安装**；夹具的真实 LiveListenerBus 缓冲不证明生产监听闭合。缺 bus 明确失败，不制造成功通知。完整 SparkPlanInfo、Explain/UI 模式、配置差异/redaction 和 Session managed tags/artifact resources 尚缺；非 DoNotCleanup 模式缺原生 shuffle IDs/migration provider，明确拒绝，不宣称清理已发生。

跨线程捕获使用 host executor 与 owner dispatcher；仅外部生命周期 attachment 显式持有 Session Root，回到同 owner 后同步借用，不让 native RDD 长期持有 Borrow/Root。必要运行时差异是 ThreadContext/Session 词法 guard 在失败时也退栈并复原，避免复用 owner 线程泄漏 frame/session；固定 JVM helper 的 Session/local props reset 位于 normal path，不能据此破坏 C++ owner 不变量。这项适配不改变 Task/Attempt、输出选择或表提交权威。

### 完成结果与通用收集的缺口

CommandResultExec 的 collect/take/tail 从已经完成的原生 collection 取数据并更新原 numOutputRows/driver metrics；doExecute 使用原 `min(rows, defaultParallelism)` 切片，空结果为零片。ExecutedCommand/DataWriting/V2 的 doExecute 保留源单片 parallelize 职责。完成结果RDD按真实分区身份读取独立原生 batch cursor，CommandResult metric 经注册ID的 reset Task copy 更新，不由 Task 直接修改driver accumulator。BasicWriteJobStatsTracker 的 Task attachment 同样显式使用实际 TaskContext 的 write_replace/read_object；无参入口没有实际 TaskContext 时拒绝，有指标的 finalize 必须回到创建 Task。无指标的直接统计仍允许无 TaskContext。

这些RDD只是完成数据的 parallel collection，**不是 NativeBatchPlanningRDD**，没有自动获得 native region/Union 消费资格。真实 native Union 现有门禁不能接纳该完成结果view；全Command Union 的分类已翻译，但其实际 executeCollect 仍缺通用 `runJob` collector。普通 SparkPlan collect 与 iterator 的通用调度/结果归并、executeTake/executeTail 的源分区探测/放大算法及 native backend 生产实现均未补齐；typed `collect_plan_ready/take_plan_ready` 接口不是这些算法已经实现的证据。不能用测试覆写 Union.collect、固定返回结果或直接遍历任意RDD来关闭缺口。

具体 V1/V2 写入、planned-write/writer/commit、metadata catalog 命令provider、SQL scripting/MultiResultExec、完整默认 Session/preparations 仍分别沿原模块推进；表缓存源码包与生产provider缺口见[缓存生命周期](#sql-cache-lifecycle)。本批公共 Command/统计骨架不切换现有 PG utility 或 Worker→metadata 写入链，也不授权把终端结果暂存、计算完成与表提交合并。

<a id="data-writing-command-source-contract"></a>
### DataWritingCommand 抽象 LP 与 companion helper

本次逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e DataWritingCommand.scala 全文、CTEInChildren、BasicWriteJobStatsTracker 构造/metrics、AttributeReference.withName、CTAS 配置/错误，以及 SparkStrategies 的 DataWritingCommandExec 选择和该 Exec 的实际 cmd/query 消费。十一个相关源码/测试文件 SHA256 与固定索引一致。[抽象定义](../../modules/query/execution/include/lemo/execution/command/data_writing_command.hpp)保 UnaryCommand/CTEInChildren、outputColumnNames 和 run 抽象合同、普通 outputColumns 方法。源 abstract query/final child 在 C++ 固定 UnaryLike 的单一 child 字段与非虚 getter上组合为 query 别名，不另存第二份 query 或反向依赖；非 LP-child 的列名由具体节点拥有，不强加额外 Product 字段。

[helper 实现](../../modules/query/execution/src/command/data_writing_command.cpp)已有 source 顺序/语义：logical_plan_output_with_names 对 query.output 只读一次，数量严格相等后逐位置 with_name，保 ExprId/type/nullability/metadata/qualifier，不做名称解析、去重或类型计算；宽度不符沿原生内部异常适配，null 原生 query 明确拒绝。源要求输入 query 已分析是调用约定，本方法不另作新的 Analyzer 或以 renamed 输出证明分析通过。CTEInChildren 将唯一 child 包入 WithCTE 后复制，保具体节点其余字段；普通 clone 深克隆该普通 query child，AnalysisHelper 仅 clone 恢复 analyzed，make_copy 不自动恢复。

metrics 保每个 command 的惰性成功缓存，失败不发布、可重试；copy/clone 由构造重建 metrics，而非共享懒字段。源全局 active SparkContext 适配为首次初始化的实际 Session/Context，成功后只返回已有 accumulator 身份；返回的 map 副本仍共享真实 metric，cache 不进入 Product。basic_write_job_stats_tracker 沿既有 typed WriteFileStatsSource 替代 Hadoop 配置携带，委派已有 BasicWriteJobStatsTracker，保 task-commit metric 与 driver-side 其余指标拆分；不添加文件 writer/Task/提交算法。propogate_metrics 沿源 command→目标 map 逐项 set，缺 key 不补零，随后发布目标 map 全部 metrics 的 driver update；map 原生排序差异不改变成功集合含义，不新增事务性预校验或状态账本。

assert_empty_root_path 在 ErrorIfExists 下固定执行 exists→directory→children 短路检查；非空目录沿 _LEGACY_ERROR_TEMP_1241 与 tablePath 参数抛错。旧 allowNonEmptyLocationInCTAS 开关和错误中的配置建议已删除；Append/Overwrite/Ignore 的既有跳过规则保留。检查委派实际 read-only inspector，未提供远程 provider 的 local inspector 明确拒绝，不把 HDFS URI 当本地目录。本轮不扩展 URI 解析、Hadoop 依赖、目录写操作或权限/提交权威。

新增 [command_exec_test](../../modules/query/execution/tests/command_exec_test.cpp) 的断言源码覆盖重复输出名/ExprId 的位置保留及属性事实、空输出/无 query、CTE 包装、metrics 初始化失败重试/成功不重读 Session/clone 重置，以及目录 helper 的所有短路层次；保留原六指标共享/传播方向和实际 local root 断言。核读上游 FileFormatWriterSuite SPARK-22252 的输入 schema/部分列场景作为消费者依据；在固定上游测试文件中未找到这三个 companion helper 的直接单测，不能冒称端到端写入或全部 helper 已获运行认证。新断言未直接覆盖输出 getter 的计数、全部 metrics 缺 key/事件失败组合或远程 filesystem。

普通 native Analyzer/Optimizer Before/After 在已知具体 LP 的资格分支之后，沿既有 Catalyst Command 基类明确拒绝缺 qualified command physical consumer；已有 Hive directory 和 Hive table 的 DataWritingCommand 实例原节点/clone 同拒绝，且格式 provider 零调用。ingress 不包含或链接 execution，不在此识别 execution-owned trait；初轮引入该反向 include 的方案已移除，不改模块 allowed 或新增低层 marker/protocol。此前同域仅报未知 family，本项沿已有基类精确化错误，不扩大接纳/拒绝输入域。已有 BasicOperators→DataWritingCommandExec 及具体 run 的资格合同保留，不能将抽象 helper 或测试 fixture 当 PG/native 文件写入已安装。V1WriteCommand 的逐项核对见 [六接口合同](#v1-write-command-source-contract)，剩余具体文件写节点仍按清单推进。

本项实现/断言与 owner 已同步。独立上下文在共享 checkout 对固定 24 路径作只读静态审查；初轮指出 ingress→execution 反向 include，已按上述既有 Command 边界修正，定向复审无剩余可操作问题，审前后 scoped diff 哈希一致。只有审查状态文档随后更新，无源码/机器隔离；未穷举所有 Command 子类或异常/伪造输入域，原 streaming 前置拒绝也可能先发生。按用户要求未编译、未运行测试/模块或文档检查器，仅源码对照和 diff 空白检查。实际 Session/metrics/GC/ABI、writer/provider、文件提交与当前集成运行未认证，不增加历史通过数量；无 streaming 或公共协议/职责扩展。

<a id="command-execution-validation"></a>
### 已读取证据与待验证制品

实际核读固定 SQLExecution.scala/SQLExecutionSuite、QueryExecutionSuite 的 SPARK-35378/SPARK-44145、commands/DataWritingCommand/V2CommandExec 及 SQLMetrics/BasicWriteStatsTracker 的源机制；测试文件中的主题只作行为对照，未运行 Spark JVM suites。本地新增/扩展断言入口为 [sql_execution_test](../../modules/query/execution/tests/sql_execution_test.cpp)、[command_exec_test](../../modules/query/execution/tests/command_exec_test.cpp)、[sql_metrics_test](../../modules/query/execution/tests/sql_metrics_test.cpp) 与 [completed_plan_result_test](../../modules/engine/duckdb/tests/completed_plan_result_test.cpp)。

LP 逐项复核补齐 CommandResult 四字段 code/JSON：完整 output（不截断25列）、实际 commandLogicalPlan/commandPhysicalPlan 以及不导出数据值的完成行数元信息；行数据仍为既有不可变 native collection，等价比较沿真实有序值，形状 hash 只分桶。source 两个 provenance 字段为 transient Product，只有 LP 是 innerChild；输出表达式改写、clone/canonical 保留真实完成结果和两个 provenance。原构造器额外验证完成数据的列数/类型与非空依赖，属于既有原生资格域。

本批实读固定 CommandResult.scala 全文、SparkStrategies.scala 的 BasicOperators 对应分支、QueryExecution 原生 eager 收集→CommandResult 调用链，及 DataFrameSuite isLocal、DatasetSuite SPARK-43124/SPARK-47270 的完成命令不重触发 job 案例；未运行 Spark。command_result_test 新增27列、完整描述、Origin/tag、数据哈希碰撞、输出表达式复制和统计断言，并同跑既有真实 BasicOperators/完成数据/RDD consumer。普通 native read 三门继续拒绝 CommandResult；已有命令专用 PP 选择不受影响，不能把普通 read 拒绝解释为完全缺少 PP。本批独立审查完成，首轮 `runs/test-runner/20261201T180031Z-2e5df018/report.json` 在准备编译阶段发现既有事件夹具从 const listener event 转非 const 的非法 cast，尚无测试结果；改为只读 const 事件视图，产品未变。`runs/test-runner/20261201T180353Z-658280ca/report.json` 随后暴露该测试目标缺少 ingress 已有 bind_sample_controls 的链接依赖，仍为准备失败、0测试；按现有 LP/ColumnPruning 夹具补测试目标 PRIVATE lemo_native_query_analysis/lemo_transport，产品依赖不变。`runs/test-runner/20261201T180438Z-6b46f3a0/report.json` 的 LP 27列/clone/数据等价、既有命令 PP/RDD consumer、普通 read 准入、模块与文档最终全部通过；仅限此夹具范围，不代表完整命令执行体系。

SQLExecution 夹具使用实际 Context properties、LiveListenerBus 和真实 DuckDB 完成结果，经 Session.execute_plan→实际 BasicOperators→CommandResult 的断言覆盖 ALL/NON_ROOT/SKIP、副作用时点、LP/PP/native provenance、后续 collect 不重 run、QE 失败缓存、registry/ID/root 与嵌套 Session 恢复；另含 body+event/属性 cleanup 双失败、同层中止/外层继续的 source finally 断言。Analyzer/Optimizer/准备为声明过的生命周期夹具，不认证完整 Analyzer、PG 或分布式命令；Union 使用真实缺失能力拒绝，未覆写 collect。所有这些本批断言尚未编译、运行，不能登记通过或关闭整模块。独立隔离源码审查在 `9a6180233` 发现写统计共享 driver accumulator；修订 `5b965906d` 已按固定 AccumulatorV2 的运输机制建立两个 Task 独立副本并经同一独立审查复核，原问题在源码层面关闭，未发现修订新增的可操作问题；这不替代运行证据。


<a id="sql-cache-lifecycle"></a>
## SQL 缓存：共享登记、惰性物化与失效

原生磁盘缓存的构建计划归登记时的 Session。冷填充由 CachedRDDBuilder 使用该 Session 的 backend 绑定实际计划。后续查询绑定本查询的缓存扫描，遍历到用于展示的 InMemoryRelation 时保留构建计划原有绑定。缓存发布固定已选中 Attempt 的完整 Parquet 载荷。Worker 对文件和本地受管缓冲使用同一缓存代次与 SHA-256 校验。

统计估计与统计读取分别承担不同职责。NativeReadSession 的 `cache_statistics_options()` 在调用时用窄工厂捕获既有 CBO 配置和原生求值/distinct-key 依赖，不构造完整普通优化器服务；仍检查计算连接的取消/环境状态，回调使用时继续核验。缓存关系创建/重建保存原计划估计。`InMemoryRelation::compute_stats()` 无参数入口只读取保存值，并按原 builder 完整物化判定覆盖 rows/bytes；通用带 Options 的 override 委托同一实现，物理扫描不再请求 Session 估计输入，也不访问计算连接。此读取仍受 owner/frame、统计初始化和 builder 状态约束，不授权新计算；AQE 仍由 QueryStage 在物化后接纳并标记运行统计。取消新的计算与读取已存在元数据分开处理，不通过重建服务或新增统计缓存维持有效性。对应 Session 用例覆盖配置捕获、原生能力、无估计服务读取、未初始化拒绝，以及估计入口的取消/环境拒绝；不据此宣称所有缓存执行路径已验收。

本节是 CacheManager/表缓存源码职责的唯一正文。下表记录按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 移植时的源码范围与当时的验证状态；当前原生磁盘缓存接线见本节首段及 [Worker 磁盘缓存控制](protocols/task.md#disk-cache-control)。

| 固定源码 | 当前实现与职责 |
|---|---|
| `CacheManager.scala` / `SharedState.scala:93–97` | [CacheManager](../../modules/query/execution/src/cache_manager.cpp) 与 [CachedData/typed host](../../modules/query/execution/include/lemo/execution/cache_manager.hpp) 属于应用planning owner。registry用Member/Trace保存normalized LP与InMemoryRelation，lookup沿sameResult；构建使用原unnormalized QE，保登记前后双检查和头插顺序。useCachedData保hint、表达式子查询递归及真实[IgnoreCachedData marker](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/ignore_cached_data.hpp)，不新增native global graph。 |
| `CacheManager.scala` 的 clear/uncache/recache 与列统计 | clear先逐builder清理再清registry；uncache/recache先按entry身份移出，再清理或重新规划。保cascade/non-cascade、未完整loaded的依赖重规划、AQE负缓存后的recache入口；重规划失败不恢复旧entry。列统计由实际host计算后更新relation。表/view匹配、filesystem资格与FileIndex刷新为明确typed角色，manager保子目录比较和刷新/登记时点。 |
| `InMemoryRelation.scala` / CachedRDDBuilder | [builder与relation](../../modules/query/execution/src/columnar/in_memory_relation.cpp) 保原serializer/storage/LP/PP/Session、惰性buffers、persist/unpersist及可重入锁。构建抛错不发布buffers；AQE构建失败调用共享manager重规划再抛错。只有分区完成计数覆盖实际分区域才采用运行时rows/bytes；withOutput/newInstance共享builder，clone保统计，重规划创建新builder。StorageLevel长期只存flags/replication，不保外来shared_ptr控制块。 LP 三字段、统计/复制、companion 包装与显示的逐项源码状态见[LP owner](catalyst-logical-plan.md#in-memory-relation-source-contract)；本次源码变更未编译/运行，不外推缓存执行支持。 |
| `CachedBatchSerializer.scala` / 默认serializer | [serializer/CacheRuntime接口](../../modules/query/execution/include/lemo/execution/columnar/cached_batch_serializer.hpp) 与[实现](../../modules/query/execution/src/columnar/cached_batch_serializer.cpp) 分开缓存载荷、能力、encode/filter/decode和持久化角色。Default保不接columnar input及原标量columnar output范围；JVM ColumnBuilder/ColumnAccessor、UnsafeRow压缩/codegen在既定DuckDB原生批次边界适配，未新增行/值codec或C++计算器。真正DuckDB缓存provider尚未安装。 |
| `SimpleMetricsCachedBatchSerializer` / 源批统计过滤 | typed CacheBatchFilter按完整属性身份定位统计ordinal，保AND可用分支、OR双侧都可用、等值/范围/NULL/IN/StartsWith的源条件。Binary、复杂或当前未资格literal不产生裁剪；统计缺失、比较语义未证明时必须保留batch，不能猜测min/max。过滤树交实际runtime按DuckDB SQL语义处理；它只跳过不可能命中的batch，不替代行过滤。 |
| `InMemoryTableScanExec.scala` / `SparkStrategies.scala:695–704` | [Scan](../../modules/query/execution/src/columnar/in_memory_table_scan_exec.cpp) 保cachedPlan→relation输出映射后的分布/排序、裁剪、row/columnar路径及指标；[InMemoryScans](../../modules/query/execution/src/columnar/in_memory_scans.cpp) 用实际PhysicalOperation及Session planner的原prune_filter_project，identity保留全部行谓词。Scan仍收到完整filters作为批裁剪输入，上层Filter负责全部剩余行条件，不因批统计裁剪删除它们。 |
| `CacheTableExec.scala` / `v2Commands.scala:1422–1464` / `classic/Dataset.scala` | [CacheTable/AsSelect LP](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/cache_table.hpp) 沿AnalysisOnlyCommand及[原分析交接](../../modules/query/catalyst/src/analysis/cache_table_analysis.cpp)分析真实输入，分析后转为inner child并保临时函数依赖；Uncache复用已有节点。[具名PP](../../modules/query/execution/src/datasources/v2/cache_table_exec.cpp)用同QE的analyzed/normalized登记，保storage选项、LAZY与非LAZY count、失败uncache；AS SELECT保建view及失败删view。实际count/tempview/空命令结果交[typed command host](../../modules/query/execution/include/lemo/execution/datasources/v2/cache_table_command_host.hpp)。 |
| `QueryStageExec.scala:281–315` / AQE cached-plan分支 | [TableCacheQueryStageExec](../../modules/query/execution/src/adaptive/query_stage_exec.cpp) 消费实际InMemoryTableScanLike，已物化时形成源完成结果，未物化时取原baseCacheRDD与完整分区索引交实际异步submit handler；future仅成功初始化后保存。[AQE](../../modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp)保独立table-cache分支与真实runtimeStatistics；columnar copy保源构造字段并分离可变action状态，不创建假columnar包装。真实Stage submit handler尚未安装。 |

CacheStatisticsCounters/CacheScanCounters是专属native工厂产生的typed附件。Task从注册driver accumulator执行write_replace/read_object形成同ID独立reset副本，并登记到实际TaskContext；bytes/rows按batch计，materializedPartitions只在无失败、无中断的Task完成时计。Scan的numOutputRows及可选readPartitions/readBatches同样使用Task副本，不能让Task直接改driver；真正分布式Task执行、指标回传/merge和选中输出仍须沿既有owner接入，源码附件不证明这些运行路径已供给。

[Session默认交接](../../modules/query/execution/src/query_execution.cpp)以应用PlanningHeapHost的managed host_service共享唯一CacheManager；空registry是真实miss，未用缓存的查询不需假provider。[NativeReadSession选项](../../modules/query/integration/include/lemo/cli/native_read_session.hpp)保存CacheRuntime/serializer/CacheManagerHost/command host的受管引用，并区分DisabledRegistration与SharedRegistry；[实际getter](../../modules/query/integration/src/native_read_session.cpp)接原Session范围。源码提供了配置关闭/clone的typed交接，AUTO_BUCKETED_SCAN始终进入关闭名单；can_change_cached_plan_output_partitioning的typed配置默认false，此时另关闭final-stage shuffle优化，保源选择；不能改原Session配置冒充clone。这些选项不表示生产入口已启用共享缓存。

该源码移植批次当时尚缺实际CacheRuntime的encode/filter/decode/persist、RDD getOrCompute与Context persistence后端、跨query缓存分区持有/输入装配和失效释放；cache Session clone、hint/目录表view匹配、路径/FileIndex、columnstats、count/tempview hosts及真实Stage submit handler亦未供给。已请求能力缺provider时明确拒绝，不以identity conversion、空RDD/统计或已完成结果假装缓存。缓存诊断日志及更宽类型/插件策略仍是外围后续项，核心身份/物化/失效职责不能由这些策略替代。

原源码移植批次中，Worker block_store、artifact 读持有、Retain/Renew/ReleaseResult、Download 与选中 Attempt 已可复用，当时尚未接入 Coordinator 的共享缓存输入。不能直接把Shuffle复用、广播cache、终端结果保留或driver完成collection当成共享表缓存。新wire是否需要尚未定案；本包未新增wire、数据通道或第二Attempt/输出权威，未声明远端缓存闭合。

本包实读固定CacheManager、SharedState、InMemoryRelation、InMemoryTableScanExec、CacheTableExec、IgnoreCachedData、SparkStrategies/QueryStageExec相关段及SQLConf配置，身份核对沿[固定清单](spark-porting.md)。`sql/core/src/main/scala/org/apache/spark/sql/columnar/CachedBatchSerializer.scala`不在当前inventory，另由固定提交目录tree核blob `885ddf4110cbb681b16803ec79659fd92fe852bb`，SHA256 `6406325160a52afcfb454a28105110fdbbe4d82a874c8fc583698e7edcc23a8e`；`classic/Dataset.scala`亦仅按固定提交实读，未宣称核过inventory摘要。CachedTableSuite的lazy、storage、依赖失效、SPARK-49982及SPARK-52684和InMemoryRelationSuite的身份/属性主题只作源码对照；本包没有运行报告，不据此关闭模块或升级运行能力。


<a id="physical-preparation-rules"></a>
<a id="v1-file-relation"></a>

## V1 文件关系与元信息基础模块

固定 Spark 4.0.1 的 LogicalRelation、HadoopFsRelation、FileIndex/FilePruningRunner、BaseRelation 和 FileRelation 已有独立源码模块。LogicalRelation 保源 relation/output/catalogTable/stream 字段、原 Attribute 身份、canonical/newInstance、刷新与 metadata 输出；HadoopFsRelation 保 data/partition schema 的重叠合并（保 data 位置、用 partition 完整字段）、原 location/bucket/format/options/Session、size 估计及 inputFiles。FileIndex 复用现 CacheFileIndex 的同一 managed 身份和 refresh，不另设文件缓存权威；接口不等于 InMemoryFileIndex/PartitioningAwareFileIndex 或真实文件枚举器已经实现。

FilePruningRunner 保非空引用、全部文件常量 metadata 且排除 block start/length 的源资格，按源 AND 和首次出现名字绑定 ordinal。实际 URI/文件常量提取、编译和批次匹配由原生 provider 提供，C++ 只过滤目录元信息；无合格 predicate 是合法 no-op，有合格 predicate 却无宿主则拒绝，不能伪造空文件列表。partition constants 和 file extra metadata 仅为目录元信息，不创建业务行或 Task 通用 codec。

FileSourceMetadataAttribute、Constant/Generated 字段和属性 marker 按 namedExpressions.scala 573–738 补入既有 owner，保持布尔/字符串 key 的区别。cleanup 仅移除四个内部 key，保用户 metadata、ExprId 和嵌套附件。FileFormat 默认六个 metadata 字段及 createFileMetadataCol 已接；native Parquet/ORC 类型身份为明确 Kind，不能按诊断 shortName 猜支持能力。文件值 extractor/reader 与具体格式 provider 尚未安装；timestamp/类型映射沿既有 DuckDB 边界，不宣称完整 Spark 类型对齐。

CatalogTablePartition 元信息与 CatalogTable.normalize 为源关系的配套；CatalogStatistics 按原 output 的 Attribute 身份/精确名字绑定，planStats 与 rowCount 满足条件时形成真实 AttributeMap，否则 size-only。外部 min/max 字符串由 DuckDB native cast 适配；version1 JVM 时区/rebase 及未等价类型明确拒绝，CatalogColumnStat 属性编码仍未迁。typed defaultSizeInBytes、fileCompressionFactor、planStats、metadata显示长度及后续裁剪配置保固定源默认，不增加第二统计权威。

来源：LogicalRelation/HadoopFsRelation/FileIndex/FileRelation 全文及 PartitioningUtils 591–617 已读并核固定 inventory；BaseRelation 为固定 sources/interfaces.scala 205–269，当前 inventory 未含其 path。catalog/interface.scala 实读 194–200/242–247、780–803、821–832、897–908、940–963。测试源码实读 FileIndexSuite 54–258、351–444、635–683，SchemaPruningSuite 1–208、655–695、825–850，FileMetadataStructSuite 148–172、596–672 与 NamedExpressionSuite 51–62；没有运行。该基础包原迁入未编译、测试、增加 tests 或 review；本轮 LogicalRelation 单项记录如下，不认证其余基础模块，真实文件/Session/目录 provider 未装配，不能登记生产扫描闭合。

<a id="logical-relation-source-contract"></a>
### LogicalRelation 五字段与 batch helper

本次逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e LogicalRelation.scala 全节点、两个 companion factories 及 LogicalRelationWithTable，SQLConfHelper.conf、ExposesMetadataColumns、QueryPlan 归一化、TreeNode Product/复制/serde 显示规则、AnalysisHelper、AttributeMap、CharVarcharUtils/DataTypeUtils 与 CatalogStatistics.toPlanStats。十六份相关源码/测试 SHA256 命中固定索引；BaseRelation 的 sources/interfaces.scala 不在该索引，已重新核对固定完整归档哈希并逐字节匹配文件，文件 SHA256 eb3f71d2275c3ee112cdde6216fee0dae4fc4e39c49309baf723cdfa2ee1ff12。

[定义](../../modules/query/execution/include/lemo/execution/datasources/logical_relation.hpp)/[实现](../../modules/query/execution/src/datasources/logical_relation.cpp)保 relation/output/catalogTable/isStreaming/stream 五字段及 LeafNode/MultiInstanceRelation/ExposesMetadataColumns 角色，普通 children 为空，output 的真实 AttributeReference 构成普通 expression 域。BaseRelation、output 与 opaque stream 由原 Member/容器追踪；metadataOutput 是独立 derived lazy 字段，不进入 Product equality/hash。provider 相等/hash 仍委派 BaseRelation 实际接口，不用 toString、schema 或 catalog 名字替代。原生 AttributeMap 为 frame-bound 值，按不变 output 构造，保原属性对象及 ExprId/重复键末值语义；不将临时 lookup view 存入 LP，也不声称 source val 的对象分配身份或性能等价。

修正 catalog 统计从 relation.Session 取配置的偏离：有 catalog.stats 时直接使用当前 SQLConfHelper 的 cboEnabled || planStatsEnabled 委派原 to_plan_stats，完全不读取 provider Session/size/schema；无 catalog stats 才调用 provider.sizeInBytes。统计缓存仍归原 LogicalPlanStats，未增第二份统计或失效权威。metadataOutput 同样改用当前查询 resolver，不使用 Hadoop relation Session；按源先创建候选 FileFormat metadata 属性，再同步冲突处理。保首失败不缓存/重试、成功（含空列表）缓存、复制重建和既有 metadata-from-output 优先规则；名字比较沿 native 查询规则，不认证全部 JVM Unicode case-fold 行为。withMetadataColumns 先取得 metadata、按 outputSet 过滤 ExprId，有新增才复制并保 tags，重复调用返回同对象。refresh 只对真实 HadoopFsRelation 委派 location.refresh，不枚举文件或初始化 reader/writer。

修正 newInstance 错用带 tag 的 native with_relation helper：源是普通 case-class copy，新 ExprId/新 metadata lazy state，但不继承旧 tags/analyzed；现改为直接构造。普通 TreeNode/AnalysisHelper clone 则保原 output 对象、provider/其余字段、origin/tags，并在根恢复 analyzed；public make_copy 与原生规则使用的 with_relation 仍按各自复制上下文处理。canonicalization 保 source provider，归一化 output，删除 catalogTable，不以 catalog 元数据或显示文字当关系身份。

修正诊断：独立 simpleString 返回源 Relation 前缀、unquoted catalog 标识、逗号分隔输出及完整截断计数，再显示 provider.toString。普通 argString 仍按五字段 Product 显示，非空 output Seq、CatalogTable identifier/serde 与 bool/可选 stream 分开；spark.test.noSerdeInExplain 控制 generic serde 显示，不影响自定义 simpleString 或完整 code。code/JSON 不复用短字符串，保五字段及 27 项输出/完整 catalog 元描述；opaque relation/stream 的 JSON 为 native null，code 保受管 identity/描述。属性/catalog JSON、容器、opaque 与异常类为已有原生适配，不声称 JVM/Scala 诊断字节互通或任何跨进程 wire。Serde 控制按 Spark 默认 Scala 2.13.16 的 [StringOps.toBoolean](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/StringOps.scala#L887) 只接受 case-insensitive true/false、不 trim；另保 [OpenJDK 17](https://github.com/openjdk/jdk/blob/jdk-17%2B35/make/data/unicodedata/UnicodeData.txt#L384) 的 U+017F→S 在 false 单词中的折叠，非法值明确拒绝。这里只处理固定布尔控制语法，不新增通用 Unicode/行值 codec。

两个 factories 已按已有 native schema 桥读取实际 provider.schema 一次，转为全新属性且保 metadata/NULL/嵌套 type annotations，带 table 的 factory 仍用 provider schema 而非 table.schema。输入是已归 native 计算类型的 schema，CHAR/VARCHAR 的 String 加原始注解由该边界提供；本项不导入 Spark 类型代数或重复原始类型 parser。LogicalRelationWithTable 保同一 provider 与 optional catalog 的 pattern 提取；构造/copy 非 AttributeReference 明确拒绝。只核 batch 与五字段承载，未扩展或认证 withStream/streaming 执行。

[新增断言源码](../../modules/query/catalyst/tests/logical_plan_test.cpp)覆盖两 factory/失败恢复/27输出/嵌套注解、AttributeMap 大小写外观与末值、Relation/serde/五字段诊断、catalog stats 两个独立开关及 provider 回退、clone/newInstance/tag/analyzed/canonical/pattern、metadata 空/失败重试/成功缓存/配置时机/字段扩展幂等/derived cache 不影响 hash、file refresh 与 provider 禁止调用；constructor 与 copy/expression 类型拒绝也保留。实读 QueryExecutionSuite SPARK-34129 的 Relation 表名前缀、FileMetadataStructSuite 下划线冲突与 SPARK-43422 tag 保持，以及 StringUtilsSuite 截断原始预期，未称这些上游测试已运行或完整覆盖全部 helper。非 ASCII 名字、更多 metadata 故障/嵌套 schema 和实际 provider/GC 仍无运行认证。

[native 断言](../../modules/query/native_planning/tests/logical_descriptions_test.cpp)对真实 LogicalRelation 及 clone 检查 Analyzer/Optimizer Before/After 仍沿未知 family 边界明确拒绝，无 schema/Session 读取。ingress 不反向导入 execution 类；既有 SchemaPruning/文件描述及统计 helper 不使该 V1 关系成为已资格化 native read 输入。本项不安装 scan strategy、reader、RDD、文件枚举或 PG V1 producer。

实现/断言/owner 已同步，独立上下文只读静态审查未发现可操作问题；审前后 27 路径限定 diff SHA256 均为 8bda31a678027d6c85e0e35e432105383687ab4b9b22b3ed7daafc968fcf4db9，catalog 元描述 helper SHA256 为 94dc9c079dba4ea8ba305d041124caea487be5659ea58676552f13c48c5e9c0a。审查共享 checkout，仅上下文隔离，不是源码或机器隔离。按用户要求未编译、未运行测试/模块或文档检查器，仅源码核对及 diff 空白检查；GC/ABI、真实裁剪/扫描/Session/运行和最终集成未验证，不增加历史通过数量。

<a id="nested-schema-pruning"></a>

## 嵌套字段裁剪与投影重映射

固定 Spark 的 execution SchemaPruning、表达式 SchemaPruning、SelectedField 与 ProjectionOverSchema 已作为完整依赖包译入各原职责。规则消费真实 LogicalRelation/HadoopFsRelation，保 ScanOperation 提取的 project/filter 组、原输出名恢复与过滤顺序；按 ExprId 归一名字、识别根字段、按源顺序合并/prune schema，仅在 data 或 metadata 叶子数确实减少时替换。原 Attribute 的 ExprId、metadata、NULL/嵌套附件保持，内层 GetStruct/GetArrayStruct/ElementAt/Map 等字段 ordinal 随新 schema 重映射，不改变业务计算位置。

数据嵌套裁剪受 typed nestedSchemaPruning 开关及实际 FileFormat::Kind::Parquet/Orc 资格约束；文件 metadata 可以在其它格式下继续按源裁剪，不能把所有 MetadataAttribute 当文件 metadata。SelectedField 覆盖数组/MAP/ElementAt 提取链，null-check 可选根和复杂 key 保留源资格；ProjectionOverSchema 只使用原输出集，子查询只按外部 references 识别。零字段 SubqueryExpressionMarker 识别模板家族，不让纯表达式库引用 LogicalPlan，schema 帮助模块不构造第二计算类型或 evaluator。

early rules 已按固定源组装八条真实规则，保 SchemaPruning → GroupBasedRowLevelOperationScanPlanning → V1Writes → V2ScanRelationPushDown → V2ScanPartitioningAndOrdering → V2Writes → PruneFileSourcePartitions → PushVariantIntoScan 顺序，见[完整组装 owner](#variant-scan-pushdown)；后续 group-based scan 与 V2Writes 源码接入见本页对应 owner。新元信息不自动提供真实文件 reader/列投影后端，现物理资格未放开。

实读固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 execution SchemaPruning 210 行（SHA256 `a1101ba02061b6f285d944e661af5ee77d8fcd94b7c11416ba022ed61863e630`）、表达式 SchemaPruning 173 行、ProjectionOverSchema 85 行和 SelectedField 157 行全文并核 inventory。SchemaUtils.restoreOriginalOutputNames 复用既有实现。测试源码实读 Catalyst SchemaPruningSuite 25–146、SelectedFieldSuite 62–118/140–167/302–346/437–491、execution SchemaPruningSuite 110–180/305–368/919–1009/1080–1165，覆盖关闭优化、metadata/顺序/大小写、相关子查询、ElementAt 与多个过滤器等主题；未遍读其余 reader fixture，也未运行这些测试。本包只写源码，未编译、测试、新增 tests 或 review，不能登记真实生产扫描裁剪已通过。

<a id="v2-batch-write-model"></a>

## V2 batch 写与 row-level 逻辑模型

固定 v2Commands.scala 的 V2WriteCommand/AppendData/OverwriteByExpression/OverwritePartitionsDynamic、RowLevelWrite/ReplaceData/WriteDelta 与 DeleteFromTable/WithFilters 已有 C++ 元描述，完整合同不能按同名出现登记为全部闭合。V2WriteCommand 的逐项核对、惰性 resolved、schema 与 raw-type 拒绝边界见 [LP owner](catalyst-logical-plan.md#v2-write-command-source-contract)；AppendData 六字段/快照/clone/诊断的逐项结果见 [LP owner](catalyst-logical-plan.md#append-data-source-contract)。OverwriteByExpression 七字段/删除表达式/惰性 resolved 的逐项结果见 [LP owner](catalyst-logical-plan.md#overwrite-expression-source-contract)。OverwritePartitionsDynamic 五字段与无 V1 fallback 身份合同见 [LP owner](catalyst-logical-plan.md#overwrite-dynamic-source-contract)。RowLevelWrite 抽象 operation/helper 与具体缓存/引用域的边界见 [LP owner](catalyst-logical-plan.md#row-level-write-source-contract)。ReplaceData 七字段与 metadata NULL/投影规则见 [LP owner](catalyst-logical-plan.md#replace-data-source-contract)。WriteDelta 六字段与 row/row-id/metadata 投影及拆分更新规则见 [LP owner](catalyst-logical-plan.md#write-delta-source-contract)。DeleteFromTable 两字段/UnaryCommand 与子查询角色、当前 PP 缺口及 native 拒绝见 [LP owner](catalyst-logical-plan.md#delete-from-table-source-contract)。DeleteFromTableWithFilters 的 LeafCommand/Predicate 值语义与 opaque JSON 规则见 [LP owner](catalyst-logical-plan.md#delete-filters-source-contract)。UpdateTable 三字段、aligned/rewritable/skip 与必要 Assignment 定义见 [LP owner](catalyst-logical-plan.md#update-table-source-contract)。MergeIntoTable 七字段/三组 action、权限 companion 与 sealed action 描述见 [LP owner](catalyst-logical-plan.md#merge-into-table-source-contract)。具体节点仍以固定 LP 清单的独立状态推进。保 KeepAnalyzedQuery、CTEInChildren、query 唯一普通 child；table/originalTable/analyzedQuery 为受管 Product 字段，不混入查询 child 域。OverwriteByExpression 以原 table.outputSet 声明输入，QueryPlan.inputSet 按固定源恢复 virtual，missingInput 因而能消费其正确绑定域，算法本身未变。

RowLevelOperation/SupportsDelta/RowLevelOperationTable 和投影描述保持 DELETE/UPDATE/MERGE/splitUpdate、row/row-id/metadata schema 与 NULL 资格；Table 能力委派回原对象，不新增元信息或提交权威。投影在此为 schema/ordinal 描述，不复制 ProjectingInternalRow 逐行访问计算；未来真实 Task 仍由 DuckDB 计算。WriteBuilder 默认有真实 managed BuilderWrite 委托 buildForBatch/buildForStreaming，Delta 的 C++ 返回类型边界以 typed buildDelta 适配，不把调用当执行成功。具体 BatchWrite/DataWriter/stream runtime 和提交实现未接。

纯 connector 引用解析从 execution V2ExpressionUtils 下沉为 Catalyst plans 的 resolveConnectorReference(s)，原 execution 工具仅委派；保限定名、ExprId、SQLConf resolver 和错误，不让 RowLevelWrite 反链 execution，也不复制两套解析器。

来源：固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` v2Commands 58–207/213–417/714–731、RowLevelOperationTable 与 row-level projections，以及 WriteBuilder/LogicalWriteInfo/SupportsWrite/Overwrite/Delete 相关 Java/Scala 角色已实际阅读；QueryPlan 的 inputSet/missingInput 原段亦已核读。测试源码实读 DataSourceV2SQLSuite 的 by-name/hidden partition/overwrite、GroupBasedDeleteFromTableSuite 25–55 与 DeltaBasedDeleteFromTableSuite 25–85 的 row/row-id/metadata 投影主题；仅源对照，未运行。本包未编译、测试、新增 tests 或 review，batch 逻辑模型存在不等于 DML 生产者、物理写执行或数据源 provider 已迁移。

<a id="static-file-partition-pruning"></a>

## 静态文件分区裁剪与索引依赖包

固定 PruneFileSourcePartitions、CatalogFileIndex、InMemoryFileIndex、PartitioningAwareFileIndex、FileStatusCache、pathFilters 与必要 PartitionSpec/PartitioningUtils 已成包接入。裁剪仅匹配实际 CatalogFileIndex 与非空分区 schema；选 deterministic、非 subquery 的原谓词，归一名字并拆分 partition/data 过滤，实际取得 InMemoryFileIndex 后更新关系和目录统计。原 LogicalRelation 输出身份和全部原始过滤保留给物理规划，未用目录裁剪替代残余计算。PythonUDF 在本 native 树没有 producer，未造名字 marker 冒充源分类。

CatalogFileIndex 保 metastore-pruning 开/关路径：开时查询真实 catalog.byFilter，关时列原 partitions 并用 actual native predicate 选取；不把策略全藏给任意 listing 回调。InMemoryFileIndex 保 root 次序、重复数/排序相等语义、leaf 快照、成功后发布/refresh 与 lazy partitionSpec；listing 的 `ignoreMissingFiles` 选项优先于已注册的 `spark.sql.files.ignoreMissingFiles`（默认 false），该配置只传给 typed listing provider，不开放[原生 Reader 跳过缺失文件](scan-planning.md)的能力；PartitioningAwareFileIndex 保 base paths、隐藏路径、空文件、recursive lookup 和分区过滤，必要字段/类型常量由明确 provider 绑定，不产生 C++ 业务表达式计算器。

FileStatusCache 是单独的应用级文件元信息缓存，client key 域隔离、共享容量和 expire-after-write TTL 保留；不是 SQL 缓存或表提交权威。JVM Guava/SizeEstimator 适配为封闭 native 元信息状态、C++ footprint 权重与加锁容量/TTL，不能宣称字节估计或并发淘汰细节逐项等同 JVM。source 配置关闭才用 Noop；开启却无应用共享服务时拒绝。静态 metadataCacheTTLSeconds 默认 -1、秒单位和正数过期保留，初始化使用既有 SQLConf 的 raw 注册路径，避免模块构造递归。

FS qualification/listing、并行 listing、glob/时间、partition value inference/cast、目录/文件 metadata predicate 和实际 catalog 仍由 typed provider 提供，当前未装配生产实现；缺并行调度适配不能发明新 Action 或阻塞 owner 等待。目录 parser 管路径/元信息，局部类型计算交 native codec；不是业务行 serde。ColumnStat→CatalogColumnStat 保原计数/长度/hist/version，已支持标量及现代日期的原生字符串格式，legacy v1/带时区等不等价格式明确拒绝，未补完整 JVM 时间格式策略。

实读固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的上述索引/规则全文与 ExternalCatalogUtils 162–213、Statistics 113–124、CatalogColumnStat.toExternalString 及 StaticSQLConf 276–286。测试源码阅读沿 FileIndexSuite 的路径/刷新/目录主题，主线程补读 PruneFileSourcePartitionsSuite 50–100 的输出身份与统计更新场景；不称全部索引/缓存/故障主题已审。并行 agent 额度终止后，主线程补齐 Prune 规则与逆向统计绑定并集成，本包未编译、测试、新增 tests 或独立 review，不能据源码登记实际目录裁剪/并行 listing 已运行。

<a id="v2-write-distribution-preparation"></a>

## V2 写入分布与排序准备

固定 Spark 4.0.1 的 `DistributionAndOrderingUtils.scala` 全文 prepareQuery 已译入 `execution/datasources/v2`。connector Distribution/Clustered/Ordered/Unspecified 与 Write/RequiresDistributionAndOrdering 是受管描述和配置角色，不是物理 Distribution，也不代表 BatchWrite/DataWriter 运行时已经接通。

普通 Write 保留原 query；有要求的 Write 按源转换分布、严格要求用 RepartitionByExpression、尽力要求用 RebalancePartitions，保数量/建议分区大小、ordered range/clustered hash 的实际表达式，再按需插入局部 Sort。未指定分布却指定数量/大小，以及严格要求下非法组合，保源错误分支。转换函数共享此前扫描规则的 resolved V2ExpressionUtils，扫描仍消费同一逻辑，不复制另套解析器；该帮助模块归 execution，避免引用 LP/catalog 的转换反向进入 expressions 库。

TransformExpression 的实际 ScalarFunction 沿既有 NativeScalarFunction/ApplyFunctionExpression 准备；类型转换在之后由真实 RuleExecutor 按两组源批次运行类型规则和 ResolveTimeZone。ANSI/非 ANSI 的完整规则列表由受管 DistributionAndOrderingResolution 供给；缺 provider 或返回空规则时明确拒绝，不能调用限定 read profile 的完整 Analyzer 冒充此阶段。

来源：固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 DistributionAndOrderingUtils 全文 SHA256 `04f12cd9f4b646acfe43558b9dfebea9c8bf06386d91c2a3f2f5bd8ccd52d685`、Write/RequiresDistributionAndOrdering、5个 distributions Java 角色及 distributions.scala 已读并核 inventory；测试源码实读 WriteDistributionAndOrderingSuite 50–170、640–810、1315–1385 与 DataSourceV2OptionSuite 98–205 的严格/尽力分布、数量/大小及排序主题，未运行。resolved V2ExpressionUtils 为现有子集提取，不宣称全部 general scalar 转换已迁移。本包未编译、测试、增加 tests 或 review；实际类型规则 provider 尚未安装，V2Writes、metadata-delete 及 V2 写 Task/commit 留在后续依赖包。

<a id="v2-batch-write-preparation"></a>

## V2 batch 写准备与 metadata-delete

固定 V2Writes 的五个 batch 分支已接完整逻辑模型：Append、表达式覆盖、动态分区覆盖、ReplaceData 和 WriteDelta。保 options 合并断言、原子构造 LogicalWriteInfo/queryId、已有 write 不重复 build、原能力匹配及 DistributionAndOrderingUtils 调用顺序。覆盖条件逐 conjunct 必须全部可译，不能只删除部分命中数据；缺所需 overwrite/dynamic 能力明确拒绝。

OptimizeMetadataOnlyDeleteFromTable 按固定源在 row-level rewrite 后、scan planning 前检查 DELETE operation，排除 subquery，归一原 Attribute 名字后转换所有谓词；只有数量一致且原 table.canDeleteWhere 接受才替换为 metadata-delete。其后 TruncatableTable/TRUE 与保原 row-level 计划的顺序保留，不吞转换异常或把可优化判断当成执行了删除。

QueryExecutionSession/NativeReadSessionOptions 向实际 V2Writes 提供受管 DistributionAndOrderingResolution；真实完整类型规则 provider 尚未安装，要求分布解析时缺 provider 明确拒绝，普通无要求 Write 保原 query。SparkOptimizer 已按源相对位置注册实际 V2Writes，并完整组装 pre-CBO metadata-delete；通用 early group 仍因其它缺模块拒绝，不扩大 read profile 生产资格。

本包为 batch 域五分支及 metadata-delete 整条规则，V2Writes 的 microbatch case 未迁，原 batch/streaming 边界不放开；不称整份 194 行 stream 版本已迁。实际 write/delete provider、DML producer、物理写策略、BatchWrite/DataWriter/Task/commit 尚未由本包供给，不增加新 wire、Attempt 选择器或元信息提交权威。

固定源 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 V2Writes/OptimizeMetadataOnlyDeleteFromTable 全文、WriteBuilder/LogicalWriteInfo/SupportsWrite/Overwrite/Delta/Delete/Truncatable 元信息角色及相关错误源段已读。测试源码实读 DataSourceV2OptionSuite 98–205、DataSourceV2SQLSuite 895–965/1120–1169/2768–2804/3405–3498、DeleteFromTableSuiteBase 452–539、GroupBasedDelete 25–55 和 DeltaBasedDelete 25–85 的 options/by-name/隐藏分区/覆盖/row-schema 主题。仅源码阅读；未编译、测试、新增 tests 或 review，不登记 V2 生产写/删闭合。

<a id="v1-file-writes"></a>

## V1 文件写入准备与文件生命周期

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的既有文件算法包源码已落入 `execution/datasources`，与生产写入适配分开记录。该包原迁入只写代码、未编译/测试/新增测试或独立 review 的证据边界保留；下面的逐项抽象 LP 核对不认证整个算法包、PG 写入或多 Worker 表提交。

<a id="v1-write-command-source-contract"></a>
### V1WriteCommand 六接口抽象合同

本轮核读固定 V1Writes.scala:31–62 完整 trait、同文件 V1Writes 装配/prepareQuery、WriteFiles 六字段接收、FileFormatWriter ordering 消费和 InsertIntoHiveTable 继承/staticPartitions/requiredOrdering，沿既有 DataWritingCommand 与 TreeNode/AnalysisHelper 核对 query/CTE/复制归属。七份相关源码/测试 SHA256 命中固定索引；Hive Insert 源不在该索引，已重新核对完整归档 SHA256 为清单固定值，并逐字节匹配归档中的文件（该文件 SHA256 f925d4884dba3195e69bb9f3be83c05e9634cc9d78406968eafa46716f4ffad6）。[原生抽象](../../modules/query/execution/include/lemo/execution/datasources/v1_writes.hpp)的 file_format、partition_columns、static_partitions、bucket_spec、options、required_ordering 六方法均已纯虚，与源一致，本项保留而不重写。

该 trait 无自己的构造/Product 字段、默认排序或输出列，不拥有 writer/provider/提交状态。query/唯一 child、CTE、列名/重命名、metrics/run 继承 [DataWritingCommand](#data-writing-command-source-contract)；具体类拥有描述、Trace/copy/equality/hash。FileFormat 借用、属性/排序 vector、optional BucketSpec 及 const map 是既有原生容器适配。options 为普通 case-sensitive Map；空 requiredOrdering 合法，仍由实际准备/writer 消费，不在 trait 内自动 sort 或伪造可执行资格。

既有 V1Writes 在 plannedWrite 开关下消费该角色、保持 WriteFiles 根和属性映射；本项只核对接口接缝，不重迁整条规则、Bucket factory 或 FileFormatWriter。实读 V1WriteCommandSuite 无分区、非字符串/字符串分区、bucket/sort 期望作消费者依据，不冒称抽象接口直接单测。缺实际 Hive/Spark bucket 表达式等能力沿原 helper 明确拒绝，不用默认值绕过。

[LP 夹具](../../modules/query/catalyst/tests/logical_plan_test.cpp)新增实际 V1WriteCommand 借用调用六方法、静态/动态与空分区值、无/有 bucket、options key 大小写、属性/格式对象身份、query/child 及具体 copy 字段保留/provider 零调用断言；既有 Hive clone/run 拒绝保留。含 bucket 的描述不强行计算另有资格要求的 requiredOrdering。[native 夹具](../../modules/query/native_planning/tests/logical_descriptions_test.cpp)确认真实 V1 子类六项空元数据，再沿既有 Command 基类门禁对原节点/clone 作 Analyzer/Optimizer Before/After 拒绝。不反向导入 execution trait 到 ingress，不新增准入协议或 writer。

本项源码/断言/owner 已同步。独立上下文对固定 17 路径作共享 checkout 只读静态审查，未发现本项可操作问题，审前后 HEAD/scoped diff 哈希一致；只有审查状态文档随后更新。无源码/机器隔离，审查者未独立重验归档来源或读取其他未跟踪实现。按用户要求未编译、未运行测试/模块或文档检查器，仅源码对照及 diff 空白检查；实际 V1Writes 变换、writer/提交/provider、GC/ABI 与当前集成运行未认证。具体文件 LP 仍按唯一清单逐个核对，不以此抽象关闭它们。


<a id="write-files-lp-source-contract"></a>
### WriteFiles 六字段 LP

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e WriteFiles.scala:48–59 完整 LP、TreeNode.stringArgs/argString/asCode/jsonFields/parseToJson/clone、QueryPlan.expressions、AnalysisHelper.clone、StringUtils.truncatedString 和 BucketSpec Product；并核读 V1Writes 装配及 BasicOperators 的实际 WriteFilesExec 转换。十二份相关源码/测试 SHA256 与固定索引一致。[LP 定义](../../modules/query/execution/include/lemo/execution/datasources/write_files.hpp)/[实现](../../modules/query/execution/src/datasources/write_files.cpp)保 child/fileFormat/partitionColumns/bucketSpec/options/staticPartitions 六字段。child 唯一普通孩子，partitionColumns 唯一普通表达式列表；output 普通方法委托 child，引用/输入/约束/统计/解析沿原 UnaryNode，不因输出同 child 就继承其排序或绑定新物理写资格。

本项修正短诊断：源 stringArgs 只含普通 child，argString 按身份省略，因此结果为空；不能直接显示 child.simpleString。完整 code/JSON 独立按六个 Product 字段恢复，不能复用短显示。code 保完整 partition 属性、bucket 两序列及两个 map，不按 maxFields 截断，native FileFormat 以已有受管身份描述而不调用 provider。JSON 保六字段，opaque FileFormat/两个 Map 按源 null、空 partition 序列为 []、bucket 的 Product 类型与三个字段保留；非空 Seq[String] 按源变成全局 SQLConf.maxToStringFields 截断后的 JString，空序列仍 []，不是无条件 JSON 数组。None 采用既有 native null 表达。child/属性按现有 compiler JSON 展开，code 中 vector/map/BucketSpec/opaque 身份拼写为原生适配；不声称 JVM JSON/Scala asCode 字节互通，也不将编译器元数据描述扩为数据行 codec。

保既有结构 equality/hash、两 map 独立域、bucket optional、partition 顺序及 FileFormat 实际 native descriptor 身份，不依赖诊断 formatter 或计算服务。固定 FileFormat trait 本身不覆写 equals/hashCode/toString；native 接口保已有 descriptor 身份，不模拟具体 JVM provider 的自定义 equality/Product/描述，本项未导入其实现家族。普通 child copy 保五个其余字段，表达式 copy 只替换 Attribute 列表并检查 arity/type；clone 克隆普通 child，保隐藏 FileFormat/partition 属性对象及 maps/bucket 值、origin/tags；AnalysisHelper.clone 恢复 analyzed，public make_copy 仅重建 root 标记，不额外推导分析完成。

[LP 夹具](../../modules/query/catalyst/tests/logical_plan_test.cpp)新增源码断言覆盖输出/表达式/引用/缺输入/解析、无继承排序、空短显示、六字段/27项完整 code、JSON 0/1 限额及空 opaque 字段、参数独立性、copy/clone/分析标记/tag、表达式改写及非法 child/format/attribute 拒绝、格式 provider 零调用。核读 V1WriteCommandSuite 的实际 WriteFiles 根/partitionColumns 匹配断言，以及 TreeNodeSuite argString/leaf clone 和 StringUtilsSuite 空/零/负数/截断原始期望；未把这些一般或端到端断言称作完整 LP 专项运行。

[native 夹具](../../modules/query/native_planning/tests/logical_descriptions_test.cpp)对实际 WriteFiles 及 clone 检查 Analyzer/Optimizer Before/After 均在既有 unknown-family 边界明确抛异常、provider 零调用。该节点是 execution-owned UnaryNode，非 Command，不能在 ingress 反向包含其定义或将 Command marker 用于它。现有 BasicOperators→WriteFilesExec 的转换不等于普通 native read consumer 已资格化；其 write-only 执行及 FileFormatWriter/provider/Task/提交合同继续归原 owner，本项不修改 PP、RDD 或写入算法。

实现/断言/owner 已同步。独立上下文对固定 19 路径及一个未跟踪 compiler helper 作共享 checkout 只读静态审查，未发现本项可操作问题，审前后 HEAD/scoped diff/helper 哈希一致；只有审查状态文档随后更新，无源码/机器隔离。按用户要求未编译、未运行测试/模块或文档检查器，仅源码对照与 diff 空白检查；GC/ABI、全部格式自定义语义、真实 V1Writes/写入/提交和当前集成运行未经认证，不增加历史通过数量。

### 既有文件写入算法包

| 原职责 | 当前翻译与适配 |
|---|---|
| `V1Writes` / `V1WriteCommand` | 保留 plannedWrite 开关、transformUp、已包 WriteFiles 的幂等判断；动态字符串分区插入现有 Empty2Null，维护新 ExprId 与命令/排序引用映射，仅在实际 ordering 不满足时插入局部 Sort。桶表达式由明确的 Spark/Hive factory 供给，不用 DuckDB hash 冒充。 |
| `WriteFiles` / `WriteFilesExec` | 保留六个源字段、逻辑输出与物理空输出、普通 doExecute 拒绝和专用 executeWrite。先封闭 child 原生 RDD，再建立真正的写 Task RDD 与 OneToOneDependency；零分区替换为实际单分区空输入，每 Task 返回一个实际 WriterCommitMessage。Task 只持原生值和已封闭输入，不持受管计划、owner 回调或行序列化层。 |
| `FileFormatWriter` / `WriteJobDescription` | 保准备/schema与字段校验、原桶和排序、最终 AQE plan、planned/legacy 两条源分支、逐分区 onTaskCommit、commitJob、统计转置与失败 abortJob 时序。原 OutputTracker 选择的实际结果在同一 driver owner 栈同步消费；不能先由旧 Coordinator 提交元信息再回放源 commitJob。 |
| `FileFormatDataWriter` | 保 EmptyDirectory、SingleDirectory、动态单 writer 与有界并发 writer/排序回退、maxRecordsPerFile、分区/桶文件计数、custom locations、实际 Task stats、commit/abort/close。数据投影、分区路由、文件编码、排序及 spill 仍委托 DuckDB/native host；C++ 管理批次范围和 writer 元信息。 |
| 配置与策略 | typed plannedWrite 默认 true、maxConcurrentOutputFileWriters 默认 0；BasicOperators 接 WriteFiles。完整 early-pushdown group 已按源组装，V1Writes 位于 V2ScanRelationPushDown 之前；其他默认优化器/实际写 provider 仍有缺口，不能把规则注册等同完整写入口。 |

**未接入的生产边界：**具体 V1 写命令生产者、FileFormat/OutputWriterFactory、Spark/Hive 桶表达式 factory、driver FileFormatWriterRuntime、与现有 TaskSpec/Attempt 身份认证一致的 FileWriteTaskHost 和延迟最终元信息提交的 scheduler adapter 尚未安装。NativeFileWriteProgram 仅保存原生 recipe 身份/定义及完整输入输出 schema；解析、恢复和实际 Task 校验属于原生适配层。TaskCommitMessage 仅携带候选引用/摘要及可选原生执行身份，不新增传输 wire、Attempt 选择器或 snapshot 提交权威。

当前 TableOutput 的单 identity 分区字段、位置与候选输出合同不足以直接承接任意动态多列/桶/custom locations/并发策略；原 Coordinator 的非空 manifest 要求还未承接 Spark 非首个空 Task 的合法无文件结果。上述涉及现有公共写协议的具体适配须另行讨论，不能伪造文件或静默放宽合同。缺实际宿主时明确拒绝，未接全链路。

本包实读固定 `V1Writes.scala`、`WriteFiles.scala`、`FileFormatWriter.scala`、`FileFormatDataWriter.scala`、`FileFormat.scala`、`FileCommitProtocol.scala`、`WriterCommitMessage.java`、BucketingUtils、SQLConf、SparkOptimizer/SparkStrategies 及 Empty2Null 对应段；测试源码实读 FileFormatWriterSuite 与 V1WriteCommandSuite 的相关机制，不代表测试运行；未读独立 FileFormatDataWriterSuite。FileCommitProtocol 固定官方源码已读但未在当前 inventory 命中，不宣称其 inventory 摘要已核验。FileFormat 仅迁移本包 writer 依赖合同，reader/metadata/TextBased scanner 家族仍归扫描 owner。来源沿[固定源码索引](spark-porting.md)，未声称已翻译全部 V1/V2 写命令、Hadoop committer 或全部文件格式。

<a id="insert-hadoop-lp-source-contract"></a>
### V1 写入命令与覆盖范围

`InsertIntoHadoopFsRelationCommand` 按同一固定 Spark 的 305 行源模块翻译，继承原 `V1WriteCommand`，由现有 `DataWritingCommandExec` 执行。保留路径、静态分区、ifPartitionNotExists、分区列、桶、格式、options、query、SaveMode、catalogTable、FileIndex 和输出列名等源字段；FS/catalog/native runtime 的实际服务由受管宿主适配，不复制运行时权威。

命令自身决定 Append、ErrorIfExists、Ignore 和 Overwrite 的分支，options 中 partitionOverwriteMode 优先于 typed SQLConf；动态覆盖仅在 Overwrite 且存在动态分区列时成立。静态覆盖先删除静态前缀及匹配 custom locations，动态覆盖不预删；写后根据真实更新分区添加和删除 catalog 分区，删除元信息保留 retainData=true。完整静态分区即使没有写出路径，也按源登记分区。随后按源顺序刷新 FileIndex、路径缓存及表统计。实际删除与目录操作、路径转义/解析和协议实例化属于 typed adapter，不能借命令将内部 Iceberg 表变成 Hadoop 目录覆盖。

原生适配需在任何删除之前确认真实 driver scope、写运行时及提交能力；缺 provider 先拒绝，不能先删目录再因未接宿主失败。typed SQLConf 保 manageFilesourcePartitions=true、partitionOverwriteMode=STATIC、allowCollationsInMapKeys=false 和固定源 commitProtocolClass 默认；JVM 反射校验由实际 C++ protocol registry/factory 的身份校验适配，不引入 JVM。该命令源码不等于已有 PG 生产者或可用 FS/catalog/文件写入 provider。

源码证据：固定 `InsertIntoHadoopFsRelationCommand.scala` 全文 SHA256 `ad37d67803e6a39e52a981499b1816781f09f2756f3541494558b4fc6b8f8be4` / blob `03d4f09ab3379b49014bb2d40671ecff198f82e9` 已核 inventory；`sources/InsertSuite.scala` 实读约 550–650、2485–2608 的分区登记、动态覆盖/custom locations、空静态 NULL 分区及 rename 失败场景。`SQLInsertTestSuite.scala` 仅检索片段，不算全文阅读；没有运行这些测试。

本轮逐 LP 核对已进一步补齐该节点的十二字段 Product 诊断：短显示按构造顺序保路径、非空静态分区、布尔、分区属性、完整 BucketSpec、格式身份、非空 options、SaveMode、catalog identifier/可选 serde、FileIndex 身份及输出名字，排除普通 query child。两张 String map 均先按当前 SQLConf 的 URL/secret 规则脱敏再截断；默认和空模式沿既有 native 资格，自定义 Java regex 明确拒绝，不静默打印原值。BucketSpec.toString 按固定 catalog 源显示完整桶/排序列，不用短列表限额。serde 控制复用同一固定 true/false 语法（含 LONG S），来源见 [LogicalRelation](#logical-relation-source-contract)。

完整 code 与短显示分离，保全部十二字段及 query/完整 map/catalog/输出名；native host 不冒充第十三个 Spark Product 字段。JSON 按源 TreeNode 保 Path、format、Java SaveMode、FileIndex 为 null、两 map 为 null、输出非空 String Seq 用当前全局 maxToStringFields，空 Seq 为 []；BucketSpec 为有字段的 Product，child/属性/catalog 沿 native 展开元描述。FileFormat/FileIndex 的文本以受管 identity 适配 JVM toString，不枚举路径、访问 Session 或调用文件格式；code/JSON 是编译期描述，不是 JVM/Scala 字节协议或 Task 数据 serde。原有 equality/hash 包含 native host 身份作为执行绑定资格保护；其他字段的结构/身份比较保留，lazy dynamic overwrite cache 不参与相等/hash。

源 requiredOrdering、options 优先的 lazy dynamic overwrite、child/分区 expression copy、SaveMode/覆盖/目录删除/catalog 刷新及失败分支逐项对照现有实现，本轮不改运行时提交机制。动态覆盖配置只在第一次成功读取后缓存；复制重建 cache，非法模式不缓存成功值。原生 options 值域沿已有 ASCII STATIC/DYNAMIC 资格，未认证 Java 默认 locale 的所有 Unicode upper-case 行为；路径字符串由实际 FS adapter 资格化，非原生 Hadoop Path 实例。FileIndex 在此是既有 CacheFileIndex 投影，只消费 refresh/受管身份，不新增扫描接口。

[断言源码](../../modules/query/catalyst/tests/logical_plan_test.cpp)覆盖十二字段、Unary/表达式域/空 output、clone/tag/analyzed、child 和分区改写、lazy 配置/选项覆盖/非法重试、动态与静态分区条件、排序 helper 与缺桶 factory 拒绝、完整/短/JSON 描述及脱敏资格，以及缺实际 host 在 Session/FS/format 副作用之前拒绝。[native 断言](../../modules/query/native_planning/tests/logical_descriptions_test.cpp)对实际节点及 clone 保 Analyzer/Optimizer Before/After 既有 Catalyst Command 门禁，无 execution 反向依赖。生产 driver/FS/catalog/provider、目录覆盖/commit/abort 的实际运行、GC/ABI 和最终集成仍未验证。

本次核对命令全文及 V1Writes、TreeNode、catalog/interface、SQLConf、Utils.redact、SaveMode 和上述 InsertSuite 范围。七份固定索引文件摘要一致；SaveMode.java 不在索引，已对照重新哈希的固定完整归档逐字节一致，文件 SHA256 b73d57616a2066a0661d686eb09076fa7fd3055ebe424e39e615ef5c6179f3bc。独立上下文只读静态审查未发现可操作问题；审前后 34 路径限定 diff SHA256 均为 294608796516448e012a79165cf09d8d30e55c5a59e6d04a602028b231da9a74，catalog helper SHA256 为 94dc9c079dba4ea8ba305d041124caea487be5659ea58676552f13c48c5e9c0a。共享 checkout 仅上下文隔离，不是源码或机器隔离。按用户要求未编译、未运行测试/检查器，历史通过数不变。

## 物理准备：Project、聚合替换与Sort清理

[RemoveRedundantProjects](../../modules/query/execution/include/lemo/execution/remove_redundant_projects.hpp)、[ReplaceHashWithSortAgg](../../modules/query/execution/include/lemo/execution/replace_hash_with_sort_agg.hpp)及[RemoveRedundantSorts](../../modules/query/execution/include/lemo/execution/remove_redundant_sorts.hpp)归既有`lemo_spark_execution`；[实现](../../modules/query/execution/src/remove_redundant_projects.cpp)、[聚合替换实现](../../modules/query/execution/src/replace_hash_with_sort_agg.cpp)、[排序清理实现](../../modules/query/execution/src/remove_redundant_sorts.cpp)按固定Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的三个同名源文件迁入当前PP节点域。源QueryExecution.scala:531–563的相对位置为RemoveRedundantProjects→EnsureRequirements→InsertSortForLimitAndOffset→ReplaceHashWithSortAgg→RemoveRedundantSorts；当前测试只组合已具备的规则，未据此放行完整默认preparations。

| 原合同 | 当前实现与保护 |
|---|---|
| RemoveRedundantProjects.scala:39–127 | 根要求输出列序；保留的Project向下放松列序，Filter/BaseJoin/Expand传递父要求，其余节点重新要求列序。Aggregate遇Final或PartialMerge保留输入位置要求，C++同时覆盖Hash的默认BaseAggregateExec与Sort的排序保留模板组合，不只检查其中一种 |
| Project冗余/NULL性 | 输出数量/完整ExprId一致，并禁止以nullable child替代non-nullable输出；无需顺序时按numeric id稳定排序后逐项检查，保留重复列的多重性。固定源码只比较exprId.id；C++跨实例描述额外要求process_id相同，数字相同但完整身份不同保留Project，是保守资格保护，不引入单点或重编号 |
| SPARK-36020 logical link | Project link为空或与child link结构相等才可移除，不以sameResult或指针相等替代；移除后递归结果恢复child的own LOGICAL_PLAN_TAG。成功路径缺少child link明确报错，不能忽略源child.logicalLink.get前置条件 |
| ReplaceHashWithSortAgg.scala:55–119 | 默认关闭。仅有key的HashAggregate候选；有序child满足SortAggregate要求时单节点替换，保留mode；Partial→Final直接相邻且logical link双方存在、sameResult、原partial.child已满足顺序时融合为Complete。保留Final的function/distinct/resultId及其他SortAggregate构造字段；Complete融合额外按实际Partial恢复update FILTER，精确匹配不成立保P/F，区别于固定源字面行为，见[正确性适配](#complete-fusion-filter-adaptation)。不插Sort凑资格，不融合不同来源或不满足mode的两个聚合 |
| RemoveRedundantSorts.scala:31–45 | 同时检查child输出排序满足Sort前缀及child partitioning满足该Sort所需分布，才删除local/global Sort；方向、NULL顺序或全局分布不满足均保留。不能仅因每分区有序就删除跨分区global sort |
| 查询配置 | 三个bool均为查询快照构造参数，对应SQLConf.scala:2178–2198；Project/Sort默认true，Hash→Sort默认false。关闭直接保留原树，不新增全局配置或第二个物理规划器 |

SortAggregateExec新增typed `with_aggregate_expressions_and_child`对应源case-class copy的两字段更新，只替换aggregateExpressions/child，保留所需分布、streaming/分区字段、grouping、aggregate attributes、offset、results及alias projection配置。聚合计算仍由既有[原生聚合阶段](#native-aggregate-phase)与[区域lowering](#native-task-region)负责；SortAggregate的输出排序仍通过同一DuckDB树内的原生LogicalOrder兑现，不声称DuckDB采用了Spark的流式聚合算法或该替换带来性能收益。

实际上游依据：读取三个规则全文、QueryExecution.scala:531–563及SQLConf三个默认值；对应三套Suite的启用/关闭节点计数和结果等价helper，Project列序/重复/NULL/logical-link、Sort的join/cache/分区数、Hash的partial/双阶段/无序child/无grouping案例。未运行JVM suite；没有把当前节点域测试视为全部AQE或V2扫描分支覆盖。

[spark_physical_preparation_rules](../../modules/query/execution/tests/physical_preparation_rules_test.cpp)覆盖Project根/下层列序与Filter传递、完整ID碰撞、NULL性、重复输出、logical link及缺失元信息拒绝、local/global排序/方向/NULL顺序/分区保护、原生绑定的Hash替换模式和来源资格，以及两种Aggregate基类组合的Final/PartialMerge位置要求。[spark_native_unary](../../modules/engine/duckdb/tests/spark_unary_test.cpp)补入正式LP→SparkPlanner聚合→上述准备组合→封闭原生Task树的实际执行，对比规则开启/关闭的有序结果，含NULL key、重复group及Partial/Final→Complete；测试输入明确提供已排序的单分区来源，不据此证明跨Worker或完整默认准备链。

| 所属模块 / 剩余覆盖 | 影响与完成条件 |
|---|---|
| execution / TakeOrderedAndProjectExec、WindowExec的Project清理分支 | TakeOrdered永久节点与alias排序属性已按[顶层选择](#special-limits)接入，原Project清理专用分支仍待移植；Window永久节点已按[窗口主干](#window-planning)接入，透传分支待补。按源接入AQE条件下的列序传递及Window透传，补相应场景；当前保守要求输入列序，不以省略分支放宽资格 |
| execution/native / DataSourceV2ScanExecBase | 当前无真实节点，源UnsafeRow转换保护未移植。未来V2扫描接入前明确native batch/转换职责并按真实节点补资格与原场景；不能以本批证明V2/UnsafeRow或混合engine执行已完成 |
| execution/native / ObjectHashAggregateExec | [源节点定义](#object-hash-aggregate-definition)已补，执行明确 mock；本规则的 ObjectHash 候选分支仍未接。须先证明 DuckDB 聚合状态/函数资格，再复用同一 mode/logical-link/ordering 算法并补原生验证，不把定义节点当作已运行承接 |
| QueryExecution / 默认准备与生产交接 | 三个真实规则及原顺序组合不等于完整preparations；AQE/DPP/物理子查询、Limit/Offset sort默认安装、WindowGroupLimit、bucket、native列式/codegen适配及reuse默认安装仍待原模块接线，默认入口继续拒绝。不以本批夹具代替PG/Stage/Worker/恢复或性能验收 |


<a id="reuse-exchange-and-subquery"></a>
## 主计划与子查询的统一复用

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`execution/reuse/ReuseExchangeAndSubquery.scala:38–76`与`basicPhysicalOperators.scala:901–916`分别对应[规则接口](../../modules/query/execution/include/lemo/execution/reuse/reuse_exchange_and_subquery.hpp)、[规则实现](../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp)及[ReusedSubqueryExec](../../modules/query/execution/include/lemo/execution/reused_subquery_exec.hpp)/[实现](../../modules/query/execution/src/reused_subquery_exec.cpp)，归既有lemo_spark_execution，不增加引擎/角色依赖。

| 源合同 | 本批采用与适配 |
|---|---|
| 两个独立SQLConf开关 | 构造时捕获exchange_reuse_enabled与subquery_reuse_enabled，均按SQLConf.scala:2164–2176默认为true；二者关闭直接返回同一根，不触发canonical化。未接真实PG会话配置 |
| 一次全图自底向上处理 | 每次apply独立创建两张canonical PP键表，同一递归函数进入ExecSubqueryExpression所持BaseSubqueryExec；主计划、兄弟及嵌套子查询共享本次表，不为每个子查询另起规则实例 |
| canonical键、原对象代表 | unordered_map以hash_code分桶、fast_equals确认结构相等，不仅比较哈希。第一个真实Exchange/Subquery保留原身份，后续才包装；Exchange wrapper使用当前输出并保留缓存代表，复用属性映射仍由既有ReusedExchangeExec负责 |
| 两个开关组合 | 关闭subquery复用时仍进入子查询找Exchange；关闭Exchange复用时仍可复用子查询。Exchange命中且该开关启用时走源Exchange分支，不额外改写其自身表达式；其它节点按PLAN_EXPRESSION剪枝改写 |
| ReusedSubqueryExec为叶、child是保留字段 | 使用LeafLike<BaseSubqueryExec>维持同一SparkPlan树族，输出/分区/排序/name引用底层，producedAttributes遵循叶合同；canonical化指向原child，prepare/普通execute委托同一child缓存。普通clone保留该child，不克隆或物化其计算 |

原生批处理启用 Exchange 复用时，非 skew 的 `LeftSemi SortMergeJoin` 可复用不同消费者右侧已有的 requirements Hash Shuffle。复用要求规范化结构等价、确定性及物理输出与绑定布局兼容。首个 Exchange 保留为 producer，后续通过保留各自字段身份的投影读取，且各自保留局部排序。复用后的计划继续通过分布和排序要求校验。

已核读固定`ReuseExchangeAndSubquerySuite.scala`全部两个SPARK-32041案例，以及`SubquerySuite.scala:2038–2076`的whole-plan嵌套复用案例。它们要求被复用的对象仍有真实代表，不能让主计划与子查询分别改写导致悬空代表。本地[spark_reuse_exchange_and_subquery](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)使用实际PP/Exchange/PlanExpression接口及明确标记夹具，覆盖四开关、嵌套全图共享/代表可达、哈希冲突、apply表隔离、重复应用、正式Shuffle输出重映射与包装prepare/execute成功/失败缓存；不运行上游JVM suite，不以树形断言宣称已执行对应SQL。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| execution/subquery / SubqueryExec与结果收集 | 本批包装不提供源executeCollect的InternalRow数组，也不引入C++行计算/值serde。须随DuckDB原生子查询结果合同和SubqueryExec异步结果、updateResult一起接入；当前仅能验证规划和已有RDD接口委托，不能执行真实Scalar/IN结果路径 |
| QueryExecution / 默认preparations安装 | 独立规则不放行默认executedPlan；须与其它源准备规则、会话配置和完整Task后端一起按原次序装配。默认入口继续明确拒绝 |
| adaptive / reuse阶段与生命周期 | 本规则是普通物理准备的同次apply缓存，不是AdaptiveExecutionContext的跨轮stage/subquery cache，不发布物化完成或接管Attempt/generation。AQE回链保护及待确认公共寿命调整保持原状 |


<a id="limit-offset"></a>
## Limit/Offset物理合同、排序补偿与原生Task

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`limit.scala:36–39,192–301`对应[LimitExec/BaseLimitExec/LocalLimitExec/GlobalLimitExec](../../modules/query/execution/include/lemo/execution/limit.hpp)及[实现](../../modules/query/execution/src/limit.cpp)；`InsertSortForLimitAndOffset.scala:38–102`对应[规则](../../modules/query/execution/include/lemo/execution/insert_sort_for_limit_and_offset.hpp)/[实现](../../modules/query/execution/src/insert_sort_for_limit_and_offset.cpp)。Local/Global的Task计算与BasicOperators中间选择已接入；CollectLimit、CollectTail、TakeOrderedAndProject及SpecialLimits的永久规划合同见[顶层选择](#special-limits)。CollectLimit首域的实际候选/Single Shuffle/Final见[后继执行](rdd-core.md#native-collect-limit-rdd)；TopK首域已接入[实际phase RDD/EP](rdd-core.md#native-take-ordered-rdd)，构建及限定聚焦运行已通过、bb60c433独立固定快照审查未发现可操作问题；Tail 的当前接入见[取尾合同](rdd-core.md#native-collect-tail-rdd)；完整顶层域仍未验收，不回退整体Gather。

| 固定源合同 | 当前采用与适配 |
|---|---|
| LimitExec→BaseLimitExec→Local/Global层次 | 保留int32 limit字段、输出/分区/排序委托、空usedInputs、字段复制与结构身份；Global另保留offset、源合法sentinel断言及AllTuples要求。JVM生成计数代码和RDD iterator.take/slice/drop由DuckDB原生Limit承担，不移植C++行计算 |
| Local与Global分布不同 | Local沿用子节点分区，不请求Shuffle；Global通过已有EnsureRequirements满足AllTuples，仅最终选择需要单分区。Global输出属性仍引用child，不在节点内伪造SinglePartition证明 |
| limit是截取上界 | Global(5,offset=2)对应slice(2,5)，最终至多3行；-1仅允许offset>0的offset-only。原生构造count=max(limit-positiveOffset,0)，offset-only不设置count；使用int64算术计算int32参数差值。SQL计数合法性仍归分析层，未将物理sentinel扩成SQL负数LIMIT支持 |
| 排序规则默认开启 | 按SQLConf.scala:5541–5549捕获orderingAwareLimitOffset默认true；关闭直接保留源计划。关闭测试只证明源开关分支，未据此声明乱序Shuffle后的有序SQL结果正确 |
| 精确匹配未提交Exchange | 只匹配GlobalLimit→具体ShuffleExchangeExec(SinglePartition,child)，并要求child.logicalLink。QueryStage/ReusedExchange包装不被当作可改写Shuffle；规则只走普通物理树，不额外进入表达式子查询 |
| BasicOperators中间计划选择 | SparkStrategies.scala:1017–1031按原顺序先匹配LimitAndOffset及OffsetAndLimit，再匹配单LocalLimit/GlobalLimit/Offset。组合保留LocalLimit→后续必要Single→GlobalLimit；OffsetAndLimit的加法按Scala Int wrap表达，避免C++有符号溢出。沿用正式提取器及PlanLater递归，不跳过尚未移植的根选择 |
| 源白名单提取排序 | global Sort直接返回；穿透当前已表示的LocalLimit、Filter及Project。Project按ordering.references追加缺失列，保留源重复出现次序，不用泛化任意Unary的方式推断全局顺序。WholeStageCodegen/EvalPython未表示，不创建替代包装 |
| 恢复排序与schema | Shuffle之后加local Sort；仅在输出结构不同于原Shuffle时再加Project恢复原输出。新增Sort/Project建立源指定logical link；Project两字段copy保留既有alias配置和tags，避免配置快照或重规划元信息丢失。普通/inherited链接保护保持原样 |

[compile_native_limit](../../modules/query/spark_task/include/lemo/spark_task/unary.hpp)在既有[spark_task/unary.cpp](../../modules/query/spark_task/src/unary.cpp)构造DuckDB LogicalLimit，检查精确输入宽度/类型及Global分布资格；[region](../../modules/query/spark_task/src/region.cpp)在现有单棵Task树内递归组合Project/Filter/Sort/LocalLimit/GlobalLimit，普通节点之间没有导出、导入、额外物化或C++值执行。Local处理当前Task所属的child partition；Global必须由Task/Stage所有者先提供满足AllTuples的输入。helper不计划Exchange、不扫描整查询，也不改变已有输入边界/索引分配权威。

实际核读固定DuckDB **v2.0.0** 的`planner/operator/logical_limit.{hpp,cpp}`、`planner/bound_result_modifier.hpp`、`execution/physical_plan/plan_limit.cpp`和`plan_insert.cpp::PreserveInsertionOrder`：原生LIMIT的count语义与源slice上界不同，适配集中在这里；显式Sort的FIXED_ORDER要求不会因preserve_insertion_order配置关闭而消失。仅核读这些局部机制，未声称移植DuckDB物理Limit内核，也未验收所有源算子的顺序属性交接。

固定`InsertSortForLimitAndOffsetSuite.scala:62–143`实际核读，区分root CollectLimit/TopK无需补偿与middle GlobalLimit需要补偿，并包含Filter/丢排序列Project及schema不变案例；SparkStrategies.scala:1017–1031的BasicOperators选择已移植，85–137的SpecialLimits/TopK选择已按[永久规划合同](#special-limits)接入，CollectLimit首域后继已有独立执行证据，TopK首域的[phase RDD/EP](rdd-core.md#native-take-ordered-rdd)已接入并通过限定聚焦运行、bb60c433独立固定快照审查未发现可操作问题，Tail 已接入[原生相位合同](rdd-core.md#native-collect-tail-rdd)，新增范围未运行；完整 driver 收集域仍缺。另实际核读PlannerSuite.scala:1385–1397要求两种middle组合都保留Global和Local；basicLogicalOperators.scala:1631–1652规定提取形状与计数相等条件。归档摘要与逐文件摘要均与固定清单吻合。

本地[spark_native_limit](../../modules/engine/duckdb/tests/spark_limit_test.cpp)覆盖物理属性/copy/非法sentinel、EnsureRequirements仅Global必要Single、排序隐藏列传播及schema/tag/logical link/alias配置保留、关闭/缺链接/非Single/未知Unary/local Sort等不命中；真实DuckDB树执行slice、offset-only、0、offset超过上界、INT32边界、NULL/重复数据与连续普通节点。期望使用固定源slice合同对应的显式SQL LIMIT/OFFSET，而非复用lowering实现公式。乱序Shuffle输入为明确的原生SQL边界夹具，只验证读取后的排序/截取，不证明实际网络Shuffle、跨Worker执行或AQE重规划。

| 所属模块 / 待办或真实阻塞 | 影响与完成条件 |
|---|---|
| SparkStrategies / 默认策略及准备安装 | BasicOperators与SpecialLimits已具备独立规划合同；完整默认strategy序列、会话配置及preparations尚未接通。不能以可展开ReturnAnswer代替真实QueryExecution执行入口验收 |
| frontend/analysis与SparkStrategies / 计数类型资格 | 沿用IntegerLiteral，非NULL精确INTEGER literal才匹配。BIGINT（即使值可表示）、NULL和非literal均不被隐式cast/eval或改成Gather；PG适配/分析层须按DuckDB计数规则明确归一化或扩展计数接口并验收，当前不宣称这些输入已支持。真实构造错误与溢出导致的非法物理sentinel继续传播，不伪装为策略不适用 |
| execution / CollectLimit、CollectTail、TakeOrderedAndProject | 三个永久节点与SpecialLimits规划已接入；执行缺口及完成条件统一见[顶层选择](#special-limits)，不以GlobalLimit或单Task排序冒充完整TopK。计数资格沿用本节限制 |
| QueryExecution / 默认preparations与AQE | 本批规则处于EnsureRequirements之后、ReplaceHashWithSortAgg之前；独立调用不放行完整默认准备。WholeStageCodegen由完整DuckDB Task机制适配，Python执行域仍未表示。具体ShuffleQueryStage类型、真实输入顺序与AQE logical-link重优化尚未验证，生命周期公共合同仍待确认 |


中间计划选择的新增证据仍归[spark_native_limit](../../modules/engine/duckdb/tests/spark_limit_test.cpp)：直接检查五类选择、PlanLater目标、组合不匹配时保留逐节点规划、精确literal资格及错误传播；经真实SparkPlanner递归、EnsureRequirements/排序准备后，对SinglePartition Shuffle的consumer Task区域执行两种组合与未做LocalLimit下推的合法形状；producer的LocalLimit仍由结构断言及独立原生Limit场景验证，本场景没有执行跨分区producer/Shuffle。叶关系和Native输入明确为夹具，不证明实际PG绑定/扫描；ReturnAnswer在仅配置BasicOperators时仍不匹配，未以自定义策略剥根伪造SpecialLimits能力。

<a id="special-limits"></a>
规划图迁移分支已完整适配原spark_native_limit注册夹具：输入、UnknownUnary、Relation策略及Planner走NodeFactory/Member，真实BasicOperators、EnsureRequirements与InsertSort规则同owner执行，native区域仍消费原显式边界。原52处check、14处rejects及全部字符串预期保持，包含offset-only、溢出/负bound、组合回退、排序补偿/白名单、alias/tag/逻辑link与NULL/重复切片。未改产品Limit或顶层支持域；首轮整组构建仅Limit夹具对物理Project vector误加to_vector失败，已去除多余转换，首轮零测试执行；collector b8cb9390e的Unary/Limit/Scan集中记录三项构建及原完整场景均通过，保原组合回退/排序补偿/切片/拒绝，不以此扩展顶层支持域，新独立审查未执行。

## SpecialLimits顶层选择与收尾节点

按固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`SparkStrategies.scala:85–137`迁入[SpecialLimits](../../modules/query/execution/include/lemo/execution/spark_strategies.hpp)/[实现](../../modules/query/execution/src/spark_strategies.cpp)，并按`limit.scala:48–177,310–411`在既有[Limit节点](../../modules/query/execution/include/lemo/execution/limit.hpp)/[实现](../../modules/query/execution/src/limit.cpp)加入CollectLimitExec、CollectTailExec和TakeOrderedAndProjectExec。本节的原选择机制保持；CollectLimit的固定源首域已接入[真实RDD/EP](rdd-core.md#native-collect-limit-rdd)并经限定验证/独立审查。TopK首域的[实际Candidate/Final RDD与EP](rdd-core.md#native-take-ordered-rdd)已接入，最终产品构建及限定网络补验已通过，实际范围与历史失败/修订归[RDD证据](rdd-core.md#native-take-ordered-rdd)，bb60c433固定快照独立审查未发现可操作问题；实际Final上方P/F的[后继交接](rdd-core.md#native-topk-final-consumers)已接入并通过限定构建/运行、0eab9ebc完整7文件独立固定快照审查未发现可操作问题，不扩大Candidate或其它上方算子域；CollectTail及完整顶层域仍未接通。

| 源合同 | 当前采用与必要适配 |
|---|---|
| TopK优先与六种形状 | 先处理LimitAndOffset、OffsetAndLimit、普通Limit各自直接global Sort或Project(global Sort)；保留sortOrder、projectList、offset与精确PlanLater生产者。middle计划也可选择TopK，但普通middle Limit不改成CollectLimit。local Sort/Filter等不泛化成TopK模式 |
| 严格阈值与参数 | count必须严格小于topKSortFallbackThreshold。OffsetAndLimit按wrapped offset+limit比较及构造，复用BasicOperators相同的源Int加法；阈值默认INT32_MAX-15，实际核读SQLConf.scala:4101–4108→ByteArrayMethods→common/utils的ByteArrayUtils.java:26。它是源候选选择配置，不是DuckDB内存/spill预算或C++数组限制 |
| ReturnAnswer的原fallback | TopK不匹配时依次尝试两种组合、普通Limit、Offset-only、Tail；分别创建CollectLimit/CollectTail。其它根只返回PlanLater(root)，再由其原策略规划，不把所有根包成单点收集节点 |
| 并行输入与单分区输出 | 三个新节点均声明SinglePartition输出，子分布保持源Unspecified；不伪造AllTuples输入要求让EnsureRequirements先Gather完整输入。原执行中的每分区候选、必要单分区合并与最终选择归真实RDD/Shuffle/Task适配；CollectLimit已有首域证据，TopK首域已有聚焦运行证据、bb60c433独立固定快照审查未发现可操作问题，不以一个DuckDB Task执行全查询替代 |
| 节点层次与身份 | CollectLimit/CollectTail继承LimitExec；TopK直接继承OrderPreservingUnaryExecNode。保留源字段、合法sentinel/非负Tail断言、表达式字段次序、child copy和canonical/结构身份；C++额外保留既有alias配置快照，复制不丢失该资格。TopK没有擅加源中不存在的limit断言 |
| TopK输出排序 | 复用永久AliasAwareOutputOrdering，输出由projectList生成，sortOrder按输出别名重映射；不是简单回传原child.outputOrdering。Project形状沿用LP已有alias配置，直接Sort形状保留完整child输出 |

实际核读`limit.scala`对应executeCollect/doExecute的正常、零分区、局部候选、合并、offset及投影顺序，以及CollectTail的HybridRowQueue/Task完成清理；未移植其JVM行计算、UnsafeRow序列化、driver数组、混合行队列或内存所有权。CollectLimit普通execute现交typed backend，其内部phase以实际Collect owner为依据并通过首域验证；TopK普通execute已交actual TakeOrderedAndProjectExec及child.execute给typed backend，首域的实现与验证边界见[RDD owner](rdd-core.md#native-take-ordered-rdd)，Final上方P/F只以真实已计算输出cutoff接入并有运行证据，0eab9ebc完整7文件独立固定快照审查未发现可操作问题，不递归原TopK child，也不改变原Candidate/Gather/Global配对；CollectTail 现交 typed backend 及独立原生取尾片段，见[取尾合同](rdd-core.md#native-collect-tail-rdd)，新增范围未编译或运行。普通NativeTaskRegion继续拒绝未经typed phase证明的收集节点，不能用BaseLimit本地lowering冒充内部跨分区阶段。

本地[spark_special_limits](../../modules/query/execution/tests/special_limits_test.cpp)按固定PlannerSuite.scala:203–262、SPARK-39890:1310–1325的选择与alias排序主题组织：六形状、root/middle差别、阈值边界、fallback、真实shared-owned SparkPlanner/ReturnAnswer展开、属性与复制、保持并行child及未实现执行拒绝。测试不执行对应JVM SQL、不实现扫描或跨分区候选；独立规则测试、物理展开与ValidateRequirements通过均不代替数据执行证明。

| 所属模块 / 待办与完成条件 |
|---|
| RDD/Stage/Shuffle/Task / 原收集和TopK执行：CollectLimit首域已验证，TopK固定源首域已接实际phase并通过构建/限定运行，bb60c433独立固定快照审查未发现可操作问题，Tail 与零分区/零 bound 的当前源码范围见[取尾合同](rdd-core.md#native-collect-tail-rdd)，未编译或运行；driver executeCollect和完整失败、取消、清理仍须闭合；候选排序/裁剪/尾部及值生成归DuckDB，旧runtime事实权威不变，未完成域继续拒绝，不以单Task模拟分布式算法 |
| frontend/analysis / 计数类型：仍沿用精确IntegerLiteral，较宽计数类型按前节待办处理，不隐式转换成单点或放宽错误保护 |
| QueryExecution / 完整默认策略与preparations：SpecialLimits只能证明源相对选择顺序，完整默认名单、配置、Command/Result/SQLExecutionRDD与生产PG会话仍待原模块装配，不以静态create_spark_plan成功代替executedPlan或生产入口完成 |
| execution / 规则与显示细节：RemoveRedundantProjects的TopK专用分支按原owner待办补齐；已有保守保留Project不改变结果。Scala Product/stringArgs与JVM特定显示不作为C++显式元数据表示已经逐字移植的声明 |
| optimizer/Planner / 可选LimitPushDown关闭的非规范OffsetAndLimit：原extractor只接受GlobalLimit(Offset(LocalLimit(child)))，未改写的GlobalLimit(LocalLimit(Offset(Sort)))落回既有普通Global/LocalLimit及多分区global Sort/Range准备路径，当前native read尚未资格该fallback形状。直接LimitAndOffset仍由原SpecialLimits选择TopK；不能为测试强开可选优化或改extractor重选语义。后续须沿原BasicOperators/EnsureRequirements和Sort/Range交接补齐合法保守执行，独立验证该关闭组合；本次Final P/F范围不顺带实现。 |


<a id="window-planning"></a>
## Window物理主干与两阶段分组限制

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`WindowExecBase.scala`、`WindowExec.scala`、`WindowGroupLimitExec.scala`、`RemoveRedundantWindowGroupLimits.scala`、`SparkStrategies.scala:665–691`、`planning/patterns.scala:361–388`、`basicLogicalOperators.scala:1223–1236`和`RemoveRedundantWindowGroupLimitsSuite.scala`。对应[物理节点](../../modules/query/execution/include/lemo/execution/window/window_exec.hpp)、[两阶段节点](../../modules/query/execution/include/lemo/execution/window/window_group_limit_exec.hpp)、[策略](../../modules/query/execution/src/spark_strategies.cpp)、[提取器](../../modules/query/catalyst/src/planning/patterns.cpp)及[冗余阶段清理](../../modules/query/execution/src/remove_redundant_window_group_limits.cpp)。原规划批只证明永久合同；后继[global native Window RDD/Task](rdd-core.md#native-window-rdd)已接入且限定验证/复审完成，原规划证据不认证该新链或完整SQL Window执行。

| 主干合同 | 采用和适配 |
|---|---|
| WindowGroupLimit逻辑节点 | 保留partitionSpec/orderSpec/rankLikeFunction/limit/child，非空order且正limit；output、maxRows和maxRowsPerPartition委托child，带WINDOW_GROUP_LIMIT模式。固定LogicalPlanVisitor无独立分支，继续通用default，不伪装成Window访客 |
| PhysicalWindow与策略 | 非Window不匹配；空windowExpressions保留源`_LEGACY_ERROR_TEMP_1213`异常身份及expr参数。复用既有WindowFunctionType；SQL创建WindowExec，Python分类当前明确拒绝，不冒充SQL。源混合类型错误`_LEGACY_ERROR_TEMP_1214`分支保留，但Python域未表示，尚未验证可达的混合分类 |
| WindowExecBase/WindowExec | 输出为child输出追加windowExpression.toAttribute；空partitionSpec要求AllTuples，否则ClusteredDistribution(partitionSpec)。所需排序为partitionSpec各键ASC再接orderSpec；输出分布及排序透传。不会因函数或类型未支持创建额外Single回退 |
| WindowGroupLimit策略及PP | LP选择Final(Partial(planLater(child)))；Partial要求Unspecified，Final按空/非空分组要求AllTuples/Clustered；两阶段均要求partition ASC＋orderSpec，输出/schema/属性透传，保留limit/mode和rank表达式的复制、改写、结构身份 |
| 清理冗余Partial | 只匹配Final直接包Partial且原child满足outer分布；保留源不额外比较两层rank/limit字段的条件。遵循本项目可选规则合同提供独立enabled快照，关闭不影响必要EnsureRequirements；不把清理规则当必要分布修复 |
| DuckDB执行边界 | WindowExec首global排名域已接真实native backend且限定验证通过，WindowGroupLimit 的单键 ROW_NUMBER 首域执行接线见[有序候选](#native-window-group-limit)，未编译/未运行测试；完整函数/frame域未闭合；[Hash排名首域](rdd-core.md#native-hash-window-rdd)兼容实现已接入且限定默认Session网络/独立复审完成。未移植JVM窗口frame/排序/逐行rank循环，不增加C++值计算、逐算子物化或全查询Gather兜底 |

<a id="native-window-group-limit"></a>

Final → Window 父级重绑定接缝现已静态确认并补源码，尚未编译/运行。`855a14471`基线的`NativeWindowBinding::revalidate_prepared`会将合法Final当成非Sort的无ORDER Single输入，因Final具有必需排序而拒绝；更早基线则无条件cast为Sort。现按真实Final父级恢复其实际Sort binding和既有ROW_NUMBER定义，Window继续消费Final产物，不能绕过候选过滤去读原Hash/Partial。

本次完成条件为同query/完整布局/原Hash witness及Final → Window cutoff不变，重复重绑定合法；Partial/Final的既有绑定函数身份一致，拒绝raw/外国定义、错误阶段/limit/顺序/分区域；普通Sort和无ORDER Single窗口分支保留。类型和预算仍限定原生已绑定ROW_NUMBER、一个直接分区键、直接排序及`1 <= N <= 1000`，不开放Rank/DenseRank、多键、新frame、通用child或Stage/Worker协议。

[重绑定实现](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)先保留原metadata/冻结plan、完整parent layout与Hash证明，再恢复Final自身Sort与函数定义，不能通过重新签发函数定义掩盖provider/环境变化；[原RDD阶段校验](../../modules/query/spark_task/src/native_rdd_planning.cpp)核Partial/Final的bound ROW_NUMBER定义一致和原N预算。各阶段仍由原Task compiler构图，局部排名/NULL/内存/spill归DuckDB。原有格式89资格、原producer及OneToOne域继续沿正式EP/Task交接，不新造分布或执行阶段。

断言源码在[原窗口用例](../../modules/query/integration/tests/native_window_rdd_execution_test.cpp)补Final重复重绑定、冻结layout/Hash/cutoff保留，拒绝Partial直接作Window父级、0/1001、Partial/Final N不一致、raw ROW_NUMBER与Rank；双Worker独立ROW_NUMBER bag oracle矩阵补1000边界、保留实际源分区的数据相关空输入及候选关闭空域、原重放。正式compile另核默认及排除推导规则/可选清理关闭时的原生BIGINT谓词普通Window路径：源`IntegerLiteral`资格仍只接受INTEGER，不扩大候选推导，也不伪造PG默认入口已自动产出候选。预期依据固定Spark分布/排序/阶段合同和独立SQL，全部未编译/未运行。

静态实现与默认生产者资格分别登记：[窗口消费收口账](catalyst-rules.md#optimizer-basic-sql-closure)。独立agent已在完整隔离快照静态复审本轮实现、断言及相关owner，未发现该快照中新增的可操作问题；未编译/运行，父级源码修复不替代本节历史范围之外的执行、恢复和性能证据。

### 单键 ROW_NUMBER 有序候选执行

本批为源码接线，未编译、未运行测试。范围限定正分区域的固定 Source/确定性 Project/Filter、一个直接分组键、直接列排序和 `1 <= N <= 1000` 的 ROW_NUMBER（沿现有候选预算）。保留实际 WindowGroupLimitExec 的 Partial/Final 身份、输入/输出属性和真实 RDD 依赖；Partial 在各来源分区选候选，原 Hash Shuffle 将完整组交给 Final，后续普通 Window/Filter 仍按原输出布局计算排名与筛选，不暴露内部候选排名列。闭合范围不扩为 Rank/DenseRank、多键、无分组全局域、任意父算子或故障恢复验收。

机制依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `WindowGroupLimitExec.scala`、`WindowGroupLimitEvaluatorFactory.scala` 和 `RemoveRedundantWindowGroupLimitsSuite.scala`：Partial 不要求完整分组，Final 要求 Clustered/AllTuples，两者均消费分组键前缀与原 orderSpec 的有序输入。保留其候选/完整组阶段约束及冗余规则关闭时合法的执行链；不迁入 JVM 的 SimpleLimitIterator/GroupedLimitIterator。

核读 DuckDB 2.0.0 `src/function/window/window_rownumber_function.cpp` 与 `test/sql/window/test_rownumber_orderby.test`；后者的参数内排序及其它 frame 只作边界参考，本首域未开放。排名、NULL/并列、原生批次与内存均由 DuckDB 执行，现有 `compile_native_ranking_window_expression` 只构造原生表达式。候选 native body 为 Window → `rank <= N` → 原列 Projection → 完整输出 Order；临时排名只存在 native tree 中，不进入 Shuffle schema。输出排序恢复采用 DuckDB Order，不能从分组 Window 的 NO_ORDER 结果推断 Spark 的保序承诺。有序候选资格的协议与两端重证归[Task 合同](protocols/task.md#ordered-window-group-limit)，不放宽旧 format25，不新增 C++ 行循环、状态合并或第二套中间传输。

[spark_window_planning](../../modules/query/execution/tests/window_planning_test.cpp)覆盖真实QueryPlanner递归解析PlanLater、LP/PP身份与表达式改写、分布/排序属性、EnsureRequirements与ValidateRequirements交接，以及固定清理suite的分组删除/全局保留合同。叶节点和rank函数为明确的只描述夹具，不能证明行结果、实际Shuffle、跨Worker、AQE或PG入口；上游JVM套件未运行。源WindowGroupLimit迭代器和EvaluatorFactory已读取，但未移植；WindowEvaluatorFactory及完整frame执行尚未核对，不据类名声明等价。

| 所属模块 / 待办 | 影响与完成条件 |
|---|---|
| catalyst/optimizer：InferWindowGroupLimit及窗口优化规则 | [三条Window结构规则](catalyst-rules.md#window-structure-rules)已有独立入口；[InferWindowGroupLimit源匹配及原五规则Once组](catalyst-rules.md#infer-window-group-limit)已接，native BIGINT谓词限界资格、WindowGroupLimit 的首域 backend 接线见[有序候选](#native-window-group-limit)，默认优化 producer/完整安装仍须分别核验，不能从源形状测试推导任意native rank谓词支持；保持关闭优化时普通Window合法 |
| catalyst表达式/analysis：具体函数和Python分类 | [RowNumber/Rank/DenseRank永久节点及native表达式绑定/编译](catalyst-expressions.md#ranking-window-functions)已有；生产函数解析安装与Python描述仍缺；WindowExec/Task首global排名域已沿[RDD owner](rdd-core.md#native-window-rdd)限定闭合，其余域未完成；未支持明确拒绝。原生类型与frame细节由DuckDB提供；不阻塞已建立PP字段/分布接口 |
| spark_task/DuckDB：完整窗口Task lowering | 需要在同一原生计划中构造窗口及两阶段rank候选限制，保证NULL/并列值/frame/分组排序/空输入及spill语义；global排名WindowExec已有actual RDD/WindowNode/原生Task兼容实现且限定验证通过，见[RDD owner](rdd-core.md#native-window-rdd)；WindowGroupLimit 首域范围见[有序候选](#native-window-group-limit)，其余窗口域仍为执行缺口 |
| execution：默认策略与preparations | Window、WindowGroupLimit及清理规则已有独立入口，完整默认安装仍未完成；RemoveRedundantProjects的Window透传分支仍保守保留待补，影响清理机会而非正确性。默认QueryExecution和AQE生命周期边界仍按原待办推进 |


<a id="union-repartition"></a>
## Union与显式重分区规划

实际核读固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`basicPhysicalOperators.scala:686–768`、`SparkStrategies.scala:995–1000,1032–1061`，以及`DataFrameSetOperationsSuite.scala:1141–1159,1477–1509`的schema/列式主题和`DataFrameSuite.scala:460–472`的Coalesce主题；另核读`UnionRDD.scala`、`PartitionerAwareUnionRDD.scala`全文与`SparkContext.union`选择函数。对应[UnionExec/CoalesceExec](../../modules/query/execution/include/lemo/execution/basic_physical_operators.hpp)、[实现](../../modules/query/execution/src/basic_physical_operators.cpp)及[BasicOperators选择](../../modules/query/execution/src/spark_strategies.cpp)。原规划批只证明永久结构；后继 ordinary Union 的限定 actual RDD/EP 已接入并通过构建、unit及默认Session双Worker聚焦，独立复审已完成，见[执行 owner](rdd-core.md#native-union-rdd)。后继Union上方确定性P/F的whole-root cut及原窄依赖融合已接入且限定运行通过，见[消费者owner](rdd-core.md#native-union-consumers)，不改Union common合同。Coalesce正分区域 no-locality Source/确定性P/F的兼容实现已接入源码，保留差异归[执行 owner](rdd-core.md#native-coalesced-rdd)，产品构建及限定默认Session双Worker已通过，独立复审完成。

| 源合同 | 当前采用与适配 |
|---|---|
| Union多输入结构 | UnionExec直接拥有children，保持顺序/重复引用；没有普通表达式字段。BasicOperators把每个逻辑孩子交给planLater，真实QueryPlanner逐分支展开；不把多个分支包进一个原生全查询计划 |
| 输出身份与类型 | 复用既有Union.merge_child_outputs的DuckDB类型/递归可空性适配：位置宽度一致，native类型必须事先对齐；根及嵌套NULL标记按OR合并，保留首侧名字/metadata/ExprId/qualifier。类型不合格或宽度不一致明确抛错，不cast、不Gather。源StructType.unionLikeMerge的Spark类型表不引入C++ |
| 分布、排序与执行能力 | Union沿源SparkPlan默认UnknownPartitioning(0)与空排序；0表示未提供可证明的物理宽度，不解释成单task或已实际建立0分区。每个孩子默认Unspecified分布/空排序；supportsColumnar与supportsRowBased分别对所有孩子取forall，空集合均true。列式标志仅是源计划能力传播，不证明后端执行可用 |
| Coalesce | 保留numPartitions/child，输出schema委托child；声明count=1时Single，否则Unknown(count)，不透传排序，也不要求child AllTuples。只有显式Repartition(shuffle=false)选择它；不能以类型保护、策略不支持或原生编译失败自动引入。源无额外PP计数assert，合法计数由逻辑Repartition校验 |
| 显式Repartition | shuffle=true创建既有ShuffleExchangeExec，origin=REPARTITION_BY_NUM；false创建CoalesceExec；所选partitioning/计数来自原LP，不重新按经验选择 |
| RepartitionByExpression | 无表达式且无显式数目→REBALANCE_PARTITIONS_BY_NONE；有表达式但无显式数目→REPARTITION_BY_COL；有显式数目→REPARTITION_BY_NUM。保留LP partitioning和advisoryPartitionSize，包括Hash/Range/Single等原LP事实 |
| RebalancePartitions | 按partitionExpressions是否为空选择REBALANCE_PARTITIONS_BY_NONE/COL；直接交接LP partitioning/advisory尺寸。这只是规划origin合同，不运行AQE动态重排或合并 |
| 计算与RDD边界 | Union row 入口将 actual PP 与各 actual child.execute 交 typed union_all backend；columnar 同样委托 actual child.execute_columnar，但当前 BatchScan 列式入口仍拒绝。限定 NativeUnionRDD/EP 首域及 direct compute 差异见[执行 owner](rdd-core.md#native-union-rdd)，限定默认Session网络验证已通过；Coalesce actual多父窄依赖及固定输入组合已接[正式源码](rdd-core.md#native-coalesced-rdd)。没有C++行复制、泛化serde、普通算子强制物化或单点fallback |

[spark_union_repartition](../../modules/query/execution/tests/union_repartition_test.cpp)验证永久节点、属性/类型资格、源列式forall规则、复制身份、BasicOperators选择及真实QueryPlanner分支展开、EnsureRequirements/ValidateRequirements交接。关系/输出属性为明确的只描述夹具，不执行数据，不能作为Union重复行、真实分区数、网络Shuffle或Coalesce空输入结果的证据；上游JVM suites未运行。Coalesce空RDD也必须产生一个实际分区的源边界已读，尚未实现，不能用Single属性声明替代运行证明。

| 所属模块 / 待办或真正阻塞 | 影响与完成条件 |
|---|---|
| RDD/SparkContext / union执行主干 | ordinary positive-partition/no-partitioner 的 RangeDependency/实际父分区路由/位置委托已接源码，unit及限定默认Session双Worker网络交接已通过，见[执行 owner](rdd-core.md#native-union-rdd)。SparkContext.union 空RDD过滤、PartitionerAwareUnionRDD、direct compute 的 RDD/Task partition 身份适配、完整依赖释放与恢复仍缺；保持分支 occurrence 和 native 批次租约，不合并为单计算 Task |
| RDD / narrow Coalesce | 正分区域、无locality、actual根Source/确定性P/F的CoalescedRDD与EP兼容实现已接入源码，产品构建及限定默认Session双Worker已通过，独立复审完成，见[执行owner](rdd-core.md#native-coalesced-rdd)。上方deterministic P/F沿[封闭消费者资格](rdd-core.md#native-coalesced-consumers)复用whole-root实际cutoff/输出owner证明与单region；实现/验证证据统一归该owner，不把根首批证据替代新组合。保真实多父NarrowDependency与K=min(request,N)，PP仍按请求声明；当前源码已补零父 Single 特例及实际计算父的同 Task 多父组合（Region V4/Task99），新增范围未编译或运行；locality、未认证消费者和完整失败/取消回收仍待接 |
| catalyst/native类型 / Union细节 | 目前仅接收已对齐native类型，结构字段名等导致的DuckDB类型不一致仍明确拒绝。相关转换/复杂类型资格须由原Analyzer/DuckDB适配补齐并验证，不能靠UnionExec隐式协调或单点兜底 |
| QueryExecution/Exchange / 默认链 | 本批策略是BasicOperators的正式分支；默认全策略及必要准备安装、Shuffle提交/取消/统计/恢复仍按原owner待办，源origin保留不代表AQE运行已接通 |


<a id="local-table-scan"></a>
## LocalTableScan永久叶子与原生Task切片

实际核读固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`LocalTableScanExec.scala`、`LocalRelation.scala`、`StreamSourceAwareLogicalPlan.scala`、`StreamSourceAwareSparkPlan.scala`和`SparkDataStream.java`，以及`SparkStrategies.scala:1013–1014`、`Optimizer.scala:2258–2281`。补读`SparkPlanSuite.scala:94–104,121–129`的空RDD/leaf默认并行度/收集主题，以及`SparkPlannerSuite.scala:34–59`的extraStrategies与真实LocalTableScan选择；这些原运行断言对应下表RDD/driver待办，未冒称已由本地切片测试覆盖。对应[LocalTableScanExec](../../modules/query/execution/include/lemo/execution/local_table_scan_exec.hpp)/[实现](../../modules/query/execution/src/local_table_scan_exec.cpp)、[本地Task扫描接口](../../modules/query/spark_task/include/lemo/spark_task/local_table_scan.hpp)/[实现](../../modules/query/spark_task/src/local_table_scan.cpp)；普通算子继续由完整DuckDB原生计划执行。

| 主干合同 | 采用与必要适配 |
|---|---|
| LocalRelation四字段 | output/data/isStreaming/stream按源保留，StreamSourceAwareLogicalPlan提供withStream/getStream；newInstance、字段复制及结构身份携带stream。ConvertToLocalRelation三处重建也保留该字段，按源2258–2281闭合消费者。stream是原类型的C++前置声明，未实现connector/offset或流式执行，不用bool替代它 |
| PP及BasicOperators | LocalRelation直接转LocalTableScanExec(output,data,stream,leaf_node_default_parallelism)，最后一项来自实际query-owned Planner settings并随复制/结构身份保留，缺失不猜默认值。PP是叶子，字段复制/表达式遍历/身份保持output和data，默认Unknown分布/空排序；按源canonicalization清除stream身份，非canonical描述保留它。types/rowCount来自既有LocalRelationData，不引入C++值结构 |
| 源本地RDD和driver动作 | 源非空数据按min(rowCount,leafNodeDefaultParallelism)切片并parallelize，空数据emptyRDD；executeCollect/Take/Tail及metrics也有原路径。非空、非零业务且实际min(rows,P)=1的自然单slice已接入[真实RDD/EP](rdd-core.md#native-local-table-rdd)并通过聚焦验证；多slice、emptyRDD、driver动作及指标仍未迁入，不强制降为单分区 |
| Task输入切片 | compile_native_local_table_scan必须显式接收offset/count，合法域是offset≤total且count≤total−offset；无默认全量范围。Stage/Task owner通过既有NativeTaskInputBinding选择该物理对象的输入，使用Task共享TableIndex分配器，不新增分区选择权威 |
| DuckDB原生扫描 | 复用既有NativeLocalRelationData，按native batch切片并交给目标连接拥有的ColumnDataCollection/LogicalColumnDataGet；只在已存在的本地集合输入边界拥有原生数据。普通Project/Filter/LocalLimit等继续接同一棵原生树，不在普通算子间导出/导入或物化，不提取Value、不写C++行循环或通用codec |
| 类型、来源及stream拒绝 | PP沿既有resolved/native输出资格校验；未知LocalRelationData后端及非空stream拒绝，不生成Gather或整查询fallback。任务编译不能借当前接口隐式承担流式Source职责 |

DuckDB侧实际核读固定2.0.0的`LogicalColumnDataGet`、`plan_column_data_get.cpp`、`PhysicalColumnDataScan`及ColumnDataCollection接口；它们拥有原生数据、扫描和物理执行。没有把JVM UnsafeRow/UnsafeProjection/Codegen原样迁成C++计算器。[spark_native_local_table_scan](../../modules/engine/duckdb/tests/spark_local_table_scan_test.cpp)验证真实LP→BasicOperators→SparkPlanner及显式切片输入到完整原生Task树，实际执行窗口之外的本地扫描/连续普通算子。原有指定输入夹具按其原职责优先于BasicOperators，不由新真实LocalRelation分支抢占；新扫描场景不使用关系夹具替代本节点。验证范围以实际runner报告和测试断言为准，不据接口存在声称RDD分区展开或生产扫描完成。

| 所属模块 / 待办或真正阻塞 | 影响及完成条件 |
|---|---|
| RDD/StageTask / collection分区展开 | 自然单slice已由真实Session→RDD/EP→网络Worker及重放验证；多slice需沿固定LocalTableScanExec及ParallelCollectionRDD机制展开真实分片，空集合须保零partition；driver动作和完整恢复仍待补，既有显式provider测试不证明这些已实现 |
| execution / driver收集与指标 | 原executeCollect/Take/Tail、inputRDD和metrics尚未迁入，不能按单Task slice结果代替driver动作；按原机制适配原生批次并验证后闭合 |
| spark_task/DuckDB / 零列扫描细节 | 固定LogicalColumnDataGet构造含非空types断言；当前明确拒绝零列输入，不增加虚假列或丢失行数。后续扩展原生扫描以保留零列行数，并验收空/非空及下游COUNT；此细节不阻塞已有非零列切片接口 |
| connector/streaming / source角色 | 原stream字段/aware trait已保留，SparkDataStream行为和非空stream域未迁入或运行验证；批处理Task明确拒绝，类型域细节不阻塞当前批处理扫描接口 |
| catalyst/execution / EmptyRelation与其它叶子 | [EmptyRelation LP/PP及原生空结果](#empty-relation)已有独立合同；保留逻辑树展示和完整AQE联系仍未完成；OneRow/Range/真实表扫描仍按各自原模块推进，不作为LocalTableScan的隐含fallback |
| validation / 当前证据界限 | 新自然单slice网络验证及重放见[RDD owner](rdd-core.md#native-local-table-rdd)；不含原Spark JVM suites、PG source-free、网络Shuffle、自动默认分区数、driver收集、流式或恢复测试，单Task不要求双Worker都承载工作 |

<a id="empty-relation"></a>
规划图迁移分支已适配原spark_native_local_table_scan注册夹具：Planner/LP/PP/data走NodeFactory及原受控Connection，UnknownData仅保原INTEGER/VARCHAR元数据并继续拒绝计算。独立target寿命场景在独立source owner收集/关闭后再核原weak Connection过期及target执行，不以块内Borrow离开代替GC释放。原检查计数、全部字符串预期、跨chunk切片、零列/宽度/类型/未知provider拒绝保持；未改产品LocalTableScan或多slice生产支持域。 保原source弱引用过期与target执行结果，不放宽产品门禁，新独立审查未执行。

## EmptyRelation保留计划与原生空结果

固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`logical/EmptyRelation.scala`、`execution/EmptyRelationExec.scala`、`SparkStrategies.scala:1015`，以及`AdaptiveQueryExecSuite.scala`的SPARK-49460 cleanup与SPARK-35442 empty aggregate/union断言。对应[逻辑节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/empty_relation.hpp)、[物理节点](../../modules/query/execution/include/lemo/execution/empty_relation_exec.hpp)及[Task空输入](../../modules/query/spark_task/include/lemo/spark_task/empty_relation.hpp)。这些源AQE运行断言尚未迁入完整AQE执行，不以本批节点或手工EmptyRelation fixture代替动态空关系推导。

| 主干合同 | 当前采用及适配 |
|---|---|
| LP保留原计划 | EmptyRelation(logical)是Leaf，logical是retained字段而非普通child/表达式；output委托原logical，isStreaming/outputOrdering在构造时冻结，maxRows/maxRowsPerPartition及Statistics的bytes/rowCount均精确0，不咨询被消除计划的统计 |
| PP冻结schema | BasicOperators选择EmptyRelationExec(empty.logical)，原logical保留为非孩子字段；output在构造时冻结，以便原计划作为transient字段离开driver后仍可用。PP默认Unknown(0)、空排序、无孩子要求，不把0解释成已建立分区或单Task |
| 身份与canonical | LP/PP复制保留原logical，普通字段比较/hash包含其结构身份；PP canonical按源换成LocalRelation(frozenOutput).canonicalized，丢弃原计划provenance身份但保留schema资格。不把原计划当作待执行子树或PlanLater |
| 必要生命周期保护 | [SparkPlan.set_logical_link](../../modules/query/execution/src/spark_plan.cpp)在改动任何自身/继承tag之前，用visited遍历普通children、表达式子查询及EmptyRelation.logical字段；其中typed LogicalQueryStage在普通入口仍明确拒绝；仅[原AQE reOptimize私有scope](spark-aqe.md#adaptive-replanning-core-translation)允许本次optimized图内的精确同owner对象。不能用新Leaf的隐藏原计划绕过既有[AQE回链保护](spark-aqe.md#planning-graph-lifetime)，本批不改变GC/所有权方案 |
| 原生空结果 | compile_native_empty_relation只消费PP冻结schema与Task分配的TableIndex，构造固定DuckDB2.0.0 LogicalEmptyResult及精确ColumnBinding；PhysicalEmptyResult返回FINISHED，不读取/绑定/规划/计算原logical。支持原生零列零行，不补虚假列、丢行数或新建全局任务 |
| Task边界 | DuckDB空结果默认GetTableIndex为空但保留列绑定；输入注册因此也从该节点bindings收集并去重TableIndex，外部binder索引同样必须经过冲突校验。由既有NativeTaskInputBinding和共享allocator安装选定的空输入；Project/Filter/LocalLimit等继续同一棵完整原生树。不另造Stage分区选择或在普通节点间物化。无RDD后端时row/columnar doExecute均明确拒绝，不伪造emptyRDD/driver action |

DuckDB实际核读`LogicalEmptyResult`、`plan_empty_result.cpp`和`PhysicalEmptyResult`；源无ColumnDataGet的非空类型断言，因此空结果的零列场景可直接走原生接口。这不解除[本地集合零列扫描](#local-table-scan)的独立限制，非空零列数据仍需相应扫描能力。

[spark_native_empty_relation](../../modules/engine/duckdb/tests/spark_empty_relation_test.cpp)以真实BasicOperators/SparkPlanner验证原logical无需可规划策略即可成为provenance；metadata-only可变夹具只用于区分LP def/val与PP冻结输出。覆盖stats0、不访问原统计、copy/hash/canonical、typed及零列原生空结果、完整Task消费树、schema拒绝，以及嵌套EmptyRelation/表达式子查询内隐藏LogicalQueryStage的标签修改前拒绝。它不运行AQE推导、分布式空RDD、driver收集、PG/跨Worker或网络Shuffle，也未运行上游JVM suites。

| 所属模块 / 待办或真正阻塞 | 影响与完成条件 |
|---|---|
| TreeNode/execution / 原计划树展示 | 当前C++树渲染缺少源generateTreeString覆盖钩子；普通tree_string尚不追加原logical。logical()/JSON可查provenance；后续恢复原覆盖合同与缩进并验收，不能用innerChildren或普通child改变遍历语义。本细节不阻塞schema/空输入接口 |
| AQE / 空关系推导与图生命周期 | 必须按源AQE规则证明空关系并接LogicalQueryStage/重优化；普通入口guard继续拒绝；AQE重规划的精确对象私有scope及受管回链见[核心方法组](spark-aqe.md#adaptive-replanning-core-translation)，不代表默认执行已开放。新增guard遍历只补已知隐藏LP字段，不是通用GC或全部捕获的图跟踪器，性能尚未测量 |
| RDD/QueryExecution / emptyRDD与driver动作 | 源emptyRDD、inputRDD、executeCollect/Take/Tail及原cleanup运行边界尚未接通；Task内零行结果不能代替零分区RDD、driver收集或AQE完整运行证明 |
| validation / 生产入口 | 当前实际证据为原生Task编译与本地DuckDB空结果；PG适配、自动Stage展开、跨Worker、恢复与源AQE suite仍未验证 |

<a id="range-port-map"></a>
规划图迁移分支已完整适配原spark_native_empty_relation注册夹具：可变MetadataState以实际Member/FieldCodec保输出与排序，Original/Planner/LP/PP走NodeFactory，保动态LP输出与冻结PP/排序/streaming的不同读取时机。原24处check、12处rejects与全部字符串预期保持，包括未知分布0、零列native结果、索引碰撞、隐藏LogicalQueryStage及scalar子查询拒绝。未新增零partition RDD执行或放宽AQE生命周期门禁；collector370c1940f的Empty/Filter/Union集中记录三项构建及原场景执行全部通过，包括本项非child provenance、native零列、索引碰撞与隐藏Stage拒绝；新独立审查未执行，不作为零partition生产执行证明。

## Range实施前源码对应与永久接口清单

本节保留已核定的源码对应；**Range LP/PP、原生分片 RDD 与 Task 已接通，显式及默认多分片已有具名历史场景。** 默认原生查询将本次分区预算传入 Session leaf 并行度；单个切片仍受 DuckDB 2.0.0 的 signed ordinal 上限约束。实际核读固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`basicLogicalOperators.scala:892–1115`的companion/Range；`basicPhysicalOperators.scala:416–678`整个RangeExec（含codegen和非codegen）；`SparkStrategies.scala:1040–1041`；`DataFrameRangeSuite.scala`全文及`LogicalPlanSuite.scala:125–150`。这四个主要源/测试文件摘要与固定inventory一致。现有旧`native_planning/physical_range.cpp`是排序的Range Shuffle，不是数值序列RangeExec，不作为可直接复用的算子实现。

| Spark源结构 / 合同 | 当前结构 | 必要适配与实施入口 |
|---|---|---|
| logical.Range六构造字段：start/end/step、numSlices、output、isStreaming | [永久Range LP](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/range.hpp)已加入六字段、BigInt计数、新身份/复制、统计及排序；不借OneRow/LocalRelation替代 | 在原logical模块添加同名LeafNode+MultiInstanceRelation，使用native BIGINT输出和已有Attribute/ExprId；保留可选切片数与查询前端的独立绑定职责 |
| Range companion与表达式重载 | [LP-BOUND-84](planning-kernel.md#bound-range-expression) 已接上层1–4表达式构造、未运行；不是PG函数名放行 | foldable/类型/NULL/default/顺序保原边界，DuckDB转换及求值提供native整数，标准numeric构造字段不持连接；registry/PG与完整执行仍未认证，不隐式选择单task |
| numElements/maxRows/maxRowsPerPartition、统计/直方图、正负step排序 | Range已接BigInt计数、上界及无直方图统计；直方图元数据后继见 [LP-BOUND-83](planning-kernel.md#bound-range-histogram)，源码已接未运行 | 规划基数及边界用已有BigInt。原numElements的方向不符分支可能给出负元信息，不能自行改成另一套公式；执行空范围判定另有isEmptyRange。大基数的maxRows=None、ceil每分区行数及统计min/max须按源分别核对；现有直方图配置字段由 LP-BOUND-83 消费，专项断言源码未运行，不改变行执行边界 |
| RangeExec(range)及derived字段 | [RangeExec](../../modules/query/execution/include/lemo/execution/range_exec.hpp)及BasicOperators已有选择；query-owned缺省值用显式optional快照交接 | 保留range为源构造身份，start/end/step/numElements/output为derived字段。C++将源隐含session配置作为查询快照显式交接，不能因缺值写入1或200；复制和canonical需保留同一查询来源 |
| outputOrdering/outputPartitioning | 已有SortOrder、RangePartitioning、Single/Unknown可承接 | numElements>0时，numSlices=1为Single，否则RangePartitioning(order,numSlices)；全局空范围Unknown(0)。保留正/负step方向，不声明native层尚未证明的顺序保证 |
| 非codegen分区边界与安全margin | 当前Stage/Task无永久Range输入描述 | 原式为start+(i*numElements/numSlices)*step及下一边界，BigInt计算后饱和到int64边界。只提取为任务区间元信息，不实现C++逐值循环；numSlices大于元素数时允许空区间，不能擅自改成min(numSlices,rowCount) |
| 原inputRDD/doExecute、metrics/中断 | 非空显式单slice已接真实NativeRangeRDD/EP并通过限定验证 | 非空范围保留numSlices个分区，空范围emptyRDD；以后按既有Task权威展开。原Java循环、UnsafeRow、codegen和指标不得伪装成已迁移；完整生成交给DuckDB，未接通的动作继续拒绝 |

### 默认并行度是配置来源合同

独立源码核对后由主线程复核：`classic/SparkSession.scala:707–710`优先SQLConf的可选`spark.sql.leafNodeDefaultParallelism`，否则`SparkContext.defaultParallelism`；`SQLConf.scala:727–734`仅该SQL覆盖值有明确正数校验且无固定默认。`SparkContext.scala:2871–2874`→`TaskSchedulerImpl.scala:983`→backend；固定CoarseGrained backend在`CoarseGrainedSchedulerBackend.scala:709–711`读取`spark.default.parallelism`或`max(totalCoreCount,2)`。这是来源与职责对应，不能直接把该JVM集群数值公式当成本项目当前集群已具备能力。

[默认原生查询入口](../../modules/query/integration/src/native_read_planning.cpp)把已指定的分区预算写入 Session planner 的 leaf 并行度；BasicOperators 只在 LP 未指定 numSlices 时消费该值。自定义 Session 未提供值仍明确拒绝。完整 Spark SQLConf 优先级与资源分配来源尚未接入。新增原生编译断言核对正、负步长的宽整体 Range 分片，每个分片的 ordinal 上限单独生效；未编译或运行。

源Range LP只在构造时require(step!=0)，RangeExec也未自行验证切片数；原下游`ParallelCollectionRDD.slice:117–120`才拒绝numSlices<1。numSlices=0还可能在LP maxRowsPerPartition直接触发除零。后续实现须明确合法域/拒绝时机，不把下游校验写成当前LP已具备能力，也不能把无效配置改成单分区。

### DuckDB原生生成的适配边界

实际核读固定DuckDB2.0.0的`src/function/table/range.cpp`整数参数、HugeInt计算、GenerateRangeParameters/RangeFunction及注册；`bind_table_function.cpp`相关绑定路径、`plan_get.cpp`输入子树分支、`physical_tableinout_function.hpp`与TableFunction顺序字段；另读取现有`native_planning/query.cpp::bind_streaming_series`作为native in/out调用链证据，不引入旧全局规划链。

- 此固定版本整数range通过in_out_function消费native参数输入并生成BIGINT；不是只填一个普通function回调即可调用。Task原生编译已构造参数输入子树/输入类型、列绑定及同一Task index域，不拼SQL或让C++生成行。
- 原生range使用FORCE_SINGLE_THREADED，这是**单Task内**生成实现，不是全局numSlices=1。其OperatorOrder读取TableFunction.order_preservation_type，默认INSERTION_ORDER；原生INSERTION_ORDER承诺受可关闭的插入顺序策略影响；当前在同一DuckDB计划中用原生Order补足为FIXED_ORDER，不能省略保证或新增Gather。
- Source codegen initRange含numElements.toLong再构造BigInteger，非codegen直接使用BigInt分区式。后端不移植JVM代码；分片以非codegen的BigInt区间合同核对。超Long基数的两条源路径不能仅凭同名Range宣称运行等价；尚未运行Spark JVM对照。

### 按依赖推进的实现批次

| 批次 / 所属模块 | 完成条件与验证范围 |
|---|---|
| LP/PP永久结构与策略 | 添加原六字段LP、RangeExec及BasicOperators选择，保留新身份/canonical、排序分布和精确规划边界；明确query配置输入，不引入临时whole-query节点 |
| Task区间与native输入 | 只接明确partition id与原分区数，按源边界构造目标DuckDB输入树并复用共享index allocator；正/负step、空区间、跨int64差值、INT64极值、方向不符分别与独立期望对照。未支持域明确拒绝 |
| RDD/Stage接线 | 真正分布式阻塞：从session/context获得默认并行度并按源展开各Task，证明无重复/遗漏和空范围零分区；本地单Task生成测试不能关闭该项 |
| 非阻塞细节 | Range表达式构造的registry/PG及完整类型域、直方图运行验收、metrics和driver动作按各自owner补齐；保留接口和错误边界，不要求先填满所有函数/类型分支才推进其它主干 |
| 验证证据 | DataFrameRangeSuite正常/反向/极值/多空分区/随机codegen开关/取消、LogicalPlanSuite每分区maxRows为源测试对应。本批C++断言范围见下节；未运行上述Spark JVM suites。取消、跨Worker与源JVM开关结果不能由规划接口或native序列测试代替 |


### Range LP/PP本批实现与证据范围

[逻辑实现](../../modules/query/catalyst/src/plans/logical/range.cpp)采用原六字段及BigInt公式，保留方向不符时可能为负的numElements、long可表示性判断和每片ceil上界。min/max统计使用BigInt中间结果及明确64-bit wrap，避免C++有符号溢出；只计算规划统计，不产生数据行。输出默认为新ExprId的非空BIGINT id；newInstance刷新输出，copy/canonical沿正式树机制。源表达式构造的原生适配见 [LP-BOUND-84](planning-kernel.md#bound-range-expression)，toSQL/源simpleString 后继见 [LP-BOUND-85](planning-kernel.md#bound-range-rendering)；registry/PG接线仍待补，不能将构造适配写成前端参数绑定完成。

[物理实现](../../modules/query/execution/src/range_exec.cpp)保留range为源Product身份，查询默认值快照仅供derived numSlices与复制使用，不额外进入该身份。BasicOperators无默认快照且LP无显式numSlices时抛错，显式值可独立规划；无猜测1或200。非空整体范围按源保留所有切片，包括空片；partition_bounds使用BigInt ordinal式及safe margin，检查Task索引与正分片数，全局空范围拒绝生成不存在的Task边界。RangeExec::execute现交真实typed backend；默认分片、多分片和空范围的真实接入与验证状态归[RDD/EP owner](rdd-core.md#native-range-rdd)；显式分片原生生成接口见下节。

StatisticsOptions加入源SQLConf的histogram_enabled=false、histogram_num_bins=254配置快照字段。非零numElements的直方图函数已按 [LP-BOUND-83](planning-kernel.md#bound-range-histogram) 接源码，零count沿源提前返回零统计；查询快照字段与bin合法性由该合同消费，运行及完整会话配置解析仍待验证，不据静态接线认证执行。

[spark_range_planning](../../modules/query/execution/tests/range_planning_test.cpp)对应DataFrameRangeSuite及LogicalPlanSuite的规划/边界子集，覆盖源负/零/超int64计数、stats、输出身份、正负排序、Single/Range/Unknown、空片/极端步长/饱和边界、无默认值拒绝与真实BasicOperators/SparkPlanner多片消费。它只检查元信息和结构，不生成行，不证明原生序列、聚合/取消、Task调度、driver动作或源JVM代码已运行。该历史规划测试不证明后继真实RDD已执行；Histogram 的 LP-BOUND-83 新增断言源码未运行；参数构造适配见LP-BOUND-84，其registry/PG、完整会话默认值和其余RDD域仍按上表原归属推进；显式分片原生in/out绑定见下节。


### Range显式分片的原生Task输入

[compile_native_range](../../modules/query/spark_task/include/lemo/spark_task/range.hpp)与[实现](../../modules/query/spark_task/src/range.cpp)归lemo_spark_task；Stage/Task调用方必须指定partition id及共享index域内三个不同索引（DummyScan、参数Projection、输出Get）。沿RangeExec.partition_bounds取BigInt分片及饱和边界，不另选分区数；复用NativeTaskInputBinding接入完整Project/Filter/LocalLimit树，普通算子之间不导出或物化。未知schema、streaming、非法索引/切片数和全局空Range无Task路径明确拒绝。空片仍构造原生range，保持原分片集合。

实际核读固定DuckDB2.0.0的range.cpp整数global/local init、in/out及cardinality：这些回调接受null bind_data；这里保留system.main.range的真实三BIGINT重载，不推广为通用表函数可省略绑定。原生LogicalGet设置一个BIGINT输出、column id 0、三BIGINT input_table_types及Projection(DummyScan)子树。常量只是分片参数，实际序列向量、批次、内存与执行均由DuckDB生成；不复用旧全局Planner、SQL或C++行生成器。

**顺序适配与成本：** fixed native PhysicalTableInOutFunction提供INSERTION_ORDER；plan_insert.cpp::PreserveInsertionOrder配置false不要求保留它。现有Task编译API返回原生树，尚无编译后到执行前的设置冻结校验，因此当前始终在该输入内部增加原生LogicalOrder(id按step方向)。PhysicalOrder::SourceOrder为FIXED_ORDER，collector/pipeline在设置false时仍保序；修改编译后的设置也不能绕开该保证。排序完全在同一Task内，由DuckDB管理内存/spill，但有额外本地排序成本；不宣称流式性能等价。后续消除排序须证明不可变绑定环境或原生固定顺序资格，而不能只移除保护。

**所属待办与完成条件：** DuckDB整数range.cpp:202将current_idx窄化为int64；当前按饱和后分片区间精确计算行数，单片超过INT64_MAX明确拒绝，总数超过Long但每片未超域仍可构造。扩展归DuckDB native generator模块，完成条件为无损ordinal推进及跨有符号边界的原生测试；不因该极端域阻断正常Task接口。跨实例计划恢复/固定函数引用导入、默认并行度、RDD/调度、metrics及取消仍属原表后续批次，不能将本地构造与执行证明扩大为分布式执行完成。

[spark_native_range](../../modules/engine/duckdb/tests/spark_range_test.cpp)使用真实DuckDB执行，覆盖正负step、多片/空片、多批次、极端端点与饱和、两种插入顺序设置及编译后变更设置；真实Planner加Project/Filter/LocalLimit在共享index域形成一棵Task树。拒绝重复索引、无效分片、streaming/类型不符和原生ordinal超域。仅显式选择Task，无调度器替身；最终运行证据见本批runner报告。

<a id="native-task-shuffle-handoff"></a>
规划图迁移分支已适配原spark_native_range注册夹具：LP/RangeExec/Planner统一经NodeFactory，原分片选择保持同frame Borrow，native输入绑定仍同步编译原Task Region。原8处check、8处rejects及全部字符串预期保留，覆盖正负步长、稀疏分片、极值/饱和、多批次和streaming/类型/容量拒绝。该历史夹具证据不证明后继默认值/多slice制品已通过；collector2e89a208a的Range/Local/Sort首轮记录中Range构建及原完整场景通过；Local单独后继修正不影响本项源码，新独立审查未执行。

## 完整原生Task到既有Shuffle writer的交接验证

[spark_native_shuffle_output](../../modules/engine/duckdb/tests/spark_shuffle_output_test.cpp)作为跨模块IT组合现有接口：真实BasicOperators/SparkPlanner将LocalRelation→Filter→Project→局部Sort→LocalLimit→显式4桶RepartitionByExpression规划为PP；测试把Exchange孩子作为完整Task区域，显式选择3个源切片。每个Task在独立DuckDBExecutor中通过compile_native_task_region一次构造原生树，Executor直接提交LogicalPlanStatement；成功路径通过NativeQueryStream逐批取得owned DataChunk，DuckDBShuffleWriter在批次租约内借用并finish生成候选Parquet文件。空输出及消费失败路径仍覆盖同步回调接口。普通算子之间没有导出/导入或额外文件边界；局部Sort的计算和阻塞行为、输入LocalRelation及Shuffle的合法物化边界仍保留。

规划图迁移分支已完整适配原spark_native_shuffle_output注册夹具：真实LP/Planner/Local数据走NodeFactory及受控Connection；native DuckDBPlan只捕获显式外部Root句柄，回调在owner frame借用实际Task/Scan，不保存Borrow，不改变TaskContext/RDD/Iterator/Writer权威。原25处check与全部字符串预期保持，三Task/四桶、空输出、callback/pull取消/失败、停止writer不发布收据、连接释放及同级已关闭输出不被删除均保原场景。未新建codec、Stage、协议或生产Worker PP依赖；collector3fe3b2921的剩余原生消费者四项记录四项构建及实际执行全部通过，保原三Task/四桶、空输出、callback/pull取消/失败、连接释放与同级输出隔离清理，未加全局PP到Worker；新独立审查未执行。


该IT组合测试制品，**不修改Worker执行代码或生产入口**。Executor原生拉取接口的独立合同见[下一节](#native-query-stream)。仅测试制品组合lemo_spark_task、lemo_task_backend与既有lemo_worker/executor；Worker不因此消费全局PP、Analyzer或Optimizer。固定源依据为Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的ShuffleExchangeExec.prepareShuffleDependency及ShuffleWriteProcessor.write成功/失败关闭合同；本地适配实际读取Executor::query(DuckDBPlan)、region编译、DuckDBShuffleWriter及ParquetOutputWriter的native Hash/批次/关闭路径。没有移植JVM行序列化器。

| 交接场景 | 断言与能力边界 |
|---|---|
| 3个显式Task、每Task多批次、4个Hash桶 | 每Task5000行，独立计划构造；检查全部桶坐标、实际文件行数及DuckDB hash(key)%4域；12份实际Parquet的双向EXCEPT ALL与原生SQL参考结果一致，包含长VARCHAR及payload NULL |
| 关闭后的候选收据 | bytes/digest与实际文件fingerprint一致；未调用OutputTracker、TaskSet accept、发布或网络服务，关闭候选不等于已选Attempt |
| 正常谓词将所选源切片全部过滤 | 原生执行输出0行/0批，仍按显式布局关闭4个可读零行Parquet，不生成虚假数据行，也不据此决定空RDD应该调度几个Task |
| 取消与消费者失败 | 同步回调路径返回false/抛错；Iterator路径第一批后TaskContext中断/抛消费者错误，停止writer并经Task完成回调关闭原生查询。四种情况均不得正常finish收据，引擎可复用；仅清理失败Attempt候选并核对兄弟摘要，非分布式kill或完整恢复证明 |

输入SQL只创建测试LocalRelation快照；文件查询SQL用于oracle和输出检查，不进入生产Task编译。BIGINT/VARCHAR交接验证不扩写成所有Parquet类型、内存压力/spill、线程并发、RPC或跨Worker恢复覆盖。固定源write processor的完整运行类、默认serializer/processor provider、后端handle租约、Stage/per-map输出接纳仍见[注册owner](rdd-core.md#shuffle-dependency-registration)；这项本地真实IO证据不能代替它们完成。


<a id="native-query-stream"></a>
## Task原生拉取结果的所有权与退出

[NativeQueryStream](../../modules/engine/executor/include/lemo/executor/native_plan.hpp)属于Executor，只接受显式shared DuckDBExecutor和完整DuckDBPlan。open完成绑定/提交，fetch返回shared原生DataChunk或EOF；它与同步query复用同一原生执行状态，同步路径仍使用unique批次。仅取消可并发，fetch/close/stats由单消费者调用。接口不依赖RDD或全局PP，不引入后台转发、行编码或额外结果拷贝。

固定DuckDB2.0.0的query_result_stream.hpp、query_result_stream.cpp及query_result.cpp是引擎适配依据：ChunkFormat本身产生拥有原生缓冲的批次；本接口只增加Executor和该批次的共同租约。EOF释放查询与单查询保护，保留的早期批次不会阻止该Executor执行后续查询；最后租约释放后方可销毁Executor。close提前终止未完成查询，不排空，不代表写入完成；成功计算必须读到EOF。显式关闭异常映射为既有Execute阶段，析构及原始错误清理保留首个错误。QueryEnd故障的退出依据为固定client_context_execution.cpp中EndQuery先清除active_query再调用扩展回调。

[native_query_stream](../../modules/engine/executor/tests/native_query_stream_test.cpp)覆盖多批次顺序、长字符串/NULL保活、提前关闭、EOF/空输出、放弃游标、Prepare/执行错误、取消及QueryEnd故障清理；[真实Shuffle交接](#native-task-shuffle-handoff)覆盖该接口到现有writer的候选文件语义。测试不代表TaskContext取消、并发fetch或跨实例恢复已完成。

**所属待办与完成条件：** Iterator<DataChunk>薄适配与真实writer消费见[下一节](#native-task-iterator)；RDD.compute/iterator及默认writer processor/provider仍归[rdd注册owner](rdd-core.md#shuffle-dependency-registration)，须连接真实Stage/Task消费者，不另建值模型。Stage/per-map接纳、固定Task编码和跨实例导入仍阻塞正式执行链；具体函数/类型扩展按原生Task owner逐项明确拒绝，不因补齐所有细节才推进这些主干。


<a id="native-task-iterator"></a>
## 原生Task到标准Iterator及Task清理

[NativeTaskIterator](../../modules/query/task_backend/include/lemo/task_backend/native_iterator.hpp)将完整DuckDBPlan接为Iterator<DataChunk>，归独立`lemo_task_backend`适配库，仅依赖lemo_rdd与lemo_executor。源码include与传递链接检查禁止其依赖全局LP/PP、Planner、master或Worker角色；Worker尚未安装该入口，不能因测试组合就声称生产Task已切换。

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`对应为：DataSourceRDD.scala的PartitionIterator prepared-value协议（hasNext仅在无预备值时推进，next取走同一项、结束抛错）；InterruptibleIterator.scala全文的hasNext中断检查/next委托；TaskContextImpl.scala:317–340的createResourceUninterruptibly构造、注册完成回调、finally恢复并处理pending interruption。这里只移植本地计算reader的迭代/清理机制，不宣称DataSourceRDD全部扫描、metrics或分区逻辑已移植。JobCancellationSuite.scala:724–846的SPARK-50768打开/关闭oracle已核读；未运行JVM suite，未在固定tree找到专名DataSourceRDD suite。

native adapter单消费者且最多预取一个原生批次；不复制批次、不生成值、不增加线程或普通算子物化。重复has_next不推进；stats计已取出的原生批次/行，包括当前预取项，不是已交付给消费者的计数。Task中断在has_next检查，即使已有预取项也不能绕过；next按源只委托内层迭代器，调用者按标准has_next/next消费。执行中DuckDB中断仍由Executor取消接口负责，真正Task runner的中断信号接线未完成。

open通过TaskContext的uninterruptible资源工厂创建cursor并注册关闭回调。回调仅持State，无Context反向引用；iterator持有Context，已返回批次持有原生engine租约。EOF关闭查询但允许保留早期批次；显式close、iterator析构或Task完成提前停止，后续迭代明确抛closed-before-EOF，不能伪装成功EOF。原生fetch失败保持原exception_ptr并关闭，重复迭代不重启。显式关闭异常直接报告；析构不能抛异常，其关闭失败暂存在State，由已登记Task完成回调报告，保留Task原错误。Task完成回调必须在消费退出后执行；不支持完成回调与fetch并发，也没有用锁掩盖错误Task生命周期。

[native_task_iterator](../../modules/engine/duckdb/tests/native_task_iterator_test.cpp)使用真实DuckDB+已有TaskContextImpl生命周期，覆盖标准typed iterator多批次完整有序行/NULL/长值、重复has_next、真实EOF与空输入、提前/放弃关闭、批次保活和无Context环；缓存项中断、原生fetch取消不变EOF；构造前/构造中pending kill的资源释放；Task清理及析构延期关闭错误保留。测试Context的未迁移metrics hooks明确拒绝，非默认TaskMetrics实现。实际PP→完整native Task→标准Iterator→既有Parquet writer的正常及失败IO由[同一交接IT](#native-task-shuffle-handoff)覆盖。

**所属待办与完成条件：** runtime-rdd的非缓存/已物化检查点选择已按[选择合同](rdd-core.md#rdd-iterator-selection)接入；persist/unpersist注册控制已按[rdd owner](rdd-core.md#rdd-persistence-control)接入；native cache后端和Stage/Task调用仍缺，不能以该native reader替代整个RDD运行系统。[TaskMetrics结构/default reporter](rdd-core.md#task-metrics)已接；真实指标采集/回传、typed native ShuffleWriter/MapStatus候选、backend handle与读取租约、per-map受控接纳及跨实例Task导入仍按[rdd owner](rdd-core.md#shuffle-write-processor)推进。metrics细节、额外类型与函数分支归各自现有待办，未实现明确拒绝；不为补齐它们阻断其它主干。


<a id="sql-execution-rdd"></a>
## SQLExecutionRDD：查询配置捕获与父 iterator 交接

固定Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/.../execution/SQLExecutionRDD.scala`全文、`QueryExecution.scala:252–254`、`SQLExecution.scala:39–42`已核读；对应专属suite未找到，实际核对ExecutorSideSQLConfSuite:120–130的SPARK-28939及QueryExecutionSuite原阶段/ready主题，不冒称JVM suite已运行。精确path/SHA256/Git blob。

[永久接口](../../modules/query/execution/include/lemo/execution/sql_execution_rdd.hpp)/[实现](../../modules/query/execution/src/sql_execution_rdd.cpp)归既有lemo_spark_execution，复用RDD原父构造器、OneToOneDependency、SQLConf和TaskContext。元素角色沿现有SparkPlan.BatchRDD使用DuckDB DataChunk，替代JVM InternalRow；没有新行codec、计算器或数据物化。构造时复制getAllConfs显式值，保留独立的原public var sqlRDD引用；partitioner按源val捕获，get_partitions返回父分区描述。C++已有RDD的vector快照适配复制容器但共享原Partition对象，不重编号/缩减分区，不增加Gather/Shuffle/Stage。

executorConf是普通lazy：首次需要时创建新SQLConf并逐项setConfString，只成功后发布；失败可重试，区别于QueryExecution.lazy_to_rdd的失败缓存。compute仅检查所传TaskContext的EXECUTION_ID_KEY是否缺失：缺失才with_existing_conf包装父iterator取得，empty string也算已存在，root ID不能代替execution ID；存在时直接沿父iterator。scope在取得iterator后即恢复，不覆盖其后has_next/next，也不替代TaskContext TLS安装。父iterator、缓存/checkpoint路径及失败按原RDD.iterator交接，不自行遍历、缓冲或修改输出批次。

QueryExecution.to_rdd已成为正式消费者：先executed_plan()->execute，再从QueryExecutionSession.sql_conf取真实typed配置，构造SQLExecutionRDD；配置访问失败/父execute失败不互换顺序，不发布伪成功。新session getter对应原sessionState.conf，不是通用阶段回调或默认环境快照；限定NativeReadSession已接真实PG，完整SessionState尚未接入。通用默认preparations仍明确拒绝；限定 native profile 已由下节真实准备与 RDD 合同承接，不能登记为整个QueryExecution/Task/MPP已闭合。

[SQLExecution主干](#sql-command-execution)已接入独立ID分配/嵌套root、managed query registry、native SQL事件、属性传播及源finally顺序；生产listener、Session tags/artifacts和Shuffle cleanup缺口由该节维护。SQLConf API桥与实际scheduler/session宿主归[原owner](catalyst-catalog.md#sqlconf-core-port-map)，它们不改变本包装器只消费getAllConfs/setConfString/withExistingConf的依赖事实，后续须在同一长期结构中组合。

初次构建因测试辅助bind与std::bind发生ADL冲突未进入产品断言；随后native RDD通过、QE夹具因准备规则未保留新执行观察状态失败，修正该夹具复制后最终通过，没有据此更改产品求值顺序。

- sql_execution_rdd使用真实DuckDBExecutor/NativeTaskIterator和完整原生range/sort Task计划，对照5000行的多个原生批次，保留两分区描述、partitioner捕获和原iterator指针；验证创建时配置快照、tracked空/非空ID与root-only、scope及时退出、外层恢复、取得异常身份和实际Task取消出口。测试中的SQL解析只构造Task夹具，不是PG adapter或全局规划入口。
- invalid捕获配置下的tracked路径不触发executorConf；untracked懒初始化失败不取得parent，源test-only unregister后可重试；8线程仅以parent明确抛错的metadata probe核对单次发布/线程scope恢复，不声称并行DuckDB数据执行或生产并发调度。
- QueryExecution测试沿原允许的自定义Analyzer/Optimizer/Strategy/preparations夹具，确认to_rdd实际返回该wrapper、父RDD身份、execute→conf顺序、创建时快照及独立LazyTry成功/普通失败缓存。其parent只做metadata观察并明确拒绝计算，数据计算证据来自前一真实native Task夹具；不能把两者写成生产SQL端到端。

非阻塞元数据待办仍归[RDD owner](rdd-core.md)：该新RDD继承的formatted_class_name桥尚未安装，RDDInfo.from_rdd在无显式name时会沿现有入口拒绝；实际资源profile/Context宿主也未由测试上下文补成生产安装。Stage登记前须按原消费者补齐，不以本批分区/配置测试推导这些元数据出口已闭合。

剩余合同：完整SessionState/Builder及PG会话配置来源、SparkPlan.execute_query的原active session/RDDOperationScope、AQE/完整命令provider与准备、SQLExecution生产事件/取消/非默认cleanup、其它必要RDD/Shuffle边界、任意SQLConf跨Worker传播/恢复。限定固定read已有真实PG与Worker消费者，见[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)，不把初批wrapper夹具证据扩大为这些完整合同；集群恢复/表写与JVM验收仍缺。

固定native Scan供给由[查询装配](planning-kernel.md#native-read-analyzer-与固定-scan-的查询装配)维护：每occurrence独立Scan/Batch，原分片策略和完整覆盖检查后发布InputPartition。typed empty保留一个分片；通用Batch零分片合同不因此改变。输入owner只保存固定事实和片段，不拥有运行Attempt/read pin或替代RDD。

### 按适用节点读取 Planner 后端能力

Aggregation以`optional<AggUtils>`保存真实backend能力：有factory时保留原同一个AggUtils/callback目标，无factory时仅实际匹配Aggregate才拒绝；原normalize也在匹配后检查。JoinSelection只在真实消费位置读取native能力：普通等值Hash不要求无关default literal/orderable角色，NULL-safe extractor/SortMerge/诊断各按原分支读取，其余策略顺序不变。没有替换七策略列表或给缺失能力填成功/throwing假provider。原非法分区配置仍在SparkPlanner构造时拒绝。这样普通fixed Scan/Filter/Project可使用真实默认Planner而无需无关聚合/Join服务，实际匹配缺能力仍明确失败，不回退旧规划器。固定SparkStrategies.scala的Aggregation/Join分派及相关原suite作为source依据；此按需装配本身不证明Aggregate/Join可执行；后继Inner SHJ交接见下。

### 真实 Scan / Narrow native RDD

[纯execution backend角色](../../modules/query/execution/include/lemo/execution/spark_plan_rdd_backend.hpp)由最终prepared clone显式绑定同一query owner；绑定在独立mutex下全树校验后发布，空/冲突/已开始执行拒绝，不复用prepare/subquery锁。Scan、Project、Filter的原do_execute创建真实[NativeDataSourceRDD/NativeNarrowRDD](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)；保留原SparkPlan prepare/wait/canonicalized/LazyTry时序。Narrow是真OneToOneDependency，RDD分区index连续，原非连续split ID留在payload，不强转ID或重新split。

每个RDD只持detached physical clone，避免原SparkPlan的LazyTry缓存与其RDD互持。原Scan/Filter/Project region的compute校验同一源partition/TaskContext，经同Task Binder编译到原fragment/finalize/restore；后继Single/Hash Shuffle作为显式metadata输入边界，区域在此停止，不跨Exchange复制其父计算。不运行父C++逐算子iterator，不以普通算子间物化替代计算。规划期 NativeRDDPlanningServices 只提供真实Context和独占compile session；NativeRDDTaskServices派生能力额外提供executor/input lease。每次compute在编译前要求实际Task执行能力，再取得独占executor交原NativeTaskIterator；本地RDD.compute的生产TaskServices尚未安装；显式read入口经共用helper编译EP交原Worker执行，不需要Master提供本地执行回调，也不把RDD变成另一调度器。

选中URI先由NativeFixedInputUris类型封闭，required resolver只定位已选文件且保留schema/ranges/数量；未定位状态不可直接传restore。typed input lease由iterator wrapper与提前注册的completion listener共同持有，TaskContext原LIFO先关State再释放lease，覆盖open资源注册后TaskKilled窗口；services/executor/lease不得强持TaskContext。wrapper销毁先关闭inner native stream，后释放读lease。显式生产read入口已接；LocalTableScan 的接入归 [RDD owner](rdd-core.md#native-local-table-rdd)，OneRow 归[独立合同](#one-row-native-input)；限定固定source RDD到EP已由下节承接；本批没有旧PP策略再规划。

独立快照审查确认 public native RDD backend 也可绕过 Optimizer 直接使用，因此 data_source 在读取 Batch/分片前强制核实真实 NativeQueryTable 与 NativeFixedScan 的同一固定来源身份，复用原 schema/snapshot 检查。仅相同 schema、描述文本或别表的真实 typed partition 不足以证明来源。负例以伪装 Scan 转交另一表 Batch，确认在 to_batch 前拒绝；本批五项记录覆盖该修复及原 native RDD。此修复关闭局部来源混淆，不扩大已支持算子域。

### QueryExecution 的限定 native profile

原 QueryExecutionSession 增加 typed optional native 准备选项及真实 RDD backend；缺省为空保留通用路径。QueryExecution 在原 planning active scope 内以独立 LazyTry 一次捕获二者，构造器不读配置；native executed_plan 先沿实际Session调用PlanSubqueries，再调用不可替换的安全六规则准备入口；递归子查询也消费同一native profile，保留原 clone、tracker、失败缓存与 ready 时序，不用自定义 preparations 覆盖阶段。

to_rdd 先取得 executed_plan，再进入真实 session active scope，核实 Scan/Filter/Project、Single/限定 AttributeReference Hash Shuffle 与普通Inner ShuffledHashJoin组成的显式域、绑定冻结 backend，调用原 SparkPlan.execute，最后读取真实 SQLConf 包装 SQLExecutionRDD。父执行与 conf 的原求值次序保持；没有另设规划阶段。LocalTableScan 等未接 RDD 仍明确拒绝；OneRow 的实际 singleton strategy 和组合边界见[单行输入](#one-row-native-input)。通用 QueryExecution 路径与自定义测试角色不因此升级生产能力。

[真实 native QueryExecution 测试](../../modules/query/execution/tests/query_execution_native_test.cpp)没有覆盖阶段方法：使用原 Analyzer/native 服务、原 Optimizer/native 服务、真实七策略 Planner 与必要准备，得到真实 SQLExecutionRDD→Narrow→Source 并计算三分片、NULL/重复输出；catalog/零注册 cache 与 Context 为明确夹具，未接 PG/调度。五项聚焦同时覆盖原 QueryExecution、native RDD、固定 Scan 合同及模块边界。首次准备仅夹具头文件缺失、未进入断言，已在本批修正；未据此扩大产品能力或重复无关回归。后续实际Session/Context/request bootstrap、RDD→EP与限定Worker链已接，见[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)；其它必要算子/宽依赖、取消恢复与AQE仍待闭合。

### 后继 source-free RDD 的已核边界

固定 Spark 4.0.1 LocalTableScanExec.scala:54–60 对空 rows 使用 emptyRDD（零分区），非空用 min(rowCount, leafNodeDefaultParallelism)；ParallelCollectionRDD.scala:117–128 以 floor(i*N/P) 切片。EmptyRelationExec/EmptyRDD同样零分区，SparkPlanSuite.scala:95有直接断言。OneRow 在 SparkStrategies.scala:693/1038–1039走 RDDScanExec/singleRowRdd，独立的一分区零列行，不能当空 LocalRelation。

原生 LocalTableScan/EmptyRelation 的 Task 计算和 collection 拥有权继续由 DuckDB 承接。真实零分区、零 map、终端空结果及当前验收状态统一见[零域合同](#source-free-zero-partition-boundary)，非空自然分片见[RDD owner](rdd-core.md#native-local-table-rdd)。不以局部零行文件测试代替零 Task 证明。

### 真实 SQLExecutionRDD → EP

[入口适配](../../modules/query/integration/include/lemo/cli/detail/native_rdd_lowering.hpp)只接实际 SQLExecutionRDD 与 final NativeDataSourceRDD/NativeNarrowRDD/NativeShuffledRDD/NativeJoinRDD；校验 wrapper 的公开 sql_rdd 与原依赖一致、同 Context/服务、真实窄依赖与已登记的typed宽依赖、连续完整父分区域、无 cache/已物化checkpoint，以及原固定分片全集覆盖。source mapping 当前必须为显式full-width identity；不猜裁剪重排。Source/Value/Computation IDs在本次编译显式分配，不转换RDD/ExprId。

入口沿真实RDD依赖DAG按Source、Shuffle与Join边界收集有序region，每个region内保留实际Filter/Project步骤与原父分区域；跨边界必须是同一个NativeShuffledRDD及其真实父，不把RDD ID/ExprId当编译ID。纯Scan用Source Spec，区域内Filter/Project用逐步LocalRegionSpec/PartitionLocal；无额外本地步骤的真实Shuffle reader用Exchange/Gather或Hash Spec。Source外部slot只声明原固定输入，Shuffle slot只声明实际producer输出，不贴假Source标签或在普通算子间添加物化。selected Spec按真实external output resolver校验后，共用原lower_execution_regions的selector/compiler/expander与正式validation；没有旧PP重新选择Exchange/Sort。

[NativeShuffledRDD合同](rdd-core.md#native-single-shuffled-rdd)保留SinglePartition，并接普通Hash：原BasicOperators由永久Repartition(1,shuffle=true)或RepartitionByExpression产生真实ShuffleExchange。native Analyzer/Optimizer前后proof对后者要求显式2–4096分区、非空实际确定性AttributeReference键、无advisory大小；count-one表达式、无显式count、Range/RoundRobin/复杂键继续拒绝。backend在注册前再封存实际输入occurrence、类型/比较及native family，LP准入不代替执行能力证明。原CollapseRepartition/OptimizeRepartition继续原默认位置与行为，七项显式排除不变，不新增策略或放开set/object/aggregate producer。属性比较沿原Attribute值语义保留ExprId、type/collation、nullability、name/qualifier、metadata及annotations，不要求Alias每次to_attribute返回同一个C++对象。

compile_native_rdd_region 从原compute抽出同Binder的完整Task编译/finalize；compute和EP使用同一checked payload，helper不读取文件、取lease或执行。Source边界消费原fixed schema/mapping；Shuffle边界通过原compile_native_boundary_input绑定封存的完整positional storage Schema，不读文件、不接本地Shuffle reader，也不遍历上游计算。Master只持NativeRDDPlanningServices（Context/compile session），local compute额外要求实际NativeRDDTaskServices，缺失在编译前拒绝，不填Worker假回调。SQLExecutionRDD增加captured_execution_conf_scope，复用原executor_conf成功缓存与失败重试，EP同步进入该scope，不读ambient或复制另一配置。原compute对EXECUTION_ID_KEY的行为不变；不据此承诺任意SQLConf跨远端传输。

每个真实宽边界将前一region的输出封存为下游input_schema。Single producer逐map保留原Single output并声明原Gather writer；唯一reducer用compact `SharedShuffleRead{0,mapCount,1}`及Gather端口。Hash producer复用原Hash output/writer，键field IDs来自封存Schema的实际ordinal，按顺序保留重复；第i个普通reducer用完整map域、bucket[i,i+1)的compact SharedShuffleRead及Shuffle端口，不把M个map复制为M份输入描述。每个region的computation/partition范围与真实RDD逐项核对，线性Source/Shuffle路径的最终Stage数必须等于真实宽边界region数；Join上方真实窄计算另按原region证明融合，不用region条目数冒充Stage数。多个Single边界可形成多region链，不能被融合删去真实Shuffle。编译只输出原EP描述；Worker直接沿既有writer/read、manifest与选中输出机制执行，不新增serializer、文件搬运、MapStatus账本或Attempt权威。

public_schema/ExprId/ResultContract与Task storage Schema分别保留，重复公开列名/ordinal合法；caller可提供已有PG storage Schema，强制宽度/类型一致、nullable不得收窄及原storage验证。未提供时保留内部唯一slot名；不改变wire协议。caller继续拥有并附原ExecutionLifecycle/read pin，本adapter不刷新snapshot或新建pin。

实际plan_task_spec→execute_task→manifest验证行组切片/重复文件/NULL、纯Scan、fixed typed empty、重放、配置scope与Spec/schema负例。六项未受夹具修订影响，复用证据。该测试仍使用明确Session/catalog/Context夹具，不代表PG/网络调度/AQE已闭合。

**Single/Gather增量验证状态：** 11项集中检查中对应10项通过，含新真实双Worker Gather执行/重放、原窄EP、Analyzer/Optimizer、Session/QueryExecution、Scan与模块边界；旧V2Scan缺backend错误文字断言修正后单项补验通过。58fba90f固定快照独立静态审查未发现可操作问题；多Gather链仅静态核查。此前限定PG报告只证明窄读，共享本地Parquet/5s RPC与默认500ms限制不变；该历史快照尚未启用Shuffle host，当前声明host见下。该报告没有证明Hash；后继Hash增量见下。其它partition families、真实宽域PG、故障恢复、AQE、完整Session及source-free零分区域仍未闭合。

**普通Hash接缝与验证状态：** 固定Spark4.0.1 `basicLogicalOperators.scala:1829–1900`保留原Hash/Single/Range分派，`partitioning.scala:271–324`要求同值键共分区与合法分区ID；原OptimizeRepartition只在默认位置处理foldable且未指定count，当前限定键域不伪造此分支。Spark数值Hash由native同一 `v2.0.0 / duckdb_hash / unsigned_hash_modulo` family适配，类型/比较事实由原生规划层[NativeHashContract](../../modules/query/native_fragment/include/lemo/native_planning/hash_contract.hpp)封存，复用原comparison实现，family构造/比较不下沉到Task适配层；CLI仅在组装EP时导出只读physical descriptor。当前封闭native source不提供外部Hash属性，所有可达Hash绑定须统一native family；后继混family、源分区复用须将身份纳入EnsureRequirements之前的兼容证明，不能仅在writer附字符串。仅实际Hash键的ExprId装入同源比较metadata，非键维持原事实，避免为Hash扩展错误拒绝非键HUGEINT等已有输出。

Hash的11项集中检查对应9项通过；模块封装与优化前Alias身份夹具修订后四项补验通过。原RemoveRedundantAliases按固定源合法改写父引用，测试不再错误固定中间ExprId，实际键语义、重复、nullable及网络rowbag断言保留。实证为双Worker、3map→16reducer及重放；a5ca095d固定快照独立静态审查未发现可操作问题；未重跑测试，全部准入标量类型、多Hash边界组合与恢复未据此验证。生产声明host后继启用见下，已有PG实证仍限窄读；复杂Hash表达式、未资格类型/annotation/collation、源partition reuse、其它families/AQE仍明确留待后续。

### 真实 Inner ShuffledHashJoin 与多输入 Task

`NativeJoinRDD`承接原固定Spark4.0.1 `ShuffledHashJoinExec.scala:124–137`的zipPartitions：两个实际Hash ShuffledRDD、双OneToOne依赖、同reducer数量与对应分片对象；nativeTask编译器拥有整个Join计算，不安装C++逐行join或另一调度器。多输入的[Task边界及owner证明](rdd-core.md#native-inner-shuffled-join-rdd)归RDD owner。Source/Shuffle的原单输入入口保留；Join的单数source/boundary getter明确拒绝。

`lower_native_rdd_execution`以实际RDD对象memo/gray遍历DAG；Join直接消费左右reader的map父region，生成实际HashPartitionedJoinSpec、双CoPartitioned端口、有序两侧键引用及同nativeHashContract。每个Join reducer的两个compact输入各覆盖实际完整map域与同一bucket，不先把两reader各物化为Stage。Join之上Project/Filter另描述实际LocalRegionSpec，只以实际Join输出为metadata cutoff；原selector/compiler/expander组合为同Task/同Stage，factory不会把Join重编进上层Local。当前同map computation的不同Shuffle声明冲突明确拒绝，不按相同schema偷偷复用或重复求值。

限定Optimizer前后proof现允许普通Inner Join，要求两侧output identity不重叠；Analyzer仍沿已支持的真实Join绑定角色。原JoinSelection保留策略与无hint顺序，但default literal仅NULL-safe extractor实际消费时读取、orderable仅实际SortMerge候选读取、hint诊断仅在实际诊断时读取。Session只装实际强持Connection的native hash资格，复用native类型事实、真实比较绑定与零行grouping Hash检查；不填缺失角色的假callback。显式永久SHUFFLE_HASH Hint由原策略选中SHJ；这不证明无hint PG会自动选SHJ。BHJ、SMJ RDD、NULL-safe默认值与其它Join种类仍有必要后继；Sort RDD已由下节承接。

生产cluster在显式Spark规划模式的应用Context启用已有声明host：push=false、NoExternalDriverRegistration、可选cleaner为空；原Worker仍唯一拥有实际Shuffle IO/输出状态。13项集中检查对应11项通过；新Optimizer夹具消除SubqueryAlias限定名预期修正后在两项补验通过该项，网络继续暴露真实绑定资格过严。诊断与固定BindReferences/Filter源确认键引用可保守nullable而实际IsNotNull输入已非NULL，限定名也可来自已消除alias；规范该两项引用事实、保actual input封存后，受影响四项全部通过。真实网络为3Stage、3+2 maps与4个双输入Join reducers，共9 selected；上方投影与bare Join分别执行，独立DuckDB rowbag核NULL键/NULL值/重复文件与乘法袋次数，EP重放后相同。生产PG read补验通过，实际四读/三Task/原0A000与继续读断言保留；不登记无hint PG Join或整个Join族闭合。09daa24f固定快照独立静态审查未发现可操作问题；未自行运行测试，不扩大到其它Join域。

<a id="native-left-outer-shuffled-join"></a>
### LeftOuter ShuffledHashJoin 的真实 RDD/EP 交接

本批范围：在既有 Inner SHJ 接缝上接通普通 LeftOuter，保留固定来源、直接标量等值键、完整 Hash tuple、残余 ON 条件及上方 Project/Filter；不扩大到 Right/Full/Semi/Anti、NULL-safe、skew、SMJ 或 Broadcast。PG frontend 和 DuckDB 内核没有修改；默认无 hint PG Join 选型、其它输入父族与取消/恢复专项仍为后续范围，不把本批指定算法的执行证明写成所有 LEFT JOIN SQL 已接纳。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 `ShuffledHashJoinExec.scala:49–59,93–126`、`ShuffledJoin.scala:33–66`、`HashJoin.scala:175–220`、`SparkStrategies.scala:198–303` 及 `OuterJoinSuite.scala:34–60,101–110,162–179,228–236,308–325`。沿用实际 JoinSelection、两侧 ClusteredDistribution、对应 reducer 的 zip 依赖；LeftOuter 输出只保留左侧 partitioning，右侧属性保原 ExprId 并 nullable 扩展。build 侧选择仍是 Spark 规划事实，DuckDB 局部算法由原生引擎决定，不宣称固定 JVM 的 HashJoin 内核。Spark Task 完成监听器关闭 HashedRelation 的机制适配为原有 DuckDB Task/流/RAII 生命周期，不增加状态权威；未运行 JVM suite。

DuckDB 固定 v2.0.0 源归档实读 `modules/query/execution/src/operator/join/physical_hash_join.cpp` 的 HashJoin 状态/生命周期和 `modules/query/execution/src/join_hashtable.cpp::ScanStructure::Next/NextLeftJoin`：完整条件匹配、重复结果和未匹配右侧补 NULL 继续由原生 Join 完成，不在 C++ adapter 中实现逐行匹配。

`catalyst_optimizer_read` 增加 LeftOuter 已绑定逻辑域，`QueryExecution` 的 native-ready 同步接纳普通双输入 LeftOuter SHJ，保留非 skew 与递归子节点资格校验；`NativeJoinPlanningRDD` 和输入边界遍历保留普通双 Hash/同 family/同键序/同 reducer 的校验。`lower_native_rdd_execution` 从实际 SHJ 类型生成原有 `JoinSpec::Left`，复用既有 HashJoin codec、双 CoPartitioned 输入和同 Task 融合；没有新增 Stage、公共协议、数据 codec 或全局 Join 选型规则。既有输出映射在右列 nullable 改变时分配新物理 ValueId，不把可空结果复用成非空输入事实；左侧值身份及公开 ExprId 沿原合同保留。

构建前置修正仅恢复名称迁移后的既有声明一致性：gRPC 配方使用实际的 `LEMO_GRPC_INSTALL/SOURCE`，PG 构建兼容目标/文件名恢复为独立的 `lemo_pg` / `lemo_pg.so`；物理节点目录宏与消费者对齐为 `LEMO_PHYSICAL_NODE`，33 个编号/spec/元数保持；ResultCursor/Worker client 的消息前置声明指向实际 `lemo::wire`，保留 `lemo::wire` 别名和原 Protobuf 包/字段。

完整 C++/PG 产品构建仍有已记录的阻塞：`modules/frontend/postgres/src/pg/resident.c:317–324` 的 legacy 包装入口重复定义。Join 中间层与 PG 产品构建分别验证；此处保留原 PG 源码及该缺口，不宣称完整产品制品已准备完成，无 hint PG Join 验收仍待完成。

验证计划及断言依据：独立 SQL `LEFT JOIN ... ON ...` 行袋为结果依据，覆盖 NULL 键/值、重复文件与匹配、复合键、残余 ON 全失败、上方 IS NULL、左右/双侧 typed-empty 来源、非空右输入的 NULL 扩展、两种 build side 和 EP 重放。RDD UT 核双实际依赖/分区域；FullOuter 后续接入见下节；Optimizer UT 核输出身份/nullable。新增 `native_left_outer_join_rdd_execution` 复用原双 Worker 夹具，保原资源预算/180秒超时。原 Inner-only native-ready 门禁已与 LeftOuter 后端资格对齐。复现入口为 `native_left_outer_join_rdd_execution`、原 Inner SHJ 网络回归和 `spark_query_execution`；远端提交 `894c4f585` 记录的限定中间层验证为 11 场景、12 次执行、101 个 selected Attempt，含 EP 重放及逐次独立 SQL 行袋对照，网络键和值为 BIGINT，不外推到全部准入类型。这是该提交的局部验证基线，本文没有重新运行这些场景。**完整 C++/PG 产品构建、无 hint PG Join、其它 Join 族及取消/恢复专项不在该结论内。**

<a id="native-semi-anti-shuffled-join"></a>
<a id="rightouter-shuffledhashjoinbuildleft"></a>
直接 UUID、TIMESTAMPTZ 列的普通等值连接支持按键 ShuffledHashJoin。沿固定 Spark 4.0.1 的 [ShuffledJoin 分布要求](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala#L33) 对齐两侧输入域，任务复用 DuckDB 原生比较和 Hash。TIMESTAMPTZ 使用原始时刻作为连接键，覆盖原值分区与按天分区互连。受管 Iceberg 专项在三桶配置核对双侧 Hash Exchange、重复键行袋、完整 UUID 和普通等值的 NULL 行为。计算型键及 NULL 安全等值的资格单独处理。

### RightOuter ShuffledHashJoin：BuildLeft / BuildRight

普通 RightOuter 的源码接缝支持两种 build side，限定非 skew、两侧真实 Hash Shuffle、完整同序直接属性键及既有 Project/Filter 域。Optimizer 前后资格、QueryExecution native-ready、RDD 双父证明及 EP 校验同步接通；EP 从实际 RightOuter 生成既有 `JoinSpec::Right`，DuckDB 原生 RIGHT comparison Join 消费完整 ON 条件。保右侧原属性/partitioning，左侧保 ExprId 并 nullable 扩展；残余 ON 全失败、UNKNOWN、NULL 键或空左输入均由原生外连接语义补左 NULL。匹配重复和右侧重复按行袋保留。BuildRight 的输出排序为空。NULL-safe 与 skew 仍在此能力范围之外。FullOuter 接入见下节，RightOuter Broadcast 接入见前述广播合同；不承诺默认无 hint PG 选型。

实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) `outputOrdering/buildHashedRelation/doExecute`、[HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala) 的右侧输出/分区/排序、`outerJoin`，以及 [OuterJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 BuildLeft RightOuter、重复、残余 ON 和空输入断言。采用两侧 clustered Shuffle、同 reducer 配对、完整 ON 匹配与保留侧语义；本地算法、哈希表、内存和 spill 仍由 DuckDB 决定，不迁移 JVM 行循环或 HashedRelation 资源管理。原 Task/Shuffle 的失败、取消、选中输出与回收权威不变；无新增 Stage、公共协议或行 codec，PG 源码和 DuckDB 内核不改。

配套断言：`native_join_rdd` 核双依赖、输出身份/nullable 及 BuildRight 的完整 Hash 输入与输出属性；`native_optimizer_read` 核优化前后输出；新增 `native_right_outer_join_rdd_execution`（`--right-join`）复用双 Worker/4 reducer 夹具和原资源预算/180 秒超时，以独立 `RIGHT JOIN` SQL 双向 EXCEPT ALL 对照 NULL、重复、复合键、残余 ON、上方左值 IS NULL、左右/双侧 typed-empty、非空左输入 NULL 扩展及 EP 重放。BuildRight 源码场景另覆盖残余 ON 与空左输入。**本增量未编译、未运行测试，以上为源码实现和待执行断言。**

<a id="fullouter-shuffledhashjoinbuildright"></a>
### FullOuter ShuffledHashJoin：BuildRight / BuildLeft

普通 FullOuter 源码接缝支持 BuildRight / BuildLeft，限定非 skew、两侧真实 Hash Shuffle、完整同序直接属性键及既有 Project/Filter 域。Optimizer 前后资格、QueryExecution native-ready、RDD 双父/Hash family/reducer 配对复验和 EP `JoinSpec::Full` 同步接通；Task 沿现有 `compile_native_shuffled_join` 的 DuckDB OUTER lowering 消费完整 ON。TRUE 匹配按行袋输出，只按完整 ON 认定匹配；FALSE/UNKNOWN、NULL 键或空输入不丢弃任一侧未匹配行，每条未匹配行补另一侧 NULL。两侧输出均 nullable 扩展且保 ExprId/类型/次序；输出是原 reducer 数量的 **UnknownPartitioning**，排序为空，不能宣称继承任一侧 Hash 保证。FullOuter SMJ/Broadcast、NULL-safe、skew 与额外输入父族仍未接入。

实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) 的 FullOuter `doExecute`、`allowsNullKey`、空 outputOrdering、`buildSideOrFullOuterJoin` 及 unique/nonunique 路径：NULL key 不匹配，完整 ON 为 TRUE 才标记，之后仍输出所有未匹配 build 行；[ShuffledJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala) 的双 ClusteredDistribution、双侧 nullable 及 UnknownPartitioning；[OuterJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 FullOuter、完整残余 ON、重复、空输入和 unique-key 期望。采用相同 reducer 配对、完整匹配和未匹配保留语义；本地匹配状态、算法、内存和 spill 仍归 DuckDB，不移植 JVM bitset/集合/行循环或 TaskMetrics。任务失败、取消、选中输出和回收保持原 Task/Shuffle/OutputTracker 权威；无新增 Stage、协议或行 codec，PG 和 DuckDB 内核不改。

新增 `native_full_outer_join_rdd_execution`（`--full-join`）复用资源4/180秒双 Worker 夹具，同一12场景分别使用 BuildRight 和 BuildLeft（共24场景，各自基础重放），按独立 FULL OUTER JOIN SQL 双向 EXCEPT ALL 核 NULL/重复、复合键、残余 ON、所有候选 ON 失败、左右 IS NULL、空左/右/双侧、分别非空左/右来源的 NULL 扩展；同时核真实双 map 域、4 reducer、3Stage及输出元数据。`native_join_rdd` 核双实际依赖、原 HashJoin codec、两侧身份/nullable、UnknownPartitioning/空排序、BuildLeft 的逻辑父顺序及双侧输出身份；`native_optimizer_read` 核优化前后输出。**源码已接入，以上用例未执行；按用户要求未编译、未运行测试或文档检查。** 不声明运行正确性、恢复/取消专项或无 hint PG 默认选型已验收。

BuildLeft 增量复用同一固定 Spark `ShuffledHashJoinExec.scala::doExecute/buildSideOrFullOuterJoin` 的角色映射：stream 为右、build 为左，先 `right.execute` 再 `left.execute`，逻辑左右端口和输出顺序保持。源码已有此求值分支，本次仅同步 QE、RDD 边界/prepare、EP 校验的 FullOuter 准入，不改 `do_execute` 或 DuckDB 计算。FullOuter 的两侧未匹配行由每个已配对 reducer 内的原生 OUTER Join 处理，不增加全局匹配状态、Stage、wire 或数据编码。现有 BuildRight 断言保留，同一行袋场景复制为 BuildLeft 并验证实际选型/BuildLeft、输出属性及 EP 重放；未运行编译、测试、恢复/取消专项或上游 suite。

### LeftSemi / LeftAnti ShuffledHashJoin 的真实 RDD/EP 交接

普通 LeftSemi / LeftAnti 沿既有双 Hash Shuffle、完整 reducer zip 域和同 Task 融合，仅准入 BuildRight。Optimizer 已绑定逻辑域、QueryExecution native-ready、RDD 及 EP 验证同时扩展；EP 从实际 SHJ 类型生成既有 `JoinSpec::LeftSemi/LeftAnti`。两侧键序、Hash family、物理 child 与真实 dependency 的原校验保留，不新增协议、Stage、数据 codec 或调度权威。仅输出左侧原属性，保 ExprId、类型、nullable 和左侧 partitioning；右侧匹配重复不放大结果，左侧重复仍按行袋保留。

源码依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala) `output/outputPartitioning/semiJoin/antiJoin`、[ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) 的双分片执行及去重资格，以及 [ExistenceJoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/ExistenceJoinSuite.scala) 的 BuildRight、NULL、重复键和复合 ON 场景。采用存在/不存在完整 ON 匹配的语义；不把仅等值键命中当最终匹配，不在中间层提前丢弃右侧重复候选。任务内复用已有 `compile_native_shuffled_join` 的 DuckDB SEMI/ANTI 与残余 ON 编译；DuckDB 2.0.0 `join_hashtable.cpp::NextSemiJoin/NextAntiJoin/NextSemiOrAntiJoin` 按 found_match 选择 probe 输出，C++ 不另实现逐行匹配循环。内存、spill、局部算法和资源退出沿现有 DuckDB/Worker 所有者，恢复与取消仍由既有状态转换处理。

验证选择：`native_join_rdd` 核双依赖、仅左输出和 BuildLeft 拒绝；`native_optimizer_read` 核优化前后身份/类型/nullable；新增 `native_left_semi_join_rdd_execution` / `native_left_anti_join_rdd_execution` 复用原双 Worker 夹具与资源/180秒超时，覆盖 NULL、重复文件/键、空左/右/双侧、复合键、残余 ON 全失败、左侧 Project/Filter、非空来源及 EP 重放。独立 DuckDB SQL SEMI/ANTI JOIN 的双向 EXCEPT ALL 核对完整行袋；同时回归原 Inner/LeftOuter 与 QueryExecution 接缝。实现已接入；独立固定快照静态审查未发现可操作问题。构建预检因旧 Boost 来源回执拒绝，正式准备更新依赖后首轮构建触及准备时限；续建按用户要求中止，仅停止本 runner 进程组。**上述场景尚无编译或运行证据。**

范围仍限已资格直接标量等值 Hash 键；`NOT IN` 的 null-aware anti join、ExistenceJoin、BuildLeft Semi/Anti、NULL-safe、BHJ/SMJ RDD、skew、无 hint PG Join 和故障恢复专项不在本批内。PG 源码及 DuckDB 内核不修改，前述完整产品 PG 构建缺口不据专项测试消除。

### 真实 Sort 窄依赖与已选 OrderSpec

[Sort RDD](rdd-core.md#native-sort-rdd)复用实际NativeNarrowRDD/OneToOne及原分片域，不继承RDD partitioner；物理Sort.output_partitioning继续由原SortExec声明。入口LP proof仅接已绑定的普通AttributeReference SortOrder，保方向/NULL顺序与真实backend重证；CollationTypeCasts对已资格SortOrder走固定Spark `CollationTypeCoercion.scala`的`case other => other`，不制造缺失ordering能力。原CheckAnalysis的排序类型角色装实际强Connection owner，调用PushCollation/零行CreateSortKey，不以恒true填服务。

backend Sort在独立metadata session绑定immutable certificate，保原prepared计划/表达式身份；Task实际compile session再验证。这样原EnsureRequirements生成的未绑定SortOrder也能在物理Sort接缝承接，无须重写prepared树。证书仅承接已资格direct scalar slot；即使VARCHAR prepared type相同，实际PushCollation若插入函数也明确拒绝，不能凭类型相同假定binary排序语义。

DAG region在实际Sort RDD停下，选择真实SortNode/OrderSpec，输入为实际parent computation的Narrow边；上方Project/Filter选择实际LocalRegionSpec并以Sort输出cutoff编译。原assembler融合为同Task/同Stage，不把Sort伪装为Project，不添普通算子物化。局部Sort复用已有local-pipeline codec 39/40（RowLocal）；compile_fragment按实际Sort.scope=PartitionLocal核对该codec资格，Global Sort仍保持Single。只支持实际SinglePartition且真实RDD分区数1的全局特例；多分区Global/Range仍拒绝，不偷偷插Gather替代所选分布。

当前Sort源已接原default Analyzer/Optimizer/QE、真实RDD和EP；最终四项全部通过，覆盖Sort RDD、双Worker局部/Single全局排序及native物理合同。全局场景核对独立DuckDB完整行序（含NULL/并列键）、bare Sort及EP重放，实际2Stage/4Task；局部网络场景核对袋结果和1Stage/3Task，逐分片顺序由RDD单测核对，不宣称跨分片整体有序。复用14项选择中的12项、collation补验及Analyzer补验，不把早期通过项称作最终制品全量重跑。旧SDK取值夹具、collation/CheckAnalysis缺角色、临时容器元素悬垂和局部/全局codec交接的失败证据保留；未跳过正式validation。6a212eb9固定快照独立审查发现公共region入口遗漏Sort强制typed-Spec校验；已补与旧四类一致的factory前拒绝，并在原missing/wrong Spec反例中加入Sort，原生region审计补验通过，6199d7ef修订快照独立复审确认该finding关闭、未发现新增问题（未自行运行测试）。Range/SMJ、故障取消及PG ORDER BY未闭合。

### 普通两阶段聚合的 RDD/EP 交接

[聚合RDD及phase证明](rdd-core.md#native-aggregate-rdd)承接真实HashAggregateExec；限定LP proof允许Aggregate内实际已绑定NativeAggregateFunction/AggregateExpression，使用低层Definition owner核真实语义身份，标量子表达式仍逐一绑定/核作用域。聚合表达式不能从普通Project/Filter入口直接放行。原CollationTypeCoercion.scala:41–95的`case other`承接已资格function/aggregate wrapper；未以全规则identity代替。Session给原Aggregation装实际强Connection的Hash资格factory，group normalization仅在真实native grouping/hash证明为unchanged scalar slot时返回原键；保原七策略、原AggUtils与默认规则/准备链，无阶段覆盖。

`lower_native_rdd_execution`按已选实际Partial/Exchange/Final生成原PartialAggregateNode/FinalAggregateNode及AggregateStateSignature；State列保AggregateState角色、actual buffer occurrence、owner完整function identity/native参数/codec及carrier。Partial与实际Source/Local融合原map Stage；Final直接读真实ShuffledRDD的Partial map父region，覆盖完整map域及同一bucket，grouped为CoPartitioned、global为Complete，不先物化reader Stage。上方Project/Filter按实际Aggregate输出cutoff融合。没有调用旧physical_aggregate的拆分策略重选phase。显式Source输出角色归RDD owner，保物理来源与计算输出两套不同schema。

首EP域为global/单group普通Partial/Final；后续[Expand 普通 COUNT 接缝](#native-expand-count)已有复合键 Partial/Hash/Final 与旧 codec 资格接线，未运行验证，非 Expand 普通 COUNT 复合键的新增源码见[绑定后聚合作用域](catalyst-catalog.md#bound-count-input-output-scope)，无函数分组的新接线见[本节后继](#native-key-only-distinct)，均不复用上述运行证据；公开HUGEINT等需要private carrier恢复的结果在最终输出资格处拒绝，不能把UUID交用户或偷偷cast SUM。最终聚合两项通过：global/单group、空/非空及projection/bare共8种组合另加同EP重放，COUNT(v)/COUNTSTAR独立DuckDB行袋相符；global固定2Stage/3map+1reducer，grouped固定2Stage/3map+4reducers（含空桶），共48 selected Tasks，编译session/runtime已释放；HUGEINT SUM必须命中实际public-result资格拒绝，不用泛化Unsupported吞掉其它失败。原container format26的flag不是输出state能力，验证须按native_output_fragment的权威output port取真实输出；legacy format3隐含state能力，后继codec用explicit flag。复用首轮十项中的八项及QueryExecution补验；Source输出角色的三项通过，最终聚合两项覆盖后续Partial编码修订，未把所有历史通过项称最终全量重跑。旧source-free错误文字及container/format3 flag夹具按原协议修正；flag诊断、真实Source输出schema交接及Hash lineage错误保留报告。普通本地Partial并未继承桶布局，已移除误用的aggregate_lineage/format56承诺，保持原PartialAggregate capability；真实后续Hash writer按所选键重新分桶，不放松typed validation。b7babb54固定快照独立静态审查未发现可操作问题（未自行运行测试）。PG Aggregate、复合Final、其它phase、SortAggregate、source-free与取消/恢复未验，不升级整个Aggregate/Session模块。

PG 主规划路径的普通 UUID、TIMESTAMPTZ 列分组聚合沿用 Spark `AggUtils` 的 Partial/Final 分布要求。查询规划与 RDD 分别核对直接输入列身份，Exchange 携带完整 UUID 或原始时间戳时刻，并使用 DuckDB 原生向量 Hash 路由。`pg_iceberg_partition_key_operations` 在受管 Iceberg 表验证跨文件重复 UUID、不同高低位、NULL 分组、实际输出 UUID 和三桶 Exchange。TIMESTAMPTZ 在原值和按天分区上都使用原列时刻分组，并验证不同偏移表示的同一时刻跨文件合并。两类键的 `DISTINCT` 仍由各自的资格校验决定。

<a id="native-key-only-distinct"></a>
### DISTINCT 的无状态分组降低与原生交接（源码已接，未运行）

PG 绑定后的非空普通 GROUP BY（不含聚合函数）现也经[终端输出作用域包](planning-kernel.md#bound-terminal-output-scope)适配到同一 grouping-only 链；没有新聚合阶段或运行验收。

绑定后 Distinct（包括 PG UnionDistinct→Distinct(Union)）不再在两个 native read checker 中一概拒绝。Analyzer 及 Optimizer Before 只承认实际、非空、无 alias/annotation 的 INTEGER/BIGINT 输出属性元组，递归检查真实 child；Optimizer After 仍明确拒绝残留 Distinct。降低只由原默认 Replace Operators 中 **不可排除的 ReplaceDistinctWithAggregate** 执行：Distinct(child)→Aggregate(child.output,child.output,child)。未把该必要规则改成可选优化，也未提前在 adapter 运行一套不同的替代规则。

[native_distinct_key_attributes/native_key_only_aggregate_input](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)分别认证键元组和 grouping-only 输出域。后者要求完整 grouping 是实际整数属性，结果不含 AggregateExpression、保持确定性且引用只来自这些键；允许重排、重复、别名、常量和已资格的结果表达式，也允许输出裁空，但不把未公开的 grouping 键删掉。原 ExprId/type/nullable 检查及每个实际 scalar 的编译/资格检查仍执行；通过这个形状 helper 不是任意函数或 native 类型的许可。两个 read checker 的“必须非空函数阶段”改为真实函数或真实 key-only 域，原 Expand/多 DISTINCT 资格照旧。

原 SparkStrategies.Aggregation→AggUtils.plan_aggregate_without_distinct 继续生成局部和全局请求，aggregate expression/buffer/state 都可为空。NativeReadPlannerBackend 使用原 HashAggregateExec、完整 required distribution 和原 native hash 资格，不注入假 COUNT。局部阶段必须发布完整 grouping tuple；全局阶段若原 result_expressions 是键的子集、别名、重排或空列表，内部 HashAggregate 仍发布全部键，再以普通 ProjectExec 返回原公开结果。这样 ColumnPruning 只裁结果，不能改变去重域；Project(empty) 继续走原零业务列行袋适配，而非把每组变成一次新全局聚合或丢掉行数。公开表达式若逃逸键域仍拒绝。

NativeAggregatePhaseBinding 沿原 LocalKeys→完整 Hash Shuffle 或实际 Single→GlobalKeys 交接，保持同 query/parent、完整 key 顺序、实际 local producer、Shuffle handle/dependency/hash binding、partition 域与 buffer-offset 检查。旧的“键宽>=3即必须来自多 DISTINCT Expand”改为仅在**真实 Expand lineage**存在时执行其专用认证；普通三列及更宽整数 tuple 不冒充 Expand。无新的角色枚举、wire、Stage、物化或 Attempt 权威；空 states 与原 key-only 编译路径相同，DuckDB 仍拥有局部分组计算/资源。计数 DISTINCT 的实际 Expand producer、gid 元组和后继状态验证没有撤销。

**仍未资格：** 初始零键 Distinct、非整数/带 annotation 或 alias 的键、computed grouping、无新 Shuffle 的普通 Hash local/global 复用，以及 ALL 集合→Generate 等完整后继能力。非 ALL 整数 INTERSECT/EXCEPT 的 NULL-safe Join 接缝见[后继源码](#native-null-safe-set-keys)，尚未运行验收。Sort key-only 的后继源码及未验证范围见[排序阶段](#native-key-only-sort-aggregate)。默认 native preparation 的可选 Hash→Sort 替换仍为关闭，没有靠修改开关获得路径。可用域的完整 Hash writer/reader 或实际 Single 是本包原 backend 前置，不宣称所有合法 Spark 物理替代都已覆盖。不同输入组合、优化开关、空/NULL/重复域和取消恢复仍需真实运行验收。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 Optimizer.scala 的 ReplaceDistinctWithAggregate、既有 C++ protected rule 列表/Replace Operators/AggUtils；固定 ReplaceOperatorSuite 的 Distinct→Aggregate 片段和 ColumnPruningSuite 的 Distinct/集合与被裁 Aggregate 输出片段只作源码依据。当前 native read checks、Session factory、NativeAggregatePhaseBinding/global_distinct_keys_producer、native group-only compiler、Project(empty) 行域和既有多 DISTINCT 夹具中 LocalKeys/GlobalKeys/空状态断言也已核读。**未编译、运行测试、新增/修改测试或独立 review；历史 COUNT DISTINCT、聚合或单块 PG 报告不认证本次 DISTINCT/UNION DISTINCT 新路径。**

<a id="native-null-safe-set-keys"></a>
### DISTINCT 集合降低与 NULL-safe Join 键槽

生产 Analyzer 对 `INTERSECT DISTINCT` 和 `EXCEPT DISTINCT` 按位置验证已经对齐的 DuckDB 类型及排序规则。绑定块先按实际分支选择共同类型，CheckAnalysis 保留列数、类型及现有分组键资格校验，Optimizer 的 Replace Operators 批次再按集合语义改写。当前原生类型校验准入还包括 UNION。EXCEPT ALL 和 INTERSECT ALL 保留原有拒绝。阶段划分参考 Spark 4.0.1 的 [WidenSetOperationTypes](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercionBase.scala#L130-L158) 和 [CheckAnalysis](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/CheckAnalysis.scala#L887-L896)。

PG 已绑定的位置集合输入仍由 [LP 适配器](planning-kernel.md#bound-query-block-ingress)提供。两个 native read check 对非 ALL Intersect/Except 先递归核验分支，再核相同宽度/原生类型、独立字段身份及现有非空原生标量键元组资格；Optimizer After 拒绝残留集合节点。实际降低仍是原不可排除 Replace Operators 批次的 ReplaceIntersectWithSemiJoin / ReplaceExceptWithFilter / ReplaceExceptWithAntiJoin，最终 DISTINCT 复用[无函数分组链](#native-key-only-distinct)，没有新增集合计算内核。ALL 的 SUM/计数/复制行执行域不在本包，继续明确拒绝。

NativeReadPlannerBackend 与 AQE 的统计/重规划共用 `native_null_safe_join_default_literal`，为经资格核验的原生标量键提供同类型、非 NULL 的默认值，例如整数 0、VARCHAR 或 BLOB 的空值。原 ExtractEquiJoinKeys 仍生成每列有序的 Coalesce(key,默认值)、IsNull(key) 两分量；NULL 与等于默认值的真实键由第二分量区分，不把原始 nullable key 冒充这对键。Planner 的 native Hash 资格承接这两种已解析、确定性的实际属性组件，复核原生表达式编译、相等与 grouping/raw scalar 路由事实；普通 Aggregate normalize_key 仍限直接属性。SMJ orderability 也经同一传输资格及原 native order binder/compiler 核验，保留源 JoinSelection 的 BHJ/SHJ/SMJ 选择，不为集合另指定算法或伪造统计。

[现有必需键准备](../../modules/query/execution/src/native_preparations.cpp)在 EnsureRequirements 之前，为选中的 SHJ/BHJ/SMJ 两侧追加真实 ProjectExec/Alias 槽；原键对顺序、build side、residual、分布配置均保留。Join 消费真实槽位，后置 Project 恢复原公开字段/ExprId/顺序/NULL 性，内部键不会成为 DISTINCT 的公开分组域。传输 Schema 仍由原 NativeRDDOutputLayout 生成按位置唯一槽名；原 NativeHashShuffleBinding、Broadcast key ordinals 与完整有序元组验证不放宽。Project 后再要求的 Exchange/local Sort 仍由原 EnsureRequirements 插入，Slot 计算归 DuckDB，不新增 Stage、Task/wire 编码、路由函数或状态权威。 QueryExecution 的 RDD 前置结构检查同时承接真实 key-only Hash/Sort 聚合，不再用“函数非空”挡住集合去重；仍要求非空分组、空聚合输出属性及实际 requirements，LocalKeys/GlobalKeys/Complete 的生产者、offset、顺序/输入域继续由原 NativeAggregatePhaseBinding 认证。

该原生适配统一为幂等的 `prepare_native_expression_keys`，复用原排序键准备；QueryExecution 的原准备折叠以及 AQE 的首次计划、重新规划均在各自 requirements 前调用。已有纯属性键不重复投影；其它计算表达式仍归各自 provider/准入，不由本适配器通用求值。隐藏槽只属于物理准备，子 Project、内 Join/Sort 及外输出 Project 保留各自原 LP 回链，不制造原逻辑树中不存在的节点。AQE 替换 Stage 时对齐原逻辑输出的真实物理投影见[Stage 输出 owner](spark-aqe.md#adaptive-native-stage-output)。既有 LogicalQueryStage 的 owning scope 检查保持，物化/修订/失败/取消状态机不变。

**源码依据与差异：** 实际核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 Optimizer.scala 两条 semi/anti 集合降低、patterns.scala::ExtractEquiJoinKeys 的双键/反向分支、HashJoin.scala 的 build/streamed bound keys 与 UnsafeProjection，以及 SparkStrategies.scala 的 source 选型/排序资格。读取 ReplaceOperatorSuite 的整数双列集合替换断言、本项目 replace_operators/join_selection 测试源码及真实 RDD/Task ordinal/完整元组消费者；未运行这些测试。Spark 的 UnsafeProjection 计算适配为 DuckDB 原生 Project，既有 native Hash/Sort/广播及 key-only 分组能力的限制仍保留。

**原降低批次的验证边界：** 原批次未编译、测试或独立 review；未取得真实 PG、多 Worker、NULL/0、重复行、空分片、优化关闭、AQE 物化/重试/恢复的本包运行证据。任意计算键、NAAJ/skew 计算键、未支持的 Join 算法/输入域及 ALL 集合保持各自拒绝/待办；源码接线不等于整个集合或 AQE 已完成。

<a id="native-key-only-sort-aggregate"></a>
### 无状态 SortAggregate 的阶段与排序包装（源码已接，未运行）

本节接续 [DISTINCT grouping-only 链](#native-key-only-distinct)，不改变原 ReplaceHashWithSortAgg 默认开关。固定源既可将一个已满足输入排序的 HashAggregate 替为 SortAggregate，也可将有相同 logicalLink 的 Partial/Final 对合成 Complete；聚合函数列表为空时，源 forall(mode) 和 map(Complete) 都为空操作，不能从第一项或虚构函数取得阶段。

[NativeAggregatePhaseBinding](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)现在区分实际边界：无 required distribution 是 LocalKeys；有分布要求且输入确为 LocalKeys producer 时仍经原 global_distinct_keys_producer 认证 GlobalKeys；仅 Sort key-only 且没有该 producer 的合并形状，才按 Complete 处理，并必须通过原 actual input/schema/ValidateRequirements、输入排序与完整 Single/Hash 分布域检查。Complete 不伪造 LocalKeys、Partial 或 buffer/state；实际聚合函数/attributes/states 都为空。只有分区数等于1的 UnknownPartitioning 仍不能冒充 Single。

共享 ordering_only_input helper 从原普通 Final 的校验抽取，普通 Final 和 key-only producer 查找共用：只跨越实际 SortExec 的 NativeNarrowPlanningRDD，核同 context/services、完整 output/schema、partitioning、唯一精确 OneToOneDependency、父 core、每个分区对象/index/父映射。Project/Filter 是实际边界，不跳过；需要 local aggregate 的调用者仍必须找到它。此证明也在 GlobalKeys 重验时执行，不能仅靠 Sort 的名称或属性声明定位生产者。

SortAggregate 的单键限制只为**无聚合状态的非空键元组**扩展；原普通函数阶段仍保单键域，整数键/type/annotation、输入顺序及非零实际分区域资格继续核验。局部与全局完整 tuple、offset、真实 Hash writer/reader 或 Single、Expand/gid 及计数 DISTINCT 的专用认证继续保留。CLI lowering 仅为经过绑定的 Sort Complete 零函数/零attributes/零states 多键形状补准入，未放开一般复合 COUNT 或任意 Complete。没有新增角色枚举、协议、准备批次或运行时权威。

原 compile_native_aggregate_core 仍交 DuckDB 构建完整局部分组；原 compile_native_aggregate_output_sort 和 CLI core→PartitionLocal Sort 交接逐列安装实际输出顺序，因此有多个键时也保完整字典序及每列方向/NULL事实。内部核心/排序沿同一个 SortAggregate owner，不造中间 RDD 或强制额外 Stage；公开裁剪继续由原 Project（含零列行袋）完成。此处是既定 DuckDB Task 内实现适配，不声称照搬 JVM SortBasedAggregationIterator 的本地算法或性能。

仍未资格：普通无新 Shuffle 的 Hash LocalKeys/GlobalKeys 复用、零实际分区域、raw computed/更广类型键、普通多键带状态 SortAggregate及其它未接生产者组合。没有改变可选 Hash→Sort 的默认值，关闭时原 Hash 路径仍在；启用后的实际查询、空/NULL/重复、多键顺序、公开裁剪、失败/取消/恢复及 AQE 组合尚未运行验收。

实际读取固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ReplaceHashWithSortAgg.scala、SortAggregateExec.scala 和 ReplaceHashWithSortAggSuite.scala 全文；包括输入排序门禁、logicalLink、单/双替换、空输入按 grouping 区分及开启/关闭比较的源职责。原 C++ 替换规则、SortAggregate、phase binding/GlobalKeys/Final、CLI native aggregate、原分组核心/输出 Sort，以及 native_sort_aggregate_rdd_test 的排序证书/Complete/实际Single拒绝等相关片段只作源码依据。**本包未编译、运行/新增/修改测试或独立 review；不复用历史 Sort COUNT/多 DISTINCT 的报告宣称新 key-only 路径通过。**

<a id="sort-aggregate-native-handoff-proposal"></a>
### SortAggregate 的原生生产交接（Complete FILTER 修订待验证）

**状态：66/82修订已通过限定协议/RDD复验，网络继续暴露Complete融合的FILTER丢失；下述FILTER正确性适配已接源码与测试，尚未运行验证该修订制品。** 本节承接上述聚合交接及[真实 RDD phase 合同](rdd-core.md#native-aggregate-rdd)。`ReplaceHashWithSortAgg` 的准备输出经实际 SortAggregate typed backend、native-ready、phase binding 和 RDD→EP 双 computation 消费；源码接线不等于生产验收通过。

#### 已核读的固定机制

| 固定源码及实际读取位置 | 本适配保留的语义与差异 |
|---|---|
| Spark **4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e**，[SortAggregateExec.scala:50–85](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/SortAggregateExec.scala#L50)、[SortBasedAggregationIterator.scala:107–149](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/SortBasedAggregationIterator.scala#L107) | 输入 grouping 升序、默认 NULLS FIRST，逐原分区消费连续的相同 grouping key；NULL key 属于可分组值。保留输入分布/顺序要求及实际输出 ordering，不照搬 JVM 行执行器。grouping 非空的真实空分区输出零行，无 grouping 空输入输出初始化结果；后者及零 Task 不由本适配开放 |
| 同提交 [AggregationIterator.scala:162–201,234–286](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggregationIterator.scala#L162) | Partial/Complete 更新原行，PartialMerge/Final 合并 buffer；FILTER 只用于更新路径；Partial 输出 buffer，Final/Complete 求值后按 resultExpressions 输出。沿用 DuckDB 原生 state/export/combine/finalize，不引入 UnsafeRow buffer 或通用 serde |
| 同提交 [ReplaceHashWithSortAgg.scala:67–104](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ReplaceHashWithSortAgg.scala#L67)、[ReplaceHashWithSortAggSuite.scala:39–132](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ReplaceHashWithSortAggSuite.scala#L39) | 只在已满足排序时替换；相邻 Partial/Final 且 logicalLink.sameResult 时直接融合 Complete、消费原 child 原行。生产开关闭合必须覆盖单阶段替换及该 Complete 融合，关闭开关仍保留合法 Hash 计划 |
| DuckDB **v2.0.0**，[plan_aggregate.cpp:249–327](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_aggregate.cpp#L249)、[physical_hash_aggregate.hpp:110–111](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp#L110)、[physical_perfecthash_aggregate.hpp:46–47](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp#L46) | 原生 planner 按资格选择 Ungrouped/Partitioned/PerfectHash/Hash，Hash/PerfectHash 明确 NO_ORDER；函数自身 ORDER BY 的 sorted-aggregate binding 不等于 Spark 按 grouping 的流式算法。继续让 DuckDB 选择本地算法，显式恢复所声明的输出顺序，不承诺具有 Spark SortAggregate 的内存/性能特征 |

固定 Spark 源码与 SHA 清单。已读本地 `spark_task/aggregate.cpp:97–198`、`spark_task/region.cpp:131–160` 及 `modules/engine/duckdb/tests/spark_unary_test.cpp` 的 SortAggregate/Complete 和 enabled/disabled 场景；当前局部 compiler 已按真实 request 处理上述 phase，并补 LogicalOrder 恢复输出顺序。未运行上游或本地测试，未核全 DuckDB 聚合测试/溢写实现，不作性能或完整聚合内核迁移结论。

#### 实现域与接口影响

限定现有 native 资格的非流、非 DISTINCT、uniform、顺序无关的已绑定聚合函数及已支持单标量 grouping；保留原函数身份、FILTER、resultId、input buffer offset、输出 ExprId/ordinal。覆盖 **Partial、Final、Complete**：Partial 可独立替换；分布式 Final 保留实际 Partial→Hash/Single Shuffle、完整 map/bucket 域、相同 state 与 producer buffer occurrence；Complete 从实际融合后的原行 child 直接计算，单独验证其完整 Single/Clustered 域，不套用 Final 的“必须经 Partial Shuffle”前提。仍拒绝 PartialMerge、混合 mode、grouping-only、零 grouping 扩展、零 RDD partition/零 Task 及其终端发布/恢复；真实非零分区域内的空分区仍须遵守正常 grouping 语义，不制造行、文件或 selected attempt。

| 现有文件 / 接口 owner | 已接入、待验证的兼容扩展 |
|---|---|
| `execution/spark_plan_rdd_backend.hpp`、`execution/aggregate/sort_aggregate_exec.cpp`、`execution/query_execution.cpp` | 增加实际 SortAggregate 的 typed backend 消费入口及相同范围的 ready 校验，保真实对象类型；不转成伪 HashAggregate 绕过资格。该公共 backend 扩展已确认，默认未实现后端仍明确拒绝 |
| `spark_task/native_rdd.hpp/.cpp` / NativeAggregatePhaseBinding、NativeAggregateRDD | 将共同 request/state/布局证明与 Hash/Sort 实际类型证明区分；Sort 分支冻结原节点、实际 parent、输入 ordering 与输出 ordering，保 clone/revalidate 身份。Complete 新增原行证明；Final 的生产 state/Shuffle 约束不弱化。公开 validate/revalidate 保 Hash/Sort 两个 typed overload，私有 closed variant 保实际类型，未扩大为任意 SparkPlan 资格 |
| `integration/src/rdd_graph/computations.cpp` / 实际 RDD region selector 与 encoder | 为同一个真实 SortAggregate 产生聚合 core 及必要的输出 local Sort 两个 typed computation；内部 core 使用同一冻结 layout 的值描述，最终 RDD output 映射到 Sort endpoint，不伪造第二个 RDD owner，不以 alias/相同 carrier 推定 state 等价 |
| `spark_task/aggregate.cpp`、`spark_task/region.cpp` / 本地计算边界 | 复用现有 `compile_native_aggregate_phase` 直接生成已认证 core，输出 Sort 单独编码；不全局关闭现 region compiler 的排序恢复。两个专用编译入口绑定准确实际 aggregate/request 与 layout，没有一般性的“跳过 ordering 校验”开关 |

Complete 融合的关闭路径另有必要适配：固定源保留的相邻 Partial→Final 在关闭替换后没有中间 Shuffle；仅给 Complete 增加 backend 会令同一合法输入在开关关闭时拒绝。现以 `local_partial_producer()` 单独认证原 Single 窄域：真实 prepared Partial/Final 输入均为 Single、各自实际分区向量仅一个且指向同一 partition 对象/index 0，并逐一核相同 state、buffer occurrence、ExprId、offset 及 phase；不能仅以 partition_count==1 推定 Single，不制造 Shuffle/partitioner。该路径与原分布式 Final 分开，仍由同 Task region 融合，取消/恢复权威不变。此外，相同输入在关闭替换后仍可能是 HashFinal→实际 local Sort→Shuffle；Hash/Sort 两个 typed 分支均按 exact SortExec、相同列/布局/分布和同一 OneToOne partition 序列认证该 ordering-only 链，保留 Sort 的实际计算及原 producer/state/domain 校验，不泛化为任意 Narrow 节点。

<a id="complete-fusion-filter-adaptation"></a>
#### Complete 融合的 FILTER 正确性适配

不能据此认定剩余矩阵通过。实际输入 `[a,b,a]` 对原独立SQL `count(value) FILTER(WHERE key IS NULL),count(*) GROUP BY key` 应为 `(NULL,3,5),(1,0,4),(2,0,3)`，保留的最终Parquet却为 `(NULL,3,5),(1,4,4),(2,0,3)`。

已核固定Spark `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AggUtils.scala:35–43` 按merge语义删除Final FILTER，`ReplaceHashWithSortAgg.scala:76–78` 又直接把Final expressions改Complete并删Partial，未从Partial取回原更新FILTER；`AggregationIterator.scala:179–186` 则规定Partial/Complete按原行应用FILTER，Final不应用。PhysicalAggregation、Aggregation strategy与literal filter清理未排除本例的非literal `IsNull(key)`。这是固定源码的静态差异证据，**未运行JVM，未宣称已复现上游运行缺陷**。

本项目作明确正确性适配：只有actual Partial/Final的aggregate expression等长、按完整resultId唯一一一对应、函数身份与DISTINCT相同时，才用Final函数/resultId和Partial FILTER构造Complete，保Final aggregateAttributes、resultExpressions及公开输出身份。缺失、多余、歧义或任何不匹配均保原P/F边界，不能按位置、函数显示名或carrier猜配对。Final仍无FILTER，不能把原行predicate应用到merge-state输入；原Complete grouping/输入顺序、state、分布及输出Sort合同不变。

已在[物理准备规则测试](../../modules/query/execution/tests/physical_preparation_rules_test.cpp)补filtered正例、Final输出身份与精确配对反例，并在[原生Unary测试](../../modules/engine/duckdb/tests/spark_unary_test.cpp)用真实AggUtils/准备链对比替换开启/关闭，含NULL、重复行、filtered COUNT与未过滤COUNT的独立SQL袋oracle；原网络失败场景及原oracle保持。修订制品 `8aad1ed3` 的集中 r4中，物理准备规则、原生 Unary、真实 SortAggregate 网络三项全部通过；该轮 documentation 单独失败，链接修补 `4befcc6b` 后的r5 文档检查通过。固定修订快照的独立审查未发现可操作问题。以上是受影响行为的补验，并非所有旧检查在最终制品上重跑。

#### 聚合 core → PartitionLocal Sort 的既有 codec 路径

使用原 PartialAggregate/FinalAggregate/CompleteAggregate 的完整域及 state 证明编码 core，随后用实际 `SortAggregateExec::output_ordering()` 和输出列对应生成 PartitionLocal Sort。只有实际声明非空输出 ordering 时生成该节点；resultExpressions/alias 丢失 key 时按原 alias-aware 合同处理，不能发明输出 key。原 child 的 required ordering 仍在准备及 RDD phase 资格处验证，输入 Sort 不因原生 core 可能使用 Hash 就被绕过；当前完整 Task compiler 的输出 Order 也不能直接交给普通 aggregate codec 冒充 core。

现拆分的局部计算可表达性不等于分布式 lineage 可证明性。r2 记录中 `native_aggregate_rdd` 与 `native_sort_aggregate_rdd` 通过，网络测试被 driver 的 `plan/typed_execution.cpp:1062` 拒绝：`native keyed operator requires Shuffle reads`。这不是 Worker 专有检查。测试先构造八个制品再执行网络查询，首个构造顺序为 replace=false、complete=false、empty=false；原日志没有逐 case 标识，静态顺序与日志归因分开，不能声称其余网络矩阵已执行。实际反例是保留输入 Sort 的 Final core 读内部 Narrow 边：

- `typed_execution.cpp:1041–1062` 对单 Task 的真实完整域可以提前接受；多 reducer 的普通 HashAggregate core 则要求直接 Shuffle。只有 HashJoin 或既有 format54/56/62 的限定路径可用 `native_tuple_layout` 沿 Narrow 继续认证。因此不能把本次报错先归因于 local Single Partial→Final，更不能把 Final 改成 RowLocal 消掉拒绝。
- `native_tuple_layout:889–913` 每跳都需要父 computation 的 output_lineage，逐 key 回溯 source port/field、真实 HashShuffle 与 bucket 集合，并核未发布内部节点/最终 Task 的 bucket 身份。`protocol/task.cpp` 的 native_lineage 编解码只在21/28/50/54/56/60/61/62/63等明确格式登记，**39/40没有此字段**。只给 Final core 附54仍不能跨过输入 Sort。现39/40只证明合法 P/F/Order/Limit→唯一 GET，不证明任意输出列与输入 key 相同；同 schema/同列数不能替代直接 Slot 引用。
- `NativeTaskRegion` 只保存 computation identity、NativeTaskFragment、内部 node/外部 port 绑定及 shared；selected PhysicalNode、ValueId 与 OrderSpec 不随 wire 传递。不能把 driver 编译期 typed 属性当作重放/Worker 可重新验证的事实。默认 Hash-lineage serializer也不接受含 Order 的普通 RowLocal 图，不能借旧21格式重解释本地 Sort。

因此原“独立39/40 Sort 与聚合 core 拆分即可免新增 codec”的推断不足，现应停止于该真实边界，保完整 SortAggregate 目标及真实输入/输出 Sort，不缩减为无序结果，也不增加 Task/Stage 物化绕过。

<a id="local-sort-lineage-codec-decision"></a>
#### local Sort lineage 的明确版本化资格

已按确认范围接入 **fragment format66 / required Task protocol82**，一个格式以显式 state_codec flag 区分原生 state 与普通值；分配前源码基线为 `current_task_protocol=81`、已实现format上限64，原基线无Task82实现。该版本接线及后继 FILTER 修复已按上述集中报告完成限定验收；历史失败报告保留归因，不代表当前仍阻塞。旧39/40的编码、解码、required protocol49/50及严格拒绝行为保持。SMJ 后续已使用预留 format65 与 Task86，见[有序 Join 合同](#ordered-hash-join-codec-decision)；本段记录的 Sort66/82 旧 wire 与拒绝行为保持。

限定资格、证明与消费如下：

| 边界 | 已接入的严格合同 |
|---|---|
| 新 local Sort codec 域 | 单来源、至少一个实际 PartitionLocal Order、原合法 Project/Filter；本次 producer 仅真实 ordering-only Sort，同一 native计算域，不接 Limit/Offset/TopN/Window/Join/Aggregate/Set/Generator/Range或来源重组。它仍是完整分区内的实际排序，不宣称建立 Hash 分布 |
| source/key/输出映射 | 从实际 bound native 树按 ColumnBinding/Slot 逐层求直接引用；Order 只透传 child binding，Project 仅直接同类型 slot 能提供 lineage，Filter 不改值身份。声明输出ordinal→source port/field必须与重新计算结果完全相符；计算/变型/换source/缺key不得按shape或显示名保留证明。每个原分布键必须有准确映射，tuple要保全体键及原顺序，不能挑一个可证明字段代替整tuple |
| 原生 state | state 只能作为非 key payload，保实际签发的 state identity、完整native类型、carrier/slot与buffer occurrence；复制/排序适配沿原DuckDB职责。AggregateState不作order/hash key，不用相同BLOB carrier推定state等价；新state flag、native payload及输出schema不一致须拒绝 |
| 编码/恢复 | compiler 从真实 local Sort 树生成 native_lineage；native owner 的 restore 路径用同一受限matcher重算并核精确port/field/type/映射及state资格。wire metadata不能自证；不得扩大普通 row_local、旧39/40或旧21的允许域 |
| Final core 与现54 | 只对实际完整group域的 Final（Hash或Sort）在保直接可见 grouping key 时复用现54；54/56的选择仍取实际HashAggregate/PartialAggregate scope及已认证Hash域，不能按phase名字指定codec。key被result projection丢弃则本扩展拒绝该 narrow消费，不伪造key。不能给普通map Partial附56冒称继承Hash桶；Partial在实际Shuffle前仍原本地Partial capability。Complete及localSingle P/F仍走真实完整域证明，不从64以后的新格式外推其它聚合phase |
| 递归桶证明 | typed_execution 通过既有54入口沿新Sort的已认证lineage回溯，每跳核完整key tuple、source port/field、真实producer及partition归属，最终仍命中真实HashShuffle的相同hash family/字段/桶集合，或原本已可证明的Single完整域；没有合法来源就拒绝。普通HashAggregate的直接Shuffle要求不放宽，Final不伪RowLocal，不伪Shuffle port |
| 调度与旧Worker | 新fragment必须声明82，native region required protocol取所有child最大值；沿原Worker inventory与dispatch前兼容检查拒绝不支持的Worker，不以engine build字符串代替资格版本。旧39/40、54及原Task载荷没有重解释，无新增Stage/Task/Attempt/输出权威 |

实现的唯一 owner：`native_planning/fragment.hpp/.cpp` 的新matcher/lineage生成与restore重证，`native_planning/task.cpp` 的native/wire能力映射，`protocol/native_fragment.hpp`及`protocol/task.cpp`的格式/flags/native_lineage编解码和强拒绝、`protocol/task.hpp`的required能力上限；`spark_task/native_rdd.cpp`的选中Final core54/Sort66编译与`integration/src/rdd_graph/computations.cpp`的准确消费资格；必要时在`plan/typed_execution.cpp`为新父格式增加准确角色拒绝及诊断，但不增加任意HashAggregate的Narrow豁免。模块依赖仍沿原native owner→协议值交接，不把DuckDB decoder反向引入纯plan/protocol验证器。

新回归的限定覆盖为：纯值/state Sort的encode/restore与region重放、实际直接/重复Alias key映射、换port/字段/类型/tuple顺序/伪lineage/非法节点拒绝；Final54经真实Sort66 Narrow递归到原HashShuffle且bucket不变、key未显式保留时拒绝、普通Partial不获得56；旧39/40及旧Worker81准入不变，新Worker82对未实现SMJ65明确拒绝。网络继续原enabled/disabled P/F/Complete与cleanup-off矩阵，同Stage/Task/物化计数不变；最终reducer顺序与Complete顺序由原RemotePartitions reader核实，不宣称已直接测得Partial中间输出顺序。

仍需比较的替代是把实际输入 Sort 吸收到一个受认证的 aggregate computation，让该 computation 直接读取原 Shuffle，再在 native 子树内执行该 Sort 与聚合。这样可避开“keyed core 的输入边为 Narrow”，减少一个内部 computation，不能据当前失败断言所有不增加wire字段的方案都不可能。但现普通 aggregate matcher 的 source/row_local 证明不穿 Order，且 SortAggregate 自身输出Order仍须恢复；该替代必须给出输入Sort实际参与执行、原完整group域/Hash family/桶、state、native encode/restore及旧Worker准入的共同证明，不能仅把whole Order+Aggregate交旧codec或去掉Sort。它也会改变原RDD→typed core/Sort分解的编译接缝，尚未实现或证明可在旧能力版本下兼容。

当前推荐显式lineage，是因为它保留真实RegionIR的独立Sort/aggregate组合，把分布键的值身份及逐桶来源作为可持久化、可重放的局部证明扩展；成本是明确的新format/Task能力、严格decoder重证和旧Worker隔离，并非更快的性能结论。另一更小替代仅保Single完整域、继续拒绝多bucket输入Sort→Final，不能关闭已批准完整目标；不携wire证明的driver缓存/反向DuckDB decoder回调也未解决原重放/旧Worker准入，且扩大模块职责。该显式lineage扩展已经确认并按上述范围接线；原r2错误仍是旧制品的真实失败证据，新制品须运行验证后才能判断是否关闭，不改expected或删实际Sort来掩盖。

与 AQE 的新接线限[单键中间 Sort Final 的封闭 region](spark-aqe.md#native-intermediate-coalescing)：Hash-backed Final 的输出排序使用已有66认证，保输入 Sort/core/输出 Sort；仅已声明完整连续合并区间对应的未发布内部节点可承载该桶集合。原发布输出及其它 region 的单桶 lineage 约束保持。此 AQE 接线和新增断言尚未编译/运行，不复用本段历史 SortAggregate 验收结果。

#### 验证与关闭条件

已补[独立 RDD 测试](../../modules/engine/duckdb/tests/native_sort_aggregate_rdd_test.cpp)与[独立网络测试](../../modules/query/integration/tests/native_sort_aggregate_rdd_execution_test.cpp)，保持原 Hash 矩阵独立；后者保原八场景及两次重放，另准备独立四场景关闭 RemoveRedundantSorts/Projects，必要 EnsureRequirements 与输出校验仍保留，并结合实际 final publication receipt 与原 RemotePartitions reader 验证每个 reducer 的输出顺序及空分区合同。cleanup-off 与最终 reducer/Complete 顺序场景已随上述 r4 网络检查通过；未直接测得 Partial 中间输出顺序。须以实际准备链及 RDD→EP→Worker 消费证明：规则 enabled/disabled 均合法，Partial/Final/Complete 结果对独立 DuckDB oracle 等价；覆盖 NULL/重复 key、真实空分区、FILTER、result projection/alias，以及输入排序/phase/state/producer 不匹配拒绝。启用 RemoveRedundantSorts 删掉下游冗余 Sort 后，SortAggregate 所声明顺序仍由同 Task 的显式 Sort 实现；关闭其它可选清理不能关闭 EnsureRequirements、输入资格或输出 ValidateRequirements。检查 Partial state 非 key 透传、Final 实际完整分桶、Complete 原行输入、同 EP 重放、编译 owner 释放后的制品独立性及最终 cleanup，并断言双 computation 未增加 Stage/Task/物化。仅局部 NativeLogicalPlan 执行通过不足以关闭 RDD/codec 接缝；本项仅按上述报告及固定快照审查登记为限定链已验收，不外推完整聚合家族。其它类型、复合 Final、PartialMerge、零域、取消/恢复及性能分别保留原边界，不由本项验收外推。

<a id="ordered-hash-join-codec-decision"></a>
### 普通 Inner/Left/Right/Full/Semi/Anti SortMergeJoin：Hash 分区域片段

普通 Inner/LeftOuter SMJ 和对应公共协议的接入入口为 `SortMergeJoinExec::do_execute → SparkPlanRDDBackend::sort_merge_join → NativeJoinPlanningRDD → native_rdd_execution → Worker/DuckDB`。当前接入非skew的普通Inner/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti及直接属性组成的完整同序Hash键；Right/Full 属于原协议扩展的实现范围。Range、局部 Limit、TopN 与 Set 未由本节的普通 SMJ 输入资格开放。已计算的 Window 与 Aggregate 输入按下述分区契约接入。

Spark 的 Shuffle 写入按输入行求值分区表达式。原生准备只在连接输入已经有完整同序 Hash Exchange 时，把需计算的确定性键放入该 Exchange 紧邻的 DuckDB Project。Shuffle、局部 Sort 和 Join 共用内部列，输出投影回收内部列并保留公开字段身份。无需 Shuffle 的输入沿用既有求值边界，原有可失败键限制继续适用。

沿用 Spark 4.0.1（commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）实际读取的 `sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala`（requiredChildOrdering、outputOrdering、doExecute）、`SortMergeJoinEvaluatorFactory.scala`（两输入数量、完整 residual condition、Inner 扫描与重复匹配输出）及 `sql/core/src/test/scala/org/apache/spark/sql/execution/joins/InnerJoinSuite.scala`（EnsureRequirements、codegen/evaluator 开关、单匹配、重复匹配、无匹配与 NULL fixture）。本次翻译双侧 Clustered/ascending 排序要求、按相同 reducer 分区配对、输出排序属性和完整 ON 语义。Spark 的 JVM evaluator、逐行 merge、重复键缓冲与其 spill 实现不搬入 C++；本次未逐项核查上游 spill/recovery 内部实现，不声称移植这些机制。

真实 Join RDD 保留两侧实际局部 Sort/Project/Filter 父链，各自通过实际的 OneToOneDependency 连接。直接读取 Shuffle 的输入沿该链取得原 Hash Shuffle 作为输入域依据。原 Hash family、完整键 ExprId/类型/顺序、bucket 数、普通 `[i,i+1)` reducer、物理 child 身份及 ValidateRequirements 仍需成立。Join 前后的排序在同一 DuckDB Task 内编译，原两个 map Stage 与 Join reducer Stage 保持；Attempt 选择、补算、取消、输入清理仍由原 DAG/OutputTracker/Task 生命周期负责，无新状态权威或数据通道。

普通 SMJ 也可通过现有已计算输入路径消费实际的分组聚合输出。物理准备先验证两侧分布、排序和共同分区要求。多分区路径按完整、同序的直接属性键及原生 Hash 合同验证两侧，执行图通过现有窄依赖读取对应的实际生产者分区。单分区路径沿用现有完整输入合同。此处沿用固定 Spark 4.0.1 的 [EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L59-L100) 和 [分区兼容测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala#L366-L425) 的分工。Task 内执行由 DuckDB 负责，数据读取沿用现有执行图合同。

当普通 SMJ 消费经过 Project、Filter 或 Sort 的 Semi、Anti 或 Existence SMJ 输出，且该侧已有与需求兼容的多分区 Hash 属性、尚无实际 Shuffle，原生准备通过现有 Hash Exchange 和局部 Sort 建立输入路由。上游片段继续校验自身的输入路由。下游只消费可验证的实际 Shuffle 布局，分桶配对和排序仍按必要物理属性校验。

下游普通 SMJ 在物理分区和实际 Hash 键兼容时，可复用上游 Inner SMJ 的输出分区。分区键来源由上游片段从原生计划的直接列绑定中证明，执行图沿真实的一对一依赖核对桶归属，Worker 恢复时从计划重证输出映射。仅在消费者需要该证明时使用 format99 / Task110。分区复用条件沿用固定 Spark 4.0.1 的 [ShuffledJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala#L33-L48) 和 [EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L59-L100)。片段证明和版本约束见 [Task 协议](protocols/task.md)。

显式 **fragment format65 / required Task86** 实现原预留身份；原实现基线 current Task 为84；集成时远端 Range 已占用85，因此最终 SMJ 顺延为86，保留 Range69/85 和旧格式的合同。默认 serialize、普通 Hash/SHJ/Sort 资格保持保守。专用 ordered Join proof 在 encoder 与 Worker restore 两端重证：一个明确类型的普通comparison Join、两个隔离的row-local来源、完整同序Hash tuple；两侧真实局部Order前缀必须为各自键的ASC NULLS FIRST，声明的输出Order同样重证，Full明确无输出Order。仅允许保行的 Order/Project/Filter 包装，片段内拒绝非法来源、键、排序、缺失 Sort、额外域算子或混合能力。Order 的行局部性不作为全局 Range 证明。格式65带有既有 Join flags，不新增行数据编码或 Protobuf 字段；Task86 经原 inventory 和派发能力检查隔离旧 Worker85，Region/结果端口/稀疏封套保留最低能力86。

DuckDB 自行选择局部 Join 算法、管理内存及 spill。已有 `spark_task/join.cpp` 在 Join 后恢复声明的原生 LogicalOrder，所以本实现翻译 Spark 的规划与分布式执行合同，**不保证 DuckDB 使用 merge join，不声称本地执行算法已迁移**。

配套用例已写入原 codec/protocol suites 与 `native_sort_merge_join_rdd_execution`（双 Worker、MERGE hint 与无 hint 选择、重复/NULL/复合键、residual ON、空侧、投影、IS NULL 与同 EP 重放）。codec 用例包含原生输出键顺序、缺 Sort/Outer/Limit 与篡改键/端口/类型/排序方向拒绝，protocol 用例包含版本降级与旧 Worker85、文本/Protobuf/Region/结果/sparse 及计算定义往返。以上用例均未运行，不能作为运行正确性、编译成功或性能收益证据。PG 源码与 DuckDB 内核未改。

LeftOuter 使用独立 **format72 / Task88**，原实现基线 current Task86、格式上限69；集成时保留远端 input evaluator 的70/71及Task87，LeftOuter 顺延72/88；旧 Inner65/86 的编码和 exact-Inner matcher 不变。encoder 仅从真实 LeftOuter SMJ 选择资格，Worker 恢复后按 format72 重证 exact LEFT、完整同序 Hash tuple、两侧真实局部 Sort 和左键输出 Sort；降级到65或把Inner改标72均拒绝。Task88 的普通/Region/计算定义/结果端口/sparse 往返保留最低能力88，Worker87在派发前拒绝；表写/mapped-read组合沿有序 Join 限制拒绝。无新 Stage、数据载荷或状态权威，PG与DuckDB内核不改。

上游本批实际核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SortMergeJoinExec required/output ordering、doExecute zip 分区、LeftOuter 左stream/右buffer选择、LeftOuterIterator/OneSideOuterIterator，EvaluatorFactory LeftOuter 分支及 OuterJoinSuite 的SMJ、重复/残余ON与空输入。采用完整 ON 匹配后才输出候选、全失败/UNKNOWN/NULL键或空RHS补一次右NULL；只保左分区与左键排序，不把右键视为输出等价键。重复匹配与左侧重复按行袋保留。本地实际 Join 算法、内存和spill依然由DuckDB负责，未迁移Spark的行缓冲、spill实现或指标，不保证DuckDB使用merge。

新增 `native_left_outer_sort_merge_join_rdd_execution` 沿资源4/180秒双Worker，定义9场景和基础重放，含显式MERGE及无hint（禁自动广播）、复合/残余ON、NULL/重复、空左右/双侧、IS NULL、公开右nullable和完整三Stage分区域。codec补Inner/LEFT双格式、实际NULLS FIRST左键顺序、行袋与互改格式/非法类型/Sort/键拒绝；protocol补Task88旧Worker87拒绝与封套往返。**所有新增/修改用例未编译、未运行**，无运行正确性、恢复/取消或性能证据。


普通 LeftSemi / LeftAnti SMJ 增量采用独立 **format76 / format77，最低 Task90**（原实现基线格式上限72、Task88；集成保留远端输入LIMIT的74/75、Task89，SMJ顺延76/77、Task90）。保留 Inner65/86、LeftOuter72/88 的 exact matcher；Semi76 与 Anti77 恢复时必须分别为 native SEMI、ANTI，互改格式或降成旧格式均拒绝。沿同一完整 Hash tuple、双侧真实 ASC NULLS FIRST、同 reducer 配对、左键输出 Sort 证明，无新 Stage、数据通道或输出权威。Task90 的普通/Region/计算定义/结果/sparse 封套保留最低90，旧Worker89派发前拒绝；表写/mapped-read组合继续拒绝。

本批实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SortMergeJoinEvaluatorFactory.scala 的 LeftSemi 与 LeftAnti 分支、SortMergeJoinExec 已有 required/output ordering 与左stream/右buffer选择，以及 ExistenceJoinSuite.scala 的 SMJ、重复、NULL、完整残余 ON 期望。Semi 从等键候选中发现完整 ON 为 TRUE 才输出一次原左行；普通 Anti 在没有这样的匹配时输出原左行，NULL/UNKNOWN不算匹配。右重复不放大结果，左重复仍按行袋保留，空RHS时Semi为空、Anti保左。输出仅原左属性/类型/nullable及左分区/键排序；此Semi/Anti资格不开放ExistenceJoin、null-aware NOT IN或skew；Right/Full已在下述独立资格接续。DuckDB仍承担本地SEMI/ANTI、算法选择、内存及spill，不移植Spark逐行扫描/缓冲。

新增 `native_left_semi_sort_merge_join_rdd_execution` / `native_left_anti_sort_merge_join_rdd_execution` 沿双Worker、资源4/180秒，各定义9场景和基础重放：显式MERGE及无hint（禁自动广播）、单/复合键、残余ON、NULL/重复、空左右/双侧、Project/IS NULL、仅左输出/分区与完整三Stage域。codec将Inner/LEFT/Semi/Anti分别对照独立SQL行袋、实际NULLS FIRST键顺序、仅左schema、错标/键/排序拒绝；protocol增加76/77→90、旧Worker89及Region/结果/sparse/定义往返断言。**这些用例尚无编译或运行证据**；无运行正确性、恢复/取消或性能证据，PG和DuckDB内核未改。


Right/Full SMJ接续已写入执行/QE/RDD及原生证明：格式92/93分别最低Task104。沿实际双Hash Shuffle、完整键和成对reducer，双侧局部Sort保留；Right恢复右键输出顺序，Full拒绝输出Order，不把NULL扩展侧作为等价键。固定上游SortMergeJoinExec和OuterJoinSuite、DuckDB RIGHT/OUTER源码依据、协议/旧Worker拒绝、断言及未验证边界统一见[本轮消费者owner](catalyst-rules.md#optimizer-basic-sql-closure)。非等值BNLJ Full现按实际BuildLeft/Right补入编号共享、完整matched-ID集合及ANTI尾部Union，专用Window/Distinct描述与格式95/96最低Task106；安全谓词门禁及未验证边界见[消费者owner](catalyst-rules.md#optimizer-basic-sql-closure)。未编译或运行任何测试。

### 零业务列与私有 RowWitness 的 EP 槽

RDD→EP按[真实owner layout](rdd-core.md#native-zero-column-row-domain)构造storage顺序PhysicalColumns。业务列继续按真实ExprId对应ValueId；row carrier仅分配本次编译独立ValueId及既有RowWitness角色，不借用业务身份。输入保完整storage schema/bindings，group/state引用按business_to_storage定位，COUNTSTAR的空group/无参数不会消费witness为业务值。编码factory必须核实际编译返回的authenticated output_layout与原owner/attrs/schema/mapping/carrier一致；预规划声明不能代替native lifting证明。

空Project仍是实际Local region，原Narrow selector可与Partial融合；真正Gather仍是唯一宽边界。ResultContract只按业务映射输出，公开零业务root及RowWitness仍拒绝。此接口调整未新增Task格式/协议、传输serde、Stage或输出权威；八项聚焦与真实PG通过，新增COUNTSTAR四组合保2Stage/3map+1reducer、编译owner释放及同EP重放；总13次网络执行64selected，未增加carrier物化。e56c5471固定快照独立静态审查未发现可操作问题（未自行运行测试）。

公开零业务root在native factory前拒绝的补充检查通过，未改产品制品，仅补相应拒绝断言。


### 实际 BaseLimit 与 SliceSpec

[BaseLimit RDD](rdd-core.md#native-limit-rdd)经原do_execute与实际backend进入EP，不替换SpecialLimits或重选PP。EP将真实Local/Global Limit独立描述为既有LimitNode/SliceSpec：LocalCandidate为PerPartition、GlobalFinal为Single完整输入，count/skip直接消费同一binding。业务属性/ValueId与原parent layout保持；required-order只引用实际Sort证书的已知比较事实，EP不另开绑定session或生成排序事实。

相邻Source/PF/Sort/Limit经真实OneToOne及明确cutoff交原selector融合，真正Single Shuffle仍是宽边界；没有因为Limit新增Stage类型、Task协议、IO或输出权威。原32非空Optimizer默认组、七策略及六安全准备顺序不变，Analyzer/Optimizer read proof接原LocalLimit/GlobalLimit/Offset节点及原native表达式检查，原CheckAnalysis保留foldability/INTEGER/NULL/negative错误权威。QueryExecution ready检查只开放当前非零业务BaseLimit，Local正bound，Global实际PP child Single；backend再核真实分片数与输入owner。首12项中的9项、受影响五项中的四项、Optimizer收尾与最终网络按实际行为复用，未把它们写成最终12项全量重跑。首轮缺EliminateOffsets native service已接原constant evaluator及真实Add binder，LimitPushDown共用同一实际binder/查询EvalMode；只有LIMIT/OFFSET表达式角色接受其实际bound INTEGER Add，中间表达式仍由原native编译器验证。原aggregate错误文字及网络单Global/Local排序oracle前提按固定源修正，未改规则或放松拒绝。LIMIT0必须命中LocalTableScan，root Collect必须命中CollectLimit的实际ready拒绝。独立审查及Alias修订复审已完成，见下。


<a id="source-free-zero-partition-boundary"></a>
### 无源叶子与零分区的当前边界

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `LocalTableScanExec.scala:54–60`、`EmptyRDD.scala:26–34` 保留为空集合零 partition、无可 compute 分区。`EmptyRelationExec` 同样交零分区 backend；OneRow 仍是独立的一行零列 tuple，不充当空输入。非空 LocalTableScan 的自然多分片接入见[RDD owner](rdd-core.md#native-local-table-rdd)。

真实零域沿现有 native RDD → computation → EP 交接。零分区窄链没有可融合的 Task，只保留编译后的 schema/cutoff 事实；未承载 Exchange 且不是结果的零域 computation 不另立可调度 Stage。真实零 map 的 Hash/Gather writer 保留 Stage、Exchange、输出 schema 与原 bucket 域。SharedShuffleRead 的 `[0,0)` 只在该 producer Stage 的冻结 Task 域确实为空时合法；此时 task_id=0 是未使用的编码槽，绝不据其查找 Task、选择 Attempt 或产生块。非空域仍要求实际首 map 锚与完整、不重叠覆盖。

DuckDB 2.0.0 的实际 `LogicalEmptyResult`（包括其 Project/Filter 包装）由原片段分析和恢复重证为 RowLocal；不把 DummyScan 或空输入全局聚合当作此证明。已核读 `PhysicalEmptyResult` 的 `SupportsPartitioning=true` 声明，局部空执行仍由 DuckDB 承担。可执行的无源空分区要求 [Task83](protocols/task.md)，旧 Worker 在派发前拒绝；零 Task Stage 不需要 Worker。

原 TaskSetManager 的空 TaskSet 完成事件、DAGScheduler 轮次和 OutputTracker 的空选中集合建立完成及 generation，不增加零域状态权威。消费者仍等待原 Stage ready，然后在派发边界使用已有 typed-empty 输入；不会向 Worker 发送零 map metadata RPC。零 Partial maps → Gather → 一个真实 Final reducer 仍交 DuckDB 合并/最终化，不能从 rows=0 统计或 C++ 默认值制造 COUNT 结果。带分组的 reducer 域保持原 bucket 数。

`limit.scala:70–100` 有独立边界：CollectLimit 的 child 零分区或 limit=0 时，返回一个真实空 partition；LocalLimit(0) 则保留 parent partition 域并交原生 LogicalLimit。默认 EliminateLimits 可以把 LIMIT0 化为零分区 LocalRelation；关闭该可选规则后，保留的 LIMIT 仍须有合法执行路径，不能混淆两个 partition 合同。

终端零 Task 的读 Stage 由已验证定义、完成事实及 sealed schema 发布显式 empty receipt；没有选中 Attempt 或 Worker 文件。游标、持久化、恢复及显式文件导出归[结果 owner](result-storage.md#sealed-empty-result)。Range 空输入及自然分片另归[RDD owner](rdd-core.md#native-range-rdd)。该空域范围不包括表提交或缓存/检查点；后继[零 map Hash source 交接](spark-aqe.md#native-zero-map-shuffle)已补冻结域认证和 typed-null 完成源码，未编译/运行，不代表完整 AQE 控制器通过验收。

验证入口为 `python3 scripts/run_tests.py --tests native_local_table_rdd_execution native_aggregate_rdd_{basic,grouping_sets,distinct,distinct_pairs,distinct_mixed_counts,distinct_arity,distinct_two_group_keys,distinct_three_group_keys,distinct_rewrite} native_limit_rdd_execution native_collect_limit_rdd task_protocol shared_shuffle native_job stage_core`，另以 `module_boundaries` 核对模块边界。场景包括真实零父域、独立 Collect 单空分区、关闭 EliminateLimits 后非空父域三个 LocalLimit(0) map 与一个 reducer、零 map 全局/分组聚合，以及结果游标、恢复和导出。运行报告与逐次修订记录归交付说明，不作为仓库长期合同的本地链接。

已实际核读上述固定源，及 `Stage.scala:59–66`、`ResultStage.scala:34,64`、`ShuffleMapStage.scala:80–95`、`DAGScheduler.scala:1728–1758`、`DataFrameAggregateSuite.scala:864–876` 的空输入聚合测试；未运行 Spark JVM suites。采用零 partition 不计算、零 map 完整域 ready 和独立 reducer 语义；保留本项目空 TaskSet 事件交接，未照搬 Spark 的 JVM 行计算/serializer 或另建调度器。

BaseLimit的b6cc6058固定快照独立审查确认一项P2：实际Sort(k)→Project(k AS renamed,v)→Limit在外层只Sort(v)时，旧EP没有沿直接Alias交接原ordering fact。真实默认Session回归已准确复现缺失actual Sort fact的拒绝；现有外Sort全部列的场景不能替代该反例。首个duplicate夹具错误强制选择特定别名，改为允许原AliasAware提供任一已证明等价别名，数值与公开ExprId/ordinal仍严格校验。2d15eb87修订固定快照独立复审确认原P2关闭、未发现新增可操作问题（未自行运行测试）。该修订计原BaseLimit行为批，不独立增加批次；取消恢复及完整P/F排序组合未据此验证。

2026-11-24 Range资格扩展的既有pipeline回归暴露Sort原批遗漏消费者：公共physical fragment校验已要求PartitionLocal Sort使用39/40，但旧native region program工厂仅为Limit/ordered P/F设置local_pipeline，未读取SortSpec.scope。现按同一实际typed SortSpec补齐，公共完整角色校验保持；固定SortExec.scala:49–56,107–125的分区内排序/全局先满足分布为依据，不新增排序实现或codec。该修订计原Sort交接，不独立累加迁移批次；三项收尾通过，5ba9a2fb固定快照独立复审未发现可操作问题（未自行运行测试）。

真实Range父Exchange产生的Sort亦为PartitionLocal，但必须用原RangeSort codec及隐藏bucket/完整键证明，不能统一为39/40。现producer与公共guard仅按真实request.kind+RangeRole::Sort区分该角色，保留后续Range合同精确映射比较及原39/40双向校验，不从输出format推测所需role；普通local Sort的factory补齐亦保留。


全图迁移集中构建的物理夹具配套（隔离分支，尚未重验）：Range/投影属性/ShuffledJoin/具体Join的owner内动态类型断言使用现有Borrow受检访问，移除旧shared-pointer get调用；Union保重复孩子及顺序的比较通过成员视图显式vector快照，聚合表达式观察同样快照。ReusedExchange生命周期夹具显式调用SparkPlan::prepare，避开同名私有分配工厂，仍核同一exchange/RDD身份和原准备次数。所有原断言字符串与数量保留，未改产品分布/排序/Join/Exchange状态或公共Borrow合同。固定collector 4e8556c99的424项集中构建尚在收集错误，本配套未构建/执行，不据此称所有物理或生产交接已通过。


集中注册构建第二轮的Exchange/Window夹具配套（未重验）：MetadataRDD专属NativeQualification补prepare，先调用已有is_source校验再复用同一native宿主，不允许任意shared RDD；OptimizeWindowFunctions原Window/WindowSpec构造显式取partition/order成员视图快照。原生命周期、native身份、窗口规则及拒绝/断言字符串不改，未增加通用资格或产品执行机制。collector 5706834fb的424项构建仍在原快照收集阶段，未运行测试。

<a id="one-row-native-input"></a>
### OneRowRelation 的单行输入

OneRowRelation 已接入 BasicOperators → 受限 `RDDScanExec` → `NativeOneRowRDD/NativeOneRowPlanningRDD` → SQLExecutionRDD/EP。保留一行零列、一个真实分区和空依赖；物理属性保持 Spark 默认的 UnknownPartitioning(0)，不按 RDD 分区数重写为 SinglePartition。OneRow 为独立专用构造；后续已补批处理字段及 LogicalRDD 的受控原生适配，见[行为批次](#basic-pp-behavior-20261203)，任意外部 RDD 与流来源仍不开放。

实际 Project/Filter 链完整编译给 DuckDB；叶子是零列 Projection over LogicalDummyScan，沿既有 native row-domain 机制增加私有传输槽。它保留真实单行基数，公开列来自实际投影，不伪造业务源、文件、输入端口或结果行；过滤为 false 时仍保留原单分区，由真实 Task 产生零行。无外部输入的原生片段保持现有 Single 完整域能力，不增加协议号、执行阶段或状态权威。公开零列结果仍不开放。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SparkStrategies.scala:693,1038–1039`、`ExistingRDD.scala:276–320` 和 SQLQuerySuite 的无表常量查询，以及固定 DuckDB 2.0.0 的 LogicalDummyScan 定义。采用 Spark 的真实 singleton 和元数据合同，局部计算由 DuckDB 承担，不移植 JVM UnsafeProjection/逐行 iterator。当前内部组合沿实际布局认证接入 P/F、已绑定 BaseLimit/Sort、CollectLimit/TopK、Union/Coalesce 及 Single/有合法投影 Hash 键的 Shuffle，零业务列保留私有行数载体；新增组合未编译或运行。任意外部 RDD、聚合及未认证消费者仍是后继范围；独立 Range 分片另归[RDD owner](rdd-core.md#native-range-rdd)；独立 LocalTableScan 自然分片另归 [RDD owner](rdd-core.md#native-local-table-rdd)；消费入口与 planning view 仍核对实际 OneRow lineage、绑定与行域，不能经 Project/Filter 包装绕过未支持的消费者。

2026-11-25 独立验收的本地修补候选已通过 `spark_query_execution_native`，区分空关系零分区与单行输入单分区。`native_local_table_rdd_execution` 已可构建，但先在多片 LocalCollection 的协议交接处失败，尚未到达后续 OneRow Worker 场景，见[RDD 交接缺口](rdd-core.md#native-local-table-rdd)及 `runs/test-runner/20261125-acceptance-local-fix-final/report.json`。常量、类型化 NULL、Filter(false)、无输入的一 Task EP 和规划 owner 释放后的 Worker 对照仍须实际执行，不据局部契约通过认定 OneRow 整体验收通过。


LocalTable/Range 上方 Project/Filter 的真实分片 evaluator 接线与能力/验证边界统一归 [RDD owner](rdd-core.md#native-partition-input-pipeline)。ProjectExec、FilterExec 与 Stage 定义仍沿固定 Spark；原生适配不新增执行阶段。

<a id="scalar-subquery-execution"></a>
### 物理 ScalarSubquery 与原生单值交接

本项属于 `CORE-EXECUTION-SUBQUERIES` 完整模块包，不单独作为一次标量接口交付。固定来源为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `execution/subquery.scala` 全文；按 ExecSubqueryExpression、ScalarSubquery、InSubqueryExec、PlanSubqueries 的原职责和依赖翻译。实际读取 `SubquerySuite.scala:90–105,140–163,485–505` 的空/NULL、单行及多行错误主题和 `basicPhysicalOperators.scala:891–895` 的两行工厂；源码及测试文件摘要与移植索引匹配，未运行上游测试。普通准备、collection 后端和 PG 子查询支持分别核验，不由节点存在推导完成。

实现沿既有 `ExecSubqueryExpression` / `BaseSubqueryExec`：消费已经完成的单列原生结果，保留 ExprId 和实际类型/字段注释，空结果形成该类型的 NULL，多行保留标量子查询错误，提取成功后才发布已更新状态；未完成时不能取得结果。复制、替换子计划和 canonicalization 不携带旧 transient 结果，Member/Trace 负责子计划、runtime 和结果的规划图寿命。

本地取值通过 entry 层原生 provider 从既有 DuckDB collection 提取一个值并形成 Literal；不新增行存储、通用值 codec 或单机计算器。execution 层不反向链接 entry/native_planning，原生表达式编译器也不取得 execution 依赖；准备后通过显式 `to_literal()` 边界交给原编译器。该接口不提交工作、不等待 future、不选择 Attempt。普通标量的实际准备Job/collection交接已沿[B01/B04接缝](catalyst-rules.md#optimizer-basic-sql-closure)接入显式Spark读入口；IN广播、完整通用默认装配及真实运行证据仍分开核验，不能以fixture provider宣称生产闭环。

`PlanSubqueries` 按源遍历表达式，普通 Scalar 经同一 Session 的 `QueryExecution.prepare_executed_plan` 递归准备、保留 ExprId 并限制两行；IN 单值保留原 child，多值按 `col_i` 构造原 CreateNamedStruct，交 DuckDB 绑定实际结构类型，保留非 DPP 标记。查询级 typed runtime 只承接原生值/结构绑定与已有 collection 的交接，不取得新的关系规划或结果选择权威。实际准备序列由 QueryExecution 模块包统一装配，不能把孤立规则夹具当作默认生产接通。

完整模块批次实现进行中；`spark_scalar_subquery` 与 `spark_plan_subqueries` 已有源合同及原生边界断言，尚未构建或运行本批测试，不声明模块或整链验收通过。

<a id="ordinary-preparations-translation"></a>
### QueryExecution 普通准备入口及源依赖

`CORE-EXECUTION-PREPARATIONS` 按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `QueryExecution.scala:531–563,599–623` 翻译普通两个 prepareExecutedPlan 重载及 static preparations；源文件 SHA256 `921bc927e7c3a85f4edbfcbd5f3ddda2b65f3536481635bc7ecc12e1d5a3d866` 与移植索引匹配。LP 重载只复制已优化 LP、调用真实 Session planner，再进入物理重载，不重跑 Analyzer/Optimizer。普通递归子查询不创建 AQE context。

关系准备保留源顺序：可传入的实际 InsertAdaptiveSparkPlan → CoalesceBucketsInJoin → PlanDynamicPruningFilters → PlanSubqueries → RemoveRedundantProjects → EnsureRequirements → InsertSortForLimitAndOffset → ReplaceHashWithSortAgg → RemoveRedundantSorts → RemoveRedundantWindowGroupLimits → DisableUnnecessaryBucketedScan；仅非子查询追加 ReuseExchangeAndSubquery。原 JVM 行列转换和字节码生成由既定 DuckDB 原生列批次/完整 Task compiler 承接，不引入同名 identity 规则，不宣称已承接 JVM 列式插件。

本批没有安装尚缺完整依赖的 InsertAdaptiveSparkPlan。通用成员 preparations 和带 AQE context 的准备仍保持原明确拒绝/真实 hook，native profile现按[B04](catalyst-rules.md#optimizer-basic-sql-closure)在六规则之前装入PlanSubqueries，普通标量递归使用同一profile及前后资格门禁；不能将上述static普通准备入口称为完整默认组装或生产切换。剩余按固定源命令执行/结果、planned-write、table-cache 及真实 native runtime 依赖继续翻译。实际读取固定 QueryExecutionSuite 的 clone isolation（184–231）和 Preparations 日志（233–245）主题；本项目 `spark_query_execution` 新断言覆盖普通两个重载、原顺序、clone、无需分析/优化及异常作用域，未运行本批测试。完整 QueryExecution 状态仍为移植中。

<a id="v2-push-down-utils"></a>
### V2 PushDownUtils 与可选下推角色（仅源码）

按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 PushDownUtils.scala 全文及七个 SupportsPushDown Java 接口翻译过滤、列裁剪、sample、limit、offset 和 TopN 公共模块。V1 → V2 → FileScan 的分派顺序、实际 pushed 与 post-scan 的区别、部分下推标记，以及先重建已翻译残余再追加不可翻译表达式的顺序保留；不能由 pushed 列表推断谓词已完整计算。

列裁剪最后构建实际 Scan，从实际 readSchema 生成输出属性并恢复原 ExprId；嵌套裁剪复用纯 SchemaPruning。无相应可选角色保留原谓词/输出，不假设扫描接受下推。V1 外部 Filter 的转换/重建是显式 owner 内适配，未提供时拒绝对应路径；FileScan 的过滤 kernel 通过真实本地引擎 provider 适配，未宣称整个 FileScanBuilder 已迁移。DuckDB 原生 schema/type annotations 保留；Spark CHAR/VARCHAR 专门替换策略尚未对齐，归类型映射后续项。

这些是受管规划描述及可选 builder 能力，不增加 Task 计算器、传输 codec 或提交权威。七阶段 V2ScanRelationPushDown 已按本模块扩展，见[规则主体](#v2-scan-pushdown-driver)；可选能力没有由此自动获得生产 provider。固定源和测试主题只作源码对照；本包按用户要求仅写代码，未编译、测试、新增测试或独立 review。

<a id="group-based-row-level-scan"></a>
### Group-based row-level 扫描规划（仅源码）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 patterns.scala/GroupBasedRowLevelOperation 与 GroupBasedRowLevelOperationScanPlanning.scala 整规则已翻译。共享 extractor 按真实 table/scan 对象身份寻找 read occurrence；允许本地重写后零读取，只允许 UPDATE 的两个原表读取或两个相同 Scan，其他形状保源错误 `_LEGACY_ERROR_TEMP_3056`。extractor 归 plans，无 plans → optimizer/execution 反链。

扫描规划从操作原 condition 提取表内引用，归一属性，排除子查询后调用实际 PushDownUtils；从 post-scan ExpressionSet 判断完整计算，不能从 pushed 推断。builder 只构建一次，UPDATE 的 UNION 两支共享同一 Scan，各支按自身原属性恢复 ExprId。MERGE 只从目标表左侧 join 条件中移除数据源已完整计算的谓词，空条件恢复 TRUE。原重写残余过滤保留。

完整 early rules 在 SchemaPruning 与 V1Writes 之间装入真实规则，保固定源相对次序，八规则组装见[当前 owner](#variant-scan-pushdown)；不以本规则存在放开 DML 执行。固定 tests 源码实读 GroupBasedDeleteFromTableSuite 的 IN/subquery runtime group filtering 及 DPP/AQE 开关主题，未执行。本包未编译、测试、新增测试或独立 review；实际 row-level provider、DML 生产者、写入/提交运行时仍未接通。

<a id="v2-scan-pushdown-driver"></a>
### V2ScanRelationPushDown 七阶段主体与状态对象（仅源码）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 V2ScanRelationPushDown.scala 全文按 createScanBuilder → pushDownSample → pushDownFilters → pushDownAggregates → pushDownLimitAndOffset → buildScanWithPushedAggregate → pruneColumns 的源顺序翻译。ScanBuilderHolder 是该规则内部的受管可变叶子；relation occurrence 各建一个 builder，不按 Table/name 合并。下推 limit/offset/sample/order/predicates/aggregation 及 aggregate-output map 均保源角色，最终转换为实际 ScanRelation，未发明额外执行阶段。

LP 逐项复核补齐 ScanBuilderHolder 的 output/relation/builder 完整 code/JSON，并修正相等比较遗漏 output；关系走结构相等，builder 沿既有真实受管 provider 身份。output 要求 AttributeReference，set_output 对应源 var，不需要设置 aggregation 才能改变输出。七个下推字段不是源 case-class Product，复制/clone 只带三字段，重新初始化七状态；Origin/tag 沿通用树复制。可变 output 与源 TreeNode 的缓存 Product hash 限制一致，未新增 hash 失效权威。诊断只保存 builder 身份，不调用 build，也不是 JVM 反射/序列化。

本批实读源 V2ScanRelationPushDown.scala:559–577 及 createScanBuilder/聚合输出改写/最终消除 holder 的消费者，TreeNode.scala 的缓存 Product hash，以及 DataSourceV2Suite 的 SPARK-23301 列裁剪、SPARK-32609 pushed filter 不同实例场景。未运行 Spark。本批在既有 data_source_v2_scan_test 中补三字段/27属性、七状态/clone复位、output 重写及 provider 不调用断言；独立 admission 测试明确拒绝尚未被七阶段规则消除的 holder。现有七阶段消费者 suite 同跑，但不据此声明完整聚合下推或 PP 执行通过。本批独立审查完成，`runs/test-runner/20261201T175603Z-1f0e52bb/report.json` 中 admission/模块/文档已通过；holder 新断言已执行至末尾，既有扫描 consumer 断言误要求 normalize/prune 后 Project/Filter 指针不变而失败。按源 pruneColumns:358–400 的 normalize/projectionFunc/restoreOriginalOutputNames 改为结构相等并单列 ExprId 保持；`runs/test-runner/20261201T175756Z-35250333/report.json` 通过上述结构/ExprId 与 holder 七状态断言，旧空 provider 错误文本断言失败；`runs/test-runner/20261201T175830Z-6b14a91a/report.json` 保留实际错误，定位 expected returned null 与现有明确 no ScanBuilder/no Scan 文本不同，断言按实际拒绝分支同步，未改产品拒绝行为。`runs/test-runner/20261201T175915Z-9b8ef307/report.json` 最终 scan consumer/完整 holder 实例和文档通过，产品同95，复用该批 admission/模块证据。

| 源行为 | 当前源码交接 |
|---|---|
| Sample/过滤 | 仅 PhysicalOperation 无过滤时下推 sample；过滤归一后将含 subquery 的部分保留在扫描之上，按实际 post-scan 结果决定残余，V2 pushedPredicates 单独保存 |
| 聚合 | CollapseProject(alwaysInline=true) 后按 canonicalized 表达式去重并记录 ordinal；完全下推还原 Project/ExprId，部分下推只接受源 Min/Max/Sum/Count/CountStar 合同，DISTINCT Sum/Count 不做部分下推 |
| AVG | 完整下推不拆；否则用实际 bound Average.evaluateExpression/SUM/COUNT 和 slots 做替换、必要 Cast、重新收集和翻译，再询问 provider 的完整下推能力 |
| Limit/Offset/TopN | 四个源 pattern 分开处理，保部分下推标记、Offset 只能穿过确定性 Project 的条件，以及 TopN 的 alias/aggregate-output 还原；limit+offset 使用定义明确的 Int32 wrap，不触发 C++ signed-overflow |
| 聚合 scan 输出 | builder.build 后读取实际 schema，先核对输出宽度，生成实际属性，再以真实原生 Cast/Alias 恢复预期类型、名字与 ExprId；不复用原表 schema 伪装结果 |
| 列裁剪 | ScanOperation 收集原 project/filters，PushDownUtils 最后 build；ProjectionOverSchema 重写嵌套字段 ordinal，底部过滤先重建，最后恢复原输出名 |

PushedDownOperators、TableSampleInfo 和 V1ScanWrapper 同包翻译，保 sortValues 必须伴随 pushedLimit 的约束、V1 handledFilters 与 pushed operators 的独立角色。V1Scan 的 SQLContext 用既有 QueryExecutionSession 适配，BaseRelation & TableScan 交集用 V1TableScanRelation 表达，返回既有 RDDNode 图；未引入 JVM Row、值 codec 或 V1 物理 reader，wrapper 默认不提供 batch 执行。现有 native SupportsRead/BATCH_READ 入口资格保持，stream/LocalScan/V1 物理消费未据此开放。

C++ 聚合 AST 由 DuckDB 实际绑定，故 V2AggregateTranslation 只承接函数身份/参数到 connector 描述的原生边界，V2ExpressionBuilder 保 Complete/无 FILTER 的源资格；ScanAggregatePushdownResolution 只提供已绑定的 AVG parts、函数重绑定及 Cast。规则自身拥有关系改写及完整/部分下推决策，不交给回调另造优化器。COUNT 的 merge SUM 等 DuckDB 宽化结果通过真实 Cast 恢复原公开类型；原生 NULL、溢出、时区和 UDF 映射仍归对应 provider，不复制 JVM 单机计算。Session 的这两个适配服务为明确可选项；当前生产 native 聚合映射/AVG provider 尚未安装，缺映射时保原 Aggregate。provider 一旦声明翻译或下推成功，就必须提供匹配绑定；错误不吞成普通优化不适用。

完整 early group 按源位置消费实际七阶段规则及同一 CollapseProject 服务，最后的 PushVariantIntoScan 亦已按源组装，见[当前 owner](#variant-scan-pushdown)；其他完整默认优化器缺口未因此消失。无新增 Task/wire、调度/提交或 AQE 权威。原 ec00d62b 保守扫描的七项历史结果不验证本次新源码。

本次实际核读固定 V2ScanRelationPushDown 全文、PushDownUtils、PushedDownOperators、TableSampleInfo、V1Scan.java、sources/interfaces.scala 中 TableScan、DataSourceStrategy.translateAggregation/translateSortOrders 及 V2ExpressionBuilder 聚合分派。测试源码核读 JDBCV2Suite 970–1003、1938–2021、2064–2115、2222–2258 的 aggregate+TopN+offset、AVG/COUNT/DISTINCT/分区与别名组合。仅源码对照，未编译、测试、新增测试或独立 review；实际 native provider、普通 PG/Worker 运行、可选优化关闭及失败/GC 组合均未验证，不登记生产下推闭合。

<a id="variant-scan-pushdown"></a>
### PushVariantIntoScan 与完整 early-scan 组装（仅源码）

按固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 PushVariantIntoScan.scala 全文翻译 VariantMetadata、RequestedVariantField、StructPath、VariantInRelation 和最终规则。ExprId → struct ordinal path → requested field ordinal 的三层映射属于当前调用 frame；路径/target type/failOnError/timeZoneId 决定请求去重和顺序，不按字段显示名字或 SQL 字符串特判。

| 源机制 | 当前源码 |
|---|---|
| 候选 | 仅真实 FileFormat::Kind::Parquet；只处理根或 struct 内的 VARIANT，数组/map 中的 VARIANT 不递归；非 NULL existence default 排除该叶子 |
| 请求收集 | foldable VariantGet、Cast、整 variant 各自记录源请求；直接使用含 variant 的父 struct 时删除其路径前缀下的候选；IsNull/IsNotNull 不请求字段 |
| Schema 改写 | 请求字段按首次出现 ordinal 生成带 __VARIANT_METADATA_KEY 的 struct；空请求用源占位 Boolean 字段；保嵌套字段名字、nullable、metadata 与 native annotations |
| 表达式改写 | 先替换根属性，再生成 GetStructField，避免重复改写；动态 VariantGet 保留表达式并从 struct 取完整 variant；NULL 检查只替换属性；受影响根用新 ExprId，公开 Project 必要时 Alias 恢复原 ID/qualifier |
| 规则边界 | 顶层 correlated Subquery 保留；typed `spark.sql.variant.pushVariantIntoScan` 为源 4.0.0/internal/default false；完整规则不主动打开配置 |

VariantMetadata 的 parser 复用[源 VariantPathParser](catalyst-expressions.md#variant-get-planning)，保非法路径 condition 与对象键/索引区分。全 variant 请求使用源 `$`/true/UTC；native VARIANT 的实际物理类型与注释从原叶子承接，不伪造另一种 variant 编码。

Spark 内置 Parquet reader 原生理解这些字段注释；本项目的格式名不能证明 DuckDB reader 已具该能力。因此 Session 的可选 VariantScanHost 必须证明实际 reader 支持投影，并提供已由原引擎求值的 existence defaults 和非 literal foldable path。无 host 或 reader 不具资格保原计划，不伪造 projected schema/读取成功。defaults 数量错误、已收集请求缺失或非法路径属于实际错误，不吞成优化不适用。原生 Cast AST 无 JVM per-node timezone 字段，此边界使用查询实际 SQLConf 时区；完整逐节点时区/类型/函数策略继续作为语义适配项，不在此复制 JVM VariantCast/Parquet reader。

SparkOptimizer.early_scan_push_down_rules 现无条件按源返回八条真实规则：SchemaPruning、GroupBasedRowLevelOperationScanPlanning、V1Writes、V2ScanRelationPushDown、V2ScanPartitioningAndOrdering、V2Writes、PruneFileSourcePartitions、PushVariantIntoScan。移除因本模块未迁移而仅允许 read profile 的组装拒绝；各规则自己的资格/缺 provider 处理保持。此组装闭合不是整个默认优化器或 PG/DML 执行闭合；InjectRuntimeFilter 规则与批次的源码后续已接入，见[运行时过滤 owner](optimizer-framework.md#runtime-filter-injection)；native backend 未装；MergeScalarSubqueries 的后续规则/批次源码已接入，见[合并 owner](optimizer-framework.md#scalar-subquery-merging)，Python 等其他默认模块及实际 provider 仍有缺口。

来源实读固定 PushVariantIntoScan.scala 全文、variantExpressions.scala 的 path/VariantGet AST 与数据类型检查、ResolveDefaultColumnsUtil 的 364–387/501–512/567–570、SparkOptimizer.scala 37–47 和 SQLConf 4757–4765。测试源实读 PushVariantIntoScanSuite 全文的 metadata、占位、嵌套、整 struct/数组/默认值/动态路径/JSON 拒绝，以及 VariantExpressionSuite 446–477/667–731 的路径和 Cast 主题；未执行。没有构建、测试、新增 tests 或独立 review。本轮尚无实际 native VariantScanHost、PG VariantGet producer/原生编译或真实 Parquet/Worker 读取证明；不据源算法/默认关闭/未命中场景登记生产能力通过。


<a id="python-evals"></a>
## PythonEvals 与四类物理 Eval

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SparkStrategies.PythonEvals 完整四分支已翻译，SparkPlanner 按源相对顺序将它放在 DataSourceV2Strategy 前，仍保实验/扩展策略优先。Arrow/Batch scalar、Batch/Arrow UDTF 分别生成对应具体物理节点，child 使用 plan_later，不由 BasicOperators 或整查询原生回退替代。

EvalPythonExec 拥有 udfs/resultAttrs/child，output=child.output++resultAttrs；EvalPythonUDTFExec 拥有 udtf/requiredChildOutput/resultAttrs/child，output=requiredChildOutput++resultAttrs；Arrow 另保 evalType。producedAttributes 仅为结果属性；使用 UnaryExecNode 的原物理属性默认值，不凭计算节点名字推导额外分布/排序保证。Member/Trace 与复制覆盖所有图字段，保表达式/输出身份和可选原生类型附件。execute 沿 SparkPlan 原 prepare/LazyTry/RDD 生命周期，child.execute 后委托原 SparkPlanRDDBackend 的两个 typed 边界，null RDD 明确失败；缺 provider 抛错，不成功返回空结果。

EvalPythonEvaluatorFactory.collectFunctions 的纯表达式机制已翻译为 frame-local input_layout：单 PythonUDF child 可形成内层→外层函数链，保最外层完整 resultId；非线性输入若仍含 PythonUDF 则明确失败。NamedArgumentExpression 去壳后分别保 name 与 value，以源 semanticEquals 在本次全部输入中顺序复用偏移，保首出现顺序和源 Int 范围；不按显示名/类型或 hash 直接去重。UDTF 使用同一参数布局规则但仅有一条函数链，源分析附件/分区索引仍由其 PythonUDTF 表达式拥有。布局只在当前 planning frame 消费，不存入无 Trace 的规划字段或 Task/RDD 原生核心。

源 scalar Eval 的原输入行与结果一对一关联、UDTF 的每输入输出组/requiredChildOutput、None 结果补 NULL、terminate 额外输出关联最后输入及 Task 完成清理，是原生 provider 必须保留的合同。实际值计算、批次与类型/Schema 验证、资源/取消/失败、内存管理与 spill 继续由 DuckDB 和既有 Task 运行时承担。未引入源 JVM InternalRow.copy、Mutable/UnsafeProjection、HybridRowQueue、Python socket/pickle/Arrow worker runner、JobArtifactSet 或 Python 进程。[PythonSQLMetrics 抽象定义](#python-sql-metrics-definition)已单独翻译，但现有 scalar Eval/UDTF 尚未组合该 trait；profiler、worker 配置及实际 Python 执行计数未安装，不把定义中的六个零指标说成实际运行指标。

物理描述、纯参数机制、策略和 typed 执行边界已接入；scalar Eval 的 NativeSparkPlanRDDBackend/closed Task 编译已按[原生 scalar owner](#native-scalar-eval)接续，但未运行验收。UDTF provider 仍沿默认明确拒绝，变行数/结束输出不能等价为普通 Project。Analyzer/原生函数资格、TABLE/多态分析及 provider 仍归[提取与类型 owner](optimizer-framework.md#python-udtf-extraction)和后续原生接线，不升级为 PG/多 Worker 已支持。

来源实读固定 SparkStrategies.scala:848–862、SparkPlanner.scala:31–59；[EvalPythonExec.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/python/EvalPythonExec.scala)、EvalPythonEvaluatorFactory.scala、EvalPythonUDTFExec.scala 及 BatchEvalPythonExec/ArrowEvalPythonExec/BatchEvalPythonUDTFExec/ArrowEvalPythonUDTFExec 全文，区分节点/表达式机制与依赖 Python runner 的计算边界。本项目实读 SparkPlan/UnaryExecNode、RDD backend、NativeNarrow/Project 编译与函数恢复路径。测试源码依据为已读固定 ExtractPythonUDFsSuite 的物理节点合并/分批、确定性/非确定性、Limit/剪枝案例，以及 PythonUDTFSuite:121–177 的基础/Lateral/相关/Arrow/非确定性案例；未运行上游或本项目测试。按用户要求未编译、测试、新增 tests 或独立 review；没有生产执行或 collector 验证证据。


<a id="native-scalar-eval"></a>
## Scalar Eval 的原生 RDD 与 Task 计算边界

已把 BatchEvalPythonExec/ArrowEvalPythonExec 的 scalar 形状接入 NativeSparkPlanRDDBackend.eval_python → 原 NativeNarrowPlanningRDD → closed native Task 编译链，来源仍为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 EvalPythonExec/EvalPythonEvaluatorFactory。只承接通过实际 NativeScalarFunction 绑定的计算；不生成 Python 进程、不解释 Python 字节码、不把 UDTF 按 scalar 行数处理。新实现未编译/测试/review，源码接线不是 PG/多 Worker 运行验收。

`scalar_eval.hpp/.cpp` 拥有必要的原生计算适配。is_native_projection 只识别既有 Project 和两种具体 scalar Eval；native_project_view 是临时元数据视图，列为原 child 属性后接 Alias(原 PythonUDF, 原 resultAttrs)，完整保 name/ExprId/qualifier/metadata/NULL/type annotations，并按结构核对公开输出。它既不执行也不替换 RDD.region；narrow RDD 仍 clone/封存原 Eval，实际父 RDD、Context/Services、分区依赖、结果绑定及失败缓存保持原 owner。只在确需列来源/排序映射或 Task 编译时构建视图，普通角色检查不分配代理。

沿原 NativeNarrow、source/Shuffle/Join/聚合/Union/Coalesce/Window/Expand 输入发现与限定父域、Task provenance/LocalStepKind、列映射和 region 编译的投影角色识别已经成批承接 scalar Eval。已有确定性、同 query/Context/Services、排序/分布、缓存/checkpoint、合法 child/output 与 native identity 限制保留，不因增加一种投影形状放宽。Eval 原物理节点不额外宣称保序/分布，原生核仍消费实际父输入与封闭 Task region。LocalStepKind 复用既有 Project 计算种类，不增加 wire 消息或 Stage。

Task 内按源 input_layout 建立三个原生计算层次：先把所有输入参数计算成列（保 source semanticEquals 复用与非确定性 occurrence）；再逐函数链按内层→外层追加实际 native scalar 调用，每次只引用已有列；最后投影为原 child 列和每条链的最终结果。每层使用同一个 Task TableIndex allocator 取得新 index，保原碰撞校验，不从函数/ExprId 派生索引。临时参数与中间列留在该 DuckDB LogicalOperator 树内部，不增加 Task I/O、Shuffle 物化、行缓冲队列或单值 Vector。避免把参数 AST 复制进每个函数引用而重复执行 volatile 参数。普通 CatalystExpressionCompiler 仍不编译未提取的 PythonUDF；编译许可不会外溢到普通 Project/Filter 或常量求值。

资格检查要求 scalar 类型属于源四项、UDF 与 resultAttrs 数量/实际类型/nullable/附件匹配，function 的实际输入/结果 AnnotatedType 和声明的 udfDeterministic 一致，输入已解析。实际函数沿原 restore_native_scalar_function 的固定 build/version/environment 校验恢复；内层函数输出是下一层单一输入，函数槽位/类型和公开结果分别核验。当前只接受真实 eager BoundFunctionExpression，且每个参数均被实际绑定使用；若 type-only binder 产生 literal/rewrite 或丢弃参数则明确拒绝，避免优化掉源要求预先求值的输入。NamedArgumentExpression 尚无合格的 native 参数重排映射，明确拒绝，不能按同类型位置猜测 kwargs。新增 DuckDB 函数仍通过已有 native 注册/绑定入口生成真实定义，不按显示名字造函数。

值计算、volatile/throw/null 行为、向量化、优化、内存与 spill 沿 DuckDB；现存父域对非确定性 Project 的限制同样作用于 Eval，不声明所有父域/函数均已支持。Scalar 的一输入一结果由 native projection 形状承接，原 Task 取消、失败与结果发布机制没有第二份权威。UDF Python-specific profiler/worker 配置未复制，实际 SQL 可达映射、Arrow101 UDT 分类插件、复杂语义/UDF 映射和所有运行验证仍未闭合。UDTF provider/变行数/terminate 继续作为独立完整模块推进。

来源依据：已读固定 EvalPythonExec/EvalPythonEvaluatorFactory 的 input projection、chain/参数偏移与 child execute；本项目 NativeNarrow 父域/分区/身份、region 编译、原生函数 snapshot 恢复、列来源与已有 Project 编译路径。计算核据固定 DuckDB2.0.0（scripts/bootstrap_duckdb.py VERSION）现有依赖源码 bound_function_expression.cpp 的 IsVolatile/IsConsistent/IsFoldable/CanThrow，cse_optimizer.cpp 的 volatile 排除及 BoundFunctionExpression 结构；本轮只读现存 source fixture，不改依赖。测试源码读固定 Spark ExtractPythonUDFsSuite 的链/类型分批/非确定性主题及 DuckDB test_cse.test 基本案例、remove_redundant_order_keys_side_effects.test 的异常/side-effect 主题，仅用于来源理解，未执行。实际 Source→EP、优化开关、volatile/异常/取消、collector 和多 Worker 证据均未取得。

CollectMetrics 的物理翻译、原生状态资格与 Task103 完成回执见[指标包合同](spark-aqe.md#collect-metrics-translation-design)。本包实现/断言已写入，未编译或运行验证；保持原业务输出、Shuffle 和 Attempt 选择合同。

<a id="multi-result-definition"></a>
## MultiResultExec 定义与执行边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/MultiResultExec.scala`。
[MultiResultExec](../../modules/query/execution/include/lemo/execution/multi_result_exec.hpp)直接继承 SparkPlan，保存有序 children；输出为空或最后一个 child 的原输出，不合并前面 child 的 Schema，不去重重复列槽。C++ 的受管字段、Trace、显式复制/相等接口承接 Scala case class 的树合同，没有新增中间 PP 类型。

[执行体](../../modules/query/execution/src/multi_result_exec.cpp)直接返回最后一个 child 的执行 RDD，空 children 由当前后端的 EmptyRelation 生成零分区原生 RDD。所有 child 的准备仍归 SparkPlan.prepare；本节点只执行最后一个 child。SQL scripting 与默认生产策略仍未接入。

[现有 SparkPlan 夹具](../../modules/query/execution/tests/spark_plan_test.cpp)补充空/非空输出、末节点重复槽及类型/NULL/ExprId 保持、子节点替换、clone、非法空 child、只执行末 child 及没有后端时拒绝空执行。上游 `SqlScriptingExecutionSuite` 已读结果收集和空结果场景，属于脚本运行行为，不能作为本节点的直接定义测试；本轮定义断言直接依据上述 MultiResultExec.scala。定义断言的运行结果与脚本执行验收分别判断，不据本节点的定义翻译宣称脚本或节点执行能力已完成。

<a id="explain-only-definition"></a>
## ExplainOnlySparkPlan 定义与不可执行合同

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ExplainOnlySparkPlan.scala`。
[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/explain_only_spark_plan.hpp)直接采用 `LeafLike<SparkPlan>`，对应源 SparkPlan + LeafLike 组合；不增加 LeafExecNode 的继承关系。唯一计划参数 `to_explain` 是受管 LP 字段，不是 PP child、普通表达式字段或结果 Schema。output 始终为空，simple_string 原样传递 max_fields 给该 LP；显式复制/相等/hash 处理该参数，Trace 保留其寿命。

[执行体](../../modules/query/execution/src/datasources/v2/explain_only_spark_plan.cpp)无条件抛出不可执行错误，与源 doExecute 的拒绝合同一致；这不是等待实现的业务计算路径。当前未接入 DataSourceV2Strategy 选择或 PG 展示入口，不能由节点定义推导所有 catalog 命令的 EXPLAIN 已支持。相关调用与渲染测试范围以固定 `DataSourceV2Strategy.scala`、`ExplainSuite.scala` 为导航，不把源 explain 测试当作本项目运行证据。

[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖非空 LP 下的空输出、无 PP child、max_fields 透传、clone/相等/hash、不同 LP 不等及执行恒拒绝。本次按用户要求不编译、不运行 C++ 断言；定义翻译与运行验证分别记录，OPERATOR-ExplainOnlySparkPlan 的具体命令接入范围保持开放。

<a id="attach-distributed-sequence-definition"></a>
## AttachDistributedSequenceExec 定义与执行边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/python/AttachDistributedSequenceExec.scala`。
[定义](../../modules/query/execution/include/lemo/execution/python/attach_distributed_sequence_exec.hpp)直接继承 UnaryExecNode；sequence_attr 与 child 对应源构造参数，output 对应源 val，在构造时保存序号列及 child 的全部有序输出槽。produced_attributes 仅序号列，普通表达式字段仅该属性；output_partitioning 透传 child，output_ordering 保持源未声明状态，不因 child 已排序而声称保序。复制子节点/表达式时重建派生输出，clone 不复制源 transient cached RDD。

源 `cached` 以受管 PlanningRDD 槽保留并 Trace；[执行体](../../modules/query/execution/src/python/attach_distributed_sequence_exec.cpp)明确 mock，不执行 child、不伪造序号，也不会取得缓存。cleanup_resources 在未取得缓存的状态继续传递 child cleanup；真实 persist/localCheckpoint/unpersist、缓存配置与全局 zipWithIndex 未移植。simple_string 保留源输出截断和 Index 文本布局，截断数量依据固定 SQL API `catalyst/util/StringUtils.scala`；属性文本沿当前 C++ 诊断表示，不在本节点新建源 helper 的全局一次性日志状态。

[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖新增首列、重复 child 输出槽、自产属性与 references、Single/Unknown 分区传递、排序不透传、子节点替换、clone、零/单字段诊断及 mock 下的 child cleanup。已读固定 DataFrameSuite 的 SPARK-36338（多分区唯一序号和 take），该执行行为不由定义断言证明。当前未接 PythonEvals/SQL intrinsic 的生产选择或原生 Task 消费；用户要求不编译，新增 C++ 断言未运行，父项执行与接入范围保持开放。

<a id="row-to-columnar-definition"></a>
## RowToColumnarTransition / RowToColumnarExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/Columnar.scala:426–487`。
[定义](../../modules/query/execution/include/lemo/execution/columnar.hpp)保留两个独立类型：RowToColumnarTransition 是继承 UnaryExecNode 的无状态标记抽象，不自行增加列式能力或属性透传；RowToColumnarExec 继承该标记，唯一构造参数为 child。具体节点原样透传输出槽、分区及顺序，supports_columnar 返回 true；supports_row_based 沿 SparkPlan 的反值默认合同返回 false，不因为保留 row 执行入口而改成 true。

[执行入口](../../modules/query/execution/src/columnar.cpp)已接源 `doExecute` 的 child 普通执行委托。广播使用 Lemo 现有的认证 payload 委托，保留原载荷；两条路径均复用 child 的执行缓存和错误处理。实际行转列入口和转换指标仍显式拒绝，当前业务链继续使用原生批次。

[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖标记继承/抽象性、列式/行式能力、重复槽及类型/NULL/身份保持、分区和顺序透传、child 替换与 clone、无自产属性，以及普通/广播委托和未接转换时不触发 child 列式执行。已读固定 ColumnarRulesSuite 的转换标记/模式和 RowToColumnConverterSuite 的本地转换测试；这些源运行场景尚未移植。用户要求不编译，新增断言未运行；未接入 ApplyColumnarRulesAndInsertTransitions、生产准备或 Worker 执行，OPERATOR-RowToColumnarExec 的真实转换等价问题保持开放。

<a id="describe-table-definition"></a>
## DescribeTableExec 定义与运行边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DescribeTableExec.scala`。
[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/describe_table_exec.hpp)直接继承 LeafV2CommandExec，三个计划参数为原样保存的 output、受管 Table 引用和 is_extended。Session 是现有 V2CommandExec 已有的运行上下文依赖，通过工厂显式传入，不另存为本节点参数，也不参与本节点的结构相等/hash。output 属性同时是源普通表达式字段；produced_attributes 沿命令基类声明所有输出，references 排除自产属性，不把 Table 元信息当作物理 child。复制/输出表达式改写保留实际表引用和 extended 标记；表的默认引用身份不由显示名替代。

[run](../../modules/query/execution/src/datasources/v2/describe_table_exec.cpp)明确 mock，不读取 schema、partitioning、properties、扫描统计或生成伪造描述行。源 addSchema/addPartitioning/addClustering 及 extended 下的 addMetadataColumns/addTableDetails/addTableStats 等运行行为仍未移植；诊断沿当前 C++ 输出属性及 Table.name 表示，不声明 JVM Table.toString 文本一致。既有 CLI/metadata describe 能力继续按其原 owner 维护，不由本类定义证明 Spark V2 DESCRIBE 已接入。

[命令夹具](../../modules/query/execution/tests/command_exec_test.cpp)补充输出槽/类型/NULL/ExprId、表与标记保持、clone/相等/hash、同名不同表、输出表达式改写及 mock 不读 schema 的断言。固定上游 V2 DescribeTableSuite / DescribeTableSuiteBase 的普通及 extended 元数据行场景作为剩余运行验收依据，未执行。用户要求不编译，新增 C++ 断言未运行；生产策略选择、真实元数据内容和行格式验收保持开放。

<a id="describe-column-definition"></a>
## DescribeColumnExec 定义与运行边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DescribeColumnExec.scala`。
[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/describe_column_exec.hpp)直接继承 LeafV2CommandExec，保存源顺序的四个参数：output、column、is_extended、table。Session 沿现有 V2 命令基类注入，不参与本节点参数相等/hash。Table 为受管引用，输出列槽保留原顺序与重复；目标 column 是独立 Attribute，不替换成字符串、Schema 序号或另一份输出关系。

普通表达式字段按 output 后接 column 展平，复制/表达式替换按原边界重建；目标仍须为 Attribute。produced_attributes 沿源 V2CommandExec 仅声明结果 output；与结果不同 ExprId 的目标列因此仍出现在 references 中，不能为满足叶节点直觉而清空它。clone、相等/hash 与 Trace 保留目标、表及 extended，实际表身份不以同名推断。

[run](../../modules/query/execution/src/datasources/v2/describe_column_exec.cpp)明确 mock，不计算 col_name/data_type/comment 或 extended 统计行，也不调用 catalog reader/scan。固定 DataSourceV2Strategy 仅将已解析 Attribute 交给本节点，嵌套非 Attribute 分支由源策略拒绝；当前未接入该策略。固定 V2 DescribeTableSuite 的列不存在、大小写及 extended 列描述场景已读但未运行，不据既有 metadata describe 接口声称这些源场景通过。

[命令夹具](../../modules/query/execution/tests/command_exec_test.cpp)新增输出与目标身份/类型/NULL、references/自产属性、clone、仅目标字段重写、标记/目标/表参与相等、非法输入及 mock 不读取 schema 的断言。诊断使用当前 C++ 属性与表名表示，未承诺 JVM Table.toString 一致。用户要求不编译，新增 C++ 断言未运行，真实元数据行、统计及生产选择范围保持开放。

<a id="show-table-properties-definition"></a>
## ShowTablePropertiesExec 定义与运行边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/ShowTablePropertiesExec.scala`。
[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/show_table_properties_exec.hpp)直接继承 LeafV2CommandExec，四个源参数依次是 output、catalog_table、table_name、property_key。实际 Table 由受管引用保存，与用于消息的 table_name 独立；可选键以 optional<string> 保留 None、Some(空字符串)、Some(非空键) 的区分，不进行大小写或空值归一化。Session 沿已有基类作为运行依赖注入，不新增为本节点参数。

普通表达式字段只有 output，沿 V2 命令基类声明自产输出；复制与输出表达式改写不覆盖表、名称或可选键，表的实际引用身份不由显示名推断。结构相等/hash 包含四个源参数，optional 的存在状态也参与其中。诊断沿当前 C++ 属性和 Table.name 表示，未承诺 JVM Table.toString 一致。

[run](../../modules/query/execution/src/datasources/v2/show_table_properties_exec.cpp)明确 mock，不读取 properties，不脱敏或过滤保留属性，不按键排序，也不生成缺键消息或一列/两列结果。上述行为及 DataSourceV2Strategy 的生产选择仍未接入；已有 metadata properties 读取底座不等于这个节点的具体源结果已实现。

[命令夹具](../../modules/query/execution/tests/command_exec_test.cpp)补充重复输出槽、独立表名、可选键三态、一列/两列输出原样保持、clone、名称/表身份参与相等、仅输出字段改写与 mock 不读 schema/properties 的断言。固定源 ShowTblProperties 的基础及 V2 场景作为后续运行依据，未执行；本次遵循用户要求不编译，新增 C++ 断言未运行，父项运行范围保持开放。

<a id="drop-namespace-definition"></a>
### DropNamespaceExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DropNamespaceExec.scala`、`DataSourceV2Strategy.scala` 的 `DropNamespace(ResolvedNamespace(...), ifExists, cascade)` 分派、`CatalogPlugin.java`，以及 `DropNamespaceParserSuite`、共享 `DropNamespaceSuiteBase` 和 V2 `DropNamespaceSuite`。源码节点直接继承 `LeafV2CommandExec`，case-class 参数依次为 `catalog: CatalogPlugin`、`namespace: Seq[String]`、`ifExists: Boolean`、`cascade: Boolean`，均无默认值。`output` 是空序列；其余空 children、自产属性、命令结果缓存与执行入口沿既有基类。

C++ [节点定义](../../modules/query/execution/include/lemo/execution/datasources/v2/drop_namespace_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/drop_namespace_exec.cpp)保留这四个参数。`namespace_parts()` 对应源码 `namespace`（`namespace` 为 C++ 关键字），用有序字符串序列保存各段，保留大小写、重复和段内的点，不拼接或重新解析。catalog 保存受管 `CatalogPlugin` 引用，不收窄为 `SupportsNamespaces`：源码只在 `run` 内通过 `asNamespaceCatalog` 检查能力。复制保留 catalog 身份及原参数；结构相等/hash 包含四字段、catalog 以对象身份比较。无表达式字段，不把 namespace 字符串当作表达式；Trace 覆盖 catalog 和继承的 Session/命令状态。C++ factory 显式接收既有 Session，它是运行环境，不加入源四参数的结构相等/hash。与相邻节点相同，catalog 诊断采用 `name()`，不承诺 JVM 对象 `toString` 或 JSON 字节一致。

运行时验证 SupportsNamespaces，按存在性委托 drop_namespace 并保留 cascade；缺失按 IF EXISTS 决定正常空结果或带目录名的结构化错误。Provider 的非空或其它失败直接传播。生产分派仍待接。 [现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)已补对应委托、缺失或结果复用断言，未编译或运行。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)以固定源四参数及 parser 的独立布尔开关为依据，覆盖通用而无 namespace 能力的 catalog、namespace 段边界/顺序/重复、空序列、四种 flag 组合、空输出/表达式、clone、相等/hash、表达式遍历、空 catalog 拒绝，以及 mock 不调用 catalog。按用户要求未编译，也未运行这些 C++ 断言；静态检查与独立源码审查不代表删除命令运行支持。

<a id="alter-namespace-set-properties-definition"></a>
### AlterNamespaceSetPropertiesExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AlterNamespaceSetPropertiesExec.scala`、`DataSourceV2Strategy.scala` 的 SetNamespaceProperties/SetNamespaceLocation/CommentOnNamespace 分支、connector `SupportsNamespaces.java` 的 alterNamespace 合同与 `NamespaceChange.java` 的 setProperty，以及 parser、共享 base、V2 `AlterNamespaceSetPropertiesSuite`。节点直接继承 `LeafV2CommandExec`，三个 case-class 参数依次为 `catalog: SupportsNamespaces`、`namespace: Seq[String]`、`props: Map[String, String]`，均无默认值；output 为空。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/alter_namespace_set_properties_exec.hpp)与[实现](../../modules/query/execution/src/datasources/v2/alter_namespace_set_properties_exec.cpp)保留这三个字段，`namespace_parts()` 对应 C++ 关键字 `namespace`。namespace 保留有序段、大小写、重复及段内点；props 用既有标准字符串 map 保存键值，不采用 CaseInsensitiveStringMap，不添加 parser 的缺值/保留键校验。map 按键值比较，结构相等/hash 与插入顺序无关；不承诺 Scala Map 的迭代或诊断顺序。复制保留 catalog 对象身份及 namespace/map；无表达式字段，Trace 覆盖 catalog 和继承状态。Session 为既有运行环境，不进入源三参数的结构相等/hash。

项目既有 SupportsNamespaces 以 cppgc 官方 mixin 表达 connector 能力（具体 catalog 同时实现 CatalogPlugin），本节点直接保存该能力的受管引用，借现有 heap 的 canonical identity 及 mixin Trace 保持同一对象，不增加 catalog 镜像字段。原生诊断通过同对象 cross-cast 读取 CatalogPlugin.name，能力单独出现时使用 SupportsNamespaces 类型标记；不承诺 JVM catalog.toString/JSON 字节一致，也不修改 connector 的既有继承表示。

已接既有 SupportsNamespaces provider：每个属性生成一个 SetProperty 描述，按原 namespace 提交；空 map 同样委托，异常传播。生产增量目录 provider 和默认策略仍待接。 已补完成结果复用与委托断言，未编译、未运行。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)依据源参数、parser 多段 namespace/map 和 base suite 保留未指定键的增量语义，检查 capability/canonical identity、空输出/表达式、namespace 原值、大小写不同键/空值、外部 map 修改不影响节点、插入顺序无关的相等/hash、clone、各字段差异与空集合。mock 断言只检查明确拒绝且不调用 catalog，不声称验证了增量更新。按用户要求未编译，亦未运行 C++ 断言；静态检查与源码审查不构成真实属性修改验收。

<a id="create-namespace-definition"></a>
### CreateNamespaceExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CreateNamespaceExec.scala`、`DataSourceV2Strategy.scala` CreateNamespace 分支，以及 parser、共享 base、V2 `CreateNamespaceSuite`。沿用已核对的 `SupportsNamespaces.java` 创建合同。节点直接继承 `LeafV2CommandExec`，case-class 参数依次为 `catalog: SupportsNamespaces`、`namespace: Seq[String]`、`ifNotExists: Boolean`、`private var properties: Map[String, String]`，均无默认值；output 为空。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/create_namespace_exec.hpp)与[实现](../../modules/query/execution/src/datasources/v2/create_namespace_exec.cpp)保留四字段：catalog 是既有 cppgc namespace 能力引用；`namespace_parts()` 对应 C++ 关键字 namespace，保留有序段而不拼接或拆分；`if_not_exists()` 对应布尔字段。properties 使用单独的私有 mutable PlanningFields 存储，保留源 private var 的可见性与内部可变性，不增加公开 getter/setter；它仍参与 case-class 的复制、结构相等及 hash。map 按值保存且区分键大小写，外部输入 map 修改不影响节点，插入顺序不影响相等/hash。构造不注入 owner、不改写 location、不增加 parser 的保留键或空 namespace 检查。Trace 同时覆盖 catalog、私有 properties 和继承状态。

复制保留全部源参数和 catalog 的 canonical identity；无表达式字段。Session 沿既有基类显式传入，作为运行环境不进入源四参数的结构 key。connector mixin 与诊断适配沿[相邻 namespace 定义](#alter-namespace-set-properties-definition)的既有表示：catalog name 或能力类型标记用于原生诊断，不保证 JVM toString/JSON 字节或 map 迭代顺序一致。

执行先查存在性，不存在时以当前用户覆盖传入的 owner 后委托原能力接口。只有 `IF NOT EXISTS` 会忽略结构化 `SCHEMA_ALREADY_EXISTS` 并发冲突，其它异常直接传播；尚未接源 Spark 的并发冲突警告。新增断言覆盖 owner、大小写属性、预先存在、竞争失败和已缓存成功结果，未编译或运行。实际多级 namespace、生产 provider 和策略仍待接。

[断言](../../modules/query/execution/tests/command_exec_test.cpp)保留原字段、身份和复制检查，新增真实调用顺序与冲突场景的源码检查。

<a id="describe-namespace-definition"></a>
### DescribeNamespaceExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DescribeNamespaceExec.scala`、`DataSourceV2Strategy.scala` DescribeNamespace 分派，以及 `DescribeNamespaceParserSuite`、共享 base 与 V2 `DescribeNamespaceSuite`。直接继承 `LeafV2CommandExec`，四个 case-class 参数依次为 `output: Seq[Attribute]`、`catalog: SupportsNamespaces`、`namespace: Seq[String]`、`isExtended: Boolean`，均无默认值。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/describe_namespace_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/describe_namespace_exec.cpp)保留这四字段。output 使用受管 Attribute 有序引用，不重建 schema；保留重复槽、顺序、列名、类型、nullable 及身份。它按既有 QueryPlan 合同参与表达式映射，重写只接受 Attribute；其它字段不进入表达式集合。produced_attributes 沿 V2 基类为 output_set，输出表达式不被误认为外部输入引用。catalog 是既有 cppgc namespace 能力引用，namespace_parts 对应 C++ 关键字 namespace，保留各段边界/顺序/大小写。结构相等/hash 包含四字段，catalog 按 canonical identity；clone/表达式复制保留非表达式字段和 Session。Trace 覆盖输出 Attribute、catalog 和继承状态；Session 是运行环境，不纳入源四字段结构 key。

原生 connector mixin 及 catalog.name/能力类型标记的诊断适配沿[相邻定义](#alter-namespace-set-properties-definition)；不声明 JVM 字符串或 JSON 字节一致。source output 来自策略传入，因此 legacy/new 命令输出名称在本节点中原样保存，未新增配置推断、输出列数或 namespace 空序列校验。

执行体明确 mock：不读取 loadNamespaceMetadata、不生成 Catalog Name/Namespace Name/保留属性行，不处理 EXTENDED 普通属性的保留键排除、脱敏、排序或字符串格式，亦不产生缺失 namespace 的错误结果。生产策略尚未接入。既有 MetadataClient.describe_namespace/CLI 属性查询底座仍独立，不能据此宣称本 PP 的行 schema、extended、多级 namespace 或完整属性权限展示已实现。读取的 V2 suite 中行顺序/脱敏结果、legacy schema、派生列 metadata 场景仅作为后续运行验收依据，本次不执行。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)以源参数、parser 的多段与带点单段差异及源 suite 的 legacy schema 为依据，覆盖四字段、空 leaf、重复 output 槽、表达式/自产属性/引用、clone、相等/hash、输出重写、legacy 列名保留、空序列及 mock 不调用 catalog。按用户要求未编译，亦未运行 C++ 断言；静态检查与源码审查不构成元信息查询或脱敏运行验收。

<a id="refresh-table-definition"></a>
### RefreshTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `RefreshTableExec.scala`、`DataSourceV2Strategy.scala` RefreshTable 分派及 recacheTable 闭包、`TableCatalog.java` invalidateTable 合同、SQL API `Identifier.java/IdentifierImpl.java`，以及 `DataSourceV2SQLSuite` 的 v2 REFRESH、临时视图优先、引用表缓存与目标表 recache 场景。另核对该 commit 的 pom 固定 Scala 2.13.16，并读取其 `scala.Function0` 定义。StrategySuite 查无独立 RefreshTable 场景，不以它宣称覆盖。

节点直接继承 `LeafV2CommandExec`，三个 case-class 参数依次为 `catalog: TableCatalog`、`ident: Identifier`、`refreshCache: () => Unit`，均无默认值；output 为空。C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/refresh_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/refresh_table_exec.cpp)保留三字段，namespace/name 留在 Identifier 值内，不用拼接表名替代标识符。catalog 以既有 cppgc TableCatalog mixin 引用存储；Identifier 沿既有 QualifiedNative 元数据资格化路径，按标准 IdentifierImpl 的 namespace/name 值 equals/hash 比较，保留分段与大小写。该既有路径仅允许固定 IdentifierImpl 并复制到自有存储，不开放任意自定义宿主 Identifier 或 JVM 可变数组别名；未在本次扩展这一资格边界。

[UnitFunction0](../../modules/query/execution/include/lemo/execution/unit_function0.hpp)只是 Scala Function0[Unit] 的 C++ 受管函数值表示，不继承 SparkPlan，不是额外 PP。保留无参 apply/void 返回及默认 `<function0>` 字符串，不引入 JVM 的 specialization/bridge 方法。具体回调通过自己的 Trace 持有捕获对象；节点保存受管 Member，结构相等/hash 按函数对象身份，不比较捕获内容，也不用无追踪的 std::function 保存规划图。clone 保留同一回调与 catalog 身份，Identifier 按既有资格化规则复制等值元数据。无表达式字段，Trace 覆盖 catalog、callback 和继承状态；Session 不是源三参数结构 key。原生 catalog.name/能力标记及 Identifier 字符串沿现有适配，不保证 JVM JSON 或字符串字节一致。

执行先通过既有 TableCatalog 失效表标识，再触发缓存刷新回调；任一步抛错均传播，V2CommandExec 仅缓存成功结果。已补正常执行和重复读取断言，未编译、未运行。生产单表失效／recache provider 和分派仍待接。

[现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)保留标识符分段、空依赖和对象身份覆盖，新增失效与刷新各执行一次、重复读取复用成功结果的断言。provider 失败、GC 和实际缓存刷新仍待验。

<a id="drop-table-definition"></a>
### DropTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DropTableExec.scala`、`DataSourceV2Strategy.scala` DropTable 分派与 uncache 闭包、`TableCatalog.java` tableExists/dropTable/purgeTable 合同，以及 parser、共享 base 与 V2 `DropTableSuite`。直接继承 `LeafV2CommandExec`，五个 case-class 参数依次为 `catalog: TableCatalog`、`ident: Identifier`、`ifExists: Boolean`、`purge: Boolean`、`invalidateCache: () => Unit`，均无默认值。output 为空；本节点的 `run` 源码为公开 override，C++ 也保留公开可见性，不套用相邻节点 protected run。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/drop_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/drop_table_exec.cpp)保留五字段和两个独立布尔参数。catalog 使用既有 TableCatalog mixin 受管引用；Identifier 借[相邻定义](#refresh-table-definition)的既有资格化表示保留 namespace/name 值，不扩大固定 IdentifierImpl 资格化边界；回调使用已翻译的 UnitFunction0，保留捕获 Trace 与对象身份。结构相等/hash 包含所有五参数，catalog/callback 按 canonical identity，Identifier 按值。clone 保留同一 callback/catalog 及等值 Identifier，两个 flag 不归一化；无表达式字段，produced/output/reference 为空。Trace 覆盖 catalog、callback 和继承 Session；Session 为运行环境，不纳入源五参数结构 key。原生诊断适配与既有 Identifier 复制边界沿相邻 owner，不宣称 JVM 字节等同。

已接表存在性检查、缓存失效、独立 drop/purge 分派及缺表错误。空成功结果由原节点缓存，实际 provider 和生产策略仍待接。 [现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)已补对应委托、缺失或结果复用断言，未编译或运行。

既有 PG drop_utility 的权限/锁、稳定 table/mapping 身份、RESTRICT、prepare/commit 与未知结果恢复，以及 metadata retain/purge RPC 仍是独立底座。PG 首域的 missing_ok/cascade/multi-target 和源 Spark 缓存/purge 差异未消失，未以此定义替换原生产链路或开放更广删除范围。原生历史引用/持有安全仍归 metadata owner；源 DropTable 定义不授权绕过这些保护。生产 Spark 命令分派尚未接。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)依据源五参数、parser 四个 flag 组合和源公开 run，覆盖公开访问的编译期断言、标识符值/分段、catalog/回调身份、五字段 clone/相等/hash、空输出/表达式、空依赖拒绝、四种 flag 的直接 run mock 及 execute_collect mock 不调用 catalog/回调。按用户要求未编译，亦未运行 C++ 断言；未验证表删除、purge、缓存失效、缺表/IF EXISTS 或失败恢复。

<a id="truncate-table-definition"></a>
### TruncateTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TruncateTableExec.scala`、connector `TruncatableTable.java`，以及 `DataSourceV2Strategy.scala` 的 TruncateTable/恒真 DELETE 分派；读取 parser、共享 base 与 V2 `TruncateTableSuite` 的全表、缓存及相邻 partition 边界。节点直接继承 `LeafV2CommandExec`，两个 case-class 参数依次为 `table: TruncatableTable`、`refreshCache: () => Unit`，均无默认值；output 为空，run 是 protected override。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/truncate_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/truncate_table_exec.cpp)直接保存既有 cppgc TruncatableTable 能力引用和已翻译的 UnitFunction0 回调，不用普通 Table 或表名替换能力字段，也不增加新的 PP 基类。两字段按 canonical identity 参与结构相等/hash，clone 保留同一 table 与 callback 及继承 Session。无表达式字段，空 output/produced/reference 沿基类合同；Trace 覆盖 table、callback 和继承状态。Session 作为运行环境不纳入源两参数结构 key。connector mixin 与回调捕获的既有 C++ 表示沿[回调 owner](#refresh-table-definition)；诊断通过同对象 Table.name 或能力标记展示，不承诺 JVM 字符串/JSON 字节等同。

节点通过 TruncatableTable 调用清空，返回 true 时刷新缓存，返回 false 时仍交付空结果。异常传播，成功结果由原 V2CommandExec 缓存。已补 true／false 及复用断言，未编译、未运行。真实 provider 的原子清空合同仍由表实现负责。

既有受管写入/overwrite、表身份和事务底座仍独立。PG utility_guard 对 TruncateStmt 的拒绝、Spark COMMAND 门禁未变；没有因此开放真实清空表入口。合法空表 publication、读持有、未知结果与恢复仍需沿原 metadata/提交 owner 落实，不在此定义中直接删除文件。TruncatePartition 及其 partition 管理能力为另一个源节点，本次未合并或实现；读取对应 suite 仅界定边界。源恒真 DELETE 的策略分支尚未接入此节点。

[现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)保留能力引用、对象身份及空依赖覆盖，新增 true／false 两分支和重复读取复用成功结果的断言。实际表提交、缓存失效和故障恢复仍待验。

<a id="set-catalog-and-namespace-definition"></a>
### SetCatalogAndNamespaceExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SetCatalogAndNamespaceExec.scala`、`DataSourceV2Strategy.scala` 的 SetCatalogAndNamespace 分派、connector `CatalogManager.scala` setter，以及 `CatalogManagerSuite` 切 catalog 重置 namespace/设置 namespace 与 `DataSourceV2SQLSuite` USE 场景。节点直接继承 `LeafV2CommandExec`，三个 case-class 参数依次为 `catalogManager: CatalogManager`、`catalogName: Option[String]`、`namespace: Option[Seq[String]]`，均无默认值；output 为空，run 为 protected override。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/set_catalog_and_namespace_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/set_catalog_and_namespace_exec.cpp)保留三字段。manager 为既有受管 CatalogManager 引用，catalog_name 是 optional 字符串，namespace_parts 对应 C++ 关键字 namespace 的 optional 有序字符串序列。不折叠 None/Some(空字符串)/Some(空序列)，不重建默认 catalog 或 namespace；序列保留大小写、重复及段内点。策略将空 ns 转为 None 是调用方行为，本节点自身保留直接传入的 Option 状态。复制/相等/hash 包含全部三参数，manager 按 canonical identity；Trace 覆盖 manager 和继承状态。无表达式字段，空 output/produced/reference 沿基类；Session 为运行环境，不加入源三参数结构 key。原生诊断用 CatalogManager 类型标记，不调用其 current_catalog/current_namespace，不承诺 JVM 对象字符串/JSON 字节相同；JSON 用 null 区分缺省与空值。

执行先处理已提供的 catalog，再处理已提供的 namespace。setter 异常直接传播，沿用 CatalogManager 的状态权威。新增断言核对顺序、空选项以及成功结果复用，未编译、未运行。

现有 CatalogManager 的重置、默认数据库和 namespace 存在性检查是独立底座；生产 BoundCatalogManager 仍拒绝对应 mutation，Spark 命令分派未接，前端 namespace 映射/会话持有仍需后续验证。metadata catalog 改名不等同会话切换，不借定义扩展该生产入口。

[现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)保留字段、标识符和复制覆盖，新增 catalog 先于 namespace、None 不调用 setter、Some 空值仍委托 setter 的断言。新增断言均未运行。

<a id="drop-index-definition"></a>
### DropIndexExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DropIndexExec.scala`、`DataSourceV2Strategy.scala` 的 DropIndex/SupportsIndex 分派、connector index 包 `SupportsIndex.java`、`TableIndex.java`，以及 Catalyst `DDLParserSuite` DROP INDEX/IF EXISTS。列属性 map 的键依据同版本 `expressions.scala` FieldReference case class。定向搜索已读的 core DDL parser/DDLSuite、DataSourceV2SQLSuite 和固定树 connector/catalog/command 中带 index 名称的测试路径，未找到运行用例；不据此断言上游不存在其它测试，也未以解析测试替代运行验证。

C++ [节点定义](../../modules/query/execution/include/lemo/execution/datasources/v2/drop_index_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/drop_index_exec.cpp)直接继承 `LeafV2CommandExec`，保留 `table: SupportsIndex`、`indexName: String`、`ignoreIfNotExists: Boolean` 三个无默认值参数；output 为空，run 为 protected override。table 是能力引用，不以普通 Table 或表名替换；index_name 保留原字符串和大小写，不在构造中增加 parser 校验。结构相等/hash 包含三参数，table 按 canonical identity；clone/Trace 保留 table 和继承 Session。无表达式字段，output/produced/reference 为空；Session 不参与源三字段结构 key。

[SupportsIndex 接口](../../modules/query/catalyst/include/lemo/catalyst/catalog/index/supports_index.hpp)沿既有 Table 能力的 cppgc mixin 表示，具体 provider 同时实现 Table；namespace `catalyst::index` 对应源 connector.catalog.index 包。保留 PROP_TYPE=`type` 以及 create_index、drop_index、index_exists、list_indexes 四个纯虚方法，不缩减成仅删除接口。create_index 的列为 NamedReference 有序输入，列属性是按 NamedReference.equals/hashCode 比较的 map，不使用 shared-pointer 地址代替 FieldReference 值语义。借用参数只在 owner 回调内有效，provider 若保留引用须放入受管 Trace 字段；不引入没有追踪的宿主闭包。

list_indexes 返回的 TableIndex 仅作源类型前向声明，本节点字段与 mock 不构造或读取它。已读取源 TableIndex 的五字段及接口，但本次未翻译其 descriptor、Java Properties 的 Object/defaults 语义或可变数组/map 别名，不把它们缩减成 string map 后宣称完成。完整索引元信息类型及 provider 是独立剩余范围，当前只交付 DropIndex PP 定义与所需能力方法声明。

执行体明确 mock，不调用 drop_index，也不预先查询 index_exists。源 run 应调用 dropIndex(indexName)，仅在 NoSuchIndexException 且 ignoreIfNotExists 为 true 时记录 warning 并忽略；其它异常或未指定忽略时应传播，不以先 exists 再 drop 改写失败时序。真实删除、错误类型/日志、生产策略及 index provider 均未实现或验证。目录/表身份和 PG 本地索引设施不构成 Worker 业务表索引能力；当前生产 TableCatalog/Metadata RPC 没有本命令消费者，存储格式/原生索引与规划消费者的实施方案仍未确定。未因定义而开放业务表索引操作。

诊断通过同对象 Table.name 或 SupportsIndex 类型标记展示，沿既有 C++ 适配，不保证 JVM 字符串/JSON 字节一致。[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)依据源参数、parser 的忽略 flag 和 FieldReference 值合同，覆盖三字段、空 leaf/output/表达式、clone、相等/hash、大小写/flag/同名不同 table、空依赖、mock 不调用四类 provider 方法，以及列属性 map 的等值键与段边界。按用户要求未编译，亦未运行 C++ 断言；GC/Session、真实索引操作/异常和返回 descriptor 均未验证。

<a id="create-index-definition"></a>
### CreateIndexExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CreateIndexExec.scala`、`DataSourceV2Strategy.scala` 的 CreateIndex/FieldReference 分派、`SupportsIndex.java` createIndex 合同、`expressions.scala` 的 NamedReference/FieldReference 值表示，以及 Catalyst `DDLParserSuite` CREATE INDEX/IF NOT EXISTS/列 OPTIONS/表级 OPTIONS。运行测试的已搜索范围与未找到的证据边界沿[DropIndex owner](#drop-index-definition)，不把解析测试当作 index provider 验收。

C++ [定义](../../modules/query/execution/include/lemo/execution/datasources/v2/create_index_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/create_index_exec.cpp)直接继承 `LeafV2CommandExec`，六个源参数依次为 `table: SupportsIndex`、`indexName: String`、`indexType: String`、`ignoreIfExists: Boolean`、`columns: Seq[(NamedReference, Map[String, String])]`、`properties: Map[String, String]`，均无默认值。output 为空，run 为 protected override；Session 是继承运行环境，不加入源六字段结构 key。

columns 用有序 pair 序列保存，每个 NamedReference 为受管 Member，列属性为区分大小写的字符串 map；保留重复列、每次出现的属性及顺序，不在构造中转成 SupportsIndex 的列属性 map。properties 同样按值保存，不采用 CaseInsensitiveStringMap；非空 index_type 与原 properties[type] 可以同时保存。map 比较/相等 hash 不依赖插入历史，列序列比较依赖次序和每个 NamedReference.equals。结构相等/hash 包含全部六字段，table 按 canonical identity；clone 保留 table/列引用及原始参数。列引用属于 connector 描述，不是 Catalyst SQL Expression，不暴露给 QueryPlan.map_expressions 或外部 references；Trace 覆盖 table、所有列引用及继承状态。getter columns 返回 owner 内的借用引用与属性值副本，不暴露 Member。

执行体明确 mock：不调用 create_index 或 index_exists，不覆盖 type，不组装 Java 列属性 map，也不返回成功空结果。源 run 只在 indexType 非空时于临时 properties map 写入 PROP_TYPE；将 columns 的引用按原顺序转换为数组，并逐项 put 到列属性 HashMap，等值重复键后者覆盖前者。仅当 IndexAlreadyExistsException 且 ignoreIfExists 为 true 时 warning 并忽略，其它错误传播；不能增加先 exists 再 create 的时序。以上转换、异常/日志、真实 provider 与生产策略均未实现或验证；原字段不因未来运行时的临时覆盖而丢失。

能力 mixin、原生诊断及尚未翻译的 TableIndex descriptor 边界沿[能力 owner](#drop-index-definition)；本节点不构造或读取 TableIndex。原生诊断以 Table.name/能力标记、NamedReference.describe 和字符串 map 的 JSON 形式展示字段，不保证 JVM 字符串/JSON 字节或 map 迭代顺序一致。当前 PG 本地索引设施不能管理 Worker 业务表索引，生产 TableCatalog/Metadata RPC 与存储格式/原生索引/规划消费者的实施方案仍未接入；本次定义不开放业务表创建索引入口。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)依据源六参数、parser 列/表 OPTIONS 和 FieldReference case-class 值合同，覆盖有序重复列及各列属性、map 按值/大小写、原 type 属性保留、六字段差异、等值 NamedReference/插入顺序的相等/hash、clone、空序列/字符串、无 Catalyst 表达式、空依赖和 mock 不调用 provider。按用户要求未编译，亦未运行 C++ 断言；GC/Session、真实索引创建、type/重复键运行转换及已有索引异常均未验证。

<a id="delete-from-table-definition"></a>
### DeleteFromTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DeleteFromTableExec.scala`、`DataSourceV2Strategy.scala` 两处 Delete 分派、`SupportsDeleteV2.java`，以及 `TreeNode.scala` fastEquals/hash/clone 的非子节点 AnyRef 路径和 `TreeNodeSuite` clone 测试。另读取 Spark 固定 Scala 2.13.16 `Array.scala` 的 length/apply/update/clone 接口：引用数组为固定长度对象，默认槽位为 null，继承对象身份相等；它不是按内容相等的 Seq。读取 `DeleteFromTableSuiteBase` 的 EXPLAIN/空表/基本过滤场景（该 base 面向 row-level DELETE，不据它证明本 metadata-only PP 已验收），以及 DataSourceV2SQLSuite 的不可转换谓词拒绝。

C++ [节点定义](../../modules/query/execution/include/lemo/execution/datasources/v2/delete_from_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/delete_from_table_exec.cpp)直接继承 `LeafV2CommandExec`，三个源参数依次为 `table: SupportsDeleteV2`、`condition: Array[Predicate]`、`refreshCache: () => Unit`，均无默认值；output 为空，run 为 protected override。条件 Predicate 是 connector 描述，不能混入 Catalyst SQL Expression；本节点无表达式字段、空 produced/reference。Session 为继承运行环境，不进入源三参数结构 key。

[PredicateArray](../../modules/query/catalyst/include/lemo/catalyst/connector/expressions/filter/predicate_array.hpp)是源 Array[Predicate] 的受管元数据表示，不是额外 PP、SQL 数组值、RDD 批次或传输编码。它保存固定长度的受管 Predicate 槽，提供 Int32 length/apply/update 与浅 clone；按长度构造时全为 null，允许更新成 null，负长度/越界分别用 C++ length_error/out_of_range 拒绝。按值序列构造仅作宿主 Array.apply 入口，不把该 vector 当作 PP 的数组字段。数组本身以 canonical identity 比较/hash；PP 的 clone 保留原数组引用（源 TreeNode 的非子节点 AnyRef 路径），数组自身 clone 则创建新对象并共享元素引用。槽位更新对所有共享该数组的节点可见，但不改变其结构相等/hash；独立而等内容的数组不能合并。Trace 覆盖数组各元素、table、callback 和继承状态。

已按当前谓词数组的顺序委托 delete_where，provider 成功后刷新缓存。空谓词列表仍由 provider 解释；含空槽的列表在删除前拒绝，以免歧义。生产策略和实际业务 provider 待接。 [现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)已补对应委托、缺失或结果复用断言，未编译或运行。

现有 SupportsDeleteV2 provider 接口仍接收只读 vector，OptimizeMetadataOnlyDeleteFromTable 与其默认 truncate 消费者沿原路径；本次不修改它们的公共签名，也不声称把新数组转成 vector 就保留了源数组可变别名。后续真实调用前仍需核对 provider 的数组交接语义。PG INSERT/限定 copy-on-write DELETE/UPDATE、Worker 写出及独立 metadata commit/回执底座独立，当前写入输入沿 C++ Spark 静态规划、COMMAND/通用写入门禁和原运行证据范围不因 PP 定义改变。

原生诊断以 Table.name/能力标记和 Predicate.describe 展示当前数组内容，null 槽保留 null，不保证 JVM 字符串/JSON 字节一致。[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)依据源 case-class 数组身份、TreeNode clone 和 Array 接口，覆盖三字段、数组空槽/固定长度/更新/浅复制/边界、共享与独立数组区别、槽位更新后的 PP clone/相等/hash、table/回调身份、空输出/表达式、空依赖及 mock 不调用 provider/回调。按用户要求未编译，亦未运行 C++ 断言；数组 GC、跨 owner 交接、真实删除与失败/缓存行为均未验收。

<a id="rename-table-definition"></a>
### RenameTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `RenameTableExec.scala`、`DataSourceV2Strategy.scala` 的 RenameTable/invalidateTableCache 分派、`TableCatalog.java` rename/invalidate/load 接口，以及 parser、共享 base 和 V2 `AlterTableRenameSuite`。读取的源测试覆盖目标省略 namespace、跨 namespace、保留旧 StorageLevel 和旧缓存不串读；另读取同版本 StorageLevel 元数据定义和 Spark 固定 Scala 2.13.16 Function0/Function4 调用签名。

C++ [节点定义](../../modules/query/execution/include/lemo/execution/datasources/v2/rename_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/rename_table_exec.cpp)直接继承 `LeafV2CommandExec`，五个源参数依次为 `catalog: TableCatalog`、`oldIdent: Identifier`、`newIdent: Identifier`、`invalidateCache: () => Option[StorageLevel]`、`cacheTable: (SparkSession, LogicalPlan, Option[String], StorageLevel) => Unit`，均无默认值；output 为空，run 为 protected override。new_ident 原样保存输入 namespace，不在构造或 clone 中用 old_ident 补齐，源 qualifiedNewIdent 只是 run 内临时值。Identifier 沿[既有资格化边界](#refresh-table-definition)按标准元数据值比较，catalog 与两个回调分别按 canonical identity；结构相等/hash 包含全部五参数。clone 保留原参数、回调对象及继承 Session；无表达式字段，callback 捕获的 LogicalPlan 不成为 PP 子节点或 Catalyst 表达式。

[回调接口](../../modules/query/execution/include/lemo/execution/datasources/v2/rename_table_callbacks.hpp)用独立的受管 StorageLevelFunction0 与 CacheTableFunction4 表达所需调用签名，不把有返回值的失效函数换成 UnitFunction0，也不把两个回调合并。前者返回 optional<StorageLevel::Ptr>，区分 None 与 Some(StorageLevel.NONE)；后者四参数依次为实际 QueryExecutionSession（源 SparkSession 的既有 C++ Session 角色）、LogicalPlan、optional 名称、既有 storage::StorageLevel 元数据引用，返回 void。没有默认实参或自动调用。具体回调通过 Trace 保留捕获对象，本节点 Trace 覆盖 catalog/两个 callback/继承状态；Session 不纳入源五字段结构 key。默认诊断函数文本保留 `<function0>`/`<function4>`。这里只适配 PP 使用的 callable 签名，不导入 Scala 方差、JVM bridge 或 Function4 的 curried/tupled 语言库 API，也不新增 PP 类型；不是完整 Scala 函数库移植。

已接旧缓存失效、目标 namespace 补齐、目录重命名以及按原 StorageLevel 选择性重新加载和登记缓存；失败直接传播。实际生产 provider 与分派仍待接。 回调有旧级别时才使用新的 DataSourceV2Relation 和带引用的限定名称；未提供级别时不读取新表。新增断言覆盖同 namespace、显式目标 namespace、缓存重新登记及成功结果复用，未编译或运行。

原生 catalog/Identifier 诊断沿既有适配，不保证 JVM 字符串/JSON 字节一致。TableCatalog 接口和 metadata catalog 级改名底座不构成单表 rename+cache；生产 BoundCatalogManager lookup/COMMAND 门禁仍保留。PG/metadata 的稳定表身份、提交、历史持有与未知结果恢复不在本轮修改或绕过；真实单表改名的原生存储/提交承接仍需后续实现。

[现有夹具](../../modules/query/execution/tests/command_exec_test.cpp)保留回调签名、复制及结构身份断言，并检查重新登记时的实际 Session、V2 relation 和带引用的限定名称。新增断言未编译、未运行。

<a id="alter-table-definition"></a>
### AlterTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AlterTableExec.scala`、`DataSourceV2Strategy.scala` 的 AlterTableCommand 分派、`TableChange.java`、`ColumnDefaultValue.java`、`Column.java` / `ColumnImpl.scala` 和 `TableCatalog.java`。已读上游 V2 AddColumns、DropColumn 共享 suite、ClusterBy suite 及 DataSourceV2SQLSuite 的保留属性拒绝、非 foldable default 拒绝与常量 default 允许案例；这些 SQL 行为未在本次实现或执行验证。

C++ [节点定义](../../modules/query/execution/include/lemo/execution/datasources/v2/alter_table_exec.hpp)及[实现](../../modules/query/execution/src/datasources/v2/alter_table_exec.cpp)直接继承 `LeafV2CommandExec`。源三个参数依次是 `catalog: TableCatalog`、`ident: Identifier`、`changes: Seq[TableChange]`，无默认值；Session 是继承的运行环境。output、孩子、表达式和 produced/reference 均为空。结构比较保留 catalog 对象身份、Identifier 值和 changes 按序的元素相等，保留重复项、空 Seq 及 null 元素；clone 共享元素和它们内部的源数组引用。native Seq 容器自身为拥有的只读快照。native 文本/JSON 仅显示类型、标识符和变更数，不是 Scala/Java Object.toString 或 JSON 的逐字翻译。

[TableChange 定义](../../modules/query/catalyst/include/lemo/catalyst/catalog/table_change.hpp)保留接口、嵌套 `ColumnChange` / `ColumnPosition` 角色和 11 个具体变更类型，不以 tag 或单个通用 payload 合并。四个 addColumn 重载保持 nullable/comment/position/default 的源默认值，空 SQL 保留为删除 default 的标记。First 保留单例身份（按规划 owner 保存），After 为字符串值相等；自定义 ColumnPosition 不必覆写实例方法，默认使用对象身份和 native 诊断标签。具体 TableChange 依源字段实现值相等；**AddColumn 的 hash 按源省略 defaultValue，DeleteColumn 的 hash 仅含 fieldNames，且 ifExists 按 nullable Boolean 对象引用相等**，没有折叠为 optional<bool>。`TableChangeBoolean` 表示所需的装箱引用，value_of 在 owner 内保留 true/false 常用实例，独立构造仍保留不同身份。

[元数据数组](../../modules/query/catalyst/include/lemo/catalyst/catalog/table_change_arrays.hpp)仅保存 String/NamedReference 描述字段，固定 Int32 长度、可空槽位、越界拒绝、可变槽及浅 clone；fieldNames/clusteringColumns getter 返回原数组，比较按元素值而非数组身份。合法非空字符串用 std::string，明确可空注释和数组槽用 optional，DataType 沿用 AnnotatedType；哈希组合保留字段选择和顺序，不承诺 JVM 数值。数组在计划作为结构 key 后应遵守 Spark 对稳定 key 的使用要求；本项目已有 TreeNode hash 缓存，没有新增输入冻结或运行期可变计划保证。

[ColumnDefaultValue](../../modules/query/catalyst/include/lemo/catalyst/catalog/column_default_value.hpp)保留可扩展类、SQL 和 connector Literal 引用、getter 与 equals/hash/to_string，覆盖源合法非空 getter 合同；没有分析或求值 SQL。Column default 槽改为 GC Member，相关工厂和 DefaultValueExpression.to_v2 返回类型一致；**to_v2 仍明确拒绝**。IdentityColumnSpec 未补，ColumnImpl 的 case-class 值对象语义也未补。TableCatalog.alter_table 改为 const 能力接口及 managed 变更引用，只有既有夹具签名受影响；源按序、全批拒绝原子性仍是 provider 合同，未新增 provider。

已接既有 TableCatalog：保留提交序列的顺序、重复项和空序列。非结构化 invalid_argument 适配为固定 Spark 的 _LEGACY_ERROR_TEMP_2045，本项目用 0A000 表示不支持的变更并保存原因；已有结构化异常直接传播。生产 provider 与默认策略仍待接。 已补完成结果复用与委托断言，未编译、未运行。

<a id="object-producer-definition"></a>
### ObjectProducerExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala:49–58`。该 trait 的源 supertype 为 SparkPlan，唯一需实现的实例接口为 protected `outputObjAttr: Attribute`；三个非 final 默认方法分别返回 `Seq(outputObjAttr)`、`AttributeSet(outputObjAttr)` 和 `outputObjAttr.dataType`。producedAttributes 和 outputObjectType 均直接读取该属性，不经可覆写的 output；此区分也适用于自定义实现。源 trait 没有 case-class 参数、自己的孩子形状、额外表达式字段、排序/分布要求、执行体或独立资源状态。

[ObjectProducerExec](../../modules/query/execution/include/lemo/execution/object_producer_exec.hpp)保留同名 C++ 类型接口、protected 属性接口及上述默认方法。沿用[LP ObjectProducer 的既有 trait 组合方式](catalyst-logical-plan.md#object-plans)，`ObjectProducingExecNode<Base>` 把接口与实际 SparkPlan 家族组合，静态要求 Base 派生 SparkPlan，接口构造只允许此辅助模板调用，并禁止通过复制接口子对象绕过该约束；它不是额外 Spark PP，不新分配一个图节点。该适配保持实际 leaf/unary/consumer 家族、一份 SparkPlan/GC 主基及可分类的源 trait 身份，避免把所有对象 producer 固定为一种孩子形状。接口视图自身不是 SparkPlan 的 C++ 基类链；源 SparkPlan supertype 的保证由闭合组合约束及实际节点满足，不将单独接口当作可分配 PP。

源 DataType 采用本项目已有 `AnnotatedType(native_type, annotations)`：对象类型 getter 直接取属性的 DuckDB 类型和嵌套规划注解，不构造 JVM 对象类型、编码器或另一套计算类型。现有 [DeserializeToObjectExec](../../modules/query/execution/include/lemo/execution/objects.hpp)使用 `ObjectProducingExecNode<UnaryExecNode>`，删除重复默认实现，保留三个 case 参数、公开 outputObjAttr、原 Unary 复制、孩子分布委托和受管字段。其 output_object_type 返回值由裸 LogicalType 改为 AnnotatedType；已检索现有源内调用，没有生产使用该 getter 的调用方。RDD backend 调用及既有明确拒绝边界不变。该节点所需 CodegenSupport、其他 producer/consumer 节点的定义组合和对象执行仍未补齐，不能据此声明 DeserializeToObjectExec 的全部源 trait 已 1:1 完成。

已核读源 DeserializeToObjectExec、ExternalRDDScanExec 的实际 trait 组合与输出对象类型消费，以及 DatasetSuite 的 map 类型改变和 SPARK-15381 引用案例；上游端到端 Dataset 执行未运行，也不是本次实现内容。[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖抽象接口和真实类型组合、leaf/unary 实例共享默认合同、单输出字段身份/NULL 性/qualifier、嵌套类型注解、覆写 output 后独立 produced/type getter、属性读取不执行、现有节点引用与 clone/hash。probe 的执行体明确抛 mock 错误，仅为夹具；本 trait 自身仍是抽象执行边界。C++ 断言按用户要求**未编译、未运行**；文档、模块边界及独立静态 review 另行记录。本项未替换四个自定义 PP，也未关闭对象算子族的生产执行待办。

<a id="object-consumer-definition"></a>
### ObjectConsumerExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala:63–66` 和 `ReferenceAllColumns.scala:30–34`，以及源 SerializeFromObjectExec、MapPartitionsExec 的实际 consumer / producer 组合。[ObjectConsumerExec](../../modules/query/execution/include/lemo/execution/object_consumer_exec.hpp)保留 `UnaryExecNode with ReferenceAllColumns[SparkPlan]` 组合、构造时 `child.output.length == 1` 和非 final `inputObjectType` 默认接口；类型使用与 ObjectProducerExec 相同的 AnnotatedType，直接读取当前孩子唯一属性的 native type 和嵌套注解。源 trait 没有额外 case 字段、表达式、输出定义、执行体、分布或排序覆盖；没有以孩子属性委托替换 SparkPlan 的 UnknownPartitioning 默认值。

构造断言在 GC 分配前的 prepare 完成，失败用 native invalid_argument 对应源 AssertionError；受保护的专用 GCBase 只能经该检查取得，构造器不接受普通 unchecked unary 准备值。检查依据是输出槽数，两个相同 ExprId 的槽仍应拒绝；只要求一列，不增加 JVM ObjectType、行值是否为 null 或编码器检查。数据行 NULL、顶层产品对象 NULL 的 Dataset 行为属于相应 encoder/计算实现，本抽象没有承接。合法节点的孩子复制仍必须由具体节点重新构造并执行同一检查；inputObjectType 不新增缓存字段。

本项同步校正已有 [ReferenceAllColumns 共享默认合同](catalyst-query-plan.md#reference-all-columns-definition)：按源惰性缓存实际孩子 outputSet 的并集，忽略可覆写的 input_set、表达式和 produced 集；冷读取失败不发布缓存，成功值由 AttributeSetStored 留在受管图并由 Trace 追踪，新节点重建时重新初始化。沿用既有 transformUpWithNewOutput 的真实 marker 判别，不增加按名称判断。该共享修订影响已有 LP ObjectConsumer 和 QueryPlan 夹具，尚无生产对象 consumer PP；不把定义存在当作对象执行支持。

已核读 DatasetSuite 的 SPARK-15381 引用、collect/first/take encoder 使用以及 flat null 与 top-level product null 案例；QueryPlanSuite 的连续属性更新和 NULL 性传播案例用于邻接重建合同核对，没有运行这些 JVM 测试。[PP 定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)使用明确 mock 的 producer+consumer 夹具，覆盖真实组合/单一 SparkPlan 基类、input/output 类型区别、单对象全引用、clone/孩子替换后新类型和新 references、零列/多列/重复槽/空孩子拒绝及属性检查不执行孩子。[QueryPlan 断言](../../modules/query/catalyst/tests/query_plan_test.cpp)补覆写 input_set 不改变 references、首次惰性读取、重复读取不再遍历及孩子重建不携带旧缓存。上述 C++ 断言按用户要求**未编译、未运行**；仅执行文档/模块边界脚本和独立静态 review。ObjectConsumerExec 是抽象 PP 角色；后续 [SerializeFromObjectExec 定义](#serialize-from-object-definition)与 MapPartitionsExec 定义已分别补齐，执行仍未实现，四个自定义 PP 未替换。

<a id="object-hash-aggregate-definition"></a>
### ObjectHashAggregateExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ObjectHashAggregateExec.scala`、`BaseAggregateExec.scala`、`SparkPlan.scala` 的构造 Session 捕获 / makeCopy，以及 SQLMetrics.scala 的 sum/size/timing 创建和注册。[节点定义](../../modules/query/execution/include/lemo/execution/aggregate/object_hash_aggregate_exec.hpp)及[实现](../../modules/query/execution/src/aggregate/object_hash_aggregate_exec.cpp)直接采用本项目 BaseAggregateExec 的 partition-only unary 组合，不继承 HashAggregateExec 或 CodegenSupport。

九个源参数依次为 requiredChildDistributionExpressions、isStreaming、numShufflePartitions、groupingExpressions、aggregateExpressions、aggregateAttributes、initialInputBufferOffset、resultExpressions、child，均无源默认值。None 与 Some(empty) 保持区别，序列顺序、重复项和字段边界参与结构 key；clone/表达式改写/孩子替换保留其形状。native alias-projection 参数和 require-all-cluster-keys 快照属于运行环境，随复制保留，和 Session / metrics 一样不加入这九项源 case key。没有添加 HashAggregateSupport 或借用 Hash 的原生支持检查来改变 ObjectHash 的定义输入域；实际对象状态资格仍须在执行/规划接线前独立证明。

allAttributes 严格按 `child.output ++ aggregateBufferAttributes ++ aggregateAttributes ++ 所有 aggregateFunction.inputAggBufferAttributes` 顺序组成，最后一项不按 mode 过滤；与 BaseAggregate 的 Final/PartialMerge 输入绑定算法分开。输出、produced、alias-aware 分布及 toSortAggregate 继续走已有 Base 的批处理合同；requiredChildOrdering/outputOrdering 不增加 SortAggregate 的排序保证。isStreaming 字段原样保留；继承 Base 对 stateful streaming 分布的明确拒绝不表示流处理合同已移植。

metrics 保留 numOutputRows(sum)、aggTime(timing)、spillSize(size)、numTasksFallBacked(sum) 四项源 key 和描述，首次读取才通过**构造时实际 Session 的 SparkContext**注册 SQLMetrics，使用既有 sealed metric-map lease 保存稳定句柄，失败不发布缓存。源 SparkPlan 的隐含 Session 在本节点用 Member 捕获、Trace 追踪，不另造应用 Context；无捕获 Session 的节点仍可查看定义，但 metrics 明确拒绝，不能借后来活动 Session 补造原节点环境。复制已改用[公共入口分派](#spark-plan-copy-context-decision)：公开 makeCopy 在原非空 Session 激活期间构造，clone/换 child 在当前环境重新捕获，原为空时公开 makeCopy 也沿当前环境。复制得到独立冷 metrics 缓存；缓存值不改变结构相等/hash。该适配仅补本节点所需 Session 环境，不宣称 SparkPlan 根类的全部 Session/Context 生命周期已经完成。

simpleString 保留 keys/functions，verboseString 另含 output，分别按 maxFields 截断；内部表达式文本和 JSON 为 native 诊断，不承诺 JVM 数字 hash 或导出文本逐字相同。doExecute 明确抛 definition-only 错误，没有执行孩子、建立对象状态、按 entry count fallback、spill 或生成空分组结果。源 ObjectAggregationIterator 运行机制未移植；没有改 SparkPlanner/AggUtils/ReplaceHashWithSortAgg 的生产选择，也没有把现有 Hash/Sort backend 当成对象状态等价证明。本项未替换四个自定义 PP。

已读 DataFrameAggregateSuite 的 ObjectHash 开关/collect_list 与 SPARK-22223 Shuffle 保持案例、ReplaceHashWithSortAggSuite 的 FIRST/COLLECT_LIST 开关等价，以及 SQLMetricsSuite 的对象聚合行数、fallback 任务数和 spill 案例。上游运行结果未复现。[定义断言](../../modules/query/execution/tests/aggregate_exec_test.cpp)覆盖九字段、Complete mode 全 input buffer 的 allAttributes、None/Some(empty)、输出/分布/排序/toSort、clone 与表达式/孩子复制、Session 与 metrics 不进入 key、真实 native Context 的注册接口/四指标惰性缓存/失败重试/跨活动 Session 的捕获和无原 Session 的复制、明确 mock 拒绝。测试 Context 为固定 native-safe factory 夹具，未运行计算；全部新增 C++ 断言按用户要求**未编译、未运行**。文档/模块边界脚本及独立静态 review 单独记录，不能作为对象聚合运行支持或性能证据。

<a id="merging-sessions-definition"></a>
### MergingSessionsExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `MergingSessionsExec.scala`、BaseAggregateExec.scala、SparkPlan 的 Session 捕获 / makeCopy 及 SQLMetrics 创建接口。[节点定义](../../modules/query/execution/include/lemo/execution/aggregate/merging_sessions_exec.hpp)和[实现](../../modules/query/execution/src/aggregate/merging_sessions_exec.cpp)直接使用既有 BaseAggregateExec 的 partition-only unary 组合；没有把它作为 SortAggregateExec 或 ObjectHashAggregateExec 的子类。

十个无默认源参数依次为 requiredChildDistributionExpressions、isStreaming、numShufflePartitions、groupingExpressions、sessionExpression、aggregateExpressions、aggregateAttributes、initialInputBufferOffset、resultExpressions、child。sessionExpression 保持独立 NamedExpression 字段，不折叠到 grouping。结构 key 按源字段和各自序列边界比较，保留 None/Some(empty)、顺序、重复引用及可空元数据引用的位置；Session、metrics、alias-projection / require-all 快照和派生键不进入源 case key。无额外的 session 必须在 grouping 中、分组非空或输入已排序的构造断言；这些不属于源节点定义检查。

private `keyWithoutSessionExpressions` 按源 `groupingExpressions.diff(Seq(sessionExpression))` 在 prepare 中计算并保存为受管字段，只移除**一个结构相等**的 occurrence，保留其他相同或仅 ExprId/语义相等的键。requiredChildOrdering 为该派生序列加 sessionExpression 的 Ascending/NullsFirst 顺序；用 NamedExpression 本身构造 SortOrder，没有提前转 Attribute。表达式/孩子复制重新构造该源派生 val，并由 Trace 追踪，表达式 Product 遍历不重复纳入此派生字段。

output **直接保持孩子完整输出**，不是 Base 的 resultExpressions 输出；outputOrdering 直接保持孩子排序，不改成 requiredChildOrdering。allAttributes 沿 QueryPlan 的孩子输出默认值，没有套用 ObjectHash 的缓冲属性扩展。其余 produced、分布投影、toSortAggregate 等继承源 Base 的既有批处理合同；None distribution 可做本地合并而仍要求排序。isStreaming 原样保存，Base 对 stateful streaming 的明确拒绝边界仍在，不据此声明流处理完成。

metrics 仅含源 numOutputRows(sum, "number of output rows")，首次访问才在构造 Session 的实际 Context 注册，失败不发布，成功句柄保存在既有 sealed lease 中。复制沿[源入口分派](#spark-plan-copy-context-decision)选择构造环境，得到独立冷 metrics 缓存；实现方式和[上一项的运行环境适配](#object-hash-aggregate-definition)一致。没有新增执行 Context、私有对象状态、行复制或 codec。doExecute 明确抛 definition-only 错误；MergingSessionsIterator 的 session interval 合并、实际聚合、空输入单行生成和未排序输入失败状态均未移植，AggUtils 的 session-window 拒绝及生产选择保持现状。未替换四个自定义 PP。

已读 DataFrameSessionWindowingSuite 的 session 排序/groupBy、多键和 alias 案例，以及共享 MergingSessionsIteratorSuite 的空输入、单行、相交 session 合并、排序错误后重复访问仍失败的案例；其所在 streaming 目录不将本批共享 session 节点排除，也不表示迁入流式状态机制。上游测试未运行。[定义断言](../../modules/query/execution/tests/aggregate_exec_test.cpp)覆盖十字段、重复孩子输出/排序透传、与 Base result 输出的区别、allAttributes 默认值、Seq.diff 单次结构移除、缺失/空 grouping 的原始形状、分布三分支、独立 session 字段 key、表达式/孩子复制与派生字段重建、单 metric 惰性注册/重试/捕获和冷复制、mock 拒绝。C++ 断言按用户要求**未编译、未运行**；文档/模块边界脚本与独立静态 review 单独记录，不作为真实 session 计算支持证据。

<a id="updating-sessions-definition"></a>
### UpdatingSessionsExec 批处理定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `UpdatingSessionsExec.scala`、StatefulOperatorPartitioning.scala 及 Catalyst partitioning.scala 的 ClusteredDistribution / StatefulOpClusteredDistribution。[定义](../../modules/query/execution/include/lemo/execution/aggregate/updating_sessions_exec.hpp)及[实现](../../modules/query/execution/src/aggregate/updating_sessions_exec.cpp)直接继承 UnaryExecNode；本节点不是 AggregateExec、ObjectProducer 或 ReferenceAllColumns。

五个无默认源参数为 isStreaming、numShufflePartitions、groupingExpression（单数，Seq[Attribute]）、sessionExpression（Attribute）和 child。公开 grouping 保留原序列及重复项；表达式改写必须维持 Attribute 类型。源两项 eager val 分别按 filterNot(semanticEquals) 计算 groupingWithoutSessionExpression，再调用 toAttribute 计算 groupingWithoutSessionAttributes；两者以受管字段分别保存并追踪，重建时重新计算，不额外加入 Product 表达式或结构 key。**所有语义相等的 session occurrence 都被过滤**，包括同 ExprId 但名字不同的属性；区别于 MergingSessions 的 Seq.diff 仅移除一个结构相等项。

output 与 outputPartitioning 直接透传孩子，保留重复输出槽；outputOrdering 使用 SparkPlan 默认空序列，没有透传或把 required ordering 当成已有保证。requiredChildOrdering 为过滤后的属性顺序追加 sessionExpression，均为 Ascending/NullsFirst，重复普通键保留。过滤后键为空时先返回 AllTuples；batch 非空键返回 ClusteredDistribution，requiredNumPartitions 为 None，不把 numShufflePartitions 原字段加到 batch 约束。require-all-cluster-keys 使用与既有 batch 物理属性相同的 native 查询配置快照（默认 false），复制保持该快照，配置不进入五项源 case key。没有要求 session 必须出现在 grouping、分组非空或 child 已排序的构造检查；本节点也不新增 producedAttributes 或 metrics。

已读上游 StatefulOperatorPartitioning 的 strict 分布配置分支。isStreaming 字段仍参与源身份；空键先选 AllTuples 的优先级、非空键缺 partitions 的错误路径保留。**带非空键和 partitions 的 stateful streaming 分布仍在既有 batch 边界明确拒绝**；其 strict/兼容状态布局类型和 SQLConf 开关尚未移植，不声明本节点所有 streaming 分支 1:1 完成。本增量没有开放流式状态、持久存储或恢复机制。

执行体明确抛 definition-only 错误，没有执行 child、读取 session buffer 阈值、复制或更新行值、建立 session 缓冲、spill 或改变输入行数。真实 UpdatingSessionsIterator、空输入和排序错误后的 corrupted 状态均未移植。AggUtils 的 spark.sessionWindow metadata 拒绝仍保留；本项没有开放普通 SQL session-window 支持，也未替换四个自定义 PP。

已核读共享 UpdatingSessionsIteratorSuite 的无行/单行、session start 乱序、group key 乱序及后续 corrupted 访问案例，并沿用已核读的 DataFrameSessionWindowingSuite 批处理/alias 案例；位于 streaming 目录的共享 iterator 测试不是本项目流处理能力证明，未运行上游测试。[定义断言](../../modules/query/execution/tests/aggregate_exec_test.cpp)覆盖五字段、结构/语义相等的区别、全 occurrence 过滤及普通重复键、两项派生描述重建、输出/分布/排序/引用默认值、batch count 不变成约束、AllTuples 优先级、配置与源 key 分离、独立 session/count 身份、孩子/表达式复制及 Attribute 类型拒绝、streaming 范围边界和 mock。新增 C++ 断言按用户要求**未编译、未运行**；文档/模块边界脚本与独立静态 review 分开记录。

<a id="supports-v1-write-definition"></a>
### SupportsV1Write 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `V1FallbackWriters.scala:91–97`，以及 `sources/interfaces.scala:315–317` 的参数类型。[SupportsV1Write](../../modules/query/execution/include/lemo/execution/datasources/v2/supports_v1_write.hpp)保留公开抽象 `plan: LogicalPlan` 和受保护、可覆写的 `writeWithV1(InsertableRelation): Unit`。源 trait 没有 case 字段，也不选择叶子/一元形状，不定义输出、分布、排序或指标。C++ 沿既有 ObjectProducerExec 组合方式，以私有构造和受限 `SupportsV1WriteNode<Base>` 保证实现对象属于 SparkPlan，同时只保留一份树和规划堆基类；该模板是组合适配，不是额外 PP。logical plan 引用由具体 consumer 持有并 Trace。

源默认方法调用 `relation.insert(Dataset.ofRows(session, plan), overwrite = false)`，异常直接上抛；这里尚未翻译 Dataset/provider 写入交接，默认方法明确抛出 definition-only 未实现错误。`sql::sources::InsertableRelation` **仅前向声明**以保留参数类型域，其 DataFrame 接口和 ordinal/schema/nullability 合同尚未翻译。没有用文件 writer、Table 或 LogicalPlan 替代该参数，也没有新增数据编解码或改变 Worker 写表、metadata 提交的职责。V1FallbackWriters 抽象定义与具体 AppendDataExecV1 已随后补齐，见[定义边界](#append-data-v1-definition)；其缓存刷新/finally 回报执行仍未翻译，具体 [Overwrite 节点定义](#overwrite-by-expression-v1-definition)已随后补齐。既有 PG 写入底座独立，不能由本抽象推断 V1 fallback 已可执行。

已核读 `V1WriteFallbackSuite` 的 append/overwrite、SPARK-41437 只分析/优化一次、SPARK-33492 刷新缓存和 SPARK-50315 失败后指标案例，以及 provider 断言 `overwrite=false` 与主动写入失败分支。这些是后续执行体的边界依据，本次未运行 JVM 测试。[PP 定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖抽象接口、单一 SparkPlan 组合、受管 LP 引用/clone、LP 不成为物理 child 或 expression、默认属性不被 trait 改写、保护方法允许覆写及明确 mock 拒绝。断言按用户要求**未编译、未运行**；本次只执行文档/模块边界脚本和独立静态审查。四个自定义 PP 尚未替换。

<a id="merge-rows-definition"></a>
### MergeRowsExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `MergeRowsExec.scala:38–239`，以及 `MergeRows.scala` 的 Instruction、Keep、Discard、Split。[MergeRowsExec](../../modules/query/execution/include/lemo/execution/datasources/v2/merge_rows_exec.hpp)直接继承 UnaryExecNode，保留 isSourceRowPresent、isTargetRowPresent、matchedInstructions、notMatchedInstructions、notMatchedBySourceInstructions、checkCardinality、output、child 八个字段；三个指令序列独立保持顺序、重复和空序列。直接复用[既有 LP 指令表达式](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/merge_rows.hpp)，没有另建第二套 MERGE 指令。表达式遍历按源字段次序包含两个 presence、三个指令序列、output；重写要求各位置仍为 Instruction 或 Attribute。结构键包含原字段及序列边界，Session 和惰性缓存不属于 case 字段。

`producedAttributes` 惰性取 output 中不属于 inputSet 的属性，按 ExprId 集合处理；`references` 在 checkCardinality 为 true 时从 child.output 中取第一个 resolver 匹配 `__row_id` 的属性，加入所有字段表达式的 references，再扣除 producedAttributes。缺少 ROW_ID 在请求 references 或基数检查的输入分布时抛出 `Cannot find row ID attr`；构造和 output 读取不解析该列，失败不发布部分缓存。两份缓存均由 owner 管理并 Trace，clone、孩子/表达式替换后重新计算。基数检查启用时，输入按同一 `__row_id` 聚集，使同一目标行的全部匹配进入同一个任务。Task 区域编译用 DuckDB 窗口统计两侧同时存在的行，在动作选择之前拒绝目标行重复匹配。执行入口委派现有的原生窄依赖 RDD。Format100 / Task111 的 Worker 恢复重新证明动作分支、源布局、目标行键和基数检查的计划形状。跨 Task 的目标行共置由控制端输入分布校验和一对一依赖保证。连接前的编号 Project 使用 Format101 / Task112，由 Region 记录其真实输入分区，Worker 校验 DuckDB row_number 以及 33 位行序号公式后绑定分区号。动作采用 DuckDB CASE 和 UNNEST 处理，保持现有列批次交接。节点不声明输出分区、排序或 metrics。simpleString 沿源保留显式 `MergeRowsExec` 前缀，原生参数/JSON 展示不承诺 JVM 逐字节格式。

按 SparkPlan 的 Session/conf 合同，节点捕获构造时的实际 active Session，references 首次读取该 Session 的 SQLConf；构造时无 Session 则沿 SQLConf.get。复制已按[公共入口](#spark-plan-copy-context-decision)区分原 Session 激活与当前环境构造，不再通过局部 helper 强制传旧指针。SQLConf 没有被冻结为一个额外 case Boolean。ROW_ID 是固定 ASCII 标识，其忽略大小写匹配保留 Java 的 ASCII 大小写及 `i` 的 U+0130/U+0131 等价；核读 OpenJDK 17 GA `jdk-17+35` 的 String.equalsIgnoreCase、StringUTF16.compareCodePointCI 与 UnicodeData，逐项确认该常量没有其他非 ASCII 等价字符。这只是固定 ROW_ID 的查询，不对外提供通用 Unicode 名称 resolver。

执行体在进入 child/partition 处理之前明确抛出 definition-only 未实现错误。源 processPartition、InstructionExec/Projection、MergeRowIterator、Bitmap/NoopCardinalityValidator 等执行辅助实现未迁移；没有引入逐行计算/bitmap 状态或 writer。已核读 MergeIntoTableSuiteBase 的 conditional MATCHED 重复目标报错、unconditional DELETE 特例和仅 NOT MATCHED 案例，以及 DeltaBasedMergeIntoTableSuite 的元数据列/三路指令案例；相关基数校验在源依赖目标不广播/复制及同目标匹配共分区，不能从本次定义推断该运行保障或 MERGE 写入已实现。生产 SparkPlanner、原生封闭 Task 域及 COMMAND 写链仍未接本节点，四个自定义 PP 尚未替换。

[PP 定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖八字段/序列边界、重复输出、表达式遍历和类型拒绝、自产/引用集合、大小写与 Unicode ROW_ID、延迟缺失/失败后重试、缓存与 clone/孩子替换、实际 Session 捕获/复制、默认属性及明确执行 mock。断言依据为上述固定 PP/LP/SparkPlan 源码，运行场景仅作为后续执行边界依据，未宣称已迁移。按用户要求 C++ 断言**未编译、未运行**；本次仅运行文档和模块边界脚本，并做独立静态审查。

<a id="create-table-definition"></a>
### CreateTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CreateTableExec.scala:32–60`、`CatalogV2Util.scala:460–514`、`v2Commands.scala:1512–1520/1568–1579` 和 `statements.scala:61–124`。[CreateTableExec](../../modules/query/execution/include/lemo/execution/datasources/v2/create_table_exec.hpp)直接继承 LeafV2CommandExec，保留 catalog、identifier、columns: Array[Column]、partitioning: Seq[connector Transform]、tableSpec、ignoreIfExists 六个源字段及空 output。源 TableSpec/Serde 元信息及属性转换归[目录元信息合同](catalyst-catalog.md#create-table-metadata-definition)，不作为额外 PP。Session 沿既有 V2 基类持有实际查询 Session。

[ColumnArray](../../modules/query/catalyst/include/lemo/catalyst/catalog/column_array.hpp)复用既有固定长度、可变槽位 metadata array；PP 复制浅共享同一数组，结构键按数组身份区分相同内容的独立数组。partitioning 使用受管 connector Transform 引用并保持序列顺序/重复，沿现有 connector equals/hash 合同；没有用旧 catalyst Transform 代替。TableSpec 是值描述，按全部八字段和嵌套 serde 比较；它与 connector 分区描述均不进入 Catalyst 表达式遍历。原生 catalog/array 身份、Identifier 与描述子值/顺序、ignoreIfExists 参与源结构键；Session 和派生 tableProperties 不参与。ColumnImpl 的源 case-class 值对象合同仍未补，不由本次数组描述扩为完成。

`tableProperties` 保留源 eager val，在构造和 clone 时重新按 TableSpec 合并；owner 从现有可信 CurrentUserContext 取得并覆盖传入 owner，已构造对象不随用户上下文变化。本项目该上下文缺失时沿既有合同拒绝，未引入 JVM/OS 用户回退或另一份身份权威。普通/保留属性覆盖顺序、option. 双写及 serde 属性前缀详见目录 owner；不把 tableProperties 并入 case 字段或复制旧派生 owner。

run 在任何 catalog 存在性/创建调用之前明确抛出 definition-only 未实现错误。源 tableExists、ignoreIfExists、并发 TableAlreadyExists 容忍和 provider.createTable 没有执行；源 Schema/default/partition validation 也未被本节点补做。TableCatalog 既有 create_table 的 partition 参数仍是旧 catalyst Transform 域，尚未对齐 connector Transform API；因本节点 run mock，目前没有经此错误域转接，解除 mock 前须独立对齐该交接。生产 SparkPlanner/COMMAND 尚未接本节点，既有 PG scalar plain 表创建、operation/metadata 提交路径独立；四个自定义 PP 尚未替换。

已核读 DataSourceV2SQLSuite 的 V2 create 字段/空分区、当前用户 owner、保留属性拒绝和 LOCATION 与普通 path 属性独立案例，以及 CatalogV2UtilSuite 的 V2 column/identifier 邻接用例；未执行 JVM 测试。[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖六字段、构造时属性覆盖顺序、owner/clone、TableSpec/serde 值合同与合并拒绝、None/空值、数组共享/独立身份、connector 分区描述/无表达式、空元信息和显式 mock。按用户要求 C++ 断言**未编译、未运行**；本次只运行文档与模块边界脚本及独立静态审查。

<a id="replace-table-definition"></a>
### ReplaceTableExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ReplaceTableExec.scala:32–56`。[ReplaceTableExec](../../modules/query/execution/include/lemo/execution/datasources/v2/replace_table_exec.hpp)直接继承 LeafV2CommandExec，保留 catalog、ident、Column 数组、connector Transform 序列、TableSpec、orCreate、invalidateCache 七字段及空 output。不是 CreateTableExec 子类，也未将它与同文件的 AtomicReplaceTableExec 合并。字段与 eager tableProperties 的元信息合同复用 [CreateTable 定义](#create-table-definition) 和[目录元信息](catalyst-catalog.md#create-table-metadata-definition)：数组/回调按身份，Identifier/TableSpec 按值，Transform 按原序列及既有 equals/hash；Column 数组 clone 间共享槽位。Session 和派生 tableProperties 不进入源 case 结构键；clone 保持 raw 字段并重新取得当前可信用户 owner，没有复制旧派生 owner。

[invalidateCache 类型](../../modules/query/execution/include/lemo/execution/datasources/v2/invalidate_table_cache_function3.hpp)按源 `(TableCatalog, Table, Identifier) => Unit` 保留三个参数及顺序，以受管 InvalidateTableCacheFunction3 表达该函数值；实际旧 Table 没有被 Session 或 LogicalPlan 代替。apply/toString 的固定补充依据为 Spark 使用的 Scala 2.13.16 `Function3.scala`，默认展示 `<function3>`。这只是该字段所需的类型适配，不是额外 PP，也不承诺通用 Scala 函数运行时/curried/tupled API；捕获图对象须由具体回调的 Member/Trace 持有，保留 native Identifier 时沿现有闭合资格处理。

run 明确抛出 definition-only 未实现错误，不读取 catalog 或调用回调。源运行合同是存在时 load → invalidateCache(catalog, oldTable, ident) → drop，再 create；不存在且 orCreate=false 时报 missing-table 错误。这个普通替换路径没有源 staging 原子性，不能因本节点定义存在而宣称原子替换/恢复已实现。上述运行、失败、默认值/Schema 检查、cache 失效和生产 COMMAND/策略都未迁移；TableCatalog 旧 create_table partition 参数与 connector 域、ColumnImpl 值对象等保留差异仍见前述 owner。独立的 [AtomicReplaceTableExec 定义](#atomic-replace-table-definition)已随后补齐；四个自定义 PP 尚未替换。

已核读固定 DataSourceV2SQLSuite 的 ReplaceTable 清空旧行并替换 schema/default 元信息案例，以及 SPARK-34039 普通/原子替换使旧缓存失效案例；未运行 JVM 测试，也未用相邻 RTAS 用例证明本节点执行。[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖七字段、回调类型/参数顺序与异常、raw 身份区分、eager 属性、clone 共享和 owner 重算、无表达式/空叶子默认、两种 orCreate 下的显式 mock 及 provider/回调无调用。按用户要求 C++ 断言**未编译、未运行**；本次仅执行文档与模块边界脚本，并做独立静态审查。

<a id="append-columns-definition"></a>
### AppendColumnsExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala::AppendColumnsExec` 和 `SparkStrategies.scala:950–951`。[AppendColumnsExec](../../modules/query/execution/include/lemo/execution/append_columns_exec.hpp)直接继承 UnaryExecNode，保留 func、deserializer、serializer、child 四字段；没有带入 LP 的 argumentClass/argumentSchema，也未改成 ObjectConsumerExec 或 ObjectProducerExec。serializer 保持 NamedExpression 序列的顺序、重复和空序列；output 是原 child.output 后接 serializer.toAttribute，保留原输出槽位与别名 ExprId/类型/nullable。outputPartitioning 直接透传孩子，outputOrdering 仍为源默认空；没有增加 input 分布/排序、metrics、producedAttributes 或 references 覆盖。默认引用只来自 deserializer 和 serializer，并不因为输出保留孩子全部列而注入 ReferenceAllColumns。

源 func 是 `Any => Any`，本定义用[受管 AnyFunction1](../../modules/query/execution/include/lemo/execution/any_function1.hpp)保留其一参数/返回值调用域和对象身份，不以现有限定原生标量的 NativeScalarCallable 替代。固定补充依据为 Scala 2.13.16 `Function1.scala` 的 apply/toString，默认展示 `<function1>`；compose/andThen 及一般 Scala 函数库不属于这层 native 字段适配。调用参数/返回值使用仅在当前调用中存活的 `std::any` 类型擦除，PP 字段仅持有函数对象 Member，没有持久化 std::any、增加 NativeQualification、Task/wire 编码或新 SQL 值表示。函数捕获图对象必须由具体实现的 Member/Trace 持有；该接口不授权在生产 C++ 中实现逐行 SQL/UDF 计算，实际计算仍归 DuckDB。

clone 保留函数身份和表达式/别名身份；更换孩子或 NamedExpression 后重新推导输出。函数不进入表达式遍历，也没有引入函数自带的额外 deterministic/type/schema 字段；结构键按源四字段处理，函数按身份、表达式与 serializer 按结构/次序比较。原生参数/JSON 展示不承诺 JVM 文本逐字节一致。

执行体明确抛出 definition-only 未实现错误，不调用 child 或 func，也不构造 ObjectOperator 的反序列化/序列化、UnsafeProjection、newColumnSchema 或 UnsafeRowJoiner。现有 LP AppendColumns 仍使用 NativeScalarCallable 和原生 class/schema 元信息，本次未将它强制转换为 AnyFunction1，native BasicOperators 亦未装配本节点；LP 到 PP 的受控函数适配、生产选择、对象处理及 Worker 原生执行仍待独立迁移。没有以本接口宣称任意 JVM 对象/encoder 已支持，也未翻译相邻 AppendColumnsWithObjectExec 或替换四个自定义 PP。

已核读固定 DatasetSuite 的 groupBy function keys/map/flatMap 及 Row→String 分组保留原 value 列案例，并核对源 BasicOperators 的四字段分派；未运行 JVM Dataset 测试。[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖直接继承、四字段、原输出/序列重复与 ExprId、默认引用/自产/排序、分区透传、clone/孩子/序列重写与类型拒绝、零列/空序列、函数身份、临时 Any 接口和异常、持久字段禁止 std::any、mock 不执行孩子/回调。C++ 断言按用户要求**未编译、未运行**；本次仅执行文档/模块边界脚本和独立静态审查。

<a id="append-columns-with-object-definition"></a>
### AppendColumnsWithObjectExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala::AppendColumnsWithObjectExec`、`ObjectConsumerExec`、`ReferenceAllColumns.scala` 及 `SparkStrategies.scala:952–953`。[AppendColumnsWithObjectExec](../../modules/query/execution/include/lemo/execution/append_columns_with_object_exec.hpp)直接继承 ObjectConsumerExec，保留 func、inputSerializer、newColumnsSerializer、child 四字段；复用 [AnyFunction1 及临时调用域](#append-columns-definition)，没有额外 deserializer/class/schema 字段，没有继承普通 AppendColumnsExec 或 ObjectProducerExec。两个 NamedExpression 序列独立保留顺序、重复和空序列，结构键保留分组边界，不能因扁平表达式/输出相同而合并；函数按身份、表达式按结构比较。

output 仅为 inputSerializer 后接 newColumnsSerializer 的 toAttribute；不会自动将孩子的对象列添加到结果。outputPartitioning 直接透传孩子，outputOrdering 保持源默认空；不增加分布/排序要求、metrics 或 producedAttributes。表达式遍历按两组顺序，而 references 使用 ObjectConsumer 的 ReferenceAllColumns：仅来自实际 child.outputSet，不由 serializer.references 推导；即使两组皆空、output/expressions 皆空，也保留孩子对象列引用。inputObjectType 从孩子唯一属性的 native 类型与规划注解读取；Source 的单输出槽断言由既有封闭 GCBase 在分配前检查，零列、多列、两个重复槽均拒绝，但不擅加 JVM object 类型限制。

clone 保持函数和别名身份；表达式重写保持两组 NamedExpression 类型/边界；新孩子重建时再次检查唯一列，并重新派生 inputObjectType、分区与懒 references 缓存。原生展示不承诺 JVM 逐字节格式。执行体明确抛出 definition-only 未实现错误，不调用 child/func，不 unwrap 对象、不生成两个 schema、序列化两组结果或执行 UnsafeRowJoiner。

现有 LP AppendColumnsWithObject 及 EliminateSerialization 优化描述仍使用 NativeScalarCallable，生产 BasicOperators 未装配新 PP；受控函数适配、源对象 encoder/执行、原生 Worker pipeline 都未接，不能从定义推断 groupByKey/用户对象已可执行。计算仍由 DuckDB 承担，Any 的临时接口不进入 Task/wire 或持久计划值，未新增 C++ 逐行计算/serde。四个自定义 PP 尚未替换。

已核读固定 DatasetSuite 的 groupBy function keys/map/flatMap 与 Row→String 分组保留原列案例，并核对源 BasicOperators 对本节点的四字段分派；未运行 JVM 用例。[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖四字段、直接 consumer 组合、两组 output/表达式顺序与重复、同扁平序列的不同分组、引用/自产默认、分区与排序区别、空组、clone/类型拒绝、孩子类型/引用缓存更新、零/多/重复列拒绝，以及 mock 不执行孩子或函数。按用户要求 C++ 断言**未编译、未运行**；本次只执行文档与模块边界脚本，并做独立静态审查。

<a id="map-partitions-definition"></a>
### MapPartitionsExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala::MapPartitionsExec`、ObjectConsumerExec/ObjectProducerExec、ReferenceAllColumns，以及 `SparkStrategies.scala:916–917`。[MapPartitionsExec](../../modules/query/execution/include/lemo/execution/map_partitions_exec.hpp)保留 func、outputObjAttr、child 三字段，以既有 ObjectProducingExecNode<ObjectConsumerExec> 组合两个源角色；组合模板不是额外 PP，只有一份 SparkPlan/树/GC 基类。构造及换孩子保留恰一输出槽断言；inputObjectType 来自当前孩子唯一属性，输出、自产属性和 outputObjectType 由独立的 outputObjAttr 派生，公开 getter 保留该源字段。

引用按 ReferenceAllColumns 懒取实际孩子输出，即使 producedAttributes 与孩子属性重叠也不额外扣减；表达式遍历仅包含 outputObjAttr，不含函数或物理 child。outputPartitioning 透传孩子，outputOrdering 仍默认空，不另设分布、排序要求或 metrics。复制保留函数身份、属性/ExprId，重建孩子时清空派生引用缓存；表达式改写只接受 Attribute，结构 key 使用源函数身份、属性结构及 child。原生展示不承诺 JVM 文本逐字节一致。

[ObjectIteratorFunction1](../../modules/query/execution/include/lemo/execution/object_iterator_function1.hpp)保留源 `Iterator[Any] => Iterator[Any]` 的独立参数/返回类型域，补充依据为 Scala 2.13.16 Function1 的 apply/toString；默认 `<function1>`，不借用普通 Any=>Any/原生标量函数替代。**AnyIterator/AnyIterableOnce 仅有不含数据操作的名义继承关系，Iterator 的操作及执行实现尚未翻译**；native 临时 shared handle 不映射为行数组或 NativeBatchIterator。计划只保存受管回调 Member，不持久保存迭代器、增加 NativeQualification、Task/wire 编码或任何通用 SQL 值层。捕获的规划对象须由实际函数对象的 Member/Trace 持有；一般 Scala iterator/function 库及 compose/andThen 不属于本字段适配。

执行体明确抛出 definition-only 未实现错误，不调用 child、func，不构造/消费对象迭代器，也不 unwrap/wrap InternalRow。源按输入分区传入对象迭代器、返回迭代器后再包装输出；该计算、对象生命周期、异常/取消和 Worker 原生交接仍未迁移/验证。当前 native LP/BasicOperators 和封闭 Task 域没有本节点承接，不能由三字段定义推断 Dataset/R/Python 用户代码已可执行；源相邻 MapPartitionsInR 的 wrapper 分派也未迁入。实际计算仍归 DuckDB，不在 C++ 补第二套逐行对象计算/serde。四个自定义 PP 尚未替换。

已核读 DatasetSuite 的三分区 RDD→Dataset mapPartitions 各返回一值，以及 SPARK-40407 的分区迭代结果用例；仅作为源输入/输出边界依据，未运行 JVM 测试。[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖角色组合/单一根、三字段、独立对象类型/引用/自产属性、分区与默认排序、clone/函数与属性 key、表达式类型拒绝、孩子更换/缓存/一列验证，以及 mock 不执行孩子/回调。仅用空 opaque handle 核对回调签名，没有构造真实迭代器或声称迭代测试通过。C++ 断言按用户要求**未编译、未运行**；本次只执行文档/模块边界脚本，并做独立静态审查。

<a id="co-group-definition"></a>
### CoGroupExec 定义边界

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `objects.scala::CoGroupExec`、ObjectProducerExec、`SparkStrategies.scala:989–993` 和 `partitioning.scala::ClusteredDistribution`。[CoGroupExec](../../modules/query/execution/include/lemo/execution/co_group_exec.hpp)保留 func、keyDeserializer、leftDeserializer、rightDeserializer、leftGroup、rightGroup、leftAttr、rightAttr、leftOrder、rightOrder、outputObjAttr、left、right 十三字段；通过既有 ObjectProducingExecNode<BinaryExecNode> 组合，只有一个 SparkPlan/树/GC 根。它不是 ObjectConsumerExec，不限制任一孩子为一列；四个 Attribute 序列、两个 SortOrder 序列独立保持顺序、重复、空序列和结构边界。

输出、自产属性和对象类型由 outputObjAttr 派生；引用沿 QueryPlan 默认从全部字段表达式计算并扣除自产属性，不注入 ReferenceAllColumns。表达式遍历按三个 deserializer、四个 Attribute 序列、两个 ordering、outputObjAttr 的源字段顺序；类型改写分别保持 Attribute/SortOrder。函数按身份、字段表达式按结构/序列边界以及有序两个孩子构成 key；clone/换孩子保留其余字段。源没有 outputPartitioning/outputOrdering 覆写，即使孩子 SinglePartition 也保留 UnknownPartitioning(0)/空输出排序；metrics 仍为空。

requiredChildDistribution 对左右分组分别构造 ClusteredDistribution，没有任意一侧的 AllTuples 特判；空分组可以存在于 raw 定义，但请求分布时沿该分布类的非空要求拒绝。requireAllClusterKeys 默认在请求时沿 SQLConf.get 的 REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION 取得，requiredNumPartitions 保持 None，不冻结为额外 case 字段。requiredChildOrdering 是各侧分组属性的 ASC/NULLS FIRST 前缀后接该侧 data order；不能把左右排序混用或推为输出排序。

[CoGroupFunction3](../../modules/query/execution/include/lemo/execution/co_group_function3.hpp)保留 `(Any, Iterator[Any], Iterator[Any]) => IterableOnce[Any]` 的 key/left/right 参数顺序和独立返回域，默认 `<function3>`；补充固定依据为 Scala 2.13.16 Function3、IterableOnce、Iterator。[对象集合域](../../modules/query/execution/include/lemo/execution/object_iteration_domains.hpp)仅提供 Iterator <: IterableOnce 的抽象名义类型关系，让 iterator handle 可作为结果 handle；没有集合方法、数据字段、实体迭代器或库实现。`iterator = this`、hasNext/next、stepper/knownSize 和一般 Scala 集合库均未翻译。MapPartitions 的迭代器参数域同步引用该关系，原调用协议及 mock 不变。Any key 与 shared handles 只出现在临时调用签名，计划仅保存受管函数，未增加 NativeQualification、Task/wire、SQL 值层或行/列批次替代。

执行体明确抛出 definition-only 未实现错误，不执行左右输入、不 zipPartitions、分组/co-group、反序列化 key/对象、调用函数、展开 IterableOnce 或包装输出行。当前 native 标准 CoGroup LP/BasicOperators/Worker 对象路径未接；两侧共分区、空侧分组、异常/取消/生命周期和真实计算没有被验证。原生计算仍由 DuckDB 承担，不在 C++ 建另一套对象计算/serde。四个自定义 PP 尚未替换。

已核读固定 DatasetSuite 的 cogroup 左/右独有键、复杂数据，以及独立左/右/双侧/降序/表达式排序案例；未运行 JVM 测试。[定义断言](../../modules/query/execution/tests/spark_plan_test.cpp)覆盖十三字段、trait 单根、输出/引用/default 属性、两侧分布与 SQLConf 动态默认、排序前缀/重复/附加顺序、clone/孩子/key/类型重写与边界、空组按源拒绝，以及 mock 不执行输入/回调。抽象类型与空 handle 只作名义签名检查，不是集合运行证明。按用户要求 C++ 断言**未编译、未运行**；本次仅执行文档和模块边界脚本，并做独立静态审查。

<a id="map-groups-definition"></a>

### MapGroupsExec：八字段与批状态 companion（定义完成，执行 mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `objects.scala:394–456`、`ClusteredDistribution` 默认参数、`SparkStrategies.BasicOperators` 的 MapGroups 分派，以及 DatasetSuite 的 mapGroups/flatMapGroups/升降序 sortedGroups 用例；批入口另读 GroupStateTimeout.java、groupStateTimeouts.scala、LogicalGroupState.scala、EventTimeWatermark.delayKey、GroupStateImpl.createForBatch 及 FlatMapGroupsWithStateSuite 的 batch 状态用例。读取测试源码不表示运行过这些测试。

[MapGroupsExec](../../modules/query/execution/include/lemo/execution/map_groups_exec.hpp)直接组合 UnaryExecNode/ObjectProducerExec，使用同一受管树根；没有 ObjectConsumerExec 的单列输入限制。八字段依序为 func、keyDeserializer、valueDeserializer、groupingAttributes、dataAttributes、dataOrder、outputObjAttr、child。三个序列保留顺序、重复及独立边界；函数按身份，表达式按结构参与复制/相等/hash 和类型改写。output/producedAttributes/outputObjectType 沿 ObjectProducer；默认 references 从原表达式字段减去自产属性，不取所有 child 列。outputPartitioning 委托 child；outputOrdering 和 metrics 沿 SparkPlan 的空默认值，不透传 child 排序。

requiredChildDistribution 始终构造 ClusteredDistribution(groupingAttributes)，沿当前 SQLConf 的 requireAllClusterKeysForDistribution 默认值，不固定分区数；空分组在构造 PP 时保留，在请求该分布时由已有 ClusteredDistribution 拒绝，不换成 AllTuples。requiredChildOrdering 是每个分组键 ASC/NULLS FIRST，再接原 dataOrder，保留重复。复制孩子不重新生成函数；属性/SortOrder 序列仍受对应类型约束。

[回调域与批适配](../../modules/query/execution/include/lemo/execution/map_groups_functions.hpp)分别保留 `(Any, Iterator[Any]) => IterableOnce[Any]` 和 `(Any, Iterator[Any], LogicalGroupState[Any]) => IterableOnce[Any]`，默认 `<function2>`/`<function3>`。补充固定依据为 Scala 2.13.16 Function2/Function3；curried/tupled 等一般 Scala 函数库不在此适配内。Any、iterator/iterable/state shared handles 仅为临时调用域，计划只存函数 Member；没有通用值字段、NativeQualification、行/列批次替代或 Task/wire 编码。

companion apply 按源在构造时遍历 child.output，快照 metadata 是否**包含** `spark.watermarkDelayMs`，不读取条目值或绑定时钟。受管 BatchMapGroupsFunction2 保留原三参数函数、nullable timeoutConf 和 watermarkPresent；clone/换孩子复用原闭包，不重读新孩子的 watermark。闭包仍按身份相等；多次 apply 创建不同闭包。[GroupStateTimeout](../../modules/query/execution/include/lemo/execution/group_state_timeout.hpp)保留 Java 基类和三种 Scala case-object 子类型；工厂适配为 owner-local singleton，LogicalGroupState[S] 仅为空 trait 名义接口。它们不是 GroupStateImpl、状态存储或流算子，也不宣称迁移一般 Scala Product/Serializable 接口。

执行体明确抛出 definition-only 未实现错误，不执行孩子、分组、反序列化或调用函数。批适配闭包在每次调用的**状态创建位置**明确抛出另一条未实现错误，不传入 null/假状态、缓存状态或伪造 processing time/watermark；GroupStateImpl 的实时初值、状态读写、超时、异常及资源生命周期仍待独立实现。普通 companion 构造本身可以完成，不因未实现状态运行而丢掉源入口和捕获字段。原 LP 的 NativeScalarCallable 与 LogicalGroupState 函数适配、BasicOperators 生产分派和 Worker 执行未接；不据此声称 mapGroupsWithState 的批执行可用，更不纳入纯流处理实现或替换四个自定义 PP。

已补 C++ 定义断言覆盖八字段、引用/自产属性、默认属性、重复键/序列边界、分布配置、空分组拒绝位置、复制/类型改写、两个 mock 的调用边界、timeout 子类型身份及 watermark 捕获后换孩子不重算。遵守用户要求未编译、未运行这些断言；脚本级文档/模块边界检查与独立静态审查的实际报告单独交付，不外推对象、状态或执行能力。

<a id="python-sql-metrics-definition"></a>

### PythonSQLMetrics：self-type 与六个构造期指标（抽象定义完成）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `PythonSQLMetrics.scala` 全文、`SparkPlan.scala:65–68,100–107` 构造 Session/复制合同、`SQLMetrics.scala:142–176` 工厂和注册，以及 `SQLMetricsSuite.scala:938–967` 初值/更新用例。原始算子清单的 53 项按继承声明提取；本 trait 使用 `self: SparkPlan =>`，在此补充对应导航，不把它当作新增具体 PP 或扩增 157 节点分母。

[PythonSQLMetrics](../../modules/query/execution/include/lemo/execution/python/python_sql_metrics.hpp)保留源 self-type 约束，使用封闭角色与 `PythonSQLMetricsNode<Base>` 组合：Base 必须是 SparkPlan 子类，具体节点保持原 unary/binary/leaf 家族和唯一树/GC 根。组合 helper 是 C++ 适配工具，不是新的 Spark PP。当前 [WindowInPandasExec 定义](#window-in-pandas-definition)已实际组合该 trait；旧 EvalPythonExec/UDTF 尚未组合，MapInBatch/FlatMapGroupsInBatch 仍待翻译，不能从该组合推断 Python 执行可用。

| companion 描述分组 | key → 描述 | 工厂 / 原始初值 |
|---|---|---|
| pythonSizeMetricsDesc | pythonDataSent → data sent to Python workers；pythonDataReceived → data returned from Python workers | createSizeMetric / -1 |
| pythonTimingMetricsDesc | pythonBootTime → time to start Python workers；pythonInitTime → time to initialize Python workers；pythonTotalTime → time to run Python workers | createTimingMetric / -1 |
| pythonOtherMetricsDesc | pythonNumRowsReceived → number of output rows | createMetric / 0 |

protected pythonMetrics 是**构造期 eager val**，不是在 metrics 第一次访问时才注册。具体节点的 prepare 调用 prepare_python_metrics，沿当次真实构造 Session 的 SparkContext 创建并注册这六个指标，使用原工厂默认值；缺失 Session、缺失 Context 或 provider 异常在构造阶段明确失败，不创建默认 Context 或空指标替代。原 sum/size/timing 单位、负初值表示尚无更新、countFailedValues=false 沿既有 SQLMetrics 实现。源码没有给 map 的遍历/注册 ID 顺序保证，原生 std::map 不宣称与 JVM 迭代顺序一致。

public lazy metrics 的源初始化只返回已经建立的 pythonMetrics，无额外副作用；原生 getter 返回 map 视图的值副本，所有访问共享同一组 canonical SQLMetric 对象，不再注册或更换指标。protected val 以稳定 getter 表达；修改返回 map 不改变保留集合，修改其 metric cell 对两个访问入口都可见。字段经现有 SQLMetricMapLease 去除外部 shared_ptr 控制块并 qualification，只有已密封的原生 accumulator 被持久保存；没有新 graph-free 豁免、数据值层、Task payload 或查询回调。

组合 helper 保留并 Trace 实际构造 Session Member；它不是 case-class 字段，不进入结构 key。prepare_python_metrics_for_copy 现读取实际当前构造 Session：公开 makeCopy 由公共入口先激活原非空 Session，clone/换孩子则保持调用者环境，详见[复制合同](#spark-plan-copy-context-decision)。不跨 clone 共享同一 metric map，注册归属与入口分别由定义断言核对。真实已组合节点必须调用并维护这个准备/复制合同，本增量仅用封闭测试叶夹具说明它，不另建生产 PP 或执行路径。

已补 C++ 定义断言覆盖 self-type/单根约束、六个 key/描述/工厂/初值/注册、构造期失败、稳定 cell 身份、map 副本与 cell 更新、结构 key、原 Session 复制与 reset。断言依据为上述固定源码，遵守用户要求未编译、未运行；脚本级文档/模块边界检查和独立静态审查另报。实际 Python 运行、指标填充、Task 合并、UI 与取消/失败生命周期均未由本抽象验证；这不授权迁移纯 streaming 状态算子或相邻执行机制。

<a id="window-in-pandas-definition"></a>

### WindowInPandasExec：WindowExecBase 与 eager/lazy 指标组合（定义完成，执行 mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `WindowInPandasExec.scala` 全文、`WindowExecBase.scala` 全文、`SparkStrategies.Window:665–676`、PythonSQLMetrics、SQLMetrics 和 SparkPlan.makeCopy；测试源码实读 `python/pyspark/sql/tests/pandas/test_pandas_udf_window.py` 的 simple、without_partitionBy、bounded_simple 段，不能把这些 Python 计算用例说成已运行或已迁移。指标工厂/初值依据沿[PythonSQLMetrics owner](#python-sql-metrics-definition)。

[WindowInPandasExec](../../modules/query/execution/include/lemo/execution/python/window_in_pandas_exec.hpp)以 PythonSQLMetricsNode<WindowExecBase> 保持源 WindowExecBase + PythonSQLMetrics 组合和唯一 SparkPlan/GC 根；未用普通 WindowExec 替代。四字段依序为 windowExpression: Seq[NamedExpression]、partitionSpec: Seq[Expression]、orderSpec: Seq[SortOrder]、child。三个序列的类型、顺序、重复及边界独立保存；clone/换孩子/表达式改写保留或按源重建，函数/Session/指标缓存和环境配置均不额外进入 case-class key。

output 沿 WindowExecBase，为 child.output 后接窗口 NamedExpression.toAttribute，保留重复槽和 ExprId；outputPartitioning 与 outputOrdering 都委托 child，producedAttributes 沿源默认空集合，references 从三个原表达式字段推导。空 partitionSpec 请求 AllTuples；非空请求 ClusteredDistribution，不固定分区数，并按当前 SQLConf.requireAllClusterKeysForDistribution 读取源默认参数，不增加原生 WindowExec 的额外 bool case 字段。requiredChildOrdering 是 partitionSpec 的 ASC/NULLS FIRST 前缀，再接原 orderSpec，保留重复。既有 native WindowExecBase 尚未发出源空分组的 logWarning，保留此诊断差异；不将日志省略写成完整观测兼容。

构造期通过 PythonSQLMetrics 注册六个原指标，缺真实 Session/Context 或注册失败即构造失败。protected Session 只由既有 helper 保留，本节点使用新增只读 python_metrics_session getter 建立源 lazy metrics 的 `spillSize -> createSizeMetric(sparkContext, "spill size")`，不重复注册六个 Python 指标。第一次访问成功后缓存七个相同 metric cells，spill 的原始初值 -1；失败不缓存、下次重试。外部 active Session 改变不改变该注册上下文。复制按[公共入口分派](#spark-plan-copy-context-decision)选择 Session 创建六个新指标，spill 缓存保持冷态；首次访问复制节点 metrics 时再创建独立 spill cell。所有持久 map 沿现有 sealed SQLMetricMapLease，Session/字段/缓存均 Trace，不加入执行数据或新的 native qualification。

执行体在 doExecute 明确抛出 definition-only 未实现错误，不执行孩子、不创建 WindowInPandasEvaluatorFactory、不计算帧上下界、不启动 Python 或触碰 spill 数据。既有 SparkStrategies.Window 仍只承接原生 SQL window，不由本次节点定义自动开放 Python window 入口；生产分类/策略、Python evaluator/runner、实际指标填充及 Task/Worker 生命周期仍未迁移，四处自定义 PP 尚未替换。没有从字段和指标推导 bounded/unbounded pandas window 已支持。

已补 C++ 定义断言覆盖四字段及默认属性、重复窗口槽、分布/排序、环境默认值、clone/孩子替换/typed rewrite、六 eager + 一 lazy 指标、原 Session/失败重试/复制隔离以及执行 mock。使用 NamedExpression 元数据夹具，不执行任何 SQL window 或 Python 值计算。遵守用户要求未编译、未运行 C++ 断言；脚本级文档/模块边界检查及独立静态审查报告单独交付，不外推帧算法、spill 或分布式行为。

<a id="script-io-schema-definition"></a>

### ScriptTransformationIOSchema：物理脚本 I/O 元信息（所需抽象定义完成）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `BaseScriptTransformationExec.scala:356–402`，以及 BaseScriptTransformationSuite 中 defaultIOSchema、schemaLess 和上游异常传播用例；补充固定 Scala 2.13.16 immutable Map.scala 的 withDefault/WithDefault 源码，核对 apply 与 get/contains/iterator 的区别。读取测试源码不代表运行脚本或执行这些测试。

[ScriptTransformationIOSchema](../../modules/query/execution/include/lemo/execution/script_transformation_io_schema.hpp)保留独立的物理类型，与既有逻辑 ScriptInputOutputSchema **不是别名或同一类型**。九字段依序为 inputRowFormat、outputRowFormat、inputSerdeClass、outputSerdeClass、inputSerdeProps、outputSerdeProps、recordReaderClass、recordWriterClass、schemaLess。四个属性序列保留顺序和重复；Option 字段保留 None/Some(空串)，schemaLess 独立保存。复用逻辑 descriptor 的 owned 九字段存储、相等和 native hash 工具，物理类仍有自己的构造/getter/default/companion 和两个派生 map；native hash 保证相等对象一致，不保证 JVM 数字 hash 相同。没有以两个派生 map 取代原序列或参与 case-class key。

inputRowFormatMap/outputRowFormatMap 按源在构造时执行 Seq.toMap，重复键取最后值，然后包只影响 apply 的默认查询；显式 entries 不与默认表合并。`apply(k)` 先查显式条目，再查 defaultFormat，两个 map 都没有该键时明确抛出原生 out_of_range；`get(k)`/`contains(k)`/`entries()` 只看显式条目，查询默认键不会插入 map。显式未知键可正常返回；显式空字符串不会被默认值覆盖。ScriptRowFormatMap 是该返回值域的 C++ 适配工具，不是新 PP、SQL map 值或通用 Scala 集合实现。

| defaultFormat 的源键 | 默认元信息字符串 |
|---|---|
| TOK_TABLEROWFORMATFIELD | 单个 control-A 字符（U+0001） |
| TOK_TABLEROWFORMATLINES | 单个换行字符 |
| TOK_TABLEROWFORMATNULL | 两字符 `\N` |

defaultIOSchema 保留四个空序列、四个 None 和 schemaLess=false；两个派生 map 的显式 entries 仍为空。companion apply(ScriptInputOutputSchema) 逐项复制九字段并建立新的派生 map，不与可变 native 逻辑 descriptor 共享可变存储。普通 native 值复制保留原字段和 map 默认查询行为。一般 Scala Product/Serializable/集合转换库不在本字段适配内。

该 final 类型只含自有字符串、属性序列、Option、bool 及派生字符串 map，经独立 NativeQualification 进入规划元数据；没有外部共享控制块、规划指针、回调、加载的 SerDe/reader/writer 类或数据对象。这里只保存描述如何处理输入/输出的**配置文字**，不实现逐行 serde、值转换、脚本进程、writer thread、Hadoop/Hive 或 Task/wire 协议。

本 IOSchema 增量仅描述物理元数据；后续 [Base/Spark 脚本 PP](#script-transformation-definition)及 [Hive 脚本 PP](#hive-script-transformation-definition)已分别补定义，实际脚本执行仍未迁移，不新增执行路径或据定义标注运行支持。已补 C++ 定义断言覆盖九字段/相等与复制、默认字符、重复键右偏、raw 序列与派生 map 身份区别、apply/get/contains/entries 默认语义、未知键/空值和逻辑输入快照隔离。断言未编译、未运行；脚本级文档/模块边界检查及独立静态审查报告单独交付，不外推实际文本读写或失败清理。

<a id="create-variable-definition"></a>

### CreateVariableExec：三字段与 ExpressionsEvaluator 接口（定义完成，run mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `command/v2/CreateVariableExec.scala` 全文及 ExpressionsEvaluator 全文；另读 DeclareVariableParserSuite 的 default/originalSQL/replace/非确定性默认值用例、SubExprEvaluationRuntime 的构造/代理/缓存/异常链和其 suite 的容量、输入切换、非确定性排除用例。读取测试不代表运行 SQL 变量或公共子表达式计算。表达式 helper 的接口、已采纳准备路径和 mock 依赖归[表达式 owner](catalyst-expressions.md#expressions-evaluator-definition)。

[CreateVariableExec](../../modules/query/execution/include/lemo/execution/command/v2/create_variable_exec.hpp)保留源 `command.v2` 身份，组合既有 LeafV2CommandExec 与 ExpressionsEvaluator；后者没有 SparkPlan self-type，也不添加第二树根。三字段依序为 resolvedIdentifier: ResolvedIdentifier、defaultExpr: DefaultValueExpression、replace: Boolean。标识符是受管非 child 逻辑节点，PP 仍是叶；defaultExpr 是唯一表达式参数，保持具体包装类型和 originalSQL，类型改写不能换成普通 Literal。output 为空，producedAttributes 沿 V2 的空 outputSet，references 从默认表达式子树推导，未因 COMMAND 身份强行清空引用。Session 沿既有 native V2 适配显式供给并 Trace，不进入三个 case-class 字段或 key。

复制保留标识符/默认表达式/replace 及原 Session；结构相等/hash 比较标识符与默认表达式的原结构及 replace，originalSQL 的差异不能被 Literal 值相同抹掉。构造不评估默认值、不改写大小写、不补/删 namespace，不以已存在的 TempVariableManager 代替完整 PP 定义。

run 在任何变量初始化或 manager 查找前明确抛出 definition-only 未实现错误，不返回成功空结果。源先取 scripting/session managers、prepareExpressions(false)、initializeExprs(0)、eval 为 Literal，再按 caseSensitiveAnalysis 规范化 Identifier、构造 VariableDefinition，并仅在 FakeLocalCatalog 时选本地 scripting manager，否则选 session manager；这些执行步骤与变量创建/replace 均未安装。默认值实际计算必须经既有 DuckDB 边界确定，不引入 C++ eval 或 SQL 值缓存。生产 COMMAND、SQL scripting、本地/会话 manager 接线和副作用/异常传播仍待迁移，既有 manager 自身能力独立。

已补 C++ 定义断言覆盖三个字段、非 child 标识符/单个表达式/空输出、大小写和原 SQL 保留、Session/clone/key、typed rewrite 和两次 mock 失败不缓存为空成功；helper 断言覆盖逐个 stateful 复制、关闭 SE 的有效准备路径、默认 initialize、按 Nondeterministic 角色识别初始化，以及运行依赖的明确拒绝。遵守用户要求未编译、未运行；脚本级文档/模块边界检查与独立静态审查报告另报，不外推变量、RNG 或 SE 运行能力。

<a id="set-variable-definition"></a>

### SetVariableExec：V2CommandExec 与 UnaryLike（定义完成，run mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `command/v2/SetVariableExec.scala` 全文、VariableReference 全文和 QuotingUtils 的条件引用规则；另读 SqlScriptingExecutionSuite 的 session SET、local qualified SET、local/session 分离和重复赋值用例。测试源码只用于边界取证，不代表运行变量赋值或脚本。

[SetVariableExec](../../modules/query/execution/include/lemo/execution/command/v2/set_variable_exec.hpp)通过 `V2CommandExecNode<UnaryLike<SparkPlan>>` 组合 V2 角色与实际 UnaryLike 根（见[公共组合合同](#v2-command-composition)），对应源 V2CommandExec with UnaryLike[SparkPlan]；没有替成 UnaryExecNode 或 LeafV2CommandExec。两个字段为有序 variables: Seq[VariableReference] 和 query: SparkPlan，query 同时是唯一 child，仅存一份并 Trace。原始目标序列保留类型、顺序、重复、空列表及每个 canFold 值，不在构造时去重或替换为属性/标识符列表；重复赋值、匹配列数等合法性归分析/执行阶段，保留原始字段不证明相应 SQL 合法。output 为空，producedAttributes 沿 V2 outputSet；目标表达式本身为非 Attribute 叶，references 为空，未把 query.output 强行加入引用。outputPartitioning/outputOrdering 沿 SparkPlan 的 UnknownPartitioning(0)/空默认值，不透传 query 属性。

clone 保留实际 Session 与完整序列，Session 不进入源 key；序列/各目标结构参与 key，query 由真实树 child 纳入。withNewChild(query) 只替换 query；表达式改写必须保持 VariableReference 类型，不能改成 Literal 或普通 Attribute。所需[VariableReference 定义](catalyst-expressions.md#variable-reference-definition)另归表达式 owner，定义中保留 varDef/currentValue 的快照而非自动查询 manager。

run 在 query.executeCollect 前明确抛出 definition-only 未实现错误，不收集 RHS、不读 row.get、不创建 Literal、不查 manager 或赋值。源正常执行的 0 行逐目标写 NULL、>1 行 ROW_SUBQUERY_TOO_MANY_ROWS、1 行按目标序号/类型赋值，以及 caseSensitiveAnalysis 名字规范化、FakeLocalCatalog/FakeSystemCatalog 选择与缺失变量异常，均仍未安装；本次不移植 private setVariable 的 Any 值处理或引入 C++ 通用 SQL 值层。生产 COMMAND、变量解析与 local/session manager 接线仍有缺口，既有 manager 自身能力独立。

已补 C++ 定义断言覆盖两字段/UnaryLike 实际类型、目标顺序重复、child/默认属性、clone/key/typed rewrite/空目标，以及两个 mock 失败前 RHS collect 计数为零；同时补配套 VariableReference 的字段/类型/引用/快照与显示合同。遵守用户要求未编译、未运行；脚本文档/模块边界检查及独立静态审查报告另报，不外推 RHS 行数处理、赋值副作用或脚本生命周期。

<a id="drop-variable-definition"></a>
### DropVariableExec：LeafV2CommandExec 与 DataTypeErrorsBase（定义完成，run mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `command/v2/DropVariableExec.scala`、`sql/errors/DataTypeErrorsBase.scala` 全文及 QuotingUtils 的引用规则；核读 DropVariableParserSuite 的 TEMPORARY/VAR/IF EXISTS 与拒绝语法、QuotingUtilsSuite 的标识符引用用例。这里只取源码合同，未运行 Spark 测试。

[DropVariableExec](../../modules/query/execution/include/lemo/execution/command/v2/drop_variable_exec.hpp)组合实际 LeafV2CommandExec 与无状态 [DataTypeErrorsBase](catalyst-trees.md#data-type-errors-base)。两个字段是单个 String name、Boolean ifExists；构造与 copy 保留原始大小写、空白、点号、反引号和空串，不预先拆成 Seq、trim 或规范化。实际 Session 沿命令基类保留，不进入源 case-class 字段键。child、expression、output 和 references 为空；clone/结构相等及哈希保留两个独立字段。

源 run 按 caseSensitiveAnalysis 决定 Locale.ROOT 小写规范化，从 session tempVariableManager.remove 删除；缺失且 ifExists=false 时抛 VARIABLE_NOT_FOUND，诊断标识符含 system/session/name。当前 run 在这些步骤前明确抛 definition-only 错误；没有访问 manager、删除变量或返回伪成功，也未接生产 COMMAND 路径。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增字段、trait、copy、键、两种 flag 和辅助接口断言；按用户要求未编译、未执行这些 C++ 断言。四个自定义 PP 偏差仍未替换。

<a id="aggregate-in-pandas-definition"></a>
### AggregateInPandasExec：UnaryExecNode 与 PythonSQLMetrics（定义完成，执行 mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `execution/python/AggregateInPandasExec.scala` 全文、PythonUDF.scala 的 PythonFuncExpression/UnevaluableAggregateFunc/PythonUDAF/PrettyPythonUDF、Expression.scala 的 NonSQLExpression 与 typeSuffix、SessionWindow.marker 和 PythonRunner 的 evalType=202。核读 PythonUDFSuite 的 SPARK-39962 全局聚合列序、SPARK-34265 指标以及 PythonUDAF pretty name 用例；未运行 Spark/Python 测试，不以这些源码认证本项目执行。

[AggregateInPandasExec](../../modules/query/execution/include/lemo/execution/python/aggregate_in_pandas_exec.hpp)实际组合 UnaryExecNode 与 PythonSQLMetrics，只有 groupingExpressions: Seq[NamedExpression]、aggExpressions: Seq[AggregateExpression]、resultExpressions: Seq[NamedExpression]、child 四个源字段。序列保留顺序、重复和空列表；output 构造时由 resultExpressions.toAttribute 保存，producedAttributes=AttributeSet(output)，outputPartitioning 透传 child，outputOrdering 沿 SparkPlan 空默认值。表达式遍历按三个字段组处理，复制重建 output 和派生字段；实际 Session 沿指标 helper 捕获，不添加源 case-class 字段。

sessionWindowOption 构造时选择首个 metadata **含有** `spark.sessionWindow` 的分组表达式，标记值 false 仍算存在；groupingWithoutSessionExpressions 过滤所有与它 semanticEquals 的组键，而非只删一个槽。udfExpressions 构造时对每个 aggregateFunction 强转为真正的 [PythonUDAF](catalyst-expressions.md#python-udaf-definition)，普通 aggregate 不能占位通过。空组键要求 AllTuples，否则完整原始组键构造 ClusteredDistribution（沿源读取当前 SQLConf 默认值）；required ordering 为非 session 组键后接单个 session 表达式，或原始组键，各项 ASC/NULLS FIRST。

PythonSQLMetrics 沿既有完整 helper 构造时创建六项指标，无 WindowInPandas 的 spillSize；读取保持单元身份，clone 在原实际 Session 新建独立指标。doExecute 明确 mock，在 child 执行前拒绝；未执行输入投影/分组、Arrow worker、更新会话迭代、HybridRowQueue/完成监听器及错误清理，不增加 C++ 行计算或跨语言环境。生产策略与原生分析白名单仍未开放本节点，现有普通 DuckDB 聚合独立。

[aggregate_exec_test.cpp](../../modules/query/execution/tests/aggregate_exec_test.cpp)新增四字段、eager output/cast、两种组键域、marker 存在/语义过滤、分布/排序、指标/Session/copy、表达式重写与明确 mock 断言；C++ 未编译、未运行，定义完成不代表 Pandas 聚合运行支持。四个自定义 PP 偏差未替换。

<a id="append-data-v1-definition"></a>
### AppendDataExecV1 与 sealed V1FallbackWriters（定义完成，run/自定义指标工厂 mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `V1FallbackWriters.scala` 全文、`V1Write.java`、`CustomMetric.java`、`CustomTaskMetric.java`、继承的 Write.java、SQLMetrics.createV2CustomMetric 与 CustomMetrics.buildV2CustomMetricTypeName。核读 V1WriteFallbackSuite 的 append、SPARK-41437 一次分析、SPARK-33492 刷新、SPARK-50315 成功/失败均回报指标及 provider overwrite=false 断言；CustomMetricsSuite 核读类型名/空数组/未支持指标用例。未运行上游测试，不将这些案例当成本项目支持。

[AppendDataExecV1](../../modules/query/execution/include/lemo/execution/datasources/v2/append_data_exec_v1.hpp)直接继承 [V1FallbackWriters](../../modules/query/execution/include/lemo/execution/datasources/v2/v1_fallback_writers.hpp)，后者实际组合 LeafV2CommandExec 与已有 SupportsV1Write，只有一个 SparkPlan/GC 根；以私有基类构造和仅 Append/Overwrite 友元保留 sealed 域。其另一个具体类型 [OverwriteByExpressionExecV1](#overwrite-by-expression-v1-definition)已独立补齐。公开抽象 table/refreshCache/write 和继承 plan、公开 run override 均保留。

四个 case 字段为独立的 SupportsWrite table、LogicalPlan plan、Function0[Unit] refreshCache、V1Write write。函数沿既有受管 UnitFunction0，表能力/写对象/回调采用源引用身份，logical plan 按结构参与键；实际 Session 沿 V2 基类保留，不加入源 case key。字段均持有并 Trace，LP 不成为 physical child 或 expression；output/producedAttributes/references 为空，分布/排序沿默认值。copy 保留四字段并重新初始化基类的 eager metrics，表达式遍历不会下钻该 LP。

源 metrics val 在构造时调用实际 write.supportedCustomMetrics，按顺序取 name、创建 metric，之后 toMap 按同名最后项覆盖；当前保留 eager 位置、逐项工厂调用和右侧覆盖结构。空声明得到空的受管 SQLMetricMapLease，不读取 SparkContext；非空项使用实际 Session SparkContext 并调用 [SQLMetrics 工厂](../../modules/query/execution/include/lemo/execution/metric/sql_metrics.hpp)。源工厂使用 CustomMetrics 的 JVM 类名类型标记并注册 description/countFailedValues=false；当前该工厂明确抛 definition-only 错误，**不能成功构造带自定义指标的本节点**，不返回伪空 map、不伪造 JVM 类名或注册事实。已构造的空 metrics 不随 writer 后续变化重读；新 copy 会读取新声明并可因 mock 失败。

[V1Write](catalyst-catalog.md#v1-write-definition)保留真实继承 Write 和 toInsertableRelation 的原参数域；两个自定义指标接口全部方法和初始值常量已补，不引入聚合值/行 codec。源 run 的 try 写入与刷新、finally 驱动指标 set/post 作为已核读但未实现机制保留，当前 run 在所有这些步骤前抛明确 mock；既有 SupportsV1Write 默认 writeWithV1 也仍 mock。没有 relation/Dataset 插入、缓存失效、事件发布、Worker 数据或 metadata 提交行为；既有 PG 写出路径独立。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增四字段/单根、复制/键、LP 边界、eager 读取与 copy 重读、空 map 快照/非空工厂拒绝、指标接口和 run 无副作用断言。C++ 未编译/未运行，不声明 V1 fallback、非空 custom metrics 或恢复清理已支持；四个自定义 PP 偏差未替换。

<a id="overwrite-by-expression-v1-definition"></a>
### OverwriteByExpressionExecV1（定义完成，继承 run mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `V1FallbackWriters.scala:42–57` 及全文共享基类，核读 V1WriteFallbackSuite 的 overwrite by truncate、SPARK-33492 overwrite 刷新、SPARK-50315 成功/失败均回报指标和 provider 的 overwrite=false 断言。本项目未运行这些用例；写入原子性依赖目标 provider，不能由节点名称推导原子覆盖。

[OverwriteByExpressionExecV1](../../modules/query/execution/include/lemo/execution/datasources/v2/overwrite_by_expression_exec_v1.hpp)与 AppendDataExecV1 是 sealed V1FallbackWriters 下两个独立具体类型，互不继承；四字段严格为 SupportsWrite table、LogicalPlan plan、Function0[Unit] refreshCache、V1Write write。没有添加 V2 同名家族的 deleteExpr/filter，或额外 overwrite 布尔值；源覆盖/截表模式由已准备的 writer/provider 承载，共享 writeWithV1 仍以 overwrite=false 插入。当前构造不调用表 builder、读取 schema、生成过滤器或截表。

原字段均受管持有并 Trace，LP 不成为物理 child/inner child/expression；actual Session 沿 V2 基类保留，字段键为表/写对象/回调引用身份和 LP 结构。即使四字段完全相同，Append 与 Overwrite 仍不相等。output、producedAttributes、references 为空，分布/排序沿 leaf 默认值；clone/表达式复制保持具体类型和四字段，重新初始化 eager metrics。其空声明快照和非空工厂拒绝沿[共享基类定义](#append-data-v1-definition)，没有增加新的指标权威或实现工厂。

run 继承基类明确 mock，在 relation/Dataset、insert、refresh、finally driver 指标更新/事件发布前拒绝；生产 writer 策略及 provider 生命周期仍未接，不把既有 PG 覆盖写出当成本节点执行。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增类型区别、四字段/独立键、clone/LP 边界、eager/copy 指标、默认属性及无副作用拒绝断言，未编译/未运行。四个自定义 PP 偏差未替换。

<a id="atomic-replace-table-definition"></a>
### AtomicReplaceTableExec（定义完成，run mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `ReplaceTableExec.scala` 的 AtomicReplaceTableExec 全文、StagingTableCatalog.java/StagedTable.java 全文及 DataSourceV2Utils.commitMetrics/commitStagedChanges；源码只用于定义与运行边界取证，不代表运行原子替换。核读 DataSourceV2SQLSuite 的 ReplaceTable、缺表/提交前掉表、SPARK-34039 缓存失效，以及 StagingInMemoryTableCatalog 的 stage/commit/abort 分工；RTAS 场景只作共享 provider 边界证据，不认证本节点执行。

[AtomicReplaceTableExec](../../modules/query/execution/include/lemo/execution/datasources/v2/atomic_replace_table_exec.hpp)直接继承 LeafV2CommandExec，保留 StagingTableCatalog catalog、Identifier **identifier**、Array[Column] columns、Seq[connector.Transform] partitioning、TableSpec、orCreate、invalidateCache 七字段；identifier 没有沿用普通 ReplaceTable 的 ident 名。catalog 保留 staging 静态域，回调仍为 `(TableCatalog, Table, Identifier) => Unit`，没有拆合普通替换节点。数组/回调/catalog 按身份，Identifier/TableSpec/Transform 序列沿既有值合同参与键；字段均受管持有/Trace，Session 与两个派生 val 不进入 case key。

tableProperties 在构造时沿现有 CatalogV2Util 转换（含当前可信 owner），随后 metrics val 调用 [DataSourceV2Utils.commit_metrics](../../modules/query/execution/include/lemo/execution/datasources/v2/data_source_v2_utils.hpp)。**即使 catalog 声明空指标，也先读取实际 Session SparkContext**，再读取 catalog.supportedCustomMetrics；helper 保留 name→工厂→同名右侧覆盖结构。非空项继续调用已声明的 SQLMetrics.createV2CustomMetric 明确 mock，不能成功构造带 custom metrics 的本节点；空声明保持稳定空 map，clone 重算 owner/指标声明。这里只移植该 companion 方法，不宣称整个 DataSourceV2Utils、commitStagedChanges 或反射插件已迁入。

output/producedAttributes/references/expressions 为空，物理叶无 query child；ordering/partitioning 沿默认值。clone 保留七字段及原实际 Session、共享 Column 数组槽位，表达式遍历不把目录描述或 Transform 当成 SQL 表达式。所需 [staging 接口](catalyst-catalog.md#staging-table-definition)全部声明及默认重载已补，新增 TransformArray 复用原 metadata array，保留数组身份/长度/可变槽/null，未创建 SQL 值编解码。

源 run 存在时 load→invalidateCache，再按 orCreate 选择 stageCreateOrReplace，或在存在时 stageReplace；缺失/并发 NoSuchTable 按源转换错误。其私有提交 helper 委托 Utils 的失败回调以提交及失败中止。当前 **run 在所有这些动作前明确 mock**，没有 stage、commit、abort、cache 失效、catalog 查找或表头变更；提交失败后的异常/中止/未知结果恢复未移植，既有 metadata 服务仍拥有真实 snapshot 提交。接口和节点定义不证明原子性或可恢复发布。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增七字段/独立键、类型区别、eager 空指标/Context 获取顺序及失败、clone owner/指标重算、数组槽位和 staging 默认重载/允许空返回、mock 无 provider/提交动作断言；C++ 未编译/未运行。四个自定义 PP 偏差未替换。

<a id="create-table-as-select-definition"></a>
### CreateTableAsSelectExec 与 V2CreateTableAsSelectBaseExec（定义完成，run/helper mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `WriteToDataSourceV2Exec.scala:67–93/669–704`。核读 DataSourceV2SQLSuite 的 CTAS V2 选择、重复 collect/take、已存在报错、IF NOT EXISTS 保留旧数据及 nullable schema；未运行 Spark 用例，未以这些运行测试认证本项目 CTAS。

[CreateTableAsSelectExec](../../modules/query/execution/include/lemo/execution/datasources/v2/create_table_as_select_exec.hpp)直接继承 [V2CreateTableAsSelectBaseExec](../../modules/query/execution/include/lemo/execution/datasources/v2/v2_create_table_as_select_base_exec.hpp)，父类保留 LeafV2CommandExec 家族及空 output。七个源字段为 TableCatalog catalog、Identifier ident、Seq[connector.Transform] partitioning、**LogicalPlan query**、TableSpec、Map writeOptions、ifNotExists；query 没有改为 SparkPlan 或 physical child，writeOptions 与 TableSpec.options 不合并。catalog 按引用身份，identifier/Transform 有序序列/query/TableSpec/options/flag 按既有值或结构合同参与键。字段均 Trace，Session 保留在 V2 基类，不进入源 case key。

properties val 构造时沿现有 CatalogV2Util 从 TableSpec 转换并捕获当前可信 owner；writeOptions 保持原始空键/值，独立交给未来写路径。clone 保留七字段与原 Session并重算 properties，派生 owner 不进入相等/hash。空 output/producedAttributes/references/expressions、物理叶及保守 partition/order 默认值保留；本节点不增加 metrics 或 eager SparkContext 调用。表达式重写不下钻 query LP。

父类完整保留 protected 可覆写 getV2Columns(StructType, forceNullable): Array[Column]、writeToTable(TableCatalog, Table, writeOptions, Identifier, LogicalPlan, overwrite): Seq[InternalRow]。native 复用 PlanSchema、ColumnArray、实际目录/Table 和受管 LP，以及既有 CollectedPlanResult 行结果合同；两方法均明确 mock，不返回假空 schema/行。源前者 removeInternalMetadata→CharVarchar raw schema→可空调整→Column 转换，后者建立 V2 relation/按 overwrite 选择命令、executePlan/assertCommandExecuted、提交 staging，失败则 staged abort 或普通 drop。本次只核读该调用链，未移植内部 helper 算法、提交或失败回滚。

源 run 会检查表存在及 ifNotExists，建表或按 INSERT privilege 回读，再调用 writeToTable(overwrite=false)。当前 run 在目录查找、建表、query 分析、数据写入及清理前明确 mock；生产 COMMAND/CTAS 前端门禁不变，普通 CTAS 无源原子保证，[原子 CTAS 定义](#atomic-create-table-as-select-definition)已随后补齐，[普通 RTAS 定义](#replace-table-as-select-definition)已随后补齐，[原子 RTAS 定义](#atomic-replace-table-as-select-definition)也已补齐；四种 CTAS/RTAS 的执行均未开放。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增七字段独立键、LP/物理叶边界、options 隔离、owner/clone、父 helper 两 flag 下拒绝和 run 无调用断言，C++ 未编译/未运行。四个自定义 PP 偏差未替换。

<a id="atomic-create-table-as-select-definition"></a>
### AtomicCreateTableAsSelectExec（定义完成，run mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `WriteToDataSourceV2Exec.scala:102–132`、同文件 V2CreateTableAsSelectBaseExec 全文，以及 DataSourceV2Utils.commitMetrics/commitStagedChanges 的已核读调用链。DataSourceV2SQLSuite 的 V2 CTAS、重复结果入口、nullable schema、IF NOT EXISTS 用例包含普通/atomic 目录或其公共边界；仅核读，未运行或据此认证本项目原子写入。

[AtomicCreateTableAsSelectExec](../../modules/query/execution/include/lemo/execution/datasources/v2/atomic_create_table_as_select_exec.hpp)直接继承 [同一 CTAS 父类](#create-table-as-select-definition)，与普通 CreateTableAsSelectExec 互不继承。七字段为 **StagingTableCatalog** catalog、Identifier ident、Seq[connector.Transform] partitioning、LogicalPlan query、TableSpec、writeOptions、ifNotExists；不把目录缩为普通 TableCatalog、LP 改成 physical child、或将 writeOptions 合入 TableSpec.options。所有字段受管保留并 Trace，七项独立参与 key/hash，Session 和派生 val 在 case key 外。

构造先计算 properties（含当前可信 owner），再读取实际 Session SparkContext 并调用既有 commitMetrics；空指标也获取 context，非空项仍在 SQLMetrics.createV2CustomMetric 明确 mock，不伪造反射类型名/注册。已构造 map 不随 catalog 后续声明变化重读；copy 保留七字段和原 Session，但重新取得 owner/context/指标。空 output、references、producedAttributes、expressions 和叶子默认 partition/order 不变；clone/表达式遍历不下钻 LP。

源 run 先检查存在/ifNotExists，stageCreate，若返回 null 则按 INSERT privilege load，最后 writeToTable(overwrite=false)；共享父 helper 按 staged 表 commit 或失败 abort。当前 run 在目录查找、stage/回读、query 执行、commit/abort 前拒绝，父两个 helper 也仍 mock。没有建立原子发布/未知结果恢复或修改 metadata 服务职责，生产 COMMAND/CTAS 门禁继续保留。

同一受管目录类型的 `Table::Ptr = PlanningBorrow<const Table>` native 别名补齐了已被 invalidate-cache 接口及共享夹具使用、但原 Table 头未声明的拼写；只为既有 Table 引用域命名，不新增源字段、对象布局、所有权或 wire 类型。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增别名类型断言、七键/类型区别、eager/copy/context 失败与 source mock 边界；C++ 未编译/未运行，stage/数据提交和失败清理未验证。四个自定义 PP 偏差未替换。

<a id="replace-table-as-select-definition"></a>
### ReplaceTableAsSelectExec（定义完成，run mock）

固定依据 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `WriteToDataSourceV2Exec.scala` 的 ReplaceTableAsSelectExec 全文及同文件 CTAS 父类。核读 DataSourceV2SQLSuite 的 RTAS 替换 schema/数据、CREATE OR REPLACE 缺表、缺表报错、重复结果入口及 SPARK-33492 缓存失效。原子目录的并发掉表场景不用于认证本节点；全部用例只读，未运行。

[ReplaceTableAsSelectExec](../../modules/query/execution/include/lemo/execution/datasources/v2/replace_table_as_select_exec.hpp)直接继承既有 V2CreateTableAsSelectBaseExec，与 CTAS 互不继承。八字段依次为 TableCatalog catalog、Identifier ident、Seq[connector.Transform] partitioning、LogicalPlan query、TableSpec、writeOptions、**orCreate**、`(TableCatalog, Table, Identifier) => Unit` invalidateCache；保留既有 InvalidateTableCacheFunction3，未改为无参刷新或增添 staged 目录字段。LP 不是物理 child/inner child/expression，writeOptions 与 TableSpec.options 独立。

catalog/回调按引用身份，其他字段沿既有 identifier/Transform 值、LP/TableSpec 结构、Map/flag 合同参与 key/hash，全部受管持有/Trace；相同回调捕获的两个函数对象仍是不同字段身份。properties val 构造时转换 TableSpec 并捕获当前可信 owner，copy 保留八字段和实际 Session、重算 properties；不增加 metrics 或 eager SparkContext 调用。空 output/producedAttributes/references/expressions 及叶子默认 partition/order 保留，元数据遍历不下钻 LP/回调。

源运行是存在则 load→invalidateCache→drop，不存在且 !orCreate 则报错，之后 create（或按 INSERT privilege 回读）→writeToTable(overwrite=true)。源码明确这一普通路径可能在后续创建/写入失败或新表不支持写时失去已删除的旧表，不能给它添加原子回滚承诺。当前 run 在这些动作前明确 mock；父类 schema/write 两 helper 也仍 mock，没有查表、回调、drop/create、query 执行或失败清理，生产 COMMAND/RTAS 未接。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增八字段独立键、与 CTAS 类型区别、回调类型/身份、eager owner/copy、LP 边界/默认属性及两种 orCreate 无调用拒绝断言，未编译/未运行；实际替换、缓存和恢复未验证，四个自定义 PP 偏差未替换。

<a id="atomic-replace-table-as-select-definition"></a>
### AtomicReplaceTableAsSelectExec（定义完成，run mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `WriteToDataSourceV2Exec.scala` 的 AtomicReplaceTableAsSelectExec 全文、CTAS 父类，以及已核读的 DataSourceV2Utils.commitMetrics/commitStagedChanges。DataSourceV2SQLSuite 的原子/普通 RTAS 替换、缺表、提交前掉表、CREATE OR REPLACE、重复结果入口和 SPARK-33492 失效案例仅作来源证据，未运行或认证本项目提交语义。

[AtomicReplaceTableAsSelectExec](../../modules/query/execution/include/lemo/execution/datasources/v2/atomic_replace_table_as_select_exec.hpp)直接继承既有 V2CreateTableAsSelectBaseExec，与普通 RTAS 互不继承。八字段为 **StagingTableCatalog** catalog、Identifier ident、Seq[connector.Transform] partitioning、LogicalPlan query、TableSpec、writeOptions、orCreate、`(TableCatalog, Table, Identifier) => Unit` invalidateCache。目录不降为普通 TableCatalog，回调仍接受源 TableCatalog/实际旧 Table/Identifier 三域；LP 不变成物理 child，writeOptions 与 TableSpec.options 独立。

字段均受管持有/Trace，catalog/回调引用身份及其他值/结构字段独立参与 key/hash；Session 和派生 properties/metrics 不进入 case key。构造先转换 TableSpec/properties，再读取实际 Session SparkContext、调用既有 commitMetrics；空声明也读取 context，非空项明确在现有 custom factory mock 拒绝。clone 保留八字段/原 Session，重算可信 owner 与指标声明；已构造 map 不随 catalog 后续改变重读。output/producedAttributes/references/expressions 为空，物理叶及默认 partition/order 保留，表达式遍历不下钻 query 或回调。

源 run 先 getV2Columns，再在存在时 load→invalidateCache；orCreate 选 stageCreateOrReplace，否则在存在时 stageReplace 并转换 NoSuchTable 异常，不存在则 missing-table；staged 为 null 时按 INSERT privilege 回读，最后 writeToTable(overwrite=true)。当前 run 在列准备/目录/回调/stage/写入/commit/abort 前明确 mock，共享 schema/write helper 也仍 mock；没有原子发布、并发掉表处理、失败回滚或未知结果恢复，不修改 metadata 服务的提交权威。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增八字段/类型区别、独立键与回调身份、eager/copy/context 失败顺序、指标快照和两个 orCreate 分支的无调用拒绝断言。C++ 未编译/未运行，实际 stage/写入/提交/回滚未验证；四个自定义 PP 偏差未替换。


<a id="script-transformation-definition"></a>
### SparkScriptTransformationExec 与 BaseScriptTransformationExec（定义完成，执行/helper mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 BaseScriptTransformationExec.scala 与 SparkScriptTransformationExec.scala 全文。核读 SparkScriptTransformationSuite 的四字段工厂及 non-Hive SerDe 解析拒绝，BaseScriptTransformationSuite 的 cat、上游错误不吞/SPARK-25158、等待进程退出/SPARK-30973、输出不足补 NULL/SPARK-32667、缺命令/文件失败案例；未运行这些用例，也不以它们认证本项目执行。

[具体 PP](../../modules/query/execution/include/lemo/execution/spark_script_transformation_exec.hpp)保留 script String、output Seq[Attribute]、child SparkPlan、ioschema ScriptTransformationIOSchema 四字段，直接继承[实际基类](../../modules/query/execution/include/lemo/execution/base_script_transformation_exec.hpp)，后者真实继承 UnaryExecNode，保持唯一树/GC 根。child 仅由 unary 根存储；脚本文本不解析/规范化，output 的顺序、重复槽、ExprId/类型/nullable 原样保留，schema 复用既有九字段物理类型的值快照。script/output/schema 及 child 均参与原结构键；copy/子替换/表达式替换保留具体类型与完整四字段，持久图字段均 Trace。

基类 producedAttributes 为 outputSet -- inputSet，outputPartitioning 透传实际 child；没有新增 outputOrdering 透传、child distribution/order 要求或指标。output Attribute 序列属于 source Product 的普通表达式域，references 沿 QueryPlan 默认值减掉 producedAttributes；重叠 ExprId 仍是输入引用，不能将全部 output 都当新产出。

基类保留 protected lazy inputExpressionsWithoutSerde 的 getter、initProc、processIterator、createOutputIteratorWithoutSerde、checkFailureAndPropagate 接口，doExecute 按源 override 暴露为 public；具体 processIterator 也按源提升为 public。上述计算与运行体在[实现](../../modules/query/execution/src/spark_script_transformation_exec.cpp)全部明确 mock，懒 getter 每次均拒绝，不创建假表达式或成功缓存。InternalRow iterator、Hadoop Configuration、stream/process/CircularBuffer、BaseScriptTransformationWriterThread 只保留各自不透明名义域/引用签名，不构造对象；它们不是已移植的运行接口，也没有 C++ SQL row/value/文本 codec 或 JVM 依赖。source Throwable 的可空 cause 以临时 exception_ptr 适配，保留完整参数顺序与省略默认 cause 的重载；没有形成新的错误状态权威。私有 outputFieldWriters/wrapperConvertException、writer thread、SerDe/JSON/cast、时区、进程启动/退出/异常清理均处于 mock 边界内，未宣称已迁移。

源 doExecute 捕获实际 Hadoop 配置、执行 child，并仅在分区 iterator 非空时启动进程；source initProc 使用 bash、SparkFiles 目录与 PATH、2048 字节 stderr 环缓冲/消费线程，writer 失败销毁进程并在 finally 关闭/等待。这里只核读这些正常/失败约束，native execute 在 child 执行与所有上述动作前拒绝，不伪造空 RDD/iterator 或 shell 运行。未来运行适配仍须遵守原生计算及独立外部进程职责合同，不能从本定义推导 SQL TRANSFORM、逐行 serde、取消或失败清理已支持。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增四字段独立键、真实继承/接口、重复与重叠输出、属性/表达式重写、clone/子替换、空值域及执行/公开 iterator mock 的定义断言，未编译/未运行。生产 SparkPlanner/Analyzer/native Worker 未接本节点，四个自定义 PP 偏差未替换；V2 公共组合适配见[对应合同](#v2-command-composition)。


<a id="codegen-support-definition"></a>
### CodegenSupport（抽象定义完成，生成代码 helper mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` WholeStageCodegenExec.scala:48–421 的 CodegenSupport 全文；核读 WholeStageCodegenSuite 的 split-consume 开关/JVM 参数上限、Stream/LazyList/SPARK-25767/26680/45685、非确定表达式/SPARK-26572 用例。Utils 继承的 SparkEnvUtils.isTesting 按固定 common/utils/SparkEnvUtils.scala 全文核对。未运行上游用例，也不宣称 codegen 引擎已迁入。

[CodegenSupport](../../modules/query/execution/include/lemo/execution/codegen_support.hpp)保留单独 source trait 身份；以既有 ObjectProducer 的封闭组合方式适配 SparkPlan 超类型约束，新增 `CodegenSupportNode<Base>` 只是 native 辅助，不算额外 PP。Base 必须唯一可转成 SparkPlan 且未含另一个 CodegenSupport；角色构造封闭，保留一个 cppgc mixin 和一个计划/GC 根。parent 为默认 null 的受管角色引用，可由 protected getter/setter 修改，Trace 纳入原树根；不计入 case key，copy 重新构造角色时保持冷态 null。V2CommandExec 的独立公共组合适配见[对应合同](#v2-command-composition)。

完整保留 metricTerm、supportCodegen=true、inputRDDs 抽象、final produce/consume、protected doProduce、usedInputs=实际 references、doConsume 默认拒绝、三种 protected evaluateVariables helper、needCopyResult、needStopCheck、shouldStopCheckCode、limitNotReachedChecks、protected canCheckLimitNotReached 和 final limitNotReachedCond。source nullable Seq[ExprCode] 以 optional 序列及不透明 ExprCode 引用区分 null/Nil，并保留可变 ExprCode 身份；CodegenContext/ExprCode 只有临时名义域，不构造实例或 SQL 值。inputRDDs 继续使用 SparkPlan 既有 InternalRow→原生批次 PlanningRDD 交接域，不将它扩张为 ExternalRDDScan 的任意泛型 RDD[T]；后者对象域仍待单独确定。

[默认合同实现](../../modules/query/execution/src/codegen_support.cpp)保留 leaf needCopyResult=false、unary 向实际 CodegenSupport child 委托、其他 arity 抛 `_LEGACY_ERROR_TEMP_3163`（含 num）；不具角色的 unary child 对应 cast 失败。stop/limit-check 默认访问 parent；null parent 在 native 以明确 logic_error 代替 JVM NPE，不能 C++ 解引用空指针。shouldStopCheckCode 两条原字符串、limit 列表的顺序/重复/空项及结尾 ` &&` 保持，非空列表沿源读取两次，空列表一次。canCheck 默认只对 leaf 成立；不合法调用通过既有 SQLConf.testing_mode 读取唯一 SQLConfRuntime host 对 Utils.isTesting 的实际观察；缺 host 明确拒绝，不默认 false。testing 时抛 INTERNAL_ERROR，非 testing 通过 native clog 输出源 BUG 警告后继续，不假造测试模式。错误类型/日志后端为 native 适配，未新增执行阶段或状态权威。

metricTerm、produce、consume 和三种 evaluate helper 明确 mock，在上下文修改、parent 安装、引用注册、UnsafeProjection、ExprCode 清空/复制、代码拼接及用户 doProduce/doConsume 调用前拒绝；未返回假源码或成功空 block。source variablePrefix/prepareRowVar/consume 参数拆分等 private JVM 代码生成 helper 仍位于未实现边界内；未迁移 CodegenContext/ExprCode/JavaCode/Block、JVM 编译器、WholeStage 执行或第二套单机计算。接口 final/virtual/默认参数保留不等于这些运行行为已支持。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增闭合组合/唯一根、parent 冷态/重置/不进入 key、copy、引用/default 属性、leaf/unary/multi/cast 失败、准确 stop/limit 字符串及读取次数、testing eligibility 错误、nullable Seq 与不透明签名断言；未编译/未运行。抽象已由随后 [SampleExec 定义](#sample-definition)实际组合；其他 Project/Filter/Range/对象等既有节点仍待逐个补齐该角色，四个自定义 PP 未替换。


<a id="sample-definition"></a>
### SampleExec（定义完成，受限原生执行源码已接，未验证）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` basicPhysicalOperators.scala:313–420 的 SampleExec 全文，SparkPlan.scala 的 session 捕获/makeCopy 和 SQLMetrics.createMetric。核读 DataFrameStatSuite 的固定 seed、双分区、有放回/无放回样本断言；WholeStageCodegenSuite 检索未找到 Sample 专门断言，不能据此认证抽样。未运行上游用例；Sampler/RDD 的下游机制另见后续固定源对账，不宣称移植了 JVM RNG 或恢复实现。

<a id="sample-native-adaptation-decision"></a>
**已确认的原生适配差异：** 固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SampleExec、RDD.randomSampleWithRange、RandomSampler.scala 中 BernoulliCellSampler/PoissonSampler、PartitionwiseSampledRDD 与 XORShiftRandom.scala 已核读相关实现；固定 DuckDB 2.0.0 的 physical_streaming_sample.cpp、plan_sample.cpp、sample_options.cpp、random_engine.cpp 和 same_seed_same_sample.test/parallel_sample.test 已核读相关片段。未运行两边测试。

| 合同 | Spark 固定源码 | DuckDB 固定源码及适配边界 |
|---|---|---|
| 无放回范围 | 每个输入发生次数取一个 XORShiftRandom 值，判断 `lower <= x < upper`；分区 seed 为 Long 回绕的 `seed + index` | BERNOULLI 每行使用 PCG32 派生随机数并判断 `rand <= percentage`；只有单一比例。差值 `upper-lower` 不能保留共享 seed 下的区间互补关系，不能直接冒充任意 Sample 范围 |
| seed | Spark Long 位模式，包括负值，由 XORShift hashSeed 初始化 | SampleOptions 的构造对负数视为未指定；RandomEngine 构造遇任意负值从系统重新播种。即使通过 SetSeed 写入 unsigned 位模式，也会在 PhysicalStreamingSample 创建 int64 state 时重新遇负值语义。不能无声复制负 seed 或溢出的分区 seed 并宣称 repeatable |
| 重放与输入顺序 | sampler 每次 compute 由分区 seed 重建；同一输入顺序是同一样本的前提，原 PartitionwiseSampledRDD 单独标识 unordered 来源 | repeatable 的原生 StreamingSample 禁止并行 OperatorState；相同引擎/输入顺序/有效 seed 的重复样本有源用例。随机序列不与 Spark 相同；输入自身顺序不稳定不能据 repeatable 承诺逐行一致 |
| 放回 | PoissonSampler 输出每个发生次数的非负重复数，SampleExec 禁 gap sampling | 本次核读的 StreamingSample 只有 Bernoulli/System，不提供该 Poisson 分支。Reservoir 是独立有界样本机制，不能替代用户 Sample 或放回语义 |
| Worker 承载 | 自有 LP/PP 字段及 BasicOperators 选择仍需接线 | 当前 native fragment admission 不接纳 LOGICAL_SAMPLE；既有 RangeSample 是 Shuffle 边界 sketch/resample 的独立合同。一般用户 Sample 需要显式 Task 内采样描述、seed/Partition 绑定与恢复资格，不能借用 Range 角色或简单 random Filter 绕过 |

本批按已确认范围接入 **DuckDB 原生无放回 Bernoulli**：只资格 `lower=0`、有限 `0<=upper<=1`、非负且加实际分区索引不溢出的 seed；其余值和放回分支明确拒绝。每个原输入分区由 Task 恢复同一实际 seed，保持完整原生列/NULL/重复输入发生次数与一对一分区，不新增 C++ 行/RNG 内核。零率与全率使用确定性空/透传边界，不能让原生 `<=` 在零率上偶然选中一行。不承诺同 seed 与 Spark 选中同一批行，也不认证 randomSplit 互补区间。这些差异已确认；执行只走独立受控采样合同，普通 LogicalSample/随机表达式准入未放宽。

涉及现有 execution、spark_task、integration、plan 和 cluster/protocol/native_fragment owners；计算归 DuckDB LogicalSample，未引入 C++ 行/RNG 内核。实现范围、调用链和未验证边界如下。

<a id="sample-native-execution"></a>
**当前仅源码接线，未编译、未运行：** BasicOperators 把 Sample LP 的五字段传给 SampleExec；默认 native read Analyzer/QE 资格化 lower=0、withReplacement=false、有限 `0<=upper<=1`、非负 seed。承接固定扫描及其确定性 Project/Filter，并允许真实空 Project 的内部零业务列行域供后续 COUNT(*) 消费；实际 native RDD 再验证同 context/services、完整父输出、真实一对一 Partition、`partitions<=10000` 与 `seed+maxPartition<=INT64_MAX`。Range/LocalTable/OneRow、公开零列结果、放回、非零 lower、负/溢出 seed、嵌套 Sample、表写出和其他来源/后继组合明确不计入本批资格；Sample 上方接已有 P/F、持有效绑定的分区内 Sort（global=false、无测试 spill hook）及 LocalLimit，可按原顺序组合。GlobalLimit、全局排序/Gather/CollectLimit、多 DISTINCT、多参数 DISTINCT、聚合 FILTER、除下述单列 DISTINCT+单个 COUNT(*)/COUNT(v)/COUNT(u) 之外的混合调用及扩展分组键/函数类型不计入本批资格；单列 COUNT(DISTINCT) 及与单个 COUNT(*)/COUNT(v)/COUNT(u) 混合的源码/断言范围见下文；未新增 Complete 融合机制，既有 Single Gather 输入形状的专项断言范围见下文；普通 HashAggregate 与单标量键 SortAggregate Partial/Final 接线见下文。未补 PG Sample 的全域构造/注册或 Spark streaming。

Sample 后继识别由 native_sample_input 沿实际 P/F、带绑定的局部 Sort/LocalLimit 链定位；门禁、完整输入切点校验和直接编译共享此范围。直接路径逐层编译完整父输出及单个后继，保留有序 P/F 的原 OrderedLocalInput 证明；执行图沿既有 Sort/Limit 独立 body/cutoff 分支组装。后继不能回编穿过 Sample，冻结 Region 保留唯一 sampler 和原实际输入分区 seed，不把后继分区号重新用于采样。不增加协议版本、Stage 或中间物化。局部排序由 DuckDB 计算，LocalLimit 只截断本输入分区的采样输出；不承诺为满足下游截断而完整扫描采样输入，也不承诺 Spark 的错误/求值时机等价。

普通非 Distinct HashAggregate 的 Partial 已补完整采样父输出切点：直接编译先生成已资格的 Sample/PF/局部 Sort/LocalLimit 父计算，再独立编译 Partial，复用现有 Region 组合；仅当实际 phase=Partial、Hash 实现且聚合调用非空并全为普通 Partial 时进入此分支。Worker 执行图沿已有 Aggregate complete-parent cutoff，后继 Shuffle/Final 继续认证原 Partial 的分组/状态槽、函数/状态身份与实际 Single/Hash 分区，不回编采样源；Task109 与原分区 seed 不变，不新增协议、Stage 种类或状态编码机制。仅承接已有 native 聚合函数和状态资格，不宣称新函数/类型支持。默认列裁剪把无分组、单独 COUNT(*) 变成零业务列 Sample 的接线已补：Analyzer 保留原固定源/PF 资格，backend 仍核完整实际父布局及分区，NativeRDDOutputLayout 允许 Sample 继承真实零业务行域。原 canonical 非NULL BIGINT 私有行存在标记不创建业务 AttributeReference/ExprId；原输入一个行发生次数对应一个标记，空输入仍零行，NULL业务值与重复行均不折叠。Sample体沿 typed columns({}) 恢复业务零宽，并通过原 retain_native_row_domains/同root布局证明再封存；Worker 的 Sample 输出显式继承完整父 RowWitness 的 ValueId/type/nullable，不重新制造身份。局部抽样仍由原生 Bernoulli 按实际行次数执行，0/1边界、base seed+原分区索引、Task109/format98、原 Partial/Single Shuffle/Final 均不变。私有标记不成为分组键、状态或公开结果；未扩展零列Scan源、Range/LocalTable/OneRow或其他采样家族，也不关闭ColumnPruning。

Sample→普通非 Distinct SortAggregate 的单标量分组键 Partial/Final 接线已补：实际局部 Sort 先满足分组键 ASC/NULL 顺序，Sample 本身仍不声明排序；直接 Partial 通过完整父输出组合原 aggregate core 和声明的输出 Sort，两者不回编采样输入。后继 Shuffle/输入 Sort/Final 继续使用原状态/排序证明。Worker 沿既有 SortAggregate core→输出 Sort 计算链，原 Task109、原分区 seed、map/reducer 数保持，不增加 Stage 种类、状态编码、采样机制或规划替换规则。可选 ReplaceHashWithSortAgg 关闭时仍保留原 Hash Partial/Final；本批不扩展 Complete 的生产融合机制、Distinct、复合键或函数/类型资格。

既有 Sample→真实 Single Gather→局部 Sort→聚合的 Complete 融合形状已补专项 fixture/断言源码，尚未编译/运行：Sample 始终在原 map 域按 base+原分区 seed 执行；Gather 是聚合原输入中的实际 Exchange，不由替换规则新增、移动或跨越。启用 ReplaceHashWithSortAgg 时，相邻且 logicalLink/函数/结果身份匹配的普通 Partial/Final 在真实排序与完整输入域满足时成为 Complete；Complete 恢复 Partial 的原 FILTER，以原始采样行更新。关闭替换时保留同一 Single 域的 Hash Partial/Final，逐状态槽与类型/身份校验继续生效。两侧继续复用原聚合core/排序与Task合同；本增量仅修改共享fixture、两组断言源码及文档，未修改生产准入、替换/分布/执行逻辑。它不证明无需 Gather 的其它 Complete 来源或所有采样/聚合家族已获运行资格。

单列实际属性 COUNT(DISTINCT v) 的 Sample→Hash LocalKeys 完整父输出接线已补，未编译/运行。原 Spark planAggregateWithOneDistinct 保四个聚合角色：LocalKeys→GlobalKeys→PartialCount→FinalCount；必要 Exchange 仍由真实分布要求决定。直接编译新增资格只识别实际 Hash/Partial/LocalKeys、空聚合调用、无状态和1–2个完整标量键，复用完整父输出切点与原 PartialGroups codec，既不回编Sample，也不把局部去重当成全局去重。后续GlobalKeys/COUNT生产者、完整键元组和状态/buffer证明继续沿原owner，不按SQL文本或函数名给叶子增加特殊执行路径。本次实现目标限定无分组或单标量g的单列COUNT(DISTINCT v)，内部(g,v)元组是必要去重域，不表示新增多参数DISTINCT、混合调用或任意多列分组资格。NULL的v不计数，但全NULL组仍须保留并输出0；全局空输入0、分组空输入零行，不提前丢弃NULL行而丢组。Task109、原map seed、原PartialGroups/状态编码及Worker完整父输出接线不变，无新增调度Stage种类、协议或C++去重/计数内核。

单列实际属性 COUNT(DISTINCT v)+单个 COUNT(*) 的无分组/单标量分组路径已有四阶段生产接线，本增量只补断言源码和文档，未修改生产机制。按固定 Spark 4.0.1（29434ea766b0fc3c3bf6eaadb43a8f931133649e）AggUtils.planAggregateWithOneDistinct，首层普通 Partial 在完整 v/(g,v) 键域保存 COUNT(*) 状态，GlobalKeys 对同键做 PartialMerge；第三层在业务分组域继续合并普通状态，同时由实际全局去重键更新独立 DISTINCT 状态，最后 Final 合并两种状态。原 complete-parent 切点、必要 Shuffle/Gather、Task109/format98 和原分区 seed 均不变，计算仍归 DuckDB combine/update/finalize。重复行不能在去重时丢失普通计数；NULL 的 v 不计 DISTINCT，但其行仍计 COUNT(*)，全 NULL 组须保留。新增直接断言检查含普通状态的 LocalKeys/GlobalKeys、混合 PartialMerge+Partial、完整键路由和各层状态槽/身份、唯一 sampler、wire/封存；Worker 断言复用相同源形状、0/50/100%、准备开关和逐文件发生次数采样 oracle，同时 SELECT 两个 COUNT，加入全 NULL 固定期望（全局 0|12；分组 1|0|6、2|0|3、NULL|0|3）和正率同 EP 重放。完整矩阵只安排规划，Worker 只安排代表场景；所有新增断言均未编译/运行，不能据此宣布混合路径验收通过。未扩展多 DISTINCT、多参数、FILTER、其它混合函数/类型或 SortAggregate DISTINCT。

同一实际列的 COUNT(DISTINCT v)+单个 COUNT(v) 沿既有四阶段链路补直接/Worker断言源码，本增量同样没有修改生产机制，尚未编译/运行。普通COUNT(v)只累计采样后的非NULL行发生次数，跨LocalKeys/GlobalKeys与混合PartialMerge继续合并；DISTINCT仅对全局去重后的非NULL值更新独立状态。即使两个COUNT的原生状态定义相同，buffer ExprId及实际输入槽也必须分离；直接断言检查同定义、不同buffer occurrence，并构造交换Final两调用/aggregate attributes而保持实际父状态槽不变的拒绝反例。Worker复用原0/50/100%、准备开关、空Filter、重复来源和同EP正率重放矩阵，oracle在逐文件发生次数采样后同时计算COUNT(DISTINCT value),COUNT(value)；全NULL固定期望全局0|0、各保留组0|0，既有a/b/a全率输入固定期望全局4|7，分组1|0|0、2|1|3、3|1|1、NULL|2|3，以区分去重、重复非NULL计数及NULL组。上游依据仍为固定Spark 4.0.1 AggUtils与DataFrameAggregateSuite的混合COUNT/NULL断言，局部更新/合并/finalize继续由DuckDB执行。完整矩阵仅安排规划、Worker仅安排代表场景；不把未运行断言当作验收，不同计数列子域见下文；不扩展到更多普通调用、FILTER、多DISTINCT或新函数/类型。

不同实际列 COUNT(DISTINCT v)+单个 COUNT(u) 的无分组/单标量g子域只补直接/Worker断言与文档，生产机制不变，未编译/运行。三列夹具独立保存g/v/u，覆盖同一v对应多个u、两列独立NULL、NULL v对应非NULL u、全NULL v及非NULL v/全NULL u分组；原文件发生次数仍为a/b/a。直接断言核对首层COUNT确实读取采样后的u、完整去重键只含v/(g,v)、u原始属性不出现在LocalKeys/GlobalKeys输出，并沿既有含状态四角色、相同定义/不同buffer及Final错接拒绝断言。Worker核对默认ColumnPruning后的Sample仍保留两个计数列，完整采样父输出与原seed不变；后续普通PartialMerge/Final只消费COUNT(u)状态，不重读原始u或按u再去重。独立oracle逐文件发生次数采样后计算COUNT(DISTINCT value),COUNT(other_value)；全率普通夹具固定全局3|11，分组1|1|5、2|1|1、3|0|3、4|1|0、NULL|1|2，全NULL v夹具固定全局0|9且各保留组0|3，防止丢NULL v行或误计v/行数。0/50/100%、空Filter、可选准备开关及同EP正率重放均有断言源码；完整矩阵仅安排规划，Worker仍只安排代表场景。依据仍为固定Spark 4.0.1的完整去重键与普通状态四阶段，COUNT更新/合并/finalize沿DuckDB；不增加协议、Stage种类或本地计数内核，不认证多普通调用、FILTER、多DISTINCT或新函数/类型，未运行断言不作为验收。

Sample 先消费完整父输出，NativeNarrowPlanningRDD 编译时单独切开采样体，不把 Sample 回编到原扫描或下推到先前 Filter 之前。Sample 的纯标量 `LocalSampleSpec` 是 PartitionLocal 的独立、不可与普通表达式 steps 混放的分支；校验概率/seed/实际分区数、完整透传的 ValueId/type/NULL/列序，以及冻结前后的参数相同。不同采样参数不能通过物理快照比较。集成层保持实际 one-to-one 输入及完整 Schema；不新增调度 Stage 或传输中间表数据。

format98 是独立用户 Sample 信封，封装已校验的单端口 row-local 原生输入体与概率/base seed/真实分区数；不是 RangeSample 的角色复用。协议要求 Task109，保留 Task108 的已有 storage wrapper 用途；旧 Worker 不获得降级执行。信封的类型/字段/codec/能力与输入程序做 canonical 比对，禁止普通 Sample 信封直接作为未绑定 Task 执行。采样节点以 Region V4 的已有 Partition/computation identity 记录实际输入分区；完整执行图按真实分区生成冻结 variant，直接 Source/Narrow 执行按同一 TaskContext 选择分区。缺失、越界或不匹配的采样分区不能进入执行；并不放宽通用 LOGICAL_SAMPLE 的 fragment admission。

Worker 先验证控制参数与分区，再恢复输入。`0<upper<1` 才构造 DuckDB 2.0.0 的 LogicalSample/SampleOptions：BERNOULLI、percentage=`100*upper`、repeatable=true、seed=`base+partition`；每次 Task 恢复新的 native OperatorState，不共享随机状态。repeatable 原生算子禁并行 OperatorState，原有 preserve_input_order 合同对包含 Sample 的 region 生效。零率用原生确定性空 Filter，全率透传输入，避免原生 `<=0` 的边界问题；局部优化、错误传播、内存和取消清理交既有 DuckDB/Task 迭代器。DuckDB 的 PhysicalStreamingSample 是批 pipeline 内部算子，不代表启用 Spark 流处理。保留概率/输入发生次数与原值，不承诺 Spark XORShift 的行级样本、randomSplit 区间互补，或在输入自身顺序改变时仍有相同样本。

实现入口为 [SampleExec](../../modules/query/execution/src/sample_exec.cpp)、[backend 与分区域](../../modules/query/spark_task/src/native_rdd_compile_validation.cpp)、[完整输出/采样体编译](../../modules/query/spark_task/src/native_rdd_compile_narrow.cpp)、[冻结信封/Task109](../../modules/cluster/protocol/src/task.cpp)、[原生恢复](../../modules/query/native_fragment/src/task.cpp)与[执行图](../../modules/query/integration/src/rdd_graph/computations.cpp)。原协议、原生恢复与 plan 仍按既有模块归属，没有新的模块依赖、通用值编码或 C++ 随机/逐行筛选内核。

断言源码沿已有 [spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)、[analyzer_settings_test.cpp](../../modules/query/native_planning/tests/analyzer_settings_test.cpp)、[native_rdd_test.cpp](../../modules/engine/duckdb/tests/native_rdd_test.cpp)和[native_rdd_execution_test.cpp](../../modules/query/integration/tests/native_rdd_execution_test.cpp)扩展：参数拒绝、LP→PP、0/50/100%、双分区和非连续原 SourceSplit ID、NULL/重复字段、概率/seed/Schema 及信封 roundtrip、缺失分区、owner 释放后实际核心重放、Worker 冻结 variant、可选准备开/关，以及独立 DuckDB Bernoulli oracle。后继断言另覆盖分区内 Sort、LocalLimit、两者双向组合和有序 Project/Limit；直接路径逐分区保留行序比较，对照先采样再排序/截断的独立 SQL，加入 LocalLimit 0、全局/测试 spill 拒绝，Worker 路径核对每 Task 仅一个原 seed sampler 与无额外 Stage。Worker 断言最终按行集合比较，单独 Sort 的行序只由直接 RDD 断言覆盖；采样后 Filter 已增直接 native RDD 断言：逐分区先按原 seed 采样再过滤可空值，与独立 DuckDB SQL 按行序对照，覆盖 0/50/100% 和同封存产物重放；Worker 专项仍缺。新增断言未运行。另在 [native_aggregate_rdd_test.cpp](../../modules/engine/duckdb/tests/native_aggregate_rdd_test.cpp)加入 Sample→普通 Hash Partial/Shuffle/Final 的分组/全局、0/50/100%、原分区数/seed、唯一 sampler、完整状态槽与 wire/封存断言；[native_rdd_execution_test.cpp](../../modules/query/integration/tests/native_rdd_execution_test.cpp)加入两 Worker 及真实协调器的 count(value)/sum/avg 聚合源码，用按原分区 seed 各自采样后 UNION ALL 的独立原生 SQL 作为 oracle，覆盖 NULL/重复文件发生次数、零率全局一行与分组零行、可选准备开关及规划堆关闭后重放。直接新增断言不执行聚合状态的运行值校验，状态值和 Final 结果只在尚未运行的 Worker 断言中覆盖。零列增量另补直接 Sample 逐分区行标记计数/重放、零列 COUNTSTAR 的 Partial/Final 元数据/封存；Worker 在默认 ColumnPruning 下断言 Sample 确已零业务输出，覆盖单独 COUNT(*)、NULL/重复文件、多分区/原seed、零率/全率、空 Filter 输入、可选准备开关、正采样率同EP重放及公开零列结果拒绝。SortAggregate 专项在 [native_sort_aggregate_rdd_test.cpp](../../modules/engine/duckdb/tests/native_sort_aggregate_rdd_test.cpp)补 Sample 完整父输出、唯一 sampler/原 seed、Partial core/有序状态槽、wire/封存及缺输入排序/未准备 DISTINCT 拒绝断言；[native_sort_aggregate_rdd_execution_test.cpp](../../modules/query/integration/tests/native_sort_aggregate_rdd_execution_test.cpp)复用真实 reducer receipt/hash/文件行序检查，以逐文件发生次数按原 seed 采样后 UNION ALL 再聚合的独立 SQL 对照 NULL/重复值、0/50/100%、空输入、可选替换/清理开关及同 EP 正率重放；全率宽输入要求真实 reducer 内相邻行比较，不以全局行袋比较代替顺序。Complete 专项扩展同一 SortAggregate fixture 的 Sample+既有 Single Gather 组合：直接元数据断言检查融合开关的 Complete/Partial-Final phase、FILTER 恢复、真实 Gather/排序、原 map seed、reducer 无 sampler、状态身份、wire/封存；Worker 的 Sample 矩阵覆盖融合/清理开关、0/50/100%、空输入与正率重放，同一独立逐文件采样 oracle 比较两侧结果，真实选中 reducer 文件检查逐行排序，全率宽输入明确要求比较至少一对相邻行。DISTINCT增量在native_aggregate_rdd_test.cpp补四个真实角色、1–2键无状态LocalKeys/PartialGroups、唯一sampler/原seed、wire/封存与COUNT状态槽断言；native_rdd_execution_test.cpp补默认规划的四个Hash节点、必要三Stage形状、原分区sampler、分组/全局、跨文件重复、真实全NULL列/全NULL组、空Filter/零率及可选准备开关。按原fixture预算，断言源码安排完整矩阵规划，并为代表场景和正率DISTINCT重放安排Worker执行；独立oracle对各原文件发生次数先按123+i采样，再UNION ALL后COUNT(DISTINCT value)，不使用实际输出反推expected。未运行任何新矩阵，不能将规划场景数当执行通过数。它们只是未运行的验证材料。缺少编译/运行、嵌套类型/取消/失败/统计更新及跨 Worker 的专项证据，不能声称生产抽样或完整 Sample 家族已经通过。

[SampleExec](../../modules/query/execution/include/lemo/execution/sample_exec.hpp)实际组合 UnaryExecNode 和 CodegenSupport（原 helper 保证唯一 SparkPlan/GC 根），保留 lowerBound Double、upperBound Double、withReplacement Boolean、seed Long、child SparkPlan 五字段。child 由 unary 根存储，四个标量不成为 Catalyst 表达式；output 保留 child 的顺序/重复槽和完整属性身份，outputPartitioning 直接透传，outputOrdering 保默认空；references/producedAttributes 为空，usedInputs 显式为空，输入 distribution/order 要求保原 unary 默认值。

物理 case class 不含概率范围/差值/finite 校验，故构造保留反向、负数、超界、无穷、NaN、signed zero 与 Long 两端值，不把 LP 或 sampler 的校验提前搬入。对比 Scala 2.13.16 SyntheticMethods.equalsCore/equalsCaseClassMethod、Statics.doubleHash：原生 double 字段按 primitive == 比较，同对象仍可 fast-equal；不同 NaN 副本不等，正负零相等且 hash 一致。native hash 数值不承诺等于 JVM MurmurHash3，字段和孩子均独立参与结构键，复制/子替换/表达式重写保留具体类型和五字段。

[实现](../../modules/query/execution/src/sample_exec.cpp)沿 source inputRDDs 委托实际 child CodegenSupport，doProduce 转发 child.produce(ctx, this)，needCopyResult 先读 child.needCopyResult 再 OR withReplacement；即使放回为 true，也不能省掉 child cast/失败。EmptyRelation 等尚未组合角色的孩子仍明确 cast 失败；Sort 已在[后续角色增量](#sort-codegen-definition)组合 CodegenSupport；不能由 Sample 定义推导全部 codegen 组合已闭合。doConsume 在 metricTerm、context 状态、sampler/seed 和生成循环前明确 mock；CodegenSupport.produce/consume 本身也仍 mock，不生成假代码。

numOutputRows 为 lazy map，首次成功读取通过实际 SQLMetrics.createMetric 注册“number of output rows”的 sum/初值0指标，并沿既有 sealed SQLMetricMapLease 稳定持有；成功后重复读取/longMetric 共享同一 accumulator，失败不缓存。只为本节点所需的 source SparkPlan.session/makeCopy 合同捕获原实际 Session（允许构造时为 null），不在构造读取 SparkContext、注册指标或增加源 case 字段。复制已沿[公共入口分派](#spark-plan-copy-context-decision)：公开 makeCopy 激活原非空 Session，clone/换 child 从当前环境重新捕获；原为空时沿当前 Session，指标缓存均为冷态。原 null 节点本身不会因后来出现 active Session 而被修复；缺原 Session/Context 明确失败，不创建默认环境。源 NPE 在 native 适配为 logic_error，Context provider 异常原样传播。本次未扩大 SparkPlan 基类的通用 session/conf 迁移。

源 doExecute 的放回分支建立 PartitionwiseSampledRDD/PoissonSampler（禁 gap sampling、preservesPartitioning=true），无放回调用 randomSampleWithRange；codegen 分支按源每 partition 选择 Poisson/BernoulliCellSampler 的 seed。doExecute 现先校验已资格参数，再委托 typed backend.sample(child.execute())；实际分区域和父输出由 backend 复核。不合格参数明确失败；doConsume/JVM codegen、放回分支及指标回传未迁移。Range 边界采样仍是独立职责。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增五字段独立键、真实双角色/唯一根、属性/复制、Double 边界及空表达式域、实际 child 委托/失败次序、无资格参数执行拒绝和 codegen mock 的断言；[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)使用现有实际 NativeSparkContext/Session 夹具补 lazy 指标、冷 copy/原 owner、null copy 的 active 捕获与 Context 失败重试断言。所有 C++ 断言均未编译/未运行；四个自定义 PP 偏差未替换；V2 公共组合适配见[对应合同](#v2-command-composition)。


<a id="input-rdd-codegen-definition"></a>
### InputRDDCodegen（抽象定义完成，doProduce mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` WholeStageCodegenExec.scala:453–498 的 InputRDDCodegen 全文及相邻 InputAdapter 全文。核读 WholeStageCodegenSuite 的 primitive cache/InputAdapter 结构及 SPARK-28520 LocalTableScan 在 root/whole-stage 两种位置的断言；仅核读，未运行，也不认证本项目 cache/WholeStage 调度或 codegen。

[InputRDDCodegen](../../modules/query/execution/include/lemo/execution/input_rdd_codegen.hpp)真实继承 CodegenSupport，不是把两个独立 marker 并排后冒充继承。保留 public inputRDD 抽象、protected createUnsafeProjection 抽象 val、override inputRDDs 及按源提升为 public 的 doProduce。标志没有默认 false，也没有给抽象 trait 发明 case 字段；具体实现须提供不可变值。inputRDD 使用 SparkPlan 已有 InternalRow→native batch 的 PlanningRDD 交接域，不能扩张为 ExternalRDDScan 的泛型 RDD[T]。

`InputRDDCodegenNode<Base>` 仅为封闭 native 组合工具，Base 保留实际 leaf/unary 等源家族，要求唯一可转 SparkPlan、且不含重复 CodegenSupport 链。CodegenSupport 增加的唯一 private friend 只允许固定源子 trait 调用封闭构造，不扩大 public 构造或改变原字段/方法/布局。InputRDDCodegen 自身构造仍封闭，组合树根通过原 CodegenSupport.Trace 追踪唯一 parent Member；没有第二计划根/parent/GC 权威。

[默认 inputRDDs](../../modules/query/execution/src/input_rdd_codegen.cpp)严格执行 `inputRDD :: Nil`：每次读取实际 getter 一次、返回长度1的序列，不缓存、不返回 Nil、不过滤 null 槽，也不读投影标志或指标；getter 异常原样传播。这是源方法的引用集合合同，不声明 null 是可执行 RDD。protected val 的不可变语义由具体字段/常量实现保留，native 用纯虚只读 getter 表达抽象要求。

doProduce 明确 mock，在 CodegenContext 状态、输入 iterator 变量、BoundReference/genCode、UnsafeProjection、metrics/metricTerm、limit/stop 检查、consume 和生成 while 代码前拒绝，不构造不透明 context/ExprCode 或返回假空源码。CodegenSupport 的生成入口也仍 mock。源有无 createUnsafeProjection 两分支、可选 numOutputRows 更新、limit/stop 及真实 iterator/代码编译生命周期未迁移，没有增加单机计算/SQL row-value codec。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增真实继承/同一根身份、公共 doProduce/受保护标志签名、每次单 getter 读取/异常传播、不提前读取标志、true/false 不可变值与 parent/copy 冷态断言。fixture 仅用 null 引用槽验证集合形状，未伪造 RDD 对象、执行 context 或数据结果；C++ 断言未编译/未运行。InputRDDCodegen 自身为必要抽象；既有扫描等 PP 的角色安装仍需逐项核对，具体 InputAdapter 见[对应定义](#input-adapter-definition)，四个自定义 PP 偏差未替换。

<a id="input-adapter-rendering-gap"></a>
<a id="input-adapter-definition"></a>
### InputAdapter（定义/委派已翻译，代码生成及生产接线未完成）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WholeStageCodegenExec.scala:504–567 InputAdapter 全文。实读相邻 InputRDDCodegen、SparkPlan 的 execute/executeColumnar/executeBroadcast 与 protected doExecuteBroadcast，以及 WholeStageCodegenSuite 的 primitive cache/InputAdapter 结构和 SPARK-28520 LocalTableScan root/whole-stage 放置断言。上游测试仅取证，未运行；不是本项目 codegen、cache 或查询运行证明。原祖先展示接口缺口已由[已确认并发布的 TreeNode 公共适配](catalyst-trees.md#tree-rendering-contract-decision)解决，本节替代旧“private 非虚入口仍阻塞”的结论。V2 公共组合也已独立适配，见[其合同](#v2-command-composition)，不再列为待决前置。

[InputAdapter](../../modules/query/execution/include/lemo/execution/input_adapter.hpp)通过 `InputRDDCodegenNode<UnaryExecNode>` 保留实际 unary 家族、一条 InputRDDCodegen→CodegenSupport 链及唯一 SparkPlan/规划堆根。只有一个必填 case 字段 child，由原 fixed-arity 孩子 Member/Trace 保存；不新增 Session、指标、RDD 缓存或 codegen parent。生成代码子树中的“leaf”不改变物理树 arity。继承的 parent 仍为原 CodegenSupport 的唯一状态，NodeFactory、同 owner/non-null 孩子要求和受保护构造沿现有原生规划图合同；Scala/JVM 类型反射、case Product 及可空计划对象不声称完全移植。

output、outputPartitioning、outputOrdering、vectorTypes、supportsColumnar 每次直接委派真实 child，不在构造时读取或存快照。输出保留顺序、重复和 ExprId；分区/排序保留现有受管引用，vectorTypes 保留 None/Some(空)/有序值。没有覆写 source 未指定的 supportsRowBased（仍为 !supportsColumnar）、producedAttributes、references、metrics 或孩子 requirements，不能把“透明 wrapper”理解为一切属性都转发。source needCopyResult=false、protected canCheckLimitNotReached=true 和 createUnsafeProjection=false 保留；未将后两者扩大为 public 调试接口。

[执行委派](../../modules/query/execution/src/input_adapter.cpp)及头内方法保留源可见性：public do_execute、input_rdd 调 child.execute；public do_execute_columnar 调 child.execute_columnar；继承 input_rdds 仍为实际 input_rdd 的单元素列表。public do_execute_broadcast 则直接调 child 的 protected hook，不用 child.execute_broadcast_value，不借其公开缓存或额外 prepare。SparkPlan 只为这个确切源节点增加 private/protected 访问友元，对应 Spark 的 sql 包可见性；没有把通用 raw hook 公开。该 public 泛型方法复用既有 std::any 原生广播引用桥，提供 typed adapter；未创建新载荷域/传输编码。wrapper 自身的公开 execute/execute_columnar/execute_broadcast_value 保留原 SparkPlan prepare/wait/缓存与失败记录合同，与 child 的缓存分开。

public generate_tree_string 经同一树入口调用 child，保持原 depth、列表/回调目标身份、verbose、signed maxFields、printNodeId、indent，只强制 prefix 为空、addSuffix=false。自身不生成一行，但实际 children、JSON child 索引和 node_numbered 遍历不被改写。父 facade/递归可实际虚派发；不以改 simple_string 或另造独立 printer 代替。prefix/append 的 C++ 稳定句柄、UTF-8/异常差异沿公共 TreeNode owner。

源单字段 case copy 使用同一 child 作为默认值，可显式替换；with_new_children、make_copy、clone 经既有树合同处理，拒绝错误 arity，普通 case copy 不递归 clone child，clone 则按 TreeNode 复制孩子。case 相等/hash 只由 child 决定，继承 Plan ID、codegen parent、执行/失败缓存不入 key。复制不产生第二个 child 字段，也不缓存 child 输出。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)增加准确继承/唯一根、public raw/typed 执行接口与 protected 标志可见性、构造不提前读属性、None/空/重复 vector 元信息、列式 child 同时支持 row 时 wrapper 的 source 默认值、产出/引用/指标/requirement 边界、单 child copy/clone/arity、真实树身份与透明展示、signed/printId/indent/列表别名/回调失败、直接广播与两层缓存失败路径，以及仅经 InputRDDCodegen 角色导出根后跨 frame/GC 保留 child/属性的断言。读 SQLConf 的测试沿既有 planner_conf_fixture 初始化真实 host，不改变缺 host 的拒绝。protected false 投影常量由定义/源码审查核对，不创建伪 CodegenContext 来声称执行该分支。执行探针对所有数据/广播入口明确抛错，不返回假 RDD、广播或行结果。

C++ 断言未编译/未运行；文档/模块静态检查及固定候选的独立审查另列。本增量提供实际 source 委派而不是新 Task-local 执行器：InputRDDCodegen.doProduce/CodegenSupport 生成体仍 mock，WholeStageCodegenExec、完整 planner/Task 接线与成功数据路径仍未验证。四个自定义 PP 偏差未替换，Sort 和 Task metric 待确认合同不因此获批。

<a id="whole-stage-codegen-definition"></a>
### WholeStageCodegenExec（定义与元信息适配，生成/行执行/广播 mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WholeStageCodegenExec.scala companion:569–603 和 class:633–859 全文；实际核读 SparkPlan 的 Session/conf/copy、TreeNode 的 Product/asCode/JSON、SQLConf 中 useIdInClassName/maxFields/broadcastCleanedSourceThreshold 的声明/getter。WholeStageCodegenSuite 的 primitive cache/InputAdapter、grouped HashAggregate、BroadcastHashJoin 纳入以及 SPARK-28520 placement 断言仅用于 consumer 取证，未运行，未将它们当作 size/timer/阈值的直接测试。DuckDB 2.0.0 / `d54cbbe3df17e8e5ce68312f483b4155836112aa` 的 types.hpp 中 LogicalTypeId 和 Struct/List/Array/Map 描述访问器为原生类型桥依据；没有编译依赖或修改内核。

[WholeStageCodegenExec](../../modules/query/execution/include/lemo/execution/whole_stage_codegen_exec.hpp)使用 `CodegenSupportNode<UnaryExecNode>`，保留唯一 SparkPlan/规划堆根和一条 codegen parent 链。源 primary case 字段只有 child；codegenStageId 是第二参数列表的必填 Int，无额外正值检查。native 存储 int32_t stage ID，所有树复制都保留它，显式 case copy 仍要求给 ID；child 可默认取当前孩子。stage ID 不入 case equality/hash 或 expression_arguments，但 TreeNode JSON 按 `productIterator ++ otherCopyArgs` 保留 codegenStageId 字段；class_name 固定、node_name 则为 `WholeStageCodegen (id)`。唯一 child 用原 fixed-arity Member/Trace 保存，错误 arity/non-null/owner 约束沿原生图合同。

output/outputPartitioning/outputOrdering/supportsColumnar 每次委派真实 child；supportsRowBased、vectorTypes、references/producedAttributes、required inputs 等未指定的默认值保持原基类合同。needStopCheck=true、limitNotReachedChecks=空；needCopyResult 沿原 CodegenSupport 的 child 角色判定，没有为普通 child 偷换为固定 false。inputRDDs 与提升为 public 的 doProduce 按源始终不支持，native 用明确逻辑错误表达；它们不是“尚缺实现时返回空值”的占位。

[实现](../../modules/query/execution/src/whole_stage_codegen_exec.cpp)的 public generate_tree_string 委派 child、保持原 depth/list/callback/verbose/maxFields/printNodeId/indent，仅把 prefix 设为 printNodeId 时的 `* ` 或 `*(id) `，并清除 suffix；不新建展示树、不改实际 child。public do_execute_columnar 委派 child.execute_columnar，对应源 interpreted columnar 路径；不借此宣称 JIT 支持列式输出。public do_code_gen 返回 Context/CodeAndComment 的准确名义结果域，但函数体明确 mock；row do_execute 从该步骤拒绝，不静默走 child.execute。doConsume 的完整签名保留，因 ExprCode/CodegenContext 实体尚未定义，读取 row.code/value 与 append/copy 生成体也明确 mock。不构造假的 Context、源码、RDD 或输出行。

pipelineTime 使用同一 captured Session 的真实 SparkContext，lazy 创建一个名为 `duration`、类型 timing 的原生 SQLMetric；成功后保存已资格化的 SQLMetricMapLease，失败不发布、可重试。环境捕获、非空原 Session 的 public makeCopy 激活以及 clone/无原 Session 时捕获当前环境，沿[既有复制上下文合同](#spark-plan-copy-context-decision)，不是新增 Session 栈或把 Session 加入 case key；全局 SparkPlan.session/conf 仍按原 owner 的限定范围解释。generated_class_name 每次读该 Session 的真实 SQLConf，未捕获 Session 时沿 SQLConf.get；默认类名包含 ID，flag=false 时为 GeneratedIterator。构造不强制指标或读取 child 属性。

`try_broadcast_cleaned_source`保留原 private[spark] 可调用范围的 native public 接口，返回此方法专用的 typed variant（Left Broadcast<CodeAndComment> / Right 原 CodeAndComment 引用）；不登记可持久化的广播载荷资格，也不宣称整个 Scala Either/Serializable API 已翻译。默认 threshold=-1 时不解引用 code，直接保留同一 Right 引用（含 null）；启用后按 source UTF-16 body/key/value 长度、Int 加法回绕及严格大于比较判断，保留 live comment map 和配置再次读取的时点。等于阈值仍 Right；实际 Left 分支在广播/获取 Context 前明确 mock，未返回假 Broadcast。空 code/map/text 在实际访问处拒绝，原生异常类别保留语言差异。

companion 的 PIPELINE_DURATION_METRIC=`duration`、increase/codeGenTime/reset 接口完整；总生成时间用原生原子 64 位位模式保持源 Long 回绕，独立于 plan owner 和查询内 stage ID。`is_too_many_fields`沿源 Struct 求和、Map key/value 求和、Array 取元素递归与严格阈值比较，调用现有 DuckDB 描述访问器，不做数据计算。native LIST 与定长 ARRAY 均映射数组元素字段计数，容器行数/长度不作字段数；未绑定 native 类型拒绝。JVM UserDefinedType.sqlType 没有独立 native 表示，本桥仅覆盖本项目已解析的原生类型域，不声称移植 JVM UDT/完整 Spark 类型系统。

三个配置键沿原 `lemo_sql_configuration` 注册：`spark.sql.codegen.useIdInClassName` Boolean 默认 true（2.3.1）、`spark.sql.codegen.maxFields` Int 默认100（2.0.0）、`spark.sql.codegen.broadcastCleanedSourceThreshold` Int 默认-1（4.0.0），均保持 source internal/no extra range check。未读执行 mock 尚未使用的 compiler/fallback/evaluator 配置，未安装 CollapseCodegenStages 或把 timer 当成 stage-ID 分配器。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)含唯一根/准确角色、完整 public 签名、signed ID/equality/hash/JSON/复制、属性默认、展示参数、unsupported 入口、生成 mock 与真实 child 列式失败缓存、默认/边界/UTF-16/live/null 广播源分支、嵌套字段计数和原子 timer 的断言。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)使用现有真实 Session/SparkContext/SQLMetric 夹具核 lazy 注册、缓存/reset、失败重试、A/B 配置归属及冷 copy；不是伪 SparkContext。全部 C++ 未编译/未运行，真实 GC、成功数据/广播/JIT、模板/ABI 和完整 planner/Task 接线均未认证。四个自定义 PP 偏差尚未替换，Sort 与 Task metric 草案未默认获批。

<a id="blocking-codegen-definition"></a>
### BlockingOperatorWithCodegen（抽象与默认合同完成）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` WholeStageCodegenExec.scala:429–448 的完整 trait；核读 WholeStageCodegenSuite 的 HashAggregate、SortAggregate、Sort 加入 whole-stage 的结构/结果用例，作为源角色位置证据，不将其当作 native 运行证明。上游用例未运行；本次没有移植 JVM 代码生成或排序/聚合内核。

[BlockingOperatorWithCodegen](../../modules/query/execution/include/lemo/execution/blocking_operator_with_codegen.hpp)真实继承 CodegenSupport，完整保留 needCopyResult=false、needStopCheck=false、limitNotReachedChecks=Nil 和 protected canCheckLimitNotReached=true 四个可覆写默认值，不增加字段/构造参数，也不按 child arity 或角色改写这些返回值。对缺少 CodegenSupport 的 child，blocking 默认值仍不执行父 trait 的 cast/委托；没有 parent 时也可读取这些常量，不替它创建一个 parent。

`BlockingOperatorWithCodegenNode<Base>` 为 native 组合工具，不计作额外 PP。Base 保留具体源 leaf/unary 等家族并要求唯一 SparkPlan 根、不含重复 CodegenSupport 链；固定子 trait 的 private friend 只允许调用封闭父构造，未改变 CodegenSupport 的 public 接口、字段或布局。parent 继续是原 CodegenSupport 的同一 Member，由组合树根 Trace；copy 冷态 null、排除 case key 的合同不变，没有新增缓存、缓冲区或状态权威。

blocking 向上游提供 Nil checks/false stop，使上游完整消费输入；它自己的输出循环仍通过 canCheck=true 使用继承的 limitNotReachedCond，从实际 downstream parent 读取限制，不能误用本节点的 Nil 而跳过下游 limit。自身 needCopyResult=false 不传播 child 的复制要求，符合源先缓冲再产出的控制合同；这不证明 native 缓冲、排序或聚合的执行已验证，真实局部计算和 spill 仍归 DuckDB。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增真实继承/同一根身份、null parent/non-codegen child 下的四默认值、需要复制的孩子、实际 producer→blocking→downstream 控制链（上游不限流、自身输出仍读下游 limits）及 clone/parent 冷态断言。仅定义夹具，doProduce/execute 明确拒绝，无虚构 RDD/Buffer；C++ 断言未编译/未运行。生成代码入口沿 CodegenSupport 的明确 mock/抽象接口，[SortExec 组合](#sort-codegen-definition)随后已补，Aggregate 等 PP 仍待逐项补齐，四个自定义 PP 未替换，InputAdapter 树渲染与 V2 继承待决也未实施。


<a id="serialize-from-object-definition"></a>
### SerializeFromObjectExec（定义完成，执行/doConsume mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` objects.scala:108–144 的具体类全文及 ObjectConsumerExec/ReferenceAllColumns；核读 WholeStageCodegenSuite 的 map/SerializeFromObjectExec whole-stage 结构断言、DatasetSuite 的 SPARK-15381 引用、collect/first/take encoder、flat null 与 top-level product null 场景。仅作为源定义与运行边界证据，未运行 JVM 用例，未认证本项目 encoder/对象执行。

[SerializeFromObjectExec](../../modules/query/execution/include/lemo/execution/serialize_from_object_exec.hpp)实际组合 ObjectConsumerExec 与 CodegenSupport，保留唯一 UnaryExecNode/SparkPlan/GC 根和 ReferenceAllColumns；没有增加 ObjectProducerExec。两字段为 Seq[NamedExpression] serializer 和 SparkPlan child，不引入额外函数、对象属性、类型或 schema 字段。serializer 保留顺序、重复和空序列，所有表达式受管 Trace，输出逐项 toAttribute 保留 Alias ExprId、类型、NULL 注释和重复槽；serializer/child 均参与结构 key，clone/子替换/typed 表达式重写保持具体类型和完整字段。null AST 元素仍按既有 native 节点资格拒绝。

继承 source consumer 的构造断言 child.output.length==1（空、多列及重复两槽都不合法），不额外要求 JVM ObjectType。inputObjectType 从实际孩子唯一字段读取，references 由 final ReferenceAllColumns 使用真实 child output；即使 serializer 全常量或为空仍保留输入对象引用。usedInputs 沿 CodegenSupport 的实际 references；producedAttributes 和 metrics 保默认空。outputPartitioning 透传 child，outputOrdering/输入 distribution/order 保默认值；不能从序列化名称推导排序保持或新增产出集合。

[实现](../../modules/query/execution/src/serialize_from_object_exec.cpp)的 inputRDDs 沿 source 实际 child CodegenSupport getter 委托，doProduce 转发 child.produce(ctx, this)，needCopyResult 沿 unary 默认读取孩子角色；不为生成 unsafe row 擅自改 false。尚未组合该角色的 native child 在调用 codegen 接口时明确 cast 失败，不冒充整条 codegen 生产准备已闭合。doConsume 在 BindReferences、genCode、consume 前明确 mock；doExecute 在 child.execute、partition index、UnsafeProjection 创建/initialize、iterator map 或输出 RDD 前拒绝，不增加 C++ SQL 对象/行值/serde 实现，也不返回伪成功空结果。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增两键/真实组合/唯一根、Alias/重复输出、all-input refs（含空/常量 serializer）、输入形状失败、copy/子替换后的类型与引用刷新、typed rewrite、属性和实际 codegen child 委托/复制要求、执行 mock 无 child 求值断言，未编译/未运行。BasicOperators 已接 SerializeFromObject，沿固定提交的 SparkStrategies.scala 分支传递 serializer 与 child。Analyzer/Worker 对象路径、JVM/原生 encoder 运行、异常/取消/投影生命周期仍未接；四个自定义 PP 未替换，V2 与 InputAdapter 祖先缺口未实施。

MapElementsExec 仍待定义：其 func 源字段是 AnyRef，运行时再区分 Java MapFunction 与 Scala Function1。现有 AnyFunction1 不能代替整个字段域，亦不能省去一般引用的相等/hash 和 GC 生命周期合同；本次未把它缩成单一 callback 类型或新增持久 std::any/SQL 值层。


<a id="deserialize-codegen-definition"></a>
### DeserializeToObjectExec（补齐 CodegenSupport 定义组合）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` objects.scala:72–101 的完整具体类及已核读 ObjectProducerExec/CodegenSupport；DatasetSuite 的 encoder collect/first/take、SPARK-15381 引用和对象 null 边界，WholeStageCodegenSuite 的 map/SerializeFromObject pipeline 用例用作邻接角色/生命周期证据，不认证本节点运行。未运行上游用例，也未移植 GenerateSafeProjection/genCode。

[现有节点](../../modules/query/execution/include/lemo/execution/objects.hpp)增加真实 CodegenSupport 组合，保留 UnaryExecNode 和 ObjectProducerExec、唯一 SparkPlan/GC 根及 deserializer Expression、outputObjAttr Attribute、child SparkPlan 三字段。所有旧基类转换仍成立，字段、key/hash、输出和 producedAttributes 不变；不是 ObjectConsumer，不加入单输入列数断言或 ReferenceAllColumns。codegen parent 为原 mixin 的一份 Member，Trace 经组合进入同一根；copy/typed 表达式重写均保留新增角色，原非 case parent 冷态合同沿已有 helper。

[补齐的接口](../../modules/query/execution/src/objects.cpp)按源实现 inputRDDs 的实际 child CodegenSupport 委托、protected doProduce 的 child.produce(ctx, this) 转发，以及 public doConsume 的完整签名。doConsume 在 BindReferences、genCode 和 consume 前明确 mock；基类 produce/consume 也仍 mock，不构造 opaque Context/ExprCode 或成功空源码。supportCodegen、usedInputs 和 needCopyResult 继续沿源 CodegenSupport 默认值：true、实际 deserializer 引用（减去已产出属性）、unary child 复制要求，不把输入对象属性全部当引用或擅改 false。

既有 outputPartitioning 透传 child、outputOrdering/required distribution/order/metrics 的默认值保留。尚未组合该角色的 native child 在访问 codegen 接口时按源 cast 失败；不据此称 whole-stage 准备或全部子节点已闭合。三字段和表达式类型合同未缩窄，允许 source unary 的零列/多列输入描述。

本次 **do_execute 原函数体逐字节不变**：既有 child.execute → typed backend.deserialize_to_object → 非空结果校验继续保留，未将已存在的 native adapter 退回 mock，也没有新增 Task/Worker、对象行转换、内存/serde 或执行阶段。默认 backend 的明确拒绝、生产整体资格及已有运行证据范围仍沿原 owner，本次不认证 SafeProjection/对象执行、分区 initialize、异常/取消或资源生命周期。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增三角色/唯一根、原三键、实际 child 输入/复制委托、usedInputs 的精确子集和表达式改写、clone/子替换保留角色、零/多列与非 codegen 孩子反例及属性断言；原 ObjectProducer 定义断言继续保留。C++ 未编译/未运行，只做脚本静态检查与独立源码审查。四个自定义 PP、MapElements AnyRef、V2 和 InputAdapter 祖先待决均未处理。


<a id="sort-codegen-definition"></a>
### SortExec（补齐 blocking/codegen 组合；整体定义仍有缺口）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` SortExec.scala 全文及 WholeStageCodegenExec.scala 的 BlockingOperatorWithCodegen/CodegenSupport；核读 WholeStageCodegenSuite 的 Sort whole-stage 结构/结果用例，未运行。范围是当前 Sort 四字段之外缺失的角色与 codegen 入口，不将既有 native 排序路径重写成 JVM sorter，也不把本增量当作 Sort 全部定义闭合。

[SortExec](../../modules/query/execution/include/lemo/execution/sort_exec.hpp)实际组合 UnaryExecNode 与 BlockingOperatorWithCodegen（后者真实继承 CodegenSupport），保留原 sortOrder、global、child、testSpillFrequency 四字段/默认0、key/hash、输出/排序/分布和 requiredChildDistribution，所有旧 unary/SparkPlan 转换仍成立；没有改输入/计算协议。原 usedInputs={} 现在显式覆写 source 角色接口；继承四个 blocking 默认值，支持代码生成的元数据标志为 true，needCopy/needStop=false、向上游 Nil limits、自身可读 parent limits。

[实现](../../modules/query/execution/src/sort_exec.cpp)的 inputRDDs 按源向实际 child CodegenSupport 委托；孩子未组合时 cast 失败，不返回伪输入。新增 protected doProduce 与 public doConsume 完整签名均明确 mock，在 context/代码生成状态、metricTerm、createSorter/insertRow、child.produce 及输出循环前拒绝；不把 Sort 的复杂 doProduce 简化成直接转发 child。生成代码父状态是原 mixin 的唯一 parent Member，经同一树/GC 根 Trace，不进入 case key，构造/复制保持冷态。

原 do_execute 函数尾部逐字节不变，仍沿既有 child.execute→native RDD backend.sort→非空结果校验；真实单机排序/内存/spill 的原 DuckDB 职责保留，未新增 buffer、row/value codec、执行阶段或 Worker 路径。本轮没有运行执行测试，不认证旧/新排序执行或恢复。

源 private val enableRadixSort 现于构造期读取实际 Session 的 const SQLConf，未捕获 Session 时读取 SQLConf.get；沿固定 SQLConf.scala:676–683/6114 注册 internal boolean `spark.sql.sort.enableRadixSort`（2.0.0、默认 true）与 enable_radix_sort getter。字段保持 private，不在四个 case 字段、相等性/hash/JSON 中；不将配置接入另一套 native radix 实现。复制按[源入口分派](#spark-plan-copy-context-decision)选择实际构造环境，再从该环境重新读取配置，不复制旧 eager 值；公开 makeCopy 的原 Session 激活与 clone/换 child 的当前 Session 捕获分别保留。

三个 lazy metrics 现使用已捕获 Session 的实际 SparkContext 与既有 SQLMetrics 工厂：sortTime=timing("sort time")、peakMemory=size("peak memory")、spillSize=size("spill size")，内部初值均 -1，沿 SQLMetric 合同 isZero=true、value()=0，toInfoUpdate 保留 raw -1。构造/复制不注册指标；成功后复用原实际 accumulator，失败不缓存，复制为独立冷缓存。Session Member 与 sealed graph-free SQLMetricMapLease 均由同一根 Trace；native 缺 Session/Context 明确抛 logic_error，代替 JVM null failure，不伪造上下文。配置/指标的 [定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖配置默认/显式 false、四键不受派生状态影响、注册时机、三类初值、冷复制、失败重试及 Session 归属；private eager bool 的保存由源码静态核对，尚无 sorter 消费路径运行证据。C++ 断言未编译/未运行。

**本节点仍未完整定义对齐**：public createSorter/private[sql] rowSorter 以及相应 codegen sorterVariable/cleanup 合同，尚未由当前 native 类完整承接。它们不能从新增 blocking marker 推导为完成；涉及 JVM sorter 与 DuckDB Task 本地资源的适配需沿既有单机边界取证，禁止为补字段引入第二套排序/内存/spill 权威。后续保持 Sort 这一节点的未完成身份，不以本次角色补齐关闭 Sort 定义目标。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增真实角色/唯一根、原四键及负 spill-frequency/空排序定义、blocking 默认值、实际 child 输入委托、复制/typed 排序改写保持角色和 explicit non-codegen child 失败断言。相邻 Deserialize/Serialize 反例改用明确无 codegen 的对象 producer 夹具，避免将“既有 Sort 尚未移植角色”当作永远成立的反例；不改变这些 PP 实现。C++ 未编译/未运行，四个自定义 PP 与 InputAdapter/AnyRef 待决未处理；V2 公共组合见[独立合同](#v2-command-composition)。

<a id="columnar-to-row-definition"></a>
### ColumnarToRowExec 与 ColumnarToRowTransition（定义；执行 mock）


**002 静态复核。** Spark 的 `ApplyColumnarRulesAndInsertTransitions` 在下游需要行、上游只提供列批次时插入此节点。实际 `ColumnarToRowExec` 消费 `child.executeColumnar()`，由本地行迭代器或生成代码处理批次寿命与转换指标。Lemo 的 [QueryExecution 准备序列](../../modules/query/execution/src/query_execution.cpp)直接将原生列式区域交给 DuckDB Task 编译；当前默认业务链无对应的中间行式消费者。Worker 的批次输出编码和 PG 协议交付各有现成边界。当前批处理主链无需插入此转换。保留定义及执行拒绝，若以后出现具体行式消费者，再按该消费者的输入类型、资源释放和指标要求评估适配。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` Columnar.scala:53–214 全文、Utils.scala 的 isInRunningSparkTask 精确定义，以及 ColumnarRulesSuite 中转换节点组合/幂等结构断言已核读；未运行。源 marker 仅 extends UnaryExecNode；具体 case class 才组合 CodegenSupport。[columnar.hpp](../../modules/query/execution/include/lemo/execution/columnar.hpp)保留这两个独立类型与同一 SparkPlan/Unary/GC 根，不将 marker 当列式支持开关。复制上下文随[公共合同修正](#spark-plan-copy-context-decision)一并接入；源唯一字段是 child；无普通表达式字段，输出属性（含重复槽）、partitioning/order 均委托 child；supportsColumnar=false、supportsRowBased=true、usedInputs/producedAttributes/needCopy 等继承默认合同，protected canCheckLimitNotReached 覆写 true。

[实现](../../modules/query/execution/src/columnar.cpp)在构造期按源 `TaskContext.get()!=null || child.supportsColumnar` 短路判断：Task 内不查询 driver-only 能力，driver 侧不支持列式的 child 拒绝；native 明确 logic_error 对应 Scala assertion failure。inputRDDs 直接返回单元素 child.execute_columnar 结果，不强转 child 为 CodegenSupport、不滤空、不注册指标或转换数据。源在此对 RDD[ColumnarBatch] 做类型擦除；现有 PlanningRDD 的 DuckDB 批次引用只承接接口，不证明源行/列转换已实现。

两个 lazy sum 指标为 numOutputRows("number of output rows") 和 numInputBatches("number of input batches")，初值0。构造不取 SparkContext，成功缓存实际注册 accumulator，失败可重试，clone 独立冷缓存；这些派生状态不入 child-only key/hash/JSON。复制 Session 已沿[公共入口合同](#spark-plan-copy-context-decision)选择：公开 makeCopy 激活原非空 Session，clone/换 child 在当前 Session 重建；旧统一保留原指针的断言已改正。GC Trace 覆盖 Session Member、sealed graph-free metric lease 和唯一 CodegenSupport parent。

源 public doExecute、protected doProduce、private genCodeColumnVector 完整名义签名均保留；后三者实现明确 mock，在指标/child 列式执行、evaluator、批次/向量提取、代码生成、批次 close 之前拒绝。genCodeColumnVector 的源 DataType 使用既有 duckdb::LogicalType 映射；CodegenContext/ExprCode 仍为已有不透明瞬态域。源未覆写 doConsume，保留 CodegenSupport 默认 unsupported。没有实例化 JVM 行/列向量、通用逐行 codec、额外执行阶段、转换 buffer 或新的资源释放权威。执行等价、usePartitionEvaluator、真实批次资源释放/取消与策略安装均未实现，不能从 PP 定义推导支持运行。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增真实角色/唯一根、marker不含Codegen、driver拒绝与实际 TaskContext 短路、重复输出/物理属性、四默认派生属性、child-key clone、公开执行 mock 和输入单元素委托断言。其 Probe 只返回 null 作为生命周期观察，不伪造 RDD 执行；非空数据交接未认证。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)使用原真实 Session/backend/SparkContext 夹具，覆盖两个计数器、构造/复制冷态、实际注册重用、失败重试、Session归属及执行mock无指标副作用。C++ 断言未编译/未运行；源运行测试仅作依据。Sort 资源合同及 V2 公共组合仍为独立待决，四个自定义 PP 未替换。

<a id="spark-plan-copy-context-decision"></a>
### 复制入口与 Session 环境的分派（已授权修正；未运行验证）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SparkPlan.scala:98–104 只覆写单参 makeCopy；TreeNode.scala:338–350 的 withNewChildren 经具体 case-class copy 重建，789–828 的 clone 调用私有双参 makeCopy(newArgs, allowEmptyArgs=true)，绕过 SparkPlan 单参 override。QueryPlan.scala:251 的 mapExpressions 则调用公开 makeCopy。已核读 TreeNodeSuite 的 clone/普通孩子深复制/inner child 共享、withNewChildren/标签用例，以及 QueryPlanSuite 的 mapExpressions origin 保持用例；未运行源测试。此前“所有复制都保留非空原 Session”的解释不准确，已有 static 通过不作为该断言依据；用户已确认本轮公共合同与受影响节点修正范围。

当前 [TreeNode](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp)的公开 make_copy 通过同步、瞬态 with_make_copy_context hook 构造；clone 先在调用者环境复制各自孩子，再直接重建父，with_new_children 在孩子相同时仍返回 self，否则直接重建。二者均绕过公开 makeCopy 的上下文 hook，保留 origin、null/arity 校验与标签复制路径。[QueryPlan](../../modules/query/catalyst/include/lemo/catalyst/plans/query_plan.hpp)先在调用者环境变换表达式，仅实际重建时进入同一 hook，保留原 origin/标签。普通 Catalyst 节点 hook 默认直接调用，不引入 execution 依赖或持久回调。

[SparkPlan](../../modules/query/execution/include/lemo/execution/spark_plan.hpp)提供 protected copy_context_session 读取 hook；[实现](../../modules/query/execution/src/spark_plan.cpp)只在该 Session 非空时使用既有 activate_query 词法作用域，成功/异常均恢复外部实际 Session 与 SQLConf。没有新增 Session 栈、持久闭包、GC 根、Task 资源、执行阶段或 Worker 协议。此修正不全局迁移 SparkPlan.session/conf：尚未持有真实构造 Session 的其他节点默认无上下文，不据此宣称所有 PP 根合同已齐全；V2 继承/状态采用[已确认的公共组合适配](#v2-command-composition)。

已接入以下持有真实 Session 的节点：已发布 SampleExec、SortExec、ObjectHashAggregateExec、MergingSessionsExec、MergeRowsExec、WindowInPandasExec、AggregateInPandasExec，以及本轮 ColumnarToRowExec。前三类局部强制保留旧 Session 的 helper 已移除调用；所有普通构造在实际当前环境捕获 Session。PythonSQLMetricsNode 的 prepare_python_metrics_for_copy 同样从当前环境构造六个新指标，其实际消费者为 WindowInPandas/AggregateInPandas（另有测试 leaf）。Session 仍由原 Member Trace，metric lease 沿原封闭资格；copy_context_session 只读取该字段，源 case key 不变。UpdatingSessionsExec 没有对应 helper，不在该修正集合。

设节点构造 Session 为 A、调用者为 B：公开 makeCopy 在 A 的活动环境读取 child 能力/配置、保存 A；clone/换 child 在 B 求值并保存 B。若原 A 为空，公开 makeCopy 不激活默认 Session，继续从 B 构造；原节点本身不会因此被修补。对 eager Python 指标，构造期按所选 Context 注册独立 cells，缺 Session 则沿既有规则拒绝；对 lazy 指标，复制保持冷态，首次访问使用新节点捕获的实际 Session，失败重试合同不变。Sort eager radix 同样在选定构造环境重新读取，尚无 sorter 运行消费验证。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增 A/B 配置相反的合法列式 child：makeCopy 原 A 允许时成功、原 A 拒绝时失败，clone/换 child 按 B 判断；验证成功/异常后恢复 B、原 Session 为空、两类复制在作用域退出后真实指标注册的归属，以及表达式变换在 B/重建在 A。[aggregate_exec_test.cpp](../../modules/query/execution/tests/aggregate_exec_test.cpp)分别覆盖四个 aggregate/Pandas PP 和 Python 指标 helper 的公开 makeCopy/clone A/B 注册；无 Session 下 eager child 替换明确拒绝，不用原 Session 指针掩盖。MergeRows 的实际大小写 resolver 用相反 A/B 配置观察三入口差异，写在 [spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)。旧“clone 保留 A”用例改为公开 makeCopy，另立 clone 捕获 B 的反例，不通过更改 expected 隐藏源入口差异。

C++ 定义断言尚未编译/运行，资源恢复/多线程执行、非空列转行数据、所有 PP 的完整根 Session/conf 及四个自定义 PP 替换不在本修正认证范围。静态脚本检查与独立源码 review 只证明其覆盖范围，交付报告分别列出。Sort sorter/cleanup 和 InputAdapter 渲染继续保留待决身份；V2 组合已按[独立合同](#v2-command-composition)适配。

<a id="hive-script-transformation-definition"></a>
### HiveScriptTransformationExec（定义；执行与 SerDe helper mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` HiveScriptTransformationExec.scala:50–193 具体 PP 全文已核读，并核对同文件的 writer thread/IOSchema 调用边界；源测试 HiveScriptTransformationSuite 的工厂、LazySimpleSerDe cat、上游异常传播、非法脚本退出与等待进程终止、schema-less 场景已核读，未运行。原 Scala `private[hive]` 通过内部 C++ namespace/header 的可见范围适配，不引入新的 planner/外部服务调用入口；C++ 不能完全表达 Scala 包级访问控制。

[节点定义](../../modules/query/execution/include/lemo/execution/hive/hive_script_transformation_exec.hpp)位于 lemo::hive::execution，真实继承现有 BaseScriptTransformationExec（UnaryExecNode），与 SparkScriptTransformationExec 保持独立类型。四个源 case 字段按顺序为 script、output、child、ioschema，无默认参数；script 字节、output 槽顺序/重复与属性身份、完整九字段物理 IOSchema 均保留，SerDe/recordReader/recordWriter 名称只作元数据，构造不加载/解析/验证运行类。output 作为普通表达式字段参与重写，必须保持 Attribute 类型；四字段均参与结构 key，clone/孩子改写/表达式改写保持原具体类型。

沿基类 producedAttributes=outputSet-inputSet、outputPartitioning=child.outputPartitioning；outputOrdering、child distribution/ordering requirements 与 metrics 都保留源默认，不能顺带继承 child 的排序。所有持久字段只存受管属性 Member、string 与已有封闭 IOSchema 资格；唯一 Unary/SparkPlan 根 Trace，没有 SerDe、流、线程、JVM 对象或任意 shared_ptr 持久字段。

[实现](../../modules/query/execution/src/hive/hive_script_transformation_exec.cpp)保留 source public processIterator 和 private createOutputIteratorWithSerde 的参数顺序/完整名义签名。后者的 AbstractSerDe/StructObjectInspector 仅为 shared_ptr 指向的不透明瞬态域，沿已有 Base 的 WriterThread/InputStream/Process/CircularBuffer/Configuration/RowIterator 引用域，未定义对象内容。两者均明确 mock，在 initProc、SerDe 初始化/反射、投影、迭代、writerThread.start 与任何 I/O 之前拒绝；无 serde、input-only、output-only、双 serde 分支都未实现。继承的 public doExecute 沿基类明确拒绝；其诊断名称统一为 BaseScriptTransformationExec，以正确覆盖 Spark 与 Hive 两个子类，未改变任一执行结果或新增 override。Spark 既有断言同步该基类诊断。

HiveScriptTransformationWriterThread、HiveScriptIOSchema/HiveInspectors 的运行类与辅助方法未迁移。源 EOF/NoSuchElement、进程退出等待、NonFatal 错误重抛、RecordReader/Writable 复用、Thread/TaskContext 绑定、取消/资源清理尚无 native 等价实现或运行证据，不能由完整 PP 定义推定完成。没有安装 Hive strategies/Planner/Worker 路径或 JVM/Hadoop/Hive 依赖；本轮不改变[单机执行边界](../design/README.md#single-engine-execution-boundary)。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)增加四字段独立键、真实继承/唯一根、Spark/Hive 不同类型、raw script/NUL、重复输出与 produced/references、物理属性默认、typed 表达式重写、clone/换 child、空定义值、未加载 SerDe 名称/原属性序列，以及重复执行/iterator mock 在孩子执行前拒绝的定义断言。C++ 未编译/未运行；必要的静态检查和独立源码审查单列交付，不能认证源 runtime 测试。四个自定义 PP、Sort Task 资源与 V2 组合未处理。

<a id="debug-set-accumulator-definition"></a>
### DebugExec 前置：SetAccumulator（独立定义）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` debug/package.scala:210–230 的 SetAccumulator 全文、随后 DebugExec 的 ColumnMetrics/tupleCount/columnStats 注册与访问关系已核读；DebuggingSuite 的 DataFrame/Dataset debug、广播/列式委托观测断言也已核读，未运行。该类属于 SQL execution.debug，不能误放入通用 RDD util 核心，也不能用返回 vector 快照的 CollectionAccumulator 替代源 live Set。

[SetAccumulator<T>](../../modules/query/execution/include/lemo/execution/debug/set_accumulator.hpp)继承既有 [AccumulatorV2](rdd-core.md#accumulator-core)，保留 isZero、copy、reset、add、merge、value 六方法，不自行注册 Context。value 每次返回同一个可变集合对象：调用者增删及 reset 对所有原别名可见；copy 创建独立集合，只复制 membership，不复用原集合或复制原注册元信息。merge 通过 typed other.value 求并集、去重，允许其他兼容 AccumulatorV2 子类及 self merge，不增加 concrete-class cast 限制；null other value 在 native 以明确 logic_error 适配 JVM null failure。

源 Collections.synchronizedSet(java.util.HashSet) 用 native detail::SynchronizedSet 引用适配，内部 std::unordered_set 与逐方法可重入互斥；原 SetAccumulator<T> 的输出类型映射为 shared_ptr<SynchronizedSet<T>>，不映射成值快照。显式 snapshot 只供 copy/merge 迭代及 driver 观察，保留 public value 的活对象身份。元素域须提供其 native 等价/hash；可空域通过 optional<T> 表达，空字符串与 null 不合并；unordered 遍历顺序与源 HashSet 一样不作稳定顺序承诺。这里不是完整 java.util.Set/JDK 泛型对象桥，也未新增通用任意 JVM 对象/T 的解析与比较域。C++ per-method 锁与迭代 snapshot 是容器适配；并发 copy/merge 的逐步交错/Java iterator 失效行为不作完全等价认证，没有运行并发测试。

原始 Set 对象/指针仍无直接 PlanningNativePolicy/Qualification；经后续封闭 lease 才可在规划字段中持有。它仅含运行指标状态，未保存数据批次/行值、编码器、callbacks、Task/Session 或新的指标传输协议。后续 [DebugMetricLease](#debug-metric-lease-definition)、[ColumnMetrics/数组](#debug-column-metrics-definition)及 [DebugExec](#debug-exec-definition)已分别补齐定义；本增量不提供任意 shared_ptr 进入 GC 图的权限，未安装 debug 用户入口或 source runtime-type 采集。源 Accumulator 的 transport/Attempt 选择/失败接纳规则仍由原 owner 负责，不因本集合类而开放。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增真实 typed 基类、空初值、live value/erased facade 同一身份、add 去重、外部 live 修改、独立 copy、reset 不换别名、跨具体类 merge、self merge、copyAndReset 与 optional 元素域 null/empty 的定义断言；预期来自上述六方法源码，未用当前 actual 反推。C++ 未编译/未运行；静态检查与独立源码 review 仅认证所覆盖的定义范围。DebugExec 节点定义见后续增量；其实际运行、四个自定义 PP 替换、R/Arrow 可变数组/广播引用域、Sort 资源/V2/渲染待决仍未闭合。

<a id="debug-metric-lease-definition"></a>
### DebugExec 前置：Long/Set 指标的封闭规划引用

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` debug/package.scala:238–246 的普通 LongAccumulator/SetAccumulator 注册，SparkContext.scala 的 register(acc)/longAccumulator，以及 AccumulatorV2.scala:50–64 的注册全文已核读。源默认 **name=None、countFailedValues=false**；Debug 的普通计数器不能用 SQLMetric 的强制 internal/SQL 标记替换，尽管两者该 failed-values 配置同为 false。没有引入新的失败任务指标接纳政策。

[DebugMetricLease](../../modules/query/execution/include/lemo/execution/debug/debug_metric_lease.hpp)是内部 C++ 所有权适配器，不是额外 Spark PP 或 accumulator 类型。它只允许两种精确具体类型：TupleCountLease 持现有 util::LongAccumulator，ElementTypesLease 持前置 SetAccumulator<optional<string>>；后者将源 Scala String 的 null 保留为独立成员。唯一工厂 create_registered 接受短暂的实际 SparkContext&，内部 make_shared 精确构造已知类，再调用既有 register_accumulator(context, None, false)，成功后才返回引用。缺少 Context 不伪造默认对象，注册/cleaner 失败原样传播，不发布 lease。

私有构造函数不接受外部 shared_ptr；没有 acquire(pointer)、deleter、callback、子类或可变 native handle 注入入口。内部 const shared_ptr 的对象与控制块来源均由唯一工厂固定，getter 返回该原始实际计数器，字段复制保持同一 original 身份；新工厂调用创建独立注册项。只有两个精确 lease 类型具有显式 NativeQualification，原始 Long/Set 指针及泛型 accumulator 均无规划字段资格。validate 检查完整引用；不把外部 AccumulatorContext 后续移除注册身份等同于 GC 所有权失效，因此不增加全局 registry 生命周期权威。

两种计数器的闭包仅含 native scalar/string/optional、数值原子、封闭集合与互斥锁及本身 shared 控制块，没有规划 Borrow/Member、Session、Context、Task 或任意函数对象。Source Set 泛型的其他 T 不因这个资格声明而被放行；当前单独的 SetAccumulator 仍可在规划堆外使用。计数器实际值继续由原 AccumulatorV2/AccumulatorContext 维护，不建立一份影子值、通用 codec、Task I/O 或独立传输/提交事实。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增实际 planning-heap holder，将两个 qualified lease 放入 PlanningFields/Trace；使用原真实 Session/backend/SparkContext 夹具，核对原始实际注册身份、空名称/false 标记、初始值、普通 internal/metadata 标记、live 更新、nullable 成员、lease copy 与 fresh factory 的不同身份，以及无默认/无外部 pointer 构造资格。C++ 未编译/未运行，释放本地 Context handle 的断言只证明 holder 仍持有 counter，不证明 Session/服务整体生命周期已测试。

上述 lease 已由 [DebugExec](#debug-exec-definition) 的实际派生字段使用，构造顺序与 fresh scope/cells 也已组装；此 lease 的普通值复制仍不等于源 ColumnMetrics.copy 或 DebugExec.copy。dumpStats/类型采集、失败/取消/恢复与真实行执行/Task transport 都未支持；GC 回收及注册失败运行场景未验证。静态检查和独立审查仅覆盖各次定义范围。

<a id="debug-column-metrics-definition"></a>
### DebugExec 前置：ColumnMetrics 与固定长度引用数组

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` debug/package.scala:238–246 的内嵌零字段 case class 与 Array.fill 调用已核读。另按 Spark 使用的 Scala 2.13.16 核读 SyntheticMethods.scala 的 thatTest/equalsCaseClassMethod、Unapplies.scala 的 caseClassCopyMethod、ExplicitOuter.scala 的外部参数生成，以及 Array.scala 的 empty/fill 全实现。内嵌类的相等检查不能只用普通 isInstanceOf；同一外部实例的零字段 case 值相等，不同外部实例不相等；生成的 copy 新建同一外部实例中的类，重新执行 eager 初始化。Array.fill 的参数为 by-name，每个正数槽独立求值；n<=0 返回新空数组且不求值，不能套 Java newArray 的负长度错误。均未运行 Scala/JVM oracle。

[debug_column_metrics.hpp](../../modules/query/execution/include/lemo/execution/debug/debug_column_metrics.hpp)的 DebugColumnMetrics 是 [DebugExec](#debug-exec-definition).ColumnMetrics 的 native 定义。内部 ColumnMetricsScope 是隐含 outer 的 native 适配：一份独立 managed 身份加原始 Session Member，只提供此内部类实际观察的外部身份与 sparkContext，不是第二个 PP/Session/Context，也不以 Session 相等代替外部实例相等。它使所有可能抛异常的 GC 分配与实际指标注册都在 prepare 完成，构造函数只做 noexcept 移动，无须保存半构造父对象或在 cppgc 构造内分配。每个 DebugExec.prepare 都新建 scope，节点与其内嵌指标通过同一 managed 身份关联，不保存半构造父对象指针。Source JVM 的隐式父对象布局/完整强引用保留集合没有机械复制，也未认证完整 Scala path-dependent 静态类型或反射接口。

ColumnMetrics 保持零个显式 case 字段、ColumnMetrics() 诊断、零 product arity 与 productElement 越界拒绝；equal 只读取相同 scope 身份，hash 对所有无字段实例为相同 native prefix hash，和 mutable 指标内容无关（不承诺 Scala Murmur 数值逐位一致）。elementTypes 由现有 ElementTypesLease 每次在 scope 所持实际 Session/Context 中新建并注册，None 名称/false failed-values；copy 沿原 scope 再构造一套空指标，**不是**复制 SetAccumulator 的已有 membership，也不切换调用者活动 Session。缺实际 Session/Context 或 provider/注册失败明确传播，原对象不被修改；没有默认 Context 或伪指标。

DebugColumnStatsArray 仅为 ColumnMetrics 的 fixed-length managed 引用数组适配，不是一个通用 Array/JVM 对象桥。只允许该具体 managed 类型或 null 的槽、Int 索引、固定长度、边界检查和原地替换；借用别名看到同一数组变化，clone_array 返回独立数组但保留原元素引用，不新增注册。该合同对应 [JLS 17 数组成员与 clone](https://docs.oracle.com/javase/specs/jls/se17/html/jls-10.html#jls-10.7)。snapshot 只是当前 owner 帧内的引用读适配，不把公开数组变成值序列；DebugExec getter 直接返回该数组身份。Native out_of_range/length_error 对应索引/表示域失败，不改变 Source Array.fill 的 n<=0 规则。完整 JVM 协变数组检查、任意其他元素域和序列化未移植。

所有持久引用都走同一 planning heap 的 Member/PlanningFields/Trace：scope→实际 Session、ColumnMetrics→scope/封闭 Set lease、数组→各 ColumnMetrics；未放行任意 shared_ptr、跨 owner Borrow 或 callback。fill 中创建的对象沿既有当前帧 pin 机制保持存活，未增加 collector/root/跨线程入口；数组赋值仍由 owner 帧串行访问，不认证 JVM 无同步数据竞争的逐步行为或 GC 回收运行。对象仅描述运行指标，无业务行/批次、Task I/O 或第二份指标值。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)的实际 Session/Context 夹具覆盖：同 Session 不同 outer 身份、同 outer 不同对象/计数器但 case 值相等、zero product、A/B 活动 Session 下 copy 的原 scope 注册与新空 cell、fill 多次 eager 初始化、空/负 fill 不求值、数组身份/浅克隆/live cell/槽替换/null/bounds、缺 Session/失败 copy 保留原值。断言来源为上述 Spark/Scala/JLS，C++ 未编译/未运行；不把源码断言或静态检查说成 oracle 通过。

这些具体类型已由 [DebugExec](#debug-exec-definition) 的原嵌套类型 alias/派生字段使用；节点复制新建 scope/数组/cells。运行 evaluator、类型收集、Task transport、错误/取消/恢复和 debug 用户入口仍未支持，四个自定义 PP 与 Sort/渲染待决均未关闭。

<a id="debug-exec-definition"></a>
### DebugExec（自身定义完成；行执行/dumpStats mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` debug/package.scala:232–305 全节点、DebugQuery.debug:176–193 包装/调用入口及 DebugEvaluatorFactory 全文已核读；DebuggingSuite 的基本 debug、codegen 输出及 SPARK-28537 广播/列式零计数观察用例已核对，未运行。采用单 child case 字段、UnaryExecNode with CodegenSupport 的真实组合；其源码入口是 Dataset debug 工具包装执行计划，不应伪造一条 SparkPlanner 选择策略代替。

[DebugExec](../../modules/query/execution/include/lemo/execution/debug/debug_exec.hpp)真实继承 CodegenSupportNode<UnaryExecNode>，只有一个 SparkPlan/Unary 根与一份 CodegenSupport parent/Trace。child 是唯一结构字段；tupleCount、numColumns、columnStats、原 Session/隐含 outer scope 及指标值都不入 case key/hash/JSON。output、outputPartitioning、supportsColumnar 委托 child；outputOrdering、producedAttributes、references/usedInputs、required distributions/orderings 与 metrics 保留源默认。特别是普通 tupleCount/elementTypes 不加入 SQL metrics map，原 resetMetrics 不重置这两个调试状态；needCopyResult 仍沿真实 child CodegenSupport 默认委托。

[构造](../../modules/query/execution/src/debug/debug_exec.cpp)先沿既有图合同验证非空 child，再捕获当前实际 Session、每实例新建 outer scope，注册普通 LongAccumulator；其后先读取 child.output.size 作为 numColumns，再独立读取第二次作为 Array.fill 长度，逐槽注册新 ColumnMetrics。两个读取不合并、不强制相等，保持合法 child 动态 getter 的源时序。普通计数器和 Set 使用实际 Context、name=None/countFailedValues=false，空列仍有一个 tupleCount 注册、零个 ColumnMetrics。超出源 Int 的 native 表示域明确 length_error；没有默认 Session/Context 或伪注册。所有分配/可能异常发生在 prepare，managed 构造只 noexcept 移动。

原 public tupleCount/numColumns/columnStats 的 getter 保留对应 native 类型；column_stats 返回同一个 mutable managed 数组引用，ColumnMetrics 为前置类型的嵌套 alias，make_column_metrics 是 new instance.ColumnMetrics() 的 C++ 拼写。scope 携带实际 Session 与每实例身份，不以 Session/结构相等代替原外部实例身份；同一节点新建内嵌类和其 copy 保持原 scope，新的 PP copy 则重建 scope/空 counters/数组。公开 makeCopy 由已有根 hook 激活原非空 Session，clone/换 child 从当前 Session 构造；无活动 Session 的 clone 沿源 eager 失败，同 child 改写仍返回原节点而不构造。

public inputRDDs 按实际 child CodegenSupport cast/delegate，非 codegen child 在调用时明确失败；public doProduce 转发 child.produce(ctx,this)，public doConsume 忽略输入 row 并沿源 consume(ctx,input) 的默认 row 参数，未生成替代代码。现有 CodegenSupport 的通用 produce/consume 仍明确 mock，不构造不透明 Context/ExprCode，不宣称 codegen 已运行。Source public doExecuteColumnar/doExecuteBroadcast 原样委托 child 的实际列式/泛型广播入口；broadcast 用既有 std::any 类型擦除桥传递，未制造 Broadcast/RDD、拷贝业务批次或改变协议，子入口失败原样传播。

protected doExecute 与 public dumpStats 都在 evaluator、配置、child 行执行、计数/类型采集或显示输出前明确 definition-only 拒绝。源码行路径会逐行 tupleCount.add(1)、非 null 值记录运行类名并返回原 row；dumpStats 会读取当前 SQLConf/display/schema 并打印统计。这些运行/显示行为、PartitionEvaluator/Task transport、Dataset debug 工具入口和取消/错误/恢复尚未移植。本轮没有安装用户 API、Worker/Stage/RDD 分派或 JVM 生产依赖，也不把列式/广播的接口委托等同端到端支持。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增真实 Session/Context 与 metadata-only codegen child 夹具：在两次 output getter 中观察 tuple 已注册且尚无列指标，返回不同大小验证时序；检查唯一根/角色/可见性、字段/默认合同、ordinary counters 与 SQL metrics 隔离、outer 关系、fresh tree copy、A/B 注册归属、无 Session、相同/不同 child、数组身份/派生状态不入 key、非 codegen cast 失败，以及精确行/dump mock 与实际列式/广播子入口失败传播。夹具对全部数据模式抛异常，不返回伪 RDD/行/广播，不实例化 codegen Context。C++ 未编译/未运行；只将静态脚本/独立源码审查的实际范围作为证据，不认证整体调用链运行。

原生表示保留前置类型所声明的差异：未机械复制 JVM 完整隐式父对象强引用图、Scala path-dependent 静态类型/反射或逐位 hash，array 只由同一 planning owner 的 Member/Trace 保存与变更；GC 回收/并发 interleaving 仍无运行证据。SparkPlan 全局 Session/conf 与 tree-rendering 根合同也不因此宣称完成。四个自定义 PP 以及 Sort 资源等尚未确认的事项未替换或关闭。


<a id="v2-command-composition-decision"></a>
<a id="v2-command-composition"></a>
## V2CommandExec 的单根组合（已确认并适配，未编译/运行）

用户已明确接受可组合角色方案，要求先单独完成公共适配，再逐个翻译命令。固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 V2CommandExec.scala 全文、SparkPlan.scala 的 LeafExecNode/UnaryExecNode、SetVariableExec.scala:35–36 和 InsertAdaptiveSparkPlan.scala:50–58。源 V2CommandExec 是 SparkPlan 抽象类，LeafV2CommandExec 仅组合 LeafLike[SparkPlan]；需要 LeafExecNode/UnaryExecNode 的其他节点不能用 LeafV2 代替。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/v2_command_exec.hpp)将 native V2CommandExec 表示为构造封闭的 cppgc mixin；只有 `V2CommandExecNode<Base>` 可构造该角色。Base 必须唯一可隐式转成 SparkPlan，且不含另一个 V2 角色。辅助模板保留 Base 的真实节点家族，只添加一份 V2 Session、成功结果缓存和 recursive mutex；由最终 Trace 同时访问唯一 Base 根与角色字段。不存在第二计划对象、包装节点、额外分配或第二 Session/result 状态。模板自身不计为额外 Spark PP。

**保留的语言差异**：V2 角色类型自身不再隐式转换为 SparkPlan；通过 public final `spark_plan()` 取得同一受管对象的计划视图，视图按当前 owner/frame 访问。具体 PP 仍可唯一隐式转成 SparkPlan/PlanningHeapObject，角色与实际 LeafExecNode/UnaryExecNode 可相互 cast。这个显式视图是本次已批准的 C++ 适配，不声称与 Scala/JVM 继承/反射或 ABI 完全相同。

LeafV2CommandExec 现在组合 `V2CommandExecNode<LeafLike<SparkPlan>>`，保留源的 LeafLike 身份而不增加 LeafExecNode；其既有 protected 构造参数顺序不变，因此原所有直接和间接命令的字段准备、Session、Trace 和复制入口继续沿用。SetVariableExec 改为 `V2CommandExecNode<UnaryLike<SparkPlan>>`，仍不是 UnaryExecNode。后续源要求真正 LeafExecNode/UnaryExecNode 的类可采用相应 Base，本轮只提供公共组合，不批量新增命令。模板 do_execute 保留可覆写性，与源 protected doExecute 一致，不将 source 后续子类封死。

[结果实现](../../modules/query/execution/src/datasources/v2/v2_command_exec.cpp)仍在原 recursive mutex 下按实际 Session 的 activate_query 作用域执行 run，完整 schema 校验成功后才发布 result；run、激活或校验失败均不发布成功缓存，作用域按既有 RAII 恢复。collect/take/tail/iterator 从角色和 SparkPlan 两个视图进入时都使用这一份结果。默认 do_execute 沿原 native 次序先取得结果，再读取已绑定 backend，交给既有 completed_result_rdd，固定一个分区；没有另造 RDD/数据行或编码。to_catalyst_row 继续校验单个不可变原生完成行，既有 DuckDB 结果适配不变，并非新移植 JVM encoder。

[InsertAdaptiveSparkPlan](../../modules/query/execution/src/adaptive/insert_adaptive_spark_plan.cpp)按实际 V2 角色识别命令，再经同一 spark_plan 视图对子节点递归 apply 和 with_new_children；保留源命令本身不包 AQE、子树可继续准备的分支，不借角色更改策略、目录或提交状态权威。源 QueryExecutionSuite 的 SPARK-35378、SPARK-44145 及完成命令 execute 方法用例仅用于边界取证；上游测试未执行。

[定义与生命周期断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖实际 LeafExecNode/UnaryExecNode 组合、LeafV2/SetVariable 的准确家族、唯一根/显式同对象视图、受约束构造、角色/计划单份缓存、失败重试、schema 失败不缓存、实际 A/B Session/SQLConf 恢复、重建后的冷缓存和相等/不同 child 替换。使用真实 DuckDB 完成结果和原 backend 检查单分区 RDD；AQE 断言设 forceApply 和真实 logical link，若错过命令分支则进入明确抛错的 factory，而不返回伪 controller。另以角色视图持有唯一导出根，跨 owner frame/GC 检查 Session、子树、缓存结果与最后释放。以上 C++ 断言均未编译/未运行；静态脚本文档/模块检查与独立 review 单独报告，不将源码断言作为实际 GC、ABI、并发或 AQE 运行认证。

原各命令的 run mock、CTAS/V1 fallback、目录/表 provider 和真实生产命令接线缺口均保持原 owner 范围；不因公共抽象适配而宣称新命令已翻译或可运行。四个自定义 PP、Sort Task sorter 资源、InputAdapter 渲染、generic object RDD/AnyRef 等尚未解决。本轮没有编译、安装或更改 Worker/metadata 提交协议。


<a id="show-columns-definition"></a>
## ShowColumnsExec：V2CommandExec 与 LeafExecNode（定义完成，run mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowColumnsExec.scala 全文、analysis/v2ResolutionPlans.scala 的 ResolvedTable/LeafNodeWithoutStats、CatalogV2Implicits.MultipartIdentifierHelper、QuotingUtils，以及 ShowColumnsSuite/ShowColumnsSuiteBase 的基本输出、缺表与 namespace 冲突用例。后者的解析/分析错误仅用于确定边界，本轮未迁移或执行对应 SQL 测试。

[节点](../../modules/query/execution/include/lemo/execution/datasources/v2/show_columns_exec.hpp)组合 `V2CommandExecNode<LeafExecNode>`，对应源 V2CommandExec with LeafExecNode，未用 LeafV2CommandExec 代替。[已确认的公共组合适配](#v2-command-composition)保留唯一根和一份 Session/结果缓存。两个源 case 字段为有序 output: Seq[Attribute] 与实际 resolvedTable: ResolvedTable；前者允许空/重复/任意源 Attribute，不由 table schema 自动生成；后者作为受管非 child 逻辑元信息 Trace 保存，不把它变成物理 child 或字符串表名。Session 为既有继承运行环境，不入两字段 case key。

output 是实际命令结果描述，producedAttributes 为 outputSet；表达式参数仅含 output，references 扣除自产属性后为空。原 source leaf 的分布未知、空 ordering、空孩子要求/metrics、row-based 默认保留。clone 保持两字段及实际 native Session，并新建冷的 V2 结果缓存；相等/hash 将 ResolvedTable 按结构比较，catalog/table 对象身份及原始属性差别不能因显示名相同而合并。PP mapExpressions 只改结果 output，不递归修改独立 ResolvedTable 的 outputAttributes。

[实现](../../modules/query/execution/src/datasources/v2/show_columns_exec.cpp)的 protected run 在 table.columns、列名读取、toCatalystRow 或任何结果构造之前明确抛 definition-only 错误。源正常路径逐项读取 resolvedTable.table.columns() 的真实列名，并沿原顺序经 V2 行转换输出；它使用 provider 的 columns，而不是 ResolvedTable.outputAttributes 或临时 Describe 命令。此路径、空表列结果、provider 错误和生产 DataSourceV2Strategy/COMMAND 接线尚未实现。本轮未开放 BoundCatalogManager.lookup 或 PG 命令入口；既有 describe/schema/CLI 能力不构成本节点执行。

所需四字段 ResolvedTable、动态 qualifier/name、DUMMY 统计及当前 create 工厂限定域与独立验证见[元信息 owner](catalyst-catalog.md#resolved-table-definition)。[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补准确双角色/唯一根、全部字段独立键、重复/空属性、原始/限定属性分离、条件引用与空 namespace、clone/typed expression rewrite、PP/逻辑元信息隔离、默认属性以及重复 mock 拒绝且不访问 provider 的断言。C++ 未编译/未运行；静态脚本和独立 review 仅报告其实际范围，不认证构造模板实例化、GC、SQL 或 provider 运行。四个自定义 PP 与 Sort 等其他待决未处理。


<a id="show-create-table-definition"></a>
## ShowCreateTableExec：独立 DDL 展示节点（定义完成，run/格式化 helper mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowCreateTableExec.scala 全文、ShowCreateTableSuite 的 CTAS/simple/multi-partition/特殊标识符/嵌套 NOT NULL/comment 用例，以及 ShowCreateTableSuiteBase 的 SPARK-36012、SPARK-24911、SPARK-37494 和 schema/CTAS/属性案例。上述 JVM 测试只作格式化边界取证，本轮未运行。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/show_create_table_exec.hpp)直接组合 `V2CommandExecNode<LeafExecNode>`，采用[已确认的单根适配](#v2-command-composition)；不是 ShowColumnsExec 子类，也不是 LeafV2CommandExec。两个源字段依次是有序 output: Seq[Attribute] 与独立 resolvedTable: ResolvedTable；复用[原四字段元信息](catalyst-catalog.md#resolved-table-definition)。逻辑元信息为受管非 child 字段，结果输出允许空、重复和与表列不同的类型/身份；不能按预计运行 schema 强制改成一列字符串或用 table.output 替换字段。

output 是唯一表达式参数，producedAttributes 为 outputSet，references 扣除自产属性；继承 row-based、UnknownPartitioning(0)、空 ordering/metrics/孩子要求。复制保留实际 native Session 与非 child ResolvedTable，重建自身类型和冷的 V2 成功结果缓存；Session 不进入两字段 case key。ResolvedTable 按逻辑结构而非节点地址比较，输出属性按源顺序/重复比较，具体 ShowCreateTable 与相同字段的 ShowColumns 仍是不同节点。mapExpressions 只改命令结果描述，保持原逻辑表元信息。

源十个 private 方法均保留各自名称、参数顺序和返回类型：showCreateTable、showTableDataColumns、showTableUsing、showTableOptions、showTablePartitioning、showTableLocation、showTableProperties、showTableComment、showTableCollation、concatByMultiLines。原 StringBuilder 与 Iterable[String] 仅作 ddl_runtime 下的不透明临时名义类型，以 shared_ptr 保留可空/可别名的对象引用签名；没有定义对象内容、构造实例、迭代/写操作或在 PP 保存这类 payload。options 参数沿既有 native TableCatalog 字符串 map 域作只读临时值；不新增规划 native qualification、通用对象桥、序列化或 JVM 依赖。源 private 辅助方法没有改为公共生产接口。

[实现](../../modules/query/execution/src/datasources/v2/show_create_table_exec.cpp)的 protected run 及全部 private helper 都明确抛 definition-only 未实现错误，在 StringBuilder 实例化、provider 列/属性/partitioning、原始 schema/DDL、SQLConf 格式化、UTF8String 或结果行构造之前拒绝。没有返回伪 CREATE 字符串或成功空行，也不复用 PG lemo_source_ddl：后者只重建 PG 映射，不等于源业务表 DDL。继承的实际 Session 作用域与失败不缓存合同沿 V2 owner，不因 mock 而跳过或复制其状态。

后续运行需保留源次序与规则：CREATE 名称后先数据列/getRawSchema/toDDL 与 USING，再提取 option. 前缀，依次 options、partitioning/bucket、comment、collation、location、properties。options/properties 需按 conf.redactOptions 和键序输出并转义单引号；properties 排除保留键、option. 键和已提取 options 同名键。bucket transform 的兼容显示包括 CLUSTERED/SORTED/INTO BUCKETS；managed location 为 true（不区分大小写）时不显示 LOCATION。源 concatByMultiLines 的换行/缩进和空 iterable 规则也尚未实现。这里是已核源码的待实现合同，不是已具备格式化能力。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增实际双角色/唯一根、独立类型、两字段相等/hash/复制、非 child 持有、表达式隔离/类型拒绝、默认属性、Session 不入 key、空/重复输出及两次精确 mock 拒绝且 provider 无读取的断言。十个私有签名由静态源码审查核对，未用假 builder/iterable 或私有访问后门执行它们。C++ 未编译/未运行，模板实例化、GC、所有 DDL/脱敏/资源/SQL 运行和生产策略/COMMAND 均未验证或安装；静态脚本与独立 review 的证据单独报告。四个自定义 PP 与其它待决保持原范围。


<a id="show-functions-definition"></a>
## ShowFunctionsExec：六字段函数列举描述（定义完成，run/applyPattern mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowFunctionsExec.scala 全文、FunctionCatalog.java 的 CatalogPlugin 超类型和 list/load 方法，以及 ShowFunctionsSuite/ShowFunctionsSuiteBase 的持久/临时 USER、SYSTEM 内建函数/操作符、ALL、精确名、`*` 和 `|` pattern 案例。源 JVM 测试未执行，pattern 算法内部没有在本轮移植。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/show_functions_exec.hpp)采用已确认的 `V2CommandExecNode<LeafExecNode>` 单根组合，保留六个无默认值源字段：output: Seq[Attribute]、catalog: FunctionCatalog、namespace: Seq[String]、userScope: Boolean、systemScope: Boolean、pattern: Option[String]。namespace 保留顺序、大小写、重复、空分段和空 Seq；两个 scope 独立存储，四种组合均可描述；None、Some(空字符串)、Some("*") 不在构造或复制时合并。未按 pattern/namespace 预查询或规范化目录。

FunctionCatalog 沿既有 native 受管角色保存并 Trace；prepare 校验同一对象具备源必需的 CatalogPlugin 身份，不以服务名替代对象。原 output 保存完整属性槽，允许重复和空结果描述；只有 output 参与表达式映射，producedAttributes 为 outputSet，references 扣除自产属性。其余 row-based、UnknownPartitioning(0)、空排序/metrics/孩子要求沿叶/根默认。复制保留实际 Session 并新建冷 V2 状态；Session 不入 case key，catalog 按既有服务身份、其余五字段按原值/序列结构相等/hash，表达式改写保持 Attribute 类型。native 字符串 Seq/Map、catalog 身份与诊断/JSON/hash 的既有表示边界沿原 owner，不承诺任意 JVM 插件自定义 equals 或逐字输出。

[实现](../../modules/query/execution/src/datasources/v2/show_functions_exec.cpp)保留 protected run 和 private applyPattern(names: Seq[String]): Seq[String]；后者沿现有 native 字符串序列签名表达，**两个函数体均明确 mock**。run 在读取 builtin registry、operators、Session temporary functions、catalog.listFunctions、名称、pattern、排序/去重或转换结果行之前拒绝；即使两个 scope 都为 false，也不伪造已实现的成功空结果。原 V2 的实际 Session 作用域及失败不缓存保持不变。

源后续运行合同：systemScope 选择 FunctionRegistry.functionSet、TableFunctionRegistry.functionSet 和 builtinOperators，并对 unquoted 名称过滤；userScope 先取临时函数的 unquoted 名称，再取目标 namespace 的 catalog 函数短名，分别 applyPattern 后只对持久目录函数组成 catalog + namespace + name 的 quoted 名。最终 userFunctions ++ systemFunctions 整体 distinct.sorted 并逐名 toCatalystRow。applyPattern 在实际调用时才以 pattern.getOrElse("*") 交 StringUtils.filterPattern，不能提前改变 case 字段或把过滤放到限定名之后。这些列举/过滤/引用/排序/错误行为尚未实现，不能由描述字段存在推导 UDF 可调用。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补真实角色/唯一根、六字段独立比较、同字段 hash/clone、namespace 和三个 Option 形态、两个 scope 的四种组合、typed output 改写、Session 非 key、默认属性/空重复输出及两次精确 mock 拒绝。目录夹具的 list/load 都仅抛错，不返回伪函数列表，并用调用计数证明定义与 mock 无 provider 访问。私有签名按源静态核对，不为测试开放过滤入口。C++ 未编译/未运行；模板、GC、registry/临时函数、实际 pattern/SQL 与生产 DataSourceV2Strategy/COMMAND、BoundSessionCatalog 的 lookup/metadata 接线仍未验证或安装。四个自定义 PP 及其他待决未改变。


<a id="show-namespaces-definition"></a>
## ShowNamespacesExec：根/子命名空间列举描述（定义完成，run mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowNamespacesExec.scala 全文、SupportsNamespaces.java 的 CatalogPlugin 超类型及两个 listNamespaces 合同，以及 ShowNamespacesSuite/ShowNamespacesSuiteBase 的根列举、当前 USE namespace 不改变根域、pattern、缺 namespace/能力错误、SPARK-34359 legacy schema、SPARK-39149 数字名称不引用用例。JVM 测试未运行；相应 SQL 分析/运行能力没有随此定义安装。

[节点](../../modules/query/execution/include/lemo/execution/datasources/v2/show_namespaces_exec.hpp)采用真实 `V2CommandExecNode<LeafExecNode>`，不是 LeafV2CommandExec。四个无默认值字段依序为 output: Seq[Attribute]、catalog: SupportsNamespaces、namespace: Seq[String]、pattern: Option[String]；namespace 的任意层次、大小写、空分段、重复以及 None/Some(空)/Some("*") 均原样保留，不预选当前 namespace、补星号或强制标准输出宽度。catalog 沿既有受管 mixin 保存，校验同一对象满足源 CatalogPlugin 超类型并 Trace，不以目录名替代服务身份。

output 是唯一表达式参数，producedAttributes 为 outputSet，references 扣除自产属性；其余 row-based、UnknownPartitioning(0)、空排序/metrics/孩子要求沿源叶/根默认。相等/hash 包含四字段，catalog 按已有 native 服务身份，namespace/pattern 按值，output 按属性顺序/结构，保留重复。clone 保留实际 Session 和原字段并新建冷 V2 状态；Session 不入源 key。typed mapExpressions 可将 output 属性名改为 databaseName，但不在定义阶段派生或缓存 isLegacy，也不重写 namespace/pattern。现有 native 字符串序列/Option、graph null 校验和诊断/JSON/hash 的语言表示边界保持原范围，不宣称任意 JVM 自定义服务 equals 或逐字显示一致。

[实现](../../modules/query/execution/src/datasources/v2/show_namespaces_exec.cpp)的 protected run 在两个 listNamespaces 入口、output.head、legacy 判定、引用/pattern、原生行转换或返回结果之前明确抛 definition-only 错误。空 output/root namespace、legacy 输出名或没有 pattern 时也不伪造成功空结果。V2 的实际 Session 激活和失败不缓存沿[已确认公共合同](#v2-command-composition)保留。

待实现的源执行次序：namespace 非空调用带参数 listNamespaces，否则调用根重载；provider 返回完整 multipart 名称（例如请求 a 得到 a.b），不自行裁掉父前缀。之后读取 output.head.name == "databaseName"；只有该 legacy 标记且**全部**返回名称长度为 1，才取未引用 head，否则逐名称用 NamespaceHelper.quoted。再对每个已格式化名称按 Some(pattern) 调 StringUtils.filterPattern(Seq(name), pattern)，None 直接通过；这里没有 ShowFunctions 的 None→"*" 转换。源按 provider 顺序追加结果，没有统一排序或去重。引用/legacy/过滤、provider 错误、真实行结果和 SQL 行为都尚未实现或验证；不把构造字段合法等同空 output 可成功执行。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补角色/唯一根、四字段独立比较/hash/clone、同名不同 catalog、原 namespace、None/空/star、typed legacy 输出改写、Session 非 key、默认属性/空重复 output，以及 root/nested/legacy/空 pattern 多种定义重复精确 mock 拒绝。沿既有目录夹具调用计数核对没有 name/list/load，未消费夹具返回的空列表证明业务结果。C++ 未编译/未运行，模板实例化、GC、provider/legacy/pattern、DataSourceV2Strategy/BoundCatalogManager/COMMAND 生产接线均没有运行认证。既有 metadata namespace RPC/CLI 仍是独立的有限底座，不是本 PP 已支持；四个自定义 PP 与其他待决保持原范围。


<a id="show-tables-definition"></a>
## ShowTablesExec：表列表与临时标记描述（定义完成，run/isTempView mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowTablesExec.scala 全文、TableCatalog.java 的 CatalogPlugin 超类型/listTables 合同，以及 ShowTablesSuite/ShowTablesSuiteBase 的已有表、pattern、current catalog/namespace、SPARK-34560 属性身份、USE、缺 namespace 和 V2 多级/空 namespace 用例。相邻 extended/temp-view suite 内容只用于辨别其他节点范围，不代表 ShowTableExtended 或临时视图机制迁移；上游测试未执行。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/show_tables_exec.hpp)使用真实 `V2CommandExecNode<LeafExecNode>` 单根组合，不是 LeafV2CommandExec 或 ShowNamespacesExec 子类。四个无默认值源字段依序是 output: Seq[Attribute]、catalog: TableCatalog、namespace: Seq[String]、pattern: Option[String]。catalog 是受管服务角色并 Trace，同对象校验源 CatalogPlugin 超类型；namespace 保留完整原序、大小写、重复、空分段/空 Seq，pattern 的 None/空/star 保持不同，不在构造阶段查询当前 namespace 或分类 session catalog。原 output 保留属性/顺序/类型和重复/空槽描述，不强加运行三列 schema 或提前制造 isTemporary 值。

只有 output 进入表达式映射；producedAttributes 为 outputSet，references 扣除自产属性。row-based、UnknownPartitioning(0)、空 ordering/metrics/孩子要求沿源默认。clone 保留四字段及实际 native Session、新建冷 V2 状态，Session 不入源 case key；catalog 按现有服务身份，其他字段按序列/属性结构或 Option 值比较/hash。同名不同服务不合并，typed 输出重写不改 catalog/namespace/pattern。原 native graph null、字符串序列/Option 与诊断/JSON/hash 表示边界保持，不宣称任意 JVM equals/反射或逐字显示支持。

[实现](../../modules/query/execution/src/datasources/v2/show_tables_exec.cpp)保留 protected run 和 private isTempView(Identifier, TableCatalog): Boolean。私有 Identifier 沿既有 connector Identifier 的临时 shared_ptr 引用域，不缩成 TableIdentifier、短名字符串，也未增加持久字段或 native qualification。两个函数体都明确抛 definition-only 错误，在 listTables、过滤、命名空间引用、session catalog/临时视图查询或行转换之前拒绝；非 session catalog 也不以返回假 false 声称临时判断已实现。继承的实际 Session 作用域和失败不缓存沿[公共 V2 owner](#v2-command-composition)保持。

待实现的源行为：调用 catalog.listTables(namespace.toArray)，对每个返回 Identifier 的**短名**按 Some(pattern) 过滤，None 不调用过滤；匹配项依次用返回 Identifier 自身 namespace 的 NamespaceHelper.quoted、原短名和 isTempView 组成结果，不能用请求 namespace 冒充返回值。保留 provider 原序，无额外排序/去重；未匹配项不转换行或调用临时判断。isTempView 先用 CatalogV2Util.isSessionCatalog 判断传入 catalog，只在该分支以 ident.namespace + ident.name 的原分段序列查询 SessionCatalog.isTempView，否则返回 false。这些 provider/过滤/引用/临时标记/行结果及错误处理都未实现或认证，不把三列属性描述当执行结果。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增准确角色/唯一根、四字段独立键/clone/hash、原 namespace、None/空/star、typed 输出改写且保留 BOOLEAN 类型、Session 非 key、默认属性及空/重复输出。两种 catalog 名下空 root 描述均重复精确 mock 拒绝，沿既有 metadata-only 目录夹具调用计数检查不 name/list/load，未消费其空列表来证明业务结果，也没有测试私有访问后门。C++ 未编译/未运行；模板、GC、私有临时判断、provider/pattern、SQL/COMMAND/策略和 BoundCatalogManager 生产装配仍缺运行证据。旧 metadata ListTables RPC/CLI 只是独立底座，四个自定义 PP 与其他待决未变。


<a id="show-tables-extended-definition"></a>
## ShowTablesExtendedExec：无分区选择的扩展列表（定义完成，run/getTableDetails mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 ShowTablesExtendedExec.scala:39–124、TableCatalog.java，以及 ShowTablesSuiteBase 的缺 namespace、无匹配表、multi tables 扩展信息及 local/global temp-view 案例。读取同源文件 ShowTablePartitionExec 部分用于明确分区分支边界，没有在本节点增加 partSpec/table 字段，也没有将同文件两个 PP 合并。源 suite 中分区失败等案例不算本轮已翻译/运行能力，上游测试未执行。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/show_tables_extended_exec.hpp)为独立 `V2CommandExecNode<LeafExecNode>`，不是 ShowTablesExec 或 LeafV2CommandExec 子类。四个无默认值源字段依序为 output: Seq[Attribute]、catalog: TableCatalog、namespace: Seq[String]、**pattern: String**；pattern 保持必填非 Option，不把空字符串转为 None/星号，不增加分区选择或临时标记状态。catalog 沿既有受管服务角色与同对象 CatalogPlugin 约束，namespace 原序、大小写、重复、空分段/空 Seq 和 output 的完整属性/顺序/重复/任意宽度均保留。Session 仍为原 V2 继承运行附件，不入四字段 case key。

只有 output 是表达式参数，producedAttributes 为 outputSet，references 扣除自产属性；row-based、UnknownPartitioning(0)、空排序/metrics/孩子要求沿源默认。四字段分别参加相等/hash，catalog 按既有服务身份，原 namespace/pattern 与属性结构按值/顺序比较。clone 重建自身类型和冷 V2 状态，保留实际 Session 与四字段；typed mapExpressions 只改输出描述，不改目标/namespace/pattern 或强制运行四列 schema。native 字符串/graph null/诊断和 hash 的既有表示边界不因本节点扩大为任意 JVM equals、反射或逐字兼容。

[实现](../../modules/query/execution/src/datasources/v2/show_tables_extended_exec.cpp)保留 protected run 与 private getTableDetails(catalogName: String, identifier: Identifier, table: Table): String。三个参数各自完整保留，Identifier 仅为既有 connector 类型的临时 shared_ptr 引用，Table 为受管借用；没有新增持久 Table/Identifier/详情 map 字段或通用 native qualification。两个函数体都明确抛 definition-only 错误，在列表、过滤、loadTable、属性/schema/分区查询、Session listTempViews、redaction、文本或结果构造之前拒绝。V2 实际 Session 作用域/失败不缓存保持[公共 owner](#v2-command-composition)合同。

待实现的源次序：先 listTables(namespace)，以必填 pattern 过滤返回的短名，只为匹配项 loadTable/getTableDetails；持久项输出返回 Identifier 的 quoted namespace、短名、false、详情加换行。之后取 SessionCatalog.listTempViews，只有 namespace 恰有一段时将该段作为 db，否则传空字符串；此阶段不以目标是否 session catalog 为门禁，不能复用普通 ShowTables.isTempView 分支代替。临时项用其 CatalogTable 的 database（缺省空）、table、true、simpleString 加换行，追加在持久项之后，无新增统一排序/去重。

getTableDetails 的源顺序为 Catalog/Namespace/Table、按 external **键存在性**选择 Type、非 external 保留属性、脱敏且排除保留键并排序的普通属性、partition provider/quoted columns、schema.treeString。LinkedHashMap 插入顺序、属性的源拼接层次、空值标签规则及最终换行文本均未实现，不擅自整理成另一种展示格式。SupportsPartitionManagement 查询、SessionCatalog.listTempViews 及完整格式化接口也没有因私有签名存在而宣称接通。既有 describe/CLI 结果不是本 PP 的信息文本或临时视图列表。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补准确双角色/唯一根/独立类型、pattern getter 的 String 类型、四字段独立键/clone/hash、原 namespace/空与星号区别、typed 输出改写保留 BOOLEAN、Session 非 key、默认属性和空/重复输出。root/nested/空 pattern 的多次精确 mock 与目录计数核对无 name/list/load，未消费 metadata stub 空列表证明结果。私有详情签名按固定源静态核查，不为测试开放访问后门。C++ 未编译/未运行；模板、GC、provider/详情/临时视图、SQL/策略/COMMAND 与 BoundCatalogManager 接线均未认证。同文件 ShowTablePartitionExec 及 ResolvedPartitionSpec/分区管理域仍在独立剩余范围，四个自定义 PP 和其他待决未改变。

<a id="batch-write-prerequisite"></a>
## V2 写 PP 的 BatchWrite 前置抽象（定义完成，执行未接）

[BatchWrite 与提交消息数组 owner](catalyst-catalog.md#batch-write-definition)补齐五方法接口、两个真实默认方法和运行期数组引用适配，供后续 WriteToDataSourceV2Exec/V2TableWriteExec 使用；这是必要抽象，不计作新增 PP；后续 [V2TableWriteExec 抽象定义](#v2-table-write-definition)已单独补齐、执行仍 mock，WriteToDataSourceV2Exec 尚未翻译。[DataWriterFactory 接口](catalyst-catalog.md#data-writer-factory-definition)已补，DataWriter、实际 writingTask/writeWithV2、提交协调及回调/异常驱动等仍需逐项处理；接口/默认 task 与 mock 见 [V2TableWriteExec 定义](#v2-table-write-definition)；进度描述见 [StreamWriterCommitProgress](#stream-writer-commit-progress-definition)。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala 中 V2TableWriteExec.writeWithV2 先将零分区输入转换成一个实际空分区，创建 factory，再读 useCommitCoordinator；任务结果回调先写 messages(index)，再加总行数，最后调用 onDataWriterCommit。commit 成功后才记录 commitProgress；任何写入/callback/commit 异常进入同一 messages 数组的 abort，abort 异常作为 suppressed 附到原异常并包装失败。这里仅核读该完整调用链，不声称已经移植或验证；本轮抽象不创建第二提交权威，也不增加 Task/Worker wire 或本地计算实现。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)的接口/默认分派、数组身份/槽位/浅复制和 provider 异常传播断言未编译/运行。上游 DataSourceV2Suite 的 onDataWriterCommit 分区计数用例仅核读，未运行。四处自定义 PP 和分区元信息值域等剩余范围不随该抽象完成而关闭。

<a id="stream-writer-commit-progress-definition"></a>
## StreamWriterCommitProgress：V2 写提交后的进度描述（定义完成）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala 末尾原定义为 `private[sql] case class StreamWriterCommitProgress(numOutputRows: Long)`。它同时是该文件 batch V2TableWriteExec 的必要附件，名称带 Stream 不代表本轮开放 streaming。源 V2TableWriteExec.commitProgress 初始 None，writeWithV2 仅在 batchWrite.commit(messages) 成功返回后赋 Some(该次已累计行数)；若此前已有进度，后续失败不会由这段源代码自动清空旧值。该字段已在 [V2TableWriteExec 定义](#v2-table-write-definition)补齐，调用方的真实 commit 驱动仍未翻译，不把描述构造或手工赋值当作 commit 成功证据。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/stream_writer_commit_progress.hpp)沿现有受管描述类型使用唯一 PlanningHeapObject 根、一个 int64_t 字段和 Trace。没有 SparkPlan 继承、指标对象、Session 或新增提交权威，不计为新增 PP。字段保留完整 Long 域，包含负数、零、超过 Int 范围与两端值；源 case class 不加合法性校验，不能把它窄化为 size_t 或强制非负。保留单字段结构相等/hash、copy 默认原值及显式零替换；native hash 数值、Scala Product/反射/显示和 JVM ABI 不承诺一致。C++ namespace/header 提供 sql 内部描述入口，不模拟 Scala private[sql] 的包编译器访问检查，不扩大对外 SQL 或 wire 合同。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补完整 Long 域、准确非 PP 根、独立身份与结构相等/hash、默认 copy 和显式替换不改原字段的定义断言。独立依据为上述 case class 全文；核读同文件 writeWithV2 与 DataSourceV2Suite 的 onDataWriterCommit 分区计数测试，后者不是该辅助 case class 值域的直接测试，未声称全量上游测试已检查或运行。C++ 未编译/运行。BatchWrite/DataWriterFactory 的接口定义之外，实际 factory/writer、WriteToDataSourceV2Exec 和真实 commit 后进度驱动仍未完成；V2TableWriteExec 抽象见[独立定义](#v2-table-write-definition)；WritingSparkTask 接口/单例见[独立定义](#writing-spark-task-definition)，执行仍 mock，四处自定义 PP 不变。

<a id="join-codegen-support-definition"></a>
## JoinCodegenSupport：Join 的 codegen 抽象（定义完成，函数体 mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 JoinCodegenSupport.scala 全文为 `trait JoinCodegenSupport extends CodegenSupport with BaseJoinExec`。实读 BaseJoinExec.scala 全文及本地 BaseJoinExec、CodegenSupport、InputRDDCodegen/BlockingOperatorWithCodegen 组合、HashJoin/ShuffledJoin 当前继承。取证核读固定 InnerJoinSuite.testInnerJoin 的三类 Join 工厂和 WholeStage 开/关变体；它们是 consumer 场景，不是本辅助方法类型的直接单测，上游测试未运行。

[JoinCodegenSupport](../../modules/query/execution/include/lemo/execution/joins/join_codegen_support.hpp)真实继承现有 CodegenSupport 角色；构造封闭，仅 JoinCodegenSupportNode<Base> 可组合，Base 必须已经属于 BaseJoinExec 且唯一可转成 SparkPlan，不允许重复 CodegenSupport。辅助模板由真实 join 根和一条 codegen 角色链组成，不是新增 PP。Trace 合并同一 Base 根和 CodegenSupport.parent；继承的默认 support_codegen、parent 冷态、输入/产生方法抽象及所有 CodegenSupport 合同沿[公共定义](#codegen-support-definition)，没有再存 children、Session、条件或 parent 副本。C++ 角色本身不隐式继承 BaseJoinExec；同一实际节点的 BaseJoinExec 超类型通过封闭 helper 约束保留，不能称为 Scala/JVM 继承/反射或 ABI 一致。

原两个 protected 非 final 方法完整保留：get_join_condition(ctx, streamVars, streamPlan, buildPlan, buildRow = None) 返回 `(String, String, Seq[ExprCode])`；gen_one_side_join_vars(ctx, row, plan, setDefaultValue) 返回 `Seq[ExprCode]`，最后 Boolean 无默认值。Context/可变 ExprCode 的 transient 名义引用及 nullable Seq 沿 CodegenSupport.ExprCodes；None、Some(空字符串) 和 Some(具体行变量) 的参数域保留，不提前合并或去除空值。两个函数体在任何 Context 修改、变量生成、表达式绑定、行或条件代码产生之前明确抛 definition-only，不返回空字符串/空序列冒充源代码生成。

待实现的源顺序：getJoinCondition 先选择 buildRow/新名字，再以 setDefaultValue=false 生成 buildVars；streamVars 每项 ExprCode.copy 后才评估，避免污染调用者外层作用域；仅 condition 已定义时评估引用变量、设置拼接 currentVars、绑定表达式并生成 NULL/false 跳过条件。genOneSideJoinVars 先清 currentVars 并设 INPUT_ROW，再按 plan.output 顺序生成 BoundReference；setDefaultValue=true 时生成可空行的变量初值及保护分支。这里核读并记录语义，未实现/验证 Context、ExprCode.copy、JVM 文本或执行，不把静态签名完成说成算法移植。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)增加准确角色/唯一根/不可直接构造与复制、两个 helper 完整返回/参数类型及 buildRow 可省略/显式 Option 的定义断言。未构造假 Context、ExprCode 或行实例，不以 null reference 调用 mock。C++ 未编译/运行；模板实例化、GC/parent 及实际 codegen 行为尚未认证。HashJoin、ShuffledJoin、SortMergeJoin/BroadcastNestedLoopJoin 等现有类型未批量改继承或执行，相关角色组合/具体 doProduce 等仍为后续工作，四个自定义 PP 不变。

<a id="generate-predicate-helper-definition"></a>
## GeneratePredicateHelper：Filter/聚合 codegen 的谓词辅助（定义完成，函数体 mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` basicPhysicalOperators.scala 中 GeneratePredicateHelper 全文：`extends PredicateHelper`，另有 `self: CodegenSupport =>`，不是再次继承 CodegenSupport/SparkPlan。它被源 FilterExec 与 AggregateCodegenSupport 使用，是必要辅助抽象，不计为新增 PP。已核读 AggregateCodegenSupport 全文和 native PredicateHelper/AliasHelper、CodegenSupport 组合；固定 WholeStageCodegenSuite 的 range/filter、HashAggregate 纳入及 SPARK-19512 结构体比较用例仅作 consumer 取证，未运行，也不是两个方法签名的直接单测。

[定义](../../modules/query/execution/include/lemo/execution/generate_predicate_helper.hpp)保留真实 PredicateHelper 继承链与两个 protected 非 final generate_predicate_code 重载：`(ctx, condition, inputAttrs, inputExprCode): String`、`(ctx, inputAttrs, inputExprCode, outputAttrs, notNullPreds, otherPreds, nonNullAttrExprIds): String`，均无默认参数。Expression/Attribute/ExprId 序列保持类型、顺序和重复域，不改为集合；Context 与 nullable Seq[可变 ExprCode] 的 transient 名义引用沿 CodegenSupport，未创建额外行/值表示或 NativeQualification。

native 以构造封闭的无状态角色和 GeneratePredicateHelperNode<Base> 实现 self-type 约束：Base 必须已有唯一 SparkPlan/CodegenSupport 角色，不含另一 PredicateHelper 链；helper 只增加该无状态角色，不创建第二 parent Member、GC 根或代码生成对象。它不把 source 自类型错误翻译为继承一个新的 CodegenSupport。角色单独不可构造/复制，析构保护在组合宿主内；没有字段或新的 Trace。C++ 的封闭组合约束与 Scala 编译器 self type/反射、ABI 不宣称完全相同。

两个函数体均在拆分谓词、查询 ExprId/属性、改写 nullability、绑定/规范化表达式、修改 Context 或产生代码之前明确抛 definition-only。源第一个重载按 null-intolerant IsNotNull 且 references 属于输入进行分组、收集 distinct ExprId、生成输出 nullability 后调第二重载；第二重载在每个普通谓词前按需要生成非空检查，避免重复，最后补剩余 IsNotNull，再按 nullable 生成 NULL/false 的 continue 条件。该顺序/短路及 evaluateRequiredVariables/ExpressionCanonicalizer 仅核读，未实现或验证，不能用空代码或普通布尔过滤代替源生成合同。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)补真实 PredicateHelper 继承与 CodegenSupport 非继承、自类型宿主唯一根、不可独立构造/复制和两个完整重载类型的定义断言。未制造 Context/ExprCode/行实例或以 null 引用调用 mock。C++ 未编译/运行；FilterExec 的 source CodegenSupport/GeneratePredicateHelper 组合现已接入[本节点合同](#project-filter-native-contract)；AggregateCodegenSupport 的 modes/bufVars/完整方法及实际代码生成仍未迁移，原生 Filter 执行能力独立计账，四处自定义 PP 不变。

<a id="data-source-scan-definition"></a>
## DataSourceScanExec：V1 扫描公共抽象（定义完成，展示函数体 mock）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` DataSourceScanExec.scala 的 trait/companion 全文、SparkPlan.scala Session/conf/makeCopy 与 identifiers.scala CatalystIdentifier/TableIdentifier 已核读。固定 DataSourceScanExecRedactionSuite.scala 的 treeString redaction、SQLConf redaction、metadata 与有限路径展示测试仅取证，未执行；本轮展示函数仍 mock，不能拿这些测试名当已通过证据。

[公共定义](../../modules/query/execution/include/lemo/execution/data_source_scan_exec.hpp)真实组合 LeafExecNode 与既有 StreamSourceAwareSparkPlan，唯一 SparkPlan/规划 GC 根。relation(): BaseRelation、table_identifier(): Option[TableIdentifier]、input_rdds(): Seq[RDD[InternalRow]]、protected metadata(): Map[String,String] 保持抽象；不是 FileSourceScanExec 的别名。input_rdds 是原生 PlanningRDD 视图序列，不引入行表示。protected node_name_prefix 默认空字符串，max_metadata_value_length 为构造期 Int 快照，companion num_output_rows_key 为 numOutputRows。名称快照仅为 `Scan ` + 实际 relation.to_string + 一个空格 + 可选表标识 unquotedString，None 保留末尾空格；prefix 不写进 nodeName，供后续 simpleString 使用。

[实现](../../modules/query/execution/src/data_source_scan_exec.cpp)在 prepare 阶段先捕获实际 active Session，再按源顺序取 relation 文本/标识和 SQLConf.maxMetadataStringLength；有 Session 使用该 Session.sql_conf，无 Session 使用现有 SQLConf.get。名称/长度建好后才进入不抛异常的受管构造，避免 C++ 基类构造时调用尚未初始化的派生 getter。派生 prepare 必须传自己实际源字段的 relation/identifier，不复制一份关系状态。这里保存 Session 仅为该抽象的环境及既有 public makeCopy 上下文 hook，不是新增 case 字段，不宣称全 SparkPlan 根 Session/conf 已迁齐；clone 按源绕过 public makeCopy hook，在当前 Session 下重建 eager 值。字段 Trace 不持有 Task 资源或增加第二 Session 栈。

simple_string、verbose_string_with_operator_id 和 protected redact 的函数体在读取 metadata/output、排序/截断/引用、regex 或拼接展示结果前明确抛 definition-only，不能返回原文本/空文本伪装脱敏。已核读源 simpleString 对 metadata 排序、先逐值 redact/abbreviate 再整体 redact，以及 verbose 过滤空值/[]/DataFilters/Format 的规则，尚未实现/验证。源 simpleString 的 Int 和无参 verboseStringWithOperatorId 沿现有 native TreeNode 的 size_t/default max_fields=25 展示接口适配，不声称 JVM 方法 ABI 一致。既有 StreamSourceAware 的 nullable borrowed stream 与名义 graph 非 null 依赖合同沿其 owner；null relation 在 native prepare 拒绝，不伪造字符串 relation。

名称快照必需的 [TableIdentifier.unquoted_string](../../modules/query/catalyst/include/lemo/catalyst/table_identifier.hpp)同步修正：按固定 CatalystIdentifier 源的 catalog/database 定义性分支拼接，保留 Some(空字符串) 段之间的点号；没有更改 TableIdentifier 字段、catalog 必须有 database 的约束、解析或 quotedString。旧循环以当前结果是否为空决定分隔符，会把空 catalog/database 吞掉，这不符合源字段域。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)补准确两父角色/唯一根/抽象签名，None/Some(空) 表标识及空段保留，prefix 与 nodeName 独立、关系名称/配置一次捕获，实际 A/B Session 下 public makeCopy 与 clone 的不同上下文和调用者恢复，展示 mock 不查 schema/metadata/relation Session。fixture 的输入/执行明确拒绝，不构造假 RDD 或数据行；无 Session fallback 使用真实现有 SQLConf。C++ 未编译/运行；模板、GC/Session 生命周期、实际 redaction/metadata 展示、扫描数据与 FileSourceScanExec/RowDataSourceScanExec 消费者继承尚未认证/接入，四处自定义 PP 不变。

<a id="code-byte-array-definition"></a>
## R/Arrow PP 所需的 Array[Byte] 字段域（已补，消费者未接）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` objects.scala 的 MapPartitionsInRWithArrowExec、FlatMapGroupsInRExec、FlatMapGroupsInRWithArrowExec 字段都明确为 func/packageNames: Array[Byte]，不是 Seq[Byte]、String 或按内容比较的值 vector。这里仅补必要数组域，不计为新增 PP，也不宣称以上 R 节点已经完成。

[ByteArray](../../modules/query/catalyst/include/lemo/catalyst/catalog/byte_array.hpp)复用既有受管 MetadataArray<int8_t>，共享模板只新增 exact int8_t 的无图标量 store 分支，不放开任意 native 对象资格。新建长度为 signed Int，零长度仍有独立对象身份，负长度/越界拒绝；字节为 signed 8-bit，初值零。固定长度、别名共享可变槽、clone 新数组/独立字节槽和对象身份遵循 [JLS 10.2/10.4/10.7](https://docs.oracle.com/javase/specs/jls/se17/html/jls-10.html)，signed byte 与零初值依 [JLS 4.2.1/4.12.5](https://docs.oracle.com/javase/specs/jls/se17/html/jls-4.html)。JLS10.7-1 的 clone 后修改不影响原槽示例已核读；未运行 JVM/Scala/R 上游测试。

字段使用 ByteArray::Ptr 的受管引用；null 数组与新空数组分别表示，字段相等/hash 使用已有 PlanningBorrow/CurrentAccess 的对象身份，不能调用用于其他 TableChange 合同的按内容 array_equal/array_hash。Native Values initializer 仅用于新建数组时拷入数值，不暴露 resize 或共享 vector 存储；后续 PP 接口必须持同一数组引用，不在构造/复制时静默重建数组。clone 保留元素值但不保留数组对象身份，修改内容不改变该数组身份/hash。native length_error/out_of_range、hash 数值和显式 owner/frame 是既有语言/生命周期适配，不声称 JVM 异常类、反射、Serializable 或 Scala Array 集合库全部已实现。

这些字节仅为 opaque 函数/包元信息，容许 0、负值及所有 Byte 位值，不解析或执行代码，不将其用于 SQL ARRAY、InternalRow、通用 SQL 值或传输 codec，也不新增 NativeQualification、任务资源或协议。原 MetadataArray 的字符串/受管描述对象路径保持不变。

[command_exec_test.cpp](../../modules/query/execution/tests/command_exec_test.cpp)新增准确类型、null/空与新对象、零初始化、signed 边界、别名更新/身份 hash 不变、clone/相同内容异身份、initializer 独立拷入、负长度及两端索引的定义断言，预期来自上述独立规格与源字段。C++ 未编译/运行，GC/运行行为尚未认证。Array[Broadcast[Object]]、R/Arrow 具体 PP、PythonFunction/AnyRef 等引用域及 runner/真正代码/包内容处理仍未完成；四处自定义 PP 和其他待决不变。

<a id="code-and-comment-definition"></a>
## CodeAndComment：WholeStage codegen 的代码元信息（定义完成，运行未接）

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` CodeGenerator.scala:1376–1384 全文是非 final 普通 class（不是 case class），两个 val 为 body: String、comment: collection.Map[String,String]；extends Serializable，equals 仅判断目标属于 CodeAndComment 且 body 相等，hashCode 仅为 body.hashCode。核读 WholeStageCodegenExec.doCodeGen/tryBroadcastCleanedSource 的使用、CodeFormatterSuite.testCase/overlapping-comments 示例；未运行上游测试，未将格式化测试当作 equality/null 的直接覆盖。CodeGenerationSuite 仅核看上下文，未声称全套核查。

[定义](../../modules/query/catalyst/include/lemo/catalyst/expressions/codegen/code_and_comment.hpp)是普通 native 代码描述对象，不继承 SparkPlan/PlanningHeapObject，不计作 PP。两个字段无构造默认值；body 为 nullable UTF-16 code-unit 字符串，包含 NUL、补充平面代理对或孤立代理，不先按 UTF-8/代码点规范化。comment 保留传入 map 的 shared 引用，getter 返回同一 map 的 readonly 视图；原 mutable map 的更改仍可观察，null map 与新空 map 不合并，nullable String 键/值不丢弃。没有复制成不可变快照，也不能因字段是 val 就假设原 collection.Map 必然不可变。native 支持给定 std::map 视图，不声称整套 Scala collection 类型及迭代实现已经迁移。

默认 equals/hash 完全忽略 comment，非 CodeAndComment 类型的 typed 观察返回 false；派生代码对象及多态接口视图通过 C++ 类型/RTTI 识别，实际 body getter 保留可覆写性。这个观察入口不是通用 Any/AnyRef 承载：不能把 std::any/void* 封装当作已解包的 JVM 对象，调用方须提供实际 typed/polymorphic 视图；MapElements 的任意对象运行域仍未解决。没有为未知 CodeAndComment/map 子类注册 NativeQualification 或开放计划字段持久化。

hash_code 保留 signed Int32，按 [Java 17 String.hashCode 公式及 UTF-16 字符合同](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/String.html#hashCode())计算 32-bit wrap；另核读 OpenJDK `jdk-17+35` StringUTF16.hashCode:414–420，公式按公开 API 实现，不移入 JDK 的内部缓存/布局。构造允许 null body，equals 对两个 null body 可为真；hash null body 显式抛 native logic_error 对应源空接收者失败，不伪造零 hash。JVM Serializable、类加载、字节码编译、反射/任意 AnyRef/JVM ABI、代码格式化/清理及 source broadcast 均未提供。

[spark_plan_test.cpp](../../modules/query/execution/tests/spark_plan_test.cpp)新增 body-only equality/hash、不同/null comment、live map 别名/nullable 元素、非代码/派生/多态观察、null/空 body、虚 body 属性及固定 Java hash 字面期望（ASCII、碰撞、负溢出、代理对/孤立代理/NUL）的定义断言，未从 native actual 值反推 expected。C++ 未编译/运行；类型/模板及运行行为仍未认证。InputAdapter 与 WholeStageCodegenExec 的展示/定义见各自 owner；Aggregate 的 ExprCode 状态以及真实代码生成/执行仍在剩余范围，四处自定义 PP 未替换。

<a id="base-subquery-rendering"></a>
## BaseSubqueryExec 的树展示补齐（实现完成，未编译/运行）

固定依据是 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala:774–813 BaseSubqueryExec 全文。实读 ExplainSuite 中 formatted 的动态分区裁剪子查询与 scalar 子查询独立列出 hosting operator/expression 的用例；这些上游用例仅作源码依据，未执行，不表示本项目 EXPLAIN FORMATTED 完整接线。

[BaseSubqueryExec](../../modules/query/execution/include/lemo/execution/spark_plan.hpp)保留原抽象 name/child 和 output/partitioning/ordering 委托，补 public 非 final generate_tree_string 完整签名。printNodeId=true 时直接返回，不访问分支列表、输出缩进、调用 append 或遍历子树；false 时调用祖先 renderer，传递原 depth、同一 lastChildren/append、verbose、signed maxFields 和 indent，强制 prefix 为空且 addSuffix=false。显式保留祖先简写重载；使用[既有 TreeNode 展示合同](catalyst-trees.md#tree-rendering-contract-decision)，不新增公共接口或状态。

此行为由实际 BaseSubqueryExec 虚分派覆盖普通 SubqueryExec、SubqueryBroadcastExec 与 ReusedSubqueryExec 等子类。只控制展示，普通 child、Reused 的 leaf 边界、JSON、结构相等、收集缓存、backend 和执行错误均不改变。[定义断言](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)覆盖三种实际节点的 formatted 隐藏、普通展示及父树 sibling 保留、空列表下的提前返回、非零 depth/indent、装饰清除、异常透传和原 arity/JSON。新增 C++ 断言未编译/运行；脚本文档/模块核对与独立静态审查分开报告。

这只是共享定义缺口的独立补齐，不宣称子查询族已完整 1:1。CollectedSubqueryExec 仍承担提交/完成结果缓存，并被 backend、native read continuation 和测试消费者依赖；移除需要另行核对标准 BaseSubqueryExec with UnaryExecNode/LeafExecNode 的组合以及既有非阻塞执行边界，不能按名称替换。本展示增量未移除四处自定义 PP，SubqueryExec 的 metrics/future 等仍未补齐；take/tail 的后续独立修订见[有界 action 拒绝合同](#subquery-bounded-actions)。

<a id="subquery-bounded-actions"></a>
## SubqueryExec 的有界 action 拒绝合同（实现完成，未编译/运行）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala:818–897 SubqueryExec 及 companion 全文，特别是 executeTake/executeTail 的两个无条件 internalError 覆盖；另对照 SparkPlan.executeTake/executeTail 的通用 action 实现。ExplainSuite 的 scalar 子查询 formatted 案例只作相关消费链取证，未发现或运行直接覆盖上述两个拒绝入口的上游用例，不用 explain 用例声称已验错误路径。

[SubqueryExec](../../modules/query/execution/include/lemo/execution/subquery_exec.hpp)补 public、非 final execute_take(Int) 与 execute_tail(Int) 覆盖，[实现](../../modules/query/execution/src/subquery_exec.cpp)无条件抛原方法专属 internalError 文本，使用现有 CatalystInternalError/Origin 映射源错误类别。包括 count=0、负数和 Int 边界均先拒绝，不走 SparkPlan 的 backend、canonical-plan guard、prepare/execute 或任何结果缓存；规范化节点也保持该方法专属错误。未把此覆盖放到 CollectedSubqueryExec/BaseSubqueryExec，SubqueryBroadcastExec 等其他源类型没有这两个专属覆盖，不扩大其拒绝合同。

[定义断言](../../modules/query/execution/tests/reuse_exchange_and_subquery_test.cpp)通过实际普通节点、真实 canonicalized 节点及 clone 的 SparkPlan 虚入口，核对零/正/负/Int 边界及方法专属错误类别/文本；未绑定 backend 的新副本同样先拒绝，已绑定 backend 的提交/收集计数保持零，具体 public 入口也拒绝。期望来自固定源的无条件覆盖而非当前 native 基类行为。新增 C++ 断言未编译/运行；文档/模块脚本检查与固定快照独立静态审查单列，不证明真实收集运行或本算子定义已完整迁移。

其余 BaseSubquery 组合、SubqueryExec 的构造参数域、JSON/stringArgs、metrics/future、Session 与非阻塞 native 收集适配继续保留未完成身份；本项未删四处自定义 PP。公共组合适配仍待讨论，未纳入本实现/发布。

<a id="data-writing-spark-task-result-definition"></a>
## DataWritingSparkTaskResult（必要结果定义完成，未编译/运行）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala:706–708 双字段 private[v2] case class，以及同文件 writeWithV2 的 result callback（取消息、累计行数、onDataWriterCommit）和 WritingSparkTask.run 的成功返回位置。实读 DataSourceV2Suite:480–498 分区 callback 计数用例；这是消费链取证，未发现或运行直接测试这个 case class 相等/复制的上游用例。case-class 生成合同另依据 Scala 2.13.16 SyntheticMethods.scala 的 canEqualMethod/equalsCore/equalsCaseClassMethod/specializedHashcode；实读同版 BCodeBodyBuilder.genEqEqPrimitive 和 JavaPlatform.isMaybeBoxed，WriterCommitMessage 静态类型走 null-safe Object.equals 而非 boxed-number comparator；copy 默认参数依据 [Scala 2.13 case-class 规范](https://scala-lang.org/files/archive/spec/2.13/05-classes-and-objects.html#case-classes)。消息默认 observer 依据 [Java 17 Object equals/hashCode](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Object.html#equals(java.lang.Object)) 及固定 WriterCommitMessage.java 全文。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/data_writing_spark_task_result.hpp)保留两个必填字段：numRows 为完整 signed Long/int64_t，writerCommitMessage 为现有 runtime WriterCommitMessage 的 nullable 引用。无非负行数、非 null 消息或提交资格检查，不添加默认构造参数、分区/Attempt/commit 状态。它是普通 runtime 结果元信息，不继承 SparkPlan/PlanningHeapObject，不注册 NativeQualification，不持有受管计划图，不计作新增 PP；作用域用现有 C++ 内部 namespace/header，未实现 Scala 包编译器访问控制。

保留源非 final 类、虚只读字段观察、typed equals/canEqual/hash 和浅 copy。equals 先处理自身身份及 null，再比较 primitive 行数、nullable 消息，最后调用对方 canEqual；message 左侧为 null 时只检查右侧是否 null，左侧非 null 时调用其 provider equals（即使消息是同一引用或右侧为 null）；不能自行按消息身份短路或跳过 provider 失败。hash 按原顺序读取两个字段，null 消息贡献零、非 null 使用 provider hash；没有缓存 provider 的可变观察或吞异常。copy 默认保留原字段，明确 null message 替换区别于省略参数，新外层结果浅共享消息。native hash 采用既有 size_t/field-combine 惯例，不承诺 Scala 数字 hash、Product/反射/toString、任意 Any/JVM ABI、Serializable 或传输格式；只提供该双字段结果所需的 typed 对象观察，不创建通用 Java Object 层。

[消息观察适配](catalyst-catalog.md#writer-commit-message-observation)把源实现类继承自 Object 的可覆写 equals/hashCode 合同显式提供给现有 native marker，默认身份语义；没有为任意 provider 推断字段相等，也不声明已有各 provider 的 Scala case-class 值合同已逐一迁移。现有 BatchWrite 数组继续按数组身份相等/hash，未改成逐消息比较。写入、消息选择、callback、commit/abort/重试/恢复及传输仍由原 owner 负责，本类不驱动任何执行。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖完整 Long 域、必填字段/非 PP/非 final 身份、null、两个独立 key、provider 值相等和默认身份相等、hash 等价关系、浅 copy/显式清空、可变 provider 观察、canEqual、结果自身/primitive 的短路优先次序、同一消息/右侧 null 仍分派 provider、provider 异常透传和最后引用释放。期望取自上述固定 case-class/Java 合同，未从运行 actual 反推；C++ 均未编译/运行。DataWriter 完整接口仍受 CustomTaskMetric runtime 角色待决影响，WritingSparkTask 的[接口与单例](#writing-spark-task-definition)已独立补齐、执行仍 mock，V2 写 PP 未完成；此辅助结果不改变整体 PP 数量，也未替换四处自定义节点。

<a id="writing-spark-task-definition"></a>
## WritingSparkTask 与 DataWritingSparkTask（接口定义完成，执行 mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala:461–556 WritingSparkTask 全文及 :584–589 DataWritingSparkTask object。实读同文件 V2TableWriteExec.writingTask 的默认单例、writeWithV2 的 run 调用和结果处理、泛型特化 DataAndMetadataWritingSparkTask/DeltaWritingSparkTask 的声明与覆盖签名，并对照 DataWriter.java 的 writeAll(java.util.Iterator) 接口。DataSourceV2Suite 的 onDataWriterCommit 分区计数仅为消费链取证，未发现或运行直接验证此 trait 定义/单例的上游用例。

[WritingSparkTask](../../modules/query/execution/include/lemo/execution/datasources/v2/writing_spark_task.hpp)保留 W <: DataWriter[InternalRow] 的编译期上界、protected 纯虚 write(W, javaIterator) 与 public 非 final、可覆写的 run(writerFactory, TaskContext, scalaIterator, useCommitCoordinator, customMetrics): DataWritingSparkTaskResult。顺序和五个无默认值的输入保留；native const 视图不改变实际 factory/iterator/writer/metric 对象的可变性。源码 trait 没有实例字段，本定义也不新增资源或提交状态。run 的 Scala iterator 复用现有真实 `lemo::Iterator<InternalRow>` 共享对象接口；protected write 的 java.util.Iterator 使用单独名义域，未把两种接口混为一个类型。

`AnyWritingSparkTask` 是闭合的 native WritingSparkTask[_] 通配观察视图，不是额外 Spark PP 或新执行阶段：只能由符合 W 上界的模板构造，虚 run 签名不丢失，视图就是同一个运行时对象，不分配第二对象、不含执行状态；不是任意 Task provider 的新准入入口。模板、视图和单例均为普通 runtime 对象，不继承 PlanningHeapObject、不注册 NativeQualification。public run 直接抛 definition-only，在 factory/context/iterator/metric 读取、writer 创建、write、commit/abort/close 之前拒绝；两种 coordinator 值都不返回伪成功。

[DataWritingSparkTask](../../modules/query/execution/include/lemo/execution/datasources/v2/data_writing_spark_task.hpp)保留 source object 的单一 stateless 实例和精确 WritingSparkTask[DataWriter[InternalRow]] 特化；构造封闭，不能复制产生第二个实例。它没有 PP、Session 或 accumulator 状态。protected write 签名完整保留，执行体明确 mock；没有用空 write/空 writer 表示源 writer.writeAll 已完成。默认实例已由 [V2TableWriteExec 定义](#v2-table-write-definition)的 writing_task getter 接入；其 writeWithV2 仍 mock，不能称为实际 planner/Task 支持。

[DataWriter runtime 前置域](catalyst-catalog.md#data-writer-factory-definition)集中到 [专属 fwd 头](../../modules/query/catalyst/include/lemo/catalyst/connector/write/data_writer_runtime_fwd.hpp)，factory 的 createWriter 类型不变；InternalRow、DataWriter 和 JavaIterator 仍只有名义声明，不实例化行、不产生通用值/serde 层，也不取得 Task 指针/规划图的跨域持有资格。完整 DataWriter.currentMetricsValues 的 CustomTaskMetric runtime 角色仍待决；本定义不绕过该决策。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖精确泛型特化、抽象/非 PP/单例身份、protected write、distinct iterator 类型、run 参数/返回类型、同一通配对象，以及真实 TaskContext、拒绝型 factory/input 和 native SQLMetric 的 mock 提前失败/无读取/无指标变化。C++ 未编译/运行。source 私有 IteratorWithMetrics 是 mock run 的执行体辅助类，本轮未移植，尤其未提供其 count/按批更新/next 次序、factory cast、OutputCommitCoordinator、异常时 abort/close/抑制异常、实际 writeAll 或日志/Serializable/运输实现；这些不能据接口或静态检查认定已支持。DataAndMetadata/Delta 特化也未新增，V2 写 PP 与四处自定义 PP 替换仍未完成。

<a id="v2-table-write-definition"></a>
## V2TableWriteExec（抽象定义完成，writeWithV2 mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala:384–459 全 trait；已实读对应 writeWithV2 正常/失败完整分支、WritingSparkTask 及其单例，BatchWrite/DataWriter 接口与 DataSourceV2Suite 的 onDataWriterCommit 分区计数案例。另核对固定 TreeNode.scala:1226–1250 的 UnaryLike child/children/mapChildren 合同。上游源码/用例仅用于取证，未运行；回调成功、提交成功或错误恢复不能据定义推断为本项目能力。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/v2_table_write_exec.hpp)沿[已批准单根组合](#v2-command-composition)直接使用 V2CommandExecNode<UnaryExecNode>，不替成 UnaryLike/SparkPlan 或叶命令。保留 public 抽象 query、非 final child→query 和 writingTask→[实际 DataWritingSparkTask 单例](#writing-spark-task-definition)；后一 getter 返回既有闭合通配视图，不是 null、另一个 Task 选择器或持久 native payload。output 默认空，producedAttributes 沿 V2 outputSet，partitioning/ordering 保留 SparkPlan 默认，未透传 query 的属性；Session、成功结果缓存及执行环境继续仅由既有 V2 角色持有，不新增第二份。

**沿用的树存储适配**：本项目 UnaryExecNode 在 prepare 阶段将实际唯一 query 字段作为 immutable child 存于 Member/Trace；具体节点的 query getter 必须观察这个字段，不另存一个 query。新抽象的 public virtual child 桥接 query；UnaryExecNode 视图、children/mapChildren/clone 仍沿既有准备字段和 NodeFactory 合同，未全局改变 UnaryLike 的非虚便捷 getter、提前准备/null 校验或 Source lazy children 的求值时机。这是既有[受管树构造合同](catalyst-trees.md)的 native 适配，不宣称任意脱离该构造约束的派生 getter 或 JVM 反射/ABI 都已等价。

commitProgress 是 public getter/setter 的受管 Option[StreamWriterCommitProgress]，初始 None；保留 Some(null) 与 None 的区别、有序赋值与原描述对象身份，不窄化 Long 内容或把 setter 当作真实提交证明。字段由 optional Member 保存并 Trace，调用遵守当前 owner/frame；不入 source case key，新具体节点重建按初始化重新为 None。source writeWithV2 只在 commit 成功后写入新 Some，失败不会主动清除旧进度；本轮 mock 在任何动作之前抛错，既不发布新进度也不清旧值。

protected customMetrics 的默认 protected 只读属性为 Map.empty；native 以可覆写只读 getter 观察具体节点准备好的 immutable metric map，默认空值不额外保存一份可变 map。public metrics 按源惰性读取该属性，通过既有 SQLMetricMapLease/封闭资格保存 canonical native 句柄；成功后复用，属性取得或资格校验失败不发布缓存。lease 只保存已有 SQLMetric，不创建 Context、不注册新指标或导入 Task 指针。native map 按值返回，保留 metric 引用/别名和值变化，未模拟 Scala immutable Map 的引用 eq 或 JVM 数字 hash。默认值、进度、metrics/Session/cache 均不变成额外 case 参数。

protected 非 final writeWithV2(BatchWrite) 的签名保留，方法在 query.execute、零分区补一个分区、factory、Task/runJob、结果数组、callback、commit/abort、累计行数及进度更新之前明确抛 definition-only 错误；不会返回伪空成功。上述整个执行/异常实现（包括 abort 失败的 suppressed/wrapper）均未迁移。继承的 public collect/take/tail/iterator/row action 只有在具体 run 成功后才能消费结果；此抽象仍要求具体 run、query 及其他树字段实现，不能独立实例化。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)用完整现有单根 V2/Unary fixture 覆盖实际继承/可见性、唯一 query、输出/属性默认、真实默认 task 单例、None/Some(null)/非 null 进度、clone 冷状态与结构 key、真实 metric 句柄/别名及 reset、mock 无 factory/commit/abort/进度变化和失败不缓存。另以只导出 V2 角色的根跨 frame/GC 保留 Session/query/progress/metrics，并核对最后根释放。C++ 全部未编译/运行；这些是源码断言，不是实际 GC/ABI、任务或写入认证，脚本文档/模块与独立静态审查分开报告。

V2ExistingTableWriteExec 已在[后续独立定义](#v2-existing-table-write-definition)补齐抽象及 run 控制流、指标发布仍 mock；WriteToDataSourceV2Exec 及其他具体写 PP 尚未翻译，完整 DataWriter/CustomTaskMetric runtime 角色决策仍待处理；本增量只补齐该抽象定义，不新增 Task/Worker 协议、提交状态权威、物理数据编码或真实生产接线，四处自定义 PP 不变。

<a id="v2-existing-table-write-definition"></a>
## V2ExistingTableWriteExec（抽象定义与 run 控制流完成，指标发布 mock）

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 WriteToDataSourceV2Exec.scala:351–379 全 trait；已核同文件父 V2TableWriteExec 和已有表写的 concrete trait 组合/字段，Write.java 的 supportedCustomMetrics/reportDriverMetrics 默认、SQLMetrics.scala:151–155 createV2CustomMetric，以及 DataSourceV2Suite 的 onDataWriterCommit 分区计数消费用例。上游源码/用例仅取证、未运行；不是 driver 指标、实际表写或提交恢复已经迁移的证明。

[定义](../../modules/query/execution/include/lemo/execution/datasources/v2/v2_existing_table_write_exec.hpp)直接继承 [V2TableWriteExec](#v2-table-write-definition)，保留 public 纯虚 refreshCache: Function0[Unit] 与 write: Write；回调复用既有受管 UnitFunction0，write 采用既有受管 connector Write，不换成 V1Write/BatchWrite 或裸 native callback。父 query/child、输出/属性、progress、writing task、V2 Session/result 角色与唯一根保持原合同，本抽象仍不可单独实例化。源本层 `override val customMetrics` 未带 protected，将父只读属性提升为 public；native 的 custom_metrics 覆写也保持公开，不沿用父层的 protected 可见性。

**eager customMetrics**：通过受保护、构造封闭的 PreparedExisting 在 GC 分配前读取实际 write.supportedCustomMetrics 一次，再按原序逐个读取 name、实际 Session 的 SparkContext、调用现有 createV2CustomMetric，按 name 后值覆盖形成 map；空序列不访问 Context。结果用现有封闭 SQLMetricMapLease 保存，之后 lazy metrics 不重新调 provider。helper 将 concrete write 字段存为唯一 Member；具体节点的 write getter 必须观察 protected prepared_write，不另存另一份 write，重建时重新做这次 eager 捕获。这沿用 NodeFactory 的 prepare/消费构造与[原父树准备适配](#v2-table-write-definition)，不是在构造器内调用尚未初始化的派生虚字段。prepare 失败不分配半成品节点，name/context/工厂错误原样传播。

现有 SQLMetrics.createV2CustomMetric 仍为明确 mock（JVM class-name/plugin 适配未提供），所以非空 supported metrics 当前在构造时失败；不能据空序列定义可用宣称非空指标已经支持，也不能为避免失败将 eager 初始化改为 lazy、静默丢指标或填假零。此定义不修改 CustomMetric/CustomTaskMetric 的公共角色，后者的 Task runtime 决策保持待决。

protected 非 final run 已保留源控制流：write.toBatch 和 writeWithV2 在 try 范围内；成功或异常都调用 postDriverMetrics 一次，只有这一阶段成功后才执行 refreshCache 并返回同一 writtenRows。写失败而 post 成功时重抛原异常；两者均失败则按 Scala finally 语义由 post 异常替代原异常，不添加 suppressed/wrapper，也不重复 post。refresh 自身失败不会再触发 post。native 空 receiver 用明确异常拒绝，不产生 C++ 空指针解引用；这不是 JVM 异常 ABI 等价声明。

protected 可覆写 postDriverMetrics 的签名保留，执行体在 reportDriverMetrics、metrics 名称查找/set、executionId 读取和 driver post 之前抛 definition-only；父 writeWithV2 仍整体 mock。本抽象默认 run 因而不能完成实际写入或指标发布；post mock 在 finally 内失败时会遮盖此前的 write/toBatch 错误，这是源 finally 合同的明确结果，不将其写成原写入错误已消失或提交成功。

[定义断言](../../modules/query/execution/tests/command_exec_test.cpp)覆盖真实继承/字段引用、customMetrics 的父 protected/本层 public 可见性及实际公开读取、空 metrics 的 eager 单次捕获且不读 Context、后续 lazy 读取不重采、clone 重采、name→Context→工厂的非空构造失败次序，以及正常/toBatch/write/post/refresh 分支的严格日志顺序与 finally 错误优先级。夹具仅为控制流覆盖覆写 helper，提供真实不可变的已完成零列空结果；没有运行 writer/Task/commit，也没有把 null/伪空结果当完成数据。默认实际 mock 路径另检查无 report/factory/commit/abort/refresh 成功。只导出 V2 角色的 frame/GC 断言检查 write/eager map、Session/query/callback 和既有结果 backing 的持有/最后释放。

上述 C++ 全部未编译/运行，不能当成 GC/ABI、成功数据写入、并发指标初始化、异常清理或真实 cache invalidation 的运行认证。脚本文档/模块与固定快照独立审查分开报告。WriteToDataSourceV2Exec、AppendData/Overwrite/Replace/Delta 等具体写 PP、实际 post、完整 DataWriter/CustomTaskMetric runtime 与四处自定义 PP 替换继续留在剩余范围，无新执行阶段/Task wire/提交或恢复权威。

<a id="sort-task-resource-decision"></a>
### 待决：SortExec 的 Task sorter 资源引用

**方案尚未批准、未实施，Sort 定义保持未完成。** 固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SortExec.scala:65–107/136–211 表明 rowSorter 是可空、可替换的包级运行对象，createSorter 返回并保存该对象；cleanupResources 先清非空 sorter，再调 super，空输入可在创建前清理，源不将字段重置为空。UnsafeExternalRowSorter.java:101–132/165–225 将实际资源绑定到 TaskContext 的 memory manager/block manager，并在主动释放后阻止迭代器继续产生行；已核对 SortSuite 的基本排序、NULL、排序后 limit、peak-memory 与类型用例；SPARK-21492 的释放后停止合同来自 UnsafeExternalRowSorter 源码，当前未运行这些测试。

当前 [RDD backend](../../modules/query/execution/include/lemo/execution/spark_plan_rdd_backend.hpp)只提供 SortExec→PlanningRDD 的整体 sort 入口，[native 实现](../../modules/query/spark_task/src/native_rdd.cpp)创建规划 RDD，没有返回 Task sorter 资源；规划层还没有对应引用域。直接给 PP 塞入任意 shared_ptr/裸 Task 指针、复制 JVM sorter、或新建 C++ buffer/memory/spill，都不能补足原合同并满足[单机职责](../design/README.md#single-engine-execution-boundary)。

建议的最小范围：保留 UnsafeExternalRowSorter 对应的名义类型与 SortExec 的 public createSorter、包级 rowSorter 读写、private nullable sorterVariable、cleanupResources 的调用顺序。为持久字段定义封闭且可审查的 Task 资源引用域：实际资源归 DuckDB Task 所有，PP 只持引用；不允许捕获规划 GC 根的任意 deleter/callback，不通过克隆复用原 Task 资源；工厂和运行计算可先明确 mock。引用的合法线程/Task、失效与释放资格必须随定义说明，非空 cleanup 先转发资源释放、失败时沿源不继续 super，空引用仍清 child，源不主动清空字段。真正 DuckDB sorter 获取、生成代码、内存/spill 指标接入及运行验证不随定义阶段自动开放。

这涉及新增跨规划/Task 的资源引用合同，需要按[架构变更规则](../design/README.md#architecture-change-policy)讨论。替代是保持 Sort 本节点待决，继续没有该依赖的其他 PP；不能用永远为空的字段、只清 child 或无条件空结果声称完成。待确认项是是否接受上述资源引用方向；批准后先固定引用的类型/所有权/失败合同，再写定义、聚焦断言及独立静态审查，仍遵守不编译。

<a id="base-subquery-composition-decision"></a>
## 待决：BaseSubqueryExec 的标准节点家族组合

**尚未批准、未实施。** 固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala:774–916、SubqueryBroadcastExec.scala 全文和 SubqueryAdaptiveBroadcastExec.scala 全文表明：前三种收集/placeholder 子查询分别组合 BaseSubqueryExec with UnaryExecNode，ReusedSubqueryExec 则组合 BaseSubqueryExec with LeafExecNode。当前 native BaseSubqueryExec 直接派生 SparkPlan，CollectedSubqueryExec 与 adaptive 使用 FixedArityLike，Reused 使用 LeafLike，未保留真实 ExecNode 身份。直接再继承现有 UnaryExecNode/LeafExecNode 会出现两份 SparkPlan/GC 根；把 Base 固定改成 unary 又会破坏 reused 的源 leaf 合同。

建议沿已批准的 V2 单根组合模式，先独立适配公共抽象：BaseSubqueryExec 表示为构造封闭的 cppgc mixin，由 BaseSubqueryExecNode<Base> 约束实际 Base 唯一派生 SparkPlan；提供显式 spark_plan() 同对象视图，不创建包装计划、不分配第二根。源 name/child、输出属性及展示默认方法继续由同一角色实现，最终计划通过桥接覆写供两个视图调用。实际 unary 与 reused 分别保留 UnaryExecNode/LeafExecNode 身份；collected 现有受管结果缓存、backend 调用和 owner 非阻塞拒绝保持原权威，不在公共适配时改 future/线程/提交/恢复语义。此次不把其他 PP/任意接口改为角色。

公共代价：BaseSubqueryExec 角色借用不再隐式转换为 SparkPlan/AnyTreeNode，调用方显式获取同一 spark_plan 视图。ExecSubqueryExpression 当前实例化 PlanExpression<BaseSubqueryExec>，其 plan_node/deterministic/tree_pattern_bits 依赖根类型，因此需要受约束的计划视图适配；不能把模板参数降成 SparkPlan 而丢失类型化 plan/withNewPlan 合同。Scalar/InSubquery、reuse/AQE cache/规则及测试按真实 typed 角色保存、Trace 和 cast，只有树操作取得根视图；不以字符串/裸指针/任意 native qualification 替换字段。泛型 PlanExpression 原有 LogicalPlan/SparkPlan 分支保持现有直接根访问，只给已闭合的 subquery 角色提供所需视图入口。

最小交付先只完成上述公共组合、现有消费者/夹具和真实角色/单根/跨frame-GC 源码断言；CollectedSubqueryExec 暂留为旧收集适配，不将其改名便宣称已消除偏差。随后逐个对齐普通/广播节点的 metrics、字段、复制、接口和明确 mock，再把其旧收集适配从 PP 继承链退出，并连同 native_read/backend 消费者成批修改。执行收集状态的进一步差异必须另有固定源依据及授权，不在此次组合审批中顺带引入。

替代是保留当前身份缺口、继续其他可独立翻译的合同；不能把两个根、假的 ExecNode marker 或泛型 arity 当作 1:1。此变更涉及公共继承合同和类型化 PlanExpression 计划视图，按[架构变更规则](../design/README.md#architecture-change-policy)先确认。仍不编译、不执行 C++ 测试；实施后只做文档/模块脚本与固定快照独立静态审查，分别报告未验的 ABI/模板/GC 运行行为。


<a id="aggregate-preparation-reuse-audit"></a>
### 第三包聚合、必要准备及复用对账（2026-12-07）

已静态阅读 AggUtils、native_preparations、ReuseExchangeAndSubquery 及 agg_utils_test、native_preparations_test、reuse_exchange_and_subquery_test 的相关断言，另核正式应用的可选关闭和CTE编译矩阵。未重新核对完整固定上游源码、未编译或运行、未核验当前制品报告。原有详细合同继续归本页对应章节。

| 范围 | 当前生产接线 | 已有断言及剩余边界 |
|---|---|---|
| 普通聚合阶段 | AggUtils.plan_aggregate_without_distinct 构造 Partial→Final；input buffer/result attribute与grouping attributes沿原身份交接。create_aggregate只在Partial/Complete保留FILTER，其余phase移除 | agg_utils_test检查两阶段、FILTER及真实Aggregation策略消费。native_aggregate_rdd_execution已有阶段/输入状态/Worker矩阵；不因阶段名称存在认证所有函数、类型或场景。 |
| 单DISTINCT | AggUtils构造Partial/PartialMerge/合并distinct/Final，原RewriteDistinctAggregates负责其前置形状 | 原夹具验证phase、buffer及拒绝不合格FILTER/参数；多DISTINCT/Expand沿B02和已有测试，不另建聚合算法。 |
| Complete及分组Final | 阶段声明与native Complete消费者按已有单分区/输入域资格；SMJ后Partial→Final若缺原生输出血缘证明，prepare_native_grouped_final_inputs补真实Hash Exchange并补必要Sort | 普通Inner SMJ现沿已有HashOutput/FinalAggregate证明保local Final；非Inner保原物化，见 [限定源码适配](rdd-core.md#inner-smj-local-final-implementation)。新增真实场景断言未编译未运行，不能宣称布局/结果已验收。 |
| 必要准备 | native六规则保EnsureRequirements；可选Project/Hash→Sort/冗余Sort/WGL/重分区消除关闭不移除必要分布排序。后置修订或reuse后重新ValidateRequirements | native_preparations_test已有可选全关仍保global Range及合法要求的断言；agg_utils/JoinSelection/EnsureRequirements相邻测试复用。未知/非法计划仍拒绝。 |
| 可选Exchange复用 | ReuseExchangeAndSubquery按canonical结构及开启配置选代表；native Join Hash复用另查deterministic、实际输入/schema/逻辑身份和限定类型 | 原reuse测试覆盖开关矩阵、碰撞全结构比较、嵌套子查询和调用域；正式应用有复用关闭编译矩阵，PG共享Shuffle场景已有。native profile未安装通用subquery reuse，不能用普通复用规则存在推成默认可用。 |
| 必需CTE共享 | native CTE ID按lexical定义选择实际producer，独立于可选结构Exchange开关；布局/定义身份仍核对 | materialized_cte_execution_contract含开启/关闭及unmaterialized独立occurrence检查；CTE共享与可选公共子计划复用各按原合同，不混算为同一开关。 |

**第三包当前结论。** 聚合阶段、必要准备和已有限定复用机制均有接线及断言，本轮未确认可直接修复的生产缺陷。SMJ computed两条新增网络场景是源码完成待验证；此状态不外推上述全部组合。该对账记录仅核对既有实现、默认配置和测试覆盖。

**下一工作包。** 按路线图进入第四包，先核RDD→EP真实父/来源/输出身份、窄融合与Shuffle边界的已有覆盖；把尚缺的具体输入域留原任务，优先复用已定位的三表CBO和本次SMJ源码。第三包运行验收、通用subquery reuse及SMJ输出lineage证明保留为明确边界，不能以推进第四包视为完成。
