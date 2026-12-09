# 优化器框架与当前入口

生产查询统一使用 C++ Spark 规划。关系优化与物理策略归该规划链，DuckDB 提供计算语义绑定和任务内执行。入口见[规划总览](../design/planning.md)与[规划内核](planning-kernel.md)。旧 DuckDB 全查询规划器、独立 PP 优化库及其专用测试已删除。

<a id="可选优化的独立开关"></a>
<a id="exchange-复用候选证明"></a>
<a id="join-的复合等值键路由"></a>
<a id="普通-window-的复合路由"></a>
<a id="普通-distinct-的完整元组路由"></a>
<a id="distinct-on-的完整目标元组路由"></a>
<a id="intersectexcept-的完整对应元组路由"></a>
<a id="状态聚合开关"></a>
<a id="已有单键-hash-分区利用"></a>
<a id="已有-hash-分区利用"></a>
<a id="windowgrouplimit-的独立选择接口"></a>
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
<a id="计划派生结果的复用"></a>
<a id="runtime-filter-的选择与扫描辅助"></a>

<a id="windowgrouplimit-的候选裁剪合同"></a>
<a id="分布式-grouping-sets-与-in-表达式"></a>
<a id="有限求值域的安全输入前置"></a>
<a id="分布式-topn-候选"></a>
<a id="复合-hash-沿用的上游依据与边界"></a>
<a id="普通-hash-window-输出沿用"></a>
<a id="复合聚合输出与消费者"></a>
<a id="普通-distinct-与-set-输出沿用"></a>
<a id="独立模块的支持范围"></a>
<a id="原生消费及成本"></a>
<a id="上游依据与验证边界"></a>

## Spark 规划的优化与执行交接

关系优化由 Catalyst Optimizer 与 SparkOptimizer 执行，物理策略由 SparkPlanner 选择。必要分布与排序准备在 QueryExecution 的 preparations 阶段完成，随后进入 RDD、Stage 和 Task 编译。类型、函数及任务片段的计算资格由 DuckDB 绑定与原生片段校验负责。

<a id="初始自动广播的选择合同"></a>

生产初始广播配置由 `prepare_native_read_query` 写入查询独立的 `spark.sql.autoBroadcastJoinThreshold`，`NativeReadSession` 将其捕获到 Planner 的 JoinSelectionOptions。`--query-auto-broadcast-enabled off` 使用负阈值关闭自动候选；开启时采用 `--query-broadcast-threshold-bytes` 的原整数值，零只接纳已知零大小，负值关闭自动候选。计划正确性校验、显式 hint 和其他合法策略仍按 Planner 合同处理。初始配置写入前冻结已有运行时阈值到 `spark.sql.adaptive.autoBroadcastJoinThreshold`，保持初始策略与 AQE 策略独立；AQE 总开关及子规则开关仍由原控制路径处理。源码见[查询配置写入](../../modules/query/integration/src/native_read_planning.cpp#L905)和[会话读取配置](../../modules/query/integration/src/native_read_session.cpp#L554)。

依据固定 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [JoinSelectionHelper.canBroadcastBySize](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala#L335)、[SQLConf 的 adaptive 阈值](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala#L883) 和 [JoinSelectionHelperSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/JoinSelectionHelperSuite.scala#L137)：按非负估计大小与初始/运行时阈值比较。Spark 未配置 adaptive 阈值时回落到初始值；Lemo 为保持现有 CLI 的初始/AQE 独立合同，显式保存修改初始值之前的 runtime fallback。`native_read_planning` 增加生产配置入口到真实 NativeReadSession/Planner 快照的默认、开关、负/零/自定义阈值及跨查询隔离断言；本次未编译、未运行这些断言或上游测试，也不据此声明完整 PG/Worker 广播选择已验收。

配置、规则准入和保守路径由[规划内核](planning-kernel.md)、[Spark 规则参考](catalyst-rules.md)及[Spark 物理计划参考](spark-plan.md)维护。运行时物化事实和 AQE 安装归[自适应修订合同](../design/planning/adaptive.md)，结果与失败行为以实际制品的测试报告为准。

## Runtime Filter 待复核项

下列旧证据来自退役规划路径。当前裁剪合同见[扫描规划](scan-planning.md#受管-iceberg-分区裁剪)，三项均需按现行 C++ Spark 查询入口复核。

<a id="runtime-filter-subquery-partition-pruning"></a>
<a id="子查询约束的日期广播裁剪"></a>
### 子查询约束的日期广播裁剪

历史 Q58 在标量子查询和 `IN` 约束下曾产生完整日期维表广播。复核时需要确认目标周条件是否限制了与事实表连接的实际 build 键域，再核对结果和裁剪文件集合。

<a id="runtime-filter-shared-aggregate-partition-pruning"></a>
<a id="共享周聚合的日期分区裁剪"></a>
### 共享周聚合的日期分区裁剪

历史 Q59 的裁剪追踪在共享聚合处停止。复核当前入口时，检查两个下游月份条件是否能证明共享销售输入的完整日期键域，且保留两侧消费者所需的数据。

<a id="runtime-filter-partition-pruning-validation"></a>
<a id="受管分区裁剪的性能与恢复验证"></a>
### 受管分区裁剪的性能与恢复验证

历史 SF10 前后各一轮仅记录行数和耗时。当前仍需固定快照和制品，交替比较开关及独立结果，并验证真实 HDFS 上广播失效后的旧输出撤销、重新筛选和保守扫描。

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

统计 rowCount 只在源 BigInt.longValue 的有符号低 64 位大于 0 时作为 estimatedNumItems，未定义/非正则使用源默认构造路径；不做有溢出 UB 的 C++ 截断或把未知行数伪装成 1。源参数策略通过 RuntimeBloomFilterSizing 传给实际原生绑定：expectedNumItems=1,000,000、maxNumItems=4,000,000、numBits=8,388,608、maxNumBits=67,108,864。typed 配置还保 runtimeFilter.number.threshold=10 且 >=0、bloomFilter.enabled=true、creationSideThreshold=10MB、applicationSideScanSizeThreshold=10GB，以及普通 broadcast=10MB/adaptive optional fallback；其版本/internal 性质按固定 SQLConf 登记。新 typed broadcast getter 在此为该规则提供判定所需阈值。

Bloom 的构建、NULL/空输入、merge、最终二进制、成员查询和 hash 必须由同一经资格确认的 DuckDB 内核族承担。RuntimeFilterBackend 只绑定真实表达式/聚合并报告已有谓词的实际 pre-hash key；不能按函数显示名字猜测 XxHash64/might_contain，不能用不兼容的 hash 或序列化造成 false negative。源 unary XxHash64 默认 seed=42；BloomFilterAggregate 忽略 NULL 更新、空集合结果为 NULL，MightContain 的空 filter/空 value 仍为 NULL。源码已读取这些约束，没有复制 JVM BitSet/Bloom bytes、C++ 逐行聚合或另加 Task codec。

SparkOptimizer 的原 InjectRuntimeFilter/FixedPoint(1) 批次现无条件装入真实规则，移除无 Join read-profile 的空批次替代。规则保顶层 correlated Subquery/配置关闭分支；当前实际 native RuntimeFilterBackend 未安装，或键域不获资格时保原合法计划，不生成假 filter、不消费预算、不宣称创建/应用成功。provider 声明可绑定后，错误的 hash/聚合/谓词类型与实际绑定异常不能吞成优化不适用。ScalarSubquery 的真实 collection backend、原生 Bloom/Hash family 及 Worker 执行仍未据此验收，MergeScalarSubqueries 的后续源码已接入，见[合并 owner](#scalar-subquery-merging)，其他默认优化器依赖仍在推进。

来源实际核读固定 InjectRuntimeFilter 全文、BloomFilterAggregate.scala 的构造/检查/NULL/merge/输出段、BloomFilterMightContain.scala 的输入/NULL/lookup 合同、hash.scala 的 XxHash64/seed，以及 common/sketch/BloomFilter.java 的 sizing 算法。固定源码 bare cache 的 HEAD 已核为上述精确 commit；没有引入 JVM 生产依赖。测试源码实读 sql/core 的 InjectRuntimeFilterSuite 300–331、390–420、421–443、444–520、520–558 的基本/传递 join、预算/DPP/阈值/复杂表达式/LeftSemi/Aggregate/Window 主题；BloomFilterAggregateQuerySuite 64–86/354–378 的参数、空输入/NULL/局部聚合主题。仅源码阅读，未运行上游 suites。

现有证据限于源码，尚无对应的编译、运行或独立审查结果；不把规则存在、缺 provider 时返回原计划或历史 Native SEMI 结果登记为生产 Bloom 闭合。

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

### 查询策略接线

`prepare_native_read_query` 将 Join 策略、非等值自动广播行数上限、聚合状态开关和 Hash 分区复用开关捕获到每个查询独立的 Session／准备快照。JoinSelection 的自动选择继续使用 Spark 统计字节；有限行数上限只补充约束纯非等值 InnerLike 的自动候选，未知行数不满足该约束，显式广播请求或 hint 不受此自动候选门槛限制。必要的外连接广播后备仍按合法性处理。

普通非 DISTINCT 聚合关闭状态拆分时，AggUtils 生成单个 Complete，保留 FILTER 与结果身份；原生后端规范化分组键并申请完整输入分布，绑定层继续验证实际分区与完整键域，DuckDB 直接计算原始输入。DISTINCT、Expand 和仅键去重保持必要链，不增加函数家族或中间状态编码。Hash 复用关闭仅恢复计算／继承的多分区 Hash 属性上方的必要 Exchange；直接 Exchange 本身已提供边界，避免重复准备无限叠加。

源码依据：Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [JoinSelection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)、[AggUtils](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)、[EnsureRequirementsSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala)，以及 DuckDB v2.0.0 的 [PhysicalHashAggregate](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/aggregate/physical_hash_aggregate.cpp) 和 [SUM 语义测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_sum.test)。Spark 普通批聚合原实现固定 Partial／Final；本项目的显式关闭开关适配为已存在的 Complete 原生执行接缝，并保留分布证明。显式 Join 策略和额外行数门槛也是项目策略，不声明为 Spark 默认行为。

本轮补充配置捕获、Join 候选、Hash 准备幂等、Complete 分布／FILTER／原生 NULL 与重复值断言，并经过源码检查；按用户要求未编译、未运行测试，不能据此宣称上述运行场景已验证。
