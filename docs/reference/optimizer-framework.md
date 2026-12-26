# 优化器框架与当前入口

生产查询统一使用 C++ Spark 规划。关系优化与物理策略归该规划链，DuckDB 提供计算语义绑定和任务内执行。入口见[规划总览](../design/planning.md)与[规划内核](planning-kernel.md)。旧 DuckDB 全查询规划器、独立 PP 优化库及其专用测试已删除。

<a id="可选优化的独立开关"></a>
## 可选优化的独立开关

每个开关只交给实际选择该优化的组件。关系规则不得同时改写 DuckDB 的禁用集合，物理候选关闭仍须满足分布、顺序和求值域要求。无对应实现的旧名称在解析时拒绝。用法、默认值和迁移见[部署手册](../guides/deployment/cluster.md#优化开关使用手册)。

- [查询准备](../../modules/query/integration/src/native_read_planning.cpp)在新 SQLConf 的 `spark.sql.optimizer.excludedRules` 追加全限定规则名。[Optimizer::batches](../../modules/query/catalyst/src/optimizer/optimizer.cpp) 跨批次排除并保护必要规则。其他合法改写仍可产生相似计划。AQE 的独立排除配置不变。
- [CBO 开关](../guides/deployment/cluster.md#cbo-controls)分别映射到 `spark.sql.cbo.enabled` 和 `spark.sql.cbo.joinReorder.enabled`。沿用 [CostBasedJoinReorder 的选取条件](catalyst-rules.md#cost-based-join-reorder)，查询跟踪只对已访问的输入统计和搜索结果进行观测，见[字段定义](query-parameters.md#optimizer-controls)。
- [SpecialLimits::plan_take_ordered](../../modules/query/execution/src/spark_strategies.cpp) 只接受小于阈值的候选。关闭时将查询的物理 Planner 阈值设为零，沿已有 Sort 和 Limit 路径规划。保留逻辑 Window 的独立规则和必要物理准备。
- [Master 规划实例](../../modules/query/native_fragment/src/runtime.cpp)使用固定 DuckDB 禁用集合，查询策略不随 Task 下发。原 distributed-grouping-sets 只覆盖内核配置，closed-input-pushdown 无生产消费者。InjectRuntimeFilter 在缺失 [Session 后端](../../modules/query/execution/include/lemo/execution/query_execution.hpp) 时[保留原计划](../../modules/query/catalyst/src/optimizer/inject_runtime_filter.cpp)。独立的 [runtime-filter](query-parameters.md#group-filter-check) 控制广播键域行过滤。

**OPT-SWITCH-01**（Bug，logical-optimizer，查询规划，L1）。基线 `5d7014ae8` 的注册和生产消费者静态核对确认全局开关落入 DuckDB 或未被读取。范围为原 12 个名称及调用方，不新增 Bloom 后端、执行阶段或协议。关闭条件为规则调用、内核隔离、物理回退、语义结果及旧参数拒绝通过验证和独立审查。依据为固定 Spark 4.0.1 [Optimizer](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)、[规则排除测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/OptimizerRuleExclusionSuite.scala) 和 [SpecialLimits](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)。本地适配保留 CLI 短名和查询级 Planner 设置。验证入口为 [native_optimizer_rules、native_read_planning](../../modules/query/integration/tests/native_read_planning_test.cpp)、[native_fragment_codec](../../modules/query/native_planning/tests/fragment_codec_test.cpp) 与 PG 对照场景。待同步总览。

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

[读查询入口](../../modules/query/integration/src/native_read_planning.cpp)在常规编译时创建 `NativeReadSession`，通过 `execute_plan` 交给 [QueryExecution](spark-plan.md#query-execution)。命中可复用结果计划且绑定成功时可以提前返回，不能从一次查询成功推断所有规则都已运行。

1. **初始逻辑优化**由会话的 [ReadOptimizer](catalyst-rules.md#native-read-optimizer) 执行。它复用 `SparkOptimizer` 和 Catalyst 的默认批次，并在前后加入原生准备规则。批次内的排除与必要规则保护由 `Optimizer::batches` 处理。
2. **物理规划和准备**由 SparkPlanner 选择候选。原生读会话提供 `NativeBatchPreparationOptions`，`QueryExecution::executed_plan` 在物理计划副本上准备子查询、分布和顺序等要求。后续 RDD、Stage、Task 编译仍须通过原生片段和 DuckDB 计算资格校验。
3. **自适应优化**有独立的[准入与规则配置](spark-aqe.md#aqe-策略与执行入口)。初始规则的排除名单不自动传给 AQE。启用 AQE 也不能证明某个候选已被安装。

<a id="初始自动广播的选择合同"></a>

生产初始广播配置由 `prepare_native_read_query` 写入查询独立的 `spark.sql.autoBroadcastJoinThreshold`，`NativeReadSession` 将其捕获到 Planner 的 JoinSelectionOptions。`--query-auto-broadcast-enabled off` 使用负阈值关闭自动候选；开启时采用 `--query-broadcast-threshold-bytes` 的值（`INT64_MIN` 归一为 -1），零只接纳已知零大小，负值关闭自动候选。计划正确性校验、显式 hint 和其他合法策略仍按 Planner 合同处理。初始配置写入前冻结已有运行时阈值到 `spark.sql.adaptive.autoBroadcastJoinThreshold`，保持初始策略与 AQE 策略独立；AQE 总开关及子规则开关仍由原控制路径处理。源码见[查询配置写入](../../modules/query/integration/src/native_read_planning.cpp)和[会话读取配置](../../modules/query/integration/src/native_read_session.cpp)。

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
## 固定 Spark 运行时 Bloom 注入规则（缺后端时跳过）

按固定 Apache Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 InjectRuntimeFilter.scala 全文翻译。该规则拥有选择创建侧/应用侧、等值 join 传递、便宜表达式资格、统计阈值、已有 DPP/Bloom 去重和单查询计数；不会拥有调度、Attempt、物化 ready 或数据源元信息提交。广播键域行过滤与 Bloom 注入是不同机制，生产接线见[O12 调用链](query-parameters.md#logical)。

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

[O18–O25 验收范围](query-parameters.md#bloom-scope)覆盖内部配置、资格门槛、绑定请求和缺少原生后端时的回退。测试在聚合绑定处停止，未执行生产 Bloom 注入或计算。

<a id="scalar-subquery-merging"></a>
## MergeScalarSubqueries 与临时引用（仅源码）

原生固定输入另有[物理准备阶段的有界聚合合并试验](spark-plan.md#native-scalar-aggregate-merge)。它沿用下述 Spark 实现的输入属性映射、过滤相等、实现资格及消费者序号，在已绑定扫描上验证输入身份，直接读取内部结果列，不引入 CTE 的 struct 输出，也不为这里的通用逻辑规则提供 JVM 聚合分类。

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
## 原生标量描述与 Join 条件提取

NativeScalarUDF 保存 name、NativeScalarFunction 身份、实际 AnnotatedType、children、udfDeterministic 和完整 resultId。结果 nullable，deterministic 要求声明及所有 children 确定；canonicalized 只规范化 children 和 resultId，复制保留结果身份。它是待提取的逻辑描述，不提供普通表达式求值；未绑定描述仍可用于规划，执行必须通过真实函数资格校验。源码位于 `expressions/native_scalar_udf.hpp/.cpp`，不再保存 Python evalType。

ExtractNativeScalarUDFFromJoinCondition 保留固定 Spark 的关系改写约束：只有 UDF 自身引用跨越任一单侧 child 时才外提，保持 conjunct 顺序、不拆 OR、保 join type/左右输入/hint；无剩余条件时清空 condition，后继 CheckCartesianProducts 负责开关检查。非 InnerLike 在改写前拒绝，沿用源结构化错误标识 UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE；错误名不表示 Python 执行能力。PredicateHelper 先拒绝非确定性，再由该规则处理延后提取。

<a id="python-aggregate-extraction"></a>
## Aggregate 与 Grouping 原生标量提取

ExtractNativeScalarUDFFromAggregate 与 ExtractGroupingNativeScalarUDFFromAggregate 保持 execution 层所有权，顺序为 Join 提取 → CheckCartesianProducts → Aggregate 提取 → Grouping 提取 → 通用标量提取。Aggregate 输出内依赖聚合结果或 grouping 的 scalar 调用被移到外层 Project；只能在 Aggregate 内求值的子表达式保原 NamedExpression 或新增 Alias，原 grouping、child、hint 和输出身份保留，此处不新增 canonical 去重。

Grouping 提取要求 udfDeterministic，按 canonicalized 调用的结构身份复用别名，新增属性后接完整原 child.output；输出内命中的确定性调用替换为属性，不改未命中表达式。这些规则只改永久逻辑图，不拥有函数执行或聚合状态。

<a id="python-scalar-udf-extraction"></a>
## 原生标量递归提取与统一 Eval

NativeScalarEval 是唯一 scalar 逻辑节点，拥有 udfs/resultAttrs/child，输出为 child.output 后接结果属性，Member/Trace、引用、producedAttributes、复制和结构身份沿既有合同。NativeFunctionEvals 唯一映射到 NativeScalarEvalExec，不再区分 Batch/Arrow，也不保存执行模式。

ExtractNativeScalarUDFs 保顶层 correlated Subquery 跳过及已有 Eval 防重复提取。单参数嵌套 scalar 可按函数链处理；其他参数内仍有未提取 scalar 时先递归处理依赖。每轮收集可求值调用，ExpressionSet 及 canonicalizeDeterministic 保确定性去重和非确定性 occurrence/resultId。只把调用放到能独立满足 references 的 child 下方；跨子侧无合法放置位置时明确拒绝。替换后递归处理剩余调用，必要时 Project 回原完整输出。

已删除 evalType 同类分组、iterator 204 单独分批、Arrow/Batch 选型、containsUDT 回退和 PythonUDFTypeSupport/Session 注入。它们服务于跨语言 runner 选择，不参与 DuckDB 原生计算。类型、参数映射与实际绑定资格仍在 native_planning 和 Task lowering 校验，不因删除分类插件放宽。LocalLimit/谓词下推只识别统一 NativeScalarEval；ColumnPruning 继续用通用引用/输出合同。批次名与规则 ID 改为 Native Scalar，排除开关与不可排除清单同步。

机制依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 PythonUDF.scala、ExtractPythonUDFs.scala、EvalPythonExec.scala，以及 ExtractPythonUDFsSuite 的函数链、混合依赖、确定性和下推案例。保留关系提取、求值依赖和结果身份约束，主动移除 Python runner/传输格式区别；本项目局部计算仍由 DuckDB 承担。现有描述、Join 提取、优化器装配及 native leaf 测试源码已同步，未编译、未运行测试；不据源码接线宣称 PG/多 Worker 或全部函数输入域验收。

<a id="python-udtf-extraction"></a>
## UDTF 描述与提取批次装配

Python/Arrow UDTF 专属分析、提取和执行外壳已删除，不再补齐跨语言 provider。原生标量、Generate、通用 TABLE 参数和计划合法性职责保留；未实现通用原生 UDTF 执行或结束输出。本次未编译、未运行测试。

ExtractPythonUDTFs 已退出 SparkOptimizer 的 Once 批次，保留的标量提取、ColumnPruning、LimitPushDown 及其后续规则仍按原顺序执行。BaseEvalUDTF 的输出/producedAttributes 和 UserDefinedGenerator 分类仍供 PlanHelper 等通用校验使用，不代表存在 Python 执行器。
