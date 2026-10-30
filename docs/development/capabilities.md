# SQL 能力矩阵

本页维护当前支持范围与缺口；实现契约见[SQL 基础转换](../reference/sql-foundations.md)，后续依赖见[路线图](roadmap.md)。

本页是当前 SQL 支持范围和剩余缺口的唯一完整清单。未列出的签名、类型组合或语法不由相似能力自动开放；详细语义见[语义参考](../reference/sql-semantics.md)。当前实现与运行验证分别判断，验证边界见[开发进展](README.md#验证边界)。

当前公共类型 19 种，BoundPlan 图格式最高 v7、LocalPlan 最高 v70、Task最高v20（旧局部图沿v5）、ExecutionPlan v13。Hash/Range 分发见[分布契约](../reference/sql-semantics.md#distribution)；单键属性沿用见[专项记录](../work-items/hash-distribution-satisfaction.md)。

默认 `cspark.native_planning=on` 路径限定为一个直接来源或最多 32 个直接来源的 INNER/LEFT/RIGHT/FULL Join 树、受限表达式/参数；有资格用Hash，其他准入条件用原生完整Gather，
及其上方 GROUP BY、plain COUNT/SUM/MIN/MAX/AVG、HAVING。具备状态合同的 COUNT、
数值 SUM/AVG 和固定宽度 MIN/MAX 在未证明组共同定位时使用 partial→Hash/Gather→final；
若普通分组键继承 INNER Join Hash 键，优先将完整聚合融合在 Join 消费 Stage，
省去第二次 Exchange 和状态拆分。其他聚合保留完整组
Hash 或全局 Gather，变长 MIN/MAX 首片不拆状态。普通 AVG 为 DOUBLE，整数 SUM 采用已登记的 NUMERIC(38,0) 公开边界。
单源扫描/过滤/投影为单 Stage；分组/全局聚合复用状态合并或完整聚合路径，通常为两 Stage，
无来源的常量空结果或聚合为单完整 Task。单源使用独立 Native Query v4，旧双源 v1/v2/v3 不变，
见[单源接入记录](../work-items/native-single-source.md)。
原生顶层 ORDER BY / LIMIT / OFFSET 已接全局 Gather 后单 Task 排序/Top-N/切片，
含多键方向、NULL 顺序、隐藏排序键和整数外部参数；不支持 WITH TIES 和复杂切片表达式。
符合有限 Top-N、直接键绑定及完整输入域证明的多 Task 末端已接局部 K=LIMIT+OFFSET 候选裁剪，
末端全局排序/切片保留；不符合资格回退完整 Gather，没有排序范围分区。
候选与全局配对使用格式 5 / Task v11，见[局部 Top-N 记录](../work-items/native-local-topn.md)。
LEFT 使用 Native Query v6，ON/WHERE 分离、NULL 扩展、聚合和排序沿原生链路；
右 NULL 组保持全域重分组，不扩展 INNER 分布复用规则。优化后仅剩一来源时可单 Task 完整域执行。
RIGHT/FULL 由 Native Query v7 接入，NULL 扩展与 Source Schema 分开保存，复用已有 Hash Exchange；
不扩大 INNER-only 组分布证明。无整数等值键的comparison/ANY Join可完整Gather；实际ANY图需要Task16，
见[RIGHT/FULL 记录](../work-items/native-right-full-join.md)及[完整域扩展](../work-items/native-complete-join.md)。
三个及以上来源使用 Native Query v8 的显式二叉树，支持链式和树状 Join，
中间结果经父 Join 的 Hash Exchange 衔接；可组合聚合/HAVING、全局排序和 Top-N。
来源身份与权限全部核对，优化删源不跳过原权限；中间分区跨 Join 复用尚未接入。
见[多 Join 记录](../work-items/native-multi-join.md)。
Native Query v9 接入派生表、非递归 CTE、普通 SELECT DISTINCT、UNION ALL/UNION DISTINCT，
保留局部作用域、分支类型/列位置、嵌套排序切片及共享 CTE 身份，接续既有 Join/聚合路径。
普通派生表沿 DuckDB 优化，不强制增加计算边界。UNION ALL 已沿 Narrow 拼接分支分区；
可证明的普通 DISTINCT/UNION DISTINCT 走 HashDistinct 桶内完整比较，要求格式 7 / Task v13。
求值安全的共享物化 CTE 单独生产一次，各消费者复用其选中分区输出，并沿既有依赖恢复。
可能改变提前停止/错误需求的 CTE 区域及未证明的去重形状保留完整 Gather 回退；格式 6 / Task v12 合同不变。
执行边界和验证见[分布式组合记录](../work-items/native-composition-distribution.md)。
Native Query v12另接INTERSECT/EXCEPT的DISTINCT/ALL，按闭合集合区域完整Gather；
NULL等价和bag次数由DuckDB原生集合执行，不套UNION ALL拼接或单输入HashDistinct。
实际集合图需格式11/Task18，见[集合记录](../work-items/native-set-operations.md)。
递归 CTE、一般 lateral 仍未由原生路径开放；相关 SubLinks 按 Query20 首批范围准入，
不能类推任意相关 CTE/查询；DISTINCT ON 的 Query19 接入见下文。
实际覆盖见[查询组合记录](../work-items/native-query-composition.md)。
Native Query v10 接入常用排名 row_number/rank/dense_rank 和 ROWS 窗口 COUNT/SUM/MIN/MAX/AVG，
可组合 Join、分组后窗口、派生过滤、CTE 及排序切片。可证明分区键走 HashWindow，整分区到单桶后
由 DuckDB 本地排序/计算；无分区/未证明规格使用 Gather，不切分全局排名。
多规格切分受现有中间类型合同限制，必要时完整 Gather；结果类型由统一 Binder 决定，非公共内核类型仍需显式 CAST。
Native Query v11 增加有序默认/无偏移 RANGE、带整数偏移 GROUPS、EXCLUDE 四模式及
percent_rank/cume_dist；窗口DISTINCT仍未开放。
新语义实际图需格式9/Task15，旧窗口仍格式8/Task14，见[窗口记录](../work-items/native-window.md)
及[帧扩展](../work-items/native-window-frames.md)。
Native Query v15接入lag/lead、first/last/nth、ntile、窗口FILTER及已有统计/布尔聚合窗口，
沿原生参数/帧计算与完整HashWindow/Gather，实际扩展图需要格式12/Task19；NTILE公开INTEGER。
实现与所选运行证据分别见[窗口记录](../work-items/native-window.md#窗口取值与-filter)。
Native Query v17接typed numeric/calendar RANGE偏移，NULL/负值/时间运算沿DuckDB实际消费。
NUMERIC偏移保留精确值与稳定重绑签名，INTERVAL仅metadata；无限INTERVAL明确拒绝。
实际图需格式13/Task20，见[有类型RANGE](../work-items/native-window-frames.md#有类型range偏移)。
共享 metadata-only NativeAnalysis 的 `describe_native` 仍只返回真实内核类型及可选公共类型，
不执行 logical-plan 优化、不创建 Stage/Query 或执行数据。PG native prepare 已在含 VALUES、Query19 关系特征或 Query20 SubLinks 的作用域树中
自底向上调用它，固定共同类型、精确 NUMERIC 与派生结果签名；新 PG VALUES 使用 Query21/Composition13，
新关系特征使用 Query19/Composition11，SubLinks 使用 Query20/Composition12，分析模板与运行载荷仍分离。
可组合既有派生/CTE/集合、Join、聚合和窗口；具体公开类型/错误需求域仍按已有准入，不开放一般 lateral、
series/ProjectSet。Query18 起的分析与生产共用 Binder 定型，`/` 为 DOUBLE，
多态标量保留内核返回类型，TextMeasure/TextPosition 的 INTEGER ABI 保持；旧 Query<=17 不重解释。
实际 LogicalExpressionGet 图需要格式14/Task21，完整 Single 域执行；优化消除后按剩余图选协议。
实现已接通，最终组合验证仍按本批报告区分；不能把无数据 Binder 分析当成全部 SQL/生产能力证明。
协议见[VALUES 交接](../reference/protocols/frontend-master.md#原生-values-与-pg-类型交接)，
验证与剩余限制见[迁移记录](../work-items/native-planning-completion.md#原生-values-接入)。
Native Query19/Composition11 已接 CROSS/comma Join、USING/NATURAL、Join alias 和 DISTINCT ON。
PG 已绑定合并列经 alias 展开后交 owned 表达式，FULL COALESCE/列序与 NULL 扩展保留；
VALUES 或这些关系特征及父 scope 接公共 Describe 定型，其余 scope 未全量迁移。
DISTINCT ON 按键和排序在完整 Single 域选首行，无排序或并列不保证稳定选择；
普通 HashDistinct 仍只接受原有完整 tuple 去重证明，实际 CrossProduct 也保持完整域。
不新增 Task 版本；具体能力仍由实际 VALUES/窗口/集合等图决定。
协议见[关系语法](../reference/protocols/frontend-master.md#原生关系语法与-distinct-on)，
实现及所选验证见[迁移记录](../work-items/native-planning-completion.md#原生关系语法接入)。
Native Query20/Composition12 首批接标量、EXISTS、ANY/ALL 与 IN/NOT IN 的已绑定形式，
保存完整 BOOLEAN test、多层词法捕获与 alias 遮蔽，由 DuckDB Binder 统一去关联。
相关 Describe 绑定完整 root、只观察当前 scope；实际 Mark/Single/Delim 或固定标量多行 guard 图
需要格式15/Task22 的完整 Single 域，普通已去关联 SEMI/ANTI 等图沿已有分布/协议资格。
NULL/空域/COUNT0/标量多行错误沿固定内核；RHS 单列 marker1 的直接六种比较支持原 owner 的
聚合/窗口/GROUPING，lhs 不得含 RHS marker，真实 CAST/布尔结构不被忽略。
复杂 BOOLEAN test 的 owner 聚合/窗口/GROUPING 已接 Parsed QueryNode 阶段隐列承载，
保持真实 HAVING 在 window 前、最终 CASE/CAST/scalar 的消费时刻；普通/直接单比较路线保持。
该Query20批次不开放RowCompareExpr、一般 LATERAL与递归 CTE；受限目标SRF见下文Query22合同。VALUES 单元格 SubLinks 由下述 Query21 独立接入。
这是 M3 核心首批实现，最终验证和剩余组合见[迁移记录](../work-items/native-planning-completion.md#原生-sublinks-首批接入)，
值与作用域合同见[SubLinks 协议](../reference/protocols/frontend-master.md#原生-sublinks-与词法作用域)。
Query21/Composition13 已接 VALUES 单元格中的已准入 SubLinks 组合，并统一所有新 PG VALUES：
完整 DAG 出现任意 RTE_VALUES 即触发，普通 VALUES 与 mini-analysis 同样采用真实 cell 定型，
同载荷所有 VALUES 依据真实 cell 类型定型，不按 input Schema hint 强加 CAST，保留真实 CAST/typed NULL。
全 Const NULL 的无 typmod NUMERIC 列导出真实 DECIMAL(38,0) typed NULL，混合 NULL 仍参与共同类型，判据不扩大。
PG metadata probe 绑定完整词法 root、只观察 VALUES 列且不增输出，由 Binder 决定共同类型，生产结果仍严格验收。
旧 Query<=20 含义不变，Task22/实际图能力合同不变；复杂 owner 阶段承载不通过 ROW/多列标量包装替代。
协议见[定型交接](../reference/protocols/frontend-master.md#values-单元格-sublinks-的原生定型)，
本批实现与验证状态见[迁移记录](../work-items/native-planning-completion.md#values-单元格-sublinks-组合)。
复杂量化 owner 承载的所选 codec/restore 与真实 PG 组合已验收，仍须核对 M3 旧矩阵全覆盖，
不据代表性场景声明所有子查询已迁移，见[阶段记录](../work-items/native-planning-completion.md#复杂量化-owner-阶段承载)。
原生参数与字面值已接现有14个PG公共类型表示，日期/UUID/BYTEA/时间值沿规范值加显式CAST；
NUMERIC分数参数需直接显式定标，未定标分数仍拒绝。text/binary/NULL与Describe验证见
[类型参数记录](../work-items/native-types-parameters.md)。
原生基础算术已接乘除，公开标量沿共享函数合同进入DuckDB builder，包含文本/数值/日期、
IN三值逻辑、NULLIF、极值及去重比较；private语义guard不开放。
普通函数采用固定DuckDB行为，LOWER/UPPER使用Unicode而非旧ASCII适配；差异见
[标量记录](../work-items/native-scalars.md)。
原生来源已接固定精确对象URI（与本地files互斥），沿现有Worker输入读取，不枚举目录或latest；
含URI的原生Task要求17，纯文件仍原版本。两Worker共享file对象链已验证，实际S3/HDFS服务互操作未验证，
见[固定对象记录](../work-items/native-object-sources.md)。
Native Query v13提供独立聚合描述，普通聚合DISTINCT/FILTER及stddev/var、covar/corr、
regr_avgx/y、bool_and/or直接交原生Binder；新函数与未消除的DISTINCT/FILTER不误入旧partial资格，
按完整组Hash或Gather执行。
采用DuckDB退化统计语义（如部分零方差CORR为NaN），不沿旧PG额外guard，见[聚合描述](../work-items/native-aggregate-expressions.md)。
Native Query v14接入GROUPING SETS/ROLLUP/CUBE与GROUPING，PG只展开集合与保存分组表达式位置，
公共Binder和计算由DuckDB承担。重复集合、显式空集与真实NULL按原生语义保留，
多集合/不完整集合/实际GROUPING图保留完整Single域，不误用普通partial；
沿已有Task18及LogicalAggregate codec，见[分组集合记录](../work-items/native-grouping-sets.md)。
Native Query v16补COUNT2..100参数和REGR_COUNT，聚合DISTINCT/FILTER与plain/FILTER窗口沿原生COUNT实现。
参数非NULL条件与tuple去重分开，保留BIGINT与原函数ACL，内部STRUCT不穿公共Exchange；
REGR_COUNT是公开结果宽度兼容映射，见[COUNT记录](../work-items/native-aggregate-expressions.md#count参数向量与regr_count)。
该路径使用固定 DuckDB 2.0.0，融合完整聚合需格式 4/Task v10，
状态片段需 Task v9，完整分组 Hash 沿用 v8，
其他原生片段按实际图要求选择版本。原生入口现为新业务默认；
下表保留的 LocalPlan 版本说明历史描述和既有执行合同，不自动构成原生准入；完整准入和限制见[原生入口](../design/frontend.md#原生-query-入口)，
验收见[聚合记录](../work-items/pg-native-aggregate-gather.md)及
[分组 Hash 记录](../work-items/pg-native-grouped-hash.md)及
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)及
[Exchange 复用记录](../work-items/native-exchange-reuse.md)。

原生路径的 `on/off` 保持显式选择，不在拒绝或执行错误后自动回退；已知规划拒绝包含 phase/code/reason，
权限和固定来源错误保留各自边界。普通原生 PG EXPLAIN 已接只规划请求，复用授权和编译，
展示真实 Stage/Exchange 及策略原因，不创建 Query 或派发 Worker；Worker 能力仍在执行派发前检查。
CLI 原生 `--native-query` 也进入相同编译器。选定验证及未验证范围见
[原生规划诊断记录](../work-items/native-planning-diagnostics.md)。

## 支持范围与源码坐标

源码坐标中的 DuckDB 1.4.3 是相关能力最初接入时的历史取证版本，不是当前运行依赖；当前固定版本为 2.0.0，升级差异见[审计记录](../work-items/duckdb-2-upgrade-audit.md)。源码入口与采用语义分别说明，不维护历史测试轮次。

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；当前 DuckDB 2.0.0、PG 17.4；旧 DuckDB 取证版本按上文区分。未写完整路径的 Catalyst 源码入口位于其 `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/` 下。功能相似不表示 Spark 能力已完整迁移。类型与局部计算的目标默认基准为固定DuckDB，见[标准契约](../design/README.md#type-computation-contract)；PG已采用行为及其他差异在实现迁移前保持，逐项见[迁移评估](../reference/type-semantics-differences.md#semantic-baseline-migration)。本矩阵描述实际支持，不把设计目标或试验结果当作已实现能力。

统一调用链：`src/frontend/pg/plan_adapter.c` → `pg_operator_graph.cpp` → BoundPlan/operator graph → master `planning/relational.cpp`、`graph_builder.hpp`、Dataset/RDD → LocalPlan codec/validation → Worker `local_plan.cpp` 原生绑定。新增可执行表达式须同时考虑版本提升、持久计划、发布前错误检查和部分/最终聚合片段。

| 能力 | Spark 源码入口 | 当前实现/边界 | 契约与限制 |
|---|---|---|---|
| NULL/范围/Outer估计与Join顺序 | statsEstimation/{Filter,Join}Estimation.scala；optimizer/CostBasedJoinReorder.scala | 整数/有限DATE域，NULL安全匹配，LEFT/RIGHT/FULL保留侧；opt-in 3～8关系左深子集DP | [契约](../design/data-description.md#estimation-and-join-order)与[记录](../work-items/optimizer-estimates-order.md)；不含直方图、一般非等值/semi/anti、bushy或CPU/I/O全成本搜索 |
| 有界 RBO/CBO/AQE 策略 | optimizer/RemoveRedundantSorts.scala、plans/logical/statsEstimation/{Join,Aggregate}Estimation.scala；SparkStrategies.JoinSelection；DynamicJoinSelection.scala | opt-in 相邻相同字段 Sort 清理及传输成本 Join 选择；普通 InnerJoin/分组估计；AQE 子规则开关和稀疏广播抑制 | [契约](../design/data-description.md#optimizer-rbo-cbo-aqe)与[专项记录](../work-items/optimizer-rbo-cbo-aqe.md)；有界能力不等于完整 Spark CBO/AQE |
| 来源列统计与 Project/Filter 估计 | plans/logical/statsEstimation/ProjectEstimation.scala、FilterEstimation.scala、EstimationUtils.scala | 本地 Parquet 页脚及已有元信息提供行数、NULL、极值等独立统计；缺失 NDV/变长宽度等指标保持未知，不扫描补齐；别名与安全有界估计，opt-in 成本选择见上一行 | [契约](../design/data-description.md#来源统计与中间关系估计)与[验收](../work-items/source-statistics.md)；Join/Aggregate 增量见上一行；sketch 或统计持久化未实现 |
| 基础 RBO 规则 | optimizer/Optimizer.scala（CombineFilters、PushPredicateThroughJoin、ColumnPruning）、optimizer/joins.scala（ReorderJoin） | 单消费者安全 Filter 合并、InnerJoin 谓词下推、列需求传播和最多16叶关系的规则重排；四项默认开启，求值/共享/算子边界见[设计](../design/data-description.md#首个-rbo-规则切片)；不增加 SQL 准入或 CBO/AQE 能力 | bound_plan、typed_execution 反例及现有 SQL/分布式场景；实际制品结果见[RBO 首片记录](../work-items/rbo-first-slice.md) |
| 关系语义改写职责 | Spark 4.0.1 SubqueryExpression / DecorrelateInnerQuery | adapter 通过 BoundPlan v7 导出绑定关系语义；master 统一完成子查询、聚合、窗口、去重、切片及 ProjectSet 的必须降低，再进入可选优化；旧 adapter 通用改写链已删除 | [公共契约](../reference/protocols/bound-plan.md)、[迁移与集成证据](../work-items/adapter-semantic-migration.md)；SQL 准入仍按具体语义与需求证明限制，不代表一般 Apply |
| SMALLINT/INTEGER/BIGINT/DECIMAL/REAL/DOUBLE/BOOLEAN/DATE/VARCHAR | expressions/cast.scala、arithmetic.scala | 公共 DataType、typed expression、PG OID/typmod 与 Parquet；SMALLINT/REAL 已贯通；DECIMAL ≤38 | typed_execution、pg_resident；继续补类型组合与精度错误 |
| UUID | 固定DuckDB原生UUID；Spark机制仍用于分布式执行 | LocalPlan v40、公共Uuid/PG OID2950、Parquet/native和已有键算子接入；一般文本CAST/生成函数/外部格式未开放 | [独立验收](../work-items/uuid-type.md)，验证结果与范围以记录为准 |
| TINYINT / UTINYINT / USMALLINT / UINTEGER / UBIGINT | 固定DuckDB原生整数值域 | LocalPlan v44、Catalog/Parquet/native；PG扫描明确拓宽为SMALLINT/SMALLINT/INTEGER/BIGINT/NUMERIC(20,0)，保留原来源类型；PG后续表达式按拓宽后的域计算 | [批量验收](../work-items/integer-types.md) |
| TIME / TIMESTAMPTZ | 固定DuckDB微秒TIME、UTC时间点 | 公共Time/TimestampTz、LocalPlan v43、PG OID1083/1184与native/Parquet；既有键操作和MIN/MAX；不保留原始偏移量/命名时区 | [批量聚焦记录](../work-items/temporal-types.md) |
| TIMESTAMP / PG timestamp | 固定DuckDB微秒、无时区语义 | 公共Timestamp/LocalPlan v42、Parquet/native、PG OID1114；既有键操作、MIN/MAX及协议参数/结果；其他精度、时间函数族及外部格式未开放；带时区独立见上行 | [专项聚焦记录](../work-items/timestamp-type.md) |
| BLOB / PG bytea | 固定DuckDB原生BLOB；分布式机制保持现有Spark方向 | 公共Blob/LocalPlan v41、Parquet/native、PG OID17参数/结果与既有键操作；一般CAST/二进制函数/外部格式未开放 | [类型与编码边界](../design/types.md) |
| INTERVAL/TIMETZ/其他时间精度 | expressions/cast.scala | 尚未作为公共业务列类型开放 | 每种贯通来源、schema、wire、native、结果描述、NULL/范围；不只加 enum |
| ARRAY/MAP/STRUCT | expressions/collectionOperations.scala | 未开放 | 需嵌套 schema、编解码、结果协议契约，另定完整批次 |
| 布尔真值测试 | parser/AstBuilder.scala (visitPredicated) | IS [NOT] TRUE/FALSE/UNKNOWN，复用v26 NULL安全比较及NULL检查 | resident boolean-tests；完整真值表、六种错误参数、准备参数、Describe及权限 |
| NULL安全比较 | expressions/predicates.scala (EqualNullSafe) | v26 IS DISTINCT FROM / IS NOT DISTINCT FROM，BOOLEAN NOT NULL、原生比较 | local_plan、worker_local_plan、resident null-safe-equality；NULL/重复、参数、函数ACL及组合；同型直接列NULL安全键已接既有Hash/Broadcast；已有安全计算/扩宽CAST键通过私有Project接入；复合分发键已接，仍保留可失败键移动门禁 |
| 行内GREATEST/LEAST | expressions/arithmetic.scala (Greatest/Least) | v29忽略NULL、全NULL返回NULL；PG单参数形式保留，公共类型显式转换 | local_plan、worker_local_plan、resident extrema；全NULL/混合类型/NaN、GROUP/Join/窗口/TopK、错误/权限 |
| NULLIF | expressions/nullExpressions.scala (NullIf) | v28固定内置2参数，第一自有类型返回、nullable=true；比较沿已有数值域 | worker_local_plan、local_plan、resident null-if；混合宽度/NULL、兄弟输出有效位、组合、参数/权限；非通用With/UDF |
| 四则、CAST、CASE/COALESCE、ABS/ROUND | expressions/arithmetic.scala、conditionalExpressions.scala | 已有白名单与有检查转换；恢复PG消去的显式整数CAST，根查询与无外层相关引用的嵌套分组域同步，含JOIN/USING/外连接；GROUPING SETS/ROLLUP/CUBE重建实际CAST/非CAST域及GROUPING引用；外层相关重定型CAST仍有限制，见[SQL 转换契约](../reference/sql-foundations.md)；浮点 ROUND 保留 PG ties-even | local_plan、typed_execution、resident 数值专项 |
| 大小写、长度、裁剪、替换、查找、反转、左右截取 | expressions/stringExpressions.scala | LocalPlan v16 起支持；支持 12 个函数 | worker_local_plan、resident text-functions；组合 GROUP/DISTINCT/COUNT/SUM/SORT/JOIN |
| 带分隔符文本连接CONCAT_WS | expressions/stringExpressions.scala (ConcatWs) | v30文本参数、NULL分隔符/跳过NULL内容、空串与仅分隔符；managed PG精确单参数重载 | worker_local_plan、local_plan、resident concat-ws；GROUP/Join/窗口/TopK、NULL分隔符错误与两个签名ACL；数组和通用转文本仍拒绝 |
| 文本重复REPEAT | expressions/stringExpressions.scala (StringRepeat)、UTF8String.java | v36文本/INTEGER、严格NULL、负次数空串、PG字节上限检查，原生执行 | [契约](../reference/sql-semantics.md#text-repeat-v36)；local_plan/worker_local_plan、resident text-repeat：5000行跨chunk、Unicode/重复/NULL、动态参数/ACL及聚合窗口/共享CTE组合；ARRAY/BINARY未开放 |
| 文本填充LPAD/RPAD | expressions/stringExpressions.scala、UTF8String.java | v27文本2/3参数，Unicode码点/NULL/空填充/负长度与有界分配；BINARY未开放 | worker_local_plan、resident text-padding；GROUP/COUNT DISTINCT/Join/Window/TopK与权限 |
| 正则、分割、连接数组、格式化 | expressions/regexpExpressions.scala、stringExpressions.scala | 尚未开放 | 先核对 PG/Spark/DuckDB Unicode、正则语法及 NULL 差异 |
| 数学/日期提取、时间戳运算 | expressions/mathExpressions.scala、datetimeExpressions.scala | 白名单外拒绝；DATE按天运算及v25九字段EXTRACT、DATE_PART(text,date)别名已接 | FLOOR/CEIL/CEILING/TRUNC/SIGN/MOD 与 DATE 提取的边界见 SQL 语义；其他数学/日期分域补齐，保留溢出/时区/非有限值反例 |
| SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP/VAR_SAMP/VAR_POP/STDDEV_POP | expressions/aggregate/ | 已接 partial/merge 或完整组；精度和空组有既定契约 | typed_execution、resident；继续多表达式组合 |
| COUNT普通/去重单参及多参数 | expressions/aggregate/Count.scala、optimizer/RewriteDistinctAggregates.scala | 完整组原生 distinct | v17 已接 SUM/AVG/MIN/MAX DISTINCT 与多个单参数 distinct 域；v23四种统计单参数DISTINCT已闭环；v31多参数COUNT沿完整组已实现，v32已接窗口普通多参数，普通多参数已沿多键partial-merge，DISTINCT保持完整组；见[参数向量](../reference/sql-foundations.md#multi-count-v31)及[窗口契约](../reference/sql-foundations.md#window-multi-count-v32)；聚合 FILTER 保留参数需求 |
| COVAR_SAMP/COVAR_POP | expressions/aggregate/Covariance.scala | v33两个DOUBLE参数、成对NULL排除、nullable DOUBLE；普通/去重/FILTER完整组及已有窗口 | [契约](../reference/sql-semantics.md#covariance-v33)；独立公式、跨chunk、参数/权限/空组验证；多字段统计merge、回归族待补；CORR见下一项 |
| REGR_AVGX/REGR_AVGY | expressions/aggregate/linearRegression.scala (成对非NULL→Average) | v37双DOUBLE参数/nullable DOUBLE，完整组及现有窗口；DISTINCT保留PG整对域，FILTER保护两边 | [契约](../reference/sql-foundations.md#regression-means-v37)；Worker5000行独立AVG公式及真实resident regression-means；统计partial/merge及其他回归族待补 |
| 聚合输入求值与PG预排序 | PG17.4 planner.c::adjust_group_pathkeys_for_groupagg；既有COUNT/Filter/Distinct | 业务PG初始规划不把DISTINCT参数提前移出自有NULL/FILTER域；普通/去重与其他聚合、ROLLUP、JOIN、UNION及SQL Sort/Limit组合保持；会话原GUC成功/异常恢复 | [契约](../reference/sql-foundations.md#aggregate-input-evaluation)；用户MATERIALIZED计算仍验收，旧含提前投影图需原SQL重编译 |
| REGR_COUNT（v61） | expressions/aggregate/linearRegression.scala；PG17.4 execExpr.c/nodeWindowAgg.c | 原DOUBLE与OID保留，以参数对守卫接入Count，先求两参数后判NULL；普通/去重/FILTER/窗口及关联空结果0，原COUNT契约保持；partial/merge和完整DISTINCT域沿用 | [契约](../reference/sql-foundations.md#regr-count)；早期已丢REGR身份的旧Count wire需重新编译 |
| CORR | expressions/aggregate/Corr.scala | v34两个DOUBLE参数、成对NULL排除、nullable DOUBLE，完整组及既有窗口；单对/零方差按PG返回NULL | [契约](../reference/sql-semantics.md#correlation-v34)；独立±1、零方差/空/NULL、跨chunk/权限/错误；多字段merge与回归族待补 |
| 多键GROUP BY普通partial/merge | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala | 保留全部键前缀与G个键偏移，组合私有键Hash后按完整键合并；支持既有标量状态，complete-only保持 | [契约](../reference/sql-semantics.md#multi-group-partial-merge)；双Worker20条与原始Q3/Q18/Q42/Q52严格子集通过，最终范围见记录 |
| GROUP BY/ROLLUP/CUBE/GROUPING SETS/GROUPING | analysis/Analyzer.scala (ResolveGroupingAnalytics)、expressions/grouping.scala | v12 显式分组集，逐 set Hash/空总计 partial-merge 后袋 Union；PG合并的重定型键按实际域重新绑定，普通GROUPING经合法性检查后为0；预算不足回退完整 Gather | 分组空输入、重复集、真实 NULL 与合成 NULL 已有专项；分组集分发见当前 Shuffle 记录；通用 Expand/统计状态优化未迁移 |
| GROUP 聚合 FILTER、布尔/统计聚合 | expressions/aggregate/ | 现有聚合 FILTER 通过 typed CASE 降低；BOOL_AND/EVERY、BOOL_OR按Spark降低为MIN/MAX，保持已登记结果类型与空域 | FILTER 保留组域和错误分支；v33已接双参数协方差；其他多参数统计待补 |
| DISTINCT、UNION、INTERSECT/EXCEPT ALL/DISTINCT | optimizer/Optimizer.scala (ReplaceDistinctWithAggregate)、ReplaceOperators.scala | 纯分组/整行DISTINCT已接分区去重后完整键merge；集合操作已按完整行组合 Hash 后执行完整等价类 | [预去重契约](../reference/sql-semantics.md#partition-local-distinct)；resident local-distinct及set-operations，聚合DISTINCT仍完整组 |
| DISTINCT ON | PG 17.4 nodeUnique.c；已有 WindowRowNumber/Filter/Project | 按 Unique 键与输入排序选完整首行，NULL 同域；无排序/并列不承诺稳定选择；私有字段受10000列预算约束 | resident distinct-on/完整resident；隐藏键/列序、重复、组合、Describe/参数/权限，见[记录](../work-items/ranking-and-distinct.md) |
| 全局 Sort、Limit/Offset | plans/physical/partitioning.scala；Spark SQL execution/SortExec.scala | v24直接有限Sort→Limit增加LocalTopK候选；末端完整 Sort 已接 Range Shuffle/分区排序/有序交付；有限 TopK 仍 Gather 候选 | 仅末端 Sort 可后接 Project/Filter；一般内部范围/顺序满足、采样/倾斜边界待补 |
| 安全计算Join键/扩宽CAST | planning/patterns.scala；execution/exchange/ShuffleExchangeExec.scala | 现有Project准备私有键后沿Hash/Broadcast，保留字段身份/公开Schema；整个谓词须通过既有安全门禁 | bound_plan、typed_execution、resident computed-join；幂等/关闭优化器、别名ID、NULL/重复/空输入、保留可失败fallback |
| JOIN USING / NATURAL | PG 17.4 parse_clause.c、optimizer/util/var.c | 已有类型内的 INNER/LEFT/RIGHT/FULL；保留 PG 合并列/列序/共同类型/FULL COALESCE，派生定型后重解 Join 隐式转换；无新节点或协议 | resident join-using/完整 resident；NULL/重复/空、列序/别名、除法/AVG/显式CAST、Describe/参数/列权限，见[交付记录](../work-items/join-using-natural.md) |
| Inner/Outer/Anti/Semi/Mark、非等值 Nested Loop | expressions/predicates.scala；Spark SQL execution/joins/ | 有界已实现，Mark 保留三值逻辑，Nested Loop 右广播 | typed_execution 与 resident 各专项；组合等值分发和安全计算键已接；Mark 全局 NULL 域及非等值回退保持，代价规则仍待演进 |
| 排名及聚合窗口 | expressions/windowExpressions.scala | v7–11 完整分区与无偏移累计，v18 同spec共用native Window；有 PARTITION BY 组合 Hash，无键 Gather | resident window/rank/cumulative；同 spec 共用原生 Window，ROWS 移动帧按已登记边界执行；v32已接窗口多参数COUNT；纯排名spec允许已有类型的偏移/GROUPS/EXCLUDE帧，见[记录](../work-items/ranking-and-distinct.md)；v48聚合GROUPS/EXCLUDE已接[帧契约](../reference/sql-foundations.md#groups-exclusion-v48)，整数/DECIMAL RANGE偏移已接v55，FLOAT/DOUBLE已接v56，DATE/TIMESTAMP的INTERVAL偏移已接v59，TIME已接v60，TIMESTAMPTZ纯微秒已接v62，其月/日及消费者需求域继续补齐，窗口FILTER已沿[类型化CASE与按帧求值](../reference/sql-foundations.md#window-filter-case)开放PG兼容增量，窗口DISTINCT仍拒绝 |
| 交叉空帧 / EXCLUDE TIES | 历史取证 DuckDB 1.4.3 EvaluateSubFrames；既有原生帧 | 排除前空域验证；COUNT 0、其他聚合与取值typed NULL；RANGE NULL peers保持正基数；排名/LAG/LEAD/NTILE不受帧掩码影响 | [契约](../reference/sql-foundations.md#empty-window-frame)；无新增wire版本 |
| TIME RANGE偏移（v60） | PG17.4 date.c in_range_time_interval | 只用微秒/无穷分量，月/日忽略；不回绕、0与24:00分开、精确极大偏移、升降序/NULL/EXCLUDE、取值/排名组合与参数 | [契约](../reference/sql-foundations.md#time-range-v60)；沿v59布局，有限需求域与TIMESTAMPTZ仍待补 |
| TIMESTAMPTZ纯微秒RANGE（v62） | PG17.4 timestamp.c in_range_timestamptz_interval / timestamptz_pl_interval_internal | 月/日均0的INTERVAL，微秒/正无穷、NULL/peer/EXCLUDE、参数与排名/取值/FILTER组合；保持时间点，避免Worker本地时区CAST | [契约](../reference/sql-foundations.md#instant-range-v62)；带月/日、复杂偏移与有限消费者仍待补，非一般时区函数支持 |
| 日期时间RANGE偏移（v59） | PG17.4 timestamp.c / nodeWindowAgg.c；历史取证 DuckDB 1.4.3 原生窗口 | 一键DATE/TIMESTAMP，月/日/微秒、混合分量、无穷偏移、参数重绑定、NULL/空帧/EXCLUDE及聚合/取值/排名组合；保留PG前向帧游标，按需value | [契约](../reference/sql-foundations.md#calendar-range-v59)；TIME见v60；有限LIMIT、复杂偏移与TIMESTAMPTZ月/日继续补齐；不是一般INTERVAL列支持 |
| 浮点RANGE偏移（v56） | PG17.4 float.c in_range；DuckDB原生窗口 | FLOAT/DOUBLE、升降序/peer/NaN/无穷/有限溢出、EXCLUDE；相等边界保留完整peers，含v55零偏移回归修正 | [契约](../reference/sql-foundations.md#floating-range-v56)，日期时间偏移见v59，完整消费者需求域继续补齐 |
| 精确数值RANGE偏移（v55） | PG17.4 in_range_int8_int8；DuckDB原生RANGE边界 | 一键整数/DECIMAL、精确越界与小数网格、升降序/NULL/空帧/EXCLUDE；聚合与取值/排名组合；非偏移边界可多键或无排序 | [契约](../reference/sql-foundations.md#exact-range-v55)，FLOAT/DOUBLE见v56，DATE/TIMESTAMP的INTERVAL偏移见v59，TIME见v60，TIMESTAMPTZ继续补齐 |
| NTILE（v54） | PG17.4 windowfuncs.c::window_ntile | INTEGER nullable；分区首次非NULL桶数初始化、完整行数分桶、后续参数不求值；帧独立，有限直链LIMIT有请求域保护 | [契约](../reference/sql-foundations.md#ntile-v54)，更一般消费者/条件求值域仍继续审计 |
| FIRST_VALUE / LAST_VALUE / NTH_VALUE | expressions/windowExpressions.scala (NthValue/First/Last)；PG windowfuncs.c | v49描述保留类型/NULL；v51可失败value只在所选帧行计算，NTH索引在当前行计算、NULL不访问value、非正数报错；既有帧及EXCLUDE保持 | [帧取值契约](../reference/sql-foundations.md#frame-values-v49)与[SQL 转换契约](../reference/sql-foundations.md)；NTILE另见v54；整数/DECIMAL RANGE偏移见v55，浮点见v56，DATE/TIMESTAMP日历偏移见v59，其他时间键和需求域继续补齐 |
| PERCENT_RANK / CUME_DIST | expressions/windowExpressions.scala (PercentRank/CumeDist) | v46非空DOUBLE，完整分区/peer、单行/无排序，独立及混合窗口 | [SQL 转换契约](../reference/sql-foundations.md)，帧敏感取值函数见下一行，NTILE另见v54 |
| LAG / LEAD | expressions/windowExpressions.scala (FrameLessOffsetWindowFunction) | v45类型化描述；v50可失败value/offset/default按目标行/当前行及越界需求执行，NULL offset和目标NULL分别保持；INTEGER动态偏移与同spec顺序，RESPECT NULLS；与Spark常量限制区分 | pg_window_prefix补同序无分区LIMIT的value/default及可失败动态offset需求；纯输入Filter、无分区同序有限前缀已补；受控纯输出依赖 Filter 与分区有限消费者见下文需求契约；可失败 Filter、未证明的排序/共享需求仍受限。pg_lazy_offset/pg_lag_lead、worker_local_plan跨chunk、协议旧版本门禁与保存图恢复，见[SQL 转换契约](../reference/sql-foundations.md)及[来源历史](../work-items/lag-lead.md) |
| 窗口聚合参数按选中行求值 | PG17.4 nodeWindowAgg.c；已有原生表达式与聚合函数 | 可失败参数先选帧及EXCLUDE，再求值；空帧不触发参数错误，选中行错误保留；REGR_COUNT全部参数先求值后判NULL；支持完整分区和简单无分区LIMIT前缀 | [契约](../reference/sql-foundations.md#window-aggregate-arguments)；Filter/分区有限消费者明确拒绝，状态溢出及一般需求域继续补齐；非性能/容量证明 |
| 比较 ANY / ALL | optimizer/subquery.scala；PG17.4 nodeSubplan.c | v47不相关单列六种比较，ALL以否定比较Mark后NOT；NULL/空/重复和完整右侧域保持 | [SQL 转换契约](../reference/sql-foundations.md)；一般关联Apply和多列量化仍待补 |
| 等值相关 DISTINCT ON 的 IN/ANY/ALL | 原排序选行关系、既有三值 Mark | 纯等值相关键，支持整数无损提升及整数/NUMERIC精确公共域，支持纯显式GROUP BY及COUNT/MIN/MAX/HAVING，先在相关域内选行，再比较选行结果；保留NULL、空集、多组及NOT IN语义 | [相关子查询契约](../reference/sql-foundations.md#comparison-correlated-exists)；未证明的类型组合、行数裁剪、全局无分组聚合/分组集/窗口/内部子链接及可失败RHS仍受控 |
| 纯等值相关 ORDER BY LIMIT/OFFSET | 既有ROW_NUMBER/RANK、Filter与标量/量化消费 | 固定边界、外部整数参数及已证明安全的控制表达式、ALL/NULL、仅OFFSET、WITH TIES；先DISTINCT/DISTINCT ON或分组/HAVING再切片，纯全局COUNT/MIN/MAX结果保留/删除，CTE与外层分组/ROLLUP；简单派生投影链在添加内部守卫前展开，保留CASE/COALESCE/布尔消费域 | [切片契约](../reference/sql-foundations.md#纯等值相关的-order-by-limitoffset)；行相关/可失败边界、可失败RHS等仍受控 |
| 外层分组后的 IN/ANY/ALL | 既有关系量化转换与组后Mark | 纯普通RHS、已保留选行的DISTINCT ON及显式分组RHS；SELECT/HAVING、ROLLUP、COALESCE键及当前层COUNT/MIN/MAX比较左值 | [消费域契约](../reference/sql-foundations.md#等值相关的分组多行量化关系)；相关字段须由分组键固定，仍保留RHS纯度与阶段检查 |
| 等值相关的分组多行 IN/ANY/ALL | 既有v66 truth-only Mark、GROUP BY与typed BOOLEAN组合 | 纯COUNT/MIN/MAX及HAVING，多列等值相关键、原有多组结果、NULL/空/重复，VARCHAR与精确DECIMAL(38,10)；组后ROLLUP与纯COALESCE键，聚合前后按消费域连接参数 | [分组量化契约](../reference/sql-foundations.md#等值相关的分组多行量化关系)；非等值、DISTINCT ON、分组集/行裁剪、内部子链接与可失败RHS仍受控 |
| 不相关EXISTS/NOT EXISTS InitPlan | PG17.4 subselect.c / nodeSubplan.c；既有Limit/COUNT关系 | 多列/NULL输入只按行存在判断，BOOLEAN NOT NULL；空/分组/HAVING/集合/原LIMIT/OFFSET及CTE保留；条件位置的可失败子图仍拒绝，待需求域 | [契约](../reference/sql-foundations.md#exists-initplan)；不代表一般 Apply 完成 |
| 相关全局聚合HAVING / EXISTS | PG17.4 nodeSubplan.c、planner.c degenerate grouping | 实际分组HAVING与空输入HAVING分别求值，NULL为拒绝；保留COUNT零值/标量NULL，纯全局聚合EXISTS即使空输入也有一行；外层ROLLUP空键同样处理 | [契约](../reference/sql-foundations.md#correlated-global-having)；限纯RHS等值相关，非一般Apply |
| 相关GROUP BY/HAVING标量与EXISTS | PG17.4 nodeSubplan.c；既有等值键分组/LEFT JOIN | 每个分组键由相关等号固定，纯Count/Min/Max与安全表达式；无行返回NULL/false，实际COUNT零值与MIN NULL不冒充缺组；保留NULL键与外层重复；外层固定键分组/HAVING/ROLLUP按组内常量与GROUPING守卫处理，WHERE/聚合参数保留逐行域 | [契约](../reference/sql-foundations.md#correlated-grouped-rows)；派生表/非递归CTE（含MATERIALIZED）支持输入字段作为内外关联键；外层计算列按同一字段刷新类型，右侧CASE/COALESCE计算列保留全源纯度证明；多行分组、分组集和可失败RHS继续补齐 |
| 标量、关联聚合、EXISTS/IN/NOT IN | optimizer/subquery.scala (PullupCorrelatedPredicates) | v13–15 有界转换；标量多行报错 | resident sql-continuation；一般 Apply/跨子节点表达式尚未开放 |
| 重复结果列名 | expressions/namedExpressions.scala (ExprId) | PG展示标签已与内部唯一名分开；同名输出按字段ID执行，Portal保留原标签 | [专项与契约](../reference/sql-semantics.md#duplicate-result-labels)；独立BoundPlan仅保留内部名称，v31多参数COUNT另见聚合项 |
| INTEGER/BIGINT generate_series（v63） | PG17.4 int.c/int8.c、FunctionScan；DuckDB1.4.3 range.cpp及原生ROW_NUMBER | 单FROM函数、固定字面量/外部整数参数及无损扩宽，含正负步长、包含端点、NULL零行、错误需求域和ordinality；沿Single关系组合/保存恢复 | [契约](../reference/sql-foundations.md#integer-series-v63)；受控单目标 SRF 及 seed 消费见下文和迁移契约；相关 LATERAL、多目标 SRF、ROWS FROM zip、未证明的复杂参数/其他类型及超过原生索引域仍受限 |
| 递归CTE / 其余集合返回函数 | PG17.4 RecursiveUnion/WorkTableScan、FunctionScan/ProjectSet；历史取证 DuckDB 1.4.3 原生核 | 递归工作表及其求值/恢复、其余SRF行扩张/zip与嵌套类型仍有缺口，不能据INTEGER生成器宣称全部SRF | [SQL 转换契约](../reference/sql-foundations.md#udf-contract-next)，后续兼容增量继续 |
| SQL 表达式 UDF | analysis/FunctionResolution.scala、analysis/SQLFunctionExpression.scala | 未开放一般注册契约；不能把 PG 任意 FuncExpr 直送 DuckDB | 已形成[源码对照和最小契约设计](../reference/sql-foundations.md#udf-contract-next)；受控 SQL 内联见下文，一般原生/Python UDF 未实现 |
| 原生 UDF | expressions/ScalaUDF.scala、analysis/FunctionRegistry.scala | 未开放 loader；目标是迁移相应契约到 C++ | 注册名/版本、入出类型、NULL、确定性、有错误执行及 Worker 分发待明确 |
| Python UDF | expressions/PythonUDF.scala；Spark SQL execution/python/ | 未实现 | 进程、数据交换、环境与生命周期影响须先核对设计职责 |
| 共享计算/物化 CTE | optimizer/InlineCTE.scala、ReplaceCTERefWithRepartition.scala；Spark SQL execution/ReuseExchangeAndSubquery.scala | 支持确定性多引用内联及显式 MATERIALIZED 不可变 SELECT 的共享根、Dataset/RDD/Stage 执行与受控消费；master 保留词法共享身份与 CASE/COALESCE/布尔需求；通用自动子计划复用未完成 | [CTE 契约](../reference/sql-foundations.md#cte-two-step-authorized)、[BoundPlan 契约](../reference/protocols/bound-plan.md)、[迁移证据](../work-items/adapter-semantic-migration.md) |
| 无时区DATE↔TIMESTAMP（v53） | PG17.4 date.c；历史取证 DuckDB 1.4.3 原生CAST | 日期补零时刻、时间戳取日期，NULL/微秒与范围检查；VALUES/CASE/COALESCE/集合公共类型贯通；时区转换仍未开放 | [契约](../reference/sql-foundations.md#temporal-casts-v53) |
| 标量按需基数（v58） | Limit 2、MIN/COUNT及受控typed scalar | VALUES与普通SELECT/WHERE/聚合/HAVING/窗口及关系组合；空/单/多行、NULL、CASE/COALESCE、独占投影LIMIT前缀与OFFSET、排序完整域；纯JOIN/分组/集合RHS。有限Filter行掩码仍门禁；条件 DECIMAL AVG 子集见契约 | [契约](../reference/sql-foundations.md#deferred-scalar-v58)；其他可失败RHS/单元格继续补齐 |
| VALUES输入/子查询单元格（v57） | 既有Scalar/Exists/Mark关系；原生CrossProduct/Projection | 零或一个完整输入，M×N行模板展开；安全MAX/MIN/COUNT、EXISTS、IN/ALL、空集/NULL、类型与缓存权限；可失败生产者/单元格仍门禁 | [契约](../reference/sql-foundations.md#input-values-v57)，LATERAL和完整需求域继续实施 |
| VALUES/常量关系（v52） | LocalRelation.scala；DuckDB LogicalExpressionGet | 零输入多行表达式袋、完整列定型、Single分区；独立VALUES/派生/JOIN/CTE/集合/窗口、混合来源常量Result及停PG恢复；v57已接安全单元格子查询参数；可失败生产者/单元格及LATERAL仍缺失 | [契约](../reference/sql-foundations.md#literal-relation-v52)；按实际表达式/类型范围，不代表所有SQL组合已完成 |
| 空关系/零来源图（v35） | plans/logical/LocalRelation.scala、optimizer/PropagateEmptyRelation.scala；PG Result恒假qual；DuckDB LogicalEmptyResult | 有类型零行叶、v35零端口/Task零输入、单分区与原DAG恢复；全局聚合初值保持；literal/VALUES见v52，完整空传播优化未实现 | [契约](../reference/sql-foundations.md#empty-relation-v35)；不把历史查询探测结果当作当前支持清单 |


<a id="remaining-types"></a>
## 剩余类型与组合边界

公共类型 19 种；HUGEINT/UHUGEINT、BIGNUM、BIT、INTERVAL、TIME_TZ、TIME_NS、TIMESTAMP_NS 及独立 TIMESTAMP_SEC/MS，LIST/ARRAY/STRUCT/MAP、UNION/VARIANT、ENUM 未作为完整公共列类型开放。TIMESTAMP_SEC/MS 按已有 TIMESTAMP 读取不等于独立精度类型；CHAR 不作为独立 bpchar 开放。具体前提见[类型设计](../design/types.md#4-为什么剩余类型暂不实现)。

子查询与量化比较按[公共参数域和需求契约](../reference/sql-foundations.md#公共参数域转换)准入。纯候选的非等值关联聚合、非固定分组、关系组合和每域切片不等于可提前计算任意失败生产者；未证明的混合绑定、一般 LATERAL、多列可空量化和复杂共享需求继续受限。

窗口支持已登记帧、类型和受控有限消费者，纯输入/输出 Filter 与分区前缀按独占、排序、总性及完整分区证明执行；共享 MATERIALIZED 不缩减生产域。其他排序、失败谓词及复杂多窗口不能由函数支持自动开放，详见[窗口消费契约](../reference/sql-foundations.md#窗口函数与有限消费者)。

参数化及嵌套切片沿 v67/v68 消费守卫和生成状态执行，基数、负 OFFSET、负 LIMIT 与实际需求分别保持；ProjectSet 的零步长初始化使用 v70 状态 4。守卫不是通用异常捕获，未证明的生产位置、聚合需求或共享域仍拒绝，见[延迟错误契约](../reference/sql-foundations.md#按需消费延迟错误与缓存)。

安全 SQL 表达式 UDF 仅限 PG 完成安全内联并保留 ACL/缓存依赖的白名单表达式；一般原生/Python UDF、UDAF、递归 CTE、多目标 SRF 与 ROWS FROM zip 未开放。受控单目标整数 generate_series 的种子和初始化边界见[序列契约](../reference/sql-foundations.md#整数序列与-projectset)。

### 原生 INSERT SELECT 接入

原生源查询与既有 StatementPlan INSERT target、终端表输出已接通实现；使用Task23组合能力，
原生计算图版本按实际算子保留。目标字段映射、NOT NULL验收、固定来源/目标与选中Attempt后提交
沿既有合同；原生INSERT已完成所选端到端验证。CLI普通SQL公共API已实现，入口切换仍待配置贯通。
范围、源码证据和验收缺口见[原生 INSERT SELECT](../work-items/native-insert-select.md)。

### 原生整数生成器迁移

Query22 / Composition14已接受限INTEGER/BIGINT generate_series、FROM ordinality与单目标ProjectSet的
显式seed阶段实现；实际流式图为格式16/Task24、完整Single闭合。已完成本批kernel/PG/分析、两Worker网络及所选旧交互验收，
不扩大旧多SRF/ROWS FROM zip、行相关LATERAL、嵌套生成器及其他类型范围。
细节与上游依据见[工作项](../work-items/native-generators.md)。

### 原生扫描配置（M5A）

原生编译可由入口注入固定来源分区callback，复用master既有max partition bytes、open cost、minimum partitions
与固定row-group扫描算法；纯值分区不使bridge依赖master。Task25传递原生文件行范围，实际图格式不变。
已完成本批CLI配置、原生扫描网络、共用helper/协议及所选PG交互验收，见[工作项](../work-items/native-source-scans.md)。
callback仅编译入口注入，metadata Analyzer默认无callback；本地RPC仍整文件下载/缓存，不外推带宽或生产多机收益。
Broadcast/JoinStrategy、RangeSort、原生AQE与CLI普通SQL默认切换不据此开放。

### 原生 Join 策略（M5B）

入口JoinStrategy已贯通原生编译：Shuffle/Auto保守Hash，BroadcastRight对普通等值INNER/LEFT/SEMI/ANTI
按显式probe/build角色执行；不合法形状解释为完整域fallback或明确拒绝，不能静默忽略选项。
直接同型公共宽键Hash使用实际format17/Task26，旧窗口/Distinct宽键保持原能力。
已完成本批CLI/两Worker网络、kernel/协议及所选PG交互验收，见[工作项](../work-items/native-join-strategies.md)。
right保留原SQL右侧身份；旧saved Single不重新推导新资格，Auto仍保守Hash，不代表CBO迁移。
自动成本广播、computed key、通用分布复用、RangeSort与原生AQE不据本批完成。


### 原生 Join 自适应规划（M5C）

终端普通Inner Hash Join已接既有coalesce与广播策略，严格实际图Inspector贯通候选及canonical复核。
已完成本批真实网络与调度/协议聚焦验收；能力快照在资源预留前过滤不兼容Worker。
原生倾斜拆分新增图格式18/Task27，复用单桶子集/Cartesian证明；本批实现及最新验收状态以
[原生AQE工作项](../work-items/native-adaptive-planning.md)为准。
不据此宣称下游窄链、全局聚合/窗口闭域或默认入口切换完成。
