# SQL 能力矩阵

持续补齐的当前缺口与任务边界见[SQL 基础清单](sql-foundations.md)。

本页是当前 SQL 支持范围和剩余缺口的唯一完整清单。未列出的签名、类型组合或语法不由相似能力自动开放；详细语义见[语义参考](../reference/sql-semantics.md)。验证结果按制品区分，累计正确性与完整回归边界见[开发进展](README.md#验证边界)。

当前公共类型 19 种，BoundPlan v4/v5、LocalPlan 最高 v69、Task v5、ExecutionPlan v12。Hash/Range 分发见[分布契约](../reference/sql-semantics.md#distribution)；单键属性沿用见[专项记录](../work-items/hash-distribution-satisfaction.md)。

可选 `cspark.native_planning` 路径单独限定为一个直接来源或最多 32 个直接来源的 INNER/LEFT/RIGHT/FULL Join 树、受限表达式/参数；有资格用Hash，其他准入条件用原生完整Gather，
及其上方 GROUP BY、plain COUNT/SUM/MIN/MAX/AVG、HAVING。具备状态合同的 COUNT、
数值 SUM/AVG 和固定宽度 MIN/MAX 在未证明组共同定位时使用 partial→Hash/Gather→final；
若普通分组键继承 INNER Join Hash 键，优先将完整聚合融合在 Join 消费 Stage，
省去第二次 Exchange 和状态拆分。其他聚合保留完整组
Hash 或全局 Gather，变长 MIN/MAX 首片不拆状态。SUM/AVG 输出需显式适配类型。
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
递归/相关CTE、lateral、DISTINCT ON仍未由原生路径开放。
实际覆盖见[查询组合记录](../work-items/native-query-composition.md)。
Native Query v10 接入常用排名 row_number/rank/dense_rank 和 ROWS 窗口 COUNT/SUM/MIN/MAX/AVG，
可组合 Join、分组后窗口、派生过滤、CTE 及排序切片。可证明分区键走 HashWindow，整分区到单桶后
由 DuckDB 本地排序/计算；无分区/未证明规格使用 Gather，不切分全局排名。
多规格切分受现有中间类型合同限制，必要时完整 Gather；SUM/AVG 仍需适配可交付输出类型。
Native Query v11 增加有序默认/无偏移 RANGE、带整数偏移 GROUPS、EXCLUDE 四模式及
percent_rank/cume_dist；有偏移 RANGE、窗口 DISTINCT/FILTER、lag/lead 仍未开放。
新语义实际图需格式9/Task15，旧窗口仍格式8/Task14，见[窗口记录](../work-items/native-window.md)
及[帧扩展](../work-items/native-window-frames.md)。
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
按完整组Hash或Gather执行。REGR_COUNT、多参数COUNT另行迁移。
采用DuckDB退化统计语义（如部分零方差CORR为NaN），不沿旧PG额外guard，见[聚合描述](../work-items/native-aggregate-expressions.md)。
Native Query v14接入GROUPING SETS/ROLLUP/CUBE与GROUPING，PG只展开集合与保存分组表达式位置，
公共Binder和计算由DuckDB承担。重复集合、显式空集与真实NULL按原生语义保留，
多集合/不完整集合/实际GROUPING图保留完整Single域，不误用普通partial；
沿已有Task18及LogicalAggregate codec，见[分组集合记录](../work-items/native-grouping-sets.md)。
该路径使用固定 DuckDB 2.0.0，融合完整聚合需格式 4/Task v10，
状态片段需 Task v9，完整分组 Hash 沿用 v8，
其他原生片段沿用 v6/v7，默认关闭，
不自动继承下表全部默认路径能力；完整准入和限制见[原生入口](../design/frontend.md#原生-query-入口)，
验收见[聚合记录](../work-items/pg-native-aggregate-gather.md)及
[分组 Hash 记录](../work-items/pg-native-grouped-hash.md)及
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)及
[Exchange 复用记录](../work-items/native-exchange-reuse.md)。

原生路径的 `on/off` 保持显式选择，不在拒绝或执行错误后自动回退；已知规划拒绝包含 phase/code/reason，
权限和固定来源错误保留各自边界。普通原生 PG EXPLAIN 已接只规划请求，复用授权和编译，
展示真实 Stage/Exchange 及策略原因，不创建 Query 或派发 Worker；Worker 能力仍在执行派发前检查。
CLI 原生 `--bound-plan` 也进入相同编译器。选定验证及未验证范围见
[原生规划诊断记录](../work-items/native-planning-diagnostics.md)。

## 支持范围与源码坐标

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；DuckDB v1.4.3；PG 17.4。未写完整路径的 Catalyst 源码入口位于其 `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/` 下。功能相似不表示 Spark 能力已完整迁移。类型与局部计算的目标默认基准为固定DuckDB，见[标准契约](../design/README.md#type-computation-contract)；PG已采用行为及其他差异在实现迁移前保持，逐项见[迁移评估](../reference/type-semantics-differences.md#semantic-baseline-migration)。本矩阵仍描述实际支持，不把目标当作已实现。

统一调用链：`src/frontend/pg/plan_adapter.c` → `pg_operator_graph.cpp` → BoundPlan/operator graph → master `planning/relational.cpp`、`graph_builder.hpp`、Dataset/RDD → LocalPlan codec/validation → Worker `local_plan.cpp` 原生绑定。新增可执行表达式须同时考虑版本提升、持久计划、发布前错误检查和部分/最终聚合片段。

| 能力 | Spark 源码入口 | 当前实现/边界 | 验证入口与限制 |
|---|---|---|---|
| NULL/范围/Outer估计与Join顺序 | statsEstimation/{Filter,Join}Estimation.scala；optimizer/CostBasedJoinReorder.scala | 整数/有限DATE域，NULL安全匹配，LEFT/RIGHT/FULL保留侧；opt-in 3～8关系左深子集DP | [契约](../design/data-description.md#estimation-and-join-order)与[记录](../work-items/optimizer-estimates-order.md)；不含直方图、一般非等值/semi/anti、bushy或CPU/I/O全成本搜索 |
| RBO/CBO/AQE 后续切片 | optimizer/RemoveRedundantSorts.scala、plans/logical/statsEstimation/{Join,Aggregate}Estimation.scala；SparkStrategies.JoinSelection；DynamicJoinSelection.scala | opt-in 相邻相同字段 Sort 清理及传输成本 Join 选择；普通 InnerJoin/分组估计；AQE 子规则开关和稀疏广播抑制 | [契约](../design/data-description.md#optimizer-rbo-cbo-aqe)与[本轮记录](../work-items/optimizer-rbo-cbo-aqe.md)；有界能力不等于完整 Spark CBO/AQE |
| 来源列统计与 Project/Filter 估计 | plans/logical/statsEstimation/ProjectEstimation.scala、FilterEstimation.scala、EstimationUtils.scala | 显式本地 Parquet 精确 NDV/NULL/变长宽度；别名与安全有界估计，缺失未知；默认仅 explain；opt-in 成本选择见上一行 | [契约](../design/data-description.md#来源统计与中间关系估计)与[验收](../work-items/source-statistics.md)；Join/Aggregate 增量见上一行；sketch 或统计持久化未实现 |
| 首个 RBO 规则切片 | optimizer/Optimizer.scala（CombineFilters、PushPredicateThroughJoin、ColumnPruning）、optimizer/joins.scala（ReorderJoin） | 单消费者安全 Filter 合并、InnerJoin 谓词下推、列需求传播和最多16叶关系的规则重排；四项默认开启，求值/共享/算子边界见[设计](../design/data-description.md#首个-rbo-规则切片)；不增加 SQL 准入或 CBO/AQE 能力 | bound_plan、typed_execution 新反例及现有 SQL/分布式场景；实际制品结果见[RBO 首片记录](../work-items/rbo-first-slice.md) |
| 相关标量改写职责迁移 | Spark 4.0.1 SubqueryExpression / DecorrelateInnerQuery | 根查询单关系及两个普通表显式INNER JOIN的投影消费、纯单关系 RHS、直接等值相关普通单列及受限全局COUNT（含单列DISTINCT）/MIN/MAX；有符号整数/BOOLEAN/VARCHAR 的绑定及候选。BoundPlan v6 保留关联，由 master 必须降低，其他形状沿原支持 | [公共契约](../reference/protocols/bound-plan.md#v6-相关标量语义)、[实施与证据](../work-items/adapter-master-boundary.md)、[外层Join增量](../work-items/adapter-join-boundary.md)、[聚合增量](../work-items/adapter-aggregate-boundary.md)；不代表全量去关联已迁移 |
| SMALLINT/INTEGER/BIGINT/DECIMAL/REAL/DOUBLE/BOOLEAN/DATE/VARCHAR | expressions/cast.scala、arithmetic.scala | 公共 DataType、typed expression、PG OID/typmod 与 Parquet；v21 SMALLINT[11/11与resident通过](../work-items/architecture-evolution.md#smallint-v21)，v22 REAL见[专项记录](../work-items/architecture-evolution.md#float32-v22)，DECIMAL ≤38 | typed_execution、pg_resident；继续补类型组合与精度错误 |
| UUID | 固定DuckDB原生UUID；Spark机制仍用于分布式执行 | LocalPlan v40、公共Uuid/PG OID2950、Parquet/native和已有键算子接入；一般文本CAST/生成函数/外部格式未开放 | [独立验收](../work-items/uuid-type.md)，验证结果与范围以记录为准 |
| TINYINT / UTINYINT / USMALLINT / UINTEGER / UBIGINT | 固定DuckDB原生整数值域 | LocalPlan v44、Catalog/Parquet/native；PG扫描明确拓宽为SMALLINT/SMALLINT/INTEGER/BIGINT/NUMERIC(20,0)，保留原来源类型；PG后续表达式按拓宽后的域计算 | [批量验收](../work-items/integer-types.md) |
| TIME / TIMESTAMPTZ | 固定DuckDB微秒TIME、UTC时间点 | 公共Time/TimestampTz、LocalPlan v43、PG OID1083/1184与native/Parquet；既有键操作和MIN/MAX；不保留原始偏移量/命名时区 | [批量聚焦记录](../work-items/temporal-types.md) |
| TIMESTAMP / PG timestamp | 固定DuckDB微秒、无时区语义 | 公共Timestamp/LocalPlan v42、Parquet/native、PG OID1114；既有键操作、MIN/MAX及协议参数/结果；其他精度、时间函数族及外部格式未开放；带时区独立见上行 | [本轮聚焦记录](../work-items/timestamp-type.md) |
| BLOB / PG bytea | 固定DuckDB原生BLOB；分布式机制保持现有Spark方向 | 公共Blob/LocalPlan v41、Parquet/native、PG OID17参数/结果与既有键操作；一般CAST/二进制函数/外部格式未开放 | [聚焦验收7/7](../work-items/blob-type.md)，不作为全仓通过 |
| INTERVAL/TIMETZ/其他时间精度 | expressions/cast.scala | 尚未作为本批公共类型开放 | 每种贯通来源、schema、wire、native、结果描述、NULL/范围；不只加 enum |
| ARRAY/MAP/STRUCT | expressions/collectionOperations.scala | 未开放 | 需嵌套 schema、编解码、结果协议契约，另定完整批次 |
| 布尔真值测试 | parser/AstBuilder.scala (visitPredicated) | IS [NOT] TRUE/FALSE/UNKNOWN，复用v26 NULL安全比较及NULL检查 | resident boolean-tests；完整真值表、六种错误参数、准备参数、Describe及权限 |
| NULL安全比较 | expressions/predicates.scala (EqualNullSafe) | v26 IS DISTINCT FROM / IS NOT DISTINCT FROM，BOOLEAN NOT NULL、原生比较 | local_plan、worker_local_plan、resident null-safe-equality；NULL/重复、参数、函数ACL及组合；同型直接列NULL安全键已接既有Hash/Broadcast；已有安全计算/扩宽CAST键通过私有Project接入；复合分发键已接，仍保留可失败键移动门禁 |
| 行内GREATEST/LEAST | expressions/arithmetic.scala (Greatest/Least) | v29忽略NULL、全NULL返回NULL；PG单参数形式保留，公共类型显式转换 | local_plan、worker_local_plan、resident extrema；全NULL/混合类型/NaN、GROUP/Join/窗口/TopK、错误/权限 |
| NULLIF | expressions/nullExpressions.scala (NullIf) | v28固定内置2参数，第一自有类型返回、nullable=true；比较沿已有数值域 | worker_local_plan、local_plan、resident null-if；混合宽度/NULL、兄弟输出有效位、组合、参数/权限；非通用With/UDF |
| 四则、CAST、CASE/COALESCE、ABS/ROUND | expressions/arithmetic.scala、conditionalExpressions.scala | 已有白名单与有检查转换；恢复PG消去的显式整数CAST，根查询与无外层相关引用的嵌套分组域同步，含JOIN/USING/外连接；GROUPING SETS/ROLLUP/CUBE重建实际CAST/非CAST域及GROUPING引用；外层相关重定型CAST仍有限制，见[缺口清单](sql-foundations.md)；浮点 ROUND 保留 PG ties-even | local_plan、typed_execution、resident 数值专项 |
| 大小写、长度、裁剪、替换、查找、反转、左右截取 | expressions/stringExpressions.scala | 本批 LocalPlan v16；12 个新增函数已通过本批聚焦/真实 resident 验证 | worker_local_plan、resident text-functions；组合 GROUP/DISTINCT/COUNT/SUM/SORT/JOIN |
| 带分隔符文本连接CONCAT_WS | expressions/stringExpressions.scala (ConcatWs) | v30文本参数、NULL分隔符/跳过NULL内容、空串与仅分隔符；managed PG精确单参数重载 | worker_local_plan、local_plan、resident concat-ws；GROUP/Join/窗口/TopK、NULL分隔符错误与两个签名ACL；数组和通用转文本仍拒绝 |
| 文本重复REPEAT | expressions/stringExpressions.scala (StringRepeat)、UTF8String.java | v36文本/INTEGER、严格NULL、负次数空串、PG字节上限检查，原生执行 | [契约](../reference/sql-semantics.md#text-repeat-v36)；local_plan/worker_local_plan、resident text-repeat：5000行跨chunk、Unicode/重复/NULL、动态参数/ACL及聚合窗口/共享CTE组合；ARRAY/BINARY未开放 |
| 文本填充LPAD/RPAD | expressions/stringExpressions.scala、UTF8String.java | v27文本2/3参数，Unicode码点/NULL/空填充/负长度与有界分配；BINARY未开放 | worker_local_plan、resident text-padding；GROUP/COUNT DISTINCT/Join/Window/TopK与权限 |
| 正则、分割、连接数组、格式化 | expressions/regexpExpressions.scala、stringExpressions.scala | 尚未开放 | 先核对 PG/Spark/DuckDB Unicode、正则语法及 NULL 差异 |
| 数学/日期提取、时间戳运算 | expressions/mathExpressions.scala、datetimeExpressions.scala | 白名单外拒绝；DATE按天运算及v25九字段EXTRACT、DATE_PART(text,date)别名已接 | v20 FLOOR/CEIL/CEILING/TRUNC/SIGN/MOD与%[聚焦与resident通过](../work-items/architecture-evolution.md#numeric-functions-v20)；v25 DATE提取[聚焦与resident通过](../work-items/architecture-evolution.md#date-extract-v25)；其他数学/日期分域补齐，保留溢出/时区/非有限值反例 |
| SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP/VAR_SAMP/VAR_POP/STDDEV_POP | expressions/aggregate/ | 已接 partial/merge 或完整组；精度和空组有既定契约 | typed_execution、resident；继续多表达式组合 |
| COUNT普通/去重单参及多参数 | expressions/aggregate/Count.scala、optimizer/RewriteDistinctAggregates.scala | 完整组原生 distinct | v17 已接 SUM/AVG/MIN/MAX DISTINCT 与多个单参数 distinct 域；[本批聚焦及resident通过](../work-items/architecture-evolution.md#distinct-aggregates-v17)；v23四种统计单参数DISTINCT已闭环；v31多参数COUNT沿完整组已实现，v32已接窗口普通多参数，普通多参数已沿多键partial-merge，DISTINCT保持完整组；见[参数向量](../reference/sql-foundations.md#multi-count-v31)及[窗口契约](../reference/sql-foundations.md#window-multi-count-v32)；聚合 FILTER 已通过[本批验收](../work-items/architecture-evolution.md#aggregate-filter-case) |
| COVAR_SAMP/COVAR_POP | expressions/aggregate/Covariance.scala | v33两个DOUBLE参数、成对NULL排除、nullable DOUBLE；普通/去重/FILTER完整组及已有窗口 | [契约](../reference/sql-semantics.md#covariance-v33)；独立公式、跨chunk、参数/权限/空组验证；多字段统计merge、回归族待补；CORR见下一项 |
| REGR_AVGX/REGR_AVGY | expressions/aggregate/linearRegression.scala (成对非NULL→Average) | v37双DOUBLE参数/nullable DOUBLE，完整组及现有窗口；DISTINCT保留PG整对域，FILTER保护两边 | [契约](../reference/sql-foundations.md#regression-means-v37)；Worker5000行独立AVG公式及真实resident regression-means；统计partial/merge及其他回归族待补 |
| 聚合输入求值与PG预排序 | PG17.4 planner.c::adjust_group_pathkeys_for_groupagg；既有COUNT/Filter/Distinct | 业务PG初始规划不把DISTINCT参数提前移出自有NULL/FILTER域；普通/去重与其他聚合、ROLLUP、JOIN、UNION及SQL Sort/Limit组合保持；会话原GUC成功/异常恢复 | [契约](../reference/sql-foundations.md#aggregate-input-evaluation)及[证据](../work-items/sql-foundations.md)；用户MATERIALIZED计算仍验收，旧含提前投影图需原SQL重编译 |
| REGR_COUNT（v61） | expressions/aggregate/linearRegression.scala；PG17.4 execExpr.c/nodeWindowAgg.c | 原DOUBLE与OID保留，以参数对守卫接入Count，先求两参数后判NULL；普通/去重/FILTER/窗口及关联空结果0，原COUNT契约保持；partial/merge和完整DISTINCT域沿用 | [契约](../reference/sql-foundations.md#regr-count)及[证据](../work-items/sql-foundations.md)；原专项20条组合/ACL，v61另验NULL错误、保存恢复；早期已丢REGR身份的旧Count wire需重新编译 |
| CORR | expressions/aggregate/Corr.scala | v34两个DOUBLE参数、成对NULL排除、nullable DOUBLE，完整组及既有窗口；单对/零方差按PG返回NULL | [契约](../reference/sql-semantics.md#correlation-v34)；独立±1、零方差/空/NULL、跨chunk/权限/错误；多字段merge与回归族待补 |
| 多键GROUP BY普通partial/merge | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala | 保留全部键前缀与G个键偏移，组合私有键Hash后按完整键合并；支持既有标量状态，complete-only保持 | [契约](../reference/sql-semantics.md#multi-group-partial-merge)；双Worker20条与原始Q3/Q18/Q42/Q52严格子集通过，最终范围见记录 |
| GROUP BY/ROLLUP/CUBE/GROUPING SETS/GROUPING | analysis/Analyzer.scala (ResolveGroupingAnalytics)、expressions/grouping.scala | v12 显式分组集，逐 set Hash/空总计 partial-merge 后袋 Union；PG合并的重定型键按实际域重新绑定，普通GROUPING经合法性检查后为0；预算不足回退完整 Gather | 分组空输入、重复集、真实 NULL 与合成 NULL 已有专项；分组集分发见当前 Shuffle 记录；通用 Expand/统计状态优化未迁移 |
| GROUP 聚合 FILTER、布尔/统计聚合 | expressions/aggregate/ | 现有聚合 FILTER 通过 typed CASE 降低，聚焦及resident专项通过；BOOL_AND/EVERY、BOOL_OR按Spark降低为MIN/MAX，[聚焦及resident通过](../work-items/architecture-evolution.md#boolean-aggregates) | FILTER保留组域和错误分支验证通过；v23统计扩展[聚焦7/7与resident通过](../work-items/architecture-evolution.md#statistical-aggregates-v23)；v33已接双参数协方差；其他多参数统计待补 |
| DISTINCT、UNION、INTERSECT/EXCEPT ALL/DISTINCT | optimizer/Optimizer.scala (ReplaceDistinctWithAggregate)、ReplaceOperators.scala | 纯分组/整行DISTINCT已接分区去重后完整键merge；集合操作已按完整行组合 Hash 后执行完整等价类 | [预去重契约](../reference/sql-semantics.md#partition-local-distinct)；resident local-distinct及set-operations，聚合DISTINCT仍完整组 |
| DISTINCT ON | PG 17.4 nodeUnique.c；已有 WindowRowNumber/Filter/Project | 按 Unique 键与输入排序选完整首行，NULL 同域；无排序/并列不承诺稳定选择；私有字段受10000列预算约束 | resident distinct-on/完整resident；隐藏键/列序、重复、组合、Describe/参数/权限，见[记录](../work-items/ranking-and-distinct.md) |
| 全局 Sort、Limit/Offset | plans/physical/partitioning.scala；Spark SQL execution/SortExec.scala | v24直接有限Sort→Limit增加LocalTopK候选；末端完整 Sort 已接 Range Shuffle/分区排序/有序交付；有限 TopK 仍 Gather 候选 | [聚焦10/10与resident通过](../work-items/architecture-evolution.md#local-top-k-v24)；仅末端 Sort 可后接 Project/Filter；一般内部范围/顺序满足、采样/倾斜边界待补 |
| 安全计算Join键/扩宽CAST | planning/patterns.scala；execution/exchange/ShuffleExchangeExec.scala | 现有Project准备私有键后沿Hash/Broadcast，保留字段身份/公开Schema；整个谓词须通过既有安全门禁 | bound_plan、typed_execution、resident computed-join；幂等/关闭优化器、别名ID、NULL/重复/空输入、保留可失败fallback |
| JOIN USING / NATURAL | PG 17.4 parse_clause.c、optimizer/util/var.c | 已有类型内的 INNER/LEFT/RIGHT/FULL；保留 PG 合并列/列序/共同类型/FULL COALESCE，派生定型后重解 Join 隐式转换；无新节点或协议 | resident join-using/完整 resident；NULL/重复/空、列序/别名、除法/AVG/显式CAST、Describe/参数/列权限，见[交付记录](../work-items/join-using-natural.md) |
| Inner/Outer/Anti/Semi/Mark、非等值 Nested Loop | expressions/predicates.scala；Spark SQL execution/joins/ | 有界已实现，Mark 保留三值逻辑，Nested Loop 右广播 | typed_execution 与 resident 各专项；组合等值分发和安全计算键已接；Mark 全局 NULL 域及非等值回退保持，代价规则仍待演进 |
| 排名及聚合窗口 | expressions/windowExpressions.scala | v7–11 完整分区与无偏移累计，v18 同spec共用native Window；有 PARTITION BY 组合 Hash，无键 Gather | resident window/rank/cumulative；v18 同 spec 排名+聚合[聚焦7/7与resident通过](../work-items/architecture-evolution.md#mixed-window-v18)；v19 ROWS移动帧[聚焦7/7与合并resident通过](../work-items/architecture-evolution.md#rows-frame-v19)；v32已接窗口多参数COUNT；纯排名spec允许已有类型的偏移/GROUPS/EXCLUDE帧，见[记录](../work-items/ranking-and-distinct.md)；v48聚合GROUPS/EXCLUDE已接[帧契约](../reference/sql-foundations.md#groups-exclusion-v48)，整数/DECIMAL RANGE偏移已接v55，FLOAT/DOUBLE已接v56，DATE/TIMESTAMP的INTERVAL偏移已接v59，TIME已接v60，TIMESTAMPTZ纯微秒已接v62，其月/日及消费者需求域继续补齐，窗口FILTER已沿[类型化CASE与按帧求值](../reference/sql-foundations.md#window-filter-case)开放PG兼容增量，窗口DISTINCT仍拒绝 |
| 交叉空帧 / EXCLUDE TIES | 固定DuckDB1.4.3 EvaluateSubFrames；既有原生帧 | 排除前空域验证；COUNT 0、其他聚合与取值typed NULL；RANGE NULL peers保持正基数；排名/LAG/LEAD/NTILE不受帧掩码影响 | [契约](../reference/sql-foundations.md#empty-window-frame)及[本批证据](../work-items/sql-foundations.md)；无新增wire版本 |
| TIME RANGE偏移（v60） | PG17.4 date.c in_range_time_interval | 只用微秒/无穷分量，月/日忽略；不回绕、0与24:00分开、精确极大偏移、升降序/NULL/EXCLUDE、取值/排名组合与参数 | [契约](../reference/sql-foundations.md#time-range-v60)与[本批证据](../work-items/sql-foundations.md)；沿v59布局，有限需求域与TIMESTAMPTZ仍待补 |
| TIMESTAMPTZ纯微秒RANGE（v62） | PG17.4 timestamp.c in_range_timestamptz_interval / timestamptz_pl_interval_internal | 月/日均0的INTERVAL，微秒/正无穷、NULL/peer/EXCLUDE、参数与排名/取值/FILTER组合；保持时间点，避免Worker本地时区CAST | [契约](../reference/sql-foundations.md#instant-range-v62)与[本批证据](../work-items/sql-foundations.md#instant-range-c14)；带月/日、复杂偏移与有限消费者仍待补，非一般时区函数支持 |
| 日期时间RANGE偏移（v59） | PG17.4 timestamp.c / nodeWindowAgg.c；DuckDB1.4.3原生窗口 | 一键DATE/TIMESTAMP，月/日/微秒、混合分量、无穷偏移、参数重绑定、NULL/空帧/EXCLUDE及聚合/取值/排名组合；保留PG前向帧游标，按需value | [契约](../reference/sql-foundations.md#calendar-range-v59)与[证据](../work-items/sql-foundations.md)；TIME见v60；有限LIMIT、复杂偏移与TIMESTAMPTZ月/日继续补齐；不是一般INTERVAL列支持 |
| 浮点RANGE偏移（v56） | PG17.4 float.c in_range；DuckDB原生窗口 | FLOAT/DOUBLE、升降序/peer/NaN/无穷/有限溢出、EXCLUDE；相等边界保留完整peers，含v55零偏移回归修正 | [契约](../reference/sql-foundations.md#floating-range-v56)与[本轮证据](../work-items/sql-foundations.md)，日期时间偏移见v59，完整消费者需求域继续补齐 |
| 精确数值RANGE偏移（v55） | PG17.4 in_range_int8_int8；DuckDB原生RANGE边界 | 一键整数/DECIMAL、精确越界与小数网格、升降序/NULL/空帧/EXCLUDE；聚合与取值/排名组合；非偏移边界可多键或无排序 | [契约](../reference/sql-foundations.md#exact-range-v55)与[本批证据](../work-items/sql-foundations.md)，FLOAT/DOUBLE见v56，DATE/TIMESTAMP的INTERVAL偏移见v59，TIME见v60，TIMESTAMPTZ继续补齐 |
| NTILE（v54） | PG17.4 windowfuncs.c::window_ntile | INTEGER nullable；分区首次非NULL桶数初始化、完整行数分桶、后续参数不求值；帧独立，有限直链LIMIT有请求域保护 | [契约](../reference/sql-foundations.md#ntile-v54)与[本轮证据](../work-items/sql-foundations.md)，更一般消费者/条件求值域仍继续审计 |
| FIRST_VALUE / LAST_VALUE / NTH_VALUE | expressions/windowExpressions.scala (NthValue/First/Last)；PG windowfuncs.c | v49描述保留类型/NULL；v51可失败value只在所选帧行计算，NTH索引在当前行计算、NULL不访问value、非正数报错；既有帧及EXCLUDE保持 | [帧取值契约](../reference/sql-foundations.md#frame-values-v49)与[本任务证据](../work-items/sql-foundations.md)；NTILE另见v54；整数/DECIMAL RANGE偏移见v55，浮点见v56，DATE/TIMESTAMP日历偏移见v59，其他时间键和需求域继续补齐 |
| PERCENT_RANK / CUME_DIST | expressions/windowExpressions.scala (PercentRank/CumeDist) | v46非空DOUBLE，完整分区/peer、单行/无排序，独立及混合窗口 | [本任务证据](../work-items/sql-foundations.md)，帧敏感取值函数见下一行，NTILE另见v54 |
| LAG / LEAD | expressions/windowExpressions.scala (FrameLessOffsetWindowFunction) | v45类型化描述；v50可失败value/offset/default按目标行/当前行及越界需求执行，NULL offset和目标NULL分别保持；INTEGER动态偏移与同spec顺序，RESPECT NULLS；与Spark常量限制区分 | pg_window_prefix补同序无分区LIMIT的value/default及可失败动态offset需求；纯输入Filter、无分区同序有限前缀已补；输出依赖/可失败Filter及分区有限消费者仍有缺口。pg_lazy_offset/pg_lag_lead、worker_local_plan跨chunk、协议旧版本门禁与保存图恢复，见[当前证据](../work-items/sql-foundations.md)及[来源历史](../work-items/lag-lead.md) |
| 窗口聚合参数按选中行求值 | PG17.4 nodeWindowAgg.c；已有原生表达式与聚合函数 | 可失败参数先选帧及EXCLUDE，再求值；空帧不触发参数错误，选中行错误保留；REGR_COUNT全部参数先求值后判NULL；支持完整分区和简单无分区LIMIT前缀 | [契约](../reference/sql-foundations.md#window-aggregate-arguments)及[证据](../work-items/sql-foundations.md)；Filter/分区有限消费者明确拒绝，状态溢出及一般需求域继续补齐；非性能/容量证明 |
| 比较 ANY / ALL | optimizer/subquery.scala；PG17.4 nodeSubplan.c | v47不相关单列六种比较，ALL以否定比较Mark后NOT；NULL/空/重复和完整右侧域保持 | [本任务证据](../work-items/sql-foundations.md)；一般关联Apply和多列量化仍待补 |
| 等值相关 DISTINCT ON 的 IN/ANY/ALL | 原排序选行关系、既有三值 Mark | 纯等值相关键，支持整数无损提升及整数/NUMERIC精确公共域，支持纯显式GROUP BY及COUNT/MIN/MAX/HAVING，先在相关域内选行，再比较选行结果；保留NULL、空集、多组及NOT IN语义 | [相关子查询契约](../reference/sql-foundations.md#comparison-correlated-exists)；未证明的类型组合、行数裁剪、全局无分组聚合/分组集/窗口/内部子链接及可失败RHS仍受控 |
| 纯等值相关 ORDER BY LIMIT/OFFSET | 既有ROW_NUMBER/RANK、Filter与标量/量化消费 | 固定边界、外部整数参数及已证明安全的控制表达式、ALL/NULL、仅OFFSET、WITH TIES；先DISTINCT/DISTINCT ON或分组/HAVING再切片，纯全局COUNT/MIN/MAX结果保留/删除，CTE与外层分组/ROLLUP；简单派生投影链在添加内部守卫前展开，保留CASE/COALESCE/布尔消费域 | [切片契约](../reference/sql-foundations.md#纯等值相关的-order-by-limitoffset)；行相关/可失败边界、可失败RHS等仍受控 |
| 外层分组后的 IN/ANY/ALL | 既有关系量化转换与组后Mark | 纯普通RHS、已保留选行的DISTINCT ON及显式分组RHS；SELECT/HAVING、ROLLUP、COALESCE键及当前层COUNT/MIN/MAX比较左值 | [消费域契约](../reference/sql-foundations.md#等值相关的分组多行量化关系)；相关字段须由分组键固定，仍保留RHS纯度与阶段检查 |
| 等值相关的分组多行 IN/ANY/ALL | 既有v66 truth-only Mark、GROUP BY与typed BOOLEAN组合 | 纯COUNT/MIN/MAX及HAVING，多列等值相关键、原有多组结果、NULL/空/重复，VARCHAR与精确DECIMAL(38,10)；组后ROLLUP与纯COALESCE键，聚合前后按消费域连接参数 | [分组量化契约](../reference/sql-foundations.md#等值相关的分组多行量化关系)；非等值、DISTINCT ON、分组集/行裁剪、内部子链接与可失败RHS仍受控 |
| 不相关EXISTS/NOT EXISTS InitPlan | PG17.4 subselect.c / nodeSubplan.c；既有Limit/COUNT关系 | 多列/NULL输入只按行存在判断，BOOLEAN NOT NULL；空/分组/HAVING/集合/原LIMIT/OFFSET及CTE保留；条件位置的可失败子图仍拒绝，待需求域 | [契约](../reference/sql-foundations.md#exists-initplan)与[本任务证据](../work-items/sql-foundations.md)；37条专项及停PG保存DAG恢复，不代表一般Apply完成 |
| 相关全局聚合HAVING / EXISTS | PG17.4 nodeSubplan.c、planner.c degenerate grouping | 实际分组HAVING与空输入HAVING分别求值，NULL为拒绝；保留COUNT零值/标量NULL，纯全局聚合EXISTS即使空输入也有一行；外层ROLLUP空键同样处理 | [契约](../reference/sql-foundations.md#correlated-global-having)；限纯RHS等值相关，非一般Apply |
| 相关GROUP BY/HAVING标量与EXISTS | PG17.4 nodeSubplan.c；既有等值键分组/LEFT JOIN | 每个分组键由相关等号固定，纯Count/Min/Max与安全表达式；无行返回NULL/false，实际COUNT零值与MIN NULL不冒充缺组；保留NULL键与外层重复；外层固定键分组/HAVING/ROLLUP按组内常量与GROUPING守卫处理，WHERE/聚合参数保留逐行域 | [契约](../reference/sql-foundations.md#correlated-grouped-rows)；派生表/非递归CTE（含MATERIALIZED）支持输入字段作为内外关联键；外层计算列按同一字段刷新类型，右侧CASE/COALESCE计算列保留全源纯度证明；多行分组、分组集和可失败RHS继续补齐 |
| 标量、关联聚合、EXISTS/IN/NOT IN | optimizer/subquery.scala (PullupCorrelatedPredicates) | v13–15 有界转换；标量多行报错 | resident sql-continuation；一般 Apply/跨子节点表达式尚未开放 |
| 重复结果列名 | expressions/namedExpressions.scala (ExprId) | PG展示标签已与内部唯一名分开；同名输出按字段ID执行，Portal保留原标签 | [专项与契约](../reference/sql-semantics.md#duplicate-result-labels)；独立BoundPlan仅保留内部名称，v31多参数COUNT另见聚合项 |
| INTEGER/BIGINT generate_series（v63） | PG17.4 int.c/int8.c、FunctionScan；DuckDB1.4.3 range.cpp及原生ROW_NUMBER | 单FROM函数、固定字面量/外部整数参数及无损扩宽，含正负步长、包含端点、NULL零行、错误需求域和ordinality；沿Single关系组合/保存恢复 | [契约](../reference/sql-foundations.md#integer-series-v63)及[H2证据](../work-items/sql-foundations.md#integer-series-h2)；相关LATERAL、目标SRF、ROWS FROM zip、复杂参数/其他类型、超过原生索引域仍未开放 |
| 递归CTE / 其余集合返回函数 | PG17.4 RecursiveUnion/WorkTableScan、FunctionScan/ProjectSet；DuckDB1.4.3原生核 | 递归工作表及其求值/恢复、其余SRF行扩张/zip与嵌套类型仍有缺口，不能据INTEGER生成器宣称全部SRF | [H1源码评估、真实拒绝证据及最小路径](../work-items/sql-foundations.md#extension-assessment)，后续兼容增量继续 |
| SQL 表达式 UDF | analysis/FunctionResolution.scala、analysis/SQLFunctionExpression.scala | 未开放一般注册契约；不能把 PG 任意 FuncExpr 直送 DuckDB | 已形成[源码对照和最小契约设计](../reference/sql-foundations.md#udf-contract-next)，[PG inline前门禁已复现](../work-items/architecture-evolution.md#sql-udf-admission)，运行时尚未实现 |
| 原生 UDF | expressions/ScalaUDF.scala、analysis/FunctionRegistry.scala | 未开放 loader；目标是迁移相应契约到 C++ | 注册名/版本、入出类型、NULL、确定性、有错误执行及 Worker 分发待明确 |
| Python UDF | expressions/PythonUDF.scala；Spark SQL execution/python/ | 未实现 | 进程、数据交换、环境与生命周期影响须先核对设计职责 |
| 共享计算/物化 CTE | optimizer/InlineCTE.scala、ReplaceCTERefWithRepartition.scala；Spark SQL execution/ReuseExchangeAndSubquery.scala | 用户已解除暂缓，授权两步实现；第一步确定性多引用内联已实现并有专项证据，第二步已贯通显式MATERIALIZED不可变SELECT→v5共享根→Dataset/RDD/Stage与恢复；单引用简单含子链接投影在添加消费守卫前展开，保持CASE/COALESCE/布尔需求；默认多引用仍按既有规则，通用自动子计划复用未完成 | [授权方案](../reference/sql-foundations.md#cte-two-step-authorized)；[SQL贯通证据](../work-items/architecture-evolution.md#cte-materialized-sql)：24条SQL及停PG后的三种保存DAG恢复，该切片原始20条当时13正确/4超时/3空关系门禁；后续v35及v37收尾已补齐其累计正确证据，见[收尾记录](../work-items/architecture-evolution.md#regression-means-v37) |
| 无时区DATE↔TIMESTAMP（v53） | PG17.4 date.c；DuckDB1.4.3原生CAST | 日期补零时刻、时间戳取日期，NULL/微秒与范围检查；VALUES/CASE/COALESCE/集合公共类型贯通；时区转换仍未开放 | [契约](../reference/sql-foundations.md#temporal-casts-v53)及[本轮证据](../work-items/sql-foundations.md) |
| 标量按需基数（v58） | Limit 2、MIN/COUNT及受控typed scalar | VALUES与普通SELECT/WHERE/聚合/HAVING/窗口及关系组合；空/单/多行、NULL、CASE/COALESCE、独占投影LIMIT前缀与OFFSET、排序完整域；纯JOIN/分组/集合RHS。有限Filter行掩码仍门禁；条件 DECIMAL AVG 子集见契约 | [契约](../reference/sql-foundations.md#deferred-scalar-v58)与[证据](../work-items/sql-foundations.md)；其他可失败RHS/单元格继续补齐 |
| VALUES输入/子查询单元格（v57） | 既有Scalar/Exists/Mark关系；原生CrossProduct/Projection | 零或一个完整输入，M×N行模板展开；安全MAX/MIN/COUNT、EXISTS、IN/ALL、空集/NULL、类型与缓存权限；可失败生产者/单元格仍门禁 | [契约](../reference/sql-foundations.md#input-values-v57)与[本轮证据](../work-items/sql-foundations.md)，LATERAL和完整需求域继续实施 |
| VALUES/常量关系（v52） | LocalRelation.scala；DuckDB LogicalExpressionGet | 零输入多行表达式袋、完整列定型、Single分区；独立VALUES/派生/JOIN/CTE/集合/窗口、混合来源常量Result及停PG恢复；v57已接安全单元格子查询参数；可失败生产者/单元格及LATERAL仍缺失 | [契约](../reference/sql-foundations.md#literal-relation-v52)与[证据](../work-items/sql-foundations.md)；按实际表达式/类型范围，不代表所有SQL组合已完成 |
| 空关系/零来源图（v35） | plans/logical/LocalRelation.scala、optimizer/PropagateEmptyRelation.scala；PG Result恒假qual；DuckDB LogicalEmptyResult | 有类型零行叶、v35零端口/Task零输入、单分区与原DAG恢复；全局聚合初值保持；literal/VALUES见v52，完整空传播优化未实现 | [契约](../reference/sql-foundations.md#empty-relation-v35)；[验收](../work-items/architecture-evolution.md#empty-relation-v35)，Q4/Q11/Q74门禁已推进，默认与延长结果分开 |


<a id="remaining-types"></a>
## 剩余DuckDB类型与阻塞

截至本批整数接入，公共类型19种；完整逻辑/物理枚举见[固定版本清单](../work-items/duckdb-type-compute-source-review.md)。当前Parquet路径的`runs/integer-types-validation/remaining-types-probe.json`（当前工作区未保留）区分“值能读取”和“原生类型能跨输入/Shuffle/结果保持”；不是所有类型都能靠追加enum完成。

当前暂缓：HUGEINT/UHUGEINT、BIGNUM、BIT、INTERVAL、TIME_TZ、TIME_NS、TIMESTAMP_NS及独立TIMESTAMP_SEC/MS，LIST/ARRAY/STRUCT/MAP、UNION/VARIANT、ENUM；CHAR不作为独立bpchar能力开放。逐项“为什么暂缓、重新启动前须补什么”统一见[类型设计中的暂缓决策](../design/types.md#4-为什么剩余类型暂不实现)。SQLNULL等绑定/内部类型不作为待补业务列。

当前类型结论：5种窄/无符号整数已接通，公共类型19种，整数准入最低v44、当前LocalPlan最高v69。TIMESTAMP_SEC/MS可按已有TIMESTAMP读取，不等于独立精度类型；其他类型依赖按[类型设计](../design/types.md)逐项核对。

SQL表达式UDF：PG绑定时展开IMMUTABLE且满足PG安全内联条件的单个无表SELECT，之后沿自有表达式与C++执行；已验STRICT/NULL、COALESCE、嵌套、缓存内层替换及撤权。默认/命名参数已接并验反序、混合调用与嵌套默认表达式；复杂实参求值次数和重放未验证；非SQL/易变/非可内联仍拒绝。见[契约](../reference/sql-foundations.md#sql-expression-udf)与[证据](../work-items/sql-foundations.md#sql-udf-h3)。

日历RANGE表达式（v64）：帧元数据保存INTERVAL加/减/取负/乘除树，浮点因子沿已有有类型表达式；Worker初始化求值，LIMIT0由master裁剪后不触发。已验基本算术、COUNT/FIRST/LAST组合、空输入与零需求除零，实际执行片段保持v64。C16已接忽略帧初始化与ROWS/GROUPS表达式；一般有限消费者和完整边界/恢复仍未完成，见[契约](../reference/sql-foundations.md#calendar-expression-v64)。

窗口初始化（v65）：ROWS/GROUPS支持有类型的无输入整数表达式；LAG/LEAD/NTILE即使忽略帧也先求偏移，RANGE仍保留PG的边界维护检查。已验8条结果、9条错误及LIMIT0，错误仍经远端XX000；有限消费者的完整需求域、跨Stage错误顺序及重放未完整验收。见[契约](../reference/sql-foundations.md#window-initialization-v65)。

非等值相关EXISTS：单个直接内/外字段的<、<=、>、>=、<>，保留纯RHS本地过滤，降低为现有单列ANY标记及IS TRUE；已验NOT/NULL/空/重复、共享CTE/CASE/LIMIT和聚合FILTER。F11/v66已接AND多相关条件，F12接纯OR的有界分支；F13已接纯CASE/COALESCE/无损整数CAST计算键，F14接非LATERAL纯VALUES右源及共享CTE，F15接无聚合/分组/HAVING的EXISTS内DISTINCT/DISTINCT ON，F16接纯RHS正数/NULL常量LIMIT，F17接零/NULL OFFSET及等值相关正数常量OFFSET，F18接纯WHERE相关且无OFFSET的LIMIT 0并保留原权限检查；F19接全局相关COUNT/MIN/MAX与HAVING的纯表达式等值键；F20接GROUP BY表达式被这些等值键固定的标量/EXISTS；F21接普通外层GROUP BY/HAVING后各引用字段固定的纯计算相关键，ROLLUP计算键仍未接；F22接纯等值相关非聚合标量的v58按需基数守卫（支持MIN的类型、外层组前），F24补BOOLEAN的BOOL_OR候选值并保持COUNT多行校验；F25接普通外层分组后非聚合标量及HAVING，F26接直接字段键ROLLUP/GROUPING SETS，F27接右侧纯计算键，F28接可证明逐字段NULL传播的外层纯计算键ROLLUP，COALESCE/CASE仍门禁；F29接非聚合相关标量DISTINCT（含NULL行的去重基数），F30接DISTINCT ON键与唯一输出表达式相同的子集；纯等值相关且两侧类型一致或可精确统一为整数/NUMERIC时，键/输出不同也先在相关域内按原排序选行，再检查选行后的标量基数；可失败或混合作用域计算、分组后消费者与一般可失败RHS未接，见[契约](../reference/sql-foundations.md#comparison-correlated-exists)。

多比较相关EXISTS（v66）：按同一RHS行判断全部AND比较，支持等值加范围、多个范围、不同字段及同字段去重；非NULL布尔模式保持NOT/NULL/空/重复。原可空单列Mark不变，多列可空IN/ANY输出仍拒绝。独立PG 8条组合结果及协议围栏通过；[契约](../reference/sql-foundations.md#compound-exists-v66)。

布尔相关EXISTS：纯OR与相关AND/OR分成最多64个相关分支，复用已有Mark/InitPlan及外层布尔运算，不新增wire；局部OR过滤不受此相关分支限制。已验8条独立PG结果及预算/可失败RHS两类门禁，包含NOT/NULL/重复、共享CTE和聚合FILTER；[契约](../reference/sql-foundations.md#boolean-correlated-exists)。

纯表达式相关EXISTS：内外操作数分别单一作用域，支持CASE/COALESCE、NULL/布尔判断与无损整数扩宽，计算式等值及OR/共享CTE/聚合FILTER沿现有Mark执行；常量RHS仍检查空关系。8条独立PG结果及缩窄/可失败/混合作用域3类门禁通过；[契约](../reference/sql-foundations.md#pure-expression-correlation)。

整数generate_series的纯控制参数：H5在原v63字面值契约前接无行引用CASE/COALESCE、外部参数NULL判断，H6补整数/BOOLEAN比较与AND/OR/NOT三值条件，H7接简单CASE和BOOLEAN测试，H8接整数GREATEST/LEAST/NULLIF，C++绑定折叠，不放开一般算术、窄化或LATERAL；证据见[持续记录](../work-items/sql-foundations.md#series-control-arguments-h5)。

H9支持无输入关系的唯一整数generate_series目标输出，H10接常量/参数与纯控制表达式伴随列，沿现有FunctionScan/v63执行，保留常量WHERE、排序及LIMIT边界。H11接纯输入关系上默认/固定安全步长的行独立目标展开；H12按PG sortgroupref保留DISTINCT ON种子去重或展开后去重的边界；H13支持纯非递归CTE输入（含共享MATERIALIZED及种子包装）；H14支持COUNT/MIN/MAX等纯聚合/分组/HAVING结果后的目标序列；H15补汇总集合种子及GROUPING标记；多目标SRF、其余输入需求与zip仍待补，见[交付证据](../work-items/sql-foundations.md#standalone-target-series-h9)。

帧取值有限需求：W2已验证同序无分区LIMIT/OFFSET下FIRST/LAST及安全固定NTH索引的可失败value延迟；W3已补同序无分区的动态/可失败NTH索引需求，分区/Filter掩码未完成，见[证据](../work-items/sql-foundations.md#frame-value-prefix-w2)。

M2：纯等值关联过滤下的单列严格比较IN/ANY/ALL已接入，包含NULL、空集、重复及NOT IN；参见[量化比较契约](../reference/sql-foundations.md#纯关联量化比较m2)和[固定收口](sql-foundations-closeout.md)。分组/窗口/有限子查询及可失败RHS仍受控拒绝，不代表一般参数化SubPlan可执行。

M3：两层相关标量（内层纯MAX/COUNT）已沿现有去关联/基数守卫执行；先准备词法子查询并刷新hasSubLinks。见[准备顺序](../reference/sql-foundations.md#两层相关标量准备顺序m3)。不外推为任意深度或一般可失败相关生产者。

M4：UUID/bytea纯等值相关标量及组后恒定候选已贯通，复用PG多态ANY_VALUE签名和C++MIN/COUNT；零行NULL、一行真实值、多行错误保持，见[类型候选契约](../reference/sql-foundations.md#uuidbytea-相关标量候选值m4)。

Filter有限窗口前缀：纯原始字段谓词、无分区同序LIMIT/OFFSET已接，含扫描后丢弃行的错误保留；详见[需求契约](../reference/sql-foundations.md#filter-后的有限窗口前缀需求)。复杂谓词/窗口输出依赖、分区及不同排序保留限制。

纯输入Filter的无分区同序有限消费者也已接NTILE和聚合窗口：NTILE后续未请求参数不初始化，聚合按真实帧保留错误；完整帧后续错误不被LIMIT隐藏。六条独立PG结果、三条错误证据见交付记录。输出依赖/可失败谓词、分区及不同排序限制继续保留。

分区窗口有限需求：显式分区键ASC NULLS LAST加窗口键同序、或省略外层ORDER BY的独占消费已接LAG/取值、NTILE与可失败聚合，含纯输入Filter/OFFSET。master沿现有GatherWindowAggregate保留消费边界，窗口仍有完整分区；无有限需求/共享生产者保留Hash。其他分区顺序/共享需求未放开，详见[分区前缀契约](../reference/sql-foundations.md#分区窗口的有限前缀需求)。

直接嵌套相关标量已进一步接通生成基数守卫的非负状态提升，状态列与候选分离并由既有v68守卫消费，含NULL/缺行及按外层LIMIT/CASE需求触发错误；graph_plan聚合工作区已移入查询内存上下文，master片段改用显式后序克隆；2/4/6/8层纯VALUES嵌套及六层条件消费已验。未证明的内层表达式/谓词与算术失败RHS仍未放开，见[基数状态契约](../reference/sql-foundations.md#直接嵌套标量的基数状态提升)。

直接嵌套标量已接组内固定键上的GROUP BY/ROLLUP/HAVING消费，沿既有GROUPING缺失键与最终基数守卫，保留NULL、重复及LIMIT需求；未固定相关键和未证明的内部表达式继续受控。

searched CASE、COALESCE、AND/OR/NOT内的生成嵌套标量基数状态已按实际分支需求传递，含NULL布尔值及组后ROLLUP。简单CASE词法参数域已补；内层算术失败和一般谓词仍受控，见[条件域契约](../reference/sql-foundations.md#条件表达式内的嵌套标量基数)。

简单CASE中的生成嵌套标量已按参数、WHEN和选中结果分支分别传递基数状态，保持CaseTestExpr作用域、NULL不匹配和后续WHEN短路，含组后ROLLUP；详见条件域契约。

关联IN/ANY/ALL已接纯COUNT/MIN/MAX全局聚合及HAVING零/一行路径：EXISTS区分空RHS与聚合NULL，含WHERE、GROUP BY/ROLLUP外层消费。非等值相关的多组RHS及可失败聚合/表达式继续受控，见[聚合量化契约](../reference/sql-foundations.md#关联量化比较与全局聚合)。

纯相关比较已接SMALLINT/INTEGER/BIGINT到无约束NUMERIC的精确扩宽，含DECIMAL量化/标量相关键、组后及INT64最小值相邻值比较；窄化/未知精度调整仍受控。PG纯GROUP BY的Group节点已统一承接，常量键消去后的空输入仍零行，详见[类型与Group契约](../reference/sql-foundations.md#整数与numeric的无损关联扩宽及普通group)。

LocalPlan v67新增切片边界消费守卫，Worker/协议及PG签名桥已闭环，直接守卫通过Portal参数与custom/generic缓存检查；受控纯等值相关参数化切片已接入，custom/generic下106条PG结果及34条错误检查通过，另有精度/缓存撤权检查。其余边界不外推为支持，见[协议契约](../reference/protocols/task.md#localplan-v67-切片边界消费守卫)。

LocalPlan v68消费守卫已接入受控嵌套参数切片：保持基数、负OFFSET、负LIMIT类别，普通标量中间关系按前两条生产结果选择首错，条件需求与空域保留；受控Sort按实际PG custom/generic计划区分全输入、前缀及无需求；普通DISTINCT已接HashAggregate/完整Sort输入的多类别提升，候选去重基数独立含NULL；受控等值相关全局COUNT/MIN/MAX及相关键固定的GROUP BY已接可失败聚合的参数/FILTER及HAVING，多个聚合在能恢复实际PG transition身份时按原生产位置及transition位置选首错，保持全局COUNT0与空分组标量NULL的区别；结果CASE/常量COALESCE/严格NULL在同次PG消去证明与实际计划共同确认后可不消费聚合；独立总性HAVING合取项已按PG规则复制到原生产输入并保留结果过滤，FALSE/NULL避免消费输入且不造全局空聚合结果行；外部BOOLEAN参数与无独立控制的总性聚合谓词OR已保留聚合后需求及同次原生transition证明；总性CASE/COALESCE/严格NULL混合HAVING已接同次常量化与实际恒假输入Result证明，保留generic消费及仅输出恒假的输入错误；纯外层行的独立总性HAVING已按关联域控制候选与最终错误守卫，保留FALSE/NULL不消费输入及空组区别，候选生产关系与状态仍整体校验总性；只有HAVING关联的封闭总性全局聚合候选已接既有InitPlan零/一行结果，外部非递归CTE按声明域递归证明无行依赖且整体验证总性后也可作候选来源，保留物化与共享关系，整数字段/外部参数到NUMERIC的完整值域扩宽也进入总性证明；普通GROUP BY的总性本层HAVING合取项已在原始生产赋号前移入输入WHERE，保留分组集及剩余聚合HAVING的需求边界；固定关联分组的完整键表达式已接聚合外结果CASE及混合HAVING控制，保持输入错误与custom/generic需求绑定，显式分组WHERE恒假/NULL的零组需求已接同次原生证明；未证明消去的缺失身份、不一致transition、未证明的混合HAVING需求域、含聚合的混合外层行HAVING/未证明的分组域/非总性谓词、非固定分组/分组集/窗口/集合、流式去重及未证明的需求域仍待补。见[有序状态契约](../reference/sql-foundations.md#嵌套参数切片的有序错误状态)、[协议契约](../reference/protocols/task.md#localplan-v68-延迟错误状态消费)和[验证记录](../work-items/sql-foundations.md)。

统计基础优先完善：默认本地页脚低成本采集、独立未知与来源标记、信息不全时的证明/估计及成本回退，见[统计信息策略](../reference/optimizer-statistics.md)和[本轮交付](../work-items/statistics-information-policy.md)。高成本全袋分析仍需显式开启。

优化器框架与策略分开推进：本轮完成[RBO/CBO/AQE源码审计与13条代表查询估计对照](../work-items/optimizer-framework-audit.md)，未新增生产策略；框架优先级和后续验收见[框架参考](../reference/optimizer-framework.md)。

规则执行与诊断框架已推进：三阶段、统一内置逻辑描述、预算/停止原因、有界事件及强制校验，未扩展具体策略。契约见[框架参考](../reference/optimizer-framework.md#规则执行与诊断契约)，实际验证见[交付记录](../work-items/optimizer-rule-execution.md)。

CBO候选框架已接入纯Hash/Broadcast评估、统计前提/成本单位/接受拒绝原因及原Join顺序搜索的有界汇总，策略/模型/阈值保持原范围。见[候选契约](../reference/optimizer-framework.md#cbo候选决策与诊断契约)与[实际验收](../work-items/cbo-candidate-decisions.md)。

AQE候选、核验与激活诊断已接入，保持原策略/优先级，补充有界事件、阶段结果与独立advisory文件；不声称原子安装或以诊断重放。契约见[master参考](../design/master.md#aqe-候选核验和激活诊断)，验证见[本轮记录](../work-items/aqe-candidate-lifecycle.md)。


## 公共关联域与窗口消费（2026-10-28源码增量）

纯候选新增统一参数域转换：非等值关联COUNT/MIN/MAX、非固定分组标量、JOIN/外连接、DISTINCT及集合分支、排名/受控聚合窗口、每域排序切片和普通外层分组后的消费。域按外字段身份去重，使用查询内共享CTE，NULL-safe回接原外袋；标量多行仍在原消费点报错，空全局聚合和显式缺组分别恢复。原等值、生成错误状态及可失败生产者路径继续复用，不将它们替换为提前计算的纯域路径。具体算法、限制及采用语义见[公共参数域契约](../reference/sql-foundations.md#公共参数域转换)。

v69新增同序有限窗口消费者的纯输出依赖Filter，保留逐行扫描错误和停止后的未请求行保护；共享MATERIALIZED窗口不缩减生产域。原生任务适配不改变公共节点或恢复权威，协议门禁见[LocalPlan v69](../reference/protocols/task.md#localplan-v69-窗口输出过滤的有限消费)。源码实现与运行验证分别记录在[工作项](../work-items/sql-domain-adoption.md)，不以本段代替最终制品验收。
