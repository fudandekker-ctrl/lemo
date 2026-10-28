# SQL 能力矩阵

本页是当前 SQL 支持范围和剩余缺口的唯一完整清单。未列出的签名、类型组合或语法不由相似能力自动开放；详细语义见[语义参考](../reference/sql-semantics.md)。验证结果按制品区分，累计正确性与完整回归边界见[开发进展](README.md#验证边界)。

当前公共类型 19 种，BoundPlan v4/v5、LocalPlan 最高 v45、Task v5、ExecutionPlan v12。Hash/Range 分发见[分布契约](../reference/sql-semantics.md#distribution)；单键属性沿用见[专项记录](../work-items/hash-distribution-satisfaction.md)。

## 支持范围与源码坐标

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；DuckDB v1.4.3；PG 17.4。未写完整路径的 Catalyst 源码入口位于其 `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/` 下。功能相似不表示 Spark 能力已完整迁移。类型与局部计算的目标默认基准为固定DuckDB，见[标准契约](../design/README.md#type-computation-contract)；PG已采用行为及其他差异在实现迁移前保持，逐项见[迁移评估](../reference/type-semantics-differences.md#semantic-baseline-migration)。本矩阵仍描述实际支持，不把目标当作已实现。

统一调用链：`src/frontend/pg/plan_adapter.c` → `pg_operator_graph.cpp` → BoundPlan/operator graph → master `planning/relational.cpp`、`graph_builder.hpp`、Dataset/RDD → LocalPlan codec/validation → Worker `local_plan.cpp` 原生绑定。新增可执行表达式须同时考虑版本提升、持久计划、发布前错误检查和部分/最终聚合片段。

| 能力 | Spark 源码入口 | 当前实现/边界 | 验证入口与限制 |
|---|---|---|---|
| NULL/范围/Outer估计与Join顺序 | statsEstimation/{Filter,Join}Estimation.scala；optimizer/CostBasedJoinReorder.scala | 整数/有限DATE域，NULL安全匹配，LEFT/RIGHT/FULL保留侧；opt-in 3～8关系左深子集DP | [契约](../design/data-description.md#estimation-and-join-order)与[记录](../work-items/optimizer-estimates-order.md)；不含直方图、一般非等值/semi/anti、bushy或CPU/I/O全成本搜索 |
| RBO/CBO/AQE 后续切片 | optimizer/RemoveRedundantSorts.scala、plans/logical/statsEstimation/{Join,Aggregate}Estimation.scala；SparkStrategies.JoinSelection；DynamicJoinSelection.scala | opt-in 相邻相同字段 Sort 清理及传输成本 Join 选择；普通 InnerJoin/分组估计；AQE 子规则开关和稀疏广播抑制 | [契约](../design/data-description.md#optimizer-rbo-cbo-aqe)与[本轮记录](../work-items/optimizer-rbo-cbo-aqe.md)；有界能力不等于完整 Spark CBO/AQE |
| 来源列统计与 Project/Filter 估计 | plans/logical/statsEstimation/ProjectEstimation.scala、FilterEstimation.scala、EstimationUtils.scala | 显式本地 Parquet 精确 NDV/NULL/变长宽度；别名与安全有界估计，缺失未知；默认仅 explain；opt-in 成本选择见上一行 | [契约](../design/data-description.md#来源统计与中间关系估计)与[验收](../work-items/source-statistics.md)；Join/Aggregate 增量见上一行；sketch 或统计持久化未实现 |
| 首个 RBO 规则切片 | optimizer/Optimizer.scala（CombineFilters、PushPredicateThroughJoin、ColumnPruning）、optimizer/joins.scala（ReorderJoin） | 单消费者安全 Filter 合并、InnerJoin 谓词下推、列需求传播和最多16叶关系的规则重排；四项默认开启，求值/共享/算子边界见[设计](../design/data-description.md#首个-rbo-规则切片)；不增加 SQL 准入或 CBO/AQE 能力 | bound_plan、typed_execution 新反例及现有 SQL/分布式场景；实际制品结果见[RBO 首片记录](../work-items/rbo-first-slice.md) |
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
| 四则、CAST、CASE/COALESCE、ABS/ROUND | expressions/arithmetic.scala、conditionalExpressions.scala | 已有白名单与有检查转换；浮点 ROUND 保留 PG ties-even | local_plan、typed_execution、resident 数值专项 |
| 大小写、长度、裁剪、替换、查找、反转、左右截取 | expressions/stringExpressions.scala | 本批 LocalPlan v16；12 个新增函数已通过本批聚焦/真实 resident 验证 | worker_local_plan、resident text-functions；组合 GROUP/DISTINCT/COUNT/SUM/SORT/JOIN |
| 带分隔符文本连接CONCAT_WS | expressions/stringExpressions.scala (ConcatWs) | v30文本参数、NULL分隔符/跳过NULL内容、空串与仅分隔符；managed PG精确单参数重载 | worker_local_plan、local_plan、resident concat-ws；GROUP/Join/窗口/TopK、NULL分隔符错误与两个签名ACL；数组和通用转文本仍拒绝 |
| 文本重复REPEAT | expressions/stringExpressions.scala (StringRepeat)、UTF8String.java | v36文本/INTEGER、严格NULL、负次数空串、PG字节上限检查，原生执行 | [契约](../reference/sql-semantics.md#text-repeat-v36)；local_plan/worker_local_plan、resident text-repeat：5000行跨chunk、Unicode/重复/NULL、动态参数/ACL及聚合窗口/共享CTE组合；ARRAY/BINARY未开放 |
| 文本填充LPAD/RPAD | expressions/stringExpressions.scala、UTF8String.java | v27文本2/3参数，Unicode码点/NULL/空填充/负长度与有界分配；BINARY未开放 | worker_local_plan、resident text-padding；GROUP/COUNT DISTINCT/Join/Window/TopK与权限 |
| 正则、分割、连接数组、格式化 | expressions/regexpExpressions.scala、stringExpressions.scala | 尚未开放 | 先核对 PG/Spark/DuckDB Unicode、正则语法及 NULL 差异 |
| 数学/日期提取、时间戳运算 | expressions/mathExpressions.scala、datetimeExpressions.scala | 白名单外拒绝；DATE按天运算及v25九字段EXTRACT、DATE_PART(text,date)别名已接 | v20 FLOOR/CEIL/CEILING/TRUNC/SIGN/MOD与%[聚焦与resident通过](../work-items/architecture-evolution.md#numeric-functions-v20)；v25 DATE提取[聚焦与resident通过](../work-items/architecture-evolution.md#date-extract-v25)；其他数学/日期分域补齐，保留溢出/时区/非有限值反例 |
| SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP/VAR_SAMP/VAR_POP/STDDEV_POP | expressions/aggregate/ | 已接 partial/merge 或完整组；精度和空组有既定契约 | typed_execution、resident；继续多表达式组合 |
| COUNT普通/去重单参及多参数 | expressions/aggregate/Count.scala、optimizer/RewriteDistinctAggregates.scala | 完整组原生 distinct | v17 已接 SUM/AVG/MIN/MAX DISTINCT 与多个单参数 distinct 域；[本批聚焦及resident通过](../work-items/architecture-evolution.md#distinct-aggregates-v17)；v23四种统计单参数DISTINCT已闭环；v31多参数COUNT沿完整组已实现，v32已接窗口普通多参数，普通多参数已沿多键partial-merge，DISTINCT保持完整组；见[参数向量](../reference/sql-semantics.md#multi-count-v31)及[窗口契约](../reference/sql-semantics.md#window-multi-count-v32)；聚合 FILTER 已通过[本批验收](../work-items/architecture-evolution.md#aggregate-filter-case) |
| COVAR_SAMP/COVAR_POP | expressions/aggregate/Covariance.scala | v33两个DOUBLE参数、成对NULL排除、nullable DOUBLE；普通/去重/FILTER完整组及已有窗口 | [契约](../reference/sql-semantics.md#covariance-v33)；独立公式、跨chunk、参数/权限/空组验证；多字段统计merge、回归族待补；CORR见下一项 |
| REGR_AVGX/REGR_AVGY | expressions/aggregate/linearRegression.scala (成对非NULL→Average) | v37双DOUBLE参数/nullable DOUBLE，完整组及现有窗口；DISTINCT保留PG整对域，FILTER保护两边 | [契约](../reference/sql-semantics.md#regression-means-v37)；Worker5000行独立AVG公式及真实resident regression-means；统计partial/merge及其他回归族待补 |
| REGR_COUNT | expressions/aggregate/linearRegression.scala (RegrCount replacement=Count) | 仅owned描述降低为既有双参数COUNT；PG DOUBLE参数保留、BIGINT NOT NULL；普通/去重/FILTER、窗口与关联空结果0 | [契约](../reference/sql-semantics.md#regr-count)；resident regr-count：20条真实组合、独立成对计数/去重域、参数/ACL；既有partial/merge与完整distinct域，不增加wire；其他回归统计待补 |
| CORR | expressions/aggregate/Corr.scala | v34两个DOUBLE参数、成对NULL排除、nullable DOUBLE，完整组及既有窗口；单对/零方差按PG返回NULL | [契约](../reference/sql-semantics.md#correlation-v34)；独立±1、零方差/空/NULL、跨chunk/权限/错误；多字段merge与回归族待补 |
| 多键GROUP BY普通partial/merge | sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala | 保留全部键前缀与G个键偏移，组合私有键Hash后按完整键合并；支持既有标量状态，complete-only保持 | [契约](../reference/sql-semantics.md#multi-group-partial-merge)；双Worker20条与原始Q3/Q18/Q42/Q52严格子集通过，最终范围见记录 |
| GROUP BY/ROLLUP/CUBE/GROUPING SETS/GROUPING | analysis/Analyzer.scala (ResolveGroupingAnalytics)、expressions/grouping.scala | v12 显式分组集，逐 set Hash/空总计 partial-merge 后袋 Union；预算不足回退完整 Gather | 分组空输入、重复集、真实 NULL 与合成 NULL 已有专项；分组集分发见当前 Shuffle 记录；通用 Expand/统计状态优化未迁移 |
| GROUP 聚合 FILTER、布尔/统计聚合 | expressions/aggregate/ | 现有聚合 FILTER 通过 typed CASE 降低，聚焦及resident专项通过；BOOL_AND/EVERY、BOOL_OR按Spark降低为MIN/MAX，[聚焦及resident通过](../work-items/architecture-evolution.md#boolean-aggregates) | FILTER保留组域和错误分支验证通过；v23统计扩展[聚焦7/7与resident通过](../work-items/architecture-evolution.md#statistical-aggregates-v23)；v33已接双参数协方差；其他多参数统计待补 |
| DISTINCT、UNION、INTERSECT/EXCEPT ALL/DISTINCT | optimizer/Optimizer.scala (ReplaceDistinctWithAggregate)、ReplaceOperators.scala | 纯分组/整行DISTINCT已接分区去重后完整键merge；集合操作已按完整行组合 Hash 后执行完整等价类 | [预去重契约](../reference/sql-semantics.md#partition-local-distinct)；resident local-distinct及set-operations，聚合DISTINCT仍完整组 |
| DISTINCT ON | PG 17.4 nodeUnique.c；已有 WindowRowNumber/Filter/Project | 按 Unique 键与输入排序选完整首行，NULL 同域；无排序/并列不承诺稳定选择；私有字段受10000列预算约束 | resident distinct-on/完整resident；隐藏键/列序、重复、组合、Describe/参数/权限，见[记录](../work-items/ranking-and-distinct.md) |
| 全局 Sort、Limit/Offset | plans/physical/partitioning.scala；Spark SQL execution/SortExec.scala | v24直接有限Sort→Limit增加LocalTopK候选；末端完整 Sort 已接 Range Shuffle/分区排序/有序交付；有限 TopK 仍 Gather 候选 | [聚焦10/10与resident通过](../work-items/architecture-evolution.md#local-top-k-v24)；仅末端 Sort 可后接 Project/Filter；一般内部范围/顺序满足、采样/倾斜边界待补 |
| 安全计算Join键/扩宽CAST | planning/patterns.scala；execution/exchange/ShuffleExchangeExec.scala | 现有Project准备私有键后沿Hash/Broadcast，保留字段身份/公开Schema；整个谓词须通过既有安全门禁 | bound_plan、typed_execution、resident computed-join；幂等/关闭优化器、别名ID、NULL/重复/空输入、保留可失败fallback |
| JOIN USING / NATURAL | PG 17.4 parse_clause.c、optimizer/util/var.c | 已有类型内的 INNER/LEFT/RIGHT/FULL；保留 PG 合并列/列序/共同类型/FULL COALESCE，派生定型后重解 Join 隐式转换；无新节点或协议 | resident join-using/完整 resident；NULL/重复/空、列序/别名、除法/AVG/显式CAST、Describe/参数/列权限，见[交付记录](../work-items/join-using-natural.md) |
| Inner/Outer/Anti/Semi/Mark、非等值 Nested Loop | expressions/predicates.scala；Spark SQL execution/joins/ | 有界已实现，Mark 保留三值逻辑，Nested Loop 右广播 | typed_execution 与 resident 各专项；组合等值分发和安全计算键已接；Mark 全局 NULL 域及非等值回退保持，代价规则仍待演进 |
| 排名及聚合窗口 | expressions/windowExpressions.scala | v7–11 完整分区与无偏移累计，v18 同spec共用native Window；有 PARTITION BY 组合 Hash，无键 Gather | resident window/rank/cumulative；v18 同 spec 排名+聚合[聚焦7/7与resident通过](../work-items/architecture-evolution.md#mixed-window-v18)；v19 ROWS移动帧[聚焦7/7与合并resident通过](../work-items/architecture-evolution.md#rows-frame-v19)；v32已接窗口多参数COUNT；纯排名spec允许已有类型的偏移/GROUPS/EXCLUDE帧，见[记录](../work-items/ranking-and-distinct.md)；聚合RANGE偏移/GROUPS/EXCLUDE待补，窗口DISTINCT/FILTER按固定Spark仍拒绝 |
| LAG / LEAD | expressions/windowExpressions.scala (FrameLessOffsetWindowFunction) | v45已有公共类型、INTEGER常量/参数/安全逐行偏移、同类型默认值、RESPECT NULLS；与排名/聚合同spec共享顺序；可失败参数拒绝；沿PG允许安全动态偏移，与Spark常量限制区分 | 新注册pg_lag_lead、worker_local_plan跨chunk、local_plan及typed_recovery offset三场景，见[记录](../work-items/lag-lead.md) |
| 标量、关联聚合、EXISTS/IN/NOT IN | optimizer/subquery.scala (PullupCorrelatedPredicates) | v13–15 有界转换；标量多行报错 | resident sql-continuation；一般 Apply/跨子节点表达式尚未开放 |
| 重复结果列名 | expressions/namedExpressions.scala (ExprId) | PG展示标签已与内部唯一名分开；同名输出按字段ID执行，Portal保留原标签 | [专项与契约](../reference/sql-semantics.md#duplicate-result-labels)；独立BoundPlan仅保留内部名称，v31多参数COUNT另见聚合项 |
| SQL 表达式 UDF | analysis/FunctionResolution.scala、analysis/SQLFunctionExpression.scala | 未开放一般注册契约；不能把 PG 任意 FuncExpr 直送 DuckDB | 已形成[源码对照和最小契约设计](../reference/sql-semantics.md#udf-contract-next)，[PG inline前门禁已复现](../work-items/architecture-evolution.md#sql-udf-admission)，运行时尚未实现 |
| 原生 UDF | expressions/ScalaUDF.scala、analysis/FunctionRegistry.scala | 未开放 loader；目标是迁移相应契约到 C++ | 注册名/版本、入出类型、NULL、确定性、有错误执行及 Worker 分发待明确 |
| Python UDF | expressions/PythonUDF.scala；Spark SQL execution/python/ | 未实现 | 进程、数据交换、环境与生命周期影响须先核对设计职责 |
| 共享计算/物化 CTE | optimizer/InlineCTE.scala、ReplaceCTERefWithRepartition.scala；Spark SQL execution/ReuseExchangeAndSubquery.scala | 确定性多引用内联已实现；显式共享物化已贯通显式MATERIALIZED不可变SELECT→v5共享根→Dataset/RDD/Stage与恢复；默认多引用仍安全内联；已有Hash/Broadcast Exchange具备相同生产计算与分发契约下、具备位置字段映射证明的保守语义去重，见[本轮记录](../work-items/exchange-semantic-reuse.md)；一般字段/排序属性等价证明、已有独立执行子查询结果复用和成本选择未完成；任意子图自动物化不属于本轮设计 | [共享契约](../reference/sql-semantics.md#cte-two-step-authorized)；[SQL贯通证据](../work-items/architecture-evolution.md#cte-materialized-sql)：24条SQL及停PG后的三种保存DAG恢复，该切片原始20条当时13正确/4超时/3空关系门禁；后续v35及v37收尾已补齐其累计正确证据，见[收尾记录](../work-items/architecture-evolution.md#regression-means-v37) |
| 空关系/零来源图（v35） | plans/logical/LocalRelation.scala、optimizer/PropagateEmptyRelation.scala；PG Result恒假qual；DuckDB LogicalEmptyResult | 有类型零行叶、v35零端口/Task零输入、单分区与原DAG恢复；全局聚合初值保持；一般literal/VALUES与完整空传播优化未实现 | [契约](../reference/sql-semantics.md#empty-relation-v35)；[验收](../work-items/architecture-evolution.md#empty-relation-v35)，Q4/Q11/Q74门禁已推进，默认与延长结果分开 |


<a id="remaining-types"></a>
## 剩余DuckDB类型与阻塞

截至本批整数接入，公共类型19种；完整逻辑/物理枚举见[固定版本清单](../work-items/duckdb-type-compute-source-review.md)。当前Parquet路径的`runs/integer-types-validation/remaining-types-probe.json`（当前工作区未保留）区分“值能读取”和“原生类型能跨输入/Shuffle/结果保持”；不是所有类型都能靠追加enum完成。

当前暂缓：HUGEINT/UHUGEINT、BIGNUM、BIT、INTERVAL、TIME_TZ、TIME_NS、TIMESTAMP_NS及独立TIMESTAMP_SEC/MS，LIST/ARRAY/STRUCT/MAP、UNION/VARIANT、ENUM；CHAR不作为独立bpchar能力开放。逐项“为什么暂缓、重新启动前须补什么”统一见[类型设计中的暂缓决策](../design/types.md#4-为什么剩余类型暂不实现)。SQLNULL等绑定/内部类型不作为待补业务列。

当前结论：5种窄/无符号整数已接通，公共类型19种；整数类型接入的最低 LocalPlan 版本为 v44，当前计划最高版本为 v45。TIMESTAMP_SEC/MS的值可按已有TIMESTAMP读取，不等于独立精度类型已经实现。其他类型依据独立需求及依赖决定。

统计基础优先完善：默认本地页脚低成本采集、独立未知与来源标记、信息不全时的证明/估计及成本回退，见[统计信息策略](../reference/optimizer-statistics.md)和[本轮交付](../work-items/statistics-information-policy.md)。高成本全袋分析仍需显式开启。

优化器框架与策略分开推进：本轮完成[RBO/CBO/AQE源码审计与13条代表查询估计对照](../work-items/optimizer-framework-audit.md)，未新增生产策略；框架优先级和后续验收见[框架参考](../reference/optimizer-framework.md)。

规则执行与诊断框架已推进：三阶段、统一内置逻辑描述、预算/停止原因、有界事件及强制校验，未扩展具体策略。契约见[框架参考](../reference/optimizer-framework.md#规则执行与诊断契约)，实际验证见[交付记录](../work-items/optimizer-rule-execution.md)。

CBO候选框架已接入纯Hash/Broadcast评估、统计前提/成本单位/接受拒绝原因及原Join顺序搜索的有界汇总，策略/模型/阈值保持原范围。见[候选契约](../reference/optimizer-framework.md#cbo候选决策与诊断契约)与[实际验收](../work-items/cbo-candidate-decisions.md)。

AQE候选、核验与激活诊断已接入，保持原策略/优先级，补充有界事件、阶段结果与独立advisory文件；不声称原子安装或以诊断重放。契约见[master参考](../design/master.md#aqe-候选核验和激活诊断)，验证见[本轮记录](../work-items/aqe-candidate-lifecycle.md)。
