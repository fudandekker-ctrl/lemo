# SQL 能力矩阵

本页维护当前支持范围与缺口；实现契约见[SQL 基础转换](../reference/sql-foundations.md)，后续依赖见[路线图](roadmap.md)。

本页是当前 SQL 支持范围和剩余缺口的唯一完整清单。未列出的签名、类型组合或语法不由相似能力自动开放；详细语义见[语义参考](../reference/sql-semantics.md)。当前实现与运行验证分别判断，验证边界见[开发进展](README.md#验证边界)。

## 当前 NativeQuery 物理链的支持边界

公共类型仍为 19 种；协议版本由[执行计划](../reference/protocols/execution-plan.md)和[Task/片段](../reference/protocols/task.md)维护。旧 BoundPlan、直接 Stage 分派、自动 partial/final、Exchange 复用和局部 TopN 候选的历史记录不代表已恢复到新链。完整物理节点实现清单及运行证据入口见[物理计划当前边界](../design/physical-plan.md#实现与验证入口)。

原生聚合状态与内部 HUGEINT/UHUGEINT 可经普通 PP/Exchange/SharedRead 的版本化 BLOB codec 无损传输；宽整数不成为公共业务类型；仅以规范编码证明等值分组 Hash，不按信封排序。已展开的 GroupingSets 走正常 CTE/聚合/Union，不选旧状态/字符串压缩 Single builder。当前本机双 Worker、SF 0.01、默认 20 秒、AQE 关闭的原始 TPC-DS **99/99 结果匹配**。完整身份、native-2 构建门槛、验证制品边界与逐查询证据见[状态和内部宽整数](../design/physical-plan.md#内部宽整数与已展开-groupingsets)。未新增优化规则或 AQE。

默认 PG 路径已通过读取/过滤/投影、Inner/Cross/非等值 Join、SUM DOUBLE 分组/全局及空输入、排序/TopN/Limit、VALUES、受控整数生成器、DISTINCT/DISTINCT ON、Union/Intersect/Except、非递归物化 CTE、代表 Window 和封闭 Scalar/Exists/NotIn 的真实 SQL 验证。多行 scalar 保留原生错误；GroupingSets 的单直接来源/直接键场景保留重复集合、GROUPING 和 COUNT 语义。代表性通过不授权任意类型、函数或作用域组合。

`pg_resident --case physical-combinations` 另已验证 9 个代表组合：Join/聚合/HAVING/排序/Limit、三表 Join、嵌套聚合、聚合 CTE 多消费者、EXISTS 后聚合、Union 后聚合、窗口后过滤、GroupingSets/HAVING/切片与空 Join 全局聚合。聚合使用现有 DOUBLE 路径；类型对齐、其他组合及故障行为未因此获得验证。

`pg_resident --case physical-runtime-boundaries` 已通过普通 Parquet 主干的运行中取消、事务内超时、Worker 溢出和 Scalar 多行错误；检查错误后查询/Worker 活动清空与同连接复用。资源额度、其他取消时序、HDFS 停止回调和物理多机/恢复未由这些场景覆盖；详见[物理计划运行边界](../design/physical-plan.md#8-执行失败与生命周期)。

已准入的内部零列关系已用 RowWitness 保留行袋，typed empty 保持零行；无外部输入的闭合子查询显式求值一次，保留 scalar 多行错误和原生作用域。载体不能作为公开结果，公开零列协议、一般零列 CTE 和未登记来源仍拒绝，见[行域合同](../design/physical-plan.md#零列空输入与一次求值的行域)。

公共结果描述现在与内部计算证明分开：终端可保留前端名称并安全拓宽 nullable，COUNT/常量的内部非空证明不被抹掉，中间边界和 Gateway 描述精确校验不变。`physical-result-contract` 的 7 个真实 PG 场景已通过；重复公开标签及一般 NOT NULL 证明仍未开放。

显式 SlotBinding 已接通完整生产文件到消费者的列子集/重排，以及公共结果的列子集/重排；原生区域按 ValueId 重绑，删除仍被引用的值会拒绝。默认 LP 构造尚未自动计算最小列需求；闭合区域所需列、Range 恒等输入及 Union 共用源形状等限制仍保留。实际 Worker/合同证据见[列槽映射边界](../design/physical-plan.md#显式列槽映射的实现边界)。

Hash Join 已接入直接单键及所声明的普通 Inner/Outer/Semi/Anti 类型；Inner 和 Left/Right/Full 有聚焦运行证据。固定 BroadcastRight 可通过现有编译选项选择并已验证 Inner/Left；不自动选择广播，Full Broadcast 和非法 build 侧拒绝。非等值普通 Inner comparison Join 在两侧公共类型、谓词无易变/副作用时，选择固定右侧复制的 PartitionedNestedLoopJoin；左侧继承已有分区域，不强制 Hash 分发，保留完整谓词，不引入成本选择。Outer/Cross 或不满足资格的非等值形态继续使用完整 SingleJoin；不是任意失败的后备。

普通计算 Stage 现统一展开 RDD 已声明的父逻辑分区，Broadcast probe 保留既定 Narrow/Shuffle/Gather 输入；已复制 probe 仅允许一个完整消费者。执行校验保留块覆盖、重复和 Exchange/桶归属检查，见[读取合同](../design/physical-plan.md#pp-输入合同与-stage-读取方式)。显式 BroadcastRight 与 DuckDB 优化后的 Outer Join 左右方向仍可能冲突并拒绝，未自动切换 build 侧；这项能力缺口不以读取校验放宽绕过。

完整聚合默认不拆状态。显式 `state_aggregates` 只选择已登记 export/combine/finalize 合同的 COUNT、数值 SUM/AVG 和固定宽度 MIN/MAX；不能合并最终标量或混合状态签名，DISTINCT/FILTER/ORDER 不强拆。全局及所选分组 AVG/SUM 的 HUGEINT 可保留在[聚合与收尾投影区域](../design/physical-plan.md#global-aggregate-finalize)内部；分组的可失败收尾要求完整消费证明；Join/物化 CTE 的局部消费者仅在显式 `aggregate_demand` 求值域内保留未知消费，不能提升需求或提前物化收尾。跨 Task 宽整数仍未接通，不把公开 NUMERIC 类型等同于内部 HUGEINT。

UnionAll 重编号并拼接各分支分区域，不 Gather、不去重；Distinct/DistinctOn、SetOperation 和 Window 目前选择完整 Single。固定 `range_sort` 使用既有单键 min/max 路由，受末端排序和可见键限制；状态阶段和 Range 通过编译 API 显式选择，PG 默认不自动启用，未新增对应 SQL 语法或 CLI 开关。

普通 Aggregate/Sort/TopN/Distinct/Window 的剩余计算键已接入必要的输入投影，消费后恢复原列序/宽度；RANGE 端点的 ORDER 操作数同步重绑。构造不跨 Filter/Limit，不做表达式去重；易变 Window/Distinct 计算键、未登记类型和专用闭合来源仍受限制，见[表达式键物化](../design/physical-plan.md#必要的表达式键物化)。

同一原生 Window 内不同 partition/order/frame 规格会拆成连续 Window 节点，并以投影恢复原始列序；实际范围 offset 和 exclusion 参与分组判断。仍使用完整 Single 执行域，函数和范围表达式仍受现有原生 codec 准入限制，不代表所有窗口 SQL 均已支持。

排序所需内部字段现沿 Project/Filter/Limit 的行保持链保留，完整顺序由消费者明确重建，最终公共结果才裁列；Join/Aggregate/Window/集合和 CTE producer 是顺序停止边界，SharedRead 不继承文件顺序。15 个真实 PG/双 Worker 场景覆盖嵌套切片、后续关系运算、CTE 和求值边界；实现与证据见[字段需求与顺序传递](../design/physical-plan.md#内部字段需求与顺序传递)。这不等于任意计算键、最小列裁剪或所有闭合/Range 形态都已支持。

Sort/Limit/Window 的所选物理规格在原生片段编码前与冻结快照核对，允许输入身份和槽位合法重绑，拒绝计算语义变化；合成 Sort 同样核对实际参数。此校验不扩展 SQL 准入范围，见[规格与片段一致性](../design/physical-plan.md#物理规格与原生片段的一致性)。

保留缺口包括重复公开列名、动态/百分比切片、WITH TIES、未证明的公开 NOT NULL、复杂 GroupingSets 来源/表达式、递归/相关物化 CTE、一般 LATERAL/跨 Task Apply，以及未登记的中间类型。动态/存储侧过滤和非缺省扫描大小策略未恢复。自有优化器保持空接口，不恢复自动成本策略、AQE 或窄链融合。

以下表格是表达式/转换/Worker 的语义与源码目录，须与上述新链准入条件共同解释，不能将某个转换器存在或历史验证记录视为其所有组合已通过新物理链。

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

## 物理计划的既有验证证据

以下从设计正文归位，属于固定历史制品证据；本次文档整理未重新运行引擎，未核验原报告目录仍可访问。

最终本机双 Worker、SF 0.01、默认 20 秒、AQE 关闭的原始 TPC-DS **99/99 执行成功且结果完整匹配**：`runs/tpcds-local-yddkpyz8/observation/report.json`，runner `runs/test-runner/20261031T170425Z-ede7763d/report.json`，binary SHA256 `e7530666a247cee5396dc2370dc6e8d641f975322e7c8e554cc603fa5e6c3eeb`。此规模功能验证不外推为全部 SQL、容量、物理多机性能或当前 HEAD 的重新验收。
