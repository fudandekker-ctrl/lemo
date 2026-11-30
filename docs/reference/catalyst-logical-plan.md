# Catalyst LogicalPlan 组成与分析改写

本页维护 LogicalPlan 组成模块的移植状态与接口。[框架设计](../design/planning/spark-framework.md)拥有目标，[固定清单](spark-porting.md#logical-nodes)拥有上游范围，[路线图](../development/roadmap.md#spark-framework-migration)拥有阶段。当前已组合正式 LogicalPlan 主类与叶/单子/双子形状，保留 AnalysisHelper、SubqueryExpression 基础、统计/唯一键/约束组成及 Join 类型与提示描述；OneRowRelation、Project、Filter、Join、GlobalLimit/LocalLimit/Offset/Tail、Sort、Aggregate、Intersect/Except、SubqueryAlias/Distinct 与 Hint 节点及别名排序投影已加入。具体 LP 家族、完整访客、Analyzer、完整性验收和生产消费者仍未接通。

## 标准 SQL 的逐算子补全

PG adapter 与 LP 的完整两层映射、节点筛选及逐项缺口统一维护在[规划内核的两层对账](planning-kernel.md#bound-pg-lp-coverage)，不另建第二份节点状态表。本范围止于 adapter 与永久 LP；已有 PP 可复用，缺少 PP 的组合在下游准入处明确拒绝，不以此缩减合法 LP。streaming 与不必要的 Spark 专用节点不主动补齐。

纳入范围的 LP 实例合同尽量 1:1 采用固定 Spark 4.0.1；类型、函数、转换及局部计算语义由 DuckDB 提供，PG 已绑定表示经 adapter 适配。字段/children/expressions/output、resolved、复制/替换、规范化、约束及行数分别核对，保留差异须有依据。实例合同与 companion 帮助方法分开记账；例如 Project 的 `matchSchema` 用于 Dataset schema 协调，不能因未找到此方法就推断 SELECT 投影节点缺失，也不能把 Spark ANSI store assignment 政策直接当作 DuckDB 语义。

本轮已核读 Project/Filter 的固定实现、LogicalPlanSuite 中 false Filter 行数上界、ConstraintPropagationSuite 的 Filter/Project 约束及 ColumnPruningSuite 的列裁剪组合。上游实现副本已与固定提交逐字节核对；本地已读实例输出、resolved、复制、约束、canonicalize 和 `Builder::build_block` 的 WHERE/HAVING/Project 构造。完整相关测试及 PG 表达式域尚未核完，不能由这些静态核对声明整项完成。按用户要求不编译、不运行测试。

## 固定模块与当前状态

底稿统一为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读固定归档的 LogicalPlan.scala、AnalysisHelper.scala、AnalysisHelperSuite.scala，读取 LogicalPlanSuite 中 transform、streaming、maxRows 与惰性表达式集合场景；同时核对被组合的统计和约束接口。未读完整的实现与未迁测试不能算作已完成。

| 上游组成 | 当前 C++ 状态 | 继续实施的依赖 |
|---|---|---|
| `AnalysisHelper.scala`：AnalysisHelper 与 companion object | [analysis_helper.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/analysis_helper.hpp)、[作用域实现](../../modules/query/catalyst/src/plans/logical/analysis_helper.cpp)已移植分析标记、resolve 系列、误用保护及 clone 合同 | 已在正式 LogicalPlan 中组合；实际 Analyzer/CheckAnalysis 消费尚未接通 |
| `expressions/subquery.scala`：SubqueryExpression 抽象 | [subquery_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/subquery_expression.hpp)已有 plan/outerAttrs/exprId/joinCond/hint、children/references/resolved、withNew* 和 hasSubquery/hasCorrelatedSubquery 合同 | 完整 ResolveSubquery 与具体 List/Exists/Lateral 节点及真实分析规则仍待移植；HintInfo 值对象见下文 |
| `joinTypes.scala` | [join_types.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/join_types.hpp)及[实现](../../modules/query/catalyst/src/plans/join_types.cpp)已有完整类型家族、描述解析与合法性校验 | 由正式 Join/Lateral/AsOf 节点及分析/物理规划规则消费，不能直接作为当前 runtime Join 类型替代 |
| `hints.scala` 的值对象与回调 | [hints.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/hints.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/hints.cpp)已有 HintInfo/JoinHint、策略和错误回调合同 | UnresolvedHint/ResolvedHint 与 EliminateResolvedHint 已接入；完整 ResolveHints、Optimizer 批次及物理策略消费仍待移植 |
| `LogicalPlan.scala` 主类 | [logical_plan.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan.hpp)、[实现](../../modules/query/catalyst/src/plans/logical/logical_plan.cpp)已组合真实计划家族及主类的解析、元信息输出、resolved/streaming、maxRows、sameOutput 和诊断合同 | 默认生产入口未切换；完整节点、生产分析/优化接线及物理交接尚未完成 |
| `Statistics.scala` 与 EstimationUtils 的计数缩放/输出映射/行宽估算 | [statistics.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp) 与[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)已有原始字段、未知/零区分及任意精度计数；详见[统计基础](#statistics-foundation) | Catalog 转换、HistogramSerializer 及其余 EstimationUtils 仍未迁移 |
| `statsEstimation/LogicalPlanStats.scala` | [logical_plan_stats.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp)已有 CBO/仅字节访客选择、首次配置缓存及普通孩子递归失效合同 | 源码 default 访客、OneRowRelation、Filter 仅字节和折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节估算已接入；[Filter CBO](#filter-estimation)已接入；[Project/聚合及行数边界估算](#unary-statistics)已接入；[Sample 比例统计](#sample-statistics)已接入，其余具名估算仍未移植，独立夹具的缓存证据不证明完整估算能力 |
| `LogicalPlanDistinctKeys.scala` / `DistinctKeyVisitor.scala` | [惰性组成](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_distinct_keys.hpp)与访客的两个[内部辅助函数](../../modules/query/catalyst/src/plans/logical/distinct_key_helpers.cpp)已迁移，详见[唯一键基础](#distinct-key-foundation) | Project/Filter、行数边界节点及 [Join](#join-statistics) 已接入唯一键分派；其余节点/完整规则尚未接入 |
| `QueryPlanConstraints.scala`：QueryPlanConstraints / ConstraintHelper | [query_plan_constraints.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/query_plan_constraints.hpp)、[实现](../../modules/query/catalyst/src/plans/logical/query_plan_constraints.cpp)已迁移惰性组成、等式替换、非空推导及输出过滤，见[约束合同](#query-plan-constraints) | 当前类型适配仅为原生整数域提供等式替换证明；正式节点 validConstraints、Analyzer/Optimizer 消费及其余类型域仍待接通 |
| `LogicalPlan.scala` 的 LeafNode/UnaryNode/BinaryNode、ExposesMetadataColumns；`basicLogicalOperators.scala` 的 OneRowRelation | 已使用固定 arity 组合正式 LP，迁入叶输出产生、默认统计拒绝、单子约束/别名辅助与元信息冲突处理，以及真实零参数叶 OneRowRelation | OrderPreservingUnaryNode 已接通别名排序；[LogicalQueryStage抽象及execution统计桥](spark-aqe.md)已接入独立合同，生产分析/优化/AQE接线仍未完成；不能以 resolved 代替这些验收 |
| `LogicalPlanVisitor.scala` 完整接口 | [logical_plan_visitor.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_visitor.hpp)保留全部 23 个节点分派及 default；[实现](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)已接入三个访客的原 default 分支 | Project/Filter/GlobalLimit/LocalLimit/Offset/Tail/Sort/Aggregate/Intersect/Except/Distinct 的唯一键分支已接入；Filter 仅字节、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节统计及 [Join 字节/唯一键分支](#join-statistics)已接入，其他具名统计及唯一键分支仍报未支持；不把它们降成统一 default 或空值 |

永久 LogicalPlan 已按原继承/组合职责使用 QueryPlan、AnalysisHelper、LogicalPlanStats、LogicalPlanDistinctKeys 和 QueryPlanConstraints。AnalysisHelper 的 C++ self-type 用计划家族模板表达，测试夹具可以实例化它；这不是另一套 LP 模型，不替代旧临时 LP，也不会让生产入口先消费缺少组成合同的框架。

当前 Filter/Project/SubqueryAlias 通过 NodeFactory 显式接收当前 Access，private prepare 先形成原 children vector、捕获 Origin、校验原 Unary children，再按原次序检查 condition/投影字段；private GCArgs 仅保存已准备的原生值与 Member。AnalysisHelper/LogicalPlan/Unary/OrderPreserving/AliasAware 的 noexcept 父链只消费这些字段，不在 GC 构造期间查询孩子或分配。Ptr/公开图 getter 使用当前帧 Borrow/view，真实持久字段与缓存用 PlanningFields/Member，未保留 shared 图桥。copy_with_children 仍保原 at(0) 失败，以及 child 身份改变时清除 empty-to-null 排序证明；clone/tag/canonical 继续作用于真实节点。这些节点已由[显式 Spark 读入口](../../modules/query/integration/src/native_read_planning.cpp)的限定查询域消费；旧 prepared 记录只证明对应历史制品，当前家族及生产组合的验证仍须核对匹配报告，不能从节点结构推导完整 LP 或整图验收。

## AnalysisHelper 的分析状态合同

`resolved` 表示表达式和关系绑定状态，`analyzed` 表示已经经过分析及验证，两者互不替代。生产流程只有 CheckAnalysis 在验收后调用 `set_analyzed`。标记先作用于当前节点，再递归普通 children，已标记节点停止递归；子查询不是普通孩子，需由分析流程分别处理，不能因外层标记而自动宣称子查询验收通过。

resolveOperators/resolveExpressions 及方向/pruning 变体跳过已 analyzed 子树。条件过滤与已知纯规则 ineffective 剪枝保留；未知规则不缓存。前序结构相等替换继续使用原根，后序保留规则实际返回的节点；改写和复制保持 Origin 与 tags 的上游时序。普通构造复制的分析标记默认为 false，未动的已分析子树保留原引用。clone 则显式保留原标记，包括“根未分析、部分孩子已分析”的情况。

`resolve_operators_up_with_new_output` 把 analyzed 作为 skip 条件，把 resolved 作为能否读取输出的条件；映射传递仍使用 [QueryPlan 的完整合同](catalyst-query-plan.md)，不另造输出身份逻辑。重写子查询外部引用时保留必要的 transform 许可。

## 作用域与覆盖点

源 AnalysisHelper companion 的 inAnalyzer 与 resolveOperatorDepth 分别映射为两个线程局部深度计数。RAII scope 在正常返回、嵌套和异常时恢复，允许分析规则递归触发另一轮分析。测试模式是进程级配置，对应上游 Utils.isTesting；测试夹具初始化它，不能把它当成查询语义开关或随查询并发切换。

只有在 testing、inAnalyzer>0 且 resolveOperatorDepth=0 时，普通 transformDown/Up 与 transformAllExpressions 的受控入口抛错，提示使用 resolve API。resolve 或显式 allowInvokingTransformsInAnalyzer 的作用域内可以执行必要的普通改写；生产模式不额外开启此测试断言。由 TreeNode/QueryPlan 基类引用调用也必须到达覆盖点，因此 clone、上下行 pruning、全表达式改写、新输出改写和外部引用更新保持上游对应的虚分派。

带子查询的分析 resolve 仅匹配 **SubqueryExpression**，不是所有 PlanExpression。SubqueryExpression 的 children 为 outerAttrs ++ joinCond，references 只来自 outerAttrs，resolved 同时要求孩子和内部计划已解析；joinCond 不会因此被错误归入外部引用。hint 使用可空、不可变的 HintInfo 引用表达 Option；实际值对象已移植，具体子查询与提示规则消费尚待接入。

SubqueryExpression 的 `has_subquery` / `has_correlated_subquery` 保持 companion 的普通表达式遍历：相关性由 outerAttrs 是否非空决定，joinCond 自身不建立相关性，但其中的子表达式仍参与搜索；不进入内部 plan，不凭传播出的 TreePattern 把普通 PlanExpression 当作 SubqueryExpression。`hasInOrCorrelatedExistsSubquery` 依赖尚未移植的 ListQuery/Exists，仍未实现。

[sub_expr_utils.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/sub_expr_utils.hpp)移植 SubExprUtils 的 containsOuter、表达式/序列/计划 stripOuterReferences、wrapOuterReference 和 hasOuterReferences。表达式改写采用既有 transform，计划 strip 使用 OUTER_REFERENCE 剪枝；OuterReference 是叶，包装不会进入已有包装再次包裹。计划检查和改写仅走普通 children 及其表达式，不自动打开嵌套计划；子查询暴露的 outerAttrs/joinCond 仍是表达式孩子。C++ 返回 Expression::Ptr，避免原 Scala 泛型向下转换对根节点类型的假定；计划重写保留原计划族 Ptr。这些 helper 不执行计算，不选择分布、Gather 或 Task 数。

本增量实际核读固定 subquery.scala 的 companion 与上述 SubExprUtils 方法、basicLogicalOperators.scala 的 Filter 消费，以及 ResolveSubquerySuite 的 SPARK-36028、嵌套 lateral 和结构字段外部引用场景。`catalyst_analysis_helper` 以已有测试派生类验证普通包装、joinCond 区别、内部计划隔离、外部引用剥离/包装、序列顺序及重复、不可变性与无改写身份；没有运行上游 JVM suite。当前[ResolveSubquery](catalyst-rules.md#resolve-subquery)、具体[Scalar/List/Exists/Lateral 描述](#optimized-integrity)及[outer引用提取](catalyst-rules.md#resolve-subquery)、[相关性事实](catalyst-rules.md#subquery-correlation)已有；完整ValidateSubqueryExpression/CheckAnalysis及Filter物理执行不由本节组件证明完成。


<a id="statistics-foundation"></a>
## Statistics 值对象与估算辅助

已核读固定 Spark 的完整 Statistics.scala、EstimationUtils 的 updateStat/getOutputMap/getSizePerRow、LogicalPlanStats、BasicStatsPlanVisitor 与 BasicStatsEstimationSuite 的基础统计和缓存配置场景；SizeInBytesOnlyStatsPlanVisitor 与 LogicalPlanVisitor 已核读全文。当前迁移 Statistics/ColumnStat/Histogram/HistogramBin 值对象、updateCountStats、上述三项辅助函数、[getOutputSize](#unary-statistics)及诊断文本；统计缓存组成见下一节；LocalRelation 的原生类型宽度适配见下节；其他具名节点估算、完整 CBO 或 AQE 统计消费仍未闭合。

- `size_in_bytes`、可选 `row_count`、列 distinct/null 计数采用任意精度 BigInt；未知字段用 optional，定义为零不能视作未知。DUMMY 保持 Long.MaxValue 字节和未知行数。
- `min/max` 使用 DuckDB Value，包含其原生 LogicalType；相等比较保留类型和 NULL 区别。长度是可选 64 位值，Catalog 统计版本保持固定上游版本 2。Catalog 字符串/持久化适配尚未实现，不能直接宣称兼容 Spark metastore。
- 更新先选择 updatedColumnStat 或旧对象，再仅更新 distinct/null；行数减少且旧/新计数均已知、新计数大于 1 才缩放，分子使用**旧计数**。保留 Spark 中间 BigDecimal 的上下文舍入，而不是擅自改为精确有理数的最终 ceil。
- 额外核对 Spark pom 指定 Scala 2.13.16 的 [BigDecimal.scala](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/math/BigDecimal.scala)：BigInt 构造精度为 max(34, 左操作数十进制位数)，乘法与除法各按该精度 HALF_EVEN，然后 Spark CEILING 到整数。C++ 的私有整数辅助实现这一语言原语适配，不定义 SQL decimal 运算。诊断 rowCount 则是 Spark 明确指定的三位 HALF_UP。
- 输出统计按 AttributeMap 的完整 ExprId 查找，只保留已知输出列，并使用当前输出 Attribute 代表；Histogram 深比较 bins。C++ hash 保证相等对象相同 hash，不承诺 JVM 的数字 hash 值或持久化格式。

任意精度后端采用[固定 Boost 头文件](../../third_party/boost/README.md)；SQL 值、函数与类型仍由 DuckDB 提供。当前剩余范围仍含 toCatalogColumnStat、LZ4 HistogramSerializer 等目录/序列化边界；getAliasStats/getSizePerRow/getOutputSize 已有真实实现，并由 ProjectEstimation 与 size-only 访客消费，相关估算器见下文当前分节。不能将基础值对象测试扩大成统计全链路完成，也不能用占位实现宣称剩余项已迁。

[statistics_test.cpp](../../modules/query/catalyst/tests/statistics_test.cpp) 经 runner `catalyst_statistics` 验证大于 128 位的计数、未知/零、更新保留、0/1/未知不缩放、中间舍入先于 ceil、类型化边界、输出身份、Histogram 比较和诊断文本。它不是 BasicStatsEstimationSuite 全量移植；尚未运行 Spark JVM oracle、实际 LP 访客、SQL 或运行时统计链路。

<a id="statistics-cache"></a>
## LogicalPlanStats 缓存组成

[logical_plan_stats.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp) 直接对应固定上游 LogicalPlanStats.scala 的完整 trait。CRTP 表达 self: LogicalPlan，与 QueryPlan/AnalysisHelper 一致。`stats` 可由节点覆盖；`invalidate_stats_cache` 为 final，当前缓存是实际字段 tuple 中的 optional StatisticsStored；诊断后缀通过只读 cached_statistics 恢复本帧值，不因打印触发估算。StatisticsStored 的 attribute_stats 持真实 AttributeMapStored 图边，native 计数/列统计经过明确资格归一化。

C++ 通过 `StatisticsOptions` 显式传入调用时查询配置快照，与已有 RuleExecutor 的配置适配一致。缓存为空时按 `cbo_enabled` 选择 BasicStatsPlanVisitor 或 SizeInBytesOnlyStatsPlanVisitor；缓存非空时忽略新的选项。配置变更本身不触发重算，必须显式失效，不能悄悄变成按配置分别缓存。访客失败时当前节点仍为空；此前已计算的孩子缓存保持。返回 Statistics 值副本符合本模块值对象的 C++ 表达，调用方修改副本不能改写缓存。

失效先清当前节点，再递归所有普通 children，包括共享子树；不进入表达式所持的子查询计划，不计算新统计、不去重并改变遍历，也不把未知值改成零。保持 Spark 该可变缓存本身无并发同步的合同，不能把它当作同一计划上并发估算/失效的线程安全服务。

正式 LogicalPlan 的两个生产访客已提供 specialization 并使用完整访客接口，当前实现源码 default、下文 Filter 仅字节及 [CBO 估算](#filter-estimation)、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except、Distinct/Union 仅字节及 [Join 字节分支](#join-statistics)；其他具名统计分支仍明确报未移植。其余具体估算器仍待接入，不提供临时空实现或将具名节点统一估算。测试 [logical_plan_stats_test.cpp](../../modules/query/catalyst/tests/logical_plan_stats_test.cpp) 通过 `catalyst_logical_plan_stats` 注册，使用测试计划及访客特化，验证首次配置/双向切换、缓存命中不遍历、普通孩子递归失效、共享孩子、异常重试、已成功孩子保留、子查询边界及 stats 覆盖的虚分派。它只证明缓存 trait；正式 LogicalPlan 及 default 访客的证据见下节，不能计作完整 BasicStatsPlanVisitor 已实现。

完整 SizeInBytesOnlyStatsPlanVisitor 的已核读依赖包括：UnaryNode 按行宽比例估算、全局无分组 Aggregate 单行、Global/LocalLimit 与 Offset/Tail 的差异、半/反 Join 及唯一键大小分支、Sample 比例、Union 求和、Repartition/Sort 透传及 [WithCTE 主查询透传](#cte-operators)。其余分支按这些节点和原始估算合同接入，不以一个“通用估算”覆盖这些分支。

<a id="distinct-key-foundation"></a>
## LogicalPlanDistinctKeys 与访客辅助

已核读固定 LogicalPlanDistinctKeys.scala、DistinctKeyVisitor.scala 及完整 DistinctKeyVisitorSuite.scala，并核对 SQLConf 中 `spark.sql.optimizer.propagateDistinctKeys.enabled` 默认 true。当前迁移惰性组成与访客私有的 addDistinctKey/projectDistinctKeys；全节点访客尚未实现；正式 LogicalPlan 的 specialization 当前实现源码 default、Project/Filter/行数边界及 [Join 分支](#join-statistics)，不能将夹具特化登记为其他节点的生产唯一性推导。

`DistinctKeys` 是以 ExpressionSet 语义相等/哈希为键的集合，不另用显示列名或输出位置作身份。空集合表示没有已知唯一键，包含一个空 ExpressionSet 则表示空键已唯一（全局聚合等最多一行的情况）。加入新键时，已有子集使新键冗余；否则删除现有超集再加入新键，空键因此支配任何非空键。这是上游最小集合维护机制，不遍历枚举所有可能的唯一列组合。

投影先构造输出 Attribute 的 ExpressionSet，再将确定性 Alias 按 child.canonicalized 建表。对每个已知键递归重写匹配表达式为别名 Attribute，保留改写后仍为输出子集的键，同时保留仍能直接输出的原键。丢失复合键中的一列不能继续证明唯一。相同表达式存在多个别名时保持上游 toMap 的最后一个代表，未扩展其源码 TODO；不凭非确定性 Alias 或同名异 ExprId 的列建立证明。两个私有函数通过 detail 边界供后续正式访客复用，没有增加第二套规划策略。

惰性组成使用 `std::call_once` 对应 Scala lazy val：首次成功读取捕获 `DistinctKeyOptions` 快照；关闭时返回空集合且不调用访客，之后改选项不会重算。失败不发布结果，下一次可以重试；并发读取共享一次成功计算。它没有统计缓存那样的失效 API，不能因 CBO 统计失效而擅自重置唯一键事实。配置通过显式快照适配，不引入进程全局 SQLConf。

[distinct_keys_test.cpp](../../modules/query/catalyst/tests/distinct_keys_test.cpp) 经 runner `catalyst_distinct_keys` 验证空键/无信息、最小集合、顺序无关哈希、复合键裁剪、原键/别名键并存、部分/重复别名、确定性表达式、同名异身份、非确定性拒绝、开关惰性、异常重试与 16 线程单次发布。对应上游 Aggregate/Project 测试中的集合行为；该集合用例未执行真实 Aggregate/Join 或 Spark JVM suite；正式 Project 分支另见下节。

剩余按 DistinctKeyVisitor 原分支接入：其他集合算子的键构造，半/反 Join 和匹配唯一等值键的内/外 Join，Sample 的有无放回区别，以及 Repartition/Window 的传播；[WithCTE](#cte-operators) 已按源接入主查询唯一键传播。禁止先用统一透传或全部空集合代替这些合同。

<a id="join-type-descriptors"></a>
## Join 类型描述

已核读固定 joinTypes.scala 全文和 JoinTypesTest.scala 全部测试，以及 DataFrameAsOfJoinSuite 的不支持方向错误场景。[join_types.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/join_types.hpp)保持 JoinType/InnerLike 的家族关系，C++ 构造权限与 final 类限制派生范围；Inner/Cross、外连接、LeftSemi/LeftAnti/LeftSingle、ExistenceJoin/NaturalJoin/UsingJoin 均为独立描述类型，不合并为会丢失字段的 enum。无负载 case object 的解析结果使用共享单例，结构相等和哈希不依赖调用者是否直接构造了同类描述。

- InnerLike 仅含 Inner/Cross，explicitCartesian 分别为 false/true。LeftSingle 保留内部类型，不加入用户类型解析器。
- ExistenceJoin 携带原生 Attribute，按其结构相等比较，保留完整身份；它只用于后期优化/物理规划，不支持生成 SQL。LeftExistence 提取 LeftSemi/LeftAnti/ExistenceJoin，LeftSemiOrAnti 仅提取前两者，均返回原对象。
- NaturalJoin 只允许 Inner/LeftOuter/RightOuter/FullOuter；UsingJoin 另允许 LeftSemi/LeftAnti/Cross。包装类型的嵌套不自动解包放行，usingColumns 保持顺序、重复、原名及空列表，不在描述层提前解析或去重。
- 普通 Join 和 Lateral 的描述字符串按上游做大小写与全部下划线规范化，不去空白。支持 token 为 ASCII，C++ 不依赖进程 locale。Lateral 仅允许 Inner/LeftOuter/Cross，拒绝时使用自己的较窄支持列表。
- AsOf 的 Forward/Backward/Nearest 为无负载的封闭值，只规范大小写，不去下划线或空白；这里只定义方向，不实现 AsOf 计算和 tolerance/匹配规则。

JoinTypeAnalysisError 是 AnalysisException 的 C++ 异常传输适配，保留 `UNSUPPORTED_JOIN_TYPE`/`0A000` 和 `AS_OF_JOIN.UNSUPPORTED_DIRECTION`/`42604`、原输入及顺序固定的 supported 参数，尚未接通前端错误交付。构造前置条件使用 invalid_argument，ExistenceJoin 的 SQL 生成拒绝使用 logic_error；未移植整个 Spark 异常格式化设施。C++ hash 只承诺结构相等的一致性，不承诺 JVM hash 数字或跨进程持久格式。Attribute 的诊断文字沿现有 C++ 树格式，SQL 标签保持上游原文。

[join_types_test.cpp](../../modules/query/catalyst/tests/join_types_test.cpp) 经 `catalyst_join_types` 覆盖 JoinTypesTest 的全部描述别名/错误场景，并补充大小写/下划线/空白、层级与 explicitCartesian、Natural/Using 许可及拒绝、列序与重复、Existence 字段/提取器/SQL 拒绝、Lateral 支持边界和 AsOf 错误参数。未运行 Spark JVM suite，未证明任何 Join 节点分析、SQL 执行、策略选择或分布式 Join 能力。

<a id="join-hints"></a>
## Join 提示值对象与合并

已核读固定 hints.scala 全文、ResolveHintsSuite 的别名/作用域测试、JoinHintSuite 的 hint merge/nested hint 与相关告警测试；Join 类型的实现范围见[Join 描述](#join-type-descriptors)。当前完成 HintInfo、JoinHint、七种 JoinStrategyHint、四种用户策略的集合、HintErrorHandler 五种回调及 AggregateHint/WindowHint/SortHint 抽象标记。UnresolvedHint/ResolvedHint 已随下文提示节点接入；ResolveHints 的匹配/分析和物理策略仍未接入。

Spark 的策略 case object 无负载，C++ 使用封闭值类型保存身份，保留 displayName、hintAliases 与 strategies 的职责；四种用户策略为 BROADCAST、SHUFFLE_MERGE、SHUFFLE_HASH、SHUFFLE_REPLICATE_NL，三个内部提示没有用户别名，也不加入用户集合。别名原文及大小写保持上游，识别/大小写规范化归分析规则。本类型不提前选择实际 Join 算法。

`HintInfo.merge` 在双方策略均存在且不同时先调用 `hint_overridden(other)`，再保留当前对象策略；当前未定义才采用 other。相同策略不回调，回调异常直接传播，两个输入不修改。这不同于物理规划阶段 Join 两侧的 BROADCAST/MERGE/HASH/REPLICATE 优先级，不能在 merge 中偷换成优先级比较。

JoinHint 的左右 Option 独立，NONE 两侧均不存在；`Some(HintInfo(None))` 仍是存在的提示，不能折叠成 NONE。字符串保留左右顺序和源格式。HintErrorHandler 为显式抽象回调，不在值对象内固定“忽略/告警/报错”策略。原 Seq[Any] 仅以 std::any 适配诊断参数，不是 SQL 值或行传输格式。

[hints_test.cpp](../../modules/query/catalyst/tests/hints_test.cpp) 通过 `catalyst_hints` 验证用户/内部策略和别名、合并优先方向、回调对象与异常、输入保留、Option 存在性及诊断。`catalyst_analysis_helper` 补充实际 HintInfo 在 SubqueryExpression 测试派生类中的存取/替换，保持 plan/exprId/outerAttrs/joinCond；表达式库继续仅前置声明 HintInfo，不反向依赖计划库。未运行 Spark JVM JoinHintSuite，没有提示解析、范围匹配、规则消除、具体子查询规范化或物理策略选择的生产证明。

## 验证与剩余接入

[analysis_helper_test.cpp](../../modules/query/catalyst/tests/analysis_helper_test.cpp) 通过 runner 的 `catalyst_analysis_helper` 注册。它使用生产 AnalysisHelper/SubqueryExpression 与测试计划族，覆盖 AnalysisHelperSuite 的普通/方向 resolve、完整和部分 analyzed 跳过、表达式递归、分析期 transform 拒绝及 resolve/显式许可，并补充：

- analyzed 与 resolved 区分、普通改写标记重置、全部及部分 clone 标记继承、标记不跨入子查询。
- 基类引用不能绕过分析断言；作用域异常恢复、嵌套深度及线程隔离；测试模式在各线程一致。
- Origin/tags、条件与 known/unknown RuleId 剪枝、空规则结果拒绝。
- 输出改写跳过已分析子树、未解析输出不强读、子查询 outerAttrs/joinCond 区分、只进入 SubqueryExpression、已分析子查询跳过和外部引用更新许可。

没有执行 Spark JVM suite，没有 SQL/PG、统计/CBO、约束推导、完整 CheckAnalysis 或 Task 运行证明。早期小型 LP 原型已退役，不计为本模块的实现或验证。下一步继续补齐其余节点及真实 Analyzer/CheckAnalysis 消费，不能用分析标记或接口测试通过宣布整个模块已完成。

<a id="query-plan-constraints"></a>
## QueryPlanConstraints 与 ConstraintHelper

已核读固定 QueryPlanConstraints.scala 全文，以及 ConstraintPropagationSuite 的推导、Cast、非确定性、非空和开关场景；InferFiltersFromConstraintsSuite 的 Cast 高/低类型方向用例也已核对。本节维护该 trait/helper；正式 Project/Filter/Join 的接入见各自节点小节，InferFiltersFromConstraints 规则及完整生产分析链路仍未接通。比较描述和原生事实归[表达式模块](catalyst-expressions.md#binaryoperator-与比较表达式)。

constraints 是独立惰性值，开启时依次合并 validConstraints、inferAdditionalConstraints(valid)、constructIsNotNullConstraints(valid,output)，最后仅保留非空引用、属于 outputSet 且 deterministic 的表达式。两个推导 helper 都以原 valid 集合作输入，不把前一步新条件投入下一步，也不在 helper 内建立另一个 fixed point。可关闭配置默认 true 来自固定 SQLConf；C++ 接收查询快照，首次成功读取决定缓存。关闭时不计算 validConstraints；后续改选项不重算。

Scala 的 validConstraints lazy val 也有自己的发布/重试状态。C++ 以受保护的惰性 accessor 加 `compute_valid_constraints` 覆盖点实现：若 valid 已成功而后续 constraints 计算失败，重试继续使用已有 valid；若 valid 自己失败，下次重新计算。两个缓存不提供统计式的失效 API；输出和表达式不可变，重写生成新节点时取得新缓存。规划图迁移分支中，首次读取及发布由单owner executor串行访问，两个缓存分别以受管字段保存实际表达式；外部并发调用通过显式Root在owner内借用，不跨线程携带Borrow。返回ExpressionSet的owner局部视图不泄漏可变缓存。主分支尚未合入全图迁移时仍保原call_once版本。

等式替换先排除 IsNotNull。Attribute = Attribute 双向替换；Cast(Attribute) = Attribute 或其反向书写，仅将未转换的那个 Attribute 替换为 Cast 表达式，不生成逆向 cast。每个等式的候选先去掉自身及同一对孩子的 EqualNullSafe，避免产生无用自反条件而破坏 Once 幂等性；使用当前等式的原生类型事实构造等价元描述。替换采用 semanticEquals 的普通下行表达式改写，最终去掉输入中已有的条件。后端未证明 substitution_safe 的域不触发该步骤；当前原生整数已接入，collation 字符串和浮点有实际反例，不能把未知域当作通用值身份。

非空推导对 IsNotNull 根扫描其 child，否则扫描整个条件。Attribute 直接产生对应 IsNotNull；纯 GetStructField/GetArrayStructFields 链保留最外层 ExtractValue，而不擅自强化为父对象非空；其他 nullIntolerant 节点递归孩子。普通 GetArrayItem 不属于 extract-only 链。随后加入 output 的已证明非 nullable 属性，最后减去原约束。EqualNullSafe、双层 IsNotNull 不产生错误的 child 非空证明；Cast 的 nullIntolerant 事实来自原生绑定，UNION 等特殊 NULL 处理不照抄 Spark 的 blanket true。

`catalyst_constraints` 使用测试计划夹具组合实际 trait，验证双向/单向/单轮推导、NULL-safe 自反排除、嵌套字段与数组索引、常量/输出范围/非确定性过滤、开关首次缓存、两层失败重试和并发发布；推导出的条件进入永久表达式编译，在含 NULL/重复/不匹配输入的真实原生批次上验证对所有源条件选中行成立。夹具不是正式 LogicalPlan 或 SQL Filter/Join 节点；其他节点的 validConstraints、跨类型域证明及实际优化规则仍待移植，不以本组通过代替整个约束传播能力完成。

原constraints注册夹具已迁移真实NodeFactory/Trace：输出、valid集合及两层缓存均在同一owner图内，错误计数与fail开关保原行为。原12线程并发检查通过同一Root向owner派发，每次仅返回bool/整数，仍要求12次成功且compute一次；不把串行owner访问声称为并行规划。原36处check、4处rejects与全部字符串预期保持；未改产品约束推导；首轮三目标编译通过，但Constraints/InSet链接失败，基础AnalysisException适配误归高层analysis实现库，已按原expressions owner拆回，Extended计划附件仍留analysis；无反向依赖或异常身份合同变化。首轮零测试执行；collector91eb600f9的约束/模式及错误合同六项记录六项构建及实际执行均通过，包含原生等价、12线程owner派发、两层失败重试、原异常类型/cause/计划身份及模块边界。新独立审查未执行，不扩大为完整约束传播/默认生产验收。

<a id="logical-plan-main"></a>
## 正式 LogicalPlan 主类与节点形状

已核读固定 LogicalPlan.scala 主类、三种形状、UnaryNode 别名辅助和 ExposesMetadataColumns，以及 LogicalPlanSuite 的普通改写、streaming、惰性表达式与 maxRows 场景。主类复用此前移植的组成，形成实际 `TreeNode<LogicalPlan>` 家族，不依赖已退役的小型 LP 原型；当前仍没有生产消费者。

resolved 是惰性的全部普通 expressions 已解析且全部普通 children 已解析；analyzed 继续由 AnalysisHelper 独立维护。resolved 不检查游离引用或聚合合法性，不能替代尚未完整迁入的 LogicalPlanIntegrity/CheckAnalysis。状态前缀先检查 unresolved（`'`），然后保留 QueryPlan 的非法输入标记（`!`），无祖先标记且普通孩子传播 streaming 时才显示 `~`。streaming 只保留源计划元信息，不增加流计算支持；表达式所持子查询不是普通孩子。

maxRows 默认未知，maxRowsPerPartition 默认调用实际节点的 maxRows；不将行数上界统一透传给所有 unary 节点。refresh 依普通 children 顺序调用，不去重共享孩子，不进入子查询，也不自动重置统计/约束等其他缓存；具体数据源刷新归各叶。sameOutput 按长度、顺序和 Attribute.semanticEquals 比较，而不是列名。诊断后缀只显示已缓存统计，不为打印执行估算。

四个 AttributeSeq 惰性快照分开维护 child 普通/metadata 与自身 output 普通/metadata。普通输出用 fromNormalOutput 解除元信息限定访问；metadata 输出保留限制。resolve/resolveChildren 先查普通输出，无候选才查 metadata；普通歧义直接传播。resolveQuoted 使用已迁入的反引号名称拆分，resolveSchema 只按名称解析 AttributeReference 并用请求字段 metadata 覆盖，未变为 schema 类型校验器。getMetadataAttributeByName 按逻辑名查 metadataOutput ++ output 的第一个候选，保留指定 resolver 参数方向；未找到时 distinct 逻辑名、最多五个建议以及 UNRESOLVED_COLUMN 的 42703 条件按源码交付。嵌套 schema 和缺失字段保留原 legacy 条件/参数；完整异常类别、Origin/PG 排版仍未迁移。

LeafNode 产生 outputSet，未覆盖 computeStats 的叶按源条件明确拒绝。UnaryNode 默认传播孩子 constraints；getAllValidConstraints 保留 literal Alias 的 NULL-safe 等式，以及确定性 Alias 的原约束、重写约束和表达式等式。这里不在 plans 库私下绑定引擎：C++ 显式传入类型化 NULL-safe EqualityFactory，工厂须返回已原生绑定且保持原操作数的描述；计划库依赖方向仍仅为 expressions。BinaryNode 只保留左右形状。ExposesMetadataColumns 在 output 已含元信息列时优先返回它们，否则按 resolver 对普通输出名逐次加下划线避冲突，或在禁止改名时抑制冲突；不额外消除 metadata 候选之间的重名，保留源码边界。 通用多态识别由ExposesMetadataColumnsBase提供，模板仍保留原节点族；输入传播消费见[AddMetadataColumns](catalyst-rules.md#add-metadata-columns)。

OneRowRelation 来自固定 basicLogicalOperators.scala：空 output、maxRows=1、computeStats 字节=1 且 rowCount 未知；没有从 maxRows 额外发明统计或唯一键。C++ 显式复制不依赖 Scala 反射，仍经通用 make_copy 保留 tags，clone 保留分析标记。PLAN_ID_TAG / IS_METADATA_COL 仅迁入标签身份，未接 Spark Connect。

## LogicalPlanVisitor 与当前默认分支

实际核读固定 LogicalPlanVisitor.scala 全文和三个访客的原 default 路径。C++ 以类型化双分派替代 Scala match，保留同一组 23 个具名 case 和 default；每次 visit 有独立结果槽，递归不会覆盖外层结果；未选 case 或多次选 case 明确拒绝。具名节点以后覆盖 dispatch 选择其对应 case，不能走通用估算来掩盖分支遗漏。

当前仅迁入这些源码默认策略：统计叶调用 computeStats；其他未知节点的 sizeInBytes 为正孩子字节的乘积，BasicStats 在孩子行数全已知时取正行数的乘积，否则未知，SizeInBytesOnly 不传播行数。按源码保留零值过滤，不擅改为另一个估算器。调用时的 CBO 快照仍传给孩子，访问 SizeInBytesOnly 的 fallback 不因 CBO=true 而携带行数。DistinctKeyVisitor.default 返回无已知键，不从 maxRows 或普通孩子猜测唯一性。Filter 的仅字节估算/未知行数 CBO 回退、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节统计已接入，[Pivot 的两个 default 统计及默认唯一键分支](#pivot-node)也已接入；其余具名统计分支仍报未移植；唯一键除 Project/Filter/GlobalLimit/LocalLimit/Offset/Tail/Sort/Aggregate/Intersect/Except/Distinct/Union/Repartition/RepartitionByExpression/RebalancePartitions/Pivot 外的分支也未接通；它们的声明及错误不能登记为分支移植完成。AliasAware/OrderPreserving 已随 Project 接通；[LogicalQueryStage及统计交接](spark-aqe.md)已有独立实现；其AQE事件/重优化与其余完整性/生产PP组合仍待接通。

[catalyst_logical_plan](../../modules/query/catalyst/tests/logical_plan_test.cpp) 验证正式类组合、真实 OneRowRelation、零参数复制/tags/analysis、普通改写与 Analyzer 保护、resolved/非法/streaming 前缀、子查询及 refresh 边界、maxRows 未知和 sameOutput 顺序；解析验证普通/metadata 优先级、逻辑名/物理名、已合并输出、限定访问、引用名称、schema metadata 和错误；另验证默认估算、首次缓存/失效、suffix 无求值、副本/零值语义、约束传播、原生绑定 Alias 等式和无效工厂拒绝。该测试中的数据源、单/双子节点是夹具；正式 Project 另由 catalyst_project 覆盖。该组未运行具名访客分支、完整 SQL/PG/分布式或恢复路径，不以该组通过宣布完整 LogicalPlan 模块或规划框架完成。

<a id="project-alias-ordering"></a>
## Project 与别名排序投影

已核读固定 basicLogicalOperators.scala 的 Project 类、LogicalPlan.scala 的 OrderPreservingUnaryNode、AliasAwareOutputExpression.scala 全文，以及 ProjectedOrderingAndPartitioningSuite 的 SPARK-42049 多别名/多引用、0/1/2/5 候选限制和 SPARK-46609 爆炸限制场景；同时核对 ProjectEstimation 与 EstimationUtils 的依赖边界。当前迁移 [Project](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及其[实现](../../modules/query/catalyst/src/plans/logical/basic_logical_operators.cpp)、OrderPreservingUnaryNode 和[别名投影组成](../../modules/query/catalyst/include/lemo/catalyst/plans/alias_aware_output_expression.hpp)。没有继续扩展旧原型 LP。

Project/SubqueryAlias 当前的 managed 构造、字段和验证状态见本页开头；原 source→Project prepared 快照的语义证据保留为历史来源：source2 记录与ingress 补验记录，不作为本批 GC/Member 的运行证明。实际 native parser 与默认优化器消费者须在整图构造闭包中同步切换，不能由局部工厂改动宣称生产入口已经通过。AliasAware 共享组成将别名索引存为真实 Member map，惰性替代序列通过 PlanningClosure 的明确 Stored captures 保存 map/output set，并由 PlanningSequence 保留原 replay 与候选限制；没有将惰性候选计算改成 eager。

Project 保留 projectList/child 字段、输出身份、两个 maxRows 上界、PROJECT pattern、metadata 隐藏输出标签和 immutable copy。resolved 在普通表达式/孩子解析后排除当前表达式作用域内的 Aggregate/Generator/Window；Aggregate 使用正式 AggregateExpression 类型识别，Generator 同样检查真实类型；Window 同样检查真实 WindowExpression 类型；不能用混入子查询计划的 subtree bits 误拒绝外层 Project。canonicalization 只在列数/顺序不变且仅改名/ExprId 的情况下剥掉自身；显式 metadata（包括显式空 metadata）、qualifier 或不可继承键阻止 Alias 分支的剥离。其他情况沿 QueryPlan 的规范化。Project companion 的 matchSchema/reconcile/reorderFields 尚未迁移，不能把普通输出构造当成 schema 对齐能力。

validConstraints 消费查询级 ConstraintOptions.null_safe_equality 服务，通过原 UnaryNode 算法生成原生已绑定的别名等式；callback 在计算时同步使用，计划缓存只保留描述，不保存连接或函数指针。未提供服务时，确需生成别名等式的访问明确拒绝并允许重试；关闭约束传播不调用服务。Project 的 typed DistinctKeyVisitor 已接通原 projectDistinctKeys，保留输出裁剪及确定性别名规则。[ProjectEstimation及常量Alias统计](#project-aggregate-estimation)与[getSizePerRow/getOutputSize及native宽度适配](#unary-statistics)已有真实visitor消费者；缺失原生求值/类型资格时明确拒绝，完整配置环境与默认生产安装仍未闭合，不以限定估算器冒充完整CBO或用JVM大小常数代替native宽度。

AliasAwareOutputExpression 反序收集 Alias（后声明者优先），再在桶未满时加入直接输出 Attribute；每个桶按 SQLConf 固定 candidate limit（默认 100）截断。源码允许零/负数，仍保留空 alias 桶，不擅改成参数错误或无别名。projectExpression 经原 multiTransformDown 惰性枚举；映射非叶表达式时保留原表达式替代，遇到无法映射且非输出的 Attribute 剪枝。C++ lazy closure 拥有不可变 alias map/outputSet 快照，可在原计划对象销毁后继续消费，不保留悬空 this。

AliasAwareQueryOutputOrdering 按每个 SortOrder 的 primary ++ sameOrderExpressions 枚举投影，canonical 去重后取候选上限，保留方向与显式 NULL 顺序；第一个无法保留的排序键截断整个后缀。无 Alias 时只过滤引用不属于当前输出的孩子，仍保留等价键、重复与同一前缀规则。OrderPreservingUnaryNode 默认使用孩子 output 与 outputOrdering，Project 覆盖 outputExpressions 为 projectList。这是排序保证投影，不迁入物理排序或分区执行。

**必要后端适配：** Spark 的 strip 钩子会剥 Empty2Null。固定 DuckDB 下，原值按 ASC NULLS LAST 排序后再把空串转 NULL，可得到 NULL 在非空值之前的序列，因此不能无条件发布原顺序保证。钩子和原算法保留，但 AliasProjectionOptions.empty_to_null_ordering_compatible 默认 false；只有调用方证明具体排序域兼容时才允许剥离；孩子引用或表达式改写后清除旧证明，不能将旧排序域证明复用到新计划。未知域保留原计算描述，最多减少优化机会，不退成单 task。测试保留真实原生反例及已兼容域的钩子路径；该布尔快照不是已完成的全类型排序证明或 PG 公开开关。

[catalyst_project](../../modules/engine/duckdb/tests/project_test.cpp) 使用正式 Project 验证输出/复制/边界、纯改名剥离及 metadata 保护、内部子查询作用域、生成器拒绝、查询级约束绑定和首次失败重试、真实唯一键访客；验证多别名优先级、0/1/2/5/负候选限制、等价键、排序前缀、惰性笛卡尔积和计划销毁后的 lazy 生命周期。原生 Empty2Null 的值/NULL、字节空串、变长输入单次求值及排序反例也在同组执行。数据源是夹具，尚无正式 Scan、Project/Filter 物理实现或完整 Task lowering；未执行 Spark JVM、PG 或分布式排序/分区验收。


## Filter 逻辑节点

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)的 Filter 直接移植固定 basicLogicalOperators.scala：持有 condition/child，继承 OrderPreservingUnaryNode 与 PredicateHelper，输出字段身份来自孩子；只有精确 Boolean FALSE Literal 把 maxRows/maxRowsPerPartition 变为 0，NULL、可折叠 FALSE 表达式与整数 0 不扩大此特例。源类不在 resolved 中验证条件 Boolean，这由尚待移植的 CheckAnalysis 拥有；不能把描述已解析写成 SQL 条件已通过分析。

validConstraints 取孩子 constraints 与拆分后的 conjuncts 并集，排除包含相关子查询的整个 conjunct，再经公共 QueryPlanConstraints 的确定性/引用范围验收。Or 中包含相关子查询时不会只保留 Or 的另一半。DistinctKeyVisitor 的真实 Filter 分支透传孩子唯一键，保持传播开关的惰性快照；依据实际核读的 DistinctKeyVisitor.scala 与 DistinctKeyVisitorSuite 的 Filter 场景。Filter 统计已接入固定 SizeInBytesOnlyStatsPlanVisitor.visitUnaryNode 的规则：Filter.output 与 child.output 相同，输入/输出行宽比例精确为 1，因而只保留孩子字节数，零字节修正为 1；新建 Statistics 清除行数、列统计和运行时标志。这里采用源码公式的精确约简，不用 DuckDB TupleDataLayout 的固定槽位或 JVM UTF8String 常数替代可变数据宽度。BasicStatsPlanVisitor 在孩子行数未知时，按 FilterEstimation 返回 None 后的原 fallback 使用同一规则；孩子行数已知时，已接入[FilterEstimation 主估算器](#filter-estimation)的选择率与列统计更新。

[catalyst_filter](../../modules/engine/duckdb/tests/filter_test.cpp)使用真实 Filter 与测试数据源/子查询，验证输出/两个行数上界、FALSE/NULL/整数边界、约束开关/相关子查询排除、排序与唯一键传播、复制及条件重写、仅字节估算、零字节/大整数、丢弃列统计与 runtime 标志、未知行数 CBO 回退、已知行数 CBO 拒绝及重试。测试没有正式扫描/Filter lowering、PG、分布式 Task 或上游 JVM 运行证据。普通 Filter 不引入分区要求、Gather 或 task 数选择；后续仍须接入 Analyzer/CheckAnalysis、原统计估算机制与物理规划。


正式 Filter 已由[CombineFilters](catalyst-rules.md#combinefilters)消费，规则的逐 conjunct 确定性/异常门禁及原生选择向量对照见该 owner；完整谓词下推与 Task backend 尚未接通。

规划图迁移分支已适配原catalyst_filter注册夹具：Source输出与Statistics通过FieldCodec/Trace，相关Query保原SubqueryExpression的真实计划及outer attrs，Filter/Boolean/比较节点统一NodeFactory。原39处check、3处rejects和全部字符串预期保留，包括相关子查询排除、默认/关闭缓存、任意精度统计、Boolean/NULL原生真值表和抛错子项；未改产品规则；首轮旧weak_ptr立即过期断言不适用实际强Member originalRoot。已核固定Expression.scala:1309、1330–1365，将此处改为跨frame/GC保实际根身份及原返回类型的Root寿命检查；其余原断言保持，首轮零测试执行；collector370c1940f的Empty/Filter/Union集中记录三项构建及原场景执行通过，包括新增跨frame/GC实际根身份边界。新独立审查未执行，不作为完整默认分析/优化链验收。

## Join 逻辑节点

[Join 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[join.cpp](../../modules/query/catalyst/src/plans/logical/join.cpp)按固定 basicLogicalOperators.scala 的 Join companion 与 case class 移植，仍继承 BinaryNode/PredicateHelper，持有 left/right、独立 JoinType 描述、可选 condition 和 JoinHint。没有把 JoinType 压成局部执行枚举，亦不在 LP 选择 Join 算法、分布、Gather 或 task 数。

- computeOutput 保留原字段身份：普通内连接串接两侧；LeftOuter/LeftSingle 将右侧设可空，RightOuter 将左侧设可空，FullOuter 两侧设可空；semi/anti 仅左侧；ExistenceJoin 在左侧后加入原 exists 属性。metadataOutput 对左侧存在类仅保留左侧，其余按孩子顺序拼接，不把数据列的外连接 NULL 性变化套到元信息列。
- maxRows 仅在源类型分支有定义时计算。内/外连接使用 BigInt 乘积，并按保留侧或 full outer 两侧之和设下限；超出 int64 后返回未知，semi/anti 只需左侧上界；ExistenceJoin 和 Natural/Using 保持源未知分支。未覆写 maxRowsPerPartition，继续使用 LogicalPlan 默认调用实际 maxRows。
- resolvedExceptNatural 先检查孩子和条件已解析，再检查左右输出 ExprId 不相交及条件 Boolean；不因同名就冲突，也不在孩子未解析时强读类型。NaturalJoin/UsingJoin 在消除前仍 unresolved；模式按外层 JoinType 标识，不递归借用包装内部类型的模式。
- validConstraints 按原 join family 分支合并左右约束与 inner/semi 条件 conjuncts；anti、外连接和 existence 不把未匹配或不可见侧的条件误作事实。最终确定性/输出域过滤继续由公共 QueryPlanConstraints 拥有。规范化先执行通用孩子/表达式归一化，再仅清除 hint；原计划的提示和结构身份保持，普通描述省略完全缺失的提示。

本增量核读固定 Join/companion 全部实现、JoinType/HintInfo 既有描述，以及 ConstraintPropagationSuite 的 inner/semi/left/right/full outer 场景；输出/解析/溢出边界另按上述直接源码派生测试。[catalyst_join](../../modules/query/catalyst/tests/join_test.cpp)使用真实 Join 与测试叶节点，覆盖所有基本 join family 的字段与元信息、空侧与溢出、Natural/Using、重复身份/非 Boolean/未解析条件、约束开关与可见侧、提示归一化、复制和明确未支持访客。它不运行上游 JVM suite 或 DuckDB Join，不证明 PG、新物理 Join、JoinEstimation、ExtractEquiJoinKeys/唯一键推导或分布式实现已完成。


## Limit、Offset 与 Tail 行数边界

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[limits.cpp](../../modules/query/catalyst/src/plans/logical/limits.cpp)直接移植固定 basicLogicalOperators.scala 的 GlobalLimit、LocalLimit、Offset、Tail、Limit factory/extractor、OffsetAndLimit 和 LimitAndOffset。它们仍是原独立节点，未增加统一的临时 Limit 模型或自行选择 Gather。已核读全部对应源码、literals.scala 的 IntegerLiteral、DistinctKeyVisitor 相应分支/测试，以及 BasicStatsEstimationSuite 的 Local/GlobalLimit 与 Offset/Tail 场景。

GlobalLimit 继承 UnaryNode，输出字段身份与孩子相同；仅 IntegerLiteral 提供总行数上界，保留源字面量值，不擅取孩子上界的 min。GlobalLimit 不继承孩子的排序保证，因为物理协调/Shuffle 可破坏顺序。LocalLimit 继承 OrderPreservingUnaryNode，只提供每分区上界，总行数仍未知；Offset 由孩子总行数减去整数偏移并取非负，Tail 提供总行数上界，两者保留排序。Offset/Tail 没有 LIMIT 模式，Global/LocalLimit 才有。非负、可折叠及 SQL 类型合法性由尚未移植的 CheckAnalysis 拥有，构造描述或 resolved 不代表 SQL 已通过完整分析；Tail 的根节点使用限制仍待真实规划消费。

[IntegerLiteral](../../modules/query/catalyst/include/lemo/catalyst/expressions/literal.hpp)是精确结构提取器：只读取非 NULL 的原生 INTEGER Literal，不执行 Alias/Cast/函数，也不把 BIGINT 缩窄。此处移植 Spark 的 Int 字面量证明规则，不定义 DuckDB LIMIT 的最终支持类型；PG/DuckDB 原生宽整数适配及其上界证明尚待接入，未知证明不转换成 Gather。Offset 的 Long 减法和 OffsetAndLimit 的 Int 加法使用定义良好的无符号算术恢复源 JVM 环绕语义；负值等未分析描述仍须经过 CheckAnalysis 才能执行，不把元信息算术变成 SQL 求值器。

Limit.apply 保留 GlobalLimit(expr, LocalLimit(expr, child))；unapply 要求两层表达式结构相等。OffsetAndLimit 仅匹配 GlobalLimit -> Offset -> LocalLimit 且 local = global + offset，返回 offset/global/child；LimitAndOffset 匹配 Offset -> Limit，返回 limit/offset/child。没有把结构匹配改成任意语义等价或穿透其他节点。

唯一键访客按源分支：GlobalLimit/Offset 总上界 <= 1 时，每个输出列分别构成 singleton key，否则保留孩子键；空输出得到无 singleton keys。LocalLimit/Tail 只保留孩子键，LocalLimit(1) 不证明跨分区唯一；关闭传播继续由共同惰性组成处理。

[Local/GlobalLimit、Offset、Tail 统计](#unary-statistics)已接入原行数及输出宽度机制，CBO 对这些节点沿源 fallback。统计入口读取非 NULL INTEGER Literal，其他表达式通过显式原生 ConstantEvaluator 求值；这不扩展上方 IntegerLiteral/maxRows 的结构匹配域。LocalLimit 非零仍保留孩子总量，不将总行数压成单分区限制。

[catalyst_limits](../../modules/query/catalyst/tests/limits_test.cpp)通过真实节点与测试叶验证上述上界、未知/NULL/BIGINT/非字面量、元信息与排序、LIMIT 模式、组合匹配与溢出、不可变改写/复制、唯一键开关及局部/全局区别、零/非零 LocalLimit 统计和保留/清除字段。它没有执行 Spark JVM suite、DuckDB Limit、PG、物理协调/Shuffle 或跨分区 SQL，不证明完整 Limit/Offset 执行已经接通。


## Sort 逻辑节点

[Sort 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[sort.cpp](../../modules/query/catalyst/src/plans/logical/sort.cpp)按固定 basicLogicalOperators.scala 保留 order/global/child/可选 SortHint，继承 UnaryNode；没有在 LP 插入物理排序、Gather 或分区实现。输出字段/元信息/约束来自孩子，maxRows 保留孩子总上界；global=true 的 maxRowsPerPartition 使用总上界，false 使用孩子分区上界。outputOrdering 为完整显式 order，空 order 保持源行为；节点模式为 SORT，表达式改写仍须全部为 SortOrder。

排序 key 的原生门禁见[排序描述](catalyst-expressions.md#排序描述与满足关系)。未绑定 key 使 Sort unresolved；只有受原生支持的绑定描述才可通过该解析步骤，不能据此省去完整 CheckAnalysis/输入范围校验。Stats 的两个访客和 DistinctKeyVisitor 均按原分支返回孩子事实，保留 bytes、rowCount、列统计、runtime 与已知唯一键，不引入新的估算。Sort 的规范化保留 hint，与 Join 的忽略 hint 规则不同；当前 SortHint 只有抽象标记，C++ 用不可变对象引用表达，尚无具体提示的协议或物理策略消费。

已核读固定 Sort 类全文、LogicalPlanSuite 的 SPARK-37961 local/global 边界、Basic/SizeOnly/DistinctKeyVisitor 的 Sort 分支及原 SortOrder 合同。catalyst_sort 使用正式 Sort 与测试数据源验证绑定门禁、输出/元信息、全局/局部边界、排序描述、约束/统计/唯一键透传、复制/提示保留、空 order、非法表达式替换及 Project 别名投影的绑定事实。原生复杂类型证据仅为能力分派，不是实际复杂数据排序验收；没有 Spark JVM、PG、分布式物理 Sort 或 Task 排序的运行证据。


规划图迁移分支已完成原catalyst_sort注册夹具适配：Source输出经FieldCodec/Trace，Sort/SortOrder及原生绑定节点均使用真实NodeFactory；SortHint同样以受管对象保原元数据身份。原18处check、4处rejects和全部字符串预期保持，未改产品排序机制或类型覆盖；collector2e89a208a的Range/Local/Sort首轮报告中本项构建及原场景执行通过；与Local后继修正无源依赖变化，复用本项证据，不代替完整排序族，新独立审查未执行。

## Aggregate 逻辑节点

[Aggregate 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[aggregate.cpp](../../modules/query/catalyst/src/plans/logical/aggregate.cpp)移植固定 basicLogicalOperators.scala 的 case class，保留 groupingExpressions、aggregateExpressions（NamedExpression 投影列表）、child 与可选 AggregateHint，继承 UnaryNode；仍将分组列表和完整输出列表作为不同字段，不改成旧原型的 groups/calls 结构。实际聚合包装见[规划接口](catalyst-expressions.md#聚合规划接口与模式)。

output 来自完整 NamedExpression 列表，metadataOutput 为空；无分组时 maxRows=1，有分组时保留孩子总上界，maxRowsPerPartition 使用源默认调用实际 maxRows。resolved 验证普通表达式和孩子并排除当前表达式作用域中的窗口；它不代替 CheckAnalysis 的 GROUP BY/聚合嵌套/函数/过滤条件合法性检查。groupOnly 要求分组非空，输出解开一层 Alias 后均为 foldable 或与分组语义相同；分组非空、空投影仍按源码为 true。

validConstraints 排除任何含实际 AggregateExpression 的完整输出，再复用 UnaryNode.getAllValidConstraints；不为聚合结果生成普通别名等式。DistinctKeyVisitor 原分支先合入 grouping ExpressionSet，按原最小键规则处理孩子已有键，再通过完整输出投影；重复分组去重、裁剪复合键、已有更强键及 global Aggregate 的空键语义均保留。统计访客仍明确未移植；Aggregate companion 中 UnsafeRow 可变性/binary-stability/TypedImperativeAggregate 的物理选择辅助需要原生状态及键语义证据，尚未适配，不能据抽象缓冲字段宣称已支持 HashAggregate。

本增量核读固定 Aggregate case class/companion、DistinctKeyVisitor 的 Aggregate 分支、DistinctKeyVisitorSuite 全部 Aggregate 场景，以及既有 UnaryNode 约束算法。[catalyst_aggregate](../../modules/query/catalyst/tests/aggregate_test.cpp)验证真实节点输出与隐藏元信息、全局/分组行界、groupOnly、真实聚合结果排除与 Project 拒绝、分组键/空键/已有键的传播、字段边界改写、提示与复制、孩子统计能力缺失的明确拒绝；使用测试函数与叶节点，没有具体 DuckDB 聚合函数提供者、PP、状态 Shuffle、原生 Task 或 PG 新链路验收。


## SetOperation、Intersect 与 Except

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)和[set_operations.cpp](../../modules/query/catalyst/src/plans/logical/set_operations.cpp)按固定 basicLogicalOperators.scala 保留 SetOperation 二元基类及两个独立 isAll 节点。resolved 先验证孩子，再验证等列数、对应原生类型含 collation 一致及左右 ExprId 不相交；类型规则采用 DuckDB 描述，不复制 Spark 的第二套类型系统。需要转换的输入保留 unresolved，完整原生集合类型协调仍待 Analyzer 接入，不因此选择 Gather。

Intersect 输出取左侧身份并使用左右 nullable 的 AND，Except 完整保留左侧输出；两者均隐藏 metadataOutput。Intersect 需要双方上界且取 min，左方未知时保持源短路，不读取右方上界；Except 只用左上界。SetOperationOptions 默认 lazy_output=true，对应 LAZY_SET_OPERATOR_OUTPUT，作为构造时查询快照；false 分支每次重算，复制保留选择，不将配置作为 case-class 身份字段。

约束按源分支：Intersect 合并左约束与按序右输出 -> 左输出的 ExprId 重写结果，Except 只保留左约束；右约束映射遇到非法缺失/列数损坏明确失败。DistinctKeyVisitor 在非 ALL 时生成完整输出键，ALL 保持源码未知键默认，不额外推导孩子键。Except 的统计完整复制左 stats；Intersect 仅字节访客取较小字节且清除行/列/runtime，BasicStats 带上选中侧 rowCount、清除列/runtime，等字节时按源码选择右方。

本增量核读上述节点全文、SizeInBytesOnly/BasicStats/DistinctKeyVisitor 相应分支、既有集合唯一键测试与 JoinHintSuite 提示提取场景。[catalyst_hint_elimination](../../modules/query/catalyst/tests/hint_elimination_test.cpp)验证真实节点身份/NULL 性、边界、类型/重复身份拒绝、右约束重写、ALL/非 ALL、输出惰性开关、统计字段与提示提取。尚无集合类型 coercion、物理 lowering、多重集执行或 PG SQL 的新链路证明。

## UnresolvedHint 与 ResolvedHint 节点

[hint_nodes.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/hint_nodes.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/hint_nodes.cpp)保留固定 hints.scala 的两个 UnaryNode；原 HintInfo/JoinHint 值对象仍在 hints.hpp。UnresolvedHint 持有 name/parameters/child，resolved 只看孩子，让未解析的提示参数不阻止其余分析；模式为 UNRESOLVED_HINT。ResolvedHint 持有 child/HintInfo，规范化直接剥到孩子 canonicalized；不额外发明排序/行界透传。两者输出为孩子输出，普通表达式和子节点改写保留原字段。

消费规则归[EliminateResolvedHint](catalyst-rules.md#首个逻辑规则eliminateresolvedhint)。节点与规则均未接入生产 Analyzer/Optimizer，UnresolvedHint.resolved 的特殊规则不代表提示名称/作用域已匹配；完整 ResolveHints 与真实策略选择仍待完成。


## AliasIdentifier 与 SubqueryAlias

[identifiers.hpp](../../modules/query/catalyst/include/lemo/catalyst/identifiers.hpp)及[实现](../../modules/query/catalyst/src/identifiers.cpp)仅移植固定 identifiers.scala 的 AliasIdentifier：保留原 name、顺序化 qualifier 与结构身份；toString 按 CatalogV2Implicits.parts.quoted/QuotingUtils.quoteIfNeeded 对每个部分分别做 ASCII 标识符识别及反引号转义，不按点号拆分单个部分、不归一化大小写。TableIdentifier/FunctionIdentifier/完整 QuotingUtils 尚未移植，不以此值对象冒充目录解析。

[SubqueryAlias](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/subquery_alias.cpp)按固定 basicLogicalOperators.scala 保留 identifier/child 及 OrderPreservingUnaryNode 继承。输出属性仅替换 qualifier 为 identifier.qualifier :+ alias，ExprId/类型/NULL 性和原属性保持。metadataOutput 仅从 LeafNode 或 SubqueryAlias 孩子传递，过滤 qualifiedAccessOnly 后再替换 qualifier；其他孩子返回空，不透过任意 UnaryNode 猜测来源。maxRows 取孩子总界，maxRowsPerPartition 保持源默认，不改用孩子分区界。规范化剥至孩子，名字/数据库/multipart 构造和固定前缀的 generateSubqueryName helper 均保留。

实际核读 AliasIdentifier、CatalogV2Implicits 及 QuotingUtils 相关方法、SubqueryAlias 全文及[消除规则](catalyst-rules.md#别名消除与-distinct-替换)。catalyst_alias_distinct 验证限定属性真实解析、ExprId 保留、元信息隐藏/别名链/非叶边界、quoteIfNeeded、复制/规范化及分析期消除。限定名是规划描述，不将它当作 SQL Parser 或目录第二权威。

## Distinct 逻辑节点

Distinct 按固定 basicLogicalOperators.scala 保留 UnaryNode、原输出、孩子 maxRows、DISTINCT_LIKE 模式和复制；不增加排序保证，metadataOutput 仍用源默认孩子传播。DistinctKeyVisitor 生成完整输出的 ExpressionSet 键，包括空 schema 对应的空键。仅字节统计沿 visitUnaryNode 的相同输入/输出行宽约简，保留字节（零改 1），丢弃行/列/runtime；BasicStats 按原路径转交 Aggregate 估算；[AggregateEstimation](#project-aggregate-estimation)已接入，缺少行数/分组列事实时才惰性 fallback 到 size-only，不据此宣称其他 CBO 已完成。

[catalyst_alias_distinct](../../modules/query/catalyst/tests/alias_distinct_test.cpp)验证正式 Distinct 的字段/元信息/边界、排序缺省、完整键与空键、仅字节统计、CBO 委派拒绝及真实[替换规则](catalyst-rules.md#别名消除与-distinct-替换)。该测试的数据源是元信息夹具；没有新原生去重/聚合 lowering、完整统计或 PG SQL 执行证据。

<a id="union-node"></a>
## UnionBase 与 Union

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)和[union.cpp](../../modules/query/catalyst/src/plans/logical/union.cpp)直接移植固定 basicLogicalOperators.scala 的 UnionBase / Union 及 companion.mergeChildOutputs。UnionBase 是多子 LogicalPlan 的共同抽象，Union 保留任意数量 children、byName、allowMissingCol，后者只能在 byName=true 时启用。[UnionLoop/CTE 永久节点](#cte-operators)已接入；递归 CTE 分析与执行尚未闭合，不把普通 UNION ALL 当作递归执行策略。

输出按位置合并：保留首分支的 name、ExprId、qualifier、metadata 与类型，nullable 取各分支 OR；metadataOutput 为空，不提供 outputOrdering。SetOperationOptions.lazy_output 沿同一查询配置快照默认 true，关闭则重新读取孩子；异常不发布部分输出，后续可重试。DuckDB LogicalType 没有 Spark StructField/Array/Map 内嵌 NULL 性；现按固定 unionLikeMerge 的位置合同递归 OR struct 字段/数组元素/Map 值的 NULL 事实，保留首分支字段名字及 metadata；未知附件保守保留，未复制其计算类型表。类型或 collation 不一致等待显式分析定型；[WidenSetOperationTypes](catalyst-rules.md#widen-set-operation-types)已独立接入原生集合共同类型查询、Project/Cast 和父引用映射，完整 Analyzer 尚未接线。读取无法合并的输出仍拒绝，而不在节点 getter 隐式扩大类型、选择 Gather 或退回旧全局 Planner。按名重排/补 NULL 由 [ResolveUnion](catalyst-rules.md#resolve-union) 承担，已接入完整递归独立验证。

resolved 保持源码判断顺序：至少两个输入、byName/allowMissingCol 均关闭、所有孩子已解析、列数相同、对应原生类型含 collation 相同。duplicateResolved 是独立方法，比较各孩子 outputSet 大小之和与全集大小；相同 ExprId 出现在不同分支会返回 false，但不会直接使 Union.resolved=false；分支内部重复投影列不按原始列数重复计数。身份使用完整 ExprId，包含进程 UUID。maxRows 与 maxRowsPerPartition 分别按对应孩子上限求和，未知或超过 int64 范围时立即返回未知，避免继续读后续分支；分区界只是源码规划性质，尚无物理 Union 消费证明。

UnionBase.validConstraints 按源码把每个分支约束中的 Attribute 映射到首分支对应属性，然后顺序合并：公共 ExpressionSet 原样保留；其他约束仅对单引用属性分组，各分支同列条件先 And，再由 Or 放宽。不同列不会强造公共条件，非公共多引用条件被舍弃。孩子约束仍经公共 QueryPlanConstraints 的确定性/输出引用校验；配置关闭时整条推导不求值。空输入描述可以构造、output 为空、行界为 0，但 unresolved，约束 reduce 没有合法输入时明确报错，保留源码边界。

DistinctKeyVisitor.visitUnion 使用源 default，UNION ALL 不保留分支唯一键。SizeInBytesOnly.visitUnion 对所有孩子字节求和（BigInt，包括零分支为零），不携带行/列/runtime 统计。[BasicStats 的 UnionEstimation](#union-estimation)已按独立原模块接入行数汇总、按位置合并 min/max 与独立 nullCount；比较由 DuckDB 原生 Value 完成，size-only 路径仍保留独立合同。

实际核读固定 UnionBase / Union / companion、StructType.unionLikeMerge、三项访客分支、UnionEstimation 与其 row-size 测试；ConstraintPropagationSuite 的 union 全部场景及 ResolveUnionSuite 的按名重排/补列案例用于区分节点与分析规则责任。[catalyst_union](../../modules/engine/duckdb/tests/union_test.cpp)使用正式 Union/Filter 与真实原生绑定比较，覆盖三分支改写/遍历、输出身份/NULL/元信息、惰性及失败重试、两个解析判断、UUID、缺省/溢出/短路行界、字节统计/CBO 汇总与缓存/唯一键丢弃，以及公共/不同列/OR 放宽/同列多条件/多列条件的约束合并。数据源是元信息夹具；未运行 Spark JVM suite、Union PP/完整 Task、Shuffle 或 PG SQL 路径。

Union 的确定性 Project 下推已由正式[PushProjectionThroughUnion](catalyst-rules.md#union-投影下推)规则消费，输出属性身份和分支局部原生执行证据见规则 owner；ResolveUnion/CombineUnions 的默认批次安装及物理执行仍按上述边界待接入。

规划图迁移分支已适配原catalyst_union注册夹具：Source输出/Statistics及边界参数由FieldCodec/Trace保存，读取计数与失败门禁仍按原output/stats/bounds调用产生，结构比较不引入这些读取。原39处check、8处rejects及全部字符串预期保持，包含首分支ExprId/metadata、nullable合并、lazy开关/失败重试、重复输出、变长树、任意精度统计及逐列约束OR；未改产品Union机制；首轮夹具字段替换误改bounds_stats_and_keys函数名，已恢复原名及owner入口，首轮零测试执行；collector370c1940f的Empty/Filter/Union集中记录三项构建及原场景执行全部通过。新独立审查未执行，不等于Union分布式执行或全输入域验收。

## Deduplicate 批处理描述

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[deduplicate.cpp](../../modules/query/catalyst/src/plans/logical/deduplicate.cpp)按固定 Spark 4.0.1 basicLogicalOperators.scala 保留 Deduplicate(keys: Seq[Attribute], child) 的 UnaryNode 结构、完整孩子输出、孩子 maxRows 和 DISTINCT_LIKE 标记。keys 是有序 Attribute 表达式字段，参与 references、结构相等/哈希及普通表达式改写；改写成非 Attribute 明确拒绝。空/子集 keys 均为合法节点形状；缺失输入仍由 missingInput 暴露，不能把 resolved 当作 CheckAnalysis 完成。

metadataOutput、maxRowsPerPartition、constraints、outputOrdering 和具名访客选择均保持固定源码继承行为：默认元信息和 Unary 约束传播；分区界沿 maxRows，不改为孩子分区界；不提供排序保证。LogicalPlanVisitor 的固定 23 个具名 case 没有 Deduplicate，当前仍走 source default，因此不捏造额外唯一键或套用 Distinct/Aggregate 的具名统计分支。批处理降为 Aggregate 的 ReplaceDeduplicateWithAggregate 及原生 First 聚合提供者尚未接入，节点本身不执行去重或增加物化。

实际核读 Deduplicate 与相邻 DeduplicateWithinWatermark 定义、LogicalPlanVisitor 和 DistinctKeyVisitor 的 default，以及 RemoveNoopUnionSuite 的全部批处理案例。[catalyst_noop_union](../../modules/query/catalyst/tests/noop_union_test.cpp)覆盖普通字段/改写/引用/空键/子集键/缺失输入、元信息/行界/约束、默认统计与唯一键、复制/哈希及[Union 简化规则](catalyst-rules.md#批处理-removenoopunion)。水印去重节点、事件时间引用和状态执行属于流处理范围外，未以普通 Deduplicate 替代。

## Repartition 家族与 HasPartitionExpressions

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[repartition.cpp](../../modules/query/catalyst/src/plans/logical/repartition.cpp)直接移植固定 basicLogicalOperators.scala 的 RepartitionOperation、Repartition、HasPartitionExpressions、RepartitionByExpression 和 RebalancePartitions。前两类与 RepartitionByExpression 维持 RepartitionOperation 的 UnaryNode 结构、final maxRows 和 REPARTITION_OPERATION；Rebalance 是独立 UnaryNode + HasPartitionExpressions，使用 REBALANCE_PARTITIONS，不能通过 RepartitionOperation 的类判断替代。

Repartition 要求正 numPartitions。shuffle=true 时，数量 1 对应 SinglePartition，其他数量对应 RoundRobinPartitioning；shuffle=false 表示 coalesce，partitioning() 按源 require 明确拒绝，不据目标数量承诺实际 shuffle 布局。输出与 maxRows 保留孩子，分区内排序无默认保证。

HasPartitionExpressions 捕获有效 numShufflePartitions，并要求最终数量为正。PartitionExpressionOptions.num_shuffle_partitions 默认 200，对应源 SQLConf 的默认值；真实 adapter 必须传入查询解析后的有效值，包括源 numShufflePartitions 在 AQE/coalesce 开启时采用 initial partition count 的逻辑，不能把原始默认配置当作完整 SQLConf 已移植。该值在节点构造后固定，普通表达式/孩子复制保留同一快照；快照不属于源 case-class 字段身份。

空表达式选 RoundRobin；全为实际 SortOrder 时选 Range；全非 SortOrder 时选 Hash。混合种类明确拒绝，不捕获类型/绑定错误转成 Single。RepartitionByExpression 的源特殊分支先检查有效数量是否为 1，是则直接选 Single，跳过表达式种类分派；这不是保护失败后的回退，也不能替代表达式 resolved/CheckAnalysis。Rebalance 直接采用 HasPartitionExpressions 的分派，即使数量 1，也保持对应 RoundRobin/Hash/Range 类。

两个表达式节点均保留 partitionExpressions、optNumPartitions、optAdvisoryPartitionSize，后两者不能同时存在；不另加源节点未要求的 advisory 正值检查，输入/hint 校验仍在分析层。partitioning 是构造时建立的不可变属性描述，复制或表达式改写会重新生成；表达式仍由永久 QueryPlan 路径遍历，未把属性缓存当作第二份表达式参数。它们消费[永久物理属性类](catalyst-physical-properties.md)，不生成 Task 或原生 hash。

三个具名统计访客按固定 BasicStats/SizeInBytesOnly 分支完整转交 child.stats，保留行/列/runtime 字段；三个 DistinctKeyVisitor 分支完整传递孩子键。元信息和约束沿 LogicalPlan/UnaryNode 默认传播；默认 maxRowsPerPartition 使用自身 maxRows，不改成孩子分区界。分区数不是行数，节点没有新增排序保证。

实际核读上述完整源类、SQLConf.defaultNumShufflePartitions/numShufflePartitions 与默认值、三项统计/唯一键访客分支、DistinctKeyVisitorSuite 的 Repartition 场景及 CollapseRepartitionSuite 全文。[catalyst_repartition](../../modules/query/catalyst/tests/repartition_test.cpp)覆盖单/多分区、coalesce 拒绝、配置快照、mixed SortOrder 拒绝/数量 1 原分支、Rebalance 差异、可选字段与复制/改写、三个统计/唯一键/约束消费路径；[合并规则](catalyst-rules.md#collapserepartition)在真实 RuleExecutor 中验证。测试使用元信息数据源，没有真实分区数据、原生 shuffle/Range 路由、AQE 激活、完整 Task 或 PG SQL；Spark JVM suite 未运行。


<a id="local-relation"></a>
## LocalRelation 与 MultiInstanceRelation

[LocalRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/local_relation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/local_relation.cpp)按固定 LocalRelation.scala 的批处理叶节点合同移植；[MultiInstanceRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/multi_instance_relation.hpp)对应固定 analysis/MultiInstanceRelation.scala，虽位于 analysis 命名目录，属于规划节点 trait，不依赖 Analyzer 规则库。实际核读两个源文件全文、LogicalPlanSuite 的 LocalRelation/isStreaming 场景，以及 StatisticsCollectionSuite 的 SPARK-43383 六行 VALUES 行数案例。本范围不把 SparkDataStream/withStream 或 JVM Row/Product 转换助手登记为已移植；VALUES toSQL 诊断导出也尚未移植，生产并不依赖将 LP 再转 SQL 执行。

叶节点保存 resolved output、共享不可变 LocalRelationData 合同和源 isStreaming 标记；[上层适配器](../../modules/query/native_planning/include/lemo/native_planning/catalyst_local_relation.hpp)将[原生列集合](planning-kernel.md#native-local-relation-data)接入该合同，LP 本身不包含存储服务头、不执行扫描；空 data handle 表示源默认空集合，类型由 output 保留，构造空关系不要求建立引擎连接。非空 handle（包括有类型的零行存储）核对列数与完整原生类型，拒绝错误对齐。output 作为源 Product 的表达式字段参与遍历/复制/规范化，producedAttributes 消除其输入引用，不把字段藏在表达式机制之外。LOCAL_RELATION pattern、叶节点 default visitor 与 maxRows/maxRowsPerPartition 保留；未新增与源码不一致的具名访客分支。

new_instance 逐输出调用 Attribute.newInstance，保留 name/qualifier/type/nullability/metadata，重新分配完整 ExprId；原生 data 和标记共享，统计缓存不共享。普通 clone/mapExpressions 保留相应输出身份和原生 data。from_schema 对应 StructType 到属性的语言适配。C++ 计划相等核对输出、标记、行数及原生有序值；哈希按输出/行数/标记分桶，不含值指纹，碰撞仍执行完整数据比较，不作为跨进程身份。大集合的分桶性能尚未测量，不据此宣称具备 Spark 数据集合哈希成本。

compute_stats 保留源 getSizePerRow(output) × data.length，空数据 sizeInBytes 为 0（不改成其他估算函数的最小 1）；生产默认 rowCount 已知。StatisticsOptions 增加源测试环境两项配置快照：testing=true 且 local_relation_row_count_in_tests=false 时隐藏 rowCount；显式开启或非测试环境保留。stats 缓存仍按既有首次成功配置固定，invalidate 后才使用新配置。

[EstimationUtils.get_size_per_row](../../modules/query/catalyst/src/plans/logical/statistics.cpp)保留 8 字节通用行开销、逐字段优先 avgLen 否则 defaultSize 的公式。类型宽度仅读取固定 DuckDB SDK 的只读类型布局元信息：实际核读固定 DuckDB TupleDataLayout.Initialize/GetDataWidth、build_probe_side_optimizer.cpp 的原生布局用法；每个类型的默认宽度采用单列 TupleDataLayout 数据宽度，不调用 DuckDB 全局优化器。VARCHAR/BLOB 已知 avgLen 使用原生 string_t 描述符额外宽度，取代源 UTF8String 的 12 字节。这是必须的 DuckDB 布局域适配，不复制 Spark 类型 defaultSize 表，也不使用 Hash 表完整成本、已分配内存或文件字节冒充行宽。公式使用 BigInt 累加；这里的宽度不包含完整变长 payload 或实际 spill 内存。

[catalyst_local_relation](../../modules/query/catalyst/tests/local_relation_test.cpp)使用真实原生集合验证未解析字段/类型与宽度拒绝、空/非空行界、schema 注释、新实例身份与自连接、输出表达式复制、规范化、同值不同存储/异值哈希碰撞、clone、流标记元信息，以及空统计、六行统计开关和缓存快照/CBO default visitor。源测试的 SQL 是测试夹具，由 DuckDB 生成数据，不是生产 LP adapter。未执行 JVM Spark suite；尚无 LocalTableScanExec/Task lowering、完整 LocalRelation/ConvertToLocalRelation 批次、完整 Analyzer 或 PG 新链路验证；[空关系传播基类及当前节点分支](catalyst-rules.md#propagate-empty)已另外接入，不能把本叶节点通过当成这些消费者已完成。

<a id="sample-expand"></a>
## Sample / Expand

[Sample/Expand](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/sample_expand.cpp)按固定 basicLogicalOperators.scala 的两个完整类定义接入正式 UnaryNode。实际核读两个类、RandomSampler.roundingEpsilon=1e-6、LogicalPlanSuite 的 Expand/Sample 总量/分区上界场景、DistinctKeyVisitor/DistinctKeyVisitorSuite 的 Sample 分支，以及 BasicStatsPlanVisitor/SizeInBytesOnlyStatsPlanVisitor 的对应方法。本节是 LP 描述及指定访客覆盖，不是 SampleExec/ExpandExec 或原生 Task 已执行。

Sample 保存 lowerBound/upperBound/withReplacement/seed/child，校验的对象是 fraction=upper-lower：有放回只要求 >= -epsilon，无放回再要求 <= 1+epsilon；不增加源未要求的独立 lower/upper 区间门禁。NaN 差值失败，有放回正 Infinity 差值在 LP 层仍接受。无放回的 maxRows/maxRowsPerPartition 保留孩子上界，不按比例缩放；有放回两者未知。output/metadata/Unary 约束按源保留，LP 不新增排序保证或 intrinsic pattern；复制保留种子和所有参数。唯一键访客只在无放回时继承，有放回取源 default 空集合。

Expand 保存按行分组的 projections、显式 output 和 child。表达式遍历/复制字段是 projections.flatten ++ output，仍保留嵌套行长；不在构造器补入源没有的 ragged shape 校验，必要分析仍待完整 CheckAnalysis 接入。references 只由投影表达式引用构成并惰性缓存，不把 output 当输入；producedAttributes 先按完整 Attribute 结构执行 Seq.diff 的多重集扣除，再转 AttributeSet，不能提前用 ExprId 集合差替代。改变同一 ExprId 的 nullability 仍可能使其成为 produced attribute。metadataOutput、validConstraints 和唯一键 default 为空，防止 rollup 产生的 NULL 继续携带孩子的非空/唯一事实。

Expand 两项上界以 BigInt 将孩子上界乘投影数量，超出有符号 Long 范围返回未知；分区上界未知时回退总上界。仅字节估算按源 visitUnaryNode 的 childBytes × outputRowWidth / childRowWidth 整数除法，先把 0 修为 1，再乘 projections.length，因此零投影可产生 sizeInBytes=0；rowCount/列统计/runtime 标记不透传。CBO 对该节点按源 fallback 使用同一分支，类型宽度沿既有 DuckDB 元信息适配。

[Sample 比例统计](#sample-statistics)已迁入原 BigDecimal 上下文、舍入和 ceil 机制，并将比例文字化适配到 DuckDB。真实采样算法、重试/种子域仍待相应执行层；Expand 的原生展开范围见[执行 owner](spark-plan.md#expand-basic-operators)。本 LP 不增加本地计算 kernel、行复制循环、Gather 或额外物化。C++ 诊断是有界元信息：Expand 同时限制外层投影和内层字段；Sample 的 Infinity 以 JSON 字符串表示，不输出非法数值 token，不作为计划 wire codec。

[catalyst_sample_expand](../../modules/query/catalyst/tests/sample_expand_test.cpp)使用正式节点和具有可控上界/事实的叶子夹具，覆盖源上界例子、epsilon/NaN/Infinity、负区间但合法差值、复制与种子、唯一键/约束、Expand references/output、结构 diff 重复项、ragged shape 复制、Long 溢出和分区回退、整数行宽统计及空关系传播。测试未执行真实采样或分组集数据计算，JVM suites 未运行。PropagateEmptyRelation 现已消费这两个真实类；其 Window/Generate/QueryStage 等剩余范围仍归[规则 owner](catalyst-rules.md#propagate-empty)。

<a id="window-node"></a>

<a id="grouping-expand-factory"></a>
### Expand 分组集合工厂

`Expand::from_grouping_sets`及[实现](../../modules/query/catalyst/src/plans/logical/grouping_expand.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的basicLogicalOperators.scala:1239–1329完整Expand companion；原三参数构造器和LP类合同保持。输入为selected属性集合、groupByAliases、expanded groupByAttrs、gid和child。工厂按源添加下层Project(child.output ++ aliases)，再构造Expand projections/output，不改变Stage/Task边界，不执行逐行展开。

每个projection先保留child.output，随后对未选择的groupByAttrs生成原生类型NULL Literal，对选中属性保留原描述；最后放gid Literal。位图按结构Attribute→索引映射计算，缺席列位为1、最左key对应高位；内部仅构造计划常量，所有行数据/聚合计算仍归DuckDB。C++使用无符号移位和位模式拷贝保留JVM Long/Int掩码（含32/64位全1转为-1），避免signed shift溢出。gid原生INTEGER/BIGINT作为不可变类型事实，替代companion内读取全局SQLConf，必须与[GroupingID快照](catalyst-rules.md#grouping-markers)一致；无selected sets时保留空projection数组，不提前运行源buildBitmask守卫。

重复集合判定使用各集合的ExprId set，忽略列次序与内部重复；有重复时所有projection额外增加INTEGER位置Literal，并在output追加非NULL `_gen_grouping_pos`，防止相同gid把不同集合错误合并。选择属性是否存在以及attrMap索引则仍用源结构相等，不混用ExprId集合。Expand输出保留child.output及gid身份，groupByAttrs逐个newInstance；输入Project使用原Alias身份，与新的输出ID分离。属性未在map中时直接拒绝内部不一致，不生成兜底行或缩减集合。

[本批测试](../../modules/query/catalyst/tests/grouping_expand_test.cpp)验证projections的0/1/2/3掩码、有类型NULL、引用闭合/shape、Alias输入与fresh输出、空集合差异、排列不同但等价的重复集合及空重复集合、32/64位最高/最低位与全1、非法selected属性拒绝。实际核读ResolveGroupingAnalyticsSuite:69–156和grouping_set.sql:54–62；元信息与native编译拒绝测试不表示Expand行计算或完整SQL已执行。后续ResolveGroupingAnalytics需按源构造nullable expanded attrs、替换聚合/Grouping函数并恢复HAVING；本工厂不代替这些规则。

## Window 关系节点

[Window](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/window.cpp)对应固定 basicLogicalOperators.scala 的完整 Window 关系类。实际核读该类、BasicStatsPlanVisitor/SizeInBytesOnlyStatsPlanVisitor 的 Window fallback/visitUnaryNode、DistinctKeyVisitor 及其 Window 测试，读取 BasicStatsEstimationSuite 的 windows 场景和 PropagateEmptyRelationSuite 的 SPARK-39449。[WindowExpression/WindowSpecDefinition 与 Frame 描述及原生校验](catalyst-expressions.md#window-expressions)已独立接入；本节点测试中的通用 NamedExpression 夹具仍只验证 LP。[三类具体排名描述/native窗口表达式出口](catalyst-expressions.md#ranking-window-functions)已有真实分析/原生夹具；生产WindowExec/Task lowering尚未接，不能把本LP夹具当成窗口计算实现。

构造字段保持 windowExpressions、partitionSpec、orderSpec、child、hint；表达式遍历/复制按前三项的源字段顺序，输出必须仍是 NamedExpression，排序字段仍是 SortOrder，替换错类型明确拒绝。孩子复制保留完整 specs 和 hint 身份；WINDOW 为 intrinsic pattern。output 是原 child.output 后追加窗口字段的 toAttribute，producedAttributes 仅为 windowOutputSet。maxRows 透传孩子总界；源类没有覆盖 maxRowsPerPartition，沿 LogicalPlan 默认取总界，不能自行继承孩子分区界。metadata 和 Unary 约束保留，逻辑节点本身不新增 outputOrdering、分布策略、Gather 或 Task 数量。

唯一键访客按源保留孩子 key。统计在 CBO 开/关下都走 size-only fallback 的 visitUnaryNode：childBytes × outputRowWidth / childRowWidth，结果为 0 时置 1，并丢弃没有估算的行数/列/runtime 事实。该源辅助函数现与 Expand 共用，Expand 仍在其结果之后乘投影数量。类型宽度沿既有原生元信息适配。空 LocalRelation 孩子可按源规则转为保留全部输出身份的空 LocalRelation，不能把任意零字节或 maxRows=0 夹具当作等价空证明。

[catalyst_window](../../modules/query/catalyst/tests/window_test.cpp)使用真实原生排序绑定验证 LP 泛型解析状态、字段次序、输出/引用、总界/分区界差异、复制/hint、规范化、NamedExpression/SortOrder 拒绝、源统计比例和两个统计配置，以及空输入传播及流标记。测试中的 NamedExpression 是字段元信息夹具，未执行 count/rank/row_number/Frame 或任何窗口数据计算；SPARK-39449 的 C++ 场景只对应关系层转空和输出身份，不冒称运行了完整源 SQL。完整窗口语义绑定、CheckAnalysis、物理要求、分区/排序准备、DuckDB 全 Task 窗口执行与 spill 均仍待接入，JVM suite 未运行。

<a id="generate-node"></a>
## Generate 关系节点

[Generate](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/generate.cpp)按固定 basicLogicalOperators.scala 的完整 Generate 类接入正式 UnaryNode。实际核读该类全文、两个统计访客及 DistinctKeyVisitor 的 Generate default 分支、ColumnPruningSuite 的 Generate 输入/输出剪裁场景，并对照 PropagateEmptyRelation 对 Explode 与普通 UDTF 的区别。这里不移植 ColumnPruning 规则本身，也不把既有抽象 Generator 或测试夹具当作 Explode/UDTF 的原生实现。

字段为 generator、unrequiredChildIndex、outer、qualifier、generatorOutput、child。requiredChildOutput 以索引集合过滤孩子输出，忽略重复/负数/超界索引而不增加源没有的校验；此集合只限制哪些孩子字段出现在输出，不删除 generator 的输入引用。输出是 requiredChildOutput 后接 qualifiedGeneratorOutput；outer 只把生成字段改为 nullable，不改变孩子字段或存储的 generatorOutput。qualifier=None 保留原 qualifier；Some(q) 按实际源代码替换为 Seq(q)，不按“prepend”注释拼接旧 qualifier，空字符串也属于已定义值。producedAttributes 来自原始 generatorOutput，而非改过 nullable/qualifier 的副本。

表达式字段按源 Product 为 generator 后接 generatorOutput，复制分别保持 Generator/Attribute 类型，错类型拒绝；孩子替换重算 lazy requiredChildOutput，其他构造参数保持。GENERATE 为 intrinsic pattern。resolved 按源码顺序惰性检查 generator、children、elementSchema 列数、generatorOutput 各字段是否 resolved；前项失败不访问 schema。源返回类型 StructType 的静态合同在 C++ 中要求原生 element_schema 为 STRUCT/TUPLE，类型破坏显式失败；仅 schema 长度相等不证明输出类型、函数目录或可执行绑定一致，不能把此 resolved 当完整 CheckAnalysis/原生 Task 校验。

该类没有源 maxRows 覆盖，不透传孩子的行界。唯一键取 source default 空集合；统计也按各访客 source default：仅字节分支保留正孩子字节乘积，CBO 行数仅使用已知正孩子估计的乘积，丢弃列/runtime 事实。这是上游通用估算，不是已证明的真实 generator 膨胀基数、执行成本或内存界。没有独立排序/分布/Gather 策略或本地逐行计算。

[catalyst_generate](../../modules/query/catalyst/tests/generate_test.cpp)验证索引集合/全输出剪裁与输入引用分离、outer/qualifier、原始 produced attributes、schema arity、解析短路、类型不一致仍可能满足源的弱 resolved 条件、坏 schema 的合同错误、clone/字段复制、新孩子缓存、default 访客和普通 Generator 空输入不消除。GeneratorProbe 只有受控 schema/状态描述，没有 eval/close 或行产生；源 ColumnPruningSuite 的完整 SQL、Explode 原生展开、UDTF 注册、结束阶段产出、Task/取消/恢复均未执行。空传播仍只应对真实 Explode 类型开放，不能因为已经有 Generate 类，就把所有 Generator 都按空输入删除；[具体 Generator 表达式与完整 schema](catalyst-expressions.md#collection-generators) 已补齐，Generate(Explode) 空传播分支已按源匹配真实 Explode；原生行展开及 Task 接线继续待补，JVM suites 未运行。

<a id="scalar-integrity"></a>
## ScalarSubquery 与计划完整性辅助

[ScalarSubquery](../../modules/query/catalyst/include/lemo/catalyst/expressions/scalar_subquery.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/scalar_subquery.cpp)按固定 subquery.scala 的完整同名类/companion 规划合同接入，归 cspark_catalyst_plans 而非通用表达式库，防止表达式基础反向依赖 LP。实际核读该类、QueryCompilationErrors 的 subqueryReturnMoreThanOneColumn 及 error-conditions.json 对应条件；AnalysisSuite 的 ScalarSubquery 计划组合用于核对其所持作用域，未将该 suite 的其他规则或 SQL 执行登记为已迁移。固定 Catalyst 测试目录未找到直接覆盖其全部 canonicalization/flags 的独立 suite，相关 C++ 场景从实现推导。

构造字段保持 plan、outerAttrs、exprId、joinCond、hint、mayHaveCountBug、needSingleJoin；普通表达式孩子为 outerAttrs ++ joinCond，references 仍只由 outerAttrs 构成，所持 LP 是独立作用域。nullable 恒 true，Unevaluable 的 foldable 恒 false，不依据子计划常量/行界自行在规划器执行。三个 withNew 接口和普通孩子复制保留其他字段；规范化依源同时规范化 plan/outerAttrs/joinCond、exprId 重置为 0，hint 和两个可选策略标志回默认 None。None 与 Some(false) 在未规范化描述中仍不同。

data_type 只在 plan.schema 为空时抛出源 INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN，保留 number、SQLSTATE 42823 和 Origin；源方法对多列非空计划仍取第一列类型，精确一列检查属于尚未迁入的 CheckAnalysis。C++ 不在这个 getter 偷加另一套分析条件。has_correlated_scalar_subquery 仅遍历普通表达式孩子，不跨入嵌套 LP 计数。0/1/多行运行检查、去关联与 SingleJoin/COUNT 修正规则和 DuckDB Task lowering 均仍待完成。

[LogicalPlanIntegrity](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_integrity.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/logical_plan_integrity.cpp)已按固定 LogicalPlan.scala 的同名 object 接入 canGetOutputAttrs、hasUniqueExprIdsForOutput、checkIfSameExprIdNotReused、validateExprIdUniqueness、validateNoDanglingReferences、validateSchemaOutput。实际读取 LogicalPlanIntegritySuite 两个测试主题及 Optimizer 的 full/lightweight 调用位置。canGetOutputAttrs 保留真实 ScalarSubquery 的零列保护；输出类型检查按完整 ExprId 分组并忽略原生类型之外的 nullability 注释，resolved Union 输出 IDs 按源全局排除。已 resolved 的计划输出仍逐字段过滤 unresolved attribute，不把 resolved 当成每个输出属性都可读的证明。

别名复用检查只处理源 collectFirst 找到的第一个 resolved 普通计划节点及其顶层 Alias 字段；命中但得到 None 时停止，不扩大成递归扫描所有 Alias 或子查询。两项 ID 检查按源先 Alias 复用、后输出类型冲突；引用也先过滤 unresolved，再读取 ID。类型比较保留 DuckDB 完整原生类型/collation/alias 身份，C++ 私有哈希不代替完整 UUID 身份。这些 helper 不保证所有计划/子查询的全局正确性，不能以方法名扩大实际遍历范围。

validateNoDanglingReferences 同样保留 collectFirst[Option[String]].flatten 的首次匹配边界：Command/MultiInstanceRelation 直接匹配 None；否则先 canGetOutputAttrs，再读取 missingInput。已解析、没有缺失输入的根也是匹配 None，不再扫描孩子；未解析或零列 ScalarSubquery guard 不匹配，可以继续检查普通孩子。它不检查独立子查询计划，也不自行补列或插入 Gather。

validateSchemaOutput 按 DataTypeUtils.equalsIgnoreNullability 语义比较按序字段名和类型，不比较 ExprId、qualifier、字段 nullable 和 metadata；名字大小写变化、列顺序/数量及类型变化均失败。嵌套类型、alias 和 collation 身份由 DuckDB LogicalType.EqualsIncludingCollation 保留，并递归比较结构的有效逻辑名字；原生 TUPLE 的显式名字由 TypeAnnotations 按位置承接。metadata/NULL 性不参与这个 schema 校验，不能忽略 TUPLE 的逻辑名称变化；没有另建 Spark 计算类型系统。诊断使用原生类型打印并附前后计划，不承诺 Spark SQL 类型文本字节相同。读取失败继续抛出，不将损坏 schema 当作校验通过。实际核读 DataTypeUtils.scala 代理及 sql/api 的 DataType.equalsIgnoreNullability；固定 Catalyst 与 sql/api 测试目录未找到这两个校验方法的直接调用测试，C++ 场景从固定实现推导。

[command.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/command.hpp)按固定 Command.scala 接入 Command 与 LeafCommand/UnaryCommand/BinaryCommand。保留可覆盖的空 output、producedAttributes=outputSet、stats=Statistics.DUMMY 及 final COMMAND intrinsic pattern，固定 arity 复用正式树机制。stats 不估算孩子，CBO 两种配置相同。已读取 BasicStatsEstimationSuite 的 command DUMMY 场景；没有把其中具体 DDL 命令类登记为已支持。[AnalysisOnlyCommand/KeepAnalyzedQuery及Analyzer末端合同](catalyst-rules.md#handle-special-command)已接永久角色和真实内部消费者；具体命令上下文捕获、[SupervisingCommand原角色](#parameterized-query)已定义；其具体Explain/Describe、PG 命令映射及 eager command 执行仍待移植，不能仅凭这个逻辑家族宣称 DDL 或写表新链路已闭合。

四个v2命令描述ShowTables/ShowNamespaces/DescribeNamespace/ShowTableProperties已按固定源码接入[v2_commands.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)，其默认属性、输出身份、复制和legacy输出规则归[KeepLegacyOutputs合同](catalyst-rules.md#keep-legacy-outputs)。这不补齐命令目标解析、PG命令执行或其他v2Commands节点。

[catalyst_scalar_integrity](../../modules/query/catalyst/tests/scalar_integrity_test.cpp)覆盖 flags/hint/普通孩子复制、规范化、nullable/foldable、首列/零列错误、相关性作用域、零列输出 guard、源 ExprId 类型冲突/别名主题、UUID 哈希碰撞、Union 忽略与 collectFirst 范围，并通过真实 RuleExecutor 的 ExprId-only 测试钩子验证错误交付。同一测试还覆盖真实 Filter 悬空引用、解析/首次匹配边界、MultiInstanceRelation/Command 豁免、Command 无需孩子统计，以及 schema 注释忽略/名称/顺序/数量/类型/嵌套类型/collation 变化。此 ExprId-only 钩子不是完整 Optimizer；[完整结构校验链](#optimized-integrity)已另行接入，仍不能用它冒充全量 CheckAnalysis。没有执行 JVM suites、标量值计算或多行错误的分布式验证，生产入口不消费这批节点/检查。

<a id="observation-lateral"></a>
## CollectMetrics 与 Lateral 描述

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/observation_lateral.cpp)按固定 basicLogicalOperators.scala 接入 CollectMetrics 和 LateralJoin；[LateralSubquery](../../modules/query/catalyst/include/lemo/catalyst/expressions/lateral_subquery.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/lateral_subquery.cpp)按固定 expressions/subquery.scala 接入完整同名表达式描述，归 cspark_catalyst_plans，避免通用表达式库反向依赖 LP。这些类为[PlanHelper 位置检查](#optimized-integrity)提供真实类型依赖，不以名称或 subtree pattern 代替类型识别。

CollectMetrics 保存 name、metrics、child、dataframeId。resolved 惰性检查名字非空、指标非空且全部已解析、普通孩子已解析；不在构造时拒绝空描述，也不在 resolved 里增加指标语义检查。输出、metadataOutput、两个 maxRows 边界来自孩子；指标只参与表达式遍历、输入引用、复制和规范化，不增加关系输出或 producedAttributes。先执行 QueryPlan 的正常规范化，再将 dataframeId 归零；name 保留。继承 UnaryNode 约束及 default stats/distinct-key 访客，无新增 intrinsic pattern 或 ordering 保证。仅字节 default 取普通孩子正字节乘积；Basic default 另按源规则计算普通孩子正行数乘积，清除列/runtime 信息，不因指标输出宽度修改关系估算。

LateralSubquery 保存 plan、outerAttrs、exprId、joinCond、hint；类型是所持计划输出的原生 STRUCT，允许零列，与 ScalarSubquery 的首列访问合同不同。nullable=true、foldable=false；普通孩子为 outerAttrs ++ joinCond，references 只取 outerAttrs。三个 withNew 与普通孩子复制保留其他字段。规范化 plan 和两个表达式序列，exprId=0 并清除 hint；保留 LATERAL_SUBQUERY 与 PLAN_EXPRESSION intrinsic patterns。

LateralJoin 的普通孩子只有 left；right 是 LateralSubquery 表达式，不是第二个普通孩子。仅允许 Inner/LeftOuter/Cross；LeftOuter 使右输出 nullable，但 allAttributes 仍提供原左右输入属性。right.plan.output 记为 producedAttributes，右输出不成为缺失的普通输入。resolveChildren 按左右正常输出（fromNormalOutput）解析，未命中再检查左右 metadata；歧义直接传播。metadataOutput 仍保持源 UnaryNode 普通孩子规则，仅默认透传左侧。childrenResolved 必须同时检查 left 和 right；resolved 再检查全部普通表达式、左右输出 ExprId 不重叠及可选条件为原生 BOOLEAN。无额外行界、排序或唯一键保证；source default 统计只消费普通左孩子，不能把这种估算当作实际 lateral 结果行数的证明。

为支持源 LateralJoin 的覆盖点，QueryPlan.all_attributes 和 LogicalPlan.children_resolved 已设为 virtual；默认实现不变。canonicalization 经 allAttributes 动态取得左右字段作用域。C++ 只适配类型安全复制、惰性缓存和诊断格式，没有将右侧改为普通二元 Join，或引入逐外行计算器。

实际核读 PlanHelper/ExprUtils 的相关调用、上述三个类、QueryPlan.allAttributes、LogicalPlan.childrenResolved，以及三个访客的 default 分支；AnalysisSuite 的 CollectMetrics resolved/canonicalization 场景、ResolveSubquerySuite 的 lateral 去重/歧义/限定名场景和 PullupCorrelatedPredicatesSuite 的 lateral 幂等组合用于核对边界。[catalyst_observation_lateral](../../modules/query/catalyst/tests/observation_lateral_test.cpp)验证描述、解析状态/作用域、输出身份与 NULL 性、复制、规范化、默认访客和基础 virtual 交接。未移植或运行这些 JVM suites；指标内容/重名检查、相关引用分析/去重/去关联、窗口函数及 frame 分析/lowering、完整 CheckAnalysis/Optimizer 批次、指标采集与 lateral DuckDB Task 执行均仍待完成，生产入口未消费本批节点。

<a id="optimized-integrity"></a>
## 优化计划完整性校验链

[LogicalPlanIntegrity](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_integrity.hpp)已按固定 LogicalPlan.scala 接入 validateAggregateExpressions 与完整 validateOptimizedPlan 调用顺序，复用前述 ExprId/schema/no-dangling helper。[PlanHelper](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/plan_helper.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/plan_helper.cpp)对应固定 PlanHelper.scala；[ExprUtils.assert_valid_aggregation](../../modules/query/catalyst/include/lemo/catalyst/expressions/expr_utils.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/expr_utils.cpp)对应固定 expressions/ExprUtils.scala 的 assertValidAggregation。该 ExprUtils 实现归 cspark_catalyst_plans，通用表达式库不反向依赖 Aggregate；ExprUtils 的其他 schema/JSON/XML/求值方法仍未迁移。本批不建立简化 Optimizer，也没有把校验 helper 当作 CatalogManager、Analyzer、CheckAnalysis 或完整优化批次。

PlanHelper 对每个普通 plan.expressions 根按前序收集非法表达式，保留重复项与次序；不会进入表达式所持子查询计划。WindowExpression 仅允许在 Window，AggregateExpression 允许在 Aggregate/Window/CollectMetrics，Generator 允许在 Generate/原生 UDTF 基类。LateralJoin 的聚合例外只有在 condition 和 right.joinCond 均不含聚合时成立；任一谓词含聚合就撤销整个节点的这个例外，而不是仅拒绝谓词中的那一项。

[BaseEvalUDTF](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/udtf.hpp)适配 pythonLogicalOperators.scala 的 BaseEvalPythonUDTF 抽象：保留 udtf/requiredChildOutput/resultAttrs、output 拼接、producedAttributes 与固定模式；PythonUDTF 计算描述替换为原生 Generator 接口。源 EVAL_PYTHON_UDTF 模式名保留为框架标识，不能理解为支持 Python 计算。没有迁入 Python/Arrow evaluator、进程或具体 UDTF；后续 DuckDB UDTF 承接仍须单独绑定和执行验证。

assertValidAggregation 先按序校验 groupingExpressions，再校验 aggregateExpressions。分组表达式中有 AggregateExpression 时先报 GROUP_BY_AGGREGATE；然后检查原生分组类型，最后把未抽出的非确定性分组表达式作为 INTERNAL_ERROR 抛出。聚合参数按普通子树拒绝嵌套聚合，并检查每个参数的确定性；没有在这个 helper 增加聚合 filter 检查。普通 Attribute 在无分组时产生 MISSING_GROUP_BY，有分组但没有语义等价项时产生 MISSING_AGGREGATION，附 expression/诊断用 any_value 文本；不构造或执行 AnyValue 算子。ScalarSubquery 按源码检查 children 非空（不简化成 outerAttrs 非空）和是否为 grouping 项。完整匹配分组表达式后停止下钻；WindowExpression 的特殊分支检查 function.children 和 spec，不偷换为直接检查 function 本身。所有表达式搜索仅限普通孩子。

类型适配由查询语义上下文提供 ExprUtils::GroupingTypeCheck。非空 grouping 未提供 checker 时明确失败；不会跳过检查，也不会选择 Gather。原生实现通过[分组能力检查](../../modules/engine/duckdb/src/grouping.cpp)绑定 NOT DISTINCT FROM、准备原生 collation，并对类型及嵌套类型调用零行原生 hash dispatch；不读取数据或运行用户表达式。它代替 Spark VariantType 专有禁令，不复制第二套计算类型表。只有原生 INVALID_TYPE 被解释为类型不支持；事务、取消、内存、内部、目录等错误原样传播。零行检查证明类型入口可用，不等于所有值或实际聚合执行均已验证；本批另以 DuckDB 原生 SQL 验证 VARIANT 分组代表场景。

[AnalysisException/CatalystInternalError](../../modules/query/catalyst/include/lemo/catalyst/analysis/analysis_exception.hpp)是 C++ 错误传输，保留已迁入条件、SQLSTATE、named parameters 与 Origin，不是完整 JVM AnalysisException/error catalog 的移植。聚合完整性 helper 只捕获 AnalysisException 并转为校验原因；内部错误、原生错误、缺失语义绑定继续抛出。该 helper 的 collectFirst 在首个 Aggregate 检查成功时也停止，不扩大为全树逐聚合或跨子查询验证。

validateOptimizedPlan 的 lightweight 分支仅拒绝 previous.resolved=true 到 current.resolved=false；先前已经未解析的计划不会因这个分支被额外拒绝。full 分支依次检查 current.resolved、特殊表达式位置、ExprId、schema、悬空引用、聚合合法性，并在首个原因后补 previous schema/plan。它不吞读 schema/output 时的异常，不因错误打印而生成替代字段或合法计划。这些方法是完整结构校验合同，不等于已完成 CheckAnalysis 或当前生产链的 SQL 合法性验收。

实际核读 PlanHelper.scala、ExprUtils.assertValidAggregation、LogicalPlanIntegrity 全文、Optimizer full/lightweight 覆盖点、BaseEvalPythonUDTF 抽象、AnyValue 的诊断构造与 QueryCompilationErrors.columnNotInGroupByClauseError/error-conditions.json。对应测试依据为 LogicalPlanIntegritySuite 的身份主题、AnalysisErrorSuite 的嵌套聚合/相关标量主题和 AnalysisSuite 的 CollectMetrics 位置背景；C++ 其他次序/停止边界场景从实现推导，未运行 JVM suites。后端实际核读固定 DuckDB 2.0.0 的 bind_select_node.cpp 分组 collation 分支、VectorOperations.Hash/HashTypeSwitch 和既有比较绑定入口。

[catalyst_plan_integrity](../../modules/query/catalyst/tests/plan_integrity_test.cpp)覆盖分析条件/SQLSTATE/Origin、参数及分组合法性、错误优先级、源作用域与 collectFirst 边界、UDTF/Generate/Window/Lateral 位置、原生能力失败传播、实际 VARIANT 分组，并通过真实 RuleExecutor 测试 full/lightweight 输入及逐规则错误交付。聚合函数和 Generator 夹具仅提供描述，不声称执行这些函数。生产 Optimizer/catalog/规则批次及 CheckAnalysis 尚未接线，现有生产规划入口仍未切换。

<a id="unpivot-node"></a>
## Unpivot 与未解析节点基础

[Unpivot](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/unpivot.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/unpivot.cpp)对应固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 basicLogicalOperators.scala Unpivot 全类。[unresolved_plan.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_plan.hpp)对应 analysis/unresolved.scala 的 UnresolvedNode/UnresolvedLeafNode/UnresolvedUnaryNode：C++ 以形状基类模板和分类接口组合，保持单一 LogicalPlan/TreeNode 身份，output 为空、resolved 为 false。头文件归规划库，不要求通用表达式库反向依赖 LP。

字段按源保存 ids:Option[Seq[NamedExpression]]、values:Option[Seq[Seq[NamedExpression]]]、aliases:Option[Seq[Option[String]]]、variableColumnName、valueColumnNames、child。只要求 ids/values 至少一项定义；None、Some(empty)、嵌套行边界和可选 alias 均参与结构身份。普通表达式遍历按 ids 后接 values 的行顺序展开；改写保持布局并要求 NamedExpression，替换孩子保持全部参数。metadataOutput 明确为空，UNPIVOT 为 intrinsic pattern；固定 LogicalPlanVisitor 没有 Unpivot 专用 case，因此沿源 generic default，不新增访客类别。

`can_be_coercioned` 保留短路顺序：values 定义且非空、全部 value 已解析、ids 定义且全部 id 已解析；不额外要求孩子 resolved。`values_type_coercioned` 只在此前提下比较首组各位置与其余组相同位置的类型，不执行 Cast。Source DataTypeUtils.sameType 委托 DataType.sameType（忽略 NULL/metadata，字段名按分析配置比较）；本项目计算类型由 DuckDB 决定，适配为保留原生完整类型/collation/alias，并用 DuckDB Identifier 的字段名相等规则递归比较 Schema 附件。既有完整性 schema 比较仍默认精确名字，不因这个调用改成大小写不敏感。

保留源节点的阶段边界：空首组时谓词可能真、较短后组会越界拒绝、较长后组的额外列不由此谓词检查；值宽度/名字数量等 SQL 合法性属于后续 Analyzer/CheckAnalysis，不能在节点构造中提前增加另一套条件。实际读取 TypeCoercionBase.UnpivotCoercion 与 Analyzer.CleanupAliases 的调用点，两条独立规则已接入，见[UnpivotCoercion](catalyst-rules.md#unpivot-coercion)及[CleanupAliases](catalyst-rules.md#cleanup-aliases)，完整 Analyzer 尚未闭合。[ResolveUnpivot 的 Expand 降低](catalyst-rules.md#resolve-unpivot)已有独立规则与固定点验证；PG adapter、原生 Expand lowering 和完整 Task 执行仍待接通。

[catalyst_unpivot](../../modules/query/catalyst/tests/unpivot_test.cpp)验证上述 None/空/分组布局、解析短路、类型就绪与转换分离、原生字段名与 collation、普通表达式复制、metadata 输出边界、clone/hash/孩子替换。对应上游依据为 UnpivotParserSuite 的单值/多值/alias 节点形状及 DatasetUnpivotSuite 的缺列/无值/不兼容类型和非法参数主题；源码谓词未找到独立直接测试，C++ 阶段边界断言从固定实现推导。没有运行上游 parser/JVM suite，也不以该合同测试宣称 Unpivot SQL 已可执行。

<a id="object-plans"></a>
## ObjectProducer/ObjectConsumer 与对象 Schema 节点

[object.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/object.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/object.cpp)移植固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 logical/object.scala 中 ObjectProducer、ObjectConsumer、DeserializeToObject 和 SerializeFromObject 四项完整规划合同。C++ 通过 ObjectProducingNode<Base> 组合真实节点基类与类型接口；它可组合 UnaryNode 或 ObjectConsumer，保留一份 LogicalPlan/TreeNode。分类依靠实际类型，供 CleanupAliases 等规则消费，不能用节点名字或 pattern 假装接口成立。

ObjectProducer 的 output 是 outputObjAttr 单列，producedAttributes 仅含该属性。ObjectConsumer 保留 UnaryNode/ReferenceAllColumns，构造时要求 child.output 恰好一列；inputObjAttr 从孩子输出取得，references 由全部输入列决定，即使 serializer 为空或仅含常量也不能丢掉对象输入。两者的组合继续分别拥有输入引用与输出产出事实。

DeserializeToObject 的 Product 表达式顺序为 deserializer、outputObjAttr，复制要求第二项仍为 Attribute；替换孩子保留两项字段，DESERIALIZE_TO_OBJECT 为 intrinsic pattern。SerializeFromObject 保存 Seq[NamedExpression] serializer，输出按顺序取 toAttribute；表达式改写仍要求 NamedExpression，复制孩子重新检查单列输入，SERIALIZE_FROM_OBJECT 为 intrinsic pattern。它不继承 producer 的 producedAttributes，沿源默认合同。输出 Schema/metadata/身份复用既有 Attribute/QueryPlan；诊断 JSON 暴露构造字段，沿现有 C++ 树渲染规则，不充当传输或持久计划协议。节点不提前强制表达式与输出类型一致或补输入列，后续完整分析与原生绑定仍负责合法性。

此层的单一对象字段使用 DuckDB 原生类型描述，编码/解码计算由后续原生表达式和 Task backend 承担。本增量不提供 Java/Scala Class、Encoder、Any callable、JVM 对象执行或通用 C++ row/value serde。AppendColumns 已按下述原生 callable 边界补入；MapPartitions、AppendColumnsWithObject 等其余对象节点及执行实现仍待移植。[CleanupAliases](catalyst-rules.md#cleanup-aliases)已消费上述真实类型，尚未接入 Analyzer 批次。

实际读取固定 object.scala 的上述合同与 AppendColumns/AppendColumnsWithObject 的依赖，ObjectSerializerPruningSuite 的 SPARK-26619 提供 SerializeFromObject 剪裁的使用背景；未找到四项节点合同的独立直接 suite。[catalyst_object_plan](../../modules/query/catalyst/tests/object_plan_test.cpp)从固定实现推导单列输入拒绝、空/常量 serializer 引用、普通表达式顺序/形状、复制/hash/孩子替换、metadata、具体 pattern、未修补缺失输入和 producer+consumer 组合身份。该测试为 Schema/树合同 UT，没有运行对象序列化优化规则、JVM suite、PG SQL 或 Task 数据路径。


### AppendColumns

同一 object.hpp/.cpp 按固定 object.scala 保留 AppendColumns 的 func、argumentClass、argumentSchema、deserializer、serializer、child：输出为 child.output ++ serializer.toAttribute，普通表达式序列为 deserializer 后接 serializer，默认 producedAttributes 保持空，pattern 为 APPEND_COLUMNS。复制、改写、结构身份保留非表达式字段，serializer 必须仍为 NamedExpression。没有加入 Gather、物化或 C++ 计算。

必要后端适配：JVM Class 改为 DuckDB 原生对象表示类型，StructType 改为 PlanSchema，Any=>Any 改为[不可变原生 unary callable 定义](catalyst-expressions.md#native-callable)。func 不是普通表达式孩子；改写编码表达式不能改写它。QueryPlan.deterministic 与固定源码一样可覆盖；此节点额外承接原生 callable 的 volatile/consistent 事实，避免 backend 函数的不确定性被隐藏。没有持有连接、C++ 调用函数指针或复制引擎 kernel。

实际核读固定 logical/object.scala 的 AppendColumns/AppendColumnsWithObject 和 execution/objects.scala 中对应 Exec；本增量仅移植 AppendColumns 规划描述，不包含 Exec、对象 lowering、PG adapter 或完整 Task 执行。测试 [catalyst_callable_cleanup](../../modules/engine/duckdb/tests/callable_cleanup_test.cpp)核对字段布局、输出/引用、复制/hash、函数 callsite 身份、局部改写、实际类型清理跳过及后端确定性；并非对象执行 suite。


<a id="pivot-node"></a>
## Pivot 待降低描述

[Pivot](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/pivot.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/pivot.cpp)按固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 basicLogicalOperators.scala 同名 case class 保留 groupByExprsOpt、pivotColumn、pivotValues、aggregates、child。None 与空 group 列表不同；表达式 product 按该字段顺序遍历，group 改写必须仍是 NamedExpression。resolved 恒 false，metadataOutput 为空，PIVOT 为 intrinsic pattern。未添加分析期 SQL 合法性检查、聚合计算、Gather 或物化。

输出先计算 pivotAgg，再拼 group.toAttribute：一个 aggregate 时列名取 value.toString，多 aggregate 时按 value-major 顺序取 value + "_" + aggregate.sql。每次 output getter 都按源创建新生成属性，不缓存或稳定化 ExprId；生成列 root nullable=true、metadata 为空，原生 aggregate 返回类型及嵌套 Schema 附件保留。C++ 诊断与字面量打印沿既有 Expression/native Value，不承诺 Spark 类型/SQL 字节完全相同。

实际核读固定 LogicalPlanVisitor、SizeInBytesOnlyStatsPlanVisitor、BasicStatsPlanVisitor 与 DistinctKeyVisitor 的 visitPivot：均选择对应 default，而非 BasicStats 的 size-only fallback。因此 CBO 保留孩子全已知的正行数乘积，未知则未知；size-only 不传播行数，二者不传播列统计；唯一键 default 为空。保留源正值过滤，包括零行孩子经该默认估算得到乘积 1 的行为，不在此加入特殊修正。

[catalyst_resolve_aliases](../../modules/query/catalyst/tests/resolve_aliases_test.cpp)覆盖 None/empty、output 顺序/命名/每次 fresh ExprId、原生复杂 Schema 注释、空列表、复制/hash、改写 Named 边界、真实访客、CBO 开关/未知行数及别名规则只改 group 字段。上游 DataFramePivotSuite 的 multiple aggregations、preserves aliases、groupby column definition 场景已读取，属于最终 SQL 行为目标；当前只是节点及分析合同验证，未运行该 suite、ResolvePivot、PG SQL 或原生 pivot 执行。


## ReturnAnswer 规划根标记

固定 basicLogicalOperators.scala 的 ReturnAnswer 已核读并按原结构接入 [return_answer.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/return_answer.hpp)：真实 UnaryNode，output 与 maxRows 委托 child，其他行为保持源继承合同；不额外保留 ordering 或发明新的消费/执行权限。它用于规划阶段识别 take/collect 的根，不能据该描述宣布结果收集 API 已完成。复制、表达式字段及诊断输出遵从永久 LP；默认 visitor 继续承接该节点，不人为赋予统计或唯一键特殊规则。

[spark_planner](../../modules/query/execution/tests/spark_planner_test.cpp)验证该节点及其在 [SparkStrategies 逻辑链接路径](spark-plan.md#sparkstrategyplanlater-与-sparkplanner-公共路径)中的作用；具体根 Limit/TopK 策略和生产 collect/take 尚未迁入。


<a id="join-statistics"></a>
## Join 的 size-only 统计与 distinct-key 传播

[正式访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SizeInBytesOnlyStatsPlanVisitor.scala:111–129` 与 `DistinctKeyVisitor.scala:102–123` 移植 Join 分派，复用永久 ExtractEquiJoinKeys/ExpressionSet/Statistics，不在 JoinSelection 增加估算公式。

size-only 的 LeftSemi/LeftAnti 直接返回完整 left.stats 值，保留 rowCount、attributeStats、isRuntime，也不读取右侧。具体 Inner、LeftOuter、RightOuter、FullOuter 的 equi Join，任一侧已知 distinct key 是该侧 extracted join keys 的子集时，新建仅含 size 的 Statistics，累加两侧中 sizeInBytes > 1 的项；两项都不满足时结果为 0，没有最小值钳制。其余路径保持原 default 的正大小乘积（空乘积 1）。Cross 不进入具体 Inner 分支。BigInt 计数不截断成 64 位；新建结果不保留输入的行数/列统计/runtime 事实。

distinct-key 的 Semi/Anti 返回左键；普通 equi 的 guard 按 left.nonEmpty || right.nonEmpty 短路。具体 Inner 两侧均在 join keys 上唯一时合并两侧证明；只有右侧满足唯一条件时，Inner/LeftOuter 保留左侧全部既有证明；只有左侧满足时，Inner/RightOuter 保留右侧证明；FullOuter/Cross 等回到空证明。判断方向始终为 distinct key ⊆ extracted join keys，不能反转，也不能只因存在某个联合唯一键就忽略缺失列。size-only 的 exists 只有访问到候选 distinct key 时才 canonicalize join keys；distinct visitor 则在 guard 成立后按源先构造 rightJoinKeySet、再构造 leftJoinKeySet，异常与读取次序不提前。

必要适配：[DefaultLiteralFactory](../../modules/query/catalyst/include/lemo/catalyst/expressions/default_literal_factory.hpp)是既有 ExtractEquiJoinKeys 原生 Literal.default 工厂类型的公共低层别名。原 extractor 的嵌套别名保持兼容，DistinctKeyOptions.default_literal 及 StatisticsOptions.distinct_keys 将同一依赖贯穿访客；没有新增 value evaluator。JoinSelection 捕获配置时将自身显式工厂复制到其统计快照，保障嵌套 NULL-safe Join 使用同一类型默认值语义。直接调用 stats/distinct_keys 的 owner 仍须在需要 NULL-safe keys 时提供工厂；缺失/类型错误/提供者异常沿原 extractor 明确传播。默认普通等值键不需要工厂。原生类型全集的默认值提供者尚未接入生产。

NULL-safe 的 extracted keys 是 Coalesce 与 IsNull 表达式，bare attribute 的唯一性不能凭数学等价自行当作这些表达式的子集；只有真实 extracted-key 证明才命中源分支。现有统计 optional 缓存及 distinctKeys lazy cache 的生命周期保持不变：配置/工厂不会刷新此前成功缓存；统计失效不重置唯一键缓存。失败后允许重试，调用方负责绑定环境与查询快照一致性。

实际核读固定 `DistinctKeyVisitorSuite.scala:116–150` 的 Semi/Anti、Inner 双侧、左右外、缺联合键及 Cross 断言，`BasicStatsEstimationSuite.scala:349–377` 的 SPARK-39851 CBO-off 大小求和断言。[catalyst_join_statistics](../../modules/query/catalyst/tests/join_statistics_test.cpp)覆盖这些主题及源码衍生的单侧/严格子集、0/1、BigInt、所有 size-only outer 分支、字段保留/丢弃、配置关闭、NULL-safe 工厂/精确证明、求值次序和错误传播；并通过真实 Distinct → 嵌套 Join 组合验证证明与估算交接。[spark_join_selection](../../modules/query/execution/tests/join_selection_test.cpp)验证无 hint 的嵌套 Join 自动选型、嵌套 NULL-safe 工厂贯穿及必要物理准备。不宣称运行了上游 JVM suites。

`BasicStatsPlanVisitor.scala:77–79` 已接入[JoinEstimation 主估算器](#join-estimation)；估算 None 时才以相同配置调用 size-only 访客，不用其结果冒充有行数的 CBO。[Aggregate/Project CBO](#project-aggregate-estimation)已接入；其他未迁统计分支、默认配置/类型能力服务、完整 Optimizer、生产安装及 AQE/Stage/恢复仍未闭合。本节只关闭 Join size-only/唯一键依赖，不等于完整统计/CBO 或端到端 SQL 已移植。


<a id="unary-statistics"></a>
## Project、Aggregate 与行数边界统计

[正式统计访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 `SizeInBytesOnlyStatsPlanVisitor.scala:34–48,61–71,84–101,131–145,149,178–185` 接入 Project/grouped Aggregate 的 unary 行宽比例、global Aggregate 单行，以及 GlobalLimit/LocalLimit/Offset/Tail 的独立分支。[EstimationUtils.get_output_size](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)对应固定 `EstimationUtils.scala:122–129`：rows>0 时乘原生行宽，否则返回 1；计数保持 BigInt，宽度继续使用既有 DuckDB 类型布局/avgLen 适配，不复制 Spark SQL 类型宽度表。

Project/grouped Aggregate 先取输入行宽，再取输出行宽，最后读孩子 stats，以 childBytes×outputWidth/inputWidth 做整数比值；结果 0 提升为 1，只返回 size，不传播 rowCount/列统计/runtime。global Aggregate 不读取 child.stats，固定 rows=1 并由输出字段计算大小，零列仍有 8 字节行开销。Distinct 继续调用同一 unary helper，而不是另设估算公式。

GlobalLimit/Tail 先原生求值边界、读孩子 stats，再取输出，known child rows 使用 min(childRows,limit)，unknown 使用 limit。Offset known 使用 max(childRows-offset,0)，unknown 使用 0。三者用 child.attributeStats 计算输出大小，但新建结果只含 size/rows，列统计与 runtime 不传播；不能因为孩子 bytes 与估算行数不匹配就复制 bytes。LocalLimit 同样先求值、再读取孩子 stats，即使 limit=0 也读取孩子；零时返回 size=1/rows=0，非零复制孩子的 bytes、总 rows、runtime，仅清除列统计。源 BasicStatsPlanVisitor 对这些行数边界直接 fallback，因此同一路径也适用于 CBO 配置；不等于其他 CBO 估算已完成。

必要适配：StatisticsOptions.constant_evaluator 使用 [ConstantEvaluator](../../modules/query/catalyst/include/lemo/catalyst/expressions/constant_evaluation.hpp)，与 ConstantFolding::Evaluator 保持同一类型及 ConstantEvaluation 的 evaluated/not_foldable/failed 结果，不新增计算回调协议。已折叠 INTEGER Literal 仅读取 DuckDB Value；非字面量必须由调用方提供原生 evaluator，失败原样抛出，not_foldable 或非 INTEGER/NULL 明确拒绝，不作 C++ 运算、强制转换或保守常量替代。实际 evaluator 可复用 CatalystExpressionCompiler.evaluate_for_folding，绑定及生命周期由完整 Task/查询 owner 拥有。配置仍只影响首次成功统计缓存；失败可以补齐原生 provider 后重试。

实际核读固定 `BasicStatsEstimationSuite.scala:205–248,415–436` 的 Offset、Local/GlobalLimit、Tail 已知行数及0边界，并确认测试会分别开关 CBO、失效缓存后比较完整 Statistics；`349–377` 的 grouped Aggregate 在 size-only Join 中的间接证据。没有把默认 CBO 的 ProjectEstimationSuite 或用 getOutputSize 生成期望值的调用冒充 size-only 专项验证；Project/global Aggregate、未知 rowCount 和错误次序由本地源码衍生夹具覆盖。未运行 Spark JVM suites。

[catalyst_unary_statistics](../../modules/query/catalyst/tests/unary_statistics_test.cpp)覆盖改变/清空输出行宽、零大小、全局及分组聚合、BigInt、已知/未知边界、avgLen 参与估算但不传播、runtime 与列统计、provider 缺失/失败/返回类型、缓存重试，以及 eval→child.stats→output 的错误次序。[catalyst_constant_folding](../../modules/engine/duckdb/tests/constant_folding_test.cpp)使用同一真实 DuckDB evaluator 将原生 Cast 作为统计 limit，并验证非法 Cast 错误传播。OneRowRelation 的 maxRows=1 不等于它的 Statistics 含 rowCount；行数未知时仍按源 limit 分支处理，不擅用另一个合同补值。

[ProjectEstimation/AggregateEstimation](#project-aggregate-estimation)已按原独立模块接入，仍保留事实不足时的 size-only fallback；[Sample 比例统计](#sample-statistics)已接入；[ScriptTransformation](#script-transformation) 已有永久节点与统计分派；[WithCTE/CTE 节点](#cte-operators)已接入主计划统计/唯一键分派；CTE 分析、内联/复用与执行规则仍待接通。默认 evaluator/session 安装、完整 Analyzer/Optimizer、实际 SQL/Stage/Worker 交接也未闭合，不以本节静态估算及原生常量夹具宣称完整统计或分布式执行已完成。


<a id="sample-statistics"></a>
## Sample 比例统计与十进制上下文

[visit_sample](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 `SizeInBytesOnlyStatsPlanVisitor.scala:157–165` 移植，`BasicStatsPlanVisitor.scala:27–28,95` 的 fallback 使用同一路径，保留传给 child 的 CBO 配置。先以 Double 计算 upperBound-lowerBound，再读取孩子 bytes、做十进制乘法和 ceil，仅在结果等于 0 时将 bytes 改为 1；随后再次读取 child.rowCount，已知才缩放，未知保持未知。结果只含 size/可选 rows，不传播列统计或 runtime。withReplacement 不另外影响公式，也不以 maxRows 为估算值封顶；源码允许的 epsilon 负比例和略大于1的比例不被重写或额外钳制。

[EstimationUtils.ceil_count_product](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)是原 `ceil(BigDecimal(count) * ratio)` 的语言/后端接缝，只处理规划计数。已实际核读 Spark `EstimationUtils.scala:72`，以及 Spark 所用 Scala 2.13.16 的 [BigDecimal.scala](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/math/BigDecimal.scala) 的 exact(BigInt)、apply(BigInt)、Double decimal 构造和乘法：左侧计数按 max(34,计数十进制位数) 确定上下文精度，乘法 HALF_EVEN 舍入后才 CEILING 到整数；不能改成精确有理数的最终 ceil，也不能先将 count 转成 Double。

必要类型适配明确保留：Scala 的 Double 入口通过 JDK Double.toString 生成十进制文本，本后端按已确定的 DuckDB 类型职责使用固定 DuckDB Value::DOUBLE(ratio).ToString。C++ 对这个引擎生成的有限数文本仅读取符号、十进制位及科学指数，用既有 BigInt/私有 HALF_EVEN 辅助完成规划计数的上下文运算；不实现 SQL decimal 类型、值 codec 或用户表达式计算。这个入口不承诺与所有 JDK 版本的文字化结果逐字或中间十进制数值等价，比例文字化不同可能改变估算值；其余计数精度/乘法舍入/ceil 保持源机制。未用固定宽度 SQL DECIMAL 替代任意精度规划计数，也未增加运行时 JVM 依赖。

非有限比例没有十进制表示，明确报错；即使 count=0 也先拒绝非有限比例，不把 Infinity×0 伪装为零。调用顺序保持先 child.stats.sizeInBytes 再转换 ratio，因此孩子统计失败先传播；这不改变 Sample LP 对 replacement Infinity 的源构造域。科学指数与 subnormal、signed zero、负乘积的 ceil 均在同一接缝处理。Source 的 size==0 修正只作用于 bytes，不将未知或负 rows 改写为0。

实际核读固定 `BasicStatsEstimationSuite.scala:251–260` 的 120 bytes/10 rows×0.5→60/5，以及未知 rows×0.11→14/未知；其 `checkStats:415–436` 分别开关 CBO 并失效缓存。未找到0/1/>1、epsilon-negative、非有限、大计数和 HALF_EVEN 边界的源统计专项，这些由本地源码衍生夹具覆盖，不登记为已运行上游 suite。[catalyst_sample_statistics](../../modules/query/catalyst/tests/sample_statistics_test.cpp)覆盖上述边界、CBO 子配置/两次 stats 读取、列/runtime 丢弃、Double 边界相减、科学指数、subnormal、77位计数和正负 ceil；固定十进制夹具区分 HALF_EVEN 两种 tie，以及中间舍入使最终结果尾数为6、精确有理数直接 ceil 却为7的情况。参考整数期望值按独立 decimal 上下文计算固化，不调用被测 helper 生成断言。

[spark_join_selection](../../modules/query/execution/tests/join_selection_test.cpp)另验证采样估算改变自动广播的较小侧选择，同时保留待规划的 Sample LP。本节不证明真实 Sample 任务、随机数分区/重试语义、数据结果或分布式布局；SampleExec/Stage/Task 原生接线、其余 CBO、默认生产安装仍未闭合。统计只读元数据，不派发数据任务或执行原生采样。


<a id="project-aggregate-estimation"></a>
## ProjectEstimation、AggregateEstimation 与 Alias 列统计

[ProjectEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/project_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/project_estimation.cpp)与 [AggregateEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/aggregate_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/aggregate_estimation.cpp)分别对应固定 Spark 4.0.1 的 `ProjectEstimation.scala:23–40`、`AggregateEstimation.scala:24–75`。它们归既有 plans/statsEstimation，不把估算塞入 JoinSelection 或原生 Task。estimate 返回 optional<Statistics>；BasicStatsPlanVisitor 按原 `42–43,85–86` 在 None 时才惰性进入 size-only，传给孩子的查询配置保持不变，不将 CBO 全局关掉。

Project 先用 rowCountsExist 检查孩子 rowCount，再读取 childStats。共享 alias 统计追加到 child 列统计序列之后，AttributeMap 以 ExprId 做 last-wins 合并，再按 Project.output 过滤。结果复制 childStats，仅替换 bytes 与列统计，保留 rows/isRuntime；空输出/零行沿 getOutputSize 保持最小正字节。没有行数时返回 None，常量 alias 不因此提前求值。

Aggregate 先读取孩子统计、检查全部 grouping 都是 Attribute 且具有 distinctCount/nullCount，再执行 rowCountsExist。即使前者不足仍按源执行行数检查；不因 deterministic 函数或 Alias 可追到 Attribute 就扩大源 grouping 资格。合格时将每键 NDV 加上（nullCount>0 时的）一个 NULL 组，用 BigInt 相乘；有分组再以孩子 rows 封顶，无分组固定一行，包括空输入。输出列统计只取孩子已知统计和 shared alias 的映射，不缩放其 NDV/nullCount/histogram，也不凭聚合函数名生成 SUM/COUNT 等结果统计。结果新建 Statistics，runtime 为默认 false，与 Project 复制孩子不同。事实不足返回 None；异常不伪装成 None。

[EstimationUtils](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)的 row_counts_exist/get_alias_stats 对应 `EstimationUtils.scala:30–31,83–99`。前者顺序短路 forall，空列表为 true。后者仅扫描顶层 Alias：Attribute alias 且原列有事实时先复制完整 ColumnStat；否则只有 foldable 且 deterministic 的 child 才原生求值。NULL 常量给 NDV=0、无 min/max、nullCount=输出rows；非NULL 常量给 NDV=1、min=max=原生值、nullCount=0。即使 Project 输出 rows=0，非NULL常量仍按源保留 NDV=1。新常量统计无 histogram、version=2；Attribute alias 则保留原列全部字段/版本。重复 ExprId 的追加覆盖顺序由 AttributeMap 承接，不改成列名或结构身份。

必要类型适配：常量求值复用 StatisticsOptions.constant_evaluator/ConstantEvaluation；Literal 只读 DuckDB Value，其他常量由真实 CatalystExpressionCompiler.evaluate_for_folding 提供。缺失 provider、not_foldable、返回类型与原表达式不符或原生失败明确传播，不将这些能力/绑定错误当作普通事实缺失。常量求值后读取 DuckDB 单列 TupleDataLayout 的默认数据宽度填写 avgLen/maxLen，不用字符串实际 payload 长度替代 source defaultSize；固定 v2.0.0 的 VARCHAR 数据宽度为24字节（top-level heap-size字段8 + string descriptor16），已核读 `tuple_data_layout.cpp:82–112`，不误写为仅descriptor的16字节；行宽仍沿既有 VARCHAR/BLOB descriptor 适配。规划层只操作统计计数与原生只读值，不求用户表达式或建立另一套类型/UDF规则。

实际核读固定 `ProjectEstimationSuite.scala:30–62,134–163` 的 Attribute alias、空输入、NULL/非NULL常量统计，`AggregateEstimationSuite.scala:76–137` 的 NDV乘积/上界、global/empty 和 NULL组；独立源码核对还读取了两个完整 Suite。原 type-width 断言按 DuckDB 布局适配，不冒充 Spark 类型宽度相同。上游 JVM suites 未运行；这些 Suite 未覆盖的 None/fallback、runtime区别、配置/短路、常量错误、非确定性和重复 ExprId 由本地源码衍生夹具补证。

[catalyst_project_aggregate_estimation](../../modules/query/catalyst/tests/project_aggregate_estimation_test.cpp)验证这些合同、完整列字段/版本/histogram、grouping资格、BigInt、已知/未知行数、共享 alias 和错误边界。[catalyst_constant_folding](../../modules/engine/duckdb/tests/constant_folding_test.cpp)通过真实 DuckDB Cast 验证 CBO alias 的 min/max/NDV/长度及零行输入下的求值失败；不以受控 callback 夹具替代原生证据。原 Project/Aggregate/Distinct/单输入统计测试也消费正式 visitor。缓存/失效继续遵守 LogicalPlanStats 原合同，没有按配置另建并行缓存。

[UnionEstimation](#union-estimation)已独立接入；[FilterEstimation](#filter-estimation)已接入；[JoinEstimation](#join-estimation)已接入；仍未完成：其余统计辅助、完整配置/绑定环境和默认生产安装，以及完整 Optimizer/CBO join reorder、AQE/Stage/恢复。两个 estimator 的实现和局部验证不证明所有 native 类型/函数、完整 SQL 或生产规划器已经闭合。


<a id="union-estimation"></a>
## UnionEstimation 与原生边界比较

[UnionEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/union_estimation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/union_estimation.cpp)按固定 Spark 4.0.1 `UnionEstimation.scala:30–127` 迁入 plans/statsEstimation。BasicStatsPlanVisitor 沿固定 `BasicStatsPlanVisitor.scala:99–101` 调用该模块，保留 optional 返回与惰性 size-only fallback；原估算器在正常取事实成功后始终返回 Some，即使 rowCount 未知也不以 size-only 代替列统计计算。

先对所有孩子的 bytes 求和，再以 rowCountsExist 顺序检查全部 rowCount，全部已知时才逐项求行数和。行数缺失不阻止后续列统计；所有求和保持 BigInt，不把零大小提升为1、不按 ExprId 去重孩子。同一孩子出现三次仍计算三次。输出的名字/ExprId/元信息/合并 NULL 性由已有 Union.output 按首分支身份提供，不新建第二个输出模型。

min/max 和 nullCount 分别按 children.output.transpose 的列位置操作，名称或 byName 标记不改变该算法；按名规则必须事先将输入映射到位置。两类过程均先筛选所有合格位置，再计算所有选中位置，保留源取事实/异常次序。min/max 要求输出类型有资格且每个孩子的对应属性均具有完整边界；严格 lt 才替换，因此相等时保留先出现的值。没有增加 min<=max 检查，源 Suite 的 Double 输入本身包含反向区间。nullCount 完全独立：不要求 min/max 或相同类型资格，但该位置每个孩子都必须有 nullCount。缺失某类事实仅丢弃该类摘要，不补零、不仅合并已知孩子。

最终按属性合并 min/max 与 nullCount，新建 ColumnStat/Statistics，只保留这三项列事实与 bytes/可选 rows。输入的 distinctCount、avgLen/maxLen、histogram、ColumnStat版本及 runtime 不继承；列版本沿源新建对象为2。列估算完成前的事实或绑定错误直接传播，不能当作未知统计吞掉。空孩子/零列在构造域下分别遵从空和/空列；空 Union 仍 unresolved，这不证明合法 SQL/可执行 Union 已完成。

必要类型适配：Spark 的 numerical/date/timestamp/ANSI interval 白名单映射到固定 DuckDB 对应标量类型，包含原生 signed/unsigned 及128位整数、浮点、Decimal、Date、多精度 Timestamp/TZ 和 Interval；未扩到 VARCHAR/BOOLEAN/TIME/集合/未知自定义类型等 min/max 家族。这是统计摘要资格，不限制这些类型的查询执行，也不增加 Gather。nullCount 仍适用于不合格的 min/max 类型。

值排序直接调用固定 DuckDB Value::operator<，没有通过 Double、中间字符串或 C++ 自定义比较复制 SQL 运算。实际核读 DuckDB v2.0.0 `value.cpp:2106–2108`、`value_operations/comparison_operations.cpp:75–88,199–224`：原生比较遇到不同类型会尝试 force-cast，因此适配在实际比较前要求两值都与 Union 输出原生类型（含 collation）匹配，错误明确拒绝，不让列统计成为第二个类型转换入口。首个边界值按源直接赋值，单孩子不会调用比较器；该保护不是所有统计输入值的完整类型验证器。DATE/Timestamp/Decimal/Interval 均以原生带类型 Value 提供；不搬入 Spark PhysicalDataType/类型表。NaN、Infinity 和 signed zero 的排序由 native 比较拥有，不据此宣称所有 JVM/后端的排序等价或完整类型资格已经证明。

实际核读固定 `UnionEstimationSuite.scala:27–169` 的 size/rows、不同名字与 ExprId 的位置映射、12类边界和字段丢弃；独立源码核对另读取完整 Suite 的 `172–215` 缺 min/max、`218–261` 缺 nullCount。`BasicStatsEstimationSuite.scala:314–327` 的三次同输入及 CBO 开关断言已独立核对；上游 JVM suites 未运行。源统计 Suite 未覆盖的未知行数、缺整个列事实、非合格类型、runtime、空构造域、NaN/zero及错误次序由本地源码衍生夹具补证。

[catalyst_union_estimation](../../modules/query/catalyst/tests/union_estimation_test.cpp)验证上述机制、原生标量家族实际比较、uint64大值精度、NaN/首个相等 signed-zero、绑定错误不隐式转型、筛选/合并阶段次序、BigInt、空域和 CBO 配置；[catalyst_union](../../modules/engine/duckdb/tests/union_test.cpp)消费正式 visitor 与原生绑定表达式，验证既有节点/缓存合同。Union→Project→Aggregate 的组合夹具验证属性映射继续可用，而没有 NDV 时 Aggregate 仍按原路径 fallback。这里只计算规划统计，不执行真实 Union 数据、Shuffle、PG 或完整 Task；Filter/Join CBO、默认配置/Analyzer/Optimizer 安装、AQE/Stage/恢复仍未闭合。


<a id="filter-statistics-support"></a>
## FilterEstimation 依赖：ColumnStatsMap 与 ValueInterval

主估算器还依赖 In/InSet 永久表达式；两者的描述与原生编译已接入对应验证，[OptimizeIn 规则](catalyst-rules.md#optimize-in)已独立接入，[FilterEstimation 主消费者](#filter-estimation)已接入；固定源码、原始集合与执行集合合同、OptimizeIn 及原生绑定顺序见[表达式依赖核查](catalyst-expressions.md#in-expression-dependencies)。Like/Contains/StartsWith/EndsWith 在固定 FilterEstimation 的 unsupported 分支返回 None，不是本估算器必须先补齐的表达式家族。

[ColumnStatsMap 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/column_stats_map.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/column_stats_map.cpp)对应固定 Spark 4.0.1 `FilterEstimation.scala:875–927`；[ValueInterval 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/value_interval.cpp)对应固定 `ValueInterval.scala:25–94`。两者属于 plans/statsEstimation 的永久依赖，未将它们当作完整 FilterEstimation；[直方图公共辅助](#histogram-estimation-support)已接入；[主估算器的谓词分派与更新标志](#filter-estimation)已接入对应验证，其他未迁统计仍待完成。

ColumnStatsMap 保存不可变 originalMap 与按 ExprId 更新的 mutable overlay。contains/get/at 和 hasCountStats/hasDistinctCount/hasMinMaxStats 优先读取更新，更新是整份 ColumnStat 覆盖，不逐字段补原值。output_column_stats 只遍历 originalMap，保留原 Attribute 代表；新增但不在原图中的 overlay 键可查询，却不新增到输出。调用原始 ColumnStat.update_count_stats(before,after,updated)，实际缩放分子使用旧计数，更新值决定门禁并提供其他字段；不能改为在 updated stat 上调用。输出不回写 overlay；row=0 时清空整图属于外层 FilterEstimation，helper 本身不抢该职责。这是每次估算的局部状态，不是共享统计权威。

ValueInterval 保留 Numeric/Default/Null 三类。工厂先处理 VARCHAR/BLOB 的 Default，再判断任一边界缺失而返回 Null，最后才转换 Numeric。Default.contains 恒真，Null.contains 恒假；Numeric 使用 toDouble 后的原始 min<=value && max>=value。is_intersected 先匹配 Default（包括 Default×Null 为真），再匹配 Null，最后 Numeric 使用 Double.compareTo。实际核对 [Java 17 Double 比较合同](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Double.html#compareTo(java.lang.Double))，保留 NaN 排在普通值之后、signed zero 有序的语言原语；不能用同一种 comparator 统一 contains 与 overlap。

intersect 的 Default 分支返回无 min/max；Numeric 用原始 <= 选择较大下界/较小上界，再按显式目标类型依次恢复。源注释要求调用方先保证重叠，本方法不新增重叠/区间顺序校验；Null/未知子类型等其他组合明确报 unsupported pair。Double 范围抽象有意近似，宽整数超过2^53可能丢失低位，不能把该规划估算当成精确数据过滤或约束证明。

[EstimationUtils.to_double/from_double](../../modules/query/catalyst/src/plans/logical/statistics.cpp)对应固定 `EstimationUtils.scala:131–155` 的语言/后端转换接缝。数值/Boolean 用 DuckDB Value::DefaultCastAs；Date 与 Timestamp 各精度/TZ 变体先用固定 SDK 的 DateValue/TimestampValue 等 getter 读取其自身 epoch 单位，恢复时由原生整数 cast 和 Value::Numeric 构造相同目标类型。已核读 DuckDB v2.0.0 `value.cpp:1444–1506,1966–1995` 及 `timestamp_base.hpp`，不混用秒、毫秒、微秒和纳秒。NULL/类型不匹配或未支持转换明确拒绝，没有新建 SQL 值计算/row codec。

必要差异明确保留：原生整数 cast 使用固定 `numeric_cast.hpp:79–86` 的 nearbyint，而 Scala 原码用 toInt/toLong 等截断；原生 Boolean 非零为真，而非 Scala 的 double.toInt==1；Decimal 恢复使用原生目标 precision/scale，而非不带目标域的 Decimal(double)。例如当前原生环境0.5→INTEGER为0，1.6→2；这些是 DuckDB 类型规则适配，不宣称逐值等价 Scala 转换。

合法原生大整数/Decimal 端点转 Double 可能近似到本类型域之外，例如 BIGINT 最大值近似为2^63。恢复时仅在 Double 等于该原生类型端点的 Double 近似时，使用 DuckDB MinimumValue/MaximumValue 恢复端点；类型极值由引擎提供，没有 C++ 类型宽度/数值范围表。时间戳的整数 epoch 沿同一端点恢复。其他越界值继续使用原生 cast 并报错，不把任意非法值钳制进类型域；这只是规划边界近似的恢复，不改变 SQL Cast 算子。特殊日期/Infinity、自定义类型 alias 及全原生类型全集未作通用验证。

实际核读固定 `FilterEstimationSuite.scala:860–884` 的三类列统计能力门禁；独立源码核对另登记顺序 AND/重叠/计数缩放的相邻 Filter 用例，未把它们当依赖模块已经接线的执行证明。未找到独立 ValueIntervalSuite，Default×Null、NaN/zero、非法 intersect、ExprId 覆盖及 old numerator 等边界由本地源码衍生夹具验证。上游 JVM suites 未运行。

[catalyst_filter_statistics_support](../../modules/query/catalyst/tests/filter_statistics_support_test.cpp)覆盖上述状态、缩放、区间和真实 SDK 转换，检查原始键与代表保留、新增 overlay 不输出、未知/小计数门禁、重复输出不修改状态、Numeric/Default/Null/未知分派、NaN和zero的两种比较、类型恢复与溢出，以及合法极值的 Double 往返。既有 Statistics 的任意精度舍入测试继续覆盖被复用的计数缩放。[Filter 主估算器](#filter-estimation)已消费这些依赖；本节的依赖测试仍不证明 Filter SQL、Task 或生产配置已闭合。


<a id="histogram-estimation-support"></a>
## 直方图区间占比、裁剪与重叠辅助

[EstimationUtils 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)的 num_bins_holding_range、trim_bin、get_overlapped_ranges 及嵌套六字段 OverlappedRange，与[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/estimation_utils_histogram.cpp)对应固定 Spark 4.0.1 `EstimationUtils.scala:158–423`。它们复用已有 Histogram/HistogramBin 值对象，属于 plans/statsEstimation，不另建直方图模型、synopsis 服务或 SQL 行计算器。

num_bins_holding_range 保留源搜索和断言顺序：范围在整体直方图内、同点不得两端均 exclusive、选中的 lower bin 不得在 upper bin 之后。upper inclusive 选最后覆盖 bin、exclusive 选首个；lower 规则相反。退化 bin 优先占比1，普通单点占比1/NDV，其他范围按宽度比例并以1封顶；跨 bin 由两个边界部分与中间完整 bin 数相加。没有新增 NDV>0 门禁或将 shared-edge 单点视为只属于一个 bin。

trim_bin 依次匹配 bin 包含请求范围、请求下界落在 bin 中、请求上界落在 bin 中、bin 被请求范围包含。单点结果为 NDV=1、height÷原NDV；非单点 NDV=ceil(原NDV×宽度比例) 后转 Long，height 乘比例。histogram_assert 以运行期 logic_error 表达源断言，Release 构建也不移除，不用 C++ assert 中止服务进程。空 bins 的 numBins 先由安全索引访问报错，源同样先读 bins.head；不将它登记为合法直方图接受条件。

这里的 Double→Long 是内部规划计数的源语言原语，保留 NaN→0 及越界饱和后才做安全 C++ cast；已核读 [JLS17 narrowing conversion](https://docs.oracle.com/javase/specs/jls/se17/html/jls-5.html#jls-5.1.3)。它不属于用户 SQL 类型转换，与上一节 DuckDB fromDouble 的职责不同；没有修改原生 SQL Cast 或在本地计算用户表达式。代码避免 Long最大值先转Double近似为2^63后产生未定义 C++ cast。零 NDV 及非有限比例继续遵从源 IEEE 运算/分支，不用未授权的统计清洗或概率钳制改写结果。

get_overlapped_ranges 先分别筛掉双方不与请求范围相交的 bin，再按左 bin 外层、右 bin 内层做原始配对；每对内部先裁剪左、再裁剪右，保留四个 overlap 分支的原顺序。左偏/右偏的端点接触显式给双方 NDV1、rows=各自height/NDV；普通重叠按双方宽度分别缩放。包含分支保留被包含一侧的完整 NDV/height。因此严格位于另一 bin 内的单点仍可能使另一侧 ratio=0，不能统一改成单点双方NDV1。结果按配对顺序追加，不排序或去重，重复退化 bin 产生的相同点范围全部保留。

OverlappedRange 的 lo/hi/leftNdv/rightNdv/leftNumRows/rightNumRows 均为 Double，C++ 只调整字段命名，不提前将 NDV 转回整数。Histogram.height 是等高 bin 的行数，并非在 helper 中再求总表行数；这组函数只消费统计元数据，不读取数据表、派发 Task 或搬运表数据。

实际核读固定 `JoinEstimationSuite.scala:133–272` 的五组完整有序 overlap 断言及直接 trim 断言：包含、裁剪点、重复倾斜点、不同倾斜点、同点请求四配对。独立源码核对登记 `FilterEstimationSuite` 的等值/开闭边界/连续范围直方图最终统计作为后续消费者依据，不能据此声称本项目 Filter/Join estimator 已接线；Filter 的实际消费者与验证见[主估算器](#filter-estimation)。未找到 EstimationUtilsSuite 或 numBins 的直接上游测试；零NDV、非法范围、内部单点ratio0、非整数ceil、NaN/Long边界由本地源码衍生夹具补证，JVM suites 未运行。

[catalyst_histogram_estimation](../../modules/query/catalyst/tests/histogram_estimation_test.cpp)覆盖这些原断言与边界，显式验证结果顺序/重复项、开闭端点、四重叠分支、点处理差别、assert失败及内部计数转换。既有 Statistics/ColumnStatsMap/Project/Union 测试继续验证 Histogram 值对象的复制、保留或丢弃。本节只关闭直方图公共辅助依赖；[FilterEstimation 主体](#filter-estimation)已接入，[JoinEstimation](#join-estimation)已接入；实际统计采集、完整 CBO/默认生产安装及 AQE/Stage/恢复仍未闭合。


<a id="filter-estimation"></a>
## FilterEstimation 主估算器

[接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/filter_estimation.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `FilterEstimation.scala:30–863` 接入既有 plans/statsEstimation；[BasicStats 访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)实际调用该估算器，None 时才使用原 size-only fallback。C++ 将每次估算的可变状态封装在内部 Estimator，公共静态 estimate 与已有 Project/AggregateEstimation 接口一致，不共享 overlay，不新增优化框架或全局状态权威。

构造时先取得 childStats 与 ColumnStatsMap；rowCount 缺失返回 None，已知时 unsupported 选择率默认100%。计算输出行数后，零行明确清空全部列统计，非零调用原 ColumnStatsMap 缩放；getOutputSize 使用原生输出宽度。成功结果复制 child Statistics，仅替换 size/rows/attributeStats，保留 runtime。CBO 关闭仍走原 size-only 估算，不保留无依据的行数/列统计/runtime，不因估算资格不足生成 Gather。

| 固定源码分支 | 采用的合同 |
|---|---|
| 82–119：AND/OR/NOT | AND 先左后右、不以零概率短路；OR/NOT 禁止写 overlay，但可读取此前更新；De Morgan 与双 NOT 使用 update=false；NOT NULL 为0；NOT 未知仍未知，不能先按1再求反；单条件最终概率边界保留 NaN |
| 133–224、361–368：谓词分派 | Literal、Attribute/Literal 等值/范围双方向、Literal-only In、InSet、leaf 的 NULL check、双列比较；不在统计模块计算任意 foldable 或解释 SQL 字符串 |
| 224–349：NULL/等值 | NULL 只对 LeafNode 孩子的直接 Attribute 估算；异常 nullCount 按源裁剪；等值先更新 overlay，再检查原 NDV/histogram，返回 None 也不撤销更新 |
| 383–441：IN | 数值先按 ValueInterval 筛选非 NULL，缺 min/max 为0；按源先 maxBy 再 minBy；String/Binary 直接使用原始 hset.size，保留其中 NULL 与 collation-equivalent 原值的计数，不拿运行时集合大小替代 |
| 454–637：数值范围/直方图 | no/complete overlap 不更新；partial 才更新边界、NDV/nullCount；开闭比较保存 Literal 本身，不±1；直方图先算当前整个有效范围，再算 datum/子范围，消费已迁入 numBinsHoldingRange |
| 653–856：两列 | count/minmax 门禁、NULL 限制 complete overlap、NULL-safe 特殊不相交条件；partial 固定1/3，保留 nullCount，先更新左再更新右；不把经验值重设计为另一套相关性模型 |

数值资格适配到 DuckDB numeric/Boolean/Date/Timestamp 各精度，转换继续使用既有 to_double 与原生类型规则；VARCHAR/BLOB 的区间/范围限制保留。未资格的额外原生类型不虚构数值选择率；已有数值资格中的真实转换错误不吞成 None。Like/Contains/StartsWith/EndsWith 属于原 unsupported 分支。源码依赖优化前置条件，例如 NULL-safe literal NULL 应由前序规则变成 IsNull；这里不冒充已接入完整默认规则批次/Analyzer。

共享 [ceil_count_product / decimal_ratio_to_double](../../modules/query/catalyst/src/plans/logical/statistics.cpp)维护规划计数的 Scala BigDecimal 左操作数上下文（max(34,数字位数)、HALF_EVEN）适配。原 Sample 专用名称改为通用名称，Sample 的算法不变。行数和两列 NDV 使用 BigInt count×Double 比例；单列范围先将 NDV 转 Double、做 Double 乘法，再把乘积转十进制 ceil，不能将两条顺序统一。NULL 比例保留整数分子/分母至上下文除法舍入后，再交原生 Double 转换，避免大计数先转成 Infinity/Infinity。有限 Double 文字化沿已声明的 DuckDB primitive 适配，不宣称全部字面值逐位等价 JDK；这些是统计元数据计算，不是 SQL 值内核或 row codec。

[估算器验证](../../modules/query/catalyst/tests/filter_estimation_test.cpp)使用真实原生比较绑定和受控统计叶，比较直接 estimate 与实际 stats 入口，覆盖源等值/反向比较、AND/OR/NOT/NULL、IN 上界、原始字符串集合、两列部分/完全/无重叠、leaf 限制、均匀/倾斜直方图、未知行数与列统计、runtime/零行清空，以及等值更新后 None、AND 零概率仍访问右侧。还覆盖 Boolean/Date/Decimal/毫秒 Timestamp、NaN 错误路径、400位计数、十进制上下文与二进制 halfway、单列 Double NDV 与行数十进制乘法的可观察差别，并让 AggregateEstimation 实际消费过滤后的行数/列统计。源基础和直方图断言来自实际核读的 FilterEstimationSuite（含零行用例不检查列统计的局限）；新增边界是本地源码衍生断言，JVM suites 未运行。

[Filter 合同](../../modules/engine/duckdb/tests/filter_test.cpp)同步验证已知行数的 conservative CBO 与既有缓存/size-only 行为，[Sample 统计](../../modules/query/catalyst/tests/sample_statistics_test.cpp)复验共享计数原语；已有区间/覆盖层/直方图测试仍分别承担依赖合同。静态独立复核不代替运行结果。这一增量是统计模块及既有访客接线，不是正式 SQL/统计采集或生产 CBO 验收；[JoinEstimation](#join-estimation)已接入；完整默认 Optimizer/BindingEnvironment/配置及生产入口、Stage/AQE/恢复仍未闭合。


<a id="join-estimation"></a>
## JoinEstimation 主估算器

[接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/join_estimation.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `JoinEstimation.scala:31–359`；[BasicStats 接线](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)实际调用并在 None 时委托 size-only 访客，保留子树的同一配置，不用 Basic default 访客额外制造行数。公共静态 estimate 与其他估算器一致，每次内部实例持有独立左右快照及键统计，无第二份全局规划状态。

构造无条件先取左 stats、再取右 stats，包括 semi/anti 与不支持的 JoinType。支持 Inner/Cross/LeftOuter/RightOuter/FullOuter、LeftSemi/LeftAnti；其他 None。semi/anti 随后只要求左行数，再读取左统计、按原生输出宽度重建结果，保留左列统计但不继承 runtime；这与[既有 size-only semi/anti 直接返回左 Statistics](#join-statistics)的职责不同。rowCountsExist、ExtractEquiJoinKeys、完整键资格收集、左右 distinctKeys 查询、cardinality 计算按源顺序执行；不能因左唯一或初始零行跳过右侧唯一性。

仅两侧都是 AttributeReference 且各自有 NDV/nullCount 的键进入估算，表达式键、NULL-safe 生成的 Coalesce/IsNull 键不擅自当作普通属性键。初始 cardinality 上界由双方/单方唯一性决定，否则为行数乘积；每一对使用原左右统计，所有相交对都写 keyStats，行数取各对最小估算值，不除多个 NDV 的乘积。初始/中途 card=0 才停止后续 pair 估算。临时 keyStats 保留结构 Attribute 相等与哈希、左写后右写，结束后才转换 ExprId-keyed AttributeMap；不提前合并或改成只保留决定最小行数的一对。

| 固定源分支 | 采用的合同 |
|---|---|
| 227–252：NDV | ceil(BigDecimal(leftRows×rightRows)/maxNDV)，新键 NDV=minNDV、null0；maxLen 双方皆有才取min，avgLen 双方皆有才先 Long 加法再/2；新 ColumnStat 使用默认 version |
| 255–297：直方图 | 原有 overlap 顺序；仅当前 hi 与紧邻前一 hi 不同才增加 NDV，每一项都增加 card；每项先做 Double 乘除，再按 BigDecimal 初始0的34位 HALF_EVEN上下文累计，最后 ceil；左右分别保留原直方图 |
| 71–146：等值输出 | Outer 下界按源公式；零输出清空列统计；inner=0 时补相应 NULL；inner=乘积时传播完整输入 map；partial Outer 保留相应侧，FullOuter 传播原 map；普通更新只筛有 count stats 的输出属性，非键用所属侧原行数缩放 |
| 148–156：无 equi | 包括 Outer 都按笛卡尔积，不另套 Outer 下界；原列统计整体传播，零行也不借用 equi 的清空分支 |

共享 [ceil_count_ratio、DecimalSum、null_column_stat](../../modules/query/catalyst/src/plans/logical/statistics.cpp)是统计元数据语言/后端原语：商保持整数至上下文舍入，DecimalSum 每步加法保持34位精度后再最终ceil；不是 C++ SQL decimal 类型或数据计算内核。平均长度用定义良好的 unsigned 运算保留 JVM Long 溢出后除2的行为。NULL 列长度用 DuckDB TupleDataLayout 默认槽宽（例如 VARCHAR 为24），不搬 JVM 默认长度；直方图边界用既有 typed to_double 获取原生数值/epoch，避免把原生日期显示字符串误作数值。Double 文字化仍是已声明的 native primitive 适配，不宣称逐值等价 JDK。

[主体验证](../../modules/query/catalyst/tests/join_estimation_test.cpp)比较直接 estimate 与实际 stats 入口，覆盖普通 NDV、Outer 的零/部分重叠、semi/anti、五组完整直方图（行数1200/1410/1800/2000/48050，左右交换、各自 histogram 保留）、四种唯一性组合、NULL-safe/computed key 门禁、未知行数与不支持类型的严格 fallback、keyless Outer 零行传播、长度缺失/版本/Long溢出，以及构造/semi 读取事件。新增源码衍生用例还验证右侧唯一性必读、初始零行仍读唯一性、键估算早停、重复左键的最后覆盖与各pair读取原统计、12类单行等值键、400位商、直方图 decimal 而非 Double 累加及 HALF_EVEN 进位。

源依据实际核读 JoinEstimation.scala 全文、JoinEstimationSuite 的普通/直方图/类型与fallback断言、StatsEstimationTestBase 和 BasicStats 的唯一性场景。原 tests 对部分统计采用自身结果作期望或缺少NULL矩阵的限制没有当作独立证明。没有运行 JVM suites；非 AttributeReference 的其他 Attribute 实现、同 ExprId 不同结构键最后折叠顺序、所有扩展类型/alias 和任意浮点边界仍无通用运行认证。

[旧 Join 合同](../../modules/query/catalyst/tests/join_test.cpp)/[size-only 与唯一键](../../modules/query/catalyst/tests/join_statistics_test.cpp)同步验证其边界：没有叶统计仍传递原叶错误，缺行数才回退；CBO关闭不改原策略。该增量只闭合所列统计机制与现有访客接线，[CostBasedJoinReorder](catalyst-rules.md#cost-based-join-reorder)已迁入独立规则；完整统计采集、默认 Optimizer/前置批次、配置/BindingEnvironment、生产入口及 Stage/AQE/恢复仍未闭合，不能从估算 fixture 声称真实 Join SQL 或集群执行已迁移。


<a id="predicate-subqueries"></a>
## ListQuery 与 Exists

[ListQuery](../../modules/query/catalyst/include/lemo/catalyst/expressions/list_query.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/list_query.cpp)与[Exists](../../modules/query/catalyst/include/lemo/catalyst/expressions/exists.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/exists.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/catalyst/.../expressions/subquery.scala:517–563,591–620`。具体逻辑子查询继续归 `cspark_catalyst_plans`，复用现有 PlanExpression/SubqueryExpression；计划是独立作用域，不是普通表达式 child。普通 children 保持 outerAttrs 后接 joinCond，references 只来自 outerAttrs，deterministic 同时依赖子计划，两类均 Unevaluable。

ListQuery 保留 plan/outerAttrs/ExprId/numCols/joinCond/hint：child_outputs 按源 take(numCols)，负数取空、超过实际列数则截断；只有 numCols>1 才形成该前缀的结构类型，其余值（包括0和-1）仍读取计划第一列的类型。resolved 的额外限制只有 numCols!=-1，不加正数或 schema 上界限制。空计划在标量分支保留访问错误，在多列分支可形成空结构。nullable 默认明确拒绝独立访问；固定 `SQLConf.scala:5246–5254` 的 legacy 开关默认 false，开启后返回 false，不能按各列 nullable 猜测结果。Exists 的 Predicate 类型是 BOOLEAN，nullable 恒 false。

两类 with_new_plan/outer_attrs/hint 保留其余源字段；普通 child 替换保留原 outer/join 分割。沿既有树 API 校验固定 arity，不另定义可变形子查询 children。canonicalization 先规范计划，再规范 outer/join，ExprId归零并丢 hint；ListQuery 保留 numCols。查询级 legacy 配置以构造快照适配 SQLConf，复制和规范化时保留，但不作为源 case-class 的新结构字段；跨配置仍由既有 BindingEnvironment/缓存隔离合同负责。

四族 Scalar/List/Exists/Lateral 的 C++ hint 入口区分 raw 输入与内部认证快照：公开原构造输入和 `with_new_hint` 继续复制 HintInfo 的原生值，截断外来 shared control block；`hint()` 保持原 const shared 引用接口，重复读取同一内部对象。`owned_hint()` 按值返回既有 `QualifiedNative<shared_ptr<const HintInfo>>` 封闭 token，内部 withNewPlan/outerAttrs、普通孩子复制及 clone 直接复用该 token，保留同一 owned payload/control block。PullupCorrelatedPredicates、RewriteNonCorrelatedExists 与 NormalizePlan 的实际重建也传递 token；没有指针注册表或通用 shared-pointer 豁免，原 Origin、孩子和 plan 校验仍先于 raw hint 资格准备。固定 [Spark subquery.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala) 的 case-class copy 保留现有 hint，专门 canonicalization 才清除 hint；普通 NormalizePlan 保留 hint，不能与 canonicalization 混同。[原直接夹具](../../modules/query/catalyst/tests/predicate_subquery_test.cpp)补严格内部身份、四族 copy/clone、外部 raw replacement 和 alias control block 持实际 PlanningRoot 的隔离断言。此配套已实现、未构建/未运行，不外推其他 native leaf 的身份或 SQL 执行能力。


多列结果沿现有 PlanSchema 的 DuckDB STRUCT/TUPLE 和 TypeAnnotations：按位置保留原名字、计算类型、nullable、metadata 及嵌套附件，不引入另一套类型系统。大小写冲突/重复及空名字沿已有位置类型政策，不因检测到重名而重命名或拒绝；这不是声称 DuckDB 类型构造器必然拒绝重名。仅访问前 numCols 列，不给去关联后额外输出附加原始 IN 查询类型。这里不计算 IN/EXISTS，不增加单任务/Gather 或数据序列化。

[直接验证](../../modules/query/catalyst/tests/predicate_subquery_test.cpp)覆盖字段/复制/hash/结构身份、各类 numCols、默认/legacy nullable、native 多列及重复名位置注释、模式位、canonical hint/ExprId/计划与表达式错误次序，并经已有通用 companion 方法确认相关/非相关子查询作用域。上游实际核读 `AnalysisSuite.scala:1721–1742`、`ResolveSubquerySuite.scala:34–57`、`BinaryComparisonSimplificationSuite.scala:234–263`、`ExpressionParserSuite.scala:139–143` 及相关 SubexpressionElimination 场景；它们是分析/优化/解析组合断言，不是上述所有 accessor 的直接测试，JVM suites 未运行。[InSubquery](#in-subquery) 永久节点及原生类型绑定已接入；子查询分析/去关联/物理 lowering 和 PG SQL 生产入口仍未接通；这些描述与门禁测试不构成 IN/EXISTS SQL 执行证明。

<a id="script-transformation"></a>
## ScriptTransformation

[节点/Schema](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/script_transformation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/script_transformation.cpp)对应固定 Spark 4.0.1 `ScriptTransformation.scala` 全文。保留 script、output、child、ioschema 四字段及 ScriptInputOutputSchema 的九字段：输入/输出 row format、serde class、serde props、record reader/writer class 与 schemaLess。属性序列保序且保留重复键，optional 的缺失与空值不混同。它是规划元信息，无脚本启动、行 serde 或第二个计算引擎。

按源 QueryPlan Product 字段提取，output Attributes 也属于 expressions；ReferenceAllColumns 使 references 仍为全部输入，输出改写要求保留 Attribute 形态。复制、结构比较/hash 与诊断 JSON 覆盖全部 schema 字段，JSON 仅是计划诊断。[访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)的 basic 与 size-only 分派均走各自 source default，不能混用；basic 已知零行孩子仍由源正值乘积给出 Some(1)，未知行数保持 None。distinct keys 回退为空。

实际核读节点、QueryPlan 表达式字段机制、两个 StatsPlanVisitor 的对应分派与 default，以及 DistinctKeyVisitor；源 PlanParserSuite 的 schemaLess/默认字符串/显式输出仅作为字段来源，不宣称已移植 parser。[catalyst_script_transformation](../../modules/query/catalyst/tests/script_transformation_test.cpp)验证所有字段身份、复制/表达式改写、完整输入引用、JSON 控制字符、统计正/零/未知与 distinct keys。[NonJoin 下推](catalyst-rules.md#push-predicate-through-non-join)已消费真实类型白名单。未接入脚本 Task 后端或 PG parser/SQL 路径。

<a id="cte-operators"></a>
## CTE 永久节点

[cte_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/cte_operators.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/cte_operators.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `plans/logical/cteOperators.scala` 全文建立六个节点及 CTEInChildren 组成机制。它们为 ColumnPruning、CTE 分析与优化提供永久结构，不是递归执行实现。

- UnionLoop 保留 id、anchor、recursion、可选 limit，沿已有 UnionBase 继承输出合并/约束，不获得具体 Union 的 UNION pattern。UnionLoopRef 保留 loopId、output、accumulated；new_instance 对每个位置独立分配属性身份。
- CTERelationDef 保留 child、原子生成的 id、originalPlanWithPredicates 和 underSubquery。resolved 时输出 child.output，否则为空。两种 self-reference 惰性查询仅查 ordinary child 树：CTERelationRef 须同时满足同 id 与 recursive；UnionLoopRef 只匹配同 loopId。复制重新建立惰性缓存。
- originalPlanWithPredicates 是完整 `(plan,predicates)` 可选 tuple，参与结构相等/hash；按固定 QueryPlan.scala 的 Product/Iterable 提取，它不属于 ordinary expressions/children，不随普通改写进入。不能为方便谓词优化而让历史快照变成第二棵可改写输入树。
- CTERelationRef 保留 cteId、显式 resolved、output、isStreaming、statsOpt、recursive。new_instance 先逐位置分配，再经按 ExprId 的 AttributeMap 最后写入映射；重复 ExprId 的位置最后共享同一个新属性代表，包括最后位置的属性元信息。此合同与 UnionLoopRef 的逐位置新身份不同。
- WithCTE 的 ordinary children 顺序为全部 cteDefs 后接主 plan；with_new_plan 保留定义。output、maxRows、maxRowsPerPartition、basic/size-only Statistics 和 distinct keys 均取主 plan；统计不能乘入定义，也不丢弃主计划已有 attribute/runtime 字段。CTEInChildren 用 C++ 基类组合沿原机制在每个普通孩子外放 WithCTE，不改变承接节点职责。
- UnresolvedWith 保留唯一 ordinary child、保序/可重复命名的 SubqueryAlias 定义和 allowRecursion。命名定义为 inner_children，仅参与诊断及结构身份，不被普通树遍历自动替换；simple_string 沿源显示 CTE aliases。不额外更改源继承的 resolved 行为。

逻辑 `Subquery(child, correlated)` 优化包装已按源basicLogicalOperators.scala:54–70定义，工厂、输出与基类合同见[InlineCTE依赖](catalyst-rules.md#inline-cte)；与SubqueryAlias、表达式子查询分别拥有职责。

CTERelationRef 缺少 statsOpt 及 UnionLoopRef 的默认统计只给出 defaultSizeInBytes，不臆造行数。[StatisticsOptions](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp)新增对应只读查询快照，默认 INT64_MAX，实际核读 SQLConf.scala 的 bytesConf/Long.MaxValue 定义；已知统计完整保留，with_new_stats 创建新节点而非修改已有缓存。配置安装仍待完整 session/Analyzer/Optimizer 链路。

实际核读 cteOperators.scala、MultiInstanceRelation、QueryPlan expressions 提取、AttributeMap 和三个访客对应分支；另读 ResolveRecursiveCTESuite 两个完整输入/预期树与 InlineCTESuite 的 SPARK-48307。它们是节点消费者与后续规则的测试依据，没有把 Analyzer/InlineCTE suite 的运行结果归给本节点移植。[catalyst_cte_operators](../../modules/query/catalyst/tests/cte_operators_test.cpp)验证重复 ExprId、两类 newInstance、全部字段复制/结构比较、历史 tuple 隔离、自引用检测、线程并发 id、WithCTE 孩子顺序/主查询统计与边界、非法孩子类型、UnresolvedWith 内外遍历以及 CTEInChildren 组合。

没有运行上游 JVM suite，[InlineCTE规则及检查准备](catalyst-rules.md#inline-cte)已接入独立合同验证；CTESubstitution及Substitution批次部件已有独立合同；[ResolveWithCTE独立规则](catalyst-rules.md#resolve-with-cte)已有，包括输出传播、四种递归计划降低及数量/位置检查；完整默认Analyzer与CheckAnalysis接线、CTE predicate pushdown、复用/Exchange和递归loop执行仍未完成，PG SQL链路尚未验证。节点存在不能作为这些机制已迁移的证明。


<a id="merge-rows"></a>
## MergeRows / Instruction 与 AttachDistributedSequence 元信息

[MergeRows 节点及指令](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/merge_rows.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/merge_rows.cpp)按固定 Spark 4.0.1 `plans/logical/MergeRows.scala` 全文接入，保留 isSourceRowPresent、isTargetRowPresent、三个有序 Instruction 序列、checkCardinality、output、child。Instruction 是真实 Unevaluable 表达式，nullable=false、dataType 为 native SQLNULL；Keep 的 children 为 condition+output，Discard 为 UnaryLike，Split 另保留 output/otherOutput 两段边界。相同平铺 children 不代表不同 Split 分组相等；三个序列的边界也参与节点身份。指令不执行 C++ 行计算。

producedAttributes 只含 output 中不属于 inputSet 的属性；references 合并普通表达式引用再减产出。当 checkCardinality=true 时，先按查询 resolver 从 child.output 找**首个** `__row_id`，缺失显式失败，并将其作为隐式必要输入。C++ Options 捕获既有 case-sensitive 配置；修改孩子后重新计算引用缓存，不复用旧引用。该事实由 [ColumnPruning](catalyst-rules.md#column-pruning) 消费，避免误删 cardinality 判定列。源声明未在节点执行条件或行数检查，本实现也不借元信息补出 MERGE runtime。

[AttachDistributedSequence](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/attach_distributed_sequence.hpp)对应固定 `pythonLogicalOperators.scala:346–361` 的纯节点：sequenceAttr 放在 child.output 前，producedAttributes 为该列，普通 expressions 仅该属性；复制保留身份、孩子和诊断字段，不新增 intrinsic pattern。内部函数/API、序号计算、缓存及 RDD 机制均未实现。实际核对 FunctionRegistry、Dataset.withSequenceColumn、Scala dataframe 测试及 pandas 调用：它主要用于 pandas 默认索引，但存在 Scala internalFn 调用，不能简单称为“只有 Python 可到达”。

[catalyst_column_pruning](../../modules/engine/duckdb/tests/column_pruning_test.cpp)验证 instruction 克隆/分段、真实 Unevaluable 分类、三个指令序列顺序、普通及隐式引用、重复名字下首 row ID、大小写配置、关闭 cardinality、缺 row ID、复制类型错误，以及保留必要 row ID 的实际列剪裁。序号节点验证生成属性、复制、未引用删除及使用时的输入剪裁。固定归档未找到直接的 MergeRows 元信息单测；另核读 MergeIntoTableSuiteBase 条件 DELETE cardinality 的相关端到端场景作为消费者依据，没有运行它或将其结果归给本描述。

本节不证明 MERGE/行级写入、重复匹配 runtime 检测、internal sequence SQL/API、pandas/Python、序号/缓存 RDD 或完整 Task 执行已接入；当前仅永久元信息及优化交接闭合。


<a id="in-subquery"></a>
## InSubquery

[节点接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/in_subquery.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/in_subquery.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/predicates.scala:359–420` 完整类核读并移植，具体定义归 cspark_catalyst_plans。它是 Unevaluable Predicate，不是普通 In 列表、字符串标记或可直接计算的子查询函数；复用 ListQuery、CreateNamedStruct、原生 SortOrder 资格及现有树合同。

children 始终为 values 后接唯一 ListQuery，普通复制重建 value 惰性缓存。标量 value 返回唯一输入，多列 value 按源构造 CreateNamedStruct，NamedExpression 用其 name，其他输入用 `_idx`；不在表达式 children 再加派生 value。零值列表在 value.head 对应访问处失败，不伪造空标量。默认 nullable 同时观察左值及 query.childOutputs；legacy 只看左值，不调用默认会拒绝的 ListQuery.nullable，也不把 numCols 之外的隐藏输出算入。

类型检查顺序保留长度、位置计算类型、原生排序资格。长度/类型不匹配保留 IN_SUBQUERY_LENGTH_MISMATCH/IN_SUBQUERY_DATA_TYPE_MISMATCH 及源参数键，显示类型为实际 DuckDB 类型。原生类型需由 adapter 先完成统一：比较每列的完整 native LogicalType（含 collation），忽略合成外层行的显示列名；嵌套 native STRUCT 名字仍属计算类型，未完成统一时明确不兼容，不在该节点另造 Spark 类型规则。该差异不应由 Gather 回退消除；输入统一/显式转换继续由原生绑定 adapter 负责。

[bind_in_subquery](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)以真实 native bind_named_struct/bind_order 生成 NativeInSubqueryBinding，保存左右列类型、可选 struct 绑定和排序家族事实，无 user 数据或子查询执行。缺证明时返回未绑定失败；左右类型变化、派生行名字变化使旧证明失效，须重新绑定。改 ExprId 而计算类型/名字不变时，复制后的派生行引用新输入，不能复用旧 value 树。结构身份/hash 包含完整原生签名及显式 legacy 配置，防 C++ 显式配置混用造成 nullable 错误等价；这是 SQLConf 查询快照的语言适配。

[catalyst_in_subquery](../../modules/engine/duckdb/tests/in_subquery_test.cpp)验证左右 nullable×legacy 矩阵、children/references、真实 Unevaluable/模式、scalar/multi value、clone/复制与原生证明失效重绑、长度/类型/缺绑定错误，以及 SimplifyBinaryComparisonSuite 的 SPARK-43413 对应真实 InSubquery Boolean literal 消费。重复逻辑字段名通过已支持的原生位置表示构造，实际 DuckDB 常量计算检查位置值及字段注释；这不是子查询计算测试。未降低 InSubquery 在已给出输入布局后仍由 native compiler 拒绝。

来源实际核读 predicates.scala 完整类、BinaryComparisonSimplificationSuite:234–263、OptimizeInSuite:124–160 及现有 ListQuery/CreateNamedStruct/SortOrder/native binder 调用链。源 IN 子查询 NULL 重写来自 NullPropagation；[规则本体](catalyst-rules.md#null-propagation)已迁入并作描述/组合验证，实际子查询 Task lowering 仍未完成；[AssertNotNull 描述](catalyst-expressions.md#assert-not-null)与[可信 Count/CountStar 身份](catalyst-expressions.md#native-aggregate-functions)已补齐，规则按源分支消费这些永久接口。源 Count(empty) 可折0、而合法 native count_star 必须是行计数，两者不能按名字或空参数混为一类。上游 JVM suites、IN/EXISTS Task lowering、PG SQL、Shuffle、多 Worker 和取消/恢复未运行，完整 Analyzer/默认 Optimizer 与生产切换仍未完成。

<a id="unresolved-relation-bridge"></a>
## UnresolvedRelation 与 AnalyzerBridgeState

[UnresolvedRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_relation.hpp)及[实现](../../modules/query/catalyst/src/analysis/unresolved_relation.cpp)对应固定 Spark 4.0.1 `analysis/unresolved.scala:109–167`；[NamedRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/named_relation.hpp)对应 `analysis/NamedRelation.scala`，原文均已核读。保留UnresolvedLeafNode/NamedRelation职责、multipartIdentifier/options/isStreaming、空output/未resolved、内建UNRESOLVED_RELATION pattern、name/tableName及skipSchemaResolution默认false。限定名不做目录扩展或大小写折叠；诊断名称按源 `CatalogV2Implicits.MultipartIdentifierHelper` 与 `QuotingUtils.quoteIfNeeded` 转义反引号。

require_write_privileges按源序列（包括重复）写入 `__required_write_privileges__`，非空时复制计划，空序列保持原对象；clear仅在存在该键时复制。复制options使用源delegate的规范键，不从original另造合并规则。TableWritePrivilege只表达INSERT/UPDATE/DELETE要求，不执行权限检查；PG/目录的实际权限权威未因此接通。C++普通叶子复制、结构hash/equality及诊断保留三个字段。

[CaseInsensitiveStringMap](../../modules/query/catalyst/include/lemo/catalyst/util/case_insensitive_string_map.hpp)按固定 `sql/util/CaseInsensitiveStringMap.java` 保留原始键map与规范键delegate；查询、entries、key_set/values及equals使用delegate，as_case_sensitive_map保留构造输入。C++的hash也按delegate值生成，保留固定Java类 `Objects.hash(delegate)` 的等价键哈希一致合同；使用既有C++字符串hash，不承诺与JVM的数值一致。值不做折叠。put/remove/put_all/clear拒绝修改，C++视图仅提供const访问；不引入Java集合可变视图副作用。当前ASCII key折叠及Boolean/Int/Long getter/default已实现；重复规范键按本机有序map遍历最后写入，不承诺Java HashMap不确定的遍历顺序。非ASCII option key及已有值的Double getter明确抛UnsupportedMetadataOperation，而不是错误地按ASCII/宽松浮点规则接受。

[AnalyzerBridgeState](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp)对应 `resolver/AnalyzerBridgeState.scala` 的真实可变relationsWithResolvedMetadata map。键是owned `UnresolvedRelation`，使用结构equals/hash，值是owned LogicalPlan；等价键覆盖，不同限定名、options值或streaming位区分，origin/tags不是结构键。它保留的是同一次元数据解析的结果，不是数据或计算缓存，不引入第二个目录。AnalysisContext现有typed桥接引用可以持有非空map，正常/异常退出沿原scope恢复。

实际读取：上述源码、`BridgedRelationMetadataProvider.scala`全文、`RelationMetadataProvider.scala`全文；后两者要求按扩展后的RelationId重建内部map且无额外blocking元数据查询，**当前已移植并接入Resolver的metadata入口**，机制及剩余边界见[metadata provider](catalyst-catalog.md#metadata-provider)；[Hybrid](catalyst-rules.md#hybrid-analyzer)生命周期及consumer已接，默认Analyzer的legacy发布点与完整View仍未完成。已读 `CaseInsensitiveStringMapSuite.scala`全文；`MetadataResolverSuite.scala:170–198/240–256` 的bridged/未bridged用例，以及HybridAnalyzerSuite嵌套bridge段。后两者为目录/分析组合测试，不是本地map的执行证明。[catalyst_analyzer_bridge](../../modules/query/catalyst/tests/analyzer_bridge_test.cpp)覆盖options值与原始键、整数边界/拒绝、关系复制/权限序列/结构身份、非空bridge map及嵌套context恢复；没有运行JVM、真实目录I/O或完整双路分析。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Unicode option-key Locale.ROOT折叠、Double.parseDouble语法及Java结构化错误对应 / catalyst util | 当前明确拒绝未支持域；按固定源补对应特殊字符/数字语法与错误验证，不作为Hybrid模式结构的前置 |
| TableIdentifier便捷构造 / analysis identifiers | 当前直接以长期multipartIdentifier构造；引入源TableIdentifier时补两项companion重载，不通过字符串重新解析 |
| legacy发布点与完整View / analysis resolver | RelationId、限定名扩展及Bridged provider已按源接入；Hybrid已建立双路bridge并消费，默认Analyzer仍未发布真实metadata，View配置交接未接。保留source metadata authority与重新映射，不以空map、指针键或bridge miss后二次目录查询替代 |
| Hybrid bridge生命周期与路由 / analysis | 本轮只闭合永久map及context承载；仍需双路创建/非双路清空/finally恢复和源异常选择验证，不能宣称完整Hybrid已实现 |

[WithWindowDefinition、序号及Lazy占位和Substitution六规则](catalyst-rules.md#substitution-batch)已接当前描述域；不表示Window完整分析或Task计算完成。


目录定位的UnresolvedNamespace/CurrentNamespace/UnresolvedIdentifier、LeafNodeWithoutStats、ResolvedNamespace/ResolvedIdentifier及FakeSystemCatalog，以及Create/DropVariable与DefaultValueExpression永久描述的固定源码和当前边界归[ResolveCatalogs合同](catalyst-catalog.md#resolve-catalogs)。变量描述用于保留父节点专用保护，不能据节点存在或qualify返回推导变量SQL/命令执行已支持。

DataSourceV2RelationBase/DataSourceV2Relation 已有 catalog 依赖的 batch 关系描述；源码对应、原生类型适配及 metadata 边界见[目录 owner](catalyst-catalog.md#data-source-v2-relation)。未据此宣称生产关系解析完成。


<a id="pipe-operator"></a>
## PipeOperator：分析作用域边界

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/pipeOperators.scala:45–61` 定义PipeOperator为普通UnaryNode，输出直接继承child，具有PIPE_OPERATOR pattern和不可变child复制。[C++描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/pipe_operators.hpp)保留此结构，不添加排序、行数或执行实现。

边界的实际消费者为 `analysis/ColumnResolutionHelper.scala:44–66`：递归查找并补入缺失属性时，和Distinct/SubqueryAlias一起禁止越过PipeOperator；仍允许解析边界本身输出的属性。[当前helper](../../modules/query/catalyst/src/analysis/column_resolution_helper.cpp)已保留此门禁，[聚焦测试](../../modules/query/catalyst/tests/column_resolution_helper_test.cpp)覆盖隐藏列阻断及可见列正常解析。

源 `AstBuilder.scala:6194–6198,6213–6217`在WHERE和query-result clauses构造边界，不代表每种pipe语法都统一包裹。`sql-tests/inputs/pipe-operators.sql:560–569`及`analyzer-results/pipe-operators.sql.out:1622–1666`验证丢掉的列不能从更早输入找回，SELECT后加LIMIT也保持UNRESOLVED_COLUMN；`analyzer-results:1427–1447`显示分析结果仍保留PipeOperator。源码与这些golden已核读，上游测试未运行。

移除阶段是Optimizer的[EliminatePipeOperators](catalyst-rules.md#eliminate-pipe-operators)，不是Analyzer内部批次。PipeExpression与ValidateAndStripPipeExpressions尚未移植；PG adapter/SQL入口未接Pipe语法，不宣称Pipe SQL已可运行。完成条件为按原描述实现聚合/非聚合资格及Window屏障检查，接入相应分析批次并验证错误边界；这是analysis所属待办，不以此阻塞其他FinishAnalysis合同。


<a id="resolved-inline-table"></a>
## ResolvedInlineTable

按固定Spark 4.0.1 `analysis/unresolved.scala:183–195`保留LeafNode、表达式行、输出Attribute及INLINE_TABLE_EVAL模式，尚不是物化后的LocalRelation；行和输出均参与统一表达式遍历、结构相等及不可变复制。[求值规则、原生边界和剩余分析合同](catalyst-rules.md#eval-inline-tables)拥有实现/验证范围，不在节点中实现类型统一或计算。[UnresolvedInlineTable与独立fixed-point规则](catalyst-rules.md#resolve-inline-tables)已有；默认Analyzer与single-pass分派尚未接通。


<a id="unresolved-inline-table"></a>
## UnresolvedInlineTable

按固定Spark `analysis/unresolved.scala:175–180`保留names/表达式行及UnresolvedLeafNode身份，expressions_resolved检查所有单元，仍无已解析output。表达式改写保留行形状与names。具体维度校验、原生类型统一、early evaluation及剩余批次接入见[规则owner](catalyst-rules.md#resolve-inline-tables)，不在描述节点中计算。


## EmptyRelation保留原计划

固定`logical/EmptyRelation.scala`对应[EmptyRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/empty_relation.hpp)：保留logical的Leaf描述；output动态委托，streaming/ordering构造快照，行数上界与统计均0。保留字段不加入普通children或表达式，不能被当成需要重新分析/执行的输入。物理冻结schema、canonical、本地空结果及AQE生命周期限制统一见[EmptyRelation合同](spark-plan.md#empty-relation)，不宣称完整AQE推导已接通。


## Range元信息节点

[Range LP与PP合同](spark-plan.md#range-port-map)采用固定basicLogicalOperators的六字段Leaf/MultiInstance结构和BigInt元信息；代码为[Range](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/range.hpp)。Numeric构造、newInstance、属性、复制与统计已有；直方图开启域已按 [LP-BOUND-83](planning-kernel.md#bound-range-histogram) 补源码、未运行；表达式构造/原生转换后继见 [LP-BOUND-84](planning-kernel.md#bound-range-expression)，节点 SQL 重建/simpleString 见 [LP-BOUND-85](planning-kernel.md#bound-range-rendering)；registry/PG 与序列生成的完整范围未完成，不以规划元信息等同行计算。


<a id="event-time-watermark"></a>
## EventTimeWatermark / UpdateEventTimeWatermarkColumn

[永久节点与元数据接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/event_time_watermark.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/event_time_watermark.cpp)按固定 Spark 4.0.1 `EventTimeWatermark.scala` 全文保留 nodeId/eventTime/delay/child、两个不同 intrinsic TreePattern、属性表达式及复制、输出 metadata。`EventTimeWatermark` 在构造时缓存 output；UpdateEventTimeWatermarkColumn 在有 delay 时更新，无 delay 时直接转发原 output。目标列按 semanticEquals 识别，保留 ExprId、native 类型、nullable、qualifier、类型注释和其它 metadata；清除其它列旧的 `spark.watermarkDelayMs`，普通未标记列继续共享。替换 eventTime/child 时重建输出，不将 metadata 或 eventTime 字段丢出结构比较。None 与 Some(0)、不同 UUID、不同 interval 原始分量保持源结构身份差异。

nodeId 以16字节 UUID 元数据表示，delay 采用 DuckDB `interval_t` 的 months/days/micros 字段，不另造 SQL 类型。`get_delay_ms` 只移植固定 IntervalUtils.getDuration 的**水印规划策略**：31天/月、按源顺序 checked multiply/add、微秒到毫秒向零截断；不同分量的相同持续时间不意味着逻辑节点相同。该策略不改 DuckDB SQL interval 的比较/转换，也不是逐行 interval 计算器；没有移植 IntervalUtils 整个函数族、状态水印执行器、数据读写或 spill。溢出明确抛异常，不饱和、不wrap或返回0。

批查询移除规则、固定源码和运行证据归[Analyzer原末批 owner](catalyst-rules.md#eliminate-event-time-watermark)。[ResolveUpdateEventTimeWatermarkColumn原机制](catalyst-rules.md#resolve-update-event-time-watermark-column)已有独立真实规则/节点消费者；完整默认分析、流式状态传播/PP/Task、WatermarkPropagator、PG/API producer及执行语义仍待其原模块；新节点不表示支持流查询。统计/约束与默认分析/优化组合没有由本批认证为全部闭合。


<a id="commands-if-exists"></a>
## NoopCommand / UncacheTable / DropFunction / UnresolvedFunctionName

[v2_commands.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)保留固定源三个具体命令：NoopCommand为LeafCommand，保存commandName/multipartIdentifier、空输出及DUMMY统计；DropFunction为UnaryCommand，保留child/ifExists；UncacheTable为AnalysisOnlyCommand，保留table/ifExists/isAnalyzed，分析前暴露table、分析后将同一table保留为innerChild。mark_as_analyzed不捕获额外Context。C++零普通孩子clone需要保留隐藏table字段；普通孩子变换不重新开放已分析命令。所有源标志与隐藏table仍参与结构身份，不能将is_analyzed与通用AnalysisHelper.analyzed混同。

[v2_resolution_plans.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_resolution_plans.hpp)中UnresolvedFunctionName为独立UnresolvedLeafNode：原五字段multipartIdentifier/commandName/requirePersistent/funcTypeMismatchHint/possibleQualifiedName和UNRESOLVED_FUNC；它是命令目标名字，不是UnresolvedFunction表达式或已绑定UDF。复制、JSON及结构相等保留全部字段，始终未解析，不提供计算或函数加载实现。

来源、原Post-Hoc批次、同owner校验消费者和验证统一见[规则owner](catalyst-rules.md#resolve-commands-with-if-exists)。这些节点没有直接缓存/目录副作用；PG入口、resolved函数目标及实际命令执行仍待对应模块。默认分析/QueryExecution不能因这些描述已存在而放行未实现路径。


<a id="parameterized-query"></a>
## ParameterizedQuery 与查询参数标记

固定Source `analysis/parameters.scala` 的Parameter/NamedParameter/PosParameter及ParameterizedQuery/NameParameterizedQuery/PosParameterizedQuery已迁入原Namespace。表达式Header为[parameter.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/parameter.hpp)，实现归expressions库；Parameter沿源sealed角色，仅允许两个final标记，resolved/foldable=false，data_type/nullable明确未绑定失败。name或int32 pos参与复制、JSON和身份；PosParameter.name为原offset前缀下划线，不混成PG参数序号。

[查询包装](../../modules/query/catalyst/include/lemo/catalyst/analysis/parameterized_query.hpp)沿既有UnresolvedUnaryNode，保留child、argNames/argValues或args；args是QueryPlan真实表达式字段，可由原表达式遍历改写，全部值/名字参与hash/结构相等。原nonempty断言保持；Name包装的长度一致性按源留Bind时检查，不以构造器提前改变等待/错误顺序。map入口先建立匹配的名字/值序列，绑定时最后重复名覆盖，规则不预先执行参数。

[SupervisingCommand](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/command.hpp)沿源LeafCommand，提供同步变换监督计划的原虚接口；隐藏计划的存储/复制/展示由具体命令负责，当前无真实Explain producer或执行器。框架规则通过此角色递归下移包装，不能直接把隐藏计划加入普通children。详细原绑定/停止边界、错误、待办及验证归[参数规则owner](catalyst-rules.md#query-parameters)，不以这些描述证明默认Analyzer/PG/Task已闭合。
