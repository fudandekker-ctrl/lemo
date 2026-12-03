# 固定 Spark 规划内核移植：模块、源码与测试对应清单

本页拥有固定上游的模块/源码/类/测试定位和适配核对入口；架构、永久接口及差异原则归[设计](../design/planning/spark-framework.md)，实施依赖/验收归[路线图](../development/roadmap.md#spark-framework-migration)，实际库依赖归[模块参考](modules.md)。本清单不是已实现能力表，也不复制运行验收记录。

## 固定基线与目录覆盖

- Apache Spark **4.0.1**，固定提交 **`29434ea766b0fc3c3bf6eaadb43a8f931133649e`**。GitHub 官方 `refs/tags/v4.0.1` 返回的 commit 已核对，未使用目录名或未确认版本的本地参考目录作为依据。
- [官方源码归档](https://codeload.github.com/apache/spark/tar.gz/29434ea766b0fc3c3bf6eaadb43a8f931133649e) SHA-256：`62d6cf79217d2b08990210848c5f7aab8d3df9925bd2169547c3b2b67dc8404a`。同时登记上游 LICENSE/NOTICE 摘要；移植实现时保留所需许可证及 NOTICE，不把索引生成当作已迁移代码。
- [逐文件索引](spark-porting-inventory.json)：**23 个模块分组，1592 个源码文件、1834 个测试/SQL 资源文件，共 3426 个文件**。在声明目录和后缀范围内，归档文件集合与固定提交的完整 Git tree 一致，每个文件 Git blob 均核对；核心入口文件、测试文件及项目候选位置均已确认存在。
- JSON 保存实际路径、逐文件摘要、声明的词法定位、import 导航、模块依赖、关键合同、测试入口和项目候选位置。声明索引是导航工具，**不是 Scala/Java AST、继承关系解析或依赖闭包证明**；不能据此宣称所有合同已读完。
- 覆盖范围：Catalyst main/test、SQL execution/internal 与其 SQL 测试/结果资源、SQL API 的 types/catalyst 支撑，以及 core RDD/scheduler/shuffle 和显式依赖/任务上下文入口。精确目录和额外文件候选由 JSON 的 coverage 唯一定义。其他目录不在本次索引，不等于已证明无依赖；每个模块实施前补核被引用的范围外依赖。
- 模块是按职责形成的核对单元，不等于新增 C++ 库。源码文件可以包含多个职责；初始归组不能代替逐类适配决策。Parser/Streaming/Python 等保留边界复核记录，不按目录直接删除混合依赖。

### 候选源码范围与工作量口径

目录索引定义需要检查的候选源码范围，不定义必须逐行改写的实现量。按固定源的具体职责，在对应设计/参考 owner 及原任务卡记录以下处置；同一文件可以拆分职责，不能用文件归组直接裁定整项范围：

| 处置 | 必须明确的边界 |
|---|---|
| 直接移植 | 保留的 Spark 机制、接口、状态转换和正确性约束 |
| 等价适配 | 由 DuckDB、PG 等承接的职责，等价依据、差异及真实消费者 |
| 已有设施复用 | 现有 RDD、Stage/Task、Shuffle、调度或恢复实现所承接的具体合同与缺口 |
| 范围外 | 已明确排除的职责及决定依据；不计作实现完成 |
| 待裁定 | 尚未核清的依赖或适配边界，以及需要补充的证据；不自动计作未实现 |

流处理排除与批处理跨语言必做沿用[算子范围合同](../design/planning/spark-framework.md#算子翻译范围流处理排除跨语言必须承接)。按路径或名称剔除 streaming 得到的“约35万行”只是候选源码量级：可能包含混合职责、待裁定依赖及已有设施承接部分，也不能证明所有流式职责已排净或跨语言依赖已穷尽。最终实现范围须按上述职责核定，不以该估数作为验收或完成率分母。

行数统计须同时注明固定版本、文件/职责集合、去重方式、注释和空行口径，以及测试、资源和生成文件的处理。上游参考源码量、当前 C++ 实现量、适配代码量和测试量分别说明；两种语言的行数比例不能换算功能完成率。职责范围和验收条件仍由原 owner 与任务卡维护，不在本页建立第二份进度表。

当前 [InlineCTE及逻辑Subquery/检查准备](catalyst-rules.md#inline-cte)、[原CTE最终降低/身份与物理复用交接](catalyst-rules.md#replace-cte-ref-with-repartition)、analysis 输出身份规则的机制、当前节点覆盖及未定义分支登记见 [DeduplicateRelations](catalyst-rules.md#deduplicate-relations)；不由目录覆盖推导规则全家族完成。

双路分析比较的 [NormalizePlan与共享ReplaceExpressions](catalyst-query-plan.md#normalize-plan)已按固定源核对当前节点域，未定义分支及非空LocalRelation原生比较能力由该owner维护；现已由[Hybrid](catalyst-rules.md#hybrid-analyzer)消费，默认Analyzer尚未装配。

分析器元数据共享的 [UnresolvedRelation/AnalyzerBridgeState](catalyst-logical-plan.md#unresolved-relation-bridge)保留源LP身份和结构键map；目录provider/bridge已在当前节点域接入，Hybrid生命周期及consumer已接，默认Analyzer真实发布点仍待完成。

单次解析的 [ResolutionValidator/ExpressionResolutionValidator/AttributeScopeStack/ExpressionIdAssigner](catalyst-rules.md#resolution-validator)已按源进入移植验证；真实Resolver已在当前节点域接入，metadata/Runner已在当前节点域组合，Hybrid已接当前节点域，默认Analyzer仍待完成，缺节点由对应owner登记。

Resolver的 [CteScope/CteRegistry、IdentifierMap与子节点解析helper](catalyst-rules.md#cte-scope-registry)已按固定源移植；真实Resolver.resolveWith及CTE引用已消费这些组件；Unicode域、View/表达式子查询与正式metadata入口由对应owner维护，不表示完整WITH SQL分析完成。

NameScope前置的 [LateralColumnAliasRegistry三类](catalyst-rules.md#lateral-alias-registry)保留源依赖层级/引用标记，已由真实ExpressionResolver/ProjectResolver消费，metadata/Runner已在当前节点域接线，Hybrid已接当前节点域，PG仍未完成。

名称作用域的 [NameScope/NameScopeStack/NameTarget及建议排序](catalyst-rules.md#name-scope)已保留原候选机制，NameScope已由真实Resolver消费，Star与metadata/session配置接线仍待完成。

表达式解析的 [TreeNodeResolver、context/project结果与子树单次解析helper](catalyst-rules.md#expression-resolution-support)已按固定源建立；ExpressionResolver/AliasResolver对象组合已在当前节点域接入，原生类型准备仍缺，不据此声明完整分析入口完成。

[Resolver/ExpressionResolver/AliasResolver/ProjectResolver真实组合](catalyst-rules.md#single-pass-resolver)已接通名称/身份/LCA长期调用链，保留源扩展歧义和结果保护；metadata入口已组合；Hybrid已接当前节点域；真实native关系lookup、原生类型准备与默认Analyzer仍未闭合，Runner阶段合同已接入。

[CatalogManager/LookupCatalog与Identifier/plugin接缝](catalyst-catalog.md)已按固定源建立目录身份、缓存、namespace和多部名称优先级；已接[RelationId/名称展开与metadata/bridge](catalyst-catalog.md#metadata-provider)；PG/session/native表查询和函数解析仍未接，不据此声明真实目录已可用。

[ResolverRunner](catalyst-rules.md#resolver-runner)已按固定源接通新context、独立validator、Once/CleanupAliases与extended checks；[Guard](catalyst-rules.md#resolver-guard)已接当前节点形状域，[Hybrid](catalyst-rules.md#hybrid-analyzer)已接当前节点域，默认Analyzer及真实PG/native能力仍是后续主干，不由Runner完成推导整体分析器完成。

[默认Optimizer编排](catalyst-rules.md#optimizer-framework)已落入原默认批次装配结构；当前可构造规则组及剩余缺口见该唯一规则owner，缺失完整组装配时拒绝，完整默认链仍不可运行。具体缺口、影响与完成条件统一维护在该规则owner。

[物理准备三规则](spark-plan.md#physical-preparation-rules)已按源Project/列序/logical-link、Hash替换及排序/分布门禁接入当前节点域；缺失节点族与完整默认preparations仍待闭合。

## 模块总览

下面的完成状态只表示**固定目录及对应入口清单已建立**。所有模块的 C++ 机制移植、合同逐项核对和执行验收仍须分别举证。声明数量和测试文件数量不作为迁移完成比例。

| 模块 ID | 模块 | 源码 / 测试资源文件数 | 主要先行合同 |
|---|---|---:|---|
| [trees](#trees) | 通用树 | 6 / 2 | 固定源码/范围 |
| [expressions-core](#expressions-core) | 表达式与身份 | 6 / 3 | trees |
| [query-plan](#query-plan) | QueryPlan | 1 / 1 | expressions-core |
| [rules](#rules) | 规则执行 | 5 / 1 | trees |
| [logical-nodes](#logical-nodes) | 逻辑节点 | 31 / 4 | query-plan |
| [expressions-semantics](#expressions-semantics) | DuckDB 语义适配面 | 193 / 98 | expressions-core |
| [analysis](#analysis) | 分析与检查 | 140 / 37 | logical-nodes, rules, expressions-semantics |
| [logical-optimizer](#logical-optimizer) | 逻辑优化 | 40 / 88 | analysis, rules |
| [statistics-cbo](#statistics-cbo) | 统计与 CBO | 13 / 11 | logical-nodes, expressions-semantics, logical-optimizer |
| [planner](#planner) | 物理候选规划 | 5 / 1 | logical-optimizer, physical-core, physical-operators |
| [physical-core](#physical-core) | 物理树与查询阶段 | 3 / 2 | query-plan |
| [physical-operators](#physical-operators) | 物理算子合同 | 134 / 141 | physical-core, expressions-semantics |
| [distribution](#distribution) | 分布与排序模型 | 3 / 1 | expressions-core, query-plan |
| [exchange](#exchange) | 必要准备与 Exchange | 5 / 2 | physical-core, distribution |
| [adaptive](#adaptive) | AQE | 26 / 2 | physical-core, statistics-cbo, exchange |
| [scan-write-adapters](#scan-write-adapters) | 扫描与写入接缝 | 250 / 254 | logical-nodes, physical-core |
| [query-context](#query-context) | 查询上下文与配置接缝 | 40 / 13 | rules, analysis |
| [runtime-rdd](#runtime-rdd) | RDD/依赖复用核对 | 60 / 24 | physical-core, exchange |
| [runtime-scheduler](#runtime-scheduler) | 调度/任务复用核对 | 88 / 42 | runtime-rdd |
| [runtime-shuffle](#runtime-shuffle) | Shuffle 复用核对 | 23 / 14 | runtime-rdd |
| [catalyst-support](#catalyst-support) | Catalyst 支撑依赖核对 | 301 / 101 | trees |
| [sql-integration](#sql-integration) | SQL 集成测试与结果资源 | 0 / 858 | analysis, planner, adaptive |
| [boundary-review](#boundary-review) | 范围边界逐项复核 | 219 / 134 | 固定源码/范围 |

先行合同描述逻辑依赖，不直接规定 C++ include/链接边界。Expression 的子查询引用与 LogicalPlan 等互相引用按上游职责保留，通过 C++ 前置声明/受控句柄表达，不能因此删减统一树模型。

## 模块对应与必要适配

以下来源链接均固定到同一提交。核心入口列表不代替 JSON 的完整文件目录；各文件声明的类/trait/object 及行号在 JSON 中定位。测试入口确认存在，不表示测试已经运行或已整体迁成 C++。

<a id="trees"></a>
### 通用树（trees）

**固定源码入口：** [origin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/catalyst/trees/origin.scala)、[TreeNode.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)、[TreePatterns.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreePatterns.scala)。

**关键类/合同：** TreeNode/Origin/tag、children、复制、上下行改写、结构相等、pattern/pruning。

**对应测试入口：** [TreeNodeSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala)。

**当前结构与必要适配：** 正式基础模块位于 [catalyst/trees/tree_node.hpp](../../modules/query/catalyst/include/lemo/catalyst/trees/tree_node.hpp)，实际机制、来源和验证边界见 [Catalyst 通用树](catalyst-trees.md)。C++ 显式复制代替 Product/反射；永久 LP/PP 已在[显式 Spark 读入口](../../modules/query/integration/src/native_read_planning.cpp)的限定查询域接入，默认入口及完整覆盖边界见[规划框架](../design/planning/spark-framework.md)。早期小型 LP 原型已退役，接入不表示全部树合同或查询组合已验收。

<a id="expressions-core"></a>
### 表达式与身份（expressions-core）

**固定源码入口：** [AttributeMap.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/AttributeMap.scala)、[AttributeSet.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/AttributeSet.scala)、[Expression.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala)、[ExpressionSet.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ExpressionSet.scala)、[namedExpressions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/namedExpressions.scala)、[subquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala)。

**关键类/合同：** Expression/NamedExpression/ExprId、Attribute/Alias、引用、canonicalized/semanticEquals、非确定性。

**对应测试入口：** [AttributeSetSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/AttributeSetSuite.scala)、[ExpressionSetSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/ExpressionSetSuite.scala)。

**当前结构与必要适配：** [正式表达式基础](catalyst-expressions.md)已移植 Expression/NamedExpression/ExprId、Attribute/Alias/OuterReference 及引用容器的首批合同；类型直接采用 DuckDB。永久表达式已随[显式 Spark 读入口](../../modules/query/integration/src/native_read_planning.cpp)的限定 LP/PP 查询域接入，完整 trait、子查询与语义桥接仍按原 owner 补齐；不据此声明全部表达式或生产组合已支持。[common/expression.hpp](../../modules/foundation/common/include/lemo/common/expression.hpp) 是入口描述，不是永久 Catalyst 表达式树，不能以原生槽替代全局身份。

<a id="query-plan"></a>
### QueryPlan（query-plan）

**固定源码入口：** [QueryPlan.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala)。

**关键类/合同：** output/inputSet/references/missingInput、表达式与子查询改写、逻辑等价。

**对应测试入口：** [QueryPlanSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/plans/QueryPlanSuite.scala)。

**当前结构与必要适配：** [正式 QueryPlan 基础](catalyst-query-plan.md)已移植输出/引用、表达式与子查询遍历、输出映射和规范化主体机制；永久 LP/PP 已在[显式 Spark 读入口](../../modules/query/integration/src/native_read_planning.cpp)的限定查询域接入，完整组合和验证边界归原 owner。旧 [physical_nodes.hpp](../../modules/query/plan/include/lemo/plan/physical_nodes.hpp) 仍需核对，端口/Dataset 身份归 lowering 映射，不作为 QueryPlan 的替代。

<a id="rules"></a>
### 规则执行（rules）

优化器按固定源码文件顺序迁移。唯一队列、四项覆盖状态和当前游标维护在[迁移看板](../development/spark-tracker/index.html#optimizer-source-migration)及其[数据](../development/spark-tracker/spark-work-tracker.json)的 `optimizer_source_migration`；源码覆盖、DuckDB 适配、默认启用、运行验证分开登记。待对账不表示尚未实现；必要适配/启用/验证缺口不自动改变下一源码单元。JSON/CSV 排除，Rand 保留资格门禁；本工作流不编译、不运行测试。

**固定源码入口：** [Rule.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/Rule.scala)、[RuleExecutor.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala)、[RuleIdCollection.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleIdCollection.scala)。

**关键类/合同：** Rule/Batch/Once/FixedPoint、终止与上限、输入/结果完整性、幂等和观测。

**对应测试入口：** [RuleExecutorSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/RuleExecutorSuite.scala)。

**当前结构与必要适配：** [正式 RuleExecutor](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_executor.hpp)已移植通用执行、校验与观测机制，实际合同及测试范围见[规则模块](catalyst-rules.md)。[PullOutNondeterministic](catalyst-rules.md#pull-out-nondeterministic) 也已独立移植并由测试执行器消费。生产入口尚未接入，Analyzer/Optimizer 批次仍待迁移。旧 [native_optimizer.hpp](../../modules/query/plan/include/lemo/plan/native_optimizer.hpp)、[native_planning/optimizer.cpp](../../modules/query/native_fragment/src/optimizer.cpp) 继续在兼容链服务，不能算作本执行器的长期实现。

<a id="logical-nodes"></a>
### 逻辑节点（logical-nodes）

**固定源码入口：** [LogicalPlan.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/LogicalPlan.scala)、[basicLogicalOperators.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala)、[cteOperators.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/cteOperators.scala)。

**关键类/合同：** LogicalPlan、叶/单子/双子、Project/Filter/Join/Aggregate、集合/窗口/CTE/子查询/写入描述。 JoinType 家族及其测试入口见 [Join 类型对照](catalyst-logical-plan.md#join-type-descriptors)。

**对应测试入口：** [AnalysisSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/analysis/AnalysisSuite.scala)、[LogicalPlanSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/plans/LogicalPlanSuite.scala)。

**当前结构与必要适配：** [LogicalPlan 组成与分析改写](catalyst-logical-plan.md)维护当前进度：固定非 streaming LP 的逐项源码合同与静态审查已收尾，当前范围/原生适配/未运行增量统一见该 owner 页首及[具名清单](spark-lp-inventory.json)；以下模块接线与运行限制仍分别成立。正式 LogicalPlan 主类、叶/单子/双子形状、元信息列辅助、OneRowRelation/Project/Filter/Join 与 GlobalLimit/LocalLimit/Offset/Tail/Sort/Aggregate/Intersect/Except/SubqueryAlias/Distinct 与 Hint 节点、AliasAware/OrderPreserving、AnalysisHelper、统计/唯一键/约束组成及 Join 描述已进入独立移植验证。完整访客接口已定义；统计与唯一键的当前分支分别见 [Join](catalyst-logical-plan.md#join-statistics)、[单输入/行数边界](catalyst-logical-plan.md#unary-statistics)、[Sample](catalyst-logical-plan.md#sample-statistics)及[唯一键 owner](catalyst-logical-plan.md#distinct-key-foundation)，未迁估算器和默认生产接线仍待闭合；[ScalarSubquery、Command 家族与 ExprId/schema/no-dangling 完整性辅助](catalyst-logical-plan.md#scalar-integrity)已接入，[CollectMetrics/Lateral 描述及基础覆盖点](catalyst-logical-plan.md#observation-lateral)已接入，[PlanHelper/聚合合法性/full-lightweight 校验链](catalyst-logical-plan.md#optimized-integrity)也已接入，完整 Analyzer/CheckAnalysis、Optimizer 批次和生产接线仍待完成，不以接口声明或未支持分支代替机制完成。[native_query.hpp](../../modules/query/plan/include/lemo/plan/native_query.hpp) 由入口适配到永久 Catalyst LP；最终 Aggregate 遵循上游字段合同。 [LocalRelation 原生列数据前置](planning-kernel.md#native-local-relation-data) 已独立接入 DuckDB ColumnDataCollection 及精确有序批次比较；正式 [LocalRelation/MultiInstanceRelation 与原生行宽统计](catalyst-logical-plan.md#local-relation) 已接入永久 LP，包含表达式输出复制/规范化、新实例与源测试行数配置；[空关系传播基类与当前正式节点分支](catalyst-rules.md#propagate-empty) 已接入，[Sample/Expand 描述、边界及部分访客](catalyst-logical-plan.md#sample-expand)已接入，[Window 关系描述与访客](catalyst-logical-plan.md#window-node)及[表达式/规格/frame 与原生校验](catalyst-expressions.md#window-expressions)已接入，[Generate 关系描述与 default 访客](catalyst-logical-plan.md#generate-node)也已接入；其 [Explode/PosExplode/Inline/Stack 描述与完整 schema](catalyst-expressions.md#collection-generators)、Generate(Explode) 空传播条件已接入；QueryStage 分支及完整批次/执行仍未接通。

<a id="expressions-semantics"></a>
### DuckDB 语义适配面（expressions-semantics）

**固定源码入口：** [Cast.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala)、[interfaces.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/interfaces.scala)、[arithmetic.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala)、[predicates.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/predicates.scala)。

**关键类/合同：** 类型、函数/CAST、NULL/错误/稳定性、聚合/窗口定义、排序比较。

**对应测试入口：** [ArithmeticExpressionSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/ArithmeticExpressionSuite.scala)、[CastSuiteBase.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/CastSuiteBase.scala)、[CastWithAnsiOffSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/CastWithAnsiOffSuite.scala)、[CastWithAnsiOnSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/CastWithAnsiOnSuite.scala)、[TryCastSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/expressions/TryCastSuite.scala)。

**当前结构与必要适配：** 独立绑定服务已归 [include/lemo/duckdb/semantic.hpp](../../modules/engine/duckdb/include/lemo/duckdb/semantic.hpp) / [实现](../../modules/engine/duckdb/src/semantic.cpp)，永久表达式局部编译已消费该服务；[原生 callable 定义](catalyst-expressions.md#native-callable)另承接不可变函数身份与引擎表达式快照，尚未接入完整 Task 或生产 LP。现有兼容/适配候选仍包括 [modules/query/native_planning/src/query/query.cpp](../../modules/query/native_planning/src/query/query.cpp)、[modules/engine/duckdb/src/types.cpp](../../modules/engine/duckdb/src/types.cpp)。不搬 Spark 计算内核和类型规则；保留框架所需节点/属性，由 DuckDB 定型与执行。 [CreateArray/CreateMap/Size](catalyst-expressions.md#collection-constructors-and-size) 已接入正式描述、嵌套注解和原生向量执行，保留配置/复制合同；Map 异常与键域由 DuckDB 拥有，不把源 NoThrow 当作原生证明，完整优化器消费仍待完成。 [UpdateFields/WithField/DropField](catalyst-expressions.md#updatefields-and-field-operations) 已接入源字段序列/惰性描述、原生结构绑定及独立局部执行；字符串 parser 留在前端，优化规则/Analyzer 消费仍待完成。候选存在不表示已经符合上游合同。

<a id="analysis"></a>
### 分析与检查（analysis）

AnalysisContext的查询状态/scope与RuleExecutor动态入口已按[独立合同](catalyst-rules.md#analysis-context)接入；[Analyzer执行基类与CheckAnalysis生命周期](catalyst-rules.md#analyzer-check-lifecycle)已接入，具体检查仍抽象，[17批默认组装结构](catalyst-rules.md#analyzer-default-batches)已有，缺失批次组装即拒绝；Hybrid/Guard/Runner机制已组合当前节点域，默认Analyzer及完整CheckAnalysis仍未完成。TimeTravelSpec仅有冻结值描述，bridge已有真实map与Hybrid生命周期/metadata消费，具体能力与验证边界归该owner。

**固定源码入口：** [Analyzer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala)、[CheckAnalysis.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/CheckAnalysis.scala)、[unresolved.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/unresolved.scala)、[AnalysisHelper.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/AnalysisHelper.scala)。

**关键类/合同：** Analyzer/CheckAnalysis、解析/校验批次、作用域与输出完整性。

**对应测试入口：** [AnalysisErrorSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/analysis/AnalysisErrorSuite.scala)、[AnalysisSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/analysis/AnalysisSuite.scala)、[ResolveSubquerySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/analysis/ResolveSubquerySuite.scala)。

**当前结构与必要适配：** 候选位置为 [modules/frontend/postgres/src/pg/plan_adapter.c](../../modules/frontend/postgres/src/pg/plan_adapter.c)、[modules/frontend/postgres/src/pg_adapter.cpp](../../modules/frontend/postgres/src/pg_adapter.cpp)、[modules/query/native_planning/src/query/analysis.cpp](../../modules/query/native_planning/src/query/analysis.cpp)。PG 权限/已解析关系保留；后端类型/函数绑定适配 DuckDB。候选存在不表示已经符合上游合同。


[CleanupAliases](catalyst-rules.md#cleanup-aliases)已逐分支移植并由独立测试消费；依赖的[对象类型与 AppendColumns](catalyst-logical-plan.md#object-plans)采用真实节点和原生 callable 描述。[AliasResolution 与显示名前置](catalyst-expressions.md#alias-resolution)已按固定对象和节点核对并移植；RuntimeReplaceable/InheritAnalysisRules 基类与对应 pretty SQL 分支已接入；pretty SQL 仍缺 Python 表达式族，[Pivot](catalyst-logical-plan.md#pivot-node)与 [ResolveAliases 独立规则/CollationRulesRunner 次序](catalyst-rules.md#resolve-aliases)已接入；[TypeCoercionRule/Combined/CollationTypeCasts 传播与组合机制](catalyst-rules.md#type-coercion-rule)已接入；[WidenSetOperationTypes 及原生位置集合定型](catalyst-rules.md#widen-set-operation-types)已独立接入；[ResolveUnion 完整递归对齐](catalyst-rules.md#resolve-union)已接入独立验证，其 [Lambda 基础节点/词法引用](catalyst-expressions.md#lambda-primitives)已接入；[HigherOrderFunction/ArrayTransform 规划机制](catalyst-expressions.md#higher-order-functions)已接入；[ResolveLambdaVariables](catalyst-rules.md#resolve-lambda-variables)已接入；[ArrayTransform 局部原生闭包编译/恢复](catalyst-expressions.md#array-transform-native)已有独立组合验证；完整 Task lowering 仍待闭合。native collation 提供者尚未闭合。Analyzer 批次、对象执行及生产消费者仍待接通。

<a id="logical-optimizer"></a>
### 逻辑优化（logical-optimizer）

**固定源码入口：** [DecorrelateInnerQuery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala)、[Optimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)、[finishAnalysis.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/finishAnalysis.scala)、[joins.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)、[subquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala)。

**关键类/合同：** Optimizer 批次/不可排除规则、谓词/投影/聚合/子查询/集合等改写。

**对应测试入口：** [ColumnPruningSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/ColumnPruningSuite.scala)、[DecorrelateInnerQuerySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala)、[FilterPushdownSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/FilterPushdownSuite.scala)。

**当前结构与必要适配：** 候选位置为 [modules/query/native_fragment/src/optimizer.cpp](../../modules/query/native_fragment/src/optimizer.cpp)、[src/optimizer](../../modules/query/optimizer/src)。规则逐项保留前置条件；计算语义条件向 DuckDB 取事实。候选存在不表示已经符合上游合同。 [CheckCartesianProducts](catalyst-rules.md#cartesian-products) 已按源 object、配置与测试迁入独立规则；[PropagateEmptyRelation 基类与已存在正式节点分支](catalyst-rules.md#propagate-empty) 已移植，[两类 Join Reorder](catalyst-rules.md#cost-based-join-reorder)已有独立规则，[PushPredicateThroughJoin](catalyst-rules.md#push-predicate-through-join)已迁入，并验证 ReorderJoin→谓词侧推→统计/CBO 交接；[NonJoin 与 PushDownPredicates 组合](catalyst-rules.md#push-predicate-through-non-join)已按批处理分支接入，前置 [ScriptTransformation](catalyst-logical-plan.md#script-transformation) 保留完整规划字段；[InSubquery](catalyst-logical-plan.md#in-subquery) 及真实原生复合值/排序类型绑定已补齐，子查询 lowering 仍待完成；NullPropagation 的 [Count 身份](catalyst-expressions.md#native-aggregate-functions)与 [AssertNotNull/NonSQL 描述](catalyst-expressions.md#assert-not-null)已补齐，[规则本体](catalyst-rules.md#null-propagation)及源 IN 四规则组合已补齐，[NullDownPropagation](catalyst-rules.md#null-down-propagation) 及源六规则组合已接入，[FoldablePropagation](catalyst-rules.md#foldable-propagation) 已补齐当前 native 批处理传播与原 Union 两规则组合，[SimplifyCasts](catalyst-rules.md#simplify-casts) 已迁入原机制及 DuckDB 数值资格/绑定保护，[Upper/Lower 与大小写简化](catalyst-rules.md#simplify-case-conversion) 已按源机制和 native Unicode 资格接入，[Concat/CombineConcats](catalyst-rules.md#combine-concats) 已按源栈展平机制和 native 类型/转换资格接入独立验证，[UpdateFields 两规则](catalyst-rules.md#optimize-update-fields) 已按源批次和 native 求值/名字合同接入独立验证；[PushFoldableIntoBranches 前置清单](catalyst-rules.md#push-foldable-into-branches) 已核读源规则/专属 suite，尚未实施，先闭合缺失表达式族与原生求值资格；[三个 unary 算术节点](catalyst-expressions.md#unary-arithmetic) 已按原模块接入独立原生验证，[BinaryArithmetic/Add/Subtract/Multiply](catalyst-expressions.md#binary-arithmetic) 及受证明的 native pair canonical identity 已接入独立验证；[UnaryMath/UnaryLog 及29具体节点](catalyst-expressions.md#unary-math) 的永久结构、native执行与IEEE绑定身份已接入；精确Expm1/Log1p 已由固定DuckDB core_functions补丁接入，验证边界见表达式owner；[BinaryMath/LeafMath 的6具体节点](catalyst-expressions.md#binary-leaf-math)及 native Hypot 扩展已接入独立验证路径；[Factorial](catalyst-expressions.md#factorial) 的独立永久节点与原生绑定已接入；[Bin/Hex及字符串结果trait](catalyst-expressions.md#bin-hex) 也已按源身份接入；[RoundBase/Round/BRound](catalyst-expressions.md#round-base) 及Decimal舍入状态恢复扩展已接入验证路径；[StringPredicate家族](catalyst-expressions.md#string-predicates) 已按源二元结构与native collation准备接入；interval sign/abs、Legacy/TRY、任意结合律及其余算术数学家族仍待完成，assertion 计算仍未接入；[CTE 永久节点/WithCTE 访客](catalyst-logical-plan.md#cte-operators)已接入，CTE分析组件及Optimizer引用统计已有，完整默认编排与执行仍未接通；[两个 NestedColumnAliasing helper](catalyst-rules.md#nested-column-aliasing)已迁入，[ColumnPruning](catalyst-rules.md#column-pruning) 已接入当前 native 批处理 LP 域，前置 [MergeRows/序号描述](catalyst-logical-plan.md#merge-rows) 已补齐，相关运行后端与 Python/流式执行域未接通；[RemoveNoopOperators/SchemaUtils 输出名恢复](catalyst-rules.md#remove-noop-operators) 已接入列裁剪的源四规则组合验证；[CombineUnions](catalyst-rules.md#combine-unions) 已接入批处理栈展平及类型转换投影组合，[PruneFilters](catalyst-rules.md#prune-filters) 已迁入，并接入 SetOperationSuite 原四规则与别名清理的具名测试批次；[InferFiltersFromConstraints](catalyst-rules.md#infer-filters-from-constraints) 已接入源差集/Join 方向及原生语义交接，[SimplifyBinaryComparison](catalyst-rules.md#simplify-binary-comparison) 已迁入并由其具名测试批次消费，[BooleanSimplification](catalyst-rules.md#boolean-simplification) 与 PredicateHelper 平衡构造已迁入，并补齐该源七规则具名测试批次；[Optimizer控制框架及CTE引用统计](catalyst-rules.md#optimizer-framework)已有，[OptimizeSubqueries当前节点域](catalyst-rules.md#optimize-subqueries)已有；[FinishAnalysis的EXISTS/分组提取前置规则](catalyst-rules.md#finish-analysis-dependencies)、[Pipe边界与移除](catalyst-logical-plan.md#pipe-operator)、[resolved内联表原生求值](catalyst-rules.md#eval-inline-tables)、[前置分析规则](catalyst-rules.md#resolve-inline-tables)、[查询时钟规则](catalyst-rules.md#compute-current-time)、[目录/用户上下文替换](catalyst-rules.md#replace-current-like)及[特殊日期原生适配](catalyst-rules.md#special-datetime-values)已有；[FinishAnalysis组合](catalyst-rules.md#finish-analysis-pipeline)已接入，完整默认编排及其余前置规则仍未接入。 [SimplifyConditionals](catalyst-rules.md#simplifyconditionals) 已按固定 object 全文及 SimplifyConditionalSuite 逐分支移植，保留先匹配、非确定性尾部及原生比较绑定边界；[ConstantFolding](catalyst-rules.md#constantfolding)已保留源递归/失败 tag/空标量子查询机制，并以原生求值和安全事实适配；[SimplifyExtractValueOps](catalyst-rules.md#simplifyextractvalueops)已接入源匹配/遍历与原生 eager 错误、Map 键校验和等式兼容门禁；[CollapseProject](catalyst-rules.md#collapseproject)已接入源引用/成本/重命名机制及内部真实简化批次；[OperationHelper/PhysicalOperation/ScanOperation](catalyst-query-planner.md#operationhelperphysicaloperation-与-scanoperation)已接入源收集/屏障和非确定性 Filter 分割，完整优化批次及扫描策略/数据源消费仍待接通。

<a id="statistics-cbo"></a>
### 统计与 CBO（statistics-cbo）

**固定源码入口：** [CostBasedJoinReorder.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala)、[Statistics.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/Statistics.scala)、[JoinEstimation.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/JoinEstimation.scala)、[LogicalPlanStats.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/LogicalPlanStats.scala)。

**关键类/合同：** Statistics/ColumnStat/LogicalPlanStats、估算与失效、JoinReorderDP/搜索。

**对应测试入口：** [JoinReorderSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/joinReorder/JoinReorderSuite.scala)、[BasicStatsEstimationSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/statsEstimation/BasicStatsEstimationSuite.scala)、[JoinEstimationSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/statsEstimation/JoinEstimationSuite.scala)。

**当前结构与必要适配：** [永久统计值对象与三项辅助函数](catalyst-logical-plan.md#statistics-foundation)已移植；统计缓存、正式 LogicalPlan 的 default/size-only/basic 访客，以及 [Filter](catalyst-logical-plan.md#filter-estimation)、[Join](catalyst-logical-plan.md#join-estimation)、[Project/Aggregate](catalyst-logical-plan.md#project-aggregate-estimation) 等估算已接入独立验证；[StarSchemaDetection](catalyst-rules.md#star-schema-detection)已移植并直接验证，[ReorderJoin](catalyst-rules.md#reorder-join)及其原表达式门禁也已接入独立验证，[CostBasedJoinReorder/JoinReorderDP/DPFilters](catalyst-rules.md#cost-based-join-reorder)已迁入并独立验证；其余统计分支、完整默认 Optimizer/前置批次和生产安装仍未闭合。旧链候选位置为 [include/lemo/common/statistics.hpp](../../modules/foundation/common/include/lemo/common/statistics.hpp)、[modules/query/optimizer/src/join_order.cpp](../../modules/query/optimizer/src/join_order.cpp)、[docs/reference/optimizer-statistics.md](optimizer-statistics.md)。固定事实、模型估计、运行统计分开；类型宽度适配，不以文件字节代替内存。候选存在不表示已经符合上游合同。

<a id="planner"></a>
### 物理候选规划（planner）

**固定源码入口：** [QueryPlanner.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/planning/QueryPlanner.scala)、[patterns.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/planning/patterns.scala)、[SparkPlanner.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlanner.scala)、[SparkStrategies.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)。

**关键类/合同：** QueryPlanner/GenericStrategy、planLater、SparkPlanner/Strategies、候选与逻辑链接。

**对应测试入口：** [JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)、[PlannerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala)。

**当前结构与必要适配：** [GenericStrategy/QueryPlanner](catalyst-query-planner.md) 已按固定 QueryPlanner.scala 接入永久模板和单次消费 Iterator；保留候选顺序、占位指针身份、原 fold/child cursor、prune hook 与非空检查。[确定性前缀/左深 Join 模式](catalyst-query-planner.md#planning-patterns) 已按 patterns.scala 及 JoinOptimizationSuite 提取场景迁入；[ExtractEquiJoinKeys](catalyst-query-planner.md#extractequijoinkeys等值键与剩余谓词)已按源两次遍历提取普通/NULL-safe 键及剩余条件，默认 Literal 由显式原生工厂适配，局部原生键语义另有类型域验证；[JoinSelectionHelper/BuildSide](catalyst-query-planner.md#joinselectionhelper-与构建侧选择)已按源 Hint/JoinType/统计与构建侧机制接入，单列 NULL-aware anti 模式已供其消费；[JoinSelection 完整选型分支](spark-plan.md#join-selection)已消费这些永久接口，生产默认值/哈希及排序资格提供者、其余模式与重排消费者仍未接入。[实际 SparkPlan/PlanLater、SparkStrategy 与 SparkPlanner 公共钩子/逻辑链接](spark-plan.md#sparkstrategyplanlater-与-sparkplanner-公共路径)已接入；SparkPlanner 会话/默认策略编排、pruneFilterProject 与具体策略和生产消费者仍待迁入，测试策略不是生产替代。现有 [query_planning.cpp](../../modules/query/integration/src/query_planning.cpp)、[native_planning/physical.cpp](../../modules/query/native_planning/src/query/physical.cpp)、[optimizer/physical.hpp](../../modules/query/optimizer/include/lemo/optimizer/physical.hpp) 仍是待核对的旧链候选；不把通用机制通过当作整个规划器完成。

<a id="physical-core"></a>
### 物理树与查询阶段（physical-core）

**固定源码入口：** [QueryExecution.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala)、[SparkPlan.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala)。

**关键类/合同：** SparkPlan/QueryExecution、分析/优化/选 PP/准备/执行阶段与逻辑链接。

**对应测试入口：** [PlannerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala)、[QueryExecutionSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/QueryExecutionSuite.scala)。

**当前结构与必要适配：** [LazyTry 执行缓存前置](catalyst-trees.md#lazy-try) 已从同提交 core/util/LazyTry.scala 及 LazyTrySuite.scala 独立移植并验证；失败缓存与普通 lazy 的失败重试分开，JVM 调用栈机制不在 C++17 中伪造，尚无生产消费者。[SparkPlan 物理树与准备/执行缓存生命周期](spark-plan.md)已接入独立验证；[QueryExecution阶段链](spark-plan.md#query-execution)已有原LP/PP克隆、独立LazyTry、首候选与准备/ready交接；[SQLExecutionRDD配置包装/QueryExecution.to_rdd交接](spark-plan.md#sql-execution-rdd)已有；完整默认preparations、命令结果与真实会话/Task组合仍未闭合，具体RDD/backend和生产物理树仍待接入。候选位置为 [include/lemo/plan/physical_plan.hpp](../../modules/query/plan/include/lemo/plan/physical_plan.hpp)、[include/lemo/plan/physical_nodes.hpp](../../modules/query/plan/include/lemo/plan/physical_nodes.hpp)、[modules/query/integration/src/query_planning.cpp](../../modules/query/integration/src/query_planning.cpp)。引入同体系物理树；现有端口图降为运行编译表示，唯一规划权威。候选存在不表示已经符合上游合同。

已核对当前 physical_plan.hpp、rdd.hpp 与固定 SparkPlan.scala 的结构接缝：现有 PreparedPhysicalPlan 是整图准备证明，PhysicalRDDGraph/PartitionedPhysicalPlan 从整图派生固定分区、依赖和读域；它们不是 Spark 每节点 doExecute 返回的 RDD 计算对象。源码 SparkPlan 的 executeQuery → prepare（先子节点、再受锁保护的 prepareSubqueries/doPrepare）→ waitForSubqueries → 三个独立 LazyTry 缓存已接入新物理树；[RDD 元数据主类与检查点状态](rdd-core.md)已接入，数据执行未接通。不能把整图 lowering 作为每个普通算子的执行调用，否则可能重复整图编译或制造本地边界；也不引入 UnsafeRow/字节行结果执行器来填补接口。上述仅是现有结构对应和剩余接缝，永久执行返回类型与原生整 Task 交接未据此宣布闭合。

<a id="physical-operators"></a>
### 物理算子合同（physical-operators）

**固定源码入口：** [BaseJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BaseJoinExec.scala)、[AggUtils.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)、[BaseAggregateExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala)、[basicPhysicalOperators.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala)、[HashJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala)、[ShuffledJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala)、[WindowExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala)。

**关键类/合同：** Project/Filter、Join、Partial/Final Aggregate、Sort/Limit/Window/Union 等节点和输入域。

**对应测试入口：** [DataFrameAggregateSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DataFrameAggregateSuite.scala)、[JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)、[SQLWindowFunctionSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/SQLWindowFunctionSuite.scala)。

**当前结构与必要适配：** [PartitioningPreserving/OrderPreservingUnaryExecNode](spark-plan.md#物理单输入节点的别名与属性传播)已按固定 execution/AliasAwareOutputExpression.scala 传播分区/排序属性，复用永久别名投影、canonical 去重与惰性上下限；ProjectedOrderingAndPartitioningSuite 全文已核读；Project/Filter 已由[原生连续树](spark-plan.md#projectexec--filterexec--sortexec-与原生连续树)及[封闭 Task 区域](spark-plan.md#native-task-region)编译消费，限定真实查询交接、支持表达式及剩余边界归[算子登记](spark-plan.md#operator-migration-register)。[BaseJoinExec/ShuffledJoin 规划合同](spark-plan.md#basejoinexec-与-shuffledjoin-规划合同)已接入永久物理树，保持普通双侧 Clustered、skew Unspecified、JoinType 对应输出与两侧分区保留；没有按类型不一致制造 AllTuples。[HashJoin 公共规划合同](spark-plan.md#hashjoin-公共规划合同)已接入 BuildSide、三组惰性映射、原生键类型校验及流式侧属性；固定两 trait/JoinCodegenSupport 全文、HashJoin 规划段及 JoinSuite 的保留两侧分区/ordering 主题已核读，[普通 Join 原生 Task 编译](spark-plan.md#native-shuffled-join)及限定 RDD/Stage/Worker 交接已有实现；各 JoinType、build side、键/类型、分布/排序及失败边界分别按[算子 owner](spark-plan.md#operator-migration-register)说明，不外推为全部 Join、广播物化或恢复机制已闭合。其余候选位置为 [modules/query/native_planning/src/query/physical.cpp](../../modules/query/native_planning/src/query/physical.cpp)、[include/lemo/plan/physical_node_list.inc](../../modules/query/plan/include/lemo/plan/physical_node_list.inc)、[modules/query/native_planning/src/query/physical_aggregate.cpp](../../modules/query/native_planning/src/query/physical_aggregate.cpp)。移植描述/要求和策略；完整本地计算区域统一降低到 DuckDB，不搬逐行执行器。候选存在不表示已经符合上游合同。

<a id="distribution"></a>
### 分布与排序模型（distribution）

**固定源码入口：** [SortOrder.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/SortOrder.scala)、[partitioning.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)。

**关键类/合同：** Distribution/Partitioning/ShuffleSpec、satisfies/createPartitioning、SortOrder、键兼容。

**排序描述状态：** [SortOrder 的方向/NULL、等价键与前缀满足](catalyst-expressions.md#排序描述与满足关系)及原生键准备已进入验证；完整类型能力检查与物理 Sort 未实现，不能作为 Distribution/Partitioning 已迁移的证据。

**对应测试入口：** [PartitioningSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/PartitioningSuite.scala)、[PlannerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala)。

**当前结构与必要适配：** 已核查 [physical_types.hpp](../../modules/query/plan/include/lemo/plan/physical_types.hpp) 的 DistributionRequirement/PartitioningGuarantee/OutputProperties 及 [physical_properties.cpp](../../modules/query/plan/src/physical_properties.cpp) 的 distribution_satisfies/ordering_satisfies。它们是现有端口/布局属性，仍服务旧生产链，不能换名后登记为上游移植。独立的[永久物理属性类](catalyst-physical-properties.md)已落在 `catalyst/plans/physical/`，归既有 lemo_catalyst_plans；首批 Distribution/Partitioning 与批处理 Single/Hash/Range/Coalesced/Collection ShuffleSpec 已进入合同验证。原生 hash/广播变换、KeyGrouped、EnsureRequirements 和生产消费者仍未接通。

固定来源还包括 [broadcastMode.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/broadcastMode.scala)、[DistributionSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/DistributionSuite.scala) 和 [ShuffleSpecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/ShuffleSpecSuite.scala)。当前已读下表列出的实现合同和相应测试片段；目录清单、源码阅读及设计对应均不代表 C++ 实现或运行验证。

| 固定类/接口 | 必须保留的合同 | 当前结构及必要适配 | 实施依赖/测试 |
|---|---|---|---|
| Distribution；UnspecifiedDistribution、AllTuples | requiredNumPartitions 与 createPartitioning 分开；Unspecified 不提供默认分区；AllTuples 仅能创建 SinglePartition | 当前 Any/Single 枚举仅是候选映射，不能承担完整多态合同 | 首批永久接口；DistributionSuite 的 Unspecified/AllTuples/Unknown(-1) 场景 |
| ClusteredDistribution | 非空 clustering；requireAllClusterKeys；可选 requiredNumPartitions；全键匹配含顺序 | 当前 PhysicalKey/HashContract 与 global ExprId 表达式不同；端口槽映射放到 lowering | DistributionSuite 的 Hash/Range、子集键及必需分区数；SQLConf distribution 默认 false |
| OrderedDistribution | 非空 SortOrder 序列；创建 RangePartitioning；keys 匹配 SortOrder.child | 采用已移植 SortOrder；分区间有序要求与分区内 outputOrdering 分开 | DistributionSuite 的 Range 两向前缀，不能复用普通排序满足函数代替 |
| BroadcastDistribution；BroadcastMode/IdentityBroadcastMode | requiredNumPartitions=1；mode 随类型保留；模式规范化与运行 transform 分开 | 当前 Replicated 标签没有表达完整 mode；原 Array/Iterator[InternalRow] 的值转换由完整 DuckDB Task/backend 适配，不建 C++ 行数组或自有广播 Hash 表 | 先完成 mode 身份与原生批次边界对应；Single 不满足 Broadcast 的反例 |
| Partitioning；Unknown/RoundRobin/Single | satisfies 先验 requiredNumPartitions 再调用 satisfies0；Unknown 的 -1 不改成单分区；Single 满足除广播外的要求但仍受分区数约束 | 不把任务数、Worker 数或任意未知分区折成 Single | DistributionSuite 基础及必需分区数；SinglePartitionShuffleSpec |
| HashPartitioningLike；HashPartitioning | Expression + Partitioning + Unevaluable；children 为 keys；INTEGER/nonnullable；全键/子集满足；创建 HashShuffleSpec | 规划表达式继续用永久 ExprId/semanticEquals；partitionIdExpression 的 CollationAwareMurmur3Hash/Pmod 是原计算语义适配点，不能照搬为 C++ 值计算，也不能假装 Spark 与 DuckDB hash 相同 | 源方法及 native binding/hash 证据须一起核对；先有描述/满足，再接原生路由计算 |
| CoalescedBoundary/CoalescedHashPartitioning | 保留原 Hash 分区、各 reducer 边界及新分区数；改写 keys 时更新 from | 当前 bucket_groups 不是源码类型或充分兼容证明 | ShuffleSpecSuite 的边界相同/不同与原父 spec 组合；保留 AQE 动态重分区能力 |
| RangePartitioning | Expression + Partitioning + Unevaluable；Ordered 满足比较两侧最短前缀；Clustered 匹配排序键孩子 | 当前 distribution_satisfies 没有 Ordered 分支，不能据此说所有 Range 执行缺失；现有 BoundsId 仍是 lowering/读取事实，不替代源语义要求 | DistributionSuite 的方向、NULL/前缀和键；真实原生 Range 边界另验 |
| PartitioningCollection | 各候选分区数相同；普通表达式 children 仅包含表达式型分区；任一候选满足要求；只为满足要求的候选创建 spec 集合 | 当前 proven_alternatives 是有限端口事实，不直接作为源码 collection | 保留包含非 Expression 分区的序列位置和复制机制，不把所有备选当作相等 |
| ShuffleSpec；Single/Range/Hash/CoalescedHash | 满足单侧分布与跨孩子兼容分开；numPartitions/isCompatibleWith/canCreatePartitioning/createPartitioning 各自独立 | 当前 same_hash_contract 是原生算法/类型/比较/桶映射事实，不能代替 key-position 兼容，也不能在切换时丢掉这些后端事实 | ShuffleSpecSuite 的重复键位置集合、两侧键数/分区数/Hash key 数、coalesced 边界；co-partition 默认全键 true |
| ShuffleSpecCollection | compatible 用 exists；canCreate 用 forall；create 校验分区数一致后用首 spec；空集合 numPartitions 报错 | 不将 canCreate=false 与 createPartitioning 必然不可调用混为一谈：Single spec 本身就是反例 | ShuffleSpecSuite 的混合/空/单分区集合案例须逐项迁移 |
| KeyGroupedPartitioning/KeyGroupedShuffleSpec/companion | 变换表达式、原始/去重分区值、位置投影、比较/兼容 transform、reducers 及配置分支 | 当前没有对应永久类；值投影/比较/去重/变换必须采用 DuckDB，不能引入 GenericInternalRow 的 C++ 复制版 | 已读主要类、投影 helper、supportsExpressions、keyPositions/areKeysCompatible；reducer helper 与全部 V2 配置/测试尚未核读完，未定实现接口 |
| StatefulOpClusteredDistribution | 流状态分区不变性及版本/恢复合同 | 属于本目标明确范围外的流处理；不以普通 ClusteredDistribution 冒充 | 仅登记范围，不声明实现或测试通过 |

首批永久公开接口按源码保留：`Distribution::required_num_partitions/create_partitioning`；`Partitioning::num_partitions/satisfies/create_shuffle_spec/satisfies0`；`ShuffleSpec::num_partitions/is_compatible_with/can_create_partitioning/create_partitioning`。satisfies 的分区数检查不可被子类绕过；表达式型 Partitioning 继续进入永久 Expression 遍历/复制，不能重新发明 property enum/键字符串模型。接口语言表达可用不可变共享对象和查询配置快照，但不改变以上职责。

关键反例：两侧 Hash 都满足各自 ClusteredDistribution，并不保证可共分区；HashShuffleSpec 要按各自 clustering 中的键位置集合检查交集，重复键不能丢。RangeShuffleSpec 即使同参数也不能证明两边采样边界相同，不能为了抽象等价关系而补一个同类即兼容。SinglePartition 不是广播。上述语义匹配与原生算法/类型/collation/NULL/NaN/边界绑定证据共同构成合法计划，后端证据必须在移植后的统一规划/lowering 边界核验，不能保留第二个全局规划权威。

本模块实现顺序与退出条件归[迁移计划](../development/roadmap.md#spark-framework-migration)；当前保留旧生产实现，新接口的实际 C++ 覆盖及验证边界统一见[物理属性实现参考](catalyst-physical-properties.md)。

<a id="exchange"></a>
### 必要准备与 Exchange（exchange）

**固定源码入口：** [ValidateRequirements.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ValidateRequirements.scala)、[Exchange.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala)、[BroadcastExchangeExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/BroadcastExchangeExec.scala)、[EnsureRequirements.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)、[ShuffleExchangeExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)、[ReuseExchangeAndSubquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala)。

**关键类/合同：** EnsureRequirements、Exchange、Shuffle/Broadcast/Reuse、排序和两侧兼容。

**对应测试入口：** [ValidateRequirementsSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/ValidateRequirementsSuite.scala)、[ExchangeSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala)、[PlannerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala)。

**当前结构与必要适配：** [Range源码与永久接口清单](spark-plan.md#range-port-map)已接入LP/PP、BasicOperators及分区边界元信息、显式分片native输入与Task内顺序补偿；RDD执行、会话缺省并行度来源及分布式接线仍未完成。[EmptyRelation保留计划与原生空结果](spark-plan.md#empty-relation)已接LP/PP/策略、隐藏字段回链保护及原生空输入；AQE推导/图生命周期/emptyRDD和driver动作仍未闭合。[LocalTableScan永久叶子及Task切片](spark-plan.md#local-table-scan)已接入LP stream原字段/PP/BasicOperators和显式原生扫描接口；分布式collection RDD和driver动作未迁入。[Union与显式重分区](spark-plan.md#union-repartition)已接入永久PP和BasicOperators选择；RDD union/coalesce执行未接通。[Window物理主干](spark-plan.md#window-planning)已移植LP补充/提取器、两个策略、WindowExecBase/WindowExec与两阶段WindowGroupLimitExec及冗余Partial清理；窗口数据计算和完整默认安装未完成。[Limit/Offset节点与排序补偿](spark-plan.md#limit-offset)已按固定limit.scala及InsertSortForLimitAndOffset进入移植：Local/Global分布区别、隐藏排序列与schema恢复、原生完整Task Limit；BasicOperators中间策略及[SpecialLimits/Collect/Tail/TopK永久规划](spark-plan.md#special-limits)已接入；顶层收集执行与默认安装仍未接通。 [ReuseExchangeAndSubquery与ReusedSubqueryExec](spark-plan.md#reuse-exchange-and-subquery)已按固定源进入本次移植批次：统一主/子查询canonical表、独立开关及原代表共享；原生子查询收集和默认安装未完成。 [Exchange/ReusedExchangeExec](spark-plan.md#exchange-公共层与复用包装)已按固定 Exchange.scala 移植：永久物理树、输出身份/属性重写、canonicalized 与同一底层执行缓存委托；固定 ExchangeSuite 的等价/列式主题及直接属性映射反例进入独立验证，不证明实际 Shuffle、广播或规则安装。[ValidateRequirements](spark-plan.md#validaterequirements物理要求的实际校验)已按固定源码消费永久物理树，检查普通子树、单侧分布/排序与多侧 ShuffleSpec 兼容，错误保持传播；元数据校验不证明实际数据布局。[ShuffleExchange 四字段、ShuffleOrigin 与公共规划角色](spark-plan.md#shuffle-exchange-plan)已接入永久树操作和复用合同；Shuffle 提交/统计/取消及具体数据后端未迁入。[EnsureRequirements 普通分布/共同分区/排序准备与 Broadcast 永久描述](spark-plan.md#ensure-requirements)已有独立接线和合同验证；[具体 SMJ/SHJ 规划及 Hash/Collection 键重排](spark-plan.md#concrete-shuffled-joins)已有合同验证；KeyGrouped/V2、stateful、完整 preparation 安装与 Exchange 后端尚未迁入；普通 Sort 的本地原生编译已有独立证据。其余候选位置为 [modules/query/lowering/physical/src/physical.cpp](../../modules/query/lowering/physical/src/physical.cpp)、[modules/query/plan/src/physical_rdd.cpp](../../modules/query/plan/src/physical_rdd.cpp)、[modules/query/optimizer/src/hash_partitioning.cpp](../../modules/query/optimizer/src/hash_partitioning.cpp)。必要满足与可选复用分离；对接现有 Shuffle 和原生批次边界。候选存在不表示已经符合上游合同。

<a id="adaptive"></a>
### AQE（adaptive）

**固定源码入口：** [AQEOptimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala)、[AdaptiveSparkPlanExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala)、[CoalesceShufflePartitions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala)、[LogicalQueryStage.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/LogicalQueryStage.scala)、[OptimizeSkewedJoin.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala)、[QueryStageExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala)。

**关键类/合同：** LogicalQueryStage/QueryStageExec、物化统计、剩余 LP/PP 重优化和安装。

**对应测试入口：** [CoalesceShufflePartitionsSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/CoalesceShufflePartitionsSuite.scala)、[AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala)。

**当前结构与必要适配：** [AQE 全类核对](spark-aqe.md#aqe-class-translation-audit)按固定源列全 26 文件/49 条声明，并区分规则/控制链翻译、native 宿主安装与运行验证。现已有优化规则、Stage/事件、TableCache 接口及 DPP 子查询链；本轮补 InsertAdaptiveSparkPlan、AdaptiveSparkPlanHelper、ShuffleRead 驱动指标和源 reset/equals/成本工厂语义。AQEUtils 的 CollectMetricsExec 透传及[指标包](spark-aqe.md#collect-metrics-translation-design)已写入，未编译/测试；通用 controller 安装、UI/结果收集宿主和 Local/Skew/Rebalance 读域仍缺，不能据此宣称完整 AQE。ordinary coalesced Hash DAG 的现有 opt-in 接线及失败恢复边界见原 owner；本轮新增代码和断言未编译、未运行。保留 generation/Attempt/选中输出唯一权威。

<a id="scan-write-adapters"></a>
### 扫描与写入接缝（scan-write-adapters）

**固定源码入口：** [DataSourceScanExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala)、[FileFormatWriter.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala)、[FilePartition.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala)、[WriteFiles.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/WriteFiles.scala)。

**关键类/合同：** 扫描分区、固定来源、写入描述与提交交接。

**对应测试入口：** [FileFormatWriterSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileFormatWriterSuite.scala)、[FileSourceStrategySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala)。

**当前结构与必要适配：** 候选位置为 [modules/query/plan/src/source_binding.cpp](../../modules/query/plan/src/source_binding.cpp)、[modules/query/native_fragment/src/task.cpp](../../modules/query/native_fragment/src/task.cpp)、[modules/cluster/worker/src/fragment_execution.cpp](../../modules/cluster/worker/src/fragment_execution.cpp)。原始读取/结果/表写入归 DuckDB/现有存储；Spark 数据源插件不是整体替换范围。候选存在不表示已经符合上游合同。

<a id="query-context"></a>
### 查询上下文与配置接缝（query-context）

**固定源码入口：** [BaseSessionStateBuilder.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/internal/BaseSessionStateBuilder.scala)、[SessionState.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/internal/SessionState.scala)。

**关键类/合同：** 会话/配置、Planner/Analyzer/Optimizer 装配、语义环境。 SQLConf/ReadOnlySQLConf、API getter、Task/会话作用域及首批永久接口见[唯一合同owner](catalyst-catalog.md#sqlconf-core-port-map)；当前已实施SQLConf注册表/实例核心，Task只读/get/scope限定合同已有，API桥与17项typed声明已接SQLConf，真实会话/调度宿主和native timestamp/时区仍缺。

**对应测试入口：** [SessionStateSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SessionStateSuite.scala)。

**当前结构与必要适配：** 候选位置为 [modules/query/native_fragment/src/runtime.cpp](../../modules/query/native_fragment/src/runtime.cpp)、[modules/query/integration/src/sql_execution.cpp](../../modules/query/integration/src/sql_execution.cpp)。PG 会话与固定 BindingEnvironment；不搬 SparkSession/JVM 进程布局。候选存在不表示已经符合上游合同。

<a id="runtime-rdd"></a>
### RDD/依赖复用核对（runtime-rdd）

**固定源码入口：** [Dependency.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/Dependency.scala)、[Partition.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/Partition.scala)、[Partitioner.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/Partitioner.scala)、[RDD.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/RDD.scala)。

**关键类/合同：** RDD/Dependency/Partition、窄依赖/Shuffle 与分区计算合同。 注册、Stage交接、现有状态权威及寿命门槛见[ShuffleDependency永久接口对应](rdd-core.md#shuffle-dependency-port-map)。 [Partitioner控制接口、RDD可选描述与抽象ShuffleHandle](rdd-core.md#partitioner-control)已接入，[ShuffleDependency控制注册工厂及运行角色](rdd-core.md#shuffle-dependency-registration)已接入；实际native backend/默认绑定和Stage仍未接通。

**对应测试入口：** [PartitioningSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/PartitioningSuite.scala)、[RDDSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala)。

**当前结构与必要适配：** [Partition/Dependency/NarrowDependency/OneToOneDependency/RangeDependency](rdd-core.md)已按固定源码接入独立验证，RDD 元数据主类、缓存快照、窄 ancestry 与检查点状态/lineage 替换已接入，TaskContext 生命周期和 InterruptibleIterator lease 包装已接入；RDD.iterator的缓存/compute与checkpoint分派已接永久RDD，并由限定native Task消费者验证；真实BlockManager数据缓存、生产compute provider与Stage组合仍未接齐。候选位置为 [include/lemo/plan/rdd.hpp](../../modules/query/plan/include/lemo/plan/rdd.hpp)、[modules/query/plan/src/physical_rdd.cpp](../../modules/query/plan/src/physical_rdd.cpp)。现有运行图按源码核对；compute 对接完整 DuckDB Task。候选存在不表示已经符合上游合同。

<a id="runtime-scheduler"></a>
### 调度/任务复用核对（runtime-scheduler）

**固定源码入口：** [TaskContext.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/TaskContext.scala)、[DAGScheduler.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[ResultTask.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala)、[ShuffleMapTask.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapTask.scala)、[Task.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/Task.scala)、[TaskSchedulerImpl.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala)、[TaskSetManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)。

**关键类/合同：** DAGScheduler/TaskScheduler/TaskSet/TaskContext、尝试/取消/失败/恢复。

**对应测试入口：** [DAGSchedulerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala)、[TaskSchedulerImplSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala)、[TaskSetManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala)。

**当前结构与必要适配：** [TaskContext 生命周期与 InterruptibleIterator](rdd-core.md#taskcontext-生命周期与可中断迭代器)已接入独立验证；底层[ListenerBus/SparkListenerBus](spark-scheduler.md#listener-bus)已接当前事件域的分发夹具；[AsyncEventQueue/完整LiveListenerBus](spark-scheduler.md#live-listener-bus)已迁入限定内部组合，真实指标/Context宿主安装、Task runner 和生产取消仍待实现，不据此宣布 scheduler 完成。对应固定实现为 TaskContextImpl.scala、InterruptibleIterator.scala、TaskKilledException.scala、util/taskListeners.scala；已核读 scheduler/TaskContextSuite.scala 的回调主题和 JobCancellationSuite.scala 的 SPARK-50768 主题。其余候选位置为 [include/lemo/master/dag_scheduler.hpp](../../modules/query/runtime/master/include/lemo/master/dag_scheduler.hpp)、[include/lemo/master/task_scheduler.hpp](../../modules/query/runtime/master/include/lemo/master/task_scheduler.hpp)、[modules/query/runtime/master/src/recovery](../../modules/query/runtime/master/src/recovery)。保留唯一状态权威；不搬 JVM/RPC 基础设施，差异逐项核对。候选存在不表示已经符合上游合同。

Task元数据的固定源依赖、非空事件字段及语言适配范围见[调度owner](spark-scheduler.md#task-metadata)。TaskState/ExecutorExitCode/SparkExitCode三个必要依赖已补入原索引；来源定位不表示调度模块闭合。

[TaskSet提交描述](spark-scheduler.md#task-set)已迁入原字段及TaskSetFailed非空引用，Task运行与真实提交仍未接；Task.run所需实际Context/环境/取消和错误收尾合同归同一owner。

[MetricsSystem来源/命名、MetricsConfig内存域及实际TaskContext查询](spark-scheduler.md#metrics-system-sources)已接；[原静态来源/普通sink与启停内部机制](spark-scheduler.md#metrics-system-lifecycle)已接native类构造边界；文件/servlet与应用级实际安装仍未齐，不以查询或控制流UT证明生产Task/Context可运行。

[Task永久基类、kill与累加器收集](spark-scheduler.md#task-core)已迁入并供非空TaskSet/事件引用；完整run、指标恢复与实际Worker交接仍未齐，不以基类结构宣称Task已可运行。

<a id="runtime-shuffle"></a>
### Shuffle 复用核对（runtime-shuffle）

**固定源码入口：** [IndexShuffleBlockResolver.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/shuffle/IndexShuffleBlockResolver.scala)、[ShuffleManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/shuffle/ShuffleManager.scala)、[ShuffleReader.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/shuffle/ShuffleReader.scala)、[ShuffleWriter.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/shuffle/ShuffleWriter.scala)。

**关键类/合同：** Shuffle 依赖、map 输出、读取/失效与失败交接。

**对应测试入口：** [SortShuffleManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/shuffle/sort/SortShuffleManagerSuite.scala)。

**当前结构与必要适配：** [writer/MapStatus/reporter抽象与processor非push生命周期](rdd-core.md#shuffle-write-processor)已接入；[TaskMetrics结构/default reporter](rdd-core.md#task-metrics)已接，真实指标采集/回传、native backend、push与正式Task接线未完成。候选位置为 [include/lemo/master/shuffle_manager.hpp](../../modules/query/runtime/master/include/lemo/master/shuffle_manager.hpp)、[modules/query/runtime/master/src/query/shuffle_manager.cpp](../../modules/query/runtime/master/src/query/shuffle_manager.cpp)、[modules/cluster/worker/src/shuffle_io.cpp](../../modules/cluster/worker/src/shuffle_io.cpp)。复用现有传输/物化；按输出/Attempt 合同适配，Task 内算子不强制物化。候选存在不表示已经符合上游合同。

<a id="catalyst-support"></a>
### Catalyst 支撑依赖核对（catalyst-support）

**固定源码入口：** [SessionCatalog.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/catalog/SessionCatalog.scala)、[interface.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/catalog/interface.scala)。

**关键类/合同：** catalog/util/encoders 等被核心模块引用的支撑合同。

**对应测试入口：** [SessionCatalogSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/catalog/SessionCatalogSuite.scala)。

**当前结构与必要适配：** 候选位置为 [include/lemo/common](../../modules/foundation/common/include/lemo/common)、[src/catalog](../../modules/catalog/metastore/src)。逐项映射/适配；不得将未分类依赖静默排除。候选存在不表示已经符合上游合同。

<a id="sql-integration"></a>
### SQL 集成测试与结果资源（sql-integration）

**固定源码入口：** 由相应模块的集成测试覆盖；本分组不另造 Suite。

**关键类/合同：** SQL/规划/执行集成场景；固定查询输入与期望结果。

**对应测试入口：** [DataFrameAggregateSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DataFrameAggregateSuite.scala)、[JoinSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)、[SQLQueryTestSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SQLQueryTestSuite.scala)、[SubquerySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/SubquerySuite.scala)。

**当前结构与必要适配：** 候选位置为 [tests/native_planning](../../modules/query/native_planning/tests)、[tests/frontend](../../modules/frontend/postgres/tests)、[docs/development/capabilities.md](../development/capabilities.md)。仅在语义相同的地方对照 Spark 结果；DuckDB 与明确 PG 例外为计算 oracle。候选存在不表示已经符合上游合同。

<a id="boundary-review"></a>
### 范围边界逐项复核（boundary-review）

**固定源码入口：** [AbstractSqlParser.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/parser/AbstractSqlParser.scala)、[WholeStageCodegenExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala)。

**关键类/合同：** Parser/Streaming/Python 等边界文件及混合依赖。

**对应测试入口：** 由相应模块的集成测试覆盖；本分组不另造 Suite。

**当前结构与必要适配：** 候选位置为 无直接保留候选；需核对其跨模块引用。原则上不搬前端/流处理/JVM计算后端；混合文件仍逐类核对，不按目录全量删除。候选存在不表示已经符合上游合同。

## 每个模块开始移植前的核对项

按该模块固定文件和测试读取真实执行路径，建立下列对应后再编辑实现代码：

1. 抽象、具体类、关键字段、children/expressions/output 和身份；节点复制、改写、规范化及检查的调用者。
2. 正常机制及重要失败路径；涉及规则的批次/必要性/开关，涉及 AQE/运行时的状态转换、物化、取消及恢复。
3. 上游实际测试名和断言，映射到 C++ 合同反例；不能只登记 Suite 名或复制一个方便通过的 SQL。
4. 项目保留/替换的实际调用链、数据结构、责任人和模块依赖；不从类名相似推定可复用。
5. 语言适配、PG adapter、DuckDB 语义/完整 Task backend、现有运行设施接缝，及每处适配保留的正确性合同。
6. 未适用的上游能力逐项说明原因。确需偏离核心机制时先报告具体不兼容、最小适配与影响，不以实现方便替代讨论。

其中程序性目录核对已经完成；上述语义核对与实现验收依各模块推进。源码下载/索引校验不等于产品测试，上游 Scala 测试本次未执行。

## 首批永久结构的移植顺序

第一组为 trees → expressions-core / query-plan / rules → logical-nodes 与 physical-core。先按固定类合同建立 TreeNode、Expression/NamedExpression/ExprId、QueryPlan、LogicalPlan/PhysicalPlan 和 RuleExecutor；C++ 类/命名空间可适配，职责与机制不换成临时版本。

expressions-semantics 同步定义 DuckDB 事实接口，不迁移 Spark eval、类型提升和聚合计算内核。接着按 analysis/logical-optimizer/statistics-cbo、physical-operators/planner/distribution/exchange、adaptive 的依赖接入。PG/Task 接缝从永久接口阶段定义并持续验证，不最后才集中拼装；runtime-rdd/scheduler/shuffle 逐项核对，保留现有唯一状态权威。

当前小型 LP 不再扩展。已有局部绑定与执行用例保留为适配和回归材料；Node/Scalar、Project 身份、Aggregate 字段、LP→DuckDB 全局关系树→PP 路线按长期结构替换。普通本地算子间不增加强制导出/导入/物化；只有既定数据读取、Exchange、结果与表写入边界采用各自合同。

原型 SQL 已通过的证据不能自动转记为永久框架通过。最终迁移状态、功能覆盖和实际制品验证分别登记，完整退出条件由路线图维护。


首个逻辑规则的实际对应：[EliminateResolvedHint.scala → lemo_catalyst_optimizer](catalyst-rules.md#首个逻辑规则eliminateresolvedhint)，依赖正式 Hint/Join/Intersect/Except 节点与 RuleExecutor；完整 Optimizer 批次及其余规则仍按原模块待移植，不以单规则替代完成。


别名与去重规则对应：[Analyzer.scala::EliminateSubqueryAliases / Optimizer.scala::ReplaceDistinctWithAggregate](catalyst-rules.md#别名消除与-distinct-替换)，依赖正式 SubqueryAlias/Distinct/Aggregate、RuleId 与原 RuleExecutor。它们在独立 analysis/optimizer 库中验证，完整分析/优化批次和物理消费仍待完成。

聚合提取依赖对应：[EquivalentExpressions → expressions 公共模块](catalyst-expressions.md#equivalent-expressions)、[patterns.scala::PhysicalAggregation → plans 库](catalyst-query-planner.md#physicalaggregation)；计数/条件分支/树高和分组/聚合结果重写分别验证，原生 Max/First/Count/Sum 与批处理物理聚合策略已有交接验证，生产入口仍待接通。

物理聚合前置对应：[BaseAggregateExec / SortAggregateExec 规划合同](spark-plan.md#aggregate-exec)，采用源状态列身份、分布区别及别名属性传播；JVM codegen/行迭代计算由完整 DuckDB Task backend 适配，[AggUtils 两层/四层编排](spark-plan.md#agg-utils-batch)已进入独立结构验证，[Aggregation 批处理策略](spark-plan.md#aggregation-strategy)已有交接验证，原生实现选择和完整 Task 执行尚待完成。

聚合原生语义前置：[DuckDB 聚合事实与原生状态恢复边界](planning-kernel.md#native-aggregate-facts)；补齐函数自身稳定性/异常事实，并保留 DISTINCT 局部状态不能直接替代全局去重的实际反例，Hash/AggUtils 的消费仍待完成。

DISTINCT 前置规则对应：[RewriteDistinctAggregates](catalyst-rules.md#rewrite-distinct-aggregates)，采用源 Expand/两层聚合、集合相等层次、Max/First/defaultResult 机制并交接真实聚合提取/编排；生产原生 bindings/优化批次与 Task 仍待接线。

原生聚合描述对应：[AggregateFunction → NativeAggregateDefinition/Function 与 Max/First/Count/Sum 绑定](catalyst-expressions.md#native-aggregate-functions)；完整保留 DuckDB 派生 key/状态，独立实例执行恢复定义并验证 combine/finalize；生产 Task backend 与完整 BindingEnvironment 仍待接线。

分组键语义适配对应：[原生键准备与代表值](planning-kernel.md#native-grouping-keys)，采用 DuckDB 原生浮点/nested hash 和 BindSelectNode 的 collation key/first(original) 合同；局部服务及计算已验证，永久 Aggregate 的代表值关系适配已实现并独立执行验证，生产分析/策略接线与跨 Worker 分布仍待接通。

标量函数描述对应：[ApplyFunctionExpression](catalyst-expressions.md#apply-function-expression)，保留源函数元信息、完整参数序列、NULL/确定性/foldable/复制合同；由 NativeScalarFunction 定义及原生编译适配执行，ImplicitCastInputTypes 批次和通用函数目录/环境仍待闭合。

聚合 Task 适配对应：[AggregationIterator mode/布局/结果合同 → 原生聚合阶段编译](spark-plan.md#native-aggregate-phase)，采用源两族 mode、offset 和结果身份，经 DuckDB export/combine/finalize 执行；局部两层/四层及 LP/策略交接已验证，whole-Task/Shuffle/Worker 入口仍待闭合。

普通 Task 算子对应：[basicPhysicalOperators::ProjectExec/FilterExec 与 SortExec](spark-plan.md#native-unary-operators)，保留别名、NULL 推导及分布/排序要求，原生连续树已执行验证；Codegen/UnsafeSorter 由 DuckDB 适配，whole-Task、EnsureRequirements 与默认生产入口仍待接通。

区域后端接线对应：[永久 PP→封闭 Task 原生树](spark-plan.md#native-task-region)，复用已移植节点和 ValidateRequirements，显式绑定 Stage 输入，兑现 SortAggregate 输出排序；不等于迁移 JVM WholeStageCodegen、生产 Stage/Worker 或全 Task 输入输出已经闭合。

Hash 聚合对应：[HashAggregateExec 与原生资格](spark-plan.md#hash-aggregate-exec)，采用源九字段/allAttributes/分布/复制及 Hash-to-Sort 描述合同；资格适配 DuckDB grouping/opaque state，真实 Hash 区域已验证，JVM 算法/受控 fallback/ObjectHash/默认选择未迁入。

Expand/普通策略对应：[ExpandExec 与 BasicOperators Sort/Project/Filter/Expand 分支](spark-plan.md#expand-basic-operators)，保留源 UnknownPartitioning/引用/字段及 planLater 机制，由 DuckDB UNNEST 生成行；多 DISTINCT 展开与规划已验证，完整 requirements/Shuffle/生产默认安装仍待闭合。

普通 Join Task 对应：[SMJ/SHJ 六类 native Join 编译](spark-plan.md#native-shuffled-join)，以原生 JoinCondition 保留完整 ON，原生 Order 兑现排序声明；[ExistenceJoin/LeftSingle 资格路径](spark-plan.md#native-existence-single)已有原生结果和多行错误验证；keyless/完整去相关、JoinSelection 默认生产接线与跨 Worker 布局仍待完成。

Cartesian 对应：[CartesianProductExec 与 native keyless Inner](spark-plan.md#cartesian-product)，保留独立源算子、非等值 condition 和右输入复用，Task 根 Projection 固定输出列序；M×N RDD/Stage/Task 输入域、JoinSelection 默认安装与生产接线仍待闭合。

BHJ 对应：[BroadcastHashJoinExec 八字段、HashedRelationBroadcastMode 与有界分区展开](spark-plan.md#broadcast-hash-join)。普通 Join 与单键 NULL-aware anti 已接入完整原生 Task 编译；真实广播/共享 hash 生命周期、默认 JoinSelection/AQE 和跨 Worker 执行仍待闭合。

BNLJ 对应：[BroadcastNestedLoopJoinExec 五字段及广播/流式属性](spark-plan.md#broadcast-nested-loop)，合格的 per-stream-partition 模式已接入 native keyless Join；保留广播侧及 BuildLeft existence 家族的全局匹配协调、keyless MARK/SINGLE 和实际广播/Stage/恢复仍待完成，不回退全 SQL Gather。


JoinSelection 对应：[SparkStrategies 原 hint/普通/NAAJ 分支](spark-plan.md#join-selection)，使用五种永久 Join PP 和 planLater。类型资格由后端提供，不新增 Gather；[Join size-only/唯一键依赖](catalyst-logical-plan.md#join-statistics)已接入，默认策略安装及 CBO/其他未迁统计仍未闭合。


size-only 统计对应：[Project/grouped/global Aggregate、Local/GlobalLimit、Offset/Tail 与 getOutputSize](catalyst-logical-plan.md#unary-statistics)。原生常量求值沿 ConstantFolding 同一 evaluator 接缝；[Sample decimal 上下文与原生比例入口](catalyst-logical-plan.md#sample-statistics)已接入，[Project/Aggregate CBO 及共享 Alias 统计](catalyst-logical-plan.md#project-aggregate-estimation)已按独立原模块接入，[Union CBO 的位置列统计及原生排序](catalyst-logical-plan.md#union-estimation)已接入，[Filter CBO](catalyst-logical-plan.md#filter-estimation)已接入，[Join CBO](catalyst-logical-plan.md#join-estimation)已接入，未迁节点统计及完整 CBO 安装仍待完成。


Filter 统计依赖对应：[ColumnStatsMap、ValueInterval 与 toDouble/fromDouble 原生接缝](catalyst-logical-plan.md#filter-statistics-support)，保留原更新/缩放/区间分派；[原直方图公共辅助](catalyst-logical-plan.md#histogram-estimation-support)已迁入，[In/InSet、OptimizeIn 与原生绑定依赖](catalyst-expressions.md#in-expression-dependencies)已完成所列源码核查，[In 永久描述与原生绑定](catalyst-expressions.md#in-native)已接入独立验证，[InSet 原始集合与原生编译](catalyst-expressions.md#in-set-native)已接入，[OptimizeIn 独立规则](catalyst-rules.md#optimize-in)已接入对应验证，默认 Optimizer 安装仍待完成，[FilterEstimation 主体](catalyst-logical-plan.md#filter-estimation)已接入；[JoinEstimation 主体](catalyst-logical-plan.md#join-estimation)已接入，默认优化器安装仍待完成。

[Analyzer.executeAndCheck入口](catalyst-rules.md#analyzer-hybrid-entry)已按源创建Hybrid/Guard/Resolver并保留analyzed捷径及scope；默认批次顺序已固定、缺失批次组装即拒绝，完整检查仍抽象，生产入口未切换。

[CTESubstitution](catalyst-rules.md#cte-substitution)已按固定源移植当前节点域，保留优先级、递归引用标记、Command和子查询边界；Substitution六规则部件已按[独立合同](catalyst-rules.md#substitution-batch)构造，其余默认批次及ResolveWithCTE后续解析仍未完成。

ResolveHints的Disable/Hints/Remove Unresolved Hints真实批次部件、源码/测试及parser、View、logger剩余依赖见[唯一合同](catalyst-rules.md#resolve-hints)；完整默认Analyzer未装配。

SQL 函数完整字段、四类分析包装节点及 EliminateSQLFunctionNode 已移入独立组件，子查询校验器按源接入透明容器；函数体解析、目录持久化、ResolveSQLFunctions/权限仍未闭合；完整FinishAnalysis见[组合合同](catalyst-rules.md#finish-analysis-pipeline)。源码与测试对应、适配和具体待办统一见 [SQL 函数包装合同](catalyst-rules.md#eliminate-sql-function-node)。

View正式节点、完整21字段CatalogTable及直接描述类型、EliminateView与hint作用域屏障已提供独立组件；捕获配置的ViewResolution、single-pass视图链和目录持久化未开放。源码与测试对应、统计和URI适配及待办见 [View合同](catalyst-rules.md#eliminate-view)。

Transpose(output,data)正式节点及ReplaceTranspose已提供组件，数据直接复用已有DuckDB原生集合；这不代表转置生产算法已接通；FinishAnalysis组合见[完整合同](catalyst-rules.md#finish-analysis-pipeline)。源码、测试和剩余边界见 [Transpose合同](catalyst-rules.md#replace-transpose)。

FinishAnalysis剩余规则的固定源码/测试依赖已核对；AsOf与Collation Join已有独立组件，两条InsertMapSort规则的源改写结构/helper及后端接口已接入，正式Map表达式和限定域原生provider已有组件，完整收尾已有[独立组合](catalyst-rules.md#finish-analysis-pipeline)，默认Optimizer仍未组装。普通Map键顺序在DuckDB中参与相等性和分组，不能盲目套用Spark Map排序归一化；证据、最小移植边界与待办统一见 [剩余收尾语义合同](catalyst-rules.md#finish-analysis-remaining-semantics)。

AsOfJoin完整描述/factory及源关联改写、CheckAnalysis/右侧去重消费者、原生MinBy两参state通路已有组件；默认Analyzer与完整去关联未组装，FinishAnalysis已有[独立组合](catalyst-rules.md#finish-analysis-pipeline)。原生类型限制及验证边界见 [AsOf合同](catalyst-rules.md#rewrite-as-of-join)。

CollationKey、源RewriteCollationJoin递归结构及DuckDB原生key准备/恢复已有组件；不承诺Spark collation名称/字节兼容，完整FinishAnalysis已有[独立组合](catalyst-rules.md#finish-analysis-pipeline)，完整默认Optimizer仍未组装。适配与验证范围统一见 [Collation Join合同](catalyst-rules.md#rewrite-collation-join)。

[With/公共表达式节点](catalyst-expressions.md#with-common-expression)及[RewriteWithExpression](catalyst-rules.md#rewrite-with-expression)已有独立组件，保留作用域规范化、条件边界、Aggregate分离和固定点嵌套改写。重复非确定表达式无法合法放置时明确拒绝并留原生一次求值待办；完整默认Optimizer仍未组装。

[聚合规范化](catalyst-rules.md#aggregate-normalization)提供EliminateDistinct及源Aggregate批次的常量/重复分组键两规则；重复值敏感性消费DuckDB冻结事实，保留空输入分组语义。未知函数族不扩展，完整默认Optimizer仍未组装。

[LocalRelation early/late依赖](catalyst-rules.md#local-relation-optimizer)已提供ConvertToLocalRelation原生求值和UpdateAttributeNullability，与既有PropagateEmptyRelation组成真实组件组；保留输出、空/NULL、批次所有权及nullable边界。完整默认批次与生产阶段仍未接线。

[集合运算与 Deduplicate 必要降低](catalyst-rules.md#set-operation-lowering)提供五条原规则、原生绑定接缝和 ReplicateRows 正式描述；ALL 的完整 Task 行生成及额外 key 域尚未支持，明确拒绝，完整默认优化器仍未组装。

[CTE 定义下推与临时清理](catalyst-rules.md#cte-predicate-column-pushdown)提供原 gather/pushdown、固定点备份和独立 cleanup 规则；保留共享引用谓词、outputSet 裁列及子查询边界，完整默认编排和执行复用未闭合。

[DomainJoin 永久节点及还原机制](catalyst-rules.md#domain-join-lowering)已提供原 deduplicate、集合/semi-anti 重映射和 Aggregate/Join 还原部件；[递归入口](catalyst-rules.md#decorrelate-inner-query-apply)及下述必要消费者已有独立实现，原生资格与默认生产交接仍未闭合，不代表相关 SQL 已执行。

[DecorrelateInnerQuery.apply](catalyst-rules.md#decorrelate-inner-query-apply)已提供原递归结构、COUNT 空输入 helper 与生成域→还原交接，必要子查询规则部件见下述各 owner；原生 ROW_NUMBER、值 NULL 资格及默认生产入口仍待补齐。

[PullupCorrelatedPredicates 与 Lateral 消费者](catalyst-rules.md#pullup-lateral-consumers)已接入原配置/旧路径、幂等 COUNT/LEFT_SINGLE 标志、SplitSubquery 与输出/hint 交接；[Scalar](catalyst-rules.md#rewrite-correlated-scalar-subquery)和[Predicate](catalyst-rules.md#rewrite-predicate-subquery)已有独立规则，原生资格、默认生产编排及 Task/PG 验收仍未闭合。

[完整 RewriteCorrelatedScalarSubquery](catalyst-rules.md#rewrite-correlated-scalar-subquery)已消费 Pullup 的 COUNT/LEFT_SINGLE 标志，保留空输入、HAVING、重复结果和父级属性映射机制；[Predicate 规则部件](catalyst-rules.md#rewrite-predicate-subquery)已有，原生资格、默认编排及完整 Task/PG 运行仍待闭合。

[RewritePredicateSubquery](catalyst-rules.md#rewrite-predicate-subquery)已提供 Filter/Join/Unary/PhysicalAggregation 原规则结构及 native 比较/First 交接；nullable IN 值语义和 nested NOT IN 冲突资格明确拒绝并登记，完整默认批次与 Task/PG 验收仍未闭合。

Task后端的标准Iterator/DataChunk交接及资源关闭机制见[原生Task迭代合同](spark-plan.md#native-task-iterator)。固定索引补入InterruptibleIterator及JobCancellationSuite，分别保留runtime-rdd/scheduler归属；该批次不代表完整RDD.iterator、Task runner或默认Shuffle provider完成。

StorageLevel/MemoryMode元信息及RDD.iterator非缓存/检查点分支见[选择合同](rdd-core.md#rdd-iterator-selection)；缓存后端和persist仍未接通，不能据字段或标准入口存在宣称其数据路径完成。

Stage/ShuffleMapStage/ResultStage与现有权威、运行图寿命的[逐项结构对应](spark-scheduler.md)已核对；StageInfo/RDDInfo/TaskLocation元数据接口已接，[永久Stage/Job节点、StageInfo.fromStage及attempt的真实metrics注册已迁入](spark-scheduler.md#stage-core)，生产登记、指标采集/接纳与宿主清理仍未接；RDDInfo.fromRdd的[构造捕获/工厂合同](rdd-core.md#rdd-info-factory)已接，scope JSON和native formatter仍有限制，不能据元数据测试宣称runtime-scheduler完成。

[AccumulatorV2/Context与LongAccumulator](rdd-core.md#accumulator-core)以及[TaskMetrics完整指标结构](rdd-core.md#task-metrics)已接永久类型、源注册/重建/合并机制和TaskContext/default reporter接缝；原生传输、实际指标采集与scheduler接纳仍未接入。固定索引覆盖该源家族和测试，源码入表不替代实际执行证据。

[Stage/Job运行图退出核查](spark-scheduler.md#runtime-job-lifetime)已区分正常cleanup、no-kill取消、停服/异常出口与异步持有；新增固定EventLoop及其测试索引。补充终态清理方向已由用户确认，[EventLoop派发与native退出围栏](spark-scheduler.md#event-loop)已移植；运行scheduler的外部异步围栏、Stage/Job生产登记及最终回链清理尚未实现，不默认扩大规划heap职责。现有abort/detach/应用停服与回调持有已完成[宿主对应核查](spark-scheduler.md#native-scheduler-host)，future就绪不能泛化为所有回调退出；源码对应不等于生产接入。

PG owned NativeQuery→[永久Catalyst LP adapter](planning-kernel.md#catalyst-query-ingress)已进入首批扫描元数据/过滤/投影/连接的独立实现；直接构造原节点而非旧小LP，真实Scan provider、默认Analyzer/Optimizer及生产切换仍未完成。

[CallSite与RDDOperationScope永久值合同](rdd-core.md#rdd-provenance)已迁入，RDDInfo持真实scope类型；JSON/withScope仍未接，[构造捕获与fromRdd](rdd-core.md#rdd-info-factory)已接且保持缺能力拒绝，不能据值对象验证宣称创建元数据或RDD模块完成。Utils.scala已补固定源码索引，仅CallSite对应段已移植。

[SparkContext属性与调用点helpers](rdd-core.md#context-properties)保留固定读写/覆盖顺序及clone语义；TaskContext沿同一属性类型保留共享身份。线程属性宿主、自动调用点采集仍未接；构造捕获已消费实际安装的属性/来源角色，新增SparkContextSuite固定测试索引不代表整份suite已移植或运行。

[永久Stage/ResultStage/ShuffleMapStage/ActiveJob、StageInfo工厂与attempt](spark-scheduler.md#stage-core)已迁入；source MapOutputTracker只提供对既有权威的读角色，未安装生产视图。回链写入口仅源DAGScheduler私有角色，生产登记/共享Job清理及停服接线仍未启用，不能按类名/UT宣称runtime-scheduler完成。Scala固定版本的参数字段构造顺序已核明并作必要C++适配。

ResourceProfile与Task/Executor请求的[元数据和RDD关联](rdd-core.md#resource-profile)已迁入`lemo_rdd`；[manager内部机制](rdd-core.md#resource-profile-manager)已接永久RDD夹具，生产Context仍未安装，[默认资源工厂](rdd-core.md#default-resource-profile)已迁入；[limitingResource/slots](rdd-core.md#resource-slots)已迁入；等价查询/按ID登记已迁入，真实集群接纳未接。新增固定resource依赖4个源文件及2个suite已纳入原索引；不据此宣称整个resource包、runtime-rdd或scheduler完成。

固定SparkConf/ReadOnlySparkConf的[字符串配置核心](rdd-core.md#spark-conf)已迁入独立`lemo_configuration`；源配置读取职责保留，[ConfigProvider/Reader及五种typed Entry核心](rdd-core.md#config-reader-entry)已接SparkConf消费者；[ConfigBuilder装配与首批转换](rdd-core.md#config-builder)已接；剩余转换/声明、native默认来源及真实资源/Session接线尚未接。固定SparkConf及suite、History/Kryo命名key文件已加入原query-context索引，不据此宣称整个配置模块完成。

字节配置依赖已核固定 `ByteUnit.java`、`JavaUtils.java` 的字节路径及 `UtilsSuite.scala:100–192`，并纳入原 query-context 索引；该 suite 经 `Utils.scala:1095–1123` 委托 JavaUtils。实现范围、Unicode 拒绝域及未接资源消费者归[配置 owner](rdd-core.md#config-builder)，不将 JavaUtils 的其他工具职责计作已迁移。

`TaskResourceRequests.scala` / `ExecutorResourceRequests.scala` 已全文核对并纳入 runtime-rdd 原索引；`ResourceProfile.scala:393–438` 的默认资源创建是真实上游消费者，已作为本项目默认profile工厂内部路径启用，生产manager仍未接。C++容器与现有profile的已验范围归[资源 owner](rdd-core.md#resource-profile)。

ResourceUtils 的配置/需求链及 SparkException message/cause 分支已按固定源进入移植，原 ResourceUtilsSuite 与 SparkConfSuite 对应及必要 native Java 数字边界归[资源配置 owner](rdd-core.md#resource-configuration)。发现脚本/资源文件和真实集群分配没有作为重写范围，默认profile/manager接线尚未闭合。

默认 ResourceProfile 所需 package/Python singleton 声明、SparkContext环境回退与Utils内存helpers已按固定源接入，[详细合同和证据](rdd-core.md#default-resource-profile)归原owner。Python.scala和SparkLauncher.java（仅核executor key常量，不迁launcher行为）已加入query-context索引；未迁整个package/Python声明全集。

TaskResourceProfile动态环境、slots/limiting及ResourceUtils必要检查见[原owner](rdd-core.md#resource-slots)。Tests.scala已加入query-context索引，仅warning-testing声明进入本批，不宣称Tests模块全部迁入或生产manager完成。

ResourceProfileManager的模式门禁、登记/等价查询、锁外limiting及SparkListener事件post接缝已按固定源迁入；SparkEnvUtils和SparkListenerEvent已补原索引。完整异步bus与真实manager生产者的内部组合已接，生产Context/指标宿主仍未安装，见[manager owner](rdd-core.md#resource-profile-manager)与[bus owner](spark-scheduler.md#live-listener-bus)。



SessionState/Builder的固定依赖及永久结构已按[原query-context owner](catalyst-catalog.md#sessionstate--builder-装配的依赖核对)核对；直接依赖[SparkOptimizer/ExperimentalMethods](catalyst-rules.md#spark-optimizer)已建立执行层原结构及两个限定批次消费者，默认核心规则组仍拒绝。ExperimentalMethods.scala已补入原query-context索引并逐blob核对，未新增模块分组或进度台账。

CollectMetrics 的物理翻译、原生状态资格与 Task103 完成回执见[指标包合同](spark-aqe.md#collect-metrics-translation-design)。本包实现/断言已写入，未编译或运行验证；保持原业务输出、Shuffle 和 Attempt 选择合同。
