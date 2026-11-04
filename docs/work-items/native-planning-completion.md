# 原生查询接入的固定源码依据

本页保留 2026-10-29 至 2026-11-02 接入工作实际阅读过的上游文件、采用方式和证据边界，删去已结束的实施计划、分批进度和重复集成记录。这里的源码阅读记录不是新的运行验收，也不定义当前能力；当前职责见[规划设计](../design/duckdb-distributed-planning.md)，支持范围见[能力矩阵](../development/capabilities.md)。

## 共享原生分析交接

该阶段核对固定 DuckDB 2.0.0 的 `src/planner/planner.cpp::CreatePlan`、
`src/optimizer/optimizer.cpp::OptimizeStatement`、`src/function/function_binder.cpp` 的
NULL handling/bind-expression callback、`src/parser/literal.cpp` 及
`test/common/test_literal.cpp`，以及 VALUES Binder 的
`src/planner/binder/tableref/bind_expressionlistref.cpp`。采用公开 Planner API、SPECIAL_HANDLING 与绑定后移除观察器；
独立实例没有 remote catalog，不触发该版本的远程语句重写，也不调用关系逻辑优化或执行。
NUMERIC 字面值保留小数位，整数形式增加零 scale 的小数点避免走 HUGEINT 字面值路径。
这是 owned 元数据适配和类型观察机制，不新增通用类型推导或执行状态权威；未运行 DuckDB 上游测试。

## 原生 VALUES 接入

该阶段 Worker 实现实际只读核对固定 DuckDB 2.0.0 归档中的
`src/include/duckdb/planner/operator/logical_expression_get.hpp`、
`src/planner/binder/tableref/bind_expressionlistref.cpp` 及 parser 的
`values_list_without_brackets.test` / `values_list_error.test`：
保留原生整列共同定型、expected names/types 和 ExpressionGet+DummyScan 形状。
另核对 common_subplan_optimizer、join_order/relation_manager、
relation_statistics/relation_statistics_operator、window_self_join 的相关路径；
未因这些路径未见 ChunkGet 就推断所有 optimizer 都无该节点，也未预开其他节点能力。
PG 接入实现实际核对 PostgreSQL **17.4** 的以下具名源码与测试：

- `src/backend/parser/parse_coerce.c::coerce_to_target_type` / `coerce_type_typmod`：合法类型与 typmod coercion；
  `parse_oper.c::make_op`、`parse_func.c::ParseFuncOrColumn`：类型改变后按 PG API 重绑调用签名。
- `src/backend/nodes/nodeFuncs.c::query_tree_mutator_impl`：在明确 scope 边界内更新表达式及派生引用；
  `src/backend/utils/cache/plancache.c::CompleteCachedPlan` → `PlanCacheComputeResultDesc`：
  必须在 PG 冻结缓存结果描述前装配类型，不能只在 Execute 改返回值。
- `src/test/regress/sql/select.sql` 119–144 的 VALUES Join、派生及 UNION ALL；
  `src/test/regress/sql/with.sql` 1044–1056 的 typmod 签名边界，仅作前端定型约束参照，
  不据此开放递归 CTE。上游测试未在该阶段运行。

采用差异是共同类型与表达式类型由 DuckDB 决定；PG 只按合法机制装配 coercion、调用签名、
排序元数据及 Describe，原函数 ACL 身份保留。不新增 PG 业务执行或状态权威。
VALUES 批次先覆盖 VALUES 及其受影响 scope；关系语法批次扩展 Query19 特征，
SubLinks 批次进一步从完整词法 root 分析相关 scope。

## 原生关系语法接入

PG 接入实现实际核对固定 PostgreSQL **17.4**：

- `src/backend/optimizer/util/var.c::flatten_join_alias_vars`（约744行）：展开已绑定 Join 别名表达式；
- `src/backend/parser/parse_clause.c` 的 `buildMergedJoinVar` 及 Join 分析路径（约1242/1400/1666行）：
  INNER/LEFT/RIGHT/FULL 的合并列、FULL COALESCE 与列序；同文件约3069行的 DISTINCT ON 绑定；
- `src/test/regress/sql/join.sql` 与 `select_distinct_on.sql` 的 Join 合并/别名及选首行语法场景。

DuckDB 内核/Worker 核对固定 **2.0.0**：

- `parser/result_modifier.hpp::distinct_on_targets`、`bind_select_node.cpp::PrepareModifiers/BindModifiers`，
  以及 `plan_query_node.cpp` 将排序复制到 `LogicalDistinct.order_by` 的路径；
- `execution/physical_plan/plan_distinct.cpp`（约57–82行）的 ordered FIRST 实现，
  `serialize_logical_operator.cpp` 的 type/targets/order_by 字段200/201/202，保留完整原生 codec；
- DISTINCT ON、NULL、排序及 Cross/USING 的上游用例：`test_distinct_on.test`、
  `distinct_on_order_by.test`、`distinct_on_nulls.test`、`test_cross_product.test`、`test_using_join.test`。

采用 PG 语法绑定/alias 展开及元数据装配、DuckDB 关系绑定与局部选择；
不导出 PG 物理 Join/Sort/Unique，不自建另一套选首行或分布算法。上游源码不等于运行了上游测试。

## 原生 SubLinks 首批接入

该阶段 PG 实现实际核对固定 **17.4** 的 `src/backend/parser/parse_expr.c::transformSubLink`、
PARAM_SUBLINK 结果序号合同、`src/backend/nodes/nodeFuncs.c` 的 Query/SubLink 遍历，
以及 `src/test/regress/sql/subselect.sql` 的相关用例。
采用 parser 的词法与绑定身份及合法结果元数据装配，不采用 PG 物理 SubPlan 执行或算法选择。

DuckDB **2.0.0** 实际核对 `src/planner/binder/expression/bind_subquery_expression.cpp`、
`src/planner/binder/query_node/plan_subquery.cpp`、`src/planner/subquery/flatten_dependent_join.cpp`，
`src/parser/peg/transformer/transform_expression.cpp` 1368–1374/1404–1410 的
NegateComparisonExpression + OPERATOR_NOT ANY，以及标量 FIRST/cardinality-error 路径。
直接单比较使用原生 ANY child，在 owner Binder 绑定 lhs；ALL 使用 NegateComparisonExpression + NOT。
其余完整布尔 test wrapper 使用 TRUE=ANY(predicate)，ALL 使用 TRUE<>ANY + NOT，
沿上述原生 primitive 保留 NULL/empty 真值，不把复杂 test 压缩成首个比较。
适配的是值输入、词法引用和闭合依赖域，计算及去关联由同一 Binder 承担。没有复制另一套去关联/三值逻辑引擎，也未运行上游测试。

## VALUES 单元格 SubLinks 组合

实际核对 PostgreSQL **17.4** `src/backend/parser/analyze.c::transformValuesClause`
约1480/1592行，以及 `src/test/regress/sql/subselect.sql` 702/712/720的 VALUES 子查询组合。
采用 PG 合法行/列/输出描述和 coercion 装配；共同类型及实际表达式语义仍归 DuckDB。
固定 DuckDB **2.0.0** `src/planner/binder/tableref/bind_expressionlistref.cpp` 的
InsertBinder → MaxLogicalType → Normalize → PlanSubqueries 路径决定整列共同类型与 SubLinks 绑定。
适配是删除 Query21 的额外 schema-hint CAST，不移除真实用户 CAST，不另造类型推导或改执行/恢复权威；
源码证据不表示该阶段运行了上游测试。

## 复杂量化 owner 阶段承载

实际核对固定 DuckDB **2.0.0**
`src/planner/binder/query_node/plan_select_node.cpp::CreatePlan` 的 aggregate、HAVING、window、projection
构造顺序，采用同一内核的阶段语义，在传入 Binder 的 Parsed QueryNode 中组织承载层；
不自写阶段内计算、类型推导、去关联或三值逻辑，也不改变 Stage/Task/Attempt 权威。
源码依据不等于运行上游测试，不能从少量组合通过推断所有求值需求域已覆盖。

<a id="pg-native-query-split-open"></a>
## 历史测试边界与当前责任

2026-11-02 的固定报告 `runs/test-runner/20261102T084244Z-ac3e8d5b/report.json` 记录 11 个主入口中 10 个通过，聚合入口因 STRUCT 分组键能力拒绝失败；失败点之后的场景不算通过。此记录是旧制品的有界证据，不代表后续修复或当前 HEAD 的验收，也不保证本地运行目录仍存在。

测试拆分后的现行名称、夹具与断言所有权由[统一入口](../testing/runner.md#resident-专项的夹具与公共检查)维护。普通 GROUP BY、RANGE、RIGHT JOIN 及内部类型的有效合同分别由[物理计划设计](../design/physical-plan.md)、[Worker 设计](../design/worker.md)和[聚合参考](../reference/aggregation.md)维护；不从旧待办推导当前缺口。查询入口已收敛为 NativeQuery，已退役 BoundPlan 和旧 Hudi 二次派发不作为兼容执行路径。
