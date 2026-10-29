# Native grouping sets (M2)

## Implementation contract

PG remains the frontend: analyzed grouping clauses are expanded to ordered grouping sets of zero-based positions in the block's group expression list. Native Query v14/custom body v6 owns these values. An empty outer list means ordinary GROUP BY; `[[]]` means an explicit empty grouping set. Repeated outer sets are retained. GROUPING arguments preserve their order and repetitions in `__cspark_native_grouping` children.

The native builder copies these sets into DuckDB `GroupByNode`. It constructs `OperatorExpression(GROUPING_FUNCTION)` and an INTEGER cast for the PG result type. DuckDB's Binder validates membership in the group expressions, and owns the bitmap and aggregate semantics. A normal scalar FunctionExpression named grouping would bypass DuckDB's actual parser/Binder entry point and is deliberately not used.

Multiple grouping sets, GROUPING functions, and a single incomplete grouping set do not acquire an ordinary hash-group distribution proof. Existing lowering supplies complete Single/Gather inputs; existing partial-state eligibility rejects these cases. A single complete ordinary grouping set can retain its existing proof. The worker already serializes LogicalAggregate grouping sets/functions, so this change requires no new Task protocol.

## Inspected upstream evidence and adaptation

DuckDB v2.0.0 source archive SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`:

- `src/include/duckdb/parser/group_by_node.hpp`: GroupingSet is a set of ProjectionIndex; the outer vector preserves duplicate sets.
- `src/parser/peg/transformer/transform_expression.cpp`: grouping syntax constructs the GROUPING_FUNCTION operator.
- `src/planner/expression_binder/base_select_binder.cpp`, BindGroupingFunction: matches each argument against group expressions, preserves repeated arguments, registers grouping_functions and returns BIGINT.
- `src/execution/physical_plan/plan_aggregate.cpp`: local partitioned/perfect hash selection excludes multiple sets and grouping functions.
- `src/execution/operator/aggregate/physical_hash_aggregate.cpp`: ordinary groups synthesize a full grouping set; explicit grouping sets remain separate.
- `src/execution/radix_partitioned_hashtable.cpp`: missing group positions set bitmap bits, from most significant to least significant argument; actual SQL NULL does not determine the bitmap.
- `test/sql/aggregate/grouping_sets/grouping.test`: ordinary grouping, cube masks, NULL keys and repeated GROUPING arguments.
- `test/sql/aggregate/grouping_sets/multiple_empty_grouping_sets.test`: repeated empty sets preserve repeated global rows.
- `src/optimizer/grouping_sets_optimizer.cpp` was inspected for its native cascade/CTE/set-operation structure; the distributed implementation consumes the actual optimized graph, without assuming a fixed stage count.

Spark v4.0.1 `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala`, ResolveGroupingAnalytics/constructExpand/replaceGroupingFunc, was inspected at the official tag. Spark introduces Expand, widens omitted grouping attributes to nullable, and computes grouping bits from its grouping id. We retain that semantic boundary (frontend values, shared binding, physical domain proof), but reuse DuckDB native grouping sets instead of adding Spark Expand to the Task-local execution vocabulary. Spark source was a design reference; its implementation was not transplanted.

## Verification scope

`tests/native_planning/fragment_test.cpp::grouping_sets_contracts` adds raw native round trips for ordinary groups, GROUPING SETS, ROLLUP, CUBE, actual NULL keys, and repeated empty sets over empty input. It also checks owned v14 codec preservation, ordinary GROUPING without explicit sets, absence of unproved partial aggregate states, and every compiled fragment's output types after independent receiver restoration. Complete DAG/network and PG frontend cases are maintained by the integration owner.

This work item records implementation and source inspection. Execution evidence is recorded below; source inspection is not runtime acceptance.


## 集成与验证

基线 `2e07508`。PG17.4 `expand_grouping_sets`按Query语法展开并保留重复集合，
GROUP BY DISTINCT沿现有上游去重规则；新信封v14/custom6与旧版本隔离。
root实际核对DuckDB2 `serialize_logical_operator.cpp` 266起：LogicalAggregate codec属性205保存grouping_sets、
206保存grouping_functions、203保存groupings_index，旧Worker白名单已接受LogicalAggregate；无需新Task能力。

选定native_fragment、native_fragment_network、pg_adapter、bound_plan、pg_native_query、typed_execution、module_boundaries。
新增网络13例及PG13例、参数、INTEGER Describe和缓存ACL；重复/空集合、实际NULL与合成NULL、
位序/普通GROUPING=0、聚合及窗口/集合组合和输出丢失重算按真实优化图验证。
准备报告 `runs/test-runner/20261029T164737Z-dc3975ea/report.json` 编译/注册通过。
首次七项报告 `runs/test-runner/20261029T164820Z-1d4d0211/report.json` 六项通过，
PG混合ROLLUP/DISTINCT FILTER SUM/HAVING/TopN暴露内部HUGEINT切分失败。
修复各候选边界在移动子树前的公共Exchange类型预检，内部类型保留到完整原生区域最终CAST。
受影响四项报告 `runs/test-runner/20261029T165315Z-7c4df631/report.json` 中PG、网络、模块边界通过；
片段测试的历史统计精确字符串断言失败。
诊断 `runs/test-runner/20261029T165632Z-19544f72/report.json` 确认
`stddev_pop(DISTINCT v::DOUBLE)` 实际12.47219128924647、参考12.472191289246473。
固定DuckDB `stddev.hpp::STDDevBaseOperation` 使用Welford在线累积与浮点combine；
独立去重计划无逐位累积顺序合同。测试仅对单行DOUBLE允许8倍machine epsilon的相对/绝对界限，
行形状、NULL、整数与布尔仍精确，生产统计算法不变。
最终片段报告 `runs/test-runner/20261029T165714Z-39b97f47/report.json` 通过；
七项所选行为证据现已齐备，不据此宣称整仓回归。
未跑上游回归，不作生产容量/HA/spill结论；默认入口和main合并仍等待整体验收。

## Wider aggregate intermediates at distributed cuts

The first integration run exposed a real production planning failure in ROLLUP plus DISTINCT/FILTER SUM, standard deviation, HAVING and Top-N: an optimizer-created boundary exposed HUGEINT before the public BIGINT cast. DuckDB v2.0.0 `extension/core_functions/aggregate/distributive/sum.cpp`, GetSumAggregateNoOverflow, was inspected: INTEGER/BIGINT input legitimately returns HUGEINT. The grouping-set optimizer constructs aggregate branches/CTEs/UNION with these native return types. Narrowing that intermediate would change native overflow and aggregate semantics.

Actual CTE producer, UNION, unary composition, aggregate input and ordered cut candidates now preflight the existing public Exchange schema mapping before moving their subtrees. If a candidate cannot be represented, the enclosing complete native region is retained over Gather inputs, with its final public casts intact. Other validation errors still propagate. The public type enum and worker protocol are unchanged. The grouping fragment fixture adds the mixed query and restores every resulting stage independently. Test execution is delegated to the integration owner.
