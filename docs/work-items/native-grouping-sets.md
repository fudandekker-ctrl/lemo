# Native grouping sets (M2)

## Implementation contract

PG remains the frontend: analyzed grouping clauses are expanded to ordered grouping sets of zero-based positions in the block's group expression list. Native Query v14/custom body v6 owns these values. An empty outer list means ordinary GROUP BY; `[[]]` means an explicit empty grouping set. Repeated outer sets are retained. GROUPING arguments preserve their order and repetitions in `__cspark_native_grouping` children.

The native builder copies these sets into DuckDB `GroupByNode`. It constructs `OperatorExpression(GROUPING_FUNCTION)` and an INTEGER cast for the PG result type. DuckDB's Binder validates membership in the group expressions, and owns the bitmap and aggregate semantics. A normal scalar FunctionExpression named grouping would bypass DuckDB's actual parser/Binder entry point and is deliberately not used.

The distributed compiler now defaults to shared-input independent aggregate branches, preserving set occurrences and synthetic NULLs before ordinary PP preparation; [optimizer policy](../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式) owns the algorithm and independent switches. Each branch acquires its own proven aggregate distribution. With that optional policy disabled, residual grouping sets retain the original complete Single/Gather or kernel-selected state cascade. No Task protocol changes are required.

## 当前本地验证（2026-11-03）

分布式默认策略、保守开关及开源适配差异归[优化器策略](../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。本轮无 SQL/表名特例，无 Worker wire 或状态权威变更。新增真实双 Worker 场景覆盖重复/空集合、实际 NULL、空输入、GROUPING、DISTINCT/FILTER/HAVING、Join 上 IN/NOT IN 含 NULL 及两项开关组合；保守 kernel/state 冻结反例通过显式关闭新策略继续验证。

最终原生范围报告 `runs/test-runner/20261102T165946Z-9ae244d5/report.json`：31 个主工程测试通过，documentation 6 项通过、0 错误/0 review hints。最终本地双 Worker、SF0.01、AQE-on TPC-DS 99 报告 `runs/tpcds-local-0a0qv13y/observation/report.json`：99/99 成功，90 ordered_equal、9 bag_equal；统一入口报告 `runs/test-runner/20261102T170144Z-cc98e7de/report.json` 通过，未改变原查询时限。

同一二进制、同一 SF0.01 数据的 Q18 单次配置对照：保守开关（distributed-grouping-sets=off,in-clause=on）请求 3.188 秒、17 Stage/30 Task；默认请求 1.753 秒、14 Stage/18 Task，两者均 ordered_equal。合成 NULL 等语义由上述 oracle 与聚焦矩阵验证；这是本地小规模观测，不是稳定性能基准或远端 SF10 结果。未执行上游测试，未验证万节点、HA、内存极限或远端吞吐。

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

The retired raw-stage fixture is no longer a current verification entry. Grouping input and state contracts are maintained in `tests/native_planning/grouping_input_contracts.hpp` and `private_state_contracts.hpp`, called by `native_physical_pipeline`; ordinary/grouping-set result scenarios and independent fragment restoration are checked through the production physical compiler. The old fixture's v14 codec and direct Stage-count assertions are not current capability requirements.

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
