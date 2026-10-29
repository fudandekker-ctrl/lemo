# 原生全局排序与 LIMIT/OFFSET

## 范围和正确性边界

基线为本地提交 `46b13e1`。本批沿显式原生入口扩展单源、Join 和聚合之后的全局
ORDER BY、LIMIT/OFFSET；默认原生开关仍关闭，不引入运行失败后的跨路线重提。
固定来源、权限、Portal、Attempt 选择和恢复权威保持既有职责。

全局排序/切片不能通过在每个源 Task 排序、跳过 OFFSET 或截取 LIMIT 后直接拼接得到。
所选完整上游域必须在最终单一 Task 聚合：无 ORDER 的 LIMIT/OFFSET 只约束全局行数，
不承诺被选择行的任意固定顺序；带 ORDER 的结果保留多键方向、NULL 顺序和排序表达式身份。
有限 Top-N 的局部裁剪若启用，必须保留 `limit + offset` 个候选且局部 offset 为零，
末端仍执行全局排序和原 offset/limit；不满足资格或发生边界溢出时保守保留完整输入。
本条是正确性约束，是否实现局部候选裁剪以本记录最终实现段和实际源码为准。

## 新增网络验证

`tests/native_planning/network_test.cpp::ordered_stages` 使用三个固定 Parquet 文件，
混合 NULL 键、NULL payload、相同前置排序键以及跨文件交错的大小值。标签列提供唯一 tie-breaker，
因此带 ORDER 的测试可逐行对照 DuckDB 的确定结果，而不是只比较袋。

规划数据库在派发前销毁，执行计划做持久化往返后交给两个独立 Worker 进程。最终文件通过
没有 ORDER BY 的读取直接收集行序，与 DuckDB 同 SQL 的有序结果比较，避免在验收时重排实际结果
掩盖输出顺序问题。未指定 ORDER 的用例仅核对全局条数和对原输入的 `EXCEPT ALL` 子集关系，
不要求并行任务以任意固定先后完成。

十五个新增场景覆盖：

- 完整全局排序、多键 ASC/DESC 与 NULLS FIRST/LAST；
- OFFSET 后的有限 LIMIT，以及不投影排序键的输出裁剪；
- LIMIT 0、OFFSET 超过输入、LIMIT NULL、OFFSET NULL；
- 无 ORDER 的 LIMIT/OFFSET 必须作用于全局域，不能每文件独立计数；
- Join 后排序、分组聚合后排序、复用 Join 分组分布后的排序；
- typed-empty 来源；最终 Single Task Gather 必须完整读取全部上游生产者，缺失生产者应被计划校验拒绝。

没有修改已有 Join/聚合状态恢复、旧 Worker 能力拒绝或文件输出清理测试。
本批测试子 agent 只修改源码，未自行运行构建/测试，由主 agent 统一 runner 验证。

## 已读取的源码依据

网络测试子 agent 实际只读固定 DuckDB **2.0.0** 归档 `.deps/duckdb/v2.0.0-source.tar.gz`：

- `test/sql/order/test_limit.test`：常量 LIMIT、冗余 LIMIT、OFFSET、NULL/unbounded、负值与不合法表达式边界；
- `test/sql/order/top_n_nulls.test`：多键 NULLS FIRST 和 DESC NULLS LAST 的 Top-N 行序；
- `test/sql/order/top_n_limit_zero.test`：LIMIT 0 与 OFFSET 的空结果，以及重复执行 zero-sized Top-N 的故障回归。

这些测试作为输入与边界设计依据，未运行 DuckDB 上游测试。

lowering 子 agent 实际检查并交接的源码：

- 本地 Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`，
  `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala`：LocalLimitExec、
  GlobalLimitExec 的 AllTuples 输入分布，TakeOrderedAndProjectExec.doExecute 的局部候选、
  SinglePartitionShuffle 及末端 takeOrdered；`SortExec.requiredChildDistribution` 的全局 OrderedDistribution。
- `TakeOrderedAndProjectSuite.scala` 的有/无 project doExecute，用十个分区、两个排序键、
  `sortAnswers=false` 比较实际顺序。
- 固定 DuckDB **2.0.0** 的 `logical_top_n.hpp`、`logical_limit.hpp`、`logical_order.hpp` 的字段与
  GetColumnBindings；`optimizer/topn_optimizer.cpp` 对常量 limit/offset 的资格检查、Projection 重排及
  Order→TopN；`parser/result_modifier.hpp` 的 OrderByNode、LimitModifier、OrderModifier。

本批采用完整域全局切片与固定 DuckDB 排序，使用 Gather 代替 Spark Range 分区的全局排序。
已检查 Spark 局部 Top-N 的正确性约束，但本批不迁移其分布式局部候选裁剪：现有片段作用域与
Worker 能力门槛不能把带局部 Top-N 的片段当 RowLocal 发送，保守保持完整上游输入。
Worker 在最终单 Task 内仍可使用 DuckDB Top-N。未运行上游测试，也不声称完成 Spark 全部排序、
Top-N 或恢复机制迁移。PG 值合同具名源码证据见下文。

前端子 agent 实际检查固定 PostgreSQL **17.4** override `91a68f1e`：
`parse_clause.c::transformLimitClause` 的 bigint/var-free 绑定；`addTargetToSortList` 的 sortop 与
ASC/DESC 默认 NULL 顺序；`optimizer/util/tlist.c::get_sortgroupclause_expr` 的 resjunk 表达式；
`executor/nodeLimit.c::recompute_limits` 的 NULL offset/limit 与负值 SQLSTATE；
`regress/sql/limit.sql`、`prepare.sql` 的整数边界及参数用例。采用现有绑定/权限/缓存和值导出，
不调用业务 PG Executor，复杂 bounds 表达式与 WITH TIES 明确拒绝，未运行 PG 上游回归。

另由 lowering 子 agent 实际读取固定 DuckDB `planner/expression_binder/order_binder.cpp` 的
TryGetProjectionReference/Bind：顶层整数常量会被当作 ordinal。PG 已完成该语义解析，
故 master 仅为导出的常量排序表达式加同类型 Cast，防止外部参数值 0/1/NULL 被重新解释，
普通来源列和聚合表达式不改变。

本批最小后续局部候选方案需要显式 LocalTopN 片段合同、Worker 能力门槛，以及与末端全局
排序/切片配对的校验；不能把 TopN 当 RowLocal 或放宽 Single 允许多源分区独立输出最终结果。
当前完成全局语义，不以名称等同声称局部裁剪已交付。

新增 NULL LIMIT 单测复核时，lowering 子 agent 还读取固定 DuckDB
`planner/binder/query_node/bind_select_node.cpp::BindLimitValue`：NULL limit 绑定为 INT64_MAX，
NULL offset 为 0；`optimizer/limit_pushdown.cpp` 不保证消去这种无界切片。
因此只校验结果和完整输入域，不将一 Stage 的优化形态当成必要条件。

## 最终实现与验证

Native Query v5 / Native Values v4 已接入单/双源 ORDER BY、LIMIT/OFFSET，旧 v2/v3/v4 编码不变。
PG 隐藏排序键、方向/NULL 顺序和当前参数导出后由 DuckDB Binder/Optimizer 处理；
完整原生终端链在全域 Gather 后执行。未实现分区局部候选裁剪，未新增 Worker 协议或片段作用域。
隐藏键受既有中间 Schema 类型限制，未转换的 HUGEINT 不能跨 Exchange，须显式适配。

最终源码摘要（文档收尾前）：`86e4e42d7a0ff367dd61fe12e4b53d7690f3512253676302f9d01740085ed3a7`。
统一入口先 --list 核对 native_fragment、native_fragment_network、pg_adapter、bound_plan、
pg_native_query、typed_execution、module_boundaries 七项。
`runs/test-runner/20261029T100322Z-56327035/report.json` 构建/注册预检通过。

首轮 `runs/test-runner/20261029T100619Z-fcc89144/report.json` 六项通过；native_fragment
仅因新增断言错误要求无界切片必须消去为一 Stage 而失败。核对上述固定 DuckDB NULL limit
绑定源码后，只修正测试：允许一/两 Stage，但保留完整三文件覆盖和末端 Single/Gather 验证。
生产代码未修改。`runs/test-runner/20261029T100850Z-900b3471/report.json` 中 native_fragment
复验通过；其余六项代码和测试未受此次断言修正影响，复用首轮证据，没有重复运行。
七项均已取得通过证据，不声称最终制品一次七项全跑通过；未运行全仓或上游回归。

新增网络十五场景使用真实行序而非仅袋比较，并验证最终 Gather 覆盖；PG 专项补齐隐藏键、
多键 NULL 顺序、聚合/Join 终端排序、0/NULL/越界切片、generic plan、负值 SQLSTATE、
排序参数 0/1/NULL 不重新解释为序号、缓存关闭 GUC、CLI/Explain 和 WITH TIES 拒绝。
文档本地链接和 diff 检查通过。仅本机 loopback，不构成多主机、容量或生产 HA 证明。

用户要求的此前已验证改动已提交为 `46b13e1`，未推送。本排序/切片阶段尚未提交，默认原生开关仍关闭。

后续提交状态：全局排序/切片阶段已本地提交为 `c305e57`，未推送；局部裁剪的后续实现见[局部 Top-N](native-local-topn.md)。
