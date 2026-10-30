# 原生查询组合：派生查询、CTE、DISTINCT 与 UNION

基线 `f88917a`。本批沿完整 DuckDB QueryNode 绑定/优化和原 Stage/Task 路线，
扩展组合能力；不把派生查询或 NOT MATERIALIZED CTE 先强制落为独立计算边界，
避免提前求值被裁掉的可失败表达式。原生开关默认关闭，不引入失败后旧路径重试。

## 输入与原生构造

Native Query v9 的 owned block DAG 保存 SELECT 局部输入/Join/表达式/聚合/排序、
UNION ALL/UNION DISTINCT 的二元分支，以及共享物化生产者身份。真实基础来源全局固定，
SELECT 内字段引用仅使用本层局部端口；派生查询通过 SubqueryRef 构造。UNION 两分支按
PG 协商的输出类型显式 CAST，再交 DuckDB Binder，不靠 DuckDB 猜测 PG 输出签名。
排序/切片在各自 block 保留。查询构造深度最多 64，展开节点最多 100000。

必须物化的 CTE block 使用查询内唯一名称和 CommonTableExpressionInfo 的 ALWAYS，
引用绑定同一原生生产者；普通派生/非物化引用仍由原生优化器决定内联/裁列/谓词移动。
不重新解析生成 SQL，不传 PG 指针或 DuckDB 内存布局作为跨服务值协议。

## 分布式切分与能力门槛

`lower_native_query` 现在递归识别嵌套聚合、排序/切片、DISTINCT 和 UNION。
普通 Join 子树仍沿两侧 Hash Exchange 分布式执行。DISTINCT/UNION 的孩子各自降低并固定
完整出口次序，然后用不同 Gather 输入接回单 Task，保留原生去重/多分支袋语义。
这不是分布式多键去重或 Spark UnionRDD 的无 Gather 拼接优化；普通 DISTINCT 当前使用
完整输入域执行，不能把逐分区去重结果当作最终结果。

保留的 MATERIALIZED CTE 区域暂时整体交单 Task：每个真实来源先按文件形成扫描 Task，
各源完整 Gather 后运行保留的原生 CTE/CTERef 图，生产者在同一 Attempt 内共享。
这是保守的完整域执行，尚不是分布式共享 CTE 生产 Stage/多消费 Stage 优化；
没有改变 Attempt 选择、输出发布、恢复或调度权威。

原生片段格式 6 / Task 12 的 composition 能力仅允许 Single、空 Hash keys、无 Top-N 元数据。
实际原生图含 Union/Distinct/MaterializedCTE/CTERef 时推导该标志；Worker 恢复时重新推导
并与元数据逐项核对。旧格式不能借原生载荷夹带新图，反向伪造 composition 标志也拒绝。
state_codec 单独保留，不能因包装组合图丢失聚合状态解码要求。
嵌套排序/切片沿统一入口使用完整 Gather：移除 Local 候选包装、保留真正的全局 TopN，
清除仅允许终端的 Local/Global 配对元数据，不放宽旧终端校验。
公共编译出口按实际图识别仅 Projection 前缀的终端 Order/TopN/Limit，优先交给既有
`lower_native_order`，不因前端组合版本升级而把顶层排序误作 derived 排序降级。
Filter/partial 前缀仍沿组合降低路径；WITH TIES 的排名/过滤完整域不产生局部候选。
本次是路由修正，沿用 [既有 TopN 上游证据及合同](native-local-topn.md)，
未新增局部排序算法或放宽终端配对校验。新增 raw 公共出口终端/嵌套/TopN-off 形状回归；验证由主批次登记。

## 实际阅读的固定上游与采用差异

DuckDB **2.0.0** 归档 `/Users/dekker/code/ai/cspark/.deps/duckdb/v2.0.0-source.tar.gz`，
SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `plan_setop.cpp::Binder::CreatePlan/CastLogicalOperatorToTypes`：按输出位置协调分支类型，
  原生 LogicalSetOperation 具有独立输出绑定；保留 UNION ALL 与 UNION 的区别。
- `plan_distinct.cpp::PhysicalPlanGenerator::CreatePlan`：按 distinct_targets 建完整分组，
  输出投影恢复字段次序；当前使用原生 DISTINCT，不混入 DISTINCT ON 首行语义。
- `logical_set_operation.hpp`、`logical_distinct.hpp`、`logical_cte.hpp`、`logical_cteref.hpp`、
  QueryNode/SetOperationNode/SubqueryRef/CommonTableExpressionInfo 的实际接口与 codec 声明。
- `plan_cte.cpp::PhysicalPlanGenerator::CreatePlan`：一个共享 working table/交换生产者和多个
  CTE scan；物化/消费在同一 DuckDB 执行图内保持生产者身份，正常消费结束和停止行为由 DuckDB 管理。
- `logical_materialized_cte.cpp` 的生产者/消费引用身份；主 agent 另读 `cte_inlining.cpp` 对
  ALWAYS/NEVER、side effects、Limit 的内联门禁。
- `test/sql/aggregate/distinct/test_distinct.test`：重复值、表达式、分组后 DISTINCT；
  `test/sql/cte/materialized/materialized_cte_modifiers.test` 与
  `annotated_and_auto_materialized.test`：物化 CTE 与 TopN、UNION 输入/混合定义的组合。

Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：
`basicPhysicalOperators.scala::UnionExec` 保留分支袋次数、nullable 为所有分支 OR，并通过
RDD union 拼接；`Optimizer.scala::ReplaceDistinctWithAggregate` 按全部输出字段分组去重。
本批采用袋语义/完整去重域约束，当前 Gather 实现与其无集中拼接的运行方式有明确差异。
未引入 JVM，不把这次阅读表述为目标 Spark 4.0.1 完整迁移。

PG **17.4** override `91a68f1e` 实际阅读 `parse_cte.c::transformWithClause` 105–157 的词法命名空间、
定义去重与引用计数，以及 `analyzeCTETargetList` 570–641 的可见输出位置/别名/类型/typmod；
`subselect.c` 901–950 的默认单引用内联、多引用物化、Always/Never 规则；`regress/sql/union.sql`
开头 60 行的袋/集合和公共类型，及 `with.sql` 的 MATERIALIZED 示例。适配器导出局部 slot 与全局基础
来源，规划与每个 Portal 都递归复查各 scope 权限，缓存 `_4` 保存全部基础绑定及原始 Query。
不从 PG 物理 Plan 还原这些组合语义，也不在 adapter 做全局优化。

网络 agent 另读固定 DuckDB 的 `test_union_order.test`、`test_union_type_cast.test`、
`test_materialized_cte.test` 与 `materialized_cte_mixed_fanout.test_slow`，以及 Spark
`DataFrameSetOperationsSuite` 的 NULL/去重案例。生产者失败唤醒、混合 fanout、LIMIT 取消
仅作源码语义参照，不声称本批迁移这些分布式恢复机制。

本批未运行上游回归，未审计全部 spill、外部排序或生产故障恢复机制。

## 验证

编译合同覆盖派生聚合/局部排序切片后 Join、DISTINCT、UNION ALL/DISTINCT、共享物化 CTE；
并检验实际图与 composition 元数据的降级、反向伪造和非 Single 域拒绝。
网络与真实 PG 的组合场景、统一 runner 最终报告由主 agent 填写。
实现不代表多机容量、生产 HA 或全 SQL 能力已验证；本批随本记录本地提交、未推送。


## 当前明确边界

NUMERIC 输出继续要求固定 typmod；UNION 若 PG 未保存 typmod，当前仅在两分支的固定
DECIMAL 精度/标度完全一致时恢复公共签名，其余不猜类型，仍明确拒绝。
每层最多 32 个输入，整条载荷最多 128 个基础来源和 128 个查询块，受 wire/表达式预算约束；
这些上限不是已经完成的容量证明。纯常量分支可参与含业务来源的集合查询，完全不含映射业务来源的查询仍未开放。
递归/相关子查询、lateral、窗口、DISTINCT ON、INTERSECT/EXCEPT 与新聚合形式不由本批开放。


## 选定验收与首次结果

变更横跨 native Query v9、PG 缓存/权限、原生图切分和 Task12 能力交接；选中
native_fragment、native_fragment_network、pg_adapter、bound_plan、pg_native_query、typed_execution、
task_protocol、cluster_registry、worker_local_plan、module_boundaries 十项，统一入口先 --list
核对注册。原调度/Attempt/恢复机制未改，不追加全仓和其他表格式回归。
`runs/test-runner/20261029T114101Z-7e1c379d/report.json` prepare-only 构建/注册通过。

首轮 `runs/test-runner/20261029T114453Z-8e3750e6/report.json` 为 7/10：
前端三项、任务协议、Registry、Worker 局部执行和模块边界通过；native_fragment 暴露嵌套 Top-N
仍带最终结果候选元数据，被终端完整域合同拒绝；网络首个求值裁剪场景通过后，后续用例列别名
与声明 Schema 不一致触发编译签名拒绝；typed_execution 并发执行 90 秒超时，无断言失败结论。
不把超时归为通过，不修改原超时/数据/断言以求通过；后续将该项单独复验以区分并发影响。
嵌套 Top-N 修正保持原终端配对合同，取消非终端的局部候选优化并恢复完整 Gather，保留原排序切片。
后续结果待最终制品补齐。

所有构建和运行均用 `python3 scripts/run_tests.py`，只读固定依赖
`--duckdb-root /Users/dekker/code/ai/cspark/.deps/duckdb`
`--pg-deps /Users/dekker/code/ai/cspark/.deps/pg-test-20261028-91a68f1e`，
`--build-jobs 4`，并发验收 `--jobs 4`；超时项复验单独选择并使用 `--jobs 1`。
未执行上游回归或多机性能/生产 HA 验证。


网络新增 28 个组合场景（含派生表达式未使用/外层过滤的求值裁剪），PG 新增 26 个袋结果和
4 个有序结果场景，另覆盖 generic 参数、缓存、权限与拒绝边界。共享 CTE 检查同一恢复图中一个
LogicalMaterializedCTE 生产者及多个引用，并核对各原始文件恰好一次进入扫描域；不把结果相等
单独当作共享执行证据。Task11 Worker 拒绝用例只允许 inventory RPC，验证派发前门槛。
修正网络用例只补明确输出别名并增加用例编号/SQL 失败上下文，未放宽实际签名校验。

`runs/test-runner/20261029T115321Z-4250349c/report.json` 单独复验 typed_execution，
原 90 秒超时保持，63.65 秒通过；因此首次超时与并发环境有关，未复现产品断言错误。
除 native split 的嵌套 Top-N 和网络用例别名外，首轮通过七项的代码未再改变。
最终受影响三项复验报告为 `runs/test-runner/20261029T115511Z-8d8a2b44/report.json`，
3/3 通过；最终源码摘要（文档收尾前）`0d54b2f22321acdcd7700dab0af9232a9c64cd589e97c947a2563655dd3f5ca3`。
选定十项均已取得通过证据，但不将分轮范围验证表述为同一次全仓回归。

最终仅文档收尾，Markdown 本地目标及 `git diff --check` 通过。
实际环境为 macOS ARM64 本机 loopback，多机、容量和生产 HA 未验证；本批随本记录本地提交、未推送，
默认原生开关保持关闭。原顶层 Native Query v1..v8 的局部 Top-N 候选优化保持；
v9/嵌套排序目前保守使用完整 Gather，未开放非终端候选配对。
