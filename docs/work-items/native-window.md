# 原生窗口函数与完整分区计算域

基线 `951b708`。本批为原生 Query 接入 ROW_NUMBER、RANK、DENSE_RANK 及普通
COUNT/SUM/MIN/MAX/AVG 的 ROWS 窗口，沿 PG 绑定值、完整 DuckDB QueryNode 和现有
Stage/Task/Exchange 执行，不引入窗口状态的跨任务传递或新的调度/恢复权威。
默认原生开关保持关闭，未支持形状不转旧路径重试。

## 输入与原生表达式

Native Query v10 / `CSPARK_NATIVE_COMPOSITION 2` 增加块内 NativeQueryWindow 列表。
局部表达式使用受该版本约束的标量占位符 `__cspark_native_window`，integer 为一基调用索引；
它不是 Worker 标量函数。规划桥接从调用的参数、PARTITION BY、ORDER BY、方向/NULL 顺序和
边界构造 DuckDB WindowExpression，继续由 Binder 选择原生函数及返回类型。
不按 PG nominal NUMERIC 类型强制 CAST 窗口内部结果；外层显式 CAST 仍在原位置执行。

ROWS 边界包括 UNBOUNDED PRECEDING/FOLLOWING、CURRENT ROW、常量或每个 Portal 已绑定的
整数 PRECEDING/FOLLOWING。排名函数的计算不消费 frame，前端可规范化其无关 frame。
有排序聚合的默认 RANGE 不能静默改成 ROWS，本批明确拒绝；未排序的默认完整分区保留。
窗口 DISTINCT/FILTER、EXCLUDE、IGNORE NULLS、参数内 ORDER BY 及其他窗口函数未开放。

## 分布要求与切分

每个 LogicalWindow 的普通分区必须完整。同一节点所有调用的分区表达式必须等价，
且实际 PARTITION BY 存在可证明的直接、同型公共 Hash 键时，选择一个真实分区键分桶。
复合分区相等必然该键相等，其余键仍由 DuckDB 完整比较，不把 Hash 碰撞作为分区相等。
每个消费桶读取全部生产 Task 的对应桶，DuckDB 负责该桶内真正的分区、排序和 ROWS frame。
排序是节点内对完整窗口分区的排序，不承诺最终 SQL 行序。

无 PARTITION BY、无受支持键或其他未证明形状完整 Gather 到一个 Task；不能按源文件
或任意输入子集分别计算全局 row_number、排名、滑动窗口或整分区聚合。
原生格式 8 / Task14 的 window 位由实际 LogicalWindow 图推导，Worker 恢复时重验；
HashWindow(7) 只允许一个输入和一个真实键，不允许局部候选 TopN 或聚合状态 codec。
Single 是更强的完整域要求，保留的 CTE 等区域可同时有 composition 和 window 标志。
旧片段不能夹带 Window 图或伪造窗口分区键；旧 Worker 派发前拒绝 Task14。

不同分区规格的多个窗口不能共用未经证明的桶域。规划桥接将同一 LogicalWindow 按
PartitionsAreEquivalent 分组，使用 fresh table index 链接成多个 LogicalWindow，显式恢复原输出
次序，再仅重写父绑定。随后递归切分，前一窗口的结果作为后一窗口的输入。
这要求中间字段能由公共 Schema 表达；例如尚未外层 CAST 的 HUGEINT SUM 不能被强行暴露，
此时保留原多规格节点并完整 Gather，不新增 HUGEINT 公共类型或提前移动 CAST。

窗口可组合 Join、聚合、派生查询、CTE、窗口输出过滤及全局排序/切片。
窗口上层再做全局聚合时，现有切分可保留窗口与部分聚合的完整 Single 区域；
并非每个带 PARTITION BY 的嵌套窗口都保证 HashWindow，完整 Gather 是允许的更强计算域。
窗口前不增加任意局部 LIMIT 或 TopN 候选裁剪。窗口表达式的聚合 transition 可能报错，
不能只从子标量 CanThrow 推断总性；共享 CTE 生产者包含 LogicalWindow 时当前保守保留
原完整 CTE 区域，不强制提取为提前完整计算的共享 Stage。

## 实际阅读的固定上游与采用差异

DuckDB **2.0.0** 固定来源归档
`/Users/dekker/code/ai/cspark/.deps/duckdb/v2.0.0-source.tar.gz`，SHA256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `parser/expression/window_expression.hpp/.cpp`：窗口调用、分区/排序、ROWS/RANGE/GROUPS
  边界分开保存，WindowExpression 具有原生 codec 和函数类型识别。
- `planner/binder/expression/bind_window_expression.cpp`：参数、分区/排序及边界绑定，禁止
  嵌套/相关窗口，按原生聚合或窗口 catalog 绑定返回值；本批不复制该分析器。
- `planner/expression/bound_window_expression.cpp::PartitionsAreEquivalent/KeysAreCompatible`：
  分区按表达式集合等价，排序及表达式有独立比较合同；本批用此实际等价关系分组。
- `planner/operator/logical_window.hpp`：窗口输出包含原子输入和 window_index 下的调用结果。
  重分组时使用新 index 与显式出口投影，不把窗口结果位置当成稳定全局身份。
- `execution/physical_plan/plan_window.cpp::CreatePlan`：识别 streaming/partitioned/blocking
  路径，按实际分区及公共排序前缀组织物理窗口，最后恢复输出次序。节点内物理选择继续由 DuckDB 执行。
- `function/window/ranking_functions.hpp`：DENSE_RANK 的 catalog 名为 `dense_rank`，
  `rank_dense` 是其别名，片段白名单接纳这两个实际绑定名。
- `optimizer/topn_window_elimination.cpp::OptimizeInternal/TryCreateUnnestOperator`：
  row_number 结果过滤可变为 LIST 聚合及 UNNEST；当前分布切分器尚不接纳该图。
  master 在独占的内存规划数据库创建前，通过 DBConfig 关闭 TOP_N_WINDOW_ELIMINATION 和 WINDOW_SELF_JOIN，
  保留可证明完整分区的 LogicalWindow。`optimizer/window_self_join.cpp::CanOptimize/OptimizeInternal` 可将完整帧聚合窗口改为
  聚合与自连接，重复扫描输入；本阶段保留窗口完整分区合同，暂不采用该项改写。
  没有修改共享数据库配置，其他优化和 Worker 本地优化保留。
  `main/config.cpp::SetDisabledOptimizers` 与 `optimizer/optimizer.cpp::OptimizerDisabled` 为实际配置依据。
- `test/sql/window/test_rank.test`、`test_dense_rank.test`：跨 chunk/分区、并列排名和 NULL
  顺序；`test_window_rows.test` 的累计 MIN/MAX/SUM、前后边界以及窗口排序案例。

Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `sql/core/.../window/WindowExec.scala::requiredChildDistribution/requiredChildOrdering`：
  无分区 AllTuples，有分区 ClusteredDistribution，完整组按分区和排序键组织计算。
- 同文件对整个分区、增长、收缩和移动 frame 的说明：ROWS 按行位置而 RANGE 按排序值，不能混用。
- `DataFrameWindowFunctionsSuite` 的分区规格复用、窗口聚合与 rank 系列、ROWS 边界相关案例。

本批采用完整分区需求和顺序/边界约束，Hash 路由可以只选一个实际分区键，局部完整分区比较
及窗口内核仍由固定 DuckDB 执行。Spark 对 row_number 等要求 ORDER BY，而 PG/DuckDB 可接受
无排序形式，本批不导入该额外语法限制；无排序或排序不能唯一定位行时不承诺具体行号归属。
未迁入 JVM，不声称阅读了目标 Spark4.0.1 对应全部实现；未运行上游回归，也未全面审计窗口 spill、
并行取消或生产恢复行为。

## 验证范围

编译合同新增完整 HashWindow/Gather、不同规格分层、ROWS 聚合、窗口结果过滤、Join 后窗口、
窗口 CTE 的保守区域、真实图窗口位降级/错误 scope/错键拒绝，以及 v10 owned 查询构造。
最终范围选择为 native_fragment、native_fragment_network、pg_adapter、bound_plan、
pg_native_query、typed_execution、task_protocol、cluster_registry、worker_local_plan、module_boundaries。
首次报告 `runs/test-runner/20261029T125815Z-8d7747fa/report.json`：7/10 通过，
其余三项暴露 dense_rank 绑定名和窗口过滤 UNNEST 优化问题，属产品失败而非环境故障。
修复后仅补跑受影响的 native_fragment、native_fragment_network、pg_native_query，
报告 `runs/test-runner/20261029T145221Z-17b7db8f/report.json` 仍因只接纳排名别名而失败。
补齐 dense_rank/rank_dense 两种绑定名后，native_fragment 在
`runs/test-runner/20261029T145347Z-793955ff/report.json` 通过；其余两项见
`runs/test-runner/20261029T145401Z-39570e87/report.json` 继续暴露整分区窗口自连接改写与用例前提不符。
随后 `runs/test-runner/20261029T145527Z-1ce68d2a/report.json` 中 native_fragment 通过；
网络发现直接原生 SQL 的无排序默认完整 RANGE 帧校验缺项，PG 用例发现共享 CTE 的
Hash 判断不能依赖策略描述中的 Hash 字样。保留无排序默认整分区语义、改用 format8/scope7
实际合同断言后，补验报告 `runs/test-runner/20261029T145659Z-6ab3d68f/report.json` 中
native_fragment 与 native_fragment_network 通过（网络两 Worker、22 个窗口场景含丢输出修复）；
PG 仅剩嵌套全局聚合采用合法完整 Single 域而用例硬性要求 Hash 的断言失败。
按上文完整域边界修正预期后，仅补验 pg_native_query，报告
`runs/test-runner/20261029T145832Z-884a3abe/report.json`：窗口结果、参数和错误边界通过，
新增 ACL 角色缺少测试 coordinator 的 frontend-role 登记，属于用例环境配置缺项。
补齐显式测试角色后最终 PG 报告为 `runs/test-runner/20261029T145937Z-64122dbb/report.json`：通过（40.63 秒）。
十项选定检查至此均有通过证据：七项复用首次结果；原生规划/网络使用最终实现的
145659 报告，PG 使用最终测试角色配置的 145937 报告。未扩大至完整引擎回归。
文档本地链接检查与 git diff --check 通过。
实现不等于多机、容量或生产 HA 验证。本批已提交为 `e4b8e58`，未推送；后续帧扩展见[新记录](native-window-frames.md)。
