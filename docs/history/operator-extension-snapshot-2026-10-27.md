# 算子扩展开发说明（整理前快照）

> 固定基线的历史过程与证据。早期限制、计划与“当前”仅适用于各自基线；现行入口见[文档导航](../README.md)。

权威职责与分布设计见[标准架构第 9 节](../design/distributed-execution.md#9-公共模块与核心抽象)。本文只记录当前代码扩展位置，不建立另一套架构。

## 当前实现与长线演进

本文描述现有 BoundPlan v4/v5与LocalPlan 的扩展位置，不把这种复用永久固定为逻辑/物理计划的最终分层。C++ Spark 的计划/规则/属性、converter 基础及 AQE 演进以[标准设计](../design/README.md#plan-evolution)为准；不切换到 JVM Catalyst/Spark，不增加并行调度链。新增表达式沿现有公共规则，新增关系/分布/求值语义在已授权范围内参照固定源码实现并版本化验证；真实架构冲突才先讨论。

## 当前调用链

PG Plan → `frontend/pg/plan_adapter.c` 的纯 C 算子描述 → `frontend/pg_operator_graph.cpp` 的 BoundPlan v4/v5 → `master/planning/bound_plan.cpp` 的 Dataset → 既有 RDD/Exchange/Stage/Task → `worker/local_plan.cpp` 的 DuckDB 原生逻辑节点。

公共图只包含逻辑来源名称、Schema、固定 snapshot 和类型化节点。PG OID、OUTER/INNER slot、源文件路径、Attempt 和 Worker 位置不进入前端公共图。PG slot 在 adapter 内转换为直接子节点序号和稳定字段 ID；每层投影重新声明输出 Schema，避免跨层表达式签名或列名猜测。聚合输出中的非聚合 child slot 若被 PG 从分组键中消去，则保留为附加键，以表达 PG 已证明的常量/函数依赖值，不依赖任选一行的隐含行为。

## 新增一个算子的最小路径

| 层 | 修改位置 | 必须声明的内容 |
|---|---|---|
| 公共语义 | `include/cspark/protocol/local_plan.hpp`、`src/protocol/local_plan.cpp` | 节点参数、输入元数、输出 Schema、类型/NULL 规则；`operator_contract` 声明 Source/Partition/Keyed/Global 作用域，未知节点拒绝 |
| 持久协议 | `src/protocol/local_plan_codec.cpp` | 有界编码/解码及版本；保持旧格式含义，不能让旧版本接受新参数 |
| SQL 适配 | `src/frontend/pg/plan_adapter.c`、`src/frontend/pg_operator_graph.cpp` | 支持的 PG 结构转自有语义；缓存稳定描述与每次执行值分开；没有 SQL 字符串执行回退 |
| 分布要求 | `src/master/planning/bound_plan.cpp` | Partition 算子走公共默认路径；Keyed 算子明确完整组/匹配对归属；Global 算子自动请求 Gather，单分区父节点可保留窄依赖 |
| 原生计算 | `src/worker/local_plan.cpp` | 只绑定 Task 输入并创建 DuckDB 逻辑节点；不选 Worker、不调整 Exchange/全局分区 |
| 验证 | 现有 protocol/frontend/master/worker 和 resident/recovery 测试 | wire roundtrip、非法元数/类型/计算域、NULL/空/重复、真实多进程结果、所需恢复/预算场景 |

普通新单输入算子无需改 QueryService、调度器、RPC 服务、Attempt 选择、输出发布或恢复状态机。新全局算子继承作用域校验；新的键分布语义仍必须明确实现和验证，不能用一个注册项声称任意算子自动支持。新增表达式则还需扩展公共表达式类型规则及 Worker 绑定，不能仅增加 PG 识别分支。

## Sort / Limit 扩展契约

Sort 的参数是带类型表达式、升降序和 NULLS FIRST/LAST；Limit 是可选 count 及 offset。LocalPlan v2 增加这些参数，v1 编码保留；正常 PG 使用 BoundPlan v4 包含该图，旧 BoundPlan v1/v2/v3 继续读取。新版本必须使用匹配的 frontend/master/worker；未验证混合版本滚动升级。

Sort/Limit 的 Global 作用域在 Dataset/RDD 和保存的 ExecutionPlan（包括 task-specific 片段）校验，防止把每分区各取 N 行误认为全局 LIMIT。排序语义来自 SQL 的 sort-group 引用，保存到现有可复制的 PlannedStmt.externalBindings；PG 的物理 Sort 被当作投影，因为 MergeJoin/GroupAggregate 的隐含输入顺序不能约束 DuckDB 选择的算法。最终显式排序在 Limit 前执行，并保留隐藏排序字段，最终投影再删除 resjunk。

多来源 Join 复用二输入 InnerJoin 的组合，Hash 使用第一个跨输入等值键；全部等值及残余谓词由原生 Join 执行。多键分组按首个分组字段 Hash，保持完整分组后执行；普通多键聚合对已有可合并标量状态使用partial/merge，DISTINCT及complete-only状态保持完整组。v24对直接有限Sort→Limit先做分区LocalTopK候选，再Gather执行原全局排序/截断；组合键Hash优化、范围分布排序和一般TopN改写仍未实现。

表达式和类型的扩展入口：`common/expression.cpp` 集中推导及构造，`protocol/local_plan.cpp` 校验，`worker/local_plan.cpp` 原生绑定；未知表达式/算术操作明确拒绝。`TypeKind::Last` / `ExpressionKind::Last` 集中提供 wire 枚举上界，新增类型不需逐个修改读者硬编码数值。PG 窄 ABI 同时提供推导和计划转换入口，分析阶段和执行阶段复用同一规则；不能新增一套仅供 Describe 的类型公式。AVG 复用 SUM/COUNT 状态及普通 Project/CASE，不新增调度状态。旧直接计划的扩宽算术助手保持兼容，新 SQL 使用集中采用的 DuckDB 推导规则；差异见[独立记录](../reference/type-semantics-differences.md)。

验收证据及 TPC-DS 原始查询变化见[本轮记录](../work-items/operator-extension.md)。低成本扩展指依赖和状态复用，不代表插件热加载或任意 SQL 已兼容。

## 原生能力选路前置

扩展前先查[固定DuckDB类型与计算机制](../work-items/duckdb-type-compute-source-review.md)：已有LogicalType、函数bind/CAST、table function、OptimizerExtension及LogicalExtensionOperator各有适用范围。类型登记基于已有LogicalType，不能自动增加新PhysicalType；直接构造Bound表达式也不意味着会重新执行完整SQL binder。先确定该能力的原生入口，再沿本页接通公共契约与PG/master/Worker；接口不足才评估源码扩展。语义目标以[标准契约](../design/README.md#type-computation-contract)为准，本文历史增量不自动改变既有兼容行为。

## 登记普通标量函数

普通函数走 ExpressionKind::Scalar，不为每个函数新增 wire 枚举。在 common 的 ScalarContract 表登记名称、参数个数、语义类别和原生绑定名；scalar_expression 负责公共推导，协议校验、PG converter 推导/实际适配复用它。PG C adapter 只识别受控 pg_catalog 形状、导出纯 C 参数；Worker 通过白名单绑定原生函数。需要语义适配的函数在 Worker 明确处理，例如 SQL SUBSTRING 区间与 LIKE 转义，不依赖同名函数天然等价。新语义类别必须补类型/NULL 契约，禁止任意函数名透传。函数扩展不应改调度、Shuffle 或恢复状态机。

## STDDEV_SAMP / COUNT DISTINCT 实例

新增普通聚合同时完善公共枚举/参数、LocalPlan v3 codec/验证、PG 数值重解、C++ 状态身份、master 合并能力和 Worker 原生绑定。`supports_partial_merge` 当前只批准已实现标量合并的普通聚合；未实现可合并状态的新聚合在同一节点内触发Complete，先保证完整组，再考虑后续中心矩或 distinct 多阶段状态。`graph_builder` 和 StagePlanner 传播内嵌片段版本，不能漏掉非 PG 构造入口。Worker 出口明确投影公共列以承接 DuckDB 内部聚合裁剪。

现有 local_plan、typed_execution、typed_recovery 和 pg_resident 增补 wire、完整组、重复/NULL/空/单行、高精度去重、混合 AVG、Describe、失败重放/重算/预算；原始 TPC-DS 不改写。源码参照与实际最终验收见[完整组聚合](../work-items/architecture-evolution.md#complete-aggregates)。

## 无键连接与 AVG 的后续实例

LocalPlan v4 新 NestedLoopJoin/原生 Average 沿用 v3 编码布局；普通新增 kind 必须同步校验器、codec 上界、版本传播、master 选择、物理来源映射与 Worker 绑定。无键连接新增分布证明，但不放宽 InnerJoin 的等值键分布校验；在 RDD 与持久 Task 两端验证右 Broadcast，不能只相信 planner 的 reason。AQE 对新形状保守保持原图。DECIMAL AVG 作为完整组状态接入，不套同名标量 merge；原始 Q28 严格比较用于发现浮点换算顺序差异。本批不扩通用优化器，详细验证见[唯一记录](../work-items/architecture-evolution.md#nested-loop-slice)。

## 外连接、Anti 和日期实例

外连接扩展必须分开 ON 与 post-Join Filter，再推导 NULL 扩宽后的输出；不能把常量子槽当作可在匹配缺失后重算的值。除 enum/codec/master/Worker，还要更新源字段 Hash 属性证明、编译期来源关联及持久读取域校验。左侧保留与全外保留的分布要求不同；右广播不可直接用于全外未匹配右行。当前通过 LocalPlan v5 完成这些边界，未扩外连接 AQE 或分区 Hash 策略。

PG 的 LEFT ... IS NULL 可能已变成 ANTI/RIGHT_ANTI；按其行语义翻译，不要求 PG 保留 SQL 外形。固定 DuckDB RIGHT_ANTI 非等值算法缺口在原生子树内换向，不改变公共坐标。DATE±INTEGER 的公共类型推导、版本校验与实际计算必须同步，避免只在 Describe 猜类型。新增 `test_pg_resident.py --case outer-joins` 只执行相关集成及其既有前置用例，默认入口仍保留全部原断言；这不是 full CTest。证据与未覆盖项见[本批记录](../work-items/architecture-evolution.md#outer-join-slice)。

## 集合运算实例

LocalPlan v6 追加四种 INTERSECT/EXCEPT 语义，保留公共节点而由 Worker 原生后端实现局部算法。PG 17.4 flagged Append 仅属于初始物理描述，adapter 必须恢复语义左右、移除比较域中的 flag，不能把其排序/标记当作 cspark 集合定义。完整域先双 Gather；RDD/ExecutionPlan 对不完整读取明确拒绝。现有测试扩展版本/Schema、真实多分区 NULL/重复/双空、DECIMAL/DATE/text、持久计划 roundtrip，以及 `test_pg_resident.py --case set-operations`（原始权限/类型前置用例仍保留）。详见[实际交付](../work-items/architecture-evolution.md#set-operations-slice)。

## 整分区窗口实例

WindowAggregate 是单输入、保留全部 child 字段并追加聚合结果的节点，不能把分区键表达式当作输出表达式。WindowAggregate表示完整分区，累计与移动帧由对应窗口节点表达；新语义不复用普通 Aggregate 的收缩输出契约。公共聚合结果校验、Worker 函数绑定分别提取为真正有两个调用者的辅助函数。PG winref 仅在 adapter 完成关联，master 先 Gather，RDD/保存计划检查完整读取，新增形状不直接套旧 AQE。新增测试入口 `test_pg_resident.py --case window-aggregate`；原始 Q12 fixture 保持 manifest 摘要和来源类型，用非空合成行证明结果，不能只靠空结果验收。

## v8 窗口 AVG 与 ABS

复用 WindowAggregate + 既有 Average 原生绑定，不新增本地算子。旧 v7 窗口必须继续拒绝 Average；converter 在 AVG/ABS 出现时提升图版本，旧算子不能降级新图。ABS 沿统一 scalar_contract，数值/NULL 推导和可能报错属性共享；PG 派生字段改型后同步重解 ABS 重载。partial/merge 的新片段遍历嵌套表达式保留 ABS 的 v8 要求。测试覆盖窗口 AVG 数值类型/全 NULL/空/重复及 AVG-after-SUM、ABS 的类型/整数溢出、SUM(ABS)/按 ABS 分组与原始 Q63 非空 fixture。

## RANK 实例

v9 WindowRank 单独表达分区与排名顺序，复用现有窗口的完整域与字段前缀机制。PG WindowAgg 的 ordOperators 是等值，方向只能从排序属性恢复；不要猜 ASC。PG runCondition 的移除/延迟必须核对 planner 顶层条件并验证多个排名的 AND/OR 过滤，不能在第一个窗口删行。新增 `--case rank-window` 供开发，最终受影响窗口范围使用已有 `--case window-aggregate`，同时覆盖排名与旧聚合窗口。原始 Q49 fixture 保持 SQL 摘要与来源类型，非空三通道用例补 peer 跳号证明。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，显式移动ROWS已有v19契约，RANGE值偏移/GROUPS/EXCLUDE仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](../reference/sql-semantics.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。同spec排名与聚合由v18统一native Window承接，聚合移动ROWS由v19承接；NTILE/PERCENT_RANK、纯排名偏移、RANGE值偏移/GROUPS/EXCLUDE仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集及标量/受限关联子查询已在后续 v12—v15 接入，见标准设计 remaining-relational-contracts；显式MATERIALIZED共享根使用BoundPlan v5；扩展须保留生产者身份与完整输出边界。

## v12 分组集

GroupingSets 为单输入 Global 节点，显式集合索引/重复集合/空集合及 GROUPING 参数顺序通过 codec 传递；输出分组字段必须可空，GROUPING 内部 BIGINT 非空。完整 Gather 和持久计划完整域校验复用现有 Global 契约。PG Agg.chain 的键按 child slot 对齐，GroupingFunc.cols 也是 child slot。Worker 原生 LogicalAggregate 负责身份与空集语义；不对小计按首键 Hash，不套普通 partial/merge 或旧 AQE。
