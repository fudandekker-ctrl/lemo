# 算子扩展开发说明

权威职责与分布设计见[标准架构第 9 节](../design/distributed-execution.md#9-公共模块与核心抽象)。本文只记录当前代码扩展位置，不建立另一套架构。

## 当前实现与长线演进

本文描述现有 BoundPlan owned 关系语义（未降低描述使用 v7）与 LocalPlan 的扩展位置，不把这种复用永久固定为逻辑/物理计划的最终分层。C++ Spark 的计划/规则/属性、converter 基础及 AQE 演进以[标准设计](../design/README.md#plan-evolution)为准；不切换到 JVM Catalyst/Spark，不增加并行调度链。新增表达式沿现有公共规则，新增关系/分布/求值语义在已授权范围内参照固定源码实现并版本化验证；真实架构冲突才先讨论。

## 当前调用链

PG Plan → `frontend/pg/plan_adapter.c` 的纯 C 绑定描述 → `frontend/pg_operator_graph.cpp` 的 owned BoundPlan → master 必须语义降低与严格可执行图校验 → 可选 RBO/CBO 与 Dataset 构造 → 既有 RDD/Exchange/Stage/Task → `worker/local_plan.cpp` 的 DuckDB 原生逻辑节点。具体入口见[模块归属](../reference/modules.md)；BoundPlan 外层和内嵌 LocalPlan 版本分别维护。

公共图只包含逻辑来源名称、Schema、固定 snapshot 和类型化节点。PG OID、OUTER/INNER slot、源文件路径、Attempt 和 Worker 位置不进入前端公共图。PG slot 在 adapter 内转换为直接子节点序号和稳定字段 ID；每层投影重新声明输出 Schema，避免跨层表达式签名或列名猜测。聚合输出中的非聚合 child slot 若被 PG 从分组键中消去，则保留为附加键，以表达 PG 已证明的常量/函数依赖值，不依赖任选一行的隐含行为。

## 新增一个算子的最小路径

| 层 | 修改位置 | 必须声明的内容 |
|---|---|---|
| 公共语义 | `include/cspark/protocol/local_plan.hpp`、`src/protocol/local_plan.cpp` | 节点参数、输入元数、输出 Schema、类型/NULL 规则；`operator_contract` 声明 Source/Partition/Keyed/Global 作用域，未知节点拒绝 |
| 持久协议 | `src/protocol/local_plan_codec.cpp` | 有界编码/解码及版本；保持旧格式含义，不能让旧版本接受新参数 |
| SQL 适配 | `src/frontend/pg/plan_adapter.c`、`src/frontend/pg_operator_graph.cpp` | 支持的 PG 结构转自有语义；缓存稳定描述与每次执行值分开；没有 SQL 字符串执行回退 |
| 必须语义降低 | `src/master/planning/` 的 `*_semantics`、`*_lowering` 等既有拥有者 | 新的未降低语义先在 master 完成必需转换及严格图校验，不将通用关系改写放回 PG adapter；模块明细见模块参考 |
| 分布要求 | `src/master/planning/relational.cpp`、`rdd.cpp` 及现有 bound-plan 入口 | Partition 算子走公共默认路径；Keyed 算子明确完整组/匹配对归属；Global 算子自动请求 Gather，单分区父节点可保留窄依赖 |
| 原生计算 | `src/worker/local_plan.cpp` | 只绑定 Task 输入并创建 DuckDB 逻辑节点；不选 Worker、不调整 Exchange/全局分区 |
| 验证 | 现有 protocol/frontend/master/worker 和相关 resident/运行中依赖恢复测试 | wire roundtrip、非法元数/类型/计算域、NULL/空/重复、真实多进程结果、所需恢复/预算场景 |

普通新单输入算子无需改 QueryService、调度器、RPC 服务、Attempt 选择、输出发布或恢复状态机。新全局算子继承作用域校验；新的键分布语义仍必须明确实现和验证，不能用一个注册项声称任意算子自动支持。新增表达式则还需扩展公共表达式类型规则及 Worker 绑定，不能仅增加 PG 识别分支。

## 原生能力选路前置

扩展前先查[固定DuckDB类型与计算机制](../work-items/duckdb-type-compute-source-review.md)：已有LogicalType、函数bind/CAST、table function、OptimizerExtension及LogicalExtensionOperator各有适用范围。类型登记基于已有LogicalType，不能自动增加新PhysicalType；直接构造Bound表达式也不意味着会重新执行完整SQL binder。先确定该能力的原生入口，再沿本页接通公共契约与PG/master/Worker；接口不足才评估源码扩展。语义目标以[标准契约](../design/README.md#type-computation-contract)为准，本文历史增量不自动改变既有兼容行为。

## 登记普通标量函数

普通函数走 ExpressionKind::Scalar，不为每个函数新增 wire 枚举。在 common 的 ScalarContract 表登记名称、参数个数、语义类别和原生绑定名；scalar_expression 负责公共推导，协议校验、PG converter 推导/实际适配复用它。PG C adapter 只识别受控 pg_catalog 形状、导出纯 C 参数；Worker 通过白名单绑定原生函数。需要语义适配的函数在 Worker 明确处理，例如 SQL SUBSTRING 区间与 LIKE 转义，不依赖同名函数天然等价。新语义类别必须补类型/NULL 契约，禁止任意函数名透传。函数扩展不应改调度、Shuffle 或恢复状态机。


## 扩展时必须检查的边界

| 场景 | 必须保留的契约及原因 |
|---|---|
| 类型与 Describe | 分析阶段、缓存 Statement 描述、Portal 与执行复用同一推导；派生字段改型后重解 PG 运算符/函数重载 |
| Sort/Limit | SQL 排序与 PG 辅助物理 Sort 分开；隐藏排序字段保留到最终投影，分区 TopK 不能替代全局 LIMIT |
| Join | ON 与 post-Join Filter 分开，外连接常量子槽也须 NULL 扩宽；Hash 路由不能替代原键比较 |
| Semi/Anti | 验证重复行袋语义和残余谓词；固定 DuckDB 反例见[语义参考](../reference/sql-semantics.md#joins) |
| Aggregate | partial/merge 必须有真正可合并状态；隐藏聚合和溢出先验收，不能被 HAVING 掩盖 |
| Window | 保留全部 child 字段再追加结果；PG 排序等值 OID 不能用于猜方向，runCondition 不提前删去其他排名需要的行 |
| GroupingSets/集合 | 保留完整等价域、重复集合/行、NULL 与空总计；不能拿早期 Gather 实现当永久分布要求 |
| CTE/Empty | 共享生产者完整求值域、字段引用与单一生产者；空关系零输入，不伪造依赖 |
| 权限与失败求值 | 降低后仍检查原函数权限；FILTER/CASE/LIMIT 不提前求值或吞掉必须暴露的错误 |
| 版本与恢复 | 传播片段最低版本到所有构造入口；同时验持久图，不能只验证 PG 主路径 |

当前分布和算子语义见[参考](../reference/sql-semantics.md)，最低版本/外壳见[协议](../reference/protocols/task.md)。旧实例的具体源码、错误反例和验收引用保留在[历史扩展说明](../history/operator-extension-snapshot-2026-10-27.md)。

## 验证和文档更新

按[测试规则](../testing/README.md)预览注册和标签，迭代运行受影响场景；最终代码、文档和环境准备好后进行一次范围匹配的验收。覆盖 NULL/空/重复、Describe/参数/权限、错误分支、真实多分区及相关恢复；空结果不能替代非空语义证明。

能力变化更新能力矩阵，契约变化更新设计/参考，操作变化更新指南；实际制品与结果写入工作项，其余入口引用，避免重新追加版本流水账。
