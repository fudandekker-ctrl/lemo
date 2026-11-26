# 算子扩展开发说明

权威职责与分布设计见[标准架构第 9 节](../design/distributed-execution.md#9-公共模块与核心抽象)。本文只记录当前代码扩展位置，不建立另一套架构。

## 当前调用链

PG Query → `frontend/pg/plan_adapter.c` / `frontend/pg_adapter.cpp` → owned NativeQuery → `native_planning/query.cpp` 的固定 DuckDB Binder/Planner/Optimizer → PhysicalPlan → PhysicalRDD → Stage/Task → NativeTaskFragment → Worker。源码归属见[模块参考](../reference/modules.md)，输入值见[查询协议](../reference/protocols/bound-plan.md)。

## 新增一个算子的最小路径

| 层 | 修改位置 | 必须核对的合同 |
|---|---|---|
| owned 查询 | `plan/native_query.hpp`、`modules/query/plan/src/native_values.cpp` | 查询作用域、字段身份、表达式、类型与有界编解码 |
| PG 适配 | `modules/frontend/postgres/src/pg/plan_adapter.c`、`modules/frontend/postgres/src/pg_adapter.cpp` | 已绑定 PG 语义、权限、参数及缓存描述 |
| 原生关系 | `modules/query/native_planning/src/query/query.cpp` | 固定 DuckDB 查询构造及 Binder/Planner/Optimizer 行为 |
| 分布式物理计划 | `modules/query/native_planning/src/query/physical.cpp`、`physical_{aggregate,range,closed}.cpp`、`modules/query/plan/include/lemo/plan/physical_nodes.hpp` | 输入要求、输出保证、完整计算域和物理节点校验 |
| 分区与计算绑定 | `modules/distributed/master/src/planning/physical_rdd.cpp`、`physical_stages.cpp` | 固定来源覆盖、依赖、Exchange 与物理端口 |
| Region、编译与 Task 展开 | `modules/distributed/master/src/planning/physical_regions.cpp`、`physical_fragment.cpp` | 编码前确定组合边界、核对原生返回合同、最终任务及追踪映射 |
| 任务内执行 | `modules/distributed/worker/src/fragment_execution.cpp`、`modules/query/native_planning/src/fragment/task.cpp` | 固定输入绑定、原生执行及完整输出合同 |

扩展前检查现有调用链、数据结构、不变量和测试，再读取固定上游源码与测试。必要属性准备和正确性校验独立于可选优化；Worker 不选择全局分布或改变输入域。版本与能力门禁由[Task 协议](../reference/protocols/task.md)维护。

## 原生能力选路前置

扩展前先查[固定DuckDB类型与计算机制](../work-items/duckdb-type-compute-source-review.md)：已有LogicalType、函数bind/CAST、table function、OptimizerExtension及LogicalExtensionOperator各有适用范围。类型登记基于已有LogicalType，不能自动增加新PhysicalType；直接构造Bound表达式也不意味着会重新执行完整SQL binder。先确定该能力的原生入口，再沿本页接通公共契约与PG/master/Worker；接口不足才评估源码扩展。语义目标以[标准契约](../design/README.md#type-computation-contract)为准，

## 登记普通标量函数

公开名称与元数门禁见 `modules/query/plan/include/lemo/plan/native_scalar.hpp`，PG 适配与原生构造分别归 frontend 和 native_planning。参数类型由固定 Binder 与现有兼容校验确定。新增签名须核对 NULL、错误、权限和缓存语义，并覆盖实际片段执行；函数扩展通常不涉及调度、Shuffle 或恢复状态机。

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

当前分布和算子语义见[参考](../reference/sql-semantics.md)，最低版本/外壳见[协议](../reference/protocols/task.md)。

## 验证和文档更新

按[测试规则](../testing/README.md)预览注册和标签，迭代运行受影响场景；最终代码、文档和环境准备好后进行一次范围匹配的验收。覆盖 NULL/空/重复、Describe/参数/权限、错误分支、真实多分区及相关恢复；空结果不能替代非空语义证明。

能力变化更新能力矩阵，契约变化更新设计/参考，操作变化更新指南；实际制品与结果写入工作项，其余入口引用，避免重新追加版本流水账。
