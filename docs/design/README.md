# cspark 总体架构

本文定义系统目标、角色职责和跨模块不变量。详细设计细化这些契约；[源码归属](../reference/modules.md)、[当前能力](../development/capabilities.md)和[验证记录](../work-items/README.md)分别描述实现与证据。设计目标不代表已经实现。

## 目标与语义边界

cspark 面向批处理 OLAP SQL。PG 完成协议接入、会话、解析、绑定、权限、必要改写和初始规划；adapter 转换为自有 C++ 关系语义；C++ master 承担关系优化、分布式物理规划、调度、恢复和 AQE；Worker 内 DuckDB 完成任务局部优化与执行。

<a id="cpp-spark-target"></a>
### C++ Spark 迁移目标

沿固定 Spark 源码迁移所选范围的关系规划、分布式执行和调度机制，保留 Dataset/RDD/Stage/Task/Shuffle 及对应正确性约束。迁移不等于名称相似，也不承诺 Spark API、流处理、完整 PG 兼容或全部表格式功能。节点内向量化、局部物理实现和 spill 由 DuckDB 承担。

生产计算主体保持 C++ master/worker。既有 Java 表格式适配和显式 JVM oracle 各有独立边界，不引入 JVM Spark/Catalyst/JNI 生产执行链路。

<a id="architecture-change-policy"></a>
### 架构演进

普通算子、类型、函数及兼容 converter 扩展沿现有职责落实。真正违反职责或不变量的变更，应提供调用链、固定源码或复现证据、影响和最小兼容方案，再讨论。不能从当前 converter 的拒绝推断架构不可能支持，也不能由历史任务的临时范围推断永久限制。

## 角色和状态权威

| 角色/模块 | 拥有的职责 | 交接边界 |
|---|---|---|
| frontend / PG | 协议、会话、解析绑定、权限、初始规划、Portal 与结果返回 | 不执行业务表计算，不链接 DuckDB 或后端角色实现 |
| adapter | PG 描述到 owned 类型、字段、作用域及消费语义；PG 专属表示适配 | 通用关系改写向 master RBO 迁移；不选择全局 Join 顺序、分布策略或运行时调度 |
| master 规划 | 关系优化、物理属性、Dataset→RDD→Stage/Task、AQE 决策 | 不重新解析业务 SQL；不将 PG 本地算法固化为全局实现 |
| master 调度与协调 | 共享资源、依赖推进、Attempt 选择、恢复、Query 与结果生命周期 | 保持每项状态的唯一所有者，详见 master 设计 |
| Worker / DuckDB | 任务输入、局部优化执行、取消及候选输出发布 | 不修改全局输入域、Exchange、字段身份或输出契约 |
| Catalog | 对象身份、Schema、定位与元信息发布 | PG 目录是受控映射，不能成为业务元信息第二权威 |
| 内部 transaction | 内部表快照、提交、结果确认、恢复与回收 | 业务提交不由 PG 本地事务决定 |
| 外部表适配 | 固定原生读取、提交交接及结果确认 | Iceberg/Hudi 等保留各自原生权威 |
| Shuffle | 中间输出登记、数据访问、统计和释放 | 使用调度选中输出，不另选 Attempt |

角色不要求一一对应进程。基本部署为多个 frontend、一个 master 和多个 worker；Catalog、transaction 和内置 Shuffle 可按职责同进程组合。物理多机、HA 和容量需独立验证。

```mermaid
flowchart LR
    C[PG 客户端] --> F[frontend / PG]
    F --> A[语义 adapter]
    A --> M[C++ master]
    M --> W[Worker / DuckDB]
    F <--> CAT[Catalog 与表适配]
    M <--> CAT
    W <--> S[Shuffle / 持久存储]
```

<a id="plan-evolution"></a>
## 计划分层与执行主链路

**目标改造（部分实现）：** 用户确认优先复用 DuckDB 规划内核，只为分布式计算补充必要机制。
PG Query 接入、adapter、原生计划切分、BoundPlan 演进和实施门槛见
[DuckDB 规划复用方案](duckdb-distributed-planning.md)。以下为当前链路；
新方案已有可选的原生 Query/自动 Stage 首片，见[PG 原生入口](frontend.md#原生-query-入口)；
默认入口仍使用以下链路，不表示整体迁移完成。

```text
PG Query/Plan → owned 关系语义 → C++ 关系优化和物理策略
  → Dataset / RDD / Exchange → Stage / Task / LocalPlan
  → Worker 原生绑定 → DuckDB 局部优化与执行
```

关系语义、分布式实现和任务片段是职责层次，不要求复制多套 AST 或另建优化器。沿 BoundPlan、Dataset/RDD 和 LocalPlan 演进；当前结构与目标差距见[数据分层](data-description.md)及[实现参考](../reference/protocols/execution-plan.md)。

PG 初始 PlannedStmt/Plan 是既定交接入口。adapter 可读取 Query 的绑定与作用域辅助还原语义；SQL 要求的排序、LIMIT、NULL、重复行及求值边界必须保留。PG 辅助 Sort 和本地 Join 算法不自动成为 master 的实现义务。

去关联等通用关系改写归 master 关系规划；adapter 保留相关绑定、词法共享身份及消费边界。BoundPlan v7 表达尚未降低的子查询、聚合、去重、切片及 ProjectSet 语义；master 在可选规则之前完成必须的语义降低，再校验严格可执行图。旧 v6 保存计划仍按旧合同读取。迁移不能扩大 PG 业务 Executor 职责，不能以第三条长期后备路径代替已有路径退出。实现与验证状态见[迁移记录](../work-items/adapter-semantic-migration.md)。

<a id="type-computation-contract"></a>
## 数据与计算语义

公共计划拥有稳定表/字段身份、Schema、类型、NULL 性、固定来源和必要的求值边界，不跨服务传递 PG OID、指针或 DuckDB 对象布局。固定 DuckDB 是类型与任务内计算的默认语义基准；已采用的 PG 行为和兼容例外须显式登记，不能静默切换结果。

Join、分组、排序和 Shuffle 必须保持同一值域与等价类；Hash 碰撞不能代替实际语义比较。聚合状态与最终标量分开，均值、方差等不能直接相加。cspark 关系改写保留显式兼容求值边界；任务内普通求值、裁剪和计算错误由固定 DuckDB 负责，不为可失败表达式强加中间物化。详见[类型设计](types.md)、[语义参考](../reference/sql-semantics.md)及[差异清单](../reference/type-semantics-differences.md)。

## 固定读取、输出与恢复

读取上下文在一次执行内固定；重试和恢复不能追随新表头。内部事务表、外部事务表和普通文件表保持不同权威与保证，普通来源不因接入而获得事务能力。

物理 Task 与 Attempt 分开。仅完整验收且选中的 Attempt 能贡献输出；迟到、失效、旧轮次和旧 Worker 注册的事件不能覆盖当前结果。通信超时表示结果未知，不能当作未执行或已终止。

AQE 只依据当前有效物化结果调整未执行部分，保留身份、完整计算域、Schema 和已选输出权威。修订在查询内存中校验并安装后才激活新任务；当前不支持 master 重启后的查询恢复，观测信息不能授权结果复用。激活多对象状态不具备已证明的原子安装保证，异常围栏见[master 设计](master.md)。

取消、业务发布、结果消费和资源释放分别表达。进入原生提交后的取消不等于回滚；结果未知必须核对。内部事务的详细规则见[事务设计](internal-transactions.md)。

## 详细设计与维护入口

| 主题 | 权威文档 |
|---|---|
| PG 与 adapter、Portal、权限和取消 | [frontend](frontend.md) |
| 字段、Dataset/RDD 与物理属性 | [数据描述与规划分层](data-description.md) |
| 调度、状态归属、恢复与 AQE | [master](master.md) |
| 节点内执行、资源和生命周期 | [Worker](worker.md) |
| Exchange、Stage、Shuffle 与物化绑定 | [分布式执行](distributed-execution.md) |
| 元信息、内外表权威与管理 | [元信息](metadata.md) |
| 类型、表达式和扩展 | [类型系统](types.md) |
| 内部快照、提交和回收 | [内部事务](internal-transactions.md) |

逐版本实施、旧方案、反例和测试结果保留在[工作项](../work-items/README.md)与[历史资料](../history/README.md)。整理前的[总体设计快照](../history/architecture-snapshot-2026-10-27.md)仅供追溯，不作为当前设计入口。
