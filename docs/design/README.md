# cspark 标准架构设计

更新日期：2026-10-22。本文是总体架构的唯一维护入口，新终端先读本文和仓库 [AGENTS.md](../../AGENTS.md)，无需依赖聊天记录或已删除的设计草案。

本文区分已确认目标、当前实现和实施时细化事项。已确认方向不重新选型；具体类名、字段、编码和算法按开发切片确定。设计确认不代表已经实现，也不自动启动代码改造。

## 1. 目标与范围

cspark 是 C++ 分布式 SQL 执行引擎：PG 负责 SQL 编译与全局初始优化，AQE 负责运行时自适应，DuckDB 负责节点内优化与计算。分布式层采用 Dataset、Stage、逻辑 Task、物理 Task、Attempt 和 Exchange 抽象。

持久数据使用第三方存储，独立 Catalog 管理业务元信息，Transaction Manager（TM）沿用 Iceberg 风格事务模型。类型、函数、存储、表格式及安全实现通过明确接口扩展。

首先面向批处理 SQL，不承诺 Spark API、完整 PostgreSQL 语义、全部 Iceberg 特性或跨表事务兼容。当前受限能力必须明确拒绝，不以计划导出成功代替后端可执行或端到端验证。

## 2. 总体架构与职责

```mermaid
flowchart TB
    SQL[SQL] --> TM[Transaction Manager：读取上下文 / 写入意图]
    CAT[独立 Catalog / 表格式] --> TM
    TM --> PG[PG：编译与全局初始优化]
    PG --> ADAPT[适配器：转换为 cspark 自有物理计划]
    ADAPT --> GRAPH[计算与数据依赖图：操作 / Dataset / Exchange]
    GRAPH --> STAGE[Stage 划分 / 逻辑 Task]
    STAGE --> MAP[逻辑到物理 Task 映射：默认一对一]
    MAP --> COORD[Coordinator：任务派发 / 状态 / 输出验收]
    COORD --> WORKER[Worker：单 DuckDB 实例 / 任务独立连接]
    STORE[(第三方持久存储)] -->|固定源数据| WORKER
    WORKER -->|Shuffle 写入| SHUFFLE[Shuffle Service：默认同机 / 可独立部署]
    SHUFFLE -->|按范围读取| WORKER
    SHUFFLE -->|有效输出统计| AQE[AQE：运行时调整下游计划与任务映射]
    AQE -.-> GRAPH
    AQE -.-> MAP
    WORKER -->|查询输出| RESULT[结果发布]
    WORKER -->|待提交写入结果| COMMIT[Transaction Manager：提交 / 放弃]
    COMMIT --> CAT
    WORKER -->|写入数据文件| STORE
```

图中 Worker、Shuffle Service 和 TM 是职责边界，不要求分别部署为一台机器。目标 Shuffle 数据路径为 Worker → Shuffle Service → Worker，Coordinator 负责控制与元信息，不中转 Shuffle 数据。

| 模块 | 负责 | 交接边界 |
|---|---|---|
| PG 前端与全局规划 | 解析、绑定、类型/函数解析、改写、连接顺序及初始分布式策略 | 规划考虑分布式能力与成本，经适配器交付自有计划 |
| 计划适配器 | 转换 PG 规划结果、校验执行能力与语义 | 不成为与 PG 并列的全局优化器，不传递 PG 指针、OID 或内部内存布局 |
| 分布式执行层 | Dataset 依赖、阶段划分、逻辑/物理 Task 表示及执行组织 | 落实计划中的计算与分布要求，不自行重新选择全局策略 |
| AQE | 利用有效运行统计调整尚未执行的下游计划和任务映射 | 保持快照、类型与结果语义；不重新解析 SQL |
| Coordinator | 任务派发、执行状态、有效输出选择与验收 | 调度执行 AQE 决定，不自行优化数据布局 |
| Worker / 执行适配器 | 接收任务、连接管理、输入准备、局部 SQL、取消、输出和清理 | 薄执行容器，每个 Worker 默认一个 DuckDB 实例 |
| DuckDB | 计算片段内部优化、执行、线程和内存管理及 spill | 遵守输入输出契约，不改变全局分布策略 |
| Shuffle Service | Shuffle 接收、存储、索引、读取、统计与释放 | 不承担 SQL 优化、任务映射或表事务决策 |
| Catalog | 表身份、Schema、修订、元信息指针及提交状态 | PG 所需目录对象只是映射，不成为第二业务元信息源 |
| TM / 表格式 / FileIO | 事务生命周期 / 快照文件集合解释 / 存储访问 | 计算接收固定上下文并返回待提交输出，TM 决定事务可见性 |

## 3. 前端与自有计划

统一主线为 SQL → PG 编译与规划 → 适配器 → cspark 自有计划 → 分布式执行。前期接受 PG 运行环境，后期独立或替换前端是单独工程；替换要保持约定语义。

PG 的初始规划需要考虑远程扫描、数据分布、网络与执行成本、可用类型和函数，以及 DuckDB 执行能力。C++ 组件可以向 PG 提供能力、属性及成本信息，不另设并列全局优化器。PG 单机成本下的最优计划不自动等于分布式最优计划。

自有物理计划是一张计算与数据依赖图：操作生成 Dataset，Exchange 改变分布，阶段划分组织执行。

| 基本元素 | 必须表达的内容 |
|---|---|
| 固定数据源 | 表身份、Schema、快照引用、字段映射及扫描来源 |
| 计算操作 | 扫描、过滤、投影、聚合、Join、排序等及其输入输出语义 |
| Dataset | 数据结构、逻辑分区、生成关系、已保证的分布和排序属性 |
| Exchange | 输入输出关系、分布方式、键和 Hash 语义、目标布局 |
| 结果要求 | 输出字段、顺序要求、查询结果或写入去向 |

关系和字段用稳定身份引用，名称或 DuckDB SQL 别名不作为唯一身份。Schema 包含类型与可空性。局部 SQL 是执行适配产物，不能成为唯一全局计划表示；也不能把 PG 原生物理计划直接下发给 Worker。

计划检查覆盖引用合法性、无环依赖、Schema、聚合状态、分布与排序要求及执行能力。未知版本或不支持能力明确拒绝。具体格式、节点字段及版本编码在实施切片中确定。

## 4. 数据与执行抽象

| 抽象 | 定义 |
|---|---|
| Dataset | 具有统一逻辑 Schema、由多个逻辑分区组成的分布式数据集，并描述其来源和生成方式；不要求已经执行或落盘 |
| 逻辑分区 | Dataset 内的逻辑数据划分，不等于文件、机器或一次执行 |
| Exchange | 跨分区重新组织数据的显式操作，例如 Hash Shuffle、Gather 或 Broadcast |
| Exchange bucket | Exchange 的数据分桶单位，与消费任务数量分别表达 |
| Stage | 将可连续执行的一段计算组织为按分区展开的任务，明确输入边界、计算片段及输出边界 |
| 逻辑 Task | Stage 中由逻辑分区确定的计算工作及其输入输出要求 |
| 物理 Task | 可派发的执行工作单元，包含具体输入分组、计算片段和输出契约 |
| Attempt | 某个物理 Task 的一次实际执行 |
| 物化结果 | 某次执行得到的有效输出块、位置、来源身份及统计，与计算定义分离 |

Dataset 与 Stage 的数量关系不固定。多个 Dataset 对应的计算可以融合进一个 Stage；分布式聚合等操作的生成过程也可能需要多个 Stage。当前代码的一 Dataset 一 Stage 映射不限制目标抽象。

文件、Split、逻辑分区、bucket、物理块、Task、Worker 和槽位的数量不得混为一个“分区数”。描述身份和数量时必须说明对象。

### Stage 划分

- 同一分区内能连续执行且不需要独立物化或验收的计算可放入同一个 Stage，中间 Dataset 不要求写文件。
- 跨分区重新组织数据的 Exchange 形成阶段边界，上游阶段生成输出，下游阶段读取。
- DuckDB 内部的排序、Hash 聚合等阻塞操作不自动形成分布式 Stage 边界，由 DuckDB 管理节点内执行与 spill。
- 必须独立物化或语义验收时保留额外边界，例如不能让 HAVING 过滤掩盖必须报告的聚合溢出。

PG/AQE 决定计算及分布策略，阶段划分落实执行片段，Coordinator 安排执行；具体融合合法性、片段生成和多输入布线在开发中细化。

## 5. 扫描与输入分片

采用类似 getSplit/genRDD 的分层方式：固定快照与扫描文件集合 → 可配置 Split 策略 → 扫描 Dataset 逻辑分区及逻辑 Task → 物理 Task 映射。

策略支持一文件一分片、按文件 offset/size 范围划分等方式，策略及参数可配置。不预先固定默认分片大小或规定一个文件必须对应一个任务。Split 携带固定来源引用、文件标识、读取范围及必要格式元信息。

offset/size 是读取范围描述，不承诺任意字节位置都可独立解码。格式适配器负责合法边界及裁剪规则，例如 Parquet Row Group；不支持范围读取时明确拒绝或显式采用整文件策略，不能遗漏或重复数据。逻辑工作划分不绑定 Worker 数或机器位置。

## 6. 任务映射与 AQE

初始逻辑 Task 与物理 Task 默认一对一。AQE 在执行过程中根据实际数据大小等有效统计，对尚未执行的工作动态决定映射，支持一对多、多对一和组合映射。已经运行的物理 Task 不原地改变。

```text
默认：逻辑 Task 0 → 物理 Task A
合并：逻辑 Task 0、1 → 物理 Task A
拆分：逻辑 Task 0 → 物理 Task A、B
```

映射必须说明逻辑工作、输入读取范围和输出归属，保持覆盖及算子语义。拆分和合并不是任意切文件：聚合拆分可能需要额外合并，Join 拆分可能需要复制或配对读取。必要的配套计算必须进入计划，不能只改 Task 数量。

AQE 使用与当前有效物化结果对应的统计，空结果与未知统计区分，失败 Attempt 不计入有效规模。行数、存储字节、累计网络流量和运行内存是不同指标，不能直接替代。

AQE 与初始规划共用自有计划及合法性规则，范围包括任务拆并、满足条件时的连接策略调整等。读取映射、触发阈值及算法按开发切片细化。计划更新应明确标识所依据的输出和使用的计划，防止混用；完整持久切换及重启恢复协议后续另做，不作为正常链路设计前置。

## 7. Worker 与 DuckDB

本轮独立单机执行模块的实现与验证见 [E02](../work-items/E02-result.md)，使用和资源语义见[Worker 说明](../worker.md)。

每个 Worker 进程默认内嵌一个长驻 DuckDB 实例。不同并发任务使用同一实例的独立连接与任务临时对象，共享实例内的线程、内存管理及 spill。任务结束清理连接和临时资源，不销毁共享实例。

Worker 是薄执行容器，负责接收物理 Task、准备输入、调用执行适配器、取消、输出清理及状态上报。Coordinator 决定任务派发；Worker 不再自建一套计算资源调度器。实例线程、内存及临时存储配置在 Worker 启动时设置，不默认为每个 Task 划分独立实例预算。

物理 Task 包含：

| 部分 | 契约 |
|---|---|
| 输入 | 源 Split 或 Exchange 读取范围及各输入 Schema |
| 计算片段 | 本 Stage 内连续执行的操作及表达式 |
| 输出 | Schema、分区要求及下游/最终结果/待提交写入去向 |
| 执行身份 | 任务及 Attempt 身份、状态与输出的归属 |

执行适配器可用多条语句准备输入、计算和输出，物理 Task 不等于一条 SQL。DuckDB 可优化片段内部，但须保持框架规定的类型、语义和分布要求。

临时对象、连接状态和取消必须任务隔离；取消某个任务不能停止共享实例上的其他任务。实例配置不等于整个 Worker 或同机 Shuffle Service 的进程级硬限制。连接池、扩展配置、清理及并发行为在迁移时验证，不以“单实例”代替隔离验证。

## 8. Shuffle Service 与 Join

Shuffle Service 职责独立，默认与计算 Worker 同机部署，也支持独立节点部署。两种方式保持相同的数据身份和读写契约；同机允许本地读取快路径。具体进程布局、文件格式及是否接入 Celeborn 等实现，在开发中选择。

上游 Task 按计划规定的键、Hash 和桶布局生成数据，服务负责接收、存储、索引、读取、统计和释放。数据直接在 Worker 与服务之间流动，Coordinator 不中转 Shuffle 数据。

下游读取范围需要支持：

- 多个 bucket 的组合读取，承接小任务合并。
- 单个 bucket 内指定生产者输出或可独立读取段的部分读取，承接大任务拆分。
- 即使文件被合并存储，也保留来源和边界索引；最小可拆粒度由格式与索引能力确定。

服务按范围供数，不决定 AQE 映射、SQL 计算或事务。只有完整、有效的输出可供下游使用。读取重复与数据缺失的判定需结合计划语义，Join 为等价计算所需的复制不能当作错误重复。

Join 沿用标准执行方式，不另建架构：Shuffle Join 两侧使用相容的键语义、Hash 规则及桶布局，下游物理 Task 读取两侧对应范围交给 DuckDB；Broadcast Join 向消费任务提供广播侧。连接类型、NULL、重复键和 AQE 拆并均遵守已支持的语义。多次 Exchange 的布局分别表达，不能假设第一次分区已满足后续不同连接键。

## 9. Catalog、存储与事务

| 组件 | 责任 |
|---|---|
| Catalog | 表身份、Schema、修订和元信息指针、条件提交及请求状态 |
| TableFormat | 解释固定快照、manifest、文件集合和格式规则 |
| FileIO | 对象访问、规范化身份及后端能力 |
| Transaction Manager | 事务生命周期，提供读取上下文/写入意图，决定提交或放弃 |
| 计算层 | 使用给定输入上下文，生成待提交输出，不决定事务状态 |

TM 沿用 Iceberg 风格：不可变数据文件、快照、新元信息及 Catalog 条件提交。计算前固定读取上下文，计算后接收待提交结果并协调提交或放弃；它负责计算前后的事务生命周期，不承担计算调度或 SQL 优化。

任务成功、上传成功和表提交成功是不同状态。冲突与提交结果未知须区分，不能在结果未知时擅自删除对象。Catalog revision 与表格式 snapshot ID 不相同。PG 的目录映射和本地事务不自动固定第三方表版本，也不代表跨表事务。

自有表由 cspark 管理结构、快照与提交；外部表由第三方 Catalog 管理，注册不赋予数据生命周期所有权。当前外部接入为 Iceberg 只读。持久表数据与临时 Shuffle 数据分别管理，释放/回收遵守各自所有权。

## 10. 类型、函数与扩展

类型、函数/UDF、存储、表格式和安全实现通过注册及明确接口扩展。开发中逐步统一 PG、自有计划与 DuckDB 的表示和语义，不预先冻结全部注册 API 或插件 ABI。

同名类型/函数不足以证明兼容。至少核对类型范围、可空性、比较、Hash、排序、文本规则、日期/时区、舍入与溢出。函数需要表达实现身份、确定性、副作用与 NULL 行为；非确定性或有副作用操作的重排、拆分和重复执行必须受约束。不支持时明确拒绝，不能静默改用另一种语义。

安全上下文贯穿编译、元信息访问、数据读取和提交。权限检查不能因优化或插件替换绕过；计划、任务与诊断不携带明文凭据。扩展不必都表示为关系算子。

## 11. 贯穿示例

以下展示目标组织方式，不宣称当前 SQL 入口已支持所有组合。

```sql
SELECT department, SUM(salary)
FROM employees
WHERE salary > 10000
GROUP BY department;
```

1. TM 固定读取上下文，Catalog/表格式解析 Schema 和扫描文件，PG 完成初始规划。
2. 自有图表达 Scan → Filter → PartialAggregate → Hash Exchange → FinalAggregate → Project；每步输出是 Dataset，不隐含分别落盘。
3. Split 策略生成源读取工作。Stage 0 连续执行扫描、过滤和局部聚合，按 department 生成 Shuffle 输出。
4. Shuffle Service 保存有效输出和统计。AQE 决定下游逻辑到物理 Task 的映射；默认一对一，小桶可合并，大桶的拆分需配套语义处理。
5. Stage 1 的物理 Task 读取所分配桶/范围并执行最终聚合与投影。需要独立溢出检查时保留相应边界。
6. Worker 中的任务独立连接调用同一 DuckDB 实例。最终输出验收后发布；若为 INSERT SELECT，待提交文件交由 TM 提交。

## 12. 当前实现与目标差距

以下依据当前接口与源码。历史验证只证明对应制品；本轮模块整理与 PG 统一的验证状态见 [U03 交付](../work-items/U03-result.md)。

| 方面 | 当前实现及入口 | 与目标的差距 |
|---|---|---|
| 前端 | [sql.cpp](../../src/frontend/sql.cpp)、[bound_plan.hpp](../../include/cspark/plan/bound_plan.hpp)、[PG 工具](../../tools/pg_frontend/compile.py)；默认 SQL 和显式计划已统一为真实 PG → BoundPlan 的单表子集；旧 parser 绑定器已删除 | Join、DECIMAL 来源/算术、INSERT SELECT 明确拒绝；分布式成本和通用计划接口尚未落实 |
| Dataset / Stage | [dataset.hpp](../../include/cspark/plan/dataset.hpp)、[logical.cpp](../../src/plan/logical.cpp)、[bound_aggregation.cpp](../../src/plan/bound_aggregation.cpp)；扫描/聚合接入，一 Dataset 一 Stage | 通用阶段融合未实现；Join 仍直接生成 Stage |
| 任务 / Exchange | [plan.hpp](../../include/cspark/plan/plan.hpp)、[dataset.cpp](../../src/plan/dataset.cpp)；支持显式读取集合和预设桶合并；桶数仍为查询级 | 逻辑/物理 Task 未显式分层，独立 Exchange 布局及动态拆并未实现 |
| AQE 统计 | [materialization.cpp](../../src/plan/materialization.cpp)、[stage_statistics.cpp](../../src/plan/stage_statistics.cpp)；已有已选输出的运行时物化统计和最终诊断 | 统计基础不等于 AQE；动态改写及任务映射尚未实现 |
| 集群 | [query_service.hpp](../../include/cspark/cluster/query_service.hpp)、[registry.hpp](../../include/cspark/cluster/registry.hpp)；常驻单 Coordinator、注册/心跳、租约与跨查询槽位预留、单表 PG 提交入口 | 内存成员表；无 Coordinator HA/自动查询接管；固定槽位，无公平队列保证 |
| Worker | [worker.hpp](../../include/cspark/worker/worker.hpp)、[executor.hpp](../../include/cspark/executor/executor.hpp)；独立 worker 模块、每节点一个常驻 database、每任务独立连接，固定两槽共享实例预算 | 无动态槽位、每任务内存配额或连接池；性能和物理多机容量未验证 |
| Shuffle | [network_coordinator.cpp](../../src/runtime/network_coordinator.cpp)、[network.cpp](../../src/runtime/network.cpp)；Worker 文件服务及 Coordinator 镜像/转发 | 独立服务契约和不经 Coordinator 的目标路径尚未落实 |
| 扫描 | [scan.hpp](../../include/cspark/table/scan.hpp)、[scan.cpp](../../src/table/scan.cpp)；固定快照并规划文件，source_dataset 按文件/对象展开 | 通用可配置范围 Split 接口尚未实现 |
| 事务 | [catalog_service.hpp](../../include/cspark/catalog/catalog_service.hpp)、[append.cpp](../../src/transaction/append.cpp)、[insert_context.cpp](../../src/transaction/insert_context.cpp)；已有条件提交及写入流程 | 独立 TM 职责尚未统一为目标接口 |
| 扩展 | [schema.hpp](../../include/cspark/common/schema.hpp)、[expression.hpp](../../include/cspark/common/expression.hpp)、FileIO/TableFormat | 已有部分类型及接口，不代表统一注册与能力协商完成 |

已有任务重试、取消、Checkpoint 和 lineage 修复能力保留。本阶段不以完整恢复设计为前置，也不删除已有能力。保留 Task/Attempt 分离、逻辑输出/运行位置分离以及完整输出发布等基础；AQE 持久版本切换和完整恢复机制后续专项细化。

[F01 交付](../work-items/F01-result.md)记录了其最终 27 项 CTest 和控制台检查；[F01 实现映射](../work-items/F01-design.md)解释该切片，均不代表目标架构已全部实现。物理多主机、规模容量和性能必须凭相应实测声明。

### 代码模块与依赖（2026-10-22）

实现目录和公共头文件一一对应，不再把 SQL、计划、存储都放进 network/executor 构建目标。

| 模块目录 | 构建目标 | 负责 |
|---|---|---|
| `common` | `cspark_common` | Schema、类型、表达式 |
| `executor` | `cspark_executor` | DuckDB 包装 |
| `storage` | `cspark_storage` | S3/HDFS、本地不可变文件和指纹 |
| `plan` | `cspark_plan` | BoundPlan、Dataset、执行图、lowering、物化统计 |
| `frontend` | `cspark_frontend` | 默认 SQL → 私有 PG → BoundPlan；PG C/Python 代码在 `tools/pg_frontend` |
| `worker` | `cspark_worker` | 单机 DuckDB 实例生命周期、任务连接与执行适配 |
| `runtime` | `cspark_tasks`、`cspark_network` | Task 协议、Worker RPC/队列、调度、Coordinator 与恢复 |
| `cluster` | `cspark_cluster` | 常驻查询服务、成员表、跨查询资源预留、Worker 心跳代理 |
| `catalog` | `cspark_catalog` | Catalog 存储、服务、发布确认 |
| `table` | `cspark_table` | 表定义、Iceberg、固定扫描与 FileIO 适配 |
| `transaction` | `cspark_transaction` | Append/overwrite 与写入恢复 |
| `cli` | 可执行文件 `cspark` | 参数、模块装配 |

公共头文件位于 `include/cspark/<module>/`，实现位于 `src/<module>/`，C++ 测试位于 `tests/<module>/`。公共类型 → Task 协议 → 计划 → 前端/运行时；前端与运行时分别依赖计划，worker 只依赖 Task/存储/执行器，运行时依赖 worker，不依赖 SQL 编译器。cluster 只依赖 runtime/plan，由 CLI 注入 PG 编译回调；catalog 不依赖 cluster。Catalog RPC 当前复用 NetworkClient，因此仍依赖运行时；表格式依赖 Catalog，事务依赖表格式与运行时。这是当前真实依赖，不宣称已经完成独立传输库或 TM 目标接口。后续职责细拆直接修改本节。

统一前端当前每次编译在私有 PG 中安装来源结构，调用真实分析/规划后停止；依赖须预先准备，不使用用户已有数据库。单表阶段要求恰好一个注册来源，支持 INTEGER/BIGINT/TEXT/BOOLEAN/DATE；多聚合和 HAVING 沿用 v2。旧路径的 Join、DECIMAL 来源/算术和 INSERT SELECT 按本次确认范围暂时拒绝，底层执行、写入和恢复能力保留。实验 PG C 实现和 libpg_query 绑定器均退出运行路径。此处不表示分布式成本优化或 PG 服务常驻化已完成。

### 集群第一阶段：实现范围（2026-10-22）

本批基线 `df3124d`，实现与验证边界见 [K01 交付](../work-items/K01-result.md)，入口及协议见[常驻集群](../cluster.md)。常驻单 Coordinator 维护 Worker 注册、主动心跳及反向 inventory 核验、成员租约、排空意图和跨查询执行名额；查询通过统一入口提交，沿用现有 PG 单表能力与执行图。默认一个 Coordinator、两个 Worker，不包含 HA、SQL 扩展、AQE、共享 DuckDB 实例迁移或独立 Shuffle Service。

- 集群状态与单查询执行分别管理。`cluster` 模块只依赖运行时和计划，通过编译回调接入 PG，Worker 与 Catalog 不依赖前端。
- Worker 根目录保存稳定 ID；进程重启生成新 incarnation。租约失效后的成员重入生成独立 registration，正常注册重发幂等复用。Remote v5 携带 registration，Worker 阻止旧代迟到 submit；结果选中和租约核验在同一锁内完成。旧心跳、旧预留和迟到输出不能跨代采用。失联表示租约失效，不能证明旧进程已经停止。
- Worker 注册时核对真实 inventory，包括身份、协议/Hash/DuckDB 能力、槽位和资源预算。心跳更新 inventory；租约失效节点不得接新工作。排空意图独立于连接状态，重启/重入不会自动取消排空。
- 调度器先原子预留再派发。占用量是预留 Attempt 与 Worker 实际活动 Attempt 的并集，避免心跳延迟、重入时的旧任务造成重复计数或超额预留。名额是当前两槽执行模型的准入单位，不代表进程内存硬限制。
- 成功或已确认终止才释放预留；提交结果未知/失联时保留，直到查询关闭得到确认、成员代次失效，或后续心跳协助确认清理。已采用输出仍使用原 Attempt/清单与 lineage 规则。
- 查询入口有界排队、请求 ID 幂等、状态查询、取消和结果下载。首批来源为 Coordinator 启动时注册的一张 Parquet 表；沿用不可变输入约定。原 Catalog/外部表入口和恢复接口保留，不宣称常驻服务已完成所有目录配置或 Coordinator 重启后的自动查询接管。
- 验收使用真实两个 Worker 与并发查询，覆盖加入、排空、失联、相同根目录重启、旧代消息拒绝、资源上限、实际进程故障和迟到结果隔离。无物理多机或容量性能结论。

## 13. 开发与新终端交接

新终端按以下步骤开始：

1. 读本文和 [AGENTS.md](../../AGENTS.md)，核对工作目录、分支、提交及未提交改动。
2. 从本文第 12 节定位目标与现状差距，读取用户本次指定的实现范围及相关代码。旧任务卡是历史切片，不自动授权新工作，也不能重新领取已完成卡片。
3. 明确本切片的输入输出、允许修改文件、非目标和验收。共享接口在消费方依赖前确认，不要求先冻结全部模块设计。
4. 最小范围实现并同步本文的现状差距；接口和协议细节写入对应专题文档，避免再复制一套总体架构。
5. 开发中做聚焦验证；最终代码、文档及环境就绪后做一次范围匹配回归。环境/bootstrap 故障与真实测试失败分开报告，文档修改不触发引擎回归。
6. 交接写明基线/结果、修改范围、设计与实现状态、验证及未验证项。提交按完整行为组织，不自动 push；多人协作遵守文件所有权，不覆盖他人改动。

下一批实现应先依据差距拆出范围和接口，不由本文预先固定任务编号或强制总顺序。扫描、计划、Shuffle 和执行的跨模块依赖需在开工时协调；不能以本文为由额外启动恢复、部署或完整 SQL 扩展。

### 资料边界

- [实现与验证索引](../work-items/README.md)：已完成切片、复现和证据；不承担总体设计决策。
- [当前公共计划 v1](../bound-plan.md)、[聚合 v2 契约](../aggregate-v2.md)、[执行计划](../execution-plan.md)、[任务协议](../task-protocol.md)、[网络协议](../network.md)：现有接口及支持范围，不能反向限制目标抽象。
- [PG 能力矩阵](../pg-frontend-roadmap.md)：当前受限能力与扩展候选，候选不等于已实现或新任务授权。
- [实施历史](../roadmap.md)：历史过程，不能覆盖本文；当前验证以对应交付记录为准。

架构调整直接更新本文对应章节，并注明实现影响；不再追加互相覆盖的“后续确认”段落或维护另一套并列总体设计。具体字段、算法、版本、Shuffle 实现、注册方式及 TM 接口在开发中细化；改变本架构的职责或语义边界时需重新讨论。
