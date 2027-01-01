# 分布式物理计划设计

本文维护物理计划的共同模型、职责、不变量和设计选择；先读[规划总览](planning.md)，数据身份见[数据模型](data-description.md)。设计合同不等于当前能力或运行验收。

后端列、Hash和聚合签名使用 DuckDB `LogicalType`，只在实际交接边界编码为稳定 Schema；类型完整性与物化能力分开校验，详见[类型设计](types.md#2-逻辑类型物理表示与公共schema)。

## 专题与正文归属

| 问题 | 唯一正文 |
|---|---|
| 算子输入要求、输出保证、完整计算域及算子族证明 | [算子合同](planning/operators.md) |
| 必要准备、校验、列槽映射、RDD/Stage 与任务展开 | [编译与展开](planning/compilation.md) |
| 物化输入上的计划候选、读取修订和激活交接 | [自适应修订](planning/adaptive.md) |
| 当前规则、独立开关和选择接口 | [优化器参考](../reference/optimizer-framework.md) |
| DuckDB Binder、原生对象、实例及 codec 适配 | [内核集成参考](../reference/planning-kernel.md) |

<a id="1-目标与范围"></a>
## 目标与范围

本页先定义 `develop-execute` 的目标物理模型，再说明[现行 Spark 规划链的分层与职责](#2-计划分层与职责)。Master 对[已接纳的单表读](../reference/configuration.md#single-table-fragments)直接展开片段图。其他查询仍依赖 Catalyst LP、SparkPlan 和 RDD。两条路径均由 Worker 生成本地 DuckDB 物理计划。

本文区分长期规划职责与现有 lowering/运行交接合同，不以节点接通数量或历史查询通过数定义设计完成。Distribution/Partitioning/ShuffleSpec 的固定来源、现有结构差距及永久接口见[移植对应](../reference/spark-porting.md#distribution)。实际支持见[能力矩阵](../development/capabilities.md)，源码位置见[模块参考](../reference/modules.md)。成本搜索、通用等价推理、跨查询缓存及未明确的运行时策略，只在相应设计形成后扩展，不预定细节。

<a id="fragment-dag"></a>
## 分布式 PP 由单机计算片段与 Exchange 组成

**节点描述一段可由 DuckDB 独立完成的计算，边描述上游输出怎样成为下游输入。** 分布式 PP 要能回答每个片段读什么、写什么，哪些数据必须在同一任务内相遇，哪些分区可以独立运行。规划器需要理解 Join、聚合等关系语义，规划结果无需为每个 DuckDB 算子再建一个分布式节点。

### 两层物理决策

| 计算 | master 规划片段图 | Worker 内的 DuckDB |
|---|---|---|
| Join | 证明两侧已共置，或选择复制一侧、按键重分布等方案 | 对给定输入选择本地连接算法、构建和探测过程 |
| 聚合 | 保证完整分组，选择完整聚合或可安全分解的局部与最终计算 | 构建、合并和最终化原生状态，管理内存与 spill |
| 排序与限制 | 保证全局顺序、候选覆盖和最终消费次序 | 对本地输入执行排序、TopN 等计算 |

分布式 PP 组合的是**单机计划的可执行描述**。片段的计算模板使用绑定后的 DuckDB 逻辑子计划表示，可包含多个输入。Worker 绑定实际输入后生成本地物理算子及执行状态，一个片段可以运行多条 Pipeline。跨进程只交接版本受检的计算定义和端口，不传送本地 `PhysicalOperator` 指针、连接或正在运行的 Pipeline。计算定义的编码与中间数据的传输分开，遵守[单机执行边界](README.md#single-engine-execution-boundary)。

### 图中必须表达的信息

| 对象 | 最小语义 | 校验问题 |
|---|---|---|
| Fragment | 稳定身份、局部计算模板、绑定环境、输入输出端口 | 给定全部输入，DuckDB 能否独立执行并产生承诺的输出？ |
| 输入端口 | 固定来源的分片或上游端口引用、列槽映射、所需分布和顺序 | 每个任务是否恰好读到所需记录，包括空分区和重复引用？ |
| 输出端口 | Schema、值或聚合状态身份、可证明的分区和顺序、消费用途 | 下游可依赖哪些属性？类型相同的列是否代表不同字段或状态？ |
| Exchange | 生产与消费端口、路由键及比较语义、分区布局、复制或读取映射 | 每个消费者应读哪些生产分区和桶？多输入之间是否兼容？ |

这些是描述要求，不预定 C++ 类或新协议。图必须无环，端口有唯一可追溯的定义。多个消费者可以引用同一输出，各自声明读取范围。固定源、最终结果和表写出分别接入自己的端口合同。图中保留验证和重规划所需的逻辑来源与策略依据，实际 Worker 位置、Attempt 和有效输出由运行时管理。

### 沿一次查询确定切分点

采用[订单按地区汇总取前十](README.md#一次查询的端到端阅读路径)的 SQL。假设内连接允许广播客户表，订单按任意文件分片读取，且没有按地区共置的证明。下图采用完整聚合，不依赖聚合状态跨节点传输。

```text
customers ──► A 读取客户键和地区
                │ Broadcast
                ▼
orders ─────► B 过滤订单、连接客户、投影地区和金额
                │ Hash(region)
                ▼
              C 按地区完整聚合，按金额降序、地区升序取局部前十
                │ Gather
                ▼
              D 按同一顺序取全局前十 ──► 结果端口
```

- **A 到 B。** 每份订单分片只由一个逻辑任务处理，每个 B 任务看到完整的客户输入。连接保留客户键重复产生的行。关闭广播且没有共置证明时，可将两侧按兼容的客户键重分布，仍由 DuckDB 执行连接。
- **B 到 C。** 即使连接已经按客户键分区，同一地区仍可能散在不同任务。按地区路由后，一个地区的全部金额归同一 C 任务。若已有这一保证且分区映射保持完整组，可在 B 内完成聚合，省去这条边。若改用预聚合，必须在两端固定兼容的状态定义，由 DuckDB 合并状态后再生成地区总额。
- **C 到 D。** 每个地区只产生一个最终总额。若本地和全局排序使用相同的全序及 NULL 规则，局部前十之外的行至少落后于本分区十行，因而不会进入全局前十。先对订单取前十再聚合会丢失贡献。关闭候选裁剪时仍须执行正确的全局排序与限制。

本地投影、过滤、Join 的构建与探测、聚合的阻塞点都不单独要求 Exchange。若所有输入可由同一任务完整处理且没有其他跨任务依赖，整条查询可用一个片段、零条中间交换边表达。反过来，同一 Worker 上的两个任务仍可能需要重新分区。判断依据是输入覆盖和消费关系。

### 机制依据与适配边界

DuckDB v2.0.0 的 `src/execution/physical_plan_generator.cpp` 在本地解析列绑定并生成物理计划，`src/execution/operator/join/physical_join.cpp` 的 `BuildJoinPipelines` 可为构建侧创建子 Pipeline。其 `test/sql/parallelism/intraquery/error_in_pipeline.test` 检查并行计算中的转换错误。片段必须把这类错误传给执行宿主，不能把局部失败视为成功的空输出。

Spark 4.0.1 的 [EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L51-L101) 检查输入要求和多侧分区兼容性，[PlannerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala#L41-L72) 检查普通和 DISTINCT 聚合的物理分解。这里沿用分布满足判断和分解后的正确性要求，不照搬算子数量或 JVM 物理树。这些源码与测试说明设计依据。固定来源读查询的分支实现及[实测范围](../development/develop-execute.md#evidence)单独记录。

<a id="2-计划分层与职责"></a>
## 计划分层与职责

以下各节描述现行 [C++ Spark 框架](planning/spark-framework.md)及其编译接口。有关具体节点类、访问者和 RDD 的选型限于该体系。片段图仍遵循字段身份、物理属性、完整输入域、输出选择和故障恢复约束。

```text
PG analyze/rewrite Query → adapter → 自有 Catalyst LogicalPlan
  → 自有 Analyzer/CheckAnalysis/Optimizer + DuckDB 类型/函数语义绑定
  → C++ Spark Planner / SparkPlan / EnsureRequirements
  → RDD 分区具体化
  → 受检 lowering：RDD 依赖、固定端口与布局 → Stage/Task + DuckDB 原生任务计划
  → Worker 固定输入 → DuckDB 本地 PhysicalPlan → 执行及候选输出
```

| 层次 | 输入和产物 | 决策权与禁止事项 |
|---|---|---|
| LogicalPlan | 自有 Catalyst 长期树、全局 ExprId/输出身份和来源绑定；类型/函数采用 DuckDB | Analyzer/CheckAnalysis/Optimizer 按固定 Spark 模块移植；DuckDB 绑定局部计算语义，不再持有全局关系规划权威 |
| 分布式 PhysicalPlan | 自有 Spark 对应物理树、显式 Exchange、输入要求/输出保证与逻辑链接 | Planner/Strategy 和必要准备规则唯一决定分布实现；现有端口/Dataset/区域图只在逐项核对后作为 lowering 表示，不直接升级为最终物理树 |
| RDD / Stage / Task | 已确定的物理图落实为源 Split、父分区映射、片段和输出规格 | 具体化、校验和展开；不能重新选择 Join 策略、聚合分解或添加隐藏的物理执行方案 |
| 调度与运行 | 选择 Worker/Attempt，解析选中输出和物理位置 | 保持原有状态权威、资源、取消和恢复合同；不依据方便派发而改变计划语义 |
| Worker / DuckDB 本地 PhysicalPlan | 固定片段和输入，生成本地算子及执行管线 | Scan/Join/Aggregate/Sort、向量化、内存和 spill 继续由 DuckDB 执行；局部优化不得改变全局输入域或输出合同 |

<a id="21-分布式与本地物理计划的边界"></a>
### 分布式与本地物理计划的边界

本设计不先取得 DuckDB PhysicalPlan 再替换节点。固定 DuckDB 的物理计划使用 arena 管理算子引用，并接入本地 Source/Sink、Pipeline 和运行上下文；原生逻辑片段继续作为跨 Worker 的计算描述，本地物理对象不跨进程传递。这是接入边界选择，不是认定物理计划扩展在技术上不可行。

lemo 的物理算子负责描述分布式实现并提供 lowering 合同，不重写本地 Hash 表、探测、排序或聚合执行。交换方式与本地 Join 算法是两个维度：Broadcast 也可配合本地 Hash Join；按 Hash 分区不等于已强制局部 Hash Join。因此首期使用 `HashPartitionedJoin` / `BroadcastJoin` 设计名。若以后声明 `ShuffleHashJoin`，须证明本地 Hash 算法确实被固定，不能只改名字。

<a id="22-基本概念与关系设计合同"></a>
### 基本概念与关系（设计合同）

先固定概念，再定义算子；下面的定义适用于整个节点目录，不因某个节点暂未实现而留白。SQL 表、关系输出、执行分区和物化文件是不同对象，不能共用一个 ID 或“分区数”代替。

| 概念 | 定义与拥有者 | 与其他概念的关系 |
|---|---|---|
| LogicalPlan / 逻辑算子 | 自有 Catalyst 关系语义树，原生类型/函数由 DuckDB 绑定 | 物理选择引用其语义；一个逻辑节点可展开多个物理节点，多个局部逻辑节点也可组成一个区域 |
| PhysicalPlan / PhysicalNode | 自有 Spark 对应的已选分布式物理树及其节点；现有端口图为待对照的 lowering 表示 | 节点是描述，不是运行实例；不含线程、可变 Hash 表或 Attempt 状态 |
| Dataset / 输出关系 | 某个输出端口产生的类型化关系，含有序列槽、值身份和行袋语义 | 关系不要求已物化；DatasetId 标识该输出关系，不是 Catalog TableId 或 RDD ID |
| Value / 输出列槽 | ValueId 标识本次编译中的已绑定值；列槽标识它在某个输出中的出现位置 | 一次投影可以输出同一值两次；需用 `(OutputRef, ordinal)` 区分列槽，不能要求 ValueId 在 Schema 中唯一 |
| 表字段 / 值来源 | 表字段身份属于固定来源；Value 的来源是编译期 provenance | 两次扫描同一表的相同列不自动成为同一关系值；直接别名可传递来源，计算表达式产生新值，不凭名字推导相等 |
| InputPort / OutputPort | 节点消费/生产数据的带 Schema 端口 | 输入引用唯一生产 OutputRef 并保存位置/值映射；多个输入可以引用同一生产端口，消费次数不能丢失 |
| Edge / Dependency | Edge 是物理图输入引用形成的连接；Dependency 是具体化后的父分区读取关系 | 一个 Edge 可展开成多个父分区读取；共享完成的控制依赖必须明确标为控制，不伪装为数据列 |
| SourceBinding / Snapshot | 此次读取的固定来源及版本/范围合同 | Source 引用它；快照身份、文件路径、SQL 别名和统计不是同一权威 |
| Partitioning / Ordering | 已选输出分布和分区内顺序的保证 | 绑定输出端口和语义合同；输入要求不等于输出事实，Hash 不表示排序 |
| Exchange / Layout | Exchange 是重组完整输入域的物理节点；Layout 描述其桶/分区组织 | Hash/Broadcast/Gather/Range 是不同合同；Exchange 不是网络连接、文件或 Stage 本身 |
| Partition / Split / Bucket | Partition 是某派生 RDD 的计算分区；Split 是固定源读取范围；Bucket 是 Exchange 布局域中的目的桶 | Source Partition 可包含多个 Split；Task 可能读取多个桶；桶数不等于 Worker 数或所有阶段的 Task 数 |
| NativeRegion / Fragment | Region 是 session 中的局部逻辑模板；Fragment 是绑定输入合同后可传递的 owned 编码 | 物理节点引用区域；融合后一个片段可含多个节点。RegionId 不进入跨进程运行合同 |
| Stage / Task / Attempt | Stage 是按依赖组织的工作阶段；Task 是固定分区工作；Attempt 是一次运行尝试 | Stage/Task 从物理计划展开，运行层才选择 Attempt/Worker；不能用节点 ID 当任务 ID |
| Manifest / Materialization | Worker 候选输出清单 / master 选中输出的物化事实 | 位于运行层；计划输出不代表已有文件，复用或读取不能仅凭计划身份授权 |
| ResultContract | 根输出 Schema、列槽映射、行袋和显式顺序/切片合同 | 不是 Result Stage，也不是客户端游标；消费和表提交归原组合/运行职责 |

```mermaid
flowchart TD
    L[自有 Catalyst LogicalPlan] -->|Planner / Strategy| P[自有 PhysicalPlan]
    P -->|拥有| N[PhysicalNode]
    N -->|生产端口| D[Dataset / 列槽 / Value]
    D -->|输入引用 Edge| N
    N -->|要求与保证| A[Distribution / Ordering]
    P -->|具体化| G[RDD / Partition / Dependency]
    G -->|展开与区域编码| T[Stage / Task / Fragment]
    R -->|片段工厂| T
    T -->|调度| X[Attempt / Worker / DuckDB 本地执行]
    X --> M[候选输出 / 选中物化]
```

图中 N→D→N 表示不同生产/消费节点的引用关系，不允许实际物理图有环。SharedRead 只能引用拓扑上已定义的非递归 SharedBoundary；递归 CTE 不在本设计范围。

<a id="23-基数求值与共享的公共合同"></a>
### 基数、求值与共享的公共合同

关系默认是无序行袋，重复行和空输入有语义；没有 ORDER BY 不承诺结果行序。`ConsumptionDomain` 明确 `PerPartition / CoPartitioned / Complete / ReplicatedBuild`，不能仅以“有输入”表示已经获得完整域。每个实际输入只按边合同消费，多个相同引用保留 SQL 要求的重复次数。

列槽序号为 0-based，ValueId 为图内非零值身份。输出的 ValueId 列表允许重复；输入映射使用源列槽与目标列槽，并同时核验 ValueId/类型。重复 ValueId 不使两个重复行去重，两个不同 ValueId 也不自动证明值不等。原生 ColumnBinding 的映射是区域上下文中的多项映射，不能要求一个全局 ValueId 只有一个 DuckDB 绑定位置。

纯局部融合不能改变 CASE/子查询、异常和有限消费的显式求值边界。共享只在显式 SharedBoundary 上发生：多个消费者读取同一次完整生产的结果；如果语义要求分别求值，就保留独立生产区域。统计、结构相似和单个父节点引用不授权自动共享。取消/重试时的实际发布和输出选择不进入这些编译对象。

<a id="3-physicalplan-与物理算子结构"></a>
## PhysicalPlan 与物理算子结构

下列名称描述物理工作模型。当前规划使用 `SparkPlan` 表达物理策略和属性，通过 RDD 表达实际分区与显式依赖，再 lowering 为任务图。共享边界在模型中可形成有向无环图；这里的结构名说明应保留的合同，具体类型、字段和编码见[物理树参考](../reference/spark-plan.md)及[执行计划协议](../reference/protocols/execution-plan.md)。

| 结构 | 必需内容 |
|---|---|
| `PhysicalPlan` | 编译/修订身份、节点集合、根输出端口、固定来源引用、全局结果合同和原生区域引用；根不得残留未选择的逻辑 Join 或占位实现 |
| `PhysicalNode` | 节点 ID、具体 kind、输入输出端口、Schema/值映射、到逻辑节点的追溯、已选实现参数、要求/保证、原生区域 ID、必要能力与决策理由 |
| `PhysicalEdge` | 生产节点输出与消费输入的显式连接、消费次数/共享身份；Shuffle/Broadcast/Gather/Range 为显式 Exchange 节点，不是边上的隐含默认行为 |
| `NativeRegion` | 规划上下文拥有的 DuckDB 局部逻辑子图及入口/出口绑定；公共描述仅存 owned ID。保持不可变或复制后改写，不用裸指针跨协议 |
| `LoweringResult` | 物理端口→RDD/Stage/Task/片段端口的完整映射与验证证据；具体任务数可由 Split 决定，但不能改变物理实现 |

节点目录和参数合同先完整定义，运行能力随后逐类接通；不按 DuckDB 每个逻辑节点复制一个物理节点。连续分区内 Filter/Project 可以组成 `PartitionLocal` 区域；受控无放回 Sample 以独立的 `LocalSampleSpec` 分支描述概率、seed 和实际分区域，不伪装为普通 Filter 或与表达式 steps 混放，具体实现范围见[Sample 合同](../reference/spark-plan.md#sample-native-execution)；Join、聚合阶段、全局排序/Limit、窗口分布、Exchange 和共享发布边界必须显式可见。`SingleRegion` 是对已准入完整域计算的明确实现，不能成为隐藏另一套分布式规划的黑盒。

| 物理节点族 | 选择后固定的合同 | lowering 的工作 |
|---|---|---|
| Source / PartitionLocal | 固定源、范围/Schema；分区内逻辑片段及字段映射 | 用现有扫描策略生成 Split，将局部计算绑定到输入，允许合法窄依赖融合 |
| HashPartitionedJoin | Join 类型/完整条件、两侧键映射、共同布局、桶数；本地算法由 DuckDB 选择 | 消费显式 Exchange/已证明布局，构造配对分区输入和本地 Join 片段，不再选广播 |
| BroadcastJoin | 合法 build/probe 侧、完整广播域及分发方式 | 完成生产准备、完整广播读取及 probe 分区任务；不把广播当普通重复行袋 |
| CompleteAggregate / PartialAggregate / FinalAggregate | 分组键、聚合阶段、状态和最终值类型、现有合并资格 | 生成已有 DuckDB 聚合/状态片段；Exchange 在物理图已明确，不在此重新判断是否分解 |
| Sort / TopN / Limit / Window | 局部或全局范围、顺序、NULL、offset/帧及输入要求 | 生成已选局部/全局步骤；全局 LIMIT 不直接逐分区执行；局部排序不得冒充全局交付顺序 |
| Exchange | Hash/Broadcast/Gather/Range、完整输入域、键/布局、输出 Schema | 展开生产输出和消费依赖，使用已有 Shuffle/发布机制 |
| SingleRegion / SharedBoundary | 完整域、求值/共享次数及发布合同 | 接通时使用完整域 DuckDB 区域与显式共享；未接通则明确拒绝 |

<a id="31-与-datasetrdd-的关系"></a>
### 与 Dataset/RDD 的关系

`PhysicalPlan` 是分布式物理图，PhysicalNode 表达物理算子，Dataset 表达输出关系和端口；计算使用原生区域引用。

PhysicalPlan 在交给 RDD 前必须完成策略选择、Exchange 和语义所需排序。RDD 不是新的计划决策层，而是物理计划的分区具体化表示。Stage/Task 是展开产物，已有 `ExecutionPlan` 名称继续表示这一可执行任务图，不直接重命名为 PhysicalPlan 混淆两个层次。

<a id="32-join-示例"></a>
### Join 示例

```text
LogicalPlan：Join(A, B, Inner, A.k = B.k)
                  ↓ 确定性物理选择与合同准备
PhysicalPlan：HashPartitionedJoin(k, N)
                ├─ HashExchange(A.k, N) ← Source(A)
                └─ HashExchange(B.k, N) ← Source(B)
                  ↓ 分区具体化与 lowering
Stage/Task：左右生产 Task 分桶；Join Task i 读取两侧所有生产者的桶 i
                  ↓ Worker 输入绑定
DuckDB 本地 PhysicalPlan：执行该片段的 Join，输出分区结果
```

分布式 Join 算子的 lowering 定义如何展开，但 Exchange、端口、分区覆盖、编码和依赖构造使用公共设施，避免每个算子重写调度器。需要另一种执行方式时，必须先产生另一份有效物理方案，不能由 Task 构造分支暗中替换。

<a id="33-确定性物理选择"></a>
### 确定性物理选择

确定性物理选择遵守以下合同；具体支持范围由能力矩阵维护，新增策略不得改变输入域或计算语义。

| 项目 | 确定选择 |
|---|---|
| 唯一图 | 直接将 DatasetGraph 的物理职责演进为 `PhysicalPlan`，保留 Dataset 输出关系值，DatasetOperator 的决策进入 `PhysicalNode`；不增加旁路镜像图，不为旧图建设兼容适配 |
| 算子形式 | C++17 轻量节点类体系：抽象 PhysicalNode、按输入形状复用的辅助基类、具体 final 节点及 typed Spec。PhysicalNodeKind 由具体类固定返回；不使用 kind+variant 作为内存节点模型。节点只拥有计划描述，不拥有执行状态；取舍见[节点表示](#39-节点类体系与-kindvariant-的取舍确定决策) |
| 规则组织 | 原生桥接按逻辑类型分派到物理节点构造器；master 的合同准备统一插入 Exchange/必要顺序；lowering 用外部 typed visitor 访问已选具体节点。构造、合同准备与展开不互相选策略，未接通目录项保留显式拒绝项 |
| 原生载荷 | 图只存 `RegionId`，桥接会话持有逻辑模板、表达式与绑定映射；物理节点参数中的键/类型必须与模板一致。模板不是第二份物理图 |
| 编译状态 | `DraftPhysicalPlan` 可变，仅由物理构建/准备持有；`PreparedPhysicalPlan` 通过完整结构校验后生成，只读交给 lowering。禁止直接用 Draft 构造 Stage/Task |
| 下层工作 | RDDGraph 是 PreparedPhysicalPlan 的派生产物，必须保存物理来源映射，不是策略权威。ExecutionPlan 只表示 Stage/Task 产物 |
| 首期默认 | 普通等值 Inner Join 固定双侧 Hash Exchange；聚合固定 complete，分组按键 Hash、全局 Gather；全局排序/Limit 固定 Gather。无需自动广播、partial、Range 或属性消除即可完成首条架构链 |
| 未支持形态 | 返回明确能力错误，不得生成占位成功计划或另选隐式编译链 |

扩充节点必须通过同一 Prepared 边界；未具备构造和执行证明的键、类型或布局明确拒绝。

<a id="34-标识端口和参数的字段合同"></a>
### 标识、端口和参数的字段合同

| 值 | 字段/约束 |
|---|---|
| `PlanId` / `Revision` | 编译身份与查询内修订分别保存；不同编译的引用不可混用 |
| `PhysicalNodeId` / `DatasetId` / `RegionId` / `ValueId` | 独立类型，图内非零唯一；0 表示无引用，不以数字恰好相同推断对应。RegionId 仅在拥有它的 session 中有效 |
| `OutputRef` | `(node_id, port)`；port 可为 0。输入保存该引用，输出保存 DatasetId/Schema/有序 ValueId 列表（允许同值重复列槽）；边由输入引用推导，避免同时维护可变 children 与 edges |
| `InputPort` | 节点内唯一 port、producer OutputRef、值映射、消费域、InputRequirement；同一表的不同关系出现有独立来源绑定，重复引用不自动去重 |
| `ValueBinding` | 输出 ValueId 对应完整类型/NULL；映射到 session 内实际 ColumnBinding 和区域输入位置。别名沿直接值映射，派生表达式分配新 ValueId；外连接 NULL 扩展等改变类型/NULL 合同的输出也分配新值并保留来源映射；名字、树路径和局部列序号不能替代稳定身份 |
| `SourceSpec` | 固定 SourceId/快照/Schema、源范围集合引用与出现次数；位置可用于读取，不成为计算等价依据。空源具有类型，不创建虚假的文件路径 |
| `JoinSpec` | join_type、两侧输入端口、完整谓词 RegionId、左右键 ValueId 对、Hash 合同、桶数；Broadcast 另外明确 build/probe。分区键必须具备同域等值证明，保留全部残余谓词 |
| `AggregateSpec` | complete/partial/merge/final、分组键及输出映射、聚合模板 RegionId、输出 Schema；非 complete 还需状态 Schema/codec 标识。未知状态不当最终标量 |
| `OrderSpec` / `SliceSpec` | 有序键/比较语义/方向/NULL、局部或全局范围；limit/offset 保持绑定值与越界检查。不得把窗口帧误作结果 LIMIT |
| `ExchangeSpec` | kind、数据输入、输出 Schema/ValueId 映射、Hash 合同/桶数或 Range 证据、完整域；不保存 Worker、Attempt 或当前物理块位置 |
| `ResultContract` | 根 OutputRef、公开 Schema/输出映射、行袋及顺序/切片合同；数据写入/结果发布依旧归入口及运行层，不在物理节点里提交表 |

具体节点类与其 typed Spec 必须一一匹配，kind 由类固定而非调用者指定，Join 两输入、Exchange 单数据输入、Source 无输入；未支持的共享多根图显式拒绝。图无环且根可达，悬空引用和未引用的旧分支不能藏在交付图中。准备完成前每个节点均有具体实现，不以“Unknown implementation”通过。

<a id="35-原生区域持有与字段改写"></a>
### 原生区域持有与字段改写


公共图拷贝不拷贝原生对象，图上的 RegionId 与 session 身份绑定；不能把某次编译的图交给另一 session 编码。会话至少活到所有 Stage 片段编码完成，随后输出 ExecutionPlan 完全拥有 payload，允许销毁 session。局部物理计划的创建继续在 Worker 连接内完成。编译异常销毁该设计产物，不安装半成品。

<a id="39-节点类体系与-kindvariant-的取舍确定决策"></a>
### 节点类体系与 kind+variant 的取舍（确定决策）

**采用轻量节点类体系作为内存计划模型。** 以 Spark 的节点合同和替换子输入方式为主，参考固定 Velox 的 C++ 具体节点、类型化参数和 visitor；kind+variant 不作为本项目内存节点表示。该决定只改变计划表示，不新增优化器、执行算法或运行状态。O01～O28 的语义合同不因表示改变而删减。

<a id="391-实际上游做法"></a>
#### 实际上游做法

- Spark 4.0.1 的 `SparkPlan` 是物理节点基类，提供输入分布/排序要求、输出分区保证及逻辑来源；叶/单输入/双输入辅助类型和具体 Exec 组织结构。`TreeNode.withNewChildren` 和 `transformUp` 支持以新节点替换子结构；并非所有字段完全不可变，但主要图改写使用复制/替换。SparkPlan 同时包含执行入口和运行环境，我们只采用计划侧合同，不复制这部分执行耦合。
- Velox 固定 commit `944677660a9a50974d3f10179b9540ab63bf3b42` 的 `PlanNode` 提供 ID、输出类型和只读 sources；具体 Join/聚合类拥有专属参数。`PlanNodeVisitor` 和节点 `accept` 做类型化访问。其节点常用 `shared_ptr<const PlanNode>` 连接，聚合用 Step 区分阶段；它不是 kind+variant 总表，也不能据此推断它提供 Spark 同样的通用 withNewChildren 框架。

版本、具名源码和已读测试见[源码依据](#10-开源依据与保留差异)。以下取舍是 lemo 针对这些来源的设计判断，不是两项目的性能结论。

<a id="392-方案比较与适用边界"></a>
#### 方案比较与适用边界

| 维度 | 具体节点类 | kind+variant 值节点 | 本项目的选择理由 |
|---|---|---|---|
| 参数不变量 | 具体构造器只接受对应 Spec，类固定 kind；局部不变量就近表达 | 使用单一 variant 并从 alternative 推导 kind 同样可类型安全；若独立保存 kind 则需防不一致 | 28 类合同和不同输入形状适合具体类组织，不以“variant 天生不安全”论证 |
| 遍历与准备 | 通用图遍历 + 虚接口/typed visitor；每类可提供纯要求/推导 | std::visit 对闭合集合可做穷尽访问，规则也可外置 | 两者都能实现；类体系更直接对应 Spark/Velox 的已读节点组织 |
| 改写与共享 | immutable 节点替换、受控重连；需要显式 clone/with_inputs | 值复制容易，但图引用/缓存/Region 身份仍需校验 | 采用 Spark 式替换，保留 lemo ID 图，不复制 Scala 反射或 Velox 指针所有权 |
| 扩充节点 | 新类、构造/clone、visitor overload 和注册；没有 visitor 门禁也可能遗漏 | 新 alternative 需要更新 variant、visitor、构造和编码；可编译期检测穷尽 | 两者都有维护成本；采用无默认成功分支的 visitor，不能声称继承自动穷尽 |
| 生命周期和性能 | 多态分配、虚调用和克隆实现成本 | variant 大小受最大 alternative 影响，visit/模板和拷贝也有成本 | 未基准，不宣称任何一方更快；该设计按清晰合同和上游对照选择 |
| 编码 | 外部 encoder 将具体类转为 discriminator+字段；不序列化 vtable/指针 | 字段编码直接，但 variant index 不应当作稳定 wire tag | 不兼容旧 wire 也要明确该设计 tag；两者与网络协议不是同一选择 |
| 执行边界 | 可把计划行为和执行行为分开，也可能误塞运行状态 | 同样可保持纯描述，也可能存入运行句柄 | 采用类不意味着照搬 Spark execute 或 DuckDB PhysicalOperator；两者都需遵守 I4/I9 |

该设计不采用“双表示”：内存类图与另一份可变 variant 图互相同步。仅允许 encoder/decoder 使用临时字段记录；它们不拥有第二套策略或图。typed Spec 内部仍可使用小范围 enum/optional/variant 表达参数选择，禁止恢复一个覆盖全部节点的 NodePayload variant。

<a id="393-基类具体类与接口归属"></a>
#### 基类、具体类与接口归属

```text
PhysicalNode（计划描述、只读公共字段、纯虚合同/clone/accept）
  ├─ LeafPhysicalNode → SourceNode / EmptyNode
  ├─ UnaryPhysicalNode → PartitionLocalNode / ExchangeNode /
  │   CompleteAggregateNode / PartialAggregateNode / MergeAggregateNode /
  │   FinalAggregateNode / GroupingSetsAggregateNode / DistinctNode /
  │   OrderedDistinctNode / SortNode / TopNNode / LimitNode / WindowNode /
  │   RangeBoundsNode / SharedBoundaryNode / SharedReadNode
  ├─ BinaryPhysicalNode → HashPartitionedJoinNode / BroadcastJoinNode /
  │   SingleJoinNode / SetOperationNode / RangeRouteNode
  └─ VariableInputPhysicalNode → ValuesNode / GeneratorNode /
      ClosedSubqueryNode / UnionAllNode / SingleRegionNode
```

四个辅助基类只复用输入数校验/访问，不引入深层算法继承和多重继承；Variable 的具体构造器再限制 0..1、1..N、2..N 等目录域。每个 O 编号一一对应同名 `*Node` final 类；四个聚合阶段保留四个具体类，共用状态签名/Spec 辅助函数而不另存可与类型冲突的可变阶段字段。该细分是 lemo 的目录选择，Velox 的单 AggregationNode+Step 只是对照，不宣称逐类复制。

公共字段由基类私有保存 `NodeId / InputPorts / Outputs / RegionRefs / LogicalProvenance`，派生类私有保存自己的 typed Spec，公开只读 accessor。统一类名后缀为 Node，不用 Exec 暗示它能直接运行。基类不提供 `params()` 返回全量 variant，也不允许 caller 设置 kind；例如 HashPartitionedJoinNode 构造器只接受 JoinSpec，其 `kind()` 以 final override 固定返回对应枚举。

```cpp
// 合同草图；只有声明，不是已写入代码的实现。
using PhysicalNodePtr = std::unique_ptr<const PhysicalNode>;
class PhysicalNode {
public:
    virtual ~PhysicalNode() = default;
    virtual PhysicalNodeKind kind() const noexcept = 0;
    const InputPorts &inputs() const;
    const PhysicalOutputs &outputs() const;
    virtual InputRequirements required_inputs() const = 0;
    virtual PhysicalOutputProperties derive_output_properties(
        const ChildProperties &) const = 0;
    virtual void validate(const NodeValidationContext &) const = 0;
    virtual PhysicalNodePtr with_inputs(InputPorts) const = 0;
    virtual void accept(PhysicalNodeVisitor &, VisitContext &) const = 0;
};
```

`required_inputs/derive_output_properties/validate` 是公共计划层的纯合同计算，只读 owned 参数和传入的子属性；仅可使用固定 DuckDB 的类型值/完整性检查，不能访问 Catalog、DuckDB 连接/执行、网络、统计服务或 master 角色。Region/表达式语义证明仍由桥接提供。输出保证的最终证据只存 Prepared 图按 OutputRef 索引的准备结果，不同时存一份可变节点缓存；实现选择与 Exchange 插入仍由 master prepare/桥接构建负责，不隐藏进 accessor。

节点没有 `execute / doExecute / lower_to_tasks` 方法，不持有 FragmentFactory 或 master 上下文；lowering 由 master 的外部 `PhysicalLoweringVisitor` 完成，编码由桥接工厂完成。`PhysicalNodeVisitor` 在公共 plan 层只声明节点类型访问接口，I/O/Task 构造实现不反向进入 plan 库。

<a id="394-图所有权与改写"></a>
#### 图所有权与改写

保留唯一 ID 图：PhysicalPlan 的节点表拥有 `PhysicalNodeId → unique_ptr<const PhysicalNode>`，边仍只在 inputs 的 OutputRef 中，不再用 shared_ptr children 建立另一套连接。节点之间不拥有指针，DAG 多次消费和 SharedBoundary 仍沿显式端口合同表示。这是对 Spark 树和 Velox sources 指针组织的有意适配，满足已有多端口、关系 ID 和物化交接，不能称为逐行移植。

Draft 的“可变”指其拥有者可以替换节点表条目，不是开放节点 setter。`with_inputs` 返回同具体类的新节点并保留 typed Spec/来源；输入顺序、数量、列槽类型有变化时重验，不合格就拒绝，不能盲拷旧输出保证。改变输出或语义参数通过对应 typed factory 重建，分配新值并重做映射；与 Spec 关联的 Region 若不能匹配则由桥接显式派生新 Region。

拓扑更新作为一次 Draft 事务提交：新节点及所有受影响引用/输出映射准备齐全后替换，校验通过再封装 Prepared。节点 ID 可在同次准备的局部替换中保留，但 Prepared 的证据、RDD、片段不可跨修订沿用。图复制/变换必须保留共享节点一次、多条消费边；不套用未经处理的树 transform 复制共享生产。session 仍独立覆盖编码生命周期。

<a id="395-visitor编码与未接通节点"></a>
#### visitor、编码与未接通节点

使用一份 O01～O28 目录维护 `O ID ↔ Node 类 ↔ 固定 kind ↔ typed Spec ↔ visitor overload ↔ 编码工厂` 对应。可用小型编译期目录减少重复声明，但不引入运行时插件注册系统。

执行相关 visitor 的每个 `visit(const XxxNode &, VisitContext &)` 必须声明；基类不提供泛化成功处理。未接通节点的派生处理显式返回 `physical_capability_unavailable`。新增目录项必须更新构造/prepare/具体化/lowering/encoder/decode 的覆盖表；纯虚接口有助于发现漏声明，不代表已经有对应正确行为。Explain 等非执行 visitor 可以有通用元信息打印，但不得被 lowering 复用为默认成功处理。

序列化使用固定 kind 和显式 owned 字段；不能写出 vtable、地址、RTTI 名字或 variant.index。decoder 的 switch 可以集中按 kind 调 typed constructor：switch 用于外部记录构造，不意味着回到总表 variant 模型。构造器先查局部形状/参数，图级 validate 再查引用、Schema、消费域和区域身份，prepare 再证明布局要求。所有声明完整与运行接通状态仍按[目录角色与排除范围](planning/operators.md#366-参数总表角色和排除范围)分开。

<a id="396-交接与未来变更边界"></a>
#### 交接与未来变更边界

本决策以清晰合同和可对照的上游结构为依据，没有性能基准。若以后有实际编译时/内存/维护证据要改用纯 variant，需要重新比较并统一替换内存模型；不能在个别模块另建长期 variant 镜像。复杂优化器、通用 canonicalization 和任意复制规则不因选择类体系而自动进入本批。

<a id="4-物理属性与输入输出合同"></a>
## 物理属性与输入输出合同

下表是目标结构合同，名称为设计名，不是已存在的 C++ API。它们作为 PhysicalPlan 节点的合同，应归并到现有 plan 值类型和 master 物理准备结果，避免与 NativeDistribution、RelationalProperties 长期并列维护三套事实。这里的 owned 描述可以是多态节点类，不要求所有公共模型都是 POD/variant 值结构。

| 设计结构 | 必需字段及语义 |
|---|---|
| `PhysicalValueRef` | 编译图内的输出关系/端口及稳定值 ID、完整类型、NULL 属性、比较语义标识。DuckDB ColumnBinding 与局部位置通过按区域保存的多项映射连接；显示名和可变树路径不是身份 |
| `PhysicalKey` | 有序值引用列表；直接字段或已物化隐藏表达式。表达式等价证明归桥接，公共结构不复制 DuckDB 表达式。不同类型转换、NULL 等价规则、collation 不得仅凭同名视为相同键 |
| `InputRequirement` | `Any / Single / Clustered / Broadcast / Ordered` 分布要求、键匹配模式、可选分区数、广播完整侧；另有局部排序要求和多输入共同分区组。`Any` 不等于保留属性，`Ordered` 不等于局部已排序 |
| `PartitioningGuarantee` | `Unknown / Single / Hash / Range / Replicated`，已知分区数、键、Hash 合同或 Range 边界证据、桶到消费分区的映射引用。Replicated 必须与广播消费模式绑定，不能当普通关系重复累加 |
| `OrderingGuarantee` | 有序键序列、ASC/DESC、NULL 顺序、比较语义；只声明分区内顺序。全局有序还要求相同 Range 边界、端点约定、分区消费顺序；Single 上局部有序可满足全局要求 |
| `PhysicalOutputProperties` | 每个输出端口的已选布局及有证据的替代保证集合、排序保证、字段映射与证据引用。多个候选是替代保证，不代表按多键共同 Hash；未知顺序不从 SQL 以外的算法偶然推导 |
| `PhysicalImplementation` | 选定实现、子输入要求、输出推导规则、原生区域 ID、聚合 complete/partial/merge/final 阶段、状态合同引用及决策理由。保留到逻辑节点的追溯，不携带 Worker/Attempt |
| `PhysicalEstimate` | 行数、字节、估计来源与未知状态，单独关联输出。可保留现有策略所需估计；首期不新增成本搜索，估计不能构造分区或资源保证 |
| `PropertyEvidence` | 本次编译/修订标识、输出端口、字段映射、规则及父证据引用；来源布局、Exchange 和选中物化边界分别标记。用于校验和 Explain，不是可跨重启复用的授权 |

第一版键匹配采用保守的完整匹配，以及显式证明的替代单键保证。后续可增加 Clustered 的子集键匹配，但必须独立定义同值聚集与共同分区规则：按 `k` Hash 可使 `(k,x)` 相同的行聚集，反向一般不成立；无分组键的全局聚合仍要求 Single。普通聚合、完整状态导出和状态合并按完整有序组键生成 Hash；Stage Exchange 与 Task 输出的 `key_fields` 保留整个元组，单键 Hash 和 Range 也使用该列表。执行计划的复合键编码见[执行计划协议](../reference/protocols/execution-plan.md#编码格式与兼容)。Task v34 显式传输复合键，旧 Worker 不准入需要 v34 的 Task。Writer 按固定 DuckDB v2.0.0 的 `DataChunk::Hash` 顺序调用 `VectorOperations::Hash`/`CombineHash`，再对原始桶数做 unsigned modulo；Immediate/Buffered 共用同一分桶路径。NULL、NaN、宽数值和已登记 codec 继续服从固定引擎及既有类型合同，AQE 对现有桶的合并/子集读取不改变 Hash 元组或模数。Join、Distinct和Window的完整路由资格各受其独立原生证明约束，不借元组传输格式推断算子资格。

源码对照：Spark v4.0.1 `partitioning.scala` 的 `ClusteredDistribution.createPartitioning`、`areAllClusterKeysMatched` 和 `HashPartitioningLike.satisfies0`，`EnsureRequirements.scala` 及 `EnsureRequirementsSuite.scala` 中复合键/不兼容 Shuffle 场景；采用有序完整键、签名和分布兼容校验，不改用 Spark Murmur3。DuckDB v2.0.0 已读取 `data_chunk.cpp::Hash`、`vector_hash.cpp::Hash/CombineHash` 和 `hash_func.test`，采用其向量化元组 Hash；未运行上游测试。项目验证由 `task_protocol`、`partitioned_output`、`native_physical_contract`、`native_physical_pipeline` 覆盖传输、固定引擎分桶、篡改拒绝及多列/NULL/空输入聚合；远端性能观察仅限 Q67，不代表 TPC-DS 99 条回归。

Hash 合同包含固定引擎/算法版本、键顺序与类型域、NULL/NaN 等价规则及无符号桶映射。保留当前 DuckDB Hash 语义，不改成 Spark Murmur3。普通 Hash 布局的桶数与 Task 数分开；AQE 合并桶保留原 Hash 布局和桶集合，不能改写成对新 Task 数取模的 Hash。

Range 证据包含边界生产身份、键方向/NULL 规则及桶顺序；仅“桶数相同”不能证明相同 Range。属性引用不包含文件路径作为关系身份，实际读取位置在选中输出解析时取得。来源只有受验证的布局合同才能声明 Hash/Range；单个源文件或预计一行不能自动声明 Single。

<a id="41-满足兼容与传播"></a>
### 满足、兼容与传播

统一提供三类纯判断：`satisfies(output, requirement)` 检查单输入；`compatible(inputs, group)` 检查共同分区；`derive(implementation, inputs)` 推导每个输出。返回满足/不满足及具体原因，损坏证据报错，不能伪装为普通不满足。

| 场景 | 规则 |
|---|---|
| 未知输入 | 可满足 Any，不能证明 Single/Hash/Range/排序；零行仍保留完整类型和算子语义 |
| Hash Join 两侧 | 核对等值条件两侧的值映射、Hash 合同、桶数和桶组对应；两个各自合法的 Clustered 输入仍需共同分区校验。不同键、类型、桶映射不能按相同 Task 编号配对 |
| Single 输入 | 完整域确实在唯一分区时可满足聚集要求；双侧 Single 可单 Task Join。一侧 Single、另一侧多分区不能直接逐分区 Join，须显式广播或交换 |
| 桶合并与复用 | M 桶合成 N 个读取组须有完整映射；既有 `bucket % N` 规则仅在 M 为 N 整数倍且 Hash 合同一致时可用。不能据桶数整除就推断计算等价 |
| Filter / Project | Filter 保留分区；Project 只经直接值映射传播，隐藏键仍在输出且身份一致才可用。排序仅在实际局部计算保序的证明下传播；不从逻辑 Filter/Project 名称推断 Worker 必然保序 |
| Join 输出 | Inner 可传播经证明的对应键；Semi/Anti 与外连接按保留侧分别定义，NULL 扩展侧不套用 Inner 规则。未迁移类型清除属性、显式选择已接通的完整域方案或报告能力未恢复；该设计不要求保持全部旧语义支持 |
| 聚合 | complete/final 分组键满足聚集要求后才能分区内计算；输出只保留能映射到分组值的保证。partial 不承诺分组全局唯一；状态列与最终标量不可互换 |
| Union / 集合操作 | 不自动继承任一父 Hash/顺序；保留每次输入的行袋次数。需要完整 NULL/重复值语义的区域可作为 Single 区域保留 |
| Window / Sort / Limit | Window 要求分组聚集和组内排序；无分区窗口需完整域。Sort 只建立已执行范围内的顺序；LIMIT/OFFSET/TopN 保留全局消费和必要嵌套顺序，不能逐分区应用全局 offset |

插入 Exchange 后默认清除输入顺序，重新推导父输出；随后满足局部排序要求。Range Exchange 本身不声明桶内已排序。相同前缀排序是否满足由方向、NULL/比较语义和局部读取保证共同判断，不跨越未证明的物化读取保序边界。

<a id="独立的分布式-pp-优化器"></a>
## 分布式物理策略与必要准备

SparkPlanner 选择分布式物理实现，QueryExecution 的准备规则满足输入分布和排序要求，再交 RDD、Stage 和 Task 展开。关闭可选规则后仍需合法计划，字段、完整输入域和计算资格校验始终执行。具体策略和准入见[Spark 物理计划参考](../reference/spark-plan.md)，规则实现见[优化器参考](../reference/optimizer-framework.md)。

### PP 职责与 Spark 对照审视

本节维护当前职责边界；2026-11-05 在 `4bada02f` 上补核 Hash 属性及复用选择。此前 `d15a4c1f` 的审视不作为当前全部算子的执行验收。节点接口已有 `required_inputs()` / `derive_output_properties()`，委派统一 Visitor 是 C++ 组织方式，不是缺失算子职责。plan 拥有输入要求、输出事实及兼容判断；独立优化器选择实现和 Exchange 省略范围；prepare 统一满足要求；RDD/Stage 只展开已选计算、读取及原生证明，不再次选择 Join 策略。

| 检查项 | 对照结论及当前边界 |
|---|---|
| 输入分布/排序与输出属性 | Spark 算子分别声明要求及输出事实；本项目已具备对应接口，保留 Visitor，不做类层次重写 |
| Hash 复用开关 | 属性始终推导，独立策略资格控制是否保留额外 Exchange；关闭复用不清空真实输出事实 |
| 广播连接 | Spark 保留 streamed 分布，并可扩展 Inner 的等值键。本项目沿用通过原生片段和执行计划复核的直接 probe 列，包括具有完整来源证明的复合键 Broadcast。省略 Exchange 要求实际 Hash 键及其桶归属满足下游要求。 |
| Filter/Project 与 Shared | 已有直接 ValueId/类型/比较语义校验及共享槽位重绑；共享证明边界和备选键完整重映射仍单独处理 |
| Hash Join | 支持受证明的有序元组布局；Inner 保留两侧独立候选，Left/Right 及对应 Semi/Anti 仅保留合法侧，FULL 不推导多分区 Hash；不凭连接名增加证明 |
| Sort / Limit / TopN | 当前全局实现沿 Single 或显式 Range 路径；局部 Sort 尚未普遍传递 Hash。这是后续属性/原生证明核对项，不在本次顺带扩展 |
| Aggregate / Window | 聚合阶段由 bridge 选择并冻结，prepare 满足分布；普通 Window 按分区键聚集，无分区仍需完整 Single 域；已证明的全局聚合/排名使用独立分解，不能将普通 Window 门禁放开 |
| 本地执行与 Stage | Spark 算子含本地执行实现；本项目 DuckDB 执行原生片段，PP 描述分布式合同，另有原生树/读取证明。保留这项架构差异，不迁入 JVM/codegen 或自建 Hash 表 |

本次实际对照 Spark **v4.0.1** 的 [SparkPlan](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala)、[BroadcastHashJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)、[QueryExecution](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala)、`SparkStrategies.Aggregation/JoinSelection`、`BaseAggregateExec`、`WindowExecBase`；测试阅读 `BroadcastJoinSuite` 的 HashPartitioning/PartitioningCollection、后续 Join 无 Shuffle 与关闭广播对照、扩展数量限制。采用属性事实与输入要求分离、统一分布准备及 probe 属性保留；保留独立复用开关、普通单键证明、文件 Exchange 和 DuckDB 局部执行差异。上游测试未运行，其他算子测试未据此宣称已迁移。普通失败和重试仍使用既有 Stage/Attempt、完整广播读取及输出选择，不修改恢复权威。 原生列来源另对照固定 DuckDB v2.0.0 的 `LogicalJoin::GetColumnBindings`、`LogicalProjection::GetColumnBindings` 和 `RemoveUnusedColumns` 的 Inner 普通等值 RHS→LHS 直接列替换（不适用于 NULL-safe 比较），沿现有输入绑定和直接列证明接通，不以输出列名推断来源；未运行 DuckDB 上游测试。

Window 候选服务和选择器通过 plan 值合同交接；候选编号只在本次同步调用有效，不是持久身份。桥接保留表达式安全、Window 规格、直接键、投影绑定及 codec 证明，优化器不解释原生表达式。选择器只能返回已提供候选，每窗口至多一项；虚构窗口/函数/上界或重复选择报合同错误，无选择器不插入局部候选。生产组合层显式连接选择器并保留现有默认开启和最小上界首次命中语义，不新增 row_number 优先、统计收益门槛或 TopK 回退。选中局部候选仍需 Task/Worker 按真实树验证，线协议和完整域不变。

正常路径为 build（窗口证明→选择回调→原生构造）→ 可选物理选择及 Hash 利用记录 → 必要 prepare → partition → 可选代表选择 → 强制校验及 stage。物理策略与必要准备沿 Spark 规划链交接，原生片段只负责计算资格和任务局部实现。实际构建接口与范围见[优化器参考](../reference/optimizer-framework.md)。

开源对照固定 Spark v4.0.1：实际读取 `JoinSelectionHelper.getBroadcastBuildSide/canBroadcastBySize/getSmallerSide` 和 `JoinSelectionHelperSuite`，`ReuseExchangeAndSubquery.apply` 和 `ReuseExchangeAndSubquerySuite`，`EnsureRequirements.ensureDistributionAndOrdering`；Hash/Window 拆分另读其满足/共同分区分支、`PlannerSuite` 分区反例，以及 `InferWindowGroupLimit.apply/extractLimits` 和 `InferWindowGroupLimitSuite` 的开关、AND 上界、同规格多排名及不支持函数反例。采用选择与要求补齐分离、独立开关、原输出映射及已有边界复用；沿用本项目 DuckDB 类型、文件 Broadcast、查询内原生证明和独立合同校验，不导入 JVM 运行时、完整 Catalyst 规范化或新的恢复机制。未运行上游测试；完整成本搜索、AQE 和调度恢复不属于这次源码检查范围。

<a id="6-模块职责"></a>
## 模块职责

owned 计划、节点、属性及复用合同校验归 plan；分布式可选决策归独立 optimizer 模块；必要合同准备和 RDD/Stage 展开归 master 规划；DuckDB 树、原生会话、区域工厂和 codec 归 native_planning；Worker 负责固定输入执行和候选发布。入口以 owned 值和回调组合各层，不拥有第二份物理决策。原生会话必须覆盖构造、重绑定和编码生命周期，公共协议与调度不持有 DuckDB 内部对象。源码和依赖统一见[模块参考](../reference/modules.md)。

<a id="8-执行失败与生命周期"></a>
## 执行、失败与生命周期

PhysicalPlan 不持有可变 Worker/Attempt、当前物理位置或选中输出状态。源读取继续固定；任务与 Attempt 分开；Worker 成功仅产生候选，仍由 master 选择有效输出。阶段准备、编码、网络提交、任务成功、查询成功和结果消费是不同边界，沿[master](master.md)、[Worker](worker.md)及[分布式执行](distributed-execution.md)合同。

已物化选中边界参与修订时作为固定输入，保留 generation、Attempt 和原桶读取组证据。改变未执行部分策略须重新校验物理图、生成对应 Stage/Task，并沿原激活围栏安装；不能因为有 PhysicalPlan 就宣称安装已原子化或支持 master 重启接续。首期不扩展这些保证。

<a id="9-架构验证要求"></a>
## 架构验证要求

结构审查核对唯一物理决策权、字段/端口映射、完整输入覆盖、冻结计算合同和下层不重选策略。运行验证分别观察行袋、类型、顺序、错误与取消；复用另需观察实际生产次数和读取映射，AQE 另需覆盖选中输出、generation 与激活围栏。无 ORDER BY 不要求行序一致。测试范围和运行入口由[测试规则](../testing/README.md)维护；设计本身不豁免构建和行为验证。

<a id="10-开源依据与保留差异"></a>
## 开源依据与保留差异

现行 C++ Spark 规划链的底稿是 Spark **4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e**，固定归档和逐文件证据归[移植清单](../reference/spark-porting.md)。下表保留既有端口图/原生桥接方案记录的源码对照与当前差异，不裁剪长期框架的移植范围；分布模块新增的实际核读范围、接口和待核对项见[分布对应](../reference/spark-porting.md#distribution)。其他条目不因本次核查变成新链路已实现或重新验证的证据。

| 既有源码/测试对照 | 对应机制 | 当前差异及长期调整 |
|---|---|---|
| [partitioning.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)：Distribution、Partitioning.satisfies、HashShuffleSpec/Coalesced 相关定义 | 要求与保证分离，满足与共同布局兼容分离；合并后保存原桶布局 | 永久 Distribution/Partitioning/ShuffleSpec 按源类及 Expression 合同移植；现有桶组/HashContract 逐项映射到原生与 lowering 事实；Hash 值计算仍由 DuckDB 提供 |
| [EnsureRequirements](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)：ensureDistributionAndOrdering；[EnsureRequirementsSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala)：键顺序/重复键/子集和不兼容分区相关测试 | 自底向上补交换，协调多输入布局，再满足排序；借鉴负例 | 当前端口属性仅有完整键和受证明单键等有限路径；完整 EnsureRequirements、KeyGrouped、排序/表达式匹配及分区数选择仍须按固定模块移植，不能把当前限制作为最终目标 |
| [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) | partial 与 final 阶段及 final 输入聚集要求显式化 | 状态由 DuckDB EXPORT_STATE/combine/finalize，资格沿已有实现；未据此开放完整 DISTINCT 聚合 |
| [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala) | 规范化后只复用独立 Exchange/子查询边界，保存消费输出映射 | 当前桥接依赖原生值/来源/求值与布局证明；长期采用移植后的 C++ canonicalized 与原生绑定证据，消费输出映射在 lowering 中保留，选中输出权威不变 |

DuckDB 固定 **v2.0.0**，设计依据包含只读原工作区源码归档并核对 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，与 `scripts/bootstrap_duckdb.py` 一致，未复用或修改其构建。实际读取 `src/planner/binder/statement/bind_logical_plan.cpp::Binder::Bind`、`modules/query/execution/src/physical_plan_generator.cpp::ResolveAndPlan` 及 `src/include/duckdb/parser/statement/logical_plan_statement.hpp`：确认已绑定树接入、最大表索引状态、类型/列绑定到局部物理生成的顺序，且 statement 的 Copy/ToString 仍未实现。

另读取 `src/include/duckdb/execution/physical_plan_generator.hpp` 中 PhysicalPlan 的 arena/算子引用管理与 `src/include/duckdb/execution/physical_operator.hpp` 的状态、Source/Sink/Pipeline 接口，作为分布式描述与本地执行对象分离的依据。继续走 ClientContext 提交生命周期，不跨 Worker 传递物理算子对象；未据这些接口宣称跨进程物理算子重建不可能。

以下保留既有设计的具名上游依据和差异，不代表该设计重新审计或运行上游测试。完整 Spark 调度恢复、AQE 激活以及 DuckDB 全部优化、状态和序列化路径不在这些阅读结论的证明范围内。

<a id="101-节点表示选型的固定源码证据"></a>
### 节点表示选型的固定源码证据

Spark 主参照继续为 **v4.0.1**；Velox 的辅助参照固定到 **`944677660a9a50974d3f10179b9540ab63bf3b42`**，由官方仓库 refs/heads/main 查询取得 SHA 后，改用该 SHA 的原始文件读取，以下链接均固定提交。未引入 Velox 依赖，未本地构建或运行任何上游测试。

| 实际读取的来源 | 所读机制/测试片段 | 采用与适配 |
|---|---|---|
| Spark [QueryPlan.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala)、[SparkPlan.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) | output、inputSet、outputOrdering、requiredChildDistribution/Ordering、outputPartitioning、逻辑来源、Unary/Binary/Leaf 类型及执行入口 | 采用节点输入输出与要求/保证合同；不引入 SparkSession、RDD execute、metrics 运行状态到 plan 类 |
| Spark [TreeNode.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)、[ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) | withNewChildren 的输入数检查、mapChildren、transformUp 的子后父替换；具体 Join 的键/build/condition/children 参数 | 采用受控 with_inputs 和 typed 参数；ID DAG 需保留共享，不能直接照抄树遍历；不绑定本地 Hash 算法 |
| Spark [TreeNodeSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala)、[SparkPlanSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/SparkPlanSuite.scala) | withNewChildren 的惰性 children、copy/transform 标签传播；canonicalized plan 不能执行及未降低节点拒绝 | 作为克隆/来源/未决节点边界反例；不据此承诺完整 canonicalization 或移植整个规则框架 |
| Velox 固定提交的 [PlanNode.h](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/PlanNode.h) | PlanNode 的虚析构、ID/outputType/sources/accept；AbstractJoinNode/HashJoinNode 参数和 NULL 模式；AggregationNode::Step；同文件 PlanNodeVisitor overload | 参考 C++ 只读基类/具体类、typed 参数及外部 visitor；lemo 使用 unique_ptr ID 节点表而非 shared_ptr children，保留多端口；不复制 Velox 表达式、folly 或执行器 |
| Velox 固定提交的 [PlanNodeTest.cpp](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/tests/PlanNodeTest.cpp) | findFirstNode/findNodeById/is、重复排序键构造拒绝、NestedLoopJoin 输出类型错误、PartitionedOutput 参数反例、聚合阶段相关构造 | 作为构造/图访问/参数核验的设计依据；不将其字段名唯一性或拒绝重复排序键直接施加到 lemo SQL，后者仍需保留重复列槽和既有语义 |

核对结论：两上游实际采用节点类体系，因此类体系具有直接可参照的组织方式；这不证明 variant 不可行或继承性能更好。lemo 的 ID 图、Region/session、阶段派生与外部 lowering 是因既有职责作出的兼容适配。只读过上述相关片段，未审计 Velox 全套图序列化/执行 lowering 或 Spark 全部改写规则，没有测试/性能结论；后续实施仍按每个机制核对对应固定来源，测试运行可按已确认范围留到独立恢复事项。

### 已有 Exchange 的代表引用

已有 Hash/Broadcast Exchange 的等价候选由固定原生桥接证明，master 在必要准备之后选择只读代表引用，展开任务前重新核验。保留冻结物理/RDD合同图及引用方字段身份，实际展开沿代表前进并裁剪重复独占祖先；逻辑等价不是任意字段或生产者替换权限，不引入新的物化边界、Task协议或运行输出权威。当前准入、开关、正常执行证据及未完成的故障专项见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)。

### 普通聚合的 Complete 接缝

查询级 `state_aggregates=false` 对已准入的普通非 DISTINCT 聚合生成单阶段 Complete；默认仍采用 Spark Partial／Final。Complete 接收原始输入而非导出的聚合状态，DuckDB 执行本地聚合，Shuffle 负责建立完整输入域。全局聚合必须有 AllTuples 请求及一个实际分区；分组聚合必须证明完整组键共置或实际 Single。分组键规范化后的属性身份用于请求分布，FILTER 与结果身份保留。绑定层的实际分布检查不因开关关闭而绕过。

DISTINCT、含 Expand 的聚合及仅键去重保留既有必要准备；本接缝不扩大原生函数、DISTINCT、流式或中间编码支持。上游差异和本轮未运行的断言范围见[查询策略接线](../reference/optimizer-framework.md#spark-规划的优化与执行交接)。
