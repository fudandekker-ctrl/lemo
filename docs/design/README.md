# cspark 架构与模块边界

更新日期：2026-10-23。本文是项目唯一的总体架构设计，取代此前总体设计和路线建议。服务职责、模块边界及成熟设计参考以本文为准。

本文定义目标设计，不代表相关能力已经实现。当前使用方式和协议见[文档索引](../README.md)，实现与验证见[交付索引](../work-items/README.md)。本文不规定源码改造、实施顺序、类名、协议字段或测试命令；实施者按用户授权范围自行分析。

## 1. 目标与设计原则

cspark 面向批处理 OLAP SQL。PG 负责协议接入、会话、SQL 编译及全局初始优化；compute-master 负责分布式执行管理和 AQE；DuckDB 负责节点内优化与计算。持久表使用第三方存储。

先确定服务角色与内部模块边界，再串起基本原型，随后逐模块完善能力。成熟机制直接沿用，只有系统之间的交接需要适配，不重新发明协议、通用调度或事务算法。

| 能力 | 确认采用的设计方向 |
|---|---|
| 接入、会话和编译 | 复用 PostgreSQL 服务端机制 |
| 元信息 | 沿用 Doris 的 Catalog 对象模型与管理设计 |
| 分布式执行、调度和 AQE | 参照 Spark 的成熟机制 |
| 节点内计算 | 复用 DuckDB 的实例、连接和执行能力 |
| 表访问与发布 | Iceberg、Hudi 复用各自原生读写和事务机制；无事务表按来源契约读写，TX 不是计算框架的必经入口 |
| Shuffle | 统一职责契约，默认内置，允许第三方替换 |

“复用”不强制所有服务采用同一种语言，也不表示整体移植参考系统。具体依赖版本、库接入方式和产品选型由实施时确定，不改变本文职责边界。

支持带事务的表与无事务表是目标范围，不要求统一事务模型。Iceberg、Hudi 的适配分别遵守各自原生语义，普通文件表不因接入框架而获得事务保证。当前 Iceberg、本地 Parquet 与受限 Hudi COW 原型接入分别记录，不从目标设计推导已实现能力。

不承诺 Spark API、完整 PostgreSQL SQL/协议兼容、全部 Iceberg/Hudi 特性或跨表原子事务。不支持的能力明确拒绝；设计、实现和验证分别表述。

## 2. 组件、角色与部署

组件表达大职责边界，角色表达运行时承担者，模块表达内部能力。角色与进程不是一对一关系；公共模块也不必有独立服务。

| 组件 | 服务角色 | 责任 |
|---|---|---|
| 前端 | frontend | PG 协议、会话、编译优化、计划适配、路由和结果返回 |
| 计算控制 | compute-master | 集群资源、执行规划、AQE、调度和查询协调 |
| 计算执行 | compute-worker | 输入准备、DuckDB 计算、任务状态及输出发布 |
| 元信息与表访问 | Catalog、格式适配；按需使用 transaction-manager（TM/TX）封装 | 名称、稳定表身份与定位 / 固定读取、原生写入和发布结果确认 |
| 中间数据 | Shuffle 控制与数据角色 | 中间输出登记、存储、读取、统计和释放 |

基本原型部署：多个 frontend、一个 compute-master、多个 compute-worker；Catalog 与当前 Iceberg TM 可以同进程部署。TX 不要求成为所有来源共用的独立服务，格式适配可直接调用原生库或服务；移除或替换 TX 封装不应改变计算算子、阶段划分和调度算法。默认 Shuffle 控制能力在 master 侧、数据服务在 worker 侧；也允许第三方独立服务。同机、同进程不改变职责归属。

TableFormat、Scan/Split、FileIO、类型与计划契约是公共模块，不另设常驻服务。

```mermaid
flowchart TB
    C[PG 客户端] --> F[frontend：PG 接入、会话、编译与适配]
    F <-->|表定义| CAT[Catalog]
    F <-->|固定 Schema 与读取引用| A[表适配：Iceberg / Hudi / 无事务来源]
    F <-->|自有计划、查询状态、结果、取消| M[compute-master：资源、规划、AQE、调度、协调]
    M <-->|任务、状态、输出声明| W[compute-worker：DuckDB]
    W <-->|中间数据| S[Shuffle 数据服务]
    M <-->|输出位置、有效统计、释放| S
    M -->|有效写入结果| A
    A <-->|格式要求的定位或条件更新| CAT
    A <-->|按来源使用原生事务或发布机制| N[原生库或服务；当前 Iceberg TM 为一种封装]
    W <-->|固定来源、待提交文件| STORE[(第三方持久存储)]
```

图中的双向连接表达交接关系，不冻结同步/异步调用、传输协议或进程拓扑。frontend 是独立服务角色，但复用 PG 时允许其内部采用 PG 原生进程模型。

## 3. 前端与自有计划

前端内部结构、两段 adapter、公共依赖与独立演进原则见[PG frontend 整体设计](frontend.md)。

frontend 是基于 PG 的接入与编译服务，可部署多个。它负责：

- 复用 PG 的连接、认证接入、协议处理、会话、预处理语句及 Portal 机制。
- 完成解析、绑定、类型与函数解析、改写和初始规划；规划考虑分布式属性、成本及后端能力。
- 经适配器转换为 cspark 自有计划，检查语义和执行能力。
- 将计划及上下文交给 master，关联查询身份，转发结果、错误和取消。

内部模块为 PG 接入与会话、PG 编译优化、自有计划适配、后端路由与查询代理。适配器负责语义转换和必要等价展开，不成为与 PG 并列的全局优化器。PG 的单机成本模型不能直接视为已完成分布式优化。

自有计划表达固定来源、计算操作、稳定字段引用、类型及可空性、初始分布要求、Exchange 和结果要求。它不预先绑定 Worker 或 Attempt，也不要求 frontend 生成 Stage 和任务。局部 DuckDB SQL 是执行适配产物，不是唯一全局计划表示。

编译使用与固定读取上下文匹配的表定义。PG 目录是 Catalog 的映射或缓存，不是另一套业务元信息权威；PG 内部对象、指针和 OID 内存布局不跨服务传递。

frontend 持有客户端连接与协议会话；后端查询状态属于 master，业务表事务状态由相应原生系统决定，格式适配或其 TX 封装负责关联和确认。PG 内部事务可以继续服务编译与目录映射，不决定业务表可见性。事务命令只能映射到已支持的 cspark 语义，不能因 PG 接受命令就声明后端支持。

### 3.1 常驻 PG frontend：实现约束

采用固定 PostgreSQL 17.4 服务端及原生进程/协议模型，保留真实 backend，维护可重放核心补丁，在 Portal 分派层替换业务执行入口。部署初始化与扩展构建和服务启动分开；正常查询不启动新的私有 postmaster、Python 或构建过程。

业务关系通过受控 Catalog 映射供 PG 原生绑定/权限检查；OID 与 attnum 只用于本地映射，出站使用稳定表/字段身份和每次执行的固定读取引用。优先采用外部表映射；使用占位表必须围栏本地执行和写入，不能让空本地表成为业务结果。映射需在 analyze 前准备，不能依赖 planner hook 创建未知表。

接入点在 PG 编译优化结束后的 Portal 执行分派层。PG 保留初始计划，业务标记随缓存计划复制；adapter 在执行准备入口转换自有计划。业务查询不包装 CustomScan，不进入 PG Executor 的 Start/Run/Finish/End，不建立本地业务算子树。PG backend 继续持有连接、Portal 和协议输出，通过独立 Portal 运行状态、TupleDesc/Slot 与 DestReceiver 返回结果。

Bind/Describe/普通 EXPLAIN 不提交计算；首次实际 Execute 取得固定读取上下文并提交一次，后续 Execute 继续消费同一查询。Portal 清理及事务/子事务错误路径主动关闭远端状态，租约兜底进程死亡。必须显式保留权限复核；不能依赖已绕过的 InitPlan。EXPLAIN、SQL 游标和其他旁路需接入或明确拒绝，不能落回本地业务执行。详细接管及验收见[前端整体设计](frontend.md)。

frontend 向 master 提交自有计划、幂等身份、固定来源、类型化参数/执行配置和认证身份；master 不重新编译 SQL。结果服务提供稳定 Schema、序号与行/字节上限的批次，frontend 不加载 DuckDB 读取 Parquet。提交未知按同一身份核对，游标关闭和 Query 释放分开；租约兜底 backend SIGKILL 和断线，不能仅依赖本地回调。

PG 等待须处理中断，取消在正常清理路径转交 master；不在信号处理器里做 RPC。C++ 适配以窄 C ABI 返回错误，先离开 C++ 栈再进入 PG ERROR/longjmp；资源回调和租约负责兜底，清理错误不得覆盖原错误。错误分类和 SQLSTATE 显式映射，不猜原始错误文本。

PG 本地事务只用于会话/目录，不表示业务表事务已实现。当前只读语句使用 autocommit 或 BEGIN READ ONLY、READ COMMITTED 的逐语句固定上下文；其他业务事务模式、混合系统目录/业务来源、用户函数、临时表及副作用组合明确拒绝。CTAS/SELECT INTO/物化视图及 EXPLAIN 包装不能把业务结果写入 PG 本地数据表；本地用户关系/函数在改写和内联前递归检查。受控 pg_catalog 探测和会话命令可本地执行；语义相关设置需传递或限制。Simple Query 与 Extended Query 分别验收；不能因复用 PG 就承诺完整 PG/JDBC 兼容。当前单机成本模型不等于分布式成本优化。

PG Describe 前将 SUM(integer) 的 cspark DECIMAL(38,0) 语义声明为 NUMERIC 表示；来源 Date 常量采用与会话 DateStyle 无关的 ISO 序列化，文本限定 C collation。Schema 变更拒绝旧执行，管理员同步外部表映射并重新 PREPARE；每次执行刷新 snapshot，不宣称跨表原子读上下文或自动 Catalog 缓存失效。外部参数由 PG 推断类型并解码；Portal 内适配为类型化常量，不改共享缓存计划。内部执行参数及超出既有类型/表达式语义的绑定明确拒绝。

上述约束归入本标准设计；开发映射与实际证据见 [P05 实施记录](../work-items/P05-resident-frontend.md)，不另设平行架构。

## 4. compute-master

master 接收自有计划和查询上下文，不重新解析 SQL 或另建一套初始全局优化器。内部保持四个模块：

| 模块 | 职责及拥有的状态 |
|---|---|
| 集群与资源管理 | Worker 成员、启动实例、注册状态、存活与容量；结合派发预留和心跳核对资源占用 |
| 分布式执行规划 | Dataset 依赖、Stage 划分、任务工作定义、读取规格及 AQE 计划调整 |
| 任务调度 | 就绪任务、Worker 选择、容量占用、Attempt 状态、重试、取消及有效输出选择 |
| 查询协调 | Query 生命周期、阶段依赖与推进、触发 AQE、组织依赖修复、结果交付和跨模块清理 |

集群管理原型管理已启动的 Worker，不承担机器申请、进程部署或自动扩缩容。Worker 重启需区分新旧启动实例；失联不等于旧进程已经停止。原型以槽位控制并发，槽位不自动代表独占 CPU 或固定内存。

执行规划沿用 Spark 的窄依赖连续计算、Exchange 阶段边界和任务读取规格。必要独立物化或语义验收也可形成边界，例如不能让 HAVING 过滤掩盖必须报告的聚合溢出。DuckDB 内部阻塞算子不自动形成分布式 Stage 边界。

任务调度决定在哪里、何时执行；工作定义由执行规划提供。Task 与 Attempt 分开，派发重发不能重复启动同一 Attempt；完整输出经身份和契约验收后才可选用。迟到或失效 Attempt 的结果不能覆盖有效选择。

查询协调组织流程，不重复承担其他模块的决策：它使用调度选择的输出，触发规划模块的 AQE，通知调度执行调整，并在写入时向相应表适配交付有效结果。它不解释原生事务状态机；当前 Iceberg 路径由 TM 封装承接。上游输出丢失由它协调必要依赖修复。

AQE 仅使用当前有效物化结果的统计，调整尚未执行的下游工作，保持快照、类型和结果语义；已经运行的任务不原地改变。规划调整与所依据的输出必须对应。行数、存储字节、网络累计量和运行内存分别表达。

### 4.1 基本定义与 Spark 对应

采用 Spark v4.0.1 作为执行管理机制的固定移植参考版本；分布式管理尽量按其原有代码结构、对象分工和控制流程移植为 C++，适配点明确记录，不另建一套仅概念相似的调度框架。不引入 Spark JVM 运行时或承诺其 API 兼容。cspark 的常驻 master 同时管理共享 Worker 集群和多个查询，覆盖 Spark 集群管理的一部分职责以及 Driver 内部执行管理职责，不能只参照 Standalone Master。

| 基本对象 | 定义与所有者 | Spark 参考 |
|---|---|---|
| Worker 成员 | 集群模块持有的执行节点记录，区分稳定节点身份、进程启动实例和注册代次 | Standalone Worker 注册、Executor 成员管理 |
| 资源视图 | 集群模块持有容量、派发预留及 Worker 报告的占用，供所有查询共享 | WorkerOffer、SchedulerBackend 的资源交接 |
| Query | 查询协调持有的一次已接纳执行，关联固定计划、上下文、Stage 及结果生命周期 | ActiveJob；不要求 SQL Query 与 Spark Job 一一对应 |
| Stage 定义与依赖 | 规划模块生成的连续计算片段及其上游数据要求，与运行状态分离 | DAGScheduler、Stage、ShuffleDependency |
| Stage 运行 | 查询协调持有依赖满足、提交、完成及依赖修复状态 | DAGScheduler 的阶段推进 |
| TaskSet | 调度模块接收的一批属于同一 Stage 执行轮次、输入已就绪的物理任务 | TaskSet、TaskSetManager |
| Task 与 Attempt | Task 定义工作，Attempt 记录一次实际执行及其 Worker 绑定；调度模块拥有运行状态 | Task、TaskInfo、TaskSetManager |
| 有效物化结果 | 已验收并选中的输出身份、位置和统计；查询协调维护引用与失效关系，调度拥有 Attempt 选择决定 | MapOutputTracker 与 DAGScheduler 的输出跟踪 |

这里定义的是目标职责契约。基础调度保持 DAGScheduler、TaskSchedulerImpl、TaskSetManager、SchedulerBackend 的可追溯对应：DAG 层推进所有依赖已满足的 Stage，TaskScheduler 统一组织活跃 TaskSet 的资源竞争，TaskSetManager 拥有单个 Stage 执行轮次内的任务状态，Backend 处理成员/资源交接与任务传输。独立就绪分支不因 Stage 遍历顺序或同批其他分支未完成而等待；完成事件经输出验收后才能推进下游。基础实现中计划及任务集合固定，任务因失败而重试不改变工作定义；小 Shuffle 合并、倾斜拆分及其他动态任务改写统一属于后续独立 AQE 工作，不放进基础调度器。

### 4.2 集群资源与派发契约

Worker 注册建立当前启动实例与注册代次的有效关系；心跳维护存活及占用视图。重启或重新注册后，旧关系上的状态报告、资源释放和输出声明不能修改新关系。租约超时停止向该成员派发，是否仍有旧任务执行须另行核对。

原型以槽位作为任务准入单位，一个运行中的 Attempt 占用一个槽位。所有查询使用同一个资源账本，不能各自根据容量快照决定占用。可派发容量扣除已占用和已预留资源；同一 Attempt 的预留与心跳占用须按身份核对，只扣一次。容量下降时停止超额准入，不据此假定现有任务已退出。

派发顺序为：选择候选 Worker、原子预留容量、发送指定 Attempt、确认接收或核对未知结果。明确拒绝和确认终止后可释放；派发超时不证明未启动，须保留其占用可能性并核对。重复派发同一 Attempt 不得重复执行或重复扣费；创建新 Attempt 与重发同一 Attempt 分别处理。每个预留按完整执行身份和注册关系释放，重复释放无副作用。

Drain 只停止新任务准入，已有任务可以结束；失联影响调度可用性，输出是否丢失由其实际存储位置和可用性判断。集群模块报告成员及资源变化，任务重试由调度模块决定，上游依赖修复由查询协调组织。

### 4.3 规划、调度与协调的交接

正常执行链路为：接纳 Query → 规划 Stage DAG 与固定物理 Task → 找出输入已就绪的 Stage → 提交 TaskSet → 预留并派发 Attempt → 验收并选择输出 → 登记物化结果 → 推进下游 → 交付结果与清理。

| 交接 | 输入与结果 | 决策边界 |
|---|---|---|
| 查询协调 → 规划 | 固定来源、自有计划及上下文 → Stage DAG、计算片段、Task 输入输出要求 | 规划决定做什么，不绑定 Worker 或 Attempt |
| 查询协调 → 调度 | 就绪 Stage 的 TaskSet、查询归属及取消状态 → 接纳或拒绝 | 协调判断依赖是否满足，调度判断何时、何地运行 |
| 调度 ↔ 集群 | 候选资源、Attempt 身份 → 预留、有效性检查、核对及释放 | 集群维护共享账本，调度选择 Worker |
| 调度 ↔ Worker 客户端 | 已绑定的任务描述 → 接收确认、运行状态、候选输出或失败 | 传输仅负责通信；执行及幂等接收属于 Worker |
| 调度 → 查询协调 | 已选择输出、任务集完成、失败或输入不可用事件 | 普通执行重试留在调度层；依赖丢失上报协调层 |
| 查询协调 → 物化状态 | 已验收选择及失效身份 → 当前可用结果与引用 | 不能从目录扫描或迟到报告另选输出 |

计算定义、调度运行状态和物化状态独立保存。运行状态变化应由各自所有者串行裁决；跨模块通过命令和事件交接，避免共同修改同一份 Task 或 Stage 状态。事件必须能关联 Query、Stage 执行轮次、Task、Attempt 及相关 Worker 注册关系；具体字段与编码在实现协议中确定。

### 4.4 生命周期与不变量

以下是概念状态，不规定现有协议枚举名称或持久化格式：

- Query：已接纳 → 执行中 → 成功 / 失败；取消经取消中到已取消。请求取消先阻止新派发与重试，再组织在途终止。写入只有提交确认成功才可成功，结果消费和资源释放单独跟踪。
- Stage 执行轮次：等待依赖 → 就绪 → 已提交 → 完成 / 失败 / 已取消。已完成输出丢失时保留原轮次事实，通过新的执行轮次组织必要重算，不让旧事件完成新轮次。
- 物理 Task：待调度 → 执行中 → 成功 / 失败 / 已取消。可重试 Attempt 失败不直接将 Task 判为失败；成功要求存在唯一有效输出选择。
- Attempt：已创建 → 已预留 → 派发中 → 已接收 / 执行中 → 成功 / 失败 / 已取消。通信超时表示观测不确定，不是自动的终态；取消请求也不等于执行已终止。

完成事件可以早于接收确认或运行报告到达；状态处理不能依赖网络严格按此顺序交付。重复事件幂等处理，迟到事件按身份和执行轮次校验，不回退终态。失败报告、取消和成功输出竞态由调度所有者裁决；Query 取消已被接受后，不再发布查询成功结果。

一个物理 Task 同时只选用一个完整 Attempt 的输出。有限次数的可恢复失败可以创建新 Attempt，错误分类与重试预算明确表达；语义或协议错误不能无限重试。Worker 丢失先处理相关 Attempt，再核对输出可用性；上游输出不可用时仅修复必要依赖，失效 Stage 执行轮次的在途工作退役或取消。

按 Spark 的 TaskSetManager.handleFailedTask / DAGScheduler.handleTaskCompletion 分工：任务内基础设施失败由任务集管理者组织重试；FetchFailed 使当前 Stage Attempt 失效，将输入身份交 DAG 层核对、失效对应生产者输出并重新提交缺失任务。已验收且仍有效的分区结果可以保留；多个消费者报告同一输入丢失不能重复失效已经替换的 Attempt。修复只阻塞必要依赖，不通过排空整个查询或递归调用执行器来推进，无依赖的兄弟分支继续调度。

Stage 执行轮次由持久生命周期边界分配并原样关联 TaskSet 及其完成/失败事件；单个 Task 的 Attempt 编号跨轮次保持单调。失效 TaskSet 即使仍有在途任务，也不能选择迟到输出或完成新轮次；资源只有确认终止后释放，无法确认时保留占用可能性。旧轮次撤销排队项按完整 Attempt 身份核对，不能删除新轮次同一物理 Task 的排队项。节点重启/注册代次围栏与 Stage 轮次围栏共同生效，不互相替代。

错误是否重试、是否计入任务失败次数和兼容性总 Attempt 上限分别表达；Worker 协议无法区分的通用 SQL/输入错误保持永久错误，不按诊断文本推断可恢复性。取消或终态停止新的接纳、派发与重试，恢复路径也遵守同一取消围栏。


初始调度采用查询 FIFO、查询内就绪 TaskSet 队列，并允许后续查询使用前序查询暂时用不上的容量。队列策略不持有工作定义或改变依赖。公平池、推测执行、自动扩缩容和 AQE 拆并独立演进；基础抽象不以实现这些策略为前提。

## 5. compute-worker 与 DuckDB

Worker 是薄执行容器，内部模块为任务与 Attempt 管理、输入准备、DuckDB 实例与连接管理、执行适配、输出发布与清理。

每个 Worker 默认一个长驻 DuckDB 实例，并发任务使用独立连接。实例线程、内存和 spill 为共享预算，不默认为每 Task 独占份额，也不代表进程 RSS 硬限制。SQL 内部并发、线程调度、内存管理、spill 和连接临时对象直接复用 DuckDB，不再自建一套计算调度或 SQL 隔离系统。

实例资源配置在启动时确定；可选 spill 上限直接传给 DuckDB，不代表输入、候选输出和发布恢复文件的总磁盘配额。执行器保留原始错误诊断，并在 DuckDB API 提供时携带结构化错误类型；不根据错误文本推断类型，也不把一次可恢复 OOM 后的可用性推广为所有内部故障都能恢复。

执行适配器将 Stage 计算片段转换为 DuckDB 可执行操作；一个物理 Task 可以使用多条语句。DuckDB 可优化片段内部，不改变全局分布契约。任务取消定位到目标连接，并停止该任务后续语句及成功发布；不能关闭整个共享实例。

正常 Task 不在执行前全量扫描输入做数据质量检查；Reader 按固定 Schema 和读取范围处理读取、格式及类型错误，DuckDB 报告计算错误，Writer 保证输出契约与完整发布。Stage 间消费已选择的完整输出，继续校验身份、完整性和 Schema；不重复逐行预检上游结果。Reader/Writer 的进一步抽象及异常分类独立完善，不作为恢复全量预检的理由。

Worker 管理 DuckDB 外部的分布式资源：Task/Attempt、输入下载、网络操作、不完整输出和发布状态。调用方正确释放连接及结果句柄；任务临时对象使用连接局部对象。任务结束不销毁实例，也不整体删除共享 spill 目录。

Worker 只校验容量并执行 master 分配的工作，不做全局任务放置。它发布候选输出，master 验收并选择有效输出；表文件由 TM 决定提交，Shuffle 输出按下游及查询生命周期释放。

## 6. 元信息服务

元信息是独立服务角色，对外采用参考 Doris 的 Catalog → Database → Table/Column 描述与管理能力。服务契约与内部保存、加载方式分离：Doris 用于目录管理和对象接口；内部 Iceberg 表的详细定义以原生元信息文件为权威，外部表代理来源系统。客户端不依赖服务内部采用 SQLite、元信息文件还是远端接口。分区、分桶描述映射 Iceberg 的 PartitionSpec / PartitionField / Transform。本文不展开数据索引或 transaction；表格式原生事务及现有 TX 封装边界仍见第 7 节。

### 6.1 对象模型与权威归属

```text
CatalogManager
  └─ Catalog
       ├─ InternalCatalog
       │    └─ Database
       │         └─ InternalTable → Column、PartitionSpec
       └─ ExternalCatalog
            └─ ExternalDatabase
                 └─ ExternalTable → 远端表定义的映射
```

这些名称表达对象职责，不冻结 C++ 类名或 ABI。沿用 Doris 的内部目录组织、公共访问接口、内部/外部实现分层、名称与 ID 查找、加锁管理和恢复流程；内部表不移植 Doris OlapTable 的原生存储实现。

| 对象 | 内容与责任 | 权威及保存方式 |
|---|---|---|
| CatalogManager | 创建、修改、卸载、查找 Catalog，维护 ID 与名称映射并恢复对象 | 保存目录身份与配置；名称映射可从权威记录重建 |
| InternalCatalog | 内置内部目录，管理 Database 集合 | 本地权威；目标采用一个内置内部目录 |
| ExternalCatalog | 外部连接器类型、配置、远端访问和缓存生命周期 | 本地持久化挂接配置；远端库表定义仍以来源为准 |
| Database / ExternalDatabase | 表名称的组织范围及属性 | 内部保存权威定义，外部按需发现与映射 |
| InternalTable | 稳定表 ID、名称、格式和元信息入口；对外提供完整表描述 | cspark 管理表生命周期与目录入口；Iceberg Schema、字段 ID、分区规格、快照及表属性以原生元信息文件为权威，对象仅加载映射 |
| ExternalTable | 本地与远端名称、来源身份、表描述及格式信息 | 本地代理和可失效缓存，不独立修改远端表定义 |
| Column | 稳定字段 ID、名称、类型、可空性等 | 从表定义权威来源加载；Iceberg 表不在目录数据库另存可独立修改的列定义，字段引用不依赖名称或序号 |

内部/外部表达管理权，Iceberg/Hudi/普通文件表达格式，两者分开。内部表可以使用 Iceberg 格式；外部 Catalog 也可以代理远端 Iceberg 表。内部 Iceberg 表直接使用原生元信息文件，不在目录数据库重复维护权威 Schema 或分区规则；内存对象与缓存绑定所加载的元信息版本。没有原生表定义的普通文件来源，须由其适配明确权威定义的保存方式，不因统一接口获得 Iceberg 语义。

Database 对应现有单层 Namespace；PG database/schema 与业务命名空间的具体映射另行明确，不据同名概念假设语义相同。当前 local/default 命名及目录管理协议见 6.7；目标内置目录不据此改名。外部表代理的本地 ID 与远端对象身份分别表达，不能将名称生成的缓存身份视为远端表删除重建后的稳定身份。

“外部不存”指不持久化维护独立权威表定义，不排除连接配置、必要身份映射和可重建缓存。外部加载采用 Doris 的惰性初始化和连接器访问方式；缓存命中、失效与重新加载不能改变远端权威归属。卸载外部 Catalog 不取得或行使远端文件生命周期所有权。

### 6.2 对外描述与能力契约

元信息服务统一名称解析、对象描述、管理请求和错误语义；表格式、持久化和连接器实现可替换，不要求调用方理解内部类或文件编码。下面定义语义内容，不冻结 RPC 方法名和字段编码；后续实现变更须保持契约，必要协议演进显式版本化。

| 描述 | 必需语义 |
|---|---|
| Catalog | 稳定身份、名称、内部/外部类别、连接器类型、配置版本、可公开属性与能力；不返回明文凭据 |
| Database | 所属 Catalog、名称、身份或来源身份映射、属性 |
| Table | 完整名称、稳定身份及来源身份、管理归属、格式、Schema、布局、存储/元信息定位、定义版本引用与能力 |
| Column / Schema | 字段身份、名称、类型、可空性及 Schema 版本；保留来源类型与转换限制 |
| 布局 | 分区规格、变换及参数、默认/历史规格引用；无法等价映射时显式标记来源语义 |
| 版本引用 | 目录修订、表定义版本、原生快照等分别表达；不将不同来源的版本号强制等同 |

表描述中的 Schema 和布局须来自同一可识别的定义版本；描述响应说明版本及刷新语义，不把缓存中的“当前”宣称为始终最新。支持查询当前描述；历史描述是否可取由来源能力决定。取得某个定义版本不自动固定本次执行的数据视图。

| 能力组 | 服务操作与语义 |
|---|---|
| 发现与解析 | 列举、按名称/身份查找、描述、存在性查询；列举支持有界批次及续取语义，不暗示并发变更下跨页原子视图 |
| 目录管理 | 内部目录访问、外部 Catalog 挂接/配置修改/卸载；内置目录受保护 |
| 库管理 | 创建、描述、修改属性、删除；非空删除及级联规则显式定义，默认不隐式级联 |
| 表管理 | 创建、改名、修改定义、删除；请求明确管理范围与预期版本，删除目录登记与删除数据的语义分开 |
| 刷新 | Catalog/Database/Table 级失效与重新加载；说明刷新范围，不改变来源权威 |
| 能力发现 | 按 Catalog/Table 返回可执行的操作及限制；描述支持不代表扫描或写入支持 |

上述是目标能力集合，不要求每个连接器全部实现。能力判断结合来源、服务实现及权限；只读来源可以仅支持发现、描述和刷新。元信息 Schema/布局变更能力不等于业务数据写入或多语句事务能力。错误至少区分非法请求、对象不存在、已存在/版本冲突、不支持、无权限、来源不可达/IO 和结果未知；不可达不能解释为不存在。管理请求携带可核对的操作身份，重放与冲突语义明确，成功、失败和结果未知分别返回；提交及恢复算法不在此展开。

### 6.3 实现与第三方表适配

目录层借鉴 Doris 管理对象身份、名称、父子关系、连接配置和生命周期。详细表定义经统一加载接口取得：内部 Iceberg 表解析当前元信息入口并加载原生文件，第三方表由连接器读取来源 Catalog/服务或格式元信息，然后映射到统一描述。目录的当前元信息入口需要受控更新，不能依靠扫描目录或挑选最大文件名猜测当前版本。

内部 Iceberg 表的 Schema、PartitionSpec、快照和格式属性只在原生元信息中拥有权威表示；服务可缓存反序列化结果，不建立可独立更新的第二份数据库记录。目录身份和入口的持久化与详细元信息文件的持久化分别负责，修改详细定义走来源原生机制，不能仅修改本地 Table 对象。更换缓存、持久化后端或连接器不改变上述对外描述、能力及错误语义。

第三方表为目标范围，通过 ExternalCatalog 挂接，外部 Database/Table 按需发现。连接器负责名称/身份映射、类型与布局转换、版本获取、能力声明、刷新及来源错误映射。连接器类型和表格式分别表达：同一格式可以通过不同目录来源发现。外部来源保留权威，挂接、缓存和卸载不取得远端数据所有权。无法保真映射的类型、布局或操作明确拒绝或标记限制，不能静默丢弃语义。

### 6.4 分区与分桶描述

采用 Iceberg 风格的结构，将 bucket 作为分区变换纳入同一份规格，不建立 Doris 原生 Partition → Tablet → Replica 对象树。

| 对象 / 字段 | 含义 |
|---|---|
| PartitionSpec.spec_id | 一份分区规格的身份 |
| PartitionSpec.fields | 有序 PartitionField 集合；空集合表示无分区 |
| PartitionField.source_id | 来源列的稳定字段 ID |
| PartitionField.field_id | 分区字段自身 ID，与来源列 ID 分开 |
| PartitionField.name | 分区字段名称 |
| PartitionField.transform | identity、year、month、day、hour、bucket[N]、truncate[W] 等变换及参数 |
| 表的 default_spec_id 与历史规格集合 | 当前默认规则及解释历史数据所需的旧规则 |

例如订单表的列 2 为 order_date、列 3 为 customer_id，规格 7 可以包含 `(source_id=2, field_id=1000, name=order_day, transform=day)` 与 `(source_id=3, field_id=1001, name=customer_bucket, transform=bucket[32])`。

规格表达规则，实际分区表达 `spec_id + 类型化分区值元组`；文件由格式适配关联对应规格和分区值。元信息目录不因保存规格而全量扫描、复制所有分区或文件清单。一个 bucket 可以包含多个文件，不等于一个 Task、Worker、Dataset 分区或 Shuffle bucket。

分区规则变更产生新规格并保留解释旧数据所需的历史规格；默认规格与历史规格分开，不能以覆盖旧规则代替演进。来源字段类型、变换输入/输出类型、参数、NULL 处理和哈希语义必须匹配。外部分区规格优先保留来源原生 ID；缺少原生身份时由适配明确映射规则，不伪造兼容性。

Iceberg bucket 的哈希语义属于变换契约；Hive 分桶、Doris hash distribution 不因列和桶数相同就等价于 Iceberg bucket。能等价表示的来源映射到公共规格；不能等价表示的保留来源描述并明确能力限制，不强行套用 bucket。保存某种变换不表示 Reader、Writer 或规划器已支持它；未知或未支持规则不得用于错误裁剪或写入。

### 6.5 管理流程

| 流程 | 对象与步骤 |
|---|---|
| 创建内部 Database/Table | 解析完整名称 → 查找内部父对象 → 加锁并检查同名/前置条件 → 校验 Schema、稳定 ID、分区规格和属性 → 通过原生机制形成详细表定义并登记目录身份/入口 → 发布到名称/ID 查找结构 → 返回描述 |
| 挂接外部 Catalog | 校验类型和配置 → 分配身份并持久化挂接信息 → 注册外部对象；远端连接及库表按需初始化，不要求挂接时全量遍历 |
| 访问内部表 | 按 Catalog/Database/Table 解析 → 解析元信息入口并加载对应版本（可使用版本缓存） → 返回 Schema、格式定位及布局描述 |
| 访问外部表 | 解析外部目录 → 取得 Database/Table 代理 → 使用有效缓存或调用连接器加载 → 映射 Schema、分区规格及定位 → 返回统一表描述 |
| 修改内部表定义 | 检查身份、预期版本与合法性 → 经来源原生机制发布新定义及受控更新入口 → 使相关描述缓存失效；历史分区规格按需要保留 |
| 刷新外部元信息 | 使相应 Catalog/Database/Table 缓存失效 → 下次访问重新加载；不在本地伪造远端 DDL |
| 外部 DDL（后续能力） | 按连接器能力接受或拒绝 → 转发远端操作 → 确认结果并失效缓存；本节不定义事务过程 |
| 卸载与恢复 | 卸载外部目录释放本地连接和代理，不删除远端表；恢复时加载持久化权威对象与挂接配置，重建查找结构，外部缓存按需恢复 |

沿用 Doris 的对象管理与并发保护职责，持久化适配 cspark 当前环境，不要求移植 Doris FE 的 Env、EditLog 库或 HA 部署。管理变更的成功答复必须对应持久化证据；失败或未知结果不能发布为成功定义。外部连接失败与对象不存在分别报告，不因 nullable 查找而混淆。

统一表描述供 PG 绑定与优化使用，包含管理归属、稳定身份、Schema、表格式、定位、版本引用和分区规格；PG 目录仅为映射。缓存描述不等于一次执行的固定读取上下文，执行前仍须由表适配取得与 Schema 匹配的固定来源。

### 6.6 固定读取与执行交接

普通元信息描述用于发现、绑定和优化；执行准备通过表适配取得固定读取引用，并使 Schema/布局与该读取上下文匹配。目录服务不维护另一套逐文件可见性状态，Task 不逐文件询问目录服务是否可见。

Iceberg v2 路径为：固定 snapshot → 读取 manifest list → 裁剪并读取相关 manifests → 生成数据文件、适用 delete files 和读取范围 → 形成 Dataset/Task 扫描输入。元信息可在 HDFS 或对象存储中，物理文件存在不代表对该快照可见。一个规划阶段可确定所需固定视图，但不等于一次文件 IO，也不要求全表文件清单一次驻留内存。扫描可并行、缓存或惰性展开；删除信息须由支持的 Reader 正确应用，不能只枚举数据文件就宣称结果正确。

任务重试沿用原固定读取上下文；新提交不改变在途查询视图。固定引用的有效期、释放和文件保留由相应读取契约约束。其他来源按能力提供快照或固定清单及稳定性条件，不伪装成 Iceberg 快照。后续 transaction 可以沿用原生文件元信息描述已提交状态；操作协调与恢复记录属于另一职责，本节不定义其算法。

参考源码固定为 Doris `7126cf65d96ebc43fce0906f51e92c1a2ccf24a6` 的 [CatalogMgr](https://github.com/apache/doris/blob/7126cf65d96ebc43fce0906f51e92c1a2ccf24a6/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、同目录的 InternalCatalog/ExternalCatalog/ExternalDatabase/ExternalTable，以及 catalog/Database；Iceberg `75f9451d9e82500588d3ea075e301810b302a0ff` 的 [PartitionSpec](https://github.com/apache/iceberg/blob/75f9451d9e82500588d3ea075e301810b302a0ff/api/src/main/java/org/apache/iceberg/PartitionSpec.java)、同目录的 PartitionField 与 core/TableMetadata。它们固定本节源码考察依据，不替换既有运行依赖，也不代表整体移植。Doris 的 Tablet、Replica、原生存储版本及数据索引不在本次模型范围。

### 6.7 已实现的首期目录管理契约与目标差距

统一描述与内部提供者的本段实现、v1/v2 兼容及旧数据处理见[元信息服务](../metadata-service.md)。以下保留首期管理契约，未表示 6.1—6.6 全部目标已经落地；当前已接入本地外部 Iceberg/Hudi 的只读目录发现与描述，见[外部目录实现](../external-catalog.md)；HMS/REST/远端来源、外部固定读取执行、分区执行及完整 DDL 仍未实现。Catalog 与 TM 同进程，权威状态仍分别归属。首期沿用本地无分区 Iceberg v2；Catalog 提供目录、命名空间的创建/列举/描述，命名空间属性整体替换及空命名空间删除，表创建/发现/描述/存在性查询。Catalog 改名与卸载维持受限管理。配置描述返回固定类型、管理标志、配置版本和 warehouse；不开放任意连接器配置。

名称由 Catalog、单层 Namespace、Table 三段组成，服务端使用结构化名称；大小写敏感，不做隐式折叠。客户端允许一至三段名称，一段使用显式默认 Catalog/Namespace，两段使用默认 Catalog，默认值为 local/default。各段采用现有 ASCII 字母、数字、下划线、连字符规则，长度 1—128；不支持带点或 SQL 引号标识符。PG 的标识符解析仍归 PG。旧建表自动创建 Namespace 的行为保留。

管理变更的显式 operation ID 在服务 root 内全局唯一，与 TM 操作身份分离；规范化参数、目录变更和成功回执在同一 SQLite 事务提交。同身份同参数重放成功，不同参数报 Conflict；失败不留下成功回执，结果未知通过原身份重放确认。Namespace 属性整体替换，内部 exists 及影响存储位置的 location 禁止设置。最后一个 Catalog 禁止卸载，防止重启隐式重建。目录改名与卸载不得遗留 Namespace、表或事务证据；Namespace 删除不级联，存在表、读写历史证据时拒绝。

表描述返回稳定 table ID、完整名称、格式、所有权、Schema/字段 ID、Schema ID、Catalog revision、snapshot ID、元信息位置和表位置；不扫描 manifest/数据文件，不建立读取 pin。它是观察接口，不能替代 TM acquire 的固定读取契约。首期仅返回已支持的自有 Iceberg 表，所有权不从任意数据源类型推导。外部表注册、表删除/改名、Schema DDL、PG 自动发现、SQL DDL、GC 和 HA 留待后续。

## 7. 表读写、原生事务与可替换 TX 封装

框架支持 Iceberg、Hudi 这类带事务的表，也支持普通文件集合等无事务表。不预先定义覆盖它们的通用事务状态机；格式适配复用各自原生机制，按能力接受或拒绝操作。TX/TM 是可替换的实现封装，不是所有表的必经入口，也不因为统一调用入口而产生跨表、跨格式或多语句原子事务。

| 来源 | 读取责任 | 写入与可见性责任 |
|---|---|---|
| Iceberg | 固定原生快照、匹配 Schema，正确解释数据与删除 | 原生 Iceberg 写入及提交；当前使用 C++ TM 封装 |
| Hudi | 固定原生可见 timeline/file-slice 视图及 Schema，按读取模式解释 base/log | 原生 Writer、索引、timeline 发布、冲突与恢复 |
| 无事务表 | 固定本次来源清单及 Schema，声明文件稳定性条件 | 按来源声明的方式生成和发布结果；不承诺表事务原子性 |

### 7.1 与前端、计算的交接

frontend 使用与固定读取视图匹配的 Schema 编译；master 按该来源规划执行，任务重试不重新解析 latest。固定来源并不自动保护文件不被外部 cleaner 删除；适配须声明保护机制或保留配置与最长查询时长。多表分别固定来源不表示同一时刻的跨表快照。

master 负责 Task 重试、完整有效 Attempt 选择及结果交接，Worker 负责计算和指定 Writer 的执行；它们不解释 metadata 指针、instant、Catalog CAS 或原生事务状态机。格式 Writer 的键、分区、分布、索引、副作用和重试限制由适配表达。不能假设任意 Parquet 加文件清单就构成合法表写入，也不能认为选中成功 Attempt 自动清除了失败 Attempt 的原生状态。

计算完成、输出发布和表提交成功分别表达。写入结果不限于文件路径；格式专有载荷及版本由适配解释。事务表只有取得原生提交证据后才报告成功；无事务来源按自己的发布契约报告结果，不伪造事务状态。

逻辑操作、Query、Task/Attempt 和原生提交引用分别关联。相同操作身份必须核对完整请求；本地去重不替代原生提交确认。Unknown 先确认，不能根据超时或本地无回执直接判断失败、换身份重写或清理。放弃、回滚、历史维护与对象删除遵守原生协议和所有权边界。

### 7.2 当前 Iceberg 实现的保证

当前 Catalog/TM 使用独立 C++23 服务，复用 iceberg-cpp 的固定快照扫描、追加、覆盖、单表事务和冲突重试，通过 SqlCatalog/CatalogStore 接入 SQLite。表指针、不可变回执及写入终态在同一底层事务内发布，是这一适配的具体保证，不要求 Hudi 或远程系统实现相同 SQLite 原子事务。

本地无分区 v2 单语句单表的实现与验证以 [iceberg-cpp 接入](../iceberg-cpp.md)为准。有效 Attempt 交接、读取 pin、Unknown 确认和受限回收仍保留；不据此声称支持 delete files 执行、完整维护、PG DML 或任意外部 Catalog 共同写入。

### 7.3 TX 的替换边界

替换或移除当前 TX 封装时，固定读取、原生提交、结果确认及恢复仍由相应适配或原生服务承担，计算算子、SQL 计划语义和调度算法不随之改变。无事务表可直接走固定文件输入与结果发布路径。

### 7.4 隔离与跨表事务的边界

单表固定读取、单表原子发布、跨表原子提交和跨表一致快照是不同保证。跨表原子提交既包括两个 Iceberg 表或两个 Hudi 表，也包括 Iceberg 与 Hudi 的组合；含义是一个逻辑操作对所有目标表全部生效或全部不生效。分别调用各表 commit 不构成这种保证，不能以补偿回滚冒充原子提交。当前没有跨表原子提交、多语句业务事务或全局读时点。

多表查询可以分别绑定来源，但每张表固定自己的快照不等于取得全局一致快照；具体入口能否混读不同格式，以该入口的实现和验证为准。PG 的 BEGIN/COMMIT 不自动映射为多个原生表的联合事务。

TX 封装可替换，不表示原生事务职责可删除。格式适配仍须负责固定可见视图、写入所需上下文、Attempt 副作用隔离、原生发布、Unknown 确认和恢复；master 仍只拥有计算与有效 Attempt 选择。无事务表继续按自己的来源及发布条件工作，不因接入同一接口获得上述单表事务保证。

### 7.5 当前实现映射与后续约束

当前 Hudi COW CLI 已实现原生文件固定读取、单客户端 bulk insert，以及同机共享目录上的 Worker 原生句柄写入与协调端统一提交。窄的 prepare/confirm 回调和不透明 native-write context 用于交接，没有统一 Iceberg/Hudi 的内部事务状态机；Hudi instant、native stats、marker/finalize 和 epoch 围栏留在适配器内。具体限制及未完成项以使用说明和交付记录为准，不从本节推导 MOR、并发写者、物理多机或常驻 PG 写入已实现。

后续增加来源或写入入口时，应先明确其读取固定方式、发布成功证据、Attempt 重试副作用和恢复所有权，再验证原生引擎互操作；只有实际重复需求出现时才提炼公共接口。不为尚未支持的跨表事务引入全局事务管理器。

具体 CLI 原型、读取成本和验证边界见[Hudi 与无事务表原型](../open-tables.md)。

当前接口中的 Iceberg metadata/snapshot、文件交接与本地恢复字段保留为已有实现，不直接升格为通用契约。先验证两种真实格式的接入，再按实际共同需要做最小抽取；不预先冻结公共插件 ABI，不把实现切片或验证状态写成总体设计承诺。

## 8. Shuffle

Shuffle 职责为中间数据写入、完整发布、存储与索引、范围读取、统计和释放。默认控制能力在 master 侧、数据能力在 worker 侧；第三方实现通过相同契约接入。计算数据路径为 Worker → Shuffle 数据服务 → Worker；master 不常规中转或全量镜像 Shuffle 数据。同机可走本地快路径。

读写契约区分逻辑数据身份与当前位置，并表达 Exchange、生产 Attempt、桶及可独立读取边界。读取范围承接多个桶合并，以及桶内生产者输出或独立段的部分读取；具体实现能力和最小粒度须明确，不假设任意字节范围均可解码。

master 调度选择有效 Attempt；Shuffle 保存并提供数据及统计；AQE 决定下游读取映射。统计仅将已选完整输出计入有效规模，不合计失败和重复 Attempt。空结果与未知统计分开。

任务结束不等于 Shuffle 可释放，查询协调根据依赖及恢复需要组织释放。Worker 失联不直接证明独立 Shuffle 数据丢失；输出不可用时向 master 报告，由执行层组织重算。Shuffle 不决定表事务、Join 策略或任务拆并算法。

## 9. 公共模块与核心抽象

### 表与存储访问

| 模块 | 职责 | 使用边界 |
|---|---|---|
| TableFormat / 表适配 | 固定读取、扫描、Writer 约束、原生发布和结果确认；无事务来源按其能力接入 | 按职责服务 frontend、master 和 Worker，不强制经 TX |
| Scan / Split | 将固定文件集合组织成合法读取范围 | master 生成源任务，Worker 执行分配范围 |
| FileIO | 持久存储访问、规范化对象身份及后端能力 | 按需服务表格式、计算及事务模块 |

frontend 获取编译所需 Schema、固定来源引用和规划属性，不要求编译前枚举全部文件。master 按已固定读取视图获取文件与 Split，不改读 latest。Split 策略可配置，文件、范围及格式边界分别表达，不将文件数绑定到 Worker 数；格式适配负责避免遗漏与重复。

### 执行与基础契约

| 抽象 | 定义 |
|---|---|
| Dataset | 有统一 Schema、逻辑分区、生成依赖及分布/排序属性的数据集定义，不要求已落盘 |
| Exchange | 显式数据重分布，具有独立方式、键语义和目标布局 |
| Stage | 按分区展开、具有输入输出边界的一段连续计算 |
| 逻辑 Task | 由逻辑分区确定的工作及输入输出要求 |
| 物理 Task | 可派发的具体读取范围、计算片段和输出契约 |
| Attempt | 某个物理 Task 的一次实际执行 |
| 物化结果 | 有效输出块、来源身份、位置及统计，与计算定义分开 |

Dataset 与 Stage 不固定一一对应。文件、Split、逻辑分区、Exchange bucket、物理块、Task、Worker 和槽位不能混为一个“分区数”。各 Exchange 独立表达布局；任务读取规格与桶数分开，支持默认一对一以及语义合法的拆并。拆分聚合或 Join 时所需额外合并、复制或配对必须进入计划。

公共库还包括类型、Schema、表达式、稳定身份、自有计划及版本化任务/结果契约。类型、函数、存储、表格式和安全能力通过明确接口扩展；不预先冻结插件 ABI。类型/函数同名不代表跨 PG、DuckDB 与 Shuffle 的比较、Hash、NULL、排序、时区或溢出语义相同。不确定、副作用或非确定性计算的重排及重试受语义约束。

### 9.1 分布式计算模型：已确认决策

本节为 2026-10-22 讨论确认的目标契约，沿用本文职责边界，不表示已经实现。实施范围见[计算计划交接](../work-items/M02-master-worker-compute.md)，当前实现及验证状态见 [M02 交付](../work-items/M02-result.md)；后者不改变本节职责约束。目标是补齐 master–worker 的基本分布式计算架构，不开展性能基线、缓存复用或 AQE。

Dataset 是不可变的、带 Schema 的分区数据集合描述，可以描述源数据、未执行的中间数据及物化结果所对应的数据定义；不是文件集合或某个算子的附属运行对象。Operator 描述 Dataset 之间的转换。便于理解时可将 Dataset 类比为带 Schema 的 RDD，但不引入任意对象 RDD 编程接口，也不承诺 Spark SQL Dataset API 兼容。

计算图和接口允许多输入、多输出，具体算子按语义约束。每个算子具有稳定输入、输出端口，端口关联 Dataset；Filter 可以一入一出、Join 两入一出、Union 多入一出。一个派生 Dataset 具有唯一生成端口，一个 Dataset 可被多个下游引用；源 Dataset 关联固定来源。图分支引用不等于一个算子真正产生多种输出，也不自动承诺共享执行或缓存。

| 对象 | 权威内容 | 不应包含 |
|---|---|---|
| Dataset | 身份、Schema、逻辑分区、已保证的分布与排序属性；可保存生成端口引用 | Worker、Attempt、实际下载位置、查询运行状态 |
| Operator | 输入输出端口、转换语义、类型化表达式与端口数量约束 | Worker 放置和资源预留 |
| Dependency | 引用父 Dataset，表达分区依赖性质与父分区映射 | 数据位置与有效 Attempt 选择 |
| Exchange | 独立身份、重分布方式、键语义、目标布局与输出要求 | 调度队列和表提交决定 |
| 局部计算计划（计算片段） | 有 Schema 的输入输出端口及可由单个任务本地执行的计算 | 跨机器对象指针或必须重新解析的 SQL 文本 |
| Stage 定义 | 计算片段、边界输入、任务展开与输出契约 | 执行轮次、重试历史和当前输出位置 |
| 分区读取规格 | 来源范围或逻辑中间数据的读取要求 | 提前选定的物理文件位置与生产 Attempt |

### 9.2 Dependency、Exchange 与 Stage：采用 Spark 机制

固定参考 Spark v4.0.1，不另行发明依赖与阶段划分算法，也不混用另一套 Flink 运行时模型。沿用 `Dependency`、`NarrowDependency.getParents(child_partition)` 和 `ShuffleDependency` 的基础组织方式。窄依赖不限于一对一；具体父分区集合由对应转换规则确定。多父输入不自动意味着宽依赖或 Shuffle。

Exchange 是计划中的显式重分布，Shuffle 是承接相应交换的执行机制。Hash Exchange 沿用 ShuffleDependency 的组织思路；Broadcast 参考 SQL 广播 Exchange 的分发方式，不强行归入普通 Hash ShuffleDependency。Gather 表达汇入单个消费分区的要求，不与局部聚合算子混为一体。

各 Exchange 独立拥有布局。Hash 键由稳定字段/类型化表达式表达，键类型、NULL、Hash/比较语义和桶数明确；Broadcast 消费者需要完整输入；Gather 按要求读取所需全部分区。数据集已有分布属性与下游分布要求分别表达，属性相容时不因出现 Join 就机械插入新 Exchange。排序属性同样只记录已保证内容。

Stage 规划沿窄依赖递归收集连续计算，在 Exchange 或必要独立物化/语义验收边界停止；多个 Dataset 可以进入同一 Stage。DuckDB 内部阻塞算子不是分布式阶段边界。必要的溢出等语义验收不能被下游过滤掩盖。Stage 划分本身不申请资源、不确定 Worker。

图有多个消费者时，未承诺缓存或共享执行的纯计算可以重复展开；副作用和非确定性语义不能借此随意重复、重排或重试。不能支持的组合须在派发前明确拒绝。多输出及多消费者是否合并在同一物理 Task，由执行规划决定，不由调度器推断。

### 9.3 计划下发与 DuckDB 交接

确认采用：master 决定分布式物理计划，DuckDB 决定计算片段内部的局部物理实现。Task 携带可序列化的类型化局部计划及输入绑定；不规定必须将计算转回 SQL。DuckDB 原生对象在 Worker 本地构造，不跨进程发送绑定了连接、目录或函数指针的内存对象。

```text
PG 编译与自有计划适配
  → master：固定来源、分布要求、Exchange、Stage 与分区任务
  → 序列化局部计划 + 本任务边界输入 + 输出契约
  → Worker：本地输入/字段/函数绑定
  → DuckDB 原生逻辑计划
  → DuckDB 局部优化、物理计划生成与执行
  → 按计划将输出交给 Shuffle 或结果发布
```

master 固定任务读取范围、分布式依赖、计算语义、字段类型和输出 Schema/分布。DuckDB 可以选择本地算子实现、做保持契约的局部优化并管理向量化、线程、内存与 spill，但不能改变输入范围、全局 Exchange 或输出分布契约。Worker 内部绑定不是重新选择全局业务表、快照或 SQL 语义。

#### DuckDB v1.4.3 源码核对结果及待验证限制

以下约束来自 v1.4.3 源码核对。2026-10-22 已通过官方动态库及匹配头文件的原生扫描、过滤、投影、聚合入口聚焦验证，见 [M02 实施进度](../work-items/M02-progress.md)；这些入口证据不代表 M02 的 SQL 主路径迁移及完整验收已完成：

- `LogicalPlanStatement(unique_ptr<LogicalOperator>)` 可以包装 DuckDB 原生逻辑算子树；其 Binder 接收已经具备必要类型和绑定的计划，不替我们补全任意未绑定表达式。
- 对象形式的 `Connection::PendingQuery(SQLStatement)` 可以进入 Planner、逻辑优化器、`PhysicalPlanGenerator` 和 Executor。优先验证这条完整生命周期路径，不绕过 ClientContext 直接驱动裸物理算子。
- Worker 适配器必须处理扫描函数及其 bind data、稳定字段到 ColumnBinding 的映射、标量/聚合函数解析、类型和空值语义、根输出类型。计划根 Schema 必须与分布式契约核对。
- `LogicalPlanStatement::Copy()` 与 `ToString()` 未实现；普通 Prepare 流程、查询验证及某些扩展重绑定路径可能触发复制。不得将当前 `duckdb_prepare(SQL)` 原样替换后就宣布接通，也不能忽略扩展配置对路径的影响。
- 该 Binder 默认生成 `col0` 等结果名；字段身份、别名和可空性须由适配层及输出校验明确衔接。
- `PendingQueryResult` 提供执行推进和结果读取；连接 `Interrupt()` 走 ClientContext 的中断状态。必须实测任务级取消、连接复用及异常清理，不能从源码入口存在直接推广为所有阶段均可取消。
- M02 使用 checksum 固定的官方动态库及同版本源码归档头文件，`bootstrap_duckdb.py --cpp` 可重现安装。原生桥接明确依赖该版本的 Connection/DataChunk C 句柄表示；不是稳定 ABI，也不由本机链接成功推广到其他平台。当前原生运行验证为 macOS ARM64；Linux 此路径未验证。
- 普通入口承接一个逻辑计划根及查询结果，不自动支持任意多根、多输出执行图。由执行规划与适配层实现所需输出根/Sink，运行时按端口发布。具体方案须通过验证后确定。

原生 Relation/语句对象也有不经完整 SQL 文本解析的构造路径，但不等价于已绑定逻辑计划。不要为了方便把已确认的直接计划接入目标悄悄退化为 SQL 字符串生成；如果主路径遇到实际阻碍，先提交精确源码、错误和可复现证据，再说明适配选项。

### 9.4 分区读取与物化绑定

分区读取分两层：规划层表达逻辑要求，运行层选择和绑定实际物化输出。

| 读取种类 | 规划描述 | 运行绑定 |
|---|---|---|
| Source | 固定来源与合法文件/Split 范围 | 本次任务可读取的精确对象或范围 |
| Shuffle | Exchange 身份、目标桶及所需生产者范围 | 当前有效生产 Attempt 的完整输出块、位置与校验信息 |
| Broadcast | 广播输入身份、完整输出集合要求 | 有效完整数据的位置与可用性 |
| Gather | 要求汇入的逻辑分区集合 | 对应有效输出块 |

读取规格按输入端口区分，不以扁平文件列表和 `left_input_count` 代替一般输入模型。Exchange 桶、逻辑 Dataset 分区、物理输出块和 Task 数量分开表达；第一版按固定计划工作，不实施 AQE 拆并。格式不支持的任意字节切分不得伪装成合法读取范围。

物化绑定在派发前根据已选择的完整输出生成。输出丢失后沿同一计算图和分区映射重算必要生产者，再重新绑定位置；Dataset/Operator 定义不因某个 Worker 失联而改写。原有查询快照、尝试编号、取消围栏、Stage 轮次和恢复预算继续生效。

### 9.5 输出与执行管理的界限

输入/输出数量、端口 Schema、输出分布、消费关系及是否形成任务边界，由执行计划决定。调度器只执行这些工作定义，不能重新解释 SQL 操作或自行发明多输出策略。

每次物理执行以明确端口报告候选输出。计划指定的必需输出完整发布和验收后，master 才能选用该 Attempt；不得把同一 Task 不同 Attempt 的输出混在一起。表发布由相应适配承接，事务表以原生提交结果为准，不把 Task 成功等同于表写入成功。分布式状态及资源占用不进入 Worker 本地算子定义。

### 9.6 关系示例与接口职责

以过滤后的 A 与 B 按 k Join 后再按 k 聚合为例：

```text
D_A → Filter → D_AF → Hash Exchange X ─┐
                                     Join → D_J → Aggregate → D_R
D_B ───────────────→ Hash Exchange Y ─┘
```

X/Y 的键语义与布局相容时，分区 Join 可消费相应桶；若 Join 输出保留了按 k 的合法分布，后续按 k 聚合不必机械增加一次 Shuffle。若条件不满足，则由分布式规划补上所需 Exchange。采用 Broadcast 方案时，由计划改用完整小侧输入的消费关系，不由 Worker 自行切换全局策略。具体算子组合仍须满足函数及聚合语义。

| 职责接口（名称不是 ABI 承诺） | 输入 → 输出 | 所有者 |
|---|---|---|
| 校验计算图 | Dataset/Operator/端口/Schema → 合法性或明确拒绝 | 公共 plan |
| 查询父分区 | Dependency + 子分区 → 父分区引用 | 依赖定义与 master 规划 |
| 划分阶段 | 计算图 + 分布要求 → Stage DAG 与局部计划 | master 规划 |
| 展开任务 | Stage + 分区 → 局部计划引用、读取规格、输出契约 | master 规划 |
| 绑定输入 | 读取规格 + 当前有效物化结果 → 实际输入 | master 执行管理 |
| 构造和执行本地计划 | 局部计划 + 绑定输入 → 候选端口输出 | Worker / DuckDB 适配 |

参考源码：[Spark Dependency](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Dependency.scala)、[DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[ShufflePartitionSpec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala)、[DuckDB LogicalPlanStatement](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/parser/statement/logical_plan_statement.hpp)、[逻辑计划绑定](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_logical_plan.cpp)、[ClientContext](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/client_context.cpp)、[PendingQueryResult](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/pending_query_result.cpp)。

## 10. 角色间交接与状态归属

| 交接双方 | 契约内容 |
|---|---|
| frontend ↔ Catalog / 表适配 | 表身份与定位、匹配 Schema 和固定读取上下文 |
| frontend ↔ master | 自有计划与上下文、查询身份、状态、结果、取消和释放 |
| master ↔ Worker | Task/Attempt、输入读取规格、计算片段、输出契约、状态和输出声明 |
| Worker ↔ Shuffle | 数据写入、完整发布、范围读取 |
| master ↔ Shuffle | 输出位置、与有效输出对应的统计、可用性和释放 |
| master ↔ 表适配 | 已验收有效写入结果、发布或原生提交结果 |
| 表适配 ↔ Catalog / 原生系统 | 对应来源的版本选择、原生发布、冲突和结果确认；当前 Iceberg 经 TM 调用 Catalog 条件提交 |

协议会话和 PG statement/Portal 归 frontend；集群、查询、阶段和调度运行状态归 master；本地连接与执行资源归 Worker；中间数据归 Shuffle；名称与定位归 Catalog；格式元信息及业务事务以对应原生系统为权威，适配或其 TX 封装保存协调与恢复记录。保存引用不意味着取得对方状态的管理权。

用户身份与权限上下文贯穿编译、元信息、数据访问和提交，路由或适配不能绕过权限；明文凭据不进入计划、任务及诊断。具体身份系统接入由实施者细化。

## 11. 基本原型的协作链路

1. 客户端连接 frontend；frontend 结合 Catalog 与来源适配获取固定上下文，复用 PG 编译并转换自有计划。
2. master 接纳计划，按固定来源规划 Split、Dataset、Stage 和任务，将就绪工作交调度。
3. Worker 使用独立 DuckDB 连接执行计算片段，完整发布候选输出并报告。
4. master 验收并选择有效输出，推进下游；需要自适应时调用规划模块，按新读取规格继续调度。
5. 只读结果经 frontend 返回。原型允许最终结果物化后分批读取，不要求跨阶段流式执行。
6. 写入查询将 master 选定的有效结果交来源适配；按其发布契约确认结果后才能向客户端报告写入成功，事务表须取得原生提交证据。
7. 计算完成、结果消费完成和资源释放分别表达；取消先停止后续派发与重试，再组织在途取消和安全清理。

本节只定义协作，不规定源码迁移步骤，也不意味着原型必须立即支持全部 SQL、AQE 或写入能力。

## 12. 范围与实施时细化事项

基本部署先单 master，多 frontend、多 Worker；Catalog/TM 可合并部署。高可用、多 master 所有权、客户端断线恢复、自动扩缩容、复杂公平调度、推测执行、完整协议兼容和跨表事务均不作为基本原型前置。

以下由实施者在不改变职责边界的前提下细化：库与语言接入、固定参考版本、具体类和字段、传输及编码、持久化后端、缓存一致性机制、读取格式、资源阈值和验证方案。第三方支持范围需核实；不以设计参考代替实测兼容或容量证明。

既有重试、取消、恢复与写入能力属于实现资产，本文不授权删除或扩大它们，也不以恢复专项设计为所有正常链路的前置。

## 13. 文档维护与交接

本文只维护架构与边界，不维护源码映射、逐卡实施计划或实时能力矩阵。实施者先读本文及仓库 AGENTS.md，再核对实际代码与本次授权范围，自行制定实施切片。调整角色职责、状态归属或跨模块语义时更新本文，不追加并列总体设计或互相覆盖的补充段落。

- [使用与协议索引](../README.md)：当前入口、接口、依赖和限制；现有协议不是目标架构的上限。
- [开发进展](../development/README.md)：当前工作、下一步、待办与阻塞；任务开始和结束时更新，不将设计目标直接视为开发排期。
- [实现与验证索引](../work-items/README.md)：对应制品的历史交付与证据，不作为新任务授权。
- [历史资料](../history/README.md)：过往路线、能力盘点与验收，只用于追溯，不规定当前目标或实施顺序。

成熟设计参考入口：[PostgreSQL 协议](https://www.postgresql.org/docs/17/protocol.html)、[Doris CatalogMgr](https://github.com/apache/doris/blob/branch-3.0/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、[Spark DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[DuckDB 实例与连接接口](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb.h)、[Iceberg TableOperations](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/TableOperations.java)。这些是参考机制入口，不是新增或变更依赖版本的指令。
