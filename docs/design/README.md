# Lemo 总体架构

产品展示名为 **Lemo**，命令、源码命名空间和构建目标使用 `lemo`，环境变量前缀使用 `LEMO_`。
对外角色统一为 `frontend`、`master`、`worker`、`metadata`。默认入口和研发主线为 [DuckDB Frontend](frontend.md#duckdb-frontend)。PostgreSQL 和 Spark SQL 均为尚不成熟的实验性兼容前端，分别通过 `frontend pg` 和 `frontend spark-sql` 显式选择。后端继续借鉴 Spark 的关系优化、分布式规划和 AQE 机制。业务计算以 DuckDB 语义为基准。

正式命名与旧制品不兼容边界见[部署指南](../guides/deployment/cluster.md#名称与兼容入口)。

本文定义系统目标、角色职责和跨模块不变量。详细设计细化这些契约；[源码归属](../reference/modules.md)、[当前能力](../development/capabilities.md)和[源码对照](../work-items/README.md)分别描述实现与机制依据。设计目标不代表已经实现。

## 源码模块与部署角色

源码按八个能力模块组织：foundation（公共基础）、storage（文件/格式/存储）、catalog（metastore、第三方元信息与表事务）、frontend（协议前端）、engine（DuckDB 单机计算）、query（分布式查询）、cluster（成员、容量、派发与 Worker）和 application（产品组装与生命周期）。当前源码与构建边界见[模块参考](../reference/modules.md#模块构建声明的组织)。

query 拥有查询规划、RDD/Stage/Task、查询级及跨查询 TaskSet 调度、Shuffle 有效输出控制与 AQE；cluster 提供成员和容量权威，并承载固定任务。Worker 整体属于 cluster，是 engine 的执行宿主；它不决定全局计划或选中 Attempt。application 创建并连接服务，不拥有 AQE、查询编译或表事务状态机。catalog 负责表状态与提交确认。受管 Iceberg 内表由 Worker 直接写入表存储，详见[受管内表事务](managed-tables.md)。

模块不一一对应进程：master 进程组合 query 与 cluster 控制服务，worker 进程组合 cluster 执行承载与 engine，metadata 服务承载 catalog。跨模块适配位于消费语义的一侧，例如 Catalyst→DuckDB 绑定归 query；公共 Task/成员合同和 Worker 的查询执行适配保留明确接缝，不为目录调整增加进程或 wire 协议。

## 目标与语义边界

Lemo 面向批处理 OLAP SQL。多个 DuckDB Frontend 副本各自解析和绑定读查询，经 Master 从独立元信息系统取得固定来源。PG 沿用 PostgreSQL 的协议、会话、解析绑定、权限检查和必要改写。Spark SQL CLI 在可信进程中维护本次调用的会话，按顺序解析语句，分别检查读来源和写目标。各前端可将查询绑定为 NativeQuery，DuckDB Frontend 还可直接交接[已认证的绑定 LP](planning.md#duckdb-fragment-entry)，由 C++ master 负责全局规划、调度、恢复和 AQE，Worker 内的 DuckDB 负责任务局部优化与执行。

**`develop-execute` 的设计目标**是由 DuckDB 表达关系计算，Lemo 组织多个 DuckDB 实例协作。master 在[统一的 DuckDB 逻辑计划上决定切分](planning.md#duckdb-distributed-planning)，产出[由单机计算片段与 Exchange 组成的分布式物理计划](physical-plan.md#fragment-dag)。query 按[分区依赖展开任务](planning/compilation.md#fragment-task-mapping)，调度器负责派发与恢复。片段内部可以包含多条 DuckDB Pipeline，Lemo 只在片段边界组织数据和执行。

**当前默认实现**由 Master 对普通 NativeQuery 读和只规划 EXPLAIN 优先尝试[单表片段](../reference/configuration.md#single-table-fragments)。未接纳的合法查询与写入输入使用 [C++ Spark 兼容规划链](planning/spark-framework.md)。写入仍沿 Worker Writer 和 Catalog/TM 提交。两条路径的交接边界见[查询规划总览](planning.md#duckdb-fragment-entry)。

<a id="cpp-spark-target"></a>
### 分布式计算设计依据

固定 Spark 源码提供分布要求、分区依赖、Stage/Task、Shuffle 和恢复机制的依据。现行 Dataset/RDD 结构承载的字段身份、分区覆盖与重算约束在片段模型中仍然有效。是否保留独立 RDD 表示取决于这些约束能否完整交接。不承诺 Spark API、流处理或全部表格式功能。节点内向量化、局部物理实现和 spill 由 DuckDB 承担。

<a id="single-engine-execution-boundary"></a>
### 单机 engine 执行边界与性能原则

lemo 不介入 DuckDB 单机内部计算：只提供固定输入和业务所需的原生算子 pipeline，消费其输出并交给下一段。聚合状态合并、finalize、局部内存管理和 spill 由 DuckDB 原生机制承担，不在内核中另造缓冲区、拦截执行或接管资源治理。

Task 切分本身不是序列化或物化边界。本地计算之间交接原生列批次；计算过程中的中间传输与物化由 Shuffle 拥有，不另设通用 Task I/O 编解码层。禁止在边界适配器中逐行/逐值创建单值 Vector、调用通用 BinarySerializer/Deserializer 或套 BLOB 信封；把这些操作移出计算图也不符合本原则。Shuffle 直接消费原生批次，在批次边界计算分区路由，不向 DuckDB 注入自定义逐行路由函数，采用列式或批次存储编码。可选聚合状态布局不受支持时保留合法的完整聚合计划，不以逐行 serde 静默替代。最终结果交付及业务表写入分别遵循其输出合同，不因此增加计算中间物化。

不得为了分布式传输方便，向计算 pipeline 注入自定义 pack/unpack、逐行序列化/反序列化、重复解析或不必要的物化。实际 Task I/O 边界优先引用原生 Vector/批次，保持类型、NULL、选择向量和生命周期；完整身份尽量按文件/流校验。把 serde 从标量函数搬到 I/O 适配器不代表成本已经消除，也不能据 Shuffle 字节减少断言总体性能必然改善。

必要的 SQL 语义兼容、分布式路由或无损类型适配仍须保持正确性。采用前说明原生能力为何不足、最小适配边界和替代方案，并提供对应的正确性与性能证据；不因已有自定义标量函数而默认允许新增同类实现。既有遗留路径须明确记录成本与整改方向，不把“必要的边界适配”扩张成单机计算的第二套实现。当前原生列 I/O 与剩余路由适配的源码核对见[聚合状态与性能适配参考](../reference/aggregation.md#native-io-performance-audit)。

Spark/JVM WholeStage 代码生成、produce/consume 协议及专属包装节点不属于产品职责；普通算子直接交给既有 DuckDB Task 编译，保留必要计划属性、指标和原生输入依赖。

生产计算主体保持 C++ master/worker。既有 Java 表格式适配和显式 JVM oracle 各有独立边界，不引入 JVM Spark/Catalyst/JNI 生产执行链路。

<a id="architecture-change-policy"></a>
### 架构演进

普通算子、类型、函数及兼容 converter 扩展沿现有职责落实。真正违反职责或不变量的变更，应提供调用链、固定源码或复现证据、影响和最小兼容方案，再讨论。不能从当前 converter 的拒绝推断架构不可能支持，也不能由历史任务的临时范围推断永久限制。

## Dataset 对象 API 边界

Lemo 不提供 Dataset 任意对象函数、对象 iterator/group 执行及 JVM 对象聚合状态。未接通的对象执行节点及专属函数、迭代器、GroupState 超时接口已移除。既有逻辑描述可供优化规则和拒绝校验使用，不代表这些 API 已有执行支持；普通表达式适配和 DuckDB 原生聚合仍沿原合同。

## 外部脚本执行边界

批处理 SQL 不执行外部脚本，ScriptTransformation 不在迁移范围内。普通 SQL 函数与部署脚本不受这一边界限制。[SQL 脚本控制流与动态 SQL](../reference/catalyst-logical-plan.md#legacy-sql-scripting)也不在当前批处理范围内。

## 函数执行范围

DuckDB 承担局部原生函数计算。未接通的 Pandas/Arrow 批处理 Map、group/cogroup、Pandas 聚合/窗口和 R 算子不属于当前迁移目标；不为这些节点引入跨语言 runner 或运行环境。既有逻辑函数描述仅用于原生绑定或明确拒绝，不能据其 Python 命名宣称支持 Python 用户代码。[原生标量执行](../reference/spark-plan.md#native-scalar-eval)沿窄 RDD 与封闭 Task 投影执行 NativeScalarFunction，保留类型、参数、求值顺序和输出身份校验。

## 数据源 Read / Write 边界

Lemo 数据源采用一套 Read / Write 能力合同，不承担 Spark V1/V2 连接器兼容。Read 固定来源身份、Schema 和分片，支持的下推由明确能力协商；Write 准备写入模式与输入要求，Worker 生成候选输出，Catalog/事务层继续拥有提交、中止及恢复权威。

生产读取使用 DataSourceRelation / DataSourceScanRelation 描述。表写入由 Query 将输入查询的结果端口绑定到 TableOutput，Worker 生成候选文件，Catalog 负责提交与恢复，详见[受管内表事务](managed-tables.md)。Spark 文件写入命令、专用写入 RDD 和 Hadoop 提交器不属于产品执行路径。保留的 connector 逻辑描述用于分析、身份比较和拒绝校验。实际 SQL 与表写入范围见[能力矩阵](../development/capabilities.md#原生-insert-select-接入)。

## 角色和状态权威

cluster 各角色使用独立的 `conf/`，按需创建 `logs/` 和 `tmp/`，仅 Catalog 在顶层 `data/` 持久保存业务元信息，表文件和最终结果放在远端。历史记录须有容量或期限，临时数据随使用者退役并在重启时回收。验收要求用空白本地盘替换非 Catalog 进程后，保留已提交的表、权限及有效期内的结果，未完成事务和孤立对象能收尾。允许在途查询和会话失效。首次初始化和重启分开，启动时允许重建临时目录，禁止静默创建丢失的 Catalog 数据库或仓库绑定。

接入 Catalog 的 cluster 由 Catalog 保存[读写交接](managed-tables.md#事务权威与写入交接)、[远端结果记录](../reference/result-storage.md)和 Worker 稳定身份。Master 和 Worker 以同一公布地址和配置换盘，资源覆盖值随会话失效。读取保护解除仍需要旧实例退出证据。[PG 登录角色、授权、映射和 DDL 回执](frontend.md#cluster-目录恢复)从 Catalog 投影到新 PGDATA。独立角色配置和临时目录见[部署说明](../guides/deployment/script.md#实例配置与启动入口)。

| 角色/模块 | 拥有的职责 | 交接边界 |
|---|---|---|
| frontend / DuckDB | 默认服务，按部署角色和来源授权，私有使用 DuckDB Parser 和 Binder，转交查询和结果 | 不持有业务目录、查询进度或结果游标权威，不执行用户查询 |
| frontend / PG | 协议、会话、解析绑定、权限、必要改写、Portal 与结果返回 | 不执行业务表计算，不链接 DuckDB 或后端角色实现 |
| frontend / Spark SQL CLI | 本地会话、语句解析、来源与写目标授权检查、结果消费 | 使用部署配置的角色直接连接 master，不提供独立多用户认证 |
| adapter | 将各前端的类型、字段、作用域和消费语义转换为自有描述，保留方言差异 | 关系规划入口归 master，计算语义绑定归 DuckDB；adapter 不选择全局 Join 顺序、分布策略或运行时调度 |
| master 规划 | 组织关系优化、决定分布策略、将分区依赖展开为 Stage/Task、负责 AQE 决策 | 不重新解析业务 SQL；不将 PG 本地算法固化为全局实现 |
| master 调度与协调 | 共享资源、依赖推进、Attempt 选择、恢复、Query 与结果生命周期 | 保持每项状态的唯一所有者，详见 master 设计 |
| Worker / DuckDB | 任务输入、局部优化执行、取消及候选输出发布；标准受管内表候选文件直接写表存储 | 不修改全局输入域、Exchange、字段身份或输出契约 |
| Catalog | 目录对象身份、受控表入口和元信息发布；Schema 的权威按表类型区分 | PG 目录是受控映射，不能成为业务元信息第二权威 |
| 内部 transaction | 新内表复用 Iceberg 原生元信息/事务；lemo 管理选中输出、提交确认、恢复与回收 | 独立元信息进程；业务提交不由 PG 本地事务决定 |
| 外部表适配 | 固定原生读取、提交交接及结果确认 | Iceberg/Hudi 等保留各自原生权威 |
| Shuffle | Exchange 布局、块解析、数据访问和释放；有效位置与统计引用 OutputTracker | 使用调度选中输出，不另选 Attempt |
| 入口组合层 | 注入来源解析、身份授权和表提交回调，组装角色与适配器 | 不另建关系规划、任务调度或表头权威 |

角色不要求一一对应进程。基本计算部署为多个 frontend、一个 master 和多个 worker；内置 Shuffle 随现有计算角色运行，没有独立 Shuffle 服务。在 [common 模式](metadata.md#部署模式与同一实现)下，metastore 是独立的 C++23 服务。在 [standalone 模式](../guides/deployment/cluster.md#单机启动)下，metastore 与 master 在同一进程运行，新实例由启动器管理该宿主、Worker 和 DuckDB Frontend，按需增加 PG 和 Web，目录与事务职责保持不变。实际支持见[元信息服务](../reference/metadata-service.md)。万级成员的组件分工、扩展机制和待验证问题见[大规模组群架构](master.md#large-cluster-architecture)。物理多机、HA 和容量需独立验证。

```mermaid
flowchart LR
    D[默认 CLI] <--> DF[DuckDB Frontend 多副本]
    C[PG 客户端] <--> F[frontend / PG 与语义 adapter]
    CLI[Spark SQL 本地 CLI 与语义 adapter]
    subgraph MASTER[C++ master]
        M[查询服务 / 规划 / 调度 / 协调]
        R[结果游标与读取适配]
        M --> R
    end
    DF -->|固定读取 / 自有计划 / 取消| M
    R -->|可重放结果批次| DF
    F -->|固定读取 / 自有计划 / 取消| M
    R -->|有界结果批次 / 消费错误| F
    CLI -->|类型化查询 / 写入请求| M
    R -->|有界结果批次| CLI
    M -->|Task 与 Attempt| W[Worker / DuckDB]
    W -->|状态 / 候选输出元信息| M
    W -->|选中结果分区按需传输| R
    W -->|选中 Shuffle 块| W
    M <-.->|入口注入的来源与提交回调| CAT[Catalog / transaction / 外部表适配]
    W <--> S[固定来源 / 表存储]
```

图中实线区分控制交接与数据传输，虚线表示入口层注入的能力，并不要求 master 链接 Catalog/transaction 实现。业务表输入只由 Worker 按固定 URI/范围直接读取存储；master 不提供源文件下载服务。正常中间输出在 Worker 之间传输；普通 PG 结果按需经 master 的结果服务返回。正常远端结果由 Worker 使用 DuckDB 适配解码为有界批次，master 只转发批次并维护游标；显式本地文件交付仍可使用本地读取适配，不因此取得重新规划或重算业务 SQL 的职责。仅 DuckDB Frontend 私有链接 DuckDB 做解析和绑定。进程与构建依赖以[模块参考](../reference/modules.md#构建依赖与组装)为准。

所有用户 SELECT 由生产 Worker 将选中分区写入 S3/HDFS，远端确认后发布结果租约。Master 维护消费顺序，通过游标转发有界批次。Shuffle、broadcast 和 spill 按计算生命周期管理。

<a id="plan-evolution"></a>
## 计划分层与执行主链路

符合准入条件的普通读沿 `前端绑定 → NativeQuery → Master 绑定并优化 DuckDB LP → 片段 DAG → Stage/Task → Worker DuckDB` 执行。授权和固定来源先于路径选择。未接纳的查询继续使用 Catalyst LP、SparkPlan 与 RDD。已选择的片段发生错误时，沿原请求处理失败和恢复。

阶段与决策权的唯一总览见[查询规划](planning.md)；字段和属性模型见[数据描述](data-description.md)，物理合同见[物理计划](physical-plan.md)，具体 Binder、原生对象和 codec 接入见[内核参考](../reference/planning-kernel.md)。支持范围以[能力矩阵](../development/capabilities.md)为准。

## 一次查询的端到端阅读路径

以下以 PG 客户端提交的查询为例，按客户地区汇总订单金额，取金额最高的十个地区。`orders` 和 `customers` 表示已配置且获授权的来源；SQL 仅用于解释职责，不是新增能力声明、运行示例或固定物理计划。

```sql
SELECT c.region, SUM(o.amount) AS total
FROM orders AS o
JOIN customers AS c ON o.customer_id = c.customer_id
WHERE o.amount > 0
GROUP BY c.region
ORDER BY total DESC, c.region
LIMIT 10;
```

按下面顺序阅读，可以把查询语义、计算定义、运行状态和数据生命周期串起来。实际策略受来源、统计、类型和优化配置影响，不能从这个例子推断固定 Stage 数量或 Worker 数量。

### 正常执行：从准备到消费

| 阶段 | 本例发生什么、交接什么 | 继续阅读 |
|---|---|---|
| 1. PG 分析与准备 | PG 解析并绑定两个来源、检查关系和函数权限、完成必要改写；adapter 保留 Join 条件、过滤、分组、排序/切片及字段作用域。公共分析协调结果类型，缓存保存描述和参数位置，PlannedStmt 不承担业务计算 | [前端入口与定型](frontend.md#原生-query-入口)、[规划内核集成](../reference/planning-kernel.md#3-pg-入口及多前端) |
| 2. Portal 与固定读取 | Bind 建立 Portal 私有参数；首次实际执行复核权限、刷新并固定两表的来源身份/版本和文件范围，核对准备时的 Schema，再交给 master。Describe 不派发 Task；两表分别固定不构成跨表一致快照，版本引用也不等于文件保留持有 | [来源描述生命周期](frontend.md#来源描述与执行读取的生命周期)、[固定读取](metadata.md#固定读取与执行交接) |
| 3. master 关系与物理规划 | 本例为分组连接，由兼容入口将 NativeQuery 构造成 Catalyst LP，借 DuckDB 绑定计算语义，沿 Spark 优化、Planner 和物理准备选择 Join/聚合/顺序的分布式实现。本例连接键与分组键不同，不能仅因 Join 已分桶就省略按 region 聚集；聚合状态必须与最终金额区分 | [数据分层](data-description.md#各层的数据视角)、[物理属性与满足](physical-plan.md#4-物理属性与输入输出合同) |
| 4. RDD 与 Stage/Task 展开 | 将已选方案落实为源分区、父分区读取和 Exchange 桶覆盖；沿可证明的窄依赖组合片段并展开固定 Task。全局排序/TopN 必须消费满足其要求的完整输入，不能把每个订单分区的前十行直接拼成最终结果。此时尚不绑定实际 Worker 或 Attempt | [构建与-lowering-顺序](planning/compilation.md#5-构建校验与-lowering-顺序)、[依赖与 Stage](planning/compilation.md#dependencyexchange-与-stage采用-spark-机制) |
| 5. master 接纳与调度 | QueryService 管请求和查询生命周期；DAGScheduler 找就绪 Stage，TaskScheduler 组织跨查询资源竞争，Registry 原子预留，Backend 派发带完整身份的 Attempt。依赖未就绪不派发，接收确认不等于任务完成 | [规划与调度交接](master.md#规划调度与协调的交接)、[Task 分配](master.md#task-placement) |
| 6. Worker 执行与下游推进 | Worker 核验请求、取得固定输入并绑定原生片段，DuckDB 做局部物理规划和计算，Writer 按指定布局完整发布候选。master 验收并选择完整 Attempt，OutputTracker 登记后，下游才能消费相应 Shuffle/结果。Worker 不能自行切换全局 Join 策略或另选上游输出 | [Worker 执行](worker.md#task-execution-contract)、[Shuffle 交接](execution/shuffle.md#shuffle-architecture) |
| 7. 结果发布与客户端消费 | Coordinator 交付选中的末端结果，QueryService 管结果游标与保留；frontend 将有界批次编码成 PG 结果，Portal 限行暂停后继续同一次查询。排序与 LIMIT 已由计算片段完成，结果服务不重新运行 SQL 或重新聚合金额；执行成功、客户端读完和资源释放分别确认 | [执行终态交接](master.md#queryservice-与-coordinator-的执行终态交接)、[Portal 与结果](frontend.md#4-portal结果及取消)、[结果协议](../reference/protocols/frontend-master.md) |

以上步骤表示责任交接，不要求实现为七个串行服务或七份计划。不同就绪分支可以并行；若使用 AQE，它只在有效物化已经形成后，按[运行时修订契约](master.md#adaptive-plan-evolution)调整未执行部分，不改变本例固定读取和结果语义。

### 失败、取消与释放：沿原所有者返回

- **准备或规划拒绝：** 权限、Schema、类型或能力不满足时明确失败，不改走 PG 业务 Executor 或另一条编译链；已经取得的来源持有仍按对应来源合同处理，不能把没有 Task 当作没有清理责任。
- **任务或输入失败：** 任务执行重试由任务调度管理；选中 Shuffle 输入缺失由 DAG 按精确身份核对并组织必要补算。新 Attempt 沿原固定输入，不读取 latest；派发超时先按原身份核对，不能直接判定任务未启动。入口见[master 生命周期](master.md#生命周期与不变量)与[分区读取](execution/shuffle.md#分区读取与物化绑定)。
- **取消或断线：** frontend 转交取消/关闭，master 围栏新派发与结果选择，Worker 中断相关连接和 I/O；确认退出后再按各自合同释放资源。取消请求已发送、成员租约失效和旧进程已停止是不同事实，详见[Portal 错误出口](frontend.md#portal辅助线程与错误出口)与[Worker 退出](worker.md#attempt-的本地执行与退出)。
- **结果消费失败与结束：** 已发布结果的消费失败不重跑业务查询；关闭读者、结果租约、中间输出、输入副本和资源预留分别退出。来源 pin 的结束由[可恢复读取作用域](managed-tables.md#自动释放的目标与尚未闭合处)按本地与远端退出证据交接，结果游标关闭不能代替读取结束确认；生命周期终点见下文[完成、保留与释放](#完成保留与释放)。

若把本例结果用于 `INSERT INTO … SELECT`，前面的来源、规划和计算责任保持；末端改为按目标契约写出，再把完整选中集合交表事务适配，取得提交证据后报告成功。Task 成功、PG COMMIT 和 Query 释放都不能代替表提交或授权删除已提交数据，详见[受管写入交接](managed-tables.md#与前端计算的交接)。

## 跨模块交接契约

交接同时传递工作定义、身份与生效条件。接收方完成能力及契约校验后才推进自己的状态；传输成功、请求接纳、计算完成、结果选中及业务提交不能互相代替。下表规定交接边界，字段和版本仍由对应协议维护；当前调用链见[查询执行源码导航](../reference/modules.md#查询执行源码导航)。

| 交接 | 必须交付的内容 | 接收与失败边界 |
|---|---|---|
| 前端 → adapter → master | 已绑定关系、完整输出 Schema、字段与作用域、参数值、求值边界及身份上下文 | 能力不支持时明确拒绝。[PG 入口](frontend.md)保持 Describe 与执行结果类型一致，不传 PG 运行句柄，不回退业务 Executor。[Spark SQL CLI](../guides/deployment/frontend.md#spark-sql-本地-cli) 按部署授权读写 |
| 表适配 → 执行准备 | 与绑定 Schema 匹配的固定来源身份/版本、文件或合法范围及来源稳定性条件 | 首次执行刷新读取上下文，Schema 不匹配须重新准备；进入执行后重试不追随 latest。多表分别固定不构成跨表一致快照；详见[元信息](metadata.md) |
| master 关系规划 → 分区规划 | 完成必须降低的语义、物理输入要求/输出保证、Dataset/RDD 与字段映射 | 统计用于策略，不能证明分布；具体化核对完整输入域和布局，再生成 Stage/Task；详见[数据分层](data-description.md) |
| DAG → TaskScheduler → Registry/Backend | 就绪 Stage 轮次、固定 TaskSet、Attempt 和目标 Worker 身份 | DAG 决定依赖与补算，TaskScheduler 决定执行选择，Registry 原子预留容量，Backend 传输；派发未知保留占用可能性；详见[master](master.md) |
| master → Worker | 固定原生片段、逐端口输入绑定、输出布局及 Attempt/注册关系 | 同 Attempt 同规范请求幂等接收，内容冲突拒绝；本地容量和能力仍须检查，局部优化不能改变全局域；详见[Worker](worker.md) |
| Worker → 选中输出 → Shuffle | 所有必需端口的完整 Manifest、位置、字节及摘要 | Worker 成功只是候选；调度验收并选择完整 Attempt，OutputTracker 登记，Shuffle 解析其块。FetchFailed 交 DAG，不另选输出；详见[分布式执行](distributed-execution.md) |
| Coordinator → 表适配 → QueryService | 完整选中写入集合、操作身份、固定目标和原生提交确认 | Task 成功不等于表已提交；进入原生 publication 后不宣称取消回滚，结果未知按原操作核对；详见[受管内表事务](managed-tables.md)及各外部格式契约 |
| 结果服务 → frontend/Portal | 固定结果 Schema、游标身份、批次序号、行/字节上限、EOF 或独立消费错误 | 丢回复只重放最近批次；发布后消费失败不重新执行或跳行，不改写执行成功事实；详见[结果协议](../reference/protocols/frontend-master.md) |

### 身份与版本的作用域

表/字段身份描述业务对象，来源版本固定本次读取；计划格式版本表示编码和能力，AQE 修订表示本次查询内的有效工作定义；Stage 轮次、Task/Attempt 表示实际执行；Worker incarnation 与 registration 分别围栏进程实例和成员关系。这些身份不能用路径、显示名称或单一递增版本替代，迟到事件必须按对应作用域核对。

master 分配的查询 ID、表写 operation 和结果游标分别承担执行生命周期、提交确认及消费职责。PG 在提交前生成独立 operation，master 接纳后返回查询 ID；首次提交回复未知不自动重放，不表示计算重试可以创建新的业务写入身份。结果批次序号只在当前游标内有效，不是跨服务重启的消费进度。

### 依赖与信任边界

公共 plan/protocol 只保存自有值和校验契约，不持有角色运行状态；transport 只传输，不裁决重试、输出或提交。入口层通过回调组合 Catalog、表适配与 master，回调及其捕获资源须覆盖使用者的生命周期；关闭须先停止新接纳并排空在途使用，再销毁所有者。

当前内部 RPC 使用受信任部署边界，frontend 转交的 principal 是身份上下文；PG 的认证/ACL 与 master 的入口授权检查分别负责。incarnation、registration 和内容摘要用于生命周期与完整性核对，不是对端认证。内部明文 gRPC、能力门禁及升级限制见[传输契约](../reference/protocols/transport.md)和[集群协议](../reference/protocols/cluster.md)，不据此声明不受信任多租户隔离或任意版本混用。

<a id="type-computation-contract"></a>
## 数据与计算语义

按[三层类型模型](types.md#type-model)，Catalog 用 Lemo 逻辑类型描述表字段，各前端负责方言类型映射。后端统一使用 DuckDB 计算类型，表格式适配层和 Shuffle 各自确定存储表示。公共声明、计算签名和存储布局使用不同的类型，跨层映射在各自的边界显式完成。

公共计划拥有稳定表/字段身份、Schema、类型、NULL 性、固定来源和必要的求值边界，不跨服务传递 PG OID、指针或 DuckDB 对象布局。固定 DuckDB 是计算类型与任务内计算的默认语义基准。已采用的 PG 行为和兼容例外须显式登记，不能静默切换结果。

多方言的目标职责与交接见[编译期方言语义绑定](planning/spark-framework.md#dialect-semantic-binding)：frontend 确定方言，计算差异归 DuckDB 及其版本化扩展，Lemo 消费固定语义做全局规划；该目标不表示现有入口已完整兼容各方言。

Join、分组、排序和 Shuffle 必须保持同一值域与等价类；Hash 碰撞不能代替实际语义比较。聚合状态与最终标量分开，均值、方差等不能直接相加。lemo 关系改写保留显式兼容求值边界；任务内普通求值、裁剪和计算错误由固定 DuckDB 负责，不为可失败表达式强加中间物化。详见[类型设计](types.md)、[语义参考](../reference/sql-semantics.md)及[差异清单](../reference/type-semantics-differences.md)。

## 固定读取、输出与恢复

读取上下文在一次执行内固定；重试和恢复不能追随新表头。内部事务表、外部事务表和普通文件表保持不同权威与保证，普通来源不因接入而获得事务能力。

物理 Task 与 Attempt 分开。仅完整验收且选中的 Attempt 能贡献输出；迟到、失效、旧轮次和旧 Worker 注册的事件不能覆盖当前结果。通信超时表示结果未知，不能当作未执行或已终止。

AQE 只依据当前有效物化结果调整未执行部分，保留身份、完整计算域、Schema 和已选输出权威。修订在查询内存中校验并安装后才激活新任务；当前不支持 master 重启后的查询恢复，观测信息不能授权结果复用。激活多对象状态不具备已证明的原子安装保证，异常围栏见[master 设计](master.md)。

取消、业务发布、结果消费和资源释放分别表达。进入原生提交后的取消不等于回滚；结果未知必须核对。内部事务的详细规则见[受管事务设计](managed-tables.md)。

### 完成、保留与释放

| 对象 | 完成或有效的依据 | 生命周期终点 |
|---|---|---|
| Task 输出 | Worker 完整发布并经 master 选择 | 中间输出按依赖及查询生命周期释放；已经验收的下游不因上游随后丢失而失效 |
| 查询执行 | 读结果发布，或写入取得提交确认，再完成查询服务终态交接 | 执行终结不代表客户端读完或远端资源已全部清理 |
| 结果消费 | 当前游标按序取批，最近批次可重放 | EOF、Close、显式 release、消费租约过期分别处理；关闭读者后才回收暂存 |
| Worker 资源 | Registry 预留与本地接纳分别核对 | 有效成员域内确认终止/关闭才释放对应预留，未知关闭留待核对；代次撤销不证明旧进程已停，独立结果保留另计 |
| 表提交 | 内部 Catalog 持久回执或外部原生证据 | 查询释放不授权删除已提交数据；历史引用、放弃和回收由表事务决定 |

查询登记、调度选择、Stage 轮次与有效 AQE 状态的执行权威在 master 内存。查询目录、拒绝复用的身份标记和诊断文件即使保存在磁盘，也不授权 master 重启后接管查询。表提交日志及回执的持久恢复是独立契约；客户端在写入结果未知时先核对原 operation，不能直接把重新提交 SQL 当作安全恢复。

资源预算按所有者区分：Registry 管槽位预留，Worker 管本地接纳、输入和输出外围资源，DuckDB 管实例内执行内存/spill，结果服务管结果暂存和消费持有。一个预算不能证明另一个预算已经被覆盖；现有接口未提供端到端统一资源预留或进程 RSS 硬隔离。具体保证以[Worker 设计](worker.md)及各输入/结果协议为准。

## 设计目标与待闭合边界

已确认主链路沿现有角色演进，不因发现缺口引入平行优化器、第二份输出/表头权威或隐式恢复路径。当前仍需收敛的跨模块范围包括读取作用域的生产组合验证、跨层资源预算与等待关系、AQE 安装异常的逐步失败与退出验证，以及身份授权与能力升级范围；具体源码依据、责任文档和后续范围统一维护于[跨模块设计缺口](../development/roadmap.md#跨模块设计契约的待闭合项)。各项按责任文档区分已有实现、验证缺口与待决定的设计。

master HA、重启后查询接续、流式 Exchange、单实例 Task 固定份额等未实现能力，须在各自详细设计中明确状态权威、失败和生命周期后再推进；当前范围由[开发进展](../development/README.md)维护。源码核对只能说明所读路径，不能代替运行验收或物理多机、容量和隔离证明。

## 详细设计与维护入口

| 主题 | 权威文档 |
|---|---|
| PG 与 adapter、Portal、权限和取消 | [frontend](frontend.md) |
| 查询规划的阶段、决策权和交接；规划服务所有权与引用访问 | [规划总览](planning.md)、[服务所有权与访问契约](planning.md#planning-service-ownership) |
| 字段、Dataset/RDD 与物理属性 | [数据描述与规划分层](data-description.md) |
| LogicalPlan 到分布式 PhysicalPlan、Stage/Task 的分层与契约 | [分布式物理计划](physical-plan.md) |
| 调度、状态归属、恢复与 AQE | [master](master.md) |
| 节点内执行、资源和生命周期 | [Worker](worker.md) |
| 跨角色执行交接与可选准备 | [分布式执行总览](distributed-execution.md) |
| Shuffle、Broadcast 与物化数据生命周期 | [Shuffle 专题](execution/shuffle.md) |
| 日志格式、身份与诊断事件 | [运行观测参考](../reference/runtime-observability.md) |
| 元信息、内外表权威与管理 | [元信息](metadata.md) |
| 类型、表达式和扩展 | [类型系统](types.md) |
| 标准内表的快照、提交和回收 | [受管内表事务](managed-tables.md) |

实现状态见[开发进展](../development/README.md)，实际支持和限制见[能力矩阵](../development/capabilities.md)。历史决策与必要反例按需查阅[工作项](../work-items/README.md)，不作为现行架构的替代。
