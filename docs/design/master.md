# 计算控制与内存调度状态设计

本文细化[总体设计](README.md)。描述状态权威、交接与不变量；当前接口见[执行计划](../reference/protocols/execution-plan.md)，验证见[工作项](../work-items/README.md)。

## 阅读导航

| 阅读目的 | 入口 |
|---|---|
| 理解角色、状态权威和交接 | [角色职责](#4-compute-master)、[状态归属](#master-内部状态归属) |
| 查看注册、续租与万级组群机制 | [集群功能契约](#集群资源与派发契约)、[组群架构](#large-cluster-architecture) |
| 查看任务如何选择 Worker | [Task 分配功能](#task-placement)、[分配架构](#task-分配架构与当前选择策略) |
| 查看取消、终态和资源退出 | [异步交接](#异步工作与有效输出的交接)、[查询终态](#432-queryservice-与-coordinator-的执行终态交接)、[生命周期](#生命周期与不变量) |
| 查看 AQE 与未闭合问题 | [AQE](#adaptive-plan-evolution)、各架构节的问题表 |
| 查源码、上游依据和验证范围 | [实现与证据索引](#master-evidence)；源码归属以[模块参考](../reference/modules.md)为准 |

<a id="4-compute-master"></a>
## compute-master

master 接收 NativeQuery 和查询上下文，使用固定 DuckDB 关系规划与 C++ 分布式规划生成工作，不重新解析业务 SQL。内部保持四个模块：

| 模块 | 职责及拥有的状态 |
|---|---|
| 集群与资源管理 | Worker 成员、启动实例、注册状态、存活与容量；结合派发预留和心跳核对资源占用 |
| 分布式执行规划 | Dataset 到 RDD 的规划、RDD 依赖、Stage 划分、任务工作定义与读取规格；AQE 另行演进 |
| 任务调度 | 就绪任务、Worker 选择、容量占用、Attempt 状态、重试、取消及有效输出选择 |
| 查询协调 | Query 生命周期、阶段依赖与推进、触发 AQE、组织依赖修复、结果交付和跨模块清理 |

集群管理原型管理已启动的 Worker，不承担机器申请、进程部署或自动扩缩容。Worker 重启需区分新旧启动实例；失联不等于旧进程已经停止。原型以槽位控制并发，槽位不自动代表独占 CPU 或固定内存。

执行规划先将表式 Dataset 转换图规划为 RDD 分区计算图，再沿窄依赖连续计算、按 Shuffle 依赖形成 Stage 边界，最终展开任务读取规格。算子内部阻塞、语义验收和多输出不单独成为 Stage 边界；显式兼容守卫由 Stage 内执行适配按声明求值边界保证，不能通过额外切 Stage 代替；普通计算错误遵循固定 DuckDB 语义。Broadcast 的独立准备与分发作为明确的 Exchange 依赖处理，不按算子名称推断边界。详见[分布式计算与 Stage 契约](distributed-execution.md)。

任务调度决定在哪里、何时执行；工作定义由执行规划提供。Task 与 Attempt 分开，派发重发不能重复启动同一 Attempt；完整输出经身份和契约验收后才可选用。迟到或失效 Attempt 的结果不能覆盖有效选择。

查询协调组织流程，不重复承担其他模块的决策：它使用调度选择的输出，触发规划模块的 AQE，通知调度执行调整，并在写入时向相应表适配交付有效结果。它不解释表事务状态机；内部表由自有 transaction 承接，外部表由格式适配承接。上游输出丢失由它协调必要依赖修复。

输出跟踪包装层 `StageOutputTracker` 不单独持有执行计划；缺失 Task 和输入 lineage 的查询借用 `OutputTracker` 当前 Stage 定义，引用不跨 AQE 替换保存。该输出跟踪组合内的已校验计划由 `MaterializationState` 独立持有，`OutputTracker` 的输出布局验收与物化统计只读同一份定义。接纳时仍完整编解码以隔离调用方别名；AQE 替换核对运行时所有者签发的不可变版本证明及其基版本，独立调用则完整往返校验，并拒绝已选/已物化 Stage 和未声明字段变更。coalesce 只修订读取/任务域。物理 Join 修订须由保留的物理规格和原生区域重新生成，并对当前物化重算候选；只有该证明声明的 Stage 可替换计算片段，输出 Schema、Exchange 与未修改字段仍须保持。单纯持有 codec 证明不授权改变计算。未声明字段核验复用同一完整比较器：计划头、Stage 数量/顺序及未修改 Stage 直接比较，声明修改的 Stage 直接比较不允许修改的字段，不创建临时 Stage 副本。只有全部核验通过才安装新定义，外层不持有第二份权威定义。Coordinator 与 `AdaptivePlanState` 的执行/核验副本、选中输出与失效权威保持原分工。

AQE 主路径由 `AdaptivePlanState::select_and_append` 将候选生成和证明接纳合并：复用仅由该所有者签发的已校验当前快照，规划模块只生成一次候选。Worker 能力谓词只接收共享不可变图的小型修订元信息副本，拒绝时不推进状态；接纳前再次核对当前计划、修订号及完整物化快照，防止回调期间输入改变。候选生成创建不可变 `ExecutionPlanSnapshot`：将已完成的候选自有值移动进版本对象，完整执行图校验一次，并直接核对 codec 字段/条目限制；长度计数与编码共用遍历，精确保留计划及修订文本转义后的容量限制，不生成候选计划或修订文本，也不反序列化全图。接纳复核 query、原计划摘要和物化后，直接共享已校验版本，不再保留可变候选图副本；初始计划摘要和显式导出仍编码，外部 codec 入口保持完整检查；原修订数/字节预算不变。物化统计重核使用匹配的私有当前快照，仍逐项验证选中 Attempt、输出布局及统计值，不再重新验证整个当前计划；安装复核匹配的私有证明、基版本、未启动状态、输出选择及允许修改字段，不重复全图校验。未带证明的规划/安装入口仍完整校验。原生片段比较改为所有 owned 字段逐项相等，不通过序列化触发第二次递归校验；比较本身不授予合法性证明。

对应源码实际核对 Spark v4.0.1 的 [AdaptiveSparkPlanExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala) 中物化完成后的重规划、候选比较、采用及失败回退，和 [CoalesceShufflePartitions.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala) 的读取规格重写；测试核对 [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的合并与取消场景。采用一次候选生成、既有结果复用和串行采用的机制；保留 lemo 的完整图/字段/容量接纳、独立快照、物化 generation/Attempt 校验与未启动 Stage 围栏，不引入 JVM、重启恢复或原子回滚。未执行上游测试。 批量计划校验另核对 [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 `submitMissingTasks`：同一批任务共用序列化计算描述，序列化失败中止 Stage，各 Task 仍有独立反序列化对象；核对 [DAGSchedulerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的 `unserializable task`、普通失败及取消清理断言。lemo 仅借鉴公共计算与每任务绑定分开处理，采用单次调用内的 owned 值校验复用，未引入 Spark 广播任务二进制或跨查询缓存；上游不存在与本项目 NativeRegion 完全相同的 wire 校验 API。

有效输出的选中、最新 Attempt 和失效事实只由 `OutputTracker` 持有。每个选中任务保存不可变共享记录，`Materialization.blocks` 只保留 O(M) 个 Manifest 共享引用并按需遍历分区，不再复制逐块身份和路径。物化 generation 和统计仍独立校验；失效撤销当前引用，已在途消费任务持有旧代不可变记录，不能据此重新登记旧输出。`MaterializationState` 是其私有派生缓存，不提供独立 Manifest 提交或身份失效入口；完整 Stage 的布局、统计溢出和路径校验通过后才生成物化，重复完成返回同一 generation。精确身份失效先由 Tracker 核对，再撤销派生缓存；旧事件不能撤销替代输出，补算完成递增 generation。AQE 根据 Tracker 的已选历史拒绝修改曾选中输出的 Stage，即使当前输出已失效。表输出继续有就绪状态而不生成 Exchange 物化统计。

Coordinator 提交 Stage 时只登记 Task 身份，工厂持有该轮不可变计划快照、Stage ID 和已就绪的生产输出。延迟创建请求时，工厂在同一快照中按 Stage 和 Task ID 查找任务，再按变体取得计算基座。工厂准备时一次遍历输入，仅在遇到首个非空 Shuffle 读取时构建生产域索引。空范围读取无需发布元数据，仍禁用该 Stage 的广播描述复用。调度准备管线逐 Task 展开文件清单；计账前每个 TaskSet 至多保留一个待准入请求，获得既有 dispatch 额度后才交给准备池。工厂不读取可变 OutputTracker，也不借用 Coordinator 栈对象；全部任务展开或退役后释放其共享引用。成功选择仍可能在整个 TaskSet 完成前因 Worker 输出丢失而撤销，因此原请求与派发快照保留到 TaskSet 完成或查询 detach 排空后释放；失败/未知提交同样保留原请求以支持既有重试。QueryService 的计划展示只在 Observe 时格式化：未渲染诊断共享既有不可变计划引用，首次成功渲染后仅缓存最多32768字节文本并释放该引用；历史最多保留16条观测及其未渲染计划或缓存文本，逐出时一起释放，不保留运行状态或输出选择权威。查询退出清空 pending 交接、OutputTracker 的选中记录/失效历史/物化及 Shuffle 布局；在途回调和独立结果租约仍按原生命周期排空。

Stage 的状态事实只由 DAGScheduler 持有，不另设 StageExecutionState。提交时核对父依赖及合法缺失任务子集并递增轮次；事件须匹配运行状态、当前 TaskSet 和轮次。已尝试 Stage 即使回到等待补算也不能再作 AQE 任务域替换；AQE 安装调用在输出/Shuffle 修改前核对非空任务集合、重复项、不变依赖和从未尝试的状态，并保留准备好的任务集合用于安装。查询失败/取消停止 DAG 推进并封闭未完成 Stage，TaskSet 退出和资源回收仍由共享调度与 Coordinator 负责。DAG 的任务域或图安装回调一旦抛错，立即封闭该 DAG 并原样上抛；后续安装、提交及执行入口拒绝推进，迟到 TaskSet 完成、FetchFailed、Worker 丢失与显式输出失效不再改变其输出或 Stage。安装前的候选拒绝仍可保留旧计划继续运行；Coordinator 的图拒绝检查在进入 DAG 安装边界前完成。安装回调可能已经写入部分输出状态，因此失败后不重试该 DAG、不声称跨对象回滚；成功完成但尚未发布的 DAG 仍允许原有最终输出丢失修复。

AQE 仅使用当前有效物化结果的统计，调整尚未执行的下游工作，保持快照、类型和结果语义；已经运行的任务不原地改变。规划调整与所依据的输出必须对应。行数、存储字节、网络累计量和运行内存分别表达。

这组失败围栏对照固定 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `AdaptiveSparkPlanExec.withFinalPlanUpdate/cleanUpAndThrowException/reOptimize`，以及 `AdaptiveQueryExecSuite` 的 SPARK-47148（取消后不再提交 Shuffle）和 SPARK-49979（失败计划重复 collect 不挂起）。采用失败终止、阻止延迟提交及保留原错误的约束；Lemo 的查询级 DAG 与共享调度分离，封闭 DAG 不等于 Worker 已退出，不清除 Registry 的未知占用。`master_control` 的恢复场景与 `native_job` 的图安装场景补充前/后输出写入失败、取消、再次安装/推进拒绝及迟到事件断言；新增 C++ 断言尚未编译运行，上游测试未运行，真实 AQE 网络故障组合仍待验收。

### 基本定义与 Spark 对应

采用 Spark v4.0.1 作为执行管理机制的固定移植参考版本；分布式管理尽量按其原有代码结构、对象分工和控制流程移植为 C++，适配点明确记录，不另建一套仅概念相似的调度框架。不引入 Spark JVM 运行时或承诺其 API 兼容。lemo 的常驻 master 同时管理共享 Worker 集群和多个查询，覆盖 Spark 集群管理的一部分职责以及 Driver 内部执行管理职责，不能只参照 Standalone Master。

| 基本对象 | 定义与所有者 | Spark 参考 |
|---|---|---|
| Worker 成员 | 集群模块持有的执行节点记录，区分稳定节点身份、进程启动实例和注册代次 | Standalone Worker 注册、Executor 成员管理 |
| 资源视图 | 集群模块持有容量、派发预留及 Worker 报告的占用，供所有查询共享 | WorkerOffer、SchedulerBackend 的资源交接 |
| Dataset | 上层表式数据身份、Schema、来源与转换关系，不持有执行分区 | 表式数据抽象；不承诺 Spark Dataset API 兼容 |
| RDD | 下层分区集合、分区计算及 lineage，规划模块生成，不持有某次执行状态 | RDD、Partition、Dependency |
| Query | 查询协调持有的一次已接纳执行，关联固定计划、上下文、Stage 及结果生命周期 | ActiveJob；不要求 SQL Query 与 Spark Job 一一对应 |
| Stage 定义与依赖 | 规划模块生成的连续计算片段及其上游数据要求，与运行状态分离 | DAGScheduler、Stage、ShuffleDependency |
| Stage 运行 | DAGScheduler 在一份 Stage 记录中持有父依赖、合法任务集合、执行轮次、运行状态及当前 TaskSet，并作出和校验状态转移 | DAGScheduler 的阶段推进 |
| TaskSet | 调度模块接收的一批属于同一 Stage 执行轮次、输入已就绪的物理任务 | TaskSet、TaskSetManager |
| Task 与 Attempt | Task 定义工作，Attempt 记录一次实际执行及其 Worker 绑定；调度模块拥有运行状态 | Task、TaskInfo、TaskSetManager |
| 有效物化结果 | 已验收并选中的输出身份、位置和统计；查询协调维护引用与失效关系，调度拥有 Attempt 选择决定 | MapOutputTracker 与 DAGScheduler 的输出跟踪 |

这里定义的是目标职责契约。基础调度保持 DAGScheduler、TaskSchedulerImpl、TaskSetManager、SchedulerBackend 的可追溯对应：DAG 层推进所有依赖已满足的 Stage，TaskScheduler 统一组织活跃 TaskSet 的资源竞争，TaskSetManager 拥有单个 Stage 执行轮次内的任务状态，Backend 处理成员/资源交接与任务传输。独立就绪分支不因 Stage 遍历顺序或同批其他分支未完成而等待；完成事件经输出验收后才能推进下游。`TaskSchedulerQuery` 只由共享 `TaskSchedulerImpl` 创建并推进，Coordinator 必须注入该宿主；查询调用方只消费事件，不再同步轮询推进 TaskSet。独立测试后端也经同一宿主接入。基础实现中计划及任务集合固定，任务因失败而重试不改变工作定义；小 Shuffle 合并、倾斜拆分及其他动态任务改写由 AQE 规划承担，不放进基础调度策略。

## 集群成员与资源

### 集群资源与派发契约

Worker 注册建立当前启动实例与注册代次的有效关系；心跳维护存活及占用视图。重启或重新注册后，旧关系上的状态报告、资源释放和输出声明不能修改新关系。租约超时停止向该成员派发，是否仍有旧任务执行须另行核对。

原型以槽位作为任务准入单位，一个运行中的 Attempt 占用一个槽位。所有查询使用同一个资源账本，不能各自根据容量快照决定占用。可派发容量扣除已占用和已预留资源；同一 Attempt 的预留与心跳占用须按身份核对，只扣一次。容量下降时停止超额准入，不据此假定现有任务已退出。

派发顺序为：选择候选 Worker、原子预留容量、发送指定 Attempt、确认接收或核对未知结果。明确拒绝和确认终止后可释放；派发超时不证明未启动，须保留其占用可能性并核对。重复派发同一 Attempt 不得重复执行或重复扣费；创建新 Attempt 与重发同一 Attempt 分别处理。每个预留按完整执行身份和注册关系释放，重复释放无副作用。

Drain 只停止新任务准入，已有任务可以结束；失联影响调度可用性，输出是否丢失由其实际存储位置和可用性判断。默认 Worker 本地中间输出没有独立副本，确认实例或注册代次失效后批量撤销该代次的有效输出；单次网络超时不等同整批输出丢失。

普通单输出、单消费 Stage 且无版本化扫描依赖时，已完成下游继续有效。对版本化扫描依赖、跨 Stage 共享或有多输出端口的生产者，失效后须先停用传递下游的旧 TaskSet，再撤销这些下游的选中输出。生产者只补算缺失任务，受影响的下游按新固定输入重跑。具体判定见[调度器的失效范围](../reference/spark-scheduler.md#native-fetch-recovery)。

独立 Shuffle 服务和持久表输出按其自身存储可用性判断，不跟随计算 Worker 一并撤销。集群模块报告成员及资源变化，任务重试由调度模块决定，上游依赖修复由查询协调组织。

Shuffle 读取在传输失败后可向 Master 的 `CheckShuffleOutput` 核验原生产 Query/Stage/Task/Attempt、Worker incarnation 及输出 port/bucket。OutputTracker 仍唯一写入选中输出的撤销事实；元数据注册表只保留选中对象的弱引用和线程安全的一次性撤销标记，不选择新输出，不把旧固定快照改成新 Attempt。直接输入与共享输入的原请求在现有 TaskSet/Attempt 生命周期内共同持有核验依据和固定快照；每个 Stage 仅分配一次共享持有对象，不按消费者复制输入清单。仅肯定的 `Revoked` 回复允许提前结束该输入的传输重试并报告既有 FetchFailed；未知、已退休、身份不匹配、旧服务不支持或控制调用失败均保留原重试。成功读取不核验，不取消已取齐输入的消费者；存在备用位置的读取仍保留既有 fallback 路径。普通控制 RPC 的额度和 500ms 调用上限限制核验开销。

本机制对照 Spark v4.0.1 的 `DAGScheduler.handleExecutorLost/removeExecutorAndUnregisterOutputs`、FetchFailed 分支及 `DAGSchedulerSuite` 中 SPARK-32003、迟到 FetchFailed 的测试，保留输出位置可用性、精确失效及旧轮次围栏；在失败后由 Worker 向 Master 核验撤销是本项目增量适配，不声称 Spark 提供同一 RPC。未运行上游测试。

上述为功能契约：规定注册、续租、排空、失效与资源交接的可观察行为；实现这些行为的组件组织、扩展机制和待核对问题由下节维护。消息字段、数值限制与配置由[集群协议](../reference/protocols/cluster.md)和[传输契约](../reference/protocols/transport.md)维护。

<a id="large-cluster-architecture"></a>
### 大规模组群架构

范围是单个 C++ master 管理万级已启动 Worker 的加入、续租、失联和重入；不是机器部署、自动扩缩容或 HA 设计。Registry 是所有查询共享的成员与容量权威，WorkerRegistration 主动上报，SchedulerBackend 消费成员视图，TaskScheduler 使用共享资源 offers。成员身份失效与任务终止分别确认，不为降低控制面成本削弱原有围栏。

```mermaid
flowchart LR
    W[WorkerRegistration] -->|首次注册 / 带 inventory 的心跳| R[Registry：成员与容量权威]
    R -->|首次有界反向核验| I[Worker Inventory]
    R --> D[到期索引与后台关闭核对]
    R -->|带版本成员视图| B[SchedulerBackend]
    R -->|每资源域每轮共享 offers| T[TaskScheduler]
    T -->|原子预留 / 身份围栏| R
```

| 扩展压力 | 已实现的架构机制 | 保持的约束与成本 |
|---|---|---|
| 启动和重连风暴 | Worker 首次随机延迟、正常心跳抖动和失败随机指数退避；master 对反向注册核验单独限并发 | 重复注册不续租；核验在锁外完成，返回后重验代次，迟到旧核验不能覆盖新成员 |
| 心跳放大为双向 RPC | 首次核验真实进程；正常 HeartbeatReport 携带本地 inventory，master 本地安装并续租 | 旧 Heartbeat 保留反向核验；非法资源或能力变更不能续租；丢 ACK 保留本地关系，明确围栏才重新注册 |
| 每次续租扫描全体成员 | registration/endpoint 索引及有序到期索引，每身份仅保留一个期限；到期失效与历史回收使用同一索引 | 期限维护 O(log N)，到期批次按实际到期数处理；大量同时失效仍有批量锁内成本 |
| 慢关闭阻塞健康续租 | 固定后台维护线程消费异步关闭完成事件；容量核对与读取退出核对合计最多8项在途，每成员容量核对最多一项，失败延后并轮转待关闭查询 | 未确认关闭保留预留；回执按原注册关系核对，不能释放新代账本 |
| 调度反复重建成员视图 | membership revision 只随注册、容量、可调度状态或失联变化；未变化不生成快照，Backend 跳过重建 | 快照包含 draining/updating 的有效成员，不能将不可派发解释为输出丢失；快照不是容量预留证明 |
| 多查询重复统计与扣费 | 同一资源域每轮共享 offers；Registry 增量维护活动 Attempt 与预留的并集计数，最终原子预留 | offers 仍遍历 alive 成员；inventory 更新仍核对该节点活动集合与预留；共享快照不代替最终锁内裁决 |
| 失联历史和网络资源增长 | 有界成员记录、lost 历史回收；gRPC 有界连接、工作池、排队与客户端准入，channel 按端点及普通控制/生命周期/数据域复用 | 显式 drain 策略不随普通历史回收丢失；连接、channel、在途 RPC、Worker 槽位是不同预算 |

实现入口为 [Registry](../../modules/cluster/membership/src/registry.cpp)、[WorkerRegistration](../../modules/cluster/worker/src/registration.cpp)、[SchedulerBackend](../../modules/query/runtime/master/src/scheduling/scheduler_backend.cpp)、[TaskScheduler](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp) 和 [gRPC channel 缓存](../../modules/foundation/transport/src/rpc_pool.cpp)。首次核验、主动心跳、版本快照和原子预留分别承担不同职责，不能合并为每个查询各自管理节点的平行成员表。

#### 重入准备与旧代次回收

<a id="resource-report-reordering"></a>
匹配构建的托管 Worker 声明 registration_protocol=1。注册反向核验建立成员关系后，Registry 将尚未安装当前 token 或尚未排空旧工作的成员标为 reconciling；它保持租约及成员身份，不提供 offers。drain 策略、资源配置 ready 和注册 ready 独立，只有三者共同允许且容量足够时才派发。有效但不可派发不是输出丢失。准备完成报告必须绑定当前 incarnation/registration，并遵守 [inventory 观察序号与资源版本校验顺序](../reference/protocols/cluster.md#inventory-observation-order)；旧 token 的 ready 或旧快照不能打开新成员的准入。

Worker 安装新注册时先围栏旧 Submit，按 registration 撤销旧 queued/running/terminal 普通任务，再由 Worker 后台排空和清理；不将旧任务接管到新注册，不使用 Query 关闭围栏清理 registration。同 Query 可在新注册使用新的 Attempt，独立结果租约、表提交及恢复证据不受这项清理授权影响。完整退出与失败重试见[Worker 重入合同](worker.md#registration-reentry)。

Backend 的旧成员退出活跃派发后先交接一次成员失效事件，由 TaskScheduler/DAG 沿原路径撤销旧执行及输出资格。失效描述是 owned 值，不依赖 Backend 元素地址。生产异步 Submit/Status/Cancel 等操作在发送前捕获精确 endpoint/incarnation/registration，不持有可变节点下标；回执邮箱携带 TaskSet 内任务下标及 Attempt，不以成员下标定位新关系。

当前采用控制线程安全点压缩，而非改变公共执行身份：失效事件已从调度邮箱交出，且旧节点没有 active/selected Task、准备/派发/读取/验收/退休 future 后，才从 Backend 删除。一次控制线程临界区内同步重映射仍保留 Task 的 node、counted_node 和 active_by_node；不可重入调度状态转换。无引用旧下标设为无效值，后续 Attempt 放置重新赋值。测试 Backend 默认不启用压缩，不能把生产闭包的身份捕获保证推断给任意扩展 Backend。

回收同时删除该节点的失效去重项；诊断及交出的失效事件保存身份值，不持有运行时成员。远端清理由 Worker 的注册清理集合承担，master 本地对象回收不证明远端已经退出，也不等待远端文件删除。活跃查询保留真实在途引用时仍可能暂存旧节点，不能用 TTL 强制回收；验证应检查引用结束后的下降和持续重入时的节点数量。

采用 Spark v4.0.1 Master.WorkerLatestState 的实际存量核对/终止未知工作，以及 CoarseGrainedSchedulerBackend.removeExecutor 的退出活跃索引、通知调度器语义。lemo 按 registration 清理 Task，保留单 master、精确成员围栏、资源退出确认及独立结果租约；不复制 Executor 进程终止、HA 或查询接管。源码及测试对照见[固定证据](../work-items/large-cluster-membership.md#固定源码证据)。

#### 已知问题与待验证项

以下是对当前源码的静态核对，未据此认定发生过性能故障；不改变现行状态权威或授权新的实现方案。

| 问题或风险 | 源码事实及影响 | 后续应取得的证据 |
|---|---|---|
| 单点锁和剩余全表工作 | Registry 使用共享 mutex；offers 遍历成员，inventory 核对单节点的活动及预留，大量到期在锁内批量处理。版本快照只消除无变化时的重复成员重建 | 当前 gRPC 下混合心跳、资源变化、调度与批量过期时的锁等待、CPU 和控制 RPC 尾延迟 |
| 万级端点下的 channel 复用与回收成本 | 有效 Worker 持有传输对端引用，已使用的各域 channel 不被临时 LRU 淘汰；失联/替换/Registry 销毁后转入有界临时缓存，在途调用继续持有引用。元数据 LRU 为 O(1)，创建锁按对端/域隔离，详见[传输生命周期](../reference/protocols/transport.md#客户端生命周期与超时) | 本地 1000 端点复用及引用回收专项不替代万级多机、长期 FD/内存、批量失联关闭、重入风暴或端到端 Task 派发验证；非 Registry 持有的临时访问仍可淘汰 |
| <a id="lifecycle-burst-budget"></a>心跳处理容量与共享锁余量（保留容量验证） | Master的普通控制池为12线程/1024排队；状态通知、取消和关闭保持2线程/32排队生命周期池，`HeartbeatReport` 独立1线程/32排队，配置与固定Spark依据见[transport合同](../reference/protocols/transport.md#服务端资源与关闭)。`transport_lifecycle_burst` 在状态池2个运行/32排队时核对心跳仍可回复；独立小心跳池满时仍有界拒绝且生命周期操作可推进，停服等待已开始handler退出，已取消排队请求不执行。注册核验仍另有限额，旧 `Heartbeat` 回查仍使用普通池；不提前ACK或改变Registry校验、资源更新和续租权威 | 专用池隔离排队和执行资源，不能隔离Registry共享锁、网络或进程CPU。仍需真实报告处理时长、通知/恢复突发、队满频次和lease余量数据，再校准配额；受控handler不证明真实成员误失联已消除。未实现严格公平、物理多机或万级容量保证 |
| 退休成员的真实持有 | 控制线程安全点只回收失效交接完成且无 Task/future 持有的节点；尚未完成的操作仍保留旧项 | 当前 gRPC 下长查询、多在途操作和反复重入的持有数量、排空时间及内存；聚焦测试不等于万机长期容量证明 |
| 当前传输的规模证明缺口 | 历史两机 12000 模拟成员结果使用旧传输；逻辑成员测试不建立同等数量的连接，membership_wire 仅为小规模 gRPC 协议交互 | 匹配当前制品的 gRPC 分级加入、稳态、过期重入与重连风暴证据；再按实际目标补业务负载和长期观察 |

验证分别报告逻辑成员、真实协议模拟 Worker、真实 Worker 进程和物理多机业务查询；既有依据与验证边界见[证据索引](#master-evidence)，不能拼接为当前 gRPC 万机生产容量结论。

## 查询执行与状态交接

### 规划、调度与协调的交接

正常执行链路为：接纳 Query → 规划 Stage DAG 与固定物理 Task → 找出输入已就绪的 Stage → 提交 TaskSet → 预留并派发 Attempt → 验收并选择输出 → 登记物化结果 → 推进下游 → 交付结果与清理。

| 交接 | 输入与结果 | 决策边界 |
|---|---|---|
| 查询协调 → 规划 | 固定来源、自有计划及上下文 → Stage DAG、计算片段、Task 输入输出要求 | 规划决定做什么，不绑定 Worker 或 Attempt |
| DAG 调度 → 任务调度 | 就绪 Stage 的 TaskSet、查询归属及取消状态 → 接纳或拒绝 | DAGScheduler 判断依赖及缺失任务，TaskScheduler 判断何时、何地运行 |
| 调度 ↔ 集群 | 候选资源、Attempt 身份 → 预留、有效性检查、核对及释放 | 集群维护共享账本，调度选择 Worker |
| 调度 ↔ Worker 客户端 | 已绑定的任务描述 → 接收确认、运行状态、候选输出或失败 | 传输仅负责通信；执行及幂等接收属于 Worker |
| 任务调度 → DAG 调度 | 已选择输出、任务集完成、失败或输入不可用事件 | 普通执行重试留在任务调度层；依赖丢失由 DAG 层决策 |
| DAG 调度 → 输出管理 | 已验收选择及失效身份 → 当前可用结果与引用 | 输出管理提供可用性事实；不能从目录扫描或迟到报告另选输出 |

QueryService 通过 `CompiledQuery::bind_execution()` 将编译所得 EP 移入绑定执行查询身份的不可变 `ExecutionPlanSnapshot`，并随 `QueryExecutionDefinition` 交付相应的 AQE 上下文和可选执行准备工厂。查询结果描述和 Coordinator 使用同一份快照。表写入沿用该快照进行 Task 执行，QueryService 继续负责表写入准备及后续发布。运行时按 EP 中的逻辑坐标绑定当前有效的已选输出，调度器持有 TaskSet 与 Attempt 状态。

计算定义、调度运行状态和物化状态独立保存。运行状态变化应由各自所有者串行裁决；跨模块通过命令和事件交接，避免共同修改同一份 Task 或 Stage 状态。事件必须能关联 Query、Stage 执行轮次、Task、Attempt 及相关 Worker 注册关系；具体字段与编码在实现协议中确定。

### master 内部状态归属

沿用 Spark DAGScheduler / TaskSchedulerImpl / TaskSetManager 的分工，明确查询服务与执行宿主的适配边界：

| 所有者 | 状态与裁决 |
|---|---|
| QueryService | 查询身份分配、对外查询登记、消费租约、结果游标及释放；组装共享资源、FIFO 和 master 全局任务调度宿主，不决定 Stage 推进 |
| Coordinator | 单次执行上下文、固定输入、取消/发布围栏、Worker 输出元信息验收与最终文件交付、表交接、最终结果与清理；通过明确接口服务 DAG，不决定缺失任务和 Stage 完成 |
| DAGScheduler | 依赖就绪、缺失任务选择、Stage 提交及完成/失败、FetchFailed 和最终输出丢失后的必要重算；在同一 Stage 记录上分配轮次、校验及转移状态 |
| 输出管理 | 已由调度器选中的完整 Attempt、有效分区、位置、物化 generation 和统计；提供缺失任务及可用性事实，不自行调度或另选 Attempt |
| TaskScheduler / TaskSetManager | 跨查询 TaskSet 竞争与单轮次任务状态、Attempt 编号/预算、重试、退役及有效选择；查询上下文隔离身份、回调、历史和事件；Backend 承接执行集群，Registry 仍为共享容量权威 |

DAG 根据当前内存输出管理的缺失集合提交任务。已有选中输出由输出管理登记；DAG 不持有启动恢复回调或一次性 restored 状态。输出失效观察回调可省略，输出管理、任务调度和 DAG 的 Stage 记录仍各自完成所属失效转移。TaskSet 事件先按当前轮次及任务集身份核对，再登记已选结果；派发时要求父依赖可用；执行完成事件具有完整有效选中输出时可以完成 Stage，不跨分支共享的普通单输出，其已消费上游随后丢失不撤销该下游结果；多输出及单输出跨 Stage 扇出的共享生产者按上述传递下游回滚约束处理。输出失效必须核对完整生产者身份，旧消费者的迟到失败不能失效替换结果。最终结果文件丢失也经同一 DAG 失效入口修复。输出管理提供有效输出事实，DAG 在一份 Stage 记录上裁决并校验转移；Coordinator 不并行维护第二套阶段策略。

DAG 状态转换提供提交就绪工作和消费 TaskSet/Worker 失效事件的分离入口，由宿主串行调用；它们不等待任务或主动轮询 Backend。测试 fixture 可以通过同步驱动调用同一组状态转换，不能另建一套恢复或完成策略。此接口与全局任务调度宿主分开，具体实现和验证以交付记录为准。

TaskScheduler 与 TaskSetManager 是同一调度子系统的协作对象，不要求拆成独立服务。常驻 master 使用一个全局任务调度宿主管理各查询的活跃任务集；查询调用者提交就绪 TaskSet、消费所属事件，不自行派发任务。TaskSet 接纳时即登记就绪资格；资源分配按查询接纳优先级、Stage ID 排序，不依赖查询上下文插入顺序或 Task 的全局入队次序。测试后端也通过同一共享宿主推进，不再提供同步调用者驱动的调度模式；不提供 master 重启后的旧查询恢复。

托管生产 Backend 的网络派发、状态查询和退役取消使用 gRPC 原生异步调用，回复进入现有 Future/完成邮箱，等待远端不占用工作池线程。Attempt 准备、结果文件读取和结果验收仍使用有界工作池；兼容 Backend 保留原工作池适配。准入满时保留当前身份及必要预留，按[Busy 接纳策略](#busy-target-reservation)处理，不在控制线程等待网络额度。后台工作返回固定身份的回复或候选结果，只有调度状态所有者能选择 Attempt；返回时重新核对当前任务集、轮次和 Worker 注册关系。旧轮次及取消后的回复不能选择输出，未知派发和未知终止继续保留资源占用可能性。轻量状态转换和持久选择的临界交接仍须串行，不因此承诺任意存储延迟或饱和负载下的最大等待时间。

<a id="registered-submit-unknown"></a>For registered Workers, membership alone owns liveness. An unknown Submit retains its original Attempt, registration and reservation while the scheduler requests cancellation and awaits a fenced terminal notice (or terminal Status from a legacy Worker). The original output is never selected. Terminal confirmation releases capacity through Registry.completed before the normal failure budget admits a new Attempt. Cancellation acknowledgement alone and stale-registration notices cannot free capacity. If termination remains unknown until the original admission deadline, occupancy remains reserved until membership loss or query closure; outstanding asynchronous closures must still drain. Direct backends retain their existing quarantine behavior. RPC and CLI timeouts are unchanged; progress is not promised when all capacity remains genuinely unconfirmed.

源码依据为固定 Spark 4.0.1、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [CoarseGrainedSchedulerBackend.launchTasks/onDisconnected/removeExecutor](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala)、[TaskSchedulerImpl.statusUpdate/executorLost/removeExecutor](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala) 及 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) 的 pending executor loss 与 SPARK-39955 场景。采用任务结果与成员失效分开裁决的约束；原生异步提交确认、未知预留和退役取消仍为本项目适配，不迁移 JVM Backend 或改变注册权威。上游测试未运行。

托管且通告主动状态能力的 Worker 在排队、运行及终态变化时唤醒注册通道，合并、批量发送带单调序号的通知，确认后才删除；发送或确认丢失时重发同一通知，不重提业务 Task。master 接收端只核对当前注册关系并交给查询调度邮箱，TaskSetManager 按完整 Attempt 身份接收，重复、迟到及已退休身份不重建状态。运行/排队期间不查询 Worker 状态；终态通知到达后，异步取一次完整结果/错误元信息并复用验收、选择及失败分类。Worker 的通知不是已选输出权威。 接收线程只写独立状态邮箱，不等待查询状态锁；按完整发送方注册身份和 Attempt 合并单调通知，每查询最多4096条，满时返回可重试 Busy，Worker 保留原批次重发。控制线程每轮至多消费256条，再按现有轮次/注册/Attempt 围栏接收，不能以邮箱身份代替有效输出验收。取消后的退休任务仍等待目标注册关系上的终态确认或原有失联/截止边界，不能因取消已发送而释放未知预留。

心跳继续独立维护成员租约与占用视图，状态通知不续租。未支持主动状态通知的已注册 Worker 继续使用状态读取路径；生产不再提供静态端点 CLI。协议、能力与兼容边界见[集群状态通知](../reference/protocols/cluster.md#task-status-updates)，对应制品证据见[专项工作项](../work-items/task-status-updates-20261029.md)。

托管TaskSet以去重待处理队列、回执邮箱和截止时间索引推进；控制线程先推进所有查询，再按Query接纳优先级、Stage ID进行资源接纳。每Query每轮最多256任务步骤，状态推进阶段每TaskSet最多接纳64项独立准备、处理64项回执/状态步骤并轮转，两者共用Query总预算；资源接纳阶段按TaskSet FIFO消费剩余预算及准备/派发额度。每个资源域一轮共享容量快照，最终预留仍由Registry原子裁决，不再保存逐Task候选或证明前序资格。无变化的主动通知运行任务不参与任务扫描，后台回执只携带固定TaskSet内的下标和Attempt号，不能修改状态或授权选中输出。成员与可派发容量变化由 Registry 的订阅通知唤醒，普通续租不触发调度；本地工作池容量和派发额度释放也提供唤醒。宿主按就绪查询推进，按每个查询最早的 TaskSet 截止时间等待，不再固定每5ms推进。旧Worker状态读取、明确Busy退避、均衡等待和原有执行/准入期限仍按各自到期时间处理。生产DAG使用 `wait_events` 阻塞至事件或当前可选准备的固定截止时间；移动的准备请求不能推迟原有上限。该等待消费事件，取消/失败/停服主动唤醒，应用整批事件后确认交接；`poll` 只提供无等待的观察和一次控制推进提示，不负责派发。

调度唤醒只提示重新检查，不选择Attempt或归还远端容量。Registry在释放其状态锁后发出成员/容量通知，订阅先于首次快照，令牌管理订阅生命周期。TaskScheduler 的共享状态锁串行保护调度轮次，不通过逐 Query 非阻塞竞争选择推进顺序；Coordinator 终态锁的非阻塞竞争仍登记解锁通知，竞争失败不立即自入队，解锁后只通知已有等待者。DAG 锁外交接退出时显式重新唤醒当前 Query。DAG完成邮箱交接未结束时暂缓该查询推进，确认或下一次显式观察恢复推进。回调仍先发布future再投递固定身份；取消先发布原Coordinator取消事实并唤醒，再排空派发围栏。未知派发、取消回复、期限到达均不能授权释放尚未确认的Registry占用。后台心跳、租约、GC和Worker维护周期不受本机制改变。

固定上游依据：Spark **v4.0.1** `EventLoop.take/post/stop`、`DAGScheduler.taskEnded/doOnReceive`、`CoarseGrainedSchedulerBackend.StatusUpdate/makeOffers/ReviveOffers`、`TaskSetManager` 的zombie和重复终态过滤；对照 `EventLoopSuite` 的启停/并发投递及 `DAGSchedulerSuite` 的取消/迟到map完成。采用事件串行推进、资源释放触发offers和身份围栏，保留本项目C++/gRPC、有界邮箱和Registry唯一容量权威；不迁移Spark的无界队列、JVM中断或其周期ReviveOffers策略。原有具有明确语义的到期/退避继续保留。上游套件未运行。


TaskSetManager 将成功、失败、FetchFailed、取消和退役的本地 Attempt 退出记账集中到同一入口：撤销运行标记、提交标记、定位索引和状态通知，并更新本轮占用；成功选中不再保留运行标记。Registry 的确认完成交接仍由对应分支单独执行，失联或终止未知只退出本地运行集合并隔离目标，不释放全局预留。活动集合、就绪队列和计数保留为事件推进的派生索引，不能替代 Attempt、轮次或注册围栏。正常完成和退役排空共用 TaskSet 移除流程，完成事件仅从正常完成分支发出。

主查询使用“独立准备 → 有界就绪集合 → 串行分配/预留 → 并发异步发送”。`prepare_task` 只操作 Task 独立值和不可变 Stage base，不绑定 Worker、registration 或 Attempt；准备与就绪任务不占 Worker 槽位。控制线程按槽位占用比例及同负载轮转选择目标，并在发送预算允许时原子预留、分配 Attempt、绑定 registration。发送池在锁外完成目标能力检查、请求复制/规范化和 RPC 消息组装，启动异步请求后即归还线程，回执只交给原状态所有者推进。公共 base 随已验收快照按 Stage/计算变体建立，由描述、派发和结果验收共享；输入/分区变化不重建相同计算，计算或表输出合同变化创建新base，计划修订后在途请求保留旧版本；校验边界见[Task 协议](../reference/protocols/task.md)。

`DispatchPipelineLimits` 由 TaskSchedulerImpl 构造参数配置：准备/发送池各8线程；准备及就绪共用全局1024项/256MiB、每Query256项/64MiB；发送全局1024项/256MiB、每Query256项/64MiB、每完整Worker注册关系4项/64MiB。字节额度是包含公共计算编码与绑定的保守计费，不是进程总内存上限；已提交TaskSet及结果另有生命周期。超出单项可用上限直接失败，额度不足保留待办，池满不阻塞控制线程。WorkerBusy 保留同一 Attempt、预留和发送额度重试，防止额外预留积压。本地额度不能释放派发/终止未知的 Registry 占用。Query/TaskSet 关闭发送入口，已接纳的异步请求继续排空；尚未取得取消许可的发送不得越过退休边界。纯准备完成后也不能恢复已退出任务集。

所有调度调用者必须显式提供 `prepare_task`，缺失时在创建查询时拒绝；不再提供预留后的有状态准备入口。TaskSet 统一从未准备集合开始，准备完成后才进入就绪队列。结果经过最多2项独立读取和串行有状态确认，只有原状态所有者在当前轮次、注册和取消围栏内选择输出；未知预留、失败分类及恢复预算保持原合同。上游依据、差异与验证归[全局TaskSet调度](../work-items/global-task-scheduling.md)。

<a id="result-progress-waits"></a>
结果推进的“读取最多2项”与结果池4线程不是同一个上限：额度从读取入池持有到控制线程消费future；读取回调已返回也可能仍占额度。确认从入池到控制线程消费确认future期间保持Query串行，不只是选中回调的短临界区。无额度或确认被占用的candidate进入Query拥有的FIFO等待队列，每Task每阶段至多一项；额度归还、确认future被消费后，由控制线程按空闲容量定向排队仍有效的依赖项。未被消费的通知也计入通知容量，重复提示不会唤醒整批Task；真正接纳仍重查额度。完成邮箱继续只投递本操作所属Task；后台线程不操作依赖队列。等待项不登记周期兜底；共享结果池拒绝入池后暂缓该Query的依赖通知，池容量变化后恢复。选中围栏竞争失败由原锁释放通知恢复，不立即自重试。等待项在接纳、Attempt退出、失败、退休、取消、detach和TaskSet移除时撤销，唤醒前重查Attempt与Stage轮次；队列仅为就绪索引，不授权输出选择。该边界由 `master_result_progress` 的gate、清理边界和同步结果突发mock验证，不代表真实结果I/O或远端吞吐；旧测试驱动通知对照已由生产路径断言替代。

对照 Spark v4.0.1 [TaskResultGetter.enqueueSuccessfulTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskResultGetter.scala#L35)：可配置结果获取池默认4线程，读取与值反序列化在调度锁外，完成后直接调用 [TaskSchedulerImpl.handleSuccessfulTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala#L850) 的串行状态交接；[TaskSetManager.handleSuccessfulTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala#L752) 去重成功/竞争Attempt并通知DAG。所读成功链路不依赖candidate每5ms重试；Spark的结果大小检查是累计字节约束，不能解释为lemo的两个读取许可。已读 [TaskResultGetterSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskResultGetterSuite.scala#L116) 的直接/间接结果、大小超限、结果丢失重试和反序列化失败断言，未运行上游测试。可借鉴独立读取、完成事件和短串行交接，但本项目有界池、Query级资源预算、取消/轮次/注册围栏及原状态所有者的输出选择仍须保留，不照搬上游线程池的排队策略。Task 持有成功 candidate 的 Manifest 与原观察序号；真实 Status 在原校验后将成功结果移入 candidate，后续等待、确认和选择直接访问该候选，不再组装临时成功 Status 或重复写回候选。指标提交返回 false 时，TaskSetManager 在既有 Task 截止索引登记 5ms 退避，到期后重新申请串行确认额度。其他唤醒不能提前越过该期限；取消、退休、detach 撤销此期限。该定时事件只服务实际返回 false 的指标提交争用，不给普通额度等待项增加周期兜底。固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 在失败处理分支延迟投递 `ResubmitFailedStages`，消费时重查尚未取消的失败集合；已读对应 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 延迟重提与迟到完成场景，未运行上游测试。此处只采用由原状态所有者消费延迟事件并重验有效性的约束；5ms 的指标版本争用退避属于 Lemo 适配，不采用 Spark 的 Stage 失败重提语义或 200ms 间隔。原失联、注册及输出选择权威保持。请求快照、候选和待选输出的所有权见[Task 成功元信息一次性交接](#task-成功元信息一次性交接)。所有权及退避接线已完成 Debug 构建，scheduler lifecycle/retirement/cleanup 与结果推进针对性验证通过；这些是本机合同/模拟交接证据，不代表真实 RPC、SQL 吞吐或整体性能收益。兼容路径中Coordinator的 `read_result` 验收候选并读取摘要，新能力路径由 `read_task_result` 一次取得并校验成功元信息；`confirm_result` 构造Selected与选中回调，真正登记由控制线程的选中围栏执行，不能将整个确认过程都视为必须串行的输出登记，也不能据此直接允许调用方并发确认。

查询级状态转换与输出登记串行；DAG 的来源恢复或输入准备阻塞时，全局控制宿主跳过该查询，继续推进其他查询。任务集完成和失联事件按同一交接批次送入查询邮箱，不能让后来的失联越过尚未交接的完成结果。运行中的消费者不因上游失联立即补算其父依赖；已经取得输入的消费者可以正常完成，需要依赖修复时由 FetchFailed 交回 DAG。查询清理先停止宿主推进并等待本查询已接纳的后台操作退出，再销毁回调所有者、关闭 Worker 和释放输出；等待不持有 master 全局控制锁或查询状态锁；detach 先锁内关闭通知入口、撤销就绪资格，再锁外排空已接纳后台工作。重复 detach 只在独立退出互斥量上串行，不能占住状态通知或查询锁。

查询调用上下文的接纳上限与 Worker 槽位分别管理。常驻入口不把固定少量同步执行线程作为整个集群的查询推进上限；调用上下文仍可以承担编译、等待事件、最终结果和表交接。现有发布与恢复格式保持，Query 终态交接见下一节。

[QueryRegistry](../../modules/query/runtime/master/src/query/query_registry.hpp) 在 QueryService 登记锁下管理活跃查询、终态结果和已断开消费者的归档。前台提交、维护改写和内部维护读共用 8192 个活跃名额，最多 4096 个执行上下文和 4096 个 FIFO 排队项。排队取消、执行线程启动失败和执行结束沿同一终态路径归还活跃名额，发布中仍占用执行名额。终态结果的游标、消费租约和清理重试继续由 QueryService 管理。已提交且断开消费者的归档按过期时间索引，重读只恢复消费租约监控。Catalog 恢复的已提交结果直接进入归档，未完成发布的记录进入清理流程。两者均不占执行和排队名额。独立的 Worker 存储额度、RPC 池和结果保留时间不变。

QueryService 按 FIFO 接纳查询调用上下文，已有排队查询且上下文容量可用时连续推进。仅在没有可推进工作时按条件等待，入队、调用者退出和停服唤醒；调用者完成标志与等待谓词使用同一互斥量同步，锁外 join 后归还上下文容量。取消的排队查询跳过，不进入规划。此处采用 Spark **v4.0.1** 的 [EventLoop](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/util/EventLoop.scala) 的空队列阻塞、积压连续消费与显式停止唤醒原则；核对了 [EventLoopSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/util/EventLoopSuite.scala) 的顺序投递、多线程投递及重复停止断言。保留 lemo 的有界接纳、查询调用线程和原有关闭排空，不采用上游无界队列或 JVM 线程中断；未运行上游测试。

同一SQL的准备Job和主Job可共用一个执行域：Job独立拥有动作/终态，域沿原OutputTracker保留选中Shuffle、有效性、Attempt身份及最终Worker关闭责任。Job结束不等于SQL退出；成功准备暂停后，后续Job只能引用经真实源依赖和完整定义核对的同一生产Stage。实例丢失/FetchFailed由原所有者撤销，已知失效先于后续派发，取消/失败不能提前归还未确认的远端资源。默认入口、保留差异与未运行验收范围见[SQL Job物化域](../reference/rdd-core.md#sql-job-shuffle-domain)。

Stage 请求工厂只调用一次 `OutputTracker::inputs`，将得到的 map 移入共享的 `const InputSnapshot`。Shuffle 登记/发布同步读取该 map，广播准备对象持有同一 map，原在途读取持有对象共享它并继续保留对应 Shuffle View；不再次遍历、组装或复制选中输入 map。共享的只是已选输出集合，OutputTracker 仍唯一维护选择与撤销；记录保活不表示输出仍有效，旧请求继续观察旧记录的撤销标记，不跟随替代 Attempt。Stage 重算或 AQE 换图后的新工厂取得自己的快照。读取持有不引用广播准备对象、条目或额度，广播发布描述仍按原最后持有者条件释放预算。空快照是合法共享对象，空指针不是合法输入。

本项保留固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `MapOutputTracker.ShuffleStatus` 的位置身份/注销失效边界，已读 `MapOutputTrackerSuite` 的注册/注销与 remote fetch 在 epoch 变化后失败场景；不引入上游状态缓存或 epoch 协议。`scheduler_lifecycle_contract` 中的 `BroadcastBudgetContracts` 补充真实广播准备对象的 map 身份、RemoteTask sender-local 读取持有与广播预算分离、最后持有者释放及新旧 Attempt 隔离断言；现有广播交接断言同步使用共享快照。直接持有断言不代表真实网络请求、AQE 换图或异步退出已经运行验收。源码已修改，未编译、未运行本项目或上游测试，未测量吞吐或内存收益。

普通 Broadcast 公共输入描述在Stage请求工厂固定选中快照内按精确绑定组一次构造、编码并复用；辅助额度非阻塞接纳，原每Task完整逻辑计费与公平策略保持。公共输入元信息可与计算定义组合复用；首发/取消/期限与原派发计费共用同一辅助状态机，不增加准备阶段。位置变化形成新的元信息指纹，DAG 选中输出仍是唯一来源。范围、兼容和剩余编码成本见 [Broadcast 元信息](../reference/protocols/task.md#broadcast-公共输入元信息复用)。

### Stage 公共计算定义的 Worker 驻留

生产准备通过 `CheckedRemoteTaskSnapshot::prepare` 沿原完整规范化入口取得独立不可变 RemoteTask 及其规范化依据。`bind_attempt` 只允许修改 Attempt 编号、注册关系和日志上下文，返回只能只读检查的候选；TaskSet 仍先运行原 Worker 校验/表接纳回调，再调用 `finish` 验证和发布。逻辑 Query/Stage/Task、计算、输入与输出不能通过候选接口改写。已有计算基底、不含 metrics 且处于 classic locale 的规范值，在 finish 时保留完整 Task/Remote 校验，按原 16 MiB 合同核对身份长度变化后的总文本预算，省去对未改变 TaskSpec 的第二次编码再解码及端点再解析。原始计算、metrics、非 classic locale 继续完整规范化；普通 RemoteTask 和自定义 `prepare_task` 回调继续原发送路径，显式 raw 回调优先于 typed 准备回调。

这份依据只证明其拥有的具体规范值，不是选中输出、Worker 能力或派发许可；由原 TaskSet 持有并随准备快照释放，在途发送独立持有候选和最终快照。客户端、Worker 外部输入及最终传输编码的原校验、能力裁剪、未知接纳/重发、预算、异常与清理仍保留。不缓存序列化结果，不增加 wire 格式或执行阶段。固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 TaskDescription 继续作为已有公共载荷与受限 Attempt 信封分开的依据；本项目规范化及字节预算适配由现有 codec 合同约束，不能据上游直接省略校验。`task_protocol` 补充公开 codec 对照的 raw/受检快照重绑定、Attempt 位数变化及 UINT32_MAX、非法注册、metrics 后备，以及总预算精确上限和一字节溢出断言。源码已修改，未编译、未运行本项目或上游测试；真实调度的取消/退出、非 classic locale 和性能收益尚无新增运行证据。

TaskSet 发送线程仍先创建独立 Attempt 快照并执行原规范化，通过 Backend 的 owned submission 入口将该 `shared_ptr<const RemoteTask>` 交给客户端。NetworkBackend 捕获原 Worker endpoint/incarnation/registration 与能力快照；客户端在无需裁剪时直接持有同一对象，只有需要去除非空 scan-key 输入时才复制并裁剪。原引用提交入口仍创建独立副本，自定义 Backend 默认适配到原提交回调。此次仅交接已有持有权，不合并逻辑 Task 与 Attempt 状态，不改变规范化/校验、定义或元信息回退、未知接纳重发、原期限、预算和完成通知。

对照固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` `TaskDescription.encode/decode` 及 `TaskDescriptionSuite` 的身份、资源、长属性值和已有 serializedTask 往返断言：保留独立 Attempt 信封和完整字段校验，本项目沿既有原生 RemoteTask 持有，不迁入 JVM 字节缓冲或新协议。已注册 `master_control_callbacks` 组的 `registered_capability_submission` 补充真实 Backend/client 提交阻塞期间的对象保活/无复制、能力裁剪隔离、同身份丢回复重发及终态释放断言；原完整/引用定义路径、真实 TaskSet 异步关闭和性能收益仍须另补运行证据。历史 `submission_move_contracts.hpp` 当前未被注册入口包含，不能作为已接通测试覆盖。源码已修改，未编译、未运行本项目或上游测试，不声称整体加速或所有复制已消除。

Master 在逻辑 Task 的首次请求准备中，通过 `StageTaskBase::bind_without_inputs` 取得身份、共享计算定义、端口、分区参数及表写入意图，随后由 Coordinator 按当前固定来源、选中输出、Shuffle 读取或缓存分区补齐实际输入。该准备骨架的端口索引仍指向原 PlanTask 输入，缺少输入时不是完整可派发 TaskSpec；必须在补齐后沿原入口规范化、校验和派发。完整 `bind` 继续生成占位输入，供验证、能力判断、统计及输出验收使用。两种入口共用 Stage/variant 校验和合同组装，不先构造输入再清空，不增加缓存或 wire 字段。

AQE 修订时，[候选快照](../../modules/query/plan/src/validation_build.inc)按 Stage 和变体核对原生片段及表写入定义，完全一致时才复用已有计算基座。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 准入普通修订和来源重规划时，每个修订 Stage 的每种实际使用的变体只从候选快照取得一次基座，仍逐 Task 绑定并核对 Worker 能力。变体查找表仅在该 Stage 准入期间保留。候选未安装时，当前计划及其派发基座保持不变。

这项整理仅移除首次准备时随后被覆盖的路径、URI、范围及读取 Schema 组装；TaskSet 原有准备快照、Attempt 独立请求、原身份重发、Worker 能力适配、选中输出保活、预算和取消/失败清理均保持原边界。对照固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DAGScheduler.submitMissingTasks`：公共 taskBinary 与分区 Task 分开，准备失败终止原 Stage；已读 DAGSchedulerSuite 的 unserializable task、trivial job failure/cancellation 和 SPARK-5259 依赖注册断言，不引入 JVM 广播或更改本项目恢复状态机。`typed_execution` 增加源/选中输入的准备与完整绑定等价、不同 Attempt、源范围/空槽/读取 Schema 及未绑定拒绝断言；`native_job` 的表分区保存场景补充表写合同等价断言。源码已修改，未编译、未运行本项目或上游测试，不宣称实际性能收益。

`task_definition_reuse` 默认开启，通过注册快照中的 `task_definition_protocol` 及精确注册关系已安装状态选择协议；关闭、旧能力或自定义 Backend 仍沿原完整请求。NetworkSchedulerBackend 拥有查询私有的有界定义描述和驻留提示，异步客户端合并同 Worker 注册代/Stage/定义的首发；首次完整提交顺带尝试驻留，无预安装往返。描述最多256份、按 wire×128+64KiB 总计不超过32MiB；提示最多1024项，等待者仍由原派发计数和完整字节计费约束。超出本地描述预算直接使用完整请求，不积累无界提示。

完成/拒绝直接通知等待者，Stage/Query 退出立即消费未发送等待者；已发送请求仍按原未知提交、取消与期限排空。引用 miss 同身份完整回退，不能把先前未知接纳改成未接纳。新路径使用原接纳绝对期限及原单 RPC 期限，不在补装/回退时重新计时。缓存不参与 offers 排序、FIFO、每 Worker 4个发送额度或 TaskSet/Registry 状态裁决。协议、身份、版本、取消及恢复合同统一见 [Task 定义复用](../reference/protocols/task.md#worker-公共计算定义复用)。

依据 Spark v4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DAGScheduler.submitMissingTasks`（公共 taskBinary 序列化并广播、序列化失败终止提交）、`TorrentBroadcast.readBroadcastBlock`（按广播身份合并加载与本地复用）、`ShuffleMapTask.runTask` / `ResultTask.runTask`（每 Task 独立恢复可变执行对象）。已读 `BroadcastSuite` 的多线程访问、每 Executor 单实例、unpersist 后重用及 destroy 后拒绝断言，未运行上游套件。lemo 复用受检不可变 base，首发通过现有 Task 通道传输；没有 Torrent/P2P、跨查询缓存或新增 DAG 阶段，Worker canonical可按[精确字节凭据](worker.md#worker-精确重放凭据共享)共享公共片段；动态部分与完整回退仍编码，不能声称全部编码/复制成本消失。

### Task 成功元信息一次性交接

支持 `task_result_protocol=1` 且主查询开启优化时，合法成功终态通知进入原结果读取 FIFO，在取得每查询两份读取额度之一后，由原四线程结果池调用 `FetchTaskResult`。一次返回完整 Manifest、逐输出 SHA256 和同 incarnation 的观察序号；完成后进入原 query-serial confirm 和最终取消/注册围栏下的选择。通知只允许等待结果，不登记选中输出、不确认终止，也不提前归还 Registry 的未知预留。失败/取消状态仍走原 TaskStatus；旧能力、关闭优化及大响应继续原 TaskStatus + OutputMetadata 路径。没有逐 Task inventory 探测或新的工作线程。

Master 将组合读取、兼容路径的摘要读取和串行确认投递到结果池时，核对 Attempt 身份及注册代次，并让作业持有派发时的只读请求快照。各回调共享这份快照，无需再复制调度器中的可变请求。候选同时持有回执和输出摘要。组合读取一次交付两者，兼容路径在读取回调返回后填入摘要。确认和指标冲突重试只读同一份回执和摘要，取消时在途回调仍能读完。控制线程消费两个阶段的 future 后，在原有围栏内选择结果。指标冲突时，TaskSetManager 保留本 Attempt 已校验的候选和 Coordinator 准备的待选输出（含输出位置及可选的压缩回执），只丢弃过期的指标提交动作。在原有重试期限和串行确认额度下，结果池只重新准备指标，仍使用完整候选和原请求快照。临时指标文件在每次准备结束后删除，输出中的路径恢复原值。取消或丢失 Attempt 时随候选一起释放待选输出。选择成功才转移普通回执或采用稀疏 Shuffle 的压缩回执。TaskSet 的唯一终态事件按提交顺序接管已选回执，失败退役时仍保留选择标记。

Worker 两条元信息入口共用原读者/文件检查：锁内核对成功回执并取得 immutable Manifest 与 MetadataRead，锁外检查文件存在/大小、物理段或 ManagedBuffer，锁内重验相同回执/产物记录、未取消/未退役及服务仍在运行，然后分配观察序号。返回拥有数据的协议对象，读者在状态锁外释放。这里使用发布摘要，不新增整文件重哈希，不保证回复后文件永不丢失；实际块丢失仍沿原 Shuffle FetchFailed/DAG 重算。

新接口不传 SQL 行或计算 payload，不改变 ArtifactLifecycle/OutputTracker 权威。`task_result_header` 只构造一次 wire Manifest，并为摘要与观察字段预留保守的消息上限；组合超限返回小型 `use_legacy` 回执，不创建新的间接结果存储。此少见路径会多一次小回执，正常成功从两个主动 RPC 变为一个。坏身份、坏摘要及网络失败不能伪装成兼容降级。优化配置由[部署指南](../guides/deployment/cluster.md)维护。

进入读取队列时只保存成功观察及精确 Attempt，不伪造 candidate。按时收到终态后，结果等待不再被误判为计算超时；仍沿用 `max(3000,rpc_timeout_ms)` 的元信息 RPC 期限。每 Attempt 的取消 token 覆盖排队作业及在途 RPC，退役、abandon、detach 和已确认成员丢失均中断所属读取，再按原完成事件排空；取消读取不替代 CancelTask/CloseQuery。future 就绪不自行归还查询读取计数，控制宿主消费/排空时恰好归还；FIFO、共享有界池、query-serial confirmation 及原错误/恢复分类不变。无验证的坏回执不能作为终态确认释放未知预留。

依据固定 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 Executor 成功状态发送、TaskResult 的 Direct/Indirect 信封、TaskResultGetter 的有界池/锁外处理及 TaskSetManager.canFetchMoreResults/handleSuccessfulTask 的大小与重复完成约束；TaskResultGetterSuite 覆盖直接/间接结果、大小限制及丢失重试。采用统一成功信封、受控结果处理及原选择权威。lemo 保留轻量批量状态通知和一次有界拉取，以维持文件存在性检查及生命周期通道隔离；不照搬 JVM 序列化、直接推送完整结果或新增 BlockManager 间接结果存储。已阅读上游源码/测试，未执行上游套件；功能验证不能证明端到端加速。

### 异步工作与有效输出的交接

后台线程只返回固定请求/Worker 身份的回复或验收候选；任务状态仍由调度所有者推进。完成通知只是唤醒，不能以通知先后替代结果就绪与身份校验。

| 边界 | 所有者与生效条件 |
|---|---|
| 准备/传输/读取完成 | 有界工作池返回 future；池满保留原身份等待，不借此建立新 Attempt 或重复预留 |
| 候选验收完成 | PreparedTaskResult 还不是有效选择；有状态确认保持原查询串行边界 |
| Attempt 选择 | 在取消围栏与当前 Worker 注册围栏内核对 owned 请求、完整输出及摘要，再执行选中回调；锁忙时保留同一候选，不换身份 |
| Stage 结果登记 | DAG 核对 TaskSet 与 Stage 轮次后收集所选输出；缺失集合为空才完成本轮，短期交接队列不能成为第二份输出权威 |
| 查询退出 | detach 撤销就绪资格并排空已接纳的后台工作，之后才能销毁回调/输出所有者；远端关闭与容量确认继续分别处理 |

调度状态锁、取消终态锁和 Registry 锁各保护自己的状态；不得在 master 全局控制路径等待长 RPC 或来源准备。现有注册围栏中的选中回调是短临界交接，不能随意扩展为网络/存储操作。来源持有的退出还须遵守[元信息生命周期](metadata.md#从绑定到执行的生命周期)，不由 detach 推导已经释放。

对显式无文件的稀疏 Shuffle 输出，Master 先校验 Worker 的完整清单、坐标、位置和摘要。选中输出按端口保留已验证的空桶位图，实际块仍保存完整位置和精确摘要；TaskSet 的完成回执只保留用于行数和字节数汇总的输出。输出跟踪器按 Attempt 管理位图，Worker 丢失时连同该 Attempt 的块一起失效。共享 Shuffle 元数据分页仍按计划域交付原有空块证明，缺失生产者或未知坐标不能作为空块。AQE 汇总和单块查询使用同一位图，零行零字节的桶继续参与分区统计。空域表示参考 Spark v4.0.1 的 [HighlyCompressedMapStatus](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/MapStatus.scala#L162-L204) 和 [MapStatusSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/MapStatusSuite.scala#L51-L94)。lemo 沿用精确块大小及摘要，位图仅替代已验证的空记录。

<a id="432-queryservice-与-coordinator-的执行终态交接"></a>
<a id="result-storage-modes"></a>
### 结果存储模式与生命周期

发布、读取、取消与原生客户端适配细节见[结果存储参考](../reference/result-storage.md)，本节维护状态权威与生命周期合同。

服务发起的普通远程读在 Coordinator 发布清单后，仍可能因动作回调或登记失败结束。服务登记完整文件清单之前，执行线程负责按本次发布的原始文件身份尝试释放。登记成功后，只有服务的消费和归档流程可以发起后续释放。交接不改变 Job 已完成的事实，清理失败不能触发业务重算或掩盖原错误。Worker 保留尚未确认删除的文件责任和额度。

SubmitCursorPlan 和 SubmitPlan 的用户查询均由生产 Worker 将结果分区写入 S3/HDFS，确认后按独立结果租约交付。客户端从 Master 游标按序读取，可在客户端导出单文件。

S3/HDFS 的 RemotePartitions 成功结果（含显式文件提交）由 master 固定保留期限，默认 8 小时，与短期消费租约分开。关闭 Portal、断线或释放消费句柄不提前删除已归档数据；期限不因读取或重启延长。到期停止新读者，仍有有效消费租约的读者可排空，再由原 Worker reaper 删除。失败、取消及未提交的归档交接尽快回收；删除失败保留责任和额度。

<a id="result-history-restore-size"></a>**归档恢复的规模边界**。接纳额度只计活跃查询。[Catalog 分页恢复](../reference/result-storage.md#期限与恢复交接)按页返回记录名，Master 与 Worker 逐条加载，完整恢复后才就绪。分页限制单个清单响应的大小。单条记录仍受原 RPC 上限约束，恢复用时和会话索引空间随保留量增长。

接入 Catalog 时，Master 在 Catalog 保存结果 Schema、顺序、指纹、期限、稳定 Worker 身份及提交标志。Worker 在 Catalog 保存确认文件的恢复记录。元信息有版本、SHA256、原子替换及文件/目录 fsync。master 先持久化 pending 清单，再确认各 Worker 归档，最后提交清单后才报告 SQL 成功；重启遇到 pending 清单不重跑 SQL、不返回成功，按原文件身份撤销交接。读取通过已安装成员关系查找同一稳定 Worker 的当前代次，旧 incarnation 请求仍被拒绝。普通 Task/Shuffle 不恢复，也不把新 Worker 误认为原所有者。

成功结果记录与数据删除相互独立：Worker 未确认物理删除时，master 保留目录记录重试；Worker 在远端文件及持久记录删除之前不归还结果额度。HDFS 原生候选另有 CREATE 前意图记录，重启后已确认拥有的未选中文件继续删除；未知 CREATE 仍隔离保留，禁止猜测归属删除或宣称已收回容量。具体职责和边界见[Worker 设计](worker.md)及[部署指南](../guides/deployment/cluster.md#远端结果存储)。

ArchiveResult 的 Busy 重试只针对Worker明确返回的 RESOURCE_EXHAUSTED，不重发给NameNode。客户端本地Control额度耗尽时按实际permit释放事件等待，不发送RPC；等待不持有额度，取消与原截止时间均可退出。远端Busy由同进程中同endpoint/incarnation的调用共享冷却窗口：按20/40/80/160/250ms上界的半区间随机退避，最多12次实际尝试，沿原总截止时间；冷却后只放一个真实请求试探，成功再恢复正常并发，较早在途成功不能抹去较新的Busy。健康路径不新增等待；注册代次更换仍由Worker原围栏处理，新incarnation不继承旧冷却。进程内最多1024个peer状态、每peer128个归档调用，超限在发送前拒绝。此机制不改服务端接纳、Task并发、原资源计费或持久化次序。

网络错误、截止时间及持久化结果未知继续向上交接，不自动重试。QueryService停机取消归档等待和在途RPC；publication阶段中断仍报告发布结果未知，不能伪称SQL取消或撤销已持久结果；pending/committed恢复及清理责任保持。用户取消仍服从原publication围栏。后台reaper、消费租约及其他RPC重试策略不变。

退避依据固定Hadoop3.3.6 `rel/release-3.3.6` 的 `RetryPolicies.ExponentialBackoffRetry`、`calculateExponentialTime`：采用有界次数、指数增长和随机退避；适配为本项目ArchiveResult专用共享冷却和原总截止时间，抖动取上界的[0.5,1]，未复制Hadoop的[0.5,1.5]或通用RPC重试代理。未执行上游测试；本地协议夹具不等于多节点HDFS验收。

接入 Catalog 的 cluster 保留 Catalog、相同公布地址、归档前缀和角色配置即可更换 Master 和 Worker 本地盘。只允许一个活跃部署，不提供 HA、跨部署接管和在途 SQL 恢复。

#### 来源与结果

输入按固定来源绑定。结果根的配置与权限见[远端结果存储](../guides/deployment/cluster.md#远端结果存储)。

### QueryService 与 Coordinator 的执行终态交接

查询终态等待由 QueryService 维护有界观察集合，终态快照、登记与消费续租沿原查询锁裁决；完成信号只唤醒观察者，不取得执行或输出选择权。取消观察与取消查询分别退出，断线按原身份重观察，未收到 Submit 回复时仍不能新建身份重放。等待窗口、准入、续租和错误边界统一见[frontend–master 协议](../reference/protocols/frontend-master.md#消费租约终态与写入)。一个共享事件/期限线程完成等待回复，gRPC OnCancel 只通知共享信号，OnDone 释放 reactor；停服先结束观察，再等待原执行者排空。

此交接采用 Spark **v4.0.1** [JobWaiter](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/JobWaiter.scala) 的 Promise/Future 成功、失败完成及异步取消原则，核对 [DAGSchedulerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的任务成功、失败和取消断言。lemo 跨 PG/Master 进程，适配为有界延迟回复而非 Driver 内 Future；保留原消费租约和状态权威。核对固定 gRPC **1.76.0** 的 `server_callback.h::ServerUnaryReactor`、`server_context.h::IsCancelled` 和 `client_callback_end2end_test.cc` 的 CancelRpcBeforeStart/UnaryReactor：请求对象保留到完成，取消后仍 Finish，OnDone 后销毁。未运行上游测试。

QueryService 的请求登记、消费者租约和结果释放，与 Coordinator 的执行终态分开。Coordinator 的取消接受与结果发布使用同一个串行裁决边界：取消先被接受则阻止成功发布；发布或失败先终结执行则拒绝后续取消。QueryService 必须使用取消返回值，不能因收到取消请求就改写执行结果。

本地结果文件与远端分区游标保留两种交付合同，内部由 `execute_result` 返回统一的 `DeliveredQueryResult`（实际发布路径和远端租约引用），QueryService 不自行推测产物位置。Coordinator 对同一有序选中输出集合执行一次文件准备遍历；本地适配器下载并核对摘要，远端适配器保留 Worker 租约并在发布前确认续租。两者的最终输出不可用均交同一 DAG 失效/缺失补算循环处理，再从当前选中集合重新准备；未知 hold 回复仍登记待释放引用，补算前撤销本轮临时保留。两种读结果经同一终态锁内的取消检查发布：本地文件以 rename 交付，远端清单以内存终态和选中引用交付；本地合并顺序、远端 TTL/限额及发布后的消费失败边界保持原合同。表输出继续使用独立的事务交接意图与回执，不混入读结果发布。

- 排队或规划期间尚未安装 Coordinator 时，QueryService 接受并保存取消；若仍需安装执行器，必须在执行前转交。已接受的取消不能重新进入派发。
- 调用 Coordinator 的取消裁决时不持有 QueryService 登记锁，防止在途派发围栏拖住其他查询请求。内部表原生 publication 接纳前等待已开始的取消裁决完成；等待期间释放登记锁，进入 publication 后仍遵守不可宣称回滚的边界。
- 已安装 Coordinator 时，仅其返回接受才记录执行取消并撤销排队资格；返回已终结时，取消接口返回 terminal，等待原执行结果交接，不把成功或失败改写为取消。
- Coordinator 正常返回代表成功发布；取消异常代表执行取消，其他异常代表失败。QueryService 不用停服、消费过期等标记覆盖正常返回；规划阶段失败可按此前已接受的取消归类。结果服务登记本身失败仍作为结果交付失败报告。
- 消费租约过期使消费者不可续租或继续读取，关闭游标并在执行退出后回收结果；若执行尚未终结则请求取消，若已经发布则保留成功事实。消费放弃、资源清理完成和执行取消不是同一状态。服务关闭也遵守相同取消裁决。
- 结果发布、独立结果持有与 QueryService 登记成功后可以报告 succeeded，不等待 Worker 普通产物的物理删除。Coordinator 向每个 Worker 发出一次 CloseQuery；draining 或关闭结果未知交既有 Registry 后台追踪，不在结果路径轮询清理。只有 closed 才确认对应资源回收，未确认时保留原账本。显式 release 仍须等待执行者及结果读者退出，但不撤销独立结果持有，也不将普通产物删除完成作为 SQL 成功条件。观察历史保留执行结果，不能因消费者离开而写成 cancelled。

QueryService 的执行阶段由一份类型化阶段值表示，对外仍输出 admission/planning/execution/publication/result。写入是否正在 publication 由运行状态和该阶段共同确定，不再保存独立的发布布尔副本；取消、租约回收及 publication 未知错误分类读取同一事实。读结果、写确认和执行异常共用结束记账入口，登记结束时间、撤销 FIFO 资格并移除执行器持有；消费租约、结果释放和已接受取消仍保持各自语义。

本地结果文件在发布时生成摘要，首次取批在查询登记锁外核对文件大小和摘要。过期或释放后由原查询清理目录。观测先在锁内复制有界状态快照，再锁外读取诊断文件；与释放并发时文件可以缺失，观测不延长查询或结果寿命。

消费扫描只识别期限、接纳后台工作和消费回执，不等待网络续租或游标退出。远端结果按 owner/incarnation 独立维护续租进度，使用有界续租池；过期取消、游标关闭及释放使用独立有界清理池。每查询至多一项过期清理、每 owner 至多一项续租；池满保留待办和原资源账本，后续扫描重试。服务关闭停止扫描后排空两个池，再销毁结果读取与传输所有者；有限池不构成任意饱和负载下的续租时限或公平保证。

显式 release 已被接受但本地清理失败时，查询继续由消费扫描交给原清理池重试，不等待原消费期限。删除确认前保留查询及结果额度；清理错误单独写入进程日志，不能覆盖原执行错误。诊断留存、任务终态和物理回收是独立责任，日志不成为恢复权威。

<a id="metadata-planning-isolation"></a>
`DescribeNative` 与 `ExplainPlan` 共用独立两线程、64 排队项的元信息规划池；解析、目录准备和规划不占 Control RPC 池，不创建 Query、Stage 或 Task。RPC 回调非等待取得登记锁，登记锁繁忙或队列满返回可重试 `RESOURCE_EXHAUSTED`，停服围栏返回 `UNAVAILABLE`。已接纳请求完成后才回复，原元信息错误映射保留。客户端取消/期限和服务停止通过同一 `PlanningCheck` 传给 resolver；排队取消跳过 resolver，协作式执行取消返回 `57014`，晚到结果不交付。Describe 的生产适配将检查传给固定来源解析，并在原生 Binder 调用前后检查；不承诺中断 Binder 内部或不支持取消的底层调用。停服先取消并停止接纳，再排空规划池和延迟回复，最后销毁 RPC 所有者；非协作调用可能延长退出。

`ReadContext` 也复用上述两线程、64排队项的元信息池与停服围栏，不再同步占用 Control RPC 线程；计入下述 LookupWriteReceipt 后四个入口共享预算，不能各自解释为独立的64项队列。请求只取得来源描述，不创建 Query 或读取事务。内部 resolver 取得原请求取消上下文，生产 `describe_source_bindings` 在授权前、每个来源读取前后检查，并将同一上下文交给 `FixedSourceResolver` 的 Describe 路径；支持的 Metadata Describe 等待沿既有 gRPC TryCancel 退出，原期限、权限、Schema、来源顺序及固定身份校验保持。排队取消不调用 resolver，在途取消不继续后续来源，晚到描述不交付。ReadContext wire 没有 error 字段，保留原 gRPC 错误映射，协作式取消/停服取消返回 CANCELLED；登记锁繁忙/池满为 RESOURCE_EXHAUSTED，已停止接纳为 UNAVAILABLE，不改变 DescribeNative/ExplainPlan 的结构化 SQLSTATE。

`metadata_planning` 增加 ReadContext 的真实 RPC Control/Submit 接纳隔离、来源顺序、原错误映射、排队取消、混合入口共用64项预算及停服排空断言；`query_preparation` 通过生产描述适配与回环 Metadata peer 检查非协作服务端仍阻塞时客户端取消、停止后续来源、授权拒绝、独立请求及固定身份。新增 C++ 断言按用户要求未编译运行；上述两层夹具不等于整个 application→Master→真实元信息服务的端到端验收。共享元信息池饱和仍可推迟其他元信息请求，非协作目录/文件读取仍可能延长排空；SchemaControl 及其写入未知语义保持原范围，未随本项异步化或获得取消。

`LookupWriteReceipt` 同样复用原有界元信息池和延迟回复，不占 Control RPC 线程、不创建 Query 或事务。原请求取消/期限与服务停止经内部 `ClusterWriteReceiptResolver`、生产 `QueryWriteReceiptLookup` 传至 MetadataClient 的只读 LookupWriteReceipt RPC，保留原5000ms期限。授权前、远端调用前后及回复前检查同一上下文；排队取消不调用 resolver，停止先围栏新接纳并取消，再排空已接纳查询及回调所有者。登记锁繁忙/池满返回 RESOURCE_EXHAUSTED，停止接纳返回 UNAVAILABLE；请求已接纳后的协作式取消通过原 ResultError 返回57014，客户端取消/期限的传输结果仍由gRPC决定。原权限、operation ID、状态和已提交回执内容不变，未知查询结果不转换成写入失败/成功。查询者可继续按原operation查询；取消客户端不证明元信息服务已经退出，也不取消已提交业务写入。写入准备内部的既有回执检查保留默认空上下文，未将新取消行为带入写入提交、seal、abort或恢复收尾；SchemaControl不在本项范围。

该项沿用下述固定 Spark 异步端点隔离/完成回复依据，保留 Lemo 的有界池、原持久回执权威与退出排空，不移植上游无界排队或强制线程中断。`metadata_planning` 增加回执查询的 Control/Submit隔离、结构化错误、原operation/已提交回执、排队/在途取消、四入口共享64项预算及停服后丢弃迟到回执断言；`query_write_preparation` 经过生产适配和真实回环Metadata RPC，覆盖取消先于非协作服务端退出、提前取消不授权/不发RPC、权限拒绝、独立查询、原operation再次查询及原状态/error透传。新增 C++ 断言按用户要求未编译运行；分层夹具不是完整application到真实TM的端到端验收，真实服务负载、持续饱和及停服延迟仍待验证。

隔离与延迟回复采用同一固定 Spark 4.0.1 commit 的 `BlockManagerStorageEndpoint.doAsync` 及 `RpcEnvSuite` isolated endpoints 机制；取消核对 [DAGScheduler.cancelJob/handleJobCancellation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 和 [JobCancellationSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/JobCancellationSuite.scala) 的取消组及后续工作断言，采用显式取消传播和取消后不执行待办原则。这里仅适配元信息规划请求，不把它注册为 Spark Job，也不采用 JVM 中断、无界队列或上游停服的强制线程中断。`metadata_planning` 用真实 RPC 与 resolver 闸门检查 Control 隔离、两个入口的取消、64 项排队拒绝、错误映射及关闭围栏/排空；它不执行 SQL/Binder，不代表多机容量验证，未运行上游测试。

<a id="metadata-planning-integration-validation"></a>
元信息规划的应用装配/Binder 集成验证仍为 L2 证据缺口，接收人待分配、未派单。正式 `prepare_dev.py` 在原生 Catalyst ingress 的 `catalyst_analyzer_read.cpp` 编译停止：`Stack` 不完整及 `Explode/PosExplode/Inline` 定义不可见，本地准备证据为 `runs/metadata-planning-dev/report.json`。该文件未由本次修改；独立 Master RPC 夹具不能替代应用装配与 `native_analysis_network`。重入条件为原生入口恢复构建，再编译应用装配并运行真实分析/Binder 网络场景；本项不声明生产 Binder 内部可即时取消，也不因 RPC 夹具通过关闭该集成缺口。

`ReleaseQuery` RPC 在回调中非等待取得登记锁并接纳到原两线程、64 排队项的清理池，耗时远端释放、诊断留存和本地删除不占生命周期 RPC 线程。登记锁繁忙或清理队列满返回可重试 Busy，不开始该次释放；已取消且尚未执行的请求跳过处理。清理作业继续沿原 release 校验及结果保留合同执行，完成后才回复 `released`，失败返回原错误；客户端在作业开始后超时不撤销已接受的清理。内部同步调用仍由其调用线程等待。停服先围栏新接纳，排空已接纳清理及其延迟回复，再销毁服务与回调所有者；慢文件系统仍可能延长停服，不承诺固定退出时限。显式释放与过期清理共用原预算，不新增逐请求线程或无界队列。

此交接参考固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BlockManagerStorageEndpoint.doAsync/receiveAndReply](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockManagerStorageEndpoint.scala)：删除交给独立执行资源，完成后 reply、失败后 sendFailure；调用方的等待不占端点分派线程。核对 [RpcEnvSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/rpc/RpcEnvSuite.scala) 的 isolated endpoints，以及 [BlockManagerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/BlockManagerSuite.scala) 的 SPARK-32091 活跃/丢失 Executor 清理失败断言。Lemo 保留 gRPC 延迟回复、原状态与关闭确认权威及有界清理预算，不照搬 Spark 的 100 线程池、无界排队或丢失 Executor 的失败容错规则；未运行上游测试。`explicit_release` 通过真实 QueryService/RPC 和测试私有文件系统屏障检查慢释放期间取消推进、清理完成前不回复成功、队满拒绝、排队取消、失败保留/重试及停服排空，不执行 SQL 或代替多机容量验收。

后台清理与关闭排空参照同一固定 Spark commit 的 `ContextCleaner.keepCleaning/stop` 和 `ContextCleanerSuite` 的显式/自动 Shuffle 清理断言：识别可清理对象与执行阻塞清理分开，停止时等待在途使用结束。这里按显式消费租约驱动，不采用 JVM 弱引用或 GC；按 owner 续租和独立有界池是对既有 lemo 结果保留协议的适配，不代表迁移 Spark 全套清理器或获得端到端时限保证。

本边界保留读取取消/发布终态裁决；内部写入增加独立 native publication 阶段。成功物理表交接后、原生提交尚未接纳前，QueryService 仍可阻止提交；进入 publication 后不声明回滚，执行失败也不能被迟到取消改写。结果恢复及异步镜像不由此扩展。

<a id="remote-result-prepublication-rpcs"></a>
### 远端结果发布前的租约 RPC

RemotePartitions 的结果保留现已由查询私有事件窗口推进，默认每查询 4 个在途、同 Worker 单在途，可配置为 1。完成/取消通知直接唤醒，准备期和交付前仍逐 key 续租；机制、上游依据和未知上传边界见[远端结果存储参考](../reference/result-storage.md)。该窗口不共享新的全局执行器，也不改变 ResultStore 的存储及回收权威。

此前 `master_result_prepublication` 通过真实控制链路和回环 gRPC、合成 Worker 元信息，记录旧实现 F 次串行 retain 加 F 次串行 renew 在受控延迟下的等待放大；它不执行 SQL、payload 或 ResultStore，属于历史补证，不能当作当前实现或端到端性能验收。

逐 key 确认、取消及未知持有清理继续保留。不能以查询级续租代替全部选中 key 的发布前存在性证明，也不能让同查询已退役的旧代干扰有效新代；cluster 使用远端存储不取消 Worker 的独立结果租约和未知写入责任。

### 查询结束的 Backend 交接

Coordinator 组织查询结束后的 Worker 清理，经 TaskScheduler 的查询级入口转交 SchedulerBackend，不能为关闭查询另建一条直接调用 Worker 客户端的执行通信路径。Backend 只发送指定 Worker 启动实例和 Query 的关闭请求，返回已确认关闭或仍在清理；通信/协议异常保留为未知，不转换成关闭成功。

清理集合由 TaskScheduler 在成功预留后、准备与发送前记录完整 endpoint/incarnation/registration，包含成功、失败、取消及派发结果未知的目标，不包含仅被发现的成员。owned 描述保留到查询清理结束，Backend 下标压缩不撤销清理责任；关闭沿原精确身份发送，不能重新发现同地址的替代实例。该集合只定位清理对象，不成为成员或资源账本。

定向工作定位依据 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskSchedulerImpl.addRunningTask/killAllTaskAttempts`、`CoarseGrainedSchedulerBackend.KillTask`，及 `TaskSchedulerImplSuite` 的 “killAllTaskAttempts shall kill all the running tasks”。采用按任务已关联 Executor 定向处理、没有派发则不发送的语义；lemo 保留预留后可能未确认派发的目标，以及 Query 关闭围栏和 Registry 确认释放，不复制 JVM Executor 生命周期，也不声称 Spark 提供逐 Query 的同名关闭机制。

Coordinator 对原清理集合的首次关闭采用有界并发：每查询最多4个在途调用，复用共享的 `AsyncWorkPool` 清理执行池（4个线程、最多64个排队项），不按Worker或查询增加线程池。完成事件唤醒调用方，按已完成项补入窗口，不等待最早请求才处理其他完成。关闭仍经TaskScheduler→SchedulerBackend，调用及等待期间不持有调度状态锁；确认和错误观察只在调用方串行交接。队列满或启动异常按未确认结果交回，不改为同步串行调用。成功、失败、取消及SQL执行域最后释放共用该入口，不把用户取消传给清理等待。首次请求至多发出一次，保持原诊断及跨模块清理顺序，将是否确认关闭连同原 Worker 注册身份交给 Registry 后台追踪。Registry 是容量权威：确认关闭才释放对应 Query 的残留预留；draining 或异常保留预留及后续核对责任，旧注册关闭回执不得释放新注册的资源。Backend 和 TaskScheduler 的关闭入口不自行释放资源或改变 Query 终态；查询已取消或节点被标为不可派发也不能阻止清理尝试。

成功、失败和取消共用 Coordinator 的清理流程。调度回调退出并排空后才退役输出；未发布结果持有的回收异常、单个 Worker 的关闭异常或 Registry 交接异常单独记录，不跳过其余 Worker 的关闭及后续本地退出。无法核定结果发布标记时保留远端结果持有，由原租约回收；资源交接异常不声明已释放预留。若调度 detach 本身失败，则停止删除仍可能被回调访问的资源，记录清理未完成且不改写原查询结果。文件服务退出并排空读取者后才删除镜像；已发布结果与不确定的 publication 暂存继续服从原保留条件。

关闭批次排空所有已接纳调用后才返回；单项RPC异常不停止其余目标，观察回调异常延后到批次排空并完成其他目标交接后上抛。Backend/查询及共享执行池必须覆盖在途调用，清理观察不拥有资源释放权威。该入口只降低首次关闭的串行等待，不提前报告本地退出、不把结果成功改成资源已释放；慢RPC仍受原期限约束，不能推导查询返回延迟已消除。Registry 后续核对采用下述有界异步机制。

固定上游依据为Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核对 `BlockManagerMasterEndpoint.removeRdd` 的异步请求与 `Future.sequence` 汇聚，`BlockManagerStorageEndpoint.doAsync` 的后台处理、成功回复及错误回复，以及 `BlockManagerSuite` 的正常超时失败与SPARK-32091丢失Executor清理场景。采用异步发起、收敛完成与逐项错误保留原则；4/64共享池、每查询4路、队列拒绝交接和等待排空是Lemo适配。保留原身份、Registry确认释放及读取参与者证明，不采用Spark按Executor丢失忽略错误的释放规则；未运行上游测试。

`master_control` 的 `parallel_query_close` 使用真实TaskScheduler和受控Backend，覆盖4路窗口、最早请求阻塞时的完成收敛/补入、原身份关闭、draining/未知分别交回、取消不跳过清理、观察异常排空，以及宿主退出后分离查询句柄的池寿命。新增C++断言尚未编译运行；队列饱和交接、真实网络超时和端到端延迟仍待运行验收，不宣称性能收益。

Registry 的后台容量清理与来源读取退出核对共用最多 **8 个在途关闭 RPC**，复用传输层 callback unary API，不为请求增加等待线程。两个原维护线程在锁内选取到期项并登记原身份，在锁外启动 RPC；回调仅通知独立唤醒对象，已就绪 future 由维护循环消费，后完成的请求不必等待最早请求。满额后保留原到期队列，完成一项再补一项；该上限不是待核对集合或进程总内存上限，不承诺所有8项均慢时后续请求仍可立即启动。

容量回执仍核对原 endpoint/incarnation/registration，只有 closed 释放原 Query 残留预留；draining、协议错误及网络失败沿原1秒重试，不把失联解释为来源退出。来源观察仍只接受精确实例的关闭或既有根目录独占锁/启动代次替代证明，回调失败保留尚未确认的后缀，新追加的观察者不被旧完成项丢弃。来源确认回调仍在维护线程锁外执行，慢回调 I/O 可以占住这两个线程，本次只隔离远端关闭等待。销毁先关闭启动入口，再用 Registry 专用取消源撤销已接纳 RPC并排空 future；取消不算关闭成功，RPC回调不捕获 Registry。

固定上游依据为 Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：读取 [BlockManagerMasterEndpoint.removeRdd](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/BlockManagerMasterEndpoint.scala)、[EventLoop](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/util/EventLoop.scala)、EventLoopSuite 的顺序处理/启停/错误处理，以及 BlockManagerSuite 的 SPARK-32091 超时断言。采用远端异步清理和完成事件交接；保留 Lemo 的8项预算、原双维护线程和取消排空，不迁入上游无界队列，也不采用失联 Executor 可忽略清理失败作为来源退出证明。上游测试只读未运行。

`registry` 新增真实 callback RPC 夹具，覆盖容量清理与读取核对共用8项窗口、未知结果保留预留/来源持有、后发先完成补入排队项及停止取消不启动剩余项；既有 draining/旧实例/回调失败重试断言保留。按用户要求尚未编译或执行这些C++断言；真实网络故障、长期饱和及端到端延迟仍缺运行证据，不声明性能收益。

上述关闭确认作用于有效成员关系；Registry 的成员失效/替换会撤销旧域账本，不是向旧 Worker 成功关闭的证据。来源读取持有和远端文件的物理退出仍须独立核对，不能从新注册可派发推导旧任务已经终止。完整持有与等待关系见[Worker 资源设计](worker.md#资源退出与活性边界)。

此入口是 lemo 查询隔离与资源核对的适配，不声称 Spark 存在同名逐 Query Worker 关闭协议。Registry 自有心跳中的后续关闭核对保持既有实现；本切片不重构集群探测、文件传输、统计采集或 TaskSet 调度策略。

<a id="selected-output-task-lookup"></a>
### Stage 输出验收的只读 Task 查找

输出接纳和已验证统计汇总通过当前 `ExecutionPlanSnapshot::find_task` 按 Stage/Task ID 查找定义，不逐份 manifest 重扫 Stage Task 列表。索引由已有不可变 Stage 验证记录持有，映射 Task ID 到该记录拥有的 Task 位置；仅随成功验证的快照发布，未知 Stage/Task 返回空。索引不保存 Attempt、选中输出或运行状态，也不替代身份、布局、路径唯一性、溢出与 generation 校验。

新快照仅在原 Stage 完整验证记录可复用时共享索引；任务定义改变则重新生成。返回指针的有效期依赖快照持有，输出接纳使用当前已安装版本，旧快照的定义保持不变。独立 `summarize_stage/summarize_stages` 调用保留完整验证，并在单次 Stage 汇总内建只读查找表，不缓存调用方可变对象的地址。

Task 查找从逐份线性扫描改为有序映射查找，索引构造及空间分别为每 Stage O(N log N) 和 O(N)；不代表整个输出验收都变成线性，也不省去 Stage 查找、布局绑定、统计聚合或输出规模成本。未量测锁等待、SQL 耗时、CPU 或吞吐收益。

实际读取 Spark **v4.0.1** `TaskSetManager` 的 `partitionToIndex/taskInfos`、`handleSuccessfulTask/handleFailedTask` 及 `TaskSetManagerSuite` 的重复 Attempt/推测提交与 partition 完成断言：采用身份到定义位置的显式查找、索引与完成裁决分离的原则。lemo 的索引属于既有不可变验证记录，不迁移 Spark 可变 TaskInfo、TaskSet 调度、推测策略或 JVM 容器，未运行上游套件。`stage_statistics` 覆盖稀疏乱序 ID、未知/重复拒绝、修订隔离、独立/快照汇总一致和既有 overflow/失效/generation/快照寿命合同；运行与生产规模证明分别判断。

### 生命周期与不变量

<a id="master-heartbeat-shutdown"></a>
**Master 停机与心跳（MASTER-HEARTBEAT-01）。** [查询服务](../../modules/query/runtime/master/src/query/query_service.cpp)先在互斥锁下停止接纳新的规划和查询，取消并收尾已有工作。此时 Worker 仍可能发送心跳。完成游标和异步任务清理后，Master 在锁外依次调用 [NetworkServer](../../modules/foundation/transport/src/server.cpp) 的 `stop()` 和 `join()`，始终保留回调派发使用的服务指针。传输层停止接纳，关闭 gRPC 并等待派发池空闲后，Master 才能清空指针。已接纳请求可能完成或被取消，Worker 无需先行退出。

直接用 `server.reset()` 触发关闭会先清空成员，仍在进入的 HeartbeatReport 可能在 dispatch 处访问空指针（诊断运行 `20261222T065647Z-bac41265`）。沿用 gRPC `f5ffb68d8` 的 `src/cpp/server/server_cc.cc` 中 ShutdownInternal 的截止时间取消与等待语义，以及 `test/cpp/end2end/shutdown_test.cc` 的在途请求验证思路。Lemo 保留现有立即截止策略，并额外等待本地派发池。验收由 `transport_lifecycle_burst` 控制心跳阻塞、排队取消和拒绝，`DistributedNdv.ManagedSliceTaskGroupDecisions` 在双 Worker 心跳和过期注册探测期间向 Master 发送 SIGTERM，检查退出码及退出后的拒绝。

以下是概念状态，不规定现有协议枚举名称或持久化格式：

- Query：已接纳 → 执行中 → 成功 / 失败；取消经取消中到已取消。请求取消先阻止新派发与重试，再组织在途终止。写入只有提交确认成功才可成功，结果消费和资源释放单独跟踪。
- Stage 执行轮次：等待依赖 → 就绪 → 已提交 → 完成 / 失败 / 已取消。已完成输出丢失时保留原轮次事实，通过新的执行轮次组织必要重算，不让旧事件完成新轮次。
- 物理 Task：待调度 → 执行中 → 成功 / 失败 / 已取消。可重试 Attempt 失败不直接将 Task 判为失败；成功要求存在唯一有效输出选择。
- Attempt：已创建 → 已预留 → 派发中 → 已接收 / 执行中 → 成功 / 失败 / 已取消。通信超时表示观测不确定，不是自动的终态；取消请求也不等于执行已终止。

完成事件可以早于接收确认或运行报告到达；状态处理不能依赖网络严格按此顺序交付。重复事件幂等处理，迟到事件按身份和执行轮次校验，不回退终态。失败报告、取消和成功输出竞态由调度所有者裁决；Query 取消已被接受后，不再发布查询成功结果。

一个物理 Task 同时只选用一个完整 Attempt 的输出。有限次数的可恢复失败可以创建新 Attempt，错误分类与重试预算明确表达；语义或协议错误不能无限重试。Worker 丢失先处理相关 Attempt，再核对输出可用性；上游输出不可用时仅修复必要依赖，失效 Stage 执行轮次的在途工作退役或取消。

按 Spark 的 TaskSetManager.handleFailedTask / DAGScheduler.handleTaskCompletion 分工：任务内基础设施失败由任务集管理者组织重试；FetchFailed 使当前 Stage Attempt 失效，将输入身份交 DAG 层核对、失效对应生产者输出并重新提交缺失任务。已验收且仍有效的分区结果可以保留；多个消费者报告同一输入丢失不能重复失效已经替换的 Attempt。修复只阻塞必要依赖，不通过排空整个查询或递归调用执行器来推进，无依赖的兄弟分支继续调度。

Stage 执行轮次由 DAGScheduler 的查询内存 Stage 记录分配并原样关联 TaskSet 及其完成/失败事件；单个 Task 的 Attempt 编号跨轮次保持单调。失效 TaskSet 即使仍有在途任务，也不能选择迟到输出或完成新轮次；资源只有确认终止后释放，无法确认时保留占用可能性。旧轮次只退役自身 TaskSet 与在途 Attempt，pending 摘要按 Stage 轮次核对，不能删除新轮次的就绪资格。节点重启/注册代次围栏与 Stage 轮次围栏共同生效，不互相替代。

错误是否重试与是否计入任务失败次数分别表达；Attempt身份沿查询单调分配，仅受身份溢出保护，成功旧Stage轮次不消耗新轮次的失败预算；同TaskSet实际尝试和累计失败仍受现有max_attempts保护，成功选中后清除失败计数；TaskFailure 的 Execution 类别仍按永久 TaskError 处理，Fetch 保持依赖修复，Infrastructure 保持 Attempt 丢失处理；可选引擎诊断仅用于观测，不按原生错误码或诊断文本推断可恢复性。取消或终态停止新的接纳、派发与重试，所有在途处理遵守同一取消围栏。

## 任务分配

<a id="task-placement"></a>
### Task 分配给 Worker 的功能契约

`NetworkOptions::task_timeout_ms` 与 `admission_timeout_ms` 默认为 60000 ms；支持 0..3600000，0 分别关闭固定 Task 运行期限、容量等待期限。任一为 0 时，不再由二者派生固定 Stage 总期限。关闭期限不关闭取消围栏、Registry 心跳租约、每次 RPC 的期限、Shuffle 传输进度检测或失败计数；没有期限的健康 push Task 等待事件，不把无限时刻加入定时队列，也不对无限时刻做加法。

无固定运行期限的 Attempt 在退役时改用独立的有界终止确认窗口：取正值 admission timeout、8 倍控制 RPC 期限及 30 秒的最大值。未知终止仍保留预留；在途 future 必须完成后才可释放其所有者。远端最终结果保留/读取保留有界操作期限：正值 Task 期限沿用原预算，Task 期限关闭时退回原默认 60 秒操作预算（至少 3 秒），不是查询总时限。此项不提供自动挂起任务诊断或查询自动恢复。

源码依据为固定 Spark v4.0.1 的 `TaskSetManager.resourceOffer/executorLost`、`HeartbeatReceiver.expireDeadHosts` 与 `HeartbeatReceiverSuite` 的失联场景，以及 `Executor.TaskReaper` 将取消后的处理与正常运行区分的方式；本项目采用可显式关闭绝对运行期限、保留成员失联与取消核对的适配，不移植 JVM/TaskReaper 线程模型，不声称已运行上游测试。

本节定义任务分配的可观察行为；下节说明当前实现这些行为的架构和选择策略。DAG 决定哪些任务输入已就绪，TaskScheduler 决定资源供给顺序，TaskSetManager 为具体 Attempt 选择目标，Registry 裁决共享容量；Worker 接收和最终输出选中是后续独立事实。

| 场景 | 当前行为与边界 |
|---|---|
| 多查询、多 Stage 竞争 | 先推进已有 Attempt，再按查询接纳 ticket、查询内 Stage ID 向就绪 TaskSet 供给资源；pending 按 TaskSet 请求下标处理，不按业务 task_id 大小排序。推进与完整资源分配轮次共用 TaskScheduler 状态锁，不因查询锁忙跳过；显式 DAG 准备/事件交接及准备/派发额度仍限制接纳，不承诺所有情形的严格全局 FIFO或公平份额 |
| 无可预留 Worker | 不创建已派发事实；保留 pending 并等待容量或成员变化；配置正值 admission timeout 时受其约束，0 关闭固定容量等待期限。一次选择失败停止继续探测该批其他 pending Task，避免无资源时逐分区重复扫描 |
| 选定目标 | 主路径先独立准备，再按完整 Attempt 与当前 Worker 注册关系原子预留，随后绑定目标并提交。预留成功不等于 Worker 接收；同一 Attempt 不重复扣费 |
| Worker 明确忙 | 保持同一 Worker、Attempt 和预留，延迟后重试提交，受容量等待期限约束；当前不会因此立即换到其他空闲 Worker |
| Submit 丢回复或连接异常 | 一次提交工作最多发送两次同一 Attempt，由 Worker 按规范请求去重；仍不能确认则进入现有失联处理及有限新 Attempt 重试，未知执行的全局预留仍保留 |
| 能力或准备不支持 | 独立准备在选址前完成；选址后核验目标能力，失败按原异常分类退出或恢复；没有全体候选能力预筛选，也不承诺自动避开不兼容 Worker |
| 取消、成员替换与迟到回复 | 取消关闭新派发入口；旧注册、旧轮次及退役 Attempt 不能选择输出。未知远端终止不因本地管线额度归还而释放共享预留 |

公平池、推测执行、自动扩缩容和 AQE 拆并分别演进；本节不新增这些能力。超时默认值、能力门禁和错误映射由[集群协议](../reference/protocols/cluster.md)维护。

### Task 分配架构与当前选择策略

```mermaid
flowchart LR
    D[DAG：就绪 TaskSet] --> P[并发独立准备 / 不可变 base]
    P --> J[有界就绪集合]
    J --> H[全局 TaskScheduler：优先级与轮次预算]
    R[Registry：共享容量权威] -->|每资源域每轮 offers| H
    H --> Q[查询候选映射与可用下标集合]
    Q --> M[TaskSetManager：选择 Attempt 目标]
    M -->|原子预留| R
    M --> S[发送额度 / 并发目标绑定]
    S --> B[SchedulerBackend：固定身份异步提交]
    B --> W[Worker：注册围栏 / 本地准入 / 幂等接收]
```

Task 计算基座在建立时固定协议、解析树和指标回执期望。直接标记复用定义校验时已解码的更新程序，Region、Range 和 Tail 复用已校验子基座的期望。Tail 用子程序的规范编码复核完整外层定义，继承指标绑定和期望后释放临时子基座。原始 TaskSpec 仍从更新程序核对状态布局。不可变基座的派发及回执检查复用这些静态信息，不重新解码完整计算图。Task 输入与输出绑定仍在请求快照准入时校验。普通结果读取只取得并解码回执；表输出在调用可能持久化 closed Attempt 的观察者之前，先核对回执与对象位置。结果线程池检查实际布局、摘要、指标及输出位置并准备选中记录。网络结果由 TaskSetManager 在确认回调前核对对象键，Coordinator 借用候选构造选中记录。OutputTracker 压缩稀疏 Shuffle 前核对完整布局和空桶证据，只为保留的桶复制输出、摘要并构造远端位置。带备用位置的记录仍保留。最终控制线程只核对身份和当前取消/注册/Attempt 围栏。OutputTracker 登记时对当前有效计划核对结果布局和位置，不重新授权计算。外部未准入的 TaskSpec 仍通过完整校验入口，不以调用方布尔标记免检。

依据为 Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `DAGScheduler.submitMissingTasks`、`TaskResultGetter.enqueueSuccessfulTask` 与 `TaskSetManager.handleSuccessfulTask`：公共任务定义与结果状态处理分离，结果取回/反序列化在线程池完成，调度锁内复用已解析结果并处理重复完成和 Attempt 选择。已读取 `TaskResultGetterSuite` 的大小限制/结果丢失重试及 `TaskSetManagerSuite` 的 SPARK-13343 推测 Attempt 竞争测试，未运行上游测试。lemo 保留原生文件、端口、指标回执和注册代次合同，不迁移 JVM 闭包或 Spark BlockManager；本次不改变恢复及状态权威。

全局宿主按优先级处理查询；同一资源域每轮只取得一次 offers。每个查询将其 Backend Worker 视图与共享 offers 按 endpoint/incarnation/registration 对齐，占用取本地与共享视图的较大值，防止重新打开其他查询已占槽位。查询内 TaskSet 按 Stage ID 消费剩余额度；实际容量仍在 Registry 锁内最终核对。

默认放置策略按已预留执行槽位的占用比例选择目标，同负载保持下标偏移轮转：

1. 令 i 为 Task 在当前 TaskSet 请求数组中的下标、tries 为本 TaskSet 中该任务此前已选择目标的次数、H 为当前查询候选数组长度。搜索起点为 `(i + tries) % H`；H 为零或可用集合为空时无目标。
2. SchedulingOfferBatch 在一次查询资源接纳轮内复用 available 且 occupied 小于 slots 的负载有序索引，按 occupied/slots、原候选下标排序；比例相同时从不小于起点的首项开始环绕。初始化 O(H log H)，占用或可用性变化只更新该 Worker 的索引项 O(log H)，不为每个 Task 重建兼容候选向量或重新排序。按负载层检查当前 Task 的协议兼容性、发送就绪及权威预留，成功即停止；同质可用候选的单次选择为 O(log H)，大量不兼容、发送阻塞或预留拒绝时仍可能遍历全部候选。最轻负载层指当前 Task 的最轻兼容层，不兼容节点不能触发均衡等待。最终预留仍由 Registry 核对，不能因本地索引绕过权威容量。
3. 执行负载资格与瞬时发送额度分开：准备管线优先在最轻负载层中寻找可发送目标；若该层暂时无发送额度，最多给予50ms均衡等待，再允许按负载顺序使用其他兼容可用节点。等待不预留、不增加Attempt计数，由额度释放通知或原事件定时器唤醒；不改变并发/字节预算、准入期限及失败/取消围栏。只有发送额度允许时才用当前Attempt身份预留，成功后绑定registration、递增Attempt并更新本轮占用。目标检查持有原预留，未接纳后的预留处理见下文。
4. 成功的预留经过发送池中的 Worker 能力检查、目标/Attempt 绑定与不可变请求快照，再派发；托管异步提交复用当前注册的 Task 能力，省略逐 Task Inventory 往返，完整身份和接纳检查见[集群协议](../reference/protocols/cluster.md#能力准入的检查层次)；明确未接纳时，按[Busy 重选规则](#busy-target-reservation)重选或重试，只有查询许可竞争可提前响应执行通知。确认接收后改用任务执行期限，结果通知和验收继续沿既有链路。

例如同规格的两个Worker各运行4个任务时，可先利用任一可发送节点；该节点增加至5个后，优先等待另一个4任务节点恢复发送额度，而不是立即持续填满较重节点。50ms等待到期仍有发送压力时允许回退，不保证所有时刻任务数严格相等。这里的 i 不是 task_id，也不是分区桶号。Backend 保留既有下标并追加新成员代次，候选顺序不等于每轮重新按负载排序；重试偏移也不等于历史失败节点排除。

当前选择利用可调度性、已预留槽位占用比例和有界发送就绪等待，没有基于数据本地性、CPU/内存实时负载、网络距离或预计时长的评分，也没有 Spark 的本地性等待、资源画像匹配或推测执行。非默认嵌入式调用者仅可注入 place_offers，消费同一 SchedulingOfferBatch，不保留单 Task 候选向量入口；成功返回即持有权威预留，不能由扩展钩子的存在推断生产入口已有其他策略。

实现入口为 [全局宿主与候选映射](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)、[TaskSetManager](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp)、[放置算法](../../modules/query/runtime/master/src/scheduling/scheduling.cpp)、[FIFO 包装](../../modules/query/runtime/master/src/scheduling/fifo_queue.cpp)、[Registry](../../modules/cluster/membership/src/registry.cpp) 和 [Worker 接收](../../modules/cluster/worker/src/server.cpp)。FifoTaskQueue 保存 ticket、摘要和诊断，顺序裁决在全局宿主；队列不持有工作定义或另一份资源权威。

<a id="busy-target-reservation"></a>
#### 明确未接纳后的 Busy 重选

`NetworkClient::SubmitCall` 只有在此前没有已发送但回复未知的请求时才把WorkerBusy或本地未获派发资格归为“未接纳”(outcome 1)；一次发送结果未知后，即使重试收到Busy或无法取得派发资格也返回“未知”(outcome 2)。TaskSetManager只为前者释放旧Worker完整endpoint/incarnation/registration下的预留并撤销旧发送资格；未知分支沿原失效/退役及Registry围栏，不据Busy推断旧Attempt停止。

开启查询 trace 时，[提交客户端](../../modules/cluster/worker/src/client.cpp)针对未接纳或未知的返回值尽力记录一次 `task_submission_admission`。按请求、查询、阶段、轮次、任务、Attempt、endpoint、incarnation、registration 和时间顺序关联派发。同一未接纳 Attempt 可能多次派发。事件使用原提交的跟踪上下文，缺失不参与调度判断。成功提交（含重试后成功）不产生该事件。

- `outcome` 取 `not_admitted` 或 `unknown`，沿用回给调度器的结论。只凭最后一次的 `reason` 不能解除此前发送的不确定性。
- `dispatch_permit` 表示未取得本地发送许可，不能区分查询围栏与任务集发送门。`local_rpc_busy` 指同步发起 RPC 时的本地 Busy。`submit_deadline`、`definition_deadline` 分别指发送前剩余毫秒预算不足、等待共享定义到期。`cancelled`、`definition_cancelled` 分别指发送时取消、定义等待被撤销。
- `submit_resource_exhausted` 和 `inventory_resource_exhausted` 分别来自提交或能力探测的 RPC 完成回调，不能推断具体是哪种 Worker 资源不足。`network_error` 表示网络错误重试耗尽，沿用未知处理。异常文本及任务载荷不进入原因字段。

明确未接纳的Attempt没有实际执行，因此重选移动其待接纳Worker绑定，沿用同一未使用身份和历史项，不额外消耗执行重试预算；一旦接纳成功绑定即固定。旧目标的完成回复已消费，目标快照重建前清除旧回复/状态索引，新绑定重新核验能力、注册及DispatchFence；状态通知仍核对完整Worker身份，旧目标迟到通知不能选择结果。所有曾预留的精确身份仍保留在查询清理集合中。

重选保持第一次预留时的接纳截止时间，不修改原waiting_since或在重选后重置期限。默认重试间隔 50 ms。优先选择另一个有可用槽位、兼容Task协议并可取得发送额度的目标，只有原目标可用时允许重试原目标，不全局拉黑Busy节点。没有合适目标时只等待原期限，不保证无饥饿或绕过资源额度。

**查询许可竞争。** [TaskSetManager](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp) 在发送线程尝试获取查询许可前读取当前 Job 的执行通知序号。只有查询许可返回空、任务集发送门仍开放且最终提交结果为明确未接纳，才允许同一 Attempt 第一次遇到该条件时按通知提前重试。拒绝记录以任务集内下标和 Attempt 编号匹配，普通 Worker Busy、本地 RPC 额度不足、提交期限到期与取消不会写入该记录。之前有过未知发送时，即使后一次没有获得许可，也必须继续按未知处理。

[调度器](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp) 在执行通知唤醒前推进序号，重绑 Job 使用独立序号。收到明确拒绝时若序号已变，可立即回到调度队列，否则在下一次推进时核对序号。提前唤醒只允许重新竞争，仍需检查取消、原截止时间、资源和发送许可。未收到执行通知、同一 Attempt 再次竞争失败时保留 50 ms 兜底。只收到普通资源变化不能缩短间隔。准备预算已满而保留预留的任务通过本地等待集合接收通知，其余任务沿用资源分配流程。诊断日志不参与决策。

默认流水线复用与Worker无关的准备快照，回到未预留队列前先取得原准备额度，再交还旧发送额度；准备预算已满时继续保留旧发送额度/预留并按原期限重试，不能把已展开请求停放为未计账内存。换目标复用与Worker无关的准备快照，再执行目标核验，不保留目标相关的有状态准备模板。取消/TaskSet退休沿原关闭派发门、排空future及清理责任退出，不新增执行阶段或公共协议。

固定上游核对为Spark **v4.0.1** 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [TaskSetManager.handleFailedTask](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala) 的copiesRunning、addPendingTask与按countTowardsTaskFailures计数，以及 [TaskSetManagerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala) 的TaskKilled不计失败、仍可推进断言：采用明确退出原运行记账后重新进入候选、非执行失败不消耗执行失败额度的约束。Spark没有本项目的同名Busy RPC/结果未知分类；lemo保留显式未接纳证明、未执行身份的待接纳重绑定、50ms和原截止时间，不复制Spark失败分类、Task ID分配或Executor生命周期。上游套件未运行。

`master_busy_admission` 在真实TaskScheduler宿主下覆盖准备流水线的替代节点、单节点、持续Busy期限、未知后Busy、旧目标迟到状态与取消，并覆盖准备额度已满后的交接、单发送额度和首次预留前等待已消耗时间的期限回归；受控双Worker RPC夹具验证真实客户端分类与重选/精确释放。该夹具不执行计算，真实计算与成员/恢复交接由既有network_cluster及master专项承接；不能由受控期限断言推导真实集群利用率或任意RPC的固定退出时延。

批量资源复用依据为 Spark v4.0.1 [TaskSchedulerImpl.resourceOffers/resourceOfferSingleTaskSet](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala#L358) 的一轮资源数组、逐次扣减及连续分配，以及 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala#L170) 的分散放置与 CPU 容量断言。lemo 保留自身的占用比例排序、同负载轮转、协议兼容、发送均衡等待和 Registry 原子预留，采用可增量更新的有序索引，而非照搬 Spark 的随机 offers 顺序；未引入本地性调度或单 Executor 补位。`master_control` 的内存 mock 对照改动前算法检查分配/预留序列，并比较 100/1000 个一槽位候选各分配 1024 个 Task 的候选检查数与耗时；它不包含 RPC、SQL 或真实 Worker，不证明集群吞吐。上游测试仅作源码依据，未执行。

<a id="shuffle-process-locality"></a>
**AQE Shuffle 进程本地放置。** 绑定 MapRange 和部分 mapper 的 PartitionPairs 时，从该次选中输出快照提取 Worker endpoint 与 incarnation。完整 mapper 域的普通 Shuffle 和 Skew Join 读取按 reducer 分别汇总实际选中块的字节数，偏好占该 reducer 至少 20% 的 Worker。Skew Join 先取两侧偏好的交集，无共同 Worker 时使用并集，对应 Spark 拼接两个已分区 RDD 的位置合并规则。仅在 mapper 与 reducer 数均小于 1000 时计算，合并区间取各 reducer 的偏好并集。调度器先尝试有空槽且通过原资格、发送额度和 Registry 预留的本地 Worker，再走普通候选。负载排序和同负载轮转适用于两次选择，原 FIFO 优先级、失败预算、成员身份和 FetchFailed 恢复路径继续由原 owner 管理。快照更新后从该次选中输出重新取偏好。偏好只随 Master 的请求对象存活，不进入 Remote 编码或内容摘要。

固定 Spark 4.0.1 的 [ShuffledRowRDD.getPreferredLocations](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L177) 为 mapper 规格提供位置，[TaskSetManager.dequeueTaskHelper](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala) 先尝试进程本地，再根据可用级别回退。[TaskSetManagerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala) 覆盖本地偏好受失败排除制约。Lemo 采用单次进程本地 offer 优先及即时回退，沿用已有发送均衡等待。Spark 的主机、机架分层和独立 locality wait 留作后续。新增 Master offer 断言覆盖满槽、实例变化、资格、发送额度和预留回退。Skew Join 的位置合并见 [ZippedPartitionsBaseRDD](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/ZippedPartitionsRDD.scala#L58)。普通 reducer 使用固定 Spark 的 MapOutputTracker.getPreferredLocationsForShuffle 与 MapOutputTrackerSuite 字节占比断言，Lemo 保留进程标识。源码夹具覆盖 20% 边界、同 Worker 多个 mapper、合并区间和大域跳过。选中 mapper 换到同端点的新 Worker incarnation 时，新读取快照只从新 Attempt 提取偏好，已绑定的旧快照仍保留原偏好。未编译或运行。

派发日志的 `dispatch` 位于资源预留之后、排入发送准备之前；Attempt 的 `running` 位于控制线程消费 Submit 成功回执之后，不是 Worker 实际开始计算的时间。两者之间包含控制线程再次推进、发送池排队、目标能力核验、快照绑定、协议编码、RPC/Worker 接纳和回执消费。生产发送池默认 8 线程，但异步 RPC 启动后即释放线程，不能将其解释为最多 8 个在途 Submit。`master_dispatch_timing` 使用真实调度宿主、快照和元数据编码，加单个计时回复线程代替网络/Worker，分别隔离立即回复、发送前核验延迟、异步回复延迟与控制线程被查询锁阻塞；测试记录逐 Task 阶段耗时，不将注入延迟认定为生产根因。另直接调用真实 channel 缓存比较 100/1000 个端点的循环工作集，不建立连接；未持有对端引用时，128 项临时缓存可导致循环淘汰；有效成员的持有机制及资源边界归传输合同，构造成本与真实连接成本仍分开验证。结果游标的目标能力核验仅在 RemotePartitions 路径启用，其 256 项缓存不能解释普通 `cluster-submit` 的 LocalFile 测量。

真实连接复用的规模对照由 `transport_channel_reuse_scale` 独立观察：单个 mock 服务通过不同回环端点处理固定串行请求，在相同 128 项临时预算下对照不持有/持有对端引用，比较 channel 重建、服务端 TCP peer 变化和 RPC 延迟；测试方法与资源边界见[统一入口](../testing/runner.md#选择范围与模式)。它不执行真实 Worker Task，不直接还原千 Worker 的 CPU 配额、心跳、并发连接及失败重试成本；缓存引用淘汰也不等于在途连接立即断开。

Spark v4.0.1 [resourceOffers/resourceOfferSingleTaskSet](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala#L536) 在同一本地性级别内只在本轮启动了任务后重复资源分配；[TaskSetManager.resourceOffer/prepareLaunchingTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala#L417) 为实际取出的任务建立Attempt记录，不把未选择任务作为整批Task状态收尾。已核对 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala#L193) 的零/不足CPU资源和 [TaskSetManagerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala#L366) 的本地性拒绝后再次分配断言。lemo 的有界准备、发送额度及状态回执队列需保留；借鉴的是有进展才继续和对实际触达任务记账，不将Spark资源循环直接替换通用回执/退休推进。<a id="dispatch-batch-finalization"></a>接纳路径按实际访问的前缀收尾和计费（包含拒绝项），未访问项的预算在作用域退出时归还，覆盖异常出口；查询级异常仍沿既有失败传播路径结束，不吞异常、不把未访问尾部当作已推进任务。正常接纳耗尽预算后的自唤醒以本轮新建Attempt为进展依据；若预算在普通状态推进中已耗尽，保留原唤醒。普通状态推进和退休仍对全部已取走事件收尾，额度释放、期限和周期唤醒保持原机制。上游测试只读未运行；本地白盒验证不代表远端吞吐收益。

#### 分配路径问题与验证边界

<a id="e2e-submit-confirmation-20261214"></a>
**MASTER-E2E-SUBMIT-01 (Task; partial repair, initial Submit timeout cause remains L2).**
2026-12-14 的 `pg_native_query_aggregates/closed_grouping_broadcast_and_nested_loop_safety`
在原 30 秒 CLI 限额超时。报告 `runs/test-runner/20261214T113437Z-18c831b4`；
同次查询 `q-2fb7f960fc1f55483983f79c33132c62-2` 的 Worker 已发布 Stage 2/Task 0/Attempt 0 候选，
master 随后记录 `submit unreachable/timeout`，最终由测试结束取消。此为提交确认/推进链的
运行证据，不证明 Worker 计算慢，也尚未证明与下方千 Worker 问题同根因。
原始提交记录保留于 `runs/pg-resident-5uor0ou_/shared-cases/closed_grouping_broadcast_and_nested_loop_safety/policy-master-0/logs/query-history.log`。
后续 `runs/test-runner/20261214T135519Z-bb59523c` 中原生聚合及分组集两组通过，未增加原超时；
尚未定位该偶发提交超时的原因，正常重跑不能作为机制已根治的证据，本项继续保留 L2。
发布整合候选 `a46184c3c`（合入 main `726f00aa1`）在
`runs/test-runner/20261214T143619Z-9e44b543` 的
`pg_native_query_aggregates/closed_grouping_source_safety` 再次复现相同提交确认症状：
请求 `q-62fdb3b6f45f696cd7cf90e4983d4341-1` 的 Stage 1/Task 0/Attempt 0 已发布候选，
约 105 ms 后 master 记录 `submit unreachable/timeout`，最终触发原 30 秒 CLI 限额。
现场保留于 `runs/pg-resident-qxs2wukx/shared-cases/closed_grouping_source_safety/`。
该次其余 43 组 E2E 通过；本次发布继续保留此未解决项，不将先前正常运行写成根治证据。

Repair scope and acceptance: close the post-timeout termination-tracking/capacity gap. Previously lose() removed the Attempt route while Registry retained its unknown reservation, so a single-slot deployment could not reconcile a late terminal notice or admit its retry. Preserve the original route through termination confirmation; verify terminal-before-retry, no original output selection, registration fencing and Stage cancellation. The initial Submit queue/processing/transport delay remains unproven and is not closed by this repair.

The expected assertions come from the existing reservation/terminal contract. The single-slot fixture combines production Scheduler and Registry with controlled Worker replies; it covers legacy Status, pushed completion, a lost cancellation reply, stale registration, Stage retirement, delayed cancellation-closure drainage and no early capacity release. The prior multi-Worker fixture still covers unconfirmed termination retaining reservations.

Upstream source inspected: Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`, [CoarseGrainedSchedulerBackend.scala::StatusUpdate/KillTask](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala#L155-L183), [TaskSetManager.scala::handleFailedTask](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala#L884-L899), and TaskSetManagerSuite's speculative-copy cancellation/late KILLED test (lines 1260-1288). Adopt terminal-driven capacity return, cancellation/termination separation and duplicate-terminal guards; retain Lemo's registered identity, Registry authority and asynchronous receipts. No upstream suite was run, and Spark KillTask is not treated as Lemo's Submit acknowledgement protocol.

Verification of this repair: `runs/test-runner/20261214T151723Z-951da302/report.html` passed all seven selected IT entries (Submit unknown, scheduling, callbacks, Status, recovery, Busy and Registry). The wrapper reports each control group as one case, rather than individual internal scenarios. `runs/test-runner/20261214T151833Z-79295b6d/report.html` passed the original `closed_grouping_source_safety` E2E with its original timeout. These controlled-failure and normal E2E results cover termination reconciliation; they do not establish the initial RPC timeout cause.

The other historical timeout case, `closed_grouping_broadcast_and_nested_loop_safety`, also passed without changing timeouts in `runs/test-runner/20261214T151928Z-1de9a9f6/report.html`. After strengthening closure drainage, `runs/test-runner/20261214T152101Z-722c3343/report.html` passed all seven selected IT entries plus documentation and module-boundary checks. The E2E runs preceded the final ready-future drainage guard; that guard and its delayed-closure scenario are covered by this final IT run.

Next investigation for the remaining initial Submit timeout must correlate admission, transport deadline and acknowledgement for the same Attempt; a longer timeout or a normal retry does not close that remaining cause.


以下区分静态代码风险、未实现策略与已观察的运行失败，不据此改变资源或恢复权威。 放置起点及等待诊断沿 `3416356d` 静态边界解释；目标绑定、查询锁争用与候选处理的局部取证见对应行。主 owner 为本节，尚无物理容量、公平性或操作演练结论。

| 问题与限制 | 代码依据及可能影响 | 所需验证 |
|---|---|---|
| <a id="dispatch-scale-rpc-timeouts"></a>真实派发吞吐与千Worker提交超时（运行失败已复现，根因待核实；L2专项分析） | 主owner为master调度，涉及transport/Worker交接；状态为待专项定位，接收人待分配、未派单。提交 `11771a1b` 在共享单宿主、Master 2 CPU/4GiB、Worker组合计16 CPU/64GiB、每Worker单槽/单线程条件下，100/1000 Worker各跑1024个短/长Task一轮：100 Worker均成功；1000 Worker短任务成功但派发记录约163次/秒、Master观察接纳p50为1130ms，长任务25.63秒后因Task 196耗尽重试失败，事件中400条lost均为submit unreachable/timeout。派发记录含重选/重试；mock约4000–5000 Task/秒不包含真实RPC/执行/槽位释放，不能当作端到端上限。11项功能检查通过和100 Worker通过是反证边界；旧基线也曾出现千Worker长任务失败，尚不能认定为本次引入或唯一归因于缓存、心跳、CPU配额 | [原始轮次](../../runs/dispatch-scale-brief-20261106/result.json)、[被测身份及清理](../../runs/dispatch-scale-brief-20261106/controller.json)；适用合同为资源预留、Submit未知结果及Attempt身份/重试边界。下一步只读对齐 `TaskSetManager::advance` 的预留/发送/回执消费、transport准入/排队/deadline与Worker接纳时间，区分Master等待、真实RPC及共享CPU竞争，再以轻量受控夹具验证根因。只有取得可区分的时间线、最小修复和正常/超时/取消断言后转L1；物理多机容量及稳定性能收益仍未验证，不以增加超时或直接重复重测关闭本项 |
| <a id="placement-bias"></a>槽位均衡不等于计算成本均衡 | 放置按occupied/slots排序，同负载轮转，发送压力仅有50ms均衡等待；未知Task成本、持续发送阻塞和不同Task耗时仍可能产生拖尾 | 用实际输入、CPU与Task完成时间判断；槽位比例不能当作实时CPU/内存测量或跨Stage均衡证明 |
| <a id="target-binding-reservation"></a>目标绑定持有槽位（注册能力重复探测已移除，其他交接仍待取证） | `TaskSetManager::produce` 在预留前准备；`advance` 取得 Registry 预留和发送额度后，在发送池执行 `validate_worker` 与目标快照绑定。远端结果能力现在直接使用 Registry 已核验的同 incarnation/registration 快照，不再维护 Coordinator 私有能力缓存或同步重查 Inventory。`result_lease_protocol` 为 0 或不等于 2 时仍在 Submit 前明确拒绝远端结果；本地结果不要求该能力。读取 lifecycle 的 `before_dispatch`、表写交接和目标绑定仍可能持有槽位与发送额度，不能把这一子项外推为整个派发段无等待；未知提交的预留仍按原确认/CloseQuery 边界处理 | `master_registry` 增补发现、版本快照/回退发现、新 incarnation 能力归零及拒绝同 incarnation 能力变化的断言；`master_control` 的 Coordinator 夹具改为消费已注册能力，并断言不调用 Inventory、未知能力不发送、并发 Submit/取消排空及最终占用归零；`query_consumption` 保留能力拒绝与本地交付兼容，增补不重新探测的断言。这些断言尚无对应的编译或运行证据；原有目标检查屏障仅证明受控持有/释放边界，实际派发成本及剩余交接影响仍按 L2 保留 |
| <a id="offer-candidate-rebuild"></a>多查询候选处理成本（部分减少，保留剩余测量） | [TaskSchedulerQuery::resource_offers](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp) 的共享 offers 和完整 endpoint/incarnation/registration 身份索引按资源域每宿主轮次构造一次；查询顺序变化只做查找，不再重复建立同一索引。每查询仍构造本地候选及 shared-index 数组，并按原语义取本地/共享占用最大值、回写本轮占用增量。查询内对齐数组用普通size_t索引与最大值未匹配标记，索引0仍有效；标记不可能是合法容器下标。索引随轮次销毁，不跨轮缓存成员或成为资源权威；没有 resource_domain 的私有 offers 仍各自构造。放置选择复用增量负载索引、兼容/就绪过滤、同负载轮转和 Registry 原子预留；FIFO 锁边界不变 | `master_offer_alignment` 在真实调度宿主、合成1024/8192个成员描述和1/8/32个查询上观察共享快照构造至所有查询候选对齐后的跨度；每组合一次预热、五个原始样本。反向节点顺序、旧 registration、跨轮注册变化、可用性及占用核对均通过；place_offers 返回未选择，不执行预留/RPC/SQL。此补证不证明物理节点容量或实际 FIFO 锁竞争；本地候选构造和真实工作负载影响仍保留在父问题，既有 scheduler_scale_test 的10000是Task数而非节点数 |
| <a id="query-scheduling-fairness"></a>查询调度状态归属（统一接线，待运行验收） | `TaskSchedulerImpl` 拥有一把共享调度状态锁，Query 上下文不再各自拥有调度锁。TaskSet 接纳、Attempt/轮次、事件邮箱及完整的推进/资源分配轮次在同一锁下串行，按原 Query priority/Stage ID 提供资源；不再因逐查询 try-lock 失败跳过就绪查询。DAGScheduler 的 Stage 准备、AQE 和输出事件处理使用显式、可嵌套的 `DagAccess` 交接，在调度锁外运行；交接期间仅该 Query 暂不可推进/派发，退出时重新唤醒。准备、发送、结果读取/确认及 detach 排空仍在锁外等待；Registry 继续拥有预留/占用权威 | 源码对照固定 Spark 4.0.1 的统一 TaskScheduler 锁和 FIFO TaskSet 排序，见下文。`master_control` 的 `query_dag_progress` 已改为跨 Query 状态访问串行、DAG 准备不阻塞同伴且交接后恢复；`taskset_offers` 保留 Query/Stage 优先级及容量断言。这些断言尚无对应的编译或运行证据，原锁竞争风险尚无本制品运行验收。显式准备等待、资源/能力不匹配及结果交接仍可让后续 Query 先跑，不承诺严格完成顺序、等待上界或无饥饿；未加入 FAIR、老化或抢占，长短 Query 持续竞争和共享锁持有成本仍待测量 |


目标绑定取证的预期依据是现有[派发与预留合同](#task-placement)：目标检查与发送属于已接纳Attempt的异步交接，取消先围栏并排空；调度器能够证明未发送时可沿既有出口释放；不能证明时仍保持占用，明确CloseQuery确认后归还Registry预留。新屏障只暂停 `validate_worker`，不把预留前的慢准备或Worker执行当作目标检查；peer就绪和发送计数用于区分准备停顿与容量阻塞；取消/拒绝退出后、CloseQuery确认前的预留数作为观察值打印，不把保守保留冻结为必须行为。该验证补强不修改生产状态机或以“应当无预留”重写合同。

注册能力交接对照 Spark **4.0.1**、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CoarseGrainedExecutorBackend.onStart`、`CoarseGrainedSchedulerBackend` 的 `RegisterExecutor/buildWorkerOffer/makeOffers/launchTasks`、`ExecutorData/WorkerOffer`，以及 `CoarseGrainedSchedulerBackendSuite` 的 “extra resources from executor”、ResourceProfile/已占用资源场景。Spark 在注册时登记资源和 profile，从既有 ExecutorData 构造 offers 并发送 LaunchTask；该派发链路不再次读取 Executor Inventory。Lemo 采用注册快照交接机制，保留原 Registry 反向核验、续租与 incarnation/registration 围栏；结果租约协议号为本项目能力字段，不是 Spark 同名字段。原能力在 incarnation 内不可变化，未知值不推定支持；新 incarnation/注册快照替换后端视图，旧成员不可继续派发。字段只在既有进程内调度描述中补齐，Worker Inventory 线协议、结果保留协议和资源预留/释放裁决不变；上游测试只读未运行。

本项继续按 L2 保留剩余目标交接的影响取证：读取 lifecycle、表写登记、快照绑定的耗时、槽位持有与 peer 等待仍需关联证据。不能将已移除重复 Inventory 等同于真实吞吐提升；也不能提前归还未知执行的资源，或把本地发送额度归还当作远端退出。没有新增预检阶段、能力缓存服务或调度策略。

固定Spark v4.0.1 `TaskSchedulerImpl.resourceOffers/resourceOfferSingleTaskSet` 及 `TaskSchedulerImplSuite` 的bulk offers反序与CPU不足断言，提供资源视图、资格和剩余容量的约束；所读函数中的Task构造与CPU扣减是本地调度步骤，不能替代lemo额外的目标inventory检查。这里仅补齐lemo现有异步绑定、取消排空和Registry预留的受控交接证据，未迁移上游调度策略，未运行上游套件。

本地构建补证中，`sizeof(optional<size_t>)=16`、`sizeof(size_t)=8`；8192个节点时，此对齐数组的元素表示从128KiB降为64KiB。此数只包含单个数组的元素，不包含候选、原占用副本、身份map、分配器及vector对象，也不是RSS或32个查询同时持有的峰值。`master_offer_alignment` 在计时区外打印两种类型宽度；原1/8/32查询与1024/8192节点的身份/占用断言及无阈值时间样本保留，不把元素缩小或单轮耗时差异作为SQL吞吐提升证据。固定Spark v4.0.1的resourceOffers和bulk offers反序测试仍只支持轮次资源视图及身份/容量不随候选顺序混淆的约束；本次索引标记是C++私有临时表示适配，未迁移上游策略或运行其套件。

共享身份索引在插入前按候选数预留哈希表容量，避免构造期间随逐项插入反复扩容；不缓存跨轮状态，完整身份键、首次插入语义和查询对齐规则不变。该C++容器适配只针对每资源域、每轮的派生索引构造，不能消除逐查询本地候选、身份字符串及对齐数组成本，也不代表SQL吞吐收益。`master_offer_alignment` 保留1024/8192个成员、1/8/32个查询、反向顺序、旧registration及跨轮变化的现有断言和无阈值计时；未增加生产热路径观测计数。

共享身份索引采用同一轮资源快照的生命周期；该派生索引只用于将查询本地节点顺序对齐到共享候选，成员有效性和容量仍由原所有者判断。每资源域的索引持有到本轮结束，多资源域时会同时保留这些派生索引；未测量其RSS或容量，不宣称内存收益。固定 Spark **v4.0.1** 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskSchedulerImpl.resourceOffers/resourceOfferSingleTaskSet` 在 TaskSet 循环外创建 availableCpus/availableResources，并在后续选择中扣减；`TaskSchedulerImplSuite` 的 bulk offers 顺序反转断言证明候选顺序不能替代节点身份。这里采用轮次共享派生资源视图并保留逐查询资格判断，增加的是 lemo 完整注册身份对齐索引，不迁移 Spark 随机 offers、本地性或 Executor 权威；上游套件未运行。


有序候选检查的固定上游核对为 Spark **v4.0.1** 的 `TaskSchedulerImpl.scala::resourceOffers/shuffleOffers` 和 `TaskSchedulerImplSuite.scala` 的 “Locality should be used for bulk offers even with delay scheduling off”：批次候选顺序与Task资格、可用容量分别处理，测试固定/反转offer顺序检验选择。Spark实际随机打乱offers，并不提供本项目的occupied/slots排序或有序快路径；本次保留lemo现有确定性负载比例与轮转合同，只在同一个纯比较器已证明有序时省去重复稳定排序，不移植Spark随机策略、本地性或资源画像。上游测试未运行，微测量只说明所测局部调用成本，不证明SQL或集群吞吐收益。

调度状态归属的上游依据为 Spark 4.0.1、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核对 [TaskSchedulerImpl](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala) 的 `submitTasks/resourceOffers/handleSuccessfulTask/handleFailedTask` 锁归属、[Pool](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/Pool.scala) 的排序队列、[SchedulingAlgorithm](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/SchedulingAlgorithm.scala) 的 FIFO 比较，以及 [PoolSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/PoolSuite.scala) FIFO/FAIR 测试和 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) SPARK-18886 本地性等待场景。采用统一调度状态锁与按有序 TaskSet 尝试资源的约束；不把 FIFO 解释为所有 Task 严格按提交先后启动。Lemo 保留单控制线程、有界异步工作池、Query 优先级票据、Registry 原子资源账本和 SQL 内多 Job 的 Attempt/轮次；DAG 的显式交接深度是锁外准备的就绪门禁，不持有另一份 Task/资源状态。没有迁入 JVM、FAIR 调度池、动态资源分配或抢占，也未改变失败/Worker 丢失/取消的原有身份及恢复裁决。上游测试只读未运行；性能及运行正确性不由静态接线证明。

<a id="scheduling-wait-diagnostics"></a>
**调度等待原因的进一步定位（证据缺口；部分补齐）**。主 owner 为本节。FIFO 标签仍只表达最近上报的 pending 数；`TaskSchedulerImpl::diagnostics` 已通过现有 QueryService 诊断请求补充只读准备/就绪队列和全局/查询派发额度快照。具体字段、繁忙及截断含义由[操作指南](../guides/deployment/cluster.md#按需派发快照)维护，不另设资源权威或调整调度策略。队列和额度读取只在请求时发生，使用非等待锁并限制采样条目，不增加周期采集或逐Task扫描。真实放置沿既有候选遍历记录资格、发送就绪、预留拒绝与均衡等待，每TaskSet至多保留一份带时间的失败观测；offer轮次保留候选/可用/余槽数。诊断不重新执行这些谓词或调用Registry预留，不成为另一份调度权威。锁内有界读取、少量观测更新及请求整理仍有成本，不声称绝对零性能影响。

放置门槛另核对固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskSchedulerImpl.resourceOfferSingleTaskSet`（resource profile、可用资源与实际 `resourceOffer` 分步判断），以及 `TaskSchedulerImplSuite` 的 bulk offers顺序、SPARK-32653和SPARK-16106场景。采用资格、容量和实际放置结果分开表达的约束；发送额度、预留拒绝、失败摘要和采样年龄是Lemo现有分层的诊断适配，没有迁移Spark的动态资源分配、排除超时或调度策略。

该只读方式对照固定 Spark 4.0.1 的 [TaskSchedulerImpl](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala) 锁归属及 `getExecutorsAliveOnHost/isExecutorBusy`、[TaskSchedulerImplSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) 的 SPARK-32653、SPARK-16106 与 executor 丢失状态断言：状态仍由原调度器维护，观察不成为调度依据。lemo 的准备/发送阶段、诊断 try-lock 和有界采样是本项目适配，不迁入 JVM、Spark UI/status store 或其采集机制；上游测试未执行。

已闭合的是基础只读状态观察子项。`master_dispatch_pipeline` 在原慢准备屏障和32个在途发送的场景中核对相应快照、状态快照锁忙返回与截断；原有不提前预留、其他查询推进和取消排空断言保留，`plan_service` 检查真实诊断RPC保留旧段并提供新段。等待门槛子项按采样任务实际计费字节补充全局/查询准备、发送额度条件，并用独立年龄的真实放置/offer观测区分资格拒绝、发送门槛、预留拒绝和余槽情况；快照忙或计费字节未知时明确缺证据。新增`master_dispatch_pipeline`受控场景、额度边界及放置参考算法断言尚未编译运行，不能写作运行验收。剩余范围：未测量真实集群误诊频率、诊断请求压力或墙钟影响，仍未提供逐Worker占用和唯一阻塞原因；工作池、Busy冷却、执行拖尾及真实持续等待仍需关联取证。单次或非原子快照不能区分所有额度、能力、成员变化和执行拖尾。父问题继续保留；最小下一步是在实际持续等待场景关联多次诊断与Attempt事件，再判断是否需要独立的归因或容量测量，不据计数直接更改策略。

<a id="planning-cancellation-cooperation"></a>
**在途规划操作的中断与等待（部分实现，剩余影响待测量）**。主 owner 为本节。`ClusterPlanResolver` 与 `ClusterWriteResolver` 接收 `PlanningCheck`，该类型沿用现有 `CancellationContext`，同时携带同步检查和阻塞等待通知。QueryService 仍在原锁和 publication 围栏下裁决取消；接纳后触发本查询的规划取消源，通知只用于唤醒或取消等待，不成为第二份取消裁决。回调仅在调用期间使用上下文，不得在返回后保存；订阅回调只可唤醒独立等待或取消 RPC，不进入角色锁、执行 I/O 或等待线程退出。调用者退出仍由原线程确认，不能因通知已发出提前 release。

生产入口通过 `resolve_native_sources` 在每个固定来源获取前后检查取消，进入原生编译前再次检查；写入准备在目标目录读取、目标格式规划及输入编译之间也检查。受管读取获取将同一上下文传给 `MetadataReadScope::acquire`、`MetadataClient::begin_read_transaction` 及其必要的表身份查询；Master manifest 扫描的容量回退沿原 transaction ID 重放获取，也携带该上下文。已进入的 gRPC 等待通过既有 `ClientContext::TryCancel` 退出，原 300000ms 期限保持。该行为适用于 SELECT 和写入输入准备，不新增线协议、RPC 方法或 TM 终态。

源表 Describe 的当前版本和固定历史版本查询，以及写入目标准备的 `DescribeCatalog`、`DescribeTableVersion`，也沿同一规划上下文取消客户端等待，保留原 300000ms 期限与固定身份/版本校验。这些调用仅描述目标或来源，不建立持久写入；不将已取消上下文传入写入 begin、seal、commit、abort 或恢复收尾。写入回执查询及其他维护/描述入口不据此声明可取消，原生编译和 manifest 扫描仍受下述剩余边界约束。

`query_preparation` 的回环 gRPC 场景经过生产 `FixedSourceResolver`，分别覆盖当前/历史源表 Describe；`query_write_preparation` 经过生产 `QueryWritePreparer` 和目标描述适配，分别阻塞目录或历史版本读取。断言覆盖提前取消不发 RPC、在途取消先于非协作服务端退出、独立描述不受影响、固定身份保留，以及写入取消后没有后续描述或输入编译；正常写入准备对照推进到输入编译入口后以测试哨兵结束，不代表完整写入执行或提交验证。运行结论以实际 runner 报告为准。

受管 Master 固定快照的 `plan_pinned` 扫描沿同一上下文在元信息读取前后、manifest/条目遍历和返回前检查取消；查询私有 Executor 订阅永久 `request_stop`，避免下一条语句重置普通中断标记后继续工作。生产来源适配同时订阅本次扫描私有 HDFS FileIO 的既有停止接口，覆盖元信息 stat/正文和 manifest 读取；订阅先于对象销毁排空，取消回调只通知停止，不执行读取、角色状态更新或 join。固定版本、路径校验、容量回退的原 transaction ID 和读取保护收尾保持原合同。LocalFileIO 只保证同步读取前后的检查，不承诺中断已进入的本地系统调用；未传上下文的扫描入口、其他表格式及原生编译不据此声明支持在途取消。

扫描依据另核对仓库固定 SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 的 DuckDB 2.0.0 源码归档：`ClientContext::Interrupt/ClearInterrupt/SuppressInterrupts`、`test/api/test_api.cpp` 的中断状态断言及 `test/api/capi/v1/test_capi_streaming.cpp` 的 pending 中断测试。固定归档是实际依赖依据，不将可变化的 tag 页面替代归档内容。Iceberg 1.10.0 的 [ParallelIterable.close](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/util/ParallelIterable.java) 和 [TestParallelIterable](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/test/java/org/apache/iceberg/util/TestParallelIterable.java) 提供先关闭以阻止后续提交、再取消/清理的对照。Lemo 保留同步扫描，沿原 Executor/HDFS 停止及读取作用域完成退出，不引入其并行任务队列或 JVM 线程中断；上游测试未运行。

`manifest_cancellation` 通过生产 FixedSourceResolver、真实 MetadataReadManager 日志及回环 gRPC，在受控 WebHDFS 的元信息 stat/正文、manifest-list、首个 manifest 处阻塞，核对客户端在服务端屏障仍关闭时退出等待、不再访问后续 manifest、独立扫描正常，以及调用者实际退出和原身份收尾前日志/模拟 TM 持有仍保留。LocalFileIO 另覆盖提前取消、元信息读取后取消、Executor 配置中取消和后续 manifest 围栏。正常对照核对一个合成数据文件的固定 URI、Schema、snapshot 和大小，未读取业务 Parquet 文件；不代表完整数据规划语义、真实 HDFS 集群或 native HDFS 后端验收，运行结论以实际 runner 报告为准。

客户端等待退出不证明服务端未建立读取事务或已经退出。读取获取前仍先持久记录原 transaction ID，异常沿原作用域记录结束意图；TM 的取消获取围栏、远端参与者关闭确认和重启恢复继续遵守[可恢复读取作用域](managed-tables.md#自动释放的目标与尚未闭合处)。收尾使用独立于已取消规划上下文的原身份调用，不因用户取消而再次被中断或直接解除 pin。

固定上游依据为 Spark 4.0.1、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler.handleJobCancellation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[TaskContextImpl.markInterrupted/killTaskIfInterrupted](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/TaskContextImpl.scala)、[InterruptibleIterator.hasNext](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/InterruptibleIterator.scala)，以及 [Executor.killTask](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/executor/Executor.scala)、[SparkContext.setJobGroup](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/SparkContext.scala) 和 [JobCancellationSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/JobCancellationSuite.scala) 的 job group 屏障、可中断任务及 TaskReaper 场景。采用原上下文记录取消、消费边界检查和阻塞操作配合退出的约束；Spark 的线程中断默认关闭，不能将其解释为任意调用立即停止。Lemo 使用 C++ 原查询裁决、可订阅上下文和 gRPC 定向取消，不移植 JVM 线程中断、TaskReaper 杀进程或 Spark 的 Task 生命周期；持久读取获取的未知结果及收尾是本项目适配。上游测试未运行。

`plan_service` 覆盖来源获取步骤间的取消，以及真实 QueryService→读取作用域→MetadataClient→回环 gRPC 的等待。SELECT/写入准备分别对照正常回复、显式取消和服务停服；测试 peer 在建立读取前后阻塞回复，检查调用者先退出、无后续编译/发布、原身份日志保留和读取管理器重启后的原身份收尾。必要表身份查询也覆盖取消。peer 模拟 TM 的持久围栏，真实 TM 的迟到 Begin、终态重放和保护隔离由 `metadata_runtime` 既有断言负责；这些回环交接场景不替代真实 TM 与生产编译器的完整组合，运行结论以实际 runner 报告为准。

QueryService 的 caller 名额覆盖规划、等待执行及结果/表交接线程，不等同于 Worker 槽位。派发循环在 caller 发布实际完成后回收并 join，再接纳排队查询；取消已接纳、RPC 客户端退出和整个 resolver 退出是三个边界。`plan_service` 的受控 64-caller 场景分别核对非协作 resolver 接纳取消后仍占名额，以及 SELECT/写入准备在真实元信息获取 RPC 的客户端等待被取消后，resolver 收尾仍持有名额、实际退出才让独立排队查询继续。测试 peer 保持服务端操作未退出，未知获取的持久身份继续保留；63 个同伴仅为受控等待，不是 64 条实际业务 SQL 或存储并发容量测量。断言依据为现有实际退出后释放合同，以及固定 Spark `JobCancellationSuite` 在取消后继续运行独立 Job、`TaskContextImpl` 区分中断标记与检查/退出的约束；没有迁移 Spark 线程中断或提前归还资源。

固定 DuckDB 2.0.0 的 [ClientContext::Interrupt/InterruptCheck](https://github.com/duckdb/duckdb/blob/v2.0.0/src/main/client_context.cpp#L1014) 通过引擎中断标记与消费检查协作；[Optimizer::RunOptimizer](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/optimizer.cpp#L130) 在规则入口检查中断，不承诺任意单条规则或阻塞 I/O 即时退出。默认 Spark 读取/写入输入规划在 `NativeReadPlanningApplication::compile` 内建立 `NativePlanningCancellationScope`，将原规划取消上下文关联到该次实际创建的 DuckDB Connection。订阅只调用连接的原生 Interrupt，不进入规划 owner、Query 锁或执行 I/O；连接 attachment 在取得原生连接前继续检查同一取消上下文，避免引擎清除中断标记后后续 attachment 入口继续绑定。订阅仅存活于同步编译作用域，退出时排空订阅；逃逸计划只保留弱检查引用，不延长 Query/服务取消回调的寿命，也不接受退出后的迟到中断。正常连接与独立查询保持隔离，caller 仍在实际 resolver 退出后归还，未改提交、恢复或来源释放权威。

该适配采用固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Connect ExecuteThreadRunner](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/connect/server/src/main/scala/org/apache/spark/sql/connect/execution/ExecuteThreadRunner.scala) 未启动即取消、运行中请求中断及完成竞争围栏；读取 ReattachableExecuteSuite 的 SPARK-46186 启动即取消和 SparkConnectServiceSuite 的 canceled request events 断言，未运行上游测试。Classic SparkSession.interrupt* 走 Job tag 取消，不能据此声称其可中断任意尚未提交 Job 的规划。Lemo 保留现有 Query 状态机与实际退出后归还 caller，原生局部绑定使用 DuckDB 2.0.0 Connection/ClientContext 中断机制，不移植 JVM 线程中断或 Connect 服务。`native_semantic` 增加真实连接/原生事务检查点、提前取消、原生中断清除后的 attachment 拒绝、独立绑定、订阅退出和连接回收断言；`native_read_planning` 保留生产 compile 的跨查询隔离并改用可订阅上下文，增加提前取消不进入配置的断言。`native_semantic` 的上述连接层断言已通过本地聚焦运行。`native_read_planning` 在修正结果对象释放的编译夹具后运行到 `contracts`，其检查回调通过 `CurrentAccess` 直接借用规划对象，但新增取消 scope 在进入 owner 前也会同步检查，触发 live owner callback scope 保护，后续组合未验收。该用例还依赖固定五次检查的断言，本次未运行到该处；最小下一步是核对检查回调的作用域与断言依据、修正验证夹具后复验，不放宽生产借用规则。此阻塞不据以判定任意 Binder/优化器内部取消正确或错误。

剩余范围：未接入上下文的 manifest 扫描入口、子查询结果文件读取、写入目标分区值的原生绑定，以及未接入规划上下文的其他元信息 RPC 尚未因此获得在途取消。DuckDB 的入口重置/提交后抑制中断、单条无检查点规则或外部 I/O 都可能推迟退出；一次 Interrupt 不构成持续强制中断，attachment 检查也不覆盖已借出的原生指针内部的每一步；本地同步文件系统调用仍无强制中断保证。检查与下一次调用之间的竞争不提供原子“取消即停止”保证。父问题继续按 L2 保留剩余取证；真实编译、引擎重置竞争、存储压力下的退出延迟、吞吐及容量仍待运行验证。

<a id="fetch-failure-coalescing"></a>
### FetchFailed 事实汇聚与恢复窗口

一个 TaskSet 轮次仍只交付一次成功/失败终态。首个 FetchFailed 将该 TaskSet 退役。DAG 收集部分成功输出并排除缓存分区不可用的情况后，按失败轮次计入 Stage 连续失败预算。其余在途 Attempt 的完整 Status 若也报告 FetchFailed，由原 TaskSetManager 生成内部 `FetchFailureNotice`，不再生成终态、不选择输出，也不额外扣 Task/Stage 预算。每个原 Attempt 最多提供一条事实，随已有有界推进和查询事件交接流转，manager 删除前交出剩余通知；没有增加 RPC/wire 格式或独立状态权威。

退役路径保留既有在途 Status 的失败信息，并检查原注册关系。主动终态通知只有状态标签：遇到 fetch_failed 时用原 Status RPC 取得输入身份，再沿同一路径核对。取消、终态确认、未知预留及读者/回调排空仍由原 TaskSet/Registry 退出规则裁决；失效事实本身不授权归还容量。旧 TaskSet 只可在其消费 Stage 仍为原轮次时补充事实，DAG 同时核对已登记的失败 TaskSet 和轮次，再由原 OutputTracker 以固定输入/精确生产者校验有效性；新消费轮次开始、AQE Stage 退役或 DAG abort 后拒绝旧事实。

DAG 对可恢复的 FetchFailed 终态建立固定 **200 ms** 恢复窗口，汇聚受影响的消费 Stage、生产者及依赖后缀。窗口内这些 Waiting Stage 暂不准备/重提，同一窗口不因后续通知延长；其他就绪分支和其他 Query 仍可推进。窗口结束后沿原缺失集合提交，已经 Running 的生产者继续当前子集，不并发创建第二轮；其完成时仍有新缺失则再按原 DAG 状态修复。后续有效失效可形成新窗口，不承诺任意慢通知均能合并进首轮。窗口与可选准备共用现有 `wait_events` 期限交接，不新增线程、周期轮询或占住控制线程睡眠；取消/失败撤销待恢复窗口。总尝试耗尽仍在补算父 Stage 前拒绝，不因窗口延迟改变预算含义。

固定依据为 Spark **4.0.1**、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核对 `TaskSetManager.handleFailedTask` 对 zombie TaskSet 仍通知 DAGScheduler、`DAGScheduler.handleTaskCompletion` 对当前消费轮次的 FetchFailed 分区失效、`failedStages/ResubmitFailedStages` 去重，以及 `RESUBMIT_TIMEOUT=200`；读取 `DAGSchedulerSuite` 的 “trivial shuffle with multiple fetch failures”、late/extremely late fetch failures 不产生并发生产者轮次的测试。采用分开处理终态与失效事实、精确失效及延迟合并恢复机制；Lemo 保留 gRPC Status/主动标签适配、Query 事件交接、注册围栏和原输出权威，不迁入 JVM 事件线程池、推测执行、Barrier 或外部 Shuffle Service 机制。上游测试只读未运行。

`master_control` recovery 组增加 `fetch_failure_recovery_contracts`：真实 TaskScheduler/DAG/Registry 与模拟 Worker 在同一消费轮次丢失两个不同 map，覆盖普通 Status 与主动标签、唯一终态/预算、两份缺失合并补算、200ms 下限、未知 TaskSet/旧轮次/abort 后事实拒绝、窗口内取消与确认关闭后的额度归零；保留既有 branched DAG 的独立分支与恢复断言。该场景的运行正确性、多机恢复和吞吐仍缺少实测证据。

<a id="stage-retry-budgets"></a>
### Task 与 Stage 的独立重试预算

`NetworkOptions::max_attempts` 只约束现有 Task 的实际尝试/累计失败及 TaskSet 执行期限，不再作为 Stage FetchFailed 上限。DAG Stage 使用独立的 `max_consecutive_stage_attempts` 和 `max_stage_attempts`：前者按不同失败轮次去重计数，成功提交完整 Stage 后清零；后者计算该 DAG Stage 记录已开始的全部轮次，成功不清零，在下一轮准备/派发前拒绝超过上限的提交。有效总上限取两项配置的较大值。两个 Stage 配置均须为 1..Int.MaxValue，Coordinator 和 TaskScheduler 接纳时拒绝非法值。

Stage 总次数与 SQL 内单调 Stage round/Task Attempt ID 分离。新 Job 创建新的 DAG Stage 记录和预算，即使保留了相同 Shuffle 输出及更大的轮次身份；同一 DAG 内结果成功后又丢失的修复继续消耗原 Stage 总预算。空缺失集合走原 Stage 完成流程并计入该次 Stage 尝试；已有成功输出、迟到事件和失败轮次去重仍由原身份合同裁决。未启动 AQE 后缀采用新记录，已执行记录不因修订而重置预算。

固定上游为 Spark **4.0.1**、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核对 `TaskSchedulerImpl/TaskSetManager` 的 Task 预算、`DAGScheduler.submitStage` 总尝试检查与 FetchFailed 的 `failedAttemptIds`、`Stage.getNextAttemptId/makeNewStageAttempt/clearFailures`、`internal/config/package.scala` 三项配置，以及 `DAGSchedulerSuite` 的 “Multiple consecutive stage fetch failures should lead to job being aborted” 和 SPARK-42577 总尝试上限测试。采用 Task/Stage 分层、成功清连续失败但不清总次数、总上限取 max 的机制。Lemo 保留既有 Task/Stage 连续默认值 3（Spark 默认 4），新 Stage 总上限采用 Spark 默认 Int.MaxValue；TaskError 的既有永久错误分类、基础设施重试/实际尝试保护、Stage 身份及恢复裁决不改变。不迁入 Spark 的退役 Executor 忽略失败策略或新增重试类型，也不新增线协议/CLI 参数。

`master_control` 的 `stage_retry_budgets` 增补 Task=1/Stage=3 的独立恢复、Stage 连续预算=1 的拒绝、成功后连续预算重置、总次数在成功间累积、取 max 和非法值拒绝；原重复 FetchFailed 场景保留。`shared_shuffle` 的 SQL Job 域夹具在每 Stage 总预算=1 下执行多 Job，检查跨 Job 轮次不会消耗新 Stage 预算，保留重复行 bag 和最终关闭断言。上述断言尚无对应的编译或运行证据。其他重试分类与完整恢复场景仍需单独验收。

## 自适应执行

<a id="adaptive-plan-evolution"></a>
<a id="45-aqe-的持续迁移与验证边界"></a>
### AQE 的有效状态与修订边界

[读取区间回放](../development/develop-execute.md#aqe-read-replay)复用未改写 Stage 的分组分析和固定计算模板。前序合并已改变下游输入时，按候选的实际 Task 域重新核对。区间不变时保留当前图。

HA 与 master 重启后的查询恢复尚未设计完成。Task/Attempt 身份、不可变请求快照、结果选择、Stage 轮次和有效 AQE 计划仅驻留 master 内存；进程退出使未完成查询失败，不能从日志或旧目录继续。运行中仍保留身份、注册代次、取消/迟到结果围栏以及资源清理。诊断日志和查询目录不能作为执行状态的恢复权威。表数据提交仍服从表格式的持久化契约。

AQE 以已验收的生产者 generation、完整选中 Attempt、Schema/分布/统计作为候选依据。候选必须保持完整输入域、Join 匹配对/聚合组、消费者映射及输出属性。AdaptivePlanState 持有已完整校验的不可变版本引用，只有候选与当前图和有效物化匹配后才能安装；不以写入磁盘修订作为前置条件。最多64次修订、单份编码32MiB和累计编码64MiB的预算保持。Coordinator 不另存历史 Manifest 证明缓存；同一 Attempt 输出不可变及失效围栏由 OutputTracker 维护，每个候选在调度状态锁内根据当前有效物化重新核验，不以历史缓存条目数或累计 Manifest 字节拒绝候选。

正常查询的 CompiledQuery 在 ExecutionPlan 值之外保留冻结的 PreparedPhysicalPlan、可编码的原生区域、物理节点到 Stage 的映射及策略。规划上下文不编码进 Worker Task、输出管理快照或诊断计划；保留连接仅用于固定绑定的原生区域复制/编码，不重新发现来源或解析 SQL。Coordinator 执行结束释放其规划引用，实际输出和失效仍只归 OutputTracker。物理 Join 和读取修订沿各自的候选证明安装。普通 Hash 的 Source 重规划另有后缀替换路径，只允许更换尚未启动的执行域，保留已创建的生产边界及其上游。支持范围和运行证据见[Source 候选图重新降低与安装](../reference/spark-aqe.md#native-source-replan-graph)。

编译到执行的计划交接保留明确的快照边界：QueryService 将 PreparedClusterWrite 的计划移交到本次编译产物，发布回调单独保留；Coordinator、DAG、输出管理和 AQE 共享同一个不可变执行定义版本，各自的 Stage 状态、选中输出和 AQE 修订权威保持独立，派发保留完整 Attempt 的不可变规范请求。QueryService将独占编译结果移动到本次Coordinator查询身份绑定的内存快照，描述和执行共享该版本；外部自有值入口仍独立复制并验收，快照入口核对查询身份，不以可由调用方设置的标记跳过检查；AQE 初始化沿用版本引用及该快照已缓存的原计划摘要；摘要首次在内存编码计算，不依赖本地计划文件；候选快照不再经文本往返。查询成功后的统计诊断读取输出管理当前有效物化统计，不再复制全部 Manifest、重验整图和重新汇总；统计仍标识最初接纳计划摘要，不能作为恢复或复用授权。

Shuffle 分区合并采用 Spark 4.0.1 `CoalesceShufflePartitions` / `ShufflePartitionsUtil` 的 parallelism-first 策略：以已验收、被读取端口的实际分区字节为依据，将并行度按独立读取组大小分配，同组多个 Shuffle 输入共同计算连续分区边界。实际目标为 `max(最小分区字节, min(建议分区字节, ceil(组字节 / 组并行度)))`；建议大小默认64MiB、最小大小默认1MiB，极小输入仍可合成单路。调度器在候选准备时提供当前存活且可调度 Worker 的槽位容量，包含占用中的槽位；它是规划建议，不是空闲额度或第二份资源账本，成员变化由原调度围栏处理。lemo 按现有 Stage 读取组及完整物化边界分配容量，不跨未完成的 Stage 推测大小；Broadcast 端口和无关输出端口不计入 Shuffle 组字节。对于未修订且有多个 Task 的读取组，快照已验证同组 Shuffle 端口和 Exchange 一致，并完整覆盖原桶域。Coordinator 从组内首个 Task 确定生产端口，每组按生产 Stage 和端口去重，逐桶累加已选字节，缺桶或溢出即报错。统计时借用的物化只在本次汇总中有效，每次准备候选前重新取得当前物化。已修订读取、完整输入域、输出布局、候选接纳和失效重算合同不变，空块仍保留在邻接区间中以满足完整覆盖校验，不复制 Spark 的空输入跳过方式。

纯非等值 INNER/CROSS 的块级拆分仅保留为[内部物理候选](planning/adaptive.md)，生产读路径不提供此开关。仅接纳已有 format 53 配对片段和两个完整物化生产者，按已选块行数估算候选行对。沿完整块切分，比较左切、右切和双侧切的额外读取字节与任务数，左组对不同右分区保持一致。目标是候选行对数，不是输出或内存硬上限。块不可再切、容量不足或消费者无法重绑时保留原计划。复用原片段与配对覆盖校验，不引入新 wire 或执行阶段。Q64 的融合片段不属于当前资格。

固定 Spark v4.0.1 的 [OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala#L131) 使用物化块范围、切片完整配对及分布不满足时回退，[AdaptiveQueryExecSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L738) 核对结果与回退。此处复用这些约束，以非等值候选行对作为触发指标。未运行 Spark 上游测试。

### AQE 激活、异常与独立快照契约

规划、任务调度和输出管理的状态归属不变。每个新候选核对实际内容变化，复用未变计算及其完整上游依赖的不可变校验结果，变化部分与受影响消费者重新校验；全局身份、容量、依赖环路、结果出口及 Top-N/Range 配对约束仍检查。独占候选通过移动转交给不可变快照；外部 lvalue 输入仍独立复制；失效物化不能继续用于决策。安装沿串行查询事件路径进行：

| 阶段 | 可见性与失败边界 |
|---|---|
| 候选与证明核验 | 仍使用原有效图；候选不适用时保持原方案，证明不足不能激活 |
| 独立候选快照形成 | `prepare_revision` 交付候选快照、基版本及安装证明，并核验能力、物化证据和修订预算。当前版本、修订次数及累计字节仍以已安装状态为准 |
| 输出/布局、Stage 守卫、Coordinator 计划依次安装 | `commit_revision` 先核对候选仍基于当前版本，再在同一串行回合调用 Coordinator 安装。DAG 先准备未启动 Stage 的替换任务集合；输出侧检查选中事实后仅采用变化后缀的 Shuffle 注册，未变化生产者的注册对象、选中 Attempt 与物化 generation 保留，详见[增量布局采用](execution/shuffle.md#aqe-layout-adoption)。DAG 成功后交换已准备集合并保存同一快照；Coordinator 更新当前快照和任务计算基底。安装成功返回后才推进 AQE 版本及修订次数和字节预算。安装校验失败不会推进 AQE 状态；安装异常仍沿现有查询失败与清理路径处理 |
| 安装完成后继续 DAG 推进 | 新任务只使用有效内存图与当前选中输出；既有运行任务不原地改写 |

DAG 的 `prepare` 回调覆盖候选准备与安装。回调抛出失败或取消时，在释放 `DagAccess`、允许后台调度继续前调用查询 `abandon`，设置停止标志并关闭所有 TaskSet 的发送门、标记其结果不可再选取，再执行可能失败的取消与 readiness 撤回。撤回失败只记录清理未确认，继续传播原始异常并保留取消身份；外层 Coordinator 仍负责后续资源清理。正常候选拒绝及写图前安全放弃在回调内返回，继续使用原计划。已经获准发送的工作仍由既有取消和清理路径收敛，不承诺远端立即停止。

上游依据为 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [AdaptiveSparkPlanExec.cleanUpAndThrowException](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L825) 及 [AdaptiveQueryExecSuite 的 SPARK-47148](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala#L854)。采用先尽力取消其他 Stage、再传播原始错误的顺序；Lemo 以现有查询停止标志和发送门适配后台 TaskScheduler 的交接边界。`control_test` 增加普通失败、取消、readiness 撤回异常和同宿主健康查询推进断言。本次未编译、未运行这些断言或 Spark 上游测试。

现有围栏断言由 `master_control_recovery` 的 `preparation_failure_fence` 触发生产 `submit_ready` 准备边界，覆盖普通错误、取消、readiness 撤回失败及同宿主健康查询推进。该夹具登记的是尚未派发的兄弟 TaskSet，没有实际执行 Coordinator 的多对象安装，也没有制造已进入发送许可的工作。剩余验证须分别覆盖输出/布局安装后的异常、DAG 与 NativeJob 交接异常、已有发送或结果回调的排空，并观察原始错误、未新增派发/选择、本地退出和 Registry 的未确认关闭责任；正常候选拒绝须有继续执行的对照。故障注入沿测试夹具提供，不在生产路径新增开关。已有断言的运行结果与这些尚未补齐的组合场景分别记录，不能据边界断言存在关闭完整安装验证。

`native_job` 的 `source_graph_installation_inflight` 另按上述顺序组合真实 OutputTracker、DAG、NativeJob、AdaptivePlanState、后台 TaskScheduler 与 Registry：先由实际空 TaskSet 完成事件推进保留生产者，再在就绪消费者准备回调中采用新输出域，并分别在输出安装后、NativeJob 安装后及 DAG 激活后但 AQE 回执发布前抛出普通失败或取消。生产 Coordinator 与夹具复用无状态的内部 `install_adaptive_objects` 安装顺序；输出、NativeJob、DAG 和当前计划采用后的四个边界与发送/结果回调、失败/取消交叉注册为 `InstallationSteps/NativeJobInstallationFailure` 的十六个具名场景。当前计划采用后的人工失败只验证回执发布前的调用方失败，不宣称 `swap` 本身可抛错；生产未增加故障开关或观察者。测试 Backend 屏障分别持有已获发送许可的请求或结果读取回调，断言原异常保留、AQE 回执未推进、部分安装仅供诊断、选中前缀不变、禁止后续派发和选择、detach 等待使用者退出，以及未确认关闭保留原预留、确认后归还。故障和阻塞均在测试夹具内，没有新增生产故障开关。这是所有者组合合同断言，未通过完整 Coordinator、真实 Worker 或生产 SQL 触发安装；也未覆盖 Coordinator 每个内部安装步骤，前述端到端与逐步失败证据缺口继续保留。本组新增断言未编译、未运行。

生产交接的定向用例 `pg_resident_shared_aqe_source_adoption_failure` 在 Coordinator 已采用候选图、开始通知 source 侧接纳时，由测试 master 抛出故障。用例检查 PG 收到原错误且无结果、替换分支未派发、原任务未重试，以及两台 Worker 的占用、预留和该查询的任务目录最终归还。该场景验证接纳回调入口失败，回调内部逐步写入失败仍待验证。已有在途工作的退出证据见上述组件夹具及 PG 安装后取消用例。

异常后的诊断允许观察已完成安装步骤，但不授权再执行。更强的事务安装、逐步失败注入覆盖及状态不可再访问的证明仍需独立设计/验证；跨进程接续或持久链重放属于待明确目标，须另行规定状态持久化、接管与围栏机制。

这里采用 Spark 的查询级串行计划采用与物化前缀复用原则，不把 AQE、DAG、Shuffle 和 Job 建成一个跨对象回滚事务。首个收敛范围仅是 Shuffle 布局增量采用；Coordinator、NativeJob、DAG 与有效计划版本的既有交接继续保留，不能由该增量宣称完整安装原子性或全部失败步骤已验收。源码与测试断言已接入，最终组合尚未编译、未运行验证。

Spark controller 接入的内部候选准入与 Coordinator 分流代码见[Source 候选与唯一 EP 准入](../reference/spark-aqe.md#source-adaptive-revision-admission)：source 模式不并行调用旧 native 候选选择，仍由 AdaptivePlanState 校验当前版本和真实物化围栏，经原 DAG/OutputTracker/Coordinator 安装。生产编译已为满足资格的单 Hash、共享 Hash 以及准备阶段结果接入 source Result action/controller；具体输入域、历史运行证据和剩余拒绝范围见[Source 主链](../reference/spark-aqe.md#native-source-replan-graph)。该限定接线不代表所有 source provider、mapper/split 或完整 AQE 已验收。

### AQE 候选、核验和激活诊断

候选诊断记录实际 coalesce 决策，以及实际选中的动态 broadcast/skew 候选；不为未执行的规则输出固定空槽，不恢复旧稀疏抑制状态。初始自动广播选择与运行时广播规则有独立开关。

计划诊断从内存经观测接口或 EXPLAIN 返回，正常查询及开启诊断都不在服务端自动保存计划文件；用户要求保存时由客户端导出。trace、统计和日志的既有观测输出不承载运行时或恢复权威。缺失诊断不能授权任何新执行或结果选择。当前实现及既有证据见[内存执行态工作项](../work-items/query-state-memory-only-20261028.md)。

Coordinator 的事件日志属于尽力诊断；创建、写入或诊断格式化失败仅报告日志不可用，不能改变 Attempt 选择、查询终态或资源清理。

QueryService 在失败查询正常释放时尽力保留有界诊断，再继续原清理；诊断归档在服务状态锁外串行执行。归档失败不能阻止释放、替换原 SQL 错误或改变取消、Attempt 选择及发布围栏。摘要缺失不证明优化未发生，摘要存在也不证明远端资源已回收或写入未提交。文件内容、容量、位置及排查限制由[失败诊断留存指南](../guides/recovery.md#失败诊断留存)维护。

<a id="master-evidence"></a>
## 实现与证据索引

设计正文维护架构职责、契约和机制；本节链接既有上游依据与实现证据，不将源码阅读或历史制品结果写成当前运行保证。

| 主题 | 源码与版本依据 | 验证入口与边界 |
|---|---|---|
| 大规模组群 | [固定 Spark v4.0.1 对照](../work-items/large-cluster-membership.md#固定源码证据)；Registry/注册/成员快照实现见组群架构的源码链接 | [组群验证口径](../work-items/large-cluster-membership.md#验证口径)；区分逻辑成员、旧传输远端实测与当前 gRPC |
| TaskSet 与 Worker 放置 | [Spark 4.0.1 固定 commit、已读函数与适配](../work-items/global-task-scheduling.md#范围与源码依据)；当前源码入口见分配架构 | [具名制品验证范围](../work-items/global-task-scheduling.md#验证边界)，不推导大集群吞吐或公平性 |
| AQE 物化依据 | Spark 4.0.1 固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [AdaptiveSparkPlanExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala)（StageSuccess/StageFailure、createNonResultQueryStages）和 [QueryStageExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala)（resultOption、computeStats）：已物化结果支持重规划，失败走清理；lemo 保留 OutputTracker 选中权威、generation 和完整输入域校验，未引入 Spark stageCache 或 JVM | 已读取 [AdaptiveQueryExecSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/adaptive/AdaptiveQueryExecSuite.scala) 的 SPARK-33933 物化顺序和 SPARK-34899 不可合并时保留原计划断言；该依据属于既有静态阅读，非当前制品或上游测试通过证明，不代表完整 AQE 或失败恢复机制迁移 |
| 查询终态 | [QueryService/Coordinator 交接记录](../work-items/query-terminal-handoff.md) | 取消、发布、消费终止分别核对；历史结果按对应制品解释 |

### 上游适配范围

组群保留 C++ 单 master、反向 inventory 核验、注册代次围栏和未知预留核对；网络传输生命周期采用固定 gRPC 契约。Task 下标偏移、Query ticket、Registry 双重准入和有界准备管线是 lemo 适配，不等同于 Spark 完整 Executor 选择策略。上表固定源码记录说明已读范围；未覆盖的 HA、认证和全套调度行为不据此宣称已迁移。

### 设计验证要求

验证应分别观察跨查询/Stage 的资源竞争、陈旧 offer 与占用去重、未知派发、迟到完成、取消与重试，以及有效物化失效后的依赖修复。测试源码和固定制品证据见[调度验证入口](../work-items/global-task-scheduling.md#验证边界)，实际选择遵循[测试规则](../testing/README.md)。这些证据不自动证明万级吞吐、公平性、HA 或物理多机容量。

### 通知邮箱与退出等待的锁范围依据

核对固定 Spark 4.0.1 的 [EventLoop.post/stop](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/util/EventLoop.scala) 和 [EventLoopSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/util/EventLoopSuite.scala) 的多线程投递、重复 stop：采用投递与消费分离、关闭后不再进入状态、等待事件线程/后台工作退出后销毁所有者。lemo 沿用现有调度控制线程与完整身份校验，新增的是有界合并邮箱及 Busy 重试，不引入 JVM 或上游无界队列；未运行上游测试，不扩大成员租约、未知预留或 Attempt 选择语义。

调度 Backend 仅提供异步派发、状态读取和退休 future；测试阻塞门闩由测试适配器转成相同异步合同，不在生产 TaskSetManager 保留同步分支。派发持有 `acquire_dispatch` 返回的围栏租约直到响应退出，未知派发继续占用原预留。核对 Spark 4.0.1 的 [SchedulerBackend](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/SchedulerBackend.scala)、[CoarseGrainedSchedulerBackend](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala) 的 StatusUpdate/KillTask 与 [Backend 测试](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/CoarseGrainedSchedulerBackendSuite.scala) 的忙闲容量场景；采用消息交接与状态回传，lemo 保留 C++ future、gRPC 回调及原有身份/预留核对，不移植 JVM RPC，也未运行上游测试。

放置接口收敛核对固定 Spark 4.0.1 的 [TaskSchedulerImpl.resourceOffers](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala) 中共享 offers/availableCpus 和有序 TaskSet，以及 [TaskSchedulerImplSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) 的 zombie TaskSet、失效原因未定时不重派场景。沿用批量资源视图与状态围栏；lemo 保留能力过滤和 Registry 原子预留，按occupied/slots排序并在同负载时下标环绕；为分离gRPC发送额度与执行负载增加50ms有界均衡等待，此适配不是Spark原生发送协议的移植，不引入 Spark 的 locality/exclusion 策略，也未运行上游测试。

### 查询控制状态与诊断导出

执行中的计划和 AQE 版本由不可变内存快照持有，身份摘要由快照在内存计算和缓存。Coordinator 不写入 `execution.plan` 或 `plan.txt`；诊断由 QueryService 内存观测及 EXPLAIN 返回，仅由明确要求导出的客户端保存。计划合同见[执行计划协议](../reference/protocols/execution-plan.md)。产品事件日志、运行统计及数据输出保持各自用途。

查询 ID 在提交接纳时由 master 分配，包含本次服务启动身份和内部递增编号；分配与查询登记受同一注册表互斥锁保护，计数不回绕，编号不承担执行顺序。每次提交创建新查询，客户端不重放结果未知的提交。状态、取消、结果读取和释放只访问现有登记；释放及租约回收完成后移除查询对象，未知 ID 明确拒绝，无需历史身份集合。客户端未收到提交回复时，已接纳查询继续服从消费租约。写入 operation ID 由客户端预先分配并独立传入 transaction 回调，查询 ID 不替代持久事务身份。表输出的选中清单通过内存对象交给事务层，master 不保存交接意图或回执；持久操作、文件归属和提交确认由 transaction/Catalog 拥有。

机制核对固定 Spark 4.0.1 的 [SQLExecution.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SQLExecution.scala) 中 nextExecutionId、executionIdToQueryExecution 和 finally 移除，以及 [SQLExecutionSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/SQLExecutionSuite.scala) 的并发执行和按 executionId 取得活跃查询场景。采用服务端分配身份、活跃对象拥有执行引用及结束后移除的原则；lemo 增加启动身份以隔离重启，查询对象保留到原消费租约/显式释放结束，写入保持独立 transaction 权威，不引入 Spark JVM/线程上下文。未运行本项目或上游测试。

### Stage 退役时的派发接纳核对

退役先排空原 Attempt 的准备、发送及响应 future。未启动发送、或最终明确未接纳且没有更早未知发送的 Attempt，直接归还预留，不请求 Worker 取消或等待终态；已接纳及发送结果未知的 Attempt 保持取消/终态核对，终止未知继续保留预留。Worker 返回 NOT_FOUND 不能单独证明安全释放。异步提交结果 0/1/2 分别表示接纳、确定未接纳、结果未知；提交响应丢失后的 Busy、准入围栏关闭或本地未取得许可不能把未知改成确定未接纳。此区别按 Attempt/注册代持有，不把旧响应解释为新轮工作。

对照固定 Spark 4.0.1 `TaskSetManager.scala` 的 `resourceOffer`、`removeRunningTask`、`executorLost` 与 `TaskSetManagerSuite.scala` 的 Task 启动/完成及资源 offer 检查，采用待启动与已运行生命周期分离、按完整任务身份归还占用的原则。本项目的 gRPC 接纳未知和预留核对是原有协议适配，不引入 Spark JVM Backend，也不改变未知终止的保守策略。未运行上游测试。

### 结果读取与重启目录

正常 PG 远端结果由 Worker 本地解码为有界批次，Master 只转发批次和维护消费者游标，不下载完整分区。`lemo_result` 拥有共用的 ResultCursor 批次、重放及取消适配，依赖 executor/protocol/transport，不依赖 Master 或 Worker；Worker 使用同一资源策略下的 DuckDB 实例，Master 的本地文件交付仅在被显式使用时创建本地读取实例。

ResultCursor 本地文件路径对每行只构造一次 protobuf 行并计算一次预算大小；超过当前批次剩余字节的行保留到下一序号。整行超过单批预算时按[游标协议](../reference/protocols/frontend-master.md#分区结果与结果游标)分片。仍按原行数、字节预算和文件顺序消费，保留最后一个不可变批次用于同序号重放；关闭释放暂存行，不增加预取或改变远端批次转发。

Worker 结果 RPC 客户端将受检的解码批次以独占可修改对象交给 Master；Master 原地调整分区内序号和结束标记为全局游标语义，然后转为不可变共享批次交给 ResultCursor 重放，不为这两个字段复制行内容。Worker 自身的不可变重放批次仍独立保留；线协议、背压、取消、关闭及超时不变。

远端结果准备由查询私有 `ResultRetentionBatch` 按完成事件推进：每查询最多 4 个在途 RPC、每 Worker 实例最多 1 个，可配置窗口 1；派发前登记尝试身份，失败/取消停止接纳并排空客户端调用。准备期按 key 的实际期限续租，交付前逐 key 续租，安装仍按原分区顺序。该对象不拥有输出选择或 Worker 存储状态；取消客户端不证明远端上传停止。未知写入及清理额度仍由 ResultStore 负责，协议、上游差异与验证范围见[远端结果存储参考](../reference/result-storage.md)。

远端普通 SELECT 在完整 Task/Attempt、输出布局、来源及摘要元信息验收后，从选中输出中仅为非零行分区建立结果租约；没有行的输出不进入结果传输集合。所有 Task 仍必须完成并参与选中校验，不能跳过 Stage 完整性校验。全空结果按原顺序保留一个分区，沿既有 Worker 读取路径交付 schema 和 EOF；混合结果保持非空分区原有顺序。表写入和显式本地文件交付不受此裁剪影响。保留分区继续执行既有内容摘要、租约、取消和释放检查；裁剪分区不创建结果租约，随原 Task 输出生命周期回收。

此处核对 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [SparkPlan.getByteArrayRdd/executeCollect/executeCollectIterator](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 及 ResultTask、DAGScheduler 的成功分区选择和 DAGSchedulerSuite 的结果回调/重复完成场景：采用所有分区先完成、空分区不贡献行、按分区顺序消费的语义。lemo 保留 Worker Parquet 与租约批次交付，不迁移 Spark 的收集缓冲或 JVM 编码；本实现的空分区租约裁剪是基于已选输出行数的适配，并非 Spark 原样机制，上游测试未运行。

开启既有 `LEMO_QUERY_TRACE_ENABLED` 时，`startup_timing` 的 `stage.*` 阶段记录输出收敛、提交物化、完成回调、下阶段准备、Task factory、提交及 scheduler poll；包含 query，分区阶段另含 stage。区间由 steady clock 计时，嵌套/并发区间不能相加；poll 包含正常等待，不直接代表 Master CPU 开销。不开启时不产生这些事件，不改变推进或恢复规则。

Master 使用 `tmp/session-<32位小写十六进制身份>`。归档结果在保留期内断开消费者时保留查询目录和事件日志。最终释放时删除查询目录，异步关闭事件流并清理 `.query-logs/` 中对应的独立目录。正常停机在查询和 RPC 排空后、释放进程锁前清理本次会话。每次启动在取得根目录进程独占锁后回收 `tmp/` 内的旧会话；当前会话、符号链接、非匹配目录、持久配置和日志不参与此回收。失败写日志并由现有维护线程每 5 分钟重试；旧执行内存状态不恢复。该目录是运行临时数据，不是表数据仓库。应用日志位于根目录 `logs/`；scheduling.log 保留当前及一个约8MiB轮转文件，失败诊断全服务跨会话最多16份。

## 观测与执行裁决

诊断由实际状态所有者在有效转换后产生，不改变 Query、Stage、Attempt、输出选择、取消或恢复裁决。异步日志接纳不等于持久落盘，队列拒收、写入失败或崩溃可能丢失诊断；不能用日志存在或缺失代替运行状态与退出确认。字段、预算、身份、事件覆盖及去重统一见[运行观测参考](../reference/runtime-observability.md#运行事件日志格式)。

成功旧Stage轮次不按单调Attempt编号消耗新轮次失败预算：固定Spark4.0.1 TaskSetManager.scala:125–126/1065–1075、TaskSetManagerSuite:518–538及DAGScheduler.scala:1737–1739/2064–2068/2886–2890已核读。本项目保留query内task_failures_ ledger适配，并非Spark每manager数组的逐字段复制；事件夹具按 `9e232449` 的生产事件更新。
