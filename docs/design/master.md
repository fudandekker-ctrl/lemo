# 计算控制、调度与恢复设计

本文细化[总体设计](README.md)。描述状态权威、交接与不变量；当前接口见[执行计划](../reference/protocols/execution-plan.md)，验证见[工作项](../work-items/README.md)。

## 4. compute-master

master 接收自有计划和查询上下文，不重新解析 SQL 或另建一套初始全局优化器。内部保持四个模块：

| 模块 | 职责及拥有的状态 |
|---|---|
| 集群与资源管理 | Worker 成员、启动实例、注册状态、存活与容量；结合派发预留和心跳核对资源占用 |
| 分布式执行规划 | Dataset 到 RDD 的规划、RDD 依赖、Stage 划分、任务工作定义与读取规格；AQE 另行演进 |
| 任务调度 | 就绪任务、Worker 选择、容量占用、Attempt 状态、重试、取消及有效输出选择 |
| 查询协调 | Query 生命周期、阶段依赖与推进、触发 AQE、组织依赖修复、结果交付和跨模块清理 |

集群管理原型管理已启动的 Worker，不承担机器申请、进程部署或自动扩缩容。Worker 重启需区分新旧启动实例；失联不等于旧进程已经停止。原型以槽位控制并发，槽位不自动代表独占 CPU 或固定内存。

执行规划先将表式 Dataset 转换图规划为 RDD 分区计算图，再沿窄依赖连续计算、按 Shuffle 依赖形成 Stage 边界，最终展开任务读取规格。算子内部阻塞、语义验收和多输出不单独成为 Stage 边界；必要的溢出等验收由 Stage 内执行适配保证，不能通过额外切 Stage 代替。Broadcast 的独立准备与分发作为明确的 Exchange 依赖处理，不按算子名称推断边界。详见第 9 节。

任务调度决定在哪里、何时执行；工作定义由执行规划提供。Task 与 Attempt 分开，派发重发不能重复启动同一 Attempt；完整输出经身份和契约验收后才可选用。迟到或失效 Attempt 的结果不能覆盖有效选择。

查询协调组织流程，不重复承担其他模块的决策：它使用调度选择的输出，触发规划模块的 AQE，通知调度执行调整，并在写入时向相应表适配交付有效结果。它不解释表事务状态机；内部表由自有 transaction 承接，外部表由格式适配承接。上游输出丢失由它协调必要依赖修复。

AQE 仅使用当前有效物化结果的统计，调整尚未执行的下游工作，保持快照、类型和结果语义；已经运行的任务不原地改变。规划调整与所依据的输出必须对应。行数、存储字节、网络累计量和运行内存分别表达。

### 4.1 基本定义与 Spark 对应

采用 Spark v4.0.1 作为执行管理机制的固定移植参考版本；分布式管理尽量按其原有代码结构、对象分工和控制流程移植为 C++，适配点明确记录，不另建一套仅概念相似的调度框架。不引入 Spark JVM 运行时或承诺其 API 兼容。cspark 的常驻 master 同时管理共享 Worker 集群和多个查询，覆盖 Spark 集群管理的一部分职责以及 Driver 内部执行管理职责，不能只参照 Standalone Master。

| 基本对象 | 定义与所有者 | Spark 参考 |
|---|---|---|
| Worker 成员 | 集群模块持有的执行节点记录，区分稳定节点身份、进程启动实例和注册代次 | Standalone Worker 注册、Executor 成员管理 |
| 资源视图 | 集群模块持有容量、派发预留及 Worker 报告的占用，供所有查询共享 | WorkerOffer、SchedulerBackend 的资源交接 |
| Dataset | 上层表式数据身份、Schema、来源与转换关系，不持有执行分区 | 表式数据抽象；不承诺 Spark Dataset API 兼容 |
| RDD | 下层分区集合、分区计算及 lineage，规划模块生成，不持有某次执行状态 | RDD、Partition、Dependency |
| Query | 查询协调持有的一次已接纳执行，关联固定计划、上下文、Stage 及结果生命周期 | ActiveJob；不要求 SQL Query 与 Spark Job 一一对应 |
| Stage 定义与依赖 | 规划模块生成的连续计算片段及其上游数据要求，与运行状态分离 | DAGScheduler、Stage、ShuffleDependency |
| Stage 运行 | DAGScheduler 持有依赖满足、提交、完成及依赖修复决策；生命周期守卫分配轮次并校验、记录其转移 | DAGScheduler 的阶段推进 |
| TaskSet | 调度模块接收的一批属于同一 Stage 执行轮次、输入已就绪的物理任务 | TaskSet、TaskSetManager |
| Task 与 Attempt | Task 定义工作，Attempt 记录一次实际执行及其 Worker 绑定；调度模块拥有运行状态 | Task、TaskInfo、TaskSetManager |
| 有效物化结果 | 已验收并选中的输出身份、位置和统计；查询协调维护引用与失效关系，调度拥有 Attempt 选择决定 | MapOutputTracker 与 DAGScheduler 的输出跟踪 |

这里定义的是目标职责契约。基础调度保持 DAGScheduler、TaskSchedulerImpl、TaskSetManager、SchedulerBackend 的可追溯对应：DAG 层推进所有依赖已满足的 Stage，TaskScheduler 统一组织活跃 TaskSet 的资源竞争，TaskSetManager 拥有单个 Stage 执行轮次内的任务状态，Backend 处理成员/资源交接与任务传输。独立就绪分支不因 Stage 遍历顺序或同批其他分支未完成而等待；完成事件经输出验收后才能推进下游。基础实现中计划及任务集合固定，任务因失败而重试不改变工作定义；小 Shuffle 合并、倾斜拆分及其他动态任务改写由 AQE 规划承担，不放进基础调度策略。

### 4.2 集群资源与派发契约

Worker 注册建立当前启动实例与注册代次的有效关系；心跳维护存活及占用视图。重启或重新注册后，旧关系上的状态报告、资源释放和输出声明不能修改新关系。租约超时停止向该成员派发，是否仍有旧任务执行须另行核对。

原型以槽位作为任务准入单位，一个运行中的 Attempt 占用一个槽位。所有查询使用同一个资源账本，不能各自根据容量快照决定占用。可派发容量扣除已占用和已预留资源；同一 Attempt 的预留与心跳占用须按身份核对，只扣一次。容量下降时停止超额准入，不据此假定现有任务已退出。

派发顺序为：选择候选 Worker、原子预留容量、发送指定 Attempt、确认接收或核对未知结果。明确拒绝和确认终止后可释放；派发超时不证明未启动，须保留其占用可能性并核对。重复派发同一 Attempt 不得重复执行或重复扣费；创建新 Attempt 与重发同一 Attempt 分别处理。每个预留按完整执行身份和注册关系释放，重复释放无副作用。

Drain 只停止新任务准入，已有任务可以结束；失联影响调度可用性，输出是否丢失由其实际存储位置和可用性判断。默认 Worker 本地中间输出没有独立副本，确认实例或注册代次失效后批量撤销该代次的有效输出；单次网络超时不等同整批输出丢失。已完成下游输出继续有效，只在未完成结果需要相关依赖时补算缺失生产任务。独立 Shuffle 服务和持久表输出按其自身存储可用性判断，不跟随计算 Worker 一并撤销。集群模块报告成员及资源变化，任务重试由调度模块决定，上游依赖修复由查询协调组织。

### 4.3 规划、调度与协调的交接

正常执行链路为：接纳 Query → 规划 Stage DAG 与固定物理 Task → 找出输入已就绪的 Stage → 提交 TaskSet → 预留并派发 Attempt → 验收并选择输出 → 登记物化结果 → 推进下游 → 交付结果与清理。

| 交接 | 输入与结果 | 决策边界 |
|---|---|---|
| 查询协调 → 规划 | 固定来源、自有计划及上下文 → Stage DAG、计算片段、Task 输入输出要求 | 规划决定做什么，不绑定 Worker 或 Attempt |
| DAG 调度 → 任务调度 | 就绪 Stage 的 TaskSet、查询归属及取消状态 → 接纳或拒绝 | DAGScheduler 判断依赖及缺失任务，TaskScheduler 判断何时、何地运行 |
| 调度 ↔ 集群 | 候选资源、Attempt 身份 → 预留、有效性检查、核对及释放 | 集群维护共享账本，调度选择 Worker |
| 调度 ↔ Worker 客户端 | 已绑定的任务描述 → 接收确认、运行状态、候选输出或失败 | 传输仅负责通信；执行及幂等接收属于 Worker |
| 任务调度 → DAG 调度 | 已选择输出、任务集完成、失败或输入不可用事件 | 普通执行重试留在任务调度层；依赖丢失由 DAG 层决策 |
| DAG 调度 → 输出管理 | 已验收选择及失效身份 → 当前可用结果与引用 | 输出管理提供可用性事实；不能从目录扫描或迟到报告另选输出 |

计算定义、调度运行状态和物化状态独立保存。运行状态变化应由各自所有者串行裁决；跨模块通过命令和事件交接，避免共同修改同一份 Task 或 Stage 状态。事件必须能关联 Query、Stage 执行轮次、Task、Attempt 及相关 Worker 注册关系；具体字段与编码在实现协议中确定。

### 4.3.1 master 内部状态归属

沿用 Spark DAGScheduler / TaskSchedulerImpl / TaskSetManager 的分工，明确查询服务与执行宿主的适配边界：

| 所有者 | 状态与裁决 |
|---|---|
| QueryService | 请求身份和幂等、对外查询登记、消费租约、结果游标及释放；组装共享资源、FIFO 和 master 全局任务调度宿主，不决定 Stage 推进 |
| Coordinator | 单次执行上下文、固定输入与恢复准备、取消/发布围栏、Worker 输出元信息验收与最终文件交付、表交接、最终结果与清理；通过明确接口服务 DAG，不决定缺失任务和 Stage 完成 |
| DAGScheduler | 依赖就绪、缺失任务选择、Stage 提交及完成/失败、FetchFailed 和最终输出丢失后的必要重算；串行驱动生命周期守卫 |
| 输出管理 | 已由调度器选中的完整 Attempt、有效分区、位置、物化 generation 和统计；提供缺失任务及可用性事实，不自行调度或另选 Attempt |
| Stage 生命周期守卫 | 分配持久轮次、校验依赖及轮次身份、记录转移；不独立制定调度策略，记录本身不授权输出复用 |
| TaskScheduler / TaskSetManager | 跨查询 TaskSet 竞争与单轮次任务状态、Attempt 编号/预算、重试、退役及有效选择；查询上下文隔离身份、回调、历史和事件；Backend 承接执行集群，Registry 仍为共享容量权威 |

DAG 先请求恢复模块核验保存输出，再根据输出管理的缺失集合提交任务。TaskSet 事件先按当前轮次及任务集身份核对，再登记已选结果；派发时要求父依赖可用；执行完成事件具有完整有效选中输出时可以完成 Stage，已消费上游随后丢失不撤销该下游结果。输出失效必须核对完整生产者身份，旧消费者的迟到失败不能失效替换结果。最终结果文件丢失也经同一 DAG 失效入口修复。输出管理提供事实，DAG 作出转移，生命周期守卫校验并记录；Coordinator 不并行维护第二套阶段策略。

DAG 状态转换提供提交就绪工作和消费 TaskSet/Worker 失效事件的分离入口，由宿主串行调用；它们不等待任务或主动轮询 Backend。独立 CLI 可以通过同步驱动调用同一组状态转换，不能另建一套恢复或完成策略。此接口与全局任务调度宿主分开，具体实现和验证以交付记录为准。

TaskScheduler 与 TaskSetManager 是同一调度子系统的协作对象，不要求拆成独立服务。常驻 master 使用一个全局任务调度宿主管理各查询的活跃任务集；查询调用者提交就绪 TaskSet、消费所属事件，不自行派发任务。TaskSet 接纳时即登记就绪资格，不能让查询上下文的遍历顺序覆盖 FIFO。单查询 CLI 和手动恢复可以使用同一状态转换的独立驱动，不另建调度策略。

网络派发、状态查询、Attempt 准备及结果验收使用有界异步工作池，池满时保留当前身份及必要预留并等待，不在控制线程排队阻塞。后台工作返回固定身份的回复或候选结果，只有调度状态所有者能选择 Attempt；返回时重新核对当前任务集、轮次和 Worker 注册关系。旧轮次及取消后的回复不能选择输出，未知派发和未知终止继续保留资源占用可能性。轻量状态转换和持久选择的临界交接仍须串行，不因此承诺任意存储延迟或饱和负载下的最大等待时间。

查询级状态转换与输出登记串行；DAG 的来源恢复或输入准备阻塞时，全局控制宿主跳过该查询，继续推进其他查询。任务集完成和失联事件按同一交接批次送入查询邮箱，不能让后来的失联越过尚未交接的完成结果。运行中的消费者不因上游失联立即补算其父依赖；已经取得输入的消费者可以正常完成，需要依赖修复时由 FetchFailed 交回 DAG。查询清理先停止宿主推进并等待本查询已接纳的后台操作退出，再销毁回调所有者、关闭 Worker 和释放输出；等待不持有 master 全局控制锁。

查询调用上下文的接纳上限与 Worker 槽位分别管理。常驻入口不把固定少量同步执行线程作为整个集群的查询推进上限；调用上下文仍可以承担编译、等待事件、最终结果和表交接。现有发布与恢复格式保持，Query 终态交接见下一节。

### 4.3.2 QueryService 与 Coordinator 的执行终态交接

QueryService 的请求登记、消费者租约和结果释放，与 Coordinator 的执行终态分开。Coordinator 的取消接受与结果发布使用同一个串行裁决边界：取消先被接受则阻止成功发布；发布或失败先终结执行则拒绝后续取消。QueryService 必须使用取消返回值，不能因收到取消请求就改写执行结果。

- 排队或规划期间尚未安装 Coordinator 时，QueryService 接受并保存取消；若仍需安装执行器，必须在执行前转交。已接受的取消不能重新进入派发。
- 调用 Coordinator 的取消裁决时不持有 QueryService 登记锁，防止在途派发围栏拖住其他查询请求。内部表原生 publication 接纳前等待已开始的取消裁决完成；等待期间释放登记锁，进入 publication 后仍遵守不可宣称回滚的边界。
- 已安装 Coordinator 时，仅其返回接受才记录执行取消并撤销排队资格；返回已终结时，取消接口返回 terminal，等待原执行结果交接，不把成功或失败改写为取消。
- Coordinator 正常返回代表成功发布；取消异常代表执行取消，其他异常代表失败。QueryService 不用停服、消费过期等标记覆盖正常返回；规划阶段失败可按此前已接受的取消归类。结果服务登记本身失败仍作为结果交付失败报告。
- 消费租约过期使消费者不可续租或继续读取，关闭游标并在执行退出后回收结果；若执行尚未终结则请求取消，若已经发布则保留成功事实。消费放弃、资源清理完成和执行取消不是同一状态。服务关闭也遵守相同取消裁决。
- 结果发布后、Worker 清理尚未结束时，QueryService 可以暂时仍显示 running；此时取消已返回 terminal。执行退出并完成结果登记后才对外报告 succeeded，显式 release 仍须等待执行清理结束。观察历史保留执行结果，不能因消费者离开而写成 cancelled。

本边界保留读取取消/发布终态裁决；内部写入增加独立 native publication 阶段。成功物理表交接后、原生提交尚未接纳前，QueryService 仍可阻止提交；进入 publication 后不声明回滚，执行失败也不能被迟到取消改写。结果恢复及异步镜像不由此扩展。

### 4.3.3 查询结束的 Backend 交接

Coordinator 组织查询结束后的 Worker 清理，经 TaskScheduler 的查询级入口转交 SchedulerBackend，不能为关闭查询另建一条直接调用 Worker 客户端的执行通信路径。Backend 只发送指定 Worker 启动实例和 Query 的关闭请求，返回已确认关闭或仍在清理；通信/协议异常保留为未知，不转换成关闭成功。

Coordinator 保持原有有限重试、诊断及跨模块清理顺序，将是否确认关闭连同原 Worker 注册身份交给 Registry。Registry 是容量权威：确认关闭才释放对应 Query 的残留预留；draining 或异常保留预留及后续核对责任，旧注册关闭回执不得释放新注册的资源。Backend 和 TaskScheduler 的关闭入口不自行释放资源或改变 Query 终态；查询已取消或节点被标为不可派发也不能阻止清理尝试。

此入口是 cspark 查询隔离与资源核对的适配，不声称 Spark 存在同名逐 Query Worker 关闭协议。Registry 自有心跳中的后续关闭核对保持既有实现；本切片不重构集群探测、文件传输、统计采集或 TaskSet 调度策略。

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

<a id="adaptive-plan-evolution"></a>
### 4.5 AQE 的持续迁移与验证边界

现有 AQE 已包含有效物化统计、受限分区合并/广播/倾斜改写及决策恢复，不是空接口。其适用拓扑和历史物化布局见实现记录；任务专属片段、任意融合/分支以及通用关系图重优化未因此全部验证。基础调度负责执行已激活的工作定义，AQE 候选选择属于规划模块。

长线闭环为“已完成子图 → 带 Schema/分布/统计及选中身份的物化结果引用 → 重优化尚未执行的关系/物理部分 → 生成下游 RDD/Stage/Task → 校验、持久化并原子激活计划修订”。保留逻辑属性到物理节点/物化边界的关联，已完成部分可以作为新计划的叶输入；不是重解析 SQL，也不是直接在活跃 Task 中替换表达式。

运行时统计必须绑定 query、计划版本、有效 generation 和选中 Attempt，失效后不得继续作为候选依据。输出行数、存储字节、网络累计量、解码/Hash 表内存估算分开。候选应检查快照/类型、输入覆盖、Join 匹配对或完整聚合组、输出属性、消费者重映射与恢复证明；激活保留已完成结果并围栏旧事件，失败可保持原计划。通用重规划不能绕过现有 OutputTracker、生命周期和恢复权威。

后续最小验证目标是普通 PG 查询沿当前 C++ 主路径执行：一个 master、两个独立 C++ Worker、DuckDB 原生计算，固定输入与 SQL，比对 AQE 开关的结果、原始 Exchange 桶与消费任务数、前后计划、物化统计来源、实际 Worker 参与及失败/恢复。可从分组 COUNT 与 WHERE/HAVING 的小 Shuffle 合并开始；复用已存在规则，不能只手工拼接旧 fixture、设置 enabled 或报告生成了计划便算主路径闭环，也不为触发优化任意增设 Stage。32→更少消费任务是可选夹具目标，不是生产接口常量。

这一段是目标和验收边界，不授权本次实现全部规划/AQE。每次切片必须声明所迁移的固定 Spark 版本与源码机制、C++ 差距、原始 SQL/类型语义差异、受影响恢复范围和实际证据。按既定优先级先明确计划/转换基础，再扩展物理属性、主路径 AQE 和更多算子；次序与具体文件仍由用户任务确定。


### AQE 激活、异常与独立快照契约

激活在查询调度状态锁下串行进行：先持久发布自适应修订，再更新 StageOutputTracker（Shuffle、OutputTracker、MaterializationState）、StageExecutionState 和执行计划；prepare 返回后才能恢复/提交新任务。物化状态核对完整计划及声明的 Task 改动，保持选中 Attempt/generation 权威；Stage 状态要求 waiting_dependencies、round zero、父依赖不变和任务唯一。

这不是多对象原子安装或回滚事务。分配、校验、复制和生命周期写入可能在前序对象已变更后抛异常；异常阻止该路径提交新任务，Coordinator 围栏查询、停止调度并执行中止/清理。清理文件系统调用本身仍可能失败，不能保证无条件清理成功。部分变更的内存 Coordinator 不能继续复用；新的 resume 只从持久修订和回执重建，不能从 telemetry 或部分内存状态恢复。持久追加可能已发生，不能因激活失败假设没有修订。

计划比对使用 owned 字段精确相等及图校验。AdaptivePlanWriter 可在同一锁边界内提供由独立已提交解码状态和查询身份构造的私有校验证据；激活必须匹配每个字段，借用证据不得跨 writer 更新或延长生命周期。其他调用者仍执行原规范编码/往返门禁，原始调用者计划不能自行制造证据。

编码器可同时保留 mandatory decode/validation 生成的独立 ExecutionPlan，避免重复解码。writer 只在持久发布成功后以 pending 状态替换 committed 快照；之前失败丢弃 pending，不将调用者表达式别名保存为已提交图。恢复仍完整重放持久链。

AQE 默认开启，可对新查询显式关闭。有效策略保存在查询上下文：默认开启沿 v1，关闭使用 v2 显式布尔值；恢复接受旧 v1 为开启，沿保存策略继续，并独立重放已有修订，不受当前进程默认值影响。关闭只跳过新 AQE 决策/证明/激活，调度、统计、输出选择、重试与恢复校验继续。

可选 trace、histogram 和 record span 只观测已有操作，不改变锁、顺序、编码或决策。成功 span 不证明修订已提交或激活；计量边界见[基准口径](../testing/benchmarking.md#aqe-activation-trace-and-metrics)。历史实现、性能诊断与反例见[工作项](../work-items/architecture-evolution.md#aqe-activation-observability)。未来 prepare/install 重构仍须保留发布/选择/恢复契约，并在状态所有者交接间测试异常；现有观测不证明分配失败原子性或 HA。

### AQE 候选、核验和激活诊断

`select_adaptive_plan`仍是现有纯变换的有序选择，二输入保持skew→broadcast→coalesce首个可用，单输入只尝试coalesce；优先级、阈值、范围和默认开关不变。可选`AdaptiveDecisionDiagnostic`返回固定三项结果：disabled、no-candidate、sparse-rejected、selected、not-reached、not-applicable。no-candidate只表示已有变换返回空，不猜测内部具体形状/资源门槛；异常仍沿原错误路径传播。

`AdaptiveDiagnostics`是Query-local、由原scheduler state锁串行使用的独立观察器。默认最多1024事件，固定维度阶段/结果计数不随事件条数增长；限额/分配失败增加omitted，不抛异常、不停止优化。候选事件、输入物化stage/generation/完整blocks数量以及stage/revision上下文只用于诊断；blocks覆盖该物化全部端口，不冒充某广播端口行数或传输成本。计数不建立输入有效性证明。既有选中Attempt、输出Tracker和持久链继续是权威。

阶段区分eligibility、candidate、preparation、proof-validation、record、current-validation、candidate-validation、chain-validation、publication、writer-install、activation、output-install、stage-install和coordinator-install。proof-validation表示历史选择回执的组装/一致性检查；writer内的候选、当前图、前序记录及独立codec往返核验仍各走原契约。输入快照记observed；核验/安装只有实际返回成功才记completed。scope异常记failed，正常提前返回记stopped，预算拒绝另记budget-rejected；stopped不是核验通过。关闭AQE、恢复、表写、重复准备、不支持形状和缺物化分开记录。

publication.completed记录原不可变修订发布调用已经成功返回；writer-install.completed表示提交快照已安装在writer。activation.completed只在OutputTracker、StageExecutionState和Coordinator计划安装均返回后产生，表示该prepare交接完成、可继续原调度，不表示新任务已执行或整个查询成功。记录中的revision是该次尝试的拟议修订号，只有发布完成才有对应发布证据；eligibility跳过使用0。失败可能发生在修订发布后或部分对象安装后，诊断不提供回滚，也不改变上一节的异常围栏/恢复契约。

默认在成功或受控失败的已有收尾路径写`aqe-diagnostics.json`，恢复进程写`aqe-diagnostics.resume.json`，保留首次执行文件；后续resume覆盖最近一次resume的advisory快照。这些是诊断快照，不是追加日志。JSON version=1、advisory=true，包含有界events、固定维度counts和omitted。`CSPARK_AQE_DIAGNOSTICS=0`关闭新观察器及导出，仍照常AQE；`CSPARK_AQE_DIAGNOSTICS_DIR`可指定独立诊断根目录，按job basename组织，避免QueryService结果释放时随job清理。该目录不接管数据/检查点所有权。既有CSPARK_AQE_TELEMETRY计时及其目录独立不变。

QueryService 在正常释放 failed 查询时（显式 release 或租约清理），默认先在本服务 `session-*/.failure-diagnostics/<query-id>/` 尽力留存摘要，再继续原结果/目录清理。`failure.txt`（私有文本格式 `CSPARK_QUERY_FAILURE 1`、advisory）含查询ID、SQLSTATE、阶段、时间及原异常最多4096字节；不附加SQL或执行计划正文。可用的原AQE快照完整复制为 `aqe-diagnostics.json`（最多256KiB），记录retained/missing/unavailable/oversized；不截断JSON。存在外部诊断目录配置时从原导出位置读取。原事件日志仅保留最后32KiB为 `events-tail.log`。缺失可来自未进入执行、关闭观察或导出失败，不推断优化没发生。

每个服务会话正常情况下最多保留16个失败目录，按归档目录时间淘汰；不同于Spark按SQL完成时间的状态库淘汰。先在隐藏临时目录写完整摘要，再重命名公开，失败尽力清理临时目录。专用归档锁仅串行诊断操作，在原服务状态锁外使用；不改变取消、Attempt选择、发布围栏或释放条件。成功/取消查询不新增失败摘要。归档失败只在服务日志提示query ID，不能阻止清理或替换原SQL错误。旧服务会话按原手动管理规则保留，不承诺跨会话全局16条预算。

这是正常释放时的有界人工排查材料，不是审计日志或崩溃恢复保证。硬崩溃、磁盘故障、摘要淘汰仍可能缺失，摘要存在也不证明远端资源全部回收或业务写入未提交；当前不做master HA、自动SQL接续或失败重跑。验证范围见[失败诊断留存工作项](../work-items/aqe-failure-retention.md)。

诊断记录、导出或读取失败都不是恢复证据，运行时不读取这些文件；篡改/缺失文件不能影响持久计划重放。事件缺失可能来自截断、分配失败、写入失败或硬崩溃，不能据此断定某步没发生；publication.failed也不证明磁盘未发布，仍须核对持久链。诊断不包含SQL、路径、Manifest正文或新的公共wire/恢复字段，不改变锁、持久化、安装、取消和故障处理顺序。实际验证与限制见[本轮交付](../work-items/aqe-candidate-lifecycle.md)。
