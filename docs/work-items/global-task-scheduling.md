# 全局 TaskSet 调度与资源 offers

现行任务分配和恢复由[Master 设计](../design/master.md#任务分配)维护。以下是调度迁移各阶段的源码和验证记录。

Stage 事实在这一阶段统一到 `DAGScheduler::Stage`：保留父依赖、合法任务集合、单调轮次、当前 TaskSet 和运行状态，删除 `StageExecutionState` 的第二份表及空日志外壳。提交继续检查依赖/任务子集，事件继续按轮次和 TaskSet 拒绝迟到结果；AQE 在输出安装前预检且仅修改从未执行的 Stage。对照固定 Spark 4.0.1 的 `Stage.makeNewStageAttempt`、DAGScheduler 的 `submitMissingTasks` / 旧 attempt FetchFailed 拒绝，以及 `DAGSchedulerSuite` 的 extremely late fetch failures、ignore late map task completions。采用 Stage 保存 attempt 身份、DAG 串行裁决的分工；lemo 继续严格拒绝旧轮次输出，不引入 Spark 对 determinate 旧成功输出的复用，也不新增恢复能力。本批只编译和静态检查，未运行项目或上游功能测试。


当前入口已统一为共享 `TaskSchedulerImpl`：`TaskSchedulerQuery` 构造只对宿主开放，Coordinator 必须注入宿主，TaskSet 只走事件/有界工作池推进。独立轮询模式、同步准备/派发/验收和独立旧轮次退出分支已删除；现有调度预算、取消 DispatchFence、结果选择和未知终止预留语义保留。测试后端迁到同一宿主；本次只完成源码、受影响目标编译及静态检查，功能/故障回归尚未执行，不外推历史制品证据。


现行功能契约、具体 Worker 选择算法及代码风险统一维护于[Task 分配设计](../design/master.md#task-placement)。本页保留固定上游源码对照、适配取舍和具名制品验证，历史通过结果不自动覆盖后续源码。

## 范围与源码依据

固定参考 Apache Spark **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取官方固定源码及下列测试，没有执行 Spark 测试，也不声明完整 Spark 调度器已迁移。

| Spark 源码 | 实际核对与采用 | lemo 适配 |
|---|---|---|
| [TaskSchedulerImpl.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala)：resourceOffers、resourceOfferSingleTaskSet、statusUpdate、cleanupTaskState | 有序 TaskSet 消费共享 offers；Task ID 直接定位 TaskSet/Executor；终态清理索引 | 常驻 master 的全局宿主先推进状态，再按查询优先级/Stage ID 分配；完整 Attempt 身份索引当前任务及历史 |
| [Pool.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/Pool.scala)、[SchedulingAlgorithm.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/SchedulingAlgorithm.scala)：getSortedTaskSetQueue、FIFOSchedulingAlgorithm | priority 后按 Stage ID 排序；先序消费资源，不逐 Task 重建前序证明 | Query 接纳 ticket 为 priority；查询内按 Stage ID 排序。FifoTaskQueue 只保存优先级、TaskSet 摘要和诊断 |
| [TaskSetManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)：addPendingTask、dequeueTaskFromList、prepareLaunchingTask、handleSuccessfulTask、executorLost | pending 下标队列、Attempt 索引、成功计数；逐 Task 序列化失败终止 TaskSet，失败恢复、zombie 及迟到结果处理 | 无本地性需求时使用 pending 下标集合；在途下标与完成计数由原状态所有者维护；保留原失败分类及轮次/注册围栏 |
| [CoarseGrainedSchedulerBackend.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala)：makeOffers、launchTasks、StatusUpdate | 增量资源记账、事件及周期唤醒；资源传输与 TaskSet 策略分离 | Registry 保持共享容量权威，维护上报活跃身份与预留的并集；同一资源域每轮一次 offers 快照，预留再核对实时容量 |
| [DAGScheduler.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)：submitMissingTasks | 根据缺失分区集合生成任务；先序列化/广播公共 RDD 与计算函数，再为分区创建 Task；公共序列化失败则终止 Stage | 保留原缺失任务身份及集合查找；Master 用 Stage/计算变体 base 共享公共描述，Task 绑定独立分区值，细节归 [Task 协议](../reference/protocols/task.md)。保留完整 Worker 请求和独立接纳，不移植 Spark 广播对象或 JVM 闭包 |
| [TaskSetManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala)、[TaskSchedulerImplSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) | 连续无位置偏好 offers、本地性等待，以及 SPARK-45527 高优先级先分配、剩余资源交较低优先级 TaskSet | 本项目测试覆盖反向上下文挂接、反向 Stage 提交、容量耗尽与释放、去重记账及既有取消/重试/失联路径；不迁移 GPU 或本地性策略 |

Stage base 的失败/恢复边界另核对同一 commit 的 `DAGSchedulerSuite` 中 late / extremely late fetch failures、ignore late map task completions；这些用例要求迟到失败和完成不能越过当前 Stage Attempt。描述共享不改变 lemo 的原轮次、取消和注册围栏；仍未执行上游测试或验证万节点吞吐。

托管提交的能力复用另对照同一 commit 的 `CoarseGrainedSchedulerBackend.DriverEndpoint`：`RegisterExecutor` 把已注册 endpoint、资源和 ResourceProfile 存入 ExecutorData，`launchTasks` 使用该记录直接发送 LaunchTask，断连/移除撤销原 Executor；读取 `CoarseGrainedSchedulerBackendSuite` 的注册事件、extra resources from executor 及 StatusUpdate 归还断言。采用注册阶段建信息、派发复用的分工；lemo 继续由独立 Registry 核验固定 Task/Remote 能力，保留 incarnation/registration、提交确认、取消与未知预留围栏，独立客户端继续探测。未执行上游测试，不声称移植 Spark 全套 Executor 生命周期或验证万节点吞吐。

主查询流水线保留串行 TaskSet/Attempt 状态权威，采用独立生产、预算控制的就绪集合和异步发送。复核同一固定 commit 的 `TaskSetManager` 调度锁、`prepareLaunchingTask`、`DAGScheduler.submitMissingTasks`，以及 `TaskSetManagerSuite` 的 SPARK-13931（zombie 不重交）与 SPARK-19868（状态就绪后才通知）断言。另读取 [Outbox.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rpc/netty/Outbox.scala) 的 send/drainOutbox、异步连接、sendRpc 回调、stop/网络失败，以及 `NettyRpcEnvSuite` 的请求序列化、端点不存在和客户端超时测试。采用发送与回复等待分离、退出后拒绝新发送、失败交回状态所有者的语义；Spark Outbox 队列本身无此处的条目/字节预算，lemo 为共享 master 增加全局/Query/完整 Worker 注册关系预算，不移植 Netty/JVM 或宣称 Spark 有相同并行准备实现。未运行上游测试。预算与调度入口归 [master 设计](../design/master.md)。

`master_dispatch_pipeline` 使用1万个逻辑Worker、256个Task和32个受阻回执验证实际共享调度宿主；覆盖慢独立准备不预留、发送预算背压、其他Query继续推进、结果完整与资源回收；另检查条目/字节预算及取消中纯准备排空。真实 Coordinator 回调测试设置两路发送预算，验证阻塞发送、目标能力检查、能力拒绝及取消围栏。逻辑规模测试不代表1万台物理机器吞吐，候选构造与成员扫描仍需后续测量。

本次本机验证：`runs/test-runner/20261102T163429Z-c19b5bbc/report.json` 中 master_control 四组、master_dispatch_pipeline、scheduler_retry、network_cluster、consumption、pg_native_insert、pg_resident_aqe 及 module_boundaries 共11项通过，documentation为0错误/提示；network_concurrent_recovery 首次失败于夹具默认无关分支已先运行。并行准备不保证这种先后顺序，夹具现于预留消费者之前确认无关分支运行，再注入相同输出丢失；原2亿行工作量、60秒时限及独立分支不重跑断言保持。仅复验该修改场景，`runs/test-runner/20261102T163605Z-1ff67958/report.json` 通过，复用其余未改变路径证据。未运行上游测试、物理万节点或吞吐对比。

## 保留差异与失败边界

- lemo 在一个常驻 master 中管理多查询和共享 Worker；Query ticket 取代 Spark Driver 内的作业优先级，Registry 保持唯一容量权威。
- 不导入 JVM、Spark API、本地性、推测执行、Barrier、FAIR、动态分配或 master 重启恢复。
- 不改变 Worker 线协议、Attempt 预算、输出验收、固定输入、Stage 轮次、表发布及取消裁决。后台操作仍使用固定身份和有界池，所有查询统一使用显式独立准备回调及预算控制的生产流水线；独立结果读取最多2路，有状态确认串行。
- 派发未知及退休任务的终止未知仍保留预留；心跳活跃记录与预留去重。旧注册的状态、释放和选中输出不能作用于新代次。
- 调度线程事件唤醒并保留原周期兜底；尚未实现 Spark 的单 Executor 定向 offers。查询状态锁忙时跳过，不承诺该情形下严格 FIFO；选择临界区与诊断仍可能有本地文件操作。
- 失联输出检索、TaskSet 退役和 DAG 依赖推进仍有扫描，没有宣称整个控制面常数复杂度或无锁化。

## 已确认终止的容量归还

Q78 的三机记录暴露了旧心跳占用：TaskSetManager 已选中结果并调用 release，但 Registry 的 active_keys 仍包含上一次心跳中的 Attempt，导致槽位直到下次心跳才可用。固定参考仍是 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本次实际重新读取本地固定源码 `CoarseGrainedSchedulerBackend::DriverEndpoint.receive(StatusUpdate)` 的 `TaskState.isFinished`、`freeCores` 归还及 `makeOffers(executorId)`，以及 `TaskSchedulerImpl::statusUpdate/cleanupTaskState`、`TaskSchedulerImplSuite` 的 `failTask` 与终态失效测试。上游测试未执行。

采用终态驱动归还资源；本项目仍由 TaskSetManager 完成原验收/失败分类后，向 Registry 发独立 completed 回执，不把通知当作输出选中。Registry 保留普通 release 的未知终止规则；固定 Worker incarnation/registration 与完整 Attempt 去重。由于本项目额外合并 Worker 活动名单，需要 inventory 单调快照序号和短期终止屏蔽：较旧快照不覆盖新快照，inventory、完整状态读取及状态通知共享观察序号，只有终止确认之后的快照确认身份缺席后才删除屏蔽，不能被启动前为空的快照提前清掉，不累积永久终态历史。旧能力的零序号 inventory 继续保守核对。没有缩短心跳、变更租约或修改派发/恢复权威。

验证范围：cluster_registry 覆盖及时归还、重复/未知回执、在途与乱序心跳、注册替换及未知终止；master_control、scheduler_retry、network_cluster、network_lifecycle、cluster_service 与 membership_wire 覆盖原任务状态、取消/重试及真实协议交接，另做模块边界和文档检查。运行结果及同配置 Q78 实测以本次 runner/运行制品为准，尚未取得结果时不声明性能收益。

## 与 main 的统一

以 main `39be865` 为整合基线，保留其事件推进、独立准备/结果读取的有界并发及 `DispatchFence`。删除原逐 Task FIFO 前序列表和借用视图，两种资格判定不并存。Query 接纳 ticket、Stage ID 决定 TaskSet 资源供给顺序；同一控制轮次先处理各查询已有Attempt，再统一供给资源。完成事件等待 DAG 消费时，其他就绪 TaskSet 仍可参与接纳；失败与失联事件必须先交 DAG 处理。查询锁忙时仍跳过，不承诺这一情形的严格FIFO。

托管TaskSet保留去重 runnable 队列、独有回执邮箱和每任务一个截止索引。普通状态推进按Query最多256步；每TaskSet独立准备接纳及回执/状态步骤各最多64项，共用Query预算并轮转；接纳阶段按Stage ID消费该Query剩余预算。准备、派发、状态/结果读取和退休future先就绪再唤醒，只有控制线程应用当前Attempt的回复。无变化的主动通知任务不全量扫描，未收到通知仍走原超时路径；旧能力Worker和外部容量变化保留周期兜底。

调度统一要求独立准备回调，TaskSet 从未准备集合进入预算控制的就绪队列，不再保留预留后准备路径或其专属计数。纯结果读取仍为2项、有状态确认1项，只有具备对应发送额度的任务才能预留，不为排队任务提前占满Worker。允许暂时没有准备额度的高优先级Query让出未预留资源。`DispatchFence`在Coordinator终态锁下登记许可、锁外发送；取消先关闭入口再排空全部在途发送，重复取消也等待。释放本地额度不代表远端终止，未知占用仍保留。main的真实并发、退休、取消、迟到结果和稀疏事件测试继续保留。

此次重新读取固定Spark 4.0.1的 `SchedulingAlgorithm`、`Pool`、`TaskSchedulerImpl::resourceOffers/resourceOfferSingleTaskSet`、`TaskSetManager`，以及 `PoolSuite` 的FIFO测试、`TaskSchedulerImplSuite` 和 `TaskSetManagerSuite` 的资源不足、CPU限制和失效边界；原文及摘要在 `runs/taskset-integration/upstream/manifest.json`。采用先排序TaskSet、共享剩余资源数组、按资源逐次接纳的机制。Query有界异步准备及独立Registry为本项目保留差异，不能把准备额度等同Spark CPU资源，也没有移植Spark全部locality、barrier、ResourceProfile或推测执行。没有运行上游测试。

## 复杂度边界

令 R 为 pending Task 数、H 为查询见过的 Worker 实例数、K 为活跃 TaskSet 数、A 为保留 Attempt 数、B 为单 Worker 活跃与预留记录数，C 为等待新 inventory 确认缺席的终止屏蔽数。

- 删除每 Task 的完整候选副本，候选空间不再为 O(RH)。pending 有序下标与在途下标为 O(T)，历史和索引为 O(A)，查询 Worker 视图仍为 O(H)。每资源域一轮共享 O(W) offers，转换到查询视图时临时使用 O(W+H) 索引与候选。
- 查询按优先级排序，查询内 K 个 TaskSet 按 Stage ID 排序；pending 在容量耗尽或当前准备/管线额度用尽后停止尝试，不对所有等待任务重新发布候选。自定义放置或实时容量拒绝仍可能扫描 offers，不宣称每次分配最坏 O(1)。
- 注册表容量读取 O(1)；心跳以活跃身份去重，清理短期终止屏蔽，并遍历预留重建并集数量，平均 O(B+C)，空间 O(B+C)。预留/释放仍有成员及预留有序表查找，不是全路径 O(1)。
- Query 路由使用有序索引，O(log(Q+1)) 定位；当前 Attempt 和历史使用哈希索引，平均 O(1) 定位。状态转换、验收、输出失效另计。Q 为已挂接查询数。
- Stage 缺失任务筛选从 O(tm) 改为 O((t+m) log(m+1))，保留任务定义顺序与稀疏 Task ID。

## 验证边界

验证入口为 `python3 scripts/run_tests.py`。直接检查选择 master_control、cluster_registry；最终范围另包含 scheduler_retry、network_cluster、cluster_service 以及模块边界和文档检查。覆盖共享 FIFO、资源预留/释放、真实 Worker 交接、取消、退役、重试与输出失效；不因此证明大集群吞吐或其他 SQL/表格式能力。Linux 和三机运行使用 [显式远程入口](../testing/runner.md#显式跨机-taskset-验证) 单独取得证据：固定两台 Worker、低 CPU 配额及 fixture 的 15 秒准入时限，规模查询可因排队超时而失败，不能把失败场景写成吞吐成功样本。实际制品、通过/失败及回收结果以交付报告为准。

已有 Linux 与三机结果属于基线 `504f371` 上的调度变更及旧 TCP 传输制品，不能外推到与 gRPC main 的整合制品。整合保留 main 的注册期间 lost 状态围栏、Worker 生命周期及 gRPC 协议；整合范围检查中 master_control、cluster_registry、scheduler_retry、network_cluster、cluster_service、membership_wire、模块边界 7 项通过，runner 和文档检查通过；transport_rpc 在 60000 次串行调用阶段超过原 60 秒上限，隔离单项复验仍超时，原因未定，不能记为通过。该传输实现、接口及测试相对整合前 main 无改动；未延长超时或降低请求量。未重新验证物理多机及大批量吞吐，原远程失败记录继续保留。

统一到 main `39be865` 后的范围验证：`runs/test-runner/20261029T154540Z-45d9fac3/report.json` 主入口11/11通过（master_control、cluster_registry、scheduler_scale、scheduler_retry、network_cluster、cluster_service、network_lifecycle、consumption、pg_internal、membership_wire、module_boundaries）；documentation及runner通过，runner含33个契约用例。保留原数据量、故障和超时。该证据覆盖TaskSet FIFO与事件预算、并发准备/结果读取、派发取消、真实Worker重试/清理及PG内部表交接；没有重新执行物理跨机或万节点测试，transport_rpc此前超时仍需单独报告。

随后接入 main `54f7407` 的Shuffle存储实现，调度源码无新增差异；补验其分桶、输出布局、对象段读取及网络恢复交接。`runs/test-runner/20261029T154920Z-e3690488/report.json` 中 partition_rows、module_boundaries、transport_rpc、worker_local_plan、partitioned_output、shuffle_materialization、immutable_file、network_cluster共8/8通过，documentation通过。transport_rpc原60000次串行调用及原60秒期限保持，完整入口42.73秒通过，不据此判定此前其他制品超时的根因。上述11项调度整合检查中未受Shuffle增量影响的状态机/runner证据复用，不重跑同一范围；这是两批按最终变更交互选择的证据，不是最终制品全仓一次回归。没有新增物理集群验收或性能排名。


## 共享输出恢复夹具与验收

2026-11-02，在 `4978de32` 基线上定位此前两项恢复失败，根因均为测试夹具与共享异步调度合同不匹配，本次不修改生产 DAG、TaskSet 或输出权威：

- `network_concurrent_recovery` 直接向 Registry 注册 Worker，没有 WorkerRegistrationLoop 状态传输，却保留 inventory 的推送能力声明；调度器等待终态通知而非轮询，造成超时。夹具的 inventory reader 现与 RegisteredWorkers 一致，显式声明使用受支持的轮询路径。原故障删除、200000000 行慢兄弟分支、仅补算必要分支的断言和 60 秒期限均保持。
- `native_physical_reuse` 的 ExchangeRecoveryWorker 假定每次 status 都已有 submit 记录；同轮一个消费者 FetchFailed 后，其他已预留但尚未发送的 Attempt 也会进入取消/退出核对。替身 cancel 已记录取消身份，但 status 忽略该记录，直接 map::at，造成异常。现按替身已确认的取消围栏返回 cancelled，未知且未取消的身份仍报错；并给并发 submit/status/cancel 的容器加锁，跨线程故障标志与计数改为 atomic。保留一次共享生产任务补算、健康任务不重跑、迟到失败不得撤销替换输出、修复前/修复中取消及查询清理断言。

两项聚焦复验分别通过：`runs/test-runner/20261102T073845Z-7baa4cf4/report.json` 中 network_concurrent_recovery 5.53 秒，`runs/test-runner/20261102T073958Z-4658eed1/report.json` 中 native_physical_reuse 7.12 秒。前一报告中的 reuse 是定位过程失败，不能将整份报告记为通过；后续最终范围报告见交付说明。本机 Debug 结果不代表整仓、物理多机或 master 重启恢复通过。本次仅修正夹具，不构成新的上游恢复机制迁移。

同一验证中的 TaskSet 重试、内存网络状态、服务消费、typed 执行、PG 协议生命周期及物理 coalesce 组分别检查，不以它们通过替代上述恢复场景。`master_control` 的 scheduling_cycle 改为验证批量接纳接口和完整预留/选中/释放计数，不再把一次 poll 内多个合法 offer 轮次的内存地址相同当作产品契约；保留 1024 Task、256 Worker、原期限及逐 Task vector placement 拒绝检查。无容量检查保留 2000 个 pending Task，按每次拒绝都仍指向首个 pending Task 且不创建 Attempt 验证停止扫描，不再把自主控制线程的 offer 次数固定为调用者 poll 次数。
