# 多查询推进与全局任务调度

日期：2026-10-23。基线 `3b46712`；分支 `codex/global-task-scheduling`。

## 任务量扩展审查与兼容改进（2026-10-29）

审查基线 `1d39fa6`。范围是 master 的任务队列、TaskSet 推进、派发及完成处理；节点注册、心跳、成员容量和网络服务容量不在此项内。下方2026-10-23的记录是原全局调度实现的历史证据，其停测授权不适用于此项。

本节跨机调度计量对应合并前的CSP1制品；当前main已统一使用[gRPC](../reference/protocols/transport.md)，资源供给同时保留成员版本快照和任务批次/前序view。合并后的本地交互验证不替代新传输下的跨机吞吐或物理万节点验证，旧计时不能直接外推。

重新实际读取官方 Spark v4.0.1 的 `TaskSchedulerImpl.scala`（`resourceOffers`、`resourceOfferSingleTaskSet`、`addRunningTask`、`statusUpdate`）、`TaskSetManager.scala`（`addPendingTask`、`handleSuccessfulTask`、zombie 生命周期）、`TaskResultGetter.scala::enqueueSuccessfulTask`、`Pool.scala::getSortedTaskSetQueue`，以及 `TaskSchedulerImplSuite` 的资源供给/CPU限制/SPARK-37300重复终态、`TaskSetManagerSuite` 的zombie和FetchFailed边界、`PoolSuite` 的FIFO顺序测试。原文和SHA256在本checkout `runs/task-scheduling-scale/upstream/manifest.json`；未执行Spark自身测试，未检查其全部调度实现。

上游机制是按轮次共享资源offer、按序向TaskSet供给、使用任务索引路由状态、异步取得结果后串行裁决。无资源时保留pending任务；失败按当前任务集和Attempt处理，重复终态忽略，zombie不能重新接纳pending任务。cspark适配仍使用自有Query/Stage/Task/Attempt与注册身份，不引入JVM，不复制Spark wire或资源释放时机。

| 问题 | 已实现的兼容改进 | 保留限制或后续方案 |
|---|---|---|
| 每个就绪任务复制全部候选，前序资格反复扫描全部候选 | `ready_batch`一次发布本查询本轮的任务身份，同批FIFO项共享不可变候选视图，并预计算明确不可用注册；保留逐任务入口 | Query每轮共享一个SchedulingOfferBatch，接纳/释放/失联增量更新可用槽位索引；仍每轮发布全部pending身份，独立逐任务兼容入口不承诺批量共享 |
| 状态通知遍历全部查询和任务 | Query弱引用索引直接路由；TaskSet持有不可变分区ID索引，再核对当前Attempt、active/selected及注册身份 | 仍扫描该查询的TaskSet匹配Stage，仍由原状态所有者应用更新；不是完整事件驱动调度 |
| FIFO每次placement遍历前序任务 | 就绪项增加按原接纳顺序排列的派生索引，前序检查在当前项前停止；队头不再扫描后方积压任务 | 真实前序改为借用视图按需遍历，首个可运行前序即短路；旧列表hook保留兼容，未改Registry原子裁决 |
| 查询级准备、发送和验收串行 | 普通准备显式选择每查询最多2路，独立结果读取最多2路；原生/旧准备和结果确认各自保持串行 | 派发在短临界区登记许可，锁外同步发送；每查询发送2路、准备至发送回交管线4项；原生格式摘要仍在原生确认之后取得 |
| 单控制线程全量推进、无每轮预算 | 托管TaskSet使用去重待处理队列、异步回执邮箱、就绪索引和截止时间索引；Query每轮最多256任务步骤、TaskSet最多64并轮转 | 成员刷新与容量重试保留周期入口，旧Worker按原5ms状态读取节奏使用定时工作；批量失效和最终收集不是硬实时预算 |

批量更新保留原任务接纳顺序及ready_since；更新同一物理任务的Attempt不重新排到队尾，旧Attempt撤销不能删除新Attempt。共享视图不可随调用方修改；明确不可用的注册仍排除，新加入注册仍按既有规则可竞争。优先级与容量仍在原Registry锁下原子检查；没有新增容量或输出权威。通知索引只是定位辅助，旧轮次/旧Attempt/旧注册、重复和已完成通知仍由原核对路径拒绝，退役任务仍可接收确认终止所需的通知。

验证选择为 `master_control`、`cluster_registry`、`cluster_service`、`network_cluster`、`module_boundaries`、`documentation`；资源批次继续覆盖 `scheduler_retry` 的独立兼容调度入口。组件覆盖批量顺序、不可变视图、eligibility更新、重试及旧撤销、稀疏分区ID、多查询混合状态通知、重复/迟到/退休和失联边界；真实交接覆盖FIFO、共享预留、取消、重试、FetchFailed及输出选择。不涉及SQL算子/规划/wire变化，不追加无关算子或表格式回归。

改进前以原实现加队列计量的 `master_control` 通过：256任务/1024候选的单次发布为10667微秒，报告 `runs/test-runner/20261029T102334Z-0f3d0276/report.json`。新测试另有10000任务/10000候选的纯队列场景，只检验批量发布和队头派发，不是10000机器执行或稳定吞吐证明。单次计时不设置性能通过阈值。最终验证结果另在交付时列明，不能据本节的选择名单推断通过。

### 按控制轮次复用资源批次

资源批次适配继续依据上述固定Spark的`resourceOffers`共享资源数组、`resourceOfferSingleTaskSet`逐次扣减、`TaskSetManager::resourceOffer/dequeueTaskFromList`从pending集合选择工作及对应资源不足/轮换测试；没有执行上游测试或完整迁移其locality、ResourceProfile、barrier和推测执行。不同于Spark的应用级Driver，本项目批次归单个Query控制轮次所有，多个TaskSet共享，跨Query资源仍由原Registry负责。候选数组只构建一次，按可用下标有序集合保留原旋转选择顺序；接纳、结果释放、退役确认及失联更新派生索引，原循环继续应用Attempt状态。不做尚不能准备/发送任务的提前预留，不改变有状态回调的串行保证、取消围栏或未知占用；独立工作拆分见下节。

FIFO的`ready`仍拥有任务身份、order及等待起点；`ready_order`仅按order索引原条目，不拥有第二份资格。更新Attempt不改变order，成功派发/精确withdraw同时移除两个索引，close整体移除；因此能在当前项处停止检查后继，真实前序由Registry持锁按需遍历；旧`reserve_prioritized`列表hook保留兼容。不会缓存优先级裁决结果或因一次预留失败就删除候选；容量在检查与预留之间变化时，原账本依然原子裁决。逐任务vector/hook兼容入口保留，同一轮共享的offer不是容量权威。

完整周期基线用确定性同步Backend、真实TaskSchedulerQuery/TaskSet/FIFO/选中与释放路径：1024任务/256候选，4波容量，从TaskSet接纳至所有结果选中并释放，改进前单次65078微秒。首次fixture误把一次poll当作派发与终态均完成，失败保存在`runs/test-runner/20261029T103505Z-0c46d0e6/report.json`；修正fixture循环消费全部控制轮次后，原实现基线通过（`20261029T103538Z-845526b3`），没有先改实现获得基线。基线patch、日志在`runs/task-scheduling-scale/offer-batch/`。最终同场景继续断言本轮所有placement使用同一候选数组，拒绝退回逐任务vector分配，每个任务恰好接纳/选中/释放一次，另检查旋转/拒绝、空/满批次和同批释放再用。

此fixture不执行RPC、DuckDB计算、物理万节点或稳态吞吐；组件计时不代表常驻master端到端加速。真实异步交接由所选cluster_service等入口补充验证。资源批次本身不处理前序证明或派发围栏；前序按需遍历、派发许可、任务事件推进和独立回调并发分别见下节，不能把资源批次本身描述成完整offer驱动调度器。

### FIFO前序证明按需遍历

针对跨机控制面负载暴露的多Query前序列表重复构造，重新实际核对固定Spark v4.0.1的`TaskSchedulerImpl::resourceOffers/resourceOfferSingleTaskSet`、`Pool::getSortedTaskSetQueue`、`TaskSetManager::dequeueTaskFromList`及`PoolSuite`的FIFO Scheduler Test、`TaskSchedulerImplSuite`的多CPU/零资源供给测试。上游按排序TaskSet供给资源，资源不足不取任务，pending集合保留资格，没有为每次派发复制所有前序任务的做法；原文和SHA256沿用本节upstream清单。未运行上游测试，未检查或迁移其全部locality、barrier、ResourceProfile或失败归还行为。

本项目的跨Query FIFO与独立Registry原子预留没有一一对应的Spark接口。本次只把原前序集合改为借用的同步`SchedulingPredecessorView`，不改变优先级谓词或状态权威：FIFO先持有队列锁，固定当前Attempt、order及候选视图；Registry在同一容量锁下核对目标注册、已预留Attempt的幂等和容量，之后才调用view。目标已满不访问前序；遇到第一个当前可运行前序立即停止且拒绝后序，不预先分配/复制完整列表。此前序明确不可用时继续检查后续前序；全部排除才提交预留。没有缓存可运行性或基于旧资源快照提前放行。

view/check只在本次同步调用中借用身份及不可用注册引用，不保存引用、不执行I/O、不重入队列/账本。队列到Registry的锁顺序沿用原路径；遍历与最终预留之间不释放容量锁，槽位释放、drain/resume、成员更新仍不能插入裁决窗口。未知执行占用、取消撤销、Attempt精确匹配及ready_since/order保持。Registry仍接受旧vector接口并委托相同裁决；FIFO优先使用新view hook，仅旧hook的兼容账本继续物化列表，没有原子hook的兼容探测路径保持原行为。

确定性检查覆盖10000前序积压下首个有效项即停止、显式排除后继续检查后继、重试保留order、旧Attempt撤销不能删新Attempt、关闭前序查询后后序推进。真实Registry覆盖满目标不访问view、已有预留幂等、不可用注册及旧注册排除、原容量释放竞争；跨机仍以相同合成执行端、1024/10000任务、1/8查询各3轮比较，并把额外hook计量组单独记录。所有前序确实不可运行时仍可能遍历完整前缀及当前成员，不声称消除全部线性工作或已证明物理万节点容量。

验证选择master_control、cluster_registry、scheduler_scale及真实共享调度/取消/重试/消费交接；原生PG交接、模块边界和documentation补充相关约束。没有修改节点注册、心跳或Worker协议，不扩大对应专项。具体制品、前后数据、通过结果及未测范围由当次runner和计量附件给出。

### 按任务事件推进

固定上游另外实际读取Spark v4.0.1的`util/EventLoop.scala`的post、eventThread、stop和onError，`EventLoopSuite`的顺序、多线程投递、错误和停止测试；`CoarseGrainedSchedulerBackend`的StatusUpdate、ReviveOffers和周期revive，以及`DAGScheduler`的taskEnded、CompletionEvent分派和失败阶段延迟重提。原文与SHA256在`runs/task-scheduling-scale/event-progress/upstream/manifest.json`。与既有TaskSchedulerImpl任务索引、TaskResultGetter异步回交相结合，采用事件到达后由原状态所有者串行应用、非阻塞异步结果和定时重唤醒；没有运行Spark自身测试，也没有检查或迁移其全部RPC、资源画像或推测机制。

托管TaskSet分别维护pending下标、去重runnable队列和每任务最多一个截止索引。准备、发送、状态读取、验收及退休取消的future完成后，把固定下标和Attempt号投递到该TaskSet独有的共享邮箱，future先就绪再通知；后台线程不访问任务状态。状态通知先按现有完整身份和注册核对，再将任务入队。邮箱处理重核当前Attempt，旧TaskSet邮箱即使随回调存活也不能指向新轮次，迟到通知仍走原围栏。事件只唤醒，不授权输出选择或释放。

Query每轮最多处理256个任务步骤，每个TaskSet最多64个，保留循环起点；队列或回执未处理完时继续唤醒。容量占用、在途和选中计数是原任务状态的派生索引，随同一次串行转换更新，不再每轮遍历全部任务重算。新增pending任务及时登记FIFO资格，资格变化才刷新已有pending视图；本地occupied只影响当前资源批次，不改变前序资格。确认完成/退役释放和准备围栏释放会唤醒后续工作，FIFO资格与原资源账本原子裁决不变。

主动通知任务没有变化时仅在其截止时间再次入队；未完成future等待回执，不反复检查。没有收到终态通知也会触发原任务超时路径。旧能力Worker仍在next_status截止时间读取状态，WorkerBusy沿原next_submit时间重试；饱和工作池、串行结果确认/选择围栏忙时保留原Attempt并定时重试。取消和失联仍保留未知占用，退休任务等到回执、终态或既有截止边界再处理，不能靠超时假定远端已经终止。

此实现保留master原周期宿主用于Backend成员刷新、外部容量变化及取消检查，不声称完全没有周期工作。独立同步CLI继续使用相同任务转换的原扫描驱动。TaskSet接纳、失效批次、最终结果收集和清理可遍历相关任务；256/64是正常任务推进步骤预算，不是任意数据规模或阻塞存储下的延迟保证。Query失败只终止该查询，沿用本项目围栏，不复制Spark停止或资源归还的具体wire行为。

基线用512个已接收且主动通知能力开启的运行任务，50ms内无状态变化；原实现单次记录4020次取消检查，报告`runs/test-runner/20261029T105251Z-eeba2e50/report.json`。新增fixture先只加计量，基线patch与日志保留在`runs/task-scheduling-scale/event-progress/`，不混用此前队列发布数字。新实现统计实际任务推进步骤，检查无变化运行任务不进入全量任务扫描、单条终态只取一个结果、512项完成洪峰不丢失/重放，以及每轮预算。该短窗口是确定性后端的本机机制样本，不证明CPU/RSS容量、稳定吞吐或物理万节点。

所选最终集合为master_control、cluster_registry、scheduler_retry、cluster_service、network_cluster、network_lifecycle、consumption、module_boundaries和documentation。覆盖定时器唤醒、无槽位等待截止、通知缺失的超时且不提前释放、异步完成先后/异常、旧轮次延迟验收、退休/重复/失联、慢回调期间其他查询推进、真实FIFO/取消/重试及消费清理。源码范围不含SQL算子、表提交协议、节点服务或依赖变化，不追加无关SQL/表格式回归；源码、最终报告和未验证范围在交付记录中列明。

### 准备与结果读取的有界并发

以提交`3e89c25`为基线，实际重读Spark v4.0.1的`TaskResultGetter.scala::enqueueSuccessfulTask`（固定结果线程池、线程私有serializer、锁外反序列化/远端结果取得，完成后回交TaskScheduler），`TaskSchedulerImpl::statusUpdate/handleSuccessfulTask`和TaskSetManager成功/重复处理；新增阅读`TaskResultGetterSuite`的直接/间接结果、结果丢失重试与反序列化错误测试，并复核`TaskSchedulerImplSuite`的SPARK-37300重复终态测试。固定源码在既有`runs/task-scheduling-scale/upstream/`，新增测试原文及SHA256在`callback-concurrency/upstream/manifest.json`。未运行Spark自身测试；本项目不引入JVM线程池或复制Spark core归还时机，原生表写prepare/confirm没有一一对应的Spark回调，按既有格式权威保守保留。

`concurrent_preparation`是显式选择标记：Coordinator只有不调用原生写入prepare、不产生远端publication的任务才允许并发，能力缓存仍用原mutex；这些任务的能力检查、请求私有准备与codec快照每Query最多2项在途。没有标记或标记为false时保留query串行准备，并等待已开始的独立准备退出后才进入有状态准备；不直接去掉原busy围栏。原生回调及publication URI集合仍在原准备路径中，不把外部回调假定为线程安全。

结果拆成成对的`read_result`和`confirm_result`；只有一方会在创建查询时被拒绝。前者校验身份、布局、对象键，普通不可变输出的摘要RPC最多每Query2项在途；回交后才由原串行验收工作调用confirm。后者重核候选、执行原生回执/远端publication确认、构造原PreparedTaskResult，仍每Query最多1项，最终选择继续由原控制线程在取消和注册围栏下执行。读取成功的摘要只在当前Attempt私有状态中保存，不能直接发布或选中。等待确认/选择时复用同一读取结果，不重复请求摘要。

不透明原生写入保留先confirm再访问摘要的原顺序；publication摘要仍来自原确认回调，纯阶段不额外读取Worker摘要。prepare与confirm各自的串行保证保持，二者之间不新增总锁。现有`prepare_result`兼容回调仍按原串行完整路径执行；独立同步CLI按读取、确认、选择顺序调用同一管线，不获得后台并发。Worker wire、RPC次数语义、注册与资源权威不变，共享8/4线程池与队列容量不变，也不承诺线程池饱和时的硬公平或时延上界。

准备额度按已接纳且尚未回交的工作计算，结果读取额度按已提交且尚未回交的future计算，均由控制线程按完整Attempt核销；额度不是Worker容量预留。读取/准备退出只归还该query的工作额度，不能据此释放未知远端任务。新增future接入现有邮箱、deadline、失联、退休及detach等待路径；旧轮次和取消后的纯读取回复不能再进入确认或选择。格式自身已经开始的确认仍遵循其原副作用及未知结果边界，不宣称取消回滚。

新增确定性门闩验证准备2路、结果读取2路和确认1路，并在三个阶段阻塞时分别要求另一个Query完成；没有用耗时阈值冒充吞吐收益。兼容/显式有状态准备验证同query不重叠；另外覆盖纯读取异常、部分回调拒绝、取消中读回交、旧轮次读未结束而新轮次完成且不确认旧候选。旧有迟到验收、FetchFailed、通知洪峰、超时和输出选择测试继续保留。

最终所选集合为master_control、cluster_registry、scheduler_retry、cluster_service、network_cluster、network_lifecycle、consumption、pg_internal、module_boundaries和documentation。pg_internal补充常驻PG到真实Worker的内部表INSERT、回执、取消与未知提交确认；不扩大为SQL全量或表格式全量回归。Hudi分布式原生写入回调源码仅用于核对保守顺序，未执行其真实表格式专项，不能把合成门闩验证外推为所有原生连接器的并发能力。

### 派发许可与取消排空

以`e3a1eea`为基线，实际复核上述固定Spark v4.0.1的`CoarseGrainedSchedulerBackend::launchTasks`、DriverEndpoint的KillTask/StatusUpdate及`killTask`，以及`TaskSchedulerImpl::killAllTaskAttempts`和`TaskSchedulerImplSuite`同名取消测试。源码仍在上述两个upstream目录及其SHA256清单。Spark向ExecutorEndpoint投递LaunchTask，不在调度临界区等待执行器确认；取消停止TaskSet后续接纳，资源按状态回交处理。本项目保留同步RPC及原资源权威，用本地在途许可适配，未迁移Spark RPC/mailbox实现、未运行上游测试。

`DispatchFence`使用Coordinator原终态mutex，仅管理派发入口及已接纳发送的生命周期。发送在短临界区核对取消并登记许可，随后锁外执行，正常、WorkerBusy、网络异常及其他异常均通过RAII退出许可。取消仍在同一终态锁下裁决，先设置取消并关闭派发入口，再释放锁等待全部已接纳动作退出。并发或重复取消也必须等待；关闭后尚在共享池队列中的动作不能开始RPC。锁外等待允许其他终态检查取得锁，取消后的结果仍由原选择/发布检查拒绝；不把许可当作第二份查询终态。

每个托管Query最多2个发送future、4个已接纳但尚未确认发送的任务（含准备及等待发送），由原控制线程按Attempt核销，避免一个慢查询排满共享池或无界预留。原准备2路/有状态串行限制继续独立生效。WorkerBusy沿原Attempt和截止时间重试；丢失发送回复仍最多重发同一Attempt一次，每次发送均重新经过入口检查，取消可以阻止第二次发送。额度不拥有远端槽位，发送退出、超时和取消都不能据此释放未知占用；确认终止、关闭或注册失效仍走原账本路径。detach继续等待所有回调，再关闭Worker查询和销毁输出。

成功发布和失败后的取消仍返回terminal。表输出已交接但原生提交尚未开始时，`before_table_commit`仍只允许QueryService阻止随后提交，不改写已成功交接的执行结果；QueryService原cancellation_checks等待保持。取消等待最多受已开始同步调用及其既有超时约束，不承诺瞬时取消或所有查询的硬公平。

新增master_control验证两次发送并行且不持有终态锁、两个取消调用均排空、关闭后拒绝新发送、异常退出不泄漏许可；真实TaskScheduler路径验证丢失回复保持Attempt身份、取消阻止重发及不释放未知预留。另用真实Coordinator/NetworkServer同步RPC门闩，12个源任务只允许2次发送、最多4项管线预留，阻塞期间同一调度宿主的另一Query完成，取消后不启动排队发送。门闩只存在于测试服务。network_cluster的真实Worker补充丢弃提交回复后重复同Attempt仅执行一次、关闭清理、成功和失败终态不被迟到取消覆盖。

验证选择为master_control、cluster_registry、scheduler_retry、cluster_service、network_cluster、network_lifecycle、consumption、pg_internal、module_boundaries和documentation；覆盖共享调度、取消/重试/退役、真实Worker去重与PG原生提交前取消。未改变Worker协议、节点机制或表格式提交机制，不扩展对应全量专项；未执行物理万节点、跨机吞吐或长时间压力验证，最终结果以交付报告为准。

## 授权与交付边界

以 Spark 4.0.1 为固定源码参考，实现多查询推进和 master 全局 TaskScheduler，保留 Registry、FIFO、Stage/Attempt 围栏、取消/发布及失败恢复。不扩展 AQE、Shuffle 数据协议、SQL 或表能力；不 push。

用户随后明确要求“**不用跑全部测试，只要写代码就行**”。此后停止启动构建与测试，只继续编码、源码核对和文档同步。本批按代码交付收口，最终制品未编译、未测试；不能把前段聚焦证据外推为最终验收。

## Spark 源码对照

固定来源为 [Apache Spark v4.0.1](https://github.com/apache/spark/tree/v4.0.1/core/src/main/scala/org/apache/spark)，通过官方原始源码核对：

| Spark 文件/入口 | 采用的机制 | cspark 对应与适配 |
|---|---|---|
| util/EventLoop.scala：eventThread、post、onReceive | 串行应用事件，阻塞操作交其他线程 | 全局控制线程应用任务状态；查询 DAG 使用提交/事件入口，查询级状态锁忙时跳过 |
| scheduler/DAGScheduler.scala：eventProcessLoop、taskEnded | 完成和失败经事件推进阶段 | 保留查询自己的 DAG、固定来源、恢复和输出管理；TaskSet/失联事件按交接批次进入查询邮箱 |
| scheduler/TaskSchedulerImpl.scala：submitTasks、statusUpdate、handleSuccessfulTask | 统一活跃任务集、登记就绪资格、接收异步结果 | 常驻 master 一个 TaskSchedulerImpl；TaskSchedulerQuery 隔离查询身份、历史、回调及邮箱，接纳 TaskSet 时登记就绪 |
| scheduler/Pool.scala：getSortedTaskSetQueue | 就绪任务集竞争资源 | 沿用既有 FifoTaskQueue 与 Registry 原子优先级预留，不重新实现第二份容量账本，不新增 FAIR |
| scheduler/TaskResultGetter.scala：enqueueSuccessfulTask | 结果读取/解码在独立线程池，返回调度器再选择 | 异步核验布局、摘要和原生回执；候选回复不能直接修改选中状态，选择重核注册代次与取消围栏 |
| scheduler/TaskSetManager.scala：handleFailedTask、isZombie、maybeFinishTaskSet | FetchFailed 退役任务集，迟到结果不再完成旧轮次 | 保留现有轮次及单调 Attempt；等待旧异步操作退出后取消/核对，不把旧回复交给新 Attempt |
| scheduler/cluster/CoarseGrainedSchedulerBackend.scala：makeOffers、launchTasks | 资源供给、任务传输与调度策略分开 | 保留 Worker RPC 和 Registry 成员权威；异步闭包固定 endpoint/incarnation，不读取可变节点列表 |

这是机制与职责的移植适配，不是 Scala 源码逐行翻译，也不宣称完整 Spark 调度或协议兼容。cspark 继续使用现有拉取式状态 RPC；查询身份、持久轮次、内部表提交及固定读取引用保持自身契约。

## 已实现

- DAG 分离 submit_ready / handle_events；独立 CLI 同步驱动复用同一组状态转换。准备切片已提交 `a46a53e`。
- QueryService 创建一个全局 TaskSchedulerImpl，控制线程统一推进所有托管查询上下文；调用者 poll 仅取回事件。独立 CLI 和手动恢复保留 TaskSchedulerQuery 同步路径。
- TaskSet 接纳即登记 FIFO 就绪资格，后续上下文遍历顺序不覆盖接纳顺序；Registry 仍是容量与注册关系权威。
- 通信池 8 线程、结果池 4 线程，各 256 个待执行工作上限；饱和时不阻塞控制线程。Attempt 准备、提交、状态、取消及退役核对交通信池；结果验收及可选诊断交结果池。
- 异步工作只交回固定身份的回复；选择由调度状态所有者在当前轮次、注册和取消围栏内完成。选择围栏忙时保留同一候选，控制线程不等待另一个任务的慢派发。
- 每查询准备及结果验收各至多一个回调在途，保持原生写入回调的查询内串行语义；不同查询独立推进。
- 查询调用上下文最多 64 个，另保留 64 个排队项、1024 个登记查询；调用上下文负责规划、DAG 事件消费、最终结果/表交付，并非各自的任务派发循环。
- 取消裁决等待不持有 QueryService 登记锁；内部表 publication 接纳前等待已开始的取消裁决，进入 publication 后不宣称回滚。
- 完成和失联按批次交接，避免后续失联越过未交接完成。已在运行的消费者通过 FetchFailed 表明还需要丢失输入，不因上游失联就无条件启动补算。
- 结束或初始化失败时 detach，等待本查询后台操作退出后再销毁回调所有者和输出；超时/未知关闭不冒充确认终止，不释放未知预留。

代码归属保持 master 内部；新增 `include/cspark/master/async_work.hpp`。没有改变 Worker 线协议、恢复文件格式、SQL 或表语义。

## 开发证据与未验证范围

用户停止测试之前：

- 首个 DAG 入口切片：Debug 构建、master_control 1/1、模块边界检查通过。
- 早期共享调度制品：真实 cluster_service 通过（19.25 秒），新增前两个编译门闩均保持关闭时第三查询完成，包含 FIFO、真实 Worker 进程死亡/注册替换、重试和取消原有检查。
- 后续 master_control 聚焦通过（3.99 秒）：慢准备/提交/状态/验收期间第三查询完成；取消后的延迟回复；托管模式 DAG 分支、FetchFailed、并发消费者失效、Worker 丢失及无需补算；退役/重试/非法结果；旧结果验收延迟跨 Stage 新轮次不被选中。
- 开发迭代曾失败：异步 fixture 的输出文件名不符合持久选择契约；同步 fixture 假定单次 poll 同时派发所有任务；并发消费者门闩和 ExecutorLost 空事件驱动需要适应异步顺序。另修正了运行中消费者上游丢失时过早启动补算的行为。以上失败不改写成首次全绿。

用户停止测试之后，仅源码核对补充了 Coordinator 构造/销毁回调围栏、旧退役异步操作的生命周期保留、重复查询挂接拒绝及非阻塞结果选择取消围栏。这些末端改动未重新编译或执行测试；未运行完整主回归、独立元信息回归、Linux 或物理多机测试。旧主分支的 68/68 和 2/2 不覆盖本批。

工作池与查询接纳有界不等于 CPU/RSS 硬隔离或饱和负载下的最大等待保证。持久选择的临界发布与日志仍有本地文件操作，未完成控制线程磁盘延迟或容量性能评估。依赖固定安装只读复用，扩展复制至本 worktree；build、runs 独立。源码获取的终端 HTTPS 连接重置后，改用官方浏览工具核对固定版本。
