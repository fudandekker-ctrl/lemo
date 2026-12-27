# 集群成员、资源与生命周期接口

内部网络使用 `Cluster` / `Worker` 类型化 gRPC 方法；结构定义见构建时组装的 `transport.proto` 和 `values.proto`。不使用 LEMO_CLUSTER、命令号或嵌套引号信封。通用资源和超时见[transport](transport.md)。

开发阶段所有组件统一构建并重启，不维护跨版本混部路径。Worker 声明该构建支持的 Task 和 Remote 能力。版本总览及 Region 的内部计算校验见[Task 协议](task.md#协议对象和版本)。

## 成员与通知

| 方法 | 请求/响应要点 |
|---|---|
| Cluster.RegisterWorker | worker_id、incarnation、endpoint；返回 registration、lease_ms |
| Cluster.Heartbeat / HeartbeatReport | 三重身份；Report 另带结构化 WorkerInventory，返回 accepted/reregister |
| Cluster.TaskStatusUpdates | 三重身份及最多 64 个 sequence/TaskIdentity/state 通知，返回 accepted |
| Cluster.DrainWorker / Members | 排空策略与只读成员/预算/占用列表 |
| Worker.Inventory / Capacity | incarnation；返回身份、能力、预算、活动 Attempt 或容量计数 |
| Worker.Resources / ConfigureResources | incarnation；配置更新另带 expected_revision、request_id、结构化配置 |
| Worker.CloseQuery / CancelTask | incarnation 与 Query/完整 TaskIdentity；关闭登记后快速返回 draining；后台回收确认后才返回 closed，取消可返回 terminal |

`broadcast_metadata_protocol` 缺省0，同 incarnation 内固定；仅在精确注册已安装且定义引用能力可用时向调度开放。该能力扩展 SubmitDefinitionTask 的元信息引用，见 [Broadcast 元信息](task.md#broadcast-公共输入元信息复用)。

`Worker.SubmitDefinitionTask` 是可选的 Stage 公共计算定义提交协议。Inventory 的 `task_definition_protocol` 缺省0，原始能力在同 incarnation 内固定；Registry 仅在 Worker 报告安装了精确当前 registration 后向调度视图开放该能力。直接登记、未安装注册或关闭优化继续完整 SubmitTask。定义引用、同身份完整回退和额度/恢复合同见 [Task 定义复用](task.md#worker-公共计算定义复用)，驻留确认不等于 Task 接纳或终止确认。

### 能力准入的检查层次

成员固定兼容性以当前 Registry 源码为准。Backend 和客户端的整合范围及运行证据见[迁移记录](../../work-items/grpc-transport.md)。

| 检查 | 当前源码与合同 |
|---|---|
| 成员固定兼容性 | [registry.cpp](../../../modules/cluster/membership/src/registry.cpp) 的 `compatible` 要求 worker_id 匹配、DuckDB v2.0.0、Hash 语义为 `duckdb_hash_2_0_0`，Task 协议精确匹配 `current_task_protocol`，Remote 接受 10 或 12–15。注册、Task 结果、公共定义、广播元信息和结果归档协议各自最多为 1 |
| 同 incarnation 能力稳定 | `require_same_capabilities` 核对重启证据及注册、Task、Remote、扫描准备、Task 结果、公共定义、广播元信息、结果归档、结果租约和状态通知能力。`resource_update` 单独检查资源版本不得倒退，槽位、线程、内存或资源配置变化须推进版本 |
| inventory 值与缺省 | [worker_wire.cpp](../../../modules/cluster/protocol_wire/src/worker_wire.cpp) 转换类型化 WorkerInventory；未声明的 result_lease_protocol/task_status_protocol 为 0。Task/Remote 号不推导这两项能力 |
| 游标结果能力 | [coordinator.cpp](../../../modules/query/runtime/master/src/query/coordinator.cpp) 的 validate_worker 只在 remote_result 模式要求结果保留协议精确为 2，直接消费 Registry 已核验、随 SchedulingWorker/SchedulingNode 交付的同 incarnation/registration 能力；0 或其他值明确拒绝，不从 Task/Remote 号推导支持。派发不再同步查询 Inventory，也不维护 Query 私有能力缓存 |
| 准备顺序 | 主查询先并发生成与 Worker 无关的不可变快照，再在发送额度内取得 offer/预留、绑定 Attempt/registration；发送池执行 validate_worker 及异步 Submit。调度调用者必须显式提供独立准备回调，不支持预留后的有状态准备入口。目标能力拒绝不构成全查询派发前预检 |

[当前 Worker](../../../modules/cluster/worker/src/server.cpp) 上报 `remote_protocol=15`。注册能力与[Remote 文本版本](task.md#remote-输入与结果)分别判断。例如，仅增加 `scan_keys` 时文本可写成 Remote11，注册不接受 `remote_protocol=11`。扫描准备由 `scan_preparation_protocol=1` 单独声明。[提交客户端](../../../modules/cluster/worker/src/client.cpp) 在缺少该能力时省略 `scan_keys`，对共享读取、分段文件和原生 Shuffle 格式则分别要求 Remote 至少为 12、13、14。

托管 Backend 的异步提交复用 Registry 注册时核验并随成员快照交付的 Task 能力，按固定 endpoint/incarnation/registration 及请求 registration 核对后按协商能力使用完整 SubmitTask 或定义提交，不为每个 Task 或同一 Attempt 的重发追加 Inventory。未知或不足的已注册能力在发送前拒绝；只有 Backend 可调用该内部入口，不向独立客户端提供跳过探测开关。TaskScheduler 仍复核有效成员并取得原 DispatchFence，Worker 仍核验 incarnation、当前 registration 和完整请求；本地能力信息不授权跨注册代提交或释放未知预留。没有 registration 的嵌入式 Backend，以及直接使用 `NetworkClient::submit_async` 的调用者，继续原 Inventory 探测路径。结果租约能力也由成员快照交付；Coordinator 已移除原 256 项缓存及派发期 Inventory 探测。

结果保留不足抛 WorkerCapabilityError，QueryService 映射为0A000；这是查询准备失败，不能靠普通 Attempt 重试循环假装取得该能力。原注册/取消和未知占用规则仍适用。此查询可能已在别的 Worker 执行工作，失败退出须继续清理；transport 不替调用方自动重放或协商降级。

已阅读 consumption_test.cpp 的 capability_rejection 场景：旧能力 Worker 的游标查询失败且未向该 Worker Submit，随后独立的旧交付入口仍可使用它。此场景不证明整个混合能力集群可自动避让。[registry_test.cpp](../../../modules/query/runtime/master/tests/registry_test.cpp) 包含旧 inventory 能力缺省及状态能力解码断言；执行证据按迁移记录对应制品解释，未验证跨版本滚动部署。

### 注册与资源围栏

注册首先反向核验 endpoint 上的 incarnation、稳定身份及 inventory，并发核验最多两项，超额 RESOURCE_EXHAUSTED / WorkerBusy。相同活跃身份/实例/地址重发返回原 registration，不续租或重复反向核验；后续已确认上报才能确认当前资源更新围栏。较早的在途核验不能覆盖新注册代。

Report 在成员锁内核对当前代次、能力、单调资源版本和预算后安装快照并续租，不反向访问 Worker。未知、失联或替换关系返回 reregister，非法 inventory 不续租。普通 Heartbeat 保留显式反向核对语义，不作为规模路径。内部节点与工具使用匹配构建，不降级到旧信封。

[ClusterRegistry](../../../modules/cluster/membership/src/registry.cpp) 先排除过期的 inventory 快照。对同一实例的新快照，资源版本不能倒退。槽位、线程数、内存或完整配置发生变化时，版本必须严格递增。Worker 更新请求按预期版本加一，Master 收到的相邻两份上报可以跨过中间版本。拒绝变更时保留原容量和预留，参见[成员账本断言](../../../modules/cluster/membership/tests/registry_contract_test.cpp)。

[资源控制器](../../../modules/cluster/worker/src/resource_configuration.cpp)在 `applied` 或成功恢复旧配置的 `failed` 状态报告 `resource_ready=true`。`applying`、`draining` 和 `unavailable` 均报告 false。[成员状态判定](../../../modules/cluster/membership/src/registry.cpp)优先检查管理排空，再检查注册准备，最后按资源就绪状态选择 `alive` 或 `updating`。只有 `alive` 成员可新增预留。槽位缩减不会移除仍在使用的预留。

[注册循环](../../../modules/cluster/worker/src/registration.cpp)在本地保存上报时的版本和更新请求 ID。收到有效确认后，Worker 只在 registration 仍匹配时推进确认状态。线程调整等待对应请求的上报得到确认，此时上报的仍可为旧版本。新版本生效后须由后续上报确认。单次提交的 [RSS 检查](../../design/worker.md#worker-process-memory-admission)独立于资源版本和成员状态。

### 注册准备能力

WorkerInventory 新增 registration_protocol、installed_registration、registration_ready、retiring_attempts。托管 Worker 声明协议 1；未声明的旧能力及显式无注册循环 fixture 为 0，保留原准入语义，不据此声称具备重入清理保证。能力在 incarnation 内固定。协议 1 注册后必须报告已安装当前 registration 且 ready、retiring_attempts=0 才能进入可派发状态；否则为 reconciling，心跳正常续租。draining/updating 与该准备门禁分别维护，drain/resume 不可绕过准备。

Inventory 可附带 `root_lock_identity`、`previous_incarnation`、`boot_sequence_id` 和 `boot_generation`。Registry 只用经反向 Inventory 核对的证据确认旧查询退出。对带代次的派发记录，要求持久 Worker ID、锁身份、启动序列标识匹配，实例 ID 不同，且代次严格更高。缺失代次的旧派发记录仍可核对直接前任。未取得有效证据时沿用 CloseQuery。

接入 Catalog 时 Worker 从 Master 的 ResultCatalog 取得端点并核对结果根。先绑定固定公布地址，再由 Catalog 按角色、地址及上一代 CAS 接管日志。Worker 在读者和执行线程退出前独占一个不监听的回环 TCP 端口。仅同一系统启动和网络命名空间内成功重绑该端口才可沿用旧序列并递增代次。端口冲突拒绝接管，缺少证据不得凭相同 ID、地址或心跳超时解除旧读取保护。

协议 1 要求非零 snapshot_sequence。准备报告遵守 inventory snapshot_sequence，旧观察不覆盖当前状态；registration_ready 必须有非空 installed_registration 且 retiring_attempts=0。token 与 Registry 当前关系不符时不开放容量。普通 Heartbeat 的反向 inventory 核对保留同一门禁。Worker 本地注册请求序号不新增 wire 字段：单在途注册 future 保存其请求序号，安装时由本地 Worker 核验；请求超时后重试仍由原注册幂等合同处理。

清理及回收的状态权威见[master](../../design/master.md#large-cluster-architecture)和[Worker](../../design/worker.md#registration-reentry)。本协议不授权接管旧任务、撤销独立结果租约或回收表提交证据。

### Task status updates

Worker 每 Attempt 最多保留一个待确认的最新状态，sequence 非零且单调；旧确认不能删掉更新状态。失败重发通知，不重执行 Task；通知仅为观察，终态后通过 Worker.TaskStatus 取得完整结果并进入原校验/选择。状态通知不续成员租约；调度邮箱还核对派发的 Attempt、Worker 身份与序号，终态不得回退。退休任务的迟到成功只确认终止，不选择输出。无通知或取消未确认不提前释放资源。

TaskSetManager 确认成功、失败、取消或退休 Attempt 已终止后，通过 `SchedulingHooks.completed` 归还 Registry 中该完整身份的预留及旧活动占用；普通 `release` 仍只撤销预留，不证明远端终止。重复完成、未知 Attempt 和旧注册回执不能释放其他资源。输出验收、选中与成员租约不由这个资源回执决定。

<a id="task-attempt-failure"></a>
### Task/Attempt 状态与失败事实

`Worker.FetchTaskResult(TaskRequest)` 是成功元信息的一次性交接接口，返回 result、按输出顺序对应的 SHA256、observation_sequence；仅成功回复或无载荷的 use_legacy 标记合法。新能力 `WorkerInventory.task_result_protocol=1` 在 incarnation 内固定，缺省 0 保留原两步读取；沿既有注册/inventory 快照交付至 SchedulingWorker，不追加逐 Task 探测。取消、退役、额度及大响应回退由[master 结果交接合同](../../design/master.md#task-成功元信息一次性交接)维护；原 TaskStatus/OutputMetadata 和失败模型保留。

Worker.TaskStatus 的 RemoteStatus 只在失败态携带 TaskFailure，取消原因与成功 ResultManifest 独立；已移除旧 detail/failed_input 平铺字段，不保留并行失败模型。同步与 callback 客户端共用 protobuf 转换与组合校验，当前内部节点和工具须使用匹配构建。纯 C++ 消费者也须遵守以下合同：

| state | 唯一允许的终态载荷 |
|---|---|
| queued / running | 无 result、failure 或 cancellation_reason |
| succeeded | 必须有 result；无 failure 或 cancellation_reason |
| failed | Execution 类别的 failure；无 result 或 cancellation_reason |
| fetch_failed | Fetch 类别的 failure，必须有原 input 索引；无 result 或 cancellation_reason |
| lost | Infrastructure 类别的 failure；无 result 或 cancellation_reason |
| cancelled | 可有 cancellation_reason；无 result 或 failure |

TaskFailure 保存类别及原始 message。只有 Fetch 可携带 input，索引须小于协议输入上限并由 master 对本 Task 输入域再次校验；只有 Execution 可携带 EngineDiagnostic。后者保留 engine、version、Prepare/Pending/Execute/Fetch 阶段及可选数值 code，不将缺失值补成零，不按消息推断类型。未知类别/阶段、失败态缺少对象、类别与 state 矛盾或结果/失败/取消载荷混用均拒绝。引擎码是带引擎和版本域的诊断，不是通用 Task 类别或 retryable 标志。

TaskRuntime 在原 Worker 状态锁内裁决失败与先行取消，完整对象跟随回执、日志和 TaskStatus；状态通知仍只携带观察序号、身份和 state。master 保留失败事实用于 Attempt 历史/日志与失败事件，重试、预算及上游修复继续由既有调度规则决定。此接口不承诺 Query/PG SQLSTATE 或业务表恢复语义。

<a id="inventory-observation-order"></a>
Worker 在生成 inventory、读取 TaskStatus 和产生状态通知的同一锁内分配 incarnation 内共享的单调观察序号；分别通过 `snapshot_sequence`、`observation_sequence` 和通知 `sequence` 携带；它与资源配置版本独立，protobuf 字段缺省 0 表示旧能力，旧文本格式 v1–v5 的读取仅保留给显式协议 fixture；Worker inventory 生成、RPC 和心跳使用 typed 值，不再提供文本生成接口。Registry 先核对身份、注册关系及 incarnation 内不变的能力，再忽略已安装序号及更早的活动/预算快照；合法的旧快照只续租，不因携带旧资源版本而报错，也不修改容量、就绪状态、活动身份或预留。只有较新观察才检查资源版本单调性并应用资源变化；较新观察中的配置回退或未升级版本的容量变化仍拒绝。主动 HeartbeatReport 与反向 Heartbeat 遵守同一顺序。已确认终止的身份暂时屏蔽在途快照中的旧活动记录；只有观察序号严格大于终止确认、且已不含它的快照才能删除屏蔽记录；任务启动前为空的迟到快照不能删除保护，之后乱序旧快照也不能将其复活。记录随成员失联/替换清除，不永久保留完成历史。inventory 或终止确认序号为 0 的旧能力保留原心跳核对占用的保守行为。

`WorkerInventory.result_root_sha256` 对 `catalog-v1`、Catalog 地址和结果根用换行连接后计算摘要。注册时反向验证、心跳及报告均须与 Master 一致，缺失不能匹配远端根。摘要不校验后端网络端点或访问权限。

WorkerInventory 包含 worker_id、DuckDB/Task/Remote/hash 语义能力、slots/threads/memory、活动 Attempt、resource_revision/resource_ready/resource_config、结果租约和状态通知能力。匹配构建采用 DuckDB 2.0.0 的 Hash 语义；Task 和 Remote 的能力上限见[版本总览](task.md#协议对象和版本)。消息版本不是调度或存储权威。

Members 的 occupied 是最近已接纳 inventory 中的活动 Attempt 与 master 预留的去重并集，扣除已确认终止身份的旧活动记录。查询关闭确认可以先移除预留，未确认终止的活动快照随后由心跳更新；查询注册表为空不保证同一时刻的 occupied 已为零。单独的终态通知不替代完整验收或授权清空其他活动身份。状态通知的批量、序号、状态值和 Query 身份由共享值校验检查；RPC 不通过生成旧文本信封来校验。

资源配置 mode 仅支持 shared，slots 1..64，threads/memory 正数；旧 fixed 明确拒绝。在线更新保持 incarnation/registration，不清空未知预留；版本必须单调，更新中停止新预留，缩容可暂时保留超额真实占用。配置回执和恢复仍由 Worker 资源所有者管理。

## 大规模成员生命周期

本节维护成员生命周期接口与数值限制；组件分工、扩展机制及已知问题见[大规模组群架构](../../design/master.md#large-cluster-architecture)。

成员总记录上限 65536，包含尚未回收或显式排空的失联身份。到期索引每身份一项，普通续租不积累历史项；失联立即围栏旧代、撤销地址/注册索引并清除该代账本。普通 lost 再保留 max(2×lease_ms,60000ms) 后回收；draining 策略保留至 resume。新身份可复用失联 endpoint，但旧 token 不复活；满时拒绝，不驱逐活跃或排空身份。

关闭未知的查询继续保留预留。上报成员的关闭核对由两个固定后台线程执行，每 Worker 最多一项在途；每轮一个查询，未知时至少间隔一秒并在待关闭集合轮转；确认关闭后立即推进下一项，避免已关闭查询积压阻塞容量回收。旧代关闭确认不能释放新账本。

调度版本快照仅表达身份、容量和可调度状态；draining/updating 仍可能拥有有效输出。普通心跳不改变视图版本。输出选择、未知终止及预留权威不变。

## Worker 输入下载准入

Shuffle 的数据与失败行为见[功能契约](../../design/execution/shuffle.md#shuffle-functional-contract)，选中块绑定、存储、传输及代码风险见[Shuffle 架构](../../design/execution/shuffle.md#shuffle-architecture)；本节维护具体输入准入配置。

广播先按 `(query,id,version)` 统一共享，再选择 payload 内存/磁盘驻留。内存使用 `LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES` 的 Worker 全局预算，磁盘默认 256 MiB，由 `LEMO_WORKER_BROADCAST_CACHE_BYTES` 调整，0 关闭广播磁盘驻留；内存开关独立。完整对象校验后发布，消费租约保护共享副本；内存、磁盘或身份不足时可驱逐空闲条目，并在锁外删除后重做完整准入；已驻留对象及其退役标记按一个身份计数。驱逐后仍不能满足预算、4096 个身份或 64 个在途加载的上限时回退原校验私有下载，不等待缓存容量。成功共享的字节不重复计入 Task 私有暂存。`unpersist` 保留对象有效性，`destroy` 围栏精确版本，两者均排空读者并在删除成功后归还预算；生命周期和身份合同见[通用 Broadcast](../../design/execution/shuffle.md#通用-broadcast-对象共享与生命周期)。

业务来源只用 Worker 可读 URI，不占用广播 payload 缓存或 Shuffle 下载暂存。旧来源 RPC 分类值1、文本 `source` 及专用范围源缓存已退役；值1在 protobuf 保留，不能重新分配。现行 Worker 的 source_fetch_ns/source_bytes 为历史观测槽，保持0，不表示 Worker 的直接存储读取耗时或字节。

查询关闭后等待全部任务退出，再在原 reap 流程删除广播副本；有租约或删除失败时保留条目和容量，不提前确认完整清理。只复用查询内 Parquet payload，不共享 DuckDB hash table，不跨查询/Worker 重启持久复用；缓存预算独立于下述私有下载预算和 DuckDB spill。

普通同 Worker 的有效 Exchange 输出按 artifact key 在本进程借用原文件或容器区间，不发起自下载（`LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED=0` 可独立退回原 RPC/磁盘路径）；长度和选中摘要仍核对，读者退出前不能删除原文件。普通远端已选 Exchange 输入优先使用任务内存缓冲，`LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES` 默认为268435456字节（256MiB），0关闭；Worker 所有任务与广播共享接收中和驻留缓冲额度，块过大、额度不足或分配失败时直接落盘。数据仍须完整获取和校验后才开始计算，内存额度与 DuckDB 内存、磁盘暂存分别计账。

文件输入在计算前并发预取：每任务最多 4 个读取线程，共享每 Worker 最多 4 个读取/校验许可，以及每个实际来源端点最多 2 个许可；两种额度原子申请，端点等待不占全局许可。主位置失败先归还原额度，再按镜像实际端点申请；成功许可覆盖摘要校验，广播/分区配对重复块缓存首次下载共用。暂存预留覆盖整个任务仍需磁盘私有副本的完整文件输入集合（排除 URI、empty、本地借用、内存和广播缓存命中），默认 8 GiB，可在启动 Worker 时用正整数 `LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES` 调整；任务自身超过预算明确失败，容量暂时不足则等待，并响应取消及停机。不会部分预留输入集合后继续占用更多空间。

预留覆盖私有下载暂存文件与完整输入，任务退出后删除私有 inputs 目录，再释放容量；删除失败保留预留；后续取消清理确认整任务目录删除成功时立即归还，仍失败则继续保留到查询清理确认移除。保留 Attempt 去重记录不再延长已删除输入的额度占用。下载每 64 KiB 检查取消，单次连接/收取仍受现有 3000 ms RPC 超时约束。此预算不含 DuckDB spill、URI 读取缓存、生产输出或恢复文件；文件系统剩余空间检查也不能保证其他进程不会耗尽磁盘。

## 分区结果暂存预算

正常 PG 游标结果保留在 Worker，Master 按有界批次转发，不持有完整结果分区副本。结果读取、重放、限制及失败合同见[结果交付契约](frontend-master.md)。

## 扫描分区边界

`lemo master` 的生产扫描使用固定范围 provider；行组切分、小文件打包的当前能力、编译选项默认值、适用元信息及容量回退统一见[扫描规划](../scan-planning.md#数据流与接口)。`query_partitions` 同时提供初始 Shuffle 桶数和扫描小文件合并的参考并行度，实际扫描分片数由文件和行组决定。见[查询分区参数](../configuration.md#pg-会话参数)。

固定范围按文件 occurrence 保留身份；无适用元信息时保留相应整文件读取，关闭两项来源分区优化或符合条件的容量回退仍可使用逐 occurrence 整文件计划。空来源为一个有 Schema 的空分区。范围编码与 Worker 读取边界见 [Task25](task.md#task-v25-原生文件行范围)。

旧 `--scan-max-bytes`、`--scan-open-cost-bytes`、`--scan-min-partitions` 参数已移除，传入时按未知 Coordinator 选项拒绝；它们不是现有来源分区编译选项的 CLI 配置。旧独立扫描规划 helper 及其配置已删除。

Worker 在内存保存 Query 关闭和未知 Attempt 提前取消的短期标记，保留 120 秒、每 10 秒回收过期记录；已在执行或等待文件清理的查询另由原 closing_queries/资源持有者管理。CloseQuery 在状态锁内先标记，再取消并组织清理；重复关闭幂等并刷新短期窗口。CancelTask 对未知 Attempt 返回 accepted，表示已保存取消意图，不证明曾执行或已经终止；Status 仍按实际 Attempt 登记返回。匹配 Submit 登记 cancelled 终态且不运行；已终态取消不改写结果。未知终止的预留仍由 master 原账本保守持有。该机制不提供永久历史 ID 围栏，旧进程和旧注册请求继续由 incarnation/registration 校验拒绝。

通用 artifact 清理现在区分撤销和排空：erase_artifacts 撤销前缀下的新下载，有在途发送时返回 false 并保留注册，调用者不得删除文件或归还额度。发送者在打开文件前取得持有计数，流关闭后释放；最后一个已撤销发送者退出，在传输锁外通知所有者重试。Worker close_query 因此可能在计算已结束时仍返回 draining，并在发送退出后再 reap；取消执行后的私有目录清理也遵守传输排空。Master 结果 release 若仍在下载则明确要求重试，查询目录及预留继续保留；过期查询由现有 sweep 重试。传输排空本身不提供查询执行后的消费租约；独立结果保留由下文结果租约负责，仍不提供重启持久保留。

Worker 的类型化 gRPC 方法提供 incarnation 范围的结果保留：`RetainResult` 接收结果 Manifest、输出下标、SHA256 和 lease_ms，返回确定性 artifact key；`RenewResult` 按 key 续租，`ReleaseResult` 按 key 释放并返回 released/draining；`RenewResults` / `ReleaseResults` 提供查询级批量操作。TTL 为 100..3600000 ms；默认每 Worker 独立保留上限 8 GiB/4096 条，普通文件按完整文件字节计费，硬链接不额外复制内容；合并 Shuffle 输出在 Worker 提取为独立 Parquet，按被保留块字节计费。首次 hold 检验成功任务的完整 manifest 和文件 SHA，在锁外摘要后重新核对条目，按后端使用 session/results 下独立文件或直接持有远端候选；重复 hold 绑定原 manifest 摘要与 payload，不更换身份。close_query 的 closed 只确认普通任务清理，不代表这些独立结果保留被释放。

cluster 模式下，S3 和 WebHDFS 兼容路径上传已本地封存的文件，完整上传后才确认 hold。原生 HDFS 路径直接为已封存的远端候选登记保留。上传中条目不能续租、消费或重复发布。释放只标记 retiring 并中断上传；上传退出后交原 reaper 排空游标并删除。上传确认后立即删除独立暂存文件，原 Task 文件按原生命周期清理。远端删除失败或结果不确定时保留所有者及额度。候选和读者跨代交接见 [Catalog 日志](../result-storage.md#期限与恢复交接)。远端结果不注册为可下载的 transport artifact。ReadResult 使用保留的远端 URI，按[结果存储合同](../result-storage.md)校验后交给固定 DuckDB 解码；URI 保留在 Worker 所有者内，现有 wire 仍以 owner/incarnation/key 定位结果，不新增第二份选中输出账本。部署限制见[存储模式](../../guides/deployment/cluster.md#远端结果存储)。

首次保留和每次读批使用[独立的结果 RPC 期限](../result-storage.md#result-publication-handoff)，可响应查询或游标取消。调整 Task 执行期限不改变这两种调用的超时。控制和生命周期 RPC 使用各自的期限。CloseQuery 在既有普通任务围栏内中断仍在发布的结果，已交付结果仍按独立租约存活。取消等待不表示服务端请求一定未执行：master 先登记尝试保留的身份，失败清理继续释放并关闭查询；Worker 对未派发、已确认及已派发未知分别保留回收责任。

Coordinator 使用现有 RetainResult / RenewResult 方法并发准备，不新增 wire 字段：查询窗口默认 4、上限 4，同一 Worker endpoint/incarnation 单在途，窗口 1 可串行准入。取消 token 直接取消客户端 RPC 并排空回调；完成事件唤醒等待。每个已确认 key 按 TTL/3 的准备期限续租，最终逐 key 续租后按原顺序交付；不以 RenewResults 查询级续租替代，以免旧代 retiring 条目干扰新代。失败保留派发前登记的全部尝试身份，包括未知响应。

结果保留不占计算槽，续租不接受已经过期/撤销的条目；后台约 100 ms 检查周期触发到期撤销与排空，删除失败保留额度继续重试，最后一个发送者退出也触发清理。此周期不保证实时回收/取消上限。普通保留仅在当前 Worker 进程代内有效。Worker 取得根目录独占锁后回收符合条件的旧临时 session，清理失败由维护线程重试。S3/HDFS 已归档结果按[持久归档合同](#hdfs-结果归档能力)重开。正常 QueryService/PG 已接入该保留及逐分区获取；消费续租与远端保留续租分开，见结果交付契约。

Master 的 `execute_result(plan, QueryResultDelivery::RemotePartitions)` 保留选中的 Worker 结果后，在原 terminal mutex 内裁决发布完成，通过内存对象交付清单、字节数和摘要；不下载最终 payload。普通租约交付使用内存清单，持久归档另写交接记录。内存清单最多 10000 条/4 MiB，绑定 query、stage/task/attempt、输出下标、owner/incarnation/key/bytes/SHA。发布前失败按 Worker 的 release_query 批量尝试回收，通信不确定由 TTL 兜底；发布完成后的普通租约归 QueryService 持有。仅显式设置 `LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY` 时尽力导出 `result-remote.txt`，该诊断文件不参与发布裁决、清理或恢复。

发布前的 hold/renew 按协议状态区分：连接失效或状态 2（输出/租约不可用、原文件失效）交给原 DAGScheduler.output_lost，放弃本轮保留并按单调 Attempt/既有重试预算重算，再准备完整清单；状态 1 的畸形请求、manifest/保留身份冲突和容量不足保持终态失败，不据错误文字猜重试。准备与发布分开，Publishing 以后不会进入此循环。并发同身份 hold 在摘要后再次检查已有保留，可幂等续租，不能覆盖其他身份。确认与发布之间仍可能发生 Worker 失效，消费阶段按原失败规则处理。

恢复只在清单与回执摘要一致、有效计划结果任务完整且各引用匹配非失效选择回执后确认远端选择；PublishedQueryArtifact.remote_result 明确标记该交付模式。这是发布事实确认，未证明 Worker 当前存活、租约未到期或 payload 可读；消费者必须续租并在 Worker 首次读批时验摘要，失败不得消费中途重算。正常 QueryService/PG 游标已采用该模式；活跃消费按 owner/incarnation 独立续租，默认每 10 分钟一次，失败约 1 分钟重试，每次读批核对租约有效性。内部 QueryConsumptionOptions.result_renew_ms 允许更短的续租周期（1..600000 ms），不改变一小时的 Worker 保留期限。续租池为4线程/64排队作业，过期清理池独立为2线程/64排队作业；池满延后接纳，同 owner 不重复排队，某 owner 的失败不跳过其他 owner。release/消费过期锁外尽力批量释放，未确认的远端条目保留 Worker 额度并由 TTL 回收。

正常PG的公共FetchBatch在服务端登记完成回复，返回batch/error，不把内部Pending交给客户端重试。Worker读批由既有独立4线程、64排队工作池处理，每查询仅一份在途序号；公共延期Fetch上限仍为64，队满返回Busy，不占用通用控制线程等待。客户端deadline只结束观察，不取消可重放的共享读取，延期名额保留到读取完成。显式Close先围栏交付、取消所属远端ReadResult，再排空读取并关闭游标；停服先中断游标再join工作池。前端单在途Fetch与续租并行，慢消费者不预取；完整事件/取消合同见[frontend设计](../../design/frontend.md#完成通知消费背压与取消)。后台续租与过期清理周期保持不变，无集群性能与取消时延承诺。

Worker output_metadata 的摘要读取现在在成功且未关闭的条目上取得元数据读持有计数，锁外逐文件分块计算；query close 会撤销新读并使既有读在取消检查处退出，reap 仍先撤销下载地址，但在摘要或传输未排空前不删除任务目录。最后一个元数据读者退出后对已关闭查询再 reap，取消执行的目录删除也遵守计数。此计数不增加计算槽占用，不改变摘要 wire 或选中输出权威，文件系统调用本身不保证可中断。

结果 hold 的原输出摘要阶段现与 output_metadata 共用同一元数据读持有：在锁内核对成功 manifest 并登记，锁外计算，直到锁内重验及建立独立链接完成后释放。close_query 在这段时间保留原任务目录，Worker 停机时不新接 hold，也不接受停机后的校验完成。已存在独立保留的幂等续租无需重新持有已清理的原任务；保留容量和 Task/Attempt 权威不变。


## 显式延长正确性验证期限

在 `lemo master` 上分别配置 `--task-execution-timeout-ms` 和 `--task-admission-timeout-ms`。两项默认都是 60000 毫秒，正值范围为 1..3600000 毫秒，0 关闭对应的固定期限。RPC、重试、调度顺序和消费租约仍按各自合同生效。使用延长期限验证正确性时，在证据中记录实际期限。部署参数见[集群指南](../../guides/deployment/cluster.md#固定-task-期限的显式关闭)。

### Worker 结果读批

`ReadResult(incarnation,key,cursor_id,sequence,descriptor)` 返回 `FetchBatchResponse` 的 batch/error；descriptor.token 必须等于 key，同一保留条目同时只接纳一个游标和固定 Schema/限制。序号从 0 递增，最近序号可重放，跳号拒绝。`CloseResult(incarnation,key,cursor_id)` 中断并等待读者退出。租约释放或到期清理时，先关闭读者再删除文件。两个 RPC 不改变 Query 执行终态。能力由 `result_lease_protocol=2` 声明。

普通条目关闭后不能重开。对仍在保留期的 [HDFS 归档](#hdfs-结果归档能力)，旧读者关闭后可用新的 cursor_id 从序号 0 读取。[ResultStore](../../../modules/cluster/worker/src/result_store.cpp) 在当前条目中记录已关闭的游标 ID，拒绝复用。记录达到 4096 个时不再接纳新读者。

## Worker 输出块驻留

`LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES` 默认536870912（每Worker 512MiB），开启内存优先的受管输出块；显式设为0恢复原文件输出，范围0..INT64_MAX。`LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES` 默认8589934592（8GiB），允许0，独立限制该store的spill；内存开关关闭时不使用此磁盘预算。二者在WorkerNode启动时读取，不由运行时DuckDB资源更新修改。输入缓冲的 `LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES`、私有下载暂存、Broadcast缓存及DuckDB执行/spill均保持原独立预算，不能把其中任一额度解释成进程RSS或整机磁盘上限；部署需为它们的并存留出空间。

完整内存块可以发布，无需等待备份；压力触发后台迁移，尚未封存的输出在内存不足时可同步转入磁盘。磁盘预算0只适合工作集确实容纳于内存的配置；额度不足明确失败，不承诺永不背压或自动丢弃其他有效块。失败与后台删除重试、读者持有及结果/表边界见[块存储合同](../../design/execution/shuffle.md#shuffle-block-storage)。内存输出、同机借用和输入内存三个开关可独立关闭；远端仍按原字节协议及摘要验收，不要求相同存储介质。

### HDFS 结果归档能力

WorkerInventory 的 `result_archive_protocol=1` 表示支持 `ArchiveResult`；缺失为 0，注册代内不得改变。S3/HDFS 结果持久保留要求该能力，不能将不支持误报成已归档。请求包含 incarnation、既有结果 key、固定的绝对到期毫秒和 pending 交接撤销标志；回执包含稳定 Worker 身份、已确认 URI、大小、摘要及相同期限。重复归档不延长期限，冲突期限拒绝；撤销用于未提交交接，按原读者/物理排空回收。旧 incarnation 不能读、关闭或归档新进程的结果。

master 的提交标志不进入 Task 状态权威；它只决定 SELECT 成功结果是否已持久交付。PG 仍经 Master 转发 Worker 解码的有界批次。重启重新打开游标从序号 0 开始，不恢复在途 SQL 或旧 PG 会话；保留及部署限制见[结果生命周期](../../design/master.md#result-storage-modes)。
