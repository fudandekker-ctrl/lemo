# 运行日志与诊断参考

本文维护日志编码、输出接口、身份作用域、事件目录及诊断丢失边界。执行状态与裁决归[Master](../design/master.md)、[Worker](../design/worker.md)及对应机制 owner；日志不负责恢复，不改变计算或有效输出。操作入口见[集群诊断](../guides/deployment/cluster.md)，计量口径见[性能计量](../testing/benchmarking.md)。

## 排查入口

| 要确认的事实 | 查阅位置 | 关联字段 |
|---|---|---|
| 清单列统计增加了多少响应和缓存字节 | Metadata 的 [manifest_columns 和 metadata_phase](metadata-service.md#manifest-column-costs) | `operation_id` |
| 固定扫描向 Catalyst 提供了哪些统计、为何回退 | Master 查询跟踪的 [source_statistics 和 fixed_scan_statistics](optimizer-statistics.md#fixed-scan-statistics) | `trace_parent`、`source` |
| 前台读是否命中 NDV 缓存、[单键分组估计](optimizer-statistics.md#ndv-single-group)是多少 | Master 标准错误的 [ndv_lookup、ndv_observation](optimizer-statistics.md#ndv-observation) 和 [ndv_file_observation](optimizer-statistics.md#ndv-files)，后台采集另见 [ndv_decision](optimizer-statistics.md#ndv-maintenance) | 前台用 `master_session`、`request_id`，列用 `table_id`、`revision`、`field_id` |
| 查询执行终态及释放记录 | 原 Master 仍在线时先查 `cluster-status`；历史记录见 `logs/query-history.log` 及 `.1`，失败摘要见 `logs/failures/` | `master_session`、`request_id` |
| 已排队的任务是否取得预留 | Master 的 `logs/scheduling.log`；仍在运行时可结合 `cluster-diagnostics` | `request_id`、实际 Stage/Task/Attempt |
| Worker 是否执行、发布或清理失败 | 对应 Worker 的 `logs/worker.log` 与进程日志，见[清理积压](#暂存等待与清理积压) | `query_id`、`task_id`、`attempt_id`、`incarnation` |
| Master 是否已取得可交付的尾批 | Master 历史日志中的 `result_eof`；实际收包由客户端确认 | `request_id`、`cursor_id` |

先用 CLI 的 `accepted query_id=…` 或 PG 的 `SHOW lemo.session_last_query_id` 定位日志中的 `request_id`，再按 `master_session` 区分启动会话。查 Task 时，从执行事件取得内部 `query_id`。查取批失败时，用 `cursor_id` 和 `sequence` 区分批次。终态、取批和释放分别记录，处理步骤见[查询失败指南](../guides/recovery.md#按失败阶段处理)。

异步日志可能因队列拒收、写入失败或进程退出而缺失。历史日志没有记录时，将该事实标为未确认；表写入结果以原操作的持久回执核对。字段关系见[身份作用域](#身份作用域与显式传递)。排查失败和写入结果未知时，按[恢复指南](../guides/recovery.md#按失败阶段处理)选择操作入口。

## 运行事件日志格式

运行事件使用 UTF-8 JSON Lines，每个事件占一个物理行。[LogRecord](../../modules/foundation/common/include/lemo/common/log_record.hpp) 构造时写入 `log_version`（当前 1）、`timestamp_ms`（Unix 毫秒）、`level`（大写）、`role`、`component`、`event`。`message` 由具体事件按需写入，例如 `result_eof` 记录序号，不带 `message`。事件属性使用 snake_case，整数不编码成字符串。字符串中的换行、制表符、NUL、引号和反斜杠必须转义，不能打断记录。未知时间不填，不能用零值冒充实测。跨主机时间依赖时钟同步，耗时仍由原单调时钟采集。

项目显式输出的运行事件统一使用 `common/log_record.hpp` 的值记录，由 `common/async_log.hpp` 的后台线程编码和写出。文件与进程输出使用两个独立队列，各最多 8192 条，估算保留字节预算分别为 128 MiB、64 MiB，包含正在写出的记录。执行线程只捕获拥有所有权的诊断值并短暂加锁入队，不等待磁盘、终端或队列空间；Task 名称和 materialization 统计编码延迟执行，物化统计引用既有不可变快照，块元信息继续借用共享的选中 ResultManifest。后台按批次或空闲刷新，文件句柄由后台持有，按最近使用保留最多 128 个，淘汰时刷新关闭。scheduling/Worker 应用日志沿 main 的约 8 MiB 阈值轮转并保留一个 .1 文件，由后台执行，不在调度锁内检查或轮转。预算估算并非进程 RSS 的硬上限。

队列满时拒收并累计 `rejected`，捕获异常累计 `capture_failures`，写入/刷新异常累计 `write_failures`（操作次数，并非丢失记录条数）；这些诊断不改变计算成功、失败或恢复裁决。`lemo cluster-diagnostics MASTER_ENDPOINT` 的 `LEMO_LOGGING 1` 后是 [Master 进程的 JSON 快照](../../modules/foundation/common/src/async_log.cpp)。`capture_failures` 在顶层，`files` 和 `process` 各自记录 `accepted`、`rejected`、`write_failures`、`pending_records` 和 `pending_bytes`。其他进程可查各自的 `Transport.ProcessInfo.logging_status`。正常接纳情况下按下述生命周期边界记录事件；去重不跨请求、执行轮次、Attempt 或注册代。无限慢的输出下无法同时保证有界内存、不阻塞和不丢日志，不能把异步接纳解释为持久落盘。

QueryService 的事件/Task 计时观察及失败归档读取有界内存尾部，可包含尚未落盘的已接纳事件；统计和 AQE 等冷快照仍使用原文件接口。显式排空只用于工具检查、测试和进程退出，不在执行锁或任务完成路径等待。进程退出可等待慢输出，崩溃会丢失排队数据。进程日志仍串行整行写出，切换 stdout/stderr/clog 时刷新上一流，启动握手保留原同步协议输出。

QueryService 在接纳请求前保留 session 下的 `.query-logs` 命名空间。每个执行在其中拥有独立的诊断暂存目录。Query 目录的 `events.log` 是同一文件的硬链接。内部准备作业只写各自的暂存文件，省去准备目录中的硬链接。观察与失败归档仍读取原接收器的有界内存尾部。暂存建立失败或所需的硬链接创建失败时，计入 `capture_failures` 并退回作业目录直接输出。暂存只保存运行事件，不保存数据或恢复状态。Query 数据目录回收后，日志接收器封闭新接纳，队列在此前接纳的记录之后关闭并删除暂存；不等待日志队列，不延迟计算或数据配额归还。失败归档保留有界错误与事件尾部，不再保存内部计时或 AQE trace。角色关闭在工作线程和 RPC 停止后排空已接纳诊断，再释放根目录锁。旧会话沿既有启动回收策略处理，不恢复执行。

按 `request_id` 可在 Master 根目录 `logs/query-history.log` 和上一轮转文件 `query-history.log.1` 中查找已释放查询的关键事件。当前文件达到 32 MiB 后在下一次写入时轮转，仅保留上一份。历史包括查询状态、游标打开和关闭、结果读取失败、释放、Stage 状态及 Master 观测到的 Attempt 终态和失效。`result_eof` 只写入历史日志。每次新建游标后，尾批首次通过游标关闭检查、可交付时记录 `result_eof`。客户端是否收到仍由客户端侧确认。持久结果的消费分离记录 `result_consumer_detached`，最终回收另记 `query_released`。查询暂存和失败归档继续沿原生命周期。

启用 trace 后，Worker 对成功接纳或确认重放的 `SubmitDefinitionTask` 记录 `submit_definition_timing`。按请求、Stage、Task、Attempt 和 `submission_trace` 关联服务端 RPC。缺少定义或元数据而要求重发、接纳失败等提前返回路径不发这条记录。`inline` 表示请求携带计算定义，`cache_hit` 表示首次查找已命中，二者可同时为真。`request_bytes` 是 protobuf 请求大小。

各 `_ns` 字段按单调时钟连续分段。`queue` 从服务回调入口到控制任务开始，`envelope` 含身份与元数据指纹检查，`lookup` 是计算定义缓存查找，`fingerprint` 是内联定义指纹校验，`definition` 含内容比对或定义解码、验证及构建，`binding` 含广播元数据处理和输入绑定，`publish` 包含缓存发布与请求组装。`validation` 包括请求复制和任务规格检查，`replay` 是重放凭据构造，`admission` 包括内存检查、锁等待、接纳及通知，`response` 到响应字段填充完成为止。区间不覆盖网络往返或后台 Task 执行，不与 RPC 总耗时相加。

<a id="selected-hash-exchange"></a>
开启 trace 时，单 Hash Exchange 的原生结果作业在准备结果时记录 `selected_hash_exchange`。用当前 NativeJobCompilation 将源 `shuffle_id` 对应到执行阶段、Exchange 和输出端口，再读取 StageOutputTracker 当前物化快照的 `generation`、选中 map 数和该端口全部桶的行数、存储字节。缺失映射、无有效代际、桶不完整或累加溢出只记原因，不能推为零。该事件先于查询终态，必须核对同一 query_id 的成功记录。它不提供结果发布或恢复凭据。多 Exchange 作业不生成此事件。

[局部聚合与写出估算](optimizer-statistics.md#partial-shuffle-bytes)分别在 `partial_group_rows` 和 `partial_shuffle_bytes` 中记录 `estimate_ns`。各自使用单调时钟包围一次统计回溯及其字段构造，后者含布局计算和重复回溯。两段串行时间不含日志发送、物化、客户端耗时或整个规划流程。写出事件的 `shuffle_id` 来自实际 ShuffleDependency，允许为零。结合 `trace_parent` 可查[任务分组数和状态列字节](optimizer-statistics.md#partial-task-estimate)。写出估算计时含明细暂存，不含 `partial_task_estimate` 日志组装和发送。

`stage_state` 在离开 running 时带本轮任务数及单调时钟耗时。已收到对应 TaskSet 终态时再记本轮选中任务数、失败 Attempt 数（含失联、读取失败及候选无效）、重新派发的新 Attempt 数及本轮选中输出的行数和字节数。重新绑定明确未被接纳的同一 Attempt 不计作重试，补算轮次各自计数。取消或围栏先于 TaskSet 终态时，事件保留已经确认的阶段和耗时。Worker 在原 `logs/worker.log` 记录本地 Attempt 终态、最后进入的执行边界、已开始执行的耗时和输入绑定数，成功时附加 manifest 输出条目、行数和字节数。输出条目包含空 Shuffle 块。HDFS 请求和实读字节仍在同一 Attempt 的 `hdfs_request_summary`。

此处对照 Spark v4.0.1 的 `DAGScheduler.postTaskEnd/markStageAsFinished`、`Executor.TaskRunner`、`EventLoggingListener.onTaskEnd/onStageCompleted` 和 `EventLoggingListenerSuite` 的历史日志解析断言。采用按实际结束边界记录身份和可用计量的做法，使用既有 C++ 异步日志与本地轮转。未移植 Spark History Server、执行器计量协议或同步 flush，未运行上游测试。

文件写入/刷新失败后，后台关闭故障句柄并清除流错误状态；后续新记录会重新打开同一路径，不在后台循环重放失败记录。恢复后的首次写入补一个行分隔符，将可能写了一部分的旧记录与新记录隔开；该标记随接收器保存，不因句柄缓存淘汰丢失。写入失败期间的记录仍可能丢失或残缺，计数表示失败操作而非确切丢失条数。

物化 generation 完成后以共享只读对象持有已构造的统计和块元信息；日志仅捕获该快照的共享引用，在后台编码，不再在调度锁内复制统计容器。预算在物化构建的原遍历中累计，包含被引用的统计和块元信息。OutputTracker 仍独占当前选中、ready 和 invalidation 裁决；失效/补算/销毁不会破坏排队日志的读取寿命，但旧快照不能证明当前输出仍有效，也不持有数据文件或 Worker 租约。

异步队列参考已检查的 Spark **v4.0.1** [AsyncEventQueue.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/AsyncEventQueue.scala) 和 [SparkListenerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/SparkListenerSuite.scala)：采用有界非等待接纳、拒收计数及显式排空；适配为已有 C++ 线程依赖和双输出队列，不引入 JVM，也不采用监听器错误停止计算的策略。未运行上游测试。RPC 追踪复用现有有界异步日志出口，范围见[性能计量](../testing/benchmarking.md#rpc-边界追踪)。

| 输出位置/所有者 | 事件与内容 |
|---|---|
| `events.log` / Coordinator | `attempt_state`；请求/session、Query、Task/Attempt、Stage round、固定 Worker 身份、状态与耗时 |
| `events.log` / source AQE trace | [`adaptive_source_proposal`](#source-proposal) 关联单次图提案的广播建议、实际安装、回执及异常状态 |
| `events.log` / source AQE | `adaptive_source_revision`：source 控制器候选已安装且回执完成；`stage_id/tasks_before/tasks_after`，不作为恢复或选中输出依据 |
| 根目录 `logs/scheduling.log` / TaskScheduler 接口 | `dispatch`；sequence、ticket、request_id、query_id、Task/Attempt、Worker、wait_ns |
| `materializations.log` / StageOutputTracker | `materializations_opened/closed`、`materialization_ready/invalidated`；Query、Stage、generation 及原统计；`statistics` 是保留原统计编码的转义字符串，外层每条事件仍为一行 JSON |
| `cleanup.log` / Coordinator | 远端结果保留/清理未确认、Worker close/资源清理、本地文件清理；保留原状态、路径、Worker 和错误 |
| 根目录 `logs/worker.log` / WorkerServer | `attempt_diagnostic`；attempt_key、phase、原错误；失败对象投影为 failure_category 及原输入身份；有引擎诊断时附带 engine、engine_version、engine_phase 和可选 engine_error_code，取消不携带失败对象；写文件失败的 `diagnostic_write_failed` 输出到进程日志 |
| master 进程日志 | AQE、计时、统计及失败快照导出错误，查询清理未确认；在实际持有时同时记录 master_session/request_id/query_id/cursor_id |
| Worker 进程日志 | 候选输出发布、HDFS 请求汇总及低层文件清理失败；保留原 Task、路径、计数与错误 |
| transport 进程日志 | 由统一 `LEMO_QUERY_TRACE_ENABLED=1` 启用的 `artifact_stream_phase`；endpoint、incarnation、key、phase、steady_ms |
| transaction / CLI / metadata 进程日志 | 提交计时导出失败、命令失败与服务入口失败；退出码和提交权威保持 |

TaskStatus 的结构化失败对象保留在 RemoteAttempt 历史和 TaskSet 失败事件中，Coordinator 的 `attempt_state` 日志从同一对象投影类别、输入身份和引擎诊断；原消息仍作为展示文本，不能成为第二份分类依据。TaskStatusUpdates 只通知状态，完整结果/失败仍在终态后取得；通知不新增选择或重试权威。

<a id="source-proposal"></a>
### 读取 source AQE 提案事件

开启[查询 trace](configuration.md)后，[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)对收到的每个 `SourceReplan` 至多尝试写一条 DEBUG 事件 `adaptive_source_proposal`。按 `query_id` 和查询内递增的 `proposal_seq` 识别提案。相同图摘要可以重复出现。规划侧内部回退和仅调整读取方式的提案不在此范围。

| 字段 | 含义 |
|---|---|
| `stage_id`、`consumer_stage` | 触发准备的 Stage 和候选消费者 |
| `base_sha256`、`plan_sha256` | 原图和候选图摘要 |
| `adds_broadcast` | 原图没有广播且候选图出现广播时为 1。已有广播的图再增加广播也记 0。 |
| `review` | `not_run` 未进入复核，`skip` 已尝试但条件不符或观测失败，`keep` 建议保留，`would_reject` 建议拒绝。只读建议不参与准入。 |
| `review_reason` | 未执行时区分 `no_new_broadcast` 和 `validation_not_completed`。跳过时区分 `unbound_inputs`、`not_late_probe`、`statistics_mismatch`、`ineligible_policy` 和 `observation_error`。保留时为 `sparsity_condition_unmet`，建议拒绝时为 `sparse_probe`。 |
| `review_us` | 规划线程复核耗时（微秒），不含准入校验和异步日志。未运行或不足一微秒均可为 0。 |
| `a15`、`probe_*`、`build_*` | 两侧统计齐备时记录查询阈值字符串和每侧的 `stage`、`port`、`generation`、`nonempty`（字节数大于零的桶数）、`buckets`（原始桶总数）。解释前先看建议和原因，跳过的统计不能当作有效样本。 |
| `installation` | `not_installed` 表示未安装，`installed` 表示安装完成，`unknown` 表示进入写入后异常退出，无法确定结果 |
| `receipt_completed` | `finish_source_revision` 正常返回为 1。接受和拒绝都可能完成回执。 |
| `status`、`step` | 提案处理正常结束为 `completed`，明确的取消异常为 `cancelled`，其他异常为 `failed`。`step` 是最后到达的处理步骤，正常为 `settled`。 |
| `reason` | 可能是 `worker-capability-rejected`、`source-validation-rejected`、`revision-count-limit`、`revision-byte-limit` 或 `aborted-before-write`。无明确拒绝原因记 `none`，异常需结合状态和步骤判断。 |

例如 `installed`、`receipt_completed=0`、`failed`、`receipt` 表示已安装但回执阶段出错。原有 `adaptive_source_revision` 仍在安装、回执和当前图检查成功后记录。两类事件不能相加计数，日志缺失不能证明拒绝。

### 身份作用域与显式传递

| 字段 | 含义与作用域 |
|---|---|
| master_session | QueryService 已有启动 session 的标识，由创建命名空间处取得，不从目录反解析；跨重启的同名请求必须分别分组 |
| request_id | 当前 QueryService 分配的公开查询句柄；客户端不能指定或重放创建它；不等于 Coordinator 的内部 query_id、结果游标或业务 operation |
| query_id | Coordinator 的内部执行身份，写入 TaskIdentity。共享同一 SqlExecutionDomain 的作业可沿用此 ID。独立准备作业或缓存回退可使同一请求关联多个执行 ID。 |
| stage_id / stage_round | Stage 定义和 DAGScheduler 当前执行轮次；round 不是 AQE revision、Shuffle generation 或 Task attempt_id |
| task_id / attempt_id | Stage 内物理 Task 和该 Task 的实际 Attempt；零是合法编号，不能用来表示未知 |
| worker / worker_id | 派发时的 endpoint 与 Registry/Worker 的稳定节点标识；endpoint 或稳定 ID 均不能替代进程实例和注册关系 |
| incarnation / registration | Attempt 实际所属的 Worker 进程与接纳注册代，派发时固定；失联、重启和重新注册后的旧事件继续保留旧值 |
| cursor_id / operation_id | 仅在所有者持有时记录的消费游标/事务操作身份，不能冒充 request_id 或计算重试身份 |

`common/log_context.hpp` 是无角色依赖的值上下文，`protocol/log_context.hpp` 从已有 TaskIdentity 构造其执行部分；未知字符串和轮次省略，已知的零号 Stage/Task/Attempt 正常记录。上下文跟随 Query/Attempt/共享资源的实际所有者，不使用线程局部变量，不从 task_name、artifact key、路径或错误文本猜测身份。

QueryService 把已有 session 交给 FIFO 诊断，并通过 SchedulingHooks 向 Coordinator 和 TaskSet 传递请求作用域。TaskSet 从当前 StageExecutionIdentity 取得 round，历史 Attempt 同时固定派发时的 Worker incarnation/registration/worker_id；迟到、取消和旧轮输出失效事件不再读取“当前 Worker”的身份。Coordinator 的运行、物化和清理日志保留请求/执行关联；物化完成使用完成事件的 round，失效输出没有可靠轮次时不填，不能把 generation 当成 round。

RemoteTask 的可选诊断旁路 `log_context` 经 protobuf 传递 master_session、request_id 和 stage_round；不进入 TaskSpec、RemoteTask 规范文本、Worker 重放指纹、能力判断、资源预留或结果选择。缺失或非法的诊断文本不拒绝原本合法的计算。Worker 首次接纳的 AttemptReceipt 按实际 TaskIdentity、当前自身稳定身份和已核验的请求 registration 构造不可变上下文；未托管到集群的 Worker 不把任意传入的 registration 文本宣称为有效注册代；同 Attempt 的重复请求不能改写它。WorkerNode、输出发布、输入/输出清理显式接收该值；RunningAttempt 释放后，AttemptReceipt 和独立 RetainedResult 仍保留所需纯值上下文，AttemptArtifacts 不保留执行对象。共享广播缓存只保留 Query/Worker 作用域，清除不唯一的消费 Stage/Task/Attempt 字段。

artifact 发布者可附加共享的不可变纯值上下文，已有运行日志可使用，不解析 key 或据此授权访问。通用文件和不存在/已撤销的对象没有可靠发布者上下文时只记文件服务身份；server_incarnation 单独表示文件服务实例。结果保留、续租和释放仍使用原租约和输出权威，上下文不保留查询运行对象、不续租。

[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 在登记第一个执行对象前没有内部 `query_id`。规划期间也可能启动准备作业，`planning_job_started` 会记录其执行身份。此后即使规划失败，终态和诊断仍可带最近登记的执行 ID。不要按 `phase=planning` 排除这些记录。

`failure.txt` 用 `query` 表示 `request_id`，另以 `execution_query` 和 `master_session` 记录执行与启动会话，见[失败诊断留存](../guides/recovery.md#失败诊断留存)。Console 按 master_session/query_id/Task/round 区分记录。旧文本身份按原字段读取，不混合多次查询或多次启动中身份不明的旧计时文本。

对照 Spark v4.0.1 `scheduler/Task.scala` 的 Stage/StageAttempt 与 TaskAttempt 区分、`executor/Executor.scala::TaskRunner/setMDCForTask/cleanMDCForTask` 的任务作用域设置和清理，以及 `ExecutorSuite.scala` 的 TaskKilled/反序列化失败退出场景。采用 Attempt 自有上下文与作用域隔离；本项目以显式 C++ 值跨异步调用和清理传递，不引入 MDC/TLS、JVM TaskContext 或 Spark 执行机制。ExecutorSuite 未包含 MDC 专项断言，未运行上游测试，也未迁移其取消/恢复实现。

Console 和离线分析工具接受当前 JSON 事件，并保留对历史 Attempt 文本事件的读取；当前生产者只写新格式。观察接口仍按原有字节上限取诊断尾部，首条被截断或末条不完整的事件由 Console 忽略。SIGKILL 或崩溃可丢失未刷新的数据或留下末尾残片，不把行级同步解释为持久日志。

以下输出有独立用途，不改写为运行事件：CLI 查询/管理命令结果和帮助；`coordinator=`、`worker=`、`catalog=`、`metadata=` 及 Console ready JSON 等启动握手；Hudi bridge 的 `ready/committed/status` 交接协议；计划、统计快照及事务持久记录；测试、部署和 bootstrap 工具的输出。PG、DuckDB、gRPC、Hudi/JVM、Python 运行时等依赖自身产生的错误、崩溃报告或原始日志（包括捕获到 `bridge.log` 的内容）保留原格式，不把它们当作 Lemo 事件重新解析或宣称已迁移其日志系统。

运行事件的请求/执行/Attempt 身份沿上述边界贯通；当前没有额外级别过滤。覆盖与去重边界见下节。

诊断回收的排队/消费分离与退出排空核对 Spark v4.0.1 AsyncEventQueue.scala / SparkListenerSuite.scala；只复用顺序交接，不在 Query 释放时全局 waitUntilEmpty。统计边界另核对 [MapOutputStatistics.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/MapOutputStatistics.scala) 和 [ShuffleMapStage.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala)：采用独立统计对象的读取寿命，C++ 以 shared_ptr<const Materialization> 适配，不把旧统计变成有效性权威。文件故障处理核对 glog **v0.7.1** [logging.cc](https://github.com/google/glog/blob/v0.7.1/src/logging.cc) 的 LogFileObject::Write / FlushUnlocked / CreateLogfile 与 [logging_unittest.cc](https://github.com/google/glog/blob/v0.7.1/src/logging_unittest.cc) 的文件/刷新用例；保留错误可观察、后续输出可以重试的原则，适配为标准文件流关闭重开及记录边界恢复，不采用其全局 stop_writing 时间窗或额外库。未运行上游测试，未宣称移植其完整磁盘故障、轮转或恢复机制。

### 暂存等待与清理积压

新增事件写入 Worker 的进程日志流；原有 attempt_diagnostic 继续通过服务根的 logs/worker.log 观察。

`shuffle_staging_wait` 事件关联实际 Attempt 上下文，`reason` 为 `staging_capacity`。只有实际遇到额度不足时写入 `state=waiting`，结束时写入 `acquired` 或 `interrupted`。`requested_bytes` 为本次窗口请求，`used_bytes` 与 `limit_bytes` 是预算锁内取得的快照，`wait_ns` 使用单调时钟累计。取得额度事件的 used_bytes 包含新预留。非阻塞的完整驻留尝试失败后，按原有窗口规则继续申请；立即成功的申请没有等待事件。日志构造与异步入队在预算锁外执行。

`interrupted` 表示等待因取消或检查异常退出，具体终态及错误仍由同一 Attempt 的执行诊断给出。等待期间可用 waiting 事件的时间戳观察持续时长，结束事件提供单调时钟测量值。额度归还与取消通知沿原有预算执行。

`artifact_cleanup` 事件记录 `state=failed|recovered`、清理目标 `path`、`staging_reserved_bytes`、`cleanup_wait_ns`、`error`、`error_code` 和 `error_category`。失败时保留原 staging lease；相同路径和错误去重，路径或错误变化时补记最新事件。恢复事件记录从首次失败起的时长和即将归还的暂存额度，随后成功路径释放 lease。staging_reserved_bytes 是预留窗口额度，文件的实际字节数、输出文件和 DuckDB spill 分别核算。零值表示该记录当时没有暂存预留。

这些事件由活跃执行作用域或独占清理所有者生成，字段只作诊断快照。日志仍服从异步队列的容量与错误报告；事件缺失时结合日志健康、旧 attempt_diagnostic 和实际文件状态核对。多次失败与恢复按 Worker incarnation、query_id、Task 和 Attempt 身份关联。

上游核对固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffleBlockFetcherIterator.next/cleanup](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala) 的等待计时与删除失败日志，以及 [ShuffleBlockFetcherIteratorSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/storage/ShuffleBlockFetcherIteratorSuite.scala) 的提前完成缓冲释放和实际字节日志断言。采用等待与清理分开观察的原则；Lemo 的窗口额度、错误去重、保留额度及后台重试沿既有实现适配。上游测试未执行，本次新增断言也未编译运行。

### 查询编译失败诊断

查询编译链在失败点输出 `compilation_failure`，现有 QueryService 仍独立记录权威
查询终态。诊断事件只解释局部编译失败，不改变 SQLSTATE、异常动态类型、能力拒绝、
取消或任何计划选择；内部候选失败本身不等于 Query 失败。取消沿原路径传播，不输出
该 ERROR。普通转抛不新增同一条诊断事件。

事件沿用 JSON Lines 和已有 LogContext，增加 `phase`、`reason_code`（当前为失败阶段
类别，不是每个检查的独立错误编号）、`diagnostic_path`、`source_file`、`source_line`、
`context_truncated` 与 `context_incomplete`。`message` 保留原始原因，最多 4096 字节；
栈上上下文最多 32 层、每层 512 字节、总路径 8192 字节，截断有显式标记。
节点摘要只含节点及直接子节点名称和数量，不调用包含字面量的 tree_string/arg_string，
不新增完整 SQL、参数值、数据行或凭据日志。原始错误文本沿原有可见性，未新增文本脱敏器。

第一批接入 PG 拒绝来源（PG 服务日志 DETAIL，保原错误码及 ABI）、NativeQuery 查询块/
表达式构造、原生 Analyzer/Optimizer 的每节点资格校验、RuleExecutor 规则/批次/迭代、
QueryExecution 的分析/规范化/优化/PP/准备/RDD 阶段，以及原生 EP lowering、物理区域/
片段编译和 Task 展开。部分检查能提供调用点，其余异常提供最近的诊断边界；不宣称
每个 throw 都已有独立原因码或自动提取了预期/实际值。未覆盖 Worker、Shuffle、存储和
Catalog 的完整错误链，后续沿各 owner 补齐。

诊断身份在 QueryService 绑定，并由 PlanningRequestContext 只复制已有 LogContext 到
规划 owner；线程退出恢复原绑定，不复制诊断回调或计划对象。成功路径只维护栈帧，
不构造计划摘要；失败时同步提取脱离计划对象的字符串，再交现有异步队列。日志捕获/
摘要渲染失败不替换原异常；沿用队列拒收、写出失败和计数的已有丢失边界。

`compilation_diagnostic_scope.hpp` 是仅依赖标准库的栈上上下文/观察接口，Catalyst 和
Execution 只消费该叶接口；`compilation_diagnostic.hpp` 在外层将其连接到 common 日志，
不把运行日志后端带入优化器。没有新 RPC 字段或 PG ABI 字段。

依据固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`Logging.scala` MessageWithContext/MDC 与 `StructuredLoggingSuite` 的字段/转义场景，
采用原因与诊断属性分离，复用本项目日志输出，不引入 Log4j、JVM MDC 或错误裁决。
本轮未运行 Spark 上游测试；原规则顺序和异常资格合同保持不变。

### 生命周期覆盖与去重

同一事实由实际状态所有者记录，不在 RPC 重放、状态读取、心跳、资源轮询或每行/每批数据路径重复记录。不同层的事实不能按错误文本合并：Worker 的本地候选发布不等于 master 选中；Attempt 失败不等于 Stage/Query 失败；计算成功不等于结果消费/释放成功。

| 状态所有者 / 规范输出 | 必须保留的边界 | 去重及例外 |
|---|---|---|
| QueryService / Master 进程日志和历史日志 | `query_state` 记录排队、运行和终态。普通读首次安装执行计划时，同条记录的 `read_path` 取 `standard` 或 `fragment`，来自实际 Job 的片段绑定。按 `request_id` 和 `query_id` 关联，其他阶段或未安装计划的请求可能没有该字段。准备作业另记 `planning_job_started`，取消请求、过期和释放分别记 `query_cancel_requested`、`query_expired`、`query_released` | 按相邻的 state/phase 去重。表写入进入 publication 时记录状态，HDFS SELECT 归档不单独发送进入 publication 的事件。消费失败不改写执行终态。 |
| DAGScheduler / master 进程日志 | `stage_state`：running、completed/failed/cancelled、补算前 waiting；stage_id 与实际 stage_round | 在已接受的状态转换后记录，重复/迟到完成不重发；每个新 round 单独记录；从未提交的 Stage 也可因 Query 失败/取消直接终止，此时没有 round |
| Coordinator / Query `events.log` | `attempt_state`：pending、waiting_capacity、running、selected、failed/fetch_failed/lost/cancelled/abandoned、invalidated 及验收错误 | 相同 Attempt/round 连续相同 state/message 不重发；去掉原进程 stdout 镜像，Console 仍经观察接口读取；新 Attempt、补算和不同错误仍保留 |
| FIFO / 根目录 `logs/scheduling.log` | `dispatch`：一次成功预留及其等待时间 | 与 Attempt pending 不同：事件证明预留成功，Worker 接纳需另查 Attempt 状态；不新增轮询事件 |
| StageOutputTracker / `materializations.log` | 打开/关闭、每个实际新 generation 的 ready、实际选中输出失效 | 幂等 complete 不重发 ready；重复 invalidate 返回 false 不输出；补算 generation 不合并 |
| Registry / master 进程日志 | `member_registered/lost/drained/resumed/state`，包含 endpoint、worker_id、incarnation、registration | 相同注册重放、相同 drain/resume 和稳定心跳不重发；slots/就绪状态变化记录 member_state；新注册代独立记录 |
| QueryService / Master 进程日志 | `result_cursor_opened`、`result_cursor_closed`、`result_fetch_failed`、`result_lease_renewal_failed`、`result_lease_recovered`、`remote_result_release_unconfirmed` | 远端文件游标记录 `remote_result_read_timeout_ms`，本地和封存空结果游标省略。重复打开同一活动游标不重记。归档结果新建游标时重新记录并重置 EOF 标志。连续相同 sequence/sqlstate/message 的取批错误只记一次。普通结果按所有者记录续租错误变化和恢复。 |
| Worker / 根目录 `logs/worker.log` 与既有进程事件 | 本地候选发布、HDFS 汇总、Attempt 失败/取消、清理失败和恢复 | error_reported 保留一次终止错误；cleanup_reported 保留首次文件清理失败及恢复；维护循环按 phase/实际 scope 抑制连续相同异常，异常变化及不再抛异常时的 *_recovered 独立记录，后者只说明该轮调用正常返回，不证明全部文件已回收；master 失联/重试日志不能替代 Worker 的本地事实 |
| Coordinator / `cleanup.log`；QueryService / master 进程日志 | Worker close、资源/本地清理、未确认释放、查询清理失败及 query_released | 不存在的本地临时路径不记 removed；Query 清理连续相同错误不重发，不同错误保留；失败后最终释放标记 cleanup_recovered；远端未确认不能记为清理成功 |

上表覆盖正常、失败、取消、重试、输出失效、成员更替及消费/清理边界；不把每次成功 RPC 或每批数据操作列作事件。PG 计时协议、AQE 诊断制品、transaction/表格式持久记录及第三方日志仍沿各自合同；这里不新增 SQL/数据内容日志，不把事件表解释为事务审计或恢复日志。异步队列拒收、写入错误和崩溃仍有上节说明的诊断丢失边界，不能承诺故障条件下绝对不丢。

实现核对 Spark **v4.0.1** [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 submitMissingTasks、markStageAsFinished、failJobAndIndependentStages 与 [DAGSchedulerSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的 EventInfoRecordingListener、Stage abort JobEnd、重复/失效任务完成场景；采用状态所有者输出启动/终止与独立重试轮次的边界。也核对 [TaskSetManager.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala) 的 recentExceptions：本项目按完整身份与连续状态/错误去重，不采用其跨 Task 的异常文本合并和时间窗，以免隐藏独立失败。不引入 listener bus/JVM，不修改现有计算状态、选中资格、取消或恢复语义；未运行上游测试。

结构化编码参考 Spark v4.0.1 的 [Logging.scala](https://github.com/apache/spark/blob/v4.0.1/common/utils/src/main/scala/org/apache/spark/internal/Logging.scala) 的 MessageWithContext/MDC，以及 [StructuredLoggingSuite.scala](https://github.com/apache/spark/blob/v4.0.1/common/utils/src/test/scala/org/apache/spark/util/StructuredLoggingSuite.scala) 的转义、上下文及级别断言。采用消息与属性分离和单行可解析记录；使用本项目 C++17 值编码，不移植 Log4j、线程 MDC 或 JVM 依赖。仅核对这些编码与测试片段，未迁移其级别配置、输出器、异步或故障恢复机制；日志不是执行或恢复权威。


整条记录交接给输出端的依据另核对 gRPC 1.76.0 固定的 Abseil commit `76bb24329e8bf5f39704eb10d21b9a80befa7c81`：`absl/log/internal/globals.cc::WriteToStderr` 使用带换行的完整消息执行一次 fwrite；`log_sink_set.cc::StderrLogSink/LogToSinks` 区分记录与 sink，`log_sink_test.cc` 包含 FlushSinks 和 Send 中重入场景。本项目先组装整行，再用进程内互斥保护不同标准流的交接；保留 ostream 与原刷新要求，不链接 Abseil logging，不提供自定义 sink 注册、回调重入、级别过滤或其完整 sink 生命周期。未运行 Abseil 测试，未迁移其 fatal、平台输出或恢复机制。
