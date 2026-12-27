# gRPC 内部通信与生命周期


Protobuf 包名统一为 `lemo.wire`，所有角色必须使用匹配制品；旧产品包名及 RPC 路径不提供别名。部署和存储迁移边界见[部署命名约定](../../guides/deployment/cluster.md#名称与兼容入口)。
项目内部的 frontend–master、master–Worker、Worker 状态通知、Catalog/独立元信息，以及 Shuffle 和结果文件传输统一使用 gRPC。PostgreSQL 客户端协议、S3/HDFS 原生服务协议及表格式适配器的本机子进程接口保持现状；HDFS 通过进程内原生文件系统会话读取所选后端，不新增跨角色 RPC 或本机 HTTP 转接服务。源码入口为 `modules/foundation/transport/src/`，协议源归各模块，组装清单为 `cmake/protocol_sources.json`，构建输出仍为 `transport.proto`；上游依据和验证范围见[迁移记录](../../work-items/grpc-transport.md)。

Shuffle 输出资格核验使用 Cluster 的 `CheckShuffleOutput(ShuffleBlockIdentity)`，返回 `Unknown=0`、`Selected=1` 或 `Revoked=2`。仅 `Revoked` 是提前结束失败读取重试的肯定事实；未知身份、已退休快照及不支持接口不等价于撤销。固定元数据快照本身不证明当前资格。普通控制 RPC 预算不变，核验不缓存肯定或否定结果。直接输入通过可选 `RemoteTask.input_checks` 携带 tracker 和精确生产身份；共享输入沿原元数据块携带身份。protobuf 字段可选，旧 Worker 忽略后保持原重试；本地规范文本有核验字段时使用 Remote15，仍读取旧版本，无字段时原规范文本不变。行为所有权见[执行管理设计](../../design/master.md)。

## 服务与消息

固定 gRPC 1.76.0，源码提交 `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`；依赖版本沿该提交的 gitlink 固定，官方源码归档 SHA-256 记录于 `scripts/grpc-sources.json`；BoringSSL 同一固定提交使用官方 GitHub 镜像的固定 SHA-256 归档，保留 main 的可选完整归档树摘要校验能力。准备及配置核对实际源码 provenance。主 C++17 与独立元信息 C++23 各自构建，不跨工具链链接对象。

[协议组装清单](../../../cmake/protocol_sources.json)将各模块的 `.proto.inc` 片段分别组装为 `transport.proto` 和 `values.proto`。前者声明 `Transport`、`Worker`、`Cluster`、`Catalog`、`Metadata` 及各方法的请求和响应，后者提供计划、表达式、Schema、Task 和结果清单等共享值。PG 本地 C ABI、保存计划、检查点和事务日志各有独立格式。网络接口使用类型化消息，不提供通用 command/body 或 status/body 信封。

`Catalog` 和 `Metadata` 虽在[同一份协议源](../../../modules/catalog/protocol/transport_catalog_commit.proto.inc)声明，却由[不同的服务入口](../modules.md#元信息服务的目录与对象访问)注册。即使两边都有 `BeginWrite`，也必须使用与目标服务匹配的客户端、请求和端点。

`Metadata.ClaimResultJournal` 要求提供非零页长，返回当前所有者与首批记录名。`has_more` 为真时，`ListResultJournal` 用同一所有者和上页末名 `start_after` 续读。续读不重新声明所有权。Catalog、Master 和 Worker 需要配套升级。分页与失败处理见[恢复交接](../result-storage.md#期限与恢复交接)。

Protobuf 消息 `DataType` 沿用既有字段号。[值适配器](../../../modules/foundation/transport/src/value_wire.cpp)按上下文解码，`from_wire` 返回逻辑标量，`storage_from_wire` 返回存储描述。存储的内部枚举固定为 STRUCT=19、LIST=20。STRUCT 的 `child_names(4)` 与 `children(5)` 等长；LIST 只有一个无名 `children`，`child_names` 必须为空。解码继续校验整棵类型树的深度、节点和参数，公共 SQL/PG Schema 仍拒绝内部类型。枚举与字段号不重排；缺少 LIST=20 的旧制品会拒绝 LIST，因此节点仍须使用匹配制品。这项值转换合同不授予跨 Task LIST 执行能力，实际准入仍由 [Task 协议](task.md)与原生片段合同决定。

普通 gRPC 消息上限为 8 MiB 加 1 KiB，角色可有更小上限。队列或配额耗尽使用 `RESOURCE_EXHAUSTED`。传输不可达、超过截止时间或调用取消时，不能据此认定远端操作已回滚。Worker 客户端将进程代不符及 Attempt 不存在保留为 NetworkError，供调度核对。查询执行和消费错误的 SQLSTATE 随类型化响应传递。

[Catalog 客户端](../../../modules/catalog/metastore/src/catalog_client_operations.hpp)把 `ABORTED` 解释为版本冲突，`ALREADY_EXISTS` 解释为其他冲突。[Metadata 客户端](../../../modules/catalog/metastore/src/metadata_client_operations.hpp)的 `exchange` 捕获 `RpcStatusError` 后按下表转换。`Metadata` 服务端的[错误转换](../../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)把未单列的领域错误转为 `FAILED_PRECONDITION`，客户端收到后归入 `Unknown`。

| gRPC 状态 | `MetadataErrorCode` |
|---|---|
| `INVALID_ARGUMENT` | `Validation` |
| `ALREADY_EXISTS`、`ABORTED` | `Conflict` |
| `NOT_FOUND` | `NotFound` |
| `DATA_LOSS` | `IO` |
| `UNIMPLEMENTED` | `Unsupported` |
| `PERMISSION_DENIED` | `PermissionDenied` |
| 其他状态，包括 `FAILED_PRECONDITION` | `Unknown` |

`Transport.Download` 接收 artifact key 与预期字节数，流式返回最多 64 KiB 的 chunk。只允许服务已登记且未撤销的对象；服务核对文件长度或服务端登记的完整区间边界，客户端核对 chunk 与总长度。容器的 offset/bytes 留在服务端，Download 不接受任意 offset；每个 key 仍表示一个完整逻辑 payload。摘要校验、候选输出选择、镜像回退和结果租约继续属于上层。客户端在目标目录独占创建本次私有 `.lemo-download-<token>` 文件，完整取得并确认 stream OK、关闭文件后，用同目录硬链接原子发布且不覆盖现有目标，再移除私有暂存名；不承诺掉电持久化。目标预检不代替发布时的原子冲突检查，悬空符号链接同样属于已存在的目标。竞争、取消及失败只清理本次暂存文件，不截断、删除或接管其他下载及遗留 `.download` 路径；本地文件错误不改写为远端网络错误。发布成功后的暂存删除失败仍可能留下完整目标，不能因错误就删除目标。

独占创建依据固定 DuckDB v2.0.0 `local_file_system.cpp::OpenFile` 的 `O_EXCL` 及 `test_file_system.cpp` 的 `exclusive create fails when the file exists`：冲突必须保留原内容。采用这一文件所有权约束，并沿用项目不可变发布的 no-replace 原则；transport 直接使用 POSIX 创建/写入和同目录硬链接，不链接 DuckDB 或 storage，不迁移引擎文件系统。`transport_rpc` 覆盖下载期间出现目标、两个下载竞争同一目标、遗留暂存文件/链接、悬空目标链接及成功/取消/失败后的私有暂存回收；未运行上游测试。

RPC 边界追踪统一通过 gRPC 拦截器和 metadata 接入；字段、开关、异步 Task 通知关联及时间解释见[性能计量](../../testing/benchmarking.md#rpc-边界追踪)。文件发布者 LogContext 和 RemoteTask.log_context 仍为可选诊断纯值，不参与 Download 授权、读者计数、租约、撤销或规范请求身份。`TaskStatusUpdate.trace_parent` 仅为提交 RPC 上下文的可选关联，旧缺省值有效。Worker 内部 Timings/AttemptTimings RPC 已移除；QueryObservation 的旧计时字段 10/12 保留编号和名称，不再输出。

`RemoteTask` 的 protobuf 字段 5 与名称 `native_write` 保留为退役字段；收到该字段时拒绝。旧 Hudi 写入专用文本 Remote6 不再接受。Remote8 保持既有文本布局，末尾 `native_write` 槽必须为空；非空载荷拒绝。普通类型化表输出继续使用现有执行链；旧 S3 publication 新任务提交已退役，保存载荷的解码仅供历史回执协调和副本释放使用。

内部节点和调用工具必须使用匹配的服务定义；开发阶段不保留旧 TCP 或通用 Call 的网络回退。

## Remote11 可选扫描准备

`RemoteTask.scan_keys` / protobuf 字段10携带有界规范文本 `SCAN_KEYS 1`，只编码完整辅助输入的 Schema、生产 Task/Attempt/incarnation、端口/分区、不可变文件引用和 SHA-256，以及目标扫描端口/列和键列。不是业务列数据、通用 Task codec 或新的恢复输入。最多16个键域，每域64块与1MiB存储字节，规范文本总计最多1MiB；只支持同类型有符号整数键。完整域选择在 master 的当前已选物化边界核对，Worker 核对查询/目标/类型/摘要，不能以缺失块代替空域。重复坐标、混合 Stage/端口、跨查询与越界均拒绝。

文本 Remote11 在 Remote10 广播对象布局后增加 `scan_keys`。若请求还有共享读取、分段文件或原生 Shuffle 格式，则由实际字段选择更高版本。Worker 以独立的 `scan_preparation_protocol=1` 声明可选能力；能力缺失或未知时，客户端省略扫描准备，保留原 TaskSpec 和业务输入。不同过滤绑定参与同 Attempt 的规范重放比较。版本总览见 [Task 协议](task.md#协议对象和版本)，生成与消费职责见[可选扫描准备](../../design/distributed-execution.md#可选扫描准备与-runtime-filter)。

## 客户端生命周期与超时

进程内按 endpoint 和 control/lifecycle/data 分域复用 channel，每个对端每域至多一个缓存句柄，按需创建，不预先打开全部连接。`retain_rpc_peer` 返回拥有该对端的共享引用：只要仍有持有者，其各域的 channel 不参与临时 LRU 淘汰。Registry 在反向注册核验前取得临时引用，核验成功后随有效成员记录持有；失败或过期核验释放临时引用，成员失联、替换端点及 Registry 销毁释放原引用。相同端点的新代先取得引用再交接旧代，draining/updating/reconciling 的有效成员仍保留；该引用不授予成员身份、Task 派发或容量资格。当前自动接入的是 Registry 的有效 Worker，其他角色可按既有拥有期显式持有；未持有引用的 Shuffle、CLI 或其他临时访问仍受 LRU 预算，不声称所有角色都已按成员接入。

最后一个对端持有者离开时，其已有 channel 转入有界临时 LRU；默认最多保留 128 个未持有的 channel，环境变量 `LEMO_RPC_CHANNEL_CACHE_CAPACITY` 与 `configure_rpc_channel_cache` 配置这个预算，范围仍为 1..131072，非法值拒绝。它不再是整个集群 channel 的总容量：缓存项上界为至多三倍持有对端数，加临时预算，另有在途调用保有的已退出缓存引用；Registry 本身仍按原成员数上限治理，传输层不维护第二份成员表。域未使用不创建 channel；连接数、FD、channel 句柄数和 RPC 准入额度分别计量，保留更多健康对端可能保留更多底层连接，不据此宣称内存/FD 开销不变。

缓存元数据只在全局短锁下查找、移交引用与 O(1) LRU 更新/驱逐；channel 创建在各对端/域独立锁下进行，同一项并发创建返回同一缓存句柄，不同项不共用建连临界区。gRPC 对象的退出引用在缓存全局锁外销毁。在途调用持有自己的 channel/stub 引用，不会被 LRU 淘汰或成员引用释放中断；成员/incarnation/registration 围栏仍由原业务层核对。channel 的连接建立、多路复用、流控、空闲连接处理和故障重连交给固定 gRPC，不通过 channel 缓存自行重放请求或恢复任务。

同一缓存项把 gRPC 生成的客户端 Stub 按服务类型惰性创建并复用。每个 Stub 绑定该项的 channel 和已注册方法，不在不同端点、控制/生命周期/数据域或新旧缓存项之间共享。创建和查询只用该项的锁，发起 RPC 前已释放。同步调用、异步完成回调和下载流各自持有 Stub 引用，缓存项淘汰不打断在途工作；只持有 channel 的调用方不会反向保活已退出缓存的 Stub。请求、响应、ClientContext、取消订阅、截止时间和准入仍按次管理。缓存容量仍按 channel 计，额外常驻开销取决于各项实际用过的生成服务类型数。

固定 gRPC v1.76.0 的 `RpcMethod` 构造经 `Channel::RegisterMethod` 调用 `Channel::RegisterCall`，已登记的方法仍会取锁并查表。复用 Stub 避免每次重新登记整组方法。对照 `test/cpp/end2end/thread_stress_test.cc` 的共享 Stub 和独立 ClientContext，用本地 `transport_channel_cache` 与 `transport_rpc` 覆盖并发创建、跨域隔离、淘汰和回调完成。连接与重连仍由 gRPC 管理。

源码依据为 Spark v4.0.1 [TransportClientFactory.createClient/close](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java#L143)、[TransportChannelHandler](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/server/TransportChannelHandler.java#L139) 与 [TransportClientFactorySuite](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/test/java/org/apache/spark/network/client/TransportClientFactorySuite.java#L117) 的同对端串行/并发复用、不同对端、失活替换、factory 关闭及可选空闲关闭断言。采用按对端保留、有界每域池和分项创建锁；lemo 使用成员拥有引用加临时 LRU，保留一个 gRPC HTTP/2 channel/域，不复制 Netty、随机多连接池、Spark 的空闲超时策略或 fast-fail 重试窗口。gRPC 逻辑 channel 在连接失活后仍由框架重连，因此不照搬 Netty client.isActive 的句柄替换。未执行 Spark 上游测试。

临时LRU的命中splice、最旧项淘汰和在途共享引用存活约束，另对照固定DuckDB **v2.0.0**（提交 `d54cbbe3df17e8e5ce68312f483b4155836112aa`）的 `common/lru_cache.hpp::SharedLruCache::Get/EvictIfNeeded` 与 `test/common/test_lru_cache.cpp` 的LRU ordering、批量淘汰断言；不链接其缓存实现，不据此扩张gRPC生命周期。当前缓存用 `unordered_map` 索引，查找/删除平均 O(1)、最坏 O(C)；哈希桶可能保留扩容后的规模，条目上限不代表字节预算。临时容量降低时立即清退超预算项；有效对端持有项不计入临时容量。上游测试未运行；本地传输检查覆盖分域、命中刷新、缩容及淘汰后在途引用仍可调用，不将结构成本变化直接外推为真实集群吞吐。`transport_channel_lookup` 保留原上游集成的独立命中计量：128/1024/4096 项、每样本 65536 次命中、一次预热及五个样本；只测包含键格式化、锁、索引和共享引用的局部调用，不发起 RPC，不设性能门槛。

控制调用从入口设置总 deadline，覆盖 channel 获取、连接就绪等待与 RPC。客户端按 endpoint 和普通控制/生命周期类别分别准入：每端点普通控制最多 128 项、生命周期最多 32 项，每类全进程最多 4096 项；额度满立即返回 WorkerBusy，请求尚未发送，不阻塞等待额度。这些是调用数量保护上限，不是内存字节预算或已验证容量。普通同步适配入口使用控制类别；取消、关闭、结果续租/释放及 Worker 注册/心跳/状态通知显式使用生命周期类别和独立 channel，避免普通控制的额度或 HTTP/2 stream 饱和挡住生命周期请求。
每个活跃准入许可同时持有其准入状态；进程静态入口释放不提前销毁仍会被许可析构访问的互斥量、计数及等待通知。最后一个许可释放后才结束状态寿命。此所有权与固定 gRPC 1.76.0 `src/core/util/ref_counted_ptr.h` 及 `test/core/util/ref_counted_ptr_test.cc` 的最后引用释放原则一致，使用本项目既有 `shared_ptr`，不改变额度、状态权威或取消语义。

托管调度的 SubmitTask、TaskStatus、CancelTask，以及 Worker 注册、HeartbeatReport、TaskStatusUpdates 使用固定 gRPC 的原生 callback unary API。请求、响应、ClientContext、stub 和准入许可由每次调用的共享状态持有到终态回调；等待远端不占用通信工作池线程。gRPC 异步等待连接就绪，不另建无界 Outbox；完成回调只交付回复和唤醒所有者。注册线程分别推进最多一个心跳/注册调用和一个通知批次，心跳等待不阻止通知发送，通知回执按原注册关系应用。

PG、Catalog、CLI、直接节点探测及 Registry 清理仍保留同步接口；它们不因共用 channel 而成为异步调用。调用允许在期限内等待 channel 就绪；关闭 retry，transport 不主动重放业务请求；超时仍表示结果未知，不证明未执行或已终止。同身份 submit 的至多一次重试属于 Worker 客户端的派发适配，每次发送重新取得查询围栏许可，保留同一规范请求；Worker 继续负责去重。

文件使用独立 channel 和无进展超时：连接等待及连续未收到 chunk 超过原 timeout_ms 时取消流，不把短 RPC timeout 当成大文件的整体完成期限。每块检查调用方取消；文件系统调用本身不保证可中断。底层流控不替代暂存预算或 artifact reader 租约。

每条下载流用固定 gRPC 的 callback `Alarm` 登记到共享 EventEngine，不再创建本次下载专用 watchdog 线程。计时从 `read_artifact` 建立 context 后开始，覆盖 channel/stub 获取与连接、响应头等待；每次收到 chunk 后暂停网络等待计时，消费回调结束后为下一次 Read/Finish 恢复新的单调时钟期限。本地落盘、摘要消费时间不记作网络无进展；连接和未完成流仍有原期限保护。每流最多一个未完成 Alarm，进度更新不逐块排队新定时任务；原期限触发时复核最新进度，尚未到期则续设。超时仍只 `TryCancel` 本流，其他流的活跃流量不会延长期限；错误诊断保留 `watchdog_expired` 字段。退出先在同一流的锁下停止续设、取消 Alarm 并等待终态回调放弃 context，再销毁 RPC 上下文；不在计时回调执行用户消费或文件操作。续设失败取消本流并把原异常交回读取方，不能从 gRPC 回调逸出。

机制依据为固定 gRPC 1.76.0 `src/cpp/common/alarm.cc` 的共享 `EventEngine::RunAfter/Cancel`、`include/grpcpp/alarm.h` 的 Set/Cancel 顺序约束，以及 `test/cpp/common/alarm_test.cc` 的 CallbackCancellation、CallbackCancellationLocked、CallbackSetDestruction、CallbackSetInCallback。对照 Spark 4.0.1 `TransportClientFactory` 的共享 EventLoopGroup、`TransportContext` 的 IdleStateHandler 与 `TransportChannelHandler::userEventTriggered`；采用共享定时调度，保留本项目逐流无进展语义，不采用连接级 ALL_IDLE/关闭整个 channel，也不引入 Netty。上游测试未运行；本项目 `transport_rpc` 覆盖同 channel 的16条停滞/部分传输超时、并行长流持续进度、消费异常与暂存清理、连接尚未就绪时取消、慢消费不算网络停滞、消费结束后未成功结束的流仍超时且不发布；不据此声称物理多机或峰值容量已验证。

运行时对象按需创建，PG postmaster 不初始化 gRPC，backend 在 fork 后首次使用时建立自己的对象。已经初始化 gRPC 的进程不支持继续 fork 后在未 exec 的子进程调用 gRPC；不得把旧自研池的任意 fork 隔离承诺套用到新框架。PG 原有 C ABI、辅助线程、完成通知和信号归属保持。

## 服务端资源与关闭

服务使用 callback API；回调不执行阻塞角色操作或文件读取。只读取进程身份且不做锁等待/IO 的 health 在 callback 内直接返回；普通角色控制操作进入 6 线程、32 排队作业的工作池；成员上报、状态通知、取消、消费续租等生命周期操作使用独立 2 线程、32 排队作业的工作池；文件读取进入独立 4 线程、32 排队读取作业的工作池，终结清理优先排队且不被拒绝（每个已准入流最多一项），每个流仅一个 write 在途，write 完成后调度下一次读取。文件流最多接纳 36 个，超额明确拒绝。每 HTTP/2 连接最多 128 个并发 stream；该参数不等价于全服务连接或请求总上限。

服务可通过 `ServerOptions` 配置连接额度、普通控制线程和排队数，默认分别为 128、6、32；生命周期池使用 `lifecycle_threads` / `lifecycle_pending_limit`，默认 2 / 32。Master 另启用心跳报告专用池，固定默认1线程/32排队，由 `heartbeat_threads` / `heartbeat_pending_limit` 配置；其他角色默认 `heartbeat_threads=0` 不创建该池，向未配置的心跳类别派发属于服务组装错误并返回 INTERNAL。`RpcDispatch::Control/Lifecycle/Heartbeat` 显式选择服务端工作类别，只有 `HeartbeatReport` 进入心跳池；旧 `Heartbeat` 的回查仍走普通控制池。状态通知、取消和关闭仍走原生命周期池，不占心跳执行或排队份额；心跳池自身满时仍在执行handler前返回 RESOURCE_EXHAUSTED。这些配置为有界默认值，不是容量校准；Registry共享锁等剩余边界见[master问题](../../design/master.md#lifecycle-burst-budget)。成员管理 master 使用 32768、12、1024；连接额度使用固定 gRPC 的 `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`，listen backlog 由框架和操作系统管理，不保留旧 TCP 的显式 backlog 参数。

控制、生命周期、已启用的心跳和文件工作池共用内部 `transport_detail::WorkPool`。构造中部分线程创建失败时，先在锁内标记停止、唤醒等待线程，再在锁外 join 已创建的线程，最后保留原异常交给构造调用方；不能让仍可 join 的线程在异常展开时被直接析构。停服仍取消gRPC请求，`join` 同时等待已启用的心跳池退出；取消尚未执行的请求跳过handler，不进行续租。正常关闭仍排空已接纳作业，队列容量、文件终结清理优先级和角色状态权威不变。`transport_rpc` 通过内部 launcher 在第一个及后续线程创建点注入资源错误，检查原错误和线程退出；生产调用使用普通 `std::thread`，没有运行时故障开关。


心跳隔离依据固定 Spark **v4.0.1**（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `HeartbeatReceiver` / `CoarseGrainedSchedulerBackend.DriverEndpoint` 的 `IsolatedThreadSafeRpcEndpoint`，以及 `Dispatcher.registerRpcEndpoint` / `DedicatedMessageLoop` 的独立消息执行资源；`RpcEnvSuite` 的 `isolated endpoints` 检查阻塞endpoint不阻止另一endpoint回复，`HeartbeatReceiverSuite` 检查正常心跳、未注册/移除后的重新注册和到期。lemo 采用有界专用执行池，不引入JVM/Netty或无界消息队列；完整注册/inventory/资源版本校验、原子续租及ACK仍由Registry处理，不采用提前确认。`transport_lifecycle_burst` 使用受控handler检查状态积压下心跳推进、反向隔离、心跳自身队满、排队取消和停服排空；真实成员协议和Worker重试由 `membership_wire` / `cluster_registry` 覆盖，受控池测试不证明生产锁等待或万级容量。上游测试未运行。
异常依据核对 LLVM libc++ `llvmorg-18.1.8` 的 `libcxx/src/thread.cpp::thread::~thread/join` 与 `thread.thread.destr/dtor.pass.cpp`：未 join/detach 的线程析构会 terminate，上游测试明确观察该行为。采用本项目 `AsyncWorkPool` 已有的停止、唤醒及 join 收尾模式，不引入新线程运行时，也不将该测试解释为 gRPC 内核或所有角色线程的启动失败覆盖；未运行上游套件。

`publish_batch` 的整文件与 `publish_segments` 的整文件/区间/逻辑段映射混合批次先验证全部文件、逻辑覆盖、物理边界与 key，再在同一锁内检查冲突并登记，任一项失败不发布整个批次；该原子性不代表持久事务提交。远端长度不匹配返回 NetworkError，本地目标路径错误保持文件系统错误分类。

控制队列满或服务停止时返回 RESOURCE_EXHAUSTED；已取消且尚未派发的请求不执行 handler。已经执行的 handler 不因客户端 deadline 自动回滚。关闭服务取消 RPC，等待 callback/工作作业结束，再销毁服务资源。

一个 artifact 可由同一不可变文件中的多个物理段组成；段索引按逻辑偏移排序且共享只读，Download 仍只允许按 key 读取完整逻辑文件，客户端协议不变。同进程借用同时持有段索引和 reader 租约，逻辑随机读可跨段；布局边界见[物化输出](../../design/execution/shuffle.md#物化输出逻辑块与物理容器)。

`ArtifactPublication`也可持有不可变`ManagedBuffer`：文件与buffer二选一，buffer要求空路径、offset=0、无物理段索引、登记长度等于逻辑size。一个批次可以混合文件与buffer，全部校验成功才可见。本地借用返回持有相同内容的共享句柄，远端仍通过Download读取最多64KiB的字节chunk，线协议不增加介质或格式字段。buffer实现负责有界读取及驻留迁移，transport保留在途快照；文件戳与ctime复验只适用于实际文件。该接口不对内存内容承诺持久化，也不选择有效Attempt或负责重算。

普通及批量下载的磁盘读取缓冲由 [ServerOptions.artifact_read_bytes](../../../modules/foundation/transport/include/lemo/transport/server.hpp) 设置，默认 1 MiB，允许 64 KiB 至 1 MiB 的 64 KiB 整数倍。服务端仍拆成至多 64 KiB 的消息。读者持有、取消排空和资源计账见[执行边界开销](../../design/execution/shuffle.md#执行边界开销收敛)。

### 有界多块下载

`Transport.DownloadBatch` 是现有 Download 的增量接口：最多两个 key、总声明字节不超过 1MiB，响应按请求槽位依次发送数据及唯一结束帧（状态码/有界错误）。每条数据消息仍不超过 64KiB；零字节对象也须有结束帧，物理流中断只影响尚未确认的槽位。逐块成功不依赖后续块成功；收到长度匹配的成功结束后由 Shuffle 校验选中摘要及安装，才可供计算消费。完成回调发生在调用线程，不创建每批工作线程。

服务端复用原文件工作池、artifact reader、ManagedBuffer/物理段适配，按逻辑块计入原 36 项传输保护，逐块结束并释放读者；不能按“一批一个”放宽额度。取消、队满及停服沿原取消/排空合同，客户端返回或抛错前排空 RPC。文件计数及字节统计仍按逻辑 artifact 记账。旧节点明确返回 UNIMPLEMENTED 且未发数据时退回单块接口；普通网络失败不触发同地址隐式重试，不为批量请求额外探测 Inventory。

Shuffle 合批准入、逐块额度及主备/DAG 边界由[Shuffle 读取合同](../../design/execution/shuffle.md#有界-shuffle-批量获取)维护。原 Download 保持现有语义；这不是新格式或流式 Exchange。

查询客户端统一通过 [Master 结果游标](frontend-master.md#分区结果与结果游标)读取。Shuffle 等内部数据仍使用文件传输接口。

artifact 删除仍分撤销与排空：撤销后拒绝新读，在途流持有 reader，文件关闭并结束流后释放；最后一个已撤销 reader 在传输锁外通知业务所有者重试清理。不能提前删除 payload 或归还上层额度。

本地 artifact 携带已发布 SHA256 时，身份、大小或 mtime 变化拒绝读取；不论文件戳是否相同，每次文件借用均先取得原有 reader，再在传输锁外计算已发布逻辑区间的摘要（连续段或离散段），并核对扫描前后的文件身份戳。mtime/ctime即使包含纳秒字段也可能在同一时钟粒度内不变，不能作为跳过内容校验的依据。ctime单独变化（如结果保留硬链接的创建/删除）且内容相同仍可成功借用；摘要不符、核验中变化、失败或取消均释放本次 reader，不更新成功登记戳，不绕过撤销/排空。取消沿有界摘要读取循环检查；本地 Shuffle 可在扫描时暂存逻辑字节，仅在成功核验后使用，详见[Shuffle 读取合同](../../design/execution/shuffle.md)。不可变buffer继续复用发布回执，没有登记或没有摘要的旧文件调用方仍承担原有完整校验责任。指纹实现由独立 `lemo_fingerprint` 基础库共用，不引入存储访问或 DuckDB 依赖。

`connection_stats()` 返回请求次数、活跃控制 handler、活跃文件流；不再声称观测真实 TCP accept 数或 idle socket。`Transport.Stats` 以整数成员返回 files_sent/bytes_sent/executions。

当前使用内部明文 gRPC，没有新增 TLS、对端认证或自动服务发现。incarnation/registration 是业务围栏，不是密码学身份。TLS 部署策略不在此次传输替换范围内。

`Transport.ProcessInfoResponse.logging_status` 是可选兼容的 JSON 诊断字符串，提供当前进程日志队列的接纳、拒收、写入失败及待写计数，具体语义见[运行事件日志格式](../runtime-observability.md#运行事件日志格式)。不参与进程身份或恢复判定。

## 广播对象生命周期

Worker `BroadcastLifecycle` 请求携带 incarnation、query_id、id、version 和 destroy 标志。false 表示驱逐本地副本且保留获取资格，true 表示围栏该精确版本后回收；回复 `closed`/`draining`；draining 也可能表示未取得清理 claim，不能当作围栏已安装或删除完成。该 claim 与查询/注册清理串行，避免查询关闭后的退役标记复活。读者/加载排空及删除失败重试归 Worker 缓存；调用方负责停止新版本绑定。RPC 不改变 OutputTracker 或组织重算，当前无跨 Worker 广播副本服务，详见[通用 Broadcast](../../design/execution/shuffle.md#通用-broadcast-对象共享与生命周期)。

### Download 的本地取消订阅

`RpcClient` 的 Download 使用 `CancellationContext` 保留同步检查及进程内通知 token。创建 ClientContext 后先登记 TryCancel 回调再发起读取；取消已先发生时立即投递，阻塞 Read/Finish 由 gRPC 取消唤醒。订阅先撤销并排空，再销毁 ClientContext；取消后仍 Finish/退出读取，检查取消再翻译网络状态，避免把主动取消变成 FetchFailed 或备用副本重试。其他请求继续复用原 channel，线协议、idle/total timeout 和文件原子发布未变化。TryCancel 是尽力取消，不能替代读取退出/线程 join 或提前释放上层额度。

核对 gRPC v1.76.0（`f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）的 `ClientContext::TryCancel`、`sync_stream.h` 的 `ClientReader::Read/Finish` 及 `CancelRpcBeforeStart` 测试；采用单 RPC 取消和调用前取消语义，未运行上游测试。lemo 的真实流测试分别观察空闲流、收到部分数据后的取消、先取消再调用，以及同 channel 其他流继续完成；最终结果以本次测试报告为准。

观察/结果消费的unary RPC可携带进程内CancellationContext，登记单ClientContext的TryCancel；调用结束或完成回调前撤销并排空订阅，再交付结果/异常。取消分类先于网络错误翻译。默认无token调用保留原语义，生命周期清理不继承消费的停止token；不关闭共享channel、不改变线协议、准入额度或deadline。异步调用仍由原gRPC回调执行完成，不新增每请求线程。

Artifact 下载流额度不足返回 RESOURCE_EXHAUSTED，服务停止返回 UNAVAILABLE；消费者的有限重试、等待归还额度与失败边界见[下载繁忙与背压](../../design/execution/shuffle.md#shuffle-download-busy)。普通 RPC 的 WorkerBusy 分类不改变。

## Remote12 与 ShuffleMetadata

共享读取从 `LEMO_REMOTE 12` 起编码，在 scan_keys 后增加 `shuffle_reads`。每项为逻辑 input、tracker endpoint、不可变 snapshot token、生产 stage/port/exchange、map_begin/map_end、bucket_begin/bucket_end、broadcast 标志。逻辑输入是无文件地址的类型化占位，不携带 map 块清单；broadcast 仅选择既有接收缓存。客户端须确认 Worker 的 `remote_protocol >= 12`，未知能力先探测。共享读取是必需输入，能力不足时拒绝提交。

`Cluster.ShuffleMetadata` 请求包含 query、完整 read、offset、count（1..128）；回复包含相同 snapshot/offset、精确 total、连续块页。块包含选中 producer Attempt/incarnation、port/bucket/snapshot、位置/字节、SHA-256、empty证明。Master只服务原 immutable lease；Worker验证游标、数量、查询/Stage/端口/桶身份及哈希格式，非空块走原下载和内容校验。缓存、AQE和生命周期见[共享依赖](../../design/execution/shuffle.md#shared-shuffle-dependencies)。

Fetch类型的 `TaskFailure.shuffle` 可携带上述精确块身份，必须与逻辑 input及原snapshot/范围匹配；其他失败类型不得携带。DAG仍拥有选中输出失效与Stage重算，metadata RPC不改变选中Attempt。此扩展只传元数据，不是新行格式或本地计算协议。

下载的 UNAVAILABLE、DEADLINE_EXCEEDED 及本流 watchdog 触发的 CANCELLED 在本进程保留为可重试 I/O 类型；NOT_FOUND、DATA_LOSS、摘要/长度错误及调用方取消不因此获得传输重试资格。最后一次成功 OnWriteDone 后直接结束流，不再将纯结束操作放入文件 I/O 队列；仍要求客户端取得成功 Finish 并通过长度及选中摘要校验。

## 通用 RPC 连接生命周期

内部通信采用 gRPC，按控制、生命周期和数据访问分域复用 channel。连接建立、多路复用、流控与故障重连由框架负责；同步/异步调用、deadline 和关闭按本页相应合同执行。传输不自动重放业务请求，超时仍表示结果未知，由原状态所有者核对。角色身份和业务围栏不依赖连接是否复用，暂存预算、摘要、reader 排空、候选输出选择和结果租约仍由各自所有者管理。
