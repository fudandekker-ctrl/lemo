# 内部通信统一迁移到 gRPC

## 范围与状态

本文保留迁移时的源码依据及验证范围。初始传输替换基线为 `c15b1ce`；类型化业务接口的实现基线为 `e72d387`。内部网络统一使用 gRPC，包括业务方法、结构化计划/Task/结果/元信息，以及 artifact 文件流；不保留 command/body 或 status/body 信封。PG 客户端、S3/HDFS、表格式本机适配，以及 Task/Attempt、成员、输出选择、事务和恢复权威保持。保存计划、检查点、事务日志和本地 C ABI 的独立格式不是网络消息。

契约唯一维护于[transport](../reference/protocols/transport.md)。旧内部端点不兼容，需要协调升级；不长期保留第二套 transport。

## 固定上游与实际检查

采用 gRPC `v1.76.0` / `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`。`scripts/bootstrap_grpc.py` 核对固定提交的官方归档 SHA-256 及解包源码 provenance，依赖版本取自所需 submodule gitlink，不使用系统任意版本。BoringSSL同一固定提交的Gitiles归档存在动态tar元数据，改用官方GitHub镜像同一提交的固定SHA归档，源码树等价核验见下节。保留main的可选完整归档树摘要校验能力，但当前BoringSSL pin仅配置固定归档SHA，不启用摘要替代。依赖属于每个 checkout，主 C++17 与独立 metadata C++23 分别编译。

已检查固定源码：

- `examples/cpp/route_guide/route_guide_callback_server.cc`：`CallbackService`、只读短操作的 `DefaultReactor::Finish`、`ServerWriteReactor`、`StartWrite`→`OnWriteDone`→下一项、`Finish` 和 `OnDone` 删除生命周期。
- `test/cpp/end2end/client_callback_end2end_test.cc`：UnaryReactor、ResponseStream 取消、TryCancel 及终态回调；`test/cpp/end2end/end2end_test.cc`：服务建立、deadline/取消和代理 ClientContext。
- `include/grpcpp/support/server_callback.h` 的 Finish/OnDone/OnCancel 约束、`include/grpc/impl/channel_arg_names.h` 的 retry 开关，以及 `cmake/protobuf.cmake`、`cmake/abseil-cpp.cmake`：module provider、生成器目标及依赖归属。
- `doc/fork_support.md`：该文针对 Python/core 的 pre-fork 限制与 after-fork 使用方式；不把它当作任意 C++ fork 安全证明。PG 须以实际 backend 路径验证。

采用框架的 HTTP/2、多路复用、deadline、流控和取消；保留项目有界业务工作池、artifact reader、配额、身份检查和未知结果核对。阻塞磁盘/角色操作不放入 callback reactions。zlib 采用固定源码的 RENAME_ZCONF=OFF 保持共享源码只读，并向其目标传递上游检测的 Z_HAVE_UNISTD_H，等价于生成配置头的功能宏；不改依赖源码。没有引入框架自动业务重试，没有将流结束等同于任务终止或结果提交。

尚未证明：跨平台与物理多机性能、TLS、任意混合版本升级、初始化后未 exec 子进程调用安全、gRPC 内部全部资源的全局硬上限。底层采用 gRPC 自身通信机制；异步控制只适配下节所列 Spark 组织方式，不声明迁移其完整 RPC 或 Shuffle 实现。

## 异步控制调用的源码对照与适配

基线 `7a2a356` 的托管调度通过 `AsyncWorkPool` 包装同步 `NetworkClient`，控制线程不等待，但每个远端响应占用一个工作线程；所有 unary 还共用进程级 128 个等待额度。Worker 注册线程依次等待心跳与状态通知。此处只迁移托管任务通信和 Worker 主动成员通信，保留 PG、Catalog、CLI、直接节点探测、Registry 清理和结果文件读取的现有同步入口，不声明所有调用已经异步化。

实际检查的 Spark 上游为 `v4.0.1`：

- [NettyRpcEnv.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rpc/netty/NettyRpcEnv.scala) 的 `postToOutbox/askAbortable`、按地址 Outbox、超时完成，以及独立文件下载 factory。
- [Outbox.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rpc/netty/Outbox.scala) 的 `RpcOutboxMessage.sendWith/onTimeout/onAbort` 与连接等待、发送队列；[TransportClientFactory.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java) 的按对端 client pool；[TransportClient.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClient.java) 的异步 `sendRpc`。
- [Dispatcher.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rpc/netty/Dispatcher.scala)、`Inbox.scala`、`MessageLoop.scala` 的 endpoint 邮箱、共享/独立消息循环；[NettyRpcEnvSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rpc/netty/NettyRpcEnvSuite.scala) 的端点与消息测试。未运行 Spark 测试，不将其结果作为本项目证据。

实际检查固定 gRPC `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6` 的 `examples/cpp/helloworld/greeter_callback_client.cc`、`include/grpcpp/support/client_callback.h::CallbackUnaryCallImpl` 和 `test/cpp/end2end/client_callback_end2end_test.cc` 的 `CancelRpcBeforeStart`、`UnaryReactor` 与取消终态测试。采用生成 stub 的 `async()` unary 调用，所有请求/响应/context 存活至完成回调；deadline 仍表示未知，不表示服务端动作回滚。

适配保留 gRPC 的连接就绪队列、HTTP/2 和重连，没有复制 Spark 的 Netty 运行时或无界 LinkedList。每端点/类别及每进程/类别有明确在途上限，满时发送前拒绝；普通控制、生命周期和文件分 channel。数值和接口契约只维护于[transport](../reference/protocols/transport.md)，这些上限尚不是容量校准结论。

调度回调只交付 Future、固定 Attempt 的邮箱事件和唤醒提示，状态应用、资源释放与输出选择仍在原控制线程。提交回执丢失时只重试同一请求一次；每次调用都非阻塞尝试取得 `DispatchFence` 共享许可，终态锁忙时按 Busy 延后，许可保留到回执完成，取消关闭入口并排空许可，因此不能在取消已接受后重新开始发送。查询 detach 等待所属异步 Future；未知取消和未知终止仍保留远端占用可能性。Worker 注册线程独立推进心跳与通知 Future，旧注册的通知 ACK 不确认新注册的数据；关闭时排空最多一个注册/心跳及一个通知调用。

直接组件验证包括：128 个挂起请求时同对端生命周期和其他对端继续工作、超额发送前拒绝、deadline 后额度复用、12 个查询同时挂起发送而不耗尽 8 个工作线程、同请求重试、Busy/非法 ACK 分类、关闭围栏拒绝发送及取消排空。真实 Coordinator 取消与网络/成员交接由对应注册入口验收；最终实际运行结果应以 runner 报告为准，不从上述测试清单推断通过。未验证物理多机容量、TLS 或所有 gRPC 内部缓冲的总内存上限。

## 类型化业务接口与输入完整性

`Transport`、`Worker`、`Cluster`、`Catalog`、`Metadata` 由明确的方法/请求/响应组成。values.proto 表达 Schema、表达式、LocalPlan、BoundPlan、Task、清单与资源；不把旧文本放回新的 bytes 字段。gRPC 仅传送本身有字节语义的文件块、结果单元格及明确不透明的连接器上下文。具体职责和限制只维护在[transport](../reference/protocols/transport.md)及各角色协议。

采用固定 gRPC 的类型化 Stub/CallbackService、ClientContext 总 deadline、TryCancel、DefaultReactor/Finish 生命周期；阻塞工作继续进入原有有界池，生命周期控制与普通控制适度隔离。channel 默认缓存 128 项，可在首次使用前配置；淘汰不撤销在途引用。客户端不添加框架业务重放，服务端不把 deadline 当作回滚。

实际重新检查 gRPC 固定提交的 `examples/cpp/route_guide/route_guide_callback_server.cc`、`include/grpcpp/support/server_callback.h`，以及 `test/cpp/end2end/client_callback_end2end_test.cc` 中的类型化调用、取消及终态测试。没有迁移 Spark RPC，也没有检查 gRPC TLS/认证或物理多机性能实现。

Shuffle 对照 Spark 4.0.1 的 `core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` 及同路径测试 Suite：损坏块不能作为成功输入，FetchFailed 必须保留块/生产者身份并交原调度恢复。这里沿用已有不可变文件 SHA-256、输入索引和 DAGScheduler 失效路径，不引入 Spark 的 Netty、checksum 诊断 RPC 或另一个 Attempt 权威。所有 Exchange 输入的摘要从 Tracker 经 SubmitTask 到 Reader，缓存资格另行表达；在下载、流水消费及缓存之前校验。保存 Remote v8 和已有检查点读取代码也核对全部输入摘要；这不恢复已退出 master 的查询接管能力。当前运行时仍按既有 DAG/Attempt 处理 FetchFailed，进程重启恢复不在此次验收范围。

BoringSSL 固定提交未升级，整合时保留 main 已核验的官方 GitHub 镜像归档与统一归档树校验实现，撤去本分支重复的内容摘要实现；主 C++17 与独立 C++23 仍分别编译，不复用另一活动 checkout 的构建对象。

类型化迁移的聚焦验证已覆盖普通 Shuffle 同长度损坏拒绝、无摘要输入拒绝、控制队列隔离、缓存引用淘汰、结果游标、成员上报/重连、Worker 资源、PG Catalog 响应丢失、元信息事务/故障和工具适配。模块边界、文档链接与 runner 契约检查通过；迭代报告按各自制品解释。最终验收使用完整注册集合，因为这次改变公共 transport、计划/Task/结果表示及全部角色消费者，无法仅凭局部入口限定交互影响。

以下历史报告只证明原传输制品，不能合并声称新协议已经全仓通过。

## 类型化迁移最终验证

环境为 macOS ARM64、本机回环、多进程 PG/master/Worker；主程序 C++17、独立 Metadata C++23 分别构建。全部准备、注册与执行经 `scripts/run_tests.py`，构建作业和测试资源槽位均为 4，未改变数据量、故障强度和超时。

- 完整集合报告：`runs/test-runner/20261029T163103Z-fbd5764a/report.json`。116 个主入口中 115 通过，独立 Metadata 2/2、辅助入口 7/7 通过；共 124/125。transport_rpc 在原 60 秒限制内以 46.89 秒通过。覆盖计划/Task/结果、PG 类型和查询语义、成员与资源、响应丢失、Shuffle、原生 Catalog/Metadata、HDFS/S3/Iceberg/Hudi、Console 及模块/部署/文档/runner 检查。
- 唯一失败为 cluster_service 在等待四个全局预留时错过观测窗口。保留的事件显示两组任务确有约 0.29 秒同时运行；逐次启动 CLI 查询会错过这一短窗口。仅将该小段提交/成员观测改为复用同一类型化连接，保留原 500000000 行 range 工作量、Worker SIGKILL、重试、旧 Attempt 排除及全部断言。
- 最终专项报告：`runs/test-runner/20261029T164642Z-114bb2ba/report.json`，cluster_service 以 22.44 秒通过。所用 lemo、cluster_service_fixture、aggregate_contract_fixture 的 SHA-256 均与完整报告一致；最后没有改变生产实现，因此复用完整集合中其他 124 项证据，没有重跑全套。不能将这两个报告描述成“一次完整回归全绿”。

剩余边界：没有验证物理多机或万级节点性能、Linux 发布包、TLS/认证、混合版本升级，也没有启用已退役的 master 重启查询接管测试。固定上游及采用/保留差异见上文；本次不声称迁移 Spark RPC 或整个 Shuffle 实现。交付分支为 `codex/typed-grpc`，实现已提交，合并与后续验证见下文；未推送。

## 初始传输替换的历史验证

环境为 macOS ARM64，本机 loopback，多进程 master/Worker/PG 及独立 C++23 元信息服务；主构建 Debug，独立服务 Release。全部准备、注册与执行均经 `scripts/run_tests.py`，构建作业 8，最终回归测试资源槽位 4，保持原数据量、故障与超时。

- 完整集合：113 个主入口中 112 个通过，`transport_rpc` 在并行负载下超过原 60 秒；独立 metadata 2/2 通过；辅助检查 6/7 通过，deployment 的旧准备契约断言失败。原始报告为 `runs/test-runner/20261029T122154Z-933e0baa/report.json`。主机同时存在其他工作树的高负载作业，没有停止或修改这些作业；不将超时单独归因为框架或主机。
- 最终变更仅针对两项问题：不涉及业务锁/IO 的 health 直接以 DefaultReactor 完成，角色业务 handler 继续走原有界池；部署准备显式选择 native 制品与 module-boundaries 注册，不再借用已经需要 grpcio 的 Worker Python fixture。
- 最终专项：`transport_rpc`、`network_lifecycle`、`cluster_registry`、`network_cluster`、`pg_network_frontend`、`console_resident`、`metadata_runtime` 和 deployment 全部通过，报告为 `runs/test-runner/20261029T124019Z-580039fb/report.json`。deployment 内含 9 个契约用例；transport 保留 60000 次串行调用、并发隔离、队列上限、deadline、未知结果不重放、4 条阻塞文件流下的控制请求、取消排空、owner 清理等待及重连，完整入口 42.65 秒通过，原 60 秒期限不变。
- 另有 `worker_resources`、`worker_local_plan`、`pg_resident_catalog`、`internal_tables` 的聚焦通过证据。事务提交前后丢失响应仍核对原操作事实，没有改变提交或恢复权威。

没有在最后 health/部署准备调整后重跑整个集合：其余业务 RPC、文件流、角色 codec、规划、执行与事务逻辑相对完整回归制品没有变化，复用原报告对应证据；新 health 路径及启动/注册/重连消费者在最终专项制品中验证。不要把两个报告合称为“最终代码一次完整回归全绿”。报告各自保留源码与制品摘要。

未验证物理多机、Linux 发布包或吞吐/峰值内存收益。旧 CSP1 节点需要协调升级；PG 客户端协议、外部存储协议与表格式本机子进程接口不变。迁移提交为 `9df9e62`，未推送。

## 与 main 整合

保留 main 的成员 lease/report 围栏、Worker 资源和暂存清理、artifact 批量原子登记。原下载连接池由 gRPC data channel 复用承接；成员压力工具切换同一 gRPC 服务。检查固定上游 `src/core/server/server.cc` 的 ConnectionQuota 和 `channel_arg_names.h`，以公开 incoming connection 参数保留服务连接额度，POSIX backlog 由框架读取系统配置。新增本地真实 master/双模拟 Worker 检查；远端万级 gRPC 尚未验证。

整合制品验证：`runs/test-runner/20261029T145317Z-0c3c4237/report.json`，主入口 10/10（transport_rpc、worker_local_plan、worker_node、worker_resources、cluster_registry、cluster_membership_scale、cluster_membership_gc、membership_wire、cluster_service、pg_network_frontend），独立 metadata_runtime 1/1，deployment/documentation/resident_binding/runner 4/4 辅助入口通过。新 membership_wire 覆盖反向 inventory、lease 注册、report 心跳、重连与过期身份拒绝；不代表万级容量验证。main 未改动的规划/执行代码复用其已有验证，不额外重跑完整业务集合。

## 固定提交的归档校验

BoringSSL 仍固定 `c63fadbde60a2224c22189d14c4001bbd2a3a629`。Gitiles 的动态归档包含生成时刻的 tar 时间戳，两次获取的归档摘要不同，不适合作为固定下载摘要；改用官方 GitHub 镜像同一提交的 codeload 归档，SHA-256 为 `b717df72df0023933a729bac00fa422a222949cfa84eb8500f3a9af34441fb6e`。实际读取官方提交 JSON，并对归档逐文件计算 Git blob、文件模式、符号链接及目录 tree，Gitiles 和 GitHub 归档重构出的根树均为 `57f4b84b333d2a25f062fb271861813c64edc092`，与官方提交完全一致。此调整不升级提交、不跳过校验，也不修改 gRPC/BoringSSL 运行机制；bootstrap 仍只接纳固定归档 SHA-256，并记录展开源码 provenance。

## 单端点 incarnation 唯一性修正

固定gRPC1.76.0的`src/core/lib/iomgr/tcp_server_posix.cc::tcp_server_create`与
`src/core/lib/event_engine/posix_engine/tcp_socket_utils.cc`默认按平台支持开启SO_REUSEPORT；
本项目原ServerBuilder未覆盖。上游`test/core/surface/server_chttp2_test.cc::AddSamePortTwice`
显式设置`GRPC_ARG_ALLOW_REUSEPORT=0`后要求重复监听失败。
`src/cpp/server/server_cc.cc::ShutdownInternal`与`src/core/server/server.cc::StopListening`
则停止监听、发送GOAWAY并等待关闭；不能据源码假定已析构server仍活跃。

本机诊断`runs/test-runner/20261029T202701Z-4585a0f7/endpoint-probe.log`证明两个活跃
NetworkServer可接受同一endpoint，32个新独立连接全部命中第二incarnation。
这违反现有endpoint唯一对应活跃incarnation以及endpoint-keyed缓存Channel的前提。
修正为ServerBuilder显式`GRPC_ARG_ALLOW_REUSEPORT=0`；保留客户端Channel缓存及其本地subchannel pool，
不改变协议、状态权威、超时、重试或恢复策略。临时artifact路由trace已删除。

永久聚焦测试`transport_endpoint_reuse`使用`--endpoint-reuse-only`：要求重复bind拒绝，
原server控制/文件读取保持正确，stop/join后同端口replacement可通过已有控制和数据Channel读取新身份/内容。
准备报告`20261029T202855Z-f8f3d1ad`通过；运行报告`20261029T202915Z-7407a357`
中，端点合同、完整transport、旧typed执行、原生INSERT及raw/子查询网络交互通过。

此前typed_execution两次外部源读取分别报CANCELLED和unknown-or-retired，后续带trace一轮通过；
上述probe仅证明一个可造成错误路由的端点漏洞，尚未证明它是这两次失败的根因。
不以单轮通过关闭该诊断，也不通过提高超时或放宽断言取得通过。

## 短命 artifact 服务 / Channel 缓存诊断

`20261030T000728Z-92341539` 的native PG长case在尚未注入相关故障的源输入读取中，
1329字节artifact于3004ms、收到0字节、watchdog_expired=1失败；endpoint为127.0.0.1:50010，
来源为 `runs/pg-resident-2byrcs_i/coordinator.log:8590`。这不是已证明的文件缺失、
REUSEPORT回归或恢复权威问题。该故障来自已退役的 master 输入 depot；当前保留通用 artifact 服务的连接缓存与端点重入反例，服务仍用于 Worker Shuffle 和结果传输。

合并前故障制品的 `RpcClient::download` 在cache lookup及本地输出准备之前启动原3秒进度watchdog，
`rpc_pool.cpp::stub_for`当时在全局锁内维护默认128项Stub LRU，淘汰可释放其Channel引用。
失败诊断现区分lookup开始/完成、锁等待、cache hit/miss、淘汰endpoint与耗时、
Channel创建、同步Download reader创建、首次Read完成及首次数据时刻；只输出有界元数据。
没有调用额外WaitForInitialMetadata、预热连接或改变Channel持有/销毁顺序。
同步Read隐式处理header，因此该阶段不伪称独立header回调。
`LEMO_QUERY_TRACE=1`仅供诊断fixture选用，服务端才记录entry/首次dispatch，默认不逐RPC日志。

新增登记 `transport_artifact_churn`（`transport_rpc_test --artifact-churn-only`）：同一client进程读取160个不同短命depot的
1329字节artifact并校验内容/身份，跨128项缓存门槛；再复用同一port/client验证16个incarnation。
每次publish/download/stop/join均沿现实现，保持3000ms、无RPC retry及原reconnect backoff。
`20261030T001541Z-3a9aae8e`中churn通过（4.09秒），endpoint复用通过（1.20秒）；未复现不自动证明长PG失败已解决。

固定gRPC **1.76.0** 实读 `src/cpp/client/channel_cc.cc::Channel::~Channel`、
`src/core/lib/surface/channel.cc::grpc_channel_destroy` 的ExecCtx、
`src/core/client_channel/client_channel.cc::Orphaned` 的异步work_serializer清理、
`backup_poller.cc` 默认5000ms。它们界定待观察阶段；尚未据此证明LRU析构阻塞或backup poller导致本次失败，
不通过改轮询间隔、超时、重试或状态权威掩盖未明原因。

### 跨进程诊断补充

同进程churn通过不能覆盖独立 artifact server / Worker client的隔离运行时。
新增 `transport_artifact_cross_process`（`transport_rpc_test --artifact-cross-process-only`）：
父进程不启动server，以posix_spawn/exec启动同binary专用child，文件ready/stop IPC交接，
没有fork-after-gRPC或RPC预热。16个child依次占用同endpoint，必须不同incarnation；
每次先下载1329字节并精确核内容，再校验控制身份，仍3000ms/noRetry。
失败保留ordinal、endpoint、child日志与已有下载phase诊断；`20261030T002833Z-8bdc075d`通过（5.50秒），未复现原PG故障。

实读1.76.0 `backup_poller.cc:65`：禁用条件为EventEngine client、listener、DNS三实验同时开启；
`experiments.cc`三者默认true，旧 `client_channel_filter.cc`仍有backup poll调用，
新 `client_channel.cc` watcher的interested_parties返回nullptr。因此不能单凭默认5000ms
断言本构建实际依赖backuppoller，也未证明同进程server poller掩盖了问题。
本fixture只隔离进程拓扑，不改实验配置；通过或失败均须结合真实phase进一步定位。

`20261030T004221Z-0f8008e5`在主机较低负载下，transport_rpc原60000次RPC/60秒限制通过，documentation通过。此前两次同强度超时发生时观测到其他工作树构建/测试竞争；这说明当前制品可在原限制内通过，不据此反推此前PG下载故障也由负载导致。

## 类型化接口与最新 main 整合（2026-10-30）

类型化实现提交为 `a487d0e`。整合 main 至 `0b34bc5`，保留其有序 TaskSet/有界事件派发、Shuffle 直接文件/分段容器及可选分区缓冲、共享 grouping-sets 输入和归档校验；不恢复通用 Call 或文本网络信封。分段输出按原 MaterializedShuffleBlock 计算摘要，类型化响应只传摘要值；主角色、输出选择和事务权威不变。新调度夹具采用既有测试专用类型化适配器，分段消费夹具补齐选中输出摘要。固定 BoringSSL 提交沿 main 的官方镜像固定归档 SHA 校验，撤去分支重复实现。

整合报告：`runs/test-runner/20261029T235915Z-e7ed4d26/report.json`，21 个主入口、独立 metadata_runtime 及 deployment/documentation/runner 3 个辅助入口全部通过，共 25/25。主入口为 transport_rpc、worker_local_plan、shuffle_materialization、partitioned_output_types、master_control、scheduler_scale、scheduler_retry、cluster_registry、membership_wire、cluster_service、consumption、result_cursor、plan_service、network_cluster、network_lifecycle、typed_execution、bound_plan、pg_gateway、pg_network_frontend、console_resident、module_boundaries。transport_rpc 为 46.56 秒，保持原 60 秒期限；调度规模和 Shuffle 制品测试保留原负载与故障。构建与测试并发均为 4，主 C++17 和独立 C++23 在本 worktree 各自构建。

此次只补齐新调度/Shuffle 存储与类型化 RPC 的交互、最新 grouping-sets 计划及冲突改动的证据；未受影响的 SQL/存储集合复用前述完整验收与各 main 提交的独立边界，不因合并重复完整集合。测试完成后只补充本验收记录。运行环境仍为 macOS ARM64、本机多进程；不外推到物理万级集群、Linux 发布或混合版本。整合结果仅保存在本地，未推送。

### 同步 main 06eb274 后的机制基线

本次同步包含main `a487d0e` 的类型化RPC调整。`rpc_pool.cpp::channel_for`现在统一缓存
`shared_ptr<grpc::Channel>`，按endpoint与data/control通道区分；类型化unary调用与
artifact `stub_for`共享此机制，后者每次由已取得的Channel创建生成Stub。
缓存默认128，可通过既有配置调整容量；淘汰只丢缓存引用，活跃调用/显式保留Channel的持有者不失效。
这些是main既有机制的保留，不是针对此前3秒故障提出或证明的修复。

下载phase诊断已接到Channel lookup：`cache_hit`和evicted endpoint现在描述Channel缓存，
`stub_ready_ms`还包括从Channel构造本次Stub的时间。没有增加RPC预热、重试、超时、
WaitForInitialMetadata或第二份缓存；REUSEPORT=0、端点替换/churn/跨进程fixture保留。
合并后的类型化RPC状态映射及共享Channel容量/retained-reference测试也保留，当前整合制品待统一验证。

1329字节、3.004秒故障与之后127.921秒成功trace均属于合并前制品；不能把旧报告作为
本次整合制品已复现或已修好的证据。`received=0`只表示错误报告时的已验收字节计数，
须结合first_read/first_data区分网络响应、本地取消/写入等阶段，不能单独认定未收到首块。
即使新机制后的聚焦测试通过，旧失败根因仍标未确定；新失败应保留本制品revision与同key阶段日志。
