# 内部通信统一迁移到 gRPC

## 范围与状态

基线为 `c15b1ce`。统一替换项目自有 CSP1 transport，包括控制消息和 artifact 文件流；不改变 PG 客户端、S3/HDFS、外部表适配协议，也不改变 Task/Attempt、注册、选中输出、事务和恢复权威。现有角色消息编码保留在 gRPC bytes 字段中。迁移源码已实现；下面分别记录完整回归与最终受影响制品的专项验证，不将本机功能验证作为部署或性能证明。

契约唯一维护于[transport](../reference/protocols/transport.md)。旧内部端点不兼容，需要协调升级；不长期保留第二套 transport。

## 固定上游与实际检查

采用 gRPC `v1.76.0` / `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`。`scripts/bootstrap_grpc.py` 核对固定提交的官方归档 SHA-256 及解包源码 provenance，依赖版本取自所需 submodule gitlink，不使用系统任意版本。BoringSSL同一固定提交的Gitiles归档存在动态tar元数据，改用官方GitHub镜像同一提交的固定SHA归档，源码树等价核验见下节。保留main的可选完整归档树摘要校验能力，但当前BoringSSL pin仅配置固定归档SHA，不启用摘要替代。依赖属于每个 checkout，主 C++17 与独立 metadata C++23 分别编译。

已检查固定源码：

- `examples/cpp/route_guide/route_guide_callback_server.cc`：`CallbackService`、只读短操作的 `DefaultReactor::Finish`、`ServerWriteReactor`、`StartWrite`→`OnWriteDone`→下一项、`Finish` 和 `OnDone` 删除生命周期。
- `test/cpp/end2end/client_callback_end2end_test.cc`：UnaryReactor、ResponseStream 取消、TryCancel 及终态回调；`test/cpp/end2end/end2end_test.cc`：服务建立、deadline/取消和代理 ClientContext。
- `include/grpcpp/support/server_callback.h` 的 Finish/OnDone/OnCancel 约束、`include/grpc/impl/channel_arg_names.h` 的 retry 开关，以及 `cmake/protobuf.cmake`、`cmake/abseil-cpp.cmake`：module provider、生成器目标及依赖归属。
- `doc/fork_support.md`：该文针对 Python/core 的 pre-fork 限制与 after-fork 使用方式；不把它当作任意 C++ fork 安全证明。PG 须以实际 backend 路径验证。

采用框架的 HTTP/2、多路复用、deadline、流控和取消；保留项目有界业务工作池、artifact reader、配额、身份检查和未知结果核对。阻塞磁盘/角色操作不放入 callback reactions。zlib 采用固定源码的 RENAME_ZCONF=OFF 保持共享源码只读，并向其目标传递上游检测的 Z_HAVE_UNISTD_H，等价于生成配置头的功能宏；不改依赖源码。没有引入框架自动业务重试，没有将流结束等同于任务终止或结果提交。

尚未证明：跨平台与物理多机性能、TLS、任意混合版本升级、初始化后未 exec 子进程调用安全、gRPC 内部全部资源的全局硬上限。此次不声称迁移 Spark RPC 或 Shuffle 实现；采用的是 gRPC 自身通信机制。

## 验证结果与边界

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

## 短命来源 depot / Channel 缓存诊断

`20261030T000728Z-92341539` 的native PG长case在尚未注入相关故障的源输入读取中，
1329字节artifact于3004ms、收到0字节、watchdog_expired=1失败；endpoint为127.0.0.1:50010，
来源为 `runs/pg-resident-2byrcs_i/coordinator.log:8590`。这不是已证明的文件缺失、
REUSEPORT回归或恢复权威问题。协调器先启动depot并publish，再派Task；cleanup才stop/join。

当前 `RpcClient::download` 在cache lookup之前启动原3秒进度watchdog，
`rpc_pool.cpp::stub_for`在全局锁内执行128项LRU淘汰与Channel创建。
失败诊断现区分lookup开始/完成、锁等待、cache hit/miss、淘汰endpoint与耗时、
Channel创建、同步Download reader创建、首次Read完成及首次数据时刻；只输出有界元数据。
没有调用额外WaitForInitialMetadata、预热连接或改变Channel持有/销毁顺序。
同步Read隐式处理header，因此该阶段不伪称独立header回调。
`CSPARK_TRACE_ARTIFACT_PHASES=1`仅供诊断fixture选用，服务端才记录entry/首次dispatch，默认不逐RPC日志。

新增登记 `transport_depot_churn`（`transport_rpc_test --depot-churn-only`）：同一client进程读取160个不同短命depot的
1329字节artifact并校验内容/身份，跨128项缓存门槛；再复用同一port/client验证16个incarnation。
每次publish/download/stop/join均沿现实现，保持3000ms、无RPC retry及原reconnect backoff。
`20261030T001541Z-3a9aae8e`中churn通过（4.09秒），endpoint复用通过（1.20秒）；未复现不自动证明长PG失败已解决。

固定gRPC **1.76.0** 实读 `src/cpp/client/channel_cc.cc::Channel::~Channel`、
`src/core/lib/surface/channel.cc::grpc_channel_destroy` 的ExecCtx、
`src/core/client_channel/client_channel.cc::Orphaned` 的异步work_serializer清理、
`backup_poller.cc` 默认5000ms。它们界定待观察阶段；尚未据此证明LRU析构阻塞或backup poller导致本次失败，
不通过改轮询间隔、超时、重试或状态权威掩盖未明原因。

### 跨进程诊断补充

同进程churn通过不能覆盖真实master depot / Worker client的隔离运行时。
新增 `transport_depot_cross_process`（`transport_rpc_test --depot-cross-process-only`）：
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
