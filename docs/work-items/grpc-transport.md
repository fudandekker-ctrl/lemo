# 内部通信统一迁移到 gRPC

## 范围与状态

基线为 `c15b1ce`。统一替换项目自有 CSP1 transport，包括控制消息和 artifact 文件流；不改变 PG 客户端、S3/HDFS、外部表适配协议，也不改变 Task/Attempt、注册、选中输出、事务和恢复权威。现有角色消息编码保留在 gRPC bytes 字段中。迁移源码已实现；下面分别记录完整回归与最终受影响制品的专项验证，不将本机功能验证作为部署或性能证明。

契约唯一维护于[transport](../reference/protocols/transport.md)。旧内部端点不兼容，需要协调升级；不长期保留第二套 transport。

## 固定上游与实际检查

采用 gRPC `v1.76.0` / `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`。`scripts/bootstrap_grpc.py` 核对固定提交的官方归档固定摘要及解包源码 provenance，依赖版本取自所需 submodule gitlink，不使用系统任意版本。依赖属于每个 checkout，主 C++17 与独立 metadata C++23 分别编译。

BoringSSL的官方Gitiles归档包含请求时刻的mtime，不能锁定整个压缩包的字节摘要。
该项使用 `tar_content_sha256` v1：按路径排序的UTF-8 JSON记录（默认JSON分隔符，每条以换行结束），
记录路径、mode、tar类型、链接目标和普通文件内容SHA-256，再计算整体SHA-256；
忽略mtime、归档所有者和压缩头，拒绝重复/越界路径和不支持的类型。
其他依赖仍按原始归档SHA-256校验，解包后的来源文件receipt继续逐文件核对。
固定BoringSSL提交 `c63fadbde60a2224c22189d14c4001bbd2a3a629` 未变；
从完整归档重建的Git树与[官方提交](https://boringssl.googlesource.com/boringssl/+/c63fadbde60a2224c22189d14c4001bbd2a3a629)
公布的 `57f4b84b333d2a25f062fb271861813c64edc092` 一致，内容摘要固定为 `32ad0294…`。
原始两份归档的路径、类型、权限、链接和内容相同，只有打包信息变化；
测量与Git树核对在 `runs/q77-analysis-20261029/`。已检查Gitiles `ArchiveServlet.java`
blob `39d7556b62df1b117cd8a2b98ca050050e21d2e2` 的归档树交接，但未声称审计线上服务版本。
本批只修复来源获取验证，不修改gRPC/BoringSSL版本、运行时协议或故障恢复。
准备入口反例覆盖元信息重打包、内容/路径/类型/mode/链接改变、缓存复用与损坏下载拒绝。
本机runner契约34项与文档检查通过，Linux Release角色构建及`transport_rpc`通过；
三机Q77单次完成，100行及顺序与旧结果一致，不代表全量Linux回归或性能稳态证明。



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
