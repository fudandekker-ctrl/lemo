# gRPC 内部通信与生命周期

项目内部的 frontend–master、master–Worker、Worker 状态通知、Catalog/独立元信息，以及来源、Shuffle 和结果文件传输统一使用 gRPC。PostgreSQL 客户端协议、S3/HDFS 原生服务协议及表格式适配器的本机子进程接口保持现状；DuckDB httpfs 所需的进程内 HDFS HTTP range bridge 仍属于存储适配，不是跨角色 RPC。源码入口为 `src/transport/`，服务定义为 `proto/transport.proto`；上游依据和验证范围见[迁移记录](../../work-items/grpc-transport.md)。

## 服务与消息

固定 gRPC 1.76.0，源码提交 `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`；依赖版本沿该提交的 gitlink 固定，官方源码归档 SHA-256 记录于 `scripts/grpc-sources.json`，准备及配置核对实际源码 provenance。主 C++17 与独立元信息 C++23 各自构建，不跨工具链链接对象。

`Transport.Call` 是 unary RPC，包含 command 与 bytes body，响应保留 status/body。角色的文本编码、版本门禁、身份和 Schema 校验不变；没有把公共计划全部改为 Protobuf。普通正文最大 8 MiB；gRPC message 额外允许 1 KiB envelope，角色可有更小限制。status 0/1/2/3 分别表示成功、请求/处理错误、网络/资源失效、忙。gRPC 的 RESOURCE_EXHAUSTED 映射 WorkerBusy，其余传输失败映射 NetworkError；角色错误正文仍由原协议解释。

`Transport.Download` 接收 artifact key 与预期字节数，流式返回最多 64 KiB 的 chunk。只允许服务已登记且未撤销的对象；服务核对文件长度或服务端登记的完整区间边界，客户端核对 chunk 与总长度。容器的 offset/bytes 留在服务端，Download 不接受任意 offset；每个 key 仍表示一个完整逻辑 payload。摘要校验、候选输出选择、镜像回退和结果租约继续属于上层。文件先写 `.download`，完整取得并确认 stream OK 后改名；异常取消流并清理半成品。

旧 CSP1 TCP 帧、复用协商及短连接回退已经退出。升级需要同一内部集群及调用工具一起部署；不承诺与旧二进制混跑。角色消息版本兼容规则独立保留。

## 客户端生命周期与超时

进程内按 endpoint 和 control/data 分域缓存 channel/stub，最多保留 128 项，最近最少使用条目被驱逐；在途调用持有自己的引用。channel 的连接建立、多路复用、流控和重连由 gRPC 管理，缓存数量不是底层 socket 总数或全局在途请求上限。

控制调用从创建 ClientContext 时设置总 deadline，覆盖后续本地准入、channel 获取与 RPC。每进程最多 128 个在途控制调用，本地取得额度超时返回 WorkerBusy，尚未发送请求；不沿用旧每端点 4 条独占连接限制。调用允许在期限内等待 channel 就绪；关闭 retry，transport 不主动重放业务请求；超时仍表示结果未知，不证明未执行或已终止。业务同身份 submit 重试由原调度器与 Worker 去重负责。

文件使用独立 channel 和无进展超时：连接等待及连续未收到 chunk 超过原 timeout_ms 时取消流，不把短 RPC timeout 当成大文件的整体完成期限。每块检查调用方取消；文件系统调用本身不保证可中断。底层流控不替代暂存预算或 artifact reader 租约。

运行时对象按需创建，PG postmaster 不初始化 gRPC，backend 在 fork 后首次使用时建立自己的对象。已经初始化 gRPC 的进程不支持继续 fork 后在未 exec 的子进程调用 gRPC；不得把旧自研池的任意 fork 隔离承诺套用到新框架。PG 原有 C ABI、辅助线程、完成通知和信号归属保持。

## 服务端资源与关闭

服务使用 callback API；回调不执行阻塞角色操作或文件读取。只读取进程身份且不做锁等待/IO 的 health 在 callback 内直接返回；角色控制操作进入 6 线程、32 排队作业的工作池；文件读取进入独立 4 线程、32 排队读取作业的工作池，终结清理优先排队且不被拒绝（每个已准入流最多一项），每个流仅一个 write 在途，write 完成后调度下一次读取。文件流最多接纳 36 个，超额明确拒绝。每 HTTP/2 连接最多 128 个并发 stream；该参数不等价于全服务连接或请求总上限。

服务可通过 `ServerOptions` 配置连接额度、控制线程和排队数，默认分别为 128、6、32。成员管理 master 使用 32768、12、1024；连接额度使用固定 gRPC 的 `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`，listen backlog 由框架和操作系统管理，不保留旧 TCP 的显式 backlog 参数。

`publish_batch` 的整文件与 `publish_segments` 的整文件/区间混合批次先验证全部文件、区间边界与 key，再在同一锁内检查冲突并登记，任一项失败不发布整个批次；该原子性不代表持久事务提交。远端长度不匹配返回 NetworkError，本地目标路径错误保持文件系统错误分类。

控制队列满或服务停止时返回 RESOURCE_EXHAUSTED；已取消且尚未派发的请求不执行 handler。已经执行的 handler 不因客户端 deadline 自动回滚。关闭服务取消 RPC，等待 callback/工作作业结束，再销毁服务资源。

artifact 删除仍分撤销与排空：撤销后拒绝新读，在途流持有 reader，文件关闭并结束流后释放；最后一个已撤销 reader 在传输锁外通知业务所有者重试清理。不能提前删除 payload 或归还上层额度。

`connection_stats()` 返回请求次数、活跃控制 handler、活跃文件流；不再声称观测真实 TCP accept 数或 idle socket。现有 files_sent/bytes_sent/executions wire 保持。

当前使用内部明文 gRPC，没有新增 TLS、对端认证或自动服务发现。incarnation/registration 是业务围栏，不是密码学身份。TLS 部署策略不在此次传输替换范围内。
