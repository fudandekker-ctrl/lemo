# 万级组群机制与源码对照

> 本文旧 CSP1 连接和远端测试记录属于历史制品。当前传输采用 [gRPC](../reference/protocols/transport.md)，原有连接计数和万级远端结果不能直接证明新传输的性能或规模；本地 `membership_wire` 仅验证真实 master 与 gRPC 模拟 Worker 的协议交互。

范围：单个现有C++ master管理1万以上已启动Worker的注册、续租、成员回收及启动/重连风暴。没有引入机器申请、进程部署、多层master、HA、master重启查询恢复或新的任务恢复权威。实际参数与wire只由[集群协议](../reference/protocols/cluster.md#大规模成员生命周期)、[部署指南](../guides/deployment/cluster.md)及[transport契约](../reference/protocols/transport.md)维护。

## 阶段结论与收尾范围

本阶段以当前规模的成员稳定性和向万级扩展的机制基础收口：已消除原1024身份硬限制、128连接集群入口、同步反向心跳/清理和逐节点重复全表校验等主要阻断，保持单master、共享资源账本及incarnation/registration围栏。默认心跳10秒、成员租约60秒；具体预算、兼容和配置仍由协议及部署指南维护。

本地相关场景回归及两机12000模拟成员真实协议检查支持上述组群行为和部分故障恢复结论。它们不证明当前所有业务场景无故障，也不证明物理万机的查询吞吐、生产容量或长期稳定性。远端测试自有容器已停止移除，生成证据与独立目录保留；不把部署环境或凭据写进版本库。

本轮实现与验证已结束，不继续追加CPU专项优化、长稳态压力或更强故障矩阵。现有CPU余量、连接重试原因及长期内存观察作为扩容前的候选验证项保留，后续是否执行按实际规模和发现的问题另行确定；它们不是本阶段尚未完成的交付项。master HA、查询重启恢复、SQL及调度策略扩展不在本轮范围。

## 固定源码证据

采用仓库既定Spark **v4.0.1** tag。实施前检查以下官方源码及相应片段；本地`.deps/spark-reference`没有可用内容，因此读取官方固定tag，未依赖其他本地Spark版本。

| 实际读取源码/函数 | 采用机制 | 保留差异与原因 |
|---|---|---|
| [Master.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/deploy/master/Master.scala)：RegisterWorker/Heartbeat、registerWorker、removeWorker、timeOutDeadWorkers | 身份及地址索引，快速心跳，失联时退出活跃索引，历史记录另行回收 | cspark保留首次反向inventory核验以及incarnation/registration围栏；按有序到期索引代替热路径反复全扫描，未复制Spark持久化和Leader选举 |
| [Worker.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/deploy/worker/Worker.scala)：随机注册重试间隔、registerWithMaster、RegisteredWorker、SendHeartbeat | 注册/重连随机分散，成功后维持独立心跳 | cspark同步RPC有明确ACK，保留原代次重试；采用有界随机指数退避，而非Spark两档固定随机间隔；资源库存随心跳上报，不能将活跃Attempt与预留重复扣费 |
| [HeartbeatReceiver.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/HeartbeatReceiver.scala)：receiveAndReply、expireDeadHosts、killExecutorThread | 存活路径不等待慢清理，过期检查与执行器后续动作分离 | cspark只有已确认close才能归还对应未知预留；后台清理按现有Worker协议核对，不直接复制kill/replace executor语义 |
| [CoarseGrainedSchedulerBackend.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala)：executorDataMap、StatusUpdate、makeOffers全量/单executor入口 | 索引交接成员，避免每个调度动作重扫所有身份 | cspark共享多查询资源权威不下放到查询；可选版本快照仅优化成员视图，原容量预留和FIFO裁决保持 |
| [TransportClientFactory.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java)：createClient；[TransportChannelHandler.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/server/TransportChannelHandler.java)：channelRead0/userEventTriggered；[TransportConf.java](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/util/TransportConf.java)：numConnectionsPerPeer/serverThreads/backLog | 复用活跃连接，配置有界网络资源，空闲与在途状态分开 | 保留本项目poll与单流单在途协议，未移植Netty多路复用；仅集群入口采用较大预算，不把所有服务预算一并放大 |

测试源码检查包括[HeartbeatReceiverSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/HeartbeatReceiverSuite.scala)的normal heartbeat、未知/已移除executor重新注册、expire dead hosts及替换行为，及[MasterSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/deploy/master/MasterSuite.scala)的Worker注册/未知executor处理片段。没有运行Spark测试，未全面检查其HA、认证、完整网络测试或万机性能，不宣称迁移了这些机制。

## 本项目的故障边界

- 乱序注册：反向核验开始前记录当前注册代次，结束后重新核对；迟到的旧实例核验不得回写覆盖新代次。同实例丢注册ACK的重试保持幂等，不借此延长租约。
- 抖动及丢确认：注册和心跳同步RPC仍可能结果未知。短暂异常保留本地身份和状态通知；服务端明确围栏后重新注册。Task提交仍不由transport自动重放。
- 慢关闭：每成员最多一个后台关闭在途，关闭失败轮转待关闭查询并延后重试；失败不释放预留，不阻塞新心跳。注册更换后旧确认无权修改新账本。
- 大量到期：每身份只维护一个期限，不让续租积累无界定时器；只处理实际到期的身份。显式排空策略不因普通历史GC丢失；总记录与网络连接仍有明确预算。
- 调度交接：普通心跳更新占用但不改变成员视图版本；注册、容量、可调度状态和失联改变版本。快照包含有效但不可调度成员，防止把drain/updating当成输出丢失。最终预留和输出围栏保持原锁内裁决。

## 验证口径

新增`cluster_membership_scale`通过测试Worker响应源模拟12000个独立endpoint/身份，执行真实Registry和NetworkSchedulerBackend调用；检查注册核验次数、上报不回查、资源预留、版本快照不重复重建、旧代次拒绝，以及并发注册预算/迟到核验。该响应源只替代测试Worker的inventory响应，不启动12000个进程或12000条网络连接。

`cluster_membership_gc`使用500ms成员租约对应的生产最小60秒历史保留期，检查失联endpoint复用、历史清理及清理后的旧token拒绝，不缩短期限。`cluster_registry`补丢ACK、短暂控制面中断、明确过期重新注册、慢关闭期间续租与未知预留检查。`transport_rpc`补320个真实TCP连接的突发接纳及响应核对，原有连接上限、部分响应不重放、并发隔离、fork、文件流和重启反例继续保留。

最终验收另选择常驻集群、在线资源更新、调度重试、网络生命周期/失效，以及共享transport的Catalog、计划和结果消费者。实际执行结果属于统一runner报告；源码检查、逻辑成员模拟和真实小集群验收分别报告，不能合成为物理万机容量、持续吞吐或所有异常均已验证的声明。

## 2026-10-29 两机真实协议验收

在用户提供的共享Linux环境选择两台相对空闲主机，第三台因高负载与磁盘余量不参与加压。当前源码在新的隔离目录通过统一runner单任务构建Release制品，固定DuckDB/PG安装只读核验；运行生产ClusterQueryService/Registry/transport测试服务，另一个进程模拟12000个Worker身份、独立inventory监听端点和持续TCP客户端。没有启动12000个真实Worker进程，也没有执行业务SQL。

| 场景 | 实际观察 |
|---|---|
| 1000→5000→12000分级接入 | 各阶段全部alive；初次反向inventory核验12000次；正常阶段没有代次更换或RPC超时 |
| 12000成员稳态 | 基线成功控制RPC滚动p99约29ms，恢复后约31ms；每个节点心跳随机8–12秒；master单点快照为12040个FD |
| 全体短暂停报与10%连接重建 | 12000成员保持alive，注册代次不变；出现可重试连接/响应错误后恢复 |
| 10%成员超过60秒租约 | 恰好1200个lost，其他10800个保持alive；恢复后12000个alive，恰好1200次代次更换与反向重新核验 |
| 资源及清理 | master限1核/1GiB，发生器限0.75核/768MiB；观测工作内存分别最高约167.5/118MiB。构建、master、发生器三个自有容器全部停止移除；源码、依赖副本和证据保留 |

测试服务SHA256为`fb24a235a1e2d6c76e668697a7e7587705e1e6a86da521ef4e11818b349a4365`；源文件清单、逐阶段37份采样、镜像/容器限制、制品一致性与清理记录保存在本轮独立runner证据中。两台主机的服务文件与DuckDB库摘要一致。采样覆盖约389秒，不是长时间稳定性证明。

### 暴露的边界

master在5000成员之后多次触及1核CPU配额；此次收敛不代表有足够生产余量，扩容前可进一步分析控制面CPU热点，本阶段不继续追加该专项。工作内存从基线约95MiB增长至收尾约168MiB，没有OOM，但未做长稳态验证，不能据此证明不存在持续增长。

恢复期间成功控制RPC滚动p99最高约415ms。全程累计837次明确忙/限流重试，另有11434次未进一步细分的连接/响应错误，没有记录到RPC超时。多数其他错误发生在短暂停报恢复后，与服务端30秒空闲连接回收存在时间上的对应，但没有逐条错误原因日志，不能认定全部属于同一原因。

轻量发生器保留注册后重连，但没有生产RpcPool的空闲连接EOF预检，且其故障退避参数与C++ WorkerRegistration不同。因此这些错误次数和恢复延迟不等同真实Worker客户端表现；扩容前可用少量真实Worker复核这个交互，按实际需要补长稳态、请求丢确认、延迟/丢包与更强重连风暴，本阶段不将其列为必做项。测试控制器完成后只修正日志文件显式关闭，不更改远程测试服务的生产源码或二进制；精确运行脚本保留在当次源码包中。

显式远程入口及资源/凭据边界见[统一测试入口](../testing/runner.md#显式远程组群验收)，默认全仓测试不会自动连接外部机器。
