# 文件下载连接复用修复

> 本文旧 CSP1 连接和远端测试记录属于历史制品。当前传输采用 [gRPC](../reference/protocols/transport.md)，原有连接计数和万级远端结果不能直接证明新传输的性能或规模；本地 `membership_wire` 仅验证真实 master 与 gRPC 模拟 Worker 的协议交互。

2026-10-29，基线 main `88bd403`。范围仅为通用 transport 文件下载的连接生命周期，不改变 Task 重试、Shuffle 输出选择、Worker 配额或发布权威。

## 失败与复现

完整回归 `runs/test-runner/20261029T112811Z-53dd2f2c/report.json` 为 121 项通过、`pg_resident` 失败。`runs/pg-resident-pfctmfxf/coordinator.log` 记录 `SELECT DISTINCT COUNT(*) AS n FROM orders GROUP BY user_id ORDER BY n` 的消费者及补算任务连接自身 Worker 连续超时，最终耗尽既有 Attempt 预算。

`RpcClient::download` 原先每个文件调用 `connect_to`，与已经有界复用的 metadata RPC 分离。连续查询会持续创建短连接。原日志可证明连接超时；没有保留当时 TCP/端口快照，不能将端口耗尽报告为已直接观测到的系统事实。

新增 `transport_rpc` 检查连续 128 次真实文件下载后服务端接受连接数，旧实现稳定失败：`serial file downloads created a connection per artifact`。反例报告 `runs/test-runner/20261029T113730Z-9a4d2d78/report.json`。这证明未复用缺陷，不声称独立重现了原系统超时。

## 上游证据与适配

实际阅读固定 Apache Spark v4.0.1：

- [TransportClientFactory.createClient](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportClientFactory.java)：按 peer 有限连接、活动连接复用、连接创建互斥、失效连接替换。
- [TransportClientFactorySuite](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/test/java/org/apache/spark/network/client/TransportClientFactorySuite.java)：串行/并发复用上限、不同服务隔离、失效连接不归还及关闭生命周期。
- [TransportResponseHandler](https://github.com/apache/spark/blob/v4.0.1/common/network-common/src/main/java/org/apache/spark/network/client/TransportResponseHandler.java)：channelInactive/exceptionCaught 将未完成请求报告失败，不把断流当作成功响应。

采用活动连接复用及断流失效原则，沿用 cspark 既有每 peer 4 条/32 peers 上限和 CSPARK_RPC_REUSE 1 协商。下载独占池连接，文件正文仍按 64 KiB 流式写出；只有完整接收、关闭并重命名目标后才归还。长度不符、取消、半帧及本地 IO 失败关闭连接，不隐式重发。旧 peer 未协商复用时仍单次连接。

差异：保留 C++/CSP1 单连接单在途请求和完整 Parquet 文件，不引入 Spark Netty/JVM、请求多路复用、chunk 协议或 Spark 自动重试。未检查/迁移 Spark 的完整 Shuffle Reader、调度和恢复机制。

## 验证

修复后聚焦 `transport_rpc` 通过：`runs/test-runner/20261029T113815Z-a9203a83/report.json`；覆盖真实连接计数、文件长度错误后恢复、取消/临时文件清理及既有 RPC 并发、fork、重启、未知结果不重发等边界。

首次 all 准备 `runs/test-runner/20261029T113855Z-96c64db1/report.json` 在独立 C++23 编译时发现新增内部声明缺少显式 `<functional>`；补齐后两套构建准备通过，报告 `runs/test-runner/20261029T113920Z-ceb3f8e1/report.json`。这是编译准备失败，不是已执行测试失败。

完整 all 回归 `runs/test-runner/20261029T113945Z-bded0739/report.json`：120 项通过、2 项失败。原 DISTINCT 聚合已通过，失败暴露后续两个独立问题：

- 完整 resident 的 AQE 广播场景要求初始 Shuffle；默认初始 Auto MapJoin 提前选择广播，因而没有要求的运行时激活。仅完整生命周期夹具显式设置 `auto-mapjoin=off`，保留全部激活、输入快照、阶段统计、行结果及故障检查；生产默认值和各专项目录仍不变。完整 `pg_resident` 及 documentation 复验通过：`runs/test-runner/20261029T114716Z-b347dd09/report.json`。
- `console_resident` 在 ready JSON 文件创建与正文写完之间读取到空内容。控制台先写同目录唯一临时文件，再原子替换 ready 路径；正常和异常路径均清理临时文件。未改变 API 或服务权限。完整 console_resident 复验通过：`runs/test-runner/20261029T115240Z-1eb56a2f/report.json`。

因此完整集合的 122 个入口均有对应通过证据，来自一次完整执行加两个失败入口的聚焦补验，不能称为一次最终全仓 122/122 通过。transport 生产实现自完整回归后未变化；后续变化仅为上述夹具前提与控制台 ready 文件发布，不重跑无关引擎入口。

验证环境为本机 macOS ARM64/回环网络，不代表物理多机或生产环境。
