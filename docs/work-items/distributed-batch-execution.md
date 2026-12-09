# 分布式执行机制的早期源码对照

本页保留 2026-10-24 阶段采用过的固定源码入口及差异。职责与生命周期见[master](../design/master.md)、[Worker](../design/worker.md)和[Shuffle 设计](../design/execution/shuffle.md)，当前来源切分见[扫描参考](../reference/scan-planning.md)。

## Spark 4.0.1 对照

| 固定源码入口 | 当时参考的职责 | 保留的差异或限制 |
|---|---|---|
| [FilePartition](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala)、PartitionedFileUtil | 文件大小和打开成本参与分组；文件与 Split 分开 | 不能把 Spark 字节范围直接套到 Parquet；历史分组实验不代表当前默认扫描策略 |
| [ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala) | 有界请求和任务退出清理 | 早期后端先取得完整 Parquet 文件，没有迁入 Spark 流式反序列化或全部按地址限制 |
| [CoalesceShufflePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala) | 将物化规模转换为消费者读取映射 | lemo 保留自己的完整块/Attempt/端口证明，不从相邻桶号推导可合并 |
| [TorrentBroadcast](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/broadcast/TorrentBroadcast.scala) | 本地副本、同身份读取归并与消费释放 | 没有迁入分块 torrent 传播、JVM 对象缓存或独立广播服务 |
| [OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala) | 同桶内按生产块拆分热点、组合两侧 split 并计算复制成本 | 不可拆的单块不假装细分；当前准入和预算由物理前沿合同维护，不沿用旧阶段阈值 |

这些是历史具名阅读入口及采用范围，不意味着审计或运行了 Spark 的完整机制和测试套件。

## DuckDB 1.4.3 的范围读取依据

早期只读检查固定归档的 `extension/parquet/parquet_reader.cpp`：`ParseSchema` 在 file_row_number 开启时加入 BIGINT 生成列并拒绝同名冲突；`ParquetColumnSchema::Stats` 提供行组累计行号边界；`PrepareRowGroupBuffer` 可以按过滤统计跳过整组。该依据解释了按固定文件内行号划范围的选择，没有证明精确 I/O 量、均衡或端到端提速。

当前依赖已升级为 DuckDB 2.0.0，版本差异及验证范围见[升级审计](duckdb-2-upgrade-audit.md)。该旧源码阅读不能替代当前版本的范围、完整 Schema、重复输入重数和取消/恢复验证；有效约束归扫描参考和 Worker 设计。
