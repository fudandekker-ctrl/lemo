# Shuffle 摘要失败后的备用读取修复

本文记录 2026-10-29 摘要失败回退修复的源码依据和聚焦验证。现行地址校验、取消优先和 FetchFailed 合同见[Shuffle 设计](../design/execution/shuffle.md#文件读取的完整性与备用副本)。

## 行为与范围

当主地址下载的字节数相同但摘要错误时，旧实现直到 Reader 返回后才检查摘要，因此不会尝试已有备用地址。现将选中输出摘要检查移入 ShuffleReader::fetch 的逐地址读取过程；摘要错误沿既有有界 fallback 路径重读，成功后才接受该地址。失败地址先释放许可，再申请备用地址许可。批量、流水线及 BroadcastInputCache 共用这一实现，不重复摘要计算。两个地址都失败保留原输入索引的 ShuffleFetchFailure，取消仍优先；不选择新 Attempt、不增加复制服务、不改变 DAG 恢复语义。

## 开源依据及差异

实际读取 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` 及对应 `ShuffleBlockFetcherIteratorSuite.scala`：损坏块有界重试、缓冲释放及重复损坏最终失败。采用验证后接受数据、重试有界及失败释放约束；保留 lemo 既有主/备用文件地址和 SHA256、许可及 FetchFailed 协议，不移植 Spark block/网络布局。上游测试仅阅读，未执行。

## 验证与证据复用

统一 runner 报告 `runs/test-runner/20261029T032033Z-441ade22/report.json`：worker_local_plan 通过，8.00064秒；包含等长损坏主副本/正确备用、直接/批量/流水线读取、双副本损坏清理及许可释放，以及原取消/回退场景。`runs/test-runner/20261029T033226Z-18a64c10/report.json` 的 typed_execution 通过，44.2878秒，是当时分支组合证据，不能表述为此独立提交已单独跑过全部网络验收。

历史收尾核对受测实现与测试文件的 SHA-256，复用了相同文件内容的报告：

- `modules/cluster/worker/src/shuffle_io.cpp`：`1ea0cc51b0f7e0249ae06be83754741eac2c0858a7e6b8d05c759a19c0ffff9d`
- `modules/cluster/worker/include/lemo/worker/shuffle_io.hpp`：`c48f37017697d8901524d1b222a1af06ed3524234a2c5c7e279253dde5d4ea70`
- `modules/cluster/worker/tests/local_plan_test.cpp`：`4e8a7eb7c39b695dec19283c9b109f704b568ade29c074641cb6c6f1fa35f24e`

未验证生产多机、HA、自动复制、整个失效重算生命周期。该修复依赖 Reader/选中摘要契约，与旧 BoundPlan/关系优化器无直接依赖，适合新 DuckDB 规划链路复用。
