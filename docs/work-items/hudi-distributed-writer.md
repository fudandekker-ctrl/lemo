# Hudi 分布式原生 Writer 首片

2026-10-23，基线 `8cf0f1b`。下文的 `distributed-bulk-insert` 与独立 Hudi 派发入口已退役；可用管理命令及历史操作的确认边界见[表格式指南](../guides/tables/open-tables.md#已退役的分布式写入入口)。

## 实现

- 保留默认 `bulk-insert`，新增 `distributed-bulk-insert`。SELECT 后的保留结果作为输入；CLI 内部 dispatch 复用现有 hash/WriteTable Stage、NetworkCoordinator 和重试预算，固定两个逻辑写分片。
- 协调 Java client 独占操作锁，原生创建 instant / preWrite / inflight；Worker 调用原生 HoodieCreateHandle，分配独立 file prefix 和 task context，写 direct markers、Parquet/BLOOM 与全量 stats；不在每个 Worker 上调用高层 bulkInsert/startCommit。
- 窄 prepare/confirm 回调和 Remote v6 不透明上下文是必要交接；没有新增通用事务模型或重写调度器。C++ TaskSpec、计算算子和旧 Catalog publication 不变。Worker 回调由 CLI 注入，不让 master/Worker 核心依赖 Hudi Java。
- master 校验并选择完整 Attempt；连接器重新校验精确选择及文件摘要，统一调用原生 commit/finalize，清理未选中 Attempt 的原生文件。提交身份仍按原 operation/request 确认。
- epoch 共享/独占文件锁处理进程围栏：活写进程阻止封闭，封闭持久化后阻止旧请求。Worker 被杀不等于其 Java 子进程停止。恢复先确认提交，再封闭旧 epoch、原生 rollback，重写新 instant；旧结果不会被迟到响应替换。

## 运行边界

仅同机共享绝对路径、本地无分区 COW、单协调 writer、固定标量 Schema、最多 100000 行、两个逻辑写分片；需要至少两个不同 Worker 地址。已有 metadata table 索引明确拒绝。原生 Spark 写者须串行且禁自动维护。无远端存储、物理多机验证、MOR、upsert/delete、并发写者、推测执行、PG 直接 DML 或 HA。

原计算结果、网络分发/镜像和普通 Parquet 交接仍保留，不宣称无中间落盘或吞吐改进。Java JVM 的内存不属于 DuckDB Worker 预算。操作目录、保留输入及 receipts 不能手工清除；原生维护及文件保留约束继续适用。

## 验证

已完成开发期 smoke 和真实故障检查：两个 Worker 原生写入后 Spark/Hudi 按完整行多重集合核对；重复 submit executions=1；杀 Worker/Java 后新 Attempt 成功并原生 finalize 清理旧文件；遗留写 JVM 存活时拒绝提交及恢复，停止后 rollback/rewrite；旧 epoch 的迟到写拒绝；原生提交完成、本地 committed 更新前 SIGKILL 后按 timeline 确认，不重复插入。

聚焦 `cluster_registry|hudi_distributed|task_protocol` 3/3 通过（62.88 秒），日志 `.deps/distributed-focused-final.log`；包含空写、receipt 篡改拒绝及未选中原生文件确实移除的断言。

最终 C++ 构建和 runtime/oracle bootstrap 成功，日志 `.deps/distributed-final-build.log`、`.deps/hudi/distributed-final-bootstrap.log`；模块边界检查 162 文件通过，`git diff --check` 和变更文档本地链接检查通过。

完成上述预检后，仅运行一次完整回归：**53/53，通过，419.08 秒**，日志 `.deps/distributed-final-tests.log`。其中新 `hudi_distributed` 56.94 秒、原 `hudi_cow` 116.35 秒、`metadata_loop` 22.72 秒；原 Iceberg、S3、文件表、网络集群、常驻 PG 与 Worker 测试均通过，没有失败项复验。该结果仍仅代表本机 macOS ARM64 loopback，不表示物理多机、Linux 或生产可用。

本记录所在提交包含本轮实现、文档及测试，本地保存，不推送；前阶段 `8cf0f1b` 等提交已存在。本轮只修改独立 worktree，未合入 main。下一阶段候选是消除 SELECT 最终合并再分发的交接成本，以及远端存储/物理多机围栏；这些工作未包含在本轮。
