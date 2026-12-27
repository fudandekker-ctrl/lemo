# 查询结果存储的上游适配依据

当前职责与恢复合同见[Master](../design/master.md#result-storage-modes)，调用链和适配边界见[结果存储参考](../reference/result-storage.md)，支持与验证限制见[能力矩阵](../development/capabilities.md)。本页记录远端查询结果适配的固定源码依据和差异。业务表写入由[受管内表设计](../design/managed-tables.md)维护。

## 显式文件下载与游标交付

cluster 的 SubmitPlan 和 SubmitCursorPlan 共用已选分区、保留及回收。对照 [Spark 4.0.1 SparkPlan](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 的 executeCollect、executeToIterator 和 SparkPlanSuite 的空输入及列式收集用例，保留分区顺序和空结果语义。客户端顺序消费 Master 游标，Worker 负责远端文件校验，下载不经过 Worker 文件传输接口。

本次核对 DuckDB v2.0.0 `src/common/types/value.cpp` 的 ToString、DefaultCastAs，`src/common/types/data_chunk.cpp` 的 Initialize、SetValue，`plan_copy_to_file.cpp` 的顺序设置及 `copy_preserve_order.test_slow`、`parquet_bound_schema_roundtrip.test`。沿用项目单文件 ParquetOutputWriter 的 DuckDB 回调，按顺序追加有类型的批次，BLOB 和 BC 时间戳按公开结果表示还原，完整封存后才发布目标。核对 PostgreSQL 17.4 `src/backend/tcop/pquery.c` 的 PortalRunSelect 与 `src/test/regress/sql/portals.sql` 的游标关闭用例。保留 PG 逐行消费和 Portal 结束边界。Web 交接使用 Lemo 的 CloseResult、查询租约和新游标，从头重读原结果，不依赖 PG 本地物化。分片、重放、远端清理与归档仍由 Lemo 现有协议和所有者负责。上游用例仅阅读。

## 结果换盘恢复

核对 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 TaskResultGetter.enqueueSuccessfulTask、TaskResultGetterSuite 间接结果丢失用例，沿用按身份取回、校验和回收的边界。Spark 可重算丢失的任务，Lemo 的成功结果只重开已提交的远端清单。Catalog 使用[受管表恢复](../design/managed-tables.md)相同的独立持久权威。核对 Utils.startServiceOnPort 及 UtilsSuite 的 isBindCollision 用例。采用实际绑定判定冲突，继任证明要求原端口独占，不能像新服务那样改用任意端口。未运行上游测试。

## 恢复目录分页

已读 Hadoop `rel/release-3.4.2` 的 [DistributedFileSystem.DirListingIterator](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs-client/src/main/java/org/apache/hadoop/hdfs/DistributedFileSystem.java)、[DirectoryListing](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs-client/src/main/java/org/apache/hadoop/hdfs/protocol/DirectoryListing.java) 和 [TestFileStatus](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestFileStatus.java) 的空目录、有序遍历和迭代结束断言。采用末名排他续读和非空进度约束，续读失败终止遍历。Lemo 只返回是否还有下一页，保留原 Catalog 代次校验与逐条恢复。按[恢复合同](../reference/result-storage.md#期限与恢复交接)从本机目录选出有界页，不引入 NameNode 的目录索引。未运行上游测试。

## 活跃查询与归档

核对 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 中成功、失败和取消时的 `cleanupStateForJobAndIndependentStages`，以及 [DAGSchedulerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 对共享 Stage 和失败后活跃集合的断言。[AppStatusListener](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/status/AppStatusListener.scala) 在作业结束后移出 `liveJobs`，按完成时间清理历史并排除仍运行的作业。[AppStatusListenerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/status/AppStatusListenerSuite.scala) 覆盖先启动的作业后结束时的淘汰顺序。

Lemo 采用活跃登记与终态保留分离的原则。[接纳容量](../guides/deployment/cluster.md) 由本项目设定。结果文件仍受 Catalog 记录、保留时间、读者和 Worker 额度保护，不按 Spark 状态展示记录的条数淘汰。恢复索引不占活跃名额。未运行上游测试。

## 本地运行会话

首次初始化和重启分离参考 PostgreSQL `REL_17_4` 的 `src/bin/initdb/initdb.c` 中 `create_data_directory`、`src/backend/utils/init/miscinit.c` 中 `ValidatePgVersion`，以及 `src/bin/initdb/t/001_initdb.pl`、`src/bin/pg_ctl/t/001_start_stop.pl` 的已有目录、重复启动和停机检查。采用新建时要求空目录、正常启动校验既有持久状态的原则。Lemo 使用 SQLite 核心表和仓库绑定校验 Catalog，PGDATA 仍为临时投影。部署按节点暂存并发布，Master 恢复完成后再启动 PG。未运行 PostgreSQL 上游测试。操作步骤见[新部署与换盘](../guides/deployment/script.md#新部署与换盘)。

已核对 Spark 4.0.1 固定版本 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `DiskBlockManager.createLocalDirs/doStop`、`Worker.WorkDirCleanup`、`DiskBlockManagerSuite` 与 `WorkerSuite` 的临时目录构造、退出清理和过期目录回收场景。采用每次启动隔离临时目录、退出清理、后台排除活跃使用者的原则。Lemo 由持有独占根锁的角色管理会话，传输层只创建自身根，重启清理依赖生成身份而非最近修改时间。远端回执不在此清理范围。短期适配器通过进程级 `TMPDIR` 隔离。启动只尝试清理名称匹配、带归属标记并且能独占加锁的目录。按目录句柄删除内容，最后移除标记，跳过被替换的路径。上游测试未运行。

本地清理沿用上述目录隔离和排除活跃使用者的原则。原调度夹具中 12 个成功查询均已记录释放事件，独立事件目录仍在。现由最终释放路径统一退役事件流，消费者断开时保留。临时文件适配器只登记已结束使用且删除失败的目录，复用维护线程核对身份并分批重试。具体周期、上限和进程退出后的处理见[本地目录与清理](../guides/deployment/script.md#cluster-的本地目录与清理)。

另核对同版 Spark 的 `AppStatusListener` 与 `AppStatusListenerSuite` 的历史任务记录淘汰。Worker 资源回执承担同会话重放和冲突检测，淘汰后重新接受旧 ID 会破坏幂等性。Lemo 限制新 ID 的接纳，保留既有回执到会话结束。未运行 Spark 测试。

## 固定源码与采用方式

已核对 Spark v4.0.1 `SparkPlan.executeToIterator`、`executeCollect` 和 `SparkPlanSuite`：分区结果消费与 SQL 计算分离。Spark 默认 SELECT 收集并不等于远端结果存储；本项远端保留是明确的项目需求，不宣称照搬 Spark 的结果落盘机制。

已核对 Hadoop rel/release-3.4.2 `WebHdfsFileSystem.create/rename/delete` 及 `TestWebHdfsFileSystemContract.testDatanodeCreateMissingParameter/testRootDir`：CREATE 的 overwrite 标志、NameNode/DataNode 交接和完成输出流，与路径删除是不同操作；DELETE 的布尔 false 不等于成功删除。实现保留不覆盖、完整写入后发布及明确失败，false 后另核对不存在。本项核对范围为结果对象的 WebHDFS 发布与删除。业务表写入、认证及 HA 不在这组证据范围内。上游测试未运行。

开源依据为 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskResultGetter.scala`、`TaskResultGetterSuite.scala`（有界结果处理、结果丢失/大小失败）及 `ShuffleBlockFetcherIterator.scala`（总在途与单地址限制）。采用有界准入、完成推进和原失败归属；Worker 独立结果上传、租约与未知写入回收是本项目已有合同，不迁移 JVM 线程布局，也不宣称 Spark 使用本项目的保留协议。已阅读上游源码/测试，未执行上游测试。

采用社区 duckdb-hdfs `3fb20ef426a65b78c620ba79a8c23da6d8d45bc2` 的 `hdfs-bridge/src/client.rs` / `lib.rs` 写入、顺序写和关闭语义，并查阅 `test/sql/hdfs.test` 的 COPY/Parquet/分区写回读。只适配原生字节客户端，不导入上游基于 DuckDB 1.5.2 的元信息函数绑定或改变本项目的选择权威。每文件 actor 保留在途原生调用，Task 取消不证明服务端创建停止；原生操作排空后才允许回收。全局 I/O runtime 限为两个线程，不为每 Task 创建线程或停止其他 Task 的客户端。

上游核对：Spark 4.0.1 固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/hive-thriftserver/.../server/SparkSQLOperationManager.scala::newExecuteStatementOperation` 保持操作句柄与会话归属；`core/.../history/FsHistoryProvider.scala::cleanLogs` 及 `FsHistoryProviderSuite` 的 log cleaner / inProgress 测试提供期限、处理中文件排除和可控时间边界的参考。这不是 Spark 的 HDFS SELECT 结果恢复实现；本项目适配使用现有 C++ 状态所有者与持久元信息，保留确认完成才发布、删除失败不丢责任的更严格条件，未运行上游测试。

上游依据已读原生 `file.rs` 的关闭循环、Hadoop 3.4.2 `DFSOutputStream.completeFile` 的有界退避和 `TestDFSOutputStream` 的关闭失败/恢复断言；Java 默认起步400ms，不能把换客户端等同于消除等待。适配保留完成确认和在途调用排空，改变的是早期轮询节奏。
