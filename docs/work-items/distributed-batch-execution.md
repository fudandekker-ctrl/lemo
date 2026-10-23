# 批处理 SQL 分布式执行主链路推进

状态：进行中。起点 `8672ead`；独立 worktree，分支 `codex/global-task-scheduling`。本地按完整行为提交，不合并 main、不推送。

本记录维护实施与交接，架构权威仍为 [总体设计](../design/README.md)。参照固定 Apache Spark v4.0.1 源码，保留当前 SQL、来源、Catalog/TM、Registry、固定快照及输出发布语义；不扩展完整 Spark API、SQL 语法、通用持久缓存、FAIR、推测执行、自动部署/扩缩容或 master HA。

## 整体范围

1. 调度：取消/发布、旧 Stage/Attempt 回复、未知资源预留、异步工作与销毁边界。
2. 扫描：文件大小与打开开销、小文件合并、格式合法的大文件范围；分清文件、Split、逻辑分区、Exchange 桶和任务。读取范围必须有固定 DuckDB/格式能力依据。
3. Shuffle：有界并发读取、预取、暂存磁盘准入、取消、FetchFailed 与释放，保留 Worker 直传及唯一有效输出权威。
4. AQE：有效物化统计、下游任务与读取调整、版本/generation 围栏、失效重算；先合并小分区，再做保持语义的倾斜处理。
5. Join：常规入口静态选择、合法运行时切换、Worker 广播复用、容量和释放。
6. 结果：减少 Master 集中下载与重复物化，保留有界批次、游标、取消、租约与恢复。

以上均须接入实际执行路径；文档或接口本身不构成能力完成。

## 当前进展

调度基础由 [全局调度记录](global-task-scheduling.md) 交接。当前收紧两个边界：

- `TaskSchedulerQuery::detach` 在等待异步工作前撤回所有待派发 FIFO 资格，避免仍存活的已停止上下文阻挡其他查询；已派发或状态未知的资源预留仍由原账本负责确认与释放。
- 托管 `poll` 累积尚未消费的 Worker 失联通知，重复 poll 不再覆盖旧批次。正常 DAG 仍按 poll 后立即 take_worker_losses 的顺序消费。
- 在 `master_control` 中增加持锁提交后立即 detach 的检查，排除派发时序假设，覆盖上下文仍存活时撤回及重复 detach。

扫描完整文件分组已接入正常 typed GraphBuilder，因此覆盖常规 scan/aggregate/join、BoundPlan v1/v2 和 v3 实际来源绑定。Master 用只读 file_size 获取本地文件大小，稳定降序后 next-fit 分组，默认目标 128 MiB、每文件打开成本 4 MiB；底层规划函数可传入其他阈值，尚无查询配置字段。加法饱和处理，超目标完整文件单独一组；未知/远端/空来源各自保留一组。文件大小不改变固定文件集合或快照，不构成对象版本验证。

分组经 source_partitions → StagePlanner Source 输入端口 → Worker 多路径 read_parquet 交接，复用现有协议和检查点。扫描逻辑分区变少，Hash Exchange 桶数保持原有独立配置。显式 legacy SQL 的 source_dataset 保留旧的一文件一分区契约。新增规划检查覆盖降序稳定性、打开开销、超大完整文件、未知/远端/空来源，以及普通扫描/聚合入口；没有执行检查。

参考固定 [Spark v4.0.1 FilePartition](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala) 的大小与打开成本分组机制。[PartitionedFileUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/PartitionedFileUtil.scala) 的范围划分不能直接套用到当前 Parquet 读取器，下一步核对固定 DuckDB 行组能力。当前没有实现大文件范围拆分、远端文件大小元数据接入、并行度导出的自适应目标或完整扫描配置传递，第二项仍未完成。

## 验证状态

遵守用户当前约束：仅编辑代码、维护检查代码并做只读源码/差异核对；未启动构建、测试、基准或运行验收。当前改动未编译、未运行验证，历史通过不覆盖本批。目标保持进行中。
