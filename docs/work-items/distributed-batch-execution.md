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

扫描源码核对：正常 typed GraphBuilder 当前每文件一分区；StagePlanner 和 Worker 的多文件输入契约可承接小文件分组。后续先在来源规划接入，再核对 Parquet 行组范围读取；未知大小的远端来源不能假定为本地文件。

## 验证状态

遵守用户当前约束：仅编辑代码、维护检查代码并做只读源码/差异核对；未启动构建、测试、基准或运行验收。当前改动未编译、未运行验证，历史通过不覆盖本批。目标保持进行中。
