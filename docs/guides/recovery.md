# 查询失败与重新提交

Task/Attempt、Stage 轮次、请求快照和结果选择由 Master 在内存维护。原 Master 退出后，未完成的 SELECT 可重新提交为新查询，已归档的 SELECT 可按保留条件重新打开结果，写入结果未知时先核对原操作回执。

## 按失败阶段处理

| 情况 | 操作 |
|---|---|
| 常驻服务仍在运行，查询超时或客户端断开 | 有查询 ID 时，在原 master 上用 `lemo cluster-status MASTER_ENDPOINT QUERY_ID` 核对状态。需要停止时执行 `lemo cluster-cancel MASTER_ENDPOINT QUERY_ID`，再用同一 ID 核对终态。断开连接本身不能证明任务与清理均已完成。 |
| 原 Master 仍在运行，日志中出现一次或多次 FetchFailed | 用原查询 ID 核对状态。运行中先等待 Master 恢复，避免重复提交。若已失败，核对终态错误。写入结果未知时先查原操作回执。 |
| Master 重启，原 SELECT 尚未完成 | 核对服务和 Worker 注册后重新提交 SQL。新查询从新的执行上下文开始，原输入快照能否继续使用取决于来源合同。 |
| 配置了 HDFS 结果归档，原 SELECT 已成功归档 | 在保留期限内，使用原服务根与同一 HDFS 前缀部署，等待 Worker 重新注册，按原 Query ID 从头打开结果。原 PG 连接及游标位置不会恢复。操作条件见[集群指南](deployment/cluster.md#local--cluster-存储模式)。 |
| 表写入断线，或返回 SQLSTATE 08007 | 保留原操作 ID。标准 Iceberg 内表按[写入回执](tables/internal.md#pg-断连后查询写入回执)确认。提交结论未知时，重复执行 SQL 会发起新操作。 |

同一轮的多个 FetchFailed 可能来自不同缺失块。Worker 先按[传输重试规则](../design/execution/shuffle.md#shuffle-retry-budgets)处理，Master 可在[恢复窗口](../design/master.md#fetch-failure-coalescing)内合并丢失通知，再安排补算。日志条数不能直接换算成 [Stage 失败轮次](../design/master.md#stage-retry-budgets)。这些恢复状态只在原 Master 内存中有效。

## 查询执行与历史兼容边界

运行期间仍校验请求/结果身份、Worker 注册代次、输出 Schema/端口/摘要，处理取消和资源清理。正常查询不写逐任务恢复回执、Stage 轮次标记或执行恢复上下文。计划摘要直接在内存计算；正常执行和开启诊断都不自动保存本地计划文件，计划由观测接口或 EXPLAIN 查看。

`resume-query`、`resume-table-handoff`、`resume-remote-handoff`、`recover-publication` 和 `commit-recovered-insert` 已撤下；旧目录、计划和诊断日志不能授权继续执行。没有旧恢复兼容模式。历史恢复工作项只记录当时实现，不代表当前支持能力。

旧 Iceberg 日志命令 `resume-write`、`reclaim-local`、`reclaim-s3` 也已退役；不会自动读取、迁移或删除旧日志和数据。仅持久 Catalog 状态不能授权恢复旧 SQL；保留的 `reclaim-s3-request` 是明确放弃请求后的受控对象回收，适用边界见[文件发布参考](../reference/file-publication.md#未生成操作日志时显式放弃)。

表格式的原生提交、原子发布及持久数据契约另见对应表指南，不与查询进程恢复混为一体。当前状态和验证范围见[master 设计](../design/master.md)与[内存执行态记录](../work-items/query-state-memory-only-20261028.md)。

## 失败诊断留存

QueryService 在正常释放 failed 查询时（显式 release 或租约清理），默认先在服务的 `logs/failures/<query-id>/` 尽力留存摘要，再继续原结果/目录清理。`failure.txt`（私有文本格式 `LEMO_QUERY_FAILURE 1`、advisory）含查询ID、SQLSTATE、阶段、时间及原异常最多4096字节；不附加SQL或执行计划正文。原事件日志仅保留最后32KiB为 `events-tail.log`。不再归档内部阶段 trace 或 AQE 诊断文件；错误摘要和事件缺失不能推断优化没有发生。

每个服务根目录跨会话正常情况下最多保留16个失败目录，按归档目录时间淘汰；不同于Spark按SQL完成时间的状态库淘汰。先在隐藏临时目录写完整摘要，再重命名公开，失败尽力清理临时目录。专用归档锁仅串行诊断操作，在原服务状态锁外使用；不改变取消、Attempt选择、发布围栏或释放条件。成功/取消查询不新增失败摘要。归档失败只在服务日志提示query ID，不能阻止清理或替换原SQL错误。临时服务会话与日志分别管理；重启回收旧临时会话，日志不随其删除。

这是正常释放时的有界人工排查材料，不是审计日志或崩溃恢复保证。硬崩溃、磁盘故障、摘要淘汰仍可能缺失，摘要存在也不证明远端资源全部回收或业务写入未提交；当前不做master HA、自动SQL接续或失败重跑。验证范围见[失败诊断留存工作项](../work-items/aqe-failure-retention.md)。
