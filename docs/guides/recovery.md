# 查询失败与重新提交

Master 在内存中维护 Task/Attempt、Stage 轮次、请求快照和结果选择。故障后先区分未完成的查询、已发布的结果和可能已经提交的写入。

下文的 `QUERY_ID` 是 Master 分配的公开请求 ID。它对应 CLI 输出的 `accepted query_id=…` 和运行日志的 `request_id`。PG 连接仍在时，可用 `SHOW lemo.session_last_query_id` 查看本会话最近确认的 ID。若本次提交未收到确认，不能假定该值属于本次请求。关联执行日志时见[身份作用域](../reference/runtime-observability.md#身份作用域与显式传递)。

## 按失败阶段处理

| 情况 | 操作 |
|---|---|
| 原 Master 仍在运行，查询超时或客户端断开 | 用 `lemo cluster-status MASTER_ENDPOINT QUERY_ID` 查看状态。需要停止时执行 `lemo cluster-cancel MASTER_ENDPOINT QUERY_ID`，再核对终态。断线本身不能证明任务已停止或资源已清理。 |
| 原 Master 仍在运行，日志中出现一次或多次 FetchFailed | 用原查询 ID 核对状态。运行中先等待 Master 恢复，避免重复提交。若已失败，核对终态错误。写入结果未知时先查原操作回执。 |
| Master 重启，原 SELECT 尚未完成 | 核对服务和 Worker 注册后重新提交 SQL。新查询从新的执行上下文开始，原输入快照能否继续使用取决于来源合同。 |
| HDFS 分区结果已成功归档 | 在保留期限内，使用原服务根与同一 HDFS 前缀部署，等待 Worker 重新注册，用原请求 ID 和新游标从第 0 批开始读取，见[重开条件](../reference/result-storage.md#期限与恢复交接)。原 PG 连接及游标位置不会恢复。操作条件见[集群指南](deployment/cluster.md#local--cluster-存储模式)。 |
| Master 重启前 SELECT 已成功，结果未归档 | local、S3 和显式文件交付都不能在新 Master 上按原请求 ID 重开。先检查已下载的文件或客户端已收到的数据。需要重新提交时，注意来源快照可能已变化。 |
| SELECT 已成功，但取批失败 | 查看同一请求和游标的 `result_fetch_failed`。记录客户端最后收到的批次，避免把已交付的行再追加一次。消费失败不改变查询执行终态。 |
| 表写入断线，或返回 SQLSTATE 08007 | 保留原操作 ID。标准 Iceberg 内表按[写入回执](tables/internal.md#pg-断连后查询写入回执)确认。提交结论未知时，重复执行 SQL 会发起新操作。 |

[取消命令](../../modules/application/src/cluster.cpp)返回 `accepted` 表示已受理，返回 `terminal` 也可能是查询已进入发布阶段，无法再取消。两者都不能代替状态查询。确认状态为 `succeeded`、`failed` 或 `cancelled` 后，再按对应结果处理。状态查询成功会续消费租约。若收到 `unknown query (released or expired)`，按原请求 ID 查[历史事件](../reference/runtime-observability.md#排查入口)，不能据此推断写入失败。

同一轮的多个 FetchFailed 可能来自不同缺失块。Worker 先按[传输重试规则](../design/execution/shuffle.md#shuffle-retry-budgets)处理，Master 可在[恢复窗口](../design/master.md#fetch-failure-coalescing)内合并丢失通知，再安排补算。日志条数不能直接换算成 [Stage 失败轮次](../design/master.md#stage-retry-budgets)。这些恢复状态只在原 Master 内存中有效。

## 查询执行与历史兼容边界

运行期间仍校验请求/结果身份、Worker 注册代次、输出 Schema/端口/摘要，处理取消和资源清理。正常查询不写逐任务恢复回执、Stage 轮次标记或执行恢复上下文。计划摘要直接在内存计算；正常执行和开启诊断都不自动保存本地计划文件，计划由观测接口或 EXPLAIN 查看。

`resume-query`、`resume-table-handoff`、`resume-remote-handoff`、`recover-publication` 和 `commit-recovered-insert` 已撤下；旧目录、计划和诊断日志不能授权继续执行。没有旧恢复兼容模式。历史恢复工作项只记录当时实现，不代表当前支持能力。

旧 Iceberg 日志命令 `resume-write`、`reclaim-local`、`reclaim-s3` 也已退役；不会自动读取、迁移或删除旧日志和数据。仅持久 Catalog 状态不能授权恢复旧 SQL；保留的 `reclaim-s3-request` 是明确放弃请求后的受控对象回收，适用边界见[文件发布参考](../reference/file-publication.md#未生成操作日志时显式放弃)。

表格式的原生提交、原子发布及持久数据契约另见对应表指南，不与查询进程恢复混为一体。当前状态和验证范围见[master 设计](../design/master.md)与[内存执行态记录](../work-items/query-state-memory-only-20261028.md)。

## 失败诊断留存

[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 在普通释放流程中处理 `failed` 请求时，先尝试在 Master 服务根的 `logs/failures/<request_id>/` 保存诊断。显式释放和租约清理都可进入该流程。已经设定归档期限的 HDFS 结果走单独的清理分支，发布失败时也可能没有该目录。

- `failure.txt` 使用私有格式 `LEMO_QUERY_FAILURE 1`。用 `query` 关联公开请求 ID，用 `master_session` 和 `execution_query` 关联服务会话和执行。摘要还含状态、SQLSTATE、阶段、时间和最多 4096 字节的原异常，不额外附加 SQL 或计划正文。
- `events-tail.log` 最多保留 32 KiB，有事件尾部才写出。诊断不归档内部阶段 trace 或 AQE 文件。

每个服务根通常跨会话保留最多 16 个失败目录，按目录修改时间淘汰。服务先在隐藏临时目录写好摘要，再重命名到目标路径，失败时尽力清理临时目录。重启时回收旧临时会话，日志独立保留。

专用归档锁在服务状态锁外串行处理诊断，不改变取消、Attempt 选择、发布或释放条件。成功和取消的查询不新增失败摘要。归档失败时尝试向进程日志写入 `failure_diagnostics_unavailable` 及已有请求上下文，继续清理并保留原 SQL 错误。

这是正常释放时的有界人工排查材料，不是审计日志或崩溃恢复保证。硬崩溃、磁盘故障、摘要淘汰仍可能缺失，摘要存在也不证明远端资源全部回收或业务写入未提交；当前不做master HA、自动SQL接续或失败重跑。验证范围见[失败诊断留存工作项](../work-items/aqe-failure-retention.md)。
