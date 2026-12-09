# 查询执行态统一驻留内存（2026-10-28）

## 当时的范围

用户明确：当前不做高可用，暂不考虑进程故障后的查询恢复；不要求旧恢复接口兼容。本项将 Task/Attempt、Stage 轮次、AQE 活跃计划改为查询生命周期内的 master 内存状态，取消正常执行的 reservation/remote/selected 恢复记录及查询恢复上下文。master 退出后未完成查询的执行态随进程退出。当前如何处理未完成 SELECT、已归档结果或写入结果未知，见[查询恢复指南](../guides/recovery.md#按失败阶段处理)。正常查询和旧显式恢复路径不设置双模式开关。表数据提交的原生持久化契约不属于本项删除范围。

保留请求/结果身份、端口/布局/摘要校验、Worker 注册代次与取消围栏、唯一结果选择、运行中的失败处理和资源清理。保留执行计划与显式诊断输出，不能从诊断文件恢复查询状态。撤下 CLI 的 resume-query、resume-table-handoff、resume-remote-handoff、recover-publication、commit-recovered-insert；旧查询恢复测试不再作为当前注册能力。未修改 CASE/NULL 转换和逐值校验，便于隔离本项性能影响。

## 上游源码证据

实际检查 Apache Spark v3.5.2 的 TaskSetManager.scala：tasks/copiesRunning/successful/numFailures/taskInfos 作为 TaskSet 生命周期内状态，handleSuccessfulTask/handleFailedTask 在调度锁下更新；没有将逐任务持久 WAL 作为正常选择前置条件。检查 TaskSetManagerSuite.scala 的任务成功/失败、重复或迟到结果、taskSetFinished 相关断言。来源：

- https://github.com/apache/spark/blob/v3.5.2/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala
- https://github.com/apache/spark/blob/v3.5.2/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala

采用 TaskSet 所有者在内存维护 Attempt、结果选择和终态的机制，保留 lemo 的 Owned RemoteTask 深拷贝、Schema/摘要/注册代次验证、DAGScheduler 与输出管理分工。未引入 JVM/Hadoop，不承诺 Spark 全部失败策略或 HA；未运行上游测试。旧源码和测试文件不是继续支持旧恢复功能的承诺。

## 验证选择

最终 Linux Release 选中 master_control、dataset、typed_execution、pg_gateway、consumption、result_cursor、plan_service、network_cluster(--memory)，覆盖运行状态/迟到与取消、内存 AQE 独立快照、真实网络成功及失败、结果验收和消费清理。network_cluster 明确断言无 .reservation/.remote/.selected、execution.context、stage-rounds 或查询恢复 lock。保留的执行计划文件为诊断，不是恢复权威。旧恢复场景退出注册而非伪报通过；不运行不再支持的恢复验收。

对同资源、SF10 本地 Parquet、原始 Q2、auto-mapjoin=on、AQE on 做首次+三次预热，和上一版 c5d82cd 记录分开。复用上一轮数据身份/SQL原文和分发方式；重新核验三机数据与新制品摘要。本项不改变算法或协议布局，边界可限定为 master 状态/任务选择/消费，因此不运行全仓模块回归。完成静态模块边界、文档链接和差异检查。

## 交付结果

Linux Release 制品 lemo SHA256：`11fb7ddaa30288610e500209f0227718fc808055747d01c07f61c14265e020bb`；DuckDB 2.0.0、PG 17.4 固定依赖不变。三节点新制品一致；源码以 main `01bf88de1baf6dd17c5edb6f7ef8ffe27734d8d9` 上未提交改动构建，没有提交或推送。

SF10 原始 Q2，首次 + 三次预热：C++ 10.112 / 12.738 / 10.078 / 11.992 秒；本轮 Spark 17.137 / 4.059 / 3.026 / 2.552 秒。四轮各 2513 行按序精确数值一致，每轮 148 个任务。三次预热中位数 C++ 11.992 秒，对比上一版 14.375 秒下降 16.6%；本轮 Spark 中位数 3.026 秒，耗时比 3.96。修改前后分时执行，CPU 非独占，样本波动明显，不将全部差值归因为单一机制。

每轮 control telemetry 的 checkpoint_write/file_sync/directory_sync calls 与 cumulative_ns 全为 0；此前每轮 444 次记录写入。销售源 Stage5 预热跨度中位数 7.422 → 7.352 秒；该阶段结束后的剩余 Stage 时间 5.616 → 2.445 秒。并行累计同步时间不能直接作为端到端节省量。

8 项范围测试最终通过。初轮 master_control 仍读取已删除的持久任务目录，已改为检查不生成目录；清理旧重放分支时遗漏 DAG 要求的初始化回调，出现 incomplete DAG callbacks，保留空初始化回调后 pg_gateway、consumption、plan_service、typed_execution、network_cluster 五项受影响测试复验全通过。master_control、dataset、result_cursor 的通过证据复用；未运行全仓回归或旧查询恢复验收。本地主程序编译、模块边界、Markdown 本地链接及 diff 检查通过。

运行证据及 HTML：`runs/q2-memory-state-20261028/`；包含源文件摘要、制品摘要、测试首次失败和修正日志、四轮结果、协调器与 Worker trace、Spark event log、逐轮分析。采集脚本处理 Worker 首次引导与重启后的多个 session，避免误选没有执行 trace 的旧 session。当时的 HTML 报告包含资源与数据规模。该路径用于追溯历史产物。

仅本轮自建构建/协调器/Worker/Spark 容器已停止，OOM=false；数据、副本和证据保留。未修改 CASE/NULL 逐值校验引入的临时 Parquet 路径，该项仍是后续执行热点。
