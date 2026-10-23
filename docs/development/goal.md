# 当前开发目标：开源表与 Spark 调度合并

日期：2026-10-23。main 输入 `6c0cade`；完整合并 `codex/spark-scheduling` / `63a9d27` 和 `codex/table-access-boundary` / `654162f`，保留原提交历史，不 push。

保留 Worker 预扫描移除、控制台观测及所有历史记录；调度拆分后的 TaskSet 路径继续采集 Attempt 计时。设计以总体设计为唯一权威，调度计划 S03—S07 不启动。开源表限同机共享目录、无分区、单写者，无跨表事务。

状态：完成。依赖及模块边界预检通过，最终主仓库完整回归 55/55（838.60 秒），独立元信息服务 2/2（0.60 秒）通过。实际结果见[集成记录](../work-items/table-scheduling-integration.md)。

此前交付：[控制台集成](../work-items/console-observability-integration.md)、[预扫描移除](../work-items/worker-input-prescan-integration.md)、[S01](../work-items/S01-spark-scheduling.md)、[S02](../work-items/S02-event-recovery.md)、[开源表交接](../work-items/open-table-merge-handoff.md)。这些记录保留各自基线及历史验证。
