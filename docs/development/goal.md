# 当前开发目标：Web 控制台与常驻服务观测集成

日期：2026-10-23。用户授权将 `codex/console-observability` / `4cbb85e` 合入 main，保留 main 改动并完成验证，不推送。

main 输入 `97eb8f9`，共同基线 `a6f6530`；自动合并无文本冲突，保留输入预扫描移除及其测试和交付记录。浏览器验证补齐 Task 起止时间显示的一行格式修正。状态：完成；预检及真实浏览器检查通过，主仓库完整回归 52/52、独立元信息服务 2/2 通过。

范围、命令与结果见[集成记录](../work-items/console-observability-integration.md)。按既定流程在合并提交后清理源分支；源 worktree 已被外部移除，保留其他开发中的工作树。前一目标见[Worker 输入预扫描移除接入](../work-items/worker-input-prescan-integration.md)。

## 已完成分支目标：S02 事件式失败恢复

日期：2026-10-23。用户授权“提交吧，然后继续做”。已将 S01 保存为本地提交 `1f0df14`（Add Spark-style normal task scheduling），分支 `codex/spark-scheduling`，未推送；S01 原完整回归 50/50 的证据仍属于该提交之前的同内容制品。

本期以 `1f0df14` 为基线：按 Spark v4.0.1 TaskSetManager.handleFailedTask / DAGScheduler.handleTaskCompletion 的分工，移除整个 Query 排空与同步递归上游重算桥接。FetchFailed 使对应 Stage Attempt 退役，DAG 核对精确输入、失效对应输出、去重生产者修复并只提交缺失工作；无关兄弟分支继续运行。

现有持久 Stage 轮次原样关联 TaskSet 事件，旧轮次结果和排队项清理不能覆盖或删除新轮次；Task Attempt 编号、注册围栏、检查点、取消与总预算保持。Worker/DuckDB 计算、线协议、Shuffle 数据面、Catalog/TM、AQE 和缓存不扩展。

本期状态：完成，最终完整回归 50/50 通过（660.11s）；映射、验收及限制见 [S02 记录](../work-items/S02-event-recovery.md)。已完成验证，作为独立本地提交保存，不推送。

## 后续交接

S02 已保存为本地提交 `8d8d696`，未推送。分布式计算的整体计划见[整体实施计划](distributed-compute-plan.md)；本次仅整理路线与验收，不启动 S03 或扩大 S02 范围。
