# 当前开发目标：Spark 基础调度正常执行链路

日期：2026-10-23。用户授权“设定目标然后做”，在从本地 main 创建的 `cspark-execution` worktree 实施；基线 `a6f6530`。原 Catalog/参数集成目标已完成，历史证据见 [C03/P07 集成](../work-items/C03-P07-integration.md)。

目标：按 Spark v4.0.1 的对象分工和正常执行流程，把同步逐 Stage 执行改为 DAGScheduler → TaskSchedulerImpl → TaskSetManager → SchedulerBackend → 既有 Worker/DuckDB；同一查询的独立就绪 Stage 一起竞争资源，已完成分支及时推进下游。

范围：固定类型化计划、任务集管理、资源交接与正常完成事件。保留既有身份/注册围栏、检查点、重试预算、取消、结果验收及恢复能力。Worker/DuckDB 计算实现与线协议不改。

非目标：完整 Spark 运行时、RDD API、AQE、缓存、公平池、推测执行、Shuffle 数据面重构、完整 FetchFailed 状态机移植及 master HA。

实现与 Spark 源码映射、适配差异、验证见 [S01 记录](../work-items/S01-spark-scheduling.md)。当前状态：本期第一步完成；最终完整回归 50/50 通过，代码与制品校验值已记录，未提交、未推送。
