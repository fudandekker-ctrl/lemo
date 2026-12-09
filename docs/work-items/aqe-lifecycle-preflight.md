# AQE 安装前生命周期核验

本页保留 AQE 安装前置核验的历史修复及聚焦验证。现行安装顺序、异常围栏和剩余验证见[Master 设计](../design/master.md#aqe-激活异常与独立快照契约)。

Coordinator 原先先安装输出/Shuffle，再由 StageExecutionState 检查 round/state，已启动或取消阶段可能在前面状态已改变后才拒绝。现复用原 replacement_tasks 检查，提供只读 validate_unstarted_tasks，在串行查询事件路径上的首个输出所有者安装前调用；安装仍重验。不新增状态权威、授权token或原子切换。中途异常仍由既有catch放弃调度、终止生命周期并清理，查询失败，不承诺回滚继续成功。

源码依据：实际读取 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AdaptiveSparkPlanExec.scala 计划同步及物化后创建新Stage；AdaptiveQueryExecSuite 的 SPARK-30291 物化异常、SPARK-47148 取消后停止提交Shuffle作业。采用激活前一致性及失败停止约束，保留lemo多对象所有权/查询失败清理，不复制JVM对象布局。上游测试未执行。

统一runner报告 `runs/test-runner/20261029T035645Z-ec80014f/report.json`：dataset 1.175秒、master_control 1.104秒通过。新场景验证重复预检不改变状态、重复阶段拒绝、取消后拒绝、已启动阶段在输出变更前拒绝。后续dataset报告 `runs/test-runner/20261029T044857Z-b664521a/report.json` 同样通过；网络 typed_execution 在 `runs/test-runner/20261029T045825Z-9e25b6e0/report.json` 通过，但它们来自包含未提交规划改动的工作区，不能宣称本独立提交已单独进行完整网络回归。收尾只提取本修复对应测试，不改变已验证运行代码，不机械重复测试。

仍缺：安装各步异常的真实网络注入、revision/generation与迟到事件组合、完整资源释放及失效重算验收。这些保留后续范围，不在本修复中宣称已覆盖。该修复依赖既有ExecutionPlan和Stage生命周期，不依赖旧BoundPlan优化；采用DuckDB原生规划后仍可复用。
