# 查询失败与AQE诊断在清理后的有界留存

日期：2026-10-28，基线 `8ec8ab5`，分支 `codex/architecture-boundaries`。用户接受AQE调整失败时SQL失败，要求留日志交人判断关闭AQE或修bug；不增加HA、自动重跑、查询续接或多对象原子安装。

当前失败留存以[恢复指南](../guides/recovery.md#失败诊断留存)为准：服务根跨会话保留有界摘要与事件尾部。下文的 AQE 文件复制和每会话预算描述的是历史实现。

## 当时的路径与缺口

Coordinator::execute受控异常 → 保留原查询围栏、AQE快照、abandon/abort及cleanup → QueryService保存failed/SQLSTATE/原异常 → release或租约清理 → 删除查询目录。

AQE观察器已有stage/revision、输入generation、候选与安装阶段；原异常保存在查询状态。默认AQE文件随查询目录被删除，释放后的内存observe只保留最近16条且服务关闭即丢失。外部AQE目录虽可配置，但默认行为不足以把原错误和快照一起交给人排查。

## 固定上游实际检查

Spark **4.0.1** commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，从官方源码读取并保存在 `runs/aqe-failure-retention/upstream/`：

- `SQLExecution.scala::withNewExecutionId0` 附近catch/finally：捕获原Throwable、重新抛出；结束事件携带errorMessage（SparkThrowable格式或异常字符串），与执行ID关联。
- `SQLAppStatusListener.scala::onExecutionEnd`：保存completionTime和errorMessage；`cleanupExecutions`按已完成记录淘汰，`UI_RETAINED_EXECUTIONS`限制状态数量。
- `SQLAppStatusListenerSuite.scala`：`SPARK-40834` 检查结束事件中的错误字符串；`eviction should respect execution completion time` 检查完成顺序与有限留存。

采用错误随查询身份保留、诊断生命周期独立于计算载荷及历史有预算的原则。差异：lemo沿既有本地QueryService释放路径，不引入JVM、事件总线、KV状态库或历史服务；按归档时间保留本会话16条，不等同Spark完成时间淘汰。没有更改AQE变换/安装、调度/恢复机制，未运行上游测试，也未审计其全部日志/历史服务。

下载两个源文件最初遭遇TLS EOF，原错误保留，官方raw重试成功；这是源码取得问题，不是产品测试失败。

## 历史实现

`query_service.cpp::retain_failure_diagnostics` 在原状态锁外、删除目录前写 `logs/failures/<query-id>/`：

- failure.txt：query/state/SQLSTATE/phase/创建开始完成时间、原错误最多4096字节。
- AQE快照最多256KiB原字节复制；缺失/不可读/超大显式记录，不将截断JSON当合法快照。
- 事件日志最多最后32KiB，不复制结果、检查点或完整计划。
- 有专用advisory归档锁；临时目录完成后rename，正常文件系统下保留最近16个归档。清理临时文件、输出告警也不应让advisory错误逸出。

成功/取消不新增失败摘要；缺失AQE不冒充成功或证明未执行。当时配置外部 AQE 目录时沿原导出位置复制，外部目录策略保持。不会用摘要更新计划或重放SQL。目录的存在不证明全部取消/远端清理成功；SQL失败不自动证明业务写入未提交。

这是正常释放时留存，直到释放之前原状态/查询目录继续沿现有行为；不承诺硬崩溃前已经持久保存。不同旧服务会话仍按原规则留给人工管理，16条是每会话正常留存预算，不是整个磁盘硬上限。

## 测试与开发结果

扩展现有 plan_service：

1. 真实Worker读损坏Parquet失败，比较终态原错误与SQLSTATE；释放查询后原目录消失、AQE原快照字节一致，成功查询不被归为失败。
2. 17次规划失败检查归档上限和淘汰；缺失快照显式标missing。
3. 超大快照标oversized、不复制；事件尾部恰为32768字节。
4. 归档根路径被普通文件占据，仍可release并删除原目录，observe保留原错误。
5. 短租约自动清理失败查询，服务正常关闭后仍可读取本地摘要。

首次开发测试在最后断言误用活动查询diagnostics接口查询已释放错误，失败（1.42秒）；此前真实失败快照和留存检查通过。改用既有observe接口，未修改生产错误/释放合同，补充字节预算后1/1通过（1.48秒）；随后添加租约及正常关闭场景，1/1通过（1.56秒）。这些是开发证据。

最终预检：全部消费者构建、模块边界、文档/差异/注册与标签检查；冻结制品后选择 module_boundaries、plan_service、consumption 与 pg_deferred_scalar。分别覆盖本次实现和夹具、消费释放/取消既有合同、真实PG标量报错及条件分支。生产AQE阶段生成、持久链或Worker协议均未改，不机械重复既有47/全库范围。

## 最终结果

完整消费者构建、模块边界（234个源/头文件）、本地文档目标、diff及选中注册检查通过。最终选定 **4/4通过，18.73秒**：module_boundaries、pg_deferred_scalar、consumption、plan_service。无跳过、无环境或产品失败。源/主要二进制摘要在验收前后相同；不因收尾文档更新重复运行。

日志、JUnit、注册与选择表、源/二进制和固定Spark源码摘要、results.json保存在 `runs/aqe-failure-retention/`。本次新测试原始失败及后续开发验证也分别保留；不把开发阶段写成全绿。

未注入每个AQE安装子步骤异常、未验证磁盘断电/硬崩溃、Linux/多机或所有外部诊断目录组合。新增归档是尽力诊断，不声明完整故障审计、清理原子性或生产可用性。未提交、未推送。
