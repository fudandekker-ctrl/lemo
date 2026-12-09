# master DAG 边界归位

日期：2026-10-23。基线：`265e17d`；分支：`codex/master-dag-boundaries`；独立 worktree：`/Users/dekker/.codex/worktrees/73cc/lemo`。

## 范围与实现

以下职责描述对应该次迁移。现行调度、输出权威与恢复入口见 [Master 设计](../design/master.md)和[模块源码参考](../reference/modules.md#当前保留的实现形态)。DAGScheduler 沿用 Spark v4.0.1 的 Stage 决策分工，根据有效输出决定缺失任务、推进父子阶段、处理 FetchFailed 及最终结果丢失，并驱动 StageExecutionState。StageOutputTracker 集中保存已选 Attempt、有效分区、位置、物化 generation 与统计。Coordinator 保留输入固定、恢复核验、任务请求适配、文件验收/镜像、取消/发布围栏、表交接和清理。

QueryService、TaskScheduler/TaskSetManager 策略、线协议、恢复格式、Attempt 预算及表提交机制保持；未增加 AQE、异步输出处理、全局单调度实例或 Query 终态交接改造。

## 验证

独立 Debug 构建成功，无编译警告。复用主目录固定 DuckDB、PG、测试 Python、Hudi 和元信息二进制；扩展文件复制到本 worktree，build/runs 独立。开发初次编译发现并修正 Coordinator 命名空间迁移错误；首次聚焦调用早于构建结束，未找到可执行文件，属于验证时序错误，不计为测试执行失败。构建完成后原聚焦 master_control 通过；新增恢复及最终输出修复场景后重新验证。

- 更新后的聚焦 `master_control`：1/1，通过（3.01 秒）。沿用独立分支并行、FetchFailed、共享输入迟报、并发丢失及修复中取消场景；新增已核验 Stage 输出免重算、恢复回调只执行一次、最终输出丢失统一重算以及旧身份不能失效替换输出。
- 模块所有权/include 检查：通过，171 个源码及头文件；`git diff --check` 通过。
- 最终完整主仓库 CTest：**55/55 通过，1338.00 秒**，只运行一次。包含 resident frontend、Catalog/元信息集成、普通文件/Hudi 分布式写入、S3/HDFS/Iceberg、Coordinator 检查点、类型化恢复、取消/消费租约、任务重试和网络集群；`network_cluster` 351.73 秒，通过真实 Worker SIGKILL、必要分区重算和兄弟分支持续运行等检查。
- 日志保存在本 worktree 的 `runs/master-dag-boundaries/{build.log,ctest-final.log,LastTest.log}`（忽略生成文件）；原完整回归日志 `/tmp/lemo-master-dag-final.log`。
- 独立 C++23 元信息服务源码和构建未改动，不重复其独立回归；主仓库的真实元信息服务集成已通过。

验证范围为 macOS ARM64、本地/回环，不代表 Linux、物理多机、性能容量或完整 Spark 兼容。QueryService 终态交接、每 Query 调度实例、同步镜像和 Backend 清理边界保持原实现，属于后续独立范围。代码保留在本分支工作区，已本地提交、未合入 main、未推送。
