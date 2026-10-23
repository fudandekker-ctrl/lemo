# S01：Spark 基础调度正常执行链路

日期：2026-10-23。基线 `a6f6530`；工作目录 `cspark-execution`。用户授权实现第一步，目标设计以 [总体设计 §4](../design/README.md#4-compute-master) 为准。本文件记录实施与证据，不另定义总体架构。

## 范围与源码归属

master/query 拥有 DAG 的依赖推进和 Coordinator 交接；master/scheduling 拥有 TaskSetManager、TaskSchedulerImpl 与网络 Backend；现有资源账本、规划器、线协议、Worker/DuckDB、Catalog/TM 不改。

正常路径从 Coordinator 顺序阻塞调用 Stage，改为提交全部就绪 Stage，由调度 poll 返回完成事件；Coordinator 完成已验收结果登记后，DAG 才解除下游依赖。一个分支完成即可推进自身下游，不使用整批 Stage 完成屏障。

## Spark v4.0.1 对应关系

| 固定参考源码 / 流程 | 当前 C++ 文件 / 适配 |
|---|---|
| [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)：submitStage、submitWaitingChildStages、TaskSet 提交与完成推进 | `master/query/dag_scheduler.cpp`：固定 PlanStage 的 waiting/running/completed；Stage 构造仍由既有 StagePlanner 完成，未移植 RDD 图发现或 ActiveJob 体系 |
| [TaskSchedulerImpl.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala)：submitTasks、活跃 TaskSet 排序及资源交接 | `master/scheduling/task_scheduler.cpp`：submit_tasks / poll 管理同 Query 多 TaskSet；跨 Query 保留原共享 FIFO/账本，未成为 master 全局单 TaskScheduler |
| [TaskSetManager.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)：任务与 Attempt、资源接纳及成功/失败处理 | `master/scheduling/task_set_manager.cpp`：独立对象持有任务状态，advance 完成接纳、状态处理及原重试/选中协议；失败原因和重试语义仍保持基线，未完整移植 Spark 分类 |
| [SchedulerBackend.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/SchedulerBackend.scala) / [CoarseGrainedSchedulerBackend.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala)：成员/资源交接、派发与状态传输 | `master/scheduling/scheduler_backend.cpp`：隔离现有 Worker RPC；状态仍轮询，不宣称实现 Spark 推送协议 |
| Executor / TaskRunner 的任务管理与本地计算入口 | 继续使用现有 Worker 任务服务和每 Worker 一个 DuckDB 实例、独立任务连接；没有移植 Spark SQL 算子或内存/线程引擎 |

本期是按上述结构落地的基础正常链路；不能把它描述成完整 Spark 调度器移植或语义等价验证。

## 保留能力与适配限制

- Attempt 编号仍按 query/stage/task 单调分配，选中结果仍使用原持久检查点和注册围栏。
- poll 统一统计所有活跃 TaskSet 的在途量，避免多个 Stage 各自按节点总容量超派发；注册表仍是跨 Query 资源权威。
- 输入失效恢复保留兼容桥接：先撤销整个 Query 的就绪项并排空在途任务，再挂起旧 TaskSet、同步补算上游。递归 run 不能吃掉其他 TaskSet 完成事件；完整事件式 FetchFailed 移植留待下一片。
- StageExecutionState 继续拥有持久轮次与日志，DAGScheduler 仅拥有本次正常执行的依赖推进状态；日志不能授权恢复复用。
- 既有 Stage 额外验收边界、Master 中间数据镜像、最终 DuckDB 结果收尾及每 Query 一个调度实例均保留。
- 不扩展 AQE、缓存、公平池、推测执行或 Shuffle 数据面，不声明 Linux、物理多主机或性能验证。

## 验收与当前证据

- 在现有 master_control 扩展确定性后端：独立分支必须同时派发，快分支下游必须在慢分支结束前启动；检查输出登记先于下游、TaskSet 共享容量、完成事件唯一、恢复全复用时空任务集完成。
- 后端另模拟 FetchFailed 与仍在运行的兄弟 TaskSet，检查排空后重入、单调 Attempt 及兄弟完成事件不丢失。
- 真实 network_cluster 的分支 Join 检查 events.log：两个独立上游均已派发后才选择首个结果；继续使用真实 DuckDB 对照结果。
- 旧数据丢失 fixture 显式等待生产者 selected 检查点后再删除文件；不再依赖“兄弟 Stage 已运行就代表前面的 Stage 完成”的串行假设，未向生产 Worker 添加故障开关。
- 新 worktree 独立构建，复用原目录已固定版本的依赖文件；不写原 checkout 的源码或 build。
- 聚焦检查已通过：master_control、scheduler_retry、typed_recovery、bound_aggregation_network、bound_plan_network；network_cluster 通过（180.24s）；最终完整回归 50/50 通过（602.14s）。

### 验证环境修正

首次完整回归在 s3_table_write 的 insert.context 路径断言失败：本 worktree 通过符号链接复用 DuckDB 扩展目录，fixture 保存传入的绝对路径，测试预期却使用 resolve() 后的物理路径。该轮在后续 s3_scan 期间中断，记录为环境阻断，不计作完整调度回归成功。

将扩展制品复制到 worktree 内真实目录后，原 s3_table_write 不改断言通过（55.46s）；没有改业务代码。其他固定依赖继续只读复用。中断日志见 `runs/S01-environment-interrupted-ctest.log`，环境复查见 `runs/S01-environment-recheck.log`；修正环境后重新运行最终完整回归。

## 最终交付

最终 Debug 制品完整 CTest **50/50 通过**，耗时 602.14s；network_cluster 175.01s，通过真实 Worker 的重复提交、丢失回包、输出丢失、级联重算、SIGSTOP/SIGKILL、迟到结果和取消检查。模块归属检查通过（167 个源码/头文件），S01 文档链接与差异空白检查通过。

详见 [机器可读验证记录](S01-validation.json)；原始日志与 JUnit 分别保存在 worktree 的 `runs/S01-final-ctest.log`、`runs/S01-final-ctest.xml`。最终回归前后核对 13 个改动代码/构建文件及 cspark 可执行程序 SHA-256，均未改变。没有执行无关的独立 Catalog/TM 服务回归，也未在完整回归后重复 quick 或追加 delivery。

本期第一步已完成；代码保留在该 worktree，未提交、未推送，原 main checkout 干净。完整事件式 FetchFailed、跨 Query 单 TaskScheduler、Shuffle 管理与计算交接收敛均仍是后续工作；本期验证不外推为完整 Spark 调度实现、Linux 或物理多主机验证。
