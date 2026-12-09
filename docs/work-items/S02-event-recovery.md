# S02：Spark 式事件恢复与 Stage Attempt 围栏

日期：2026-10-23。历史基线 `1f0df14`。固定源码对照和验证仅适用于该历史切片；当前职责与实现边界见[master 设计](../design/master.md)及[Shuffle 设计](../design/execution/shuffle.md)。 当时的持久检查点、Stage 轮次和选中记录属于旧实现。现行查询执行状态的重启边界见[查询恢复指南](../guides/recovery.md)。

## 输入输出与文件归属

输入为固定 ExecutionPlan、已验收的输出身份、Worker 状态及原有注册/资源账本；输出为带持久 StageExecutionIdentity 的 TaskSet 完成/失败事件、必要依赖重提及唯一有效选择。

master/scheduling 拥有任务失败分类、TaskSet 退役/重试、资源及队列围栏；master/query 拥有 DAG 阶段恢复、Coordinator 输出缓存和持久生命周期交接。现有 Worker/DuckDB、线协议、Shuffle 存储/传输及 Catalog/TM 不改。

## 固定源码映射

| Spark v4.0.1 | C++ 实现与适配 |
|---|---|
| [TaskEndReason.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/TaskEndReason.scala)：失败原因及 countTowardsTaskFailures | `master/scheduling.hpp` 的 TaskFailureReason：永久计算/输入错误、ExecutorLost、FetchFailed、Cancelled、InvalidResult；现有 failed 协议没有完整异常类型，保持终止，不猜错误文本 |
| [TaskSetManager.handleFailedTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala#L884)：任务失败、FetchFailed 后 zombie、结果处理 | `scheduling/task_set_manager.cpp`：基础设施丢失留在任务集内重试；FetchFailed 发出事件并退役旧任务集，仅取消和核对本任务集在途任务，不能选用迟到结果 |
| [DAGScheduler.handleTaskCompletion](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1909)：Stage Attempt 围栏、输出失效和 Stage 重提 | `query/dag_scheduler.cpp`：按 TaskSet ID / Stage ID / round 处理完成与失败，失效精确生产者输出，等待必要依赖后重提缺失子集；兄弟分支不排空 |
| submitStage / submitMissingTasks / submitWaitingChildStages | `DAGScheduler::run` 及 Coordinator 回调：保留有效分区，修复生产者已运行时去重，部分修复期间又丢失的分区留待下一轮，完成事件经输出/依赖核对才能解除下游 |

## 失败规则与身份

| 原有 Worker 状态 / 本地事实 | 分类 | 动作 |
|---|---|---|
| failed | TaskError，永久 SQL/输入错误 | 记录并终止；不重试 SQL/Schema 错误 |
| 失联、超时或 lost | ExecutorLost | 同 Stage Attempt 内重试，未知终止保留预留；不计任务失败次数 |
| fetch_failed | FetchFailed | 当前 Stage Attempt 退役，精确输入交 DAG 核对；不计任务失败次数 |
| cancelled / 本地取消 | Cancelled | 停止接纳与派发，组织清理，不重提依赖 |
| 成功报告不满足输出身份/契约/检查点要求 | InvalidResult | 终止，不当成基础设施故障重试 |

原有 max_attempts 仍是 query/stage/task 跨轮次的总 Attempt 上限，与逻辑任务失败次数分别表达。FetchFailed 或取消不计失败次数，不表示可以无限创建 Attempt；不宣称已经复制 Spark 全部异常、预算配置和故障分类。

StageExecutionState 分配的持久 round 原样传到 TaskSetManager 和事件；DAG 只接受当前 TaskSet / Stage / round。失效任务集的运行资源在确认终态后释放；未知状态保留全局预留，直接后端禁用该节点。FifoTaskQueue 撤销按完整 Attempt 核对，旧轮次不能删掉替换轮次的排队项。查询 abandon 也停止后续接纳。

输出失效按当前选中的 Attempt 和物理 block key 核对。多个消费者报同一丢失输出只产生一次失效/补算；新输出已经替换时，旧输入失败仅触发消费者重绑，不再次重算生产者。已选、仍有效的兄弟分区保留。最终结果镜像及远端都丢失时也重新进入同一个 DAG 事件泵，不存在另一套递归恢复路径。

## 验收

- master_control 的确定性后端要求：生产者在无关兄弟仍运行时完成修复；两个消费者同时报错时生产者只补算一次，另一个消费者迟报旧输入时不失效新输出；旧 Stage Attempt 的迟到成功不进入验收；旧队列撤销不影响新 Attempt。
- 在 FetchFailed 与重提之间注入取消，禁止任何新 Attempt；abandon 后即使外部取消回调未置位也不能接纳任务。
- 结果身份错误为 InvalidResult 终态；ExecutorLost 在同 Stage round 内新建 Task Attempt；空任务集恢复与旧轮次提交拒绝仍验证。
- network_cluster 新增真实 Worker 场景：测试驱动删除上游文件与镜像，在单 Worker 两槽位上确认上游重新选中、下游已重提时，独立兄弟仍 running；结果对照单机 DuckDB，无关分支只执行一次。独立聚焦入口：`./build/network_test --dag-recovery ./build/lemo`，完整网络套件也覆盖该场景。
- 保留原 typed_recovery、网络级联重算、镜像回退、真实 Worker 失败、重复提交和取消检查。原级联断言改为一个 FetchFailed 加一个退役 peer，而非两个重复 FetchFailed；原最终结果预算耗尽断言改为已知丢失仍立即记录 invalidated，不保留虚假的 selected 状态。

## 当时的验证与限制

初步聚焦 master_control、scheduler_retry、typed_recovery、bound_aggregation_network、bound_plan_network 已通过；新增真实并发恢复场景已通过。完整 network_cluster 聚焦通过（249.67s）；最终版本的 master_control、cluster_service、typed_recovery、scheduler_retry 聚焦也已通过；最终完整回归 50/50 通过（660.11s）。

一次开发期网络检查在最终镜像损失/预算耗尽的历史断言停止：新流程在确认丢失时立即失效输出，旧断言只在补算成功后才要求 invalidated。检查事件与终态后，保留立即失效行为并增强断言；没有放宽总 Attempt 上限、结果正确性或失败发布检查。该轮日志为 `runs/S02-network-focused.log`，不计作完整套件成功。

本期不包括完整 Spark 运行时、RDD/ActiveJob、异常反序列化体系、MapOutputTracker 服务、Shuffle 数据面、跨 Query 单 TaskScheduler、AQE、缓存、推测执行、master HA、Linux 或物理多主机验证。仍为 RPC 轮询；Coordinator 镜像与最终 DuckDB 结果物化保留。

## 最终交付

最终 Debug 制品完整 CTest **50/50 通过**，总耗时 660.11s；其中 network_cluster 201.14s。源码/头文件归属检查通过（167 个文件），差异空白、S02 文档链接及环境预检通过。最终回归前后 13 个改动代码文件及 lemo 主程序 SHA-256 一致。

详见 [机器可读验证记录](S02-validation.json)；原始日志与 JUnit 保存在 worktree 的 `runs/S02-final-ctest.log`、`runs/S02-final-ctest.xml`。完整回归后不重复 quick，不运行无关的独立 Catalog/TM 回归。

该历史切片的验证不覆盖 Shuffle 数据面或跨 Query 单 TaskScheduler；其当前状态以正式设计为准。
