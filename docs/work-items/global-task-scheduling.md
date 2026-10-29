# 全局 TaskSet 调度与资源 offers

## 范围与源码依据

固定参考 Apache Spark **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际读取官方固定源码及下列测试，没有执行 Spark 测试，也不声明完整 Spark 调度器已迁移。

| Spark 源码 | 实际核对与采用 | cspark 适配 |
|---|---|---|
| [TaskSchedulerImpl.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala)：resourceOffers、resourceOfferSingleTaskSet、statusUpdate、cleanupTaskState | 有序 TaskSet 消费共享 offers；Task ID 直接定位 TaskSet/Executor；终态清理索引 | 常驻 master 的全局宿主先推进状态，再按查询优先级/Stage ID 分配；完整 Attempt 身份索引当前任务及历史 |
| [Pool.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/Pool.scala)、[SchedulingAlgorithm.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/SchedulingAlgorithm.scala)：getSortedTaskSetQueue、FIFOSchedulingAlgorithm | priority 后按 Stage ID 排序；先序消费资源，不逐 Task 重建前序证明 | Query 接纳 ticket 为 priority；查询内按 Stage ID 排序。FifoTaskQueue 只保存优先级、TaskSet 摘要和诊断 |
| [TaskSetManager.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskSetManager.scala)：addPendingTask、dequeueTaskFromList、handleSuccessfulTask、executorLost | pending 下标队列、Attempt 索引、成功计数；失败恢复、zombie 及迟到结果处理 | 无本地性需求时使用单 pending 队列；在途下标与完成计数由原状态所有者维护；保留原失败分类及轮次/注册围栏 |
| [CoarseGrainedSchedulerBackend.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala)：makeOffers、launchTasks、StatusUpdate | 增量资源记账、事件及周期唤醒；资源传输与 TaskSet 策略分离 | Registry 保持共享容量权威，维护上报活跃身份与预留的并集；同一资源域每轮一次 offers 快照，预留再核对实时容量 |
| [DAGScheduler.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)：submitMissingTasks | 根据缺失分区集合生成任务 | 保留原缺失任务身份，使用集合查找替换逐 Task 线性搜索 |
| [TaskSetManagerSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSetManagerSuite.scala)、[TaskSchedulerImplSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskSchedulerImplSuite.scala) | 连续无位置偏好 offers、本地性等待，以及 SPARK-45527 高优先级先分配、剩余资源交较低优先级 TaskSet | 本项目测试覆盖反向上下文挂接、反向 Stage 提交、容量耗尽与释放、去重记账及既有取消/重试/失联路径；不迁移 GPU 或本地性策略 |

## 保留差异与失败边界

- cspark 在一个常驻 master 中管理多查询和共享 Worker；Query ticket 取代 Spark Driver 内的作业优先级，Registry 保持唯一容量权威。
- 不导入 JVM、Spark API、本地性、推测执行、Barrier、FAIR、动态分配或 master 重启恢复。
- 不改变 Worker 线协议、Attempt 预算、输出验收、固定输入、Stage 轮次、表发布及取消裁决。后台操作仍使用固定身份和有界池，每查询准备/验收回调继续串行。
- 派发未知及退休任务的终止未知仍保留预留；心跳活跃记录与预留去重。旧注册的状态、释放和选中输出不能作用于新代次。
- 调度线程事件唤醒并保留原周期兜底；尚未实现 Spark 的单 Executor 定向 offers。查询状态锁忙时跳过，不承诺该情形下严格 FIFO；选择临界区与诊断仍可能有本地文件操作。
- 失联输出检索、TaskSet 退役和 DAG 依赖推进仍有扫描，没有宣称整个控制面常数复杂度或无锁化。

## 复杂度边界

令 R 为 pending Task 数、H 为查询见过的 Worker 实例数、K 为活跃 TaskSet 数、A 为保留 Attempt 数、B 为单 Worker 活跃与预留记录数。

- 删除每 Task 的完整候选副本，候选空间不再为 O(RH)。pending 与在途下标为 O(T)，历史和索引为 O(A)，查询 Worker 视图仍为 O(H)。每资源域一轮共享 O(W) offers，转换到查询视图时临时使用 O(W+H) 索引与候选。
- 查询按优先级排序，查询内 K 个 TaskSet 按 Stage ID 排序；pending 在容量耗尽后停止尝试，不对所有等待任务重新发布候选。自定义放置或实时容量拒绝仍可能扫描 offers，不宣称每次分配最坏 O(1)。
- 注册表容量读取 O(1)；心跳以活跃身份去重，并遍历预留重建并集数量，平均 O(B)，空间 O(B)。预留/释放仍有成员及预留有序表查找，不是全路径 O(1)。
- 状态分发、当前 Attempt 和历史定位使用哈希索引，平均 O(1) 定位；状态转换、验收、输出失效另计。
- Stage 缺失任务筛选从 O(tm) 改为 O((t+m) log(m+1))，保留任务定义顺序与稀疏 Task ID。

## 验证边界

验证入口为 `python3 scripts/run_tests.py`。直接检查选择 master_control、cluster_registry；最终范围另包含 scheduler_retry、network_cluster、cluster_service 以及模块边界和文档检查。覆盖共享 FIFO、资源预留/释放、真实 Worker 交接、取消、退役、重试与输出失效；不因此证明大集群吞吐或其他 SQL/表格式能力。Linux 和三机运行使用 [显式远程入口](../testing/runner.md#显式跨机-taskset-验证) 单独取得证据：固定两台 Worker、低 CPU 配额及 fixture 的 15 秒准入时限，规模查询可因排队超时而失败，不能把失败场景写成吞吐成功样本。实际制品、通过/失败及回收结果以交付报告为准。

已有 Linux 与三机结果属于基线 `504f371` 上的调度变更及旧 TCP 传输制品，不能外推到与 gRPC main 的整合制品。整合保留 main 的注册期间 lost 状态围栏、Worker 生命周期及 gRPC 协议；整合范围检查中 master_control、cluster_registry、scheduler_retry、network_cluster、cluster_service、membership_wire、模块边界 7 项通过，runner 和文档检查通过；transport_rpc 在 60000 次串行调用阶段超过原 60 秒上限，隔离单项复验仍超时，原因未定，不能记为通过。该传输实现、接口及测试相对整合前 main 无改动；未延长超时或降低请求量。未重新验证物理多机及大批量吞吐，原远程失败记录继续保留。
