# Worker 失联后的批量输出失效与按需补算

本文记录基于 `0645270` 的历史修复。现行失效与重算以[Master 恢复合同](../design/master.md#fetchfailed-事实汇聚与恢复窗口)为准；下文的持久选择记录和 direct endpoint 探测属于当时的实现。

## 采用的成熟机制与适配

参照 [Spark 3.5.3 DAGScheduler](https://github.com/apache/spark/blob/v3.5.3/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 executor/worker lost、输出撤销与依赖重提原则。不是逐行移植：lemo 使用常驻 Master、Registry registration/incarnation 和任务级完整 Parquet 输出，该历史切片没有外部 Shuffle 数据副本。

- 注册服务路径：Backend 在事件泵 refresh 时用 Registry valid 检查已知注册。过期/代次替换触发输出所有者失效；Drain 只停止 offer，valid 仍为真，不撤销输出。节点暂时被任务传输隔离不等于确认输出丢失。
- direct endpoint 路径：没有 Registry 租约，增加独立周期健康探测，每秒最多启动一轮；连续三次健康 RPC 失败后声明本实例失效，发现 incarnation 改变立即撤销旧实例并发现新实例。单次 task/file 超时不触发整批撤销。超时判断不证明旧进程已停止，不因此释放未知终止的预留；已经声明失效的同一 incarnation 不重新准入。
- TaskScheduler 按 endpoint/incarnation/registration 去重通知。先撤销仍在活动 TaskSet 内的已选中分区，再推进剩余任务；失效节点的活动任务不再接受成功结果。普通任务基础设施重试、Attempt 编号和现有预算继续沿用。
- DAG 在同一串行事件泵将通知交给 Coordinator。后者查询 Tracker 上该实例的全部有效输出，并按注册代次过滤，批量撤销，更新 Stage 物化状态、持久选择失效记录和历史；尚未移交 Tracker 的 pending selection 同样撤销。远端持久表发布结果保留。
- DAG 从尚未完成的结果向上遍历依赖，完成的下游阶段作为边界。失效祖先只有仍被需要时才重提，任务生成仍跳过有效兄弟分区。已经计算完成并选中的下游结果不会因上游文件后续丢失而失效。
- 恢复保存的选择前，同时检查原注册围栏；旧注册即使文件尚在，也不能重新登记为当前有效输出。

通知不跨查询直接操作别的 Tracker。各查询通过自己的事件泵观察同一个 Registry 权威状态，各自撤销自己的输出。不改变 Dataset/分区映射，不释放独立 Shuffle 服务数据，不添加 AQE、缓存、推测执行或新重试预算。

## 验证

**没有运行任何测试、基准、业务查询或故障注入程序。** 按用户要求只执行编译和静态检查。

- Debug 编译和链接通过，包括修改后的 master_control 测试程序。
- 模块归属/include 检查通过（177 个源文件/头文件），差异空白检查通过。
- 补充但未运行：两个已选中分区在未完成 TaskSet 内同时失效并仅补这两个分区；同地址新旧 incarnation 围栏；Drain 与注册替换分类；Worker lost 与 FetchFailed 衔接；健康兄弟继续计算；已完成下游阻止不必要的上游重算；通知去重。

运行正确性、取消竞态、真实进程/网络故障、检查点恢复、Linux 和物理多机均未在本次验证。周期探测的成本与固定 direct endpoint 判失阈值尚未做容量或性能测量。失效后若不再重算某个已完成下游的祖先，该祖先当前完整阶段统计不再可用，现有查询统计导出会按已有规则放弃不完整诊断，不影响已发布结果。
