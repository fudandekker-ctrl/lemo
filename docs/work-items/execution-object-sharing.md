# 执行定义的只读共享与修改边界

## 问题与范围

Q40/Q15/Q67单轮trace定位到master的Stage编码后收尾与同步描述：Q67分别约1111ms和570ms，逻辑优化约2ms。它们是墙钟观测，不是逐函数CPU剖析；不能把整段视作可消除开销。此次处理编译、验收、描述和执行之间的对象交接，不改变SQL优化、物理分布、Task/Attempt及输出权威、AQE安装或wire协议。

原则：同步只读借用const引用；跨消费者/异步共享不可变所有者；独占临时值移动；需要修改且原值必须保留时才深拷贝。禁止可变别名、全局地址缓存、用相同Stage ID替代内容/依赖校验、跳过最终图验收。

## 实施边界

- 删除计划/Stage/Task先整体复制再清空成员的构造方式，按保留字段建立独立结果；组装过程借用原计划，结果一次移动提交。
- Region计算模板按原计划内的节点、计算variant及完整内部/外部端口与read-group映射识别；在逐Task绑定之前共享构造结果，只有新计算形状才物化和编码。原有编码内容等价去重保留，动态来源位置、分区仍归各Task。
- 完整验收保持；同一Stage/variant使用既有不可变TaskComputationBase，逐Task只验证动态绑定。独立外部可变输入仍保留规范化/完整校验。
- 编译结果移动进入已有ExecutionPlanSnapshot，描述只消费它已验收的拓扑；Coordinator使用同一快照。原始ExecutionPlan入口仍自行验收，不能用bool跳过。快照查询身份须匹配，旧版本由在途持有者保活。
- 描述需要的协议元信息按计算variant读取一次，逐Task只检查绑定引入的要求；QueryService历史继续仅保留有界文本，不为展示长期保留执行图。
- DuckDB逻辑树在输入替换、投影/类型/列绑定改写前仍保持独立对象；本批不共享可变DuckDB树，不引入跨查询规划实例缓存。

## 固定上游源码依据

实际阅读Spark **v4.0.1**（项目固定commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的：

- [TreeNode.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)：withNewChildren/mapChildren未变返回原对象，clone另行显式递归；[TreeNodeSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala)的children变换、LazyList及描述长度场景。
- [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) submitMissingTasks：Stage公共taskBinary序列化/广播一次，各分区Task引用它；序列化失败abortStage，不发布半成品。采用公共计算与分区绑定分离及失败不生效，不迁入JVM、广播服务或调度权威。另读[DAGSchedulerSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala)的unserializable task、job cancellation及shuffle FetchFailed重提交流程断言。
- [QueryStageExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala)：新reuse wrapper保留原exchange和结果引用，不深拷贝计算或重建输出权威。本项目仍按自身快照、OutputTracker及依赖证明边界，不引入Spark stageCache。

实际阅读固定DuckDB **v2.0.0**源码包的`src/planner/logical_operator.cpp::Copy`（BinarySerializer/Deserializer）及`src/planner/planner.cpp::CreatePlan/Optimize`；保留可变树复制隔离，不替换上游内部结构。未执行上游测试，也不声称迁移完整Spark树或AQE机制。

## 执行编译分层的源码依据

固定 Spark v4.0.1：实际读取 `QueryExecution.lazyExecutedPlan/lazyToRdd/preparations`、`SparkPlan.execute/doExecute`、`RDD.getPartitions/getDependencies/compute/iterator`、`Dependency.NarrowDependency.getParents/OneToOneDependency/RangeDependency`、`ShuffleExchangeExec.shuffleDependency/doExecute`、`DAGScheduler.getOrCreateParentStages/getMissingParentStages/submitMissingTasks`、`ShuffleMapTask.runTask` 与 `ResultTask.runTask`。采用输入要求与执行展开分离、明确父分区映射、Exchange 边界、公共计算与分区 Task 分离。另读 `WholeStageCodegenExec.doExecute/CollapseCodegenStages`：codegen stage 不等于调度 Stage，不移植 JVM codegen 或 RDD 行迭代器。

读取 `EnsureRequirements.ensureDistributionAndOrdering` 及 `EnsureRequirementsSuite` 的 PartitioningCollection、多输入键重排反例，`DAGSchedulerSuite` 的 trivial shuffle with fetch failure：选中输入缺失后补算上游缺失分区，再完成剩余结果，不能由编译器自行另选输出。当前重构只改变编译记录/接口，恢复与取消仍归现有运行模块；未重新审计完整 AQE、广播、推测执行及取消机制，不声称已迁移这些实现。

固定 DuckDB v2.0.0 归档 SHA256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。实际读取 `physical_plan/plan_get.cpp::PhysicalPlanGenerator::CreatePlan`、`operator/set/physical_cte.cpp` 的 consumer 身份/独立读取与注销，以及 `projection_pullup_projection_map.test`、`annotated_and_auto_materialized.test` 的绑定、重复槽及 CTE 场景。节点内原生计算、CTE 状态、列绑定与可变树复制隔离保留；cspark 只选择跨 Task 的计算边界和分区绑定，不复制 DuckDB pipeline、共享交换或 spill 算法。另核对同一归档 `bound_window_expression.cpp::PartitionsAreEquivalent/GetSharedOrders` 及 `materialized_cte_sibling_column_pruning.test`；共享读取与窗口候选的提取保留原生键比较、词法绑定与 occurrence 规则。未执行上游测试。内部结构和接口的唯一合同见[物理计划设计](../design/physical-plan.md#执行编译的内部边界)。

## 验证要求

先完成代码和失败路径审查，再使用统一runner核对注册。聚焦覆盖：共享基座与独立Task绑定、不同variant、Region内部/外部端口与read-group差异、序列化相同、非法图仍拒绝、快照查询身份、外部可变输入隔离、旧AQE版本在途持有、取消/失败和历史描述释放。复用既有观测开关检查；最终按这些受影响边界选一次验收，不跑无关完整99或重复quick。性能验证若进行，仍独立小实例、每条一次、无预热，不以单样本声称稳定加速比。

## 本批结果与仍保留的边界

已实现上述编译共享、快照交接、基座复用和描述路径，原始可变值入口及全部图/动态绑定验收保留。计算基底直接保存受检对象和一次解析的 Region，不再通过一次规范化 serde 构造；没有宣称所有内存对象已零复制，也没有改造所有模块或共享可变DuckDB树。编译校验证据交接到首次快照，验收记录仍拥有独立定义/展开记录以支持内容比较和跨修订隔离；后续若统一这些表示，应沿不可变所有者设计，不能换成悬空借用或取消证明。

本地匹配范围：`20261103T093637Z-7d0476da` 中master_control、module_boundaries、native_physical_contract、native_physical_pipeline、stage_statistics、task_protocol、typed_execution通过，query_trace 9项、documentation 6项通过。plan_service首次失败定位到既有诊断归档夹具未显式开启默认关闭的统一trace；将其启用并定向私有目录、保留原断言后，`20261103T093843Z-17811387` 的plan_service通过。预检还修复了join_choice_audit旧提交接口，使用master返回的查询ID；该夹具已编译，因其含预热及重复性能采样，本次未运行其审计场景，不声称其性能验收通过。普通提交ID及服务生命周期由plan_service实际覆盖。

新增断言包括：四个分区只构造一次相同Region；同计算不同Task共享基座但绑定互不修改；调用方可变对象不影响快照；只变输入复用计算，变计算后旧在途基座保持原值；只读描述文本一致；外来查询身份派发前拒绝；共享快照读执行和表输出均实际完成。原有不同variant、完整输入域、非法Region、失败/取消、物化失效和AQE检查随匹配入口运行。

远端`20261103T093935Z-771b8c66`：独立2CPU/8GiB实例，固定SF10数据、两个Worker、每条Q40/Q15/Q67仅一次，无预热、EXPLAIN或重复。结果各100行并匹配既有固定数据oracle；trace complete、无findings，进程和容器停止，无OOM。对比同一ee7a7bce基线加观测点，master准备总量（规划+初始化+快照+描述+Coordinator setup）本轮分别约262→212ms、208→152ms、1986→1071ms；已计入新plan_snapshot，未把验收挪动位置视作收益。Q67描述约570→34ms，新Region构造次数Q40/Q15/Q67为4/5/12。原始证据及精确聚合在本任务`runs/tpcds-object-sharing-ee7a7bce-20261103/`。单轮且Q67前端与建库阶段有明显机器波动，不能据此宣称稳定加速比、CPU降幅或整条SQL同比收益。

状态：本批实现及上述范围验证完成，阶段性收口；未运行全99或上游测试。

Q66 框架开销修正：后续多输出校验在逐 Task 路径重新解码 Region，绕过基底和 Region 缓存。现将已解析 Region 归不可变计算基底持有，逐 Task 复用；Stage lowering 的完整证明交给首次快照，保持内容比较及 AQE 依赖失效。再次阅读 Spark v4.0.1 `DAGScheduler.submitMissingTasks` 的 Stage 公共 taskBinary 与分区 Task 分离、序列化失败拒绝派发，以及 `DAGSchedulerSuite` 的 unserializable task、trivial job cancellation 场景；保留本项目的原生片段、Worker 接收校验和独立 DuckDB 可变树，不迁移 JVM 广播依赖。DuckDB v2.0.0 `LogicalOperator::Copy` 仍使用其原生 BinarySerializer/Deserializer，未修改内核复制机制。

共享路径补全：受检对象由原生片段编译交接到 Region/多输出构造、Stage、内部校验展开和 AQE；变体等价直接比较完整片段，不生成用于比较的文本。结构化构造与外部解码统一使用图约束，非法边、Schema、共享和输出规则不分叉；公开原始值入口仍检查。Shuffle 分析使用已有 Region，描述读取快照内的已验证分析；EXPLAIN 也接纳编译证据。重新阅读固定 Spark v4.0.1 `QueryStageExec.newReuseInstance` 的底层计划/结果/错误引用，以及此前的 `DAGScheduler.submitMissingTasks` 和 `DAGSchedulerSuite` 中序列化失败、取消场景；本次只共享本项目不可变计算证据，不迁移广播、结果选择或恢复状态。DuckDB v2.0.0 `LogicalOperator::Copy` 的原生序列化复制保留，未改内核执行树或运行上游测试。
