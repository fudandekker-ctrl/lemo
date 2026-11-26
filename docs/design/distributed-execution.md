# 分布式执行与跨角色交接

本文维护规划产物进入运行后的跨角色交接和可选执行准备。调度、Attempt 选择和恢复归[Master](master.md)，本地 Task、产物及资源退出归[Worker](worker.md)，中间数据机制归[Shuffle 专题](execution/shuffle.md)。规划模型与展开归[规划总览](planning.md)和[编译合同](planning/compilation.md)，不在本页维护第二套规划或运行状态。

<a id="阅读导航"></a>
## 端到端执行交接

| 交接 | 所有者与完成条件 | 详细合同 |
|---|---|---|
| 计划进入执行 | 规划交付固定任务和读取/输出要求；运行层不重新选择业务计算 | [编译与展开](planning/compilation.md) |
| Stage 就绪与 Attempt 派发 | DAG 判断依赖，调度选择 Worker，Registry 裁决共享预留 | [Master 状态归属](master.md#master-内部状态归属) |
| 接收与局部计算 | Worker 去重、准入并驱动固定输入和 DuckDB；通信回复不替代执行退出 | [Worker 执行合同](worker.md#task-execution-contract) |
| 候选成为有效输出 | 必需端口完整发布并验收后，由调度选择完整 Attempt | [输出交接](#输出与执行管理的界限) |
| 中间结果消费 | Shuffle 消费已选位置与摘要，持有读者并报告原输入失败 | [Shuffle 合同](execution/shuffle.md#shuffle-functional-contract) |
| 失败、取消与释放 | 各所有者分别确认计算、后台使用、产物和租约退出；不以某层结束代替全部退出 | [Master 生命周期](master.md#生命周期与不变量)、[Worker 退出](worker.md#资源退出与活性边界) |

运行日志和诊断字段归[观测参考](../reference/runtime-observability.md)，RPC deadline、取消与关闭归[transport](../reference/protocols/transport.md)。观测与传输均不成为执行、输出选择或恢复权威。

## 可选扫描准备与 Runtime Filter

本节维护可选执行准备的跨角色交接、期限和物化视图合同；具体选择、来源裁剪、开关及成本归[优化器参考](../reference/optimizer-framework.md#runtime-filter-的选择与扫描辅助)。

### 基础设施职责

选择规则、来源裁剪范围及成本见[Runtime Filter 参考](../reference/optimizer-framework.md#runtime-filter-的选择与扫描辅助)。

- `ExecutionPreparationFactory` 是查询编译附件，不进入固定执行图或持久恢复状态。每次执行创建独立实例，缺省无扩展。`ExecutionPreparation` 只接收有界的已选完整域视图，返回可选准备期限和扫描辅助输入；没有派发 Task、选择 Attempt 或修改输出的接口。
- DAG 的 `OptionalPreparation` 只管理就绪 Stage 的可选提交延迟。首个期限一旦确定不得延长，底层上限为 1000ms；到期执行原路径。没有回调时不改变原提交顺序。等待不持有 Worker 槽位、下载许可或输入内存；沿现有查询事件驱动与取消检查推进，不新增线程、调度器或业务 Stage。
- 完整域视图仅从当前计划和 OutputTracker 已选完整物化派生。辅助引用不进入普通 Task 数据依赖、不另选生产者、不成为 FetchFailed 恢复权威。视图最多 64 个块、1MiB 存储字节；缺失、失效或超预算均不给优化使用。空域必须由选中空块明确证明，不能以未就绪代替空集合。
- Worker 复用现有 BroadcastInputCache、ShuffleReadBudget 和 ShuffleInputStore 的准入、摘要核验及租约，不通过 master 中转数据，不新增下载/存储账本。网络准备或缓存准入不可用时省略该可选约束；取消继续传播。协议或 Schema 损坏必须拒绝。

<a id="9-公共模块与核心抽象"></a>
<a id="公共模块与核心抽象"></a>
## 共享模型与实现入口

数据身份和执行实体由[数据模型](data-description.md#执行与基础契约)维护；Dependency、Exchange、Stage 及计划下发由[编译合同](planning/compilation.md#dependencyexchange-与-stage采用-spark-机制)维护。固定来源和范围归[扫描规划](../reference/scan-planning.md#表与存储访问)。

## 输出与执行管理的界限

输入/输出数量、端口 Schema、输出分布、消费关系及是否形成任务边界，由执行计划决定。调度器只执行这些工作定义，不能重新解释 SQL 操作或自行发明多输出策略。

每个 Shuffle 输出 sink 必须应用其绑定后的输出表达式，不能把优化器裁剪、合并或重排后的子节点批次直接当作端口 Schema。字段重复或重排由 DuckDB 原生 `PhysicalProjection` 产生；只有表达式逐列引用整个输入且顺序一致时才省略投影。各端口独立保留该映射，随后沿既有原生批次和输出验收路径写出，不新增 Stage、行编码或数据中转。实现依据为固定 DuckDB 2.0.0 的 `modules/query/execution/src/physical_plan/plan_projection.cpp`，采用同样的恒等投影判定；本地管线测试覆盖两种字段顺序、重复列及共享生产者的两个不同输出端口，上游测试未运行。

每次物理执行以明确端口报告候选输出。计划指定的必需输出完整发布和验收后，master 才能选用该 Attempt；不得把同一 Task 不同 Attempt 的输出混在一起。表发布由相应适配承接，内部表以自有事务回执为准、外部事务表以原生提交结果为准，不把 Task 成功等同于表写入成功。分布式状态及资源占用不进入 Worker 本地算子定义。

中间交换、查询结果和表输出是计算输出的不同用途。中间数据由 Exchange 与读取依赖声明，查询结果由指定 Stage/端口声明，表输出另有目标字段和写出验收契约；不以专用计算算子枚举替代输出用途。纯字段映射可以在末端分区片段内完成，不能仅因写文件额外产生 Gather 或 Stage；需要重分布时仍由显式依赖表达。计算推导的可空性与目标列非空约束分开，目标约束在候选写出时验收，不向优化器提供未经证明的非空事实。

任务候选输出、作业有效输出交接和表事务提交是不同完成边界。表写任务完成后，master 验收并交接选中 Attempt 的文件；表适配获得提交确认后，查询服务才报告写入成功。输出发布后的核对与读取不得重新授权计算。此分工参考 Spark v4.0.1 的 [ResultTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala)、[FileFormatWriter.writeAndCommit](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala) 与 [FileCommitProtocol](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/internal/io/FileCommitProtocol.scala)；lemo 的表事务仍由现有来源适配负责，不将 Spark 文件提交等同于通用数据库事务。

<a id="full-outer-broadcast-proposal"></a>
## FullOuter 广播 Join 接入方案（待确认，未实现）

本节提出把 Spark FullOuter BNLJ 接到真实 SparkPlan→RDD→EP 主链的最小范围，不表示已经开放准入。两种 build side 一起设计，PG 和 DuckDB 内核不变；FullOuter BHJ 不在范围内。当前 BNLJ 限定资格见[算子参考](../reference/spark-plan.md#broadcast-nested-loop)。

### 已有机制与实际缺口

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [BroadcastNestedLoopJoinExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) `defaultJoin`（279–328）把匹配/未匹配 stream 输出与未匹配 broadcast 输出 Union；后者从每分区匹配位集经 repartition(1)/OR 合并产生。匹配身份是广播数组位置，完整 ON 为 TRUE 才标记；重复值不能因此合并成一条 build 行。`getMatchedBroadcastRowsBitSetRDD`（341–360）与[OuterJoinSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/OuterJoinSuite.scala) 的 FullOuter/重复/残余 ON/空输入是后续实现依据，上游 suite 未运行。

仓库已经有等价的原生关系分解：[physical_session_rewrite.cpp](../../modules/query/native_planning/src/query/physical_session_rewrite.cpp) 的 `partitioned_full_join/full_join_predicate_can_partition` 为右 build 生成 `row_number() OVER ()`，复用同一编号生产者，分别构造业务 LEFT Join 与只投影 build 身份的匹配支路，再 DISTINCT、ANTI Join 和 UNION ALL。入口在 `NativePlanningSession::Impl` 的原生物理构造路径；[现有结构与行袋断言](../../modules/query/native_planning/tests/pipeline_joins_scenarios.hpp) 核单一 GlobalRank build、两个嵌套循环节点和身份支路，[绑定重映射断言](../../modules/query/native_planning/tests/full_join_binding_contracts.hpp) 覆盖重叠、交换和链式命名空间。此处只实读断言，未重跑，不把另一规划路径的能力等同于 Spark RDD 接入完成。

恢复也已有基础：[DAGScheduler::output_lost](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 对多消费者生产者撤销受影响下游轮次及选中结果，`OutputTracker` 保持唯一选中输出；[control_test](../../modules/query/runtime/master/tests/control_test.cpp) 有已完成共享消费者失效后的重算断言。当前 `NativeBroadcastJoinRDD` 仅暴露 stream 分片、单 OneToOne 依赖及独立 build 声明；它没有编号、全局匹配或未匹配 build 的真实相位视图。缺口主要是提取复用现有构造器、推广左右侧绑定，以及建立真实 RDD/EP 相位与编译证明，而非再造 Master 匹配账本。

### 拟采用的完整行为边界

令 S 为 stream、B 为 build：

1. **共享编号生产者 N**：复用现有原生 GlobalRank/ROW_NUMBER 构造，为 B 的每条行袋记录生成非空身份；整个查询的两条支路必须引用同一个已选物化输出。身份只在该选中生产者代次内有效，不要求重试后行号重现；禁止各 consumer 自行编号或按业务值去重。编号和业务值的关系必须在同一产物内保持，不改用文件读取顺序的临时推断。
2. **业务支路 R**：S 与 N 按完整 ON 做保留 S 的原生外连接，输出全部匹配对及每条未匹配 S 的一次 NULL 扩展；只投影业务列。BuildLeft 时须按原逻辑 left++right 恢复字段顺序、身份、类型及两侧 nullable，不靠交换业务 Schema 猜测绑定。
3. **匹配支路 M**：复用相同 S、N 和同一已绑定 ON，沿现有 LEFT Join→仅身份投影→IS NOT NULL→DISTINCT 构造；只运输身份列，不运输完整业务 Join 行袋。此方案与现有实现及 Spark 两支路一致，可能重复扫描 S/计算 ON；不在本批另引入 DuckDB join-state 导出或多输出共享 Join 优化。
4. **未匹配支路 U 与收尾**：N 对 M 做原生等值 ANTI Join，保留所有没有匹配身份的 build 记录，补 stream 侧 typed NULL；以现有 Union 合并 R 与 U。U 等待完整 M，包括所有 stream 分片的选中空输出；未就绪不能当空集合。取消或失败不能发布半个 FullOuter 结果。

复用现有原生 Predicate 安全门禁：仅确定性、无副作用、无子查询且已证明不抛错的 ON 进入双支路；不通过吞异常、提前求值或关闭 barrier 放宽。空 build、空 stream、双空、ON 无条件、NULL/UNKNOWN 和重复匹配分别定义独立行袋期望。输出不宣称继承任何一侧 Hash/排序；分片数和相位依赖必须来自实际 RDD/EP，不使用固定数量的假元数据。

### 涉及模块、协议与恢复边界

- `native_planning`：沿原模块归属提取现有 Full Join 相位构造服务，保留原物理入口调用同一实现；增加实际 build side 和一次性绑定重映射，避免复制一套分解器。接收已绑定 Join 与固定父输出，不重新规划整条 SQL 或重建 source。
- `execution/spark_task`：为编号、业务、匹配、收尾建立真实相位/依赖交接；扩展前不放开 FullOuter BNLJ execute。现有简单广播 Join 保持原 OneToOne 模型，不把额外阶段藏在普通 Join 标签里。
- `cli/plan`：由已有 EP 构造、阶段展开和原生区域编译所有者消费这些相位，保证同一编号 `OutputRef` 的共享身份与完整输入域。使用现有 GlobalRank、PartitionedNestedLoopJoin、Distinct、等值 Anti、Union 能力；现有代码证明这些节点/codec 已存在，目前没有依据要求新增公共 wire 字段或第二个当前 Task 版本。
- `master/worker`：继续由 DAG/TaskScheduler/OutputTracker 决定轮次、Attempt 和选中输出，DuckDB/Shuffle 计算及运输身份。编号产物失效时，业务、匹配、未匹配输出及其后代必须沿已有共享生产者失效路径撤销；新轮次只能消费完整一致的编号代次。不能增加 Master 行级匹配集合或独立 ready/commit 状态。取消与清理由原 Task、读租约和输出所有者执行。

本方案确实会在 Spark RDD 主链增加相位组合和实际执行阶段，因此仍需按约定单独确认后实施。旧 codec 的存在不证明新 RDD→EP 交接已合法；若实现中发现新片段证明或封套能力无法用现有协议表达，应报告确切缺口及最小扩展，再确认，不预占版本号。具体 Stage 数由复用构造器和既有 selector 决定，本方案不凭示意流程承诺固定 Stage 总数或性能收益。

### 实施与验证选择（仅计划）

确认后成批完成构造器提取及左右绑定、真实相位 RDD/QE/backend/EP、完整拒绝边界、测试源码与静态独立审查；不改 PG/DuckDB 内核，不编译、不执行测试或 runner。保留原生物理路径既有测试，并增加 Spark RDD 到 EP、两侧 build、输出元数据和独立 FULL JOIN 双向 EXCEPT ALL 断言。关键反例包括一个 build 行仅在某一个 stream 分片匹配、相同业务值的多个 build 记录、全 ON 失败/UNKNOWN、空 S/B、非空输入的 NULL 扩展、P/F/重排，以及编号输出失效后禁止混用旧业务/匹配支路。新增恢复和取消断言应放在既有 owner 夹具，不在 planner 增加故障开关。

仍需实现期核验：真实相位依赖能否保持同一编号生产者不被复制或融合掉；左右 namespace 重映射的原生绑定证明；既有 GlobalRank/Distinct/Union codec 与新 RDD 相位的组合资格；共享生产者恢复对全部相位后代的覆盖。当前只有源码依据和拟实施方案，没有本次编译、运行、网络、取消/恢复或性能证据。
