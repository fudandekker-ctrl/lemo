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

每个 Shuffle 输出 sink 必须应用其绑定后的输出表达式，不能把优化器裁剪、合并或重排后的子节点批次直接当作端口 Schema。字段重复或重排由 DuckDB 原生 `PhysicalProjection` 产生；只有表达式逐列引用整个输入且顺序一致时才省略投影。各端口独立保留该映射，随后沿既有原生批次和输出验收路径写出，不新增 Stage、行编码或数据中转。实现依据为固定 DuckDB 2.0.0 的 `src/execution/physical_plan/plan_projection.cpp`，采用同样的恒等投影判定；本地管线测试覆盖两种字段顺序、重复列及共享生产者的两个不同输出端口，上游测试未运行。

每次物理执行以明确端口报告候选输出。计划指定的必需输出完整发布和验收后，master 才能选用该 Attempt；不得把同一 Task 不同 Attempt 的输出混在一起。表发布由相应适配承接，内部表以自有事务回执为准、外部事务表以原生提交结果为准，不把 Task 成功等同于表写入成功。分布式状态及资源占用不进入 Worker 本地算子定义。

中间交换、查询结果和表输出是计算输出的不同用途。中间数据由 Exchange 与读取依赖声明，查询结果由指定 Stage/端口声明，表输出另有目标字段和写出验收契约；不以专用计算算子枚举替代输出用途。纯字段映射可以在末端分区片段内完成，不能仅因写文件额外产生 Gather 或 Stage；需要重分布时仍由显式依赖表达。计算推导的可空性与目标列非空约束分开，目标约束在候选写出时验收，不向优化器提供未经证明的非空事实。

任务候选输出、作业有效输出交接和表事务提交是不同完成边界。表写任务完成后，master 验收并交接选中 Attempt 的文件；表适配获得提交确认后，查询服务才报告写入成功。输出发布后的核对与读取不得重新授权计算。此分工参考 Spark v4.0.1 的 [ResultTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala)、[FileFormatWriter.writeAndCommit](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala) 与 [FileCommitProtocol](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/internal/io/FileCommitProtocol.scala)；lemo 的表事务仍由现有来源适配负责，不将 Spark 文件提交等同于通用数据库事务。
