# 执行定义的只读共享与修改边界

本文记录对象共享改动的证据与实现边界。现行执行图及校验由[执行计划协议](../reference/protocols/execution-plan.md)维护。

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

固定 DuckDB v2.0.0 归档 SHA256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`。实际读取 `physical_plan/plan_get.cpp::PhysicalPlanGenerator::CreatePlan`、`operator/set/physical_cte.cpp` 的 consumer 身份/独立读取与注销，以及 `projection_pullup_projection_map.test`、`annotated_and_auto_materialized.test` 的绑定、重复槽及 CTE 场景。节点内原生计算、CTE 状态、列绑定与可变树复制隔离保留；lemo 只选择跨 Task 的计算边界和分区绑定，不复制 DuckDB pipeline、共享交换或 spill 算法。另核对同一归档 `bound_window_expression.cpp::PartitionsAreEquivalent/GetSharedOrders` 及 `materialized_cte_sibling_column_pruning.test`；共享读取与窗口候选的提取保留原生键比较、词法绑定与 occurrence 规则。未执行上游测试。内部结构和接口的唯一合同见[物理计划设计](../design/planning/compilation.md#执行编译的内部边界)。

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

## 最终区域封套的延迟生成

本节核查基线为 `6bc5ab9a`，实现基线同步至 `7a9d5304`。范围仅为 master 私有区域编译表示；当前关系与执行边界以 [PhysicalPlan 合同](../design/physical-plan.md)为准。本批实现、独立审查和范围验证完成，保留已有恢复入口失败；不宣称全仓通过。

### 核查基线的产物与必要性

| 产物/操作 | 生产者与消费者 | 判断 |
|---|---|---|
| 分组、分区映射与求值域证明 | `physical_regions.cpp::plan_execution_regions` → 区域构造 | 必要：保留 Exchange、Task owner、分区覆盖、共享求值和环检查 |
| 叶计算的 `NativeTaskFragment` | `compile_fragment` → `encode_native_region` → `TaskComputationBase` → 最终区域节点 | 当前协议需要：这些载荷保留到 Worker，不能称为“融合后丢弃的编码” |
| 窄依赖组的区域封套 | `compile_execution_regions` → `make_native_region_base` → `assemble_multi_output_regions` | 部分是临时产物：随后被多输出合并的封套会被展开和替换；未被替换的本身就是最终封套 |
| 最终区域封套与子计算证据 | `make_native_region_base` → Stage/variant → Task → Worker | 必要：携带拓扑、内部/外部端口、read-group、共享节点、多输出和子节点合同 |
| Worker 的区域恢复与本地准备 | `task.cpp::restore_execution_region` → `restore_task_node` → DuckDB | 当前协议要求：逐节点独立连接恢复、来源传递、共享 CTE 和输出 sink 组装；本批不删除或复用这些可变状态 |

`NativeExecutionRegionNode` 内嵌完整叶片段。`modules/cluster/protocol/src/task.cpp::make_native_region_base` 把已有子计算的 `encoded_fragment()` 写入区域 payload，同时复用 children 校验证据；这不是再次调用 DuckDB 编译器。`modules/query/native_fragment/src/task.cpp::restore_execution_region` 才在 Worker 逐节点恢复并组合 DuckDB 树。因此，“直接编译最终区域”若仅改变调用顺序，并不会自动省掉现有全部叶编码；若要把整棵树预先合成一个 payload，还须承接各节点的聚合状态、Rank/Offset/Range、共享、多输出与运行时绑定合同，属于后续单独设计，不能作为本批默认动作。

### 本批实现边界

原链路是“叶编码 → 窄依赖区域封套 → 多输出阶段展开/组合并生成新封套 → Task 展开”。本批调整为“叶编码及证据 → 只读区域构造描述 → 窄依赖与多输出组装完成 → 最终封套生成 → Task 展开”。

- 只调整 master 私有编译表示：区域描述引用不可变 `TaskComputationBase`，保存节点身份、输入边、read-group、shared、多输出及外部来源；不提前复制整个 `NativeTaskFragment` 或构造中间 wire payload。
- 原有窄依赖归组和多输出选择规则保持，包括原 owner/Task/分区对应关系、Exchange/结果/表写入/Rank/Offset/Range 边界和 acyclic 检查。供选择使用的摘要必须等价于当前封套所暴露的合同，不能借此扩大或收紧融合准入。
- 变体等价按完整计算内容和规范化图、端口及来源合同判断，不只比较指针或 Stage ID。保留当前内容等价去重、变体编号及逐 Task 输入输出绑定；先选不可变变体，再处理分区实例。
- 最终构造一次 `NativeTaskRegion` 并调用原 `make_native_region_base`，保留子计算证据核对、完整区域图验证、大小/协议能力限制和外部接收校验。单节点区域继续沿原叶片段路径。
- 不改变 `NativeFragmentFactory`/`FragmentRequest`、原生编码入口、Worker、wire 版本、Stage/Task 数或调度/恢复权威。跨模块新增接口、最终载荷格式或本地计划预组装均不纳入首批。
- 构造失败仍在编译阶段拒绝，不发布部分执行计划，不把合同损坏降级成优化不适用。所有引用只在原查询/编译所有者内保活，不引入跨查询缓存。

预期消除的是被后续合并替代的区域封套生成、相关临时 payload 复制和对这些临时封套的验证；叶计算编码与最终验收仍然存在。没有单独测得这部分成本，不能把整个 `stages.region_compile` 耗时当作收益预算。

### 固定上游依据及保留差异

已读 Doris `3.0.8-rc01` / commit `09b0cc49a60ffdd444df3e40e5f3dc180299b561` 的 `PhysicalPlanTranslator.translatePlan`、`Coordinator.FragmentExecParams.toThrift` 和 BE `PipelineFragmentContext.prepare`：形成 Fragment 后序列化公共定义，公共 Pipeline 与实例状态分开；对应 translator 测试的物理输出/Slot 映射此前已核查。采用“构造决策与传输产物分开”的分层，不照搬 Doris 算子或进程布局。Doris 的物理节点协议不能直接代替本项目嵌入 DuckDB 逻辑片段的合同。

本项目保留固定 DuckDB `v2.0.0` 的原生序列化和可变树隔离；已查 `LogicalOperator::Copy`、生成的 children 序列化/反序列化及现有计划序列化测试。此方案只延迟 master 区域封套生成，不迁移上游运行机制，也未执行上游测试。

### 验收边界

1. 同一受检叶计算输入、相同 native factory 下，新旧最终片段、来源映射、输出、variant 与完整执行计划等价；叶 factory 调用数不增加，被多输出组装替代的中间封套不再生成。工厂调用数只是工作量证明，不代表速度收益。
2. 覆盖单节点、普通窄链、多输出共享 stem、重复读者、同分区与跨 Task fanout、相同内容不同所有者、不同 variant、禁止跨 Exchange/求值域/Rank/Offset/Range 的反例；共享计算不能被复制求值，未需求错误和 NULL/空输入语义保持。
3. 非法端口、read-group、来源 Schema、共享引用、循环及大小超限仍在编译或原外部接收边界拒绝；不得删减最终验证或放宽既有断言。
4. 先经 runner `--list` 选择直接相关合同与执行场景；现有 `native_physical_boundaries` 的已知 ordinality 失败沿 [验证基线](../testing/README.md#当前回归证据与待恢复入口) 单列，不冒充通过或以跳过代替覆盖。代码及文档就绪后独立 review、一次范围匹配回归；性能对照另按明确授权开展。

`physical_compilation.hpp` 的私有 `RegionDefinition` 保存受检叶引用和图；`physical_regions.cpp` 在多输出组装完成后统一调用原 `make_native_region_base`。融合仅使用原封套暴露的合同摘要；变体内容等价仍比较来源、Schema、全部叶片段和图。已有区域工厂产物保留其节点和子计算证据。`region_compile_audit` 核对最终节点仍引用工厂证据、片段完整等价及最终计划指纹。

本批只消除中间区域封套；前端类型描述、关系分析、叶编码、Worker 恢复和调度成本仍是父问题剩余范围。未开展独占性能测试，不承诺通用或稳定的整体耗时收益。


### 本批验证结果

本批仅收口中间区域封套生成，未关闭整个 SQL 固定开销问题。独立 agent 在完整源码副本与独立上下文审查；最终生产/测试内容与受审 SHA 一致，未发现可操作问题，不等于整仓正确。

- `runs/test-runner/20261109T100243Z-03fc4b36/report.json` 的 12 项所选检查中 11 项通过。`native_physical_reuse` 在恢复夹具的 200 次推进上限失败，原始主线区域编译三文件对照 `20261109T100409Z-20042e8e` 和候选复验 `20261109T100452Z-1da20101` 同处失败；未改夹具或生产恢复机制。该缺口及原 ordinality 限制沿[回归基线](../testing/README.md#当前回归证据与待恢复入口)保留，不记通过。
- 工厂证据引用、完整片段与最终变体核对、已有 Region 非规范空白封套原值保留通过；单例工厂只调用一次。扫描、宽投影、Join、共享菱形四种场景新旧完整编码计划指纹一致，记录在 `runs/q4-envelope-comparison/local-plan-equivalence.json`。这些静态来源场景不执行数据文件，实际运行另由下项覆盖。
- 远端 SF10 本地磁盘 Q4：前后各一次预热、各五次正式轮，交替顺序；12 次执行、同文件 DuckDB oracle、实际完整结果、公开描述、EXPLAIN 均一致，均为 17 Stage / 155 Attempt，trace 完整且本轮服务清理成功。运行制品仅 `bin/lemo` 不同；实际 CPU、内存、端口及数据合同相同。目录 `runs/q4-envelope-comparison` 保存原始报告入口、制品清单、逐轮指标和汇总。EXPLAIN 不是 AQE 最终 wire 逐字节证明，未将其扩为全99验收或归档 nightly。
- 正式轮中位数：区域编译 **145.99 → 134.41 ms**（下降 11.58 ms / 7.93%）；查询编译 **305.88 → 295.89 ms**；客户端到首次派发 **466.46 → 457.18 ms**。区域阶段的下降在各正式轮重复观察到。SQL 总耗时 **4.147 → 4.186 s**，未观察到整体收益；共享环境不支持据此断言稳定收益或退化。阶段嵌套不相加，剩余叶编码、前端类型描述、校验和 Worker 准备仍需分别取证。


## 校验展开产物的单次构造与移交

本批范围仅为 `typed_execution.cpp` 的私有校验表示：原路径将展开图复制到持久证据，再对两份图分别重绑输出引用；现改为临时展开图保存 Stage 范围，输出引用只重绑一次，完整校验成功后将新产物移入持久证据。原计划快照、逐 Task 合同、完整域检查、Shuffle 声明校验、上游修订失效、共享旧证据与外部原始值入口均保留。类型语义迁移及区域叶编译不属于本批，父问题仍有剩余范围。

采用固定 DuckDB v2.0.0 `ClientContext::CreatePreparedStatementInternal` 的拥有者移交方式（规划完成后 move 逻辑树），以及 `LogicalOperator::Copy` 与 `test_plan_serialization.cpp` 所体现的独立可变树约束；不改变 DuckDB 内核复制、绑定或执行机制，未运行上游测试。此前完整区域校验规则仍由 [PhysicalPlan 合同](../design/planning/compilation.md#窄依赖与-mapreduce-执行区域)维护。

新增检查沿真实多输出区域与快照入口，核对未改变生产者复用、非零输出端口、公共展开不修改调用者、非法端口拒绝、失败不发布部分证据及旧证据继续有效。独立 agent 在固定完整源码快照和独立上下文审查，未发现可操作问题；不等于全仓正确。

- `runs/test-runner/20261109T123113Z-cd5e7c8b/report.json` 的 8 项范围检查全部通过：typed_execution、native_physical_pipeline、native_physical_contract、native_physical_adaptive、native_shared_runtime、task_protocol、module_boundaries、documentation。
- `runs/q4-validation-comparison/summary.html` 及其 JSON 保存同一 `56f22211` 主线下的单变量远端对照。运行制品仅 `bin/lemo` 不同；同一 SF10 本地磁盘数据、实际 CPU/内存/端口配置，前后各一次预热、各五次正式轮，交错执行。12 次实际完整结果、公开描述和 EXPLAIN 一致，均为 17 Stage / 155 Attempt、oracle 一致、trace 完整、本轮服务清理成功。EXPLAIN 相同不等于 AQE 最终 wire 逐字节相同，未扩为完整 99 SQL 验收。
- 正式轮计划校验中位数 **42.25 → 37.52 ms**，减少 **4.73 ms / 11.19%**；优化前范围 39.91–70.53 ms，优化后 37.07–38.65 ms。保留并计入优化前校验与区域编译同时升高的样本，不筛除异常。查询编译 **303.25 → 304.35 ms**，客户端到首次派发 **476.61 → 485.61 ms**，SQL 总耗时 **4.690 → 4.627 s**；只能确认本轮校验阶段下降，尚未观察到整体框架或 SQL 的稳定收益。共享环境观测不能外推独占或通用负载。
- 第 7 号样本 SQL、oracle、计划、Master 阶段计时及清理完整，但缺少可选 `frontend-startup.json`；保留该轮，将前端细分记为不可用，不填零。汇总采集恢复记录在 `runs/q4-validation-comparison/collection-recovery.json`。现有 `Stage::original` 快照及复用旧证据的临时图复制仍有必要，未声称完全无复制。

最新 main `9e462d9d` 的调度兼容路径清理已整合，独立交互审查未发现新问题。整合补测 `runs/test-runner/20261109T125132Z-870e3a60/report.json` 为 6 过、1 失败：typed_execution、native_physical_pipeline、scheduler_offers、scheduler_retry、module_boundaries、documentation 通过；master_control 的 1024 Task / 256 Worker 合成调度循环超过三秒夹具期限，截止时 admitted=856、selected=600、reservations=256。未改源码或期限，单独 jobs=1 复验 `runs/test-runner/20261109T125501Z-23e1ca55/report.json` 通过，循环约 1.169 秒。该循环直接提交合成 RemoteTask，不进入本次计划校验路径；未发现本次变更关联，但并行负载下的计时敏感性根因未确定，不记为首次全绿或已证明环境故障。

整合制品的远端 Q4 补验完成：一次预热、三次正式轮，完整结果、公开描述、EXPLAIN、17 Stage / 155 Attempt 与前述参考一致，oracle、trace 及服务清理均通过；正式轮校验 36.70–37.04 ms，SQL 4.501–4.632 s。原始报告与汇总在 `runs/q4-validation-integration`；它不参与前述单变量性能汇总。


## 编译期代理查询只绑定一次

本批只处理输入端口本地化中的重复预绑定。`physical.cpp` 只消费替换 Relation 的 QueryNode，不消费其 Columns；使用固定 DuckDB v2.0.0 `TableFunctionRelation(..., auto_init=false)` 省去 `InitializeColumns → TryBindRelation` 的列描述预绑定，后续 `rebind_native_fragment_inputs` 及 `replace_sources` 的正式绑定、Projection、列引用重写、来源注册和完整校验保持。Session 模板、Worker 恢复、协议、类型语义及调度不变。

已读取固定 DuckDB v2.0.0 `connection.cpp::TableFunction`、`table_function_relation.cpp` 的构造/InitializeColumns/GetQueryNode/GetTableRef、`relation.cpp::TryBindRelation`、`client_context.cpp::InternalTryBindRelation` 及公开构造参数；采用上游已有关闭自动列初始化的入口。实际检查上游 `test/api/test_plan_serialization.cpp` 的原生计划复制/序列化往返断言；本项目在原端口合同测试中对比 eager/lazy 完整序列化计划，并保留 BIGINT/VARCHAR、独立连接同端口复用、缺失/多余/重复输入及伪造身份/Schema 拒绝。未运行上游测试。

独立 agent 在固定完整源码快照和独立上下文审查，未发现可操作问题；未由 reviewer 独立运行测试。`runs/test-runner/20261110T030637Z-a4dca31e/report.json` 的 8 项范围检查通过：native_fragment_codec、native_physical_pipeline、native_physical_mapping、native_physical_errors、native_physical_contract、native_physical_adaptive、module_boundaries、documentation。

`runs/q4-prebind-comparison/summary.html` 及其 JSON 保存同一 main `25fed14a` 的单变量远端对照：生产构建输入仅 `physical.cpp` 不同，发布包仅 `bin/lemo` 不同；同一 SF10 本地磁盘数据、实际 CPU/内存/端口配置，前后各一次预热、各三次正式轮，交错执行。8 次完整结果、公开描述、EXPLAIN 一致，均为 17 Stage / 155 Attempt，oracle、trace 覆盖及服务清理通过。EXPLAIN 相同不是最终 wire 逐字节证明；本地 eager/lazy 完整片段编码等价检查提供独立合同补充，不扩为完整 99 SQL 或所有输入的证明。

正式轮中位数：区域编译 **135.47 → 121.84 ms**，减少 **13.63 ms / 10.06%**（前 134.94–136.53 ms，后 120.83–121.93 ms）；查询编译 **295.51 → 280.00 ms**；客户端到首次派发 **462.14 → 442.62 ms**。SQL 总耗时 **4.063 → 4.137 s**，未观察到整体收益；共享环境仅支持本场景阶段成本下降的重复观测，不外推稳定整体性能。此前诊断的 13.85 ms 包含 Relation 构造和隐式绑定，不能全额预报收益；本次不带该诊断补丁。纯代理 99/108 是更大直接换号方案的候选覆盖，本批不依赖该门槛。父问题的其他构造、编码和校验成本继续保留。

最新 main `eefb44d1` 的 Broadcast 元信息复用及 catalog 兼容合同增量已整合，独立交互审查未发现本次变更关联问题。`runs/test-runner/20261110T032123Z-337dd172/report.json` 的 task_definition、native_fragment_network、native_physical_pipeline 三项整合补测通过。整合版另跑一次远端 Q4，oracle、完整结果、公开描述、EXPLAIN、17 Stage / 155 Attempt、trace 及清理一致；共享分配的 Worker CPU 核号不同，核数、内存等预算相同，严格资源身份比较脚本停止。原始记录及差异核对保存在 `runs/q4-prebind-integration`；该轮仅作功能交接验证，排除出性能汇总，未将资源标记为完全一致。


## 最终 PP 输入直接绑定片段端口

本批把最终 PP 输入映射与片段端口本地化合并：冻结模板仍归 Session；在每次编译自有的编码连接中，以最终 1…N 端口登记带计算类型的输入，并沿原有 occurrence/ValueId/列裁剪、排序和公开结果映射完成一次正式绑定。删除临时 Session Stage 输入代理及随后仅为换号进行的通用重绑；Source 没有前一次 PP 输入绑定，保留其唯一一次来源绑定。叶片段编码、能力合同、现有协议、Worker 与调度边界不变。

末端改为 `validate_native_fragment_inputs` 检查已有树：保留结果签名、图能力、来源身份/字段/原生类型与连接注册合同、端口唯一性和完整覆盖、扫描投影类型、列索引/虚拟及嵌套列限制、ResolveOperatorTypes 与 VerifyPlan。它不构造替换查询或主动重写已经最终化的输入绑定，不是可跳过验收的标志；原 VerifyPlan 的显式调试序列化行为仍保留。测试沿既有端口合同覆盖有效输入不改编码及缺失、多余、重复、伪造身份/Schema/类型拒绝。冻结模板复制和最终 PP 原有映射断言保留；内部少掉恒等 Projection，因此不承诺片段字节保留旧形状。

固定 DuckDB v2.0.0 的 LogicalPlanStatement Binder 表索引初始化、LogicalOperator::Copy/LogicalOperatorDeepCopy 的独立树与索引替换，以及 TableFunctionRelation 的 AST 构造与正式 Bind 已核对；本项目只合并自身的代理适配阶段，不改上游绑定/复制机制。共享、NULL/错误/求值次数和多输出沿既有合同，不将少一层 Projection 当作等价证明；未运行上游测试。本批不改变完整图校验的展开表示，也不取消叶编码，父问题其余成本仍在。

独立 agent 在固定完整源码快照、独立上下文中完成初审及补充类型约束复审，未发现可操作问题；未由 reviewer 重跑测试。`runs/test-runner/20261110T034243Z-e759b4e9/report.json` 的 11 项最终范围检查全部通过：native_fragment_codec、native_physical_pipeline、native_physical_mapping、native_physical_errors、native_physical_contract、native_physical_adaptive、native_physical_aggregate_states、native_physical_ordering、native_shared_runtime、module_boundaries、documentation。先前四项聚焦验证另保留在 `20261110T034028Z-916761e0`。

`runs/q4-final-input-comparison/summary.html` 及其 JSON 保存同一 main `d76cb54d` 下的单变量远端对照：构建生产输入仅 physical.cpp、fragment.cpp 及其 fragment.hpp 不同，发布包仅 bin/lemo 不同；SF10 本地磁盘，前后各一次预热、各三次正式轮交错执行。8 次完整结果、公开描述和 EXPLAIN 一致，均为 17 Stage / 155 Attempt，oracle、trace 及服务清理通过。两次预热的 Worker 核号不同，采集器严格资源比较停止后保留原记录；预热按原计划排除出性能统计，六次正式轮以首个正式样本为基准，实际 CPU、内存及端口均相同。没有删除或重跑预热以筛选有利样本，恢复记录在 collection-recovery.json。EXPLAIN 不是最终 wire 的逐字节证明，内部少掉恒等 Projection 的事实未隐藏。

正式轮中位数：区域编译 **121.57 → 85.84 ms**，减少 **35.73 ms / 29.39%**（前 121.29–122.50 ms，后 85.78–86.34 ms）；查询编译 **279.30 → 242.63 ms**；客户端到首次派发 **440.16 → 399.85 ms**；SQL 总耗时 **4.087 → 3.763 s**，本轮下降 7.91%。优化前一轮 SQL 为 5.691 s，全部保留并计入汇总；共享环境不能据此声称通用或稳定的 SQL 整体收益。阶段嵌套不相加，父问题仍有剩余工作。

最新 main `ad56ef74` 的 HDFS 输出和 Task75 重放凭据增量已整合，独立交接核查未发现本次变更关联问题。`runs/test-runner/20261110T035959Z-817e285f/report.json` 的 task_protocol、task_definition、native_fragment_network、native_physical_pipeline 四项整合补测通过。另一次远端 Q4 与正式参考的全部结果、描述、EXPLAIN、17 Stage / 155 Attempt、oracle、trace、清理及实际资源一致，区域编译 85.94 ms；仅作功能交接，不纳入性能汇总。整合原始 same_as_reference=false 指向核号不同的首轮预热参考，原值保留；与正式参考的完整核对保存在 `runs/q4-final-input-integration/assessment.json`。


## Region 校验读取绑定视图

本批只更换校验的读取表示：普通节点与 Region 节点共享原规则，Region 输入/输出按外层 Task 绑定、内部边及输出别名提供只读视图；持久证据保留 owned 原 Stage、受检计算和节点/Task 位置索引，取消生产路径的展开 PlanStage/PlanTask 图。校验用合成 ID、跨 Task 叶变体映射、非零输出别名、分区身份和 read-group 规则保持。公共 `expand_native_execution_regions_for_validation` 保留独立 owning 展开供合同检查，不被生产验收调用。

Shuffle 分析抽为一份读取模板，普通计划与视图共用，避免对解析后生产者身份做近似替代。原完整规则保留，包括逻辑展开规模的容量计数、块覆盖与唯一归属、Hash lineage、PartitionPairs、TopN/Range/Offset/Rank、表输出、DAG/可达性和外层 Shuffle 声明对应。单次 TaskSpec 检查及集合/索引仍可分配临时值，不宣称零临时对象或消除全部校验开销。

AQE 保留 query/header 兼容、合成 ID 碰撞及上限的全量回退、完整节点值比较、未复用生产者到消费者的传递失效、外层 Shuffle 精确对应、即使复用也重查的全局身份/容量/依赖，以及成功后才发布不可变证据。旧、新视图各使用本版本的输出别名，不能因外层 Task 文本相同而复用已改变的生产者域。原计算基底可共享不等于域证明可复用，视图不持有调用者可变计划引用或旧版本引用链。

本项目的分布域规则仍归现有 PhysicalPlan 合同；本次采用只读访问层而非迁入新校验算法。固定 DuckDB v2.0.0 LogicalOperatorVisitor 的投影映射遍历与原生独立复制约束已核对，但不宣称上游有同构的本项目 Region 校验器，未运行上游测试。测试以既有域/身份/拒绝合同独立断言，并用独立展开入口作差分参照；与旧实现一致不单独证明正确性。实现已接入，父问题叶编码与前端语义仍在本批范围外。


本批在 main `db497d45` 的显式 V3 输出协议上整合；V1/V2、缺失显式输出等拒绝链保持。独立 agent 对固定基线叠加 10 文件 SHA256 清单的隔离源码快照完成审查，未发现可操作问题；reviewer 未重跑测试。`runs/test-runner/20261110T043445Z-60965cee/report.json` 的 14 项范围检查全部通过：typed_execution、native_physical_contract、native_physical_pipeline、native_physical_mapping、native_physical_errors、native_physical_adaptive、native_physical_optimizations、native_physical_ordering、native_shared_runtime、module_boundaries、documentation、task_protocol、task_definition、native_fragment_network。此前未整合版本的聚焦报告保留，不能替代本次结果。

`runs/q4-validation-view-comparison/summary.html` 保存同一 main 下的单变量远端 Q4 对照：生产构建差异仅 plan.cpp、typed_execution.cpp，新增私有头在双方源清单中保留，基线不引用；发布包仅 bin/lemo 不同。SF10 远端本地磁盘，不走 HDFS，不运行 Spark；前后各一次预热、各三次正式轮交错执行。8 次完整结果、公开描述和 EXPLAIN 一致，均为 17 Stage / 155 Attempt，同文件 DuckDB oracle、trace 覆盖及本轮服务清理全部通过；正式轮实际 CPU、内存及端口一致。EXPLAIN 不证明 AQE 最终 wire 逐字节一致；不是完整99 SQL或归档 nightly。

正式轮中位数：计划校验 **37.61 → 34.64 ms**，减少 **2.96 ms / 7.88%**（前 36.40–47.72 ms，后 34.59–34.99 ms）；查询编译 **243.38 → 240.36 ms**；客户端到首次派发 **400.71 → 396.91 ms**；区域编译 **85.58 → 85.65 ms**，未改善。SQL 总耗时 **4.566 → 4.316 s**，共享环境不能把该差异归因成稳定整体收益。全部样本保留，预热按预先计划排除，阶段嵌套不相加。此次消除临时展开图只带来局部成本下降，剩余约35 ms校验仍未解释，不能据此关闭框架开销父问题。


## 叶片段统一最终化

本批仅收敛内部叶片段的协议验收出口：能力标记（含 Hash/Cartesian PartitionPairs）先确定，再由 `finalize_native_task_fragment` 创建不可变 TaskComputationBase，交给普通 lowering、Region 组装和 AQE。私有组装函数不导出未验收值；公开 `native_task_fragment` 仍验收可变返回值，外部文本/Protobuf 解码及工厂返回值不匹配的重新验收保持。编译器不在返回包装层再次验收或修改片段。DuckDB 输入绑定、LogicalOperator 校验和叶编码不变，未纳入临时 TaskSpec 转换及剩余流程优化。

固定 DuckDB v2.0.0 的 Planner::VerifyPlan 和 test/extension/test_function_args_kwargs.test 中 debug_verify_serializer 的往返断言已核对：树绑定和显式调试序列化归上游，不作为本批删除对象；本批合并的是本项目协议层相同产物的验收，不迁入新算法，未运行上游测试。独立预期沿 Task 格式/引擎/输出签名与现有完整域、共享求值合同；新增断言核对最终化与既有可变入口的完整片段及规范编码一致，拒绝伪造引擎/结果签名及外部旧引擎载荷。本批实现与验证已完成，父问题尚未关闭。


独立 agent 在完整隔离源码快照中审查初编、Region、AQE、可变工厂和外部解码链。初版签名检查提前的次序回退已修正：两入口均先协议验收，再检查签名，异常不发布；新增非法 Route 空输出、单元素 types/names 的拒绝反例，补审无剩余 finding。`runs/test-runner/20261110T054124Z-eb61e896/report.json` 的 15 项范围检查全部通过：native_fragment_codec、native_physical_pipeline、native_physical_contract、native_physical_adaptive、native_physical_mapping、native_physical_errors、native_physical_ordering、native_physical_aggregate_states、native_physical_optimizations、native_shared_runtime、task_protocol、task_definition、native_fragment_network、module_boundaries、documentation。初版报告另保留，不能替代修正后制品。

主线 `4183f858` 的 HDFS 结果保留增量已无冲突整合；与本次文件无重叠，独立交互复审无新增问题，`runs/test-runner/20261110T054257Z-ad8b3ede/report.json` 的 native_fragment_network、task_protocol、task_definition 三项补测通过。远端整合制品 `runs/nightly/20261110t054307z-88d6dae3` 与已审九文件摘要一致；`runs/nightly/20261110t054808z-209fe68c/nightly.html` 的单轮 Q4 在 SF10 本地磁盘执行成功，完整结果、公开描述和 EXPLAIN 与上一版 `4155bc9d` 的已验候选一致，均为 17 Stage / 155 Attempt，oracle、trace 及本轮服务清理通过，完整核对保存在 `runs/leaf-finalization/assessment.json`。本轮不作性能结论，不等于完整99 SQL/nightly或AQE最终wire逐字节证明。


发布时 main 又推进到 `970a6cb7`，首次普通 push 因非快进被拒绝，未强推。该主线清理 Region 过渡构造和升级门禁；整合保留 checked-only AQE 接口及原始来源权威，并将替换子计算接回本批 `encoded.checked`，普通分支不重复创建基底。独立固定快照复审无剩余问题。最终整合制品的 `runs/test-runner/20261110T055117Z-69853d3b/report.json` 同一 15 项范围回归全部通过。

最终远端 Q4 报告为 `runs/nightly/20261110t055632z-86e12f9d/nightly.html`：完整结果与公开描述和原参考字节一致，EXPLAIN 仅16行协议声明随主线变化（15行76→36、1行76→49），其他所有行完全一致，不能写成完整EXPLAIN字节一致。主线现按子计算能力推导协议，本批不恢复Task76升级门禁。执行仍为17 Stage /155 Attempt，oracle、trace与清理均通过。原始签名、逐行差异和来源核对保存在 `runs/leaf-finalization/final-assessment.json`；前一轮整合结果保留，不能替代最终制品。该证据不证明全99 SQL、稳定性能或AQE最终wire逐字节一致。


随后 main 的 `05d0456e` 含 Broadcast 元数据/重放缓存增量，第二次普通 push 因非快进被拒绝，已保留该增量无冲突整合。本次编译器/测试实现不变；独立交互复审确认外部计算验收及绑定检查保留。`runs/test-runner/20261110T060042Z-a5fbfb38/report.json` 的 task_definition、native_fragment_network、task_protocol 三项补测通过。最终整合制品 `20261110t060052z-1d73d6be` 与已审改动文件摘要一致；最新 Q4 `runs/nightly/20261110t060423z-c5f5e757/nightly.html` 的完整结果、公开描述、EXPLAIN 与前述 Region 整合轮逐字节一致，17 Stage /155 Attempt、oracle、trace 和清理通过。完整核对在 `runs/leaf-finalization/broadcast-assessment.json`，与最初参考比较时仍保留主线协议声明差异，不外推全99或稳定性能。


## 绑定规则直接读取视图

本批将协议层既有绑定规则提取为一份只读访问模板，外层 PlanTask 与内部 TaskView 分别直接提供输入、端口、输出及动作，不再先构造临时 TaskSpec 和 /validate/input-N 路径。外层 Region 对外合同与内部叶绑定仍各自检查；真实 TaskSpec 保留身份、计算来源、实际输出/输入位置及字节声明检查，外部文本/Protobuf验收不变。共享规则保留输入数量、端口唯一与完整覆盖、URI/空输入/范围、输出数量/端口/布局/桶/键、Region多输出、Range、Offset/Rank及表/结果动作约束。输入源互斥、读取种类、跨任务Schema/块覆盖等仍由原分布式规则拥有，不向协议层引入plan依赖。

原完整节点比较、各版本输出别名、上游到消费者传递失效、Shuffle对应、全局容量/身份/DAG及成功后发布证据的逻辑不改；不新增可跳过绑定验收的标记。测试侧保留原TaskSpec投影作为输入适配的差分参照，并沿已有合同独立断言非法绑定及真实路径拒绝。固定DuckDB v2.0.0 LogicalPlanVerifier直接读取现有算子和绑定状态的源码已核对；本批仅抽取本项目协议绑定规则，不迁入其SQL或分布式算法，未运行上游测试。本批实现与范围验证已完成，不涉及叶编码、执行计划或其他框架开销。


独立 agent 对完整隔离源码快照及新模板、外层/叶视图、运行请求和 AQE 相关消费者审查，未发现可操作代码问题；指出 Task 协议 owner 仍称计划校验绑定身份/路径，该旧表述已同步为直接视图检查，并区分真实请求检查。`runs/test-runner/20261110T061714Z-63b38f39/report.json` 的14项范围检查全部通过：typed_execution、native_physical_contract、native_physical_pipeline、native_physical_mapping、native_physical_errors、native_physical_adaptive、native_physical_optimizations、native_physical_ordering、native_shared_runtime、task_protocol、task_definition、native_fragment_network、module_boundaries、documentation。共享多输出夹具扩充为20个变更/非法案例，完整/增量/独立展开与原TaskSpec投影一致；原AQE复用计数、上游域变化使下游失效、查询身份和失败不发布证据的断言保留。真实运行请求的空查询身份、相对输入/输出路径、缺失结果端口仍拒绝。上述范围回归不代表远端SQL或性能对照，也不代表完整nightly。


后续按授权使用远端现有SF10本地磁盘数据，固定入口准备 `runs/nightly/20261110t062244z-a6d89864` 后预检并执行单轮Q4。`runs/nightly/20261110t062613z-4acd2c6b/nightly.html` 的完整结果、EXPLAIN、公开描述与上一版 `ae248d0b` 已验Q4逐字节一致，均为17 Stage /155 Attempt，oracle、trace覆盖及服务清理通过；核对在 `runs/binding-view/q4-assessment.json`，新增共享规则头与相关实现的制品源码摘要均已核对。不是完整99 SQL或性能对照，也不证明AQE最终wire逐字节一致。

发布前整合至main `58c4f4d9`：其生产增量仅AQE头文件100%重命名、include路径及局部变量名整理，调用/表达式未变；其余为文档与HDFS远端验收脚本。本批生产及测试实现与已审、已测版本一致，按语义等价复用远端Q4证据；并非在该命名整理后的制品重跑Q4。`runs/test-runner/20261110T062758Z-277cea9e/report.json` 的typed_execution、module_boundaries、documentation三项整合补验通过，未因提交机械重跑完整引擎范围。
