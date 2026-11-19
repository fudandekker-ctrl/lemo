# 分布式物理计划设计

后端列、Hash和聚合签名使用 DuckDB `LogicalType`，只在实际交接边界编码为稳定 Schema；类型完整性与物化能力分开校验，详见[类型设计](types.md#2-逻辑类型物理表示与公共schema)。

## 编译期只读共享

执行编译先借用 PP/RDD 构造计算定义及分区绑定，在编码前选择执行 Region，再生成最终 Stage/Task；编译期记录不是可调度 Stage。不整体复制计划/Stage/Task 后再清空成员。窄链Region按同一原始图内的计算节点、variant和完整端口/node/external/read-group映射识别，在第一次出现时构造编码；同形Task仅建立各自输入、分区和输出绑定。仍保留编码内容等价去重、原生编译请求/返回核验及最终展开图的完整校验，不以地址、Task ID、SQL或相同Stage ID跨修订复用。可变DuckDB逻辑树在输入/投影/列绑定改写前保留独立副本。本次编码独占的一次性 `TaskProgram` 在序列化时移动交接逻辑树，不再为保留一个不会复用的中间对象创建连接、注册来源并调用 `LogicalOperator::Copy`；冻结区域模板仍在改写前复制，编码连接的来源注册、原生序列化、请求/返回和最终计划校验保持。固定 DuckDB 2.0.0 的 `src/planner/logical_operator.cpp::Copy` 及 `test/api/test_plan_serialization.cpp` 显示深拷贝通过原生序列化/反序列化建立独立树；此处仅省去独占临时树的不必要保留，不改变其复制或编解码语义。对象交接与上游依据见[共享边界](../work-items/execution-object-sharing.md)。

### 固定来源的直接查询节点

来源解析继续核对固定 Schema、快照和文件/对象/空输入互斥；物理到逻辑列布局继续检查维度、唯一映射、类型及 NULL 性。连接级来源注册表持有物理合同、行数估计和[可靠列范围](../reference/optimizer-statistics.md#固定来源到-duckdb-的列范围交接)，连接级编译元信息只持有逻辑投影映射。查询 builder 直接构造 `TableFunctionRef`，固定限定到 `system.main` 的既有私有来源函数；外包 `SelectNode/SubqueryRef`，无布局时保持 `SELECT *`，有布局时按逻辑列序生成带明确内部来源别名的投影。外层 occurrence 继续使用原 block/input 别名和列别名，不创建临时视图，不复用可变 parsed/bound 子树。注册或构造节点不提前调用 Binder，正式关系绑定和完整校验保留；失败不发布执行图，重复端口注册及未注册来源仍拒绝。分析与执行共用该实现，不增加分析专用类型规则。

依据项目固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）：`TableFunctionRelation::InitializeColumns`、`ProjectionRelation`/`CreateViewRelation`/`ViewRelation` 构造及 `Relation::CreateView` 会预绑定或进入元数据 DDL；采用其 parsed 表函数、投影和子查询节点表示，沿原 Binder 完成类型/作用域解析。已读 `bind_table_function.cpp`、`bind_subqueryref.cpp`、`bind_basetableref.cpp` 的别名、VIEW_BINDER 隔离与相关引用检查，以及 `table_view_alias.test`、`test_view_alias.test`、`test_correlated_subquery_cte.test` 的正反例。新内部投影不包含用户表达式/CTE，函数与内部列显式限定；现有用户词法树和物化 CTE 边界不变，不把普通子查询宣称为通用视图替代。未执行上游测试。此步不改变实例创建/销毁、`CreateEmpty`、实例池、协议或跨请求缓存。

### Master 共享规划实例

master 组合入口创建服务生命周期的 `NativePlanningRuntime`，同时交给类型分析与正式规划。每次请求仍创建独立 Connection、事务、来源/投影注册状态、类型观察收集器和可变查询树；物理规划会话保留 runtime 所有权直到片段编码及其保留的自适应上下文释放。服务停止接纳并排空既有请求后才释放共享实例，不使用进程全局实例或实例池；独立编译 API 未注入 runtime 时保留自己的实例。

实例保留完整 DuckDB 初始化及原有外部访问/扩展自动安装和加载限制，不采用 `CreateEmpty`。固定 DuckDB v2.0.0 `Optimizer::OptimizerDisabled` 从 `DBConfig` 读取实例级 disabled optimizers，`DisabledOptimizersSetting` 只实现全局设置；因此 master 继续使用启动时固定的优化器配置，请求先核对经既有 IN/GroupingSets 默认处理后的有效规则集，差异明确拒绝，绝不临时改共享配置再恢复。分布式规则仍由请求规划选项控制；不声称支持同一实例内不同的内核优化器配置。

类型观察函数仅共享固定回调定义，收集器由 Binder 的当前 ClientContext 查找；函数定义不持有请求对象。私有函数注册继续串行并核对已有定义，来源端口相同不意味着 Schema/统计相同，实际合同仍从当前连接读取。普通分析/绑定失败由 `RunFunctionInTransactionInternal` 回滚并销毁请求连接，其他请求不受连接中观察和来源状态影响；实例整体失效时后续请求明确失败，不自动创建替代实例。取消隔离沿原有请求/Connection 边界，不增加跨请求 Interrupt。

已读同一固定源码包的 `database.cpp`、`client_context.cpp`、`client_data.cpp`、`connection_manager.cpp`、`transaction_context.cpp`、`meta_transaction.cpp`，以及 `test_concurrent_schema_creation.test`、`drop_create_rollback.test`、`concurrent_catalog_usage.test` 的并发/回滚场景；采用实例共享、连接/事务及绑定状态独立的机制。未迁移上游服务管理器或更改 DuckDB 内核；未执行上游测试，运行验证以本轮最终制品报告为准。

## 1. 目标与范围

分布式 PhysicalPlan 位于 DuckDB LogicalPlan 与 RDD/Stage/Task 之间，集中拥有物理策略、输入要求、输出保证和 Exchange 决策。RDD 具体化分区和依赖，Stage/Task 展开固定工作，Worker 内 DuckDB 决定局部物理实现。生产采用统一链路，不以第二套关系规划或直接 Stage 构造作为后备。

本文描述最终架构及已确定的计算合同，不以节点接通数量或历史查询通过数定义设计完成。实际支持见[能力矩阵](../development/capabilities.md)，源码位置见[模块参考](../reference/modules.md)。成本搜索、通用等价推理、跨查询缓存及未明确的运行时策略，只在相应设计形成后扩展，不预定细节。

<a id="分区非等值-inner-join"></a>
### 分区非等值与任意条件 Join

`PartitionedNestedLoopJoinNode`（O29）让保留侧沿已有 RDD 分区域执行，另一侧完整复制；Right 交换 streamed/build 角色。Inner/Cross、Left/Right、Semi/Anti 与 Full 分解的精确合同、上游依据及容量差异见[非等值与任意条件 Join](#非等值与任意条件-joindistinct-on)。原生 codec 重证实际类型、来源和角色，全图拒绝 streamed 桶重复、build 缺块或与所选合同不符的角色。原有格式20/Task29仍限于普通非等值 Inner；扩展能力通过独立格式和 Task 门禁接入，见[Task 协议](../reference/protocols/task.md)。恢复、取消及 Attempt 选择权威不变，不能由此推断跨 Join 融合或巨大 build 状态问题已经解决。

普通确定性 INNER/CROSS 可选择双侧分区配对（`cartesian`）：输出域为父分区数 P×Q，按父域顺序用除法/取余定位左右输入，支持非连续父分区编号。两侧要求 Any/PerPartition，输出不继承 keyed layout 或顺序。可选优化器对 Inner/Cross 分别用固定行数（优先）或估算输出行数乘实际输入列的估算行宽，再与广播字节门限比较。每个候选还须独立通过行数上限，默认 10000 行，两项均含上限。压缩文件和 Shuffle 字节不参与此项资格检查；行数、行宽未知或乘积溢出时该侧不合格：仅一侧合格时选该侧，两侧合格时选较小侧，相等选右侧。未知侧不参与选择；均不合格、禁用自动广播或显式 Shuffle 时采用配对，显式 BroadcastRight 保持广播右侧。逻辑左右输入、完整谓词与输出字段顺序不变，仅选择 streamed/replicated 端口；左侧完整复制使用格式64/Task76，旧格式的固定方向不变。任务数上限为 131072，超出明确拒绝，不放宽容量限制。LEFT/RIGHT/FULL/SEMI/ANTI 不进入配对。

对保留侧固定的非等值 Join，Draft PP 校验保留侧为 `PerPartition`，完整复制侧为 `ReplicatedBuild`。准备后，RDD 从同一端口合同继承保留侧分区域，每个 Task 映射到对应保留侧分区及完整 build 的逻辑分区 0。双侧分区配对的两端口都是 `PerPartition`，按已选 Cartesian 映射读取。RDD 可按槽位直接确认连续输出域中的分区成员，其他编号沿实际分区域查找。左右父分区域仍按位置映射，支持非连续编号。EP 使用 RDD 的读取映射，并在片段校验中复核原生 Join 的端口和保留侧。该边界对应 Spark v4.0.1 的已选 build 侧、`requiredChildDistribution` 和 streamed 分区域，cspark 继续使用 DuckDB 计算原谓词。[BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) · [CartesianRDD](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/CartesianRDD.scala) · [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)

普通聚合在 DuckDB 能提供完整整数分组键范围时，按各键范围的组合数估算最终输出行数，每个键为 NULL 预留一组。最终输出按现有行宽模型登记字节估算，供广播选型使用。未知范围和乘法溢出保留原回退。Spark 使用分组列 NDV，本项目复用固定源已有的精确范围来估算可能的分组数。

左右选边依据实际读取固定 Spark **v4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `SparkStrategies.JoinSelection.createBroadcastNLJoin`、`JoinSelectionHelper.getSmallerSide` 和 `BroadcastNestedLoopJoinExec` 的 build/stream、requiredChildDistribution 与原左右输出投影；测试读取 `JoinSuite` 的选型、BuildLeft 控制和 SPARK-34593 分布属性断言。采用双侧资格、较小侧及相等选右规则；复用本项目端口、完整 Broadcast 输入与 DuckDB 原生局部计算，不交换关系树，不接入 Spark JVM 广播对象、运行期改选、更多 Join 类型或内存保证。固定 DuckDB v2.0.0 的 `BuildProbeSideOptimizer` 及其测试说明已有局部换边；它可关闭且成本口径不同，不能代替独立分布选边。未运行上游测试；失败、取消、输入失效和 Attempt 选择沿原所有者，不新增恢复语义。

配对通过既有 Stage/Task/Shuffle 选中输出交接，每个 Task 只消费一个左逻辑分区和一个右逻辑分区；一个逻辑分区可含多个选中块。全图校验左右块域完整、左分组不重叠、每组配对右域恰好一次。沿用已有 Attempt 选择、输入失效恢复和取消，未引入新调度状态或公共阶段。原生格式53/Task64明确区分该合同与完整复制；局部完整谓词及算法由 DuckDB 执行。配对数和输入重复读取可能增加，不承诺总比较量、网络量或运行时间下降。


<a id="sf1000-q2-task-input-validation"></a>
2026-11-10 的 SF1000 Q2 只规划验收通过内部图和快照容量校验。使用原 SQL、1281 个 HDFS 文件、256 分区，开启 AQE，启动 0 个 Worker，沿用当时的容量上限。保持 9 个 Stage、2308 个 Task，Hash Join 节点 ID 为 25，无 Cartesian。输入记录从 528131 降至 4612，单 Task 的最大输入记录数从 1282 降至 3。Stage 21 的 1280 个 map 与 256 个 bucket 的逻辑读取关系保持完整，256 个 reduce 共保存 768 条范围记录。PG 展示验收见 [有界 EXPLAIN 摘要](../reference/protocols/execution-plan.md#explain-display-boundary)。

上游依据：Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CartesianRDD::getPartitions/getDependencies/compute`、`CartesianProductExec::doExecute` 与 `JoinSuite` 关闭自动广播的非等值 INNER/外连接选择测试。采用分区配对与完整谓词语义；不移植 UnsafeCartesianRDD 的 JVM 行缓冲。实际读取 DuckDB v2.0.0 `physical_cross_product.cpp`、`physical_blockwise_nl_join.cpp`、`physical_nested_loop_join.cpp` 的 Sink/Finalize/ExecuteInternal 和 `test/sql/join/cross_product/test_cross_product.test`，局部缓存、NULL 与空输入仍由原生引擎负责；未运行上游测试，未声称所有局部 Join 算法都有相同 spill 能力。


计算后接 Exchange 的展开沿既定 RDD 依赖接入生产 Task 的输出 writer，而非先写普通文件再由独立 Task 读回分桶。Hash/Gather/Broadcast 共用该路径：生产输出只有一个直接消费者、不是公共结果/显式 SharedBoundary、Exchange 槽映射和 Schema 恒等、生产任务尚未拥有 Exchange 布局时，将既定输出布局附到生产 Stage。PP 与 RDD 节点保留，计算和 Exchange trace 指向同一 Stage；`LoweringResult.inline_outputs` 标记未物化的内部输出，不为它伪造文件坐标。共享消费者或非恒等映射保留独立读取/映射，不能覆盖已有输出、忽略投影或改变字段身份。Worker 已有 query chunk→Shuffle writer→完整发布路径不变，重试仍重做整个 map Task，消费方仍只读选中 Attempt 的完整桶。

新增源码依据为固定 Spark v4.0.1 [ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的 child.execute→prepareShuffleDependency，和 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的窄依赖连续执行与 Shuffle Stage 边界；读取 DAGSchedulerSuite 的缓存祖先、失败/取消及 FetchFailed 场景。采用生产计算直接进入 Shuffle writer 的边界，保留 cspark C++ 原生片段和文件/块合同，不迁移 Spark 调度器或恢复权威，未运行上游测试。该 Exchange writer 步骤与后续[窄链组合](#窄依赖与-mapreduce-执行区域)分别持有自己的输入映射与分区证明。不按 TPC-DS 编号、表名、列名、行数或超时选择路径。

#### 通用聚合状态物化边界

DuckDB 已生成的 export / Join / combine_aggr / finalize 保留原生表达式及频次参数。未选择显式分阶段构造的普通 LP Aggregate 即使导出状态也选择 CompleteAggregate，按原分组键保证同组完整；只有显式构造并拥有 Partial/Merge/Final 合同的执行链才逐分区执行 Partial。状态类型不决定执行阶段。Project、Filter、Join、SharedBoundary/SharedRead 保留状态的 ValueId、槽位和 AggregateState 角色；没有基于查询编号或“含状态”新增 SingleRegion。现有完整域算子的必要 Gather 不因此消除。

原生模板保留 DuckDB 的完整状态类型；Task 输入/输出 Schema 对可无损物化的已准入标量状态（含原生 VARCHAR）采用底层列类型，宽整数与受支持 STRUCT 使用既有原生列载体；其余布局明确拒绝。适配仅发生在 Task I/O，计算片段不插入自定义 pack/unpack 函数。PP 状态身份使用固定构建与完整类型签名，不能用省略函数参数的显示名作身份；聚合 Spec 随 Stage 请求交接，并与冻结模板核对。文件级完整身份与物理 Schema 在输入投影前校验；标量直接引用列缓冲区，受支持复杂状态沿原生嵌套列交接。状态仍不能作 Hash、分组比较、排序键或公共结果。失败继续走普通任务失败/候选输出发布合同，无新增恢复权威或 Task 字段。当前 I/O 规则及源码/验证边界见[聚合状态参考](../reference/aggregation.md#原生规划的状态路径)。

上游依据为 Spark **v4.0.1** 的 [AggUtils.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 与 [BaseAggregateExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala)：显式阶段、缓冲区身份及 Clustered/AllTuples 输入要求；DuckDB **v2.0.0** 的 `src/optimizer/partial_aggregate_pushdown.cpp` 和 `test/optimizer/partial_aggregate_pushdown.test`：状态导出、合并、Join 重数及空/NULL 语义。保留的架构差异是 cspark 传输 DuckDB 原生状态列或版本化状态信封，而非导入 Spark JVM 缓冲区与运行时；未迁移新的优化器、调度或 AQE 机制，未执行上游测试套件。

#### 自动 map 端聚合与最终合并

`state_aggregates` 默认开启。普通标量聚合由 LP→PP 入口核对原生状态类型、combine 回调及成对 export/import 回调，选择 Partial → Final 或沿既有 Complete 路径。原生构造器按已选阶段绑定并冻结计算，Exchange 由公共物理准备按 Final 的输入要求落实。有分组键时要求聚集，无分组键时要求完整单分区，见 [Spark 4.0.1 BaseAggregateExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala#L85-L102)。关闭开关只停止该选择，不省略完整组输入准备。已含状态导出的普通非空分组也逐项核对状态类型、合并能力和输出布局。合格时在生产分区上导出状态，按原分组键汇合后合并，逐列保留原来的状态输出或最终化为原标量。资格不足时按原完整组合同执行。FILTER 留在 Partial 的原调用中，Merge 不再应用输入过滤；DISTINCT 先由固定 DuckDB 的去重分支改写，剩余 DISTINCT 调用不能直接导出并合并局部状态。

分组键先沿已有键物化得到值；每个 map 分区输出组键与状态，跨分区按完整键建立同组输入，再合并、最终化。分阶段的全局聚合只汇集各 map 状态，最终单任务合并状态。状态使用现有固定构建和完整类型身份的信封，DuckDB 执行状态导出/合并/最终化，不在本项目复制 SUM、AVG 或统计函数的状态公式。空输入、全 NULL、COUNT 的零值与 SUM 的 NULL 由原生状态保持。有限消费和可失败最终投影沿已有需求闭合规则，不能为了部分聚合提前求值被 LIMIT/OFFSET 抑制的表达式。

无聚合函数的普通 GROUP BY（也包括 DISTINCT 改写后的去重分支）由 LP→PP 入口选择局部分组，构造器绑定局部节点及后续完整组归并；局部分组只输出键。普通全元组 DISTINCT 保留自身最终节点，Planner 可选接入同一局部分组构造。Spark 4.0.1 在逻辑优化阶段用分组聚合表达全行 DISTINCT，两者共用物理聚合规划。[ReplaceDistinctWithAggregate](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L2117-L2127) PP PartialAggregate 的空状态变体要求非空键及严格仅键输出；独立格式46/Task56/scope19 `PartialGroups` 在 Worker 恢复时证明单来源、无聚合调用、普通非空完整分组及逐行输入，不沿旧格式放宽资格。ROLLUP/CUBE/重复或空 grouping set 沿已有共享输入独立分支展开，每个分支采用上述普通聚合或全局状态合并，原集合 occurrence 和 GROUPING/NULL 身份保持。

实际读取 Spark **v4.0.1** `AggUtils.planAggregateWithoutDistinct/planAggregateWithOneDistinct`：无分布要求的 Partial、按组聚集的 Final，以及去重键参与中间分组；`DataFrameAggregateSuite` 的空输入、AVG、COUNT DISTINCT、多列去重和 ROLLUP/CUBE。固定 DuckDB **v2.0.0**（归档 SHA256 同上）的 `aggregate_export.cpp::ExportAggregateFunction::Bind`、`AggregateStateSerialization` 调用和 combine 异常清理，`multi_stage_aggregate_rewriter.cpp::TryRewrite/CreateDistinctBranch` 的 FILTER/去重分支及全局空行连接，`partial_aggregate_pushdown.cpp::IsSupportedAggregate` 的局部提前聚合资格；阅读 `partial_aggregate_pushdown.test`、`distinct_aggregate_rewrite.test`、`bool_and_export_state.test`、`test_corr_state_export.test` 和 SUM/AVG 状态测试。采用阶段、状态合并和独立去重机制；此处仅跨 Exchange 分阶段，不迁移上游 Join 下推重数算法，也不引入 JVM、内核修改或新的恢复权威。上游套件未执行，Task 失败、取消及重试仍沿已有生命周期。

项目验证入口为 `pg_distributed_aggregates`（固定输入分成三个文件、双 Worker，核对开关两路的结果或规划准入）、聚合阶段/最终化/需求合同、片段与 Task 协议测试。不从源码或本机正确性结果推导性能、物理多机和任意扩展聚合函数能力。

#### 内部宽整数与已展开 GroupingSets

普通 GROUP BY 使用 GROUPING 时，DuckDB LogicalAggregate 或 owned 查询块的空 grouping_sets 列表表示隐含的完整键集合。LP→PP 在普通与闭合 grouping 两个构造入口将其具体化为一次完整键集合；显式空集合（列表中的空成员）、顺序和重复集合保持原样。GroupingSetsSpec 的非空集合校验不放宽，Worker 继续执行原有 DuckDB 片段。

本处适配实际读取了固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）中的 `src/planner/binder/query_node/plan_select_node.cpp`（向 LogicalAggregate 传递 grouping_sets/grouping_functions）、`src/planner/operator/logical_aggregate.cpp`、`src/execution/physical_plan/plan_aggregate.cpp` 和 `src/execution/operator/aggregate/physical_hash_aggregate.cpp` 构造函数（空列表展开为全部 group 键），并核对 `test/sql/aggregate/grouping_sets/grouping.test` 的普通 GROUP BY 返回 GROUPING=0、多键、NULL 与显式 CUBE 场景。采用相同隐含集合语义，具体化位置提前到 cspark 的严格物理合同边界；不迁入新的聚合算法、恢复机制或复杂类型能力。未执行上游测试套件，项目验证范围见[当前工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)。

固定 DuckDB v2.0.0 可把 GroupingSets展开成普通 CTE、状态聚合与 Union。LP→PP 仅在优化后仍有多 grouping set 内核时选择原有 GroupingSets 完整输入实现；已展开的计划逐节点转换，不再按原 SQL 标记把整个查询当作单完整输入，也不再选择 `grouping_sets_state` 或 `compressed_aggregate` SingleRegion builder。各分组聚合沿原键聚集，原生 grouping mask、合成 NULL 和重复分支保持原表达式及 Union 槽身份。

`finalize(state) → HUGEINT → CAST/除法` 形成精确宽整数的中间边界。HUGEINT 是原生精确值，不是 Decimal38，也不是业务 UUID/BLOB。内部 NativeValue 角色保留真实类型：顶层 HUGEINT 在 Task I/O 引用同尺寸 UUID 列作为固定 16 字节载体，UHUGEINT 在 Task I/O 展平后整批复制 16 字节对象表示至 UUID 固定列载体，恢复时反向批量复制，避免跨 C++ 类型别名访问；计算图不插入传输函数。完整 128 位、NULL、类型和构建身份保留。Hash 合同使用实际存储列类型保证等值共同定位，不声称 UUID/BLOB Hash 等于原生整数 Hash，不提供载体排序或公共宽整数能力。AggregateState 仍不能作键；NativeValue 的 HUGEINT/UHUGEINT 仅在完整计算类型证明后作为原生排序键，不开放公共宽整数结果。Worker 恢复原生类型后继续执行原 CAST、除法与错误，不移动求值位置，不强制 Single。原生列载体的源码与未运行验证边界见[聚合状态参考](../reference/aggregation.md#原生规划的状态路径)。

内部 NativeValue 也接受递归具有规范编码的 STRUCT：叶子限于可公开编码的精确标量及 HUGEINT/UHUGEINT，排除 FLOAT/DOUBLE、带 collation 文本和其他复杂类型。I/O 编码、反序列化与类型身份使用同一递归判定，保持字段顺序、字段类型、嵌套结构和容器 NULL；NULL STRUCT 与字段全部 NULL 的非 NULL STRUCT 不合并。可映射的固定类型递归使用原生嵌套存储列，宽整数叶子沿 UUID 载体适配；I/O 输出在独立视图规范父 NULL 下的后代有效位，再按实际存储列 Hash 分桶。空 STRUCT 或不支持的树明确拒绝列式交接，不提供逐值 BLOB 回退。受支持路径恢复原生 STRUCT 执行 DuckDB 组内比较，不声称载体 Hash 等于原生 STRUCT Hash。没有 COUNT/REGR_COUNT 特判、构造键盲目摊平或强制 Single，不开放公共 STRUCT 结果；内部递归存储类型由 Task41 门禁保护。

实际上游依据为固定 DuckDB v2.0.0 `src/common/types/value.cpp::SerializeInternal/SerializeChildren`（NULL 标记、按字段顺序递归编码）和 `src/common/value_operations/comparison_operations.cpp::ValuePositionComparator`（STRUCT 子值按 NotDistinctFrom 比较），以及 `test/sql/types/struct/struct_comparison.test`、`test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`。本项目对支持的 STRUCT 使用原生嵌套列与 I/O 有效位规范化，不支持的树保持能力拒绝；列式交接校验固定构建及完整原生类型。原生列读写依据见[聚合状态参考](../reference/aggregation.md#原生规划的状态路径)，未运行上游测试套件。浮点序列化保留原始表示，而等值语义合并正负零及 NaN，因此不能借此接入浮点复合键。后续须分离无损值传输与等值路由键；不得在 pack 中改写原值，或把普通 BLOB Hash 冒充原生 STRUCT Hash。复合键的历史记录见[工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)；当前 counts 入口的复核状态以[测试基线](../testing/README.md)为准。


依据实际读取的 DuckDB **v2.0.0** `src/common/types/value.cpp::SerializeInternal/Deserialize`（INT128 原样编码）、`extension/parquet/column_writer.cpp`（HUGEINT/UHUGEINT 默认写 DOUBLE）、`src/optimizer/grouping_sets_optimizer.cpp::TryRewriteGroupingSets` 与 `test/optimizer/grouping_sets_optimizer.test`（CTE 级联、分支、NULL 与重复集合）。另核对 Spark **v4.0.1** 的 `ShuffleExchangeExec.prepareShuffleDependency`、`UnsafeRowSerializer` 与 `UnsafeRowSerializerSuite`（行字节往返、空输入关闭、spill 与 SortShuffleManager 场景）：分区键决定 Shuffle 目标、计算值用引擎内部表示传输，消费端恢复行值。本项目保留 DuckDB 向量执行，Shuffle 按类型使用原生列载体，不支持的私有布局明确拒绝，不提供逐值 BLOB 回退，不移植 JVM UnsafeRow；这里只采用无损类型和值传输合同，不声称迁移 Spark 二进制布局或其整套 spill。保留项目原有任务失败和发布合同，未导入新的上游优化规则、JVM 执行链或恢复权威。不是采用有损 Parquet 默认映射；未执行上游测试套件。

状态导出与执行阶段必须分开：默认对已准入普通聚合构造 Partial/Final；未准入或关闭拆分时保持 Complete，带组时沿原键聚集，全局聚合遵循 AllTuples；只有显式阶段合同才允许局部分组状态。GroupingSets 级联可直接 finalize 已完成的最细层状态，因此不能按 STATE_EXPORT 标记推断 Partial。编码和 Worker 重建须复核同一完整分组证明。

当前构建标识为 `cspark-native-13`，内部函数、原生片段与列存储合同须同步部署；旧构建在执行前拒绝，不静默回退。Shuffle 使用既有 native scalar/UUID/受限 STRUCT 存储适配，不向业务计划注入 pack/unpack 算子。

### 实现与验证入口

实现范围与固定制品证据统一见[能力矩阵](../development/capabilities.md#物理计划的既有验证证据)，测试选择见[测试规则](../testing/README.md)。本设计的节点目录和合同不构成运行通过声明。

### 非等值与任意条件 Join、DISTINCT ON

普通确定性比较谓词、Any 与 Cross 可在保留侧逐分区执行，另一侧完整广播；Right 保留右侧域，Semi/Anti 只输出保留侧。无可用 Hash 键也不需要先把两侧原始数据 Gather 到一个执行 Task。全外连接不能逐分区重复输出广播侧未匹配行。

无可用 Hash 键且条件无副作用、非易变、一致且不会抛错的 FULL comparison/Any Join，固定右侧为 build：先用原生全局 `row_number() OVER ()` 为已求值右输入的每个行实例编号，再执行保留左分区域的原生 LEFT JOIN。业务与标记分支各执行一次原生 LEFT JOIN；标记分支只投影编号，过滤 NULL 编号、全局 DISTINCT，右输入按编号对匹配集合执行原生等值 ANTI JOIN，补左侧 NULL 后 UNION ALL。编号不是业务键或行 Hash，相同值及重复文件中的行实例分别保留；空左输入时匹配集合为空，右行各输出一次。FULL 输出不继承分区/排序保证。可用 Hash 键的 FULL 仍沿原 Hash 路径；无法安全选择分布式路径的 FULL Join 在规划阶段报错。保留已准入的 Hash 路径和安全的 LEFT/ANTI 分解。

普通 Comparison、Any 和 Cross Join 优先使用已有 Hash 或分区嵌套循环。无合法 Hash 键、无需保留 Join 内部投影映射的安全组合谓词可转入原生 Any Join，复用现有分区域和完整构建侧合同。无法满足这些条件的普通 Join 在规划阶段拒绝。已准入计划最终可以因输入规模而只有一个执行 Task。固定 DuckDB 2.0.0 的 `PlanComparisonJoin` 在不能使用专用比较算子时将条件构造成 `PhysicalBlockwiseNLJoin` 谓词；cspark 复用既有 Any Join 片段及 Worker 的原生谓词执行。

LP→Draft PP 的谓词证明决定非等值 FULL 能否进入分解，分解后的各阶段沿普通节点合同准备 Exchange、生成 RDD 和交接 EP。纯比较的 `l.k < r.k OR l.v = r.v` 可走此路径。含可能溢出的 BIGINT 加法的 OR 谓词在该证明处拒绝，因为业务分支和匹配标记分支各自求值，且空侧会影响原生谓词的求值范围。

FULL 改写重绑输入时，原计划与新代理属于两个列编号域，允许编号交叠或互换。连接条件中的每个原始列引用只查表替换一次，不沿目标编号继续追踪；只修改当前 Join 自有的表达式，已绑定子计划、列类型及输出槽不随之改写。固定 DuckDB 2.0.0 的 `ColumnBindingReplacer::VisitReplace` 及 `test/optimizer/column_binding_rewrite.cpp` 保留传递替换语义，不能直接充当两个编号域之间的同时重命名；桥接层复用其原生表达式 visitor，按一次映射保留输入来源。

所有计算由 DuckDB 原生算子完成；共享计算、GlobalRank 编号、Shuffle/Gather、Task/Attempt 及校验复用现有合同，不新增片段格式或单机匹配状态接口。两个分支读取同一份已编号右输入，谓词分别计算；不为复用谓词结果而保留整个业务连接 bag。编号生产者重新求值时，旧编号对应的匹配集合及传递下游结果必须一起失效，见 [DAG 恢复](master.md#生命周期与不变量)。单输出跨 Stage 扇出的共享生产者与多输出生产者适用同一代际围栏；未丢失的生产任务仍复用其选中输出。

上游依据为 Spark **v4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** `BroadcastNestedLoopJoinExec.defaultJoin/getMatchedBroadcastRowsBitSetRDD`：固定广播行身份、分区匹配标记的全局并集及一次未匹配补行；实际读取 `OuterJoinSuite` 中重复/NULL 数据及左右 build 的 BNLJ 外连接检查。DuckDB **v2.0.0** 读取 `plan_any_join.cpp`、`physical_blockwise_nl_join.cpp` 的原生条件与局部 outer marker、`test/sql/join/full_outer/test_full_outer_join.test` 的匹配、混合比较和空 RHS 预期。未运行上游测试或审计完整内核 spill。项目采用原生关系编号集合而非 Spark 位图，固定右侧而非新增小侧选择器；需要保留空侧求值域的反例为 `l.k + 9223372036854775807 < r.k`：不能以子查询 `WHERE false` 代替真实空文件的 oracle 对照。全局去重后的编号集合最多为 build 行数；缺少局部去重时，中间编号传输仍可能随匹配对数增长。不承诺 Spark 的位图空间成本或总体性能改善。已编号输入共享、全局匹配汇总与恢复是项目既有机制的组合适配，不迁入 JVM、逐行 serde 或第二套 Join 内核。

对固定来源行数未知的单层普通 INNER 等值 Join，若仅原探测侧含可失败等值键，而 DuckDB 的优化将它移到构建侧，使用独立规划实例关闭 Join 顺序和构建/探测换边，保留原绑定的求值角色。空构建侧仍可跳过探测键转换。能通过类型或范围证明安全的键继续使用原生 Hash；没有该证明的混精度 DECIMAL 转换保留原生溢出行为。

右侧纯非等值存在连接沿既有交换输入、反转比较和 projection maps 的归一化，并重证原输出绑定与类型。键物化完成后，对仍没有合法直接列 Hash 键的 RIGHT_SEMI/RIGHT_ANTI comparison join 再做同一归一化，补齐不可 Hash 的等值、NULL-safe 等值及混合比较；具有合法 Hash 键的右侧存在连接保留原路径。副作用/易变、非普通 comparison 条件及 AnyJoin 不新增准入。新增的是既有规划归一化的第二次选择，不增加状态、协议或恢复权威；局部 Semi/Anti 仍由 DuckDB 执行，保留被保留侧重复行及 NULL 语义。

本次右侧存在连接补充另实际读取固定 DuckDB v2.0.0 `BuildProbeSideOptimizer::FlipChildren` 和 `test/sql/join/semianti/right_semi.test`、`right_anti.test`：上游对等值/元组等值允许换边，范围和 Any 条件保留局部实现限制。本项目采用输入/比较/projection maps 一致翻转和输出绑定不变校验，归一化触发点适配在既有键物化之后；不迁移上游基数选边策略。Worker 继续复核既有 LeftSemi/LeftAnti 保留侧及完整 build 角色，失败和重试仍归已有 Task/Attempt。按用户要求未构建、未运行项目或上游测试；后续需验证右侧 Semi/Anti 的不可 Hash 等值/NULL-safe/混合比较、空侧/NULL/重复行、输出投影映射，以及可 Hash 键和可物化表达式键保持原路径。当前没有这些新增分支的运行证据。

旧格式20只接纳原 Inner 非等值，扩展局部 Join 为格式34/Task44，带 codec 载荷为35/Task45。

`DISTINCT ON` 的优化后 LP 保留 `LogicalDistinct` 的目标键、组内 order_by 和载荷。Draft PP 用 `OrderedDistinctSpec` 冻结绑定键、选行顺序和路由域。Prepared PP 按完整组要求补齐 Hash Exchange。RDD 让每个选行分区窄读一个完整的 reducer 分区，EP 沿该读取映射生成 Task 并复核冻结的键与顺序。组内顺序由 DuckDB v2.0.0 的 ordered FIRST 使用。Hash 路径的输入无需预排序，输出也不声明排序保证。最终结果顺序由独立的排序规划负责。分区 DISTINCT ON 为格式36/Task46，复合路由的格式见下文。Worker 重建实际原生树后重新验证合同，旧 Worker 明确拒绝。[DuckDB plan_distinct.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_distinct.cpp)

Spark v4.0.1 的批量 `Deduplicate` 在 LP 改写为目标键分组及非键字段的 FIRST。AggUtils 为最终聚合声明组分布要求。Spark 的全局 `SortExec` 独立声明有序分布。cspark 沿用同样的职责分界，保留 DuckDB 对 SQL DISTINCT ON 的组内 ORDER BY 语义。核对了上游批量 Deduplicate 的改写测试，未运行上游测试。[Spark Optimizer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) · [AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) · [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala) · [ReplaceOperatorSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/ReplaceOperatorSuite.scala)

以上上游文件来自固定版本源码；未运行上游测试套件。本项目针对重复/NULL、左右/全外、空侧、选行及协议拒绝验证，结果按交付报告区分。

### 算子分布式演进的共同约束

分布式能力沿同一条 LogicalPlan → PhysicalPlan → PhysicalRDD → Stage/Task 链路扩展：native_planning 建立计算及输入域合同，物理准备满足属性并插入必要 Exchange，RDD/Stage 只具体化已选方案，Worker 用 DuckDB 执行局部原生计划。新增算子形态不另建调度入口、传输编码或局部计算引擎，也不在任务展开时补选全局算法。

审计完整输入路径时，必须区分以下原因，再决定是否修改实现：

- **语义完整域：** 普通 Window 要求完整逻辑窗口组；无 PARTITION BY 时整个输入就是一个组。全局最终聚合、最终 TopN、一次性无源种子也有各自完整域，不能按 Single/Gather 节点数计算缺口。
- **已有可分解算法：** Partial/Merge/Final、局部候选与全局截断、完整组 Hash、Range 排序和已证明的摘要前缀分别沿现有物理规格接入。选择分解不取消普通算子的完整域校验；关闭可选优化仍保留合法保守方案。
- **证明或表示不足：** 类型/Hash/排序、字段来源、完整输入覆盖及可失败/易变表达式求值位置尚未证明时，先定位具体形态；不能以放宽校验或逐行序列化替代证明。
- **规模或策略限制：** 完整 build 复制、热点完整组和静态展开预算可能限制规模，但已存在分布式算法；是否引入另一策略须有适用谓词、成本和容量依据，不能把复制改名或搬移后宣称成本消失。
- **尚未接入的关系语义：** 递归、一般相关 Apply/LATERAL 和一般 SRF 不属于自动取消集中执行的范围，须先闭合其独立语义及执行合同。

普通分区 Window 的所有键均满足既有直接物化列与原生 Hash 资格时，`WindowSpec` 持有已选路由，`WindowNode` 声明完整有序键元组的聚集要求，公共准备据此满足共置；路由仍在 Shuffle 批次边界使用原生 Hash/CombineHash。任一键不合格时保留既有合法单键路线，完全无合法键则保留完整域；内部 combine_aggr 状态窗口保留原格式49与原路由，不纳入本次复合能力。完整逻辑 PARTITION BY、排序、ROWS/RANGE/GROUPS 及排除语义仍交给 DuckDB，不能将一个完整窗口组拆到多个桶。普通窗口不新增输出顺序或AQE改选保证；原输入键完整可见时保留普通Hash元组，跨计算省交换须有格式61/Task72的原生来源证明，见[窗口输出沿用](../reference/protocols/task.md#task72普通-window-输出分布证明)。格式55/Task66的元组重证见[Task协议](../reference/protocols/task.md#task66普通-window-复合路由)。

固定 Spark **v4.0.1** 的 [WindowExecBase.requiredChildDistribution](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 对有分区键窗口要求 ClusteredDistribution，无键要求 AllTuples，同时由 `requiredChildOrdering` 声明窗口输入排序。cspark 的 Hash Window 将局部排序留在原生窗口片段中，物理输入和输出只声明有证明的分布；[WindowExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala) 在完整组内处理帧。[BroadcastNestedLoopJoinExec.requiredChildDistribution/outputPartitioning](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 要求一侧完整广播，仅在对应 Join/保留侧语义下沿流侧分区；[AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 区分 Partial/Final 及阶段中的 FILTER。本项目采用这些完整域与阶段职责，局部实现继续归固定 DuckDB；既有全局窗口分解是显式扩展，不代表普通 Window 的完整域要求已经取消。上述为源码核查，未执行上游测试；Doris 未完成固定提交与测试核查，不作为本节机制依据。

所有新增分解先说明原生算子或既有分布机制为何不足，复用现有字段身份、选中输出及依赖失效恢复。边界复制、范围摘要或位置查找只能作为经过证明的物理策略；必须说明输入放大、求值与错误语义以及适用范围，不能仅为消除 Gather 引入。当前仍集中执行的具体形态见下节，实现与验证状态归能力矩阵。

<a id="remaining-complete-domains"></a>
### 剩余完整输入域及能力缺口

以下按 owning constructor/消费合同核对，而非按 Gather 节点数量计数；关闭可选优化后的保守计划不算新增缺口。

| 路径 | 当前边界 | 通用补齐方向 |
|---|---|---|
| ClosedSubquery Scalar/Mark/Single/Delim | 有唯一外层物化输入、其余完整 build 的证明时，沿外层分区域执行；原生相关域及 NULL/多行错误保留 | 下游已有分布式构造支持的 ComparisonJoin、聚合、窗口、DISTINCT 与集合操作在闭合子查询输出外独立选择分布；MARK/SINGLE 及 Join 自身拥有子查询表达式时仍由封闭域负责，闭合域内部的全局操作、源无输入 seed、易变或未证明的读取仍完整域；不提供任意跨 Task Apply |
| Limit/Offset 与中间 Sort | 常量有限 Limit 使用逐分区 N+offset 候选再全局截断；中间 Sort 可使用已有 Range 路由，Project/Filter 保留分区及局部顺序 | OFFSET-only 使用同一物化输入的计数前缀和分区截断；有序输入必须证明完整 Range 域。未证明顺序的形状保持完整消费。可失败/易变表达式仍受有限求值域保护 |
| Generator / Values 的种子域 | 固定三 BIGINT streaming generate_series 按已物化种子分区展开；单行常量范围按元素序号切片。Values 的独立字面量种子只执行一次 | 规范物化 seed 可按元素位置切片，连续 ordinality 通过同源位置恢复；未证明布局保留完整域。动态/相关参数沿既有前端准入 |
| GroupingSets 残余闭合状态图 | 默认展开共享输入与独立分组分支。关闭规则或超出展开预算时可进入原生完整输入路径，集中多个分区原始行的已识别后备会[在规划时报错](../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式) | 保留集合 occurrence、GROUPING 掩码与合成 NULL，逐分支建立完整组或 Partial/Merge 状态证明；不能把多集合直接按第一组键分桶 |
| 无 PARTITION BY Window、全局聚合最终合并、源无输入标量 | 必要全局语义或单种子；不等于原始输入都需要 Gather | 全局聚合先局部状态再合并已实现；整分区/累计可合并聚合、有限 ROWS/GROUPS/当前 peer 和已证明排名采用显式分布式分解；普通无分区键 Window 仍要求 AllTuples，完整输入后备受 Stage 前准入校验，见 [全局窗口](../work-items/native-global-window.md) |
| 易变/可失败 ClosedEvaluation 与未证明类型域 | `SingleRegion` 的求值次数、错误、精确类型与来源保护 | 先建立需求/来源证明，不能以取消校验代替算法 |

核对参考包括实际读取的 Spark v4.0.1 `limit.scala::CollectLimitExec`（局部候选再全局 offset）、`WindowExecBase::requiredChildDistribution`，以及 DuckDB v2.0.0 `limit_pushdown.cpp`（offset 与 volatile 限制）、`range.cpp` 的逐输入种子状态。该清单是源码范围核对，不声称通用分布式 Apply、范围生成器切分或任意 Window 已实现；对应未实现目标需要独立合同和验证，不能作为同一门禁放开。

### 逐种子 Generator 与常量范围分片

`GeneratorSpec.partitioned_seed` 只选择已经物化的单种子输入端口，每个种子行由且仅由其所属分区消费。输入为 PerPartition，RDD 沿该父分区域展开；输出不自动宣称 Hash 或顺序。Worker 格式41/Task51（带无损 codec 为42/Task52）从实际树重证唯一固定来源、固定三 BIGINT 内置 generate_series、参数/列/类型、投影映射及原生序号语义，不接纳任意 table function、Join、Window、子查询或混合能力。冻结 Spec 同时保护 seed 模式、分区域、函数身份、inclusive_end、结果类型与 ordinality 字段。

DuckDB table-in-out 有两种序号域：携带 projected_input 时每个种子从1开始；不带载荷时在整个输入持续累加。前者可以逐种子分区；后者不能按文件/Task 随意重置，规范输入通过唯一 seed/元素位置恢复全局编号，未证明布局保留完整域。没有 ordinality 的内置整数序列可按种子独立展开。NULL、零步长、方向不匹配和有限求值的原生错误/空行规则不改变。

对精确证明为单个 DummyScan 加纯常量投影链的常量序列，编译器按元素序号切分 `[0,count)`。使用 DuckDB HUGEINT 中间算术计算闭区间端点及正/负步长，保持末端不可整除、INT64_MIN/MAX 和空范围语义；总行数须符合既有有符号行数准入。每个分片仍由原生 range 执行，UnionAll 拼接袋；带序号时在局部1起始值上加精确的已消费元素数，恢复原单种子连续序号。保留原公开绑定/类型，为分片生成不同内部绑定。静态展开最多16片，且不超过请求分区数与实际行数；仅在全查询32个逻辑节点的静态展开预算内分配新分支，复杂查询保留原树，以保留既有128代理端口预算；没有新运行时状态、数据源协议或恢复权威。无法证明为单种子常量时不套用切片。

序号偏移沿用[整数序列的非空证明](#整数序列的非空证明)中的 BIGINT 加法规则。

从已优化 LP 构造 Draft PP 时，`select_seeded_generator_slices` 先判断逐种子切片资格，并确定分片数及是否需要全局序号。选中后，构造器按此结果建立 seed、Generator、Union 和所需的编号阶段，冻结各节点的输入输出合同。未选中时，普通 Generator 构造入口按已有种子域生成节点。准备层满足各阶段的分布要求，RDD 将逐种子计算映射到父分区，EP 按该映射绑定原生片段。

实际阅读 Spark **v4.0.1** `GenerateExec.scala` 的 mapPartitionsWithIndexInternal、载荷投影及 terminate，`basicPhysicalOperators.scala::RangeExec` 的按元素序号宽整数端点计算，以及 `DataFrameTableValuedFunctionsSuite.scala` 的 explode/posexplode、空/NULL 用例与 `DataFrameSuite.scala` 的 range 查询用例。DuckDB **v2.0.0**（源码包摘要同本文前述）实际阅读 `src/function/table/range.cpp` 的 GenerateRangeParameters/RangeFunction、`src/execution/operator/projection/physical_tableinout_function.cpp::Execute/SetOrdinality`、`src/function/scalar/operator/arithmetic.cpp::AddFunction::GetFunction`，及 `generate_series_null.test`、`generate_series_overflow.test`、`test/sql/function/list/generate_series.test`。采用逐种子独立计算、精确元素位置切片和原生局部状态；差异是 DuckDB 使用含末端的区间、既有协议和有限静态分支，不迁入 Spark JVM/RangeRDD，不承诺动态种子内部再分片、任意 SRF 或完全相同的 Task 数。未运行上游套件，未迁移上游 spill/调度恢复。

其余现有算子逐 owning constructor 核对：普通 Project/Filter/SharedRead 沿分区域，Join 使用既有 Hash/完整 build/保留侧分区路径，DISTINCT/集合使用完整元组组分布，聚合使用显式 Partial/Merge/Final 或完整键组，GroupingSets 默认共享输入后独立分支。剩余 Single 分别是最终完整消费、独立一次种子、显式保守选项/编译预算，或尚未证明的求值/类型域；不由此宣称任意无分区 Window、通用相关 Apply 或任意生成器已具备新算法。

### 全局窗口的可合并聚合与排名

整分区聚合窗口（包括无 ORDER BY 的 RANGE/GROUPS CURRENT ROW 完整 peer 域）复用现有 Partial/Final 原生聚合状态，再广播标量与原数据配对；原始输入只构造一次。显式排序时只移除与顺序无关的聚合排序，不丢弃可失败或易变排序键的求值。

`GlobalRankSpec`/O33 明确 Local、Count、Prefix、Apply 四阶段。先按完整排序键建立 Range 顺序，Local 用原生窗口产生局部行号、排名、dense rank 与 peer 结束编号；Count 与 Apply 引用同一物化，Prefix 只汇总分区行数/组数。没有 ORDER BY 时按既有分区序列编号，并保持无序行袋语义。每阶段冻结函数、常量、类型与来源，Worker 重证固定模板，执行计划核对完整摘要、相同数据和排序域；不修改普通 Window 的完整域校验。格式47/48 与 Task58/59 隔离新能力。窗口本身不声明全局结果排序。

LAG/LEAD 可将全局编号偏移后通过分布式等值 Left Join 查找目标行，保留动态/NULL 偏移及默认值规则。FIRST/LAST/NTH_VALUE 复用同一查找机制：常量 ROWS/GROUPS 位置帧及当前 peer RANGE 按帧边界和排除规则形成子区间，再定位首、末或第 N 个位置。偏移累计/后缀也在既有状态扫描后按目标坐标查找，空帧使用原生聚合空输入结果。动态 NTILE 在同源编号、计数及原生参数校验后应用既有商/余数公式；精确资格和上游差异归[窗口工作项](../work-items/native-global-window.md#坐标帧偏移扫描与动态桶数)。不改变普通 Window 的完整域要求。有界 ROWS/GROUPS（含已证明完整消费域内的动态偏移）与有界值偏移 RANGE 通过完整逻辑 owner 分区及边界重叠输入执行；累计/后缀可合并聚合使用原生状态 Window、每 owner 状态摘要和按位置/peer 回接。状态 Window 为格式49/Task60，重绑证明原生状态类型与回调，不改变一般 Window 的完整输入要求。会话代理身份不占用单片段 wire 输入预算；编码后的每片段最多128输入限制保持不变。动态 seed 切片沿用同一物化源，原生参数与输出编号边界见生成器工作项。

源码依据、差异与验证范围见[全局窗口工作项](../work-items/native-global-window.md)。动态有界偏移和值域重叠的资格见[对应机制](../work-items/native-global-window.md#动态有界帧与值域重叠)；无界值偏移 RANGE 和动态坐标沿[目标定位与执行族拆分](../work-items/native-global-window.md#无界偏移与混合调用)接入；未证明的函数/求值形态仍走原路径；这不是任意 Window 的分布式实现。

子查询的闭合边界只拥有其 MARK/SINGLE/Delim、NULL 与多行错误语义。普通下游聚合、窗口、DISTINCT 和集合操作若自身不含 scalar FIRST/基数错误守卫，沿完整已物化子查询输出继续分布式规划，不因后代存在子查询而收进同一闭合区域。原有有限需求、私有聚合状态、收尾和 CTE 所有权门禁仍先行生效。固定 Spark v4.0.1 `subquery.scala::RewriteCorrelatedScalarSubquery` 对 Aggregate 保留外层聚合并在 child 构造 Left Join；本项目继续使用 DuckDB 去关联和既有原生闭合子树，只缩小不必要的闭合包围范围，不实现通用跨 Task Apply。实际对照 `SubquerySuite.scala` 的非聚合相关 scalar、空/单行和聚合 IN 操作数用例；未运行上游套件。

### 有限 Limit、Offset 与中间排序

常量有限 Limit 在求值域校验之后选择 `Limit(LocalCandidate, N+offset, offset=0)`，随后由原 `Limit(GlobalFinal, N, offset)` 完整消费候选。N 必须大于零，N+offset 必须在有符号 64 位范围内；零上限、动态/百分比、已裁剪扫描 offset、未证明求值域不套用此分解。局部候选不保证全局行数；PhysicalPlan 校验其唯一消费路径只允许 Gather/其后必要 Sort，并要求最终 Limit 的 N+offset、全部键身份、方向、NULL 与比较域完全相同。OFFSET 只在最终截断执行一次。无 ORDER BY 时保留 SQL 未指定选行顺序的 bag 语义，不要求与单机任意选行结果逐行相同。

中间 Sort 复用既有分区 Bounds/全局 Bounds/Route 和桶内完整排序，采用相同类型、来源、Bounds 身份与桶覆盖证明。排序后的 Project/Filter 逐分区重建其全部所需键，并按真实 ValueId 保留布局；不会因为有 input_order 就自动把原始数据集中。有限的排序消费先在每桶保留 N+offset 行，再集中候选、按原完整排序截断。可能失败或易变的有限求值区域仍先走 ClosedEvaluation；本机制不把这些表达式提前到原始输入的所有分区。

新增格式39/Task49 与带无损 codec 的格式40/Task50，只承接明确选择的局部有序程序或局部 Limit。Worker 从实际树复核唯一固定来源、单子链、Project/Filter/Sort 与最多一次常量局部 Limit（offset=0），拒绝聚合、Join、Window、子查询及其他全局算子；旧格式的 Single 域校验保持。源、输出、计算类型与 codec 身份仍独立核对，编译器冻结 Spec 保护界限与字段。没有新增 DuckDB 内核算子、调度权威或恢复状态；失败仍沿已有 Task Attempt 重试及选中输出路径处理。

实际阅读 Spark **v4.0.1** `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala` 的 CollectLimitExec、LocalLimitExec、GlobalLimitExec，`SortExec.scala` 的 OrderedDistribution 和 outputPartitioning，及 `SortSuite.scala` 的排序后 Limit、全 NULL、多键与十进制用例。DuckDB **v2.0.0**（固定包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）实际阅读 `src/optimizer/limit_pushdown.cpp`、`src/execution/operator/helper/physical_limit.cpp`、`test/optimizer/limit_pushdown.test`：采用局部候选/最终 offset 分工、原生局部截断、offset 前 volatile 的保守位置及现有分布准备。cspark 的现行采样边界见下文 Range 合同，不迁入 Spark 的 RDD/JVM；Spark SQL 的 OFFSET-only 仍采用 AllTuples；cspark 的计数前缀适配见下节。未运行上游套件，未审计其完整 spill/恢复；本项目验证以交付的具名场景为准。

普通 `Limit` 与 `TopN` 的常量 `LIMIT + OFFSET` 上限为 `INT64_MAX`。组合超出上限时物理规划返回能力错误，Stage 不会生成。

### OFFSET-only 的分区计数前缀

常量无界 Offset 在既有求值域证明之后建立 Count、Prefix、Apply 节点。Draft 校验阶段和共享来源，公共物理准备为 Prefix 插入计数 Gather、为 Apply 插入跳过量 Broadcast，再严格校验两条 Exchange 边。Count 和 Apply 引用完全相同的物化生产输出，不重新执行上游表达式，也不重新解析来源。每个分区输出一行 `(partition_id, count)`，空分区输出 count=0。前缀按原分区编号计算，局部跳过量为 `max(global_offset - sum(previous_counts), 0)`；SUM 使用 DuckDB HUGEINT，截断到非负且不超过原 offset 后才转 BIGINT。集中处理的只有每分区两列计数元数据。

物理计划、RDD 和执行计划独立校验 Count/Prefix/Apply 的角色、常量、来源 Schema、完整分区域和逐分区同一生产坐标。重复或缺失计数、替换生产者、部分文件范围读取及分区身份重映射均拒绝。三个阶段保留物化边界，不嵌入原生执行 region，也不新增输出选择或恢复权威；选中输出失效仍沿已有 DAG 依赖使计数和消费失效。

无 ORDER BY 时以分区编号定义一种合法选行顺序，保留重复行的袋语义。有 ORDER BY 时，Apply 自己按全部解码后的计算键排序，并要求其输入来自具有相同完整键、方向、NULL 顺序和比较类型的 RangeSort；排序键的输入下标与裁列后输出下标由独立字段来源证明关联，按桶编号计算前缀。未证明该顺序或尚未消除的求值闭合区域保持原完整域。该边界不把文件读取顺序当作排序证明。

Task 53/54 的协议及原生树证明见[Task 协议](../reference/protocols/task.md#分布式-offset-only)。固定 Spark v4.0.1 的 ZippedWithIndexRDD 计数前缀、SQL GlobalLimitExec 的差异与 DuckDB v2.0.0 原生 Limit 源码对照见[源码适配说明](../work-items/native-offset-prefix.md)。未迁入 Spark JVM/RDD 依赖，也未新增 DuckDB 内核算子。

### 闭合子查询的外层分区域执行

`ClosedSubquerySpec.stream_port` 选择唯一外层物化输入。Draft PP 校验该端口为 `PerPartition`，其余端口逐一声明为 `ReplicatedBuild`。Prepared PP 据此满足完整复制要求。RDD 使用已校验的消费域标记复制读，并继承外层分区域。EP 沿 RDD 读取映射生成 Task，片段校验复核外层和 build 端口。输出不凭此获得 Hash 或排序保证。无输入的 `independent_evaluation` 仍只求值一次，不能与 stream_port 同时出现。

资格来自实际原生树：仅穿过 Project/Filter，在保留外层行域的 Comparison/Any/Cross 或 Delim Join 下选择外层输入；Delim 按 `delim_flipped` 与 Join 类型核对哪侧可以承接输出，不能复制产生未匹配 build 行。重建后的外层必须只有一个 row-local 来源，且该来源在整个闭合图恰好出现一次；其余全部来源必须恰好对应声明的完整 build 端口。原生 DelimGet 的作用域、列数和类型继续由现有原生校验重证。外层全局聚合、窗口、排序、Limit 或 CTE owner 不能被当成 row-local 壳放行。

MARK 保留完整 build 的 NULL/空集状态，SINGLE 和 Scalar 保留多行错误，Delim 在每个任务内缓存本分区外层行并建立去重相关域。相同相关键跨分区时可重复计算，因此原生区域要求确定性；普通易变函数及仅在单个 DuckDB query/transaction 内稳定的函数不取得跨任务资格，已在规划端折叠为常量的值不受影响。唯一异常是固定 DuckDB 的标量基数 error guard：必须同时匹配当前 DuckDB 上下文系统目录中的内置 `error(VARCHAR)` 重载定义身份与固定原生错误常量，且 guard 原样保留，不把它当作可提前执行的普通表达式。该判断识别固定内核 guard，不匹配业务 SQL、表名或列名。 DuckDB v2.0.0 的 `BindBuiltinScalarFunction` 从系统目录选取重载，`BoundScalarFunction::GetDefinition` 保留绑定定义。规划与片段恢复均按各自的 DuckDB 上下文核对。

非关联标量子查询可在 LP→PP 时缩小为原生基数检查域：仅识别固定 DuckDB 的 `CASE count_star()>1 THEN error ELSE first END` 完整结构（字段绑定、常量、原生 error 身份、FIRST/COUNT 签名均核对），检查体仍是既有 ClosedSubquery；它须处于原生 Join 的右侧 build 输入。普通祖先沿原有 Join/Aggregate 路径降低，输出须具备合法物化类型。子查询输入仍限纯来源及 Filter/Project；Limit、Union、CTE owner、关联/Delim/Mark/Single、用户 CASE、易变及只在 query/transaction 内稳定的函数不获得该资格。`closed-input-pushdown=off` 关闭该选择及原有安全输入前置。

可失败表达式由其原生 Project/Filter/Join 拥有，不能当作整棵查询必须完整执行的理由，也不移动成提前计算的输入。确定完整消费的输出保持原算子；消费未知或可能被跳过时，从该算子到其确定完整消费者之间记录 `NativeEvaluationDependency`。该约束属于 PP 编译证据，clone、策略替换和 Exchange 准备均保留。现有 region 编译器必须证明路径处于同一窄依赖内联原生树；在原子多输出合并前检查，不能以最终 Task 编号相同代替。不能满足时抛出专用规划拒绝，入口仅关闭这项可选标量边界候选后重新规划；其他规划、编码和运行错误不触发此回退。可失败连接键不取得提前 Shuffle 路由资格。约束不进入 Task 或线上协议，不新增执行阶段种类；多 Join 内联区域仍遵循现有 AQE 模板准入，不拆开内部求值路径。

本项实际核对 Spark **v4.0.1** `execution/subquery.scala::PlanSubqueries/ScalarSubquery.updateResult`（独立子查询及 0/1/多行检查）、`SubquerySuite` 的基数和 NULL 场景，以及 `HashJoin::innerJoin` 的匹配后条件求值和 `JoinSuite` 的附加条件场景；DuckDB **v2.0.0** 固定归档的 `planner/binder/query_node/plan_subquery.cpp::PlanUncorrelatedSubquery`（FIRST/COUNT/CASE 和右侧标量输入）、`execution/operator/join/physical_join.cpp::BuildJoinPipelines`、`parallel/meta_pipeline.cpp::CreateChildMetaPipeline`（build 完成依赖）及 `test/sql/subquery/scalar/test_scalar_subquery.test`；另核对 `physical_hash_join.cpp::GetOperatorState` 的比较侧表达式求值和 `test_throwing_filter_pushdown.test` 的已过滤坏值/有限读取反例。采用局部语义边界及原生 build 依赖，适配既有 C++ PP/Exchange；不照搬 Spark Driver 收集、两行截断或字面量替换，未运行上游套件。本地验证入口为 `native_physical_boundaries/joins/errors` 的标量边界资格和双 Worker 对照；性能以单查询实测为准。

去相关后的 SUM 等可能只剩普通 Left Join、共享 CTE 和聚合的 sensitive finalize 区域，不再有 MARK/SINGLE 标记。完全消费的这类闭合区域可使用同一外层归属证明；原有 aggregate-demand 家族证明仍检查，敏感聚合和所有激活消费者继续留在同一个原生任务体中，不能把可失败 finalize 提前物化。有限消费中的 scalar/Delim guard 则连同原始 Limit/共享消费者留在一个 `ClosedEvaluation` 内：完整闭合与固定 guard 证明通过才接纳，不将这种区域强拆为分区计算，也不改变 guard 的原生求值位置。

独立片段格式37/Task47及带 codec 的38/Task48复用 MapPipeline 的一 probe、多完整 build 端口布局；不使用格式22的窄 Join 资格或其 map-join 内核 lowering。Worker 对真实树重做闭合资格、可重复性、输入来源和角色证明，重新核对全部功能标志、精确字段与 codec 类型；旧格式15保留完整 Single，旧格式22保留普通窄 Join 门禁，旧 Worker 不接纳新格式。

实际阅读 Spark **v4.0.1** [DecorrelateInnerQuery](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala) 的 domain 与 NULL-safe 键、[RewriteCorrelatedScalarSubquery/RewritePredicateSubquery](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala) 的 LeftSingle、COUNT 空集及 null-aware NOT IN，以及 `BroadcastNestedLoopJoinExec::outerJoin/existenceJoin` 和 `SubquerySuite` 的多行错误、NULL/空子查询及 COUNT bug 场景。DuckDB **v2.0.0** 固定源码归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：实际阅读 `flatten_dependent_join.cpp`、`plan_delim_join.cpp`、左右 `physical_*_delim_join.cpp` 的缓存/去重/sink/finalize/reset、`join_hashtable.cpp::NextMarkJoin/NextSingleJoin`、`generic/error.cpp`，以及 `constant_mark_join.test`、`test_scalar_subquery.test`、`test_correlated_subquery.test`、`test_correlated_side_effects.test`、`joins_with_correlated_subqueries.test`。采用完整 build、外层输出归属和原生 NULL/COUNT/基数语义；保留 C++ master/Worker 与原有失败发布、取消和 Attempt 选择。与 Spark 全局 domain 去重不同，这里在任务内保留 DuckDB 相关域，相同键可能重复计算；未迁移全局去相关优化器、JVM、跨 Task Apply 或新的恢复状态，未运行上游套件。

验证入口 `pg_distributed_subqueries` 同时核对完整结果、三个结果任务及双 Worker 的实际发布记录；具体运行结果以交付报告为准，不构成性能或物理多机结论。

### Join 计算等值键

必需键物化也处理普通 comparison Join：从现有原生条件中选择一个普通等值或 `IS NOT DISTINCT FROM` 等值键，要求两侧类型（含 collation）相同、具有现有 Hash 合同，且各表达式只引用对应输入、非易变、不含子查询。通常仍要求固定内核证明 `CanThrow()==false`；普通 Inner comparison Join 的原右侧 build 键在额外通过 `IsConsistent()` 后例外：固定 DuckDB HashJoin 在 probe 前完整计算右侧键，故允许保留可抛错表达式在其原右侧输入域物化。左侧 probe 键仍必须不可抛错，避免空 build 原本跳过的键被提前计算；其他 Join 族暂不扩大这项资格。计算表达式进入对应子输入的投影，Join 与 Exchange 消费同一类型化中间列；原完整条件、残余比较和 Join 类型保留，输出投影隐藏内部键。此步骤独立于可选优化开关，不新增 Task 格式、不放宽片段字段或分区校验。

原 build 键的放行不是抹去异常：原表达式及其 `CanThrow` 属性保留，错误由 DuckDB 正常抛出；原输入子树的 Filter/Limit 位置不变，有限消费域仍经现有求值域闭合处理。probe 侧可抛错 CAST/算术、易变或跨作用域键，以及尚未证明的 Join 类型继续保留保守路径。没有可提取等值键的 OR 条件不由此获得 Hash 能力。自动策略仍可选择广播或复用已有 Exchange；测试应验证合法分布及结果，不能固定要求两个 Hash Exchange。

源码依据为固定 DuckDB v2.0.0 `plan_comparison_join.cpp`、`physical_hash_join.cpp` 的左右表达式执行器，以及 `Expression::CanThrow`、`BoundFunctionExpression::CanThrow`、`BoundCastExpression::CastCanThrow`；核对 `test_complex_join_expr.test` 和 `iejoin/predicate_expressions.test` 的计算条件、残余条件及 Outer Join。分布式部分对照固定 Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）[ExtractEquiJoinKeys](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/planning/patterns.scala)、[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 和 [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala) 的计算键与残余条件。采用单侧等值键提取和按表达式值分区，保留 DuckDB 原生 NULL 安全比较，不迁入 Spark 的 NULL 键改写或 JVM 执行；采用固定 DuckDB v2.0.0（官方 tag 指向 `d54cbbe3df17e8e5ce68312f483b4155836112aa`）`PhysicalJoin::BuildJoinPipelines` 的 RHS build 依赖、`HashJoinLocalSinkState` 的 RHS 表达式执行器和 `PhysicalHashJoin::ExecuteInternal` 的空 build/probe 跳过边界；这项资格仅限普通 Inner 原 build 侧，不照搬 Spark 的双侧 Shuffle 提前求值。未运行上游测试。项目新增边界入口为 `native_expression_join_keys`；已有验证入口为 `pg_resident --case computed-join` 与 `native_physical_boundaries` 的键物化/编码合同。

### TopN 的局部候选与最终选择

`distributed-topn` 默认开启：对已绑定为有限 LogicalTopN 的节点，在原输入分区先取 `N + offset` 个候选，再经显式 Gather 交给原 TopN，最终取 N 并应用 offset。LocalCandidate 的 offset 严格为零，排序为分区内；GlobalFinal 保留原完整排序键、方向、NULL 顺序和最终输入域。候选和原输入相同列布局，隐藏排序键在最终裁列前保留。局部候选与唯一 Gather/Global 的配对属于 Planner 选定的 TopN 拓扑。即使候选输出已证明是 Single，EP 仍要求这条 Gather 边和唯一完整的 Global 消费者。普通有限 Limit 的 GlobalFinal 则声明 Single 和所需排序，由公共物理准备按实际属性补齐。

计算规格冻结后，编码同时核对请求的角色、limit/offset、排序位置和方向；Worker 从真实树再次推导合同。全图继续要求唯一 Gather、唯一 Global 消费者、相同 Schema/keys、`local.limit = global.limit + global.offset` 及全部生产者块覆盖。所有数量均先核对 INT64 界限与加法；空/零 limit、没有 LIMIT 的排序、动态或尚未消费的扫描剪枝 offset 不借此取得候选资格。关闭本规则保留原完整 GlobalTopN 的分布要求。分区确定后，若沿实际输入链证明它会 Gather 多个生产分区的源记录，Stage 生成前拒绝。局部候选和真实单生产分区仍可执行。关闭内核 `top-n` 时，实际 Sort/Limit 沿各自的准入路径。输出顺序只由所选排序键定义，不额外承诺相同键行的稳定顺序。

内部宽值或聚合状态载荷继续使用现有 codec，不按信封字节排序；排序键须携带完整的 decoded_type 证明；仅 HUGEINT/UHUGEINT 私有键可在还原整数后排序，AggregateState 和其他私有类型仍拒绝。字段映射、复用、冻结计算和片段输入同时核对该证明，编码端再与冻结计算类型核对，不按自由文本类型名授权。局部 codec TopN 使用独立格式32/Task42：只允许单来源 RowLocal 输入、固定身份的等宽直接列/pack 输出投影、零 offset 和真实有限 TopN，拒绝重排/丢列/任意输出计算；普通局部及全局 TopN 保持格式5原有边界。WITH TIES 保留现有排名和 peers 路径，不能用固定 N 个候选截断并列；有限消费与可失败投影仍沿既有需求闭合证明，不将未证明的闭合域强拆成局部任务。

有限消费的载荷后置在原生绑定完成后、DuckDB优化前先执行，并在优化后保留既有准备检查。原先只在优化后处理相邻投影：关闭内核 `top-n` 时，排序键压缩在 `Order` 两侧插入窄整数压缩/还原投影，下层CASE载荷被中间投影遮住，导致未被最终LIMIT选中的行也执行字符串转整数并报错。现在复用同一键依赖/载荷拆分，将非键载荷留在完整排序和最终LIMIT/OFFSET之后；仍在同一Binder身份分配域内核验计划，不新增Stage种类、协议或本地计算内核。可失败排序键及选中行的载荷错误继续传播，易变表达式、相关引用和子查询保留既有保守条件。

本次实际核对固定 DuckDB **v2.0.0** `CompressedMaterialization::CompressOrder/CreateProjections` 的键压缩投影、`LimitPushdown::CanOptimize/Optimize` 及 `test/optimizer/limit_pushdown.test` 的投影转置、递归LIMIT/OFFSET与易变序列边界，另核对 Spark **v4.0.1** `TakeOrderedAndProjectExec` 在最终选择/offset后执行载荷投影的顺序。采用同一行域内后置投影和键先求值约束；项目把PG有限消费语义的必要准备放在可选优化之前，不依赖上游小LIMIT优化阈值或关闭键压缩。未运行上游测试。`pg_distributed_topn` 在分布TopN开/关及内核TopN关闭的两路组合上覆盖直接/嵌套/计算隐藏键、多载荷、倒序、空输入、零LIMIT、OFFSET与应报错行；不把本修复等同于深OFFSET候选规模优化。

<a id="with-ties-range-field-identity"></a>
Range排序的保留键以首个输出ValueId出现位置建立证明；同值的业务列和隐藏键可能有不同的原生ColumnBinding。构建时先沿该输出位置的原始绑定选取输入列，再让采样/路由、分桶内排序及保留输出证明使用同一列。GlobalRank固定阶段也从已映射的选中排序规格生成原生键合同，不能把映射前的列位置带入模板。只归一化已有ValueId证明相同的别名，不按字段名、类型或运行值相等合并列；方向、NULL顺序、完整行袋及WITH TIES peers不变。接收端继续逐一核对真实输入字段，不能以“相同类型/相同值”放宽伪造输出键的拒绝。`pg_distributed_topn` 覆盖重复别名、多键、NULL/倒序、OFFSET与空域的WITH TIES，参考查询独立使用row_number/rank；`native_physical_ordering` 对重复别名OFFSET执行真实交接，并保留将输出键改指另一列的拒绝断言。

实际核对固定DuckDB **v2.0.0** `LogicalOrder::GetColumnBindings/ResolveTypes`、`LogicalOperatorDeepCopy::DeepCopy` 和 `ColumnBindingReplacer` 的绑定与投影映射，以及 `test/sql/order/test_order_by.test` 的隐藏键、多键、输出序号与OFFSET。采用原生绑定作为字段来源依据，项目只在自己的ValueId/列槽到原生片段交接处统一同值别名位置，不改内核排序、排名或Range算法。未运行上游测试。

<a id="mixed-decimal-join-range-proof"></a>

### 混精度 DECIMAL Join 的精确范围证明

固定来源的 DECIMAL 列经直接引用或不含可失败、易变和副作用表达式的透传投影及过滤进入普通 INNER 等值 Join 时，规划器可用覆盖输入全部文件、行组和非 NULL 值的精确范围证明 CAST 安全，包括降低 scale 时的舍入。Parquet footer 的范围保留完整 38 位逻辑类型和有符号端点，依旧要求两端精确并遵循现有采集预算。[统计契约](../reference/optimizer-statistics.md)说明证据边界。

Master 用固定 DuckDB 的 CAST 检验两个端点，成功后在 Hash 分区前物化原 CAST。对 `DECIMAL(38,0) → DECIMAL(38,10)`，两个端点须严格落在 `(-10^28, 10^28)`。Worker 仍执行原有检查，范围缺失、不完整或超界时保持原求值路径，包括溢出报错和空构建侧跳过探测键转换。

固定来源 DATE 直接列和其普通分组的原生 `MIN/MAX(DATE)` 可把精确日期范围用于 `DATE → TIMESTAMP` Join 键证明。允许透传投影、安全过滤及 DuckDB 自己标记的统计感知整数压缩 CAST。聚合输入必须是直接 DATE 列，聚合层只含可验证的原生 DATE 极值。非 NULL 极值取自输入，有限 DATE 到午夜 TIMESTAMP 在可表示区间内单调。Master 用原生 CAST 验证两个端点，Worker 保留原 CAST。统计缺失、全 NULL 来源无可用端点或端点越界时，保留原来的 Join 求值路径。

上游核对固定 DuckDB 2.0.0 的 `minmax.cpp` 及 `minmax_export_state.test`、`TryCast::Operation(date_t, timestamp_t&)`、`Timestamp::TryFromDatetime` 和 `CMHelper::CreateDefaultStatsAwareCast`。沿用 NULL、溢出和整数压缩的内核语义，范围证明及 Hash 路由由 cspark 在 Master 完成。

普通分组的单个原生 `SUM(DECIMAL)` 在精确范围与全文件行数均可用时，可证明 Join 键 CAST。伴随聚合限于直接 DECIMAL 列的原生 `MIN/MAX` 和保留单个直接列参数的原生 `COUNT`。被 DuckDB 改写成无参 `count_star` 的调用沿用原路径。有 COUNT 时还须证明整个来源行数不超过 BIGINT 容量。逐个固定文件计入全部出现次数并核对来源总数。用未缩放端点向零扩展后乘以总行数，为任意组和任意先后顺序的部分累加保留上下界。乘法前检查 `DECIMAL(38,s)` 容量，窄 Decimal 输入另采用更保守的 BIGINT 容量，再用 DuckDB 原生 CAST 验证结果端点。证据不足时保留原生聚合及 Join 求值域，区分 SUM 溢出和键 CAST 溢出。

上游核对固定 DuckDB 2.0.0 的 `extension/core_functions/aggregate/distributive/sum.cpp` 中 `BindDecimalSum`、`DecimalSumOperation::Finalize`、`SumPropagateStats` 及 `test_sum_decimal_overflow.test`。沿用上游用端点和最大行数限制 SUM 的思路，cspark 只使用固定 Parquet 行数元信息与整袋精确范围来决定是否允许提前物化。局部累加、合并、错误和结果 CAST 仍用原生内核。

同一范围证明也可用于 `FULL JOIN` 的单个或多个普通等值条件。新增 Hash 路径前，所有可能抛错的比较操作数都须在各自输入上证明安全。等值键用于分区，非等值比较留在原生 Join 内求值。各 Task 的原生 FULL Join 保留重复、NULL 与未匹配行。缺乏证据时保留既有合法分区路径；若无法选出合法分布式计划，Master 报 `FULL JOIN has no safe distributed plan`。此规则针对物理计划能力，已准入的分布式计划可以只有一个实际 Task。显式请求右广播时沿用既有准入。

上游核对 DuckDB 2.0.0 的 `PhysicalHashJoin::ExecuteInternal`、`ConstructEmptyJoinResult`、`ScanFullOuter` 及 `test_full_outer_join.test`。空构建侧直接补 NULL，局部执行沿内核原语。cspark 复用现有共分区 FULL Hash 路径，不增加执行阶段或协议。

降低 scale 时，沿用 DuckDB 2.0.0 `decimal_cast.cpp` 中 `DecimalScaleDownOperator` 和 `CanScaleDownDecimal` 的原生舍入及越界检查。可转换区间连续，Master 检验精确上下界，Worker 保留原 CAST。COUNT 的 BIGINT 累计边界对应 `count.cpp` 的 `BaseCountFunction` 和 `CountFunctionBase`。

**剩余范围。** 其他派生值、未准入的伴随聚合和复杂 Join 的求值域仍需单独证明。缺乏证明时，探测侧的可失败转换留在 Join 内求值。

### Stage 生成前的单任务检查

SQL 编译在物理属性准备之后、分区与 Stage 生成之前检查具体节点及封闭区域的原生计算体。普通 `SingleJoin`、缺少 Hash 分区合同的 DISTINCT、DISTINCT ON、INTERSECT/EXCEPT 和有分区键的 Window 均报 `physical_capability_unavailable`。同一检查拒绝在单任务封闭域中处理非标量输入的普通 Join、GROUP BY、DISTINCT、INTERSECT/EXCEPT 或有分区键的 Window。完整原生域才能保留窄 CAST 的求值顺序时，若该域包含上述计算，查询在规划阶段被拒绝。已消去的表达式（例如 `LIMIT 0`）仍无需执行。

空输入、全局归约收尾、结果收集以及范围边界、排名和 OFFSET 的控制状态可以使用单任务。Gather 也用于已有广播合同。Hash 路由合同只需生成一个物理桶时仍可执行，因此校验不读取 Task 数及计划文本。

分区推导后，SQL 编译检查原生 GroupingSets 后备节点的直接 Gather 输入、受支持的单输入上游链中的原始行 Gather，以及直接上游闭合窗口前对多分区源数据的 Gather。该检查独立于可选展开规则，具体边界见[分布式 GroupingSets](../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。 同一分区校验入口还检查有限消费的全局窗口后备。原生规划会话提供消费域及闭合体的语义证据。闭合窗口沿绑定的 CTE 找到实际读取的端口，再由 Prepared PP 和 RDD 核对 Gather、共享 CTE 的生产者和实际分区。两类证据共同确定是否在 Stage 生成前拒绝，见[有限消费窗口的物理校验](../work-items/native-global-window.md#有限消费窗口的物理校验)。

普通全局算子和闭合窗口共用源分区证明。物化 CTE 的 `SharedRead` 和 `SharedBoundary` 沿原生产分区转发，校验可穿过它们追溯 Gather 和源输入。局部候选、聚合及其他改变输入行域的算子不提供原始行证明。

完整全局 Sort 复用同一分区校验入口。对于扫描、局部计算、共享 CTE 和 UNION ALL 组成的原始行输入，若在已识别的单输入链中发现 Gather 正把多个实际生产分区集中到一个完整排序域，Stage 生成前报能力错误。目标桶数为 1 本身不证明源是单分区。实际单生产分区仍可排序，Range 的样本 Gather 继续服务于边界计算。

全局 `TopN(GlobalFinal)` 也复用此来源和实际分区证明。只在已识别的 Gather 会集中多分区源记录时拒绝，局部 `N+offset` 候选仍在各分区生产并在全局阶段汇总。本地排序、最终 offset 和载荷求值位置沿既有合同执行。固定 Spark v4.0.1 的 [TakeOrderedAndProjectExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 与 Doris 3.0.3-rc01 的 [LogicalTopNToPhysicalTopN](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalTopNToPhysicalTopN.java) 区分分区内候选和全局选择，Doris 也提供直接 Gather 候选。此处的拒绝是 cspark 的后备准入策略。

普通无分区键的 `Window` 复用同一分区校验。分布式分解未被选择时，已证明的多生产分区原始行 Gather 在 Stage 前报能力错误。真实单生产分区可执行完整窗口，Range 路径的采样和控制状态按原合同汇总。有限消费窗口原有的专用检查及诊断继续适用。

无分组键的 `CompleteAggregate` 复用同一分区校验。沿已识别的单输入链证明 Gather 将多个实际生产分区的源记录送入完整聚合时，Stage 生成前报能力错误。关闭 `state_aggregates` 仍停止显式状态拆分，命中此门禁的查询返回能力错误。真实单生产分区、空输入及 `FinalAggregate` 的部分状态汇总按原合同执行。此校验使用现有物理节点、分区及载荷证明。

固定 Spark v4.0.1 的 [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala#L126) 和 Doris 3.0.3-rc01 的 [AggregateStrategies.twoPhaseAggregateWithoutDistinct](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/AggregateStrategies.java#L1250) 分别以局部聚合缓冲区供最终聚合消费。cspark 保留现有 DuckDB 状态生成和合并，此处新增的是完整输入后备的准入检查。另核对 Spark [DataFrameAggregateSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameAggregateSuite.scala#L870) 的空输入 COUNT 断言，未运行上游测试。

关闭状态拆分时，`global_aggregate_finalize` 的单路原生闭合后备也执行此校验。原生会话从实际无分组聚合的输入沿投影和过滤找到扫描代理，再通过已冻结的区域输入映射定位 Prepared PP 上同一端口。只有该端口已证明经 Gather 读取多生产分区的源记录时才拒绝。共享 CTE 等复杂聚合输入需要另外的来源证明。校验读取原生树和物理分区，保留 LIMIT/OFFSET 与最终 CAST 的原有位置。

仍需核查的完整输入路径包括其他上游已变成 Single 的 GroupingSets 后备、超出原始行来源证明的普通全局 Window 及其他闭合窗口、超出上述来源证明的全局 Sort，以及其他全局聚合闭合区域和超出上述来源证明的输入。它们可能消费原始记录，不能仅凭其输出形状归为全局收尾。封闭域的标量豁免当前只依赖显式标量算子和常量 Limit，不沿 CTE 或物理输入代理追踪基数。

<a id="topn-offset-amplification"></a>
#### 大 OFFSET 候选规模

分类：算法候选规模的条件风险；状态：真实计算交接下已补证，替代执行图待决策（L3，接收人待分配，未派单）。主 owner 为本节。此项未关闭，未修改生产选型、默认值或执行算法。

每分区最多保留 `N + offset` 行再 Gather；足够大的 P 个输入分区可产生 `P × (N + offset)` 候选，受实际输入行数上限约束。全局 OFFSET 只能应用一次，不能直接把局部保留缩成N或让各分区先跳offset。例如3个分区按 `id % 3` 分布全局0..2999，各自先跳100行会从id=300附近开始，无法得到全局 OFFSET 100 要求的100..104。现有行为符合两阶段TopN合同，不将候选放大直接列为错算。

`topn_offset_cost` 固定3000行、BIGINT唯一排序键和128字符payload，在两个同进程真实 WorkerServer、真实编译/Stage/Shuffle/结果交接上运行。输入分区为1/3/6，LIMIT固定5，OFFSET为0/100/1000/4000/10000，分别检查 DistributedTopN 开关两路，共30种条件。已证明汇集多分区源行的后备检查规划拒绝；可执行的结果对照固定DuckDB直接查询，并用独立的ID顺序及切片算术检查offset只应用一次。启用且选中局部TopN的条件要求候选数等于各输入分区的 `min(分区行数,N+offset)` 之和；可执行且未产生局部候选的条件标为 NA。

在3分区、OFFSET为0/100/1000时，选中候选实际为15/315/3000行，而最终都返回5行；对应 `stored_bytes` 约3.4/16.9/136.9KB。6分区的候选为30/630/3000行。OFFSET 4000超过输入总数时返回0行，局部TopN仍可物化全部3000行。此处字节是选中候选编码大小，不是网络传输总量、磁盘峰值或最终端内存；同Worker借读、压缩和元信息开销仍各自存在。数据生成、编译、注册宿主构造及参考查询/结果校验不在记录的execute耗时内；各条件只执行一次，不用墙钟样本推导稳定性能或SQL回退。未测试真实深分页业务规模、跨进程/物理多机或最终端资源峰值。

实际读取 Spark **v4.0.1** `limit.scala::TakeOrderedAndProjectExec.doExecute/executeCollect`：局部takeOrdered、SinglePartition汇集、最终takeOrdered后丢弃offset；Spark的limit在该节点已包含offset，本项目显式相加。读取 `TakeOrderedAndProjectSuite` 的空输入、多分区、投影及非确定投影比较。固定 DuckDB **v2.0.0** 的 `topn_optimizer.cpp::TopN::CanOptimize`、`physical_top_n.cpp::TopNHeap` 构造/Combine，以及 `test_top_n.test`、`test_top_n_nulls_first.test` 的OFFSET与越界/NULL排序：堆容量包含limit+offset，较大slice可由固定内核选择全排序。这些是当前候选策略的依据，不证明其在所有深分页负载下最优；未执行上游套件。

最小优化候选（尚未批准或实现）：仅对已支持全局Range排序及常量LIMIT/OFFSET的计划，先作为显式对照复用 RangeSort 与既有 Count/Prefix/Apply 分区前缀切片，再接有界LIMIT，使最终Gather不必消费每个分区的完整深offset前缀；不引入新的本地计算内核或逐行编码。`physical_offset.inc` 当前只为OFFSET-only选择该前缀链，`build_distributed_limit` 仍保留局部N+offset候选；关闭DistributedTopN不等于已支持此替代方案。该候选会增加排序/元信息阶段和可能的全量Range Shuffle，未证明总成本更低，必须保留全局顺序、完整输入域、取消/失败重算及开关关闭时的合法路径。

下一步需先确认是否开展上述替代执行图的对照实现，以及实际深分页规模与希望降低的资源边界，再讨论准入策略；不能依据3000行样本制定默认阈值，也不能使用估计行数跳过语义要求的数据。没有新业务证据或明确实施授权时，不重复自动选取本项。项目现有 `pg_distributed_topn`、`native_physical_ordering` 和codec/Task伪造拒绝测试保留；本次补证不代替完整排序/失败边界验证。

### 分区窗口的完整组分布

普通窗口在固定内核分布分析可证明任一物化 PARTITION BY 键具有现有标量 Hash 合同时，选择 `WindowSpec.hash/buckets`。输入域为 CoPartitioned，必要准备建立选定键的 Hash Exchange；按完整复合键相等的行一定同桶，桶内仍比较全部分区表达式，不能把选定路由键冒充完整窗口分组。无分区键或无可证明 Hash 键的窗口保留已有 Single 合同，不以 Single 假称已分布式执行。

有分区键时，任务内排序属于固定 DuckDB `PhysicalWindow`：其 `WindowGlobalSinkState` 以完整 partition/order 调用 `SortStrategy::Factory`，帧、peers、NULL 顺序和 exclusion 保持冻结 LP。master 不再为这一路径额外物化全局/独立排序阶段，也不宣称窗口输出有顺序或可复用的 Hash lineage。无分区窗口保留现有完整输入与排序准备。不同窗口规格继续沿既有拆链和输出槽恢复逐个执行；不同分组需要新的分布证明，不能按前一窗口的任意输出布局省略交换。

Stage 请求明确携带选定路由键，编码同时核验不可变 Window 规格及请求键，重新从实际原生树得到既有 `HashWindow` scope 和来源槽；字段/类型/帧/桶数修改不能通过只改元数据放行。普通边界沿用既有 HashWindow 能力；含内部值 codec 的窗口使用[格式29/Task39](../reference/protocols/task.md#格式29分区窗口与内部值-codectask39)和独立兼容门禁，Worker 恢复流程不变。全图继续验证每个 Shuffle 桶唯一消费、该桶全部生产者块覆盖及 Hash 字段一致；错误、取消和 Attempt 发布仍沿现有 Task 生命周期。本次未迁移新的调度/恢复算法。

源码对照：Spark **v4.0.1** `WindowExecBase.requiredChildDistribution/requiredChildOrdering` 区分无分区 AllTuples 和有分区 ClusteredDistribution，`DataFrameWindowFunctionsSuite` 覆盖排名与窗口聚合；Doris **branch-3.0 commit 4090f6c40d2238b7aff73185bcada48f96fbd6be** 的 `LogicalWindowToPhysicalWindow.createPhysicalWindow`、`PhysicalWindow` 和 `LogicalWindowToPhysicalWindowTest.testPartitionKeyCompatible` 同样区分 Gather/Hash，保留复合/重复分区表达式及 frame。固定 DuckDB **v2.0.0**（归档摘要同上）的 `plan_window.cpp::CreatePlan`、`physical_window.cpp::WindowGlobalSinkState`、`test_duplicate_partition.test`、`test_window_rows.test` 负责本地分组、排序、拆链与帧语义。采用 Spark/Doris 的完整组分布要求，适配为项目已证明的完整有序键元组路由，资格不足时保留合法单键/完整域路径；与其外部 Sort 不同，桶内排序直接由 DuckDB 原生窗口拥有。未执行这些上游套件，未审计 Doris BE 或上游故障恢复实现。

项目验证入口：`pg_partitioned_window` 使用正式 PG、双注册 Worker、三分区，比较完整结果及无 Gather 的分区窗口路径；`native_physical_boundaries` 覆盖冻结合同和缺失桶/键的拒绝。无性能/物理多机结论。

### DISTINCT 与集合运算的完整元组组分布

普通完整元组 DISTINCT，以及 INTERSECT/EXCEPT DISTINCT 的两侧输入，在 `state_aggregates` 开启、请求多分区且所有列满足既有分组类型合同后，复用无状态 PartialAggregate 做分区内完整元组去重。候选只消费已经构建的同一生产输入；最终 DistinctNode/SetOperationNode 保留，仍按原完整组要求准备 Exchange，并由 DuckDB 比较完整元组及 NULL。局部候选不声明全局唯一性。DISTINCT ON 的选行顺序及 ALL 集合的重复次数不允许套用此去重；类型或完整元组证明不足、关闭开关时保留原计划。

此为既有 map 分组的复用，不增加物理节点、Task 格式、恢复或传输机制。Spark v4.0.1 在 [Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L2158-L2328) 将 DISTINCT 集合运算改写为 NULL 安全的半连接或反连接再去重，ALL 变体则按完整元组聚合计数后复制结果。`ReplaceOperatorSuite` 核对前者的改写形态。cspark 的 `SetSpec` 显式携带运算种类、ALL 语义及已选路由，有界的局部去重沿用公共聚合构造。固定 DuckDB v2.0.0 `src/execution/physical_plan/plan_distinct.cpp::CreatePlan(LogicalDistinct &)` 用原生 HashAggregate 比较完整目标并恢复原列序。本项目保留显式最终 DISTINCT/集合节点，不迁入 Spark 的 Join 改写，ALL 的计数继续由原生集合执行拥有。新增结构及双 Worker 结果场景归 `native_physical_pipeline`，运行证据见[能力矩阵](../development/capabilities.md#物理计划的既有验证证据)，性能收益未测量。

普通 DISTINCT 与 EXCEPT/INTERSECT ALL/DISTINCT 在原生分析证明某个元组标量字段可 Hash、双侧类型与字段位置一致时选择 CoPartitioned。准备阶段为各输入满足同一 Hash/桶域，RDD 逐桶执行；完整元组相等必然选定键同桶，路由键碰撞不会合并不同元组。DuckDB 仍比较全部元组并决定 NULL 等价、去重及 ALL 次数。非 ALL 集合外层的原生 DISTINCT 保持独立节点和证明；DISTINCT ON 使用目标键完整组与原生 ordered FIRST 的独立证明，详见[选行合同](#非等值与任意条件-joindistinct-on)；无法证明的形态保留已有完整域。

Window、普通 DISTINCT 和 DISTINCT ON 在完整元组不受支持时，按原生键列表顺序选择首个同时满足直接子输入列、现有标量 Hash 类型与非聚合状态要求的键；此前只检查首键的限制已移除。物理完整键列表将选定键稳定移到首位，供已有准备、属性、冻结请求和片段编码合同使用；原生 PARTITION BY/目标列表、所有输出列序及 DISTINCT ON 的 order_by 均不修改。EXCEPT/INTERSECT 的两侧列类型相同且完整元组受支持、宽度不超过5000时，选择对应完整元组；否则选择同一合法列位置或保留完整域。SetSpec 的keys按左元组、右元组排列，各位置必须对应且分别通过范围、ValueId、Hash类型/比较域校验。Worker 沿共享 `native_distribution_requirements` 从实际树重新推导选定键，不能凭请求改成其他字段。无合法键时仍走原 Single 完整域，不把内部宽值或聚合状态当成新的 Hash 键。不新增协议字段、节点或恢复机制；旧实现不能据此宣称接纳非首键合同。

普通 DISTINCT 的全部键均为受支持的直接输入列时，按完整有序键元组路由；类型不支持则保持上述单键/完整域回退。PP要求、冻结请求、Shuffle字段序列与原生树证明一致，局部完整元组比较和NULL去重仍归DuckDB。Hash Exchange 输出有同值重复列时优先保留已验证的选定槽位，不按ValueId折叠为第一列。格式57/Task68显式接纳单来源普通HashDistinct多键，旧格式仍单键；普通DISTINCT的协议不授予DISTINCT ON或集合能力，见[Task68协议](../reference/protocols/task.md#task68普通-distinct-复合路由)。

DISTINCT ON 的全部目标键受支持时同样按完整有序目标元组路由，保留原生 ordered FIRST 的选择顺序；隐藏排序列、非目标载荷及公开结果顺序不参与分桶。任一目标键不受支持时保留原有单键/完整域回退，不因载荷需要既有宽值codec而改变组键证明。格式58/Task69与普通DISTINCT格式分开，Worker重证实际DISTINCT ON形态；输入/输出均不借此声明物化排序或输出Hash沿用，见[Task69协议](../reference/protocols/task.md#task69distinct-on-复合路由)。

INTERSECT/EXCEPT的ALL和DISTINCT使用同一完整对应元组路由合同：每侧2–5000个键，扁平keys的左半对应右半，复用已有Hash/CombineHash批次写出。双侧总键数保持10000上限，超出或类型不支持时保留原合法单键/完整域；不扩大载荷预算。节点内全部列NULL安全比较、ALL的ROW_NUMBER次数配对和最终去重仍归DuckDB，外层DISTINCT是独立区域，不并入Set片段。格式59/Task70、逐位置类型/来源与桶域校验见[Task70协议](../reference/protocols/task.md#task70intersectexcept-完整对应元组)。

普通DISTINCT保留仍可见的完整输入Hash键；INTERSECT/EXCEPT按左输入对应位置原值重绑输出键，类型和比较域一致才保留普通桶Hash。原生组比较、ALL次数及NULL语义不变，不提供顺序。下游已有同键HashJoin/普通分组聚合消费者须有[格式63/Task74](../reference/protocols/task.md#task74普通-distinctset-输出分布证明)的原生来源证明并独立通过桶域校验；DISTINCT ON与UnionAll不借用本证明，Distinct/Set自身暂不消费已有计算Hash以省输入Exchange。




本次实际读取 Spark **v4.0.1** `partitioning.scala::HashPartitioningLike.satisfies0`：`requireAllClusterKeys=false` 时，Hash 键为完整 clustering 表达式的非空子集即可保证完整组同分区；`WindowExecBase.requiredChildDistribution` 保留有分区窗口的 ClusteredDistribution 和无分区窗口的 AllTuples。采用同组聚集约束，未移植 Spark 全键开关、JVM Hash 或成本选键。另读取固定 DuckDB **v2.0.0** `plan_distinct.cpp::CreatePlan` 的完整 targets/ordered FIRST、`test_distinct_on.test` 的多目标与选行排序，以及 `test/sql/setops/test_setops.test` 的 NULL、重复与 EXCEPT/INTERSECT ALL 次数预期。原生局部计算和重复次数机制保留，不重写它们。故障、取消及重试继续沿已有 Shuffle/Task/Attempt 合同。

路由资格由 `native_fragment_codec` 的非首键、内部HUGEINT回退、跨实例恢复及伪造键拒绝断言维护；完整元组由分布合同、双Worker映射和正式PG集合入口检查。具体被测制品、选择和结果以runner报告为准，不把路由用例通过扩大成所有类型、性能或恢复组合已闭合。


规格冻结模式、ALL、键和桶数；片段编码核对请求键，恢复从真实树重证两侧来源映射。沿用完整 Shuffle 桶及生产者覆盖校验，不将任意 BLOB 当成路由键，不宣称输出 Hash lineage。内部宽值只作既有 codec 载荷；集合使用格式30/Task40/scope17，含 codec 的普通 DISTINCT 使用格式30，其余普通 DISTINCT 保留格式7。AQE 不新增集合桶合并资格，恢复与取消沿既有 Task 生命周期。

实际读取 Spark **v4.0.1** 的 `Optimizer.scala`（ReplaceDistinctWithAggregate、ReplaceExceptWithAntiJoin、RewriteExceptAll、RewriteIntersectAll）、`AggUtils.scala` 的聚组分布要求、`DataFrameSetOperationsSuite.scala` 和 `SetOperationSuite.scala` 的 NULL/重复行场景；Doris **branch-3.0 commit 4090f6c40d2238b7aff73185bcada48f96fbd6be** 的 `RequestPropertyDeriver.visitPhysicalSetOperation` 对齐各侧输出 Hash。采用完整等价组共置要求；普通DISTINCT及DISTINCT ON在目标受支持时使用完整元组，集合在完整元组受支持且满足既有键数预算时采用对应全键，否则保留更粗的单键/完整域回退，不迁入JVM或其集合改写算法。

固定 DuckDB **v2.0.0** 的 `plan_distinct.cpp` 保留全目标分组，`plan_set_operation.cpp` 保留全列 NOT DISTINCT FROM 和 ALL 的组内 row_number/anti/semi 算法，`logical_set_operation.cpp` 保留类型与 ALL 身份；读取 `test_except.test`、`test_setops.test`。未修改 DuckDB 算子实现，未运行上游套件，未审计 Doris BE 或新增恢复机制。项目正确性入口为 `pg_distributed_set_ops` 与物理/codec/协议边界测试；没有性能或物理多机结论。

### RANGE 键物化的类型提升

窗口 ORDER 键被物化为列时，RANGE endpoint 也必须消费同一个值。Binder 可把 ORDER 提升为更宽类型，但 endpoint 的原生算术仍保留提升前的操作数签名；仅替换整棵 ORDER cast 会漏掉该原始操作数。键物化沿普通 cast 链逐层调用固定 DuckDB `BoundCastExpression::CastIsInvertible`，只有每层都可逆且不是 try-cast 才从物化键恢复原操作数类型，再替换 endpoint 引用。原算术函数签名、结果类型和 NULL 行为保持，未知/不可逆链不借此放行；原身份、边界方向和 offset 检查继续执行。此规则同样覆盖合法 DECIMAL 宽化与 DATE→TIMESTAMP 提升，不按 SQL 或 offset 字面量特判。

实际读取固定 DuckDB v2.0.0 `src/planner/binder/expression/bind_window_expression.cpp::BindRangeExpression/BindWindowExpression` 的边界绑定与共同类型提升、`src/planner/expression/bound_cast_expression.cpp::CastIsInvertible` 的可逆证明（BOOL、FLOAT/DOUBLE、有损数值转换等拒绝），及 `test/sql/window/test_window_range.test_slow` 的 numeric 类型与 RANGE 场景。采用其原生操作数类型和可逆判定，不放松片段身份校验、不新增窗口执行算法。归档摘要同上，未执行上游套件；已有 PG RANGE 场景和最终交互验证见[当前工作项](../work-items/native-planning-completion.md#pg-native-query-split-open)。


### 集合输出的非空证明

EXCEPT（含ALL）的输出值来自左输入，对应列只从左输入继承非空证明；右输入非空不能证明左输出非空。INTERSECT（含ALL）按NULL安全相等匹配，任一侧对应列已证明非空时，结果该列可证明非空；两侧均可能NULL时仍保持保守nullable。推导沿真实物理输入列，不采信公开输出Schema要求的NOT NULL。SetSpec独立验证上述规则，不能复用UNION的“任一侧可空则可空”规则；UNION的规则不变。类型、宽度、完整输入域和分桶证明保持原要求，不增加执行阶段或协议。

依据固定DuckDB v2.0.0 `plan_set_operation.cpp` 的NOT DISTINCT比较、EXCEPT的ANTI与INTERSECT的SEMI保留左值语义，以及固定Spark4.0.1提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的DataFrameSetOperationsSuite中except/intersect/exceptAll/intersectAll的nullability断言；采用相同非空约束，不移植节点内算法。`native_physical_distribution_contract` 验证合法及伪造声明，`native_physical_mapping` 覆盖四种模式/两侧非空组合、真实NULL、多重集和公开类型结果；无法证明时公开NOT NULL校验仍拒绝。上游测试未执行。

### 窗口 COUNT 的非空证明

物理规划对原生绑定为 BIGINT `count` / `count_star` 的窗口聚合保留非空输出证明：空帧、全 NULL、FILTER 与排除边界仍由 DuckDB 内核计算，COUNT 返回计数值；其他窗口结果继续保守标记为可能 NULL。证明来自绑定后的函数身份和返回类型，不采信调用者要求的非空 Schema，也不改变窗口算法或执行分布。

依据固定 DuckDB v2.0.0 的 [count.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/aggregate/distributive/count.cpp)（计数 finalize 与窗口零值）、[window_aggregate_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_aggregate_function.cpp)（窗口聚合选择）和 [test_empty_frames.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/window/test_empty_frames.test)（COUNT 空帧与排除边界）；未运行上游测试。项目通过 `native_physical_pipeline` 核对 COUNT 可证明、SUM／值窗口不可冒充非空，通过 `worker_execution` 核对多参数 COUNT、NULL、ROWS／RANGE、空帧与空输入。此 COUNT 证明不覆盖标量非空推导或任意关闭区域。

ROW_NUMBER（BIGINT）、PERCENT_RANK／CUME_DIST（DOUBLE）另外按绑定窗口函数的名称、内核枚举和返回类型证明非空。依据固定 v2.0.0 的 [window_rownumber_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_rownumber_function.cpp) 和 [window_rank_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/window/window_rank_function.cpp)：这些执行器为每个消费行写入数值，比例排名的短分区／空帧分支写入零；同一空帧测试提供对应回归。NTILE 的 NULL 参数／空域可产生 NULL，不能套用此证明。其他排名函数、标量表达式及关闭区域仍不在此范围；未运行上游测试。

局部投影另外识别绑定后的 BOOLEAN `IS DISTINCT FROM`／`IS NOT DISTINCT FROM` 为非空，NOT 仅在其子表达式已有同一局部证明时继承；普通等号及 NOT 的可空子表达式继续拒绝非空声明。依据固定 v2.0.0 的 [is_distinct_from.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/vector_operations/is_distinct_from.cpp)、[boolean_operators.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/vector_operations/boolean_operators.cpp)、`bind_operator_expression.cpp` 和 `execute_operator.cpp`，以及 [is_distinct_from_validation.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/fuzzer/pedro/is_distinct_from_validation.test)。只补充投影属性，不改变三值逻辑、求值／错误顺序或关闭区域；项目正反例由 `native_physical_pipeline` 验证，完整 NULL 真值表和重复行由 `worker_execution` 验证，未运行上游测试。

数值 greatest／least 仅在至少一个同返回类型参数已有局部非空证明时标记非空；CONCAT_WS 仅在 VARCHAR 分隔符已有证明时标记非空。不能因其他字符串参数非空而忽略可空分隔符，也不能把所有参数均可空的极值函数认作非空。依据固定 v2.0.0 的 [least.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/core_functions/scalar/generic/least.cpp)、[concat_ws.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/string/concat_ws.cpp) 及 [test_least_greatest.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/function/generic/test_least_greatest.test)、[test_concat_ws.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/function/string/test_concat_ws.test)；仅推导属性，不删除参数求值或修改内核 NULL 行为。项目由 `native_physical_pipeline` 检查证明／拒绝边界，`worker_execution` 检查原混合类型、NULL、空串、Unicode 和多批次行袋；未运行上游测试。

关闭区域的直接输出证明按精确叶节点身份和输出槽接回已建立的物理输入列属性，不从公共 Schema 反推；通过直接列投影、Filter、常量 Limit、Order／TopN 和窗口输入透传列保留。新增窗口结果复用同一 COUNT／受限排名证明，其他窗口值仍可空；不跨 Join、Union、CTE 等未证明的内部节点传播，所以外连接补 NULL 的列不能继承源表非空属性。依据固定 v2.0.0 的 [logical_window.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_window.cpp)、[logical_limit.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_limit.cpp)、[logical_projection.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_projection.cpp) 的列绑定规则；窗口值语义仍由前述固定内核负责，未改变消费、分布、求值顺序或调度。`native_physical_pipeline` 覆盖可信非空输入正例和可空输入／外连接／可空窗口反例；`worker_execution` 保留 6000 行完整分区仅消费一行输出的 SUM／COUNT 断言。未运行上游测试。

### 整数序列的非空证明

整数序列的非空属性只来自已核对固定内置函数身份、三列 BIGINT 流式参数及列映射的 `generate_series`。按 LogicalGet 的实际绑定，只证明本节点生成的 BIGINT 值／ordinality，不给透传种子列附加非空属性。INTEGER 输出经过固定内置的普通 BIGINT→INTEGER CAST 时，仅继承直接输入列已有的证明；不覆盖 TRY_CAST、自定义转换、其他类型转换或可空输入，不从公共 Schema 反推。越界仍报错，不将可能报错等同于可能产出 NULL。

依据 DuckDB v2.0.0 的 [range.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/table/range.cpp)（序列向量、NULL 参数与零步长）、[physical_tableinout_function.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/projection/physical_tableinout_function.cpp)（ordinality 与种子透传）、[logical_get.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_get.cpp)（生成列／种子列绑定）和 [cast.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/operator/cast.cpp)（普通 CAST 报错与 TRY_CAST 区分）；另核对 [test_range_function.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/table_function/test_range_function.test) 与 [ordinality_inout.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/ordinality/ordinality_inout.test)。项目只补物理属性，不改序列执行、参数消费、分布或错误优先级。`native_physical_boundaries` 覆盖 INTEGER／BIGINT、有无 ordinality、函数身份与可空输出／转换拒绝；`worker_execution` 的 6001 行正常序列使用原生片段，零步长、NULL、LIMIT 0 的旧专项断言保留。未运行上游测试。

普通 BIGINT 加法和常量序列切片的全局序号加法共用局部投影的非空证明。物理构造核对当前 DuckDB catalog 的 `system.main.+(BIGINT, BIGINT)` 重载定义，并要求两个参数各自已有非空证明。DuckDB v2.0.0 的 [arithmetic.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/scalar/operator/arithmetic.cpp) 根据统计信息选择是否使用溢出检查回调，绑定表达式保留原重载定义。此证明只推导输出属性，NULL 传播与溢出仍由 DuckDB 执行。`native_physical_boundaries` 覆盖普通加法两侧的可空参数，`pg_distributed_generators` 覆盖切片后的全局序号及 BIGINT 加法溢出。未运行上游测试。

### 多输入 UNION ALL 的分区局部证明

原生片段新增受限 UnionLocal：仅接受至少两个不同固定来源端口各出现一次，经确定性投影／过滤和 UNION ALL 连接的树。UNION DISTINCT、Limit、排序、聚合、窗口、Join、CTE、重复来源端口、易变或有副作用区域不取得该证明；仍沿既有完整域或其他专用合同执行。序列化和恢复都从实际原生树推导，不从调用者 scope 反推。RowLocal 的单来源限制保持不变。格式23／Task32 的版本与能力门禁见[协议参考](../reference/protocols/task.md#格式23多输入-union-all-与-task32)。模板输入可为独立 Source，或已证明完整同域、同 Task 对应的 Narrow 输入。后者接通含共享分支、全部父分区 ID 可由选定现有域完整覆盖的逐分区 Union（允许混合独立分支），producer/CTE 留在外围原生执行区域，不进入纯 UnionLocal 模板；不能把该证明扩展为任意 Shuffle 菱形或改变恢复机制。

已核对固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 与 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的分区来源映射和重复 Union，以及固定 DuckDB 2.0.0 的 [physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 的分支执行。保留拼接与重复行语义；cspark 只增加多输入任务局部计算的证明，不引入 Spark RDD 运行时或改写 DuckDB Union 算法。`typed_execution` 保留原 Union 空分支的三个 Task、输入端口1／2、输出端口0、显式空输入与完整行袋；`native_physical_pipeline` 检查全局／重复来源和伪造证明拒绝，`task_protocol` 检查格式往返和旧 Worker 门禁。未运行上游测试。

### 菱形共享输入的袋局部证明

GroupedUnionLocal 独立于单来源 RowLocal 和独立 Source UnionLocal。先读取实际原生树，保留每个来源到输出的投影／过滤顺序；仅将列引用按当前输入槽规范化，遵循 `exchange_reuse.cpp::ProofBuilder` 的固定内核 Copy／Equals 比较方式，使用计算链多重集而非去重集合或SQL／哈希文本。来源的完整物理名称／类型、输出类型、槽映射、表达式函数／绑定数据和每条链的出现次数均须对应。规范化仅比较，不改执行树、不交换链内算子。证明有深度、节点、表达式和叶子预算；拒绝可变／有副作用／可能报错表达式及未闭合域。默认优化器将完全相同子计划物化为CTE时仍拒绝，不关闭优化或改用Single宣称已接通。

固定菱形由两个生产Task的Hash三桶输出，交给三个消费Task；消费的两个端口经同一read_group完整读取同一桶。新证明专门验证单一父Stage／输出／Exchange身份和逐桶完整且唯一的覆盖，再复用原有Schema、重复块、全组覆盖及FetchFailed追踪。输入端口按扫描0→1、消费0／1→1／2映射，输出0、group0、Stage／Task／ProducerPartition身份保持。原normal／loss测试继续核对重复行、NULL、编解码／诊断计划、仅生产Task0的attempt1补算一次及不生成重启恢复状态；没有新增调度、OutputTracker或恢复权威。协议门禁见[格式24](../reference/protocols/task.md#格式24共享分组袋局部证明与-task33)。

源码依据为固定 DuckDB 2.0.0 的 [expression.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression.cpp)、[physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 与 [common_subplan_optimizer.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/common_subplan_optimizer.cpp)，以及固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 和 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的父分区映射／重复Union。仅适配cspark现有片段和共享读取合同，不引入Spark运行时，不把这项受限证明外推为任意DAG等价或CTE执行能力。项目验证入口为native_physical_pipeline、typed_execution、task_protocol、native_fragment_codec、worker_execution、cluster_registry及模块／文档检查；未运行上游测试。

### 空结果的非空证明

只有固定内核实际生成的 `LOGICAL_EMPTY_RESULT` 获得零行域的非空证明：该节点保留原类型与列绑定，物理执行直接结束，不输出任何值，也不输出 NULL。证明不依赖公共 Schema、估算行数或“可能过滤为空”；DummyScan 仍是单行种子，维持原保守属性。空输入上的全局聚合会产生新结果行，SUM 的 NULL 行为继续由聚合自身证明，不能继承 Empty 的零行属性；外连接仍由原有补 NULL 合同处理。

依据固定 DuckDB v2.0.0 的 [logical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_empty_result.cpp)、[physical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/scan/physical_empty_result.cpp) 和 [filter_pushdown.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/filter_pushdown.cpp)，另核对 [test_sum.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_sum.test) 的空输入 SUM。项目只修正物理属性，不新建空结果算子或更改优化器规则。`native_physical_pipeline` 核对真实 Empty、实际含 NULL 的非空结果和空输入 SUM 的拒绝边界；`worker_execution` 直接空结果使用原生片段，保留 INTEGER NOT NULL／DECIMAL／VARCHAR 原 Schema、零行／无虚假 NULL 行及空输入 COUNT=0／SUM=NULL 断言。未运行上游测试。

<a id="global-aggregate-finalize"></a>
原生聚合改写可能先使用 STRUCT 等内部值去重，再产生公共标量结果。LP→PP 在投影、聚合或本地 CTE 所有者处识别 `private_aggregate` 闭合域：必须存在聚合与未登记传输的内部类型，无副作用、易变表达式或内部排序，输出仅为已有业务类型，并满足完整输入和绑定闭合证明。区域采用已有 `SingleRegion(ClosedNativeRegion)`，保留原生 FILTER、NULL、DISTINCT、CTE 和错误求值位置；内部聚合状态不进入该家族，已有 codec 的边界仍沿原通道处理。浮点元组可留在原生域内去重，不因此获得分布式 Hash 或公共嵌套类型能力，也不以普通构造失败作为后备选择条件。固定 DuckDB **v2.0.0** 源码依据为 `multi_stage_aggregate_rewriter.cpp::TryRewrite/CreateDistinctBranch/JoinBranches` 及 `distinct_aggregate_rewrite.test`、`struct_distinct.test`；采用其原生多分支与完整输入语义，保留项目既有 Single 传输合同，未运行上游测试套件。

全局聚合的收尾 `Projection → … → Aggregate`（中间可含常量 Limit/Offset）在具有原生整数 SUM 的 HUGEINT 中间值、输入与最终输出均为已有业务类型时，LP→PP 的闭合后备路径使用 `SingleRegion(ClosedNativeRegion, global_aggregate_finalize)`。区域保留原生 SUM/COUNT、除法及显式最终 CAST，通过[单任务准入检查](#stage-生成前的单任务检查)的完整输入和单行结果沿既有 Single 合同传递；空输入和全 NULL 的 NULL/COUNT 行为、累计溢出及最终 CAST 错误由固定 DuckDB 执行。仅接受无分组键/分组函数的全局聚合，宽值必须来自已有有符号整数 SUM，拒绝易变或有副作用区域。常量切片保留在原 LP 位置，不删除、不跨越投影；OFFSET 跳过单行聚合结果时，上层可失败 CAST 不提前执行。动态/百分比或带未消费剪枝状态的切片仍拒绝，分组收尾不因此穿过 Limit。区域编码复核家族和冻结快照；不新增公共宽整数、分组聚合区域、部分聚合策略或优化器规则。

已证明的全局聚合收尾区域允许把 VALUES/Dummy 等无外部来源的输入完整保留在原生体内，此时没有外部输入端口，仍只生成一个 Task；这不将其他闭合原生族改为任意无输入区域。LP 家族证明、编码时冻结计算核对及恢复绑定检查保持生效。依据固定 DuckDB 2.0.0 的 `plan_aggregate.cpp` 无分组聚合分支、`plan_dummy_scan.cpp`，以及 `test_empty_aggregate.test`、`test_sum.test` 的聚合与空输入语义；该设计仅修正 cspark 外部输入准入，未更换上游算法或运行上游测试。

混合普通聚合和 DISTINCT 时，固定 DuckDB v2.0.0 的 [CreateDistinctBranch 和 JoinBranches](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/multi_stage_aggregate_rewriter.cpp) 会生成纯键去重与聚合分支，并可用共享 MaterializedCTE 供数、用 CrossProduct 合并无分组分支的单行结果。启用聚合状态路径时，收尾子树按各聚合的实际能力准入。普通聚合须支持已有的部分状态与合并，纯键去重须符合已有的完整分组键与 Hash 合同。纯键去重先在输入分区局部去重，再按键交换并以完整键去重。全局 Gather 接收部分聚合状态，DuckDB 合并状态后执行最终 CAST。关闭状态路径或子树不满足条件时，仍按既有闭合收尾和分布式合法性检查处理。

Spark v4.0.1 的 [planAggregateWithOneDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala#L159) 与 Doris 3.0.3-rc01 的 [FOUR_PHASE_AGGREGATE_WITH_DISTINCT](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/AggregateStrategies.java#L359) 同样先按 DISTINCT 键分发，再完成全局归约。cspark 沿用 DuckDB 的分支结构和已有物理节点。对照 DuckDB 的 `distinct_aggregate_rewrite.test`、Spark 的 `DataFrameAggregateSuite` 和 Doris 的 [agg_4_phase.groovy](https://github.com/apache/doris/blob/3.0.3-rc01/regression-test/suites/nereids_syntax_p0/agg_4_phase.groovy#L80)，未运行上游测试。项目 PG 端到端覆盖两分区重复键、NULL、空输入、最终 BIGINT 类型与 CAST 越界。

固定 DuckDB v2.0.0 `src/optimizer/aggregate_function_rewriter.cpp::AvgRewriteRule` 对全局 AVG 生成 SUM/COUNT 及最终除法；这里保留生成后的 LP，不自行重写 AVG。已读取 `test/optimizer/avg_rewrite_profitability.test` 的共享状态/NULL 边界和 `test/sql/aggregate/aggregates/test_avg.test`、`test_bigint_avg.test`；未运行上游测试。项目 `native_physical_pipeline` 覆盖跨分区全局 AVG/SUM/COUNT、超过 BIGINT 的精确 SUM、空输入/全 NULL、最终 CAST 越界、LIMIT 0 和冻结证明拒绝。原始 Q13 通过 TPC-DS 单查询入口观察，不把该区域外的 HUGEINT 拒绝或其他查询自动计为已恢复。常量切片适配另对照 `src/execution/physical_plan/plan_limit.cpp`、`src/execution/operator/helper/physical_streaming_limit.cpp` 及 `test/sql/limit/limit_exceeds_child_cardinality.test`、`test_limit0.test`；只保留原生切片和终止行为，不迁移其可选 DISTINCT 算法。项目管线增加大于单行结果的 LIMIT、OFFSET 跳过越界 CAST、LIMIT 0、实际消费报错及空/全 NULL 场景；原始 Q97 独立观察。

分组聚合的连续收尾投影采用现有 `CompleteAggregate`：原 LP 的聚合输入是唯一片段输入，物化业务键按首键 Hash 聚集，全部分组键和聚合表达式留在原生片段，收尾后才输出公共类型。宽中间值的识别沿上述有符号整数 SUM 合同，不创建新的节点类型、聚合算法或分布策略。分组键仍须为已物化直接列；分组函数、非普通 grouping set、易变表达式及未登记 codec 的跨 Task 类型继续拒绝。存在可失败收尾表达式时，构造必须从现有 `evaluation_demands` 取得该投影的 Complete 输出需求；有限/未知需求不提升为完整消费。若原生 LP 已把最终求值放在 Limit 上方，宽整数信封可保留该控制边界，不能据旧的 HUGEINT 不可物化限制继续拒绝。片段编码重查 LP 形态、冻结分组键及原生 HashAggregate 合同，Stage/RDD 沿既有分区合同展开，不降为全局 Single。

源码对照包括固定 `AvgRewriteRule::ShouldRewrite` 在 AVG 与同参数 SUM/COUNT 共存时的分组改写、`test/optimizer/avg_rewrite_profitability.test` 的不同 NULL 模式反例，以及 `src/execution/physical_plan/plan_aggregate.cpp` 的分组列/分区输入核对。cspark 只保留既有 LP 的聚合与收尾计算区域，Worker 继续选择本地物理算法；未迁移上游优化规则，未运行上游测试。`native_physical_pipeline` 覆盖多文件重复组、NULL 键、复合计算键、空/全 NULL、超过 BIGINT 的 AVG 累计、三分区展开、分组键/片段键篡改拒绝及有限消费拒绝；原始 Q17 由 TPC-DS 入口单独观察。

Join 或物化 CTE 的消费者不能保证完整消费分组收尾时，不能把 Unknown/Prefix 需求提升为 Complete。对于已识别的有符号整数 SUM 收尾，LP→PP 可选择显式 `SingleRegion(ClosedEvaluation, aggregate_demand)`：要求区域根是完整消费的 Join 或物化 CTE，保留可失败收尾及控制其启动、停止的本地消费者，外部纯业务输入仍通过既有 PP 子图提供。内部宽值不成为传输列，CTE producer 和每个 read occurrence 不复制；普通完整消费的分组仍使用 Hash CompleteAggregate，共享域仍沿既有 Shared 路径。含易变、副作用、顺序或未闭合绑定的候选不准入，不以普通构造失败作为选择条件。

固定输入能证明 SMALLINT、INTEGER 或 BIGINT SUM 的累加和最终 DECIMAL(38,0) 转换安全时，该转换不需要 aggregate-demand 闭合。DuckDB 2.0.0 的 SMALLINT SUM 和 AVG 使用有符号 64 位累加状态，其行数上界须满足 INT64_MAX / 32768。同组的普通 COUNT、受同一累加上界约束的有符号整数 AVG，以及保留可物化输入类型的 MIN/MAX 可参与安全证明。若 DuckDB 将 AVG 展开为 DOUBLE 除法，沿原生列绑定证明分子是该 SUM、分母是同一 FILTER 和参数的 COUNT 或同一 FILTER 的 COUNT(*)。SUM 非 NULL 即证明分母大于零。参数或 FILTER 可失败、易变、DISTINCT 或聚合内排序时保留原保护。上界依据当前固定来源的已知行数及已证明不增加行数或有界增行的算子推导，不以估算代替。其他可能失败的转换及无法证明的输入仍沿原合同。

为使排序保持显式 PP，物化 CTE 的作用域可穿过直接列引用投影，以及确实会完整读取输入的 Order/正数、零 offset、无动态剪枝 TopN 外壳；保持原绑定和输出类型，不跨表达式投影、Filter、Join 或 Limit，不改变 producer/read、Join 顺序或表达式。显式聚合状态与私有 GroupingSets 状态不走此归一化。编码重新验证区域家族和冻结证明；Stage/RDD 复用既有 ClosedEvaluation 的完整 Single 输入合同。该有限适配不提供任意部分消费子图的自动闭合。

源码依据为固定 DuckDB v2.0.0 的 `src/execution/physical_plan/plan_cte.cpp`、`src/execution/operator/set/physical_cte.cpp`：纯 CTE 的 `STOP_WHEN_UNCONSUMED` 与 consumer 注销控制 producer 生命周期；`logical_materialized_cte.hpp` 的输出绑定/类型来自 continuation。已读取 `test/sql/cte/materialized/test_materialized_cte.test` 的多次读取、LIMIT、排序和 Join 场景；保留原生消费和报错机制，未运行上游测试。项目 `native_physical_pipeline` 覆盖 Join 收尾、共享双读/外层 TopN、未启动与实际消费的越界 CAST 及冻结证明拒绝；原始 Q75/Q78/Q83 由 TPC-DS 入口独立观察。

区域编码在 Binder 分配的新索引上重绑，普通区域按 child 边界，封闭/状态/Range 区域仅递归替换已声明代理叶。会话内代理身份与片段 wire 端口分开：先在原会话复制模板，再于独立编码连接逐代理重绑为本片段 1…N；同步生成输入绑定及 Hash/Broadcast/Range 端口。单片段真实输入仍最多 128，不以累计编译身份消耗 wire 预算；原来源、固定 Schema 和会话模板不被重注册覆盖。复制树后解析类型；构造 TableFunction 的取锁调用在事务外。Source/Filter/Join 的内部 payload 通过显式输出投影恢复所选列槽，不截断批次。外连接 NULL 扩展创建新的 ValueId，保留侧不变。状态阶段和 GroupingSets 参数冻结到区域，prepare 只可重绑 producer，不可改变阶段、签名、set occurrence 或值槽。

有序 Project/Filter 通过 `LocalRegionSpec.input_order` 要求完整 Single 输入和全部排序键，输出必须保留这些值及原有证明；公共结果的裁剪使用 ResultContract 显式映射。顺序字段沿行保持链传递，并在关系域边界停止；完整构造与来源依据见[字段需求与顺序传递](#内部字段需求与顺序传递)。

多窗口构造沿固定 DuckDB v2.0.0 `src/execution/physical_plan/plan_window.cpp::CreatePlan` 的分组、窗口链和最终输出投影恢复机制；在已有逻辑模板层完成必要拆分，然后逐个构造现有 WindowNode，每个节点按上述完整组分布合同选择 Hash 或必要 Single，保留其 partition/order/frame。cspark 按完整 partition/order/frame、实际 StartExpr/EndExpr 与 exclusion 保守分组，不采用上游共享排序前缀或跨 frame 合并优化。`LogicalWindow::GetColumnBindings` 的“输入列＋窗口列”完整输出逐槽恢复；`ColumnBindingRewrite::ApplyToChild` 只改当前父子边界，并向祖先传递完整绑定映射，避免改写新窗口链内部引用。核对的上游测试包括 `test_duplicate_partition.test`、`test_rownumber_orderby.test`、`test_window_rows.test`，未运行上游测试。无新增窗口函数、类型或自有优化规则。

RDD 的 `concatenated_inputs` 区分普通分支重编号和已证明共享分区对齐的 Union，`replicated_input` 标记复制输入；验证器按物理 kind/角色核对，不由分区数量猜测。普通 Union 的输出分区数为各分支分区数之和，沿用通用执行分区上限。Union 仅允许 nullable false→true，且字段身份、名称、类型和逐组覆盖必须匹配；普通 Narrow 仍精确保留分区和 Schema。Range 的 Gather/Broadcast/Range Exchange 落实到已选生产输出布局，以保存 Bounds/Route 对同一数据袋的证明，不合并计算区域。Route 原生图仅输出数据与低/高边界列，桶号由 Shuffle Writer 在批次交接边界产生；不得将分布式路由实现为注入 DuckDB 的自定义标量函数。桶列的物理 ValueId 由路由合同拥有，不伪造原生表达式绑定。

### 求值需求与物化边界

**物化边界必须具备求值安全证明。** 当前节点/输入/行袋/排序/计算规格校验，不能证明表达式在原有需求范围和次数内执行。这是区域切分与物化策略的机制缺口；不足以推出需要重写 LP→PP→RDD→Stage/Task→Worker 架构。普通纯且不会失败的计算完整物化通常只增加成本；完整排序/TopN 的候选键本来就可能要求全域，不能把所有额外读取称为语义错误。

有限 TopN 下的独立结果投影在最终选行后求值。必要 LP 准备按排序表达式引用的确切 ColumnBinding 区分早期键和后期载荷：键依赖的投影表达式仅在下层计算一次，其余投影保留原绑定并提升到 TopN 上方；别名链按原绑定穿透；需要保留计算键时，原始输入列通过显式恒等投影传递。易变投影保留原求值位置，未闭合相关/子查询不借此跨界。关闭内核 top-n 时，固定 Limit 与 Order 采用同一键/载荷分离，并依 DuckDB LimitPushdown 的恒等绑定合同穿过非易变投影。该处理不依赖 distributed-topn 开关，不将 CASE 或 SQL 文本作为规则；被选中的错误和排序键错误继续由 DuckDB 报出。其他有限消费者与通用逐列条件需求仍不据此宣布闭合。

源码依据：实际读取固定 Spark v4.0.1 `limit.scala::TakeOrderedAndProjectExec.doExecute` 的最终 takeOrdered、drop(offset)、UnsafeProjection 顺序及 `TakeOrderedAndProjectSuite` SPARK-47104 非确定投影测试；固定 DuckDB v2.0.0 `topn_optimizer.cpp::TopN::Optimize` 保留上层投影的重建，`limit_pushdown.cpp` 及 `test/optimizer/limit_pushdown.test` 的静态切片转置与易变/offset 守卫，以及 `create_sort_key.cpp` INT128/UINT128 模板分派和 `test/sql/function/blob/create_sort_key.test` 的方向/NULL 顺序测试。采用选行与载荷分离、原生整数排序，保留 cspark 的显式绑定、物化输入和 codec 身份校验；不修改 DuckDB 算子或导入 JVM。上游测试未运行，完整排序 spill/恢复未重新审计。

现有 `ConsumptionDomain::Complete` 表示分布式输入域覆盖，`independent_evaluation` 表示无源闭合体只展开一个 seed，`SharedSpec.complete_production` 表示完整发布承诺。三者不能替代表达式求值需求，也不能把公开结果行数当成实际函数调用次数。

#### 待明确的求值需求（目标）

列级需求、条件分支可达性、精确易变函数调用次数，以及共享 producer 的完成/退订政策仍需进一步设计。切分必须证明完整生产与原生消费需求等价；不能仅凭输出行数、Schema 或顺序相同证明求值等价。未经证明的范围保持必要原生区域或明确拒绝。

固定 DuckDB v2.0.0 `physical_streaming_limit.cpp::Execute` 到达需求后返回 FINISHED；`physical_projection.cpp::Execute` 只计算收到的 chunk，`physical_filter.cpp::ExecuteInternal` 对收到的 chunk 做选择。`plan_limit.cpp` 的实现选择说明不能从 SQL 文本假定所有 Limit 都走同一路径。实际读取 `limit_exceeds_child_cardinality.test`、`case_short_circuit.test`、`top_n_limit_zero.test`、`test_volatile_independence.test` 和 `volatile_aggregate.test`：表达式内 CASE 保护、Limit 零域与 volatile 独立性各有原生边界；精确次数的上游测试使用专用计数函数，行数不能代替计数证据。未运行上游测试。

#### 有限需求与共享消费者的实现合同

`native_planning/evaluation_demand.hpp` 在最终 LP 构造之后、PP 构造之前分析输出消费需求：None 仅为合并初值，Prefix 保存直接前缀上界，Unknown 不等于 Complete，Complete 表示该节点输出完整消费；同时保存有限消费来源及读者是否可能未启动。所有 CTE 引用按 cte_index 合并：多个直接前缀取较大值，Unknown 与前缀合并仍为 Unknown，确证完整读者保留 Complete。先分析 continuation（含嵌套 producer），再分析其 producer；不能按第一个读者截断共享输入。前缀只用于证明，不下推成生产行数限制。

Project 传递输出需求；Filter 的有限输出不证明有限输入行数；Union 的部分消费不证明各分支必达；Join 等未证明的关系边标记 Unknown。完整消费的 Aggregate/Order/TopN/Window/Distinct 可要求完整输入；已确定启动的 Aggregate/Order/TopN 即使只需有限输出仍要求完整候选输入，但可能未启动的 Union/Join 分支不能据阻塞算子升级为 Complete。无有限来源的普通 Join Unknown 不自动触发 CTE 闭合。任何内层 Limit 都重新建立前缀需求，故完整 CTE 输出不意味着其内部每个表达式完整求值。以上是输出行域分析，不替代参数、列级或条件表达式的需求证明。区域的公开输出还必须显式投影固定槽顺序，避免内部 Cross Join 重排改变结果列位置。

针对显式 Limit 或物化 CTE 控制范围内、非完整需求下的 CanThrow/IsVolatile 计算，构造前选择最近的控制祖先为必要求值域；CTE producer 的控制祖先包含 owner、producer 和全部本地读者。复用已有原生叶替换机制，提取固定 Source/外部 Shared 叶和经证明可提前完整执行的普通 Join。保留域内危险 Project。源数据仍需在闭合域内执行普通 Join 且没有安全拆法时，规划阶段拒绝；内部原始 Limit、Filter、共享读者仍由固定 DuckDB 执行。采用 `SingleRegion(ClosedEvaluation, evaluation_demand)`，不是构造失败后兜底，也不按 SQL 名称选路。不增加网络流式共享、Task 提前成功、取消转成功、恢复状态或自有优化规则；Stage 正常完成后发布这个有限结果域的完整输出。有限需求域保留 DuckDB 的内部窗口/聚合类型；只有闭合域边界需要传输，边界仅允许公共业务类型或已有无损 NativeValue codec，AggregateState 不作为业务结果输出。不移动原 Limit、Filter 或错误求值位置。

准入要求为已支持的常量/UNSET Limit 或 CTE 根、可传输的边界及域内原生类型证明、非副作用、无内部排序需求且作用域闭合；百分比、动态与 scan-pruned offset 不借此区域放开。未知/相关/递归节点、未闭合依赖、排序或私有类型缺少证明时明确拒绝。GroupingSets/private-state/subquery 专用区域仍使用已有物理合同。`SharedSpec.complete_production` 仍是跨 Stage 完整发布承诺，不能直接改为 false 代表流式早停。ClosedEvaluation family、理由、完整外部输入、单次独立 seed 及冻结计算规格分别校验；任意 family 不可作为单机后备。

适用范围仅为上述显式消费控制边界；没有 Limit/CTE 控制祖先的 Unknown（例如普通 Join 两侧的条件可达性）、列级和窗口参数需求、精确 volatile 次数、固定 Source 的存储/解码晚错误仍未统一解决。不得据新增合同宣称全部求值边界已完整。

跨 Stage streaming、消费者退订及共享广播 Exchange 尚需设计调度、发布和退出契约。必要原生求值区域不自动解决存储 I/O、取消/重试或任意副作用语义；这些问题须按各自状态所有者明确机制。

### 零列、空输入与一次求值的行域

零列是列宽属性，不是行数证明。原生桥接在 PP 构造前保留已准入零列 Projection、ExpressionGet、EmptyResult、集合及行保持组合的真实行袋：每个原行对应一个内部常量载体，空输入仍为零行。零列外连接可能把载体 NULL 扩展，故在下游集合/去重比较前重新投影为相同的零元组载体，避免载体值影响行袋。`RowWitness` 不是业务值或行 ID；PP 公开 ResultContract 禁止直接输出它，DummyScan 原有无业务含义槽同样标记此角色。来源仍按固定文件/范围读取，不用空文件或 DummyScan 替代真实来源；无业务列需求时保留 DuckDB 已选行载体，COUNT(*) 不改成 COUNT(载体)。

EmptyResult 保留类型且不产行，空输入全局聚合仍执行原生聚合，不能上拉成空结果。DummyScan 是它所在原生查询作用域的一行 seed。ClosedSubquery 若无外部叶，必须显式声明 `independent_evaluation` 且不得再带外部输入；RDD 只展开逻辑分区 `{0}`，encoder 与冻结区域核对 seed 合同。这个标记只限定闭合体求值一次，不承诺闭合体只返回一行；原始 scalar 多行错误、NULL/EXISTS、内部 DummyScan/VALUES 作用域均保留，不改写成任意 SingleRegion 或通用兜底。

边界：非空的现有文件/片段 Schema 合同保持；公开零列结果仍明确拒绝。一般零列 CTE 元数据、未登记零列 ChunkGet/来源及未准入形态尚未通用化，不据此声称所有零列 LP 都能转换。固定 DuckDB 优化器已为裁成空的普通全局聚合保留 COUNT(*)；本桥接不合成新的聚合优化规则。纯内置无来源 SQL 可能按既有前端策略在 PG 本地执行，不能把它当作分布式 seed 运行证明；VALUES/owned Query 的新链验证另行观察。

`VALUES` 在 Draft PP 冻结行模板与种子模式。需要 seed 的节点声明完整输入，准备层据此保障原行袋的求值范围。优化后 LP 的 EmptyResult 则构造为有类型的 `EmptyNode`，RDD 只生成逻辑分区 `{0}`，EP 编码核对选中节点及冻结区域引用。Spark v4.0.1 也在物理规划区分 LocalRelation、EmptyRelation 与 OneRowRelation，EmptyRelationExec 用空 RDD 保留输出属性。cspark 通过一个有类型的零行 Task 交接空结果，同时保留一行种子和空输入全局聚合各自的合同。核对了 Spark 传播空关系的测试源码，未运行上游测试。[SparkStrategies](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) · [EmptyRelationExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/EmptyRelationExec.scala) · [PropagateEmptyRelationSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/PropagateEmptyRelationSuite.scala)

### 必要的表达式键物化

固定 DuckDB 关系优化及多规格窗口拆分完成后，原生桥接统一检查 Aggregate groups、Order/TopN orders、Distinct targets/selection order，以及 Window partition/order。已有直接列引用保留；其余所需表达式在紧邻该消费者的输入 Projection 中成为 owned 列，消费者改用直接绑定。此步骤属于必要的物理构造，不由自有优化器开关控制，不穿越 Filter/Limit 或关系域，不恢复已被 DuckDB 删除的表达式，也不做通用表达式去重。

投影保留原输入并追加内部键，消费者之后以 Projection 恢复原输出绑定、列序和宽度；父节点用 BindingReplacementGraph/ColumnBindingRewrite 更新，公共 ResultContract 不暴露新增列。Window 同规格函数按表达式对应同一组已计算键，保留分区列表的排列和重复 occurrence，不要求列表长度相同；易变 Window/Distinct 计算键明确拒绝，因为原生排序、partition hash 和 RANGE collection 的求值次数不能由单次共享推断。RANGE 端点中的相同 ORDER 操作数同步替换为键列，原始边界运算、offset、方向和类型校验保留；不将帧端点整体提前求值。

本构造仅处理现有普通消费者和原生 codec 已准入表达式。相关引用、未登记函数/中间类型，以及 GroupingSets/闭合区域专用来源和状态路径的限制继续保留；不代表任意表达式或复杂类型均已支持。

本地验证覆盖四类计算键消费者的完整编码及缺失绑定/越界键反例、公开输出宽度、计算 RANGE 边界和等价重复分区列表。真实 PG/双 Worker `physical-expression-keys` 的 11 个场景通过；受影响的 `physical-operators-first-batch` 23 个及 `physical-order-demand` 15 个场景通过（包含已有预期错误）。未运行上游测试、全库回归或易变键的实际执行验收。

### PP 输入合同与 Stage 读取方式

PP 定义消费域和分布要求，prepare 满足必要布局，RDD 派生并校验精确分区域。普通计算节点的 Stage 逐端口调用 `PartitionedPhysicalPlan::reads`，按其已声明的父逻辑分区取已选生产坐标；不再自行按 Broadcast Join 或 Range Route 的角色推断 partition 0/同号分区。`replicated_input` 仍要求唯一完整 Broadcast 域，普通同域读取保留生产输出的 Narrow/Shuffle/Gather 种类和 Exchange 身份。UnionAll 的拼域和同号分区路径都消费这份读取映射。拼域为各分支 occurrence 编译规范化片段，同号分区将缺失分支绑定为类型化空输入。Range writer 布局仍有专用展开。

Broadcast probe 的 PP 要求保持 Any，RDD 输出域精确沿用 probe；Stage 不额外限制为 Narrow。执行合同接受原有 Narrow、Shuffle 和 Gather 读取；若 probe 本身来自逻辑单分区 Broadcast，只允许一个完整消费者，不能把 probe 当 build 重复到多个任务。原有完整块覆盖、重复块拒绝、Exchange 身份/种类和 Shuffle 桶唯一归属校验继续生效；不更改 Worker 协议、布局选择、AQE 或恢复状态。

已知独立限制：显式 BroadcastRight 仍固定选择优化后逻辑 Join 的右侧。DuckDB 关系优化可能将 Left Join 调成 Right Join，导致固定 build 侧不能保留未匹配行而被拒绝；该设计保留这项安全拒绝，不修改原生优化配置或自动选择 build 侧。它与 probe 读取方式无关，归入后续显式策略与 Join 方向接线。

合同验证覆盖直接接在 Broadcast probe 前的 Hash/Gather/Broadcast Exchange：RDD 域不变、build 固定完整域、Stage 读取方式保持所选合同，缺块/重复块/错误 Exchange 读取种类均拒绝；三种输入均经双 Worker 执行与 DuckDB 对照。`native_physical_contract`、`native_physical_pipeline` 通过；`physical-input-reads` 的 7 个真实 SQL 正例及上述 2 个已知拒绝边界通过，`physical-operators-first-batch` 的 23 个既有场景（含预期错误）通过。

追加的旧 `typed_execution` 测试未通过：停在旧 Dataset/RDD 自动 Exchange 复用断言，未完成整项验证；其所检验的自动复用路径未在该设计修改，不为通过该断言恢复优化。未运行全库或上游测试，未外推任意 SQL/布局组合或恢复行为。

### 物理规格与原生片段的一致性

Sort、Limit、Window 在原生区域构造时保存 owned、只读的具体节点快照；Stage 请求另携带所选节点快照。encoder 在生成可执行片段前比较两者，输入键经各自 SlotBinding 归一到端口及 ValueId/类型/nullable/role/comparison，不比较可合法改变的 producer 身份与源列序。Sort 比较完整有序键序列、方向、NULL 与作用范围；Limit 比较可选数量、offset、角色与 required_order；Window 比较分组/排序、函数 RegionRef、帧模式、两端种类和 offset RegionRef、排除方式。函数和 offset 表达式归不可变原生区域所有，不额外复制 AST 或把表达式降成数值摘要。合成 Sort 没有原始 Region，故核对所选快照与实际构造参数；Range 的最终 Sort 采用同一冻结路径。

PartitionLocal 同样保存只读快照，并核对完整 LocalStep 列表及 input_order。改 Filter/Project 类型、增减步骤、换计算区域或改变必要输入顺序均不能继续编码旧模板；缺失 selected snapshot 明确拒绝。单步冻结合同继续保留；编码后的执行区域可由[窄链组合](#窄依赖与-mapreduce-执行区域)进一步组合。

Join 快照核对类型、完整谓词 RegionRef、有序左右键及 NULL 等值模式，Broadcast 另核对 build/probe 角色；普通及显式状态聚合核对完整有序分组列表、计算区域和完整有序状态签名。阶段由具体类固定。Values 核对 expression/seed/template_rows，Generator 核对 function/parameters/seed/result_type/inclusive_end/ordinality，SingleRegion 核对原因、计算区域和闭合描述。现有 Generator 仅准入固定 BIGINT generate_series，因此 inclusive_end=true；不据此开放 range 或一般表函数。

编码先保留已有阶段/状态签名诊断，再核对冻结计算；缺少 selected snapshot 不能绕过。seed 模式切换引起的输入数变化仍在结构校验拒绝，不能将此当作快照覆盖证据。计算核对允许合法 producer/槽位重绑；桶数/Hash、物理 Exchange 和 Task 布局继续由原有合同验证。

ClosedSubquery 冻结 mode/computation/correlation/null_aware/reject_multiple_rows/independent_evaluation/stream_port，保留原生 MARK 三值、SINGLE/Scalar 基数错误和完整 build 域。Range Bounds/Route 冻结 BoundsId、桶数、算法、完整排序合同及 bucket_output；这些字段参与固定 Range 模板，不能当成任意可变布局。独立 request.range 的角色、端口、键、桶数和桶列另与所选 Spec 核对。

Shared 没有原生计算 Region，故采用 session 的 NodeId→owned 节点快照表。冻结共享生产/读取身份、完整生产要求、occurrence、输入/输出端口、DatasetId、列身份及槽映射；encoder 核对 selected_node、node 描述和 FragmentInput 三份视图。prepare 可更换 schema 保持的 producer，不允许通过更换列身份或片段输入 Schema 偷换 SharedRead 的逐槽含义，也不伪造 Region。当前 Shared 输入仍要求完整列宽，未由此开放任意共享读取子集。

该快照仅存在于编译期，不新增 Worker 协议或执行策略。已有 TopN 精确 codec 合同、聚合状态阶段/签名与 GroupingSets 校验保留。差异在编译期明确拒绝，不返回部分执行计划，不新增重试/恢复、优化规则或 AQE。

合同测试 `native_physical_pipeline` 已覆盖合法 prepare producer 重绑、缺失快照、PartitionLocal 步骤替换/重复/计算区域及必要顺序方向/NULL/删除反例、Sort 键/方向/NULL/范围、Limit 数量/offset/角色/required_order、Window 分组/排序/帧/排除的编码反例；非法函数/offset RegionRef 在 typed 构造时拒绝。`native_physical_contract` 同时通过。SQL 验证复用 `physical-order-demand` 的 15 个 PG/双 Worker 场景和 `physical-multi-window` 的 10 个场景，均通过，覆盖隐藏键、嵌套切片、后续关系域以及不同窗口分组/排序/offset/帧模式/exclusion、交错输出和空输入。上述证据限本地固定依赖与所选形状，不代表任意 SQL 或全族规格审计已完成。

### 公共结果边界：可空性与名称对齐

`ResultContract.columns` 是公开描述视图，生产节点的 ValueId、type、comparison、role 和内部 nullable 证明保持不变。公开结果仅可将内部 nullable=false 放宽为 true；反向收窄仍须已有非空证明，不放松普通输入或中间输出的精确匹配。Stage 为选定结果的计算节点及 Union 根统一应用公共名称与 nullable，并设置仅存在于内部 lowering 的 `FragmentRequest.public_result` 标记；encoder 只在这个标记下接受该安全拓宽，类型和字段 ID 仍严格匹配。Gateway 的完整 descriptor equality 保留，没有通过忽略 nullable 绕过错误。公共结果现可按显式 SlotBinding 选列/重排，重复公共标签尚未开放。

来源证据为固定 PostgreSQL 17.4 `execTuples.c::ExecTypeFromTLInternal` 与 `tupdesc.c::TupleDescInitEntry`（表达式结果描述保守初始化 attnotnull=false）、`printtup.c` 的 RowDescription，以及固定 DuckDB v2.0.0 `count.cpp` 的 COUNT/COUNT_STAR BIGINT 非空结果和 `test/sql/aggregate/aggregates/test_count.test`。PG 还核对了 `src/test/regress/sql/aggregates.sql` 的 COUNT/分组场景。保留差异是 cspark 显式区分公开视图与分布式内部证明，不改变两引擎的计算或引入新类型；未运行上游测试。

闭合原生区域中的 COUNT/COUNT_STAR 也保留其非空证明：按原生列绑定穿过直接投影和 Filter/Limit/Order/TopN，不凭公共 Schema 收窄，也不跨越可能补 NULL 的 Join 或任意计算表达式。此适配另核对固定 DuckDB v2.0.0 的 `propagate_projection.cpp`、`propagate_columnref.cpp` 与 `test_count_star.test`；只传递已知 COUNT 语义，不复制统计优化器或改变聚合执行。`native_physical_pipeline` 增补普通、空及全 NULL 输入上的全局/分组 COUNT、COUNT_STAR 与宽 SUM 混合结果，以及伪造 SUM 非空声明的拒绝断言。

### 显式列槽映射的实现边界

`FragmentInput` 分开保存完整生产者 `source_columns/schema` 与消费者 `columns/bindings`。读取 Parquet 时仍按完整文件 Schema 精确校验，再用 SlotBinding 的 source→target 选择和排列列；不会把消费者子集当成实际文件。原生区域按冻结 ValueId/原输入槽重绑，并恢复透传算子的冻结输出槽序，避免 TopN/Limit/Window 等跟随新输入列序改变字段含义；局部 Projection 可以省略未引用的输入，仍被计算引用或隐式输出选择需要的字段不得删除；闭合区域仍要求其冻结代理所需列齐全。排序在完整来源上以限定列引用构造，避免重排后的目标别名误绑定源排序键。Hash/TopN 资格键继续使用生产者位置，不误用消费者 target ordinal。

公共 `result_bindings` 在原有计算（包括 Sort/TopN）之后由显式原生投影实现列子集/重排，然后应用 P0 的公开名称与安全 nullable 视图。内部计算和完整谓词不被省略。普通 Exchange 会按已选输入映射和输出值序编码；写桶键按输出 ValueId 重新定位，不复用生产者 ordinal。Union 的 BranchProjection 阶段按每个分支的完整源 Schema/SlotBinding 投影到 Union 声明 Schema，Concatenate 阶段只读取规范化后的中间输出并保留单个终端结果 Stage；两阶段在编译期 FragmentRequest/trace 显式标记。分支输入不伪装成已投影文件，不拓宽原来源 Schema；安全 nullable 拓宽只发生在 adapter 输出。不同列宽、重排和列子集不再要求共用一个源形状，同 producer 的重复 occurrence 保留独立 adapter 与 read_group。这是分支映射的语义合同；当前[Union 窄链组合](#窄依赖与-mapreduce-执行区域)可在独占且可证明的路径消除分支复制物化，不能证明的分支保留原实现。Range 的直接布局复用不能通过改 metadata 伪装列投影/重排，其输入证明仍受既有恒等限制；没有放松 Range/TopN 的资格核对。重复公共标签和自动最小列裁剪仍属后续合同；排序相关中间字段存活见下节。

依据固定 DuckDB v2.0.0 `ColumnBindingRewrite::ApplyToChild`、严格 projection-map 重绑与 `Planner::VerifyPlan`：只重写当前父子边界；不全局改写新后代。阅读 `projection_pullup_projection_map.test`、`common_subplan_projection_map.test`，并核对本项目 `source_key`/TopN/Range 的来源位置证明。未运行上游测试，不宣称迁移了上游列裁剪优化。

### 内部字段需求与顺序传递

构造阶段在多窗口拆分之后保存根公开 bindings，再按已有 LP 的字段需求和完整 SQL 顺序处理树；这属于必须满足的结构构造，不是自有优化规则。Project 只为尚未输出的排序键追加已计算值的直接引用；Filter/Order 按 binding 保持原 projection-map 选择，再追加仍需的键。既有公开槽序保持为前缀，原字段 ValueId/role 不因“隐藏”而改变，不复制原排序表达式或改变其求值次数。Limit 消费完整顺序，不能在中间裁键后只按可见前缀排序。

Join、Aggregate、Window、Set、Distinct 等关系域停止继承输入顺序；新增边界投影按原输入 binding 序恢复列，保留内部 Sort/Limit 已确定的行集合，不把内部列变成去重/集合比较字段。物化 CTE producer 同样在边界恢复其原公开签名，SharedRead 不继承生产文件顺序；CTE continuation 可以保留自己的输出顺序。边界投影明确停止顺序需求，不能随后又把刚裁掉的键补回。父子引用和 projection map 通过固定 DuckDB 的 ColumnBindingRewrite 重绑，不能按变化前的 ordinal 猜测。

`LocalRegionSpec.input_order` 适用于单个 Project 或 Filter：输出保留全部键和值证明，derive 显式输出顺序；`partitioned_order` 明确选择逐分区有序消费，输入要求为 Any 分布加完整局部排序键，保留按实际输出 ValueId 重映射的原分区布局。未选择该标志的有序程序仍要求 Single。没有该要求的普通 Local 不宣称有序；已有完整 Hash 元组可在独立开关控制下沿 Filter/直接列 Project 和合法保留侧 Hash Join 传播以省略已满足要求的 Exchange，见[分区利用合同](../reference/optimizer-framework.md#已有单键-hash-分区利用)。每个物化消费者仍通过 FragmentInput.ordering 重建所需排序，不把 Single 或 Parquet 行序当作自动证明。根 ResultContract 的完整顺序可以引用内部列，公开列通过保存的根 bindings 映射到扩展输出，编码最后才移除内部列；替代了原先只允许终端 Project 的 opaque 顺序特例。

固定源码证据：DuckDB v2.0.0 的 column_lifetime_analyzer.cpp、plan_select_node.cpp、logical_filter.cpp、logical_order.cpp、column_binding_replacer.cpp，以及 test_order_by.test、projection_pullup_projection_map.test；另核对 PhysicalProjection/PhysicalFilter 的逐批投影和选择行为。Spark v4.0.1 官方 [ProjectExec/FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala)、[AliasAwareQueryOutputOrdering](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/AliasAwareOutputExpression.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 及 PlannerSuite 的顺序前缀/缺排序测试。采用其显式需求、别名重绑及必要 Sort 约束；cspark 额外保留完整隐藏键直到正确消费边界，而不是把可见前缀冒充完整语义顺序。不引入 Spark JVM、优化规则或文件行序假设，未运行上游测试。

## 窄依赖与 Map/Reduce 执行区域

普通窄依赖不是 Stage 或文件边界。分布式节点与字段/输入域合同继续保留；Stage 展开应沿同分区依赖组成一个 Map/Reduce 原生区域，仅在真正 Exchange 及结果交付边界发布输出。当前跨 Task 共享发布的遗留限制见下文。广播 build 独立准备，probe 上的连续 Source/Filter/Project/广播 Join 留在同一任务中。排序/聚合的节点内阻塞与 spill 由 DuckDB 处理，不据此逐算子建立分布式文件交接。

Stage 生成采用 Spark v4.0.1 的 NarrowDependency 连续执行、ShuffleDependency 划 Stage 原则。master 先保留逐节点冻结计算与 RDD 分区映射作为编译期合同记录，沿普通依赖收集执行区域，再生成可调度的 Stage/Task；编译期记录不发布输出、不拥有 Attempt，也不成为运行时第二份输出账本。Exchange 生产侧计算直接接既定 writer，读取侧成为下一区域的外部输入；SharedBoundary 不自动形成发布边界：全部窄依赖消费能汇入同一个最终 Task、每个生产分区唯一对应该 Task 时，保留一次原生 CTE 生产与独立读取。相同生产分区到多个消费者的唯一窄依赖映射，可合并为一次原生共享生产与多个实际 Shuffle sink；各端口独立保存 Schema、布局和桶域，整个 Attempt 共同提交、失败、取消及重试。合并必须保持 DAG 无环及原始并行分区数。跨 Exchange 仍沿用 Shuffle 发布；不能满足分区映射或存在全局屏障回流的分支不强行融合，尤其 Range 须保留同一数据供屏障后路由重放。多输出恢复约束见[共享计算合同](../work-items/native-task-multi-output.md)。Sort、Limit、Join、Aggregate 的本地阻塞不单独形成 Stage。

连续区域生成是必经步骤，旧 `--narrow-pipeline` 开关与可选两两组合器已经删除。区域收集不读取广播阈值或重选物理算子；已有 Hash 分区利用、自动广播及 Exchange 复用仍分别由原开关控制。普通 Union 按分支分区域生成 Task 变体；含共享引用且窄依赖父分区 ID 有完整包含域的分支，在对应分区内组成原生 Union/CTE，避免因分支重编号另写普通中间文件。两种路径均保留 occurrence 和袋次数，逐端口保留独立来源，不把该配对当成 Hash/排序保证，也对缺失分支显式提供带类型空输入，不对无法证明包含关系的域强行配对。证明与源码依据见[共享 Union](../work-items/native-task-multi-output.md#共享-union-的非-shuffle-文件复现与闭合)。多输入区域在单个 Task 中同时绑定其全部输入。范围排序的实际路由/边界合同继续由既有校验负责；不能用编码能力不足或片段大小超限无声增加文件边界。

master 编译先保留受检叶计算引用和只读区域图，窄依赖及多输出组装完成后，才为最终区域变体生成封套；不为随后被展开替换的中间区域生成 wire payload。叶编码、融合准入和最终区域完整校验保持，单叶沿原片段路径。详细范围与依据见[执行对象共享记录](../work-items/execution-object-sharing.md#最终区域封套的延迟生成)。

物化 CTE 的 LP 定义和引用由绑定后的 table index 关联。Draft PP 为每个生产者建立唯一 `SharedBoundary`，每处引用建立 `SharedRead`，以独立 occurrence 和输出值身份重绑列。PP 校验生产者引用及 occurrence 唯一性。Prepared PP 只传递槽位绑定能证明的分布，物化读取不继承扫描顺序。RDD 为各引用建立同分区窄依赖。EP 根据读取映射判断生产者能否留在同一执行区域，跨分布式边界时沿现有发布合同交接。Spark v4.0.1 在逻辑优化末尾按 CTE ID 绑定引用，并用 Repartition 提供物理复用边界，逐引用重绑输出。其测试直接检查物理计划中的 ReusedExchangeExec。cspark 对应保留生产者身份、各次引用的绑定和物理复用边界，分区内共享继续由 DuckDB 原生 CTE 承接。未运行上游测试。[SparkOptimizer](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkOptimizer.scala) · [ReplaceCTERefWithRepartition](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/ReplaceCTERefWithRepartition.scala) · [CTEInlineSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/CTEInlineSuite.scala)

区域构造统一使用受检计算工厂 `make_native_region_base`。AQE 原生接纳仅接收已有受检计算，直接读取其不可变区域及子计算证据；不再并传裸片段，也不在入口补建缺失或不匹配的计算。实际改写时才构造新区域，编译期融合图仍由原编译阶段持有。

原生格式26 / Task36 携带区域内的拓扑计算图与逐端口内部/外部绑定。每个计算保留原有片段的完整类型、字段和分布证明；master 将区域展开为仅用于校验的计算记录，复用现有完整域、Hash/广播、重复读取和桶归属检查，校验记录不进入调度。Worker 逐片段核验原生载荷并重绑内部边，最终得到一棵 DuckDB 计算树，只执行一次；内部输出不发布文件或登记 ProducerPartition。内部共享节点具有显式 shared 标记，Worker 将其恢复为一个原生 LogicalMaterializedCTE 及独立 LogicalCTERef；重绑与 DeepCopy 只重定位原生列索引，不能复制 producer。内部边交接原生列类型，必要列适配仅发生在真实 Task I/O。绑定上下文沿 DuckDB QueryEnd 退出后释放，不能在扫描使用期间提前销毁，也不拖到持有 Worker 状态锁的断开阶段。一个区域 Task 失败重做整个区域，只验收完整 Attempt。

实际核对固定 DuckDB **v2.0.0**（归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `plan_cte.cpp`、`physical_cte.cpp`、`logical_materialized_cte.hpp`、`logical_cteref.hpp`、`logical_operator_deep_copy.cpp` 及 `test_materialized_cte.test`。采用原生 producer/consumer、内部缓冲及 STOP_WHEN_UNCONSUMED/副作用完成语义；不在 cspark 实现消费者缓存、强制排空或逐行函数。另核对 Spark **v4.0.1** 的 [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的窄依赖遍历/Shuffle 父 Stage 与 `DAGSchedulerSuite.scala` 的混合依赖、Shuffle FetchFailed 测试；保留既有 Exchange 恢复，不移植 Spark RDD iterator 或缓存重算语义。未运行上游测试。

当前实现仍复用既有文件 Exchange、任务输出 writer、取消及 FetchFailed 恢复权威。与 Spark 的 RDD iterator 链不同，Worker 执行 DuckDB 原生树；与 DuckDB 内部 pipeline 不同，cspark Stage 表达分布式发布和调度边界。新区域实现的验证需以本次 runner 报告为准，原可选组合器的历史通过记录不作为新制品的通过证据。

本轮实际核对 Spark v4.0.1 `DAGScheduler.getShuffleDependenciesAndResourceProfiles`、`ShuffleMapTask.runTask`、`ResultTask.runTask`、`MapPartitionsRDD.compute`，以及 DAGSchedulerSuite 的直接 Shuffle 父依赖、one-to-one 与迟到 FetchFailed 场景；DuckDB v2.0.0 核对 `PhysicalOperator::BuildPipelines`、`PhysicalJoin::BuildJoinPipelines`、`AggregateStateSerialization`、`LazyMultiFileList`/`GlobMultiFileList` 持有的上下文及 `Connection`/`ClientContextState` 生命周期。采用依赖划界、区域整体任务执行及既有 Attempt/FetchFailed 约束，沿本项目冻结片段和文件 Exchange 适配，不引入 Spark JVM iterator、广播对象、跨 Job 缓存或新的恢复权威。未执行上游测试，未迁移上游完整调度、资源或 spill 实现。


Worker 在 `restore_native_task` 完成文件绑定与计算合同校验后，将已选 ComparisonJoin 降低为连接私有的 `LogicalExtensionOperator`。扩展向局部优化器暴露输入和条件表达式，但不重新暴露可任意重排的关系 Join 图；类型、列绑定（含左右侧与残余条件）及最终物理算子均委托固定 DuckDB 原生 Join 实现。已选输出 projection map 的完整输入布局作为显式依赖保留，不能由通用裁列改写隐藏的位置。其他局部表达式、过滤和输入优化保持可用，不修改共享数据库的 optimizer 配置，也不按 SQL、表名或统计阈值选择保护。输出使用独立列绑定域，父节点按 DuckDB `ColumnBindingRewrite` 重写；原生 Join 解析输入条件后恢复扩展输出域，避免通用统计传播把输入非空事实穿透外连接的 NULL 扩展。该扩展仅存在于执行连接，不进入冻结片段图或线协议；执行区域生成不提供关闭开关。

本次适配实际阅读 Spark v4.0.1 [CollapseCodegenStages](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala)、[BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) 及 `WholeStageCodegenSuite` 的广播重复行、连续 Join、外连接残余条件和 semi/anti 场景：采用物理连接选定后再组合执行的边界，不迁移 JVM/codegen。DuckDB v2.0.0（源码包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）实际阅读 `LogicalExtensionOperator`、`ColumnBindingResolver::VisitOperator`、`PhysicalPlanGenerator::CreatePlan`、`plan_comparison_join.cpp`、JoinOrder 的 `RelationManager`、BuildProbeSide、RemoveUnusedColumns、ColumnLifetimeAnalyzer、`StatisticsPropagator::PropagateStatistics(LogicalJoin)` 和 `ColumnBindingRewrite`，以及 `test_recursive_join_order_guard.test` 和 `test_disable_build_side_probe_side.test`。采用标准扩展、原生绑定及物理 Join；保留 cspark 已选连接关联，由 DuckDB 管理局部算法、执行内存和 spill。未修改固定内核或运行上游测试。验证结果另见本次报告，不能将规则分析或 EXPLAIN 视为完整 SQL 执行通过。

实际阅读的固定上游为 Spark v4.0.1 的 DAGScheduler::getShuffleDependenciesAndResourceProfiles、MapPartitionsRDD::compute、UnionRDD::getDependencies/compute，以及 DAGSchedulerSuite 的 trivial shuffle with fetch failure、RDDSuite 的 SparkContext.union 重复分支/分区测试；DuckDB v2.0.0 的 LogicalOperatorDeepCopy（含绑定替换）和 CTE inlining、full outer join union 测试。采用窄依赖连续执行和 Union 父分区映射，保留 C++ master 的现有 Attempt/恢复权威与 DuckDB 局部执行；未迁移 Spark JVM、whole-stage codegen，也未执行上游测试。

## 可组合的计算身份与 Shuffle 读取修订

状态：通用机制已实现；本机聚焦、AQE on 原始99条及三机 Q60 四组对照已完成。本节扩展既有执行区域和单输入读取修订，不增加优化器、调度或恢复权威。

- 计算身份由 native bridge 独立分析，Exchange 复用消费分析结果。按固定来源袋、原生表达式、输入端口/列位置、节点语义和输出映射自底向上规范化；使用固定 DuckDB 的表达式 Equals 比较规范化输入引用，不以 SQL、表名、payload 摘要或统计证明等价。Join 类型、全部条件（含残余/NULL 比较）及输出映射参与身份；未知、易变、副作用或求值边界不共享。完整值比较避免摘要碰撞授权。
- Shuffle 读取以输入端口、Exchange、分支读取域和原始桶区间描述，计算变体与 Task 编号不充当分布证明。同一计算的协同分区输入必须共用区间，完整广播输入不参与桶合并；Union 分支独立形成组。Stage 后接输出 Exchange 不影响读取资格，原输出 Hash 规则和桶数保持不变。
- 读取合同从组合后的真实计算与输入图统一推导、保存并严格校验；不因窄链/Union 变换清除优化资格。未知算子、缺失分区证明、局部 Top-N/Range 等计算给出明确跳过原因。关闭 AQE/coalesce 仍保留合法原始桶和执行路径。
- 独立组按各自完整选中物化逐次修订，兼容组一起修订。每次候选仍经现有纯选择器和 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划与未启动域，再沿现有安装流程生效；不改已运行 Task。输出 Exchange 的生产 Task 减少后，所有未启动消费者引用按真实剩余生产 Task 重映射并去重，原桶身份不变。无法保持 Narrow 消费域时保守拒绝。

固定依据：Spark v4.0.1 QueryPlan.doCanonicalize/sameResult、ReuseExchangeAndSubquery、CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads、AQEShuffleReadExec.partitionSpecs；测试依据为 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用及 AdaptiveQueryExecSuite 的合并读取/复用/开关断言。DuckDB v2.0.0 BoundColumnRefExpression/Expression::Equals、ExpressionIterator 和 LogicalComparisonJoin 提供固定绑定及表达式比较。采用计算规范化、输入兼容组及读取安排独立于输出 Exchange；保留本项目 C++ master、文件 Shuffle 与逐候选核验，不迁移 JVM 或完整 Catalyst 规则系统。上游测试仅阅读，不执行。

改动归属：native_planning 的计算身份与复用；公共 plan 的分支读取合同/编码/校验；master planning 的按统计合并和输出引用重映射；Coordinator 的独立组激活与诊断。Worker Task 计算和输出协议不扩展。验证覆盖独立与协同输入、重复/NULL/空桶、变体/输出 Exchange、开关组合、损坏/陈旧证明、真实 Worker 结果与安装围栏；最后用三机原始 Q60 比较优化命中和性能，不按其编号选择任何路径。

## 2. 计划分层与职责

```text
PG analyze/rewrite Query → owned 语义/身份/参数
  → DuckDB LogicalPlan：绑定、关系优化后的关系语义
  → cspark 分布式 PhysicalPlan：选定物理算子、Exchange、输入输出合同
  → RDD 分区具体化 → Stage/Task + DuckDB 局部逻辑片段
  → Worker 固定输入 → DuckDB 本地 PhysicalPlan → 执行及候选输出
```

| 层次 | 输入和产物 | 决策权与禁止事项 |
|---|---|---|
| LogicalPlan | DuckDB 原生逻辑树、完整输出类型/字段及来源绑定 | 关系语义与优化归 DuckDB，兼容例外沿既有桥接；不创建 Worker/Task，不复制 Catalyst/自有 Analyzer |
| 分布式 PhysicalPlan | 从逻辑树选择出的具体物理节点、显式 Exchange、属性、局部区域引用 | 唯一决定分布策略、build 侧、聚合阶段、全局顺序实现和发布边界；不能只保存原逻辑树等待 Stage 层再决定 |
| RDD / Stage / Task | 已确定的物理图落实为源 Split、父分区映射、片段和输出规格 | 具体化、校验和展开；不能重新选择 Join 策略、聚合分解或添加隐藏的物理执行方案 |
| 调度与运行 | 选择 Worker/Attempt，解析选中输出和物理位置 | 保持原有状态权威、资源、取消和恢复合同；不依据方便派发而改变计划语义 |
| Worker / DuckDB 本地 PhysicalPlan | 固定片段和输入，生成本地算子及执行管线 | Scan/Join/Aggregate/Sort、向量化、内存和 spill 继续由 DuckDB 执行；局部优化不得改变全局输入域或输出合同 |

### 2.1 分布式与本地物理计划的边界

本设计不先取得 DuckDB PhysicalPlan 再替换节点。固定 DuckDB 的物理计划使用 arena 管理算子引用，并接入本地 Source/Sink、Pipeline 和运行上下文；原生逻辑片段继续作为跨 Worker 的计算描述，本地物理对象不跨进程传递。这是接入边界选择，不是认定物理计划扩展在技术上不可行。

cspark 的物理算子负责描述分布式实现并提供 lowering 合同，不重写本地 Hash 表、探测、排序或聚合执行。交换方式与本地 Join 算法是两个维度：Broadcast 也可配合本地 Hash Join；按 Hash 分区不等于已强制局部 Hash Join。因此首期使用 `HashPartitionedJoin` / `BroadcastJoin` 设计名。若以后声明 `ShuffleHashJoin`，须证明本地 Hash 算法确实被固定，不能只改名字。

### 2.2 基本概念与关系（设计合同）

先固定概念，再定义算子；下面的定义适用于整个节点目录，不因某个节点暂未实现而留白。SQL 表、关系输出、执行分区和物化文件是不同对象，不能共用一个 ID 或“分区数”代替。

| 概念 | 定义与拥有者 | 与其他概念的关系 |
|---|---|---|
| LogicalPlan / 逻辑算子 | DuckDB 持有的关系语义图，输出已定型 | 物理选择引用其语义；一个逻辑节点可展开多个物理节点，多个局部逻辑节点也可组成一个区域 |
| PhysicalPlan / PhysicalNode | cspark 唯一的已选分布式方案图 / 图中一种具体实现 | 节点是描述，不是运行实例；不含线程、可变 Hash 表或 Attempt 状态 |
| Dataset / 输出关系 | 某个输出端口产生的类型化关系，含有序列槽、值身份和行袋语义 | 关系不要求已物化；DatasetId 标识该输出关系，不是 Catalog TableId 或 RDD ID |
| Value / 输出列槽 | ValueId 标识本次编译中的已绑定值；列槽标识它在某个输出中的出现位置 | 一次投影可以输出同一值两次；需用 `(OutputRef, ordinal)` 区分列槽，不能要求 ValueId 在 Schema 中唯一 |
| 表字段 / 值来源 | 表字段身份属于固定来源；Value 的来源是编译期 provenance | 两次扫描同一表的相同列不自动成为同一关系值；直接别名可传递来源，计算表达式产生新值，不凭名字推导相等 |
| InputPort / OutputPort | 节点消费/生产数据的带 Schema 端口 | 输入引用唯一生产 OutputRef 并保存位置/值映射；多个输入可以引用同一生产端口，消费次数不能丢失 |
| Edge / Dependency | Edge 是物理图输入引用形成的连接；Dependency 是具体化后的父分区读取关系 | 一个 Edge 可展开成多个父分区读取；共享完成的控制依赖必须明确标为控制，不伪装为数据列 |
| SourceBinding / Snapshot | 此次读取的固定来源及版本/范围合同 | Source 引用它；快照身份、文件路径、SQL 别名和统计不是同一权威 |
| Partitioning / Ordering | 已选输出分布和分区内顺序的保证 | 绑定输出端口和语义合同；输入要求不等于输出事实，Hash 不表示排序 |
| Exchange / Layout | Exchange 是重组完整输入域的物理节点；Layout 描述其桶/分区组织 | Hash/Broadcast/Gather/Range 是不同合同；Exchange 不是网络连接、文件或 Stage 本身 |
| Partition / Split / Bucket | Partition 是某派生 RDD 的计算分区；Split 是固定源读取范围；Bucket 是 Exchange 布局域中的目的桶 | Source Partition 可包含多个 Split；Task 可能读取多个桶；桶数不等于 Worker 数或所有阶段的 Task 数 |
| NativeRegion / Fragment | Region 是 session 中的局部逻辑模板；Fragment 是绑定输入合同后可传递的 owned 编码 | 物理节点引用区域；融合后一个片段可含多个节点。RegionId 不进入跨进程运行合同 |
| Stage / Task / Attempt | Stage 是按依赖组织的工作阶段；Task 是固定分区工作；Attempt 是一次运行尝试 | Stage/Task 从物理计划展开，运行层才选择 Attempt/Worker；不能用节点 ID 当任务 ID |
| Manifest / Materialization | Worker 候选输出清单 / master 选中输出的物化事实 | 位于运行层；计划输出不代表已有文件，复用或读取不能仅凭计划身份授权 |
| ResultContract | 根输出 Schema、列槽映射、行袋和显式顺序/切片合同 | 不是 Result Stage，也不是客户端游标；消费和表提交归原组合/运行职责 |

```mermaid
flowchart TD
    L[DuckDB LogicalPlan] -->|构建| P[PhysicalPlan]
    P -->|拥有| N[PhysicalNode]
    N -->|生产端口| D[Dataset / 列槽 / Value]
    D -->|输入引用 Edge| N
    N -->|要求与保证| A[Distribution / Ordering]
    N -->|RegionId| R[NativePlanningSession 中的 Region]
    P -->|具体化| G[RDD / Partition / Dependency]
    G -->|展开与区域编码| T[Stage / Task / Fragment]
    R -->|片段工厂| T
    T -->|调度| X[Attempt / Worker / DuckDB 本地执行]
    X --> M[候选输出 / 选中物化]
```

图中 N→D→N 表示不同生产/消费节点的引用关系，不允许实际物理图有环。SharedRead 只能引用拓扑上已定义的非递归 SharedBoundary；递归 CTE 不在本设计范围。

### 2.3 基数、求值与共享的公共合同

关系默认是无序行袋，重复行和空输入有语义；没有 ORDER BY 不承诺结果行序。`ConsumptionDomain` 明确 `PerPartition / CoPartitioned / Complete / ReplicatedBuild`，不能仅以“有输入”表示已经获得完整域。每个实际输入只按边合同消费，多个相同引用保留 SQL 要求的重复次数。

列槽序号为 0-based，ValueId 为图内非零值身份。输出的 ValueId 列表允许重复；输入映射使用源列槽与目标列槽，并同时核验 ValueId/类型。重复 ValueId 不使两个重复行去重，两个不同 ValueId 也不自动证明值不等。原生 ColumnBinding 的映射是区域上下文中的多项映射，不能要求一个全局 ValueId 只有一个 DuckDB 绑定位置。

纯局部融合不能改变 CASE/子查询、异常和有限消费的显式求值边界。共享只在显式 SharedBoundary 上发生：多个消费者读取同一次完整生产的结果；如果语义要求分别求值，就保留独立生产区域。统计、结构相似和单个父节点引用不授权自动共享。取消/重试时的实际发布和输出选择不进入这些编译对象。

## 3. PhysicalPlan 与物理算子结构

下列为目标设计名，不是已存在的类或 wire API。PhysicalPlan 是有向无环图而非必须为树，以表达显式共享边界。它是唯一的分布式物理工作定义；不在 DatasetGraph 旁再建立长期双份可变物理图。

| 结构 | 必需内容 |
|---|---|
| `PhysicalPlan` | 编译/修订身份、节点集合、根输出端口、固定来源引用、全局结果合同和原生区域引用；根不得残留未选择的逻辑 Join 或占位实现 |
| `PhysicalNode` | 节点 ID、具体 kind、输入输出端口、Schema/值映射、到逻辑节点的追溯、已选实现参数、要求/保证、原生区域 ID、必要能力与决策理由 |
| `PhysicalEdge` | 生产节点输出与消费输入的显式连接、消费次数/共享身份；Shuffle/Broadcast/Gather/Range 为显式 Exchange 节点，不是边上的隐含默认行为 |
| `NativeRegion` | 规划上下文拥有的 DuckDB 局部逻辑子图及入口/出口绑定；公共描述仅存 owned ID。保持不可变或复制后改写，不用裸指针跨协议 |
| `LoweringResult` | 物理端口→RDD/Stage/Task/片段端口的完整映射与验证证据；具体任务数可由 Split 决定，但不能改变物理实现 |

节点目录和参数合同先完整定义，运行能力随后逐类接通；不按 DuckDB 每个逻辑节点复制一个物理节点。连续分区内 Filter/Project 可以组成 `PartitionLocal` 区域；Join、聚合阶段、全局排序/Limit、窗口分布、Exchange 和共享发布边界必须显式可见。`SingleRegion` 是对已准入完整域计算的明确实现，不能成为隐藏另一套分布式规划的黑盒。

| 物理节点族 | 选择后固定的合同 | lowering 的工作 |
|---|---|---|
| Source / PartitionLocal | 固定源、范围/Schema；分区内逻辑片段及字段映射 | 用现有扫描策略生成 Split，将局部计算绑定到输入，允许合法窄依赖融合 |
| HashPartitionedJoin | Join 类型/完整条件、两侧键映射、共同布局、桶数；本地算法由 DuckDB 选择 | 消费显式 Exchange/已证明布局，构造配对分区输入和本地 Join 片段，不再选广播 |
| BroadcastJoin | 合法 build/probe 侧、完整广播域及分发方式 | 完成生产准备、完整广播读取及 probe 分区任务；不把广播当普通重复行袋 |
| CompleteAggregate / PartialAggregate / FinalAggregate | 分组键、聚合阶段、状态和最终值类型、现有合并资格 | 生成已有 DuckDB 聚合/状态片段；Exchange 在物理图已明确，不在此重新判断是否分解 |
| Sort / TopN / Limit / Window | 局部或全局范围、顺序、NULL、offset/帧及输入要求 | 生成已选局部/全局步骤；全局 LIMIT 不直接逐分区执行；局部排序不得冒充全局交付顺序 |
| Exchange | Hash/Broadcast/Gather/Range、完整输入域、键/布局、输出 Schema | 展开生产输出和消费依赖，使用已有 Shuffle/发布机制 |
| SingleRegion / SharedBoundary | 完整域、求值/共享次数及发布合同 | 接通时使用完整域 DuckDB 区域与显式共享；未接通则明确拒绝 |

### 3.1 与 Dataset/RDD 的关系

`PhysicalPlan` 是分布式物理图，PhysicalNode 表达物理算子，Dataset 表达输出关系和端口；计算使用原生区域引用。

PhysicalPlan 在交给 RDD 前必须完成策略选择、Exchange 和语义所需排序。RDD 不是新的计划决策层，而是物理计划的分区具体化表示。Stage/Task 是展开产物，已有 `ExecutionPlan` 名称继续表示这一可执行任务图，不直接重命名为 PhysicalPlan 混淆两个层次。

### 3.2 Join 示例

```text
LogicalPlan：Join(A, B, Inner, A.k = B.k)
                  ↓ 确定性物理选择与合同准备
PhysicalPlan：HashPartitionedJoin(k, N)
                ├─ HashExchange(A.k, N) ← Source(A)
                └─ HashExchange(B.k, N) ← Source(B)
                  ↓ 分区具体化与 lowering
Stage/Task：左右生产 Task 分桶；Join Task i 读取两侧所有生产者的桶 i
                  ↓ Worker 输入绑定
DuckDB 本地 PhysicalPlan：执行该片段的 Join，输出分区结果
```

分布式 Join 算子的 lowering 定义如何展开，但 Exchange、端口、分区覆盖、编码和依赖构造使用公共设施，避免每个算子重写调度器。需要另一种执行方式时，必须先产生另一份有效物理方案，不能由 Task 构造分支暗中替换。

### 3.3 确定性物理选择

确定性物理选择遵守以下合同；具体支持范围由能力矩阵维护，新增策略不得改变输入域或计算语义。

| 项目 | 确定选择 |
|---|---|
| 唯一图 | 直接将 DatasetGraph 的物理职责演进为 `PhysicalPlan`，保留 Dataset 输出关系值，DatasetOperator 的决策进入 `PhysicalNode`；不增加旁路镜像图，不为旧图建设兼容适配 |
| 算子形式 | C++17 轻量节点类体系：抽象 PhysicalNode、按输入形状复用的辅助基类、具体 final 节点及 typed Spec。PhysicalNodeKind 由具体类固定返回；不使用 kind+variant 作为内存节点模型。节点只拥有计划描述，不拥有执行状态；取舍见第 3.9 节 |
| 规则组织 | 原生桥接按逻辑类型分派到物理节点构造器；master 的合同准备统一插入 Exchange/必要顺序；lowering 用外部 typed visitor 访问已选具体节点。构造、合同准备与展开不互相选策略，未接通目录项保留显式拒绝项 |
| 原生载荷 | 图只存 `RegionId`，桥接会话持有逻辑模板、表达式与绑定映射；物理节点参数中的键/类型必须与模板一致。模板不是第二份物理图 |
| 编译状态 | `DraftPhysicalPlan` 可变，仅由物理构建/准备持有；`PreparedPhysicalPlan` 通过完整结构校验后生成，只读交给 lowering。禁止直接用 Draft 构造 Stage/Task |
| 下层工作 | RDDGraph 是 PreparedPhysicalPlan 的派生产物，必须保存物理来源映射，不是策略权威。ExecutionPlan 只表示 Stage/Task 产物 |
| 首期默认 | 普通等值 Inner Join 固定双侧 Hash Exchange；聚合固定 complete，分组按键 Hash、全局 Gather；全局排序/Limit 固定 Gather。无需自动广播、partial、Range 或属性消除即可完成首条架构链 |
| 未支持形态 | 返回明确能力错误，不得生成占位成功计划或另选隐式编译链 |

扩充节点必须通过同一 Prepared 边界；未具备构造和执行证明的键、类型或布局明确拒绝。

### 3.4 标识、端口和参数的字段合同

| 值 | 字段/约束 |
|---|---|
| `PlanId` / `Revision` | 编译身份与查询内修订分别保存；不同编译的引用不可混用 |
| `PhysicalNodeId` / `DatasetId` / `RegionId` / `ValueId` | 独立类型，图内非零唯一；0 表示无引用，不以数字恰好相同推断对应。RegionId 仅在拥有它的 session 中有效 |
| `OutputRef` | `(node_id, port)`；port 可为 0。输入保存该引用，输出保存 DatasetId/Schema/有序 ValueId 列表（允许同值重复列槽）；边由输入引用推导，避免同时维护可变 children 与 edges |
| `InputPort` | 节点内唯一 port、producer OutputRef、值映射、消费域、InputRequirement；同一表的不同关系出现有独立来源绑定，重复引用不自动去重 |
| `ValueBinding` | 输出 ValueId 对应完整类型/NULL；映射到 session 内实际 ColumnBinding 和区域输入位置。别名沿直接值映射，派生表达式分配新 ValueId；外连接 NULL 扩展等改变类型/NULL 合同的输出也分配新值并保留来源映射；名字、树路径和局部列序号不能替代稳定身份 |
| `SourceSpec` | 固定 SourceId/快照/Schema、源范围集合引用与出现次数；位置可用于读取，不成为计算等价依据。空源具有类型，不创建虚假的文件路径 |
| `JoinSpec` | join_type、两侧输入端口、完整谓词 RegionId、左右键 ValueId 对、Hash 合同、桶数；Broadcast 另外明确 build/probe。分区键必须具备同域等值证明，保留全部残余谓词 |
| `AggregateSpec` | complete/partial/merge/final、分组键及输出映射、聚合模板 RegionId、输出 Schema；非 complete 还需状态 Schema/codec 标识。未知状态不当最终标量 |
| `OrderSpec` / `SliceSpec` | 有序键/比较语义/方向/NULL、局部或全局范围；limit/offset 保持绑定值与越界检查。不得把窗口帧误作结果 LIMIT |
| `ExchangeSpec` | kind、数据输入、输出 Schema/ValueId 映射、Hash 合同/桶数或 Range 证据、完整域；不保存 Worker、Attempt 或当前物理块位置 |
| `ResultContract` | 根 OutputRef、公开 Schema/输出映射、行袋及顺序/切片合同；数据写入/结果发布依旧归入口及运行层，不在物理节点里提交表 |

具体节点类与其 typed Spec 必须一一匹配，kind 由类固定而非调用者指定，Join 两输入、Exchange 单数据输入、Source 无输入；未支持的共享多根图显式拒绝。图无环且根可达，悬空引用和未引用的旧分支不能藏在交付图中。准备完成前每个节点均有具体实现，不以“Unknown implementation”通过。

### 3.5 原生区域持有与字段改写

`NativePlanningSession` 在桥接内拥有 Database/Connection、优化逻辑树的受控副本、区域模板和值映射；构建返回 move-only 会话与 owned Draft 图。区域切割后边界由输入代理替换，模板记录真实谓词/表达式，不能靠公共键字段重建完整 Join 语义。重复输出经列槽保持，不用 ValueId 去重；新增表索引由固定 Binder 分配，不用自增公共 ValueId 代替 DuckDB 表索引。

公共图拷贝不拷贝原生对象，图上的 RegionId 与 session 身份绑定；不能把某次编译的图交给另一 session 编码。会话至少活到所有 Stage 片段编码完成，随后输出 ExecutionPlan 完全拥有 payload，允许销毁 session。局部物理计划的创建继续在 Worker 连接内完成。编译异常销毁该设计产物，不安装半成品。

### 3.6 完整物理节点目录与共同合同

“完整”限定为本项目当前已知 SQL 计算族及本方案的分布式支撑节点，不代表 Spark/DuckDB 全部功能。目录对每个族给出可选定的具体实现和拒绝边界，不是只列 enum。每类节点必须明确具体类、参数形状、构建/校验分派和拒绝边界；尚未明确的扩展只写目标与待解问题，不预造执行机制。

每个节点合同统一包含：`kind/参数 → 输入数与消费域 → 语义载荷/输出映射 → 输入要求 → 输出保证 → lowering/边界 → 非法/未恢复处理`。表中的 Schema、完整类型/NULL、值映射、模板/session 身份、完整域和公共错误合同继承第 3.4、5.4 节。输出基数由 DuckDB 语义决定，不要求新增估算器。输出保证只声明下表允许的内容；没有声明的属性为 Unknown/无顺序，不能自动继承。

`kind` 对应下列 28 项；`Exchange.kind`、JoinType、阶段角色和集合模式是有界参数，不再为每个 SQL 函数或每种 Join 保留侧复制类。与旧 LocalNodeKind 不是逐名一对一关系。

#### 3.6.1 来源与分区内计算

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O01 Source | SourceSpec；0 输入、1 输出，固定源 Schema/值槽 | 输入无；输出分布未知，只有经来源布局证明才可增强；无 SQL 顺序 | 固定范围→Source Partition；重复范围保留，来源不完整拒绝，不访问 latest |
| O02 Empty | 公开 Schema/值槽；0 输入、1 个零行袋输出 | Single 的显式空分区；无顺序推论 | 零输入 typed empty Task；父级全局聚合仍执行并产生初始化结果，不删除父节点 |
| O03 Values | 有序列型、行模板 RegionId、独立/关联域模式；0 或 1 seed 输入、1 输出 | 默认完整 Single 域；有 seed 时消费全部 seed 行并保留每行展开次数 | 全部输入 Gather 后由 DuckDB 求值；关联模板的词法外引用未封闭则拒绝，不按源文件重复完整常量表 |
| O04 Generator | 函数/参数模板、类型/端点/步长、ordinality 和 seed 绑定；0 或 1 输入、1 输出 | 固定受控生成器合同，默认 Single；不从 ordinality 宣称全局交付顺序 | seed 完整域执行；错误/NULL/零步长遵循已选模板；任意 LATERAL/多 SRF zip 未定义则能力拒绝 |
| O05 PartitionLocal | 非空 Filter/Project/表达式步骤与 RegionId、值槽映射；1 输入、1 输出 | PerPartition；Filter 不移动行，直接 Project 可映射分区保证；局部顺序须另有保序证明 | 按父分区执行，可沿合法 Narrow 融合；模板不能含隐藏 Join/全局聚合/全局 Limit/Exchange |

Scan 是 Source 对固定读取的描述，不另造重复 Scan 节点。原生片段里的 Input 是端口绑定，不是生产图的“未知来源”节点。普通标量函数/CAST/UDF 内联表达式归 O05/对应模板，不为每个函数新增分布式节点。

#### 3.6.2 Join 与封闭子查询

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O07 HashPartitionedJoin | JoinSpec、完整条件与 residual、等值比较模式；2 输入、1 输出 | CoPartitioned；两侧 Hash 合同及桶组相容；普通 Inner 可保留对应键，Semi/Anti/Outer 只传播经证明的保留侧 | 对每个桶组执行完整本地 Join；Outer 未匹配行仅归属所属桶；无等值键/比较域不合法拒绝，不用 Hash 相等替代完整匹配 |
| O08 BroadcastJoin | JoinSpec + 明确 build/probe 侧；2 输入、1 输出 | probe PerPartition、build 完整 ReplicatedBuild；通常保留 probe 分布，无顺序保证 | build 全量发布后每个 probe Task 读取一次；Inner 可任选合法侧，Left/左 Semi/左 Anti 只能 build 右侧，Right/右 Semi/右 Anti 反之；Full 不支持此实现，除非另行设计全局未匹配归属 |
| O09 SingleJoin | Join 类型、完整谓词/输出模板；2 输入、1 输出 | 两侧 Complete+Single；输出 Single，无顺序 | 既有完整域 Join 合同。普通 SQL Join 规划不再生成该节点；历史图的校验与解码继续使用原合同 |
| O29 PartitionedNestedLoopJoin | Inner/Cross、Left/Right、LeftSemi/LeftAnti、完整谓词、streamed/replicated 端口；2 输入、1 输出 | 复制模式为保留侧 Any、另一侧完整 Broadcast；Cartesian 为两侧 Any、输出 Unknown，不新增顺序保证 | Right 流右侧，其他流左侧；INNER/CROSS 可按 P×Q 配对；原生片段重证实际类型、来源与角色。Full 不直接进入该局部节点 |
| O10 ClosedSubquery | Scalar/Mark/Single/Delim 模式、外层/相关域键、NULL/多行处理、原生封闭区域；按区域声明 1..N 输入、1 输出 | 有 stream_port 时外层 PerPartition、其余完整 Broadcast，输出沿外层分区域；否则 Complete+Single/独立 seed | 原生区域保留三值、基数错误与相关域；不宣称输出 Hash/全局顺序，不将未封闭外引用变成跨 Task Apply |

O07 的 JoinType 目录包含 Inner、Left/Right/Full、左右 Semi/Anti；每一项是否运行可用单独标记。SQL NOT IN 不能未经 NULL/三值证明直接标为普通 Anti。各 JoinType 分别证明分布资格，不能默认套用 Inner 合同。O10 允许封闭区域内部保留 DuckDB 去关联产生的局部 Join，但必须标明封闭原因、输入域和模式，不允许区域内部启动另一个分布式编译器。

#### 3.6.3 聚合、去重和集合

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O11 CompleteAggregate | 分组值/完整聚合模板、公开输出映射；1 输入、1 输出 | 分组 Clustered 或 Single；无分组必须 Complete+Single；输出只保留直接分组值保证 | 每组完整输入交 DuckDB；空输入总计与 NULL/溢出由模板处理；不可将最终 AVG 当可合并状态 |
| O12 PartialAggregate | 分组键、函数/状态 codec、state Schema 与角色标记；无函数变体严格仅键输出；1 输入、1 输出 | PerPartition；输出为分组键+状态或局部唯一键，非全局最终值，无全局组唯一性 | 每个父分区导出原生状态；DISTINCT/FILTER/ORDER 和函数组合必须具备专门合并资格，不满足不能强拆 |
| O13 MergeAggregate | 与 Partial 匹配的状态签名、分组映射；1 输入、1 输出 | 全局合并时要求组 Clustered/Single；输出仍为状态，保留已证明分组布局 | 调 DuckDB combine，不 finalize；不同引擎/函数/类型/codec 状态拒绝混合 |
| O14 FinalAggregate | 状态签名、finalize 模板及公开输出；1 输入、1 输出 | 覆盖组的完整状态域；输出键+最终值，不暴露 state 字段 | 可结合 combine+finalize；状态域不完整拒绝。多个 partial 空输出仍须恢复全局总计语义 |
| O15 GroupingSetsAggregate | 有序 grouping_sets 列表、重复次数、grouping 掩码/合成 NULL 映射、聚合模板；1 输入、1 输出 | 保守完整 Single；输出 Single | 一次完整原生区域或显式展开 O11+O18 子图；若展开必须先进入物理图。重复集合不去重，真实 NULL 与合成 NULL 区分；不隐含通用 Expand |
| O16 Distinct | 完整去重列/比较域模板；1 输入、1 输出 | 按完整行等价类 Clustered 或 Complete+Single；输出每个等价类一行 | Hash 分布必须与实际 NULL/NaN/类型等价一致；无合法 Hash 走显式 Single 或拒绝，不能只比较摘要 |
| O17 OrderedDistinct | DISTINCT ON 键、选行排序、NULL/比较域和结果映射；1 输入、1 输出 | 有首个物化目标键和 Hash 证明时 Clustered 完整组，否则 Complete+Single；选行排序保留于原生 ordered FIRST，输出不承诺全局顺序 | 排序后每组选第一行；不是普通 Distinct，不能先 LIMIT 再选行；同序 tie 不擅加 SQL 未要求的稳定顺序 |
| O18 UnionAll | 有序输入端口、逐列同型映射、消费次数；1..N 输入、1 输出 | 每分支完整消费，可各自多分区；输出分区为新联合域，默认 Unknown/无顺序 | 重编号/组合父分区或组合局部片段；保留同一生产者被引用两次的袋次数；UNION DISTINCT 显式为 O18→O16 |
| O19 SetOperation | Intersect/Except + ALL/DISTINCT、左右公共域及模板；2 输入、1 输出 | 已证明时两侧同键/同桶 CoPartitioned，否则 Complete+Single；输出不承诺可复用 Hash | NULL-safe 行等价；ALL 按次数取 min/差，DISTINCT 归一；输出列位置映射明确，不把类型相同当计算相同 |

聚合状态属于 `AggregateStateSignature`：固定引擎/函数及参数类型、状态 codec、分组映射、状态列槽角色；不另写每种函数的执行算法。GroupingSets 中重复 set 是输入语义，展开必须保留 set occurrence 身份。各节点实际支持与参数限制见能力矩阵，不能从目录定义推断全部组合可用。

#### 3.6.4 顺序、窗口与范围辅助

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O20 Sort | OrderSpec + PartitionLocal/Global 范围；1 输入、1 输出 | Local 为 PerPartition；Global 必须 Single 或相同 Range 边界+桶消费顺序；建立指定局部排序保证 | 每个相应域 DuckDB Sort；Global 消费合同未实现则 Gather；Hash 或 Range 路由本身不声明桶内有序 |
| O21 TopN | 排序键、N、offset、LocalCandidate/GlobalFinal 角色；1 输入、1 输出 | Local 仅产生候选，不是完整查询结果；Global 完整 Single，但可以是有后继 Exchange 的中间节点 | 可选图为 local top(N+offset)→Gather→global top/offset；保留候选规模溢出/错误合同，任何阶段未定义时使用显式全局 Sort→Limit 或拒绝 |
| O22 Limit | limit/offset 的已绑定值、LocalCandidate/GlobalFinal、必要顺序引用；1 输入、1 输出 | LocalCandidate 为 PerPartition，必须与唯一完整最终消费者配对；Global 为 Complete+Single；不自行建立排序，继承需证明 | 局部仅取 N+offset，offset 只由最终域执行；无序 LIMIT 也不得各分区 offset 后拼接；有限消费的求值需求沿原模板，WITH TIES 等未定义扩展拒绝 |
| O23 Window | 同 spec 函数组、分组键、排序、ROWS/RANGE/GROUPS 帧/排除、导航/default 模板、输出映射；1 输入、1 输出 | 同窗口分组完整 Clustered+组内排序，无分组为 Single；输出保持行袋并附加窗口值 | 每个完整窗口域执行原生模板；多 spec 可明确串联节点，不能错误共享排序/帧；保留 peer、空帧、导航越界和求值边界，不推断结果已全局有序 |
| O24 RangeBounds | 排序/类型合同、桶数、确定的边界算法与空/全相等/NULL 策略；1 数据输入、1 边界输出 | Complete+Single，输出标记为边界元数据，不是业务行袋 | 通过原生/受控边界工厂产生绑定该设计 Plan/Revision 的 BoundsId；参数只写“自动采样”而无算法合同不能 Prepared；不要求首期实现采样或均衡算法 |
| O25 RangeRoute | BoundsId、排序合同、bucket 输出隐藏槽和等值边界归属；数据+边界 2 输入、1 数据输出 | 数据 PerPartition；所有 Task 使用同一完整边界；每行且仅一 bucket | O24→边界广播→O25→Range Exchange→Local Sort；NULL/边界重复需唯一归属，隐藏桶号不能暴露为业务列。缺少相同边界证据拒绝 |

Top-N 的 GlobalFinal 约束作用于它自己的完整输入域：单 Task、单完整 Gather/Single Narrow 输入；不要求它是查询末端，也不禁止其结果继续进入 Join 或其他 Exchange。固定 Spark v4.0.1 的 [limit.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 中 `TakeOrderedAndProjectExec.doExecute/outputPartitioning` 将 Top-N 汇成 SinglePartition，后继分布由 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 按消费者要求补齐；已读取 [TakeOrderedAndProjectSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/TakeOrderedAndProjectSuite.scala) 的空/单/多分区、非根节点和投影对照，并核对实现中的 offset 处理；未运行上游测试。cspark 继续使用自有 Stage/Task 与 DuckDB 片段，不引入 Spark JVM 或改动局部候选算法。`native_physical_pipeline` 验证两个子查询 Top-N 接 LEFT/INNER JOIN 的真实结果，并保留多 Task 和分区输入的拒绝反例；PG 正式入口由 resident 场景观察。

完整 ORDER BY（包括中间排序）默认选择分布式 Range 路径；关闭 `range_sort` 仍可对真实单生产分区执行完整 Sort，多分区原始行 Gather 受 Stage 生成前校验约束。必要准备保留隐藏键及完整字段身份。`SampledRangeV1` 按全部已证明的直接排序键、方向和 NULL 顺序形成 DuckDB 原生比较键；同一完整键进入同桶。桶内仍按原全部键执行 DuckDB Sort。中间 Range Sort 覆盖每个路由桶的全部生产者，下游必要排序由独立准备满足，不能把局部顺序当作 Single。

固定 Spark v4.0.1 的 [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala) 以 `OrderedDistribution` 表达全局顺序要求，[`ShuffleExchangeExec`](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 对 Range 分布单独采样并构造边界，[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 覆盖分区采样上限和空输入。Doris 3.0.3-rc01 的 [LogicalSortToPhysicalQuickSort](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalSortToPhysicalQuickSort.java) 分别构造本地排序后归并与完整输入 Gather 排序。cspark 复用既有 Range 和 DuckDB Sort，只对已证明的多分区原始行集中施加准入校验。未运行上游测试。

Draft PP 选择并连接 `RangeBounds(Partial) → RangeBounds(Final) → RangeRoute`，公共准备落实样本 Gather 与同一 BoundsId 的 Broadcast。Route 之后的 Range Exchange 和 Local Sort 仍由 Planner 显式选择，EP 核对 BoundsId、桶数与路由输出槽。Partial 是普通 Task：同一个 DuckDB 原生全局聚合执行 `count(*)` 与 `arg_min(完整排序键, random(), 1024)`，以随机优先级保留至多1024个行 occurrence；只在聚合后展开有限样本，输出 `(BLOB 排序键, DOUBLE 权重)`，每个样本权重为原分区行数/实际样本数。空输入不产生样本，NULL及重复键经原生排序键正常参与；不缓冲全量业务数据或另造采样执行器。

Final 是普通单 Task，Gather全部选中样本，原生按键合并权重、计算累计权重，并在累计权重跨越目标分位时选择严格递增边界。只在有限摘要上运行分组/窗口/list；对外使用至多N−1个BLOB字段的固定原生STRUCT及边界计数，不增加LIST公共协议或通用行序列化。Route与Partial必须引用同一个已求值生产者，保留共享求值、选中输出与代际失效；不能重新计算易变来源。Final保留一个广播行；桶数不因样本不足或重复键而改变，允许空桶。权重是行数估计，不能承诺字节均衡或消除相同完整键热点；最多10000个源分区时摘要行数上界为1024万，宽排序键仍有真实内存/传输成本。

路由只在Shuffle批次边界借用原生排序键和STRUCT边界，每批验证一次严格有序边界，再二分查桶；本地业务计算与排序仍归DuckDB。`create_sort_key`是DuckDB自身的有序比较表示，不是业务行传输信封，不用于代替Hash。它避免原极值插值的大整数double缩窄和字符串截断，但生成排序键及样本堆有CPU与内存成本。旧`ExistingNativeRangeV1`与格式19/33保留严格兼容解码，新边界阶段/Route使用格式52、Task63；Sort保留其既有完整键/输出字段证明。Worker从固定原生计算配方重建并比较实际树，包括计数、随机优先级、容量、权重、分组/窗口、边界和字段顺序；未通过该证明的UNNEST不取得新执行资格。Spec、完整摘要覆盖、广播身份、同一数据域及逐桶完整消费继续由各层校验。

源码依据：实际读取Spark **v4.0.1** [RangePartitioner](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partitioner.scala) 的sketch/determineBounds/getPartition，[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的完整排序键投影，[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 的权重、失衡输入、空输入及边界测试。采用采样、权重和有序边界；Spark在Driver选边界，cspark沿既有Final Task完成。固定DuckDB **v2.0.0**（归档摘要同本页）实际读取`plan_sample.cpp`、`physical_reservoir_sample.cpp`及`reservoir_sample.test`，确认原生蓄水池接口不直接返回总体计数；经范围讨论，改用原生`arg_min_max.cpp`的有界N堆与count同遍历，另读`arg_min_max_n.test`、`create_sort_key.cpp`与`create_sort_key.test`核对类型/方向/NULL。未迁入Spark蓄水池、失衡重采样、JVM或AQE重切Range；未执行上游测试，未据此声明端到端性能、物理多机或完整spill/恢复验收。项目验证范围及实际报告以交付记录为准。

#### 3.6.5 交换、共享与完整域区域

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O06 Exchange | ExchangeSpec；1 数据输入、1 数据输出；Range 另有显式 BoundsId 证据 | Hash→确定键/Hash/桶布局；Gather→完整 Single；Broadcast→带模式的完整复制；Range→共用边界/桶序。所有交换默认无局部顺序 | 生产/消费依赖和读集合显式生成；交换不是必须独立一个计算 Task。Range 的边界依赖作为控制/元数据依赖，不凭文件名证明相同 |
| O26 SharedBoundary | SharedId、完整生产域、求值/发布合同；1 输入、1 共享输出 | 不增加分布保证；选定 Single/Hash 等原布局，物化后不自动保序 | 明确一次生产、多次消费；不因消费者 LIMIT 缩短生产域；控制其发布但不另选有效 Attempt |
| O27 SharedRead | SharedId/生产 OutputRef、消费 occurrence、列槽重映射；1 共享依赖、1 输出 | 读取约定生产域及布局；布局变化须显式 Exchange；不自发复用其他同名 CTE | 多引用每次消费次数保留；无法解析或递归引用拒绝；多个别名不改变共享生产次数 |
| O28 SingleRegion | 白名单语义原因、区域类型、所有外部输入/值映射；0..N 输入、1 输出 | 每个业务输入 Complete+Single，输出 Single；无源常量可为 0 输入 | 保留不可切分的局部闭合区域，如已标明求值边界；不能用“其他所有算子”包住整条分布式查询，也不能调用旧 split/Stage 编译器 |

O26/O27 是计算共享而非 Catalog 中间表；SharedRead 的生产引用构成拓扑依赖，不新增任意查找的运行时共享缓存。O28 白名单原因只允许 `SourceFree / ClosedEvaluation / ClosedNativeRegion`，其中 ClosedNativeRegion 必须附目录中涉及语义族、封闭必要性及不得跨越的边界；可直接表达的 Join/聚合不能用它绕过目录。

#### 3.6.6 参数总表、角色和排除范围

除第 3.4 节外，目录要求以下 owned 参数族：`EmptySpec`、`ValuesSpec`、`GeneratorSpec`、`LocalRegionSpec`、`ClosedSubquerySpec`、`AggregateStateSignature`、`GroupingSetsSpec`、`DistinctSpec`、`SetSpec`、`WindowSpec`、`BoundsSpec`、`RouteSpec`、`SharedSpec`、`SingleRegionSpec`。其中表达式和窗口帧的原生对象仍归 Region；公共值存已绑定的键、模式、类型、角色与边界摘要，并在编码时和模板重验，不复制全部 DuckDB AST。

节点目录只维护 kind、名称和输入元数，不保存另一份静态“已接通”能力表。构建、合同验证、展开/编码和运行证据分别核对：Prepared 的门槛是实际图通过对应构造与校验，后续展开和编码仍须通过各自节点实现；未接通的实际操作显式拒绝，不能从 enum 或目录项推断运行可用。已验证能力与范围由能力矩阵及专项证据说明。

本目录不新增流处理/递归 CTE、一般跨节点 Apply、一般 UDF/UDAF 注册执行或 Distributed SortMergeJoin 算法。DuckDB 局部选择 Merge/NestedLoop/Hash 不等于 cspark 已支持相应跨节点物理实现。写入候选由根 ResultContract/既有写入组合交接，Catalog 提交、DDL、Portal 和游标不是本计算图的新物理算子；若以后改变这些职责需单独设计。

### 3.7 现有语义族到目录的覆盖

| 当前名称/语义 | 物理描述归属 | 不得遗漏的区别 |
|---|---|---|
| Input、Filter、Project、标量表达式 | 输入端口 / O01 / O05 | Input 不是来源解析，列槽重复与计算值身份分开 |
| Inner/Outer/Semi/Anti、NestedLoop、Cross | O07/O08/O09/O29 的实现选择及 JoinType | Join 语义与分布策略分开；NOT IN/Mark 的三值规则不混为 Anti |
| Scalar/Mark/Single/Delim 子查询 | O10，必要时 O28 的明确封闭求值区域 | 去关联归 DuckDB，不重新实现一般 Analyzer/Apply |
| Aggregate、GroupingSets、聚合状态 | O11～O15 | 状态、final 值、grouping 生成 NULL 和重复 set occurrence 分开 |
| UnionAll、Intersect/Except、DISTINCT、DISTINCT ON | O16～O19 / O20 | 行袋次数、NULL-safe 等价和排序选行不能合并为一个去重模式 |
| Sort、PartitionSort、LocalTopK、Limit、无界 OFFSET | O20～O22 / O32 | 局部/全局/候选角色显式，offset 只在最终域应用 |
| WindowAggregate/Rank/Rows/Range/RowNumber 等 | O23 的函数模板与帧参数，O30 的组内候选，O33 的全局排名 | 每函数不新增分布式类；排序 spec、帧、导航需求仍完整 |
| Empty、Values、IntegerSeries、ProjectSet | O02～O04 | 固定常量域与逐 seed 行展开不同，ordinality 不证明查询顺序 |
| Hash/Broadcast/Gather/Range、范围辅助 | O06/O24/O25/O31 | 算法/边界/桶域和物化位置不同 |
| 显式共享 CTE、完整域计算 | O26/O27/O28 | 共享发布边界与普通多引用不同，模板不能变成隐藏编译器 |

### 3.8 组合推演与模型闭合检查

以下为设计推演，用于核对概念和组合合同，不作为运行证据。

| 形状 | 完整物理组合 | 模型应说明的内容 |
|---|---|---|
| 分布式 Join 后 AVG | 两侧 O06(Hash)→O07→O12→O06(Hash/Gather)→O14；未选择状态拆分时可用 O11 完整聚合 | group 值、state 角色、final 输出列槽分别映射，不拿 AVG 标量做合并 |
| 分区窗口后全局 LIMIT | O06(Hash window key)→O20(Local)→O23→O06(Gather)→O20(Global 若 SQL 要求)→O22 | 窗口组顺序不自动成为结果顺序；不能提前裁掉窗口域 |
| 同一共享 CTE 被 JOIN 两次 | producer→O26；两个 O27 消费 occurrence→各自所需 O06→O07 | 一次生产、两份消费映射；图是 DAG、多个输出列槽可引用同值，但行袋次数不消失 |
| UNION DISTINCT | O18→O06(完整等价域 Hash 或 Gather)→O16 | 父分支分区重新编号、重复消费保留；不能继承第一分支 Hash/顺序 |
| DISTINCT ON + ORDER BY | O06(Gather)→O20→O17，再按根要求输出 | 去重键、选行顺序、公开列和最终排序合同分开 |
| 终端范围排序 | O24→边界广播→O25→O06(Range)→O20(Local)，根 ResultContract 声明桶序消费 | BoundsId 一致、业务流与元数据流区分、每行唯一归桶；结果服务未接桶序消费则改为显式 Gather+Sort 或拒绝 |

设计闭合要求：每个逻辑语义族均落到具体目录项或明确排除；每个物理输入可定位到关系/端口/值槽；每个布局要求有显式满足来源；每个 Stage/片段可追溯物理节点；共享和完整域区域不能保留未解释的外引用。它是文档与结构审查条件，不是该设计必须恢复所有运行行为的条件。

### 3.9 节点类体系与 kind+variant 的取舍（确定决策）

**采用轻量节点类体系作为内存计划模型。** 以 Spark 的节点合同和替换子输入方式为主，参考固定 Velox 的 C++ 具体节点、类型化参数和 visitor；kind+variant 不作为本项目内存节点表示。该决定只改变计划表示，不新增优化器、执行算法或运行状态。O01～O28 的语义合同不因表示改变而删减。

#### 3.9.1 实际上游做法

- Spark 4.0.1 的 `SparkPlan` 是物理节点基类，提供输入分布/排序要求、输出分区保证及逻辑来源；叶/单输入/双输入辅助类型和具体 Exec 组织结构。`TreeNode.withNewChildren` 和 `transformUp` 支持以新节点替换子结构；并非所有字段完全不可变，但主要图改写使用复制/替换。SparkPlan 同时包含执行入口和运行环境，我们只采用计划侧合同，不复制这部分执行耦合。
- Velox 固定 commit `944677660a9a50974d3f10179b9540ab63bf3b42` 的 `PlanNode` 提供 ID、输出类型和只读 sources；具体 Join/聚合类拥有专属参数。`PlanNodeVisitor` 和节点 `accept` 做类型化访问。其节点常用 `shared_ptr<const PlanNode>` 连接，聚合用 Step 区分阶段；它不是 kind+variant 总表，也不能据此推断它提供 Spark 同样的通用 withNewChildren 框架。

版本、具名源码和已读测试见第 10 节。以下取舍是 cspark 针对这些来源的设计判断，不是两项目的性能结论。

#### 3.9.2 方案比较与适用边界

| 维度 | 具体节点类 | kind+variant 值节点 | 本项目的选择理由 |
|---|---|---|---|
| 参数不变量 | 具体构造器只接受对应 Spec，类固定 kind；局部不变量就近表达 | 使用单一 variant 并从 alternative 推导 kind 同样可类型安全；若独立保存 kind 则需防不一致 | 28 类合同和不同输入形状适合具体类组织，不以“variant 天生不安全”论证 |
| 遍历与准备 | 通用图遍历 + 虚接口/typed visitor；每类可提供纯要求/推导 | std::visit 对闭合集合可做穷尽访问，规则也可外置 | 两者都能实现；类体系更直接对应 Spark/Velox 的已读节点组织 |
| 改写与共享 | immutable 节点替换、受控重连；需要显式 clone/with_inputs | 值复制容易，但图引用/缓存/Region 身份仍需校验 | 采用 Spark 式替换，保留 cspark ID 图，不复制 Scala 反射或 Velox 指针所有权 |
| 扩充节点 | 新类、构造/clone、visitor overload 和注册；没有 visitor 门禁也可能遗漏 | 新 alternative 需要更新 variant、visitor、构造和编码；可编译期检测穷尽 | 两者都有维护成本；采用无默认成功分支的 visitor，不能声称继承自动穷尽 |
| 生命周期和性能 | 多态分配、虚调用和克隆实现成本 | variant 大小受最大 alternative 影响，visit/模板和拷贝也有成本 | 未基准，不宣称任何一方更快；该设计按清晰合同和上游对照选择 |
| 编码 | 外部 encoder 将具体类转为 discriminator+字段；不序列化 vtable/指针 | 字段编码直接，但 variant index 不应当作稳定 wire tag | 不兼容旧 wire 也要明确该设计 tag；两者与网络协议不是同一选择 |
| 执行边界 | 可把计划行为和执行行为分开，也可能误塞运行状态 | 同样可保持纯描述，也可能存入运行句柄 | 采用类不意味着照搬 Spark execute 或 DuckDB PhysicalOperator；两者都需遵守 I4/I9 |

该设计不采用“双表示”：内存类图与另一份可变 variant 图互相同步。仅允许 encoder/decoder 使用临时字段记录；它们不拥有第二套策略或图。typed Spec 内部仍可使用小范围 enum/optional/variant 表达参数选择，禁止恢复一个覆盖全部节点的 NodePayload variant。

#### 3.9.3 基类、具体类与接口归属

```text
PhysicalNode（计划描述、只读公共字段、纯虚合同/clone/accept）
  ├─ LeafPhysicalNode → SourceNode / EmptyNode
  ├─ UnaryPhysicalNode → PartitionLocalNode / ExchangeNode /
  │   CompleteAggregateNode / PartialAggregateNode / MergeAggregateNode /
  │   FinalAggregateNode / GroupingSetsAggregateNode / DistinctNode /
  │   OrderedDistinctNode / SortNode / TopNNode / LimitNode / WindowNode /
  │   RangeBoundsNode / SharedBoundaryNode / SharedReadNode
  ├─ BinaryPhysicalNode → HashPartitionedJoinNode / BroadcastJoinNode /
  │   SingleJoinNode / SetOperationNode / RangeRouteNode
  └─ VariableInputPhysicalNode → ValuesNode / GeneratorNode /
      ClosedSubqueryNode / UnionAllNode / SingleRegionNode
```

四个辅助基类只复用输入数校验/访问，不引入深层算法继承和多重继承；Variable 的具体构造器再限制 0..1、1..N、2..N 等目录域。每个 O 编号一一对应同名 `*Node` final 类；四个聚合阶段保留四个具体类，共用状态签名/Spec 辅助函数而不另存可与类型冲突的可变阶段字段。该细分是 cspark 的目录选择，Velox 的单 AggregationNode+Step 只是对照，不宣称逐类复制。

公共字段由基类私有保存 `NodeId / InputPorts / Outputs / RegionRefs / LogicalProvenance`，派生类私有保存自己的 typed Spec，公开只读 accessor。统一类名后缀为 Node，不用 Exec 暗示它能直接运行。基类不提供 `params()` 返回全量 variant，也不允许 caller 设置 kind；例如 HashPartitionedJoinNode 构造器只接受 JoinSpec，其 `kind()` 以 final override 固定返回对应枚举。

```cpp
// 合同草图；只有声明，不是已写入代码的实现。
using PhysicalNodePtr = std::unique_ptr<const PhysicalNode>;
class PhysicalNode {
public:
    virtual ~PhysicalNode() = default;
    virtual PhysicalNodeKind kind() const noexcept = 0;
    const InputPorts &inputs() const;
    const PhysicalOutputs &outputs() const;
    virtual InputRequirements required_inputs() const = 0;
    virtual PhysicalOutputProperties derive_output_properties(
        const ChildProperties &) const = 0;
    virtual void validate(const NodeValidationContext &) const = 0;
    virtual PhysicalNodePtr with_inputs(InputPorts) const = 0;
    virtual void accept(PhysicalNodeVisitor &, VisitContext &) const = 0;
};
```

`required_inputs/derive_output_properties/validate` 是公共计划层的纯合同计算，只读 owned 参数和传入的子属性；仅可使用固定 DuckDB 的类型值/完整性检查，不能访问 Catalog、DuckDB 连接/执行、网络、统计服务或 master 角色。Region/表达式语义证明仍由桥接提供。输出保证的最终证据只存 Prepared 图按 OutputRef 索引的准备结果，不同时存一份可变节点缓存；实现选择与 Exchange 插入仍由 master prepare/桥接构建负责，不隐藏进 accessor。

节点没有 `execute / doExecute / lower_to_tasks` 方法，不持有 FragmentFactory 或 master 上下文；lowering 由 master 的外部 `PhysicalLoweringVisitor` 完成，编码由桥接工厂完成。`PhysicalNodeVisitor` 在公共 plan 层只声明节点类型访问接口，I/O/Task 构造实现不反向进入 plan 库。

#### 3.9.4 图所有权与改写

保留唯一 ID 图：PhysicalPlan 的节点表拥有 `PhysicalNodeId → unique_ptr<const PhysicalNode>`，边仍只在 inputs 的 OutputRef 中，不再用 shared_ptr children 建立另一套连接。节点之间不拥有指针，DAG 多次消费和 SharedBoundary 仍沿显式端口合同表示。这是对 Spark 树和 Velox sources 指针组织的有意适配，满足已有多端口、关系 ID 和物化交接，不能称为逐行移植。

Draft 的“可变”指其拥有者可以替换节点表条目，不是开放节点 setter。`with_inputs` 返回同具体类的新节点并保留 typed Spec/来源；输入顺序、数量、列槽类型有变化时重验，不合格就拒绝，不能盲拷旧输出保证。改变输出或语义参数通过对应 typed factory 重建，分配新值并重做映射；与 Spec 关联的 Region 若不能匹配则由桥接显式派生新 Region。

拓扑更新作为一次 Draft 事务提交：新节点及所有受影响引用/输出映射准备齐全后替换，校验通过再封装 Prepared。节点 ID 可在同次准备的局部替换中保留，但 Prepared 的证据、RDD、片段不可跨修订沿用。图复制/变换必须保留共享节点一次、多条消费边；不套用未经处理的树 transform 复制共享生产。session 仍独立覆盖编码生命周期。

#### 3.9.5 visitor、编码与未接通节点

使用一份 O01～O28 目录维护 `O ID ↔ Node 类 ↔ 固定 kind ↔ typed Spec ↔ visitor overload ↔ 编码工厂` 对应。可用小型编译期目录减少重复声明，但不引入运行时插件注册系统。

执行相关 visitor 的每个 `visit(const XxxNode &, VisitContext &)` 必须声明；基类不提供泛化成功处理。未接通节点的派生处理显式返回 `physical_capability_unavailable`。新增目录项必须更新构造/prepare/具体化/lowering/encoder/decode 的覆盖表；纯虚接口有助于发现漏声明，不代表已经有对应正确行为。Explain 等非执行 visitor 可以有通用元信息打印，但不得被 lowering 复用为默认成功处理。

序列化使用固定 kind 和显式 owned 字段；不能写出 vtable、地址、RTTI 名字或 variant.index。decoder 的 switch 可以集中按 kind 调 typed constructor：switch 用于外部记录构造，不意味着回到总表 variant 模型。构造器先查局部形状/参数，图级 validate 再查引用、Schema、消费域和区域身份，prepare 再证明布局要求。所有声明完整与运行接通状态仍按第 3.6.6 节分开。

#### 3.9.6 交接与未来变更边界

本决策以清晰合同和可对照的上游结构为依据，没有性能基准。若以后有实际编译时/内存/维护证据要改用纯 variant，需要重新比较并统一替换内存模型；不能在个别模块另建长期 variant 镜像。复杂优化器、通用 canonicalization 和任意复制规则不因选择类体系而自动进入本批。

## 4. 物理属性与输入输出合同

下表是目标结构合同，名称为设计名，不是已存在的 C++ API。它们作为 PhysicalPlan 节点的合同，应归并到现有 plan 值类型和 master 物理准备结果，避免与 NativeDistribution、RelationalProperties 长期并列维护三套事实。这里的 owned 描述可以是多态节点类，不要求所有公共模型都是 POD/variant 值结构。

| 设计结构 | 必需字段及语义 |
|---|---|
| `PhysicalValueRef` | 编译图内的输出关系/端口及稳定值 ID、完整类型、NULL 属性、比较语义标识。DuckDB ColumnBinding 与局部位置通过按区域保存的多项映射连接；显示名和可变树路径不是身份 |
| `PhysicalKey` | 有序值引用列表；直接字段或已物化隐藏表达式。表达式等价证明归桥接，公共结构不复制 DuckDB 表达式。不同类型转换、NULL 等价规则、collation 不得仅凭同名视为相同键 |
| `InputRequirement` | `Any / Single / Clustered / Broadcast / Ordered` 分布要求、键匹配模式、可选分区数、广播完整侧；另有局部排序要求和多输入共同分区组。`Any` 不等于保留属性，`Ordered` 不等于局部已排序 |
| `PartitioningGuarantee` | `Unknown / Single / Hash / Range / Replicated`，已知分区数、键、Hash 合同或 Range 边界证据、桶到消费分区的映射引用。Replicated 必须与广播消费模式绑定，不能当普通关系重复累加 |
| `OrderingGuarantee` | 有序键序列、ASC/DESC、NULL 顺序、比较语义；只声明分区内顺序。全局有序还要求相同 Range 边界、端点约定、分区消费顺序；Single 上局部有序可满足全局要求 |
| `PhysicalOutputProperties` | 每个输出端口的已选布局及有证据的替代保证集合、排序保证、字段映射与证据引用。多个候选是替代保证，不代表按多键共同 Hash；未知顺序不从 SQL 以外的算法偶然推导 |
| `PhysicalImplementation` | 选定实现、子输入要求、输出推导规则、原生区域 ID、聚合 complete/partial/merge/final 阶段、状态合同引用及决策理由。保留到逻辑节点的追溯，不携带 Worker/Attempt |
| `PhysicalEstimate` | 行数、字节、估计来源与未知状态，单独关联输出。可保留现有策略所需估计；首期不新增成本搜索，估计不能构造分区或资源保证 |
| `PropertyEvidence` | 本次编译/修订标识、输出端口、字段映射、规则及父证据引用；来源布局、Exchange 和选中物化边界分别标记。用于校验和 Explain，不是可跨重启复用的授权 |

第一版键匹配采用保守的完整匹配，以及显式证明的替代单键保证。后续可增加 Clustered 的子集键匹配，但必须独立定义同值聚集与共同分区规则：按 `k` Hash 可使 `(k,x)` 相同的行聚集，反向一般不成立；无分组键的全局聚合仍要求 Single。普通聚合、完整状态导出和状态合并按完整有序组键生成 Hash；Stage Exchange 与 Task 输出的 `key_fields` 保留整个元组，单键 Hash 和 Range 也使用该列表。执行计划的复合键编码见[执行计划协议](../reference/protocols/execution-plan.md#编码格式与兼容)。Task v34 显式传输复合键，旧 Worker 不准入需要 v34 的 Task。Writer 按固定 DuckDB v2.0.0 的 `DataChunk::Hash` 顺序调用 `VectorOperations::Hash`/`CombineHash`，再对原始桶数做 unsigned modulo；Immediate/Buffered 共用同一分桶路径。NULL、NaN、宽数值和已登记 codec 继续服从固定引擎及既有类型合同，AQE 对现有桶的合并/子集读取不改变 Hash 元组或模数。Join、Distinct和Window的完整路由资格各受其独立原生证明约束，不借元组传输格式推断算子资格。

源码对照：Spark v4.0.1 `partitioning.scala` 的 `ClusteredDistribution.createPartitioning`、`areAllClusterKeysMatched` 和 `HashPartitioningLike.satisfies0`，`EnsureRequirements.scala` 及 `EnsureRequirementsSuite.scala` 中复合键/不兼容 Shuffle 场景；采用有序完整键、签名和分布兼容校验，不改用 Spark Murmur3。DuckDB v2.0.0 已读取 `data_chunk.cpp::Hash`、`vector_hash.cpp::Hash/CombineHash` 和 `hash_func.test`，采用其向量化元组 Hash；未运行上游测试。项目验证由 `task_protocol`、`partitioned_output`、`native_physical_contract`、`native_physical_pipeline` 覆盖传输、固定引擎分桶、篡改拒绝及多列/NULL/空输入聚合；远端性能观察仅限 Q67，不代表 TPC-DS 99 条回归。

Hash 合同包含固定引擎/算法版本、键顺序与类型域、NULL/NaN 等价规则及无符号桶映射。保留当前 DuckDB Hash 语义，不改成 Spark Murmur3。普通 Hash 布局的桶数与 Task 数分开；AQE 合并桶保留原 Hash 布局和桶集合，不能改写成对新 Task 数取模的 Hash。

Range 证据包含边界生产身份、键方向/NULL 规则及桶顺序；仅“桶数相同”不能证明相同 Range。属性引用不包含文件路径作为关系身份，实际读取位置在选中输出解析时取得。来源只有受验证的布局合同才能声明 Hash/Range；单个源文件或预计一行不能自动声明 Single。

### 4.1 满足、兼容与传播

统一提供三类纯判断：`satisfies(output, requirement)` 检查单输入；`compatible(inputs, group)` 检查共同分区；`derive(implementation, inputs)` 推导每个输出。返回满足/不满足及具体原因，损坏证据报错，不能伪装为普通不满足。

| 场景 | 规则 |
|---|---|
| 未知输入 | 可满足 Any，不能证明 Single/Hash/Range/排序；零行仍保留完整类型和算子语义 |
| Hash Join 两侧 | 核对等值条件两侧的值映射、Hash 合同、桶数和桶组对应；两个各自合法的 Clustered 输入仍需共同分区校验。不同键、类型、桶映射不能按相同 Task 编号配对 |
| Single 输入 | 完整域确实在唯一分区时可满足聚集要求；双侧 Single 可单 Task Join。一侧 Single、另一侧多分区不能直接逐分区 Join，须显式广播或交换 |
| 桶合并与复用 | M 桶合成 N 个读取组须有完整映射；既有 `bucket % N` 规则仅在 M 为 N 整数倍且 Hash 合同一致时可用。不能据桶数整除就推断计算等价 |
| Filter / Project | Filter 保留分区；Project 只经直接值映射传播，隐藏键仍在输出且身份一致才可用。排序仅在实际局部计算保序的证明下传播；不从逻辑 Filter/Project 名称推断 Worker 必然保序 |
| Join 输出 | Inner 可传播经证明的对应键；Semi/Anti 与外连接按保留侧分别定义，NULL 扩展侧不套用 Inner 规则。未迁移类型清除属性、显式选择已接通的完整域方案或报告能力未恢复；该设计不要求保持全部旧语义支持 |
| 聚合 | complete/final 分组键满足聚集要求后才能分区内计算；输出只保留能映射到分组值的保证。partial 不承诺分组全局唯一；状态列与最终标量不可互换 |
| Union / 集合操作 | 不自动继承任一父 Hash/顺序；保留每次输入的行袋次数。需要完整 NULL/重复值语义的区域可作为 Single 区域保留 |
| Window / Sort / Limit | Window 要求分组聚集和组内排序；无分区窗口需完整域。Sort 只建立已执行范围内的顺序；LIMIT/OFFSET/TopN 保留全局消费和必要嵌套顺序，不能逐分区应用全局 offset |

插入 Exchange 后默认清除输入顺序，重新推导父输出；随后满足局部排序要求。Range Exchange 本身不声明桶内已排序。相同前缀排序是否满足由方向、NULL/比较语义和局部读取保证共同判断，不跨越未证明的物化读取保序边界。

## 5. 构建、校验与 lowering 顺序

基础构造采用确定性规则，独立优化模块可选择已支持的实现；没有多候选全局成本搜索时仍须产生完整 PhysicalPlan。优化选择不改变后续必要准备和校验关口。

`cli/query_planning.cpp` 的 `compile_native_query()` 统一组织查询编译阶段和既有编译期回退。它先完成 Join 实现选择，再将所选 `DraftPhysicalPlan` 和 Hash 复用选择交给统一的 `prepare_physical_plan()`。原生会话复核 Prepared PP 的分布式执行约束后，`partition_physical_plan()` 具体化来源切片和 RDD 依赖，核对原生执行约束及来源重分区后的依赖预算，交付 `PartitionedPhysicalPlan`。`compile_execution_plan()` 接收这一对 Prepared PP 与分区图，按实际布局选择 Exchange 复用，再生成 EP。普通编译和编译期回退使用同一次序。

阶段编排依据为 Spark v4.0.1 `QueryExecution.lazySparkPlan/createSparkPlan`、`lazyExecutedPlan/prepareForExecution/preparations` 与 `lazyToRdd`：所选物理计划先经过必要准备，再交执行展开；实际读取 `PlannerSuite` 的原始 `sparkPlan`、准备后 `executedPlan` 和关闭广播后的 `PartitioningCollection` 断言。本项目保留显式 owned 产物、同步编译、文件 Shuffle、AQE 附件及既有两类有界回退，不复制 Spark lazy 缓存、SQLExecutionRDD 或 JVM 执行。能力/容量之外的错误继续传播；运行时派发、安装和恢复由原状态所有者负责。上游测试仅阅读，未运行。

| 顺序 | 处理及产物 | 边界 |
|---|---|---|
| 0 | 固定来源与 DuckDB 关系规划，冻结结果/来源语义 | 权限、参数、类型、作用域、必要兼容求值及共享边界完整 |
| 1 | 逻辑节点/区域映射为具体物理节点 | 物理层集中选择 Join 分布/build 侧、聚合阶段、完整域/Range 等实现；使用选定的简单策略，不生成 Task |
| 2 | 自底向上满足输入分布与多输入兼容，插入显式 Exchange，再推导输出 | 未知时使用合法保守交换；键和字段变化使原证据失效 |
| 3 | 满足语义所需顺序、Limit 和共享发布合同，校验完整 PhysicalPlan | Exchange 后重新处理顺序；完整结果、聚合状态、能力和片段均可实现。未完成计划不能交给 lowering |
| 4 | RDD 具体化来源 Split、布局与父分区映射 | 只落实计划；若实际域与保证不符，返回物理层修复或报错，不在下层换策略 |
| 5 | 计算及分区绑定 → 执行 Region 选择 → 原生编译 → Stage/Task 展开 | Region 选择先于编码；Exchange/发布依赖形成边界；记录物理节点与任务映射，不凭 Join/阻塞名称另切 Stage |
| 6 | 最终计划/编码校验，交既有调度和 Worker 执行 | 输出和读取合同保持；Worker/Attempt 的选择归运行层 |

每次输入保证建立后才推导父节点，不能从尚未满足的布局生成假保证。正确性校验始终开启，不随优化选项关闭。布局具体化失败时，物理层仅对受影响位置增加保守 Exchange 或撤销不成立的满足决定，重新校验；相同问题再次出现即报契约错误，不能无限重试。准备应幂等，不重复插入交换或排序。编译期回退不适用于已 Submit 的未知执行结果，也不能回退到历史 SQL 规划路径。

### 执行编译的内部边界

`master/planning/physical_compilation.hpp` 是 master 规划私有合同，不进入 Task wire，也不建立新的关系或运行状态权威。`PhysicalComputationPlan` 持有已选节点的 `FragmentRequest`、物理端口、逐分区读取及输出布局；其 `ComputationPartition` 不携带原生片段或 Attempt。RDD 仍是分区域和父分区映射的来源，编译记录只将其绑定到明确生产者坐标。

`plan_execution_regions` 在调用原生编码器之前选择完整计算组。显式 Exchange、结果、SharedBoundary 和多消费者保持边界；跨边必须是完整的一一消费，父分区编号可以重排，不能重复求值或遗漏分区。窄链编译按上游 Task ID 绑定父分区。连续域可按槽位确认，其他编号仍按实际 ID 查找。`ExecutionRegionPlan` 仅由该函数建立，独占持有通过身份、端口、分区引用和无环检查的计算图及组合选择，只允许移动；后续编译不能另传一份可能错配的图，不持有原生逻辑树、连接或运行回调。原生算法的阻塞/pipeline 由 DuckDB 决定，不以本地 pipeline 数量生成调度 Stage。

`physical_fragment.cpp` 从 Prepared 节点构造请求，统一核对编码结果的 Schema、端口双射、Hash 键、广播角色、TopN 与 Range 合同。规划期端口不假设等于编码器端口；编译完成后显式重映射分区输入。`compile_execution_regions` 为计算模板编码，按完整内部连接及 read-group 复用组合模板，并在已固定的分区映射与输出布局上完成共享多输出拼装；全过程不创建可调度 Task，返回只含模板、variant 与分区绑定的 move-only `CompiledExecutionPlan`；独立 `expand_execution_tasks` 仅将其展开为最终 Stage/PlanTask，不调用编码器或选择组合边界。编译期头部使用专用值类型，不借用含 Stage 的 ExecutionPlan。输出图经既有完整校验，AQE 读取组从最终图重新推导；编码/核验失败不交付半成品，不触发调度或改变恢复状态。

最终执行区域确定后，`expand_execution_tasks` 按生产者在前的拓扑顺序为初始执行图分配查询内连续 Stage ID，从 0 开始。同一时刻可编号的区域沿用编译顺序。生产者坐标、结果 Stage 和 lowering trace 同步映射，原生模板内部计算身份独立保留。派发、重试和 AQE 修订按已发布的 Stage ID 关联，不重新编号。这个规则只用于新编译的初始执行图，已有保存计划按原编号读取。

单次叶片段编码在同一独立连接上完成本地来源注册、输入重绑和序列化，不跨编码请求复用连接或来源状态。共享多输出拼装先按原分区遍历选取计算 variant，缓存命中时复用不可变计算内容；每个分区仍重新生成 Task 输入/输出绑定，只有未命中时才复制、重映射和校验融合图。

<a id="native-region-cut-copy-cost"></a>
区域切割只复制保留节点：`cut_region()` 在当前查询的同步编译期间临时移出直接子树，使用 DuckDB 2.0.0 的 `LogicalOperator::Copy` 复制节点自己的字段、表达式和内部载荷，并通过作用域恢复原树（包括复制异常）。私有骨架中的直接子节点仅保留各边界子树的最大 `GetTableIndex()`，供原生 `Binder::Bind(LogicalPlanStatement)` 延续原有表编号范围；这些占位节点必须在 Resolve/Verify、冻结或执行前全部替换为真实代理输入，不代表业务空输入或真实扫描。重映射的旧 ColumnBinding 来自恢复后的原始子树，后续代理绑定、`ColumnBindingRewrite::ApplyToChild`、类型恢复、完整 Verify 和输出类型一致性检查保持不变。不能共享随后会重绑的可变树、跳过校验或改用仍含全树复制的 `LogicalOperatorDeepCopy`。

固定上游依据：DuckDB `v2.0.0` 的 `src/planner/logical_operator.cpp`（Copy 通过原生序列化保留节点字段）、`src/storage/serialization/serialize_logical_operator.cpp`（children 独立字段）、`src/planner/binder/statement/bind_logical_plan.cpp`（遍历节点表编号建立新绑定起点），以及 `test/api/test_plan_serialization.cpp` 的 Copy 后继续规划断言。本项目只缩小 Copy 的子树范围，不修改 DuckDB 依赖、执行阶段或公共协议。边界测试额外验证禁止子树序列化、深层表编号保留及异常后的原树所有权恢复；CTE/共享、特殊算子和结果语义继续由原片段合同和执行场景验收。

历史 Q4 单次共享诊断中，原物理图构建约 68.2ms，其中 73 次切割复制合计约 31.5ms；相邻绑定/键与顺序阶段分别低于 1ms，现场为 `runs/nightly/20261109t065324z-6ad94957`。这些是修改前的含观测结果，不能作为本实现的稳定收益或端到端加速结论。准备产物复用、Worker 计算定义复用及全局/本地编译交接是独立后续范围，本次不改变其合同。



原生构建的 Range、聚合状态阶段、闭合域、共享 CTE 和窗口候选分别位于独立 `.cpp`，不再通过类内 `.inc` 访问整个 Session。共享 CTE 组件不可复制，只维护自己查询内的生产者/读取 occurrence 和共享身份；窗口候选只允许通过受控回调编辑指定的未冻结 Region，不能修改已经冻结的计算。Session 统一拥有 Connection、身份、来源和冻结 Region；构建器只通过 `RegionBuildServices` 申请身份、注册/冻结 Region、递归构建子树。Range 的顺序登记、聚合的状态签名、闭合域的共享身份查询/代理注册各通过专用合同交接。闭合域通过互斥的 `ClosedRegionKind` 选择语义，不接受多组布尔模式组合；求值需求与公开分组绑定只读，不向构建器暴露 Session 的任意可变映射，也不复制一套身份或 Region 所有权。新增策略和节点沿现有 typed Spec、Visitor 与显式规则入口接入，不要求动态插件系统。

源码对照及保留差异见[执行编译分层依据](../work-items/execution-object-sharing.md#执行编译分层的源码依据)。

### 5.1 不做复杂优化器仍需保留的逻辑

必须保留输入域、共同分区兼容、字段/类型、状态阶段和全局顺序的校验；这些属于正确性。可以先多做合法 Shuffle，不能因为“不优化”而少读输入。属性用于说明/验证已选执行方案，通用属性推理、自动消除 Exchange/Sort、自动复用和成本搜索不作为首期完成条件。

可选物理决策沿下述独立优化器边界扩展；已有规则的具体阶段和准入由[当前参考](../reference/optimizer-framework.md)维护。成本搜索是扩展目标，任何规则或搜索输出仍须经过同一校验和 lowering；不借模块独立改变 AQE、输入域或恢复权威。

### 独立的分布式 PP 优化器

`build_native_logical_query` 绑定固定来源并生成已优化的 `NativeLogicalPlan`，以 move-only `NativeLogicalBuild` 同时持有原生树、所属会话、公开结果 Schema、必要的分组集描述和实际生效的构造配置。可失败 Join 键的换边检查在 LP 交接前完成，必要时沿保守配置重新绑定。`build_native_physical_plan` 一次性消费该对象，完成分布式 lowering 所需的规范化、字段绑定和原生区域冻结，交付携带同一会话的 `NativePhysicalBuild` 及其中的 `DraftPhysicalPlan`。移动或消费后的 LP 对象拒绝访问，构造失败也不保留可重用的部分 LP。检查 LP 通过 `copy_plan()` 返回独立副本，原始树只能由物理构造消费。阶段划分对应 Spark v4.0.1 [`QueryExecution.optimizedPlan` 与 `sparkPlan`](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L180)，本项目由查询内会话持有 DuckDB 对象，并延续到片段编码。 Spark 通过 clone 隔离各阶段，本项目通过唯一所有权转移隔离 LP 与 PP 的可变树，检查副本复用固定 DuckDB v2.0.0 `LogicalOperator::Copy`。实际读取 `QueryExecutionSuite` 的 SPARK-28346 阶段隔离与异常传播场景、`SparkPlanner` 的策略及占位子计划接口，以及 DuckDB `test_plan_serialization.cpp` 的优化后 Copy 和后续规划断言。未运行上游测试。

`cli/query_planning.hpp/.cpp` 的 `build_native_logical_query` 先将请求选项适配为 `NativeJoinConstruction`，再交原生 `bind_native_logical_query`。该合同含等值/非等值选择回调、是否记录原有选择诊断及 Full Join 键准备要求。桥接只传递实际端口、Join 语义和估计事实，按回调结果构造节点并复核能力；缺少相应回调的 Join 构造报合同错误，不在桥接解释 `JoinStrategy` 或另选默认 build 侧。Full Join 的可失败表达式、完整消费与键证明仍归原生层，准备开关不代替安全证明。

完整查询入口继续注入现有 `select_equi_join/select_non_equi_join`。底层便利 API 未传选择器时，组合层保留等值 Join 的保守 Hash（显式 BroadcastRight 除外）、非等值 Inner/Cross 的完整右侧 build，以及 Right 非等值 Join 的完整左侧 build；Outer/Semi/Anti 不调用可选 Inner/Cross 选择器。自定义回调优先级、调用次数及原诊断记录范围保持。该收口对照 Spark v4.0.1 `SparkStrategies.JoinSelection` 的选择/节点构造分工，以及 `JoinSuite` 的 Join 选型和 BNLJ build 侧断言；保留本项目既有默认值、能力拒绝、文件 Shuffle 与 DuckDB 局部计算，不迁移新的选择策略、运行时回退或恢复机制；上游测试仅阅读。

`cli/query_planning.hpp/.cpp` 的 `build_native_physical_query` 归编译组合层，显式调用 LP、PP 两阶段，并用 LP 返回的有效配置构造原关联和等值边优先的有限候选。原生会话通过 `join_order_statistics()` 提供逐 Join 的输入/输出估计行数、投影列数和已证明的 Hash 键资格，无法证明的形态返回不可用。`optimizer/join_order.cpp` 根据这些值计算既有行对与传输列量代价，构造 owned Query 候选并比较严格优胜；同价保留已有方案。组合层持有各候选的 PP 与会话，按比较结果转移所有权。仅能力不适用保留原候选，合同和系统错误继续传播。

现有代价启发式保持原公式及 JoinOrder 开关，传输列量用估计行数乘投影列数，不描述实际编码字节或内存。源码对照另实际读取 Spark v4.0.1 `QueryPlanner.plan/prunePlans` 的候选组合、`CostBasedJoinReorder` 的独立准入与代价比较，以及 `JoinReorderSuite` 的输出顺序、非属性投影拒绝和 SPARK-33935 严格比较场景。采用候选编译、事实与策略各自归属的边界；本项目继续使用原有有限候选及求和代价，完整动态规划搜索和上游代价模型仍是扩展目标。未运行上游测试。

优化器是 master 内可替换的编译期模块，通过 owned 物理计划及窄的证明接口接入正常规划链。它负责分布式实现选择，不拥有调度、Worker、Attempt、有效输出或恢复状态；不接管 DuckDB 的关系优化和任务内算法。独立指构建与依赖边界，不要求动态加载或复制一套类型/关系系统。

按三个阶段接入。原生构造期间同步选择已证明的窗口候选、等值 Join 与非等值 Inner/Cross Join 的实现。左右子计划就绪后，Join 策略读取绑定后的输入与规模估计，桥接按选择构造实际节点并冻结原生区域。非等值保留侧连接按连接语义固定完整复制侧。构造完成后的 `log_physical_join_choices` 只读选择记录并输出诊断，必要准备直接消费已选节点。DraftPhysicalPlan 上选择 Hash 利用记录。必要准备及分区具体化完成后，选择已有 Exchange 的代表引用。Stage/Task 消费已选实现和布局。

| 输入/输出 | 合同 |
|---|---|
| 基础物理计划 | 固定来源、PlanIdentity/SessionId、字段/端口/类型、原生 RegionRef 和结果合同；保留原生会话生命周期，不把连接或算子放入计划 |
| 统计与物理事实 | 估计关联 OutputRef；未知不等于零。分布/顺序保证有独立证明，估计不能替代布局或内存预留 |
| 配置与执行能力 | 独立开关、显式策略、阈值及原生可编码性约束；CLI 在组合层转换，不进入优化库 |
| 原生证明服务 | 查询内同步借用的等价/资格证明，桥接层解释原生语义；不存入返回计划或 Task |
| 物理选择输出 | 保持身份及计算合同的 DraftPhysicalPlan，附现有选择诊断；它不是 PreparedPhysicalPlan，仍须必要准备和校验 |
| 复用选择输出 | 只读 PhysicalExchangeReusePlan；保留完整冻结图及引用方字段，代表引用不产生新的运行输出权威 |

内部按职责分离：驱动负责顺序和配置；实现规则负责适用性与候选；属性服务复用 plan 的要求/保证/兼容判断；统计提供独立已知与未知信息；选择模块产生选定实现及原因。成本模型、候选管理和有预算搜索是扩展目标，未实现前不建立占位框架，也不宣称已比较全局代价。未来成本应包含必要 Exchange/Sort；最终必要准备和独立校验仍不依赖成本结果。

规则不适用、估计未知或证明预算不足保留合法保守方案；取消传播，损坏图、字段丢失及合同违反报错，不能统一吞错回退。关闭可选规则不关闭输入要求、排序补齐、冻结核验或实际分区域检查。显式选择不因自动规则关闭而撤销。

| 已有能力 | 决策与落实边界 |
|---|---|
| 初始广播 | 独立优化库提供选择，原生桥接在构造 Draft PP 时创建已选节点；保留大小阈值、合法侧、显式优先、未知回退及私有 codec 拒绝 |
| 已有 Hash 分区利用 | 优化库按开关生成查询内节点/输出选择记录；plan 核对身份与准入，必要准备独立推导真实属性并满足要求；无选择记录采用保守准备 |
| Exchange 复用 | 桥接分析计算等价；优化库选择代表；plan 强制验证来源/布局/字段/无环合同，Stage 展开重新验证 |
| WindowGroupLimit | 桥接证明安全候选并提供查询内窗口编号、函数序号和上界；优化库按独立开关选择每窗口最小上界，桥接核对选择来自当次候选后构造区域，保留完整最终 Window/Filter |
| 连续物理区域编译 | Stage 编译器按已选物理边界生成执行区域，不在 PP 搜索中猜测可融合性 |
| AQE coalesce | 保留运行时修订入口；未来可复用选择组件，安装和输出权威仍归既有运行时 |
| Range/聚合阶段 | 保留当前显式实现选择及状态合同；不把实现能力描述成自动成本搜索 |

Join 的路由键是左右有序对应的键元组。每个键位置的类型与比较域须兼容，两侧使用同一 Hash 合同及桶域；重复键 occurrence 不单边去重。实际路由在 Shuffle 批次边界组合原生 Hash，局部 Join 保留完整谓词。复合元组的构造和编码合同见[优化器参考](../reference/optimizer-framework.md#join-的复合等值键路由)，单键沿用选择不自动授予复合布局跨算子沿用。

Hash 复用选择记录准入已有 PartitionLocal / 非 FULL HashJoin / 单键合法 BroadcastJoin / 普通Hash Window、普通DISTINCT/Set及普通分组聚合的输出，以及HashJoin/普通分组聚合消费者，携带 PlanIdentity/SessionId。`retained_outputs` 表示允许省略额外 Exchange 的输出范围，不控制属性推导，也不提供可直接信任的分区保证。必要准备始终从真实节点及子输入推导、保留属性；未选消费者或不在已支持证明路径上的输入仍保留保守 Exchange，未知或不兼容输入补必要 Exchange。SharedBoundary/SharedRead 的真实属性照常保存，但跨该边界省略下游 Exchange 的原生证明尚未接通，不能据属性存在就绕过该围栏。已有 Exchange 布局可以直接满足兼容要求。关闭可选规则不隐藏已知属性、不撤销已有 Exchange 或关闭必要校验。

合法 BroadcastJoin 仅传递探测侧输出中仍可见、类型和比较语义一致的普通单键 Hash 布局及已有备选键，重绑到自身输出；不从连接条件新增 build 侧等价键，不保留顺序，不把 AQE bucket_groups 当普通 modulo 桶。其输入仍为 probe Any / build Broadcast，RDD 沿 probe 域展开。后续 HashJoin 省略 Exchange 时，Stage 编码带能力门禁的直接列来源，Broadcast 仅允许 probe 列；Worker 根据实际原生树重证 Join 的合法保留侧、直接列来源及类型，计划校验沿真实读取追溯桶归属。缺失或伪造证明仍拒绝，不以 PP 属性代替执行合同。HashJoin 的 LEFT/SEMI/ANTI 仅保留左侧，RIGHT/RIGHT_SEMI/RIGHT_ANTI 仅保留右侧；FULL 不保留多分区 Hash。片段版本和旧 Worker 拒绝边界见[Task 协议](../reference/protocols/task.md#保留侧-join-血缘格式50--task61)。复合HashJoin经格式60/Task71接通，复合Broadcast与AQE桶组仍不进入跨计算省交换，见[Task71](../reference/protocols/task.md#task71复合-hash-join-沿用)。 固定 DuckDB 可能在等值连接后只投影 build 键、删除原 probe 键；即使业务表达式原先引用 probe，本规则也按实际 PP 输出保守处理，不据同名或逻辑等值冒认分区。测试区分该边界与使用另一列广播连接、原分区键仍可见的左右角色。

### PP 职责与 Spark 对照审视

本节维护当前职责边界；2026-11-05 在 `4bada02f` 上补核 Hash 属性及复用选择。此前 `d15a4c1f` 的审视不作为当前全部算子的执行验收。节点接口已有 `required_inputs()` / `derive_output_properties()`，委派统一 Visitor 是 C++ 组织方式，不是缺失算子职责。plan 拥有输入要求、输出事实及兼容判断；独立优化器选择实现和 Exchange 省略范围；prepare 统一满足要求；RDD/Stage 只展开已选计算、读取及原生证明，不再次选择 Join 策略。

| 检查项 | 对照结论及当前边界 |
|---|---|
| 输入分布/排序与输出属性 | Spark 算子分别声明要求及输出事实；本项目已具备对应接口，保留 Visitor，不做类层次重写 |
| Hash 复用开关 | 属性始终推导，独立策略资格控制是否保留额外 Exchange；关闭复用不清空真实输出事实 |
| 广播连接 | Spark 保留 streamed 属性，并可扩展 Inner 等值键；输出属性保留 probe 侧事实；省 Exchange 的输出选择仍限非 FULL 的既有单键证明，不实现 build 等值扩展或复合 Broadcast 输出沿用 |
| Filter/Project 与 Shared | 已有直接 ValueId/类型/比较语义校验及共享槽位重绑；共享证明边界和备选键完整重映射仍单独处理 |
| Hash Join | 支持受证明的有序元组布局；Inner 保留两侧独立候选，Left/Right 及对应 Semi/Anti 仅保留合法侧，FULL 不推导多分区 Hash；不凭连接名增加证明 |
| Sort / Limit / TopN | 当前全局实现沿 Single 或显式 Range 路径；局部 Sort 尚未普遍传递 Hash。这是后续属性/原生证明核对项，不在本次顺带扩展 |
| Aggregate / Window | 聚合阶段由 bridge 选择并冻结，prepare 满足分布；普通 Window 按分区键聚集，无分区仍需完整 Single 域；已证明的全局聚合/排名使用独立分解，不能将普通 Window 门禁放开 |
| 本地执行与 Stage | Spark 算子含本地执行实现；本项目 DuckDB 执行原生片段，PP 描述分布式合同，另有原生树/读取证明。保留这项架构差异，不迁入 JVM/codegen 或自建 Hash 表 |

本次实际对照 Spark **v4.0.1** 的 [SparkPlan](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala)、[BroadcastHashJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)、[QueryExecution](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala)、`SparkStrategies.Aggregation/JoinSelection`、`BaseAggregateExec`、`WindowExecBase`；测试阅读 `BroadcastJoinSuite` 的 HashPartitioning/PartitioningCollection、后续 Join 无 Shuffle 与关闭广播对照、扩展数量限制。采用属性事实与输入要求分离、统一分布准备及 probe 属性保留；保留独立复用开关、普通单键证明、文件 Exchange 和 DuckDB 局部执行差异。上游测试未运行，其他算子测试未据此宣称已迁移。普通失败和重试仍使用既有 Stage/Attempt、完整广播读取及输出选择，不修改恢复权威。 原生列来源另对照固定 DuckDB v2.0.0 的 `LogicalJoin::GetColumnBindings`、`LogicalProjection::GetColumnBindings` 和 `RemoveUnusedColumns` 的 Inner 普通等值 RHS→LHS 直接列替换（不适用于 NULL-safe 比较），沿现有输入绑定和直接列证明接通，不以输出列名推断来源；未运行 DuckDB 上游测试。

Window 候选服务和选择器通过 plan 值合同交接；候选编号只在本次同步调用有效，不是持久身份。桥接保留表达式安全、Window 规格、直接键、投影绑定及 codec 证明，优化器不解释原生表达式。选择器只能返回已提供候选，每窗口至多一项；虚构窗口/函数/上界或重复选择报合同错误，无选择器不插入局部候选。生产组合层显式连接选择器并保留现有默认开启和最小上界首次命中语义，不新增 row_number 优先、统计收益门槛或 TopK 回退。选中局部候选仍需 Task/Worker 按真实树验证，线协议和完整域不变。

正常路径为 build（窗口证明→选择回调→原生构造）→ 可选物理选择及 Hash 利用记录 → 必要 prepare → partition → 可选代表选择 → 强制校验及 stage。组合层显式调用优化库；基础 plan、必要准备、RDD/Stage、桥接和运行时不反向依赖优化库，因此可以省略或替换选择入口。独立优化测试仅链接优化库和计划基础；执行行为沿生产组合链验证。实际构建接口与范围见[优化器参考](../reference/optimizer-framework.md#独立-pp-优化模块)。

开源对照固定 Spark v4.0.1：实际读取 `JoinSelectionHelper.getBroadcastBuildSide/canBroadcastBySize/getSmallerSide` 和 `JoinSelectionHelperSuite`，`ReuseExchangeAndSubquery.apply` 和 `ReuseExchangeAndSubquerySuite`，`EnsureRequirements.ensureDistributionAndOrdering`；Hash/Window 拆分另读其满足/共同分区分支、`PlannerSuite` 分区反例，以及 `InferWindowGroupLimit.apply/extractLimits` 和 `InferWindowGroupLimitSuite` 的开关、AND 上界、同规格多排名及不支持函数反例。采用选择与要求补齐分离、独立开关、原输出映射及已有边界复用；沿用本项目 DuckDB 类型、文件 Broadcast、查询内原生证明和独立合同校验，不导入 JVM 运行时、完整 Catalyst 规范化或新的恢复机制。未运行上游测试；完整成本搜索、AQE 和调度恢复不属于这次源码检查范围。

### 5.2 接口与调用顺序

公共 master 接口只使用 owned 值。以下为签名合同草案，辅助容器、错误载体和命名空间可按仓库约定实现，输入输出所有权及层间方向不得改变：

```cpp
// native_planning：消费已接线的选择合同，拥有原生树及会话。
NativeLogicalBuild bind_native_logical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &,
    const NativeJoinConstruction &);
NativePhysicalBuild build_native_physical_plan(NativeLogicalBuild);
EncodedPhysicalFragment encode_native_region(
    NativePlanningSession &, const FragmentRequest &);

// cli/query_planning：适配请求策略，组合 LP、PP 和优化库的候选选择。
NativeLogicalBuild build_native_logical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &);
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &);

// master/planning：使用 DuckDB 类型值，不持有原生算子/连接。
PreparedPhysicalPlan prepare_physical_plan(
    DraftPhysicalPlan, const PhysicalPreparationOptions &);
PartitionedPhysicalPlan lower_physical_partitions(
    const PreparedPhysicalPlan &, const SourceSplitProvider &);
LoweringResult lower_physical_stages(
    const PreparedPhysicalPlan &, const PartitionedPhysicalPlan &,
    const NativeFragmentFactory &);
```

`NativePhysicalBuild` 包含 Draft 图及独占 session；`NativeFragmentFactory` 是接收 owned FragmentRequest、返回拥有片段及端口映射的 EncodedPhysicalFragment 的回调。入口组合层统一通过 `src/cli/query_planning.cpp` 组织 LP→PP→候选比较→只读选择诊断/Hash记录→prepare→partition→复用选择→stage，以及 AQE/可选执行准备附件和既有编译回退；`src/cli/sql_execution.cpp` 保留来源解析与入口选项适配，回调借用当前 session 且不保存到运行层。物理链输入为 NativeQuery。

`SourceSplitProvider` 接收 SourceId 与固定范围，返回有确定分区 ID 的源分组；不能刷新 latest 或更改行袋。固定范围由来源 provider 提供。 默认 NativeQuery 编译以已有 Parquet row group 元信息选择单文件内连续范围，并按已知存储大小与打开成本将完整小文件装入同一Task；独立关闭、预算与无元信息回退、完整覆盖和不可变来源合同见[扫描规划](../reference/scan-planning.md)。固定 `SourceRange.row_groups/file_bytes` 只描述页脚/文件事实，不能自行要求 Worker 读取；实际读取范围由经校验的 SourceSlice 冻结。`PartitionedPhysicalPlan` 包含 PhysicalRDDGraph 和 `OutputRef→RDD 输出/分区` 映射；引用匹配相同 PlanId/Revision/Session。它是 RDD 模块的派生值类型，不另建关系规划权威。

普通 Scan → Filter → Project 中，Draft PP 的 `SourceNode` 与 `FixedSource` 持有已绑定的来源、文件 occurrence 和输出列，`PartitionLocalNode` 冻结谓词或投影及槽位绑定。Prepared PP 按可追溯的值身份核验可传递的分布和排序。RDD 校验真实分片完整覆盖固定来源，Filter/Project 沿同一分区窄读。EP 使用 Source RDD 已选分片为每个 Task 绑定来源，连续窄链在现有条件下合为同一执行区域。Spark v4.0.1 的文件扫描生成 FileScanRDD 分区，ProjectExec 和 FilterExec 逐子分区计算。cspark 沿用文件分片与逐分区计算的边界，继续使用 DuckDB 原生区域表达式和列绑定。核对了 Spark 文件切分及分区分配的测试源码。[DataSourceScanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala) · [FileScanRDD](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala) · [ProjectExec 和 FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala) · [FileSourceStrategySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala)

`FragmentRequest` 必须包含 PlanId/Revision、已选节点与拓扑、RegionId 集合、逐入口 Source/Shuffle/Gather 绑定、值到片段位置映射、输出端口/Schema 和布局合同。工厂只做原生区域组合、字段重绑定、资格核验与编码；不能返回新物理方案、增加 Exchange 或决定 Task 数。不能组合的片段报错，不靠工厂调用旧 `lower_native_query` 修复。

### 5.3 lower 合同与保守行为

| 物理形状 | 分区具体化 | Stage/片段展开 |
|---|---|---|
| Source→PartitionLocal | Split 覆盖源范围和重复次数；空源显式 typed empty | 对每个合法源分区绑定局部区域。多文件读取保持完整域，不凭一个文件声明 Single |
| HashExchange→Join | 两侧采用同一已选 Hash/桶域；桶 i 读取左右所有生产分区的 i 桶 | 生产输出分桶；每个 Join Task 固定两侧端口，局部完整谓词由模板执行 |
| Gather→全局聚合/Sort/Limit | 唯一消费分区读取所有父分区，空输入仍有类型 | 只在完整域执行全局步骤；排序/limit 不下推为逐源文件裁剪 |
| HashExchange→complete 分组 | 每个组键同值的完整输入进入一个桶 | 单桶局部完整 DuckDB 聚合；不要求 partial 状态、自动消除第二次交换 |
| 窄依赖局部链 | 父子分区映射固定，禁止跨域复制/遗漏 | 公共 StagePlanner 可合并局部区域；FragmentRequest 显式列出组合，不能跨 Exchange/共享发布边界融合 |

Exchange 复用是独立可选规则，其证明见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)，不扩展改分区数或倾斜策略。不同合法路径的冗余交换仍允许存在。Narrow 不等于任意可融合，缺少原生组合能力时明确报告未支持，不能临时引入另一套生产 SQL 生成链。

### 5.4 计划状态、错误与不变量

状态顺序为 `Draft → Prepared → Partitioned → Encoded`。不保留回到历史编译器的状态转换。Prepared 后禁止任意修改拓扑；需要修复输入布局时，在物理层生成新 Draft、重新 prepare，并废弃旧的 partition/fragment 映射。lowering 不能修改只读输入使其“刚好匹配”。

| 错误类别 | 示例 | 处理 |
|---|---|---|
| 能力未恢复 | Broadcast/窗口/codec 尚未接通 | 返回 `physical_capability_unavailable`，记录节点/阶段与恢复条目；不运行旧路径，不当空结果 |
| 图或绑定错误 | 悬空端口、错 session、Schema 不一致、节点类型/参数合同不符 | `invalid_physical_plan`；停止编译，不能降为 Gather 掩盖 |
| 具体化不成立 | 桶集合覆盖/共同分区与 Prepared 不符 | `physical_layout_mismatch`；拒绝或由物理准备进行一次有记录的保守修复 |
| 原生构造/编码异常 | 模板复制、Binder、序列化失败 | 保留原错误及阶段/RegionId 上下文；销毁本次编译产物 |

错误诊断不是新的 SQLSTATE/wire 兼容合同，入口可直接调整旧接口。运行时结果未知继续与编译期不支持区分，但其完整恢复行为可后续处理。

不变量编号用于交接审查：**I1** 所有新业务路径经过 PreparedPhysicalPlan；**I2** 唯一物理图；**I3** Task 构造无策略选择；**I4** 后端计划仅保存 DuckDB 类型值，不持有引擎连接/算子，frontend 协议闭包保持无 DuckDB；**I5** 完整字段/输入/输出映射；**I6** session 覆盖片段编码；**I7** 未恢复能力不隐式成功或回旧链；**I8** 首期不夹带复杂优化器；**I9** 编译计划与 Worker/Attempt 状态分离；**I10** O01～O28 全部有参数/校验/分派合同，定义完整与运行接通分开；**I11** 同值重复列槽、重复行袋和重复消费分别保留，不能按 ValueId/SourceId 去重；**I12** 节点用只读具体类/typed Spec，kind 固定、无总表 variant 镜像、外部 lowering 无默认成功路径。

### 5.5 确定性构建与设计样例

`PhysicalBuildOptions` 要求显式桶数 N（1～4096）和必要资源/来源配置；Auto 通过独立初始广播选择落实。原生规划沿用 DuckDB 的 Join 顺序，并按[有限候选规则](data-description.md#estimation-and-join-order)比较可执行备选。满足求值合同后优先匹配已支持具体算子；只有下述显式 Limit/CTE 需求域因不能安全切分而采用 ClosedEvaluation，不以整个查询封装 SingleRegion 作为通用后备。

| 逻辑输入 | 确定性构建 | 不满足条件时 |
|---|---|---|
| 固定 Scan、分区内 Filter/Project | Source→PartitionLocal，保留模板表达式及值映射 | 来源或表达式桥接缺失明确拒绝，不生成业务 SQL 回退 |
| 普通 Inner 比较 Join | 按优化树条件顺序选择首个直接、同类型域、受支持的等值键，完整条件含 residual 保留；两侧 HashExchange(N)→HashPartitionedJoin | 无合法键或非 Inner 作为未恢复能力；不自动 Broadcast、不丢 residual、不隐式改为 Gather Join |
| 普通 complete GROUP BY | 选择首个具备 Hash 合同的直接分组值，HashExchange(N)→CompleteAggregate；其余分组键保留在模板 | 分组形状/类型未接通则拒绝，不临时猜测 partial 状态 |
| 全局无分组聚合 | 合格时 Partial→Gather 状态→Final；合法单生产分区可用 CompleteAggregate，空输入由 DuckDB 执行 | 已证明的多分区源记录 Gather 后完整聚合、缺失的公共类型或模板均拒绝 |
| 普通结果 ORDER BY / LIMIT / OFFSET | 完整 ORDER BY 优先使用 Range 后分区内排序。有限排序/切片可使用局部候选及全局收尾 | 已证明的多分区原始行 Gather 后完整排序、未覆盖的求值边界均拒绝；OFFSET 由完整消费或分区前缀合同处理 |
| 无源/typed empty | 允许显式零输入 SingleRegion，固定唯一 Task 和公开 Schema | 工厂未支持该形状则拒绝，不冒充文件 Scan |
| 未支持图形 | 不生成占位方案 | 返回统一能力错误 |

以下是设计期推演，不是已运行的 DuckDB 计划快照。正式实现须将实际优化树的 ValueBinding 对应到这些形状，不能假定内核永远产生相同节点顺序或编号。

| 查询形状 | 预期物理图 | 向 Stage/Task 交接 |
|---|---|---|
| `SELECT k FROM a WHERE k > 0` | Source(a)→PartitionLocal(Filter/Project) | 每个源 Split 一个分区计算；没有为 Filter 添加 Shuffle |
| `SELECT a.k FROM a JOIN b ON a.k=b.k` | 两个 Source/局部链→两侧 HashExchange→HashPartitionedJoin→局部 Project | 左右生产阶段；Join 桶 i 的 Task 读两侧所有生产者的 i 桶；公开输出映射为 a.k 对应值 |
| 上述 Join 后 `GROUP BY a.k` | Join→新 HashExchange→CompleteAggregate | 不能证明沿用 Join Hash 时保留第二次交换，聚合 Task 消费完整组 |
| `SELECT SUM(v) FROM a` | Source/局部链→Partial→Gather 状态→Final | 各源分区输出原生 SUM 状态，最终 Task 合并并最终化 |
| `SELECT k FROM a ORDER BY k LIMIT 10 OFFSET 5` | Source/局部链→局部 Top-N 15→Gather→全局 Top-N | 各源 Task 提供有界候选，offset 由最终阶段执行 |

这些推演用于构建、分区与 Stage 接口审阅，须说明每个公开输出/隐藏键/聚合值如何从模板映射到物理节点、RDD 和片段端口。只画出“有几个 Stage”不足以交接。

## 6. 模块职责

owned 计划、节点、属性及复用合同校验归 plan；分布式可选决策归独立 optimizer 模块；必要合同准备和 RDD/Stage 展开归 master 规划；DuckDB 树、原生会话、区域工厂和 codec 归 native_planning；Worker 负责固定输入执行和候选发布。入口以 owned 值和回调组合各层，不拥有第二份物理决策。原生会话必须覆盖构造、重绑定和编码生命周期，公共协议与调度不持有 DuckDB 内部对象。源码和依赖统一见[模块参考](../reference/modules.md)。

## 7. 运行时物理读取修订

### 物化输入上的物理 Join 修订

正常查询编译产物保留冻结的物理计划、原生区域模板和物理节点到 Stage 的关联。master 在依赖物化且消费者从未启动时，复用现有逐块/逐桶行数与存储字节、选中 Attempt 和 generation。没有新增数据扫描、列统计采集或独立输出权威。原生区域只使用本次固定绑定；保留物理规格及已安装的物理选择不代表完整 Spark 逻辑重优化。

物化报告属于整个 Stage。等值 Join 重规划入口先核验完整报告，再将每侧原生输入端口绑定到一个只读物化输入 `MaterializedJoinInput`。该输入引用既有选中 Attempt 和 generation，并按 `(Stage, output port)` 提供 Exchange map/桶域与实际字节统计。广播选择、复制预算、热点拆分和候选读取共用同一绑定。同一 Task 的其他输出仍受完整报告校验。绑定只在候选生成期间使用，输出选中和失效继续归 OutputTracker；候选接纳沿既有 generation/Attempt 围栏。

固定 Spark v4.0.1 的 `AQEShuffleReadExec.shuffleRDD` 从指定 `ShuffleQueryStageExec.shuffle` 取得分区读取，`OptimizeSkewedJoin.tryOptimizeJoinChildren` 分别使用左右 `mapStats.shuffleId` 和该 Shuffle 的桶字节。已读 `AdaptiveQueryExecSuite` 的运行时广播转换与 Exchange reuse 测试；沿用逐 Exchange 的统计与读取域，本项目用 `(Stage, output port)` 对应该身份，适配一个 Stage 原子发布多个输出的布局。未迁入 JVM Shuffle，也未运行上游测试。

Spark v4.0.1 的 [AdaptiveSparkPlanExec.reOptimize](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L746-L757) 根据物化统计重新调用同一 Planner，其中 [JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala#L217) 同时负责选择并构造 Join。cspark 初始规划和有界 AQE 共用 `select_equi_join` 和 `make_broadcast_join`。初始选择使用计划估计，AQE 提供实际 Exchange 输出存储字节和运行时阈值。

物化输入的接口参考 Spark v4.0.1 [QueryStageExec.computeStats](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L70-L91) 和 [LogicalQueryStage](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/LogicalQueryStage.scala#L35-L73)。cspark 在现有等值 Join 前沿把物化输出交给物理重规划，绑定粒度适配一 Stage 多 Exchange 输出。

初始物理准备与 AQE 广播修订共用 `derive_prepared_output_properties` 检查分布和排序要求，再推导节点输出。初始准备可插入 Exchange 或排序；已物化路径先按原生端口绑定核对候选 Task 的真实读取。每个 build 读必须覆盖选定 Exchange 的所有 map 和桶，probe 则由每个 Task 独占一个 map 的全部桶，全部 Task 无重叠地覆盖 probe 域。由此只授予 build 复制属性，probe 保守声明未知分布和无排序保证，AQE 上下文无需持有初始 PreparedPhysicalPlan。候选图及其安装继续沿既有校验。[Spark EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L56-L65) 从子节点属性核验需求，[AQEShuffleReadExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEShuffleReadExec.scala#L50) 从实际读取规格推导分布。cspark 当前保守处理 probe，未采用 Spark 某些一 map 读取可恢复分布的规则。

运行时先尝试动态广播，再尝试热点拆分，最后保留现有 coalesce；三条规则独立开关，总开关关闭仍使用合法初始计划。动态广播从 HashPartitionedJoin 的冻结规格构造 BroadcastJoin，按既有物理输入要求核验完整复制 build 和无 Hash/顺序保证的 probe，再使用同一原生编码接口替换冻结连续执行区域的 Join 叶节点。probe 按所选输出的生产 map 块读取、build 读取该 Exchange 的完整当前物化；只在减少消费者数且复制预算成立时选择。显式 Shuffle 策略禁止动态广播，初始自动广播关闭不等于关闭运行时规则。现有候选使用 1MiB 存储大小阈值和 256MiB 复制字节上限；这些是保守选择启发式，不能把 Parquet 存储大小当作解码或 Hash 表内存，Worker 原有资源限制仍有效。

热点拆分只准入可重新编码并证明的普通单等值键 Inner Hash Join；按每侧 `max(64MiB, median×5)` 识别热点，拆分目标不小于 64MiB，按完整生产块形成子集。单个巨块不能进一步切开，无法缩减则跳过；双侧子集形成完整 Cartesian 配对，复制字节和任务数量有界。Native HashJoin 计算资格不变，新增分区配对读取资格须在 Worker 从实际 LP 重证普通 Inner，不能用标志把 Outer 或未知计算放行。NULL、重复键及行重数服从原 Join 语义。

当前物理前沿为一个 Hash Join 及可证明的独占逐行窄链；变体、共享同一生产者的双输入、复合/特殊键、私有状态载体或无法证明的融合计算保守跳过。连续执行区域仅允许根 Join 接独占逐行链；其余区域保守跳过，不为 AQE 改变执行边界。实际安装保持原 Stage 依赖与输出 Exchange；Hash writer 继续按原键/桶数写出，宽消费者重绑完整的新生产 Task 集合，独占 RowLocal 窄链同步改写任务域。聚合或其他跨分区消费者不能冒充逐行链。候选超出计划编解码容量时回退原计划，合同损坏仍报错。广播合法侧通过组合层注入独立优化库的纯选择回调，master 规划不反向依赖优化库。此范围不移除已完成 Shuffle、不新增 Stage、不重选已启动工作，也不声称任意物理区域重规划。

每个候选安装前由同一物理程序根据当前有效物化重新生成，核对当前图、输入身份、generation、计算和完整读取域；选中物理规格只取自重算结果。DAG 先核对所有修改 Stage 从未尝试并准备任务集合，输出管理仍拒绝曾选中输出的 Stage，只有声明的消费者计算可在独立 codec 快照证明下替换。沿既有串行安装和失败清理契约，不增加跨对象回滚或 master 重启接续保证。旧 scope9、图格式18、Task27及读取种类5..8保持退役，不能用作新规则的兼容入口。

### 单输入 Shuffle coalesce 的物理读取修订

初始 PreparedPhysicalPlan 的计算、Schema、Hash 算法及输出桶数保持固定。当前新编译在窄链和 Union 组合结束后，统一从实际片段和输入图推导 `PhysicalShuffleReadGroup`；每组记录参与端口/Exchange/read_group、Task 身份、原桶数和连续边界。执行计划 v25 已删除旧 `physical_read` 字段、校验和 AQE 适配；所有原生 coalesce 只消费 `PhysicalShuffleReadGroup`。旧保存图不转换、不执行，需重新编译。完整设计见[可组合合同](#可组合的计算身份与-shuffle-读取修订)。

兼容组的所有 Shuffle 输入必须有相同桶归属；完整广播 build 不参与桶合并。相同计算变体、独立 Union 分支分别分组，完整覆盖各自原桶域；有后继输出 Exchange 不再作为拒绝理由。当前实际准入 RowLocal、HashAggregate/PartialAggregate、HashDistinct/HashWindow、已证明的 PartialWindow 局部排名候选、无输出 lineage 的普通 HashJoin，以及 BroadcastJoin/MapPipeline；PartialWindow 仅保留候选并由最终 Window/Filter 重算，边界见[窗口候选合同](../work-items/native-window.md#windowgrouplimit-的候选裁剪合同)；仍需实际端口、完整桶和计算合同成立。Top-N/Range、输出 lineage、非 Shuffle 分区输入、表输出和无法证明的消费域保守跳过。当前兼容组使用至多两个 Shuffle 生产者快照，符合现有可合并一元/二元计算前沿；不等于任意多输入/混合 skew 重规划。

Coordinator 在全部依赖就绪且消费者未启动时，按独立组的完整物化逐次修订；多输入兼容组汇总双方实际字节，共用桶区间。每轮候选经既有 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划摘要和当前图，再安装未启动域。输出 Exchange 的桶布局不变，下游对合并生产者的引用去重；无 Exchange 的 Narrow 链仍须证明不会复制整个合并结果。计划快照比较覆盖 Task 变体、父分区身份、全部变体计算和读取组，不能以遗漏字段的比较授权安装。

大小策略适配 Spark v4.0.1 的 `CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads`、`ShufflePartitionsUtil.coalescePartitions`（无 skew）和 `AQEShuffleReadExec.partitionSpecs`：按实际字节连续装箱，小分区优先与较小邻居合并。沿用项目 64MiB 目标和 min(1MiB,target) 最小分区；尚不迁移 Spark defaultParallelism 分配策略。Parquet 空块含文件头，仍完整覆盖，不复制 Spark 对零字节块的省略。读取组编码/校验见[ExecutionPlan v25](../reference/protocols/execution-plan.md#编码格式与兼容)。

实际阅读 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用、AdaptiveQueryExecSuite 的合并读取与 SPARK-42101 Union 独立合并断言，以及 Spark v4.0.1 CoalesceShufflePartitionsSuite 的聚合/Join 合并与最小并行度断言；上游测试未运行。EXPLAIN 的 `shuffle_read_group`/`shuffle_read_skipped` 说明初始合同/拒绝原因；AQE advisory 的 coalesce candidate reason 区分选中、没有缩减/缺少协同来源、输入预算及未证明的消费域。诊断不授权共享或替代当前物化证明。安装仍是既有串行流程，不新增原子回滚、master 重启接续或完整 Spark AQE 保证。

## 8. 执行、失败与生命周期

PhysicalPlan 不持有可变 Worker/Attempt、当前物理位置或选中输出状态。源读取继续固定；任务与 Attempt 分开；Worker 成功仅产生候选，仍由 master 选择有效输出。阶段准备、编码、网络提交、任务成功、查询成功和结果消费是不同边界，沿[master](master.md)、[Worker](worker.md)及[分布式执行](distributed-execution.md)合同。

已物化选中边界参与修订时作为固定输入，保留 generation、Attempt 和原桶读取组证据。改变未执行部分策略须重新校验物理图、生成对应 Stage/Task，并沿原激活围栏安装；不能因为有 PhysicalPlan 就宣称安装已原子化或支持 master 重启接续。首期不扩展这些保证。

## 9. 架构验证要求

结构审查核对唯一物理决策权、字段/端口映射、完整输入覆盖、冻结计算合同和下层不重选策略。运行验证分别观察行袋、类型、顺序、错误与取消；复用另需观察实际生产次数和读取映射，AQE 另需覆盖选中输出、generation 与激活围栏。无 ORDER BY 不要求行序一致。测试范围和运行入口由[测试规则](../testing/README.md)维护；设计本身不豁免构建和行为验证。

## 10. 开源依据与保留差异

本方案静态读取 Spark **v4.0.1** 官方源码相关片段；仓库登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，该设计未独立校验 tag 与 commit 的对应关系。固定网页标签用于该设计设计对照，实现前应按仓库固定来源核验。

| 已读取源码/测试 | 采用的机制 | 保留的差异 |
|---|---|---|
| [partitioning.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala)：Distribution、Partitioning.satisfies、HashShuffleSpec/Coalesced 相关定义 | 要求与保证分离，满足与共同布局兼容分离；合并后保存原桶布局 | owned C++ 值与现有桶组协议；DuckDB Hash 而非 Spark Murmur3，不复制 Catalyst 表达式 |
| [EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)：ensureDistributionAndOrdering；[EnsureRequirementsSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala)：键顺序/重复键/子集和不兼容分区相关测试 | 自底向上补交换，协调多输入布局，再满足排序；借鉴负例 | 初期完整键和受证明单键，保留保守交换；不复制 Storage Partition Join、全部排序/表达式匹配或 Spark 分区数启发式 |
| [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) | partial 与 final 阶段及 final 输入聚集要求显式化 | 状态由 DuckDB EXPORT_STATE/combine/finalize，资格沿已有实现；未据此开放完整 DISTINCT 聚合 |
| [ReuseExchangeAndSubquery](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala) | 规范化后只复用独立 Exchange/子查询边界，保存消费输出映射 | 原生值/来源/求值与布局需单独证明，不依赖 Spark canonicalized 对象，不新增输出权威 |

DuckDB 固定 **v2.0.0**，设计依据包含只读原工作区源码归档并核对 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，与 `scripts/bootstrap_duckdb.py` 一致，未复用或修改其构建。实际读取 `src/planner/binder/statement/bind_logical_plan.cpp::Binder::Bind`、`src/execution/physical_plan_generator.cpp::ResolveAndPlan` 及 `src/include/duckdb/parser/statement/logical_plan_statement.hpp`：确认已绑定树接入、最大表索引状态、类型/列绑定到局部物理生成的顺序，且 statement 的 Copy/ToString 仍未实现。

另读取 `src/include/duckdb/execution/physical_plan_generator.hpp` 中 PhysicalPlan 的 arena/算子引用管理与 `src/include/duckdb/execution/physical_operator.hpp` 的状态、Source/Sink/Pipeline 接口，作为分布式描述与本地执行对象分离的依据。继续走 ClientContext 提交生命周期，不跨 Worker 传递物理算子对象；未据这些接口宣称跨进程物理算子重建不可能。

以下保留既有设计的具名上游依据和差异，不代表该设计重新审计或运行上游测试。完整 Spark 调度恢复、AQE 激活以及 DuckDB 全部优化、状态和序列化路径不在这些阅读结论的证明范围内。

### 10.1 节点表示选型的固定源码证据

Spark 主参照继续为 **v4.0.1**；Velox 的辅助参照固定到 **`944677660a9a50974d3f10179b9540ab63bf3b42`**，由官方仓库 refs/heads/main 查询取得 SHA 后，改用该 SHA 的原始文件读取，以下链接均固定提交。未引入 Velox 依赖，未本地构建或运行任何上游测试。

| 实际读取的来源 | 所读机制/测试片段 | 采用与适配 |
|---|---|---|
| Spark [QueryPlan.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala)、[SparkPlan.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) | output、inputSet、outputOrdering、requiredChildDistribution/Ordering、outputPartitioning、逻辑来源、Unary/Binary/Leaf 类型及执行入口 | 采用节点输入输出与要求/保证合同；不引入 SparkSession、RDD execute、metrics 运行状态到 plan 类 |
| Spark [TreeNode.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)、[ShuffledHashJoinExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) | withNewChildren 的输入数检查、mapChildren、transformUp 的子后父替换；具体 Join 的键/build/condition/children 参数 | 采用受控 with_inputs 和 typed 参数；ID DAG 需保留共享，不能直接照抄树遍历；不绑定本地 Hash 算法 |
| Spark [TreeNodeSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/trees/TreeNodeSuite.scala)、[SparkPlanSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/SparkPlanSuite.scala) | withNewChildren 的惰性 children、copy/transform 标签传播；canonicalized plan 不能执行及未降低节点拒绝 | 作为克隆/来源/未决节点边界反例；不据此承诺完整 canonicalization 或移植整个规则框架 |
| Velox 固定提交的 [PlanNode.h](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/PlanNode.h) | PlanNode 的虚析构、ID/outputType/sources/accept；AbstractJoinNode/HashJoinNode 参数和 NULL 模式；AggregationNode::Step；同文件 PlanNodeVisitor overload | 参考 C++ 只读基类/具体类、typed 参数及外部 visitor；cspark 使用 unique_ptr ID 节点表而非 shared_ptr children，保留多端口；不复制 Velox 表达式、folly 或执行器 |
| Velox 固定提交的 [PlanNodeTest.cpp](https://github.com/facebookincubator/velox/blob/944677660a9a50974d3f10179b9540ab63bf3b42/velox/core/tests/PlanNodeTest.cpp) | findFirstNode/findNodeById/is、重复排序键构造拒绝、NestedLoopJoin 输出类型错误、PartitionedOutput 参数反例、聚合阶段相关构造 | 作为构造/图访问/参数核验的设计依据；不将其字段名唯一性或拒绝重复排序键直接施加到 cspark SQL，后者仍需保留重复列槽和既有语义 |

核对结论：两上游实际采用节点类体系，因此类体系具有直接可参照的组织方式；这不证明 variant 不可行或继承性能更好。cspark 的 ID 图、Region/session、阶段派生与外部 lowering 是因既有职责作出的兼容适配。只读过上述相关片段，未审计 Velox 全套图序列化/执行 lowering 或 Spark 全部改写规则，没有测试/性能结论；后续实施仍按每个机制核对对应固定来源，测试运行可按已确认范围留到独立恢复事项。

### 10.2 绑定、分区与 Stage 边界的源码依据

DuckDB v2.0.0 的 `Binder::Bind(LogicalPlanStatement)`、`ColumnBindingRewrite::ApplyToChild`、`BinarySerializer` 支持已绑定区域的受控重建；cspark 另保存 session、RegionId、ValueId 和逐端口身份，避免本地指针跨边界。

Spark v4.0.1 的 `EnsureRequirements.ensureDistributionAndOrdering` 与 `EnsureRequirementsSuite` 提供先分布后排序、多输入布局协调及不兼容布局反例；`Dependency.scala`、`ShuffledRDD.scala`、`ZippedPartitionsRDD.scala` 和 `ZippedPartitionsSuite` 提供窄/宽依赖、固定 reduce 分区域及多输入覆盖依据；`DAGScheduler`、`ShuffleMapStage` 与 `DAGSchedulerSuite` 提供共享祖先、Shuffle 父依赖及迟到/失效事件的边界参考。cspark 使用 owned ID、端口和桶读取规则，不传 Scala 闭包，不据此宣称完整移植 Spark 的调度或恢复。

### 10.3 算子族接通的补充源码依据

固定版本仍为 Spark v4.0.1 和上述校验摘要的 DuckDB v2.0.0。实际核对 Spark `UnionRDD.scala`/`RDDSuite.scala` 的联合域及重复父依赖，`WindowExecBase.scala` 的分布/排序要求，`BroadcastHashJoinExec.scala`/`BroadcastJoinSuite.scala` 的 build/probe 合法性，以及依赖先行的 DAGScheduler 片段。采用其消费域和任务展开约束，不移植 Scala 对象、成本策略、自动共享或恢复状态。Window 保守 Single、逐区域物化与 Spark 的分布/流水线实现有明确差异。

DuckDB 实际读取 logical_expression_get、logical_distinct、logical_set_operation、logical_window、LogicalJoin/AnyJoin/CTERef、plan_subquery、plan_get/plan_filter/plan_projection/plan_top_n、aggregate_export 的 export/combine/finalize 及现有状态封装和 Range 工厂；读取对应 projection map、union、distinct on、materialized CTE pruning、complex topn、combine/count/sum export-state 测试片段。复用绑定、原生局部语义、状态及固定路由，不增加私有状态格式或本地执行算法。未运行上游测试，也未审计完整排序/Join/window spill、Spark 调度恢复及完整优化器。失败为显式拒绝或原生错误，运行重试/选中输出权威保持既有实现。

### 10.4 Sort/Limit/Window 规格核验依据

其余计算族的补充依据为固定 DuckDB v2.0.0 `logical_comparison_join.hpp` 的 Join 类型与 conditions、`logical_aggregate.hpp` 的 groups/expressions、`logical_expression_get.hpp` 及 `physical_expression_scan.cpp::Execute/EvaluateExpressionInternal` 的逐 seed/模板行求值、`range.cpp::RangeFunctionBind/RangeFunctionBindData` 的 generate_series 端点/NULL/步长，以及 `logical_dummy_scan.cpp` 的单行 seed。实际读取 `test_join_is_not_distinct.test`、`test_aggregate_state_bind_data.cpp` 相关片段、`generate_series_null.test` 和 `generate_series_overflow.test`。本项目只冻结已有 PP 计算描述，继续让不可变 Region 与原生函数持有表达式和算法；不迁移上游调度、恢复或 generator fanout，不新增聚合/生成器算法。未运行上游测试，ordinality 执行与全部 VALUES 标量组合未完整审计。

固定 DuckDB v2.0.0，归档摘要同本章前文。实际读取 `bound_result_modifier.cpp` 的 BoundOrderByNode Copy/Equals、`serialize_logical_operator.cpp` 的 LogicalOrder/LogicalLimit/LogicalWindow 字段及 `bound_window_expression.cpp` 的窗口相等与序列化；另读 `test/sql/order/test_order_by.test` 的隐藏排序键和 Limit/Offset、`test/sql/window/test_rownumber_orderby.test` 的帧边界、`test_window_rows.test` 的 exclusion 场景。采用其排序表达式/方向/NULL、切片和完整窗口帧语义，统计信息不参与计算相等。

实际读取 Spark v4.0.1 `ValidateRequirements.scala` 的递归分布/顺序检查、`EnsureRequirements.scala` 的必要排序插入，以及 `PlannerSuite.scala` 的顺序前缀、同 ExprId 不同 qualifier 与不匹配反例。采用绑定语义与要求独立核验；本项目的 LP 区域/PP 双快照是 cspark 编译边界的适配，并非复制 Spark 同名机制。未运行上游测试，未审计完整排序/窗口 spill、优化器、AQE 或恢复机制。

### 10.5 输入读取合同的补充依据

实际读取固定 Spark v4.0.1 的 [BroadcastHashJoinExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) requiredChildDistribution、outputPartitioning 和 doExecute：build 需 Broadcast，streamed/probe 无特定分布要求，执行逐 probe 分区配完整 build。读取 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的分布满足/必要交换插入，以及 [BroadcastJoinSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/BroadcastJoinSuite.scala) 的条件 Join 和固定 build side 相关测试片段。采用完整 build 与 probe 域不被隐式重选的语义；不迁移 Spark 内存 HashedRelation、分区属性扩展、调度或故障恢复。

本项目实际核对 PP properties/prepare、RDD domain/reads/replicated marker、Stage input 及 typed_execution 的覆盖、重复块、桶归属和 Exchange 身份校验。cspark 的 build 仍是选中输出的文件完整读取，由 Worker 内 DuckDB 完成 Join；已复制 probe 仅一个完整消费者是本项目逻辑单分区文件表示的适配。未运行上游测试，未核对全部 Spark Shuffle/取消/恢复机制。

### 10.6 表达式键物化的固定源码依据

实际读取本地固定 DuckDB v2.0.0 归档（摘要同本章前文）的 `plan_aggregate.cpp::ExtractAggregateExpressions`、`plan_distinct.cpp`、`plan_order.cpp`：采用输入投影、直接键引用和输出恢复；每个所需键 occurrence 独立，不添加 CSE。读取 `plan_window.cpp` 的分组/非易变 CSE、`physical_window.cpp` 的统一排序定义、`common/sort/hashed_sort.cpp` 的附加 payload 及 partition hash、`window_executor.cpp` 的 RANGE collection 注册与 `window_shared_expressions.cpp` 的非易变共享。因本项目跨物化边界使用列绑定，需显式修复 RANGE 端点 ORDER 操作数；未复制原生排序算法或扩大 Worker 协议。

实际读取上游 `test_group_on_expression.test`、`test_volatile_independence.test`、`remove_redundant_order_keys_side_effects.test`、`functions_that_error_are_not_reordered.test` 和 `window_expression_comparison.test` 的相关场景。采用只处理优化后保留键、守住条件/切片边界和易变独立性的约束；Distinct ON 的 ORDER 会复制到各 FIRST 聚合，提前共享易变键可能减少求值，因此对不能证明安全的易变 Window/Distinct 键保留拒绝。未运行上游测试，未审计完整 spill、UDF/所有表达式副作用或全部 Window 优化路径。

### 10.7 行域合同的固定源码依据

实际读取本地固定 DuckDB v2.0.0（归档摘要同前）的 `LogicalGet::GetAnyColumn/ResolveTypes`、`remove_unused_columns.cpp` 的基数载体保留及空聚合补 COUNT(*)、`logical_dummy_scan.hpp/.cpp` 与 `physical_dummy_scan.cpp`、`logical_empty_result.cpp` 与 `physical_empty_result.cpp`。采用零宽与基数分离、typed empty 零行、DummyScan 单行的语义，不把未知来源当空表。

另读 `physical_column_data_scan.cpp` 的零列 chunk cardinality、`data_chunk.cpp` 的零列 count，以及 `sql_export_values.cpp` 的每个真实零列行导出一列占位和零行 EmptyResult：采用内部载体这一兼容方式。cspark 用 RowWitness/常量投影适配现有非空文件 Schema，不复制 SQL 导出协议，不凭行袋相等推断任意 effectful/chunk-sensitive 重分块等价。读取 `empty_result_pullup.cpp` 对全局聚合及 Join 保留侧的区分；该设计不移植其优化规则。

实际读取测试 `test/sql/sql_export/zero_column_relations.test` 和 `test/sql/join/full_outer/test_zero_column_materialized_join.test`，覆盖跨 chunk、切片、集合、空输入和零列 Full Join 未匹配两侧。未运行上游测试，未审计完整恢复、全部零列来源、递归/一般零列 CTE 或所有有副作用函数。无外部输入闭合体的独立一次求值是现有 cspark Region/RDD 边界适配；没有新增调度、重试或状态权威。


无外部来源的查询根若包含已闭合子查询，先选择独立求值域，再处理其局部 CTE；不能先将 CTE 的 Dummy/VALUES 生产者拆成外部共享输入。无外部来源且自包含、无副作用/易变表达式的排序或窗口根使用 `SingleRegion(SourceFree, source_free_ordered)`，保留内部排序、peer 过滤及最终投影；片段编码重新验证家族、来源和绑定证明。这些区域只生成一个 Task，不依赖可选窄链组合，不改变有文件来源的分布规划。分析模板在生产编译入口明确拒绝执行。 自包含有序区域内的 `LogicalEmptyResult` 留在原生树中，不提取为外部 Empty 输入；它没有固定来源且保留零行及输出类型。普通 Join 等具有外部输入的关闭区域仍可用已有 EmptyNode 表示被统计裁空的一侧。依据固定 DuckDB v2.0.0 `EmptyResultPullup::Optimize` 对 Window/Project/Filter 的空子树传播及 `PhysicalEmptyResult::GetDataInternal` 的直接完成语义；不在 master 另算空窗口结果。`pg_partitioned_window` 覆盖统计裁空后的普通计数与复合键有序排名。

补充读取固定 DuckDB 2.0.0 的 `physical_cte.cpp::BuildPipelines/Finalize`、`plan_window.cpp`、`plan_order.cpp`，以及 `materialized_cte_sibling_column_pruning.test`、`annotated_and_auto_materialized.test`、`test_rank.test`。采用原生 CTE producer/consumer 身份和窗口/排序语义，整个局部区域保持原生执行；不复制内核流水线、改变恢复权威或运行上游测试。

聚合输出全部裁掉后的零列行域，沿固定 DuckDB `src/optimizer/remove_unused_columns.cpp` 的同一机制补内部 COUNT(*)，随后投影规范常量载体。保留分组集合 occurrence、空输入和原聚合的行数，不把零列聚合替换为其输入，也不将载体作为业务字段。实际读取该文件的空 aggregate/groups 分支及 Projection/CTERef 裁列逻辑；验证由零列行域合同及 ROLLUP/相关 scalar 的真实路径承接，不按 SQL 形状选择此修复。

### 10.8 GroupingSets 与闭合区域的派生输入依据

Closed 冻结另实际读取固定 DuckDB v2.0.0 `plan_subquery.cpp` 的 scalar COUNT/FIRST/CASE error 和 MARK/SINGLE 构造，以及 `test_complex_correlated_subquery.test`。共享身份核对 `physical_cte.cpp` 的 consumer_idx、独立消费状态和共享 exchange 引用，以及 `annotated_and_auto_materialized.test`；只采用生产对象与消费 occurrence 分开的合同，跨 Task 保留 cspark 文件发布；同一 Task 的共享采用原生 CTE 生命周期，见[执行区域](#窄依赖与-mapreduce-执行区域)。Range 冻结保持明确算法身份，现行采样边界及旧极值兼容见前述 Range 合同。未运行上游测试，未重审完整 CTE finalize 或恢复。

固定 DuckDB v2.0.0 `pushdown_set_operation.cpp` 在 Union 中删除空 children，但保留单个存活 child 的 LogicalUnion；全部为空时另生成 LogicalEmptyResult。`plan_set_operation.cpp` 将当前 children 列表交给 PhysicalUnion。故 PP UnionAll 允许 1..N 个已保留输入，零输入仍拒绝；这是承接已优化 LP 的构造合同，不自行实现空分支裁剪规则，也不恢复已删除输入。

Union 逐分支/逐分区域沿固定 Spark v4.0.1 `UnionRDD.scala` 的 parentRddIndex/parentPartition 与重复 occurrence，以及 DuckDB v2.0.0 `physical_union.cpp` 的独立子 pipeline 汇合；读取 `test_full_outer_join_union.test` 的重复分支及自连接行袋反例。cspark 为保持现有单结果 Stage、完整文件 Schema 和逐分支选择，在同一 PP Union 节点的 Stage 展开中增加显式规范化片段，不迁移 Spark 调度器或 DuckDB pipeline 状态。未运行上游测试。

PartitionLocal 冻结校验另实际读取固定 DuckDB v2.0.0 `logical_filter.hpp`、`logical_projection.hpp` 与 `projection_pullup_projection_map.test`：Filter 的谓词及 projection_map、Projection 的表达式及独立输出绑定分别保留。cspark 不修改这些计算，只在已有区域快照中核对步骤类型、顺序和计算身份，按同一输入绑定规则允许 producer 重绑。未运行上游测试，未审计或迁移上游恢复机制。

共享读取身份另核对固定 DuckDB v2.0.0 `binder/tableref/bind_basetableref.cpp`：每次 CTE 引用通过 GenerateTableIndex 生成独立关系绑定；`logical_cteref.hpp::GetColumnBindings` 使用该设计 table_index。读取 `test/sql/cte/materialized/test_materialized_cte.test` 的同读者重复投影、双读者笛卡尔积及顺序/Limit 场景。cspark 采用相同的引用身份区分，SharedBoundary 数据仍只生产一次；SharedRead 按 source ValueId→该设计新 ValueId 建图，同次重复槽保留等价。输入 SlotBinding 仍指向共享生产者原值，不把读取身份修改为重算或第二份数据。同一 Task 的原生 CTE 共享见[执行区域](#窄依赖与-mapreduce-执行区域)，跨 Task 不迁移上游 streaming/fanout 或恢复机制，未运行上游测试。

去重/集合冻结核对实际读取同一版本 `logical_distinct.hpp`（distinct_type/targets/order_by）、`logical_set_operation.hpp`（operator type/setop_all），以及 `distinct_on_order_by.test`、`except_intersect_collation.test`。cspark 只校验 PP 选定语义与模板一致，继续由 DuckDB 执行比较、选行及集合算法；没有新增去重或集合优化规则。

实际读取固定 DuckDB v2.0.0 `logical_get.cpp` 的函数/绑定序列化、`bind_logical_plan.cpp` 的 Binder 表索引起点，以及 cspark 来源连接状态与替换测试；新增片段本地端口重绑复用这些函数与绑定约束，不改变 Worker wire、调度或恢复权威。分组输入另核对 `in_clause_rewriter.cpp`、`compressed_materialization/compress_aggregate.cpp`、`compress_string.cpp`、`compressed_materialization_utils.hpp` 与 `compressed_materialization_grouping_sets.test`。只适配既有优化后 LP，不导入相应优化规则，未运行上游测试。

实际读取固定 DuckDB v2.0.0 `grouping_sets_optimizer.cpp` 的 expansion、cascade、state CTE 与 finalize/UNION 重绑，`aggregate_rewrite_helper.cpp` 的易变键/参数提前物化及 ColumnBinding 替换，以及 `column_binding_replacer.cpp::ApplyToChild` 和 `test/optimizer/column_binding_rewrite.cpp`。读取 `grouping_sets_optimizer.test` 与 `multiple_empty_grouping_sets.test` 的重复集合、真实/合成 NULL、计算键、FILTER、空输入和展开分支；未运行上游测试。

分布式 GROUPING SETS 默认采用[共享输入独立分支](../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式)，保守路径仍可选择。cspark 保留所选 DuckDB 关系优化产生的内部状态、combine/finalize 及相关子查询基数守卫，只把经证明自包含的完整输入子图切出到已有 PP 工厂。逐条父子边界向上更新 binding 与 projection map，不按列名猜测。GroupingSets 键沿普通恒等投影/普通完整分组/内部 CTE 槽追踪，不跨合成 NULL 分组建立恒等关系；原始集合 occurrence 不去重。冻结模板编码同时核对输入端口、槽和 ValueId，公开结果依原始 binding 映射，隐藏排序字段不冒充公开分组输出。

普通 PP 切分不跨未知来源、外部相关引用、Delim 或不支持的中间类型；可能失败或易变表达式仅在完整消费域内切分，Limit/Join 等不传播完整需求证明。GroupingSets 保持一个完整输入，Union 输出成为这个输入的独立关系域，不把 Union 列错误等同于某个分支列。必要时预先选择有限的 `SingleRegion(ClosedNativeRegion, grouping_sets_input)`，整体保留输入子树中的表达式、内部类型和短路位置；边界输出必须是公共业务类型，未知节点、游离相关/CTE 依赖仍拒绝；标量基数守卫仅在完整私有输入域内与原子树一起保留，不单独抽出或提前执行。无法证明唯一输入时明确能力拒绝，不构造违反单输入合同的 GroupingSets。

Grouping 输入中的非相关大 IN 列表可按固定 DuckDB 改写保留局部 MARK Join 和 CHUNK_GET；集合/NULL 语义仍由原生区域执行，不将 MARK 拆出成跨任务状态。普通输入切分继续拒绝 SINGLE 与标量基数守卫；完整私有输入在自包含、完整消费和绑定证明齐备时保留原生 FIRST/COUNT/CASE/error 及 SINGLE。Delim、自由相关依赖和未闭合 CTE 作用域继续拒绝。原生分组压缩函数以 `CMUtils` 内置函数身份及精确字符串/整数签名证明原业务键来源；整数压缩还要求原整数域常量 min、直接列和严格缩窄 unsigned 结果。任何输出沿该压缩或其恒等别名传播的候选都不直接成为业务输入边界，压缩投影继续留在原生分组域。该证明与普通 ColumnBinding 恒等边分开，压缩 UHUGEINT 保留在模板内，不加入公共类型映射。

选定根 GroupingSets 构造前，由 `cte_scopes.hpp` 按 table-index、词法 owner 和全部 read occurrence 证明输入作用域。仅对无 state、无相关/递归、无易变/副作用且依赖可见的业务 producer，将原 owner 连同 producer 的 owned 节点移动到覆盖所有读取的完整 UnionAll 输入；目标可含已移动的业务 owner 外壳。原 owner 位置剥除，不复制 producer、不修改 CTE index、read table-index 或字段绑定。依赖 owner 内层先处理；Join/Limit 不作为透明边，域外消费者、producer 的不可见依赖或无完整目标时保持原树；归一化本身不是通用自由引用验证器，后续 Binder 与完整输入校验仍须拒绝未闭合读取。该步骤归分组输入绑定准备，不注册优化规则，不改变 CTE 的生产/停止模式或恢复权威。

固定 DuckDB v2.0.0 的 `plan_cte.cpp`、`LogicalMaterializedCTE/LogicalCTERef`、`CTEFilterPusher::FindCandidates` 和 `plan_subquery.cpp` 提供 owner/读取身份、STOP_WHEN_UNCONSUMED 与 scalar 守卫依据；实际读取 `test_materialized_cte.test` 中 MATERIALIZED+LIMIT 的后部错误不得触发反例，以及 `materialized_cte_sibling_column_pruning.test` 的作用域与独立字段保留。cspark 只适配有限完整输入的 owner 归属；不迁移上游 CTE exchange/fanout 或相关优化规则，未运行上游测试。

嵌套 grouping 的 export/combine/finalize 级联现在通过普通 SharedBoundary/SharedRead 和分布式聚合承接，不再选取旧 `grouping_sets_state` 完整 Single builder。当前合同与源码依据见[状态及内部宽整数](#内部宽整数与已展开-groupingsets)。source-free 子查询仍遵循既有独立一次求值合同；其他复杂 GroupingSets 的资格以实际优化后 LP、键和类型合同为准。

另读取 `remove_unused_columns.cpp::CTERefPruner`：原生剪列会更新 types/chunk_types 和绑定，但保留 bound_columns 标签。SharedRead 以压缩后的类型、比较合同及生产者槽校验，保留生产者内部标签，公开名称仍来自 ResultContract；不据标签长度拒绝合法读取。普通及闭合编码的重复 ValueId 优先按明确 source→target 槽保留 occurrence；缺少必要重复槽时拒绝，不用另一同 ValueId 槽顶替，唯一值仍允许已有子集/重排。正常 count-only CTE 剪列保留载体列，一般真正零列 CTE 元数据仍不在该设计支持范围。

### 已有 Exchange 的代表引用

已有 Hash/Broadcast Exchange 的等价候选由固定原生桥接证明，master 在必要准备之后选择只读代表引用，展开任务前重新核验。保留冻结物理/RDD合同图及引用方字段身份，实际展开沿代表前进并裁剪重复独占祖先；逻辑等价不是任意字段或生产者替换权限，不引入新的物化边界、Task协议或运行输出权威。当前准入、开关、正常执行证据及未完成的故障专项见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)。


### 排名上界的 WindowGroupLimit

LP→PP 的可选候选证明为安全排名上界选择显式 O30 Partial，分组、排序和界值由 typed Spec 及冻结区域
共同核验。Partial 只保留每个输入分区内的候选，最终由现有完整域 Window 和原过滤重新计算；
不宣称局部排名是最终排名，不把普通 LIMIT 当作并列排名裁剪。
准入、开关、固定 Spark/DuckDB 源码依据及保留差异统一见[窗口合同](../work-items/native-window.md#windowgrouplimit-的候选裁剪合同)。

### 编译校验证据的首次交接

Stage lowering 完整校验后，将 opaque `ExecutionPlanValidation` 随 `LoweringResult`、`CompiledQuery` 传到首次执行快照。快照仍比较完整计划头、Stage 内容及依赖；完全一致时共享已有 Task 基底和绑定校验证据，任何改动沿既有失效传播重新检查，不提供可由调用方设置的“已验证”标志。外部 wire 解码不接纳此内存证据，查询身份和 wire 容量检查仍在快照边界执行。公共 Task 定义与逐分区绑定的契约见[Task 协议](../reference/protocols/task.md)。

受检计算的共享覆盖原生编译、Region 组装、多输出折叠、校验用 Region/Task 绑定视图、AQE 编译和描述。`EncodedPhysicalFragment`、编译 Region 及 `PlanStage.checked_computations` 交接不可变计算所有者；此附加项不编码、不参与业务语义比较、不拥有调度状态。每个可变值入口按完整片段内容核对附加对象，不一致则重新校验，不能凭 Stage ID 或地址复用。生产校验直接借用受检 Region 的子计算与原始 Task 绑定，以节点索引维持依赖和 AQE 失效传播，不构造临时 Stage/Task 图。公开的 owning 展开入口仅供检查与差分测试使用；AQE 替换计算时同步交接新对象，输入域改变仍沿完整绑定/依赖验收。

外层 Region 和内部叶绑定的端口、覆盖、输出布局及动作约束共用协议层的只读绑定规则；生产校验直接读取 PlanTask/TaskView，不构造临时 TaskSpec 或虚构文件路径。真实 TaskSpec 仍校验查询身份、计算来源、实际目录、输入位置和字节声明，外部解码及运行请求入口不因共享规则而跳过检查；计划的生产者域、读取种类及 AQE 传递失效仍由原分布式校验负责。

叶片段编译在全部能力标记与格式修订确定后，通过 `finalize_native_task_fragment` 一次协议验收并创建不可变受检计算；初次编译及 AQE 交接同一对象，不在包装层重复验收或事后修改。DuckDB 树/输入校验、公开可变值入口及外部解码仍保留原检查；工厂返回值与受检对象不一致时仍重新验收。

结构化 Region 构造和外部 Region 解码共用 `validate_region_graph`，检查拓扑、Schema、共享求值、输出覆盖及可达性。编译器直接保留已检查的结构和子计算，变体比较使用完整值相等，不以传输文本或哈希作为相等证明。快照保存 Shuffle 读取分析供描述消费；描述不重新解析载荷或推导跳过原因。外部解码仍完整检查，DuckDB 可变逻辑树复制与 Task 内执行隔离不变。

选中结果统计以受检基底绑定每个 Task，再保留 Manifest 身份、输出覆盖和数值溢出检查。快照显式 wire 输出及首次 SHA 计算复用各基底的规范编码；SHA 的字节定义不变，原始值的导出/独立物化入口仍保留完整 wire 验证。

无界聚合窗口的 EXCLUDE 与有序整帧复用既有坐标、原生状态扫描和有界状态重叠；按左/当前/右子帧有序合并，完整消费及状态资格不足时保留原路径。实现与尚未构建/测试的边界见[所属工作项](../work-items/native-global-window.md#无界聚合帧的排除与有序状态)。

### 普通复合组键的 Hash 沿用

普通分组Complete/Partial/Merge/Final保留已满足完整有序组键、全部键可见的输入普通Hash；Partial在未知输入或键序/类型/比较域不匹配时保持Unknown。全局无组聚合仍Single，GroupingSets不借用普通组证明。完整分布事实与可选省Exchange选择分开，普通分组聚合可作为同元组消费者。旧单键54/56证明保持原合同，复合元组使用[格式62/Task73](../reference/protocols/task.md#task73复合聚合分布证明)。状态计算、内存和spill继续归DuckDB，未新增阶段或计算中间编码。

<a id="union-shared-domain-traversal"></a>
### Union 共享分区域搜索

`shared_union_partition_domain` 在单次判定内按 `(OutputRef, depth)` 记忆已完成的布尔搜索结果，避免多条窄依赖路径在相同深度重复展开同一上游子图。缓存只属于当前不可变准备计划/分区图的本次调用，不跨查询、不同Union或图校验调用共享，不成为分区属性或执行状态权威。最多保留每个输出引用129个深度状态；相同引用在不同深度仍独立判断，不能让超过深度预算的否定结果覆盖短路径可达的SharedBoundary。额外内存与记忆状态数成正比。

保留原条件：SharedBoundary命中为真，Exchange及已拼接Union截断，只有父子partition向量完全相同时才沿窄依赖继续搜索；`depth>128` 返回假。最外层仍核对输入完整包含域及直接Exchange，分类结果决定沿用同ID分区或按输入顺序拼接，不修改行袋、分区ID、读取端口或Task编译。每个搜索状态最多展开一次，状态数受输出数与既有深度界限约束；不把这一结构界限表述成规划/SQL墙钟收益。

生产可达性由带来源行的ProjectSet整数生成器证明：`build_seeded_generator_slices` 的多个分支复用同一seed输入并汇合到Union，不必先经过SharedBoundary或Exchange。`union_partition_traversal` 通过真实NativeQuery构造、固定DuckDB规划、物理准备与RDD展开生成八分支样例，仅在测试宿主编译的RDD源码中统计节点查询；将必须的最外层输入检查与递归搜索分开计量。该样例限制相同深度的重复展开，另用独立最短路径参考核对深度128/129、长短路径及输入顺序、Exchange截断和关闭生成器切片的合法路径。未测量CPU、分配开销或真实业务收益。

固定上游依据为Spark **v4.0.1** 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler.getMissingParentStages](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 及 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的“getShuffleDependenciesAndResourceProfiles correctly returns only direct shuffle parents”：沿窄依赖搜索、Shuffle边界截断并用visited避免共享上游重复展开。cspark保留自己的SharedBoundary、分区域和128深度合同，因此按输出引用和深度记忆结果，而非直接复制仅按RDD身份的visited集合；不迁入Spark调度器或改变运行期行为，上游套件未运行。

`native_physical_layout_contract` 保留Union顺序拼接、非连续父分区ID、重复输入、分支隔离、Schema映射和篡改marker拒绝；`native_physical_pipeline` 与 `pg_distributed_generators` 分别承接原生执行区域和真实PG/双Worker生成器交接。验证范围不等于全部融合、复用或物理多机组合。

### 复用实例的固定内置身份

Master 的 `NativePlanningRuntime` 与 Worker/执行器的 `DuckDBInstance` 在实例发布前初始化固定 DuckDB 2.0.0 的三参数 BIGINT `generate_series` 定义。首个受管所有者完成进程只读缓存的初始化，后续所有者复用该定义；缓存不持有数据库或 Connection。BIGINT `+` 在物理规划会话的 catalog 事务内取得定义。标量子查询基数守卫在检查表达式的连接及事务内取得 VARCHAR `error` 定义，并核对原生错误消息。

服务实例和配置的隔离保持：一个 Master 仍向规划/分析会话注入同一 Runtime，各请求独立 Connection；Worker 共享模式仍使用其共享执行实例。独立服务的配置和引擎失效不互相传播，显式隔离执行模式不被强行改成共享。没有服务所有者的旧独立编译 API 在首次核验时，通过统一的短生命周期 standalone Runtime 捕获同一只读快照并立即释放，后续复用定义；这是保留独立 API 合同的后备，不能宣称这些入口也只使用调用者的实例。生产 Master/Worker 已在实例发布前捕获，不经过此后备。

源码依据为固定 DuckDB 2.0.0 `range.cpp` 的内置函数注册、NULL/overflow 测试及既有标量函数身份核验合同。只调整固定定义的取得与所有权，不改变生成算法、聚合/窗口计算或恢复行为。捕获在实例启动时记录 `native.builtin_identity_capture`；须同时报告启动和查询边界，不能把初始化时机变化本身等同于节约相同工作。

### 计划校验的输出域与容量

Master 的生产输出完整性校验按 `(Stage, port)` 缓存输出域总基数，通过 Stage 的 Task 索引取得具体生产 Task 的桶区间；合法性用身份和区间成员关系，完整性用所选坐标去重后的基数与域成员关系共同证明。按桶读取只比较该桶上的生产 Task 域，不构造全部 `Map×Reduce` 坐标集合。显式输入路径仍保存实际输入坐标，以检查重复、漏读、错误来源；共享读取继续沿范围覆盖证明，PartitionPairs 保留配对唯一性与完整性约束。原生 Region 的拆解校验证明沿用相同规则，不改变运行时 Stage、Attempt、AQE 或重试身份。 区域内未发布的 Hash 计算按已绑定输入证明唯一逻辑桶和键布局。分支拼接或配对可以给外层 Task 另编号，只有发布输出的计算才将推导结果与 Task 声明的分区核对。

图容量上限为 400 万条，按原始执行 Stage 持有的 Task、Exchange、输入引用、端口、端口索引和键字段计数。超限时记录 Stage、Task、越线类别、全图分项合计和条目最多的五个 Stage。分项汇总只在超限后计算。融合区域的每个校验节点借用原始 Stage 的 Task 索引，按 Task 的计算变体推导节点成员以及输出域，不保存逐节点的 Task 位置或输出索引。展开后的节点与 Task 配对仍逐一验证。独立的 400 万条扫描上限按节点可能检查的外层 Task 位置数累计，包括变体过滤时跳过的位置。快照/原生模板/传输字节等既有独立保护保持；此条数保护不是 RSS、磁盘或网络预算。Shuffle 运行时的块索引和下载展开另归 Shuffle，不在本次 Master 校验修复内。

依据为 Spark **v3.5.2** `ShuffledRowRDD.scala` 的共享 `ShuffleDependency`、`CoalescedPartitionSpec`/`PartialReducerPartitionSpec`/`PartialMapperPartitionSpec` 范围，以及 `ShufflePartitionsUtilSuite.scala` 的单/多 Shuffle、空分区和合并范围测试；`MapOutputTracker.scala::ShuffleStatus` 将运行期选中 Map 输出状态另行管理。采用共享域/范围原则，cspark 继续独立验证原生片段的来源与完整覆盖，不迁移 JVM、MapStatus 编码或全部 Spark AQE。未运行上游测试。Q4 的旧制品只规划证据见 `runs/q4-graph-capacity-diagnostic-20261110/report.html`，不作为新制品验收证据。
