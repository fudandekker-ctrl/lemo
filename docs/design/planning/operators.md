# 物理算子与完整计算域

本文维护算子族的输入要求、输出保证、完整计算域与组合证明；共同模型见[物理计划](../physical-plan.md)，必要准备与展开见[编译合同](compilation.md)。当前优化选择接口归[优化器参考](../../reference/optimizer-framework.md)，SQL 值语义归[语义参考](../../reference/sql-semantics.md)。固定依赖身份与阅读基线见[内核参考](../../reference/planning-kernel.md#111-依赖身份和阅读方式)。

[片段图](../physical-plan.md#fragment-dag)沿用各算子族的语义要求和反例。下文的具体类目录约束现行算子树，片段图可以用局部计算与端口连接共同表达同一策略。

## 共同模型与节点目录

<a id="36-完整物理节点目录与共同合同"></a>
### 完整物理节点目录与共同合同

“完整”限定为本项目当前已知 SQL 计算族及本方案的分布式支撑节点，不代表 Spark/DuckDB 全部功能。目录对每个族给出可选定的具体实现和拒绝边界，不是只列 enum。每类节点必须明确具体类、参数形状、构建/校验分派和拒绝边界；尚未明确的扩展只写目标与待解问题，不预造执行机制。

每个节点合同统一包含：`kind/参数 → 输入数与消费域 → 语义载荷/输出映射 → 输入要求 → 输出保证 → lowering/边界 → 非法/未恢复处理`。表中的 Schema、完整类型/NULL、值映射、模板/session 身份、完整域和公共错误合同继承[字段合同](../physical-plan.md#34-标识端口和参数的字段合同)及[错误与不变量](compilation.md#54-计划状态错误与不变量)。输出基数由 DuckDB 语义决定，不要求新增估算器。输出保证只声明下表允许的内容；没有声明的属性为 Unknown/无顺序，不能自动继承。

`kind` 对应下列 28 项；`Exchange.kind`、JoinType、阶段角色和集合模式是有界参数，不再为每个 SQL 函数或每种 Join 保留侧复制类。与旧 LocalNodeKind 不是逐名一对一关系。

<a id="361-来源与分区内计算"></a>
#### 来源与分区内计算

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O01 Source | SourceSpec；0 输入、1 输出，固定源 Schema/值槽 | 输入无；输出分布未知，只有经来源布局证明才可增强；无 SQL 顺序 | 固定范围→Source Partition；重复范围保留，来源不完整拒绝，不访问 latest |
| O02 Empty | 公开 Schema/值槽；0 输入、1 个零行袋输出 | Single 的显式空分区；无顺序推论 | 零输入 typed empty Task；父级全局聚合仍执行并产生初始化结果，不删除父节点 |
| O03 Values | 有序列型、行模板 RegionId、独立/关联域模式；0 或 1 seed 输入、1 输出 | 默认完整 Single 域；有 seed 时消费全部 seed 行并保留每行展开次数 | 全部输入 Gather 后由 DuckDB 求值；关联模板的词法外引用未封闭则拒绝，不按源文件重复完整常量表 |
| O04 Generator | 函数/参数模板、类型/端点/步长、ordinality 和 seed 绑定；0 或 1 输入、1 输出 | 固定受控生成器合同，默认 Single；不从 ordinality 宣称全局交付顺序 | seed 完整域执行；错误/NULL/零步长遵循已选模板；任意 LATERAL/多 SRF zip 未定义则能力拒绝 |
| O05 PartitionLocal | 非空 Filter/Project/表达式步骤与 RegionId、值槽映射；1 输入、1 输出 | PerPartition；Filter 不移动行，直接 Project 可映射分区保证；局部顺序须另有保序证明 | 按父分区执行，可沿合法 Narrow 融合；模板不能含隐藏 Join/全局聚合/全局 Limit/Exchange |

Scan 是 Source 对固定读取的描述，不另造重复 Scan 节点。原生片段里的 Input 是端口绑定，不是生产图的“未知来源”节点。普通标量函数/CAST/UDF 内联表达式归 O05/对应模板，不为每个函数新增分布式节点。

<a id="362-join-与封闭子查询"></a>
#### Join 与封闭子查询

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O07 HashPartitionedJoin | JoinSpec、完整条件与 residual、等值比较模式；2 输入、1 输出 | CoPartitioned；两侧 Hash 合同及桶组相容；普通 Inner 可保留对应键，Semi/Anti/Outer 只传播经证明的保留侧 | 对每个桶组执行完整本地 Join；Outer 未匹配行仅归属所属桶；无等值键/比较域不合法拒绝，不用 Hash 相等替代完整匹配 |
| O08 BroadcastJoin | JoinSpec + 明确 build/probe 侧；2 输入、1 输出 | probe PerPartition、build 完整 ReplicatedBuild；通常保留 probe 分布，无顺序保证 | build 全量发布后每个 probe Task 读取一次；Inner 可任选合法侧，Left/左 Semi/左 Anti 只能 build 右侧，Right/右 Semi/右 Anti 反之；该局部实现不独立交付 Full；全外连接的未匹配归属须由[全域分解](#非等值与任意条件-joindistinct-on)证明 |
| O09 SingleJoin | Join 类型、完整谓词/输出模板；2 输入、1 输出 | 两侧 Complete+Single；输出 Single，无顺序 | 复用已有完整域 Join 合同。RDD 可接入已经核验的完整计算输入，或两侧均有一个实际 Single Gather reader 且完整覆盖其唯一 reducer；历史图的校验与解码沿用原合同 |
| O29 PartitionedNestedLoopJoin | Inner/Cross、Left/Right、LeftSemi/LeftAnti、完整谓词、streamed/replicated 端口；2 输入、1 输出 | 复制模式为保留侧 Any、另一侧完整 Broadcast；Cartesian 为两侧 Any、输出 Unknown，不新增顺序保证 | Right 流右侧，其他流左侧；INNER/CROSS 可按 P×Q 配对；原生片段重证实际类型、来源与角色。Full 不直接进入该局部节点 |
| O10 ClosedSubquery | Scalar/Mark/Single/Delim 模式、外层/相关域键、NULL/多行处理、原生封闭区域；按区域声明 1..N 输入、1 输出 | 有 stream_port 时外层 PerPartition、其余完整 Broadcast，输出沿外层分区域；否则 Complete+Single/独立 seed | 原生区域保留三值、基数错误与相关域；不宣称输出 Hash/全局顺序，不将未封闭外引用变成跨 Task Apply |

O07 的 JoinType 目录包含 Inner、Left/Right/Full、左右 Semi/Anti；每一项是否运行可用单独标记。SQL NOT IN 不能未经 NULL/三值证明直接标为普通 Anti。各 JoinType 分别证明分布资格，不能默认套用 Inner 合同。O10 允许封闭区域内部保留 DuckDB 去关联产生的局部 Join，但必须标明封闭原因、输入域和模式，不允许区域内部启动另一个分布式编译器。

<a id="363-聚合去重和集合"></a>
#### 聚合、去重和集合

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

<a id="364-顺序窗口与范围辅助"></a>
#### 顺序、窗口与范围辅助

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O20 Sort | OrderSpec + PartitionLocal/Global 范围；1 输入、1 输出 | Local 为 PerPartition；Global 必须 Single 或相同 Range 边界+桶消费顺序；建立指定局部排序保证 | 每个相应域 DuckDB Sort；Global 消费合同未实现则 Gather；Hash 或 Range 路由本身不声明桶内有序 |
| O21 TopN | 排序键、N、offset、LocalCandidate/GlobalFinal 角色；1 输入、1 输出 | Local 仅产生候选，不是完整查询结果；Global 完整 Single，但可以是有后继 Exchange 的中间节点 | 可选图为 local top(N+offset)→Gather→global top/offset；保留候选规模溢出/错误合同，任何阶段未定义时使用显式全局 Sort→Limit 或拒绝 |
| O22 Limit | limit/offset 的已绑定值、LocalCandidate/GlobalFinal、必要顺序引用；1 输入、1 输出 | LocalCandidate 为 PerPartition，必须与唯一完整最终消费者配对；Global 为 Complete+Single；不自行建立排序，继承需证明 | 局部仅取 N+offset，offset 只由最终域执行；无序 LIMIT 也不得各分区 offset 后拼接；有限消费的求值需求沿原模板，WITH TIES 等未定义扩展拒绝 |
| O23 Window | 同 spec 函数组、分组键、排序、ROWS/RANGE/GROUPS 帧/排除、导航/default 模板、输出映射；1 输入、1 输出 | 同窗口分组完整 Clustered+组内排序，无分组为 Single；输出保持行袋并附加窗口值 | 每个完整窗口域执行原生模板；多 spec 可明确串联节点，不能错误共享排序/帧；保留 peer、空帧、导航越界和求值边界，不推断结果已全局有序 |
| O24 RangeBounds | 排序/类型合同、桶数、确定的边界算法与空/全相等/NULL 策略；1 数据输入、1 边界输出 | Complete+Single，输出标记为边界元数据，不是业务行袋 | 通过原生/受控边界工厂产生绑定该设计 Plan/Revision 的 BoundsId；参数只写“自动采样”而无算法合同不能 Prepared；不要求首期实现采样或均衡算法 |
| O25 RangeRoute | BoundsId、排序合同、bucket 输出隐藏槽和等值边界归属；数据+边界 2 输入、1 数据输出 | 数据 PerPartition；所有 Task 使用同一完整边界；每行且仅一 bucket | O24→边界广播→O25→Range Exchange→Local Sort；NULL/边界重复需唯一归属，隐藏桶号不能暴露为业务列。缺少相同边界证据拒绝 |

Top-N 的 GlobalFinal 约束作用于它自己的完整输入域：单 Task、单完整 Gather/Single Narrow 输入；不要求它是查询末端，也不禁止其结果继续进入 Join 或其他 Exchange。固定 Spark v4.0.1 的 [limit.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 中 `TakeOrderedAndProjectExec.doExecute/outputPartitioning` 将 Top-N 汇成 SinglePartition，后继分布由 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 按消费者要求补齐；已读取 [TakeOrderedAndProjectSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/TakeOrderedAndProjectSuite.scala) 的空/单/多分区、非根节点和投影对照，并核对实现中的 offset 处理；未运行上游测试。Lemo 继续使用自有 Stage/Task 与 DuckDB 片段，不引入 Spark JVM 或改动局部候选算法。`native_physical_pipeline` 验证两个子查询 Top-N 接 LEFT/INNER JOIN 的真实结果，并保留多 Task 和分区输入的拒绝反例；PG 正式入口由 resident 场景观察。

完整 ORDER BY（包括中间排序）默认选择分布式 Range 路径；关闭 `range_sort` 仍可对真实单生产分区执行完整 Sort，多分区原始行 Gather 受 Stage 生成前校验约束。必要准备保留隐藏键及完整字段身份。`SampledRangeV1` 按全部已证明的直接排序键、方向和 NULL 顺序形成 DuckDB 原生比较键；同一完整键进入同桶。桶内仍按原全部键执行 DuckDB Sort。中间 Range Sort 覆盖每个路由桶的全部生产者，下游必要排序由独立准备满足，不能把局部顺序当作 Single。

隐藏的未设别名 HUGEINT/UHUGEINT 键可用于现有 Range 采样、路由和桶内排序。采样准备允许宽整数通过内部列布局，协调器从原始子列绑定验证比较类型，Worker 还原整数后生成 DuckDB 原生排序键。物理列描述沿用 NativeValue 的 UUID 载体和解码类型证明。聚合状态及公共结果仍按原准入规则校验。固定 DuckDB v2.0.0 的 `create_sort_key.cpp` 分别为 INT128 和 UINT128 生成排序键，Lemo 复用该编码。

固定 Spark v4.0.1 的 [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala) 以 `OrderedDistribution` 表达全局顺序要求，[`ShuffleExchangeExec`](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 对 Range 分布单独采样并构造边界，[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 覆盖分区采样上限和空输入。Doris 3.0.3-rc01 的 [LogicalSortToPhysicalQuickSort](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalSortToPhysicalQuickSort.java) 分别构造本地排序后归并与完整输入 Gather 排序。Lemo 复用既有 Range 和 DuckDB Sort，只对已证明的多分区原始行集中施加准入校验。未运行上游测试。

Draft PP 选择并连接 `RangeBounds(Partial) → RangeBounds(Final) → RangeRoute`，公共准备落实样本 Gather 与同一 BoundsId 的 Broadcast。Route 之后的 Range Exchange 和 Local Sort 仍由 Planner 显式选择，EP 核对 BoundsId、桶数与路由输出槽。Partial 是普通 Task：同一个 DuckDB 原生全局聚合执行 `count(*)` 与 `arg_min(完整排序键, random(), 1024)`，以随机优先级保留至多1024个行 occurrence；只在聚合后展开有限样本，输出 `(BLOB 排序键, DOUBLE 权重)`，每个样本权重为原分区行数/实际样本数。空输入不产生样本，NULL及重复键经原生排序键正常参与；不缓冲全量业务数据或另造采样执行器。

Final 是普通单 Task，Gather全部选中样本，原生按键合并权重、计算累计权重，并在累计权重跨越目标分位时选择严格递增边界。只在有限摘要上运行分组/窗口/list；对外使用至多N−1个BLOB字段的固定原生STRUCT及边界计数，不增加LIST公共协议或通用行序列化。Route与Partial必须引用同一个已求值生产者，保留共享求值、选中输出与代际失效；不能重新计算易变来源。Final保留一个广播行；桶数不因样本不足或重复键而改变，允许空桶。权重是行数估计，不能承诺字节均衡或消除相同完整键热点；最多10000个源分区时摘要行数上界为1024万，宽排序键仍有真实内存/传输成本。

路由只在Shuffle批次边界借用原生排序键和STRUCT边界，每批验证一次严格有序边界，再二分查桶；本地业务计算与排序仍归DuckDB。`create_sort_key`是DuckDB自身的有序比较表示，不是业务行传输信封，不用于代替Hash。它避免原极值插值的大整数double缩窄和字符串截断，但生成排序键及样本堆有CPU与内存成本。旧`ExistingNativeRangeV1`与格式19/33保留严格兼容解码，新边界阶段/Route使用格式52、Task63；Sort保留其既有完整键/输出字段证明。Worker从固定原生计算配方重建并比较实际树，包括计数、随机优先级、容量、权重、分组/窗口、边界和字段顺序；未通过该证明的UNNEST不取得新执行资格。Spec、完整摘要覆盖、广播身份、同一数据域及逐桶完整消费继续由各层校验。

源码依据：实际读取Spark **v4.0.1** [RangePartitioner](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partitioner.scala) 的sketch/determineBounds/getPartition，[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的完整排序键投影，[PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 的权重、失衡输入、空输入及边界测试。采用采样、权重和有序边界；Spark在Driver选边界，lemo沿既有Final Task完成。固定DuckDB **v2.0.0**（归档摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)）实际读取`plan_sample.cpp`、`physical_reservoir_sample.cpp`及`reservoir_sample.test`，确认原生蓄水池接口不直接返回总体计数；经范围讨论，改用原生`arg_min_max.cpp`的有界N堆与count同遍历，另读`arg_min_max_n.test`、`create_sort_key.cpp`与`create_sort_key.test`核对类型/方向/NULL。未迁入Spark蓄水池、失衡重采样、JVM或AQE重切Range；未执行上游测试，未据此声明端到端性能、物理多机或完整spill/恢复验收。项目验证范围及实际报告以交付记录为准。

<a id="365-交换共享与完整域区域"></a>
#### 交换、共享与完整域区域

| 编号 / 节点 | 参数与输入输出 | 要求及保证 | lowering 与拒绝边界 |
|---|---|---|---|
| O06 Exchange | ExchangeSpec；1 数据输入、1 数据输出；Range 另有显式 BoundsId 证据 | Hash→确定键/Hash/桶布局；Gather→完整 Single；Broadcast→带模式的完整复制；Range→共用边界/桶序。所有交换默认无局部顺序 | 生产/消费依赖和读集合显式生成；交换不是必须独立一个计算 Task。Range 的边界依赖作为控制/元数据依赖，不凭文件名证明相同 |
| O26 SharedBoundary | SharedId、完整生产域、求值/发布合同；1 输入、1 共享输出 | 不增加分布保证；选定 Single/Hash 等原布局，物化后不自动保序 | 明确一次生产、多次消费；不因消费者 LIMIT 缩短生产域；控制其发布但不另选有效 Attempt |
| O27 SharedRead | SharedId/生产 OutputRef、消费 occurrence、列槽重映射；1 共享依赖、1 输出 | 读取约定生产域及布局；布局变化须显式 Exchange；不自发复用其他同名 CTE | 多引用每次消费次数保留；无法解析或递归引用拒绝；多个别名不改变共享生产次数 |
| O28 SingleRegion | 白名单语义原因、区域类型、所有外部输入/值映射；0..N 输入、1 输出 | 每个业务输入 Complete+Single，输出 Single；无源常量可为 0 输入 | 保留不可切分的局部闭合区域，如已标明求值边界；不能用“其他所有算子”包住整条分布式查询，也不能调用旧 split/Stage 编译器 |

O26/O27 是计算共享而非 Catalog 中间表；SharedRead 的生产引用构成拓扑依赖，不新增任意查找的运行时共享缓存。O28 白名单原因只允许 `SourceFree / ClosedEvaluation / ClosedNativeRegion`，其中 ClosedNativeRegion 必须附目录中涉及语义族、封闭必要性及不得跨越的边界；可直接表达的 Join/聚合不能用它绕过目录。

<a id="366-参数总表角色和排除范围"></a>
#### 参数总表、角色和排除范围

除[字段合同](../physical-plan.md#34-标识端口和参数的字段合同)外，目录要求以下 owned 参数族：`EmptySpec`、`ValuesSpec`、`GeneratorSpec`、`LocalRegionSpec`、`ClosedSubquerySpec`、`AggregateStateSignature`、`GroupingSetsSpec`、`DistinctSpec`、`SetSpec`、`WindowSpec`、`BoundsSpec`、`RouteSpec`、`SharedSpec`、`SingleRegionSpec`。其中表达式和窗口帧的原生对象仍归 Region；公共值存已绑定的键、模式、类型、角色与边界摘要，并在编码时和模板重验，不复制全部 DuckDB AST。

节点目录只维护 kind、名称和输入元数，不保存另一份静态“已接通”能力表。构建、合同验证、展开/编码和运行证据分别核对：Prepared 的门槛是实际图通过对应构造与校验，后续展开和编码仍须通过各自节点实现；未接通的实际操作显式拒绝，不能从 enum 或目录项推断运行可用。已验证能力与范围由能力矩阵及专项证据说明。

本目录不新增流处理/递归 CTE、一般跨节点 Apply、一般 UDF/UDAF 注册执行或 Distributed SortMergeJoin 算法。DuckDB 局部选择 Merge/NestedLoop/Hash 不等于 Lemo 已支持相应跨节点物理实现。写入候选由根 ResultContract/既有写入组合交接，Catalog 提交、DDL、Portal 和游标不是本计算图的新物理算子；若以后改变这些职责需单独设计。

<a id="37-现有语义族到目录的覆盖"></a>
### 现有语义族到目录的覆盖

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

<a id="38-组合推演与模型闭合检查"></a>
### 组合推演与模型闭合检查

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

<a id="6-分布式改变哪些计算"></a>
### 分布式改变哪些计算

| 形状 | 必须保持的合同 | 首选实现 |
|---|---|---|
| Scan/Filter/Project | 完整扫描域、字段与重复次数；分区内语义一致 | 原生子树，Lemo 仅组织 Split 和端口 |
| 等值 Join | 两侧完整覆盖、同键同桶、共同类型/Hash；广播侧不重复贡献 | 规划 Hash/Broadcast，Worker 运行原生 Join；局部 build 侧仍可由 DuckDB 选择 |
| 外连接/Semi/Anti/Mark | 未匹配行、NULL 和存在性判断的完整域 | 分别证明分布策略，不能套用 InnerJoin 规则 |
| Aggregate | partial 状态与最终值分开；DISTINCT/FILTER、空组/NULL及溢出一致 | 优先原生状态导出/合并/finalize；无资格时按完整组或 Gather 执行原生聚合 |
| Sort/TopN/Limit | 全局顺序、NULL 顺序、OFFSET/WITH TIES；局部排序不是全局排序 | 全局 Gather 或已证明 Range/合并；局部 TopN 必须保留最终步骤 |
| Window | 同一分区/peer/frame 具备完整输入与排序 | 按完整 PARTITION BY Exchange，无键则 Gather，再原生执行 |
| DelimJoin/DelimGet、CTE、多消费者 | 捕获域、共享生产者、内部引用和求值次数一致 | 首先保留依赖闭合区域为完整片段；证明后再分布式拆分 |
| 集合、DISTINCT | 完整行等价类、NULL、重复次数 | 按完整键/行分发或 Gather，保留原生计算 |

保留 CTE 的共享求值合同不等于要求单任务。对完整固定输入的分组 COUNT 和 DECIMAL SUM，
可用实际本地 Parquet footer 行数沿 UNION/Inner Join 建立保守行数上界，再以参数类型范围证明
计数与 SUM 累加、合并和最终精度不会溢出；仍检查参数、分组及子树的可失败/易变表达式。
通过证明的 producer 沿已有分布式聚合状态路径执行，各引用保持独立字段身份和同一选中输出；
不能以估计行数、仅确定性或最终结果恰好未溢出来替代该证明。未知、远端不可读取的 footer、
宽精度未证明 SUM、窗口等继续保留既有求值边界，不能直接放开全部聚合。

输入完整域与数据物化分开处理：已声明 Worker 共同可读的固定 `file://` 来源可直接绑定到
消费任务，保留全部路径、重复次数及范围，不先读写一份原表副本。临时数据是否合理取决于用途，
并非“非 Shuffle 一律不落盘”：真正 Exchange、广播缓存、共享计算结果缓存、内存不足时的
落盘及 spill 均可有独立价值；不可仅为了普通来源交接而重复转存已有可直接读取的数据。
当前切片及尚未消除的其他闭合区域见[完整输入合同](../../work-items/gather-input-contract.md)。

完整片段/Gather 是同一分布式规划器可选择的正确实现，不是回退 PG 或旧 SQL 执行器。
它不代表可以随意收集无限数据：仍须遵守资源预算、spill 和明确失败。
递归、易变/副作用函数、未开放 DML 等不因原生引擎支持而自动开放。

### 实现与验证入口

实现范围与固定制品证据统一见[能力矩阵](../../development/capabilities.md#验证边界)，测试选择见[测试规则](../../testing/README.md)。本设计的节点目录和合同不构成运行通过声明。

### 算子分布式演进的共同约束

分布式能力沿同一条 LogicalPlan → PhysicalPlan → PhysicalRDD → Stage/Task 链路扩展：native_planning 建立计算及输入域合同，物理准备满足属性并插入必要 Exchange，RDD/Stage 只具体化已选方案，Worker 用 DuckDB 执行局部原生计划。新增算子形态不另建调度入口、传输编码或局部计算引擎，也不在任务展开时补选全局算法。

审计完整输入路径时，必须区分以下原因，再决定是否修改实现：

- **语义完整域：** 普通 Window 要求完整逻辑窗口组；无 PARTITION BY 时整个输入就是一个组。全局最终聚合、最终 TopN、一次性无源种子也有各自完整域，不能按 Single/Gather 节点数计算缺口。
- **已有可分解算法：** Partial/Merge/Final、局部候选与全局截断、完整组 Hash、Range 排序和已证明的摘要前缀分别沿现有物理规格接入。选择分解不取消普通算子的完整域校验；关闭可选优化仍保留合法保守方案。
- **证明或表示不足：** 类型/Hash/排序、字段来源、完整输入覆盖及可失败/易变表达式求值位置尚未证明时，先定位具体形态；不能以放宽校验或逐行序列化替代证明。
- **规模或策略限制：** 完整 build 复制、热点完整组和静态展开预算可能限制规模，但已存在分布式算法；是否引入另一策略须有适用谓词、成本和容量依据，不能把复制改名或搬移后宣称成本消失。
- **尚未接入的关系语义：** 递归、一般相关 Apply/LATERAL 和一般 SRF 不属于自动取消集中执行的范围，须先闭合其独立语义及执行合同。

普通分区 Window 的所有键均满足既有直接物化列与原生 Hash 资格时，`WindowSpec` 持有已选路由，`WindowNode` 声明完整有序键元组的聚集要求，公共准备据此满足共置；路由仍在 Shuffle 批次边界使用原生 Hash/CombineHash。任一键不合格时保留既有合法单键路线，完全无合法键则保留完整域；内部 combine_aggr 状态窗口保留原格式49与原路由，不纳入本次复合能力。完整逻辑 PARTITION BY、排序、ROWS/RANGE/GROUPS 及排除语义仍交给 DuckDB，不能将一个完整窗口组拆到多个桶。普通窗口不新增输出顺序或AQE改选保证；原输入键完整可见时保留普通Hash元组，跨计算省交换须有格式61/Task72的原生来源证明，见[窗口输出沿用](../../reference/protocols/task.md#task72普通-window-输出分布证明)。格式55/Task66的元组重证见[Task协议](../../reference/protocols/task.md#task66普通-window-复合路由)。

下游分组（含 DISTINCT 改写）沿用窗口输出的 Hash 路由时，物理编译按该路由在实际输入布局中定位键，并为匹配的字段补齐 DuckDB 比较域。窗口投影可产生新的属性 ID，仍需按实际输入键验证。已绑定的 RANGE 帧沿现有窗口能力编码，保留同排序键行的 peer 语义。

固定偏移的 `GROUPS` 窗口沿用 [peer 组编号和精确 RANGE 边界](../../reference/planning-kernel.md#bound-groups-window)。

PG 已绑定的普通聚合窗口支持将 BOOLEAN FILTER 传给 DuckDB 的窗口聚合。谓词只控制帧内参与聚合的行，排序、分组和帧边界仍使用完整输入。该入口遵循固定 DuckDB v2.0.0 的 `bind_window_expression.cpp` 与 `test_window_filter.test`，沿用已有 Task 能力标记。Spark 4.0.1 的通用分析规则仍保留原窗口 FILTER 拒绝语义。

PG 入口的动态 `NTILE` 使用 DuckDB v2.0.0 `WindowNtileExecutor::GetData` 的逐行桶数语义。桶数为 NULL 时该行返回 NULL，非正值由原生窗口报错。现有 Window Task 消费完整窗口域，桶数留在原生窗口表达式中，结果按 PG 接口转回 INTEGER。Spark 4.0.1 的标准构造仍要求可折叠桶数。

固定 Spark **v4.0.1** 的 [WindowExecBase.requiredChildDistribution](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 对有分区键窗口要求 ClusteredDistribution，无键要求 AllTuples，同时由 `requiredChildOrdering` 声明窗口输入排序。Lemo 的 Hash Window 将局部排序留在原生窗口片段中，物理输入和输出只声明有证明的分布；[WindowExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala) 在完整组内处理帧。[BroadcastNestedLoopJoinExec.requiredChildDistribution/outputPartitioning](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 要求一侧完整广播，仅在对应 Join/保留侧语义下沿流侧分区；[AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 区分 Partial/Final 及阶段中的 FILTER。本项目采用这些完整域与阶段职责，局部实现继续归固定 DuckDB；既有全局窗口分解是显式扩展，不代表普通 Window 的完整域要求已经取消。上述为源码核查，未执行上游测试；Doris 未完成固定提交与测试核查，不作为本节机制依据。

所有新增分解先说明原生算子或既有分布机制为何不足，复用现有字段身份、选中输出及依赖失效恢复。边界复制、范围摘要或位置查找只能作为经过证明的物理策略；必须说明输入放大、求值与错误语义以及适用范围，不能仅为消除 Gather 引入。当前仍集中执行的具体形态见[完整域与缺口](#剩余完整输入域及能力缺口)，实现与验证状态归能力矩阵。

<a id="remaining-complete-domains"></a>
### 剩余完整输入域及能力缺口

以下按 owning constructor/消费合同核对，而非按 Gather 节点数量计数；关闭可选优化后的保守计划不算新增缺口。

| 路径 | 当前边界 | 通用补齐方向 |
|---|---|---|
| ClosedSubquery Scalar/Mark/Single/Delim | 有唯一外层物化输入、其余完整 build 的证明时，沿外层分区域执行；原生相关域及 NULL/多行错误保留 | 下游已有分布式构造支持的 ComparisonJoin、聚合、窗口、DISTINCT 与集合操作在闭合子查询输出外独立选择分布；MARK/SINGLE 及 Join 自身拥有子查询表达式时仍由封闭域负责，闭合域内部的全局操作、源无输入 seed、易变或未证明的读取仍完整域；不提供任意跨 Task Apply |
| Limit/Offset 与中间 Sort | 常量有限 Limit 使用逐分区 N+offset 候选再全局截断；中间 Sort 可使用已有 Range 路由，Project/Filter 保留分区及局部顺序 | OFFSET-only 使用同一物化输入的计数前缀和分区截断；有序输入必须证明完整 Range 域。未证明顺序的形状保持完整消费。可失败/易变表达式仍受有限求值域保护 |
| Generator / Values 的种子域 | 固定三 BIGINT streaming generate_series 按已物化种子分区展开；单行常量范围按元素序号切片。Values 的独立字面量种子只执行一次 | 规范物化 seed 可按元素位置切片，连续 ordinality 通过同源位置恢复；未证明布局保留完整域。动态/相关参数沿既有前端准入 |
| GroupingSets 残余闭合状态图 | 默认展开共享输入与独立分组分支。超出展开预算时可进入原生完整输入路径，集中多个分区原始行的已识别后备会[在规划时报错](../../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式) | 保留集合 occurrence、GROUPING 掩码与合成 NULL，逐分支建立完整组或 Partial/Merge 状态证明；不能把多集合直接按第一组键分桶 |
| 无 PARTITION BY Window、全局聚合最终合并、源无输入标量 | 必要全局语义或单种子；不等于原始输入都需要 Gather | 全局聚合先局部状态再合并已实现；整分区/累计可合并聚合、有限 ROWS/GROUPS/当前 peer 和已证明排名采用显式分布式分解；普通无分区键 Window 仍要求 AllTuples，完整输入后备受 Stage 前准入校验，见 [全局窗口](windows.md) |
| 易变/可失败 ClosedEvaluation 与未证明类型域 | `SingleRegion` 的求值次数、错误、精确类型与来源保护 | 先建立需求/来源证明，不能以取消校验代替算法 |

核对参考包括实际读取的 Spark v4.0.1 `limit.scala::CollectLimitExec`（局部候选再全局 offset）、`WindowExecBase::requiredChildDistribution`，以及 DuckDB v2.0.0 `limit_pushdown.cpp`（offset 与 volatile 限制）、`range.cpp` 的逐输入种子状态。该清单是源码范围核对，不声称通用分布式 Apply、范围生成器切分或任意 Window 已实现；对应未实现目标需要独立合同和验证，不能作为同一门禁放开。

## Join 与闭合子查询

<a id="分区非等值-inner-join"></a>
### 分区非等值与任意条件 Join

已有扩展格式的 Inner Comparison Join 可以在等值键之外保留布尔 ON 谓词。[片段分区校验](../../../modules/query/native_fragment/src/fragment_partition.cpp)在生成和恢复时都要求存在等值键，并保留原端口、纯度和角色检查。额外谓词留在候选行对上求值，无匹配的行不应触发其中的乘法溢出。旧格式、无等值键的 Comparison Join 和外连接均不由此获得该能力。依据为 DuckDB 2.0.0 的 `plan_comparison_join.cpp` 与 `test/sql/join/hash_join/hash_join_residual_predicates.test`。局部算法仍由 DuckDB 选择。

`PartitionedNestedLoopJoinNode`（O29）让保留侧沿已有 RDD 分区域执行，另一侧完整复制；Right 交换 streamed/build 角色。Inner/Cross、Left/Right、Semi/Anti 与 Full 分解的精确合同、上游依据及容量差异见[非等值与任意条件 Join](#非等值与任意条件-joindistinct-on)。原生 codec 重证实际类型、来源和角色，全图拒绝 streamed 桶重复、build 缺块或与所选合同不符的角色。原有格式20/Task29仍限于普通非等值 Inner；扩展能力通过独立格式和 Task 门禁接入，见[Task 协议](../../reference/protocols/task.md)。恢复、取消及 Attempt 选择权威不变，不能由此推断跨 Join 融合或巨大 build 状态问题已经解决。

普通确定性 INNER/CROSS 可选择双侧分区配对（`cartesian`）：输出域为父分区数 P×Q，按父域顺序用除法/取余定位左右输入，支持非连续父分区编号。两侧要求 Any/PerPartition，输出不继承 keyed layout 或顺序。可选优化器对 Inner/Cross 分别用固定行数（优先）或估算输出行数乘实际输入列的估算行宽，再与广播字节门限比较。每个候选还须独立通过行数上限，默认 10000 行，两项均含上限。压缩文件和 Shuffle 字节不参与此项资格检查；行数、行宽未知或乘积溢出时该侧不合格：仅一侧合格时选该侧，两侧合格时选较小侧，相等选右侧。未知侧不参与选择；均不合格、禁用自动广播或显式 Shuffle 时采用配对，显式 BroadcastRight 保持广播右侧。逻辑左右输入、完整谓词与输出字段顺序不变，仅选择 streamed/replicated 端口；左侧完整复制使用格式64/Task76，旧格式的固定方向不变。任务数上限为 131072，超出明确拒绝，不放宽容量限制。LEFT/RIGHT/FULL/SEMI/ANTI 不进入配对。

对保留侧固定的非等值 Join，Draft PP 校验保留侧为 `PerPartition`，完整复制侧为 `ReplicatedBuild`。准备后，RDD 从同一端口合同继承保留侧分区域，每个 Task 映射到对应保留侧分区及完整 build 的逻辑分区 0。双侧分区配对的两端口都是 `PerPartition`，按已选 Cartesian 映射读取。RDD 可按槽位直接确认连续输出域中的分区成员，其他编号沿实际分区域查找。左右父分区域仍按位置映射，支持非连续编号。EP 使用 RDD 的读取映射，并在片段校验中复核原生 Join 的端口和保留侧。该边界对应 Spark v4.0.1 的已选 build 侧、`requiredChildDistribution` 和 streamed 分区域，Lemo 继续使用 DuckDB 计算原谓词。[BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) · [CartesianRDD](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/CartesianRDD.scala) · [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala)

<a id="nested-loop-computed-input-boundary"></a>

**继承输出顺序的广播 Nested Loop Join。** 本地 SF 0.01 Q23 曾在 `task.fragment` 被拒绝。完整 native 计划确认两个子计划各有自己的 Source 端口，实际冲突来自 Join 上方的局部 Order。Spark 4.0.1 的 `BroadcastNestedLoopJoinExec` 从 streamed 分区迭代器继承排列，Lemo 的 DuckDB 局部 Join 在输出端显式恢复已声明的排序。RDD 到执行片段的转换沿用 SortAggregate 的一对一本地 Sort 分解，Join 核心继续复核两侧端口和分区，Sort 引用同一实际输出布局。现有 Region 融合规则和 Stage 数量校验约束这条窄依赖，无新增 Task 格式。 [BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala#L64)

双 Worker 回归已验证 Join 核心与输出 Sort 在同一 Region，以及非空、重复和空 build 的完整结果行袋。现有 Nested Loop Join 片段无法证明 streamed 侧的键路由，规划器将其 Hash（含合并桶）、Range 和分区集合属性降为保留分区数的 Unknown。下游确实需要键分布时，`EnsureRequirements` 通过现有 Exchange 建立新布局；完整单分区和局部输出顺序仍可复用。执行图和 Worker 继续核对实际读、桶域及来源。 [Spark 4.0.1 EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L51)

本地双 Worker、SF 0.01 的原版 Q23 已在 AQE 开启和关闭时完成执行，两个结果都与固定 DuckDB oracle 按顺序比较一致。该结果只覆盖本地小规模场景。

普通聚合在 DuckDB 能提供完整整数分组键范围时，按各键范围的组合数估算最终输出行数，每个键为 NULL 预留一组。最终输出按现有行宽模型登记字节估算，供广播选型使用。未知范围和乘法溢出保留原回退。Spark 使用分组列 NDV，本项目复用固定源已有的精确范围来估算可能的分组数。

左右选边依据实际读取固定 Spark **v4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的 `SparkStrategies.JoinSelection.createBroadcastNLJoin`、`JoinSelectionHelper.getSmallerSide` 和 `BroadcastNestedLoopJoinExec` 的 build/stream、requiredChildDistribution 与原左右输出投影；测试读取 `JoinSuite` 的选型、BuildLeft 控制和 SPARK-34593 分布属性断言。采用双侧资格、较小侧及相等选右规则；复用本项目端口、完整 Broadcast 输入与 DuckDB 原生局部计算，不交换关系树，不接入 Spark JVM 广播对象、运行期改选、更多 Join 类型或内存保证。固定 DuckDB v2.0.0 的 `BuildProbeSideOptimizer` 及其测试说明已有局部换边；它可关闭且成本口径不同，不能代替独立分布选边。未运行上游测试；失败、取消、输入失效和 Attempt 选择沿原所有者，不新增恢复语义。

配对通过既有 Stage/Task/Shuffle 选中输出交接，每个 Task 只消费一个左逻辑分区和一个右逻辑分区；一个逻辑分区可含多个选中块。全图校验左右块域完整、左分组不重叠、每组配对右域恰好一次。沿用已有 Attempt 选择、输入失效恢复和取消，未引入新调度状态或公共阶段。原生格式53/Task64明确区分该合同与完整复制；局部完整谓词及算法由 DuckDB 执行。配对数和输入重复读取可能增加，不承诺总比较量、网络量或运行时间下降。


<a id="sf1000-q2-task-input-validation"></a>
2026-11-10 的 SF1000 Q2 只规划验收通过内部图和快照容量校验。使用原 SQL、1281 个 HDFS 文件、256 分区，开启 AQE，启动 0 个 Worker，沿用当时的容量上限。保持 9 个 Stage、2308 个 Task，Hash Join 节点 ID 为 25，无 Cartesian。输入记录从 528131 降至 4612，单 Task 的最大输入记录数从 1282 降至 3。Stage 21 的 1280 个 map 与 256 个 bucket 的逻辑读取关系保持完整，256 个 reduce 共保存 768 条范围记录。PG 展示验收见 [有界 EXPLAIN 摘要](../../reference/protocols/execution-plan.md#explain-display-boundary)。

上游依据：Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CartesianRDD::getPartitions/getDependencies/compute`、`CartesianProductExec::doExecute` 与 `JoinSuite` 关闭自动广播的非等值 INNER/外连接选择测试。采用分区配对与完整谓词语义；不移植 UnsafeCartesianRDD 的 JVM 行缓冲。实际读取 DuckDB v2.0.0 `physical_cross_product.cpp`、`physical_blockwise_nl_join.cpp`、`physical_nested_loop_join.cpp` 的 Sink/Finalize/ExecuteInternal 和 `test/sql/join/cross_product/test_cross_product.test`，局部缓存、NULL 与空输入仍由原生引擎负责；未运行上游测试，未声称所有局部 Join 算法都有相同 spill 能力。


计算后接 Exchange 的展开沿既定 RDD 依赖接入生产 Task 的输出 writer，而非先写普通文件再由独立 Task 读回分桶。Hash/Gather/Broadcast 共用该路径：生产输出只有一个直接消费者、不是公共结果/显式 SharedBoundary、Exchange 槽映射和 Schema 恒等、生产任务尚未拥有 Exchange 布局时，将既定输出布局附到生产 Stage。PP 与 RDD 节点保留，计算和 Exchange trace 指向同一 Stage；`LoweringResult.inline_outputs` 标记未物化的内部输出，不为它伪造文件坐标。共享消费者或非恒等映射保留独立读取/映射，不能覆盖已有输出、忽略投影或改变字段身份。Worker 已有 query chunk→Shuffle writer→完整发布路径不变，重试仍重做整个 map Task，消费方仍只读选中 Attempt 的完整桶。

新增源码依据为固定 Spark v4.0.1 [ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 的 child.execute→prepareShuffleDependency，和 [DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的窄依赖连续执行与 Shuffle Stage 边界；读取 DAGSchedulerSuite 的缓存祖先、失败/取消及 FetchFailed 场景。采用生产计算直接进入 Shuffle writer 的边界，保留 Lemo C++ 原生片段和文件/块合同，不迁移 Spark 调度器或恢复权威，未运行上游测试。该 Exchange writer 步骤与后续[窄链组合](compilation.md#窄依赖与-mapreduce-执行区域)分别持有自己的输入映射与分区证明。不按 TPC-DS 编号、表名、列名、行数或超时选择路径。

#### 通用聚合状态物化边界

DuckDB 已生成的 export / Join / combine_aggr / finalize 保留原生表达式及频次参数。未选择显式分阶段构造的普通 LP Aggregate 即使导出状态也选择 CompleteAggregate，按原分组键保证同组完整；只有显式构造并拥有 Partial/Merge/Final 合同的执行链才逐分区执行 Partial。状态类型不决定执行阶段。Project、Filter、Join、SharedBoundary/SharedRead 保留状态的 ValueId、槽位和 AggregateState 角色；没有基于查询编号或“含状态”新增 SingleRegion。现有完整域算子的必要 Gather 不因此消除。

原生模板保留 DuckDB 的完整状态类型；Task 输入/输出 Schema 对可无损物化的已准入标量状态（含原生 VARCHAR）采用底层列类型，宽整数与受支持 STRUCT 使用既有原生列载体；其余布局明确拒绝。适配仅发生在 Task I/O，计算片段不插入自定义 pack/unpack 函数。PP 状态身份使用固定构建与完整类型签名，不能用省略函数参数的显示名作身份；聚合 Spec 随 Stage 请求交接，并与冻结模板核对。文件级完整身份与物理 Schema 在输入投影前校验；标量直接引用列缓冲区，受支持复杂状态沿原生嵌套列交接。状态仍不能作 Hash、分组比较、排序键或公共结果。失败继续走普通任务失败/候选输出发布合同，无新增恢复权威或 Task 字段。当前 I/O 规则及源码/验证边界见[聚合状态参考](../../reference/aggregation.md#原生规划的状态路径)。

上游依据为 Spark **v4.0.1** 的 [AggUtils.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 与 [BaseAggregateExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala)：显式阶段、缓冲区身份及 Clustered/AllTuples 输入要求；DuckDB **v2.0.0** 的 `modules/query/optimizer/src/partial_aggregate_pushdown.cpp` 和 `test/optimizer/partial_aggregate_pushdown.test`：状态导出、合并、Join 重数及空/NULL 语义。保留的架构差异是 Lemo 传输 DuckDB 原生状态列或版本化状态信封，而非导入 Spark JVM 缓冲区与运行时；未迁移新的优化器、调度或 AQE 机制，未执行上游测试套件。

#### 自动 map 端聚合与最终合并

`state_aggregates` 默认开启。普通标量聚合由 LP→PP 入口核对原生状态类型、combine 回调及成对 export/import 回调，选择 Partial → Final 或沿既有 Complete 路径。原生构造器按已选阶段绑定并冻结计算，Exchange 由公共物理准备按 Final 的输入要求落实。有分组键时要求聚集，无分组键时要求完整单分区，见 [Spark 4.0.1 BaseAggregateExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/BaseAggregateExec.scala#L85-L102)。关闭开关只停止该选择，不省略完整组输入准备。已含状态导出的普通非空分组也逐项核对状态类型、合并能力和输出布局。合格时在生产分区上导出状态，按原分组键汇合后合并，逐列保留原来的状态输出或最终化为原标量。资格不足时按原完整组合同执行。FILTER 留在 Partial 的原调用中，Merge 不再应用输入过滤；DISTINCT 先由固定 DuckDB 的去重分支改写，剩余 DISTINCT 调用不能直接导出并合并局部状态。

分组键先沿已有键物化得到值；每个 map 分区输出组键与状态，跨分区按完整键建立同组输入，再合并、最终化。分阶段的全局聚合只汇集各 map 状态，最终单任务合并状态。状态使用现有固定构建和完整类型身份的信封，DuckDB 执行状态导出/合并/最终化，不在本项目复制 SUM、AVG 或统计函数的状态公式。空输入、全 NULL、COUNT 的零值与 SUM 的 NULL 由原生状态保持。有限消费和可失败最终投影沿已有需求闭合规则，不能为了部分聚合提前求值被 LIMIT/OFFSET 抑制的表达式。

Spark 翻译的初始物理准备中，普通分组 Final 若经 Partial 继承多分区 Sort Merge Join 的 Hash 路由，仍需由实际执行片段证明分区归属。当前有序 Join 片段仅证明其输入路由。这条链在 Partial 与 Final 之间使用普通 Hash Exchange，沿用满足分组要求的原路由键和分区数，并补齐 Final 所需的局部排序。

无聚合函数的普通 GROUP BY（也包括 DISTINCT 改写后的去重分支）由 LP→PP 入口选择局部分组，构造器绑定局部节点及后续完整组归并；局部分组只输出键。普通全元组 DISTINCT 保留自身最终节点，Planner 可选接入同一局部分组构造。Spark 4.0.1 在逻辑优化阶段用分组聚合表达全行 DISTINCT，两者共用物理聚合规划。[ReplaceDistinctWithAggregate](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L2117-L2127) PP PartialAggregate 的空状态变体要求非空键及严格仅键输出；独立格式46/Task56/scope19 `PartialGroups` 在 Worker 恢复时证明单来源、无聚合调用、普通非空完整分组及逐行输入，不沿旧格式放宽资格。ROLLUP/CUBE/重复或空 grouping set 沿已有共享输入独立分支展开，每个分支采用上述普通聚合或全局状态合并，原集合 occurrence 和 GROUPING/NULL 身份保持。

实际读取 Spark **v4.0.1** `AggUtils.planAggregateWithoutDistinct/planAggregateWithOneDistinct`：无分布要求的 Partial、按组聚集的 Final，以及去重键参与中间分组；`DataFrameAggregateSuite` 的空输入、AVG、COUNT DISTINCT、多列去重和 ROLLUP/CUBE。固定 DuckDB **v2.0.0**（归档 SHA256 见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)）的 `aggregate_export.cpp::ExportAggregateFunction::Bind`、`AggregateStateSerialization` 调用和 combine 异常清理，`multi_stage_aggregate_rewriter.cpp::TryRewrite/CreateDistinctBranch` 的 FILTER/去重分支及全局空行连接，`partial_aggregate_pushdown.cpp::IsSupportedAggregate` 的局部提前聚合资格；阅读 `partial_aggregate_pushdown.test`、`distinct_aggregate_rewrite.test`、`bool_and_export_state.test`、`test_corr_state_export.test` 和 SUM/AVG 状态测试。采用阶段、状态合并和独立去重机制；此处仅跨 Exchange 分阶段，不迁移上游 Join 下推重数算法，也不引入 JVM、内核修改或新的恢复权威。上游套件未执行，Task 失败、取消及重试仍沿已有生命周期。

多组 DISTINCT 沿用 [Spark 4.0.1 的分支、组编号和两层聚合](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/RewriteDistinctAggregates.scala)。对于逐输入行必求值的确定性 DISTINCT 过滤条件和无过滤 DISTINCT 键，Lemo 将需要计算的值投影到 Expand 的子计划，再在对应分支引用投影列。Expand 仍执行原有的分支复制与合成 NULL，过滤专用参数保留原求值位置。

项目验证入口为 `pg_distributed_aggregates`（固定输入分成三个文件、双 Worker，核对开关两路的结果或规划准入）、聚合阶段/最终化/需求合同、片段与 Task 协议测试。不从源码或本机正确性结果推导性能、物理多机和任意扩展聚合函数能力。

#### 内部宽整数与已展开 GroupingSets

普通 GROUP BY 使用 GROUPING 时，DuckDB LogicalAggregate 或 owned 查询块的空 grouping_sets 列表表示隐含的完整键集合。LP→PP 在普通与闭合 grouping 两个构造入口将其具体化为一次完整键集合；显式空集合（列表中的空成员）、顺序和重复集合保持原样。GroupingSetsSpec 的非空集合校验不放宽，Worker 继续执行原有 DuckDB 片段。

本处适配实际读取了固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）中的 `src/planner/binder/query_node/plan_select_node.cpp`（向 LogicalAggregate 传递 grouping_sets/grouping_functions）、`src/planner/operator/logical_aggregate.cpp`、`modules/query/execution/src/physical_plan/plan_aggregate.cpp` 和 `modules/query/execution/src/operator/aggregate/physical_hash_aggregate.cpp` 构造函数（空列表展开为全部 group 键），并核对 `test/sql/aggregate/grouping_sets/grouping.test` 的普通 GROUP BY 返回 GROUPING=0、多键、NULL 与显式 CUBE 场景。采用相同隐含集合语义，具体化位置提前到 Lemo 的严格物理合同边界；不迁入新的聚合算法、恢复机制或复杂类型能力。未执行上游测试套件，项目验证范围见[当前工作项](../../work-items/native-planning-completion.md#pg-native-query-split-open)。

固定 DuckDB v2.0.0 可把 GroupingSets展开成普通 CTE、状态聚合与 Union。LP→PP 仅在优化后仍有多 grouping set 内核时选择原有 GroupingSets 完整输入实现；已展开的计划逐节点转换，不再按原 SQL 标记把整个查询当作单完整输入，也不再选择 `grouping_sets_state` 或 `compressed_aggregate` SingleRegion builder。各分组聚合沿原键聚集，原生 grouping mask、合成 NULL 和重复分支保持原表达式及 Union 槽身份。

`finalize(state) → HUGEINT → CAST/除法` 形成精确宽整数的中间边界。HUGEINT 是原生精确值，不是 Decimal38，也不是业务 UUID/BLOB。内部 NativeValue 角色保留真实类型：顶层 HUGEINT 在 Task I/O 引用同尺寸 UUID 列作为固定 16 字节载体，UHUGEINT 在 Task I/O 展平后整批复制 16 字节对象表示至 UUID 固定列载体，恢复时反向批量复制，避免跨 C++ 类型别名访问；计算图不插入传输函数。完整 128 位、NULL、类型和构建身份保留。Hash 合同使用实际存储列类型保证等值共同定位，不声称 UUID/BLOB Hash 等于原生整数 Hash，不提供载体排序或公共宽整数能力。AggregateState 仍不能作键；NativeValue 的 HUGEINT/UHUGEINT 仅在完整计算类型证明后作为原生排序键，不开放公共宽整数结果。Worker 恢复原生类型后继续执行原 CAST、除法与错误，不移动求值位置，不强制 Single。原生列载体的源码与未运行验证边界见[聚合状态参考](../../reference/aggregation.md#原生规划的状态路径)。

内部 NativeValue 也接受递归具有规范编码的 STRUCT：叶子限于可公开编码的精确标量及 HUGEINT/UHUGEINT，排除 FLOAT/DOUBLE、带 collation 文本和其他复杂类型。I/O 编码、反序列化与类型身份使用同一递归判定，保持字段顺序、字段类型、嵌套结构和容器 NULL；NULL STRUCT 与字段全部 NULL 的非 NULL STRUCT 不合并。可映射的固定类型递归使用原生嵌套存储列，宽整数叶子沿 UUID 载体适配；I/O 输出在独立视图规范父 NULL 下的后代有效位，再按实际存储列 Hash 分桶。空 STRUCT 或不支持的树明确拒绝列式交接，不提供逐值 BLOB 回退。受支持路径恢复原生 STRUCT 执行 DuckDB 组内比较，不声称载体 Hash 等于原生 STRUCT Hash。没有 COUNT/REGR_COUNT 特判、构造键盲目摊平或强制 Single，不开放公共 STRUCT 结果；内部递归存储类型由 Task41 门禁保护。

实际上游依据为固定 DuckDB v2.0.0 `modules/foundation/common/src/types/value.cpp::SerializeInternal/SerializeChildren`（NULL 标记、按字段顺序递归编码）和 `modules/foundation/common/src/value_operations/comparison_operations.cpp::ValuePositionComparator`（STRUCT 子值按 NotDistinctFrom 比较），以及 `test/sql/types/struct/struct_comparison.test`、`test/sql/aggregate/distinct/rewrite/distinct_aggregate_rewrite.test`。本项目对支持的 STRUCT 使用原生嵌套列与 I/O 有效位规范化，不支持的树保持能力拒绝；列式交接校验固定构建及完整原生类型。原生列读写依据见[聚合状态参考](../../reference/aggregation.md#原生规划的状态路径)，未运行上游测试套件。浮点序列化保留原始表示，而等值语义合并正负零及 NaN，因此不能借此接入浮点复合键。后续须分离无损值传输与等值路由键；不得在 pack 中改写原值，或把普通 BLOB Hash 冒充原生 STRUCT Hash。复合键的历史记录见[工作项](../../work-items/native-planning-completion.md#pg-native-query-split-open)；当前 counts 入口的复核状态以[测试基线](../../testing/README.md)为准。


依据实际读取的 DuckDB **v2.0.0** `modules/foundation/common/src/types/value.cpp::SerializeInternal/Deserialize`（INT128 原样编码）、`extension/parquet/column_writer.cpp`（HUGEINT/UHUGEINT 默认写 DOUBLE）、`modules/query/optimizer/src/grouping_sets_optimizer.cpp::TryRewriteGroupingSets` 与 `test/optimizer/grouping_sets_optimizer.test`（CTE 级联、分支、NULL 与重复集合）。另核对 Spark **v4.0.1** 的 `ShuffleExchangeExec.prepareShuffleDependency`、`UnsafeRowSerializer` 与 `UnsafeRowSerializerSuite`（行字节往返、空输入关闭、spill 与 SortShuffleManager 场景）：分区键决定 Shuffle 目标、计算值用引擎内部表示传输，消费端恢复行值。本项目保留 DuckDB 向量执行，Shuffle 按类型使用原生列载体，不支持的私有布局明确拒绝，不提供逐值 BLOB 回退，不移植 JVM UnsafeRow；这里只采用无损类型和值传输合同，不声称迁移 Spark 二进制布局或其整套 spill。保留项目原有任务失败和发布合同，未导入新的上游优化规则、JVM 执行链或恢复权威。不是采用有损 Parquet 默认映射；未执行上游测试套件。

状态导出与执行阶段必须分开：默认对已准入普通聚合构造 Partial/Final；未准入或关闭拆分时保持 Complete，带组时沿原键聚集，全局聚合遵循 AllTuples；只有显式阶段合同才允许局部分组状态。GroupingSets 级联可直接 finalize 已完成的最细层状态，因此不能按 STATE_EXPORT 标记推断 Partial。编码和 Worker 重建须复核同一完整分组证明。

当前构建标识为 `Lemo-native-13`，内部函数、原生片段与列存储合同须同步部署；旧构建在执行前拒绝，不静默回退。Shuffle 使用既有 native scalar/UUID/受限 STRUCT 存储适配，不向业务计划注入 pack/unpack 算子。

### 非等值与任意条件 Join、DISTINCT ON

普通确定性比较谓词、Any 与 Cross 可在保留侧逐分区执行，另一侧完整广播；Right 保留右侧域，Semi/Anti 只输出保留侧。无可用 Hash 键也不需要先把两侧原始数据 Gather 到一个执行 Task。全外连接不能逐分区重复输出广播侧未匹配行。

历史原生规划固定右侧为 build。对无可用 Hash 键且条件无副作用、非易变、一致且不会抛错的 FULL comparison/Any Join，其分解如下：先用原生全局 `row_number() OVER ()` 为已求值右输入的每个行实例编号，再执行保留左分区域的原生 LEFT JOIN。业务与标记分支各执行一次原生 LEFT JOIN；标记分支只投影编号，过滤 NULL 编号、全局 DISTINCT，右输入按编号对匹配集合执行原生等值 ANTI JOIN，补左侧 NULL 后 UNION ALL。编号不是业务键或行 Hash，相同值及重复文件中的行实例分别保留；空左输入时匹配集合为空，右行各输出一次。FULL 输出不继承分区/排序保证。可用 Hash 键的 FULL 仍沿原 Hash 路径；无法安全选择分布式路径的 FULL Join 在规划阶段报错。保留已准入的 Hash 路径和安全的 LEFT/ANTI 分解。

Spark BNLJ 路径复用上述全域匹配机制，保留 JoinSelection 实际选择的 BuildLeft/BuildRight，局部 Join 分别镜像为 RIGHT/LEFT。专用 NumberBuild 与 MatchedBuildIds 描述沿现有 Single Shuffle、Window/Distinct、Broadcast、ANTI 和 Union 交接；编号行只在一个完整 producer 中求值和物化，各分支引用同一次 Attempt 产物，身份不能在消费者内重新编号。匹配集合不受业务结果的上层过滤影响，空 stream 仍完整生成 build 尾部。全域编号/匹配集合增加必要物化和 Gather 成本，不新增执行阶段类型或 C++ 行/bitmap 计算；编号 producer 的实际多消费者沿现有失效后代退休合同处理重试。源码资格和运行证据分列于[基本 SQL 消费者 owner](../../reference/catalyst-rules.md#optimizer-basic-sql-closure)。

普通 Comparison、Any 和 Cross Join 优先使用已有 Hash 或分区嵌套循环。无合法 Hash 键、无需保留 Join 内部投影映射的安全组合谓词可转入原生 Any Join，复用现有分区域和完整构建侧合同。无法满足这些条件的普通 Join 在规划阶段拒绝。已准入计划最终可以因输入规模而只有一个执行 Task。固定 DuckDB 2.0.0 的 `PlanComparisonJoin` 在不能使用专用比较算子时将条件构造成 `PhysicalBlockwiseNLJoin` 谓词；Lemo 复用既有 Any Join 片段及 Worker 的原生谓词执行。

LP→Draft PP 的谓词证明决定非等值 FULL 能否进入分解，分解后的各阶段沿普通节点合同准备 Exchange、生成 RDD 和交接 EP。纯比较的 `l.k < r.k OR l.v = r.v` 可走此路径。含可能溢出的 BIGINT 加法的 OR 谓词在该证明处拒绝，因为业务分支和匹配标记分支各自求值，且空侧会影响原生谓词的求值范围。

FULL 改写重绑输入时，原计划与新代理属于两个列编号域，允许编号交叠或互换。连接条件中的每个原始列引用只查表替换一次，不沿目标编号继续追踪；只修改当前 Join 自有的表达式，已绑定子计划、列类型及输出槽不随之改写。固定 DuckDB 2.0.0 的 `ColumnBindingReplacer::VisitReplace` 及 `test/optimizer/column_binding_rewrite.cpp` 保留传递替换语义，不能直接充当两个编号域之间的同时重命名；桥接层复用其原生表达式 visitor，按一次映射保留输入来源。

当前 C++ Spark BNLJ 的编号和匹配集合使用[专用原生片段](../../reference/protocols/task.md#full-bnlj-完整输入阶段format9596--task106)。两个分支读取同一份已编号的 build 输入，谓词分别由 DuckDB 执行；不为复用谓词结果而保留整个业务连接 bag。编号生产者重新求值时，旧编号对应的匹配集合及传递下游结果必须一起失效，见 [DAG 恢复](../master.md#生命周期与不变量)。单输出跨 Stage 扇出的共享生产者与多输出生产者适用同一代际围栏；未丢失的生产任务仍复用其选中输出。

上游依据为 Spark **v4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** `BroadcastNestedLoopJoinExec.defaultJoin/getMatchedBroadcastRowsBitSetRDD`：固定广播行身份、分区匹配标记的全局并集及一次未匹配补行；实际读取 `OuterJoinSuite` 中重复/NULL 数据及左右 build 的 BNLJ 外连接检查。DuckDB **v2.0.0** 读取 `plan_any_join.cpp`、`physical_blockwise_nl_join.cpp` 的原生条件与局部 outer marker、`test/sql/join/full_outer/test_full_outer_join.test` 的匹配、混合比较和空 RHS 预期。未运行上游测试或审计完整内核 spill。项目采用原生关系编号集合而非 Spark 位图，固定右侧而非新增小侧选择器；需要保留空侧求值域的反例为 `l.k + 9223372036854775807 < r.k`：不能以子查询 `WHERE false` 代替真实空文件的 oracle 对照。全局去重后的编号集合最多为 build 行数；缺少局部去重时，中间编号传输仍可能随匹配对数增长。不承诺 Spark 的位图空间成本或总体性能改善。已编号输入共享、全局匹配汇总与恢复是项目既有机制的组合适配，不迁入 JVM、逐行 serde 或第二套 Join 内核。

对固定来源行数未知的单层普通 INNER 等值 Join，若仅原探测侧含可失败等值键，而 DuckDB 的优化将它移到构建侧，使用独立规划实例关闭 Join 顺序和构建/探测换边，保留原绑定的求值角色。空构建侧仍可跳过探测键转换。能通过类型或范围证明安全的键继续使用原生 Hash；没有该证明的混精度 DECIMAL 转换保留原生溢出行为。

右侧纯非等值存在连接沿既有交换输入、反转比较和 projection maps 的归一化，并重证原输出绑定与类型。键物化完成后，对仍没有合法直接列 Hash 键的 RIGHT_SEMI/RIGHT_ANTI comparison join 再做同一归一化，补齐不可 Hash 的等值、NULL-safe 等值及混合比较；具有合法 Hash 键的右侧存在连接保留原路径。副作用/易变、非普通 comparison 条件及 AnyJoin 不新增准入。新增的是既有规划归一化的第二次选择，不增加状态、协议或恢复权威；局部 Semi/Anti 仍由 DuckDB 执行，保留被保留侧重复行及 NULL 语义。

本次右侧存在连接补充另实际读取固定 DuckDB v2.0.0 `BuildProbeSideOptimizer::FlipChildren` 和 `test/sql/join/semianti/right_semi.test`、`right_anti.test`：上游对等值/元组等值允许换边，范围和 Any 条件保留局部实现限制。本项目采用输入/比较/projection maps 一致翻转和输出绑定不变校验，归一化触发点适配在既有键物化之后；不迁移上游基数选边策略。Worker 继续复核既有 LeftSemi/LeftAnti 保留侧及完整 build 角色，失败和重试仍归已有 Task/Attempt。按用户要求未构建、未运行项目或上游测试；后续需验证右侧 Semi/Anti 的不可 Hash 等值/NULL-safe/混合比较、空侧/NULL/重复行、输出投影映射，以及可 Hash 键和可物化表达式键保持原路径。当前没有这些新增分支的运行证据。

旧格式20只接纳原 Inner 非等值，扩展局部 Join 为格式34/Task44，带 codec 载荷为35/Task45。

扩展局部 Join 的完整 build/probe 域可以保留已绑定的等值条件及布尔残余。相关 `NOT IN` 沿 Spark 的 NULL-aware 谓词改写进入左 Anti，要求原等值键与完整右侧 build，残余继续由 DuckDB 原生 Join 在候选对内求值。若绑定后具备直接等值键的通用 Hash 分区证明，专用完整 build 降低在复核实际输入角色后仍声明 NestedLoop 分区域；Worker 按原域复验，拒绝同时声明 Hash 分区能力。依据为固定 Spark 4.0.1 `RewritePredicateSubquery` 与 `BroadcastNestedLoopJoinExec.leftExistenceJoin`，以及固定 DuckDB 2.0.0 `plan_comparison_join.cpp` 和 `physical_nested_loop_join.cpp` 的 Anti 匹配语义；没有新增 Task 格式。

`DISTINCT ON` 的优化后 LP 保留 `LogicalDistinct` 的目标键、组内 order_by 和载荷。Draft PP 用 `OrderedDistinctSpec` 冻结绑定键、选行顺序和路由域。Prepared PP 按完整组要求补齐 Hash Exchange。RDD 让每个选行分区窄读一个完整的 reducer 分区，EP 沿该读取映射生成 Task 并复核冻结的键与顺序。组内顺序由 DuckDB v2.0.0 的 ordered FIRST 使用。Hash 路径的输入无需预排序，输出也不声明排序保证。最终结果顺序由独立的排序规划负责。分区 DISTINCT ON 为格式36/Task46，复合路由的格式见下文。Worker 重建实际原生树后重新验证合同，旧 Worker 明确拒绝。[DuckDB plan_distinct.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/physical_plan/plan_distinct.cpp)

Spark v4.0.1 的批量 `Deduplicate` 在 LP 改写为目标键分组及非键字段的 FIRST。AggUtils 为最终聚合声明组分布要求。Spark 的全局 `SortExec` 独立声明有序分布。Lemo 沿用同样的职责分界，保留 DuckDB 对 SQL DISTINCT ON 的组内 ORDER BY 语义。核对了上游批量 Deduplicate 的改写测试，未运行上游测试。[Spark Optimizer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) · [AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) · [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala) · [ReplaceOperatorSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/ReplaceOperatorSuite.scala)

以上上游文件来自固定版本源码；未运行上游测试套件。本项目针对重复/NULL、左右/全外、空侧、选行及协议拒绝验证，结果按交付报告区分。

### 闭合子查询的外层分区域执行

`ClosedSubquerySpec.stream_port` 选择唯一外层物化输入。Draft PP 校验该端口为 `PerPartition`，其余端口逐一声明为 `ReplicatedBuild`。Prepared PP 据此满足完整复制要求。RDD 使用已校验的消费域标记复制读，并继承外层分区域。EP 沿 RDD 读取映射生成 Task，片段校验复核外层和 build 端口。输出不凭此获得 Hash 或排序保证。无输入的 `independent_evaluation` 仍只求值一次，不能与 stream_port 同时出现。

资格来自实际原生树：仅穿过 Project/Filter，在保留外层行域的 Comparison/Any/Cross 或 Delim Join 下选择外层输入；Delim 按 `delim_flipped` 与 Join 类型核对哪侧可以承接输出，不能复制产生未匹配 build 行。重建后的外层必须只有一个 row-local 来源，且该来源在整个闭合图恰好出现一次；其余全部来源必须恰好对应声明的完整 build 端口。原生 DelimGet 的作用域、列数和类型继续由现有原生校验重证。外层全局聚合、窗口、排序、Limit 或 CTE owner 不能被当成 row-local 壳放行。

MARK 保留完整 build 的 NULL/空集状态，SINGLE 和 Scalar 保留多行错误，Delim 在每个任务内缓存本分区外层行并建立去重相关域。相同相关键跨分区时可重复计算，因此原生区域要求确定性；普通易变函数及仅在单个 DuckDB query/transaction 内稳定的函数不取得跨任务资格，已在规划端折叠为常量的值不受影响。唯一异常是固定 DuckDB 的标量基数 error guard：必须同时匹配当前 DuckDB 上下文系统目录中的内置 `error(VARCHAR)` 重载定义身份与固定原生错误常量，且 guard 原样保留，不把它当作可提前执行的普通表达式。该判断识别固定内核 guard，不匹配业务 SQL、表名或列名。 DuckDB v2.0.0 的 `BindBuiltinScalarFunction` 从系统目录选取重载，`BoundScalarFunction::GetDefinition` 保留绑定定义。规划与片段恢复均按各自的 DuckDB 上下文核对。

闭合区域的标量输入校验可沿 MARK 的左侧证明至多一行。固定 DuckDB v2.0.0 的 `PhysicalJoin::ConstructMarkJoinResult` 保留左输入行数，仅追加三值标记。区域代理叶须按 proxy 身份和实际输入端口追踪已准备生产者，仅无分组 FinalAggregate／CompleteAggregate，以及其后的逐行 Project／Filter 和 Gather 取得这项界限。PartialAggregate、分组聚合、未知生产者及普通扫描不据此取得标量资格。这样聚合结果上的 ANY／ALL 可以在原生闭合区域组合；基表聚合仍沿既有分布式状态归并，原生 MARK 的重复、NULL 和空集语义保持。

非关联标量子查询可在 LP→PP 时缩小为原生基数检查域：仅识别固定 DuckDB 的 `CASE count_star()>1 THEN error ELSE first END` 完整结构（字段绑定、常量、原生 error 身份、FIRST/COUNT 签名均核对），检查体仍是既有 ClosedSubquery；它须处于原生 Join 的右侧 build 输入。普通祖先沿原有 Join/Aggregate/Window 路径降低，输出须具备合法物化类型。子查询输入可包含纯来源、Filter/Project 及可独立物化的普通分组聚合，基数检查仍完整消费该聚合输出。原生统计已证明的整数压缩 CAST 沿用既有安全证明。标量守卫的输入排除 Limit、Union、CTE owner 及关联/Delim/Mark/Single。用户 CASE、易变及只在 query/transaction 内稳定的函数也不获得该资格。`closed-input-pushdown` 已移除。当前 Spark 路径没有独立的输入前置决策，完整输入和标量子查询基数检查不可关闭。

可失败表达式由其原生 Project/Filter/Join 拥有，不能当作整棵查询必须完整执行的理由，也不移动成提前计算的输入。确定完整消费的输出保持原算子；消费未知或可能被跳过时，从该算子到其确定完整消费者之间记录 `NativeEvaluationDependency`。该约束属于 PP 编译证据，clone、策略替换和 Exchange 准备均保留。现有 region 编译器必须证明路径处于同一窄依赖内联原生树；在原子多输出合并前检查，不能以最终 Task 编号相同代替。不能满足时抛出专用规划拒绝，入口仅关闭这项可选标量边界候选后重新规划；其他规划、编码和运行错误不触发此回退。可失败连接键不取得提前 Shuffle 路由资格。约束不进入 Task 或线上协议，不新增执行阶段种类；多 Join 内联区域仍遵循现有 AQE 模板准入，不拆开内部求值路径。

在上述标量分离证明成立的普通 comparison Join 中，标量输入自行执行原生基数检查。无扫描来源的标量守卫保留原生 EmptyResult，使单任务检查能直接证明内部的分组聚合消费零行。非等值 Join 可使用既有的分区外侧和完整 build 输入。基数守卫的易变标签属于已分离的输入，Join 谓词自身仍通过无易变检查，编码与 Worker 以替换为物化输入后的树复核原有分区合同。

标量分离的无异常证明识别固定 DuckDB v2.0.0 内核的 DOUBLE 乘法。它核对系统内置重载身份和实际绑定函数，且仍逐个检查两个操作数。固定内核的 `OperatorMultiplyFun::GetFunctions` 为 DOUBLE 选择普通 `MultiplyOperator`，`multiply.cpp` 直接执行浮点乘法，没有整数或 DECIMAL 的溢出异常。此证明只用于确定是否需要原生内联依赖，表达式及其原生结果不变。

`VALUES` 的表达式列表可作为已证明标量域的普通消费者。固定 DuckDB 的 `Binder::Bind(ExpressionListRef)` 先为全部表达式规划子查询，再将表达式列表接到该种子上；Lemo 保留该依赖及每个原生基数守卫。仅经标量分离证明的 CROSS JOIN 可排除其已分离子守卫的易变标签；任意易变表达式、用户 CASE 及未取得证明的 JOIN 仍沿原检查。表达式列表继续通过既有 Values 物理节点执行。

DOUBLE 乘法回调身份检查沿用 COUNT finalizer 的隐藏 RTTI 兼容路径：核对同一系统重载、完整绑定函数、无 bind data 和相同回调类型；能提取执行指针时还须逐指针相等，Apple Silicon 上双方均不能提取时使用固定内核保留 catalog 回调的依据。单侧提取失败或类型不同仍拒绝。DuckDB 的绑定函数等值比较不包含执行回调，因此不能单独替代该检查。

普通 `DISTINCT` 也可作为被完整读取的标量 build 输入。固定 DuckDB v2.0.0 的 `CreatePlan(LogicalDistinct)` 用 HashAggregate 消费完整候选，`PlanUncorrelatedSubquery` 再用 FIRST/COUNT 消费去重结果。Lemo 在已证明的标量守卫内传递完整需求，通过已有分区 DISTINCT 物化全部不同值；去重前的可失败投影仍在原来的 Filter 之后执行。原生基数检查继续处理空集和多值。外层普通 DISTINCT 及 UNION ALL 可随现有物理节点独立规划。

固定 DuckDB v2.0.0 的 `PlanReturnsExactlyOneRow` 为可证明恰好一行的标量输入直接引用该行。Lemo 将该证明延伸到词法可见的非递归、非关联物化 CTE。生产者须满足无分组聚合的恰好一行证明，读取只经过保持字段绑定的单列投影。核对内置 FIRST/COUNT 重载及完整基数守卫后，直接引用同一个读取字段并保留原输出绑定和 NULL。过滤、排序或切片读者继续走原守卫路径。此选择受 `scalar-boundary-separation` 控制。

本项实际核对 Spark **v4.0.1** `execution/subquery.scala::PlanSubqueries/ScalarSubquery.updateResult`（独立子查询及 0/1/多行检查）、`SubquerySuite` 的基数和 NULL 场景，以及 `HashJoin::innerJoin` 的匹配后条件求值和 `JoinSuite` 的附加条件场景；DuckDB **v2.0.0** 固定归档的 `planner/binder/query_node/plan_subquery.cpp::PlanUncorrelatedSubquery`（FIRST/COUNT/CASE 和右侧标量输入）、`execution/operator/join/physical_join.cpp::BuildJoinPipelines`、`parallel/meta_pipeline.cpp::CreateChildMetaPipeline`（build 完成依赖）及 `test/sql/subquery/scalar/test_scalar_subquery.test`；另核对 `physical_hash_join.cpp::GetOperatorState` 的比较侧表达式求值和 `test_throwing_filter_pushdown.test` 的已过滤坏值/有限读取反例。采用局部语义边界及原生 build 依赖，适配既有 C++ PP/Exchange；不照搬 Spark Driver 收集、两行截断或字面量替换，未运行上游套件。本地验证入口为 `native_physical_boundaries/joins/errors` 的标量边界资格和双 Worker 对照；性能以单查询实测为准。

去相关后的 SUM 等可能只剩普通 Left Join、共享 CTE 和聚合的 sensitive finalize 区域，不再有 MARK/SINGLE 标记。完全消费的这类闭合区域可使用同一外层归属证明；原有 aggregate-demand 家族证明仍检查，敏感聚合和所有激活消费者继续留在同一个原生任务体中，不能把可失败 finalize 提前物化。有限消费中的 scalar/Delim guard 则连同原始 Limit/共享消费者留在一个 `ClosedEvaluation` 内：完整闭合与固定 guard 证明通过才接纳，不将这种区域强拆为分区计算，也不改变 guard 的原生求值位置。

独立片段格式37/Task47及带 codec 的38/Task48复用 MapPipeline 的一 probe、多完整 build 端口布局；不使用格式22的窄 Join 资格。Worker 对真实树重做闭合资格、可重复性、输入来源和角色证明，重新核对全部功能标志、精确字段与 codec 类型；旧格式15保留完整 Single，旧格式22保留普通窄 Join 门禁，旧 Worker 不接纳新格式。

实际阅读 Spark **v4.0.1** [DecorrelateInnerQuery](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala) 的 domain 与 NULL-safe 键、[RewriteCorrelatedScalarSubquery/RewritePredicateSubquery](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala) 的 LeftSingle、COUNT 空集及 null-aware NOT IN，以及 `BroadcastNestedLoopJoinExec::outerJoin/existenceJoin` 和 `SubquerySuite` 的多行错误、NULL/空子查询及 COUNT bug 场景。DuckDB **v2.0.0** 固定源码归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：实际阅读 `flatten_dependent_join.cpp`、`plan_delim_join.cpp`、左右 `physical_*_delim_join.cpp` 的缓存/去重/sink/finalize/reset、`join_hashtable.cpp::NextMarkJoin/NextSingleJoin`、`generic/error.cpp`，以及 `constant_mark_join.test`、`test_scalar_subquery.test`、`test_correlated_subquery.test`、`test_correlated_side_effects.test`、`joins_with_correlated_subqueries.test`。采用完整 build、外层输出归属和原生 NULL/COUNT/基数语义；保留 C++ master/Worker 与原有失败发布、取消和 Attempt 选择。与 Spark 全局 domain 去重不同，这里在任务内保留 DuckDB 相关域，相同键可能重复计算；未迁移全局去相关优化器、JVM、跨 Task Apply 或新的恢复状态，未运行上游套件。

验证入口 `pg_distributed_subqueries` 同时核对完整结果、三个结果任务及双 Worker 的实际发布记录；具体运行结果以交付报告为准，不构成性能或物理多机结论。

相关 SUM 去相关后，普通有序 LEFT JOIN 可以在分区键之外携带需要无损编码的结果列。格式 72 和有序 LEFT JOIN 路由证明格式 106 使用已有的 Task codec 标志，Worker 恢复后从实际逻辑树复核类型、连接键、排序及路由证明。旧 Worker 会拒绝带该标志的有序 LEFT JOIN 任务，Master 与 Worker 需配套升级。

### Join 计算等值键

Join 键物化允许已绑定的默认无损 DECIMAL 扩宽。绑定须证明源类型完整值域适配目标精度和比例，且操作数本身不能抛错。键仍通过实际的 Hash、比较和排序校验，普通 CAST 的可抛错属性保持原合同。

必需键物化也处理普通 comparison Join：从现有原生条件中选择一个普通等值或 `IS NOT DISTINCT FROM` 等值键，要求两侧类型（含 collation）相同、具有现有 Hash 合同，且各表达式只引用对应输入、非易变、不含子查询。通常仍要求固定内核证明 `CanThrow()==false`；普通 Inner comparison Join 的原右侧 build 键在额外通过 `IsConsistent()` 后例外：固定 DuckDB HashJoin 在 probe 前完整计算右侧键，故允许保留可抛错表达式在其原右侧输入域物化。左侧 probe 键仍必须不可抛错，避免空 build 原本跳过的键被提前计算；其他 Join 族暂不扩大这项资格。计算表达式进入对应子输入的投影，Join 与 Exchange 消费同一类型化中间列；原完整条件、残余比较和 Join 类型保留，输出投影隐藏内部键。此步骤独立于可选优化开关，不新增 Task 格式、不放宽片段字段或分区校验。

原 build 键的放行不是抹去异常：原表达式及其 `CanThrow` 属性保留，错误由 DuckDB 正常抛出；原输入子树的 Filter/Limit 位置不变，有限消费域仍经现有求值域闭合处理。probe 侧可抛错 CAST/算术、易变或跨作用域键，以及尚未证明的 Join 类型继续保留保守路径。没有可提取等值键的 OR 条件不由此获得 Hash 能力。自动策略仍可选择广播或复用已有 Exchange；测试应验证合法分布及结果，不能固定要求两个 Hash Exchange。

源码依据为固定 DuckDB v2.0.0 `plan_comparison_join.cpp`、`physical_hash_join.cpp` 的左右表达式执行器，以及 `Expression::CanThrow`、`BoundFunctionExpression::CanThrow`、`BoundCastExpression::CastCanThrow`；核对 `test_complex_join_expr.test` 和 `iejoin/predicate_expressions.test` 的计算条件、残余条件及 Outer Join。分布式部分对照固定 Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）[ExtractEquiJoinKeys](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/planning/patterns.scala)、[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) 和 [JoinSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala) 的计算键与残余条件。采用单侧等值键提取和按表达式值分区，保留 DuckDB 原生 NULL 安全比较，不迁入 Spark 的 NULL 键改写或 JVM 执行；采用固定 DuckDB v2.0.0（官方 tag 指向 `d54cbbe3df17e8e5ce68312f483b4155836112aa`）`PhysicalJoin::BuildJoinPipelines` 的 RHS build 依赖、`HashJoinLocalSinkState` 的 RHS 表达式执行器和 `PhysicalHashJoin::ExecuteInternal` 的空 build/probe 跳过边界；这项资格仅限普通 Inner 原 build 侧，不照搬 Spark 的双侧 Shuffle 提前求值。未运行上游测试。项目新增边界入口为 `native_expression_join_keys`；已有验证入口为 `pg_resident --case computed-join` 与 `native_physical_boundaries` 的键物化/编码合同。

<a id="mixed-decimal-join-range-proof"></a>

### 混精度 DECIMAL Join 的精确范围证明

固定来源的 DECIMAL 列经直接引用或不含可失败、易变和副作用表达式的透传投影及过滤进入普通 INNER 等值 Join 时，规划器可用覆盖输入全部文件、行组和非 NULL 值的精确范围证明 CAST 安全，包括降低 scale 时的舍入。Parquet footer 的范围保留完整 38 位逻辑类型和有符号端点，依旧要求两端精确并遵循现有采集预算。[统计契约](../../reference/optimizer-statistics.md)说明证据边界。

Master 用固定 DuckDB 的 CAST 检验两个端点，成功后在 Hash 分区前物化原 CAST。对 `DECIMAL(38,0) → DECIMAL(38,10)`，两个端点须严格落在 `(-10^28, 10^28)`。Worker 仍执行原有检查，范围缺失、不完整或超界时保持原求值路径，包括溢出报错和空构建侧跳过探测键转换。

固定来源 DATE 直接列和其普通分组的原生 `MIN/MAX(DATE)` 可把精确日期范围用于 `DATE → TIMESTAMP` Join 键证明。允许透传投影、安全过滤及 DuckDB 自己标记的统计感知整数压缩 CAST。聚合输入必须是直接 DATE 列，聚合层只含可验证的原生 DATE 极值。非 NULL 极值取自输入，有限 DATE 到午夜 TIMESTAMP 在可表示区间内单调。Master 用原生 CAST 验证两个端点，Worker 保留原 CAST。统计缺失、全 NULL 来源无可用端点或端点越界时，保留原来的 Join 求值路径。

上游核对固定 DuckDB 2.0.0 的 `minmax.cpp` 及 `minmax_export_state.test`、`TryCast::Operation(date_t, timestamp_t&)`、`Timestamp::TryFromDatetime` 和 `CMHelper::CreateDefaultStatsAwareCast`。沿用 NULL、溢出和整数压缩的内核语义，范围证明及 Hash 路由由 Lemo 在 Master 完成。

普通分组的单个原生 `SUM(DECIMAL)` 在精确范围与全文件行数均可用时，可证明 Join 键 CAST。伴随聚合限于直接 DECIMAL 列的原生 `MIN/MAX` 和保留单个直接列参数的原生 `COUNT`。被 DuckDB 改写成无参 `count_star` 的调用沿用原路径。有 COUNT 时还须证明整个来源行数不超过 BIGINT 容量。逐个固定文件计入全部出现次数并核对来源总数。用未缩放端点向零扩展后乘以总行数，为任意组和任意先后顺序的部分累加保留上下界。乘法前检查 `DECIMAL(38,s)` 容量，窄 Decimal 输入另采用更保守的 BIGINT 容量，再用 DuckDB 原生 CAST 验证结果端点。证据不足时保留原生聚合及 Join 求值域，区分 SUM 溢出和键 CAST 溢出。

上游核对固定 DuckDB 2.0.0 的 `extension/core_functions/aggregate/distributive/sum.cpp` 中 `BindDecimalSum`、`DecimalSumOperation::Finalize`、`SumPropagateStats` 及 `test_sum_decimal_overflow.test`。沿用上游用端点和最大行数限制 SUM 的思路，Lemo 只使用固定 Parquet 行数元信息与整袋精确范围来决定是否允许提前物化。局部累加、合并、错误和结果 CAST 仍用原生内核。

同一范围证明也可用于 `FULL JOIN` 的单个或多个普通等值条件。新增 Hash 路径前，所有可能抛错的比较操作数都须在各自输入上证明安全。等值键用于分区，非等值比较留在原生 Join 内求值。各 Task 的原生 FULL Join 保留重复、NULL 与未匹配行。缺乏证据时保留既有合法分区路径；若无法选出合法分布式计划，Master 报 `FULL JOIN has no safe distributed plan`。此规则针对物理计划能力，已准入的分布式计划可以只有一个实际 Task。显式请求右广播时沿用既有准入。

上游核对 DuckDB 2.0.0 的 `PhysicalHashJoin::ExecuteInternal`、`ConstructEmptyJoinResult`、`ScanFullOuter` 及 `test_full_outer_join.test`。空构建侧直接补 NULL，局部执行沿内核原语。Lemo 复用现有共分区 FULL Hash 路径，不增加执行阶段或协议。

降低 scale 时，沿用 DuckDB 2.0.0 `decimal_cast.cpp` 中 `DecimalScaleDownOperator` 和 `CanScaleDownDecimal` 的原生舍入及越界检查。可转换区间连续，Master 检验精确上下界，Worker 保留原 CAST。COUNT 的 BIGINT 累计边界对应 `count.cpp` 的 `BaseCountFunction` 和 `CountFunctionBase`。

[PG 混精度键回归](../../../scripts/pg_native_query_join_keys.py)核对派生 DECIMAL 键先舍入再比较的结果。另用同一探测侧窄化转换分别连接空表和非空表，检查空结果、溢出及报错后的后续查询。该用例不要求指定 Join 算法。

**剩余范围。** 其他派生值、未准入的伴随聚合和复杂 Join 的求值域仍需单独证明。缺乏证明时，探测侧的可失败转换留在 Join 内求值。

## 聚合、窗口与顺序

<a id="61-原生聚合状态优先"></a>
### 原生聚合状态优先

固定 2.0.0 的状态能力不止进程内 `combine`：存在 AggregateStateSerialization、
状态布局/导出回调以及 EXPORT_STATE、combine_aggr、finalize 的测试。
优先复用这些机制，而不是为每种 AVG/方差自写分解公式，也不通过发送原始内存块实现跨机合并。

计划 codec 中聚合函数的 Serialize/Deserialize 回调与**运行中聚合状态**序列化不同。
状态路由必须验证原生函数身份、参数类型、bind data、状态类型、DISTINCT/FILTER/排序要求、
可合并性与数据所有权。源码中的 BORROWED 状态必须在输入销毁前消费；跨异步生命周期
需要 OWNED 或已有安全拷贝合同。

现有公共类型/Parquet 链路没有因此自动支持 AGGREGATE_STATE、STRUCT/LIST 等布局。
先验证原生状态的无损传输和跨实例重建；不支持时先采用完整组原生聚合，
不要悄悄转成最终标量。浮点合并次序和现有错误合同单独验收，不能放宽结果比较掩盖差异。

固定 DuckDB v2.0.0 的 `FlattenDependentJoins::PushDownAggregate` 用无谓词的 LEFT JOIN 附加空输入上的聚合结果，例如相关 `COUNT(*)` 无匹配时的 0。其右侧为以 `EmptyResult` 为输入的无分组聚合，必须产生一行。满足该行数证明、无裁剪映射或运行时过滤、无易变或副作用时，Lemo 在 LP→PP 归一化中复核输出绑定及类型，再由已有分区 CROSS JOIN 路径处理。左侧继续按分区消费，右侧单行完整复用。DuckDB 的 `PlanComparisonJoin` 同样将无条件的原生形状执行为 CrossProduct，`test_count_star_subquery.test` 覆盖零匹配及 NULL 的计数。普通外连接的空侧补 NULL 合同继续适用。

### 全局窗口的可合并聚合与排名

全局窗口按函数、帧与求值证明选择原生状态汇总、Range 排名、同源位置查找或边界重叠。所有分解保留同一物化来源、完整 peer、原生 NULL/错误与输出列序；资格不足仍保留原路径，不把普通 Window 的完整域要求改为 RowLocal。

详细资格、GlobalRank 阶段、状态扫描、动态边界及有限消费校验统一见[全局窗口合同](windows.md)；协议门禁见[Task 参考](../../reference/protocols/task.md)，实现与验证范围见[能力矩阵](../../development/capabilities.md#验证边界)。会话代理身份不占用单片段 wire 输入预算，编码后的每片段最多128输入限制保持不变。动态 seed 切片的参数与编号边界仍归生成器合同。

子查询的闭合边界只拥有其 MARK/SINGLE/Delim、NULL 与多行错误语义。普通下游聚合、窗口、DISTINCT 和集合操作若自身不含 scalar FIRST/基数错误守卫，沿完整已物化子查询输出继续分布式规划，不因后代存在子查询而收进同一闭合区域。原有有限需求、私有聚合状态、收尾和 CTE 所有权门禁仍先行生效。固定 Spark v4.0.1 `subquery.scala::RewriteCorrelatedScalarSubquery` 对 Aggregate 保留外层聚合并在 child 构造 Left Join；本项目继续使用 DuckDB 去关联和既有原生闭合子树，只缩小不必要的闭合包围范围，不实现通用跨 Task Apply。实际对照 `SubquerySuite.scala` 的非聚合相关 scalar、空/单行和聚合 IN 操作数用例；未运行上游套件。

### 有限 Limit、Offset 与中间排序

常量有限 Limit 在求值域校验之后选择 `Limit(LocalCandidate, N+offset, offset=0)`，随后由原 `Limit(GlobalFinal, N, offset)` 完整消费候选。N 必须大于零，N+offset 必须在有符号 64 位范围内；零上限、动态/百分比、已裁剪扫描 offset、未证明求值域不套用此分解。局部候选不保证全局行数；PhysicalPlan 校验其唯一消费路径只允许 Gather/其后必要 Sort，并要求最终 Limit 的 N+offset、全部键身份、方向、NULL 与比较域完全相同。OFFSET 只在最终截断执行一次。无 ORDER BY 时保留 SQL 未指定选行顺序的 bag 语义，不要求与单机任意选行结果逐行相同。

Range Sort 保留桶编号与 Task ID 一致的完整域校验。UNION ALL 窄依赖融合可重编号外层任务；若融合映射会改变某个 Range Sort 桶的任务身份，保留该 Sort 的物化边界，不把不同分支的桶号吞入一个外层身份。缺失/重复/错桶读取仍由原校验拒绝。实际读取固定 Spark v4.0.1 [UnionRDD::getPartitions/getDependencies/compute](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 及 `RDDSuite` 的普通/partitioner-aware union、分区序列化测试：保留父分区与外层索引的区别，适配项目现有区域封套的单任务身份限制，不迁入 JVM 或修改传输协议，未运行上游测试。

中间 Sort 复用既有分区 Bounds/全局 Bounds/Route 和桶内完整排序，采用相同类型、来源、Bounds 身份与桶覆盖证明。排序后的 Project/Filter 逐分区重建其全部所需键，并按真实 ValueId 保留布局；不会因为有 input_order 就自动把原始数据集中。有限的排序消费先在每桶保留 N+offset 行，再集中候选、按原完整排序截断。可能失败或易变的有限求值区域仍先走 ClosedEvaluation；本机制不把这些表达式提前到原始输入的所有分区。

新增格式39/Task49 与带无损 codec 的格式40/Task50，只承接明确选择的局部有序程序或局部 Limit。Worker 从实际树复核唯一固定来源、单子链、Project/Filter/Sort 与最多一次常量局部 Limit（offset=0），拒绝聚合、Join、Window、子查询及其他全局算子；旧格式的 Single 域校验保持。源、输出、计算类型与 codec 身份仍独立核对，编译器冻结 Spec 保护界限与字段。没有新增 DuckDB 内核算子、调度权威或恢复状态；失败仍沿已有 Task Attempt 重试及选中输出路径处理。

实际阅读 Spark **v4.0.1** `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala` 的 CollectLimitExec、LocalLimitExec、GlobalLimitExec，`SortExec.scala` 的 OrderedDistribution 和 outputPartitioning，及 `SortSuite.scala` 的排序后 Limit、全 NULL、多键与十进制用例。DuckDB **v2.0.0**（固定包 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）实际阅读 `modules/query/optimizer/src/limit_pushdown.cpp`、`modules/query/execution/src/operator/helper/physical_limit.cpp`、`test/optimizer/limit_pushdown.test`：采用局部候选/最终 offset 分工、原生局部截断、offset 前 volatile 的保守位置及现有分布准备。Lemo 的现行采样边界见[顺序与范围合同](#364-顺序窗口与范围辅助)，不迁入 Spark 的 RDD/JVM；Spark SQL 的 OFFSET-only 仍采用 AllTuples；Lemo 的计数前缀适配见[OFFSET-only 合同](#offset-only-的分区计数前缀)。未运行上游套件，未审计其完整 spill/恢复；本项目验证以交付的具名场景为准。

### OFFSET-only 的分区计数前缀

常量无界 Offset 在既有求值域证明之后建立 Count、Prefix、Apply 节点。Draft 校验阶段和共享来源，公共物理准备为 Prefix 插入计数 Gather、为 Apply 插入跳过量 Broadcast，再严格校验两条 Exchange 边。Count 和 Apply 引用完全相同的物化生产输出，不重新执行上游表达式，也不重新解析来源。每个分区输出一行 `(partition_id, count)`，空分区输出 count=0。前缀按原分区编号计算，局部跳过量为 `max(global_offset - sum(previous_counts), 0)`；SUM 使用 DuckDB HUGEINT，截断到非负且不超过原 offset 后才转 BIGINT。集中处理的只有每分区两列计数元数据。

物理计划、RDD 和执行计划独立校验 Count/Prefix/Apply 的角色、常量、来源 Schema、完整分区域和逐分区同一生产坐标。重复或缺失计数、替换生产者、部分文件范围读取及分区身份重映射均拒绝。三个阶段保留物化边界，不嵌入原生执行 region，也不新增输出选择或恢复权威；选中输出失效仍沿已有 DAG 依赖使计数和消费失效。

无 ORDER BY 时以分区编号定义一种合法选行顺序，保留重复行的袋语义。有 ORDER BY 时，Apply 自己按全部解码后的计算键排序，并要求其输入来自具有相同完整键、方向、NULL 顺序和比较类型的 RangeSort；排序键的输入下标与裁列后输出下标由独立字段来源证明关联，按桶编号计算前缀。未证明该顺序或尚未消除的求值闭合区域保持原完整域。该边界不把文件读取顺序当作排序证明。

Task 53/54 的协议及原生树证明见[Task 协议](../../reference/protocols/task.md#分布式-offset-only)。固定 Spark v4.0.1 的 ZippedWithIndexRDD 计数前缀、SQL GlobalLimitExec 的差异与 DuckDB v2.0.0 原生 Limit 源码对照见[源码适配说明](../../work-items/native-offset-prefix.md)。未迁入 Spark JVM/RDD 依赖，也未新增 DuckDB 内核算子。

普通 `Limit` 与 `TopN` 的常量 `LIMIT + OFFSET` 上限为 `INT64_MAX`。组合超出上限时物理规划返回能力错误，Stage 不会生成。

### TopN 的局部候选与最终选择

`distributed-topn` 默认开启：对 Spark Planner 选中的 TakeOrderedAndProjectExec，在原输入分区先取 `N + offset` 个候选，再经显式 Gather 交给原 TopN，最终取 N 并应用 offset。LocalCandidate 的 offset 严格为零，排序为分区内；GlobalFinal 保留原完整排序键、方向、NULL 顺序和最终输入域。候选和原输入相同列布局，隐藏排序键在最终裁列前保留。局部候选与唯一 Gather/Global 的配对属于 Planner 选定的 TopN 拓扑。即使候选输出已证明是 Single，EP 仍要求这条 Gather 边和唯一完整的 Global 消费者。普通有限 Limit 的 GlobalFinal 则声明 Single 和所需排序，由公共物理准备按实际属性补齐。

计算规格冻结后，编码同时核对请求的角色、limit/offset、排序位置和方向；Worker 从真实树再次推导合同。全图继续要求唯一 Gather、唯一 Global 消费者、相同 Schema/keys、`local.limit = global.limit + global.offset` 及全部生产者块覆盖。所有数量均先核对 INT64 界限与加法；空/零 limit、没有 LIMIT 的排序、动态或尚未消费的扫描剪枝 offset 不借此取得候选资格。关闭 `distributed-topn` 时跳过该候选，按 Sort 与 Limit 的分布及求值要求准备后备计划。内核 `top-n` 开关已退役。输出顺序只由所选排序键定义，不额外承诺相同键行的稳定顺序。

内部宽值或聚合状态载荷继续使用现有 codec，不按信封字节排序；排序键须携带完整的 decoded_type 证明；仅 HUGEINT/UHUGEINT 私有键可在还原整数后排序，AggregateState 和其他私有类型仍拒绝。字段映射、复用、冻结计算和片段输入同时核对该证明，编码端再与冻结计算类型核对，不按自由文本类型名授权。局部 codec TopN 使用独立格式32/Task42：只允许单来源 RowLocal 输入、固定身份的等宽直接列/pack 输出投影、零 offset 和真实有限 TopN，拒绝重排/丢列/任意输出计算；普通局部及全局 TopN 保持格式5原有边界。WITH TIES 保留现有排名和 peers 路径，不能用固定 N 个候选截断并列；有限消费与可失败投影仍沿既有需求闭合证明，不将未证明的闭合域强拆成局部任务。

TopK Final 后的有序 Filter 从实际谓词和父列验证可空性收紧，并保留每个排序键的原输入位置、比较类型、方向和 NULL 顺序。输出收紧的列使用新 ValueId，物理计划显式记录其排序槽。排序证明仍来自 TopK Final，Filter 在最终分页选行后执行。Spark 4.0.1 的 [FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala#L203) 同时保留子节点排序并推导非空属性。

有限消费的载荷后置在原生绑定完成后、DuckDB优化前先执行，并在优化后保留既有准备检查。原先只在优化后处理相邻投影：未选择内核 TopN 时，排序键压缩在 `Order` 两侧插入窄整数压缩/还原投影，下层CASE载荷被中间投影遮住，导致未被最终LIMIT选中的行也执行字符串转整数并报错。现在复用同一键依赖/载荷拆分，将非键载荷留在完整排序和最终LIMIT/OFFSET之后；仍在同一Binder身份分配域内核验计划，不新增Stage种类、协议或本地计算内核。可失败排序键及选中行的载荷错误继续传播，易变表达式、相关引用和子查询保留既有保守条件。

PG/Spark 入口对根查询的常量有序 LIMIT 也按实际排序表达式的列身份拆分投影。独立、确定且无子查询的文本转换随最终投影求值，直接参与排序的表达式及其依赖仍在下层。派生表的相邻投影只有在外层逐列覆盖内层、两层之间没有行选择且内层表达式确定且无子查询时才能替换别名。LocalLimit 标记该求值边界，Spark 的 `PushProjectionThroughLimit` 在此保留上层投影。参考 PostgreSQL 17.4 的 [`make_sort_input_target`](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/optimizer/plan/planner.c#L5830) 和 Spark 4.0.1 的 [`PushProjectionThroughLimit`](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/PushProjectionThroughLimit.scala)。

本次实际核对固定 DuckDB **v2.0.0** `CompressedMaterialization::CompressOrder/CreateProjections` 的键压缩投影、`LimitPushdown::CanOptimize/Optimize` 及 `test/optimizer/limit_pushdown.test` 的投影转置、递归LIMIT/OFFSET与易变序列边界，另核对 Spark **v4.0.1** `TakeOrderedAndProjectExec` 在最终选择/offset后执行载荷投影的顺序。采用同一行域内后置投影和键先求值约束；项目把PG有限消费语义的必要准备放在可选优化之前，不依赖上游小LIMIT优化阈值或关闭键压缩。未运行上游测试。`pg_distributed_topn` 在分布TopN开/关及内核TopN关闭的两路组合上覆盖直接/嵌套/计算隐藏键、多载荷、倒序、空输入、零LIMIT、OFFSET与应报错行；不把本修复等同于深OFFSET候选规模优化。

<a id="with-ties-range-field-identity"></a>
Range排序的保留键以首个输出ValueId出现位置建立证明；同值的业务列和隐藏键可能有不同的原生ColumnBinding。构建时先沿该输出位置的原始绑定选取输入列，再让采样/路由、分桶内排序及保留输出证明使用同一列。GlobalRank固定阶段也从已映射的选中排序规格生成原生键合同，不能把映射前的列位置带入模板。只归一化已有ValueId证明相同的别名，不按字段名、类型或运行值相等合并列；方向、NULL顺序、完整行袋及WITH TIES peers不变。接收端继续逐一核对真实输入字段，不能以“相同类型/相同值”放宽伪造输出键的拒绝。`pg_distributed_topn` 覆盖重复别名、多键、NULL/倒序、OFFSET与空域的WITH TIES，参考查询独立使用row_number/rank；`native_physical_ordering` 对重复别名OFFSET执行真实交接，并保留将输出键改指另一列的拒绝断言。

实际核对固定DuckDB **v2.0.0** `LogicalOrder::GetColumnBindings/ResolveTypes`、`LogicalOperatorDeepCopy::DeepCopy` 和 `ColumnBindingReplacer` 的绑定与投影映射，以及 `test/sql/order/test_order_by.test` 的隐藏键、多键、输出序号与OFFSET。采用原生绑定作为字段来源依据，项目只在自己的ValueId/列槽到原生片段交接处统一同值别名位置，不改内核排序、排名或Range算法。未运行上游测试。

Spark普通聚合窗口沿完整分区域执行：无partition键要求AllTuples，有partition键要求完整ClusteredDistribution；局部frame、聚合函数和NULL政策由DuckDB原生Window负责。无ORDER的完整分区不要求虚构排序键，有ORDER的默认RANGE必须保留peers，不能使用ranking的ROWS等价改写。正式WindowSpec必须对应实际函数的共同frame，不能以首函数描述替代不同frame。该路径复用现有Shuffle/Window RDD，不调用旧全局窗口优化器，不新增跨Task窗口状态合并；当前六函数及三个基础frame的源码资格和未运行边界见[消费者owner](../../reference/catalyst-rules.md#optimizer-basic-sql-closure)。

### 分区窗口的完整组分布

普通窗口在固定内核分布分析可证明任一物化 PARTITION BY 键具有现有标量 Hash 合同时，选择 `WindowSpec.hash/buckets`。输入域为 CoPartitioned，必要准备建立选定键的 Hash Exchange；按完整复合键相等的行一定同桶，桶内仍比较全部分区表达式，不能把选定路由键冒充完整窗口分组。无分区键或无可证明 Hash 键的窗口保留已有 Single 合同，不以 Single 假称已分布式执行。

有分区键时，任务内排序属于固定 DuckDB `PhysicalWindow`：其 `WindowGlobalSinkState` 以完整 partition/order 调用 `SortStrategy::Factory`，帧、peers、NULL 顺序和 exclusion 保持冻结 LP。master 不再为这一路径额外物化全局/独立排序阶段，也不宣称窗口输出有顺序或可复用的 Hash lineage。无分区窗口保留现有完整输入与排序准备。不同窗口规格继续沿既有拆链和输出槽恢复逐个执行；不同分组需要新的分布证明，不能按前一窗口的任意输出布局省略交换。

Stage 请求明确携带选定路由键，编码同时核验不可变 Window 规格及请求键，重新从实际原生树得到既有 `HashWindow` scope 和来源槽；字段/类型/帧/桶数修改不能通过只改元数据放行。普通边界沿用既有 HashWindow 能力；含内部值 codec 的窗口使用[格式29/Task39](../../reference/protocols/task.md#格式29分区窗口与内部值-codectask39)和独立兼容门禁，Worker 恢复流程不变。全图继续验证每个 Shuffle 桶唯一消费、该桶全部生产者块覆盖及 Hash 字段一致；错误、取消和 Attempt 发布仍沿现有 Task 生命周期。本次未迁移新的调度/恢复算法。

源码对照：Spark **v4.0.1** `WindowExecBase.requiredChildDistribution/requiredChildOrdering` 区分无分区 AllTuples 和有分区 ClusteredDistribution，`DataFrameWindowFunctionsSuite` 覆盖排名与窗口聚合；Doris **branch-3.0 commit 4090f6c40d2238b7aff73185bcada48f96fbd6be** 的 `LogicalWindowToPhysicalWindow.createPhysicalWindow`、`PhysicalWindow` 和 `LogicalWindowToPhysicalWindowTest.testPartitionKeyCompatible` 同样区分 Gather/Hash，保留复合/重复分区表达式及 frame。固定 DuckDB **v2.0.0**（归档摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)）的 `plan_window.cpp::CreatePlan`、`physical_window.cpp::WindowGlobalSinkState`、`test_duplicate_partition.test`、`test_window_rows.test` 负责本地分组、排序、拆链与帧语义。采用 Spark/Doris 的完整组分布要求，适配为项目已证明的完整有序键元组路由，资格不足时保留合法单键/完整域路径；与其外部 Sort 不同，桶内排序直接由 DuckDB 原生窗口拥有。未执行这些上游套件，未审计 Doris BE 或上游故障恢复实现。

项目验证入口：`pg_partitioned_window` 使用正式 PG、双注册 Worker、三分区，比较完整结果及无 Gather 的分区窗口路径；`native_physical_boundaries` 覆盖冻结合同和缺失桶/键的拒绝。无性能/物理多机结论。

### RANGE 键物化的类型提升

窗口 ORDER 键被物化为列时，RANGE endpoint 也必须消费同一个值。Binder 可把 ORDER 提升为更宽类型，但 endpoint 的原生算术仍保留提升前的操作数签名；仅替换整棵 ORDER cast 会漏掉该原始操作数。键物化沿普通 cast 链逐层调用固定 DuckDB `BoundCastExpression::CastIsInvertible`，只有每层都可逆且不是 try-cast 才从物化键恢复原操作数类型，再替换 endpoint 引用。原算术函数签名、结果类型和 NULL 行为保持，未知/不可逆链不借此放行；原身份、边界方向和 offset 检查继续执行。此规则同样覆盖合法 DECIMAL 宽化与 DATE→TIMESTAMP 提升，不按 SQL 或 offset 字面量特判。

冻结的带类型 NULL RANGE 边界先由 DuckDB 绑定端点算术和共同排序类型，再以该结果类型的 NULL 交给原生 Window。DuckDB 用提升后排序域的同值行边界处理 NULL，起点取同值组开头，终点取同值组末尾。所有有值边界都为 NULL 时，端点无需恢复提升前的 ORDER 操作数，允许原生类型提升改变同值组；仍有非空端点时继续验证原操作数的提升资格。FLOAT 到 DOUBLE 的内建精确宽化保留原同值组。沿用现有 Window 片段和 Task 格式。源码依据为固定 DuckDB v2.0.0 的 `bind_window_expression.cpp` 与 `window_boundaries_state.cpp`，包括有类型端点的共同类型绑定，以及 PRECEDING/FOLLOWING 遇到 NULL 时的同值组分支。

带 INTERVAL 偏移的 TIME RANGE 依 DuckDB v2.0.0 的窗口绑定方式，先以原生 TIME + 纪元 DATE 生成 TIMESTAMP 排序键，再在该键上计算区间端点。排序和端点共用同一个锚定表达式，跨午夜仍按完整区间比较，保留 SQL 的 NULL 排序、同值行规则和排除语义。

实际读取固定 DuckDB v2.0.0 `src/planner/binder/expression/bind_window_expression.cpp::BindRangeExpression/BindWindowExpression` 的边界绑定与共同类型提升、`src/planner/expression/bound_cast_expression.cpp::CastIsInvertible` 的可逆证明（BOOL、FLOAT/DOUBLE、有损数值转换等拒绝），及 `test/sql/window/test_window_range.test_slow` 的 numeric 类型与 RANGE 场景。采用其原生操作数类型和可逆判定，不放松片段身份校验、不新增窗口执行算法。归档摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)，未执行上游套件；已有 PG RANGE 场景和最终交互验证见[当前工作项](../../work-items/native-planning-completion.md#pg-native-query-split-open)。

### 排名上界的 WindowGroupLimit

LP→PP 的可选候选证明为安全排名上界选择显式 O30 Partial，分组、排序和界值由 typed Spec 及冻结区域
共同核验。Partial 只保留每个输入分区内的候选，最终由现有完整域 Window 和原过滤重新计算；
不宣称局部排名是最终排名，不把普通 LIMIT 当作并列排名裁剪。
准入、开关、固定 Spark/DuckDB 源码依据及保留差异统一见[窗口合同](../../reference/optimizer-framework.md#windowgrouplimit-的候选裁剪合同)。

### 普通复合组键的 Hash 沿用

普通分组Complete/Partial/Merge/Final保留已满足完整有序组键、全部键可见的输入普通Hash；Partial在未知输入或键序/类型/比较域不匹配时保持Unknown。全局无组聚合仍Single，GroupingSets不借用普通组证明。完整分布事实与可选省Exchange选择分开，普通分组聚合可作为同元组消费者。旧单键54/56证明保持原合同，复合元组使用[格式62/Task73](../../reference/protocols/task.md#task73复合聚合分布证明)。状态计算、内存和spill继续归DuckDB，未新增阶段或计算中间编码。

## 集合、生成器与共享

### 逐种子 Generator 与常量范围分片

`GeneratorSpec.partitioned_seed` 只选择已经物化的单种子输入端口，每个种子行由且仅由其所属分区消费。输入为 PerPartition，RDD 沿该父分区域展开；输出不自动宣称 Hash 或顺序。Worker 格式41/Task51（带无损 codec 为42/Task52）从实际树重证唯一固定来源、固定三 BIGINT 内置 generate_series、参数/列/类型、投影映射及原生序号语义，不接纳任意 table function、Join、Window、子查询或混合能力。冻结 Spec 同时保护 seed 模式、分区域、函数身份、inclusive_end、结果类型与 ordinality 字段。

DuckDB table-in-out 有两种序号域：携带 projected_input 时每个种子从1开始；不带载荷时在整个输入持续累加。前者可以逐种子分区；后者不能按文件/Task 随意重置，规范输入通过唯一 seed/元素位置恢复全局编号，未证明布局保留完整域。没有 ordinality 的内置整数序列可按种子独立展开。NULL、零步长、方向不匹配和有限求值的原生错误/空行规则不改变。

对精确证明为单个 DummyScan 加纯常量投影链的常量序列，编译器按元素序号切分 `[0,count)`。使用 DuckDB HUGEINT 中间算术计算闭区间端点及正/负步长，保持末端不可整除、INT64_MIN/MAX 和空范围语义；总行数须符合既有有符号行数准入。每个分片仍由原生 range 执行，UnionAll 拼接袋；带序号时在局部1起始值上加精确的已消费元素数，恢复原单种子连续序号。保留原公开绑定/类型，为分片生成不同内部绑定。静态展开最多16片，且不超过请求分区数与实际行数；仅在全查询32个逻辑节点的静态展开预算内分配新分支，复杂查询保留原树，以保留既有128代理端口预算；没有新运行时状态、数据源协议或恢复权威。无法证明为单种子常量时不套用切片。

序号偏移沿用[整数序列的非空证明](#整数序列的非空证明)中的 BIGINT 加法规则。

从已优化 LP 构造 Draft PP 时，`select_seeded_generator_slices` 先判断逐种子切片资格，并确定分片数及是否需要全局序号。选中后，构造器按此结果建立 seed、Generator、Union 和所需的编号阶段，冻结各节点的输入输出合同。未选中时，普通 Generator 构造入口按已有种子域生成节点。准备层满足各阶段的分布要求，RDD 将逐种子计算映射到父分区，EP 按该映射绑定原生片段。

实际阅读 Spark **v4.0.1** `GenerateExec.scala` 的 mapPartitionsWithIndexInternal、载荷投影及 terminate，`basicPhysicalOperators.scala::RangeExec` 的按元素序号宽整数端点计算，以及 `DataFrameTableValuedFunctionsSuite.scala` 的 explode/posexplode、空/NULL 用例与 `DataFrameSuite.scala` 的 range 查询用例。DuckDB **v2.0.0**（源码包摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)）实际阅读 `src/function/table/range.cpp` 的 GenerateRangeParameters/RangeFunction、`modules/query/execution/src/operator/projection/physical_tableinout_function.cpp::Execute/SetOrdinality`、`src/function/scalar/operator/arithmetic.cpp::AddFunction::GetFunction`，及 `generate_series_null.test`、`generate_series_overflow.test`、`test/sql/function/list/generate_series.test`。采用逐种子独立计算、精确元素位置切片和原生局部状态；差异是 DuckDB 使用含末端的区间、既有协议和有限静态分支，不迁入 Spark JVM/RangeRDD，不承诺动态种子内部再分片、任意 SRF 或完全相同的 Task 数。未运行上游套件，未迁移上游 spill/调度恢复。

其余现有算子逐 owning constructor 核对：普通 Project/Filter/SharedRead 沿分区域，Join 使用既有 Hash/完整 build/保留侧分区路径，DISTINCT/集合使用完整元组组分布，聚合使用显式 Partial/Merge/Final 或完整键组，GroupingSets 默认共享输入后独立分支。剩余 Single 分别是最终完整消费、独立一次种子、显式保守选项/编译预算，或尚未证明的求值/类型域；不由此宣称任意无分区 Window、通用相关 Apply 或任意生成器已具备新算法。

### DISTINCT 与集合运算的完整元组组分布

普通完整元组 DISTINCT，以及 INTERSECT/EXCEPT DISTINCT 的两侧输入，在 `state_aggregates` 开启、请求多分区且所有列满足既有分组类型合同后，复用无状态 PartialAggregate 做分区内完整元组去重。候选只消费已经构建的同一生产输入；最终 DistinctNode/SetOperationNode 保留，仍按原完整组要求准备 Exchange，并由 DuckDB 比较完整元组及 NULL。局部候选不声明全局唯一性。DISTINCT ON 的选行顺序及 ALL 集合的重复次数不允许套用此去重；类型或完整元组证明不足、关闭开关时保留原计划。

此为既有 map 分组的复用，不增加物理节点、Task 格式、恢复或传输机制。Spark v4.0.1 在 [Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L2158-L2328) 将 DISTINCT 集合运算改写为 NULL 安全的半连接或反连接再去重，ALL 变体则按完整元组聚合计数后复制结果。`ReplaceOperatorSuite` 核对前者的改写形态。Lemo 的 `SetSpec` 显式携带运算种类、ALL 语义及已选路由，有界的局部去重沿用公共聚合构造。固定 DuckDB v2.0.0 `modules/query/execution/src/physical_plan/plan_distinct.cpp::CreatePlan(LogicalDistinct &)` 用原生 HashAggregate 比较完整目标并恢复原列序。本项目保留显式最终 DISTINCT/集合节点，不迁入 Spark 的 Join 改写，ALL 的计数继续由原生集合执行拥有。新增结构及双 Worker 结果场景归 `native_physical_pipeline`，运行证据见[能力矩阵](../../development/capabilities.md#验证边界)，性能收益未测量。

普通 DISTINCT 与 EXCEPT/INTERSECT ALL/DISTINCT 在原生分析证明某个元组标量字段可 Hash、双侧类型与字段位置一致时选择 CoPartitioned。准备阶段为各输入满足同一 Hash/桶域，RDD 逐桶执行；完整元组相等必然选定键同桶，路由键碰撞不会合并不同元组。DuckDB 仍比较全部元组并决定 NULL 等价、去重及 ALL 次数。非 ALL 集合外层的原生 DISTINCT 保持独立节点和证明；DISTINCT ON 使用目标键完整组与原生 ordered FIRST 的独立证明，详见[选行合同](#非等值与任意条件-joindistinct-on)；无法证明的形态保留已有完整域。

Window、普通 DISTINCT 和 DISTINCT ON 在完整元组不受支持时，按原生键列表顺序选择首个同时满足直接子输入列、现有标量 Hash 类型与非聚合状态要求的键；此前只检查首键的限制已移除。物理完整键列表将选定键稳定移到首位，供已有准备、属性、冻结请求和片段编码合同使用；原生 PARTITION BY/目标列表、所有输出列序及 DISTINCT ON 的 order_by 均不修改。EXCEPT/INTERSECT 的两侧列类型相同且完整元组受支持、宽度不超过5000时，选择对应完整元组；否则选择同一合法列位置或保留完整域。SetSpec 的keys按左元组、右元组排列，各位置必须对应且分别通过范围、ValueId、Hash类型/比较域校验。Worker 沿共享 `native_distribution_requirements` 从实际树重新推导选定键，不能凭请求改成其他字段。无合法键时仍走原 Single 完整域，不把内部宽值或聚合状态当成新的 Hash 键。不新增协议字段、节点或恢复机制；旧实现不能据此宣称接纳非首键合同。

普通 DISTINCT 的全部键均为受支持的直接输入列时，按完整有序键元组路由；类型不支持则保持上述单键/完整域回退。PP要求、冻结请求、Shuffle字段序列与原生树证明一致，局部完整元组比较和NULL去重仍归DuckDB。Hash Exchange 输出有同值重复列时优先保留已验证的选定槽位，不按ValueId折叠为第一列。格式57/Task68显式接纳单来源普通HashDistinct多键，旧格式仍单键；普通DISTINCT的协议不授予DISTINCT ON或集合能力，见[Task68协议](../../reference/protocols/task.md#task68普通-distinct-复合路由)。

DISTINCT ON 的全部目标键受支持时同样按完整有序目标元组路由，保留原生 ordered FIRST 的选择顺序；隐藏排序列、非目标载荷及公开结果顺序不参与分桶。任一目标键不受支持时保留原有单键/完整域回退，不因载荷需要既有宽值codec而改变组键证明。格式58/Task69与普通DISTINCT格式分开，Worker重证实际DISTINCT ON形态；输入/输出均不借此声明物化排序或输出Hash沿用，见[Task69协议](../../reference/protocols/task.md#task69distinct-on-复合路由)。

INTERSECT/EXCEPT的ALL和DISTINCT使用同一完整对应元组路由合同：每侧2–5000个键，扁平keys的左半对应右半，复用已有Hash/CombineHash批次写出。双侧总键数保持10000上限，超出或类型不支持时保留原合法单键/完整域；不扩大载荷预算。节点内全部列NULL安全比较、ALL的ROW_NUMBER次数配对和最终去重仍归DuckDB，外层DISTINCT是独立区域，不并入Set片段。格式59/Task70、逐位置类型/来源与桶域校验见[Task70协议](../../reference/protocols/task.md#task70intersectexcept-完整对应元组)。

普通DISTINCT保留仍可见的完整输入Hash键；INTERSECT/EXCEPT按左输入对应位置原值重绑输出键，类型和比较域一致才保留普通桶Hash。原生组比较、ALL次数及NULL语义不变，不提供顺序。下游已有同键HashJoin/普通分组聚合消费者须有[格式63/Task74](../../reference/protocols/task.md#task74普通-distinctset-输出分布证明)的原生来源证明并独立通过桶域校验；DISTINCT ON与UnionAll不借用本证明，Distinct/Set自身暂不消费已有计算Hash以省输入Exchange。




本次实际读取 Spark **v4.0.1** `partitioning.scala::HashPartitioningLike.satisfies0`：`requireAllClusterKeys=false` 时，Hash 键为完整 clustering 表达式的非空子集即可保证完整组同分区；`WindowExecBase.requiredChildDistribution` 保留有分区窗口的 ClusteredDistribution 和无分区窗口的 AllTuples。采用同组聚集约束，未移植 Spark 全键开关、JVM Hash 或成本选键。另读取固定 DuckDB **v2.0.0** `plan_distinct.cpp::CreatePlan` 的完整 targets/ordered FIRST、`test_distinct_on.test` 的多目标与选行排序，以及 `test/sql/setops/test_setops.test` 的 NULL、重复与 EXCEPT/INTERSECT ALL 次数预期。原生局部计算和重复次数机制保留，不重写它们。故障、取消及重试继续沿已有 Shuffle/Task/Attempt 合同。

路由资格由 `native_fragment_codec` 的非首键、内部HUGEINT回退、跨实例恢复及伪造键拒绝断言维护；完整元组由分布合同、双Worker映射和正式PG集合入口检查。具体被测制品、选择和结果以runner报告为准，不把路由用例通过扩大成所有类型、性能或恢复组合已闭合。


规格冻结模式、ALL、键和桶数；片段编码核对请求键，恢复从真实树重证两侧来源映射。沿用完整 Shuffle 桶及生产者覆盖校验，不将任意 BLOB 当成路由键，不宣称输出 Hash lineage。内部宽值只作既有 codec 载荷；集合使用格式30/Task40/scope17，含 codec 的普通 DISTINCT 使用格式30，其余普通 DISTINCT 保留格式7。AQE 不新增集合桶合并资格，恢复与取消沿既有 Task 生命周期。

实际读取 Spark **v4.0.1** 的 `Optimizer.scala`（ReplaceDistinctWithAggregate、ReplaceExceptWithAntiJoin、RewriteExceptAll、RewriteIntersectAll）、`AggUtils.scala` 的聚组分布要求、`DataFrameSetOperationsSuite.scala` 和 `SetOperationSuite.scala` 的 NULL/重复行场景；Doris **branch-3.0 commit 4090f6c40d2238b7aff73185bcada48f96fbd6be** 的 `RequestPropertyDeriver.visitPhysicalSetOperation` 对齐各侧输出 Hash。采用完整等价组共置要求；普通DISTINCT及DISTINCT ON在目标受支持时使用完整元组，集合在完整元组受支持且满足既有键数预算时采用对应全键，否则保留更粗的单键/完整域回退，不迁入JVM或其集合改写算法。

固定 DuckDB **v2.0.0** 的 `plan_distinct.cpp` 保留全目标分组，`plan_set_operation.cpp` 保留全列 NOT DISTINCT FROM 和 ALL 的组内 row_number/anti/semi 算法，`logical_set_operation.cpp` 保留类型与 ALL 身份；读取 `test_except.test`、`test_setops.test`。未修改 DuckDB 算子实现，未运行上游套件，未审计 Doris BE 或新增恢复机制。项目正确性入口为 `pg_distributed_set_ops` 与物理/codec/协议边界测试；没有性能或物理多机结论。

### 多输入 UNION ALL 的分区局部证明

原生片段新增受限 UnionLocal：仅接受至少两个不同固定来源端口各出现一次，经确定性投影／过滤和 UNION ALL 连接的树。UNION DISTINCT、Limit、排序、聚合、窗口、Join、CTE、重复来源端口、易变或有副作用区域不取得该证明；仍沿既有完整域或其他专用合同执行。序列化和恢复都从实际原生树推导，不从调用者 scope 反推。RowLocal 的单来源限制保持不变。格式23／Task32 的版本与能力门禁见[协议参考](../../reference/protocols/task.md#格式23多输入-union-all-与-task32)。模板输入可为独立 Source，或已证明完整同域、同 Task 对应的 Narrow 输入。后者接通含共享分支、全部父分区 ID 可由选定现有域完整覆盖的逐分区 Union（允许混合独立分支），producer/CTE 留在外围原生执行区域，不进入纯 UnionLocal 模板；不能把该证明扩展为任意 Shuffle 菱形或改变恢复机制。

已核对固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 与 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的分区来源映射和重复 Union，以及固定 DuckDB 2.0.0 的 [physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 的分支执行。保留拼接与重复行语义；Lemo 只增加多输入任务局部计算的证明，不引入 Spark RDD 运行时或改写 DuckDB Union 算法。`typed_execution` 保留原 Union 空分支的三个 Task、输入端口1／2、输出端口0、显式空输入与完整行袋；`native_physical_pipeline` 检查全局／重复来源和伪造证明拒绝，`task_protocol` 检查格式往返和旧 Worker 门禁。未运行上游测试。

### 菱形共享输入的袋局部证明

GroupedUnionLocal 独立于单来源 RowLocal 和独立 Source UnionLocal。先读取实际原生树，保留每个来源到输出的投影／过滤顺序；仅将列引用按当前输入槽规范化，遵循 `exchange_reuse.cpp::ProofBuilder` 的固定内核 Copy／Equals 比较方式，使用计算链多重集而非去重集合或SQL／哈希文本。来源的完整物理名称／类型、输出类型、槽映射、表达式函数／绑定数据和每条链的出现次数均须对应。规范化仅比较，不改执行树、不交换链内算子。证明有深度、节点、表达式和叶子预算；拒绝可变／有副作用／可能报错表达式及未闭合域。默认优化器将完全相同子计划物化为CTE时仍拒绝，不关闭优化或改用Single宣称已接通。

固定菱形由两个生产Task的Hash三桶输出，交给三个消费Task；消费的两个端口经同一read_group完整读取同一桶。新证明专门验证单一父Stage／输出／Exchange身份和逐桶完整且唯一的覆盖，再复用原有Schema、重复块、全组覆盖及FetchFailed追踪。输入端口按扫描0→1、消费0／1→1／2映射，输出0、group0、Stage／Task／ProducerPartition身份保持。原normal／loss测试继续核对重复行、NULL、编解码／诊断计划、仅生产Task0的attempt1补算一次及不生成重启恢复状态；没有新增调度、OutputTracker或恢复权威。协议门禁见[格式24](../../reference/protocols/task.md#格式24共享分组袋局部证明与-task33)。

源码依据为固定 DuckDB 2.0.0 的 [expression.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/expression.cpp)、[physical_union.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/set/physical_union.cpp) 与 [common_subplan_optimizer.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/common_subplan_optimizer.cpp)，以及固定 Spark 4.0.1 的 [UnionRDD.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/UnionRDD.scala) 和 [RDDSuite.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/rdd/RDDSuite.scala) 的父分区映射／重复Union。仅适配lemo现有片段和共享读取合同，不引入Spark运行时，不把这项受限证明外推为任意DAG等价或CTE执行能力。项目验证入口为native_physical_pipeline、typed_execution、task_protocol、native_fragment_codec、worker_execution、cluster_registry及模块／文档检查；未运行上游测试。

<a id="union-shared-domain-traversal"></a>
### Union 共享分区域搜索

`shared_union_partition_domain` 在单次判定内按 `(OutputRef, depth)` 记忆已完成的布尔搜索结果，避免多条窄依赖路径在相同深度重复展开同一上游子图。缓存只属于当前不可变准备计划/分区图的本次调用，不跨查询、不同Union或图校验调用共享，不成为分区属性或执行状态权威。最多保留每个输出引用129个深度状态；相同引用在不同深度仍独立判断，不能让超过深度预算的否定结果覆盖短路径可达的SharedBoundary。额外内存与记忆状态数成正比。

保留原条件：SharedBoundary命中为真，Exchange及已拼接Union截断，只有父子partition向量完全相同时才沿窄依赖继续搜索；`depth>128` 返回假。最外层仍核对输入完整包含域及直接Exchange，分类结果决定沿用同ID分区或按输入顺序拼接，不修改行袋、分区ID、读取端口或Task编译。每个搜索状态最多展开一次，状态数受输出数与既有深度界限约束；不把这一结构界限表述成规划/SQL墙钟收益。

生产可达性由带来源行的ProjectSet整数生成器证明：`build_seeded_generator_slices` 的多个分支复用同一seed输入并汇合到Union，不必先经过SharedBoundary或Exchange。`union_partition_traversal` 通过真实NativeQuery构造、固定DuckDB规划、物理准备与RDD展开生成八分支样例，仅在测试宿主编译的RDD源码中统计节点查询；将必须的最外层输入检查与递归搜索分开计量。该样例限制相同深度的重复展开，另用独立最短路径参考核对深度128/129、长短路径及输入顺序、Exchange截断和关闭生成器切片的合法路径。未测量CPU、分配开销或真实业务收益。

固定上游依据为Spark **v4.0.1** 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DAGScheduler.getMissingParentStages](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 及 [DAGSchedulerSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala) 的“getShuffleDependenciesAndResourceProfiles correctly returns only direct shuffle parents”：沿窄依赖搜索、Shuffle边界截断并用visited避免共享上游重复展开。lemo保留自己的SharedBoundary、分区域和128深度合同，因此按输出引用和深度记忆结果，而非直接复制仅按RDD身份的visited集合；不迁入Spark调度器或改变运行期行为，上游套件未运行。

`native_physical_layout_contract` 保留Union顺序拼接、非连续父分区ID、重复输入、分支隔离、Schema映射和篡改marker拒绝；`native_physical_pipeline` 与 `pg_distributed_generators` 分别承接原生执行区域和真实PG/双Worker生成器交接。验证范围不等于全部融合、复用或物理多机组合。

## 输出属性证明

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

### 空结果的非空证明

只有固定内核实际生成的 `LOGICAL_EMPTY_RESULT` 获得零行域的非空证明：该节点保留原类型与列绑定，物理执行直接结束，不输出任何值，也不输出 NULL。证明不依赖公共 Schema、估算行数或“可能过滤为空”；DummyScan 仍是单行种子，维持原保守属性。空输入上的全局聚合会产生新结果行，SUM 的 NULL 行为继续由聚合自身证明，不能继承 Empty 的零行属性；外连接仍由原有补 NULL 合同处理。

依据固定 DuckDB v2.0.0 的 [logical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/operator/logical_empty_result.cpp)、[physical_empty_result.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/execution/operator/scan/physical_empty_result.cpp) 和 [filter_pushdown.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/filter_pushdown.cpp)，另核对 [test_sum.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/aggregate/aggregates/test_sum.test) 的空输入 SUM。项目只修正物理属性，不新建空结果算子或更改优化器规则。`native_physical_pipeline` 核对真实 Empty、实际含 NULL 的非空结果和空输入 SUM 的拒绝边界；`worker_execution` 直接空结果使用原生片段，保留 INTEGER NOT NULL／DECIMAL／VARCHAR 原 Schema、零行／无虚假 NULL 行及空输入 COUNT=0／SUM=NULL 断言。未运行上游测试。

<a id="global-aggregate-finalize"></a>
原生聚合改写可能先使用 STRUCT 等内部值去重，再产生公共标量结果。LP→PP 在投影、聚合或本地 CTE 所有者处识别 `private_aggregate` 闭合域：必须存在聚合与未登记传输的内部类型，无副作用、易变表达式或内部排序，输出仅为已有业务类型，并满足完整输入和绑定闭合证明。区域采用已有 `SingleRegion(ClosedNativeRegion)`，保留原生 FILTER、NULL、DISTINCT、CTE 和错误求值位置；内部聚合状态不进入该家族，已有 codec 的边界仍沿原通道处理。浮点元组可留在原生域内去重，不因此获得分布式 Hash 或公共嵌套类型能力，也不以普通构造失败作为后备选择条件。固定 DuckDB **v2.0.0** 源码依据为 `multi_stage_aggregate_rewriter.cpp::TryRewrite/CreateDistinctBranch/JoinBranches` 及 `distinct_aggregate_rewrite.test`、`struct_distinct.test`；采用其原生多分支与完整输入语义，保留项目既有 Single 传输合同，未运行上游测试套件。

全局聚合的收尾 `Projection → … → Aggregate`（中间可含常量 Limit/Offset）在具有原生整数 SUM 的 HUGEINT 中间值、输入与最终输出均为已有业务类型时，LP→PP 的闭合后备路径使用 `SingleRegion(ClosedNativeRegion, global_aggregate_finalize)`。区域保留原生 SUM/COUNT、除法及显式最终 CAST，通过[单任务准入检查](compilation.md#stage-生成前的单任务检查)的完整输入和单行结果沿既有 Single 合同传递；空输入和全 NULL 的 NULL/COUNT 行为、累计溢出及最终 CAST 错误由固定 DuckDB 执行。仅接受无分组键/分组函数的全局聚合，宽值必须来自已有有符号整数 SUM，拒绝易变或有副作用区域。常量切片保留在原 LP 位置，不删除、不跨越投影；OFFSET 跳过单行聚合结果时，上层可失败 CAST 不提前执行。动态/百分比或带未消费剪枝状态的切片仍拒绝，分组收尾不因此穿过 Limit。区域编码复核家族和冻结快照；不新增公共宽整数、分组聚合区域、部分聚合策略或优化器规则。

已证明的全局聚合收尾区域允许把 VALUES/Dummy 等无外部来源的输入完整保留在原生体内，此时没有外部输入端口，仍只生成一个 Task；这不将其他闭合原生族改为任意无输入区域。LP 家族证明、编码时冻结计算核对及恢复绑定检查保持生效。依据固定 DuckDB 2.0.0 的 `plan_aggregate.cpp` 无分组聚合分支、`plan_dummy_scan.cpp`，以及 `test_empty_aggregate.test`、`test_sum.test` 的聚合与空输入语义；该设计仅修正 Lemo 外部输入准入，未更换上游算法或运行上游测试。

混合普通聚合和 DISTINCT 时，固定 DuckDB v2.0.0 的 [CreateDistinctBranch 和 JoinBranches](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/multi_stage_aggregate_rewriter.cpp) 会生成纯键去重与聚合分支，并可用共享 MaterializedCTE 供数、用 CrossProduct 合并无分组分支的单行结果。启用聚合状态路径时，收尾子树按各聚合的实际能力准入。普通聚合须支持已有的部分状态与合并，纯键去重须符合已有的完整分组键与 Hash 合同。纯键去重先在输入分区局部去重，再按键交换并以完整键去重。全局 Gather 接收部分聚合状态，DuckDB 合并状态后执行最终 CAST。关闭状态路径或子树不满足条件时，仍按既有闭合收尾和分布式合法性检查处理。

Spark v4.0.1 的 [planAggregateWithOneDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala#L159) 与 Doris 3.0.3-rc01 的 [FOUR_PHASE_AGGREGATE_WITH_DISTINCT](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/AggregateStrategies.java#L359) 同样先按 DISTINCT 键分发，再完成全局归约。Lemo 沿用 DuckDB 的分支结构和已有物理节点。对照 DuckDB 的 `distinct_aggregate_rewrite.test`、Spark 的 `DataFrameAggregateSuite` 和 Doris 的 [agg_4_phase.groovy](https://github.com/apache/doris/blob/3.0.3-rc01/regression-test/suites/nereids_syntax_p0/agg_4_phase.groovy#L80)，未运行上游测试。项目 PG 端到端覆盖两分区重复键、NULL、空输入、最终 BIGINT 类型与 CAST 越界。

固定 DuckDB v2.0.0 `modules/query/optimizer/src/aggregate_function_rewriter.cpp::AvgRewriteRule` 对全局 AVG 生成 SUM/COUNT 及最终除法；这里保留生成后的 LP，不自行重写 AVG。已读取 `test/optimizer/avg_rewrite_profitability.test` 的共享状态/NULL 边界和 `test/sql/aggregate/aggregates/test_avg.test`、`test_bigint_avg.test`；未运行上游测试。项目 `native_physical_pipeline` 覆盖跨分区全局 AVG/SUM/COUNT、超过 BIGINT 的精确 SUM、空输入/全 NULL、最终 CAST 越界、LIMIT 0 和冻结证明拒绝。原始 Q13 通过 TPC-DS 单查询入口观察，不把该区域外的 HUGEINT 拒绝或其他查询自动计为已恢复。常量切片适配另对照 `modules/query/execution/src/physical_plan/plan_limit.cpp`、`modules/query/execution/src/operator/helper/physical_streaming_limit.cpp` 及 `test/sql/limit/limit_exceeds_child_cardinality.test`、`test_limit0.test`；只保留原生切片和终止行为，不迁移其可选 DISTINCT 算法。项目管线增加大于单行结果的 LIMIT、OFFSET 跳过越界 CAST、LIMIT 0、实际消费报错及空/全 NULL 场景；原始 Q97 独立观察。

分组聚合的连续收尾投影采用现有 `CompleteAggregate`：原 LP 的聚合输入是唯一片段输入，物化业务键按首键 Hash 聚集，全部分组键和聚合表达式留在原生片段，收尾后才输出公共类型。宽中间值的识别沿上述有符号整数 SUM 合同，不创建新的节点类型、聚合算法或分布策略。分组键仍须为已物化直接列；分组函数、非普通 grouping set、易变表达式及未登记 codec 的跨 Task 类型继续拒绝。存在可失败收尾表达式时，构造必须从现有 `evaluation_demands` 取得该投影的 Complete 输出需求；有限/未知需求不提升为完整消费。若原生 LP 已把最终求值放在 Limit 上方，宽整数信封可保留该控制边界，不能据旧的 HUGEINT 不可物化限制继续拒绝。片段编码重查 LP 形态、冻结分组键及原生 HashAggregate 合同，Stage/RDD 沿既有分区合同展开，不降为全局 Single。

源码对照包括固定 `AvgRewriteRule::ShouldRewrite` 在 AVG 与同参数 SUM/COUNT 共存时的分组改写、`test/optimizer/avg_rewrite_profitability.test` 的不同 NULL 模式反例，以及 `modules/query/execution/src/physical_plan/plan_aggregate.cpp` 的分组列/分区输入核对。Lemo 只保留既有 LP 的聚合与收尾计算区域，Worker 继续选择本地物理算法；未迁移上游优化规则，未运行上游测试。`native_physical_pipeline` 覆盖多文件重复组、NULL 键、复合计算键、空/全 NULL、超过 BIGINT 的 AVG 累计、三分区展开、分组键/片段键篡改拒绝及有限消费拒绝；原始 Q17 由 TPC-DS 入口单独观察。

Join 或物化 CTE 的消费者不能保证完整消费分组收尾时，不能把 Unknown/Prefix 需求提升为 Complete。对于已识别的有符号整数 SUM 收尾，LP→PP 可选择显式 `SingleRegion(ClosedEvaluation, aggregate_demand)`：要求区域根是完整消费的 Join 或物化 CTE，保留可失败收尾及控制其启动、停止的本地消费者，外部纯业务输入仍通过既有 PP 子图提供。内部宽值不成为传输列，CTE producer 和每个 read occurrence 不复制；普通完整消费的分组仍使用 Hash CompleteAggregate，共享域仍沿既有 Shared 路径。含易变、副作用、顺序或未闭合绑定的候选不准入，不以普通构造失败作为选择条件。

固定输入能证明 SMALLINT、INTEGER 或 BIGINT SUM 的累加和最终 DECIMAL(38,0) 转换安全时，该转换不需要 aggregate-demand 闭合。DuckDB 2.0.0 的 SMALLINT SUM 和 AVG 使用有符号 64 位累加状态，其行数上界须满足 INT64_MAX / 32768。同组的普通 COUNT、受同一累加上界约束的有符号整数 AVG，以及保留可物化输入类型的 MIN/MAX 可参与安全证明。若 DuckDB 将 AVG 展开为 DOUBLE 除法，沿原生列绑定证明分子是该 SUM、分母是同一 FILTER 和参数的 COUNT 或同一 FILTER 的 COUNT(*)。SUM 非 NULL 即证明分母大于零。参数或 FILTER 可失败、易变、DISTINCT 或聚合内排序时保留原保护。聚合输入的整数压缩 CAST 可使用固定 DuckDB `CMHelper::CreateDefaultStatsAwareCast` 附加的原生范围证明。上界依据当前固定来源的已知行数及已证明不增加行数或有界增行的算子推导，不以估算代替。其他可能失败的转换及无法证明的输入仍沿原合同。

为使排序保持显式 PP，物化 CTE 的作用域可穿过直接列引用投影，以及确实会完整读取输入的 Order/正数、零 offset、无动态剪枝 TopN 外壳；保持原绑定和输出类型，不跨表达式投影、Filter、Join 或 Limit，不改变 producer/read、Join 顺序或表达式。显式聚合状态与私有 GroupingSets 状态不走此归一化。编码重新验证区域家族和冻结证明；Stage/RDD 复用既有 ClosedEvaluation 的完整 Single 输入合同。该有限适配不提供任意部分消费子图的自动闭合。

源码依据为固定 DuckDB v2.0.0 的 `modules/query/execution/src/physical_plan/plan_cte.cpp`、`modules/query/execution/src/operator/set/physical_cte.cpp`：纯 CTE 的 `STOP_WHEN_UNCONSUMED` 与 consumer 注销控制 producer 生命周期；`logical_materialized_cte.hpp` 的输出绑定/类型来自 continuation。已读取 `test/sql/cte/materialized/test_materialized_cte.test` 的多次读取、LIMIT、排序和 Join 场景；保留原生消费和报错机制，未运行上游测试。项目 `native_physical_pipeline` 覆盖 Join 收尾、共享双读/外层 TopN、未启动与实际消费的越界 CAST 及冻结证明拒绝；原始 Q75/Q78/Q83 由 TPC-DS 入口独立观察。

区域编码在 Binder 分配的新索引上重绑，普通区域按 child 边界，封闭/状态/Range 区域仅递归替换已声明代理叶。会话内代理身份与片段 wire 端口分开：先在原会话复制模板，再于独立编码连接逐代理重绑为本片段 1…N；同步生成输入绑定及 Hash/Broadcast/Range 端口。单片段真实输入仍最多 128，不以累计编译身份消耗 wire 预算；原来源、固定 Schema 和会话模板不被重注册覆盖。复制树后解析类型；构造 TableFunction 的取锁调用在事务外。Source/Filter/Join 的内部 payload 通过显式输出投影恢复所选列槽，不截断批次。外连接 NULL 扩展创建新的 ValueId，保留侧不变。状态阶段和 GroupingSets 参数冻结到区域，prepare 只可重绑 producer，不可改变阶段、签名、set occurrence 或值槽。

有序 Project/Filter 通过 `LocalRegionSpec.input_order` 要求完整 Single 输入和全部排序键，输出必须保留这些值及原有证明；公共结果的裁剪使用 ResultContract 显式映射。顺序字段沿行保持链传递，并在关系域边界停止；完整构造与来源依据见[字段需求与顺序传递](compilation.md#内部字段需求与顺序传递)。

多窗口构造沿固定 DuckDB v2.0.0 `modules/query/execution/src/physical_plan/plan_window.cpp::CreatePlan` 的分组、窗口链和最终输出投影恢复机制；在已有逻辑模板层完成必要拆分，然后逐个构造现有 WindowNode，每个节点按上述完整组分布合同选择 Hash 或必要 Single，保留其 partition/order/frame。Lemo 按完整 partition/order/frame、实际 StartExpr/EndExpr 与 exclusion 保守分组，不采用上游共享排序前缀或跨 frame 合并优化。`LogicalWindow::GetColumnBindings` 的“输入列＋窗口列”完整输出逐槽恢复；`ColumnBindingRewrite::ApplyToChild` 只改当前父子边界，并向祖先传递完整绑定映射，避免改写新窗口链内部引用。核对的上游测试包括 `test_duplicate_partition.test`、`test_rownumber_orderby.test`、`test_window_rows.test`，未运行上游测试。无新增窗口函数、类型或自有优化规则。

RDD 的 `concatenated_inputs` 区分普通分支重编号和已证明共享分区对齐的 Union，`replicated_input` 标记复制输入；验证器按物理 kind/角色核对，不由分区数量猜测。普通 Union 的输出分区数为各分支分区数之和，沿用通用执行分区上限。Union 仅允许 nullable false→true，且字段身份、名称、类型和逐组覆盖必须匹配；普通 Narrow 仍精确保留分区和 Schema。Range 的 Gather/Broadcast/Range Exchange 落实到已选生产输出布局，以保存 Bounds/Route 对同一数据袋的证明，不合并计算区域。Route 原生图仅输出数据与低/高边界列，桶号由 Shuffle Writer 在批次交接边界产生；不得将分布式路由实现为注入 DuckDB 的自定义标量函数。桶列的物理 ValueId 由路由合同拥有，不伪造原生表达式绑定。

## 源码依据与保留差异

<a id="103-算子族接通的补充源码依据"></a>
### 算子族接通的补充源码依据

固定版本仍为 Spark v4.0.1 和上述校验摘要的 DuckDB v2.0.0。实际核对 Spark `UnionRDD.scala`/`RDDSuite.scala` 的联合域及重复父依赖，`WindowExecBase.scala` 的分布/排序要求，`BroadcastHashJoinExec.scala`/`BroadcastJoinSuite.scala` 的 build/probe 合法性，以及依赖先行的 DAGScheduler 片段。采用其消费域和任务展开约束，不移植 Scala 对象、成本策略、自动共享或恢复状态。Window 保守 Single、逐区域物化与 Spark 的分布/流水线实现有明确差异。

DuckDB 实际读取 logical_expression_get、logical_distinct、logical_set_operation、logical_window、LogicalJoin/AnyJoin/CTERef、plan_subquery、plan_get/plan_filter/plan_projection/plan_top_n、aggregate_export 的 export/combine/finalize 及现有状态封装和 Range 工厂；读取对应 projection map、union、distinct on、materialized CTE pruning、complex topn、combine/count/sum export-state 测试片段。复用绑定、原生局部语义、状态及固定路由，不增加私有状态格式或本地执行算法。未运行上游测试，也未审计完整排序/Join/window spill、Spark 调度恢复及完整优化器。失败为显式拒绝或原生错误，运行重试/选中输出权威保持既有实现。

<a id="104-sortlimitwindow-规格核验依据"></a>
### Sort/Limit/Window 规格核验依据

其余计算族的补充依据为固定 DuckDB v2.0.0 `logical_comparison_join.hpp` 的 Join 类型与 conditions、`logical_aggregate.hpp` 的 groups/expressions、`logical_expression_get.hpp` 及 `physical_expression_scan.cpp::Execute/EvaluateExpressionInternal` 的逐 seed/模板行求值、`range.cpp::RangeFunctionBind/RangeFunctionBindData` 的 generate_series 端点/NULL/步长，以及 `logical_dummy_scan.cpp` 的单行 seed。实际读取 `test_join_is_not_distinct.test`、`test_aggregate_state_bind_data.cpp` 相关片段、`generate_series_null.test` 和 `generate_series_overflow.test`。本项目只冻结已有 PP 计算描述，继续让不可变 Region 与原生函数持有表达式和算法；不迁移上游调度、恢复或 generator fanout，不新增聚合/生成器算法。未运行上游测试，ordinality 执行与全部 VALUES 标量组合未完整审计。

固定 DuckDB v2.0.0，归档摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)。实际读取 `bound_result_modifier.cpp` 的 BoundOrderByNode Copy/Equals、`serialize_logical_operator.cpp` 的 LogicalOrder/LogicalLimit/LogicalWindow 字段及 `bound_window_expression.cpp` 的窗口相等与序列化；另读 `test/sql/order/test_order_by.test` 的隐藏排序键和 Limit/Offset、`test/sql/window/test_rownumber_orderby.test` 的帧边界、`test_window_rows.test` 的 exclusion 场景。采用其排序表达式/方向/NULL、切片和完整窗口帧语义，统计信息不参与计算相等。

实际读取 Spark v4.0.1 `ValidateRequirements.scala` 的递归分布/顺序检查、`EnsureRequirements.scala` 的必要排序插入，以及 `PlannerSuite.scala` 的顺序前缀、同 ExprId 不同 qualifier 与不匹配反例。采用绑定语义与要求独立核验；本项目的 LP 区域/PP 双快照是 Lemo 编译边界的适配，并非复制 Spark 同名机制。未运行上游测试，未审计完整排序/窗口 spill、优化器、AQE 或恢复机制。

<a id="108-groupingsets-与闭合区域的派生输入依据"></a>
### GroupingSets 与闭合区域的派生输入依据

Closed 冻结另实际读取固定 DuckDB v2.0.0 `plan_subquery.cpp` 的 scalar COUNT/FIRST/CASE error 和 MARK/SINGLE 构造，以及 `test_complex_correlated_subquery.test`。共享身份核对 `physical_cte.cpp` 的 consumer_idx、独立消费状态和共享 exchange 引用，以及 `annotated_and_auto_materialized.test`；只采用生产对象与消费 occurrence 分开的合同，跨 Task 保留 Lemo 文件发布；同一 Task 的共享采用原生 CTE 生命周期，见[执行区域](compilation.md#窄依赖与-mapreduce-执行区域)。Range 冻结保持明确算法身份，现行采样边界及旧极值兼容见前述 Range 合同。未运行上游测试，未重审完整 CTE finalize 或恢复。

固定 DuckDB v2.0.0 `pushdown_set_operation.cpp` 在 Union 中删除空 children，但保留单个存活 child 的 LogicalUnion；全部为空时另生成 LogicalEmptyResult。`plan_set_operation.cpp` 将当前 children 列表交给 PhysicalUnion。故 PP UnionAll 允许 1..N 个已保留输入，零输入仍拒绝；这是承接已优化 LP 的构造合同，不自行实现空分支裁剪规则，也不恢复已删除输入。

Union 逐分支/逐分区域沿固定 Spark v4.0.1 `UnionRDD.scala` 的 parentRddIndex/parentPartition 与重复 occurrence，以及 DuckDB v2.0.0 `physical_union.cpp` 的独立子 pipeline 汇合；读取 `test_full_outer_join_union.test` 的重复分支及自连接行袋反例。Lemo 为保持现有单结果 Stage、完整文件 Schema 和逐分支选择，在同一 PP Union 节点的 Stage 展开中增加显式规范化片段，不迁移 Spark 调度器或 DuckDB pipeline 状态。未运行上游测试。

PartitionLocal 冻结校验另实际读取固定 DuckDB v2.0.0 `logical_filter.hpp`、`logical_projection.hpp` 与 `projection_pullup_projection_map.test`：Filter 的谓词及 projection_map、Projection 的表达式及独立输出绑定分别保留。Lemo 不修改这些计算，只在已有区域快照中核对步骤类型、顺序和计算身份，按同一输入绑定规则允许 producer 重绑。未运行上游测试，未审计或迁移上游恢复机制。

共享读取身份另核对固定 DuckDB v2.0.0 `binder/tableref/bind_basetableref.cpp`：每次 CTE 引用通过 GenerateTableIndex 生成独立关系绑定；`logical_cteref.hpp::GetColumnBindings` 使用该设计 table_index。读取 `test/sql/cte/materialized/test_materialized_cte.test` 的同读者重复投影、双读者笛卡尔积及顺序/Limit 场景。Lemo 采用相同的引用身份区分，SharedBoundary 数据仍只生产一次；SharedRead 按 source ValueId→该设计新 ValueId 建图，同次重复槽保留等价。输入 SlotBinding 仍指向共享生产者原值，不把读取身份修改为重算或第二份数据。同一 Task 的原生 CTE 共享见[执行区域](compilation.md#窄依赖与-mapreduce-执行区域)，跨 Task 不迁移上游 streaming/fanout 或恢复机制，未运行上游测试。

去重/集合冻结核对实际读取同一版本 `logical_distinct.hpp`（distinct_type/targets/order_by）、`logical_set_operation.hpp`（operator type/setop_all），以及 `distinct_on_order_by.test`、`except_intersect_collation.test`。Lemo 只校验 PP 选定语义与模板一致，继续由 DuckDB 执行比较、选行及集合算法；没有新增去重或集合优化规则。

实际读取固定 DuckDB v2.0.0 `logical_get.cpp` 的函数/绑定序列化、`bind_logical_plan.cpp` 的 Binder 表索引起点，以及 Lemo 来源连接状态与替换测试；新增片段本地端口重绑复用这些函数与绑定约束，不改变 Worker wire、调度或恢复权威。分组输入另核对 `in_clause_rewriter.cpp`、`compressed_materialization/compress_aggregate.cpp`、`compress_string.cpp`、`compressed_materialization_utils.hpp` 与 `compressed_materialization_grouping_sets.test`。只适配既有优化后 LP，不导入相应优化规则，未运行上游测试。

实际读取固定 DuckDB v2.0.0 `grouping_sets_optimizer.cpp` 的 expansion、cascade、state CTE 与 finalize/UNION 重绑，`aggregate_rewrite_helper.cpp` 的易变键/参数提前物化及 ColumnBinding 替换，以及 `column_binding_replacer.cpp::ApplyToChild` 和 `test/optimizer/column_binding_rewrite.cpp`。读取 `grouping_sets_optimizer.test` 与 `multiple_empty_grouping_sets.test` 的重复集合、真实/合成 NULL、计算键、FILTER、空输入和展开分支；未运行上游测试。

分布式 GROUPING SETS 默认采用[共享输入独立分支](../../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式)，保守路径仍可选择。Lemo 保留所选 DuckDB 关系优化产生的内部状态、combine/finalize 及相关子查询基数守卫，只把经证明自包含的完整输入子图切出到已有 PP 工厂。逐条父子边界向上更新 binding 与 projection map，不按列名猜测。GroupingSets 键沿普通恒等投影/普通完整分组/内部 CTE 槽追踪，不跨合成 NULL 分组建立恒等关系；原始集合 occurrence 不去重。冻结模板编码同时核对输入端口、槽和 ValueId，公开结果依原始 binding 映射，隐藏排序字段不冒充公开分组输出。

普通 PP 切分不跨未知来源、外部相关引用、Delim 或不支持的中间类型；可能失败或易变表达式仅在完整消费域内切分，Limit/Join 等不传播完整需求证明。GroupingSets 保持一个完整输入，Union 输出成为这个输入的独立关系域，不把 Union 列错误等同于某个分支列。必要时预先选择有限的 `SingleRegion(ClosedNativeRegion, grouping_sets_input)`，整体保留输入子树中的表达式、内部类型和短路位置；边界输出必须是公共业务类型，未知节点、游离相关/CTE 依赖仍拒绝；标量基数守卫仅在完整私有输入域内与原子树一起保留，不单独抽出或提前执行。无法证明唯一输入时明确能力拒绝，不构造违反单输入合同的 GroupingSets。

Grouping 输入中的非相关大 IN 列表可按固定 DuckDB 改写保留局部 MARK Join 和 CHUNK_GET；集合/NULL 语义仍由原生区域执行，不将 MARK 拆出成跨任务状态。普通输入切分继续拒绝 SINGLE 与标量基数守卫；完整私有输入在自包含、完整消费和绑定证明齐备时保留原生 FIRST/COUNT/CASE/error 及 SINGLE。Delim、自由相关依赖和未闭合 CTE 作用域继续拒绝。原生分组压缩函数以 `CMUtils` 内置函数身份及精确字符串/整数签名证明原业务键来源；整数压缩还要求原整数域常量 min、直接列和严格缩窄 unsigned 结果。任何输出沿该压缩或其恒等别名传播的候选都不直接成为业务输入边界，压缩投影继续留在原生分组域。该证明与普通 ColumnBinding 恒等边分开，压缩 UHUGEINT 保留在模板内，不加入公共类型映射。

选定根 GroupingSets 构造前，由 `cte_scopes.hpp` 按 table-index、词法 owner 和全部 read occurrence 证明输入作用域。仅对无 state、无相关/递归、无易变/副作用且依赖可见的业务 producer，将原 owner 连同 producer 的 owned 节点移动到覆盖所有读取的完整 UnionAll 输入；目标可含已移动的业务 owner 外壳。原 owner 位置剥除，不复制 producer、不修改 CTE index、read table-index 或字段绑定。依赖 owner 内层先处理；Join/Limit 不作为透明边，域外消费者、producer 的不可见依赖或无完整目标时保持原树；归一化本身不是通用自由引用验证器，后续 Binder 与完整输入校验仍须拒绝未闭合读取。该步骤归分组输入绑定准备，不注册优化规则，不改变 CTE 的生产/停止模式或恢复权威。

固定 DuckDB v2.0.0 的 `plan_cte.cpp`、`LogicalMaterializedCTE/LogicalCTERef`、`CTEFilterPusher::FindCandidates` 和 `plan_subquery.cpp` 提供 owner/读取身份、STOP_WHEN_UNCONSUMED 与 scalar 守卫依据；实际读取 `test_materialized_cte.test` 中 MATERIALIZED+LIMIT 的后部错误不得触发反例，以及 `materialized_cte_sibling_column_pruning.test` 的作用域与独立字段保留。Lemo 只适配有限完整输入的 owner 归属；不迁移上游 CTE exchange/fanout 或相关优化规则，未运行上游测试。

嵌套 grouping 的 export/combine/finalize 级联现在通过普通 SharedBoundary/SharedRead 和分布式聚合承接，不再选取旧 `grouping_sets_state` 完整 Single builder。当前合同与源码依据见[状态及内部宽整数](#内部宽整数与已展开-groupingsets)。source-free 子查询仍遵循既有独立一次求值合同；其他复杂 GroupingSets 的资格以实际优化后 LP、键和类型合同为准。

另读取 `remove_unused_columns.cpp::CTERefPruner`：原生剪列会更新 types/chunk_types 和绑定，但保留 bound_columns 标签。SharedRead 以压缩后的类型、比较合同及生产者槽校验，保留生产者内部标签，公开名称仍来自 ResultContract；不据标签长度拒绝合法读取。普通及闭合编码的重复 ValueId 优先按明确 source→target 槽保留 occurrence；缺少必要重复槽时拒绝，不用另一同 ValueId 槽顶替，唯一值仍允许已有子集/重排。正常 count-only CTE 剪列保留载体列，一般真正零列 CTE 元数据仍不在该设计支持范围。
