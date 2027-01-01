# 物理计划的编译、校验与展开

本文维护必要准备、校验、原生区域及列槽交接、RDD/Stage/Task 展开；共同模型见[物理计划](../physical-plan.md)，算子完整域归[算子合同](operators.md)，运行时读取修订归[自适应修订](adaptive.md)。可选策略关闭不省略必要准备或正确性检查。固定依赖身份与阅读基线见[内核参考](../../reference/planning-kernel.md#111-依赖身份和阅读方式)。

<a id="fragment-task-mapping"></a>
## develop-execute 的片段与任务映射

[分布式 PP](../physical-plan.md#fragment-dag)固定计算模板和连接方式，任务展开负责为每次执行填入分区范围。下面是目标交接规则。现有 [RDD 编译入口](../../../modules/query/integration/src/native_rdd_lowering.cpp)和[执行区域选择](../../../modules/query/lowering/physical/src/physical_regions.cpp)仍承担兼容路径的任务展开。

<a id="execution-dag"></a>
### 执行 DAG 与 Job

**分布式 PP 已经是一张片段依赖图。** 对本分支的固定读查询，规划器把选定的片段和端口展开成 Stage、Task 及具体读取范围，直接用 `ExecutionPlan`（EP）承载这张执行 DAG。Job 表示对图上指定输出的一次执行请求。调度器从目标反向找出需要的 Stage，沿数据流方向推进就绪任务。

```text
A ── Hash(k) ──┬──→ B.left
               └──→ B.right

S0 (2 maps × 4 buckets) ──→ S1 (4 join tasks)
```

上例是复用同一份物化输出的等值自连接。片段 A 的两个 map 各写四个桶。片段 B 对应的 `S1` 只等待一个父 Stage，但处理桶 i 的任务要通过左右两个读口分别读取两个 map 的第 i 桶。只保存 Stage 邻接关系会丢失读取次数、端口和范围。结果 Job 请求 `S1` 的结果端口，按输出位置通知调用方。

[分支编译器](../../../modules/query/native_planning/src/query/fragment_read.cpp)可直接填充 EP，不必再复制一份通用 DAG 计划或逐算子谱系。[DAGScheduler](../../../modules/query/runtime/master/src/query/dag_scheduler.cpp)从受检快照的任务输入提取父 Stage，并维护本次执行的就绪状态和轮次。EP 已固定结果 Stage 和端口，普通结果 Job 绑定这个目标。已有准备动作使用受检的 Exchange 目标集合。不能把任意内部端口当成结果发布。

[隔离片段 Job](../../development/develop-execute.md#isolated-fragment-job)让裸 EP 和带结果动作的编译共用同一套片段展开逻辑。后者保留本次校验记录，通过进程内附件绑定来源、指标与结果动作。持久化的 EP 本身无法恢复这些绑定。固定投影按[现行分片策略展开扫描任务](../../development/develop-execute.md#fragment-split-admission)，可交付本地文件，也可通过 [QueryService 交付远程分区](../../development/develop-execute.md#fragment-remote-delivery)。[隔离服务的普通读回调](../../development/develop-execute.md#scoped-fragment-read)在授权和固定来源之后显式选择路径，两条路径共用最终读取交接。Master 对普通读和 EXPLAIN 默认优先采用[单表片段](../../reference/configuration.md#single-table-fragments)，复用上述分片提供者。普通读沿用同一结果交接。

[固定分组 Job](../../development/develop-execute.md#fragment-group-job)在隔离读中复用同一份受检 EP。扫描任务覆盖完整输入时直接执行本地分组。多个扫描任务按单键写 Hash Exchange，Result 端每个任务读取完整桶并由 DuckDB 聚合。Job 从结果端口反查唯一 Map 父依赖，沿用现有 Shuffle 和输出跟踪器。扫描任务保留分片顺序，共享读口按升序任务 ID 定位 map 范围。默认保持单桶读取。显式开启[单表分组最终读取合并](../../development/develop-execute.md#fragment-adaptive-group)时，Master 可在 Result 首次派发前将相邻桶合入一个任务，沿用已选写端和原始分片。Job 依据安装后的任务顺序登记结果，补算沿用已安装的区间。

[双表 Join 片段 Job](../../development/develop-execute.md#fragment-join-job)沿用各自的扫描分片。两侧都只有一个任务时，默认在一个 DuckDB 实例中执行完整连接。双侧 Hash 按来源绑定两个直接写端，各结果任务读取两侧同号完整桶。显式右侧广播沿用内部收集 Job，左侧任务探测完整构建域。当前仅接入隔离读与直接编译，限固定快照的双表单键等值内连接及其[单键分组](../../development/develop-execute.md#fragment-join-group)。

分组键与两侧 Hash 分布共置且允许复用时，连接和完整分组可在同一片段内执行。换键、关闭多桶 Hash 分区复用或广播后分组使用下游 Hash Exchange。此时 Join 写端依赖两个扫描写端或一个广播收集端，分组结果只依赖 Join 写端。Job 按受检 EP 逐层核对直接父集合和原始来源，补算沿用原 DAG 与选中输出。

[共享 CTE 片段 Job](../../development/develop-execute.md#fragment-shared-job)保留每个消费者的独立读口。显式物化定义上的同键自连接可以两次读取同一个 Hash 输出。两个同键分组再 UNION ALL 时，结果任务按同号分区读取各分支。Job 在这一层窄依赖上回溯到共享写端，只登记一次父依赖。分组任务、窄依赖物化、重试和失效保留在受检执行 DAG 中。当前分组分支限无指标的固定布局。

[连接的协同读取合并](../../development/develop-execute.md#fragment-adaptive-join)沿用隔离读的显式开关。仅最终 Hash Join 的同组双读口可以一起合并相邻桶。共享自连接只核对一次写端，两个读口分别计量和读取。双表连接分别核对两个写端各自的完整 map 域与选中输出。两种布局都保持父集合、计算及 Hash 模数，首次派发后沿用已安装区间。广播、连接后分组和同号分支汇合保持固定布局。

[固定来源的六项取舍](../../development/develop-execute.md#fragment-convergence)只适用于显式隔离读。分区切片和读取租约由原入口固定，片段 Job 从受检 EP 提取直接父集合。合并读取后，回执按结果位置绑定逻辑任务，任务号可以不连续。跨尝试的 Result 指标按逻辑任务去重，发布仍须持有本次实际选中输出。若更新未启动任务的过程中断，调度器停止派发，关闭动作报告原错误。已验证范围见[统一验证与架构结论](../../development/develop-execute.md#execution-acceptance)。

| 对象 | 从计划得到什么 | 运行时负责什么 |
|---|---|---|
| Job | 引用受检定义和本次动作的目标，绑定请求上下文、输出位置及完成通知 | 记录此次动作的完成与失败，按发布回执通知调用方。依赖推进和重算归 DAG 调度器 |
| Stage | 依赖已明确、可按共同模板及分区规则展开的一组任务 | 管理就绪条件、轮次和失效后的推进 |
| Task | 模板引用、逻辑分区、每个端口的输入范围和输出规格 | 调度选择 Worker，按有效上游输出解析实际读取位置 |
| Attempt | 同一逻辑任务的一次执行身份 | Worker 执行并发布候选，master 验收并选择完整输出 |

### 分区切分与合并

- **固定输入。** 按[扫描分片策略](../../reference/scan-planning.md)为任务分配输入。一个分区可以包含多个小文件，同一大文件的多个行组范围也可以分到不同分区。按校验后的分区展开扫描任务，保留每次文件引用和半开行区间。同一表的两次引用保持独立的输入身份。窄依赖只有在每次生产分区引用均归同一个最终任务、求值次数和顺序保持时才允许合入片段。跨任务共享要有明确的生产和读取关系，不能靠复制子树消除依赖。
- **交换输入。** 例如四个生产任务各写六个 Hash 桶。若三个消费者分别负责桶 `{0,1}`、`{2,3}`、`{4,5}`，第一个必须从四个生产任务的选中输出各读桶 0 和 1。空桶也要有覆盖证据。不能只读前两个生产任务，也不能把六个桶当成六个 Worker。双侧 Join 必须对齐两侧的键语义和读取映射。
- **复制与汇集。** Broadcast 让每个指定消费者取得完整一侧，须先证明复制不会重复产生应唯一输出的行。Gather 汇集全部指定分区，不天然保证全局有序。合并读取范围只改变数据归属，求和、去重、状态合并和排序仍由片段中的 DuckDB 计划完成。
- **输出。** [Worker](../../../modules/cluster/worker/src/fragment_execution.cpp)按固定端口绑定输入，执行原生计算并交接批次。中间分区和物化归 [Shuffle](../execution/shuffle.md)，结果端口与表写端口各走原交付合同。Task 边界本身不要求增加落盘或通用编解码。

### 失败、重算与修订

片段图描述计算依赖，运行状态沿用 [master 的现有权威](../master.md)。执行报错或取消后，不完整输出不能参与选择。通信超时只说明结果未知。重试保持固定来源、计算定义和逻辑分区，换用新的 Attempt。消费者不能自行改读未选中的副本。

共享输出要分别记录生产端口、读取次数和直接消费 Stage。一个 Stage 内的两个读口各自证明完整覆盖，仅计一个直接消费 Stage。两个独立 Stage 共用同一 Hash 输出时，各自保存完整的读取映射，不能把两支的覆盖拼起来当成一次完整读取。

按[调度器的失效范围](../../reference/spark-scheduler.md#native-fetch-recovery)，普通单输出、单消费 Stage 且无版本化扫描依赖时，可以保留已完整选中的下游结果。跨 Stage 共享时，即使只有一个输出端口，也须停用传递下游的旧轮次，撤销这些下游的候选和选中结果。生产端仅补算缺失任务，独立旁支保留，汇合任务重新绑定各支有效结果。

[AQE](adaptive.md)只能依据当前有效物化结果修订尚未执行的部分。合并桶、改变读取或调整策略时，重新校验输入覆盖、完整组、顺序、列映射和可复用边界，安装生效后才能派发。图不保存第二套输出选择状态，也不引入 master 重启续跑。

是否可以直接从片段图生成 Stage/Task，取决于能否无损表达以上依赖、复用、修订和恢复信息。允许保留必要的分区映射及执行描述（EP），无需按本地算子复制关系树。当前没有删除 RDD 或更改执行协议的决定。

## 编译流程与接口

<a id="5-构建校验与-lowering-顺序"></a>
### 构建、校验与 lowering 顺序

基础构造采用确定性规则，独立优化模块可选择已支持的实现；没有多候选全局成本搜索时仍须产生完整 PhysicalPlan。优化选择不改变后续必要准备和校验关口。

生产编译由 C++ Spark 查询应用组织逻辑规划、物理准备和 RDD 展开。`lower_native_rdd_execution` 把已准备的 `PlanningRDD` 交给 `NativeRDDGraphCompiler`；RDD 图交接层再调用 `lower_execution_regions`，依次选择区域、编译原生计算模板并展开任务。入口见 [RDD lowering](../../../modules/query/integration/src/native_rdd_lowering.cpp)、[执行图交接](../../../modules/query/integration/src/rdd_graph/attachments.cpp)及[区域编译](../../../modules/query/lowering/physical/src/physical_regions.cpp)。

阶段编排依据为 Spark v4.0.1 `QueryExecution.lazySparkPlan/createSparkPlan`、`lazyExecutedPlan/prepareForExecution/preparations` 与 `lazyToRdd`：所选物理计划先经过必要准备，再交执行展开；实际读取 `PlannerSuite` 的原始 `sparkPlan`、准备后 `executedPlan` 和关闭广播后的 `PartitioningCollection` 断言。本项目保留显式 owned 产物、同步编译、文件 Shuffle、AQE 附件及既有两类有界回退，不复制 Spark lazy 缓存、SQLExecutionRDD 或 JVM 执行。能力/容量之外的错误继续传播；运行时派发、安装和恢复由原状态所有者负责。上游测试仅阅读，未运行。

| 顺序 | 处理及产物 | 边界 |
|---|---|---|
| 0 | 固定来源与 C++ Spark 关系规划，冻结结果/来源语义 | 权限、参数、类型、作用域、必要兼容求值及共享边界完整 |
| 1 | 逻辑节点/区域映射为具体物理节点 | 物理层集中选择 Join 分布/build 侧、聚合阶段、完整域/Range 等实现；使用选定的简单策略，不生成 Task |
| 2 | 自底向上满足输入分布与多输入兼容，插入显式 Exchange，再推导输出 | 未知时使用合法保守交换；键和字段变化使原证据失效 |
| 3 | 满足语义所需顺序、Limit 和共享发布合同，校验完整 PhysicalPlan | Exchange 后重新处理顺序；完整结果、聚合状态、能力和片段均可实现。未完成计划不能交给 lowering |
| 4 | 已准备的 SparkPlan 具体化为 RDD，生成来源 Split、布局和父分区映射 | 若实际域与保证不符，须回到物理层修复或报错 |
| 5 | RDD 依赖和分区绑定 → 执行 Region 选择 → 原生编译 → Stage/Task 展开 | Region 选择先于编码；Exchange 和发布依赖形成边界，物理节点与任务映射随计划交接 |
| 6 | 最终计划/编码校验，交既有调度和 Worker 执行 | 输出和读取合同保持；Worker/Attempt 的选择归运行层 |

AQE 的初始物理准备在 RDD 展开与 lowering 身份签发之前完成，包括会改写初始图的准备扩展。普通与自适应准备消费同一份已解析的 query-owned 配置；已签发来源图的启动不再次运行初始树变换。运行时基于物化输入的 Stage 优化及重规划仍沿原 AQE 链路，并在新后缀签发前完成其准备与验证。实际入口及适配差异见 [AQE 参考](../../reference/spark-aqe.md)。

每次输入保证建立后才推导父节点，不能从尚未满足的布局生成假保证。正确性校验始终开启，不随优化选项关闭。布局具体化失败时，物理层仅对受影响位置增加保守 Exchange 或撤销不成立的满足决定，重新校验；相同问题再次出现即报契约错误，不能无限重试。准备应幂等，不重复插入交换或排序。编译期回退不适用于已 Submit 的未知执行结果，也不能回退到历史 SQL 规划路径。

查询编译的 `NativeRDDCompilationReuseScope` 保留普通固定源扫描及其 Project/Filter 窄链的成功编译产物。复用逐项核对同一受控 RDD 身份、有序输入的边界/owner 身份、角色和可选存储 Schema，以及有效输出 Schema；自动复用仅准入持有固定环境快照的生产 BoundPlanningServices，裸 Runtime 和其他 provider 仍普通编译。仅共享不可变 `TaskComputationBase`、端口声明和受控输出布局，分区绑定与最终 EP 校验仍各自执行。嵌套作用域从空表开始，异常退出释放本层记录，不缓存失败，不跨查询或编译环境复用；最多保留 512 项，超出仍普通编译。受控布局 Root 保持其 owner 可达，匹配使用身份凭据而非对象地址哈希。特殊 lineage、排序/聚合和其他源类型不进入此复用路径。

### 输出布局的准备、持有与证明

实际 RDD 及其阶段 binding 提供业务输出、真实生产者和输入域事实。布局是一次绑定或编译准备的显式产物，按实际输出与该边界的存储契约准备，不是每个 RDD 唯一的永久属性。默认布局和显式存储布局可以同时合法存在；显式布局的字段身份、名称和允许的 NULL 性不得被默认值替换。布局记录其默认/显式来源，不依据 schema 值相等猜测来源。

准备入口产生受控 `NativeRDDOutputLayout`。消费者需要布局时直接接收该对象，不先取出 schema 再重建；只需要独立值交付时使用显式 schema 准备入口。布局字段读取不触发准备或连接绑定。调用帧内通过 Borrow 访问，binding 等受管持有者用 Member 并 Trace，图外持有者按原 owner/frame 规则使用 Root；进入原生 core、Task 或其他帧外值合同的 schema 仍独立拥有。

region 输入同时保留实际 owner、独立存储声明及可选的生产者准备布局。消费前核对 owner、当前业务属性及存储声明；缺少准备结果时由当前编译边界明确准备，不能把外来布局、存储漂移或声明缺失当作缓存未命中。内部 marker/core 输出只有在布局确实描述该边时才作为业务布局交付，其他存储契约沿已有专用证明。

布局声明不证明原生计划已产生正确输出。编译器仍须从真实原生计划验证类型、槽位映射和行域，编码交接继续核对实际编译结果；零列布局不单独授予行数/行载体资格。真实生产者、输入域和新连接资格在原操作边界继续重验，不因准备结果可达而省略，不新增执行阶段或改变异常清理时机。

默认布局不使用隐式作用域缓存。`NativeRDDCompilationReuseScope` 仅保留上文受控编译产物复用；即使命中，也须验证随输入提供的布局与独立声明，原最终编码验证和分区绑定继续执行。

固定上游依据为 DuckDB 2.0.0 `src/planner/logical_operator.cpp::LogicalOperator::Copy` 和 `test/api/test_plan_serialization.cpp`：上游通过序列化/反序列化生成可继续优化的独立可变树。本项目保留执行消费者的独立恢复/重绑，仅复用已冻结编译定义；这不是迁入上游的可变树缓存，未运行上游测试。定量收益以具体制品和查询观测报告为准。

普通 Project/Filter 的原生区域构造沿自底向上的已解析子树扩展：子调用完成输入布局验证后，辅助构造函数只调用 DuckDB 当前节点的 `ResolveTypes`，区域层继续检查每个节点的完整输出宽度和类型，不再递归解析未变化的子树。编译期派生包装不增加算子类型、状态或计算语义，序列化与后续完整类型解析仍使用 DuckDB 实现。只有 closed-region builder 显式传入已解析输入；独立调用、特殊 Project、其他算子和改写路径仍完整解析，最终输出封装也保留完整解析。

固定依据为 DuckDB 2.0.0 `LogicalOperator::ResolveOperatorTypes` 的子树递归，以及 `LogicalProjection::ResolveTypes` / `LogicalFilter::ResolveTypes` 的原生当前节点规则；不复制类型推导规则，也不改依赖。深链验证以输入类型推导次数不随未变化的 Project/Filter 层数增长为成本合同，同时核对完整原生重新解析后的类型一致；这不表示表达式绑定、列绑定遍历和其他算子编译都已线性化。

最终执行图校验按首次实际使用的 Region variant 建立不可变模板证据：内部计算身份、计算片段匹配、输出别名和 Exchange 输出映射只建立一次；仍按每个 Task 检查其完整输入绑定、read-group、输出端口与分区/依赖域，并累计真实节点 Task 数。未使用的 variant 不建立节点/输出别名，零 Task 不虚构模板成员；跨 variant 的身份和分区域约束保留。每个 Stage 的原始 owned 快照、修订间证据复用和失败语义不变，不引入跨查询缓存或以摘要替代精确相等性。

### 执行编译的内部边界

`query/lowering/physical/src/physical_compilation.hpp` 是静态物理编译私有合同，不进入 Task wire，也不建立新的关系或运行状态权威。[execution_regions.hpp](../../../modules/query/compilation/include/lemo/compilation/execution_regions.hpp) 中的 `PhysicalComputationPlan` 持有已选节点的 `FragmentRequest`、物理端口、逐分区读取及输出布局；其 `ComputationPartition` 不携带原生片段或 Attempt。RDD 仍是分区域和父分区映射的来源，编译记录只将其绑定到明确生产者坐标。

`plan_execution_regions` 在调用原生编码器之前选择完整计算组。显式 Exchange、结果、SharedBoundary 和多消费者保持边界；跨边必须是完整的一一消费，或经认证的有序多父窄依赖消费；每个父分区只归属一个目标 Task，不能重复求值或遗漏分区。多父先按各自原分片定义完成计算，再按端口保存的父发生次序拼接，不将父侧 Limit/Sort 等移动到合并后的行域。窄依赖编译按上游 Task ID 绑定父分区；分片配方另保原 partition_id 与全域证明，不以外层 TaskContext 代替。Coalesce 通用路径设置 require_inline_inputs，无法在同一 Task 内融合时明确拒绝，不退化中间落盘；协议及容量约束见 [Region V4 / Task99](../../reference/protocols/task.md#native-many-to-one-region)。连续域可按槽位确认，其他编号仍按实际 ID 查找。`ExecutionRegionPlan` 仅由该函数建立，独占持有通过身份、端口、分区引用和无环检查的计算图及组合选择，只允许移动；后续编译不能另传一份可能错配的图，不持有原生逻辑树、连接或运行回调。原生算法的阻塞/pipeline 由 DuckDB 决定，不以本地 pipeline 数量生成调度 Stage。

`physical_fragment.cpp` 从 Prepared 节点构造请求，统一核对编码结果的 Schema、端口双射、Hash 键、广播角色、TopN 与 Range 合同。规划期端口不假设等于编码器端口；编译完成后显式重映射分区输入。`compile_execution_regions` 为计算模板编码，按完整内部连接及 read-group 复用组合模板，并在已固定的分区映射与输出布局上完成共享多输出拼装；全过程不创建可调度 Task，返回只含模板、variant 与分区绑定的 move-only `CompiledExecutionPlan`；独立 `expand_execution_tasks` 仅将其展开为最终 Stage/PlanTask，不调用编码器或选择组合边界。编译期头部使用专用值类型，不借用含 Stage 的 ExecutionPlan。输出图经既有完整校验，AQE 读取组从最终图重新推导；编码/核验失败不交付半成品，不触发调度或改变恢复状态。

最终执行区域确定后，`expand_execution_tasks` 按生产者在前的拓扑顺序为初始执行图分配查询内连续 Stage ID，从 0 开始。同一时刻可编号的区域沿用编译顺序。生产者坐标、结果 Stage 和 lowering trace 同步映射，原生模板内部计算身份独立保留。派发、重试和 AQE 修订按已发布的 Stage ID 关联，不重新编号。这个规则只用于新编译的初始执行图，已有保存计划按原编号读取。

单次叶片段编码在同一独立连接上完成本地来源注册、输入重绑和序列化，不跨编码请求复用连接或来源状态。共享多输出拼装先按原分区遍历选取计算 variant，缓存命中时复用不可变计算内容；每个分区仍重新生成 Task 输入/输出绑定，只有未命中时才复制、重映射和校验融合图。

原生输入表函数的定义归 DuckDB 当前数据库。注册时在当前事务按 `system.main` 和端口函数名查询，缺失时才构造并注册重载，随后核对实际绑定回调。已有函数不免除连接级检查，来源身份、列名和类型、行数估计、值域以及读取器仍归各自连接。注册不在 DuckDB 目录外维护函数存在性记录。

原生片段复制与重绑定见 [fragment_plan_copy.cpp](../../../modules/query/native_fragment/src/fragment_plan_copy.cpp)。编译时不得共享随后会被重绑的可变树。共享来源的生产者和读取位置仍由查询图固定，后续编码不得改写已冻结的计算。

源码对照及保留差异见[执行编译分层依据](../../work-items/execution-object-sharing.md#执行编译分层的源码依据)。

<a id="51-不做复杂优化器仍需保留的逻辑"></a>
### 不做复杂优化器仍需保留的逻辑

必须保留输入域、共同分区兼容、字段/类型、状态阶段和全局顺序的校验；这些属于正确性。可以先多做合法 Shuffle，不能因为“不优化”而少读输入。属性用于说明/验证已选执行方案，通用属性推理、自动消除 Exchange/Sort、自动复用和成本搜索不作为首期完成条件。

初始 Join 候选由 [JoinSelection](../../../modules/query/execution/src/join_selection.cpp) 生成。规划策略和可选优化见[优化器框架](../../reference/optimizer-framework.md)。候选仍须经过相同的输入要求检查和任务展开，不能改变 AQE 的状态归属或恢复规则。

<a id="52-接口与调用顺序"></a>
### 接口与调用顺序

生产入口由 [NativeRDDGraphCompiler::assemble](../../../modules/query/integration/src/rdd_graph/attachments.cpp) 将计算图、查询身份和编码工厂交给 `lower_execution_regions`。工厂调用 [encode_selected_region](../../../modules/query/integration/src/native_rdd_execution_encode.cpp)，先核对计划、会话、节点种类和选中节点，再按计算类型编码。编译回调只在本次调用中借用，交付的计划持有编码结果。

底层物理计划接口保留 `prepare_physical_plan`、`lower_physical_partitions` 和 [lower_physical_stages](../../../modules/query/lowering/physical/src/physical_stages.cpp)。最后一步按依赖顺序访问已准备的节点，使用与生产入口相同的区域选择、模板编译与任务展开过程。`PhysicalStageLoweringOptions::adaptive_coalesce` 控制后续 Shuffle 读取组分析。

可选 Exchange 复用在 [Spark 物理准备](../../../modules/query/execution/src/native_preparations.cpp)中由 [ReuseExchangeAndSubquery](../../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp) 处理。静态 Stage 展开按图中的生产者读取，不另选代表或裁剪重复分支。[validate_physical_exchange_reuse_analysis](../../../modules/query/plan/src/physical_reuse.cpp) 保留独立的候选证明校验，验证场景见[物理计划合同测试](../../../modules/query/lowering/physical/tests/exchange_reuse_test.cpp)。

`SourceSplitProvider` 接收 SourceId 与固定范围，返回有确定分区 ID 的源分组；不能刷新 latest 或更改行袋。固定范围由来源 provider 提供。 文件分片、预算与不可变来源约束见[扫描规划](../../reference/scan-planning.md)。固定 `SourceRange.row_groups/file_bytes` 只描述页脚/文件事实，不能自行要求 Worker 读取；实际读取范围由经校验的 SourceSlice 冻结。`PartitionedPhysicalPlan` 包含 PhysicalRDDGraph 和 `OutputRef→RDD 输出/分区` 映射；引用匹配相同 PlanId/Revision/Session。它是 RDD 模块的派生值类型，不另建关系规划权威。

普通 Scan → Filter → Project 中，Draft PP 的 `SourceNode` 与 `FixedSource` 持有已绑定的来源、文件 occurrence 和输出列，`PartitionLocalNode` 冻结谓词或投影及槽位绑定。Prepared PP 按可追溯的值身份核验可传递的分布和排序。RDD 校验真实分片完整覆盖固定来源，Filter/Project 沿同一分区窄读。EP 使用 Source RDD 已选分片为每个 Task 绑定来源，连续窄链在现有条件下合为同一执行区域。Spark v4.0.1 的文件扫描生成 FileScanRDD 分区，ProjectExec 和 FilterExec 逐子分区计算。Lemo 沿用文件分片与逐分区计算的边界，继续使用 DuckDB 原生区域表达式和列绑定。核对了 Spark 文件切分及分区分配的测试源码。[DataSourceScanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/DataSourceScanExec.scala) · [FileScanRDD](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala) · [ProjectExec 和 FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala) · [FileSourceStrategySuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/FileSourceStrategySuite.scala)

`FragmentRequest` 必须包含 PlanId/Revision、已选节点与拓扑、RegionId 集合、逐入口 Source/Shuffle/Gather 绑定、值到片段位置映射、输出端口/Schema 和布局合同。工厂只做原生区域组合、字段重绑定、资格核验与编码；不能返回新物理方案、增加 Exchange 或决定 Task 数。不能组合的片段必须报错。

<a id="53-lower-合同与保守行为"></a>
### lower 合同与保守行为

| 物理形状 | 分区具体化 | Stage/片段展开 |
|---|---|---|
| Source→PartitionLocal | Split 覆盖源范围和重复次数；空源显式 typed empty | 对每个合法源分区绑定局部区域。多文件读取保持完整域，不凭一个文件声明 Single |
| HashExchange→Join | 两侧采用同一已选 Hash/桶域；桶 i 读取左右所有生产分区的 i 桶 | 生产输出分桶；每个 Join Task 固定两侧端口，局部完整谓词由模板执行 |
| Gather→全局聚合/Sort/Limit | 唯一消费分区读取所有父分区，空输入仍有类型 | 只在完整域执行全局步骤；排序/limit 不下推为逐源文件裁剪 |
| HashExchange→complete 分组 | 每个组键同值的完整输入进入一个桶 | 单桶局部完整 DuckDB 聚合；不要求 partial 状态、自动消除第二次交换 |
| 窄依赖局部链 | 父子分区映射固定，禁止跨域复制/遗漏 | 公共 StagePlanner 可合并局部区域；FragmentRequest 显式列出组合，不能跨 Exchange/共享发布边界融合 |

不同合法路径允许存在冗余交换。Narrow 不等于任意可融合，缺少原生组合能力时明确报告未支持，不能临时引入另一套生产 SQL 生成链。

<a id="54-计划状态错误与不变量"></a>
### 计划状态、错误与不变量

状态顺序为 `Draft → Prepared → Partitioned → Encoded`。不保留回到历史编译器的状态转换。Prepared 后禁止任意修改拓扑；需要修复输入布局时，在物理层生成新 Draft、重新 prepare，并废弃旧的 partition/fragment 映射。lowering 不能修改只读输入使其“刚好匹配”。

| 错误类别 | 示例 | 处理 |
|---|---|---|
| 能力未恢复 | Broadcast/窗口/codec 尚未接通 | 返回 `physical_capability_unavailable`，记录节点/阶段与恢复条目；不运行旧路径，不当空结果 |
| 图或绑定错误 | 悬空端口、错 session、Schema 不一致、节点类型/参数合同不符 | `invalid_physical_plan`；停止编译，不能降为 Gather 掩盖 |
| 具体化不成立 | 桶集合覆盖/共同分区与 Prepared 不符 | `physical_layout_mismatch`；拒绝或由物理准备进行一次有记录的保守修复 |
| 原生构造/编码异常 | 模板复制、Binder、序列化失败 | 保留原错误及阶段/RegionId 上下文；销毁本次编译产物 |

错误诊断不是新的 SQLSTATE/wire 兼容合同，入口可直接调整旧接口。运行时结果未知继续与编译期不支持区分，但其完整恢复行为可后续处理。

不变量编号用于交接审查：**I1** 所有新业务路径经过 PreparedPhysicalPlan；**I2** 唯一物理图；**I3** Task 构造无策略选择；**I4** 后端计划仅保存 DuckDB 类型值，不持有引擎连接/算子，frontend 协议闭包保持无 DuckDB；**I5** 完整字段/输入/输出映射；**I6** session 覆盖片段编码；**I7** 未恢复能力不隐式成功或回旧链；**I8** 首期不夹带复杂优化器；**I9** 编译计划与 Worker/Attempt 状态分离；**I10** O01～O28 全部有参数/校验/分派合同，定义完整与运行接通分开；**I11** 同值重复列槽、重复行袋和重复消费分别保留，不能按 ValueId/SourceId 去重；**I12** 节点用只读具体类/typed Spec，kind 固定、无总表 variant 镜像、外部 lowering 无默认成功路径。

<a id="55-确定性构建与设计样例"></a>
### 确定性构建与设计样例

`PhysicalBuildOptions` 要求显式桶数 N（1～4096）和必要资源/来源配置；Auto 通过独立初始广播选择落实。原生规划沿用 DuckDB 的 Join 顺序，并按[有限候选规则](../data-description.md#estimation-and-join-order)比较可执行备选。满足求值合同后优先匹配已支持具体算子；只有下述显式 Limit/CTE 需求域因不能安全切分而采用 ClosedEvaluation，不以整个查询封装 SingleRegion 作为通用后备。

| 逻辑输入 | 确定性构建 | 不满足条件时 |
|---|---|---|
| 固定 Scan、分区内 Filter/Project | Source→PartitionLocal，保留模板表达式及值映射 | 来源或表达式桥接缺失明确拒绝，不生成业务 SQL 回退 |
| 普通 Inner 比较 Join | 按优化树条件顺序选择首个直接、同类型域、受支持的等值键，完整条件含 residual 保留；两侧 HashExchange(N)→HashPartitionedJoin | 无合法键或非 Inner 作为未恢复能力；不自动 Broadcast、不丢 residual、不隐式改为 Gather Join |
| 普通 complete GROUP BY | 选择首个具备 Hash 合同的直接分组值，HashExchange(N)→CompleteAggregate；其余分组键保留在模板 | 分组形状/类型未接通则拒绝，不临时猜测 partial 状态 |
| 全局无分组聚合 | 合格时 Partial→Gather 状态→Final；合法单生产分区可用 CompleteAggregate，空输入由 DuckDB 执行 | 完整后备遵循 [Stage 生成前的单任务检查](#stage-生成前的单任务检查)，缺失公共类型或模板时拒绝 |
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

有限需求下，若 CROSS JOIN 确定会被读取，且两侧均由无分组聚合、投影、非相关物化 CTE 的输出或这些已证明分支的乘积构成，则两侧各恰好产一行。此时请求正数前缀等价于完整消费两侧，可以沿原分布式规划分别完成聚合，再组合结果。推导出的完整需求携带有限控制来源，保留分支内可跳过的 JOIN 输入和内层 LIMIT 的求值保护。共享生产者若另有一个独立的无限制完整读者，按该读者的完整需求规划。零需求、可能跳过或为空的分支，以及含易变表达式或副作用的子树仍保留原需求。行数证明来自算子语义。固定 DuckDB v2.0.0 的 `JoinBranches` 也通过 CROSS JOIN 合并无分组聚合，`distinct_aggregate_rewrite.test` 覆盖空输入上的聚合与去重。

已确定完整消费的内等值 Hash Join 若两侧经无异常、无易变的投影或过滤读取同一个非相关物化 CTE，至少 build 侧会完整读取该 CTE，build 侧的选择不影响共享生产者的完整需求。分支本身仍按原需求分析，其中的表达式与匹配后的检查原样保留。固定 DuckDB v2.0.0 的 `PhysicalJoin::BuildJoinPipelines` 在探测前完成 build，`PhysicalCTE::ShouldUseBufferedConsumer` 区分完整读取和可提前结束的消费者。有限或可能未启动的 JOIN、含切片或可失败表达式的读者继续沿原需求规则。

## 必要准备与计算交接

### 必要的表达式键物化

固定 DuckDB 关系优化及多规格窗口拆分完成后，原生桥接统一检查 Aggregate groups、Order/TopN orders、Distinct targets/selection order，以及 Window partition/order。已有直接列引用保留；其余所需表达式在紧邻该消费者的输入 Projection 中成为 owned 列，消费者改用直接绑定。此步骤属于必要的物理构造，不由自有优化器开关控制，不穿越 Filter/Limit 或关系域，不恢复已被 DuckDB 删除的表达式，也不做通用表达式去重。

投影保留原输入并追加内部键，消费者之后以 Projection 恢复原输出绑定、列序和宽度；父节点用 BindingReplacementGraph/ColumnBindingRewrite 更新，公共 ResultContract 不暴露新增列。Window 同规格函数按表达式对应同一组已计算键，保留分区列表的排列和重复 occurrence，不要求列表长度相同；易变 Window/Distinct 计算键明确拒绝，因为原生排序、partition hash 和 RANGE collection 的求值次数不能由单次共享推断。RANGE 端点中的相同 ORDER 操作数同步替换为键列，原始边界运算、offset、方向和类型校验保留；不将帧端点整体提前求值。

本构造仅处理现有普通消费者和原生 codec 已准入表达式。相关引用、未登记函数/中间类型，以及 GroupingSets/闭合区域专用来源和状态路径的限制继续保留；不代表任意表达式或复杂类型均已支持。

本地验证覆盖四类计算键消费者的完整编码及缺失绑定/越界键反例、公开输出宽度、计算 RANGE 边界和等价重复分区列表。真实 PG/双 Worker `physical-expression-keys` 的 11 个场景通过；受影响的 `physical-operators-first-batch` 23 个及 `physical-order-demand` 15 个场景通过（包含已有预期错误）。未运行上游测试、全库回归或易变键的实际执行验收。

### PP 输入合同与 Stage 读取方式

普通 QueryExecution 的 PP 准入与原生 Shuffle RDD 后端共用 Exchange 布局判定。Hash 接受 1–4096 个桶和确定性的直接列键。无键 RoundRobin 要求 2–4096 个分区，允许提供 advisory size，且 origin 为 `REBALANCE_PARTITIONS_BY_NONE`。直接绑定后端的 AQE 路径也执行这份判定。后端在获得实际父 RDD 后校验 Hash 的列绑定及类型、RoundRobin 的实际存储列，以及 Range 的采样绑定。

PP 定义消费域和分布要求，prepare 满足必要布局，RDD 派生并校验精确分区域。普通计算节点的 Stage 逐端口调用 `PartitionedPhysicalPlan::reads`，按其已声明的父逻辑分区取已选生产坐标；不再自行按 Broadcast Join 或 Range Route 的角色推断 partition 0/同号分区。`replicated_input` 仍要求唯一完整 Broadcast 域，普通同域读取保留生产输出的 Narrow/Shuffle/Gather 种类和 Exchange 身份。UnionAll 的拼域和同号分区路径都消费这份读取映射。拼域为各分支 occurrence 编译规范化片段，同号分区将缺失分支绑定为类型化空输入。Range writer 布局仍有专用展开。

Broadcast probe 的 PP 要求保持 Any，RDD 输出域精确沿用 probe；Stage 不额外限制为 Narrow。执行合同接受原有 Narrow、Shuffle 和 Gather 读取；若 probe 本身来自逻辑单分区 Broadcast，只允许一个完整消费者，不能把 probe 当 build 重复到多个任务。原有完整块覆盖、重复块拒绝、Exchange 身份/种类和 Shuffle 桶唯一归属校验继续生效；不更改 Worker 协议、布局选择、AQE 或恢复状态。

已知独立限制：显式 BroadcastRight 仍固定选择优化后逻辑 Join 的右侧。DuckDB 关系优化可能将 Left Join 调成 Right Join，导致固定 build 侧不能保留未匹配行而被拒绝；该设计保留这项安全拒绝，不修改原生优化配置或自动选择 build 侧。它与 probe 读取方式无关，归入后续显式策略与 Join 方向接线。

合同验证覆盖直接接在 Broadcast probe 前的 Hash/Gather/Broadcast Exchange：RDD 域不变、build 固定完整域、Stage 读取方式保持所选合同，缺块/重复块/错误 Exchange 读取种类均拒绝。历史双 Worker 对照与 SQL 场景记录仅适用于当时的规划入口。

追加的旧 `typed_execution` 测试未通过：停在旧 Dataset/RDD 自动 Exchange 复用断言，未完成整项验证；其所检验的自动复用路径未在该设计修改，不为通过该断言恢复优化。未运行全库或上游测试，未外推任意 SQL/布局组合或恢复行为。

### 物理规格与原生片段的一致性

[生产编码入口](../../../modules/query/integration/src/native_rdd_execution_encode.cpp)核对请求的计划身份、会话、计算种类和所选节点与对应编码记录一致。区域选择先固定输入域和计算边界，随后由 [compile_fragment](../../../modules/query/lowering/physical/src/physical_fragment.cpp) 核对编码结果的输出 Schema、来源端口与阶段专用合同。不能组合或合同不一致时在编译期拒绝，不交付部分执行计划。详见[接口与调用顺序](#52-接口与调用顺序)。

重绑可以改变生产者坐标和物理槽位，必须保留字段身份、类型、可空性、比较语义和输入顺序要求。Sort 和 Window 仍须保持排序方向、NULL 顺序和分区范围，Window 还须保持帧与排除条件。Limit 要保留数量、偏移和作用阶段。Join 的键、谓词、NULL 匹配和两侧角色，聚合的分组键、阶段和状态签名，子查询的关联与基数约束，以及 Range 的边界身份均由[相应算子合同](operators.md)约束。区域组合不得改变求值次数或共享输入的读取范围。

旧物理流水线曾使用会话内的节点快照表检查重绑与规格替换。该实现及其专用测试已移除，历史结果不能作为现行编译链的验证证据。

### 公共结果边界：可空性与名称对齐

`ResultContract.columns` 是公开描述视图，生产节点的 ValueId、type、comparison、role 和内部 nullable 证明保持不变。公开结果仅可将内部 nullable=false 放宽为 true；反向收窄仍须已有非空证明，不放松普通输入或中间输出的精确匹配。Stage 为选定结果的计算节点及 Union 根统一应用公共名称与 nullable，并设置仅存在于内部 lowering 的 `FragmentRequest.public_result` 标记；encoder 只在这个标记下接受该安全拓宽，类型和字段 ID 仍严格匹配。Gateway 的完整 descriptor equality 保留，没有通过忽略 nullable 绕过错误。公共结果现可按显式 SlotBinding 选列/重排，重复公共标签尚未开放。

来源证据为固定 PostgreSQL 17.4 `execTuples.c::ExecTypeFromTLInternal` 与 `tupdesc.c::TupleDescInitEntry`（表达式结果描述保守初始化 attnotnull=false）、`printtup.c` 的 RowDescription，以及固定 DuckDB v2.0.0 `count.cpp` 的 COUNT/COUNT_STAR BIGINT 非空结果和 `test/sql/aggregate/aggregates/test_count.test`。PG 还核对了 `src/test/regress/sql/aggregates.sql` 的 COUNT/分组场景。保留差异是 Lemo 显式区分公开视图与分布式内部证明，不改变两引擎的计算或引入新类型；未运行上游测试。

闭合原生区域中的 COUNT/COUNT_STAR 也保留其非空证明：按原生列绑定穿过直接投影和 Filter/Limit/Order/TopN，不凭公共 Schema 收窄，也不跨越可能补 NULL 的 Join 或任意计算表达式。此适配另核对固定 DuckDB v2.0.0 的 `propagate_projection.cpp`、`propagate_columnref.cpp` 与 `test_count_star.test`；只传递已知 COUNT 语义，不复制统计优化器或改变聚合执行。

### 显式列槽映射的实现边界

`FragmentInput` 分开保存完整生产者 `source_columns/schema` 与消费者 `columns/bindings`。读取 Parquet 时仍按完整文件 Schema 精确校验，再用 SlotBinding 的 source→target 选择和排列列；不会把消费者子集当成实际文件。原生区域按冻结 ValueId/原输入槽重绑，并恢复透传算子的冻结输出槽序，避免 TopN/Limit/Window 等跟随新输入列序改变字段含义；局部 Projection 可以省略未引用的输入，仍被计算引用或隐式输出选择需要的字段不得删除；闭合区域仍要求其冻结代理所需列齐全。排序在完整来源上以限定列引用构造，避免重排后的目标别名误绑定源排序键。Hash/TopN 资格键继续使用生产者位置，不误用消费者 target ordinal。

公共 `result_bindings` 在原有计算（包括 Sort/TopN）之后由显式原生投影实现列子集/重排，然后应用 P0 的公开名称与安全 nullable 视图。内部计算和完整谓词不被省略。普通 Exchange 会按已选输入映射和输出值序编码；写桶键按输出 ValueId 重新定位，不复用生产者 ordinal。Union 的 BranchProjection 阶段按每个分支的完整源 Schema/SlotBinding 投影到 Union 声明 Schema，Concatenate 阶段只读取规范化后的中间输出并保留单个终端结果 Stage；两阶段在编译期 FragmentRequest/trace 显式标记。分支输入不伪装成已投影文件，不拓宽原来源 Schema；安全 nullable 拓宽只发生在 adapter 输出。不同列宽、重排和列子集不再要求共用一个源形状，同 producer 的重复 occurrence 保留独立 adapter 与 read_group。这是分支映射的语义合同；当前[Union 窄链组合](#窄依赖与-mapreduce-执行区域)可在独占且可证明的路径消除分支复制物化，不能证明的分支保留原实现。Range 的直接布局复用不能通过改 metadata 伪装列投影/重排，其输入证明仍受既有恒等限制；没有放松 Range/TopN 的资格核对。重复公共标签和自动最小列裁剪仍属后续合同；排序相关中间字段存活见[字段需求与顺序](#内部字段需求与顺序传递)。

依据固定 DuckDB v2.0.0 `ColumnBindingRewrite::ApplyToChild`、严格 projection-map 重绑与 `Planner::VerifyPlan`：只重写当前父子边界；不全局改写新后代。阅读 `projection_pullup_projection_map.test`、`common_subplan_projection_map.test`，并核对本项目 `source_key`/TopN/Range 的来源位置证明。未运行上游测试，不宣称迁移了上游列裁剪优化。

### 内部字段需求与顺序传递

构造阶段在多窗口拆分之后保存根公开 bindings，再按已有 LP 的字段需求和完整 SQL 顺序处理树；这属于必须满足的结构构造，不是自有优化规则。Project 只为尚未输出的排序键追加已计算值的直接引用；Filter/Order 按 binding 保持原 projection-map 选择，再追加仍需的键。既有公开槽序保持为前缀，原字段 ValueId/role 不因“隐藏”而改变，不复制原排序表达式或改变其求值次数。Limit 消费完整顺序，不能在中间裁键后只按可见前缀排序。

Join、Aggregate、Window、Set、Distinct 等关系域停止继承输入顺序；新增边界投影按原输入 binding 序恢复列，保留内部 Sort/Limit 已确定的行集合，不把内部列变成去重/集合比较字段。物化 CTE producer 同样在边界恢复其原公开签名，SharedRead 不继承生产文件顺序；CTE continuation 可以保留自己的输出顺序。边界投影明确停止顺序需求，不能随后又把刚裁掉的键补回。父子引用和 projection map 通过固定 DuckDB 的 ColumnBindingRewrite 重绑，不能按变化前的 ordinal 猜测。

`LocalRegionSpec.input_order` 适用于单个 Project 或 Filter：输出保留全部键和值证明，derive 显式输出顺序；`partitioned_order` 明确选择逐分区有序消费，输入要求为 Any 分布加完整局部排序键，保留按实际输出 ValueId 重映射的原分区布局。未选择该标志的有序程序仍要求 Single。没有该要求的普通 Local 不宣称有序；已有完整 Hash 元组可在独立开关控制下沿 Filter/直接列 Project 和合法保留侧 Hash Join 传播以省略已满足要求的 Exchange，见[分区利用合同](../../reference/optimizer-framework.md#已有单键-hash-分区利用)。每个物化消费者仍通过 FragmentInput.ordering 重建所需排序，不把 Single 或 Parquet 行序当作自动证明。根 ResultContract 的完整顺序可以引用内部列，公开列通过保存的根 bindings 映射到扩展输出，编码最后才移除内部列；替代了原先只允许终端 Project 的 opaque 顺序特例。

固定源码证据：DuckDB v2.0.0 的 column_lifetime_analyzer.cpp、plan_select_node.cpp、logical_filter.cpp、logical_order.cpp、column_binding_replacer.cpp，以及 test_order_by.test、projection_pullup_projection_map.test；另核对 PhysicalProjection/PhysicalFilter 的逐批投影和选择行为。Spark v4.0.1 官方 [ProjectExec/FilterExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala)、[AliasAwareQueryOutputOrdering](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/AliasAwareOutputExpression.scala)、[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 及 PlannerSuite 的顺序前缀/缺排序测试。采用其显式需求、别名重绑及必要 Sort 约束；Lemo 额外保留完整隐藏键直到正确消费边界，而不是把可见前缀冒充完整语义顺序。不引入 Spark JVM、优化规则或文件行序假设，未运行上游测试。

### 窗口编译边界

不同分区规格不能共用未证明的桶域。桥接按原生 PartitionsAreEquivalent 分组，以新 table index 连接窗口节点并恢复原输出槽次序，再重写父绑定；切分边界须满足内部类型的无损交接条件，不能提前移动最终 CAST 或开放公共 HUGEINT。窗口聚合 transition 也可能报错，不能只从子标量 CanThrow 推断整个窗口可提前求值；共享生产者与有限消费仍遵守原求值域合同。

节点内分区、排序、frame 和 spill 由 DuckDB 执行，不在交换边界传递自制窗口状态。当前规划实例对 TOP_N_WINDOW_ELIMINATION、WINDOW_SELF_JOIN 的配置及准入归[优化器开关合同](../../reference/optimizer-framework.md#可选优化的独立开关)，不能由旧工作项推导额外支持范围。帧/取值/有类型 RANGE 语义归[窗口语义参考](../../reference/sql-semantics.md#窗口帧取值与绑定依据)，局部排名候选的资格、Partial/Final 和 AQE 边界归[WindowGroupLimit](../../reference/optimizer-framework.md#windowgrouplimit-的候选裁剪合同)。

## 求值、行域与校验

### Stage 生成前的单任务检查

SQL 编译在物理属性准备之后、分区与 Stage 生成之前检查具体节点及封闭区域的原生计算体。普通 `SingleJoin`、缺少 Hash 分区合同的 DISTINCT、DISTINCT ON、INTERSECT/EXCEPT 和有分区键的 Window 均报 `physical_capability_unavailable`。同一检查拒绝在单任务封闭域中处理非标量输入的普通 Join、GROUP BY、DISTINCT、INTERSECT/EXCEPT 或有分区键的 Window。完整原生域才能保留窄 CAST 的求值顺序时，若该域包含上述计算，查询在规划阶段被拒绝。已消去的表达式（例如 `LIMIT 0`）仍无需执行。

空输入、全局归约收尾、结果收集以及范围边界、排名和 OFFSET 的控制状态可以使用单任务。Gather 也用于已有广播合同。Hash 路由合同只需生成一个物理桶时仍可执行，因此校验不读取 Task 数及计划文本。

分区推导后，SQL 编译检查原生 GroupingSets 后备节点的直接 Gather 输入、受支持的单输入上游链中的原始行 Gather，以及直接上游闭合窗口前对多分区源数据的 Gather。该检查独立于可选展开规则，具体边界见[分布式 GroupingSets](../../reference/optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。 同一分区校验入口还检查有限消费的全局窗口后备。原生规划会话提供消费域及闭合体的语义证据。闭合窗口沿绑定的 CTE 找到实际读取的端口，再由 Prepared PP 和 RDD 核对 Gather、共享 CTE 的生产者和实际分区。两类证据共同确定是否在 Stage 生成前拒绝，见[有限消费窗口的物理校验](windows.md#有限消费窗口的物理校验)。

普通全局算子和闭合窗口共用源分区证明。物化 CTE 的 `SharedRead` 和 `SharedBoundary` 沿原生产分区转发，校验可穿过它们追溯 Gather 和源输入。局部候选、聚合及其他改变输入行域的算子不提供原始行证明。

完整全局 Sort 复用同一分区校验入口。对于扫描、局部计算、共享 CTE 和 UNION ALL 组成的原始行输入，若在已识别的单输入链中发现 Gather 正把多个实际生产分区集中到一个完整排序域，Stage 生成前报能力错误。目标桶数为 1 本身不证明源是单分区。实际单生产分区仍可排序，Range 的样本 Gather 继续服务于边界计算。

全局 `TopN(GlobalFinal)` 也复用此来源和实际分区证明。只在已识别的 Gather 会集中多分区源记录时拒绝，局部 `N+offset` 候选仍在各分区生产并在全局阶段汇总。本地排序、最终 offset 和载荷求值位置沿既有合同执行。固定 Spark v4.0.1 的 [TakeOrderedAndProjectExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 与 Doris 3.0.3-rc01 的 [LogicalTopNToPhysicalTopN](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/LogicalTopNToPhysicalTopN.java) 区分分区内候选和全局选择，Doris 也提供直接 Gather 候选。此处的拒绝是 Lemo 的后备准入策略。

普通无分区键的 `Window` 复用同一分区校验。分布式分解未被选择时，已证明的多生产分区原始行 Gather 在 Stage 前报能力错误。来源证明包括 Hash Join、Broadcast Join 和 `PartitionedNestedLoopJoin` 的逐行输出，按 RDD 推导的实际生产分区判断。真实单生产分区可执行完整窗口，Range 路径的采样和控制状态按原合同汇总。完整消费的动态 NTILE 是当前 Spark 入口的限定例外，有限消费者仍受[动态 NTILE 的实际 Gather 检查](windows.md#有限消费窗口的物理校验)。

无分组键的 `CompleteAggregate` 复用同一分区校验。沿已识别的输入链证明 Gather 将多个实际生产分区的源记录或 Hash Join 的逐行输出送入完整聚合时，Stage 生成前报能力错误。Hash Join 的分区数取自 RDD 推导结果。关闭 `state_aggregates` 仍停止显式状态拆分，命中此门禁的查询返回能力错误。真实单生产分区、空输入及 `FinalAggregate` 的部分状态汇总按原合同执行。此校验使用现有物理节点、分区及载荷证明。

固定 Spark v4.0.1 的 [AggUtils.planAggregateWithoutDistinct](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala#L126) 和 Doris 3.0.3-rc01 的 [AggregateStrategies.twoPhaseAggregateWithoutDistinct](https://github.com/apache/doris/blob/3.0.3-rc01/fe/fe-core/src/main/java/org/apache/doris/nereids/rules/implementation/AggregateStrategies.java#L1250) 分别以局部聚合缓冲区供最终聚合消费。Lemo 保留现有 DuckDB 状态生成和合并，此处新增的是完整输入后备的准入检查。另核对 Spark [DataFrameAggregateSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/DataFrameAggregateSuite.scala#L870) 的空输入 COUNT 断言，未运行上游测试。

无论状态拆分开关如何，`global_aggregate_finalize` 的闭合后备都执行此校验。原生会话沿区域实际消费的无分组聚合链、绑定 CTE 与投影／过滤追踪输入代理。标量 CROSS JOIN 的两支分别解析各自的 CTE 作用域，可追溯到同一共享生产者。通过冻结的映射定位 Prepared PP 上实际读取的端口。链可以包含未展开的空分组集合；检查的是内层聚合实际读取的记录。已证明该端口经 Gather 读取多个实际生产分区的源记录或受支持的 JOIN 逐行输出时，Stage 生成前拒绝。此处按 RDD 推导读取 Hash Join、Broadcast Join 和 `PartitionedNestedLoopJoin` 的输出分区。Broadcast Join 继承 Probe 侧的分区，`PartitionedNestedLoopJoin` 的分区来自流式侧或两侧分区配对。通过独立计划完成的局部归约、状态合并与真实单生产分区仍按各自合同处理。

仍需核查的完整输入路径包括其他上游已变成 Single 的 GroupingSets 后备、超出原始行来源证明的普通全局 Window 及其他闭合窗口、超出上述来源证明的全局 Sort，以及其他全局聚合闭合区域和超出上述来源证明的输入。它们可能消费原始记录，不能仅凭其输出形状归为全局收尾。封闭域的标量豁免当前只依赖显式标量算子和常量 Limit，不沿 CTE 或物理输入代理追踪基数。

<a id="topn-offset-amplification"></a>
#### 大 OFFSET 候选规模

分类：算法候选规模的条件风险；状态：真实计算交接下已补证，替代执行图待决策（L3，接收人待分配，未派单）。主 owner 为本节。此项未关闭，未修改生产选型、默认值或执行算法。

每分区最多保留 `N + offset` 行再 Gather；足够大的 P 个输入分区可产生 `P × (N + offset)` 候选，受实际输入行数上限约束。全局 OFFSET 只能应用一次，不能直接把局部保留缩成N或让各分区先跳offset。例如3个分区按 `id % 3` 分布全局0..2999，各自先跳100行会从id=300附近开始，无法得到全局 OFFSET 100 要求的100..104。现有行为符合两阶段TopN合同，不将候选放大直接列为错算。

纯 `OFFSET` 沿固定 Spark 4.0.1 `SpecialLimits` 和 `BasicOperators` 的完整输入域应用一次偏移。PG E2E 核对无序多分区输入的实际 Gather 和单结果任务、排序分页的完整顺序以及无排序分页的合法行袋与基数。`LIMIT + OFFSET` 另核对实际候选阶段的分区数和上界。

`topn_offset_cost` 固定3000行、BIGINT唯一排序键和128字符payload，在两个同进程真实 WorkerServer、真实编译/Stage/Shuffle/结果交接上运行。输入分区为1/3/6，LIMIT固定5，OFFSET为0/100/1000/4000/10000，分别检查 DistributedTopN 开关两路，共30种条件。已证明汇集多分区源行的后备检查规划拒绝；可执行的结果对照固定DuckDB直接查询，并用独立的ID顺序及切片算术检查offset只应用一次。启用且选中局部TopN的条件要求候选数等于各输入分区的 `min(分区行数,N+offset)` 之和；可执行且未产生局部候选的条件标为 NA。

在3分区、OFFSET为0/100/1000时，选中候选实际为15/315/3000行，而最终都返回5行；对应 `stored_bytes` 约3.4/16.9/136.9KB。6分区的候选为30/630/3000行。OFFSET 4000超过输入总数时返回0行，局部TopN仍可物化全部3000行。此处字节是选中候选编码大小，不是网络传输总量、磁盘峰值或最终端内存；同Worker借读、压缩和元信息开销仍各自存在。数据生成、编译、注册宿主构造及参考查询/结果校验不在记录的execute耗时内；各条件只执行一次，不用墙钟样本推导稳定性能或SQL回退。未测试真实深分页业务规模、跨进程/物理多机或最终端资源峰值。

实际读取 Spark **v4.0.1** `limit.scala::TakeOrderedAndProjectExec.doExecute/executeCollect`：局部takeOrdered、SinglePartition汇集、最终takeOrdered后丢弃offset；Spark的limit在该节点已包含offset，本项目显式相加。读取 `TakeOrderedAndProjectSuite` 的空输入、多分区、投影及非确定投影比较。固定 DuckDB **v2.0.0** 的 `topn_optimizer.cpp::TopN::CanOptimize`、`physical_top_n.cpp::TopNHeap` 构造/Combine，以及 `test_top_n.test`、`test_top_n_nulls_first.test` 的OFFSET与越界/NULL排序：堆容量包含limit+offset，较大slice可由固定内核选择全排序。这些是当前候选策略的依据，不证明其在所有深分页负载下最优；未执行上游套件。

最小优化候选（尚未批准或实现）：仅对已支持全局Range排序及常量LIMIT/OFFSET的计划，先作为显式对照复用 RangeSort 与既有 Count/Prefix/Apply 分区前缀切片，再接有界LIMIT，使最终Gather不必消费每个分区的完整深offset前缀；不引入新的本地计算内核或逐行编码。关闭DistributedTopN不等于已支持此替代方案。该候选会增加排序/元信息阶段和可能的全量Range Shuffle，未证明总成本更低，必须保留全局顺序、完整输入域、取消/失败重算及开关关闭时的合法路径。

下一步需先确认是否开展上述替代执行图的对照实现，以及实际深分页规模与希望降低的资源边界，再讨论准入策略；不能依据3000行样本制定默认阈值，也不能使用估计行数跳过语义要求的数据。没有新业务证据或明确实施授权时，不重复自动选取本项。项目现有 `pg_distributed_topn`、`native_physical_ordering` 和codec/Task伪造拒绝测试保留；本次补证不代替完整排序/失败边界验证。

### 求值需求与物化边界

**物化边界必须具备求值安全证明。** 当前节点/输入/行袋/排序/计算规格校验，不能证明表达式在原有需求范围和次数内执行。这是区域切分与物化策略的机制缺口；不足以推出需要重写 LP→PP→RDD→Stage/Task→Worker 架构。普通纯且不会失败的计算完整物化通常只增加成本；完整排序/TopN 的候选键本来就可能要求全域，不能把所有额外读取称为语义错误。

有限 TopN 下的独立结果投影在最终选行后求值。必要 LP 准备按排序表达式引用的确切 ColumnBinding 区分早期键和后期载荷：键依赖的投影表达式仅在下层计算一次，其余投影保留原绑定并提升到 TopN 上方；别名链按原绑定穿透；需要保留计算键时，原始输入列通过显式恒等投影传递。易变投影保留原求值位置，未闭合相关/子查询不借此跨界。关闭内核 top-n 时，固定 Limit 与 Order 采用同一键/载荷分离，并依 DuckDB LimitPushdown 的恒等绑定合同穿过非易变投影。该处理不依赖 distributed-topn 开关，不将 CASE 或 SQL 文本作为规则；被选中的错误和排序键错误继续由 DuckDB 报出。其他有限消费者与通用逐列条件需求仍不据此宣布闭合。

源码依据：实际读取固定 Spark v4.0.1 `limit.scala::TakeOrderedAndProjectExec.doExecute` 的最终 takeOrdered、drop(offset)、UnsafeProjection 顺序及 `TakeOrderedAndProjectSuite` SPARK-47104 非确定投影测试；固定 DuckDB v2.0.0 `topn_optimizer.cpp::TopN::Optimize` 保留上层投影的重建，`limit_pushdown.cpp` 及 `test/optimizer/limit_pushdown.test` 的静态切片转置与易变/offset 守卫，以及 `create_sort_key.cpp` INT128/UINT128 模板分派和 `test/sql/function/blob/create_sort_key.test` 的方向/NULL 顺序测试。采用选行与载荷分离、原生整数排序，保留 Lemo 的显式绑定、物化输入和 codec 身份校验；不修改 DuckDB 算子或导入 JVM。上游测试未运行，完整排序 spill/恢复未重新审计。

现有 `ConsumptionDomain::Complete` 表示分布式输入域覆盖，`independent_evaluation` 表示无源闭合体只展开一个 seed，`SharedSpec.complete_production` 表示完整发布承诺。三者不能替代表达式求值需求，也不能把公开结果行数当成实际函数调用次数。

#### 待明确的求值需求（目标）

列级需求、条件分支可达性、精确易变函数调用次数，以及共享 producer 的完成/退订政策仍需进一步设计。切分必须证明完整生产与原生消费需求等价；不能仅凭输出行数、Schema 或顺序相同证明求值等价。未经证明的范围保持必要原生区域或明确拒绝。

固定 DuckDB v2.0.0 `physical_streaming_limit.cpp::Execute` 到达需求后返回 FINISHED；`physical_projection.cpp::Execute` 只计算收到的 chunk，`physical_filter.cpp::ExecuteInternal` 对收到的 chunk 做选择。`plan_limit.cpp` 的实现选择说明不能从 SQL 文本假定所有 Limit 都走同一路径。实际读取 `limit_exceeds_child_cardinality.test`、`case_short_circuit.test`、`top_n_limit_zero.test`、`test_volatile_independence.test` 和 `volatile_aggregate.test`：表达式内 CASE 保护、Limit 零域与 volatile 独立性各有原生边界；精确次数的上游测试使用专用计数函数，行数不能代替计数证据。未运行上游测试。

#### 有限需求与共享消费者的实现合同

`native_planning/evaluation_demand.hpp` 在最终 LP 构造之后、PP 构造之前分析输出消费需求：None 仅为合并初值，Prefix 保存直接前缀上界，Unknown 不等于 Complete，Complete 表示该节点输出完整消费；同时保存有限消费来源及读者是否可能未启动。所有 CTE 引用按 cte_index 合并：多个直接前缀取较大值，Unknown 与前缀合并仍为 Unknown，确证完整读者保留 Complete。先分析 continuation（含嵌套 producer），再分析其 producer；不能按第一个读者截断共享输入。前缀只用于证明，不下推成生产行数限制。

Project 传递输出需求；Filter 的有限输出不证明有限输入行数；Union 的部分消费不证明各分支必达；Join 等未证明的关系边标记 Unknown。完整消费的 Aggregate/Order/TopN/Window/Distinct 可要求完整输入；已确定启动的 Aggregate/Order/TopN 即使只需有限输出仍要求完整候选输入，但可能未启动的 Union/Join 分支不能据阻塞算子升级为 Complete。无有限来源的普通 Join Unknown 不自动触发 CTE 闭合。任何内层 Limit 都重新建立前缀需求，故完整 CTE 输出不意味着其内部每个表达式完整求值。以上是输出行域分析，不替代参数、列级或条件表达式的需求证明。区域的公开输出还必须显式投影固定槽顺序，避免内部 Cross Join 重排改变结果列位置。

针对显式 Limit 或物化 CTE 控制范围内、非完整需求下的 CanThrow/IsVolatile 计算，构造前选择最近的控制祖先为必要求值域；CTE producer 的控制祖先包含 owner、producer 和全部本地读者。复用已有原生叶替换机制，提取固定 Source/外部 Shared 叶和经证明可提前完整执行的普通 Join。保留域内危险 Project。源数据仍需在闭合域内执行普通 Join 且没有安全拆法时，规划阶段拒绝；内部原始 Limit、Filter、共享读者仍由固定 DuckDB 执行。采用 `SingleRegion(ClosedEvaluation, evaluation_demand)`，不是构造失败后兜底，也不按 SQL 名称选路。不增加网络流式共享、Task 提前成功、取消转成功、恢复状态或自有优化规则；Stage 正常完成后发布这个有限结果域的完整输出。有限需求域保留 DuckDB 的内部窗口/聚合类型；只有闭合域边界需要传输，边界仅允许公共业务类型或已有无损 NativeValue codec，AggregateState 不作为业务结果输出。不移动原 Limit、Filter 或错误求值位置。

准入要求为已支持的常量/UNSET Limit 或 CTE 根、可传输的边界及域内原生类型证明、非副作用、无内部排序需求且作用域闭合；百分比、动态与 scan-pruned offset 不借此区域放开。未知/相关/递归节点、未闭合依赖、排序或私有类型缺少证明时明确拒绝。GroupingSets/private-state/subquery 专用区域仍使用已有物理合同。`SharedSpec.complete_production` 仍是跨 Stage 完整发布承诺，不能直接改为 false 代表流式早停。ClosedEvaluation family、理由、完整外部输入、单次独立 seed 及冻结计算规格分别校验；任意 family 不可作为单机后备。

若正数 LIMIT 的输入或物化 CTE 的生产子树是含可失败或易变条件的投影／过滤链，并通过过滤器实际读取的输入端口 Gather Hash Join、Broadcast Join 或 `PartitionedNestedLoopJoin` 的多分区逐行结果，Stage 生成前报能力错误。生产子树中的 UNION ALL 按各分支实际读取的代理和端口分别校验，遇到归约算子停止。CTE 仅在闭合体内的读者能证明有限消费时适用，按绑定身份合并需求，完整读者优先于有限读者。分区数取自 RDD 推导的实际 JOIN 输出。真实单生产分区继续由 DuckDB 执行原有 Filter、CTE 和 LIMIT，保留原生的批次求值和转换错误。

PG/Spark 入口按准备后物理节点的身份合并有限和完整读者。仅有有限读者时，可失败 Filter 直接消费多分区 Join，或经窄层和单分区 Shuffle 消费该输入，均按能力错误处理。计划核对实际 RDD 的分区数量。普通 Window 的可失败动态 LEAD/LAG 偏移也沿输入检查 Join 域；LEFT OUTER 场景以逻辑左侧在分布要求引入 Shuffle 前的实际分区为准。Spark 的共享 CTE 重分区和原生 Window 输入合同继续提供生产者和读取形态。这项拒绝是 Lemo 的求值保护。[Spark 4.0.1 CTE 重分区源码](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/ReplaceCTERefWithRepartition.scala)

适用范围仅为上述显式消费控制边界；没有 Limit/CTE 控制祖先的 Unknown（例如普通 Join 两侧的条件可达性）、列级和窗口参数需求、精确 volatile 次数、固定 Source 的存储/解码晚错误仍未统一解决。不得据新增合同宣称全部求值边界已完整。

跨 Stage streaming、消费者退订及共享广播 Exchange 尚需设计调度、发布和退出契约。必要原生求值区域不自动解决存储 I/O、取消/重试或任意副作用语义；这些问题须按各自状态所有者明确机制。

### 零列、空输入与一次求值的行域

零列是列宽属性，不是行数证明。原生桥接在 PP 构造前保留已准入零列 Projection、ExpressionGet、EmptyResult、集合及行保持组合的真实行袋：每个原行对应一个内部常量载体，空输入仍为零行。零列外连接可能把载体 NULL 扩展，故在下游集合/去重比较前重新投影为相同的零元组载体，避免载体值影响行袋。`RowWitness` 不是业务值或行 ID；PP 公开 ResultContract 禁止直接输出它，DummyScan 原有无业务含义槽同样标记此角色。来源仍按固定文件/范围读取，不用空文件或 DummyScan 替代真实来源；无业务列需求时保留 DuckDB 已选行载体，COUNT(*) 不改成 COUNT(载体)。

EmptyResult 保留类型且不产行，空输入全局聚合仍执行原生聚合，不能上拉成空结果。DummyScan 是它所在原生查询作用域的一行 seed。ClosedSubquery 若无外部叶，必须显式声明 `independent_evaluation` 且不得再带外部输入；RDD 只展开逻辑分区 `{0}`，encoder 与冻结区域核对 seed 合同。这个标记只限定闭合体求值一次，不承诺闭合体只返回一行；原始 scalar 多行错误、NULL/EXISTS、内部 DummyScan/VALUES 作用域均保留，不改写成任意 SingleRegion 或通用兜底。

边界：非空的现有文件/片段 Schema 合同保持；公开零列结果仍明确拒绝。一般零列 CTE 元数据、未登记零列 ChunkGet/来源及未准入形态尚未通用化，不据此声称所有零列 LP 都能转换。固定 DuckDB 优化器已为裁成空的普通全局聚合保留 COUNT(*)；本桥接不合成新的聚合优化规则。纯内置无来源 SQL 可能按既有前端策略在 PG 本地执行，不能把它当作分布式 seed 运行证明；VALUES/owned Query 的新链验证另行观察。

`VALUES` 在 Draft PP 冻结行模板与种子模式。需要 seed 的节点声明完整输入，准备层据此保障原行袋的求值范围。优化后 LP 的 EmptyResult 则构造为有类型的 `EmptyNode`，RDD 只生成逻辑分区 `{0}`，EP 编码核对选中节点及冻结区域引用。Spark v4.0.1 也在物理规划区分 LocalRelation、EmptyRelation 与 OneRowRelation，EmptyRelationExec 用空 RDD 保留输出属性。Lemo 通过一个有类型的零行 Task 交接空结果，同时保留一行种子和空输入全局聚合各自的合同。核对了 Spark 传播空关系的测试源码，未运行上游测试。[SparkStrategies](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) · [EmptyRelationExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/EmptyRelationExec.scala) · [PropagateEmptyRelationSuite](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/PropagateEmptyRelationSuite.scala)

### 计划校验的输出域与容量

Master 的生产输出完整性校验按 `(Stage, port)` 缓存输出域总基数，通过 Stage 的 Task 索引取得具体生产 Task 的桶区间；合法性用身份和区间成员关系，完整性用所选坐标去重后的基数与域成员关系共同证明。按桶读取只比较该桶上的生产 Task 域，不构造全部 `Map×Reduce` 坐标集合。显式输入路径仍保存实际输入坐标，以检查重复、漏读、错误来源；共享读取继续沿范围覆盖证明，PartitionPairs 保留配对唯一性与完整性约束。原生 Region 的拆解校验证明沿用相同规则，不改变运行时 Stage、Attempt、AQE 或重试身份。 区域内未发布的 Hash 计算按已绑定输入证明唯一逻辑桶和键布局。分支拼接或配对可以给外层 Task 另编号，只有发布输出的计算才将推导结果与 Task 声明的分区核对。

图容量上限为 400 万条，按原始执行 Stage 持有的 Task、Exchange、输入引用、端口、端口索引和键字段计数。超限时记录 Stage、Task、越线类别、全图分项合计和条目最多的五个 Stage。分项汇总只在超限后计算。融合区域的每个校验节点借用原始 Stage 的 Task 索引，按 Task 的计算变体推导节点成员以及输出域，不保存逐节点的 Task 位置或输出索引。展开后的节点与 Task 配对仍逐一验证。独立的 400 万条扫描上限按节点可能检查的外层 Task 位置数累计，包括变体过滤时跳过的位置。快照/原生模板/传输字节等既有独立保护保持；此条数保护不是 RSS、磁盘或网络预算。Shuffle 运行时的块索引和下载展开另归 Shuffle，不在本次 Master 校验修复内。

依据为 Spark **v3.5.2** `ShuffledRowRDD.scala` 的共享 `ShuffleDependency`、`CoalescedPartitionSpec`/`PartialReducerPartitionSpec`/`PartialMapperPartitionSpec` 范围，以及 `ShufflePartitionsUtilSuite.scala` 的单/多 Shuffle、空分区和合并范围测试；`MapOutputTracker.scala::ShuffleStatus` 将运行期选中 Map 输出状态另行管理。采用共享域/范围原则，Lemo 继续独立验证原生片段的来源与完整覆盖，不迁移 JVM、MapStatus 编码或全部 Spark AQE。未运行上游测试。Q4 的旧制品只规划证据见 `runs/q4-graph-capacity-diagnostic-20261110/report.html`，不作为新制品验收证据。

## 共享定义与执行区域

### 编译期只读共享

执行编译先借用 PP/RDD 构造计算定义及分区绑定，在编码前选择执行 Region，再生成最终 Stage/Task；编译期记录不是可调度 Stage。不整体复制计划/Stage/Task 后再清空成员。窄依赖 Region 按同一原始图内的计算 occurrence、variant、原分片配方与完整端口/node/nodes/external/read-group映射识别，在第一次出现时构造编码；同形Task仅建立各自输入、分区和输出绑定。仍保留编码内容等价去重、原生编译请求/返回核验及最终展开图的完整校验，不以地址、Task ID、SQL或相同Stage ID跨修订复用。可变DuckDB逻辑树在输入/投影/列绑定改写前保留独立副本。本次编码独占的一次性 `TaskProgram` 在序列化时移动交接逻辑树，不再为保留一个不会复用的中间对象创建连接、注册来源并调用 `LogicalOperator::Copy`；冻结区域模板仍在改写前复制，编码连接的来源注册、原生序列化、请求/返回和最终计划校验保持。固定 DuckDB 2.0.0 的 `src/planner/logical_operator.cpp::Copy` 及 `test/api/test_plan_serialization.cpp` 显示深拷贝通过原生序列化/反序列化建立独立树；此处仅省去独占临时树的不必要保留，不改变其复制或编解码语义。对象交接与上游依据见[共享边界](../../work-items/execution-object-sharing.md)。

### 窄依赖与 Map/Reduce 执行区域

普通窄依赖不是 Stage 或文件边界。分布式节点与字段/输入域合同继续保留；Stage 展开应沿同分区或已认证有序多父窄依赖组成一个 Map/Reduce 原生区域，仅在真正 Exchange 及结果交付边界发布输出。当前跨 Task 共享发布的遗留限制见下文。广播 build 独立准备，probe 上的连续 Source/Filter/Project/广播 Join 留在同一任务中。排序/聚合的节点内阻塞与 spill 由 DuckDB 处理，不据此逐算子建立分布式文件交接。

Stage 生成采用 Spark v4.0.1 的 NarrowDependency 连续执行、ShuffleDependency 划 Stage 原则。master 先保留逐节点冻结计算与 RDD 分区映射作为编译期合同记录，沿普通依赖收集执行区域，再生成可调度的 Stage/Task；编译期记录不发布输出、不拥有 Attempt，也不成为运行时第二份输出账本。Exchange 生产侧计算直接接既定 writer，读取侧成为下一区域的外部输入；SharedBoundary 不自动形成发布边界：全部窄依赖消费能汇入同一个最终 Task、每个生产分区唯一对应该 Task 时，保留一次原生 CTE 生产与独立读取。相同生产分区到多个消费者的唯一窄依赖映射，可合并为一次原生共享生产与多个实际 Shuffle sink；各端口独立保存 Schema、布局和桶域，整个 Attempt 共同提交、失败、取消及重试。合并必须保持 DAG 无环及原始并行分区数。跨 Exchange 仍沿用 Shuffle 发布；不能满足分区映射或存在全局屏障回流的分支不强行融合，尤其 Range 须保留同一数据供屏障后路由重放。多输出恢复约束见[共享计算合同](../../work-items/native-task-multi-output.md)。Sort、Limit、Join、Aggregate 的本地阻塞不单独形成 Stage。

当多个 Hash 写入端合并到同一执行 Stage 时，原生 RDD 编译按实际 Shuffle 与 Broadcast 的 Exchange ID 逐项核销，另计结果和全局排名边界。每个 Shuffle 仍须独占一个输出端口。计划校验先验证区域内部各计算，再按整个 Stage 的所有输入确定拓扑顺序，包含仅供非首端口使用的上游。完整校验和复用既有校验证据的路径采用相同顺序。对应 Spark 4.0.1 的 [DAGScheduler.getOrCreateShuffleMapStage](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)，Lemo 保留各 Shuffle 的身份和来源，允许多个写入端共用物理任务。[固定输入广播复用](../../reference/spark-plan.md#fixed-broadcast-reuse)给出探测端的匹配条件。

普通 SELECT 在 AQE 关闭时，Range 采样准备与最终 lowering 可在同一查询内复用已编译的普通原生计算定义。复用要求实际 RDD 根、每个输入边界及其所有者、输入角色和输入输出 Schema 一致；缓存只在准备期间写入，在最终 lowering 结束后释放，无缓存回退会清空记录。命中后仍按最终 Job 的输出布局、区域组成、分区和端口绑定生成并验证执行图。Range 边界、准备结果、Stage/Task 状态及运行时输出仍由原所有者处理。依据为 Spark 4.0.1 固定提交的 [ShuffleExchangeExec.inputRDD / shuffleDependency](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala#L193) 和 [ExchangeSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala#L142)；Lemo 在实际 RDD 身份之外核对原生编译输入，复用固定计算载荷。

普通 SELECT 在 AQE 开启时，同一准备服务中的 Shuffle、Broadcast 和 Range 采样 Job 共享受检的普通 Region 编译产物，最终 lowering 只读该索引。匹配继续要求实际 RDD 根、选择范围是否存在、各输入边界、所有者、角色及 Schema 一致，输出布局由每次 lowering 重新核验。未命中时正常编译。索引最多 512 项，布局由准备服务的 planning heap 追踪，服务重建后不沿用旧索引。每个 Job 仍独立构造及校验 Stage、端口、分区与依赖，物化和恢复仍由原流程管理。遥测用 `prepared_exchange_compilation_reuse` 记录各次 lowering 的命中数。

连续区域生成是必经步骤，旧 `--narrow-pipeline` 开关与可选两两组合器已经删除。区域收集不读取广播阈值或重选物理算子；已有 Hash 分区利用、自动广播及 Exchange 复用仍分别由原开关控制。普通 Union 按分支分区域生成 Task 变体；含共享引用且窄依赖父分区 ID 有完整包含域的分支，在对应分区内组成原生 Union/CTE，避免因分支重编号另写普通中间文件。两种路径均保留 occurrence 和袋次数，逐端口保留独立来源，不把该配对当成 Hash/排序保证，也对缺失分支显式提供带类型空输入，不对无法证明包含关系的域强行配对。证明与源码依据见[共享 Union](../../work-items/native-task-multi-output.md#共享-union-的非-shuffle-文件复现与闭合)。多输入区域在单个 Task 中同时绑定其全部输入。范围排序的实际路由/边界合同继续由既有校验负责；不能用编码能力不足或片段大小超限无声增加文件边界。

master 编译先保留受检叶计算引用和只读区域图，窄依赖及多输出组装完成后，才为最终区域变体生成封套；不为随后被展开替换的中间区域生成 wire payload。叶编码、融合准入和最终区域完整校验保持，单叶沿原片段路径。详细范围与依据见[执行对象共享记录](../../work-items/execution-object-sharing.md#最终区域封套的延迟生成)。

生产读路径的物化 CTE 由 Catalyst 按定义身份建立[共享与分区边界](../../reference/planning-kernel.md#bound-materialized-cte-lp)。以下说明 DuckDB 绑定计划与 Draft PP 之间的映射。

在该映射中，物化 CTE 的 LP 定义和引用由绑定后的 table index 关联。Draft PP 为每个生产者建立唯一 `SharedBoundary`，每处引用建立 `SharedRead`，以独立 occurrence 和输出值身份重绑列。PP 校验生产者引用及 occurrence 唯一性。Prepared PP 只传递槽位绑定能证明的分布，物化读取不继承扫描顺序。RDD 为各引用建立同分区窄依赖。EP 根据读取映射判断生产者能否留在同一执行区域，跨分布式边界时沿现有发布合同交接。Spark v4.0.1 在逻辑优化末尾按 CTE ID 绑定引用，并用 Repartition 提供物理复用边界，逐引用重绑输出。其测试直接检查物理计划中的 ReusedExchangeExec。Lemo 对应保留生产者身份、各次引用的绑定和物理复用边界，分区内共享继续由 DuckDB 原生 CTE 承接。未运行上游测试。[SparkOptimizer](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkOptimizer.scala) · [ReplaceCTERefWithRepartition](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/ReplaceCTERefWithRepartition.scala) · [CTEInlineSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/CTEInlineSuite.scala)

区域构造统一使用受检计算工厂 `make_native_region_base`。AQE 原生接纳仅接收已有受检计算，直接读取其不可变区域及子计算证据；不再并传裸片段，也不在入口补建缺失或不匹配的计算。实际改写时才构造新区域，编译期融合图仍由原编译阶段持有。

原生格式26 / Task36 携带区域内的拓扑计算图与逐端口内部/外部绑定。每个计算保留原有片段的完整类型、字段和分布证明；master 将区域展开为仅用于校验的计算记录，复用现有完整域、Hash/广播、重复读取和桶归属检查，校验记录不进入调度。Worker 逐片段核验原生载荷并重绑内部边，最终得到一棵 DuckDB 计算树，只执行一次；内部输出不发布文件或登记 ProducerPartition。内部共享节点具有显式 shared 标记，Worker 将其恢复为一个原生 LogicalMaterializedCTE 及独立 LogicalCTERef；重绑与 DeepCopy 只重定位原生列索引，不能复制 producer。内部边交接原生列类型，必要列适配仅发生在真实 Task I/O。绑定上下文沿 DuckDB QueryEnd 退出后释放，不能在扫描使用期间提前销毁，也不拖到持有 Worker 状态锁的断开阶段。一个区域 Task 失败重做整个区域，只验收完整 Attempt。

实际核对固定 DuckDB **v2.0.0**（归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `plan_cte.cpp`、`physical_cte.cpp`、`logical_materialized_cte.hpp`、`logical_cteref.hpp`、`logical_operator_deep_copy.cpp` 及 `test_materialized_cte.test`。采用原生 producer/consumer、内部缓冲及 STOP_WHEN_UNCONSUMED/副作用完成语义；不在 Lemo 实现消费者缓存、强制排空或逐行函数。另核对 Spark **v4.0.1** 的 [DAGScheduler.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的窄依赖遍历/Shuffle 父 Stage 与 `DAGSchedulerSuite.scala` 的混合依赖、Shuffle FetchFailed 测试；保留既有 Exchange 恢复，不移植 Spark RDD iterator 或缓存重算语义。未运行上游测试。

当前实现仍复用既有文件 Exchange、任务输出 writer、取消及 FetchFailed 恢复权威。与 Spark 的 RDD iterator 链不同，Worker 执行 DuckDB 原生树；与 DuckDB 内部 pipeline 不同，Lemo Stage 表达分布式发布和调度边界。新区域实现的验证需以本次 runner 报告为准，原可选组合器的历史通过记录不作为新制品的通过证据。

本轮实际核对 Spark v4.0.1 `DAGScheduler.getShuffleDependenciesAndResourceProfiles`、`ShuffleMapTask.runTask`、`ResultTask.runTask`、`MapPartitionsRDD.compute`，以及 DAGSchedulerSuite 的直接 Shuffle 父依赖、one-to-one 与迟到 FetchFailed 场景；DuckDB v2.0.0 核对 `PhysicalOperator::BuildPipelines`、`PhysicalJoin::BuildJoinPipelines`、`AggregateStateSerialization`、`LazyMultiFileList`/`GlobMultiFileList` 持有的上下文及 `Connection`/`ClientContextState` 生命周期。采用依赖划界、区域整体任务执行及既有 Attempt/FetchFailed 约束，沿本项目冻结片段和文件 Exchange 适配，不引入 Spark JVM iterator、广播对象、跨 Job 缓存或新的恢复权威。未执行上游测试，未迁移上游完整调度、资源或 spill 实现。


<a id="task-local-joins"></a>
#### Task 内 Join 的决策边界

Lemo 根据分区键、广播完整性和保留侧语义确定 Task 可见的数据。Worker 先验证片段的输入来源、配对、排序证明、输出槽位和路由，再在 [restore_native_task](../../../modules/query/native_fragment/src/task.cpp) 中拼好该 Task 的 DuckDB 逻辑树。Map 和执行区域均保留原生 ComparisonJoin。DuckDB 可以在这些输入上按自身规则重排连接、选择构建侧和算法，执行裁列、动态过滤、内存管理和 spill。广播端口标识完整输入，不指定本地 Hash 表的构建侧。局部优化不能改变 Exchange、输入分区、输出 Schema、发布或重试边界。关闭 DuckDB 的 Join 重排或选边规则后，提交的关系树仍可执行。

有序 Join 的传输格式和验证保持不变。恢复完整任务后，普通 ComparisonJoin 不要求输入有序，可移除输入上的纯列排序，包括只经无副作用且不抛错的 Project / Filter 到达该 Join 的上一层输出排序。带投影映射或计算键的排序保留。SINGLE、含易变或可能抛错条件的 Join、Limit、窗口、采样、共享定义及其他未证明可忽略顺序的消费者阻断这一推导。Task 对外声明的顺序仍须兑现。

源码依据为 Spark v4.0.1 [ShuffledJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledJoin.scala)、[SortMergeJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala) 和 EnsureRequirementsSuite 的分区匹配及本地排序用例。Lemo 沿用分布要求，Task 内由 DuckDB v2.0.0 的 `RelationManager::ExtractJoinRelations`、`BuildProbeSideOptimizer::TryFlipJoinChildren` 和 `plan_comparison_join.cpp` 决定可用的局部变换。核对了上游 `test_recursive_join_order_guard.test` 和 `test_disable_build_side_probe_side.test`，未执行上游套件。项目用 [native_fragment_codec 和 native_ordered_join_codec](../../../modules/query/native_planning/tests/fragment_codec_test.cpp) 对照局部开关、实际输入绑定、输出顺序和结果。

实际阅读的固定上游为 Spark v4.0.1 的 DAGScheduler::getShuffleDependenciesAndResourceProfiles、MapPartitionsRDD::compute、UnionRDD::getDependencies/compute，以及 DAGSchedulerSuite 的 trivial shuffle with fetch failure、RDDSuite 的 SparkContext.union 重复分支/分区测试；DuckDB v2.0.0 的 LogicalOperatorDeepCopy（含绑定替换）和 CTE inlining、full outer join union 测试。采用窄依赖连续执行和 Union 父分区映射，保留 C++ master 的现有 Attempt/恢复权威与 DuckDB 局部执行；未迁移 Spark JVM、whole-stage codegen，也未执行上游测试。

## 源码依据与校验交接

<a id="102-绑定分区与-stage-边界的源码依据"></a>
### 绑定、分区与 Stage 边界的源码依据

DuckDB v2.0.0 的 `Binder::Bind(LogicalPlanStatement)`、`ColumnBindingRewrite::ApplyToChild`、`BinarySerializer` 支持已绑定区域的受控重建；Lemo 另保存 session、RegionId、ValueId 和逐端口身份，避免本地指针跨边界。

Spark v4.0.1 的 `EnsureRequirements.ensureDistributionAndOrdering` 与 `EnsureRequirementsSuite` 提供先分布后排序、多输入布局协调及不兼容布局反例；`Dependency.scala`、`ShuffledRDD.scala`、`ZippedPartitionsRDD.scala` 和 `ZippedPartitionsSuite` 提供窄/宽依赖、固定 reduce 分区域及多输入覆盖依据；`DAGScheduler`、`ShuffleMapStage` 与 `DAGSchedulerSuite` 提供共享祖先、Shuffle 父依赖及迟到/失效事件的边界参考。Lemo 使用 owned ID、端口和桶读取规则，不传 Scala 闭包，不据此宣称完整移植 Spark 的调度或恢复。

<a id="105-输入读取合同的补充依据"></a>
### 输入读取合同的补充依据

实际读取固定 Spark v4.0.1 的 [BroadcastHashJoinExec.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala) requiredChildDistribution、outputPartitioning 和 doExecute：build 需 Broadcast，streamed/probe 无特定分布要求，执行逐 probe 分区配完整 build。读取 [EnsureRequirements.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 的分布满足/必要交换插入，以及 [BroadcastJoinSuite.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/BroadcastJoinSuite.scala) 的条件 Join 和固定 build side 相关测试片段。采用完整 build 与 probe 域不被隐式重选的语义；不迁移 Spark 内存 HashedRelation、分区属性扩展、调度或故障恢复。

本项目实际核对 PP properties/prepare、RDD domain/reads/replicated marker、Stage input 及 typed_execution 的覆盖、重复块、桶归属和 Exchange 身份校验。Lemo 的 build 仍是选中输出的文件完整读取，由 Worker 内 DuckDB 完成 Join；已复制 probe 仅一个完整消费者是本项目逻辑单分区文件表示的适配。未运行上游测试，未核对全部 Spark Shuffle/取消/恢复机制。

<a id="106-表达式键物化的固定源码依据"></a>
### 表达式键物化的固定源码依据

实际读取本地固定 DuckDB v2.0.0 归档（摘要见[固定依赖身份](../../reference/planning-kernel.md#111-依赖身份和阅读方式)）的 `plan_aggregate.cpp::ExtractAggregateExpressions`、`plan_distinct.cpp`、`plan_order.cpp`：采用输入投影、直接键引用和输出恢复；每个所需键 occurrence 独立，不添加 CSE。读取 `plan_window.cpp` 的分组/非易变 CSE、`physical_window.cpp` 的统一排序定义、`common/sort/hashed_sort.cpp` 的附加 payload 及 partition hash、`window_executor.cpp` 的 RANGE collection 注册与 `window_shared_expressions.cpp` 的非易变共享。因本项目跨物化边界使用列绑定，需显式修复 RANGE 端点 ORDER 操作数；未复制原生排序算法或扩大 Worker 协议。

实际读取上游 `test_group_on_expression.test`、`test_volatile_independence.test`、`remove_redundant_order_keys_side_effects.test`、`functions_that_error_are_not_reordered.test` 和 `window_expression_comparison.test` 的相关场景。采用只处理优化后保留键、守住条件/切片边界和易变独立性的约束；Distinct ON 的 ORDER 会复制到各 FIRST 聚合，提前共享易变键可能减少求值，因此对不能证明安全的易变 Window/Distinct 键保留拒绝。未运行上游测试，未审计完整 spill、UDF/所有表达式副作用或全部 Window 优化路径。

<a id="107-行域合同的固定源码依据"></a>
### 行域合同的固定源码依据

实际读取本地固定 DuckDB v2.0.0（归档摘要同前）的 `LogicalGet::GetAnyColumn/ResolveTypes`、`remove_unused_columns.cpp` 的基数载体保留及空聚合补 COUNT(*)、`logical_dummy_scan.hpp/.cpp` 与 `physical_dummy_scan.cpp`、`logical_empty_result.cpp` 与 `physical_empty_result.cpp`。采用零宽与基数分离、typed empty 零行、DummyScan 单行的语义，不把未知来源当空表。

另读 `physical_column_data_scan.cpp` 的零列 chunk cardinality、`data_chunk.cpp` 的零列 count，以及 `sql_export_values.cpp` 的每个真实零列行导出一列占位和零行 EmptyResult：采用内部载体这一兼容方式。Lemo 用 RowWitness/常量投影适配现有非空文件 Schema，不复制 SQL 导出协议，不凭行袋相等推断任意 effectful/chunk-sensitive 重分块等价。读取 `empty_result_pullup.cpp` 对全局聚合及 Join 保留侧的区分；该设计不移植其优化规则。

实际读取测试 `test/sql/sql_export/zero_column_relations.test` 和 `test/sql/join/full_outer/test_zero_column_materialized_join.test`，覆盖跨 chunk、切片、集合、空输入和零列 Full Join 未匹配两侧。未运行上游测试，未审计完整恢复、全部零列来源、递归/一般零列 CTE 或所有有副作用函数。无外部输入闭合体的独立一次求值是现有 Lemo Region/RDD 边界适配；没有新增调度、重试或状态权威。


无外部来源的查询根若包含已闭合子查询，先选择独立求值域，再处理其局部 CTE；不能先将 CTE 的 Dummy/VALUES 生产者拆成外部共享输入。无外部来源且自包含、无副作用/易变表达式的排序或窗口根使用 `SingleRegion(SourceFree, source_free_ordered)`，保留内部排序、peer 过滤及最终投影；片段编码重新验证家族、来源和绑定证明。这些区域只生成一个 Task，不依赖可选窄链组合，不改变有文件来源的分布规划。分析模板在生产编译入口明确拒绝执行。 自包含有序区域内的 `LogicalEmptyResult` 留在原生树中，不提取为外部 Empty 输入；它没有固定来源且保留零行及输出类型。普通 Join 等具有外部输入的关闭区域仍可用已有 EmptyNode 表示被统计裁空的一侧。依据固定 DuckDB v2.0.0 `EmptyResultPullup::Optimize` 对 Window/Project/Filter 的空子树传播及 `PhysicalEmptyResult::GetDataInternal` 的直接完成语义；不在 master 另算空窗口结果。`pg_partitioned_window` 覆盖统计裁空后的普通计数与复合键有序排名。

补充读取固定 DuckDB 2.0.0 的 `physical_cte.cpp::BuildPipelines/Finalize`、`plan_window.cpp`、`plan_order.cpp`，以及 `materialized_cte_sibling_column_pruning.test`、`annotated_and_auto_materialized.test`、`test_rank.test`。采用原生 CTE producer/consumer 身份和窗口/排序语义，整个局部区域保持原生执行；不复制内核流水线、改变恢复权威或运行上游测试。

聚合输出全部裁掉后的零列行域，沿固定 DuckDB `modules/query/optimizer/src/remove_unused_columns.cpp` 的同一机制补内部 COUNT(*)，随后投影规范常量载体。保留分组集合 occurrence、空输入和原聚合的行数，不把零列聚合替换为其输入，也不将载体作为业务字段。实际读取该文件的空 aggregate/groups 分支及 Projection/CTERef 裁列逻辑；验证由零列行域合同及 ROLLUP/相关 scalar 的真实路径承接，不按 SQL 形状选择此修复。

### 编译校验证据的首次交接

Stage lowering 完整校验后，将 opaque `ExecutionPlanValidation` 随 `LoweringResult`、`CompiledQuery` 传到首次执行快照。快照仍比较完整计划头、Stage 内容及依赖；完全一致时共享已有 Task 基底和绑定校验证据，任何改动沿既有失效传播重新检查，不提供可由调用方设置的“已验证”标志。外部 wire 解码不接纳此内存证据，查询身份和 wire 容量检查仍在快照边界执行。公共 Task 定义与逐分区绑定的契约见[Task 协议](../../reference/protocols/task.md)。

受检计算的共享覆盖原生编译、Region 组装、多输出折叠、校验用 Region/Task 绑定视图、AQE 编译和描述。`EncodedPhysicalFragment`、编译 Region 及 `PlanStage.checked_computations` 交接不可变计算所有者；此附加项不编码、不参与业务语义比较、不拥有调度状态。每个可变值入口按完整片段内容核对附加对象，不一致则重新校验，不能凭 Stage ID 或地址复用。生产校验直接借用受检 Region 的子计算与原始 Task 绑定，以节点索引维持依赖和 AQE 失效传播，不构造临时 Stage/Task 图。公开的 owning 展开入口仅供检查与差分测试使用；AQE 替换计算时同步交接新对象，输入域改变仍沿完整绑定/依赖验收。

Master 组装 Range Map 时直接引用受检子计算及其规范编码，保留子计算的指标和验证信息。构造时仍检查子计算能力、嵌套格式、分区域、排序键、边界顺序和载荷上限，并编码新的路由定义。Worker 接收时仍独立解码和验证完整定义。

外层 Region 和内部叶绑定的端口、覆盖、输出布局及动作约束共用协议层的只读绑定规则；生产校验直接读取 PlanTask/TaskView，不构造临时 TaskSpec 或虚构文件路径。真实 TaskSpec 仍校验查询身份、计算来源、实际目录、输入位置和字节声明，外部解码及运行请求入口不因共享规则而跳过检查；计划的生产者域、读取种类及 AQE 传递失效仍由原分布式校验负责。

叶片段编译在全部能力标记与格式修订确定后，通过 `finalize_native_task_fragment` 一次协议验收并创建不可变受检计算；初次编译及 AQE 交接同一对象，不在包装层重复验收或事后修改。DuckDB 树/输入校验、公开可变值入口及外部解码仍保留原检查；工厂返回值与受检对象不一致时仍重新验收。

结构化 Region 构造和外部 Region 解码共用 `validate_region_graph`，检查拓扑、Schema、共享求值、输出覆盖及可达性。编译器直接保留已检查的结构和子计算，变体比较使用完整值相等，不以传输文本或哈希作为相等证明。快照保存 Shuffle 读取分析供描述消费；描述不重新解析载荷或推导跳过原因。外部解码仍完整检查，DuckDB 可变逻辑树复制与 Task 内执行隔离不变。

选中结果统计以受检基底绑定每个 Task，再保留 Manifest 身份、输出覆盖和数值溢出检查。快照显式 wire 输出及首次 SHA 计算复用各基底的规范编码；SHA 的字节定义不变，原始值的导出/独立物化入口仍保留完整 wire 验证。

无界聚合窗口的 EXCLUDE 与有序整帧复用既有坐标、原生状态扫描和有界状态重叠；按左/当前/右子帧有序合并，完整消费及状态资格不足时保留原路径。实现与尚未构建/测试的边界见[详细合同](windows.md#无界聚合帧的排除与有序状态)。

## 依赖与执行计划交接

### Dependency、Exchange 与 Stage：采用 Spark 机制

RDD 层沿用 `Dependency`、`NarrowDependency.getParents(child_partition)` 与 `ShuffleDependency` 的组织方式。窄依赖不限于一对一，必须明确子分区的父分区集合并保持计算域；多输入不是 Shuffle 的充分条件。跨分区重新组织数据时由规划生成显式 Shuffle 依赖，不能用任意父分区映射掩盖宽依赖。

Dataset 转换描述语义和分布要求；RDD 规划选择可满足要求的依赖和 Exchange。StagePlanner 只沿已确定的依赖生成阶段：窄依赖在同一 Stage 内组织计算，Shuffle 依赖形成边界，最终结果形成结果 Stage。不能因某个节点名为 Join、Aggregate、存在多个输出或执行时需要阻塞，就额外切一个 Stage。

Exchange 的分布语义与具体传输方式分开。Hash 与需要跨分区收集的 Gather 在 RDD 图中明确数据交换依赖；Broadcast 的生产准备和完整数据分发须有独立明确契约，不强行解释为 Hash Shuffle，也不能因为消费者含 Join 就切分。Stage 规划消费该依赖契约，不分析业务算子名。

当前 PP lowering 已将唯一直接消费者的恒等 Hash/Gather/Broadcast Exchange writer 接到生产计算 Task：保留 PP/RDD Exchange 身份及完整输出发布，省去其前的普通中间文件。共享输出、非恒等槽映射保留显式物化/映射；这不是任意窄依赖链融合。具体资格与当前验证边界由[物理计划](operators.md#分区非等值-inner-join)维护。

执行分区、源 Split、Exchange 桶、物理输出块、Task 与 Worker 槽位分别表达。依赖负责 RDD 分区关系，Task 读取规格负责物理输出引用，运行绑定再补选中 Attempt 和位置。数据依赖不提前指向某次执行。

节点内局部阻塞和必要语义验收由 Worker 执行适配承担。master 降低后保留的显式兼容守卫须按声明的消费与求值边界执行，不能被 Lemo 关系改写绕过；普通任务内表达式的裁剪及计算错误由固定 DuckDB 决定，不强制求值已裁剪子树，也不因表达式可能失败增加物化或 Stage。统一语义见[类型与计算契约](../README.md#type-computation-contract)及[Worker 执行边界](../worker.md)。

纯计算的共享引用可以按明确规划重复展开或共享；副作用、非确定性与重试须遵守原语义。Stage 规划不申请资源，不选择 Worker，不因下游运行失败修改 RDD 定义。

同一固定 RDD 输出的相同 Exchange 契约（种类、桶数和字段键）使用同一 Exchange 身份及生产 Stage。不同来源输出或分布要求不得合并。各消费者保留自己的读取端口和父分区映射，分支汇合必须保留袋语义。多输出或单输出跨 Stage 共享时，按[调度器的失效范围](../../reference/spark-scheduler.md#native-fetch-recovery)撤销传递下游旧轮次及候选，防止重试前后求值混用。修复只补缺失生产任务，并沿原图重新绑定选中 Attempt。

基础 RDD/Stage 定义固定分区计算与依赖，AQE 按[master 契约](../master.md#adaptive-plan-evolution)对未执行域形成显式修订；不能由某项运行时策略反向定义基础模型，也不能在基础调度中隐式改变计算。

### 计划下发与 DuckDB 交接

确认采用：master 决定分布式物理计划，DuckDB 决定计算片段内部的局部物理实现。Task 携带可序列化的类型化局部计划及输入绑定；不规定必须将计算转回 SQL。DuckDB 原生对象在 Worker 本地构造，不跨进程发送绑定了连接、目录或函数指针的内存对象。

```text
PG 编译与自有计划适配
  → master：固定来源、分布要求、Exchange、Stage 与分区任务
  → 序列化局部计划 + 本任务边界输入 + 输出契约
  → Worker：本地输入/字段/函数绑定
  → DuckDB 原生逻辑计划
  → DuckDB 局部优化、物理计划生成与执行
  → 按计划将输出交给 Shuffle 或结果发布
```

master 固定任务读取范围、分布式依赖、计算语义、字段类型和输出 Schema/分布。DuckDB 可以选择本地算子实现、做保持契约的局部优化并管理向量化、线程、内存与 spill，但不能改变输入范围、全局 Exchange 或输出分布契约。Worker 内部绑定不是重新选择全局业务表、快照或 SQL 语义。

#### 原生计划接入约束与历史源码依据

固定依赖为 DuckDB 2.0.0；以下是原生计划接入必须核对的生命周期与绑定约束。具名上游依据见[规划内核集成设计](../../reference/planning-kernel.md#11-开源设计依据)；旧版本反例按[版本审计](../../work-items/duckdb-2-upgrade-audit.md)解释，不自动成为当前版本缺陷结论。

- `LogicalPlanStatement(unique_ptr<LogicalOperator>)` 可以包装 DuckDB 原生逻辑算子树；其 Binder 接收已经具备必要类型和绑定的计划，不替我们补全任意未绑定表达式。
- 对象形式的 `Connection::PendingQuery(SQLStatement)` 可以进入 Planner、逻辑优化器、`PhysicalPlanGenerator` 和 Executor。接入应保持这条完整生命周期路径，不绕过 ClientContext 直接驱动裸物理算子。
- Worker 适配器必须处理扫描函数及其 bind data、稳定字段到 ColumnBinding 的映射、标量/聚合函数解析、类型和空值语义、根输出类型。计划根 Schema 必须与分布式契约核对。
- `LogicalPlanStatement::Copy()` 与 `ToString()` 未实现；普通 Prepare 流程、查询验证及某些扩展重绑定路径可能触发复制。不得将当前 `duckdb_prepare(SQL)` 原样替换后就宣布接通，也不能忽略扩展配置对路径的影响。
- 该 Binder 默认生成 `col0` 等结果名；字段身份、别名和可空性须由适配层及输出校验明确衔接。
- `PendingQueryResult` 提供执行推进和结果读取；连接 `Interrupt()` 走 ClientContext 的中断状态。必须实测任务级取消、连接复用及异常清理，不能从源码入口存在直接推广为所有阶段均可取消。
- 普通入口承接一个逻辑计划根及查询结果，不自动支持任意多根、多输出执行图。执行规划与适配层为每个 Task 固定一个输出根/Sink，运行时按完整分区布局发布并验收。

原生 Relation/语句对象也有不经完整 SQL 文本解析的构造路径，但不等价于已绑定逻辑计划。不要为了方便把已确认的直接计划接入目标悄悄退化为 SQL 字符串生成；如果主路径遇到实际阻碍，先提交精确源码、错误和可复现证据，再说明适配选项。

### 关系示例与接口职责

以过滤后的 A 与 B 按 k Join 后再按 k 聚合为例：

```text
D_A → Filter → D_AF → Hash Exchange X ─┐
                                     Join → D_J → Aggregate → D_R
D_B ───────────────→ Hash Exchange Y ─┘
```

X/Y 的键语义与布局相容时，分区 Join 可消费相应桶；若 Join 输出保留了按 k 的合法分布，后续按 k 聚合不必机械增加一次 Shuffle。若条件不满足，则由分布式规划补上所需 Exchange。采用 Broadcast 方案时，由计划改用完整小侧输入的消费关系，不由 Worker 自行切换全局策略。具体算子组合仍须满足函数及聚合语义。

| 职责接口（名称不是 ABI 承诺） | 输入 → 输出 | 所有者 |
|---|---|---|
| 校验数据图 | Dataset/Operator/端口/Schema → 合法性或明确拒绝 | 公共 plan |
| 规划分区计算 | 数据图 + 固定来源 + 分布要求 → RDD 图与依赖 | master 规划 |
| 校验分区计算图 | RDD/分区/依赖/执行端口 → 合法性或明确拒绝 | 公共 plan |
| 查询父分区 | Dependency + 子分区 → 父分区引用 | 依赖定义与 master 规划 |
| 划分阶段 | RDD 图及已确定的交换依赖 → Stage DAG 与局部计划 | master 规划 |
| 展开任务 | Stage + 分区 → 局部计划引用、读取规格、输出契约 | master 规划 |
| 绑定输入 | 读取规格 + 当前有效物化结果 → 实际输入 | master 执行管理 |
| 构造和执行本地计划 | 局部计划 + 绑定输入 → 候选端口输出 | Worker / DuckDB 适配 |

参考源码：[Spark Dependency](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Dependency.scala)、[DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[ShufflePartitionSpec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala)、[DuckDB LogicalPlanStatement](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/parser/statement/logical_plan_statement.hpp)、[逻辑计划绑定](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_logical_plan.cpp)、[ClientContext](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/client_context.cpp)、[PendingQueryResult](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/pending_query_result.cpp)。

### 真 RDD 的共用 region 装配接缝

[execution_regions.hpp](../../../modules/query/compilation/include/lemo/compilation/execution_regions.hpp)公开原compiler-only computation/partition描述及固定`ExecutionRegionProofs`，不携带DuckDB对象、策略回调或Attempt状态。新增`lower_execution_regions`仅组合原region selection→native compile→Task expansion→正式plan validation；新入口返回原拥有fragment与validation的LoweringResult。旧PreparedPP wrapper提取相同identity/session、native求值依赖和shared边界事实后共用selector，保留旧shuffle注释后的最终验证位置及次数，不再选一套策略。

新public graph要求request归属及trace.stage引用在factory前合法；core compiler实际读取的Generator/Limit/PartitionLocal/ClosedSubquery四种Spec也须在factory前是正确动态类型，Source/Empty不强制旧PP节点。任意旧native factory的全算子输入资格不由此推导；原窄依赖一对一完整映射、多个sink、shared/offset/rank与native求值边界保护保持。固定Spark4.0.1 Dependency.scala:51–57/235–257、DAGScheduler.scala:715–735/764–794及DAGSchedulerSuite:2884–2905/2537–2555已核读。保留native更严格的完整owner映射边界，未宣称全部Spark narrow族或新的Shuffle/AQE入口已经贯通。后续entry消费真实RDD lineage，不在已完成EnsureRequirements的SparkPlan之后调用旧prepare_physical_plan重新选择Exchange/Sort。
