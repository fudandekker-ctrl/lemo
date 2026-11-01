# 分布式执行计划与编码格式

本文描述当前执行图与版本兼容；职责见[分布式执行设计](../../design/distributed-execution.md)，查询失败处理见[指南](../../guides/recovery.md)。定义为 [plan.hpp](../../../include/cspark/plan/plan.hpp)，校验为 [plan.cpp](../../../src/plan/plan.cpp)，构造与 lowering 归 `src/master/planning/`。

## 原生规划与类型化执行图

正常查询由 NativeQuery 经 DuckDB LogicalPlan 构造 PhysicalPlan，再通过 `master/planning/physical_rdd.cpp` 和 `physical_stages.cpp` 展开为 ExecutionPlan。`plan/rdd.hpp` 的 PhysicalRDDGraph 保存已选物理输出的分区、来源切片与窄/宽依赖，不重新构造 LocalPlan 或选择分布策略。

旧 DatasetGraph/RDDGraph、plan_rdds、compile_rdd_graph 及其 StagePlanner 已删除。旧独立来源分区 helper、配置与专属测试已删除；生产来源分区沿现有固定范围 provider 展开。ExecutionPlan、Stage/Task、逐端口 Schema、输入块覆盖和任务级片段覆盖保持原合同；LocalPlan 的单输出任务及历史解码合同保留；历史多输出值可解码但不能由 Worker 执行。测试用固定 ExecutionPlan 表达多输入、独立 Exchange 桶域、共享读取及故障合同，不再维护测试规划器。

Worker 的 `execute_local_output` 直接通过固定 DuckDB 查询和批次回调执行任务内子树，
表达式可失败本身不要求另起查询或插入私有 Parquet 屏障。任务输出、广播/共享缓存、
Shuffle、spill 和最终结果的用途应分别说明，不能把所有物化视为必要的算子边界。
已声明共同可读的固定文件来源在完整域任务中也可直接读取，不需要先成为扫描 Stage 的文件输出；
固定输入身份、Schema、重复路径与范围合同仍保留。


## 分布、聚合与输出

当前 Preserve/Hash/Gather/Broadcast/Range 各自表达输入布局和完整域要求。窗口按完整 PARTITION BY 键分发，无分区键 Gather；集合按完整行等价类，GroupingSets 按每个 set 的实际组键处理。组合 Hash 仅用于路由，原始键比较始终保留。具体限制见[语义参考](../sql-semantics.md#distribution)。

Auto 的非等值 Inner/Cross Join 可广播经全局 Aggregate 证明至多一行的左输入，并保留另一侧分区；Single属性本身不构成标量证明。物理片段镜像输入与表达式绑定以保留现有右侧完整Broadcast合同。Cross Join裁列保留条件和checked表达式；边界与证据见[Q23标量广播](../../work-items/q23-scalar-cross-broadcast.md)。

Gather 表达的完整域要求可以由已有分布满足，保存图不要求保留 Gather 标签。`typed_execution.cpp` 在匹配/窗口算子处接受单个消费者 Task 的完整读取：Gather/Broadcast 继续核对完整发布块；无 Exchange 的 Narrow 必须精确读取同一生产 Stage/端口的全部输出块且无重复；Source 在唯一消费者 Task 中读取该端口声明的完整固定输入域时也可满足完整域；该证明不推导来源 RDD 分布。混合 Gather/Narrow 逐端口检查，普通单文件或单任务不构成来源 Single 证明；未满足完整域的算子仍须分区键证明，后续完整覆盖和 DAG 校验保留。生产 PhysicalPlan 的要求/保证及 PhysicalRDD 域校验继续保护完整域计算；单分区不是将完整计算克隆进多分区消费者的许可。该修复不改变 wire 版本，反例及验收见[既有失败修复](../../work-items/existing-five-failures.md)。

普通已支持聚合可选择 partial/merge；complete-only、DISTINCT 与统计函数保留完整组。`supports_partial_merge` 表示当前实现是否具备正确合并状态，不能把均值、方差等最终标量直接相加。多键和多参数 COUNT 的状态布局保留全部键及正确偏移。

普通数据端口可以成为依赖或最终结果。表输出单独声明目标端口和 Schema，不作为下游 Exchange 输入。Task 成功表示候选文件完整，执行交接成功不等于原生事务提交。使用计划前须调用输出动作校验，拒绝普通查询与表交接入口混用。

## 编码格式与兼容

编码包含原 query ID 与固定 snapshots；`decode_plan` 校验完整图及预期身份。可解码不表示可恢复查询；当前计划文本只用于通信、诊断和独立快照校验，不承载 Task/Attempt 或输出选择权威。编码按所需能力选择版本，当前最高 v16，不强制所有简单图写成最高版本。

| 格式 | 兼容内容 |
|---|---|
| v1/v2 | 已退役的 SQL Task 编码，拒绝解码 |
| v3 | 类型化 Stage/LocalPlan 及原生执行 |
| v4 | 已退役的专用 WriteTable 终端，拒绝解码；表输出使用 v11 的独立 TableOutput |
| v5 | 物理输入附 `range 0/1 [begin end]`，保存单文件半开行号范围 |
| v6 | 单侧倾斜读取 `SkewProbe/SkewBuild` 及其索引集合，保留输入范围字段 |
| v7 | 双侧配对 `SkewPairLeft/SkewPairRight`，保持每个匹配对的唯一覆盖 |
| v8 | 倾斜配对阶段可有下游消费者，不再仅限最终结果阶段；格式复用配对读取和范围字段 |
| v9 | 依赖 read_group：按原 RDD 依赖组核验桶覆盖和消费身份 |
| v10 | 每个 Task 的依赖映射与类型化片段覆盖 |
| v11 | 独立 TableOutput 端口及目标 Schema |
| v12 | Range 布局、桶路由与结果分区顺序 |
| v13 | 原生 Stage 片段与分区执行合同，保留原 Stage/Task/Exchange/输入引用格式 |
| v14 | Stage 可选 physical_read：物理 plan/node 身份、读取修订、原 Hash 桶数和连续区间边界；保留旧独立合同兼容 |
| v15 | Stage 原生计算变体和 Task 变体选择、父逻辑分区身份，保留 Union 分支计算 |
| v16 | Stage 的 Shuffle 读取兼容组：端口/Exchange/read_group、Task 列表、原桶数、连续边界与修订；从实际计算和读取域重推导精确核验 |

现行类型化格式保留原空字段的位置，以免无关任务升级外壳：Stage 的两项旧 SQL/key 字符串、三项旧 Schema、read-set/dataset 标签和 Task 两项旧整数都只接受固定空值、0 或 none。内存值已移除这些字段；它们不能承载旧执行逻辑。旧模分区规则不再准入。

不同格式保持原字段含义；未知版本和不能证明的读取布局应拒绝。旧源码中的类名和旧 SQL Task 格式不会恢复为第二套正常规划链路。

## 保存字段与校验边界

源码核对：2026-10-27，运行源码基线 `c01c4db`。当前[保存 codec](../../../src/plan/plan_codec.cpp)以 `CSPARK_EXECUTION_PLAN VERSION` 开头，依次保存 query、分区规则、结果 Stage/兼容 SQL、策略说明、固定 snapshots 和 Stage 集合；类型化格式另有 result_port。每个 Stage 保存身份/操作、兼容字段、Schema；v3 起有引号编码的 LocalPlan、Exchange 定义和逐 Task 输入/输出端口。

Task 保存 task ID、兼容分区字段与精确输入集合。输入按 producer（Stage/Task/partition，类型化图再带 port）、empty、uri 或 file 编码。v5 起每项保留 range 标志；输入端口记录读取 kind、Exchange 及输入索引；v9 起可带 read_group，v10 起可带独立 task_plan。v11/v12 的 Stage 先保存 table_output 标志及可选 table_port/目标 Schema，v12 再允许 Range Exchange/OutputLayout。

版本选择由实际特征决定，优先级为物理读取安排→原生 Stage→Range→TableOutput→Task 片段→依赖组→倾斜消费者→双侧配对→单侧倾斜→范围输入→类型化/旧扩展图；编码器不会把所有图无条件写成最高版本。空的 task_plan 表示沿用 Stage 片段，不是空计算。

## 原生 Stage

局部 Top-N 的格式 5 仍使用保存图 v13。可选 Local/Global 元数据不覆盖原输入分区 scope/keys，
Local 只能经唯一 Gather 交给唯一终端单 Task Global；两端候选 Schema、排序列位置/方向/NULL 顺序
与 K=limit+offset 一致，禁止结果暴露及绕过该 Gather 的读取。完整生产者覆盖沿既有校验，
Worker 分别重算真实图与底层域证明，不能从信封角色直接推断图安全。
状态 codec 在格式 5 内显式保存；见[Task v11](task.md#task-v11-局部-top-n-候选配对)。


v13 的每个 Stage 在 `local_plan` 前保存 `native_plan "原生值合同文本"`。
当前只准入全部 Stage 均为原生格式 2、3、4 或 5 的图；local_plan/task_plan 必须为空，
不混合旧片段、表输出、Range、Broadcast、倾斜或任务专属片段。
所有原生任务仍使用 LocalPlan 操作码，计算载荷由 native_fragment 互斥区分。

Single 算子仅允许一个完整 Task，输入为 Source 或完整 Gather；RowLocal 可逐文件并行。
HashJoin 在多个任务中必须使用两个成对 Shuffle 端口，其 Hash 键、类型、桶数和
每个 Task 拥有的桶集合一致。复用现有覆盖校验：每桶仅一个消费者，且包含每个生产者的块；
漏桶、重复块、桶拆分、缺生产者、错误 Exchange/Schema/任务引用均拒绝。
HashAggregate 使用一个分组键 Shuffle 端口，普通多键分组可按其中一个键共同定位。
每个桶只由一个消费 Task 读取，且必须包含所有上游 Join Task 的该桶输出；
完整组聚合的全局或未证明形状继续 Single/Gather，格式 2 HashAggregate 需 Task v8 能力。
若普通分组任一键直接继承 INNER Join 的 Hash 等值键，HashJoinAggregate(5)
将完整 Aggregate/HAVING/Project 留在 Join 消费 Stage，使用格式 4、Task v10；
输入仍满足上述成对 Shuffle 和全覆盖要求，省去第二次 Exchange 与最终合并 Stage。
此证明依赖现有 Join lowering 落实相同分布需求和桶数，不新增输出分区事实；
未证明时保持既有聚合路径，见[Exchange 复用记录](../../work-items/native-exchange-reuse.md)。
具备状态合同的聚合可将 EXPORT_STATE 融合进 Join 消费 Stage；PartialAggregate(4)
此时仍须满足 Join 的两侧 Hash 输入要求，输出完整局部状态而非最终标量。
最终 Stage 读取所有选中状态，按组 Hash 或全局 Gather 执行 combine_aggr/finalize，
原 HAVING/投影保留在最终合并之后。状态生产和消费均为格式 3、Task v9。
Stage 输出布局与 Exchange 一致，ResultManifest 仍须覆盖全部桶，包括空桶。
来源证据、旧 Single 聚合兼容及验证见[分组 Hash 记录](../../work-items/pg-native-grouped-hash.md)及
[分段聚合记录](../../work-items/pg-native-partial-aggregate.md)。

`native_planning/stage.hpp` 将显式编译好的两侧逐行片段和普通等值 Join 降低到现有
ExecutionPlan，来源端口身份独立于优化器 Join 子树顺序。NetworkCoordinator、
DAGScheduler、TaskScheduler 和选中输出链路保持；现有 AQE 仅处理旧 LocalPlan 图，
原生图明确返回 UnsupportedShape，不解引用空 LocalPlan。
`lower_native_query` 另支持从一张完整原生图自动切出上述 Stage：单个等值 Join，
两侧为 Filter/Project；上方可保留 Filter/Project、已证明共同定位的完整聚合
或 EXPORT_STATE 局部聚合，
按分布需求在两个 Join 输入处切开。
用原生 ColumnBindingReplacer 替换为 Exchange 代理，出口显式投影固定列序，
中间字段使用片段内新 ID/唯一名称，最终输出保留调用方合同。
复制原图并使用私有规划连接，不修改调用方原图或来源状态；返回值不含 DuckDB 对象。
固定文件绑定按来源 port 核对，不按列表或 Join 子树顺序猜测来源。
该单 Join 切分入口不处理多 Join、全局排序/LIMIT 或未拆分的完整聚合。
PG 可选聚合入口由 lower_native_aggregate 组合完整组或分段路径，默认 PG 路径保持；超出范围明确拒绝，
不生成半个可执行计划或隐式回退。实现与验证见[自动切分记录](../../work-items/duckdb-native-auto-stage.md)。

解码 payload 非空、最多 8 MiB 且不含 NUL；单个计数最多 10000，累计计数最多 100000。query 必须与调用者预期身份一致，Schema/枚举、依赖拓扑、端口布局、完整读取域和输出动作继续由共享校验器重验。encode_plan 也经过同一 decode 校验，可返回独立解码图供 writer 使用；不能把一份结构可读文本当作有效恢复凭据。

要查看或改变计划应通过公共 API 和规划链路，不直接改写持久文件。旧格式字段顺序和条件分支的精确实现由本节链接的 codec 维护；历史快照仅保存当时示例和验收。

## AQE 与内存权威

当前执行态仅在 master 内存中维护，不提供查询重启恢复。计划 codec 仍用于通信、诊断和独立 Owned 快照校验；输出文件不能授权恢复或新的 Attempt。AQE 候选以活跃图、有效生产者 generation 和已选结果校验后安装，不等待持久修订。详见[master 设计](../../design/master.md#45-aqe-的持续迁移与验证边界)。历史持久链格式和旧反例仅为历史证据，不是当前支持承诺。


## 原生 RowLocal 的分支窄依赖

原生 RowLocal 输入新增对既有 Narrow/read_group 的受控使用。每个逻辑分支组引用一个生产
Stage/端口；组内读取块不重复，跨 Task 合起来覆盖该生产端的全部输出。UNION ALL 的不同
分支通过 read_group 区分，不能因计算片段使用同一个输入端口而混淆数据集；单个 Task 仍只执行
它固定的父分区。共享 CTE 消费者沿相同生产端建立独立依赖，选中 Attempt 与失效恢复仍由 master 维护。
没有新增持久化字段，使用既有分组读取格式；HashDistinct 片段另由 Task13 能力标记。

### 执行计划 v17：复合 Hash

含复合 Hash 的执行图编码为 v17。`exchange` 和 Task 的 `output_port` 在原 `key_field` 后追加 `key_fields` 数量和有序字段 ID；其他字段沿 v16。无复合键的图继续使用原版本。仅 Hash 可携带至少两列的列表且标量字段必须为 0；Exchange 与所有生产 Task 的完整布局必须一致，消费端逐端口核对完整键顺序、桶域和块覆盖。范围桶、广播、Gather 及结果布局不变。Task 派发能力另见 [Task v32](task.md#task-v32-复合-hash-键)。
