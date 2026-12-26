# 分布式执行计划与编码格式

本文描述当前执行图与版本兼容；职责见[分布式执行设计](../../design/distributed-execution.md)，查询失败处理见[指南](../../guides/recovery.md)。定义为 [plan.hpp](../../../modules/query/plan/include/lemo/plan/plan.hpp)，校验为 [plan.cpp](../../../modules/query/plan/src/plan.cpp)，构造与 lowering 归 `modules/query/runtime/master/src/planning/`。

## 原生规划与类型化执行图

结果投影属于末端计算片段。ExecutionPlan 仅选择结果 Stage/端口，不保存可执行结果 SQL；保存格式中的历史 SQL 槽固定为 `SELECT * FROM input`，读取非固定值立即拒绝。协调器只收集选中结果，单文件复用、多文件按既有规则合并，不增加结果计算步骤。

正常查询由 NativeQuery 经 DuckDB LogicalPlan 构造 PhysicalPlan，再通过 `lowering/physical/src/physical_rdd.cpp` 和 `physical_stages.cpp` 展开为 ExecutionPlan。`plan/rdd.hpp` 的 PhysicalRDDGraph 保存已选物理输出的分区、来源切片与窄/宽依赖。

来源分区由固定范围 provider 展开，Stage 携带原生片段。执行计划校验逐端口 Schema、输入块覆盖和任务级片段覆盖。废弃的旧计算图编码及旧多输出图不予解码。

Worker 通过 `restore_native_task` 恢复原生片段；统一片段执行器通过固定 DuckDB 查询和批次回调执行任务内子树，
表达式可失败本身不要求另起查询或插入私有 Parquet 屏障。任务输出、广播/共享缓存、
Shuffle、spill 和最终结果的用途应分别说明，不能把所有物化视为必要的算子边界。
已声明共同可读的固定文件来源在完整域任务中也可直接读取，不需要先成为扫描 Stage 的文件输出；
固定输入身份、Schema、重复路径与范围合同仍保留。


## 零 Task 与零 map 域

经过正式校验的 native read Stage 可以有零 Task；当前限定 RowLocal/PartialAggregate 的封存计算，不接受表输出、variants 或需要完整单 Task 求值的全局算子。Stage 仍有真实 identity、可验证原生片段及输出 schema。非空全局聚合 reducer 不因输入零域被省略。

SharedShuffleRead 的 map 区间允许 `[0,0)`，但必须与冻结 producer 的空 Task 集合一致；Stage/port/Exchange、完整 bucket 范围和 schema 仍须匹配。此分支的 task_id 编码槽必须为0且不表示 Task，运行层只在原 producer ready 后转为 typed-empty 输入。空域不是未知/丢失块、未完成 Stage 或失效 Attempt 的替代解释。计划保存仍沿现有格式保存实际 tasks 和区间，由新校验规则承认合法空域，不增加消息字段或伪 producer 文件。真实无源空 Task 使用既有能力号机制的 [Task83](task.md)，零 Task Stage 本身不派发 Worker。

<a id="aqe-历史-stage-域v26"></a>
## AQE 历史 Stage 域（v26 起）

`historical_stages` 保存按 ID 排序且不重复的历史域。历史 Stage 的定义仍在当前不可变版本中，供既有运行和物化 owner 保留。历史根必须从当前 Result 不可达，且只允许无表输出的普通 Hash 或单桶 Broadcast cut。校验覆盖历史根的完整先祖和原生 region。所有 Stage 都必须从 Result 或历史根可达，完整依赖图必须无环。

初始 Coordinator、NativeJob 和 AdaptivePlanState 拒绝任何历史域声明。SourceReplan 只能保留 base 中定义完全相同、未修订且未退休的 Stage。历史 Broadcast 还须携带当前选中的完整 build 物化，安装时沿既有物化校验复核。普通读取区间修订不能改变历史域。v26 的字段编码保持原样，只有支持历史 Broadcast 的读端才能接受该形态。v25 及更早保存图按旧版本政策重新编译。

## 分布、聚合与输出

当前 Preserve/Hash/Gather/Broadcast/Range 各自表达输入布局和完整域要求。窗口按完整 PARTITION BY 键分发，无分区键 Gather；集合按完整行等价类，GroupingSets 按每个 set 的实际组键处理。组合 Hash 仅用于路由，原始键比较始终保留。具体限制见[语义参考](../sql-semantics.md#distribution)。

Auto 的非等值 Inner/Cross Join 可广播经全局 Aggregate 证明至多一行的左输入，并保留另一侧分区；Single属性本身不构成标量证明。物理片段镜像输入与表达式绑定以保留现有右侧完整Broadcast合同。Cross Join裁列保留条件和checked表达式；边界与证据见[Q23标量广播](../../work-items/q23-scalar-cross-broadcast.md)。

Gather 表达的完整域要求可以由已有分布满足，保存图不要求保留 Gather 标签。`typed_execution.cpp` 在匹配/窗口算子处接受单个消费者 Task 的完整读取：Gather/Broadcast 继续核对完整发布块；无 Exchange 的 Narrow 必须精确读取同一生产 Stage/端口的全部输出块且无重复；Source 在唯一消费者 Task 中读取该端口声明的完整固定输入域时也可满足完整域；该证明不推导来源 RDD 分布。混合 Gather/Narrow 逐端口检查，普通单文件或单任务不构成来源 Single 证明；未满足完整域的算子仍须分区键证明，后续完整覆盖和 DAG 校验保留。生产 PhysicalPlan 的要求/保证及 PhysicalRDD 域校验继续保护完整域计算；单分区不是将完整计算克隆进多分区消费者的许可。完整输入域的规划合同见[物理计划设计](../../design/physical-plan.md)；不从单任务或 Gather 标签单独推导正确性。

普通已支持聚合可选择 partial/merge；complete-only、DISTINCT 与统计函数保留完整组。`supports_partial_merge` 表示当前实现是否具备正确合并状态，不能把均值、方差等最终标量直接相加。多键和多参数 COUNT 的状态布局保留全部键及正确偏移。

普通数据端口可以成为依赖或最终结果。表输出单独声明目标端口和 Schema，不作为下游 Exchange 输入。Task 成功表示候选文件完整，执行交接成功不等于原生事务提交。使用计划前须调用输出动作校验，拒绝普通查询与表交接入口混用。

区域证明展开按 Stage/variant 复用已解码的内部图；不可变快照可跨修订共享这些只读计算对象，仍为每个 Task 构造独立绑定并核对完整计算域。内部片段按全部 owned 字段精确比较，不为判等再次编码/解析。此局部复用不修改线格式、codec 独立快照、AQE generation/Attempt 围栏或 Worker 接纳。

`make_plan_snapshot` 专用于本进程生成计划的不可变接纳快照：`ExecutionPlan`、原生片段及其嵌套字段均为自有值，外部 lvalue 输入复制建立独立对象，运行时独占候选通过移动交接（调用方放弃其可变别名）；首次接纳执行完整图校验，并直接检查与 decoder 相同的字段和条目容量。编码器与长度计数器共用字段遍历，计数路径不生成完整计划文本，也不将原生 payload 转成十六进制字符串；保留精确的 64 MiB 计划字节限制、普通单计数 10000、单 Stage Task 数 131072 和累计计数 4000000。快照保存对象、校验得到的拓扑顺序及字节/引号/反斜线计数，`wire()` 用于计算查询绑定的计划摘要或显式导出；AQE 修订预算使用嵌套转义后的精确长度，不构造修订文本。公开 `encode_plan`/`decode_plan` 的完整往返及外部输入检查保持。带同查询基版本的快照入口自动按全部字段精确比较 Stage，复用未变 Stage 的展开记录和已验证结果；生产者变化使所有下游依赖的局部检查结果递归失效，不由优化规则提供免检列表。变化 Stage 可复用完全相同片段的只读区域解析结果，但新任务绑定、输出布局、跨 Stage 输入域仍检查。全局身份唯一性、总容量、DAG 可达性/环路、结果出口及 Top-N/Range 配对检查始终执行；图头变化或新外部 Stage ID 与缓存内部 ID 冲突时保守重新展开。校验记录只由成功校验产生，跨版本共享且不持有历史版本链，不能由外部数据伪造；失效 generation/Attempt 与未启动围栏仍由运行时所有者核对。AQE 由候选生成方创建快照，状态所有者直接持有已冻结版本；Shuffle 注册和 Coordinator 输出动作检查接收同一快照，分别建立布局索引、检查读/写结果出口，不重新校验整图；原始值入口仍完整校验。能力回调只取得小型修订元信息副本和只读图，不能修改实际候选。证明持有当前/基版本及自己的修改域，签发者推进或销毁不使借用悬空；输出安装核对基版本，旧证明不得覆盖已安装的新版本。

初始计划身份由不可变快照的 `sha256()` 在内存中按相同 canonical wire 字节惰性计算一次；Coordinator、统计和 AQE 共享该摘要，不落盘后再读回计算，也不为每个引用重复编码。线程安全的摘要缓存不改变计划内容、校验或版本身份。正常查询及开启诊断都不自动生成 `execution.plan`、`plan.txt`，计划诊断由 QueryService 内存观测与 EXPLAIN 返回，可读执行计划仅在 Observe 请求时生成并线程安全缓存；执行与释放不提前渲染。未渲染的诊断共享既有不可变计划引用，首次渲染成功后只缓存最多 32 KiB 文本并释放该诊断持有的计划引用；渲染失败不发布半成品，后续观察可重试。已释放查询最多保留 16 份观测及对应的未渲染计划或缓存文本，逐出时一并释放，渲染在查询注册表锁外完成；只有调用方明确要求导出时才由客户端保存。删除本地计划保存入口，不提供旧落盘兼容模式。

源码参照为 Spark v4.0.1 `TreeNode.scala` 的不可变子树、惰性 `_hashCode` 和未变子树引用复用，并阅读 `TreeNodeSuite.scala` 的 children 替换/clone 断言。这里只采用不可变对象可缓存派生身份的机制；lemo 保留 query 绑定的 canonical wire SHA-256，不使用 Spark 的 MurmurHash 代替协议摘要，也不以摘要相同跳过结构/物化校验。新增自身的摘要一致、跨 query 隔离和并发访问测试；未执行上游测试。

## 编码格式与兼容

[编码器](../../../modules/query/plan/src/plan_codec.cpp)检查整张图的 Task 输入和表输出。只要一个表输出有非空 `storage_schema`，就使用 v32。其余图按是否有缓存输入和固定分区规格选取版本。

| 表输出特征 | 无缓存输入 | 有缓存输入 |
|---|---|---|
| 无固定分区规格 | 26 | 27 |
| 有固定分区规格，均无附加分区字段 | 28 | 29 |
| 至少一个规格含 `additional_fields` | 30 | 31 |
| 有非空存储 Schema，分区规格不限 | 32 | 32 |

v32 在版本行后用 `features` 依次记录是否有缓存输入、固定分区规格和多字段分区规格。每个表输出在逻辑 Schema 后另存 `table_storage_schema` 和 `preserve_input_file`。多字段规格在首个分区字段后保存附加字段数和有序字段列表。

`decode_plan` 接受 v26–v32，核对预期查询身份并重新校验完整图。声明多字段规格时必须同时声明固定分区规格。声明固定规格的图须有对应表输出，声明多字段时至少一个规格须有附加字段。v25 及更早的保存图须重新编译。运行状态与结果选择仍由运行时持有。

现行版本统一保存 `shuffle_reads`，并显式编码表目的地、Parquet 字段映射、分区来源、上传登记及匹配行统计。DuckDBHash 是唯一分区规则；解码拒绝未知版本、旧 `physical_read` 字段及无法证明合法的读取布局。

## 保存字段与校验边界

[保存 codec](../../../modules/query/plan/src/plan_codec.cpp)以 `LEMO_EXECUTION_PLAN VERSION` 开头，v32 在此处多一行 `features`。各版本随后依次保存 query、DuckDBHash 分区规则、结果 Stage、策略说明、固定 snapshots、result_port 和 Stage 集合。Stage 必须携带 native_plan。

Task 保存 task ID、原生变体/逻辑分区身份和精确输入集合。输入按 producer（Stage/Task/partition/port）、empty 或 uri 编码，始终保存 range 标志；输入端口包含 kind、Exchange、输入索引及 read_group 标志。读取种类接受 Source(0)、Narrow(1)、Shuffle(2)、Broadcast(3)、Gather(4)、PartitionPairs(9)、MapRange(10)；旧 skew 读取编号 5..8 废弃、不复用，内存校验和解码均拒绝。PartitionPairs 要求图格式26的实际 Inner Join 资格，逐桶核对不交叠左子集与每组右侧完整覆盖；MapRange 允许广播/MapPipeline 的 probe，或由单个 RoundRobin 或 Hash Exchange 供给的 RowLocal 计算。后者可以是终端 Result，也可以写入单个重新分桶的 Hash Exchange。共享矩形读取须完整且不重复。不继承输入的 Hash 或顺序属性。原生 AQE 的 Hash 来源限定为有键 Rebalance 热点拆分。TableOutput 和 Range 读取继续由原生图合同校验。 RoundRobin Exchange(4) 使用无键、多桶的普通 Shuffle 读取，生产端要求 RoundRobin 输出布局(3)，不授予 Hash 共置或 Range 顺序属性。

native_variants、shuffle_reads 始终显式保存（可为空），不接纳 physical_read；Exchange 和 Task 输出键统一保存有序字段 ID 列表，Single/Broadcast/Gather 为空，单列 Hash/Range 为一列，复合 Hash 为多列。不补全旧占位或转换旧表示。输入完整性、分区证明及 AQE 修订校验保持。


## 原生 Stage

局部 Top-N 的普通格式 5 及内部值载荷格式 32 可在 v26 保存图中表示；整图版本仍由实际附加字段决定。可选 Local/Global 元数据不覆盖原输入分区 scope/keys，
Local 只能经唯一 Gather 交给唯一完整单 Task Global；两端候选 Schema、排序列位置/方向/NULL 顺序
与 K=limit+offset 一致，禁止结果暴露及绕过该 Gather 的读取。完整生产者覆盖沿既有校验，
Worker 分别重算真实图与底层域证明，不能从信封角色直接推断图安全。
状态 codec 显式保存；格式32的局部载荷投影资格见[协议](task.md#格式32带内部值载荷的局部-topntask42)。普通格式5见[Task v11](task.md#task-v11-局部-top-n-候选配对)。


每个 Stage 保存 `native_plan "原生值合同文本"` 及可选原生变体。Task 仍沿现有原生片段计算合同执行。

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
DAGScheduler、TaskScheduler 和选中输出链路保持；AQE 针对当前原生片段的分区和读取证明进行修订。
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

解码 payload 非空、最多 64 MiB 且不含 NUL；普通单个计数最多 10000，单 Stage Task 数最多 131072，累计计数最多 4000000。query 必须与调用者预期身份一致，Schema/枚举、依赖拓扑、端口布局、完整读取域和输出动作继续由共享校验器重验。encode_plan 也经过同一 decode 校验，可返回独立解码图供 writer 使用；不能把一份结构可读文本当作有效恢复凭据。

要查看或改变计划应通过公共 API 和规划链路，不直接改写持久文件。旧格式字段顺序和条件分支的精确实现由本节链接的 codec 维护；历史快照仅保存当时示例和验收。

## AQE 与内存权威

当前执行态仅在 master 内存中维护，不提供查询重启恢复。计划 codec 仍用于通信、诊断和初始摘要，活跃 AQE 候选移动进入不可变版本并校验；输出文件不能授权恢复或新的 Attempt。AQE 候选以活跃图、有效生产者 generation 和已选结果校验后安装，不等待持久修订。详见[master 设计](../../design/master.md#45-aqe-的持续迁移与验证边界)。历史持久链格式和旧反例仅为历史证据，不是当前支持承诺。


## 原生 RowLocal 的分支窄依赖

原生 RowLocal 输入新增对既有 Narrow/read_group 的受控使用。每个逻辑分支组引用一个生产
Stage/端口；组内读取块不重复，跨 Task 合起来覆盖该生产端的全部输出。UNION ALL 的不同
分支通过 read_group 区分，不能因计算片段使用同一个输入端口而混淆数据集；单个 Task 仍只执行
它固定的父分区。共享 CTE 消费者沿相同生产端建立独立依赖，选中 Attempt 与失效恢复仍由 master 维护。
没有新增持久化字段，使用既有分组读取格式；HashDistinct 片段另由 Task13 能力标记。

### 执行计划 v18：统一 Hash 键

复合 Hash 键使用自 v18 起的键列表格式。整张执行图按[版本表](#编码格式与兼容)选择保存格式。Exchange 与所有生产 Task 的完整布局必须一致，消费端逐端口核对完整键顺序、桶域和块覆盖。运行时只保存 `key_fields` 列表；Task 文本和 Protobuf 同样直接传递键列表，计算能力版本门禁不变。见 [Task 复合 Hash 键](task.md#task-v34-复合-hash-键)。

## Worker 直接读取来源

PlanInput 携带 Worker 可读URI、选中生产分区、显式空源或共享Exchange域，不含master本地文件成员。来源记录保留 `uri`/`producer`/`empty` 及可选range，执行计划自 v23 引入 `shared_shuffle`，[现行保存版本](#编码格式与兼容)均显式保存该字段，旧计划的 `file` 来源在解码时明确拒绝。普通本地路径由来源 lowering 固定为 file:/// 绝对路径，传给 Worker 直接打开；不存在 master 补传回退。固定版本、范围、重复来源的袋重数和 Shuffle 选中输出合同保持。

全图校验的累计元数据预算为 4000000；共享输入按实际范围记录计数，逻辑输出块仍按原始 map×bucket 布局计数；不改变单 Task 或普通 gRPC 消息上限。共享机制与验证边界见[Shuffle 依赖](../../design/execution/shuffle.md#shared-shuffle-dependencies)。

Cartesian 分区对按左右分区位置的商/余数映射，单 RDD 域和单 Stage Task 数最多 131072；全 RDD 分区元数据最多 4000000。该边界允许 256×512 个实际任务，保留完整分区对覆盖校验、普通 Exchange 桶数和单 Task 字段上限，不改变并发资源准入。乘积在分配前以 64 位计算并检查。固定依据为 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `CartesianRDD.getPartitions/getDependencies` 与 `RDDSuite` 的 Cartesian/溢出测试；本项目保留更小的有界容量，未采用 Spark 的 Int.MaxValue 数组上限。

## 执行计划 v23 共享 Exchange 读取

<a id="plan19-共享-exchange-读取"></a>

[现行保存版本](#编码格式与兼容)均保留共享读取及表写入匹配行统计字段。每个输入在原 source range 后增加 `shared_shuffle <0|1>`，存在时紧跟 `map_begin map_end bucket_end`，随后保留 Parquet 字段映射。原 `producer` 指向生产 Stage/输出端口、map_begin 对应的稳定 Task ID和 bucket_begin；map/bucket 均为半开区间。map 域由生产 Stage 的 Task ID 排序得到，同 Exchange 读者共享，不在每个输入重存 map 列表。

共享输入只用于整块 Exchange，必须无 URI/empty/source range，端口 Exchange 身份、Schema、map anchor、区间、覆盖和布局均校验。不能混用平铺块与共享域来绕过同一依赖的完整性证明。coalesce/skew/broadcast 的范围证明见[共享 Shuffle 依赖](../../design/execution/shuffle.md#shared-shuffle-dependencies)。容量沿用单项10000、每 Stage Task131072、累计4000000及64 MiB；范围标量受同一现有域上限约束，逻辑输出块预算不变。

## EXPLAIN 展示边界

<a id="explain-display-boundary"></a>
完整降低后的 EXPLAIN 使用 Stage/Exchange 摘要：保留`LEMO_PLAN 1`头、结果Stage、计算format/scope/所需Task协议、真实`task_count`、输入记录与逻辑Shuffle块计数，按输入端口/Exchange/生产Stage聚合读取关系，并汇总输出布局。共享读取的`map_envelope`/`bucket_envelope`（文本为`shared_read_envelope`）是范围外包络，不代替完整覆盖证明，不能据此认定区间内无缺口。生成该摘要前先编译、校验并接纳完整不可变计划。摘要和截断不改变执行计划编码、Task 绑定或容量、Schema、依赖检查。等待执行期准备的物理树按[只规划解释](frontend-master.md#planning-only-explain)展示。

总描述预算最多480 KiB，低于服务原有512 KiB回复守卫；查询上下文描述使用同一构造器的32 KiB预算，不再先生成全文再硬切。构造时按完整记录接纳并预留截断提示空间，超出时明确`description_truncated`及未展示Stage数。每Stage最多展示64组输入、64组输出、64个Exchange/读取组；额外记录计数仍完整统计并标出省略，源码中的这些展示预算不改变运行容量。

融合 Stage 的 `region_topn` 从校验过的默认计算读取子节点的 TopN 角色、上限及偏移。每 Stage 最多展示 16 条并标出省略，继续受总描述预算约束。带界分页测试据此查询局部候选，并以实际结果和 Worker 发布记录核对运行域。

Stage/Exchange摘要优先；随后展示Task样例，全局最多16个、每Stage最多2个，详情总计最多16 KiB、单Task最多2 KiB。每个样例最多8个输入/输出端口、每输入端口4条记录；字段只展示最多256字节编码前缀（另加引号/省略标记），键最多8项，长字段/列表及未展示Task有显式提示。路径与字段使用可打印ASCII及字节转义，避免NUL、换行或被截断的多字节路径破坏PG文本。Task样例不应作为真实并行度；控制台、PG协议/AQE及分布式测试改读`task_count`、`input_summary`和`task_id_envelope`。源Stage由摘要的`source_records`识别，父依赖由`producer_stage_id`识别，不根据尾部样例的相邻位置推断；被截断而缺少计数的控制台Stage显示未知；查询总Task数取头部完整总计，不能累加被省略后的Stage子集，页面明确提示摘要省略。完整结构化计划继续保留在执行图，文本不是执行/恢复协议。

上游固定为Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际读取`TreeNode.treeString`/`generateTreeString`、`StringUtils.PlanStringConcat`与字段截断helper，以及`TreeNodeSuite`的plan长度/零预算、`StringUtilsSuite`的长度计数/字段省略测试。采用字段和总长度预算、预留省略提示、诊断文本截断不改变执行树的机制；lemo按Stage/Exchange/共享读取域汇总，并以UTF-8传输字节及ASCII转义预算适配现有C ABI，不复制JVM对象或配置默认值。未运行上游测试。

2026-11-10 的 [SF1000 Q2 只规划验收](../../design/planning/operators.md#sf1000-q2-task-input-validation) 中，PG 成功返回 11646 字节的完整 EXPLAIN 展示文本，摘要保留 9 个 Stage、2308 个 Task 和 3073 条共享读取记录，调度日志为 0 字节。同期聚焦验证覆盖描述预算、PG ABI、查询上下文和直接消费者，并单独检查了控制台在整 Stage 省略时的展示。该次验收的范围限于规划与展示。


Plan24 在表输出中保存 `count_matched_rows`。终端计算多出一列 BOOLEAN，Worker 去掉该列后写出目标 Schema，并在关闭回执记录实际命中行数。普通计划继续用既有格式。

带显式表存储 Schema 的保存计划使用版本32，在头部 `features` 行保存 cache、partition spec、multi-field spec 的存在位，并在 TableOutput 的逻辑 Schema 后保存 `table_storage_schema`。其余字段仍复用对应现有合同；非法的 multi-field/non-partition 标志组合拒绝。旧版本不能解释新载荷，需配套制品重新编译；既有不带该字段的计划保留原版本和解析行为。该描述仅用于固定表版本的实际物理类型，不改变查询输出逻辑 Schema、Stage 图或选中 Attempt 权威。
