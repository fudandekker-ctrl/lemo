# 批处理 SQL 分布式执行主链路推进

状态：进行中。起点 `8672ead`；独立 worktree，分支 `codex/global-task-scheduling`。本地按完整行为提交，不合并 main、不推送。

本记录维护实施与交接，架构权威仍为 [总体设计](../design/README.md)。参照固定 Apache Spark v4.0.1 源码，保留当前 SQL、来源、Catalog/TM、Registry、固定快照及输出发布语义；不扩展完整 Spark API、SQL 语法、通用持久缓存、FAIR、推测执行、自动部署/扩缩容或 master HA。

## 整体范围

1. 调度：取消/发布、旧 Stage/Attempt 回复、未知资源预留、异步工作与销毁边界。
2. 扫描：文件大小与打开开销、小文件合并、格式合法的大文件范围；分清文件、Split、逻辑分区、Exchange 桶和任务。读取范围必须有固定 DuckDB/格式能力依据。
3. Shuffle：有界并发读取、预取、暂存磁盘准入、取消、FetchFailed 与释放，保留 Worker 直传及唯一有效输出权威。
4. AQE：有效物化统计、下游任务与读取调整、版本/generation 围栏、失效重算；先合并小分区，再做保持语义的倾斜处理。
5. Join：常规入口静态选择、合法运行时切换、Worker 广播复用、容量和释放。
6. 结果：减少 Master 集中下载与重复物化，保留有界批次、游标、取消、租约与恢复。

以上均须接入实际执行路径；文档或接口本身不构成能力完成。

## 当前进展

调度基础由 [全局调度记录](global-task-scheduling.md) 交接。当前收紧两个边界：

- `TaskSchedulerQuery::detach` 在等待异步工作前撤回所有待派发 FIFO 资格，避免仍存活的已停止上下文阻挡其他查询；已派发或状态未知的资源预留仍由原账本负责确认与释放。
- 托管 `poll` 累积尚未消费的 Worker 失联通知，重复 poll 不再覆盖旧批次。正常 DAG 仍按 poll 后立即 take_worker_losses 的顺序消费。
- 在 `master_control` 中增加持锁提交后立即 detach 的检查，排除派发时序假设，覆盖上下文仍存活时撤回及重复 detach。

扫描完整文件分组已接入正常 typed GraphBuilder，因此覆盖常规 scan/aggregate/join、BoundPlan v1/v2 和 v3 实际来源绑定。Master 用只读 file_size 获取本地文件大小，稳定降序后 next-fit 分组，默认目标 128 MiB、每文件打开成本 4 MiB；底层规划函数可传入其他阈值，尚无查询配置字段。加法饱和处理，超目标完整文件单独一组；未知/远端/空来源各自保留一组。文件大小不改变固定文件集合或快照，不构成对象版本验证。

分组经 source_partitions → StagePlanner Source 输入端口 → Worker 多路径 read_parquet 交接，复用现有协议和检查点。扫描逻辑分区变少，Hash Exchange 桶数保持原有独立配置。显式 legacy SQL 的 source_dataset 保留旧的一文件一分区契约。新增规划检查覆盖降序稳定性、打开开销、超大完整文件、未知/远端/空来源，以及普通扫描/聚合入口；没有执行检查。

参考固定 [Spark v4.0.1 FilePartition](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala) 的大小与打开成本分组机制。[PartitionedFileUtil](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/PartitionedFileUtil.scala) 的范围划分不能直接套用到当前 Parquet 读取器。

后续将 `TableDefinition::file_statistics` 作为固定来源适配的逐文件规划提示：普通文件发现保留已有 footer 统计，外部 Iceberg 扫描以 canonical identity 保存已有 footer 统计，内部表扫描保留 snapshot 中的 rows/bytes。GraphBuilder 将它交给完整文件分组；优先采用固定来源元数据，未知本地文件才 file_size，已知远端对象也可分组。不会为了取得大小在 master 引入 DuckDB。重复文件输入仍保留 bag 重数，逐文件元数据只存一份。公共 BoundPlan v3 拒绝携带这些物理绑定；大小提示来自执行时已固定来源。

新增未执行检查覆盖带/不带远端大小的分组差异、正常远端扫描入口，以及来源扫描保留逐文件统计。当前没有实现大文件范围拆分、并行度导出的自适应目标或完整扫描配置传递，第二项仍未完成。

### 固定 DuckDB 范围读取源码依据

只读检查固定依赖归档 `.deps/duckdb/v1.4.3-source.tar.gz` 中 `extension/parquet/parquet_reader.cpp`：

- `ParseSchema` 在 file_row_number 开启时加入 BIGINT 生成列，已有同名列会拒绝。
- `ParquetColumnSchema::Stats` 对 FILE_ROW_NUMBER 计算每行组的累计行号上下界。
- `PrepareRowGroupBuffer` 对过滤条件检查行组统计，判定 FILTER_ALWAYS_FALSE 时设置 offset_in_group 为 group.num_rows，返回而不初始化该组的列数据读取。

因此行号过滤有源码支持的行组裁剪路径，不能据此直接宣称已经实现分布式范围扫描。仍需固定 footer/行组边界元数据、每输入范围的计划/检查点/任务编码、Worker 单文件过滤与隐藏生成列、同名列退避、取消/恢复及覆盖无遗漏无重复的检查。内部表 snapshot 目前只有整文件 rows/bytes，没有行组边界；本批先贯通已有逐文件元数据，没有以 LIMIT/OFFSET 或重复全文件扫描冒充拆分。

行组元数据准备已补充：`parquet_row_groups` 通过 DuckDB `parquet_metadata` 仅读取 footer，以 row_group_id 聚合每列重复的行数和压缩字节，顺序计算 row_start，核对连续 ID、列间行数一致性、BIGINT 行号上限和固定来源总行数。最多保留 10000 组，超过上限清空范围提示并保留整文件读取能力。普通文件发现和外部 Iceberg 扫描复用已有元数据连接；内部表适配为达到 128 MiB 的文件使用短生命周期元数据连接取得 footer。该开销发生在来源适配，不在 master 规划模块加入 DuckDB。

`TableDefinition::file_row_groups` 以固定文件/对象身份保留范围提示，公共 BoundPlan v3 禁止夹带该物理元数据。三个适配入口只为达到默认扫描目标 128 MiB 的文件查询行组；小文件继续合并。没有修改内部持久 snapshot 格式，行组提示在固定文件上查询后与 snapshot 的行数核对；已有对象不可变与版本确认契约仍必须成立。新增未运行检查覆盖真实多列、多行组 footer 的连续覆盖和行数不匹配拒绝。

**这是范围扫描的元数据准备，尚未生成范围 Task。** 下一片将这些边界接入 PlanInput、保存计划、TaskInput、检查点一致性核对及 Worker 读取，避免范围在恢复时退回整文件。

### 范围任务交接切片

后续代码已接通元数据到执行路径：GraphBuilder 将达到目标的大文件按连续行组的压缩字节组织范围，每范围单独一个源逻辑分区；只有至少两个范围才采用拆分。每文件逐组核对连续 row_start 和固定总行数，零行组不产生空范围；原始文件重复输入分别展开。大小写不敏感的 file_row_number 冲突、范围总数预算不足或不足两个范围时保留整文件。

`PlanInput`/`TaskInput` 增加半开范围，计划仅在存在范围时使用 v5，Task 仅在存在范围时使用 v3；无范围仍写原版本。类型化读图可包含原 WriteTable 终端，表提交语义不变。范围不允许生产输出、空输入或旧 SQL 操作使用。正常网络请求、本地 CLI 请求和 plan_task_spec 均传递范围，Attempt 恢复逐输入比较保存计划与请求范围。Worker 保留下载后的范围，按每个文件分别开启 file_row_number、过滤、检查物理 Schema 并投影原列，多个范围/整文件经 Union ALL 组合。

Worker inventory task_protocol 升为 3，Registry 要求 3，避免给旧节点派发会丢失语义的新任务；Result 和远程封装格式不变。相关 fixture 同步维护。新增未运行检查覆盖正常远端扫描三个范围的连续覆盖、计划/Task 编码往返、零长度范围与坏元数据拒绝，以及 Worker 范围/完整文件组合保留重复行和 NULL。

限制：没有改写完整文件 RPC，本地源范围任务可能分别下载同一完整文件；原生 URI 使用已有远端读取路径。DuckDB 行号统计的上界为保守值，过滤可额外读取边界行组，不宣称精确 I/O 或性能收益。当前范围生成依赖来源适配提供 footer 元数据；直接只给路径且未做来源发现的便利构造器只有完整文件分组。扫描配置传递与并行度自适应目标仍待实现。此切片只做源码/差异核对，未编译、未执行检查，不能据此宣布第二项验证完成。

## Shuffle 并发读取与输入暂存切片

参考固定 [Spark v4.0.1 ShuffleBlockFetcherIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala) 的有界请求与任务退出清理职责；本实现仍是完整 Parquet 文件后端，不宣称实现 Spark 的流式反序列化、内存块或全部每地址限制。

WorkerServer 通过原 ShuffleReader 统一下载输入，单任务最多 4 个短生命周期预取线程，所有任务共用 Worker 级 4 个读取许可；原执行槽位上限 64，预取线程数量也受其约束。每个许可覆盖主地址及已有镜像回退。一个文件失败时停止本批后续派发，在途读取检查停止状态，等待全部线程退出后保留首个失败及输入编号，沿原 FetchFailed 到 DAG 修复路径交接。URI 与空源绕过文件下载。

同一 Worker 持有独立输入暂存账本，默认 8 GiB，由启动环境 `CSPARK_SHUFFLE_STAGING_BYTES` 调整。按任务完整输入集合先预留，禁止部分持有再等更多字节；自身超过预算立即失败，容量不足等待并每 50 ms 核对取消/停机。下载前还检查文件系统可用字节，但不是跨进程磁盘硬隔离。Reader 只用每在途请求 64 KiB 流缓冲；暂存包括下载临时文件和完整输入，不含 URI 缓存、DuckDB spill、输出或 publication 恢复文件。

成功、异常及取消都在读取线程退出和计算使用结束后移除私有 inputs，再归还暂存许可。删除失败时许可留在原 Attempt 去重条目中，查询 reap 成功删除任务目录后才随条目释放；账本在所有条目/线程之后销毁。消费者副本回收不触碰生产者对象、Tracker 选择和未知预留。

通用 RpcClient 增加可选取消回调，连接前、64 KiB 收取循环和最终 rename 前检查；取消清理 .download，不把中途字节当完整输入。单次连接/收取仍最多等待原 3000 ms 超时，不声称即时打断阻塞 socket。按来源传输时间计入失败及 fallback 工作，并发后时间为各文件之和，批次 input_fetch_ns 保留墙钟；逻辑字节仅在完整成功后计数。

新增但未运行检查：预算拒绝过大任务、许可释放后复用、等待时取消、多文件批次完成、批次 FetchFailed 编号保留及传输一块后取消的临时文件清理。没有运行构建/测试/基准。尚未实现下载与 DuckDB 消费重叠、每来源地址独立配额、输入复用缓存或完整磁盘配额遥测；不把本切片宣称为整个第三项完成。

## 常规入口静态 Join 选择

源码核对 AQE 的现状：OutputTracker/MaterializationState 已将完整有效选择绑定 generation，StageStatistics 保存 query/plan digest/选中 Attempt/各端口桶统计；StageOutputTracker 和 StageExecutionState 仍依赖静态任务集合及保存计划。仅改 DAGScheduler 内存任务数会使输出验收、下游 ProducerPartition 和恢复契约冲突。AQE 尚未形成任务映射持久化及失效修复闭环，需要沿现有计划权威补齐，不能以统计存在视为完成。

先将既有静态 Auto 策略接入所有普通入口：四个 master 规划默认参数、CLI compile_sql 和命令参数默认值从 Shuffle 改为 Auto；旧单来源 BoundPlan 明确接受 Auto，显式 BroadcastRight 仍拒绝非 Join。常驻计划服务、内部表、外部表的执行组合均经 lower_bound_plan/compile_sql 继承该默认值。显式 Shuffle/BroadcastRight 覆盖以及保存计划恢复保持原规则。

参考固定 [SparkStrategies.JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) 与 [JoinSelectionHelper](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala) 区分显式策略、统计阈值和 Join 语义支持。cspark 继续使用自己的右侧 8 MiB/100000 行/64 MiB 复制量上限，不声称复刻 Spark 全部选择或支持左侧广播、其他 Join 类型。范围/小文件分组后的实际 probe 任务数用于复制量估计。

新增未运行检查覆盖默认 LogicalPlan、普通 SQL、公共 BoundPlan v3 会选广播，以及显式 Shuffle 仍生成 Hash Exchange；单来源 BoundPlan 的既有默认调用覆盖 Auto 接纳。未编译、未运行测试。运行时切换、Worker 广播复用/容量/释放和 AQE 均仍待完成，整体目标不收口。

## AQE 小分区合并规划准备

新增纯规划函数 `coalesce_result_partitions`，参考固定 [Spark v4.0.1 CoalesceShufflePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala) 将物化规模转成消费读取映射的职责。当前实现不是空接口：从完整 Materialization 块重新构造并验证各生产 Attempt 清单、统计及计划身份，再按目标字节将原消费任务组成更少的任务，保留全部 ProducerPartition 和输入端口映射，最后验证整个候选执行图。

首片限定无后续 Exchange 的最终类型化 Stage、单 Hash 输入、Single 输出。逐行链可合并；聚合只允许单列分组且与父 Exchange 键一致，聚合前仅可有保留 Schema 的 Filter。全局聚合、重算分组键、多个聚合嵌套、Join、Union、多输入和表写入不在本函数当前支持范围内，不据此缩减整体目标。字节目标默认 64 MiB，同时保留单任务 10000 输入上限，不重新分桶。

候选返回原计划摘要、query、生产 Stage/generation、完整选中 Attempt 集合及新旧任务分组。后续激活必须在对应消费 Stage 从未提交/无选中输出时持久化，并核对仍为同一有效物化；失效和恢复按同一计划权威处理。**本批尚未接入 DAGScheduler，正常查询任务数不会因此改变，AQE 尚未生效。** 下一片补计划激活记录、Tracker/lifecycle 定义交接和检查点读取，再接正常阶段推进。

新增未运行检查构造真实类型化聚合计划的完整选中清单，检查四任务合并为两任务、候选计划编码往返、无合并收益、统计篡改、缺块和 generation 缺失的拒绝。未编译、未运行验证。

## AQE 首次激活与恢复接入

最终消费 Stage 的准备回调已接正常 DAGScheduler：在父 Stage 完整选中/commit 后、最终 Stage restore/missing/begin 之前，查询协调读取同一 OutputTracker 的 Materialization 并生成候选。持有原调度上下文状态锁完成来源核对和激活，避免与选择/失效并发改写；先不可变发布 result-coalescing.plan，再更新 Tracker 的定义缓存和 StageExecutionState 的任务集合，最后按新定义派发。没有改写原 execution.plan 或另外建立输出选择权威。

激活记录保存原文件摘要、query、producer Stage/generation、选中 Attempt、目标字节和有效执行图。恢复先载入原回执，按原始计划重验统计并重放合并，核对有效图，再按有效图建立任务身份和验证历史请求。缺失/伪造来源、坏映射、错误 query/digest 和尾部内容拒绝。未发布 tmp 不参与授权。当前只允许新查询的最终阶段在首次轮次前激活一次，恢复不重新优化；保存映射在后续 FetchFailed 修复中保持语义有效，新的输入仍绑定当前选中生产 Attempt。旧回执允许作为历史变换证明，数据复用仍需现有远端可用性/摘要检查，不能靠旧 generation 恢复结果。

源码核对同时修正上一片的范围判断：普通聚合会在 Aggregate 后保留验收物化边界，最终 Stage 往往是 Narrow Project，而非 Aggregate 直接读取 Shuffle。规划器现在也支持这类纯逐行最终消费的物化分区合并；没有融合掉 Aggregate 验收或重新分组。**这通常只减少最终消费任务，较早的 Shuffle 聚合任务合并仍未实现。** 直接 Hash 聚合的同键合并支持保留；Join、非最终 Stage、倾斜与运行时 Join 切换均待后续。

StageOutputTracker 的计划定义改为自有缓存副本，避免可变查询局部计划退出后留下引用；其内部 MaterializationState/OutputTracker 只允许修改无选中输出的结果任务，其他计划字段必须编码相同；lifecycle 还要求 round=0、父依赖不变。Shuffle 注册、父统计和选中数据不因消费任务改写而清空。

新增未运行检查：不可变激活记录重放、缺失来源回执拒绝、失效回执仅作历史证明、尾随破坏拒绝、更新任务定义不丢父物化；网络聚合 fixture 增加实际最终任务数减少与统计核对，统计检查读取有效计划版本。尚未执行构建或任何检查程序；运行、崩溃及真实失联组合未验证。

## Shuffle 聚合与后续消费链合并

后续将纯规划从最终阶段推广到指定消费 Stage：同键单输入 Hash 聚合按完整有效 Map 物化字节分组，若该阶段到最终结果只有无分支的纯 Filter/Project、一对一 Narrow、Single 输出链，则逐级同步修改任务与生产引用。原聚合验收边界不融合、不删除；每个合并输出只被对应下游合并任务读取一次。遇到分支、多输入、后续 Exchange、Join、嵌套/全局聚合或非同键聚合返回不支持，不以错误合并继续执行。

正常 DAG 准备回调改为逐未执行 Stage 尝试，采用第一个可完整改写的消费链，每查询仍最多激活一次。`CoalescedResultPlan` 保存 consumer_stage 与全部 revised_stages；MaterializationState/OutputTracker 只允许所列阶段改任务，其他计划字段必须逐编码一致，已有父物化保留。StageExecutionState 先核对整条链所有 round=0、父依赖不变和任务唯一，再更新任务集合；任一级已尝试或有选中/待交接输出均拒绝。恢复路径不重新选择分组。

不可变 result-coalescing.plan 升为记录 v2，加入消费 Stage，保存/读取都核对传入基线与真正 execution.plan 的 query 和内容；重放从同一选中回执生成整条链映射。旧 v1 仍按最终 Stage 重放。文件名沿用，不另建输出权威或覆盖旧记录。

新增未运行检查涵盖 Shuffle 消费与后续逐行链均四任务变两任务、后续只读一次合并输出、v2 持久映射重放、已有父物化保留、已物化/已开始阶段拒绝改定义；网络聚合 fixture 同时要求 Shuffle 聚合和最终任务减少，而非只检查最后投影。未启动构建、测试、基准或运行验收。Join、倾斜、广播缓存、运行时策略切换、结果交付及余下扫描配置仍继续推进，整体目标不收口。

## 双侧 Hash Join 合并规划准备

新增 coalesce_join_partitions：两侧 Materialization 必须来自同一 query/原计划摘要，并分别从完整块重验清单和统计；要求同桶数、相同键类型的 Hash Exchange，Join 只能是单个普通等值 InnerJoin，输入到 Join 只允许保留 Schema 的 Filter。每个原消费任务左右桶集合必须一致，按双侧块字节总和形成共同分组，再逐端口完整合并输入。NULL/重复行仍交既有等值 Join，等键必在同一 Hash 桶，不额外去重。

聚合、Union、多 Join、Broadcast、多键或非等值情况不进入此变换；后续无分支纯逐行 Narrow 链复用已有重映射，不融合 Join 验收。候选增加第二侧 stage/generation/选中 Attempt 绑定。**本批只完成双侧候选，尚未接正常阶段推进；单源持久接口明确拒绝 secondary_source，避免漏存右侧来源后派发。** 下一片扩展同一不可变 journal 和恢复证明，再接正常 Join 准备回调。

新增未运行检查：四个 Join 消费任务成对合并为两组、每组两侧桶集合相同、后续引用更新、无合并收益、右侧统计篡改/缺块/跨计划拒绝，以及交换右侧桶造成配对错误时拒绝合并。所有改动未编译、未运行验证，整体目标保持进行中。

## 双侧 Join 激活与恢复（2026-10-24）

正常 Coordinator 准备回调已按 Join 两个子树的 Input/Filter 端口取得左右有效 Materialization，并在同一调度状态锁内生成、重验和持久发布成对合并。只有两侧齐全且候选成立才交接全部未派发修改阶段；原物化验收、输出选择、任务轮次和当前生产输入绑定不变。Broadcast、复杂输入和阶段内聚合仍不进入此变换。

同一不可变 journal 增加 v3：沿用 v2 的消费阶段及第一侧证明，追加第二侧 Stage/generation/选中 Attempt 后保存有效图。保存时核对第二侧与候选完全一致；恢复分别查两侧原选中回执、重验完整统计，再重放 coalesce_join_partitions 并核对有效图。任一侧缺失、非法 generation、缺少 Attempt、缺块或跨计划无法授权派发。单源记录仍写 v2，v1/v2/v3 均可读。历史回执仍仅证明原决策，后续读取/修复采用当前有效生产输出。

新增未运行检查：双源记录保存/重放、不给第二侧拒绝、第二侧 generation 不符拒绝、缺右侧回执或完整块拒绝；真实网络自 Join fixture 显式走四桶 Shuffle，要求成对 Join 任务减少、v3 记录及有效版本统计，并与原袋语义结果对照。未运行构建、测试、基准或运行验收。Join 后融合聚合、倾斜、运行时广播切换、广播复用、结果交付及其余扫描配置仍在目标内继续推进。

## 广播来源证明与校验（2026-10-24）

开始广播复用前先补明确的输入契约：正常 make_request 从 Broadcast 端口派生平面索引，从现有 ShuffleBlockResolver/OutputTracker 同时取位置与已选 SHA256，不把所有 Exchange 文件当成广播。RemoteTask 增加索引→摘要，非空时写外层 v7；Task 协议和原 v1–v6 编码保持。v7 采用来源分类/registration 结构，追加广播列表，强制 LocalPlan、完整 Exchange 块、合法唯一索引和摘要，不与 native_write 混用。

Worker 在原预取批次内校验标记块的字节及摘要；失败在成功计量前转为带原索引的 ShuffleFetchFailure，沿原 FetchFailed 路径修复。恢复核对索引确属保存计划的 Broadcast 端口，且摘要等于具体选中生产者回执。旧未标记请求可以按旧路径读取，不获得复用资格。inventory/Registry 改为 Remote 7 准入，相关 Worker fixture 同步更新。

新增未运行检查覆盖 v7 编码往返、非法索引/来源/摘要拒绝、下载摘要通过及不符时不计成功且保留输入编号。**这一片还没有缓存或下载去重**；下一步实现 Worker 临时广播条目的并发归并、容量、引用租约及查询关闭清理。未编译、未运行测试或验收，整体目标不收口。

## Worker 查询内广播 payload 复用（2026-10-24）

BroadcastInputCache 已接正常 execute 输入准备：只接纳 Remote v7 明确索引/摘要，以 query、源 endpoint、选中块 key、bytes、SHA256 为键；同块并发请求共用 loading 条目，首个读取取得原 Worker 共享读取许可、下载及校验后发布，其余等待并可取消。失败读取清理私有候选，等待者不继承首个任务的取消状态，可走原私有下载；不缓存失败 payload。

默认 256 MiB，可用 CSPARK_BROADCAST_CACHE_BYTES 设置，0 关闭；最多 4096 条目，容量含在途候选。满、过大或 metadata 达限时直接绕过缓存，避免等待被别的活动查询持有的容量。每个消费任务持有共享租约，直接读取 Worker 私有副本，不再为该共享文件重复预留任务输入暂存；普通和绕过输入继续原预算/校验。预算不含输出、URI 缓存或 DuckDB spill。

原 query close/reap 在所有活动任务退出后回收该查询条目；租约尚在或删除失败时不释放相应字节、不返回完整关闭。缓存根必须是新的私有目录，Worker 结束先停止/等待任务，再移除本会话缓存。缓存只承载可重新取得的查询内 payload，不提供跨查询持久缓存，不改变 OutputTracker 或原生产者对象，也不复用节点内 hash table。新生产 Attempt 或不同摘要用不同 key，不误命中旧副本。

参考固定 [Spark v4.0.1 TorrentBroadcast](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/broadcast/TorrentBroadcast.scala) 的本地副本/同身份读取归并及消费释放职责；本实现没有移植分块 torrent 传播、反序列化对象缓存或第三方广播服务。分类字节继续是逻辑消费，缓存命中不代表新增网络流量，实际传输可另看 transport stats。

新增未运行检查使用下载前门闩让同查询 follower 等待 leader，核对单个共享 payload、租约阻止删除、查询隔离、满预算绕过及查询释放后容量复用。未启动构建、测试、基准或业务运行，运行/关闭/故障组合仍未验证。运行时 Join 策略切换、倾斜、结果交付和其余扫描配置继续推进，整体目标不收口。

## 单文件结果直接交付与最终下载取消（2026-10-24）

Coordinator 最终下载仅对普通查询的 result_port 进行，表写入保持完整清单。下载使用已有 transport 取消回调，在连接前、每个 64 KiB 分段及临时文件改名前检查；取消仍进入原查询终止清理，不把取消当成输出丢失重试。

当最终 SQL 精确等于 SELECT * FROM input，且该端口只有一个已校验 Parquet 文件时，不创建额外 DuckDB 实例或重写编码。以私有下载文件的硬链接准备原 result.tmp.parquet，文件系统不支持时退回不覆盖复制；持久回执和最终只读不可变复制仍走原发布流程。终态锁内再次核对取消，原 Publishing fence/receipt/恢复路径不变。空行结果同样是有效 Parquet payload；多文件及非恒等最终 SQL 仍走原物化路径。源文件与临时链接仅为查询私有暂存，不成为新的输出权威。

新增未运行网络 fixture 覆盖带 NULL 的普通结果和空结果：袋语义对照、最终字节/摘要等于唯一选中下载、未创建最终 DuckDB spill 目录、发布后拒绝取消。参考固定 Spark v4.0.1 SparkPlan.executeCollect 与 executeToIterator 的集中收集/分区迭代区别；本片仅消除单文件重复编码及无关端口下载，尚未减少所需结果端口的集中传输，也未实现远端分区游标。发布阶段原有不可变复制仍保留，不能宣称零复制或性能改善已验证。

未运行构建、测试、基准或业务验收。后续继续多分区结果交付、运行时 Join 切换、倾斜和扫描配置，整体目标保持进行中。

## PG 分区结果发布与逐文件游标（2026-10-24）

增加 submit_cursor_plan，已接 PG SELECT 正常入口；INSERT 和旧 submit_plan/SQL submit 保持原契约。Query 身份绑定交付方式，已提交后不能切换；不做未知提交回退。新入口 status token 只用于游标，清单 bytes/摘要不冒充可下载 Parquet。完整契约见 frontend-master-protocol.md。

Coordinator.execute_partitioned 要求恒等最终投影并禁止 WriteTable。最终端口仍经过原下载摘要核对及 FetchFailed 重算，随后逐文件不可变发布到 result-data，按原取消/Publishing/receipt 临界区发布 result-files.txt。最多 10000 文件，有界清单记录 query、固定序号路径、bytes、SHA256。execution.context 保存 partitioned_query；恢复未发布任务保持该模式，隔离未完成文件目录；Publishing 保留暂存清单与 payload。发布恢复不能只确认 marker，还逐一确认文件类型、位置和指纹，不覆盖已有损坏目标。

ResultCursor 增加文件列表，在原批次内顺序跨文件、跳过空文件，先释放上一流再开下一流，每次只有一个 DuckDB 文件流。序号重放、待发行、失败不跳行、batch limits 和关闭中断均沿用。QueryService 仍在注册表锁外 fetch/close，消费租约和释放删除整个查询目录，Worker 输出在完整本地发布后照原流程关闭。不会让清单成为新的 Shuffle 输出选择权威。

维护未运行 fixture：result_cursor 覆盖前中后空分区、跨文件精确重放及后续缺文件后持续失败；plan_service 使用 33 个小文件引用经现有打开开销分为两个任务，校对 132 行/NULL/合计、交付方式冲突、无合并 result.parquet 与最终 DuckDB spill、关闭及删除；checkpoint 覆盖持久模式往返、发布中断重放、清单身份、缺失和同长度修改 payload 拒绝。未编译、未运行构建/测试/基准或 PG 业务验收。

本片消除 PG 多分区结果合并编码；仍先集中下载所有结果、执行不可变文件复制，磁盘容量和首批延迟问题没有因此解决。远端按需读取/保留与恢复、运行时 Join 切换、倾斜及扫描配置继续推进，整体目标不收口。

## 分区结果接管下载文件（2026-10-24）

上一片 result-data 的不可变发布还复制整份下载文件。本片新增 storage.adopt_local_file 并只接 Coordinator 分区结果：调用者必须拥有已关闭、稳定、无其他写句柄的私有文件与目录；源/目标是规范绝对路径，源为普通文件且 link count=1，目标与源在同一文件系统。拒绝符号链接/FIFO/目录、共享 inode、同路径和跨文件系统；不退回隐式复制。

接管先核对源名称和打开 fd 的 inode/dev/size，保护为只读并 fsync，再用 linkat 无覆盖发布，先同步目标目录，之后移除旧名称并同步源目录。目标一旦可见后的删除或同步错误按 PublicationUncertain 上报，不删除目标。既有 publish_local_file 仍复制独立 inode，不改变表写入或通用发布语义。分区 marker 仍只在所有文件摘要复核后按原围栏/回执发布。

崩溃在 link 与 unlink 之间可能留下两个名称。None fence 的分区任务恢复因此同时隔离 result-data/result-files.tmp/final-input，重新下载取得独占文件；Publishing 则继续保留已发布 payload 和临时清单供原发布恢复，不能重新接管或覆盖它们。失败未发布的私有文件仍由原查询清理回收。

新增未运行 storage fixture 核对 inode 不变、旧名称消失、目标只读且单链接、已有目标不覆盖、别名拒绝、特殊文件拒绝及空文件。只做源码/差异核对，未启动构建、测试、基准或运行验收，平台 fsync/故障窗口仍需实际验证。本片消除多分区交付时的额外 payload 副本，仍集中下载并保留全部结果；共享磁盘容量准入、远端按需读取、Join 运行时切换、倾斜与扫描配置继续推进，整体目标不收口。

## 当前服务分区结果共享磁盘预算（2026-10-24）

QueryService 以同一注册表锁管理全服务和各 Query 的 result_reserved，默认总量 8 GiB，可由 QueryConsumptionOptions 或 CLI --result-staging-bytes 修改；0 只接纳零字节 payload。NetworkCoordinator 在每轮最终下载前汇总 final-input 仍保留的全部普通文件（含旧 Attempt 和残留下载），再补足当前候选尚未占用的增量，检查溢出并调用注入的 admit_bytes。回调只增加高水位，原子拒绝超预算的额外申请，不持锁下载，不等消费租约；过期/停止/已取消先拒绝。每轮再按新增字节预检文件系统可用空间。源镜像与 Worker 执行先于本准入，容量拒绝不表示查询没有进行过计算。

分区文件接管不重复占用 payload 额度；查询成功/失败、游标 EOF/Close 不归还，只有既有消费者关闭条件满足且整个查询目录 remove_all 成功后才扣除其全部保守预留。清理抛错保留 Query 与额度，后续可重试释放。诊断添加当前容量/预留文本。失败查询可以按原 Release 或租约过期回收，资源错误以 ClusterQueryError(54000) 保持结构化 PG 错误。

本预算仅覆盖当前服务的新分区结果入口，不包括元数据、spill、源镜像、旧结果文件入口或历史会话。独立 Coordinator 可注入回调；静态手动恢复没有自动接入服务预算，仍作文件大小/可用空间检查。fs::space 是环境预检，其他写入仍可能耗尽磁盘，不宣称操作系统硬配额或跨进程容量权威。

维护未运行 plan_service 检查：小共享预算下原结果读到 EOF 仍占额度，保留多个结果直到新查询在任何结果下载前被 54000 拒绝，关闭并释放原结果后相同规模新查询成功；所有保留目录最终清理。源码核对同时修正上一片 fixture 忽略 service session- 命名空间的路径。只做源码/差异核对，未启动构建、测试、基准或运行验证。远端按需读取、运行时 Join 切换、倾斜与扫描配置仍在目标内继续推进。

## Hash 物化到右侧广播的运行时切换（2026-10-24）

broadcast_join_partitions 复用既有双源完整物化、键/桶配对和安全下游链证明，再在原计划上只改 Join 任务读取：左侧原桶与任务 ID 不变；右侧按生产 task/bucket 排序的全部块复制到每个消费端口，read kind 改 Broadcast，引用原 Hash Exchange。物理校验新增 Broadcast/Hash 组合，但仍要求每任务覆盖该端口全部已声明块，不能只广播一个桶；生产输出、选中 Attempt 权威和父依赖不变。

门槛默认右侧存储字节 <=8 MiB、行数 <=100000、复制字节 <=64 MiB，并保持每任务 10000 输入上限。统计只按被消费端口计，Parquet 空块开销不忽略；没有解码内存测量或性能结论。当前只在原成对合并证明可建立时进入，保留两个以上消费者、普通 InnerJoin/Filter 输入、无融合聚合/Union、无分支纯逐行后续链的限制，不冒充通用 Join/AQE。候选不适用时仍用原成对合并。

Coordinator prepare 在派发前持久发布决策；同一 result-coalescing.plan 增加 v4，在摘要后写明确 broadcast_right 类型，随后原双侧 Stage/generation/Attempt 绑定与有效计划。保存及恢复分别重验双侧、调用同一转换并逐编码核对。恢复固定布局；父输出重算仍由当前 Tracker 选中 Attempt 解析，生成新的 Remote v7 广播摘要标记，缓存身份沿选中块变化，不取旧缓存替代新权威。每查询仍最多一次激活。

参考固定 Spark v4.0.1 DynamicJoinSelection 对已物化 QueryStage/mapStats 的使用与 JoinSelectionHelper 的运行时大小选择职责；本实现没有移植 sort-merge Join、local shuffle reader 或空桶比例启发式，只改现有 DuckDB Join 的数据分发。静态 Shuffle 是初始布局参数，当前没有 SQL 强制策略 hint 契约。

维护未运行检查：纯转换保留左桶并完整广播右块、阈值拒绝、v4 双源重放、缺回执拒绝和不完整 Broadcast 输入拒绝；网络自 Join fixture 从四桶 Hash 起步，要求选中任务数保持、v4 journal、各请求携带完整广播摘要，并继续袋语义/有效版本统计对照。旧纯成对合并 v3 fixture 保留。只做源码/差异核对，未启动构建、测试、基准或业务运行。Join 融合聚合、倾斜、更多 AQE 激活、远端结果按需读取和扫描配置仍继续推进。

## 广播切换保留 Join 聚合与后续拓扑（2026-10-24）

上一片通过 coalesce_join_partitions 取得双侧证明，导致广播虽然不改变任务集合，却被任务合并对聚合/后续 Exchange/分支的限制拦住。本片抽出 join_read_proof：共同核对完整物化、同类型等值键、Hash 桶域、每任务左右桶集合与全部输入块字节。Join 必须支配唯一输出，Join 后只允许单子 Filter/Project/Aggregate；Join 前只允许 Input/Filter；Union、多 Join 或绕开 Join 的输出拒绝。

coalesce_join_partitions 继续在该证明上单独限制无阶段内 Aggregate/输出 Exchange，并按原方式重映射无分支逐行链；不扩大合并范围。broadcast_join_partitions 则直接构造原计划的右读变换，保留左侧桶域、任务 ID、节点内片段、输出布局及全部后续依赖，不再临时构造任务合并候选，也不改聚合验收。每个左桶的有效 Join 行袋不变，因此其后已有的局部/全局聚合链原样执行，不额外创建或删除聚合阶段。这里不保证浮点聚合位级稳定或性能结果。

广播增加全图输入总数检查（沿现有 100000 上限），每任务仍限 10000；复制后的候选超限直接不采用，不能让一次优化把合法原计划变成终态元数据错误。原 v4 格式/重验重放及旧 v1–v3 兼容不变，历史 v4 普通 Join 仍生成相同映射。每查询仍最多一次激活。

维护未运行检查：在合法 Join 片段追加 CountStar，确认广播保留整个 local_plan 和任务数，成对合并仍拒绝，并保存/重放双侧 v4；正常入口新增 Join 按键 COUNT 与全局 COUNT（带重复/NULL 数据）对照，并要求 v4 激活、任务集合不变和有效版本统计。未编译、未启动测试/基准或运行验收。倾斜拆分及必要再聚合、更多 AQE 激活、远端结果按需读取与扫描配置仍继续推进，整体目标不收口。

## 最终 Join 左侧倾斜拆分、配对和恢复（2026-10-24）

参考固定 Spark v4.0.1 OptimizeSkewedJoin 的“按 mapper 范围拆热点桶、复制另一侧同桶”职责，新增 split_skew_join_partitions 并接正常 prepare（优先倾斜，之后广播/合并）。重用双源完整统计/键/桶证明，当前要求最终 Stage、每任务单桶、Single 输出，无 Aggregate/Union/后续 Exchange。桶字节同时超过 64 MiB 目标及较低中位数四倍才拆，按生产 task ID 分组完整左块；不可拆单块不假装细分。新任务继承片段和输出契约，额外 task ID 从原最大值之后分配，额外右桶复制总量最多 64 MiB；候选超元数据/Task ID 上限即不采用。

新增物理读取角色 SkewProbe/SkewBuild，保存计划升 v6（带 v5 range 布局）；普通计划编码维持原版。公共纯校验要求单个保留键的 InnerJoin：左块全覆盖且全局唯一，每任务只有一个桶，右读恰好为对应桶全部生产块，两侧桶域与 Join 键一致。不能借这类读取复制左块、漏右块、混桶或跳过聚合证明。工作线程仍执行普通完整 Parquet 输入，不需新 Task/Remote wire。

同一不可变 AQE journal 新增 v5/skew_left，保存双源 Stage/generation/选中 Attempt，重放相同分组并核对有效 v6 计划。仍每查询最多一次激活，先持久化再换未派发任务集合；恢复没有原回执不能授权新增任务。复制端口生成原 v7 摘要标记，恢复接受 Broadcast/SkewBuild 两种合法来源，Worker 既有查询内缓存/容量/租约继续生效。当前选中 Attempt 仍唯一控制修复读取。

维护未运行合成元数据检查：热点两块变两子任务、冷桶保留、左块唯一覆盖、每任务完整右桶、v6 编码往返、v5 双源恢复、重复左块/缺右块/缺回执拒绝、未达到门槛不拆。仅源码/差异核对，未编译、未运行构建/测试/基准或业务验收；合成字节不是实际 Parquet 或性能证据，真实大文件、Worker 故障和结果对照尚待验证。

第一条倾斜路径实际接入，但尚未覆盖右侧/双侧拆分、单块行组范围、下游引用与必要再聚合。远端结果按需获取、扫描配置及更多 AQE 激活也继续推进，整体目标不收口。

## 最终 Join 右侧与双侧倾斜配对（2026-10-24）

沿固定 Spark v4.0.1 OptimizeSkewedJoin 的同桶左右 split 全组合机制，将候选实现整理为共享分组核心：正常 prepare 调用 split_paired_skew_join_partitions，左右按各自桶规模判断热点，按完整生产块分组后生成全部组对。额外复制准确计入左右因另一侧分组产生的增量，候选总量限 256 MiB，并核对组合数量、Task ID、输入/输出元数据上限。无热点或不可细分单块仍保持原布局。

物理 v7 新增 SkewPairLeft/SkewPairRight，校验双侧块全覆盖、每任务单桶及 Join 键一致。用相同左块集合识别一组，每个左块只能归属于一个这样的左组；每个左组关联的右块集合逐任务互斥，最终恰好覆盖整个右桶。该矩形配对证明保证每个原生产块对只有一次归属，不遍历可能爆炸的生产者笛卡尔积。当前仍只支持终态普通 InnerJoin，无聚合/后续 Exchange。

两侧都绑定当前选中块的 Remote v7 摘要并沿 Worker payload 缓存，避免把被复制的左块漏出校验/复用契约。AQE journal v6/skew_pair 与新物理 v7 一起重放；原 v5/skew_left 保留原选择、右输入顺序和 64 MiB 复制上限，继续生成相同物理 v6 映射，不用新策略解释旧回执。Task/Remote wire 不变，原 selected Attempt/失效重算权威不变。

维护未运行合成元数据检查：右侧单独热点生成两任务、两侧热点生成四任务，逐桶枚举小规模 fixture 的 16 个生产块对恰好一次；v7 编码、journal v6 双源重放、重复配对、缺配对、重叠不同左组及缺原回执拒绝。原左拆 v6/v5 检查仍保留。未编译、未启动测试/基准或运行验收；没有真实大文件、网络故障、数据结果和性能证据。

倾斜聚合再汇总、下游重映射、单块行组细分、更多 AQE 激活、远端结果按需读取及扫描配置仍继续推进，整体目标不收口。

## 非最终倾斜与原聚合消费者收齐（2026-10-24）

当前 prepare 调用 split_skew_join_with_consumers，在原双侧分组核心上允许非最终 Stage 与原 Hash 输出；仍要求 Join 阶段无 Aggregate/Union。新增 output-block 增量按额外任务数乘每任务真实输出桶数计入预算，不把 Hash 子任务当成只有一个文件。

从 task_groups 建立旧生产任务→子任务映射，逐直接消费者展开旧 producer 引用，保留其 port/partition，重建每个输入端口的索引。原外部来源/其他生产阶段不变；消费者的任务集合、LocalPlan、输出和 Stage 父集合均不变，后续更远消费者无需修改。发生展开的直接消费者都加入原未派发交接，输出缓存和 StageExecutionState 继续拒绝已选中/已有轮次的定义变化。

聚合仍由原消费任务读取完整旧任务对应的所有子输出行后计算，不把不同子任务的局部 COUNT/SUM 直接当最终结果。Narrow 可把原一个生产任务的若干子结果收回同一个旧聚合任务；Gather 收齐所有子任务；Hash/Shuffle 保留桶号，跨新增生产任务收齐同桶数据，原分组与验收边界保留。这里没有拆分 Join 内融合 Aggregate，也没有新增部分聚合函数或表写入语义。

新物理 v8 表达非最终/带输出 Exchange 的配对读取，旧 v7 数据明确拒绝此扩展；历史终态布局保持原编码。AQE journal v7/skew_consumers 保存原双侧 generation/Attempt 和有效图，恢复调用原参考计划上的相同展开规则，缺引用或映射篡改不能通过决策重验。旧 v5/v6 journal 固定原终态规则，不能使用新变换重解释。

维护未运行合成 fixture：Narrow、Gather、Hash/Shuffle 后接 CountStar，校对原消费者 Task ID/LocalPlan 保持、每个旧引用恰好展开到所需全部子任务、原输出桶不变、v8 往返与旧版本拒绝、journal v7 重放；Narrow 中单独删一个合法物理引用仍会被 journal 决策证明拒绝。未编译、未启动测试、基准或运行验收；真实网络/NULL/精度和故障组合没有新增运行证据。倾斜阶段内融合聚合、单块细分、多次 AQE、远端结果按需取数与扫描配置继续推进。

## 扫描目标、打开开销与期望并行度接正常入口（2026-10-24）

对照固定 Spark v4.0.1 FilePartition.maxSplitBytes/getFilePartitions，将原 GraphBuilder 固定 128 MiB/4 MiB 改为 master.ScanPlanningOptions，默认值保持原行为。minimum_partitions=0 不推导；非零时按每个来源文件 stored bytes+open cost 的固定总量计算整数商，再用打开开销/至少 1 字节作下界、max_partition_bytes 作上界。未知大小和总量溢出回退最大目标，不把未知远端文件当成空文件。

GraphBuilder 的完整文件分组与已有行组范围共用推导目标；源为空时仍一个空来源，不虚构期望数量任务。旧/新 BoundPlan 与 LogicalPlan、CLI compile_sql 均传入同一参数，普通 sql/explain 和 coordinator-serve 增加三个 scan 选项并在来源发现前校验；PG 固定来源回调、SQL 兼容回调及已接入读取 lowering 采用服务固定配置。非默认配置和每来源目标写入 strategy_reason，原 execution.plan 保存实际任务/范围，恢复不重新选择扫描布局。

没有改变 SQL wire、Catalog/TM 或 Shuffle 桶数。期望数量是提示，不是任务数保证；整文件和行组不可拆时保持原块。适配当前仍主要在 >=128 MiB 时读取 footer 行组，缺元数据不因更小目标补造范围；本地范围 RPC 仍传完整文件，不称网络 I/O 已减少。动态 Worker 默认并行度和 maxPartitionNum 二次重分组未实现。

维护未运行检查：本地/远端成本目标、未知/溢出/非法选项、打开开销下界、LogicalPlan/BoundPlan v1/v3 配置透传、行组 1/2/3 任务变化、Shuffle 数独立及网络入口配置任务对照。源码审计顺带修正此前 plan_service 的单节点 Scan（公共校验要求 Scan+Project/聚合）为 source_binding，以及 network 的旧逐文件数量为实际默认分组预期。所有改动只做源码/差异核对，未编译、未运行构建/测试/基准或验收。其余目标继续推进，不以本片配置交付收口整个分布式执行目标。

## 多阶段 AQE 连续改写与恢复证明链（2026-10-24）

对照固定 Spark v4.0.1 AdaptiveSparkPlanExec 的物化完成→优化余下计划职责，移除 Coordinator 的全查询 adaptive_checked；保留 checked_stages 每阶段首次准备才尝试、recovery/写表模式不重新选策略及全部修改阶段未派发的门槛。第一次仍调用旧不可变 result-coalescing.plan 格式；随后追加 CSPARK_ADAPTIVE_REVISION 1 包装，绑定原 query/计划、前记录摘要和前有效计划摘要，内层沿用已实现单源/双源转换证明，不另设输出选择权威。

写入先重放已提交前缀核对 current，再持久化追加记录后改缓存和生命周期；创建 adaptive-revisions 后先 fsync 查询目录，避免记录文件虽同步但新目录入口未持久。恢复从原图连续重放全部记录，用各步当时图重验物化清单和变换，最终有效图再交给原请求/输出恢复核对。连续命名、类型/字节、query/root/previous/before 摘要均严格核对；未发布 tmp 和严格命名的发布暂存不授权调度，缺首记录、断号、缺回执或尾部篡改拒绝。

版本链限制共 64 次（首条+63追加）、每文件 32 MiB、记录总 64 MiB；达到追加预算不激活新候选，继续当前有效图。运行时从已验收 Materialization 构造暂存证明副本，按完整 Attempt 身份去重，最多 100000 清单/编码字节 64 MiB；避免为了追加而扫描正在并发写入的任务目录。副本仅校验历史决策，实际文件读取始终通过当前 Tracker，恢复仍要求磁盘原选中回执。重放构建身份索引，避免每个源回执线性扫全历史。

维护未运行 fixture：先合并中间聚合和后续链到两任务，再根据新物化把最终读取合并到一任务，核对追加存在及完整重放；缺后一步源回执、用旧 current 再追加、缺号、前记录摘要篡改、缺首记录、尾部垃圾拒绝，未发布下一 tmp 不改变有效图。未编译、未启动构建/测试/基准或运行验收；多分支并发、真实 Worker 故障和追加崩溃窗口仍无新增运行证据。原目标保留，后续继续结果按需获取、单块细分和其余未完成契约。

## Shuffle 全局与来源端点双重读取准入（2026-10-24）

对照固定 Spark v4.0.1 ShuffleBlockFetcherIterator 的 maxReqsInFlight/maxBlocksInFlightPerAddress 职责，扩展原 Worker ShuffleReadBudget：默认总并发 4、每实际 host:port 2，构造参数支持较低限额并以全局上限夹紧。总量和端点额度在同一锁内原子授予，等待端点不预占全局，不保留等待者条目；活跃计数归零即移除端点，取消继续每 50 ms 检查。无端点旧 reserve_read 重载只保留全局语义，正常 Worker 下载均使用实际端点。

ShuffleReader.fetch 现在返回成功读取的准入租约，普通 fetch_many 与广播/倾斜副本 leader 均持有到摘要校验结束。主端点 NetworkError 时先销毁其租约，再按 fallback 端点申请两种额度；同端点回退也必须先释放，避免自己等待自己。未提供预算的独立 fetch 保持旧调试/fixture 语义。Task/Remote 协议、选中块权威、FetchFailed 输入编号、暂存预算及缓存租约不变。

文件分类耗时现在从申请准入前开始，包含等待总量/来源额度、主/备用读取及校验，不能视为纯网络延迟；逻辑成功字节规则保持，transport 观测与等待成本分开。此上限按通告端点身份，不合并 DNS/IP 别名，不承诺每物理主机限额、请求 FIFO 或任务内请求重排，也未实现计算消费与下载重叠。

维护未运行 fixture：同端点满额等待时其他端点仍可用、等待取消及容量复用；真实本机两个文件服务检验 fallback 成功租约归属备用端点、原端点可再次申请，以及同端点失败回退不自锁；现有摘要、缓存归并及 FetchFailed fixture 保留。只做源码/差异核对，未编译、未启动构建/测试/基准或运行验收，无吞吐/公平性/延迟收益证据。整体目标继续推进。

## 下载后完整性校验的取消传播（2026-10-24）

源码核对发现网络下载已有取消回调，但随后 fingerprint_local_file 的整文件摘要读取不可取消，可能在大型输入上继续占用 Shuffle 准入额度。保留原单参数 API，并新增回调重载：打开前、每次最多 64 KiB 读取前（包括 EINTR 重试）、完成稳定性校验后检查；异常原样传播，RAII 关闭文件，不返回部分摘要，原有 inode/大小/时间戳与路径核对保留。底层正在进行的 read/open/stat 不保证可中断，不承诺墙钟取消上限。

普通预取与广播/倾斜副本首次下载的摘要校验传入现有任务取消回调，取消继续作为取消传播、失败消费不累计成功字节，成功下载持有的双重许可随栈释放。Master 最终结果已有文件复用校验、下载后校验及分区结果 adoption 后、发布 fence 前的校验接入 Coordinator 取消回调。发布后的 read_partitioned_result 恢复/回执确认未改，不能把已提交结果改报取消；结果仍集中全量下载，未以此替代按需结果交付。

维护未运行检查代码：固定二进制内容中途取消异常原样传播、取消不改变源文件、正常回调得到相同摘要、路径打开前检查取消；Shuffle 真实文件下载完成后摘要中途取消、不报告成功及归还读取额度。仅源码与差异核对，未编译、未运行构建/测试/基准或运行验收。下一步继续结果按需获取与耐久生命周期交接。

## 分区结果正常交付复用已验证文件清单（2026-10-24）

核对结果链路：最终 Worker 文件下载后验证摘要，finish_partitioned 再对 adoption 后的不可变文件验证并发布 result-files.txt，execute 完成清理后，execute_partitioned 原先再次调用 read_partitioned_result，重新读取全部 payload。现在在 finish_partitioned 内收集本次已经逐文件验证的路径，只有 marker 成功发布后才移交给实例；execute_partitioned 在执行成功及 cleanup 后返回该列表，消除正常交付的一次完整摘要扫描。私有实例仍只允许执行一次，失败或发布不确定不返回列表；未修改持久清单格式与恢复验证，也未减少 adoption 前后的完整性约束。

源码确认 cleanup 不删除已发布的 result-data；QueryService 仍在 execution 返回后才发布 succeeded/打开游标，容量保留到查询目录成功删除。恢复 read_partitioned_result 继续验证 marker、每文件大小和摘要，不使用进程内路径列表。当前 Worker close_query 在执行结束清理中发生，不能直接以远端地址替代本地结果而不补执行后输出租约；远端按需下载与可恢复的生命周期交接仍未完成。本片仅减少重复读取，不声称减少网络下载或 Master 结果存储量。

只核对调用顺序、成功/异常赋值边界、清理保留与恢复入口及 git diff；未编译、未运行测试/基准或运行验收，无吞吐或延迟收益证据。现有消费与恢复检查代码留待后续授权验证。

## 游标分区查询启动前发布取消入口（2026-10-24）

继续核对结果生命周期发现：ResultCursor 原先先构造 ParquetResultStream，构造内直接 SendQuery，随后才 atomic_store 到 close 可见的 stream 引用。因此 close/消费过期能设置 stopping，却在初始文件打开/查询绑定期间拿不到连接以发出 interrupt，只能等待构造返回。新增明确的 ResultStreamStart::Deferred 模式：构造只校验 schema 并创建稳定连接，游标先发布引用，再由 next 初始化查询。默认 Immediate 保持独立适配器构造时校验文件/schema 的既有行为，不改变其他调用者。

next 在初始化前后、Fetch 后和返回行前检查停止，游标在编码新响应前再检查停止；观察到停止后不继续生成新的批次，也不会把 EOF 当成关闭；已完成响应与并发 close 仍受原游标锁和序列规则约束。close 的既有顺序仍是设置停止/中断连接、等待消费锁、释放流和 pending/last，文件删除继续在 close 完成之后。连接不在 request_stop 中重置，初始化与取块仍由同一消费线程完成；底层数据库启动与 interrupt 的具体竞态/时延未运行验证，不宣称实时取消或文件系统可中断。

维护未运行检查代码：Deferred 首行的 NULL/精度、首次 next 的 schema 拒绝、缺失文件尚未访问时 request_stop 后精确传播 Cancelled，以及随后另一个连接正常取行。现有多分区、空文件、序列重放与关闭检查代码继续覆盖原契约，未执行。仅完成源码/差异核对，未编译、未运行测试或运行验收；远端结果消费和 Worker 执行后输出租约仍未完成。

## 较小扫描目标的行组元数据贯通（2026-10-24）

收敛此前扫描配置的已知缺口：GraphBuilder 已按配置 target 决定是否拆分，但三个来源适配器仍只对 >=128 MiB 文件查询行组。现在本地 discover_parquet_table、Iceberg plan 与 InternalTableFormat.plan 在已有固定文件/行数基础上采集任意大小文件的 footer 行组，不再把默认扫描目标写死到来源发现。规划仍由实际 target、完整行组和任务元数据限制决定；单行组、保留提示不够或无法形成两个范围时整文件回退。未改快照、读取范围协议和恢复中的既定物理计划，不声称本地 RPC 已按范围传输。

为避免放开采集后保留文件数乘以 10000 的范围状态，parquet_row_groups 新增 max_groups（0..10000）参数：零跳过，超出上限拒绝，footer 行组超出剩余额度时仍检查顺序、行数和固定总量，随后丢弃提示。三个来源各自持有总 10000 条预算，只扣除真正保留的多行组提示；本地重复路径只采集一次，仍保持输入 bag 重复。预算按适配器遍历顺序分配，后续文件可能整文件回退，不保证目标任务数或最佳分配。此预算不约束 DuckDB footer 聚合内部资源/总查询开销；内部表仍使用逐文件短生命周期元数据连接，打开更多小文件带来的开销未测量。

维护未运行检查：实际小于 128 MiB 的多列多行组文件经来源发现保留完整提示，再经正常 BoundPlan 图构造在较小目标下生成连续覆盖全部 5000 行的范围；重复来源行数加倍但提示不重复；预算不足整文件回退、零预算不访问路径、非法上限与超预算时固定行数不匹配拒绝。仅源码/差异核对，未编译、未运行构建/测试/基准或运行验收。结果远端按需消费与 Worker 执行后输出租约继续待补。

## 文件传输持有与查询清理排空（2026-10-24）

沿远端结果生命周期核对发现，transport 原先在锁内查路径后解锁打开文件；erase_artifacts 直接删除注册，Worker reap 和 Master release 可随即删除目录/归还额度。已有发送可能尚未打开文件，或仍以打开的 inode 读取，造成路径提前消失/磁盘占用未结束。现在每个注册记录路径、活跃发送数和 retiring；文件请求锁内检查未撤销并取得持有，流析构后 RAII 释放。撤销立即拒绝新请求，只删除发送数为零的注册；返回 bool 指示整个前缀是否排空，正在发送的注册保留，不能同 key 重新 publish。

最后一个已撤销发送者退出时，在传输锁外执行可选通知；通知异常保留撤销记录供显式重试，不影响已发送结果。Worker 通知在其自身锁内定位原查询并对 closed query 再次 reap；原 close_query 返回 draining 直到传输排空，重试可确认 closed。reap 只有 erase 返回 true 才删除任务目录/条目，执行线程取消后的目录删除也先撤销并检查发送。传输析构/Worker 关闭保持 join 后销毁成员，回调不会持有传输锁去请求 Worker 锁，Worker→transport 的原锁顺序不变。

Master QueryService release 在结果地址仍有发送者时明确失败并要求重试，不删除查询目录、不归还暂存额度；撤销已生效，新下载拒绝。已过期查询的原 sweep 会继续重试；正常调用者须重试 release，不新增后台无限等网络或注册表锁内的等待。此处持有只保护在途发送，不是执行后消费保留协议，远端结果持久清单与长期输出租约仍待实现。

维护未运行检查代码：512 MiB 稀疏文件、受限 socket 接收缓冲，收到正常文件头后不消费 payload，此时撤销返回 false，新下载拒绝且源文件仍存在；断开原连接后观察 drain 通知，重试撤销完成。仅源码/差异核对，未编译、未运行构建/测试/基准或运行验收，未新增物理多机或恢复运行证据。

## Master 结果目录锁外清理与失败消费隔离（2026-10-24）

核对上片传输排空后，QueryService.release 仍在全局 mutex 内读取清理诊断与 remove_all 大结果目录，这会把磁盘清理延迟传递给其他查询的状态/取消/资源路径。现在 release 接收持有锁的 unique_lock，在锁内设置 release_requested 阻止新消费/续租、撤销下载地址、固定 shared_ptr 和诊断快照，再置 releasing 后解锁。释放标记写入/关闭、诊断读取及目录删除在锁外完成；成功后重新加锁，保留最多 16 条观测、归还结果预留并移除原查询。

唯一删除入口仍为 release；同查询的并发 release 在 releasing 时拒绝，sweep 跳过它，map 中其他条目变化不会使原迭代器失效。清理异常重新加锁并撤销 in-progress 标记，但 release_requested 保留，禁止在部分删除后重开游标或重试提交来续租；结果目录与预留继续由原查询拥有，显式 release 或过期 sweep 可重试。传输未排空也保留释放请求，不再接受新消费。观测采集/历史分配失败不阻止已确认的 payload 清理和额度归还；发布成功事实、清理意图与最终释放确认保持区分。

维护未运行检查代码：通过释放标记路径为目录注入写失败，断言结果文件仍在且新 open_result 因 release_requested 拒绝；修复标记路径后 release 成功删除目录，重复 release 幂等。并发删除与其他查询响应延迟仅做锁顺序源码核对，无运行/性能证据。未编译、未运行测试/基准或运行验收，远端结果按需获取及执行后输出租约继续待补。

## 内部表共享来源级 footer 元数据会话（2026-10-24）

继续核对较小文件行组采集发现，InternalTableFormat 原先调用单文件 parquet_row_groups(path,rows)，该重载每次创建 Temporary 和 DuckDBExecutor；移除 128 MiB 门槛后，内部小文件较多时实例创建次数等于采集文件数。新增 table 层 collect_local_row_groups(TableDefinition&,max_groups)，要求纯本地固定文件和逐文件统计、无已有提示，预检文件数/预算/统计存在性后只创建一个短生命周期 executor，依次采集并去重固定路径。内部表在组装完整 manifest 文件/统计后调用该入口。

来源总预算、单行组不保留提示、超预算整文件回退保持；零预算或空来源跳过数据库创建。临时提示 map 在整个采集成功后才移交到 source，后续文件行数/元数据错误不留下部分提示，文件集合、统计和 snapshot 不变。空内部表保持原 empty_source。普通本地发现与 Iceberg 原本已共用其来源元数据连接，未新增实例或改动它们的解析流程；仍不在 master 规划中引入 DuckDB。

维护未运行检查代码：实际多行组文件的批量采集与单文件结果数量一致、重复来源仍有双倍行数且提示唯一、已有提示明确拒绝、较小预算回退、后一个文件固定行数错误时不移交前一个文件提示、空来源保持空。只核对源码/差异，未编译、未运行测试或基准，不声称已测量规划时延或内存收益。后续仍须推进结果远端消费及其他目标缺口。

## 远端结果交接：Worker 有界可续租输出保留（2026-10-24）

开始直接实现远端结果交接的输出存活端，而非把原 task/query 注册表无限保留。新增 command 21 及 NetworkClient.retain_result/renew_result/release_result。hold 绑定完整 ResultManifest 的摘要、输出序号、payload bytes/SHA 与当前 incarnation；首次只接受已成功且未取消的同一任务结果，锁外分块校验文件后重新加锁核对条目，再在独立 session/results 建立硬链接并发布不同 key。重复 hold 必须保持原 manifest/指纹，query close 后仍可对未过期同一保留重试；失效或释放后 renew 拒绝，旧 Worker 代由原会话信封拒绝。WriteTable 不走此保留，不改变 Catalog/TM。

默认每 Worker 独立 8 GiB 和 4096 条预算，按完整 payload bytes 保守计账，不占计算槽。TTL 100..3600000 ms，约 100 ms 后台检查周期撤销到期条目；到期或 release 都先经 transport 排空，再删除硬链接并归还额度，删除失败/在途发送保持条目并重试，传输退出回调也触发回收。锁外摘要响应 Worker 停机和查询取消。建立链接/发布失败撤销自己已建立的保留，未知删除不提前归还；数据库任务/广播的原 query close 路径仍清理原任务目录，独立链接保留同一稳定 inode。

本片保留只在当前进程代内有效，不承诺跨 Worker 重启恢复；旧 session payload 不自动重发也未新增 GC。普通 Master 入口尚未使用 command 21，仍全量下载本地分区；后续必须接入选择清单、发布回执、消费续租、逐分区获取/取消与失效确认，才能算远端结果交付实现，不以本端协议作为整体能力完成证据。

维护未运行检查代码：真实 Worker 多输出成功后保留并幂等重试，摘要/manifest 改变及旧代续租拒绝，普通 close 清理原地址但保留地址仍读出同一摘要，显式重复释放成功且不得续租复活，无续租的另一保留最终拒绝下载并可幂等清理。仅源码与差异核对，未编译、未运行构建/测试/基准或运行验收；完整正常入口与恢复组合未完成，整体目标保持进行中。

## 远端结果交接：Master 选择发布及恢复证明（2026-10-24）

对照 [Spark v4.0.1 RDD.toLocalIterator](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/rdd/RDD.scala#L988-L1000) 的逐分区消费职责，继续把本原型最终文件与集中下载解耦；本片不实现 Spark RDD API，也不以其逐分区重新提交作业替代已发布结果。NetworkCoordinator 新增 execute_remote_partitioned，沿用正常规划/调度/有效选择，跳过最终 payload 下载，只对结果 port 的完整选中 manifest/摘要向原 Worker 保留；续租确认后在原 terminal mutex/Publishing fence/receipt 下发布 result-remote.txt。暂存清单 4 MiB/10000 条上限，明示 RemotePartitionedQuery context，不改变本地 PartitionedQuery 或表写入模式。

远端清单逐项记录 TaskIdentity、manifest 输出下标、端点/进程代、确定性保留 key、bytes/SHA。read_remote_result 稳定读取并严格解析完整清单，拒绝重复、错误 key/摘要、越界数字及尾部垃圾。恢复核对所有有效计划结果任务恰好有一份未失效选择，清单条数及每项的 owner/incarnation/bytes/SHA 必须匹配磁盘选择回执；缺证明、模式不符或不完整拒绝。PublishedQueryArtifact.remote_result 明确区分清单，恢复确认选择发布事实而非 Worker 当前数据可用性；不在检查中修改远端租约，消费端必须再确认并校验 payload。

未发布保留记录在调用 hold 前就记入本实例，失败清理以 command 21 release_query 按 Worker 批量回收，避免逐文件清理往返；Worker 用原独立保留 query 字段定位并排空，重复释放幂等。Publishing 不确定或清单已发布时不撤销引用；原结果清理仍关闭普通 Worker 查询、释放调度和中间数据，独立保留不占计算槽。断线/未知 hold 回复等残留由 1 小时 TTL 保守兜底；保留/续租失败目前明确使发布前查询失败，未新增专门的最终保留失败重算策略。

维护未运行的实际规划链检查：普通绑定来源经 lower_bound_plan 和真实 Worker 执行远端交接，确认有清单、无 final-input/result-data，本实例释放目录锁后检查发布恢复及 remote_result 模式标记；删除选择证明或改 delivery context 拒绝恢复；普通任务关闭后独立地址仍下载同一 SHA，批量重复释放幂等。未编译、未运行构建/测试/基准或运行验收；QueryService/PG 入口仍为原本地分区模式，游标逐分区获取、后台续租、容量及消费释放接入继续进行，不能据本执行 API 宣称用户链路已完成。

## 远端结果交接：正常 PG 游标逐分区获取与消费生命周期（2026-10-24）

沿固定 Spark v4.0.1 RDD.toLocalIterator 的逐分区取回职责，完成此前两端交接到正常入口的连接：现有 PG gateway 已发送 submit_cursor_plan，QueryService 对该方式改走 execute_remote_partitioned，只保存 result-remote.txt/类型描述，执行完成不拉最终 payload；旧 submit_plan/SQL 下载与写入方式不变。ResultCursor 新增取得/释放当前文件的回调，按原序列懒取得，每次下载前在注册表锁内申请该分区完整字节额度，锁外确认原 Worker 代租约、下载并验 bytes/SHA，随后打开已发布取消入口的独立流。正常等待/网络/校验/清理不持有全局注册表锁。

流到 EOF（包括空分区）后先销毁流，再删除当前 result-fetch 目录并归还额度，再读取下一分区；Close 先中断、等待消费退出，清除自身临时强流引用后删除副本，避免配额归还时仍有本地流引用。失败删除保留额度，整体查询目录成功清理才兜底归还。每查询最多一个下载分区，尚非分区内字节流式或计算/输出重叠，超大单分区仍受完整容量约束。容量不足在消费阶段失败、执行仍 succeeded；异常沿现有 frontend RPC 错误通道，未把它伪装成执行状态里的 54000。

原最后响应、批次上下限、顺序、NULL/精度与粘性失败规则保留：相同序号重放不触发新取得/下载，后续分区在已输出部分行后失效不重新调度或跳过；最后一个已成功批次仍可重放。取得回调收到游标取消检查，网络与摘要分块响应；取得失败由所有者清理未交付副本，打开流后失败由 Close/过期清理。游标/Query 用弱引用连接避免引用环，关闭及服务停机先等待活动回调。

远端结果保持独立 1 小时 TTL，服务只对消费期限尚未到期且未请求 release 的结果，约每 10 分钟按 Worker/query 批量续租（新增 renew_query，先检查全组再更新）；失败记诊断并约 1 分钟重试，取文件时单项确认/续租。后台远端续租不延长服务消费期。release/过期先关闭游标，锁外按 Worker/query 尽力释放，再删本地目录；网络或排空未知时 Worker 仍计保留额度并由 TTL 回收，本地 released 只确认本地引用/目录，不声称远端已物理删除。服务关闭保留耐久发布目录供人工恢复，Worker 未续租最终到期；不支持跨 Worker 重启恢复保留、持久消费偏移或旧会话额度自动接管，需 matching Worker/result-lease 构建。

维护未运行检查代码：正常 submit_cursor_plan 有远端清单且消费前无本地 payload，完整 132 行/NULL/和与跨批重放；EOF 本地额度归零，多个暂停游标占用共享预算，拒绝下载不改变执行成功、关闭暂停游标后可再消费；部分行返回后撤销远端保留，在下一分区失败、Worker executions 不增、执行仍 succeeded、上一批精确重放且失败不可跳过；真实消费到期清理 Master 与 Worker 保留；回调空分区释放/仅一份活动文件、重放不再次取得、Close 中止尚未建流的取得。仅源码与差异核对，未编译、未运行构建/测试/基准或运行验收，无实际 PG/多机/性能新增证据。整体目标仍有单块细分、其余 AQE 语义和全面源码收敛等缺口，保持进行中。

## 远端消费错误的有界类型传递与空消息失败围栏（2026-10-24）

核对正常按需结果链路发现，fetch 内抛出的容量/租约错误经过通用 service RPC 后丢失 SQLSTATE，PG 只能报通用内部错误；ResultCursor 原先还以 failure_ 消息是否为空判断粘性失败，空消息异常可绕过围栏再次取数。新增共享协议 ResultFetchError 和 CSPARK_RESULT_ERROR 1：最多 4096 字节消息/16 KiB wire，与数据批次限额分开，严格校验五位非 00000 的大写/数字状态、版本、引用字符串、NUL、尾部及大小。decode_result_batch 识别后抛出类型错误，不产生任何行/EOF。

Master 容量错误直接用 54000，Worker 保留确认失败由明确续租操作边界转为 08006，实际 NetworkError 也保留 08006，取消 57014、分配 53200、既有非法参数 0A000，其余 XX000；不通过诊断消息猜码。Cursor 首次记录状态与截断消息，重试以状态而非非空消息判定；保留首次 Cancelled 的本地异常行为及已成功最后批次的精确重放。QueryService 只把读取错误编码到 fetch 响应，控制请求畸形仍走 RPC 错误；PG guard 保留解码异常的 SQLSTATE 到 C ABI，消费错误不改执行 succeeded，也不触发重算。

维护未运行检查代码：最大引号消息跨越较小数据批次上限仍可解码成 typed 错误，非法状态/成功状态/版本/裸消息/尾部/NUL/超长拒绝；空消息 08006 连续失败但取得回调只调用一次；正常服务容量及远端保留失效均经解码验证 54000/08006；新增零本地结果额度的真实 master/Worker/PG 网关 C ABI 链，预期消费错误准确为 54000。既有取消及旧批次重放检查继续维护。只做源码/差异核对，未编译、未运行构建/测试/基准或运行验收，无新增运行证据。整体目标继续进行。

## 结果保留能力通告与任务提交前检查（2026-10-24）

核对远端结果正常入口发现，原 inventory 只声明 Task/Remote/Hash 与资源协议，旧 Worker 仍可相容注册并完成普通计算，到最后 hold 才发现无结果租约命令。新增 inventory v3 尾部 result_lease_protocol，当前通告精确版本 1；客户端继续解析 v1/v2 并明确缺失为 0，v3 缺字段/非法数字/多余尾部拒绝，未来未知版本不自动视为相容。Registry 同代资源更新拒绝改变能力，与二进制/进程代绑定。

在原 NetworkSchedulingCallbacks 末尾新增可选 validate_worker，TaskSetManager 记录 Attempt 预留后、prepare_attempt/save_request/submit 前调用；托管路径沿原有界 transport pool，独立路径沿相同顺序同步执行。Coordinator 只对 remote_result 模式检查所选 Worker inventory，取消前后围栏保留，按 endpoint/incarnation 有界缓存最多 256 条，缓存满后新节点仍实际检查不放行猜测。缺失/版本不符抛明确 WorkerCapabilityError，QueryService 执行状态为 0A000；通过原 query close 确认释放预留，不主动复用未知提交资源。该能力缓存不参与输出选择/成员 authority。

旧整文件/表写入方式不新增结果能力要求；当前混合集群选到旧节点时明确失败，不在本片新增能力过滤池、跨节点策略或自动降级重复执行。其他已选相容节点可能已有任务，不能据单节点提交前拒绝声称整个集群计算从未启动。

维护未运行检查代码：新 Worker 通告 1、旧 v1/v2 为 0；v3 缺/坏/尾部字段拒绝，同代能力改变的心跳拒绝；真实 QueryService 加仅有 v1 inventory 的测试 Worker，远端游标失败 0A000 且 Worker 没收到 Submit，随后旧整文件方式在同一 Worker 成功。仅源码与差异核对，未编译、未运行构建/测试/基准或运行验收；整体目标继续推进。

## 远端结果发布前保留不可用的 DAG 重算（2026-10-24）

继续核对最终输出恢复契约，将远端结果准备移入现有 final-fetch/输出丢失循环，拆为 prepare_remote_results 与 finish_remote_partitioned。正常有效选择先按原 Worker/Attempt 申请独立保留并逐项续租确认，只有整轮准备成功才进入 Publishing。hold/renew 的 NetworkError（连接失效或明确状态 2）返回具体生产者 identity；Master 先按 Worker 放弃本轮全部未发布保留，清空进程内候选，再调用同一 DAGScheduler.output_lost/run，让 Tracker generation、持久失效回执、Stage 执行轮次和单调 Task Attempt 处理重算，不另设重试计数或选择权威。

Worker 将已选输出/租约不可用、原文件读错或指纹不符、摘要后条目已退役明确返回状态 2；manifest/保留身份冲突、容量不足、畸形字段仍状态 1，不能根据消息猜测可重算性。并发相同 hold 在摘要后已由另一请求建立时重新核对身份并续租返回，不覆盖不同身份。旧响应对应的未知保留通过确定性 key 和 query 批量释放/TTL 保守兜底，未确认释放仍计 Worker 额度。发布准备之后重新取得当前结果 Stage 引用，避免跨 DAG 重算保存计划容器引用。

本片只允许 Publishing 之前重新执行；发布后缺分区仍保持粘性消费失败与最后成功批次重放，不回到 DAG。最后确认与发布之间 Worker 仍可能故障，保留确认不代表未来可用性保证。重算仍受原最大 Attempt/失效预算及调度容量约束，资源不足/永久错误不会借计算重试规避。final_fetch_ns 对远端模式包含保留准备及其触发的修复，而非消费阶段实际下载耗时。

维护未运行检查代码：在测试 Worker 中只对首次 hold 注入状态 2，真实 QueryService/调度/DAG 链预期两次提交、最终清单只包含 Attempt 1、游标读取 20 行顺序无重复；另一次状态 1 注入预期一次提交便失败且不发布清单。真实 Worker 指纹不符与释放后续租必须报告 NetworkError 可用性类别；此前消费中撤销保留不重算检查仍保留。故障注入仅在测试 Worker，生产不加故障开关。只核对源码/差异，未编译、未运行构建/测试/基准或运行验收；整体目标继续进行。

## 大结果首次取批的异步 Pending 与有界工作池（2026-10-24）

本轮先核对 AQE 单块细分：现有 PlanInput.range 的共享校验明确禁止 producer 输入，只有来源 footer 元数据，没有 Shuffle 块行组证明；单块细分还须整体修改，不直接放开该约束。核对正常远端结果时发现更紧的实际链路问题：PG Session.call 固定 500 ms RPC/两次连接重试，而首次 fetch 现在完整下载一个分区，正常大分区可能在已有短超时下失败。新增显式 fetch_batch 2 非阻塞控制协议，不通过延长 RPC 来损害取消时延。

QueryService 新建独立 AsyncWorkPool（4 工作线程/最多 64 排队），每查询最多一个 shared_future/序号；在注册表锁内只入队和零等待检查，下载/校验/流消费在池中执行。不就绪/队列满返回最多 128 字节 CSPARK_RESULT_PENDING 1 SEQUENCE，PG 校验同序号并约 25 ms 继续轮询，保持序号不变与停止检查；这些活请求续服务消费租约。首次 Fetch 固定 v1/v2，不同在途序号或版本混用拒绝；旧 v1 同步入口兼容。错误 future 在读取前从查询状态解绑，控制错序失败不会使后续有效请求永久卡住。

ResultCursor.fetch_shared 与异步回复/重放共享同一不可变编码值，旧 fetch 返回字符串兼容；不为每个待取 future 再常驻复制整批数据。Close 先停止并等待流/取得退出，已 closed 的游标不返回迟到 future。服务停止先围栏新操作、关闭所有游标，再 reset/join 取得池，之后销毁 RPC，避免池回调访问已销毁 QueryService。查询被释放后，尚排队的已关游标只返回取消，不重新打开文件或申请额度。future 可复制进原清理快照，不引入互相持有 Query/游标的引用环。

维护未运行检查代码：Pending 的 UINT64 序号、错误序号/版本/尾部/NUL/大小拒绝，不能当作数据批次；同序号 fetch_shared 共享指针恒等；真实服务 v2 从控制错序恢复、同序号轮询/重放、跨全部 132 行、禁止 v1/v2 混用、关闭后拒绝旧回复。既有真实 PG 网关检查改走 v2，取消回调检查保留；未新增实际慢链路时延或吞吐证据。仅源码和差异核对，未编译、未运行构建/测试/基准或运行验收，整体目标保持进行中。

## 源码边界复核及 Worker 摘要读取的文件寿命（2026-10-24）

重新核对固定 [Spark v4.0.1 ShufflePartitionsUtil.createSkewPartitionSpecs](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L358-L386)：它按各 Map 对同一 reducer 的大小列表生成 start/end Map 索引，不能形成多个范围时返回 None，并非切开单个 Map block。此前记录把“单块内部细分”持续列为必补缺口过强；原用户目标要求倾斜拆分及复制/配对/必要聚合，没有要求单块内部切分。本轮撤回尚未接入的额外 row-group RPC/框架，不扩大原目标，也不因此声明 AQE 或整个目标完成。当前整块分组、双侧配对与已有聚合边界仍须按原语义收敛。

继续核对当前正常路径发现 output_metadata 只在锁内固定 Entry，然后锁外 fingerprint；原 reap 可以在摘要进行时删除任务目录，先前新增的发送持有并未覆盖服务端摘要读。本片在成功、未取消的完整 manifest 条目上取得 metadata_readers 计数，整份摘要响应持有整个任务目录；fingerprint 传入 Worker 停机/查询取消检查，仍锁外执行，不增加计算槽或修改 wire。reap 先撤销新下载地址，再检查传输和元数据读是否都排空；任何读未结束返回 draining，不能删除。取消执行末尾的目录删除也先检查元数据读计数。

元数据读 RAII 在文件哈希句柄已退出后递减计数，已关闭查询自动再 reap；删除失败保留条目和 query fence 供原关闭/心跳重试。末尾仍重验同 Entry/成功/未取消才给完整响应，Master 选择/代际权威不变。文件系统单次 read 不保证实时中断；不把并发关闭后的输出摘要当作可继续消费的长期租约。

维护未运行检查代码：真实 Worker 在多输出上异步 output_hashes 与 close_query 并发，允许关闭前读完返回原完整摘要，或关闭抢先/取消后明确 NetworkError；确认关闭后拒绝新的元数据请求，原下载回收/独立保留检查继续保留。该并发检查不保证每次覆盖两种调度顺序，仅源码核对计数、取消、锁序及回收路径；未编译、未运行构建/测试/基准或运行验收。原六条目标保持进行中。

## 结果 hold 原文件校验复用同一读取寿命保护（2026-10-24）

沿上一片读取寿命核对，command 21 hold 首次校验原输出也在 Worker 锁外 fingerprint，但此前只有 command 20 登记 metadata_readers；close_query 可能在 hold 哈希期间确认原任务目录已删除。将读取 RAII 收为 Worker 私有 MetadataRead，在 hold 完整身份核对后、解锁前登记，持续到摘要完成、锁内重验及独立硬链接建立或失败返回；原 output_metadata 使用相同 guard，目录 reap/取消清理继续遵守同一个计数，不新增第二套租约或 wire。

Worker 停机在 hold 初始和最终重验均明确拒绝，原摘要终验也核对 stopping，分块取消/错误保持原语义。已有独立保留的幂等 hold 只续已有条目，不对已经关闭的普通任务再登记读者；它的独立字节额度仍由原保留管理。guard 在后声明的 Worker 锁退出后析构，所有文件哈希句柄已释放，再减计数并按原关闭意图重试 reap。

扩展已有真实 Worker 并发检查：原多输出 metadata RPC、另一个输出的新 hold 与 close 并发。close 抢先可明确 NetworkError；若 hold 已返回成功，必须在普通任务清理后仍下载到相同摘要，不能把后续下载失败吞为关闭抢先。确定性 key 无论已确认成功还是回复未知均幂等释放，关闭后 metadata 读拒绝保持。并发检查不保证每次触发所有顺序；本片只做源码/差异核对，未编译、未运行测试/构建/基准或运行验收。整体目标继续推进。

## 正常 Join 聚合保留可恢复的独立计算域（2026-10-24）

核对 bound_aggregation 与 logical：按 Shuffle Join 键分组时 already_partitioned 直接做最终聚合，没有后续 merge；其他聚合走 partial/exchange/merge。不能仅放开 split_skew_join_impl 和公共校验器的 Aggregate 拒绝，否则前者会产生重复分组，精度验收也会迁移。Spark v4.0.1 OptimizeSkewedJoin 在拆分后重新 ValidateRequirements，必要时 EnsureRequirements 或放弃，不能忽略消费者分布要求。

StagePlanner 现在在聚合根向下收集到 Join 时物化该 Join，以 Narrow 输入保留原聚合任务域。现有 v8/v7 倾斜消费者重映射将旧 Join 引用展开为所有替代任务；原聚合算子、任务数量/ID、后续归并和验收位置保持。对静态广播 Join 同样保留此边界，运行时广播继续可调整独立 Join。增加一次中间 Parquet 物化/读取，未声称性能改善；手工/历史融合 LocalPlan 不改写且仍拒绝拆分，无 wire 或 journal 版本变化。

维护 typed_execution 检查代码：原自动 Join/Aggregate fixture 由三个变为四个 Stage，双输出仍保留；由实际 Dataset 规划生成双侧物化统计，对热点桶触发两份 Join，原聚合仍以相同任务域/LocalPlan 收齐 Narrow 输入，并核对计划编码往返；普通 BoundPlan 的 Shuffle/Broadcast 两策略均断言无融合聚合。已有执行等价、NULL、COUNT/MIN/MAX、不同键和全局/空输入聚合检查仍保留，未运行。仅源码/差异检查，未编译、未启动测试/构建/基准或运行验收，整体目标继续进行。

## 倾斜 Join 到聚合的数值与持久化检查代码（2026-10-24）

上一片检查只证明原聚合任务域、Narrow 引用展开和物理编码结构，尚没有执行改写后计划的数值对照。本片仅扩展 typed_execution 的检查代码：同一 Dataset 规划分别构成单侧两份、双侧四份 Join 输出，交给真实 Coordinator/Worker 后与 DuckDB EXCEPT ALL 双向行袋比较，再读回持久计划核对完整布局及结果发布回执。

不假定热点是桶 0：检查执行时通过固定 DuckDB hash(1::BIGINT) 定位重复匹配键的三桶编号，将合成选中物化大小的热点放在该桶；这保证拆分涉及真实重复匹配行。双侧模式把同一右文件放进两个不同来源分区，对照查询也明确重复读取该文件，不去重输入袋。保留原聚合算子及任务数量，Narrow 消费者分别必须收齐两份/四份替代输出；包含重复键、NULL 值、未匹配行。合成大小只用于生成受控拆分计划，不声称测得实际倾斜或性能；该检查不代替正常 AQE 激活 journal 的恢复验收。

本片没有修改生产逻辑，没有新增运行证据；仅核对源码和差异，未编译、未启动测试/构建/基准或运行验收。总体目标继续进行。

## 结果游标对象销毁释放活动分区（2026-10-24）

源码核对 ResultCursor 发现 close/EOF 会调用 ReleaseFile，但隐式析构只销毁 stream/shared_ptr，不执行活动分区回调。新增析构复用 close，先中止/释放读取流，再尝试分区清理；析构不传播异常。已有 close 的清理失败会保留 active_file，析构可再尝试；持续失败仍交由所属查询删除目录并确认归还额度，不能声称已回收。QueryService 原有显式关闭/异步取得池排空顺序保持，不新增租约或额度权威。

维护 result_cursor 检查：取得非空文件首批后直接离开作用域，必须释放一次活动分区；另一次显式 close 注入首次清理失败，确认仍持有，析构第二次回调后才解除持有。此前下载中取消、EOF/跨文件释放、关闭幂等和粘性错误检查保留。本片只做源码/差异核对，未编译、未运行测试/构建/基准或运行验收，整体目标继续进行。

## Shuffle 回收源码复核与当前状态收敛（2026-10-24）

本轮核对 worker/shuffle_io.cpp 的 fetch_many、reserve_read_for 和 server.cpp 输入暂存清理：预取成功/失败回调后，任一线程失败停止同组，线程全部 join 才返回；下载许可贯穿摘要校验，fallback 释放主端点后重新申请；输入目录删除成功才重置暂存租约，失败由 Entry 持有。该次只读检查没有发现新的生产缺口，也不构成线程运行或故障验收证据。

development/README.md 顶部原逐片累积摘要包含多个已过时的当前状态（每查询只激活一次、未接广播/远端按需结果等）。改为按原六项目标列代码接入位置与当前限制，完整历史仍留在本记录；将下一步明确为新增 Join/聚合边界的 AQE 激活/失效/恢复组合核对。未修改生产代码，未启动测试/构建/基准或运行验收，目标继续进行。

## AQE 任务集合与 Shuffle 生产登记同步（2026-10-24）

沿 prepare/replace_unstarted_tasks 核对发现实际缺口：StageOutputTracker 更新其 plan_ 和 OutputTracker，但其 ShuffleManager 仍为初始计划的 Exchange/producers。非最终 Join 在原 Hash 输出上增加子任务后，消费者虽持有完整重映射引用，ShuffleBlockResolver.block 却按旧名单拒绝新增 task_id。此前纯规划/编码重放检查无法发现这个运行交接问题。

replace_unstarted_tasks 现在先确认 Shuffle 仍 Active 并用候选计划构造登记，通过 pending/原 tracker 的未派发、无有效选择及字段边界核对后，再把新布局安装到原 ShuffleManager 对象。位置、摘要、Attempt/generation 仍由同一 OutputTracker 管理；无第二输出权威，不修改协议或 journal 格式。任何退役/已释放查询不能因布局重建变回 Active；正常恢复原本即从有效计划构建登记。

扩展原倾斜消费者重映射检查：对 Narrow、Gather、Hash 三类计划建立真实 StageOutputTracker，执行任务改写，登记并提交所有拆分任务的完整输出，然后逐个解析消费者引用并核对摘要。Hash 情况明确包含新增生产任务并触发原来漏掉的布局校验；最后退役并确认改写被拒绝。仅源码/差异核对，未编译、未运行测试/构建/基准或运行验收；目标继续推进。

## AQE 新生产任务的失效与替代 Attempt（2026-10-24）

沿 StageOutputTracker.input_lost 核对：它按有效计划和消费请求的远端 key/owner 匹配选中输出，替代 Attempt 的确定性 key 已变化，旧失败应返回空而非失效新输出。入口此前没有显式核对失败请求 query_id，且缺少 files 条目时可能先返回缺失生产者的重算提示。本片先拒绝外来查询和缺少对应远端输入的请求，再进入现有有效计划/选中位置匹配；正常 DAG 调用及选择权威保持。

扩展上一片三类消费者 fixture，明确选择原任务集合中不存在的新增生产任务：从消费请求定位该输出、失效 Attempt 0、以 Attempt 1 登记完整输出并再次提交物化；预期 generation 2，重复失效旧 Attempt 不生效，旧远端引用不匹配新选择，更新输入后定位新 Attempt。外来 query 和空 files 拒绝检查同时维护。该检查仅覆盖 tracker 交接，不冒充真实故障/DAG/journal 运行验收。

仅源码及差异核对，未编译、未启动测试/构建/基准或运行验收；整体目标继续进行。

## 恢复与范围读取的底层证据复核（2026-10-24）

恢复源码：load_coordinator_checkpoint 先从原 execution.plan 和 Attempt 回执重放 AQE，之后按有效计划核对所有请求；replay_adaptive_text 对两侧选中回执重新 summarize_stage 并重算原版本变换。历史失效回执允许证明当时决策，已有 dataset 检查覆盖该规则；Coordinator.restore 只选择 selected 且未 invalidated 的最高 Attempt，再验收可复用输出。Attempt 回绕疑点排除：attempt_checkpoint 读取及 reserve_attempt 均明确要求 attempt_id < UINT32_MAX，恢复加一不会从上限回绕。此项无需新增保护或改变历史回执语义。

核对固定 [DuckDB v1.4.3 parquet_reader.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/parquet/parquet_reader.cpp#L474-L494)：FILE_ROW_NUMBER 有按前序行组行数计算的数值统计；PrepareRowGroupBuffer 在过滤统计判为恒假时跳过该行组（同文件 L1071-L1129）。cspark worker/local_plan.cpp 的范围分支对单文件打开 file_row_number，施加半开区间 Filter 后投影回原 Schema，未禁用优化器；固定依赖的 ClientContext 会执行优化。这提供行组剪枝能力的源码依据，不只是结果层删除无关行。统计上界是保守边界，可能额外读取相邻行组，不承诺精确 I/O 数量；本地 RPC 仍完整下载文件，不能称为网络范围传输。

本轮未修改生产代码，不重复已有身份/计数保护。源码路径证据不替代实际计划下推、读量或性能验收；仍未编译、未运行测试/构建/基准。下一步对照原六项目标整理剩余代码闭环证据，目标未完成。

## AQE 检查样例的 typed schema 契约修正（2026-10-24）

按现行 typed_execution 校验逐字段核对时发现此前 dataset 检查两处构造错误：融合 COUNT 的 Join 设置了 PlanStage.output_schema，倾斜直接聚合消费者设置了 PlanStage.input_schema/output_schema；它们已有 LocalPlan 中的完整 schema。typed Stage 明确要求旧字段为空，因此这些样例会在保存/验证计划时提前失败，无法进入待检查的广播或消费者重映射。移除这两处旧字段赋值，不放宽生产验证，不改变 LocalPlan 算子、结果类型或任务布局。

同时排除一个无须改动的算术疑点：summarize_stage 对每端口/桶累计使用带溢出检查的 add；join_read_proof 对任务两侧输入总量先检查 UINT64 上界，后续 skew 的单侧累加不超该已验收总量；validate_typed_execution_plan 先约束全图输出块不超过 100000，因而后续剩余块预算减法前置成立。未因源码猜测追加重复保护。

本片只修正检查代码并核对源码/差异，未编译、未运行测试/构建/基准或运行验收。此前未运行检查不被追认成证据，整体目标继续进行。

## 原六项目标的代码交付核对（2026-10-24）

收口范围沿用原目标：现有受支持批处理 SQL 的主链路代码集成，源码/差异核对；用户明确不允许构建、测试、基准或运行验收。本表不把未运行检查当作通过证据，也不证明制品可以编译或运行。

| 原要求 | 当前实现与源码交接证据 | 交付结论及边界 |
|---|---|---|
| 1. 全局调度、取消/发布、旧轮次/Attempt、未知预留、异步寿命 | scheduling/task_scheduler.cpp 的 FIFO/异步池/detach drain，task_set_manager.cpp 的旧轮次丢弃与终止未知保留，Coordinator 的 terminal_mutex/发布意图，既有 Registry 资源账本 | 主链路已接入；无 FAIR、推测执行、Master HA。旧输出位置仍由唯一 tracker 管理 |
| 2. 固定扫描、大小/开销分组、合法大文件范围、各层分区区分 | planning/graph_builder.hpp 分组/行组范围；table 行组元数据采集；plan/task 范围编码/恢复；worker/local_plan.cpp 单文件行号 Filter/原 Schema 投影；CLI 的扫描参数进入普通 lowering | 主链路已接入；固定 DuckDB 源码具备行组统计剪枝。未知/超元数据预算回退整文件，本地 RPC 仍完整文件；无读量收益证明 |
| 3. Shuffle 并发/预取/容量/取消/FetchFailed/寿命 | worker/shuffle_io.cpp 的四路预取、全局/端点许可及 fallback；server.cpp 完整输入准入、失败删除保留额度；transport artifact 发送持有与 metadata_readers；DAG 输入失效修复 | 主链路已接入；先预取后计算，完整 Parquet 块传输，额外生命周期回调不形成第二选择账本 |
| 4. 有效统计→AQE→generation/Attempt→失效恢复、合并/倾斜/必要聚合 | StageStatistics/Materialization 的完整选择与溢出校验；planning/dataset.cpp 成对合并/双侧倾斜/消费者展开；compute_graph.cpp 聚合域边界；stage_outputs.cpp 同步有效 Shuffle 名单；execution_context.cpp 绑定决策链及回执重放 | 主链路已接入；每阶段首次准备改写、有界决策/复制/元数据。历史融合聚合保持原布局，新规划保留原聚合域并增加物化；不要求单 Map 块内部细分 |
| 5. 普通入口静态 Join、合法运行时切换、广播复用/容量/释放 | CLI/BoundPlan 默认 Auto → logical.cpp；Coordinator prepare → broadcast_join_partitions；Worker Remote 摘要绑定与 BroadcastInputCache，容量不足回退及查询释放 | 主链路已接入；仅当前支持的等值内连接形状，复用查询内文件，不是共享 hash table 或通用持久缓存 |
| 6. 普通结果交付、减少集中物化、批次/取消/租约/恢复 | pg_gateway.cpp submit_cursor_plan/fetch_batch 2 → QueryService.execute_remote_partitioned；Worker 独立保留；Coordinator 发布前 DAG 修复和完整选中清单；单分区暂存、ResultCursor 共享重放/析构、异步池排空与回收 | 主链路已接入；单完整分区须满足容量。发布后消费失败粘性返回，不回放已消费行；持久清单证明选择，不能保证 Worker 永久在线或恢复游标偏移 |
| 共用约束与交付物 | 沿用 Catalog/TM、Registry、固定快照、原发布/未知确认流程；标准设计与开发页已更新，各片独立本地提交 | 不扩展 SQL/API；未执行 merge/push；原 checkout 未用于写入。所有新增检查代码保持未运行状态 |

本轮再次核对普通入口：CLI compiler/resolver 均传扫描选项和 Auto，SELECT statement 编码保持 BoundPlan wire，PG 只读提交走 submit_cursor_plan，服务执行 remote partitioned 并由 PG v2 Pending 协议消费。基线 8672ead 到当前代码的 git diff --check 通过；此命令只检查差异格式。未新增生产变更。

六项目标按上述受限代码交付范围收口。后续编译、聚焦执行、真实故障/恢复与物理多机/性能验收属于明确未完成的验证工作；历史制品的通过记录不覆盖这些变更。

## 验证状态（当前）

代码交付已按原六项目标收口；遵守用户约束，仅编辑代码、维护检查代码并做源码/差异核对。未启动构建、测试、基准或运行验收，未编译，历史通过不覆盖本批。不宣称生产可用、物理多机或 Spark 兼容。

## 用户授权验证后的更新（2026-10-24）

用户已撤销此前不构建/不测试的限制，要求先测试上述提交再继续。完成构建、定位修复并取得所选 42 项通过证据，失败与复验明细仅维护在[验证记录](distributed-batch-validation.md)。上述历史“未运行”状态不追改，本记录的当前验证状态以新记录为准；后续新功能须独立验证。

## 查询内范围源文件复用（2026-10-24，后续切片）

在上一批验证修复后推进第二项效率能力：沿用 Worker 的查询内副本预算/单下载归并/持有与关闭回收，为带范围的 CoordinatorSource 输入增加 acquire_source。源文件 identity 为 query/depot/key/bytes，与按选中 SHA 绑定的 Exchange 缓存分域；来源仍遵守原不可变约定，不新增来源权威或更改 Remote wire。缓存命中从任务私有暂存预留中扣除该来源，完整缓存由共享字节预算承接；不足回退原读取。多个任务仍按各自范围执行，重复输入不被去重。

维护并执行真实 Worker 检查：同文件两个范围分别产出 2 行，transport files_sent 只增加 1，关闭 query 后缓存目录为空；另覆盖容量不足、读者阻止回收、回收后返回容量及跨查询重新下载。具体构建和扩展场景结果以[验证记录](distributed-batch-validation.md)为准。限制：仍首次整文件下载，仅同 Worker/同查询，不是网络范围 RPC，不保证性能提升；与广播共享既有默认 256 MiB/4096 条目，不对大于预算的文件强制缓存。
