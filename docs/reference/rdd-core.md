# RDD 核心与依赖移植

固定底稿为 Spark 4.0.1，提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e。来源与完整模块入口见 [runtime-rdd 清单](spark-porting.md#runtime-rdd)。RDD 的数据计算由完整 DuckDB Task backend 承担，本文不定义 C++ 行计算器。

查生产执行链时，从 [RDD 到 Stage 的交接](#native-rdd-stage-handoff)进入，再看 [Native Job 登记](spark-scheduler.md#native-result-job-handoff)与[输出失效和补算](spark-scheduler.md#native-fetch-recovery)。下文按移植阶段保留的源码对照和夹具记录，只说明各自验证过的范围。

## Partition 与窄依赖

| 固定源码/类 | C++ 实现 | 关键合同 |
|---|---|---|
| core/Partition.scala：Partition | [partition.hpp](../../modules/query/rdd/include/lemo/rdd/partition.hpp)、[实现](../../modules/query/rdd/src/partition.cpp) | index 为 Int；默认 hashCode=index，但 equals 仍为对象身份；同 index 的不同对象不会自动相等；具体分区子类可覆盖 equals/hash，不额外发明全局分区编号 |
| core/Dependency.scala：Dependency[T] | [dependency.hpp](../../modules/query/rdd/include/lemo/rdd/dependency.hpp) | 抽象强类型 rdd 访问；RDD[T] 与异构遍历桥已进入下述元数据主类实现 |
| NarrowDependency[T] | 同上 | 持有 parent，返回父 RDD 与抽象 getParents(childPartitionId)；没有 Shuffle、序列化或物化行为 |
| OneToOneDependency[T] | 同上 | 返回原 partitionId 的单项序列，不在此处增加父/子域检查或把未知编号改成 0 |
| RangeDependency[T] | 同上 | 以 outStart/length 判断半开子区间，范围内映射 partitionId-outStart+inStart，范围外返回空；保持 JVM Int 环绕而不触发 C++ 有符号溢出；不额外禁止源构造允许的空/负 length |

这些是永久依赖类，窄依赖保留可流水线执行的含义。它们没有接入旧 PhysicalRDDGraph，也不把 Narrow 标签或父分区数当成数据物化/单 task 的依据。lemo_rdd 使用标准库并单向依赖 lemo_configuration，资源请求复用其字节解析；新 runtime 核心不反向依赖 Catalyst、DuckDB 或旧角色模块。

[rdd_dependency](../../modules/query/rdd/tests/dependency_test.cpp)验证身份/相同 hash 的不等对象、具体分区相等覆盖、负 index、强类型父访问、OneToOne 与 Range 的端点/空范围/偏移及两类 Int 环绕。测试使用源构造接受的空 parent 指针，不构造假 RDD 或不合法别名指针；它证明控制域映射，不证明非空 RDD 生命周期、数据执行或调度。实际核读 Partition.scala 与 Dependency.scala 全文；RDDSuite 的 OneToOne 使用及分区/计算失败夹具也已核读，未在所检索的 RDDSuite/PartitioningSuite 中找到 Range 的独立直接断言，端点断言从固定实现推导；没有运行 JVM suite。

## RDD 主类的源码状态对照

以下对应 RDD.scala 的身份、分区/依赖/lineage 方法及 RDDCheckpointData.scala 全文，已移植其元数据与检查点状态生命周期。这部分只描述元数据，缓存存储和原生 Task 执行另有生命周期。字段、分支和状态不使用 SparkPlan 的执行缓存代替。

| 固定方法/字段 | 必须保留的合同 | 当前结构/必要适配与剩余实施 |
|---|---|---|
| RDD(sc,deps)/id | context.newRddId 的上下文内身份，构造的一对一父依赖；依赖类型允许异构元素类型 | [RDDNode/RDD[T]](../../modules/query/rdd/include/lemo/rdd/rdd.hpp) 与 [元数据基类](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)已实现；RDDNode/DependencyNode/NarrowDependencyNode 只适配源码中的异构类型擦除；上下文负责分配 ID；不把 PhysicalRDDGraph 当返回对象 |
| dependencies/dependencies_/getDependencies | 无检查点时受 stateLock 保护缓存，空序列是已初始化值；检查点存在时返回到 checkpoint RDD 的新 OneToOneDependency | [rdd.cpp](../../modules/query/rdd/src/rdd.cpp)用不可变 shared 快照、原子读写与可重入 stateLock；空序列是成功缓存，getter 抛错不发布成功；检查点路径每次创建新的真实 OneToOneDependency[T] |
| partitions/partitions_/getPartitions | 检查点优先；普通 getter 在锁下发布并检查每个 partition.index==ordinal；getNumPartitions 使用该入口 | 已实现零分区、稳定快照和源赋缓存后检查索引的顺序；getter 抛错可重试，返回非法数组时首次报错而后续读已赋缓存。没有把未知/空域改成单分区；非法子类不等于合法计划能力 |
| preferredLocations | 有检查点时调用 checkpoint RDD 的 getPreferredLocations；无检查点调用本身 getter | 已按源码委托 checkpoint RDD 的原始 getter，不由未知 locality 推导 Gather；尚未接入实际 Task 放置 |
| getNarrowAncestors | 只沿 NarrowDependency DFS、按对象去重，循环输入时不返回 root；Shuffle 不属于该遍历 | 已使用窄依赖擦除标记按对象身份 DFS，保留跨上下文相同 id 的不同 RDD，去重并排除循环 root；非窄依赖阻断遍历。生产编译另沿实际依赖提取[直接父 Stage](#native-rdd-stage-handoff) |
| iterator / computeOrReadCheckpoint / getOrCompute | storageLevel 决定缓存路径；已物化检查点委托 firstParent.iterator，否则 compute；缓存命中指标与 InterruptibleIterator 独立处理 | compute 对接原生完整 Task；不把每个普通物理算子都编译成整图作业，缓存数据与内存/IO 的所有权仍由原生引擎/既有对应设施承接；非缓存/已物化检查点选择已按[选择合同](#rdd-iterator-selection)接入；getOrCompute仍明确拒绝未接后端 |
| markCheckpointed/clearDependencies/internalDependencies | 保留旧依赖弱引用，清除原依赖/分区缓存及构造 parent 引用，再由检查点路径提供 lineage；子类必须释放自己持有的父引用 | 已实现弱 legacy 快照、虚拟 clearDependencies、原始缓存/构造父依赖释放；外部消费者保留快照时 legacy 可见，最后释放后父引用可回收。原生恢复/Attempt 仍须独立接线 |
| RDDCheckpointData | 全局检查点锁：Initialized→CheckpointingInProgress；锁外 doCheckpoint；成功后 cpRDD、Checkpointed，再 markCheckpointed；doCheckpoint 抛错不会自动恢复 Initialized | [RDDCheckpointData[T]/CheckpointDataState](../../modules/query/rdd/include/lemo/rdd/checkpoint.hpp)已实现同一跨类型全局锁与源状态转换；失败停在进行中，不自动重试。CheckpointRDD[T]/CheckpointRDDPartition 是真实抽象类/分区类；存储与动作 API 仍未实现 |

[plan/rdd.hpp](../../modules/query/plan/include/lemo/plan/rdd.hpp) 与 [physical_rdd.cpp](../../modules/query/plan/src/physical_rdd.cpp)按端口图派生读域：Narrow 分别处理普通、Union、Cartesian 输入域；Exchange/Gather/Broadcast 具有明确读域校验。这些读域校验与从实际 RDD 提取 Stage 父依赖分别进行。

非缓存与已物化检查点的 iterator 分支见[选择合同](#rdd-iterator-selection)。下文分别记录 Partitioner、ShuffleHandle、TaskContext、指标与来源查询委托的移植范围。生产 SQL 已使用 [NativeShuffledRDD](#native-single-shuffled-rdd) 和原生 Task 路径，仍需单独判断通用 RDD 的 compute、缓存、检查点存储和 Spark Task runner 各自支持的组合。


## C++ 生命周期接缝与验证

SparkContext 目前只定义 newRddId 所需的抽象分配合同，不是应用上下文的完整实现，也不在 RDD 库中新增全局 ID 权威。typed RDD 的 parent<T>、检查点依赖和元数据访问保持强类型；错误元素类型拒绝，不将任意 C++ 对象解释为另一种元素类型。

RDD 持有检查点状态对象，状态对象弱引用原 RDD，避免 C++ 强引用环；checkpoint 开始时获得强 owner 引用并保持到本轮结束。owner 已过期则在物化前拒绝，provider 返回空 RDD 也拒绝；未新增静默恢复或回退。全局锁在 doCheckpoint 期间释放，发布 cpRDD/Checkpointed 并调用 markCheckpointed 时才持有。依赖快照在 DFS 全程保活，尤其检查点 dependencies 每次新建，不能只保留临时 shared_ptr 解引用后的悬空容器引用。

[rdd_core](../../modules/query/rdd/tests/rdd_test.cpp)使用真实 RDD<T>/CheckpointRDD<T>/RDDCheckpointData<T>；覆盖上下文 ID、构造父依赖/元素类型门禁、空分区、getter 失败/非法数组不同顺序、并发缓存、跨上下文同 id 的身份、窄/非窄与循环 ancestry、检查点前后分区/依赖/locality、保留和释放 legacy 快照、父引用回收、失败不重试、并发/重入门禁、provider 锁外执行和过期 owner 拒绝；另通过真实 SparkPlan.execute 返回并缓存 RDD<DataChunk> 对象，验证两分区元数据，没有用空 RDD 句柄冒充对象。

实际核读 RDD.scala 对应元数据/构造/firstParent/markCheckpointed 方法、RDDCheckpointData.scala 与 CheckpointRDD.scala；RDDSuite 的 getNarrowAncestors 与计算失败主题、CheckpointSuite 的 testRDD 依赖/分区替换断言作为对应依据。StorageLevel 与 RDD 的持久化和迭代入口见下文对应章节。此处的 `rdd_core` 测试范围限于 RDD 对象和元数据合同。测试的 compute 明确拒绝数据计算，检查点 provider 只创建元数据对象；未验证 checkpoint 文件、数据结果、失效重算、真实调度、DuckDB 数据迭代、生产 Task 或上游 JVM suites，不能据此宣布整个 RDD 已可执行。


<a id="partition-pruning-lineage"></a>
## PartitionPruningRDD 的依赖与 lineage 持有（源码已写入，未运行）

`PruneDependency` 在构造期对实际 parent.partitions 执行过滤，保原 Partition 对象，子分区按选中顺序稠密编号；get_parents 仍返回真实 parentSplit.index，空选择保零分区。`PartitionPruningRDD` 的 get_partitions/compute 现在从 RDD 原有 dependencies 快照取得唯一实际 PruneDependency，不再用子类字段强持第二份 dependency。compute 在同一个强快照内核所传 split 的类型、索引和对象身份，再把原 parentSplit 与原 TaskContext 交给该 dependency 的实际父 iterator；不混用 lineage 替换前的 split 和替换后的 firstParent。

原副本会在 RDDNode.mark_checkpointed 清除依赖缓存、分区缓存及构造依赖后继续持有旧父图；固定 Spark 的该子类没有这份字段。移除后，是否保留旧依赖仍只由原 RDD 生命周期和外部快照消费者决定。活动 compute/get_partitions 从同一 shared_ptr 快照读取，返回的真实 iterator 以 aliasing shared_ptr 把该快照保活到消费句柄释放；iterator 先于依赖析构，对象地址/元素类型/中断行为不变，不加行转换、缓冲或 Task listener。父 iterator 缺失直接拒绝，不把空指针当空结果；checkpoint 的 cpRDD 发布、一次性状态转换、弱 legacy 观察及错误路径都不变，未添加清理回调或第二份 checkpoint 状态。当前依赖形状不再是唯一 PruneDependency 时显式拒绝直接旧 compute/getter；正常物化后 iterator/partitions 已由 RDD 基类转给 checkpoint RDD，不会进入旧计算。

真实消费者为[Range 重采样](#native-general-range-input)：PartitionPruningRDD 选择实际末端父分区，NativeRangeSampleRDD 核同一 parentSplit，Job 捕获读取原窄依赖。分区编号/源身份、Stage/Attempt 及 Shuffle 权威不变。该基础生命周期接线不开放 native Job 的 cached/checkpointed RDD；现有 capture 仍明确拒绝这类输入，生产 checkpoint 文件、恢复和缓存 runtime 也不在本包。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 PartitionPruningRDD.scala 全文（PruneDependency、compute、getPartitions）、RDD.scala:1965–1979 的 markCheckpointed/clearDependencies，以及 PartitionPruningRDDSuite 的 locality/union 分区场景源码。项目实读 RDDNode.dependencies/partitions/mark_checkpointed、RDD.compute_or_read_checkpoint、Range sample adapter/capture，partitioner_test 的真实 split/索引/空选择与 rdd_test 的 checkpoint 依赖切换/弱 legacy/父释放断言。局部强快照是 C++ 对安全借用期限的适配，不新增来源或状态权威。**未编译、运行测试、新增/修改测试或独立 review；Prune 子类的 checkpoint 后父释放、并发切换和真实 Range 重采样仍待集中验收，既有基类断言/历史报告不能作为本包通过证据。**

## TaskContext 生命周期与可中断迭代器

固定来源为 `core/src/main/scala/org/apache/spark/TaskContext.scala`、`TaskContextImpl.scala`、`TaskKilledException.scala`、`InterruptibleIterator.scala` 与 `util/taskListeners.scala`，上述文件已核读全文。对应实现为 [task_context.hpp](../../modules/query/rdd/include/lemo/rdd/task_context.hpp)、[task_context.cpp](../../modules/query/rdd/src/task_context.cpp) 和 [iterator.hpp](../../modules/query/rdd/include/lemo/rdd/iterator.hpp)，仍归标准库 `lemo_rdd`，不链接旧 Worker、Catalyst 或 DuckDB 实现。

| 源码合同 | 当前实现及明确边界 |
|---|---|
| TaskContext companion / metadata | 线程局部 get/set/unset；无当前 Task 时 getPartitionId 返回 0，仅为本地调用默认值，不据此生成单分区计划。stage/partition/attempt/numPartitions/cpus 保持独立身份，属性保留共享引用，并以受锁保护的字符串属性接口适配 java.util.Properties；调用 Task 必须保证线程局部指针存活并 unset |
| completion/failure listeners | 共享 invocation-thread 槽、各自 LIFO 栈、实例锁内入栈/出栈与状态发布，锁外执行回调；重入和其他线程注册由当前执行者继续处理；完成/失败后注册立即触发。第一次失败原因保留，重复 markCompleted/markFailed 不重跑 |
| listener failure | 捕获所有 C++ 异常；暂时释放 invocation 槽，markFailed 先运行失败回调，再恢复并继续剩余完成回调；收集全部 listener errors。markCompleted(error) 本身不设置 failed，原 Task runner 另负责 markFailed |
| cancellation / fetch marker | kill reason 原子发布，每次 markInterrupted 覆盖；空字符串也表示取消。killTaskIfInterrupted 抛 TaskKilledException。fetch-failure 原子 shared 引用保留独立事实，避免异常被调用者捕获后丢失；具体 FetchFailedException 尚为前置角色 |
| createResourceUninterruptibly | 同一全局可重入 monitor 下检查 pending/已取消，再置不可中断；锁外创建资源并登记 close 完成回调；finally 在 monitor 下恢复可中断并兑现取消。pending 不自动清除，取消可覆盖 builder 错误；资源成功返回后即使 finally 抛错仍已登记清理 |
| InterruptibleIterator | hasNext 先 killTaskIfInterrupted 再委托；next 直接委托，没有额外取消点或预取。持有 context/delegate 和原生对象/批次的 shared lease，不转换数据、不复制行值、不缓存或物化 |

语言适配：JVM `Throwable.addSuppressed` 可修改任意异常，标准 C++ 异常不能如此修改；`TaskCompletionListenerException` 因此保留原始 `exception_ptr`、每个回调错误及其嵌套 suppressed 错误树，并保留 previousError 身份。格式化文本包含各错误消息和 previousError；尚未移植 JVM stack trace 展示或日志设施。`TaskKilledException.reason` 原样保留，C++ `what()` 同时呈现原因。Java 专用 resourcesJMap 不额外建立副本。泛型 Closeable 方法用基类模板和 begin/end 虚函数桥保留原顺序，finally 检查显式执行一次，不在析构函数中抛错。JVM `Option[Thread].interrupt()` 用显式原生 interrupt signal 回调适配；它是后续绑定 DuckDB/IO 取消的调用点，本实现没有强杀线程，也没有接入现有生产 cancellation token。

TaskContextImpl的getMetricsSources已委托实际[MetricsSystem来源查询](spark-scheduler.md#metrics-system-sources)，类现可直接构造；[TaskMetrics](#task-metrics)及registerAccumulator源委托已接，Source/registry有真实对象，MetricsSystem的[原启停内部机制](spark-scheduler.md#metrics-system-lifecycle)已接，默认servlet/生产应用安装仍未齐。TaskMemoryManager、ResourceInformation与FetchFailedException仍为前置角色，不注入空指标实现或新的内存管理器。TaskMetrics getter 与 taskMemoryManager getter 只传递引用，DuckDB 仍独占实际局部内存和 spill。`TaskContext.empty`、`runTaskWithListeners`、完整Task.run及TaskMetrics/Accumulator 回传、原生 FetchFailed 接线、RDD.iterator 的缓存/检查点分支及生产 Worker 接线均未完成；不能将本节视为 TaskContext 全部完成或 Task 已能执行。

[task_context](../../modules/query/rdd/tests/task_context_test.cpp)测试实际生命周期类与 InterruptibleIterator；只对尚不可用的指标委托使用明确抛错的子类夹具，不构造假内存/指标对象。覆盖元数据、线程局部隔离、LIFO/late/reentrant 注册、跨线程注册且回调不持实例锁、连续执行、原始失败身份、完成/失败监听器异常顺序与嵌套异常保留、非 std 异常、取消理由覆盖、资源创建前/期间取消及异常后关闭、关闭回调失败、builder 错误和 finally 覆盖、迭代器取消点与同一原生对象 lease。固定 `core/src/test/scala/org/apache/spark/scheduler/TaskContextSuite.scala` 的监听器/元数据主题与 `JobCancellationSuite.scala` 的 SPARK-50768 资源泄漏主题已核读；迭代器 hasNext/next 边界直接按固定实现断言。没有运行 JVM suites、Spark 集群取消实验或真实 DuckDB Task；非空 fetch-failure、指标委托和 native interrupt signal 接线仍缺集成证据。


<a id="shuffle-dependency-port-map"></a>
## ShuffleDependency注册、Stage交接与永久接口对应

**生产范围**　ShuffleDependency 已注册到原生声明宿主，编译器也会消费真实依赖。通用 serializer 和 writer processor 的默认绑定另见下文。固定底稿为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`；下列文件均来自固定归档。新增范围外依赖已登记[逐文件索引](spark-porting-inventory.json)并逐项核对固定Git tree blob及SHA256；索引声明导航不等于全文机制审阅。

### 固定结构、当前结构与必要适配

| Spark原模块 / 实际核读入口 | 必须保留的长期合同 | 当前结构与必要适配 |
|---|---|---|
| `Dependency.scala:79–227`，ShuffleDependency[K,V,C]全文 | 七个构造角色：父RDD、partitioner、serializer、keyOrdering、aggregator、mapSideCombine、shuffleWriterProcessor；combine要求aggregator存在。context分配shuffleId后由env.shuffleManager注册handle，再初始化输入分区/merge状态，最后登记cleaner和driver components | [shuffle_dependency.hpp](../../modules/query/rdd/include/lemo/rdd/shuffle_dependency.hpp)已加入七角色及控制注册工厂；[SparkContext](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)增加源运行角色接缝，未提供真实实现时明确抛错。工厂在共享对象构造后注册同一对象，避免构造器内shared_from_this；不是两次注册或另一套ID权威 |
| `SparkContext.scala:2883–2890`、`ShuffleManager.scala:38–99`及`ShuffleHandle.scala`全文 | shuffle身份由context产生；manager拥有register/getWriter/getReader/unregister/stop后端角色；handle是跨Task传递的不透明描述，不是输出位置事实 | [master 的 ShuffleManager](../../modules/query/runtime/master/include/lemo/master/shuffle_manager.hpp) 管理查询内的 Exchange 布局及其修订。RDD 依赖的注册句柄、执行布局与选中输出分别见[生产交接](#native-rdd-stage-handoff)。跨 Context 的局部同号不能证明依赖相同 |
| `SortShuffleManager.scala:90–109,179–191`及`BaseShuffleHandle.scala`全文 | 注册按实际能力选择handle；BaseShuffleHandle保留同一个dependency；unregister负责后端数据移除而非自行发布/撤销MapStatus | 不照搬JVM逐行序列化/外部排序/聚合内核。serializer角色必须绑定既有Shuffle原生批次传输格式；aggregator角色由DuckDB原生聚合定义承担，不能加入通用row/value codec或C++聚合状态。未支持组合明确拒绝，不能改成Gather |
| `ShuffleExchangeExec.scala:334–481` | SQL先产生合法bucket id，再创建以PartitionIdPassthrough(part.numPartitions)为partitioner的ShuffleDependency；Hash直接消费partitionIdExpression，Range先采样，RoundRobin保留源顺序敏感性标志 | [ShuffleExchangeExec](spark-plan.md#shuffle-exchange-plan) 支持的组合已生成[原生 Shuffle 依赖](#native-single-shuffled-rdd)。计算键由DuckDB，Shuffle消费原生批次执行路由；不能套Java key.hashCode或C++值计算，更不能在普通算子间导出/导入 |
| `DAGScheduler.scala:470–491,516–544,715–736` | 只沿窄链寻找直接Shuffle父依赖，遇Shuffle停止该方向；按shuffleId复用map stage；创建Stage时登记numMaps/numReduces到MapOutputTracker | [旧RDD构造](../../modules/query/lowering/physical/src/physical_rdd.cpp)与[读域派生](../../modules/query/plan/src/physical_rdd.cpp)各有职责。原生 Job 编译从真实 RDD 提取[直接父依赖](#native-rdd-stage-handoff)，再核对执行计划的生产 Stage |
| `MapOutputTracker.scala:817–853,927–932`；`DAGScheduler.scala:2007–2038` | tracker登记map状态并在失效时推进epoch；scheduler验证stage确定性和executor failure epoch后发布。shuffle注册与map输出发布是两个时机 | [OutputTracker](../../modules/query/runtime/master/include/lemo/master/output_tracker.hpp)继续保存唯一已选输出事实；新MapOutputTracker角色须消费其受控视图/适配，不另建一个能选择或替换Attempt的账本 |
| `ShuffleMapTask.scala:82–111`；`ShuffleWriteProcessor.scala`全文 | Task取得完整输入计算，再由processor取得writer、write、stop(true)得到MapStatus；失败时stop(false)，清理错误不替代原始错误。push启动在成功输出之后 | Task输入为完整DuckDB原生计划/批次，不移植JVM InternalRow迭代计算。当前Task-local编译接口不代表ShuffleMapTask或writer生命周期已接通；不得省略成功/失败终态或提前发布位置 |
| `ContextCleaner.scala:161–185,234–250`；`ShuffleDriverComponents.java`及`LocalDiskShuffleDriverComponents.java`全文 | cleaner登记弱可达性清理任务；有tracker登记时先removeShuffle数据，再unregister tracker；显式清理后源RDD可重算 | 当前是Query关闭Worker的清理边界，不是逐shuffle GC清理。必须保留读租约/缓存/异步任务寿命与源清理顺序，不能把query结束直接当shuffle最后引用消失 |

`Dependency.scala:108–208`的push-merge字段属于原对象合同：allowed与locations共同决定enabled；未启用时finalized为true；newShuffleMergeState清finalized/locations/finalizeTask/completed-map集合并推进mergeId；重复mapIndex只计一次。本批已迁入控制字段和转换，输入配置启用实际push backend时仍明确拒绝；控制字段不证明已有merge结果、IO终态或恢复能力。 源RoaringBitmap在本批以标准库原始int32集合保留去重、基数和重置语义；未移植压缩布局，不宣称相同内存成本或规模性能。

<a id="native-rdd-stage-handoff"></a>
### 当前生产设施：唯一事实来源与未对齐点

从 RDD 到运行时需要区分三种身份。源码归属见[模块说明](modules.md#当前保留的实现形态)。

1. **依赖对象和 shuffle ID**　[NativeSparkContext](../../modules/query/rdd/src/native_spark_context.cpp) 安装声明宿主后，注册工厂为实际依赖创建句柄。[NativeShuffleHandle::validate](../../modules/query/rdd/src/native_shuffle_host.cpp) 核对所属 Context、弱引用指向的依赖、ID、已发布句柄与分区信息。句柄不保存可替换的输出位置。
2. **Exchange 和直接父 Stage**　[原生 RDD 计划转换](../../modules/query/integration/src/native_rdd_lowering.cpp)交给 [Native Job 编译器](../../modules/query/integration/src/native_job_compilation.cpp)核对。`NativeJobStageIds` 将同一 SQL 的 Stage 编号空间绑定到同一个 Context。编译产物中的来源 Stage ID 只在本次编译内有效，不能用它直接查执行 Stage 或替代 shuffle ID。编译器沿窄依赖遍历，遇到 Shuffle 就停止该方向，同时匹配 ID 与依赖对象。广播构建按实际 build RDD 对象确定父 Stage。除窄依赖和 Shuffle 外的依赖类型会被拒绝。

   编译器按 Exchange ID 找到唯一生产者，记录执行 Stage ID 和输出端口。普通 Shuffle 核对 Hash、Range、RoundRobin 或 Gather 类型及句柄的分区数。Cartesian map 使用单桶。Broadcast 要求单桶且生产任务数与 build RDD 分区数一致。编译器拒绝自依赖，也拒绝从结果沿父边无法到达的多余来源。
3. **选中的生产 Attempt**　[ShuffleManager::register_layouts](../../modules/query/runtime/master/src/query/shuffle_manager.cpp) 登记 Exchange、Stage、端口、桶和生产 Task 的布局。[布局修订](../design/execution/shuffle.md#aqe-layout-adoption)核对所属管理器和修订号，沿用未改变的登记对象。布局可用并不表示已有输出。[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 的结果确认回调给出候选，[Stage 输出处理](../../modules/query/runtime/master/src/query/stage_outputs.cpp)收集已接纳的结果，再由 [OutputTracker](../../modules/query/runtime/master/src/query/output_tracker.cpp) 校验身份与布局。重复登记同一选择幂等，仍有效的选择不能被另一 Attempt 覆盖。读取快照绑定 Attempt、Worker incarnation 和摘要，撤销时必须匹配原选择。

[Result Job 关闭](spark-scheduler.md#native-result-job-handoff)时先脱离调度器。成功的准备 Job 若仍处在开放的查询域内，后续 Job 可以继续使用选中输出、Worker 作用域、Attempt 分配器和跟踪状态。查询域结束时另行释放这些资源。这一生命周期不能等同于 Spark ContextCleaner 按引用回收单个 Shuffle。

**旧轮次事件的处理差异**　固定 Spark DAGScheduler对determinate stage允许接纳合格的旧stage attempt成功输出，对indeterminate旧attempt及失效executor epoch另行拒绝；本项目的 DAGScheduler 直接忽略旧round的TaskSet终态。固定`DAGSchedulerSuite`的SPARK-5259测试也明确，等待新一轮全部完成可以正确但更保守。[同轮迟到的丢块通知](spark-scheduler.md#native-fetch-recovery)可补充失效信息，不能据此接纳旧轮次的成功输出。

### 生命周期门槛与实施顺序

`ShuffleDependency.shuffleHandle → BaseShuffleHandle.dependency → 同一ShuffleDependency`是固定源码的另一类强互持环；尚未在新C++中建立。若移植BaseShuffleHandle，不能把两条边直接变成shared_ptr或仅weak化其中一条。该证据归现有[图寿命门槛](spark-aqe.md#planning-graph-lifetime)，不另建collector，也不默认规划候选heap可管理运行对象。

**该环不阻塞所有后端注册。** 固定`ShuffleHandle.scala:23–28`只要求不透明handle和shuffleId；`ShuffleManager.scala:43–45,48–52`将handle的实现留给后端。`ShuffleWriteProcessor.write(inputs,dep,...)`另持完整dependency，不能反推每种handle必须回指它。既定架构复用原生Shuffle而非移植JVM SortShuffleWriter，[原生句柄](../../modules/query/rdd/src/native_shuffle_host.cpp)仅弱引用实际依赖并校验注册身份。持有句柄不会延长 RDD 图的寿命，也不授予读取租约。通用 BaseShuffleHandle 若需持有完整依赖，仍须单独解决图回收。

| 实施批次 / 所属模块 | 完成条件、非阻塞项与验收 |
|---|---|
| Context / Dependency / Shuffle 公共角色 | 原生声明宿主已经接入。控制注册须返回与同一依赖匹配的句柄，构造失败不能发布假成功。通用 BaseShuffleHandle 的图回收单独评估 |
| Stage 依赖与 map 输出 | [直接父依赖](#native-rdd-stage-handoff)已接入，运行时复用 OutputTracker 的选择。旧轮次、读取失败和 Worker 重生按[调度恢复边界](spark-scheduler.md#native-fetch-recovery)核对 |
| Task writer / native batch交接 | 实际DuckDB完整Task输出交给既有Shuffle，成功/失败关闭、输出发布和重算可验证；所有局部计算/聚合/内存/spill仍属DuckDB。上层永不靠类型不支持转whole-query单Task |
| 非阻塞后续 | JVM类名改为原生绑定身份、具体可选格式/聚合重载、push后端及其配置逐项归原模块；未支持入口拒绝。完成条件为原生定义跨实例恢复、能力门禁与源状态转换/失败测试，不以所有组合补齐阻挡其它独立主干 |

**已读测试及证据限制：** `ShuffleDependencySuite.scala`全文的key/value/optional combiner身份；`SortShuffleManagerSuite.scala:60–99`支持格式资格；`DAGSchedulerSuite.scala:1839–1924`（SPARK-5259，含保守等待说明）及`2884–2905`直接Shuffle父依赖；`ContextCleanerSuite.scala:132–143,173–190`显式清理重算、保活与失去引用后清理。另检索了重复Stage、fetch failure、push merge等测试入口，未逐项全文审阅；没有运行JVM suites、集群或恢复测试。这组上游测试记录只覆盖当时的核查范围。下节记录控制注册工厂，生产交接见[当前实现](#native-rdd-stage-handoff)。


<a id="partitioner-control"></a>
## Partitioner、RDD可选描述与抽象ShuffleHandle

**本批已实现控制合同，不代表数据路由、Shuffle注册或Stage执行完成。** 固定源码对应为`Partitioner.scala:42–45,138–140,163–166`，`RDD.scala:138–139`及`shuffle/ShuffleHandle.scala:28`。`ShuffleExchangeExec.scala:334–481`核实SQL先生成合法bucket id、再用PartitionIdPassthrough传递；SinglePartition分支才选择ConstantPartitioner，不是未知类型的回退。

| 固定源合同 | 当前C++实现与适配 |
|---|---|
| Partitioner抽象numPartitions/getPartition(Any) | [partitioner.hpp](../../modules/query/rdd/include/lemo/rdd/partitioner.hpp)及[实现](../../modules/query/rdd/src/partitioner.cpp)，归lemo_rdd，无DuckDB/规划/角色依赖。Any在控制接口用std::any，不定义数据行/值编码，不安装逐行回调或路由循环 |
| PartitionIdPassthrough只保存numPartitions，getPartition直接拆箱Int | 不增加构造正数断言、取模或夹取；非法bucket必须由实际Shuffle输入边界校验，不能靠该类修正。仅int32_t成功，错误boxed类型抛std::bad_any_cast。空any及nullptr_t对应源null拆箱为0，非数据NULL表达式计算 |
| ConstantPartitioner为1分区/getPartition恒0；两具体类继承对象身份equals/hashCode | 保留不同同参数对象不自动相等；C++身份hash只作进程内控制查找，非数据哈希、wire身份或跨实例稳定值。没有用“分区数相同”推断布局等价 |
| RDD.partitioner默认为None，子类可override | [RDDNode::partitioner](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)保留可选强描述，通过异构RDD视图也能取回相同对象；不自动从parent继承或填ConstantPartitioner，不从描述虚构实际partitions |
| shuffle.ShuffleHandle抽象类只有shuffleId | [shuffle_handle.hpp](../../modules/query/rdd/include/lemo/rdd/shuffle_handle.hpp)保留lemo::shuffle命名空间，基础声明归lemo_rdd。无注册动作、位置账本、dependency反向边或codec；具体原生backend描述/租约仍未实现 |

NULL及错误类型的语言适配另核对Spark固定`pom.xml`的Scala **2.13.16**，以及其[BoxesRunTime.java:91–93](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/runtime/BoxesRunTime.java#L91-L93)：null拆Int为0，非Integer对象拒绝。不引入Scala/JVM生产依赖，也不扩写成DuckDB类型转换能力。

**测试与范围：** [rdd_partitioner](../../modules/query/rdd/tests/partitioner_test.cpp)从上述固定实现直接推导断言，覆盖抽象性、对象身份、8分片直通/越界与负值原样传递、0/负分片构造、NULL及错误类型、显式单分片、RDD默认None与异构视图中的同描述、handle原ID。已读取`PartitioningSuite`的Hash/Range及defaultPartitioner测试导航和`ExchangeSuite:53–61`的实际SQL Shuffle入口；未找到这两类控制实现的独立直接测试，不能把本地断言称为上游suite已经迁完或JVM对照运行。

**所属待办与完成条件：** Hash/Range/KeyGrouped及defaultPartitioner仍归本模块，需要原生键/采样/顺序资格及context配置交接，不引入Java.hashCode或C++业务值计算。实际批次路由归Shuffle适配层，完成须证明原生批次bucket域、错误输入拒绝和多Task无重复/遗漏；当前没有调用者据本批接口改变分区数。ShuffleDependency七字段注册、后端handle租约和writer生命周期仍按[注册对应](#shuffle-dependency-port-map)推进；本批不以控制接口测试关闭这些主干缺口。


<a id="shuffle-dependency-registration"></a>
## ShuffleDependency七角色与控制注册工厂

[ShuffleDependency<K,V,C>](../../modules/query/rdd/include/lemo/rdd/shuffle_dependency.hpp)保留父RDD、partitioner、serializer、keyOrdering、aggregator、mapSideCombine和shuffleWriterProcessor。`std::pair<K,V>`只适配源Product2类型，不定义wire/行值编码，也不在这里产生数据。`ShuffleDependencyNode`是源泛型依赖的C++异构桥，可取回同一父RDD和注册对象，不替代Dependency/窄依赖，不成为第二套计划。Serializer/Ordering/Aggregator/reader、BlockManagerId及ScheduledFuture仍为前置角色；writer、reporter和MapStatus抽象及processor非push控制链见[writer生命周期](#shuffle-write-processor)。这些接口不放行未接入的native IO。

[运行角色接口](../../modules/query/rdd/include/lemo/rdd/shuffle_services.hpp)归lemo_rdd，保持标准库核心：SparkEnv提供绑定及ShuffleManager，ContextCleaner提供源注册入口；shuffle::ShuffleManager保留register/getWriter/getReader/unregister/resolver/stop，简化getReader按源委托map域[0,Int.MaxValue)。ShuffleDriverComponents保留初始化/清理、可选注册/移除及reliable-storage角色；可选hook的默认空操作来自固定Java SPI，不据此声称外部服务已经登记。当前接口没有已部署provider，不链接旧master/worker，也不新增输出选择账本。

**构造及失败顺序：** C++静态create先按源默认参数职责解析缺省serializer/processor，再构造七字段、检查combine必须有aggregator；禁止运行对象隐式复制/移动，避免相同ID/handle绕过登记或分叉merge状态；共享句柄复制仍保留同一对象。在对象可共享后，按源执行newShuffleId→manager.registerShuffle(同一对象)→父partitions→push资格→可选cleaner→driver.registerShuffle。默认绑定须由真正native provider提供，缺失或返回空默认值时明确拒绝；显式传null保留源参数语义，实际backend仍必须拒绝不合格的IO绑定。parent/partitioner空值及manager空/错ID handle也拒绝，避免C++空解引用或假成功。注册后的后续步骤失败保持源顺序，不自行复用ID或加入源中没有的全局rollback；具体backend资源生命周期须在接线时验证。

[Source SparkContext角色](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)增加new_shuffle_id、env、cleaner、shuffle_driver_components及push配置访问；未迁移的metadata-only context调用这些方法会明确抛错，不猜测默认环境/关闭配置/无cleaner。Env的new_shuffle_write_processor是源构造默认processor的native工厂接缝，不是执行器或空writer。shuffle ID仍归实际context，不另建counter或运行图；源SparkEnv进程slot见[工厂接缝](#rdd-info-factory)。

**Merge控制与差异：** allowed、locations、finalized-mark、mergeId、push-completed及finalizeTask均保留独立字段。enabled=allowed且locations非空；未enabled时finalized为true，不等于finalized-mark为true；newShuffleMergeState只重置源列出的字段，保留allowed，不擅自取消scheduled future；重复mapIndex只计一次。JVM RoaringBitmap在此以原始int32集合保留去重/基数/重置，mergeId按32位环绕，未宣称相同压缩内存成本或规模性能。配置启用native push路径仍明确拒绝，尚未迁入RDD barrier资格、push后台及实际merge IO。

**类型/寿命适配：** key/value/combiner名字采用C++typeid作导航信息，非DuckDB类型定型或持久身份；C=void表示无combiner tag，非void类型可显式缺省ClassTag的重载仍待补。工厂当前构造该源类，派生构造资格未扩写。抽象handle不要求dependency回指；fixture只保留弱注册观察和无数据handle，证明核心本身不新增BaseShuffleHandle互持环，不证明实际后端租约/恢复已经完成。

[shuffle_dependency测试](../../modules/query/rdd/tests/shuffle_dependency_test.cpp)以编译期断言验证运行对象不可值复制/移动，并以不计算数据的真实RDD元数据对象和明确control-only服务夹具验证同对象桥、注册顺序、无cleaner分支、mapCombine缺aggregator、manager/partitions/cleaner/driver失败、空/错ID handle、缺省绑定拒绝、ID消耗与对象释放、merge字段独立性和重复push计数。显式null serializer/processor仅测试源构造参数与顺序，reader/writer/resolver均明确抛错；不以此宣称native格式或完整Shuffle已运行。固定ShuffleDependencySuite的类身份主题及Dependency.scala字段/转换为断言依据，未运行JVM suites。

**通用接口边界**　原生 SQL 可显式传入空 serializer 和 writer processor 角色，由 DuckDB 计算、[Worker writer](../../modules/cluster/worker/src/duckdb_shuffle_writer.cpp) 写出候选，Master 按[选中输出合同](#native-rdd-stage-handoff)接纳。该路径没有为任意 RDD 安装默认的通用写入实现。BlockManagerId、指标类型、可选 ClassTag 和格式重载、push 与压缩 bitmap 的支持范围分别核对。

完整Task到现有Parquet writer的[跨模块真实批次交接验证](spark-plan.md#native-task-shuffle-handoff)单独限定为本地执行与候选收据证据。该 IT 未单独验证默认绑定和 Stage 结果接纳。

Executor的[owned原生拉取接口](spark-plan.md#native-query-stream)已通过独立[NativeTaskIterator](spark-plan.md#native-task-iterator)接到Iterator<DataChunk>及Task完成清理；已由RDD.iterator夹具接入完整Task provider，该夹具不能证明任意 RDD 都有生产 compute provider。writer processor 控制链见下一节，生产 Stage 的输出接纳见[调度参考](spark-scheduler.md#native-result-job-handoff)。


<a id="shuffle-write-processor"></a>
## Shuffle writer、MapStatus与processor生命周期

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的本批对应如下；完整模块未宣称迁完。

| 固定源码 / 已核读测试 | 当前结构 / 必要适配 |
|---|---|
| shuffle/ShuffleWriter.scala:27–36全文 | [ShuffleWriter](../../modules/query/rdd/include/lemo/rdd/shuffle_writer.hpp)保留write、stop(success)可选MapStatus、getPartitionLengths；IteratorNode只提供源Iterator[_]的C++擦除视图，具体backend须检查Iterator<T>，不产生值或wire编码 |
| scheduler/MapStatus.scala:35–60 | [ShuffleOutputStatus/MapStatus](../../modules/query/rdd/include/lemo/rdd/map_status.hpp)保留marker、location/updateLocation/getSizeForBlock/mapId；非空块大小不能报0。仅抽象接口，无压缩状态或后端候选实现，不参与Attempt选择 |
| shuffle/metrics.scala全文；executor/ShuffleWriteMetrics.scala与TaskMetrics.scala:194–197 | [read/write reporter](../../modules/query/rdd/include/lemo/rdd/shuffle_metrics.hpp)保留17/5个方法，归源shuffle命名空间。manager参数以shared_ptr保留JVM对象引用寿命，backend可持有同一reporter；TaskMetrics已按[完整指标结构](#task-metrics)接入，缺失实际provider不以空实现替代 |
| shuffle/ShuffleWriteProcessor.scala全文；sort/SortShuffleWriter.scala:76–98 | [processor](../../modules/query/rdd/src/shuffle_write_processor.cpp)非push路径按manager→可覆写reporter→getWriter→write→stop(true)返回同一MapStatus；None抛错。取得writer后，write/成功停止异常及None均尝试stop(false)，清理异常不替换原始异常。C++捕获全部异常用于RAII清理，比源Exception捕获域宽，不声明涵盖进程故障 |
| scheduler/ShuffleMapTask.scala:82–111 | write保留独立mapId/mapIndex/context和dependency；环境显式注入为所属Task环境，不新增进程单例。尚未迁入Task二进制导入和RDD.iterator运行消费 |
| executor/TaskMetricsSuite.scala:121–142；shuffle/sort/SortShuffleWriterSuite.scala:82–114 | 已核读计数及空/非空输出oracle；本地有控制生命周期与[指标合同测试](#task-metrics)，不将完整源suite或磁盘writer验证称为已移植。固定tree未找到专名ShuffleWriteProcessorSuite，未证明不存在间接覆盖 |

**能力门禁与差异：** 默认create_metrics_reporter已按源返回context内[TaskMetrics.shuffleWriteMetrics](#task-metrics)同一对象；缺失TaskMetrics仍在取得writer前明确拒绝。可覆写接口保留，测试分别验证控制替身和真实指标对象的传参及清理寿命。push未迁移，processor在任何writer/输入副作用前拒绝merge allowed或非finalized配置；这是未支持路径的预检，不冒称源push控制流已移植。完整源在stop(true)后才查询allowed/locations/finalized、tracker/resolver及pusher；DependencyNode现已公开同一对象的merge访问器，后续必须恢复这两个独立guard，不能用当前预检替代完整push机制。

[shuffle_write_processor](../../modules/query/rdd/tests/shuffle_write_processor_test.cpp)直接调用生产processor，验证成功顺序、原始handle/mapId/context/custom reporter身份、write/stop(true)/None失败的stop(false)、清理再次失败保留原异常、取得writer前的环境/reporter/get失败不误停、reporter清理寿命、默认reporter同一指标对象、缺失TaskMetrics与push副作用前拒绝。它不执行DuckDB或磁盘，不替代[原生Task真实IO](spark-plan.md#native-task-shuffle-handoff)。

**所属待办 / 完成条件：** [TaskMetrics/累加器结构及默认reporter映射](#task-metrics)已接。控制链验证不涵盖指标从采集到 driver 接纳的全过程，也不能证明默认 writer provider、push 的 tracker/conf/resolver/pusher 或压缩 MapStatus 可用。生产路径的输出选择与读取租约见[运行时交接](#native-rdd-stage-handoff)。


<a id="rdd-iterator-selection"></a>
## StorageLevel与RDD.iterator选择

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`对应：common/utils的StorageLevel.scala全文、StorageLevelMapper.java全文、MemoryMode.java完整枚举；RDD.scala:334–339、369–408；BlockManagerSuite.scala:436–453的factory对象缓存及序列化身份oracle已核读。未运行JVM suite，也未移植其BlockManager/Java序列化数据路径。

[StorageLevel](../../modules/query/rdd/include/lemo/rdd/storage_level.hpp)保留五字段、13个常量、两类工厂、flags、validity、hash、memoryMode、equals/clone、description/toString及精确名称Mapper。强intern cache以mutex维护同值工厂对象身份，clone仍为独立对象，常量独立于factory cache。源只限制replication<40；非正值仍可描述，由isValid另判。C++采用不可变owned元信息；JVM Externalizable、公开反序列化构造及readResolve不引入本地wire，from_flags是native factory重建而非Java流解码。MemoryMode仅为源存储描述，不实现C++内存管理或替代DuckDB预算。

[RDD<T>](../../modules/query/rdd/include/lemo/rdd/rdd.hpp)增加源final iterator入口、StorageLevel.NONE字段与getStorageLevel、computeOrReadCheckpoint和getOrCompute接缝。非缓存调用computeOrReadCheckpoint：未物化检查点调用原compute；物化后通过firstParent<T>().iterator传递同一split/context，原计算的错误不触发回退。默认storageLevel是NONE；[persist/cache/unpersist控制](#rdd-persistence-control)已可标记存储意图，非NONE选择实际进入getOrCompute。该接缝明确拒绝未接通的native BlockManager/TaskMetrics，不做C++值缓存、不忽略存储要求或生成Gather；已测试拒绝分支，不宣称缓存数据命中/写入已完成。

[storage_level](../../modules/query/rdd/tests/storage_level_test.cpp)覆盖固定常量literal oracle、factory缓存身份、clone、并发intern、flags/hash/validity/名称及复制数边界；[rdd_core](../../modules/query/rdd/tests/rdd_test.cpp)覆盖非缓存/检查点分支的原始split/context身份与错误传播，并验证未接缓存接缝拒绝而不进入compute。[真实Shuffle IT](spark-plan.md#native-task-shuffle-handoff)用一个有3个真实Partition的RDD，经生产RDD.iterator选择完整DuckDB Task provider，3个独立engine输出保持原完整行袋/桶域oracle。该RDD子类和provider由fixture组合，不是已安装的生产TaskRDD或调度器。

**所属待办 / 完成条件：** runtime-rdd的persist/unpersist控制已接；真实native块注册/移除后端、getOrCompute的cache hit/miss/失败及指标仍需按源接通，保持原生批次和唯一已有输出事实；LocalRDDCheckpointData/可靠检查点实际存储读取尚未实现。[TaskMetrics结构/default reporter](#task-metrics)已接；真实指标采集/回传、typed Shuffle backend/MapStatus、Stage/per-map接纳及Task跨实例导入仍是真正主干阻塞。额外存储级别后端资格、日志/展示和类型函数细节明确按owner后续实现；不因元信息可描述就放行未支持存储策略。


<a id="rdd-persistence-control"></a>
## RDD持久化意图、注册及解除顺序

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`对应为RDD.scala:166–205及213–226，SparkContext.scala:313–315、2141–2151，ContextCleaner.scala:153–155。已核读ContextCleanerSuite.scala:119–129、154–170与DistributedSuite.scala:175–190、323–344的真实缓存/清理oracle；实现范围限于调用控制，集群与块存储的数据路径仍需独立实现验证。

[RDD<T>](../../modules/query/rdd/include/lemo/rdd/rdd.hpp)保留persist(level)、persist()、cache()、unpersist(blocking=false)与私有allowOverride helper。默认级别MEMORY_ONLY；返回同一个RDD引用；按值相等而非指针判断已设级别。同值重复persist不重复注册，非NONE改成不同级别先抛错。首次NONE→任何级别按源先可选cleaner.registerRDDForCleanup，再context.persistRDD，最后原子发布StorageLevel；NONE本身允许作为参数，重复persist(NONE)因此会再次登记。isValid不被额外当作此方法的源外门禁；实际缓存后端仍须资格校验，不能因登记意图就声称存储成功。

[SparkContext角色](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)增加persist_rdd/unpersist_rdd；[ContextCleaner角色](../../modules/query/rdd/include/lemo/rdd/shuffle_services.hpp)增加register_rdd_for_cleanup。默认未安装实现明确抛错，不伪造空provider成功。源SparkContext的持久化表是弱值，cleaner也是弱注册；接口本身不实现另一张数据/输出账本。provider须保持同一对象、ID域及弱可达性，并在unpersist回调内完成原生removeRdd→移除登记→通知的所属职责；当前没有生产provider，不能把测试替身的删除当作真实块删除。

unpersist不论当前级别是否NONE都交context(id,blocking)，成功后才写NONE；移除回调失败保持原级别。cleaner/context登记失败时不发布新级别，不加入源外回滚：若provider已部分登记后抛错，修复归其自身状态/清理合同。StorageLevel引用采用C++原子shared_ptr承接源volatile字段，不额外发明全局锁或并发事务保证。

[rdd_persistence](../../modules/query/rdd/tests/persistence_test.cpp)直接调用生产RDD API，通过控制角色替身检查精确对象、顺序、同值/不同值、NONE/无cleaner/NULL参数、登记各阶段异常、解除失败与blocking传递、弱引用无环。标记非NONE后实际iterator到getOrCompute拒绝，原compute计数不变；unpersist后才恢复原计算选择。该测试不执行缓存磁盘/内存IO，不替代真实provider/BlockManager及数据结果验证。

**明确缺口 / 完成条件：** native Context/cleaner provider及真实块移除仍待按上述顺序接线；getOrCompute/native cache及真实指标采集/回传仍缺。LocalRDDCheckpointData/localCheckpoint类型与API尚未实现，本批persist只覆盖现有非local类型；其transformStorageLevel与allowOverride=true分支、解除后的lineage警告须在该模块按源实现，不能把缺失Local类型默认为已有local恢复保证。Java弱引用队列/日志适配及额外存储后端资格归对应runtime owner后续，不要求本轮顺带补齐。


<a id="rdd-properties"></a>
## RDD确定性与barrier资格传播

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读RDD.scala:2072–2135、MapPartitionsRDD.scala:59–67、RDDBarrierSuite.scala:24–50及DAGSchedulerSuite.scala:3477–3486。新方法归[标准RDDNode](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)及[rdd.cpp](../../modules/query/rdd/src/rdd.cpp)，仅规划/运行元数据；不执行SQL、抽样、聚合、排序或gang scheduling。

**确定性：** final output_deterministic_level以源lazy字段缓存protected get_output_deterministic_level结果。无父依赖按源默认DETERMINATE；普通依赖传递父资格；ShuffleDependency通过现有擦除视图识别。父partitioner与目标按equals相等时不把它当真实shuffle改变资格；否则父INDETERMINATE保持，父非indeterminate且同时有keyOrdering/aggregator为DETERMINATE，剩余为UNORDERED。所有父候选均求值再取最大枚举id，不能见第一个INDETERMINATE就掩盖后续getter错误。父partitioner、目标及ordering/aggregator查询保留源短路/失败顺序，无失败降级成默认级别。

**Barrier：** public is_barrier调用protected get_is_barrier并lazy缓存，默认过滤所有ShuffleDependency后检查剩余父；不是只检查NarrowDependency。即使partitioner相同，shuffle依赖类型仍截断barrier标记。源MapPartitionsRDD的isFromBarrier/orderSensitive属于该具体RDD的额外override，尚未移植其计算类；protected接缝保留，不用基类冒充这些具体规则。

C++通过每个RDD独立的recursive properties_lock_与optional字段发布源lazy值，区别于state_lock_，避免资格求值与检查点发布形成反向锁序；false/DETERMINATE仍是成功缓存，异常不发布、后续调用重试。资格读取适用于合法RDD依赖DAG，未声明能求解循环数据依赖；运行图shared_ptr寿命门槛独立。此缓存是元数据缓存，不存业务批次。

[rdd_properties](../../modules/query/rdd/tests/properties_test.cpp)用固定规则literal矩阵覆盖三种父资格×排序/聚合组合、同值/异值partitioner、普通/多父/barrier与短路、异常重试及并发单次发布；同步暂停资格求值时仍能发布检查点，且普通检查点不冒充Reliable类型晋级。[shuffle_dependency](../../modules/query/rdd/tests/shuffle_dependency_test.cpp)另经真实注册工厂构造production ShuffleDependency，验证同一擦除对象被识别并截断barrier、产生UNORDERED；两者均不声明真实shuffle IO或任务恢复已完成。

**未接主干与完成条件：** ReliableRDDCheckpointData具体类/存储尚未移植，因此未接其materialized→DETERMINATE特例；不能将现有任意CheckpointData成功都当可靠检查点。实现该源子类后须按原final getter在读取cached结果前判可靠状态，并验证前后状态与缓存交互。MapPartitionsRDD/抽样等具体RDD规则、原生Task provider对引擎实际语义的资格映射、Stage.isIndeterminate/故障接纳仍待接入；基类默认假设不是任意DuckDB SQL可重算性的证明。[RDDInfo.fromRdd工厂](#rdd-info-factory)已接真实getter；未支持的来源、scope解析或类名绑定仍拒绝，不能放行空快照。


<a id="accumulator-core"></a>
## TaskMetrics前置：AccumulatorV2与原对象身份

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读util/AccumulatorV2.scala全文（本批实现Metadata/Context/V2/LongAccumulator部分）、scheduler/AccumulableInfo.scala、InternalAccumulator.scala、executor/TaskMetrics.scala及TaskContextImpl.scala:296–298；测试核读AccumulatorV2Suite、AccumulatorSuite、InternalAccumulatorSuite。后三者的Stage/真实序列化集成未执行或移植，不以基础类覆盖代替。

永久接口见[accumulator.hpp](../../modules/query/rdd/include/lemo/rdd/accumulator.hpp)、[accumulable_info.hpp](../../modules/query/rdd/include/lemo/rdd/accumulable_info.hpp)及[实现](../../modules/query/rdd/src/accumulator.cpp)。源泛型以AccumulatorV2<In,Out>保留；既有TaskContext擦除角色AccumulatorV2Node用于metric身份与异构收集。AccumulableInfo保持源scheduler命名空间，物理头文件归标准库lemo_rdd以供累加器返回观察值，scheduler_core单向依赖它，不新增反向依赖。optional<any>只承接源观察记录Option[Any]，不用于DuckDB行、函数、聚合状态或业务批次，也不是通用serde。

**注册与失败：** metadata初始缺失，id/name/countFailedValues必须先有metadata；注册先拒绝重复metadata，再分配全局ID、发布metadata、进入原对象弱表，最后调用cleaner。cleaner/getter失败保留已生效注册，不能擅自回滚。对象需由shared_ptr持有才可注册或执行对象传送钩子。Context按源putIfAbsent登记，同ID不覆盖（包括已过期槽）；get过期返回空但不删槽，numAccums包含这些槽；remove幂等，测试clear不重置ID。弱表不延长业务/查询对象寿命；生产cleaner注册/移除仍待真实provider。未移植过期告警日志，不能将不告警解释成已自动清理。

**身份与对象钩子：** driver端缺失name时回查同ID原对象，executor只读自身metadata；isRegistered按同ID可取对象判断，不要求指针相等。copy/copyAndReset复制数值而不复制注册metadata。write_replace按源driver分支要求已注册→复制并reset→检查zero→赋原metadata（内部指标去name），executor分支调用with_buffer_serialized。read_object在字段恢复后翻转side，driver→executor时向当前真实TaskContext登记同一对象；反向不登记。两个函数仅为源对象生命周期钩子，尚无原生字节codec或跨实例传送接线；不能直接调用它们冒充独立实例往返。[TaskContextImpl的TaskMetrics委托](#task-metrics)已安装；缺失metrics时明确拒绝，[MetricsSystem来源查找](spark-scheduler.md#metrics-system-sources)已由实际TaskContextImpl委托；应用级实际安装、完整Task及生产宿主仍未接。

**LongAccumulator：** sum/count独立原子字段，add(0)也递增count；isZero同时检查两字段，setValue只改sum，copy不带metadata，merge仅接LongAccumulator及其子类。unsigned存储/运算保留JVM Long回绕；avg空值为NaN，不新增源外零分母默认值。独立读不保证sum/count事务快照，metadata注册/修改不承诺并发事务。该类只累积运行指标，不执行SQL聚合。

[accumulator](../../modules/query/rdd/tests/accumulator_test.cpp)采用AccumulatorV2Suite:24–54固定数值oracle，另从源码导出注册顺序/失败、弱表过期槽、同ID/名称回查、Some(null)与None、sum/count回绕、copy元数据隔离及对象hook断言；8线程登记800原对象验证ID与弱表。Task fixture仅观察对象回调，不伪造TaskMetrics；hook测试明确不是wire往返。

**所属待办 / 完成条件：** [runtime-scheduler的TaskMetrics结构/注册/合并及TaskContext/default reporter](#task-metrics)已接；[Stage 新轮次](spark-scheduler.md#stage-core)也已注册真实指标。CollectionAccumulator已按源用于block观察记录，DoubleAccumulator仍归同模块后续，当前未定义该具体类，不用Long假充；JVM Product/toString、Some(0/-1)对象驻留及告警适配为非阻塞细节。原生Task codec必须保留metadata/side、driver重置与任务登记，独立实例实际验证后才能启用传送；driver合并/heartbeat/失败值接纳仍由scheduler及唯一Attempt事实负责，不在本批提前累计候选结果。现有Storage/Task/Stage主干缺口仍未因弱表可用而闭合。


<a id="task-metrics"></a>
## TaskMetrics：指标身份、采集对象与重建

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读executor/TaskMetrics.scala全文、InputMetrics.scala、OutputMetrics.scala、ShuffleReadMetrics.scala、ShuffleWriteMetrics.scala、InternalAccumulator.scala、AccumulatorV2.scala的CollectionAccumulator、TaskContextImpl.scala:296–298、ShuffleWriteProcessor.scala:35–37以及TaskMetricsSuite全文。对应[TaskMetrics及四组指标](../../modules/query/rdd/include/lemo/rdd/task_metrics.hpp)、[实现](../../modules/query/rdd/src/task_metrics.cpp)、[完整名称常量](../../modules/query/rdd/include/lemo/rdd/internal_accumulator.hpp)归标准库lemo_rdd；仍不依赖引擎或scheduler执行模块。

**结构与身份：** 四组指标始终构造，保留源37项内部累加器及LinkedHashMap的插入顺序；C++以只读有序条目表及名称查找保存同一批引用，不按字段名排序或换对象。测试属性“存在”由native配置adapter注入include_test_accumulator，启用时在末尾追加第38项；当前没有生产配置接线，不解析真假字符串冒充源presence。name表以call_once承接源lazy，异常后可重试。nonZeroInternalAccums过滤zero但总保留resultSize。

**三种注册：** new不赋metadata；empty为每项分配新ID、名称及countFailedValues=true但不进原对象弱表；registered在empty后逐项进全局弱表，不调用SparkContext；register_with_context逐项调用实际accumulator注册并通知cleaner，失败保留源顺序与部分发布，不做新事务回滚。empty不能再次走register_with_context而重新赋ID。

**外部及临时读指标：** registerAccumulator独立写锁追加，保留重复项/顺序/原对象；withExternalAccums在读锁中执行只读且即时的回调，accumulators返回内部后接外部的快照。shared_mutex配线程局部读深度承接Java的可重入读锁，允许同时读者；禁止回调写入或read→write升级，不能返回惰性读取视图。每依赖保留独立TempShuffleReadMetrics；create/merge共用其独立monitor。merge仅在temp非空时把17项目标setValue(0)，再按所有temp的当前全量add；不清temp、不累加历史汇总。Temp字段采用unsigned atomic承接JVM Long回绕与heartbeat读的原子性，不声明全字段一致快照。totalBytes/Blocks只按源remote+local求和，merged指标不额外计入。

**重建与错误：** from_accumulator_infos只读存在name/update的项，未知名忽略；已知Long值严格类型匹配后set，重复项最后覆盖，updatedBlockStatuses按原collection类型set；不从value取值、不复制metadata或外部项、不注册。from_accumulators按名称匹配内部项，先复制源metadata再typed merge；重复名累加且最后metadata胜出，未知/缺名保留原对象到external。类型损坏直接抛错，无忽略或转换。两个入口不是scheduler候选接纳或去重，不能接到未选中的Attempt后直接累计全局事实。

**实际接缝与边界：** TaskContextImpl.register_accumulator已按源直接委托其TaskMetrics，缺失metrics明确失败；[MetricsSystem/getMetricsSources来源域](spark-scheduler.md#metrics-system-sources)已接实际委托，应用级实际安装及生产宿主仍未接。ShuffleWriteProcessor默认reporter直接返回该TaskMetrics内的shuffleWriteMetrics，原writer处理链保留同一引用；inc/add与dec/setValue保持源语义，不夹零。源JVM GC/CPU/堆内外字段保持描述与单位，native provider尚未采集，零初值不是实际采集证明。DuckDB仍独占Task计算、内存、spill；这些指标不实现内存管理器。

CollectionAccumulator<T>按源同步追加/合并、copy/reset及返回值快照承接updatedBlockStatuses。BlockId/BlockStatus仍为真实类型前置引用；tuple持其shared引用，不创建虚假block后端。Collection的C++值语义快照不复制业务批次，不扩成通用数据serde。JVM List对象编码/对象驻留不是本批传输实现。

[task_metrics](../../modules/query/rdd/tests/task_metrics_test.cpp)核对37项literal名称顺序、三种注册/部分失败、nonZero例外、源数值oracle、Collection拷贝/自合并、17项临时读指标及重复合并/后续增长、两种重建及损坏类型、TaskContext真实委托、读锁重入/双读者与写者隔离。[shuffle_write_processor](../../modules/query/rdd/tests/shuffle_write_processor_test.cpp)增加真实TaskMetrics默认reporter到writer控制角色的同一对象交接，原异常与push拒绝测试保留。没有执行JVM suite、真实block IO、独立实例codec、生产heartbeat或driver调度接纳。

**验证边界**　[Stage.makeNewStageAttempt](spark-scheduler.md#stage-core) 已按创建、注册、替换 StageInfo、递增轮次的顺序接入。原生 Stage 观察现有 DAG 轮次，Job 生命周期见[调度参考](spark-scheduler.md#native-result-job-handoff)。指标注册不能单独证明引擎和 Shuffle 的实际采集、测试配置、跨实例回传或选中 Attempt 的接纳，需要分别核对成功、失败和重算路径。BlockId/BlockStatus及block manager、SQL双写reporter、DoubleAccumulator和展示属于各owner后续，不阻塞本批永久结构，不启用未支持路径或建立第二份输出权威。


<a id="rdd-provenance"></a>
## CallSite 与 RDDOperationScope 创建来源

本节对应固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`core/src/main/scala/org/apache/spark/util/Utils.scala:87–94`及`rdd/RDDOperationScope.scala`全文；实际核读`rdd/RDDOperationScopeSuite.scala`全文，并核对RDD.scala:1876–1887、SparkContext.scala调用点/本地属性、storage/RDDInfo.scala:59–71和SparkEnv.scala:236–251的接缝。永久值结构已由[RDD构造捕获与fromRdd](#rdd-info-factory)消费；SQL scope与JSON映射仍未接。

| 源结构 / 机制 | C++已接合同与差异 |
|---|---|
| CallSite case class及SHORT_FORM/LONG_FORM/empty | [call_site.hpp](../../modules/query/rdd/include/lemo/rdd/call_site.hpp)保留util命名空间、两个不可变独立文本值、精确property keys与empty；原生值相等/哈希保持一致，不承诺Scala Product反射或JVM hash数值 |
| RDDOperationScope(name,parent=None,id=nextScopeId.toString) | [operation_scope.hpp](../../modules/query/rdd/include/lemo/rdd/operation_scope.hpp)和[实现](../../modules/query/rdd/src/operation_scope.cpp)保留name/parent/id全部不可变字段、字符串ID、进程级AtomicInteger从0递增，显式ID不消费counter；uint32运算映射源Int环绕，非新ID分配权威。无整数ID或非空名称门禁 |
| getAllScopes、equals/hashCode | 祖先从最外层至自身，保留同一对象引用；值相等比较全部id/name/parent，不是仅ID或父指针。None与Some(null)独立；后者的祖先访问明确报错。get_all_scopes需shared_ptr保活，与其它native引用图一致；迭代收集避免源递归调用栈依赖。native hash只保证相等一致，不作跨语言wire键 |
| RDDInfo.scope | 由前置声明改为实际永久scope类型，仍为optional shared reference，不克隆成Stage/Job身份；Scope与Stage/Job没有固定一对一关系 |

[provenance_test](../../modules/query/rdd/tests/provenance_test.cpp)使用源Suite:41–52的同值相等和三层祖先顺序oracle，补充字段差异、原父引用/结构相等、显式空文本/非数值ID、None/Some(null)、RDDInfo同对象交接及四线程共2000次ID分配。CallSite key/empty直接依据源定义。ID环绕是实现算术核查，未执行跨2^31次分配；没有运行JVM suite。

### 原生调用栈的记录与展示

生产 provider `native_read_stack_call_site_capture()` 在原调用线程采集真实栈地址，随后继续通过原 `CallSite` 文本、查询快照、属性作用域和 Stage/RDD 元数据交接，不增加缓存、线程或 wire 字段。macOS 正常查询使用系统 `backtrace_image_offsets` 批量记录每帧 Mach-O UUID、相对 `__TEXT` 的偏移及原始地址；短式为首个调用帧，长式保留原顺序的所有调用帧。UUID 用于匹配保留的二进制/dSYM，偏移避免仅有绝对地址时的 ASLR 歧义；源制品未保留时不能保证恢复函数名。开启现有 query trace 时仍生成原详细符号文本，未识别 UUID 的帧回退原 `dladdr` 路径。其他 Unix 平台保留原行为，不据 macOS 测量宣称收益。

平台依据为 Apple Libc-1725.40.4 / `1103367a8dc1949a6f77e8f2d1ba16b24e803c7a` 的 `gen/backtrace.c:237–247` 与 `tests/backtrace.c:123–153`：系统批量返回 UUID 与 image offset；测试从实际模块头和基址独立核对身份/偏移。另核读固定 DuckDB 2.0.0 的 `StackTrace::GetStacktracePointers/ResolveStacktraceSymbols`、`Exception::ToJSON`、`ErrorData::ConstructFinalMessage/FinalizeError`，借鉴采集与展示分离，不引入 DuckDB 错误类型到 RDD 值合同，也不照搬其仅部分错误采栈的策略。Spark 固定版本的显式覆盖（含空文本）、缺字段时一次惰性采集和调用线程快照语义保持不变。正常事件的文本表示在 macOS 改为上述可定位记录，不再承诺每帧立即有函数名；它不影响查询规划、SQL 结果、来源覆盖或异常恢复。

### 尚未接入的主干和非阻塞细节

- **JSON与withScope：** to_json/from_json/to_string目前明确拒绝，未安装Jackson对应的控制元数据映射，不引入引擎或临时JSON模型。withScope两重载尚未移植；归RDD来源模块。完成条件为源Suite:54–135的JSON顺序/祖先round-trip和嵌套属性行为，并补ignoreParent、body异常恢复及畸形旧scope的边界。源在try之前解析旧scope，noOverride按“存在”判断（包括空文本/false），finally恢复原始scope和noOverride字符串；allowNesting=true不清父noOverride。不能以typed scope构造证明这些入口已支持。
- **真实创建捕获：** [RDDNode已在构造期保存creationSite并按源读取scope属性](#rdd-info-factory)；属性缺失得到None，存在值则调用明确拒绝的JSON入口，不能伪造解析成功。[属性与调用点helpers](#context-properties)已保留缺失/空值/删除、clone及覆盖语义；下节 NativeSparkContext 已提供 typed 属性继承与快照交接；生产原生读取 request 的来源采集与属性快照交接见[原生调用栈的记录与展示](#原生调用栈的记录与展示)；其他调用入口须分别核实，不能用TaskContext共享属性身份替代继承clone。C++无法直接复刻JVM调用栈，需提供实际前端/宿主来源绑定，未支持时拒绝，不填CallSite.empty。
- **fromRdd工厂：** [实际工厂已接入](#rdd-info-factory)，不再是统一拒绝入口；仍按所需来源、JSON/配置及类名角色的真实能力逐项拒绝。真实Stage/StageInfo工厂与退出依赖归[运行scheduler owner](spark-scheduler.md#native-scheduler-host)。
- **展示细节：** JSON展示、JVM诊断/自动方法名、源class简单名formatter等按上述所属模块补齐；尚未支持的路径不得以typeid原字符串、空快照或假成功替代。先闭合真实创建元数据前置，再随Stage同批实现fromStage，不把补齐所有展示重载作为下一模块前提。


<a id="context-properties"></a>
## SparkContext 属性与 CallSite helpers

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`源码证据：SparkContext.scala:377–385、799–831、2425–2456，Utils.scala:2996–3003。实际读取这些段和SparkContextSuite.scala:592–603的子线程继承用例；未读取/移植整份SparkContextSuite，未运行JVM测试。

[LocalProperties](../../modules/query/rdd/include/lemo/rdd/local_properties.hpp)从既有TaskContext嵌套实现移为同一标准库字符串属性类型，TaskContext::LocalProperties保留为别名；get/set及传入对象共享身份不变。新增remove及锁内clone，clone形成独立属性对象，空文本/缺失保留；util::clone_properties(null)返回null，与源Utils一致。这里只覆盖既有字符串属性投影，不引入Java Properties非字符串值/defaults链或数据行编码。

[SparkContext helpers](../../modules/query/rdd/src/spark_context.cpp)位于既有[rdd_base角色](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)：

- get_local_property从当前宿主绑定读取，null Properties返回缺失；set_local_property的nullopt删除键，空文本保存，null Properties写入明确报错（native invalid_argument对应源null对象失败）。get/set_local_properties为宿主角色，合同要求交接原属性对象引用；实际线程属性provider尚未安装时默认拒绝，不制造全局共享属性表。
- set_call_site(String)只写短式；CallSite重载分别写两式，clear删除两键。get_call_site按源从左到右分别读短式和长式override；仅缺失字段才用一次惰性capture，空文本override有效。两override都在时不调用capture；采集失败保留原异常，不换空来源。
- capture_call_site是源Utils.getCallSite的native绑定边界；默认明确拒绝。实际PG/宿主采集与诊断formatter尚未安装，不能将测试中的显式来源当生产栈采集实现。

**native 属性继承与 Context：** [NativeSparkContext](../../modules/query/rdd/include/lemo/rdd/native_spark_context.hpp)每应用实例拥有原 atomic RDD ID 序列，必须注入真实 CallSite 捕获。它复用原 helpers 的惰性覆盖规则；stop/env/persist/shuffle/resource-profile 等未接服务仍沿原接口明确拒绝，不制造另一应用或集群权威。

[InheritableLocalProperties](../../modules/query/rdd/include/lemo/rdd/inheritable_local_properties.hpp)复用原 ThreadContext Key/Slot，每 Context 一个私有 typed key；独立 root 首次访问创建独立属性，显式 set/null 保留身份和值。capture 在父线程冻结属性，bind 为每个 consumer 再 clone，因此同一不可变 snapshot 可交多个子线程而不共享可变 Properties。普通 DynamicVariable key 无 clone hook，原引用身份不变。clone/初始化先完成再发布；失败不安装半个 binding，已有父值保持。NativeDaemonThread 仍在构造时 capture，实际子线程 bind，孙线程继承其直接父线程。

这对应固定 SparkContext.scala:378–385/799–803/2451–2456/2887–2890、Utils.scala:2996–3003，及 SparkContextSuite.scala:592–618 的继承边界。C++ snapshot 重用需 capture+bind 两次 clone，属于语言适配；不声称 std::thread 自动继承或 JVM 栈采集已实现。限定read已有真实application Context共享、request bootstrap与native stack owner，见[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)；完整应用生命周期/其它域仍待组合；JSON/withScope仍归[原待办](#rdd-provenance)。

[context_properties_test](../../modules/query/rdd/tests/context_properties_test.cpp)验证源key缺失/空/删除、独立clone跨线程交接、helper读取当前安装绑定而不缓存旧对象、null get/clone与非法写、双override绕过失败capture、单override、一次惰性采集及求值顺序、原错误身份和缺宿主拒绝。夹具只为helpers提供属性对象及明确来源，不实现生产ThreadLocal provider；跨线程clone测试不冒称跑通源自动继承用例。TaskContext和TaskMetrics沿已有聚焦入口验证该属性类型移动未改变其共享身份/注册合同。


<a id="rdd-info-factory"></a>
## RDD 构造来源捕获与 RDDInfo.fromRdd

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`证据：实际核读RDD.scala:1876–1889、storage/RDDInfo.scala:59–71、SparkEnv.scala:236–251、SparkContext.scala:3132–3133、internal/config/package.scala:292–296，以及SparkClassUtils.scala:74–75。fromRdd没有找到直接上游专用测试，断言按实际源字段和失败顺序建立；未运行JVM suite。

[RDDNode](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)及[构造](../../modules/query/rdd/src/rdd.cpp)在分配原RDD ID、保存构造依赖后，从实际context.get_call_site捕获来源，再读取精确`spark.rdd.scope`属性；缺失才为None，存在（包括空文本）调用RDDOperationScope.from_json。JSON映射尚未安装时构造失败，不生成空scope替代。字段为不可变值/原scope引用，后续属性变化不重新采集。get_storage_level加入原擦除视图，RDD<T>继续返回同一实际持久化level引用，不创建新存储事实。

[工厂](../../modules/query/rdd/src/rdd_info.cpp)按源先取name（仅缺失才走格式化类名角色，显式空名称保留），持有当前dependencies的完整shared快照再保留父ID顺序与重复（物化检查点会返回临时独占快照，不能仅解引用临时shared_ptr遍历），再读当前全局SparkEnv配置选构造期来源的长/短式。随后显式按源顺序读取partitions、storage、barrier、scope及determinism，避免C++函数实参顺序差异；异常原样传播，null依赖/父RDD明确报错。返回观察快照不填缓存字节，也不是新输出选择权威。

[SparkEnv.get/set](../../modules/query/rdd/src/spark_env.cpp)以atomic shared_ptr保留源进程级volatile强引用语义；替换/清空只解除该slot的持有，调用者取得原对象后继续保活。工厂读取该当前slot，而不是rdd.context.env，也不在RDD创建时缓存配置bool；没有环境时按源使用短式。有环境时必须由实际环境提供`event_log_callsite_long_form`配置角色（源key为`spark.eventLog.longForm.enabled`、默认false），缺配置绑定明确拒绝，不能用缺能力环境冒充配置false。仅移植此slot和配置接缝，不表示完整SparkEnv/应用生命周期或默认provider已迁入。

**当前支持与待办：** 已安装显式来源/属性宿主、scope缺失且所需类名/配置角色可用的RDD可以形成真实RDDInfo。现有native类名反射未绑定时，缺显式名称的RDD明确拒绝；源码JVM getSimpleName/去美元符号不改用C++ mangled typeid。scope JSON/withScope及未覆盖入口的属性继承/来源展示继续归[创建来源待办](#rdd-provenance)，生产原生读取的已接边界见[原生调用栈的记录与展示](#原生调用栈的记录与展示)；StageInfo.fromStage仍待真实Stage同批闭合。没有全局环境是合法源分支，与有环境但缺配置角色不同。

[info_factory_test](../../modules/query/rdd/tests/info_factory_test.cpp)验证全字段、重复父ID、构造来源不随context改变、当前环境长短式切换（context.env故意不可用）、显式空名绕过formatter、持久化level与旧快照分离、缓存观察初始零、全局slot强持有/释放、配置早于分区访问且保留原错误、分区错误传播、存在空scope的构造拒绝以及缺来源拒绝。测试只读元数据，不计算数据。受构造入口影响的RDD/Partitioner/Shuffle/Exchange/原生Shuffle交接夹具改为[显式来源context](../../modules/query/rdd/tests/context_fixture.hpp)，不代表生产ThreadLocal provider或自动继承实现；数据输入、预期结果和故障强度未变。

[工厂聚焦用例](../../modules/query/rdd/tests/info_factory_test.cpp)另以真实CheckpointDataState转换和CheckpointRDD重定向覆盖物化后工厂：新父ID、三分区域、原始来源及临时依赖快照保活；不执行检查点文件读写，不扩称ReliableRDDCheckpointData或恢复执行已完成。

<a id="resource-profile"></a>
## ResourceProfile 元数据与 RDD 关联

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`resource/ExecutorResourceRequest.scala`、`TaskResourceRequest.scala`全文，`ResourceProfile.scala:49–130、244–315、350–381`，`ResourceProfileManager.scala:128–176`和`RDD.scala:1853–1873`。源码/测试摘要及Git blob已补入原固定索引，不代表整个resource包已移植。

| 原合同 | 当前C++实现与消费者 |
|---|---|
| ExecutorResourceRequest / TaskResourceRequest | [executor request](../../modules/query/rdd/include/lemo/rdd/executor_resource_request.hpp)、[task request](../../modules/query/rdd/include/lemo/rdd/task_resource_request.hpp)保存原名称/数量/脚本/vendor；请求相等含运行时类和所有字段。Task请求校验`amount <= 1 || amount % 1 == 0`，不额外加正数约束；非法数值不因Release关闭assert而放行 |
| ResourceProfile / TaskResourceProfile | [永久描述](../../modules/query/rdd/include/lemo/rdd/resource_profile.hpp)及[实现](../../modules/query/rdd/src/resource_profile.cpp)保留两张资源map、唯一ID、普通profile的`<=0.5或整数`校验；TaskResourceProfile保留原请求的`<=1或整数`域。校验成功后才分配ID；C++用显式受保护构造参数表达TaskProfile覆盖validate的构造语义，不依赖基类构造期virtual dispatch |
| equals / resourcesEqual / hashCode | equals比较运行时类、ID及资源内容；resourcesEqual忽略ID但仍比较类/内容；hash仅依赖两张资源map，请求按字段而非shared_ptr地址比较。hash为C++容器本地值，不承诺Scala数值、跨进程或持久编码一致；profile按原对象共享而非C++值拷贝。源内部ID重建和测试默认标记已保留，不以标记生成应用默认资源 |
| metadata getters | 缺值保留optional；memory原Long及单位不变；cores的Long→Int保留低32位，cpus的Double→Int保留饱和/截断，避免native越界转换。窄化规则对应[JLS 5.1.3](https://docs.oracle.com/javase/specs/jls/se17/html/jls-5.html#jls-5.1.3)。custom资源按map key过滤：task仅排除cpus，executor排除原五种内建key。scheduler amount对`<1`返回1，缺key拒绝；它不替代原始fraction |
| RDD.withResources / getResourceProfile | [RDDNode](../../modules/query/rdd/include/lemo/rdd/rdd_base.hpp)持原profile，初始空；[关联实现](../../modules/query/rdd/src/rdd.cpp)先替换字段，再向原Context的manager登记；getter和manager收到原对象。manager getter/add抛错均不回滚关联；null先清字段，再评估manager并拒绝空参数。对外调用不持RDD锁，支持回调观察已发布字段；不承诺并发修改同一RDD的事务性 |
| SparkContext.resourceProfileManager | [真实manager](../../modules/query/rdd/include/lemo/rdd/resource_profile_manager.hpp)已实现默认登记、支持门禁、索引/等价查询及调度匹配；详见[manager合同](#resource-profile-manager)。永久RDD关联已有真实manager夹具，生产Context尚未安装；缺provider仍拒绝，不新增集群接纳账本 |

[resource_profile验证](../../modules/query/rdd/tests/resource_profile_test.cpp)以ResourceProfileSuite:286–319、339–419的身份、过滤及SPARK-45527为依据，覆盖0.7两类profile差异、失败不消耗ID、请求原值/类型、不同ID等资源同hash、原对象关联、manager异常/缺失/null发布顺序及并发ID唯一性。RDD异常后字段、null求值顺序及整数边界来自原实现顺序，未在所读上游suite中找到对应直接断言；未运行JVM suite，不据此宣称资源调度/Stage创建已验证。

**必要未接主干：** 默认配置/slots与真实manager登记见下方各节，生产Context/集群交接、LiveListenerBus生产宿主及DAGScheduler窄域profile收集/合并与Stage创建仍未接（完整bus内部组合见[scheduler owner](spark-scheduler.md#live-listener-bus)）。不得把内部工厂、manager夹具或事件post角色当作生产装配完成；见[必要依赖](spark-scheduler.md#dag-registration-dependencies)。

**可暂缓细节及完成条件：** 请求toString、ResourceProfileBuilder/Java便捷重载、事件重建/序列化、配置/资源类型分支留在本owner；补齐时须有固定源对应及直接消费者/范围验证。TaskResourceProfile.getCustomExecutorResources的无Env/静态/动态分支已接下方slots合同；缺SparkEnv配置provider仍明确拒绝，不能用空map掩盖来源缺失。这些限制不阻断本节元数据/关联合同，但最终目标仍须补齐必要消费者。

本批全文核对固定 `TaskResourceRequests.scala:35–88`、`ExecutorResourceRequests.scala:36–150`，以及默认 profile 的真实上游消费者 `ResourceProfile.scala:367–438`。两个[请求容器](../../modules/query/rdd/include/lemo/rdd/task_resource_requests.hpp)及[executor 容器](../../modules/query/rdd/include/lemo/rdd/executor_resource_requests.hpp)由[同一实现](../../modules/query/rdd/src/resource_requests.cpp)迁入；`requests()` 返回独立 map，保留原 request 对象，旧快照与已构造 profile 不受后续同名替换影响。Task 的 `add_request` 保存传入原对象；空指针明确拒绝，不修改 map。每次更新先解析/构造，再加锁替换，解析/数量校验失败保留旧值。C++ 用 shared_mutex 保护源 ConcurrentHashMap 对应容器及快照；不承诺复现源弱一致迭代的具体交错顺序，不赋予多个方法组成事务的语义。

CPU/core/custom 的合法值域继承已有 request 类，不额外加入正数约束；Task 容器允许 0.7，普通 ResourceProfile 仍拒绝，TaskResourceProfile 保留源区别。四种 executor memory helper 直接调用 JavaUtils MiB 解析（无后缀为 MiB），不误用 ConfigHelpers 的负号支持。当前真实 C++ 消费者为永久 ResourceProfile/TaskResourceProfile 组合夹具；默认工厂、slots和manager的内部进展见下节，生产Context/Stage装配尚未接，不能据此声称调度接纳非法配置。资源名/脚本/vendor 原样保留；Java map 包装/显示及序列化仍按上方原 owner 待办补齐，不新增第二份台账。

对应 ResourceProfileSuite:240–284、322–337 的构造及四种 memory 断言；直接消费永久 profile 验证，不冒充尚未迁入的 ResourceProfileBuilder。另由已核源码推导旧快照对象身份、失败不替换、null 拒绝、0.7 两类 profile 边界及并发不同 key 不丢失；未运行 JVM suite，不覆盖默认工厂/生产 manager。

不证明生产manager或完整调度。

<a id="resource-configuration"></a>
## ResourceUtils 配置与需求链

固定 Spark `ResourceUtils.scala:41–128,133–242` 核读 ResourceID/ResourceRequest/ResourceRequirement、list/parse/addTask、fraction/requirements 及容量判断；`ResourceProfile.scala:393–438` 是后继默认profile消费者。实现见[资源配置](../../modules/query/rdd/include/lemo/rdd/resource_utils.hpp)与[实现](../../modules/query/rdd/src/resource_utils.cpp)，当前真实消费者为 SparkConf→解析→TaskResourceRequests→永久TaskResourceProfile/ResourceProfile 组合夹具；[默认工厂](#default-resource-profile)及[manager](#resource-profile-manager)已内部消费这条链，生产Context/Stage尚未安装；不标整个resource模块闭合。

- 配置前缀大小写敏感，按第一个点划资源名，先完成ID发现再解析；不额外拒空名，不承诺map/错误遍历排序。amount必填；整数入口用原Int32解析再扩为Long，无trim；脚本/vendor保留缺失与present-empty区别。parseAll先解析全部，再过滤非正值。
- Task配置先全部parseDouble，再过滤 `>0`，然后逐项构造/写入原请求容器。数字解析失败不修改调用方；后续request校验失败可能保留已写入项，未擅自增加事务/回滚。NaN/负Infinity/±0被过滤，正Infinity进入后续合法性检查后拒绝。
- requirements先全部解析再过滤/分类；task分类忽略大小写但不改变前缀扫描。fraction保留floor(1/amount)、ceil及JVM Double→Int饱和；executor request的Long→Int保留低32位。容量判断只用amount和缺失默认0，不把numParts当新的接纳策略。C++ ResourceRequirement按源字段比较，ResourceID/Request含运行时类；hash只供native容器，不承诺Scala数值/跨进程格式。

必要语言接缝为[Java数字解析](../../modules/foundation/configuration/include/lemo/configuration/java_number_parsing.hpp)；ConfigHelpers与资源解析复用整数原语，前者仍先trim/包配置错误，后者保持raw解析。实际核本地Scala2.13.16 StringOps:910/951与官方OpenJDK jdk17u `jdk-17.0.13+11` Integer:628–687/785–786、Double:451–605/650–651、FloatingDecimal:1368–1373/1830–2067；JDK patch仅为明确选择的语言运行时参考，不声称Spark锁定它。

Double用线性Java语法扫描后调用独立C numeric locale的POSIX strtod_l，保留原ASCII trim、精确NaN/Infinity、十进制/hex p指数、fFdD后缀、signed zero/subnormal/overflow/underflow；f不经float再舍入。非nearest舍入环境明确unsupported，不改变调用线程模式。IEEE binary64为编译前提；未做JVM全域差分或证明所有libc版本数值等价，当前只认本批代表边界与目标平台验证。Int的Unicode Character.digit仍明确拒绝，沿本owner待办，完成条件为固定字符语义及范围/错误验证。非ASCII component的equalsIgnoreCase分支也明确拒绝，完成条件为源Unicode比较/前缀组合验证。DoubleBuilder/stringConverter仍未启用，不因有parseDouble就冒称完整Double配置类型；分数错误诊断的有限数值用C locale独立的native round-trip精度显示，完整Java Double.toString格式仍属原显示待办。

`SparkException.scala:27–38` 的message/cause入口迁为[异常角色](../../modules/foundation/configuration/include/lemo/configuration/spark_exception.hpp)，配置结构错误与NumberFormatError保留不同类型，cause由exception_ptr保存；structured errorClass/参数/QueryContext与其它异常类尚未迁入，未提供静默退化入口，留配置owner后补。ResourceUtils的文件/JSON/发现plugin/分配/告警函数尚未提供，接现有集群时按真实调用方逐项核对，不新建资源分配权威。

固定测试实际核读 ResourceUtilsSuite:179–219、SparkConfSuite:418–501；本批聚焦记录覆盖ID/请求、缺失/无效/非正过滤、真实Task容器交接、分数需求和非task拒绝，另按源码推导错误前无修改、原值保留、Int窄化、精确浮点语法、ties-even/极值/长输入及舍入环境拒绝。未运行JVM suite，未验证生产默认配置/manager/真实Stage接纳。

<a id="default-resource-profile"></a>
## 默认 ResourceProfile 与应用配置声明

固定Spark4.0.1 commit同本文；实际核读 `ResourceProfile.scala:356–487`、`SparkContext.scala:3248–3260`、`Utils.scala:1129–1132,3032–3047`，以及 `internal/config/package.scala:38–42,396–412,448–465,681–682`、`Python.scala:23,54–57`。`SparkLauncher.java:73,87`仅提供executor key原常量的证据，不迁launcher职责。实现为[原package module](../../modules/foundation/configuration/include/lemo/configuration/internal_config.hpp)、[Python module](../../modules/foundation/configuration/include/lemo/configuration/python_config.hpp)、[声明实现](../../modules/foundation/configuration/src/internal_config.cpp)和[默认工厂](../../modules/query/rdd/src/default_resource_profile.cpp)。

- Package一次初始化当前八个typed声明：cores/1、memory/MiB/defaultString 1g、overhead/optional MiB、offheap.enabled/false与旧key alternative、offheap.size/BYTE/非负0、task.cpus/1及dynamic enabled/testing两个false；Python为独立module，仅迁pyspark memory optional MiB。类型、单位、元数据、校验与原Builder/Entry registry一致。模块getter返回稳定原对象，一次初始化整个已迁移集合，不按调用key懒造默认值。失败初始化保存原exception_ptr，重读不重建已经注册的部分字段；不是C++局部static默认重试，也不撤销源registry强根。native重抛原异常而非JVM模块初始化包装异常，错误结构包装留语言诊断待办。
- 默认创建先Task配置/请求，再Executor配置/请求，先写immutable summary，再构造/验证profile、消费ID、改默认ID0，最后发布profile。summary与profile均持原request对象，不能原子化成一起成功/失败。0.7任务资源可在summary已写后被普通profile拒绝，后续summary getter仍可取旧summary，default getter会重新读取配置重试；不消耗失败构造ID。
- 缓存命中不重读配置；clear只清两缓存，不重置全局ID，也不修改外部旧profile/summary；reInit仍是clear再create的两个操作。源synchronized monitor在native用recursive_mutex，summary读取补锁以避免C++数据竞争并返回强句柄；不声称复现Scala未同步summary读取的每个交错。配置回调可重入读取已有summary，无跨对象事务或新状态权威。
- standalone/local-cluster保持两次源master读取、缺cores不填1，显式cores走raw Integer无trim；其他master走typed Int。前者内存依次raw conf→SPARK_EXECUTOR_MEMORY→SPARK_MEM→1024，无单位按bytes；后者typed memory无单位按MiB。来源仍由[SparkContext helper](../../modules/query/rdd/src/spark_context.cpp)和[Utils helper](../../modules/query/rdd/src/utils.cpp)分别承担，不在工厂另造默认模型。
- offheap先bytes→MiB→JVM Int窄化，再按enabled/positive检查；request重载则直接检查原MiB amount。optional overhead/pyspark保持缺失，custom资源沿真实ResourceUtils覆盖同名key，summary保留覆盖前builtin来源和覆盖后custom请求，未自行加防冲突策略。task CPU fallback保留缺失才读取typed config的懒顺序。

当前消费者为真实默认工厂内的SparkConf→声明/解析→请求→ResourceProfile/summary及框架夹具；生产Context/Stage还未安装此默认来源；[manager](#resource-profile-manager)内部已消费。`TaskResourceProfile.getCustomExecutorResources`与slots进展见下节；不能由默认工厂通过推导manager已闭合。

固定测试依据为 `ResourceProfileSuite:46–93,107–163`、`UtilsSuite:269–287,1516–1540`；新增[module夹具](../../modules/foundation/configuration/tests/config_module_test.cpp)以独立进程验证正常/Package失败/Python失败，含并发单例、全声明registry/替换默认消费、初始化失败不重试及模块独立性。扩展[profile夹具](../../modules/query/rdd/tests/resource_profile_test.cpp)验证源默认/应用配置、raw-vs-typed单位、环境优先级、offheap/整数窄化、失败summary遗留/重试、clear后ID单调、回调可重入及并发同一profile。失败窗口、重入、ID、冲突key与溢出边界来自已核源码，不冒称全部为上游直接测试；未运行JVM suite。

**必要后继与非阻塞待办：** manager的isSupported、注册/等价复用、post消费已在下节迁入；完整listener bus的生产Context接线仍是主干，沿同一来源推进。其余package/Python声明与资源类型按真实调用方扩充原module，不能临时填默认或偷偷复用旧全局配置；native system-property来源仍未接。logInfo默认创建及SPARK_MEM弃用warning的日志桥未迁入，仅省略诊断，不改变来源优先级；完整日志/异常包装和case-class便利接口留本owner，完成条件为固定源对应与实际consumer/错误验证。这里的Spark资源描述只服务分布式计划/设施交接，不治理DuckDB Task内计算、内存或spill。

<a id="resource-slots"></a>
## ResourceProfile slots、limiting 与动态环境

固定 `ResourceProfile.scala:133–242,300–314`、`ResourceUtils.scala:410–497`、`Utils.scala:2525–2527,2609–2612`、`package.scala:684–694`及`Tests.scala:65–68`已核读；实现沿原[profile](../../modules/query/rdd/src/resource_profile.cpp)、[ResourceUtils](../../modules/query/rdd/src/resource_utils.cpp)、[Utils](../../modules/query/rdd/src/utils.cpp)，不另造资源调度器。原Package补dynamic两个typed bool，独立[Tests module](../../modules/foundation/configuration/include/lemo/configuration/tests_config.hpp)补warning-testing声明，仍共用原Builder/registry及失败初始化合同。

- shouldCheck只看显式executor cores配置，或master为yarn(ignore-case)/k8s前缀；profile自身有cores不会自行开启。profile task CPU优先，再取typed fallback；正数检查先于cores读取，coresKnown先于可容纳CPU校验写入。后续custom资源检查失败不发布slots/max/limiting，但可以留下coresKnown=true。
- slots初始为cores→1；每个custom executor资源都写入slot，正task需求才参与限制/移除待核集合。先检查executor数量足够，再算分数parts；Long乘法先回绕、有符号整除再Int窄化，不改成饱和或夹到正数。相同限制保留先前值；未配cores且无其它限制为max=1/limiting空。缺custom executor的task仍整体拒绝。
- 三项缓存按源顺序写入后才执行wasted-resource检查；testing异常保留缓存，下次getter直接取值。源monitor以recursive_mutex表达，读Option/coresKnown加锁避免C++数据竞争；getter先观察再计算，calculate不加第二次缓存跳过，允许两个已观察空值的线程如源一样串行重算。告警先快照coresKnown再触发lazy计算，保留递归时旧快照与显式execCores只改局部限制的顺序。
- validateTaskCpusLargeEnough、CPU/自定义资源浪费检测及testing抛SparkException均已迁入；普通warning/info日志桥仍留原诊断待办，不静默跳过校验或testing异常。整数运算接缝见[内部算术](../../modules/query/rdd/src/resource_arithmetic.hpp)，除零明确抛native domain_error，不触发C++ UB。浮点诊断用C locale最短round-trip候选及普通整数`.0`，常见source断言已覆盖；完整Java Double.toString极端格式仍未证明，留原显示待办。
- TaskResourceProfile保持两次SparkEnv.get：无env返回自身executor map，静态分配通过真实env.conf取原默认profile的custom请求，动态分配用自身map。native保留第二次取得的shared环境保障ref寿命；两次读取间env被清理明确拒绝，对应源第二次空访问。新增SparkEnv.conf角色缺provider拒绝，未安装生产伪配置。dynamic enabled=false短路；local/local[...]默认关闭，testing覆盖；local-cluster仍为非local。

当前真实消费者为profile getter→计算→ResourceUtils校验/递归告警与TaskProfile→实际SparkEnv slot→默认工厂；[manager](#resource-profile-manager)也已调用真实limiting；生产Context/完整异步bus/Stage接线未完成，不把此子合同标为完整资源模块或生产调度闭合。

固定测试核读 `ResourceProfileSuite:165–237`、`ResourceUtilsSuite:341–509`、`UtilsSuite:970–985`、`SparkContextSuite:957–1001`。ResourceUtilsSuite的task-only告警采用FakedTaskResourceProfile，不作为真实Env分支证据。本批扩展[profile夹具](../../modules/query/rdd/tests/resource_profile_test.cpp)覆盖CPU/custom/缺失/分数、未知cores、缓存随配置不再重算、早期known失败/重试、testing异常保留缓存和递归、显式cores局部值、原Long回绕、真实null/static/dynamic/missing-provider环境及并发。真实Env分支/失败状态/回绕/并发为按已核源码新增断言，不声称均来自上游直接测试；未运行JVM suite。

**必要后继：** ResourceProfileManager的isSupported、按ID注册/等价查询及锁外limiting/post已在下节迁入；listener bus的生产Context/Stage接缝仍是主干，不用dummy计算代替。Tests其余声明、其它配置、日志/显示与额外资源家族分支沿原owner按必要依赖继续扩展。

<a id="resource-profile-manager"></a>
## ResourceProfileManager 登记与事件接缝

固定Spark4.0.1 `ResourceProfileManager.scala:1–178`及`ResourceProfileManagerSuite.scala:1–223`全文核读；另核 `SparkEnvUtils.scala:19–32`、`Utils.scala:99–102`、`Tests.scala:70–74`、`SparkListenerEvent.scala`全文、`SparkListener.scala:293–296`、`LiveListenerBus.scala:39–44,126–159`。实际类/实现为[ResourceProfileManager](../../modules/query/rdd/include/lemo/rdd/resource_profile_manager.hpp)与[源码](../../modules/query/rdd/src/resource_profile_manager.cpp)，沿原默认profile/limiting/请求身份，不复制集群资源分配或OutputTracker事实。

- 构造保留effective dynamic→master/mode快照→进程isTesting→typed manager-testing开关→默认profile→add的顺序。mode匹配为精确yarn、k8s://、spark://、local-cluster前缀；default按ID0例外，static TaskResourceProfile有单独支持规则；跳过测试异常仅受源进程测试身份与对应flag控制，不存在always-true生产manager。
- [SparkEnvUtils](../../modules/foundation/configuration/include/lemo/configuration/spark_env_utils.hpp)保留SPARK_TESTING存在即真并短路，再查进程系统属性spark.testing存在性。native构造允许显式注入现有SystemProvider；默认未绑定且环境不短路时拒绝，不能用查询SparkConf的spark.testing代替进程源。provider只在构造时读取，模式/测试标记与原类一样固定；生产宿主仍须绑定真实来源。
- add先支持性检查，写锁内仅按ID插入原对象，解锁后调用原profile.limiting再post原ResourceProfileAdded事件；不保证两个不同ID事件顺序等于插入顺序。重复ID不覆盖旧对象、也不重算/重投，但仍先检查本次输入支持性。limiting/post失败保留索引，重复add不补投失败事件；无自创rollback或事务。
- lookup未知ID抛原SparkException，不能按注释误实现成返回default。equivalent忽略ID但保留精确class、全部资源字段，只查询已登记对象，多个匹配不承诺最早项；不存在原子查等价并插入或自动按资源去重。canBeScheduled先确认两ID已登记，effective dynamic时只接受相同ID；static task-only按原代码可匹配任意已登记executor ID，不擅自缩成仅ID0。
- native使用shared_mutex保护原索引，并用栈绑定读guard/线程内深度保留源可重入读锁（等价比较中的资源equals可以重入查询）；最外层guard持唯一底层读锁，异常/退出即解除深度，不新增profile索引或对象强根；把源canBeScheduled未加锁的contains也纳入只读锁以避免C++数据竞争，实际profile lookup仍保留独立步骤。limiting/post均锁外，回调可观察已发布索引。ID仍为源测试/历史重建可变字段，不支持与正常登记并发改ID。保留受保护UninitializedForTest构造表达原Mockito跳过构造的测试double；普通方法在无真实配置/bus时拒绝，生产只走完整构造，未证明任意Scala子类构造期virtual调用等价。

[事件](../../modules/query/rdd/include/lemo/rdd/spark_listener.hpp)保留SparkListenerEvent/logEvent默认true及ResourceProfileAdded持原profile；[LiveListenerBus](../../modules/query/rdd/include/lemo/rdd/live_listener_bus.hpp)已实现完整内部buffer/COW多队列/start/stop（见[scheduler owner](spark-scheduler.md#live-listener-bus)），生产Context仍须安装同一原bus实例。原manager角色夹具只覆盖producer投递边界，不能用该历史证据替代完整bus。本批新增真实manager→buffer→AsyncEventQueue→SparkListenerResourceProfileAdded组合，见[bus owner与具名报告](spark-scheduler.md#live-listener-bus)；同步分发现在由同一实际bus的queue消费。相关实现归lemo_rdd并保留scheduler命名空间，避免rdd→scheduler-core→rdd反向依赖；生产Context安装、真实停服和Stage调度仍未验证。

[manager夹具](../../modules/query/rdd/tests/resource_profile_manager_test.cpp)覆盖源Suite的模式门禁及1000对象等价查询，另核真实RDD.withResources→manager/事件：原对象、同ID不同内容不覆盖、不同ID等价仍分别登记、limiting/post异常不回滚/不重试、锁外观察、pending计算时索引可见、并发同ID只一次post、缺ID、进程env/system存在/短路及构造快照。producer bus为明确元数据夹具，不冒称LiveListenerBus异步机制或生产安装已完成。额外失败/并发/isTesting/canBeScheduled边界来自已核源码，不声称均为源Suite直接断言；未运行JVM suite。源码/制品证据见manager/RDD/module聚焦；旧描述纠正后的最终文档检查见文档记录。

**必要后继与非阻塞项：** 完整LiveListenerBus的生产安装、宿主系统属性与Context安装、DAGScheduler资源收集/合并和生产Stage消费仍未闭合；ResourceProfileBuilder及源后续依赖按原模块推进。manager登记/缺cores日志桥、完整结构化事件序列化及显示便利接口留本owner，按实际consumer与固定源验证补齐；不以这些诊断细节阻塞下一主干，也不以本批证明集群接纳或调度完成。

<a id="spark-conf"></a>
## SparkConf 配置存储与读取核心

资源manager所需的应用配置继续使用固定Spark的`SparkConf / ReadOnlySparkConf`，不在ResourceProfileManager里另造配置模型。实际核读Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`SparkConf.scala:38–56、278–325、399–424、461–529、723–857`及`SparkConfSuite:57–129、174–192、243–281`；alternatives中的命名key逐项回查固定`internal/config/package.scala`、`History.scala`、`Kryo.scala`，索引只新增实际核对范围；reader与Entry的后续合同见[下节](#config-reader-entry)，未核整个配置家族。

[ReadOnlySparkConf / SparkConf](../../modules/foundation/configuration/include/lemo/configuration/spark_conf.hpp)与[实现](../../modules/foundation/configuration/src/spark_conf.cpp)归独立标准库leaf `lemo_configuration`。原类拥有settings，ReadOnly只提供读取；C++用拥有的字符串和shared_mutex表达原ConcurrentHashMap，不依赖RDD、Catalyst、DuckDB或集群角色。当前真实消费者包括[spark_conf合同夹具](../../modules/foundation/configuration/tests/spark_conf_test.cpp)及[默认profile工厂](#default-resource-profile)，尚未装入生产Context/资源manager或Session；已有进程部署配置不因此被替换。

| 原机制 | 当前合同及边界 |
|---|---|
| 构造/默认加载 | 显式SparkConf(false)不读外部来源；默认构造仍请求true，原生系统属性provider缺失时明确拒绝，不静默降为false或把环境变量当JVM属性。clone按原文新建false对象，只复制实际settings |
| set/setAll/setIfMissing/remove | set覆盖原键；setAll按项调用，不承诺事务回滚；setIfMissing采用原map的putIfAbsent，不用别名感知contains替代。remove只删指定原键，旧alias仍可再次显现；C++字符串是拥有值，不提供JVM null字符串表示 |
| get/getOption/contains | 新键优先；否则getOption按固定顺序取第一个直接存在的旧键。contains递归aliases，不能改为getOption.has_value；固定链executor.maxNumFailures→yarn.max.executor.failures→yarn.max.worker.failures可使contains为true而getOption为空。缺值get抛错或返回调用者default；能力/转换错误不当作缺值 |
| 固定旧键表 | 保留27个canonical条目、31个alias及组内优先级。两个带转换分支（yarn waitTries→waitTime、kryo buffer.mb→buffer）暂未迁入，只有命中它们时明确拒绝，不返回原值、不静默选默认或下一旧键；显式新键仍优先 |
| getAll/getAllWithPrefix/clone | 返回实际settings的拥有快照，不补合成新键；prefix从返回键中去除，空prefix保留全部。clone不共享可变settings或加载外部默认。标准锁保护各次操作，不承诺多次配置调用的事务一致性；clone按原文重新lazy构造自己的reader，不共享借用原对象的provider |
| getWithSubstitution | 缺输入返回None，不强迫初始化reader；有输入经真实lazy ConfigReader替换，SparkConfigProvider借用本对象受锁保护的原settings，env经原getEnv角色委托native来源；system属性来源仍明确拒绝 |

夹具复用上游基础get/set、history aliases优先级与prefix主题，并增加原始putIfAbsent/alias递归差异、独立clone、四写线程各100键及并发clone的native反例。上游SPARK-5425测的是并发修改系统属性时构造默认加载对象，不是此处同对象并发测试；默认来源尚未实现，上游 JVM 测试未运行。两个源translation例`42→420s`及`1.1→1100k`目前只作明确拒绝路径的来源依据，不记作转换已通过。

**必要未接主干：** [Reader/Entry](#config-reader-entry)、[Builder](#config-builder)、[默认资源配置/工厂](#default-resource-profile)、[slots](#resource-slots)与[manager](#resource-profile-manager)已在所述内部范围接线。其余声明/数值单位转换、native系统属性宿主、生产Context/Session/完整异步bus/Stage装配仍未完成；通用Entry或manager局部通过不证明这些消费者闭合。后续沿原类和依赖推进，不绕过typed reader硬编码默认，并保留查询/应用隔离与错误交接。

**可暂缓细节及完成条件：** 两项旧值转换、数值/单位便利getter、setJars/Kryo/Avro/Java重载、弃用警告/Logging、validateSettings与序列化仍由本owner维护；未提供的API不能视为已支持。补齐须核固定源码转换、错误与真实调用方；尤其typed缺值/default与alias转换错误须分开验证。诊断日志缺口不改变已迁settings合同，但最终必要配置能力仍须闭合。

该配置核心的具名聚焦报告见SparkConf与模块边界；该历史结果不覆盖随后接入的reader/Entry、原生默认属性或资源manager。

<a id="config-reader-entry"></a>
## ConfigProvider、ConfigReader 与 typed ConfigEntry 核心

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`common/utils/.../internal/config/ConfigProvider.scala`、`ConfigReader.scala`、`ConfigEntry.scala`全文，`core/.../internal/config/SparkConfigProvider.scala`全文，`SparkConf.scala`的reader/get/set/getEnv调用，以及`ConfigBuilder.scala:150–192、284–288`的工厂/onCreate顺序。实际测试依据为`ConfigReaderSuite:26–59`、`ConfigEntrySuite:63–78、189–335、371–388`，不将接口或字符串夹具当作整套typed配置声明完成。

| 原职责/机制 | C++实现与真实消费者 |
|---|---|
| ConfigProvider / Map / Env / System / Spark provider | [provider接口](../../modules/foundation/configuration/include/lemo/configuration/config_provider.hpp)及[实现](../../modules/foundation/configuration/src/config_provider.cpp)归同一`lemo_configuration`。MapProvider强持原map，保留顺序修改可见性；FunctionProvider为Scala SAM的native桥，不增加配置事实。EnvProvider读实际进程环境并返回拥有字符串；SystemProvider须实际宿主property lookup，缺失明确拒绝，不拿环境或空map代替。SparkConfigProvider只读spark.*，复用同一SparkConf旧键helper |
| ConfigReader / bindings | [reader](../../modules/foundation/configuration/include/lemo/configuration/config_reader.hpp)及[实现](../../modules/foundation/configuration/src/config_reader.cpp)保留构造conf和按prefix的provider绑定。bind在并发读取前完成；get仍读构造conf，即使无prefix的替换binding被重绑。缺值get为None，不自动补注册默认值；provider异常不伪装缺值 |
| 变量替换 | 原regex、无`${`快路、按递归路径检测循环、缺失/未知prefix保留原文；replacement字面追加，`$`和反斜杠不重解释。native null输入用std::nullopt表达。替换getOrDefault在同一绑定provider缺值后查唯一Entry registry；三个默认类取默认字符串，fallback沿原provider递归，optional不展开为undefined；未知prefix不查registry |
| ConfigEntry元数据与五种Entry | [typed节点](../../modules/foundation/configuration/include/lemo/configuration/config_entry.hpp)保留key/prepend/separator/alternatives、转换函数、doc/public/version；Default/DefaultFunction/DefaultString/Optional/Fallback分开。readString先读prepend，再主键与按序懒读alternatives；只有都存在才拼接。普通typed default直接返回、字符串default缺值时替换、函数default按需重新求值；转换失败不改走默认值 |
| 单一强registry / C++构造适配 | [注册实现](../../modules/foundation/configuration/src/config_entry.cpp)保留全局强持有、原对象查询、putIfAbsent式重复键拒绝，不提供源没有的remove。C++不能在构造器安全取得拥有的shared_ptr，固定五种具体节点只能经factory完整构造后、返回前登记；后续Builder须在登记后才onCreate，onCreate失败不撤回。源码这五类没有super后的可执行构造语句；任意自定义子类构造期查registry的时序等价性未证明，不列为已支持扩展路径 |
| SparkConf / ReadOnly消费者 | SparkConf拥有唯一lazy reader，借用provider不逸出其生命周期，析构先于settings；并发首次读取以call_once发布，失败允许重试。ReadOnly泛型get经protected reader桥分派，SparkConf typed set/setIfMissing调用原converter；optional raw重载保留，null转换在写入前拒绝。读取当前settings与getEnv覆写，不复制配置或创建第二个reader权威 |

[config_reader夹具](../../modules/foundation/configuration/tests/config_reader_test.cpp)覆盖原展开/循环/过滤主题，另验证同provider fallback、构造conf与重绑default区别、顶层get与替换默认区别、兄弟重复引用、replacement字面量、lazy函数不误求值、prepend/alternative调用次序、强持有/重复与并发登记、SparkConf typed读写及并发lazy发布；[spark_conf夹具](../../modules/foundation/configuration/tests/spark_conf_test.cpp)的原拒绝期望已替换为真实reader消费者。使用明确converter的夹具不证明通用数字/单位解析器已迁入，MapProvider任意外部并发修改也不因此变成线程安全；SparkConf提供自己的受锁lookup。没有运行JVM suite。

**必要未接主干：** [Builder](#config-builder)、[ResourceProfile默认资源](#default-resource-profile)、[limitingResource](#resource-slots)及[manager](#resource-profile-manager)已有真实内部消费者；其余内建转换/声明、默认系统属性宿主、Session/Context/Stage生产装配和完整异步bus仍未接。本节factory不替代这些消费者；默认函数/转换闭包随强registry存活，生产声明须保持对应对象生命周期，不能依赖局部夹具寿命。

**可暂缓细节与完成条件：** 单项内建转换/配置键、便利getter、entry.toString/日志与序列化继续由本owner登记；补齐须有固定源函数、直接消费者及错误边界验证。两项旧值转换仍在上节明确拒绝；未接native system属性的引用也明确拒绝，不能与源未找到值的保留原文混淆。非阻塞细节不拦后继模块，但属于最终目标的必要能力最终仍须完成。

本合同具名聚焦结果见ConfigReader/Entry、SparkConf及模块边界，不证明默认属性、内建转换全集或生产资源manager闭合。

<a id="config-builder"></a>
## ConfigBuilder 与 TypedConfigBuilder 装配

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`ConfigBuilder.scala`全文、`SparkStringUtils.scala:20–22`及`ConfigEntrySuite:33–78、116–188、249–388`相关断言；Entry/Reader依赖归[上一节](#config-reader-entry)。整数/布尔转换另核固定[Scala2.13.16 StringOps:869–964](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/StringOps.scala#L869-L964)，Java trim按两端不大于U+0020字符处理；保存了版本与源码摘要，没有执行JVM或改用DuckDB SQL转换规则。

| 原职责/机制 | 当前实现与范围 |
|---|---|
| ConfigBuilder父对象 | [builder](../../modules/foundation/configuration/include/lemo/configuration/config_builder.hpp)与[实现](../../modules/foundation/configuration/src/config_builder.cpp)归既有`lemo_configuration`。保留key、prepend/separator、public/doc/version、onCreate、顺序alternatives；以factory/shared_ptr表示源拥有的父引用，禁止用栈对象构造后留下借用。TypedBuilder持原parent，后续父字段变更在create时读取，不提前冻结副本；未承诺并发修改builder |
| transform/checkValue/checkValues | transform产生新typed builder，仅包装converter，旧builder及stringConverter不变；checker对读取生效，typed set只存串。普通错误保留key/值与允许集合；native集合显示顺序不承诺Scala哈希迭代次序。structured错误类/参数重载目前整体明确拒绝，不降成普通错误，也不发布假checked entry |
| createWithDefault / String / Function | 非String默认值先经过converter(stringConverter(default))，失败先于登记/重复键检测/onCreate；String特判DefaultString，创建时不提前转换。DefaultFunction直接传入Entry，缺值调用不擅自套converter/validator。defaultString保持读取时转换，保留源String替换合同 |
| createOptional / fallback / onCreate | 均消费既有五种永久Entry和唯一registry；onCreate在真实登记后才调用，抛错不撤回原对象。调用前快照原callback，reentrant替换不会销毁当前函数状态；不另造callback或配置登记台账 |
| 类型选择与prepend | Int/Long/Boolean、Double入口先检查prepend；String允许prepend。检查发生在选择非String typed builder时，不在后续create加第二次检查；已有typed builder随后被父对象加prepend，仍按源Entry读取/转换规则处理 |
| ConfigHelpers与Sequence | [helpers](../../modules/foundation/configuration/include/lemo/configuration/config_helpers.hpp)支持ASCII int32/int64的符号、全串十进制及范围检查，ASCII boolean忽略大小写的true/false，字符串原值；数字/布尔错误保留原始未trim输入，unsupported能力错误不伪装NumberFormat。toSequence按原逗号拆分、逐项trim/过滤空项、保留顺序和重复；串化逐项用原stringConverter，以逗号连接，无额外转义 |

[config_builder夹具](../../modules/foundation/configuration/tests/config_builder_test.cpp)复用固定suite的transform/校验/序列/prepend/fallback/onCreate主题，另以真实registry与SparkConf读取验证：原parent变更可见、typed对象离开局部scope仍可create、非String默认值登记前转换、String/defaultString懒转换、默认函数不额外验证、onCreate失败后登记仍在、callback自替换时持有边界，以及非ASCII/structured重载拒绝；Double 已按下述必要配套接入，原整体拒绝断言由数值合同测试替代。当前消费者包括框架夹具、[默认声明/工厂](#default-resource-profile)及[manager](#resource-profile-manager)；生产Context/Session安装尚未完成；没有以这些局部通过宣称完整配置家族或Session闭合。

**必要后继与非阻塞缺口：** 默认资源所需应用声明已接下节；下一步按实际后继消费者迁入其余声明及必要数字/单位分支，不用裸常数绕开Builder；native system属性及生产Context/Session接线仍属主干。首批Int/Long/Boolean仅支持ASCII域；源Java解析与大小写规则还包含Unicode情况，当前非ASCII明确报unsupported，不声称源输入非法。Double入口已有下述配套；timeConf已补下述必要域，其余正则API、structured INVALID_CONF_VALUE错误类与参数映射、复杂/序列值显示、Scala Product/copy/序列化便利功能留本owner；补齐须对应固定源函数、真实调用方与格式/错误边界验证。不以补完所有这些分支作为推进后继结构的前提，但最终必要能力仍须完成。

CBO 的两个 double typed 声明现经唯一 `double_conf()` 入口创建，补齐此前明确拒绝的数字转换与显示。固定 Spark `ConfigBuilder.scala:31–36,96–97,159–168,260–262` 使用 toNumber/toDouble，非 String 默认值须 stringify→converter；本项目复用既有 `JavaNumberParsing::double_value` 的完整 Java 词法检查、C-locale 转换及 whole-string 校验，不以裸 `stod` 接受尾垃圾。NaN/Infinity、hex/suffix、overflow/underflow 与 signed zero 沿原 parser；权重等范围校验仍由各 Entry 拥有。native double formatter 使用 classic locale 与 `max_digits10` 的可移植 C++17 roundtrip 表示，保精度、负零和特殊值；不要求 shortest，十进制尾数及指数文本不承诺与 JVM `Double.toString` 逐字节一致，也不依赖仅较新 Darwin deployment 提供的浮点 `to_chars`。generic double 显示同时供默认值及 checkValue 错误路径消费，不能用六位小数截断合法默认值。新增[builder 测试](../../modules/foundation/configuration/tests/config_builder_test.cpp)及[CBO typed 消费者](catalyst-rules.md#cost-based-join-reorder)已在CBO集中记录通过；受支持macOS deployment的float to_chars编译问题已改portable classic-locale/max_digits10，隔离复审关闭，不升级整个配置模块。

Builder/Entry的默认函数、converter及onCreate均可持有其它对象；这里只验证所述native消费者，未证明任意用户闭包成环后的JVM GC等价回收。不得全局weak化源parent/entry或把局部弱句柄夹具写成所有图已回收；生产引入新的闭包持有须按实际生命周期核对。

不覆盖生产默认配置、内建转换全集或资源调度接线。

本批补齐固定 `ByteUnit.java:19–67`、`JavaUtils.java:229–240,293–374` 的字节路径及 `ConfigBuilder.scala:61–71,279–282`，由真实 `bytes_conf` → Entry → SparkConf 夹具消费。六单位直接缩放/向零整除，放大仅保护正溢出；负数放大和 `to_bytes` 正溢出按 Java long 环绕（C++ 无有符号溢出）；`to_bytes` 单独拒负，不能替换成 `convert_to(BYTE)`。解析保持源后缀表、ASCII 全串模式、先整数范围后后缀、仅 NumberFormat 错误加帮助前缀；转换溢出不被改类。ConfigHelpers 在 trim 前剥负号，typed 输出转换为 bytes 加 `b`，默认转换溢出先于登记；prepend 仍先拒绝。NumberFormatError 独立叶头维持原类型身份，无高层依赖倒置。

固定测试依据为 `UtilsSuite.scala:100–192` 与 `ConfigEntrySuite.scala:90–99,363–365`；前者是实际字节测试，network `JavaUtilsSuite` 仅目录权限测试，不列为字节证据。负溢出、符号空白顺序、错误类别及登记前失败的补充断言来自已核源码，不声称全部为上游测试。本批字节合同及文档/模块边界验证；默认工厂/必要内建配置/manager的内部合同已迁入，生产Context/Stage接线未完成；后继进展见本页资源 owner。Unicode ROOT 小写（如 Kelvin sign）仍明确拒绝，列入本 owner 后补：影响非 ASCII 后缀，完成条件为对应源大小写语义及输入/错误验证；不可当作源非法输入。JavaUtils 其他方法未迁入，不妨碍沿必要依赖继续；其范围须按真实调用方另核。

本批请求容器的代码/模块边界证据见聚焦记录；依赖描述纠正后的最终文档检查见文档记录。仅文档变更未重复运行代码测试。

资源配置首轮构建记录未执行测试：本批源码遗漏Darwin xlocale声明且使用当前目标不提供的浮点to_chars。已按目标SDK声明修复，诊断格式改用classic locale/round-trip精度；有效验证只认上方最终报告，不将首轮environment-failure分类写成外部bootstrap故障。

**ListenerBus所需时间配置依赖：** 固定 `JavaUtils.java:220–291`、`ConfigBuilder.scala:57–59,274–276`、`config/package.scala:1071–1088` 与 `ConfigEntrySuite.scala:81–88`、`UtilsSuite.scala:53–98` 已核；[TimeUnit](../../modules/foundation/configuration/include/lemo/configuration/time_unit.hpp)与[转换](../../modules/foundation/configuration/src/time_unit.cpp)原生表达JDK公开的向零除法/双向饱和合同，不搬JVM线程或执行设施。JDK17u `jdk-17.0.13+11` TimeUnit仅为语言库参考，不声称Spark固定该补丁版。timeConf保留prepend先拒绝、完整有符号整数和us/ms/s/m/min/h/d表（不接受ns）、整数范围错误先于后缀、仅NumberFormat加帮助前缀；非ASCII大小写明确拒绝。typed串化必须转换成ms，因此纳秒typed默认1经原round-trip变0；字符串默认1s读取为10^9纳秒，不“修正”源行为。Package新增原internal慢日志enabled=true/threshold=1s；[ListenerBus](spark-scheduler.md#listener-bus)消费真实声明，未关闭默认功能绕过缺口。当前只补必要时间分支，不宣称Utils/配置全集移植；Unicode等非阻塞分支沿本owner补齐固定源及实际消费者验证。

ListenerBus的类计时继续消费同一Package声明：固定`package.scala:1060–1069`的maxListenerClassesTimed保留internal/version2.3.0、默认128及>=−1校验（源错误文案仍为larger than -1）。真实[Source/类计时消费者](spark-scheduler.md#listener-metrics-registry)每次读取当前typed值，不能用裸常数或缓存旧配置绕开校验；其同对象默认/校验及module失败边界见registry/module聚焦记录。其它尚未迁入声明仍按原owner/实际依赖推进，不把本项写成Package全集完成。


SparkContext原`stop_in_new_thread`已由同一Context的native daemon实现，logger/rethrow及实际bus consumer见[唯一退出owner](spark-scheduler.md#context-stop-thread)。这没有安装完整stop/exitCode/marker guard，也不证明本页未安装的localProperties宿主、Context生产构造和组件退出已经完成。

LocalProperties.snapshot新增锁内字符串map观察，用于[MetricsConfig](spark-scheduler.md#metrics-system-sources)的原Properties.asScala迭代；不改变原对象、clone或字符串域，不实现Java Properties文件codec/defaults链。

[原Task基类及kill/collectAccumulatorUpdates](spark-scheduler.md#task-core)已消费本Context的中断monitor、pending和实际TaskMetrics；只闭合这些内部合同，完整run、Worker取消/指标回传与原异常附属信息交接仍未接。

TaskContext为[SQLConf只读配置](catalyst-catalog.md#sqlconf-core-port-map)增加标准shared_from_this能力，仍无SQL/Catalyst反向依赖；新配置provider按原JVM引用语义强持真实Context并live查询。未拥有Context的SQL只读构造路径拒绝，原栈上Context其它生命周期操作不变。配置作用域不是Task.run/native执行/恢复完成证明。

LocalProperties的原Java Properties monitor按[SQLConf批量set合同](catalyst-catalog.md#sqlconf-core-port-map)提供with_lock桥，逐项访问与批量scope共用可重入锁，保证校验回调期间同线程属性读取及其它线程排他；不是新增属性副本或执行/取消权威。

NativeSparkContext 本批七项聚焦覆盖实际 RDD 构造、四线程128个ID、独立Context、惰性CallSite错误身份、父子/兄弟/孙线程及snapshot多次绑定、null和真实bad_alloc后可重试；同时复验原ThreadContext、Context helpers、SQLConf scope和模块边界。限定read生产采集/request bootstrap已由[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)承接；该历史七项本身不证明PG。

### Native carrier 与窄 Shuffle 注册能力

原 ShuffleDependency 模板增加第四个 Carrier 参数，默认仍 std::pair<K,V>；原两/三参源码API及Options/注册/merge控制语义不变。RDD<Carrier>/Dependency<Carrier>保持真实元素类型，不用pair行循环包装DataChunk。typed/erased父身份共用原同一对象；serializer/processor默认仍按原env解析，显式null保留源语义而不宣称native IO已接。

ShuffleRegistration只暴露原register_shuffle；完整ShuffleManager继承该能力并保reader/writer/resolver等合同。SparkContext默认shuffle_registration仍取原env/manager，错误与顺序不变；只在原initialize注册位置消费窄角色，id→register→parent partitions→push→cleaner/driver仍同一个代码体，不增加注册表、输出选择、codec或另一状态机。C++模板实例需重编译，不承诺旧二进制ABI；wire不变。

固定Spark4.0.1 Dependency.scala注册/merge与原suite为依据；第四个carrier和能力拆分是native batch适配，未搬JVM行机制。本批五项通过，包含原pair/default/异常顺序、前置声明DataChunk的真实typed依赖、仅注册能力的宿主、弱寿命、注册失败未进入后续hook，以及原writer/context/RDD依赖与模块边界。该fixture不构造batch值、不持reader/writer或假成功codec。Native Context声明宿主见下节；后继Single/Gather与普通Hash RDD及EP实现见[Shuffle接缝](#native-single-shuffled-rdd)。该foundation报告不证明后继执行、真实Shuffle或恢复。

### RDD 编译会话的取消与释放

查询构造连接与后续 RDD 编译连接独立。`NativeReadPlanningApplication` 将本次 `NativePlanningCancellationScope` 的弱取消句柄与冻结绑定环境一起交给 `BoundPlanningServices`；服务不持有请求检查闭包，也不取得关闭查询的职责。没有查询取消句柄的独立服务继续支持原有调用。

每个 `BoundCompileSession` 在环境安装前登记本连接的中断订阅，在创建前、安装前后及连接访问入口检查取消。订阅由会话持有，正常退出、安装失败或异常展开都先撤销并排空回调，再销毁底层会话/连接；Runtime 的持有覆盖连接生命周期。回调只调用该连接的 DuckDB `Interrupt`，不进入规划 owner、不关闭连接。仅提供同步检查闭包而没有可订阅 token 时，保留入口检查，不宣称可异步中断。

查询编译出口收到 DuckDB 中断异常时重新执行原查询取消检查：已取消则传播 `Cancelled`，未取消则保留原生异常，不把任意编译错误改写为取消。查询编译作用域退出后弱句柄失效，不保活请求、不把旧查询的迟到取消传给随后 AQE 会话。编译产物、布局及递归 owner 的保活仍由原 Member/Root、原生值和租约负责，不能以取消代替这些释放责任；Task/Worker 取消与恢复不由本接口接管。

固定依据为 DuckDB 2.0.0 归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `Connection::Interrupt/~Connection`、`ClientContext::Interrupt/InterruptCheck/Destroy` 和 `test/api/test_api.cpp` 的运行中中断及连接/数据库退出用例。保留逐连接中断与原生资源析构机制；弱作用域句柄及会话订阅是 Lemo 查询生命周期适配，不新增取消权威。已有 `native_rdd_layout_reuse` UT 注册入口补充取消拒绝、原生检查点、独立会话隔离、异常退出撤销、请求释放和迟到取消用例源码；`native_read_planning` 的独立查询 owner 场景在真实编译配置回调抛出中断，区分原查询已取消与未取消的异常交接。该场景验证出口分类，不替代真实 RDD 编译期间中断的整合运行。本增量未编译或运行，取消延迟、CPU/内存收益及完整 AQE/Worker 交接仍未验证。

### 固定源编译交接的断言范围

公开结果的实际 RDD 根在本次 EP 编译作用域中登记直接执行所需的默认布局。仅对固定环境下的单个非缓存文件源及其投影（`ProjectExec` 或 `NativeScalarEvalExec`）、Filter 链，输入为真实边界且未另行声明输入存储时，允许一次原生编译准备两份输出。字段 ID、顺序和类型必须相同，显式布局可以改列名或放宽可空性。两份布局均以原生根、实际属性和行域证明独立校验，分别签发带各自输出 Schema 的 Task 计算。完全相同的布局沿用原精确复用，字段 ID 不同仍独立编译。封存仍按完整输入身份和默认 Schema 精确查找；未命中走原路径。不同作用域不共享结果。

核读 DuckDB 2.0.0 的 `LogicalOperator::Serialize`、`PhysicalPlanGenerator::ResolveAndPlan` 和 `test/api/test_plan_serialization.cpp`。Lemo 的 `serialize_fragment` 保存原生算子树、环境、来源及输出类型，输出列名在树外。复用仅限此次编译的算子序列化结果，保留 DuckDB 的类型与列绑定检查，沿用 `finalize_native_task_fragment` 的逐份签名校验。未复用 Connection 或改变 Worker 协议。

`native_rdd_execution` 的 `actual_ep` 夹具使用现有 Session、真实 RDD backend、生产 `with_environment` 包装及编译服务计数，覆盖 Scan、Project、Filter 及 Project/Filter 链的默认布局、前端列名和不同字段 ID。预期编译会话数依次为 1、1、2，另核对公开结果 Schema、重复 export、两份独立签名和相同的算子载荷。该夹具未覆盖 `NativeScalarEvalExec` 变体。冻结包装仅供规划，夹具不据此声明包装提供 TaskServices 或直接执行 core；结果仍由原 Worker EP 路径独立验收。

编译阶段检查无 executor、租约、URI 定位和重复 split；逐个核对固定分区的原始 slice/来源 occurrence 与 EP 输入、直接输入描述中的 URI/range/端口。实际编译产物另在新词法作用域核对精确命中，改变输入角色或独立存储声明必须未命中；未命中不代表该改写后的 selection 是可执行域。NULL/重复文件出现次数和完整 Worker 行袋以固定输入生成规则独立核对。既有非冻结 provider 与不同布局用例保留，不放宽生产复用准入。

### 无外部输入的编译产物交接

EP 编码成功后，仅对实际结果 root、无 selected 输入/端口/来源、无内部 phase/marker/keyed 角色的唯一完整区域，在同次 owner frame 内保留已认证编译产物。EP 和 Shuffle 读取策略校验成功后，原 GraphCompiler 经封存端私有入口交接；不在 RDD 上登记候选、不新增缓存或 Task 协议，也不跳过原封存。

封存仅在 OneRow 支持链、空结果支持链及实际 LocalTable/Range 叶子的既有无源域内考虑候选，重验 owner 和默认存储契约。合法显式布局与默认契约不同时仍独立编译。端口/来源、原生 Region recipe、分区数和来源类型证明仍经原胶囊准备及 core 单次发布；异常、取消及重入状态沿原处理。其他域、切分区域、歧义候选及未取得候选的路径继续原编译/export，不提前发布半成品。

依据固定 DuckDB 2.0.0 的 LogicalOperator::ResolveOperatorTypes、PhysicalPlanGenerator::ResolveAndPlan：保留实际原生类型/列绑定验证，只交接已有不可变且认证的 Task computation，不复用 Connection/Binder。此为 Lemo 两条执行合同间的适配，不是上游缓存迁移。既有 native_rdd_execution 的 actual_ep 场景新增无源默认/显式布局、编译次数、重复 export、编译阶段无 executor/lease、直接 compute 不再编译及双路径完整结果断言源码。本增量未编译、未运行；失败注入、其它叶子组合、实际回收与性能收益仍无本轮运行证据。

### 输出布局的显式准备与编译复用

职责与有效期以[编译布局合同](../design/planning/compilation.md#输出布局的准备持有与证明)为准。`prepare_native_rdd_output_layout` 显式准备默认或指定存储布局，每次调用都返回独立准备结果；`prepare_native_rdd_output_schema` 是独立值准备入口，与对象准备共用相同资格和取值规则，但不构造受管 layout；它不是字段 getter。 公共结果列及 TopK/Sort 键装配在一次有效 owner frame 内取得所需属性/排序 Borrow 向量并局部复用，避免循环中重复构造整组向量；不跨回调或 frame 保存，也不改变身份、槽位、类型、NULL 性与排序校验。已有布局的消费者直接读取其 schema、映射和行载体，不从 schema 再反向构造布局。

[默认存储模式校验](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp)在一次调用内从实际父 RDD 取得业务属性并推导默认存储模式，同时与已有布局核对 owner、业务属性和存储模式。Limit、CollectLimit、CollectTail、TakeOrdered 和 Window 使用这一入口。显式存储模式即使与默认值相同，仍保留显式来源。TopK 的直接键序号、输入类型和物理子节点校验在各自调用内使用同一列向量，重绑或下一次校验重新取值。见[布局测试](../../modules/query/spark_task/tests/native_rdd_layout_reuse_test.cpp)。

Aggregate/Sort binding 接收已准备布局并保留可追踪引用。region 输入可携带生产者已准备布局，仍保留独立存储声明；`prepare_native_rdd_input_layout` 核对真实 owner、当前属性和声明，缺少现成布局时明确准备。编码器的预期布局与编译器对真实原生输出的证明仍各负其责；零列、显式 override、TopK/Shuffle 阶段资格和跨连接重验沿原边界保留。

`NativeRDDCompilationReuseScope` 只管理已有固定源编译结果复用，不缓存默认布局；保留完整输入身份、角色、存储声明、有效输出 schema、固定环境及词法生命周期限制。没有新增对象级布局缓存或执行阶段。 Range/PreparedExchange 的现有编译复用同样在查找前验证提供的输入布局，不能用命中绕过存储声明漂移或 owner 错配。

源 AQE 重规划沿用 `RangeCompilationReuse` 的有界索引。初次降低有 Shuffle 的执行图时，若没有在消费准备阶段的索引，可记录固定绑定环境下的完整源片段（数据源、Range、本地表或单行源及其投影和过滤链）。初次降低结束后索引只读，由本次查询的图外 Result action 持有布局 Root 和不可变编译定义。重规划只在实际 RDD 身份和输出存储声明都相同、没有显式输入切口时复用，命中仍打开绑定会话检查取消与环境，并校验实际输出布局。其他片段正常编译。每次候选仍独立构造执行图、验证已完成前缀并执行原有准入和恢复流程。

这里借鉴 Spark 4.0.1 `AdaptiveSparkPlanExec.createQueryStages` 和 `QueryStageExec.newReuseInstance` 区分共享产物与当前消费者的做法。Lemo 的复用对象仅为已封存的编译定义，匹配要求同一实际 RDD，不按规范化计划共享物化结果。DuckDB 2.0.0 的 `LogicalOperator::Copy` 和 `test/api/test_plan_serialization.cpp` 通过独立恢复继续优化，Task 仍在本次执行的上下文恢复原生计划，索引不持有连接或可变算子。

固定依据为项目 DuckDB 2.0.0 源码归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）中的 `LogicalOperator::ResolveOperatorTypes`、`PhysicalPlanGenerator::ResolveAndPlan`、`BoundStatement` 及 set-operation 用例。保留 DuckDB 对真实原生类型/列绑定的验证，Lemo 的布局和存储交接是本项目职责适配，不是移植上游布局缓存。契约用例归现有 `native_rdd_layout_reuse` 注册入口；本整理尚未编译或运行验证，也未证明性能收益。

### Native Context 的 Shuffle 声明宿主

NativeShuffleHostOptions显式选择实际push配置、NoExternalDriverRegistration或真实ExternalShuffleDriver，以及可空cleaner。原capture-only Context无host，Shuffle能力继续拒绝。新host只分配原per-Context atomic Shuffle ID，并持私有identity token及无map registrar；NativeShuffleHandle不可复制，只保存不可变partitioner/分区数快照、token与weak dependency，校验真实Context/id/未发布注册与发布后dependency。不会持父Context形成环，不维护Attempt/location/有效输出/runtime layout。

原注册末尾提为SparkContext::register_shuffle_driver，缺省仍获取原driver、按原空检查并调用原register_shuffle。Native NoExternal分支仅采用固定ShuffleDriverComponents.java optional register hook的空语义，不提供完整driver getter或冒称initialize/remove/可靠存储。实际LocalDiskShuffleDriverComponents初始化需真实BlockManagerMaster，remove需真实删除owner，未将其替换为全部空成功。真正storage/执行生命周期仍归原EP运行时。

注册发生在parent partitions之前；后继partitions/push/cleaner/driver失败仍消费ID、不复用、不新增unregister补偿。host本身不初始化外部driver、不提前登记运行布局；外部副作用归注入owner。源码依据固定Spark4.0.1 Context AtomicInteger/cleaner可选、BaseShuffleHandle、SortShuffleManager.registerShuffle、SPI及LocalDisk类和ShuffleDriverComponentsSuite；weak ownership/窄hook是C++适配，不移入JVM服务。

覆盖nativecarrier、跨Context/id/重复publishedhandle拒绝、弱寿命、push提前拒绝、实际driver/cleaner次序与失败ID消费。生产显式Spark规划入口现已安装该声明host，具体范围见下节；该注册报告本身不证明后继IO能力或完整Shuffle迁移。


<a id="native-single-shuffled-rdd"></a>
### SinglePartition 与普通 Hash 的 native shuffled RDD 接缝

[NativeShuffledRDD](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)与[实现](../../modules/query/spark_task/src/native_rdd.cpp)沿原SparkPlan backend消费已选的 `ShuffleExchangeExec(SinglePartition)` 或已资格的 `HashPartitioning`，只接同Context、同服务、同物理child的真实native父RDD。宽依赖是实际 `ShuffleDependency<int32_t, DataChunk, void, DataChunk>`，typed/erased父身份一致，取得并校验同一已发布NativeShuffleHandle；Single使用原ConstantPartitioner，Hash使用原PartitionIdPassthrough(n)。serializer、writer processor明确传入空角色，不取默认JVM IO能力；无key ordering、aggregator或map-side combine，不把空角色解释为可执行codec。

Single保存一个原 `CoalescedPartitionSpec(0,1)`、index 0的真实分区，以及 `CoalescedPartitioner(parent,{0})`；普通Hash按全部原reducer构造 `CoalescedPartitionSpec(i,i+1)`，index与原bucket一致，`CoalescedPartitioner`保存完整 `0..n-1` starts。尚不接受任意coalesced、partial或mapper spec。固定Spark4.0.1 `ShuffledRowRDD.scala:33–42,82–106,147–165`的spec/partitioner/依赖与分区构造、`ShuffleExchangeExec.scala:368,399`的SinglePartition→ConstantPartitioner及原identity路径已核读。采用其依赖和partition描述；DataChunk carrier、声明host及交原Worker EP是本项目适配，不迁入JVM逐行配key、Spark reader/writer或新的IO服务。输入Schema在构造时封存为实际父Task的storage输出，后继native编译及EP引用同一封存合同；完整交接归[SQLExecutionRDD→EP owner](spark-plan.md#真实-sqlexecutionrdd--ep)。

**Hash键与family合同：** [NativeHashShuffleBinding](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)在注册前资格化并保存不可变输入、storage Schema、分区数、键ordinal/ExprId及原生规划层的 `NativeHashContract`。只接受确定性的实际AttributeReference；按原AttributeSeq的first-ExprId定位并封存完整实际input occurrence；键引用允许已消除SubqueryAlias的qualifier及保守nullable差异，其余事实仍核对，不按名字合并，不丢键顺序或重复。构造与EP消费分别复验输入身份、类型、NULL资格、Schema和分区数。键仅允许当前已资格的native binary scalar；非binary collation、未资格annotations、opaque/native编码类型及复杂键表达式明确拒绝，不由C++重新求值或计算hash。

HashContract绑定实际DuckDB引擎版本、`duckdb_hash`、`unsigned_hash_modulo`、有序键类型和逐键comparison事实。[NativeHashContract](../../modules/query/native_fragment/include/lemo/native_planning/hash_contract.hpp)由原生规划层构造和比较，复用原native physical builder的同一comparison实现；Task适配只绑定键，CLI才导出只读physical描述，未复制类型/比较policy或建立family registry。Hash键绑定由EP映射为实际sealed storage field IDs，保序且保留重复；map输出及reader全map/bucket域继续交原Worker Shuffle批路由和原Stage输出权威。固定Spark `partitioning.scala:271–321,693–731`、`ShuffleExchangeExec.scala:343–346`与`EnsureRequirements.scala`兼容/重分区规则是键语义、原PartitionIdPassthrough和两侧兼容的依据；数值hash采用上述native family，不要求逐值等于Spark Murmur3。

当前 Hash backend 还接纳 Range、LocalTable 及其实际窄链、Union、Coalesce 和有合法投影键的 OneRow 计算输出；按真实父依赖、布局及键重新绑定，不依来源族猜测可用性。零行/零分区保持完整 reducer 域；零业务列没有合法直接 Hash 键，仍拒绝。新增 Range/LocalTable 空与非空、Alias 和重复键断言仅已写入测试源码，未编译、未运行。

原Spark的HashShuffleSpec/EnsureRequirements隐含统一hash实现。现封闭native profile仅接已资格的native Hash与不发布外来Hash属性的固定源，故统一family可由实际输入边界及RDD→EP proof证明；这不授权任意来源的Hash属性兼容。以后接混合family、source partition属性或partition reuse时，必须把family/键比较身份带入EnsureRequirements之前的兼容证明，不能只在writer附标记或根据相同键数/桶数认定可复用。

`get_preferred_locations`缺真实MapOutputTracker时明确拒绝；Shuffle边界的本地 `RDD.compute`同样明确要求实际local Shuffle IO，当前不安装。声明对象不维护Attempt、选中输出、位置或runtime布局；实际发布、读取、重试与清理仍沿原Stage/Task/Shuffle权威。[生产显式Spark规划入口](../../modules/application/src/cluster.cpp)已安装声明host：push=false、`NoExternalDriverRegistration{}`、可选cleaner为空；实际IO仍交原Worker，未安装本地RDD Shuffle IO或外部driver。现PG实证仍为窄读；普通Hash实现不代表生产宽域闭合；PG宽域、RoundRobin、复杂键表达式、其它partition spec、混family/source partition reuse、宽域恢复、AQE及完整Session仍缺。

Single/Gather历史增量的日常构建完成；11项集中检查对应10项通过，剩余旧Scan缺backend错误文字断言修正后单项补验通过。新单测证明typed宽依赖/handle/spec/封存Schema和未安装IO的明确拒绝；真实双Worker测试证明3map→1reducer、NULL/重复输出、独立DuckDB结果及EP重放。它不证明Hash、AQE或生产宽域已闭合；58fba90f固定快照独立静态审查未发现可操作问题；未重跑测试，多Gather链仅静态核查。

普通Hash增量的11项集中检查对应9项通过；两项分别暴露Task层直依赖EP类型及夹具错误固定优化前Alias身份。Hash合同封装回原生规划层，保原模块边界；夹具按真实优化后键、selected物理Hash及actual parent输出独立推导ordinal/字段ID，保键名序/重复/nullable/完整rowbag。a5ca095d固定快照独立审查未发现可操作问题，该Hash审查已闭合；不登记生产PG Hash或整个Shuffle模块闭合。


<a id="native-inner-shuffled-join-rdd"></a>
### 双输入 ShuffledHashJoin 的 native RDD 与编译边界

[NativeJoinRDD](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)承接实际已准备的普通 Inner/LeftOuter 和 BuildRight 的 LeftSemi/LeftAnti `ShuffledHashJoinExec`，不接 BHJ、SMJ、skew 或其它 Join 类型；接通与验证状态见 [LeftOuter 交接](spark-plan.md#native-left-outer-shuffled-join)及 [Semi/Anti 交接](spark-plan.md#native-semi-anti-shuffled-join)。直接 Shuffle 输入使用真实 `NativeShuffledRDD`。同 Context、同查询服务、同 reducer 数是两侧共同要求；两端不可变 HashBinding 必须属于同一 native family，完整有序 Hash 键与实际 Join 两侧 AttributeReference 逐项对应，保留重复键。物理 child、完整 attribute occurrence、原 handle/typed dependency、普通 `[i,i+1)` spec 和必要物理要求在[实现](../../modules/query/spark_task/src/native_rdd.cpp)复验，不按相同 schema 或桶数认定可组合。

RDD 保存左右实际父对象和两个真正的 `OneToOneDependency<DataChunk>`。`NativeJoinRDDPartition(index,left,right)`保存同 index 的两个原父分区；`get_partitions`拒绝不等长域，并交原 RDD 分区缓存管理。它适配固定 Spark 4.0.1 `ShuffledHashJoinExec.scala:103–137` 和 `ZippedPartitionsRDD.scala:45–89` 的 zip 控制语义；[SHJ do_execute](../../modules/query/execution/src/joins/shuffled_hash_join_exec.cpp)保留 streamed 先于 build 的初始化/失败顺序，逻辑左右端口不随 build side 改名。原 `ZippedPartitionsSuite.scala:28–39`、`JoinSuite.scala:209–213,1177–1210`、`EnsureRequirementsSuite.scala:308–329,362–383`及原生 Join 测试已核读。JVM HashedRelation、逐行 join 函数、zip iterator 求值和 TaskMetrics 不迁入 C++；局部 Join、内存与 spill 由现 DuckDB 完整 Task 树承担，未运行 JVM suites。

<a id="native-fixed-single-join"></a>
**两侧各有一个完整固定分区的 Inner Join**

[结果端读取准备](../../modules/query/integration/src/native_read_planning.cpp)可在创建 AQE 阶段前把自动选择、无提示的普通等值广播哈希连接改为本地连接。要求原构建侧是直接广播交换，逻辑条件为普通列等值或其合取，允许已有绑定证明安全、确定且不抛错的数值拓宽，准备后的两侧键须为同类型直接属性。排除 NULL 安全比较及其他计算键，没有额外 ON 条件或须保留的输出顺序。两侧均须经确定、无子查询且不会抛错的投影或过滤到达固定扫描，各有一个实际分片、无运行时过滤和分组分区，且各自的逻辑统计均满足会话的单分区字节上限。不能由统计大小或请求的分区数推断完整性。显式策略、显式重分区、有限读取、表写入和显式来源合并不做此改选。任一条件无法证明时沿用原计划。

两侧分别以窄依赖 `Coalesce(1)` 声明实际分布，保留构建侧、逻辑端口和原等值键。[RDD 准入](../../modules/query/spark_task/src/native_rdd_planning.cpp)核实两侧同属一次查询、分组前后各一个分区、真实固定源及键的列身份。沿既有双 OneToOne 依赖和 `SingleJoin` 的 Complete 输入域在同一 Task 执行，保留各自快照和文件输入。全局排序或无分组聚合可直接使用满足要求的输出分布。执行失败、取消和清理由原 Task 路径处理。

Spark 4.0.1 的 `SparkStrategies.JoinSelection` 默认优先广播，`EnsureRequirements` 在双侧 SinglePartition 满足大小约束时可保留原分布，`ShuffledHashJoinExec.doExecute` 对齐左右分区。参照 `EnsureRequirementsSuite` 的单分区兼容检查和 `JoinSuite` 的提示用例，Lemo 在取得实际分片后才改选，继续由 DuckDB 执行本地连接。[双 Worker 用例](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)覆盖键重复、NULL、无匹配、端口顺序、排序、聚合、取消和回退。

**多输入身份与生命周期：** `task_inputs()`返回实际 detached 物理叶边界及其真实 RDD owner，Source/Shuffle 各一叶，Join 两叶，Project/Filter 沿真实父链重定位到本 detached 树的边界指针。临时返回 vector 强持 owner，自身不缓存含 self 的 vector；RDD 只持 detached 计划及实际父 RDD，避免原 SparkPlan 执行 LazyTry 与自身 RDD 形成环。多叶的 `input_boundary`、`boundary_rdd`、`scan_boundary`、`source_rdd`单值访问明确拒绝，不能任选一侧冒充 Source。Join 缺 MapOutputTracker 的位置查询、本地 compute 缺实际 Shuffle IO 均明确拒绝，未通过逐父 iterator 或空成功实现计算。

**CBO 与显式 SHJ 策略的组合见证：** [原网络测试](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)新增真实三 fixed Scan 的已知 footer 行数→[默认 CBO 配置/DP 批次](catalyst-rules.md#cost-based-join-reorder)→Planner/RDD/EP/双 Worker 对照，保留原两表场景。测试只在原 `ExperimentalMethods.extra_optimizations` 的 User Provided Optimizers 批次为已完成 DP 的 Join 附加现有 SHUFFLE_HASH hint；对应固定 Spark `SparkOptimizer.scala:98` 的公开扩展位置，不前置 hint 令 DP 跳过，也不替换默认规则或手造优化后物理计划。不同键链 `A.key=B.key`、`B.value=C.key` 使上层 Hash 为真实分布要求；该 SHJ 见证仍使用两端实际 Shuffle RDD；当前 SMJ 已另有 Aggregate/Inner SMJ computed 输入接线，见下方分区沿用复核，不能把本见证限制扩大为全部 Join backend。默认 CBO 仍 off；仅设 preferSortMergeJoin=false 不能把 fixed Scan 的未知 size 证明成可建本地 Hash 表，固定 `joins.scala:314–336,530–543` 另要求 local-size 与 muchSmaller，测试不以 stored bytes 伪造该资格。新增 off/on/unknown 三制品及 on 制品重放独立计为四执行，代码按真实三来源 3+2+1 map 与两个 4-reducer Join 检查每执行 14 selected Tasks、完整读取域及 schema/NULL/重复袋；上述四执行/56 selected已由CBO网络组合记录通过，原两表场景保持；隔离独立静态审查无可操作问题。不声明默认 Join 策略、任意三表 Join、星型/列统计或恢复已闭合。

普通单等值键 Inner SHJ 可直接消费内层普通单键 Inner SHJ 的计算分区。实际输出列、Hash 键位置和顺序、分区数、Hash family 及同查询归属均须一致，计算侧经已有 Hash lineage 证明接入。原 PostgreSQL／Iceberg 三表等值查询在缺少该资格时报 Hash Shuffle lineage 错误，修复后的 `pg_iceberg_master_scan` 回归通过。参考 Spark 同分区消费以及 Inner SHJ 保留分区属性的用例。 [Spark SHJ](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala#L124) · [Spark JoinSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala#L1176)

普通 RightOuter SHJ 支持 BuildLeft 和 BuildRight，复用同一双 Hash 父、真实双 OneToOne 依赖和 reducer zip 域；左输出 nullable 扩展、右输出及 partitioning 保持。BuildRight 输出排序为空。资格、上游证据和未执行验证见 [RightOuter SHJ](spark-plan.md#rightouter-shuffledhashjoinbuildleft)。

普通 FullOuter SHJ 源码增量支持 BuildRight / BuildLeft，复用双 Hash 父/双依赖与 reducer zip 域；两侧输出 nullable，输出分区为原 reducer 数量的 UnknownPartitioning、排序为空。FullOuter Broadcast/SMJ 继续拒绝，无新 Stage/协议/状态权威。上游依据及未运行断言见 [FullOuter SHJ](spark-plan.md#fullouter-shuffledhashjoinbuildright)。

**已选区域的纯编译：** `NativeRDDRegionSelection`只接受实际共享 RDD 根，以其 `region()`为物理根；每个 cutoff 携带实际子树指针和真实 owner。编译器沿已知 Source/Narrow/Join RDD 与 detached 物理子树对应，核对完整输出与查询 Context/服务，在 Shuffle 处停止，拒绝跨 wide 切入源、外来同 schema owner、无关物理克隆或未使用边界。Source 的固定 schema/列映射、Shuffle 的 sealed producer schema 不可替换；实际 Join cutoff 可使用调用方选定的完整 storage 输出 Schema，但必须保宽度、类型、可空性资格和合法唯一 storage 名字。它只提供计算描述，不解析最新快照、不重新 split、不打开文件或创建 Task。

每次编译持独占真实 compile session；所有 metadata proxy 与原 `compile_native_task_region`共享同一 Binder 索引域，端口按实际输入 occurrence 显式分配并返回 `NativeRDDTaskPortBinding`。单输入保留旧 `source_port`兼容值，多输入为零；调用方消费完整 port map。普通 Join 复用原 `serialize_native_fragment`，复合 Join 复用原 `serialize_native_composite_join_fragment`，经同一 finalize 得到 checked Task；未增加协议、行 codec 或第二套输出权威。上层 Local 只绑定实际 Join 输出 cutoff，不能再次把整个 Join 编入 Local。真实 JoinSpec 与后继单输入 LocalRegionSpec 交[原 region assembler](../../modules/query/lowering/physical/src/physical_regions.cpp)合成既有 native region IR，再沿原 Worker restore 执行；两端 Shuffle reader 是 Join Task 的外部输入，不另造两个 reader consumer Stage。EP 选择、端口/结果 metadata 的完整合同归 [SQLExecutionRDD→EP owner](spark-plan.md#真实-sqlexecutionrdd--ep)。

[native_join_rdd_test](../../modules/engine/duckdb/tests/native_join_rdd_test.cpp)定义双依赖/zip 分区、原 SHJ 委托、双端口 checked 编译、实际 Join cutoff、外来 owner/Schema 拒绝、本地 IO 缺失和 weak 释放断言；[网络测试的 Join 模式](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)定义原 NativeReadSession/QE、两 Hash map 域、双 Worker 与独立 DuckDB 行袋/重放对照。13项集中检查对应11项通过；Optimizer资格夹具在两项补验通过，网络绑定修订后受影响四项全部通过，含上述单测与真实3Stage/9Task网络Join及重放。生产PG read补验通过，保原四读查询/三Task、5s预算和0A000拒绝后继续读；不证明PG无hint Join。09daa24f固定快照独立审查未发现可操作问题，该Join审查已闭合。BHJ 的限定 Inner 双 build side、LeftOuter/LeftSemi/LeftAnti BuildRight 与 RightOuter BuildLeft executeBroadcast/广播对象源码交接见 [广播增量](spark-plan.md#native-broadcast-join-rdd)，尚未编译/测试；Inner BuildLeft 和 RightOuter BuildLeft BNLJ 也复用同一广播声明/右 streamed 窄依赖，源码接入及未运行用例见[BNLJ接缝](spark-plan.md#native-broadcast-nested-loop-rdd)；其余 BHJ 父族/共享哈希/运行实证、SMJ 的运行实证（其双父视图/实际do_execute/有序片段源码增量见[SMJ合同](spark-plan.md#ordered-hash-join-codec-decision)，未编译/测试）、无 hint 的 PG Join 入口、外部 family/partition reuse、AQE、宽域恢复及未测空输入组合仍未由本接缝闭合；不把已迁单机 Join lowering 扩称这些分布式能力。

Join接续实测发现键引用qualifier可保留已消除的SubqueryAlias，而实际输入已无该qualifier。固定 `BoundAttribute.scala:68–90`和本项目BindReferences按ExprId绑定；HashBinding的matches_key因此规范去除引用/输入qualifier，并以实际input nullability核保守nullable引用；实际输入可NULL而引用声称非NULL仍拒绝。actual input封存与Schema/类型/metadata检查仍严格。诊断另确认FilterExec按原basicPhysicalOperators.scala:220–244把IsNotNull输入强化为非NULL，引用可仍保守nullable；原BindReferences使用实际input nullability。对应合法qualifier/保守NULL反例与真实Join链已在上述四项通过；先前诊断记录保留实际差异，未把测试预期放宽为仅schema相同。


<a id="native-sort-rdd"></a>
### Sort 的 native narrow RDD 与不可变排序证书

LocalTable/Range 来源的片内 Sort 接缝与尚未运行验收范围见[分片内排序](#native-partition-local-sort)；以下排序证书、依赖及单机职责仍适用，来源融合不新增物化边界。

[SortExec.do_execute](../../modules/query/execution/src/sort_exec.cpp)通过 typed backend.sort 返回实际 `NativeNarrowRDD`；复用原 `OneToOneDependency<DataChunk>`、父分区对象和多叶 `task_inputs`，不建立 Sort 专用运行时或新的物化边界。固定 Spark 4.0.1 `SortExec.scala:107–126` 调用 `mapPartitionsInternal`，未传 `preservesPartitioning`；`RDD.scala:896–902` 的默认值为 false。因此该 native narrow RDD 不继承父 RDD.partitioner；物理 `SortExec.output_partitioning()`仍按[原节点](../../modules/query/execution/include/lemo/execution/sort_exec.hpp)保留 child 属性，这两个合同分开。局部排序、内存与 spill 继续归 DuckDB，不迁入 Spark UnsafeExternalRowSorter、JVM逐行 iterator 或 TaskMetrics。

**排序事实与原计划身份：** [NativeSortBinding](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)只挂在实际 Sort narrow RDD。backend.sort 先核真实同查询 parent/child，再从实际 planning services 打开独占 metadata compile session，以原 `CatalystExpressionCompiler.bind_order`及 `compile_order`取零行排序事实，封存 bound orders、方向/NULL位置、原键描述、完整实际 child attributes、canonical child storage Schema、global 与 spill-hook字段；不修改原 prepared SortExec 或原表达式。直接 AttributeReference 的 ordinal 按既有 ExprId/键引用身份规则取得；合法复杂表达式的 ordinal 为 None，由 EP 当前直接属性域明确拒绝，未用猜测的字段替代。metadata 绑定与后继 whole-Task 编译分别打开 session、分别计数；证书不持 Connection、Binder、文件 reader 或另一份执行状态，也不另建 SQLConf Scope。metadata 调用沿查询已有 scope，EP 编译沿原 SQLExecutionRDD captured conf scope。

[编译入口](../../modules/query/spark_task/src/native_rdd.cpp)在实际 Task compile session 中对区域内各 Sort 的 certificate 做完整 child/Schema/原描述身份校验，再重新 bind/compile_order 比较冻结事实；实际计算仍调用原 [compile_native_sort](../../modules/query/spark_task/src/unary.cpp)，保留当前 context 的 ordering 校验及 forced-spill-hook 拒绝。`NativeOrderingBinding`仅有 input/prepared type，不能单凭两者相等认定 binary 槽位排序。[prepare_native_order_key](../../modules/engine/duckdb/src/order.cpp)先实际 PushCollation 再返回 key，同型 VARCHAR 也可能被 lower 等函数包装。当前直接属性域在 metadata 绑定及 revalidate 的共用路径都检查实际 compiled expression 必须为同 ordinal/type 的直接 BoundReference；隐藏 collation/function 改写明确拒绝。它证明当前直接 slot 资格，不声称完整 collation/comparison family 已迁移。

**选中区域与分布边界：** 在既有强 owner/实际物理子树指针/Schema 对应之外，computed cutoff 按实际Join/Sort/Aggregate/Limit角色接受对应真实immediate parent或已支持的上层Project/Filter输出；computed self cutoff、任意其它 Narrow ancestor 均拒绝。Source/Shuffle 自身仍是合法输入边界，其固定/封存 Schema 不可替换。Sort 与相邻 Local、Join computation 通过既有 Narrow 依赖交原 native region assembler 融合，whole-Task 默认编译仍包含实际父计算，显式 cutoff 编译不重复父计算；不因 Sort 新增 Stage 或中间文件。global Sort 当前要求实际 child 的物理 SinglePartition 且真实 parent RDD 恰为一分区，并满足原 required distribution；未接 Range Shuffle，不能由任务数恰为一或缺少分布证明替代。

固定源 `SortSuite.scala:37–55,60–88` 的基础顺序、NULL及spill相关场景和现 [spark_unary_test](../../modules/engine/duckdb/tests/spark_unary_test.cpp)的 local/global distribution、NULL方向、连续 native 树与 forced-spill边界已核读；没有运行 JVM suite。[native_sort_rdd_test](../../modules/engine/duckdb/tests/native_sort_rdd_test.cpp)定义实际 narrow 依赖/原分片、不继承 RDD.partitioner、未bound原键与独立 certificate、两次不同用途 compile session、原 codec/restore 后逐分片 DESC/NULLS FIRST、Single global、Sort/Join cutoff及非法 ancestor/self 拒绝，并以真实 default_collation=nocase 见证同型改写及创建/复验拒绝。Sort RDD与网络/物理合同四项终态全部通过；早期未受影响项与角色补验证据见[SparkPlan owner](spark-plan.md#真实-sort-窄依赖与已选-orderspec)。SMJ 仍缺双父视图、实际 do_execute 与生产 orderability 接入；本节只记录 Sort 接缝实现，不证明 SMJ、Range、完整排序语义家族或无 hint PG Join 已接通。


<a id="native-aggregate-rdd"></a>
## 真实聚合 RDD 与 phase 证明

结果端无分组的普通 HashAggregate 在 [读取准备](../../modules/query/integration/src/native_read_planning.cpp) 时可复用固定扫描或广播哈希连接流式侧的单分区证明。仅对自动插入的 Single 交换，要求 Final 需要 AllTuples，直接上游是无分布要求的 Partial，两端均为确定性非流式、非 DISTINCT 聚合。实际输入恰有一个固定分片时，把窄依赖 Coalesce(1) 放在 Partial 下方。若[本地连接](#native-fixed-single-join)的输出已满足分布要求，则省去这一层。两种情况都要核对 Partial 输出满足 Final 的原分布要求。Final 仍直接验证 Partial 的分片和状态身份。零分片、多分片、显式重分区、复用交换、运行时过滤、表写入和显式来源合并均保留原计划。单分片过滤后没有行时保留 DuckDB 的空集语义。

**广播连接后的分组与终端排序。** 在启用准备作业 AQE、分区合并、最终阶段 Shuffle 优化和 Hash 分区复用的普通只读查询中，[读取准备](../../modules/query/integration/src/native_read_planning.cpp)还检查全局 Sort 下方的自动 Range 和分组 Final 下方的自动 Hash。只有一至两层确定性的广播哈希内连接、无附加条件、每个构建端都来自直接广播的固定扫描、流式端恰有一个实际固定分片时，才在原 Partial 下使用窄依赖 `Coalesce(1)`。沿途只穿过确定性的行内投影和过滤，排除运行时过滤、分组分区和子查询。保留非流式、非 DISTINCT 的两段 HashAggregate 与全局 Sort，重新检查整棵树的分布和排序。自动交换附有建议分区大小、显式来源合并或证明不足时保留原路径。

移除两个自动交换后，这类计划按已有普通广播路径调度，无需先物化 AQE 阶段。原 Range 把广播复用留给 AQE，因此简化后须再执行[普通广播复用](../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp)，沿用本次查询的复用开关、等价判断和输出重映射。实际分片映射、聚合状态、任务失败与释放仍由原 RDD 和执行链路校验。参照 Spark 4.0.1 的 AggUtils.planAggregateWithoutDistinct、BaseAggregateExec、BroadcastHashJoinExec.outputPartitioning、SinglePartition.satisfies0、EnsureRequirements 和 ReuseExchangeAndSubquery，以及 PlannerSuite SPARK-33399 和 BroadcastJoinSuite。Lemo 只使用固定源证据证明单分区，不从请求分区数推断。对应 [GroupedSort 用例](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)检查分组结果、重复键、空输入、关闭与多分片回退、共享构建、广播丢块后的精确补算和取消。

上游依据还包括 Spark 4.0.1 的 EnsureRequirements、DataFrameAggregateSuite SPARK-22223 和 DuckDB 2.0.0 的 PhysicalUngroupedAggregate、test_empty_aggregate.test。Spark 案例检查分布满足时避免重复交换，Lemo 的固定输入证明由本地 [native_fixed_global_aggregate 与取消用例](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp) 覆盖。

[NativeAggregateRDD / NativeAggregatePhaseBinding](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)由原HashAggregateExec/SortAggregateExec.do_execute交各自typed backend构造，保实际parent、OneToOne依赖和同一分片对象；分区对应不表示保行数。不可变phase证明来自实际AggUtils字段、实际父PP/完整schema、grouping ExprId/ordinal、有序buffer输入输出槽和[owner签发的state binding](catalyst-expressions.md#native-aggregate-state-binding)，metadata资格与Task编译重证分开。Hash 路径保非stream、非DISTINCT、非空且uniform、顺序无关的 Partial/Final；已认证完整输入另可走下述 Complete；SortAggregate typed backend 已按[生产交接合同](spark-plan.md#sort-aggregate-native-handoff-proposal)接入单标量 grouping 的 Partial/Final/Complete，尚未构建或运行验证。Sample 固定源/PF后的单标量键非Distinct Partial/Final接续复用此core/输出排序机制；既有Single Gather输入的Sample+Complete融合/关闭替换形状另补fixture与未运行断言，未修改生产融合规则，范围与未验证项见[Sample owner](spark-plan.md#sample-native-execution)。PartialMerge、混合 mode及grouping-only仍拒绝；零分区Partial及其实际Shuffle→Final接续见[零域合同](spark-plan.md#source-free-zero-partition-boundary)。分布式Final要求实际Partial producer经实际Hash或Single ShuffledRDD进入，保完整state类型/producer occurrence与源input-buffer重绑定，不按名字或相同carrier推测。Hash/Sort Final 均可沿原实际 SortExec-only 窄链定位该输入，逐层要求相同 attributes/ExprId、storage schema、分布及真实 OneToOne partition 对象映射；排序仍为真实 computation，不剥离 Project/Filter 或把排序当纯 metadata 删除。Complete融合关闭时的原相邻Partial→Final另以实际prepared Single及同一partition映射认证local窄域，逐state/buffer/ExprId/offset校验保持；分区数为1本身不构成该资格。

固定Spark 4.0.1 `AggUtils.scala:126–172`、`BaseAggregateExec.scala:51–76,96–114`、`HashAggregateExec.scala:92–136`是两阶段、buffer offset、mapPartitions和空输入合同的依据，相关Planner/Aggregation suites已核读而未运行JVM。状态初始化/export/combine/finalize、内存/spill仍归DuckDB，RDD不计算状态、不补默认行。global Final必须已有实际Single；grouped Final重证原Hash键及family。真正source-free/零分区域不因本节开放。

Task编译仍消费原完整native region/既有codec。普通Source/Shuffle边界保持fixed/sealed输入schema；新增显式`SourceComputationOutput`只允许实际Sort/Aggregate/Limit的真实immediate Source父输出，要求完整canonical positional schema、同context/services、实际PP child/owner，按输出槽identity映射，禁止替换物理Scan schema、伪造owner或把Source自身作为输出代理。它描述既有region融合的计算边，不新增文件/Stage；普通Source.compute继续原fixed-input映射。Join/Sort/Aggregate/Limit上方Local及真实immediate-parent cutoff仍按各实际对象证明。中间private/state输出沿原native boundary carrier，公开结果资格另归[结果owner](result-storage.md#原生私有载体与公开结果类型)。

Sample接入单列COUNT(DISTINCT)的首个Hash LocalKeys复用上述实际phase/完整元组证明，新增完整采样父输出切点及未运行断言；混合单个COUNT(*)、同列COUNT(v)或异列COUNT(u)沿既有含状态的LocalKeys/GlobalKeys及混合PartialMerge+Partial补断言，列计数另核相同状态定义下的buffer身份与错接拒绝，异列夹具核u不进入去重键，未改生产机制；无分组/单标量分组域及限制见[Sample owner](spark-plan.md#sample-native-execution)，不复用本页历史通过数作为采样去重验收。

[聚合RDD单测](../../modules/engine/duckdb/tests/native_aggregate_rdd_test.cpp)以真实AggUtils/EnsureRequirements、Source/Partial/Hash或Gather/Final核分片、状态/槽、codec及非法mode/顺序函数/owner/输入布局拒绝；[双Worker交接](../../modules/query/integration/tests/native_aggregate_rdd_execution_test.cpp)定义默认Session链、global/单group、空输入/重复labels和重放。global/单group COUNT(v)+COUNTSTAR的8种空/非空、projection/bare组合及一次同EP重放实测48个selected Tasks；编译session/runtime释放后执行。b7babb54固定快照独立静态审查未发现可操作问题（未自行运行测试）；PG Aggregate、复合Final、PartialMerge/DISTINCT或故障恢复未闭合。


<a id="native-zero-column-row-domain"></a>
## 中间零列输出的行域交接

真实ColumnPruning可在COUNTSTAR前保留`Project(empty)`；业务attributes为空仍有原输入行数。`NativeRDDOutputLayout`将同一实际RDD/PP的业务属性、business_to_storage与私有storage schema分开。非零输出维持原identity布局；零业务首域要求真实空Project narrow owner，私有槽为canonical非NULL BIGINT RowWitness，不创建AttributeReference/ExprId或额外物化。预规划layout只描述预期storage，不是native计算资格。

原生编译按实际业务宽度完成region，再在序列化封存前通过`retain_native_row_domains`复用原`retain_row_domains`。借用同一root/bindings/types的`NativeRowDomainBinding`只由实际lifting颁发，layout必须核对真正native结果；每个原输入行保留一个无意义payload，零输入仍零行，不补默认行。跨computation输入使用同owner layout派生的`NativeInputProjection::columns({})`恢复业务零宽，再交原COUNTSTAR编译；限定固定扫描/PF上的Sample现允许沿同一实际父行域传递私有carrier，独立native-root证明及Worker的RowWitness身份透传仍需校验，见[Sample当前接线与未验证范围](spark-plan.md#sample-native-execution)；该增量只有源码及未运行断言，不复用下文历史通过数作为采样验收。旧vector空mapping与typed identity仍表示完整schema，不能含混改义。

固定Spark 4.0.1 `Optimizer.scala:990–993,1072–1078`、`ProjectEvaluatorFactory.scala:32–38`及`InternalRow.scala:114`支持真实零字段行而不改变行袋。固定DuckDB 2.0.0 `PhysicalProjection::Execute`/`ExpressionExecutor::Execute`的cardinality与非空表达式约束、`remove_unused_columns.cpp:761–765`的常量projection，以及原项目row-domain helper共同决定native lifting适配；没有引入C++逐行求值、业务SQL重规划或第二套codec。既有helper其它算子族不因此成为新RDD资格。

首交付验证域为固定source经真实空Project→普通global Partial COUNTSTAR→Gather→Final；接口仍由实际phase/state/表达式资格决定，不另设按函数名的EP policy。公开零列结果保持拒绝，carrier不是分组键、聚合state或公开结果值。八项集中检查全部通过，新unit核typed identity零/一宽拒绝、显式零投影0/1/17行与原native COUNTSTAR、owner/schema/native-root proof拒绝及原duplicate mapping；原Source/Narrow、Sort、state输入和聚合单测同时通过。网络保原8组合，新增global COUNTSTAR-only的空/非空、bare/重复公开Projection四组合，加同EP重放共13次执行、64个selected Tasks；COUNTSTAR四组合均实际Project(empty)与2Stage/3map+1reducer。真实PG补验亦通过，范围见[应用owner](catalyst-catalog.md#pg-count-到原两阶段聚合的交接)。首两轮在新fixture SDK签名编译失败，未执行测试；补显式count_t/NoDistinct及async返回标记后通过，未放宽产品资格。e56c5471固定快照独立静态审查未发现可操作问题（未自行运行测试），未将borrowedroot proof扩展为持久认证。


<a id="native-limit-rdd"></a>
## BaseLimit 的真实窄依赖

关闭分布式 TopN 后，中间 Sort 和 Limit 仍可经过 AQE。创建 Limit 绑定前，[limit 后端](../../modules/query/spark_task/src/native_rdd.cpp)沿用 Sort 的 `actual_input_regions` 校验。物理子节点与实际输入区域不同时，仅在其执行返回同一 RDD 且输出属性一致时替换子节点。绑定与窄依赖使用同一实际区域，继续检查分布、布局和顺序。

原`BaseLimitExec.do_execute`消费真实child.execute并交typed limit backend，`NativeNarrowRDD`保OneToOne依赖和实际分片对象；RDD不逐行take/drop。`NativeLimitBinding`保存actual PP、Local/Global角色、原upper bound/offset、共享`native_limit_bounds`规范化的count/skip、actual parent input layout和原child ordering。Global同时要求原AllTuples与真实parent RDD恰一分区，既可接受原EnsureRequirements Single Shuffle，也可接受已有实际Single，不自行增加Exchange或按任务数猜分布。LocalLimit 的零 bound 保留原 parent partition 域；默认 EliminateLimits 选择的空 LocalTableScan、CollectLimit 的独立空分区分支及真实零 map 执行统一见[零域合同](spark-plan.md#source-free-zero-partition-boundary)。内部零业务列 Limit 沿真实 owner/layout 与私有行数载体保持行数；公开零列结果仍保持拒绝。

固定Spark 4.0.1 `limit.scala:199–201,244–268` 的mapPartitions take/slice/drop是依据：Global的limit字段是slice的until，count为`max(upper-offset,0)`；offset-only为无限count。Task仍调用原`compile_native_limit`交DuckDB LogicalLimit，不额外减offset或引入C++行计算。固定`InsertSortForLimitAndOffsetSuite:91–125`的中间LIMIT/OFFSET顺序合同由原准备链承接；排序事实与比较资格仍归实际Sort证书。

独立LocalCandidate编码使用已有local-pipeline 39/40（正constant count、offset0、单source及至多一个local Limit）；不能因实际只有一分区就冒充Single角色。真正Global完整region已有AllTuples/一分区证明时，原generic Single可含其真实LocalLimit/Sort/其它Global子链。其它不满足local-pipeline形状的local消费者须按真实computed cutoff编译，由原region selector组合；不造物化输入/假PP。SourceComputationOutput只扩到实际Limit的真实immediate Source，fixed Scan schema合同不变。

原BaseLimit批的默认根LIMIT由SpecialLimits选择CollectLimit；后继[Collect内部RDD](#native-collect-limit-rdd)已有独立验证；[TopK首域](#native-take-ordered-rdd)已接入并通过构建/聚焦运行，bb60c433独立固定快照审查未发现可操作问题，二者与本节BaseLimit证据分开。真实默认Session验收使用Limit外的实际global Sort；Local多partition场景在LocalLimit后显式逻辑Repartition(1)以满足外Sort，不把未接Range伪装成Single。关闭可选ConstantFolding/LimitPushDown仍保原必要准备与受检路径。Alias修订后最终网络通过13个默认Session场景加同EP重放，均2Stage/3map+1reducer，共56selected；覆盖Local、Global、limit+offset、offset-only、已有Single/多partition、重复labels、可选优化关闭，以及外层仅排序另一列时的直接Alias、多层Alias和同值重复Alias。无序LIMIT及被原EliminateSorts合法移除内层local Sort的Local-only仅验数量/袋成员/最终顺序；GlobalLimit/Offset屏障下的有序Single另与独立DuckDB slice精确比对。编译Session/runtime/source owner均已释放再执行；未测取消/故障恢复。b6cc6058独立审查发现Alias交接P2，2d15eb87修订快照独立复审确认原P2关闭、未发现新增可操作问题（未自行运行测试）；nullable refinement等保守拒绝按源码核查，未新增专项运行证据。


有序P/F的直接引用资格共用`native_ordered_local_input_mapping`：核实际parent/可见ExprId、完整type/annotations/nullable及完整排序键保留。已资格节点分别形成真实单步computation，直接Alias继承整个父PhysicalColumn/ValueId并传播原比较事实；重复值槽仍有各自公开ExprId和ordinal。显式`OrderedLocalInput`只在该实际immediate parent、schema与资格一致时恢复native LogicalOrder并使用原39/40，不因为看见parent ordering就改变普通P/F codec。丢键/复杂键、metadata改变及nullable refinement不借此授予排序事实；原same_value/same_column、单步和wire检查保持。旧桥接`physical.cpp:853–919,2991–3004`及固定Spark `basicPhysicalOperators.scala:42–48,236` / `AliasAwareOutputExpression.scala:70–80,106–120`为该交接依据；未调用旧全局关系规划器。


<a id="native-local-table-rdd"></a>
## 按 Spark 自然分片的本地集合 RDD

真实 LocalTableScanExec 经 typed backend 创建 NativeLocalTableRDD。直接值非空集合的真实分片数为 `P=min(N,leafNodeDefaultParallelism)`，第 i 片为 `[floor(i*N/P),floor((i+1)*N/P))`；空集合仍为零分片。P 的并行度上限由查询的 Planner settings 提供。需要既有原生值 codec 的非空集合保留在单分片，通过普通原生片段传递完整类型与载荷；并行集合格式继续要求直接值。PP 保持 Spark 的 UnknownPartitioning。

非空零列 LocalTableScan 源仍拒绝。正常 ColumnPruning 可以产生 `Project({})→LocalRelation`，其行袋由现有原生行域承接；生产 native optimizer 把 `ConvertToLocalRelation` 的冻结结果物化资格 `materialize_nonempty_zero_column_relations` 设为 false，保留该 Project 及原有非零列集合，不把它折成不可执行的非空零列源。空数据零列结果及普通非零列结果仍可折叠。规则本身默认 true，保留固定 Spark `Optimizer.scala:2258–2275` 的完整 LocalRelation 转换语义；这是明确的结果类型资格适配，不是 Expand 特判或关闭整个转换规则。另有四组默认未排除该规则的 LocalRelation→零列 Expand→公开列投影/COUNTSTAR，以及关闭可选准备的同域断言，见 [Expand 合同](#native-expand-rdd)，尚未运行。

一个独立 LocalTableScan 对应一个 Stage，每个真实 Partition 对应一个 Task，Task/Attempt 身份与 Partition 索引分别保存。Stage 共享一份不可变原生计算定义；EP 校验分片完整且不重复，Task 经现有 PlanTask.partition_id 绑定索引，直接 RDD compute 额外核对实际 Partition 对象和 TaskContext。重试复用同一分片定义，不重新切片，不引入计算变体或额外 Stage。

原生适配差异：Spark 的 ParallelCollectionPartition 携带该片集合，并由 ResultTask 调用 `rdd.iterator(partition,context)`；本项目保留有界 native-owned 集合的完整序列化快照作为共享计算定义，Worker 恢复后用 DuckDB ColumnDataCollection 的 Scan/Slice/Copy 仅选择当前片供执行。这里传递原生集合快照和分片索引，不移植 JVM 闭包/UnsafeRow 或自建逐行 serde；不宣称与 Spark 的数据传输成本相同。既有单片格式保持不变，多片使用 [format68/Task84](protocols/task.md#parallel-collection-partition)。单机计算、集合分配及 Task 清理仍归 DuckDB/既有 NativeTaskIterator；无外部 Source、伪文件或 input lease。

非空 LocalTableScan 的 P/F 接入见[分片 evaluator](#native-partition-input-pipeline)，LocalLimit/CollectLimit 见 [LIMIT 链路](#native-partition-input-limit)，TakeOrdered 见 [TopK 链路](#native-partition-topk)；片内 Sort 见[分片内排序](#native-partition-local-sort)；普通全局 Sort 见[Range Shuffle 链路](#native-ordinary-global-sort)；聚合及 PG ingress 沿原有资格限制；Hash Shuffle 与 Union/Coalesce 组合的当前源码边界见各自章节；Single Exchange 见[非终端 LIMIT](#native-partition-global-limit)。空集合及其组合见[零域合同](spark-plan.md#source-free-zero-partition-boundary)，OneRow 独立接入见[OneRow 合同](spark-plan.md#one-row-native-input)。保留原生集合的 10000 cell、payload 和 Task 域容量限制，分片数不受 native_variants 的 128 个变体限制。

源码依据实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 LocalTableScanExec.scala:54–69、ParallelCollectionRDD.scala:96–127、DAGScheduler.scala:1654–1718、ResultTask.scala:78–93，及 ParallelCollectionSplitSuite 的等分、非等分、单元素分片和非法分片数断言；DuckDB 2.0.0 的 ColumnDataCollection Scan/Append、LogicalColumnDataGet 和原生批次 Slice/Copy。采用分片公式、真实 Partition→Task 绑定和分片计算约束，不修改 Stage 定义或选中 Attempt 的唯一权威。

验证状态：2026-11-25 对 `9a4a6a8a1` 的独立验收在本地修补编译/API 阻塞后，`native_local_table_rdd_execution` 实际失败，报告为 `runs/test-runner/20261125-acceptance-local-fix-final/report.json`。失败为 `parallel collection mixed capabilities`，不是环境故障；旧单片证据不能证明多片制品通过。

集合能力冲突的代码修复已完成，待运行验证：`LOGICAL_CHUNK_GET` 同时用于 DuckDB 常量集合与实际分片输入，旧通用分类产生 values 标志，和 format68/70/74 的独立集合合同冲突。生成端先通过 `native_collection_partition_scan` 证明精确叶子，再把该叶子交给能力分类；恢复端先从原生树重新证明同一叶子，再核对 VALUES 能力。仅这个已证明的叶子由 collection_partitions 表达，不再重复计入通用 VALUES；其他常量集合和 LogicalExpressionGet 仍声明 VALUES 并要求完整 Single 域。证明要求唯一原生集合、完整且按序的列索引、类型、非空有界数据、分片覆盖及各格式允许的 unary 链，不能用列裁剪/重排、混合算子或仅伪造 header 取得分片资格。协议校验的混合能力拒绝保持不变，没有清空通用标志绕过恢复，也没有放宽通用 VALUES 的输入域。

本次依据除上述 Spark 自然切片源码和测试外，实际核读固定 DuckDB 2.0.0 源码归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `src/planner/operator/logical_column_data_get.cpp`、对应头文件及 `test/api/capi/v2/test_capi_v2_column_data_collection.cpp` 的 append/scan 往返和不匹配 chunk 拒绝断言。采用原生 collection、完整 column_ids 的序列化/恢复及原有 Scan/Slice/Copy 分片消费；不改变 Spark 分片公式、Task 索引、重试或零域，不增加 wire 字段/格式/版本，也不改变完整快照传输的既有适配差异。C API v2 测试仅为原生集合不变量的源码依据，不是本项目改用 C API。

该实现尚无编译或运行证据，先前失败也尚未复测。新增测试源码检查 format68 纯集合、format70 P/F、format74 LocalLimit/Collect Candidate 的实际 payload 编解码与恢复，普通集合保留 Single VALUES、缺少集合身份/混合 VALUES/缺列/乱序拒绝；原 NULL/重复、逐片重试及 owner 释放后网络执行断言保留。正式入口仍为 `run_tests.py` 下的 native_local_table_rdd、native_local_table_rdd_execution、task_protocol，并复用 fragment_codec 中普通 VALUES/优化后的常量 IN 集合反例。未运行这些入口，不关闭运行验收问题。


<a id="native-range-rdd"></a>
## Range RDD 的默认分片、多分片与空范围

独立 RangeExec 经真实 typed backend 创建 NativeRangeRDD。LP 显式 numSlices 优先，缺省取 query-owned leafNodeDefaultParallelism；不从 Worker 数或 Shuffle 桶数推导。整体空范围为零 Partition、零 Task，非空范围保留全部 numSlices 个真实索引分片，即使其中部分分片没有行。它与 LocalTableScan 的 min(行数,并行度) 规则不同。保留现有非空分片容量 10000 和 DuckDB 每片 signed ordinal 上限，超出时在规划期拒绝，不静默减少分片或转换执行机制。

PP 继续采用原 Spark 定义：有行且单片为 Single，多片为 RangePartitioning(outputOrdering,numSlices)，整体空范围为 Unknown(0)。物理 Range 为原生 BIGINT 输出顺序携带与 DuckDB 相同的排序类型绑定。同向且键与 NULL 顺序一致的全局 Sort 可复用实际分布，反向 Sort 走现有 Range 采样与重分布。原生独立计算封套额外保存实际 source_partitions，不再一律推导 Single；多片及零片内部属性保守保留 Unknown 和实际片数。这个封套不替代 Spark RangeExec、Stage 或 Partition 定义。Range 及其 P/F 窄依赖接入见[分片 evaluator](#native-partition-input-pipeline)；Range 输入的 Gather 与 Hash 输出见下文。聚合、Sort、Limit、Union、其他 Shuffle 及 SQL Range 重载分别沿各自资格边界。

一个 Stage 共享 start/end/step/numSlices 的不可变定义，每个 Task 携带真实分片索引。Master 以原 RangeExec::partition_bounds 的 BigInt 公式核对原生参数公式，保持 floor(i*N/P)、Long 饱和边界和步长方向。Worker 独立重证固定 exclusive range 原生函数身份、常量参数、唯一列和排序，再替换为当前片边界；每片仍由 DuckDB 原生 integer range 及本地排序执行，C++ 只计算边界元数据，不生成数据行。直接 RDD compute 另核真实 Partition 对象及 TaskContext。重试沿同一分片定义，没有计算变体、额外执行阶段或新的选中 Attempt 权威。

多片使用 [format69/Task85](protocols/task.md#range-input-partition)；单片沿已有格式，整体空 Range 沿零域合同发布无 Worker 文件的 sealed-empty 结果。原生片段、Task 协议、缓存/快照/Remote/结果封装均保留定义与索引。原生 bounds helper 用有界 __int128 实现 Spark BigInt 的这一子域：输入为 Long、片数至多10000，所有中间值不超过其容量，并在 Master 与原 BigInt 实际结果逐片核对；不引入新的运行库。DuckDB 的 signed ordinal 限制仍是保留差异；JVM UnsafeRow、代码生成器及 SQL metrics 未移植为第二套 C++ 行执行器。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala:416–456、614–672，basicLogicalOperators.scala:965–1004，以及 DataFrameRangeSuite 的分片大于行数、默认值、正负步长、空范围、Long 极值断言；DuckDB 2.0.0 的 src/function/table/range.cpp:80–82、174–215、493–529（空输入、signed current_idx、exclusive/inclusive 身份与单线程 in/out），及现有原生参数绑定接口。采用 Spark 分片数、分片公式、空片/空 RDD 区别和每片计算约束；局部数据计算适配 DuckDB。

Project、Filter、Sort、Hash/Sort 聚合、普通非 Range Shuffle 和 TopK 的直接输入沿用父 RDD 的独立物理子树。[单输入复制](../../modules/query/spark_task/src/native_rdd_compile_support.cpp)先核对原始 child 与实际父 RDD 的结构和有序输出，再创建独立根。区域映射中仅同一节点可省去与自身的比较，各算子的布局、资格与分区检查不变。多输入分支保留各自的物理副本。含 Range 的子树仍独立复制，保留解析后的分片数供后续校验。Range 区域沿实际同查询 RDD lineage 找回源，保留独立无依赖、无外部 Task 输入及完整 Partition 校验；物理叶以相同 Range 描述、输出身份和解析后的 `num_slices` 核对，不能要求两个合法副本的对象地址相同，也不能仅凭逻辑相等忽略默认并行度。`native_range_region_contract` 覆盖合法副本与更换 bounds/step/slices/输出身份/默认并行度的拒绝；原完整入口继续保留全部自然分片、P/F、Limit/Sort 和 Worker 重放场景。采用固定 Spark RangeExec 与 DataFrameRangeSuite 的分片及合法 P/F 语义；副本交接是 Lemo 原生 RDD 的适配，不迁入 JVM 执行器。

**Range 输入的 Gather 与 Hash 输出**：Stage 允许独立 Range 计算通过现有 Gather 或 Hash Exchange 发布。范围校验仍要求实际分片索引唯一、完整覆盖或带有现有分片域选择证明，每个 Task 仍无外部输入。Gather 用于全局窗口和 CollectLimit Candidate→Final；Hash 为每个生产 Task 保留完整桶域，空桶也发布实际文件，沿原 [Task85 合同](protocols/task.md#range-input-partition)派发和恢复。对应 Spark 4.0.1 的 `RangeExec.inputRDD` 和 `ShuffleExchangeExec.prepareShuffleDependency` 的 Single/Hash 分支。Lemo 继续以 DuckDB 列式批次及现有 Shuffle 文件执行交接。多片 Project→CollectLimit upper=2/offset=1 曾被无 Exchange 校验拦截，`native_range_rdd_execution` 覆盖该 CollectLimit 组合，`typed_execution` 另覆盖 Range Hash 丢失一个非空桶后的分片重试和完整结果。


<a id="range-stage-exchange-01"></a>
**RANGE-STAGE-EXCHANGE-01（Task，分布式规划，L2 专项分析，待分配，待核实并同步总览）**

[PG 交叉连接用例](../../scripts/pg_resident_additional_read_cases.py)中，`integer_execution_cross_join` 和
`integer_execution_with_ordinality` 对筛选后的一行做 `CROSS JOIN generate_series(1,3)`，
预期各返回三行，后者还应带序号。基线 `b80d61e37`（报告 `20261228T091440Z-3d3f8b0d`）
与 `9cb3f35df`（报告 `20261228T091001Z-c46d146a`）均返回 `0A000`，同组其余 57 例通过。

[Range Stage 校验](../../modules/query/plan/src/typed_execution.cpp)收到三个分片、三个 Task、零变体、
无表写入和一个 Exchange。按该分支的合取条件，拒绝发生在 Exchange 类型不属于 Gather 或 Hash。
日志未给出实际类型，尚不能判定与 [LATERAL 广播准入](planning-kernel.md#generate-broadcast-01)同因。
下一步由分布式规划维护者取两条 SQL 的物理计划与生产侧 Exchange 类型，核对规划选路及
[分片交接合同](protocols/task.md#range-input-partition)，明确最小修改范围后转 L1。
验证须保留两条结果断言以及既有 Gather、Hash 和非法分片域校验。

<a id="native-collect-limit-rdd"></a>
## CollectLimit 的真实内部 RDD

2026-11-24 已集成并通过产品构建、聚焦验证及ca109cae固定快照独立静态审查，未发现可操作问题（reviewer未自行运行测试）。实际CollectLimitExec.do_execute将同一实际节点及child.execute交backend；此前已验证首域为非空partition/非零业务、真实fixed-source unary链，upper>0且0≤offset≤upper，或upper=-1且offset>0；当前扩展范围及验证边界见下文。Single parent直接Final；多个parent partitions的正upper先每part Candidate.take(upper)→原ConstantPartitioner/NativeBatchShuffleDependency/NativeShuffleHandle的Single Shuffle→Final；offset-only跳过Candidate。Final count=max(upper-offset,0)/skip=offset，不第二次加offset。保原SpecialLimits/ReturnAnswer选择、上界和sentinel，不合成LocalLimit/GlobalLimit/ShuffleExchange PP。

当前 CollectLimit 的父输入不再按固定源族白名单猜测，改核实际同查询计算、child 身份和完整输出布局。零业务列使用显式 `business_to_storage` 投影，载体不作为业务值读取。生产依赖及既有 CollectLimit/TopK 完整入口已编译并运行，单片 Range 的复制另由下述专项覆盖；这些证据限于各入口实际场景，不推断所有父算子、零业务列或多片 Range 组合已验收。

源分片 CollectLimit/TopK 在独立编译连接恢复并复制父计划时，调用方通过 DuckDB `RunFunctionInTransaction` 包围 `copy_native_logical_plan`；通用 helper 要求 binder 所属上下文已有事务，不在内部重复获取上下文锁。固定 DuckDB v2.0.0 的 `LogicalOperatorDeepCopy::DeepCopy` 经 `LogicalOperator::Copy` 序列化/反序列化，可能重新绑定 catalog 函数；`ClientContext::RunFunctionInTransactionInternal` 在需要时建立事务并负责成功提交、失败回滚或保留原显式事务的错误语义，`test/api/test_plan_serialization.cpp` 也在事务内执行计划复制。这里只补足局部编译调用合同，不改变表提交事务、Limit/Offset、原计划副本或 Shuffle 机制；未运行 DuckDB 上游测试。`native_range_limit_copy` 以单片 Range+Project 的 CollectLimit/TopK upper=2/offset=1，比较真实 Worker 的完整结果与独立 DuckDB oracle，并在编译 owner 释放后重放同一 EP；多片 Gather 仍受上节阻断。

NativeCollectLimitBinding封存actual Collect、Candidate/Final角色、真实parent output layout及规范bounds。每个实际phase RDD通过独立编译分支消费真实parent计算输出；actual Collect.child表示原输入槽，内部parent可能是actual Collect来源的Shuffle，必须由typed phase/origin证明对应，不能递归原PP child或凭同schema替代parent。其它RDD的原physical-child对应规则不放宽。每phase的NativeRDDOutputLayout及borrowed native row-domain proof归实际phase owner，输出业务ExprId/ordinal保持。

EP Candidate用现SliceSpec LocalCandidate/PerPartition及39/40；Final消费真正Complete Single并用原完整Single codec。内部Shuffle有独立受检collect_origin，普通Exchange来源仍执行原强校验；没有新增公共codec/Stage kind、输出选择或Attempt权威，也不提前停止未完成maps。单source的实际P/F/Sort输出仍作为原native计算融合，Collect自身output ordering保持源空，不虚构新的Sort事实。

固定Spark4.0.1 29434ea `limit.scala:48–113`、`SparkStrategies.scala:85–137`、`ShuffleExchangeExec.scala:334–369`与`ShuffledRowRDD.scala`为实际核读依据。源0partition/limit0返回一个partition的空RDD，与普通emptyRDD0part分义；该分支现见[零域合同](spark-plan.md#source-free-zero-partition-boundary)。当前绑定按实际同查询计算父与其 layout 认证，接纳已支持 RDD 的组合；upper=0 或 offset≥非负 upper 返回一个空分区，负 offset 明确拒绝。OneRow/零业务列也使用同一行域认证。这些扩展未编译、未运行；driver executeCollect及完整恢复仍按原owner后继处理；TopK独立首域见[对应实现](#native-take-ordered-rdd)，不扩大Collect父域；真实非零partition输入在offset超过实际行数时应产生零行，不混淆为零partition来源。缺省optimizer可能将equal-bound空slice消除成未接的空叶子，直接phase资格不代表该默认Session形状已贯通。

固定单来源隐藏键LIMIT/OFFSET的新增接线同时覆盖TopK及普通Sort回退。TopK仍复用原Candidate完整child输出→Single Shuffle→Final排序/截取/投影。回退保留普通Sort的采样、Range Shuffle和每片DuckDB Order，Collect复用main的通用原生RDD组合资格，验证实际同查询parent与layout；Sort binding、Range binding/handle及完整键顺序仍由原Sort/Shuffle所有者重证，不另加会阻断其它已支持组合的固定来源白名单。该NativeQuery入口仍限单固定来源、直接列和原计数范围，通用Collect的其它父域归前述组合owner。多个实际Range分区沿原Collect Candidate→内部Single Shuffle→Final；缩为一个实际桶或单来源片时直接Final。公开列中即使已无排序键，也不凭Schema或Single属性推断全局顺序。

顺序交接采用原选中输出的map/task索引序列：Shared Shuffle metadata按bucket/map顺序展开、Worker按原blocks及multipart顺序生成输入位置，不按完成或下载到达顺序排列。原生扫描上P/F/Sort→LogicalLimit在提交至DuckDB前，以现有查询局部RAII将preserve_insertion_order设为true，并在成功、异常、取消后恢复原显式值或继承状态，不改共享数据库。固定DuckDB v2.0.0 `plan_limit.cpp:126–175`、`plan_insert.cpp:15–69`实际核读：保序时选择batch-index Limit或无batch-index的非并行StreamingLimit；本代理Source未声明batch-index，故沿原生非并行截取保留输入迭代序。单尾Shuffle sink Union可透明经过；没有显式保序要求的真实多分支Union仍保留原bag collector适配。main已有经过计算定义认证的Tail/ordered-concatenation `preserve_input_order` 标记优先级更高，不能被此扫描识别或bag适配覆盖；相关能力仍归原owner。不发布基于已删除列的排序属性，也不增加行级codec、执行阶段种类或Task字段。额外成本包括普通回退本来的采样/Range Shuffle、Collect的既有Single Shuffle，以及原生保序LIMIT的并行度约束；未测性能。

上游固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的 `SparkStrategies.scala:85–137`、`limit.scala:48–113,347–384`、`SparkPlan.scala:506–574`已实际核读：终端executeCollect沿executeTake按分区索引消费并drop offset，RDD doExecute沿候选/Single Shuffle/最终slice。C++保留现有Worker执行Collect阶段，完整执行必要maps，保住同一有序前缀；未移植driver数组或executeTake按轮次少读分区的性能策略。对应 `PlannerSuite.scala:203–262` 包含hidden value/order key和阈值/limit+offset跨阈值两例，`TakeOrderedAndProjectSuite.scala:63–96`比较完整排序及最终丢键，已读未运行。

新增测试源码覆盖真实NativeQuery的TopK/相等阈值/阈值0回退，单/多分片、可见/隐藏混排与重复公开值、ASC/DESC/NULL、全过滤/空文件、原计划重放及关闭可选准备；期望由独立DuckDB ORDER BY/LIMIT/OFFSET产生。executor源码场景另以两个多行组文件跨文件截取，核局部设置、其它连接不变及成功/错误/取消后的恢复。**本增量未编译、未运行测试；上述为源码覆盖，无新增PG或Worker运行报告。** 前述2026-11-24运行证据不覆盖Range Sort父域及本次保序设置适配。

网络覆盖21个默认Session场景加同EP重放一次，共22次执行/43个selected Tasks：single的14场景各真实1Stage/1Task，multi的7场景各真实2Stage/3map+1reducer，重放首个single。含两种Limit/Offset次序、offset-only及超过实际行数、重复公开标签、NULL/重复行、optional rules关闭，Session/runtime/fixed-source owner释放后再执行。有序single核独立DuckDB精确slice行袋，不宣称Collect新增公开ordering；unordered核计数及输入袋包含。首11项其余9项有效证据复用，未重跑最终11项全量，也未新增取消/输出丢失/恢复运行实证。旧root Collect拒绝由本独立网络正例接替，旧Shuffle生命周期测试增验强证明持有期间存活、释放全部layout后dependency/handle无环。


<a id="native-collect-tail-rdd"></a>
## CollectTail 的候选与最终取尾

`CollectTailExec::do_execute` 经 typed backend 构造实际 Tail RDD。bound=0 或原父零分区时返回独立单空分区；实际单分区直接 Final，多个父分区先逐分区 Candidate.takeRight(N)，经现有 Single Shuffle，再 Final.takeRight(N)。内部 origin、同查询父身份、输入存储布局、完整 map 域和真实 Single 输出分别校验；不把普通 Limit、倒序业务键排序或结果服务裁剪当作 Tail。

局部取尾由 DuckDB 原生输入序号、TopN 和 Order 组成，保留最后 N 行后按原输入序号恢复顺序，再移除内部序号。业务值、NULL、重复及零业务列的私有行数载体保持原样；没有 C++ 行缓冲或第二套窗口内核。顺序敏感设置只作用于当前 Task 连接并恢复原值。Single Shuffle 仍按已有受检 map/分区顺序读取，候选与 Final 各自保持其输入的迭代次序。

Tail 编译直接用已校验输入的规范编码生成候选或最终计算。封装完成后只保留派生的指标绑定和预期，输入体由封装载荷保存。

公共执行定义使用 `SliceSpec::from_end` 明确区分 takeRight；原生片段为 [format88 / Task98](protocols/task.md#native-collect-tail)，封装受检单输入及完整相位。普通 generic slice lowering 对未绑定 Tail 明确拒绝，旧 Worker 通过最低 Task 版本拒绝，不静默按普通 Limit 执行。通用 Coalesce 的同 Task 多父输入由既有 Region 的 V4 / Task99 组合，版本与分片证明见协议 owner。

采用固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `limit.scala::CollectTailExec` 分区 takeRight、Single、最终 takeRight 机制；本地计算适配固定 DuckDB 2.0.0 的原生窗口及 TopN/Order，不迁入 JVM iterator。本节不承诺 driver executeTail、完整取消恢复或跨 Worker 顺序的验证覆盖。

<a id="native-take-ordered-rdd"></a>
## TakeOrderedAndProject 的真实候选与最终投影

当前源码扩展到非负 upper/offset、upper=0、offset≥upper、零分区、零输出投影及已认证计算父。空排序键沿同一 Candidate/Single/Final 选择原生 Limit，Final 在切片后求值 project；非空排序仍限已资格的实际 AttributeReference，不扩展复杂排序表达式。TopK Final 后的已绑定 BaseLimit/Sort 保留实际排序边界；新增测试断言尚未编译或运行。

2026-11-24 已验证的TopK首域通过最终产品构建及最终网络补验，**bb60c433独立固定快照审查未发现可操作问题**；只证明下述限定首域，不构成完整TopK/生产会话已贯通的声明。实际TakeOrderedAndProjectExec.do_execute消费真实child.execute，并将同一actual PP交typed backend；首域为非零partition/非零业务的fixed-source unary链，upper>0且0≤offset<upper，排序键须是经原native binder资格核验的直接AttributeReference。该历史首域未覆盖 LocalTable/Range/零 partition；其当前代码增量与未运行验收状态见[分片来源 TopK](#native-partition-topk)。Collect/Aggregate/Join父域、复杂排序键、零upper/offset≥upper及AQE仍未开放。本C++批证据不含PG；后继[PG terminal限定接入](catalyst-catalog.md#pg-terminal-到现有-topkcollectlimit-执行链)另有正式入口证据。原SpecialLimits六形状、严格阈值和Collect fallback保持。actual Final上方Project/Filter的计算交接已接入并通过限定构建/运行，0eab9ebc完整7文件独立固定快照审查未发现可操作问题，见[Final消费者](#native-topk-final-consumers)；其它上方算子仍未开放。

单个实际parent partition直接Final；多个partition先建立NativeTakeOrderedRDD Candidate，每分区native LogicalTopN(upper, offset=0)保留**完整actual child输出**，经原ConstantPartitioner/NativeBatchShuffleDependency/NativeShuffleHandle内部Single Shuffle后，Final执行native LogicalTopN(count=upper-offset, offset=offset)，最后才执行actual projectList。Candidate不编译或执行最终投影，隐藏排序键不会被过早丢弃，未来非确定投影也不能因本地候选阶段重复求值；当前非确定表达式资格与执行尚未验证。RDD不维护C++候选堆或逐行比较，计算、内存与spill仍归DuckDB。

NativeTakeOrderedBinding封存actual PP、Candidate/Final角色、规范bounds、canonical native order及真实parent layout，并在编译和EP交接时重证。每个phase及内部Shuffle的region保实际TakeOrdered PP，不合成Sort/Project/Exchange PP。原PP.output是最终projectList属性；只有NativeRDDOutputLayout的私有actual_attributes根据封闭actual phase绑定为Candidate派生child.output、为Final派生actual.output，typed内部Shuffle继承真实Candidate布局。普通RDD仍精确等于region.output；无调用方自选attributes或泛化输出override，强actual owner、storage schema与独立native row-domain proof继续校验。内部TopK Shuffle用专用受检identity compiler消费完整producer schema，不放宽通用NativeTaskRegion的PP输出合同。

非空 TopK 构造核对原始 child 与实际父 RDD 的结构和输出，直接输入按前述单输入复制合同处理，binding 和各 RDD 分别创建独立执行根。多分区路径仍要求内部 Single Shuffle 的 origin 与 Candidate binding 指向同一份计划，Final binding 只在该身份匹配时复用，否则按原路径复制并校验。复用范围限于本次构造，不跨请求缓存。各阶段的父 RDD、存储布局、排序资格、分区和原生输出仍独立验证。

EP沿已有TopNSpec与native TopN codec：Candidate为PartitionLocal/LocalCandidate、消费PerPartition；Final为Global/GlobalFinal、消费Complete Single。排序与比较事实取自actual binding的真实输入槽；直接Alias保对应ValueId，同时输出ExprId/ordinal归actual project，计算表达式保自己的ValueId。实际RDD parent仍是封闭take_ordered_origin的NativeShuffledRDD；EP沿既有FinalAggregate的读取模式，重证reader后直接把Candidate作为Final的生产计算，并通过原shuffle_read附加真实Gather读取，不在配对的Local/Global TopN之间插入额外identity computation。binding和native region selection仍持有真实Shuffle parent；普通Exchange和Collect来源继续走各自强校验。不新增codec、Task协议、Stage种类、Attempt选择、物化发布或恢复权威，也不提前终止尚未完成的maps。

固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`limit.scala:310–384`实际核读：317–319的最终project输出、347–373的零/单/多partition及完整child输出Shuffle、374–384的最终take/drop后投影；`TakeOrderedAndProjectSuite.scala:63–162`覆盖零/单/多partition、丢首排序列、已有local order和SPARK-47104非确定投影；`collection/Utils.scala:34–42`采用Guava leastOf并保持顺序。C++适配复用现有DuckDB LogicalTopN/LogicalProjection及原serializer/executor，未移植Guava/UnsafeRow或driver数组；已排序child的take快路径暂不采用，始终交native TopN。DuckDB侧本轮只核读LogicalTopN描述及既有项目codec合同，未核读其物理heap/spill实现，未运行Spark JVM suites。该历史批次尚未接入的 Spark 零partition返回单partition空RDD分支，当前已按[分片来源 TopK](#native-partition-topk)完成代码接入，尚未运行验收；仍不能用假源行替代。

不能将其计入场景或重放成功。失败定位为EP将binding持有的actual clone.child充作编译边界，而原compiler要求实际phase region.child的对象身份；选择端已改回真实region child，compiler精确pointer identity不放宽，新unit增验结构相同clone boundary仍须拒绝。未新增取消/故障/恢复实证。

最终网络保留全部24场景并重放同一EP一次，共25次执行、61个selected Tasks：13次single各1Stage/1Task，12次multi各2Stage/3map+1Final。覆盖ASC NULLS FIRST/DESC NULLS LAST、两种Limit/Offset逻辑次序、完整输出/重排重复label Alias/隐藏排序键及IsNull最终投影、NULL/重复payload；每次与独立DuckDB order/slice/project的完整结果和发布序列比对，等排序键的完整payload相同。Session/runtime/fixed-source owners全部释放后才网络执行，实际Task/Attempt域亦核对；single不虚构候选或Shuffle。此为本地双Worker网络证据，不扩展PG、AQE、零域、其它父域或完整恢复能力。

bb60c433完整17文件在独立源码worktree由未参与实现的agent审查，未发现可操作问题；实际核读固定Spark与TopN codec/typed配对、实际owner/输出身份、生命周期及报告适用范围，未重新运行测试。未新增全可选优化关闭、实际求值错误/非确定投影、空结果实执行、取消/重试/FetchFailed或spill压力专项证据；无finding不证明这些能力。收尾文档检查通过；3份已闭合失败夹具经runner锁及lsof核对后回收24,576B，清理记录保留原日志/报告，不删除源码包、依赖或有效构建。


<a id="native-topk-final-consumers"></a>
### TopK Final 的 Project/Filter 消费边界

实际Final的Project/Filter消费者已接入，产品构建已通过，最终unit及网络补验中的network通过，**0eab9ebc完整7文件独立固定快照审查未发现可操作问题**。NativeSparkPlanRDDBackend::narrow只为这两类节点认证真实NativeTakeOrderedRDD Final：复核actual PP、immutable phase binding、同一query/services及实际output layout与PP.output相同。Candidate即使采用identity project、输出宽度和属性恰好相同，也不能成为公开P/F输入；其数据仍是各partition候选，不能被误作已经完成全局选择的结果。Sort/BaseLimit及其它上方算子不随此扩展开放。

EP沿原Aggregate/Join的cutoff方式在实际Final停下，单独访问已完成的Final计算，上方普通P/F链消费其输出；Candidate→原Gather→Global Final仍直接配对。通用native compiler只接受沿真实P/F链抵达的认证Final边界，复用NativeTaskRegion优先绑定输入的机制，不递归重算TopK。普通PP/layout、独立native row-domain proof及原TopN codec/typed配对保护不放宽，没有新增Stage、物化、协议或状态权威。

P/F无公开output ordering时走原普通native region。需要保序时复用native_ordered_local_input_mapping及OrderedLocalInput，按真实immediate parent、ExprId/ValueId和完整排序键资格恢复DuckDB LogicalOrder，再执行单步P/F，沿用39/40。仍有非空声明ordering而helper不合格时明确拒绝，不降为普通计算却继续宣称有序；只保留部分排序键、nullable refinement或元信息改变尚未取得该资格。丢首排序键后公开ordering确实为空的输出可沿普通边界处理。

固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实际核读`TakeOrderedAndProjectSuite.scala:63–95`的noOpFilter(TopK)、`limit.scala:347–384`的完整候选/Single Shuffle/最终take-drop-project，以及`basicPhysicalOperators.scala:42–48,219–240,275–289`的Project alias-aware属性、Filter nullable refinement及窄执行/分区排序继承。C++适配使用既有DuckDB原生P/F/Order及Task region，不引入JVM行求值或第二套比较/内存管理；上述未资格排序组合仍保守拒绝，未声称完整移植Filter属性域。

[unit](../../modules/engine/duckdb/tests/native_take_ordered_rdd_test.cpp)新增Final普通/有序cutoff、无递归TopN、clone/其它owner/foreign services/错误role/schema、identity Candidate及未资格排序反例；[网络场景](../../modules/query/integration/tests/native_take_ordered_rdd_execution_test.cpp)保留原24场景和原重放，追加Filter、别名/重排/重复值Project、多层P/F、丢键计算投影和正bounds但offset超过实际行数的空结果。两个offset100场景在真实正分区域上实际产生零行，不等于零partition来源；按声明排序核完整序列、无序输出核精确行袋，owner释放、实际Task域及两类EP重放亦通过。多层Chain另显式关闭ConstantFolding/LimitPushDown/CollapseProject/RemoveRedundantAliases/RemoveNoopOperators，以upper=9/offset=1的原直接LimitAndOffset形状保留实际P/F链；可选关闭下另一种未规范化OffsetAndLimit的fallback限制归[原规划owner](spark-plan.md#special-limits)，不把本场景写成全部可选优化关闭组合已贯通的证明。

本扩展不开放Candidate公共消费、其它TopK父域/上方算子、零业务/零分区、direct Shuffle compute或新PG嵌套消费者。既有[PG terminal限定支持](catalyst-catalog.md#pg-terminal-到现有-topkcollectlimit-执行链)保持；PG上方嵌套P/F、多block、AQE、取消/故障/重试/FetchFailed和spill压力仍无本扩展验证，原首域报告不能替代消费者交接实证。

unit在同一Compile连接先恢复TopK port1 `__native_take_ordered_computed_input`，再恢复generic cutoff的port1 `__native_rdd_region_input`，违反原连接内source identity不可变合同；已为upper/ordered restore各用独立Compile连接，不改task.cpp注册或fragment.cpp的identity校验。网络Chain最初在关闭LimitPushDown时保留LocalLimit(Offset(Sort))，未命中原OffsetAndLimit extractor而沿旧fallback停在未资格Sort，尚未进入新增P/F交接；已改用同upper9/offset1语义的直接LimitAndOffset形状，保原可选关闭与全部24+10场景。产品从上述build至今未变，仅修订夹具；未变七项沿首轮各自范围复用，网络与unit由各自最终报告证明，不声称最终整仓一次全绿。

0eab9ebc相对25b474da完整7文件在独立源码worktree由未参与本批实现的agent审查，核Final-only资格、实际owner/role/schema、native cutoff、排序/ValueId及原Gather配对、固定Spark源码和原始报告，未发现可操作问题；未自行运行测试，源码隔离不等于机器隔离。新PG嵌套P/F、全部optional-off fallback、取消/恢复/AQE、其它父域及零分区仍未验证。文档检查仅证明静态范围。闭合的网络失败夹具经runner锁/lsof核对回收8,192B，清理记录保留原日志/报告；此前unit未输出精确临时目录，未按模糊前缀删除不明现场，已补失败路径日志。


<a id="native-basic-composition"></a>
### 基础来源与 Union/Coalesce 的组合准入

Analyzer、Optimizer Before/After 与 QueryExecution 的 Union/Coalesce 检查按节点自身合同递归，不再要求整棵查询只能是固定 Scan/P/F 或单一 COUNT 形状。Union 仍要求位置对齐的精确类型/注解、首分支字段身份与 NULL 并集，逻辑节点为至少两分支的非 streaming 普通 UNION ALL；Coalesce 仍要求正请求数及原 child 输出。各 producer 继续经过自己的现有节点/表达式、绑定、分布和阶段准入，不能由 Union 或 Coalesce 绕过。P/F 直接消费者及输入前缀的确定性要求保留；不将上下文相关表达式、未认证类型或损坏的绑定当作可选优化不适用。

实际 RDD 接纳已有 BatchScan、LocalTable、Range、OneRow、Empty 及已认证的计算输出、嵌套 Union/Coalesce。固定来源由原 grouped-source scope 消费固定 slice；其余计算由真实 immediate-parent 完整输出 layout 交接。Union 仍按 branch occurrence 独立求值，Coalesce 仍按实际父分区组执行。上方 P/F、LocalLimit、已满足分布的 Sort 和实际 Single GlobalLimit 沿现有 computation cutoff 编译；Sort/LocalLimit 不得下推到 Union 分支或 Coalesce 原分片。既有 Single/Hash Exchange 保留自身键/布局/完整 reducer 资格；一般 Range sampling、Window、聚合或 Join 算法仍各按原资格；Expand 的完整 seed/body 交接另见[Expand 合同](#native-expand-rdd)。

空域分开处理：零父分区贡献零个 Union 分区，Coalesce(1) 在零父域保留一空分区，其它请求保持零分区；正分区内零行不删除 Task。中间零业务列只用已有 private carrier 及 exact-root NativeRowDomainBinding 保留行袋，公开零列结果仍拒绝。direct Union/Coalesce/Shuffle compute 仍要求 Worker EP，列式、任意用户 RDD/V1 源、未知 phase 或 foreign context/occurrence 不由本组合开放。可选准备关闭时仍保留必要 EnsureRequirements 和最终校验。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 已核读 `QueryExecution.scala` 的准备顺序、`SparkPlan.scala` 的 execute 与属性职责、`basicPhysicalOperators.scala` 的 UnionExec/CoalesceExec 及零父 Single 分支，以及 `QueryExecutionSuite` 的 preparation 日志、`DataFrameSetOperationsSuite` 的连续 UNION ALL 与聚合断言。采用局部节点消费实际 child RDD、位置输出和零域约束；DuckDB 承担 Task 内计算，既有 EP 选择器承担融合，不搬 JVM iterator/codegen。上游源码的具体分组与 occurrence 依据继续见下方各节点合同。

[真实 QE→RDD→EP 夹具](../../modules/query/integration/tests/native_rdd_execution_test.cpp)新增默认/关闭可选准备两组矩阵：嵌套 Union/Coalesce、混合固定来源与 Range、上方局部 Sort/LocalLimit/Single GlobalLimit、Single Exchange、零父及 0→1、两份零列 OneRow 经内部组合再投影公开列。断言实际分区/Task 数、无额外物化、完整结果袋或逐组行数；Single Exchange 保留真实 map/reducer 分阶段断言。Analyzer/Optimizer 的原拒绝夹具同步为局部合法组合与仍拒绝的随机表达式/错误位置类型。**仅修改源码并静态核查，未编译、未执行测试；上述为待运行断言，不是运行通过。**

<a id="native-union-rdd"></a>
### ordinary Union 的真实分支 RDD 与 EP 交接

限定单键 GroupingSets COUNT 的 grouped/global 双分支复用既有 Aggregate 与 Union RDD，准入和未运行范围见[入口 owner](spark-plan.md#native-count-grouping-sets)。

当前源码已接入 actual UnionExec→NativeUnionRDD→既有 UnionAll BranchProjection/Concatenate→原 TaskVariants/Worker 的限定路径，**产品构建及限定运行通过，98a31c3d修订快照独立静态复审未发现可操作问题**。此前已验证首域为根 Union、2..128 个实际 fixed-source 或 deterministic Project/Filter 分支、每父实际分区数为正、无 partitioner、非零业务输出及按位置精确对齐的 native 类型；PP 仍为 UnknownPartitioning/空 ordering，不从实际分区和推造物理分布保证。原根Union首批不含上方消费者；后继确定性P/F已接入且限定运行通过，见[消费者合同](#native-union-consumers)。该历史验证不覆盖当前新增的嵌套 Union、Range/LocalTable/OneRow/Empty、Coalesce 和零业务列组合；新增组合按真实父 occurrence 和 positional layout 认证，尚未编译或运行。

[NativeUnionRDD](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)由真实 backend 签发并保存 actual PP/parent/services/Context。每个分支 occurrence 独立拥有 RangeDependency，实际输出分区按分支次序拼接，NativeUnionRDDPartition 保存全局 index、parent_index 和原 const parent partition；相同父指针的重复 occurrence 不去重。validate 重证父身份、精确布局、真实窄依赖、RangeDependency 范围及分区指针/位置；preferred locations 委托原父分区。普通 UnionRDD 与同分区域逐分区合并的 UnionLocal 不混用。

[EP 交接](../../modules/query/integration/src/rdd_graph/computations.cpp)复用原 UnionAll 选择/编译合同：每个分支以真实 producer columns、source_columns、SlotBinding 和 schema 编译 BranchProjection，Concatenate 按 actual Union 分区映射并保 occurrence read_group。Region 生成使用显式栈按父依赖先于消费者的顺序提交结果，跨 Shuffle 依赖时复用实际 map 生产者。私有 evaluation scope 只区分每次分支求值，completed/gray 以 scope+实际 RDD 指针为键；对应 Spark 未 persist 父在每个 UnionPartition 独立重算，而非把重复 metadata 父当共享物化计算。actual PP/RDD owner 不复制成假节点；原 selector 决定窄依赖融合，不增加 Stage、物化、wire、通用 serde 或状态权威，局部计算仍由 DuckDB 承担。

Spark 输出的首侧 ExprId 不等于跨分支物理值身份。EP 为每个 Union 输出 ordinal 分配 fresh ValueId，即使首侧同一 ExprId 出现两次。普通输出继承只依据当前 producer 的列与真实表达式来源：P/F 的实际投影链、TopK Final 的 actual project_list、Aggregate 的 typed grouping/result，而非全局 ExprId→ValueId 猜测。计算输出 fresh per ordinal；Alias 以输入域同 ExprId 遮蔽另一属性或计算表达式时明确拒绝，避免同时错误认证原 PP 的 hash/order 事实。类型、nullable 与比较/角色仍精确核验；Union 原 merge_child_outputs 保持首侧 metadata/ExprId/qualifier 与 nullable OR，标量对齐扩展留原类型 owner。

**保留差异：** Spark UnionRDD.compute 把原 TaskContext 传给 parent.iterator；本项目 Source compute 原保护要求 TaskContext.partition_id 等于父分区 index，而 Union 全局编号可与父编号不同。当前 direct Union.compute 明确拒绝，保留 Source guard，不通过 TLS、新 Context 或改写父身份绕过；实际数据执行交给 EP/Worker。Union 的 columnar 入口沿原孩子 execute_columnar 委托，当前 BatchScan child 仍明确拒绝，不能称 columnar 已通。Worker Task 的 partition_id 不按 Union 全局索引替换父分片身份；普通已认证父计算由实际分区定义消费，上方 P/F 的确定性准入仍按消费者合同。零分区父保留真实 occurrence 元信息且贡献零个输出分区，全零父形成零分区域；PartitionerAwareUnionRDD、并行 partition listing、clearDependencies 完整父释放、未认证的上下文敏感表达式及取消/恢复/AQE仍为后继项；零行且正分区域不等于零分区。

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际依据为 UnionRDD.scala:1–118、basicPhysicalOperators.scala:686–715、RDDSuite.scala:130–209；采用 occurrence/RangeDependency/位置委托及未持久化父求值语义，未运行 JVM suites。

[新 unit](../../modules/engine/duckdb/tests/native_union_rdd_test.cpp)包含真实 backend 的重复首 ExprId `{k,k}` 对 `{v,k}`，恢复 branch/concat 原生树追到 LogicalGet 源 ordinal `{0,1}`，不把第二列绑回 ordinal0；另断言重复父 occurrence、nullable、真实 P/F/RangeDependency 与拒绝边界。[网络夹具](../../modules/query/integration/tests/native_union_rdd_execution_test.cpp)走默认 Session/Analyzer/Optimizer/Planner/准备及双 Worker，设计覆盖 6 场景+首次 EP 重放共 7 次、预期 25 selected Tasks，**6场景及首次EP重放共7次/25 selected已实际通过**。它核 unequal 2+1 分区、NULL/重复袋、空行正分区域、位置重排/公开重复标签、owner 释放及独立 DuckDB UNION ALL 袋 oracle；同 LP 指针可被 Analyzer 合法改写，按 distinct actual SourceRDD 统计发现次数。重复 ExprId 场景区分初始 logical duplicate 与 actual first-PP 身份观测，并核物理 ValueId 分离；不得将初始 logical duplicate 自动宣称为运行时 first-PP duplicate。

网络重复ExprId场景实际first-PP duplicate=0，物理两列ValueId仍分离；原生unit另真实覆盖first-PP重复身份。77da600a全20文件独立固定快照审查发现上述P1，98a31c3d完整6文件delta及交互复审确认P1关闭、未发现新增可操作问题（未重新执行测试）；源码隔离不等于机器隔离。其它未变执行链按首轮证据复用，不声称最终全仓一次全绿。

不代表PG UNION ingress已接。


<a id="native-union-consumers"></a>
### ordinary Union 上方 Project/Filter 的整 Task 交接

当前兼容实现已接入正式源码，**产品构建通过，限定运行与最终独立复审完成**。首域为实际确定性P/F→ordinary Union，分支沿上一节fixed Source/确定性P/F、正分区域、无partitioner、位置精确类型及非零业务输出；保原Unknown分布/空ordering，不穿越其它算子、第二Union或Coalesce。根Union已验证证据不认证本组合。

只读native_union_input先定位actual Union，无Union时返回空而不拒绝其它既有家族；命中后核actual children/output、同context/services、真实OneToOneDependency和完整occurrence分区域/父索引。whole-root native编译在最终root clone中找到actual Union cutoff，输入保持完整common storage schema，复用原binder/原生输入和P/F计算；输出layout及row-domain proof归actual上方root。direct compute与columnar仍沿原拒绝边界，不放松Source TaskContext检查。

EP保留真实Union common NodeDescription及BranchProjection/Concat的width/type/nullable/identity合同，另以既有LocalUnary computation表达上方P/F，由原narrow selector按完整同一分区域融合，不新增Stage、物化、wire、row/value serde或状态权威。common各ordinal持独立ValueId，不能把末端输出schema反填Union；内部表达式provenance保存已核producer PhysicalColumn，非Union输入仍先经过原严格ColumnScope。仅认证的Union cut按完整ordinal供给列；上方AttributeReference沿实际AttributeSeq/BindReferences首匹配，Filter保完整位置，computed输出freshperordinal，不能按同名/同ExprId猜物理值。

重复first-PP ExprId的原Union common/Concat保{0,1}，上方Attribute投影则按固定源首匹配为{0,0}；两者合同不同。Filter按ExprId强化非空而native谓词绑定首slot，现有native layout/row-domain guards仅核owner/bindings/type/行域，不独立证明各位置nullable。资格helper因此逐actualFilter比较input/output：nullable→NOT NULL仅接纳该ExprId的首匹配slot，其它尚未证明的跨slot强化明确拒绝，不改PP或全局nullable策略；已独立nonnullable sibling不误拒。即使某些重复slot经先前Project已等价，未取得逐位置证明时仍保守拒绝，后继可在该资格边界补等价证明，不把同ExprId当现成物理事实。

LP/PP profile保相同确定性P/F root资格；优化前透明SubqueryAlias保原Before支持，由真实FinishAnalysis去除后再按After/PP资格核对，不拿raw Alias当优化后计划。默认Session网络对真实upper PP/RDD形状做断言；为留住这些实际消费者，只在相应测试中排除可选PushProjectionThroughUnion及早期CombineUnions内部的独立投影下推入口、ColumnPruning，Filter另排除PushDownPredicates及Extract Python UDFs批次独立PushPredicateThroughNonJoin，Chain再排除CollapseProject。必要Analyzer、proof、Planner/准备链不关闭。

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实读UnionRDD.scala:77–112、basicPhysicalOperators.scala:68–103/274–287/686–715、RDDSuite.scala:130–181，以及BoundAttribute.scala/AttributeSeq的首ordinal绑定；未运行JVM suites。采用源occurrence/RangeDependency和逐分区P/F消费，局部表达式/计算仍归DuckDB。

验证范围：原6场景+root重放7执行/25selected保持；新增5形态×普通/重复occurrence两域及upper重放，共16场景/18执行/68selected；修正Rand拒绝层次后该矩阵已实际通过，以实际shape、1Stage/分区和selected、混合nullable、正分区空行、owner释放、重放及独立DuckDB完整袋断言为准。foundation另核actual重复ExprId native cut；既有native_rdd_execution夹具中的实际PP→EP低层case绕过Analyzer保重复first-PP ExprId，独立核两common ValueId、upper首ordinal绑定及Filter位置并执行Worker袋oracle，不把它写成默认Session网络。零域、其它父族/消费者、direct compute/columnar、PG新ingress、取消恢复与AQE不由本批闭合。

尚未进入本轮网络执行。实际read Analyzer表达式域未支持Rand，会先于Union profile拒绝；修正测试要求的错误拒绝层次，保精确诊断和split未执行断言，不扩产品表达式域。0e8c51be完整14文件独立固定快照审查未发现可操作问题（未自行运行测试），6cc5dff2完整3文件delta复审未发现产品/fixture缺陷，指出owner阶段状态P2；daccf178五owner修订及359db9c3残留导航修订经独立复审确认P2闭合、未发现新增可操作问题，均未自行运行测试。

<a id="native-coalesced-rdd"></a>
### narrow Coalesce 的真实分组与固定输入交接

当前源码沿 actual CoalesceExec→NativeCoalescedRDD→EP/Worker 接纳已认证的实际父计算输出，包括固定 Source、Range、LocalTable、OneRow/Empty、Union、已绑定的局部 Limit/Sort、Shuffle 以及嵌套 Coalesce。父节点、逐位置 business/storage layout、同 services/context、真实分区及 NarrowDependency 都重新校验；可接纳某个父族不表示该父族全部算子、类型或 AQE 已完成。新增组合、零分区和零业务列已有源码与断言，尚无编译或运行证据。原固定 Source/确定性 P/F 首域曾完成产品构建、限定运行与独立复审，历史证据不覆盖本轮扩展。

采用固定 Spark CoalescedRDD 的真实多父窄依赖：请求 R>0、实际父分区数 N>0 时，实际输出 K=min(R,N)，无 locality 的组 i 保存父区间 [floor(i*N/K),floor((i+1)*N/K)) 的真实 Partition 指针及 indices，get_parents(i) 返回整组 indices。N=0 且 R=1 时生成一空分区及空父索引组，对应 Spark CoalesceExec.EmptyRDDWithPartitions；N=0 且 R>1 时保持零分区。PP 仍依请求 R：R=1 为 Single，其它为 Unknown(R)，不以实际 K 改写请求，也不继承排序。策略分组与完整覆盖、无重漏、指针身份校验分开；请求大于 N 不制造数据分区。

固定 Source 及确定性 P/F 保留原路径：先由 source_splits 校验完整固定输入，再按 actual groups 拼接已有 slices，重复 URI/range occurrence 不去重、不重新发现或 split 来源。在同一 Task 的合并输入执行这些逐行表达式，不复制数据或引入中间物化。实际 Coalesce child 的 Scan/P/F 树由专用 compiler 编译，输出 layout 与 native row-domain proof 属于真实 Coalesce owner。

其他父计算保留各原分片的计算边界。EP 的 identity 消费端口按组保存多个真实 parent partition 输入，父片段依原分片配方执行，再用 DuckDB 原生 UNION ALL 合成组输入；LocalLimit 仍先在每个原分片计算，不能移到合并输入上。多父融合及节点原分片索引由[Region V4 / Task99 合同](protocols/task.md#native-many-to-one-region)统一维护；不增加 Shuffle、中间落盘或第二份输出/状态权威。父已有的 Shuffle 仍是原有物化边界。零业务列通过认证 layout 显式恢复空 business 投影，再由原生行域 proof 保留 cardinality carrier，不能把存储列当公开业务列。

**保留差异：** direct Coalesce.compute 继续拒绝，不放松 Source 的 TaskContext/父分区身份保护。Spark compute 将输出 TaskContext 委托给多个父 iterator；本项目 Region 节点的原分片索引用于固定原生输入配方，不代表已迁移任意 Spark TaskContext 相关表达式。默认仍采用无 locality 连续分组，locality 优先策略、完整 clearDependencies、columnar、取消/故障/重试/恢复及通用 AQE 组合未由本轮验证。父分区索引、请求容量和现有 lineage/task 预算保持检查，不以放开父族取消保护。

实际读取固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 CoalescedRDD.scala getPartitions/compute/getDependencies、无 locality 分组，basicPhysicalOperators.scala CoalesceExec/EmptyRDDWithPartitions，以及 RDDSuite.scala 的 coalesced RDDs 测试。采用分组、不扩宽、按父次序委托和零父 Single 语义；局部计算仍由固定 DuckDB 拥有，未运行 JVM suites。

历史首域的[真实 RDD 单元](../../modules/engine/duckdb/tests/native_coalesced_rdd_test.cpp)及[默认 Session 双 Worker 测试](../../modules/query/integration/tests/native_coalesced_rdd_execution_test.cpp)曾覆盖 Source 5→2/1、2→5、确定性 P/F、过滤空行、同文件 rowgroup 与重复 URI occurrence，核对一 Stage/K Tasks、owners 释放和独立 DuckDB 完整袋。原零业务列、非确定/LocalLimit 父拒绝断言已按新增计算边界更新，不能继续把旧拒绝用例当当前能力结论。5ddbe30c、8d2c3f85 与 cc1f6f04 的具名静态复审/文档补验只保留为历史基线；本轮扩展无运行报告。

<a id="native-coalesced-consumers"></a>
#### Coalesce 上方消费者的完整区域资格

真实确定性 P/F 上方链继续由只读 `native_coalesced_input(const NativeBatchPlanningRDD &)` 核对实际节点、OneToOneDependency、同 services/context 及原分区对象。遇到 Limit/Sort 立即停止定位，让其保留独立实际 cutoff：绑定的 Local/GlobalLimit 或 Sort 可以消费 Coalesce 输出，但不得把分区敏感算子越过分组。非确定上方 P/F 仍明确拒绝，不能由父计算支持扩张其求值边界。

固定 Source 路径在最终 root 自己的 clone 树内定位 Coalesce/Scan，先编 child 的确定性 P/F→Scan，再以真实 Coalesce cutoff 编上方 P/F，共用 Binder/index 域；generic selection 仍不能冒用 grouped-source scope。通用计算父路径则以实际 Coalesce 完整输出 layout 为 cutoff 编译上方 P/F，并沿原 native region 融合。重复 ExprId 的物理值按 ordinal 继承；上方 AttributeReference 仍沿 AttributeSeq 首匹配规则，不能凭同名或同 ExprId 合并位置。最终 layout/row-domain proof 属于实际消费者，不能把父 layout 冒作证明。

历史 `P/F→Coalesce→P/F→Source` 首域曾完成 17 场景、两次 EP 重放共 19 执行/32 selected 的限定运行，覆盖 Alias、重排、nullable refinement、多层 P/F 与过滤空行；1aacf2e9、6e5d4fac 为当时独立静态复审基线。这些证据不覆盖本轮通用父、零分区、零业务列、Limit/Sort 消费组合，本轮均未编译、未运行。PG ingress、columnar、完整释放/取消/恢复及通用 AQE 仍须各自验收。

静态 Shuffle 执行证据不表示 AQE 已启用；已有 actual Origin/SQLConf/read-domain→Coordinator 安装以及后继 observer 的限定能力和历史证据统一归[AQE owner](spark-aqe.md#native-rdd-read-coalesce)与[ShuffleQueryStage observer](spark-aqe.md#native-shuffle-query-stage-observer)。本轮 Coalesce 组合不扩大它们的验收声明。

<a id="native-window-rdd"></a>

Final候选作为Window父级的重绑定源码已按实际父级分支补齐；继续消费Final计算产物并保留原Hash witness/完整布局，不把Final当作Sort或无ORDER Single reader。阶段/函数身份、typed空输入、候选关闭及验证证据统一见[原owner](spark-plan.md#native-window-group-limit)，不据此关闭[一般child图输入包](#native-general-window-input)。

普通聚合窗口的完整Single/Hash输入与原生frame消费者已有源码接续：无排序需求的global完整窗口可直接绑定原Single reader，有排序需求仍要求实际Sort及其原Shuffle；其余原始producer/同query/完整bucket/OneToOne证明保留。六函数/共同frame范围与全部未运行状态见[唯一owner](catalyst-rules.md#optimizer-basic-sql-closure)，不能借本节历史ranking验收结果宣称普通聚合窗口已验证。

### global Window 的真实 RDD 与原生 Task 交接

当前兼容实现已接入正式源码，**最终产品构建通过，限定运行及独立修订复审完成**。首域为global Window（空partitionSpec）、已由实际query连接绑定的row_number/rank/dense_rank及required ROWS UNBOUNDED PRECEDING/CURRENT ROW frame；输入限原正分区fixed Source/确定性P/F→实际Single Shuffle→已资格Sort。该已验证首批以Window为实际根；后继确定性P/F消费者按[独立增量](#native-window-consumers)记录当前状态，Hash兼容增量按[后继合同](#native-hash-window-rdd)记录状态，WindowGroupLimit或其它父族仍拒绝。零行正分区域沿原真实输入，不以零partition或假Single替代。

[NativeWindowRDD/Binding](../../modules/query/spark_task/include/lemo/spark_task/native_rdd.hpp)保存actual Window clone及完整actual Sort-parent输出layout，重证同context/services、Single一分区、原Shuffle handle与正source域、真实OneToOne依赖和父分区。WindowExec.do_execute沿原typedbackend返回该RDD；函数、frame、order和native builtin snapshot在实际compile连接重证，input/result ExprIds须唯一、排序键是actual直接属性。普通metadata clone不拷回执行缓存；binding不保存窗口计数或另建任务/输出状态。

已native-bound typed LP仍走原Analyzer/Optimizer/Planner/必要准备。Analyzer的同一read verifier在原规则前后运行，允许原UnspecifiedFrame与Rank内部尚为空的ORDER；通过现bind_native_ranking_window重新绑定，再由新private Definition的equals核原provider/snapshot。它不修改LP、不造probe、不重复运行规则；真正ResolveWindowFrame/Order/CheckAnalysis保持原权威。Optimizer对actual完整spec调用现窗口bridge，QE只作execution层结构/分布检查，backend再在actual连接严格恢复。未绑定raw函数和伪definition拒绝；未解析函数名的registry安装留后继，不把空definition当resolved。当前返回native BIGINT，保留既有[类型差异](catalyst-expressions.md#ranking-window-functions)，不压窄伪装Spark INTEGER。

[整Task compiler](../../modules/query/spark_task/src/region.cpp)使用实际parent computed cut及完整schema，调用原native ranking桥构造LogicalWindow，再用原生LogicalOrder恢复WindowExecBase所继承的**完整child ordering**。固定DuckDB global有ORDER时的FIXED_ORDER并不独立证明更强尾排序；partitioned Window更是NO_ORDER，不能直接照抄PP事实而不实现。本批排序、窗口计算/状态、内存及spill均归DuckDB，不翻译Spark逐行WindowEvaluator，不新增值解释器或中间物化。

[EP](../../modules/query/integration/src/rdd_graph/computations.cpp)沿真实WindowNode/WindowSpec、Complete输入、actual order/functions RegionRef和required frame交接；父字段继承实际ValueId，新增窗口字段fresh。原selector将实际Sort与Window窄依赖按完整Single域融合为同一Task，前方真实Gather仍拥有数据交换。现WindowNode保守发布Single而不声明output order；actual PP未弱化、native body恢复完整顺序，首域不借未发布的EP排序事实开放额外消费者。没有新Stage类型、protocol、Worker能力号或状态权威。

RDD serializer显式选择既有Single Window出口，不能因区域含Sort而误走禁止Window的local-pipeline serializer。对Project/Order/LogicalWindow/Get，现composition_graph只识别Union/Set/Distinct/CTE，required ranking ROWS不触发extended frame，故flags为window=true/window_frames=false/composition=false、Single，沿原format8。原encoder/decoder、restore flags和partition contract均已接受该形状；Single声明仍不能代替actual AllTuples/EnsureRequirements/RDD完整域证明。

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`实读WindowExecBase.scala:27–51、WindowExec.scala:87–118、WindowGroupLimitExec.scala:44–95、SparkStrategies.scala:665–688及DataFrameWindowFunctionsSuite.scala:47–78；DuckDB2.0固定source `69850c5f1e805a54663c6e6eeb15762f2d3c8a8b`实读physical_window.cpp:1239–1251、physical_window.hpp/plan_window.cpp。未运行JVM suites。

限定证据：[foundation UT](../../modules/engine/duckdb/tests/native_window_rdd_test.cpp)六种排名/方向矩阵在旧限定名键下通过，覆盖format8 roundtrip、真实PP→RDD、完整Single/OneToOne、强尾排序与袋oracle、wrong cut/schema/role/frame/provider/domain/services及末根释放；foreign ExprId/type/不安全nullable负例可由ValidateRequirements提前拒绝，不单独宣称direct_orders每条分支。最终默认Session双Worker网络与documentation通过12场景+2次重放，共14执行/54selected，核actual Analyzer填frame/Rank内部ORDER、3map→原Gather→1Window Task、多函数、ASC/DESC/NULL、peer gaps、两种强尾顺序、空行正域/单map源、owners释放/原制品不变。RowNumber不同payload的peers使用唯一tie-breaker；仅跨query/制品重放证明排名重置，不称Hash分组内reset。取消/FetchFailed/admission/安装失败、大规模spill、完整frame/函数/HashWindow及PG新入口仍未证明。

默认Analyzer衔接沿固定CollationTypeCoercion.scala:95的case other，仅透传WindowSpec/frame/boundary非scalar角色，并用当前private Definition作equals receiver认证native ranking及WindowExpression；childrenResolved门禁、未知拒绝与原Frame/Order权威保持。Collation补验三UT及documentation通过，网络越过该阻塞后发现额外qualifier门禁；诊断记录确认合法键s.key/s.value与FinishAnalysis后的actual key/value限定名不同，类型/nullable一致。按固定BoundAttribute.scala:68–85及现有same_key_reference机制，仅移除qualifier相等要求，仍以ExprId实际序号核精确类型/metadata/annotations/保守nullable。最终产品build及相关UT证据如上；相邻未变执行检查按首运行轮12main复用，不称最终全仓一次全绿。

随后实际运行发现必经Collation分派缺口、再发现合法key qualifier过严拒绝，按上述固定源作兼容修订。032afc08完整23文件独立审查发现测试构建P1；e791b415完整8文件delta、26b20c6b完整4文件键修订、7f382dfd完整3文件oracle修订均经独立固定源码快照复审，未发现新增可操作问题，review未自行运行测试；最终终态由主线程核实。原失败日志/报告保留。

<a id="native-window-consumers"></a>
### global Window 上方的确定性 Project/Filter

本批兼容实现已接入，产品构建、限定运行及独立修订复审已完成；首根Window已验证范围见[原合同](#native-window-rdd)。只开放同一actual global Window上方确定性P/F，沿原OneToOne保Single实际partition对象/context/services；Window函数/frame/输入Sort→Single Shuffle/source资格不变，不开放第二Window、其它父族或非确定表达式。

`native_window_input`先定位实际Window，再核完整P/F链的actual child/output/dependency/partition域；不含Window的原链返回null，不拒绝原Sort/Limit路径。全root编译须显式切到该root clone内的actual Window并提供其完整common schema/真实owner，不能拿独立clone或最终consumer schema充当cut。普通native Project/Filter继续按每层actual child AttributeSeq首ordinal绑定，零列内部输出沿原row-domain carrier；公开零列结果资格不变。重复ExprId Filter若强化非首slot nullable仍保守拒绝，不能从ID相等推出值相等；原PP/global nullable策略未改。

EP为共同Window保留完整child+ranking输出，上层用原PartitionLocal/LocalUnary与实际表达式逐ordinal provenance，原selector窄融合到同一Task。对该合格Window upper跳过ordered-local shortcut及相应alias推导；WindowNode仍只发布Single，不凭实际PP继承排序伪造EP ordering证书。原Window native body恢复完整child排序，上方P/F的真实顺序保持须由保留强尾键的独立网络oracle验证；删排序键也须实际执行，不以早cut或source重扫替代。

固定Spark4.0.1原Window完整输出/AllTuples/child ordering及basicPhysicalOperators的P/F分区局部机制保留；计算/state/memory/spill仍归DuckDB，无新wire/Stage/状态authority。真实双Worker矩阵限定验证通过，证据见下；PG ingress及取消恢复不在本批验收内。

覆盖保留/删除排序键、完整三ranking common输出、多层PFPF别名、实际Filter nullable强化（外层Alias可保守nullable）、rank过滤/实际空行正域、ASC/DESC/NULL、强尾全序独立oracle及每次冻结encode_plan不变。每次actual 2Worker、2Stage、3map+1final（原single例外沿原1map），source只split一次；不重扫/重算common Window。新增upper为typed完整canonical frame/实际Rank ORDER输入；原14/54单独保留原Analyzer补raw frame/internal ORDER证据，不把两者混成未解析upper名字解析支持。

追加Multi为观察actual PFPF/中间alias布局仅排除两处predicate入口与ColumnPruning；rank-filter几例关闭InferWindowGroupLimit验证保守路径，mandatory规则保持。native BIGINT literal不命中当前INTEGER-only limit extractor，不称已触发group-limit重写。实际Window RDD/Task为Single；最终普通P/F kernel沿原partition_contract发布RowLocal，common Window kernel仍Single。布局/完整域/重复ExprId unsafe nullable强化负例与独立结果oracle分别验证，不将kernel capability当EP分布证明。

固定namedExpressions.scala:195–200与本项目Alias::to_attribute对unresolved child返回UnresolvedAttribute；父P/F的AttributeSeq读取qualifier抛错。只改新增typed upper fixture提供canonical ROWS/actual Rank ORDER，原raw根矩阵保留，不修改产品、不造identity或shadow Analyzer。以上网络失败均在全部plans编译阶段、Worker未启动；最终网络才证明完整22/86。仅fixture修订，10项未变main按首轮产品证据复用，Analyzer按typed-frame补验，不称最终全仓一次全绿。

d36bf9eb完整13文件独立固定源码快照审查未发现可操作问题；20970a0b完整4文件fixture/docs复审确认frame指针构建P1，71d353bf完整3文件复审确认闭合；5ce8b41d完整3文件RowLocal断言及50fc4c12完整3文件Filter输出断言修订复审未发现新增可操作问题，均未自行运行测试。源码隔离不代表机器隔离；最终报告终态由主线程核实。PG新入口、未解析upper引用、Hash/其它Window families与取消恢复未由本批证明，原失败日志/报告保留。

后继[PG global ranking入口](planning-kernel.md#native-pg-ranking-window)已按现typed Window/PF接缝接入并完成限定真实PG验收；该证据由ingress owner独立承接，不倒推本节更早typed网络已覆盖PG或任意未解析upper引用。

<a id="native-hash-window-rdd"></a>
### partitioned ranking Window 的 Hash 主干衔接

当前codec/RDD/EP/Session兼容实现已接入，产品构建prepared、限定集中运行及独立修订复审完成；既有PG global验收不认证PG PARTITION BY入口。首范围为原正fixed Source/PF→实际完整direct tuple Hash Shuffle→local Sort→三种native ranking Window→deterministic upper P/F，canonical ROWS不变；本RDD批不开放Join、coalesced/split read、其它frame/function或新的复用策略；PG direct PARTITION BY入口的独立实证归[入口owner](planning-kernel.md#native-pg-hash-ranking-window)。沿原ClusteredDistribution/EnsureRequirements选择实际Hash，不增加Gather、Stage或hash/output状态权威。

必要native图为恢复完整child排序的outer Order→Window→actual inner Sort→真实HashShuffle cutoff。固定DuckDB partitioned PhysicalWindow::SourceOrder为NO_ORDER，不能只在PP声明排序。现Task verifier把NativeRegion展开为虚拟Stage，HashWindow keyed输入要求真实Shuffle（typed_execution.cpp:474–548/1047–1075）；若照global路径在独立Sort片段后切Window，runtime输入会成为未被允许的Narrow，EP父Hash ValueId也不能代替该证明。因此Hash专属一个native Window computation编译actual Sort+Window+outer恢复Order，精确cut到final root clone内Sort.child及actual HashShuffle owner；EP直接使用原map producer/Shuffle read。原Sort PP/RDD/binding保留并在native compiler严格验证/执行，Single原路径与Window上方common cut不变，不改Task validator或打开Narrow例外。

Binding仅增加指向actual Shuffle immutable NativeHashShuffleBinding的只读getter；input_layout仍真实Sort owner，另核相同完整Hash输入schema/tuple顺序/ordinal/family/buckets及每bucket OneToOne、实际parent partition对象。Window不透传RDD::partitioner：固定Spark WindowExec.scala:108/110、MapPartitionsWithEvaluatorRDD与RDD.scala:912–919/MapPartitionsRDD.scala:47分别保持父partitions而未保存partitioner；PP HashPartitioning传递、RDD分区域与native hash能力须分开认证。upper helper沿已认证完整bucket域拓展，重复ExprId unsafe nullable强化保护不变。

Codec双端只在精确actual Window图中认证Order保持完整schema/type/column bindings及direct keys；其single-source input通过原row_local/source_key的ordered_source显式资格，defaultfalse及其它family不改，原actual Window demand及完整tuple/source字段继续原位重证。无资格图保守Single，伪造Hash metadata仍拒绝；不强填Hash，不把泛型Order改rowlocal/Any。codec contract仅输入scope/port/field tuple，不携bucket/seed，不能宣称它证明外部HashContract；该权威仍在实际RDD Binding、EP及原Task覆盖校验。已有singlekey format8/Task14、tuple55/66满足首域，最高64/81保持；本批不启用输出lineage61/Task72。EP Window可沿actual child保可证Hash、无output ordering，upper删key保守降Unknown。

本批集中验证覆盖双Order Window实际图跨DB codec恢复及伪造tuple/source/schema/wrapper反例、生产ParquetOutputWriter真实hash路由后的逐bucket native结果/强尾顺序、真实Session双Worker的完整map覆盖/空bucket/多个groups同bucket/tuple/NULL/upper/replay，以及HashWindow native-region input必须external Shuffle而不是internal Sort。原单机计算、状态/内存/spill仍归DuckDB；性能、Hash故障/AQE/跨query复用不由静态核查证明。

RDD partition key沿固定BindReferences身份机制允许FinishAnalysis留下的旧qualifier，仍核actual ordinal/name/type/metadata/annotations及保守nullable，六个Hash UT构造相应旧qualified keys/真实unqualified input反例，已在首轮实际执行通过。

Hash网络按actual RemotePartitions下载每bucket最终结果，核bytes/SHA、完整storage schema、独立袋oracle、single partition的grp/key/value三列真实强尾顺序；2bucket观察多个实际groups同bucket，8bucket空域按独立oracle及全部Task selected核实，远程只交非空文件（全空保一份schema文件），保3map全覆盖/selected身份/immutable制品。原After SubqueryAlias guard保留，新增After正例仅喂真实Optimizer输出。coalescible资格仍严格FinalAggregate，不顺带开放Window AQE；默认adaptive-on额外场景未新增，单独标未验。

旧generic全局Order反证链已核：可用时physical.cpp先走原Range builder，独立建立RangeRoute/Exchange与PartitionLocal Sort；否则relational建立Complete/Global Sort，由原准备满足Single/Complete资格，不具资格仍明确拒绝。两条路径均先选分布后编码；generic Sort的cut_region在编码前把即时Window整个替换proxy GET，Sort factory收到Order→cutGet，codec不回流重选需求。不能把compile_fragment仅在非空partition_keys时核scope夸成任意自定义factory的全局Order保护。测试边界：现native_partitioned_window保原三场景，另加tuple rank+SQL根全局ORDER默认Range路径，独立HashWindow7Task/RangeSort7Task/完整四键/7桶RangeExchange与真实双Worker严格行序oracle；country固定CN，剩余ties公开行相同，不用std::sort掩盖桶序。该额外回归已在合同补验通过；实际range.keys完整四键，terminal无Offset/GlobalRank消费者时output_keys应为空。

codec负例修为既有native I/O schema诊断；Hash Session沿原显式planner/preparations选项设置bucket数，单改SQLConf不会改变默认200；terminal Range按实际keys核四键，不把后继输出身份当本身排序合同。原coordinator::prepare_remote_results省略零行文件，仅全空结果保一份schema文件；fixture改为独立oracle枚举全部非空bucket，与remote receipt数量/任务集合及逐袋精确比较，同时保全部Task selected/完整Shuffle证明，产品不变。11项未变检查复用首轮同产品证据，不称最后整仓一次全绿。

3d8b6a1f完整19文件独立固定源码审查未发现可操作问题；58b55991/13afc8b3完整回归与字符串修订复审关闭Range预选描述P3，d48f7267完整5文件复审确认三处fixture依据，55783925完整3文件复审确认remote集合未掩盖非空桶遗漏，指出旧空文件描述P3已在本段直接修正。均未自行构建或运行测试，最终报告终态由主线程核对。Hash AQE/coalescing、故障恢复及其余父族/函数/frame不在本次实证范围；PG PARTITION BY由[后继入口](planning-kernel.md#native-pg-hash-ranking-window)独立承接，本RDD批不认证该PG验收，后继真实PG 32正例/23拒绝已独立通过。

修复后的三份精确失败fixture已核无活动open引用，回收Parquet共87995B；保原报告/失败日志/selected统计，清理回执。

Native Result Job B增量为NativeSparkContext增加真实SparkConf(false)/源default ResourceProfile观察（无Spark资源覆盖的native host，源进程首次默认配置仍权威）；cleaner可表达实际absence，未安装Shuffle/driver保护保持。SQLExecutionRDD同时捕获原Context LocalProperties深快照，不在异步执行线程重读ambient属性。入口从actual RDD/dependencies采集readonly Stage provenance及metrics registration Context，不保planningDB；本增量尚待集中构建/运行，完整合同归[调度owner](spark-scheduler.md#native-result-job-handoff)。


全图迁移集中消费者构建的native接缝配套（隔离分支，未重新验证）：原固定scan夹具统一给DataSourceV2Relation::create传当前owner；Gather/Limit断言比较实际native dependency与parent.native_core，继续保规划parent独立身份，不混用Borrow和native shared RDD。Sort forced-spill资格仍消费实际规划RDD；SortAggregate非法LocalLimit夹具经NodeFactory构造，lower结果用optional等待真实成功构造，未伪造默认CompiledQuery。Window仅区分局部规划RDD与输出fragment变量名，Union source去重使用owner内Borrow地址；原断言/SQL字符串与数量保留。补完整Shuffle/BuildSide声明及列collation夹具确切LogicalType，QueryExecution native夹具显式类型消除Trace方法遮蔽，仅更新原adaptive标志而不向含不可赋值资格token的Stored整体赋值。未改产品wire、DAG、依赖、布局或错误权威。当前424项集中构建仍在固定collector 4e8556c99收集其他缺口，本包尚未编译/运行，不据此称网络/Worker/恢复场景通过。


集中注册构建第二轮的Sort/Window夹具补齐（未重验）：Limit/Window明确包含所构造的ShuffleExchangeExec，Sort明确包含ShuffledHashJoinExec并用实际NativeJoinPlanningRDD消费backend返回；不把规划Join降回native shared RDD。Window负向普通partition-spec测试继续构造原生CoalescedPartitionSpec交NativeShuffledRDDPartition，其本身不是规划heap节点；ForeignRankingDefinition资格传确切LogicalType而非枚举。原拒绝文本、分区/行数/端口/恢复断言均保留，未改产品状态或支持域。collector 5706834fb仍在同一424项集中构建收集阶段，本包尚未重验。


r5崩溃栈与夹具寿命补齐（未重验）：query ingress在ranking_window_ingress复制SortOrder区间时SIGBUS，原Window.order_spec按值返回却分两次取begin/end；现保存同一original_orders并复用于四种非法Window拒绝夹具。TakeOrdered SIGSEGV栈在预期SortOrder Borrow读取，原const引用绑定到临时sort_order vector的元素；现保存同一expected_orders用于原方向/NULL/ordinal核对。两处只修夹具容器寿命，原输入、身份和所有断言字符串不变，未放宽图owner或把崩溃视为可接受拒绝。诊断来源为2026-11-25的macOS同名测试ips及正式r5失败记录，下一与Like/ReplaceOperators已定位寿命修正集中验证。

上述ingress/TakeOrdered夹具快照修正在collector b1274c931的四项寿命记录中构建及原完整场景运行通过，包含原非法Window拒绝、实际SortOrder方向/NULL/ordinal及TopK计算/恢复检查；原r5失败证据保留。该报告不关闭CollectLimit/TakeOrdered EP消费者断言或Worker清理崩溃。

<a id="native-general-window-input"></a>
### Window 的真实 child 图交接（同块入口源码接通，未运行）

基线`519d8b97ac678ac4a2b43230cfdbea403a49604b`静态复核：旧“后端仍只准fixed scan、HashWindow Narrow只准format89、尚未改产品代码”结论已失效。已绑定LP的Window可沿真实child进入原准备/RDD/EP/Task；这不表示PG描述入口所有查询块组合已接通，也不表示运行通过。

**已有消费者。** `execution/query_execution.cpp::require_native_rdd_plan`按实际child递归，保ValidateRequirements、函数/frame与直接键资格。`spark_task/native_rdd_planning_bindings.cpp::window_parent_scope`核真实parent/layout/分区，并分别处理实际Sort→Shuffle和已经满足分布的child；`NativeWindowBinding::direct_hash_input`将直接Shuffle路径与继承键域区分。`NativeWindowPlanningRDD::task_inputs`、Region collector与computed cutoff据此保留实际父计算，Final候选仍单独认证。EP的HashWindow Narrow读调用`native_tuple_layout`与`preserves_bucket`证明完整tuple/桶，再核全部发块的唯一/完整覆盖，不能只凭PP标签或相同schema放行。局部Window、排序、NULL、内存/spill仍归DuckDB，未引入新的Stage或Worker数据协议。

**正式入口接续。** `integration/native_read_planning.cpp::NativeReadPlanningApplication::compile`先build描述，再freeze frame/lower keys、Before校验、原Session/QE。此前更早的Builder拒绝无法由上述后端能力补救，本轮按已确认范围接续：

- `native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp::Builder::build_block`保真实非空input，移除仅单叶Join/非聚合限制；同块终端子句已按下节接续；Join、Aggregate、HAVING各自在原有构建阶段完成，Window消费其真实child输出，不从SQL文本重解析。
- `catalyst_query_analytics.cpp::Builder::window`以原scalar/visible域解析窗口键，再要求结果为实际Attribute；`__lemo_native_aggregate`沿已有aggregate_slots_解析，复合grouping沿group_outputs_匹配实际输出ExprId。无对应输出的raw列、越界/伪造槽和未物化计算表达式仍拒绝，不按名字或原始源列回退。
- FROM派生块本来就递归构建并按输出槽重新分配作用域，单输入VALUES也已有入口，均保留。其LocalTable/recipe、空及零列输出消费者继续沿原资格，不据源码外推全部VALUES输入和运行行为。

**本轮已确认实施范围。** 只接已有函数/共同spec/frame/类型资格下的同块Join→Window及Aggregate→HAVING→Window：Builder按真实child输出解析窗口参数、partition/order及聚合结果槽，保raw-input/group/aggregate/window的可见阶段、ExprId和最终投影；窗口键仍须解析成实际child Attribute，任意计算键/新函数/frame不顺带扩展。保留已有Join/聚合/VALUES自身资格，不重做规则、规划或执行后端。要求准备照实际分布运行：已满足Single/Hash时不强加Exchange，不满足时沿原EnsureRequirements；复用既有冻结binding/排序、lineage/桶/完整块覆盖，不以删除校验替代接通。不需要新公共描述、Stage或Worker数据协议。同块终端ORDER/LIMIT归下节独立接续；无FROM、不同spec提取及更多函数不纳入本输入包。

已补断言源码：ingress核同块Join、grouping及aggregate-slot窗口键、真实HAVING Filter位于Aggregate与Window之间，拒绝raw列逃逸、越界槽及非Attribute键；正式compile在默认/可选清理关闭下核六类输入产物；现有双Worker聚合窗口用例追加这六类描述的独立SQL双向EXCEPT ALL袋对照，覆盖重复文件、Join NULL扩展及COUNT HAVING过滤，冻结产物不变。原父域/伪造lineage/缺桶/错端口拒绝继续由既有消费者承担，本轮没有新增其运行证据。仅新增断言源码不代表验证通过，运行仍待授权。跨Worker、取消/FetchFailed/迟到代、GC寿命与性能未由本次静态核查证明。

<a id="pp-window-progress"></a>
#### PP 完善进度：Window 输入组合

每行跟踪一个可独立验收的查询形态。实现列使用「待核、缺实现、缺接线、已接待验、已验收」，并在运行证据列注明实际场景、制品与报告。历史通过记录只适用于其原场景与制品。

| 查询形态 | LP → PP | PP → RDD / Task | Task → DuckDB | 运行证据 | 下一步 |
|---|---|---|---|---|---|
| 固定来源 → 排名 Window | 已接待验：固定来源和直接窗口键 | 已接待验：完整 Single 或 Hash 输入，保留必要排序 | 已接待验：原生排名窗口及输出排序 | 有历史限定通过记录，见[固定来源基线](#native-hash-window-rdd)及 [PG 入口证据](planning-kernel.md#native-pg-hash-ranking-window) | 复用同场景作为新制品的对照 |
| 同块 Join → Window | 已接待验：从 Join 实际输出解析窗口列 | 已接待验：按实际父级分布和排序准备，校验完整读域 | 已接待验：复用原生窗口计算，保留 Join 的可空输出 | 已有正式编译与双 Worker 独立 SQL 袋对照断言，当前无运行结果 | 聚焦验收普通 Join、外连接 NULL 扩展和空输入，检查已满足分布时是否复用 |
| 同块 Aggregate／HAVING → Window | 已接待验：从实际分组输出及聚合槽解析窗口列，HAVING 先于 Window | 已接待验：复用合法 Single／Hash 父域及必要排序 | 已接待验：原生窗口消费聚合后数据 | 已有正式编译与双 Worker 独立 SQL 袋对照断言，当前无运行结果 | 聚焦验收分组与聚合槽、HAVING 过滤及空输入，核结果和完整读域 |

**固定源依据与差异。** 实读Spark4.0.1 commit`29434ea766b0fc3c3bf6eaadb43a8f931133649e`的WindowExecBase.scala、WindowExec.scala、EnsureRequirements.scala的分布已满足分支，以及Analyzer.scala::ExtractWindowExpressions的聚合/非聚合与HAVING路径：先Aggregate、再HAVING Filter、再Window和最终Project，Window不规定child必须scan；实读DataFrameWindowFunctionsSuite相关窗口/聚合片段，未运行上游suite。采用其阶段/作用域与完整分布排序约束，不迁JVM窗口循环；局部计算仍复用固定DuckDB原生构图。本轮已按确认范围修改源码及断言，未编译、未运行测试或runner；完整隔离快照独立静态复审已完成：一处前置validator异常文本断言已修正并复核，未发现剩余可操作问题；新增正向矩阵仅ROW_NUMBER，不能外推更多函数/类型。typed空域、取消恢复、GC寿命及性能仍待后续授权验证，不以本轮六类断言源码关闭父问题全部证据缺口。

<a id="native-window-set-consumers"></a>
#### Window 结果到 DISTINCT／集合操作（断言补强，未运行）

源码基线`b2c2f4cbcf870ad807ee2ee4d0d87f0dbd16a221`。已核实仅分组Partial的实际lineage分派存在，产品源码不需增加HashOutput/PartialGroups分支；本包补Window到DISTINCT/集合操作的断言源码。未编译、测试或runner，完整隔离快照独立静态复审已完成，首轮错误根因结论已撤回，修订后无可操作问题。父项CORE-GENERAL-WINDOW-INPUT继续保留运行验收、取消恢复/GC及性能证据缺口。UNION ALL原生返回型桥见[限定接入](#native-union-return-bridge)；其余集合操作的HUGEINT键域仍受原门禁限制，不据断言存在宣布运行通过或完整类型域贯通。

| 范围检查点 | 本轮交付 | 保留边界 |
|---|---|---|
| 仅分组Partial继承Hash | 核实原共享lineage路由，增加正式入口对实际PartialGroups完整G/lineage的断言 | 不改Partial语义、不新增Exchange或宣称已修新的产品缺陷；实际运行待验收 |
| Window→DISTINCT/集合操作 | 正式入口和独立SQL袋对照断言覆盖COUNT/MAX BIGINT窗口结果、nullable、别名重排、空侧及ALL重数 | 保原类型/比较/Hash/分区与完整块资格，不扩通用Generate |
| 后续类型边界 | 将SUM集合入口缺项与本轮覆盖补强分开 | UNION ALL的既有返回型桥按下节限定接入；HUGEINT作为分组/Join键未开放 |

**已有完整路由。** DISTINCT依固定源变成仅分组Aggregate；UNION ALL已按实际Window producer/layout和每次branch occurrence交接，UNION DISTINCT再消费上述去重；INTERSECT/EXCEPT DISTINCT已有EqualNullSafe semi/anti＋去重，原物化隐藏Join键和EXCEPT限定Filter改写保留；ALL版本已有Union标记、原生COUNT/SUM/min、过滤及ReplicateRows。后者仍由既有DuckDB streaming range实现，使用既有format94，不重写算法或新增执行阶段。

Window实际输出Hash(R)，DISTINCT完整G包含R且捕获的ClusteredDistribution允许子集时，原准备规则可省略Final前Exchange。integration的local Final会沿实际Partial调用`retain_window_input`并选择keyed encoding。encoder进入`compile_native_keyed_chain_lineage`后，Aggregate根（包括仅分组Partial）走名为`FinalAggregate`的共享lineage模式，再调用原`attach_native_aggregate_lineage`；Sort core同样复用该模式。`HashOutput`只用于非Aggregate根，不能由名称推断Partial走HashOutput。即使优先序列化为PartialGroups，后续共享模式仍会附实际分组输出lineage；现有format54/62、native restore与EP的`native_group_layout`保持完整G、实际R及同桶证明。此次不改这条产品链，也不改变Single、真实新Shuffle或Join的exact tuple资格。静态链路成立不证明指定组合已实际执行通过。

**断言依据检查点。** `native_read_planning_test.cpp`按默认/可选清理关闭及Hash→Sort替换、requireAll开关覆盖DISTINCT继承R、非前缀/别名重排、Single、隐藏原路由后的真实新Hash、nullable MAX和运行时空输入。省Exchange分支必须保实际PartialGroups及完整G/lineage；真实新Exchange和Single不合成额外Hash。伪造同型同nullable的分组source字段前先恢复原合格片段，再要求native restore按body拒绝错误lineage。六类集合操作沿真实Window分支，ALL必须到原ReplicateRows消费端，UNION ALL不新增Hash。`native_window_rdd_execution_test.cpp --aggregate`沿已有双Worker夹具增加原始重复文件上的独立SQL、双向EXCEPT ALL袋对照与冻结artifact复用，分别核NULL相等、去重和ALL重数、左右空侧；COUNT/MAX保持BIGINT，未引入SUM输出类型适配。所有内容均仅断言源码，未运行，不把静态review代替网络、取消恢复/GC或性能验收。

**依据与未纳入项。** 实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` Optimizer.scala的Distinct/Intersect/Except/ALL改写、AggUtils.planAggregateWithoutDistinct、partitioning.scala的ClusteredDistribution匹配及SetOperationSuite的Union/ALL改写断言；未审/运行全部上游suite。复用本项目已有DuckDB分组与lineage/restore，不迁JVM计算。另已核对固定DuckDB2.0.0源码归档SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 的bind_setop_node.cpp共同类型机制：普通集合分支仍按PG公开描述对齐；既有原生返回型桥的共同类型绑定已扩至六种集合的[LP 接入](planning-kernel.md#集合操作的-lp-类型对齐)，本节执行资格仍保持原限定域。公开桥和Hash键门禁各有原边界。正文归本owner，不另建backlog。

<a id="native-union-return-bridge"></a>
#### UNION ALL 的原生返回型桥（源码接通，未运行）

基线`e924b6ad7f18955ca0b57349e6b4b74f7117baa6`；用户已确认限定UNION ALL的入口适配。产品和断言源码已写入，未编译、测试或runner，完整隔离快照独立静态复审已完成，未发现可操作问题。实现状态不等于运行资格，CORE-GENERAL-WINDOW-INPUT仍保留运行、取消恢复/GC及性能证据缺口。

| 范围检查点 | 完成条件 | 保留边界 |
|---|---|---|
| 实际两侧共同类型 | Builder先构建两侧LP，按实际HUGEINT与该分支公开DECIMAL(38,0)的既有桥识别受影响位置，复用原生set-type服务 | 不按SUM名称或SQL文字特判；同一位置的其他HUGEINT分支也须有合法公开桥 |
| 普通列与转换位置 | 未受影响位置保PG共同类型；受影响位置两侧使用同一native共同类型/注解及绑定Cast | 不提前插入公开NUMERIC导出桥；原生共同类型本身要求的Cast仍在分支原语义位置，错误正常传播 |
| 完整消费者 | 嵌套UNION ALL、派生Filter/投影及实际Window→Union RDD/PP/Task保持native结果，最外层才导出 | 复用原occurrence/位置/nullable、完整layout和Worker协议，不新增公共描述、Stage、依赖补丁或Shuffle |
| 其他集合 | LP 共同类型接线已扩至六种 kind，见[LP 合同](planning-kernel.md#集合操作的-lp-类型对齐)；本节仍只记录限定 UNION ALL 执行域 | 不开放HUGEINT Hash/排序键域，外层DISTINCT的下游资格独立，原集合规则和原生计数/复制算法不变 |

`Builder.align_set_branch`原单分支流程无法看到另一侧实际类型，内部HUGEINT一律拒绝；现在`build_set`收齐两侧实际输出后，在六种集合 kind 的既有返回桥位置调用`CatalystExpressionCompiler::find_set_operation_type`，转入已有`find_native_set_operation_type`/DuckDB `ForceMaxLogicalType`。普通列依旧按PG所选类型绑定Cast，含同为BIGINT但PG共同描述为DOUBLE的反例。共同类型与注解是构造期局部值，不新增可变类型权威；类型绑定失败不回退到PG公开描述。嵌套/派生字段沿原ExprId与实际类型继承；`align_public_result`沿原最终导出规则处理HUGEINT→DECIMAL(38,0)。若native共同类型本身是DECIMAL，分支所需转换由原Cast binder负责，不把它冒称成导出桥。

**断言依据检查点。** `catalyst_query_test.cpp`新增真实Builder断言：SUM/SUM、SUM/BIGINT及反向、typed NULL、真实DECIMAL混合、嵌套Union、上层Filter/重复投影、普通列PG类型、空侧和Single，检查两侧/Union实际类型、导出/必要Cast的位置与最终schema。坏的HUGEINT公开返回配对保入口拒绝；其他集合kind已补LP结构接线，UNION ALL上方DISTINCT仍受下游资格核验，失败后原连接仍可构建。`native_read_planning_test.cpp`补默认/可选清理关闭下的完整正式入口，检查原Window消费者、公开schema与真实Hash数（夹具关闭Exchange reuse以固定occurrence）；同文件旧SUM终端断言的字段访问同步为当前`StructField.data_type`。现有双Worker夹具补原始重复文件上的独立native UNION ALL SQL与最外层NUMERIC转换，采用双向EXCEPT ALL袋对照及冻结artifact复用。均仅断言源码，未执行；无编译或网络通过声明。

**源码依据与差异。** 固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的按位置/occurrence Union机制与原Analyzer WidenSetOperationTypes保持，局部类型/转换采用固定DuckDB2.0.0。实读校验和为`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`的归档中bind_setop_node.cpp（实际children逐列ForceMax）、plan_setop.cpp（必要Cast投影）及types.cpp（ForceMax/DecimalSizeCheck），并复核已有widen_set_operation_test的类型服务/独立SQL断言源码；未运行它们或全部上游suite。仅桥位置采用原生共同类型，其余PG已定列保原适配；不迁JVM计算、不重新解析业务SQL、不引入另一个planner。


**UNION ALL → 上层 Aggregate／HAVING（配套断言源码，未运行）。** 在`2ec82d2d23821c993c5c9bed68c2fc455f73e0db`上沿实际生产链复核后，未确认新增产品机制缺口，本包只补断言及状态文档，不改产品实现。派生字段保实际ExprId/native类型，`Builder.aggregate`按实际参数绑定原生函数；HAVING在聚合之后使用实际结果槽；`native_rdd_execution`为Aggregate选取真实`aggregate->parent()`及其schema，`native_rdd_planning_compile`的`immediate_aggregate_parent`承接计算后的Union边界，沿原Partial/Final状态资格、PP/RDD/Task交接。Union不继承各分支的Single/Hash证明；即使两侧Window各自Single，合并后的普通分组仍须按原EnsureRequirements准备真实新分布。公开HUGEINT→DECIMAL桥留在最终输出。HUGEINT参数资格不等于键资格：GROUP BY及COUNT(DISTINCT)引入的HUGEINT键继续拒绝，无新增描述、协议、Stage、Shuffle捷径或资格放宽。

| 断言依据检查点 | 原生产入口／观察位置 | 独立预期与保留范围 |
|---|---|---|
| 普通BIGINT键分组／全局SUM、MAX、COUNT(w)、COUNT(*)及HAVING | 真实Builder及`NativeReadPlanningApplication.compile`，实际聚合参数、HAVING槽、输出Cast与Task片段 | 参数保HUGEINT、最终才导出；固定Spark AggUtils保Partial/Final，原生函数/状态由DuckDB绑定恢复 |
| 混合BIGINT、嵌套Union、typed NULL、空侧、全空全局／分组、全NULL、HAVING淘汰、Single Window两侧 | 既有`union_native_bridge_query`组合派生Aggregate；正式入口默认／可选清理关闭 | 不把Union分支Hash/Single提升为Union整体证明；非空正例核实际Hash数，并恢复真实片段逐项对照四个Partial导出／Final合并状态身份（含非空全局），空输入保全局一行与分组零行语义 |
| HUGEINT分组及COUNT(DISTINCT w) | 正式compile拒绝并在同application继续编译合法payload聚合 | 沿现有键门禁拒绝，不把负例转成可执行能力，不给其他集合开放HUGEINT键 |
| 结果袋与冻结制品 | 原双Worker `--aggregate`夹具、原始重复Parquet文件上的独立SQL，双向EXCEPT ALL及encode重比 | 参考SQL独立计算Union和上层聚合，公开CAST仅在最终SELECT；不以编译器LP或实际结果生成expected |

新增`union_aggregate_consumer_query`的11类组合由Builder、正式compile与双Worker断言共同覆盖；Builder单独核原生参数、Union occurrence、分组域、HAVING和公开桥位置，正式compile保原状态消费者与必要Exchange。源码依据实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`AggUtils.planAggregateWithoutDistinct`、`UnionExec`和`SetOperationSuite`相关分组/Union断言；固定DuckDB2.0.0上述归档的`sum.cpp` INT128分支以HUGEINT输入、HUGEINT累加值及HUGEINT结果实现原生SUM。分布机制复用Spark适配，局部求值/状态仍归DuckDB；未审或运行全部上游suite。完整隔离源码快照独立静态复审已完成，状态片段断言补强及每片段独立恢复连接修订已复核，无剩余可操作问题；全部新增断言未编译、未测试、未运行runner，不能据此宣称该组合获得运行资格。原CORE-GENERAL-WINDOW-INPUT的运行、取消恢复/GC及性能证据缺口保持。


**UNION ALL → 上层 Window（配套断言源码，未运行）。** 在`8d9c581baa6c3b0e9de111d54fa4e359c1cd457b`上核对实际消费者后，未确认新的产品机制缺口，本包只补断言与原状态文档。派生输入保实际native类型/ExprId，`Builder.window`按实际child参数绑定原生函数，保普通标量partition/order、既有ROWS/RANGE frame及最终公开桥。`NativeWindowBinding`核真实Sort/Shuffle或已满足要求的完整父域，`task_inputs`、collector和computed cutoff承接实际计算产物，PP/EP继续核完整布局、同桶lineage及完整块覆盖；DuckDB拥有局部Window计算。Union仍为UnknownPartitioning，不能因各分支Hash相同或各自Single而跳过上层所需的Hash/Single准备。没有新公共描述、Worker协议、Stage、产品实现或强加Shuffle；HUGEINT payload不授予Hash/Range键资格，局部排序按原独立资格恢复，不能把一种键门禁外推为所有排序统一拒绝。

| 断言依据检查点 | 生产入口与观察位置 | 独立预期与保留边界 |
|---|---|---|
| 分区／全局SUM、MAX、COUNT(w)、COUNT(*) | Builder实际参数/frame/公开桥；正式compile及恢复后的LogicalWindow参数类型 | 参数保HUGEINT，桥在最终输出；分布排序沿固定Spark WindowExecBase/EnsureRequirements，实际函数与frame由DuckDB恢复 |
| 混合BIGINT、嵌套Union、typed NULL、空侧／全空、全NULL、RANGE peers、两侧Single | 同一Union夹具派生的12类组合，默认／可选清理关闭的正式入口 | 非空且未被常量化的组合核必要Hash数量、实际Window消费者及上层HUGEINT参数；不继承分支完整域证明 |
| RANK/DENSE_RANK、ROW_NUMBER及ROWS前缀COUNT | 原始重复文件上的独立SQL，双向EXCEPT ALL袋对照与冻结制品重比 | RANK保peer语义；ROW_NUMBER组合只公开g、whole MAX和ROW_NUMBER/前缀COUNT，不要求peer内部为不同payload指定固定赋号；MAX保持原生payload仍活跃 |
| HUGEINT分区键及失败后复用 | 正式compile拒绝，再编译合法payload Window | 保既有Hash键门禁；正向partition/order限普通BIGINT域，不给其他集合或Range新增HUGEINT键资格 |

`union_window_consumer_query`和既有Builder、正式compile、双Worker `--aggregate`夹具共同补覆盖；片段恢复使用每片段独立Connection，避免局部source port登记互相污染。实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`WindowExecBase`（AllTuples/ClusteredDistribution及partition+order）、`EnsureRequirements`的已满足／真实Exchange分支和`DataFrameWindowFunctionsSuite`相关聚合窗口断言；固定DuckDB2.0.0上述归档的`physical_window.cpp`原生WindowAggregateExecutor分派与`window_aggregate_function.cpp`入口。保Spark完整域约束，局部计算适配DuckDB，不搬JVM循环；未审或运行全部上游suite。完整不可变Git tree源码快照独立静态复审已完成，frame上下界增量亦已复核，无剩余可操作问题；全部新增内容仅断言源码，未编译、未测试、未运行runner，不构成实际运行资格。原CORE-GENERAL-WINDOW-INPUT的运行、取消恢复/GC和性能证据缺口保持。


**UNION ALL → 上层 SHJ／SMJ（配套断言源码，未运行）。** 基线`ccdf63500088b8d5b6f18aac254f5140d541f04b`沿真实消费者静态核对，未确认新增产品机制缺口，本包只补断言及原状态文档。Union保UnknownPartitioning、独立occurrence及实际native字段，Join通过原EnsureRequirements取得真实Hash父级；collector访问reader实际parent计算，普通Join Task在真实Shuffle cutoff截断，不需要把只接Window的computed-input特殊分支扩成Union白名单。该夹具的 SHJ 核对直接 reader，SMJ 保留实际 local Sort；两侧完整有序键、原生Hash族和普通reducer全域仍受认证。HUGEINT payload沿原native layout/codec恢复，在最终输出才公开转换；普通键、外连接补NULL和候选行对域的residual ON沿原Join lowering，不新增公共描述、Worker协议、Stage、产品实现或DuckDB补丁。

| 断言依据检查点 | 生产入口／观察位置 | 独立预期与保留范围 |
|---|---|---|
| 单侧／双侧Union、混合BIGINT、嵌套及typed NULL | 真实Builder的Join左右输出、Union occurrence、公开Cast；正式compile及native片段恢复 | 独立input ExprId、完整三字段layout、payload保HUGEINT，原始source常规键非空夹具另核Outer NULL extension，不提前应用公开桥 |
| 两侧各自Single、复合键及别名重排 | 原SHJ/SMJ测试选项，必要Hash数、片段格式及完整有序key port/field | Union不能继承分支Single/Hash；重排左侧实际键位置与右侧不同，仍逐项匹配；未知／非法资格不放行 |
| Inner／Left／Right／Full、左右空侧和residual ON | 原双Worker `--aggregate`夹具，原始重复Parquet输入上的独立SQL，双向EXCEPT ALL及冻结制品重比 | 保重复乘数、普通等值NULL、补NULL和ON候选行对语义；正式入口四Join型覆盖profile0/6/7/11，其余profile只Inner，Builder静态断言覆盖全部类型组合 |
| HUGEINT Join键资格及后续编译 | 正式compile可原0A000或沿已有合法非Hash路径；成功时递归核所有region及variant无HashJoin/SMJ资格，再编译合法payload Join | 不要求整query必然失败；不新增或认证Cartesian等替代能力，payload资格不授予Hash键资格；保原门禁，不扩semi/anti、非等值Join或其他集合键域 |

`union_join_consumer_query`的12类组合保留原Union返回桥机制，为复合键保留普通BIGINT k，并为重排侧使用原派生Project。Builder、正式compile及网络夹具均只增加断言源码；默认／可选清理关闭由正式入口原循环承接，网络仅基础profile0增加关闭组合。复用原测试专用SHJ/SMJ选择，关闭Exchange reuse以固定occurrence，不新增产品开关；片段恢复按每片段独立Connection核两侧真实native输入类型、Join型和键位置，不用codec标记代替payload交接证明。所有精确Hash数、格式、键位置与SQL结果均为待运行预期。

源码依据实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的ShuffledJoin.requiredChildDistribution/output、ShuffledHashJoinExec.doExecute及outer matched处理、SortMergeJoinExec required ordering/Full无序、EnsureRequirements和JoinSuite相关SHJ/SMJ NULL/复合键/Full对照片段；固定DuckDB2.0.0上述归档的physical_hash_join.cpp按左右实际类型和projection map保payload的入口，并核本项目join.cpp原生比较Join、ON barrier与输出映射。保Spark完整配对/分布/NULL约束，局部Join/Sort适配DuckDB，不迁JVM执行方式；未审或运行全部上游suite。完整不可变Git tree源码快照独立静态复审已完成，HUGEINT负例资格边界修订已复核，无剩余可操作问题；全部新增断言未编译、未测试、未运行runner，不构成运行资格或基本SQL全部完成声明。原CORE-GENERAL-WINDOW-INPUT的运行、取消恢复/GC及性能证据缺口保持；后续按原基本SQL范围做终态盘点，不以本包结束推导其余产品缺口为零。

<a id="native-window-join-consumers"></a>
#### Window 结果到上层 SHJ/SMJ（源码接通，未运行）

源码起点`20e5cd6eac36bfa217405c1afe1ec3a389f850ab`。本包接通已完成Window/PF/必要local Sort到上层普通SHJ/SMJ的实际输入，未编译、测试或runner，完整隔离源码快照独立静态复审已完成，未发现可操作问题。运行验收、取消恢复/GC及性能证据仍归CORE-GENERAL-WINDOW-INPUT；不从源码接通推导生产或运行资格。

**范围检查点。**

| 本轮子项 | 源码完成条件 | 父问题剩余范围 |
|---|---|---|
| 实际computed Hash父级 | Join完整有序键与真实Hash族/分区相符，Window结果不被旧reader替换 | 正式入口与双Worker执行未运行 |
| 实际Single双方 | 使用原SingleJoinSpec与Complete读域，不合成Hash或额外Shuffle | 空侧、NULL和外连接运行验收开放 |
| 原消费者与拒绝边界 | 保原类型/build-side/非skew、真实新Exchange、精确元组与普通桶身份 | 原semi/anti门禁保留并新增底层computed父级/整段P/F编译断言；跨Worker全组合仍未验收 |

**实际承接。** Builder已有独立派生块/occurrence/ExprId路径，broadcast已有Window输入资格，均未重写。`NativeJoinRDD`原双泛型parent/OneToOne/JoinPartition继续复用。`NativeJoinPlanningRDD`新增的是从冻结actual left/right与输出布局推导的访问方法，没有新增存储字段、公共规划描述、可变路由权威或Worker协议。旧direct-reader分支继续按原reader认证；computed分支只承接Window及其P/F/必要local Sort，保原Join类型、build-side、直接键、native类型与非skew资格。多分区仍要求两侧完整、同序、同Hash族的实际Join元组；不套用Window/Aggregate的路由子集放宽。

collector以实际computed producer为父级，correspondence/task selection在真实child occurrence截断；其完整结果schema和business-to-storage映射送到DuckDB代理，窗口payload、别名与重排不再使用旧reader的列宽或ordinal。旧reader仍消费原Shuffle map output。SMJ代理恢复实际child已准备的本地排序，原DuckDB Join lowering继续保ON候选对域、输出排序及outer/semi/anti规则；Full输出仍不宣称Hash/order。实际只有一分区的双方使用现有SingleJoinNode与Complete输入，其他情形使用现有JoinSpec精确键和CoPartitioned输入。Task沿实际分区建Narrow或原Shuffle端口，不增加Stage类型或物化边界；源需要真实新Exchange时照常消费它。

EP复用原`native_tuple_layout`沿Worker可重证output_lineage追完整真实Hash元组及桶身份；既有ordered SMJ格式65/72/76/77/92/93与composite SHJ格式60可承接精确证明成功的Narrow。ordered codec仍重证双侧Sort、完整成对键和类型；未知格式、错序/缺键、错桶、不完整读域不能凭元数据通过。Worker字段/格式与DuckDB依赖均未改，无另一个planner或业务SQL重解析后备。

**断言依据检查点。** `native_read_planning_test.cpp`正式入口按原测试专用算法选项选SHJ/SMJ，覆盖左右/双侧Window、完整Single、复合键、真实新Exchange、别名重排、SUM payload、运行时空侧、残余ON和Inner/Left/Right/Full；默认/可选清理关闭沿原循环。兼容Hash不得新增Shuffle，Single不得合成Hash，复合路由逆序即使仍满足Window同域也须被Join exact校验拒绝。`native_window_rdd_execution_test.cpp --aggregate`现有双Worker夹具补对应独立原始文件SQL的EXCEPT ALL双向袋对照，包含重复文件、NULL和补NULL语义及冻结artifact复用。`native_join_rdd_test.cpp`另补原LeftSemi/LeftAnti的SHJ/SMJ实际Window父级、只保左输出、整段P/F之下的Join child cutoff与错误脱离clone的cut拒绝断言。整段默认编译也从实际correspondence取得同一Join child资格，不要求Join必须是编译根。这些仅是断言源码，全部未运行；semi/anti跨Worker、跨GC/取消/恢复和错误端口/缺块的完整组合仍需运行证据，不宣称已验收。

**实际源依据与差异。** 实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` ShuffledJoin.requiredChildDistribution/outputPartitioning/output、ShuffledHashJoinExec.doExecute、SortMergeJoinExec.doExecute、EnsureRequirements已满足/配对分支及JoinSuite算法/类型片段；未审全部上游测试。采用实际父RDD配对与原分布/类型/终止约束，局部Join/Sort继续由当前DuckDB原生lowering执行，不迁JVM执行方式；未新增DuckDB实现或核查全部内核恢复测试。正文归本owner及CORE-GENERAL-WINDOW-INPUT，不另建backlog。

<a id="native-window-aggregate-consumers"></a>
#### Window 结果到上层 Aggregate/HAVING

源码起点`6c3ce9d3c05e30f68f480878bf7f3c737cc2fa25`；本轮已获授权同时处理路由子集与Single grouped Complete。本包源码与断言已接入，未编译、未运行测试或runner，完整隔离快照独立静态复审已完成，未发现可操作问题；不代表运行验收。原CORE-GENERAL-WINDOW-INPUT仍保留运行、取消恢复/GC及性能证据缺口。

**范围检查点。** 派生查询入口已有：内块Window输出按真实Attribute/ExprId给外块，外层Aggregate/HAVING按自己的visible域绑定；内部保native类型，最外公开输出才沿原HUGEINT→DECIMAL桥。完整同域Hash、Single的普通Partial/Final及真实新Shuffle已有消费者，不重做Builder、HAVING算法或聚合内核，也不开放同一查询层的嵌套Window聚合。真实缺口是：源允许R⊆G省Shuffle时，local Final/Complete及inherits_group_hash仍强求完整同序元组；真实Single进入grouped Complete时，integration合成Hash(G)，与Single物理事实不符。

| 本轮子项 | 源码完成条件 | 尚未完成的证据 |
|---|---|---|
| 路由子集 | actual父域、状态Partial/Final/排序Complete、PP与native lineage/EP消费同一真实R，完整G及状态签名不改 | 未运行正式入口或跨Worker |
| Single grouped Complete | 实际Single与完整读域保留，非空G不再要求伪Hash；源替换规则关闭仍保Partial/Final | 未运行空输入、NULL及原排序物化 |
| 配套边界 | HAVING只读聚合输出；别名/原槽/公开类型桥保持；未知来源、state作为路由、错桶/不完整读域拒绝 | 断言源码与静态复审不代替运行、恢复/GC或性能 |

**Master描述与消费者。** `AggregateSpec.groups`始终是完整有序G；新增可选`routing_keys`仅记录实际输入Hash的R。与Window的旧prefix约定不同，Aggregate缺省仍表示完整groups，原重复单键兼容分支保留；不从缺省字段猜子集。显式R非空、每项为G中同一producer/ordinal/ValueId，check_hash核原类型/比较/ABI/桶，保顺序及重复；无hash不得携R。新事实进入参数校验与冻结计算等价性。Partial仍是状态更新，不因此冒充Final scalar；state不能充当路由键。

冻结NativeAggregatePhaseBinding沿原actual request/input_layout推导真实group_hash_partitioning，支持已有PartitioningCollection候选，未新增可变路由权威。普通group merge共享helper、local Final的实际Partial状态/分区身份、真实Shuffle reader、Complete均按R属于G认证；原ValidateRequirements继续先核捕获的query分布要求。requireAll=true时仍消费原源规则准备的真实Exchange，不改配置、不强加Shuffle。源允许的排序替换/规则关闭分支保持，状态函数/定义/布局/原FILTER与原排序恢复不变。

PP完整输入要求使用R+实际Hash(R)，输出只保真正可见R；Partial的Any输入要求保留，只透传已认证真实分布。grouped Complete可选真实Single（hash为空、buckets=1、Complete域），不声明Hash(G)。integration由真实父分区及Hash表达式/布局构造R，不用G重新计算路由。Master Complete codec请求仍用全G；Worker现有HashAggregate多键合同及Single完整读域足够，无新增Worker字段、格式版本、Stage类型或DuckDB补丁。

EP将已有Window colocation内部helper复用于受资格的聚合分组输入；Join原exact helper不变。formats54/56/62沿完整分组或已认证group output_lineage追真实R，保所有实际输入同桶、preserves_bucket及唯一/完整块覆盖；Partial的所有state身份与Final配对另由原绑定核验。普通HashAggregate可直接证明完整G由真实R同域，只有证明成功的Narrow才取得消费资格；多键Partial仍保现有composite lineage能力。native恢复继续从真实体复算分组/lineage并严格核合同，没有metadata覆盖native body或另一个planner后备。

**断言依据检查点（全部仅源码）。**

| 触发 / 正式位置 | 预期与独立依据 |
|---|---|
| Window保Hash(grp)，外GROUP BY grp,key或key,grp | requireAll=false保已有一层Hash；true由EnsureRequirements增加完整G的真实Hash；依据固定partitioning.satisfies0/BaseAggregateExec |
| global Window输出Single，外分组有序 | ReplaceHashWithSortAgg启用且满足原排序时有Complete、无Partial；关闭保Partial/Final；两者不制造Hash Shuffle。依据AggUtils与替换规则及上游suite |
| 外分组key与原路由grp无关 | 必须有新的真实Hash(key)，不能用相同分区数或父元数据冒充 |
| Master显式非前缀R、Single Complete | physical断言核G原序/真实Hash(R)、冻结不同路由不等价、空/错域/错Value/无Hash路由拒绝及Single拒绝多桶 |
| 正式Window→上层Aggregate→HAVING | 九类输入×替换开关×requireAll：NULL/重复、HAVING空结果、隐藏分组键、空输入global COUNT、global aggregate和SUM payload最外公开桥；独立DuckDB SQL双向EXCEPT ALL核袋，保冻结artifact不变 |

完整隔离快照独立复审覆盖实现、现有消费者、全部断言源码和本轮owner/覆盖账；隐藏G及空输入增量已复核，未发现可操作问题，不将静态结论写成执行通过。空输入场景允许优化器合法消去Window，不能据此称已经运行Window内核。测试的替换开关同时配置实际NativeReadSession preparation选项，不能只设SQLConf便宣称已触发legacy native准备。新正向入口矩阵以BIGINT排序/分组及已有聚合为主，SUM的HUGEINT只作已有payload/聚合参数，不开放HUGEINT分组/排序或更多窗口函数/frame。本轮不含DISTINCT家族的新专项资格、Python、JSON/CSV、Rand门禁变化、宽类型或恢复机制扩展；共享group merge helper按同一完整组域约束配套修改，未据此宣称专项运行通过。

关闭状态聚合时，执行图接受通过输入分布验证的 Hash 或 Sort Complete。无分组键的 Hash Complete 拒绝由需求准备直接插入的多分区原始行 Gather，沿 Project 和 Filter 核对该输入。运行时为空的数据仍按实际规划分区判定。

**上游依据及差异。** 固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实读AggUtils.planAggregateWithoutDistinct的Partial→Final及buffer identity，BaseAggregateExec.requiredChildDistribution/inputAttributes，HashPartitioningLike.satisfies0、EnsureRequirements已满足分支，ReplaceHashWithSortAgg的两种替换及其Suite开关断言；WindowExecBase与DataFrameWindowFunctionsSuite相关作用域片段。保规则条件、源配置/顺序、Partial/Final/Complete职责及完整域；不迁JVM循环。DuckDB2.0.0的原窗口/聚合绑定与state export/combine、现有任务内核/恢复继续承担局部计算，本轮未改DuckDB内核，也未重读其全部内核测试或宣称全部上游机制验收完成。

<a id="native-window-spec-grouping"></a>
#### 同块不同 Window 规格分组

源码起点为`4ee2e9f5399c33fd4fc32a65a2bde73db297a09f`；用户已确认Master侧可选routing_keys扩展。源码接入与运行验收分别登记：本包尚未编译、测试或运行runner；完整隔离快照独立静态复审已完成，未发现剩余可操作问题；复审不代表运行通过。正式路径仍是NativeReadPlanningApplication::compile→Builder→Before→原Session/QE→RDD/EP/Task，不以其他planner或重新解析SQL作为后备。

**入口与槽身份。** `catalyst_query_analytics.cpp::Builder::window`按有序PARTITION、完整ORDER（方向/NULL）和WindowFunctionType稳定分组，保首次规格及组内调用顺序。所有参数、键都只在原child可见域绑定，Alias/window_slots_按原描述顺序一次分配；A1/B1/A2可物理层叠为A1/A2→B1，最终Project恢复原child及原槽序，重复公开引用仍保不同Alias身份。同块Window结果不能用作另一个Window的参数或键。原直接键、六种普通聚合及三种ranking的函数/类型资格保持，未扩Python、Rand、GROUPS/EXCLUDE/偏移frame或计算键。

普通参数复用ExtractWindowExpressions机制：foldable原样保留、命名参数复用实际属性；其余普通表达式以canonicalized身份在共同child Project提取一次，所有组消费同一真实槽，最后移除隐藏参数。仅有一组且无隐藏参数时不额外加入恢复Project。frame不进入规格分组键：同组异质已准入frame交原mandatory `prepare_native_window_frames`拆实际WindowExec，单Task共同frame校验仍保留；不挪用首函数frame。

**规划事实与协议。**

| 事实 | 所有者与约束 |
|---|---|
| 完整逻辑键G | actual Window partition_spec、`WindowSpec.partition_keys`及原生Window体，保原顺序和重复 |
| 真实路由R | Master侧可选`WindowSpec.routing_keys`，来自真实父级NativeHashShuffleBinding；每项须对应G的同输入/同ValueId/同类型与比较事实，不去重或改写Hash |
| Hash与桶 | 原`hash/buckets`描述实际Hash(R)，不冒充Hash(G)；actual/input_layout/hash_binding是冻结事实，未增运行状态权威 |
| Worker合同 | 原`NativeTaskFragment.partitioning.keys`仍是完整G，恢复时从真实DuckDB Window复算并严格匹配；没有新Worker字段、格式版本或Stage类型 |

routing_keys缺省时保旧hash宽度前缀语义，不推断任意子集；显式R非空且属于G，hash为空时不得携R。冻结节点等价性、参数校验及物理输入要求均消费新字段。单分区普通完整输入无需合成Hash witness；其G仍完整传入native qualification。真实Sort→Hash Shuffle沿原direct_hash_input边界；继承Window/Join/聚合分布保持实际即时computed cutoff。

**分布与完整消费。** 保源EnsureRequirements的实际query配置：`requireAllClusterKeys=false`时Hash(A)可满足Clustered(A,B)/(B,A)，true时消费源规则实际准备的完整Hash，不改默认配置、不强加Shuffle。binding按捕获配置核实际R⊆G或精确元组，并重核真实属性身份。物理要求以R和真实Hash ABI/桶认证，输出只透传真实Hash(R)。新显式路由域的native body及Master factory codec request用完整G；composite-window资格由G宽度决定，即使R只有一项也不降为单键体。global→grouped Single非空G由RDD compiler按冻结actual/layout严格核真实native完整元组，完整读域仍由EP证明。

EP仅新增Window专属colocation证明，Join等原exact tuple helper不放宽。直接Hash叶子读取真实有序R，要求每项存在于映射G，再交原exact tuple核验。Narrow沿Worker可重证的output_lineage按真实source port映射可追踪G，完整R须从一个真实来源追到叶端；额外G无需路由lineage，但不能拿它补缺失R。每个实际读输入保持同桶域，preserves_bucket及原emitted/read_blocks唯一/完整覆盖继续检查。未知来源、错桶/端口、缺路由拒绝；Single仍须完整输入。format89候选继续原单键完整Hash身份投影证明，不泛化候选截断资格。Worker fragment_partition/fragment_restore与lineage重算未放松。

**范围及断言依据检查点。**

| 触发与生产入口 | 源码断言与独立预期依据 |
|---|---|
| Builder A/B/A，不同键序/重复/全局/ORDER方向；原slot重复投影 | ingress核稳定两层及原Alias/ExprId，Before/Analyzer校验；固定ExtractWindowExpressions LinkedHashMap/foldLeft |
| 相同规格不同既有frame，非前缀R=(grp)、G=(key,grp) | 正式compile覆盖frame preparation及requireAll true/false、CollapseWindow/TransposeWindow默认/关闭；最小规格普通路径分别应有2/1个真实Hash Exchange，依据源partitioning.satisfies0/EnsureRequirements |
| Master WindowSpec显式路由及冻结替换 | physical断言保完整G、实际Hash(R)，拒绝空/错域/错属性/无Hash路由及缺省猜非前缀；不改变其他算子证明 |
| 正式Application→跨Worker Task | 在原aggregate窗口网络夹具追加五类规格×query配置矩阵，用原始含NULL/重复文件的独立DuckDB SQL EXCEPT ALL双向袋对照，核原输出槽序、混合frame、参数提取和不可变计划 |

这些为断言源码，全部未编译/运行；既有负例中的不同规格/混合frame拒绝已按新范围替换，直接键、非法scope/slot及未准入frame拒绝保留。未取得本包真实PG、运行恢复/取消/GC、全部类型或性能证据，父问题仍开放。完整隔离快照独立复审已覆盖实现、消费者、断言及相关owner；legacy请求兼容修正与路由负例前置合同修订已复核，未发现剩余可操作问题，不将静态复审或有断言源码等同于运行通过。

**实际源依据与差异。** 实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` Analyzer.scala::ExtractWindowExpressions（输入提取、LinkedHashMap规格分组/foldLeft/Project）、WindowExecBase/WindowExec、EnsureRequirements已满足分布分支、partitioning.scala的requireAllClusterKeys分支；DataFrameWindowFunctionsSuite的multipleWindows/SPARK-42525相邻窗口片段。局部计算继续复用固定DuckDB2.0.0的bind_window_expression、physical_window及window_aggregate_function，未迁JVM循环或新增DuckDB补丁；上游suite未运行，也未核完全部上游窗口测试。入口仍只接原已认证表达式域。

<a id="native-window-terminal-clauses"></a>
#### Window 后同块 ORDER BY／LIMIT／OFFSET（源码接通，未运行）

基线`d7e96db420023fac8edcd41588324d8e8b787893`静态核查确认：Builder::build_block仍在含Window时拒绝同块order/has_slice/limit/offset，故正式入口尚未到达已有terminal处理；这不是缺少Sort、TopK或Collect算子。本轮已按确认范围撤下该终端门禁，保真实非空input及全部既有relational/function/frame资格；未编译/测试。

已有`catalyst_query_blocks.cpp::Builder::terminal`以Window最终Project的child输出解析表达式：选中表达式匹配真实Alias定义并重用Project输出，缺失直接属性沿ResolveReferencesInSort::apply_bound补齐，隐藏计算键沿既有受限资格物化，末尾Project恢复公开schema。Window/aggregate marker均按已有visible ExprId解析，不以输出名称挑键。随后依次构造全局Sort、Offset、Limit；INTEGER边界及limit+offset溢出校验已有。`SpecialLimits`保留源匹配优先级及TopK阈值，已有TakeOrdered绑定把Candidate限制与Final offset/最终投影分开；Sort/Limit/Collect后端、Region cutoff及EP/Task均消费实际Window输出。Window自身partition/order仅保证局部域，不能直接替代显式全局ORDER。

**已确认实施范围。** 只撤下Window块的终端order/slice前置限制，复用上述terminal、源SpecialLimits及原消费者，按实际ExprId/完整layout认证选中/隐藏窗口结果槽及既有直接排序键；不放宽函数/frame、WITH TIES、DISTINCT ordering或未认证计算键。保同块Join/聚合/HAVING的原阶段；offset只在Final应用，Candidate保留limit+offset候选，LIMIT 0走原空路径，阈值之外保普通Sort/Collect路径。不强制TopK，不新增Stage、公共描述、Worker数据协议或二次SQL规划。若实施时实际消费者仍有可达接缝，须连同绑定/输入/输出资格修完整机制，不只删除guard。

已补八类断言源码：正式入口Window结果作为选中或隐藏order key、别名重命名/重复引用及隐藏列不泄露；升降序/NULL、LIMIT 0、OFFSET-only/超尾、INTEGER上界与加和越界、阈值内外及可选优化关闭；实际Window cutoff、完整布局、Candidate/Final范围及普通Sort/Collect交接。行序验证需独立SQL参考并给唯一tie-breaker；没有ORDER BY时只核基数/合法行袋，不把任意排名分片顺序写成固定SQL顺序。双Worker、取消/恢复/生命周期与性能仍需后续授权运行取证。

**配套断言同步。** `native_planning/tests/catalyst_query_test.cpp::partitioned_ranking_window_ingress`两条非Attribute分区键负例此前匹配旧`PARTITION BY requires an actual direct input attribute`；前轮统一后的Builder::window现抛`Window key requires an actual child output attribute`。`rejects`按异常substring匹配，故该基线两条负例会失败（静态证明、未运行）。本包已同步到实际拒绝层，并把旧的同块终端拒绝断言改为正向作用域/Sort/隐藏列断言，不改产品资格或弱化非法输入拒绝；此项不是终端分页的运行失败证据。

实读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的AstBuilder.scala::withQueryResultClauses（Sort/Offset/Limit顺序）、SparkStrategies.scala::SpecialLimits（组合优先、limit+offset与TopK阈值）及limit.scala::CollectLimitExec（真实child、局部候选、Single收集及最终skip）。沿用成熟分布式阶段与正确性约束，Task局部排序/切片仍归DuckDB；未运行上游suite，未据本轮静态核查声明默认入口或运行通过。

本轮实现只复用已有terminal与实际消费者；新增ingress断言保窗口及Sort键visible身份、隐藏列恢复、越界槽/INTEGER边界拒绝；正式compile默认及关闭可选清理两组核八类产物，分区TopK核Local `limit=4/offset=0` 与Global `limit=3/offset=1`，阈值回退核没有TopK。双Worker断言源码用独立SQL验证有序结果位置，未指定ORDER的两个分页只核基数与原行袋成员；正向参数以BIGINT/ROW_NUMBER为主，追加SUM payload公开bridge，AQE关闭，隐藏键仅覆盖已有直接窗口结果槽，不外推任意计算键或类型。新增断言全部未编译/未运行，完整隔离快照独立静态复审已完成，未发现剩余可操作问题；取消/恢复/GC与性能证据仍开放。

SUM配套入口修复：scalar_value已按aggregate_window_slots_认证聚合窗口槽，但外层scalar此前又将原生HUGEINT结果与PG暂定DECIMAL直接比较，在最终公开bridge前拒绝。本包令已认证的聚合Window marker与普通Aggregate marker同样复用真实类型；仍由原visible/ExprId与marker签名校验认证，ranking marker的严格类型检查保留，不提前强转计算结果。补四种已认证BIGINT选中/隐藏排序键搭配SUM payload、PushProjectionThroughLimit默认/排除的正式compile断言，以及排除该规则的独立SQL网络袋对照源码。SUM的HUGEINT不作为排序键；原TopK非codec scalar类型门禁、ordered-local完整映射及所有阶段校验均保留，没有扩展排序前缀或类型域。此为终端合法SUM结果路径的必要配套，不据此开放任意窗口表达式类型推断。

### 全图迁移直接计算封装的固定源资格

r5 CollectLimit/TakeOrdered 实际执行失败已定位 `seal_for_execution`：单输入且非 ShuffledRDD 不能证明固定源，Collect/TopK 的 Candidate/Final 明确消费实际父计算输出，source_rdd() 按合同拒绝。现按真实 boundary_rdd 的 NativeDataSourcePlanningRDD 身份认定直接文件输入，保原分区数量/对象身份校验；其他计算边界仍发布已有拒绝直接 Shuffle IO 的 native capsule 域，由原 Worker EP/内部 Shuffle 执行，不扫回文件源、不增加阶段或状态权威。重新核读固定 Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e limit.scala 的 CollectLimitExec.doExecute 与 TakeOrderedAndProjectExec 的实际 childRDD/局部候选/Single Shuffle/最终投影结构；JVM suite 未执行，本轮未重读其专属 suite，沿用原 owner 的测试映射。原真实网络 SQL/排序/offset/重放检查保持，修正待集中验证。

旧 physical_layout_contract 的容量诊断夹具仍按 1000000 entries/101 个节点构造越界，而现 `plan/capacity.hpp` 为 4000000，故原输入实际未越界。夹具现用实际容量常量构造 crossing_node（当前401），保每节点10000分区、低于阈值正例、首次越界拒绝、累计前后值/跨越节点/top贡献者全部原断言与消息；没有修改生产容量或校验。此独立配套包未构建/运行，待后续集中验证。

原夹具假设source_parts==1时为计算阶段额外编译文件源capsule，与该阶段既有 computed-output/Worker-only direct契约冲突；现收紧为 export 不增加任何直接文件源编译，保原断言字符串、调用数和全部后续真实Worker SQL/排序/offset/重放检查。修订待同两项补验，相邻五项产品制品无变化可复用，不额外重跑。 Collect/TopK 两项越过原source_rdd拒绝，停在 export compilation count 夹具，尚未关闭。

原真实Worker SQL/offset/排序/输出与重放场景通过，容量夹具实际覆盖400万阈值与401节点首次越界诊断；原七项中的五项相邻执行按未变产品制品复用。关闭这三项已定位触发，不宣称不同快照拼成全424通过；整图生产默认装配、最终集成与审查状态仍开放，未新增独立审查。

### 全图迁移旧拒绝夹具的合同对齐

r5 native_shuffle_host 的 unsupported_without_host 仍要求 cleaner() 抛错，但既有 NativeSparkContext::cleaner 为metadata-only host返回真实缺失值；native_spark_context 原测试已有相同空值合同。现明确 check 空cleaner，其余ID/注册/环境/driver/push拒绝不变。r5 spark_aggregate_exec 仍匹配 SortAggregate 接入前的“complete DuckDB Task backend”，现 do_execute 已调用实际 backend->sort_aggregate，缺backend在统一SparkPlan::rdd_backend处拒绝；夹具保真实execute调用和拒绝检查，匹配该确切错误。两项仅改夹具，不改生产实现/可用能力，不借此宣称完整环境或聚合执行通过；尚未集中重验。

metadata host/aggregate拒绝夹具对齐已在 collector f4465f6fd 的三项记录中构建及运行通过（native_shuffle_host 0.56s、spark_aggregate_exec 0.94s）；同报告远程诊断失败及后续补验归Worker owner，不合并成该报告全绿。仅关闭两项旧预期，不外推为新增生产能力，未新增独立审查。

全图r5 native_physical_distribution_contract 在 ordered_local_contract 准备阶段插入分区内 Sort 后，协议-only mock encoder 仍固定 format2；生产 physical_fragment 的 local-role guard 因 expected_local=1/format2 拒绝。夹具现仅对实际选中的 PartitionLocal Sort（无Range角色）标注已有format39；原RowLocal单输入、端口与schema合同保留，未关闭生产guard、不执行伪payload、不据此称原生排序已验证。原有完整排序/隐藏key/输入域/多余Sort拒绝断言保留；此包未重验，拟集中核三组physical contract共用mock消费者。

仅关闭协议mock的local Sort角色缺口；生产codec/执行与Shuffle权威未改，不由不执行的payload推出真实Task排序能力，未新增独立审查。

剩余 Join choice audit 原复用断言未满足：固定三层explicit Shuffle决定已保留，但 estimates/decisions不能定位布局丢失边。原audit新增 layouts.tsv，逐case记录prepared节点/输入producer/输出port、实际partitioning/buckets/ValueId+ordinal键，并在原断言前flush；不改选择、分区或原reused_inputs>=2/网络结果断言。此为原owner问题的聚焦证据补强，未运行、未证明产品根因，不建立第二台账。

Join布局取证首轮 `20261125-planning-join-layout-evidence-r1` 在新增TSV输出编译失败、零测试执行：partitioning.partitions为optional，现显式输出值或unknown，不改变实际计划。属于本次取证夹具源码错误，非依赖环境故障；原失败报告保留，待同场景重验。

collector 5bdd3bcde 的Join布局取证r2构建成功、原复用断言仍失败。`runs/join-choice-audit/23252-2262665740642166/layouts.tsv` 实证三桶Hash Join6→Project7、Join9→Project10丢失Hash，后继Exchange分别使用新ValueId7/10；因此先核Project是否为键表示变换，不能改Exchange准入或放宽复用断言。原audit补同一session copy_logical_plan的完整原生树到logical-plans.txt（不执行新计划），以补所缺表达式证据；新证据输出尚未运行。原native错误/布局资格与state authority不变。

Join取证r3的 `runs/join-choice-audit/23462-2262754286564458/logical-plans.txt` 确认小范围键经BIGINT→INTEGER→BIGINT及SMALLINT类型缩减；布局丢失处为真实值表示变换，不是直接列投影。重读固定DuckDB compressed_materialization.cpp:235–248,289–310，统计range决定offset width，min/max决定value-preserving cast；不能把跨类型Hash当相同Hash。原“相同键表示复用”审计现用注入式BIGINT键 i*4294967297，连1024行子域也超过32位，保原所有行数、查询等值关系、footer阈值正负例、oracle1024行及>=2布局复用断言；报告记录key_stride，原历史耗时不与新输入作收益比较。生产血缘/Hash资格及优化器开关未改，修正待原完整审计验证；不因此声称跨类型Hash复用支持。

原证据目录 `runs/join-choice-audit/23645-2262863863819750` 的layouts显示Shuffle模式Join7直接消费Join5、Join10直接消费Join7（三桶BIGINT同ValueId）；实际footer/rows-only阈值对照、>=2复用断言与Auto一处Broadcast条件均通过。measurements共8次真实双Worker执行，2次预热+每模式3次观测，全部1024行且matched=1，零fetch_failed/failed；只属单机loopback诊断，不比较历史不同键域耗时。首轮新增输出编译失败、r2/r3取证仍失败报告均保留；生产Hash资格/布局保护未改，未运行JVM suite或新增独立审查。

<a id="native-partition-input-pipeline"></a>
## LocalTable / Range 上方的分片 P/F evaluator

ProjectExec、FilterExec 沿原 typed backend 创建真实 NativeNarrowRDD，每层保留同一个父 RDD 的 Partition 对象、索引及 OneToOneDependency。分片数量由输入叶子决定；Filter 即使删除全部行也不会把真实分片或 Task 删除。整体零分片输入不执行 evaluator，不发布 Worker 数据文件；现有可选优化合法地改写为空叶子，与保留实际 P/F 计划时的分片语义分别对待。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicPhysicalOperators.scala:93–103、274–287，ProjectEvaluatorFactory.scala:24–38、FilterEvaluatorFactory.scala:25–45，MapPartitionsWithEvaluatorRDD.scala:24–35、MapPartitionsRDD.scala:39–52，RDD.scala:882–890、929–932，及 RDDSuite 的 mapPartitions/index 按片求值断言。采用父分片复用、每片 evaluator、split.index 及窄依赖约束；PP 的分布、顺序、字段身份和 Filter nullability 沿原 Spark 节点推导，不按数据行数重造分片。

原生适配将同一个 Task 的 P/F 链交 DuckDB LogicalProjection/LogicalFilter，与输入合成一个原生 pipeline。LocalTable 先按真实分片选择 ColumnDataCollection 批次，Range 先绑定本片边界，再在 DuckDB 内求值 P/F；不在 C++ 实现逐行表达式、谓词或 UnsafeRow evaluator，不新增 Stage、外部文件、Shuffle 或通用行 serde。属性投影、别名、NULL 与重复行沿现有原生表达式和 row-domain 证明；最终结果仍沿原结果/schema 合同，不开放新的输出协议或超出现有表达式资格的函数家族。

多片 P/F 使用 [format70/71、Task87](protocols/task.md#partition-input-evaluator)，共享叶子定义并沿现有分片字段绑定。native restore 只允许单输入 Project/Filter 链落在原受证集合或有序 Range 输入上，禁止以 Aggregate、Limit、Join 或新增 Sort 混入。旧 format68/69 的纯叶子证明保持严格。单片沿现有 Single 原生能力，零分片沿既有空域。原生描述对 P/F 使用 source-free pipeline 封套和真实 source_partitions，不把过滤后未知输出行数写成 Values 模板行数。

本节 P/F 首批增量未覆盖非空输入的聚合及相邻消费族；后续 LIMIT、片内/全局 Sort 和来源 Exchange 各按下方合同，Union/Coalesce 的当前准入见[基础组合](#native-basic-composition)，不能再将首批来源限制作为当前组合门禁。既有空 LocalTable 的零域支持、完整原生快照与 Range signed ordinal 的既有差异及容量限制仍保留。

本轮未编译、未运行测试。已扩展 native_local_table_rdd、native_range_rdd 的逐片直接执行/重试源码，及对应 Session/Worker 测试的别名、NULL、false Filter、多片/空片、零域、规划 owner 释放后重放；task_protocol 覆盖缓存、快照、Remote、结果端口及旧 Worker 拒绝。上述是测试源码覆盖范围，不是运行通过声明。

<a id="native-partition-input-limit"></a>
### LocalTable/Range 的 LIMIT 链路

LocalTable/Range 经实际 P/F 后可接 LocalLimit，保留父 Partition 对象、分片数和 OneToOneDependency，各片仅执行自己的 `take(limit)`。CollectLimit 保留 Spark 的三分支：零父分片或 limit=0 返回一个真实空分片；单片直接完成最终切片；多片在 limit>0 时先各取最多 limit 行，经既有 ConstantPartitioner/Single Shuffle 后统一处理 offset 和 limit。只有 offset 时不做局部截取。`limit` 含 offset 上界，最终输出数量为 `max(0, min(inputRows, limit)-offset)`；无上界时为 `max(0,inputRows-offset)`。过滤后无行仍保留源的真实分片，不据此省掉 Task。

源码依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala`：`BaseLimitExec.doExecute`、`LocalLimitExec`、`CollectLimitExec.doExecute`；已读 `sql/core/src/test/scala/org/apache/spark/sql/execution/PlannerSuite.scala` 的 terminal CollectLimit 与 limit/offset 场景。采用 RDD 执行路径的窄依赖、候选、Single Shuffle 和最终切片语义。未迁移 `executeCollect/executeTake` 的 Driver 分批探测优化，未运行 JVM suite。

原生适配把源分片选择、P/F、LocalLimit 或 Collect Candidate 合入同一 DuckDB pipeline，单片 Collect Final 也直接合入；只有真实 Shuffle 产生物化边界。多片新增 [format74/75、Task89](protocols/task.md#partition-input-limit-evaluator)，复用已有 source recipe 和 Task 分片索引；Worker 先选本片，再执行原有逻辑算子顺序。新证明仅允许 P/F 和常量、无 offset 的局部 LogicalLimit 落到原受证叶子，允许嵌套局部截取；offset 留给已有 Single Final。单片采用既有完整 Single 能力，零域沿既有空域。未增加 Stage 类型、Protobuf 字段、C++ 逐行运算或通用 serde。Spark UnsafeRow/迭代器由 DuckDB 原生列批次/LogicalLimit 适配；LocalTable 全量共享快照、Range ordinal 容量和现有分片数限制仍保留。

实现配套的测试源码包括 LocalTable/Range 逐片 LocalLimit 0/正值/重试、旧 P/F 格式拒绝 Limit、Task89 缓存/快照/Remote/结果包装/降级拒绝，以及 Range Session/双 Worker 的单片、多片、空片、过滤全空、Collect offset/offset-only、零输入与重放。多片 Collect 无 ORDER BY，断言数量、成员与唯一性，不要求不受保证的全局前缀顺序。本次按用户要求未编译、未运行任何测试；这些场景尚无运行验证证据。 LocalTable 分片载荷的集合能力冲突已按[原生集合合同](#native-local-table-rdd)完成代码修复，仍未编译或复测，不据此宣称 LocalTable 分片链运行验收通过。

<a id="native-partition-global-limit"></a>
### 分片来源的非终端 GlobalLimit

LocalTable/Range 的实际 P/F/LocalLimit 链可通过既有 SinglePartition Exchange 接入 GlobalLimit，并在 GlobalLimit 之后继续 P/F。本节描述 Single 汇合路径；Hash Exchange 见[实际 Hash 来源资格](#native-single-shuffled-rdd)，Range/Sort 见下方各专项，Union/Coalesce 及 OneRow 的组合准入见[基础组合](#native-basic-composition)，各自原键/类型/来源证明仍保留。GlobalLimit 复用原 immutable NativeLimitBinding，严格校验实际父 RDD 的一个分片及 PP AllTuples 要求，不能仅凭属性或行数推测完整输入。

沿固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `limit.scala:GlobalLimitExec.requiredChildDistribution/doExecute`、`exchange/EnsureRequirements.scala:ensureDistributionAndOrdering`：AllTuples 已满足则保留原父链，否则插入 SinglePartition Shuffle。Range 单片发布 SinglePartition，可将 GlobalLimit 及上方 P/F 与源合入同一 DuckDB 完整 Single pipeline；LocalTable 仍发布 UnknownPartitioning，不因实际只有一片或已知行数就绕过 EnsureRequirements。其余情况复用原 NativeBatchShuffleDependency/ConstantPartitioner 及一个 reducer，在完整 Single 输入上执行 `slice(offset,limit)` 或 offset-only `drop(offset)`。LocalLimit 仍逐片处理，Filter 不移到截取之前。零源保留零 map 和 Single reducer；LocalLimit(0) 保留原有源分片，不改成零 Task。PP 的可选优化仍可合法重写为空叶子，与强制保留实际节点的路径分别处理。

实际核读 Spark `PlannerSuite` 的 “Limit and offset should not drop LocalLimitExec operator” 与 “Offset and limit should not drop LocalLimitExec operator” 断言，以及 EnsureRequirementsSuite 的 SinglePartition 兼容/需要 Shuffle 场景；未运行 JVM suite。仅采用既有 AllTuples、窄依赖、Single Shuffle、单片 offset 与属性约束；不移植 JVM codegen/UnsafeRow，局部 LogicalLimit 和上方 P/F 仍交 DuckDB。不新增 wire 格式、协议版本、Stage 类型、状态权威或 C++ 逐行计算，来源片段继续使用原 format68/70/74（Range 为69/71/75），汇合后沿既有全局 Limit 与 region 能力。

本轮未编译、未运行任何测试。新增测试源码覆盖 LocalTable/Range 的 prepared PP→EnsureRequirements→backend→EP→双 Worker 重放场景、Range 默认 Session 的非终端 logical Limit/offset→上方 P/F、单片 Range 无 Shuffle、LocalTable 单片仍需 Shuffle、多片/空片/零 map/LocalLimit(0)/offset-only；直接 RDD 以 `Range(0,10)→GlobalLimit(4,offset=1)→Filter(id>1)` 的 `{2,3}` 独立预期约束过滤不得前移，并覆盖单片 offset 与重试，未汇合 GlobalLimit 和来源 Hash Exchange 拒绝。多片无全局 ORDER BY，不断言任意 Gather 顺序；Range 核数量与输入成员，LocalTable 用相同重复行的独立 SQL 袋 oracle，现有 NULL/重复/schema/owner 释放断言保留。预期依据为上述 Spark 源码及独立 SQL，不将测试存在或静态 review 写成运行通过。

<a id="native-partition-topk"></a>
### LocalTable/Range 的 TakeOrderedAndProject

LocalTable/Range 的实际 P/F/LocalLimit 链可接既有 TakeOrderedAndProjectExec。非空单分片直接执行最终 TopK、offset 和投影；多分片建立 Candidate→Single Shuffle→Final，Candidate 保留整个实际 child 布局和排序键，每片最多保留 limit 行，不应用最终 offset/投影，Final 在完整 Single 域再次取 TopK、丢弃 offset 后才投影。零父分片返回一个真实空分片，不建立多余 Shuffle 或源 Task。实际片内空结果仍保留源分片与 Task，不能按 Filter 的输出行数缩小域。保留现有正 limit、`0<=offset<limit`、已绑定直接属性排序键及非零业务输出资格；不把本增量外推为任意排序表达式、独立 Sort 或完整 Range Shuffle。优化器消除 LIMIT 0 的路径沿既有空域，显式 TopK(0) 现沿独立单空分区分支接入；新增范围未编译或运行。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala:TakeOrderedAndProjectExec.doExecute` 及 `PlannerSuite` 中 terminal limit→sort、limit→project→sort、TakeOrdered 出现在中间的断言，并核读 `TakeOrderedAndProjectSuite` 的零/单/多分片、保留/丢弃排序键投影对照 GlobalLimit/LocalLimit/Sort 的测试。采用实际分片、Candidate/Single Shuffle/Final、全局 offset 后投影和零输入分支。局部计算适配固定 DuckDB 2.0.0 的 `LogicalTopN`/`PhysicalTopN`（heap_size=limit+offset，扫描时跳过 offset），核读 `test/sql/topn/test_top_n.test` 的 ASC/DESC、offset 和少于 limit 行的断言。源码归档 checksum 沿[集合合同](#native-local-table-rdd)。本轮不移植 JVM UnsafeRow/迭代器或 executeCollect 的 Driver 路径，也不单独迁移 Spark 在 child ordering 已满足时以 take 代替局部排序的优化；仍用 DuckDB 原生 TopN 给出同样的排序/截取语义，不作性能等价声明。

来源和 Candidate 作为一个 source-free 原生计算，先按真实 Task 索引选择集合片或绑定 Range 边界，再执行本片 P/F/Limit/TopN。单片 Final 合入完整 Single 原生图；多片 Final 继续使用既有受证 TopN proxy 和全局投影，不增加 Stage 类型、C++ 逐行运算或通用 serde。新 [format78/79、Task91](protocols/task.md#partition-input-topk) 复用已有集合/Range recipe 与分片索引，旧68–75纯来源/PF/Limit证明不放宽。仍保留完整集合共享快照、原分片与 cell/ordinal 容量限制。

下列夹具尚无编译或运行证据。配套测试源码包括 Range 默认 Session 的 Sort/Limit/Offset→TopK、prepared PP 的升降序/空片/过滤全空/单片/零域、LocalTable 的 NULL FIRST/LAST、重复和双排序键独立 SQL 袋、两次 Worker 重放及 owner 释放；直接 RDD 检查每片局部 TopK/重试、Candidate 保留被最终投影丢弃的排序键、单片最终投影、旧格式拒绝 TopN、局部 offset 拒绝；Task91 复用缓存、文本、protobuf、Remote、snapshot 与结果端口的往返/旧 Worker 拒绝断言。上述为源码覆盖和待运行验收范围，未声明网络、重试恢复或旧失败已验证通过。

<a id="native-partition-local-sort"></a>
### LocalTable/Range 的分片内 SortExec

LocalTable/Range 的实际 P/F 窄依赖可接 `SortExec(global=false)`，父 Partition 对象、数量和 OneToOneDependency 保持不变，每个 Task 先选自己的真实来源片，再执行 DuckDB LogicalOrder。升降序、NULL 顺序和多键次序沿实际 SortOrder 的 NativeSortBinding 重证；仅开放既有 direct scalar AttributeReference 排序键，不新增表达式或类型家族，不接收 Spark 的 testSpillFrequency 注入。零父域保持零 Task，原有空片和 Filter 后无行的片仍保留对应 Task。排序只保证片内，不改变 PP 输出分区、制造全局顺序或引入 Shuffle；普通全局 Sort/Range Exchange 的独立接入见[下节](#native-ordinary-global-sort)。

源码依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SortExec.scala:output/outputOrdering/outputPartitioning/requiredChildDistribution/doExecute`：global=false 需要 UnspecifiedDistribution，原 child.execute().mapPartitionsInternal 中创建 sorter 并排序，不改变父分区；SortSuite 核读双键、all NULL、排序后 limit 及 ASC/DESC/NULL FIRST/LAST 源码断言。DuckDB 2.0.0 实际核读 LogicalOrder 的绑定/类型/投影映射，以及 PhysicalOrder 的 Global/Local sink、Sink/Combine/Finalize 对原生 sort 状态的委派，和 `test/sql/order/hugeint_order_by_extremes.test` 的升降序断言；归档 checksum 仍见[原生集合合同](#native-local-table-rdd)。不移植 JVM UnsafeExternalRowSorter、codegen 或资源计数实现，向量排序、内存与 spill 仍归 DuckDB；本轮没有运行 spill 或内存压力验证。

来源 P/F/LocalLimit/片内 Sort 仍合成一个 source-free 原生 pipeline，可保留排序上下方的窄依赖 P/F，不新增 Task 物化边界。来源的真实 Sort binding 在 CLI facts 与编译处重证；Range 自身用来生成步长顺序的内部 Order 与新增 Sort 分别认证，不能把 Range 固有 Order 当作用户的局部排序。多片使用 [format80/81、Task92](protocols/task.md#partition-input-local-sort)，共享既有集合/Range recipe 和真实分片索引；单片沿既有完整 Single 能力。旧纯来源、P/F、Limit、TopK 格式的原生证明保持严格；集合精确叶子的 VALUES 分类、cell/ordinal/Task 容量、NULL/重复和重试输入定义不变。Collect 的已有候选 Limit 仍须保留下方实际局部排序，不据此新增任意 TopK/Sort/Join 组合能力。

本轮未编译、未运行任何测试。已补测试源码：Range 默认 Session 的 local logical Sort 及 prepared PP 的 1/多片、真空片、Filter 全空、零域、升降序；LocalTable 的双键/NULL/重复值与按 Spark floor 切片后逐片排序的独立 SQL 序列；两次 Worker 重放、owner 释放和真实 Task 数；直接 RDD 比较原 Partition 对象、每片 DESC 精确序列及重试，旧格式拒绝显式 Sort、伪造新格式但无 Sort 拒绝、常量 native key 拒绝；全局 Sort 的已满足分布和需要 Exchange 两路见下节；Task92 沿缓存、snapshot、protobuf、Remote、结果端口及旧 Worker 拒绝的 codec 断言。上述是源码覆盖和待运行验证范围，不能作为结果/性能或分布式全局排序已通过的证明。


<a id="native-ordinary-global-sort"></a>
### 普通全局 Sort 与构造期 RangePartitioner

LocalTable/Range 或已固定单来源 Scan → 实际 P/F → `SortExec(global=true)` 沿 Spark 的 `OrderedDistribution` 检查：已满足时保留真实分片和片内 Sort；未满足时由必要的 EnsureRequirements 插入真实 Range Shuffle，随后每个 reducer 使用 DuckDB 原生 Order。`global` 是分布要求，计算本身始终为 mapPartitions 内的局部排序。关闭 RemoveRedundantSorts、EliminateSorts 等可选优化仍保留这条必要路径。最终 collect 按实际 Task/分区索引消费，Range 分区属性不代表片内已排序。多键方向、NULL 次序使用同一实际 Sort binding 和 DuckDB native sort key；仍只开放既有 direct scalar AttributeReference 域，不扩展排序表达式、collation 或复杂键类型。

`RangePartitioner` 构造时先运行 sketch Job，按需要再对偏斜源片运行 Bernoulli resample Job，完成后固定边界及实际 `bounds.size()+1` 个 reducer，才继续生成 ShuffleDependency、handle 和主执行计划。SQL hint `spark.sql.execution.rangeExchange.sampleSizePerPartition` 默认 100；总采样目标上限 1,000,000，sketch 每片预算为 `ceil(3*sampleSize/inputPartitions)`。计数与样本权重、偏斜判定、Float 权重、加权选界、跳过重复边界以及 inclusive upper bound 均沿固定 Spark 源码；实际桶数允许小于请求值。空输入没有 sketch Task，完成为空边界、一 reducer；非零空片仍运行其真实 Task。

准备 Job 通过 `PlanningJobExecutor` 临时借用查询执行所有者，退出 planning owner 回调后才执行。QueryService 复用现有 Registry、调度队列、Coordinator、取消和清理；准备期间仍是同一查询的 Planning 状态。原无源/单固定来源路径的限定见下节；后继[通用输入包](#native-general-range-input)允许准备 Job 内的真实受证 Shuffle，仍禁表写入并要求采样末端。固定外部输入沿[单来源读取接缝](#native-fixed-source-global-sort)携带原输入与独立读取生命周期。准备 Job 在创建Coordinator前登记本地产物的所有者；成功结果至少保活到编译器消费完成，所属查询调用作用域退出时，成功、失败及取消统一停止Coordinator持有并回收其目录。失败诊断保留现有有界events尾部，沿父查询失败归档交接，不再依靠遗留整个准备目录保存诊断。边界以无 callback、无 planning Borrow 的不可变 Partitioner 回传托管 continuation；重采样通过真实 PartitionPruningRDD 保留原 parent split，dense Task 编号与源分片索引分开。

<a id="preparation-job-artifact-lifetime"></a>
**准备结果的本地回读。** [读规划应用](../../modules/query/integration/src/native_read_planning.cpp)为 Range 采样和子查询共用一个[读取器池](../../modules/query/integration/src/native_preparation_result_read.hpp)。每次回读独占一个 DuckDB 实例，使用新连接，最多保留一个空闲实例。并发借用时缺少空闲实例即可按原路径新建，池锁只保护空闲槽。空闲上限不限制正在执行的查询数。应用析构时释放空闲实例。查询仍拥有交付文件和清理责任，池不持有交付物或查询结果。

读取器禁用外部访问、扩展自动安装及加载和外部文件缓存，锁定配置后只授予当次交付文件的精确路径。零任务空结果不授予文件权限。取消订阅只中断当前连接。结束时先退出并排空订阅，关闭连接，再撤销授权。旧连接上下文仍存活、撤销未确认、有剩余文件或目录权限、取消、读取失败或异常展开时均不归池。子查询跨读取器保留的向量由原规划分配器持有，规划实例的权限不变。

固定 DuckDB 2.0.0（`d54cbbe3df`）的 `DBConfig::AddAllowedPath` 和 `CanAccessFile` 共享实例级路径集合。`AllowedPathsSetting::ResetGlobal` 在外部访问关闭后拒绝重置，见上游 `test/sql/settings/allowed_paths.test` 和 `test/sql/copy/parquet/parquet_external_access.test`。[0029 补丁](../../patches/duckdb/0029-revoke-allowed-path.patch)沿用原路径规范化和互斥锁，只删除指定的显式授权。它不能关闭已有文件句柄，也不解除 SQL 配置锁。验证入口为 `native_preparation_result_read`、`native_preparation_planning` 和 `native_range_rdd_sort_exchanges`。

**准备产物与诊断收尾（代码已修改，未运行验收）。** `PreparationJobs::OwnedJob` 在构造/绑定/执行前进入查询调用的拥有集合，Coordinator构造成功后立即由该记录持有；即使绑定、ResultAction创建、执行或取消检查抛错，也沿同一记录析构退出。已完成的本地结果在resolver后续消费期间保持存在。Coordinator在实际成功创建目录处安装构造回滚，仅删除本次新建目录；拒绝预先存在的目录时不删除其内容。成功构造后的退出先撤Coordinator持有、围栏回调，再用现有`retire_log_files`封闭并排空独立诊断spool，移除本地准备目录。Query持有的Diagnostics仍有有界tail，失败查询释放时由原`retain_failure_diagnostics`生成失败记录；日志退休本身不改变SQLSTATE、取消决定或计算结果。未更改Shuffle选中输出、Worker退出确认、读取pin或远端未知终止的回收权威。

固定依据为Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读`Dependency.scala`构造时registerShuffleForCleanup、`ContextCleaner.scala`弱引用登记/队列及doCleanupShuffle、`DAGScheduler.scala::cleanupStateForJobAndIndependentStages/failJobAndIndependentStages`、`Partitioner.scala::sketch`、`basicPhysicalOperators.scala::SubqueryExec`、`SQLExecution.scala`的finally结束事件及`SQLAppStatusListener.scala`的execution保留清理；读取`ContextCleanerSuite.scala`显式清理后可重算、强引用仍在时不回收及撤引用后回收断言。采用创建时确定资源归属、异常共用收尾、诊断与数据分治的原则；保留差异是本项目准备结果为本地制品，沿原RAII及日志队列清理，不迁入JVM弱引用GC，也不在Job结束时删除共享Shuffle。

本项断言依据与完成条件：成功准备结果在编译消费期间可读；ResultAction失败/实际取消后没有准备目录和独立spool残留；失败SQLSTATE及父查询归档tail保留；构造期调度订阅失败回滚自己新建的目录和spool，目录冲突不删除旧文件。`plan_service_test.cpp::preparation_cleanup_contract`通过生产QueryService及受证Range action，使用测试ResultAction注入本地结果/失败/取消；不执行Worker数据计算。`coordinator_construction_cleanup_contract`在原调度订阅接缝注入构造失败。按用户要求只补测试代码，未编译、运行测试或文档检查；真实采样/子查询、Worker故障恢复及完整PG运行证据尚待补，不能以新增断言或旧报告关闭运行验收。

DuckDB 2.0.0 的原生 `ReservoirSample` 同时拥有有界采样状态与 `GetTuplesSeen()` 输入计数，避免用 COUNT window 缓存整片。Bernoulli 委托原生 LogicalSample。样本和路由共享 `create_sort_key` 编码；master 只收样本键和计数，不收整行。Task94/95 封套及原分片字段见[协议合同](protocols/task.md#ordinary-sort-range-shuffle)。Shuffle 写出保持原业务 schema，借用 native key batch 生成 partition sidecar，复用现有 DuckDB Shuffle writer、内存和文件回收。既有 legacy SampledRangeV1 的静态分阶段 Bounds/Route 流程保持独立；本链路的 driver 完成边界用 `fixed_range_bounds` 表达，不伪造 BoundsId。

实际核读的上游：Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SortExec.scala`、`ShuffleExchangeExec.scala:prepareShuffleDependency`、`Partitioner.scala:RangePartitioner/sketch/determineBounds`、`PartitionPruningRDD.scala`、`SparkContext.scala:runJob`、`SQLConf.scala`，及 `PartitioningSuite.scala`、`SortSuite.scala`、`RemoveRedundantSortsSuite.scala`；Scala 2.13.16 `scala.util.hashing.byteswap32` 的 multiply/reverse/multiply 用于源 seed。DuckDB 2.0.0 核读 LogicalOrder/PhysicalOrder、LogicalSample/PhysicalStreamingSample、ReservoirSample/BaseReservoirSampling 及排序测试，源码归档与 checksum 沿[集合合同](#native-local-table-rdd)。保留的适配是 DuckDB 向量、采样 RNG、排序及 spill 所有权；不保证抽样结果与 JVM 随机数逐位相同，也不声明 JVM sorter/codegen/指标实现已迁移。

本次源码接入及测试源码待运行：Range 已满足/相反方向、LocalTable 双键 NULL/重复、P/F 后全空、零源片、实际桶数缩减、必要准备保留与可选优化关闭，真实 Worker Job、准确行序 oracle、协议/缓存/protobuf/Remote/旧 Worker 拒绝，以及控制 Partitioner/剪枝和 native reservoir/路由批次。**未编译、未运行测试，不据此声明运行验收通过或性能等价。** PG 的 VALUES/generate_series ingress、Range AQE/coalescing、任意相邻聚合/Join/Limit 组合和故障恢复压力验证仍不在本次范围；内部 typed plan 的接入不扩大 PG 前端支持。

<a id="native-fixed-source-global-sort"></a>
### 固定单来源 Scan 的普通全局排序

单个已绑定 `NativeFixedInput`/`NativeDataSourceRDD` 的确定性 P/F 可以接普通全局 Sort。[NativeQuery terminal入口](planning-kernel.md#native-pg-terminal-clauses)允许已直接投影属性、隐藏直接列及限定 BIGINT 列加减整数常量的无LIMIT ORDER BY；隐藏键沿原Spark补列机制保留至Sort，末端Project恢复公开输出，不添加Limit。采用上一节同一 RangePartitioner/实际 reducer 数/Range Shuffle/DuckDB Order；sketch、偏斜重采样及主 map 均引用已缓存的真实 InputPartition 和原 PlanInput，保留文件 occurrence、URI、行组范围、parquet_read_schema 和原分片索引。不会重新解析目录、读取 latest 或重新划片；重采样 dense Task index 与原分片索引分开。普通输入要求不满足时仍由必要 EnsureRequirements 补 Range Exchange，可选优化关闭不改变此路径。

最终结果的 Sort 可沿确定性 Project/Filter 窄链使用同一次 BatchScan 已缓存的固定源分区。当扫描恰有一个真实分区，且没有运行时过滤或分组分区时，读取入口使用既有窄依赖 `Coalesce(1)` 向原全局 Sort 提供 `SinglePartition`。这条路径保留排序键、结果列、LIMIT 和 OFFSET，直接在一个 Task 中完成，无需采样 Job 或 Exchange。中间 Sort 和多分区输入保留原分布要求。对应 Spark 4.0.1 的 `SinglePartition.satisfies0` 与 `EnsureRequirements.ensureDistributionAndOrdering`，Lemo 使用已计划的实际固定源分区作为证据。

当排序输入经过一个 BroadcastHashJoinExec 时，[读取入口](../../modules/query/integration/src/native_read_planning.cpp)在 AQE 创建阶段前沿非构建侧核实同一分区证明。Spark 4.0.1 的 BroadcastHashJoinExec.outputPartitioning 保留流式侧分布，EnsureRequirementsSuite 的 SPARK-41986 同时说明单分区不能普遍免除多输入分布要求。Lemo 仅在结果端跨过确定性的广播哈希连接，要求构建侧为直接 BroadcastExchange，双方经确定性投影或过滤到固定扫描，不含子查询、分组分区或运行时过滤。省去 Range 交换只要求流式侧实际分片恰为一个。若还满足[本地连接](#native-fixed-single-join)条件，则使用该连接的输出分布，否则保留广播并沿用原 Coalesce。两条路径都保留全局 Sort 及其表达式。表写入、显式来源合并模式、显式重分区、复用交换和已进入 AQE 的阶段不使用这项扩展。不会从 UnknownPartitioning(1)、文件数或 Worker 数推出单分区。多分区仍按原分布要求准备范围交换。双 Worker 用例见 [native_broadcast_stream_sort](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)。

限定 BIGINT 加减排序表达式在[terminal owner](planning-kernel.md#native-pg-terminal-clauses)拥有完整范围与上游依据。必要准备把已绑定表达式放入原 Filter 之后的同 Task Project，sampling/主 map 对同一固定输入分别执行该原生 Project，Range 比较使用真实键槽，末端删除内部键；TopK 同样保留键到 final slice 后投影。复用本节现有协议、读取持有、取消/失败/释放边界，算术错误沿原准备 Job/Worker 错误路径上抛；未迁移新的恢复机制。新增测试源码含 NULL、安全极值、溢出与过滤移除溢出行，未编译、未运行，不声称已完成故障恢复验收。 公开 BIGINT 加减计算列及其别名排序的完整准入/身份和未运行状态归 [Project owner](planning-kernel.md#native-pg-bigint-project)：已公开的同一表达式直接使用其输出槽；不同隐藏表达式继续上述准备路径。底层 NativeNarrowRDD/Project、Range、TopK 及协议不变，计算列的 NULL/溢出仍由 DuckDB 执行；无排序时保留真实父分片且不引入 sampling/Shuffle。 WHERE 同型加减比较的入口范围、BOOLEAN 校验、NULL/溢出及 AND/OR 求值边界归 [Filter owner](planning-kernel.md#native-pg-bigint-filter)，复用原 Filter→Project 窄链后再进入 Sort/TopK。新增正常与独立 WHERE 溢出测试源码未编译、未运行。

外部来源使用独立 [format86/87、Task96/97](protocols/task.md#fixed-source-range-shuffle)，旧无源 format84/85 保持严格。原 native source pipeline 与采样键投影在同一 Task 恢复、执行，不增加来源物化；源码界面沿真实单 source port 传递既有输入。原生 Source reader/Task iterator、局部排序、采样状态、编码及 spill 保持既有所有者。该固定来源格式不授予多来源/Join/Aggregate 等资格；后继版本及完整 child 交接见[通用输入包](#native-general-range-input)，不能借旧格式放宽。

元信息来源由入口的 `MetadataReadPlanningJobs` 给每个采样 Job 创建独立的现有 MetadataReadScope，以同一已固定 table ID、正 revision、metadata URI、snapshot ID 和 Schema 核对 snapshot-only 读取；不重新规划文件。主查询原 scope 在整个构造期持续持有。准备 Job 以自己的执行 query ID 登记精确 Worker，沿既有 execution_started/before_dispatch/local_drained/finish 交接退出；未知远端退出保留自己的持有，不因主查询编译失败或另一个 Job 完成而释放。QueryService 复用同一调度票据、取消路由和 Coordinator，并在执行结果返回后结束该 Job 的读取；失败走独立 scope 的取消收尾。持久日志、Registry drain 和 TM pin 算法均不修改。额外成本是每个采样 Job 再建立一次固定版本的读取持有；固定普通文件仍依赖其查询期间不可变的原约定，不伪造 TM pin。

上游沿固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：`BatchScanExec.scala:inputPartitions/inputRDD` 缓存实际分片，`DataSourceRDD.scala:getPartitions/compute` 按实际分片创建 reader、使用 InterruptibleIterator 并在 Task completion 关闭 reader；`ShuffleExchangeExec.scala:prepareShuffleDependency` 在同一 child RDD 上投影采样键并构造 RangePartitioner。核读 `DataSourceV2Suite.scala` 的普通/列式 InputPartition、投影过滤与有序扫描断言，以及上一节的 Partitioner/Sort 对照。独立 TM 读取持有是 lemo 既有读取架构的适配，不能声称它是 Spark 的 pin 协议；DuckDB RNG 与 JVM 的逐位差异保持原说明。

测试源码扩展已有 `native_range_rdd_execution`、`task_protocol`：真实 NativeQuery→原默认阶段→sampling Job→Source/Range Exchange→双 Worker 排序及重放，ASC/DESC、双键/NULL/重复、非空同键缩桶、全过滤/空文件、偏斜重采样、行组分片及固定输入逐字段相等；新格式经过 text/protobuf/cache/snapshot/Remote，旧版本及 source-free 伪装拒绝。读取适配的独立 RPC 夹具核对固定版本请求、不同 Job 的持有、主持有保留、失败/取消、远端退出未知和版本错配的派发前拒绝；夹具不是实际 Iceberg GC 运行证明。**本次未编译、未运行测试，以上为源码覆盖，尚无运行验收。** 普通Sort的[隐藏直接键](planning-kernel.md#native-pg-terminal-clauses)复用相同Range输入、Task和读取生命周期；新增末端Project不向结果暴露隐藏列，删除键后的输出不伪造已不存在的排序/Range属性。网络测试源码新增可见/隐藏混排、多隐藏键、误导标签及重复输出与同一计划重放；未运行。不扩展外部 Catalog/格式连接器、PG source-free ingress、任意表达式排序或 Range AQE。

<a id="sql-job-shuffle-domain"></a>
### 同一SQL的Job与Shuffle物化域（代码已接入，未运行验收）

默认Spark编译的准备Job与主Job共享`SqlExecutionDomain`；域有稳定Worker query身份、原`StageOutputTracker`和原`TaskSchedulerQuery`。各Coordinator仍只执行一次Job，独立拥有终态、ResultAction、DAG记录和NativeJob listener。共享的是选中输出/有效性、Worker关闭责任及Attempt/Stage轮次分配，不增加第二份输出缓存。独立SQL不会共享这个域；兼容路径和未提供native Job见证的准备执行保持独立。

`NativeJobStageIds`只在一次SQL编译的普通原生调用栈中存在：核对精确Context控制块，以真实ShuffleDependency id分配Exchange身份，再以完整生产Stage定义（包含原生片段、输入域、父Stage、布局和读取分组）判断是否保留Stage身份。普通 Result、Range sketch 和 resample 各用新结果身份。准备广播按实际构建 RDD 的身份和完整生产定义匹配，不能仅凭输出相同复用。所有动作沿该SQL的PlanIdentity/SessionId下沉；运行Stage编号与原片段内的compile-time computation身份分开。重映射发生在最终字段形成后、发出验证见证和observer之前，同步更新输入、Exchange、读取分组、lowering traces及源绑定；没有按SQL文本、结构相似或文件名推定共享。字段不匹配时分配新Stage并走原计算，不扩大复用资格。

[准备阶段与后续消费者](../../modules/query/integration/src/rdd_graph/attachments.cpp)在同一次 SQL 的阶段命名空间内标记 Hash、广播和准备动作的结果根。广播生产者先按结果根编译，之后才挂接广播交换。[物理编译](../../modules/query/lowering/physical/src/physical_regions.cpp)在生成普通融合区域时检查节点原编号均非零且不重复，使用从 1 开始的拓扑位置作为区域内编号。这样不同 Job 里无关分支的增减不再改变相同生产区域的载荷。仅处理单模板、单输出且不含共享节点、拼接输入或分区配方的区域。既有成品片段、表写入和 Range 路由不做改写。区域连边原本就按位置引用，计算来源追踪保留原编号。编号不授予复用权限，[生产者匹配](../../modules/query/integration/src/native_job_compilation.cpp)与[输出跟踪](../../modules/query/runtime/master/src/query/output_tracker.cpp)仍按真实依赖、完整定义和有效输出决定是否需要派发。

[物理契约测试](../../modules/query/lowering/physical/tests/region_selection_test.cpp)核对不同图编号、不同计算内容、来源追踪和输入连接。[双 Worker 分组连接](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)核对准备和结果 Job 的任务身份与完整有序结果。参考下文 Spark 的依赖复用与丢块处理。区域编号属于 Lemo 的编译适配，未引入新的运行时身份或恢复状态。

**同轮 Exchange 执行图。** [准备服务](../../modules/query/integration/src/native_read_adaptive_preparations.cpp)收集本轮已提交且尚未接管的生产目标。[编译入口](../../modules/query/integration/src/native_job_compilation.cpp)把各分支的实际生产 Stage 和上游依赖放入同一张图，按 SQL 内的 Stage 和 Exchange 身份合并相同定义，重映射分支内的来源编号及父引用。广播构建端本身就是生产者。Shuffle 的常量投影仅用于结果描述，不派发，也不需要用 Union 连接各分支。Exchange 类型约束写出和消费方式，不决定就绪顺序。

[计划校验](../../modules/query/plan/src/typed_execution.cpp)同时从结果描述和明确指定的生产目标检查可达性。额外目标只随本次准备动作的不可变校验证据进入执行快照。普通 Result 和持久计划仍要求单个结果可达，不能将多目标准备图剥离为结果查询。计划容量、目标身份或共享生产者定义校验失败时不派发该图。

[读取规划](../../modules/query/integration/src/native_read_planning.cpp)通过原有多目标入口一次提交这组生产者，仍由[同一个 DAG 调度器](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)按真实依赖和可用资源推进。[协调器](../../modules/query/runtime/master/src/query/coordinator.cpp)收齐当前有效选择后返回一份回执。准备服务核对完整定义、查询、摘要、世代和目标集合，再按阶段编号分别发布各自的分区统计并通知订阅者。取消或失败时逐一结算尚未完成的目标，不在提交后回退重发。绑定执行快照时的条目数和字节数限制沿用原错误处理。[分组测试](../../modules/query/integration/tests/native_range_rdd_execution_test.cpp)覆盖两个目标、乱序与重复回执、交付前取消以及消费时丢块补算。

参考固定 Spark 4.0.1 的 AdaptiveSparkPlanExec 同轮启动物化、DAGScheduler.submitStage 和 submitWaitingChildStages 的依赖检查、DAGSchedulerSuite 的共享阶段失败恢复，以及 AdaptiveQueryExecSuite 的 SPARK-33933 广播优先启动。Lemo 的[调度用例](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)让一个独立目标保持运行，检查另一个目标在自己的父阶段完成后即可启动。图内没有按层等待。与 Spark 逐个接收完成事件的方式有别，Lemo 仍在本轮结束时将整组回执交回规划侧。需要运行时统计才能生成的后续计划、Range 采样、缓存填充和独立子查询保留原动作边界。

成功的准备Job在detach排空、关闭自己的native listener之后暂停；不关闭整个Worker query，不retire共享Shuffle。下一Job在排空状态下重接原scheduler的回调，保留backend成员、Worker清理集合、Attempt与轮次计数，清空已完成Job的工作和失败预算。`OutputTracker::begin_job`保留仍受拥有的Shuffle生产选择及原不可变定义，包括中间Job没有消费的依赖；当前Job的Materialization统计由这些原选择重新派生并获得新generation/当前定义摘要，旧快照不授权新Job。缓存命中只省略已有map任务，Shuffle之后未物化的Join/聚合/窄链仍可能执行。

跨Job的未消费Worker失效事件不能清空，尚未报告失效的节点不能先回收。新Job在派发前撤销初始化已确认丢失实例的选中输出；当前DAG外的保留依赖只撤销事实，未来使用时再补算。普通FetchFailed继续由原DAG/OutputTracker按精确Attempt撤销并补缺，重复或迟到旧Attempt不撤销替代输出。SQL取消、任一失败、最终主Job退出或编译中止均沿原Worker CloseQuery、Registry unknown/drain和读取scope退出协议关闭域；域最后持有析构提供同一关闭协议的兜底。每个Job的本地结果在编译消费期间保活，退出后按[准备产物收尾](#preparation-job-artifact-lifetime)清理；域物化日志使用独立spool，在SQL退出封闭并排空，避免后续析构重建已删除的准备目录。

固定上游为Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：已核`ShuffleExchangeExec.inputRDD/shuffleDependency`、`RangePartitioner.sketch/resample`、`DAGScheduler.getOrCreateShuffleMapStage/getMissingParentStages/cleanupStateForJobAndIndependentStages`、`ShuffleMapStage.isAvailable/findMissingPartitions`，以及`DAGSchedulerSuite`的`shuffle fetch failure in a reused shuffle dependency`。采用同依赖跨Job有效性、Job状态与物化寿命分离、缺失map补算；保留C++原生片段、固定来源、Registry/Worker关闭确认和Query内串行Job适配，不声称完整移植Spark全应用共享DAGScheduler或跨SQL缓存。

完成条件与新增断言：`native_read_planning_test::sql_job_stage_identity_contract`核真实依赖/定义匹配和结果动作新身份；`stage_statistics_test::sql_job_materialization_contract`核跨Job保留、间隔未使用依赖、当前generation、失效与迟到旧Attempt拒绝；`shared_shuffle_test::sql_job_domain_contract`经真实Worker核连续Job不重复提交原map、独立行袋、最终关闭和取消；`sql_job_membership_loss_contract`用现有成员快照接缝模拟Job间实例失效，经真实Worker核输出撤销及递增Attempt补算。按用户要求未编译、未运行测试/文档检查；真实Range sketch/resample/main、跨JobFetchFailed、源码Job见证、AQE、写入与读取pin的整合运行证据待补，以上断言存在不表示验收通过，也未证明吞吐/耗时收益。

<a id="native-general-range-input"></a>
### 通用查询结果的 Range 输入交接（源码已写入，未运行）

2026-11-26 经确认扩展既有 Range 准备 Job 与版本化 Task 输入。绑定后终端作用域的真实下游不再只接受固定 Scan/P/F：`NativeReadConstruction::next` 消费 actual child 的 NativeBatchPlanningRDD，经原 lower_native_rdd_execution 编译其完整 Stage/Exchange 图，并导出仅在构造期持有的实际 Shuffle/Broadcast captures。普通 Join、聚合等仍须通过各自原 read/Planner/RDD/native 编译资格，不因 Range 接口通用就绕过算子认证。

`NativeRangeSamplingInput` 保留全部上游 Stage、producer/port/input/variant，仅把实际 result Stage 的计算包为键采样。构造时按变体匹配原始计算基座，缺失或不匹配时重新校验。sketch 和 resample 各自封装本次参数，复用同一份已校验的原始输入及其规范编码。`NativeRangeSampleRDD` 保实际父 RDD 与分区；resample 沿原 PartitionPruningRDD 选择末端父分区，dense Task ID 与原 input_partition 分开。Job 捕获继续核实际 captures/依赖/parents 和完整 Stage 域；同一SQL可沿下述共享执行域复用同一OutputTracker的选中输出，不借另一SQL的selected handle；QueryService 只放宽准备 Job 内的受证 Shuffle，末端仍须是 checked Range sample、所有 stage 禁表写入。取消、FetchFailed、重试、迟到 Attempt 与选中输出/清理由原 Coordinator、Registry、OutputTracker 负责，没有新执行阶段或运行状态权威。

通用 sample/map 使用 [format90/91、Task101/102](protocols/task.md#general-range-actions)，旧无源/固定来源 format84–87 的拒绝边界不变。封装保原 child computation、来源 Schema、实际 port、storage layout 和 Sort 键 ordinal；Worker 用同一原生 child restore，再沿既有 DuckDB key projection/sample 或 Range route 执行。原 child 的 Tail/有序 Region 输入顺序要求继续传播，独立 offset/rank 的 Task 绑定使用实际父分区。允许单个完整 child 输出，拒绝嵌套 Range action 或借多输出 Shuffle sink 充作一份输入。main map 在原 child 完成后路由，不提前采样/路由源表，不强制 TopK 或 Gather。

共享 Gather 的外层端口是 Task 私有槽位。通用 Range action 包装 Region 时，外层仍逐端口验证完整 Gather 域，消费者唯一性由原 Region 的计算节点和读取组验证。Union 的两个分支可以各自完整读取同一个生产者；同一读取组重复消费仍会被拒绝。

**输入合同不能被外层 RowLocal/RangeRoute 擦掉。** typed execution 同时核外层 Task 输出合同和封装内原 child 的语义图：以该 child 为结果 cut，借用已经通过实际外图证明的不可变祖先记录，仅重核该 action 的原 Join/聚合/region 输入及 bucket/完整性合同；检查图不生成实际 Stage 或物化。更改的 action 或上游依赖均使相应旧证明失效；未改祖先不复制整套计算图或逐项重验。resample 只允许该末端 cut 的选中域省略完整父分区；被选 Shuffle bucket 仍须包含完整 map 域，拒绝重叠、跨消费者拆桶、漏 map 或伪来源，普通 Job 的全域覆盖不变。Region recipe 保原计算身份、计数范围及不重复约束，不以采样允许部分分区放松主执行。

MetadataReadPlanningJobs 继续按已固定 snapshot/table/revision/schema 为每个准备 Job 逐源取得独立 scope，主 scope 构造期持续持有；不查 latest 或分享另一 Job 的读取完成状态。默认Spark入口的sketch/resample/main已接下述SQL级物化域；复用资格受真实Shuffle身份和完整生产定义限制，尚未运行验收或测量性能。普通 Job 的单机 direct compute 接缝没有获得通用输入服务；通用 Range sample 通过现有调度 Job 的真实 Task 输入执行，直接调用其 in-process compute 明确拒绝，原无源/固定来源 direct 路径保留。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 ShuffleExchangeExec.scala:334–367 对同一 child RDD 投影排序键并构造 RangePartitioner；Partitioner.scala:198–235 的 sketch、偏斜选择和 PartitionPruningRDD 重采样；SortSuite.scala:37–55 的全局多键对照源码。项目实际 CLI continuation、lower/capture、Range binding、Task 编解码/TaskBase/Worker restore、typed proof、QueryService 准备门禁及 metadata scope 均已沿链核读。上游不限定 child 为扫描；保留 lemo 构造期同步 Job、固定快照 scope、原生列式 Task/Shuffle 和 DuckDB 局部计算这些必要适配，不移植 JVM 行布局。

**未编译、运行测试、新增/修改测试或独立 review。** 当前源码接线不能认证真实 PG/Join/聚合/多 Worker 的全局顺序、TopK关闭回退、重采样/NULL/空/零分区、旧 Worker 拒绝或取消恢复。复杂隐藏键、类型/函数资格、Range AQE 的重规划准备等仍归各自 owner；子图剪裁后实际 producer/capture 或全域证明不成立的组合仍明确拒绝，不声称任意 Union/Coalesce/多输出形状已覆盖。旧 Range 测试中固定来源门禁/单 stage 前提的拒绝断言未在本包更新，历史报告不覆盖本能力。

<a id="native-range-writer-finalization"></a>
#### Range writer 的完整 Region 收尾

通用输入包的实际后继检查发现：在叶子 encoder 内包 Range map 后，原物理编译器仍会把相连窄计算融合成 Region，导致 writer action 成为 Region 内的节点；原 Region V4 不接这种封装，且 action 的正确输入应是完整 child 输出。现由 `PhysicalComputation.range_map` 保存 actual Range binding 导出的冻结 writer 参数，CLI 不再改叶子编码。原 region selection、窄依赖/Task occurrence、port 重映射和 local computation 编码先完成；`compile_execution_regions` 再给最终完整 checked Region/变体包原 `make_native_range_map`。input_partitions、单一实际 Range Exchange/端口、buckets、输出键 field ID 和实际父分区序列同时核对；外层 input_partition 使用父 RDD 索引，内部 recipe 的原分区身份仍冻结在 child 内。

这些参数只在现有物理编译记录中流转，完成封装即移除，不进入另一个计划或运行状态权威。旧独立/单固定来源仍选择原格式，完整 Region 等通用输入选择 Task102；不改变已选键、边界、方向、NULL、输入/output layout 或 Worker 本地计算。多输出 assembly 不把单输出 Range writer 吞进另一信封；不能维持原实际 Stage/捕获数量的图仍拒绝，不为绕过限制增设物化、复制一次求值或强制 Gather。普通单输出链保原窄融合，预计 Shuffle/Broadcast/结果 Stage 数门禁保留。

带上游计算输入的 Range writer 按已绑定的端口类型选择通用格式。即使子片段只包含单端口局部表达式，只要 Map 读取已计算输出，封装仍保存该生产者及分区绑定。PG 物化 `VALUES` 含标量子查询后排序的用例覆盖这一形状。

零父分区时，child 编译与主 writer 均保零 Task。空窄区域保存真实根计算的 checked 输出声明，不因缺少逐 Task 的 Region composition 而留下未初始化模板，也不制造输入行或占位 Task；该零域没有运行内部计算。实际零 map 的 Range 只开放空 bounds/一个 reducer 的冻结声明；map 输入数量、键及输出 Schema 继续认证，后续 reducer 沿既有空 Shuffle 读取。非零分区零行与零分区保持不同，不根据行数统计省 Task。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 ShuffleExchangeExec.prepareShuffleDependency:334–367/393–398：采样与路由都消费原 child RDD 的完整输出；SortExec.doExecute:107–125 在已准备 child 上逐分区排序；SortSuite:37–55 的多键全局顺序对照源码。项目实读 CLI attach_exchange/encoder、物理 region selection/compile/multi-output/task expansion、普通全局 Sort backend，以及 region_compile_audit 与 native_range_rdd_execution 的窄融合/零 map 源码场景。Region writer 收尾是 DuckDB 原生区域边界的必要适配，不迁入 JVM 行布局。**本包未编译、运行测试、新增/修改测试或独立 review；Join/聚合融合、0 map/1 reducer、变体与隐藏键、优化关闭、重放/取消恢复均待集中验收，旧源码断言和旧报告不认证本包。**

<a id="native-expand-rdd"></a>
## Expand 的真实窄依赖

实际 `ExpandExec::do_execute` 通过 typed backend 建立 `NativeNarrowRDD/OneToOneDependency`。它消费 actual child 的完整逐分区计算输出，不再按整棵固定 Source/P/F 或 COUNT SQL 形状准入；已支持来源包括固定 BatchScan、LocalTable、Range、OneRow、typed Empty 及各自合格的已有计算输出。Analyzer/Optimizer/QE 递归检查 child 自身能力，backend 与编译检查同 context/services、真实 physical child、完整 business/storage layout、原 Partition 对象和 OneToOne 映射。逻辑 EmptyRelation 的一般入口并未由本次扩展，空 Range/LocalRelation 与已准备 typed Empty 分别沿原入口。零父分区保零 Task；正分区零行保原 Task，不因统计或行数未知合并两种空域。

逻辑夹具若将某输出替换为 NULL，必须给该输出新的 ExprId，避免通用谓词下推将它误认成 child 的未变输出。`compile_expand` 已按该约束修正，并保留原消费者 Region 的节点数、唯一 Format82 body 和 RowLocal 三项断言；新增身份不交叠断言均未运行。历史失败与后续静态修正分述于[实际验证证据](../testing/README.md#module-decoupling-20261127)，不能把本次源码修正当成运行通过。

Expand 的输出每个 ordinal 都是新值，即使复用同一 ExprId，也不从 seed 继承 Hash、ordering 或物理值身份；PP 仍是 `UnknownPartitioning(0)`、无顺序。投影宽度、类型/注解和 NULL 声明保持校验。普通投影须 deterministic，且实际编译的 DuckDB 字段必须 `!CanThrow && !IsVolatile && IsConsistent`；Analyzer/Optimizer 查看实际 native 表达式字段，局部 Expand compiler 与 Format82 恢复 proof 再重验。此要求只限制 Expand 自身的分组投影，不把普通 seed P/F 一概限定为 NoThrow。该保守域避免原生 list 一次构造所有组时提前引发后续投影错误；未认证投影明确拒绝，不以 Catalyst 标志代替 native 证明。

CLI 在每个 Expand 的 actual child 切断真实 computation：先编 seed 的固定来源或原生集合/Range 配方，再由一个 `PerPartition` typed proxy 接 `GeneratorNode(spark_expand)`。Format82 保持单 proxy Source、STRUCT/list/UNNEST/extract 的原 proof；不向它混入 source-free、range_input 或 collection flags。seed 与 body 通过已有 Region V4 融合，保留各原 source partition/computation identity，不新增 Stage、中间落盘、行级 serde 或状态权威。body 明确要求 inline 输入；未满足融合不能自动物化普通窄依赖。

零业务输出采用两个内部物理 computation，同属实际 Expand RDD：标准 Format82 body 只生成规范唯一、非 NULL 的 BIGINT `RowWitness` marker；普通零 business Project 消费 marker，调用 `retain_native_row_domains`，为最终同一真实 root 取得 `NativeRowDomainBinding(zero=true)`。marker body 只签私有 schema/生成身份，不冒领最终 business0 layout proof，不创建 Catalyst Attribute/ExprId 或假 Business 字段。原公开零列结果仍拒绝；只有后继真实投影出公开列或已有 COUNT 消费其行袋时才可交付。

上方确定性 P/F 使用 Expand 完整生成输出的 exact cutoff，Filter 继续共享逐槽 NULL 强化证明；LocalLimit、合格 GlobalLimit 和局部 Sort 保留各自真实 immediate-parent cutoff 与不可变绑定。LocalLimit 在生成后逐片截取，不能前移到 seed 或按每投影组截取；GlobalLimit 仍须 AllTuples 及实际 Single，必要 Single Shuffle 不随可选优化关闭。既有 Single/Hash Exchange 依据真实生成输出重新核验完整 layout、键类型/ordinal、reducer 域，不追溯 seed 的旧分布。普通 COUNT（含既有标量复合分组）的 Partial/Exchange/Final 仍按[聚合 owner](spark-plan.md#native-expand-count)，不开放 SUM、DISTINCT/FILTER 等新聚合族或一般 Range sampling。语义上的 Expand lineage 识别可以跨已支持 Sort/Limit，P/F-only 编译 cutoff 定位与之分开，不能用一个 helper 混淆适用域。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读 `ExpandExec.scala::doExecute/outputPartitioning`：对真实 child RDD 做 mapPartitions，每行依次应用所有 projections，不传播输出分布；`Optimizer.scala::prunedChild` 按引用裁剪，允许真实零字段 Project。原为躲避 Expand 非零输出资格而跳过空裁剪的特例已退出，COUNTSTAR 恢复正常 ColumnPruning；固定源码测试与局部求值差异另见 [Expand owner](spark-plan.md#native-expand-codec-decision)。不迁入 JVM UnsafeProjection/codegen，向量计算、排序与 spill 继续由固定 DuckDB 承担。

[调用及 Worker 图夹具](../../modules/query/integration/tests/native_rdd_execution_test.cpp)按 8 类 seed × 10 类消费者 × 可选准备开/关写入矩阵：含非空/空 Range、原生 LocalTable/空 LocalTable、OneRow、固定文件/正片全空及嵌套 Union/Coalesce；消费者含 P/F、LocalLimit、局部 Sort、必要 Single GlobalLimit、Single/Hash Exchange、零业务生成再公开投影及零业务 LocalLimit。测试源码对 160 个组合安排 native 编译和实际分区/Task、Stage 图断言；在既有 120 秒夹具预算内选 31 个覆盖来源、消费者、空域、零列和关闭优化的代表组合，准备在 planning owner 关闭后交原 Worker/双 Worker Coordinator 核完整 NULL/重复袋或逐片截取行数。Analyzer/Optimizer metadata-only、ColumnPruning/COUNTSTAR 与旧固定源 Expand 夹具同步。**本次未编译、未运行测试/runner；以上是源码覆盖及静态边界，不是运行验收、恢复或性能证明。**


<a id="computed-join-partition-audit"></a>
### 第三包 computed 输入与分区沿用复核（2026-12-07）

已读 native_rdd_planning.cpp 的 is_computed_join_input、join_key_ordinals、join_input_hash、qualify_join_inputs，以及 native_rdd_execution_regions.cpp 的验证和父级收集。未编译/运行、未复核全部上游 Join 语义或现有测试报告。

| 路径 | 当前资格及交接 | 剩余边界 |
|---|---|---|
| 原 Shuffle reader | SHJ 使用真实 NativeShuffledPlanningRDD 或其上的一层列投影；SMJ 可再经过既有 Filter/local Sort 等窄依赖 | 保原精确键、查询服务、完整Hash族、reducer域与输入位置检查。 |
| Window computed 输入 | 符合键和布局约束的 Window 输出可供 SHJ/SMJ 消费，见[Window 消费者合同](#native-window-join-consumers) | 依原窗口输入域和完整实际输出布局；不是任意computed算子。 |
| Aggregate computed 输入 | 仅 sort_merge 分支识别 NativeAggregatePlanningRDD | SHJ 不据该分支取得聚合computed资格，不能通过取消Exchange准备来强行接纳。 |
| 同键嵌套 Join | 仅 sort_merge 分支识别实际 NativeJoinPlanningRDD，且内部必须为 InnerLike SortMergeJoinExec | 下层SHJ、非Inner SMJ等不在此computed分支；“嵌套Join全部缺”与“全部支持”均不符合源码。 |
| Hash/布局事实 | join_key_ordinals 要求实际直接AttributeReference/ordinal及获准native类型；join_input_hash匹配完整同序tuple、实际分区数、native输出layout | 路由子集、错序/缺键、别名类型/未知Hash族不放宽；Single域沿原完整输入合同。 |
| RDD→EP | validator仅对非computed侧调用validate_shuffle，computed侧保实际OneToOne父及同族Hash；collector用scoped_visit(actual input)，reader侧用shuffle_producer | 已有统一collector接线，无需为认定“旧backend只收reader”另建执行图；实际各输入域仍需匹配运行证据。 |

**旧结论处置。** 在非 computed 输入分支，普通 SHJ 的实际 Shuffle reader 和配对 reducer 域要求继续有效。列投影由真实窄依赖 RDD 传入并核对原 Shuffle 键。SMJ 沿用已有 computed 输入处理。

**下一执行项。** 在原物理准备任务下核这两个SMJ输入域的实际producer、物理属性与已有正式compile/Worker断言，确认“源码已接但缺证据”或实际缺接缝；现有 Window 之外的 SHJ computed 扩展保留独立范围。未完成该组合核查前不新增算法、强制Exchange或测试，也不将本包升级为集成闭合。


<a id="smj-computed-consumer-audit"></a>
### SMJ 聚合与嵌套输入消费者复核（2026-12-07）

沿 [ShuffledJoin](../../modules/query/execution/src/joins/shuffled_join.cpp) 的 Inner PartitioningCollection、[SMJ](../../modules/query/execution/src/joins/sort_merge_join_exec.cpp) 的输出排序及前节 NativeJoinPlanningRDD computed 资格，物理属性可传到既有真实输入认证。native_rdd_execution_regions 验证 actual physical child、实际 OneToOne 父、同族完整Hash与普通桶映射；computed父级进入 scoped_visit(actual left/right)，保留上游计算及其输出schema，未被旧reader替换。Aggregate父另沿原aggregate region的scoped_visit(parent)收集。故这两种输入已有生产接线，不能按旧双reader门禁重写。

| 证据层 | 本次已读范围 | 本次结论 |
|---|---|---|
| 物理属性 | shuffled_join.cpp、sort_merge_join_exec.cpp；native_rdd_planning.cpp 的 computed域、精确Hash及键ordinal | Inner SMJ的分区候选与排序有来源；后续需完整证明才能通过，不从物理属性声明直接推断执行成功。 |
| EP交接 | native_rdd_execution_regions.cpp 的 Join验证、OneToOne父和computed/reader分流；Aggregate父收集 | 同一collector保留真实computed生产者和子图，尚未据静态路径证明任意聚合/Join嵌套均可执行。 |
| 已有相邻断言 | native_join_rdd_test.cpp 的直接reader SMJ/Right-Full及Window computed；native_gather_rdd_execution_test.cpp 的两表SMJ与三表post-DP SHJ；native_aggregate_rdd_execution_test.cpp 的聚合阶段/Hash输入 | 各自限定范围继续复用，三表SHJ或Window computed不能代替本两条精确输入路径的证据。 |
| 精确组合证据 | 本轮读取上述文件及native_read_planning的Join/Window组合，尚未定位Aggregate→SMJ与Inner SMJ→SMJ完整专用Worker断言 | 标为待核实证据，非确认缺实现、非确认全仓无测试；未运行，未审全部夹具及历史报告。 |

**第三包当前出口。** 已核生产者资格、物理属性和EP父交接；没有确认需要改动的生产缺陷。聚合及Inner SMJ computed两条精确组合的既有覆盖仍待定位，不提升整包为模块/集成闭合。SHJ computed扩展仍是独立范围，不以本核查授权扩展。

**下一项及最小范围。** 先沿原测试注册及原Join/聚合owner查找上述两条精确组合，读实际断言而非标签；找到则记录复用。若仍无匹配断言，最小后续是扩展现有SMJ夹具，使用同键聚合父/同键Inner SMJ父各一条，断言无多余Exchange、真实父计算与完整行袋，同时保留不兼容键必须新Shuffle的反例；先确认夹具范围后编写，继续不编译或运行。此处是补证候选，尚未新增测试或改生产资格。


<a id="smj-computed-coverage-plan"></a>
### SMJ 精确组合的注册与夹具对账（2026-12-07）

已沿 modules/query/tests/registration/main.cmake 确认 native_sort_merge_join_rdd_execution 使用 native_gather_rdd_execution_test --merge-join；Semi/Anti/LeftOuter 各自使用原相邻入口。run_left_join/compile_join 的 SMJ检查要求 count==1，输入是两表；run_join 的三表 CBO另走PostCBOHashHint。native_join_rdd_test 的直接backend调用分别为直接Shuffle父和Window父，不能充当Aggregate/Inner SMJ computed父的执行见证。native_read_session_test 的三表同键夹具止于executed_plan，不枚举来源，不进入to_rdd/EP/Worker。已读这些断言及注册，未穷尽全部仓库夹具和历史报告，未运行。

**已定位的覆盖缺口。** 在上述相关注册及夹具中，没有匹配本两条精确computed输入的完整证据。生产接线已有，当前登记为补证范围；没有确认产品缺陷。既有两表SMJ、Window输入和三表SHJ各自保留，不把它们改名算作本范围完成。

**下一代码包。** 在现有SMJ网络夹具内复用来源、双Worker、独立DuckDB EXCEPT ALL oracle和artifact重放，补同键聚合结果→SMJ、同键Inner SMJ结果→上层SMJ两条。每条必须在实际RDD检查computed_input及真实父，在EP检查完整来源/字段与读域，证明已有分区不被不必要Exchange替换；更换上层键的反例沿必要新Shuffle执行。覆盖NULL、重复和空输入时沿既有数据夹具，不添加新协议或调度机制。先读取原查询构造/Task编译路径后编写，若生产路径出现资格阻塞再定位并记录，不能只放宽门禁。用户当前限制不编译、不运行，写成源码完成待验证。Aggregate与嵌套SMJ逐条交付并记录，Worker断言未运行时不关闭集成验收。


<a id="smj-computed-cases-implementation"></a>
### SMJ computed 组合断言源码交付（2026-12-07）

前节补证包已在原 native_gather_rdd_execution_test.cpp 中写入 compile_computed_merge/run_computed_merge，由既有 --merge-join/native_sort_merge_join_rdd_execution 调用，沿原180秒及资源配置，不新增入口。实际 NativeQuery 派生块构造 grouped COUNT 或 Inner Join，使用原 MERGE hint、Session、四分区准备、RDD和lowering；广播与AQE显式关闭，非默认阈值/AQE组合证明。

每种父级包含同键、改变上层键和运行时过滤为空三种场景，各用同一冻结制品执行及重放。断言 actual NativeJoinPlanningRDD.computed_input、聚合/Join真实父类型、分区域、必要属性校验、输出ExprId/类型/nullable及EP validation。换键场景要求新增Hash Exchange且实际computed父改为reader，正常同键场景保持actual computed输入。双Worker结果按独立原文件SQL双向EXCEPT ALL对照，选中Task身份与声明域逐项对应，规划owner关闭后runtime弱引用释放。额外(2,4)右侧数据使换键结果非空，预期行数另查正常非空与空输入为零，保原重复/NULL数据。

本轮只写断言，未编译、未运行测试或文档runner，不宣称两条消费者已通过执行验收。初轮独立静态审阅发现换键预期恒空，已修夹具并完成增量复核，未发现剩余可操作问题。审阅使用共享checkout只读源码，无独立源码副本或运行环境隔离；不能用静态复核替代运行证据。生产实现与资格未修改；实际Stage/schema/layout/空域是否通过仍待后续授权验证。下一步从本包源码静态复核发现的问题收敛，之后按路线图继续第三包剩余物理准备范围。


SMJ 集成验收以实际 prepared PP 的输出 ExprId 核对 lowering 交接，并以分析后的公共 Schema 核对列名、类型、可空性与顺序。同名冗余别名可在逻辑优化中合法重绑，依据为固定 Spark 4.0.1 的 [RemoveRedundantAliases](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L566)。编译次数以 lowering 为边界，独立于 RDD 构造时的 Sort 绑定会话。两表专项检查两侧来源、Join 和实际保留的上层 Project／Filter 各编译一次，并保留两个 Shuffle Map Stage 和一个结果 Stage 的断言。嵌套输入仍按上文规则核对换键时的额外 Exchange，结果继续以独立 DuckDB 双向行袋核对。

<a id="rdd-ep-identity-boundary-audit"></a>
### 第四包 RDD→EP 身份、融合与边界对账（2026-12-07）

已读 lower_native_rdd_execution→NativeRDDGraphCompiler、native_rdd_execution_regions及rdd_graph的attachments/column_binding/read_domains，并追踪原生有序Inner Join血缘生成/恢复。只读源码及相关测试断言，未编译、运行或复核历史报告。

| 合同 | 当前实现与已有覆盖 | 保留范围 |
|---|---|---|
| 来源与计算身份 | collector按实际RDD与evaluation scope去重/防环，要求同Context/services；computed父级和真实Shuffle producer分别收集。native_rdd_execution_test已有重复来源、Union cutoff、foreign Partition与字段ordinal断言 | 同一物理来源的重复读取不可据文件名合并；未知scope/跨owner/缓存checkpoint等不凭结构相同放行。 |
| 公开字段与实际载荷 | attachments从root实际输出生成public schema和ExprId；column_binding核实际reference、Hash/Sort/聚合state类型；business/storage layout独立校验 | nullable/qualifier适配不代替实际输入证明；新增SMJ网络源码核输出身份/类型，但未运行。 |
| 窄融合与cutoff | collector仅沿已认证P/F/local链收steps；Sort/Limit、Window、聚合、Join等边界按实际producer和分区语义截断 | 不是所有OneToOne都可融合；已有Union/Coalesce、Sort/Limit/Expand组合及Window cutoff测试复用。 |
| Shuffle与Task读域 | ReadDomainBinder按真实Shuffle handle/buckets/family/input schema发布map输出和reader端口，requested read按region/port关联；attachments检查真实物化数量 | 原gather/hash及三表CBO网络已有map/reducer/端口/完整读取域/selected断言；错桶/缺字段/外来来源不得靠诊断元数据补证。 |
| 有序Inner Join输出血缘 | native_rdd_planning_compile在HashOutput且普通Inner ordered Join时传retain_lineage；fragment_serialization生成ordered_inner_join_lineage，仅追可见真实routing key，restore重新计算并比较 | 该限定能力已经存在，不能继续用“全部有序Join无输出血缘”描述当前实现。Left/Right/Full/existence及未请求HashOutput的路径不据此自动获得相同证明。 |

**与第三包结论的关系。** prepare_native_grouped_final_inputs仍在SMJ→Partial→Final且已有grouped route的形状补真实Exchange，其注释“ordered fragment不发布输出lineage”比当前codec的限定HashOutput能力更宽。当前源码事实是“该准备路径仍补物化”及“普通Inner ordered Join可按需输出受限lineage”同时存在；尚未核明FinalAggregate编译请求是否能直接消费这一能力。本轮不认定Exchange冗余，不移除准备，不把注释当不可变架构限制。下一步只对这个精确接缝核HashOutput/FinalAggregate请求、codec格式和分组键映射，再判断是否存在可独立交付的兼容适配。

定位依据为 [collector](../../modules/query/integration/src/native_rdd_execution_regions.cpp)、[公开输出/制品附件](../../modules/query/integration/src/rdd_graph/attachments.cpp)、[列绑定](../../modules/query/integration/src/rdd_graph/column_binding.cpp)、[读域](../../modules/query/integration/src/rdd_graph/read_domains.cpp)、[Task编译请求](../../modules/query/spark_task/src/native_rdd_planning_compile.cpp)、[血缘生成](../../modules/query/native_fragment/src/fragment_lineage.cpp)、[序列化](../../modules/query/native_fragment/src/fragment_serialization.cpp)及[恢复](../../modules/query/native_fragment/src/fragment_restore.cpp)。

**本轮出口。** 身份、cutoff、Shuffle和公开输出已有实现及限定断言，未发现可直接修复的生产身份丢失。SMJ输出lineage与grouped Final物化接缝为具体待核实项；完整第四包不因静态核对升级集成闭合。保持不编译、不运行约束，现有测试直接复用。


<a id="smj-local-final-proof-audit"></a>
### Inner SMJ→local Final 证明链复核（2026-12-07）

本轮静态追到完整请求链：无Shuffle Final的phase binding先验证真实Partial producer、group/input buffer身份、实际同分区和group Hash；input_analysis对多分区local Final调用retain_window_input(parent)，递归经Partial的inherits_group_hash、窄链到真实Inner SMJ，登记keyed_outputs；编码选KeyedEncoding::Chain，compile_native_keyed_chain_lineage对普通非aggregate父使用HashOutput，对聚合用FinalAggregate；Inner ordered serializer按实际routing key生成output_lineage，Worker恢复重算并比较，FinalAggregate另附聚合group lineage。已有请求能力并非缺少另一个codec或新协议。

prepare_native_grouped_final_inputs仍在更早阶段为SMJ形状插入Exchange，因而普通查询可能根本不进入上述local Final分支。当前事实是保守物化与可用的限定证明链并存；本轮只修该函数过宽的旧注释，行为未改。未核完整固定Spark/DuckDB相关源测试、未编译/运行，不能据静态请求链认证所有Native tuple布局或删除后的结果，也不宣称减少Exchange带来实测性能收益。

**最小适配候选。** 仅对普通Inner SortMergeJoin→P/F/local Sort→Partial→Final且现有grouped route匹配的形状，考虑保留原local Final路径；Left/Right/Full/existence等其它Join继续原处理。先按机制变更要求复核固定上游AggUtils/EnsureRequirements及本地aggregate tuple/Worker消费者，再在现有聚合夹具补默认/关闭优化、同键/不兼容键、NULL/重复/空、实际Exchange与oracle断言。若任何布局证明缺失，定位原边界而非取消校验。该项当前为已核清接线的适配候选，尚未实施，不新增执行阶段或协议。第四包其余既有身份/读域合同不因此重做。


<a id="inner-smj-local-final-implementation"></a>
### 普通 Inner SMJ 分组的 local Final 适配（2026-12-07，源码待验证）

本轮按前节最小范围修改 prepare_native_grouped_final_inputs：实际Final/Partial形状和grouped Hash route仍先核对，仅对普通Inner SortMergeJoin跳过额外物化；非Inner仍保原Exchange。已有EnsureRequirements、native aggregate phase binding、完整状态/分组identity、同分区及Hash证明不变；local Final的input_analysis递归请求现有Partial/Inner Join血缘，Worker按实际原生图重算并比较。未新增函数内核、状态编解码、协议或执行阶段。

**固定源码依据。** 实读固定Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 AggUtils.scala::planAggregateWithoutDistinct（Partial输入buffer及Final分组/offset）、EnsureRequirements.scala::ensureDistributionAndOrdering（分布满足时保child，随后补缺排序），以及EnsureRequirementsSuite的兼容Hash/重复键/不兼容重分区和Single场景。采用其属性已满足则复用、必要分布/排序不可跳过的语义。DuckDB仍持有原生聚合状态与计算，本轮阅读固定2.0.0 physical_hash_aggregate.cpp的Combine/Finalize/GetData入口，未迁移或修改这些内核，也未完整重审DuckDB聚合测试。与Spark保留的差异为本项目实际native lineage/state/layout资格，以及非Inner的保守物化边界。所有上游测试均未运行。

**断言与完成边界。** 原 --merge-join/native_sort_merge_join_rdd_execution 夹具新增SMJ→grouped COUNT五场景，同键默认/可选清理关闭、运行时空、改变分组键、LeftOuter（清理关闭）及各自制品重放。默认允许原Hash→Sort优化合法生成Complete；可选关闭必须走实际Partial/local Final；不兼容键和LeftOuter保实际Final Shuffle。检查actual producer/phase/group Hash、公开输出身份/类型、EP validation、两输入Hash Exchange与必要第三Exchange、声明Task选中域、owner释放，以及独立DuckDB SQL的NULL/重复/空行袋。保原资源/180秒入口，不宣称运行开销或性能收益。

范围为普通Inner SMJ、既有scalar键/COUNT/真实native来源与phase资格；额外Join类型、复合/复杂分组及新函数族没有据本夹具获执行认证。源码完成，未编译、未运行任何测试/runner，parent集成验收保留。独立静态审阅采用完整tracked源码加完整diff的单独快照，同机器；覆盖local Final/Complete绑定、递归血缘、聚合编码及Join/聚合计算边界，未发现范围内可操作问题。未独立复核上游源码、未编译或运行，不替代端到端恢复/结果验证。

<a id="generic-set-scope-producer-occurrence"></a>
## generic set-scope 的 producer occurrence 待核查

**待核实（L2，证据缺口）**　2026-12-14 本地制品（lemo 摘要前缀 `ff8215b88f1f`）的 `pg_native_set_scope` 五个具名用例均通过，包括原失败涉及的 `correlated_intersect` 和 `correlated_union_distinct`。该报告的整体结果为失败。不能据此判定当前制品的执行结果或三类历史拒绝的根因。

`8ebf47dff` 的[场景矩阵](../../scripts/pg_resident_additional_read_cases.py)在 generic/custom 两种模式下核对四组参数的 Describe、执行描述和结果行袋。[字段绑定](../../modules/query/integration/src/rdd_graph/column_binding.cpp)仍按 ExprId 校验真实输入。后续核实应把原失败坐标对应到实际生产者、NULL 键和空输入分支，分别核对字段身份和输入域证明。

**历史复现**　`pg_native_set_scope` 的 `force_generic_plan`、query index 1、参数 4，在包含 MATERIALIZED CTE、相关 EXISTS 和 INTERSECT 的执行中返回 0A000：`native pass-through field has no actual producer occurrence`。拒绝位置是 `modules/query/integration/src/rdd_graph/column_binding.cpp` 的输入 occurrence 校验。准备/Describe 已返回 COUNT 的公开类型，实际执行尚未形成合法 producer 证明；不能以相同名称或载体类型替代 occurrence。PG UT 补强候选与恢复 HEAD `fe2a0a148` 的五个前端生产文件的控制制品均复现同一错误。

当时的夹具执行 generic/custom × 4 query × 4 value，共 32 个独立组合，候选与 HEAD 五文件控制制品均为 20 通过、12 失败，失败坐标、SQLSTATE 与消息一致。query 1 的参数 4/0/2（两种模式共 6 项）为上述 occurrence 错误；query 1 的 NULL（2 项）为 `native Join requires the same qualified native Hash family on both inputs`；query 2 的 0/NULL（4 项）为 `native broadcast input requires a positive uncached actual native producer domain`。报告为 `runs/pg-ut-baseline-matrix/report/report.html`，两份原始矩阵分别为 `runs/pg-resident-yl2vo97h/native-set-scope.json` 与 `runs/pg-resident-dbx2h8mh/native-set-scope.json`。三类拒绝尚未证明有同一根因；后两类需分别核查 NULL/空输入下的 Hash qualification 和实际 producer domain，保留各自校验。
