# Spark Stage：结构对应与元数据合同

本页维护固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的Stage结构、StageInfo/RDDInfo/TaskLocation及对应接缝。上游逐文件定位归[固定索引](spark-porting.md#runtime-scheduler)，运行输出权威归[现有Shuffle交接](rdd-core.md#shuffle-dependency-port-map)，规划引用图寿命归[既有门槛](spark-aqe.md#planning-graph-lifetime)，运行Stage/Job退出边界见[本页核查](#runtime-job-lifetime)。[永久 Stage 节点与工厂](#stage-core)已用于原生 Job。结果交付、Exchange 准备和[广播构建](#native-broadcast-collection-job)共用原有 DAG。通用 Spark 应用宿主和任意 `submitMapStage` 提交仍超出这些入口的范围。

查询执行时，先看[真实 RDD 如何确定父 Stage](rdd-core.md#native-rdd-stage-handoff)，再看[登记与结果发布](#native-result-job-handoff)及[FetchFailed 后的补算](#native-fetch-recovery)。

## Stage主干逐项对应

| 固定源码实际读取 | 当前结构 / 必要适配 / 下一步 |
|---|---|
| scheduler/Stage.scala全文 | 源id、RDD、numTasks、parents、firstJobId、CallSite、resourceProfileId、jobIds、failedAttemptIds、nextAttemptId/latestInfo均需保留；[Stage永久节点](#stage-core)已接，原生 Stage 观察执行轮次，实际推进和恢复由 master 的 [DAGScheduler](#native-task-submission) 负责 |
| Stage.scala:84–85及StageInfo.scala:96–123 | 初始info存在且attempt=0，metrics默认null；不要求先伪造TaskMetrics才能构造源初始观察记录。fromStage必须汇集RDD自身与窄祖先RDDInfo、父Stage ID及可选shuffle ID，[工厂已接通](#stage-core)，消费真实RDDInfo；缺来源/provider的路径仍拒绝 |
| Stage.scala:100–115 | makeNewStageAttempt必须new真实metrics→register→更新latestInfo→递增attempt；首次skip仅0→1且不创建metrics/info。[真实metrics注册与attempt顺序已接](#stage-core)，注册/工厂失败不发布新info或递增；不代表Task实际采集已接 |
| ShuffleMapStage.scala全文、MapOutputTracker.scala:956–970 | 实际类没有outputLocs字段，旧注释不是实现。可用数/缺失map来自tracker，未注册时返回全map域；适配必须查询现有唯一OutputTracker事实，不新增选择账本或把pendingPartitions当输出事实 |
| ResultStage.scala全文、ActiveJob.scala全文、DAGScheduler.scala:1711–1716/1963–1967 | missing返回结果output索引，真正RDD分区为partitions(outputId)，不能在子集任务中混用；Stage.numTasks与RDD.numPartitions不同。[真实ActiveJob与两类Stage已接](#stage-core)，Job完成数组按原目标域初始化，此处的节点证据只覆盖结构，实际 Job 提交和结果回调见[结果交接](#native-result-job-handoff) |
| DAGScheduler.scala:898–910 | Stage持ActiveJob、ActiveJob持finalStage；退出时源scheduler删除索引/集合并解除回链。正常cleanup确实拆环，但停服/异常不能据此推定同样闭合；须先按[运行图退出核查](#runtime-job-lifetime)确认C++适配，再落运行引用；元数据记录不建立此环 |

已核读DAGSchedulerSuite.scala的SPARK-32920（4064：skipped metrics=null）、复用Shuffle fetch恢复（1825：新attempt metrics非空）、缺失map/result（3556–3563）及独立map stage/共享job主题。没有执行JVM suite；尚未找到直接覆盖非连续结果分区[2,5]的测试，索引职责由实际ResultStage/ActiveJob/ResultTask构造及完成处理核实，不捏造该用例已跑。

## StageInfo、RDDInfo和TaskLocation

[StageInfo](../../modules/query/scheduler/include/lemo/scheduler/stage_info.hpp)与[TaskLocation](../../modules/query/scheduler/include/lemo/scheduler/task_location.hpp)归标准库`lemo_scheduler_core`，只依赖`lemo_rdd`；[RDDInfo](../../modules/query/rdd/include/lemo/rdd/rdd_info.hpp)及[DeterministicLevel枚举](../../modules/query/rdd/include/lemo/rdd/deterministic_level.hpp)归`lemo_rdd`。源码/CMake禁止这些库引入全局规划、角色或DuckDB执行依赖。TaskMetrics/AccumulableInfo已有真实永久类型；[CallSite与RDDOperationScope值结构](rdd-core.md#rdd-provenance)已迁入；[创建捕获及RDDInfo工厂](rdd-core.md#rdd-info-factory)已接，[原生 Job 编译](#native-result-job-handoff)已读取真实来源，scope JSON 仍单独受限。

| 源码 / 已接合同 | 保留差异与未接边界 |
|---|---|
| StageInfo.scala类全文 | 保留全部构造字段、RDDInfo/metrics引用、locality分组、父ID、可选shuffleId、resourceProfile与push字段；submission/completion/failure独立optional。完成时间存在才terminal，reason存在才failed；空reason仍为failed。stageFailed写系统epoch毫秒，push setters不执行后端动作或加源外门禁 |
| RDDInfo.scala类字段/isCached/compare | name/storageLevel及缓存计数可变，原id/分区/父ID/callsite/scope/determinism保留。isCached按已观察字节和cached分区数判断，独立于存储意图；Long和Int运算按源环绕，避免C++有符号溢出。Scope的None与Some(null)独立 |
| RDD.scala末尾DeterministicLevel完整枚举 | 保留DETERMINATE/UNORDERED/INDETERMINATE及0/1/2顺序；只定义元数据值。[RDD基类传播](rdd-core.md#rdd-properties)已接；可靠检查点特例、具体RDD额外规则及[Stage.isIndeterminate](#stage-core)已委托真实RDD属性，故障接纳仍未接，禁止以构造缺省值代替真实RDD性质 |
| TaskLocation.scala全文 | 保留三种位置类型、大小写敏感prefix、executor首个下划线切分及剩余ID、case类型/字段相等、文本重建。无源外非空host/ID验证；只提供偏好描述，不执行Worker选择或作为硬放置条件。Scala Product反射/JVM对象编码不移植 |

C++构造的默认可选字段位于必需resourceProfileId之前时，调用方显式传空值以保留源参数顺序。容器拥有不可变字段快照，指向RDDInfo等对象的引用保持身份。StageInfo完成字段是监听元数据，不是Attempt接纳、输出已选或发布成功的依据。

[stage_metadata](../../modules/query/rdd/tests/stage_metadata_test.cpp)覆盖三类location及解析/非法格式/空字段、RDDInfo完整字段及缓存观察/compare溢出、完整StageInfo字段、初始空metrics、四种状态组合、空失败原因/真实毫秒时间、引用身份和元数据setters。直接采用TaskSetManagerSuite.scala:1248–1253的location oracle、JsonProtocolSuite.scala的构造字段，以及DAGSchedulerSuite.scala skipped/null metrics断言；未移植JSON codec、Job调度或上游suite。

## 待办、影响与完成条件

以下为 Stage 节点移植阶段记录的待办。后续生产登记与终态清理进展见 [Native Result Job 接缝](#native-result-job-handoff)。

- **节点与宿主的分工** [RDDInfo.fromRdd](rdd-core.md#rdd-info-factory)已消费真实构造来源、存储/性质getter及当前环境配置；scope JSON和未安装来源/类名/配置角色仍拒绝。[StageInfo.fromStage和真实Stage/Job节点、attempt已接](#stage-core)。原生 Job 已在既有 DAG 登记并读取 OutputTracker 的选中分区。该视图不改变[旧轮次事件的接纳条件](#native-fetch-recovery)。
- **运行图寿命：** Stage↔ActiveJob继续受[本页退出门槛](#runtime-job-lifetime)约束，规划图则仍归[原门槛](spark-aqe.md#planning-graph-lifetime)。不能随意改weak、把停服通知当作拆环或默认引入collector；未确认的方案不启用。
- **非阻塞细节：** RDDInfo.toString所需固定Utils.bytesToString formatter未核实/移植，当前明确抛错；归runtime元数据展示，完成须核对源formatter及边界oracle。Source Event/JSON编码、额外metrics显示等归原模块，不要求本批补齐；不得把显示字段当持久恢复协议。

RDDInfo工厂所需的barrier与基类确定性传播已具备[独立源码合同](rdd-core.md#rdd-properties)；[构造捕获、擦除存储视图与配置/工厂](rdd-core.md#rdd-info-factory)已接。原生 Job 记录实际 RDD 及窄祖先，不能用记录构造的默认值代替 RDD 属性。

Stage真实metrics注册的前置[AccumulatorV2](rdd-core.md#accumulator-core)和[TaskMetrics完整指标结构/注册](rdd-core.md#task-metrics)已具备独立源码合同。[Stage.makeNewStageAttempt](#stage-core) 已接真实注册。对携带指标的原生结果，[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 调用 NativeJobExecution::prepare_task_metrics，按来源 Stage 类型交给已安装的适配器。注册成功本身不能证明每项 Worker 指标都已采集。


<a id="runtime-job-lifetime"></a>
## 运行Stage/Job：正常退出与停服的不同合同

**状态：用户已确认终态显式清理方向；EventLoop退出基础已移植，native Result Job的正常及派发前取消终态清理已有限定运行证据，完整application停服/mapJob等仍未闭合；适配见[当前接缝](#native-result-job-handoff)，源节点见[Stage core](#stage-core)。** 本节固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读Stage.scala、ResultStage.scala、ShuffleMapStage.scala、ActiveJob.scala、JobWaiter.scala、DAGScheduler有关登记/cleanup/cancel/stop/error出口、DAGSchedulerEvent及util/EventLoop.scala；测试核读DAGSchedulerSuite的相关分支和EventLoopSuite全文。主线程复核了下表关键原文；本节原取证未运行JVM调度实验；后继native运行范围见当前接缝。路径均相对core/src/main/scala/org/apache/spark。

| 实际源码 | 原行为 / 对C++适配的约束 |
|---|---|
| ResultStage.scala:41–55；ShuffleMapStage.scala:33–35,49,68–78；ActiveJob.scala:45–63 | ResultStage保留一个activeJob；ShuffleMapStage保留多个mapStageJobs，同一Stage可服务多个Job；ActiveJob保留同一finalStage。不是两个互不相干的快照 |
| DAGScheduler.scala:838–849,858–911 | 登记本Stage及ancestor的jobIds/jobIdToStageIds；cleanup只移除本job，无其它job才清stage索引/集合，最后对job.finalStage原对象removeActiveJob。不清job.finalStage或parents，也不克隆Stage |
| DAGScheduler.scala:1963–1971,2693–2699,3102–3109 | 正常result/map完成进入cleanup；map success先listener.taskSucceeded再cleanup，listener抛异常可使cleanup未执行而转onError，不能只测正常通知 |
| DAGScheduler.scala:2978–2987,2997–3006；DAGSchedulerSuite.scala:928–981 | 后端不支持kill时取消被推迟：不先报失败或cleanup，任务仍可正常完成。不能在“收到取消请求”时强行撤销活跃Job/Stage持有 |
| DAGScheduler.scala:1298–1314,3112–3127,3232–3234 | 停服onStop通知jobFailed、结束running stages并投递JobEnd，但该函数没有cleanupStateForJobAndIndependentStages、清索引或removeActiveJob。故正常cleanup的证据不覆盖停服 |
| DAGScheduler.scala:1140–1145,3222–3229 | onError尝试doCancelAllJobs后异步stop；cancelAll只从runningStages.firstJobId枚举，然后clear activeJobs/jobIdToActiveJob。不能把清这两个容器当作所有登记Job的原对象回链均已解除 |
| JobWaiter.scala:30–35,52–54；DAGScheduler.scala:1244–1259 | Job持listener，真实JobWaiter持scheduler，cancel即使完成后仍可向scheduler投递；tag cancel的promise还可将原Job序列交给外部。外部句柄与scheduler/job/listener根不可忽略，不能全局weak化 |
| DAGScheduler.scala:2438–2465,2520–2542,2560–2565；DAGSchedulerEvent.scala:125–130 | push定时/RPC闭包及队列事件持Stage，取消未保证移除全部late callback；finalized事件可在finally中投递。停服请求不等于所有异步访问已退出 |
| util/EventLoop.scala:45–63,77–110；EventLoopSuite.scala:111–133,192–279 | stop幂等，存在从event thread/onStart/onReceive/onError内stop的源路径；队列允许非空退出且源码未清队列。C++不能无条件join自身，也不能把EventLoop.stop当作已经围栏所有外部RPC/future |

**直接重复提交同一final map Stage的登记前提待核实：** DAGScheduler.scala:470–491命中既有ShuffleMapStage时直接返回；全文件中updateJobIdStageIdMaps的外部调用只有新建map/result Stage的533、662行，而handleMapStageSubmitted:1437直接读取jobIdToStageIds(jobId)。因此不能假定两次直接submitMapStage会给同一final Stage补齐两个Job的登记，也不能据此推导cancelAll遗留第二个Job回链。DAGSchedulerSuite:2612–2639证明map Job与下游result Job共享祖先Stage；2684–2752是不同dependency的map Jobs加下游result Job及FetchFailed，不证明两个Job直接并发提交同一个final map Stage。该分支的实际入口、错误及期望尚无执行证据；移植前保留为待核实，不静默补登记或宣称Spark存在已复现缺陷。已确认的停服清理适配仍依据上表实际stop/onError出口，而不依赖这个未成立的反例。

### 已确认适配方向与可观察差异

采用由**既有运行scheduler**负责终态持有清理的方向；用户已明确接受停服后旧Stage回链被移除。规划图仍单独评估，不能把运行对象直接交给尚未采纳的PlanningHeap。生产双向登记及解绑由 [NativeJobExecution](#native-result-job-handoff) 统一管理，外部保留的 Job 和 Stage 仍可持有其正向引用。

1. 活跃期、共享Stage、正常cleanup及no-kill取消保持上述固定源语义；OutputTracker、Attempt选择、DuckDB内存/IO与Shuffle物化职责不变。
2. 进入最终停服时，先禁止新登记/调度，围栏并等待相关异步访问达到可释放边界；event thread内发起停止不得join自身。具体运行设施、late callback及队列释放必须沿已有owner实现，不新增第二份执行有效性状态。
3. 在该边界后，对**所有仍登记Job的快照**解除其原finalStage的回链并清理剩余索引，而不是仅遍历running firstJobId。快照须在丢失索引前捕获原Job，并核对Stage真实回链以覆盖异常取消已清activeJobs的情况；它是清理输入，不新增登记或接纳权威。多Job共享和listener异常不能跳过后续项；清理也不清除外部仍持有的Job.finalStage、Stage.parents/RDD或已交付结果。
4. **已确认的源差异：** Spark停服后若外部仍保留旧Stage，源码允许继续看到其旧Job回链；本适配会使该回链消失。它不是JVM GC的等价实现，更不是全图GC；Stage/Job/listener/scheduler及队列的其它持有边仍须逐项证明退出。这项确认不授权改变活跃期/no-kill语义，也不等于停止/异步围栏接口已经完成。

**验收与未决项：** 实施前明确停止状态发布、异步访问围栏、event thread自停及异常交付接口；源对象身份和共享/终态变更是本项验收，不以容器size为零代替。共享路径先以固定源已覆盖的map Job与下游result Job共享祖先、不同dependency的map Jobs共享祖先为依据，验证一方结束另一方继续；直接重复提交同一final map Stage须先补齐上段入口证据。还须覆盖no-kill后正常完成、map listener抛异常、stop/onError、外部保留job或stage、迟到事件与最后有效根释放，检查回链与weak/析构两个oracle。任意listener/resultHandler闭包、source等未穷尽引用不能声称已回收；引入时进入该owner的持有合同。DAGSchedulerSuite:5194–5203只检查集合，不是回链/析构证据；其测试event loop:78–90重写onError，不能当生产onError覆盖。

**Task主链路的另一个适配边界：** Task.scala全文已核读。run:95–169包含blockManager.registerTask、TaskContext建立、InputFileBlockHolder、plugin及memoryStore解卷内存清理；这些不能通过复制Spark单机内存管理器来实现。Task-local资源仍归DuckDB，serializedTaskMetrics/native codec、MetricsSystem来源和引擎完成/取消清理须给出实际适配后再启用run。TaskContext.scala:164–191的runTaskWithListeners要求原错误身份及suppressed listener错误同时交付；现有C++exception_ptr不能附加任意JVM Throwable字段，本次沿原ListenerError实现[拥有型本地附件](#task-error-attachment-adaptation)，首包按具名报告有限验证；不新增Task空实现或metrics provider，也不据此启用完整source Task.run。


<a id="native-result-job-handoff"></a>
<a id="native-result-job-接缝b已确认实现待验证"></a>
### Native Result Job 接缝

原生 Result Job 采用方案 B，由编译器提取静态信息，运行时使用当前计划。方案 A 要求执行期间持有完整 RDD，可能延长规划服务和私有 DuckDB 数据库的寿命。现有适配保留真实依赖、分区和来源信息，同时允许编译结束后释放规划图。

常规读查询从 [NativeReadPlanningApplication::compile](../../modules/query/integration/src/native_read_planning.cpp) 进入 `compile_with_recipe`。需要从 RDD 编译时，`lower_native_rdd_execution` 生成包含 `CompiledQuery` 的结果。[Job 编译器](../../modules/query/integration/src/native_job_compilation.cpp)沿实际 Shuffle 依赖核对最终 Exchange 的生产者。`CompiledQuery` 和 `QueryExecutionDefinition` 通过私有附件传递 Stage 映射与来源信息，不将附件编码进 Task 或执行计划的传输协议。SQLExecutionRDD 在构造时深拷贝 LocalProperties。

[NativeStage 输入](../../modules/query/scheduler/include/lemo/scheduler/native_stage_input.hpp)区分真实 RDD 与原生描述。编译时保存 RDD ID、创建位置、确定性、窄依赖祖先信息和实际默认资源配置 ID。跨 Context、Barrier、已设置缓存存储级别、已物化检查点及自定义资源配置均不在该路径支持范围内。`Stage.rdd()` 只适用于真实 RDD。

[NetworkCoordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 持有 DAG 和 [NativeJobExecution](../../modules/query/runtime/master/src/query/native_job.cpp)。Stage 推进、Attempt 分配和恢复始终由原调度路径负责。登记和结果交付按以下顺序进行。

1. **确定当前任务范围**　`DAGScheduler::submit_ready` 先准备并安装允许的 AQE 变更，再从同一计划快照构造 Task 工厂和 Stage 输入。安装中途失败按[原查询失败及排空规则](../design/master.md)退出，诊断可能看到已完成的步骤。初始计划不能替代当前快照，例如历史用例 `native_aqe_rdd_execution` 将 4 个分区合并为 1 个。
2. **派发前登记**　`before_begin` 核对快照及缺失任务集合，源 Stage 只观察 DAG 即将开始的轮次和缺失数。准备 Exchange 与广播构建分别登记相应 Job。纯 `ExchangePreparation` 在登记后跳过最终结果 Job，完成条件见[准备回执](#native-exchange-receipt)。常规结果 Stage 首次派发须覆盖完整任务域，此时才创建编号 0 的最终 ActiveJob。补算时清除借用的准备结果，沿用已登记 Job 和冻结编号。即使 Task ID 为 `[0, 3]`，完成标志仍按输出声明顺序使用连续的 outputId。
3. **准备与发布**　Stage 完成且 manifest 已选中后，还需下载或保留结果。发布前获取失败可沿 `dag.output_lost` 补算。准备结果时核对查询、快照、轮次和选中 Attempt。本地结果在暂存文件上计算摘要，随后在终态锁内改名、保存回执并提交。只有发布成功才结算文件结果 Job。监听器在锁外调用，异常单独记录为 action 失败，不撤销已发布结果，也不触发补算。发布后的读取故障由结果服务处理。表写入交接见下节。
4. **关闭查询**　取消请求、`dag.abort` 或 future 就绪都不能证明异步工作已经退出。查询持有运行图直至 `TaskSchedulerQuery::detach` 排空访问，随后 `close` 先解除全部剩余 Job 的登记和回链，再通知失败监听器。一次查询结束不会停止共享 TaskScheduler。

固定 Spark 的 Result 路径先记录 `finished(outputId)`，最后一项先 cleanup 和 JobEnd，再通知 listener。map Job 则先通知统计结果再 cleanup（DAGScheduler.scala:1963–2000、3102–3109）。JobEnd 与后续 listener 或 resultHandler 失败分开处理（DAGScheduler.scala:1993–2001、JobWaiter.scala:63–76）。本项目保留这层错误区分，文件结果还需满足上述发布条件。

历史验收覆盖范围按各报告区分。登记与生命周期核对项包括共享 Stage、no-kill、准备及提交异常、外部保留旧引用时的解绑、补算编号和监听器重入。登记单测不能证明完整应用级 submitMapStage、跨 Job 共享宿主或停服行为。

Native Job 的登记由 master 的 NativeJobExecution 统一处理。每个活动 Job 的登记项保存原 Job 和实际访问的 Stage 列表。列表同时用于遍历父节点和解绑，Stage.job_ids 去重并保留共享关系。登记先记录 Stage，再写入成员关系，分配失败时可沿已记录的列表回滚。正常结束和关闭也只删除本 Job 的成员关系，并解除最终 Stage 的回链。列表借用的 Stage 由 Job 的最终 Stage 和不可变父节点链保活。查询级 Stage 和输出仍按原有的恢复及退出规则管理。

Native Shuffle 的 `ShuffleMapStage` 在每次读取可用数或缺失分区前，统一检查原 Shuffle 生命周期和冻结任务域绑定。可用数由 `OutputTracker` 中当前已选的任务数决定，尚未选中的暂存输出不计入，物化就绪标志也不参与计数。切换 Job 时，若新 Job 未使用该 Exchange，跟踪器随选中记录保留上一次实际使用的计划定义，包含 AQE 已安装的任务修订。跨快照复用时先核对任务 ID 序列。全部可用时返回空列表，全部缺失时直接返回完整分区范围，部分缺失时按冻结顺序查询选中记录并核对缺失数。上层得到的是从零开始的分区序号，任务 ID 可以不连续。退休后即使输出完整也拒绝读取。

同一执行 Stage 的多个来源共享一个冻结的 Domain。master 在首次构造 Domain 时对照保留的计划快照核对任务和读取范围，换图时仍对照新快照检查已冻结的 Stage。各来源的 NativeStageInput 在构造时检查任务 ID 唯一性并保存分区数，读取分区数时只检查绑定是否仍有效。来源各自保留 Stage、轮次和指标。创建 Stage 时检查一次绑定，观察新轮次时在注册指标前和生成 StageInfo 时分别检查，避免为已失效的绑定注册指标，也避免在注册期间失效后发布新轮次。输出是否可用仍由原输出跟踪器判断。

NativeSparkContext 以 SparkConf(false) 通过默认 ResourceProfile 工厂取得实际配置。StageInfo 的指标工厂向真实 Context 注册累加器，cleaner 可按宿主配置为空。原生 Stage 不能通过 make_new_stage_attempt、skip 或 get_next 自行分配轮次。退休后仍可读静态来源信息，动态输出查询受原作用域限制。

历史记录包括产品构建 prepared（57.5s）、中断后恢复的独立源码审查、15 项主验和两项补验。native_job 单测覆盖元数据，原 AQE 网络用例观察实际 Job 和回执。派发前取消排空、LocalFile 末端读取恢复、发布后重入取消、Remote retain 故障及 [Worker 运行中取消](#native-worker-cancel-evidence)各有独立记录。参见[路线图交接](../development/roadmap.md#native-result-job-account-handoff)与页末具名报告。

<a id="native-task-submission"></a>
### 原生 TaskSet 提交

[DAGScheduler::submit_ready](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 取当前计划中的缺失任务，可以直接构造请求，也可以传入按任务身份构造请求的工厂。`before_begin` 观察下一轮及缺失集合。`begin` 检查等待状态、父输出就绪和任务归属，递增 Stage 轮次与总尝试数，清除上一轮补报标记，再转入 Running。

[TaskSchedulerQuery::submit_tasks](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp) 接收执行轮次和 `RemoteTask` 请求，检查取消、查询与 Stage 归属、轮次递增及同一 Stage 是否已有活跃任务集。通过后登记 `TaskSetManager` 并唤醒调度器。此时尚不能判定 Worker 已接收或完成任务。提交抛出取消异常时 DAG 将 Stage 标为 Cancelled，其他提交异常标为 Failed。退役任务集的在途请求仍可占用资源，派发结果未知时的释放条件见 [master 的确认规则](../design/master.md#registered-submit-unknown)。

这里使用 master 的 `TaskSetSubmission`。下文的 [Spark TaskSet 描述](#task-set)保存上游字段和事件引用，其夹具不验证这条生产路径。

<a id="native-exchange-receipt"></a>
### Exchange 准备回执

[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 经 `run_exchanges` 等待指定根完成，取得各目标的当前物化快照，在终态锁内检查取消，再交给 [NativeJobExecution::exchanges_prepared](../../modules/query/runtime/master/src/query/native_job.cpp)。准备回执包含当前计划、物化快照和默认并行度，不发布 SQL 结果。

通知首个监听器前，执行器先检查计划对象、目标数和按 Stage ID 严格递增的完整目标集合。每个快照必须有有效代次，且仍是跟踪器中该 Stage 的当前物化对象。直接复用已有输出、没有新登记 Job 的目标也要检查。保留旧快照引用不能恢复已失效的选择。通过后逐个标记已登记的准备 Job 完成，解除登记，再通知对应监听器。

[Native Job 断言](../../modules/query/runtime/master/tests/native_job_test.cpp)中的 `exchange_preparation_handoff` 和 `ExchangePreparationChecksEveryTargetBeforeNotification` 覆盖准备与结果发布的区别、失效快照和多目标通知顺序。

<a id="native-fetch-recovery"></a>
### FetchFailed 后哪些分区需要补算

[Worker 的传输重试](../design/execution/shuffle.md#shuffle-retry-budgets)结束后，Master 按失败轮次、生产者身份和下游依赖决定补算范围。

1. **核对失败轮次**　[DAGScheduler::handle_events](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 只接纳与运行中 Stage、TaskSet 和轮次匹配的终态，忽略已被 AQE 淘汰的事件。先收集已成功的部分结果，缓存分区不可用走独立错误路径。有效 FetchFailed 达到[连续失败上限](../design/master.md#stage-retry-budgets)时 Stage 失败，否则转回等待。同一失败 TaskSet 和轮次的 `FetchFailureNotice` 仍可补报丢块，不再结算一次终态或扣减预算。
2. **核对丢失的输出**　[StageOutputTracker::input_lost](../../modules/query/runtime/master/src/query/stage_outputs.cpp) 根据输入定位父 Stage。共享读取核对快照、查询、端口、桶范围、按父任务 ID 升序计算的 map 序号、生产 Attempt 和 Worker incarnation，普通文件输入比对原 key 与 owner。已被替换的选择和紧凑空块不会触发撤销。输出已缺失时只返回父 Stage。越出绑定读域、父子关系不符或外部输入缺少生产者谱系时会报错。
3. **确定失效范围**　[OutputTracker::invalidate](../../modules/query/runtime/master/src/query/output_tracker.cpp) 只撤销仍匹配的 TaskIdentity，废弃相关物化状态。若仍需该生产者，只补算缺失分区。通常可以保留已完整选中的下游结果。以下三种情况会扩大撤销范围。

   - [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 已将生产 Stage 登记为版本化扫描依赖。
   - 生产 Stage 有多个直接消费 Stage。这里统计不同的 Stage，同一 Stage 多次引用只计一次。
   - 生产 Stage 中至少一个任务声明了多个输出端口。

   命中任一条件时，`DAGScheduler::output_lost` 先停用所有传递下游的执行轮次，再逐个清除任务集、将 Stage 置回等待并撤销其选中输出。已完成的下游也在此范围内。

4. **重新提交**　可恢复的 FetchFailed 终态即使没有撤销生产者，也会将消费者纳入[共享的 200 ms 窗口](../design/master.md#fetch-failure-coalescing)。同轮补报只有定位到待修复父 Stage 才会安排恢复。窗口覆盖相关 Stage 和依赖它们的下游，后续通知不延长截止时间。到期后从结果或准备中的 Exchange 反查仍需执行的 Stage，只提交缺失任务。遇到已完成或仍在运行的消费者就停止向上追溯，因为它可能已经读完输入。若执行期间又丢失分区，收集现有结果后仍须检查完整性，只有完整提交才清零连续失败轮次。

[DAG 生命周期测试](../../modules/query/runtime/master/tests/dag_lifecycle_test.cpp)对照了同一个丢块场景。父 Stage 的任务 0 丢失输出时，`CompletedOrdinaryConsumerDoesNotRequireLostParentToBeRecomputed` 断言已完成的普通消费者保留原快照，不再派发任务。`VersionedScanLossRevokesDescendantBeforeRepairingSelectedGeneration` 则要求重跑父任务 0 和消费任务，父任务 1 仍只派发一次。

其他断言见[丢块恢复用例](../../modules/query/runtime/master/tests/fetch_failure_recovery_contracts.cpp)、[Stage 预算与成功后重置](../../modules/query/runtime/master/tests/control_test.cpp)和[共享 Exchange 的重复丢块和迟到事件](../../modules/query/runtime/master/tests/exchange_reuse_recovery_test.cpp)。

### Native 表 action 的完成边界

查询发布和表写入交接分别校验成功条件，再由 NativeJobExecution 统一按计划中的任务顺序标记分区完成。查询物化清单及统计均按任务 ID 排序，准备回执时优先核对同一位置，顺序不同时按 ID 二分定位，并与输出跟踪器核对完整 Attempt 身份。最后一个分区回调前解除登记，空结果直接解除登记。分区回调抛错时将原异常交给失败监听器，后续回调仍继续执行，保留首个 action 错误。查询结果观察者在全部分区回调结束后收到发布回执和错误。

写入输入的 native Job 复用上述 Stage provenance、当前执行定义、选中 Attempt 与退出围栏；表输出绑定后重新验证定义，保持原 Stage/Task 域，不以新建 Job 或重算替代表写入交接。NativeJobCompilation 的 action 明确区分 Result 与 TableWrite，执行器核对 action 与末端输出合同一致。

表输出没有 Exchange 物化快照。`StageOutputTracker::find` 返回借用指针，表写入回执可以由消费者持有到跟踪器释放之后。因此 `prepare_table_result` 复制选中清单，回执持有独立的不可变元数据。这不延长表文件的保留期。

表 action 只在 Coordinator 的完整选中集合交接赢得取消围栏后完成，并传 NativeTablePartitionReceipt（dense outputId、原选中 Manifest、当前执行定义及实际 Stage round）。不接受普通查询结果摘要作为表 action 的成功依据；不安装查询结果 observer。零分区写入由原 Coalesce(1) 提供真实空 writer 分区，不改普通读取域；空输出也沿同一 Job 退出顺序，最后 listener 前解除登记，所有回调仍在原 scheduler detach 后清理。表提交、Unknown 及恢复继续归[Catalog/TM](../design/managed-tables.md#与前端计算的交接)。

<a id="event-loop"></a>
## EventLoop：源派发与 native 退出围栏

[EventLoop<E>](../../modules/query/rdd/include/lemo/rdd/event_loop.hpp)对应固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的`core/src/main/scala/org/apache/spark/util/EventLoop.scala`全文，测试依据`core/src/test/scala/org/apache/spark/util/EventLoopSuite.scala`全文。保留util命名空间，归标准库`lemo_rdd`，不引入角色、DuckDB或第二份scheduler状态。已核读源实现与测试，未运行JVM suite。

| 源职责 | C++合同与必要适配 |
|---|---|
| 无界FIFO、单事件线程、onStart先于派发；post在未启动/意外退出时同步onError，停服后安静返回 | `start/post/is_active`保留正常路径；start要求shared_ptr所有权，事件可无异常移动（引用对象用shared_ptr）。拒绝重复/并行非法start先于onStart，与源Thread.start报错前可能已经调用onStart的非法路径不同 |
| NonFatal派发错误交onError；onError的NonFatal记录后继续；InterruptedException退出 | 保留原exception_ptr身份。EventLoopInterrupted为协作中断；std::exception默认NonFatal，bad_alloc/非std异常默认终止事件线程并保留uncaught_error。JVM专有分类和结构化日志由宿主映射，不能声称完整移植Throwable/Logging体系；异常不逃出std::thread造成进程terminate |
| stop CAS一次、唤醒并等待事件线程、onStop一次；允许onStart/onReceive/onError中stop；源stop不清队列 | 外部stop正常join后onStop；事件线程自停不join自己，onStop仍在当前处理栈内调用，因此stop返回本身不是可回收证明。重复stop安静返回。无强制C++线程中断，`interrupt_event_thread`只允许宿主提供协作唤醒；队列等待唤醒内建 |
| C++终态资源回收（新增适配） | `await_termination`要求已stop，等待已接纳start发布、线程join、获胜stop回调和所有已接纳post（含调用线程同步onError）退出；拒绝在这些自身回调中等待自己。stop失败原异常同时交给获胜调用者和等待者。`discard_pending_events`只允许这些边界完成后释放未消费事件，析构发生在队列锁外。新post/start在stop发布后不再接纳 |

线程执行引用保持Loop存活，正常宿主必须stop并await；仅最后执行引用在自身线程释放时detach已经退出Loop调用栈的线程句柄，不能将它当作宿主回收围栏。共享执行根不是JVM daemon/GC等价物，未stop的空闲Loop不会因外部引用消失自行退出。线程对象由独立状态保存，join不持内部状态锁；析构不在仍执行的Loop上访问成员。

[event_loop](../../modules/query/rdd/tests/event_loop_test.cpp)覆盖源FIFO 1..100、5生产者各100与各自顺序、生命周期与重复stop、onStart/onReceive/onError自停、原错误身份、错误回调再失败后继续、中断/致命分类、最后执行引用释放，以及并发stop回调、start发布、同步post错误回调的退出等待和队列引用释放。测试只证明这个工具合同，不证明实际DAGScheduler/远程RPC停止或Stage拆环。

**剩余主干门槛：** 宿主仍须禁止新登记并独立围栏RPC/future/Task等EventLoop外异步访问，再调用这里的退出边界，最后清理全部Stage/Job回链与索引；完整应用宿主仍有待接入，[原生 Job](#native-result-job-handoff) 已通过查询级 detach 和 close 完成清理。已有[节点合同](#stage-core)不开放无owner的生产回链写入口。不得把await覆盖post调用误称为覆盖生产者整个任务，也不得用队列清空替代异步围栏。非阻塞的线程命名/JVM诊断分类/Logging细节归runtime工具适配，完成条件为固定源映射和边界用例；不阻塞后续Stage结构移植，实际阻塞宿主等待的操作则必须先提供协作唤醒。


<a id="native-scheduler-host"></a>
## 既有宿主对应：取消、排空与终态清理的接线边界

**状态：源码对应已核查，查询级登记和清理已接入，完整应用宿主仍待接入。** 以下为当前C++链与固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的对应，不把现有类名或局部停止函数当作框架移植完成。实际核读上游DAGScheduler.scala的updateJobIdStageIdMaps/cleanupStateForJobAndIndependentStages、doCancelAllJobs、stop、onStop/onError及merge-finalize异步段；Stage/ActiveJob和EventLoop源合同见本页前文。当前源码范围包括下列宿主、TaskSet future、WorkerReply/pool完成通知及其实际捕获；未运行新调度实验。

| 固定Spark职责 | 当前结构与实际行为 | 接入永久结构时的最小适配 / 验收 |
|---|---|---|
| DAGScheduler单事件线程拥有Stage/Job登记、共享Stage和正常cleanup；Stage/ActiveJob为原对象引用 | [现有DAG](../../modules/query/runtime/master/include/lemo/master/dag_scheduler.hpp)的Stage只是私有值记录，保存parent/task IDs、round/state/task_set；[run/abort](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)由调用线程串行执行。Coordinator 通过 dag_graph 持有 DAG，查询退出时先 detach，再关闭 Native Job 并释放 DAG。abort仅封Waiting/Running状态并清task_set，不排空异步工作 | 永久Stage/ActiveJob和源登记/cleanup归源DAGScheduler；不得用此私有Stage替代，或将借用execute栈的回调原样移入EventLoop。正常单Job完成不能detach仍服务其它Job的宿主 |
| cancel/stop请求与实际任务退出分开，no-kill不提前清理活跃Job | [TaskSchedulerQuery](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)的abandon 关闭发送准入、撤ready并取消读取，不等待future；detach 先在query锁内标detached、关status/send准入、取消result token/waiter，再放开状态锁drain_work，最后清TaskSets及attempt索引 | 复用真实detach排空职责，不拿abandon/abort或清TaskSets作为原Stage/Job回链已清的证明。不得将“请求取消”直接映射成获准的终态拆环 |
| 退出前处理所有已接纳异步工作 | drain_work 等待background RPC/work和每个task的producing、starting、submitting、reading、validating、reading_result、reading_task_result、retiring；starting.get取出的嵌套submit future继续等待。[TaskSetManager](../../modules/query/runtime/master/include/lemo/master/task_set_manager.hpp)拥有这些句柄及request/snapshot | 后续生产者接入必须登记其真实句柄与所访问对象；不得只等发起RPC的sender future。native Task内计算/取消仍归DuckDB，detach不证明远端物理任务停止 |
| stop不是所有RPC/future回调均已退出的通用保证 | [WorkerReply.finish](../../modules/cluster/worker/src/client.cpp) 先set promise再执行completed；[AsyncWorkPool.submit](../../modules/query/runtime/master/include/lemo/master/async_work.hpp) 先执行packaged_task再completed。因此future就绪与完成通知返回是不同边界 | 现有尾部completion可安全晚到，是因为[TaskSetManager.completion](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp) 只持shared inbox/index/attempt/wake；wake又只持shared signal/ready。不能将此证明泛化到任何捕获Stage/Job并访问字段/回链的闭包。纯持有对象并投递事件与实际访问可变运行图须逐项区分 |
| 原调度状态与输出事实各自唯一 | [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp)装配的prepare/validate/admit/read/confirm callbacks捕获Impl；confirm还可返回持Impl并访问outputs的selected闭包。构造失败时先 detach。析构与 cleanup 在 detach 后关闭 Native Job，成功的准备 Job 可为仍开放的查询域保留输出。延迟task factory另持immutable plan snapshot、共享输出视图和token | 保留现有OutputTracker/Registry的接纳与未确认占用事实，不为移植增第二份输出账本。拆原Stage/Job回链前必须证明这些实际访问结束，不能依赖shared_ptr计数或提前销毁callback owner |
| DAGScheduler.stop与更外层应用停服有各自职责 | 源stop:3112–3125关闭message/merge调度器、停EventLoop、停TaskScheduler。当前[TaskSchedulerImpl析构](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp)才停control并detach queries；[QueryService.shutdown](../../modules/query/runtime/master/src/query/query_service.cpp) 停止接纳、取消并join caller等线程后关闭pools。查询结果[retain/renew](../../modules/query/runtime/master/src/query/result_retention.hpp) 另有同步栈RAII drain，不属于TaskSchedulerQuery.drain_work | 应用停服、query排空、EventLoop退出按真实拥有者接线；当前没有永久DAGScheduler可调用的完整显式停服合同。不能为一次Job cleanup销毁共享TaskScheduler，也不能遗漏TaskSet之外的retain/renew、caller或后续merge RPC持有 |

### 永久接口与实施顺序

这里确定职责和接入条件，不预造简化scheduler或替代Job状态：

1. **先闭合Stage的真实元数据依赖。** [构造期来源捕获、CallSite、擦除storageLevel与RDDInfo.fromRdd已接](rdd-core.md#rdd-info-factory)；scope属性缺失可用，存在时仍受未安装JSON映射的明确拒绝约束，生产属性/配置及native类名角色仍须实际绑定。这些前置已由[真实Stage/StageInfo工厂](#stage-core)消费；缺能力路径继续拒绝。缺失环境配置/来源不得用默认假快照补齐。formatter、额外展示及未支持重载可按原待办拒绝，不阻断结构依赖已满足的后继。
2. **Stage/Job成批建立真实引用及退出路径。** 源Stage/ResultStage/ShuffleMapStage/ActiveJob、JobListener与StageInfo工厂节点已迁入；原生查询的登记索引、正常解绑和终态清理见[当前接缝](#native-result-job-handoff)。各 map 的可用性委托既有 OutputTracker。扩展到应用级宿主时仍须同时提供退出机制。
3. **终态宿主按已确认方向接线。** 原DAGScheduler停止接纳；正常源通知/取消与no-kill状态保留；独立宿主等待EventLoop的start/post/stop/事件回调退出及所登记外部工作达到可释放边界，再从全部真实登记/Stage回链取得Job并清理原对象回链与索引，最后释放队列持有。自停转交非自身等待者。listener失败不能跳过其它清理；围栏失败不能假报可释放。具体跨宿主接口应随真实对象接入闭合，不先加入无消费者的公共stop门面或第二份关闭权威。

**核读的现有断言与剩余验证：** [scheduler_event_contracts](../../modules/query/runtime/master/tests/scheduler_event_contracts.cpp)的cancellation_and_stop区分取消与停服唤醒；[dispatch_pipeline_contracts](../../modules/query/runtime/master/tests/dispatch_pipeline_contracts.cpp)的cancelled_pipeline_preparation用门闩证明detach等待已接纳producer且取消后不reserve/send；[result_progress_probe](../../modules/query/runtime/master/tests/result_progress_probe.cpp)的cleanup_boundaries检查retire/cancel/detach移除确认等待者。这些是实际读取的现有断言，本轮未执行，不代表永久Stage/Job验收。新增验收仍须包括共享map Jobs、no-kill后完成、listener失败、外部旧Stage/Job、future就绪但访问图的回调未退出、迟到纯通知及最后有效根释放。未核实所有transport底层线程、table observer闭包或真实engine终止，不据本次静态对应宣称这些边界完成。


<a id="dag-registration-dependencies"></a>
## DAGScheduler登记与清理的必要依赖

**2026-11-22 核查记录**　表中的缺口描述当时的移植范围。后续原生 Job 已接入[查询级登记、输出视图与清理](#native-result-job-handoff)。 对照同一固定提交的DAGScheduler.scala、DAGSchedulerEvent.scala全文事件定义、JobWaiter.scala全文及下列DAGSchedulerSuite断言。模块状态归[唯一总表](../development/roadmap.md#spark-module-progress)。

| 固定源范围 | 必须保留的机制与当前接缝 |
|---|---|
| DAGScheduler.scala:147–171、838–911 | job/stage/shuffle索引和waiting/running/failed/active集合归同一DAGScheduler；update只写Stage.jobIds与jobIdToStageIds，不创建Stage或ActiveJob。cleanup按原Stage移除本Job，仍被其它Job使用的Stage保留；不取消Task、不通知listener、不删除tracker已选输出。当时只有 Stage 节点和原 Master 调度器，后续 NativeJobExecution 已负责查询内的 Job 登记与解绑 |
| 470–491、516–545、646–735；Suite:2884–2905、3847–3882 | 按shuffleId复用原Stage；手工栈收集祖先并重查避免重复创建；同Stage依赖遍历沿窄边走，到Shuffle边停止，收集该窄域ResourceProfiles；Stage创建先写索引再登记Job。当前RDDNode已有真实依赖/分区及[资源描述/关联与manager登记角色](rdd-core.md#resource-profile)，[真实资源manager内部机制](rdd-core.md#resource-profile-manager)已接RDD夹具，原生编译取真实 Context 的默认配置。资源合并、Barrier检查的未支持分支须明确拒绝 |
| 516–545、764–803 | 新map Stage还调用tracker.containsShuffle/registerShuffle；缺失父Stage判断消费真实cache locations、输出可用性与merge finalized，复用完整输出才推进首次skip attempt。通用 MapOutputTrackerMaster 的读取接口只覆盖可用数和缺失分区。原生 Job 已从运行时查询这些信息。既有OutputTracker按既定ExecutionPlan/选中Attempt持有事实，不能向标准库scheduler另复制一份选中输出表；cache与资源来源也不能以空值伪装已接 |
| 930–973、1068–1097、1320–1449；DAGSchedulerEvent.scala:37–56 | 外部submit校验分区并在事件线程外求值RDD祖先分区，分配Job ID、克隆属性并投真实JobSubmitted/MapStageSubmitted；事件内创建Stage成功后才建ActiveJob、清cache locations、写两份active索引与原Stage回链、投JobStart、submitStage。JobWaiter保留原scheduler并异步cancel。当前JobListener与完整listener bus内部组合已迁入；[DAGSchedulerEvent节点字段/引用](#dag-events)已接，JobWaiter及真实事件生产/处理与生产提交尚未接；ResourceProfileAdded已通过真实manager→异步bus内部消费，未证明生产Context/任务接入；不能用回调立即成功代替 |
| 1212–1215、1451–1482、1693–1738 | 选择仍active的最小jobId驱动Stage，父Stage未齐则等待；生成真实ShuffleMapTask/ResultTask并提交TaskSet。ResultTask的outputId与RDD partition ID分别保留。Task运行、native计划/metrics、既有TaskScheduler接线属必要前置，不由节点字段存在证明 |
| 1963–2001、2693–2699、2960–3006、3102–3109；Suite:928–985、2585–2752 | Result最后output先cleanup/JobEnd后回调；map先回调再cleanup，不能合成无差别通知helper。no-kill拒绝后不提前cleanup或jobFailed，允许正常完成。原生 Job 的发布与取消见[运行记录](#native-worker-cancel-evidence)。普通cleanup与已确认终态清理必须分别验证 |
| 1298–1314、3112–3127、3222–3234；现有宿主见[上一节](#native-scheduler-host) | 原EventLoop stop/onError不等于全部原对象拆环。生产回链启用须同时接禁止新登记、真实异步访问围栏、全部登记Job回链与索引清理；失败不可跳过其它清理项或假报可释放。当前EventLoop工具和旧TaskSchedulerQuery.detach可作为接缝依据，不构成永久scheduler宿主已闭合 |

**实施边界：** 该阶段按原 DAGScheduler 类及上述入口划定移植范围，不抽出只承载登记/清理helper的临时scheduler，也不把旧私有Stage值记录当作永久节点。可分步迁入内部结构和必要依赖，生产回链写口仍受[完整退出门槛](#runtime-job-lifetime)约束。直接重复提交同一final map Stage的源入口差异在启用该路径前定向核实；若首批暂不支持，应在写入ActiveJob/回链前明确拒绝，而非事后吞索引错误或自行补成另一种登记机制。未核实submitMissingTasks全部构造/序列化、completion/FetchFailed/abort全集及资源profile全家族；本节不是DAGScheduler模块闭合证明。

<a id="stage-core"></a>
## 永久Stage节点、StageInfo工厂与attempt

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读Stage、ResultStage、ShuffleMapStage、ActiveJob、JobListener、StageInfo全文及MapOutputTracker.scala:956–971，结合本页已有DAGSchedulerSuite的skipped/null-metrics、缺失分区与正常cleanup原文。实现归标准库`lemo_scheduler_core`，仍只依赖`lemo_rdd`；不引用旧master或DuckDB执行库。

| 永久接口 | 已接机制与尚未接入边界 |
|---|---|
| [Stage](../../modules/query/scheduler/include/lemo/scheduler/stage.hpp)及[实现](../../modules/query/scheduler/src/stage.cpp) | 保留原id/RDD/numTasks/parents/firstJobId/CallSite/profile、RDD分区数、jobIds/failedAttemptIds、初始info与nextAttemptId。Stage相等/StageSet按id，跨具体类型仍相等；不是指针身份。is_indeterminate委托真实RDD属性，不由默认字段假定 |
| [ResultStage](../../modules/query/scheduler/include/lemo/scheduler/result_stage.hpp) | 保留Task函数、所选分区数组和ActiveJob原引用；missing必须有activeJob，返回finished数组下标，再由DAGScheduler映射partitions(outputId)，不返回全RDD域。函数以native iterator lease和opaque any结果作C++擦除，不实现行计算、结果codec或Task runner |
| [ShuffleMapStage](../../modules/query/scheduler/include/lemo/scheduler/shuffle_map_stage.hpp)及[MapOutputTrackerMaster读角色](../../modules/query/rdd/include/lemo/rdd/map_output_tracker.hpp) | 保留实际shuffleDep、显式传入的源tracker和pendingPartitions；numAvailableOutputs/isAvailable从tracker查询，pending集合不是输出事实。findMissing的None才fallback全域，Some(empty)保留为空；读角色实际provider须委托唯一OutputTracker，目前没有生产adapter或新输出账本 |
| [ActiveJob](../../modules/query/scheduler/include/lemo/scheduler/active_job.hpp)、[JobListener](../../modules/query/scheduler/include/lemo/scheduler/job_listener.hpp) | 保留finalStage、callsite/listener/artifacts/properties原引用，result按所选分区数、map按RDD分区数建全false finished数组及numFinished=0；同jobId不同对象不相等。JobArtifactSet仍前置角色，未提供artifact加载/提交路径 |
| [StageInfo.from_stage](../../modules/query/scheduler/src/stage_info.cpp) | 先求窄祖先的RDDInfo，再求自身，返回顺序为自身加祖先；父Stage IDs、可选shuffleId、显式任务数（含0）、metrics/locality/profile全量交接。原配置/来源错误传播，不填假快照 |
| make_new_stage_attempt / increase_attempt_id_on_first_skip | 新建真实TaskMetrics并register_with_context，工厂成功才发布latestInfo再递增nextAttemptId；任一失败保留旧info/counter，已发生的累加器注册不擅自回滚。首次skip仅0→1、不造metrics/info。Int递增按32位源环绕，不要求运行2^31次来验证静态算术 |

### C++构造顺序与包可见性适配

Spark根pom固定Scala 2.13.16。实际核读该版本[官方Constructors.scala:714–775](https://github.com/scala/scala/blob/v2.13.16/src/compiler/scala/tools/nsc/transform/Constructors.scala#L714-L775)：参数字段先于super调用初始化，因此正常ShuffleMapStage的**初始**StageInfo已有shuffle ID，不能按C++基类RTTI观察把它写成None。C++在基类构造中看不到完整派生类型；本实现将同一实际shuffleDep作为只用于构造的参数传入私有from_stage_impl，在源相同的RDDInfo求值之后读取shuffleId。构造后公开工厂仍按真实具体类型匹配，未新增可变kind或第二份shuffle身份。固定编译器源及SHA256保留于本任务source证据；这是源码静态机制核对，没有执行Scala或检查Spark bytecode。

源类整体是Spark内部可见。C++将ResultStage/ShuffleMapStage回链写方法收为未来`lemo::scheduler::DAGScheduler`友元私有入口；当前没有可调用它们的生产宿主，旧master同名类也不是该友元。节点可持真实单向Job.finalStage，生产双向登记须随[既定正常/终态清理](#runtime-job-lifetime)同批接入，不能仅暴露add/set就启用半成品运行图。map job列表保留头插/重复项，remove按原对象删所有同对象项；getter返回拥有引用的列表快照。native容器沿既有元数据采用拥有的快照/标准容器，不承诺JVM容器或Scala Product反射。

[stage_core_test](../../modules/query/rdd/tests/stage_core_test.cpp)验证非连续result分区[2,5]的output索引、真实ActiveJob域与初始状态、同jobId对象身份、map列表顺序/重复与移除、tracker None/Some(empty)/缺失域和pending独立、初始map shuffleId、Stage id相等、窄祖先求值/返回顺序、真实37项metrics注册、首次skip、注册失败和工厂失败的发布顺序、每attempt新对象及RDD不确定性。节点回链测试仅通过测试probe和RAII显式解除；不模拟DAGScheduler通知/取消/停服，也不声称已证明生产图回收。

**节点测试的边界**　后续[原生 Job](#native-result-job-handoff) 已接入登记、按分区读取输出及关闭清理。节点用例本身不覆盖通用 Task 函数执行、JobWaiter、JobArtifactSet、应用级停服或全链路指标采集。原TaskMetrics测试专用第38指标的runtime testing模式桥接尚未安装，归metrics配置待办；完成须验证Stage新attempt的37/38模式与同对象注册，不阻塞当前生产形状的节点结构。不得用本批UT替代完整runtime-scheduler或AQE完成。

**头文件一致性：** TaskInfo接入同一个AccumulableInfo时，已将`stage_info.hpp`的前置声明对齐为struct；不改变布局或运行语义。相关增量构建与Stage元数据/模块边界证据见下方Task元数据节，不从原Clang警告推断其它ABI已经失败。


<a id="listener-bus"></a>
## ListenerBus 与 SparkListenerBus 分发合同

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：核读 `util/ListenerBus.scala:18–166`、`scheduler/SparkListenerBus.scala:18–104`、`SparkListener.scala:293–296,304–587`，以及 `SparkListenerSuite.scala:490–509,551–591`。原测试借助完整 LiveListenerBus；本节仅迁其下层分发机制，不把同步夹具当作原异步测试等价。未运行 JVM suite。

| 原合同 | 当前实现、消费者及范围 |
|---|---|
| ListenerBus 的 COW 登记与发布快照 | [ListenerBus](../../modules/query/rdd/include/lemo/rdd/listener_bus.hpp)由 [SparkListenerBus](../../modules/query/rdd/include/lemo/rdd/spark_listener_bus.hpp)实际继承。add先getTimer再发布，允许重复；每次post固定强持有快照，回调期间删除/新增不改变本次遍历。调用方必须将post串行到同一分发线程，本类不新增线程。C++以不可变vector快照、原子shared_ptr和writer锁表达COW，不复制JDK实现；equals在锁外执行，再锁内核对快照后发布，避免丢失并发写入。clear在锁内exchange发布、锁外释放旧快照，防止C++最后引用的listener/timer析构重入登记自死锁；不改变发布后的快照可见性。不承诺竞争/重入equals的调用次数与JDK内部实现一致 |
| remove与精确类查询 | 先按listener对象身份找到原tuple，再移除首个value-equal tuple，timer引用也是相等条件；不能简化成删除全部同指针对象。findListenersByClass按精确运行类，不含子类。Scala Tuple2与JDK COW.remove语义核对材料保留在固定源审计产物；仅属语言运行时参考，不是Spark固定JDK补丁版本的承诺 |
| 回调失败/中断 | 普通NonFatal日志后继续且保留listener；isIgnorableException=true时原catch guard不匹配，异常传播。显式中断或正常回调后的读取并清除中断位会移除listener再继续。native复用EventLoopInterrupted类型，[ThreadInterruption](../../modules/query/rdd/include/lemo/rdd/thread_interruption.hpp)只提供当前线程合作式中断，不声称实现任意线程唤醒。bad_alloc与非标准异常按fatal传播；JVM专属fatal类别的宿主映射仍待后续实际调用方核对 |
| Timer与finally | [Timer/Context](../../modules/query/rdd/include/lemo/rdd/listener_timer.hpp)为必要指标角色，默认getTimer=None沿源合同，不注入空计时器。time在try之前，失败不执行callback/stop；有效context在finally显式stop一次。stop、配置转换、日志或removeOnError失败可覆盖待传播错误，保留源finally次序；Timer实际计量与原registry/Source已由下节真实组合提供；异步bus/宿主仍待装配 |
| 原Listener接口与事件分发 | [SparkListenerInterface/SparkListener](../../modules/query/rdd/include/lemo/rdd/spark_listener.hpp)保留35个回调与源no-op适配器职责。当前可构造的内建payload只有ResourceProfileAdded，分发保留原profile引用；自定义事件到onOtherEvent。其余回调只有永久签名/forward声明，**不表示payload或34条内建分发已实现**；新增内建事件须同批补payload和原dispatch分支，不能静默走Other |
| 懒配置与慢事件 | 原SparkEnv懒捕获（包括null）、enabled默认true及阈值默认1s已通过真实[timeConf](rdd-core.md#config-builder)读取；阈值用纳秒且严格大于才日志。无timer不读取配置，disabled不读阈值。当前慢日志只显示类名/耗时，不输出payload；EnvironmentUpdate载荷及EventLoggingListener.redactEvent尚未迁入，不能宣称已完成事件格式化/脱敏 |

[listener_bus夹具](../../modules/query/rdd/tests/listener_bus_test.cpp)覆盖重复与tuple移除、精确类、callback/并发登记快照及旧listener寿命、clear最后owner的listener/timer析构重入、普通/ignorable/fatal/中断、time/stop/log/remove失败和finally次序、真实SparkEnv默认/阈值/懒缓存、ResourceProfileAdded与Other。源码匹配结果见配置/分发/EventLoop及模块边界；native析构清理修正后，最终分发/析构重入及文档补验通过且独立复审无剩余finding；配置/EventLoop未改，复用前一报告。不把两份报告拼成整模块通过；未验证完整异步队列或生产scheduler。

**真正阻塞的下一步：** 原 AsyncEventQueue 已接下述内部合同；完整LiveListenerBus的start前缓冲、COW队列、增删/start/stop已接下述内部组合；真实MetricsSystem/Context及宿主退出围栏仍未装配。随后接Context/manager与DAGScheduler事件、Stage/Job原登记及已确认终态清理。不得用这里同步post夹具替代这些主干。

**非阻塞待办及完成条件：** 完整事件payload、慢事件格式化/脱敏、额外诊断与JVM专属异常映射留本owner，按实际消费者和固定源补齐并验证；只有签名的事件必须在实际生产启用前提供完整描述与dispatch。ResourceProfileBuilder不是当前Stage资源合并的前置：已核DAGScheduler.scala:582–640直接合并map；Builder便利入口留[资源owner](rdd-core.md#resource-profile-manager)后续，不为推进Stage先造同名helper。


<a id="listener-metrics-foundation"></a>
## 事件总线的原指标依赖

固定Spark `pom.xml:152–155`锁定Dropwizard/Codahale Metrics **4.2.30**；`LiveListenerBus.scala:263–305`消费Source/registry/posted counter与按类共享timer，`AsyncEventQueue.scala:84–92,104–108`消费drop counter、queue gauge与processing timer。[Timer/Context](../../modules/query/rdd/include/lemo/rdd/listener_timer.hpp)已接下述真实计量组合，registry/Source与类计时及下述完整bus已接内部组合，生产宿主尚未装配；不能关闭默认计时或注入空指标跳过实现。本节沿这一真实依赖补原库机制，不移植与本目标无关的reporter/网络设施，不接管DuckDB Task计算指标或内存。

原库固定提交 `b1eefab928c6e783320780ae457e3438285b1d91`，来源/许可见[第三方声明](../../third_party/dropwizard/README.md)。已核读Clock、Counter、Metric/Counting/Metered、EWMA、MovingAverages、ExponentialMovingAverages、Meter全文；相关CounterTest、EWMATest数值主题、ExponentialMovingAveragesTest.testMaxTicks、MeterTest的原时序和数值用于native断言。另已核读Timer、Histogram、Reservoir/默认ExponentiallyDecayingReservoir、Snapshot/WeightedSnapshot、Sampling全文和TimerTest、HistogramTest、WeightedSnapshotTest及ReservoirTest的相关原断言。固定提交源码和SHA保留在source-map，未运行Java测试。

| 原职责与必要组合 | 当前实现与消费者 |
|---|---|
| Metric/Counting/Metered、Counter | [指标合同](../../modules/query/rdd/include/lemo/rdd/metric.hpp)与[Counter](../../modules/query/rdd/include/lemo/rdd/counter.hpp)保留计数与三窗口/均值速率职责；inc/dec允许负delta。native以原子uint64表达LongAdder的并发计数与long环绕，读取显式还原有符号值；没有C++有符号溢出。未复制JDK条带计数算法，不承诺LongAdder吞吐/非线性快照特征或全部任意子类扩展语义 |
| Clock/UserTimeClock | [Clock](../../modules/query/rdd/include/lemo/rdd/clock.hpp)默认返回同一实例；getTick用真实steady_clock纳秒，getTime用system_clock毫秒。二者保持单调计时与墙钟分工，不使用mock时钟作为生产默认；native时钟纪元不承诺等于JVM纳秒纪元 |
| EWMA/MovingAverages | [EWMA](../../modules/query/rdd/include/lemo/rdd/ewma.hpp)与[三窗口角色](../../modules/query/rdd/include/lemo/rdd/moving_averages.hpp)保留5秒期望间隔及1/5/15分钟alpha；tick原顺序sumThenReset、首次初始化、后续衰减；reset仅清未计数并写最小正规正double，不重置initialized。native原子表达可并发更新，不以double=0替代原reset |
| ExponentialMovingAverages | [组合](../../modules/query/rdd/include/lemo/rdd/exponential_moving_averages.hpp)拥有真实三个EWMA与原clock/lastTick，只有age严格大于5秒才CAS推进；补齐缺失tick，巨大age按原maxTicks计算进入reset，避免任意长循环。纳秒减法显式保留Java long环绕，不能改成无符号age或任意截止丢弃 |
| Meter | [Meter](../../modules/query/rdd/include/lemo/rdd/meter.hpp)及[实现](../../modules/query/rdd/src/metrics.cpp)真实消费上述机制；clock构造路径先建立EMA再读startTime。mark依次tick、count加n、update；tick失败不增count，update失败保留已增count。均值在0count时不读clock，其余窗口先tick再读；不缓存虚假速率或跳过记录 |
| Snapshot/WeightedSnapshot | [永久快照](../../modules/query/rdd/include/lemo/rdd/snapshot.hpp)、[加权实现](../../modules/query/rdd/src/weighted_snapshot.cpp)保持value稳定排序、归一化权重/累计左侧quantile、加权两遍标准差和getValues副本。WeightedSample保留不可变字段，native按引用稳定排序；非法quantile（含NaN）先拒绝，再处理空集。查询保留源中点binarySearch对重复quantile/-0/+0的行为，不改成插值或lower_bound |
| Reservoir/Histogram | [Reservoir](../../modules/query/rdd/include/lemo/rdd/reservoir.hpp)、[Histogram](../../modules/query/rdd/src/histogram.cpp)保持原采样描述和单一计数；Histogram先count++再委托实际reservoir，失败不回滚。不拿已抽样元素数当作Histogram累计count，getSnapshot交付原对象 |
| 默认ExponentiallyDecayingReservoir | [真实实现](../../modules/query/rdd/src/exponentially_decaying_reservoir.cpp)默认1028/.015；墙钟秒用于权重，纳秒用于每小时重标定。保留共享常规锁/排他rescale、先CAS tick再读Clock、满库putIfAbsent成功必须删一项（旧first已消失则重试）、原Double键全序与raw first<priority的区别。native ordered-map逐操作加锁表达并发map，不将所有常规操作改成一个粗粒度排他锁；快照原子复制比源弱一致视图更强，不承诺完全相同并发交错/吞吐。writer/read重入由native锁深度表达；read→write升级明确拒绝，源本身也不能完成该升级，不用死锁伪装支持。保留非正容量/特殊alpha原行为，不把它们改写成源不允许的输入。随机数源为真实线程局部[0,1)采样，不加epsilon，不承诺与JVM相同种子序列 |
| Timer/Context | [Timer](../../modules/query/rdd/include/lemo/rdd/listener_timer.hpp)与[实现](../../modules/query/rdd/src/timer.cpp)拥有真实Meter/Histogram/Clock并实现Metered/Sampling。update先转换纳秒，接受零、忽略负值，先Histogram后Meter；count读取Histogram。Context强持**原Timer**与Clock，stop每次从原startTime计时并虚派发update，重复stop/close会重复记录；析构不隐式stop，以免替代原finally或额外记录。native创建Context要求Timer由shared_ptr拥有，栈对象time明确拒绝，其他方法正常可用；不以借用裸指针或独立复制state掩盖源强持有。真实ListenerBus及下述AsyncEventQueue已通过getTimer/processing timer消费该Timer与实际采样；完整bus内部组合见下节，生产宿主尚未接 |

聚焦夹具见[metric_rates](../../modules/query/rdd/tests/metric_rates_test.cpp)；验证结果见本批记录。原速率批次的证据仅覆盖当时Counter→EWMA→Meter；扩展Timer及采样后的metric_timer_sampling/ListenerBus/metric_rates、模块边界与文档验证覆盖真实计量与现有分发交接；接口继承对齐原源后，最终Timer/分发/模块边界及文档补验覆盖受影响消费者，未变速率实现沿前报告复用，不拼成整模块通过。**完整LiveListenerBus内部组合已接，MetricsSystem/Context生产宿主尚未装配**，不把本节标为整个scheduler或metrics库闭合。

**必要下一步：** 原MetricRegistry/Source及LiveListenerBusMetrics已接下述组合；AsyncEventQueue已接下述内部组合；LiveListenerBus完整内部组合见下节，下一步接真实MetricsSystem/Context宿主。保留源容量/poison计数、异步失败请求stopInNewThread、removeOnError锁顺序和timed stop后的真实线程寿命；`stop`返回不证明线程退出。DynamicVariable的Scala2.13.16实现使用InheritableThreadLocal；下述原生桥已提供构造时继承并已接AsyncEventQueue内部组合，但生产Context尚未安装同一完整bus实例，不能用普通TLS冒充继承或启用生产入口。

**可暂缓细节：** 其它MovingAverages实现、reporter/展示、任意Java子类/反射/运行库内部布局不计为当前已支持；按最终真实消费者需要核对固定源与错误边界。Timer的Callable/Supplier/Runnable与Duration便利重载尚未迁入，Snapshot.dump采用native借用ostream，不承诺Java PrintWriter关闭/本地化或异常吞没；这些非阻塞接口/诊断细节不拦后继，但真实registry身份与宿主生命周期不能省略。native原子实现的性能、跨平台浮点逐位相同及物理多机未验证，不据局部计数正确宣称性能收益。

本节double全序及重复quantile搜索另核OpenJDK17u `jdk-17.0.13+11` 的 `Double.java:1118–1130`、`Arrays.java:2027–2053`，仅作语言库语义参考，不声称Spark固定此JDK补丁版或引入Java运行时；native实现按公开数值与搜索行为表达，不复制JDK容器实现。Timer/采样夹具归[metric_timer_sampling](../../modules/query/rdd/tests/metric_timer_sampling_test.cpp)，补充源未直接断言的异常部分发布、Context最后所有者、Clock重入/失败与native并发边界；不据此声称穷尽全部交错或跨平台浮点逐位相同。


<a id="listener-metrics-registry"></a>
### MetricRegistry / Source 与按类计时的实际组合

继续沿固定Metrics4.2.30 `MetricRegistry.java`全文及`MetricRegistryListener/MetricSet/MetricFilter/Gauge/SettableGauge/DefaultSettableGauge`原类移植，已核`MetricRegistryTest:35–458,461–647`与`DefaultSettableGaugeTest`。Spark固定原文另核`metrics/source/Source.scala:22–25`、`MetricsSystem.scala:157–178`、`LiveListenerBus.scala:263–305`、`internal/config/package.scala:1060–1069`及`SparkListenerSuite:662–676`。MetricsSystem是已核调用方而非本批已迁实现；没有运行JVM suite。

| 原合同 | native实现、消费者与边界 |
|---|---|
| MetricSet / registry唯一map | [MetricRegistry](../../modules/query/rdd/include/lemo/rdd/metric_registry.hpp)保留MetricSet→Metric继承；[MetricMapView](../../modules/query/rdd/include/lemo/rdd/metric_set.hpp)仅为C++只读ConcurrentMap接缝，持实际map存储，查询随原登记/移除变化，视图可在registry外部引用释放后继续持原metric。显式snapshot返回拥有副本；getNames/各kind getter是只读排序快照，不能用它们替代live view。没有第二份登记台账 |
| register / factories / notifications | [实现](../../modules/query/rdd/src/metric_registry.cpp)保留先putIfAbsent再通知、先remove再通知，失败不回滚且不继续后续listener。getOrAdd同kind复用不调用supplier；try包住supplier及注册/同步通知，仅IllegalArgument对应的invalid_argument进入重查，已有同kind才吸收；null以独立logic_error传播。未知Metric允许无listener时登记，实际通知分派才拒绝；不提前修改源顺序 |
| COW listener / filters | 原监听者顺序、重复、加入后同步追赶、首次value-equal移除与发布快照已接；callback/equality在writer锁外，旧快照强持有至锁外释放。native追赶/map复制比CHM弱一致迭代更强，不承诺相同并发交错或equals次数。typed getter先检查kind再filter；removeMatching先filter旧entry，再按key删除，不能擅自比较旧value保留替换对象 |
| 静态set与live child registry | registerAll递归展开当前MetricSet；register(childRegistry)则向child安装强持parent的原镜像listener，追赶已有指标并持续转发增删，child本身不进parent map，失败不自动撤订或回滚。Source宿主依赖这条live路径，不能简化成静态展开。C++父registry须shared_ptr拥有才能建立长期回调；强引用不改成weak。仅builtin镜像循环形状在发布前明确拒绝，短锁遍历/发布真实COW引用，无额外图索引，锁外追赶/析构；任意用户闭包/MetricSet成环未证明GC等价回收，不声称支持 |
| Gauge kind与值 | [Gauge桥](../../modules/query/rdd/include/lemo/rdd/gauge.hpp)保留擦除后的Gauge kind复用，不能按值模板类型或新supplier的SettableGauge子类拒绝已存普通Gauge。typed值用optional保留原null，默认值不是T{}；对象身份须用拥有引用的native T。DefaultSettableGauge原子发布实际值快照，复制/旧值析构在原子操作外，不在锁内执行用户析构。这里的typed/erased桥仅属诊断元数据，不是SQL行值serde |
| Source / LiveListenerBusMetrics | [Source](../../modules/query/rdd/include/lemo/rdd/metrics_source.hpp)保留sourceName/原registry合同；[LiveListenerBusMetrics](../../modules/query/rdd/src/live_listener_bus_metrics.cpp)拥有真实registry、posted Counter与按动态类名共享Timer，消费[原typed声明](rdd-core.md#config-builder)。每次先读并校验当前max，再查缓存；缺失时只以size==max判断，不改成>=，0/−1及重入后的源行为保留。C++type_info.name是本语言类名桥，不伪造Spark FQN，不承诺跨ABI或跨进程稳定诊断名称 |

[metric_registry夹具](../../modules/query/rdd/tests/metric_registry_test.cpp)覆盖五kind、factory竞争/异常、发布/通知失败、COW与view寿命、静态/动态set、深层共享DAG/失败订阅保留、强父引用释放、Gauge null及析构重入。[live_listener_metrics夹具](../../modules/query/rdd/tests/live_listener_metrics_test.cpp)由原Source暴露registry并镜像到父registry，通过真实SparkListenerBus消费类Timer；覆盖默认/0/−1/动态配置错误、精确size==max、重入与并发复用。不把同步夹具当作LiveListenerBus.post生产接线：postedCounter已由下述真实bus.post递增，生产Context尚未安装该实例。

**非阻塞待办：** native排序getter遇到非ASCII名字明确拒绝，按名登记/查询仍保留原key；补齐须核Java字符串排序与native字符串域。任意buildMap子类构造钩子、Gauge任意Java对象/反射与完整reporter/日志桥未迁；循环live registry扩展、任意闭包GC语义未支持，不以weak化或静默忽略掩盖。**真正阻塞的主干**是MetricsSystem/Context生产装配与DAGScheduler登记/终态围栏；LiveListenerBus完整内部组合见下节；AsyncEventQueue容量/poison/失败/自停及超时线程保活见下节；本节不把整个scheduler标闭合。


<a id="listener-thread-context"></a>
### DynamicVariable 与 native daemon thread 接缝

固定 Spark 4.0.1 提交的 `LiveListenerBus.scala:101,250-252` / `AsyncEventQueue.scala` 使用动态 listener 标记，`SparkContext.stop` 拒绝 listener 线程停服，`stopInNewThread` 创建 daemon。其语言依赖是 Scala **2.13.16** `scala.util.DynamicVariable.scala:39-66`：初值、setter、嵌套 withValue/finally，底层 InheritableThreadLocal。已逐段核对官方固定内容；URL/SHA 与版权见 [Scala 来源](../../third_party/scala/README.md)。OpenJDK17u **jdk-17.0.13+11** `Thread.java:431-459,784-864,1294-1320`、`ThreadLocal.java:393-424`、`InheritableThreadLocal.java` 仅作运行时语义参照，不是 Spark JDK 版本声明或 GPL 实现移植。Scala 官方测试定位尝试未取得对应文件（候选路径404、tree API限流），不能声称不存在上游测试或已运行其测试。

**已限定的主干合同：** [DynamicVariable](../../modules/query/rdd/include/lemo/rdd/dynamic_variable.hpp) 保留初值、setter、嵌套作用域与成功/异常恢复；对象值以 owning reference 保留身份，父子只复制绑定表。原生 [ThreadContext](../../modules/query/rdd/include/lemo/rdd/thread_context.hpp) 显式 root/bind，未知 raw std::thread 访问拒绝，已绑定线程再次 bind 也拒绝，防止隐式 false 或覆盖 true。元数据 type erasure 仅为控制面 TLS，不是数据行编解码。[NativeDaemonThread](../../modules/query/rdd/src/native_daemon_thread.cpp) 在**构造**时 capture，延迟 start 不重读父线程；只允许一次成功 start；join(0)无限等、正值有界、负值拒绝、NEW join不启动也不阻止未来start。仅活跃线程self join 明确拒绝，终态不沿用可被复用的native id判断身份；queue像源代码先检查self再跳过。启动前完成退出通知注册，失败不接收用户body；join真实完成包含 C++ TLS 析构，超时只代表未完成。异常保留原exception_ptr，由uncaught_error显式观察，不能越过std::thread触发terminate。start可交接owner，body/继承值/keeper在退出时释放；丢弃daemon wrapper不隐式join，只有显式join是终止围栏。

<a id="captured-thread-context-scope"></a>
Result handler捕获上下文配套（已实现，限定验证见下）：本次重读固定Spark 29434ea766b0fc3c3bf6eaadb43a8f931133649e `SQLExecution.scala:291–317`，其withThreadLocalCaptured捕获实际Session/Context local properties，执行线程安装后恢复原值。C++沿原ThreadContext增加显式bind_captured，不改变bind_root/bind对重复绑定的拒绝：先完整inherit快照，再临时安装到已绑定或未绑定线程，CapturedBinding在同线程/LIFO退出时先恢复原绑定再释放临时值；错误线程或非LIFO使用fail-stop。普通DynamicVariable引用值仍保身份，已登记properties child_clone仍沿原clone逻辑，不深拷贝任意std::any、不新建TLS权威或线程池。此为原运行时合同的显式scope适配，尚未运行JVM suite。

PlanningRequestContext::activate_captured沿该scope安装捕获的实际Context properties/callsite及同SQLConf身份，正常/异常恢复原动态绑定、原properties map和原配置；原activate在已绑定线程仍拒绝，activate_current仍按调用时当前作用域激活，不能把三者混成默认覆盖。Active Session依旧由真实NativeReadSession拥有，不伪造Session。原thread_context及planning_request_context夹具新增无绑定/已绑定、嵌套、重用快照、原异常身份及配置/属性精确恢复，保全部旧拒绝与继承断言。该配套已由Result同链r2的thread_context/planning_request_context原整项验证，并由r3真实双Worker驱动路径使用；证据及适用范围见[AQE同链里程碑](spark-aqe.md#native-result-query-stage-publication-proposal)。错误线程/非LIFO fail-stop未做death测试，不由正常与异常恢复夹具推断完整证明。

**真实消费者与验证：** LiveListenerBus 的唯一静态 `within_listener_thread()` 已用此 DynamicVariable；[thread_context夹具](../../modules/query/rdd/tests/thread_context_test.cpp) 消费真实marker，验证双代构造时继承、父子独立/引用身份、finally、未知线程拒绝、延迟start、并发/超时join、原异常、TLS析构和owner释放。仅为该内部接缝验证，不代表AsyncEventQueue或SparkContext生产交接。底层启动分配失败没有故障注入证据。

**真正阻塞与下一步：** AsyncEventQueue已消费本线程桥，见下节；完整LiveListenerBus及停服锁顺序已接内部组合，Context宿主仍未装配，没有生产消费者。EventLoop、SparkContext local properties、线程池/PG宿主入口尚未安装此桥，不能假设全部原生线程自动继承。现有指标Source仍没有MetricsSystem生产注册。

**非阻塞待办：** DynamicVariable.toString诊断、custom childValue、任意JVM Thread API/外部interrupt、OS线程命名和非daemon策略不在本批范围；不阻止下一个必要队列合同，但不冒称完成这些能力。现有任务目标所需宿主安装最终必须补齐；未经绑定的线程明确拒绝。语言适配没有改变Spark listener标记的构造继承与动态恢复机制。


<a id="async-event-queue"></a>
### AsyncEventQueue：容量、分发、停服与 native 保活

**固定源码与测试：** Spark 4.0.1 同一固定提交 `scheduler/AsyncEventQueue.scala` 全文、`LiveListenerBus.scala` 全文、`util/Utils.scala:1277-1295`、`SparkContext.scala:2278-2291,2314-2315`、`internal/config/package.scala:43,1049-1058,1090-1099`。已读取 `SparkListenerSuite.scala` 的 basic creation/shutdown、drain、timeout、dropped metrics、普通异常继续、add/remove、两种interrupt、SPARK-30285、queue capacity（73-260,490-660）及延迟中断夹具；原多队列/Context测试不能用单队列结果代替。本批还核对 Scala2.13.16 `util/control/ControlThrowable.scala` 全文，官方内容/SHA见[来源声明](../../third_party/scala/source-map.json)。另核JDK17u同一参照的LinkedBlockingQueue构造/size/offer/put/take（255-259,298-300,326-354,403-446），仅作运行时语义参照，未复制GPL实现。没有运行 JVM/Scala 测试。

**已实施的限定合同：** [AsyncEventQueue](../../modules/query/rdd/src/async_event_queue.cpp) 继承真实SparkListenerBus。保留构造时固定bounded FIFO、capacity getter动态读取、全局typed default先校验再读raw per-name override；drop counter、processing timer、先移除再注册同名size gauge和类timer接原registry。queue容量配置默认10000、版本2.3.0；exitTimeout为毫秒、非负、默认0、版本4.0.0。原先队列取出后仍在callback中的事件继续计入eventCount；正常处理和poison消费才减计数。计时finally失败覆盖原失败，逃逸时不减count；不是把失败也算drained。null event在count++后拒绝，保留源LinkedBlockingQueue错误出口的pending count。

start单次，stop-before-start拒绝；首次stop先stopped CAS、count++、**阻塞put poison**，然后非self join。重复queue.stop仍join；self stop跳过join。配置timeout仅约束join，**不能约束满队列的poison put**。waitUntilEmpty用eventCount、绝对墙钟deadline与10ms轮询，不能仅测FIFO为空。post只检查一次stopped；保留源post/stop竞态，竞争post可能落在poison后而不处理/count遗留，不承诺更强线性化。停服后的新post直接返回，不增加drop。drop日志首条一次、累计警告60s CAS限频；payload trace/日期格式与完整脱敏留分发owner后补，不输出原始载荷。

**异常与真实接缝：** dispatch的marker withValue只包内层dispatch，恢复后才进入[Utils.try_or_stop_spark_context](../../modules/query/rdd/src/utils.cpp)；普通native异常请求`SparkContext.stop_in_new_thread`后吞掉，fatal再抛，ControlThrowable直接重抛且不请求stop。native流控制类型不继承std::exception，既有ListenerBus/EventLoop NonFatal桥会排除它，不把控制流当普通用户错误。任意JVM专属异常映射仍未完成。`remove_listener_on_error`调用整个LiveListenerBus原remove角色，不改成仅本队列移除；LiveListenerBus原remove角色现已由真实实现消费，SparkContext stopInNewThread现已用原生daemon实现同对象stop/log/rethrow，见下节；完整stop主体仍明确拒绝，不能当成已实现生产停服。Context stop guard与全退出链最终必须接真实宿主。

**C++寿命适配（不改源停服机制）：** 原类是bus内部队列，native要求shared-owned queue及仍有owner的parent才能start。内部Queue→Bus backlink为weak，worker start lease强保活**同一原queue和bus**直至callback/动态作用域/失败处理完成，避免bus→queue→bus永久环和timeout后raw this悬空；非运行期独立保留queue不能复活已释放parent，start/remove显式拒绝。实际bus-owned调用路径保持parent存活，真实bus内部组合已验证该交接，生产宿主尚未安装；不是用weak丢弃活动callback。size gauge直接持有**同一实际FIFO**，不捕获outer queue，也不建立第二计数；source移除后gauge仍可读、同名重建换gauge，counter/timer仍复用。构造gauge注册回调先于native线程capture，保留原初始化顺序。FIFO用std mutex/cv实现所需offer/put/take/size合同，不移植JDK双锁算法或宣称同等吞吐；已核JDK同一参照tag LinkedBlockingQueue.java:255-259,298-299,326-353,403-446的容量、offer、put、take与size。put/take、非空waitUntilEmpty及尚未终止的join入口消费并清除既有当前线程interrupt标记；外部唤醒已阻塞wait的interrupt尚未接，不能假定具备该能力。native await_termination/uncaught_error用于区分timed stop与真实退出/异常观察；NEW join不是未来start的准入围栏。

**消费者与验证边界：** [async_event_queue测试](../../modules/query/rdd/tests/async_event_queue_test.cpp) 使用实际queue/指标/线程/同步分发、测试other-event载荷与bus/Context角色夹具，不把角色夹具写成完整LiveListenerBus或生产Context。原JobEnd payload不在当前分发支持域，用other-event保留原队列时序与因果；完整payload仍归分发owner。本节历史报告没有多机、完整bus COW/缓冲/并发stop/SPARK-30285或真实Context停服证据；本批bus组合见下节。独立审查后同页旧措辞已对齐为“完整bus/生产宿主未装配”，文档一致性补验只覆盖该文档修订，复用前述未变代码证据。

**下一阻塞：** 完整多队列装配已按原LiveListenerBus合同接入，见下节；stopInNewThread独立线程已接下节内部组合；继续接Context完整stop/marker guard、线程入口和DAGScheduler登记/终态围栏。日志格式、额外payload/JVM类型分支等非阻塞细节在本owner后补，不改变目标完整范围。


<a id="live-listener-bus"></a>
### LiveListenerBus：完整内部多队列组合

**固定来源：** Spark4.0.1 同一固定提交的 `LiveListenerBus.scala` 全文，`AsyncEventQueue.scala` 全文；`SparkListenerSuite.scala:61-260,490-660,777-796` 的生命周期、drop、两种中断、SPARK-30285、capacity及延迟夹具。另核 `MetricsSystem.scala:161-171` 的registerSource消费点及 `SparkCoreErrors.scala` 的nonEmptyEventQueueAfterTimeoutError原工厂。这份bus证据未验证MetricsSystem完整类、命名/配置、sink或宿主生命周期；来源/命名及内存配置现状见[来源owner](#metrics-system-sources)，没有运行JVM测试。

**实现与真实消费者：** [LiveListenerBus](../../modules/query/rdd/src/live_listener_bus.cpp) 现在是实际可构造的原bus，不再仅post/removal角色。原conf与唯一LiveListenerBusMetrics、原AsyncEventQueue/SparkListenerBus、DynamicVariable/native thread组成同一内部链；现有ResourceProfileManager仍持原bus类型。构造必须传真实conf，不提供隐藏默认配置；既有两个role夹具同步采用该构造。首次start之前post只累积无界buffer，numEventsPosted每次bus.post仅增一次；start依次启动各queue、将原buffer按顺序offer到各自bounded FIFO（因此仍可能drop）、发布buffer=null，最后调用原MetricsSystem.registerSource角色。无buffer的稳态post不持bus monitor，投递持有同一COW快照。新队列add listener→若bus已start则start queue→最后发布；已有queue直接添加。四个原named queue常量、精确ClassTag查找、capacity动态读取与source测试视图已保留。

**并发/错误：** add/remove/start使用可重入monitor，实际队列列表为COW不可变shared快照；writer串行化只负责发布，旧快照/queue的native释放在发布锁外。remove先移除全部queue中的listener，再对空queue执行stop/删除，只在started且未stopped时stop。bus.stop没有monitor，首次stopped CAS后逐queue.stop并clear；重复bus.stop直接返回，不能替换为重复queue.stop的join行为。保留原SPARK-30285锁顺序，不用一把全局锁包住等待。启动/注册失败不回滚started，不提供静默重试；原post/stop及add/start/stop竞态没有被扩成更强的线性化保证。waitUntilEmpty所有queue共用一个墙钟deadline，Java long加法用显式native环绕；超时抛native TimeoutException并保留原消息，不把超时视为空。

**native所有权接缝：** 真实bus由shared_ptr拥有；控制方法执行期间保留self，Context及MetricsSystem参数按值强持原provider，避免重入/并发释放调用参数。构造Queue的native线程仍在原时点capture，listener回调中新增queue会继承true；动态作用域恢复原继承值，不能一律恢复false。queue worker lease保留同一bus和queue，故timed stop/队列移除/clear后仍存活的callback继续安全运行；gauge保留真实FIFO而不强持outer queue。stop返回不是全线程退出围栏，也不是宿主完整停服/GC的证明；已有外部interrupt唤醒与终态全部登记对象清理范围仍须随宿主接入核对。没有另造活动队列索引或覆盖源COW权威。

**验证与原测试差异：** [live_listener_bus测试](../../modules/query/rdd/tests/live_listener_bus_test.cpp) 消费真实bus/queue/指标/线程，包括真实ResourceProfileManager→buffer→ResourceProfileAdded listener。其余队列时序用已支持other-event载荷代替未迁入JobEnd payload，保留原因果与计数；完整payload仍归分发owner。这份bus测试的MetricsSystem夹具观察原registerSource；现已显式传入原instance/conf，仍将同一Source实际registry挂到父registry观察动态指标。实际类的来源机制另见[来源owner](#metrics-system-sources)，不能据此宣布MetricsSystem类已迁完。Context测试provider只观察原stopInNewThread请求，不冒充实际停服。独立审查发现的旧owner状态残留已同步纠正，文档一致性补验只覆盖修订后的文档，代码与前述制品相同。未证明生产PG→Context→DAGScheduler调度、多机、实际Task生成/恢复、完整MetricsSystem或任意JVM异常/中断能力。

**下一主干与待办：** 原stopInNewThread已接下节，继续接Context完整stop/stop guard与必要宿主/线程入口，再回原DAGScheduler登记、Stage/Job共享回链、Task生成和已批准的终态清理。MetricsSystem必要内部组合沿实际依赖核对，[来源登记/查询与命名](#metrics-system-sources)已接实际类，[原静态来源与普通sink生命周期](#metrics-system-lifecycle)已接，默认servlet/生产宿主仍拒绝未安装路径，不拿局部合同或测试provider当模块闭合。日志格式/额外payload、反射加载extraListeners、JVM专属异常映射、外部中断唤醒留本owner及相邻原owner后补；必要退出/身份合同不可作为非阻塞细节跳过。本节只闭合限定的内部bus组合，runtime-scheduler整体继续移植中。


<a id="context-stop-thread"></a>
### SparkContext.stopInNewThread：同对象异步停服交接

**本批固定源码：** Spark4.0.1同一提交 `SparkContext.scala:2278-2297`：每次创建 `stop-spark-context` daemon，调用同一个Context.stop()，catch所有Throwable、logError、再抛；helper不join也不做once gate。已核 `Utils.scala:1277-1295` 与既有AsyncEventQueue外层错误出口，不能把Utils的ControlThrowable绕过策略误用到该helper。`SparkContextSuite`全文检索未定位直接stopInNewThread用例；已读其54-77构造失败/Env身份、571-579重复stop、592-619属性继承，以及`SparkListenerSuite:61-71,814-823`直接listener stop保护。它们不直接证明新native helper或完整stop清理顺序，不声称上游没有相关测试。

[实现](../../modules/query/rdd/src/spark_context.cpp)现在使用真实NativeDaemonThread。SparkContext通过shared_from_this捕获**原对象**，body覆盖stop、错误日志及重抛，保证调用者释放最后外部owner后对象仍活到这些访问完成；不复制Context、线程槽或构造替代host。每次请求均创建worker；完整stop自己的stopped CAS仍是将来唯一停服状态权威，不在helper另加关闭计数/状态。原marker/动态变量在构造时继承，不偷偷清false。未知未绑定原生线程或非shared-owned Context在启动前拒绝；放弃本地daemon wrapper不阻塞，不增加隐式join。`log_stop_error`是原Logging.logError的native桥，默认记录std错误文本或non-standard exception，完整堆栈/OS线程命名仍归日志/线程owner待办。

**真实内部交接与证据：** [context_stop_thread夹具](../../modules/query/rdd/tests/context_stop_thread_test.cpp)使用实际listener fatal→AsyncEventQueue→Utils→原SparkContext.stop_in_new_thread→测试stop consumer→同一LiveListenerBus.stop，验证stop发生在另一线程并可join原queue；stop consumer只负责该bus，不是完整应用Context。另验证构造继承/原身份、父子绑定独立、重复请求、普通/fatal/nonstd/ControlThrowable日志前的原exception_ptr、body/日志期间最后owner释放及worker上析构、未绑定/栈对象/default stop拒绝。helper不暴露其局部daemon句柄，日志后的最终uncaught通道只有实现/已独立测试NativeDaemonThread的证据，不为断言造新观察API；本批没有运行故障注入验证底层线程启动分配失败。

**完整stop仍是关键阻塞，不能缩成bus.stop：** base `stop()`继续明确拒绝未安装的完整生命周期，stop(exitCode)、stopSite、listener guard、stopped CAS与组件退出尚未迁入。已独立核对并由主线程复核原 `SparkContext.scala:2310-2409`：先stopSite/getCallSite/日志、marker检查，再CAS；重复调用仍先作入口检查，CAS胜者才清理，其余不等待首次清理。stopped包括“正在停止”，不是退出围栏。之后按hook/ApplicationEnd→driver/UI/cleaner/allocation→DAG→plugins→bus→metrics.report→storage/event-log/shuffle/heartbeat/progress→Env→status store→当前线程TLS/default profile/activeContext退出。源tryLogNonFatalError只隔离NonFatal；fatal或未保护close可阻断后半清理，stopped仍true，不能改成可重试关闭状态机或catch-all后宣称源等价。原多数Context成员保留，仅特定引用和全局Env置空；不能以reset所有shared_ptr冒充完成。

进一步已核固定DAGScheduler.stop:3112-3125、MetricsSystem.report/stop:108-120、SparkEnv.stop:108-140及构造失败:725-735：DAG先于plugins/bus；metrics report在bus之后，metrics.stop由更后的Env负责；Env内部并非逐项异常隔离。当前MetricsSystem的[来源查询/命名](#metrics-system-sources)及[原report/stop内部控制流](#metrics-system-lifecycle)已接，生产Context/Env安装仍未完成，SparkEnv没有完整stop/metrics/RPC；旧master query-local DAG.abort与TaskSchedulerQuery.detach不能直接冒充application stop(exitCode)。这些对应是静态证据，不是已实现能力。下一步须核真实application Context构造、组件ownership和既有Master/QueryService/Worker退出，再逐项适配；JVM hook、Python/UI/plugin/Hadoop等按实际用途核定替换或排除，未核实者保留待核实，不按目录整体删除。PG Portal/会话与DuckDB Task取消/内存/spill继续由原owner负责；Stage/Job终态解除仍按用户已批准的scheduler围栏后清理，不借本helper扩大成通用清指针策略。


<a id="dag-events"></a>
## DAGSchedulerEvent：原节点字段与引用合同

**固定源码与消费者核对：** Spark4.0.1同一固定提交 `scheduler/DAGSchedulerEvent.scala`全文，22种直接事件及58字段；`DAGScheduler.scala:343-362,952-974,1118-1134`的完成/提交/按tag取消生产点及`:3130-3225`完整消费match。`DAGSchedulerSuite.scala:5220-5233` completion helper及原提交/取消流程是对应依据，不把节点UT当作原DAG流程已通过。事件定义的SHA与现有固定来源索引一致。另读Scala2.13.16官方compiler `Typers.scala:1474-1483,2112-2113`（仅case类检查case祖先）、`Namers.scala:1149-1173`（只检查直接parent的sealed/file约束）；运行证据目录的event-source-provenance保存官方URL/版本/SHA。这是规则源码核对，未运行Scala compiler/JVM测试。

[永久节点定义](../../modules/query/scheduler/include/lemo/scheduler/dag_scheduler_event.hpp)保留原族：JobSubmitted/MapStageSubmitted；Stage/Job/Group/Tag/All取消；Begin/GettingResult/Completion；ExecutorAdded/Lost、WorkerRemoved；StageFailed/TaskSetFailed；ResubmitFailedStages；SpeculativeTaskSubmitted；UnschedulableTaskSetAdded/Removed；RegisterMergeStatuses/ShuffleMergeFinalized/ShufflePushCompleted。字段顺序及const描述、原default properties=null、speculative index=-1、group cancelFutureJobs=false已接。后者用原顺序3参构造加(group,reason)重载表达C++不能在必需reason之前放默认参数的问题。两个case object为私有构造的稳定singleton，不可copy；sealed root仅允许原直接子类，普通case不擅自加final，保留原允许的非case间接派生。没有临时kind字段或替代事件协议。

**语言接缝与身份：** Scala Array[Int]/Array[Long]为shared-owned mutable vector，复制事件仍为同一数组，保留顺序/重复，不变成值快照；原properties保留同一LocalProperties而非在节点构造中擅自clone（clone属于submit入口）。Task函数由shared_ptr持同一既有ResultStage::Function，复制不会复制mutable closure状态；后续Stage工厂须继续持有/转发该同一callable。原Seq容器用值快照vector表达，元素仍持原对象；Completion.result为已有native opaque std::any槽，可持原IteratorNode lease，不新增行codec或本地计算。Option[Throwable]与Option[Promise[Seq[ActiveJob]]]分别用optional exception_ptr/optional shared promise，保留None、Some(null)和原异常/Job身份。容器可变操作仍须由拥有者同步，不声称移植完整JVM内存模型；正常生产者应在发布后保持提交描述稳定。

**范围内验证：** [dag_scheduler_event夹具](../../modules/query/rdd/tests/dag_scheduler_event_test.cpp)核22种构造/字段/default、const/直接seal/copy合同、None/Some(empty/null)、实际RDD/Stage/ActiveJob/JobListener/LongAccumulator与opaque native lease，复制后数组/closure/属性仍共享原对象。实际EventLoop记录型consumer验证Completion与JobTagCancelled两个事件的同一对象/FIFO/单逻辑线程传递、producer释放后的载荷寿命及Promise返回同一ActiveJob序列，退出使用真实fence。均未改生产保护逻辑。）及最终事件夹具与文档补验；修订只补夹具TaskContext角色及自身Input类名，复用未变Stage/EventLoop/module制品证据。这是字段/引用与队列接缝证据，**不是DAGSchedulerEventProcessLoop、handleJobSubmitted/cancel/completion或真实Task调度验证**。

**必要前置与真正阻塞：** [Task永久基类及kill/累加器收集](#task-core)已迁入；TaskEndReason、MergeStatus、JobArtifactSet仍仅原类型forward引用；TaskInfo/ExecutorLossReason及[TaskSet](#task-set)已接永久定义与非空事件字段消费者。未造空实现或在测试中伪造同名生产类型；余下forward字段只按源case构造允许的null验证，非空载荷行为仍没有证据。主任务所需peer定义、DAGScheduler原构造/配置/Source/EventProcessLoop、JobWaiter、Stage创建/真实资源收集与tracker注册/cache来源、Task提交及已批准终态清理仍须沿依赖迁入。没有新建只装登记helper的临时scheduler；生产Stage↔Job私有写口仍未启用，不提前形成缺退出机制的图。merge/push等可选分支按原consumer与配置判必要范围，未支持时须拒绝，不能把forward声明当作已支持。

**非阻塞API待办：** Scala Product、值equals/hash、命名copy/反射/显示便利API未迁；当前C++copy只声明已验证的原引用与值字段复制，不等于完整Scala case-class生成API。native owned String不是完整Scala null-String/JVM Any语义，所需额外类型域由实际caller核定，不能以结构UT掩盖。必要消费者用到时须按固定源码补齐并验证；不为这些便利分支推迟原DAG主干，也不将目标内必要能力永久排除。


<a id="task-metadata"></a>
## TaskInfo、TaskLocality/TaskState 与 ExecutorLossReason

**状态：2026-11-22，永久元数据定义与DAGSchedulerEvent非空载荷接缝已实现并通过本批五项聚焦验证；真实Task提交/处理未接。** 固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读`scheduler/TaskInfo.scala`、`TaskLocality.scala`、`ExecutorLossReason.scala`、`TaskState.scala`、`executor/ExecutorExitCode.scala`、`util/SparkExitCode.scala`全文；TaskState/两种ExitCode位于原索引根目录外，本批已按固定Git tree/blob/摘要补入原索引，不能把导航扩充当迁移完成率。

| 原合同 | C++迁入与消费者 | 保留边界 |
|---|---|---|
| TaskInfo构造身份、历史partitionId=-1、可变状态、id与计时 | [TaskInfo](../../modules/query/scheduler/include/lemo/scheduler/task_info.hpp)、[实现](../../modules/query/scheduler/src/task_info.cpp)区分taskId/index/partitionId；BeginEvent/GettingResultEvent/CompletionEvent直接保留同一对象引用 | launching初始true不改变RUNNING文本；markFinished仅断言正时间后写finish/failed/killed，不额外限制枚举；LOST在TaskState.isFailed为true但TaskInfo.failed仍为false，遵循原方法而非自行统一 |
| 浅clone、cloneWithEmptyAccumulables | 累加器元数据序列用共享只读引用，复制保留序列/元素身份；清空clone不修改原对象 | 普通TaskInfo复制保留字段；C++未知派生类须覆盖virtual clone，否则明确拒绝，避免静默切片；动态类型通用复制与完整JVM throwable/catalog属于本节适配待办 |
| TaskLocality枚举/准入；TaskState枚举/终态分类 | [TaskLocality](../../modules/query/scheduler/include/lemo/scheduler/task_locality.hpp)保留五级顺序及condition≤constraint；[TaskState](../../modules/query/scheduler/include/lemo/scheduler/task_state.hpp)保留六值及原isFailed/isFinished；TaskInfo真实消费枚举 | 仅元数据，不宣称TaskSetManager资源offer/本地性调度已经迁移；Scala Enumeration其它辅助API按实际消费者需要补 |
| ExecutorLossReason及case/object字段、默认值、原消息 | [定义](../../modules/query/scheduler/include/lemo/scheduler/executor_loss_reason.hpp)、[实现](../../modules/query/scheduler/src/executor_loss_reason.cpp)保留原普通派生类型与singleton身份；ExecutorLost直接持有非空reason | native owned string覆盖非null字符串；不实现Scala Product、JVM序列化或日志JSON；app-caused标记不等于已安装失败重试策略 |
| SparkExitCode/ExecutorExitCode与两参ExecutorExited | [Spark常量](../../modules/query/rdd/include/lemo/rdd/spark_exit_code.hpp)、[Executor解释](../../modules/query/rdd/include/lemo/rdd/executor_exit_code.hpp)保留固定数字和九种已知消息，未知码只在>128时附信号推测 | 只是元数据，不启停进程、不把native操作系统码重新解释为Spark码 |

**上游测试对应：** 已读`JsonProtocolSuite.scala:670起/1255-1269/1505-1522`的历史partitionId与字段/accumulables比较；`TaskSetManagerSuite.scala:239-282`的SPARK-46383完成后清空累加器，以及`685-705`的不同app-caused丢失原因与launchSucceeded使用。它们提供字段与后续消费者语义，不表示本批移植或运行了JSON协议、TaskSetManager、Task执行/重试。按归档文件名未找到专属TaskInfoSuite；core测试正文查cloneWithEmptyAccumulables/timeRunning/TaskLocality.isAllowed/explainExitCode没有直接命中，不能据此宣称上游没有测试。native聚焦断言以已读方法原文为边界，测试对应缺口明确保留。

**适配与非阻塞待办：** duration未完成错误保留`_LEGACY_ERROR_TEMP_3026`分类和原消息，由TaskInfoDurationError承接；完整SparkThrowable格式/catalog和未知派生TaskInfo的通用动态clone未移植。完成条件分别为真实诊断消费者格式/分类交接，以及实际派生消费者保持动态字段与浅引用的复制验证；未实现时明确拒绝，不切片。Scala Enumeration额外API、nullable字符串和Product/元数据JSON按实际消费者补证；不在本批补齐所有语言辅助能力。当前没有生产派生TaskInfo消费者，这些差异不阻塞现有元数据域。

**真正主干阻塞：** TaskEndReason/MergeStatus/JobArtifactSet必要定义、真实Task构造/运行与TaskSet提交组装、源DAGScheduler原构造/JobWaiter/EventProcessLoop与真实producer-handler、Task生成/执行接缝、Context完整stop/异步访问围栏和已批准终态回链清理仍未齐；不得因非空字段测试升级整个runtime-scheduler状态。本批五项task_info/executor_loss_reason/dag_scheduler_event/stage_metadata/module_boundaries通过；首轮编译失败因TaskInfo析构声明重复，未执行测试断言，修正后保留原范围验证。这仅验证元数据与直接消费者，不证明真实调度、线程并发或故障恢复；未运行上游Scala测试、PG/SQL、真实集群或nightly。独立审查固定完整源码快照并核对固定上游；结论不扩大测试范围。不为整理状态重跑历史场景。


<a id="task-set"></a>
## TaskSet提交描述与Task运行前置

**状态：2026-11-22，TaskSet提交描述及事件载荷接缝已迁入并通过本批三项聚焦验证；当时实际提交/Task 运行尚未接。** 当前 master 的提交路径见[原生 TaskSet 提交](#native-task-submission)。 固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读`scheduler/TaskSet.scala`全文、`FakeTask.scala`构造helper、`TaskSetManager.scala:65-105/134-140`实际字段消费者、`TaskSetManagerSuite.scala:76-83`的TaskSetFailed观察。原索引已含TaskSet，未找到专名TaskSetSuite，不据此推断无间接覆盖。

[TaskSet](../../modules/query/scheduler/include/lemo/scheduler/task_set.hpp)按原顺序保留tasks/stageId/stageAttemptId/priority/properties/resourceProfileId/shuffleId；id只由stageId.stageAttemptId生成，to_string保持`TaskSet `前缀。tasks以共享数组容器、properties以原LocalProperties引用持有，不拷贝为另一套Task值协议，不从任务数组推导分区域或额外验证参数。None与Some(0)、nullable数组/属性、空数组仍能描述；这不表示TaskSetManager能够接纳空或无效Task数组。源class可派生，native保留虚析构/显示覆写。

**真实消费者与证据范围：** DAGSchedulerEvent.TaskSetFailed已包括永久TaskSet头并直接强持非空同一对象；[task_set_test](../../modules/query/rdd/tests/task_set_test.cpp)验证原字段/引用、id、独立输入、空/None/极值及producer释放后的事件保活和最终释放。未伪造同名Task，数组测试只用空数组或源nullable字段；非空Task元素与数组任务顺序已接[Task基类验证](#task-core)；执行/重试与真实TaskScheduler提交仍未验证。原FakeTask只是源构造/消费者证据，不作为本项目生产Task。

**非阻塞待办：** `TaskSet.logId`的lazy MessageWithContext/结构化日志上下文未迁入，当前没有该API，也不返回空上下文；完成条件是实际日志消费者保留同一stage/attempt键与懒初始化错误语义的验证。普通字符串显示已接，日志辅助缺口不缩减最终目标。容器与Properties沿已有native域，不宣称JVM对象/反射兼容。

### Task.scala主干接缝核实

Task.scala全文与TaskContext.scala:164-191、TaskContextSuite.scala:153-210/430-478已读取。下表是后续实施前置，**不是已实现Task或已批准替换机制**；不造只装run回调的临时Task/scheduler。

| 原合同与范围 | 当前实际接缝 | 必要补齐与验收边界 |
|---|---|---|
| Task.scala:68-117，metrics恢复、CPUs>0、捕获本次环境、registerTask与构造Context | TaskMetrics对象/注册已有；TaskContextImpl已消费[真实MetricsSystem来源查询](#metrics-system-sources)，现可构造；应用生命周期/Task宿主仍未安装，TaskMemoryManager只有forward | 先补实际指标来源/环境角色与Task持有同一attempt/context，不能用空provider宣称可运行；JVM closure serializer/native metrics附件映射尚须核准 |
| :119-147与TaskContext.scala:164-191，TLS/运行线程、预kill、body、failure/completion监听器与finally | NativeExecution Worker已接TLS、原listener helper及本地错误附件，按本节首包报告有限验证；完整source Task owner未接 | 预取消必须阻止body；body原异常仍为主异常，监听器失败不得跳过其它收尾；C++本地拥有附件已按[错误接缝](#task-error-attachment-adaptation)实现，远程结构化交接仍未批准，不能吞错或换成仅成功回调 |
| :148-168，释放本次环境资源、finally清TLS且保留Task.context供FetchFailed观察 | NativeTaskIterator直接路径使用Context completion；生产Worker已沿既有TaskSpec安装native Context，DuckDB资源/退出仍归原owner，限定范围已验证 | DuckDB继续拥有本地内存/spill；源unroll heap/offheap释放不能照搬成第二内存管理器。实际native清理与资源唤醒替代须保留错误/寿命约束后接入，不把completion当候选发布或槽位释放 |
| :200-219，非零内部metrics加外部accums，失败过滤countFailedValues | [真实Task收集](#task-core)已消费TaskMetrics/Accumulator标记 | resultSize=0例外/原对象身份已验；独立实例恢复/回传与driver接纳未闭合 |
| :231-248，保存提前kill原因，同monitor检查interruptible后立即signal或pending | [Task.kill](#task-core)已消费原monitor/pending与signal引用；Worker同Attempt取消仍为唯一生产owner | native signal尚未装入实际run线程/Worker连接；完整预取消、线程唤醒和IO停止仍须组合验证 |

上游TaskContextSuite:153-210明确body失败时仍调用failure/completion且保留原异常及附属错误；430-478验证外部失败计数过滤、内部只返回resultSize=0与spill=10。只读取这些断言，未迁入/运行完整Scala suite，也未宣称已有native原语覆盖Task.run真实组合。plugins/CallerContext/InputFileBlockHolder/Barrier与JVM serializer的独立实现、native消费者必要性尚未核实，既不能一概列为必重写，也不能无依据删除。

**后续主干：** 真实MetricsSystem.getSourcesByName→TaskContextImpl.getMetricsSources已接；继续沿Task执行宿主/取消与错误附属信息边界核对/迁入，再组合完整Task.run/kill/collect；Stage↔Job生产登记和终态围栏门槛保持。原Worker候选发布/Attempt/退出权威不变，具体边界归[Worker设计](../design/worker.md#task-到达后的功能契约)。

代码与测试固定完整源码快照进行独立审查；这些证据不认证Task执行、真实调度或上述Task.run前置已闭合，未运行上游Scala、PG/SQL、故障恢复或nightly。


<a id="worker-task-context-proposal"></a>
### Worker NativeExecution TaskContext（首包有限闭合）

**首包身份域、零 wire 生命周期与完整本地错误附件已实现，完成产品构建、限定范围测试与固定源码独立复审。** 证据按本节末尾区分首轮九项通过和修正后两项复验，不把首轮失败报告写成整体通过。 取证基线为 `aa8f6502`；`Task.run` 完整 source 宿主及 metrics 恢复仍按[Task 基类状态](#task-core)明确拒绝。远程结构化附件和额外运行元数据的协议扩展尚未批准。 目标是给现有 Worker 的一次真实 EP Task 安装上下文与原 body/listener 生命周期，不增加 Task 类壳、第二 Attempt/指标权威或逐条 RDD 解释执行。生产当前不调用 `scheduler::Task::run`：`WorkerServer::Impl::grow_threads → execute → WorkerNode::execute → execute_task` 已完成 DuckDB 计算，Unsupported 不能解释成生产执行中断。唯一状态/发布/资源退出 owner 仍见[Worker 合同](../design/worker.md#task-execution-contract)。

**固定上游依据。** Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，本次复核 `Task.scala:95–169`、`TaskContext.scala:164–191`、`TaskContextImpl.scala:141–146,203–265`、`Executor.scala:640–695,772–815,868–875` 及 `TaskContextSuite.scala:153–272`。`runTaskWithListeners` 只包含预中断检查、body、failure/completion；body 原 Throwable 保持身份，监听器错误附属到它，finally 再次 markCompleted 但不重跑已完成监听器。body 成功而 completion 失败时，failure listeners 也必须运行，整体失败。CPU/环境登记、metrics 恢复、TLS、plugin、外层内存清理、结果前再查取消及宿主运行登记不属于该 helper。现有原生代码只能适配这些实际宿主，不能据 helper 完成宣称整个 Task.run/Executor 已迁入；JVM closure、unroll 内存和 GC 指标不照搬。

#### 身份与字段来源：先决定 Context 描述什么

[NativeCompiledStage](../../modules/query/runtime/master/include/lemo/master/native_job.hpp) 明确允许多个 source Stage 共享一个 execution Stage；`PlanTask.partition_id` 是 parent-RDD 域，尤其不等于 Union Task ID。[Native Stage Domain](../../modules/query/runtime/master/src/query/native_job.cpp) 验证冻结 Task 及可选 original partition，只提供 provenance，不认证 Shuffle read coverage。因此，一个 Worker EP Attempt 既不天然对应唯一 source Task，也不能从整数相同推出身份相同。

| 字段/事实 | 唯一现有来源 | 最小生产范围是否需要新传输 |
|---|---|---|
| query、实际 EP stage/task/attempt | `TaskIdentity`；TaskSetManager 分配并保持原 Attempt，Worker TaskRuntime 按规范请求去重 | 已在 TaskSpec 内；直接借用，不重新分配 ID |
| EP Stage round | DAGScheduler 的 `StageExecutionIdentity`，TaskSetManager 的 `execution_` | 最小范围不消费该字段。RemoteTask.log_context 虽传 round，但明确排除 canonical/replay；若升级为运行合同，必须新增 canonical 元数据，不能复用日志字段 |
| source Stage/Shuffle 与 EP 坐标 | NativeJobCompilation/NativeCompiledStage 的显式映射 | 最小范围不要求 source getter；以后必须传可证明的映射，不能任取 source Stage |
| 原 RDD partition、分区域 | 固定 ExecutionPlanSnapshot/PlanTask.partition_id 及源 RDD 域；并非 task ID 或仅缺失任务数 | 当前 `typed_execution.cpp::task_binding` 未传 partition_id；仅在 source consumer 启用时增加明确描述 |
| source stage-attempt、全局 taskAttemptId、attempt number | 必须来自真实 source Task 宿主及其绑定；现 EP round/Attempt 不是自动等价物 | 当前没有完整可直接复用的映射；不能哈希/拼整数或在 Worker 新开计数器伪造 |
| LocalProperties | NativeJobCompilation 的 properties；源 TaskSet 保留其原属性引用 | 当前未传 Worker；最小范围不声称提供属性查询，真实 consumer 需要时规范传输其快照 |
| cpus/resources | 真正调度分配及 Worker 资源 owner | slot、DuckDB threads、内存上限都不能自行解释成 Spark cpus/resources；最小范围不开放假值 |
| 原 TaskMetrics/accumulator 身份 | driver 的实际 metrics provider/注册元数据，之后由原 Task 结果消费者接纳 | 当前缺恢复/回传组合；Worker AttemptSummary 仍是独立诊断，不伪装成 source TaskMetrics |
| 当前取消、连接停止、执行退出 | AttemptReceipt 的取消 token、TaskRuntime、实际 DuckDBExecutor、原 execution_exited_locked | 全部本地复用；不增加 wire，不新增取消/终态 ledger |

**本次已采用的 API 适配：同一个 TaskContext 显式区分 SourceTask 与 NativeExecution 身份域。** `TaskContext::domain()` 与 `native_execution_identity()` 提供身份域及只读四元投影；源域保留原 getter 合同，native 域中没有映射的 stage/partition/taskAttemptId、properties、metrics、cpus/resources getter 明确 Unsupported，不能填 0、空 metrics 或 EP 数字。原 source TaskContextImpl 的构造和消费者继续按 source 域工作；Worker 不构造一个假 source Task。Worker 通过同一个 TaskContextImpl 的 native 构造消费取消观察、TLS、资源/监听器生命周期子合同；内部 source 元数据为真实缺失的 optional，不构造零值 source Context。它不等于完整 Spark Task.run，`Task.run` 仍需其真实 source Task/metrics 宿主。NativeExecutionIdentity 定义在 task_context.hpp，仅含标准库值；Worker 逐字段投影本次规范请求身份，PRIVATE 依赖 lemo_rdd，rdd 不依赖 protocol/Worker/transport。

**现消费者的安全限制（不能据 NativeExecution 类型存在放行所有回调）。** 当前 `NativeBatchRDD::compute`（`modules/query/spark_task/src/native_rdd.cpp`）读取 partition_id 校验真实分区；`ShuffleWriteProcessor::create_metrics_reporter` 读取 task_metrics；`Task::collect_accumulator_updates` 读取 task_metrics，`Task::kill` 的不可中断日志读取 task_attempt_id；`SQLExecutionRDD::compute` 查询 local properties。上述 source 路径不能改用不完整 native Context。`NativeTaskIterator` 自身只依赖 create_resource_uninterruptibly/中断检查/完成监听器，但其现 NativeBatchRDD 调用方仍需 source partition，不能仅因 iterator 可用就声称整条 RDD 路径兼容。

另外有**自动 TLS 消费者**：`modules/query/sql_configuration/src/internal/sql_conf_scope.cpp::SQLConf::get` 发现 TaskContext 后构造 ReadOnlySQLConf，后者立即读取 get_local_properties；`modules/query/rdd/src/accumulator.cpp::read_object` 会向当前 Context 注册真实 accumulator。没有 properties/metrics 的 native Context 会使这些路径明确失败，不能静默跳过或造 empty metrics 修补。当前核对 Worker→task_execution→fragment/Executor、storage/transport 路径未发现上述 source 调用；这只支持现固定 native body 的候选安装域，不保证未来 plugin/监听器任意调用安全。实际 SQLConf/accumulator 自动 TLS 拒绝及 source 恢复的跨模块断言已在首轮报告通过；触发上述路径则必须先接真实来源或缩小安装域，不能以 Unsupported 作为生产兼容证明。已安装的 source Context/已有 listener 不能原地降级为 native 域；并行/嵌套 scope 退出恢复原同一 Context。

**仍未闭合的 source 主干。** `scheduler::Task::run` 仍需真实 source→EP Task 映射、attempt/资源与 metrics 宿主；NativeBatchRDD/NativeTaskIterator 的直接 Context 路径不能作为 Worker source Task.run 完成证据。首包没有新增 Task 派生包装，也没有启用缺少真实字段的 source consumer。

#### 真正 body 边界与宿主接口

当前最小宿主接口只交接：借用本次规范 EP identity；持有同一 Context 与本轮错误附件；原 Attempt 的取消观察/停止适配；调用原准备和计算 body 并返回已准备候选。Context 不提供 admit/start/retry/succeed/publish/release-slot。工作线程入口建立 scope，退出恢复原 TLS，不能在 Query/规划线程串行持有所有 Task；并行执行线程各有独立 Context。native 取消适配两个回调只持原 Attempt token，检查仍抛原 Cancelled；完整 body 继续调用原 check_cancel。Context 逃逸后不持悬空 Worker this/entry 回调，原请求仍由 TaskRuntime 取消及实际 executor 停止；不允许 `Task.kill` 产生另一条绕开原 Attempt 的生产裁决路径。生产接入不需要 `scheduler::Task` 派生包装。

| 原 Worker 阶段 | 当前归属及必须保留的顺序 |
|---|---|
| admit/start_next、运行登记 | 原 TaskRuntime；成功接纳和启动不代表计算已开始。预取消排队项仍走原路径，不强行构造 Context |
| `Impl::execute` 首次 check_cancel、输入准备、实际连接与停止绑定 | 属于本次 body；Context scope 在首次检查前建立。输入准备失败也触发必要 failure/completion，原 RAII 和预算 owner 保持 |
| `node->execute` 与 task_execution 原生计算/写出 | 属于 body，继续单一 DuckDB 连接/流与原 stop handler；不改成逐 RDD 执行，不把现有可靠 RAII 迁成测试用 listener |
| 异常后的 check_cancel、finish_inputs、精确 Shuffle failure 选择 | 仍在 body，先由原逻辑确定要传播的异常。取消优先及 selected-block FetchFailed 恢复身份不能被 listener wrapper 覆盖 |
| 正常 finish_inputs、read_result_manifest、materialize_shuffle_outputs | 仍在 body；下载校验/排空、Writer 与计算句柄必须按原合同退出，得到尚未服务发布的候选后才调用成功 completion。只包 node->execute 会把迟到 FetchFailed 错记为成功 |
| failure/completion 与 TLS scope 退出 | body 的计算、Writer、读取与下载资源先退出；所有 listener 必须结束，附属错误已归属。InputCleanup 属于宿主 artifact 退出守卫，保留在 execute 外层跨过服务发布，不能随 body lambda 返回提前清理。body 成功但 listener 失败禁止进入服务发布。Context completed 是资源生命周期事实，不是 Attempt succeeded |
| 最后取消检查、artifacts->publish_locked、succeed_locked | 原 WorkerServer 锁内裁决；允许 body/Context 已完成后因取消或发布失败转为原宿主失败，与 Spark Executor 的 body 后失败边界同类。不得为了使 Context 状态等于 Attempt 状态重跑监听器 |
| 外层 catch 分类、execution_exited_locked、清理与槽位归还 | 原 grow_threads/TaskRuntime；监听器失败也必须经过它。不是 completion callback；保留本次资源/候选的独立持有直至原 owner 退出 |

这里的“返回已准备候选”只是现 `execute` 末尾服务发布之前的内部函数边界，可用原有 ResultManifest/MaterializedShuffleBlock 值，无新增执行阶段/网络往返。拆分时必须保留现 catch 的变量寿命、连接/输入租约及候选 artifact 持有；InputCleanup 的创建位置仍在输入安装处，执行作用域拥有其 guard，成功发布后、原 execution_exited 之前析构；失败则在原外层分类之前清理，失败删除仍由原 record 保留 staging 配额。不能把宿主 artifact 退出守卫与 body 计算资源等同；不能把 `std::function` 闭包捕获 Context 或 entry 的永久环带入 receipt。实际 producer 是 Worker 本轮 body；实际终态消费者仍是原 grow_threads 分类和 Artifact/TaskRuntime；不是计划期的假 Task 调用。

#### 原异常与附属错误的拥有交接

仍以[错误附属信息接缝](#task-error-attachment-adaptation)为唯一错误适配合同。当前 grow_threads 每轮栈持有 TaskExecutionErrors，显式传入 execute/helper：主 `exception_ptr` 为 body 原异常，附属列表只收集 failure/completion 的实际异常与原 ListenerError 嵌套结构；不使用通用 wrapper 改变 catch 类型，不修改原 Worker 已有取消/FetchFailed 裁决，也不新增全局异常表。正常 body 的 completion 失败以现 TaskCompletionListenerException 为失败。重复 markCompleted 不重复回调；自身附加、重复附加及嵌套聚合的保留规则需按固定源明确，不用去重损失重复发生的错误。

sidecar 在本轮 scope/结束诊断期间拥有异常；execute 的 Context/TLS 退出后，外层原 catch 先完成异常分类，再在 Worker 状态锁外调用完整嵌套 formatter 写入实际 logs/worker.log，最终仍由原 execution_exited 退出。sidecar 保留到本轮结束，不进入永久 receipt，也不以提前格式化字符串替代拥有交接。首包选择完整本地诊断，继续原 TaskFailure category/message/engine/shuffle；不提供完整 source TaskEndReason 附件回传。后续远程结构化附件需要另行批准版本化失败协议与有界值快照，不能序列化 exception_ptr。取消状态下原 failure.reset 仍有效，附件只能作为诊断独立保留，不能使 cancelled 重新成为 failed。

#### 是否需要 Task82 之外的新 wire

**已实现的 NativeExecution 生命周期范围没有新增 wire。** 四元执行身份、原取消和 Worker 本地资源已存在，source getters 保持明确未支持；不消费 advisory round、不开放 properties/metrics。Task82 的 Sort 能力提案不因此改变，也不占用另一个 Task 版本号。

若要求 round、source provenance、properties 或 metrics 描述成为 Worker 运行依据，则它们必须进入 canonical 请求、snapshot、重放一致性和能力协商；当前 RemoteTask.log_context 及 sender-local hold 均不合适。优先扩展 RemoteTask 的执行封套/对应 Remote 能力，不把每次 Attempt 元数据放入 TaskComputationBase 或使同一 Stage 计算缓存失效；此选择可以避免改变 TaskSpec 计算版本，但**仍是新的版本化 wire 合同**，不是“无需协议变更”。TaskSpec 直接执行入口若同样要求这些信息，则必须明确其本地 host 参数或共同封套，不能只改 Remote。仅本轮失败日志附件不需要 wire；结构化远程附件需按失败协议单独协商。具体版本号由统一协议 owner 决定，不在本提案分配。

**现封套实际入口与版本成本。** `modules/cluster/protocol/src/remote_task.cpp::write_remote_task` 按功能选择 LEMO_REMOTE 文本版本（当前最高14），decoder 只接受明确列出的版本，尾部 finish 拒绝额外正文；`make_task_replay` 复用同一 canonical writer，不能只加普通 encode 而遗漏共享 computation/replay 路径。`modules/cluster/protocol_wire/src/worker_wire.cpp::remote_from_wire` 则从 Protobuf RemoteTask 的已知字段重建，`proto/values.proto::RemoteTask` 没有同等文本版本头。生产 `WorkerServer::SubmitTask` 经 protobuf::from_wire→handle(Submit)→make_task_replay→TaskRuntime.admit；SubmitDefinitionTask 的绑定和 broadcast metadata 复用也必须保留新增运行字段。新字段若只加 Protobuf schema，不能证明旧 Worker 会拒绝：旧 receiver 并无本次所需字段的语义校验。

当前可复用的能力门禁是 WorkerInventory.remote_protocol（server 当前报告14）、TaskSetManager 派发的 protocol_ok、NetworkClient::submit 的 inventory 检查及 async/definition 提交同类检查。若采用额外 Context 元数据，建议沿此机制增加 Remote 封套版本/能力，在全部正式 sender 路径选 Worker/发送前拒绝旧能力，更新文本 decoder、Protobuf 转换、snapshot 和 canonical replay；不是复用14而悄悄改变其语义，也无需把独立执行元数据挤进 Task82 Sort computation。成本包含 proto/values.proto、worker_wire.cpp、worker/client.cpp、worker/server.cpp 以及 master 门禁，而不只是 remote_task.cpp。

这种门禁证明的是**正式入口不会把必需 Context 任务发给旧 Worker**，不能夸大为任意绕开客户端的 Protobuf RPC 都被旧 receiver 拒绝。若要求 receiver 本身对未识别的必需 Context 合同也确定拒绝，可选择独立提交 RPC（旧服务明确 UNIMPLEMENTED，新服务强制校验）；这扩大公共 API 和 definition fallback 工作，需另行裁定。当前没有可直接放入任意 canonical 扩展字段的通用机制；日志字段和广播 metadata cache 均不能替代它。是否接受既有 sender 能力围栏，还是新增 receiver 级拒绝入口，是启用新元数据前必须定下的兼容范围；本次最小零 wire 范围不触发这项扩展。

#### 实现文件、关闭条件与必要验证

本次实现涉及 `include/lemo/rdd/task_context.hpp` / `modules/query/rdd/src/task_context.cpp` 的身份域、只读 EP identity/原 helper 与错误附件；`modules/cluster/worker/src/server.cpp` 的实际 scope/body/发布边界；原 TaskRuntime/token 与 task_execution 直接复用，未修改这两处实现。原 TaskRuntime 状态转换和 Task execution RAII 不因接 Context 重写。若选择 source-only 或启用额外元数据，再涉及 `modules/query/runtime/master/src/query/native_job.cpp`、`modules/query/runtime/master/src/scheduling/task_set_manager.cpp`、`modules/query/plan/src/typed_execution.cpp`、`include/lemo/protocol/remote_task.hpp` / `modules/cluster/protocol/src/remote_task.cpp`、`modules/cluster/protocol/src/task_replay.hpp`、`modules/cluster/protocol_wire/src/worker_wire.cpp`、构建组装的 `values.proto`、`modules/cluster/worker/src/client.cpp` 及既有 snapshot/协商入口。只有 source Task 真有生产 host 时才改 `modules/query/scheduler/src/task.cpp`；TaskMetrics 恢复/driver 接纳另需原 metrics owner 的真实消费者，首个 native scope 不宣称完成。

以下列出首包断言与复用边界；具体通过项见本节报告，未包含的扩展仍是后续验证计划：

- `modules/query/rdd/tests/task_context_test.cpp`：source 兼容、native 身份原值且缺 getter 明确拒绝；SQLConf 自动 TLS、accumulator.read_object、NativeBatchRDD/ShuffleWriteProcessor 必需字段消费者的安全安装/拒绝边界；固定上游的 body 原异常身份/类型、全部 LIFO 回调、成功 completion 失败触发 failure、嵌套 listener 再失败、重复 completion；附件活过 Context 且最终释放，无强引用环。
- `modules/cluster/worker/tests/task_runtime_contracts.cpp` 及现 fault worker/CLI Native Job 真实用例：并行 Worker Task TLS 独立；预取消不入 body、输入准备失败、计算中取消、输入排空 FetchFailed、候选准备及最后发布窗口取消；原分类/恢复身份、候选发布、执行计数和槽位直到真实退出才释放。保持现 fault 强度/超时/资源要求，不为了测试新增核心 RPC 或阻塞 Worker 状态锁。
- 实际 DuckDB 计算成功/失败、native stream/Writer 关闭边界；监听器失败不能发布候选，也不能跳过原停止/排空/退出。沿用现真实流测试，不把直接 NativeTaskIterator UT 当 Worker 接通证据。
- 若扩展 wire：`modules/cluster/protocol/tests/task_test.cpp` 等原封套/重放用例覆盖同 Attempt 改 Context 元数据拒绝、快照保真、能力不足调度前拒绝、Stage computation cache 复用及直接/远程入口一致；不改 Task82 Sort 原断言。模块边界、文档与完整改动的独立审查按原 owner 执行。

**首轮里程碑与修正状态：** `5dd301a0` 的本次记录记录11项主检查9通过2失败，文档检查通过；通过项包括 source Task/Context、自动 SQLConf/accumulator 反例、native iterator 与并发恢复。新增 Context 用例在进入 Worker 前因误传两个输入 occurrence 违反原三 map fixture 不变量，已恢复原 `{a,b,a}` 输入域，未改三 map oracle。另一条原 publication cleanup 的 baseline 通过、unwind 失败：新 lambda 使 InputCleanup 在 publish/succeed 之前析构，原 fault 在 remove_staged_files 暂停时正确要求已成功而仍占执行槽位。修正仅将同一 InputCleanup guard 保留到 execute 外层原退出点；原 gate、发布/删除/配额和退出状态机不变。固定 Spark `Task.scala:146–168` 的 Task finally 与 `Executor.scala:640–675,772–775` 的外层资源/成功报告用于区分 body 与宿主退出职责，不宣称 JVM artifact 生命周期与本项目完全相同。两项修正随后随产品重新准备；`03c471fc` 的受影响范围 r2 复验中 native_aqe_rdd_execution（15.58s）与 worker_publication_cleanup（2.28s）均通过，包含新增 Context 成功/completion 失败、取消附件及原 publication cleanup 故障组。该 r2 报告整体仍为 test-failure，因为另一项 catalyst_query_ingress 的 prepared fixture 失败；其独立修正见r3，不能称 r2 整体通过。原 InputCleanup P2 经固定源码快照独立复审已关闭，复审不替代运行证据。

**验证与后续边界：** 首轮九项通过保留其原源码/制品身份（source_sha256 `4f120e1adda8da616dd0b09fd8362f5847d855ffc6479a06cd26a486fba85340`）：accumulator、module_boundaries、native_task_iterator、network_concurrent_recovery、spark_native_rdd、sql_conf_scope、sql_execution_rdd、task_context、task_core；文档检查亦通过。后续修改涉及 Worker 输入 artifact 守卫和新增夹具输入，受影响的两个失败项由 r2 新制品验证（source_sha256 `e45b565fbf330493df138f4edd04523515ea2b9376af0d0998c54d49c2d1b282`），不重复声称九个未重新运行的二进制在新快照都重测通过。首包继续为 native 身份域与完整本地诊断，原 gate、数据、资源和180秒超时未降低；新增两个独立执行及 Context 逃逸 Worker 析构后的 token 观察已随 native_aqe 复验覆盖。该闭合范围不包含完整 source Task.run/driver metrics、额外运行元数据或远程结构化附件，也不代表完整 application 生命周期、任意插件/source consumer 或 nightly 已通过。

<a id="metrics-system-sources"></a>
## MetricsSystem来源注册、命名与TaskContext查询

**状态：2026-11-22，来源/命名与内存配置域及实际TaskContext委托已迁入；原生命周期控制流见[下一节](#metrics-system-lifecycle)，默认servlet与生产应用安装仍未完成。** 固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：实际核读MetricsSystem.scala、MetricsConfig.scala、Sink.scala全文，MetricsSystemSuite全文、MetricsConfigSuite的默认/内存属性/子属性断言及文件用例（后者未迁入），TaskContextImpl.scala:293-294。原internal/config/package.scala:316-317/1102-1110三个Optional字符串声明已进入原Package模块。新增3源码/2测试依赖均与固定Git tree/blob/SHA匹配并加入原索引；这些统计只定位来源。

| 固定机制 | 实际C++实现与消费者 | 尚未闭合边界 |
|---|---|---|
| MetricsSystem.scala:126-185：原instance/conf、registry命名、来源列表与父registry | [MetricsSystem](../../modules/query/rdd/include/lemo/rdd/metrics_system.hpp)、[实现](../../modules/query/rdd/src/metrics_system.cpp)按原先追加来源、锁外登记registry；仅隔离原IllegalArgument名称冲突，不回滚来源追加或更换已有metric。按名查询保留顺序/重复与同Source引用；remove只移首个同对象来源，原startsWith前缀清理不擅自改成路径边界 | 不表示任务失败/Attempt事实或应用宿主已安装；native Source相等域为对象身份，不宣称自定义Scala equals/Product兼容 |
| 原buildRegistryName：namespace优先app ID，仅driver/executor且两ID具备时前缀 | 使用原Package三个Optional条目与ConfigReader，保留namespace变量展开、未解析文字和Some(empty)；其它instance只用sourceName。命名读取当前conf，不另存app身份快照 | 原Logging通过native日志钩子承接；格式/脱敏、null sourceName、任意JVM字符串/异常分类归本节后补 |
| MetricsConfig原默认→文件→SparkConf覆盖、instance/wildcard/subProperties | [MetricsConfig](../../modules/query/rdd/include/lemo/rdd/metrics_config.hpp)、[实现](../../modules/query/rdd/src/metrics_config.cpp)保留四个默认声明、内存SparkConf覆盖与缺省补齐、原Properties对象引用。LocalProperties.snapshot只观察既有字符串域，不实现第二属性或数据codec | **文件分支尚未迁入**：显式spark.metrics.conf（含空文本）在构造/initialize时抛UnsupportedMetricsPath，不能套用源“文件加载错误记录后继续”。native域无Java classpath resource；不声称能自动读metrics.properties。Java Properties文件/默认链及全Regex/JVM对象域另补 |
| TaskContextImpl.getMetricsSources | [实际委托](../../modules/query/rdd/src/task_context.cpp)只调用同一MetricsSystem.get_sources_by_name；TaskContextImpl现可直接构造；无system明确失败，不返回假空来源 | 未实现TaskContext.empty/runTaskWithListeners/Task.run，完整Task环境、内存与spill仍归DuckDB；可构造Context不是可运行Task |
| 原MetricsSystem object最小轮询判定 | 使用既有TimeUnit的SECONDS.convert后要求至少1秒，保留截断边界及invalid_argument拒绝 | 只验证策略，不产生reporter线程；原错误文本的unit格式尚有限制 |

**同线程重入与容器适配：** sources monitor沿原语义使用递归锁。额外核读Spark所用Scala **2.13.16**的[StrictOptimizedIterableOps.filterImpl](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/StrictOptimizedIterableOps.scala)、[ArrayBuffer](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/mutable/ArrayBuffer.scala)、IndexedSeq.iterator与[CheckedIndexedSeqView](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/mutable/CheckedIndexedSeqView.scala)、MutationTracker：filter在每次hasNext（包括结尾）检查修改。C++不跨Source getter持有vector迭代器/元素引用，用同一锁下的32位修改计数、强持当前元素并于同一时点检查，重入写入后抛MetricsSourceMutationError，消息沿原文；已经完成的登记/移除不回滚。允许纯查询重入，不静默改成“修改前快照成功”。固定官方原文和摘要保留本批source材料；未运行Scala实验。

**未支持与后续归属：** MetricsConfig文件加载、原生servlet/Prometheus handlers与生产应用安装仍未闭合；[下一节](#metrics-system-lifecycle)已迁入start/report/stop控制流、静态来源与typed native类构造接缝。默认servlet仍在原启动时点明确拒绝，不能据普通sink夹具放行默认应用启动或完整Context.stop。UI/额外sink适配按实际宿主分批，必要应用级安装和Task宿主不能作为非阻塞细节跳过。

metrics_system测试使用实际类、MetricRegistry及直接TaskContextImpl；原bus/stop测试仍是原控制夹具，未冒充完整应用启动。覆盖命名/namespace、源码配置oracle、重复/冲突、非IllegalArgument失败、getter/空registry错误、前缀删除、原引用、同步/重入修改及未支持入口拒绝。没有运行上游JVM suite、文件/反射/sink/servlet、Task执行、PG/SQL、完整取消/恢复或nightly。新增源码/配置与相关消费者纳入固定完整源码独立审查，不扩大这些结果。


<a id="task-error-attachment-adaptation"></a>
## Task异常附属信息接缝（本地首包有限闭合）

固定TaskContext.scala:164-191在body抛错后继续调用failure/completion，将监听器异常addSuppressed到**同一个原Throwable**再抛出；finally仍调用completion。当前C++ ListenerError/TaskCompletionListenerException只覆盖监听器内部聚合，std::exception_ptr不能给任意原异常追加字段。不能直接包一层通用异常替换原对象：那会改变TaskKilledException/引擎错误的catch分类；也不采用进程级exception_ptr→附属信息全局表。

本地适配已获批准并实现：TaskExecutionErrors 保持 body 原 exception_ptr 和每次真实 listener 聚合异常；嵌套 ListenerError、suppressed 与 previous_error 仍由原拥有结构保留，不做全局去重。Worker 外层执行线程持本轮 sidecar，Context/TLS 退出、原 catch 分类之后才完整格式化到实际本地日志；本轮结束释放，原异常类型/取消与 FetchFailed 裁决不变。正常 body 的 completion 失败仍使 Task 失败；原监听器状态机未复制。具体宿主和寿命归[生产贯穿](#worker-task-context-proposal)。

原异常身份、取消、failure/completion 混合错误及嵌套失败、附件跨 Context 释放后寿命、实际 Worker 日志与退出已有本节[首包具名证据](#worker-task-context-proposal)，固定源码复审关闭已确认 P2；首轮失败和后续补验分别保留。完整 source TaskEndReason 附件回传、额外 Context 运行元数据及其 wire 仍未批准；本地日志不作为它们已完成的证据。


<a id="metrics-system-lifecycle"></a>
## MetricsSystem生命周期与原类构造接缝

**状态：2026-11-22，原start/report/stop内部控制流、StaticSources及普通Source/Sink构造接缝已迁入；默认应用组合仍未闭合。** 固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读MetricsSystem.scala:97-120/181-242、Sink.scala、StaticSources.scala全文及MetricsSystemSuite默认来源计数/SPARK-37078三参构造断言。MetricsServlet核构造/handler全文，PrometheusServlet仅核对构造与 handler 接缝，**未核完整格式化/导出机制，也未移植两种servlet**。新增三个必要源码入口均与固定Git tree/blob/SHA一致，索引不表示功能已迁入。

| 原合同 | 已接机制 | 仍缺的真实消费者/边界 |
|---|---|---|
| start先require未运行→running=true→可选静态来源与配置来源→构造sinks→全部构造后才foreach start | [MetricsSystem实现](../../modules/query/rdd/src/metrics_system.cpp)保留顺序和失败前缀；false跳过两类来源但仍构造sinks。构造/回调失败不自动撤销running或已追加的对象；重复start拒绝 | 原生servlet分支仍在原构造位置拒绝；因此默认配置start仍不成功，不能把限定成功夹具记作默认应用可启动 |
| StaticSources.allSources=CodegenMetrics、HiveCatalogMetrics | [永久singleton](../../modules/query/rdd/include/lemo/rdd/static_metrics_sources.hpp)、[实现](../../modules/query/rdd/src/static_metrics_sources.cpp)保留2个原对象、4个Histogram/5个Counter、真实registry、Hive增量/reset。沿既有模块初始化桥缓存失败，避免C++静态初始化异常后自动重试 | 没有把DuckDB编译/扫描统计填成JVM codegen/Hive统计；真实更新producer未接，不宣称已经采集生产数据 |
| 配置来源异常记录并继续；sink构造异常记录后原样传播；仅NoSuchMethod触发旧三参构造 | [原Sink接口与native类构造边界](../../modules/query/rdd/include/lemo/rdd/metrics_sink.hpp)保留start/stop/report，loader只按className构造原Source/Sink，接同一Properties/父registry；旧构造第三参固定null SecurityManager。Source列表和sink列表仍唯一归MetricsSystem | 必须由宿主提供native loader；缺provider、未迁入能力显式Unsupported，不按普通来源错误吞掉。普通std::exception来源构造错误按原策略记录继续，null来源不登记；sink空返回报错并中止。完整JVM classForName/InvocationTargetException/反射对象模型未模拟，native bad_alloc及非std抛出按既有fatal域传播，不能据这些夹具声称JVM异常全集一致 |
| report不查running；stop仅running时foreach sink.stop→registry全删→running=false | 原样保留空集合的自然遍历、保留source/sink列表、未运行stop只警告、不清手动metrics；stop回调抛错则后续sink/registry清理/running复位都不执行，不添加finally重置。重启仍保留旧对象并追加新sink，不改成幂等新系统 | 这不是应用Context.stop的整体顺序、fatal政策或退出围栏。Context与SparkEnv实际组件安装仍未接，不能用本方法替代完整停服 |
| foreach与调用帧的native寿命 | sink列表沿Scala2.13.16 IterableOnce.foreach→ArrayBuffer.checked iterator，在每次hasNext检查修改；持当前Sink强引用，重入stop/restart追加后按源报错。shared-owned System方法入口保活同一实例，Source形式参数按值shared_ptr持有，查询字符串按值保存 | 生命周期仍由应用控制线程推进，没有新增跨线程启停承诺。栈内对象的调用方负责其作用域；任意用户闭包环/完整JVM GC不在本合同。配置HashMap迭代不承诺与Scala相同次序，sink遍历保留实际构造/追加次序 |

**成功域和保护：** 默认MetricsConfig包含servlet；该分支没有空实现。成功路径UT通过private probe移除未迁入的servlet class，仅验已支持的普通sink域，对应上游私有状态检查方法；不是新增生产绕过接口。native loader的MetricsConstructorNotFound只代表构造器查找不存在，普通构造器体错误不能误标此类型而触发回退。类构造边界不拥有全局注册表、Task状态或SQL UDF，不引入JVM依赖。

**验证与制品：** 首轮五项中metrics_system、live_listener_bus、context_stop_thread、module_boundaries通过，metrics_system_lifecycle失败于夹具同一表达式内检查参数已释放。对照[C++17 N4659 expr.call/4](https://timsong-cpp.github.io/cppwp/n4659/expr.call)，参数可能保留到完整表达式结束；仅把调用与检查拆开，保留回调中必须保活、表达式后释放的原断言。反向还原这一处夹具改动可重建首轮代码指纹，其余三个已通过二进制SHA未变；模块边界输入的生产/构建/归属定义未变，沿用对应结果，不宣称首轮整体通过。最终文档检查仅证静态范围。新增实现/完整相关源码快照另作独立审查。未运行JVM、真实sink/servlet服务、应用启停/Task执行、PG/SQL或恢复回归。

**真正下一步：** 生产MetricsSystem loader/sink/UI安装、Context/Env/Task宿主和完整退出围栏仍缺；必要类型接口/Source/Sink函数按真实依赖继续移植。文件Properties codec、servlet/额外reporter和观测日志格式的非阻塞范围留本节，完成须核对原实现并通过实际交接；不因为静态计数或生命周期UT通过就完成整个scheduler。Task本地错误附属信息已按[原接缝](#task-error-attachment-adaptation)实现，远程结构化附件仍未批准；不据此宣称完整source Task.run已接。


<a id="worker-task-context-handoff"></a>
### Worker 执行上下文的真实前置（取证完成，合同待设计）

固定Spark 4.0.1 Task.scala:95–169、TaskContext.scala:164–191及Executor.scala:562–675/777–815/868–875分别拥有线程Context、body/listener、取消分类与finally。当前生产链为Worker server执行线程→WorkerNode::execute→execute_task→DuckDB fragment；没有scheduler::Task::run消费者。原TaskRuntime已经拥有Attempt、取消/停止、输入排空、执行退出与槽位finally。Task.run的明确Unsupported不能写成生产任务不能执行，也不能用新增空SparkTask再造执行状态机。

必要新合同是实际EP Task上下文与source provenance的交接。TaskIdentity已有query/EP stage/task/attempt；PlanTask.partition_id有真实parent-RDD域，不能取Union task_id代替。DAG/TaskSet拥有实际round，但RemoteTask.log_context.stage_round明确advisory，不得升级为执行授权。NativeCompiledStage允许多个source Stage共享一个execution Stage，因此一个Worker Task没有天然唯一的Spark source Task；后续须明确实际EP Context与可选source映射，不任取source Stage、不由attempt_id猜全局TaskAttemptId。原NativeJob properties有来源，但当前TaskSpec没有完整Context描述。CPUs/resources也须真实宿主供给，Worker slot不能冒充CPU分配。

最小host接缝只提供来源明确的不可变执行描述、真实Context/metrics provider、现Attempt取消观察与DuckDB停止连接、原body；不提供第二套start/succeed/retry/select-output。Context/TLS安装、预取消和listener结束必须位于原执行线程并先于对外成功发布，具体body边界要结合输入准备/排空及真实listener资源消费者确定。退出/槽位仍归原finally。body主exception_ptr及现catch分类保持，附属listener错误仅按[原错误接缝](#task-error-attachment-adaptation)拥有型sidecar讨论；远程只交诊断值，不能序列化任意异常。TaskMetrics需要driver原身份恢复、回传和真实接纳，不能以Worker diagnostics或empty metrics替代。

当前没有无需上述身份/host/wire决定就可完整实施的Task.run包；完整远程Context消费者需补缺字段，但尚未决定协议范围或版本号，未实施。后续关闭须有真实Local/Remote Worker消费者，证明并行TLS隔离、预取消/运行取消/失败收尾、主异常身份与fetch/cancel分类、全部listener及附属错误、TLS恢复、metrics接纳和原输出/Attempt/槽位权威。此取证不关闭完整runtime-scheduler模块，也不把JVM closure/Unsafe内存/GC指标照搬到DuckDB职责内。

<a id="task-core"></a>
## 原Task基类、kill与累加器收集

**状态：2026-11-22，原Task字段、kill/collectAccumulatorUpdates及非空TaskSet/事件接缝已迁入并通过本批四项聚焦；完整run与metrics恢复不可用。** 固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读scheduler/Task.scala全文、TaskContext.scala运行/中断原语与TaskContextSuite.scala:430-478的成功/失败外部指标过滤、resultSize=0与spill=10断言。固定完整Git tree中未找到专名TaskSuite.scala，不据此推断无间接覆盖；kill的本批期望来自实际方法原文，未认证完整Executor预取消/线程实验。

[Task](../../modules/query/scheduler/include/lemo/scheduler/task.hpp)与[实现](../../modules/query/scheduler/src/task.cpp)归原lemo_scheduler_core，直接复用TaskContext/TaskMetrics/Accumulator及TaskLocation，未链接Worker或引擎。C++抽象类擦除源Task[T]，run_task只定义不透明结果/租约槽，不是值编解码或计算框架；实际ShuffleMapTask/ResultTask执行仍须交给完整DuckDB Task。source stageId/stageAttemptId/partitionId/numPartitions、artifacts、localProperties、serializedTaskMetrics、job/app IDs、barrier、epoch=-1、Context、memory manager与反序列化计时字段均有永久位置。Properties/bytes保留原共享对象；Source特殊peer仍前置，未造JobArtifactSet、PluginContainer或内存管理器替身。

| 原合同 | 本批实现 | 明确边界 |
|---|---|---|
| kill先发布reason，context存在时在同一monitor内判interruptible；直接mark后才读取thread并interrupt，或日志后捕获thread放pending | native reason/context/signal通过原子shared引用发布，TaskContext原递归monitor不变；空文本仍表示被取消，重复调用保留源覆盖/再次signal行为，不按“幂等”注释自行去重 | Context在每次运行应稳定绑定同一对象；此处强持原Context，未安装生产run时点。native callback只承接同一执行线程/取消handle角色，不强杀线程，尚未接Worker同Attempt取消owner |
| Option[Thread]捕获与生命周期 | 每个signal为shared-owned同一callable，pending复制只持该引用，不复制mutable closure；读取时点保留原先mark/日志后顺序。shared-owned Task方法帧保活receiver，避免callback释放最后外部引用导致悬空 | 实际Task.run安装Thread/Context、预kill再传播和body前取消检查仍缺；信号夹具不证明实际跨线程唤醒/IO取消或任意闭包GC |
| collectAccumulatorUpdates：Context null返回空；内部nonZero（含resultSize例外）后拼外部；失败仅过滤外部countFailedValues | 真实TaskContextImpl→真实TaskMetrics，内部与外部getter按源各读一次，外部筛选在withExternalAccums锁范围内完成；保持元素身份/重复和零值外部。缺metrics或失败时null外部元素明确报错，不返回假空结果 | collect不调用本Task.metrics来替代Context指标，不注册/重置/合并driver值；heartbeat/跨实例恢复/实际回传和Attempt接纳仍未接 |
| 原run入口与metrics lazy getter | run保留最先CPUs>0 guard，随后整个native运行接缝明确Unsupported；metrics同样拒绝未装的serializer恢复，失败允许下次重试，不造empty TaskMetrics | 完整source run正文、环境注册/插件/Barrier/内存清理仍未接；Worker native Context/helper及[本地错误附件](#task-error-attachment-adaptation)已按首包报告有限验证，没有错误包装或全局异常表，远程结构化附件未批准 |
| TaskSet/DAGSchedulerEvent typed peer | TaskSet现包含真实Task基类，Begin/Completion/Speculative等字段保留同一原Task引用；非空Task数组可以保持原对象和顺序 | 只是提交描述与事件引用，不是TaskScheduler真实提交、DAG handler或DuckDB计算执行 |

**待补及完成条件：** 源构造的默认properties与默认TaskMetrics序列化便捷形态未提供；当前必须显式交接这些引用，不默认填fake bytes或新指标。完成须接原注册/原生恢复provider后验证正确来源、独立实例恢复及真实Task下游。完整run、native线程signal安装、Task函数/序列化/TaskEndReason与已批准终态清理是主干；计时/日志格式、额外参数重载与非阻塞类型分支归本节后补，不缩减最终目标。生产C++/DuckDB内存与spill职责不改变。

实际方法/必要内部组合与直接消费者固定完整源码做独立审查；Task基类不升级runtime-scheduler状态。未运行上游Scala、实际Task.run/metrics恢复、Worker线程取消、数据IO、PG/SQL、恢复或nightly。

Native Job B恢复运行记录：17main集中15main及documentation通过，两个新增fixture错误按真实ThreadContext和Coordinator持有寿命修正后，两项补验通过。产品未改；metadata unit与真实AQE Job/receipt/恢复运行范围分别保留，该首轮恢复报告当时未覆盖取消排空、末端download/retain丢失及重入取消；后继三项直接实证及剩余边界见下段。35文件固定源码独立审查无确认产品finding，文档实施前现状P3已修，fixture修订另待delta复审。

测试不改产品、RPC或执行权威。取消异常observer.close与failure listener核同原exception_ptr，外部run规范化新Cancelled仅核类型；原selected history被失效后状态是invalidated，不按累计selected计数。该三执行报告只证明派发前取消及LocalFile下载恢复；Remote retain失败后继实证见下段，Worker运行中取消/完整application宿主仍未证。新增delta尚待独立复审。

本增量正式PG spark-read通过；acceptance32正例/23拒绝，实际Master query-history含native Job注册/成功事件，认证QueryService::bind_execution私有附件到RemotePartitions成功交付；retain故障恢复由下述独立故障报告另证。03ed21eb完整4文件测试/docs独立复审未发现新增测试缺陷，指出80行及首轮恢复记录残留旧待验状态，现已原位修正；review只读核实际报告未自行运行。

两delivery各独立一次在final completed后删除唯一已选非空文件，Local走原download失效、Remote走原retention失效，均核同Job新round/新generation、精确旧Attempt invalidated/当前Attempt selected、源3map复用与完整袋。Remote还从真实Worker下载最终文件核bytes/SHA/当前schema并释放lease，不以诊断清单代替payload。原矩阵与前述两lifecycle保持，不混合计数。该增量仅测试，Worker运行中取消/完整application宿主仍未验；新增delta待独立复审。

325beb50完整四文件固定快照独立复审确认测试/报告范围成立，未发现可操作测试缺陷；残留Remote未验状态P3已原位修正。该故障是retain准备期源文件不可用，不涵盖发布后lease过期/续租失败；释放接口确认不外推物理回收。

<a id="native-worker-cancel-evidence"></a>
### Native Result Job 在实际 Worker 输出流中的取消见证

新增独立 running-cancel 网络测试已接入源码，集中r2中native_aqe_rdd_execution通过，隔离独立审查未发现剩余可操作问题；运行中取消证据来自本报告，不追溯扩大前述历史报告。它保留原AQE八场景/重放、generation恢复、两项lifecycle及Local/Remote retain恢复，另增加一次独立执行，不混合原selected计数。

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读DAGScheduler.scala:2859–2867/2996–3006及DAGSchedulerSuite.scala:914–925/2273–2311：取消已有Job须终止独立运行Stage，先清理Job/Stage登记再通知失败，不能把等待或运行取消变成成功。项目沿原Coordinator request_cancel、TaskRuntime同Attempt cancellation、DuckDB stop、scheduler detach及NativeJobExecution.close实现，不更改这些权威或错误传播。

[测试专用fragment宿主](../../modules/query/integration/tests/native_job_running_cancel_fragment.cpp)沿现worker_publication_cleanup_fragment的做法，在该测试可执行文件中编译原fragment_execution.cpp，仅以DuckDBShuffleWriter子类于真实非空batch完成append后暂停；[门闩](../../modules/query/integration/tests/native_job_running_cancel_fault.hpp)精确匹配本次query/resultStage/task0/attempt0输出路径，不持Worker状态锁，取消或异常路径均释放，20秒超时明确失败。正式Worker库没有测试flag、回调或替代停止算法；CMake仅须将该TU加入原native_aqe_rdd_execution测试target。

实际断言入口在[native_aqe_rdd_execution_test](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp)：先等待真正final计算输出batch，再用原RPC确认唯一Worker Attempt=running、无公开result及执行slot仍占用；request_cancel后门闩未放开时不得提前释放/发布；放开后核真实Cancelled、源Job只失败一次、监听器前active_job/job_ids已解除、无finished输出或receipt、observer close保持原失败对象、Worker槽位/查询收尾以及最后测试根撤销后的Job释放。这是实际Task输出流在途取消，不能扩大为所有IO中断、超长算子内部暂停或完整Task.run移植；完整application/mapJob、指标采集及规划图/AQE控制仍为原待办。

<a id="native-broadcast-collection-job"></a>
### Native Broadcast collection Job

Inner/LeftOuter/LeftSemi/LeftAnti BuildRight BHJ 的广播准备独立于最终 Result Job：`NativeJobBroadcastCapture` 从实际 build RDD、完整 EP Broadcast Exchange 与输出端口建立 collection ResultStage 的不可变 provenance；source Stage 图显式保留该 parent，不伪装为 ShuffleMapStage，也不从相同 Schema 推断依赖。其实现/上游及范围归 [BHJ owner](spark-plan.md#native-broadcast-join-rdd)。原唯一 DAG 仍推进实际 build Task、Attempt 和物化，`NativeJobExecution` 只在原 before_begin 回调登记 collection ActiveJob、观察原 round，在 stage_completed 中核对当前完整选中 Manifest 与原 materialization 后按 dense outputId 标记完成、先解除 Job/Stage backlink 再通知内部 metadata listener。Manifest 是元数据，不是表行；Master 不构建或持有业务哈希表。

build 输出失效时，原 DAG 组织补算，collection Job 按新轮次重新登记；已有 source ResultStage 的 first_job_id 及静态 provenance 保留，不分配另一份 Attempt/ready 状态。失败或取消沿原 post-detach close 清理尚未结束的 collection Job，通知失败后释放引用；最终 Result Job 的 terminal publication 和 action observer 边界保持。与 Spark Driver 收集业务行的必要差异是 collection 只确认 Worker 的完整选中输出，实际数据沿已有 Broadcast 输入合同交给消费 Task。

广播收集与查询结果准备共用 `NativeJobExecution::Impl::ordered_selection`。它对照冻结任务域、物化统计和当前选中输出，按计划顺序返回完整清单。每个来源在完成前取得原跟踪器的当前物化快照。只有在同一次 `stage_completed` 调用中且快照相同时，多个广播来源才复用已核对的清单。各来源仍分别完成登记清理和分区通知。输出失效会撤销就绪状态，旧快照的存活不能替代当前选择。

`native_broadcast_join_rdd_execution` 的元数据夹具检查提前完成、失效后重选、未提交替换、过期轮次、重复完成及取消清理。双来源子场景在夹具中为同一物化增加一个来源，只验证 Master 的回执次数。真实 Join 编译与双 Worker 结果校验范围见 [BHJ 合同](spark-plan.md#native-broadcast-join-rdd)。

CollectMetrics 的物理翻译、原生状态资格与 Task103 完成回执见[指标包合同](spark-aqe.md#collect-metrics-translation-design)。本包实现/断言已写入，未编译或运行验证；保持原业务输出、Shuffle 和 Attempt 选择合同。
