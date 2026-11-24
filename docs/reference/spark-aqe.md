# Spark AQE：阶段与运行统计交接

本页维护固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AQE 移植合同与当前证据。[固定目录](spark-porting.md#adaptive)维护来源全集，[框架设计](../design/planning/spark-framework.md)维护长期职责；当前生产仍使用既有 master 运行设施，不以这些独立组件声明完整 AQE 或生产切换完成。

## 来源、结构与当前实现

| 固定源码 / 类 | 当前C++ / 合同 |
|---|---|
| `QueryStageExec.scala:47–157` / QueryStageExec | [接口](../../include/cspark/execution/adaptive/query_stage_exec.hpp)、[实现](../../src/execution/adaptive/query_stage_exec.cpp)为真实抽象LeafExecNode：保留query stage id、non-child plan、名字、物化future、独立result/error引用与运行统计。SparkPlan.id保留动态覆盖，以免经基类读取时错用一般physical plan id |
| 同文件166–185 / ExchangeQueryStageExec | 同一模块真实抽象基类：cancel委托、冻结的pre-optimization canonical plan和new_reuse_instance接口；没有伪造具体Shuffle/Broadcast作业提交 |
| `LogicalPlan.scala:236–258` / logical.LogicalQueryStage | [Catalyst抽象节点](../../include/cspark/catalyst/plans/logical/logical_query_stage.hpp)：logical_plan、physical_plan、is_materialized/is_direct_stage，保留LOGICAL_QUERY_STAGE pattern；不依赖execution |
| `LogicalQueryStage.scala:38–85` / execution.adaptive.LogicalQueryStage | [接口](../../include/cspark/execution/adaptive/logical_query_stage.hpp)、[实现](../../src/execution/adaptive/logical_query_stage.cpp)为正式LP叶：持有原LP及PP、复用物理运行统计、全局聚合空输入修正、maxRows及materialized/direct判定；Repartition额外保留REPARTITION_OPERATION pattern |
| 源`QueryPlan[_]`存在类型 | [QueryPlanNode](../../include/cspark/catalyst/plans/query_plan.hpp)是同一个QueryPlan对象的C++类型视图，as_tree_node返回其原对象；不是第二套树、转换副本或执行器。所有LP/PP继续使用同一QueryPlan模板，Catalyst不反向包含SparkPlan |

materialize只调用do_materialize并交回有效shared_future，不加once flag，不自行写result/error。具体Exchange拥有提交/取消机制；源AdaptiveSparkPlanExec.scala:309–342的future回调投递事件，事件循环消费后才写完成事实，同步提交异常也由该owner记录。完整Spark事件循环尚未移植；当前受限Shuffle适配沿既有DAG串行完成回调显式发布，见[原生observer](#native-shuffle-query-stage-observer)，不另行提交map作业。

结果存在与结果payload为null严格区分：None表示尚未物化，Some(null)仍表示完成。C++使用optional<any>及独立原子引用表达；读取引用得到拥有寿命的只读快照，不拷贝payload，保存的应是原生/运行所有者提供的opaque handle，未添加任何行/值编码。shared_ptr原子操作可能有实现内部短锁，未声称机器级lock-free。

reuse必须共享原result/error引用，不复制完成值形成第二个事实；普通clone则按源构造行为重建transient引用，保留non-child plan。两者有不同合同。Exchange基类保留抽象接口；具体Shuffle类已接actual ReusedExchange输出重映射及共享引用，新增测试断言尚待运行。Broadcast及完整生产reuse执行仍待接入；旧抽象reuse夹具不能代替这些验收。

输出、分区/排序、supportsRowBased/supportsColumnar与三类执行入口委托内部plan；cleanup先处理plan再调用原SparkPlan清理。没有在普通遍历中展开内部plan，也不因Stage边界增加DuckDB导入、导出或物化。collect/take/tail/iterator及源专用generateTreeString展示仍待其原模块接入，不用inner_children将内部plan伪装成可遍历孩子。

## 统计与LP交接

- QueryStage.compute_stats未物化时返回None且不访问runtimeStatistics；已物化后将负字节/负行数裁到0，保留attributeStats并设is_runtime=true。没有从future是否ready猜测已物化，也不以has_failed代替结果是否存在。
- LogicalQueryStage按普通PP树collectFirst：先遇到全局BaseAggregate（grouping为空）时，在其内部找首个QueryStage；该阶段0行修正成1行。C++覆盖Hash与Sort两种BaseAggregate模板组合。分组聚合不修正；未知rowCount仍未知。源明确承认阶段上还有其它物理算子时估算不完全准确，本实现保留该机制。
- collectFirst匹配到未物化stage就停止，不继续寻找后续兄弟的统计；没有可用运行统计则回退原logical_plan.stats。is_materialized则是任一普通树内可见QueryStage已物化，两者不能混为同一条件。is_direct_stage只判断物理根本身是不是QueryStage。
- max_rows读取既有LP stats缓存，rowCount超过Long.MaxValue时裁到该上限。StatisticsOptions是查询快照适配，用于原LP统计回退。阶段完成事实变化不自动改写LP缓存；AQE owner必须依源逻辑替换/既有invalidate_stats_cache合同刷新，不能在reference.set里另造统计失效权威。

<a id="native-rdd-read-coalesce"></a>
## NativeRDD 的首个受限 AQE read-policy 交接

当前兼容实现已接入正式源码，产品构建及限定运行通过，最终fixture/文档delta独立复审完成。本批前NativeRDD→EP入口不填stage.shuffle_reads且query.adaptive为空；即使NetworkOptions默认AQE/coalesce开启，Coordinator也找不到可适配read group。这是尚未接线，未确认当前会改变显式REPARTITION_BY_NUM的分区数；不能把旧全PP入口的完整分析无条件复制到新链。

首域为终端普通FinalAggregate→实际ENSURE_REQUIREMENTS Hash Shuffle（现native结果支持域为grouped COUNT）。从真实NativeShuffledRDD.region读取ShuffleExchangeExec的Origin，并绑定本次编译唯一ExchangeId；只在一个stage的完整analyze_physical_shuffle_reads结果全部命中该实际资格时登记groups，否则整stage静态，不能登记eligible子集。显式REPARTITION_BY_NUM、未知映射、混合或其它未资格域不启用。lower已进入SQLExecutionRDD捕获的真实SQLConf scope，在此沿原typed registry冻结adaptive/coalesce、final-stage优化开关、advisory/min/parallelismFirst；不在SessionOptions再造配置权威。实际Exchange自带advisory也须消费或拒绝该候选，不能被query默认覆盖。

沿CompiledQuery.adaptive→QueryExecutionDefinition.adaptive交付不可变pure-value policy，master不依赖Spark类。参数/许可read domains与opaque ExecutionPlanValidation绑定；定义匹配由proof所属plan模块直接核原header、唯一stage集合和完整stage定义，不通过缓存命中计数或重复序列化推测身份。groups改变后先用原验证入口重建有效proof，再冻结policy；初始接纳核定义一次，合法revision/FetchFailed不拿旧task vector冒充当前有效性。Network/AQE rule/SQLConf任一关闭均为禁止条件，不能互相重新开启；旧DuckDB路径无此新policy时保持原机制。

原Coordinator继续唯一prepare_revision→Worker admission→commit_revision→DAG/OutputTracker安装，selected/generation/失效仍归原owner。首read-policy批只接已有连续coalesce算法的真实候选入口，未创建第二控制器、QueryStage future、LP重规划或新wire；候选不合格/拒绝时保持合法静态计划。后继真实completed→ShuffleQueryStage stats消费已接入并通过限定验证，见[observer合同](#native-shuffle-query-stage-observer)；首read-policy运行证据不认证该后继实现。LogicalQueryStage回链及规划图寿命仍按下一节待决合同。

实际核读固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的SQLConf.scala:745–841/5909/5918、CoalesceShufflePartitions.scala:30–154、ShufflePartitionsUtil目标公式、ShuffleExchangeExec Origin约束，以及AdaptiveSparkPlanExec/QueryStageExec的物化/失败/取消段。production minimum可大于advisory，保源target=max(minimum,min(advisory,ceil(total/minPartitions)))，不误套testing-only夹取。deprecated minPartitionNum等首域尚未支持策略须显式拒绝或保守静态，不假装完整配置一致。未运行JVM suites。拟验证eligible on减少reducers而全袋不变，Network/规则/各SQLConf off、显式分区数/不合格域静态、重复执行及旧admission/selected/generation保护；首批实现/运行证据与未覆盖范围见本节下方。

本批源包为[policy清单](../../runs/spark-porting-source/native-aqe-policy-next/manifest.json)（patch SHA256870afddb682f605bec602e1a997e6391d9a0552d73d604707ec00d1ccc11b266）和[compilation清单](../../runs/spark-porting-source/native-aqe-compilation-next/manifest.json)（bd7f6cae2ea059d3457f47ea9a84c1fadd02b61dd507bcec343d48af7cc64e84）；均已应用，清单草稿状态描述打包时刻。主线程另将Coordinator改为保活immutable policy owner后借只读指针，避免复制整permission域；Final之上的P/F若有非确定表达式则保守不登记资格。query coalesce的size策略采用捕获SQLConf，Network全局及rule bool为禁止上界；旧DuckDB size策略不变，不把两者混作同一配置权威。

[新网络测试](../../tests/cli/native_aqe_rdd_execution_test.cpp)已注册并运行8场景+首次EP重放共9执行/54selected：eligible on与parallelismFirst分支、Network AQE/rule off、SQLConf adaptive/coalesce/final-stage off、显式REPARTITION_BY_NUM。上述8场景及首次重放共9执行/54selected已实际通过，正常on与parallelismFirst场景3map+1reducer，关闭/显式数保3+4；核完整NULL/重复袋、owners释放和重放原制品不变。原静态聚合suite仅显式adaptive=false，保12场景+重放13执行/64selected；不删原COUNTSTAR-only组合。SQLConf、read-policy/opaque proof匹配及foreign/duplicate/missing/header/payload/shared-read单元反例均已运行通过。

本批[产品构建](../../runs/dev-prepare/20261124-native-aqe-read-policy/report.json)通过；[首17项集中检查](../../runs/test-runner/20261124-native-aqe-read-policy/report.json)中15项执行检查及documentation通过，新AQE网络、原静态聚合13执行/64selected、配置/opaqueproof/typed执行、旧AQE/非等值及Shuffle物化均通过。唯一失败master_control_recovery因旧successful_round_resets_failures夹具缺当前调度接口必需prepare_task回调，在新AQE接线前已有同一缺项；补原make_remote_task_snapshot回调、保全部恢复断言后，[单项恢复补验](../../runs/test-runner/20261124-native-aqe-recovery-fixture/report.json)通过。产品源码未因此改变；未变15项执行按首轮范围复用，不声称首轮或最终整仓一次全绿。75a9c65c完整21文件独立固定快照审查未发现可操作问题（未自行运行测试），6ba3b622完整3文件delta独立复审未发现可操作问题，已只读核对实际report终态（未自行运行测试）。

保留证据缺口：新policy路径未直接故障注入Worker admission拒绝、安装异常或FetchFailed，相关既有检查不扩成新路径的实证。两种parallelismFirst在小数据均为1 reducer，不直接证明数值效果差异；minimum>advisory、per-Exchange advisory静态、显式minPartitionNum拒绝未在本网络矩阵覆盖。字节按本项目实际存储/传输口径，不声称与Spark UnsafeRow逐值相等；后继QueryStage完成/statistics adapter已接入并通过限定验证，真正LP重规划仍未接。

<a id="native-shuffle-query-stage-observer"></a>
## 原生 ShuffleQueryStage 完成与数值消费

**当前实现已接入，[本批产品构建](../../runs/dev-prepare/20261124-native-aqe-query-stage/report.json)通过；首轮7项main及documentation通过，网络寿命fixture修正后补验通过，最终d3e262a9完整4文件delta已独立复审，寿命P2闭合且未发现新增可操作问题（未自行运行测试）。** 本节不复用首read-policy报告来认证新增observer。资格仍沿上一节的终端grouped Final/actual ENSURE_REQUIREMENTS Hash域，不扩大到Broadcast、多输入或完整AQE重规划。

[ShuffleQueryStageExec](../../include/cspark/execution/adaptive/query_stage_exec.hpp)保留actual ShuffleExchangeLike，或actual ReusedExchangeExec内的同一个Shuffle，冻结canonical plan；submit/cancel/runtime statistics委托每次执行私有的ShuffleExchangeRuntime，不把future装回可重放PP。materialize不加once flag，runtime负责同一job的非阻塞幂等提交；typed completion host只接受该runtime已ready的同一MapStats共享payload，拒绝pending、错类型、foreign payload和失败后的迟到成功。相同成功/失败重复通知幂等；ordinary clone重建完成cells，reuse共享原result/error并使用真实ReusedExchange输出映射。typed null与pending不同，但原生入口仍只接正map域，未启用零map完成。

[MapOutputStatistics](../../include/cspark/rdd/map_output_statistics.hpp)为低层不可变metadata，保留源shuffle ID和各reducer字节向量，以native uint64_t表达既有无符号计数；不包含行数据或selected权限。固定依据为Spark `QueryStageExec.scala:195–235`、`MapOutputStatistics.scala`、`ShuffleExchangeExec.scala:49–150`及`AdaptiveSparkPlanExec.scala:309–347`的显式完成发布；相关SPARK-30291/47148测试来源已核读，未运行JVM suites。C++保留现有shared_future<any>基类接口，具体Shuffle严格限定MapStatsPtr类型；未声称移植完整Spark事件循环。

[入口factory与host](../../src/cli/native_aqe_observer.cpp)从实际NativeShuffledRDD携带原Exchange与native ShuffleHandle.shuffle_id，再按最终EP的ExchangeId核唯一producer Stage、port、bucket映射。CompiledQuery只保留不可变factory和实际PP metadata；每次Coordinator.execute新建host/cells，generation更新建立新Submission/Stage，不覆盖旧promise。原DAG完成回调在既有完整selected物化发布后同步通知；回调在调度串行状态保护下运行，必须非阻塞、不可重入，不调用scheduler、网络、取消或另起map作业。

失效通知只是提示。每次候选从原OutputTracker重新取得current共享snapshot，host核query/plan/stage/selected manifests/generation及完整bucket统计，从具体stage.map_stats取出向量。master的pure AdaptiveShuffleStatistics借用该同一snapshot及MapStats向量，原coalesce数值内核再次核完整bucket值和输入域，用向量实际计算prefix/read字节及连续边界；不复制Materialization来替换统计，也不另建输出事实。首observer消费者只接受完整map域SharedShuffleRead，matching port的显式逐map或partial-map读明确拒绝；无observer的旧路径保持原支持域。

runtime statistics的rowCount来自Shuffle实际写出行数，Partial聚合时为Partial输出，不能冒用Scan输入行数。close在原outputs释放前结算pending/error cells并释放当前snapshot；取消/FetchFailed/Attempt选择、generation有效性和修订安装仍由原查询/DAG/OutputTracker仲裁。当前adapter独立map-stage cancel明确不支持；query owner继续拥有真实取消，不能把此接口或单元夹具当作任意stage取消、网络恢复已经迁移。

factory保留实际NativeShuffledRDD.region中的detached Exchange PP及其NativeFixedInput元数据，直到最后CompiledQuery/复制factory/query根释放。原backend的shuffle_exchange已以node->clone()创建该region；TreeNode.clone/make_copy构造新SparkPlan，仅复制树及tags，不复制rdd_backend_，因此此链不保留planning services/NativePlanningRuntime，Session与编译runtime仍可先释放。不能从原prepared PP有backend推断每个detached PP也有。编译资格关闭、未安装factory时input亦沿原早释放合同；仅执行时Network/rule关闭仍保留制品factory及input metadata。Host→generation→Stage→Submission单向拥有，Submission不回持Stage/Host，future只持MapStats；不额外绑定backend、不伪造PP。本批没有LogicalQueryStage backlink/AdaptiveExecutionContext或新的图回收模型。

本批已运行断言：具体stage的pending/typed-null/foreign/重复/clone/reuse/取消委托与逃逸future寿命；typed_execution的真实数值边界及foreign/stale/value/domain拒绝；原8网络场景+首次重放共9执行/54selected、actual consumer spy、执行间cells/MapStats隔离、真实selected snapshot的重复/foreign/stale/invalidation/close(error)/late边界，以及末根释放。该observer首批未直接注入新generation网络FetchFailed；后继精确文件丢失证据见下段。Worker故障取消/admission/安装失败仍未直接注入，不能由静态代码或负面probe计作验证通过。

本批首轮集中检查中7项main及documentation通过，native_aqe_rdd_execution在编译后lifetime断言失败、尚未网络执行：[原报告](../../runs/test-runner/20261124-native-aqe-query-stage/report.json)。[单项诊断](../../runs/test-runner/20261124-native-aqe-query-stage-lifetime-diagnostic/report.json)明确首eligible制品factory=1、runtime_expired=1、input_expired=0；结合上述既有clone调用链，原断言错误地要求编译runtime被保留，现修为runtime应释放而qualified input被保留，产品代码未改。[寿命修正后补验](../../runs/test-runner/20261124-native-aqe-query-stage-lifetime/report.json)网络及documentation通过，保原8场景+重放9执行/54selected和各末根释放断言；相邻7项main复用首轮同产品代码证据。失败报告保留，不称首轮全绿。

后继真实generation恢复测试批已接入且[网络及documentation通过](../../runs/test-runner/20261124-native-aqe-generation-recovery/report.json)，3c1240e9完整5文件delta经独立固定源码快照审查，未发现可操作问题（仅只读核实际报告，未自行运行），产品未改：保原9执行/54selected矩阵，另加一次file-backed真实Shuffle块丢失执行。仅Worker构造时临时设memory=0/direct后恢复环境，在原reserve扩展精确删除一份实际已选中非空块；断言原coalesced reducer FetchFailed、精确map Attempt1、reducer Attempt1、完整NULL/重复袋、当前物化generation增长/新MapStats owner及旧source拒绝。完成回调只做metadata观察；原checked_stages保留，恢复后不二次coalesce，不能把新completed统计probe写成第二轮生产数值决策。原DAG/OutputTracker/Worker正常机制不变；managed-memory介质丢失、物理多机、取消/admission/安装失败仍缺直接新路径证据。草稿来源为[既有故障方法及固定Spark来源清单](../../runs/spark-porting-source/native-aqe-generation-recovery-next/manifest.json)，实际应用patch SHA256 cce9cf031e8d453e6d071dc9ae1e506a06e1ab5f52f02d45ba22ddb34bd703d1，并保留独立寿命fixture修正。

<a id="planning-graph-lifetime"></a>
## 规划图生命周期：已核实约束与待决适配

这部分维护C++规划图迁移的约束。独立[heap宿主基础](#planning-heap-host)已实现，现有TreeNode/shared_ptr图尚未迁移；当前拒绝保护保留，不把底层接口实现写成整图寿命已经闭合。

| 固定源码证据 | 已确认关系与影响 |
|---|---|
| LogicalQueryStage.scala:38–40；LogicalQueryStageStrategy.scala:64–65；SparkStrategies.scala:71–78；SparkPlan.scala:119–135 | 策略返回同一retained PP，planner将logicalLink设为当前LogicalQueryStage；PP↔LogicalQueryStage是源允许的普通对象引用环，不是保留原logical_plan就可等价替代的映射 |
| AdaptiveSparkPlanExec.scala:759–783,793–801,828–841,913–920 | TEMP_LOGICAL_PLAN_TAG保存重规划前的原映射，因为复用PP的普通logical link可被覆盖；采用新plan后的cleanup只删除TEMP tag。没有据此认定普通logicalLink会恢复到原LP或由临时tag清理拆环 |
| QueryExecution.scala:231–244,271–274；AdaptiveSparkPlanExec.scala:69–74,949–964 | QE保留执行plan，AQE wrapper保留context，context保留主QE。QE→wrapper→context→QE是第二种明确持有环；只处理LogicalQueryStage不能解决它 |
| InsertAdaptiveSparkPlan.scala:64–71,133–157；PlanAdaptiveSubqueries.scala:27–54；ReuseAdaptiveSubquery.scala:34–38 | 主查询及递归子查询使用同一context，共享stage/subquery caches；不能给各子查询随意拆成不相干的生命周期或复用权威 |
| SharedState.scala:94–97；CacheManager.scala:131–147；InMemoryRelation.scala:206–211,235–240,332–352,372–380 | 缓存创建自己的QE，并从其executedPlan构造CachedRDDBuilder.cachedPlan。缓存可保留AQE wrapper/context/QE供未来查询使用；clearCache清RDD并不清cachedPlan。因此“语句执行结束”或“cache builder清RDD”都不足以推定规划图可以回收 |

以上为源码静态关系，不是JVM GC或生产泄漏实验。尚未穷尽listener、所有RDD闭包、session关闭及全部外部根；后续生命周期验收不能省略这些消费者。

[spark_query_stage](../../tests/execution/query_stage_test.cpp)的pinned_back_link_lifetime使用实际LogicalQueryStage和SparkPlan对象，刻意通过测试内raw tag写入复现固定源的同对象回链，确认局部外部根释放后两者仍被shared_ptr环保留；再显式拆除测试环，确认weak引用均失效。测试有异常退出清理，不把手工unset tag当作生产回收方案，也不绕过生产setter保护接受真实查询。

### 必须保留的合同

1. 内部semantic引用与对象身份保持源关系：LogicalQueryStage.physicalPlan、阶段复用及物理片段引用不能用克隆普通QueryStage来替换；普通clone会重建transient完成引用，newReuseInstance有另一套源合同。
2. logicalLink仍表达当前规划映射，TEMP tag表达重规划前映射；不能把新LogicalQueryStage链接换成其logical_plan或一个统计摘要，也不能清理普通link来模拟TEMP cleanup。
3. 外部LP/PP句柄、共享子查询、缓存和未完成future可能延长规划图寿命。正常结束与取消不是统一强制失效点；每条所有权边都要有可核查的存活根和释放条件。
4. 当前两种环及通过表达式子查询、复用cache、临时tag形成的间接持有关系都必须覆盖；不能只证明一个局部scope样例能释放，便宣称全图无环或与GC等价。
5. 新适配只处理规划元数据寿命，不新增Task/Attempt/generation或数据有效性状态，不改变DuckDB计算/内存/spill与Shuffle传输职责，不将持有关系伪装成普通children。

### 已定位的字段与容器

这张表区分源semantic边和C++内存拥有根；“待适配”不表示已经将该边改成weak或引入arena。当前只是明确需要哪些永久接口覆盖。

| 对象 / 字段或容器 | 当前定义与必须保留的语义 | 生命周期适配必须证明 |
|---|---|---|
| QueryExecution / logical_及各LazyTry LP/PP缓存 | [C++字段](../../include/cspark/execution/query_execution.hpp)为shared_ptr；查询是阶段权威，缓存持有原计划/优化计划/执行计划 | 明确执行对象、外部plan句柄及缓存保留者的根，不能让内部回指再拥有整个自身query；返回子树/元信息后仍保留需要的寿命 |
| SparkPlan / LOGICAL_PLAN_TAG、LOGICAL_PLAN_INHERITED_TAG | [C++声明](../../include/cspark/execution/spark_plan.hpp)和[setter](../../src/execution/spark_plan.cpp)保留具体LP身份及inherited停止边界；现在不接受阶段域 | 既保留重规划后可覆盖的当前映射，也可回收互持图；必须覆盖root、inherited传播、复制tag及先前持有的PP句柄 |
| AdaptiveSparkPlanExec / TEMP_LOGICAL_PLAN_TAG | 固定源828–841,913–920，当前未实现 | TEMP保留被覆盖前的LP映射，删除TEMP不能误删普通link；两种tag均属于规划元信息，不能把TEMP当通用拆环操作 |
| LogicalQueryStage / logical_、physical_ | [当前C++](../../include/cspark/execution/adaptive/logical_query_stage.hpp)为non-child强引用，physical对象可被多轮规划复用 | 保持同对象、同完成cell的可见性；外部仅保留LP或PP时均不能悬空；内部边不能意外反过来保活所有外部拥有根 |
| QueryStageExec / plan_、canonicalized_、共享result/error引用 | [当前C++](../../include/cspark/execution/adaptive/query_stage_exec.hpp)保留非普通孩子plan、冻结canonical身份及共享完成事实 | 图寿命与任务/物化句柄寿命分别证明；普通clone与reuse不得混用；future/事件仍存活时不能释放其访问对象 |
| AdaptiveExecutionContext / session、qe | 固定源949–964，当前未实现 | 处理第二种QE/wrapper/context环，并保留共享子查询及缓存访问主QE/会话元信息的合法期，不能仅用weak消掉边后依赖偶然其它owner |
| AdaptiveExecutionContext / stageCache、subqueryCache | 固定源strong canonical key和值，跨主/子查询共享；当前未实现 | cache属于复用而非Attempt状态；保留键/值/复用stage的寿命，明确共享context整体释放条件 |
| CacheManager.cachedData / relation→CachedRDDBuilder.cachedPlan | 固定源长期根；当前QueryExecutionSession只定义use_cached_data交接，真实缓存尚未接入 | 正确跨越创建缓存的局部QE及后续查询；uncache/RDD unpersist与最后一个plan/reader根释放不是同一个事件 |
| SubqueryExpression/ExecSubqueryExpression / 内部plan字段 | 现有[PlanExpression桥](catalyst-query-plan.md)跨LP/PP家族而不成为普通child；后续AQE共享执行子查询未完成 | 作用域、异步回调及句柄逃逸均须携带正确寿命，不能只遍历普通children便认定没有持有边 |
| TreeNode / children、non-child参数、plan-valued tags及缓存 | [当前TreeNode](../../include/cspark/catalyst/trees/tree_node.hpp)以shared_ptr和typed tag/std::any承载，未更换指针模型 | 若选择新的内部边/外部根模型，必须覆盖构造器、clone/map/copy、容器、标签及对外getter；未遍历的字段不能靠“同一query”假设自动安全 |

新增固定runtime源证据见[ShuffleDependency注册对应](rdd-core.md#shuffle-dependency-port-map)：`Dependency.scala:103–104`持有shuffleHandle，`BaseShuffleHandle.scala:25–28`反向持有同一dependency，形成另一类强互持环。当前C++尚未实现该对象对；该环不能由现有规划回链保护自动覆盖，也不代表规划heap候选已获准管理运行对象。若移植BaseShuffleHandle，须先明确该环的保活与回收；源抽象ShuffleHandle不要求反向持有dependency，原生后端可沿同一注册机制使用必要不可变描述/租约而避免此环，具体边界见链接。不能把这类可选后端环当作所有Shuffle注册的统一阻塞。

字段表尚未覆盖全部listener、RDD闭包、写入/取消及session结束消费者。尤其不能把带owner的外部句柄直接储回内部字段再宣称无环，也不能让移出原query的计划默默丢掉会话/绑定元信息；这些是后续候选接口的审查点，不是已经验证的能力。

### 候选边界与下一步

- 全局改weak logicalLink/context.qe：单独实施不合格。普通PP当前可独立保留原LP；缓存新增QE的源入口又依赖wrapper/context保留该QE。弱化后必须额外证明相同外部根的寿命，否则可能静默丢失元信息。
- 在QE析构、SQL结束或取消时遍历清链接：尚不能采用。长期缓存、外部plan句柄和异步回调仍可能需要这些源对象；此外TEMP cleanup不等于普通logicalLink cleanup。
- 复制PP或返回一个简化stage视图：不能据此宣称源合同完成。需要证明同一物化对象/输出绑定、复用cell、逻辑映射及canonical身份，现有普通clone测试已证明它不是reuse。
- 可继续评估的方向是将外部拥有根与内部semantic引用明确区分，让主/子查询及缓存延长正确的规划图寿命，同时保留现有TreeNode/LP/PP对象和源机制。具体采用何种root handle、内部引用及分配/回收方式尚未确定；不能先把std::shared_ptr换一种名字、仅增加arena列表或返回带owner的alias句柄，就认为内部环和根逃逸已解决。

字段/容器级持有关系已列于上表；下一步形成具体永久接口候选及影响清单，再以最小可核证模型验证：同对象重规划链接、重复覆盖、普通/inherited/TEMP三种tag、clone/reuse、LP/PP子树句柄逃逸、主/子查询共享、缓存跨查询存活、取消后迟到回调，以及最后一个有效根释放后图回收。候选必须说明旧接口影响和兼容适配；涉及核心生命周期职责或公共合同变化时先按架构变更规则讨论，不以通过当前拒绝测试作为解除保护的依据。

<a id="planning-lifetime-candidate"></a>
### 永久接口候选：显式外部根与可追踪内部引用

**状态：统一图迁移仍待闭合，独立宿主基础已实现并通过限定验证。** 对象级可达性管理的职责如下，不把一个查询的全部节点永久绑成一个arena。它适配的是JVM对象寿命，不改变Spark的TreeNode、RuleExecutor、AQE或Stage机制。不能据本节将当前shared_ptr合同标成已替换，也不能直接启用阶段回链。

现有接口影响已经核读：[TreeNode](../../include/cspark/catalyst/trees/tree_node.hpp)的Ptr同时用于children、Rule返回值、self/shared_from_this、clone、延迟候选及对外查找；[PlanExpression](../../include/cspark/catalyst/expressions/plan_expression.hpp)另有硬编码shared_ptr与跨家族转换；[QueryExecution](../../include/cspark/execution/query_execution.hpp)的阶段getter返回独立拥有的LP/PP。[QueryPlan](../../include/cspark/catalyst/plans/query_plan.hpp)还持有表达式/子查询/canonical缓存；[Expression](../../src/catalyst/expressions/expression.cpp)目前专门避免canonical self强环。因此仅替换Ptr别名、两个back-link字段或普通children均不是完整适配。

下表定义完整规划图所需职责；当前已实现的宿主接口和未迁移边界见[heap宿主基础](#planning-heap-host)，不将同名候选视作全部已交付：

| 候选接口 | 精确职责与限制 |
|---|---|
| PlanningHeap / make<T> | 分配稳定身份的规划对象，登记可追踪对象与外部根，按可达性回收不可达对象。不能因同一个heap中有缓存根就保留全部其它查询。它不是Task内存池，也不分配DuckDB行/聚合状态或Shuffle块 |
| PlanningRoot<T> | 栈上规划结果、返回给调用方的LP/PP/Expression、缓存入口及跨异步交接的显式拥有根。复制/销毁对应根登记/撤销；从内部引用取得根时目标必须仍可达，并与回收同步。不能把这种根保存回受管理对象的字段/标签/内部回调中，造成永久自保活 |
| PlanningMember<T> | 对象字段、容器及可变元数据内的强语义引用；保持目标对象身份，通过源对象的可达性保活目标，允许构成环。它不是weak_ptr；源仍可达时不得静默丢失目标，也不得独立充当外部根 |
| trace(visitor) / TraceTraits<T> | 枚举所有内部规划对象引用，包括普通children、表达式、非child计划、canonical/lazy已计算缓存、共享context与tag。该遍历仅供内存寿命，不调用规则、不计算lazy、不改变普通树遍历及作用域 |
| 根取得/成员发布/回收的同步边界 | 工厂、根转换、弱观察者升级、tag/cache发布与回收需要同一个可证明协议。禁止用shared_ptr.use_count快照判断外部根，禁止让未登记裸指针或异步捕获跨越有效访问期。现有节点metadata_mutex只保护局部元数据，不等于已经提供该协议 |

两个源环在此模型下的处理应当是：外部保留任一LP或PP根，就沿普通link、stage非child字段和context继续保留同一对象；最后一个外部根消失后，内部互持不再构成根，整个不可达环可被回收。CacheManager只对仍登记的缓存入口提供根；后续查询引用该入口时保留可达子图，不能通过合并整批query arena让无关旧计划随长期缓存永久存活。取消仅改变既有运行状态及其持有者；迟到回调的根在其终态释放，不把cancel当强制清空对象图操作。

**标签与延迟值是实施门槛。** 当前map<string,std::any>没有可追踪描述；候选需要为tag payload同时携带类型化trace与复制操作，保留“目标tags非空不合并”的源合同。含规划引用的容器、内嵌结构及lambda捕获均须明确追踪，未知payload不允许隐藏内部根或裸指针；仅约定“写代码时注意”不能作为完成证据。LazyTry/LazySequence中的已缓存值与未消费闭包也须覆盖。原生类型、绑定附件及result/error opaque句柄不因引入此模型就自动变成受管理对象；其中是否持有规划对象必须逐项核查。

**析构与执行资源分开。** 受管理对象不可依赖环内其它对象的析构顺序，不能在finalizer中访问可能同时被回收的计划。Task/Attempt、future、Shuffle输出和原生内存仍由原owner显式取消、完成、释放；规划对象持有其合法句柄，GC不得代替这些状态转换。进程或heap退出时仍存活的外部根如何排空、诊断，属于此接口的必验边界。

#### 成熟机制的参照及未核实项

除固定Spark关系外，本候选核读了V8 **12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1** 的cppgc接口作为C++寿命机制参照，并不改变Spark移植基线：

| 实际读取的固定文件 | 本次仅取证的机制 |
|---|---|
| [member.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/member.h)、[persistent.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/persistent.h) | 内部Member与外部Persistent分离，后者登记根；成员赋值有屏障职责，不能把成员等同普通裸指针 |
| [visitor.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/visitor.h)、[garbage-collected.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/garbage-collected.h) | 对象显式Trace、基类/mixin链及受控分配；完整字段枚举是正确性要求 |
| [heap.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/heap.h)、[cross-thread-persistent.h](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/include/cppgc/cross-thread-persistent.h) | 区分回收模式与跨线程根；跨线程句柄不证明任意线程可以并发访问所有对象 |
| [member-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/member-unittest.cc)、[persistent-family-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/persistent-family-unittest.cc)、[garbage-collected-unittest.cc](https://github.com/v8/v8/blob/8ab91836885699b9ef686c3a30df4778501ef7d1/test/unittests/heap/cppgc/garbage-collected-unittest.cc) | 实际查看类型/多继承、根登记与释放、Member屏障及工厂测试；未运行、未移植其suite |

上述API取证本身不证明本项目接入闭合。固定cppgc的standalone依赖与单owner宿主基础已实现，构建/运行验收状态见[宿主合同](#planning-heap-host)；不得外推为完整规划图或其它平台/多mutator支持，也不自造只通过局部样例的collector。当前DuckDB LogicalOperator的unique_ptr children/expressions已核读；它表达的独占树不直接满足本处同对象共享与回链，因此不能只照搬其指针类型。

后继已读取固定commit的实际collector/platform实现及测试，证据保存于[manifest](../../runs/spark-porting-source/cppgc-runtime-evidence/manifest.json)。same-thread pointer policies核heap创建线程，cross-thread-persistent.h:434–443明确不支持其它线程沿对象图传递访问且根不阻止heap Terminate；heap-base仅登记owner栈，background concurrent marking不等于多mutator。BUILD.gn cppgc_base仍依赖heap_base/libbase/libplatform及平台task runner，standalone配方与单owner适配的实施状态见[宿主合同](#planning-heap-host)。不能用metadata mutex包装后声称支持多mutator；受管对象仅owner访问、外部opaque根交接，不代替现有TreeNode图迁移及保护门槛。

实际AQE主干的下一依赖也已核实：当前AdaptiveSparkPlanExec只forward/friend，AdaptiveExecutionContext和InsertAdaptiveSparkPlan尚无真实实现。固定ASPE.scala:275–405/875–909的current/final plan和失败取消依赖真实wrapper当前图及阶段事件；InsertAdaptiveSparkPlan.scala:44–157成功出口依赖共享context/subquery和wrapper。三者没有可绕开规划寿命门槛而完整交付的独立helper包，不能拿现受限observer替代新的控制权威。


#### 采纳前必须闭合的基础接口

本候选的可达性模型可表达源关系，但目前还不足以直接批准句柄迁移。独立静态审查明确了以下三项；它们是方案成立条件，不是可以推迟到节点细节待办的事项。

| 未决边界 | 具体反例与下一步必须给出的答案 |
|---|---|
| heap拓扑及自身寿命 | 查询级heap中，缓存或后续查询的Member可能指向旧heap；共享heap中，又必须处理独立查询并发。Root不能只向会先析构的heap登记。须固定一种允许的拓扑，明确跨heap边是否允许、根怎样保留heap、关闭时怎样排空；不能借合并整个query arena回避对象回收 |
| 隐藏引用的表示与约束 | 当前[LazySequence](../../include/cspark/catalyst/trees/lazy_sequence.hpp)的producer/cache/error，以及[LazyTry](../../include/cspark/catalyst/util/lazy_try.hpp)的initializer/value/exception_ptr，都可能延长引用寿命。C++无法通用枚举std::function捕获或exception_ptr内容。须具体选择可追踪闭包/负载表示与允许类型，并证明非法内部Root嵌入如何发现；保持原异常身份的既有合同也须兼容，不能吞异常或一律转文字 |
| 并发、安全点与析构 | 须明确对象构造期间保活、根升级与转移、成员发布、回收触发和析构规则。跨线程根不等于对象并发访问安全；回收与局部metadata_mutex还须有可证明锁序，不允许析构复活/重入回收造成悬空或死锁。线程封闭heap加明确安全点可作较小比较模型，但不能据此擅自串行化现有主执行链 |

另一项需要比较的候选是**受控安全点下保留引用计数、仅回收不可达循环**。它可能少改部分公共返回类型，但尚未证明更小：仍须完整识别内部拥有边及隐藏负载，确保所有根转移、weak升级和成员变化在采样/拆环期间不能竞态。现有std::shared_ptr接口允许未经统一协议的复制与升级，仅一次use_count扫描不是安全点，也不能据此清理一个调用方仍能访问的对象。完整可追踪模型与循环回收模型须以相同源反例比较后再选型，不先认定替换全部shared_ptr是唯一方案。

<a id="planning-failure-lifetime-decision"></a>
#### 失败缓存与外部异常句柄的接口适配（方向已批准，未实施）

进一步实际取证：`catalyst/util/lazy_try.hpp`的failure_永久缓存原exception_ptr，`trees/lazy_sequence.hpp`失败后虽清producer，State.error仍缓存原异常。`ExtendedAnalysisException::plan_`强持实际LogicalPlan，CheckAnalysis直接失败及dangling CTE出口均构造它；HybridAnalyzer还把固定分析错误作为外层AnalysisException.cause，外层另保single-pass计划。lazy_try/analyzer_lifecycle/hybrid_analyzer测试要求重复/嵌套异常身份、子类型、共享payload、非标准异常和error.plan()==actual计划。固定Spark LazyTry/ExtendedAnalysisException/QueryExecution同样保留失败与实际计划，不可用clone或文字替代。

因此只给failure_套一个可追踪holder仍不充分：C++17 std::exception_ptr不提供任意payload遍历、外部复制通知或可移植计数；同一异常既在内部lazy缓存又被外部保存时，不能从holder知道哪些planning引用应当成为外部根。仅枚举自有异常直接plan/cause可以补边，但不会自动解除payload内的强Root。任意插件/非标准异常若可暗藏planning对象，也不能宣称追踪完整。

推荐先讨论一个明确的语言适配边界：**规划域引入可追踪失败记录与显式外部失败句柄**，记录原structured错误、cause及同一实际plan成员；内部lazy只持失败记录的Member，外部失败句柄持Root。重复访问返回同一失败记录身份，类型/参数/嵌套cause/plan身份继续保留；但任意raw std::exception_ptr在规划域跨API保存原异常对象身份的合同需要显式迁移。禁止静默转文字或所有错误统一包装后声称兼容。现执行Task/Worker错误、取消及native引擎异常仍由原owner保留原exception_ptr，不能借此改运行错误协议。

用户已明确接受上述语言适配方向，允许迁移规划API中raw exception_ptr外部持有方式；失败记录及其消费者迁移尚未实现；独立heap宿主基础不代替该交接。若必须原样保留任意std::exception_ptr外部拥有与payload，又不引入可追踪外部句柄，则现取证未给出可移植完整回收方案；不能用弱化plan、清lazy缓存、use_count采样或全query arena绕过。实施前须确定：规划域允许的失败payload/cause集合、旧API到显式失败句柄的迁移范围、非规划原异常桥接规则、根/成员与闭包/tags同步协议。

已核实的第一批接口消费者必须成批迁移：

| 位置 | 必要交接 | 保留的源合同 |
|---|---|---|
| LazyTry / LazySequence | 内部failure Member；失败读取时安全提升外部Root | 单次失败缓存、bad_alloc重试、sequence已缓存前缀及失败后清producer |
| AnalysisException / ExtendedAnalysisException | typed failure记录、cause Member、actual plan Member；外部typed facade持同一Root | 分类/SQLSTATE/参数/Origin/simple message、实际plan身份和嵌套cause |
| CheckAnalysis::PreemptedError及两个注释出口 | 延迟错误槽持Member，立即/延迟错误统一记录 | 立即错误优先、deferred清理顺序、dangling CTE实际inlined计划 |
| HybridAnalyzer / QueryCompilationErrors | 双失败槽及仲裁输入统一failure记录 | fixed错误优先、single-pass计划及原cause链，不统一降为字符串 |
| QueryExecutionSession::analysis_error / ColumnResolutionHelper | 外部失败Root及显式NameResolutionError适配 | 实际Session通知与名称解析分类，不能从ambient重新造错误 |

PlanningFailure须由真正统一heap提供稳定身份；重复传播比较记录identity，外部plan()/cause()返回Root。内部缓存不得存持Root facade的exception_ptr。native错误叶必须经显式适配器保证不含规划拥有边，未知插件/非标准payload不能自动当安全叶；现泛型LazyTry其它用途应显式选择规划策略，不全局修改Task错误。以上是已核接口义务，尚非可用代码；若没有真实Member发布/Root提升/trace基础，先写shared_ptr失败wrapper不能算实现本目标。
验收必须覆盖原两类真实环、缓存跨query、嵌套异常逃逸、最后外部失败根释放、并发根交接与取消后迟到回调；小型循环样例不认证完整方案。

<a id="planning-lifetime-comparison"></a>
#### 与引用计数循环回收的具体比较

循环回收的成熟参照实际核读CPython **3.13.0 / v3.13.0** 的[gc.c](https://github.com/python/cpython/blob/v3.13.0/Python/gc.c)中update_refs/subtract_refs/deduce_unreachable、finalize_garbage/handle_resurrected_objects及delete_garbage，和[gc_free_threading.c](https://github.com/python/cpython/blob/v3.13.0/Python/gc_free_threading.c)的gc_collect_internal。前者按tp_traverse描述扣除内部计数、从外部可达者恢复其子图，最终经tp_clear拆环；后者在定位不可达对象时暂停其它Python线程，并将finalizer/weak回调放到恢复线程之后，再处理复活对象。已查看[test_gc.py](https://github.com/python/cpython/blob/v3.13.0/Lib/test/test_gc.py)的list/dict/tuple自环及legacy finalizer场景，未运行Python上游suite。此处只比较机制，不引入Python运行时，不把Python对象头、GIL或其暂停设施视为本项目已有能力；版本固定到tag，远端commit解析失败，未声称另核实了提交哈希。

| 必须处理的边界 | 显式根＋可追踪成员 | 保留引用计数＋循环回收 |
|---|---|---|
| 外部根 | 根登记明确区分栈/外部容器和内部字段；不能将Root储回内部形成自保活 | 从真实总引用计数扣除所有内部持有及collector观察引用。采样须一致；漏记内部边保守泄漏，错扣/重复扣可能误回收 |
| 隐藏负载 | tag、闭包、已计算lazy与异常所含内部引用须可追踪，否则可能漏保活 | 同样须追踪拥有边并按实际持有次数计数；不支持枚举的负载不能声称完整循环回收。保持原异常身份仍是约束 |
| 可变元数据及线程 | 根与成员发布、回收之间须有屏障或安全点协议；根登记自身不证明对象线程安全 | 安全点必须覆盖所有相关根复制/转移/weak升级及成员变化，不能只暂停优化规则或锁住两个循环节点 |
| 回收与不可变字段 | 不可达后回收对象，内部成员析构不再增减根；仍须定义finalizer和外部资源释放 | 识别不可达还不等于释放。当前节点有const shared_ptr字段，不能通用const_cast清空；须定义合法拆环边、clear协议及析构/复活处理 |
| 缓存与域 | 根保留其可达子图及必要heap寿命，不能将同heap全部对象当可达 | CacheManager等真实外部持有必须仍计入根；所有关联域及跨域持有均须进入快照或保守保留。不能只扫描当前QE |

本地反例并非collector实现：[pinned_back_link_lifetime](../../tests/execution/query_stage_test.cpp)在真实PP↔LogicalQueryStage环上保留两个观察pin。每个对象各有一条内部强边，观察计数时先扣除该边与自己的pin。先读LP时外部根在PP，LP剩余计数为0；随后外部根经logical_link从PP转到LP，再读PP时其剩余计数也为0。两份拼接样本会误报全图无外部根，但调用方仍保留LP并能读到同一个PP。该交错没有修改内部边，单线程确定性模拟的是两个计数读取之间允许发生的合法根交接，不是C++数据竞争或实际并发collector证明。测试只受控清理自己的环，生产setter保护不变。

**比较结论：不能把“保留std::shared_ptr类型”当作“无需改变公共寿命合同”。** 循环回收仍需限制或登记根转移，且要对现有const字段定义合法拆环。显式根模型暴露了这项职责，迁移面更明确，但尚未通过完整heap拓扑、隐藏负载与多线程适配验收；当前独立宿主采用固定cppgc，不据局部反例将现有shared_ptr全图迁移标为完成。后续图迁移须以这三项基础合同和已有源环为共同验收边界，不再比较一个完整追踪方案与一个省略安全点/clear的引用计数方案。

#### 最小完整调整范围与决定点

1. 固定cppgc及单owner宿主基础已获准接入；完整TreeNode shared_ptr公共合同迁移仍须按上述边界推进，不能当作普通AQE节点配套改动悄悄实施。本项不授权另增核心运行依赖。
2. 模型确认后，先闭合分配、根/成员、类型转换、完整字段描述、标签和复制、延迟缓存/闭包、并发与析构合同，再按Expression→LP/PP→QueryExecution/context的依赖批次迁移。禁止长期并存两套互不保活的计划句柄，禁止alias_ptr/no-op deleter将旧shared_ptr伪装成已迁移对象。
3. 按一个完整寿命批次验证两种环、元数据重复覆盖、tag复制、clone/reuse差异、仅保留子树/延迟候选、跨查询缓存、外部异步根与取消迟到完成、并发根交接及最后有效根撤销后的回收；保留尚有缓存根时回收其它旧版本计划的反例。之后才能解除当前保护，继续具体AQE模块接线。

若采纳候选，须同步修订[框架的首批永久接口](../design/planning/spark-framework.md#首批永久接口与调整顺序)和[当前TreeNode的shared_ptr合同](catalyst-trees.md#c-表达与适配边界)，并明确旧调用接口的迁移批次；当前仍按既有合同执行。

standalone依赖配方与独立宿主基础已经实现，TreeNode/Expression/LP/PP/QE及失败缓存仍未迁移；未证明完整规划图回收、吞吐、暂停或内存峰值。后续成本验收需包含规划延迟、保留图大小及并发暂停，不能用“仅元数据”推定代价可忽略。

<a id="planning-heap-host"></a>
#### 独立heap宿主基础（已实现并通过限定验证）

受管图迁移分支的内部查找增量：AccessFrame 仅缓存 `(候选地址, typed matcher) → 已登记 Borrow token`，首次读取仍由原完成对象链认证，命中从同frame原根表取得对象并再次核 Borrow角色与typed地址匹配。缓存不持 managed指针/Persistent、不另发身份，不延长原frame根寿命；frame先失效后统一撤根，foreign/incomplete/finalizer拒绝沿原路径。失配提示删除后走原扫描，native缓存插入仅在真实pin成功后发布。固定cppgc Persistent::Get仍是唯一受管根读取；这项内部优化待同快照heap/失败合同及正式PG复验，不能由源码宣称性能提升。


[PlanningHeap](../../include/cspark/execution/planning_heap.hpp)使用固定V8 12.4.254.21的真实cppgc Heap、Persistent、Member与Trace；外部PlanningRoot只持native控制块和opaque token，owner registry保留Persistent，PlanningBorrow为可复制/移动的frame-bound局部lease，副本只共享weak native pin-cell；真实Persistent由最外层同Host帧统一登记并在退出时撤销。工厂、借用、成员提升、回收和销毁均由独立owner串行执行，不以shared_ptr别名承载受管对象。close拒绝仍有准入工作、外部根或借用的状态；最后根撤销后，在独立安全栈边界atomic GC并核受管计数归零，再销毁heap，进程设施寿命覆盖所有heap。

**受管构造必须不抛异常。** 当前[PlanningHeap 宿主基础](../../include/cspark/execution/planning_heap.hpp)的公开工厂拒绝可能抛出的受管构造及参数移动；payload 复制、校验与 native 记账记录分配在 GC 分配前完成，受管构造只接收 prepared 值的不抛移动，基类记账只链接预分配记录并计数。固定 cppgc `allocation.h:223–226` 在分配后执行 placement new，再标记 fully constructed，没有构造异常撤销；sweeper 仍可将未标记对象交给 finalizer，因此不能靠 catch/rethrow 恢复。`ConstructionScope` 在 GC 前建立独立记录，既有对象的 finalizer 不消费新对象的待构造记录；对象析构只摘除自己的记录。[宿主测试](../../tests/execution/planning_heap_test.cpp)覆盖 throwing constructor/move 的编译期拒绝及 preparation 失败后再创建、回收的场景，已纳入下述真实宿主验证。该宿主合同不表示 TreeNode/LP/PP 已完成迁移；未来节点同样需要先准备再作不抛构造。

Expression私有canonical缓存的空态使用`optional<Member<const Expression>>`，在placement中只默认构造disengaged optional；首次成功canonical计算在构造外emplace真实Member，Trace只跟踪engaged结果，保留self/canonical身份和失败重试。固定V8 `member.h:85`默认BasicMember经MemberBase默认RawStorage构造，`internal/member-storage.h:78`的CompressedPointer默认构造未声明noexcept；因此实际编译的Member默认不抛trait为false，不能删除门禁或给上游/包装构造强贴noexcept。标准optional默认构造真不抛、Member move已由固定上游声明noexcept，本适配保原真实Member/屏障，不新增collector机制。该r5编译修复尚未重新编译/执行；原Expression测试已有self cache、重复canonical同identity及GC保活/撤根场景，本次未以实现镜像测试取代这些真实消费者。

**整图切换新增布局门禁（heap范围已验证，全图未验证）。** 固定V8 `8ab91836885699b9ef686c3a30df4778501ef7d1`的`include/cppgc/internal/gc-info.h:110–145`在virtual析构基类且未启object names时折叠GCInfo到ParentMost；`allocation.h:181`实际采用该类型。由于非Mixin Trace/finalizer从payload直接转该类型，Base位于内部偏移的对象不能登记为Persistent<Base>，且在旧配置下placement后拒绝也不能承诺安全回收。现正式配方采用官方`cppgc_enable_object_names=true`（`gni/v8.gni:122`、`BUILD.gn:956`），使GCInfo保留具体T的Trace/finalizer；版本、来源hash、CLT/RTTI和atomic full/non-generational模式均不变。此配置增加类型/名字metadata与具体callback条目，不宣称性能更优，不放行任意offset布局。

`construct<T>`静态要求T*能唯一public无歧义转换PlanningHeapObject*；MakeGarbageCollected正常返回后、native completed及任何Persistent登记前，比较实际T payload起址与该GC基地址，非零偏移在placement之外明确拒绝，不抛穿受管构造、不手动析构。拒绝对象保持native未completed，self/Member升格不可发布；官方具体类型回调允许它在后续正常GC析构并摘除记录。新增真实多态prefix与virtual-GC-base反例及拒绝后正常Mixin创建/collect/close测试，已在固定快照7c3d37a4通过[planning_heap报告](../../runs/test-runner/20261124-cppgc-layout-contract-r2/report.json)。有效类仍须唯一非虚主GC链加officialMixin能力接口，开关只使错误布局拒绝路径可安全终结。

本门禁依赖[正式environment-only报告](../../runs/test-runner/20261124-cppgc-object-names-environment/report.json)构建的immutable SDK `ac62fd59cfc544565a728ec6`，原d16旧包保留。最初配置因root漏新测试owner标签而停止，未执行任何测试，[原报告](../../runs/test-runner/20261124-cppgc-layout-contract/report.json)保留；r2补登记后单项通过。报告JSON迁入本checkout便于导航，实际root/制品及日志仍在原collector checkout，未冒充本checkout重跑。独立隔离review固定7c3d37a4，检查35b2c4eb七文件及固定V8实际callbacks、完整构造/发布/销毁路径，未发现可操作代码缺陷，未自行运行测试。该有限证据不覆盖Tree/LP/PP全家族或其它平台。

配方identity/ABI key、GN args、逐cppgc translation unit实际命令校验、public CMake定义与manifest回执统一要求object names；不能仅给主工程补-D模拟新库。旧`d16b644f77836e2de9e79381`包保留，下面原基础报告只覆盖其原构建制品，不认证本次新flag或布局门禁。后续准备由主线程沿正式入口在原collector checkout复用既有源码material生成新身份包，不复制build或改其它checkout依赖。

当前[依赖消费测试](../../tests/catalyst/planning_collector_test.cpp)、[宿主测试](../../tests/execution/planning_heap_test.cpp)及owner测试已在macOS arm64 / CLT 14.3.1 / SDK 13.3下通过[真实C++17构建与链接](../../runs/collector-foundation-build-r2/report.json)及[3项合同执行](../../runs/collector-foundation-final/report.json)。固定collector的完整静态闭包使用匹配主工程的RTTI，保留上游禁exceptions约束；配方按实际能力适配CLT SDK探测及一个LLVM backend调优参数，来源、配置、宏和对象摘要归[正式依赖入口](../testing/runner.md)。本次不证明其它平台、完整上游suite或生产LP/PP图回收；没有据底层对象环夹具解除LogicalQueryStage回链保护。typed tag、lazy/Iterator闭包、失败记录及TreeNode全图的生产消费者仍按本节门槛逐批迁移。

<a id="planning-graph-api-proposal"></a>
### 下一贯穿迁移：局部句柄、封闭字段与真实消费者（包1已实现未验证，整图待迁移）

本节基于与main `146b64b7`一致的heap/owner源码；只补齐下一迁移协议，不重复上面的源关系清单。外部move-only opaque Root、内部traced Member和生产HeapHost唯一owner方向已经明确。**copyable Borrow及显式Root签名已由主线程确认；包1已实现、未编译运行，TreeNode现有Ptr/children合同尚未切换。** 生产同owner贯穿已集成并完成下述有限验证；本提案不修改它的dispatcher/runner入口，也不把其仍为shared_ptr的旧图计作GC迁移。


#### 句柄职责及copy冲突

当前 `TreeNode::Ptr/Children/Rule/MultiRule`（`tree_node.hpp:242–249`）用同一copyable shared_ptr表示局部值和拥有字段，`self():402`依赖shared_from_this；`apply_rule`的value_or、[CombineFilters](../../src/catalyst/optimizer/combine_filters.cpp)的集合/局部返回、ExpressionSet和Iterator的buffer/next都复制它。原接口对比时PlanningRoot不可复制、PlanningBorrow不可移动；包1已补后者的帧绑定复制/移动，仍不能直接替换内部拥有字段。因此不能把任一者直接改成Ptr别名，也不能靠给所有调用加std::move解决。


已确认外部Root保持move-only、不提供解引用；未来owner内的TreeNode::Ptr将使用**可复制/移动的PlanningBorrow局部lease**，内部字段另用真正的cppgc::Member。Borrow副本仅共享native pin-cell，真实Persistent仍只在owner registry；这不是shared_ptr拥有规划对象，也不是将Borrow用作Member。另一方案是保留现noncopy Borrow，将变换返回、optional、vector、集合和cursor改为slot-id/visitor并逐次显式借用；它要求重写上述真实算法和返回协议，不能作为无迁移成本的保守替换。每次Borrow复制登记独立Persistent亦可实现，但增加遍历根操作，当前没有性能依据支持它。

包1的公共操作按以下实际名称实现；表中self/children及受限字段发布仍需后续树/字段包接入：

| 操作 | 必须保留的行为 |
|---|---|
| `Access.borrow(Root)` / `Access.local(Member)` / `self()` | 核同heap，在当前owner帧登记临时pin；self取得同一对象，不创建外部Root、不clone。节点方法所用current Access仅能来自实际Host入口的受检帧，不能有无owner fallback |
| `Access.cast<U>(Borrow)` / `same_identity` | 类型转换保留同一对象/pin，动态不匹配返回空；const视图只增加只读限制。身份比较在有效pin下比较对象身份，不比较root/slot token，不用地址复用或结构相等替代引用身份 |
| `Access.member(Borrow)` / 受限字段发布 | 仅同heap内部强语义边，不能隐式接受Root或任意raw pointer；用cppgc Member/visitor，不注册外部根 |
| `Access.export_root(Borrow)` / Host与Dispatcher的`retain_root/cast_root/export_root`入口 | 显式登记独立外部Root，完成发布后才能撤帧pin；返回既有对象而非clone。继续保留generic invoke的reviewed native结果边界，Root发布需显式接口，不能把任意图类型加进通用结果白名单 |
| `children()` / 字段读取 | 优先以持父pin的owner-bound不可变view代替内部Member容器的const引用；index/迭代/转换均核帧。view仅用于不可变孩子存储，可变tag/cache读取交付受检值而非容器引用。`get()`用途逐项改为受检cast/identity或实现内短暂访问，不导出可跨调用使用的裸指针 |


#### Borrow的完整帧协议

1. 每个最外层同Host调用建立一个AccessFrame；同Host inline重入复用它，只有最外层退出清理，避免内层返回撤掉外层仍在用的pin。其它Host不得加入该帧，跨heap Member和同步图访问桥均拒绝。
2. FramePin表由owner拥有真实Persistent；pin-cell只存弱native帧身份/slot，不持Control、dispatcher、Persistent或GC对象拥有句柄。Borrow复制/移动/赋值、解引用、cast、identity均检查同一活帧、owner线程和heap；非空目标赋值还要核目标所属帧。检查失败在触及对象前拒绝；析构/reset不解引用对象。
3. 帧退出（包括异常）先将帧标为失效，再在owner撤销**全部**FramePin及借用计数，随后才发布完成/进入安全点。pins不依赖最后一份Borrow副本释放；逃逸副本只剩失效cell，不能在新帧续用。
4. 失效cell不保Control，也不计活borrow；它最后在非owner析构时仅释放native存储，不dispatch、不读GC、不阻止close。需要跨调用保留对象，必须在原帧显式export Root，在新帧重新borrow。异步factory/callback只允许外部native envelope持Root/dispatcher，managed字段不得反向持该envelope。
5. pin按**调用帧**保留，不是query或全图arena。长变换中的死临时节点可能保留到调用边界，规划峰值和暂停需实际测量；不得宣称及时回收。任何允许的入口取得目标后，先登记pin再交给局部算法；GC构造的新对象在返回局部句柄前亦先pin，发布失败只能留下可回收的fully-constructed对象。
6. public结果及managed字段默认拒绝Borrow/Root，view不泄出Member容器；普通C++代码仍不得保存实现内raw pointer跨有效期。实际转换/visitor/闭包调用点必须审查，不能声称一个trait能枚举任意C++回调的副作用或捕获。

包1实际API还包括 `Access.make_local`（复用既有不抛构造路径）、`local(Member)`、`member(Borrow)`、受检`cast<U>`与`same_identity`。动态cast不匹配返回空，const视图不可向可写视图转换，retain/cast不按token判断对象相等。Host和Dispatcher仅在显式Root返回入口注册外部根，通用invoke结果白名单不变；旧`root(Member)`入口由`export_root(local(Member))`取代。包1不提供TreeNode shadow节点、GCArgs准入或typed tag假包装，后续实际字段结构仍须满足下述封闭描述。

固定机制依据仍为V8 **12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1**：实际核读`include/cppgc/persistent.h:73–89,127`的真实root node登记/清理，以及`member.h:112–145`的成员复制/转换/移动；本适配不改变其collector或写屏障。当前副本共享native cell而非复制Persistent，帧结束由owner统一调用真实Persistent清理；这是源JVM局部引用寿命的C++受限适配，不是上游另有同名Borrow类型。新增真实heap测试覆盖复制/移动、const/identity、外部retain/cast/export、同Host重入及嵌套异常、跨heap/跨帧/异线程拒绝、失效副本存活仍可collect/close和caller析构。**本包未运行构建/测试**，既有3项基础报告仅认证原版本，不能据此宣布新帧协议或规划全图已验证。

#### prepared构造与封闭字段描述

[已验证的不抛构造合同](#planning-heap-host)必须覆盖实际公共基类，而非只给最终节点加noexcept。AnyTreeNode构造复制CurrentOrigin（含可分配的UTF16文本）；FixedArityLike构造会分配vector并校验arity/null；QueryPlan构造创建七个含this捕获的lazy producer。Literal还验证DuckDB Value/annotations，true/false_literal目前为进程static shared_ptr。这些均不能留在GC placement new之后。

准备分成 `PreparedNode { GCArgs args; NativePinGuard guard; }`：普通owner代码先复制Origin、校验arity/null/type/同heap、分配容器/错误数据及native载荷；guard持输入目标的帧pins。GC构造**只接GCArgs的不抛移动**，不接guard；新对象的局部/外部pin发布成功后才退出准备guard。Origin/string/vector等逐项证明move不抛；DuckDB Value或其它原生类型若未证明该性质，用不含规划引用的独占native叶载荷准备后移动，不能把旧shared graph塞进该载荷。Literal单例改为同Host服务缓存根，其注销归host终态，不是跨heap static managed指针，也不能让缓存facade强持自身Control形成native环。

GCArgs与typed tag/闭包payload使用同一**封闭字段描述**：实际拥有存储即描述tuple，节点只能持该状态与受审基类，不得另加未描述的拥有字段；图字段只允许Member及递归的vector/optional/pair等已登记容器，生成/核对Trace与复制操作；无图字段只允许明确的标量、文本、原生类型/annotations等经核读的叶类型。不因类“有Trace方法”就默认准入未知结构；std::any、任意std::function、Root、Borrow、dispatcher/Control lease、可能藏规划引用的shared_ptr及其嵌套容器默认拒绝。每个新叶附件必须证明没有图或host拥有回指，不能只靠改trait为true。临时guard不是GCArgs字段。该规则同时保证构造目标在分配触发GC时存活、完整字段可trace，并防内部根自保活。

#### caches、lazy和非规划附件

- QueryPlan的output/references/expressions/subqueries/canonical缓存及Expression的AttributeSet/canonical均须存Member或可追踪容器；成功缓存同一对象，BestEffort失败重试与LazyTry失败永久缓存分开。可把仅捕获this的compute移为普通owner方法，不能保留不透明std::function后声称可trace；canonical计划仍独立并标记，表达式canonical self允许内部边而不成为根。
- TreeNode tag存储保typed trace/copy，仍遵守目标已有任意tag即不合并。实际Project.hidden_output与processedJoinCondition消费者同包迁移，不能只做标量tag或只遍历children。
- QueryPlanner真正使用单次共享cursor的Iterator，不是LazySequence。其input/inner/buffer与producer捕获要显式字段化；map.has_next不提前执行mapper。LazySequence继续replay cache/已缓存前缀及逐需计算。TreeNode multi-transform的root/after/child捕获一并覆盖。外部cursor持opaque Root，内部State及捕获用Member，不能缓存Root或将任意C++ lambda改名为traced closure。
- QE逻辑/阶段缓存存Member；owner getter返回局部Borrow，外部getter显式export Root。planning LazyTry的failure槽同批接PlanningFailure Member及外部失败Root，保actual plan/cause身份，不能暂留持Root facade的exception_ptr；Task/Worker原异常、Materialization/MapStats/RDD完成事实继续由原owner管理。Session、tracker、backend及opaque any不自动算安全叶，均核其是否回持图或Host。
- NativeRead/observer最终接同一HeapHost owner。SQLExecutionRDD与Task iterator保持原并发执行；实际NativeBatchRDD.region/observer所需PP元数据只在owner访问，外发执行制品须为既有不可变native描述或opaque操作，不能把可解引用LP/PP/Borrow留在Task闭包。未来共享cache应选同一Host域并按可达子图保留；当前禁cache注册不能认证跨query缓存。

#### PlanningRDD与原生执行制品交接（已确认，隔离实现中）

`execution::PlanningRDD`是受管的owner局部拥有附件，`Ptr=PlanningBorrow<const PlanningRDD>`，不是第二个RDD/Stage图。`region()`返回实际PP Borrow；`inputs()`精确为`PlanningChildrenView<const PlanningRDD>`，其中Member父边只对应原native core的真实依赖；`core()`返回同一个已核graph-free的原RDD。view不分配RDD ID、不生成分区、不重建依赖和调度。`SparkPlan::execute/do_execute`、backend各typed方法及`QueryExecution::to_rdd`返回局部view，内部缓存存Member；backend自身是owner规划协作者，持图则真实managed，不将其开放shared接口当native叶。

`SQLPlanningRDD`持实际父view的Member，以及同一个真实`SQLExecutionRDD`原生wrapper；wrapper保原一次创建的RDD ID、one-to-one依赖、captured SQLConf及LocalProperties，不反持view。`lower_native_rdd_execution`消费view及实际core，继续原EP/DAG/NativeJob来源身份。外部执行出口单列`export_execution_rdd(view)`：先在owner完成`seal_native_rdd_compute(view)`，再返回同一SQLExecutionRDD core，不让`to_rdd`混合局部规划与外发执行两种语义。

所有PP/Expression及资格证据从native core/binding迁入view/受管binding的Member；native core不得持PP Root/Member/Borrow或回指view。`NativeRDDSealedCompute`仅保存既有sealed TaskComputationBase、source port/ports、纯Schema/layout与执行角色。Range、LocalTable及原支持的单固定源非Shuffle direct compute在owner预seal；Task沿原Context/取消/分区身份校验和输入租约并发消费sealed值，不再编译或访问规划图。原Window/Coalesce/Union/本地Shuffle IO缺失的拒绝边界保持，不能新增Unsupported替代原支持域。Task/Job/Attempt与输出选择发布权威不变，也不把整个RDD迁入GC。

本节是全图切换接口及职责，不是已完成迁移的声明：公共view/SQL wrapper接口正在隔离分支落地，所有NativeRDD具体binding、compiler/lower及observer Root消费者须同批闭合；未构建、未运行，原回链保护继续保留。

#### 可实施分包与首次生产切换门槛

| 包 / 唯一责任 | 精确核心文件与配套范围 | 依赖及可独立交付边界 |
|---|---|---|
| 0. 生产owner贯穿（另一独立包，已有限验证） | planning_heap/owner基础的dispatcher生命周期；`native_read_planning.{hpp,cpp}`、`native_aqe_observer.{hpp,cpp}`、`native_rdd_execution.{hpp,cpp}`及其正式入口接线 | 统一Host、native lease和显式资源释放；可独立生产消费，但旧shared图仍私有，不计GC迁移。本图包不并发修改这些公共入口 |
| 1. owner局部句柄/发布协议（已实现未验证） | `execution/planning_heap.{hpp,cpp}`、`planning_heap_test.cpp` | 公共签名已确认；在包0基线上串行实现。实际copy/move/失效帧/异线程析构/同Host重入/Root导出测试已补，尚未编译运行，不复用前一版绿测认证 |

| 2. TreeNode与字段存储 | `trees/tree_node.hpp`、`trees/origin.hpp`、当前typed tag存储及新增封闭字段描述；`tests/catalyst/trees_test.cpp` | prepared基类、Member孩子/view、self/cast/identity和tag Trace/copy。依赖1；不混入Expression/QE实现。全局虚children/AnyTreeNode变更需与派生家族在同一可构建切换快照集成 |
| 3. Expression家族及集合 | `include/cspark/catalyst/expressions/`与`src/catalyst/expressions/`内现可构造节点、AttributeSet/ExpressionSet/AttributeMap；真实表达式工厂与`src/native_planning/catalyst_expression.cpp`调用方 | 依赖1/2；Literal/AttributeReference/And只是第一消费者闭包，所有会被构建的派生构造/clone/native附件均由此owner覆盖，不允许未迁类shared_ptr桥入GC图 |
| 4. LP/PP与QueryPlan | `plans/query_plan.hpp`、`plans/expression_fields.hpp`、LP `include/cspark/catalyst/plans/logical/`、`src/catalyst/plans/logical/`与PP `include/cspark/execution/`、`src/execution/`中的节点字段/构造/复制（不与包0/1基础文件重叠） | 包3供表达式边；LP/PP owner可按家族并行，但共享QueryPlan caches统一一人负责。LogicalQueryStage/QueryStage非child plan、PlanExpression跨家族及SparkPlan tags不能遗漏；暂不解除back-link保护 |
| 5. 迭代/惰性/失败 | `util/iterator.hpp`、`trees/lazy_sequence.hpp`、`util/lazy_try.hpp`规划策略、best-effort规划缓存、AnalysisException/CheckAnalysis/HybridAnalyzer失败出口 | 与2–4统一内部表示；泛型非规划lazy不改。不能把永久失败语义或原始Task错误顺带改掉；未知插件payload不默认准入 |
| 6. QE与实际生产返回 | `execution/query_execution.{hpp,cpp}`、`cli/native_read_session.{hpp,cpp}`、`spark_task/native_rdd.{hpp,cpp}`、`spark_task/native_window_rdd.{hpp,cpp}`、NativeRead构建/prepare/lower实际调用方及observer根存储 | 依赖0–5；同一次切换完成返回Root、内部Member、实际失败缓存和不可变native制品交接。只迁happy-path QE或单个stage不构成闭合 |

包2–6不是可任意混用指针模型的长期中间态；同一AnyTreeNode/Ptr/虚接口的可构造闭包必须在隔离分支成批集成后进入生产。prepared工厂若先被原shared_ptr生产构造消费，可独立提交为准备工作，但仍明确是旧图，不能报GC已迁。首条真实证明消费者选 `CombineFilters → Filter/And → AttributeReference/Literal + 实际输入LP`，覆盖same-object无改写返回、ExpressionSet去重、throwable剩余谓词、Origin/tags和canonical；它是验收入口，不把Filter/And小环当作全派生家族或QE/AQE验收。

包1之后的children/view就绪队列：现QueryPlan等实际使用`all_of(children().begin(), children().end(), ...)`，两次调用不能返回两个Borrow vector临时值，否则iterator不属于同一容器。view的iterator必须自身持父pin与底层不可变容器身份，不引用临时view对象；同一孩子存储的两个临时view所得begin/end仍须合法配对，frame外拒绝。Unary.child等现const引用getter必须改为受检值/稳定view协议，不能返回临时Borrow的引用。该项与全派生家族切换同包，prepared旧图包和当前heap句柄包均不预先改此接口。

#### Tree字段切换的下一实施合同（提案，公共签名待主线程确认）

包1已由主线程集成为`bd10b6d8`，本节不变更其实现或借用验证结论。下一包不能先给shared节点挂GC外壳：`AnyTreeNode`成为唯一managed基类，去掉`enable_shared_from_this`，所有可实例化派生节点在同一隔离快照使用真实受管分配。prepared旧图前置仍由独立owner完成；下面只定义其后接缝，不覆盖正在修改的Tree文件。

**实际字段而非镜像描述。** 建议`PlanningFields<Ts...>`实际只拥有`std::tuple<Ts...> values_`；构造只接已准备tuple的不抛移动，`Trace(visitor)`用`std::apply`逐字段调用封闭`PlanningFieldTraits<T>::trace`。准入同时递归检查tuple/vector/optional/pair及明确叶类型，未登记类型编译拒绝；Member调用visitor原生Trace，vector逐元素枚举，native叶无边。禁止另列一份指向隐藏成员的描述tuple再保留原成员。每一继承层各拥有一个实际fields状态，并显式先Trace基类、再Trace该层状态；最终节点不能另有未描述拥有字段。`const`节点逻辑不变性与mutable缓存分开，不能把cppgc写屏障需要的Member存储强制cast成可写。

描述tuple只保存内部表示：children为`vector<Member<const Base>>`，condition/project_list/plan/canonical cache同样按实际表达式或计划类型持Member。局部`Children=vector<Ptr>`仍是算法工作集，不能被字段trait接受。Origin、bitset及明确纯值缓存是native叶；现`once_flag`属于owner独占同步状态而非图边。QueryPlan七缓存、Expression canonical、PlanExpression跨族字段和QE lazy失败须分别列进其真实状态，不能因为基类Trace了children便跳过。开放`std::any`和任意producer闭包不在准入域内。

**固定cppgc对native存储的限定。** 已核V8 `8ab91836885699b9ef686c3a30df4778501ef7d1` 的`test/unittests/heap/cppgc/member-unittest.cc:627–637`：上游真实测试构造`std::vector<Member<LinkedNode>>`，并验证off-heap slot首次关联heap后，跨heap重新赋值必须失败；`src/heap/cppgc/pointer-policies.cc:44–64`同时要求同heap及创建线程。这证明Member可存在native存储，不证明vector或native多态entry自动可追踪。父对象Trace须直接遍历vector并对每个Member调用`visitor->Trace(member)`；native entry由父Trace直接调用`entry->Trace(visitor)`再逐边枚举。不能用`visitor->Trace(native_entry)`或`TraceMultiple(native_vector.data(), ...)`冒充支持：`include/cppgc/visitor.h:143–177`这两个泛型入口要求managed布局并执行对象构造状态核查。

`include/cppgc/internal/write-barrier.h:244–269`对cage外slot返回无barrier，因此上述native backing候选严格限定现Host的atomic full-heap模式，且不开启generational GC；ABI编有`CPPGC_YOUNG_GENERATION`并不等于运行时已开启。`heap-handle.h:39`默认false，`heap.cc:181–188,224–228`只有显式EnableGenerationalGC后才启用；现Host只选atomic marking/sweeping，未调该入口。不能据此承诺增量/并发/分代模式下native容器写屏障正确；若以后改变模式，须先接成熟managed backing/正确barrier协议并验证，不能只沿用本trait。所有store入口仍在release构建显式核同heap，不能依赖上游debug断言；GC前准备期间靠输入帧pins，native中间Member自身不是根。

native叶准入逐型取证而非泛化豁免：已核`origin.hpp:29–42`，Origin实际仅整数、UTF16文本、StackTraceElement文本vector及文本pair；其context方法返回值不是持有字段，具体shared附件只按该精确文本类型准入。`struct_field.hpp:62–88`的TypeAnnotations递归持LogicalType、StructField、annotations children和nullable，仍须核StructField metadata与固定DuckDB LogicalType附件；Literal的DuckDB Value亦须继续核固定源码完整payload域，尤其扩展类型/用户附件，当前未完成这两项，不先给任意Value或annotations trait放行。prepared旧图通过不替代GC字段的叶类型证明。

**children和引用getter。** 建议公共`Ptr=PlanningBorrow<const Base>`、`Children=vector<Ptr>`，`virtual ChildrenView children() const=0`；`copy_with_children(Children)`/Rule仍接受局部Borrow算法值。`PlanningChildrenView<const Base>`只持父Borrow和不可变Member存储地址，提供size/empty/index/begin/end，index与iterator解引用按值返回Borrow。iterator自身保存父Borrow、storage身份和index，不保存view地址；复制/移动/比较/步进/解引用先核活帧，再读storage，比较核同一底层容器（不能比较不同pin token）。同一对象两次`children()`的begin/end可配对，异容器不可配对；临时view析构不影响iterator。采用forward iterator即可覆盖当前any_of/all_of、range-for和vector范围构造，不预先承诺随机访问或可写reference；`operator*`的reference类型就是Borrow值，禁止导出Member引用。`Unary.child/Binary.left/right/Ternary/Quaternary`按Ptr值返回；AnyTreeNode.display_children/inner_children、Alias.child、BaseSubqueryExec.child、QueryStage.plan/canonicalized_plan及LogicalQueryStage两计划getter须同期改为Borrow值或等价稳定view。当前`tree_node.hpp`的contains_child/display_children和`query_plan.hpp`的children_resolved已证明两临时view兼容是实际要求。

**self与隐式调用帧。** 建议仅树基类可调用受限`CurrentAccess::local_self(const PlanningHeapObject&)`，从包1 TLS当前frame取得access，先验证同线程/活帧，再用native对象登记核同heap和真实对象身份，最后登记帧pin并返回const Borrow；无帧、错owner、构造尚未发布对象均拒绝。不提供公共raw pointer或任意reference转Borrow入口，也不靠shared_from_this或在对象中保存Access/Root/Borrow。`self()`只经此入口；受检cast/identity替换原`.get()`的类型转换/指针集合键，普通值比较仍保持fast_equals/semantic_equals原语义。节点工厂及规则必须已处于显式Host/Dispatcher invoke，CurrentAccess不能悄悄创建heap/延长frame。

**typed tag的生产闭包。** 建议`TreeNodeTag<Local>`绑定封闭`TagCodec<Local>`，codec公开Local、内部Stored及prepare/store/load/trace/copy；节点实际map为name到独占native typed entry，entry只拥有已准入Stored tuple并提供虚Trace/clone，绝不保存Local Borrow、Root、任意std::any或shared图。图Local在GC前逐项转同heap Member，读出逐项转帧Borrow；native entry的分配/clone可抛但在map提交前完成。`set_tag_value/get_tag_value/unset_tag_value`保留名字与类型不匹配的明确失败，owner内读值不返回entry/容器引用。copy_tags_from先检查目标任意tag非空则完全不合并；空目标先完整clone源entries，成功才一次提交，复制的是Member身份边而非深克隆节点，失败目标不变。实际必迁`Project::hidden_output_tag`（Attributes向量，resolve_natural_and_using_join.cpp:91写，basic_logical_operators.cpp:34读）与`processedJoinCondition`（push_extra_predicate_through_join.cpp:21,44,88附近，Expression单边）；后者防规则重复执行的semantic_equals比较及前者存在空向量的含义均保留。仅支持标量tag不构成这个包完成。

**prepared工厂与首个可构造闭包。** 复用prepared组的校验顺序和native载荷；工厂`make_node<T>(CurrentAccess&, PreparedInput)`先完成Origin/arity/null/类型与同heap检查、所有容器/载荷分配，将局部Borrow转Member组成实际fields tuple，输入pins持续到`Access.make_local<T>(move(gc_args))`成功发布。GCArgs准入递归封闭，最终构造及整条基类链仅不抛移动；不把原shared节点或shared children存入native附件，make_shared不再构造任何迁移节点。clone/with_new_children/canonical路径走同一工厂，原生Literal值附件须证明无规划引用；全局Literal静态shared实例改Host缓存根。

首个真实规则闭包仍为CombineFilters，但不能只迁Filter/And：输入的具体LP叶、AttributeReference/Literal及其父链、Alias/表达式集合、Filter条件/输出字段和会参与canonical/clone的实际节点都必须可由该工厂构造。模块构建中其余同一Ptr家族的具体派生构造/签名也须在隔离分支同期切换或明确保持该分支不可集成，禁止用legacy shared桥维持编译。跨族PlanExpression使表达式、QueryPlan、LP、PP并非四个可独立上线的heap岛；第一规则闭包是验收入口，不是免除余下可构造节点的依据。

| 同期负责人 | 必须随共享基座修改的真实接口/状态 |
|---|---|
| Tree共享基座 | AnyTreeNode managed继承/Trace，tuple字段准入与typed entry，children view/iterator、self和ref identity；trees_test真实派生夹具，禁止新增无消费者shadow树 |
| Expression | 全派生prepared工厂/child getter，AttributeSet/ExpressionSet/Map的Borrow局部键，canonical Member，Literal Host缓存；PlanExpression与subquery plan字段和类型转换与LP/PP协同 |
| QueryPlan与LP | 七个lazy缓存实际状态/Trace，expression_fields读取不泄Member容器，所有LP copy/输出映射/非child字段；Project hidden_output和Join processed tag的分析/规则读写消费者 |
| PP | SparkPlan继承/clone、表达式和LP tag、BaseSubqueryExec/QueryStage getter与非child plan、物理子查询以及stage缓存；保持现回链拒绝保护 |
| QE/生产入口及lazy | 阶段getter外部Root、内部Member，observer registry根替换，规划Iterator/Sequence显式捕获状态、LazyTry失败记录；native制品与图对象边界不保legacy shared图 |

上述是可实施分包提案，尚未改字段或运行验证。主线程须先确认字段/TagCodec/CurrentAccess/view公共签名并划定同一可构建切换快照，之后各族可并行编码；现prepared包不扩大到这些签名。验收须覆盖两临时view迭代、iterator离开view仍有效/离开frame拒绝、tag隐藏边跨GC保活与复制原子失败、self同identity及构造未发布拒绝，再以真实CombineFilters和QE两源环验证；不能用小环代替全字段漏边检查。

#### 共享基座可直接分派的实施清单（未编码）

整图隔离分支基线采用主线程当前集中验证**终态之后**的固定main，包含已审包1、同owner生产包及prepared旧图完整前置；不从本提案分支直接复制旧Tree覆盖prepared改动。先cherry-pick必要owner修订再分派，同一分支集成各族不可构建的中间提交只供协作，不进入main；最终一次完整构建快照须同时闭合所有共享虚接口与生产返回。

| 文件归属 | 直接实施内容与公共接缝 |
|---|---|
| Tree共享负责人新增`include/cspark/catalyst/trees/planning_fields.hpp` | 实际`PlanningFields<Ts...>` tuple、封闭`PlanningFieldTraits`、Member与明确容器逐边Trace、字段copy；没有旧shared图适配器，也不预先放行未知leaf |
| 同负责人新增`planning_children_view.hpp` | `PlanningChildrenView<T>`与forward iterator；构造仅Tree/字段存储可调用，父pin+const storage身份+index，value_type/解引用为Borrow值，跨临时view同storage配对 |
| 同负责人新增`planning_tags.hpp` | `TreeNodeTag<Local>`/`TagCodec<Local>`、独占native entry实际Stored tuple、prepare/read/clone/Trace；两个实际图tag与LP/规则owner同期接入，禁止只交空codec框架 |
| 同负责人修改`execution/planning_heap.hpp/.cpp` | 仅受限CurrentAccess self/当前frame校验接缝和必要friend；沿现Host/分配ConstructionScope，不增heap、通用raw-pin或invoke结果通道 |
| Tree切换批次才修改`trees/tree_node.hpp` | AnyTreeNode唯一managed基、各层实际fields/Trace、view虚接口、self、tag copy、factory/copy_with_children；与prepared负责人串行解决同文件，不在其当前包预改 |
| 真实验证归现有`tests/catalyst/trees_test.cpp`及heap test | 改现真实派生夹具与规则消费者；父view临时寿命/错容器/frame失效、hidden tag Trace/原子copy、构造触发GC与self发布门禁；不新增shadow节点证明生产已迁 |

**需要先统一的factory精确形状。** 推荐每个具体节点`T`私有声明`struct GCArgs`与`static Prepared prepare(Access&, PublicArgs...)`；`Prepared`只在工厂实现内拥有GCArgs及输入pin guard，不作为public返回类型。唯一受审`NodeFactory<T>::make(Access&, PublicArgs...) -> PlanningBorrow<const T>`是该节点friend：调用private prepare，在GC前处理可抛校验/分配，然后调用既有`Access.make_local<T>(std::move(prepared.args))`。`GCArgs`具有public不抛move、删除copy，内容只能为该节点/父链封闭fields；它的类型本身private，任何public API均不交付实例。保留现`make_local`的`is_nothrow_constructible<T, Access&, GCArgs&&>`门禁，故`T(Access&, GCArgs&&) noexcept`需是public构造函数，但其**准确参数类型private且无公开产生途径**，不用通用模板构造或可获取的公共passkey规避门禁。cppgc经模板推导可调用public精确构造，无需friend cppgc内部模板、不改上游allocation机制。

此设计不提供独立的可二次消费构造token：caller只拿到Borrow，Prepared/GCArgs不返回；friend工厂局部prepare一次、move一次，构造后不再使用moved args。GCArgs没有public默认工厂、转换构造或提取函数；不抛构造只移动fields并链式调用各private prepared基类构造，不执行“检查是否已消费再抛错”。`PlanningHeapObject`仍由原ConstructionScope核受控分配，不能让用户stack/new构造managed对象。若需将不同节点的prepared基类状态组合，由具体节点friend内部使用private父链prepared入口，不能把完整Prepared与guard传入GC构造。private类型/访问控制不能证明恶意friend正确，factory实现必须逐节点受审；这比公开token后声称一次性安全有明确更小的权限面。

NodeFactory不是无消费者通用框架包：第一份实现须与Literal/AttributeReference/And及实际输入LP/Filter工厂同snapshot落地；Tree基座负责人拥有factory准入协议，各族负责人拥有其private GCArgs/prepare/构造和所有new/make_shared/clone调用替换。上述新增头可先在隔离工作区准备，但Tree/Expr/QueryPlan签名切换等主线程建立整图分支并完成文件分工后才编码；本轮仅提交可实施合同。

#### 整图隔离分支的共享基座实施状态

共享基座已在`codex/planning-graph-tree`的`4104e893`及后续同包修订开始实际切换；这是全图隔离开发快照，**未构建/测试、不能独立集成main**，不将现main的原句柄验证认证为本次Tree切换通过。AnyTreeNode现在唯一继承真实PlanningHeapObject；TreeNode::Ptr为Borrow、FixedArity实际tuple存Member children、getter返回parent-pin view，Origin按纯值返回。tags从std::any变为typed独占entry，实际Stored字段由PlanningFields承载，Trace从父直接枚举；copy先完整clone后提交，非空目标仍不合并。

现同包新增`Access::host_service<T>(std::string native_key, factory) -> Borrow<const T>`：type+key限定同Host服务身份，miss即时执行factory(access)，不存producer/captures；key先预分配pending，异常/递归/空返回撤reservation，成功后仅同一root registry登记Service角色。服务Persistent不计外部Root/borrow、不持Control；Lifecycle stop在原callback/lease/root已终结后先撤service键和根，再atomic full GC核live0。因此Literal/VirtualColumn/Lambda等身份服务可以同Host复用，跨Host独立，不用globalRoot/每次新建代替。host_service的factory仍在mutator门禁内，finalizer/native cleanup不能重入；本次新增服务及整个隔离快照均未编译运行，尚待正式验证。Access::dispatcher沿同Control/checked frame提供无close native lease，只供外部Failure等envelope，不能放进managed字段。

四个新增头已具实际实现：`planning_fields.hpp`包含封闭字段递归Trace/pin、NodeFactory、FieldRead与FrameLocal；`planning_native.hpp`提供未知默认拒绝的validate/QualifiedNative；`planning_children_view.hpp`提供父pin/稳定storage身份forward iterator；`planning_tags.hpp`提供Borrow图tag、递归vector及明确纯值codec。FrameLocal只保存native Stored及weak stamp，所有复制/移动/读取/消费核同一活frame，load先逐Member pin再copy，GCArgs消费只move。unordered容器保原hash/collision机制，policy必须显式资格；不同步引入TraceClosure或开放lambda字段。

heap同时实现CurrentAccess、weak frame stamp、原生record完成阶段与官方GarbageCollectedMixin视图。仅MakeGarbageCollected正常返回后标completed；self拒构造中对象。Mixin local先遍历本heap completed的可信canonical对象做dynamic_cast匹配候选地址，绝不先对foreign Member指向对象作cast或解引用；Persistent registry始终仅存canonical PlanningHeapObject。Borrow协变只允许指针可转换的向上/加const，跨view身份比较canonical对象。成熟机制固定源码为V8 `8ab91836885699b9ef686c3a30df4778501ef7d1`的`garbage-collected.h:80–101`、`trace-trait.h:119–122`以及`garbage-collected-unittest.cc`/`member-unittest.cc`的多继承Mixin夹具；没有复制GC header私有状态或修改collector。

外线程普通invoke在atomic collection期间沿原Control/原executor等待GC后执行，owner finalizer/atomic pause/native cleanup重入仍立即拒绝，跨owner调用仍拒绝。该接缝不新增cleanup/settle入口：外部admit先计入原admitted，再在同collecting标志的condition variable等待，防止GC预留准入与实际入队之间被普通callback抢先；计数同时阻止close。owner GC task退出前RAII撤collection标志并唤醒，故后续callback即使早于外部collect调用者唤醒也可nested invoke/Root reset；原外层finish只减一次计数并幂等清标志，兼顾enqueue前异常。它到达前旧collection仍占admitted，新collection不能开始，因而不会误清下一轮标志，不需generation/第二状态权威。新增CollectionGate测试覆盖外invoke阻塞、GC后同帧借根/重入/撤根与后续collect/close，原owner拒绝域保留；本次实现和测试尚未运行。

外部native Submission的来源核验沿原exact对象相等合同，现共享基座提供`PlanningObjectIdentity`及`Access.identity_key(Borrow)` / `matches_identity(key,Borrow)`，不是plan id、结构hash或新的图引用。每个native ObjectRecord在首次发行时延迟创建唯一空IdentityCell（只在已完成owner帧、placement以外分配），record独占其shared所有权，key只持weak marker；cell不含GC地址、record/state/Control/frame回指，也无解引用或回Borrow/Root入口。记录终结后key失效，控制块身份防止同地址新对象的ABA误命中；匹配不分配、先核liveowner/mutator及canonical completed同heap对象，合法empty/null返回false，null发行明确拒绝，foreign key对本heap对象false但foreign Borrow仍拒绝。key逃逸不保对象或heap，任意线程销毁只处理native弱引用；不开放generic invoke图结果或managed字段资格。实际跨帧/GC、cast/mixin、foreignHost、根撤销/新对象及native key寿命测试已补，尚未运行；PP/observer原source-pointer适配由其owner接入，本模块不改其生命周期。

native资格接口已在`4551d2ab`进一步落实`prepare(T)->T`前置规范化和非nothrowmove附件的准备期独占backing，既不伪标AnnotatedType等原T移动不抛，也不按最终pointee类型豁免外来shared控制块。Tree的`prepare_origin`对sql_text与stack_trace内容建立自有shared分配，capture_origin和SQLQueryContext构造都调用；新增实际Root藏在外来附件deleter的反例覆盖该接缝。`Access.identity_hash`及显式BorrowIdentityHash/Equal仅为帧内集合提供受检canonical对象身份，不暴露raw对象或建立新根。

通用view现归heap所有的`execution/planning_member_view.hpp` / `execution::PlanningMemberView`；Catalyst的`PlanningChildrenView`只是alias薄头，heap不再forward声明或friend任何Catalyst类型。Tree self与metadata检查沿自身继承的protected `local_self<T>()`，generic view构造仅friend PlanningHeapObject，保持原parent-pin/storage/index与完整帧校验，不新增raw入口。`PlanningHeapObject::member_view`为非Tree真实managed RDD/Failure等提供同一protected view接缝，构造仍不公开；拒绝临时vector传入，以免存储早于view销毁。CurrentAccess::get不创owner，返回当前帧门面；门面失效后不可访问，现Access沿原shared frame表示，失效门面若显式逃逸可暂保native Control（不计roots/borrows、不阻显式close），Borrow/stamp均为weak。Tree多变换已对接deferred包的真实PlanningSequence/PlanningClosure：MultiRule返回optional序列，MultiCondition为受管闭包，递归provider/map/flat_map捕获全部经tuple codec存内部Member，不再持久捕获Borrow/std::function；普通同步Rule/Condition仍仅在调用栈执行。原lazy测试的共享同步生成cache也改为显式受管状态，新增真实序列State Root跨GC/新帧继续和旧Borrow捕获拒绝测试；这些尚未执行，不外推其它iterator/lazy或全家族完成。Expression/LP/PP/QE的同快照闭合由其owner继续完成。

#### 全家族编码使用的精确声明清单（主线程确认方向，尚未实现）

以下声明属于`cspark::catalyst`（heap已有类型仍在其现execution命名空间，调用方按现include引用），不另加Member包装别名。`Access`下列缩写专指现`PlanningOwnerAccess`，非新类型。NodeFactory实现放`planning_fields.hpp`；实际节点private prepare可沿prepared前置的具体参数顺序，不要求统一公开Prepared布局。NodeFactory优先接受exact private GCArgs直接返回，也严格接受private wrapper.args为exact GCArgs并带局部guard的形状；无guard的新节点不另包wrapper。

```cpp
// trees/planning_fields.hpp
// 默认未定义：未知类型不得通过准入。
template<class T> struct PlanningFieldTraits;
template<class... Ts> class PlanningFields {
public:
    explicit PlanningFields(std::tuple<Ts...> &&) noexcept;
    template<std::size_t I> decltype(auto) get() &;
    template<std::size_t I> decltype(auto) get() const &;
    void Trace(cppgc::Visitor *) const;
private:
    std::tuple<Ts...> values_; // 唯一实际存储，禁止镜像原字段
};
template<class T> struct NodeFactory {
    template<class... Args>
    static PlanningBorrow<const T> make(PlanningOwnerAccess &, Args &&...);
};
// 每个T：friend struct NodeFactory<T>; private GCArgs/Prepared/prepare;
// public: T(PlanningOwnerAccess &, GCArgs &&) noexcept;
// Fields.get仅在节点内部读真实Stored，公开getter转换为Borrow/view/纯值。

// trees/planning_children_view.hpp
// T可以是const Base；存储就是vector<Member<T>>，无Borrow字段。
template<class T> class PlanningChildrenView {
public:
    class const_iterator; // forward: value_type/reference = PlanningBorrow<T>
    std::size_t size() const;
    bool empty() const;
    PlanningBorrow<T> operator[](std::size_t) const;
    PlanningBorrow<T> front() const;
    PlanningBorrow<T> back() const;
    const_iterator begin() const;
    const_iterator end() const;
    // 构造仅Tree共享基类friend可用，要求父Borrow与存储均属同一对象。
};
// TreeNode<Base>::Ptr = PlanningBorrow<const Base>;
// Children=vector<Ptr>; virtual PlanningChildrenView<const Base> children() const=0;
// Ptr self() const; virtual Ptr copy_with_children(Children) const=0;

// trees/planning_tags.hpp
// 现TreeNodeTag<T>迁此头；Local为算法值，Stored是封闭内部图表示。
template<class Local> struct TagCodec; // 默认未定义
// 每个显式codec必须具有：
// using Stored = ...;
// static Stored prepare(PlanningOwnerAccess &, const Local &);
// static Local read(PlanningOwnerAccess &, const Stored &);
// static void trace(cppgc::Visitor *, const Stored &);
// static Stored copy(const Stored &); // 可抛native分配，提交前完成
// AnyTreeNode保set/get/unset_tag_value、copy_tags_from原方法名/optional语义。

// trees/planning_native.hpp
// 由附件owner显式specialize；validate必须拒绝未知动态类型/附件域。
template<class T> struct NativeQualification; // 默认未定义，无safe=true后门
// specialization: static T prepare(T); // 重建自有native backings/控制块
// specialization: static void validate(const T &); // 不合格抛明确unsupported错误
// specialization需要源码证据且不能只验证对象指针非空。
template<class T> class QualifiedNative; // 只含T；private构造，无任意unwrap修改
// get() const返回const T&；wrapper move真正nothrow，copy能力随T。
// T非nothrowmove时，qualify准备期独占unique_ptr<constT>，GC构造不搬T。
template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&);
// validate发生在GC前；不抛move不等于validate通过或图封闭。
```

`PlanningFields`构造只在所有Ts及tuple已证不抛移动时存在，否则编译拒绝，不能声明noexcept后内部执行可抛copy。显式递归FieldTraits覆盖Member、vector、optional、pair、tuple及QualifiedNative；纯标量/枚举/文本逐型准入，未知类/shared_ptr不通配。`QualifiedNative`不接受任意外部“证书”；只有对应owner已审NativeQualification可生产。NativeScalarFunction开放base和NativeAggregateDefinition当前持Literal default_result均不准作为shared_ptr叶；改为封闭native描述或真实Member附件须各族与主线程另定具体接口，不能在此框架用动态名称验证掩盖图边。

受限self接缝由Tree基类friend使用，建议`CurrentAccess::local_self<T>(const T&) -> PlanningBorrow<const T>`，CurrentAccess无public构造/自由raw转借用。实现先取既有TLS活frame，再核对象native ObjectRecord的同heap与**完成发布阶段**；不能仅凭Base构造已登记判定安全。`PlanningOwnerAccess::construct`在cppgc::MakeGarbageCollected正常返回（即上游MarkFullyConstructed之后）更新同一native record为completed，再允许local_self；记录状态更新纯赋值不分配且不抛，不读cppgc内部header。发布外部/局部pin失败不回滚对象完成状态，该对象仍是正常可GC对象。构造内self拒绝；现native ObjectRecord登记/析构与ConstructionScope保持原职责。

owner方法内需要当前Access时用受限CurrentAccess提供的受检按值access（不存到字段、不创建新frame）；NodeFactory显式传access，普通规则可调用`NodeFactory<T>::make(CurrentAccess::get(), ...)`的准确重载应由共享基座收敛为`make(PlanningOwnerAccess, ...)`或先具名局部access，不让各族各造TLS。为保持当前make/access引用合同，采用后者：`auto access = CurrentAccess::get(); NodeFactory<T>::make(access, ...)`。CurrentAccess::get只交付当前帧门面，帧退出后照包1失效，不延长帧有效期。

最小验证计划（本提案未运行）：帧内复制/移动和重入、帧外/异线程拒绝、失效副本最后在caller释放且close不被卡住；prepared失败与分配触发GC时目标保活；clone/cache重算、typed tag复制、真实规则同identity返回；Iterator单次和Sequence replay区别；实际NativeRead成功及planning失败导出；跨query根保留一子图仍回收其它图、取消迟到回调与最后根撤销。原两类源环及长期cache未闭合前，LogicalQueryStage回链保护继续保留。

## 运行状态权威与尚未接线的边界

当前有两个不同的开关层：显式Spark入口在[cluster](../../src/cli/cluster.cpp)关闭`NativeBatchPreparationOptions.adaptive_execution`，因此尚未安装Spark AQE控制主体；既有[NetworkOptions](../../include/cspark/master/scheduling.hpp)的`aqe_enabled`默认仍开启，[coordinator prepare](../../src/master/query/coordinator.cpp)继续按该选项调用原EP AQE策略。`--aqe off`使这一prepare入口直接保留静态计划。不能把Spark wrapper关闭称为整个运行时AQE关闭，也不能据旧EP策略执行称新Spark AQE已迁入。

新控制主体接入前须确定唯一策略owner：原运行时继续拥有提交、Attempt选择、失效与安装；不能让新Spark控制器和旧AdaptivePlanState同时自主修改同一计划。现`prepare_revision/commit_revision`及`replace_unstarted_tasks`只支持尚未尝试且父依赖集合不变的安装；同组reader coalesce可作为候选，动态Join/Stage增删不能先行计入。该职责/安装扩大及前述规划图寿命仍须讨论，尚未实现；QueryStage成功引用也不能替代现generation当前有效性检查。

既有DAGScheduler拥有Stage运行状态/round/TaskSet，OutputTracker拥有Attempt选择和失效，Materialization发布完整selected输出后的generation与不可变ready快照。AQE阶段的result/error是规划阶段消费的完成通知，不是另一套Task/Attempt/generation或当前输出有效性账本。

后续Exchange→future adapter必须委托既有提交/选中输出能力，future成功只能投影已有owner确认的完整物化句柄；不能通过QueryStageReference.set自行宣告数据已经可用。generation/round不匹配、FetchFailed/取消、输出失效与释放仍由既有owner仲裁。受限Shuffle observer已沿原完成回调投影运行事实并通过限定验证，见[observer合同](#native-shuffle-query-stage-observer)；不增加第二份有效性账本。

实际核读既有`master/materialization.hpp`、`master/query/materialization.cpp`中selected验证/发布，以及`master/dag_scheduler.hpp`、`master/query/dag_scheduler.cpp`中round与TaskSet匹配；未据此宣称旧runtime已完整满足固定Spark机制。完整调用链及失效/取消/恢复专项仍待后续交接验证。

| 所属模块 / 待办或阻塞 | 影响与完成条件 |
|---|---|
| execution/exchange / Shuffle、Broadcast QueryStage具体类 | 具体ShuffleQueryStage及execution-local runtime/typed completion、actual reuse映射和原生完成observer已接入并通过限定验证，见[合同](#native-shuffle-query-stage-observer)。独立map-stage取消明确不支持；完整失败/恢复、Broadcast stage及其runtime仍待接入，不能由本批验收替代 |
| adaptive / AdaptiveExecutionContext | 已定位原定义在AdaptiveSparkPlanExec.scala:949–964，而非独立文件：session/qe、subqueryCache、canonical exchange stageCache、shuffleIds。尚未实施；须保留跨子查询共享reuse与生命周期，不能创建另一套执行状态表 |
| adaptive / AdaptiveSparkPlanExec与插入规则 | 事件队列、成功/失败发布、Broadcast优先启动、逻辑stage替换、重规划/安装、失败取消仍未迁入；固定InsertAdaptiveSparkPlan源码已核读入口及资格，但未以抽象stage验收这些机制。按原模块完成后才能放行默认preparations/AQE |
| adaptive / TableCache、ResultQueryStage | 本批未实现这两类；保留其独立lazy缓存与结果线程上下文/完成异常解包职责，不借Exchange基类模拟。先核对runtime/RDD及结果所有者再接入与验证 |
| execution/query ownership / PP→LP回链 | JVM GC允许PP→LogicalQueryStage→PP环，当前shared_ptr强链接会泄漏。SparkPlan.set_logical_link对普通树、表达式子查询以及EmptyRelation.logical保留字段中含typed LogicalQueryStage的输入在改动任何tag前明确拒绝；因此尚不能执行AQE重规划回链。先按[规划图生命周期约束](#planning-graph-lifetime)确定外部根与内部引用交接，覆盖第二种QE/context环和长期缓存，再启用该路径；不以全局弱化普通logical link换取表面无环 |
| planner / LogicalQueryStageStrategy | 固定源为独立策略，普通stage返回retained physicalPlan，Broadcast stage还参与三类Join选择且须先于普通Join策略。当前未迁入；应按原策略完整节点域接入，不能把普通stage分支塞进BasicOperators或用hint替代已物化广播事实 |
| optimizer / LogicalQueryStage消费者 | 类型及统计桥已存在，但AQEOptimizer、运行阶段空/非空证明及PropagateEmptyRelation中的特定stage分支仍未接线。原规则按typed节点补齐、验证materialized/empty资格后关闭，不用node_name识别 |
| execution / 非阻塞诊断与结果接口 | collect/take/tail/iterator、指标和专用stage树排版未完成。按对应原模块和原生数据所有权补齐；不以它们全部完成阻塞其它主干接口推进，不将当前展示或空RDD夹具写成真实数据执行 |

## 测试与证据范围

[spark_query_stage](../../tests/execution/query_stage_test.cpp)使用明确的抽象stage/物理plan夹具，覆盖stage id多态、叶边界、重复materialize委托但不自动发布、Some(null)、共享结果/错误引用、runtime统计裁剪与属性保留、不拷贝payload的快照读取、执行/清理委托、clone与reuse区别、同步失败留给事件owner、并发完整值发布，以及typed LP/PP视图、未完成生命周期回链的原子拒绝、统计回退/缓存失效、两类全局Aggregate、collectFirst与任一物化区别、未知/超大行数和repartition pattern。Hash类型资格字段仅作统计元信息夹具，不用于原生计算。

源码测试依据来自AdaptiveQueryExecSuite中的SPARK-30291（同步物化异常）、SPARK-47148（取消后不迟到提交Shuffle）、SPARK-33933（Broadcast先启动）、SPARK-42778（supportsRowBased）、SPARK-44040（全局聚合空输入）、SPARK-49979（失败计划再次collect仍失败）及Result/TableCache相关测试。旧报告只验证本页声明的抽象接口/统计行为；新增具体Shuffle/observer与网络断言已通过限定验证，见上节，未运行JVM suite。实际异步Broadcast、AQE重规划、真实网络取消尚未验证；受限observer的file-backed单块失效重算已有上节具名证据，不扩成所有介质/恢复验收。

固定Spark Stage/ActiveJob另有运行回链，正常DAGScheduler cleanup会解除，但停服/onError不能由该证据推定同样闭合。具体源码、共享map反例及待确认的终态适配归[运行Stage/Job唯一owner](spark-scheduler.md#runtime-job-lifetime)。规划图本页门槛继续保留；运行环既不能随意weak化，也不默认要求由PlanningHeap管理。当前C++未建立该运行图，不以元数据析构样例放行。

已实现未验证前置：planning_failure_value.hpp提供exact四类分析错误的独立结构值，Origin逐字段深复制、不保plan/cause/exception_ptr或规划根；未知派生/native错误明确拒绝自动归类。它仅为未来失败记录的结构字段，不替代完整记录/原异常身份，也尚未接生产失败缓存。独立测试已登记planning_failure_value，未编译/运行；错误type/params/Origin/simple message和拒绝域来自固定Spark AnalysisException/ExtendedAnalysisException/HybridAnalyzer及本项目实际错误类。

受限payload/closure前置草稿已交付，[manifest](../../runs/spark-porting-source/planning-payload-next/manifest.json)及[接线说明](../../runs/spark-porting-source/planning-payload-next/INTEGRATION.md)保留ignored源包状态。仅闭合集合标量/受审容器/最终内部Member角色可trace/copy，Root/shared_ptr/any/function及任意捕获默认拒绝；函数体隐藏全局根仍须审查。没有heap/假Member，也未替换当前Iterator/Lazy容器，不计生产实现。已知query_planner.hpp的Plans实际为共享单次Iterator，闭包接线须保child cursor只创建一次，不能用LazySequence替代。

<a id="planning-materialization-future-proposal"></a>
### 规划物化 Future 与 Stage 共享单元（方向已批准，实施中）

**状态与必要性。** 用户已明确接受本公共合同扩展；以下为批准的实施与验收合同，尚未完成实现或验证。仅影响隔离全图迁移中的规划物化接口，不将原主分支的运行证据用于认证该方案。当前 `QueryStageExec` 把可写 `optional<any>`/`optional<exception_ptr>` 作为 native 附件；`ShuffleQueryStageCompletion::failure` 未核错误来源，`Submission::failure` 原样 `promise.set_exception`。实际 `NetworkCoordinator::run` catch-all 经 `close_materialization_observer` 把异常交给 observer，不能证明只会收到 Task 错误。若是携规划记录 Root 的 facade，GC节点→native promise/cell→Root 会形成不可追踪保活环；只给 cells 创建来源发证不能约束后续写入。

**固定源依据与保留差异。** Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `QueryStageExec.materialize/doMaterialize` 仅委托，`ShuffleQueryStageExec.newReuseInstance` 共享原 result/error 单元；`ShuffleExchangeExec` 保留 lazy 提交、同 Promise、提交前后取消；`AdaptiveSparkPlanExec` 的 Future callback 排入 StageSuccess/StageFailure，之后才由事件消费者发布 Stage 单元，失败保原 Throwable，ResultStage 解除 CompletionException cause。root实际读取本地固定tar的三个完整源码并核 Git blob，分别为 `0a5bdefea7bc550e64f654cf51e8e1d379385dc2`、`31a3f53eb7191cc72288dc97eefc2573614e7ed6`、`07d215f8a186f7a9f02c4de1f87ab7b3a63ed254`。现有取证另覆盖 AdaptiveQueryExecSuite 的同步提交失败、提交前取消、reuse结果及真实子查询等待；未发现上游直接证明 C++ Future外逃/GC或Throwable对象身份的测试。C++现有重复幂等/相反晚到拒绝属于本地加强，不声称逐行照搬。显式 owner、Member、外部句柄是C++寿命适配，不是Spark原生API。

**建议合同：保留两个原职责层次。**

| 层次 | 拥有的数据与读写边界 | 不可混淆的事实 |
|---|---|---|
| Submission outcome | 受管结果节点持封闭结果或同一 `Member<PlanningFailure>`；native promise只发布唤醒信号，不持规划facade。真实runtime/observer producer完成该层 | Future ready不等于Stage已materialized；保成功typed-null与pending区别，不加Stage once或再提交Job |
| Stage publication | 原Completion/AQE事件消费者仍是唯一写口；共享单元改可追踪内部字段，reuse共享同一单元，普通copy沿原fresh单元语义 | 接纳后才更新is_materialized/has_failed；不改变DAG、Attempt、结果发布或恢复权威 |

owner-local `PlanningMaterializationFuture` 仅借用 outcome 并读取纯native readiness，允许ready、零等待轮询和get_ready；pending时不得阻塞owner等待需要该owner派发的完成。外线程通过显式导出的 `MaterializationHandle`（Root outcome、同Control dispatcher、native readiness）等待；get经owner读取同记录，复用 `PlanningFailureHandle` 重抛原错误类型、参数、cause与actual plan identity。内部节点、闭包及codec只存Member，不保存外部handle/Root；native Task/runtime错误保原exception_ptr身份和显式来源资格，不改Task/Worker错误合同。

收回单元的任意public set/可写引用，仅保留原Completion写权；结果使用可扩展的封闭typed来源资格，当前MapStats由标准控制块的实际producer发证，核future与事件的同pointer及同control-block，不能凭any_cast或相同数值认定同一结果。未知插件结果/错误仍须显式适配，不把任意any/exception_ptr当native安全域。此处是规划结果元数据，不是Task行值编码，不新增codec、Shuffle物化、执行阶段、wire或库。

producer关闭guard必须在owner上结算原promise/状态，然后才释放GC根；构造失败同样走placement之外的guard。GC finalizer不得结算promise、调listener、分配或重新入owner。外部活handle按现Root合同使close拒绝，最后handle释放后走原drain/stop，不另建shutdown或第二executor。

**范围、替代与验收。** 最小范围为 `execution/adaptive/query_stage_exec.hpp/.cpp`、`cli/native_aqe_observer.hpp/.cpp`、必要同模块类型/构建登记，以及原query_stage、native_aqe网络和NativeRead外部寿命场景；保当前Result/Broadcast/TableCache其它能力边界，不借此实现整个Future家族。直接拒绝规划错误或抛native marker会破原错误域/分类；保raw facade仍有Root环；改所有Task/Worker/runtime futures会扩大范围。建议方案只适配规划Future。

粗估三批：A共享可追踪outcome/publication、局部与外部接口和原Stage夹具；B实际Submission/observer及结果/错误来源接线；C固定完整源码后集中验证/独立审查。不是小时承诺；主要不确定性是外部等待、prepare失败及最后Root释放的交互。验收保原正常/NULL/重复/late/cancel/reuse全部断言，增加原typed失败同record/cause/plan身份、跨frame GC、外逃future、App先放、owner内不阻塞、关停排空及最后根回收，不能靠字符串或集合size代替。普通App/lower/CLI迁移继续；本公共Future/错误合同已批准，由同一运行负责人统一接口并与实际observer生产接线收敛。

<a id="planning-owner-executor-decision"></a>
#### 单owner规划访问边界的具体影响（已实现，当前HeapHost贯穿未验证）

固定cppgc线程限制要求真实owner归属，不可仅锁住当前shared_ptr。当前native_read_planning::compile已将完整Connection/LP/Session/QE/to_rdd/lower同步派发到owner，继续返回NativeRDDExecution并沿现SQL异常映射交付。已核该入口返回的TaskComputationBase只保原生协议片段，实际AQE observer的PP拥有边由owner代理隔离；此结论限定当前生产组装，不替任意CompiledQuery闭包背书。

| 具体消费者 | 必要适配与保留合同 |
|---|---|
| NativeReadPlanningApplication / SessionActivation | 捕获实际LocalProperties、SQLConf与callsite，在owner上建立合法bootstrap/Session作用域；不能跨线程搬ActiveScope或把callsite替为executor栈 |
| QueryExecution logical/tracker及analyzed/optimized/spark/executed getters | 外部返回opaque root或值快照，真实引用和节点指针仅owner内访问；owner调用dispatch必须inline重入，不能向自身队列提交再等 |
| SparkPlan并发execute与HashJoin lazy属性 | 外围同步完成/一次发布可排队保持，但原12线程直接解引用API须迁移；operator->透明代理无法约束children/字段引用/lambda逃逸 |
| SQLExecutionRDD / NativeBatchRDD region | TaskContext内并发iterator及DuckDB执行保留原线程；受管region不得逃逸到Task/computation闭包，需转不可变原生执行描述，不把整个RDD直接托管GC |
| QueryStage future与SparkPlan子查询prepare/wait | 当前真实future是QueryStageExec::MaterializationFuture及原Shuffle runtime；迁移时完成值和opaque根交回owner，运行发布权威保持。SparkPlan子查询只有abstract update_result，尚无Concrete SubqueryExec future，不能将其列为现有迁移消费者；后续具体实现仍须证明不形成owner等待环 |
| cache及heap host | 当前NativeRead禁cache注册不能认证长期缓存；最后外部root/回调退出前非GC host不得Terminate，跨query只保可达子图 |

必须禁止三类等待环：owner等待需要自己处理消息的future；owner等外线程而该线程同步回调owner；外线程持应用锁同步dispatch、owner再取同锁。不能用全局串行锁承诺无死锁。这里具体确认的是规划图访问线程归属、外部opaque API、原生制品隔离和异步完成交接；collector依赖及heap关闭另按下节合同；不改Task/Worker调度/计算。

实现顺序建议先形成线程/句柄边界与不可变返回制品的完整生产编译切片，再接成熟collector/Root/Member、失败记录及受限payload/lazy/Iterator；旧图回链保护直到全部必要拥有边与原两类源环验收才解除。用户已明确接受该公共API/线程适配，主线程统一接口并滚动并行实现；不以纯值错误前置或隔离闭包草稿替代这一主干。

NativeReadPlanningApplication现持唯一PlanningHeapHost，在caller捕获请求上下文，将Connection/LP/Session/QE/to_rdd/lower同步交该host；AnalysisException及既有支持域错误在owner内完成ClusterQueryError映射。lower的实际Exchange bindings使用同Control派生的PlanningDispatcher，外部factory/observer只持native lease及opaque token，无close/collect/executor出口，不创建跨owner同步桥。创建/完成/失效/统计/close与状态销毁均在同owner，统计复制bucket counters。无owner的原lower入口保留原合同，不宣称所有QueryExecution/SparkPlan API已迁移。

每个observer factory使用独立native registry；token析构显式在owner移除对应项，最后registry在owner销毁后才释放dispatcher lease。已删除TLS registry及停机后等待TLS析构的兜底。App facade可先释放；活factory/observer的native lease继续保Control和heap。显式host close在有lease、Root、Borrow或已接纳调用时拒绝且保持准入，只有上述持有全部退出后沿原OwnerLifecycle关闭，不增加第二shutdown权威。普通派发遵守Host相同返回值边界；release_native只销毁已有native registry，外线程可排在atomic collection后，owner finalizer不得重入；清理作用域禁止新callback和managed root分配/复活。该registry内仍为legacy shared图，不是GC wrapper，不计Root/Member迁移。

固定依据仍为Spark 4.0.1 EventLoop独占线程、SQLExecution上下文捕获及实际ShuffleQueryStage物化；同步future采用close-drain适配。此registry仅隔离当前真实observer拥有边，不是collector/Root-Member基础设施，不解除LogicalQueryStage回链保护；Task/Worker错误与并发执行合同未改。原executor切片的具名测试覆盖工厂先释放、实例独立、owner关闭、真实原AQE八场景及重放，报告仅认证下述旧基线；本次Host/lease关闭语义已改变，不能沿用旧关闭断言作为运行证明。

上述owner执行切片已在d0fe6b14完成一次集中验证与隔离独立审查：[合同/真实AQE报告](../../runs/test-runner/20261124-planning-owner-milestone/report.json)、[PG spark-read报告](../../runs/test-runner/20261124-planning-owner-pg-r2/report.json)。覆盖请求并发恢复、close排空/重入、observer独立实例/关闭及原恢复场景；不将其外推为成熟GC或完整AQE控制已完成。固定collector取证确认公开atomic marking/sweeping可用，但Heap析构不是全图终结；后续必须先撤所有根/消息捕获，在owner独立teardown安全栈边界回收并确认归零。后继已加入固定依赖配方及正式HeapHost。同Host生产贯穿包已在6f47670f完成[集中验证](../../runs/test-runner/20261124-production-planning-owner-r2/report.json)：planning_heap、planning_collector、planning_owner_executor、native_read_planning、native_aqe_rdd_execution、module_boundaries六主项及runner 71场景、documentation通过；独立隔离审查无剩余可操作finding。首轮测试缺完整类型include导致编译失败，已补头并静态复审；本轮未重跑PG，不沿旧PG报告外推当前制品正式入口全覆盖。

<a id="planning-collector-dependency-proposal"></a>
#### 成熟collector依赖与owner heap宿主（基础已验证，整图未迁移）

新增固定V8 standalone依赖及终结类型合同已获批准，正式配方、C++17/RTTI/SDK适配、真实库与宿主验证均见[唯一heap-host合同](#planning-heap-host)及其实际collector工作区报告；不再作为待确认或尚未构建的提案。报告仍保留原artifact路径，主线程仅迁移小型证据到main的对应runs路径，不复制build/依赖大制品。后续TreeNode、typed payload、lazy及失败缓存迁移按[贯穿接口提案](#planning-graph-api-proposal)推进，不把基础验证外推为完整规划图回收、生产cache或AQE控制已完成。


executor捕获释放合同新增修复（已实现，[集中r2](../../runs/test-runner/20261124-module-rollup-r2/report.json)中planning_owner_executor通过）：packaged_task完成发布不保证其callable已析构，因此invoke将真实请求存一次性unique_ptr，owner执行时移入局部作用域，正常返回/异常展开先销毁捕获，再发布future结果。future共享状态仅余空请求包装及原返回值/错误，不将请求捕获留到caller释放。测试源覆盖move-only捕获的成功/原异常/close期间inline路径与析构线程/完成顺序；不提前认证heap关闭hook。依据固定Spark EventLoop与本机libc++ future的callable/完成共享状态合同，未改Task并发。
