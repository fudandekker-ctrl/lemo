# Catalyst 通用候选规划器

本页维护固定 GenericStrategy/QueryPlanner 的机制、接口和验证边界。长期规划权威归[框架设计](../design/planning/spark-framework.md)，固定模块/文件/当前结构对应归[移植清单](spark-porting.md#planner)，实施顺序归[路线图](../development/roadmap.md#spark-framework-migration)。当前生产查询由 NativeReadSession 构造 SparkPlanner，后者复用此候选规划框架。

## 固定来源与公开接口

唯一底稿为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 QueryPlanner.scala 全文、固定 pom.xml 的 Scala 2.13.16 默认版本及该版本 [Iterator.map/flatMap](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/collection/Iterator.scala) 的基础消费实现、SparkPlanner.scala 的策略顺序/collectPlaceholders/prunePlans 及 PlannerSuite 的部分聚合策略调用。固定归档的 sql/catalyst 和 sql/core 测试中未找到独立 QueryPlannerSuite 或直接 GenericStrategy/QueryPlanner 泛型测试；本页的 C++ 单元场景从实际机制逐项推导，不冒称迁移了不存在的专用上游 suite。PlannerSuite/JoinSuite 的具体算子和执行场景须按各策略的验证记录核对。

[query_planner.hpp](../../modules/query/catalyst/include/lemo/catalyst/planning/query_planner.hpp)为永久模板，归 lemo_catalyst_plans。GenericStrategy 的 PhysicalPlan 仍约束为 TreeNode<PhysicalPlan> 家族，公开 apply(LogicalPlan) → 严格候选序列，保留 protected plan_later 抽象；不适用时返回空序列。QueryPlanner 公开 strategies/plan，保留 collect_placeholders/prune_plans 两个抽象覆盖点，接收正式 LogicalPlan，不调用 DuckDB 全局 Planner 或旧物理图策略。

[SparkPlan/PlanLater 与 SparkPlanner 公共路径](spark-plan.md#sparkstrategyplanlater-与-sparkplanner-公共路径)维护占位替换、逻辑链接、策略顺序和 `prune_filter_project`。[SparkPlanner](../../modules/query/execution/src/spark_planner.cpp) 先取实验扩展和额外策略，再接入 10 项默认策略，包含 [Aggregation](spark-plan.md#aggregation-strategy)、[JoinSelection](spark-plan.md#join-selection) 和 V2 批扫描。早期七项策略的装配检查及相邻合同报告保留在上述物理计划参考中，不能外推到全部现有策略。[NativeReadSession](../../modules/query/integration/src/native_read_session.cpp) 创建生产规划器，AQE 接入和验证范围见 [Spark AQE 参考](spark-aqe.md)。

## 候选和占位消费

plan 先取得策略序列，通过单次消费迭代器依次调用各策略。每个策略返回的严格序列按顺序遍历；直到消费到对应位置才调用后面的策略。候选进入 collect_placeholders，无占位时原样保留。有占位时按返回的 pair 序列执行源码 fold：每个 pair 创建一次递归 childPlans，放在候选的外层 flatMap 之外，然后对候选树 transformUp，只有物理对象指针身份等于 placeholder 时替换。

不能用 fast_equals、canonicalized、字符串或逻辑计划相等替代指针身份。占位既可以是根，也可以在多个普通 children 位置出现；collect 的重复 pair 不擅自去重，不自动遍历 innerChildren 中的逻辑树。实际覆盖点负责准确收集 PlanLater；通用框架没有再建一个不同的占位发现权威。

固定源码的 childPlans 是单次消费 Iterator。同一 child cursor 不会为每个上游候选重放；多个占位的多备选组合因而不是完整笛卡尔积。源码 TODO 提及后续计划空间搜索，不能据此自行补成另一套搜索算法，也不能将注释里的“当前主要返回一个计划”硬编码为只保留首候选。C++ 按实际方法保留可返回的候选及原消费顺序。

prune_plans 在占位展开迭代器上工作，框架不发明成本排序或默认裁剪规则。SparkPlanner 直接返回输入游标。最后必须 hasNext 检查首个保留候选是否可用；map 中的最终占位替换仍延迟到 next，不得用缓冲 producer 提前执行映射。没有计划时常开地抛出内部逻辑错误，不能改成会在 NDEBUG 下跳过求值的 C++ assert。策略/占位递归/裁剪中的异常原样传播，不因后面还有一个候选就吞掉当前失败，或转交旧 Planner/Single Task。

## Iterator 与 C++ 生命周期

[QueryPlanner::Plans](../../modules/query/catalyst/include/lemo/catalyst/planning/query_planner.hpp) 使用 [PlanningIterator](../../modules/query/catalyst/include/lemo/catalyst/util/iterator.hpp)。复制游标共享同一消费位置。`from_values` 的 `has_next` 不取值，`map` 在 `next` 时执行映射，`flat_map` 在检查可用性时可以推进外层游标以寻找下一个非空内层游标。树改写使用的[可重放 LazySequence](catalyst-trees.md)有不同的消费语义。

`QueryPlanner` 和游标状态都在规划堆上。`plan` 通过 `local_self` 取得规划器，展开候选的闭包将它保存为可追踪的引用。调用方在规划堆所属线程的访问帧内串行消费。跨帧保留游标时，可将 `state()` 导出为 Root，在新帧中借用该状态继续读取。不能将帧内借用直接带到下一帧。

[PlannerLifetime](../../modules/query/catalyst/tests/query_planner_test.cpp) 验证两种释放路径。`has_next` 确认耗尽后，游标解除对上游和闭包的引用，此时即使仍保留状态 Root，规划器也可被回收。若提前放弃游标，释放 Root 后也能回收不再可达的规划器。两条路径均通过显式收集检查对象寿命。

## 验证与剩余工作

[catalyst_query_planner](../../modules/query/catalyst/tests/query_planner_test.cpp)使用正式 LP 和 TreeNode 物理夹具，覆盖：策略/候选次序与延迟、hasNext 首项保留、map/占位构造及异常延迟至 next、不匹配空策略、裁剪/裁剪为空、策略与子计划失败、根/子占位替换、结构相等但身份不同的占位、重复占位、固定源码的非笛卡尔 child cursor 行为、虚拟递归 plan 覆盖，以及上述规划堆对象的存活与回收。普通 Iterator 的单次消费、拷贝共享和捕获释放另有直接断言。

测试物理夹具仅位于 tests，不是生产第二套 PP；未运行 Spark JVM suites、完整 PlannerSuite/JoinSuite、算子策略、实际 Native Task、Shuffle、PG 或恢复路径。[assembled_strategy_order](../../modules/query/execution/tests/spark_planner_test.cpp) 另行断言 10 项默认策略的顺序及扩展优先级。选出候选后还要经过[分布与排序准备](catalyst-physical-properties.md#native-property-checks)及相应 Task 的执行资格检查。

<a id="planning-patterns"></a>
## 正式规划模式：确定性前缀与左深 Join

[patterns.hpp](../../modules/query/catalyst/include/lemo/catalyst/planning/patterns.hpp) 与 [patterns.cpp](../../modules/query/catalyst/src/planning/patterns.cpp) 同属 lemo_catalyst_plans，直接消费正式 Project/Filter/Join/JoinHint/InnerLike。实际从同一固定归档核读 patterns.scala 的 NodeWithOnlyDeterministicProjectAndFilter、ExtractFiltersAndInnerJoins 全文及 JoinOptimizationSuite 的 extract filters and joins 场景；[OperationHelper/PhysicalOperation/ScanOperation](#operationhelperphysicaloperation-与-scanoperation)已接入；[PhysicalAggregation](#physicalaggregation)已有正式实现及限定策略消费者，完整生产接线见其当前边界；ExtractEquiJoinKeys 的当前合同与原生适配见下节。不能据本节称 patterns.scala 整文件已移植。

NodeWithOnlyDeterministicProjectAndFilter.unapply 返回从根开始、只跳过确定性 Project/Filter 后遇到的第一个节点。空 Project 的 forall 为真，Project 列按序短路判断；Filter 判断 condition。它不要求 throwable 为假，也不删除或重写原树。迭代循环对应源 tailrec，不穿过 SubqueryAlias、ResolvedHint、Join 或非确定性节点，属性读取错误直接传播。

ExtractFiltersAndInnerJoins.flatten_join 返回有序的 (原 LP 引用, InnerLike) 输入及条件列表。只向左展开无 Hint 的 Inner/Cross，右侧整树作为原输入保留。每次按源码传递实际 Inner/Cross 类型，不能把所有叶子统一标成根 Join 类型；Filter 只在直接孩子是无 Hint 的 InnerLike Join 时收集，再追加自身拆分的 And 条件。条件按底部到顶部、And 从左到右保留原引用、顺序和重复，不做 ExpressionSet 去重或确定性过滤。该描述的产生不授权消费者改变 volatile 求值位置。

unapply 的两个匹配分支严格区分：Filter 分支要求直接的 InnerLike Join；Join 分支按源代码接受所有无 Hint 的 Join，因此非 InnerLike 根返回以默认 Inner 标记的单个不透明原节点，而非展开外连接或直接返回无匹配。任何一侧 HintInfo 的 optional 已定义，即使 strategy 为空，也不同于 JoinHint.NONE。嵌套有 Hint/外连接/Project/连续 Filter 的边界作为原节点保留，不越界收集。返回的 Result 不包含候选选择、Join 重排、成本或 Gather 决策。

[planning_patterns_test.cpp](../../modules/query/catalyst/tests/planning_patterns_test.cpp) 通过 catalyst_planning_patterns 注册，迁移 JoinOptimizationSuite 的提取场景：普通、条件、上/下 Filter、左深与右侧子树、四种 Inner/Cross 组合；补充 HintInfo 存在但无策略、Outer/Semi/Anti/LeftSingle 不透明输入、重复条件顺序、非确定性条件、空 Project、短路及错误传播。确定性前缀测试按已核读源机制推导；未在固定 SQL 测试目录找到直接引用该 extractor 的专用测试，不冒称其上游 suite 已逐项迁移。没有运行 JoinOptimizationSuite 的 ReorderJoin/JoinReorderDP/EliminateCartesianProduct 规则或 JVM 测试；这些消费者与正式 SparkPlanner 接入仍未完成。


## ExtractEquiJoinKeys：等值键与剩余谓词

固定 patterns.scala 的 ExtractEquiJoinKeys、predicates.scala 的 PredicateHelper.canEvaluate/Equality 及 literals.scala 的 Literal.default 已核读；[patterns.hpp](../../modules/query/catalyst/include/lemo/catalyst/planning/patterns.hpp)和[实现](../../modules/query/catalyst/src/planning/patterns.cpp)移植键提取与两次谓词遍历，归 lemo_catalyst_plans。Equality 提取器归原 [binary_comparison.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/binary_comparison.hpp)及其表达式库实现，只匹配 EqualTo/EqualNullSafe，不包含任意 BinaryComparison；PredicateHelper.canEvaluate 在 [boolean_expressions.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/boolean_expressions.hpp)按 references.subsetOf(plan.outputSet) 判断，常量可在任一侧求值。C++ 用依赖模板参数表达 LogicalPlan 角色，避免表达式库反向 include/link 计划库；不另加 determinism/type/cost 策略。

提取器保持源条件顺序和原对象引用：先 splitConjunctivePredicates；EqualTo 任一侧 references 为空就不作为 join key，其余按可求值作用域确定正常/反向键；EqualNullSafe 不套用这个空引用排除，符合作用域时生成 Coalesce(left, defaultLeft)/Coalesce(right, defaultRight) 与 IsNull(left)/IsNull(right) 两对键，顺序固定。第二次独立遍历原谓词，将能覆盖 join key 的 Equality 与剩余谓词分别按原序 reduceOption(And)。返回的 conditionOnJoinKeys 是原等值谓词，otherCondition 不含这些原等值谓词，均不以新键表达式替代；重复谓词/键不去重。没有键返回 None，保留 JoinType、左右原 LP 与 JoinHint，不选择 Join 算法、引入 Exchange 或退回单 task。

source Literal.default 使用 Spark 的类型和值规则；本项目的类型/值由 DuckDB 拥有，因此键提取显式接收 DefaultLiteralFactory(keyExpression) 作为这一窄边界的适配，返回原生 Literal，并携带原 native type/递归 annotations。工厂必须像源 Literal.default 一样按类型稳定地选择默认值，不能按左右侧或 key 内容选择不同值。提取器不复制 Spark 的标量/集合/结构体默认值生成表。只有已匹配的 EqualNullSafe 才调用工厂，按定向后的左、右顺序调用；缺失工厂、空对象、类型/collation/annotations 不一致，或可有非 NULL 值的类型收到 NULL 默认值时明确报错，工厂异常传播，不吞成“无键”或 Gather。通用提取器允许源 NullType 的 NULL 默认描述。

[JoinSelection源策略](spark-plan.md#join-selection)已有真实提取器消费者。[原生默认值工厂](../../modules/query/native_planning/src/catalyst_binding/catalyst_set_operations.cpp)要求键已解析、没有类型别名或附加类型注释，并满足原生 Join 哈希类型检查。VARCHAR 取空串，BLOB 取零长度字节串，UUID 取全零值，其他合格类型由 DuckDB 按原类型构造零值。工厂再次检查结果非 NULL 且类型和排序规则一致。实际数据中的零或空串与 NULL 由配对的 IsNull 键区分。

固定 InnerJoinSuite 的 extractJoinParts/NULL-safe 主题及 OuterJoinSuite、SingleJoinSuite 的提取消费入口已核读；没有找到本次检索范围内专门的 ExtractEquiJoinKeys 独立 suite，结构/错误反例直接按固定实现推导。[catalyst_equi_join_keys](../../modules/query/catalyst/tests/equi_join_keys_test.cpp)覆盖正反方向、常量与跨作用域排除、重复键、剩余条件原序、NULL-safe 双键/默认调用顺序与空引用差异、工厂错误、NullType 描述、各 JoinType/Hint 保留、不同键类型不自行制造 Single 以及 Equality 形状。

[catalyst_equi_join_native](../../modules/engine/duckdb/tests/equi_join_native_test.cpp)把真实提取器产生的 Coalesce/IsNull 键经永久表达式编译器交 DuckDB 执行，使用固定 native Literal 工厂夹具；50 对 INTEGER/VARCHAR/DOUBLE 输入与 DuckDB SQL IS NOT DISTINCT FROM 对照，包含 NULL、0/空串默认值碰撞、正负零、NaN 和 Infinity。它只验证这些类型域的原生键表达式语义，不执行分布式 Join/Shuffle、默认值服务、PG SQL 或上游 JVM suites，不扩大为全类型/全方言/真实 Join 行结果证明。

规划图迁移分支已适配原equi_join_native注册夹具：真实Join/表达式经NodeFactory，DefaultLiteralFactory显式捕获资格化native sentinel，实际NULL-safe双键仍交同一DuckDB compiler。原4处check与全部字符串预期保持，50对INTEGER/VARCHAR/DOUBLE含NULL/default碰撞、NaN/零/Infinity的独立SQL对照不变；未新增类型或分布式Join能力。复现入口见[原注册夹具](../../modules/engine/duckdb/tests/equi_join_native_test.cpp)；未执行新增独立审查，所述局部场景不构成完整生产链、数据布局或跨机恢复的验收。



## JoinSelectionHelper 与构建侧选择

固定 optimizer/joins.scala 的 BuildSide、JoinSelectionHelper 全文、JoinSelectionHelperSuite 全文，以及 SQLConf 的广播阈值、SHJ 因子、preferSortMergeJoin、shuffle 分区数和 NULL-aware anti 开关已核读；对应 [join_selection_helper.hpp](../../modules/query/catalyst/include/lemo/catalyst/optimizer/join_selection_helper.hpp)及 [实现](../../modules/query/catalyst/src/optimizer/join_selection_helper.cpp)，归既有 lemo_catalyst_optimizer，单向依赖永久 plans。BuildLeft/BuildRight 以封闭 C++ 值类型表达无载荷 case object，不新建运行状态。

helper 按源职责保留：getBroadcastBuildSide 和 getShuffleHashJoinBuildSide 分别计算左右候选，再以 JoinType 的合法构建侧约束选边；两侧均可选才比较 stats.sizeInBytes，较小者优先，相等选右。Hint-only 不测自动大小，自动路径不把普通 BROADCAST/SHUFFLE_HASH 当内部强制 hint；PREFER_SHUFFLE_HASH、NO_BROADCAST_HASH、NO_BROADCAST_AND_REPLICATION、SHUFFLE_MERGE、复制嵌套循环等身份与源组合逻辑分别保留。FullOuter 不可广播 hash 构建，但可双侧 shuffled hash；Cross 属于 InnerLike 的构建规则，却不因此属于 canPruneLeft/Right 的 Inner 分支。嵌套循环特殊选边保留“不广播复制左侧或 LeftSingle 优先选右，其次右侧排除选左”的源优先级，不能把冲突 hint 另立成统一仲裁策略。

JoinSelectionOptions 是显式查询配置快照：默认 10 MiB 自动广播阈值、200 个 shuffle 分区、SHJ 因子 3、preferSortMergeJoin=true、optimizeNullAwareAntiJoin=true；统计访问沿已有 StatisticsOptions。仅 stats.isRuntime 才使用可选 adaptive 广播阈值，缺失则回退静态阈值；普通广播要求大小非负且不超过阈值。局部 hash map 的小于阈值判断与 muchSmaller 的小于等于因子边界不同。sizeInBytes 与因子乘法保持 BigInt；source Long 阈值乘 Int 分区数的环绕用无符号模运算与显式有符号还原实现，不引入 C++ signed overflow 或擅自扩大比较域。测试强制 SHJ 同时需要 testing=true 和字符串精确等于 true，不新增生产 CLI。

[原生读规划配置](../../modules/query/integration/src/native_read_planning.cpp)将查询分区数写入 Join 选型、叶节点默认并行度和物理准备选项。上述 200 是选项默认值。创建 [NativeReadSession](../../modules/query/integration/src/native_read_session.cpp) 时，若查询 SQLConf 含有初始或自适应广播阈值，则分别覆盖对应的 Join 选项。显式 Shuffle 分区数或 AQE 初始分区数在这里更新物理准备的 requirements，不能据此推定 Join 选项中的分区数也被改写。

hashJoinSupported 的原 UnsafeRowUtils.isBinaryStable 由显式 HashKeySupport(key) 后端事实替代，须证明所用 DuckDB hash、等值和 collation 的一致性；未证明时不复制 Spark 的 UnsafeRow 字节稳定限制，也不假定所有 DuckDB 类型可哈希。没有提供能力工厂而实际需要检查键时明确抛错，提供者异常传播；空键 forall 仍为真。原 warning/debug 日志尚未接线。canPlanAsBroadcastHashJoin 保留原先提取等值键、计算 hash support/noShufflePlannedBefore、再检查 hinted/automatic broadcast 的分支；它是原 helper 的粗粒度谓词，并非最终物理 hash 合法性校验，不能把 hashSupport=false 改写成一律 false 来“修正”源码，也不能仅因它返回 true 就跳过实际 JoinSelection/后端合法性检查。

相应 [ExtractSingleColumnNullAwareAntiJoin](../../modules/query/catalyst/include/lemo/catalyst/planning/patterns.hpp)及 [模式实现](../../modules/query/catalyst/src/planning/patterns.cpp)已按 patterns.scala 全文核读接入：只匹配 LeftAnti 的 Or(EqualTo(l,r), IsNull(EqualTo(...))) 固定形状，开启独立优化开关且两等值表达式 semanticEquals 后才按引用作用域定向，返回单列左右键；不新增 OR 对调、多列或未绑定事实假设。它只需 PredicateHelper 的已用方法，未引入 plans 到 optimizer 的反向库依赖。canPlanAsBroadcastHashJoin 在普通等值提取不匹配时消费该单列模式。实际 NULL-aware anti join 运行与 build-side NULL 行处理仍未实现。

[catalyst_join_selection_helper](../../modules/query/catalyst/tests/join_selection_helper_test.cpp)移植源 suite 的 Hint-only/自动广播/较小侧主题，追加完整 JoinType 构建与裁剪矩阵、排除 hint 和 LeftSingle 优先级、静态/运行阈值、大小/因子边界、Long 环绕与超 64 位 BigInt、统计错误与 Hint-only 短路、测试强制开关、等值/NULL-aware 模式消费及缺失能力错误。NULL-aware 的语义相等使用显式原生绑定事实夹具，不把未绑定 EqualTo 当已获确定性证明；后端支持回调也是受控事实夹具，不证明具体 DuckDB 类型全集。没有创建 Join 物理节点、插入 Exchange/Gather、派发 Task 或执行真实 Join。[JoinSelection 选型消费者](spark-plan.md#join-selection)已使用[原生规划后端](../../modules/query/integration/src/native_read_planner_backend.cpp)。它为 NULL-safe 等值键提供默认字面量。`orderable_keys` 逐键检查 Hash 资格，再绑定和编译升序描述。仅能排序的键不足以通过这条 SMJ 路径。实际执行范围见[原生 Join 编译](spark-plan.md#native-shuffled-join)。上述夹具没有运行上游 JVM suite。


## OperationHelper、PhysicalOperation 与 ScanOperation

[operation_patterns.hpp](../../modules/query/catalyst/include/lemo/catalyst/planning/operation_patterns.hpp)及[实现](../../modules/query/catalyst/src/planning/operation_patterns.cpp)保留固定 Spark 4.0.1 patterns.scala 的 OperationHelper/PhysicalOperation/ScanOperation 完整收集与分割机制。已核读这三个定义、AliasHelper.replaceAlias 与完整 PhysicalOperationSuite；Scan 场景按实际源码分支推导，不把它写成执行过上游独立 Scan suite。

这组三个定义归现有 lemo_catalyst_optimizer，因为直接使用真实 [CollapseProject.canCollapseExpressions](catalyst-rules.md#collapseproject)；其余独立 patterns.hpp/.cpp 保留在 lemo_catalyst_plans，不引入 plans→optimizer 的反向依赖。Scala object 调用适配为携带查询级 CollapseProjectOptions 快照的 C++ 实例；原生事实沿该快照提供，没有另设内联策略或第二个 LP。PredicateHelper 已继承 AliasHelper，C++ OperationHelper 只继承前者，保持单一 helper 基类。

collectProjectsAndFilters 从孩子向上收集，保留 optional fields、底部在前的 filters、child 和 AliasMap。Project 先用下层 aliases 检查可内联，再 replaceAliasButKeepName，并从替换后的字段重新建立 aliasMap；不拼接已不可见的历史 alias。Filter 先要求已收集的全部字段 deterministic，再用完整 condition 检查重复昂贵引用；即使 filter 不引用那个非确定性投影字段，也不能越过该 Project。ResolvedHint 直接递归孩子。

任一 guard 失败时，都返回 None fields/空 filters/**当前整个 plan**/空 aliases，丢弃已收集的下层状态；不是返回当前 plan.child，也不是只保留失败以下的 filters。提取器对任何非空有效计划都返回 Some；fields 缺失时才惰性读取返回 child.output，空字段列表 Some(Nil) 与缺失字段不同。收集过程不修改原计划，不添加 Gather、Exchange、Task 或物化。

PhysicalOperation 要求当前 Filter 与已有最上层 Filter 可组合（两者 deterministic，或尚无 Filter）；收集多个 Filter 后仍校验全部 deterministic，然后按底部到顶部拆分 AND，保留重复。ScanOperation 只放宽“多个 Filter 是否可组合”这第二层限制，不放宽 Project/重复计算门禁：底层 Filter deterministic 时只下推最大连续确定性前缀；底层非确定性时只选最底一条。选中的条件拆 AND，留上的其余条件保持完整及原顺序，后续确定性条件也不能越过此前非确定性边界。

Filter 别名替换消费新增的 [AliasHelper.replace_alias](../../modules/query/catalyst/include/lemo/catalyst/expressions/alias_helper.hpp)：transformUp 将 Attribute 换成定义 Alias，再统一 trimAliases；替代定义不再递归展开，避免 ExprId 自引用循环。它区别于 Project 的保名替换，保留原 helper 对 struct metadata Alias 的完整子树保护。

[operation_patterns_test.cpp](../../modules/engine/duckdb/tests/operation_patterns_test.cpp)覆盖 PhysicalOperationSuite 的七种组合、当前节点精确屏障、确定/非确定 Filter 链、Scan 留上完整 AND/下推拆分顺序、别名重建/输出身份、Hint、昂贵引用与 alwaysInline、非 Project/Filter 边界；确定性原生两段与提取后 Filter→Project 在 Boolean/NULL 输入上逐值对照。非确定性夹具只提供属性事实；没有运行 Spark rand 自连接回归、真实扫描下推或完整 Task，返回描述不代表数据源消费/列裁剪和生产 SparkStrategies 已接通。

<a id="physicalaggregation"></a>
原operation_patterns注册夹具已迁移NodeFactory及owner frame：PhysicalOperation/ScanOperation、非确定性表达式和逻辑节点均为真实受管对象；原24处check与全部字符串预期保持，包含精确barrier身份、内联配置及Boolean/NULL两段原生对照。未改产品抽取机制。覆盖入口为 [operation_patterns](../../modules/engine/duckdb/tests/operation_patterns_test.cpp)，保留 barrier 身份、内联及 Boolean/NULL 场景；未执行新增独立审查，不证明完整扫描或默认策略族。

## PhysicalAggregation

[patterns.hpp](../../modules/query/catalyst/include/lemo/catalyst/planning/patterns.hpp) 中的 PhysicalAggregation 属于 lemo_catalyst_plans，实际核读固定 Spark 4.0.1 `planning/patterns.scala::PhysicalAggregation` 全文和 `util/PhysicalAggregationSuite.scala` 全文。它只匹配正式 Aggregate；沿 resultExpressions 收集 AggregateExpression，通过 [EquivalentExpressions](catalyst-expressions.md#equivalent-expressions) 归并确定性的语义重复项，保留首次代表；非确定聚合出现次数及各自结果身份保留。DISTINCT/FILTER/mode 等仍由 AggregateExpression 的规范化身份区分。

分组已命名表达式原样保留，其余按表达式描述建立 Alias；源 `toMap` 使用结构键、重复键最后值胜出，输出分组序列仍保留所有项。结果按 transformDown 重写：聚合变为代表的 resultAttribute，非 foldable 分组表达式通过 semanticEquals 找到对应输出属性。foldable 表达式及常量参数不能因为分组中有常量而被属性替换。原输入树不变，保留输出 Alias 的 ExprId、输入 child 和输出顺序。

[catalyst_physical_aggregation](../../modules/query/catalyst/tests/physical_aggregation_test.cpp) 对照 SPARK-35014 的 foldable 参数约束（使用现有 Boolean 节点，未实现 Round/Count 内核），并验证重复/非确定聚合、DISTINCT/FILTER、复杂分组命名、外观不同的语义相同属性、重复结构分组最后值、空全局分组及非 Aggregate 拒绝。聚合函数 fixture 只描述元信息，不执行聚合。该单独suite的元信息fixture不代表计算验证；提取器已由真实[Aggregation策略](spark-plan.md#aggregation-strategy)及[AggUtils批处理分阶段编排](spark-plan.md#agg-utils-batch)消费，限定原生聚合族与阶段交接已有独立验证。实际可用的聚合函数及分阶段执行条件见[聚合 RDD](rdd-core.md#native-aggregate-rdd)，默认安装策略本身不能证明每个候选都可执行。
