# Catalyst 分布、分区与 ShuffleSpec

本页拥有永久物理属性类的实现合同和验证范围。长期职责归[框架设计](../design/planning/spark-framework.md)，完整固定类/测试/现有结构对照归[移植清单](spark-porting.md#distribution)，阶段归[迁移计划](../development/roadmap.md#spark-framework-migration)。当前 C++ Spark 规划链在物理准备中使用这些类，RDD 降低后的 Stage/Task 端口继续使用各自的执行合同。

## 来源与实现边界

唯一底稿为 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，实际核读 partitioning.scala 的批处理 Distribution/Partitioning、HashLike/Hash/Coalesced/Range/Collection/Broadcast 和 Single/Range/Hash/Coalesced/Collection ShuffleSpec，broadcastMode.scala、DistributionSuite 的满足关系及 ShuffleSpecSuite 的兼容/创建场景。SQLConf 已核读两项独立默认值：requireAllClusterKeysForDistribution=false、requireAllClusterKeysForCoPartition=true。

[partitioning.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/physical/partitioning.hpp)及[实现](../../modules/query/catalyst/src/plans/physical/partitioning.cpp)归 lemo_catalyst_plans，使用永久 Expression、ExprId、SortOrder 和原生 LogicalType，不依赖旧 planner、executor 或角色。当前实现五种批处理 Distribution，Unknown/RoundRobin/Single、Hash/CoalescedHash/Range/Collection/Broadcast Partitioning，以及 Single/Range/Hash/CoalescedHash/Collection ShuffleSpec。Hash/Range/Collection 是真实 Expression 子类，进入普通复制、遍历、规范化和引用机制。

本范围是属性与证明机制：不创建 Task、Exchange 或实际分区，也不生成行、hash 或广播索引。Hash 路由与计划描述的关系见[原生物理准备](#native-property-checks)。BroadcastMode 的规划身份/规范化已有 Identity 及[HashedRelation 模式](spark-plan.md#broadcast-hash-join)，后者由真实 BroadcastHashJoinExec.required_child_distribution 消费；原 Array/Iterator[InternalRow] 的 transform 尚未适配，仍需完整 DuckDB Task/backend 承接。[V2 扫描报告](spark-plan.md#v2-扫描报告的分区与排序)与实际 KeyGrouped 分布保证分别核对，流状态分区不在本页范围内。普通 [EnsureRequirements](spark-plan.md#ensure-requirements) 在[物理准备](../../modules/query/execution/src/native_preparations.cpp)中消费这些属性。可执行的分发、广播数据和读取布局见[物理计划参考](spark-plan.md)及[执行计划协议](protocols/execution-plan.md)。

## 要求与输出保证

Distribution.required_num_partitions 和 create_partitioning 分开。Unspecified 不提供默认分区；AllTuples 仅可创建 Single；Clustered 要求非空 keys，并独立保留全键标志和可选分区数；Ordered 要求非空 SortOrder；Broadcast 固定分区数 1 且保留 mode。查询参数显式捕获为不可变字段或 ShuffleSpecOptions，不另立全局配置。

Partitioning.satisfies 是不可覆盖的入口，先检查 requiredNumPartitions，再调用 satisfies0。Unknown(-1) 保持未知；Unknown/RoundRobin 仅走源默认要求，无隐式 Single 解释。Single 满足非广播要求，但不能绕过分区数检查。BroadcastPartitioning 仅满足 Unspecified 或相等 mode 的 BroadcastDistribution，即使分区数为 1，也不自动满足 AllTuples/Clustered。

HashLike 对 Clustered：全键模式要求语义键序列长度、顺序都匹配；否则每个分区键必须在 clustering 中存在。Hash(numPartitions=1) 不自动满足 Ordered，保留源未放宽的边界。CoalescedHash 保留原 HashPartitioning 与 reducer 边界，新数量取边界条数；改写表达式时更新 from 的 keys，同时保留原桶数与新边界。元数据对象不自行验证实际物化清单或安装 AQE 修订。

Range 对 Ordered 比较双方最短长度的完整 SortOrder 前缀，允许两侧任一侧更长；方向、NULL 顺序及结构字段参与比较。它不是 outputOrdering 的普通单向前缀满足。对 Clustered 使用排序键 child 的同一键匹配合同。原生排序能力及实际 Range 边界是另外的执行证据，不能由描述匹配推出。

PartitioningCollection 要求集合非空且各候选的分区数相同；satisfies 使用任一候选。普通 Expression children 只包含表达式型分区；C++ 复制按原字段位置替换这些成员，保留 Unknown/RoundRobin/Single/Broadcast 等非表达式候选。创建 spec 时只纳入满足给定要求的候选，不把候选全部视为同一保证。

## 跨孩子 Shuffle 兼容

ShuffleSpec 的 num_partitions、is_compatible_with、can_create_partitioning、create_partitioning 各自独立。满足单侧分布不等于两个孩子可共分区，也不把兼容关系替换成 C++ 对象相等或 hash 相等。

HashShuffleSpec 惰性建立 canonical clustering key 到全部位置的映射，每个 hash key 获得位置集合；重复 clustering 表达式不能被丢弃。兼容另一 Hash spec 时，依次检查 clustering 数量、分区数、hash key 数量，以及每对 key 位置集合有交集。左右 ExprId 可以不同，必须通过各自 clustering 的位置关系比较，不能直接比较左右键对象。缓存只在全部成功后发布；规划图迁移分支通过单owner访问及受管可选KeyPositionFacts保存不可变结果、失败时保空以供重试，外部并发调用只通过显式Root派发。主分支在全图合入前仍保原call_once版本。

HashShuffleSpec.can_create_partitioning 默认要求 hash key 序列与全部 clustering 键精确匹配。createPartitioning 本身按每个位置集合的第一个位置提取新 clustering 的键，保留 hash key 顺序与重复，并沿原分区数创建描述；调用时不会重新检查 can_create_partitioning。空位置/越界明确失败，不回退 Gather。

Single spec 的 canCreate=false，但显式 create 仍返回 Single。Range spec 不证明与另一 Range（包括自身同参数描述）共分区，因为采样边界独立；它只处理单分区或 spec 集合对应的来源分支。CoalescedHash spec 必须有相同 reducer 边界且原 spec 兼容，canCreate=false。

ShuffleSpecCollection.isCompatible 使用 exists，canCreate 使用 forall；空集合因而分别为 false/true，但 numPartitions 和 create 均报错。numPartitions 只读首成员；create 另外检查所有成员分区数相同，然后使用首 spec。不能把这两步或 canCreate 与 create 合并成简化策略。

## Unevaluable 与后端差异

[unevaluable.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/unevaluable.hpp)按固定 Expression.scala 引入 FoldableUnevaluable/Unevaluable 层次，分别保留 foldable=true 和 final false。SortOrder 及表达式型 Partitioning 使用 Unevaluable。表达式 API 不提供 C++ 行 eval 或 JVM codegen，不能通过该 trait 获得值计算；实际原生编译入口仅接受已接入的具体描述。

BroadcastMode 的 C++ 比较按动态类型与字段比较，Identity 规范化为共享不可变对象；没有将“同一个 pointer”当作唯一语义等价条件。Expression 型 Partitioning 的身份仍按永久树结构；非表达式分区采用源 case-class 的类型/字段值语义。ShuffleSpecOptions 是查询配置快照；createShuffleSpec 增加该显式参数只是 SQLConf 的 C++ 交接，不改默认策略。`HashPartitioning::create_shuffle_spec` 在当前规划堆上克隆分区描述，通过 NodeFactory 创建 HashShuffleSpec，并保留对应的 ClusteredDistribution 及选项。

<a id="native-property-checks"></a>
### 原生物理准备如何使用这些属性

[读会话](../../modules/query/integration/src/native_read_session.cpp)分别设置分布和共同分区选项。[SQLConf](../../modules/query/sql_configuration/src/internal/sql_conf_module.cpp) 中两个全键开关的默认值不同。

| 配置 | 默认值 | 判断对象 |
|---|---|---|
| `spark.sql.requireAllClusterKeysForDistribution` | false | 单个孩子的分区键能否满足 ClusteredDistribution。开启时要求全键按序匹配 |
| `spark.sql.requireAllClusterKeysForCoPartition` | true | HashShuffleSpec 能否作为创建其他孩子分区的模板。关闭可放宽全键要求，仍须检查实际兼容性 |

例如，分布要求为 `(a, b)` 且分区数符合要求时，`Hash(a)` 在默认配置下可以满足单侧 ClusteredDistribution，但默认不能作为创建另一侧分区的模板。

[EnsureRequirements](../../modules/query/execution/src/exchange/ensure_requirements.cpp) 先逐个检查孩子的分布，再按需比较多个孩子的 ShuffleSpec，最后检查输出顺序并补局部 Sort。关闭 `reuse_hash_partitioning` 时，如果要求为 ClusteredDistribution、分区数大于 1、已有属性为 HashPartitioning 或集合中含有该类型，且孩子并非显式 ShuffleExchangeExec，规则会重新插入 Shuffle。[hash_reuse_configuration](../../modules/query/execution/tests/ensure_requirements_test.cpp) 同时检查关闭复用后仍满足要求、重复应用不叠加显式 Exchange，以及 SinglePartition 保留。

[物理树要求校验](spark-plan.md#validaterequirements物理要求的实际校验)只能检查计划属性。`HashPartitioning::partition_id_expression` 仍拒绝直接求值。[NativeHashShuffleBinding::prepare](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp) 另行提取输入列位置、ExprId 和原生 Hash 合同。实际路由仍须保证算法、版本、比较域、排序规则、NULL/NaN、范围边界身份及桶映射一致。

## 验证

[catalyst_partitioning](../../modules/query/catalyst/tests/partitioning_test.cpp)按固定 DistributionSuite/ShuffleSpecSuite 的批处理场景覆盖：未知/单分区/广播差异，必需分区数先行，默认工厂和非法空键，全键/子集/顺序匹配，Range 双向前缀及 NULL/方向，coalesced 的原/新数量与 key 改写，混合集合遍历/复制/过滤候选，Hash 重复键位置与跨输入不兼容反例，查询选项、工厂位置重建、不同 reducer 边界、单分区/Range/spec 集合/空集合的独立方法合同，以及首次并发读取 keyPositions。

规划图迁移分支已适配原catalyst_partitioning注册夹具：真实Distribution/Partitioning/ShuffleSpec与自定义Mode经NodeFactory/Member，原45处check、18处rejects及全部字符串预期保持。原4线程各100次keyPositions首次并发读取通过同一Root向owner派发，只有bool离开owner；不声称并行规划。未改属性满足或Shuffle兼容机制。复现入口见[原注册夹具](../../modules/query/catalyst/tests/partitioning_test.cpp)；未执行新增独立审查，所述局部场景不构成完整生产链、数据布局或跨机恢复的验收。

测试不执行数据路由、Murmur3、原生 hash/Range 采样、广播变换、真实 Shuffle/EnsureRequirements、Task 或 PG SQL。Spark JVM suites 未运行；C++ 源码/单元合同不代替整个物理框架或 AQE 已完成。原生排序的既有独立证据归[表达式模块](catalyst-expressions.md#排序描述与满足关系)。

[Repartition 家族](catalyst-logical-plan.md#repartition-家族与-haspartitionexpressions)消费分区描述。[物理策略](spark-plan.md#union-repartition)、[必要分布与排序准备](spark-plan.md#ensure-requirements)以及原生 Task 的布局校验各有独立的准入条件和验证范围。
