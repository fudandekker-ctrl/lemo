# 物化输入上的物理计划修订

本文维护物化输入上的候选生成、读取映射、合法性及激活交接；触发、Attempt/generation、输出选择与恢复权威仍归[master 设计](../master.md)。共同物理模型见[物理计划](../physical-plan.md)，编译与展开见[编译合同](compilation.md)，实际编码归[执行计划协议](../../reference/protocols/execution-plan.md)。

<a id="7-运行时物理读取修订"></a>
## 运行时物理读取修订

## 可组合的计算身份与 Shuffle 读取修订

状态：通用机制已实现；本机聚焦、AQE on 原始99条及三机 Q60 四组对照已完成。本节扩展既有执行区域和单输入读取修订，不增加优化器、调度或恢复权威。

- 计算身份由 native bridge 独立分析，Exchange 复用消费分析结果。按固定来源袋、原生表达式、输入端口/列位置、节点语义和输出映射自底向上规范化；使用固定 DuckDB 的表达式 Equals 比较规范化输入引用，不以 SQL、表名、payload 摘要或统计证明等价。Join 类型、全部条件（含残余/NULL 比较）及输出映射参与身份；未知、易变、副作用或求值边界不共享。完整值比较避免摘要碰撞授权。
- Shuffle 读取以输入端口、Exchange、分支读取域和原始桶区间描述，计算变体与 Task 编号不充当分布证明。同一计算的协同分区输入必须共用区间，完整广播输入不参与桶合并；Union 分支独立形成组。Stage 后接输出 Exchange 不影响读取资格，原输出 Hash 规则和桶数保持不变。
- 读取合同从组合后的真实计算与输入图统一推导、保存并严格校验；不因窄链/Union 变换清除优化资格。未知算子、缺失分区证明、局部 Top-N/Range 等计算给出明确跳过原因。关闭 AQE/coalesce 仍保留合法原始桶和执行路径。
- 独立组按各自完整选中物化逐次修订，兼容组一起修订。每次候选仍经现有纯选择器和 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划与未启动域，再沿现有安装流程生效；不改已运行 Task。输出 Exchange 的生产 Task 减少后，所有未启动消费者引用按真实剩余生产 Task 重映射并去重，原桶身份不变。无法保持 Narrow 消费域时保守拒绝。

固定依据：Spark v4.0.1 QueryPlan.doCanonicalize/sameResult、ReuseExchangeAndSubquery、CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads、AQEShuffleReadExec.partitionSpecs；测试依据为 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用及 AdaptiveQueryExecSuite 的合并读取/复用/开关断言。DuckDB v2.0.0 BoundColumnRefExpression/Expression::Equals、ExpressionIterator 和 LogicalComparisonJoin 提供固定绑定及表达式比较。采用计算规范化、输入兼容组及读取安排独立于输出 Exchange；保留本项目 C++ master、文件 Shuffle 与逐候选核验，不迁移 JVM 或完整 Catalyst 规则系统。上游测试仅阅读，不执行。

改动归属：native_planning 的计算身份与复用；公共 plan 的分支读取合同/编码/校验；master planning 的按统计合并和输出引用重映射；Coordinator 的独立组激活与诊断。Worker Task 计算和输出协议不扩展。验证覆盖独立与协同输入、重复/NULL/空桶、变体/输出 Exchange、开关组合、损坏/陈旧证明、真实 Worker 结果与安装围栏；最后用三机原始 Q60 比较优化命中和性能，不按其编号选择任何路径。

## 物化输入上的物理 Join 修订

正常查询编译产物保留冻结的物理计划、原生区域模板和物理节点到 Stage 的关联。master 在依赖物化且消费者从未启动时，复用现有逐块/逐桶行数与存储字节、选中 Attempt 和 generation。没有新增数据扫描、列统计采集或独立输出权威。原生区域只使用本次固定绑定；保留物理规格及已安装的物理选择不代表完整 Spark 逻辑重优化。

物化报告属于整个 Stage。等值 Join 重规划入口先核验完整报告，再将每侧原生输入端口绑定到一个只读物化输入 `MaterializedJoinInput`。该输入引用既有选中 Attempt 和 generation，并按 `(Stage, output port)` 提供 Exchange map/桶域与实际字节统计。广播选择、复制预算、热点拆分和候选读取共用同一绑定。同一 Task 的其他输出仍受完整报告校验。绑定只在候选生成期间使用，输出选中和失效继续归 OutputTracker；候选接纳沿既有 generation/Attempt 围栏。

固定 Spark v4.0.1 的 `AQEShuffleReadExec.shuffleRDD` 从指定 `ShuffleQueryStageExec.shuffle` 取得分区读取，`OptimizeSkewedJoin.tryOptimizeJoinChildren` 分别使用左右 `mapStats.shuffleId` 和该 Shuffle 的桶字节。已读 `AdaptiveQueryExecSuite` 的运行时广播转换与 Exchange reuse 测试；沿用逐 Exchange 的统计与读取域，本项目用 `(Stage, output port)` 对应该身份，适配一个 Stage 原子发布多个输出的布局。未迁入 JVM Shuffle，也未运行上游测试。

Spark v4.0.1 的 [AdaptiveSparkPlanExec.reOptimize](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L746-L757) 根据物化统计重新调用同一 Planner，其中 [JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala#L217) 同时负责选择并构造 Join。Lemo 初始规划和有界 AQE 共用 `select_equi_join` 和 `make_broadcast_join`。初始选择使用计划估计，AQE 提供实际 Exchange 输出存储字节和运行时阈值。

物化输入的接口参考 Spark v4.0.1 [QueryStageExec.computeStats](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L70-L91) 和 [LogicalQueryStage](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/LogicalQueryStage.scala#L35-L73)。Lemo 在现有等值 Join 前沿把物化输出交给物理重规划，绑定粒度适配一 Stage 多 Exchange 输出。

初始物理准备与 AQE 广播修订共用 `derive_prepared_output_properties` 检查分布和排序要求，再推导节点输出。初始准备可插入 Exchange 或排序；已物化路径先按原生端口绑定核对候选 Task 的真实读取。每个 build 读必须覆盖选定 Exchange 的所有 map 和桶，probe 则由每个 Task 独占一个 map 的全部桶，全部 Task 无重叠地覆盖 probe 域。由此只授予 build 复制属性，probe 保守声明未知分布和无排序保证，AQE 上下文无需持有初始 PreparedPhysicalPlan。候选图及其安装继续沿既有校验。[Spark EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala#L56-L65) 从子节点属性核验需求，[AQEShuffleReadExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEShuffleReadExec.scala#L50) 从实际读取规格推导分布。Lemo 当前保守处理 probe，未采用 Spark 某些一 map 读取可恢复分布的规则。

在等值 Hash Join 前沿，运行时先尝试动态广播，再尝试热点拆分；没有合格 Join 修订时仍可采用兼容的读取合并。各规则可独立配置，总开关关闭时使用合法初始计划。动态广播从 HashPartitionedJoin 的冻结规格构造 BroadcastJoin，按既有物理输入要求核验完整复制 build 和无 Hash/顺序保证的 probe，再使用同一原生编码接口替换冻结连续执行区域的 Join 叶节点。probe 按所选输出的生产 map 块读取、build 读取该 Exchange 的完整当前物化；只在减少消费者数且复制预算成立时选择。显式 Shuffle 策略禁止动态广播，初始自动广播关闭不等于关闭运行时规则。现有候选使用 1MiB 存储大小阈值和 256MiB 复制字节上限；这些是保守选择启发式，不能把 Parquet 存储大小当作解码或 Hash 表内存，Worker 原有资源限制仍有效。

热点拆分只准入可重新编码并证明的普通单等值键 Inner Hash Join；按每侧 `max(64MiB, median×5)` 识别热点，拆分目标不小于 64MiB，按完整生产块形成子集。单个巨块不能进一步切开，无法缩减则跳过；双侧子集形成完整 Cartesian 配对，复制字节和任务数量有界。Native HashJoin 计算资格不变，新增分区配对读取资格须在 Worker 从实际 LP 重证普通 Inner，不能用标志把 Outer 或未知计算放行。NULL、重复键及行重数服从原 Join 语义。

物理候选先校验两侧完整物化。各侧直接从选定输出端口的桶统计提取中位数样本，桶字节严格超过该侧阈值才算热点。只有存在热点的侧才遍历物化块建立大小索引，索引只收录热点桶的实体块。复制预算按原始桶统计计算，包括未拆分的另一侧。无热点时仍核对读取域和容量，保留原有回退原因。

当前物理前沿为一个 Hash Join 及可证明的独占逐行窄链；变体、共享同一生产者的双输入、复合/特殊键、私有状态载体或无法证明的融合计算保守跳过。连续执行区域仅允许根 Join 接独占逐行链；其余区域保守跳过，不为 AQE 改变执行边界。实际安装保持原 Stage 依赖与输出 Exchange；Hash writer 继续按原键/桶数写出，宽消费者重绑完整的新生产 Task 集合，独占 RowLocal 窄链同步改写任务域。聚合或其他跨分区消费者不能冒充逐行链。候选超出计划编解码容量时回退原计划，合同损坏仍报错。广播合法侧由当前 Spark 物理策略和原生计算资格共同约束。此范围不移除已完成 Shuffle、不新增 Stage、不重选已启动工作，也不声称任意物理区域重规划。

纯非等值配对拆分仅保留内部候选。[物理候选入口](../../../modules/query/adaptive/native/src/physical_candidates.cpp)识别已声明配对端口的区域后，直接按固定物化的块统计构造候选，不进入等值 Hash Join 的广播或热点选择。缺少有效统计或其他资格时保留原配对。生产读取计划设置 Shuffle 读取策略，协调器要求重规划区域为空，无法安装此候选，见[入口退役依据](../../reference/query-parameters.md#pair-retirement)。

每个候选安装前由同一物理程序根据当前有效物化重新生成，核对当前图、输入身份、generation、计算和完整读取域；选中物理规格只取自重算结果。DAG 先核对所有修改 Stage 从未尝试并准备任务集合，输出管理仍拒绝曾选中输出的 Stage，只有声明的消费者计算可在独立 codec 快照证明下替换。沿既有串行安装和失败清理契约，不增加跨对象回滚或 master 重启接续保证。旧 scope9、图格式18、Task27及读取种类5..8保持退役，不能用作新规则的兼容入口。

[物理候选重绑](../../../modules/query/adaptive/native/src/physical_candidates.cpp)用于广播、热点 Join 和笛卡尔积拆分。每个修订 Stage 首次遇到完整共享读取时，统计一次存活任务数与最小 Task ID，供所有宽消费者复用。原读取只覆盖部分 Map 或修订后没有任务时，放弃该共享读取候选。

对显式块，广播修订和沿窄依赖传播的修订直接使用当前生产 Stage 的全部新任务，按任务存储顺序展开。每个消费者端口内，同一生产输出桶只展开一次，仍逐个核对旧任务身份。热点 Join 和笛卡尔积拆分只在有下游显式块读取时记录各旧任务自己的目标列表，按块去重。宽消费者按端口顺序重建输入，保留的输入也计入预算，每个任务最多 10,000 个输入，整次重绑累计最多 100,000 个。超限放弃候选，当前计划保持不变。

## 单输入 Shuffle coalesce 的物理读取修订

初始 PreparedPhysicalPlan 的计算、Schema、Hash 算法及输出桶数保持固定。当前新编译在窄链和 Union 组合结束后，统一从实际片段和输入图推导 `PhysicalShuffleReadGroup`；每组记录参与端口/Exchange/read_group、Task 身份、原桶数和连续边界。[当前执行计划格式](../../reference/protocols/execution-plan.md#编码格式与兼容)统一保存读取组；原生 coalesce 消费 `PhysicalShuffleReadGroup`。旧保存图不转换、不执行，需重新编译。完整设计见[可组合合同](#可组合的计算身份与-shuffle-读取修订)。

兼容组的所有 Shuffle 输入必须有相同桶归属；完整广播 build 不参与桶合并。相同计算变体、独立 Union 分支分别分组，完整覆盖各自原桶域；有后继输出 Exchange 不再作为拒绝理由。当前实际准入 RowLocal、HashAggregate/PartialAggregate、HashDistinct/HashWindow、已证明的 PartialWindow 局部排名候选、无输出 lineage 的普通 HashJoin，以及 BroadcastJoin/MapPipeline；PartialWindow 仅保留候选并由最终 Window/Filter 重算，边界见[窗口候选合同](../../reference/optimizer-framework.md#windowgrouplimit-的候选裁剪合同)；仍需实际端口、完整桶和计算合同成立。Top-N/Range、输出 lineage、非 Shuffle 分区输入、表输出和无法证明的消费域保守跳过。当前兼容组使用至多两个 Shuffle 生产者快照，符合现有可合并一元/二元计算前沿；不等于任意多输入/混合 skew 重规划。

按字节合并时，每个生产 Stage 对应一份物化记录。先核对全部选中任务、输出布局和统计，包含压缩空桶的证明。完整 Map 范围的共享读取按来源端口复用桶字节前缀和。显式块或部分 Map 范围首次需要逐块计量时，才为对应来源建立按任务、端口和桶查询的字节索引。只有已证明的空桶可以在缺少实体块时按零字节计量。

[合并任务组装](../../../modules/query/adaptive/native/src/shuffle_reads.cpp)按当前输入版本查找原任务。原生候选的统计和组装共用已验证快照的索引，独立传入值计划时共用一次建立的索引。显式来源边界按原 reducer 区间顺序生成任务。多阶段来源重放时，上游修订可能已经改变下游绑定，因此按当前待合并的任务建立索引，保留原任务直到后继重绑结束。重放保留计划中存活任务的顺序，各组成员仍按 reducer 顺序合并。

Coordinator 在全部依赖就绪且消费者未启动时，按独立组的完整物化逐次修订；多输入兼容组汇总双方实际字节，共用桶区间。每轮候选经既有 AdaptivePlanState 重算，核对选中 Attempt、generation、原计划摘要和当前图，再安装未启动域。输出 Exchange 的桶布局不变，无 Exchange 的 Narrow 链仍须证明不会复制整个合并结果。

显式来源边界只在首次遇到依赖修订 Stage 的输入时检查该下游 Stage 的读取组。已有声明时直接引用，缺少声明时按当前候选图推导。每个受影响的输入仍须单独通过完整 Map 范围检查。显式块的 Map 覆盖按端口与生产者的有序 Task ID 列表逐项核对，每个桶都必须覆盖所选生产 Stage 集合。

按字节合并、显式来源边界和来源重放都按存活任务数与最小 Task ID 重绑完整共享读取，空 Map 域的数量与锚点均为零。按字节合并和来源重放遇到显式块时，块跟随原任务所在合并组的首任务。

下游重绑只改写候选副本。每个受检输入槽位只属于一个端口，两条路径按端口顺序移动输入并重建槽位，显式块在端口内去重。原生候选核对生产 Exchange 身份，来源重放仅对已改变的生产域合并共享读取区间。两者遇到受影响的部分 Map 范围都放弃候选，保留当前计划。计划快照比较覆盖 Task 变体、父分区身份、全部变体计算和读取组，不能以遗漏字段的比较授权安装。

大小策略适配 Spark v4.0.1 的 `CoalesceShufflePartitions.collectCoalesceGroups/updateShuffleReads`、`ShufflePartitionsUtil.coalescePartitions`（无 skew）和 `AQEShuffleReadExec.partitionSpecs`：按实际字节连续装箱，小分区优先与较小邻居合并。并行度来源、按组分配方式和分区大小策略见 [Master 的 AQE 修订合同](../master.md#aqe-的有效状态与修订边界)。Parquet 空块含文件头，仍完整覆盖，不复制 Spark 对零字节块的省略。读取组编码/校验见[ExecutionPlan v25](../../reference/protocols/execution-plan.md#编码格式与兼容)。

实际阅读 ReuseExchangeAndSubquerySuite 的重复 Join/CTE 引用、AdaptiveQueryExecSuite 的合并读取与 SPARK-42101 Union 独立合并断言，以及 Spark v4.0.1 CoalesceShufflePartitionsSuite 的聚合/Join 合并与最小并行度断言；上游测试未运行。EXPLAIN 的 `shuffle_read_group`/`shuffle_read_skipped` 说明初始合同/拒绝原因；AQE advisory 的 coalesce candidate reason 区分选中、没有缩减/缺少协同来源、输入预算及未证明的消费域。诊断不授权共享或替代当前物化证明。安装仍是既有串行流程，不新增原子回滚、master 重启接续或完整 Spark AQE 保证。