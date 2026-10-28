# 优化器策略对照与迁移顺序

更新：2026-10-28。cspark 源码基线 `a6fc998`；本轮只修复通用 RPC 的连接生命周期，不扩展优化策略。对照固定 **Spark v4.0.1**，是源码分析，不是 Spark 运行对照或性能验收。框架契约见[优化器参考](../reference/optimizer-framework.md)，统计字段和未知语义见[统计信息策略](../reference/optimizer-statistics.md)。

## 现在已经有什么

“已有”表示在当前 C++ 主链路有实现，不能由名称相同推断与 Spark 覆盖等价。PG 的初始规划、DuckDB 的任务内部优化不能算作 master 已实现的规则。

| 层次 | 当前策略与默认值 | 已知限制和源码 |
|---|---|---|
| RBO：投影与过滤 | 恒等投影消除、投影折叠/裁剪、Filter 合并、Filter 穿过安全 Project、Join 单侧谓词下推、列裁剪；默认开 | `src/master/planning/relational_optimizer.cpp`；共享根、字段身份、可能报错表达式和使用者数量等门禁。不是任意表达式/任意算子的自由交换 |
| RBO：Join 组织 | 内连接启发式调整、重关联、Join 键投影；默认开 | 同上；受支持的纯内连接区域，不穿越任意外连接、共享引用和求值边界 |
| RBO：可选清理 | 原子表达式投影规范化、重复直接列排序消除；默认关 | 同上；限定形状，不是通用常量折叠、表达式等价归一或完整排序推理 |
| 分布式物理准备 | Hash/Single 已满足时免 Exchange、Semi/Aggregate 属性传递、Exchange/Aggregate Exchange 复用、桶/来源打包复用；默认开 | `include/cspark/plan/dataset.hpp`、`src/master/planning/rdd.cpp`；必须以实际分布与读写契约核验，不能仅因路径相同就复用 |
| 分布式物理选择 | Top-K、范围排序默认开；复合 Hash 满足和初始 auto-mapjoin 默认关 | 规则配置统一可查，但并非全部是逻辑改写回调；范围排序不代表具备分布式 Sort-Merge Join |
| CBO：Join 实现候选 | opt-in 的 Hash / Broadcast-left / Broadcast-right 比较，默认关 | `src/master/planning/relational.cpp`；普通直接等值 InnerJoin/右构建 LeftSemi；缺必要统计回退 Hash。模型是传输逻辑字节，尚不含完整 CPU、磁盘、Hash 内存与 spill 成本 |
| CBO：Join 顺序 | opt-in 的 3～8 关系、每子集单状态、左深 DP；默认关 | `relational_optimizer.cpp`；4096 次候选检查和字段预算；不创建笛卡尔连接，不做一般 bushy 或物理属性多状态搜索 |
| AQE：合并/广播/倾斜 | coalesce、broadcast、skew 默认开；avoid-sparse-broadcast 默认关 | `src/master/planning/dataset.cpp`；有双侧成对合并、倾斜拆分及限定消费链重映射。按 skew → broadcast → coalesce 首个可用，单输入走 coalesce，并非成本竞赛 |
| AQE：激活安全 | 选中完整物化输出、generation/Attempt 证明、未派发域核验、持久修订、恢复重放与诊断 | `src/master/query/coordinator.cpp`；不是任意运行中节点重优化，也不把阶段诊断当输出权威 |

现有配置为 16 个逻辑/选择项加 10 个物理项；AQE 子规则独立配置。框架已有阶段、预算、校验、CBO 候选原因和 AQE 核验/激活事件。缺的重点是**跨改写后的预计/实际反馈关联、可校准成本、按需求增加的规则覆盖**，不是再搭一个平行执行器。

## Spark 4.0.1 有什么，我们差在哪里

以下按策略家族列出，不冒充 Spark 全部规则逐条清单。每行的依赖决定迁移单元；不能按文件复制次序决定实施顺序。

| 家族 | Spark 源码依据 | cspark 对照与处理 |
|---|---|---|
| 表达式化简 | [Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：常量折叠、NULL/布尔/条件化简、CAST/IN 简化等规则批次 | master 尚无完整对应规则集。先核对已有公共表达式的确定性、可折叠性、异常和三值逻辑契约；不能把 DuckDB/PG 的求值差异隐藏在优化器中 |
| 谓词与关系结构 | 同上：谓词推送、列裁剪、外连接消除、Limit 推送、Union/Window/Aggregate 清理 | 基础 Project/Filter/InnerJoin 有限覆盖；外连接消除、约束推导、跨更多算子的推送需分别实现。子查询/CTE/Window 已能执行的形状不等于已具对应优化 |
| 静态 Join 搜索 | [CostBasedJoinReorder.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala)：带统计准入的子集组合、剪枝、可选星型过滤 | 我们已有左深有界搜索；Spark 组合两侧子计划的覆盖更广。先校准估计和状态保留规则，再按实际多表查询需求扩大搜索；不直接提升关系数上限 |
| 统计估计 | [FilterEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/FilterEstimation.scala)、[JoinEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/JoinEstimation.scala)、[AggregateEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/AggregateEstimation.scala) | 我们已有逐项未知/证明/估计、NULL/范围/外连接等基础；Spark 还有直方图驱动估计。昂贵直方图/联合分布继续明确未知；不为靠近 Spark 强制全表扫描 |
| 物理 Join 选择 | [SparkStrategies.scala / JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)：广播 Hash、Shuffle Hash、Sort-Merge、非等值/笛卡尔回退及 Hint 顺序 | 它也包含资格与启发式选择，不能全部称为 CBO。我们选择分布与任务片段，局部执行交给 DuckDB；需要 Sort-Merge 等分布式实现时，先有实际执行/排序/状态契约，不能只添候选名称 |
| AQE 动态逻辑 | [AQEOptimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala)、[DynamicJoinSelection.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala)：空关系传播、动态 Join 提示、单行/Limit 化简 | 我们有物化后改广播和可选稀疏门禁；没有同等通用运行时逻辑重优化或 Shuffle Hash/Sort-Merge 切换。空分区判断用已验证行数，不能把有 Parquet 文件头的块当作 Spark 零字节分区 |
| AQE Shuffle | [CoalesceShufflePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/CoalesceShufflePartitions.scala)、[OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala) | 我们已有同类有限策略，先补覆盖与反馈；Spark 的读取粒度/并行度参数不能照抄为我们分段 Parquet 的能力 |
| 本地 Shuffle / Rebalance | [OptimizeShuffleWithLocalRead](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeShuffleWithLocalRead.scala)、[OptimizeSkewInRebalancePartitions](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewInRebalancePartitions.scala) | 缺同等通用策略。依赖数据位置、读取段映射、分布核验和恢复；现有本地文件快路径不等于 AQE 本地读规划。没有 Rebalance 语义时不先移植其倾斜规则 |
| AQE 编排和成本 | [AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala)、[simpleCosting.scala](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/simpleCosting.scala) | Spark 也使用简单成本，并非完整实时机器模型；其本地读规则在合并后运行并复核分布。我们保留已建立的持久激活/Attempt 权威，后续成本评估不替代核验 |

## 建议的依赖顺序

这是依赖计划；第 0 项传输修复和第 1 项有边界的反馈关联已实施，后续策略不自动启动。反馈的 AQE/恢复未知边界见[框架契约](../reference/optimizer-framework.md#预计与实际反馈关联)。

| 顺序 | 最小完整切片 | 前置依赖 | 验收与默认行为 |
|---|---|---|---|
| 0 | 修复连接超时并完成回归 | 可复现根因、兼容协商、失联未知语义 | 不放宽超时、不重放提交；旧对端/文件/停机/恢复保持正确 |
| 1 | 预计/实际反馈关联 | 已有绑定、rewrite/identity_aliases、fragment links、最终选中输出 | 对能证明的节点建立映射；融合导致不可观察的中间结果标未知，不按同名节点硬配。分别报告行数、逻辑字节、文件字节；不把性能差归咎于一个误差值 |
| 2 | 表达式安全契约审计和最小补齐 | 现有函数属性、类型/NULL/异常语义、共享边界 | 对确定性、可折叠、可报错和求值位置给出明确准入；保证预算/错误不返回半成品。只补实际缺项，不新增第二套类型系统 |
| 3 | 一组有收益证据的低成本 RBO | 1 的查询证据、2 的安全契约 | 先常量/布尔/NULL 化简，再按需求做外连接消除或 Limit 推送。每条独立开关、正反例、NULL/异常/空输入/共享引用测试；首次 opt-in，验收后再决定默认 |
| 4 | CBO 成本与状态资格完善 | 1 的误差、物理分布满足证明、宽度未知语义 | 明确网络/内存/CPU 等是否可比；缺项回退，不能把未知置零。先完善现有候选；无校准依据的成本项仍标未知，不发明权重 |
| 5 | Join 顺序覆盖按需扩大 | 4；中间列裁剪、连接约束和可比较状态 | 先处理真实查询暴露的搜索缺口，再考虑 bushy/星型剪枝/属性状态。保留硬预算、确定性平局和无完整候选回退；先 opt-in |
| 6 | AQE 现有三策略的效果闭环 | 1、选中物化、持久修订及未派发域 | 记录候选前后任务/分区/字节及实际效果；先保留既有优先级。如果要成本竞赛，作为独立切片证明收益与失败回退 |
| 7 | AQE 空关系传播 / 本地读等新策略 | 空输出的算子语义；或位置/段映射/分布核验和恢复 | 各自按需移植，不与第 6 项捆绑。缺粒度/位置/证明明确拒绝；禁止改写已派发 Task 的身份空间 |

主依赖为 **0 → 1 → 2 → 3**、**1 → 4 → 5**、**1 → 6 → 7**。不要求做完所有 RBO 才能完善 CBO/AQE；共同信息与安全前提成熟后，可以按收益选择下一条完整切片。

第 1 项已接通原编译边界可证明的反馈；后续先按第 2 项核对表达式安全契约，再选择有收益证据的小 RBO。直方图、大规模搜索、分布式新 Join 算法和全量 AQE 规则集暂缓。迁移以固定源码的准入条件、变换前后不变量、拒绝/回退和测试用例为单位；阈值需用 cspark 的统计、DuckDB 执行和 Shuffle 粒度重新验收。
