# 优化器框架审计与实施顺序

审计基线 `70b03a0`；后续规则执行与诊断已按下文落地，验收见[执行框架记录](../work-items/optimizer-rule-execution.md)。本页区分现有实现、框架缺口和按需策略；未实现项不代表已经交付。统计指标见[统计信息策略](optimizer-statistics.md)，现有层次见[数据描述](../design/data-description.md)，固定基线实测与验证见[任务记录](../work-items/optimizer-framework-audit.md)。

当前策略、Spark 4.0.1 对照与后续依赖统一见[策略迁移顺序](../development/roadmap.md)。

## 优先原则

框架优先保证职责、信息语义、生命周期、资源预算、校验、失败回退、可观测性及恢复。具体规则/搜索算法/阈值按需求添加，保持低成本扩展；可插拔首先采用现有C++内置接口和配置，不提前建设动态插件ABI或通用外部规则平台。不能把强制正确性校验做成可关闭策略。

## 源码边界审计

| 交接 | 当前实现与有效边界 | 框架缺口或后续验收 |
|---|---|---|
| PG → owned关系语义 | adapter保留字段/类型/NULL/作用域；`BoundGraphView`校验已有图 | 继续保持语义交接，不让PG算法、DuckDB局部策略取得全局优化权 |
| RBO执行 | `relational_optimizer.cpp::optimize_bound_graph`复制输入；逐次改写校验、最终公开Schema对比；共享/可失败表达式门禁；默认16轮/256变化及硬上限 | 已统一逻辑规则内置描述，区分normalization/relational/cost-reorder阶段、调用和改写计数及停止状态；保持原顺序、默认值与预算分配。物理选择不伪装成关系改写 |
| 改写安全 | 规则内先判断可移动/求值域/共享消费者，部分候选在副本校验；仅图深度耗尽按回退处理，其他非法计划抛错 | 执行器统一校验成功改写的计数、合法图、公开Schema、版本/共享根和来源身份/快照，不受策略开关控制；非法候选抛错，不返回部分优化结果。现有规则内部false仅表示无改写，尚不细分前提/内部候选拒绝原因；语义等价仍须规则证明 |
| 图 → 统计 | `plan_bound_graph`先RBO/CBO改写，再在最终owned图上重新估计；绑定到每个RelationalBinding，不维护跨修订统计缓存 | 保持统计绑定图节点、来源快照和字段身份；后续缓存必须有修订键，不能只按显示名/旧node ID复用 |
| CBO候选 | Join顺序复用纯Join估计；`relational.cpp`明确Hash/Broadcast选择；显式策略优先，缺失/溢出保守回退 | Hash/Broadcast已抽出纯候选评估，区分合法性、成本资格、输入统计质量、单位和最终选择；Join顺序补充区域/搜索汇总与回退原因，算法及阈值不变。详见下文CBO契约 |
| 物理要求 | Dataset推导分布、落实Exchange，RDD核对实际分区域；统计不证明分布满足 | 所有新策略须经过同一物理准备及RDD校验，不能靠新策略旁路强制契约 |
| AQE候选 | `dataset.cpp::select_adaptive_plan`组合纯候选，目前按skew→broadcast→coalesce顺序首个可用；选中物化输出提供实际规模 | 已补固定三项候选结果及跳过/稀疏/优先覆盖诊断，原优先级不变，不等于通用成本最优。见[运行时契约](../design/master.md#aqe-候选核验和激活诊断) |
| AQE激活与失效 | `query/coordinator.cpp`依赖有效输出与证明核验，在查询内存中安装修订并激活；master 重启不接管旧查询 | 已在原提案、证明核验、writer发布和各owner安装边界加入有界诊断；completed/failed/stopped分开，诊断不授权恢复。多对象安装的异常围栏仍遵守[master契约](../design/master.md)，不宣称已具事务原子安装 |
| 诊断/反馈 | RBO有统一阶段/规则计数与有界调用事件、根映射；CBO有说明，AQE有阶段计时。Bindings保留完整统计；explain有执行摘要、事件省略数及statistics_omitted_nodes | 编译期结构化诊断由RelationalOptimization→RelationalPlanningResult→RelationalCompilation传递；事件索引关联已有rewrite，identity_aliases/links沿用原证明。CBO已补候选/搜索汇总；AQE已补候选/核验/激活结果；更细规则内部原因及预计/实际校准仍待按需推进；文本explain不是长期机器API |

规则名称与默认值统一见[编译规则清单](../guides/deployment/cluster.md#编译规则清单)。逻辑规则、成本策略、物理准备与 AQE 分别保留职责；独立开关不代表通用插件框架完成。强制图、类型、输出和运行时修订核验不可关闭。

## RBO已有能力及暂缓项

| 规则族 | 当前已有 | 按需补充，先满足前提 |
|---|---|---|
| Filter | 安全合并、直接Project下推、InnerJoin谓词拆分下推 | 外连接/半反连接下推、一般约束传播；须有三值逻辑、null-rejecting和错误求值证明 |
| Project/裁剪 | 身份投影消除、合并、需求传播、计算Join键准备；可关闭的安全规范化 | 更多表达式组合、跨Union/窗口/共享边界裁剪；保持字段映射与共享消费者需求 |
| Join形状 | 安全InnerJoin重关联、规则重排；受限Left/Anti Join保留侧重关联（Anti仅带过滤C），Left合同见[Q75合同](../work-items/q75-left-join-reassociation.md)；另有opt-in有界CBO左深搜索 | 外连接消除、更多搜索形状；规则重排与成本搜索分别管理，不能跨语义屏障 |
| Sort/Limit | TopK、范围排序策略；opt-in相邻相同直接字段排序清理 | 一般排序满足/Limit下推；必须保留SQL排序、OFFSET及求值边界 |
| 表达式 | 已有纯度/可失败性判断；Worker DuckDB仍处理任务内优化 | 通用常量折叠、NULL传播、布尔化简、CAST消除，先统一表达式语义依据；不要重复实现另一套默认类型语义 |

## 可关闭的安全投影规范化

`RelationalOptimizerOptions::projection_normalization` 默认 false。关系优化阶段在已有规则批次之前，有界合并单消费者的连续纯投影，整体仍受既有 `max_changes` 上限约束；不开启时不进入该批处理，不提高原有16轮/256改动预算，不关闭既有 Exchange 复用。服务及 SQL/explain 入口通过 `--projection-normalization on|off` 传入同一编译选项。

该规范化仅接受直接字段、已经验证的整数/布尔/文本/精确 DECIMAL/日期/NULL 字面量，以及严格 NULL 的 CAST 链；后者在替换副本中转成目标类型的 NULL。浮点文本字面量及其他 CAST、算术、函数和复杂表达式不由该规范化处理。连续投影组合会去掉后面不再引用的安全占位列，但不做一般常量计算或跨 Filter/Join/Limit/集合算子的移动。

复用原 `substitute` 的稳定字段映射、完整类型和精确 nullable 检查；保守 nullable 与实际非空常量不一致时保留边界。多消费者或显式共享根不能被删除/裁窄，公共输出 Schema 保持。每次改写重验 BoundPlan；记录 `normalize_projection` 改写及计划中的有效开关、次数和预算状态。纯函数规范化本身不产生新的执行/发布边界，后续 Dataset 等价识别继续决定已有 Exchange 是否共享。

开关是编译设置，不加入运行时调度选项或公共 wire 版本。已编译执行图包含确定的 Stage/Task 和计划说明，活跃查询保持该选择；导出的计划文本仅用于诊断和 codec 校验，不授权查询重启续跑。固定制品的执行验证见[交付记录](../work-items/q14-q64-exchange-closeout.md)。

## 基础 RBO 规则的适用边界

对照 Spark 4.0.1 的 [CombineFilters / PushPredicateThroughJoin / ColumnPruning](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 和 [ReorderJoin](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala)，现有 `optimize_bound_graph` 包含四项基础编译规则，默认值由[编译规则清单](../guides/deployment/cluster.md#编译规则清单)维护，不引入平行计划、动态插件 ABI、成本模型或运行时调度策略。

有界轮次依次执行清理/Filter 合并与投影下推、Join 谓词下推、原有受限重关联及一般 InnerJoin 规则重排、需求裁列、连接键准备；下一轮继续清理新增投影。默认仍最多16轮、256次改写，四项规则共用预算。每个改写独立验证 BoundPlan，最终保留公共结果 Schema；规则、开关和预算耗尽状态继续进入现有编译说明。达到预算时交付最后一个有效计划，不承诺已到不动点。

`reassociate-join` 另覆盖受限保留侧重关联：`(A LEFT JOIN B) INNER JOIN C` 在上层条件只依赖A/C时，可改为`(A INNER JOIN C) LEFT JOIN B`。输入、Join条件及共享边界必须通过严格安全证明；最终投影保持原候选行求值与NULL/重复行语义，不推广到nullable侧或其他outer类型。合同、上游identity及验证见[Q75记录](../work-items/q75-left-join-reassociation.md)。

| 规则 | 当前适用条件与边界 |
|---|---|
| `combine-filters` | 单消费者相邻 Filter，两个谓词均不要求错误验收；保持 SQL 三值逻辑。共享根不删除。 |
| `push-join-predicates` | 对 InnerJoin 条件及其上方单消费者 Filter，按完整 AND 项的字段引用分为左右单侧和剩余条件。单侧条件放到对应输入，跨侧及常量条件保留在 Join；OR 不拆分。先按 Join 输出表达式恢复输入字段，严格核对类型、NULL 和局部字段身份。 |
| `prune-columns` | 从结果及共享根的完整 Schema 反向传播需求，裁剪 Project/InnerJoin 的未使用安全输出；先清理消费者表达式，再缩窄生产者。Filter 的谓词列仍保留，Schema 随子节点更新。聚合保留全部分组/聚合参数；其他算子作为完整输入需求边界。另在 Join/聚合输入增加必要的直接投影，以缩小 Exchange 输入；不修改来源 Schema 或固定读取域。 |
| `reorder-inner-joins` | 展开单消费者 InnerJoin 和直接字段投影，按原叶序优先挑选存在连接条件的下一关系；只有无连接条件的中间 Join 数量严格减少才接纳。最多16个叶关系、32层展开、100000表达式处理预算，中间 Schema 不超过10000列；保持根 Schema、重复行和所有谓词。不是成本 Join 重排，也不保证消除非等值 Join。 |

`reassociate-join` 还覆盖 `(A LEFT ANTI JOIN B) INNER JOIN C` 的受限交换：上层等值条件只引用 A/C、C 含安全 Filter 时，改为 `(A INNER JOIN C) LEFT ANTI JOIN B`，让日期/维表过滤先于反连接 Shuffle；不增加物化边界。沿用单消费者、纯直接字段映射、完整类型/NULL、共享根及严格可失败性门禁，保持重复行和 NULL-safe 等值语义。保持既有 CAST 和 Worker 错误验收门禁，不额外放宽常量转换。原输出表达式仍在两个 Join 后求值。不是通用反连接重排或成本搜索。

依据 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [PushLeftSemiLeftAntiThroughJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/PushDownLeftSemiAntiJoin.scala) 与 `LeftSemiAntiJoinPushDownSuite`：采用仅一侧字段参与条件的交换约束；Spark 默认把 Semi/Anti 向下推，本项目仅对带过滤 C 使用等价关系的反向，未移植其 Aggregate/Window/Union 下推。上游测试仅阅读。`join_reassociation` 用真实 Worker 覆盖旧 LEFT 和新增 ANTI 的重复/NULL/空输入、镜像方向、Hash/Auto 与输出类型；`bound_plan` 覆盖关闭开关和共享/Limit/可失败边界拒绝。

Join 谓词移动和一般重排只进入可证明安全的 Input/Project/Filter/InnerJoin 区域；LIMIT、排序、聚合、外连接、子查询和显式共享根等均阻断该区域。算术、窄化 CAST 及其他未证明安全的可失败表达式保留原求值边界；沿用现有 `movable` 的安全整数常量和固定 substring 前缀证明，不扩大 Worker 的错误验收豁免。裁列保留所有需要验收的输出表达式；常量输出及 COUNT(*) 仍保留至少一个输入字段以保持行袋基数。多消费者需求取并集，公共输出及共享根不裁窄。

开关入口见[部署手册](../guides/deployment/cluster.md#优化开关使用手册)。实现与验证记录见[RBO 首片](../work-items/rbo-first-slice.md)；本节不宣称完整 Spark RBO、CBO 或通用 AQE 已完成。

## 建议实施顺序与验收

1. **规则生命周期和诊断已实施。** 内置描述、三阶段及预算/停止状态、强制改写契约、有界事件与截断计数已交付；根映射和rewrite区间连接既有编译期别名/字段链路。规则内无改写原因及估计假设的统一结构化表达尚待后续，详见下节。
2. **CBO候选决策与诊断已实施。** 纯Hash/Broadcast候选评估和原左深搜索区域汇总共用CostDiagnostics；不增加候选策略或改变成本模型。实际验证见[候选框架记录](../work-items/cbo-candidate-decisions.md)，更复杂成本模型仍按需。
3. **AQE候选与生命周期诊断已实施。** 原优先级不变，区分候选结果、输入物化观察、核验、持久发布、writer与各owner安装及激活。遵守原异常围栏，不把诊断当权威；契约见[master参考](../design/master.md#aqe-候选核验和激活诊断)，结果见[交付记录](../work-items/aqe-candidate-lifecycle.md)。
4. **逐项策略与反馈。** 用代表查询对照预计/实际，确定最有价值的规则；再选外连接简化、倾斜修正、频繁值或新成本项。采集昂贵信息仍需成本依据。结果正确性、估计误差和实际性能分别验收。

## Spark 4.0.1对照

- [RuleExecutor](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala)：具名Batch、Once/FixedPoint、改写完整性校验和规则诊断，作为阶段/生命周期参考。
- [Optimizer](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：规则按批次编排，并区分不可排除规则；用于审计缺口，不据此批量移植全部策略。
- [CostBasedJoinReorder](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala)：搜索资格与行数/大小成本；cspark当前只有有界左深模型，不等同其搜索覆盖。
- [AdaptiveSparkPlanExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala)：物化边界、剩余计划及分布要求；cspark保留自己的 Attempt 选择与查询内存状态权威。

上述是源码机制对照，不是Spark运行对照，也不引入JVM生产规划链路。

## 规则执行与诊断契约

`relational_optimizer.hpp`提供编译期`OptimizerDiagnostics`，固定三阶段：normalization（显式安全投影）、relational（原有规则迭代）、cost-reorder（原有opt-in搜索）。每个内置逻辑描述包含配置名、选项、阶段、执行顺序和回调；设置枚举与执行共用，不添加动态插件ABI。26个既有开关及默认值不变；top-k/range-sort/cost-based-join及物理准备选项继续在原选择阶段执行，不记为关系改写调用。

停止状态为disabled、missing-sources（成本阶段未传来源Catalog）、converged（完整一轮没有改写）、pass-budget、change-budget。disabled按实际生效选项判断；主阶段和成本阶段分别保留原max_passes，规范化仅受原全局max_changes约束。预算命中是保守停止，未额外探测下一轮是否还可改写，不能把budget解释为已证明不收敛。`passes`兼容字段只计实际运行的关系阶段轮数；整个阶段未运行时为0，`limit_reached`汇总预算停止。

每阶段记录passes/changes，每规则记录enabled/calls/changed_calls/changes。事件只记真实调用，包含阶段、配置规则名、轮数、changed及已有changes数组的半开区间；NoChange不冒充unsupported/missing-statistics等内部理由。规则内部多次候选尝试仍不是执行器事件。默认最多256事件，可通过C++选项`max_diagnostic_events`设0～10000；设0仅保留固定规模汇总，不禁用优化。超限增加omitted_events，不改变计划/预算/校验。没有时钟数据，便于确定性对照。

每次成功改写强制检查图、公开结果Schema、BoundPlan/LocalPlan版本、共享根及固定来源ID/名称/别名/Schema/文件袋/URI/空标记/快照；验证接口`validate_relational_rewrite`可检查准备好的候选。它不声称证明表达式代数等价，也不建立统计缓存或替代来源读取验证。改写日志增量须与回调返回值一致且不得超过变化预算。非法候选/记账错误抛异常；输入始终为只读，候选异常不会返回半成品。父开关关闭仍校验输入。

结构化诊断只存在C++编译期结果，不新增BoundPlan/Task/ExecutionPlan字段、调度状态或恢复权威。explain现有strategy含`optimizer_execution=v1`阶段摘要、输入/输出逻辑根、events/omitted_events；完整事件通过编译结果获取。节点统计文本仍有原有约16KB预算，但显式附`statistics_omitted_nodes=N`，对应typed bindings不丢失。现有rewrite/identity_aliases/fragment links继续负责字段/身份映射，诊断事件不是语义等价或运行时输出证明。

## CBO候选决策与诊断契约

`master/cost_diagnostics.hpp`是编译期诊断类型，使用已有统计类型，不扫描、不决定调度/输出或恢复。`evaluate_join_candidates`只接收已绑定谓词、两侧Schema、关系统计、初步物理属性和分区数，返回候选评估；原relational规划再把选中项落实为已有实现。语义/统计/资源资格与成本比较分别表达，后续仍经过原Dataset/RDD/Stage强制校验。

**Hash/Broadcast候选。** 保留原InnerJoin双侧构建及LeftSemiJoin仅右侧构建范围、普通直接等值键准入。候选按Hash、broadcast-left、broadcast-right固定排列；不支持的算子/键整体不进入比较，保留原实现。两侧必须具备原模型要求的行数值（不接受upper）及logical bytes，缺项仍沿原Hash回退。统计缺项保留input侧和CountEstimate的kind/evidence，不伪造成本零；半连接左构建的非法性不依赖统计是否齐全。

`legal`表达当前模型/连接语义允许的构建方式，不替代完整物理合法性证明；`eligible`表达满足本次成本比较的统计和资源门槛；`selected`表达最终沿用/选择。Hash回退可以selected=true、eligible=false、cost未知，这表示保守实现，不是以零成本获胜。可比较但落选的候选保留eligible和实际模型成本，原因no-strict-saving；与构建侧非法、缺统计、缺行数证明、行/有效载荷/复制量超限及变长宽度未知分开。记录确定性首要原因，不声称列出所有同时失败的前提。

成本模型ID为`join-transfer-v1`，单位EstimatedTransferBytes。原Hash成本为各侧logical bytes乘(P−1)/P；初步Hash属性被原模型判为满足时该侧记0。Broadcast为构建侧logical bytes乘(P−1)。保留long double及分数，不先取整；仅严格更小才替换，平局保留Hash，等成本广播沿原左侧优先。门槛仍为已证明行数上界100000、有效载荷8MiB及估计复制量64MiB；变长宽度须精确，已证明全NULL除外。输入Hash满足标记只是原成本假设，实际RDD仍核验；这些都不是压缩字节、实测网络量或Hash内存保证。

**Join顺序搜索。** 保留原3～8关系、4096候选检查、单状态/子集、左深、连接约束和原预算/剪枝。模型ID为`left-deep-intermediate-v1`，单位EstimatedIntermediateBytes。每个实际访问的InnerJoin根记录区域原因、叶输入统计、原成本、最优完整左深成本、状态/尝试及无连接、缺估计、溢出跳过计数；不逐个存指数候选。记录unsafe-region、covered-by-parent、too-few-relations、缺统计/upper行数/成本溢出、unsupported-keys、no-connected-plan、no-strict-saving、candidate-invalid和search-boundary。边界可混合结构/预算限制，保留最多160字节的既有内部说明；0计数表示尚未执行对应计数步骤，不证明实际关系为空。候选检查attempts包含触发预算保护的那次检查。

纯候选数据只描述当时的优化/编译上下文：node/pass/rewrite_index关联已有改写日志；搜索节点可能随后退休，不能把它当作最终物理节点。输入行数和logical bytes保留Exact/Upper/Estimated/Unknown及来源/未知原因。实现选择pass=0，表示规则改写后的物理选择；搜索pass随原cost-reorder轮次标记。不同单位/模型的成本不混合比较，也不新增全局成本或统计缓存。

`CostDiagnostics`由RelationalOptimization→RelationalPlanningResult→RelationalCompilation传递，共享一个决策记录预算；预算取已有max_diagnostic_events（0～10000、默认256），与规则事件分别计数。达到上限仅增加omitted，后续完整决策照常执行；汇总explain给cbo_decisions/cbo_omitted，活跃传输比较的节点说明给各候选原因。关闭CBO或显式策略分别记disabled/explicit-strategy，不执行新模型；缺Catalog仍由已有阶段missing-sources表达。未新增CLI策略开关、公共wire、运行时反馈或AQE规则。

## 预计与实际反馈关联

`master/optimizer_feedback.hpp`提供只读 `OptimizerFeedbackPlan` 和结构化报告。普通 PG 的 cluster plan resolver 及 CLI `sql` 使用 `CompiledQuery` 交接 ExecutionPlan 与可选反馈证据；旧编译回调仍可返回 ExecutionPlan，明确得到 `missing-compilation-evidence`。该值仅在 master 内传递，不增加 BoundPlan/Task/ExecutionPlan 编码、持久恢复状态或策略配置。原编译/调度/输出选择职责不变。

快照由已校验的 `RelationalCompilation` 创建，独立 codec 快照固定原执行计划；保留优化后绑定的 rows/logical_bytes 及 kind/origin/unavailable、rows 上界、原逻辑节点 ID、identity_aliases 和可观测边界。alias 继承的是最终 canonical binding 的估计，不冒充改写前的估计。被融合的完整 Sort、被删除且没有身份别名的节点也列出，分别标 `fused-logical-output` / `retired-logical-output`；未知不写零。

fragment link 只证明分区内关系。反馈仅接纳同一逻辑节点在同一 Stage/port 上覆盖全部原 Task 的物化输出，且来源为生产计算或直接固定来源读取。指向其他 Stage 的 Input、重用 Exchange 的读取链接不作为新生产；多个完整边界无法唯一选择时标 `ambiguous-materialized-boundary`，不累加重复消费。融合中间值/不完整覆盖标 `no-complete-materialized-boundary`。原编译字段身份/Schema/Exchange 证明仍由既有校验器负责，不根据节点名或 Schema 相同推断关系相同。

成功发布计算输出后，Coordinator 从最终选中完整 ResultManifest 集合生成 `optimizer-feedback.txt`，绑定 query ID 和原 `execution.plan` SHA-256，校验实际身份、输出布局、重复 Task/Attempt 和溢出。只统计选中 Attempt，不把失败、被替换或失效输出累加。报告是计算诊断，不证明 Catalog 事务已提交、PG 已消费全部结果或数据可用于恢复。

反馈关联对发生 AQE 定义变化的 Stage 保守标 `effective-stage-changed`；Stage 本身未变但上游生产谱系变化时标 `effective-input-lineage-changed`，固定来源上下文变化时标 `effective-source-context-changed`。只有本身及传递输入谱系保持不变的 Stage 才继续关联。即使实际变换保持全关系语义，也不凭 Stage ID 相同沿用旧 Task 覆盖证明。缺选中 Stage/port 分别标未知。反馈文件不授权恢复或结果复用；master 退出后旧查询失败。缺编译关联证据时标 `missing-compilation-evidence`。更广的 AQE 修订映射仍需沿有效修订补充证明。

实际值分开表达 `actual_rows` 和 `actual_stored_bytes`（被观测 Stage 输出 Parquet 文件字节）；它不是原文件输入量、解压后逻辑有效载荷或 Hash 内存。manifest 不测逻辑字节，`actual_logical_bytes` 固定标未知，不计算跨单位字节偏差。行数比较区分 `exact-match/mismatch`、`within/exceeds-upper`、`estimate-unknown`；仅 Estimated 行数计算 q-error=max(预计,实际)/min(预计,实际)。均为零时 q-error=1；恰一侧为零标 `zero-mismatch`、q-error 未知，不生成无穷值。独立 rows 上界也有核验结果；违反证明只记录诊断，不改变计划或查询结果。

快照默认最多 256 节点，可经 C++ 工厂设置 0～10000；省略数明确记录。每节点最多保留 64 个选中身份，并记录选中总数与省略数；文本最多 1MiB，按完整节点截断并附 `omitted_rendered_nodes`。不改变原 stage-statistics 文件或查询观察协议。文件在 Query 目录有效期间可读，释放时随 Query 删除；配置既有 `CSPARK_AQE_TELEMETRY_DIR` 时随原诊断文件复制保留。写入/编码/映射失败清理部分文件、报告不可用，不覆盖已发布结果或查询错误。诊断文本尚不是长期稳定外部 API。


### 多分组域的共同输入

`GroupingSets`具有多个分组集时，将已计算的共同输入标记为既有共享物化结果。
各分组域保留独立Hash/Gather及重复分组的袋语义，空组仍沿原全局聚合路径处理；
直接固定来源保持原分区读取，不新增共享标记。共享结果发布、读集合校验、重试和回收
沿现有Dataset/RDD/OutputTracker契约，不引入新的状态权威或wire字段。

该适配保留Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）
`Analyzer.ResolveGroupingAnalytics.constructAggregate`的共同输入及独立分组身份语义，
使用本项目已有共享结果边界承接，仍保留独立分组域；没有迁移`ExpandExec`算子或codegen。
已检查该提交的`DataFrameAggregateSuite`中rollup/cube、grouping_id和全局空输入相关用例，
以及本地DuckDB 2.0.0 `physical_cte.cpp`生产者/消费者扫描交接和
`automatic_cte_materialization.test_slow`的重复消费者案例。
DuckDB的流式CTE exchange和取消状态机未迁移；项目共享结果的恢复、选中输出及失败清理由原机制承担。
这些上游测试未执行；本批验证针对项目计划与真实Worker上的NULL、重复分组、重复来源和空输入。
