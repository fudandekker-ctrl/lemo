# C++ 规划、优化与主路径 AQE 长目标

日期：2026-10-24。授权基线 `35efbac`；本轮允许持续实施架构、有界逻辑优化、分布式物理规划和普通 PG 主路径受限 AQE。原始 TPC-DS 99 条、来源类型及数据不变；共享计算/物化 CTE 暂缓。核心公共契约问题先保存证据与最小方案，继续独立工作。本地按功能提交、不推送。

## 阶段一：类型化关系访问与物理决策

已实现：`plan/bound_graph.hpp` 的 BoundGraphView 借用既有 v4 存储并提供拓扑、来源、输出字段与子引用解析；不复制 AST、不改公共 wire。`master/relational_planning.hpp` / `planning/relational.cpp` 提供纯 RelationalDecision，分开分布要求、保守输出分区属性及实际片段构造，原 build_bound_dataset 委托同一规划入口。现有 Join、聚合和 Sort/Limit 都使用该决策边界；partial/merge 继续调用原 append_aggregation，不新造状态算法。绑定结果记录关系节点、派生 Dataset、输出字段映射与决策理由，不承接运行时权威。

Auto 保持保守 Hash；显式右广播保留左侧覆盖与右侧完整输入。完整 Join 谓词独立于首个分发键，未删除其余等值条件或残余过滤。Single 是已证明单分区，Hash 属性只在能明确对应输出字段时保留；不基于属性消除 Exchange，不推断跨任意片段边界的排序保持。新视图位于共享 plan 库，物理决策位于 master；frontend-only 不依赖 master/Worker。

新增现有 bound_plan/typed_execution 用例使用同一 v4 图验证两种真实分布、同类型字段换位、第二等值键、残余过滤、重复匹配、NULL 与空侧数据。非空 fixture 参考结果恰为 5 行；测试核对实际 Exchange 和精确双向 EXCEPT ALL，不只比较日志理由。聚焦 dataset/typed_execution/bound_plan **3/3（8.67 秒）**；真实 resident **1/1（73.18 秒）**。原始 99 条阶段验收 **26/99 精确一致，原通过集合全部保留，oracle 99/99**，见 `runs/architecture-evolution-stage1/report.json`。模块边界 210 个文件通过。完整集成回归仍待长目标阶段收口，不将聚焦结果表述为新制品全仓通过。

日志在 `runs/architecture-evolution-validation/`。当前新增 AQE 观察：普通 PG 阶段执行期间已发现 result-coalescing.plan 和多份 adaptive-revisions；这表明存在主路径候选生效，后续需保存查询身份、原/有效计划和统计/恢复证据，不能再假设所有普通 PG 查询都未接通 AQE。查询释放后相关运行目录可清理，文件瞬时存在不等于持久交付证据。

## 后续阶段与状态

- 有界逻辑规则：已实现首批四条规则，详见阶段二；不代表通用优化器完成。
- 物理规划深化：关系/决策/片段边界已接入，后续根据具体需要增加属性证明与聚合规划验证，不顺手改变交换布局。
- 主路径 AQE：正在核对现有生效条件；特别检查 task.local_plan 覆盖、消费者重映射和恢复证明。不删除现有拒绝而跳过证明。
- 完整验收：待阶段代码、文档和环境稳定后，依 docs/testing.md 运行一次完整影响集合，另跑原始 99 条；阶段探测与最终证据区分。

## 阶段二：有界关系规则（2026-10-25）

master 的 `relational_optimizer.cpp` 在物理决策前复制既有 BoundPlan，执行删除恒等投影、合并相邻投影、Filter 穿过安全 Project、裁剪不用的安全投影列。每次成功改写重验公共图，默认最多 16 轮/256 次，表达式替换受深度和规模限制。来源 Schema、公共结果 Schema、字段类型及 NULL 元数据保持；只返回仍成立的恒等节点别名，表达式合成不冒充字段身份等价。物理规划结果携带规则记录，不建立第二套计划或运行状态。

规则参考固定 [Spark v4.0.1 Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 的 CollapseProject、ColumnPruning、PushPredicateThroughNonJoin 和有界规则批次；C++ 实现范围更窄。共享生产者不接收单消费者的过滤下推；不穿过 LIMIT/聚合/Join 等边界；可能溢出、失败的投影既不提前丢弃也不移到后续过滤之后；保守可空性不一致时保留边界，不重推导祖先类型。列裁剪不修改来源契约，并为 COUNT(*) 保留非零宽度。此阶段不实现 Join 重排、谓词穿 Join、常量折叠或成本模型。

`bound_plan` 验证规则实际触发、不可变原图、收敛、开关/预算、共享消费者、LIMIT 与错误边界；`typed_execution` 用同图开关规则后在真实协调器/Worker 上核对精确行袋、排序和 LIMIT/OFFSET，并验证后续丢行不能掩盖前序溢出。聚焦 3/3（9.34 秒），补充原生执行 2/2（8.30 秒），resident 1/1（73.19 秒），模块边界 212 个文件通过。原始 99 条在 `runs/architecture-evolution-stage2/report.json`：26/99 精确一致，通过集合与阶段一完全相同；oracle 99/99，72 条编译拒绝，Q19 物理规划失败保持。相对最初 18/99 增加 8 条来自此前作用域转换交付，不归因于本次规则。日志见同一 validation 目录中的 optimizer-*。完整最终集成回归仍待后续阶段收口。

## 阶段三：主路径 AQE 的改写域及证明

单输入分区合并原先扫描全图，任一 Task.local_plan 都直接拒绝；实际只需要证明被合并阶段及被重映射的逐行消费者。现将拒绝限定到这些改写域，生产者与无关分支定义不改动；表写仍全图拒绝，Join/倾斜候选的独立限制不变。`dataset` 新用例构造形状不同的生产者片段，核对其原样保留、持久化/重放有效计划完全一致，并分别验证合并目标和更远下游覆盖仍拒绝。

`pg_resident` 新普通查询使用现有分组 COUNT、3 分区、双 Worker，在 Extended Portal 暂停期间复制 job 及完整证明，再继续读取并核对 23 行精确行袋。首次聚焦 2/2（82.78 秒，其中 resident 81.33 秒），证据 `runs/pg-resident-kw9l9hq7/main-path-aqe/`：消费 stage 0 从 3→1、生产 stage 1 保持 1，绑定原计划摘要、generation 1 和 producer task 0/attempt 0 的选中回执。补强后的测试还会直接断言任务数、原摘要和回执路径，纳入最终回归。该查询证明现有普通主路径已能合并；不声称这是新接入全部 AQE 或新获得 99 条覆盖。

现有 NetworkOptions 没有 AQE 开关。新增关闭开关并保持恢复配置一致将涉及公共配置/恢复契约；本轮不为测试增加该契约，保留最小方案为后续显式查询规划配置与持久上下文绑定。当前对照采用原计划/有效计划及同一 SQL oracle，不能宣称完成普通主路径 AQE 开/关对照。普通 PG 故障后的计划重放证据还需与既有网络恢复场景区分；组件重放不能冒充该组合场景。

## 最终整合验收计划

本轮改变 master 的关系规则、物理 lowering、AQE eligibility 和全局构建输入，影响不能只限定到单个模块，依 docs/testing.md 选择一次无过滤主 CTest（当前注册 68），另运行 metadata 与独立 frontend adapter，并运行原始 99 条。聚焦日志保留为开发证据；完整结果在执行后填写。共享计算、新 SQL 算子、通用优化器、成本模型、多键 Exchange 消除、普通 PG 所有 Join/AQE 组合及物理多机仍不作为本轮已完成能力。

普通 Join 补充：`runs/pg-resident-ne93ln1t/main-path-aqe-join/` 保存普通自连接的实际右广播记录，左右 producer 分别 stage 1/2，consumer stage 0 保持 3 个任务，两侧各 1 个生产任务，23 行精确一致。此补充 resident 聚焦 1/1（83.36 秒）。最终测试分别验证主/次来源 generation 和选中回执，不能用左侧统计冒充双侧证明。开发中生产片段 fixture 曾误用要求非零关系 ID 的绑定辅助函数而失败，已改为合法 Task 子坐标表达式后通过；不属于 bootstrap 故障或生产引擎失败。

恢复组合探测的实际失败：`aqe-replay-main-path.log`（33.50 秒）尝试恢复暂停 Portal 已成功终结的任务副本，被既有 `query is terminal; reconcile publication instead of resuming tasks` 拒绝。这不是环境故障，亦不据此删除终态记录或放宽恢复围栏。测试改为明确验证终态拒绝及原计划不变。它不能证明运行中 Coordinator 崩溃后的普通 PG/AQE 组合恢复；需要在 AQE 发布后、结果终结前控制故障的专用场景，当前记录该验证缺口，既有网络恢复及组件候选重放继续纳入完整回归。
