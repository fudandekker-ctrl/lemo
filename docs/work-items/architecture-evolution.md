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
