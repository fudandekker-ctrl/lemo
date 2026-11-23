# 查询规划总览

本文维护查询规划的阶段、决策权与交接，连接[系统架构](README.md)、[数据模型](data-description.md)和[分布式物理计划](physical-plan.md)。具体 DuckDB 接入归[内核参考](../reference/planning-kernel.md)，协议编码、源码位置、支持范围和验证方法分别归协议、模块参考、能力矩阵和测试文档。

## 阅读顺序

1. 本页：理解从 PG Query 到 Worker 的阶段和职责。
2. [数据描述与规划模型](data-description.md)：字段身份、计算域、分布要求与保证。
3. [物理计划](physical-plan.md)：共同模型，再按算子、编译或自适应专题深入。
4. [内核集成](../reference/planning-kernel.md)、[优化规则](../reference/optimizer-framework.md)、[统计](../reference/optimizer-statistics.md)及[扫描](../reference/scan-planning.md)：按实际实现问题查阅。

<a id="1-决策与范围"></a>
## 决策与范围

长期目标改为 [C++ Spark 规划框架 + DuckDB 计算语义](planning/spark-framework.md)：cspark 拥有自有 LP、关系优化、物理规划和 AQE，DuckDB 提供语义绑定及任务内计算。该方向尚未实现；以下编号、链路和职责表描述当前生产实现，不代表长期继续以 DuckDB 全局 LP 为权威。阶段与切换条件见[迁移计划](../development/roadmap.md#spark-framework-migration)。

1. 当前实现直接复用固定 DuckDB 的 `SQLStatement` / `QueryNode`、Binder、Planner、
   `LogicalOperator`、Expression 和选定 Optimizer 流程。
2. cspark 负责固定全局来源、分布属性、网络成本、Exchange、分区、Stage/Task、
   Attempt 输出、恢复和 AQE。Spark 是这些分布式机制的主要源码参照；当前尚未实现
   目标自有 LP 的完整关系分析和优化。
3. PG 从 analyze/rewrite 后、业务 `standard_planner` 前的 Query 接入；
   协议、参数解码、权限、缓存、Describe、Portal 和系统查询仍由 PG 集成层承接。
4. 查询交接使用 NativeQuery，来源与写入目标使用独立 SourceBinding；运行时采用 DuckDB 原生逻辑计划，加 cspark 的来源、字段及分布式边界描述。
5. DuckDB 内部依赖限于规划桥接和局部执行模块；通用 transport、调度器及 PG core 不依赖其内部类。Catalog、事务、Attempt 和有效输出保持各自状态权威。

<a id="2-总体链路与职责"></a>
## 总体链路与职责

```text
PG Query / 其他前端结构
    → frontend adapter（语法/身份/方言映射）
    → DuckDB SQLStatement / QueryNode
    → DuckDB Planner::CreatePlan（绑定、规划及去关联）
    → Planner::Optimize（按分布式策略选定的优化）
    → 保留 ColumnBinding 的 DuckDB LogicalOperator 图
    → cspark 分布式策略、属性满足和 Fragment/Exchange
    → RDD / Stage / Task + DuckDB 原生逻辑片段
    → Worker 重建固定来源与输入绑定
    → DuckDB 局部优化、ColumnBindingResolver、PhysicalPlanGenerator
    → 局部执行、候选输出 → 既有验收与 Attempt 选择
```

| 所有者 | 职责 | 不承担 |
|---|---|---|
| PG 集成层 | 协议/会话、原始权限和缓存依赖、参数、Describe、Portal | 业务表计算和全局优化 |
| frontend adapter | 外部节点到 DuckDB 查询构造、身份和显式兼容映射 | 第二套 Analyzer、去关联、聚合分解和 Join 优化 |
| DuckDB 规划桥接 | 规划上下文、来源元信息代理、绑定/定型/去关联、关系优化、原生 codec 封装 | 全局有效输出、调度与业务提交 |
| cspark 分布式规划 | 分布与排序要求/保证、成本、Exchange、切片、状态合并资格、字段关联 | 重写通用函数绑定和局部算子执行 |
| Worker/DuckDB | 固定端口绑定、本地物理规划、执行、资源和取消 | 修改全局来源或独立选择有效 Attempt |

公共 Analyzer 在此方案中指 DuckDB Binder/Planner 及窄的兼容校验封装，
不是新建的完整 cspark 分析器。兼容层登记 PG 例外，不复制普通类型推导公式。

## 优化职责与规划顺序

优化按语义和物理契约归属，不按最终少了多少 Stage 决定实现位置。

| 优化事项 | 主要负责层次 | 下层交接与约束 |
|---|---|---|
| 区分 SQL 排序要求与 PG 算法的物理顺序 | PG→C++ adapter 语义交接 | 保留 SQL ORDER BY、LIMIT/OFFSET、窗口及求值边界，不把 PG 排序聚合等算法附带顺序自动升级为全局 Sort；后端不能无证明删除已声明的语义排序 |
| Join 顺序、列裁剪、投影组合与关系等价改写 | C++ 逻辑关系优化 | 保留字段、类型/NULL、行袋、作用域及错误求值契约，向物理规划提供可选关系形状 |
| Hash/Broadcast Join、聚合 partial/merge 与分组集执行方式 | Dataset 物理规划 | 选择实现并给出输入要求、输出保证和成本依据；ROLLUP 等可先按语义展开，分发方式由物理规划决定 |
| Filter/Project/Join/聚合等的物理属性传播、Shuffle/Gather 满足判断 | Dataset 物理规划 | RDD 检查实际 Split、桶数、类型/Hash 规则与分区映射，落实选定依赖；未知时维持必要交换 |
| 已有 Exchange 或独立执行子查询输出的等价复用 | Dataset 物理计划准备 | 在独立执行/发布边界已经确定后识别等价，保留消费字段映射、参数和结果生命周期；RDD/Stage 引用同一生产者，不为任意重复子图新建物化边界 |
| 具体分区映射、依赖展开与 Exchange 输出规格 | RDD 分区规划 | 落实上层方案并检验覆盖和共同分区兼容，不再独立搜索 Join 策略或维护关系级属性规则 |
| Stage 切分、Task 派发、输出选择和重算 | 既有 Stage/调度/恢复链路 | 使用选定分区图及现有 Attempt/generation 权威，不为减少 Stage 改变全局输入域或输出发布语义 |

执行前的主要顺序为：adapter 交付语义 → C++ 关系改写 → Dataset 选择物理实现并推导属性 → 满足输入分布要求并确定必要 Exchange → 在已有独立边界做等价复用 → RDD 具体化及兼容校验 → Stage/Task。实现可以在现有链路中迭代这些步骤，不要求新建相同职责的并行图；RDD 必须发现并反馈具体化与上层保证不一致的情况。

运行时统计通过 Master AQE 反馈到剩余物理计划；初始广播、分布满足和复用不能全部推迟到调度时处理。统计估计、可复用输出身份与实际 Attempt 输出选择仍是三种不同事实。

<a id="optimizer-rbo-cbo-aqe"></a>
## RBO、CBO 与 AQE 的有界推进

<a id="8-生命周期失败与-aqe"></a>
## 生命周期、失败与 AQE

规划上下文按一次分析/编译拥有，参数未解析时仅提供固定签名，不宣称已生成可执行计划。
绑定/优化/codec 失败不提交 Task；异常与取消释放连接、事务及中间计划，不改共享会话设置。
Worker 仅在本次有效输入完整绑定和输出校验成功后发布候选；计划重建失败、状态类型不匹配、
来源变化和执行错误均不能变成空结果或成功。

保持现有 Task/Attempt/generation、Manifest、Shuffle 丢失重算和迟到事件围栏；
不把 DuckDB 本地事务变成业务表提交权威。固定原生片段可以在新 Attempt 的新上下文中重建，
但不能复用上次进程的绑定指针或未选中输出。

AQE 首先仅修改未派发分区、Exchange 读取布局及可证明兼容的物理策略；若要重新运行
原生关系优化，必须建立新修订的字段/来源映射并保留已选物化结果边界。
统计只能来自当前有效输出；原生逻辑节点 ID 不授权结果复用。
master 重启后的查询接续属于未实现目标；状态权威、持久化及接管机制须另行设计。

<a id="10-设计验证要求"></a>
## 设计验证要求

验证应覆盖绑定与字段身份、跨实例片段重建、来源和端口完整性、聚合状态、全局顺序、PG 参数/Describe/Portal/权限，以及失败与取消的生命周期。关闭可选优化仍须完成必要降低并生成合法计划。代表查询成功不能替代这些合同的正反例；实际测试选择按[测试规则](../testing/README.md)。
