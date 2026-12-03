# 查询规划总览

本文维护查询规划的阶段、决策权与交接，连接[系统架构](README.md)、[数据模型](data-description.md)和[分布式物理计划](physical-plan.md)。具体 DuckDB 接入归[内核参考](../reference/planning-kernel.md)，协议编码、源码位置、支持范围和验证方法分别归协议、模块参考、能力矩阵和测试文档。

## 阅读顺序

1. 本页：理解从 PG Query 到 Worker 的阶段和职责。
2. [数据描述与规划模型](data-description.md)：字段身份、计算域、分布要求与保证。
3. [物理计划](physical-plan.md)：共同模型，再按算子、编译或自适应专题深入。
4. [内核集成](../reference/planning-kernel.md)、[优化规则](../reference/optimizer-framework.md)、[统计](../reference/optimizer-statistics.md)及[扫描](../reference/scan-planning.md)：按实际实现问题查阅。

<a id="1-决策与范围"></a>
## 决策与范围

默认入口采用 [C++ Spark 规划框架 + DuckDB 计算语义](planning/spark-framework.md)：SELECT 与写入语句的输入查询共用 Catalyst LP、关系优化、Planner、物理准备和 RDD 编译。具体支持范围与剩余迁移见[迁移计划](../development/roadmap.md#spark-framework-migration)，不由默认入口推导完整 Spark 算子覆盖。

PG 在 analyze/rewrite 后交付 NativeQuery 和独立 SourceBinding，保留权限、参数、缓存、Describe 与 Portal。DuckDB 提供函数、类型和表达式语义绑定及 Worker 局部计算；全局关系与分布式选择归 C++ Spark 链。通用 transport、调度器和 PG core 不依赖 DuckDB 内部类。

显式 `--planning-engine duckdb` 对普通查询和写入输入选择既有 DuckDB QueryNode/Binder/Planner/Optimizer 兼容链；不在 Spark 能力拒绝后自动切换。Describe 和写目标准备仍可调用固定 DuckDB 分析／定型服务，不因此取得全局查询规划权威。

<a id="2-总体链路与职责"></a>
## 总体链路与职责

```text
PG Query / 其他前端结构
    → owned NativeQuery / SourceBinding
    → Catalyst LP（DuckDB 计算语义绑定）
    → Spark 关系优化 → SparkPlan → 必要物理准备
    → RDD / Stage / Task + DuckDB 原生逻辑片段
    → Worker 固定输入绑定、DuckDB 局部优化与执行
    → 完整候选 → 既有 Attempt 选择
    → 查询结果交付，或表输出交接 → Catalog/TM 提交确认
```

| 所有者 | 职责 | 不承担 |
|---|---|---|
| PG 集成层 | 协议/会话、原始权限和缓存依赖、参数、Describe、Portal | 业务表计算和全局优化 |
| frontend adapter | 外部节点到 owned 查询表示、身份和显式兼容映射 | 全局关系优化或执行 |
| C++ Spark 规划 | LP 完整性与必要降低、关系优化、实现选择、物理属性和 RDD 编译 | DuckDB 局部计算或表提交 |
| DuckDB 语义桥接 | 类型、函数、表达式和聚合状态绑定 | 默认查询的全局关系结构和 Join 顺序 |
| Worker/DuckDB | 固定端口绑定、本地物理规划、执行、资源和取消 | 修改全局来源或独立选择有效 Attempt |
| 写入适配／Catalog/TM | 固定目标、完整选中输出交接和原生提交确认 | 重算 SQL 或把 Task 成功当成表提交 |

写入输入保持静态执行策略，不安装读查询的 source AQE／结果 action。Range 采样及子查询准备通过 QueryService 的同一 PlanningJobExecutor 执行；准备 Job 只产生查询输入，不能获得表输出或提交职责。表 action 的终态及验证边界见[受管写入交接](managed-tables.md#与前端计算的交接)。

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
