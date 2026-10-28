# 开发进展

更新日期：2026-10-28。本页维护当前工作、已知阻塞与近期证据入口；能力细节见[能力矩阵](capabilities.md)，后续依赖见[路线图](roadmap.md)。历史任务的收尾指令保存在对应记录，不作为新任务授权。

## 当前工作

SQL 基础能力已按 `2729db7` 阶段性合入，原持续目标已暂停；当前 LocalPlan 最高 v69。窗口需求域、子查询/CTE、表达式类型和受控扩展的进度见[任务清单](sql-foundations.md)、[八项收口审计](sql-foundations-closeout.md)、[能力矩阵](capabilities.md)与[固定制品证据](../work-items/sql-foundations.md)；阶段性提交不表示总目标完成。

文档职责与目录整理已完成，只修改文档和引用；检查与证据保留见[整理记录](../work-items/documentation-reorganization.md)，没有新增运行能力或新引擎验收。随后补齐了四条阅读路径、当前协议说明与部署排查入口，见[阅读路径整理记录](../work-items/documentation-reading-paths.md)。既有 Exchange/框架优化批次已分别收尾；SQL 基础能力保留上述清单中的剩余缺口；本轮公共关联域/窗口消费已单独授权，原持续目标不恢复。

Dataset 物理属性、完整生产等价及兼容桶 Exchange 复用、独立编译开关和初始自动 MapJoin 已合入；新增三项规则默认关闭。来源验收及本次集成边界见[集成记录](../work-items/q14-q64-optimizer-main-integration.md)，使用见[优化开关手册](../guides/deployment/cluster.md#优化开关使用手册)。

## 当前实现与主要缺口

| 领域 | 当前结论 | 依据与剩余边界 |
|---|---|---|
| 计算主链路 | PG→adapter→C++ 关系优化/分布式规划→Dataset/RDD/Stage/Task→Worker/DuckDB | [设计](../design/README.md)、[框架交付](../work-items/dataset-rdd-framework.md)；不代表完整 Spark 迁移 |
| SQL 与类型 | 公共类型 19 种；LocalPlan 最高 v69；有界子查询、共享 CTE、空关系、窗口和白名单函数已有对应范围接入 | [能力矩阵](capabilities.md)；一般 Apply/UDF、未开放类型和聚合窗口帧仍有缺口 |
| 分布与复用 | Hash/Range、保守 Exchange 语义复用和精确单键分布沿用已有交付 | [复用集成](../work-items/exchange-reuse-main-integration.md)；已补齐有界 Dataset 属性推导与 opt-in 复合 Hash 沿用；一般属性/成本选择仍有缺口 |
| 调度与 AQE | 共享任务调度、恢复、默认开启及显式关闭 AQE 已接通 | [框架集成](../work-items/framework-overhead-integration.md)；物理多机、HA、容量需独立验证 |
| 性能分析 | Q14/Q64 计划优化及 SQL 框架开销专项已收尾 | [计划收尾](../work-items/q14-q64-exchange-closeout.md)、[框架集成](../work-items/sql-framework-main-integration.md)；本机固定输入证据不外推生产收益 |

本次合并的冲突处理、静态/构建检查与未验证组合见[SQL 基础能力集成记录](../work-items/sql-foundations-main-integration.md)。

## 验证边界

原始 TPC-DS **99/99 分批累计正确**，来自 7 份报告、5 个 binary 版本；原始 SQL 摘要、数据 manifest 与精确比较标准一致。这不是最新组合制品一次完整回归，也不是默认 20 秒内 99/99。累计证据见[收尾记录](../work-items/architecture-evolution.md#regression-means-v37)与逐条审计路径 `runs/sql-capabilities-cumulative-closeout/correctness-audit.json`（本工作树未保留）。

最近一次完整原始 99 整批运行时为 `3117538`，默认 20 秒 78/99，同制品 Q88 延长后累计 79；其旧 CTE 门禁后来已补齐，不能作为当前拒绝范围。详见[历史整批审计](../work-items/architecture-evolution.md#sql-capabilities-final)。

各集成记录属于不同制品，结果不能拼接成当前全仓通过：

| 集成 | 实际证据 |
|---|---|
| [框架开销与 AQE](../work-items/framework-overhead-integration.md) | 主检查 68/68、metadata 2/2、AQE 关闭恢复 19/19 |
| [Shuffle](../work-items/shuffle-main-integration.md) | 主检查 62/68，6 项期限/RPC 失败未复验；metadata 2/2 |
| [类型](../work-items/type-main-integration.md) | 构建、模块边界和注册检查；复用来源验收，未重跑引擎/性能 |
| [算子扩展](../work-items/operator-extension-main-integration.md) | 构建与静态检查；未跑组合引擎回归 |
| [SQL 框架](../work-items/sql-framework-main-integration.md) | 来源验收复用、trace 与复现制品；集成未重跑测试 |
| [Exchange 复用](../work-items/exchange-reuse-main-integration.md) | 来源范围证据与静态检查；不代表新整批或性能回归 |

所有更早的逐版本状态、反例、未合入实验和收尾过程保留在[开发历史快照](../history/development-snapshot-2026-10-27.md)及[工作项索引](../work-items/README.md)。


2026-10-28公共关联域与窗口消费的有限实施，见[工作项](../work-items/sql-domain-adoption.md)；其授权和验证独立于原已暂停持续目标，不因本轮推进恢复该目标。
