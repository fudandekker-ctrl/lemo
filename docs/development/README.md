# 开发进展

更新日期：2026-10-28。本页维护当前工作、已知阻塞与近期证据入口；能力细节见[能力矩阵](capabilities.md)，后续依赖见[路线图](roadmap.md)。历史任务的收尾指令保存在对应记录，不作为新任务授权。

## 当前工作

adapter/master 边界迁移按单一切片推进：首个纯等值非聚合标量子集导出 BoundPlan v6，由 master 做必须的语义降低；其他旧转换仍保留。当前实施和实际验证状态见[迁移记录](../work-items/adapter-master-boundary.md)，不宣称第一项整体完成。

SQL 基础能力已按 `2729db7` 阶段性合入，原持续目标已暂停；当前 LocalPlan 最高 v69。窗口需求域、子查询/CTE、表达式类型和受控扩展的进度见[任务清单](sql-foundations.md)、[八项收口审计](sql-foundations-closeout.md)、[能力矩阵](capabilities.md)与[固定制品证据](../work-items/sql-foundations.md)；阶段性提交不表示总目标完成。

文档职责与目录整理已完成，只修改文档和引用；检查与证据保留见[整理记录](../work-items/documentation-reorganization.md)，没有新增运行能力或新引擎验收。随后补齐了四条阅读路径、当前协议说明与部署排查入口，见[阅读路径整理记录](../work-items/documentation-reading-paths.md)。既有 Exchange/框架优化批次已分别收尾；SQL 基础能力保留上述清单中的剩余缺口；本轮公共关联域/窗口消费已单独授权，原持续目标不恢复。

当前分支新增首个 RBO 切片：Filter 合并、InnerJoin 谓词下推、列需求传播与有界规则重排，四项编译规则默认开启。设计及限制见[关系规则设计](../design/data-description.md#首个-rbo-规则切片)，制品与验证状态见[RBO 首片记录](../work-items/rbo-first-slice.md)。随后已接入显式来源列统计和 Project/Filter 估计，见[统计切片](../work-items/source-statistics.md)；本轮有界估计与成本/AQE 增量见下文；一般 CBO 和 AQE 重优化仍待后续。

随后处理首片范围回归中的五项既有失败：完整域 Narrow 读取的计划校验，以及自连接/diamond/恢复测试对旧图形的固定断言。修复范围和组合制品验收见[既有失败修复](../work-items/existing-five-failures.md)；首片18/23记录保留为历史制品证据。


Dataset 物理属性、完整生产等价及兼容桶 Exchange 复用、独立编译开关和初始自动 MapJoin 已合入；初始自动 MapJoin 默认开启，投影规范化和复合 Hash 沿用默认关闭。来源验收及本次集成边界见[集成记录](../work-items/q14-q64-optimizer-main-integration.md)，使用见[优化开关手册](../guides/deployment/cluster.md#优化开关使用手册)。

本轮按用户授权持续推进 RBO/CBO/AQE：已实现 opt-in 重复 Sort 清理、InnerJoin/Aggregate 等有界估计、初始 Hash/Broadcast 成本比较、AQE 子规则控制和 opt-in 稀疏广播抑制。工作基线、开关、源码对照与实际验收统一见[优化器推进](../work-items/optimizer-rbo-cbo-aqe.md)。后续有界NULL/范围/outer估计和Join顺序搜索见[本轮记录](../work-items/optimizer-estimates-order.md)；完整Join搜索、直方图、通用AQE重规划和性能收益仍未宣称完成。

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

统计基础优先完善：默认本地页脚低成本采集、独立未知与来源标记、信息不全时的证明/估计及成本回退，见[统计信息策略](../reference/optimizer-statistics.md)和[本轮交付](../work-items/statistics-information-policy.md)。高成本全袋分析仍需显式开启。

优化器框架与策略分开推进：本轮完成[RBO/CBO/AQE源码审计与13条代表查询估计对照](../work-items/optimizer-framework-audit.md)，未新增生产策略；框架优先级和后续验收见[框架参考](../reference/optimizer-framework.md)。

规则执行与诊断框架已推进：三阶段、统一内置逻辑描述、预算/停止原因、有界事件及强制校验，未扩展具体策略。契约见[框架参考](../reference/optimizer-framework.md#规则执行与诊断契约)，实际验证见[交付记录](../work-items/optimizer-rule-execution.md)。

CBO候选框架已接入纯Hash/Broadcast评估、统计前提/成本单位/接受拒绝原因及原Join顺序搜索的有界汇总，策略/模型/阈值保持原范围。见[候选契约](../reference/optimizer-framework.md#cbo候选决策与诊断契约)与[实际验收](../work-items/cbo-candidate-decisions.md)。

AQE候选、核验与激活诊断已接入，保持原策略/优先级，补充有界事件、阶段结果与独立advisory文件；不声称原子安装或以诊断重放。契约见[master参考](../design/master.md#aqe-候选核验和激活诊断)，验证见[本轮记录](../work-items/aqe-candidate-lifecycle.md)。


2026-10-28公共关联域与窗口消费的有限实施，见[工作项](../work-items/sql-domain-adoption.md)；其授权和验证独立于原已暂停持续目标，不因本轮推进恢复该目标。
