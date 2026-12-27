# 研发入口

[PG 前端和 Spark SQL 本地 CLI](../guides/sql.md) 将类型化查询交给 C++ master 规划和调度，由 Worker 内的 DuckDB 执行。支持范围与未实现目标分别由能力矩阵和所属设计维护，本页只提供导航。

| 阅读目标 | 正文入口 |
|---|---|
| 当前支持哪些 SQL、类型与组合，有哪些限制 | [能力矩阵](capabilities.md) |
| 当前职责、正确性合同与模块交接 | [标准设计](../design/README.md)和[模块参考](../reference/modules.md) |
| 后续方向、依赖与验收条件 | [路线图](roadmap.md) |
| 如何扩展算子 | [扩展指南](extending-operators.md) |
| 如何验证当前制品 | [测试规则](../testing/README.md)与[Runner](../testing/runner.md) |


模块直接 UT 完善任务从[统一标准与模块待办入口](../testing/README.md#module-ut-tasks)开始；各模块当前基线和状态沿用统一事项总览的 `EPIC-MODULE-UT`，不在本页维护副本。

## 已知问题入口

类型支持矩阵、公共列扩展与跨模式Shuffle一致性的待核实项见[类型交接待办](../design/types.md#type-boundary-followups)，分类和状态只在该owner维护。

本节仅链接问题正文，不复制分类、处理状态或源码结论；不是全仓问题清单或覆盖完成声明。归属与退出规则见[文档维护约定](../README.md#问题归属与生命周期)。

以下是活动待办导航，每项分类、状态、基线和下一步只在链接正文维护。顺序用于阅读，不构成修复排期；既有项更新证据，不作为新增缺陷重复计数。

| 问题 | 唯一正文 |
|---|---|
| PG INSERT 目标列的 NUMERIC 隐式转换 | [前端待核查](../reference/frontend.md#insert-target-projection-followup) |
| 查询结果获取 | [PG 单批预取](../design/frontend.md#pg-result-prefetch)、[Web 按需预览](../design/frontend.md#web-result-preview) |
| 集合查询历史失败的字段身份与空输入证据 | [RDD 证据边界](../reference/rdd-core.md#generic-set-scope-producer-occurrence) |
| 子查询约束的日期广播裁剪 | [Runtime Filter 待办](../reference/optimizer-framework.md#runtime-filter-subquery-partition-pruning) |
| 共享周聚合的日期分区裁剪 | [Runtime Filter 待办](../reference/optimizer-framework.md#runtime-filter-shared-aggregate-partition-pruning) |
| 受管分区裁剪的性能与恢复验证 | [Runtime Filter 验证待办](../reference/optimizer-framework.md#runtime-filter-partition-pruning-validation) |
| 真实派发吞吐与千 Worker 提交超时 | [master 调度](../design/master.md#dispatch-scale-rpc-timeouts) |
| 慢目录描述和同表等待对 RPC 容量的影响 | [元信息服务](../design/metadata.md#metadata-description-lock-blocking) |
| 受管内表 V1 的恢复、长期验证及扩展待办 | [内表后续项](../design/managed-tables.md#managed-iceberg-v1-followups) |
| 规划取消与来源获取退出 | [master](../design/master.md#planning-cancellation-cooperation) |
| local/cluster 来源准入策略的剩余范围 | [master 结果存储](../design/master.md#result-storage-modes) |
| 共享输入读取执行器的剩余成本与生产验证 | [Shuffle 输入准备](../design/worker.md#shuffle-prefetch-thread-creation) |
| Writer 与外围资源额度 | [Worker](../design/worker.md#writer-output-budget) |
| 槽位均衡与计算成本差异 | [master 调度](../design/master.md#placement-bias) |
| 调度等待诊断与本地额度 | [master 调度](../design/master.md#scheduling-wait-diagnostics) |
| 查询调度公平性 | [master 调度](../design/master.md#query-scheduling-fairness) |
| 多查询候选重建成本 | [master 调度](../design/master.md#offer-candidate-rebuild) |
| Shuffle 写出耗时细分与性能优化 | [Shuffle 后续专项](../design/execution/shuffle.md#shuffle-write-cost-breakdown) |
| Q4规划容量未复核 | [Shuffle](../design/execution/shuffle.md#shuffle-q4-plan-capacity) |
| Shuffle 读许可公平性 | [Shuffle](../design/execution/shuffle.md#shuffle-read-fairness) |
| 派生值作混类型 Join 键的范围证明 | [物理规划](../design/planning/operators.md#mixed-decimal-join-range-proof) |
| 大 OFFSET 候选规模 | [物理规划](../design/planning/compilation.md#topn-offset-amplification) |

远端结果发布前的串行租约 RPC 属于过渡实现，用户已明确[暂不修复](../design/master.md#remote-result-prepublication-rpcs)，不列入自动选题；目标方向见[结果存储模式](../design/master.md#result-storage-modes)。

其他未逐项复核的问题仍见 [master 分配路径](../design/master.md#分配路径问题与验证边界)、[Worker 执行路径](../design/worker.md#执行路径问题与待验证项)和 [Shuffle 问题](../design/execution/shuffle.md#shuffle-代码问题与待验证项)；此表不代表全仓库存。

## 验证边界

源码接通、测试场景存在和实际运行通过分别判断。引用历史测试时，按报告中的制品身份、场景和实际结果限定结论。[能力矩阵](capabilities.md#验证边界)说明证据限制；本页不重复能力表、静态核对历史或实验结果。验证当前制品需按受影响行为选择场景，文档检查只验证文档规则和本地链接。
