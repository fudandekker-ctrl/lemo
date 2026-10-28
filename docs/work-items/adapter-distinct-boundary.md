# 关联 COUNT DISTINCT 的 master 迁移

2026-10-28，基线4affb7e，同worktree前两片尚未提交。继续用户明确的adapter翻译定位，仅迁移根单表或已准入外层INNER JOIN投影的单层、单表RHS、直接等值关联、无分组COUNT(DISTINCT 单直接列)。不开放计算参数、FILTER、HAVING、多参数或一般分组。旧路径范围继续保留。

## 实现及不变量

PG仅扩大语义准入，沿已有Aggref/C描述导出DISTINCT；公共v6共享检查只开放Count的distinct，CountStar和MIN/MAX distinct仍不准入此片。master Candidate保留distinct到生成的按键Aggregate，存在标记和缺组0沿前片CASE合同。没有生成另一套adapter去重改写，没有新增wire字段、执行算子或恢复权威。

已沿调用链核对：`pg_operator_graph.cpp::aggregate`按kind/argument/distinct区分状态；`supports_partial_merge`明确对distinct返回false；`relational.cpp`对完整聚合按第一分组键Hash分发，确保每个完整复合组位于单一分区，不能将局部COUNT结果求和；Worker `local_plan.cpp`原生绑定AggregateType::DISTINCT。复用这些已有实现，不改全局去重算法或Worker职责。

## 实际固定上游证据

- Spark4.0.1 commit29434ea766b0fc3c3bf6eaadb43a8f931133649e：前片DecorrelateInnerQuery聚合分组/存在标记/空输入默认值；本片读取`RewriteDistinctAggregates.scala`的distinct分组、去重层及二次聚合（普通COUNT默认值保护），以及`SubquerySuite.scala` SPARK-42346独立标量COUNT DISTINCT回归。采用按完整组保持distinct语义及空输入0，不迁移多distinct组Expand机制；本项目已有完整分组原生执行足够，无需新机制。该上游测试不直接覆盖本项目关联形状。
- PG17.4 `nodeAgg.c`开头DISTINCT/ORDER BY输入去重及不支持普通partial的说明，`process_ordered_aggregate_single`按相等性跳重复/NULL，以及前片build_subplan参数绑定合同；保持权限、绑定和结果类型。
- DuckDB2.0.0前片固定归档`flatten_dependent_join.cpp::PushDownAggregate`保留聚合表达式、加关联分组及空输入标记。局部去重实际仍交给既有原生Binder，不宣称迁移DuckDB全去关联算法。未运行上游测试，未审计全部distinct物理实现。

## 验证范围

最终前准备全部消费者构建、Python、diff、模块和注册检查；沿前片9项选择：module_boundaries、pg_adapter、bound_subquery、bound_plan、pg_scalar_boundary、pg_correlated_subquery、pg_scalar_consumers、pg_deferred_scalar、pg_domain_adoption。共享语义准入及lowering改变，选择codec/优化关闭、真实PG交接、旧复杂范围及需求边界；未改运行时，复用既有selected/restart-lineage/budget恢复模式，不全跑调度恢复矩阵。

单元观察编码往返、distinct不丢、禁止partial及关闭可选优化的编译。PG增加四种直接列类型的匹配/空输入/部分匹配，重复标签、全NULL、NULL键、外层JOIN重复；旧计算参数distinct继续旧路径。新增保存distinct图在PG停止后走原3恢复模式，验证不可变保存图及分区输出恢复。最终9/9通过，139.57秒；JUnit final.xml及final.log已保存。PG累计51条聚合SQL加一条专门去重保存图对照，distinct图的selected/restart-lineage/budget三模式通过，四类保存图共12恢复模式通过；证据runs/pg-resident-239skj4j/。全部消费者构建、Python编译、注册9项逐一检查、局部文档链接和diff检查通过。验收前后源码与二进制SHA相同。未跑全仓、上游测试或物理多机。

源码和制品/注册/日志位于runs/adapter-distinct-boundary/。不据此宣称全量adapter只翻译；分组、HAVING、一般聚合计算、嵌套共享和有序切片仍待迁移。未提交、未推送。

## main 集成核对（2026-10-28）

将分支最终提交 `f0ca8f1` 合入 main，集成前 main 为 `1f8692e`。保留 main 的私有 PG 编译器退役、测试覆盖迁移、内存执行态及 Worker 原生计算改动。冲突处理保留新旧两个 resident 专项入口及其标签，不恢复私有 PG debug 环境注入；master 设计沿 main 内存执行态说明追加失败诊断留存合同，不恢复历史持久链设计。

本轮读取分支工作项及原始结果：最新 DISTINCT 专项 JUnit 9项无失败、Gather 1项无失败、统计估计4项无失败，以及首片最终汇总30/30和失败诊断 results.json 4/4。原始证据仍在 architecture-boundaries worktree 的 runs/ 下，未移动或清理；这些属于各分支制品，不拼接成合并制品验收。上游源码依据沿各 owning 工作项，本次未重新审计上游实现。

按用户明确要求，本轮不构建、不运行测试。仅检查合并差异、冲突标记、Python语法及新增测试注册/标签静态一致性；一次临时检查误把6类标签数量写为7，修正检查后通过，未改产品代码。合并制品与 main 既有优化的运行时交互尚未重新验证。保留其他未提交工作，不推送。
