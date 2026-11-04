# 工作项与验证证据索引

本目录只保留仍有独立阅读价值的源码机制对照、设计取舍和问题分析。有效结论归入设计、参考或指南；旧计划、重复集成摘要及测试计时流水账被覆盖后可以删除，不要求逐次归档。

当前架构见[设计](../design/README.md)，支持范围见[能力矩阵](../development/capabilities.md)，后续依赖见[路线图](../development/roadmap.md)。剩余记录中的提交、试验与环境描述只属于其固定基线，不是当前制品或生产可用性的证明。`runs/` 是开发运行材料，不是本目录或产品文档必须长期维护的附件库。

- [原生共享计算与多输出 Task](native-task-multi-output.md)
- [原生状态 I/O 按类型替换](native-state-io-columnar.md)
- [原生末端 RangeSort 迁移方案](native-range-sort.md)
- [内部通信统一迁移到 gRPC](grpc-transport.md)
- [Q23 标量 Cross Join 广播与裁列](q23-scalar-cross-broadcast.md)
- [Q75 保留侧 Inner/Left Join 重关联](q75-left-join-reassociation.md)

- [万级组群机制与固定Spark源码对照](large-cluster-membership.md)

- [main 全量测试与遗留断言修复](full-regression-fixes-20261028.md)

- [统一测试入口与隔离准备](test-runner-20261028.md)

- [Worker 原生计算与输出校验边界](worker-native-validation-20261028.md)

- [有预算的单列常见值采集与等值估计](common-value-statistics.md)

- [Gather 保留与消除的完整输入合同核对](gather-input-contract.md)

- [删除主动扫描补齐来源统计](remove-scan-statistics-20261029.md)：保留元信息、已有统计及执行期实际统计。


## 前端与 SQL 接入

- [TPC-DS 99 三机基线与多文件输入绑定优化](tpcds99-sf10-main-20261029.md)

- [测试资源隔离与全局串行约束审计](test-resource-isolation-20261029.md)

- [resident 专项夹具与公共检查去重](resident-fixture-speedup-20261029.md)

- [PG 全仓观察后的标量断言修正与目录连接观测](pg-regression-observations-20261029.md)

- [adapter 全量关系职责迁移：实现、验证与基线失败记录](adapter-semantic-migration.md)
- [TPC-DS 本地小数据覆盖与缺口分析](tpcds-small-audit-20261028.md)

- [普通COUNT/MIN/MAX关联标量的master迁移](adapter-aggregate-boundary.md)

- [adapter 剩余职责清单与外层INNER JOIN标量迁移](adapter-join-boundary.md)

- [adapter 到 master 的关系改写职责迁移：调用链与最小契约提案](adapter-master-boundary.md)

- [预计/实际反馈关联](optimizer-estimate-actual-feedback.md)

- [RPC 超时修复与优化器策略审计](transport-reuse-and-strategies.md)

- [查询失败与AQE诊断在清理后的有界留存](aqe-failure-retention.md)

- [AQE候选、核验和激活诊断](aqe-candidate-lifecycle.md)

- [CBO候选决策与诊断](cbo-candidate-decisions.md)

- [规则执行与诊断框架](optimizer-rule-execution.md)

- [优化器框架审计与估计对照](optimizer-framework-audit.md)

- [首个 RBO 切片：Filter、列需求与 InnerJoin 规则重排](rbo-first-slice.md)
- [首片五项既有失败修复](existing-five-failures.md)
- [统计信息清单、低成本采集及未知回退](statistics-information-policy.md)
- [来源统计与 Project/Filter 估计](source-statistics.md)
- [RBO/CBO/AQE 优化器推进](optimizer-rbo-cbo-aqe.md)
- [NULL/范围/外连接估计与有界Join顺序](optimizer-estimates-order.md)

- [SQL 公共关联域与窗口消费](sql-domain-adoption.md)

- [P01：PG 前端接入最小实验](P01-pg-frontend.md)
- [P01 实现结果](P01-result.md)
- [P02：最小公共计划契约与 PG 执行桥接](P02-result.md)
- [P04：PG 分组、多聚合和 HAVING](P04-result.md)
- [P05：PostgreSQL 常驻 frontend 实施记录](P05-resident-frontend.md)
- [P05：PostgreSQL 常驻 frontend 交付](P05-result.md)
- [P06：PG backend 业务执行入口替换](P06-frontend-modules.md)
- [P06：PG backend Portal 执行入口替换](P06-result.md)
- [P07：PG 已绑定参数到查询计划](P07-bound-parameters.md)
- [U01：本地 SQL 测试控制台](U01-result.md)
- [U02：Catalog 接入本地测试页面](U02-result.md)
- [U03：模块目录与单表 PG 前端统一](U03-result.md)
- [SchedulerBackend 查询关闭边界](backend-query-close.md)

## 关系规划、算子与类型

- [DuckDB 原生规划与跨实例片段首片](duckdb-native-fragment.md)
- [DuckDB 原生片段 Task v6 与两 Worker 交接](duckdb-native-network.md)
- [DuckDB 原生图的分布需求分析](duckdb-native-distribution.md)
- [原生 Hash Exchange 接入现有 Stage](duckdb-native-hash-stage.md)
- [完整原生逻辑图自动切分单 Join Stage](duckdb-native-auto-stage.md)
- [PG Query 接入 DuckDB 原生规划首片](pg-native-query.md)
- [原生 INSERT SELECT 与 Task23 表输出](native-insert-select.md)
- [原生流式整数生成器与 ProjectSet](native-generators.md)
- [原生固定来源扫描配置与 Task25 行范围](native-source-scans.md)
- [原生计划的自适应分区与能力门禁](native-adaptive-planning.md)
- [原生入口的安全 SQL UDF 展开](native-sql-udf.md)
- [原生 FETCH WITH TIES](native-with-ties.md)
- [原生前端生命周期与类型边界](native-frontend-lifecycle.md)
- [原生业务查询统一公共 Analyzer](native-analyzer-unification.md)
- [原生优化器配置](native-optimizer-options.md)
- [原生 Auto Join 策略](native-auto-join.md)
- [原生 Join 策略、Broadcast 与宽键](native-join-strategies.md)
- [PG 原生表达式与参数](pg-native-expressions-parameters.md)
- [PG 原生聚合与 Gather](pg-native-aggregate-gather.md)
- [PG 原生分组 Hash 完整聚合](pg-native-grouped-hash.md)
- [PG 原生分段聚合与状态合并](pg-native-partial-aggregate.md)
- [原生 Join 分布复用与完整聚合融合](native-exchange-reuse.md)
- [原生规划诊断、显式路径边界与只规划 Explain](native-planning-diagnostics.md)

- [M01：master 基础执行控制闭环](M01-result.md)
- [M02 实施进度与验证证据](M02-progress.md)
- [M02：类型化 master–worker 分布式计算](M02-result.md)
- [BLOB / PG bytea 类型接入](blob-type.md)
- [Dataset/RDD 固定图框架收敛](dataset-rdd-framework.md)
- [批处理 SQL 分布式执行主链路推进](distributed-batch-execution.md)
- [分布式计算框架收敛切片记录](distributed-compute-plan.md)
- [DuckDB 1.4.3 类型、计算与扩展机制源码梳理](duckdb-type-compute-source-review.md)
- [DuckDB 1.4.3 → 2.0.0 升级源码审计](duckdb-2-upgrade-audit.md)（[验证摘要](duckdb-2-upgrade-validation.json)）
- [已有 Exchange 的语义去重](exchange-semantic-reuse.md)
- [Converter、DOUBLE、表达式与 AVG](expression-types.md)
- [已有单键 Hash 分布满足](hash-distribution-satisfaction.md)
- [TINYINT / 无符号整数批量接入](integer-types.md)
- [JOIN USING / NATURAL 基础能力补齐](join-using-natural.md)
- [LAG / LEAD 基础能力与分支原始 LocalPlan v40](lag-lead.md)
- [组合式算子扩展与 TPC-DS 验证](operator-extension.md)
- [其他私有 PG 慢测试复用](private-pg-expansion.md)
- [Q14/Q64 执行计划比较与本次收尾](q14-q64-exchange-closeout.md)
- [排名帧与选首行转换](ranking-and-distinct.md)
- [Stage/Task/Worker 执行契约收敛](task-computation-contract.md)
- [TIME / TIMESTAMPTZ 批量类型接入](temporal-types.md)
- [TIMESTAMP 微秒无时区类型接入](timestamp-type.md)
- [Union 流式读取少行修复](union-streaming-fix.md)
- [UUID 类型纵向接入](uuid-type.md)

## 调度、Shuffle 与恢复

- [Task 主动状态同步与 Attempt 围栏专项](task-status-updates-20261029.md)

- [E01：DuckDB 资源配置与 Worker 预算切片](E01-executor-resources.md)
- [E01 实施与验证记录](E01-result.md)
- [E02：独立单机 Worker 与共享 DuckDB 实例](E02-result.md)
- [E03：Worker 薄管理层补齐](E03-result.md)
- [E04 Worker 资源策略与在线配置](E04-worker-resource-policies.md)
- [K01：常驻 Coordinator 与集群准入](K01-result.md)
- [M02：master–worker 分布式计算计划实施交接](M02-master-worker-compute.md)
- [R01 现有角色与公共基础整理](R01-result.md)
- [S01 实现交付](S01-result.md)
- [S01：Spark 基础调度正常执行链路](S01-spark-scheduling.md)
- [S01：有效选中结果的阶段统计](S01-stage-statistics.md)
- [S02：Spark 式事件恢复与 Stage Attempt 围栏](S02-event-recovery.md)
- [S03：统一有效输出跟踪](S03-output-tracker.md)
- [S04：Shuffle 文件实现的控制与数据交接首片](S04-shuffle-handoff.md)
- [S05 Worker 直接交换中间输出](S05-worker-exchange.md)
- [固定 DAG 分支、共享 Exchange 与恢复](fixed-dag-closure.md)
- [多查询推进与全局任务调度](global-task-scheduling.md)
- [master DAG 边界归位](master-dag-boundaries.md)
- [单机多进程闭环验收](multiprocess-closure.md)
- [计算输出与作业完成契约](output-completion-contract.md)
- [QueryService / Coordinator 终态交接](query-terminal-handoff.md)
- [算子分布与 Shuffle 补齐](shuffle-distribution.md)
- [Worker 与 DuckDB 的直接输出交接](worker-direct-output.md)
- [Worker 失联后的批量输出失效与按需补算](worker-output-loss.md)

## 表、元信息与存储

- [C01：自有 Catalog / 外部 Iceberg 与动态 PG 查询](C01-result.md)
- [C02：全 C++ Catalog/TM 单语句、单表闭环](C02-result.md)
- [C03 Catalog 首期管理](C03-catalog-management.md)
- [C03 Catalog 首期管理交付](C03-result.md)
- [F01 分区计算内核：实现映射](F01-design.md)
- [F01 分区计算内核](F01-result.md)
- [T01 内部 Parquet 表自有 transaction](T01-internal-transactions.md)
- [T02 常驻 PG 内部表读写](T02-resident-internal-tables.md)
- [T03 并发 append 自动重试](T03-append-retry.md)
- [T04 内部快照 manifest 分层与复用](T04-internal-manifests.md)
- [T05 Catalog 两层引用索引复用](T05-reference-groups.md)
- [本地 Iceberg/Hudi 外部目录交付](external-catalog.md)
- [Hudi 分布式原生 Writer 首片](hudi-distributed-writer.md)
- [统一元信息描述与内部 Iceberg 提供者](metadata-object-model.md)
- [开源表审查、直接读取与恢复补强](open-table-hardening.md)
- [开源表分支合并交接](open-table-merge-handoff.md)
- [开源表原型实施与验证](open-table-prototype.md)

## 性能与观测

- [查询执行态统一驻留内存](query-state-memory-only-20261028.md)

- [Q2 共享本地源读取与复测](q2-shared-local-source-20261028.md)



- [任务准备、结果选择与重复 RemoteTask 编码](framework-attempt-overhead.md)
- [查询全周期观测与 PG adapter 重复编码优化](framework-cycle-optimization.md)
- [旧版来源绑定减少逐列 Schema 重查](framework-legacy-binding.md)
- [Stage 完成职责：移除逐 Stage 全计划重查](framework-materialization-commit.md)
- [五条 SQL：Portal 准备复用 adapter 已生成对象](framework-portal-prepare.md)
- [执行定义的只读共享与修改边界](execution-object-sharing.md)

- [来源 RPC 完成通知与剩余框架耗时](framework-source-rpc-latency.md)
- [五条 SQL trace：统计收尾批量校验](framework-statistics-optimization.md)
- [Q14 / Q64 SQL 框架墙钟分解](q14-q64-framework-breakdown.md)
- [TPC-DS 99 SQL：AQE 开关与框架耗时诊断](tpcds99-aqe-timing.md)
- [SQL 中 Worker 实际执行占比：当前状态](worker-execution-share.md)

## 集成、验证与基线

- [Hudi COW 直接计划迁移（2026-10-28）](hudi-direct-plan-2026-10-28.md)

- [扫描测试直接计划迁移（2026-10-28）](scan-direct-plan-2026-10-28.md)

- [内部表测试直接计划迁移（2026-10-28）](internal-direct-plan-2026-10-28.md)

- [旧 frontend/Planner/网络测试取舍（2026-10-28）](legacy-test-retention-2026-10-28.md)

- [网络测试直接计划迁移（2026-10-28）](network-direct-plan-2026-10-28.md)

- [历史私有 PG 编译路径退役审计](private-planner-retirement.md)

- [表测试私有 Planner 复用提速（2026-10-28）](table-planner-speed-2026-10-28.md)

- [resident 来源绑定提速（2026-10-28）](resident-binding-speed-2026-10-28.md)



- [C03 / P07 合并验证](C03-P07-integration.md)
- [E04 main 集成与测试耗时优化](E04-integration.md)
- [B00：第一批分支基线](baseline.md)
- [Web 控制台与常驻服务观测：main 集成](console-observability-integration.md)
- [分布式批处理提交验证与修复](distributed-batch-validation.md)
- [文件下载连接复用及 main 回归修复](file-download-pooling.md)
- [五条 SQL：来源描述检查不再构造临时旧版计划](framework-source-validation.md)
- [P01/S01/E01 集成记录](integration-result.md)
- [DAG 边界 main 集成与网络测试提速](master-dag-integration.md)
- [元信息分支 main 合并](metadata-integration.md)
- [算子扩展 main集成](operator-extension-main-integration.md)
- [开源表与 Spark 调度 main 集成](table-scheduling-integration.md)
- [测试选择与慢网络测试拆分](test-selection.md)
- [TPC-DS 99 条基线与首项补齐](tpcds-baseline.md)
- [内部事务与 Worker 直接输出 main 集成](transactions-direct-integration.md)
- [Worker 输入预扫描移除：main 接入验证](worker-input-prescan-integration.md)

- [2026-10-28 优化器与 SQL main 整合](main-work-integration-20261028.md)：冲突组合、远端完整回归及本地合并记录。

- [Q2 NULL 转换验收误触发](q2-null-cast-acceptance-20261028.md)

- [Q2 MIN/MAX 小阶段合并](q2-minmax-coalescing-20261028.md)

- [关联 COUNT DISTINCT 的 master 迁移](adapter-distinct-boundary.md)

- [原生单源查询与聚合](native-single-source.md)：单源值合同、单 Stage 读取、两 Stage 聚合及验证边界。

- [原生全局排序与切片](native-order-limit.md)：完整 Gather 后 ORDER BY/Top-N/LIMIT/OFFSET，局部 Top-N 的保留边界。

- [原生局部 Top-N 候选](native-local-topn.md)：显式角色与 Task v11、完整 Gather 配对及候选行数验证。

- [原生 LEFT JOIN](native-left-join.md)：ON/WHERE、补 NULL、跨桶分组与优化后完整域回退。

- [原生 RIGHT/FULL JOIN](native-right-full-join.md)：两侧 NULL 扩展、跨桶分组、排序与完整域边界。

- [原生多来源 Join 树与递归 Stage](native-multi-join.md)

- [原生查询组合：派生表、CTE、去重和集合](native-query-composition.md)

- [原生查询组合的分布执行：去重、分支拼接与共享 CTE](native-composition-distribution.md)

- [原生窗口：排名、ROWS frame 与分区执行](native-window.md)
- [原生窗口帧：RANGE、GROUPS、EXCLUDE 与分数排名](native-window-frames.md)
- [adapter / 原生逻辑与分布式物理规划整体迁移](native-planning-completion.md)
- [原生公共类型字面值与 Portal 参数](native-types-parameters.md)
- [原生基础算术与公共标量函数](native-scalars.md)
- [原生 Join 完整输入域与非 Hash 执行](native-complete-join.md)
- [原生固定对象来源](native-object-sources.md)
- [原生 INTERSECT / EXCEPT 集合运算](native-set-operations.md)
- [原生聚合表达式：DISTINCT、FILTER 与统计聚合](native-aggregate-expressions.md)
- [原生 GROUPING SETS、ROLLUP、CUBE 与位图](native-grouping-sets.md)
