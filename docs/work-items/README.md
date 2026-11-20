# 专项源码分析与设计取舍

本目录保留现行责任文档无法完整容纳的固定上游源码对照、机制差异、设计理由和有解释价值的反例。阶段计划、分支授权、重复集成摘要及已被覆盖的进度记录不形成长期台账；旧版本由 Git 追溯，不另建删除清单或快照。

先读[设计](../design/README.md)、[能力矩阵](../development/capabilities.md)和[测试规则](../testing/README.md)，再按问题查下列专题。专题内必要的固定源码与具名证据只适用于对应范围，不代表当前 HEAD 通过；其中退役的命令、接口和限制不得作为当前操作指南。忽略的 `runs/` 目录不保证仍可访问，不能仅据文档中的路径声称原始报告已经重新核验。

问题身份、分类、处理状态和有效结论由对应 owner 的问题节维护，归属及退出遵守[问题生命周期](../README.md#问题归属与生命周期)。本目录仅在需要独立源码对照或复杂取舍时承载详细分析，不为每次巡检新建工作项；roadmap 链接 owner 的方向与依赖，单次巡检覆盖报告不在这里累积。

- [算子与分布式执行源码审查（基线 6ec2f6bf，含后续核查规划）](operator-review.html)

## 原生查询、语义与类型

- [Saved BoundPlan 故障夹具对齐](adapter-recovery-fixture.md)
- [adapter 与 master 职责迁移的源码对照](adapter-semantic-migration.md)
- [BLOB / PG bytea 类型接入](blob-type.md)
- [Converter、DOUBLE、表达式与 AVG](expression-types.md)
- [TINYINT / 无符号整数批量接入](integer-types.md)
- [JOIN USING / NATURAL 基础能力补齐](join-using-natural.md)
- [LAG / LEAD 基础能力](lag-lead.md)
- [物化输入上的原生物理修订](native-adaptive-planning.md)
- [原生业务查询统一公共 Analyzer](native-analyzer-unification.md)
- [原生 Auto Join 固定统计策略的历史依据](native-auto-join.md)
- [原生 Join 的完整计算域](native-complete-join.md)
- [原生查询组合的分布式执行](native-composition-distribution.md)
- [原生 Join 分布复用与完整聚合融合](native-exchange-reuse.md)
- [原生前端生命周期与类型边界验收](native-frontend-lifecycle.md)
- [原生流式整数生成器与 ProjectSet](native-generators.md)
- [全局窗口的上游源码对照](native-global-window.md)
- [原生 INSERT SELECT](native-insert-select.md)
- [原生 Join 策略、Broadcast 与宽键](native-join-strategies.md)
- [原生分区局部 Top-N 候选裁剪](native-local-topn.md)
- [原生多来源 Join 树](native-multi-join.md)
- [原生固定对象来源](native-object-sources.md)
- [OFFSET-only 为什么需要分区计数前缀](native-offset-prefix.md)
- [原生优化器配置的真实贯通](native-optimizer-options.md)
- [原生查询接入的固定源码依据](native-planning-completion.md)
- [原生规划诊断、显式路径边界与只规划 Explain](native-planning-diagnostics.md)
- [RangeSort 的 Shuffle 边界批次路由](native-range-sort.md)
- [原生固定来源扫描配置与 Task25 行范围](native-source-scans.md)
- [原生入口复用安全 SQL UDF 展开](native-sql-udf.md)
- [原生状态的列式 Shuffle 交接](native-state-io-columnar.md)
- [原生共享计算与多输出 Task](native-task-multi-output.md)
- [原生 FETCH WITH TIES](native-with-ties.md)
- [PG 原生聚合与 Gather](pg-native-aggregate-gather.md)
- [PG 原生表达式与参数](pg-native-expressions-parameters.md)
- [PG 原生分组 Hash 完整聚合](pg-native-grouped-hash.md)
- [PG 原生分段聚合与状态合并](pg-native-partial-aggregate.md)
- [排名帧与选首行转换](ranking-and-distinct.md)
- [SQL 公共关联域规则实施](sql-domain-adoption.md)
- [TIME / TIMESTAMPTZ 批量类型接入](temporal-types.md)
- [TIMESTAMP 微秒无时区类型接入](timestamp-type.md)
- [UUID 类型纵向接入](uuid-type.md)

## 分布式执行与生命周期

- [查询结果存储的上游适配依据](remote-query-results.md)

- [S01：Spark 基础调度正常执行链路](S01-spark-scheduling.md)
- [S02：Spark 式事件恢复与 Stage Attempt 围栏](S02-event-recovery.md)
- [S03：统一有效输出跟踪](S03-output-tracker.md)
- [S04：Shuffle 文件实现的控制与数据交接首片](S04-shuffle-handoff.md)
- [SchedulerBackend 查询关闭边界](backend-query-close.md)
- [分布式执行机制的早期源码对照](distributed-batch-execution.md)
- [已有 Exchange 的语义去重](exchange-semantic-reuse.md)
- [执行定义的只读共享与修改边界](execution-object-sharing.md)
- [固定 DAG 分支、共享 Exchange 与恢复](fixed-dag-closure.md)
- [Gather 保留与消除的完整输入合同](gather-input-contract.md)
- [全局 TaskSet 调度与资源 offers](global-task-scheduling.md)
- [已有单键 Hash 分布满足](hash-distribution-satisfaction.md)
- [万级组群机制与源码对照](large-cluster-membership.md)
- [master DAG 边界归位](master-dag-boundaries.md)
- [计算输出与作业完成契约](output-completion-contract.md)
- [QueryService / Coordinator 终态交接](query-terminal-handoff.md)
- [Shuffle 摘要失败后的备用读取修复](shuffle-digest-fallback.md)
- [Stage/Task/Worker 执行契约收敛](task-computation-contract.md)
- [Task 主动状态同步与 Attempt 围栏专项](task-status-updates-20261029.md)
- [Worker 与 DuckDB 的直接输出交接](worker-direct-output.md)
- [SQL 中 Worker 实际执行占比：2026-10-27 历史测量](worker-execution-share.md)
- [Worker 原生计算与输出校验边界](worker-native-validation-20261028.md)
- [Worker 失联后的批量输出失效与按需补算](worker-output-loss.md)

## 表格式与元信息

- [本地 Iceberg/Hudi 外部目录交付](external-catalog.md)
- [Hudi 分布式原生 Writer 首片](hudi-distributed-writer.md)
- [统一元信息描述与内部 Iceberg 提供者](metadata-object-model.md)
- [开源表审查、直接读取与恢复补强](open-table-hardening.md)
- [开源表原型实施与验证](open-table-prototype.md)

## 故障、诊断与有条件的实验

- [AQE 候选、核验和激活诊断](aqe-candidate-lifecycle.md)
- [查询失败与AQE诊断在清理后的有界留存](aqe-failure-retention.md)
- [AQE 安装前生命周期核验](aqe-lifecycle-preflight.md)
- [文件下载连接复用修复](file-download-pooling.md)
- [任务准备、结果选择与重复 RemoteTask 编码](framework-attempt-overhead.md)
- [来源 RPC 完成通知与剩余框架耗时](framework-source-rpc-latency.md)
- [Q14 / Q64 SQL 框架墙钟分解](q14-q64-framework-breakdown.md)
- [Q2 小阶段 MIN/MAX 任务合并试验](q2-minmax-coalescing-20261028.md)
- [Q2 NULL 转换验收误触发](q2-null-cast-acceptance-20261028.md)
- [Q2 共享本地源读取与复测](q2-shared-local-source-20261028.md)
- [Q23 标量 Cross Join 的广播与裁列](q23-scalar-cross-broadcast.md)
- [Q75 保留侧 Inner/Left Join 重关联](q75-left-join-reassociation.md)
- [查询执行态统一驻留内存](query-state-memory-only-20261028.md)
- [TPC-DS 99 条基线与首项补齐](tpcds-baseline.md)
- [TPC-DS 本地 SF 0.01 能力核对](tpcds-small-audit-20261028.md)
- [TPC-DS 99 SQL：AQE 开关与框架耗时诊断](tpcds99-aqe-timing.md)
- [TPC-DS 99 三机基线与多文件输入绑定优化](tpcds99-sf10-main-20261029.md)
- [RPC 超时修复与优化器策略审计](transport-reuse-and-strategies.md)

## 上游依赖、统计与测试取舍

- [有预算的单列常见值采集与等值估计](common-value-statistics.md)
- [DuckDB 1.4.3 → 2.0.0 升级源码审计](duckdb-2-upgrade-audit.md)
- [完整原生逻辑图自动切分单 Join Stage](duckdb-native-auto-stage.md)
- [DuckDB 原生图的分布需求分析](duckdb-native-distribution.md)
- [DuckDB 原生规划与跨实例片段首片](duckdb-native-fragment.md)
- [原生 Hash Exchange 接入现有 Stage](duckdb-native-hash-stage.md)
- [DuckDB 原生片段与两 Worker 交接](duckdb-native-network.md)
- [DuckDB 1.4.3 类型、计算与扩展机制源码梳理](duckdb-type-compute-source-review.md)
- [内部通信统一迁移到 gRPC](grpc-transport.md)
- [旧 frontend/Planner/网络测试取舍](legacy-test-retention-2026-10-28.md)
- [单机多进程闭环验收](multiprocess-closure.md)
- [组合式算子扩展与 TPC-DS 验证](operator-extension.md)
- [PG 全仓观察后的聚焦修正](pg-regression-observations-20261029.md)
- [删除主动扫描补齐来源统计](remove-scan-statistics-20261029.md)
- [Union 流式读取少行修复](union-streaming-fix.md)

- [Shuffle 接口、驻留与格式对照](shuffle-block-storage.md)
