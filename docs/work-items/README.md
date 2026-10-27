# 实现与验证索引

- [Q14/Q64执行计划比较与收尾](q14-q64-exchange-closeout.md)：已交付提交、117个剩余Exchange的分组及优化落点、验证范围和后续入口。

- [单键 Hash 分布满足](hash-distribution-satisfaction.md)：沿用已有查询内分布，串联 Join 省去已满足的 Shuffle；基本功能及 Q14/Q64 验证。

- [Exchange语义去重](exchange-semantic-reuse.md)：只复用已有Hash/Broadcast生产者，不新增任意子图物化；固定Spark调用链及基本验证。

[窄/无符号整数批量接入](integer-types.md)：5种整数、PG显式拓宽及最大值；[剩余类型盘点](../development/sql-capabilities.md#remaining-types)维护后续阻塞。

[TIME/TIMESTAMPTZ批量接入](temporal-types.md)：微秒TIME、UTC时间点、协议/键操作和会话显示；INTERVAL精度阻塞有明确记录。

[TIMESTAMP类型接入](timestamp-type.md)：无时区微秒、BC/infinity、原生键操作及协议边界；按影响范围验证。

[BLOB/bytea类型接入](blob-type.md)：任意字节、空与NULL、原生键操作、参数/结果及持久计划；本次仅影响范围7/7，不是全仓验收。

[UUID类型纵向接入](uuid-type.md)：公共类型、PG参数/结果、Parquet、分布式键及持久计划；实际验证与限制以记录为准。

[DuckDB 1.4.3类型、计算与扩展源码梳理](duckdb-type-compute-source-review.md)：固定归档校验、类型/binder/逻辑与物理算子及扩展边界、cspark实际接入对照；仅源码与文档证据，未修改实现或运行引擎。

main前序交付：[算子 Hash/Range Shuffle 补齐](shuffle-distribution.md)，包含完整等价域、范围有序交付、原生 Anti 重复行修正及恢复验证；最终回归以该记录为准。
当前窗口扩展：[LAG/LEAD 与 LocalPlan v45](lag-lead.md)。

当前基础能力切片：[排名帧与选首行转换](ranking-and-distinct.md)。

当前分支交付：[JOIN USING/NATURAL 基础转换](join-using-natural.md)，复用已有 Join，覆盖合并列、外连接、派生类型与权限；验证以该记录为准。

前序 Shuffle 交付：[算子 Hash/Range Shuffle 补齐](shuffle-distribution.md)，包含完整等价域、范围有序交付、原生 Anti 重复行修正及恢复验证；对应回归以该记录为准。

当前性能切片：[SQL 框架开销持续优化](framework-sql-overhead.md)，从合入 c6212e2 的 main 建立基线，五条 SQL 交错三样本、checkpoint 成本分解和受影响范围验收；前序记录见[任务准备与结果选择](framework-attempt-overhead.md)。

前序性能切片：[旧版绑定逐列复用入口 Schema 检查](framework-legacy-binding.md)，拆分 PG/adapter 四个阶段，仅五条对照与两项聚焦测试。

前序性能切片：[来源描述检查去除临时旧版计划](framework-source-validation.md)，复用同制品五条基线，仅运行五条优化后对照和直接相关小测试。

前序性能切片：[Portal 准备复用 adapter 对象](framework-portal-prepare.md)，删除读取 Schema 的额外整图编解码；仅五条对照与直接相关小场景。

前序性能切片：[Stage 完成职责与移除全计划重查](framework-materialization-commit.md)，只在计划建立/更新时建立私有定义，Stage 完成保留本阶段有效输出规则；仅五条 SQL 对照。

前序性能切片：[五条 SQL trace 与统计收尾批量校验](framework-statistics-optimization.md)，仅五条对照与两项聚焦测试；区分统计导出局部收益与端到端波动。

前序性能切片：[查询全周期观测与 PG adapter 重复编码优化](framework-cycle-optimization.md)，保留逐任务 Worker 证据，并区分局部 handoff 与 SQL 端到端收益。

最新性能诊断：[TPC-DS 99 SQL 的 AQE 开关与框架耗时](tpcds99-aqe-timing.md)，基线 `2b6053b`，两轮均 99/99 精确一致；逐条耗时、trace 分解及单次测量限制见记录。

最新SQL整批审计：[能力扩展与最终原始99条](architecture-evolution.md#sql-capabilities-final)，运行时3117538默认78/99，Q88延长累计79，无结果错误或前序回退；20条重复CTE受暂缓边界限制，99/99未完成。类型/函数/聚合/窗口/Sort/Join/Count独立增量及UDF设计证据、明确未完成项均在该节区分。

最新连续工作：[原始 TPC-DS 99 条能力补齐](architecture-evolution.md#tpcds-continuation)，起点 `fdc9b32`，已接分组集、标量/受限关联、Semi/Mark 与 DECIMAL 比较；最终验收及共享/物化 CTE 阻塞项以该节和[当前状态](../development/README.md)为准。

进行中：[C++ 规划、优化与主路径 AQE 长目标](architecture-evolution.md)，阶段一聚焦和原始 99 条通过集合保持，完整阶段集成验收待完成。

当前新增：[关系作用域、FROM 子查询与安全 CTE](relational-scopes.md)，基线 `3a8de87`，最终主完整回归一次 68/68、独立 metadata 2/2、frontend adapter 1/1；原始 TPC-DS 26/99 精确一致，原有 18 条全部保留。本地提交，未推送。

2026-10-24 前序收尾：`7ef2d89` 多进程验收、`7a67884` 原始 TPC-DS 工具、`2cbc192` 类型化 SQL 能力已本地提交，未推送。前序组合运行制品见[标量函数交付](scalar-functions.md)：主回归 68/68、元信息 2/2、原始查询 18/99 精确一致。历史卡中的“未提交”和较低通过数属于各次验收时状态，不是当前待办；架构原则与当前工作见[开发进展](../development/README.md)。

当前新增：[converter、DOUBLE 与表达式/AVG](expression-types.md)，原始 TPC-DS 验证及差异以记录为准。

当前新增：[组合式算子扩展](operator-extension.md)，支持多来源 Join、Sort/Limit、多键与 DECIMAL 聚合；验证与限制见记录。

总体架构唯一入口为[标准架构设计](../design/README.md)。本目录保存已完成切片的范围、代码映射、复现及验证证据；历史任务卡不自动授权新工作，不再从旧基线重新领取已完成任务。

## 交付索引

当前新增：[TPC-DS 99 条基线与 DECIMAL 来源接入](tpcds-baseline.md)，原始 SQL/类型固定，不以改写查询或缩减类型取得通过；查询结果与验证限制以该记录为准。

当前新增：[单机多进程闭环验收](multiprocess-closure.md)，复用现有故障/恢复矩阵，补常驻 PG 双 Worker 读写与传输参与断言；结果以该记录为准。

当前新增：[Union 流式读取修复](union-streaming-fix.md)，撤销完整物化；最终全仓 67/68（Hudi oracle HTTP 400），原代码单项复验 1/1、独立服务 2/2，已本地提交。

当前新增：[固定 DAG 分支、共享 Exchange 与恢复](fixed-dag-closure.md)，基于输出契约切片；最终主回归 68/68、独立服务 2/2，已本地提交。

当前新增：[计算输出与作业完成契约](output-completion-contract.md)，基线 `108f851`，首轮全仓 67/68，Hudi 修复后 1/1，独立服务 2/2；已本地提交。

前轮：[Stage/Task/Worker 执行契约收敛](task-computation-contract.md)，基线 `f477481`，提交 `108f851`，主构建 68/68、独立服务 2/2。

前轮：[Dataset/RDD 固定图框架收敛](dataset-rdd-framework.md)，基线 `8d4ab25`；状态及实际验证以该记录为准。

截至 2026-10-24，main `2ee0ae2` 已纳入[批处理 SQL 分布式执行主链路](distributed-batch-execution.md)、范围源文件复用和[流水化 P1](input-compute-pipeline.md)。主链路 42 项分次通过、源复用 10 个具名检查及 P1 最终 9/9 的证据与 main 一致制品复用见[验证记录](distributed-batch-validation.md)，不声明当前 main 全仓重验。当前计算框架任务见[开发进展](../development/README.md)，流水化 P2 不作为默认下一步。历史卡中的“未测试/未合并”属于当时制品，不作为当前状态。

| 切片 | 范围 | 交付与证据 |
|---|---|---|
| 分布式批处理与 main 集成 | 调度、扫描、Shuffle、AQE、Join 和结果交付 | [实施](distributed-batch-execution.md)、[验证与集成](distributed-batch-validation.md) |
| 输入流水化 P1 | 单输入逐行片段的就绪文件消费 | [计划与 9/9 验收](input-compute-pipeline.md)，P2—P5 待完成 |
| E04 | Worker 固定配额、原生共享及资源在线更新 | [交付](E04-worker-resource-policies.md)、[验证记录](E04-validation.json) |
| 本地 Iceberg/Hudi 外部目录 | 挂接、发现、描述、刷新、卸载及只读围栏 | [实现与验证](external-catalog.md)；首轮 54/56，两项定向复验通过，独立服务 2/2 |
| 元信息对象模型首段 | v1 兼容、统一描述、内部 Iceberg 提供者及旧目录保留 | [实现与验证](metadata-object-model.md)；首轮 54/55，路径环境修正后受影响项 1/1，独立服务 2/2 |
| T05 | Catalog 两层引用索引复用及旧事务兼容 | [实现记录](T05-reference-groups.md)，初交付仅编译/静态检查；后续组合验收见[集成记录](transactions-direct-integration.md) |
| T04 | 内部快照 manifest 分层与复用 | [实现记录](T04-internal-manifests.md)，初交付仅编译/静态检查；后续组合验收见[集成记录](transactions-direct-integration.md) |
| T03 | 并发 append 自动重试，overwrite 严格冲突 | [实现记录](T03-append-retry.md)，初交付仅编译/静态检查；后续组合验收见[集成记录](transactions-direct-integration.md) |
| T02 | 常驻 PG 内部表读写 | [交付](T02-resident-internal-tables.md)、[验证](T02-validation.json)，完整 57/58 + 原码单项复验 1/1，既有调度断言保留 |
| T01 | 内部 Parquet 表自有事务 | [设计与交付](T01-internal-transactions.md)、[验证](T01-validation.json)，完整回归 57/57 |
| Worker 输出失效 | 实例/注册失效通知、整批撤销、按需补算；后续验收见[集成记录](transactions-direct-integration.md) | [实现记录](worker-output-loss.md) |
| S05 Worker 直传 | 移除 Master 中间输出镜像、元数据确认与丢失重算；后续验收见[集成记录](transactions-direct-integration.md) | [实现记录](S05-worker-exchange.md) |
| S04 Shuffle 交接 | 查询级布局/释放、BlockResolver、文件 Reader 和直接 Writer 接口；后续主链路验收见[验证记录](distributed-batch-validation.md) | [实现记录](S04-shuffle-handoff.md) |
| S03 输出跟踪 | 查询级有效输出、位置/摘要/版本、统一输入查询与精确失效 | [实现与验证](S03-output-tracker.md) |
| Worker 直接输出 | LocalPlan 结果批次直接分桶写 Parquet，保留任务发布与取消 | [范围与验证](worker-direct-output.md) |
| B00 | 原始交接基线及复现环境 | [基线](baseline.md)、[验证记录](baseline-validation.json) |
| P01 | 真实 PG 分析/规划独立实验 | [交付](P01-result.md)、[原始任务卡](P01-pg-frontend.md) |
| S02 | 事件式失败恢复、Stage Attempt 退役、必要依赖去重重提与取消围栏 | [交付与映射](S02-event-recovery.md)、[验证记录](S02-validation.json) |
| S01 | 最终有效 Attempt 阶段统计 | [交付](S01-result.md)、[原始任务卡](S01-stage-statistics.md) |
| E01 | 既有 Worker 固定两槽资源配置 | [交付](E01-result.md)、[原始任务卡](E01-executor-resources.md)；该资源模型已不作为目标架构 |
| 首批集成 | P01/S01/E01 组合验证 | [交付](integration-result.md)、[验证记录](integration-validation.json) |
| P02 | 显式 PG 公共计划桥接 | [交付](P02-result.md)、[验证记录](P02-validation.json) |
| P03/P04 | 聚合 v2 设计及实施 | [能力矩阵](../history/pg-frontend-capabilities.md)、[契约](../aggregate-v2.md)、[交付](P04-result.md)、[验证记录](P04-validation.json) |
| C01 | 自有/外部 Catalog 与动态 PG 映射 | [交付](C01-result.md)、[验证记录](C01-validation.json) |
| U01 | 本地 SQL 测试控制台 | [交付](U01-result.md)、[验证记录](U01-validation.json) |
| U02 | Catalog 控制台与历史绑定 | [交付](U02-result.md)、[验证记录](U02-validation.json) |
| U03 | 模块目录与单表 PG 前端统一 | [交付](U03-result.md)、[验证记录](U03-validation.json) |
| E02 | 单机 Worker 常驻实例与任务连接隔离 | [交付](E02-result.md)、[验证记录](E02-validation.json) |
| K01 | 常驻 Coordinator、成员租约与跨查询资源预留 | [交付](K01-result.md)、[验证记录](K01-validation.json) |
| F01 | 分区计算定义、物化统计及显式读取集合 | [实现映射](F01-design.md)、[交付](F01-result.md)、[验证记录](F01-validation.json) |
| R01 | 现有角色归位、公共基础与构建依赖分离 | [源码模块](../modules.md)、[交付](R01-result.md)、[验证记录](R01-validation.json) |
| M01 | master 共享 FIFO、Stage 轮次、异常闭环与诊断 | [交付](M01-result.md)、[验证记录](M01-validation.json) |
| M02 | Schema 多端口计算图、Spark 风格 Stage/Shuffle、Worker 原生 DuckDB 及同图恢复 | [交付](M02-result.md)、[验证记录](M02-validation.json)、[开发历史](M02-progress.md) |
| P05 | PG 常驻原生协议 frontend、自有计划/固定 Catalog、有界结果及生命周期 | [交付](P05-result.md)、[验证记录](P05-validation.json)、[实施历史](P05-resident-frontend.md) |
| S01 | Spark 基础正常调度：DAG 完成推进、同 Query 多 TaskSet、Backend 分离 | [交付与映射](S01-spark-scheduling.md)、[验证记录](S01-validation.json) |
| C03/P07 集成 | Catalog 与 PG 参数分支合入 main，完整回归 50/50 + 2/2 | [交付](C03-P07-integration.md)、[验证记录](C03-P07-validation.json) |
| C03 | Catalog/Namespace 管理、表发现与无扫描描述、原子管理回执及客户端/CLI | [任务](C03-catalog-management.md)、[交付](C03-result.md)、[验证记录](C03-validation.json) |
| C02 | 全 C++ Catalog/TM、本地无分区 Iceberg v2 单语句单表闭环 | [交付](C02-result.md)、[验证记录](C02-validation.json)、[使用与恢复](../iceberg-cpp.md) |
| E03 | Worker spill 配置、查询错误信息与失败输出生命周期 | [交付](E03-result.md)、[验证记录](E03-validation.json) |
| 控制台常驻观测集成 | 保留 main 的 Worker 改动；浏览器验收与完整回归 52/52 + 2/2 | [交付](console-observability-integration.md)、[验证记录](console-observability-validation.json) |
| Worker 输入预扫描移除 | `fada3bc` 快进至 main；保留 Schema/输出校验与完整发布，源分支/worktree 已清理 | [接入验证](worker-input-prescan-integration.md)、[验证记录](worker-input-prescan-validation.json) |
| P07 | PG 已绑定外部参数到 Portal 私有常量计划 | [任务与交付](P07-bound-parameters.md)、[验证记录](P07-validation.json) |
| P06 | PG backend Portal 执行入口替换，业务绕过 Executor / CustomScan | [任务](P06-frontend-modules.md)、[交付](P06-result.md)、[验证记录](P06-validation.json) |

状态以各交付记录及对应制品为准。历史测试成功不自动覆盖当前工作区，回环 TCP 或 VM 验证不代表物理多主机、规模容量或性能验证。

## 后续任务与历史实施入口

- [多查询推进与全局任务调度](global-task-scheduling.md)：代码交付，基线 `3b46712`；Spark 4.0.1 源码对照、共享调度和有界异步验收；初始代码阶段按要求未测试，后续已随主链路验证并合入 main；实际失败、修复、选中范围与证据复用见[验证记录](distributed-batch-validation.md)。

当前工作、下一步、待办和阻塞统一维护于[开发进展](../development/README.md)。本节保留交付背景与任务制定规则，具体新任务从进展入口链接至对应任务卡。

P05 已完成并纳入上表；最终完整回归 49/49 通过。全 C++ Catalog/TM 本地单语句单表接入作为 C02 交付，具体范围以 [交付记录](C02-result.md) 为准；不将其外推为完整 PG DML、跨表事务或全部 Iceberg 特性。

M02 已完成并纳入上表；[原始任务卡](M02-master-worker-compute.md)保留为范围与验收依据。P05 按用户另行指定范围完成，不由 M02 自动扩展。

按[标准设计的开发交接规则](../design/README.md#13-文档维护与交接)，依据用户当前指定范围和源码差距制定切片。新卡片填写真实基线、输入输出、文件所有权、非目标及验收；不继承已经完成卡片的旧启动命令、所有权或设计阶段限制。

历史基线标签及原始卡片保留用于追溯与复现，不移动已有标签。没有新任务时，不自动创建分支/worktree、启动其他终端或改造引擎。

## 开源表原型

- [Hudi COW 与无事务表](open-table-prototype.md)：main `a6f6530` 上的独立原型；当前验证以记录为准，不表示完整生态兼容。
- [开源表读取与恢复补强](open-table-hardening.md)：原生 Hudi 文件直接扫描、真实进程退出恢复与归档提交确认；后续 Writer 交付见下项。

- [Hudi 分布式原生 Writer](hudi-distributed-writer.md)：同机共享目录、原生句柄写入、既有 Attempt 选择与原生统一提交；验证结果以交付记录为准。

- [开源表分支合并交接](open-table-merge-handoff.md)：提交范围、设计入口、未完成事项、依赖准备及合并验证边界。

- [开源表与 Spark 调度 main 集成](table-scheduling-integration.md)：保留双分支历史和 main，最终制品验证见记录。

- [测试选择与慢网络测试拆分](test-selection.md)：层级/模块标签、按影响验收及完整覆盖对应。

- [E04 main 集成与测试耗时优化](E04-integration.md)：兼容性、分支证据复用和 oracle 单次计算。

- [master DAG 边界归位](master-dag-boundaries.md)：`265e17d` 起的 Coordinator / DAGScheduler / 输出管理职责整理，验证状态见记录。

- [查询终态交接](query-terminal-handoff.md)：QueryService 遵守 Coordinator 的取消接受与发布裁决，消费过期独立处理；新增确定性竞态短测试，本轮未跑完整回归。

- [Backend 查询关闭边界](backend-query-close.md)：Coordinator 经 TaskScheduler / Backend 关闭 Worker 查询，保留未知关闭预留；已编译且 master_control 短测试通过，按用户要求未跑大型回归。

- [DAG 边界 main 集成与网络测试提速](master-dag-integration.md)：短验收、分段实测、私有 PG fixture 复用与源清理。

- [元信息分支 main 合并](metadata-integration.md)：先提交 demo，完整合并；按要求不追加元信息验证。

- [其他私有 PG 慢测试复用](private-pg-expansion.md)：三个入口共 59 次真实编译复用各自 fixture，4/4 相关检查。

- [内部事务与 Worker 直接输出 main 集成](transactions-direct-integration.md)：组合冲突、独立 PG 补丁、未测末端的运行验收。

- [输入读取与计算流水化计划](input-compute-pipeline.md)：逐行执行、逐文件背压、聚合状态、Join 推进及恢复/性能的五片计划和交付证据。

- [标量函数与集合判断](scalar-functions.md)：IN/NOT IN、NOT、SUBSTRING、CONCAT、LIKE/NOT LIKE 的统一扩展与原始 99 条验证。

- [框架开销与AQE观测main集成](framework-overhead-integration.md)：来源bf46c49、main并行改动保留、默认开启/关闭恢复及集成验证。

- [Hash/Range分布补齐main集成](shuffle-main-integration.md)：来源3642a57与main AQE优化/策略的组合验证及分支清理。

- [19种公共类型main集成](type-main-integration.md)：ec95865快进、分支验收复用及类型设计收口，不新增类型。

- [四项算子扩展main集成](operator-extension-main-integration.md)：26efecb、v45版本整合，按用户要求不执行测试。

- [Trace分段与框架开销main集成](trace-timing-main-integration.md)：c6212e2、来源证据核对与保留，合并制品未执行测试。

- [SQL框架优化与墙钟分解main集成](sql-framework-main-integration.md)：d970035快进、来源验收核对、trace/复现制品保留，本次未运行测试。

- [Exchange复用与Hash沿用main集成](exchange-reuse-main-integration.md)：b3b2241快进、来源证据复用、原始分析制品复制保留，不继续优化。
