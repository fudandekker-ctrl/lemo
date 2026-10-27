# 开发进展

已有Exchange语义复用、精确单键Hash沿用及分层设计截至`b3b2241`已快进合入main；Q14/Q64维持65/101与56/92 Stage/Task，单键沿用无额外结构收益。来源验收复用、本次静态检查及原始证据保留见[集成记录](../work-items/exchange-reuse-main-integration.md)。

初始自动 MapJoin 增加第19项编译规则 `auto-mapjoin`，默认关闭。固定来源统计沿安全Project/Filter保守传递，仅为Auto等值InnerJoin选择较小广播端、LeftSemiJoin选择右端，沿用Probe分布；未知/超限和显式Shuffle不改策略。原始Q14仅开启MapJoin Stage46→36、三项组合29；Q64 Stage49→27，最终原SQL32次结果一致。验收与同制品耗时对照见[任务记录](../work-items/q14-q64-exchange-closeout.md#initial-mapjoin)，AQE运行时与Join重排本轮不改。

本轮继续减少 Q14 的重复分区：增加默认关闭的复合 Hash 沿用，并将当时 Master 登记的18项编译规则拆成独立 `--optimizer-rule NAME=on|off`。它追踪集合运算后隐藏分区键的有序列来源，Dataset 决策、RDD/执行图验证实际桶归属。原始 Q14 单开新规则 Stage 46→42，与规范化组合为37；Q64仍49，五组共10次原 SQL 均结果一致，未作稳定耗时收益结论。AQE 子策略尚未逐条拆开，仍受整体 AQE 开关控制。开关目录及当前验收见[任务记录](../work-items/q14-q64-exchange-closeout.md#compiler-switches)。

安全投影规范化增加独立 `--projection-normalization on|off` 编译开关，默认关闭。实际 Q14 的主要阻断是旧批次每轮仅合并一处投影，16轮预算耗尽；新开关只批处理可证明安全的单消费者纯投影链，不修改全局预算或关闭已有 Exchange 复用。根因、边界及原 SQL 开关两种状态的实际验收见[任务记录](../work-items/q14-q64-exchange-closeout.md)。 本机 SF0.01 三轮交错测量显示：当前默认 Q14 请求中位数3.828秒，开启后4.791秒，规划中位数0.781→1.509秒；Q64未见稳定改善。规范化的重复规划成本仍待处理，保持默认关闭，不能把 Stage 减少直接等同提速。

Q14/Q64 的 Dataset 物理准备已承接关系级属性推导与 Hash/Single 输入满足判断，RDD 保留实际分区落实和兼容校验；已处理重复 Gather、SemiJoin 后同键分发及无 SQL 排序要求的内部 Sort/Gather。原 SQL 结果、实际 Exchange 计数和逐项剩余限制见[任务记录](../work-items/q14-q64-exchange-closeout.md)，职责见[数据描述与规划分层](../design/data-description.md)。 已有 Hash Exchange 还支持按整除关系合并桶读取，代表输出选择收敛到 Dataset 物理准备；直接来源允许不同扫描任务打包，其他计算仍保守核对分区域。 完整生产等价现在覆盖 AVG/SUM、ScalarSubquery、已准入可失败表达式及已有 Gather 输出；Q14 的六份 AVG 在保存执行图中归并为一个生产 Stage，最终原 SQL 验收见同一任务记录。

单键 Hash 分布满足已接入 Dataset 物理准备，RDD 核对实际分区域：InnerJoin 经 Filter/直接投影保留的同键、同桶、原编号分区域可直接走 Narrow；字段来源与公共校验共用纯辅助函数。计算键、域变化和证明不足保留 Exchange；广播选择与多键等价未扩展。基本执行及 Q14/Q64 证据见[记录](../work-items/hash-distribution-satisfaction.md)。

已有 Hash/Broadcast/Gather Exchange 按完整生产计算及兼容布局复用现有生产 Stage，消费 Task 内恢复字段身份，不新增任意子图物化。当前基本功能和原 Q14/Q64 证据见[任务记录](../work-items/q14-q64-exchange-closeout.md)，初始交付范围见[历史记录](../work-items/exchange-semantic-reuse.md)；没有全仓回归或性能收益结论。

SQL框架优化及Q14/Q64互斥墙钟分解截至`d970035`已无冲突快进合入main；来源验收、原始trace/复现制品保留与本次不跑测试的边界见[集成记录](../work-items/sql-framework-main-integration.md)。

独立分支 SQL 框架开销续接 main `2197639`（含 `c6212e2`），本机同制品交错三样本的 Q14/Q64/Q88 中位数目标已达到；计时口径、全部样本、范围验收和限制见[本轮记录](../work-items/framework-sql-overhead.md)。前序 main 合并的构建/静态检查证据见[集成记录](../work-items/trace-timing-main-integration.md)。

四项算子扩展截至`26efecb`合入，LAG/LEAD与main类型版本冲突已整合为v45；本次按用户要求不跑测试，构建/静态检查及未验证组合见[集成记录](../work-items/operator-extension-main-integration.md)。

Hash/Range分布补齐截至`3642a57`按用户指令合入main；主检查62/68通过、6项期限/RPC失败未复验，metadata 2/2通过，不宣称全量通过；来源切片及证据见[交付记录](../work-items/shuffle-distribution.md)，本次组合验证见[集成记录](../work-items/shuffle-main-integration.md)。

本轮已按用户要求结束：**原始TPC-DS 99/99分批累计正确**，证据来自7份报告、5个binary版本，不是最终制品一次完整回归，也不代表默认20秒99/99。累计核对保留原始SQL摘要、同一数据manifest及精确比较标准，见[逐条审计](../../runs/sql-capabilities-cumulative-closeout/correctness-audit.json)。用户最新指示覆盖此前收尾必须再跑完整99的约定：确认全部正确后立即结束，不再加功能、性能优化或额外完整回归。最后功能为v37回归均值；最终影响范围12/12通过（156.67秒）。剩余性能、通用UDF/新类型等矩阵开放项留给后续专项，不作为本轮继续扩展的理由。

框架开销/AQE观测与默认开启开关已完成main集成验收，来源截至`bf46c49`；主完整68/68、独立metadata 2/2、关闭AQE恢复19/19通过。验证与清理见[集成记录](../work-items/framework-overhead-integration.md)。原始SQL正确性批次已结束，集成验证不重启该批次。

更新日期：2026-10-26。此前TPC-DS正确性批次收尾提交为 `17a318e`（LocalPlan v37 成对回归均值及累计正确性收尾）。架构仍为 PG → adapter → C++ 关系优化/分布式规划与执行/AQE → Worker/DuckDB。标准设计定义目标与契约，能力矩阵列当前实现，交付记录保存各制品的验证证据。

验收口径分开保留：

- **累计正确性：99/99**，跨7份报告、5个binary版本，原始SQL摘要、数据manifest与精确比较标准一致；不构成最新制品无退化证明。
- **最近一次完整整批：运行时 `3117538`，默认20秒78/99**；同制品Q88延长后累计79。该次20条CTE首门禁属于历史制品，后续已越过；详见[整批审计](../work-items/architecture-evolution.md#sql-capabilities-final)。
- **该批次最终功能影响范围：12/12通过（156.67秒）**，见[成对回归均值及收尾记录](../work-items/architecture-evolution.md#regression-means-v37)。没有最新制品一次完整99或重型全仓CTest结论。

当前SQL范围及后续缺口统一查[能力矩阵](sql-capabilities.md)。共享CTE两步与v35空关系已完成对应范围验收；一般自动公共子计划复用、一般关联Apply、RANGE值偏移/GROUPS/EXCLUDE、通用UDF和未开放类型仍是独立后续项。

## 类型设计收口

`ec95865`已无冲突快进合入main，构建、模块边界及73项注册检查通过；复用分支验收，不重跑引擎/性能。证据来源与限制见[集成记录](../work-items/type-main-integration.md)。

类型扩展按用户要求到此结束：公共类型19种、LocalPlan v44，实现截至`3ca934e`。统一[类型详细设计](../design/types.md)已写明逻辑/物理类型影响、19种映射、NULL/空/时间/二进制、PG兼容拓宽、分布式键和剩余类型暂缓理由及依赖。后续不自动启动INTERVAL、纳秒、大整数、嵌套类型或UDF实现；本次只检查文档，不新增引擎测试结果。

## 整数批量接入与剩余类型盘点

已接通TINYINT/UTINYINT/USMALLINT/UINTEGER/UBIGINT，公共类型19种、LocalPlan v44；PG扫描显式无损拓宽，UBIGINT用NUMERIC(20,0)。[实现与验收](../work-items/integer-types.md)维护本轮范围，[剩余类型](sql-capabilities.md#remaining-types)维护当前阻塞，不把Parquet丢类型/精度的类型伪装成接通。

## TIME / TIMESTAMPTZ 批量类型接入

已接通微秒Time/TimestampTz、LocalPlan v43、PG time/OID1083与timestamptz/OID1184及原生键操作。UTC结果传输和PG会话时区显示分别处理，INTERVAL因当前Parquet精度损失暂不开放；边界与聚焦验证见[时间类型记录](../work-items/temporal-types.md)。

## TIMESTAMP 连续类型接入

已接通微秒、无时区Timestamp、LocalPlan v42、Parquet/native和PG timestamp/OID1114；固定精度保持原生，日期格式和BC传输显式适配。范围、限制与本轮聚焦验证见[TIMESTAMP记录](../work-items/timestamp-type.md)。

## BLOB 连续类型接入

已接通公共Blob、LocalPlan v41、Parquet/native和PG bytea/OID17。按影响范围验证7/7（119.44秒），含真实BLOB专项、既有UUID专项及类型/结果/持久计划core；未跑全仓、metadata或TPC-DS99。参数原始字节上限4096，返回受既有行/批次字节限制；支持范围与证据见[BLOB记录](../work-items/blob-type.md)。连续类型切片优先受影响集合，集中集成或影响无法限定时再安排完整回归。

## UUID 首个类型接入

从main `0a0ec5c`同步后推进UUID纵向切片：公共Uuid、LocalPlan v40、Parquet/native、PG原生uuid参数/结果及既有分布式键链路。实现与验证范围见[独立记录](../work-items/uuid-type.md)；最终主完整回归69/69（954.80秒）、现有独立metadata 2/2（1.43秒）通过；真实UUID专项19条查询及4组二进制参数/结果，边界与证据以上述记录为准。不宣称全部类型或格式已支持。

## 类型与计算语义设计状态

已确定：固定DuckDB 1.4.3作为类型和局部计算默认基准；公共契约稳定表达该实现语义，PG准确接入，C++ master保留Spark方向的分布式规划、Shuffle、状态合并、调度/AQE及恢复。设计见[标准契约](../design/README.md#type-computation-contract)和[前端接入](../design/frontend.md#semantic-admission)，当前差异见[迁移评估](../type-semantics-differences.md#semantic-baseline-migration)，顺序/验收见[路线图](roadmap.md#type-semantics-stages)。

已完成文档设计及[固定DuckDB源码梳理](../work-items/duckdb-type-compute-source-review.md)（运行源码基线`2b6053b`）：校验1.4.3归档并核对类型表示、binder、算子/pipeline和扩展接口。已明确原生计划接入不等于完整复用原生binder，类型登记也不等于新增物理表示。该设计/源码阅读阶段没有修改实现、依赖或协议；后续UUID实施另见上节。既有SUM/ROUND/文本/PG常量折叠等差异尚未迁移；通用类型能力描述、语义版本协商、原生UDF/UDAF仍未实现。后续先审计现有接入和重复规则，再收敛现有类型/表达式及分布式键语义，以一个真实新增能力验证全链路后推进注册/UDF和按需方言。实施前仍需决定兼容例外、首个新增能力、UDF定义权威及浮点可重复要求；本轮文档完成不授权代码实施。

## 1. 当前状态

| 目标 | 当前已接入代码 | 仍需保留的边界 |
|---|---|---|
| SQL/转换 | USING/NATURAL JOIN、纯排名帧、DISTINCT ON及安全参数LAG/LEAD（v45）；BoundPlan v4/v5、LocalPlan最高v45；已有Join/集合/分组集及有界子查询；确定性多引用CTE安全内联，显式MATERIALIZED不可变SELECT查询内共享；v35有类型Empty；同spec混合排名/聚合、移动ROWS及多参数COUNT、成对统计和回归均值；按键窗口/外连接/集合/分组集与末端Range排序；原始TPC-DS分批累计99/99正确 | 默认时限与最新制品整批无退化未证明；一般自动子计划复用、非空literal/VALUES、一般Apply、RANGE值偏移/GROUPS/EXCLUDE、窗口DISTINCT/FILTER、通用UDF等未开放；具体契约和验证见[能力矩阵](sql-capabilities.md) |
| 调度与生命周期 | 全局 FIFO、异步任务传输/结果准备、取消/发布围栏、未知预留保留、旧 Attempt 隔离；入口见 task_scheduler/task_set_manager、DAG 与 Coordinator | 继续核对组合改写与恢复后的状态交接；无公平池、推测执行或 Master HA |
| 扫描 | 固定大小/打开开销分组、行组范围、正常 PG/BoundPlan 配置传递；入口见 planning/graph_builder.hpp、worker/local_plan.cpp | 本地文件 RPC 首次仍传完整文件，同 Worker 范围任务可查询内复用；范围是合法行组读取，不是网络范围传输；未知统计及不可拆行组回退 |
| Shuffle | 完整输入暂存准入、任务四路预取、Worker 全局四路/来源端点两路限额、取消、FetchFailed、删除失败保留额度、发送/元数据读取寿命 | 单输入逐行片段已接就绪文件消费；聚合/Join/缓存/范围输入仍等待预取；保持整块读取，暂存额度仍整任务预留 |
| AQE | 有效物化统计绑定、单输入/成对合并、双侧倾斜配对、直接消费者引用展开、多阶段有界决策链及恢复；入口见 planning/dataset.cpp、recovery/execution_context.cpp | 历史独立物化布局的改写证明保留；新固定图不按 Join/聚合额外切 Stage，本次只放行未改动的生产者任务覆盖片段，被改写阶段仍拒绝覆盖；普通 PG 合并证据见长目标进展 |
| Join | 旧入口统计 Auto、v4 保守 Hash、合法运行时右广播、带摘要的 Worker 查询内文件缓存及容量/释放；入口见 planning/logical.cpp、worker/shuffle_io.cpp | 复用 Parquet 文件，不共享 hash table；缓存阈值不证明解码内存；无通用跨查询持久缓存 |
| 结果交付 | 普通 PG 远端分区结果、Worker 有界保留、发布前 DAG 修复、按需分区暂存、有界游标/异步 Pending、类型化错误、消费租约、关闭/析构清理 | 每次仍下载一个完整分区，须满足暂存预算；发布后消费失败不重算；无 Worker 重启租约重建或持久游标偏移恢复 |

## 2. 历史切片与后续线索

以下按各自基线保留当时的实现、限制、授权和验证。“当前”“下一步”“暂缓”“未开放”仅指对应历史切片；后续授权和交付可能已覆盖这些描述，不作为当前能力门禁或新任务授权。当前状态以上文和能力矩阵为准。

UNION ALL 纵向切片（基线 `d4939f0`，已完成并通过最终验收）：接通 PG Append/MergeAppend→已有 UnionAll；共享分支定型、位置/字段身份、NULL、重复行及分支/外层排序/LIMIT，已有 Narrow 映射覆盖不同父分区数，全局算子/Gather 保持单任务边界。最终主完整回归 68/68（749.20 秒）、metadata 2/2（0.82 秒）、frontend-only 1/1（0.44 秒）；完整原始 99 条 30/99 精确一致，新增 Q66/Q71/Q76、无回退，69 条编译拒绝，原 SQL/类型不变；真实 PG 原始 Q71 非空 fixture 总额 42.25。未改 PG core、公共计划/任务协议、恢复格式或 AQE，其他集合运算/纯常量业务分支拒绝，共享计算继续暂缓。唯一实施与失败/验证记录见[本轮交付](../work-items/architecture-evolution.md#union-all-slice)。

TPC-DS 缺口复测（基线 `ea8a7c6`，仅测试/盘点）：完整原始 99 条维持 27/99 精确一致、72 条编译拒绝，无新增/回退，oracle 99/99、原 SQL/来源映射不变。首次错误按类别为 shape/scope 25、CTE 14、Window 10、内部子计划参数 9、Outer Join 4、无谓词组合 3、聚合 2、GROUPING 1、函数 3、collation 1；首次失败会遮住其他缺口。源码、逐条语法盘点及建议候选见[唯一记录](../work-items/architecture-evolution.md#tpcds-gap-review)。未修改运行时代码/runner，未重复 CTest；共享计算继续暂缓，新增 SQL 能力待另定切片。

分布/排序满足的目标契约见[标准设计](../design/README.md#distribution-ordering-slice)。当前 Dataset 已推导精确单键 Hash/Single 并满足输入要求，含直接分组键和 SemiJoin 传播；PG 附带排序的消除及验证见[任务记录](../work-items/q14-q64-exchange-closeout.md)。一般排序满足、复合键等价及外部 bucket 推断仍未实现，现有受限 AQE 对融合后多 Join 仍保守回退。

Join→Project 来源关联切片（基线 `e16e308`，已完成并通过最终验收）：新增 master 编译期 RelationalCompilation，将关系输出/直接输入身份经 Dataset、RDD 来源关联到实际 Stage/Task 片段节点及端口；正常 v4 lower_bound_plan 执行该校验后仍返回原 ExecutionPlan。未改变公共协议/恢复、PG/Worker 或调度契约，未新增共享计算/AQE 规则。最终主完整回归 68/68（764.30 秒）、metadata 2/2（1.06 秒），原始 99 条维持 27/99 精确一致、72 条编译拒绝，前序通过集合及最初 18 条全部保留；357 个冻结输入摘要不变。聚焦测试和边界证据见[唯一实施记录](../work-items/architecture-evolution.md#join-project-links)。下一步仍是属性满足证明与受控物化关联，分别定范围；本切片不意味着通用血缘或运行时逻辑替换已完成。

Spark 源码对照（`f63d1c2` 后续，仅文档）：已按固定 v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 读取并核对 11 个文件，明确 ExprId/输出重写、logicalLink、EnsureRequirements、QueryStageExec/LogicalQueryStage 与 AQE 再规划链路，见[标准设计](../design/README.md#spark-planning-source-review)。将前序“贯通字段映射”收窄为转换边界的输出身份、物理来源关联和真实物化切点，不先建设全 Task 通用血缘；PG/adapter 职责不变。实现方案待实施，未运行 Spark/cspark 引擎、未新增 TPC-DS 证据，共享计算继续暂缓。

本次职责边界核对（`68644a4`，仅文档）：确认 PG 自行初始规划 → adapter 翻译 → cspark 独立执行前优化/分布规划 → 执行中 AQE → DuckDB 任务内优化。PlannedStmt 入口符合架构，不把 Query 直接导出作为既定目标。当前缺口与首选最小切片见[标准设计](../design/README.md#planning-boundary-next)：保留已有计划存储，在 master 编译期补 Join/Project 的关系输出到 RDD/Stage/片段字段映射；不改运行时代码，方案待实施。当前 build_bound_dataset 只取规划结果的 .graph，已有 bindings 尚未沿正常链路传递。本轮只做文档/源码核对，未新增引擎或 TPC-DS 验证；共享计算继续暂缓。

当前 Q19 切片（基线 `eb3a074`）已验收：两层 InnerJoin 的有限重关联保留既有等值分布契约、来源类型和残余谓词；非空 Hash/广播及真实 PG fixture 通过。最终完整主 CTest 68/68（733.41 秒），独立 metadata 2/2、frontend adapter 1/1；原始 99 条 27/99 精确一致，仅新增 Q19，无回退。原数据 Q19 为空，非空 fixture 聚合 49.36 单独补证。原始 Q19 SQL 作为摘要固定的测试 fixture，未修改正文；详情见[进展记录](../work-items/architecture-evolution.md#q19-reassociation)。共享计算仍暂缓。

前序完成：第一阶段 PG → C++ 关系转换基础。已实现作用域/位置绑定、由内而外定型、普通 FROM 子查询、安全 CTE 内联及各层排序/LIMIT；沿用 BoundPlan v4 与现有执行主体。真实 PG 双 Worker 验证通过；最终主完整回归一次 68/68（743.09 秒）、独立 metadata 2/2、frontend adapter 1/1，336 个冻结输入摘要复核不变。原始 99 条 26 条精确一致，新增 Q21/Q34/Q46/Q62/Q65/Q68/Q73/Q79，原有 18 条全部保留；72 条编译拒绝，Q19 仍在分布规划阶段失败。完整交付与唯一验证报告见[作用域和派生关系](../work-items/relational-scopes.md)。

前序长目标切片已验收（基线 `35efbac`，运行制品 `8173ed8`）：关系图访问、物理决策/片段构造边界及首批四条有界逻辑规则已实现；普通 PG AQE 合并与右广播保留完整统计/计划证据。最终完整主回归 68/68（765.10 秒）、metadata 2/2、frontend adapter 1/1；原始 99 条保持 26/99，无新增或回退。普通 PG/AQE 在发布后、消费提交前 SIGKILL master 的固定 Worker 重放已补证（pg_resident 1/1，85.96 秒），不等同 Portal/成员注册 HA；Q19 公共分布契约的证据与最小方案已记录。详见[唯一进展记录](../work-items/architecture-evolution.md)。共享计算继续暂缓，核心契约问题记录证据后继续独立部分；不推送。

已确认目标：将 Spark 对应的 SQL 计划/优化、分布式规划、RDD/Stage/Task/Shuffle、调度恢复及 AQE 能力持续迁移到现有 C++ cspark，DuckDB 负责节点内计算。没有采用 JVM Spark/Catalyst、Driver/Executor 或 JNI 路线。架构不是每轮功能开发的重新选型题；实际正确性/职责冲突须以源码、复现和影响说明提出，架构变更先讨论。普通兼容功能补齐在授权范围内直接完成。

此前架构梳理授权（仅保留历史）：**先推进架构分层，暂不推进共享计算功能。** 基于 `9a027ec`，先梳理 PG adapter → BoundPlan v4 → master lowering → Dataset/RDD/Exchange → LocalPlan/Task 的当前链路，明确关系语义、分布式实现选择及任务片段各自承载的信息、字段身份和类型/属性交接；再选择已有算子上的最小完整切片验证边界。围绕实际使用补节点遍历、替换和校验基础，不先建立无使用者的通用优化器，也不复制计划体系。原始 TPC-DS 通过数用作回归证据，不作为架构演进顺序的唯一依据。此次确认不授权立即修改运行时代码。

此前架构梳理完成（基线 `8e73e25`，仅文档）：已核对 PG/Portal → BoundPlan v4 → 来源解析 → build_bound_dataset → plan_rdds → compile_rdd_graph → 调度/TaskSpec → Worker/DuckDB 调用链。主要差距为关系图/片段共用 LocalPlan、分布决策/片段构造混合、缺少通用跨层输出映射；标准设计已明确三层职责和[最小改造及验收](../design/README.md#plan-layering-slice)。首个待实施切片是在现有 v4 Join 上分开关系访问、Hash/右广播决策和物理构造，继续用 Dataset/RDD/Exchange；不先新增 AST/计划容器、wire 或通用优化器。当前仅方案完成，运行时提取与新验收均未实施；未重跑引擎或原始 99 条。源码对应、82 个本地链接/锚点及差异检查通过；336 个既有运行/测试/制品摘要复核不变，仅证明本轮未改变制品，不构成新分层验收。

**暂缓事项：共享计算与物化 CTE（非当前主线，未实施、未验证）。** 保留“一个逻辑 producer、多处 consumer、输出字段映射、有效 Attempt/generation、失败重算与释放”的后续议题；默认多引用及显式 MATERIALIZED CTE 继续明确拒绝，不为了覆盖当前 14 条首次门禁错误而提前实现。将来恢复此项时先讨论语义、结果引用和生命周期契约。暂缓的是新增共享计算功能，不撤销现有 DAG/物化/恢复资产，也不妨碍架构层明确未来物化结果的关联位置。

长目标方向（架构、规则、物理规划与受限 AQE 已授权；已知 SQL 能力补齐于 2026-10-25 获后续授权，核心契约变更仍先讨论）：

1. 明确关系逻辑计划、分布式物理计划与 Task 片段的职责，提取作用域/属性绑定、节点访问/改写和规则基础，本轮已接通已有算子范围的派生表与安全非递归 CTE，物化及关联子计划仍待契约讨论。
2. 逐步完善分布/排序属性、partial/final 状态、候选策略和统计，复用当前 Dataset/RDD/Exchange 与调度恢复。
3. 将现有 AQE 接到普通 PG 主路径，证明有效物化统计、实际计划/消费任务改写、结果及失败恢复，再扩展剩余计划重优化。
4. 按固定 Spark 版本建立能力—源码—C++ 契约—测试对应；以原始 SQL/来源类型补更多算子，不用绕过编译或改数据类型换取通过。

前序 SQL 验收：[标量函数与集合判断](../work-items/scalar-functions.md)。前序原始 TPC-DS 从初始 0/99，经算子 6/99、表达式/类型 10/99 到 18/99 精确一致；80 条编译拒绝，Q19 在分布规划阶段失败。首次缺口仍包含复杂查询/派生来源、内部子计划参数、窗口、外连接、STDDEV_SAMP、GROUPING 和 collation；不是单纯“还缺几个函数”。小规模 SF=0.01、单机双 Worker，不能外推为 TPC-DS 全面兼容或性能结论。

前序组合制品主完整回归一次 68/68（729.20 秒）、元信息 2/2、独立 frontend adapter 1/1；运行源码/测试/二进制哈希复核不变。收尾仅清理 baseline runner 的尾随空格，Python AST 一致；固定 Q96 的原始末尾空行及 SHA 保持。此次提交及文档整理复用该证据，不重复 quick 或完整引擎回归。完整日志留在 `runs/scalar-functions-validation/`，数据与原始 99 条在 `runs/tpcds-sf001/`。

[单机多进程验收](../work-items/multiprocess-closure.md)的历史范围为 19/19、元信息 2/2，后续组合回归覆盖其测试。当前查询闭环为一个 master、两个独立 C++ Worker，PG 与 Catalog 可另有进程，不是三个物理主机。旧流水化 P2—P5、外部格式扩展、Linux 新路径、物理多机、HA 和性能容量仍需单独明确范围。

## 3. 最近交付与证据

| 交付 | 实现与集成状态 | 验证及限制 |
|---|---|---|
| [分布式批处理主链路](../work-items/distributed-batch-execution.md) | 已合入 main | [验证记录](../work-items/distributed-batch-validation.md)：42 项分次取得通过证据，包含真实失败和修复，不是一次全仓通过 |
| [范围源文件复用](../work-items/distributed-batch-validation.md#后续切片范围源文件复用验收) | 同 Worker、查询内复用范围任务的完整下载 | Worker 检查与 9 项相关场景通过；首次仍传完整文件，无跨 Worker/查询共享 |
| [流水化 P1](../work-items/input-compute-pipeline.md) | 就绪文件进入单输入逐行计算，复用输出 writer，完整任务发布 | 最终 9/9 相关验收，48.98 秒；未做全仓回归、聚合/Join 流水或性能验收 |
| [main 快进集成](../work-items/distributed-batch-validation.md#main-集成与证据保留) | 56 个来源提交，运行源码一致，20 份日志保留 | 复用上述分支证据，未重新构建原目录或重跑引擎；macOS ARM64/回环 |
| [内部事务与直接输出集成](../work-items/transactions-direct-integration.md) | 已完成的前序集成，包含 T03—T05、S05 和 Worker 输出失效 | 对应历史制品 `60d29bc` 主仓库 68/68、独立服务 2/2；不覆盖此后全部改动 |

其他交付和原始失败见[交付索引](../work-items/README.md)。历史测试只属于对应制品；当前验收结论以上文摘要及对应交付记录为准。本次文档不增加物理多机、生产容量或性能优势结论。

## 4. 文档分工

| 入口 | 维护内容 |
|---|---|
| [总体设计](../design/README.md) | 目标职责、状态归属与跨模块契约；不代替实现和验收 |
| [研发路线图](roadmap.md) | 阶段、依赖与验收条件；候选项不自动构成实施授权 |
| 本页 | 当前推进的切片、完成情况、下一步及阻塞 |
| [模块映射](../modules.md) | 当前源码归属与构建依赖 |
| [使用与协议](../README.md) | 入口、配置、接口和支持边界 |
| [交付索引](../work-items/README.md) | 对应制品、实施过程、失败、修复和最终证据 |
| [历史资料](../history/README.md) | 退役路线和历史盘点，不作为当前实施计划 |

## 5. 更新规则

- 开始工作：读取[研发路线图](roadmap.md)、本页、总体设计及相关任务卡，核对实际基线；写清本次目标和下一步。
- 状态使用“待讨论、已确定、进行中、阻塞、完成、取消”；验证状态另写“未验证、聚焦通过、完整回归通过”及对应制品，不能用“完成”替代验证说明。
- 阶段交接：更新已完成部分、剩余工作、阻塞和可直接继续的动作；没有代码变化也可交接设计结论。
- 结束任务：交付记录保存最终证据，本页更新摘要；未完成事项明确转回待办或关联后续任务，不能随任务关闭消失。
- 验证遵循[测试选择规则](../testing.md)：开发按行为聚焦、切片交付覆盖完整影响范围、main 集成按一致制品证据复用规则决定范围；公共变更影响不明时全量。提交本身不触发全量，已覆盖的 quick 不重复，纯文档不重跑引擎。
- 每次更新修改日期；整理基线仅代表首次盘点，后续任务各自记录实际基线。历史交付保留原始验证结论，不改写成当前状态。

后续能力推进见 [SQL 能力矩阵](sql-capabilities.md)：类型、函数、聚合、窗口、Sort/Join、DISTINCT 与 UDF 分批闭环。LocalPlan v16 的12个文本函数已通过聚焦6/6（40.59秒）与真实resident组合专项，见[本批记录](../work-items/architecture-evolution.md#text-functions-v16)；尚未作为新的原始 TPC-DS 全量验收结果。

LocalPlan v17 单参数 SUM/AVG/MIN/MAX DISTINCT 已完成，聚焦6/6（46.98秒）、真实resident多域/Join/HAVING/ROLLUP专项通过，见[本批记录](../work-items/architecture-evolution.md#distinct-aggregates-v17)。FILTER、多参数COUNT及统计DISTINCT继续列在能力矩阵，不计作已实现。

聚合 FILTER 已沿 typed CASE 参数闭环，保持原分组与错误分支短路；聚焦5/5（41.73秒），真实resident含NULL、空组、DISTINCT、STDDEV、错误参数保护和HAVING/ROLLUP通过，见[记录](../work-items/architecture-evolution.md#aggregate-filter-case)。窗口FILTER/多参数COUNT/统计DISTINCT仍待补；前文“FILTER待补”仅为v17切片历史状态。

LocalPlan v18 同spec混合排名与聚合窗口已完成，最终聚焦7/7（57.53秒）、真实resident含并列ROWS顺序一致性和排名后置条件专项通过，见[交付记录](../work-items/architecture-evolution.md#mixed-window-v18)。沿原Gather/native Window，偏移帧、窗口FILTER/DISTINCT及一般排序满足仍待补。

LocalPlan v19 ROWS显式移动帧已完成，最终聚焦7/7（46.21秒）与窗口合并resident专项通过，含BIGINT极值、预编译参数和空帧；见[记录](../work-items/architecture-evolution.md#rows-frame-v19)。RANGE值偏移、纯排名偏移、GROUPS/EXCLUDE、窗口FILTER/DISTINCT仍拒绝。私有COUNT只用于任务内FOLLOWING溢出归一，不开放共享计算。

LocalPlan v20 常用数值标量已完成：FLOOR、CEIL/CEILING、TRUNC、SIGN、MOD及%，聚焦7/7（55.61秒），最后PG动态scale门禁的frontend复测1/1（5.91秒），最终resident组合/Describe/错误零交付通过；见[记录](../work-items/architecture-evolution.md#numeric-functions-v20)。动态DECIMAL TRUNC scale及其他数学/新类型仍在矩阵中。

LocalPlan v21 SMALLINT纵向类型已完成，受影响范围11/11（72.13秒），最终resident含OID21/二进制参数与结果、溢出零交付、GROUP/ROLLUP/Join/窗口/集合通过，见[记录](../work-items/architecture-evolution.md#smallint-v21)。Parquet保持16位来源；Iceberg无对应类型而拒绝，其他新类型未自动开放。

LocalPlan v22 REAL/FLOAT32纵向类型完成：受影响11/11（75.65秒），真实resident 10条组合与7组binary参数通过，见[记录](../work-items/architecture-evolution.md#float32-v22)。PG OID700、Parquet FLOAT与有限binary32保真；NaN payload不保证，Iceberg写入未开放。原始99历史数字未更新。

布尔聚合BOOL_AND/EVERY、BOOL_OR沿Spark降低为MIN/MAX：受影响7/7（55.17秒），真实resident 12条组合与错误门禁通过，见[记录](../work-items/architecture-evolution.md#boolean-aggregates)。复用既有LocalPlan、Partial/Merge和窗口，不新增协议版本；窗口FILTER/DISTINCT仍拒绝。

SQL UDF准入缺口已实际复现：安全IMMUTABLE函数也在PG inline前拒绝；6条门禁反例均零结果，volatile序列未消耗，见[记录](../work-items/architecture-evolution.md#sql-udf-admission)。这是源码/反例证据，未开放UDF；下一实现须同时保留权限、缓存失效与参数求值契约。

LocalPlan v23统计扩展已完成：VAR_SAMP/VAR_POP/STDDEV_POP与VARIANCE/STDDEV别名、四种单参数统计DISTINCT；受影响7/7（56.87秒），真实resident16条组合及NULL/非有限错误边界通过，见[记录](../work-items/architecture-evolution.md#statistical-aggregates-v23)。仍用完整组/窗口原生DOUBLE，不开放标量统计Partial/Merge；NaN/legacy等Spark差异已记录，原始99条未复跑。

LocalPlan v24分区候选Top-K已完成：直接有限Sort→Limit在Gather前按limit+offset裁剪，最终仍一Task全局Sort/Limit；受影响10/10（59.57秒），真实resident12条组合与3组预编译绑定通过，见[记录](../work-items/architecture-evolution.md#local-top-k-v24)。LocalTopK是Partition节点，旧Global含义不变；AQE行袋coalesce暂拒绝候选片段。一般分布排序/跨Project与共享计算仍未开放，原始99历史数字不更新。

LocalPlan v25 DATE九字段EXTRACT已完成：固定字段/字面NULL、INTEGER Describe、ISO周/无0年/DOW语义、非有限错误与函数ACL保留；受影响8/8（60.29秒），追加Worker NULL专项1/1（1.79秒），真实resident11条组合通过，见[记录](../work-items/architecture-evolution.md#date-extract-v25)。动态字段、DATE_PART→TIMESTAMP、epoch/时间戳/interval仍拒绝；原始99历史数字不更新。

PG Portal ABI 2原始函数EXECUTE权限已闭环：普通/已准备28次撤权零行42501、4组实现函数不误伤、嵌套/CTE/Query序列化/游标通过；受影响前端13/13累计验证，最终完整resident193.65秒，见[记录](../work-items/architecture-evolution.md#function-acl-portal-v2)。PG/模块/部署/console需ABI2匹配，新依赖为`.deps/pg-function-acl`，旧ABI1安装保留；LocalPlan仍v25，原始99未跑。

DATE_PART(text,date)已映射到现有v25九字段提取并保持DOUBLE/OID701；仅精确pg_catalog内置重载，沿ABI2保留原函数权限，未开放一般SQL UDF或TIMESTAMP。验证见[记录](../work-items/architecture-evolution.md#date-part-alias)。前文DATE_PART拒绝为v25初次交付时状态。

LocalPlan v26 NULL安全比较接入：IS DISTINCT FROM / IS NOT DISTINCT FROM返回BOOLEAN NOT NULL，复用现有Scalar/原生比较与ABI2函数权限；验收见[记录](../work-items/architecture-evolution.md#null-safe-equality-v26)。NULL安全Join沿右广播NestedLoop，尚未新增HashJoin键改写。

布尔六种IS [NOT] TRUE/FALSE/UNKNOWN已沿Spark的NULL安全比较/NULL检查转换，结果BOOLEAN NOT NULL；协议仍v26，原始函数权限保持，验收见[记录](../work-items/architecture-evolution.md#boolean-tests)。

LocalPlan v27文本LPAD/RPAD已接：2/3参数、Unicode码点、NULL/负长度/空填充及过大分配门禁；验收见[记录](../work-items/architecture-evolution.md#text-padding-v27)。BINARY填充及其余正则/分割函数仍待补，原始99历史结果不变。

LocalPlan v28 NULLIF已接固定内置向量实现：保留第一自有结果类型、nullable=true和原始比较权限，不复制左表达式；验收见[记录](../work-items/architecture-evolution.md#null-if-v28)。不是通用With、UDF注册或共享关系计算的完成证据。

LocalPlan v29行内GREATEST/LEAST已接：忽略NULL、全NULL返回NULL、显式共同类型和错误门禁，保留PG单参数形式；验收见[记录](../work-items/architecture-evolution.md#extrema-v29)。复用原生函数绑定，不新增聚合策略或UDF能力。

LocalPlan v30 CONCAT_WS文本连接已接：仅分隔符决定NULL性、跳过NULL内容并保留空串，单参数形式由新managed PG精确重载及任务内typed NULL适配；验收见[记录](../work-items/architecture-evolution.md#concat-ws-v30)。新frontend部署记录builtin_compatibility_revision=1，旧目录保留且不自动升级；数组、通用转文本/UDF仍拒绝。

NULL安全Join直接列键已沿既有Hash/Broadcast接入：Auto/Shuffle保留NULL分桶，Worker原生NOT DISTINCT条件，原v26谓词wire不变；验收见[记录](../work-items/architecture-evolution.md#null-safe-hash-join)。前文v26右广播边界为初次交付历史；CAST/计算键、复合分布键及专用NULL偏斜AQE仍待补。

安全计算Join键已沿现有Project→Hash/Broadcast接入，包括既有安全表达式和扩宽CAST；整个Join谓词须通过可失败求值门禁。验证见[记录](../work-items/architecture-evolution.md#computed-join-keys)。PG已提供的输入计算属性保持原边界，窄化CAST/可失败残余不被本规则提前；无新wire、调度或共享计算能力。

多参数COUNT下一契约已核对：PG缺少签名且本地聚合只承载单参数；ROW包装的NULL去重语义不能等同Spark多参数。resident门禁/独立域反例通过，另复现无别名并列COUNT因重复结果名被拒绝。详见[记录](../work-items/architecture-evolution.md#count-arity-contract)，均为待实现缺口，不计新增SQL能力。

PG重复结果标签已沿原PlannedStmt恢复，内部存储仍保持唯一名和字段ID；覆盖默认COUNT/常量标签与算子组合，详见[当前交付](../work-items/architecture-evolution.md#duplicate-result-labels)。前文无别名并列COUNT拒绝为1fc8005复现时状态，独立BoundPlan不新增显示标签元数据。

LocalPlan v31多参数COUNT普通/去重已贯通PG兼容签名、参数向量、完整组Hash/Gather和Worker任务内元组NULL守卫；fresh frontend兼容revision2，ABI2不变，旧目录不自动注册。29条resident组合及权限/参数/错误专项通过，最终范围见[交付记录](../work-items/architecture-evolution.md#multi-count-v31)。前文多参数COUNT拒绝/待设计为历史状态；窗口、向量partial/merge及Expand分布去重仍待补。

LocalPlan v32窗口多参数COUNT已沿原Gather/native Window贯通完整、累计ROWS/RANGE、移动ROWS及同spec混合排名；复用revision2签名/ABI2。专项33条真实查询与5000行Worker场景通过，最终验收见[记录](../work-items/architecture-evolution.md#window-multi-count-v32)。前文窗口多参数拒绝为v31时状态；窗口DISTINCT/FILTER按固定Spark仍拒绝，向量partial/merge未因此开放。

普通多参数COUNT已接既有零/单分组键partial/merge，以整行NULL谓词CASE计数，再沿原SUM/COALESCE零归一化；DISTINCT及complete-only混合保持完整组。真实10条原SQL及物理选择专项通过，最终验收见[记录](../work-items/architecture-evolution.md#multi-count-partial-merge)。同时纠正上批窗口网络mode分支未触发，实际6组由本批执行次数断言验证，旧“4组”声明不再作为证据。

多分组键普通Aggregate已沿既有partial/merge扩展全部键前缀与状态偏移，首键Hash、桶内按完整键合并；零/单键布局保持，complete-only及GroupingSets不变。真实20条与原始Q3/Q18/Q42/Q52严格子集通过，详见[记录](../work-items/architecture-evolution.md#multi-group-partial-merge)。前文多键partial待补为历史状态；完整99未复跑。

纯GROUP BY/整行SELECT DISTINCT已沿现有Aggregate接分区预去重与完整键merge，无新wire版本；NULL/空/常量及组合保持。13条真实SQL、原始Q38/Q87严格子集通过，最终范围见[记录](../work-items/architecture-evolution.md#partition-local-distinct)。常量被PG转为等价Limit时沿原路径，聚合DISTINCT、Expand、子集Deduplicate和共享CTE未因此开放。

LocalPlan v33已接COVAR_SAMP/COVAR_POP双参数协方差：typed DOUBLE参数、成对NULL排除、完整组普通/去重/FILTER及现有窗口，零对NULL、一对sample NULL/population0。保持完整组/窗口Gather，未把统计值误作可相加状态；Portal ABI2及兼容revision2不变。验证与剩余边界见[记录](../work-items/architecture-evolution.md#covariance-v33)。原始99历史统计未更新。

LocalPlan v34已接CORR双参数相关系数，沿完整组及既有窗口执行，支持独立DISTINCT/FILTER/ROLLUP域；成对NULL排除、nullable DOUBLE、单对/零方差按PG规范NULL。同spec窗口计算之后只规范CORR结果列，统计不接标量partial/merge。20条真实双Worker查询、独立±1公式/PG零方差及协议/跨chunk验证见[记录](../work-items/architecture-evolution.md#correlation-v34)。通用UDF、回归族、共享CTE和物理多机未开放，原始99历史结果不更新。


最新SQL整批收尾（运行时3117538）：原始99条仅完整运行一次，默认20秒78/99正确；Q88单独180秒上限下60.77秒严格一致，累计79。相对fdc9b32起点新增26、回退0；相对前序完整验收新增0、回退0，mismatch0、非超时执行错误0。20条重复CTE首门禁仍受共享/物化CTE暂缓边界限制，99/99目标未完成。各类型/函数/group/window/sort/join/distinct/count独立增量及UDF设计的实现/专项/后续缺口见[整批审计](../work-items/architecture-evolution.md#sql-capabilities-final)，未将通用UDF或新类型清单标成完成。本次复用已验收受影响范围，不跑重型全仓回归；455项输入摘要复核未变，仅文档收尾。


最新授权：用户已解除共享计算/物化CTE暂缓，按[两步方案](../design/README.md#cte-two-step-authorized)开始实现。第一步默认确定性多引用CTE安全内联开发中；第二步真实查询内共享物化仍待接入，不能把内联计作共享执行。前述3117538原始99结果仅为历史制品；新原始20条开发子集和最终验收另记。

第一步确定性多引用CTE已实现并通过14条真实组合专项，原始20开发子集越过旧CTE首门禁：13正确、4超时、3进一步暴露source-less Result/空关系门禁。展开后文本比较collation重建缺口已按PG标准分配修复，原始3条错误从collation推进到空关系门禁。完整验收见[第一步记录](../work-items/architecture-evolution.md#cte-inline-authorized)；不是共享物化完成或新完整99结果。第二步继续，无需逐项确认。


2026-10-26共享物化第二步运行时增量：BoundPlan v5共享根元数据→关系优化身份/完整字段围栏→最终Dataset/RDD→中立物化Stage，再组织各消费者布局。PG仍生成v4，MATERIALIZED入口尚未开放，不能将运行时测试记作20条原始SQL通过。标准契约见[共享根运行时](../design/README.md#cte-shared-root-runtime)，当前证据与剩余工作见[交付记录](../work-items/architecture-evolution.md#cte-shared-root-runtime)。继续推进PG作用域/引用映射后才运行最终原始99。


2026-10-26共享CTE SQL贯通：PG显式MATERIALIZED不可变非递归SELECT现生成v5共享根；QueryScope词法CTE绑定、RTE/Var类型刷新、CteScan单生产者转换和独立引用Project已接通，Portal ABI2和Task/ExecutionPlan不变。24条双Worker真实SQL、参数/Describe/权限/错误、保存计划单生产者与PG停止后的三种恢复专项通过；默认安全内联14条及关系能力连续专项通过。原始受阻20条复验13正确/4超时/3空关系门禁，未变SQL/来源/比较器、未跑完整99；继续补这7条及自动复用能力，完整范围记录见[SQL贯通验收](../work-items/architecture-evolution.md#cte-materialized-sql)。


LocalPlan v35空关系已接PG恒假Result→公共零来源图→单分区Dataset/RDD→零输入Task→DuckDB原生LogicalEmptyResult；没有伪造来源表/文件，也不开放一般literal/VALUES。开发专项空聚合/分组/ROLLUP、UNION/集合/外连接/标量/CTE、NULL、DECIMAL及权限和PG停止后三种零输入恢复已推进；原始Q74默认20秒正确，Q4/Q11已接受但首次默认20秒超时，延长上限后均严格正确。默认统计与延长验证分开，最终制品相关3条和受影响范围验收见[记录](../work-items/architecture-evolution.md#empty-relation-v35)；完整99仍待整批最终制品，仅阶段记录不宣称全部完成。


2026-10-26用户进一步收窄本任务：继续算子、类型、内置函数及SQL语义能力，超时和性能优化另开任务；不以降低耗时扩大优化器或调度变更。已写出的空分支传播实验及保存计划剖析未合入运行时，保存在Git stash `deferred performance work: empty propagation and saved-plan profiling`，补丁副本 `runs/q04-profile-baseline-8670cdc/deferred-empty-propagation.patch`。实验bound_plan/typed_execution 2/2通过（54.17秒）；实验原始Q4仍默认20秒超时、Q11/Q74严格一致，报告 `runs/empty-propagation-original3/report.json`，这不是恢复后运行时的新验收。恢复运行时源码至8670cdc并重新构建；保留既有共享/物化CTE与有类型空关系功能。后续功能正确性、未验证语义与默认时限分列，完整99仍未复跑。


LocalPlan v36文本REPEAT已贯通：text/INTEGER、UTF8字节重复、NULL严格传播、非正次数空串及PG实际字节上限分配前拒绝。5000行Worker与10条双Worker真实SQL、参数/Describe/权限及共享CTE/聚合/窗口组合专项通过；最终范围与限制见[交付记录](../work-items/architecture-evolution.md#text-repeat-v36)。无调度/AQE或性能优化变更，原始SQL/来源类型/精确比较标准未改，完整99未复跑。


REGR_COUNT已按Spark RuntimeReplaceableAggregate沿既有双参数COUNT贯通，结果BIGINT NOT NULL；PG原DOUBLE输入/权限保留，普通/去重/FILTER、窗口和关联未匹配0覆盖。20条真实双Worker/3分区组合专项及独立成对计数、空域、参数与ACL通过，最终影响范围见[记录](../work-items/architecture-evolution.md#regr-count)。没有新增计划协议、调度/AQE或性能优化；其他回归族未计为完成，原始99历史结果不更新。


LocalPlan v37成对回归均值已实现REGR_AVGX/REGR_AVGY：nullable DOUBLE、成对NULL排除、PG整对DISTINCT域、FILTER保护与现有窗口，保持完整组原生执行。Worker5000行独立AVG/成对去重公式及真实双Worker专项已通过；最终影响范围与剩余边界见[记录](../work-items/architecture-evolution.md#regression-means-v37)。用户最新要求先保证原始SQL能执行且正确，允许延长时限；Q14/Q23/Q31/Q64按每条1800秒上限开发验证中，默认20秒超时与功能正确性分列，不进入性能优化。


原先4条默认超时case已按用户优先正确性的要求延长验证：Q23 37.27秒、Q31 23.68秒、Q64 139.91秒，以及Q14 150.66秒，均ordered_equal。Q14首次触发现有admission60秒期限，CLI显式配置到1800000ms后完成，默认调度/重试规则不改；两份报告与完整范围见[记录](../work-items/architecture-evolution.md#regression-means-v37)。这是开发子集累计证据，不替代最终制品完整99。

框架开销修正（2026-10-26，基线f5925c3）：正常AQE更新使用查询内AdaptivePlanWriter增量追加，避免逐次加载并重放此前整条修订链；本次决策校验、不可变记录格式/预算、发布先于任务激活及显式恢复完整重放保持。HA留待后续。Q96/Q83/Q88同SQL同数据对照与受影响范围验收见[本轮记录](../work-items/architecture-evolution.md#aqe-incremental-writer)；最终受影响范围17/17通过，Q83请求15.64→7.55秒，Q88本轮基线RPC失败→15.42秒严格一致；单轮诊断不作为稳定基准。

AQE编码去重（基线6a71fc4）：本次决策的规范计划编码复用于比对、记录和已提交内存状态；不改变校验、记录格式或恢复语义。原始三条诊断及受影响17项验收见[本轮记录](../work-items/architecture-evolution.md#aqe-canonical-plan-reuse)，受影响范围17/17通过；本轮单轮Q83 7.38→6.41秒、Q88 16.37→14.23秒，均严格一致，非稳定性能基准。

控制面计时（基线b2acadb）：仅增加主Stage窗口的AQE/准备派发/完成确认及子段区间，显式扣除并发重叠、不改优化逻辑。Q83/Q88严格一致，AQE区间占Stage窗口60.0%/76.2%，内部record/activate为最大两项；6/6受影响范围通过。计量定义见[基准口径](../benchmarking.md)，结果见[本轮记录](../work-items/architecture-evolution.md#control-phase-timings)。

AQE record定点修正（基线6f3f396）：内存逐字段执行契约比较替代两次纯判等完整编码，保留候选重算/最终编解码校验/独立已提交状态与原恢复记录。原始Q83/Q88最终制品严格一致，record段1.378→0.882秒、4.605→2.615秒，占Stage 28.2%→21.4%及39.2%→27.3%；最终8/8通过，单轮诊断不当稳定基准，范围验收见[本轮记录](../work-items/architecture-evolution.md#aqe-record-native-comparison)。

AQE activation observability (2026-10-26): state/exception contract reviewed and
optional bounded trace + histogram snapshots added without optimizer/codec or
recovery-policy changes. Q88 exact bag_equal; 24 activations take 2.712s, of which
comparison-only full plan encodings take 2.321s/85.6%. Affected regression 6/6,
including 19 recovery cases; local diagnostic export is not distributed telemetry
or atomic activation certification. See [record](../work-items/architecture-evolution.md#aqe-activation-observability)
and [usage](../benchmarking.md#aqe-activation-trace-and-metrics).

AQE activation comparison optimization (2026-10-26): private writer-owned
codec-validation evidence plus exact native comparison removes two redundant
activation encodings, while standalone callers retain a codec gate. Original
Q88 bag_equal; activation 2.712 -> 0.389s, Stage share 27.1% -> 4.95%, request
12.45 -> 10.12s (single-run diagnostic). Final affected 7/7 with 19 recovery cases;
no HA, atomic-install or full99 claim. See [record](../work-items/architecture-evolution.md#aqe-activation-native-comparison).

AQE record observation (2026-10-26): original Q88 bag_equal; record 2.586s,
encode+roundtrip 43.2%, candidate recomputation 25.6%, independent snapshot decode
20.6%, write/publication combined 2.9%. Added trace/metrics only; no optimization
or recovery behavior change. Final affected 7/7 including 19 recovery cases.
Next candidate is reuse of the codec-decoded independent state, retaining all
wire checks and alias isolation. See [record](../work-items/architecture-evolution.md#aqe-record-observability).

AQE codec snapshot reuse (2026-10-26): the writer retains the independently decoded
result of mandatory encoding validation, removing its second snapshot decode.
Q88 bag_equal; record 2.586 -> 2.013s, Stage share 35.9% -> 29.6%, request
9.42 -> 9.11s (single-run diagnostic). Full current 60-test invocation initially
59/60: one S3 test assumed resolved rather than preserved symlink paths. Corrected
only that fixture expectation; its original test passed on retest, reusing the
unchanged binary's other 59 passes and 19 recovery cases. See [record](../work-items/architecture-evolution.md#aqe-snapshot-reuse).

AQE opt-out (2026-10-26): default on, coordinator-serve --aqe on|off and per-query
C++ NetworkOptions::aqe_enabled. Effective policy is saved (on context v1, off
context v2) and reported in timings; existing revision replay is preserved.
Q88 ABBA two samples each: mean on 8.93s vs off 4.86s, same 88 Worker tasks,
all strict bag_equal; small-data diagnostic only. Build/Q88 only, no automated
or recovery tests by user instruction. See [record](../work-items/architecture-evolution.md#aqe-policy-switch).
