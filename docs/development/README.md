<!-- 当前连续任务起点 fdc9b32；整批最终 99 条尚未运行。 -->
# 开发进展

更新日期：2026-10-25。本轮基线 `3a8de87`，作用域/派生关系切片已完成并通过最终验收。前序运行时代码收尾提交为 `2cbc192`（多进程验收 `7ef2d89`、原始 TPC-DS 基线工具 `7a67884`）。前序 main `3582e13` 及历史切片的原始失败、修复和验证保留在交付记录。当前架构以[标准设计](../design/README.md)为准，不从旧任务卡自动恢复工作。

当前连续补齐已实现两批（基线 `9290597`）：首批 `0047540` 接通 Q51 所需累计 ROWS/RANGE、完整 frame 排序、窗口 STDDEV_SAMP（LocalPlan v10）；第二批追加 DENSE_RANK/ROW_NUMBER 和同 spec 多排名结果（LocalPlan v11）。保留类型/NULL/原字段身份，完整 Gather 后 Worker 原生窗口执行，顶层过滤在全部排名后；SQL/来源类型不变，不扩共享计算/AQE。

最终原始 99 条默认 20 秒 **52/99 精确一致**（前批 51/99，仅新增 Q51，无回退），53 条接受、46 条明确拒绝；Q88 为唯一超时，mismatch 0；同制品 Q88 单独延长至 180 秒正确，累计 53 条。最终聚焦 4/4（44.51 秒），新增累计 12、DENSE_RANK 18、ROW_NUMBER 12 个真实 Worker 场景通过，resident 同次覆盖新增排名/累计/统计组合和原始非空 Q49/Q51/Q12/Q63。重型全回归继续暂缓，不声称全仓通过。见[唯一交付记录](../work-items/architecture-evolution.md#window-batch)。

后续门禁主要为分组集/ROLLUP/GROUPING、标量/关联子查询和内部执行参数；具体代码证据、公共语义影响及最小方案已进入[标准设计](../design/README.md#remaining-relational-contracts)，这些部分已获当前连续补齐任务授权，按独立语义边界推进。固定来源类型全部映射成功，首门禁暂未暴露新类型/UDF需求，不能据此断言深层表达式均支持。共享计算/物化 CTE 继续暂缓；偏移/GROUPS/EXCLUDE、排名与聚合同 spec、通用 UDF loader 未实现。

2026-10-25 连续补齐第一项：LocalPlan v12 显式分组集/ROLLUP/CUBE/GROUPING 已接通 PG adapter→C++ master 完整 Gather→DuckDB 原生聚合，独立开发原始 Q22/Q67/Q77/Q80/Q86 全部正确。非空 resident 9 项覆盖 NULL/重复集/空总计/位序/HAVING/AVG/窗口，聚焦 local_plan/bound_plan/pg_adapter/typed_execution 4/4（37.65 秒），含新增 Worker 非空/空与持久图/不完整 Gather 拒绝。当前不是完整 99 条结果；后续继续子查询。共享计算/物化 CTE 不开放。

第二项：v13 非关联单列标量子查询已接通，原始 Q9/Q44/Q54 开发正确；resident 11 条正例及 3 条多行错误（含外层空关系）通过，聚焦 4/4（40.09 秒）。零行 NULL/单行 NULL/多行报错，HAVING、嵌套与 LIMIT 均走同一 C++ 执行链。关联/EXISTS/IN 与未识别内部参数继续明确拒绝，整批最终 99 条待收尾。

第三项：v14 等值关联全局聚合/EXISTS 等价转换与 Semi Join 已接通。此前 46 个拒绝项的开发复测有 24 条正确、22 条拒绝，其中 20 条为多引用/物化 CTE 边界，Q45 为 OR 内 ANY SubPlan、Q58 为 DECIMAL 比较共同精度；这是开发子集，不是整批最终 99 条。非空原始 Q32/Q92 保持 manifest SQL/来源类型，均返回 90.00；另覆盖 COUNT 空输入默认值、NULL、OR/NOT EXISTS、重复外层行。

第四项：v15 非关联单列 IN/NOT IN 的 Mark Join 已接通，原始 Q45 开发 ordered_equal；非空原始 fixture 两行 10.00/20.00，UNKNOWN 行明确剔除。resident 9 条合成正例+原始 Q45 通过，聚焦 4/4（40.29 秒），新增4种空/非空袋的真实 Worker MARK 场景，完整 Broadcast 篡改拒绝。仅剩已发现的独立 Q58 DECIMAL 比较缺口；共享/物化 CTE 20项继续拒绝，最终99条待收尾。

## 1. 当前状态

| 目标 | 当前已接入代码 | 仍需保留的边界 |
|---|---|---|
| SQL/转换 | BoundPlan v4、多来源内等值 Join、全局 Sort/Limit、DOUBLE/CASE/CAST/AVG 及标量白名单；普通 FROM 子查询、安全非递归 CTE；LEFT/RIGHT/FULL、左右 Anti、DATE 按天运算；INTERSECT/EXCEPT DISTINCT/ALL；整分区/无偏移累计 ROWS/RANGE 聚合窗口含 AVG/STDDEV_SAMP、数值 ABS、RANK/DENSE_RANK/ROW_NUMBER；原始 TPC-DS 默认条件 52/99 | 物化 CTE、关联/表达式子查询、未开放排名/偏移滑动窗口、零输入关系等仍拒绝，逻辑/物理分层和通用规则尚待演进；见[最新交付](../work-items/architecture-evolution.md#window-batch) |
| 调度与生命周期 | 全局 FIFO、异步任务传输/结果准备、取消/发布围栏、未知预留保留、旧 Attempt 隔离；入口见 task_scheduler/task_set_manager、DAG 与 Coordinator | 继续核对组合改写与恢复后的状态交接；无公平池、推测执行或 Master HA |
| 扫描 | 固定大小/打开开销分组、行组范围、正常 PG/BoundPlan 配置传递；入口见 planning/graph_builder.hpp、worker/local_plan.cpp | 本地文件 RPC 首次仍传完整文件，同 Worker 范围任务可查询内复用；范围是合法行组读取，不是网络范围传输；未知统计及不可拆行组回退 |
| Shuffle | 完整输入暂存准入、任务四路预取、Worker 全局四路/来源端点两路限额、取消、FetchFailed、删除失败保留额度、发送/元数据读取寿命 | 单输入逐行片段已接就绪文件消费；聚合/Join/缓存/范围输入仍等待预取；保持整块读取，暂存额度仍整任务预留 |
| AQE | 有效物化统计绑定、单输入/成对合并、双侧倾斜配对、直接消费者引用展开、多阶段有界决策链及恢复；入口见 planning/dataset.cpp、recovery/execution_context.cpp | 历史独立物化布局的改写证明保留；新固定图不按 Join/聚合额外切 Stage，本次只放行未改动的生产者任务覆盖片段，被改写阶段仍拒绝覆盖；普通 PG 合并证据见长目标进展 |
| Join | 旧入口统计 Auto、v4 保守 Hash、合法运行时右广播、带摘要的 Worker 查询内文件缓存及容量/释放；入口见 planning/logical.cpp、worker/shuffle_io.cpp | 复用 Parquet 文件，不共享 hash table；缓存阈值不证明解码内存；无通用跨查询持久缓存 |
| 结果交付 | 普通 PG 远端分区结果、Worker 有界保留、发布前 DAG 修复、按需分区暂存、有界游标/异步 Pending、类型化错误、消费租约、关闭/析构清理 | 每次仍下载一个完整分区，须满足暂存预算；发布后消费失败不重算；无 Worker 重启租约重建或持久游标偏移恢复 |

## 2. 当前任务与下一步

UNION ALL 纵向切片（基线 `d4939f0`，已完成并通过最终验收）：接通 PG Append/MergeAppend→已有 UnionAll；共享分支定型、位置/字段身份、NULL、重复行及分支/外层排序/LIMIT，已有 Narrow 映射覆盖不同父分区数，全局算子/Gather 保持单任务边界。最终主完整回归 68/68（749.20 秒）、metadata 2/2（0.82 秒）、frontend-only 1/1（0.44 秒）；完整原始 99 条 30/99 精确一致，新增 Q66/Q71/Q76、无回退，69 条编译拒绝，原 SQL/类型不变；真实 PG 原始 Q71 非空 fixture 总额 42.25。未改 PG core、公共计划/任务协议、恢复格式或 AQE，其他集合运算/纯常量业务分支拒绝，共享计算继续暂缓。唯一实施与失败/验证记录见[本轮交付](../work-items/architecture-evolution.md#union-all-slice)。

TPC-DS 缺口复测（基线 `ea8a7c6`，仅测试/盘点）：完整原始 99 条维持 27/99 精确一致、72 条编译拒绝，无新增/回退，oracle 99/99、原 SQL/来源映射不变。首次错误按类别为 shape/scope 25、CTE 14、Window 10、内部子计划参数 9、Outer Join 4、无谓词组合 3、聚合 2、GROUPING 1、函数 3、collation 1；首次失败会遮住其他缺口。源码、逐条语法盘点及建议候选见[唯一记录](../work-items/architecture-evolution.md#tpcds-gap-review)。未修改运行时代码/runner，未重复 CTest；共享计算继续暂缓，新增 SQL 能力待另定切片。

分布/排序满足与 Exchange 梳理（基线 `867c787`，仅设计）：核对 Spark 固定源码的 Distribution/Partitioning、ShuffleSpec、SortOrder、EnsureRequirements 与 Exchange reuse，对照 cspark 发现已有 RDD 键来源/布局校验可复用，主要缺口在 planner 尚未据此选择 Narrow。建议首批仅做串联 Join 经直接 Project/Filter 的精确单键 Hash 满足判断，排序建立明确的前缀/方向/NULL 与作用域规则，保留 SQL Sort。消除 Exchange 会影响融合及单 Join AQE 机会，须保守回退，不扩 AQE；完整证据、最小方案和未来验收见[标准设计](../design/README.md#distribution-ordering-slice)。本轮未改代码/协议/测试，未跑引擎，357 个已有运行/测试/制品摘要复核一致；不将前序 68/68、27/99 当作新方案验收。共享计算继续暂缓。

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

其他交付和原始失败见[交付索引](../work-items/README.md)。历史测试只属于对应制品；当前本轮 68/68 证据以本页第 2 节及作用域交付为准。本次文档不增加物理多机、生产容量或性能优势结论。

## 4. 文档分工

| 入口 | 维护内容 |
|---|---|
| [总体设计](../design/README.md) | 目标职责、状态归属与跨模块契约；不代替实现和验收 |
| 本页、[当前目标](goal.md) | 当前状态、下一步、待办及阻塞；目标页提供简短导航 |
| [模块映射](../modules.md) | 当前源码归属与构建依赖 |
| [使用与协议](../README.md) | 入口、配置、接口和支持边界 |
| [交付索引](../work-items/README.md) | 对应制品、实施过程、失败、修复和最终证据 |
| [历史资料](../history/README.md) | 退役路线和历史盘点，不作为当前实施计划 |

## 5. 更新规则

- 开始工作：读取本页、总体设计及相关任务卡，核对实际基线；写清本次目标和下一步。
- 状态使用“待讨论、已确定、进行中、阻塞、完成、取消”；验证状态另写“未验证、聚焦通过、完整回归通过”及对应制品，不能用“完成”替代验证说明。
- 阶段交接：更新已完成部分、剩余工作、阻塞和可直接继续的动作；没有代码变化也可交接设计结论。
- 结束任务：交付记录保存最终证据，本页更新摘要；未完成事项明确转回待办或关联后续任务，不能随任务关闭消失。
- 验证遵循[测试选择规则](../testing.md)：开发按行为聚焦、切片交付覆盖完整影响范围、main 集成按一致制品证据复用规则决定范围；公共变更影响不明时全量。提交本身不触发全量，已覆盖的 quick 不重复，纯文档不重跑引擎。
- 每次更新修改日期；整理基线仅代表首次盘点，后续任务各自记录实际基线。历史交付保留原始验证结论，不改写成当前状态。
