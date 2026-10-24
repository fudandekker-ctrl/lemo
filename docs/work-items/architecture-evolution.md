# C++ 规划、优化与主路径 AQE 长目标

日期：2026-10-24。授权基线 `35efbac`；本轮允许持续实施架构、有界逻辑优化、分布式物理规划和普通 PG 主路径受限 AQE。原始 TPC-DS 99 条、来源类型及数据不变；共享计算/物化 CTE 暂缓。核心公共契约问题先保存证据与最小方案，继续独立工作。本地按功能提交、不推送。

## 阶段一：类型化关系访问与物理决策

已实现：`plan/bound_graph.hpp` 的 BoundGraphView 借用既有 v4 存储并提供拓扑、来源、输出字段与子引用解析；不复制 AST、不改公共 wire。`master/relational_planning.hpp` / `planning/relational.cpp` 提供纯 RelationalDecision，分开分布要求、保守输出分区属性及实际片段构造，原 build_bound_dataset 委托同一规划入口。现有 Join、聚合和 Sort/Limit 都使用该决策边界；partial/merge 继续调用原 append_aggregation，不新造状态算法。绑定结果记录关系节点、派生 Dataset、输出字段映射与决策理由，不承接运行时权威。

Auto 保持保守 Hash；显式右广播保留左侧覆盖与右侧完整输入。完整 Join 谓词独立于首个分发键，未删除其余等值条件或残余过滤。Single 是已证明单分区，Hash 属性只在能明确对应输出字段时保留；不基于属性消除 Exchange，不推断跨任意片段边界的排序保持。新视图位于共享 plan 库，物理决策位于 master；frontend-only 不依赖 master/Worker。

新增现有 bound_plan/typed_execution 用例使用同一 v4 图验证两种真实分布、同类型字段换位、第二等值键、残余过滤、重复匹配、NULL 与空侧数据。非空 fixture 参考结果恰为 5 行；测试核对实际 Exchange 和精确双向 EXCEPT ALL，不只比较日志理由。聚焦 dataset/typed_execution/bound_plan **3/3（8.67 秒）**；真实 resident **1/1（73.18 秒）**。原始 99 条阶段验收 **26/99 精确一致，原通过集合全部保留，oracle 99/99**，见 `runs/architecture-evolution-stage1/report.json`。模块边界 210 个文件通过。完整集成回归仍待长目标阶段收口，不将聚焦结果表述为新制品全仓通过。

日志在 `runs/architecture-evolution-validation/`。当前新增 AQE 观察：普通 PG 阶段执行期间已发现 result-coalescing.plan 和多份 adaptive-revisions；这表明存在主路径候选生效，后续需保存查询身份、原/有效计划和统计/恢复证据，不能再假设所有普通 PG 查询都未接通 AQE。查询释放后相关运行目录可清理，文件瞬时存在不等于持久交付证据。

## 本次实现状态（完整验收后更新）

- 有界逻辑规则：已实现首批四条规则，详见阶段二；不代表通用优化器完成。
- 物理规划深化：关系/决策/片段边界已接入，后续根据具体需要增加属性证明与聚合规划验证，不顺手改变交换布局。
- 主路径 AQE：普通 PG 合并与右广播已取得查询身份、双侧统计绑定和有效计划证据；任务覆盖限制仅按已证明的改写域放行，固定 Worker 的运行中崩溃/重放已补证，managed 注册/会话 HA 不在当前证明内。
- 完整验收：最终主 CTest 68/68、metadata 2/2、frontend adapter 1/1；原始 99 条 26 条精确一致，详细结果见末尾。阶段探测不替代最终证据。

## 阶段二：有界关系规则（2026-10-25）

master 的 `relational_optimizer.cpp` 在物理决策前复制既有 BoundPlan，执行删除恒等投影、合并相邻投影、Filter 穿过安全 Project、裁剪不用的安全投影列。每次成功改写重验公共图，默认最多 16 轮/256 次，表达式替换受深度和规模限制。来源 Schema、公共结果 Schema、字段类型及 NULL 元数据保持；只返回仍成立的恒等节点别名，表达式合成不冒充字段身份等价。物理规划结果携带规则记录，不建立第二套计划或运行状态。

规则参考固定 [Spark v4.0.1 Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 的 CollapseProject、ColumnPruning、PushPredicateThroughNonJoin 和有界规则批次；C++ 实现范围更窄。共享生产者不接收单消费者的过滤下推；不穿过 LIMIT/聚合/Join 等边界；可能溢出、失败的投影既不提前丢弃也不移到后续过滤之后；保守可空性不一致时保留边界，不重推导祖先类型。列裁剪不修改来源契约，并为 COUNT(*) 保留非零宽度。此阶段不实现 Join 重排、谓词穿 Join、常量折叠或成本模型。

`bound_plan` 验证规则实际触发、不可变原图、收敛、开关/预算、共享消费者、LIMIT 与错误边界；`typed_execution` 用同图开关规则后在真实协调器/Worker 上核对精确行袋、排序和 LIMIT/OFFSET，并验证后续丢行不能掩盖前序溢出。聚焦 3/3（9.34 秒），补充原生执行 2/2（8.30 秒），resident 1/1（73.19 秒），模块边界 212 个文件通过。原始 99 条在 `runs/architecture-evolution-stage2/report.json`：26/99 精确一致，通过集合与阶段一完全相同；oracle 99/99，72 条编译拒绝，Q19 物理规划失败保持。相对最初 18/99 增加 8 条来自此前作用域转换交付，不归因于本次规则。日志见同一 validation 目录中的 optimizer-*。完整最终集成回归仍待后续阶段收口。

## 阶段三：主路径 AQE 的改写域及证明

单输入分区合并原先扫描全图，任一 Task.local_plan 都直接拒绝；实际只需要证明被合并阶段及被重映射的逐行消费者。现将拒绝限定到这些改写域，生产者与无关分支定义不改动；表写仍全图拒绝，Join/倾斜候选的独立限制不变。`dataset` 新用例构造形状不同的生产者片段，核对其原样保留、持久化/重放有效计划完全一致，并分别验证合并目标和更远下游覆盖仍拒绝。

`pg_resident` 新普通查询使用现有分组 COUNT、3 分区、双 Worker，在 Extended Portal 暂停期间复制 job 及完整证明，再继续读取并核对 23 行精确行袋。首次聚焦 2/2（82.78 秒，其中 resident 81.33 秒），证据 `runs/pg-resident-kw9l9hq7/main-path-aqe/`：消费 stage 0 从 3→1、生产 stage 1 保持 1，绑定原计划摘要、generation 1 和 producer task 0/attempt 0 的选中回执。补强后的测试还会直接断言任务数、原摘要和回执路径，纳入最终回归。该查询证明现有普通主路径已能合并；不声称这是新接入全部 AQE 或新获得 99 条覆盖。

现有 NetworkOptions 没有 AQE 开关。新增关闭开关并保持恢复配置一致将涉及公共配置/恢复契约；本轮不为测试增加该契约，保留最小方案为后续显式查询规划配置与持久上下文绑定。当前对照采用原计划/有效计划及同一 SQL oracle，不能宣称完成普通主路径 AQE 开/关对照。当时普通 PG 故障后的计划重放证据仍缺失，现已由末尾独立时点控制场景补证；组件重放不冒充该组合场景。

## 最终整合验收选择

本轮改变 master 的关系规则、物理 lowering、AQE eligibility 和全局构建输入，影响不能只限定到单个模块，依 docs/testing.md 选择一次无过滤主 CTest（当前注册 68），另运行 metadata 与独立 frontend adapter，并运行原始 99 条。聚焦日志保留为开发证据；最终结果见末尾，之前聚焦及探测失败均保留。共享计算、新 SQL 算子、通用优化器、成本模型、多键 Exchange 消除、普通 PG 所有 Join/AQE 组合及物理多机仍不作为本轮已完成能力。

普通 Join 补充：`runs/pg-resident-ne93ln1t/main-path-aqe-join/` 保存普通自连接的实际右广播记录，左右 producer 分别 stage 1/2，consumer stage 0 保持 3 个任务，两侧各 1 个生产任务，23 行精确一致。此补充 resident 聚焦 1/1（83.36 秒）。最终测试分别验证主/次来源 generation 和选中回执，不能用左侧统计冒充双侧证明。开发中生产片段 fixture 曾误用要求非零关系 ID 的绑定辅助函数而失败，已改为合法 Task 子坐标表达式后通过；不属于 bootstrap 故障或生产引擎失败。

恢复组合探测的实际失败：`aqe-replay-main-path.log`（33.50 秒）尝试恢复暂停 Portal 已成功终结的任务副本，被既有 `query is terminal; reconcile publication instead of resuming tasks` 拒绝。这不是环境故障，亦不据此删除终态记录或放宽恢复围栏。测试改为明确验证终态拒绝及原计划不变。它不能证明运行中 Coordinator 崩溃后的普通 PG/AQE 组合恢复；需要在 AQE 发布后、结果终结前控制故障的专用场景，该阶段先记录验证缺口，既有网络恢复及组件候选重放纳入完整回归；末尾后续切片补上运行中时点。

## 需另行讨论的核心契约边界：Q19

原始 Q19 包含六来源等值连接及地址/门店邮编的 SUBSTRING 不等式；当前前端编译接受，但实际图在 `relational.cpp::select_relational_implementation` 找不到跨子输入等类型列等值键而拒绝。`protocol/local_plan.cpp::equi_join_keys` 只接受直接列等值（可在 AND 中搜索）；`plan/dataset_graph.cpp` 的公共分布正确性校验同样对每个 InnerJoin 强制要求这种键，再验证两侧 Hash 布局或合法广播。因此不能只删除 lowering 的拒绝、强行 Gather 两侧来声称修复。

最小兼容优先方案：保存原始 PG 导出图，确认不等式所在子树和字段映射后，在自有关系层对纯 InnerJoin 的已证明安全区域做有限重关联，将可用的等值连接先建立，完整不等式仍作为原语义谓词执行；必须证明字段身份、重复/NULL、表达式失败边界和结果 Schema，不做无证明的通用重排。若该方案仍不足，备选才是显式单分区非等值 Join 的公共分布证明：两侧完整覆盖且同一唯一任务、保持谓词及输出契约，并补公共校验、原生执行及恢复矩阵。后者涉及改变已有分布契约，需先讨论，不能作为本轮顺带改动。当前只记录方案，未实施，未声称 Q19 已修复。

最终 99 条期间额外保存了同一原始 Q19 的 compile-only 公共图（未改 runner、SQL 或类型）：`runs/architecture-evolution-validation/q19-original.bound`，SHA256 `bb17f55af137661355b71347b76d48590e258dfeb2f4adce982760991d5c3f29`。图中节点 6 是来源 5 customer_address（节点 1→2）与来源 6 store（节点 3→4→5）的 InnerJoin，谓词只有两个 SUBSTRING 的 `<>`；节点 31 才把该子结果通过两个等值条件连接到其余来源。这确认了当前图确实继承了 PG 的非等值中间连接顺序，不是 SUBSTRING 不识别或漏掉整个查询的等值谓词。前述有限重关联方案仍需专门实现与验证，未据此改动既有公共契约。

## 最终整合结果（2026-10-25）

运行制品提交 `8173ed8`，前序功能提交 `e70ea1a`（关系访问/物理决策）与 `c851ff0`（有界规则）。最终按上述选择只运行一次主完整 CTest：**68/68，765.10 秒**，含 Hudi/S3/真实 PG、typed_execution、网络综合、DAG 修复及全部六个拆分恢复场景；独立 metadata **2/2，1.09 秒**，独立 frontend adapter **1/1，0.36 秒**。模块边界 212 文件、68 项注册/标签、Python 语法、文档本地目标及差异检查通过。主制品与源码/测试/构建输入 **343 项摘要在最终回归和原始 99 条结束后全部不变**。文档收尾不重新触发引擎回归。

最终原始 SQL 在 [report.json](../../runs/architecture-evolution-final/report.json)：**26/99 精确一致，27 条编译接受，72 条编译拒绝，Q19 分布规划失败，0 条结果不一致**；oracle 99/99，固定来源映射 24/24。SQL、来源类型及 SF=0.01 数据清单保持。相对最初 18/99 增加 Q21/Q34/Q46/Q62/Q65/Q68/Q73/Q79，来自此前 `9a027ec` 作用域转换交付；相对该 26/99 基线，本轮新增 0、回退 0。这个结果证明兼容性保持，不证明原始 99 条全部支持或性能提升。

本次普通 PG AQE 最终证据：`runs/pg-resident-9mztbiai/main-path-aqe.json` 与 `main-path-aqe-join.json`；完整原计划/证明/选中回执保存在相邻目录。前者 consumer 3→1，后者持久右广播并保留 3 个 probe 任务，两条各 23 行精确一致；generation、两侧完整选中 Attempt 及终态拒绝重执行均由测试断言。组件候选重放和真实网络恢复通过，但没有把它们表述成普通 PG 在 AQE 后运行中崩溃的完整组合证明。

唯一汇总 [summary.json](../../runs/architecture-evolution-validation/summary.json)，输入摘要 [validated-inputs.json](../../runs/architecture-evolution-validation/validated-inputs.json)，主日志 [main-final.log](../../runs/architecture-evolution-validation/main-final.log)，详细故障断言输出 [main-final-details.log](../../runs/architecture-evolution-validation/main-final-details.log)。独立构建和原始 99 条日志在同一 validation 目录。均为 macOS ARM64、单机双 Worker/loopback，未验证新 Linux 路径、物理多机或生产性能容量。

本次在已有算子范围完成关系访问→有界规则→物理决策→现有片段构造的可校验交接，并取得普通主路径受限 AQE 证据；它不是整个 C++ Spark 目标的完成。跨 RDD/Stage 的一般字段来源映射、通用属性满足/Exchange 消除、成本模型、其余 SQL 能力仍待后续切片；固定 Worker 的上述恢复组合由末尾后续切片补证。共享计算/物化 CTE 未实现；Q19 的公共分布契约问题按前节方案等待讨论。所有提交仅本地，不推送。

## 后续切片：普通 PG 在 AQE 发布后的运行中崩溃恢复

此前暂停 Portal 已终结的副本不能验证此时点。本切片只扩展既有 `pg_resident` 场景，并增加 test-only `scripts/test_pg_aqe_recovery.py` 辅助；没有新测试注册、生产故障开关、运行接口或调度状态。测试启动真实 standalone Worker，经公共 register 协议注册到正常 master，在该测试 Worker 的 CSP1 前端拦住含 Exchange 输入的提交；其他请求原样转发。普通 PG 查询产生自己的 BoundPlan/物理图/AQE，测试不手工拼装物理计划。Worker status 确认消费 Attempt 未被提交后，才允许控制端 SIGKILL master；此时必须已有 AQE 持久记录和选中生产回执，且没有 terminal.intent。

测试随后使用同一原目录和固定 Worker 地址调用正常 resume-query，读取其原生 remote result 记录并通过协议下载/校验摘要，与 DuckDB oracle 精确比较。查询按 nullable amount 分组，前 23 行形成 20 个结果组，其中 NULL 组 COUNT=4；证明重复与 NULL 语义。必须验证 consumer 3→1、生产任务数不变、原计划和 AQE 摘要不变、生产回执和选中 Attempt 不变，恢复消费者 Attempt 严格递增。原 resident 的已终结 Portal 失去 master 后报错和 PG 本地会话可用性检查保留。

首次开发聚焦 `aqe-inflight-development.log`：pg_resident 1/1（84.35 秒），证据 `runs/pg-resident-n0p7fx_q/main-path-aqe-crash.json`，producer stage 1/task 0/attempt 0 被复用，consumer stage 0/task 0 从未确认的 attempt 0 恢复为选中 attempt 1，20 行精确一致。随后补强 Worker unknown-attempt、精确任务数与 Attempt 递增的自动断言；最终完整 pg_resident 范围 **1/1（85.96 秒）**，见 `aqe-inflight-final.log`，最终证据 `runs/pg-resident-iclrzb6b/main-path-aqe-crash.json`。

范围限制：这是普通 PG 生成计划在计算中崩溃后，经正常计算恢复入口接管的闭环；不是 PG Portal 自动续接、master 成员/会话 registry HA 或 managed Worker 注册恢复。当前 fixture 的 standalone Worker 经公开注册参与正常调度，恢复时使用固定地址，以保持已有恢复契约；不据此放宽 managed Worker 的 registration 围栏。两 Worker 主路径合并/广播证据与真实网络其他故障仍复用前序完整验收。

验证选择：未改变产品运行源码、CMake、协议或依赖，前序冻结输入中 242 项运行/构建输入和 cspark/cspark_pg 主制品摘要均一致。只扩展既有场景、不调整测试注册/标签或选择规则，依据 docs/testing.md 的证据复用规则，最终运行完整 `pg_resident` 影响范围；68/68、独立服务与原始 26/99 结果属于同一运行制品，可复用，不重复无关全量或 99 条。不声称这次把所有 68 项再次运行。

## 本轮授权范围核对

| 要求 | 当前对应与证据 | 结论 |
|---|---|---|
| PG 前端、自有关系语义、C++ 物理规划/AQE、DuckDB 局部计算的职责，沿单一计划/调度链 | 标准设计 3.2 与 4.5；BoundGraphView、RelationalDecision、既有 GraphBuilder→RDD→Stage/Task，模块边界及 frontend-only adapter | 既有算子主路径已建立并验收；不引入并行权威 |
| 来源/字段/类型化子结果及实际需求的节点转换基础 | 前序作用域转换、BoundGraphView::resolve、RelationalBinding、每节点精确 Schema 核对；同类型字段换位、NULL、空侧及多等值/残余谓词用例 | 保留类型/身份及求值边界；一般跨阶段来源系统另列未来目标 |
| 有界逻辑优化 | 四规则、每次校验、预算和改写记录；真实优化开/关精确结果与错误保持测试 | 已实现并验证，不等于通用优化器 |
| 已有 Join/聚合/Sort/Limit 的物理决策与片段交接 | 独立实现/分布要求/输出属性，复用聚合状态展开及现有 Dataset/RDD/Exchange；typed_execution、PG 和完整回归 | 已验证现有范围，不宣称成本搜索或 Exchange 消除 |
| 普通 PG 主路径受限 AQE 及有效物化关联 | 原始/有效计划、generation、双侧 Attempt；普通合并、广播及本切片 SIGKILL 后固定 Worker 重放 | 该范围证据闭合；Portal/registry HA 未扩展 |
| 原始 TPC-DS 99、SQL 和来源类型不变 | report.json 的固定清单、oracle 99/99、来源 24/24、26/99 精确一致；18→26 的来源及本轮零回退单列 | 已完成阶段验收，未承诺 99 条全部兼容 |
| 核心契约问题先记录；共享计算继续暂缓 | Q19 原始公共图及两处等值键校验、最小兼容重关联/单任务替代方案；managed 恢复边界明确 | 未越过需讨论的契约，独立部分完成；未实现共享计算 |
| 标准设计/当前状态、按功能本地提交、不推送 | 标准设计/开发入口与本记录，三个运行功能提交及后续测试边界提交 | 已保存源码、验证、实际失败和限制；最终工作区检查另行确认 |

本轮完成的是用户授权的已有算子范围内架构、有界规则、物理规划和受限主路径 AQE 闭环，长期 C++ Spark 能力迁移仍有后续工作；这些未来范围不被称为本轮已经实现。
