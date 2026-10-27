# C++ 规划、优化与主路径 AQE 长目标

日期：2026-10-24。授权基线 `35efbac`；本轮允许持续实施架构、有界逻辑优化、分布式物理规划和普通 PG 主路径受限 AQE。原始 TPC-DS 99 条、来源类型及数据不变；共享计算/物化 CTE 暂缓。核心公共契约问题先保存证据与最小方案，继续独立工作。本地按功能提交、不推送。

## 阶段一：类型化关系访问与物理决策

已实现：`plan/bound_graph.hpp` 的 BoundGraphView 借用既有 v4 存储并提供拓扑、来源、输出字段与子引用解析；不复制 AST、不改公共 wire。`master/relational_planning.hpp` / `planning/relational.cpp` 提供纯 RelationalDecision，分开分布要求、保守输出分区属性及实际片段构造，原 build_bound_dataset 委托同一规划入口。现有 Join、聚合和 Sort/Limit 都使用该决策边界；partial/merge 继续调用原 append_aggregation，不新造状态算法。绑定结果记录关系节点、派生 Dataset、输出字段映射与决策理由，不承接运行时权威。

Auto 保持保守 Hash；显式右广播保留左侧覆盖与右侧完整输入。完整 Join 谓词独立于首个分发键，未删除其余等值条件或残余过滤。Single 是已证明单分区，Hash 属性只在能明确对应输出字段时保留；不基于属性消除 Exchange，不推断跨任意片段边界的排序保持。新视图位于共享 plan 库，物理决策位于 master；frontend-only 不依赖 master/Worker。

新增现有 bound_plan/typed_execution 用例使用同一 v4 图验证两种真实分布、同类型字段换位、第二等值键、残余过滤、重复匹配、NULL 与空侧数据。非空 fixture 参考结果恰为 5 行；测试核对实际 Exchange 和精确双向 EXCEPT ALL，不只比较日志理由。聚焦 dataset/typed_execution/bound_plan **3/3（8.67 秒）**；真实 resident **1/1（73.18 秒）**。原始 99 条阶段验收 **26/99 精确一致，原通过集合全部保留，oracle 99/99**，见 `runs/architecture-evolution-stage1/report.json`。模块边界 210 个文件通过。完整集成回归仍待长目标阶段收口，不将聚焦结果表述为新制品全仓通过。

日志在 `runs/architecture-evolution-validation/`。当前新增 AQE 观察：普通 PG 阶段执行期间已发现 result-coalescing.plan 和多份 adaptive-revisions；这表明存在主路径候选生效，后续需保存查询身份、原/有效计划和统计/恢复证据，不能再假设所有普通 PG 查询都未接通 AQE。查询释放后相关运行目录可清理，文件瞬时存在不等于持久交付证据。

## 本次实现状态（完整验收后更新）

- 有界逻辑规则：首批四条及后续 Q19 两层 InnerJoin 局部重关联已实现；不代表通用优化器或多表排列搜索。
- 物理规划深化：关系/决策/片段边界已接入，后续根据具体需要增加属性证明与聚合规划验证，不顺手改变交换布局。
- 主路径 AQE：普通 PG 合并与右广播已取得查询身份、双侧统计绑定和有效计划证据；任务覆盖限制仅按已证明的改写域放行，固定 Worker 的运行中崩溃/重放已补证，managed 注册/会话 HA 不在当前证明内。
- 最新 Q19 制品验收：主 CTest 68/68、metadata 2/2、frontend adapter 1/1；原始 99 条 27 条精确一致，仅新增 Q19，无回退；非空原始 Q19 fixture 补证。前序制品与本次证据分开记录。

## 阶段二：有界关系规则（2026-10-25）

master 的 `relational_optimizer.cpp` 在物理决策前复制既有 BoundPlan，执行删除恒等投影、合并相邻投影、Filter 穿过安全 Project、裁剪不用的安全投影列。每次成功改写重验公共图，默认最多 16 轮/256 次，表达式替换受深度和规模限制。来源 Schema、公共结果 Schema、字段类型及 NULL 元数据保持；只返回仍成立的恒等节点别名，表达式合成不冒充字段身份等价。物理规划结果携带规则记录，不建立第二套计划或运行状态。

规则参考固定 [Spark v4.0.1 Optimizer.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 的 CollapseProject、ColumnPruning、PushPredicateThroughNonJoin 和有界规则批次；C++ 实现范围更窄。共享生产者不接收单消费者的过滤下推；不穿过 LIMIT/聚合/Join 等边界；可能溢出、失败的投影既不提前丢弃也不移到后续过滤之后；保守可空性不一致时保留边界，不重推导祖先类型。列裁剪不修改来源契约，并为 COUNT(*) 保留非零宽度。此阶段不实现 Join 重排、谓词穿 Join、常量折叠或成本模型。

`bound_plan` 验证规则实际触发、不可变原图、收敛、开关/预算、共享消费者、LIMIT 与错误边界；`typed_execution` 用同图开关规则后在真实协调器/Worker 上核对精确行袋、排序和 LIMIT/OFFSET，并验证后续丢行不能掩盖前序溢出。聚焦 3/3（9.34 秒），补充原生执行 2/2（8.30 秒），resident 1/1（73.19 秒），模块边界 212 个文件通过。原始 99 条在 `runs/architecture-evolution-stage2/report.json`：26/99 精确一致，通过集合与阶段一完全相同；oracle 99/99，72 条编译拒绝，Q19 物理规划失败保持。相对最初 18/99 增加 8 条来自此前作用域转换交付，不归因于本次规则。日志见同一 validation 目录中的 optimizer-*。完整最终集成回归仍待后续阶段收口。

## 阶段三：主路径 AQE 的改写域及证明

单输入分区合并原先扫描全图，任一 Task.local_plan 都直接拒绝；实际只需要证明被合并阶段及被重映射的逐行消费者。现将拒绝限定到这些改写域，生产者与无关分支定义不改动；表写仍全图拒绝，Join/倾斜候选的独立限制不变。`dataset` 新用例构造形状不同的生产者片段，核对其原样保留、持久化/重放有效计划完全一致，并分别验证合并目标和更远下游覆盖仍拒绝。

`pg_resident` 新普通查询使用现有分组 COUNT、3 分区、双 Worker，在 Extended Portal 暂停期间复制 job 及完整证明，再继续读取并核对 23 行精确行袋。首次聚焦 2/2（82.78 秒，其中 resident 81.33 秒），证据 `runs/pg-resident-kw9l9hq7/main-path-aqe/`：消费 stage 0 从 3→1、生产 stage 1 保持 1，绑定原计划摘要、generation 1 和 producer task 0/attempt 0 的选中回执。补强后的测试还会直接断言任务数、原摘要和回执路径，纳入最终回归。该查询证明现有普通主路径已能合并；不声称这是新接入全部 AQE 或新获得 99 条覆盖。

现有 NetworkOptions 没有 AQE 开关。新增关闭开关并保持恢复配置一致将涉及公共配置/恢复契约；本轮不为测试增加该契约，保留最小方案为后续显式查询规划配置与持久上下文绑定。当前对照采用原计划/有效计划及同一 SQL oracle，不能宣称完成普通主路径 AQE 开/关对照。当时普通 PG 故障后的计划重放证据仍缺失，现已由末尾独立时点控制场景补证；组件重放不冒充该组合场景。

## 最终整合验收选择

本轮改变 master 的关系规则、物理 lowering、AQE eligibility 和全局构建输入，影响不能只限定到单个模块，依 docs/testing/README.md 选择一次无过滤主 CTest（当前注册 68），另运行 metadata 与独立 frontend adapter，并运行原始 99 条。聚焦日志保留为开发证据；最终结果见末尾，之前聚焦及探测失败均保留。共享计算、新 SQL 算子、通用优化器、成本模型、多键 Exchange 消除、普通 PG 所有 Join/AQE 组合及物理多机仍不作为本轮已完成能力。

普通 Join 补充：`runs/pg-resident-ne93ln1t/main-path-aqe-join/` 保存普通自连接的实际右广播记录，左右 producer 分别 stage 1/2，consumer stage 0 保持 3 个任务，两侧各 1 个生产任务，23 行精确一致。此补充 resident 聚焦 1/1（83.36 秒）。最终测试分别验证主/次来源 generation 和选中回执，不能用左侧统计冒充双侧证明。开发中生产片段 fixture 曾误用要求非零关系 ID 的绑定辅助函数而失败，已改为合法 Task 子坐标表达式后通过；不属于 bootstrap 故障或生产引擎失败。

恢复组合探测的实际失败：`aqe-replay-main-path.log`（33.50 秒）尝试恢复暂停 Portal 已成功终结的任务副本，被既有 `query is terminal; reconcile publication instead of resuming tasks` 拒绝。这不是环境故障，亦不据此删除终态记录或放宽恢复围栏。测试改为明确验证终态拒绝及原计划不变。它不能证明运行中 Coordinator 崩溃后的普通 PG/AQE 组合恢复；需要在 AQE 发布后、结果终结前控制故障的专用场景，该阶段先记录验证缺口，既有网络恢复及组件候选重放纳入完整回归；末尾后续切片补上运行中时点。

## Q19 讨论时的契约边界（后续采用兼容重关联方案）

原始 Q19 包含六来源等值连接及地址/门店邮编的 SUBSTRING 不等式；当前前端编译接受，但实际图在 `relational.cpp::select_relational_implementation` 找不到跨子输入等类型列等值键而拒绝。`protocol/local_plan.cpp::equi_join_keys` 只接受直接列等值（可在 AND 中搜索）；`plan/dataset_graph.cpp` 的公共分布正确性校验同样对每个 InnerJoin 强制要求这种键，再验证两侧 Hash 布局或合法广播。因此不能只删除 lowering 的拒绝、强行 Gather 两侧来声称修复。

最小兼容优先方案：保存原始 PG 导出图，确认不等式所在子树和字段映射后，在自有关系层对纯 InnerJoin 的已证明安全区域做有限重关联，将可用的等值连接先建立，完整不等式仍作为原语义谓词执行；必须证明字段身份、重复/NULL、表达式失败边界和结果 Schema，不做无证明的通用重排。若该方案仍不足，备选才是显式单分区非等值 Join 的公共分布证明：两侧完整覆盖且同一唯一任务、保持谓词及输出契约，并补公共校验、原生执行及恢复矩阵。后者涉及改变已有分布契约，需先讨论，不能作为本轮顺带改动。该讨论阶段只记录方案；后续用户授权的兼容重关联实现及验收见末尾，非等值分布契约未改变。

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

验证选择：未改变产品运行源码、CMake、协议或依赖，前序冻结输入中 242 项运行/构建输入和 cspark/cspark_pg 主制品摘要均一致。只扩展既有场景、不调整测试注册/标签或选择规则，依据 docs/testing/README.md 的证据复用规则，最终运行完整 `pg_resident` 影响范围；68/68、独立服务与原始 26/99 结果属于同一运行制品，可复用，不重复无关全量或 99 条。不声称这次把所有 68 项再次运行。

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

<a id="q19-reassociation"></a>
## Q19 后续切片：两层 InnerJoin 有界重关联

基线 `eb3a074`。用户先讨论后授权实现兼容优先方案；不改变核心契约、SQL 或来源类型，暂缓共享计算。原始图中节点 6 的地址/门店不等式连接与节点 31 的两条等值条件，匹配 `(A ⋈θ B) ⋈(p∧q) R`；规则改为 `(A ⋈p R) ⋈(θ∧q) B`。R 子树内部不改，聚合/排序/LIMIT 保持原位置。此处未删除协议及公共分布图的等值键校验，也未实现非等值分布算子。

`master/planning/relational_optimizer.cpp` 新规则在现有有界批次内调用，只穿过直接字段投影；要求单消费者、参与子树只含输入/安全投影/过滤/已有等值 InnerJoin。按三侧边界的“输出节点＋字段 ID”解析旧引用，临时携带第二个 Join 和原外层输出仍需的字段，最后恢复原外层 Schema/类型/NULL/字段身份。只有两个新 Join 都有直接等类型列等值键，且候选通过公共图校验后才整体替换；无证明、预算或身份空间不足时保留原图。每次成功移除一个缺少等值键的 Join，不为已合法 Join 生成反向候选，因而不搜索多表排列、不依赖成本估计、不按 SQL 编号特判。

安全证明局限于规则内部。一般函数仍沿公共 requires_acceptance 判断；SUBSTRING 仅允许 typed VARCHAR 列的固定正向前缀（起点 1、非负常量长度且不超过 INT32_MAX），参数常量中的整数 cast 必须逐层精确可表示。固定值避开 cspark 负长度错误分支及 DuckDB 1.4.3 的 offset/length 范围检查，正起点下区间修正没有整数溢出；合法 VARCHAR 的长度由原生字符串表示约束。此依据核对 pinned `src/function/scalar/string/substring.cpp` 和 Worker 适配；不改变全局函数声明、不省掉 Worker 中间验收。动态/负长度、危险整数转换、算术、LIKE 等未证明可失败表达式不移动。对资源耗尽不作“重排前后同样内存峰值”的承诺。

开发证据：bound_plan 新增规则触发、原图不变、收敛、开关、镜像两侧引用、常量整数转换、错误边界、缺少第二等值键、共享与 LIMIT 拒绝；首轮 1/1（0.49 秒），补充 1/1（0.43 秒）。真实 typed_execution 对相同三表图在 Hash 与右广播执行，重复匹配产生 9 行，包含 Unicode 同/异前缀、NULL 键/邮编、DECIMAL 值与三侧分别为空；双向 EXCEPT ALL 和精确 Schema 核对通过，未优化图仍按原分布契约拒绝。该聚焦 typed_execution/bound_plan 2/2（8.57 秒）。

真实 PG 双 Worker 的原始 Q19 非空 fixture 沿用 pin 中八张表的完整来源类型，销售记录不带 Q96 时间引用以保持其原断言；重复地址×重复销售聚合为 `49.36`，相同前缀与 NULL 邮编排除。`pg_resident` 1/1（80.26 秒），证据 `runs/pg-resident-b4kx9tkj/q19-acceptance.json`。新增 `scripts/tpcds/queries/q19.sql` 与既有 pin/数据集的原文 SHA256 完全一致，不重写业务 SQL。原 SF=0.01 Q19 聚焦在 `runs/q19-reassociation-development/report.json` 已执行且 ordered_equal；该结果为空，非空语义依靠上述 fixture 补证。

最终验证选择：规则可影响所有 v4 规划及 Stage/恢复组合，本轮不只以 bound_plan/typed_execution 或空结果验收。完成源码、文档、模块与依赖预检后，按 docs/testing/README.md 对最终制品运行一次完整主 CTest、独立 metadata、独立 frontend adapter，再运行完整原始 99 条；不会重复已被最终集合覆盖的 quick。最终结果见下节。日志使用 `runs/architecture-evolution-validation/q19-*`，前序完整证据不冒充本次新制品结果。

### Q19 最终交付结果（2026-10-25）

修正宽度守卫后的最终完整主回归 **68/68（733.41 秒）**，其中 resident 84.41 秒、typed_execution 8.23 秒、bound_plan 3.09 秒；含所有存储、真实 PG、网络综合及拆分故障恢复场景。独立 metadata **2/2（0.69 秒）**、frontend adapter **1/1（0.09 秒）**。此前因守卫补充中断的回归和宽来源 fixture 超时按前节保留，不记成成功，也不误记为 bootstrap 失败。最终 345 项源码/测试/构建输入与主制品摘要从重新冻结至完整回归和原始 99 条结束均未变化。模块边界 212 个文件、68 项注册/标签、Python 语法、文档本地目标及差异检查通过；文档收尾不再触发引擎回归。

原始 [99 条报告](../../runs/q19-reassociation-final/report.json)：**27/99 精确一致，27 条编译接受且全部执行通过，72 条编译拒绝，0 条结果不一致**，oracle 99/99、来源 24/24。相对前序 26/99 仅新增 Q19，原通过集合全部保留；最初 18/99 基线的 18 条也全部保留。原始 SQL SHA、来源类型、SF=0.01 数据文件与 manifest 摘要保持。Q19 的原数据结果为空；最终真实 PG 非空证据 [q19-acceptance.json](../../runs/pg-resident-57vvry3l/q19-acceptance.json) 使用原 SQL/来源类型、双 Worker/3 分区，返回 `42,brand,43,maker,49.36`，并有独立 9 行 Hash/广播重复/NULL/Unicode/DECIMAL 行袋用例支撑，不能把原数据的空结果单独当作正确性证明。

唯一 Q19 汇总 [q19-summary.json](../../runs/architecture-evolution-validation/q19-summary.json)，最终输入摘要 [q19-validated-inputs.json](../../runs/architecture-evolution-validation/q19-validated-inputs.json)，主日志 [q19-main-final.log](../../runs/architecture-evolution-validation/q19-main-final.log)，故障与场景详细输出 [q19-main-final-details.log](../../runs/architecture-evolution-validation/q19-main-final-details.log)。本次按完整功能边界本地提交、不推送。未改变核心公共契约、PG core、Worker 语义或调度体系；未实现通用 Join 枚举/成本模型、动态 SUBSTRING 的移动证明或共享计算。验证仍限 macOS ARM64、单机 loopback，不能外推物理多机或性能优势。

<a id="join-project-links"></a>
## Join→Project：逻辑来源关联和输出字段映射（基线 e16e308）

### 目标、实现与范围

按标准设计中 Spark v4.0.1 的输出身份、logicalLink 和逻辑/物理桥接机制推进首个切片，继续 PG 规划→adapter 翻译→cspark 独立优化/规划。新增 master 编译证据，不是第二套计划、调度器或运行物化权威；不改核心公共契约，共享计算继续暂缓。

- `RelationalBinding` 保留优化后关系输出 Schema、关系字段→Dataset 字段映射和直接列输出的来源坐标。Project 别名、重排和裁剪不靠名称或数字 ID 相等推断来源；计算表达式不冒充恒等字段。
- `StagePlanner` 复用 collect/leaf/build_stage，在实际构造处捕获 RDD 根→片段节点；覆盖融合、输入读取、Narrow 分区副本/UnionAll 和 Task 专属片段，并移除未进入最终计划的临时 Stage 关联。
- `compile_bound_graph` 沿现有 Dataset→RDD→ExecutionPlan，以 `RDD.dataset_id` 组合逻辑/物理链接；核对 Schema、类型/NULL、端口、字段身份和 Join/Project 直接子输入引用。正常 v4 `lower_bound_plan` 经过该校验，新旧路径计划编码一致。
- 无逻辑绑定的聚合状态等中间 Dataset 不标最终逻辑节点；每项链接只代表 Task 局部边界，不证明整个关系已完成/可复用。诊断调用可保留 master 编译结果，普通接口校验后释放附带信息；ExecutionPlan/journal 不保存它，AQE 尚不消费它。

### 开发验证与环境

扩展既有 `bound_plan`/`typed_execution`，覆盖 Hash/右广播、融合、重排/别名/裁剪、计算表达式非恒等、DECIMAL(18,2)/NULL、不同编号域、Stage 输出及聚合中间状态。负例含同类型字段交换、真实 Join 表达式串到另一侧（通用 validate_plan 接受而新增来源校验拒绝）、非法 RDD 和缺失输出关联。真实 Worker 检查重复/NULL/残余谓词的精确行袋，以及不均匀 probe 分区的 Task 专属片段。

实际开发失败：首次测试编译漏传 encode_plan 的既有 query_id 参数，修正测试调用；首次聚焦的任务覆盖断言失败，因为纯来源会在一个端口合并文件，没有产生不同片段形状，改用 probe Filter + 五个分片形成不均匀 Narrow 映射，保留原行袋。补齐了读取边界与 UnionAll 组合边界校验，未更改执行语义、等待预算或测试注册。系统 python 缺少 duckdb 的帮助预检失败，改用仓库已有 `.deps/iceberg-tools/bin/python`，未安装/修改依赖。

最终开发聚焦：bound_plan/typed_execution **2/2（9.84 秒）**；pg_bound_plan/pg_relational/pg_aggregation **3/3（39.68 秒）**。构建、模块边界（213 个源码/头文件）及差异检查通过。日志统一在 `runs/relational-links-validation/`，最终回归前冻结 357 个源码/测试/构建及制品摘要。

### 最终验收（2026-10-25）

正常 v4 lowering 和共享 StagePlanner 均有改动，按 docs/testing/README.md 选择最终制品主完整 CTest 一次，包含真实 PG/Worker、网络故障、AQE 恢复及存储消费者；独立 metadata 按系统集成要求补验。原始 99 条复用 SF=0.01 数据、固定 SQL SHA/来源类型，对比前序 27/99 和最初 18/99。独立 frontend adapter 的源码与构建输入未改，不重新 provision，不将旧证据记作本轮新测试。Linux、物理多机、性能容量和通用 AQE 不在本次验收范围。


最终主完整 CTest **68/68（764.30 秒）**，含全部拆分网络/恢复及存储场景；其中 typed_execution 8.73 秒、bound_plan 2.91 秒、pg_resident 76.44 秒。独立 metadata **2/2（1.06 秒）**。唯一[汇总](../../runs/relational-links-validation/summary.json)、[主日志](../../runs/relational-links-validation/main-final.log)、[详细场景日志](../../runs/relational-links-validation/main-final-details.log)与[冻结输入](../../runs/relational-links-validation/validated-inputs.json)保留。最终回归和原始 99 条后 357 个输入/制品摘要复核一致；文档收尾不重复引擎回归。

完整[原始 99 条](../../runs/relational-links-tpcds-final/report.json)：**27/99 精确一致**（25 条 ordered_equal、2 条 bag_equal），27 条编译接受且执行成功，72 条编译拒绝，0 条结果不一致；oracle 99/99、来源映射 24/24。前序 Q19 27/99 集合完全保持，新增 0、回退 0；最初 scalar-functions 的 18 条也全部保留。SQL SHA、来源映射、数据 manifest 与 runner 摘要均与 Q19 制品一致。普通 PG 非空 Q19 断言由本轮 pg_resident 再验，原始 SF=0.01 Q19 空结果不单独充当语义证明。

未改公共 BoundPlan/Task/ExecutionPlan 编码、PG/Worker、恢复日志或有效 Attempt 权威；新增编译关联不等于已完成 AQE 逻辑结果替换，也不是通用表达式血缘。验证限 macOS ARM64 单机 loopback，不外推物理多机/性能。按完整功能边界本地提交，不推送；共享计算、物化 CTE、独立逻辑 AST、属性满足/Exchange 消除和通用 AQE 留在后续范围。


<a id="distribution-ordering-review"></a>
## 分布/排序满足与 Exchange：只读设计核对（基线 867c787）

核对 Spark v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的七个相关文件，保留固定源码链接和临时 SHA 清单；分布单侧满足、两侧共同兼容、排序前缀满足、必要 Exchange 插入、显式 repartition 消除及 canonicalized Exchange reuse 分开说明。下载时首次使用 exchange/ReuseExchangeAndSubquery.scala 返回 404，已按真实 reuse/ 路径取得源码；不是引擎测试失败。

现有 `validate_rdd_graph` 已含 origins/layout 和 Narrow 桶映射证明，不能误报为必须修改公共校验契约才能省交换。最小方案是在 RDD 规划阶段复用该纯推导，为串联 Join 经直接 Project/Filter 的精确单键布局选择 Narrow；其他布局保持原交换。排序比较须重绑定身份并检查前缀/方向/NULL 与局部/全局作用域，首批不删除 SQL Sort，也不复制 Spark 本地执行器的保序假设。

已记录关键影响：去掉 Exchange 会改变 Stage 切点，可能让多个 Join 融合，现有单 Join AQE 规则会保守拒绝。不能为追求交换数量或测试通过扩展 AQE；若必须保留旧 AQE 机会则保留交换。特定三表两层 Join 的四份→三份 Hash Exchange 只是待验证结构目标，非已执行结果。方案、源码对应和未来正反例/恢复验收统一见[标准设计 3.2.6](../reference/sql-semantics.md#distribution-ordering-slice)。

本轮只更新三份设计/状态文档，不改运行时代码、协议、构建和测试；357 个前序验证输入摘要复核一致。未运行引擎、Spark 或原始 99 条，未获得新性能/多机/AQE 证据；共享计算继续暂缓。源码与文档链接/差异核对作为本次验证，不重复前序引擎回归。


<a id="tpcds-gap-review"></a>
## 原始 TPC-DS 99 条：当前功能缺口复测（基线 ea8a7c6）

本次仅做测试和源码/SQL 盘点，不实现新能力。重新运行原始 99 条，使用既有 SF=0.01 数据、原 SQL SHA 和来源类型。[新报告](../../runs/tpcds-gap-review-final/report.json)：**27/99 精确一致**（25 条 ordered_equal、2 条 bag_equal），72 条编译拒绝，oracle 99/99、来源映射 24/24；与 Join→Project 制品通过集合完全一致，新增 0、回退 0，已接受查询均执行成功且结果一致。数据 manifest、原 SQL SHA 及来源映射与前次相同。未重复运行未改制品的 CTest；前序 68/68 仍只属于前序验收。

### 首次失败与真实功能缺口

下表按首次错误互斥分组，总数 72，不代表补完这一项就能通过对应全部 SQL。

| 首次错误类别 | 数量 | 查询与判断 |
|---|---|---|
| business query shape / scope | 25 | shape 19 条中，Q1/6/9/10/16/24/30/32/35/41/69/81/92/94 共 14 条含表达式子查询；Q5/18/22/77/80 共 5 条含 grouping sets。scope 6 条 Q8/38/66/71/76/87 都含集合运算。不是普通 FROM 派生表整体未支持 |
| CTE 安全内联门禁 | 14 | Q2/4/11/23/27/31/36/39/47/57/59/64/74/75；按当前安全内联边界拒绝，不能改原 SQL 为 NOT MATERIALIZED 伪造通过，物化/共享计算仍暂缓 |
| Window | 10 | Q12/20/44/49/51/53/63/67/89/98；窗口分区、排序和 frame 语义尚未接通，不能当普通聚合处理 |
| PG 内部执行参数 | 9 | Q14/33/45/56/58/60/70/83/95；SQL 语法均含 ANY 类表达式子查询，不能仅放开 PARAM_EXEC 检查；这不是外部 Bind/PREPARE 参数不支持 |
| Outer Join | 4 | Q40/72/93/97；匹配之外的补 NULL/保留行语义未接通，不能替成 InnerJoin |
| 缺少 Join 谓词 | 3 | Q61/88/90；原 SQL 将多个无 GROUP BY 聚合派生结果并列组合，需要无连接谓词的结果组合。与缺等值键但仍有谓词的 Q19 不同，不能复用 Q19 重排保证解决 |
| 聚合 | 2 | Q17 需要 STDDEV_SAMP，Q28 需要 COUNT(DISTINCT …)；不仅是普通 SUM/COUNT 名称登记问题 |
| GROUPING | 1 | Q86；还含 grouping sets 与窗口，补 GROUPING 表达式不能直接承诺整条通过 |
| 普通函数/转换 | 3 | Q54 ROUND 单参、Q78 ROUND 双参、Q99 LOWER。Q54 还有表达式子查询、SELECT DISTINCT、UNION ALL；Q78 还有 LEFT JOIN，不能宣称补 ROUND 就新增两条 |
| 文本 collation | 1 | Q85 在表达式的 C collation 门禁拒绝；原 SQL 没有显式 COLLATE。需先定位 PG 表达式定型/传播的实际 collation，不能从错误直接推断来源类型需修改 |

源码对应：`frontend/pg/plan_adapter.c` 的 cspark_pg_plan_business/validate_scope 聚合多个 shape 标志，owned_expr 拒绝 WindowFunc/GroupingFunc/未知聚合及非 C text；PARAM_EXEC 与外部 PARAM_EXTERN 区分。`frontend/pg_operator_graph.cpp` 要求 InnerJoin 有谓词；现有 LocalPlan 已有 UnionAll，但 PG 集合运算与 Append/SetOp 导出尚未接通。拒绝点不是唯一缺口，也不构成切换既定架构的依据。

### 遮蔽检查与建议顺序

[逐条语法盘点](../../runs/tpcds-gap-review-final/gap-analysis.json)使用 pinned DuckDB json_serialize_sql，统计完整原 SQL 中的集合运算、窗口、分组集、DISTINCT、子查询及部分函数；各项重叠，不能相加当失败条数。它是独立语法事实，不是把首次门禁去掉后又运行了一遍 cspark，也不能仅据此证明相关性或子计划基数。逗号 FROM 的 AST CROSS 也不自动代表无法等值连接，故未将其全部误归 Cartesian Join。

从首次报错和语法层交叉看：当前主要欠缺表达式/关联子计划、SQL 集合运算、窗口/分组语义、外连接/无谓词组合，以及共享 CTE 边界。分布属性满足与 Exchange 消除属于已有可执行计划的架构/优化主线，预计不会直接消除这些前端编译门禁；两类验收不能混为一谈。

若下一步授权补 SQL 能力，建议先讨论 **UNION ALL 的 PG→自有关系图纵向切片**，以 Q66/Q71/Q76 为候选：三条在当前 scope 门禁拒绝，语法盘点未发现本表其他已标记缺口；现有 LocalPlan UnionAll 可复用，但分支类型/NULL/重复行、字段身份、排序/LIMIT、PG Append 转换及恢复仍需明确验证，不能直接承诺新增三条。Q99 LOWER 可作为独立小功能候选，需 Unicode/类型/NULL 语义证明，不替代架构主线。Window、集合去重、GROUPING SETS、外连接、无谓词组合或子计划若涉及核心契约，先按既定政策提出证据与方案。共享计算/物化 CTE 继续暂缓。

本次没有修改原 SQL、来源类型、运行时代码或测试 runner。报告仍限 macOS ARM64、单机双 Worker、SF=0.01 的兼容性样本；空结果不能单独证明完整语义，也不是性能基准。


<a id="union-all-slice"></a>
## UNION ALL：PG→C++ 关系图纵向切片（基线 d4939f0）

### 目标与实现

按用户授权补齐已有 UnionAll 的前端接入，不增加 JVM/SQL 生成回退、共享 CTE 或新调度/物化权威。对照 Spark v4.0.1 固定 commit 的 [UnionExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala#L686)：分支按位置合并、可空性 OR、保留重复行，执行仍沿现有 RDD/Stage。cspark 通过已有 Narrow 分区映射承接固定分区数和不同分支域，而非复制 JVM RDD 执行器。

- PG 分析阶段逐层定型，SetOperationStmt 的 OID/typmod 与公共结果一致；不把分支转换移到其 LIMIT 之前。PG 继续 standard_planner，adapter 翻译 Append/MergeAppend，合并排序作为属性在语义消费处恢复。cached Describe/Portal 输出仍来自同一公共 Schema。
- C++ GraphAdapter 通过分支 Project 统一字段 ID/类型/NULL，使用已有 UnionAll 及 nullable 可保守扩宽的 Project 契约。新增窄 C ABI 类型协商辅助函数，不改已有节点枚举或公共 wire。精确共同 DECIMAL 超过 38 拒绝，不缩 scale。PG 剪掉分支后只导出实际来源，完整权限检查仍保留。
- master 只对根为 UnionAll、全部输入 Preserve 的算子采用完整且不重复的 Narrow 映射，允许各父分区域不同；手工 Hash/Broadcast 等既有路径维持原逻辑。Sort/LIMIT 或 Gather 消费者被多任务 Union 消费时，复用现有 materialize/Stage 单任务边界，不放宽公共校验；沿用有效 Attempt、输出、恢复和资源权威。
- UNION DISTINCT、INTERSECT、EXCEPT、混合业务与无来源常量分支、其他原先不支持的子查询/窗口等继续拒绝。未增加 Values、去重、共享计算、通用优化或 AQE 扩展。普通无业务来源 PG 查询仍属原本本地范围。

### 开发过程与聚焦验证

首次原始 Q66/Q71/Q76 聚焦均编译接受、执行成功并 ordered_equal，报告 `runs/union-all-development/report.json`；不改变 SQL SHA、数据或来源类型。新增 q71.sql 与 pin 完全一致；真实 PG 双 Worker/3 分区 fixture 使用原始完整来源类型，跨三个销售分支包含重复/NULL，得到 `51,union_brand,8,15,42.25`，同时保留 Q19 49.36 与 Q96 2 的原断言。

新增/扩展 pg_adapter、typed_execution、pg_resident：位置/别名、整数/DECIMAL/DOUBLE、precision 超限拒绝、NULL/重复/空分支、派生表/安全 CTE、参数重复执行、内外排序/LIMIT、非等分区域及输出覆盖。typed_execution 核对每个父分区只被消费一次，并以真实 Worker 双向 EXCEPT ALL 比较行袋。非法宽度/类型及去重集合操作继续拒绝。

真实开发失败保留：第一次 resident 因分支 Sort/LIMIT 融合到多任务阶段触发原 global 单任务校验；补物理切点而未改校验。第二次 SUM 分支触发原 Gather 单消费者校验，同样保留单任务边界。adapter 新测试最初复用了前面故意设置为非法 slot 的对象，复位测试状态后通过。第三次是 DOUBLE 文本 `2`/`2.0` 的 oracle 比较差异，沿既有定向测试浮点比较处理，原始 99 条 runner 的精确比较未改。这些不是 bootstrap 故障。开发日志 `runs/union-all-validation/development-{first,second,third}.log`。

最近聚焦 pg_resident/pg_adapter/typed_execution **3/3（96.08 秒）**，其中 resident 87.78 秒；隐藏排序字段的补充 resident 用例也已通过 1/1（87.79 秒）；最终验收待记录。模块边界/编译和文档预检先完成，再冻结制品进入一次完整回归；不重复已被完整集合覆盖的 quick。

### 最终验收与结果（2026-10-25）

前端公共 C ABI/定型与 RDD/Stage 构造都有改动，按 docs/testing/README.md 对最终制品运行主完整 CTest 一次，覆盖真实 PG、Worker、已有 Union/DAG 与有序恢复、存储和网络失败矩阵；独立 metadata 2 项及独立 frontend-only adapter 另验。原始 99 条完整运行一次，对照前序 27/99 与最初 18/99；非空 Q71 单独补证，不能凭小数据空结果宣称正确。现有恢复矩阵不代表本切片所有分支 LIMIT 组合都单独注入过崩溃。范围仍限 macOS ARM64、单机 loopback；不作物理多机或性能结论。


最终主完整 CTest **68/68（749.20 秒）**，其中 resident 90.58 秒、typed_execution 8.87 秒、typed_recovery 6.32 秒；独立 metadata **2/2（0.82 秒）**，重新构建的 frontend-only **1/1（0.44 秒）**。编译/模块边界（213 个源码/头文件）、68/2/1 注册集合、Python 语法、文档目标与差异检查通过。360 个源码/测试/构建/制品摘要在最终回归和原始 99 条结束后复核完全一致；文档收尾不重复引擎回归。

完整[原始 99 条报告](../../runs/union-all-tpcds-final/report.json)：**30/99 精确一致**（28 条 ordered_equal、2 条 bag_equal），30 条编译接受且执行成功，69 条编译拒绝，0 条结果不一致；oracle 99/99、来源 24/24。相对前序 27/99 仅新增 **Q66/Q71/Q76**，无回退，最初 18 条全部保留。SQL SHA、来源映射、数据 manifest 和基线 runner 摘要与前次完全相同。

最终真实 PG [Q71 非空证据](../../runs/pg-resident-rw8mzebx/q71-acceptance.json)再次得到 `51,union_brand,8,15,42.25`，含重复销售与 NULL，双 Worker/3 分区及原始完整来源类型。原 Q19/Q96 和既有权限/取消/恢复断言同时通过。额外核对 pinned DuckDB 1.4.3 的 [PreserveInsertionOrder](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan/plan_insert.cpp#L32) 与 PhysicalOrder::SourceOrder：显式排序为 FIXED_ORDER，优先于 preserve_insertion_order 配置，不因原生 Union 的行袋 collector 适配而取消显式排序；本轮未修改 DuckDB 或本地执行器。

唯一[汇总](../../runs/union-all-validation/summary.json)、[主日志](../../runs/union-all-validation/main-final.log)、[详细场景日志](../../runs/union-all-validation/main-final-details.log)、[冻结摘要](../../runs/union-all-validation/validated-inputs.json)保留。按完整功能边界本地提交，不推送。共享计算/物化 CTE、其他集合运算、无来源常量业务分支、独立逻辑 AST、属性满足/Exchange 消除及通用 AQE 仍不在本次实现范围；范围和恢复组合限制保持前节说明。


<a id="operator-completion"></a>
## 已知能力持续补齐：表达式与去重首批（基线 12a4fc4）

2026-10-25 用户授权持续补齐此前 TPC-DS 盘点的已知能力；沿现有 PG/adapter/C++ master/DuckDB 主体，不改原始 SQL、来源类型。共享计算/物化 CTE 继续暂缓；核心公共契约变更先列证据和方案。该目标不保证暂缓项存在时 99/99，当前交付仅第一批；未实现项不因建了清单而算完成。

### 固定源码、实现与语义

- [Spark v4.0.1 ReplaceDistinctWithAggregate](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：Distinct 转输出字段上的 Aggregate。cspark 复用已有 Aggregate/UnionAll、完整分组 Hash/Gather 和字段身份；不引入新 wire 节点或调度路径。PG 仍 standard_planner，adapter 解释 Unique/聚合和 Append，不把 PG 的排序去重算法锁给 Worker。
- [DuckDB 1.4.3 ROUND](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/math/numeric.cpp) 的 BindDecimalRoundPrecision、RoundFun 提供定型/计算依据；DECIMAL scale 必须非 NULL 固定整数，结果宽度保留、scale 截到输入 scale；DOUBLE/整数可执行期绑定 scale。公共 ScalarContract 同时约束分析、协议与原生绑定；ROUND 标记为需完整求值验收的表达式，不在失败后发布部分结果。
- [Spark RoundBase/Round](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala) 也分开输入类型、scale 与实际舍入；本次采用此前确认的 DuckDB 数值类型方向，不声称完全复制 Spark DECIMAL widening 或 PG NUMERIC。
- LOWER 采用 PG 17.4 `src/backend/utils/adt/formatting.c::str_tolower` 的 C 分支（asc_tolower）；Worker 以 DuckDB 原生 translate 映射 ASCII A—Z，NULL 传播，非 ASCII 保持。源码复核发现默认 DuckDB Unicode lower 与 PG C 常量折叠会产生不一致，因此收敛为 C 规则，另补常量/列值一致用例。普通函数不新增 wire 枚举。
- SELECT DISTINCT/UNION DISTINCT 保留重复消除、NULL 同组、位置共同类型与各层 LIMIT/Sort。PG 的 distinctClause/SetOperationStmt 比较操作符随 converter 类型刷新。Unique 的非键 resjunk 仅保留带类型 NULL 的位置占位，不成为额外去重键；不宣称这些废弃字段有可见值，不透传 Unique 排序属性。DISTINCT ON 仍拒绝。
- Q85 复现为 PG RelabelType(TEXTOID,resultcollid=0) 包装 Var(TEXTOID,varcollid=100/C-default)，不是 SQL 显式 COLLATE。只穿透这种结果无 collation、输入仍受 C 校验的同类型包装；没有全局忽略 collation 或改来源 DDL。诊断原文在 `runs/operator-completion-validation/collation-diagnostic.log`。

### 开发失败与验证选择

真实开发失败保留于 `runs/operator-completion-validation/`：首轮测试自身调用了 PG 不支持的 round(double,integer)，保留 PG 原绑定规则并改为原本合法的 NUMERIC 表达式；首次 Unique 转换把 PG 隐藏旧分组键保留进 DISTINCT，`SELECT DISTINCT COUNT(*) ... GROUP BY user_id` 返回 1000 个 1 而非一个，已修复并以有/无 ORDER 两种组合检查。其余两次为 DOUBLE 文本 `0`/`0.0` 比较，沿用定向测试既有浮点规则；原始 99 条 runner 未修改。不是环境/bootstrap 失败。

前一版聚焦 pg_resident/pg_adapter/local_plan **3/3，98.62 秒**，其中真实 resident 98.53 秒；含 NULL/Unicode、整数/DECIMAL/DOUBLE、动态 DOUBLE scale、重复行、空输入、Union 后去重、聚合后去重、LIMIT/排序、共同类型和旧权限/恢复矩阵。之后补 ROUND/LOWER/去重的 Statement/Portal OID、DECIMAL typmod 一致断言及非法 DECIMAL scale 单元场景，由最终验收覆盖。首次原始 Q54/Q78 的新门禁分别为表达式子查询、外连接；Q99 已 ordered_equal；这不是完整 99 条结果。

本次公共表达式规则及 PG 转换影响多入口，最终运行一次主完整 CTest，包含既有 typed/recovery/网络矩阵；独立 frontend-only 重新构建/验收，系统集成按规则另验 metadata；完整原始 99 条一次，与前序 30/99、最初 18/99 对照。代码/文档/环境预检后冻结制品；结果待补。

### 当时的公共语义缺口与方案（91bffe4 历史快照）

| 能力 | 当前证据与影响 | 最小方案 |
|---|---|---|
| STDDEV_SAMP | LocalAggregateKind 只有 Sum/Count/CountStar/Min/Max；现有 append_aggregation 把所有非 Count 状态按原函数再次聚合。样本标准差不能这样合并，也不能为绕过接口改成不稳定的 SUM(x²)-SUM(x)² | 对照 [Spark CentralMomentAgg](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/CentralMomentAgg.scala) 的 n/avg/m2。先增加显式完整聚合能力与 DOUBLE/NULL 契约，按组 Hash 或全局 Gather 后由 DuckDB 计算；不自动 partial/final。公共聚合枚举/codec/验证需协同版本化，之后再独立引入可合并状态 |
| COUNT DISTINCT | LocalAggregate 无 distinct 模式；局部 COUNT DISTINCT 后 SUM 会跨分区重复计算，多个不同 distinct 参数与普通聚合还共享组域 | 增加显式 distinct 聚合参数及 codec 版本，初版同样 complete 模式；单组/多组/全局、NULL/空、多个 distinct 与普通聚合组合验证；不先做跨 Stage 多阶段 distinct 优化 |
| 外连接、INTERSECT/EXCEPT、IN/EXISTS | 公共只有 InnerJoin，要求跨输入等值键；普通 `=` 对 NULL 的语义不足以表示集合中的 NULL 相等，外连接还涉及未匹配行与可空性扩宽 | 保留 InnerJoin 兼容，先讨论 Join 类型（outer/semi/anti）、NULL 安全等值与输出字段契约；明确 preserved side、广播合法性、Hash 共置及残余谓词执行位置。范围内第一步可做 left outer；集合去重复用现有聚合，不伪装为普通 inner join |
| 无谓词的全局结果组合 | 当前 equi_join_keys/物理选择拒绝无键 Join；Q61/Q88/Q90 属此类，不是补条件就能解决 | 显式有界全局 scalar relation 组合或受控 Cartesian 契约，规定空关系和行数；复用现有 Gather/Stage，不新增 scheduler。不为绕过校验临时注入假键 |
| 标量/关联子查询 | Query hasSubLinks、Plan initPlan、PARAM_EXEC 明确拒绝；0 行 NULL、>1 行错误、相关绑定和三值逻辑未表达 | 先讨论非相关 scalar 的基数/空值契约，以及 semi/anti/mark 的 NULL 行为，再扩相关参数。多引用物化和共享 producer 仍暂缓，不能借子查询顺手开放 |
| GROUPING SETS、窗口 | 当前只含单分组集合；无 Window partition/order/frame 与 GROUPING mask 语义，相关门禁保留 | 讨论有界 Expand/grouping-id 和 Window 参数/计算域/codec；先只支持 99 条实际使用的函数与 frame。不能把任务内排序当全局窗口。继续沿既有分布规划/Stage/LocalPlan |

这些是自有公共语义及兼容版本问题，不是改用 JVM 的理由。上述最小方案均保留现有 Attempt/generation、输出与恢复权威；本批未改公共 LocalPlan 编码、PG core、Task/RPC 或恢复格式。未测试混合版本；验证仍限定 macOS ARM64 单机多进程，不代表物理多机/性能/完整 Spark 兼容。

公共契约定位：`include/cspark/protocol/local_plan.hpp` 的 LocalAggregate/LocalNodeKind，`src/protocol/local_plan_codec.cpp` 的 v1/v2 及聚合枚举上界，`src/master/planning/relational.cpp::select_relational_implementation` 的 partial 选择与 InnerJoin 等值键要求，`src/master/planning/bound_aggregation.cpp::append_aggregation` 的状态合并。Spark 固定源码的 ReplaceIntersectWithSemiJoin/ReplaceExceptWithAntiJoin 使用 EqualNullSafe，与当前普通 Compare/InnerJoin 的契约不同；不是 adapter 少识别一个 PG 标签。

收尾验证修正：第一轮主完整回归 67/68（704.78 秒），唯一失败是新拒绝测试把 scale 写成 BIGINT，PG 先报函数绑定错误；改成 INTEGER 后 resident 复验又发现新 Describe 用例未限定 orders 的 schema，在前面切换 search_path 后报 42P01。这两项均为测试错误，未修改业务 SQL/来源。随后源码复核确认 LOWER 必须统一 PG C 常量折叠与 Worker 计算，已将 Worker 收敛为 ASCII translate 并补常量/列一致用例；这属于运行制品变化，重新聚焦、冻结最终制品后再完整验收，不把此前 67 项当作新制品完整通过。前序日志和初始 360 项摘要均保留，后续结果另列。

再次语义复核：PG `float.c::dround` 使用 rint（ties-to-even），不同于 NUMERIC ROUND 及 DuckDB 默认 std::round 的 ties-away。C 描述按实际 PG 签名区分，C++ common 的 round_even_expression 用已有 CASE、算术、比较和普通 ROUND 组合，shared GraphAdapter 在推导/实际适配共用，不新增公共表达式 kind/名称或 wire。新增 2.5 常量与 -2.5/1.5 列值组合证明边界。中间 `main-final-v2.log` 已中止（当时无测试失败），其 resident 子进程也明确中断并清理，不作为最终完整证据；修正后重建并聚焦，再冻结最后制品验收。

### 最终制品验证与原始 99 条结果

最终版本聚焦 3/3（107.58 秒；resident 106.81 秒）后冻结 360 项输入。主完整 CTest **68/68（754.89 秒）**，其中 resident 103.02 秒；独立 frontend-only 最终 **1/1（0.35 秒）**。metadata 沿用本批相同未变独立制品的 **2/2（0.87 秒）**；该服务及其来源未再修改/重建，不重复运行。主详细日志 `runs/operator-completion-validation/main-final-v3-details.log`，冻结清单 `validated-inputs-v3.json`；前序失败/中止日志保留，不冒充通过或环境故障。完整原始 99 条结果见下段。

完整[原始 99 条报告](../../runs/operator-completion-tpcds-final/report.json)：**32/99 精确一致**（30 ordered_equal、2 bag_equal），32 条编译接受并执行成功，67 条编译拒绝，0 条结果不一致；oracle 99/99，来源 24/24。相对前序 30/99 仅新增 **Q85/Q99**，无回退，最初 18 条全部保留。SQL SHA、来源映射、数据 manifest 和原始 baseline runner 摘要完全不变。Q99 返回 6 行；Q85 在 SF=0.01 为空，不能仅据此证明非空复杂 Join 正确性。原始查询尚未因 DISTINCT/UNION DISTINCT 单独新增通过，它们由上述非空组合断言验证；Q54 仍被表达式子查询遮住，Q78 现在首先拒绝外连接。

最终真实 PG [17 组 Statement/Portal 描述证据](../../runs/pg-resident-uum2inoa/converter-schema.json)覆盖 ROUND 的 DECIMAL typmod 与 DOUBLE、LOWER、DISTINCT/UNION DISTINCT 类型；同次 resident 的非空断言验证 C LOWER（含非 ASCII 保持）、DOUBLE ties-to-even、NUMERIC ROUND 的值与结果 scale、NULL、动态 DOUBLE scale、去重/排序/LIMIT、聚合后去重。原始 Q19/Q71/Q96 的非空 fixture 与既有权限/取消/恢复仍通过。未为本批每个新组合单独注入崩溃；已有恢复矩阵通过，不外推为所有组合或物理多机证明。

[汇总](../../runs/operator-completion-validation/summary.json)、[最终主日志](../../runs/operator-completion-validation/main-final-v3.log)、[冻结 360 项清单](../../runs/operator-completion-validation/validated-inputs-v3.json)、[当前缺口](../../runs/operator-completion-tpcds-final/gap-analysis.json)保留。最终制品摘要在完整回归及 99 条之后复核一致，181 个文档目标预检及模块边界通过；仅文档收尾不再跑引擎。首批实现已完成并验收，持续补齐目标未完成；下一批完整组聚合方案已按既定核心契约政策提交讨论，未提前实现。按本批完整转换功能边界本地提交，不推送。


<a id="complete-aggregates"></a>
## 完整组聚合切片：STDDEV_SAMP 与 COUNT DISTINCT

2026-10-25，实施基线 `91bffe4`。用户澄清普通算子直接参考开源机制实现，无需逐个讨论协议新增；只有真实架构冲突才先给证据/最小方案。前节“待讨论”的普通聚合已由此授权推进，其余清单不代表完成。共享计算/物化 CTE 继续暂缓，本地提交、不推送。

**源码与方案：** Spark v4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）[AggUtils](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 区分 Complete/Partial/Final 与 distinct 组域；[CentralMomentAgg](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/CentralMomentAgg.scala) 合并 n/avg/m2，不能合并最终标准差标量。DuckDB v1.4.3 [stddev.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/stddev.cpp)、[stddev.hpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/include/core_functions/aggregate/algebraic/stddev.hpp) 负责任务内 Welford 状态；本地固定源码 FunctionBinder 通过 AggregateType::DISTINCT 绑定去重，不生成业务 SQL。

**已实现：** LocalPlan v3 追加 StddevSamp 与 distinct 位，v1/v2 布局及含义不变；仅 COUNT(expression) 允许 distinct。PG 数值重解保留标志，C++ 状态键区分普通 COUNT、COUNT DISTINCT 和 AVG 的 COUNT。master 通过明确的合并能力选择整个节点 Complete（直接首键 Hash / 复杂键或全局 Gather），Worker 接原生聚合；不引入另一套计划或调度权威。STDDEV 返回可空 DOUBLE，COUNT DISTINCT 非空 BIGINT且原参数精度不变。含 Sort/Limit 的 v3 片段及原 ExecutionPlan/Task 保存、重放继续校验原身份。

**实际发现与修复：** 首批聚焦 5/5（121.80 秒），随后 DECIMAL(38) 相邻大数去重、NaN/Infinity 报错 resident 1/1（114.05 秒）。原始 Q17 最初转换通过、执行报 `native chunk schema width mismatch`；任务内聚合验收根直接交给 DuckDB 优化，缺少公共输出引用。依据 DuckDB [RemoveDuplicateGroups](https://github.com/duckdb/duckdb/blob/v1.4.3/src/optimizer/remove_duplicate_groups.cpp) 的绑定替换机制，在原生出口显式投影全部公共列后，原始 Q17 执行成功并 ordered_equal。新增重复/常量分组与 global/单键/多键完整聚合的真实 Worker 验证，聚焦 2/2（8.51 秒）；这里不把通过参考结果当作对每个内部优化器触发点的追踪证明。Q28 越过聚合门禁后仍因 `missing Join predicate` 拒绝，属于待补的无谓词全局关系组合。

**验证设计与限制：** 现有 protocol/typed_execution/typed_recovery/pg_resident 测试增补版本拒绝、Schema、分区间重复/NULL/空/单行、多个 distinct、混合 SUM/AVG、DECIMAL 精度、HAVING/排序/LIMIT、参数/Describe，以及真实 SIGKILL 后 selected 复用、lineage 重算和预算拒绝。未实现跨 Stage 中心矩合并/多阶段 distinct，Complete 可能增大网络和 Task 压力；非有限标准差采用 DuckDB out-of-range，与 Spark 部分 NaN 策略有差异。SUM/STDDEV DISTINCT、聚合 FILTER/ORDER BY、row distinct 继续拒绝。未扩展 AQE，现有分组合并仅在其已证明完整组条件下适用；共享计算暂缓，混合版本/Linux 新路径/物理多机和性能未验证。

首次完整主回归 65/68（723.25 秒），bound_aggregation_network、bound_plan_network 崩溃，network_cluster 提前失败。崩溃栈位于 LocalAggregate vector 扩容，尚未进入 Worker。核对发现 `network_test.cpp.o` 为 2026-10-24 21:17 的旧对象，Ninja 记录 `#deps 0`，漏掉本次公共头变更而与新库 ABI 混用；证据保留 `runs/complete-aggregates-validation/crash-backtrace-v2.log` 和 `stale-network-dependencies.log`。按构建环境故障单独记录，不将它归为聚合语义失败或忽略为绿；执行 clean-first 全量重建，恢复到 846 条有效头依赖后先复验三个失败入口，再重新冻结并启动完整回归。同一环境的初次通过项目不能替代新制品完整证据。

**验收范围调整：** 用户随后明确重型测试可以先不跑，主要验证原始 TPC-DS cases。已停止第二轮主完整回归（21/68 已通过，pg_resident 正在运行时中断，无已报告失败），清理该进程组；不再补跑重型全回归、不声称最终制品 68/68。全量重建后的三个原失败入口已聚焦通过 3/3（47.43 秒）；独立 frontend-only 1/1（0.32 秒）和 metadata 2/2（0.90 秒）沿用摘要未变的制品证据。原始 99 条改为本批主要阶段验收，仍保留 SQL/来源类型/严格比较规则。

**最终 TPC-DS 阶段验收：** 完整原始 99 条 33/99 精确一致，较本批基线 32/99 新增 Q17，无回退；最初 18/99 全部保留。33 条转换接受并执行成功，66 条明确拒绝，执行失败 0、mismatch 0。Q17 为 ordered_equal，比较仍为原有 typed_double_exact；未改 SQL、来源字段类型、源 Parquet、原 oracle 或 runner。manifest、全部 99 条 SQL 摘要、source_mapping 和 runner 与上一批一致，冻结 360 个运行/测试/构建输入摘要在验收后复核无差异。

拒绝的首次门禁为：business query shape 19、CTE 14、窗口 10、内部执行参数 9、外连接 5、无 Join 谓词 4、其余集合运算 3、query scope 1、GROUPING 1。首次门禁仍会遮住更深缺口，不将该统计当完整算子清单。Q28 的 COUNT DISTINCT 已支持，但尚不能执行其全局结果的无谓词组合；下一最小候选为按开源机制补该组合的基数、空关系和完整域语义，继续复用现有规划/Stage，不注入假 Join 键。共享计算不推进。

唯一汇总 [summary.json](../../runs/complete-aggregates-validation/summary.json)，原始 99 条 [report.json](../../runs/complete-aggregates-tpcds-final/report.json)，最终输入摘要 [validated-inputs.json](../../runs/complete-aggregates-validation/validated-inputs.json)。完整回归初次失败日志 `main-final.log` / `main-final-details.log`、重建后三入口复验 `stale-artifact-focused.log`、用户中止的第二轮 `main-final-clean.log` / `main-final-clean-partial-details.log` 均在 `runs/complete-aggregates-validation/`。独立 frontend/metadata 最终日志亦在该目录，未补跑被用户取消的重型范围。模块边界检查通过；文档链接与差异检查通过。验证仍限 macOS ARM64、单机双 Worker，不证明物理多机或性能。按完整功能边界本地提交、不推送。


<a id="nested-loop-slice"></a>
## 无键内连接与原生 DECIMAL AVG 切片

2026-10-25，基线 `e073b09`，原始 TPC-DS 33/99。用户授权继续补 Q28 及其他已知算子；共享计算/物化 CTE 暂缓，主要验证原始 TPC-DS，不跑重型全回归，完成后本地提交、不推送。

**机制与实现：** 固定 Spark v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [JoinSelection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) / [BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 对无键 InnerLike 使用完整 build 与 streamed.mapPartitions 行袋乘积，可选谓词过滤。C++ LocalPlan v4 追加 NestedLoopJoin，adapter 接无谓词 PG NestLoop，master 对仍无等值键的 InnerJoin 选择右 Broadcast 后备实现，沿用 BoundPlan/Dataset/RDD/Stage/Task；Worker 使用固定 DuckDB 原生 CrossProduct/内连接与出口映射。不扩旧 equi 契约、不注入假键。RDD 与持久 ExecutionPlan 新增右 Broadcast/左 streamed 归属检查，完整 build 覆盖与分区唯一消费复用原校验。新形状不擅自套既有 AQE Hash Join/合并规则。

**Q28 实际差异与修复：** 首次已接受并执行，但三个 DECIMAL AVG 列与 oracle 相差浮点末位，例如 75.26891139240507 / 75.26891139240506；COUNT/COUNT DISTINCT 相同。固定 DuckDB [avg.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/avg.cpp) 使用未缩放整数和 `count*scale` 最终换算，原展开先转 DECIMAL SUM 再除 count，换算顺序不同。v4 追加 Average，当前用于 DECIMAL AVG，整个节点 Complete、输入原类型、输出仍可空 DOUBLE。非 DECIMAL AVG 保留已有展开。Spark [Average](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala) 的 sum/count 与类型化求值机制提供语义参照；本实现并不声称返回 Spark DECIMAL 类型。修复后原始 Q28 bag_equal，未改比较容差、SQL 或来源类型。

**聚焦验证及实际失败：** 首次 3 项中 local_plan、bound_plan 通过，typed_execution 唯一失败是旧用例断言“非等值图必须拒绝”；更新为检查显式 Nested Loop 后备决策，原有 Q19 重关联断言保留，再验通过。最终候选 focused 4/4（14.20 秒），含 typed_execution、bound_plan、local_plan、pg_adapter。新增协议版本拒绝/roundtrip，真实 Worker 3 分区重复/NULL/左右空、非等值谓词、多键完整 AVG、持久计划 roundtrip，以及篡改 Broadcast/缺失 build 读取拒绝。新增 resident 组合用例留给后续常规回归，本轮不执行整组 pg_resident；原始 TPC-DS 验证真实 PG 正常链路。

**Q88 证据与未解决项：** 20 秒及独立 60 秒上限均可完成转换，但执行超时。最初怀疑新无谓词形状未参与重关联，尝试扩大既有有界规则；后续保存计划显示新 NestedLoop 节点仅为 7 个标量结果组合，Worker 计算时间很低，控制流程耗时占主要部分，且该规则尝试未改变保存计划。已撤回这项无助于当前证据的扩展，最终不修改 relational_optimizer。故障不是环境 bootstrap，也不能把“能转换”记作通过。后续单独延长 case 上限以区分结果正确性和默认超时限制，结果另记；不以共享计算绕过。

**最终原始 SQL 验收：** 使用未修改 runner 的默认 20 秒上限完成全部 99 条：36/99 精确一致，较 `e073b09` 的 33/99 新增 Q28/Q61/Q90、无回退，最初 18 条全部保留；37 条编译接受，62 条明确拒绝，唯一执行失败为 Q88 statement_timeout，结果 mismatch 0。相同最终制品再单独执行原始 Q88（上限 180 秒），59.14 秒 bag_equal、8 个 COUNT 字段与 oracle 文本完全一致。累计 37 条原始 case 已验证正确、新增 Q28/Q61/Q88/Q90，但不同超时条件的结果分别记录，不把它冒充默认 20 秒 37/99。

SQL 的 99 个摘要、24 个来源类型/文件摘要、manifest、source_mapping 与 runner 均未改，和上一批一致；358 个相关运行/测试/构建输入（不包含本轮未使用的独立 frontend-only 旧制品）在最终验收后复核无变化。没有改变原始数据、SQL 或浮点容差，没有以共享结果 producer 替代重复分支计算。

唯一汇总 [summary.json](../../runs/nested-loop-validation/summary.json)，默认条件完整 [99 条报告](../../runs/nested-loop-tpcds-final/report.json)，[Q88 延长验证](../../runs/nested-loop-q88-extended/report.json)，[最终输入摘要](../../runs/nested-loop-validation/validated-inputs.json)。聚焦日志 `runs/nested-loop-validation/focused-final.log`，首次断言失败 `focused.log`，AVG 差异 `tpcds-development.log` / `runs/nested-loop-tpcds-development/q28-{actual,oracle}.json`，60 秒 Q88 和规则尝试日志亦保留；本轮无 bootstrap 失败。模块边界、Python 语法、文档链接与差异检查通过；Ninja 无零依赖对象。

**剩余限制和下一候选：** 右侧广播仍受现有输入暂存预算约束，没有按统计择边/分区对 Cartesian 分布实现。DECIMAL AVG 先使用完整组，无可合并的跨 Stage Average 状态；不扩通用优化器或 AQE。Q88 的默认超时暴露多分支控制流程成本，Worker 低计算时间不能当作性能优势；尚未完成针对该控制流程的独立定位/优化，不再推断为算子语义错误。外连接、集合 INTERSECT/EXCEPT、窗口/GROUPING、标量/关联子查询等首次门禁仍存在，下一可独立算子候选为保留侧/NULL 扩宽明确的左外连接；共享计算继续暂缓。遵用户范围未跑重型全回归，也未补跑整组 resident/独立 frontend/metadata；不声明 68/68、物理多机/Linux 新路径、混合版本或性能验收。按完整功能边界本地提交、不推送。


<a id="outer-join-slice"></a>
## 外连接、PG Anti 与 DATE 按天运算切片

2026-10-25，基线 `042ba38`。用户授权按 Spark 机制补左外连接并继续补其他算子；原始 SQL/来源类型不变，主要跑原始 TPC-DS，重型全回归及共享计算暂缓，本地提交、不推送。

**固定源码与实际实现：** Spark v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [HashJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala)、[BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 和 [ShuffledHashJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) 明确保留侧 NULL 扩宽、匹配失败和未匹配行唯一输出。LocalPlan v5 追加 LEFT/RIGHT/FULL 和左右 Anti；LEFT/左 Anti 用 Preserve+完整右 Broadcast，RIGHT/FULL/右 Anti 用双 Gather 单任务。Worker 复用固定 DuckDB 原生 Join，不新增计划/调度/共享物化体系。没有实现分区 Hash 外连接或相应 AQE；已有 InnerJoin 重关联和 AQE 对新形状保守保持原图。

**转换边界：** 私有 PG 描述增加 post_predicate，C++ 将 ON、补 NULL 后的 WHERE 和目标 Project 分开。匹配表达式仍用原 Schema，输出只扩宽对应侧；可空侧 Const 子槽不再在目标处错误重算。来源绑定/字段身份不变，补 NULL 侧不再继承源键 Hash 属性证明。IncrementalSort 按 PG 17.4 `plannodes.h::IncrementalSort` 导出完整排序属性，复用公共 Sort，不引入 PG 执行主体。PG 换向产生的 RIGHT 和 RIGHT_ANTI 也明确接入。

**沿原始 case 继续的能力：** Q40/Q93/Q97 首次聚焦全部精确一致；Q72 下一门禁为 DATE+INTEGER，Q78 下一门禁为 PG 从 LEFT ... IS NULL 生成的 Anti。继续参照 Spark [DateAdd/DateSub](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala) 补 DATE±INTEGER 天数（v5 同步推导/校验，NULL 传播，源类型不变），以及普通左右 Anti。原始 Q72/Q78 随后分别 4.84/3.79 秒 ordered_equal；不由此开放子查询或 NULL-aware NOT IN。

**实际失败与修复：** 初版 4/4 聚焦通过（18.77 秒），常驻 PG 小范围暴露 IncrementalSort 未识别，已补属性翻译；后续失败为合成 SQL 重名 id，给该测试补别名，原始 SQL 未改。再发现常量 ON NULL 被 PG 折成无来源 Result，当前明确拒绝并纳入负例，接受用例用来源相关的 UNKNOWN 谓词覆盖 NULL 匹配。Anti 扩展的 typed_execution 暴露 DuckDB v1.4.3 非等值 RIGHT_ANTI 的 `Unimplemented type for piecewise merge loop join`；只在 Worker 原生树交换子节点并使用左 ANTI，公共谓词表绑定/输出坐标不变，修复后 typed_execution 1/1（29.60 秒）通过。最终复核另发现独立字面量可能错误复用可空侧同值字段，已阻止字面量按子字段签名复用，并补独立 SELECT 1 的未匹配行验证。其余最终接口 3/3（3.16 秒）通过；常驻 PG `--case outer-joins` 通过，包含 17 条外连接/Anti/日期组合及既有 Q19/Q96 和类型前置验证，不运行整组生命周期测试。

**覆盖与未覆盖：** 现有 typed_execution 增补 5 种连接 × 5 类谓词 × 3 种空侧场景，共 75 个真实 Worker 行袋组合，强制来源多分区和重复文件，检查保留侧、NULL 键、重复匹配、残余 ON、UNKNOWN、无谓词、左右空、保存计划 roundtrip 和篡改读取种类拒绝。协议补 v5/旧版本拒绝与日期 wire，PG ABI 补 WHERE 分离/NOT NULL 扩宽，resident 补两侧常量、非等值、Anti 和内层 LIMIT。未跑完整 CTest、整组 resident、独立 frontend/metadata，也不宣称生产多机/性能/混合版本兼容。

**需单独演进的真实输入契约：** `graph_plan` 遇无子节点 Result 明确拒绝，例为 `money a LEFT JOIN money b ON NULL` 的 PG 折叠形状。`validate_local_plan` 要求非空输入，`protocol/task.cpp` 要求非空 Task inputs，RDD 无依赖时目前默认多分区。最小后续方案是显式 Literal/Empty 关系、受版本保护的零输入片段/Task、单一初始分区域、类型/NULL/基数及恢复验证；不能假借业务扫描或假键满足旧契约。此问题已记录，当前继续独立算子，不在本批改变零输入不变量。interval、timestamp、DATE-DATE、窗口/集合差交/表达式子查询等未实施，共享计算继续暂缓。

**最终默认条件验收：** 修正独立字面量复用后，重新冻结并重跑原始全部 99 条，默认 20 秒 **41/99 精确一致**；较 `042ba38` 新增 Q40/Q72/Q78/Q93/Q97，无回退，最初 18 条全部保留。42 条接受，57 条明确拒绝，唯一执行失败为 Q88 statement_timeout，mismatch 0。首次门禁余下 business shape 19、CTE 14、窗口 10、内部执行参数 9、集合运算 3、query scope 1、GROUPING 1；统计不是完整缺口清单。前次修正前的 99 条保留为中间证据，不代替最终制品验收。

manifest、99 条 SQL 摘要、24 个 source_mapping 和 runner 与前批完全一致；358 项运行/测试/构建输入冻结后复核无变动。模块边界（213 文件）、Python 语法、文档链接和差异检查通过。无 bootstrap 失败；遵用户范围未运行重型全回归，验证为 macOS ARM64 单机双 Worker。唯一汇总 [summary.json](../../runs/outer-joins-validation/summary.json)，最终 [99 条报告](../../runs/outer-joins-tpcds-final-v2/report.json)，[冻结输入](../../runs/outer-joins-validation/validated-inputs.json)。接口日志 `focused-interfaces-v2.log`、常驻 PG `resident-outer-final.log`、真实 Worker 修复后日志及开发失败均保留在 `runs/outer-joins-validation/`。同一最终制品单独将原始 Q88 上限设为 180 秒，60.58 秒 bag_equal；累计 42 条已验证正确，但默认条件仍记录 41/99。报告见 [Q88 延长验证](../../runs/outer-joins-q88-extended/report.json)。右侧广播暂存压力、RIGHT/FULL 单任务成本、零输入关系及外连接 AQE 仍未解决；共享计算继续暂缓。

<a id="set-operations-slice"></a>
## INTERSECT / EXCEPT 完整行袋切片

2026-10-25，基线 `32c35ad`，默认 20 秒原始 TPC-DS 41/99；原始 Q88 延长后累计 42 条正确。用户授权继续按 Spark 补剩余算子，以原始 case 验证，SQL/来源类型不变，重型全回归和共享计算暂缓；本地提交、不推送。

**选择与机制：** 当前剩余首次门禁中的 Q8/Q38/Q87 为集合交/差，独立于物化 CTE、窗口和子查询。核对固定 Spark v4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Optimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：DISTINCT 按全列 NULL-safe Semi/Anti 加去重，ALL 的 min/差次数不能复用 DISTINCT。C++ 关系计划保留四种集合语义，master 先双 Gather 单任务，局部计算委托固定 DuckDB v1.4.3 [plan_set_operation.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan/plan_set_operation.cpp)。该后端 DISTINCT 使用 NULL-safe Semi/Anti 加去重，ALL 用任务内行号配对；不在 cspark 复制 Spark 本地 ReplicateRows，也不据此开放 SQL 窗口。

**实现：** LocalPlan v6 追加 Intersect/IntersectAll/Except/ExceptAll，保留旧枚举与字段布局；旧版本拒绝新语义，外层 BoundPlan/Task/ExecutionPlan 不变。PG 17.4 `prepunion.c::generate_nonunion_paths`/`createplan.c::make_setop` 的 SetOp 使用 flagged Append，并可能按估计交换 INTERSECT 分支。adapter 验证并按标记恢复语义左右，集合比较只含公共列；父层需要的隐藏槽保留类型化 NULL 占位。类型协商/比较 OID 与 typmod 同步，分支 LIMIT 先于对齐投影，SetOp 不继承实现排序。C++ 共享既有分支类型/Schema 对齐辅助函数，源类型和权限检查不变。RDD/持久 ExecutionPlan 重验完整双 Gather/单任务，不允许换成部分 Narrow/Shuffle；现有 AQE 对新集合形状保守拒绝，沿用原发布/恢复体系。

**开发发现与验证：** 初次构建失败为测试误写 `TypeKind::Text`（当前枚举为 Varchar），已修正；首轮 focused 3/4，typed_execution 因合成 SQL 使用保留字 key 作未引用别名失败，修正测试列名后 1/1（21.53 秒）通过，不归为环境或集合语义错误。最后代码整理后 focused 4/4（27.41 秒），覆盖原有用例及新增四种集合 × 四种空侧组合，共 16 个真实 Worker 场景：不等父分区/重复源文件、text/DECIMAL/DATE、NULL/整行 NULL、重复次数、左右空/双空、保存计划 roundtrip 和篡改 Gather 拒绝。协议补 v6/旧版本、元数/Schema 拒绝；PG ABI 补四种 kind 和共同类型映射。常驻 PG 新 `--case set-operations` 首轮通过，34 条集合组合分别在 enable_hashagg on/off 下执行，包含 NULL/重复/空、DECIMAL(38)、混合整数类型、嵌套集合及内外排序/LIMIT，保留既有 Q19/Q96 与类型前置用例。开关覆盖不作为逐节点算法追踪证明。

原始未修改 Q8/Q38/Q87 开发验收分别 2.34/4.55/4.52 秒，ordered_equal/bag_equal/bag_equal。最终制品 resident 专项再次通过（`runs/set-operations-validation/resident-final.log`）；完整原始 99 条在默认 20 秒条件下 **44/99 精确一致**，较 `32c35ad` 新增 Q8/Q38/Q87，无回退，最初 18 条全部保留。45 条接受，54 条明确拒绝，唯一执行失败为 Q88 statement_timeout，mismatch 0。首次门禁余下 business shape 19、CTE 14、窗口 10、内部执行参数 9、query scope 1、GROUPING 1；不是完整后续缺口清单。未跑重型 CTest、完整 resident 生命周期、独立 frontend/metadata 或新集合 SIGKILL 恢复场景；roundtrip 不能冒充故障恢复验证。暂未实现分区 Hash 集合、集合 AQE/成本择策、零输入关系、物化 CTE、窗口/GROUPING 或表达式/关联子查询；共享计算继续暂缓。


**收尾证据：** 最终复核将未知协议版本负例从已合法的 v6 改为 v7，单独 local_plan 1/1（1.32 秒）通过；运行时制品保持原摘要。冻结 358 项输入仅更新这两项测试源/测试二进制摘要，之前清单保留对照；99 条验收使用的 cspark/PG module 与最终摘要一致。manifest、全部 SQL 摘要、24 个 source_mapping 和 runner 与上批完全相同，来源类型/文件与严格比较未改。模块边界（213 文件）、Python 语法、文档链接和差异检查通过，Ninja 未发现零依赖对象；无 bootstrap 故障。验证限 macOS ARM64、单机双 Worker，不证明性能、Linux 新路径、混合版本或物理多机。

唯一汇总 [summary.json](../../runs/set-operations-validation/summary.json)，默认完整 [99 条报告](../../runs/set-operations-tpcds-final/report.json)，[最终输入摘要](../../runs/set-operations-validation/validated-inputs.json)。聚焦 `focused-final.log`、负例更新 `protocol-test-final.log`、resident `resident-final.log`、开发真实失败 `focused.log` 与构建日志均在 `runs/set-operations-validation/`。同一最终制品仅将原始 Q88 上限延长至 180 秒，60.02 秒 bag_equal；累计 45 条已验证正确，默认条件分数仍为 44/99。见 [Q88 延长报告](../../runs/set-operations-q88-extended/report.json)。当前集合算子先保证完整域，尚无分布式 Hash 集合或相关 AQE；剩余子查询、窗口/GROUPING 等独立能力按后续切片推进，共享计算继续暂缓。

<a id="whole-partition-window"></a>
## 整分区聚合窗口切片

2026-10-25，基线 `a10710a`，默认 20 秒原始 TPC-DS 44/99、Q88 延长后累计 45 条正确。用户授权继续补剩余 case 的算子，原始 SQL/来源类型不变，主要跑 case，不跑重型全回归；共享计算暂缓，本地提交、不推送。

**选择与固定机制：** Q12/Q20/Q98 首次门禁为窗口，实际需求为无窗口排序的整分区 SUM。对照 Spark v4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` [WindowExecBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 的保留 child/追加结果、AllTuples/ClusteredDistribution，以及 [WindowEvaluatorFactoryBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactoryBase.scala) 的完整 frame 分支。C++ 先实现整分区 SUM/COUNT/COUNT(*)/MIN/MAX，不因同名 Window 类开放排名或移动 frame。固定 DuckDB v1.4.3 `bind_window_expression.cpp`、`bound_window_expression.hpp` 和 LogicalWindow 为任务内绑定与执行依据。

**实现：** LocalPlan v7 追加 WindowAggregate，沿原字段布局声明分区表达式和聚合，Schema 严格保留 child 前缀再追加结果。公共聚合结果校验、Worker 聚合绑定提取为普通聚合/窗口共同使用的辅助函数；旧分组聚合类型、NUMERIC SUM、distinct/AVG/STDDEV 路径含义不变。PG 分析期/计划期同时校验 frame，无排序默认 RANGE 与显式整分区可接，ROWS 到 CURRENT ROW、EXCLUDE 等明确拒绝。PG winref 留在私有 ABI 关联结果，所属校验和重复结果收集后转公共字段；嵌套聚合参数 OID 改变时重解 WindowFunc 函数签名，Describe/Portal 仍用统一推导。C++ 计划版本只升不降。

master 对有键/无键均先 Gather 单任务，RDD/保存计划拒绝不完整 Narrow/Shuffle 和多任务全局计算；原字段身份沿关系绑定和 RDD 来源保留，分区表达式不冒充投影、结果列不继承原值域身份。窗口清除 PG 实现排序属性，实际 SQL ORDER BY/LIMIT 在原语义消费处恢复。没有新计划/调度/物化 producer、业务 SQL 回退或 AQE 扩展。

**开发验证与实际失败：** 首轮 focused 4/4（30.52 秒），新增六个真实 Worker 场景：全局/单键/多键 × 非空/空输入，来源强制多分区与重复文件，NULL 分区、全 NULL 组、DECIMAL/text/DATE，SUM/COUNT/MIN/MAX、保留重复行及空输入零行；同时验证直接字段关联、保存计划 roundtrip、篡改 Gather 拒绝。PG ABI 增补结果去重、类型与错误窗口所属拒绝；协议增补 v7/旧版本、child Schema、聚合/frame 拒绝，未知版本负例同步 v8。

首轮 resident 未进入窗口 SQL，因测试引用未纳入仓库的 `scripts/tpcds/queries/q12.sql` 停止（测试 fixture 包装缺口，不是 bootstrap 或引擎语义失败）。已从固定原始 SQL 逐字节补 fixture，验证 manifest 摘要，不修改原 SQL。修复后 resident 专项通过；最终代码/测试收敛后 focused 4/4（28.88 秒）及 `--case window-aggregate` 再次通过，含 13 条合成 SQL、原始 Q12、6 条明确拒绝，并保留既有 Q19/Q96 与类型前置用例。原始 Q12 非空 fixture 两行比值 80/20，所有来源字段类型沿原 manifest；同时覆盖多个窗口所属、嵌套 SUM/AVG 后再窗口、命名窗口、分支排序/LIMIT、全 NULL、COUNT 类型和无排序显式完整 ROWS。未降低浮点比较规则。

原始 Q12/Q20/Q98 的开发执行全部 ordered_equal，最终原始 99 条在默认 20 秒条件下 **47/99 精确一致**，较 `a10710a` 新增 Q12/Q20/Q98，无回退，最初 18 条全部保留；48 条接受，51 条明确拒绝，唯一执行失败为 Q88 statement_timeout，mismatch 0。未跑重型 CTest/完整 resident 生命周期、独立 frontend/metadata，未做新窗口 SIGKILL 恢复；roundtrip 不冒充恢复故障验证。按键分布窗口、窗口排序/排名/滑动边界、FILTER/DISTINCT/AVG/STDDEV 窗口和相关 AQE、GROUPING/零输入、表达式/关联子查询仍未实现。共享计算和物化 CTE 继续暂缓。


**最终证据：** manifest、全部 99 条 SQL 摘要、24 个 source_mapping 和 runner 与前批一致；新 Q12 测试 fixture 同样通过原 manifest 摘要校验。359 项相关运行/测试/构建输入验收后复核无变动，包含新增 fixture。模块边界（213 文件）、Python 语法、本地链接、差异与 Ninja 头依赖预检通过，无 bootstrap 故障；验证限 macOS ARM64 单机双 Worker，不证明 Linux 新路径、混合版本、物理多机或性能。初次 fixture 缺失和修复均保留，不计为引擎语义失败。

剩余首次门禁：business shape 19、物化/不安全 CTE 14、内部执行参数 9、未开放窗口函数 6、有序/非完整 frame 1、query scope 1、GROUPING 1。首次失败会遮住更深缺口，不能把该统计当完整算子列表；整分区 AVG 等窗口聚合与排名/有序 frame 是不同后续切片。共享计算继续暂缓，零输入及子查询契约维持明确拒绝。

唯一汇总 [summary.json](../../runs/window-aggregate-validation/summary.json)，默认完整 [99 条报告](../../runs/window-aggregate-tpcds-final/report.json)，[冻结输入](../../runs/window-aggregate-validation/validated-inputs.json)。最终聚焦 `focused-final.log`、resident `resident-final.log`、开发 fixture 失败 `resident.log`、预检及构建日志均在 `runs/window-aggregate-validation/`。同一最终制品将原始 Q88 上限单独延长至 180 秒，60.20 秒 bag_equal；累计 48 条已验证正确，默认条件仍为 47/99。见 [Q88 延长报告](../../runs/window-aggregate-q88-extended/report.json)。本批未跑重型全回归和新窗口故障恢复，不声明全仓库通过；标准设计与协议记录目标/实现，测试记录只证明上述范围。

<a id="window-average"></a>
## 整分区窗口 AVG 与相关 ABS 切片

2026-10-25，基线 `191cc1b`，默认 20 秒原始 TPC-DS 47/99，Q88 延长后累计 48 条正确。用户明确补整分区 AVG、核对剩余门禁；SQL/来源类型不变，重型全回归与共享计算暂缓，本地提交、不推送。

**固定机制与实现：** Spark v4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Average](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala) 以非 NULL 计数求均值，零计数为 NULL；完整 frame 分区机制沿前批 Window。cspark 保持已采用的可空 DOUBLE 输出，不改源 INTEGER/BIGINT/DOUBLE/DECIMAL，明确不等同 Spark DECIMAL AVG 返回类型。Worker 已有固定 DuckDB v1.4.3 [avg.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/avg.cpp) 原生 Average 绑定，本批只接 converter、类型与协议校验；不拆分最终均值再合并。LocalPlan v8 沿 v7 布局和 WindowAggregate，旧 v7 窗口继续拒绝 Average；普通 Aggregate 中历史 Average 含义不变。Gather、完整分区、字段/NULL/空/重复和发布恢复格式不变，未扩 AQE 或共享计算。

**真实下一门禁：** AVG 初版接通后，原始 Q53/Q63/Q89 均从窗口门禁推进到 `function or explicit cast unsupported: abs source=701 target=1700 args=1 form=0`。按固定 Spark [Abs](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala) 的数值类型/NULL 与溢出边界补统一 Scalar(abs)，版本为 v8；整数最小值按原生后端报错，不承诺 Spark 非 ANSI 回绕。公共 scalar_contract 标记可能报错，既有规则不能删除/移动它掩盖错误。AVG 改变派生 OID 后，PG ABS 重新选择参数/结果匹配的重载，避免 NUMERIC 函数接 DOUBLE。复核还发现 partial/merge 会新建片段而非复制前端版本，因此遍历节点表达式保留嵌套 ABS 的版本要求；补 SUM(ABS)/按 ABS 分组验证，不让支持只限于窗口后过滤。

**开发与最终聚焦：** AVG 初版 focused 3/3（29.68 秒），ABS 后 3/3（21.80 秒）；原始 Q53/Q63/Q89 随后全部 ordered_equal。最终代码 focused 4/4（27.94 秒），含 local_plan/bound_plan/pg_adapter/typed_execution；原有六种窗口场景扩为有/无 AVG，共 12 种真实 Worker 组合（新增 6），验证 DECIMAL、NULL/空/重复、多分区、字段关联、持久 roundtrip 与篡改 Gather 拒绝。协议增补 v8/旧版、AVG 类型/NULL/distinct、ABS 版本/非数值拒绝；未知版本负例同步 v9。PG ABI 验证 AVG 可空 DOUBLE 及重复结果去重。

常驻 PG `--case window-aggregate` 最终通过：29 条合成 SQL 加原始 Q12/Q63，覆盖整数/DOUBLE/DECIMAL(38) 的 AVG 与 ABS、多个分区键、全 NULL/空、命名/嵌套窗口、AVG-after-SUM/AVG、分支 LIMIT、SUM(ABS)/按 ABS 分组；保留 6 条窗口拒绝和 2 条整数 ABS 溢出无结果验证，并保留既有 Q19/Q96 与类型前置用例。新增 Q63 fixture 与 manifest 摘要逐字节一致，非空合成行源类型沿原定义，10/20/90/NULL 的三个输出均值为 40，证明 NULL 不进入计数。开发失败日志为真实能力门禁，未出现 bootstrap 故障。

**最终默认条件验收：** 完整原始 99 条默认 20 秒 **50/99 精确一致**，较 `191cc1b` 新增 Q53/Q63/Q89，无回退，最初 18 条全部保留；51 条接受，48 条明确拒绝，唯一执行失败为 Q88 statement_timeout，mismatch 0。manifest、全部 SQL 摘要、24 个 source_mapping 和 runner 与前批一致；新增 Q63 fixture 通过原 manifest 摘要校验。360 项运行/测试/构建输入验收后复核无变化。未运行重型全回归/完整 resident 生命周期、独立 frontend/metadata、新窗口故障重放或物理多机；roundtrip 不冒充 SIGKILL 恢复。本批仍不支持排名/有序/移动 frame、窗口 STDDEV/FILTER/DISTINCT、GROUPING、零输入与关联/表达式子查询，物化 CTE/共享计算继续暂缓。


**剩余门禁与下一最小候选：** business shape 19、物化/不安全 CTE 14、内部执行参数 9、未开放窗口函数 3（Q44/Q49/Q67）、有序 frame 1（Q51）、query scope 1（Q54）、GROUPING 1（Q86）；首次门禁会遮住后续缺口。源码 SQL 显示 Q49 为 RANK ORDER BY，Q44 排名之外还有 HAVING 标量子查询，Q67 排名之外有 ROLLUP，不能宣称单补 RANK 即三条跑通。Q51 明确使用 ROWS UNBOUNDED PRECEDING–CURRENT ROW 的多层 SUM/MAX，不能按整分区计算。

下一可独立候选为 RANK 的分区/排序/peer 比较、输出 BIGINT 和重复排名规则，继续先 Gather/原生任务内实现；需显式表达有序窗口，不放宽本批 WindowAggregate 的完整无序 frame。随后分别处理累计 frame、ROLLUP/GROUPING 与子计划参数，按原始 case 验证；共享计算与物化 CTE 不因错误计数较多而提前开放。本节是缺口及候选方案，不是这些能力的已实现声明。

最终聚焦/系统范围为上述模块及 resident 专项，日志 `focused-final.log`、`resident-final.log` 和首次 ABS 门禁 `tpcds-development.log` 均在 `runs/window-average-validation/`。唯一汇总 [summary.json](../../runs/window-average-validation/summary.json)，默认完整 [99 条报告](../../runs/window-average-tpcds-final/report.json)，[冻结输入](../../runs/window-average-validation/validated-inputs.json)。模块边界（213 文件）、Python 语法、文档链接、差异和 Ninja 头依赖预检通过；无 bootstrap 失败，验证限 macOS ARM64 单机双 Worker，不证明生产多机、Linux 新路径、混合版本或性能。同一最终制品将原始 Q88 上限单独延长至 180 秒，59.89 秒 bag_equal；累计 51 条已验证正确，默认条件仍为 50/99。见 [Q88 延长报告](../../runs/window-average-q88-extended/report.json)。

<a id="rank-window"></a>
## Q49 的 RANK 排名窗口切片

2026-10-25，基线 `0dfce8c`，原始 TPC-DS 默认 20 秒 50/99，Q88 延长后累计 51 条正确。用户授权补 Q49 排名并看后续缺口，SQL/来源类型不变，主要跑 cases，重型全回归与共享计算暂缓；本地提交、不推送。

**机制与实现：** 固定 Spark v4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Rank/RankLike](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) 根据 peer 排序元组与首行位置产生带间隙名次；[WindowExecBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 要求完整逻辑分区。LocalPlan v9 追加 WindowRank，沿原字段布局表达分区键、排序表达式/方向/NULL 顺序，保留 child Schema 前缀，追加一个非空 BIGINT（沿 PG 类型，区别于 Spark 常用 Integer）。无排序键全为 1，重复输入保留，peers 同名次、下一名次跳号。master/持久图共用现有窗口 Gather/单 Task 与字段来源证明，Worker 使用固定 DuckDB 原生 LogicalWindow/WINDOW_RANK；不引入另一个计划/调度/共享 producer，不扩 AQE。

**PG 属性与过滤交接：** 17.4 的 WindowAgg.ordOperators 仅为 peer 等值，实际方向/NULL 顺序从 child Sort/IncrementalSort 属性按槽位恢复；常量键可证明所有行同 peer，缺少其余属性则明确拒绝。rank-only 节点转递可映射的 PG 要求供下一排名/Limit 恢复，不宣称 C++ 结果已物理有序。最初构建误用了不存在的 ordNullsFirst 字段，按固定 plannodes.h/createplan.c 核对后修正为真实排序属性，不把编译失败归为 bootstrap 或引擎结果失败。

PG planner.c::create_one_window_path 将下层 WindowFunc.runCondition 转存顶层 qual，setrefs.c 保留 runConditionOrig。adapter 计算完整排名域后，将 topWindow 原条件与 top qual 转为公共 Filter；下层执行短路不提前删行。单一排名过滤、两个相反排序排名的 AND/OR 验证其交接，不能将第一个排名的过滤当作第二个排名的输入过滤。普通聚合窗口的无序整分区约束不放宽，混合 rank/聚合同一 spec、DENSE_RANK/ROW_NUMBER、偏移/EXCLUDE 等仍拒绝。

**验证：** 初次聚焦 4/4（28.55 秒）；最终包含新增 PG ABI 后 4/4（33.09 秒），覆盖 protocol/bound_plan/pg_adapter/typed_execution。新增 3 种分区 × 3 种排序 × 非空/空共 18 个真实 Worker 场景，强制重复文件及多来源分区，验证 NULL/全 NULL peer、DECIMAL/text/DATE、ASC/DESC/多键/NULL 顺序、间隙名次、空输入零行、保存计划 roundtrip、字段身份及篡改 Gather 拒绝。协议补 v9/旧版、输出类型/NULL、禁止聚合等负例，未知版本负例同步 v10；PG ABI 补重复结果映射和排名后 Filter。

resident 新 `--case rank-window` 开发通过，含 13 条合成 SQL、原始 Q49 及 3 条拒绝：多排名、单个/AND/OR 的推送条件、嵌套、常量/空排序键、分支排序/LIMIT。原始 Q49 fixture 逐字节保持 manifest 摘要与全部来源类型，用三通道非空行验证 9 条结果，两组不同 peer 排序均产生 1/1/3。最终 `--case window-aggregate` 同时通过上述排名前置和既有 SUM/AVG/ABS 窗口专用范围（含非空 Q12/Q63），复用一次实际运行，不补跑被覆盖的短入口。原始 Q49 开发验收 3.80 秒 ordered_equal。

**最终原始验收：** 默认 20 秒完整 99 条 **51/99 精确一致**，较前批 50/99 仅新增 Q49（4.08 秒 ordered_equal），无回退，最初 18 条全部保留。52 条接受、47 条明确拒绝，唯一执行失败为 Q88 statement_timeout，mismatch 0。manifest、全部 99 条 SQL 摘要、24 个 source_mapping 和 runner 与前批完全一致；361 项冻结输入验收后复核无变化。见[最终报告](../../runs/rank-window-tpcds-final/report.json)、[冻结输入](../../runs/rank-window-validation/validated-inputs.json)及[汇总](../../runs/rank-window-validation/summary.json)。

同一最终制品单独将 Q88 上限延长至 180 秒，60.04 秒 bag_equal；累计 52 条已验证正确，默认条件仍为 51/99。见[Q88 延长报告](../../runs/rank-window-q88-extended/report.json)。

**剩余缺口：** 首个拒绝门禁为 business shape 19、CTE 安全内联 14、内部执行参数 9、business scope 3（Q44/Q54/Q67）、有序窗口 frame 1（Q51）、GROUPING 1（Q86）。Q44/Q67 越过排名门禁后仍拒绝 scope；Q44 含表达式子查询，Q67 含 ROLLUP，尚不能计为支持。首个门禁不能证明已枚举所有后续缺口。建议下一最小切片先检查 Q51 的累积聚合窗口及明确 frame，再独立处理分组集/子查询；不把排名支持扩称为通用窗口。未跑重型全回归、完整 resident 生命周期、独立 frontend/metadata、新排名 SIGKILL 恢复；roundtrip 不冒充故障恢复。共享计算/物化 CTE、按键分布窗口与相应 AQE 未扩展。

<a id="window-batch"></a>
## 连续补齐：累积窗口与统计函数

2026-10-25，基线 `9290597`。用户授权连续盘点并实现已知算子/类型/函数缺口；不修改原始 TPC-DS SQL/来源类型，重型全回归、共享计算/物化 CTE 继续暂缓，本地提交不推送。按完整功能边界分批，最终对同一制品跑一次原始 99 条，不承诺一次覆盖所有尚被前置门禁遮住的语义。

首批已实现 LocalPlan v10 无偏移累计 ROWS/RANGE、完整 frame 排序及窗口 STDDEV_SAMP；PG 按真实 frame 转换，不混淆 peer 与行位置，排序属性从 PG child 槽位恢复；C++ 分布规划/持久图校验复用完整 Gather 与前缀字段来源，Worker 原生窗口执行。机制及未来契约边界见[标准设计](../reference/sql-semantics.md#cumulative-window)。

开发聚焦 4/4（31.22 秒），新增 12 个真实 Worker 场景（3 分区方式 × ROWS/RANGE × 非空/空），覆盖重复文件、多来源分区、NULL peer、方向/复合键、SUM/COUNT/MIN/MAX/AVG/STDDEV、持久化 roundtrip、拒绝不完整 Gather。resident 累积窗口入口连同既有排名/整分区窗口通过，新增 11 条合成 SQL 和非空原始 Q51，验证两条输出的 web 累计 15/85、FULL JOIN 缺失侧和 MAX 累计填充。初次误选旧 `.deps/pg-portal` 被 Portal patch provenance 拒绝；改用 CMake 当前 `.deps/pg-internal` 后成功，属于验证环境预检错误而非查询失败。日志 `runs/window-batch-focused.log`、`runs/window-batch-resident-v2.log`；未跑重型全回归或新窗口故障恢复。

继续盘点：前批 47 个拒绝的首门禁为 shape 19、CTE 14、内部参数 9、scope 3、frame 1、GROUPING 1，尚无新的普通函数/类型首错误；不能由此断言无深层缺口。Q51 已打通 frame，Q44/54 为表达式子查询，Q22/67/77/80/86 等含分组集；物化 CTE 14 项继续暂缓。后续结果与最终原始验收在本节追加。

原始 Q51 开发 case 接受且 ordered_equal，报告 [Q51](../../runs/window-batch-q51/report.json)；该原始 fixture 按 manifest 原字节引入，来源类型不变。整批原始验收仍待后续实现收尾。

第二批：v11 追加 DENSE_RANK/ROW_NUMBER，同一 PG 窗口的多种排名分别生成自有结果字段，重复引用共享同一字段，顶层过滤仍在全部排名后。不同排名类型用独立原生节点，未实现共享计算；图版本升级使用 max，防止后续 AVG/STDDEV/累计节点将 v11 降为 v8/v10。机制与剩余分组集/标量子查询的具体证据、影响、最小方案已进入[标准设计](../history/architecture-snapshot-2026-10-27.md#remaining-relational-contracts)，未静默改变这些核心语义。

最终聚焦 4/4（44.51 秒），新增 DENSE_RANK 18、ROW_NUMBER 12 个真实 Worker 场景（加前批 RANK 18 与累计 12），同值/NULL/方向/空输入/持久化/不完整 Gather 拒绝均通过；ROW_NUMBER 使用覆盖全部输入字段的顺序做精确 bag oracle，不把未指定 ties 顺序当作错误。最终 resident 同一次验证含上述累计/整分区/排名全前置，新增 9 条多排名/同 spec/推送过滤/嵌套统计组合通过，原始非空 Q49/Q51/Q12/Q63 保留。日志 `runs/rank-family-focused.log`、`runs/rank-family-resident.log`。不重复被覆盖的较短 rank-window 入口，不跑重型全回归。

最终制品冻结 362 项，模块边界（213 文件）、Python 语法、差异预检通过。最终完整原始 99 条默认 20 秒 **52/99 精确一致**（较 `9290597` 的 51/99 仅新增 Q51，2.16 秒 ordered_equal），无回退，最初 18 条全部保留；53 条接受、46 条明确拒绝，唯一执行失败仍为 Q88 statement_timeout，mismatch 0。manifest、全部 99 条 SQL 摘要、24 个来源映射和 runner 与前批完全一致，362 项输入验收后复核不变。唯一[汇总](../../runs/operator-batch-validation/summary.json)、[原始报告](../../runs/operator-batch-tpcds-final/report.json)、[剩余逐条门禁](../../runs/operator-batch-validation/remaining-gates.json)、[冻结输入](../../runs/operator-batch-validation/validated-inputs.json)。当前门禁为 shape 19、CTE 14、内部参数 9、scope 3（Q44/Q54/Q67）、GROUPING 1（Q86）；frame 首门禁消失，不意味着所有 frame 或子查询已接入。DENSE_RANK/ROW_NUMBER 这批没有额外解锁原始 case，属于已知排名功能补齐，不能将它们虚计为新增通过条数。

同一最终制品将原始 Q88 单独延长至 180 秒，61.01 秒 bag_equal，累计 53 条正确；默认条件仍为 52/99。见[Q88 延长报告](../../runs/operator-batch-q88-extended/report.json)。验证限 macOS ARM64 单机双 Worker，不证明物理多机、Linux 新路径、混合版本、生产规模或性能优势。没有重型全仓回归/完整 resident 生命周期/新排名故障注入证据；保存 roundtrip 不替代 SIGKILL。共享计算/物化 CTE 继续暂缓。


<a id="tpcds-continuation"></a>
## 原始 99 条连续补齐（起点 fdc9b32）

用户授权完整 SQL 缺口连续补齐，公共计划/协议/算子兼容扩展可直接实施；重型全仓回归暂缓，整批最终制品只跑一次完整原始 99 条，当前仍在开发。不推送，SQL/来源类型/比较标准不变，共享计算/物化 CTE 暂缓。

第一项为 v12 显式 GroupingSets，完整域 Gather 后原生聚合，GROUPING 的真实 NULL/小计位与重复集合保持。PG chain 键和 GroupingFunc.cols 都按 child slot 映射，后者初版错误通过非空用例发现并修复。未采用 SQL 文本重写或共享 CTE。原始 Q22/Q67/Q77/Q80 开发通过（runs/grouping-tpcds-dev/report.json），Q86 修正后 ordered_equal（runs/grouping-q86-dev/report.json）。新增协议坏版本/越界/重复键/NULL 元数据负例，真实 Worker 空与非空三文件输入、重复集合、持久计划 roundtrip 和篡改 Gather 拒绝；最终聚焦 4/4（37.65 秒，runs/grouping-focused-final.log）。resident 9 项非空/空总计、重复集、位序、HAVING、AVG、DISTINCT、窗口、重复输入通过（runs/grouping-resident-final-v2.log）；早期 fixture 重名与浮点文本格式比较已修正为独立别名/精确数值比较，不涉及原始 SQL/runner 比较规则。仍无整批最终 99 条或重型全仓回归结论。

第二项 v13 ScalarSubquery：PG 子查询先独立定型/权限验证，EXPR InitPlan→公共单列基数节点→PARAM_EXEC 按消费者绑定；原生 COUNT(*)/FIRST 加 CASE error，零行 NULL、一行含 NULL、两行及以上报错，Worker 接受屏障防止被下游空输入/过滤掩盖。多个消费位置独立复制纯子计划，不扩一般共享计算；resjunk 分组列在标量边界剔除。现有远端错误 SQLSTATE 暂为 XX000，明确保留基数错误文本。聚焦 4/4（40.09 秒，runs/scalar-focused-final.log），新增真实 Worker 0/1/2/3 行、持久图 roundtrip 及协议版本/NULL/形状拒绝。resident 11 正例+3 多行错误通过（runs/scalar-resident-final.log）。原始 Q9/Q54 正确（runs/scalar-tpcds-dev/report.json），Q44 去掉 resjunk 宽度误判后正确（runs/scalar-q44-dev/report.json）；Q6/Q32/Q92 当前仍因关联引用拒绝。未运行完整 99 条或重型全仓回归。

第三项 v14：有界等值关联全局聚合展开为 grouped relation + LEFT JOIN + 存在标记/空聚合表达式；等值 EXISTS 支持 OR/NOT，PG 自行拉起的非等值 EXISTS/IN 以 LeftSemiJoin 接入。空输入 COUNT、COUNT+1、COALESCE 与真实 NULL 分开，关联键复合/NULL、重复外层行、两个 Worker 均覆盖。原始 Q6/Q32/Q92/Q10/Q35/Q69/Q18 开发正确（runs/correlated-tpcds-v2/report.json）；最终相关 resident 含 13 条合成 SQL+非空原始 Q32/Q92，两个原始结果均 90.00（runs/correlated-resident-v3.log）。原始 Q32/Q92 fixture 逐字节校验 manifest，未改原 SQL/来源类型。初版人工构造 OpExpr 缺 opfuncid 被白名单拒绝，按 PG 真实节点契约修复；不是 bootstrap 故障。原 46 个拒绝项开发复测 24 条正确、22 条拒绝（runs/remaining-development/report.json），仅剩 Q45/Q58 是边界之外的新门禁，另外20条为共享/物化 CTE 暂缓。整批最终 99 条尚未运行；不声称全部通过。

第三项最终聚焦 4/4（48.42 秒，runs/correlated-focused-final.log），新增 Semi Join 15 个 Worker 场景：等值/残余/非等值/恒真/NULL 谓词 × 正常/左空/右空，重复左右文件、NULL、持久计划和完整 Broadcast 篡改拒绝；协议旧版与非保留侧引用拒绝。模块边界213文件通过。

第四项 v15 LeftMarkJoin：单列等号非关联 ANY SubPlan→MARK，保留三值逻辑与左袋，右完整 Broadcast，NOT IN 为标记后的 NOT。协议/保存计划验收含旧版、字段前缀、可空 BOOLEAN、非等号拒绝；真实 Worker 4 种左右空输入/重复文件/NULL 场景、roundtrip 与篡改 Broadcast 拒绝，聚焦4/4（40.29秒，runs/mark-focused-v2.log）。resident 9 项+非空原始 Q45 通过（runs/mark-resident-final-v2.log），原始 Q45 开发 ordered_equal（runs/mark-q45-v2/report.json）。开发修复了 PG SubPlan.paramIds 与 PARAM_EXEC 的局部映射、二输入消费者选择、关系字段前缀校验，以及子计划 root 错误消费最外层 ORDER BY 的问题；原始 SQL/类型未改。Q45 fixture 两行10.00/20.00，第三行因 NULL 导致 UNKNOWN 被正确过滤。子查询 root LIMIT 专项在修复前产生可复现错误并保留于 runs/mark-resident-v3.log，修复后通过；不能只靠 Q45 小数据空结果证明三值逻辑。仍不支持一般跨子节点 IN 操作数/关联 ANY SubPlan，不扩共享计算。

第五项为 DECIMAL 比较共同精度修正：Q58 的38,2与38,3计算出非法39,3；按固定 DuckDB TryBindComparison 采用38,3及有检查CAST，保留来源/聚合类型，不改DOUBLE或原始比较标准。原始Q58开发 ordered_equal（runs/decimal-q58-development/report.json），非空Q58原SQLfixture金额/比例均100，5条比较/NULL专项和极值溢出明确报错通过（runs/decimal-comparison-resident.log）。统一最终制品聚焦6/6（49.67秒，runs/tpcds-continuation-focused-final.log），一次合并resident `--case sql-continuation`覆盖分组集/标量/关联/IN/DECIMAL与非空原始Q32/Q45/Q58/Q92全部通过（runs/tpcds-continuation-resident-final.log）。重型全仓回归未跑，下面进入唯一完整原始99条收尾。


**本轮最终默认条件验收（运行时 dc410a4）：** 唯一一次完整原始99条，默认20秒，78/99精确一致；较起点fdc9b32的52/99新增26、回退0，原52条全保留。新增Q5/Q6/Q9/Q10/Q16/Q18/Q22/Q32/Q33/Q35/Q41/Q44/Q45/Q54/Q56/Q58/Q60/Q67/Q69/Q70/Q77/Q80/Q83/Q86/Q92/Q94。79条接受、20条编译拒绝，执行错误除Q88超时外为0，mismatch为0；Q88 SQLSTATE57014，21.01秒记录包含控制端收尾。原始SQL全部摘要、24个来源映射、数据manifest及比较runner与前批完全一致。冻结365项，完整99条后复核无变更。[报告](../../runs/tpcds-continuation-final/report.json)、[冻结输入](../../runs/tpcds-continuation-validation/validated-inputs.json)。

阻塞共享/物化CTE的20条为Q1/Q2/Q4/Q11/Q14/Q23/Q24/Q27/Q30/Q31/Q36/Q39/Q47/Q57/Q59/Q64/Q74/Q75/Q81/Q95，原始AST均有重复CTE引用，未绕过安全内联门禁。逐条静态重复引用与实际首门禁保留在[阻塞清单](../../runs/tpcds-continuation-validation/deferred-cte-cases.json)。静态盘点只支持门禁分类，不证明后续算子已可执行；边界未开放，不能声称99/99。Q88同制品延长复核单列，不重跑完整99条。

同一最终制品Q88单独延长至180秒后，**68.53秒 bag_equal**，累计79条正确，默认条件仍为78/99。未改SQL/来源类型/比较标准，不用延长结果伪装默认通过。最终汇总[summary.json](../../runs/tpcds-continuation-validation/summary.json)、[延长报告](../../runs/tpcds-continuation-q88-extended/report.json)。365项冻结输入在完整99条及Q88延长后复核无变化，最终只有验收文档收尾；全部运行时代码按五个功能边界本地提交，未推送。

环境/失败分类：最初系统Python缺duckdb，切换仓库固定环境后完成验证，属于环境选择错误；开发中的GROUPING槽位、OpExpr元数据、Mark参数/字段关联及子计划LIMIT排序错误都保留原失败日志并修正，最终聚焦/合并resident通过。没有bootstrap失败或未修复的非边界执行错误。验证范围为macOS ARM64单机双Worker，未跑重型全仓CTest/完整resident生命周期、新节点SIGKILL、Linux新路径、混合版本或物理多机；不是完整Spark等价或性能成绩。标量多行错误仍通过现有远端XX000文本通道，专有SQLSTATE21000尚未接入。

<a id="text-functions-v16"></a>
### SQL 能力矩阵与文本函数 v16

基线 `722f4f9` 后续：新增 UPPER、LENGTH/CHAR_LENGTH、OCTET_LENGTH、BTRIM/LTRIM/RTRIM、REPLACE、STRPOS、REVERSE、LEFT/RIGHT；ScalarContract 最低协议版本贯穿 adapter、master 片段生成和 Worker 校验。沿现有 BoundPlan/Dataset/RDD/LocalPlan，不改变调度或共享计算边界。新增[能力矩阵](../development/capabilities.md)，其待办不表示已迁移完成。

本批聚焦 6/6，40.59 秒（worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、local_plan）；Worker 原生测试覆盖 Unicode、组合音标、空串、NULL、重复、空搜索、显式 trim 集合和负数截取、wire roundtrip/v15拒绝及错误类型。真实 resident 专项 `runs/pg-resident-3_0am3ws/text-functions-acceptance.json` 通过：PG 编译→master→单机双 Worker、3 分区，覆盖 GROUP BY、COUNT DISTINCT、SUM、DISTINCT、Sort/Limit 和 Join；长度/位置结果 OID 23。附带原始非空 Q19/Q96 校验通过。未跑重型全仓及原始99条，历史78/99与Q88延长累计79只属于前序验收；物理多机、混合版本和超大字符串溢出压力未验证。

<a id="distinct-aggregates-v17"></a>
### DISTINCT 聚合 v17

基线 `5b7c77e` 后续：单参数 SUM/AVG/MIN/MAX DISTINCT，允许多个 DISTINCT 域与普通聚合混合，沿已有完整组 Hash/Gather；未实现 Spark Expand 双层分布改写。AVG 保留已有数值类型/DECIMAL分支；所有 distinct 禁止 scalar partial/merge。STDDEV_SAMP DISTINCT 因原类型去重与 DOUBLE 转换顺序尚无契约而拒绝；多参数 COUNT、FILTER/ORDER BY、窗口 DISTINCT 待补。

本批聚焦6/6，46.98秒；新增真实网络完整组 SUM/AVG DISTINCT 和执行计划 roundtrip、v16拒绝及无参 DISTINCT 拒绝。resident 单机双Worker、3分区专项 `runs/pg-resident-7haqt3ib/aggregate-distinct-acceptance.json` 通过非空、NULL/空输入、多DISTINCT域、普通COUNT/SUM、DECIMAL、Join/HAVING/ROLLUP与错误类型/统计DISTINCT拒绝，附带原始非空Q19/Q96通过。未跑重型全仓/原始99条、物理多机或混合版本；不更新历史78/99、Q88延长累计79的验收结论。

<a id="aggregate-filter-case"></a>
### 聚合 FILTER 兼容降低

基线 `0e97d87` 后续：现有单参数 SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP 及 COUNT(*) 开放 FILTER，与 v17 支持的 DISTINCT 组合。adapter 导出条件，C++ 转为类型化 CASE 参数，COUNT(*) 使用可空常量1；分组域不变，状态身份包含过滤条件。已有 NULL 忽略语义、partial/merge 与 DISTINCT 完整组规划复用，无新公共协议或调度系统。窗口 FILTER、非确定性函数、多参数/ORDER BY 聚合继续拒绝；不宣称迁移了 Spark AggregateExpression.filter/Expand 的物理实现。

本批聚焦5/5，41.73秒（pg_adapter、typed_execution、bound_plan、frontend、local_plan）；Worker执行代码未改，前一制品 worker_local_plan 证据复用。最终 resident 专项 `runs/pg-resident-i_3an5w6/aggregate-filter-acceptance.json` 单机双Worker/3分区通过：不同过滤条件同参数不串状态、false/UNKNOWN、空组保留、空全局输入、COUNT(*)、DISTINCT、多域、DECIMAL、STDDEV非空/单行NULL、HAVING/ROLLUP，及 ABS整数溢出参数/负长度substring被过滤时不计算、选中时报错。还覆盖前序 DISTINCT 组合与原始非空Q19/Q96。

首轮 `runs/pg-resident-px6zh2rc` 的参考SQL在 DuckDB 解析负整数CAST时先发生越界，未到对应引擎断言；将此边界改为显式PG整数括号表达式与已知总和253，并通过后续专项。没有为此改变引擎语义或原始TPC-DS比较规则。未运行重型全仓、原始99条、真实多机、窗口FILTER及非确定性UDF。

<a id="mixed-window-v18"></a>
### 同 spec 混合窗口 v18

基线 `7b567bd` 后续：现有 WindowAggregate/Rows/Range 增加 window_rankings 列表，允许 RANK/DENSE_RANK/ROW_NUMBER 与已有聚合共用同 spec。C++ 保存字段身份与类型，native 输出聚合在前、排名在后，最终 Project 恢复 SQL 次序；Worker 以一个 LogicalWindow 执行，避免两次窗口对并列行给出不一致 ROWS 次序。master 复用 GatherWindowAggregate 与完整输入约束，无新节点类、调度或共享物化。LocalPlan v18 有独立编解码和旧版本/错误字段/错误节点拒绝。

本批真实专项发现并修复两类转换缺口：PG 等值常量条件消除 Sort 后，adapter 只允许通过实际槽映射和等值条件证明固定键，不臆测非恒定排序；混合窗口携带排名 runCondition 时，转换为完整窗口计算后的条件，包含隐藏字段收集。未读取原 Query 作为执行契约，也未扩大到任意 PG 等价类或外部参数固定性证明。

最终聚焦 **7/7，57.53秒**（worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan）；typed_execution 增加多文件/重复/NULL/空输入的完整窗口混合 RANK/DENSE_RANK、持久计划 roundtrip 及篡改 Gather→Narrow 拒绝。协议覆盖 v17 拒绝、错误排名枚举、NULL性/类型/宽度和非窗口节点携带排名。

最终 resident `runs/pg-resident-ezhts4jg/mixed-window-acceptance.json`：单机双 Worker、3 分区，10 条混合查询含完整分区、累计 ROWS/RANGE、NULL/空输入、交错输出字段、无序窗口、排名后置 OR/AND/单条件过滤、LIMIT 和恒定排序键 ASC/DESC；另对并列 ROWS 逐行验证 ROW_NUMBER=累计COUNT，SUM及RANK/DENSE_RANK与该次序对应。已有纯排名完整专项及原始非空 Q49 通过，setup 的原始非空 Q19/Q96 也通过。首轮排序门禁失败及后续后置条件门禁失败均为转换实现缺口，已修复并对最终制品复测；不是环境故障。

未跑重型全仓或原始99条，不更新历史78/99与Q88延长累计79。窗口偏移/GROUPS/EXCLUDE、FILTER/DISTINCT、其他排名、分布窗口优化、物理多机/混合版本/崩溃重放仍未验证或开放。

<a id="rows-frame-v19"></a>
### ROWS 移动帧 v19

基线 `7933af8` 后续：WindowRows 增加显式边界/非负BIGINT偏移，支持前后移动、无界/当前行组合和空帧；已有聚合及v18混合排名共用主窗口。PG在绑定后解析固定整数常量/外部参数，NULL报22004、负数报22013；C++协议拒绝错误版本/节点/端点/不用的偏移。master仍Gather完整输入，native字段身份与公开类型不变。纯排名偏移帧、RANGE值偏移、GROUPS/EXCLUDE与窗口FILTER/DISTINCT继续拒绝。

固定DuckDB v1.4.3正FOLLOWING start的溢出分支回partition_begin。为保留BIGINT范围且不返回错误帧，Worker对正FOLLOWING start增加任务内原生COUNT，将偏移裁为min(offset,完整输入N)，并检查N≤INT64_MAX/2以证明所有加法安全；超过检查范围明确失败。主窗口后投影剔除私有COUNT，没有新的Dataset/缓存/共享物化。极大FOLLOWING用已知空帧结果验证，未使用同版DuckDB错误结果作为oracle，也未改TPC-DS比较规则。

最终聚焦 **7/7，46.21秒**：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。新增移动/空帧跨文件重复NULL/空输入网络执行、计划roundtrip和Gather→Narrow篡改拒绝；协议覆盖v18拒绝、错误节点/端点/范围及不用的偏移。

最终合并resident专项 `runs/pg-resident-b8eerdrw/rows-frame-acceptance.json`，单机双Worker、3分区：14条移动帧组合，非空/NULL/空输入、DECIMAL/日期/文本值、多个spec/后置过滤/LIMIT、排名混合；INT64_MAX PRECEDING与FOLLOWING空帧、0/逆向同类空帧；同一预编译语句3组合法绑定、负数/NULL两组错误绑定。合并复测既有纯排名/累计ROWS与RANGE/完整分区/统计窗口，以及原始非空Q12/Q49/Q63与原始Q51；setup原始非空Q19/Q96也通过。未做超大行数压力、物理多机、混合版本及新崩溃恢复验证。

未运行重型全仓或原始99条，不更新前序默认78/99、延长Q88累计79的原始验收数字。类型、数学/日期函数、RANGE值偏移、一般多参数DISTINCT及UDF等后续缺口仍见能力矩阵。

<a id="numeric-functions-v20"></a>
### 常用数值标量 v20

基线 `31c6030` 后续：FLOOR、CEIL/CEILING、TRUNC、SIGN、MOD六个函数入口与`%`，沿ScalarContract推导、版本门禁、master片段提升和Worker原生绑定。DECIMAL结果固定precision/scale并在Describe前生效；直接C++整数整值变换不经DOUBLE，避免MAX/MIN或2^53以上值丢精度。MOD严格NULL、除零报错、整数最小值%-1=0；外层聚合FILTER仍能短路不应计算的错误参数。没有改来源类型、SQL标准比较、调度或共享计算。

聚焦 **7/7（55.61秒）**：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。新增Worker精确大整数/DECIMAL、NaN/Infinity、NULL/重复袋、旧版拒绝与往返；协议错误类型、固定scale及MOD发布前验收标记检查。最后仅PG模块增加DECIMAL TRUNC动态scale门禁后，受影响frontend复测 **1/1（5.91秒）**；其余6项未变制品证据复用。

最终真实resident `runs/pg-resident-jt9pgp40/numeric-functions-acceptance.json`：单机双Worker、3分区，11条组合含DECIMAL(38)极值/微小值、INT32极端scale/字面NULL、DOUBLE、正负余数、GROUP/count distinct/SUM/Join/移动窗口及FILTER短路；Describe核对DECIMAL typmod与MOD INTEGER/BIGINT OID。另验证最小BIGINT%-1全0，首/尾数据分别除零，均XX000报错且交付行数0；原始非空Q19/Q96通过。远端错误SQLSTATE仍不是PG22012，未声称完全一致。

核对预编译发现的新边界：分析期Param被owned_expr替为类型化NULL，不能把它当成固定NULL scale，否则Describe与执行精度可能分歧。已在PG导出前区分Const，动态行scale与PREPARE参数scale均明确0A000拒绝，字面NULL仍通过。动态DECIMAL scale、DOUBLE双参数TRUNC/DOUBLE MOD、其他数学及新类型继续待补。

未跑重型全仓/原始99条、物理多机或混合版本。不更新原始默认78/99、Q88延长累计79的历史验收数字；相关类型差异、固定源码与后续清单见标准设计和能力矩阵。

<a id="smallint-v21"></a>
### SMALLINT 纵向类型切片 v21

基线 `e41ca4f` 后续：追加TypeKind SmallInt=7，保留0..6编号；贯通PG INT2OID、Parquet来源发现/输出/Hash分桶、精确数值扩大/有检查缩窄、BoundPlan/执行计划/Task/ResultDescriptor编解码和Portal返回。正常LocalPlan任何位置使用SMALLINT都需v21，包含嵌套表达式；adapter、master Partial/Merge新片段与Stage叶保留版本。既有数值/聚合规则不变：同宽算术检查溢出，混合INTEGER/BIGINT提升，SUM为DECIMAL(38,0)、AVG为DOUBLE；Iceberg无16位类型，显式拒绝而不冒充int。

最终受影响范围 **11/11（72.13秒）**：worker_local_plan、iceberg_scan、catalog、result_batch、result_stream、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。新增Parquet16位发现、6000行含NULL的多批输出/Hash分桶、SMALLINT全局/分组Partial/Merge网络执行、重复文件/NULL袋与完整持久计划往返。协议覆盖v20拒绝、嵌套SMALLINT版本、字面范围、精确扩大及缩窄验收标记；没有重型全仓回归。

最终真实resident `runs/pg-resident-_ntagehu/smallint-acceptance.json`，单机双Worker、3分区，14条查询：来源极值/NULL/重复、显式CAST/NUMERIC精度、MIN/MAX/SUM/AVG/count distinct、GROUP/ROLLUP、DISTINCT/集合、异宽Join、CASE/COALESCE、MOD/SIGN、移动混合窗口、固定排序键与同宽/异宽算术。Describe的来源/MIN/MAX均OID21；原生PG int2二进制输入与返回校验-32768/32767/NULL，文本参数32768在PG端22003拒绝；缩窄、ABS最小值、同宽加法越界均报错且交付0行。外表错误改成INTEGER后拒绝映射，恢复SMALLINT后重新通过。原始非空Q19/Q96继续通过。

测试参照保留既定语义：固定DuckDB的SMALLINT_MIN%-1异常以明确NULL/0规则替代；同宽加法越界属于正确的检查错误，不改引擎去产生扩大结果；异宽字面INTEGER参照显式类型，避免DuckDB literal自适应窄化与PG int4常量混淆。未修改原始TPC-DS SQL、来源类型或比较标准，未重跑原始99条，历史78/99与延长Q88累计79不更新。

证据不覆盖物理多机、混合版本、恶意损坏Parquet、新崩溃恢复、所有浮点小数转换或SMALLINT内部表事务写入；Iceberg/Hudi等格式的类型映射未因此泛化。FLOAT/日期时间/嵌套类型、数学/算子与UDF后续仍按能力矩阵推进。

<a id="float32-v22"></a>
### REAL/FLOAT32 纵向类型切片 v22（2026-10-26）

基线 `7f39928` 后续：TypeKind追加Float=8，贯通PG OID700、Parquet FLOAT、数值类型推导/常量、原生计划/输出、SavedPlan、Task与结果。LocalPlan任何位置出现Float需v22；adapter、master新片段和Stage叶保持版本。Float转Double精确扩大；SUM/AVG为Double，MIN/MAX保持Float。既有架构和原始SQL/来源/比较规则不变，Iceberg Float写入明确拒绝。

最终受影响范围 **11/11（75.65秒）**：worker_local_plan、iceberg_scan、catalog、result_batch、result_stream、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。覆盖6000行多批Parquet输出/Hash分桶、来源发现、全局/分组Partial/Merge网络执行及重复文件/NULL，计划持久化、v21拒绝与嵌套版本检查。模块边界213文件通过，构建及差异检查通过。

真实resident `runs/pg-resident-b7qezw3j/float32-acceptance.json`：单机双Worker、3分区，10条查询包含来源/精确扩大、MIN/MAX/SUM/AVG/count distinct、分组/DISTINCT、异宽Join、CASE/COALESCE、算术、移动混合窗口、数值函数及UNION ALL。7组真实PG binary参数与4/8字节返回覆盖0.1、负零、最小次正规数、最大有限值、NaN、Infinity、NULL；有限值按binary32位比较，NaN按语义比较。Describe核对OID700/701，过大文本参数PG22003、原生缩窄溢出零行交付，错误DOUBLE来源声明拒绝并恢复。

尚未证明全Spark浮点转换/重载一致、NaN payload、物理多机、混合版本、新崩溃恢复及Float内部事务写入。原生浮点溢出Infinity与PG差异已记录。没有重型全仓或原始99条复跑；原始默认78/99、Q88延长累计79仍仅为历史制品证据。共享计算/物化CTE继续暂缓；UDF按用户确认的固定Spark机制推进，目前注册/执行契约仍未实现。

<a id="boolean-aggregates"></a>
### BOOL_AND / BOOL_OR / EVERY（2026-10-26）

基线 `9a1d955` 后续：对照固定Spark boolAggregates.scala，把BOOL_AND/EVERY降低为Min，BOOL_OR降低为Max；PG Aggref/WindowFunc函数身份保持到优化后，仅adapter自有描述替换。BOOLEAN参数/结果、namespace校验不放宽；既有LocalPlan可表达，未新增wire或版本。沿现有Partial/Merge、Gather DISTINCT/GroupingSets、typed CASE FILTER和窗口，不增加调度/优化体系。

最终受影响 **7/7（55.17秒）**：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。网络用重复来源文件、NULL和布尔组键验证全局/分组Min与Max，持久计划往返，显式要求至少两级Aggregate以确认Partial/Merge。构建、213文件模块边界、Python语法和差异检查通过。

真实resident `runs/pg-resident-2kl2vzpe/boolean-aggregate-acceptance.json`：单机双Worker、3分区、12条查询，覆盖真假/NULL、全NULL、空输入、分组、DISTINCT、FILTER（含空域）、ROLLUP、Join/HAVING、完整/累计/移动窗口、同spec混合ROW_NUMBER及空帧。Describe三项均OID16；错误INTEGER参数42883、窗口FILTER仍0A000拒绝；错误参数被FILTER排除时正常，未排除的ABS溢出在交付任何行前失败。原始非空Q19/Q96随setup通过，原始99条未复跑，历史78/99及延长Q88累计79不更新。

不宣称一般自定义聚合/UDF、多参数distinct、窗口FILTER/DISTINCT、物理多机或混合版本已实现。标准设计和矩阵已更新，布尔聚合是完整功能切片。

<a id="sql-udf-admission"></a>
### SQL UDF 准入与求值边界核对（2026-10-26，仅证据/设计）

固定Spark SQLFunctionExpression/EliminateSQLFunctionNode保留函数包装至分析与ACL结束，再执行展开的child；PG17.4 clauses.c:inline_function另检查语言/函数形状、安全调用者、proconfig、ACL、严格NULL参数覆盖、volatility及重复参数成本。当前cspark在standard_planner前validate_scope/owned_expr，用户FuncExpr尚未inline即拒绝；本地路径独立local_guard也拒绝。简单删除门禁不能证明安全内联；提前展开还需保留依赖，验证函数替换/撤权与缓存计划重用。

新增可重放resident `--case sql-udf-contract`；实际 `runs/pg-resident-tey2jqrs/sql-udf-contract.json` 通过。注册IMMUTABLE STRICT加法、IMMUTABLE非strict COALESCE及VOLATILE nextval函数，6条业务/本地调用（含类型化NULL）均0A000且无结果行；pg_sequences确认volatile函数没有消耗序列。原始非空Q19/Q96随setup通过。这个结果证明当前准入缺口及无副作用，不证明函数语义已实现，不更新TPC-DS数字。

不放宽门禁、不增加新执行链或wire。下一实现验收须包含安全函数正例、输出typmod/Describe、严格与非严格NULL、参数使用/重复求值、嵌套与递归、命名空间/ACL、CREATE OR REPLACE/撤权后的缓存失效、错误零交付与持久计划身份；原生C++及Python实现另沿已记录Spark契约推进。仅测试/设计增量，复用前一布尔聚合切片7/7运行时证据，没有重复引擎回归。

<a id="statistical-aggregates-v23"></a>
### 统计聚合与去重域 v23（2026-10-26）

基线 `2fef204` 后续：新增VAR_SAMP、VAR_POP、STDDEV_POP，VARIANCE/STDDEV为样本统计别名；四种统计（含已有STDDEV_SAMP）接单参数DISTINCT。LocalAggregateKind追加7..9，LocalPlan v23门禁/编解码、adapter类型推导与master新片段版本、Worker原生DOUBLE绑定同步；既有编号/字段布局不变。PG保留函数OID至规划，输出Describe前统一DOUBLE。分布式完整组Hash/Gather输入要求不变，所有统计拒绝scalar Partial/Merge，未用最终标量统计合并代替Spark多字段状态。

最终受影响 **7/7（56.87秒）**：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、task_protocol、local_plan。协议含新kind/四种DISTINCT往返、旧版拒绝、错误参数/结果类型/nullable与窗口DISTINCT拒绝。网络新增8组全局/分组、distinct/非distinct统计组合，重复来源文件/NULL、常量额外分组键、与COUNT DISTINCT及SUM混合；明确检查CompleteAggregate及Hash/Gather选择，持久执行计划往返。构建、213文件模块边界、Python语法、差异检查通过。

最终真实resident `runs/pg-resident-7r1d0cyv/statistical-aggregates-acceptance.json`：单机双Worker、3分区、16条组合覆盖全NULL/空组/单值、INTEGER/BIGINT/SMALLINT/REAL/DECIMAL、多个distinct域、FILTER/空过滤域、ROLLUP、Join/HAVING、完整/累计RANGE/移动ROWS窗口与同spec排名、空帧。Describe五项OID701；非数值参数42883、窗口DISTINCT/FILTER仍0A000。四函数分别验证多行NaN/Infinity报错且无行交付，单非有限值样本NULL/总体0；被FILTER排除的ABS溢出不求值，未排除时交付前报错。专项浮点参照rel_tol=1e-9、abs_tol=1e-12，原始TPC-DS规则未改。原始非空Q19/Q96随setup通过。

固定Spark CentralMomentAgg对NaN的传播、legacy单行开关及多字段合并未迁移；沿既有固定DuckDB原生统计语义，不能声称完整Spark一致。未验证全部浮点极值/消减误差界、物理多机、混合版本或新恢复场景。旧resident脚本对应准入断言已更新，但没有运行完整resident生命周期脚本、重型全仓或原始99条；历史默认78/99、延长Q88累计79不更新。共享计算/物化CTE仍暂缓。

<a id="local-top-k-v24"></a>
### 分区候选 Top-K 与全局 Sort/Limit v24（2026-10-26）

基线 `77a9966` 后续：master按固定Spark TakeOrdered策略匹配直接单消费者Sort→有限Limit，安全计算K=limit+offset。RelationalOptimizerOptions增加top_k_threshold（默认2147483632，0关闭）；已证明Single、无限LIMIT、加法溢出或达到阈值回退。LocalPlan v24新增Partition LocalTopK=28，复用sort_keys/limit字段且禁止offset；原Sort/Limit继续Global。Preserve候选Dataset→Gather→最终Sort+Limit/Offset沿既有RDD/Stage/Task，Worker原生LogicalOrder/LogicalLimit交DuckDB优化，无新调度/缓存/SQL执行通路。

GlobalTopK编译绑定只声明融合后Limit结果，记录fused_sort/local_top_k，物理候选没有logical_node，不声称完整Sort行袋；被融合Sort及其完整结果identity alias不再提供物理绑定。原BoundPlan/字段/来源不变。候选含LocalTopK的片段不满足旧AQE行袋coalesce契约而明确拒绝；其他AQE规则不变，共享计算/物化CTE未开放。

最终受影响 **10/10（59.57秒）**：worker_local_plan、stage_statistics、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。网络6组开/关对照（12次执行），600行多来源/重复文件、Unicode/NULL、多排序方向、OFFSET超总行数、LIMIT0、上限超过输入、全空文件；按row_number位置比较完整行序列，保留最终一Task全局Sort，检查候选K与v24、计划持久化、cached BoundPlan不变。规划反例验证LIMIT ALL、加法溢出、等阈值、已证明Single回退。协议覆盖旧版拒绝、无/超界K、offset、无排序键、错误schema/表达式；AQE候选拒绝新增专项。Sort多消费者保护有引用计数实现，本批未增加共享计算运行时案例。

最终真实resident `runs/pg-resident-vtgm5yo0/top-k-acceptance.json`：单机双Worker、3分区、12条查询，排序NULL/重复/空输入、聚合、DISTINCT、Hash Join、UNION ALL、内部Limit子查询、DECIMAL、OFFSET-only；同一PREPARE三组参数（正常/0/超行数），上游投影及排序键ABS溢出均零行交付。原始非空Q19/Q96随setup通过。初始新测试夹具的DuckDB别名缺AS与重复输出名已修正；未修改原始TPC-DS。typed_execution迭代预跑66.40秒，扩展后的测试超时由60改90；移除两个重复排序场景后最终45.97秒，结果判据未放宽。构建、213文件模块边界、Python语法与差异检查通过。

证据不证明实测网络字节/吞吐提升、固定并列代表、一般全局排序属性满足、穿越Project的Top-K、已排序输入快路径、内存上限/溢写、物理多机、混合版本或新故障恢复。最终仍Gather；这是有限候选裁剪，不是完整分布式排序。未跑重型全仓/原始99条，历史78/99与延长Q88累计79不更新。

<a id="date-extract-v25"></a>
### DATE 九字段 EXTRACT v25（2026-10-26）

基线 `3bb09d2` 后续：PG直接DATE重载EXTRACT（含COERCE_SQL_SYNTAX及限定函数调用）转自有date_extract，接year/month/day/quarter/doy/dow/isodow/week/isoyear。字段固定文字（大小写不敏感）或字面NULL，结果INTEGER/Describe OID23；动态行/Param字段、epoch、非DATE及PG DATE_PART SQL→TIMESTAMP别名仍拒绝。ScalarContract最低v25，现有Scalar布局、master递归版本提升、Task/SavedPlan沿用，没有新增计划/调度链。

按固定Spark GetDateField对照整数类型和ISO周字段，同时保留PG具体边界：DOW周日0、ISODOW周一1；year/isoyear原生结果≤0减1以保持无公元0年。严格NULL优先；非有限DATE原生CASE明确报错，requires_acceptance保留发布前求值，不让后续Top-K隐藏错误。来源类型与原始TPC-DS标准不变。EXTRACT展开自有描述前检查PG函数ACL，普通与已准备语句均验证撤权/恢复。

最终受影响 **8/8（60.29秒）**：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。新增协议字段白名单/错误类型与动态字段、旧版本拒绝及往返，Worker九字段闰年/ISO边界/NULL/重复/BC原生结果；随后仅增加直接Worker NULL字段/NULL日期两项覆盖（防仅依赖PG折叠），受影响worker_local_plan复测 **1/1（1.79秒）**，运行时制品未变，其余证据复用。构建、213文件模块边界、Python语法与差异检查通过。

最终真实resident `runs/pg-resident-v2j1wdkf/date-extract-acceptance.json`：单机双Worker、3分区、11条组合，年份1/9999、1900非闰年与2000/2024闰年、ISO跨年、NULL/重复，聚合Partial/Merge与count distinct完整组、ROLLUP、Join、DISTINCT/TopK、DATE按天运算、混合移动窗口、UNION ALL。九字段Describe全OID23；固定NULL字段、DATE参数正常/NULL、空输入；epoch、动态/Param字段和DATE_PART路径明确拒绝。源infinity/-infinity完整输出及LIMIT1均零行报错，排除非有限值后正常，NULL字段优先。源BC1/BC2的年/ISO年按已知值核对，无来源改型。cspark_reader下撤销extract EXECUTE后普通及PREPARE EXECUTE均42501且无行，恢复后同一预编译语句重新通过，PG日志保留证据。原始非空Q19/Q96随setup通过。

仍不声称Spark所有日期语义/完整历史历法/全范围误差已迁移；PG NUMERIC→INTEGER、星期及BC年接口差异已记录。时间戳/interval/时区、其他字段、通用日期CAST及一般UDF未因此开放，其他标量函数的权限覆盖未由本专项证明。未跑重型全仓/原始99条、物理多机、混合版本或新故障恢复；历史78/99与延长Q88累计79不更新，共享计算/物化CTE继续暂缓。

<a id="function-acl-portal-v2"></a>
### 原始函数 EXECUTE 权限与 PG Portal ABI 2（2026-10-26）

基线 `a057b75` 后续的实际缺口：旧制品 `runs/pg-resident-qefy8ld8/builtin-permission-probe-acceptance.json` 中，14个函数签名只有EXTRACT会在撤权后拒绝；另外13个签名的普通/已准备查询仍返回行。覆盖标量LOWER/ABS、SUM/AVG/BOOL_AND/VAR_POP/COUNT、ROW_NUMBER、整数加法/除法/IN底层比较、CAST和LIKE。不能只检查转换后的PG树：整数除法已采用DOUBLE，AVG等也会降低为不同自有表达式。

PG Query增加原始OID List和捕获标记，各原始嵌套Query在归一化前分别捕获，再合并入外层；PlannedStmt携带列表，每次Portal适配用GetUserId/ACL_EXECUTE重新检查。INSERT SELECT合并外围身份，DECLARE CURSOR内部已分析SELECT进入同一converter；缺少捕获标记拒绝，不从已优化树补造。元数据仅在PG私有结构，不进入C++计划/协议，LocalPlan仍v25。Query/PlannedStmt自动copy/read/out/equal生成支持，jumble忽略权限字段；Portal ABI 2、bootstrap/deploy/console检查同步。只迁移声明入口的函数执行权限，不宣称PG内部transition/final或object-access审计插件语义完整。

固定PG17.4原包SHA c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7，最终补丁SHA 1eca0378c508a13611f01ceacf69cc58546b20eb37b13d470592655d6fe767a7。从干净固定原包重放并独立构建 `.deps/pg-function-acl`，CMake及libpq均切到该目录；旧 `.deps/pg-internal` ABI1保留。旧依赖init在创建部署目录前拒绝，新模块用ABI2头文件编译；未验证强制跨ABI装载旧模块/旧数据目录，混合部署不支持。旧运行目录不覆盖，需新frontend目录。

最终专项 `runs/pg-resident-9mel7_xv/builtin-permissions-acceptance.json`：单机双Worker、3分区，14签名普通/已准备28次撤权检查全42501、零行，授权恢复后同一预编译语句通过；4组实现函数撤权不误伤原查询/嵌套已准备查询，而显式请求对应函数仍拒绝。嵌套FROM、单引用CTE与标量子查询保留LOWER授权；游标整数除法正常FETCH 0/0.5，撤权LOWER后DECLARE拒绝。创建并deparse视图，实际验证非空OID List的Query序列化/反序列化；UDF和共享计算没有开放。原始非空Q19/Q96随setup通过。

受影响前端范围 **13/13累计通过**，不是一次单跑全绿：pg_resident_catalog、pg_internal、pg_bound_plan、pg_relational、pg_aggregation、catalog_frontend、pg_gateway、pg_adapter、pg_custom_scan、frontend、pg_private_session首次11项通过；console_resident最初因仍只认ABI1在预检退出，修正为ABI2后 **8.82秒通过**。长pg_resident首次触及120秒预算，检查日志确认持续推进并清理超时遗留PG；预算调300秒不删步骤。后续暴露旧INTERSECT/EXCEPT/ROW_NUMBER拒绝断言，已改为实际行袋/排名范围验证；再发现DECLARE包装未捕获元数据的真实回退，已修复分析入口并先加游标专项。最终完整pg_resident **193.65秒通过**，证据 `runs/pg-resident-fbahrxyg`，含普通/Extended参数、认证与表权限、游标、取消/超时、真实Worker替换、主路径AQE/恢复。execution-path.json记录420个Portal starts、业务executor_entries=0、custom_scan_plans=0。其余已通过范围的运行路径未因最后DECLARE分支修复改变，复用对应证据，未重复全范围。构建、Python语法、213文件模块边界与差异检查通过。

这是优化前准入与每Portal重检，声明调用即便后续被消去仍保留授权要求；不宣称PG Executor对死分支/折叠常量的检查时机完全相同，也不新增运行中Portal中途撤权取消语义。一般UDF替换/缓存依赖契约仍未实现，物理多机、强制混合ABI、其他审计插件未验证。没有重型全仓或原始TPC-DS99复跑，历史默认78/99与Q88延长累计79不更新，原始SQL/来源类型/比较规则不变。


<a id="date-part-alias"></a>
### DATE_PART DATE 别名归一化（2026-10-26）

基线091f3a0。PG17.4 `src/backend/catalog/system_functions.sql` 的 date_part(text,date) 为STRICT/IMMUTABLE SQL包装，先转TIMESTAMP。adapter仅识别pg_catalog精确TEXT/DATE重载，归一为原EXTRACT加FLOAT8转换；ABI2已在此前捕获原始函数身份，每Portal仍检查date_part权限，生成的extract不成为额外权限要求。沿现有v25 ScalarContract/native DATE提取，不新增协议/调度/UDF框架。DOUBLE/OID701保留；九字段、严格NULL、无0年与ISO年、非有限报错沿用现有DATE边界，不据此宣称Spark日期全域兼容。

受影响Ctest 6/6（8.32秒）：pg_adapter、bound_plan、frontend、native_plan、task_protocol、local_plan；213文件模块边界与差异检查通过。首轮DATE提取专项通过；扩充别名Describe/BC/参数/权限后，曾因测试中两个未命名date_part输出撞名触发现有重复输出名门禁，测试显式命名后重验；重复输出名支持仍为独立缺口，未在本切片改动字段身份体系。

最终单机双Worker/3分区resident通过，证据 `runs/pg-resident-1twv6b5x/date-extract-acceptance.json`：原11条EXTRACT组合、DATE_PART九字段非空/NULL/重复日期、DOUBLE Describe、BC/ISO年、DATE预编译NULL参数、非有限零交付；普通及已准备撤权均42501/零行，授权恢复，EXTRACT撤权不误伤别名。原始99条未运行，历史默认78/99、延长Q88累计79不更新。动态字段、epoch、TIMESTAMP/interval、一般SQL UDF、共享计算继续未开放。


<a id="null-safe-equality-v26"></a>
### NULL安全比较 LocalPlan v26（2026-10-26）

基线699f213。固定Spark commit29434ea766b0fc3c3bf6eaadb43a8f931133649e [EqualNullSafe](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/predicates.scala)及PG17.4 execExprInterp.c EEOP_DISTINCT：两NULL相同，单NULL不同，其他使用普通相等；结果不为NULL。PG DistinctExpr精确内置等号映射distinct_from标量，NOT沿已有表达式；normalize重新绑定子类型变化后仍保留DistinctExpr标签。ABI2捕获原始比较函数权限。共享比较推导沿现有DECIMAL精度/浮点公共域，不以DOUBLE代替精确数。

Worker绑定原生BoundComparisonExpression/COMPARE_DISTINCT_FROM；两个参数各出现一次，没有CASE重复求值。ScalarContract要求v26，字段布局不变，旧版本/错误nullable拒绝；master嵌套版本提升沿现有路径。NULL安全Join没有被普通等值Join错误接管，当前走右广播NestedLoop；不是Spark NULL安全HashJoin键优化的完成证据。

最终受影响8/8（62.82秒）通过：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。Worker原生12行真值表含重复、协议roundtrip/v25拒绝/错误nullable门禁通过；真实单机双Worker/3分区专项 `runs/pg-resident-rsxiz4cw/null-safe-equality-acceptance.json` 12条组合、NULL参数、INTEGER溢出与MOD零除零交付、原始等号普通/缓存撤权均通过。首轮12条组合及参数通过后，原本用于错误验证的DOUBLE除零未报错；独立确认当前采用DOUBLE返回Infinity，该断言无效，改为明确的INTEGER溢出与MOD零除，不改执行语义。模块边界213文件、Python语法及差异预检通过。未跑重型全仓或原始99，原SQL/来源类型/比较标准、共享计算边界不变。


<a id="boolean-tests"></a>
### 布尔真值测试（2026-10-26）

基线a82f488。固定Spark commit29434ea766b0fc3c3bf6eaadb43a8f931133649e [AstBuilder.visitPredicated](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/parser/AstBuilder.scala)的TRUE/FALSE测试降低为EqualNullSafe与NOT；PG17.4 execExprInterp.c EEOP_BOOLTEST核对相同NULL规则。adapter将IS [NOT] TRUE/FALSE表达为v26 distinct_from及NOT，IS [NOT] UNKNOWN为已有NULL检查，BOOLEAN输入/结果NOT NULL不变。操作数仅出现一次，未增加协议字段、调度或UDF框架。ABI2原始权限元数据保留，生成比较不额外要求booleq权限，显式等号仍检查。

首轮真实单机双Worker/3分区15条组合、NULL/true/false三种准备参数、六种可失败参数及权限专项通过。追加Describe六列OID16及非BOOLEAN输入42804后，最终真实resident通过，证据 `runs/pg-resident-porohz7e/boolean-tests-acceptance.json`。受影响前端4/4（40.40秒）通过：pg_internal、pg_bound_plan、pg_adapter、frontend。组合覆盖重复/NULL来源、六种Filter、GROUP/ROLLUP/COUNT DISTINCT、Join、窗口、TopK、嵌套及空布尔聚合。六种MOD零除均需明确division by zero且零行，避免只用任意错误或无效DOUBLE除零断言。构建、Python语法、213文件模块边界与差异预检通过。重型全仓及原始TPC-DS99未跑，历史默认78/99、延长Q88累计79不更新；共享计算/物化CTE继续暂缓。


<a id="text-padding-v27"></a>
### 文本LPAD/RPAD LocalPlan v27（2026-10-26）

基线35f996b。固定Spark4.0.1 StringLPad/StringRPad与[UTF8String.lpad/rpad](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/common/unsafe/src/main/java/org/apache/spark/unsafe/types/UTF8String.java)、PG17.4 oracle_compat.c：默认空格，Unicode码点截断/重复填充、严格NULL、非正长度为空、空填充仅截断。固定DuckDB1.4.3 [pad.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/string/pad.cpp)在空填充需补足时抛Insufficient padding；实际已复现，不能直接透传。

共享ScalarContract TextPad要求v27，检查VARCHAR/整数/可选VARCHAR，长度显式转INTEGER；adapter只允许pg_catalog内置lpad/rpad文本函数，2/3参数的原始权限仍由ABI2检查。Worker使用BoundCase/native left/lpad/rpad，先严格NULL、空填充截断，再按PG UTF8 4*len+4<=0x3fffffff检查非空填充目标，超268435454明确失败。该界为保留PG现有函数机制，区别于Spark实际字节数组限制；BINARY填充、一般UDF和共享计算未开放。requires_acceptance防下游Limit/TopK吞错误；原Scalar/Task/SavedPlan字段不变，旧v26拒绝新表达式。

首轮真实resident9条组合、Unicode码点/combining字符、NULL/重复、默认/空填充、INT_MIN负长度、INT_MAX空填充无需巨量分配、五组准备参数及四个函数签名普通/缓存撤权通过。随后增加超大非空填充分配门禁与Describe检查；最终受影响8/8（58.01秒）通过：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。最终单机双Worker/3分区resident通过，证据 `runs/pg-resident-k66sfbl7/text-padding-acceptance.json`，含两列OID25、过大非空填充即使LIMIT1仍错误零交付。Worker增加20列长度/左右/空填充交叉验证；codec新增往返、旧版本拒绝与长度类型错误。构建、Python语法、213文件模块边界与差异预检通过。未跑重型全仓或原始99，历史默认78/99、Q88延长累计79不更新；原始SQL/来源类型/比较规则不变。


<a id="null-if-v28"></a>
### NULLIF LocalPlan v28（2026-10-26）

基线50cec49。固定Spark4.0.1 [NullIf](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/nullExpressions.scala)默认With(left)复用，也有inline配置；不以本切片宣称通用With已迁移。PG17.4 EEOP_NULLIF的保留执行节点先求值两参数、相等返回NULL，否则第一值；clauses.c T_NullIfExpr对任一字面NULL参数可先折叠为第一参数，实测NULLIF(NULL,mod(1,id-id))返回NULL，保留该原生优化规则。错误门禁另用行相关CASE可空首参，不能以无效的常量NULL用例宣称执行期错误。

adapter白名单内置等号的NullIfExpr映射null_if Scalar；normalize重新绑定后恢复NullIf标签、第一参数类型/结果排序规则及比较排序规则。首轮因重新使用布尔等号元数据导致文本结果InvalidOid被C排序规则门禁拒绝，已修正元数据，不绕过门禁。共享推导检查可比较类型，返回第一自有参数类型、nullable=true；混合比较公共域沿已有精确规则，不把比较域当返回类型。Scalar最低v28，旧v27拒绝，协议字段/Task/SavedPlan不变，ABI2保留原始比较函数权限。

Worker直接绑定固定本地BoundFunctionExpression，两个原生参数各一份；固定DuckDB DefaultCast/Equals在已求值向量比较，复制第一原向量后独立调整结果有效位，避免污染输入/兄弟输出。SPECIAL_HANDLING保留右NULL时左值，CAN_THROW与requires_acceptance覆盖比较域及子表达式错误。无用户注册、动态loader、代码/PG OID/函数指针协议字段，未引入通用UDF或共享Dataset/CTE。

开发期Worker/codec专项已通过，含5000行跨chunk、混合整数宽度、常量向量和兄弟有效位；真实resident覆盖14条组合与类型，首次数值断言误按DOUBLE文本1/1.0比较，改为同值十进制比较，未改原始TPC-DS标准。最终受影响8/8（61.32秒）通过：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。最终单机双Worker/3分区resident通过，证据 `runs/pg-resident-iz3dkrqg/null-if-acceptance.json`，含14条组合、7列Describe OID23/25/16/1082/701/21/700、NULL参数、行相关可空首参错误/左参错误零交付和原始比较函数普通/缓存撤权。构建、Python语法、213文件模块边界/差异预检通过；不跑重型全仓或原始99，历史默认78/99与延长Q88累计79不更新。


<a id="extrema-v29"></a>
### 行内GREATEST/LEAST LocalPlan v29（2026-10-26）

基线4f444f3。固定Spark4.0.1 [Greatest/Least](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala)、PG17.4 transformMinMaxExpr/EEOP_MINMAX、固定DuckDB1.4.3 [least.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/generic/least.cpp)：忽略NULL、全NULL返回NULL，结果nullable为参数AND。保留PG单参数语法，与Spark最少2参数不同。

adapter MinMaxExpr转greatest/least Scalar；division改变参数类型后重选PG共同类型/显式转换，C排序规则门禁不变。共享Extremum沿已有数值共同域，非数值要求同型；各参数显式转结果类型，保持DECIMAL<=38检查，不退DOUBLE。Scalar要求v29，wire字段/Task/SavedPlan沿用；Worker复用原有FunctionBinder/native函数，没有新调度或UDF层。requires_acceptance=true保留参数/转换失败；不是关系聚合MIN/MAX或分布式策略。

真实单机双Worker/3分区 `runs/pg-resident-fqm8ossn/extrema-acceptance.json` 已通过13条组合、7列Describe OID20/25/16/1082/701/21/700、两个参数绑定、两种MOD错误及两种精确DECIMAL超域在LIMIT1前零交付；GREATEST不误要求int4gt实现权限，显式用户>仍42501。组合含所有当前标量类型、全NULL/部分NULL/单参数、NaN/Infinity/次正规REAL扩大为DOUBLE、GROUP/ROLLUP/COUNT DISTINCT/SUM/Join/窗口/TopK。此专项浮点文本比较rel_tol=1e-12、abs_tol=0，NaN单独判断；原始TPC-DS比较标准不变。Worker增加5000行跨chunk/混合宽度/常量向量与全NULL验证；codec验证AND-nullability、往返及旧v28拒绝。最终受影响8/8（65.44秒）通过：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。构建、Python语法、213文件模块边界及差异预检通过；未跑重型全仓或原始99，历史默认78/99与延长Q88累计79不更新，共享计算/物化CTE继续暂缓。


<a id="concat-ws-v30"></a>
### CONCAT_WS文本域 LocalPlan v30（2026-10-26）

基线3e515e7。固定Spark4.0.1 [ConcatWs](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/stringExpressions.scala)、PG17.4 varlena.c text_concat_ws/concat_internal、固定DuckDB1.4.3 [concat_ws.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/scalar/string/concat_ws.cpp)：分隔符NULL才NULL，内容NULL跳过，空串保留并参与分隔。shared nullable仅取第一参数，所有参数仍要求VARCHAR，不增加一般any→text转换。

实际首轮PG拒绝concat_ws(text)绑定42883；为覆盖Spark仅分隔符形式，在现有managed frontend bootstrap事务中增加精确pg_catalog.concat_ws(text)，LANGUAGE internal STABLE PARALLEL SAFE复用固定text_concat_ws，不替换原多参数函数。内部concat_internal对PG_NARGS=1、argidx=1的空循环返回空串，NULL分隔符入口先返回NULL，已用本地PG调用验证。新frontend.json记录builtin_compatibility_revision=1；旧部署目录保留，不自动修改/重注册，需初始化新frontend。核心ABI2、PG补丁/依赖不变。一般SQL UDF/动态loader没有开放。

adapter白名单concat_ws并把UNKNOWN文字/NULL沿已有concat机制转TEXT，VARIADIC数组和数值内容继续门禁。Scalar契约最低v30，1–10000参数；原字段/Task/SavedPlan不变。Worker原生FunctionBinder，只有分隔符时补任务内typed NULL内容满足DuckDB最少2参数，公开wire仍1参数。requires_acceptance=true保留参数错误，即使NULL分隔符也不能吞掉要求求值的负SUBSTRING错误。

最终单机双Worker/3分区专项 `runs/pg-resident-jqusdyvi/concat-ws-acceptance.json` 通过10条组合、2列OID25、5组准备参数、NULL/非NULL分隔符下错误零交付、原多参数与新增单参数重载普通/缓存共4次撤权42501及授权恢复；撤单参数不误伤原多参数签名。纯PG单参数调用返回空串/NULL，部署revision记录正确。组合含Unicode/combining、空串/重复、GROUP/ROLLUP/COUNT DISTINCT/SUM/Join/窗口/TopK及LPAD/NULLIF组合；数值、VARIADIC数组反例仍0A000零行。Worker增加5000行跨chunk动态分隔符、NULL内容/空串/常量/单参数交叉验证，codec验证分隔符NULL性、往返与旧v29拒绝。最终受影响11/11（109.53秒）通过：worker_local_plan、console_resident、pg_resident_catalog、pg_internal、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。增加的三项前端/console验收覆盖bootstrap注册影响；原Portal生命周期/核心ABI路径未改，不重复ABI2已验证的完整resident生命周期。构建、Python语法、213文件模块边界及差异预检通过；无重型全仓或原始99复跑，历史默认78/99、Q88延长累计79不更新，来源类型/比较标准/共享CTE边界不变。


<a id="null-safe-hash-join"></a>
### NULL安全Join键（2026-10-26，无新wire版本）

基线0273c19。固定Spark4.0.1 [ExtractEquiJoinKeys](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/planning/patterns.scala)将EqualNullSafe提取为coalesce默认值+isnull两组等值键，避免NULL/默认值混同。cspark既有ParquetOutputWriter对所有行调用固定DuckDB1.4.3 VectorOperations::Hash且不排除NULL，Worker原生LogicalComparisonJoin支持COMPARE_NOT_DISTINCT_FROM；故保留同型原始可空Hash键及完整原始谓词，利用任务内原生NULL安全条件，不引入新哨兵列/RDD/调度或并行优化器。不宣称Spark全部计算键/多列分布键提取算法迁移。

equi_join_keys仅扩展规范not(distinct_from(不同侧同型直接列))，反向键正规为child0/1；AND可取一对键而保留全部残余，IS DISTINCT FROM/OR/CAST/同侧字段均不误取。既有master Auto/Shuffle选两侧Hash，显式BroadcastRight保持广播；Worker直接把NOT+DISTINCT绑定原生NOT DISTINCT比较，供DuckDB本地Join提取，最终本地物理算法仍由DuckDB决定。沿v26谓词/现有InnerJoin/Hash wire，没有新版本。外连接/Semi/Anti分布、计算键投影、复合分布键和专用NULL偏斜AQE仍未扩展。

最终真实单机双Worker/3分区 `runs/pg-resident-qt3wyqj2/null-safe-equality-acceptance.json`：23条组合与12组PG编译BoundPlan→C++实际Exchange检查通过；同型直接列覆盖INTEGER/SMALLINT/REAL/DOUBLE/DECIMAL两域/BOOLEAN/DATE/VARCHAR，REAL含NaN/Infinity/正负零/次正规数。Auto/Shuffle确有2个Hash Exchange，显式Broadcast与IS DISTINCT FROM fallback保持1个Broadcast；NULL/重复、反向键、多条件普通相等、残余/OR/外连接、窗口/TopK、参数、错误零交付和原始函数权限保持。实际计划文件附在专项JSON，未只用决策类名证明分布选择。

C++网络专项增加6种Auto/Shuffle/Broadcast×非空/空右输入，重复来源、NULL键/NULL第二条件、真实0键及非等值残余、来源字段身份和SavedPlan往返；BoundPlan负例覆盖反向键、IS DISTINCT FROM、OR与CAST。最终受影响10/10（70.21秒）通过：worker_local_plan、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry。新增6种网络执行在typed_execution内全部通过，未提高90秒预算；原生NOT绑定也影响布尔真值测试，追加最终resident boolean-tests通过，证据 `runs/pg-resident-l2fcuq8e/boolean-tests-acceptance.json`（15条组合、三种参数真值表、六种错误零交付及权限）。其余已覆盖检查未重复。模块边界213文件、构建/Python语法/差异预检通过；无吞吐或物理多机结论，没有重型全仓或原始TPC-DS99复跑，历史默认78/99与延长Q88累计79不更新，原SQL/来源类型/比较标准/共享CTE边界不变。


<a id="computed-join-keys"></a>
### 安全计算Join键投影（2026-10-26，无新wire版本）

基线567be92。固定Spark4.0.1 ExtractEquiJoinKeys允许各自在单侧计算的键， [ShuffleExchangeExec.prepareShuffleDependency](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)以投影计算HashPartitioning.partitionIdExpression。cspark现有Hash端口使用稳定字段，故在原bounded关系规则批次加入project_join_keys：InnerJoin尚无直接等值键、整个谓词通过既有可失败检查、候选键各有单侧引用且同型时，用已有Project发布私有键，原比较改引用私有属性。保留普通/NULL安全匹配和其他残余；无新协议/调度/表达式系统。

原节点ID与本批私有节点ID保留，避免复用已退休别名；原字段/最终公开Schema/来源不变，私有字段用空闲ID和名称。Project参加原有裁剪/合并及max_passes/max_changes预算；证明超预算时不改原Join，输入BoundPlan保持只读，稳定优化幂等。首次单测误假设两侧Project固定4列，右侧原键只供计算后可合法不再输出，已改为检查私有键ID/类型与公开Schema，不禁止正确裁剪；增加退休identity节点999与私有节点不冲突验证。该测试新增时一次编译误用未导出的column测试助手，改为既有BoundExpression构造，非环境问题。

保守保持错误边界：可失败CAST/算术/残余不由此规则提前。真实PG会把部分普通窄化CAST放在已有输入Project并形成直接键，该原边界仍可Hash；不能按SQL字面断言其一定fallback。NULL安全窄化CAST若仍在Join谓词则不移动；C++反例也验证不触发新规则。LEFT/LOWER/COALESCE及已证明扩宽CAST正例，不代表所有Spark键规则、异常顺序、外连接计算键、复合分布键或共享计算已迁移。

最终单机双Worker/3分区 `runs/pg-resident-gyvghu2r/computed-join-acceptance.json`：9条查询与16组PG编译实际Exchange检查通过，含Auto两侧Hash、显式Broadcast、普通/NULL安全计算键、Unicode/NULL/重复/残余、扩宽与原投影窄化、未移动窄化/OR及可失败残余错误零交付。C++网络专项新增普通/NULL安全×空/非空右侧×Auto/Broadcast共8组，重复来源与非等值残余、隐藏键不泄漏公开Schema、SavedPlan往返；BoundPlan验证幂等、关闭优化器、身份别名和可失败拒绝。最终受影响10/10（71.00秒）通过：worker_local_plan、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；8组新增网络执行均通过，未调整90秒预算。构建/Python语法、213文件模块边界/差异预检通过；无重型全仓或原始99复跑，历史默认78/99、延长Q88累计79不更新，源类型/比较标准/共享CTE边界不变。

<a id="count-arity-contract"></a>
### 多参数COUNT契约核对（2026-10-26，设计/反例，非功能交付）

在d44b060上核对固定Spark Count.scala及现有PG→adapter→LocalAggregate调用链：多参数签名在PG绑定拒绝，单ROW包装不能绕过标量类型门禁。增加resident `--case count-arity-contract`，实际检查普通/去重双参数42883、普通/去重ROW参数0A000，均零行；显式别名单参数COUNT/COUNT DISTINCT仍正确；无别名并列COUNT另暴露重复输出名拒绝，已独立记录，未静默改名。六行含重复及各位置NULL的独立域对照，tuple DISTINCT为5，按所有参数非NULL计数为3、去重为2，证明不可将ROW直接替换成Spark多参数Count。

设计已写入标准设计multi-argument-count-contract：需要兼容签名、参数向量及wire、完整组去重域和NULL/FILTER隔离端到端实现。本批不开放门禁、不改协议或运行时，不将反例验收计作COUNT新能力；原始99不复跑。专项通过，产物runs/pg-resident-4u2pya0m/count-arity-contract.json；Python编译及差异检查通过。运行时未变，不重复引擎回归。首次开发运行在无别名并列COUNT处失败，属于真实兼容缺口，不是环境故障；最终测试保留此反例。

<a id="duplicate-result-labels"></a>
### PG重复结果标签（2026-10-26）

目标：修复1fc8005复现的无别名并列COUNT拒绝，允许常量默认名、显式同名输出和算子组合，保持PG标签、字段身份和内部文件唯一名边界。

实现：GraphAdapter仅在最终投影对重复内部名称去重，避让已有生成前缀；Portal按PG原始非resjunk目标列表恢复展示标签，宽度守卫，类型仍沿转换Schema。无新协议/公共类型，源Schema校验及gateway内部结果描述相等检查保持。具体契约见标准设计duplicate-result-labels；独立BoundPlan不携带原SQL显示名。

测试：adapter覆盖同名/生成名碰撞、字段ID和codec重放；resident新duplicate-labels覆盖10条SQL的简单查询、Statement/Portal Describe和扩展协议执行，含默认count/?column?、异型/Unicode、空结果、Join、子查询、UNION、窗口、Sort/Limit；另测游标、可失败表达式零交付和两种歧义引用42702。首次扩展协议测试在隐式事务Sync后尝试执行已清理Portal而报34000，已将需要跨Sync的测试置于显式只读事务；这是测试生命周期错误，非引擎失败。最终受影响CTest 7/7通过（234.36秒）：pg_resident_catalog、pg_resident、pg_gateway、pg_adapter、bound_plan、frontend、task_protocol；完整resident 190.55秒。专项产物runs/pg-resident-jym83pjq/duplicate-labels-acceptance.json（10条/三种Describe一致、游标/错误/歧义检查）；count-arity-contract复验产物runs/pg-resident-wvkijnmw/count-arity-contract.json，反例仍保持拒绝，重复单参数COUNT已通过。模块边界213文件、Python编译、差异检查通过。未跑原始99或重型全仓回归；未证明一般C++显示标签协议/物理多机/Spark完全兼容。

<a id="multi-count-v31"></a>
### 多参数COUNT v31（2026-10-26）

目标：实现普通/去重多参数Count，补齐1fc8005记录的签名及参数向量缺口，保持原PG/C++/DuckDB职责与单ROW语义。

实现：LocalAggregate尾部参数向量和v31编解码/校验；GraphAdapter多参数状态及FILTER降低；优化器保留每参数引用，master禁止旧scalar partial/merge并沿完整组Hash/Gather；Worker原生row配合任意参数NULL→整tuple NULL，再COUNT/DISTINCT。元组只在任务内使用，不新增公共类型或调度器。fresh managed frontend兼容revision2新增count("any",VARIADIC "any")及拒绝PG Executor的transition入口，原count单参数/星号签名不动，核心ABI2未变。

开发发现并修正：最初固定参数数过多导致双参数仍42883；codec Reader版本上限遗漏导致31解码失败；native row绑定需使用既有RunFunctionInTransaction；过大向量codec反例需捕获网络解析异常。真实DISTINCT+FILTER会让PG提前Project可失败参数，已在PG规范化阶段将多参数FILTER降低为typed CASE，保留组域/其他聚合。ACL首次测试使用未在master授权的角色，被frontend角色门禁拒绝；改用现有已授权cspark_reader，未放宽授权规则。这些分别为实现/测试错误，非依赖bootstrap故障；不隐藏失败或修改原始SQL比较标准。

聚焦开发：local_plan/worker_local_plan 2/2通过（2.21秒）；Worker用5000行、多chunk、异型/NULL/重复及独立COUNT(*)/单参域。真实resident 29条SQL组合、外参NULL、OID20、原始聚合EXECUTE撤权及缓存、PG Executor/窗口拒绝均通过，产物runs/pg-resident-envq6h1c/multi-count-acceptance.json。标准设计、协议、能力矩阵和当前状态已同步；最终受影响CTest 13/13通过（289.71秒）：local_plan、worker_local_plan、dataset、pg_adapter、pg_gateway、typed_execution、bound_plan、frontend、native_plan、task_protocol、scheduler_retry、pg_resident、pg_resident_catalog；完整resident188.75秒、typed_execution51.44秒。单ROW门禁复验通过，产物runs/pg-resident-c_msqpjf/count-arity-contract.json；模块边界213文件、Python编译及差异检查通过。最终摘要runs/multi-count-validation/summary.json固定制品摘要并区分专项/范围结果。原始99/重型全仓回归未跑，向量partial/merge、窗口、Expand优化、一般STRUCT/共享CTE仍未开放。

<a id="window-multi-count-v32"></a>
### 窗口多参数COUNT v32（2026-10-26）

目标：将v31参数向量接入既有窗口，保留完整输入域和旧版窗口门禁，不引入新的分布/调度语义。

实现：PG WindowFunc对Count接受多参数；GraphAdapter建立窗口Count向量并提升v32；LocalPlan/codec支持v32沿用v31布局，窗口向量最低32；master新造片段保留窗口最低版本。Worker复用v31 bound_aggregate与原LogicalWindow，生产Worker执行代码无需改动。已有full/cumulative/moving frame与mixed ranking契约保持，函数注册revision2和核心ABI2不变。固定Spark CheckAnalysis/Analyzer分别拒绝窗口DISTINCT/FILTER，继续维持相同拒绝方向。

测试修正：复查发现7348cc2新增协议夹具的Schema只有1列却使用schema[1]，属测试越界；本批改为有效列引用并以at(0)明确边界，重新验证旧v31向量及新v32窗口反例。该错误不影响独立Worker5000行或真实resident专项，但原协议测试绿灯不足以排除此问题，已记录纠正。

开发聚焦：协议通过；Worker5000行、6种场景（完整/累计ROWS/RANGE、移动、尾部空帧、空输入）通过；真实resident33条SQL组合及NULL准备参数、撤权缓存、未过滤错误零交付、窗口DISTINCT/FILTER拒绝通过，产物runs/pg-resident-webk79yg/window-multi-count-acceptance.json。typed_execution当时意图追加4组完整域/空输入/重复文件及保存计划验证（后续复查发现该分支未触发，不能作为已执行证据；见multi-count-partial-merge纠正）。最终受影响CTest 13/13通过（299.64秒）：local_plan、worker_local_plan、dataset、pg_adapter、pg_gateway、typed_execution、bound_plan、frontend、native_plan、task_protocol、scheduler_retry、pg_resident、pg_resident_catalog；完整resident195.43秒、typed_execution53.70秒（原90秒预算保持）。模块边界213文件、Python编译、差异检查通过，摘要runs/window-multi-count-validation/summary.json固定制品及验证边界；原始99和重型全仓回归未跑，分布窗口优化、向量partial/merge及共享CTE仍待后续。

<a id="multi-count-partial-merge"></a>
### 普通多参数COUNT partial/merge（2026-10-26）

实现：supports_partial_merge只对非DISTINCT Count向量放行；master在旧AggregateSpec前降低整行NULL谓词CASE，沿原分区Count→Hash/Gather→SUM/零归一化。可失败参数只通过原acceptance路径物化整个CASE，保留NULL短路/FILTER，而非逐参数提前计算。DISTINCT/混合complete-only节点仍完整组，无协议版本、公共类型或调度改动。

证据纠正：复核4f0e5cc窗口网络测试时发现mode==3分支已添加，但循环仍mode<3，未实际进入。因此此前“新增4组网络已验证”的声明撤回；本批改为mode<4，按原3种partition×空/非空实际覆盖6组，并以执行计数断言防止再次漏跑。前批33条真实resident及5000行6种Worker场景独立执行，不受此测试漏跑影响。本批以实际受影响验收结果补足窗口网络/保存计划证据，不把旧绿灯当作已触发新分支的证明。

开发聚焦：真实双Worker10条原SQL与物理explain通过，含8项partial和2项DISTINCT完整组；NULL/空组、FILTER保护、HAVING前窄化CAST/除零零交付、参数NULL/恢复通过。产物runs/pg-resident-7_1tp5g7/count-partial-acceptance.json；bound_plan/local_plan 2/2通过（3.53秒），验证公开计划不变、CASE参数与SUM状态及Distinct拒绝。typed_execution另加8组group/global×data/empty×ordinary/distinct及保存计划/重复文件，执行次数断言为8；窗口修正断言为6。最终受影响CTest 10/10通过（64.53秒）：worker_local_plan、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；typed_execution48.33秒，原90秒预算保持，8组新计数及6组修正窗口场景执行断言均通过。模块边界213文件、Python编译、差异检查通过；摘要runs/count-partial-validation/summary.json。无新协议版本；本批PG编译/Portal实现未变，复用4f0e5cc前端完整验收，新增master向量分支由双Worker专项及受影响执行范围验收。原始99与重型全仓回归未跑。

<a id="multi-group-partial-merge"></a>
### 多键GROUP BY partial/merge（2026-10-26）

实现：私有AggregateQuery.groups保留全部键，partial前缀分配私有键ID、状态偏移取G，merge按全部键聚合并恢复公开字段身份。沿原首键Hash与SUM/COUNT/MIN/MAX状态、Count零归一化和验收Project，不改BoundPlan/LocalPlan/task版本。旧零/单键中间名称/ID布局保持，支持旧logical/linear入口。DISTINCT、原生AVG/统计、GroupingSets及complete-only混合仍完整组；纯分组去重路径未变。验收Project超过10000列时保留Complete，防止扩大partial范围后构造非法私有Schema。

聚焦开发：bound_plan通过（2.96秒），直接验证两层Aggregate均有两个键、输入计划/结果身份与10000列预算fallback。双Worker20条真实SQL及物理explain全部通过（14项partial，6项complete-only），包含2/3键、键顺序/计算、SMALLINT/REAL/BOOLEAN/DATE/text、空/NULL、SUM/AVG/BOOL与Count多参数；日志确认一项除零、两项INT16越界，均零交付。准备参数NULL/固定值恢复通过。产物runs/pg-resident-e8ej22f1/multi-group-partial-acceptance.json。

相关原始TPC-DS仅Q3/Q18/Q42/Q52，固定runs/tpcds-sf001、原始SQL/来源类型/默认20秒及原严格无数值容差比较，4/4均ordered_equal；Q3空输出，Q18 45行，Q42/Q52各1行。报告runs/multi-group-tpcds-focused-b6174ae/report.json。不更新完整99条历史统计，不把相关子集当作整批回归。

typed_execution将原0/1键Count网络矩阵扩成0—3键，共16组（data/empty×ordinary/distinct），混合SUM/MIN/MAX并验证重复文件、保存计划及执行次数；此前修正的6组窗口网络断言保持。最终受影响CTest 10/10通过（77.09秒）：worker_local_plan、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；typed_execution57.50秒，原90秒预算保持，16组聚合及6组窗口次数断言均通过。模块边界213文件、Python编译、差异检查通过，摘要runs/multi-group-partial-validation/summary.json固定制品及子集/范围证据。原始99与重型全仓回归未跑，shared/物化CTE、统计/去重多阶段状态及复合Hash分布仍未开放。

<a id="partition-local-distinct"></a>
### 分区预去重与完整键merge（2026-10-26）

实现：普通Aggregate有非空键但无聚合状态时也可沿原partial/merge；复用多键groups前缀、首键Hash及按完整键合并，不增加任何状态/协议/公共类型。纯分组和PG Unique转换出的DISTINCT覆盖，统计/聚合DISTINCT、GroupingSets及集合操作契约不变。常量DISTINCT被PG转换成Limit时保持等价路径。

开发错误分开记录：网络测试误用RelationalCompilation.graph导致构建失败；随后一次bound_plan绿灯来自旧制品，不计为本批新证据。修正后完整构建成功，再运行新bound_plan通过（3.13秒）。REAL文本0与0.0首次直接文本比较失败，改为按类型精确数值比较，并新增非整数REAL：依据PG OID700按binary32解析后精确比较，不使用数值容差、不改原始TPC-DS比较器。

双Worker最终13条SQL专项通过，包含11项实际partial计划、2项PG常量等价Limit，覆盖GROUP BY/DISTINCT、键顺序、计算/SMALLINT/REAL/DATE/BOOL、NULL/空/常量、重复名、UNION/Join及Sort/Limit/Offset，准备参数及错误零交付通过。产物runs/pg-resident-e00bcfdy/local-distinct-acceptance.json。C++网络追加12组（6种键形状×data/empty），覆盖1/2/3键、NULL常量、计算文本与非整数REAL，三份重复输入文件、保存计划和两层无状态Aggregate检查；次数断言为12。

相关原始TPC-DS仅Q38/Q87，固定runs/tpcds-sf001、默认20秒、原SQL/类型/严格无数值容差比较，2/2均bag_equal。报告runs/local-distinct-tpcds-focused-4c82805/report.json，不更新完整99条历史统计。最终受影响CTest 10/10通过（68.59秒）：worker_local_plan、dataset、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；typed_execution49.90秒，原90秒预算保持，12组新增网络去重次数断言及原16组聚合/6组窗口保持通过。模块边界213文件、Python编译、差异检查通过；摘要runs/local-distinct-validation/summary.json。原始99与重型全仓回归未跑。


<a id="covariance-v33"></a>
### 双参数协方差（2026-10-26）

实现：沿固定Spark Covariance.scala的默认类型/成对NULL/空组契约，PG保留原内置签名及ACL，GraphAdapter输出两个自有DOUBLE参数与nullable DOUBLE结果。LocalPlan v33追加CovarianceSamp/Pop枚举，复用v31向量编解码；Worker原生双参数聚合/窗口绑定，master最低版本传播。普通/去重/FILTER/HAVING/ROLLUP和完整/累计/移动ROWS窗口沿已有通路，协方差拒绝单标量partial/merge，不新增调度/公共类型/bootstrap。窗口DISTINCT/FILTER仍拒绝，CORR及回归族未开放。

聚焦开发：协议正反测试通过（0.50秒），验证两个新kind普通/去重/窗口roundtrip、v32/错误数量/类型/结果NULL性/双重参数拒绝、partial能力拒绝。Worker5000行5种模式通过（2.15秒），包含普通/去重、第二参数全NULL、移动帧及空输入；有限组使用独立两遍均值/偏差公式，移动帧对照原生参照并核对5000行。双Worker17条真实查询已通过，覆盖类型转换、成对NULL、完整/累计ROWS/RANGE/移动窗口、同spec排名、ROLLUP、HAVING及空组；另验证独立x=1,2,3、y=2x公式sample=2/population=4/3，一对sample NULL/population0、NULL准备参数、OID701、DISTINCT FILTER除零保护及错误零交付、原函数fresh/cached撤权42501与恢复、NaN/正负Infinity多行结果NaN。专项浮点容差rel1e-9/abs1e-12独立记录，未改变原始TPC-DS比较器。

最终双Worker专项产物runs/pg-resident-tj5wtoqv/covariance-acceptance.json，17份保存BoundPlan重新读取/explain均保留LocalPlan v33且无错误scalar partial/merge选择。最终受影响CTest 13/13通过（302.76秒）：worker_local_plan、pg_resident_catalog、pg_resident、dataset、pg_gateway、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；typed_execution58.47秒，原90秒预算保持。模块边界213文件、Python编译及差异检查通过，摘要runs/covariance-validation/summary.json。完整原始99与重型全仓回归未运行；resident保留原始Q96/Q19基础查询通过，历史78/99默认、Q88延长后累计79及20条重复CTE第一门禁统计不自动成为本制品验证。物理多机、统计多字段merge和Spark legacy统计开关仍未验证/迁移。


<a id="correlation-v34"></a>
### 双参数相关系数 CORR（2026-10-26）

实现：固定Spark Corr.scala的双DOUBLE、成对NULL和独立多字段状态契约沿v33通路接入；v34追加Correlation=12，旧版拒绝新kind、v31向量布局不变，master片段传播最低34，仍完整组/窗口Gather，不误作标量partial/merge。Worker原生CORR计算后仅对其结果列规范NaN→typed NULL，以保留PG单对/零方差契约；同spec窗口和排名先统一计算再投影，不改变行序/兄弟结果。原生非有限多行状态错误与Spark ANSI/legacy配置差异明确记录；没有新bootstrap、Portal ABI、公共类型、调度或UDF loader。

开发聚焦：协议/Worker 2/2通过（2.33秒）。协议新增v34普通/去重/窗口roundtrip、v33/错误参数数量/DOUBLE类型/结果NULL性/双重参数拒绝，标量merge拒绝；随后补强旧版wire伪造头解码拒绝。Worker在既有5000行协方差矩阵混合CORR、常量零方差与兄弟协方差；普通/去重、全NULL、移动窗口和空输入验证独立有限公式与±1，随后增加空窗口，最终范围验收覆盖全部6种模式。

双Worker20条真实SQL通过，包含分组/ROLLUP、独立DISTINCT/FILTER、HAVING、Join/UNION重复、完整/累计ROWS/RANGE/移动窗口、同spec排名混合；20份BoundPlan保存后重新读取/explain均未错误选择scalar partial/merge。独立正负线性±1、实际PG零方差NULL、空组/单对/全NULL、准备参数NULL/零方差、OID701、除零FILTER保护/错误零交付、NaN/正负Infinity原生错误、函数fresh/cached撤权42501及恢复通过。产物runs/pg-resident-l_pjr9jr/correlation-acceptance.json，原始Q96/Q19基础查询随setup通过；专项浮点容差rel1e-9/abs1e-12，原始TPC-DS标准未变。

最终范围初跑296.57秒：12/13通过；新增空窗口参照SQL将WHERE放在WINDOW之后，Worker测试因参照解析失败。已修正测试子句顺序，运行时代码未改，其余已启动范围继续。重新构建后的Worker直接测试通过；随后只对失败项运行CTest补验1/1通过（1.70秒），全部13项受影响范围闭环。该次初跑仍如实记为12/13，不写成一次全绿。其他通过项为pg_resident_catalog、pg_resident、dataset、pg_gateway、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan、scheduler_retry；typed_execution58.76秒，原90秒预算不变。摘要runs/correlation-validation/summary.json。v33协方差17条真实查询在最终运行时再次通过，产物runs/pg-resident-yic1yjp5/covariance-acceptance.json。模块边界213文件、Python编译及差异检查通过。完整原始99与重型全仓回归未跑；历史原始99统计不更新，shared/物化CTE、统计多字段merge、回归族、一般UDF注册及物理多机仍待补。


<a id="sql-capabilities-final"></a>
## SQL 能力扩展整批收尾审计（2026-10-26，运行时3117538）

目标保留：从fdc9b32持续补原始TPC-DS及已确认的SQL能力增量，架构仍为PG→adapter→C++关系规划/分布式执行/AQE→DuckDB。以下区分本批实现/专项证据、最终制品原始验收与剩余目标；不把阶段收尾、同名函数或小数据正确当成99/99或完整Spark迁移。

### 既定能力批次与证据对应

| 已确认批次 | 当前实现与源码 | 验证与未覆盖边界 |
|---|---|---|
| 原始SQL关系语义 | v12分组集/GROUPING、v13标量基数、v14受限等值关联/Semi、v15 Mark三值逻辑；`src/frontend/pg/plan_adapter.c`、`pg_operator_graph.cpp`、`src/protocol/local_plan.cpp`、Worker原生节点 | 对应本文件tpcds-continuation记录及真实非空/NULL/重复/多行错误专项；本次原始99重验。一般Apply、非等值/多层关联与共享CTE未完成 |
| 文本/数学/日期/条件表达式 | v16文本12函数、v20数值、v25 DATE提取及别名、v26 NULL安全比较/布尔测试、v27填充、v28 NULLIF、v29行内极值、v30 CONCAT_WS；`src/common/expression.cpp`注册契约→PG converter→Worker原生绑定 | 各具名resident专项及对应Worker/协议/版本/参数/权限/错误记录；保持PG有检查类型和已记录差异。正则、通用转文本、其他数学/日期函数不是已完成范围 |
| 类型纵向链路 | v21 SMALLINT、v22 REAL，与已有INTEGER/BIGINT/DECIMAL/DOUBLE/BOOLEAN/DATE/VARCHAR贯通；`src/common/schema.cpp`、PG OID/typmod、LocalPlan/结果与Parquet/native | 各切片来源/结果/空与极值/精度/错误专项；原始24表映射本次全接受。TIMESTAMP/INTERVAL/BINARY/TINYINT、嵌套类型仍未开放 |
| 聚合与计数/去重域 | v17单参数DISTINCT、typed CASE FILTER、布尔MIN/MAX降低、v23统计、v31多参数COUNT、v33协方差、v34 CORR；`LocalAggregate`、codec/validator及Worker绑定 | 各域NULL/空组/重复/FILTER保护、分组集/窗口/Join组合及权限专项；v34最终协议/Worker和20条双Worker、v33最终17条复验。统计多字段merge、Expand分布去重及回归族仍待补 |
| GROUP/DISTINCT分布执行 | `src/master/planning/relational.cpp`、`bound_aggregation.cpp`保留完整分组键；普通多参数Count降低NULL CASE；纯分组分区预去重后完整键merge | typed_execution实际16组Count、12组去重次数断言，保存计划/重复文件/NULL/空输入；原始Q3/Q18/Q42/Q52及Q38/Q87子集，最终99不重复quick。首键Hash，complete-only与GroupingSets不误作scalar merge |
| 窗口组合与ROWS边界 | v18同spec聚合/排名、v19显式ROWS、v32多参数COUNT、v33/v34双参数统计；master完整域Gather、Worker同一native Window后保留字段身份 | 5000行跨chunk、空/尾部空帧、完整/累计ROWS/RANGE/移动ROWS及同spec排名；网络多参数窗口实际6组次数断言。RANGE值偏移/GROUPS/EXCLUDE、窗口DISTINCT/FILTER未开放 |
| Sort/Join | v24有限直接Sort→Limit的LocalTopK；NULL安全同型直接列及安全计算/扩宽CAST键经既有Project接Hash/Broadcast；`relational.cpp`、关系优化器、Dataset/RDD | 阈值/offset/NULL/ties/错误、Auto/Shuffle/Broadcast、空/重复/残余、身份与保存计划专项；最终typed_execution58.76秒，原90秒预算保持。一般分布排序、穿越Project的TopK、复合分布键/成本规则仍待补 |
| UDF最小契约分析 | 标准设计udf-contract-next对照固定Spark FunctionRegistry/SQLFunctionExpression/EliminateSQLFunctionNode/ScalaUDF；PG仍拥有解析/注册/权限，Worker需要固定实现身份/类型/NULL/确定性/状态与错误契约 | `runs/pg-resident-tey2jqrs/sql-udf-contract.json`确证6项前门禁和volatile序列未消耗；这证明准入缺口，不是UDF运行实现。SQL安全inline/缓存替换依赖、原生注册与分发/隔离/Python仍未完成 |

本批有限增量已各自按完整功能边界本地提交，后续能力清单仍在能力矩阵中保留，未将其改写成全部完成。46份切片JSON证据实际存在并可解析；清单与摘要见[证据盘点](../../runs/sql-capabilities-validation-3117538/slice-evidence-inventory.json)。存在/可解析只证明证据可追溯；各功能通过与限制仍以对应实际专项断言及上述历史记录为准，不声称在最终制品逐项重跑所有历史专项。

### 最终原始99条（本最终制品只跑一次）

运行时`3117538`，macOS ARM64、单机双Worker、SF0.01、默认20秒。构建无需更新；二进制/PG模块摘要与上批最终受影响范围验收一致。最新范围13项证据复用3117538切片：初跑12/13，新增参照SQL子句错误修正后只补失败Worker 1/1；该初跑不追改为一次全绿。未运行重型全仓CTest。

| 项目 | 本次结果 |
|---|---|
| 原始查询 | 99条全部逐字节校验并尝试编译，79接受、20拒绝 |
| 默认20秒正确 | 78/99：70条ordered_equal、8条bag_equal |
| 对fdc9b32起点52/99 | 新增26，回退0；原52条全部保留 |
| 对dc410a4/722f4f9前序完整78/99 | 新增0、回退0 |
| 结果错误 | mismatch 0，除Q88超时外执行错误0，oracle失败0 |
| 默认超时 | Q88，SQLSTATE57014，21.00秒包含取消/收尾 |
| Q88单独180秒上限 | 60.77秒bag_equal；累计79正确，默认统计仍为78 |
| 来源/比较标准 | 24表原类型映射全接受，manifest及runner与前序完整验收完全相同；DOUBLE仍精确数值比较，无容差 |
| 冻结复核 | 源码/测试、制品、依赖记录、原SQL/来源数据等455项摘要复核未变；收尾仅文档 |

新增原始正确项仍为Q5/Q6/Q9/Q10/Q16/Q18/Q22/Q32/Q33/Q35/Q41/Q44/Q45/Q54/Q56/Q58/Q60/Q67/Q69/Q70/Q77/Q80/Q83/Q86/Q92/Q94。扩展类型/函数与组合能力的专项通过，不能冒充在原始99里新增通过数量。Q88两次记录均含相应编译/oracle/执行开销，不据时间差宣称性能提升或TPC-DS性能成绩，小规模部分结果仍为空。

[完整原始报告](../../runs/sql-capabilities-final-3117538/report.json)、[Q88延长报告](../../runs/sql-capabilities-q88-3117538/report.json)、[最终摘要](../../runs/sql-capabilities-validation-3117538/summary.json)、[冻结输入](../../runs/sql-capabilities-validation-3117538/validated-inputs.json)。

### 剩余目标与当前受阻边界

99/99目标未完成。当前20条拒绝为Q1/Q2/Q4/Q11/Q14/Q23/Q24/Q27/Q30/Q31/Q36/Q39/Q47/Q57/Q59/Q64/Q74/Q75/Q81/Q95，均实际停在`CTE requires nonvolatile SELECT and safe inlining (single reference or NOT MATERIALIZED)`。原始重复CTE静态引用盘点随相同SQL摘要复用，当前首门禁逐条刷新，见[阻塞清单](../../runs/sql-capabilities-validation-3117538/deferred-cte-cases.json)。`inline_safe_ctes`函数与dc410a4逐字一致。首门禁遮蔽的后续算子/表达式仍未验证，不能声称只要放开就全部正确。

共享计算及物化CTE是用户明确暂缓项，本批没有用复制原SQL/更改NOT MATERIALIZED/改来源类型或转JVM绕过。已确认独立增量和最终原始验收已收尾，继续推进这20条需要先讨论该边界；不能将本阶段收尾标成全部目标完成。通用UDF运行、新类型、一般分布优化、Linux新路径/混合版本/物理多机等保留为明确未完成或未验证能力。


<a id="cte-inline-authorized"></a>
## CTE两步实施第一步：确定性多引用内联（2026-10-26）

授权变化：用户已明确“解除暂缓，按两步方案实现”。此前3117538收尾及20条首门禁结果为历史证据，不能继续将共享能力视为未授权；也不能把本步内联写成第二步共享物化已完成。

实现：固定Spark InlineCTE.shouldInline允许确定性非递归多引用。PG converter沿原copyObject/ctelevelsup与IncrementVarSublevelsUp作用域调整，为默认多引用增加contain_mutable_functions门禁，绑定体必须不可变；单引用/显式NOT MATERIALIZED保持原非volatile门禁。仍拒绝递归、修改/锁行、volatile、一般STABLE多引用及显式MATERIALIZED。所有展开表达式仍走既有类型/权限/owned白名单。无新计划/任务wire、无调度或AQE/恢复改动，不保证生产者只执行一次；内联造成的重复执行成本由第二步共享路径继续解决。

开发专项：单机双Worker、3分区14条真实SQL通过，含默认多次引用、CTE链、内层同名遮蔽、列别名、UNION重复、自连接/NULL安全键、空全局聚合与空关系、ROLLUP/GROUPING、累计窗口、分支Sort/Limit/Offset、CASE错误保护、标量子查询、多引用文本常量分支及NULLIF/NOT DISTINCT。每条严格typed值比较并保存BoundPlan v4后explain；准备参数NULL/恢复、原函数fresh/cached撤权42501及恢复、未过滤除零零交付通过。5项递归/volatile/一般STABLE/MATERIALIZED拒绝通过，pg_sequences确认nextval未消耗。产物runs/pg-resident-9jcbc6tm/cte-inline-acceptance.json；未把原始比较器改成专项比较器。

相关原始20条仅开发子集，默认20秒、原SQL/类型/比较器不变。首轮runs/cte-inline-original20-d766f4e/report.json：13条ordered_equal，Q14/Q23/Q31/Q64执行超时，Q4/Q11/Q74首次暴露文本比较collation错误。定位为normalize_numeric重建运算符调用make_op后未重新分配collation；PG在CTE展开后折叠常量比较时触发。补标准assign_expr_collations调用及两个文本分支反例，专项全部通过。只复验3条原始受影响case，runs/cte-inline-collation-d766f4e/report.json：collation错误消失，三条继续暴露source-less Result/owned empty relation缺口，尚未正确通过。没有绕过该门禁或伪造来源表来构造空关系；第二步保留共享/物化边界后继续核对原计划形状，必要时补自有空关系。

因此本步仅证明20条已越过旧CTE首门禁；目前开发集合仍为13条正确、4条超时、3条空关系门禁，不计作新增完整99验收。第二步共享根/字段映射/生命周期、AQE和恢复仍未实现；不能宣称99/99。完整原始99与重型全仓回归未运行，留在两步最终制品收尾。模块边界213文件、Python编译及差异检查通过；受影响前端8项最终验收全部通过（280.01秒）：pg_resident_catalog、pg_internal、pg_resident、pg_bound_plan、pg_relational、pg_gateway、pg_adapter、frontend。没有运行全仓CTest；C++协议和Worker代码未变，沿用既有范围证据。


<a id="cte-shared-root-runtime"></a>
## CTE第二步：公共共享根到执行DAG（2026-10-26）

实现BoundPlan v5共享根元数据及v4兼容编解码、存在/重复/版本/数量校验，节点ID即单查询生产者身份；独立引用仍是普通Project字段映射。master优化器保留完整根Schema与身份，禁止按某个引用穿透/裁剪及共享Sort单分支TopK吞并；共享标记位于关系降低后的最终完整Dataset，普通聚合partial/merge不误作可共享中间状态。RDD透传边界，StagePlanner在不同消费者Hash/Broadcast/Gather/Narrow之前先物化完整根。多输出Operator共用中立生产者，Exchange只取自身输出端口，避免额外端口重新融合共享根。任务、执行计划、Worker和调度协议无新版本/CTE算子，沿现有DAG/OutputTracker/AQE与检查点。

开发初跑bound_plan/typed_execution因新增测试两处断言错误失败：字段改ID后未同步名称触发stale column；恢复断言将合法AQE Broadcast消费者决策误判为原计划改变。修正后2/2通过（56.63秒），检查原始execution.plan不变、有效AQE重放及共享生产者布局，而非禁用AQE。其后补多输出共享围栏、NULL安全匹配与完整聚合/共享Sort检查，最终范围待验收。新增共享恢复专项3情形通过：Coordinator SIGKILL复用原输出、Worker重启并删除旧输出后lineage重算、保存预算耗尽拒绝；不同Hash键分支共用双分区多输出根，产物runs/typed-recovery-rfrr62b7。该开发运行发生在JSON摘要增加前，最终范围将重新输出完整可解析记录。

范围限定：PG前端当前仍生成v4并拒绝MATERIALIZED，本步尚未实现QueryScope/RTE_CTE类型刷新与作用域、CteScan到共享根的单次转换、原始SQL/参数/权限贯通。单机真实Worker测试与已发布检查点核对不冒称物理多机或全部AQE组合；最终原始99留在两步最终制品，本步不更新原始通过数。模块边界213文件及Python编译/差异检查通过。最终选择共享公共计划和规划、Typed执行/恢复、既有检查点/调度重试、DAG恢复与resume重算/预算10项；未修改PG转换/Worker执行/Task编解码，复用前序前端与Worker证据，不跑重型全仓回归。

最终范围10/10通过，86.45秒；typed_execution为六组共享根自连接（Hash/Broadcast、两种布局丢块修复、空输入、NULL安全匹配），原90秒预算未改；BoundPlan专项还检查v5 roundtrip/畸形根/旧版本拒绝、完整聚合边界及共享Sort不被TopK吞并。typed_recovery完整19种情形全部通过，其中新增shared-selected/shared-restart-lineage/shared-budget；实际报告/Users/dekker/code/ai/cspark/runs/typed-recovery-c91h43w2/recovery-acceptance.json，共享生产者两个分区在复用时无Attempt1、重启修复时各一次Attempt1、预算耗尽无越权Attempt。其余通过项为dataset、plan_service、coordinator_checkpoint、scheduler_retry、network_dag_recovery、network_resume_recompute、network_resume_budget。最终摘要runs/shared-root-validation/summary.json含制品/源码/测试/报告摘要；本轮未跑完整原始99或全仓CTest。此功能边界本地提交后，继续PG CTE转换，不将第二步整体标为完成。


<a id="cte-materialized-sql"></a>
## CTE第二步SQL贯通：显式MATERIALIZED（2026-10-26）

基线46d36fa的共享根运行时不变，本步补PG词法CTE作用域、按位置的CTE/RTE/Var类型刷新、CteScan.ctePlanId到唯一共享生产者及引用Project。仅显式MATERIALIZED不可变非递归SELECT走v5；默认确定性多引用/NOT MATERIALIZED仍安全内联为v4。CTE特殊InitPlan/cteParam不当标量传播，无一般Apply/UDF/volatile/STABLE开放。C++适配器SHARED_ROOT只变为公共元数据，Worker与Task/ExecutionPlan不新增CTE算子/版本。源码对应固定PG17.4 subselect.c的CTE_SUBLINK/setParam与createplan.c CteScan；Spark InlineCTE/保留根后复用的职责边界同标准设计，不冒称通用自动公共子计划canonicalization已迁移。

开发专项22条双Worker/3分区真实SQL正确，含同名遮蔽/外层CTE层级、CTE链、多来源与标量引用、列别名、UNION重复、自连接/NULL安全键、空聚合/空输出、ROLLUP/GROUPING、累计/排名窗口、Sort/Limit、CASE、DECIMAL(含38位源)、AVG/除法类型、文字/日期。每条v5保存后Explain；单CTE与嵌套CTE保存DAG实际重放都只有1次来源Stage分区执行，严格袋比较一致。参数NULL/3/1/NULL切换、OID701/1700 Describe、函数和表权限fresh/cached撤销42501与恢复通过。五项递归/volatile/序列/一般STABLE/关联LATERAL拒绝且序列未消耗；除零和标量多行零交付。外层空过滤不能隐藏显式物化根内错误；未使用CTE不执行。最终专项runs/pg-resident-o0kcyos8/cte-shared-acceptance.json；PG已停止后Coordinator SIGKILL三种恢复均通过：复用原输出、Worker删输出/重启后源分区仅一次Attempt1、原预算耗尽拒绝且无越权Attempt。保存原执行DAG字节不变，恢复无需PG。

测试夹具迭代两处中断单独记录：首次保存计划重放误将已注册Worker当独立CLI Worker，缺少调度预留凭证而提交失败；改用独立测试Worker，没有放宽生产调度授权。多来源Explain最初只绑定money、遗漏items，补齐后通过。15条初步SQL与22条扩展结果比较均未发现引擎结果错误。此前第一步内联14条与当前4项拒绝边界复验通过（MATERIALIZED已从拒绝移到正例），runs/pg-resident-mlmkq2j_/cte-inline-acceptance.json；关系连续专项DECIMAL、IN/NOT IN、关联/非关联标量、GroupingSets及非空原始Q32/Q45/Q58/Q92通过，runs/pg-resident-jqteby4a与runs/cte-shared-relational-development.log。ABI专项新共享标记正反检查通过。

原受阻20条开发复验runs/cte-shared-original20-46d36fa/report.json：13 ordered_equal（Q1/2/24/27/30/36/39/47/57/59/75/81/95），Q14/23/31/64默认20秒超时，Q4/11/74 source-less Result/空关系门禁；对第一步开发集合无回退，无结果mismatch。所有原SQL/来源类型/比较器不变，默认CTE不改写为MATERIALIZED绕过验收。完整原始99和重型全仓CTest未跑，留在最终制品。后续仍需补无来源关系、这4条超时及适用的自动共享/分布执行缺口，不能将本步标成99/99或整个能力目标完成。

最终影响范围选择：pg_resident_catalog、pg_internal、pg_resident、pg_bound_plan、pg_relational、pg_gateway、pg_adapter、frontend、bound_plan、typed_recovery共10项；PG converter重排影响全部前端链路和标量/CTE上下文，增加typed_recovery覆盖共享测试夹具新bound入口，既有master/Worker运行时未改，复用46d36fa共享运行时范围证据。代码/文档/环境预检后进入该一次范围验收，结果待写；不将它称为全仓回归。模块边界213文件、Python编译及差异检查通过。

最终范围10/10通过（268.95秒），完整pg_resident174.58秒；typed_recovery既有19种情形全部通过（/Users/dekker/code/ai/cspark/runs/typed-recovery-m37oi0bg/recovery-acceptance.json）。最终共享CTE专项扩至24条，增加物化根与默认/NOT MATERIALIZED内联混用两个作用域组合，runs/pg-resident-mob2agdu/cte-shared-acceptance.json再次包含全部参数/权限/错误及停PG三种恢复。该两条专用入口测试在范围验收期间新增，仅影响cte-shared分支，普通resident路径与运行时代码未变；最终专用入口已完整复验，无需重复普通resident。与原始20开发报告的最终binary/module摘要逐字匹配；摘要runs/cte-shared-sql-validation/summary.json记录制品/源码/测试/报告对应关系。文档本地链接、模块边界、Python编译与差异检查通过。本地按完整SQL贯通边界提交，不推送；目标继续，下一步处理3个原始空关系门禁和4条超时，不标完成。


<a id="empty-relation-v35"></a>
## LocalPlan v35：有类型空关系（2026-10-26）

基线f5925c3。固定Spark LocalRelation/PropagateEmptyRelation空Schema属性契约与DuckDB1.4.3 LogicalEmptyResult对应。PG恒假无来源Result→adapter Empty元数据→LocalPlan35 Empty=29；BoundPlan v4/v5内嵌35时可无来源，旧版本/legacy零输入拒绝。Global叶固定一个RDD分区，消费时沿原Stage发布读端口；Task/ExecutionPlan外壳沿既有计数0表示，无新调度器。Worker原生零行节点，未借任意表/文件构造假空输入。Gateway仅对合法零来源图跳过read_context；Submit角色校验、PG原始类型/函数/表权限与缓存撤权保持。

开发真实Empty专项覆盖全空/单空UNION、DECIMAL38位/scale38、NULL、COUNT/SUM/AVG与GROUP/ROLLUP、DISTINCT、集合与左右/全外连接、CrossJoin、标量/IN/NOT IN、MATERIALIZED、参数NULL及表权限fresh/cached撤权。全空UNION初跑暴露PG保留已裁剪RTE_SUBQUERY Var，修正为仅恒假Result保留类型签名；NULL常量ANY初跑被原SubPlan形状门禁拒绝，计划日志证实NULL testexpr外包Material，限定穿过此包装且证明空RHS后取false。非空无来源Result、一般VALUES/关联/非等号SubPlan仍未开放。一次新Worker测试编译误用不存在的copy_parquet测试API，已改既有ParquetOutputWriter；运行时未受该编译错误影响。协议/任务/Worker开发3/3通过（3.10秒），native零行与空全局COUNT0/SUM NULL、版本/非法元数据/零输入legacy拒绝有直接断言。

停PG后对实际PG生成的零来源计划进行Coordinator SIGKILL：原输出复用、Worker删输出/重启后唯一零输入分区一次Attempt1、原预算耗尽拒绝且无越权Attempt均通过。与既有共享CTE恢复抽成一个测试助手，两类调用分别验证；未修改生产故障注入或放宽重试/消费租约。共享CTE并行专项出现一次query consumption lease expired，原因尚未确认；保持原2500ms租约及所有数据/断言后串行专项通过（runs/pg-resident-sikun1zp/cte-shared-acceptance.json），该失败不抹去、不写成已确定环境根因。

原始3条首次开发runs/empty-relation-original3-f5925c3/report.json：Q4/Q11编译接受但20秒超时，Q74 ordered_equal。单独180秒验证runs/empty-relation-original2-extended-f5925c3/report.json：Q4 54.90秒、Q11 16.61秒均ordered_equal；不据两次时间差宣称性能提升，默认结果不追改。原始SQL、来源类型/manifest、精确比较器未改。最终运行时相关3条复验与受影响范围结果待追加；本步不跑完整原始99或重型全仓回归，目标继续，后续空分支传播/适用共享和分布执行优化处理剩余超时。

最终范围选择19项：local_plan、task_protocol、worker_local_plan、bound_plan、dataset、typed_execution、typed_recovery、scheduler_retry、pg_resident、pg_resident_catalog、pg_internal、pg_bound_plan、pg_relational、pg_gateway、pg_adapter、frontend、network_dag_recovery、network_resume_recompute、network_resume_budget。新局部算子/零输入影响公开编解码、原生执行、全局分区与恢复，覆盖该完整影响链；Catalog写入/PG Portal基础链路随resident_catalog验证，未修改其他存储格式/事务模块，不跑无关重型存储系统矩阵。代码/文档/环境完成后一次范围验收，预检模块213文件、Python编译与差异通过；结果待写。

最终原始3条开发复验（与当前binary/module对应）runs/empty-relation-final-original3/report.json：Q11、Q74在20秒上限ordered_equal，Q4仍57014超时；首次Q11超时不抹去，也不据两次时长声称性能提升。空关系24条最终专项runs/pg-resident-mmaki2ec/empty-relation-acceptance.json，含三种source_less=true停PG恢复；共享CTE同一恢复助手的24条串行调用专项runs/pg-resident-sikun1zp/cte-shared-acceptance.json通过。辅助函数所有两类调用已分别覆盖，未改数据/预算以迁就并行租约错误。最终19项范围开始，完整原始99仍未运行。

最终19项初跑18/19（239.10秒），唯一失败pg_resident的旧LEFT JOIN ON NULL负例要求0A000；新空关系链路实际正确返回三行左值与右NULL。仅将该测试改为无序袋语义正例，运行时代码未改，已通过其余18项证据保留；只补验失败pg_resident，不追写初跑为一次全绿。

失败项pg_resident补验1/1通过（182.16秒，测试182.10秒）；其余18项含typed_execution48.56秒、typed_recovery、协议/Worker、Dataset、规划、网关和DAG恢复/重算/预算已通过，因此完整影响范围19项闭环，初跑不改写为一次全绿。最终运行时Q4单独180秒复验（56.01秒）ordered_equal，runs/empty-relation-final-q04-extended/report.json；同制品默认20秒Q11/Q74正确、Q4超时。binary/module摘要与两份最终原始报告逐字相同，运行时代码在最终范围之后未改。24条空关系与三种零输入恢复、同一助手的24条共享CTE调用、原始默认/延长、失败/复验和制品/源码/测试摘要见runs/empty-relation-validation/summary.json。文档链接、Python编译、模块边界和差异检查通过；未跑完整99/全仓回归，不宣称99/99。按本地完整功能边界提交，不推送；下一步继续空分支传播/共享与剩余超时优化。


<a id="text-repeat-v36"></a>
## REPEAT文本函数 LocalPlan v36（2026-10-26）

基线4840afb。按当前用户范围推进SQL能力，超时优化实验保持stash，不并入本批。固定Spark4.0.1 UTF8String.repeat、PG17.4 oracle_compat.c::repeat及DuckDB1.4.3 RepeatFunction核对后，新增共享TextRepeat契约及v36版本门禁；PG→公共表达式→原Dataset/RDD片段→Worker原生repeat。字节数×次数用BIGINT，在PG的1073741819字节上限前报错；次数检查INTEGER，NULL先返回NULL，负数或空文本产生空串，requires_acceptance保留错误交付边界。无协议外壳、调度、恢复框架或来源类型变化。

开发协议/Worker 2/2通过（2.44秒）。新Worker5000行跨chunk覆盖Unicode组合字符、NULL、空文本、负/动态次数及重复袋，oversize/count越界直接失败；codec覆盖v36往返、v35拒绝、NULL性和参数类型/个数错误。真实双Worker/3分区专项 `runs/pg-resident-2b2_c5ay/text-repeat-acceptance.json` 10条SQL涵盖分组/ROLLUP、COUNT DISTINCT、DISTINCT、Join、移动窗口、Sort/Limit、Empty UNION及MATERIALIZED共享；另有5组准备参数（含Unicode字面期望、INT_MIN/INT_MAX空串/NULL）、两种超界、可失败次数、OID25、非法重载，以及fresh/cached EXECUTE撤权42501和恢复。未为近1GiB合法结果实际分配内存。

最终影响范围选8项：worker_local_plan、pg_adapter、typed_execution、bound_plan、frontend、native_plan、task_protocol、local_plan。范围覆盖共享Scalar类型/版本、任务原生绑定、PG转换与分布片段生成；SQL端真实参数/ACL/组合以上述专用resident覆盖。未改变来源文件格式/生命周期或恢复协议外壳，复用既有恢复证据；不跑无关重型存储/全仓矩阵。先完成文档、构建、模块与差异预检，再对最终制品一次运行该完整范围；结果待追加。没有完整原始99新结论，不将功能正确性与默认时限混写。


最终影响范围8/8通过（66.08秒），`runs/text-repeat-final-scope.log`；预检模块边界213文件、Python语法、差异及新增本地文档链接均通过。运行时/模块在真实resident专项与最终8项之间未变化。制品、源码和专项摘要 `runs/text-repeat-validation/summary.json`，未跑完整原始99/重型全仓或物理多机。按完整REPEAT功能边界本地提交，不推送，后续继续SQL能力，不处理性能实验。


<a id="regr-count"></a>
## REGR_COUNT沿既有双参数Count降低（2026-10-26）

基线e691733。固定Spark4.0.1 linearRegression.scala::RegrCount直接replacement=Count(left,right)，PG17.4 pg_proc/pg_aggregate绑定DOUBLE双参数、BIGINT初值0；已有v31/v32执行契约足够。本批只在PG owned Aggref/WindowFunc描述中校验两个参数并映射count，保留PG绑定及原函数ACL；FILTER预规划逐参数CASE保护加入regr_count，等值关联空值默认补0。既有Dataset/RDD/partial-merge/完整distinct/native Window执行原样，不追加LocalPlan版本、算子或第二套统计状态。

开发20条真实双Worker/3分区SQL覆盖普通/交换参数、分组/ROLLUP、去重对域/FILTER、多种数值输入、HAVING、全空/单行/NULL、等值关联未匹配与共享MATERIALIZED、六种完整/累计/移动窗口及同spec排名；保存公共计划后explain核对适用普通组partial/merge。独立CASE成对计数和SELECT DISTINCT→COUNT两种公式通过；两边被FILTER屏蔽的可失败参数不报错、未屏蔽报错且零交付；准备参数NULL/非NULL、OID20、非法重载/窗口FILTER/DISTINCT拒绝、fresh/cached原函数撤权42501及恢复均通过。

首次 `runs/pg-resident-3ulgii29` 在关联空结果对比上失败：DuckDB返回NULL，cspark为符合PG/Spark的0；已保留证据并将这一oracle改为独立成对CASE计数，最终 `runs/pg-resident-supaxoo0/regr-count-acceptance.json` 完整通过。不是修改TPC-DS比较器或放宽容差。没有近似DOUBLE比较，所有计数和组合输出按精确文本核对。

最终影响范围选11项：worker_local_plan、local_plan、pg_adapter、pg_bound_plan、pg_relational、pg_internal、pg_gateway、frontend、bound_plan、typed_execution、task_protocol，覆盖PG C转换/Query FILTER/关联默认值、类型描述、保存计划与Count执行边界。无调度/恢复框架或文件格式改变，不重复无关重型存储/全仓测试；专用resident覆盖原函数权限、准备参数、窗口/共享组合。代码/文档/环境检查完成后一次运行该范围，结果待追加；原始99未复跑，超时优化继续在独立任务。


最终影响范围11/11通过（139.85秒），`runs/regr-count-final-scope.log`。专项保存的两个DISTINCT计划追加只读断言确认无partial/merge；原始99条SQL摘要与24个来源Schema复核不变。模块边界213文件、Python语法、新增本地文档链接与差异检查通过；制品/源码/报告摘要见 `runs/regr-count-validation/summary.json`。从最终20条resident到11项验收运行时代码未变，无额外重型全仓或完整99结论。本地完整功能提交，不推送，后续SQL能力目标保持。


<a id="regression-means-v37"></a>
## 成对回归均值 LocalPlan v37（2026-10-26）

基线8ac9833。固定Spark RegrAvgX/Y普通替换为两列均非NULL的Average，PG17.4 DOUBLE签名和双参数DISTINCT域保留；DuckDB1.4.3 regr_avg.cpp直接提供成对原生求均值。v37追加RegressionAvgX/Y枚举13/14，沿既有arguments、schema、编解码、master版本推导、完整组/窗口及Worker绑定。不做统计均值标量merge；FILTER通过原Query规范化保护两个参数，原函数权限/准备参数/Describe沿ABI2。

开发local_plan/worker_local_plan 2/2通过（2.98秒）；扩展既有协议测试覆盖参数/版本/nullable/结果类型/窗口DISTINCT拒绝。新Worker5000行六模式以独立成对AVG、SELECT DISTINCT pair→AVG、CASE AVG移动帧核对，涵盖多chunk、重复、单边NULL、全空及空窗口，明确区分对去重与单列去重。真实专项 `runs/pg-resident-w1mna0m8/regression-means-acceptance.json` 19条双Worker/3分区SQL、参数/ACL/Describe、空/NULL、DISTINCT/FILTER、ROLLUP/HAVING、六种窗口/同spec排名、关联标量与MATERIALIZED共享通过；保存计划确认完整输入无partial/merge。专题DOUBLE公式使用1e-12容差，原始TPC-DS比较器保持精确不变。

用户再次指定优先原始SQL功能正确性，超时另做，允许延长验证。当前同制品原始Q14/Q23/Q31/Q64以1800秒上限开发验证 `runs/original4-correctness-extended-v37/report.json`，结果待追加；不跑整批完整99或性能实验。最终范围选12项：worker_local_plan、local_plan、pg_adapter、pg_bound_plan、pg_relational、pg_internal、pg_gateway、frontend、bound_plan、dataset、typed_execution、task_protocol；覆盖新版本双参数聚合全链路及PG规范化，调度/恢复外壳未变，不重复无关重型存储/全仓矩阵。先完成代码/文档/环境预检，最终制品一次运行范围验收，结果待追加。


原始4条延长1800秒首跑：Q23 37.27秒、Q31 23.68秒、Q64 139.91秒均ordered_equal，Q14 107.44秒触发现有60秒admission等待期限而未得到结果，不是SQL能力拒绝或已证明结果错误。报告 `runs/original4-correctness-extended-v37/report.json` 保留该失败。用户已明确允许延长验证期限；CLI仅增加现有NetworkOptions的task/admission期限入口（1..3600000ms），默认60000不变，runner显式记录并传入。10个非法值拒绝检查通过，`runs/regression-means-validation/timeout-option-validation.json`；没有调度/重试/消费租约算法改动。Q14单独 `--timeout 1800 --coordinator-timeout-ms 1800000` 重验 `runs/q14-correctness-extended-v37/report.json` 进行中，保存上下文已确认两个期限1800000ms。首跑Q23/Q31/Q64与重验Q14的PG模块和核心执行代码相同，重验仅CLI显式配置入口及报告字段变化。


Q14显式延长期限重验ordered_equal（150.66秒），报告 `runs/q14-correctness-extended-v37/report.json`；至此剩余原始4条全部在精确比较下正确完成。首跑容量等待失败继续保留。该重验仅延长验证期限，不以其耗时计默认20秒通过；完整原始99仍待冻结制品整批一次验收。


最终影响范围12/12通过（156.67秒），`runs/regression-means-final-scope.log`；没有新增失败或bootstrap问题。模块边界213文件、Python语法、文档链接和差异预检通过；运行时/模块在19条resident至范围验收间仅CLI增加显式期限入口，核心聚合实现不变。相关制品/源码与报告摘要 `runs/regression-means-validation/summary.json`。

用户最新收尾指令覆盖此前再跑完整99的约定：若原始99均已有正确证据则结束，不再加功能/性能优化或额外完整回归。已逐项读取并核对7份报告：历史3117538完整78条+Q88延长1条，CTE贯通13条，Empty默认Q11/Q74及Q4延长3条，当前Q23/Q31/Q64三条和Q14延长1条，唯一query id覆盖1..99，全部保留exact ordered/bag比较；数据manifest与SQL摘要逐报告相同。**99/99仅为跨5个binary版本分批累计正确，不是最新制品一次整批验收、默认20秒99/99或回归无退化证明。** 原失败/拒绝/超时报告原样保留，逐条所用制品/来源/耗时见 `runs/sql-capabilities-cumulative-closeout/correctness-audit.json`。没有启动最新完整99；本轮据此结束，性能/后续矩阵条目另开专项。本地按完成边界提交，不推送。


<a id="aqe-incremental-writer"></a>
## AQE正常更新去除历史链重复重放（2026-10-26）

用户授权先处理框架开销，HA留后续。基线f5925c3，独立worktree与分支codex/framework-overhead，不修改并行工作的主目录。历史报告seconds包含oracle/单独compile/查询及比较，本轮诊断在原始runner外加分段计时和query observe，不改SQL、数据、来源类型或比较器；生成探针位于runs/framework-overhead，不进入生产路径。

基线Debug/macOS ARM64/SF0.01/双Worker单槽：Q96 SQL请求1.066秒、Worker累计0.185秒，Q83请求15.639秒、Worker累计1.028秒，均严格ordered_equal。Q83 Coordinator总14.248秒、master进程CPU11.791秒。Q88请求25.096秒报08006 RPC超时，未完成，不能记性能通过；一次3秒采样的查询控制线程全部样本位于save_adaptive_result_plan→load_coalesced_result_plan历史重放。复制其保存记录只读调用原重放函数，初始记录/追加4/8/13条分别0.231/0.871/1.523/2.978秒，不含Worker/新文件发布，不作为端到端收益。

最小修正：新增查询内AdaptivePlanWriter，首次绑定原始计划、拒绝已有修订目录；每次比对当前内存计划，沿既有adaptive_text重算核验本次决策/物化绑定，保存旧格式不可变记录，成功后更新内存尾摘要/计划/累计预算。保持最多64份记录、32MiB单份和64MiB总预算；保留尾记录摘要检查和原始计划摘要验证。正常Coordinator改用该入口；旧独立save接口及load_coalesced_result_plan的完整链/收据/映射重放保持。Task/BoundPlan/ExecutionPlan wire、Worker调度重试/取消/输出选择语义不变，无HA实现或默认查询恢复策略变更。

dataset专项新增两次增量追加后由原loader严格重放、错误generation/旧当前计划拒绝、新writer不能接管已有链、缺失收据拒绝及原execution.plan不变。开发聚焦dataset 1/1通过。最终范围预选dataset、stage_statistics、coordinator_checkpoint、typed_execution、typed_recovery、scheduler_retry、consumption、network_cluster、network_lifecycle、network_dag_recovery及全部六个network_resume、pg_resident共17项：覆盖AQE/输出/原始恢复格式/真实Worker丢失与取消、PG正常入口；PG转换/协议/类型/依赖未改，不运行无关存储和元信息全仓回归。先完成代码/文档/环境预检再运行此范围一次。最终查询对照与范围结果待补。


同SQL/SHA、数据manifest、来源类型、PG module与原比较器的单轮优化后诊断：Q96请求0.989秒（基线1.066），Q83请求7.549秒（基线15.639，约降低51.7%）、Coordinator6.176秒/进程CPU4.136秒；Q88请求15.416秒严格bag_equal，Coordinator13.932秒/进程CPU11.794秒，基线25.096秒RPC失败不能计算完成耗时加速比。Q96/Q83均ordered_equal，无mismatch。请求计时不含独立oracle和compile，但包含正常SQL内部编译和返回；Worker累计不等于关键路径，不能直接相减作为框架耗时。构建为Debug、单机双Worker，非稳定多轮基准、非物理多机性能成绩；Q88仍有显著控制侧CPU成本，未宣称全部框架开销解决。对照runs/framework-overhead/comparison.json，基线/优化报告各自保留，未重跑完整99。


最终范围一次17/17通过，304.60秒：pg_resident176.47秒、typed_execution50.61秒，typed_recovery原19种情形全部通过（runs/typed-recovery-hxl75mfy/recovery-acceptance.json），含共享输出复用/Worker丢块重启后lineage重算/原预算拒绝；network_cluster及所有分场景恢复、取消和表结果恢复均通过。无bootstrap失败或测试失败。模块边界213文件、差异检查通过；运行源码/测试和binary/module冻结摘要验收后未变。仅文档收尾，不重复引擎回归。交付汇总runs/framework-overhead/delivery-summary.json，最终日志final-regression.log、制品摘要final-inputs.json与开发聚焦日志均保留。同制品仅原始3条诊断，不声明全99验收或全仓CTest；未实现master HA。按完整修正边界本地提交、不推送。


<a id="aqe-canonical-plan-reuse"></a>
## AQE本次决策的规范计划编码复用（2026-10-26）

基线6a71fc4，继续定位框架开销，HA仍后置。同一worktree分支内最小改动，仅execution_context.cpp内部helper及dataset兼容性断言，不改公共协议、编解码校验或任务调度状态机。

诊断先尝试在线8秒采样；Q83正确，Q88在约0.687秒返回08006，observe中没有该Q88执行记录，采样窗口没有捕获其执行热点。该次干扰运行只保留诊断，不当性能基线或功能回退结论。随后无采样同SQL/SF0.01/Debug/双Worker单槽基线：Q96 0.935秒、Q83 7.380秒、Q88 16.370秒，全部严格一致。离线对保存的同一64-Stage计划执行100次encode_plan耗时6.152秒、100次validate_plan0.719秒；采样展示encode_plan→decode_plan与嵌套LocalPlan编解码/校验，是离线成本证据，不直接当整条查询CPU占比。

源码确认adaptive_text对同一decision.plan在决策比对、记录正文各编码一次，AdaptivePlanWriter更新已提交内存状态时又编码一次。本次helper保留所有决策/物化检查，只生成一份经原encode_plan校验的规范编码，复用到三个位置；候选重算及候选编码比对不变。不新增通用缓存，不去除公共encoder内部decode校验，记录格式/摘要/预算/持久化与激活顺序、显式恢复完整重放均不变。dataset新增旧路径与增量路径的初始和后续修订文件SHA逐字节相同断言，开发聚焦1/1通过。

最终选择与上批相同17项master/Worker/PG入口/恢复范围，理由是helper由AQE追加及兼容保存调用，必须验证原记录和恢复读取兼容；无类型/协议/PG转换/存储语义变更，不跑无关全仓范围。先完成代码/文档/环境预检，再对最终制品运行此范围一次。原始三条诊断与最终范围结果见下文。


无采样同制品口径单轮对照：Q96请求0.935→0.914秒，Q83 7.380→6.407秒（约降低13.2%），Q88 16.370→14.228秒（约降低13.1%），分别ordered_equal/ordered_equal/bag_equal，无mismatch。SQL摘要、数据manifest与PG module摘要相同，正常请求计时不含独立oracle/compile但含SQL内部编译和返回；均Debug/macOS ARM64单机双Worker单槽，不作为稳定多轮或物理多机基准，不与历史混合计时直接比较。结果runs/framework-overhead-next/comparison.json；失败的采样尝试及无采样基线分别保留在baseline和baseline-clean。


最终受影响范围一次17/17通过，288.16秒；pg_resident168.77秒、typed_execution46.96秒、typed_recovery原19情形全部通过（runs/typed-recovery-qei2b3ct/recovery-acceptance.json），所有六项network_resume与网络综合/DAG/生命周期、调度重试、消费取消均通过。无bootstrap失败或最终测试失败；早期在线采样的08006仅为单独诊断记录，未抹去。模块边界213文件、差异检查通过，运行源码/测试/binary/module冻结摘要验收后未变。交付汇总runs/framework-overhead-next/delivery-summary.json，范围注册final-registration.log与最终日志final-regression.log保留。未运行完整99或全仓CTest，不扩大性能结论；仅文档收尾不重复引擎回归。本地按本修正边界提交、不推送。


<a id="control-phase-timings"></a>
## Q83/Q88三段控制面计时（2026-10-26）

用户明确只补AQE/任务准备派发/完成确认三段计时，先不改优化逻辑。基线b2acadb，同worktree/分支。新增查询内有界ControlTimings单调时钟区间，AQE分decision/record/activate，任务分build/admission/prepare/submit，完成分status/validate/select/apply。异步区间只记实际closure服务时间，不将队列等待伪装成工作；累计耗时与三个类别重叠mask覆盖分别输出，coverage_ns八项严格分割主Stage窗口。新字段嵌入原coordinator-timings.json v2的control v1对象；旧字段、调度顺序、优化决策、Task/ExecutionPlan/恢复格式不变。计时失败不改变执行结果，最多100000个区间且显式报告丢弃数。

scheduler_retry新增确定性窗口裁剪、同组嵌套及跨组并发覆盖断言，开发聚焦1/1通过（4.22秒）。最终选dataset/scheduler_retry/typed_execution/typed_recovery/network_lifecycle/network_dag_recovery六项，覆盖调度/异步结果/真实失败/取消与DAG恢复；另用原始Q83/Q88真实PG链路严格比较。仅计时新增、不改PG转换/Worker/物理策略，不跑无关全仓或原始99。模块边界214文件；代码/文档/环境预检后对最终制品执行该范围一次。耗时分布与最终范围结果待补。


同SQL/数据/来源类型及原比较器的真实PG单轮诊断完成：Q83请求6.533秒、主Stage窗口4.694秒，Q88请求14.899秒、窗口12.465秒，分别ordered_equal/bag_equal。AQE类别区间并集Q83 2.816秒/60.0%、Q88 9.499秒/76.2%；准备派发并集0.489秒/10.4%、0.679秒/5.4%；完成确认并集0.764秒/16.3%、1.228秒/9.9%。类别间有并发重叠0.224秒/4.8%、0.384秒/3.1%，必须扣除后再加未覆盖0.850秒/18.1%、1.442秒/11.6%，不能将并发累计百分比直接相加。AQE内部decision/record/activate：Q83 0.469/1.411/0.936秒，Q88 1.341/4.670/3.488秒；record含本次决策复核/编码与持久化，不冒称纯fsync。Q83/Q88实际记录13/24次更新，准备/提交/结果校验各62/88次，与Worker执行数一致。两个报告dropped_spans均0、8项coverage之和精确等于窗口，计时纳秒窗口与既有stages_ns差小于1微秒。完整分布runs/control-timing/distribution.json，原始SQL与observe在tpcds目录；不据前后单轮波动宣称性能变化，当前未做新的定点优化。


最终受影响范围一次6/6通过，66.03秒；typed_recovery原19种情形全部通过（runs/typed-recovery-xkweitxk/recovery-acceptance.json），调度重试与网络DAG/生命周期取消亦通过；真实PG原始Q83/Q88严格一致。无环境bootstrap失败或测试失败。模块边界214文件、差异检查与计时覆盖完整性检查通过，运行源码/测试/binary/module冻结摘要验收后未变。仅文档收尾不重复引擎验证。改动仅诊断计时，不宣称性能优化或master HA；本地按计时边界提交、不推送。


<a id="aqe-record-native-comparison"></a>
## AQE决策复核/编码/记录定点优化（2026-10-26）

用户授权只针对record计时段优化，保留正确性校验和恢复语义。基线6f3f396。既有完整编码有两次只为比较：当前内存计划对已提交状态、重算候选对外部决策。本次新增master内执行契约逐字段比较，覆盖ExecutionPlan/Stage/Task/LocalPlan/Expression及Schema、布局、快照、frame/聚合参数；路径按原始native拼写比较，表达式qualifier虽然不进入wire，但LocalPlan明确要求为空，比较器也显式检查，不能据此放宽本地表达式准入。候选规划重算/物化generation和统计/Attempt校验均保留；外部决策仍通过原encode_plan含decode/图/大小/版本校验生成唯一写入字节。未改计划激活、优化策略、持久化格式或同步/原子发布顺序。

Writer已提交状态从相同规范字节独立decode，避免保留非const别名的调用方改变比较基准；先构造下个独立状态，成功发布后才替换。不是裸指针或共享可变对象命中缓存。恢复入口仍完整重放；旧保存接口及新Writer生成初始/后续记录逐字节一致断言保留。新增独立解码判等、当前计划布局/分组/范围/任务片段/窗口/结果/来源变化拒绝、无关决策计划变化拒绝、mutable expression alias拒绝、非法qualifier拒绝及路径拼写边界；开发dataset专项两次均通过（加入路径/qualifier边界的最终测试由下述范围验收覆盖）。

首候选诊断使用同SQL SHA/数据manifest/来源类型/PG module及原严格比较器，Debug/macOS ARM64/SF0.01/单机双Worker单槽，基线及首候选各仅原始Q83/Q88一轮，不跑99或宣称稳定性能。Q83/Q88均ordered_equal/bag_equal；record段1.378→0.872秒和4.605→2.601秒；SQL请求6.598→5.914秒和13.982→11.688秒。record占Stage窗口Q83 28.2%→21.0%，Q88 39.2%→27.4%；基线/优化分别13/24次实际AQE记录，dropped_spans均0，coverage八项之和精确等于窗口。原始报告与同口径分布runs/aqe-record-opt/comparison.json，不能以占比增加/减少推断其他未改段的绝对收益。

最终受影响范围预选dataset、stage_statistics、coordinator_checkpoint、typed_execution、typed_recovery、scheduler_retry、network_lifecycle、network_dag_recovery共8项，覆盖内存判等、原记录版本与严格加载、真实Worker/Coordinator失败与取消；另上述两条原始PG SQL验证正常主路径。公共协议/类型/PG转换与Worker实现未改，不运行无关全仓回归。代码/文档/环境预检完成后对该范围运行一次，结果待补。


首轮8项范围7/8通过（71.08秒），dataset新增测试将LocalPlan禁止的非空qualifier误作为正例，实际由原校验正确拒绝；其余7项通过，原始两SQL严格一致。修正为encode/native writer双重拒绝断言，比较器显式比较qualifier；无准入放宽。最终重建后dataset聚焦1/1通过（1.26秒）。原始失败完整保存在candidate-regression-initial.log，初始输入摘要candidate-inputs-initial.json，未追改为一次全绿。因比较器运行源码修正，最终制品重跑原始两SQL并重新验收8项，不复用首候选为最终通过。


最终制品同口径原始两SQL均严格一致，无mismatch：Q83 record 1.378→0.882秒（降低约36.0%），占Stage 28.2%→21.4%，请求6.598→6.092秒；Q88 record 4.605→2.615秒（降低约43.2%），占Stage 39.2%→27.3%，请求13.982→11.844秒。最终对照comparison.json使用optimized-final报告和binary摘要，首候选对照另存candidate-comparison-initial.json；两轮记录次数分别仍为13/24，无计时丢弃、mask分割完整。占比以各自主Stage窗口为分母；仅单轮诊断，不宣称稳定吞吐或物理多机收益。激活路径与优化选择未改。


最终受影响范围8/8通过，65.00秒；typed_recovery原19种情形全部通过（runs/typed-recovery-_ptbbj20/recovery-acceptance.json），真实Worker/Coordinator恢复、DAG与取消/重试均保持。模块边界215文件、差异检查、SQL摘要/结果比较、计时coverage完整性及冻结输入一致性通过，无bootstrap失败。原始失败7/8与修正后最终8/8分列，不抹去失败、不称全仓回归；最终运行源码/binary/module摘要与optimized-final一致。仅文档收尾不重复引擎验证。本地按本定点修正提交、不推送。

<a id="aqe-activation-observability"></a>
## AQE activation contract and observability (2026-10-26)

Scope: user authorized state/exception review, then activation trace/metrics and
original Q88 measurement. No optimizer, codec comparison, validation, lock,
checkpoint format or recovery policy changes. Worktree codex/framework-overhead.

Source review: coordinator.cpp prepare appends durable revision before activation;
DAGScheduler::submit_ready holds query state lock and only restores/begins/submits
after prepare returns. StageOutputTracker builds a temporary ShuffleManager,
checks pending selections, replaces OutputTracker/MaterializationState, then
installs shuffle and its plan. MaterializationState validates graph, creates an
expected copy with only declared task updates, compares two canonical encodings,
and installs its plan. OutputTracker copies the plan; StageExecutionState checks
round=0/waiting_dependencies, unchanged parents and task uniqueness, installs task
sets and writes lifecycle events. Finally coordinator copies its plan. There is
no multi-object rollback; intermediate exceptions can leave partial memory, and
query error handling fences/abandons/aborts/detaches instead of submitting revised
tasks. Error cleanup itself can throw on filesystem failures. Resume uses a new
coordinator with original plan, durable revision replay and selected-output
revalidation. This source audit does not certify all allocation/fsync failure
points or HA. Contracts are recorded in the authoritative design.

Implementation: optional query-local AqeTelemetry with 13 fixed phase metrics,
parented bounded Chrome trace spans (stage, activation ordinal, exact ns,
unwind error), second-based cumulative histogram buckets/count/sum, error count
and trace-drop count. Explicit optional pointer propagated through existing
activation owners; same operation order, checks and encoding retained. Default
CSPARK_AQE_TELEMETRY disabled. Export exceptions are isolated on success and
query-error paths; telemetry never authorizes scheduling/recovery. Distinct
CSPARK_AQE_TELEMETRY_DIR permits explicit retention past QueryService release.
No online scrape endpoint, OTLP, global trace IDs, lock-wait metrics, distributed
propagation or automatic diagnostic-root retention is claimed.

Validation development: scheduler_test initially failed compilation because its
new ostringstream test lacked <sstream>; include fixed before tests. Focused
scheduler_retry/dataset 2/2 passed (4.43s), covering nested parent/revision/stage,
handled child errors, cap/drop while metrics continue, disabled collection and
real materialization acceptance/rejection. Initial Q88 bag_equal, but its query
release removed query-local telemetry, so it is not distribution evidence.
Explicit sink added; final-source Q88 and affected regression follow below.

Final-source Q88: original SQL/source types/manifest/PG module and exact comparator
unchanged; bag_equal, request 12.445s, main Stage window 10.007s. 24 activation
roots, 312 spans, zero drops/errors; trace parent containment and direct-child
exclusive partition checked, metric counts/+Inf buckets/sums match trace exactly.
Activation 2.711979s (27.10% of Stage); contract_encode_compare 2.321118s (85.59%
of activation, 23.20% of Stage), shuffle_build 0.173586s (6.40%), separate
materialization_validate 0.168964s (6.23%), all other exclusive time 0.048311s
(1.78%). tracker_update 2.517580s is an inclusive parent and must not be added to
its children. All plan copies together are about 0.033s; evidence supports
addressing comparison-only serialization first, not a broad state-storage rewrite.
No optimization is implemented or inferred from single-run request fluctuations.
Debug/macOS ARM64/SF0.01/one host/two one-slot Workers; instrumented single-run
diagnostic, not stable benchmark or multi-host production proof. Distribution and
retained trace/metrics: runs/aqe-activation-observe/distribution.json and telemetry/.

Final affected regression with telemetry enabled: 6/6 passed, 76.02s
(dataset, scheduler_retry, typed_execution, typed_recovery, network_lifecycle,
network_dag_recovery); typed recovery's 19 cases passed in
runs/typed-recovery-l6vdmxf_/recovery-acceptance.json. Source/binary frozen hashes
unchanged across Q88 and regression; module boundaries 216 files passed; no final
test or bootstrap failures. No original99 or whole-repository regression claim.
Existing source audit limitation remains: all activation allocation/log-I/O
failure positions and unconditional error-cleanup completion are not certified.

<a id="aqe-activation-native-comparison"></a>
## AQE activation native comparison (2026-10-26)

Authorized slice: remove the two comparison-only encoding round trips in AQE
activation, preserve validation and recovery, measure original Q88. Baseline
3891f55, with prior activation telemetry retained under
runs/aqe-activation-observe. No Shuffle rebuild/copy, optimizer policy, task
submission order, state lock, persistence format or exception/rollback changes.

The full codec gate is more than validate_plan: it includes wire sizes/counts,
versions, query identity and NUL constraints. MaterializationState therefore
retains graph validation and now either checks exact equality with private
ValidatedAdaptivePlan evidence lent by AdaptivePlanWriter over its independent
codec-decoded committed snapshot and query identity, or performs the original
codec gate once for standalone callers. The ordinary coordinator borrows this
evidence only immediately after successful durable append under the same query
lock; arbitrary caller plans cannot construct it. Existing expected-plan copy
and declared-stage/task/selected/materialized checks remain; native exact field
comparison replaces both comparison encodings. Existing persisted proof chain
and full recovery replay are untouched. The telemetry phase is now
contract_compare; materialization_validate includes evidence validation or the
standalone fallback, so total activation is compared as well as the small phase.

Development dataset 1/1 passed (1.91s). Added accepted-evidence activation,
changed strategy/result SQL/snapshot/source path/local fragment rejection,
missing declarations and foreign-query evidence rejection. Rejected updates
are followed by a successful valid update to verify no partial installation.
Graph-valid NUL and oversized payloads remain rejected through standalone codec.
Existing independent-expression/alias tests, byte-identical persisted chains
and complete replay/missing-receipt rejection remain part of this test.

Final Q88 same original SQL/SHA, source types, manifest, PG module, exact
comparator and telemetry-on settings as 3891f55 baseline: bag_equal, 24 activation
revisions, 312 trace spans, no drops/errors. Comparison 2.321118s -> 0.007074s;
whole activation 2.711979s -> 0.389201s (85.65% reduction), Stage share 27.10% ->
4.95%. Main Stage window 10.006964s -> 7.867631s, request 12.445318s -> 10.121768s
(18.67% single-run decrease). Comparison is now 0.090% of Stage; materialization
validation (including codec-evidence equality) 0.173079s vs baseline 0.168964s,
Shuffle build 0.166114s vs 0.173586s. This verifies the removed encoding work was
not moved into another validation phase. Nested metric counts, histogram +Inf
and sums match trace, parent containment/exclusive partition and control coverage
check out. Baseline retained at runs/aqe-activation-observe; final comparison,
trace and metric pointers in runs/aqe-activation-opt/comparison.json. Debug/macOS
ARM64/SF0.01/single host/two one-slot Workers, one diagnostic run per artifact;
not stable benchmark, full99 or physical multi-host evidence.

Final affected regression once on frozen final sources/binary/module, telemetry
on: 7/7 passed, 71.40s (coordinator_checkpoint, dataset, typed_recovery,
typed_execution, scheduler_retry, network_lifecycle, network_dag_recovery).
Typed recovery 19 cases in runs/typed-recovery-w9qlaa_0/recovery-acceptance.json.
No test/bootstrap failures. Module ownership 216 files passed; diff checks and
frozen hashes unchanged. Durable record bytes/replay/missing-receipt validation
remain covered by dataset/checkpoint/recovery tests. Non-atomic activation and
failure-cleanup limitations remain unchanged, not solved by this optimization.

<a id="aqe-record-observability"></a>
## AQE decision-record trace decomposition (2026-10-26)

User authorized measurement before choosing the next optimization. Baseline
1370a33, same managed worktree codex/framework-overhead. Added 17 fixed phases
under the existing optional bounded telemetry, preserving the 13 activation
phase names. Coordinator record root covers selected-manifest proofs, optional
writer initialization and append; append spans current-state check, deterministic
candidate recomputation/metadata check, original plan encode+roundtrip validation,
candidate/secondary equality, original/previous file digests, payload/revision
encoding, independent snapshot decode, payload digest, write/path preparation,
durable publication and committed-state install. Revision encoding includes the
existing previous effective-plan byte hash; write includes first revision-dir
sync; publication includes temporary cleanup and is not pure fsync time.
Root/append inclusive time is never added to children. Existing operation order,
condition checks, return values, budgets, codec, publication and recovery replay
are unchanged; no optimization or persistence removal is implemented.

Record context precedes append, with proposed next activation ordinal; failed or
budget-skipped attempts may have no activation or reuse ordinal later. Root
span ID distinguishes attempts, and no telemetry success flag authorizes recovery.
Same max10000 trace storage, metrics continue after cap, no SQL/data/path labels,
no online endpoint/OTLP/HA claim. See benchmarking section for exact boundaries.

Focused dataset 1/1 passed (1.40s): new failure-path assertions verify candidate
rejection increments candidate/append errors and does not reach encoding; two
successful revisions verify encode/decode/publication/install counts and previous
record digest only on the later revision. Existing exact record byte comparison,
replay, missing receipts, immutable expression snapshot and rejection tests remain.

Final-source original Q88, same SQL SHA/manifest/source types/PG module and exact
comparator as 1370a33: bag_equal, request 9.421134s, Stage window 7.199028s.
24 record roots followed by 24 activation roots; 718 spans, no errors/drops.
Trace parent containment, root record-before-activation pairing, full exclusive
partition, histogram count/+Inf/sum agreement and control-window coverage pass.
Record 2.586035s/35.92% of Stage. Non-overlapping child distribution:
plan encode+roundtrip validation 1.116883s/43.19%; candidate recomputation/check
0.662113s/25.60%; independent snapshot decode 0.532069s/20.57%; write/path prep
0.015700s/0.61%; durable publication/temporary cleanup 0.060187s/2.33%; all other
exclusive work ~0.199083s/7.70%. Optional writer init (first call builds, remaining
calls only check) totals 0.068924s; previous/base file digests 0.024494/0.025145s;
payload/revision encoding 0.022972/0.025455s, with revision encoding including
previous effective-plan memory hash. Parent append 2.516009s/97.29% overlaps
children and is not additive. Disk write/publication is not the main measured
cost. Original encode_plan already invokes decode_plan and discards its decoded
value; returning/transferring that independent validated state to the writer is
therefore the next concrete optimization candidate (~0.532s measured duplicate
decode), subject to preserving full codec limits and mutable-alias isolation.
No such optimization is included here, and the 9.421s single-run fluctuation is
not claimed as a speedup from instrumentation.

Raw report/observation and retained trace/metrics pointers are in
runs/aqe-record-observe/distribution.json. Debug/macOS ARM64/SF0.01/single host/two
one-slot Workers; no stable benchmark, full99 or physical-cluster claim.

Final affected regression with telemetry enabled: 7/7 passed, 80.91s
(coordinator_checkpoint, dataset, typed_recovery, typed_execution,
scheduler_retry, network_lifecycle, network_dag_recovery), including 19 recovery
cases in runs/typed-recovery-c4olf2z1/recovery-acceptance.json. No test/bootstrap
failures; boundaries 216 files passed, diff check and frozen runtime/test/binary/
module hashes unchanged after Q88 and regression. Only documentation closeout
follows; no repeat engine regression is required for that closeout.

<a id="aqe-snapshot-reuse"></a>
## Reuse codec-validated AQE snapshot (2026-10-26)

User authorized removal of the separately measured repeated record snapshot
decode, preserving complete validation, alias isolation and recovery. Baseline
5b5cfc3, codex/framework-overhead managed worktree. Additive encode_plan overload
can retain the result of the same mandatory decode_plan of canonical bytes;
old interface delegates with nullptr and keeps the same validation path. The
serializer/parser, protocol versions, size/count/NUL/query checks are unchanged.
Writer obtains that independent state from adaptive_text and discards it on
rejection, installing it only after durable publication. Removed the second
decode; did not alter candidate recheck, record encoding, hashing, fsync/atomic
publication, checkpoint chain, task activation or recovery replay. Initial writer
construction remains unchanged. The reserved snapshot-decode metric remains
present with zero calls; full decode remains inside record_plan_encode.

Dataset tests cover identical wire bytes and decoded fields, caller mutable
expression changes not affecting retained decoded state, failed NUL/empty-query/
oversized encodes leaving output unchanged, exact persisted revision chain
bytes/replay and record telemetry expecting no extra snapshot decode. Because
this touches shared plan codec, final validation will run the registered complete
60-test CTest set once after code/docs/environment preflight, rather than claiming
a narrow filtered run as complete. Original Q88 runs separately with the same
telemetry-on topology to avoid regression-load interference.

Focused dataset 1/1 passed, 1.40s. Original Q88 exact bag_equal with unchanged SQL
SHA, source types, data manifest and PG module: request 9.421134s -> 9.105164s,
Stage window 7.199028s -> 6.807840s. Record 2.586035s -> 2.012733s (22.17% single-run
reduction), Stage share 35.92% -> 29.56%. Extra snapshot decode 0.532069s/24 calls
-> zero/zero calls; full mandatory encode+roundtrip validation remains
1.116883s -> 1.103245s, so validation was not skipped or shifted to an unmeasured
phase. 24 record/activation roots, 694 spans, no drops/errors; trace parent
containment/exclusive partition and metrics counts/+Inf/sums match, control
coverage partitions the Stage window exactly. Initial writer construction and
all other record phases remain unchanged. Original/baseline artifacts retained,
comparison and trace/metric pointers in runs/aqe-snapshot-opt/comparison.json.
Debug/macOS ARM64/SF0.01/single host/two one-slot Workers; single-run diagnostic,
not a stable throughput or physical-cluster performance result.

Final registered full CTest run: 59/60 passed, 612.38s; only s3_table_write failed
at test_s3_table_write.py:384. Diagnostics retained actual/expected context paths
in runs/aqe-snapshot-opt/s3-path-diagnostic.json: actual uses the worktree's
.deps/duckdb_extensions symlink spelling, expected incorrectly resolves it to
the main checkout. Both identify the same dependency directory. The insert
context contract requires absolute lexical normalization, not symlink resolution
(encode/decode in src/cli/insert_execution.cpp; write-fixture path normalization
in src/cli/main.cpp). This assertion is unrelated to the changed plan decoder.
The first standalone diagnostic omitted CTest's CSPARK_PRIVATE_PG_DEBUG=1 and
hit a frontend setup error; the second inherited that setting and reproduced the
original path assertion with values captured. All diagnostic logs are retained;
neither setup error nor assertion was treated as a codec regression or green run.

Minimal validation-scope extension: correct that one test expectation to
os.path.abspath(sys.argv[3]), preserving its exact lexical-path assertion and
all fault/recovery checks. No engine/configuration change. Re-ran the original
registered s3_table_write once, 1/1 passed (34.46s), with the same binary and
original CTest environment/command. Reuse the other 59 tests from the full run:
this is not a claim that the original full invocation was 60/60 green. Final
coverage is the original 59 passes plus the corrected affected test pass. Runtime,
new codec tests, executable and PG module frozen hashes remained unchanged across
Q88/full run/retest; final-inputs.json additionally records corrected test hash.
Typed recovery includes 19 cases in runs/typed-recovery-5yyy1axy/recovery-acceptance.json.
Module boundaries 216 files and diff check passed. No further engine regression
is needed for documentation-only closeout.

<a id="aqe-policy-switch"></a>
## Default-on AQE policy and Q88 on/off comparison (2026-10-26)

User authorized a default-enabled opt-out and performance comparison, explicitly
asked not to run tests. No CTest/unit/recovery test suite is run for this slice.
Build and original Q88 diagnostics only; lack of new failure/recovery regression
must remain explicit. Baseline aec81ac, codex/framework-overhead worktree.

NetworkOptions adds trailing bool aqe_enabled=true, preserving existing aggregate
initializers. coordinator-serve accepts strict --aqe on|off (omitted on), passes
options to new queries. The prepare callback returns before checked-stage,
candidate, proof, writer and activation work when disabled. Normal planning,
output validation, statistics, selected Attempts, retries and checkpoints remain.
Timing JSON reports effective saved policy. Default-on execution.context remains
byte-layout v1; off writes v2 with aqe 0 after depot. Reader accepts v1 as on and
v2 explicit 0/1, validates no trailing data, and resume restores saved options.
Existing revision replay occurs before context use and is never bypassed by the
new flag. This is source-audited recovery behavior, not newly fault-tested proof;
old binaries reject v2. No Task/ExecutionPlan/revision wire or SQL GUC change.

Diagnostic runner copies the original existing probe and adds only service AQE
argument selection. Same executable/module/SQL/source data/comparator, SF0.01,
Debug/macOS ARM64, one host/two one-slot Workers, telemetry on. Run order is
default-on, off, off, explicit-on (two samples each, not a stable benchmark).
A bounded polling collector retains execution.context before ordinary query
release, permitting inspection of actual persisted mode without changing query
cleanup. No concurrent regression workload is introduced.

Build succeeded, no compiler warnings/errors. Four original Q88 runs all strict
bag_equal; identical executable/module/manifest/SQL hashes, all completed attempts
match dispatched task counts, trace drops/errors zero. Default-on and explicit-on
both report aqe_enabled=true, context v1 and 24 revisions. Off runs report false,
context v2/aqe 0, empty AQE traces, zero decision/record/activation calls. Contexts
were retained before normal release; this verifies saved bytes, not C++ resume
fault behavior. Runtime/runner/binary frozen hashes stayed unchanged across runs.

SQL request seconds: default-on 8.926797, off1 4.721407, off2 5.003759,
explicit-on 8.926524. Two-sample means: on 8.926661s vs off 4.862583s (45.53%
lower for this sample); Stage 6.705890s vs 2.672399s; Coordinator process CPU
5.158490s vs 1.505624s; AQE cumulative 3.679313s vs zero. Actual Worker executions
are 88 in both policies: AQE did not reduce task count in this sample, despite
24 revisions. This supports prioritizing AQE overhead/adoption benefit checks;
it does not establish that AQE is useless for larger/skewed data. Default remains
on as requested. No test suite or recovery regression was run, per explicit user
instruction; no production-readiness/mixed-version/physical-cluster performance
claim. Detailed samples and trace pointers: runs/aqe-switch/comparison.json.
