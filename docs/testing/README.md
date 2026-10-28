# 测试选择与完整覆盖

更新日期：2026-10-28。本文维护开发与集成的验证规则；测试标签以 `cmake/TestLabels.cmake` 为准。改变测试组织不改变产品架构、断言、故障强度或支持范围。

环境准备、注册检查与测试执行统一通过[测试入口](runner.md) `python3 scripts/run_tests.py`。下文 CTest 命令解释内部选择语义，不作为调用者绕过统一预检的第二入口；并发和只读复用安装也必须通过脚本参数控制。

## 1. 选择规则

### 基本原则

默认运行“本次行为变化需要的新证据”，而非默认运行某个模块、某一整层或全仓库。按行为、调用链和跨模块契约分析，文件路径与标签只用于找候选，不能独自决定范围。慢测试若覆盖真实受影响边界仍须选入；未受影响的测试不因提交、交付或合并动作而追加。

一次选择应能回答：改变了什么行为、由哪个测试观察到、哪里可能受到连带影响，以及哪些已有证据仍然有效。没有实际变更或未解决的相关问题，不重复同一制品的同一测试。

### 开发、交付与合并

| 时机 | 默认执行 | 何时追加 | 不自动执行 |
|---|---|---|---|
| 开发前预检 | 查看改动/依赖；构建受影响目标；确认所选入口及命令已注册 | CMake/依赖/注册变化时先重新配置；include/归属变化时做模块边界检查 | 引擎全量、整个模块所有标签 |
| 开发迭代 | 对应缺陷/新行为的具名场景，及本次改变契约所需的组件检查 | 同一行为的错误、NULL/空输入、重复值、跨分区等受影响边界 | 所有 core、所有 SQL 专项、所有恢复测试 |
| 分支交付 | 核对最终改动与已有有效证据，补齐所选验收集合中的缺口 | 跨模块真实交接、相关 system；无法限定影响时完整回归 | 把开发阶段同制品已完成的验收再跑一次；独立的 quick/delivery 套餐 |
| 合并到 main | 分析最终合并结果相对已验收制品的新变化，复用有效证据 | 未验增量、冲突改变的行为、两侧变化的交互与相关恢复/兼容场景 | 因 merge commit、分支数或包含多个功能而直接全量 |
| 仅文档收尾 | 内容、本地链接与差异检查 | 命令/选择表修改做静态一致性核对 | 引擎、重新构建、为测试规则文字修改跑完整 CTest |

“具名场景”可为完整 CTest 入口，也可为已有脚本支持的 `--case`。直接运行子场景时保留完整命令、制品和结果，不把它报告为整个 CTest 入口通过。优先采用已注册专项；不为局部开发先运行包含该专项的 resident 大包。若现有大入口的其余行为也受影响，仍须追加，不凭名称相似认定覆盖。

### 影响范围与升级条件

| 变化 | 所选验收范围 |
|---|---|
| 单模块局部行为 | 直接观察该行为的 core/专项，以及受影响的真实交接；不要求该模块所有 core + integration |
| 跨模块交接 | 双方改变的契约及对应真实交接，按行为追加错误、取消、兼容和恢复；不要求双方所有测试 |
| 公共协议/类型、通用执行或依赖变化 | 先列消费者与失效证据，再选相应契约及真实路径；影响无法可靠限定才全量，不能只因改公共头文件直接全量 |
| 测试文档、标签或注册清单 | 文档/注册/标签/覆盖对应的静态检查；新增或命令变化的入口做必要聚焦运行；纯分类不全量 |
| 共享测试 helper、wrapper、fixture 或 runner | 按改变的行为列出调用场景类别，覆盖每个受影响类别及其错误检测/隔离路径；同一 helper 被多项调用不等于每项必跑。无法证明类别等价或影响范围时扩大到全部受影响调用者 |
| 范围受控的 CMake/构建变化 | 配置、目标依赖/编译/链接、注册检查及受影响入口；改变全局编译语义或依赖组合且影响不清楚时全量 |

新增测试或改变测试命令/断言时，新增/改变的实际入口必须取得运行证据；仅改文案、标签或注册引用不视作改变测试正文。测试计时等默认关闭的观测改动，应覆盖启用、默认关闭及受影响的正常/提前返回/异常清理类别，不必为未改变的每条 SQL 重跑所有消费者。

完整回归的触发条件是最终制品的行为影响无法可靠限定，例如基础执行语义/全局依赖广泛变化，或组合/冲突改变了多个机制而缺少可审查的影响边界。先记录分析与触发原因，不能把“更保险”“习惯上每次跑”作为唯一理由。完整回归指已核对注册的完整集合，不能用可选依赖漏注册来缩小范围；独立构建按第 4 节另选。

### 合并与证据复用

先确定分支已经验收的准确提交/制品，再检查合并结果相对它增加了哪些运行源码、构建、依赖和测试变化。分别处理：

1. 运行源码/构建/依赖及测试命令与已验收制品等价，额外仅文档：复用已有范围证据，只做文档/差异检查，不重跑引擎。
2. main 或分支有未被已有证据覆盖的增量：测试该增量及它与已合入行为的交互，取集合并去重。源码无冲突不代表无交互，存在冲突也不自动意味着全量；按冲突解决实际改变的行为选择。
3. 组合影响无法可靠限定：对最终整合制品完整回归一次。多个已授权切片可集中一个集成批次，不因此延迟用户明确要求的独立交付。

证据按测试逐项复用，不要求来源分支先做过无关的全仓回归。复用必须具备可核对的提交/制品、命令/场景、实际结果、相关依赖/配置和测试实现；这些因素的变化会使受影响证据失效，不能据整个 commit hash 不同就废弃所有证据。记录运行源码差异与交互分析，不能拼接不同版本的成功结果宣称最终制品全仓通过。

### 去重、停止与记录

- 最终所选集合 = 新增/改变行为的直接检查 + 受影响交接/边界 − 同制品或已证明等价制品上的有效覆盖。每个被排除的相关入口说明复用依据或不受影响原因；不必逐项列举全仓所有无关测试。
- 已完成的同名入口无需因进入“交付/合并”阶段再跑；不同名测试之间只有存在明确场景/断言覆盖映射时才可去重，不能假定 integration 自动覆盖所有 core，也不能假定 resident 大包包含全部专项。
- 所选证据齐备后停止；提交、推送、PR 文案或文档收尾不触发重复 quick/acceptance/delivery。追加运行仅因制品/配置/测试实现变化、未解决的相关失败或新的具体风险。
- 环境/bootstrap 故障先修环境，再补缺失验证；保留首次结果。未通过/未运行不能作为成功证据。失败处理不属于测试选择规则的隐式扩展授权。

运行前在任务记录/交付说明中列出：基线与改动行为、精确选中入口或 `--case`、条件追加与排除原因、复用证据及注册核对。运行后补实际结果和未验证范围。测试报告只维护一份，入口链接它；不为每个开发小步新建报告。

### 常见选择示例

| 情况 | 选择方式 |
|---|---|
| 只改 PG adapter 的一种转换，wire、Worker、调度均未变 | `pg_adapter` + 对应 SQL 专项；没有额外交互证据时不追加 Hudi、全部窗口或全部恢复 |
| 分支已验收，main 之后只有文档变化 | 核对差异与依赖等价，复用分支所选证据，不因合并再跑同一集合 |
| 分支改规划，main 同期改 Worker 输入绑定 | 识别两侧交接契约，验证组合后的相应计划/Worker/真实网络场景；不能只复用各自分支结果，也不直接扩大到无关表格式 |
| 仅补充测试选择规则文字 | 文档、链接、命令/入口名静态核对，不运行测试体；本页本次规则整理适用此项 |

## 2. 标签与命令

### 行为到测试的选择入口

下表用于开发聚焦与最终范围验收的选择，不是独立的 quick/acceptance/delivery 分级。局部改动不要求运行整层；表中入口按实际受影响行为取并集，未改变的路径可说明理由后复用原证据。表中斜线列出候选，按改变的契约选择；不因出现一个模块名就将整行或该模块全选。公共影响不能可靠限定时按第 1 节完整回归。下方具体 SQL 专项说明进一步细化本表，历史批次的运行范围不构成永久豁免。

| 改动行为 | 直接检查入口 | 条件追加 |
|---|---|---|
| PG 解析后的语义转换、权限、参数 | `pg_adapter`、对应 `pg_*` 专项 | 网关/Portal 改变加 `pg_gateway`、`pg_custom_scan`、相关 resident 生命周期；计划/Worker 改变覆盖下两行 |
| BoundPlan、Dataset/RDD、物理规划 | `bound_plan`、`dataset`，按契约加 `local_plan` / `typed_execution` | 对应 `bound_plan_network` / `bound_aggregation_network`、SQL 专项；改变 Stage/Exchange 或 AQE 激活再选网络与恢复 |
| Worker 原生绑定、表达式、执行与输出 | `local_plan`、`worker_local_plan`，按实现加 `native_plan` / `executor` / `worker_node` | 对应 SQL 专项、跨分区/跨 chunk 与错误路径；输出契约变化加真实网络交接、恢复或表写入 |
| 调度、资源预留、选中输出、Shuffle 失效 | 对应 `master_control` / `cluster_registry` / `scheduler_retry` / `worker_resources` | 共享调度或输出选择必须包含 `network_dag_recovery`、相关 `network_resume_*` 和 `network_cluster` |
| 检查点、恢复、取消及结果生命周期 | 对应 `coordinator_checkpoint` / `consumption` / `result_cursor` / `result_stream` | `typed_recovery`、相关网络恢复；涉及取消/Portal 时加 resident 生命周期，表发布加 `network_resume_table` |
| Catalog、内部表、提交与回收 | 对应 `catalog` / `catalog_service` / `catalog_gc` / `internal_transaction` / `insert_context` | `internal_tables`、`pg_internal`、`metadata_loop`、`pg_resident_catalog` 或 `network_resume_table`，按交接选择 |
| 表格式、存储、外部原生提交 | 对应 `immutable_file` / `s3_write` / `hdfs_transport` / `iceberg_encoding` | 相关 scan/write/外部目录 system；Hudi receipt/提交必须含 `hudi_cow`、`hudi_distributed` |
| Console/API 展示与服务组合 | `console_diagnostics`，对应 `console_resident` 场景 | 元信息/PG/查询生命周期变化追加其拥有模块的测试 |
| 公共协议/类型、通用 transport/common、依赖或全局构建 | 相应 codec/组件及真实消费者；先配置和构建预检 | 消费者及兼容/拒绝/恢复边界无法可靠限定时完整 CTest；独立 metadata 按第 4 节另验 |

执行前记录：制品与行为 → 选中入口及原因 → 条件追加/排除原因 → 注册快照 → 结果。具名选择应使用锚定测试名并先预览，避免正则误选；`--no-tests=error` 只防止零匹配，不能检测一个集合中部分入口缺失。需要将期望名单与注册 JSON 逐项比对。`ctest -N` 不会重新配置 CMake，旧 build 的注册不能代表当前源码；先核对依赖 provenance，重新配置成功后再检查 COMMAND/LABELS。

### 层级含义与注册

每个注册测试必须有且只有一个层级标签，至少一个模块标签；缺少分类时 CMake 配置失败。可选测试未注册时不会自动变成已验证。

| 层级 | 含义 |
|---|---|
| `core` | 较小的契约/组件检查；可能使用子进程，不等于纯单元测试或耗时保证 |
| `integration` | 边界集成、服务和专用真实场景；聚焦开发按行为选择 |
| `system` | 较重的综合、存储原生互操作或故障矩阵；受影响时仍必须执行 |

层级不等于严格的单元/集成/端到端隔离，也不表示必须逐层全跑。数量按 CTest 入口计，不等于内部断言或 SQL 条数。历史耗时不作为超时阈值或当前制品承诺；按完整成功制品统计，并将配置/构建、准备、计算/校验和故障等待分开。[2026-10-28 审计](../work-items/test-organization-audit-2026-10-28.md)记录了现有 build 注册差异、历史计时和未实施的提速候选。

模块标签：`master`、`worker`、`frontend`、`table`、`storage`、`plan`、`protocol`、`console`、`tooling`；`recovery` 是跨模块恢复场景标签。模块标签可重叠，是选择入口，不是完整影响分析器。涉及通用 transport/common 但没有对应专用标签时，根据消费者选择双方测试；影响不清楚则全量。

```sh
# 先只读预览具名选择，再执行；ut 是现有 core 的入口别名
python3 scripts/run_tests.py --suite ut --tests master_control cluster_registry --list
python3 scripts/run_tests.py --suite ut --tests master_control cluster_registry
# 按当前已注册的运行状态/重试行为选择，不调用已退役的查询重启命令
python3 scripts/run_tests.py --tests network_cluster scheduler_retry
# 无过滤完整集合，包含独立 metadata 与辅助检查；先准备再统一执行
python3 scripts/run_tests.py --suite all --prepare-only
python3 scripts/run_tests.py --suite all
```

层级不是“quick 通过即可交付”的快捷规则。例：改变共享调度/输出选择，应包含 network_dag_recovery、相关 network_resume 场景及 network_cluster；改变 Hudi receipt/提交必须包含 hudi_cow/hudi_distributed。只有文档或局部独立组件改动才可据实际影响排除它们。

测试提速优先删除重复准备或重复计算，并保留断言、异常检测与故障条件；不要用无依据的缩短等待、降低数据量或跳过相关慢场景换取通过。并发由统一入口的资源槽位和 `--jobs / --build-jobs` 控制，保留原 RUN_SERIAL、故障等待与数据规模；依赖复用必须通过版本/源码摘要预检。层级耗时仅用于选择与诊断，不承诺 1～2 分钟完成。

## 3. 原 network_cluster 的历史拆分对应

下表保存旧持久查询恢复阶段的拆分对应，不代表当前注册或支持能力。当前不支持 master 重启后的查询恢复，network_resume_* 与 network_dag_recovery 已退出注册；当前 network_cluster 使用 --memory。实际集合以统一入口对当前 CMake 源码和配置后注册的核对为准，不能按历史名单要求恢复已退役机制。

| 新注册测试 | 原场景 |
|---|---|
| `network_lifecycle` | 原 40 轮 WorkerServer/NetworkServer 启停及 RPC 检查 |
| `network_dag_recovery` | 原 run_concurrent_recovery：真实 Worker 上游修复、兄弟分支继续执行 |
| `network_resume_mirror` | recovery_source=0：保留历史测试名，现验证 Coordinator SIGKILL 后向原 Worker 核对并复用输出，无 Master 镜像 |
| `network_resume_remote` | =1：核对无 Master 镜像条件下的远端选中输出恢复 |
| `network_resume_recompute` | =2：原 Worker 输出丢失后重算 |
| `network_resume_repeated` | =3：恢复中再次崩溃、Attempt 单调分配 |
| `network_resume_budget` | =4：再次崩溃后保留原重试预算与失败围栏 |
| `network_resume_table` | =5：表写输出交接恢复、拒绝普通查询错误入口 |
| `network_cluster` | 原 run 的其余全部内容：表 sink/交接、去重、扫描/Join/聚合、输入丢失/级联修复、取消、Worker 失效、永久错误和预算 |

该历史拆分曾保留真实故障断言；源码遗留入口不构成继续支持的承诺。当前运行中重试/失效、内存状态和原生表提交仍按各自现行入口验证；统一脚本不重新启用查询重启恢复。

## 4. 环境预检与最终验证

按改动需要完成配置/构建及模块边界检查，再确认所选测试已注册；已证明未变的环境/注册预检可复用。PG 安装的 `portal-build.json.patch_sha256` 必须匹配当前 `patches/postgresql/0001-portal-engine.patch`；不匹配时按[部署隔离](../guides/deployment/frontend.md#升级与部署隔离)准备新依赖目录，重新配置时同时清除旧 `CSPARK_PQ_LIBRARY` 缓存。`ctest -N` 不刷新注册，必须在配置成功后逐项比对预期名单；不能只检查总数。涉及完整集成时，核对 `ctest -N` 中 Hudi、S3、PG resident、metadata、console 及拆分网络矩阵；测试数会随可选依赖不同，不能固定一个总数或以退出码零掩盖测试缺失。可用 `ctest --test-dir build --show-only=json-v1` 检查 COMMAND、LABELS 与注册集合。

主构建与独立元信息服务分别选择：修改 `services/catalog`、其共享实现或公共交接时，追加该独立构建内受影响测试及必要真实交接；仅因主工程合并/系统测试不追加未受影响的 metadata 测试。需要全项目完整回归时，两套构建均需覆盖，独立范围通过 `python3 scripts/run_tests.py --tests iceberg_store metadata_runtime` 选择，`--suite all` 自动包含该构建。不把第二套构建遗漏为“全量通过”。

最终制品只补齐所选集合中缺少的有效证据，不按阶段重复运行已覆盖入口；需要完整回归时准备完成后统一运行一次。失败后先区分环境/bootstrap 与真实测试失败，修复后按实际变更重验；只有新增变化或未解决风险才扩大复验。纯文档收尾不触发引擎回归。历史运行记录保留，不追改为当前规则。

## 5. 网络结果比较的计算复用

双向 EXCEPT ALL 继续检查额外行、缺失行、NULL 和重复次数。expected 和 actual 通过 MATERIALIZED CTE 各计算一次，再双向比较；避免将带大量计算的 oracle 或 Join 在一条验证语句中重复执行。仅改变测试 oracle 的计算组织，不缓存跨场景结果、不减少对晚到结果前后两次检查。

## 6. 网络综合项计时与直接计划 fixture

network_cluster 每个 PASS 场景后打印 `TIMING <名称> <秒>`，表示上个计时点至该点的墙钟时间，包含本组准备、执行及校验，不是纯算子耗时；首项含 fixture。CTest 整项还包括进程初始化和最终清理，不能把分段累计当作严格端到端时间，不凭总耗时缩减故障等待。

网络固定场景由 tests/master/network_plan_fixture.hpp 显式构造 owned 计划：单来源使用 v4 typed graph，双来源 Join 使用现有 v3 relational 计划。SQL 字符串只用于原 DuckDB 双向 EXCEPT ALL oracle，不再交给 PG/Python 编译。source Schema/固定身份、分区、数据、结果及全部网络故障断言保持；CLI sql/explain 场景使用已有 --bound-plan，明确不是 SQL parser 验证。

`pg_network_frontend` 是正式 resident PG 前端专项，检查注释/带引号别名、未知字段/关系、非法分组/歧义列、SELECT INTO 拒绝、语法错误及每次错误后的正常查询。网络测试本身不连接或启动 PG。

原 scripts/test_network_planner.py、专用 test_network_planner_session.py/pg_private_session 和 query.py 的 CSPARK_PRIVATE_PG_TEST_SOCKET 转发分支已删除。其历史复用证据保留在[旧交付记录](../work-items/master-dag-integration.md)，不能当作当前执行路径；新的迁移与验证见[网络直接计划记录](../work-items/network-direct-plan-2026-10-28.md)。其余消费者也已迁移，旧私有编译器及构建入口已删除；最终验收范围见[退役记录](../work-items/private-planner-retirement.md)。

## 7. 其他私有 PG 重复准备

原 `frontend` 已整理为 `planning_contracts`（tests/plan/planning_contracts_test.cpp）：保留表达式/字段身份、类型、Schema 发现、owned 计划 lowering、Auto/Shuffle、codec 和恢复描述检查，直接构造输入计划，不链接 frontend/CLI、不套私有 Planner、不启用 private debug。仅针对旧 PG 编译器的固定版本和不支持特性断言删除；已有 bound_plan 覆盖的重复聚合类型/阶段断言去重。逐项取舍与实际结果见[旧测试取舍审计](../work-items/legacy-test-retention-2026-10-28.md)。

`iceberg_scan`、`s3_scan` 已改为直接构造 owned BoundPlan 并调用既有 lowering，不启动私有 PG；其 CTest 命令不套 Planner wrapper，不设置 private debug，scan_test 不链接 frontend/CLI 库。快照、分区、空输入聚合、DuckDB 双向结果比较、对象缺失和 Worker 故障断言保留。末尾 CLI 检查使用已有 `--bound-plan` 验证 Catalog 固定快照交接，不再承担 SQL 解析/绑定覆盖；正式 SQL 覆盖归 resident 前端专项。实施与实际证据见[扫描测试直接计划迁移](../work-items/scan-direct-plan-2026-10-28.md)。

`file_tables`、`hudi_cow` 已使用 `open_table_plan_fixture` 生成显式 owned 计划，通过其 CLI 的 `--bound-plan` 输入执行，不再启动私有 PG，也不连接 resident PG。普通文件发布及 Hudi 原生互操作、固定读取、进程故障、回滚和归档断言保留；独立 Spark oracle 保留。更新前/更新后/旧 receipt 的 Schema 由 fixture 分别声明并经运行时严格核对。此组不再承担 SQL 编译覆盖，证据见[Hudi 直接计划迁移](../work-items/hudi-direct-plan-2026-10-28.md)。

`hudi_cow` 的七次原生 Spark oracle 请求通过单项内专用 JVM 串行执行，每次使用 fresh SparkSession、清理 shared cache 并 refreshByPath 后新建读取，不缓存 Dataset/结果；writer、故障 agent 和被杀进程仍独立。默认单次 oracle 命令保留；`--oracle-session` 仅测试使用。启动/请求均有 deadline，父测试在 finally 关闭 stdin、等待并在超时时终止自己持有的进程。脚本在 artifacts 写 command-timings.json，单列 oracle 启动时间；命令计时不包含所有直接 Popen 故障步骤，不能当作完整端到端分解。Java oracle 源码变更后须重建，推荐使用表指南中的隔离构建及 CSPARK_HUDI_TEST_ORACLE 配置，不覆盖正在使用的安装。

`hudi_distributed` 的四次原生 Spark read 同样使用单项专用 OracleSession，正常 read 使用新 session/缓存清理，写入者、fault agent、Worker 死亡、orphan 围栏和回滚进程仍独立；保留其原 150 秒命令等待上限。`internal_tables` 则由 internal_plan_fixture 每次从真实 Catalog/内部快照或写入 Parquet 生成固定来源计划，经 internal-sql --bound-plan 执行，保留历史版本、未知提交、SIGKILL、回收及旧计划拒绝，不启动 PG。见 [Hudi 记录](../work-items/hudi-direct-plan-2026-10-28.md)和[内部表迁移](../work-items/internal-direct-plan-2026-10-28.md)。

四组 Python 后端契约现为 `bound_plan_contracts`、`relational_contracts`、`aggregation_contracts`、`catalog_contracts`，使用原生具名计划 fixture，保留 DuckDB bag/type oracle、NULL、快照推进、UUID/Schema 错配和无回退断言。SQL parser/绑定覆盖由正式 resident 专项承担。元信息与控制台 seed、服务集成及 S3/HDFS 读取同样使用固定计划；metadata_loop 的 resident SQL 交接和控制台真实前端仍保留。

Hudi 不再重复普通 file_tables 的前置段；普通文件发布及公共参数拒绝由 file_tables 独立覆盖，Hudi 的数据量、原生 oracle 与故障场景保持。


SQL单元格标量需求域：`pg_deferred_scalar`覆盖VALUES中的空/单/多行、NULL、CASE/COALESCE、纯JOIN/分组/HAVING/DISTINCT/集合RHS、准备参数、前缀/零行/排序完整域OFFSET/LIMIT及MATERIALIZED完整域，并在停PG后对排序结果和零行输入各验证v58保存图三种恢复。修改受控标量表示或callback时同时选择`local_plan`、`worker_local_plan`；修改参数连接/类型时选择`pg_adapter`、`pg_values_subqueries`。这是受影响聚焦集合，不是全仓或完整SQL兼容验收。


显式整数CAST的分组定型修改选择`pg_cast_boundary`与`pg_adapter`；改变JOIN局部namespace时另运行resident `--case join-using`；改变分组绑定/隐藏目标时，另运行resident `--case grouping-sets`覆盖既有多键NULL、重复集、空总计、HAVING/窗口，并选择受影响的`pg_values_subqueries`。CAST专项同时检查PG初始合并后的不同类型域、GROUPING位序、缺席键NULL、别名/ordinal、准备参数、普通GROUPING零值及停PG保存图恢复；不能以单域分组集绿灯证明初始合并的多域正确。


`pg_correlated_subquery`注册既有相关标量/EXISTS专项与有键约束GROUP BY/HAVING扩展，含原始Q32/Q92不变哈希检查、空组与COUNT零值、NULL键、外层重复、结果类型、准备参数及三种停PG恢复。修改相关语义重写时同时选择`pg_adapter`及受影响的`pg_exists_subquery`；未证明多行或可失败体需检查明确拒绝，不能只验证匹配行。该入口是integration，不能据此宣称一般Apply或所有相关子查询完整。


日期时间RANGE：`pg_calendar_range`使用独立、未加载cspark的PG17.4实例作本地窗口oracle，业务VALUES和保存图仍走C++。覆盖DATE/TIMESTAMP、混合分量、前向游标、升降序/NULL位置、EXCLUDE、空帧、按需取值与参数；恢复前停止业务及oracle两个PG。改变日历帧/边界回调选择`local_plan`、`worker_local_plan`、`dataset`、`pg_adapter`，同时运行`pg_range_offsets`/`pg_floating_range`核对旧布局与边界，取值映射变化另选`pg_window_values`；Worker含6000行peer/无穷/NULL/EXCLUDE跨chunk证据。有限LIMIT与未开放时间键仍显式门禁，不以普通RANGE成功证明需求域已完成。


交叉空帧修正选择`worker_local_plan`、`pg_range_offsets`、`pg_window_frames`、`pg_window_values`，并用`pg_floating_range`、`pg_calendar_range`检查共享边界和方向选择。`pg_range_offsets`新增独立行集oracle，不能用已知会返回负COUNT或EXCLUDE TIES误取行的原生窗口作此边界oracle；保留非空恢复图，另加共享空帧COUNT/取值图的三种停PG恢复。6000行ROWS/GROUPS/RANGE验证NULL peers及排除，输入与故障强度沿原规则。

窗口聚合可失败参数：选择`pg_aggregate_demand`与`worker_local_plan`；前者使用未加载cspark的独立PG17.4对照空帧、EXCLUDE、未访问/已访问错误、多参数COUNT、NULL、类型、分区/组合、参数与LIMIT，并在停止两套PG后执行保存共享图的三种恢复。后者对ROWS/GROUPS/RANGE各6000行验证空帧和选中行、字符串状态生命周期，另以完整6000行分区只取一个输出验证原生向量分批。共用投影需求限制或帧绑定变化时加`pg_ntile`、`pg_window_values`、`pg_window_frames`及精确/浮点/日历/TIME RANGE专项；前端门禁变化另选`pg_adapter`。不以小帧成功宣称容量/性能或一般有限消费者完成。



TIME RANGE：`pg_time_range`复用隔离PG17.4 oracle，验证忽略月份/天数、微秒符号、24:00、不回绕、极大微秒/无穷、升降序/NULL/EXCLUDE、参数和共享图恢复。改变通用时间边界绑定时选择`pg_calendar_range`；改变私有键/窗口框架时选择`worker_local_plan`、`pg_floating_range`、`pg_range_offsets`，版本/最低片段变化选择`local_plan`、`dataset`、`pg_adapter`。Worker含两组6000行TIME，分别为月/日负值但零微秒的peer帧及INT64_MAX微秒覆盖真实TIME域；期望用独立关系计数，不用原生TIME加法作RANGE oracle。

REGR_COUNT求值边界：选择`pg_regr_demand`、`pg_aggregate_demand`、`local_plan`、`worker_local_plan`、`dataset`与`pg_adapter`。新专项以独立PG17.4的非预排序聚合路径作FILTER保护oracle，记录`enable_presorted_aggregate=off`且不改变业务PG配置；默认预排序路径的提前错误另有诊断证据。覆盖NULL与错误两种参数顺序、DISTINCT、HAVING、FILTER/空输入、参数、普通COUNT旧契约及v61保存恢复；Worker各6000行验证pair NULL/去重域、错误零交付、空帧与普通COUNT窗口短路。已有resident `--case regr-count/count-partial/multi-count/window-multi-count`用于原OID权限、partial/merge及原COUNT路径的兼容验证，不用新的REGR规则改写其既有期望。

聚合输入域与PG预排序：选择`pg_count_domains`、`pg_regr_demand`及`pg_adapter`，再按影响检查原resident的`aggregate-distinct/aggregate-filter/multi-count/count-partial/window-multi-count`与成对统计DISTINCT专项。新用例以独立选中行/去重pair计数作oracle，验证其他聚合完整域、ROLLUP、外连接NULL、重复UNION、子查询显式Sort→Limit/Offset、用户物化投影错误、参数与会话GUC的成功/规划异常恢复；保存共享图在停止PG后按三种恢复模式验证。不得用PG默认预排序下的提前参数错误作为C++逻辑求值oracle。

窗口聚合FILTER转换仅改变PG adapter时，选择现有`pg_aggregate_demand`：已含独立PG对照、COUNT(*)/NULL/参数、ROW/GROUP/RANGE与EXCLUDE/排名取值、恒NULL参数前谓词错误、可失败参数保护、类型重定型及共享图停PG三种恢复。原生CASE/帧回调和协议未改变时复用其既有core/跨chunk证据，不重复全仓或所有窗口专项；改动原生框架时再按受影响范围选择。验证报告继续保留未决RPC风险。

TIMESTAMPTZ纯微秒RANGE：`pg_instant_range`为专用resident入口（--case timestamptz-range），覆盖独立PG在UTC/America/New_York/Asia/Shanghai下的帧、夏令时两个不同时间点、24小时与1天差异、NULL/无穷/EXCLUDE/取值/FILTER、参数与停PGv62恢复。协议/原生键变化时选择`local_plan`与`worker_local_plan`；后者含6000行时间点及独立epoch微秒计数。月/日与有限消费者仍检查明确门禁；仅注册或文档变化不重复已用同命令、同制品取得的专项证据。

整数生成器：`pg_integer_series`（--case integer-series）以独立PG对照单FROM/ordinality、端点/步长/NULL/错误、参数/Describe/原函数ACL、JOIN/CTE/集合/窗口/子查询及v63停PG三种恢复。协议/Worker变化选择`local_plan`与`worker_local_plan`；master零需求降低选择`dataset`，检查优化器on/off、原图不变和共享根仍被其他消费者引用。改变原扩展门禁时再选`pg_extension_assessment`，其中已支持的两种整数FROM形状需验结果，其余递归/target/lateral/zip/UNNEST/UDF保留拒绝。不把注册或输出文案调整当作运行制品变化而重复全部集合。

普通消费者标量需求域：`pg_scalar_consumers`对独立PG检查普通SELECT/CASE/COALESCE/WHERE、聚合/HAVING、窗口、JOIN/集合/DISTINCT、空输入与LIMIT/OFFSET；保留原NUMERIC缩窄和时间戳转换失败形状为明确门禁。修改此转换时聚焦选择本入口、`pg_deferred_scalar`与`pg_adapter`，不默认全量。新恢复fixture模式`bound-aliases`只接受同表、同Schema、同快照的多个逻辑别名；故障前确认所有前置Task已完成，删除全部Worker制品并换incarnation后，要求所有前置Task恰好修复一次，保留冻结图与预算拒绝。原`bound`单来源检查保持，异表别名必须在调度前拒绝。

SQL表达式UDF主路径：`pg_sql_udf`使用sql-udf-contract入口，验证五种基本结果、嵌套、缓存内层函数替换和撤权，以及易变拒绝。PG core补丁变化必须先在新的依赖/部署目录构建；本批按加速要求只运行此入口的同命令主路径，不扩大为完整PG/引擎/恢复回归。同入口另验默认、反序命名、混合调用和默认表达式内的嵌套UDF；复杂实参求值和持久重放仍待后续验证。

日历帧表达式：`pg_calendar_expression`对独立PG通用计划检查五种INTERVAL算术、COUNT/FIRST/LAST、普通/空输入除零和LIMIT0不初始化；暂停一个真实Portal检查持久片段版本64。协议结构改动另选`local_plan`；本批仅此两项，未扩张旧窗口全套或恢复。旧calendar/time专项NULL参数预期同步为远端XX000，但本批未重跑这些入口。LAG/LEAD忽略帧表达式已由下述初始化专项接入。

窗口初始化：`pg_window_initialization`用独立PG通用计划对照ROWS/GROUPS整数表达式、LAG/LEAD/NTILE忽略帧时的初始化及RANGE游标错误，含NULL/负偏移、空输入、LIMIT0。结构改动另选local_plan；不默认重跑旧窗口/恢复/全量集合。旧ROWS/GROUPS/LAG错误断言同步为Worker远端XX000；旧大专项未据此声称已重跑。

相关比较EXISTS主路径：`pg_comparison_exists`对独立PG检查五种比较和双操作数方向、NULL/空/重复、NOT、未求值目标、共享CTE/CASE/LIMIT与聚合FILTER，原9条结果并新增F11原多条件门禁SQL的结果断言；计算键仍明确拒绝。仅PG转换模块变化时运行此入口并构建模块即可，复用未改v47协议/Mark内核证据，不默认重跑全量或恢复。

多比较相关EXISTS：`pg_compound_exists`对独立PG检查8条AND/多字段/同字段去重、NULL/重复/NOT、共享CTE/CASE/LIMIT与聚合FILTER，保留“分别可满足但不能同一行满足”的原SQL。无等值键双范围用例必须判false，防止固定DuckDB多条件NestedLoop Mark的OR式匹配；Worker使用私有公共键保留原生Hash Mark完整AND。另选local_plan验证66往返、65拒绝、nullable模式与新模式隔离；不默认全量/性能/恢复。F10原多条件拒绝已转正，旧证据按基线保留。

布尔相关EXISTS：`pg_boolean_exists`对独立PG检查8条OR/AND分支、NOT/NULL/重复、纯局部分支、共享CTE/CASE/LIMIT及聚合FILTER；无ORDER BY的局部OR原SQL按完整bag比较，保留False/True数量与重复。另验128个相关组合超过64预算及可失败RHS拒绝。修改参数连接边界另选pg_adapter；本批无新协议/Worker实现，不默认回归其全套或恢复。F11原OR门禁SQL已转正，历史证据保留。

纯表达式相关EXISTS：`pg_expression_exists`检查8条CASE/COALESCE、等值/范围、整数扩宽、常量RHS空域、OR、NULL/重复和共享CTE/聚合FILTER，对照独立PG。另保留缩窄CAST、MOD除零及单操作数混合内外字段的原始拒绝SQL。仅PG转换模块变化，复用未变协议/Mark内核证据，不默认完整引擎或恢复回归。

F14复用`pg_expression_exists`，追加纯VALUES右源的比较EXISTS、共享MATERIALIZED CTE与OR、相关COUNT和空过滤，含NULL与重复值；保留PG常量折叠22012及原三类0A000边界。只构建转换模块并跑此主路径，无新增wire/Worker或恢复验证。

F15仍复用`pg_expression_exists`：DISTINCT及DISTINCT ON目标、NOT、等值与OR、NULL/重复VALUES，以及未用MOD目标不执行，对照独立PG。此证据不覆盖相关DISTINCT标量、LIMIT/OFFSET、聚合/HAVING或SRF。

F16复用`pg_expression_exists`：纯相关EXISTS的LIMIT 1、LIMIT 3/NOT、LIMIT NULL/DISTINCT/OR以及VALUES上的折叠正数LIMIT，对照独立PG；未验证零/动态/OFFSET与可失败RHS需求域。

F17复用`pg_expression_exists`：纯RHS的OFFSET 0/NULL、等值相关OFFSET 1/2与COUNT阈值、重复/NULL VALUES、NOT及外层分组；正数LIMIT/NULL组合对照PG。非等值正数OFFSET、动态值和可失败需求域尚未覆盖。

F18复用`pg_expression_exists`：LIMIT 0/折叠零值、NOT、DISTINCT/OR、聚合FILTER，以及内表仅授id列而引用amount仍42501。保留原子查询关系/权限元数据，无OFFSET的纯WHERE相关是当前边界。

F19复用`pg_expression_exists`，追加全局相关COUNT/MIN/MAX的COALESCE、CASE、无损BIGINT扩宽等值键及HAVING，含NULL、缺匹配、重复VALUES。新计算键要求完整纯RHS；显式GROUP BY及外层组后计算键仍未开放。

F20复用`pg_expression_exists`：显式GROUP BY为相关键的COALESCE/CASE/无损CAST，标量COUNT/MIN/MAX、HAVING及EXISTS，NULL/重复VALUES和无匹配；反例按label相关却按id分组仍0A000，不能将多组静默压成单值。外层组后计算键仍未开放。

F21复用`pg_expression_exists`：普通外层GROUP BY后的COALESCE相关COUNT/MAX、内外双分组/HAVING，以及外层HAVING消费者，NULL组对照独立PG。定型后逐引用字段重查分组身份；ROLLUP/GROUPING SETS计算键仍拒绝，不能沿直接字段的缺失键补值。

G8在`pg_expression_exists`补五条关系组合主路径：相关聚合经共享MATERIALIZED CTE后LEFT JOIN/HAVING/排序LIMIT OFFSET、共享CTE/UNION去重、内联CTE/ROWS窗口、INTERSECT/EXCEPT及VALUES EXISTS、DISTINCT/COALESCE/LIMIT。比较完整独立PG结果，仅证明这些组合，不代表一般相关标量、恢复或全部矩阵通过。

F22复用`pg_expression_exists`：非聚合纯等值相关标量的单行、零行NULL、原NULL值、重复NULL/重复行的多行错误，以及CASE未选分支不触发基数错误。新部署由pg_frontend.py安装签名守卫，旧部署保留，不据此证明持久重放或一般有限消费者需求域。

F23复用`pg_expression_exists`新增有限无排序LIMIT、ORDER BY id/LIMIT 1、LIMIT 0、COALESCE短路及聚合FILTER的相关标量需求检查。保存sorted-scalar-demand.bound供检查转换边界；实际新增图未做停PG重放。C++转换变化追加pg_adapter聚焦验证。

F24复用`pg_expression_exists`：BOOLEAN相关标量的true/false/NULL及零行，真假重复仍报多行错误；OFFSET 1结果对照PG，OFFSET 3跳过重复行的错误也对照PG21000（当前远端映射XX000）。错误路径必须对照oracle，不能把应报错的OFFSET当成正结果。

F25复用`pg_expression_exists`：普通外层GROUP BY后非聚合相关标量的值/计数、BOOLEAN与缺匹配、CASE未访问重复行、HAVING消费者和真实重复组错误。错误对照PG21000，远端仍XX000；ROLLUP/GROUPING SETS仍门禁。

F26复用`pg_expression_exists`：ROLLUP/GROUPING SETS直接字段相关键的非聚合标量、汇总组NULL、BOOLEAN、CASE抑制重复行及实际重复明细组错误。计算键ROLLUP仍门禁；空外层、多键CUBE与持久重放未由这三条结果证明。

F27复用`pg_expression_exists`：ROLLUP/GROUPING SETS中外层直接键与RHS COALESCE/CASE纯计算键，非聚合NULL标量及COUNT/MIN，含实际NULL明细组与省略键汇总组。外层计算键仍未接。

F28复用`pg_expression_exists`：ROLLUP/GROUPING SETS的无损整数CAST外层键（非聚合标量/COUNT）和nullable BOOLEAN NOT外层键，对照PG；COALESCE外层键仍0A000。只声明原纯度白名单内、逐字段NULL传播的表达式子集。

F29复用`pg_expression_exists`：纯等值相关标量DISTINCT的重复整数/重复NULL/重复文本，零匹配，以及NULL与非NULL并存仍报21000语义（远端XX000）；不把COUNT DISTINCT忽略NULL当作正确基数。

F30复用`pg_expression_exists`：DISTINCT ON键等于唯一输出的整数/NULL/TEXT，混合NULL与非NULL仍报基数错误；TIMESTAMP普通DISTINCT检查类型贯通。键为id而输出label的排序选行形状仍0A000，不把它改成MIN(label)。

H5复用`pg_expression_exists`加入force_generic_plan的generate_series CASE/COALESCE参数五组，覆盖NULL参数/NULL条件、条件分支、方向空集和WITH ORDINALITY，并追加pg_adapter聚焦测试；未重跑原integer-series恢复入口，公共保存图仍为v63字面值。

H6在`pg_expression_exists`新增force_generic_plan序列参数的整数方向比较及AND/OR/NOT三值条件六组，覆盖降序、UNKNOWN选择ELSE、NULL端点；C++变化追加pg_adapter聚焦验证，无协议/Worker变化。

H7在`pg_expression_exists`新增force_generic_plan的简单BOOLEAN CASE及IS TRUE/FALSE/UNKNOWN/NOT FALSE参数六组，保留NULL匹配跳过、非NULL布尔测试结果及WITH ORDINALITY；一般函数/算术和LATERAL仍未接。

H8在`pg_expression_exists`增加通用计划的整数GREATEST/LEAST范围钳制与NULLIF(step,0)五组，检查忽略NULL候选值、NULL步长空集、正负步长及ordinality；无新协议/Worker，追加pg_adapter聚焦测试。

H9在`pg_expression_exists`补SELECT generate_series独立入口、按输出倒序LIMIT、LIMIT 0/WHERE false保护零步长、通用计划CASE/COALESCE参数；原integer-series入口的同一旧门禁SQL转为正结果，不删除原查询。未重复运行其恢复大入口。

H10在`pg_expression_exists`补目标整数SRF的TEXT/NULL/BIGINT常量伴随列、按生成值排序LIMIT、零步长LIMIT 0，以及force_generic_plan CASE参数伴随列的true/false/NULL条件。输入行、多生成器和可失败伴随表达式仍门禁。

H11在`pg_expression_exists`新增原target_series门禁SQL的正结果、输入行降序展开、空输入、NULL端点、排序LIMIT/OFFSET；extension-assessment同一原SQL移至supported列表。步长可能失败及可失败输入不因此开放，无恢复大入口重跑。

H12在`pg_expression_exists`保留原DISTINCT ON常量键+目标序列的1/3行失败SQL，修复后应3行；另验输入DISTINCT ON先去重再展开、生成值参与ORDER时先展开再去重、普通DISTINCT的展开行集。无新协议/Worker。

H13在`pg_expression_exists`补目标SRF的内联CTE、MATERIALIZED CTE、同一共享CTE自JOIN、CTE DISTINCT ON种子及空CTE五条PG对照。CTE列表随种子迁移，递归/写入CTE仍门禁；无恢复大入口重跑。

H14在`pg_expression_exists`补COUNT全局聚合种子、GROUP BY/HAVING+MIN、空输入全局COUNT、空显式分组及普通DISTINCT在展开后去重五条PG对照。窗口、GROUPING SETS、可失败聚合/步长仍门禁，不声称一般ProjectSet。

H15可用`test_pg_resident.py ... --case grouping-series`独立运行五条汇总种子对照（同一列表也保留在pg_expression_exists中），包含ROLLUP、CUBE、空输入汇总组、重复GROUPING SETS及HAVING。仅推导模式泄漏会使GROUPING全0，专项必须核对实际标记和计数；C++变化追加pg_adapter测试。

`pg_window_prefix`独立对照PG验证LAG/LEAD可失败value/default的同序无分区LIMIT/OFFSET前缀，及反向排序需要错误的完整域。修改该任务私有投影识别时同时选择`worker_local_plan`；不将此入口替代分区/Filter掩码、可失败offset或恢复验证。

W2在`pg_window_prefix`保留前三条LAG/LEAD，新增FIRST/LAST/NTH安全固定索引下的帧value有限前缀，包含OFFSET；反向排序错误边界保持。Worker改动仍选择`worker_local_plan`，不把value延迟当作NTH索引延迟证明。

W3在`pg_window_prefix`增加动态NTH索引的未请求0/除零、NULL索引保护value、GROUPS/EXCLUDE空帧，并核对空帧非正索引PG22016；新回调改动仍运行`worker_local_plan`。不据此证明分区/Filter有限需求或所有RANGE错误优先顺序。


## 8. resident 专项分段计时

测量已有入口时可显式开启计时；默认关闭，不改变测试注册、断言或隔离：

```sh
CSPARK_RESIDENT_TIMING=1 ctest --test-dir build -j 1 --no-tests=error --output-on-failure -V -R '^(pg_sql_udf|pg_window_initialization)$'
```

直接调用 `scripts/test_pg_resident.py` 时也可添加 `--timing`。每个入口在自己的 artifacts 目录写 `timing.json`，并输出 `TIMING resident` 汇总；正常提前 return 和可捕获异常均经过原清理路径后写入，外部 SIGKILL/CTest 强制超时不保证生成记录。

| 阶段 | 计时范围 |
|---|---|
| data_preparation | 通用/类型专用 DuckDB 数据生成、Parquet 写出及 master 参数准备 |
| coordinator_start / worker_start | 启动各初始服务并等待原有 ready 输出 |
| frontend_init | 密码文件准备、部署命令与 PG initdb |
| frontend_start_bootstrap | 首次启动 PG、安装原有扩展函数和 FDW |
| source_binding | 连接客户端、逐来源执行原 bind 命令与条件类型绑定 |
| oracle_start | 两类公共独立 PG oracle 的 initdb 与就绪等待；未使用者无此项 |
| scenario_execution | 专项正文，含 SQL、oracle 校验、场景专用准备、后续 Worker 启动及恢复，不是纯引擎计算时间 |
| cleanup | 原客户端/PG/子进程清理和日志关闭 |

分段互不重叠，相同阶段多次进入累加。总时间从创建 artifacts 后到清理完成，不含 Python 启动/import，也不含计时文件写出及进程退出；与 CTest 墙钟的差值不能全部归为解释器开销。`body_ok` 与 `cleanup_ok` 分别记录正文和清理是否正常退出，均不替代 CTest 结果。失败正文时间包含等待和未完成场景，必须与成功样本分开。源码、测量结果和未计时对照见 [resident 计时记录](../work-items/resident-timing-2026-10-28.md)。

## 9. resident 来源绑定的进程开销

resident fixture 保留 `orders` 的真实 `pg_frontend.py bind` 命令行路径，其余来源使用测试已有的 PG wire 客户端发送相同 SQL。每个来源仍分别在两个新 backend 中查询 `cspark_source_ddl`、执行 `BEGIN / CREATE SCHEMA / DDL / COMMIT`；不共享会话、不缓存 DDL，不改变表顺序、来源校验、权限、数据或故障场景。失败立即终止准备，连接在 finally 中关闭，未提交事务由 PG 回滚。普通 22 个来源由此减少 21 个 Python 和 42 个 psql 子进程，连接数不变。

辅助路径检查命令为 `python scripts/test_resident_binding.py`（使用能导入测试依赖的 Python）；这是直接脚本检查，尚未注册为 CTest 入口。实际场景及单次前后计时见[绑定提速记录](../work-items/resident-binding-speed-2026-10-28.md)，不将样本收益外推为完整回归收益。
