# 测试选择与完整覆盖

核对日期：2026-10-29。本文维护开发与集成的验证规则；测试标签以 `cmake/TestLabels.cmake` 为准。改变测试组织不改变产品架构、断言、故障强度或支持范围。

环境准备、注册检查与测试执行统一通过[测试入口](runner.md) `python3 scripts/run_tests.py`。下文 CTest 命令解释内部选择语义，不作为调用者绕过统一预检的第二入口；并发和只读复用安装也必须通过脚本参数控制。

## 1. 选择规则

### 基本原则

默认运行“本次行为变化需要的新证据”，而非默认运行某个模块、某一整层或全仓库。按行为、调用链和跨模块契约分析，文件路径与标签只用于找候选，不能独自决定范围。慢测试若覆盖真实受影响边界仍须选入；未受影响的测试不因提交、交付或合并动作而追加。

一次选择应能回答：改变了什么行为、由哪个测试观察到、哪里可能受到连带影响，以及哪些已有证据仍然有效。没有实际变更或未解决的相关问题，不重复同一制品的同一测试。验证说明可在交付回复中完成，不要求为每次内部实验新增长期文档。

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

运行前在任务记录/交付说明中列出：基线与改动行为、精确选中入口或 `--case`、条件追加与排除原因、复用证据及注册核对。运行后补实际结果和未验证范围。实际报告由统一入口生成；交付说明只报告所选范围、结果与限制，不为开发小步新增长期文档。

### 测试产物的保留边界

验证证据通常指实际命令、源码/制品与依赖摘要、配置、结果报告及定位问题所需的日志；不等于每次运行的完整目录。成功测试的临时数据库、复制的模块、Worker 中间输出及可重新生成的输入不作长期证据保留。失败或中断时，仅为尚未解决的问题暂留必要现场；问题关闭后可以回收，不因曾经失败而永久保存。

清理已合入的 worktree 时，先核对未提交改动、活跃进程、在用安装与尚未解决的问题，再按需要保留上述轻量证据。保留方式按实际需要选择；将整个 `runs/`、`build/` 或 `.deps/` 搬回主工作区或压缩归档，不是默认交付步骤。仍在使用的部署、共享依赖、用户数据和明确要求保留的复现输入不属于临时测试现场。

清理由创建现场的夹具负责，而不是 runner 扫描或备份整个目录。`pg_resident`（含共用该脚本的具名专项）、`pg_internal`、`pg_resident_catalog` 和 `console_resident` 在测试成功且进程清理完成后，通过 `test_fixture_cleanup.cleanup_frontend` 删除本次私有 frontend 的 `data/`、`modules/`，并在 `retained-config/` 保存 PG 配置、在 `fixture-cleanup.json` 标记实际移除项。存在 `postmaster.pid`、路径越界或目录为符号链接时拒绝删除；清理异常使入口失败，不能报告完整成功。正文失败、中断以及控制台 `--preview` 不删除现场。此行为不适用于普通部署或尚未接入的其他夹具，也不清理用户输入、Catalog/Worker 数据或安装目录；失败现场按实际诊断需要后续回收。聚焦边界检查入口为 `fixture_cleanup`。

### 常见选择示例

| 情况 | 选择方式 |
|---|---|
| 只改 PG adapter 的一种转换，wire、Worker、调度均未变 | `pg_adapter` + 对应 SQL 专项；没有额外交互证据时不追加 Hudi、全部窗口或全部恢复 |
| 分支已验收，main 之后只有文档变化 | 核对差异与依赖等价，复用分支所选证据，不因合并再跑同一集合 |
| 分支改规划，main 同期改 Worker 输入绑定 | 识别两侧交接契约，验证组合后的相应计划/Worker/真实网络场景；不能只复用各自分支结果，也不直接扩大到无关表格式 |
| 仅补充测试选择规则文字 | 文档、链接、命令/入口名静态核对，不运行测试体；不因规则文字变化运行测试体 |

## 2. 标签与命令

### 行为到测试的选择入口

下表用于开发聚焦与最终范围验收的选择，不是独立的 quick/acceptance/delivery 分级。局部改动不要求运行整层；表中入口按实际受影响行为取并集，未改变的路径可说明理由后复用原证据。表中斜线列出候选，按改变的契约选择；不因出现一个模块名就将整行或该模块全选。公共影响不能可靠限定时按第 1 节完整回归。专项选择按下方行为分类与统一入口的源码名单核对，不沿用历史批次的固定范围。

| 改动行为 | 直接检查入口 | 条件追加 |
|---|---|---|
| PG 解析后的语义转换、权限、参数 | `pg_adapter`、对应 `pg_*` 专项 | 网关/Portal 改变加 `pg_gateway`、`pg_custom_scan`、相关 resident 生命周期；计划/Worker 改变覆盖下两行 |
| NativeQuery、Dataset/RDD、物理规划 | `native_query_contract`、`native_fragment_codec`、`native_physical_pipeline`，按契约加 `local_plan` / `typed_execution` | 对应 native 网络、PG SQL 专项；改变 Stage/Exchange 或 AQE 激活再选网络与恢复 |
| Worker 原生绑定、表达式、执行与输出 | `local_plan`、`worker_execution`，按实现加 `native_plan` / `executor` / `worker_node` | 对应 SQL 专项、跨分区/跨 chunk 与错误路径；输出契约变化加真实网络交接、恢复或表写入 |
| 调度、资源预留、选中输出、Shuffle 失效 | 对应 `master_control` / `cluster_registry` / `scheduler_retry` / `worker_resources` | 共享调度或输出选择应覆盖 `network_concurrent_recovery` 的运行中失效/补算场景；`network_cluster` 覆盖内存状态与提交回复丢失 |
| 内存查询状态、取消及结果生命周期 | 对应 `master_control` / `consumption` / `result_cursor` / `result_stream` | `network_cluster`、`cluster_service` 及受影响的 resident 生命周期；不选择旧查询重启恢复入口 |
| Catalog、内部表、提交与回收 | 对应 `catalog` / `catalog_service` / `catalog_gc` / `internal_transaction` / `native_insert_contract` | `internal_tables`、`pg_internal`、`metadata_loop`、`pg_resident_catalog` 及受影响的表原生提交场景，按交接选择 |
| 表格式、存储、外部原生提交 | 对应 `immutable_file` / `s3_write` / `hdfs_transport` / `iceberg_encoding` | 相关 scan/write/外部目录 system；Hudi receipt/提交必须含 `hudi_cow`、`hudi_distributed` |
| Console/API 展示与服务组合 | `console_diagnostics`，对应 `console_resident` 场景 | 元信息/PG/查询生命周期变化追加其拥有模块的测试 |
| 公共协议/类型、通用 transport/common、依赖或全局构建 | 相应 codec/组件及真实消费者；先配置和构建预检 | 消费者及兼容/拒绝/恢复边界无法可靠限定时完整 CTest；独立 metadata 按第 4 节另验 |

执行前记录：制品与行为 → 选中入口及原因 → 条件追加/排除原因 → 注册快照 → 结果。具名选择应使用锚定测试名并先预览，避免正则误选；`--no-tests=error` 只防止零匹配，不能检测一个集合中部分入口缺失。需要将期望名单与注册 JSON 逐项比对。`ctest -N` 不会重新配置 CMake，旧 build 的注册不能代表当前源码；先核对依赖 provenance，重新配置成功后再检查 COMMAND/LABELS。

### 退役入口的断言归属

旧 `native_fragment` 与 `worker_local_plan` 入口及文件已退役，不恢复已删除的直接 Stage 或文本 RPC 夹具。有效断言按下表接入当前入口，过去报告中的旧名称仅表示当时制品的证据，不自动等价于新入口通过。

| 原检查范围 | 当前入口与处理 |
|---|---|
| 片段跨实例编解码、绑定/重复值、分批输入、聚合状态、损坏/身份拒绝、分布证明、原生规则开关 | `native_fragment_codec`，保留独立内核合同；Inner 左右广播均合法，非法端口组合仍拒绝 |
| 旧 `lower_native_query/aggregate/order` 直接 Stage 数量和旧开关断言 | 删除旧路径断言；生产结构、冻结计算及真实执行由 `native_physical_pipeline`、`native_physical_contract` 负责，不把旧 Stage 数量迁成新链要求 |
| 旧文件中的 owned Range、类型/标量、窗口、GroupingSets、集合及子查询组合场景 | 由现行 `native_physical_pipeline`、分组/CTE/求值合同头及对应 `pg_*` 专项维护；不再保留第二套已退役编译组合 |
| Worker 本地输入/类型/NULL/表达式、读写、Shuffle 摘要、缓存和读取预算、取消/资源及原子发布 | `worker_execution` 保留有效检查；计时回复改用当前 typed Worker RPC，移除文本协议版本夹具 |
| 原 native 网络文件的 Worker/RPC 合同 | `native_fragment_network` 由 `tests/worker/native_fragment_network_test.cpp` 拥有，保留两个独立进程、跨 chunk/重复/NULL、摘要与传输计量、同 Attempt 幂等/冲突、能力/忙碌拒绝、坏载荷/Schema 拒绝、重试、连接隔离、取消后复用与关闭，以及即时/缓冲 Writer 摘要 |
| 服务消费/固定来源分区 | `plan_service` 使用现行 compile_native_query，保持 132 行、两分区及消费预算/丢失结果不重算合同；固定来源分区与覆盖校验由现行物理计划合同测试维护，旧独立扫描策略测试已删除 |
| Buffered Writer 类型专项 | `partitioned_output_types` 名称和命令参数不变，改由 `worker_execution_test` 提供 |

2026-10-31 进一步撤销旧文件的 extended/subquery/table-output/adaptive/skew/join/range/scan/generator 九个网络别名，它们调用已删除的直接 Stage 构造或已退出的策略注入，不能作为当前链路验收入口。算子结构和行袋按 `native_physical_pipeline` / `native_physical_contract`、`native_fragment_codec`、`task_protocol` 和对应 PG 专项选择；故障后端及注册 Worker 夹具统一经共享 TaskSchedulerImpl 创建查询；无状态推送传输的 membership-only 夹具显式使用已支持的状态轮询，resident service 夹具覆盖带确认的状态通知。现行 AQE coalesce 值合同归 `dataset`；未接入正常入口的旧 Join AQE inspector、变换器及 `native_adaptive` 专属测试已删除。移除旧激活测试不代表新 PP 已恢复完整 AQE 网络激活或全部旧故障矩阵；运行中重试与 FetchFailed 继续由 `scheduler_retry` / `network_concurrent_recovery` 的实际覆盖场景验证。

旧 DatasetGraph/RDDGraph 编译测试已退出：`typed_execution` 直接使用固定 ExecutionPlan，保留多端口/独立桶数、读组缺失拒绝、深 DAG 重复子引用、共享生产者一次重算、表输出和结果行袋、广播读取、两文件读取、Union 空分支及现有 AQE 值变换执行。旧自动 Stage 融合数量/图模型展开断言删除；生产结构与分区映射继续由 `native_physical_contract` / `native_physical_pipeline` 维护。`dataset` 保留物化代际、输出追踪及 AQE 合同，未整项删除。生产执行图校验、Worker LocalPlan 及运行中 AQE 实现继续保留；旧扫描 helper 与其专属断言已删除，页脚统计与范围读取合同保留。

### 层级含义与注册

每个注册测试必须有且只有一个层级标签，至少一个模块标签；缺少分类时 CMake 配置失败。可选测试未注册时不会自动变成已验证。

| 层级 | 含义 |
|---|---|
| `core` | 较小的契约/组件检查；可能使用子进程，不等于纯单元测试或耗时保证 |
| `integration` | 边界集成、服务和专用真实场景；聚焦开发按行为选择 |
| `system` | 较重的综合、存储原生互操作或故障矩阵；受影响时仍必须执行 |

层级不等于严格的单元/集成/端到端隔离，也不表示必须逐层全跑。数量按 CTest 入口计，不等于内部断言或 SQL 条数。历史耗时不作为超时阈值或当前制品承诺；按完整成功制品统计，并将配置/构建、准备、计算/校验和故障等待分开。注册与计时必须以当前源码及所选运行配置为准。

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

层级不是“quick 通过即可交付”的快捷规则。例：改变共享调度/输出选择，应按行为覆盖 network_cluster、scheduler_retry 与相应契约测试；改变 Hudi receipt/提交必须包含 hudi_cow/hudi_distributed。只有文档或局部独立组件改动才可据实际影响排除它们。

测试提速优先删除重复准备或重复计算，并保留断言、异常检测与故障条件；不要用无依据的缩短等待、降低数据量或跳过相关慢场景换取通过。并发由统一入口的资源槽位和 `--jobs / --build-jobs` 控制，保留原 RUN_SERIAL、故障等待与数据规模；依赖复用必须通过版本/源码摘要预检。层级耗时仅用于选择与诊断，不承诺 1～2 分钟完成。

## 3. 当前查询生命周期与测试边界

master 退出后未完成查询失败，不支持通过旧目录、持久任务回执或 AQE 修订链接管。旧 `network_resume_*`、`network_dag_recovery`、`typed_recovery` 和 `coordinator_checkpoint` 不在当前源码选择清单中，不作为必须运行的入口。旧重启恢复夹具和依赖已撤下命令的历史网络测试分支已删除；有效 AQE 候选及完整输入域校验通过 `dataset` 的内存状态入口验证，当前网络测试按注册场景运行。

`network_concurrent_recovery` 运行现有并发补算场景：固定四 Stage 图、2 亿行取模求和慢任务，删除生产者输出后验证补算在独立兄弟任务仍运行时完成，Attempt 数保持 2/2/1/1。计算载荷由生产绑定器和原生 codec 生成，不改故障钩子或依赖拓扑。Union 聚合使用完整输入合同，兄弟分支到汇合点的原单桶边显式标为 Gather，仍为单文件且不增加 Stage/Task；故障生产者到中间 Stage 的 Hash 边保持。该入口不提供 master 重启恢复。

运行期间的任务重试、Worker 失效、上游输出补算、取消与结果消费继续按对应行为验证；表格式原生提交恢复独立于查询生命周期。网络测试使用 owned 计划 fixture，SQL 解析/绑定由正式 resident PG 专项覆盖；`--native-query` 场景不代表 SQL 前端验证。

旧 `native_join_policy` 和 `native_auto_join_network` 随无生产消费者的 fixed-source selector 删除。现行自动广播的合法侧、阈值、未知统计与角色篡改在 `native_physical_contract` / `native_physical_pipeline` 验证；计算 lower 键、NULL 安全比较、Shuffle/Auto、重复/NULL 行袋场景保留在后者。现行计算键保持完整 Single Join，Auto 请求不代表该类键已经自动广播；测试分别验证结构和实际行袋。引用已退役 Stage/扫描接口的网络夹具已移除相应分支，当前独立 Worker 检查见上方断言归属表。

## 4. 环境预检与最终验证

先用统一入口 `--list` 核对源码选择；它不准备环境，也不证明实际 CTest 注册成功。需要构建时使用 `--prepare-only`，对已有准备结果使用 `--check-only` 校验来源、配置及注册快照，不直接调用 CMake、CTest、bootstrap 或 pip 绕过入口。

PG 安装的 Portal 补丁摘要必须匹配当前源码，不匹配时按[部署隔离](../guides/deployment/frontend.md#升级与部署隔离)准备新依赖目录。主工程与独立元信息服务按实际修改分别选择；完整 all 包含主测试、独立 metadata 和辅助检查，不能利用可选依赖漏注册缩小“全量”。参数、隔离、资源槽位和报告含义由[统一入口说明](runner.md)维护。

最终制品只补齐所选集合缺少的证据；影响无法可靠限定才完整回归。环境准备失败与真实测试失败分开，修复后按变化和未解决问题重验。纯文档修改只做内容、链接和差异检查：先用 `--suite tooling --tests documentation --list` 预览，再运行同一选择；自动提示由人工审阅，最后检查 Git diff，不追加引擎回归。

## 5. 结果比较与故障场景

普通关系计算以固定 DuckDB 2.0.0 为独立基线，逐条保留 SQL、完整结果（含重复行和顺序）、公开类型及错误原因校验。PG oracle 用于协议、权限和明确保留的前端兼容语义；不能要求原生计算复现旧 PG 的惰性求值或 RANGE 边界。参考 SQL 只适配显式前端映射（如 PG NUMERIC 字面量、参数类型、COUNT 多参数/REGR_COUNT 的非 NULL 元组计数），不得从实际结果生成期望。当前明确不支持的前端输入继续校验具名错误，不据 DuckDB 单机支持推断已接通。

双向 EXCEPT ALL 检查额外行、缺失行、NULL 和重复次数；有 ORDER BY 要求时另按序列比较。expected 与 actual 可通过 MATERIALIZED CTE 各计算一次，避免 oracle 在同一比较中重复执行，不缓存跨场景结果。空结果不能单独证明非空数据的语义。

故障场景必须实际到达目标边界：运行中故障、终态交付失败、查询重新提交和表提交未知分别表达。暂停 Portal 不证明计算仍在运行；不得删除终态记录伪造可接管状态。既有强度、数据和等待不因提速或获得通过而减少。

## 6. 按行为选择 SQL 专项

以下是候选入口，不是每次都要运行的整组；实际名称以统一入口 `--list` 为准。协议、规划或 Worker 同时变化时，按第 2 节追加相关契约与真实交接。

| 受影响行为 | 直接相关专项 |
|---|---|
| 标量基数、条件需求、普通消费者 | `pg_deferred_scalar`、`pg_scalar_consumers`、`pg_count_domains` |
| 相关绑定、公共域及消费者降低 | `pg_correlated_subquery`、`pg_domain_adoption`、`pg_scalar_boundary`、`bound_subquery`、`domain_lowering`、`domain_demand`、`domain_prefix`、`subquery_consumer_lowering` |
| EXISTS、ANY/ALL、纯表达式相关键 | `pg_exists_subquery`、`pg_quantified_subquery`、`pg_boolean_exists`、`pg_comparison_exists`、`pg_compound_exists`、`pg_expression_exists`、`mark_lowering` |
| 聚合/FILTER/HAVING 的错误需求 | `pg_aggregate_demand`、`pg_regr_demand`、`pg_conditional_decimal_avg`、`aggregate_semantics` |
| VALUES、公共类型与 CAST | `pg_literal_values`、`pg_values_subqueries`、`pg_cast_boundary`、相关 `pg_resident_*` 类型专项 |
| 排名、偏移/取值函数及有限前缀 | `pg_fractional_ranking`、`pg_lag_lead`、`pg_lazy_offset`、`pg_ntile`、`pg_window_values`、`pg_window_prefix`、`window_semantics` |
| 帧、数值/时间 RANGE 及初始化 | `pg_window_frames`、`pg_range_offsets`、`pg_floating_range`、`pg_calendar_range`、`pg_time_range`、`pg_instant_range`、`pg_calendar_expression`、`pg_window_initialization` |
| 整数序列、ProjectSet 与零需求 | `pg_integer_series`、`series_semantics`、`project_set_demand` |
| 安全 SQL 内联、ACL 与缓存失效 | `pg_sql_udf`、`pg_extension_assessment`；PG/Portal 变化按需追加 `pg_adapter` 与生命周期场景 |

专项覆盖的组合由测试源码与实际断言确定，不把名称相似当成覆盖，也不从历史通过数推导当前能力。未实现的扩展与明确拒绝边界仍需有零交付/无副作用反例。

<a id="7-其他私有-pg-重复准备"></a>
## 7. 夹具职责与重复计算

后端、扫描与表测试通过直接 owned 计划覆盖其合同；SQL 前端专项使用真实 resident PG，二者不能互相代替。普通文件、内部表、Hudi/Iceberg 与独立 oracle 的准备分别归对应夹具，不能为了减少进程而删掉隔离、快照或故障检查。

`pg_resident` 完整入口拥有公共检查，各专项保留自身场景。哪些具名 case 可省略 TPC-DS 数据、哪些必须准备公共夹具，以 `scripts/test_pg_resident.py` 的显式清单及输出 manifest 为准。Hudi oracle 的 session 复用必须保留新会话、缓存清理、deadline 和进程所有权；资源锁与并发由统一入口控制。

## 8. resident 专项分段计时

显式计时不改变注册、断言或隔离，默认关闭：

```sh
CSPARK_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_sql_udf pg_window_initialization --list
CSPARK_RESIDENT_TIMING=1 python3 scripts/run_tests.py --tests pg_sql_udf pg_window_initialization
```

每个入口在自身输出目录写 `timing.json`；正常返回及可捕获异常在清理后记录，SIGKILL/强制超时不保证生成。data_preparation、服务启动、frontend 初始化/启动、source_binding、oracle_start、scenario_execution 与 cleanup 分开计时；同阶段多次进入累计，正文包含准备、SQL 和校验，不是纯引擎时间。

计时不含 Python 启动/import 和计时文件写出，不能把与整项墙钟的差值全部归为解释器开销。`body_ok`、`cleanup_ok` 与实际测试结果分别判断，失败或未完成场景不能作为成功样本。

<a id="9-resident-来源绑定的进程开销"></a>
## 9. 来源绑定的辅助检查

resident fixture 的来源绑定复用只改变准备组织，仍保持原始 DDL、连接/事务、Schema、权限与错误检查。辅助入口为统一脚本中的 `resident_binding`，先 `--list` 再按实际影响执行；它不是未注册的手动脚本，也不代表整个 SQL 专项通过。来源绑定时间与测试/查询总耗时分开，不把减少子进程数直接视作引擎性能收益。

## 已退役查询入口的测试边界

旧 PG 图适配、BoundPlan codec/优化/lowering 和两个兼容测试库已删除，不再保留第二套查询编译器供测试使用。当前 PG adapter、原生算子/分析和来源布局测试直接使用 NativeQuery/SourceBinding；原混合文件的原生格式往返/拒绝合同迁至 `native_query_contract`，Parquet footer 统计场景迁至扫描测试；服务消费与固定快照场景调用当前原生编译器。Dataset/RDD、物理 Stage、AQE、Shuffle 和生命周期场景构造现有合同值；只验证旧规划器、旧格式和旧规则诊断的专属注册随实现删除。迁移后的场景是否通过须以实际执行为准。

测试专用 native_entry_fixture 与 raw SQL 准入器已删除。PG/native 计划说明、策略重放使用生产 master 的 ExplainPlan、cluster-sql 与注册 Worker；固定来源分区合同由现行物理计划测试覆盖，不提供独立的扫描策略测试入口。Join/扫描/AQE 组件测试直接构造 NativeQuery，不维护另一个 SQL 准入器。Worker 资源与故障 RPC 继续使用 worker_server_fixture，执行同一生产 Worker；它只提供故障宿主。控制台预置数据通过 metadata_seed_fixture，不再借用已移除的 metadata-sql。真实 HDFS/S3 的旧独立 CLI 脚本和旧单机 CLI 基准已删除；既有传输/provider 单元测试不替代真实服务验收。

本轮只完成源码、协议、构建声明和文档调整，未编译或执行测试；需要对最终制品补充注册、模块边界、frontend-only、常驻 native 查询、Worker 注册/失联和 INSERT 的验证证据。

旧 SQL Task 与 `cspark_legacy_worker_fixture` 已删除。有效场景改为构造现有 LocalPlan、端口和 TableOutput，并统一链接生产 `cspark_worker`；进程/网络测试宿主只保留故障注入，不含另一个计算实现。资源脚本通过 `protocol_wire_fixture resource-task` 取得固定 constant/long/oom 场景，不能提交任意 SQL。只验证旧 SQL 字段或格式的成功用例随合同退役；旧载荷拒绝检查保留。仅为旧 SQL 产出的 profiling 文件与 Profile RPC 已删除；通用 RPC 队列、期限和取消场景改用现有 CloseQuery/Ack，AttemptTimings 统计场景保留。旧 INSERT 上下文及发布组合已删除；旧关系规划测试链已删除；原生 SQL 字符串参考解析器也已删除；只检验其准入白名单的专属用例随该模型退役，当前业务 SQL 的准入由 PG 测试维护。

SQL compatibility 测试链已删除。cluster_service 与显式跨主机 scheduler 场景提交有效 NativeQuery，通过测试 principal 选择故障形状；query_status/cluster-status 沿生产协议续租。源 SQL 解析仅由 PG 测试覆盖。失效的 test_typed_recovery.py 不再保留；独立检查当前活查询的输出失效修复与 master 退出后查询失败，不能把旧磁盘恢复脚本视为当前能力。

原始 TPC-DS 本机观测入口 `pg_resident --case tpcds-local` 可用 `CSPARK_TPCDS_AQE=on|off` 显式选择 AQE，默认仍为 off；结果须检查 observation/report.json 的逐查询执行与比较，runner passed 本身不表示全部 SQL 正确。
