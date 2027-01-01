# 文档导航与维护约定

项目介绍、构建和首次运行见[项目 README](../README.md)。开发代理先读[AGENTS.md](../AGENTS.md)和[总体设计](design/README.md)。本目录按用途组织：设计说明契约，参考说明接口，指南说明操作，研发入口说明当前状态，测试文档说明方法，工作项按需说明尚有价值的源码分析和取舍，历史只保留仍有解释价值的资料。

Spark 框架迁移的模块进度唯一归[路线图总表](development/roadmap.md#spark-module-progress)，批次收尾更新及里程碑/五批次复核遵循该表维护合同；详细源码、待办与验证仍在原 owner，不复制进度台账。

## 四条阅读路径

部署和日常操作也可直接进入[使用手册](guides/README.md)，按首次部署、查询、性能诊断和恢复顺序阅读。

无需通读所有文档。先按目标选择下面一条路径，主题索引留作按需查询；同一文档可以出现在多条路径中，正文只维护一处。

### 跑起系统并完成查询

1. [首次部署教程](guides/getting-started.md)：构建并启动 metastore、master 和 Worker，初始化受管演示表，部署双副本 DuckDB Frontend 并运行第一条 SQL。
2. [frontend 部署](guides/deployment/frontend.md)：核对客户端地址、角色和来源授权。
3. [SQL 使用](guides/sql.md)：从默认 DuckDB Frontend 提交查询，按需选择实验性兼容入口。支持范围按[能力矩阵](development/capabilities.md)核对。
4. [集群排查](guides/deployment/cluster.md#启动后的检查与常见故障)：用成员、查询状态和诊断区分部署、执行与消费问题；查询失败后的重新提交及原生表提交边界见[查询失败指南](guides/recovery.md)。

完成标准是目标查询返回预期结果，不以启动命令没有报错代替。教程使用本地受管 Iceberg 内表。外部目录、S3/HDFS 和控制台可按需查阅。

### 理解系统与正确性边界

1. [总体架构](design/README.md)：理解目标、角色和状态权威，再沿[一次查询的端到端阅读路径](design/README.md#一次查询的端到端阅读路径)串起准备、固定读取、规划、调度、执行、结果与释放。
2. [查询规划总览](design/planning.md)：理解阶段与决策权，再按[数据模型](design/data-description.md)和[物理计划](design/physical-plan.md)深入。
3. 按关注点读[前端](design/frontend.md)、[master](design/master.md)、[Worker](design/worker.md)或[元信息](design/metadata.md)；跨角色交接读[执行总览](design/distributed-execution.md)，中间数据机制读[Shuffle 专题](design/execution/shuffle.md)。
4. 涉及值语义时读[类型设计](design/types.md)和[SQL 语义参考](reference/sql-semantics.md)；涉及业务提交时读[受管内表事务](design/managed-tables.md)。

设计说明系统最终应有的架构、有效契约与目标，作为后续功能的设计依据；判断是否已经实现，再查能力矩阵及对应实现参考，不从设计图推断交付完成。

`develop-execute` 的目标设计从[统一 DuckDB 逻辑计划](design/planning.md#duckdb-distributed-planning)读起，再看[分布式片段图](design/physical-plan.md#fragment-dag)、[任务展开](design/planning/compilation.md#fragment-task-mapping)和[待验证边界](development/roadmap.md#fragment-design-validation)。任务拆分与进度见[分支工作入口](development/develop-execute.md)。Master 普通读和 EXPLAIN 默认优先使用[单表片段](reference/configuration.md#single-table-fragments)，未接纳的查询与写入输入保留兼容规划。

计算主链路的专题入口：

| 问题 | 功能行为与架构机制 |
|---|---|
| 逻辑计划怎样变成分布式物理计划和任务 | [规划总览](design/planning.md) → [物理模型](design/physical-plan.md) → [算子合同](design/planning/operators.md)、[编译展开](design/planning/compilation.md)或[自适应修订](design/planning/adaptive.md) |
| 万级 Worker 如何组群与维持成员关系 | [集群功能契约](design/master.md#集群资源与派发契约)、[组群架构与问题](design/master.md#large-cluster-architecture) |
| 一个 Task 如何分配给 Worker | [Task 分配契约与架构](design/master.md#task-placement) |
| Worker 接到 Task 后如何执行 | [执行功能契约](design/worker.md#task-execution-contract)、[单机 engine 架构与问题](design/worker.md#task-execution-architecture) |
| 中间数据如何写出、读取和回收 | [Shuffle 功能契约](design/execution/shuffle.md#shuffle-functional-contract)、[Shuffle 架构与问题](design/execution/shuffle.md#shuffle-architecture) |

功能契约说明行为与失败条件，架构说明组件、状态权威及实现机制；协议维护字段和参数，指南维护操作。代码核对发现的问题写入对应设计的问题节，按[问题归属与生命周期](#问题归属与生命周期)区分确认缺陷、静态风险、未实现目标和证据缺口；测试覆盖与当前运行通过结果分别说明。

### 定位代码并实施修改

1. 开发代理先读[工作约定](../AGENTS.md)；用[模块参考](reference/modules.md)定位源码、构建目标和依赖边界。
2. 阅读行为涉及的设计与接口参考；跨角色变更要沿调用方、被调用方及持久化/恢复路径核对，不只看改动文件。
3. 新增算子或表达式按[扩展指南](development/extending-operators.md)确定最小接入路径；其他任务遵循对应接口和操作指南。
4. 按[测试规则](testing/README.md#1-选择规则)选择聚焦与最终验收范围，并检查测试注册；只有涉及性能问题才追加[计量方法](testing/benchmarking.md)。

交付前更新该行为的唯一维护位置，并报告实际验证范围。历史切片用作反例和证据，不作为当前接口或实施顺序的替代。

### 核对能力与限制

1. 用[能力矩阵](development/capabilities.md)确认类型、签名、查询形状和明确限制。
2. 用[研发入口](development/README.md)定位活动问题，再按对应设计、接口和源码核对。
3. 验证当前制品时按[测试规则](testing/README.md)选择实际场景与环境，源码阅读、实验结果和运行验收分别判断。

查阅当前合同、能力与操作入口无需历史试验的报告、通过数、计时或日志目录。少量仍有解释价值的上游对照、决策理由和故障反例可按需查[工作项](work-items/README.md)；它们不形成长期实验台账，也不替代当前合同。

统计信息的清单、采集成本与未知回退统一维护于[统计信息策略](reference/optimizer-statistics.md)。

## 目录职责

| 位置 | 唯一职责 | 不承载 |
|---|---|---|
| [AGENTS.md](../AGENTS.md) | 代理工作规则、必读入口、边界与交付要求 | 临时授权、进度、测试数字和历史纠错 |
| [项目 skills](../skills/README.md) | 可复用的代理判断与执行方法 | 项目合同、配置副本、临时授权或凭据 |
| [项目 README](../README.md) | 项目概览、构建、首次使用入口 | 完整能力表或开发流水账 |
| `design/` | 功能契约、架构决策、职责、不变量、必要理由及有源码依据的设计问题 | 逐版本交付、当轮进度和测试明细 |
| `reference/` | 当前源码/接口、计算语义及实现边界 | 操作流水、候选排期和运行结果堆积 |
| `reference/protocols/` | 数据结构、编码、版本兼容、拒绝规则 | 将旧版本限制写成当前 SQL 限制 |
| `guides/` | 部署、配置、使用、故障处理 | 全量 SQL 能力副本或历史验收报告 |
| `development/` | 当前状态、能力、后续依赖和扩展方法 | 临时授权、分支进度、中间验收状态及已结束切片的过程积累 |
| `testing/` | 环境预检、测试选择、复现和计量方法 | 当前制品已通过的隐含承诺 |
| `work-items/` | 需要独立说明的源码对照、设计取舍、问题分析 | 每次实验、测试和合并的强制流水账 |
| [`history/`](history/README.md) | 仍能解释现行约束的少量历史资料 | 为保存过程而复制的整页快照或实验档案 |

优化器现有策略、Spark 4.0.1 对照与后续依赖见[后续依赖](development/roadmap.md)。

## 接口与语义参考

- [配置与参数参考](reference/configuration.md)：常用索引、当前入口、作用域/单位、生效与优先关系、旧名到目标名的迁移对照。
- [运行日志与诊断事件](reference/runtime-observability.md)、[查询结果存储](reference/result-storage.md)。

- [固定 Spark 模块、源码与测试移植清单](reference/spark-porting.md)：固定版本目录、来源核验、对应合同及适配入口。
- [RDD 核心与依赖移植](reference/rdd-core.md)：分区/窄依赖、缓存与检查点的固定源码状态对照及当前边界。
- [Spark Stage 结构与元数据](reference/spark-scheduler.md)：Stage源码对应、StageInfo/RDDInfo/TaskLocation接口及运行图接线门槛。
- [SparkPlan 物理树与执行生命周期](reference/spark-plan.md)：固定物理根节点、准备/缓存、逻辑链接与子查询前置的当前覆盖和剩余接缝。
- [Spark AQE 阶段与统计交接](reference/spark-aqe.md)：QueryStage抽象、LogicalQueryStage统计桥、复用完成事实及运行权威边界；完整AQE仍待接线。
- [Catalyst 通用树移植](reference/catalyst-trees.md)：永久树接口、固定源码合同、C++ 适配及已迁测试范围。
- [Catalyst 目录身份与命名空间](reference/catalyst-catalog.md)：插件加载/cache、目录定位、metadata/bridge身份与遍历、PG/session接缝及未支持路径。
- [Catalyst 规则执行移植](reference/catalyst-rules.md)：RuleExecutor 批次/终止/校验、指标和 Tracker 的实际合同与适配。
- [Catalyst 表达式与身份](reference/catalyst-expressions.md)：表达式/原生常量基础、ExprId、Attribute/Alias、引用容器、NULL 检查、未解析别名及名称保留替换的源码合同与剩余范围。
- [Catalyst QueryPlan](reference/catalyst-query-plan.md)：LP/PP 共用计划基础、表达式/子查询遍历、输出映射及规范化合同。
- [Catalyst 通用规划器](reference/catalyst-query-planner.md)：策略候选、planLater 占位、单次迭代器、裁剪及生命周期。
- [Catalyst 物理属性](reference/catalyst-physical-properties.md)：Distribution/Partitioning/ShuffleSpec 的满足、兼容、创建与表达式组成，及原生计算/消费边界。
- [Catalyst LogicalPlan 组成与分析改写](reference/catalyst-logical-plan.md)：正式 LogicalPlan 主类、节点形状、Project/别名排序、元信息列与默认访客，AnalysisHelper 的分析标记/resolve/作用域、统计/唯一键/约束及 Join 描述，以及剩余节点和完整性机制的迁移状态。

- [规划内核集成](reference/planning-kernel.md)、[优化规则与选择接口](reference/optimizer-framework.md)、[统计事实与估算](reference/optimizer-statistics.md)、[固定来源与扫描规划](reference/scan-planning.md)。

- [NativeQuery / SourceBinding](reference/protocols/bound-plan.md)、[执行计划](reference/protocols/execution-plan.md)、[Task/原生片段/Result](reference/protocols/task.md)。
- [gRPC内部通信与生命周期](reference/protocols/transport.md)、[frontend–master](reference/protocols/frontend-master.md)、[集群成员/资源/结果保留](reference/protocols/cluster.md)。
- [SQL 与分布语义](reference/sql-semantics.md)、[SQL 基础转换详细契约](reference/sql-foundations.md)、[聚合状态](reference/aggregation.md)、[语义兼容差异](reference/type-semantics-differences.md)。
- [S3 发布与回收 API](reference/s3.md)。
- [元信息服务与固定读取接口](reference/metadata-service.md)、[文件发布与完整性](reference/file-publication.md)。

内部表只采用受管 Iceberg；外部表及文件发布仍使用的 [Catalog 接口](reference/compatibility/catalog.md)单独维护。

## 部署和操作指南

- 服务：[DuckDB Frontend 与实验性兼容入口](guides/deployment/frontend.md)、[集群](guides/deployment/cluster.md)、[Worker](guides/deployment/worker.md)、[控制台](guides/deployment/console.md)、[独立部署脚本](guides/deployment/script.md)。
- [查询参数评估与验收](reference/query-parameters.md)汇总各阶段的参数、控制范围、设计取舍与逐项验收证据。
- [查询自适应决策与验收](reference/adaptive-decisions.md)记录本地基线、已知阻塞、候选决策和单项交付条件。
- [优化开关手册](guides/deployment/cluster.md#优化开关使用手册)：编译规则、默认值、配置与回退。
- 查询与恢复：[SQL](guides/sql.md)、[查询失败与重新提交](guides/recovery.md)。
- 表：[标准 Iceberg 内表](guides/tables/internal.md)、[外部目录](guides/tables/external-catalog.md)、[Hudi/普通文件表](guides/tables/open-tables.md)。
- 存储：[S3](guides/storage/s3.md)、[HDFS](guides/storage/hdfs.md)。
- [旧 Catalog 来源导出](guides/tables/catalog-query.md)：检查 Iceberg 来源的 Schema 和固定快照。
- 验证环境：[Linux](testing/environments/linux.md)、[真实 HDFS](testing/environments/hdfs.md)、[真实 S3](testing/environments/s3.md)。


模块直接 UT 完善任务从[统一标准与模块待办入口](testing/README.md#module-ut-tasks)开始；各模块当前基线和状态沿用统一事项总览的 `EPIC-MODULE-UT`，不在本页维护副本。

## 内容维护规则

维护文档跟随功能和合同变化，不跟随每次开发活动。默认修改已有责任文档；新增文件前先确认它回答什么长期问题、由谁维护，以及现有文件为什么不能承载。一次任务、测试或合并本身不是新建文档的理由。

- 同一结论只有一个维护位置；能力、默认值、规则清单和限制由责任文档维护，其他入口只链接。
- 直接更新有效状态，同时删除被覆盖的旧结论；不在文件末尾不断追加开发增量。
- 实验结束后提取有效结论、条件和必要反例；无独立价值的计划、日志索引和重复记录删除，不默认转存历史或制作快照。Git 用于追溯旧内容。
- 交付时审阅三点：旧结论是否同步删除、是否出现第二份事实来源、是否把实验或静态阅读写成当前运行能力。

### 问题归属与生命周期

问题正文优先维护在对应设计的问题节；接口特有的限制和证据缺口可归对应参考/能力 owner，其他入口只链接。同一根因只保留一项，跨模块问题指定一个主 owner，其余模块链接交接边界。[开发进展的问题入口](development/README.md#已知问题入口)只作导航，不另存状态副本。

| 分类 | 成立条件 | 记录边界 |
|---|---|---|
| 确认缺陷 | 复现，或完整可达调用链与不变量足以证明违反有效合同 | 标明静态证明或复现，不将“未复现”等同于“不能确认” |
| 静态风险 | 有具体机制依据，但触发前提、可达性或影响尚未闭合 | 写明假设、反证及下一项取证，不冒充已发生故障 |
| 未实现目标 | 有效设计或已接受方向尚未落地 | 区分明确不支持的能力与现有支持范围内的错误 |
| 证据缺口 | 实现/支持声明缺少相应核查或运行证据 | 缺测试本身不等于产品缺陷，不用旧通过数补证 |

设计偏差作为问题主题，仍按上述证据分类；优先级按具体影响与触发范围判断，不与确认程度混用。每项用稳定标识或锚点定位，包含主 owner、处理状态、触发与影响、适用合同、源码/核对基线与方式、已知反证和未核实项，以及最小下一步与必要验证。处理状态（待核实、待讨论、已接受待实施等）独立于分类；记录不授予修复或排期授权。

<a id="issue-recording-workflow"></a>
#### 目标、事项与总览的统一记录流程

本节拥有记录与同步规范，不替代设计、修复、审查、测试和交付流程；登记不授予实现、运行、推送或排期权限。

目标与原则在现有设计 owner 说明目标、职责边界、不变量与适用范围，区分已确定合同和待讨论选择、目标和当前实现。原则长期保留，具体缺口另列事项。

结构只有 Epic → Issue 两层。Epic 是有范围和关闭条件的大目标；Issue 为 Bug（已确认合同违背）、Feature（新增能力）、Task（分析、设计、验证等）。Component 为领域、工作线为负责方，均是字段。静态风险和证据缺口先按事实登记 Task，不凭缺测试创建 Bug。上文证据分类和 L1/L2/L3 处理层级独立保留，不是新的进度状态。

详细正文仍归对应设计/参考 owner；[HTML 总览](development/spark-tracker/index.html)及[配套 JSON](development/spark-tracker/spark-work-tracker.json)作为统一总览和状态入口。工作线提供事实与建议状态，统筹聊天根据交付和限定验收核定总览；正文维护合同、实现/验证事实和证据，不另维护独立进度表。矛盾先标待核实，不用总览覆盖正文合同。能力矩阵维护当前支持事实，不承担派单状态。具体总览制品位置由统筹聊天提供，不把个人机器路径写入仓库；未汇总事项保留原正文并标明待同步。

每项复用已有稳定编号或锚点；新项使用领域内唯一编号。短项可以表格等价表达，不为格式每项新建文件：

| 字段 | 内容 |
|---|---|
| 编号 / 标题 / 类型 | 稳定身份；Bug、Feature 或 Task |
| Epic / Component / 工作线 | Epic 可暂空，未知负责人写待分配 |
| 详细正文 | 仓库路径与稳定锚点 |
| 问题或目标 / 依据 | 触发、影响、合同、源码核对基线和方式 |
| 证据分类 / 处理层级 | 沿用上文分类及 L1/L2/L3 |
| 范围 / 不包含范围 / 完成条件 | 一个可独立关闭的范围 |
| 下一步 / 依赖或阻塞 | 可执行的下一步及前置条件 |
| 进展事实 / 建议状态 | 方案、实现、提交、目标分支包含关系 |
| 验收依据 | 被测制品、环境、实际报告、限定通过范围和剩余缺口；没有则写未验收 |

<a id="task-delegation"></a>
##### 创建任务、委托与执行记录

创建任务时先确定目标、完成条件及设计原则（包括遇到冲突时如何取舍），不要求创建者预先设计每个实现分支。表中的源码分析、具体方案、实现范围及验收依据由执行者在推进中逐步补齐；尚无实现细节不构成任务无法建立或必须等待统筹设计的理由。已有事实和证据继续保留，未知项如实标明。

登记与派单分开。任务卡存在、负责人字段或复制交接文字本身不授予执行权限。实际委托须明确本次是分析、实现还是验收，以及允许的操作；用户已授权在目标和原则内完成实现时，该委托包含必要的调查、设计、代码、配套文档和范围匹配的验证，不在每个普通实现选择后重复等待确认。提交和推送遵从实际委托及仓库规则，不从任务状态推定权限。

接任务的人负责推动到可验收交付，或一个需要决策的具体阻塞：先读任务和设计 owner、现有调用链及固定上游源码与测试，形成最小完整范围并记录，随后在授权范围内推进。普通兼容适配自行决定并记录理由；需要扩大任务范围、修改核心职责、公共协议或恢复语义时，按架构变更规则提交证据、影响、最小替代及建议，等待相关决策，并继续不依赖该决策的已授权工作。不能将清单中的范围外节点自动解释为新增产品或运行时的实现授权。

| 时机 | 执行者补充的内容 |
|---|---|
| 创建 / 接手 | 目标、完成条件、设计原则与取舍、owner、已有事实及明确的委托范围；具体做法可以待调查 |
| 推进中 | 实际读取的固定源码与测试、已有实现和消费者、最小实现范围、关键选择及差异影响；详细合同归原 owner，任务卡保留摘要与链接 |
| 遇到阻塞 | 现象和证据、已排除项、对目标的影响、建议方案、需要谁决定什么，以及可以继续的工作；不能只写“有问题 / 等确认” |
| 交付 / 验收 | 实际完成与剩余范围、提交及发布状态、被测制品与报告、限定验证结论、已知限制和下一步；证据不足不写为通过 |

可复用委托文字（实际派单时填写目标、完成条件和授权，不把模板视为自动授权）：

> 请负责推进【任务编号 / 目标】，完成条件为【可观察的交付结果】。遵循【设计 owner / 原则与冲突取舍】。本次授权【分析，或目标与原则内的调查、设计、实现、配套文档及验证；另明确提交 / 推送范围】。具体实现由你调查并决定，无需等待统筹补齐设计；过程中补充依据、方案和关键取舍。遇到超出既定原则或授权范围的问题，带证据、影响、最小替代和建议提交讨论。最终交付实现范围、验证证据和剩余问题；状态按统一验收规则核定。

Epic 编号统一使用 `EPIC-<DOMAIN>`，领域词为大写英文，多个词以连字符连接；展示名称采用“领域/对象＋工作目标”的短名称。已有领域编号不随标题润色改变；确需迁移时同步所有当前归属、筛选和文档引用，旧编号仅保留历史映射，不再作为活动身份。

Epic 记录身份、目标、范围、关闭条件及关联事项，不按子项比例自动关闭。

| 统一状态 | 条件 |
|---|---|
| 待讨论 | 已登记，目标、范围或需统筹裁决的原则尚待明确；普通实现细节待调查不单独构成待讨论理由 |
| 方案成型 | 目标、范围、完成条件及设计原则明确，可按实际授权推进；不要求预先完成详细设计，包括调查实施、审查中和尚未发布的实现 |
| 待验收 | 本阶段交付已确认进入目标分支；Spark 迁移为 develop-spark。文档发布只表示文档交付，不表示能力已实现 |
| 已完成 | 统筹明确接受本事项完成条件及适用证据；文档、静态命题和运行能力使用相匹配的验证 |

算子 Epic 的 Feature 按用户确定的[基本实现证据门槛](reference/spark-plan.md#operator-migration-register)细化前两级：没有基本实现或尚未核实等价承接者归待讨论，已确认主体或限定等价实现者才归方案成型。该例外不改变其他 Epic 的状态定义；算子卡同时展示实现证据分类，区分已有底座、确认缺失与待核实。“待讨论”不撤销已明确的必做目标，也不要求已获授权的调查等待新的许可。

流程：发现去重登记 → 讨论范围和完成条件 → 按已有授权实施 → 核实分支交付 → 统筹验收 → 关闭并维护现行文档。提交、push、静态审查或测试存在不自动等于通过；设计 Task 完成不表示对应 Feature 完成。

仅用户要求时同步，不自动定时、通知或派单。工作线反馈编号、范围变化、实现/验证事实、提交/报告、下一步和正文位置；统筹按编号去重，区分实测快照与当前分支。独立新范围另列；部分通过可拆成同层完成事项，原项只保留剩余范围，通过关联编号连接，避免重复统计。

完成或排除后按原生命周期退出活动待办，保留现行合同、能力及必要证据；总览完成组默认收起。跨工作线 TODO/FIXME 引用稳定编号与 owner，普通局部解释不必全部建事项。旧待办随相关维护逐步规约，不批量改写未知状态，不自动清扫全仓。

<a id="issue-handling-levels"></a>
#### 处理层级与转交

一轮可以以修复、补证、排除或明确转交结束，不要求产生代码或提交。处理层级表示下一步由什么方式推进，与缺陷分类、严重程度和优先级分开；转交不降低优先级，也不等于问题已解决。

| 层级 | 适用条件 | 本轮出口 |
|---|---|---|
| L1 自动修复 | 根因、有效合同和最小完整范围明确，可在既有授权内验证 | 修复并按风险完成 review；未闭合则记录剩余范围并转交 |
| L2 专项分析 | 证据不足、复现不稳定、跨模块根因未收敛，或验证/独立审查条件缺失 | 记录可区分的下一项取证、所需环境或角色，等待专项处理 |
| L3 人工决策 | 必须由人确定合同取舍、职责/恢复语义或外部条件与授权 | 提交有依据的选项、影响和待决定事项，等待人工决定 |

新问题按实际条件确定层级，不必逐级试错。普通红测、环境准备或有新增证据的迭代不自动升级；同一阻塞或同一失败假设没有新增证据时，停止重复尝试。一轮未闭合要在原 owner 标明层级和剩余范围，不能只留在聊天里，也不能为凑产出改选无关问题继续扩大本轮。

转交记录保留原问题身份，补齐：当前层级/状态、已核实与排除的事实及证据、具体阻塞、下一步及所需角色/条件、重新进入 L1 的条件。只保留决定下一步所需的信息，不累计每轮流水账；未知接收人写“待分配”，标记转交不代表已经派单或通知，不自动发送消息、创建任务或安排定时重试。

后续自动选题跳过等待交接的 L2/L3 项；出现符合记录的新证据、环境恢复或人工决定后才重新评估层级，不能因开启新一轮而重置。用户明确指定该项时可以继续所需分析，但不把该请求自动解释为批准尚待决定的新机制。没有合格候选时交付选题结论与阻塞即可，不制造修复。

问题较复杂、需要独立维护固定源码对照或方案取舍时，才在 work-items 展开；owner 保留问题身份与有效结论，工作项承载详细分析，不各自维护状态。roadmap 的通用方向、依赖和验收摘要按相应变化更新，链接正文，不收录所有巡检发现；Spark 迁移[唯一模块进度表](development/roadmap.md#spark-module-progress)另按其完整批次收尾与复核合同同步状态/证据，不复制详细问题台账。单次巡检报告记录基线、实际覆盖与未审区域；有报告保存授权时放入本次证据目录，不逐次追加到设计或工作项。

复核先按根因匹配旧项，再更新证据；基线过旧标为待复核，不凭年龄或一个提交关闭。取得对应最终行为和必要验证证据后，更新合同、能力及测试，移除活动问题、失效导航和重复计划。误报须有排除依据；无需执行证据的纯静态命题按其证明闭合。解决后仅保留仍解释有效约束的最小理由/反例，不维护持续增长的已关闭问题库，旧内容由 Git 追溯。

### 正文组织与证据

设计按最终架构描述职责、交接、不变量和必要理由；未实现部分标明目标、边界与待解问题，不预造机制。实现范围归能力矩阵和接口参考，运行结论须注明实际制品、环境和范围；源码阅读、静态检查与运行验收分别表述，不用设计目标或生成清单代替验证。

当前文档只维护最新状态，不保留按 v11/v12 等历史版本或功能接入顺序追加的叙述；仍有效的协议版本、兼容与拒绝规则归协议文档。状态页直接描述能力和限制，不记录临时授权、中间进度或“本轮新增”。旧内容由 Git 追溯，不另存快照。必要的上游版本、决策理由、反例与具名证据基线用于解释现行合同，不作为开发流水账。

| 变化 | 更新位置 |
|---|---|
| 代理工作规则与执行方法 | AGENTS.md 维护入口，详细方法归项目 skills 或对应 owner |
| 职责、正确性约束或设计取舍 | 对应详细设计；跨模块变化同步总体设计 |
| 接口、编码、兼容行为 | 对应参考/协议文档 |
| 命令、配置、部署或故障处理 | 对应指南 |
| SQL 准入或支持边界 | 能力矩阵；使用入口引用该矩阵 |
| 当前实现、能力缺口或后续依赖 | 开发进展/能力矩阵/路线图，遵守上述问题生命周期 |
| 实验与故障经验 | 长期不变量归设计，可复现处理归指南；只保留解释有效约束的结论、条件和必要反例 |

当前设计、参考和指南应独立指导对应工作；有效格式、恢复前提和设计条件不能只藏在历史链接中。易变接口注明核对基线和方式；稳定设计不机械刷新日期，也不因编辑文档暗示已重新核验源码或运行结果。

### 修改与检查

移动文件时同步入站链接、出站相对路径、锚点及仓库内路径引用。文档整理不改变运行现场；产物保留遵守[测试产物边界](testing/README.md#测试产物的保留边界)，不为文档链接延长全部附件寿命或补造现场。已清理的证据不得继续描述为可访问或已重新核验。

已提交文档的本地链接必须指向同一仓库随 Git 交付的文件，或包含已跟踪文件的目录；本机存在的忽略文件、未跟踪文件以及其它 worktree 的产物都不能作为链接目标。临时运行报告放在聊天或 PR 的交付说明中；长期文档保留当前能力、限制、必要源码基线与可复现入口，不累积逐次通过数和夹具修订日志。需要永久引用的证据先按保留授权正式归档，再使用可交付路径或稳定外部地址，不能仅去掉链接语法继续依赖临时报告。`file://` 本机绝对地址不具有跨工作区可用性，也不能绕过上述检查。命令和代码示例中的输出路径不等于文档链接。

`documentation` 在 Git 工作区同时校验目标存在性、Git 索引中的交付归属和文档锚点；即使忽略文件当前存在也会失败。新文件须进入拟交付索引后才能成为有效目标。没有 Git 索引的独立文档夹具或源码快照只能校验存在性和锚点，不能据此证明 Git 交付完整。

仅文档变更按[测试规则](testing/README.md)做内容、链接与差异审阅，不准备数据库或构建引擎：

```sh
python3 scripts/run_tests.py --suite tooling --tests documentation
```

可在执行前加 `--list` 预览测试选择。

检查器对 README、AGENTS 和 docs 中的本地文件/锚点错误返回失败；对改动的现行文档给出不可达页面、过程措辞和长段落重复的审阅提示。提示由内容审阅判断，不自动判错或新增例外清单。检查器不访问外网，也不能证明语义无重复或文档与源码一致。
