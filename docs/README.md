# 文档导航与维护约定

项目介绍、构建和首次运行见[项目 README](../README.md)。开发代理先读[AGENTS.md](../AGENTS.md)和[总体设计](design/README.md)。本目录按用途组织：设计说明契约，参考说明接口，指南说明操作，研发入口说明当前状态，测试文档说明方法，工作项按需说明尚有价值的源码分析和取舍，历史只保留仍有解释价值的资料。

## 四条阅读路径

部署和日常操作也可直接进入[使用手册](guides/README.md)，按首次部署、查询、性能诊断和恢复顺序阅读。

无需通读所有文档。先按目标选择下面一条路径，主题索引留作按需查询；同一文档可以出现在多条路径中，正文只维护一处。

### 跑起系统并完成查询

1. [项目 README](../README.md#构建与演示)：准备固定依赖并完成构建，随后按常驻集群示例启动 master/Worker。
2. [frontend 部署](guides/deployment/frontend.md#一次部署常驻运行)：初始化、启动和绑定 Foreign Table；按文中的 psql 查询确认来源、权限和连接配置。
3. [SQL 使用](guides/sql.md)：选择 PG 客户端或 CLI，确认结果位置与排序语义；支持形状按[能力矩阵](development/capabilities.md)核对。
4. [集群排查](guides/deployment/cluster.md#启动后的检查与常见故障)：用成员、查询状态和诊断区分部署、执行与消费问题；查询失败后的重新提交及原生表提交边界见[查询失败指南](guides/recovery.md)。

完成标准是目标查询返回预期结果，不以启动命令没有报错代替。内部表、Iceberg、S3/HDFS 和控制台按下方主题入口追加阅读，不要求首次使用全部部署。

### 理解系统与正确性边界

1. [总体架构](design/README.md)：理解目标、角色和状态权威，再沿[一次查询的端到端阅读路径](design/README.md#一次查询的端到端阅读路径)串起准备、固定读取、规划、调度、执行、结果与释放。
2. [数据描述与规划分层](design/data-description.md)：理解来源、字段身份、Dataset/RDD 与物理属性。
3. 按关注点读[前端](design/frontend.md)、[master](design/master.md)、[Worker](design/worker.md)或[元信息](design/metadata.md)；执行依赖和物化读[分布式执行](design/distributed-execution.md)。
4. 涉及值语义时读[类型设计](design/types.md)和[SQL 语义参考](reference/sql-semantics.md)；涉及业务提交时读[内部事务](design/internal-transactions.md)。

设计说明系统最终应有的架构、有效契约与目标，作为后续功能的设计依据；判断是否已经实现，再查能力矩阵及对应实现参考，不从设计图推断交付完成。

计算主链路的专题入口：

| 问题 | 功能行为与架构机制 |
|---|---|
| 逻辑计划怎样变成分布式物理计划和任务 | [分布式物理计划设计](design/physical-plan.md)，计划分层、物理合同与展开边界 |
| 万级 Worker 如何组群与维持成员关系 | [集群功能契约](design/master.md#集群资源与派发契约)、[组群架构与问题](design/master.md#large-cluster-architecture) |
| 一个 Task 如何分配给 Worker | [Task 分配契约与架构](design/master.md#task-placement) |
| Worker 接到 Task 后如何执行 | [执行功能契约](design/worker.md#task-execution-contract)、[单机 engine 架构与问题](design/worker.md#task-execution-architecture) |
| 中间数据如何写出、读取和回收 | [Shuffle 功能契约](design/distributed-execution.md#shuffle-functional-contract)、[Shuffle 架构与问题](design/distributed-execution.md#shuffle-architecture) |

功能契约说明行为与失败条件，架构说明组件、状态权威及实现机制；协议维护字段和参数，指南维护操作。代码核对发现的问题写入对应设计的问题节，按[问题归属与生命周期](#问题归属与生命周期)区分确认缺陷、静态风险、未实现目标和证据缺口；测试覆盖与当前运行通过结果分别说明。

### 定位代码并实施修改

1. 开发代理先读[工作约定](../AGENTS.md)；用[模块参考](reference/modules.md)定位源码、构建目标和依赖边界。
2. 阅读行为涉及的设计与接口参考；跨角色变更要沿调用方、被调用方及持久化/恢复路径核对，不只看改动文件。
3. 新增算子或表达式按[扩展指南](development/extending-operators.md)确定最小接入路径；其他任务遵循对应接口和操作指南。
4. 按[测试规则](testing/README.md#1-选择规则)选择聚焦与最终验收范围，并检查测试注册；只有涉及性能问题才追加[计量方法](testing/benchmarking.md)。

交付前更新该行为的唯一维护位置，并报告实际验证范围。历史切片用作反例和证据，不作为当前接口或实施顺序的替代。

### 核对能力与限制

1. 用[能力矩阵](development/capabilities.md)确认类型、签名、查询形状和明确限制。
2. 用[开发进展](development/README.md)了解当前实现及已知缺口，再按对应设计、接口和源码核对。
3. 验证当前制品时按[测试规则](testing/README.md)选择实际场景与环境，源码阅读、实验结果和运行验收分别判断。

当前文档不依赖历史试验的报告、通过数、计时或日志目录。少量仍有解释价值的上游对照、决策理由和故障反例可按需查[工作项](work-items/README.md)；它们不形成长期实验台账，也不替代当前合同。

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
| `history/` | 仍能解释现行约束的少量历史资料 | 为保存过程而复制的整页快照或实验档案 |

优化器现有策略、Spark 4.0.1 对照与后续依赖见[迁移顺序](development/roadmap.md)。

## 接口与语义参考

- [NativeQuery / SourceBinding](reference/protocols/bound-plan.md)、[执行计划](reference/protocols/execution-plan.md)、[Task/原生片段/Result](reference/protocols/task.md)。
- [gRPC内部通信与生命周期](reference/protocols/transport.md)、[frontend–master](reference/protocols/frontend-master.md)、[集群成员/资源/结果保留](reference/protocols/cluster.md)。
- [SQL 与分布语义](reference/sql-semantics.md)、[SQL 基础转换详细契约](reference/sql-foundations.md)、[聚合状态](reference/aggregation.md)、[语义兼容差异](reference/type-semantics-differences.md)。
- [S3 发布与回收 API](reference/s3.md)。
- [Catalog](reference/catalog.md)、[统一元信息描述](reference/metadata-service.md)、[扫描规划](reference/scan-planning.md)、[旧 Catalog Iceberg 写入 API](reference/iceberg-writing.md)。

## 部署和操作指南

- 服务：[frontend](guides/deployment/frontend.md)、[集群](guides/deployment/cluster.md)、[Worker](guides/deployment/worker.md)、[控制台](guides/deployment/console.md)。
- [优化开关手册](guides/deployment/cluster.md#优化开关使用手册)：编译规则、默认值、配置与回退。
- 查询与恢复：[SQL](guides/sql.md)、[查询失败与重新提交](guides/recovery.md)。
- 表：[内部表](guides/tables/internal.md)、[外部目录](guides/tables/external-catalog.md)、[Iceberg](guides/tables/iceberg.md)、[Hudi/普通文件表](guides/tables/open-tables.md)。
- 存储：[S3](guides/storage/s3.md)、[HDFS](guides/storage/hdfs.md)。
- 显式历史 fixture：[Catalog 固定来源调试工具](guides/tables/catalog-query.md)，不作为正常查询入口。
- 验证环境：[Linux](testing/environments/linux.md)、[真实 HDFS](testing/environments/hdfs.md)、[真实 S3](testing/environments/s3.md)。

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

问题较复杂、需要独立维护固定源码对照或方案取舍时，才在 work-items 展开；owner 保留问题身份与有效结论，工作项承载详细分析，不各自维护状态。roadmap 仅在方向、依赖或验收条件变化时更新，链接正文，不收录所有巡检发现。单次巡检报告记录基线、实际覆盖与未审区域；有报告保存授权时放入本次证据目录，不逐次追加到设计或工作项。

复核先按根因匹配旧项，再更新证据；基线过旧标为待复核，不凭年龄或一个提交关闭。取得对应最终行为和必要验证证据后，更新合同、能力及测试，移除活动问题、失效导航和重复计划。误报须有排除依据；无需执行证据的纯静态命题按其证明闭合。解决后仅保留仍解释有效约束的最小理由/反例，不维护持续增长的已关闭问题库，旧内容由 Git 追溯。

文档静态检查通过统一入口运行，不准备数据库或构建引擎：

```sh
python3 scripts/run_tests.py --suite tooling --tests documentation --list
python3 scripts/run_tests.py --suite tooling --tests documentation
```

检查器对 README、AGENTS 和 docs 中的本地文件/锚点错误返回失败；对改动的现行文档给出不可达页面、过程措辞和长段落重复的审阅提示。提示不自动判错，也不新增例外清单；合理的运行轮次或必要重复由审阅判断。它不访问外网，不判断两个不同表述是否语义重复，也不能证明文档与源码一致。


当前状态页直接描述已实现能力、限制和证据入口，不使用“本轮”“当前分支新增”“随后”等相对实施叙述，不记录临时授权或开发中的中间验收状态。完成后按实际结果更新状态摘要；不为每次实验、失败、复验或合并强制创建长期文档。

同一结论只维护一处，其他文档链接它。总体职责以设计为准，实际支持以能力/接口参考为准，验证结论必须注明实际制品、环境和范围；发现冲突先核对源码和证据，不用设计目标覆盖实现事实。

| 变化 | 更新位置 |
|---|---|
| 工作方式或必须每次遵守的规则 | AGENTS.md，详细方法链接对应文档 |
| 职责、正确性约束或设计取舍 | 对应详细设计；跨模块变化同步总体设计 |
| 接口、编码、兼容行为 | 对应参考/协议文档 |
| 命令、配置、部署或故障处理 | 对应指南 |
| SQL 准入或支持边界 | 能力矩阵；使用入口引用该矩阵 |
| 当前实现、能力缺口或后续依赖 | 开发进展/能力矩阵/路线图；任务中的临时进度不进入长期文档 |
| 实验得出可长期使用的结论 | 提取结论、适用条件和必要理由写入对应设计、参考或指南；过程无独立价值则删除 |

设计以最终架构组织正文，不按实施或迁移阶段叙述。已确定部分写明职责、交接、不变量和必要理由；理解不足的未实现部分只写目标、原则、边界和待解问题，具体机制留待实施前讨论，不为章节完整预造细节。迁移步骤、临时授权、工作包、过渡结构和已被最终设计覆盖的中间结论从现行设计删除，不默认转存历史。实现及验证状态归能力矩阵、开发状态和证据，设计只在必要位置标注“目标/未实现”并链接；参考中的缺口须标注具体接口与范围。旧协议只在兼容部分保留，不按每次功能追加“本轮增量”。历史快照中的原措辞按基线解释，不用旧任务授权驱动新工作。

当前设计、参考和指南应能独立指导对应工作；仍在使用的格式、恢复前提和有效设计条件放在当前责任文档。历史链接只在能解释有效反例或决策时保留，不承载当前契约唯一说明，不要求保存全部实验附件。导航可从多条路径引用同一正文，不为不同读者复制文件。

易变的接口说明在核对时注明日期、源码/制品基线及核对方式；源码阅读、静态检查与运行验收分别标明。稳定设计不为凑日期反复更新。生成清单只说明可从源码导出的事实，不能自动产生“已验证通过”的声明。

踩坑经验按用途归位：长期不变量写设计，可复现故障处理写指南，已修缺陷只在必要时保留最小反例与原因；被现行结论覆盖的计划、试验和重复集成记录可以删除，不自动转存历史。不要另建持续增长的避坑大全。

移动文件时更新入站链接、出站相对路径、锚点及仓库内路径引用。文档整理不顺带修改运行现场；产物是否需要保留按[测试产物的保留边界](testing/README.md#测试产物的保留边界)判断，不因历史链接而延长全部附件的寿命，也不为凑齐链接复制或补造实验附件。已清理的现场不能继续描述为可访问或已重新核验。不伪造验证结果。仅文档变更按[测试规则](testing/README.md)做内容、链接和差异检查。
