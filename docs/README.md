# 文档导航与维护约定

项目介绍、构建和首次运行见[项目 README](../README.md)。开发代理先读[AGENTS.md](../AGENTS.md)和[总体设计](design/README.md)。本目录按用途组织：设计说明契约，参考说明接口，指南说明操作，研发入口说明当前状态，测试文档说明方法，工作项和历史保存证据。

## 四条阅读路径

部署和日常操作也可直接进入[使用手册](guides/README.md)，按首次部署、查询、性能诊断和恢复顺序阅读。

无需通读所有文档。先按目标选择下面一条路径，主题索引留作按需查询；同一文档可以出现在多条路径中，正文只维护一处。

### 跑起系统并完成查询

1. [项目 README](../README.md#构建与演示)：准备固定依赖并完成构建，随后按常驻集群示例启动 master/Worker。
2. [frontend 部署](guides/deployment/frontend.md#一次部署常驻运行)：初始化、启动和绑定 Foreign Table；按文中的 psql 查询确认来源、权限和连接配置。
3. [SQL 使用](guides/sql.md)：选择 PG 客户端或 CLI，确认结果位置与排序语义；支持形状按[能力矩阵](development/capabilities.md)核对。
4. [集群排查](guides/deployment/cluster.md#启动后的检查与常见故障)：用成员、查询状态和诊断区分部署、执行与消费问题；仅需续跑或核对发布时进入[恢复指南](guides/recovery.md)。

完成标准是目标查询返回预期结果，不以启动命令没有报错代替。内部表、Iceberg、S3/HDFS 和控制台按下方主题入口追加阅读，不要求首次使用全部部署。

### 理解系统与正确性边界

1. [总体架构](design/README.md)：理解目标、角色和状态权威。
2. [数据描述与规划分层](design/data-description.md)：理解来源、字段身份、Dataset/RDD 与物理属性。
3. 按关注点读[前端](design/frontend.md)、[master](design/master.md)、[Worker](design/worker.md)或[元信息](design/metadata.md)；执行依赖和物化读[分布式执行](design/distributed-execution.md)。
4. 涉及值语义时读[类型设计](design/types.md)和[SQL 语义参考](reference/sql-semantics.md)；涉及业务提交时读[内部事务](design/internal-transactions.md)。

设计说明有效契约与目标；判断是否已经实现，再查能力矩阵及对应实现参考，不从设计图推断交付完成。

### 定位代码并实施修改

1. 开发代理先读[工作约定](../AGENTS.md)；用[模块参考](reference/modules.md)定位源码、构建目标和依赖边界。
2. 阅读行为涉及的设计与接口参考；跨角色变更要沿调用方、被调用方及持久化/恢复路径核对，不只看改动文件。
3. 新增算子或表达式按[扩展指南](development/extending-operators.md)确定最小接入路径；其他任务遵循对应接口和操作指南。
4. 按[测试规则](testing/README.md#1-选择规则)选择聚焦与最终验收范围，并检查测试注册；只有涉及性能问题才追加[计量方法](testing/benchmarking.md)。

交付前更新该行为的唯一维护位置，并报告实际验证范围。历史切片用作反例和证据，不作为当前接口或实施顺序的替代。

### 核对能力和验证证据

1. 用[能力矩阵](development/capabilities.md)确认类型、签名、查询形状和明确限制。
2. 用[开发进展](development/README.md#验证边界)区分累计正确性、整批结果及不同组合制品。
3. 经[工作项索引](work-items/README.md)进入对应交付/集成记录，核对基线、实际制品、环境、选定范围和首次失败/复验。
4. 需要复核时再读记录指向的原始报告、manifest、日志或截图。路径标注“当前工作区未保留”时，只能确认来源记录的结论，不能宣称已重新审计原始制品。

历史快照和退役资料由[历史索引](history/README.md)查询。历史记录可说明当时为什么这样做，但不覆盖当前契约，也不能拼接成最新制品一次完整回归。

统计信息的清单、采集成本与未知回退统一维护于[统计信息策略](reference/optimizer-statistics.md)。

## 目录职责

| 位置 | 唯一职责 | 不承载 |
|---|---|---|
| [AGENTS.md](../AGENTS.md) | 代理工作规则、必读入口、边界与交付要求 | 临时授权、进度、测试数字和历史纠错 |
| [项目 README](../README.md) | 项目概览、构建、首次使用入口 | 完整能力表或开发流水账 |
| `design/` | 有效架构决策、职责、不变量及必要理由 | 逐版本交付、当轮进度和测试明细 |
| `reference/` | 当前源码/接口、计算语义及实现边界 | 操作流水、候选排期和运行结果堆积 |
| `reference/protocols/` | 数据结构、编码、版本兼容、拒绝规则 | 将旧版本限制写成当前 SQL 限制 |
| `guides/` | 部署、配置、使用、故障处理 | 全量 SQL 能力副本或历史验收报告 |
| `development/` | 当前状态、能力、后续依赖和扩展方法 | 已结束切片长期积累 |
| `testing/` | 环境预检、测试选择、复现和计量方法 | 当前制品已通过的隐含承诺 |
| `work-items/` | 固定基线工作项、源码分析、交付与集成证据 | 当前架构或下一任务授权 |
| `history/` | 退役入口、旧路线、综合历史与整理前快照 | 当前支持范围和有效操作入口 |

优化器现有策略、Spark 4.0.1 对照与后续依赖见[迁移顺序](development/optimizer-strategy-migration.md)。

## 接口与语义参考

- [BoundPlan](reference/protocols/bound-plan.md)、[执行计划](reference/protocols/execution-plan.md)、[Task/LocalPlan/Result](reference/protocols/task.md)。
- [TCP传输与连接生命周期](reference/protocols/transport.md)、[frontend–master](reference/protocols/frontend-master.md)、[集群成员/资源/结果保留](reference/protocols/cluster.md)。
- [SQL 与分布语义](reference/sql-semantics.md)、[SQL 基础转换详细契约](reference/sql-foundations.md)、[聚合状态](reference/aggregation.md)、[语义兼容差异](reference/type-semantics-differences.md)。
- [S3 发布与回收 API](reference/s3.md)。
- [Catalog](reference/catalog.md)、[统一元信息描述](reference/metadata-service.md)、[扫描规划](reference/scan-planning.md)、[旧 Catalog Iceberg 写入 API](reference/iceberg-writing.md)。

## 部署和操作指南

- 服务：[frontend](guides/deployment/frontend.md)、[集群](guides/deployment/cluster.md)、[Worker](guides/deployment/worker.md)、[控制台](guides/deployment/console.md)。
- [优化开关手册](guides/deployment/cluster.md#优化开关使用手册)：23 项编译规则、默认值、配置与回退。
- 查询与恢复：[SQL](guides/sql.md)、[执行续跑和发布核对](guides/recovery.md)。
- 表：[内部表](guides/tables/internal.md)、[外部目录](guides/tables/external-catalog.md)、[Iceberg](guides/tables/iceberg.md)、[Hudi/普通文件表](guides/tables/open-tables.md)。
- 存储：[S3](guides/storage/s3.md)、[HDFS](guides/storage/hdfs.md)。
- 显式历史 fixture：[Catalog 固定来源调试工具](guides/tables/catalog-query.md)，不作为正常查询入口。
- 验证环境：[Linux](testing/environments/linux.md)、[真实 HDFS](testing/environments/hdfs.md)、[真实 S3](testing/environments/s3.md)。

## 内容维护规则

同一结论只维护一处，其他文档链接它。总体职责以设计为准，实际支持以能力/接口参考为准，已验证范围以对应制品记录为准；发现冲突先核对源码和证据，不用设计目标覆盖实现事实。

| 变化 | 更新位置 |
|---|---|
| 工作方式或必须每次遵守的规则 | AGENTS.md，详细方法链接对应文档 |
| 职责、正确性约束或设计取舍 | 对应详细设计；跨模块变化同步总体设计 |
| 接口、编码、兼容行为 | 对应参考/协议文档 |
| 命令、配置、部署或故障处理 | 对应指南 |
| SQL 准入或支持边界 | 能力矩阵；使用入口引用该矩阵 |
| 当前任务、阻塞或依赖 | 开发进展/路线图，移出已结束的过程叙事 |
| 实验或验收产生新证据 | 工作项，记录基线、环境、选定范围、失败、结果与限制 |

设计中的目标须标注“目标/未实现”，参考中的缺口须标注具体接口与范围。旧协议只在兼容部分保留，不按每次功能追加“本轮增量”。历史快照中的原措辞按基线解释，不用旧任务授权驱动新工作。

当前设计、参考和指南应能独立指导对应工作；仍在使用的格式、恢复前提和有效设计条件放在当前责任文档。历史链接用于反例、旧决策和制品证据，不承载当前契约唯一说明。导航可从多条路径引用同一正文，不为不同读者复制文件。

易变的接口说明在核对时注明日期、源码/制品基线及核对方式；源码阅读、静态检查与运行验收分别标明。稳定设计不为凑日期反复更新。生成清单只说明可从源码导出的事实，不能自动产生“已验证通过”的声明。

踩坑经验按用途归位：长期不变量写设计，可复现故障处理写指南，已修缺陷的反例与测试写工作项，退役方案和一次性事故写历史；每项保留结论、适用条件、原因与证据。不要另建持续增长的避坑大全。

移动文件时更新入站链接、出站相对路径、锚点及仓库内路径引用。原始日志、JSON、输入、截图和 `.deps/build/runs` 不随文档整理清理；无法访问的历史制品路径应明确标注，不伪造验证结果或补造证据。仅文档变更按[测试规则](testing/README.md)做内容、链接和差异检查。
