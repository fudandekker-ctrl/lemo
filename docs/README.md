# 文档索引

[研发路线图](development/roadmap.md)维护阶段、依赖和验收条件；[开发进展](development/README.md)维护当前推进的切片、完成情况与阻塞，是开发交接入口。具体任务和交付证据保存在 `work-items/`，候选方向不自动构成实施授权。

[架构与模块边界](design/README.md)是唯一总体设计，已明确 C++ Spark 迁移目标、架构变更原则、计划分层、两段 adapter 和 AQE 演进。生产链路不是 JVM Spark/Catalyst/JNI；各入口维护同一目标。以下文档描述当前实现入口、协议或已有验证，不另行定义目标架构。发生差异时，目标职责以架构为准，实际支持范围以对应实现说明和制品验证为准；不能将目标当作已实现。

[类型系统详细设计与当前收口](design/types.md)细化标准设计的类型合同：19种类型映射、逻辑/物理表示、PG兼容边界及剩余类型暂缓决策；[能力矩阵](development/sql-capabilities.md)维护实际支持和验证入口。

[当前源码与构建模块](modules.md)列出现有角色的源码归属与构建依赖，供后续逐模块讨论使用，不规定能力演进顺序。

[测试选择与完整覆盖](testing.md)定义层级/模块标签、慢网络测试拆分、开发聚焦和集成全量规则。

## 使用与计算协议

| 文档 | 内容 |
|---|---|
| [常驻 PG frontend](resident-frontend.md)、[frontend–master 协议](frontend-master-protocol.md) | 一次部署、原生 PG 接入、固定来源、自有计划和有界结果 |
| [SQL](sql.md)、[前端](frontend.md) | 常驻编译入口、能力及历史兼容边界 |
| [常驻集群](cluster.md)、[优化开关手册](cluster.md#优化开关使用手册) | Coordinator、查询、19项编译规则默认值、配置/回退和AQE区别 |
| [Worker](worker.md) | 当前单实例、多连接及资源配置 |
| [网络执行](network.md) | 任务传输、镜像、取消、故障与恢复 |
| [任务协议](task-protocol.md)、[执行计划](execution-plan.md) | 当前版本的数据契约 |
| [BoundPlan](bound-plan.md)、[聚合 v2](aggregate-v2.md)、[聚合使用](pg-aggregation.md) | 当前受限计划及聚合语义 |
| [Web 控制台](console.md) | 连接常驻 frontend、catalog、master 的展示与查询入口 |

## 元信息、表与存储

| 文档 | 内容 |
|---|---|
| [外部 Iceberg/Hudi 目录](external-catalog.md) | 本地 warehouse 挂接、原生元信息描述、刷新/卸载和只读能力限制 |
| [统一元信息描述](metadata-service.md) | v1 兼容、v2 类型化布局/能力、内部 Iceberg 提供者及旧目录数据处理 |

| [内部表事务](internal-tables.md)、[详细设计](design/internal-transactions.md) | 自有快照、Parquet、原子提交、历史读取和恢复 |
| [Catalog](catalog.md)、[目录查询](catalog-query.md) | 当前 SQLite 服务、固定版本及外部表接入 |
| [Hudi 与无事务表原型](open-tables.md) | 可选原生 Java COW 适配、固定读清单、显式提交恢复与普通 Parquet 读写 |
| [iceberg-cpp 接入](iceberg-cpp.md) | 独立 C++23 构建、SqlCatalog 原子存储接缝及尚未完成的闭环 |
| [扫描规划](scan-planning.md) | 当前固定快照及支持的文件集合 |
| [Iceberg 写入](iceberg-writing.md) | 现有 C++ 写入 API、恢复及历史实现选择；不覆盖目标 TM 的 Iceberg 复用方向 |
| [S3](s3.md)、[HDFS](hdfs.md) | 当前存储适配、配置和限制 |

## 验证与历史

- [交付与验证索引](work-items/README.md)：按制品记录能力和测试。
- [基准口径](benchmarking.md)：计量定义与工具，不承诺性能优势。
- [Linux](linux-validation.md)、[真实 HDFS](real-hdfs-validation.md)、[真实 S3](real-s3-validation.md)：对应环境的历史证据。
- [TPC-H Q6 历史验证](tpch-q6.md)：旧入口记录，不能作为当前统一 SQL 的可执行承诺。
- [历史资料索引](history/README.md)：退役路线与验收记录，不定义后续实施顺序。
