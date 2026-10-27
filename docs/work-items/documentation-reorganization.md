# 文档职责与目录整理

日期：2026-10-27。范围为仓库 Markdown 文档及其引用；未修改运行源码、测试、构建定义、依赖或部署。既有未跟踪 `.DS_Store` 保留，`.deps/`、`build/`、`runs/` 未清理。本次记录不构成任何引擎运行验收。

## 内容归属

[文档导航](../README.md)维护职责与更新规则；[AGENTS.md](../../AGENTS.md)保持代理规则入口。当前文档按 design/reference/guides/development/testing 分类；work-items 保留具名工作项，history 保存退役入口、旧基线与整理前快照。根目录只保留 docs/README.md。

总体设计提取 master、Worker、元信息和分布式执行详细契约，避免总体设计重复逐版本接入。当前 SQL 支持统一由能力矩阵维护；PG 使用、源码调用链、协议、兼容差异和验证方法分别维护。旧版聚合与 Catalog 私有编译工具明确标注适用范围，旧镜像恢复不作为当前部署流程。

## 冲突处理与保留经验

- 删除当前 README 的旧 18/99 全局状态，累计 99/99、最近完整整批及各集成制品验证分别在开发状态引用，不拼成最新全量通过。
- 移出旧窗口/外连接/物化 CTE/移动帧拒绝说明；当前矩阵保留每种形状与未开放边界。
- 根据 `local_plan_codec.cpp`、`task.cpp`、`plan_codec.cpp`、Registry 和 Worker/CLI 源码核对当前 LocalPlan v45、Task 5 / Remote 7、ExecutionPlan v12，以及 Worker S3 publication_stop/发布回调。
- 保留 Describe/执行共同定型、默认 CTE 内联与共享完整域、聚合状态/溢出、Semi/Anti 重复行、Union 流式丢行、取消不等于回滚、未知提交原身份核对等约束与反例。
- 保留 PG 新目录升级、DuckDB spill 的 SET 实测、S3 错误 ETag 删除、代理导致 Linux 测试环境失败、HDFS 日志观测误判等经验及原证据。

原始文档中的 523 个不同 `runs/` 定位均保留在当前文档或历史记录；没有补造报告。31 处历史制品链接指向当前工作区不存在的文件（含多处指向同一文件），已转成原始路径并明确标注“当前工作区未保留”。此前[类型集成](type-main-integration.md)已说明来源原始报告不在当前 checkout；本次保留来源交付结论，没有重新审计不存在的报告。

## 检查与边界

仅文档变更按[测试规则](../testing/README.md)执行内容、本地链接/锚点与差异检查，不运行引擎或性能测试。

- 检查 196 份 Markdown、1392 个本地文件/锚点链接，失效项为 0。
- docs/ 根目录仅 README.md；迁移前仓库根路径引用没有残留；全部工作项和历史文件有索引。
- 原 523 个 `runs/` 证据定位保留；代码围栏与文档标题结构检查通过。
- 已跟踪差异及新增 Markdown 的空白检查通过；改动范围仅 Markdown。

上述检查只确认文档组织、引用和证据路径保留，不确认历史外部 URL 持续可用，也不重新证明已有运行时或性能结论。

## 迁移对应

| 原路径 | 新归属 |
|---|---|
| `docs/modules.md` | [reference/modules.md](../reference/modules.md) |
| `docs/frontend.md` | [reference/frontend.md](../reference/frontend.md) |
| `docs/bound-plan.md` | [reference/protocols/bound-plan.md](../reference/protocols/bound-plan.md) |
| `docs/execution-plan.md` | [reference/protocols/execution-plan.md](../reference/protocols/execution-plan.md) |
| `docs/task-protocol.md` | [reference/protocols/task.md](../reference/protocols/task.md) |
| `docs/frontend-master-protocol.md` | [reference/protocols/frontend-master.md](../reference/protocols/frontend-master.md) |
| `docs/aggregate-v2.md` | [history/aggregate-v2.md](../history/aggregate-v2.md) |
| `docs/pg-aggregation.md` | [history/pg-aggregation.md](../history/pg-aggregation.md) |
| `docs/catalog.md` | [reference/catalog.md](../reference/catalog.md) |
| `docs/metadata-service.md` | [reference/metadata-service.md](../reference/metadata-service.md) |
| `docs/scan-planning.md` | [reference/scan-planning.md](../reference/scan-planning.md) |
| `docs/type-semantics-differences.md` | [reference/type-semantics-differences.md](../reference/type-semantics-differences.md) |
| `docs/resident-frontend.md` | [guides/deployment/frontend.md](../guides/deployment/frontend.md) |
| `docs/cluster.md` | [guides/deployment/cluster.md](../guides/deployment/cluster.md) |
| `docs/worker.md` | [guides/deployment/worker.md](../guides/deployment/worker.md) |
| `docs/console.md` | [guides/deployment/console.md](../guides/deployment/console.md) |
| `docs/sql.md` | [guides/sql.md](../guides/sql.md) |
| `docs/network.md` | [guides/recovery.md](../guides/recovery.md) |
| `docs/internal-tables.md` | [guides/tables/internal.md](../guides/tables/internal.md) |
| `docs/external-catalog.md` | [guides/tables/external-catalog.md](../guides/tables/external-catalog.md) |
| `docs/catalog-query.md` | [guides/tables/catalog-query.md](../guides/tables/catalog-query.md) |
| `docs/open-tables.md` | [guides/tables/open-tables.md](../guides/tables/open-tables.md) |
| `docs/iceberg-cpp.md` | [guides/tables/iceberg.md](../guides/tables/iceberg.md) |
| `docs/iceberg-writing.md` | [reference/iceberg-writing.md](../reference/iceberg-writing.md) |
| `docs/s3.md` | [guides/storage/s3.md](../guides/storage/s3.md) |
| `docs/hdfs.md` | [guides/storage/hdfs.md](../guides/storage/hdfs.md) |
| `docs/development/sql-capabilities.md` | [development/capabilities.md](../development/capabilities.md) |
| `docs/development/operator-extension.md` | [development/extending-operators.md](../development/extending-operators.md) |
| `docs/development/distributed-compute-plan.md` | [work-items/distributed-compute-plan.md](../work-items/distributed-compute-plan.md) |
| `docs/testing.md` | [testing/README.md](../testing/README.md) |
| `docs/benchmarking.md` | [testing/benchmarking.md](../testing/benchmarking.md) |
| `docs/linux-validation.md` | [history/linux-validation.md](../history/linux-validation.md) |
| `docs/real-hdfs-validation.md` | [history/real-hdfs-validation.md](../history/real-hdfs-validation.md) |
| `docs/real-s3-validation.md` | [history/real-s3-validation.md](../history/real-s3-validation.md) |
| `docs/tpch-q6.md` | [history/tpch-q6.md](../history/tpch-q6.md) |
