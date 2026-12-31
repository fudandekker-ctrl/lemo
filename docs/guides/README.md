# lemo 使用手册

本手册面向部署、查询和日常运维。首次使用按下面的顺序阅读；接口细节保留在各专题，支持范围以[能力矩阵](../development/capabilities.md)为准。

## 第一次部署并执行查询

首次使用优先跟随[从零部署到第一条 SQL](getting-started.md)：包含环境准备、分终端启动、认证、预期结果和故障定位。下面的专题路径用于查阅细节。

1. 按[首次部署教程](getting-started.md#1-准备环境和固定依赖)准备依赖，构建主程序、PG 模块和独立 metastore。
2. 按[部署准备](deployment/cluster.md#部署前准备)选择目录、地址和资源，启动 metastore、master 与 Worker，将演示 Parquet 导入受管内表。
3. 按[frontend 部署](deployment/frontend.md#duckdb-frontend)启动 DuckDB Frontend、配置授权来源和客户端地址并执行第一条查询。
4. 按[部署验收](deployment/cluster.md#部署验收与停止顺序)核对成员、结果和退出方式。

首次部署使用已配置远端存储的 Iceberg 仓库。接入其他来源时再追加对应配置。

## 按任务查找

| 任务 | 操作章节 |
|---|---|
| 查参数、默认值、作用域和命名迁移 | [配置与参数参考](../reference/configuration.md) |
| 部署、成员、排空与服务管理 | [常驻集群](deployment/cluster.md)、[独立集群部署脚本](deployment/script.md) |
| PG 认证、权限、参数和升级 | [frontend](deployment/frontend.md) |
| Worker 线程、内存、槽位和 spill | [Worker 资源](deployment/worker.md) |
| 从可信环境直接连接 master | [Spark SQL 本地 CLI](deployment/frontend.md#spark-sql-本地-cli) |
| 执行 SQL、查看计划和结果 | [SQL 使用](sql.md) |
| 定位慢查询、调整并行度和优化规则 | [性能诊断与调优](performance.md) |
| 创建内部表、写入和确认提交 | [标准 Iceberg 内表](tables/internal.md) |
| 挂接外部目录、读取 Iceberg 快照 | [外部目录](tables/external-catalog.md) |
| 导出旧 Catalog 来源或操作表格式原型 | [Catalog 来源导出](tables/catalog-query.md)、[普通文件与 Hudi](tables/open-tables.md) |
| 配置远端存储 | [S3](storage/s3.md)、[HDFS](storage/hdfs.md) |
| 查询失败、重新提交与提交未知 | [查询失败指南](recovery.md) |
| 使用管理界面 | [控制台](deployment/console.md) |

## 使用范围

教程采用 [common 模式](deployment/cluster.md)，通过独立 DuckDB Frontend 访问集群。PG 与 Spark SQL 属于实验性兼容前端。多机地址配置、查询生命周期和资源设置各有具体约束；它们的存在不表示已经具备 HA、生产容量或全部 PostgreSQL 兼容保证。实际制品的验证范围见[开发状态](../development/README.md#验证边界)。

默认参数、接口说明和验收记录各保留在其责任文档，本手册只提供操作入口。
