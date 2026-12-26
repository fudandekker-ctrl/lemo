# 外部目录与 Iceberg SQL 读取

本文记录基于 `715bd87` 的外部目录首期交付和当时验收。当前挂接范围及命令见[使用说明](../guides/tables/external-catalog.md)，生产 RPC 及版本见[元信息服务参考](../reference/metadata-service.md)。

## 从只读描述到 SQL 写入

基线 `fe28da856`。原 CatalogRouter 能读取本地表定义，事务服务在外部目录入口拒绝扫描。查询侧已有固定来源、PG 写入准备、分布式执行与受管目标提交，nightly 客户端仍依赖文件导入。目标是在 Catalog 补齐读取，源和目标独立，不增加专用执行阶段。当前使用边界见[连接器指南](../guides/tables/external-catalog.md)，固定发布与测试程序见[runner](../testing/runner.md#nightly-测试与显式归档)。

| 阶段 | 复用与缺口 | 验证边界 |
|---|---|---|
| P1 | 在挂载身份下固定 UUID、定义、snapshot，借用现有 BeginReadTransaction 返回文件清单。外部读无持久 pin，受管源和写入目标保留原事务 | 本地原生表、并发换版、重挂、空追加、表达式、内表互转、提交回执 |
| P2 | HDFS Hadoop 目录使用已有 native/WebHDFS 客户端补目录枚举和只读文件访问 | 文件打开期间换版、取消、缺失文件、后续成功、源摘要和真实集群 |
| P3 | REST v1 读取与固定索引通过既有 S3/HDFS 存储访问，以精确 URI 规划文件 | 分页、远端版本变化、只读保护，区分协议夹具与真实服务 |
| P4 | SF10 固定发布，PG DDL、INSERT SELECT、行数核对 | 小表分布式执行、部署契约及完整双引擎 nightly，分别报告 |

独立消费者仍包括 `scripts/e2e_deployment.py`、`tpcds_baseline.py`、`test_cluster_service.py`、`test_pg_resident.py`、`test_s3_managed.py` 和 `test_pg_iceberg.py`。保留文件导入命令和相关协议。外部 Hudi 读取、任意分支与删除文件执行未纳入。

### 固定上游证据与差异

- [Iceberg 1.9.1](https://github.com/apache/iceberg/tree/apache-iceberg-1.9.1) 的 HadoopCatalog、HadoopTableOperations、TestHadoopCatalog、TestHadoopCommits 用版本提示和连续后继确定头，临时文件不参与选版。沿用该顺序，缺 hint 或压缩定义时拒绝。RESTSessionCatalog、RESTTableOperations、TestRESTCatalog 和 [REST v1 契约](https://github.com/apache/iceberg/blob/apache-iceberg-1.9.1/open-api/rest-catalog-open-api.yaml) 提供 config、分页和 LoadTable 依据。当前固定 C++ 依赖没有启用 REST 构建，复用 curl 与 JSON 实现只读子集，无远端提交或凭证下发。版本不可用时失败。
- [iceberg-cpp 62c5c2f](https://github.com/apache/iceberg-cpp/tree/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9) 的 data_table_scan.cc、table_scan.cc、table_scan_test.cc 与 catalog/rest/rest_catalog.cc。结合 Java DataTableScan 和 ManifestGroup，沿用 StaticTable、UseSnapshot、Project、PlanFilesStream 的清单与删除适用性判断，空表返回空集合。无法执行的删除任务拒绝，避免返回已删除行。Hadoop 3.4.2 的 libhdfspp GetListing 和 hdfsListDirectory 测试用于目录枚举。PyIceberg 0.10.0 的 Transaction.append 和 io/pyarrow.py 用于离线写文件，多批共用一个 fast_append。
- [Spark 4.0.1](https://github.com/apache/spark/tree/29434ea766b0fc3c3bf6eaadb43a8f931133649e) 的 WriteToDataSourceV2Exec、FileFormatWriter、DataSourceV2Suite、FileFormatWriterSuite 将查询输入、任务写入、成功提交与失败中止分开。保留 Lemo 原有 DuckDB、调度器、写入回执及不确定结果恢复，未移植 Spark 的 JVM 运行时或提交器。上游源码核查不代表运行了上游测试。

## 本地目录首期历史实现

CatalogRouter 将既有内部提供者与两个本地外部来源接入同一对象接口；external_catalogs 仅保存挂接，ice_management 原子记录回执。v2 增量加入挂接/卸载/刷新和发现，不改变既有 v1 编码。只读围栏阻止外部请求进入原内部事务路径；未增加外部执行或写入。

Iceberg 使用固定 iceberg-cpp 读取原生 Schema/历史规格；本地 Hadoop hint+连续后继定位，缺失 hint/压缩元信息明确拒绝。Hudi 增加原生 metadata-only describe，不扫描数据文件，明确其字段身份和配置摘要身份的限制。

## 开发检查与环境

C++17 主构建及 C++23 独立服务构建通过，模块边界通过（175 个源码/头）。初次开发编译发现新目标缺少 Arrow 传递依赖、Hudi getTableCreateSchema 返回 Schema 对象，均已修正；不是测试运行失败。

Hudi 在 worktree 中重新 bootstrap 到独立 .deps/hudi，不覆盖原 checkout 的 launcher/classes。独立 Spark/Hudi oracle 在最终预检时也重新构建到本 worktree，避免并行主目录更新影响运行制品；测试专用 Java Iceberg 1.9.1 HadoopTables oracle 在 .deps/metadata-oracle 构建，业务查询不运行 Maven/Python。扩展依赖目录保持前段已物化的目录，避免历史软链接路径断言问题。

聚焦检查：旧 metadata_runtime 通过；external_catalog 两次通过（25.90 秒、23.21 秒），覆盖真实 Java Iceberg 演进、Spark/Hudi 提交与来源保护、持久化重启、回执故障回滚、旧内部回执及别名复用。随后调整能力声明与路径含空格的覆盖，最终制品验证结果如下。

## 最终验证

固定基线原 55 项完整保留，新增 external_catalog，总计 56 项；不以并行更新后的主目录测试清单替代本分支基线。

- 一次完整主仓库回归：54/56 通过，1048.77 秒；新增 external_catalog 通过（26.10 秒）。
- worker_node 失败：测试采样 DuckDB spill 文件大小时，文件被并发删除，出现 ENOENT；相关 Worker 与测试源码本次未修改。
- hdfs_bridge 失败：超过原有 30 秒超时。运行时有其他工作树并行回归，资源竞争是可能因素，尚未证明根因；相关源码和超时设置未修改。
- 保留原始失败后，两项定向复验均通过：worker_node 0.77 秒、hdfs_bridge 19.35 秒，总计 20.44 秒。复验不改写首轮结果。
- 独立元信息服务测试：2/2 通过，3.39 秒。

原始日志与制品摘要保存在本 worktree 的 runs/external-catalog-delivery/（忽略的运行产物）。按用户要求停止追加测试，提交现有实现与记录，未推送。当前不宣称 HMS/REST/远端存储、外部固定读取或 SQL 接入已完成；未展开 transaction 或分区数据读写。

## 元信息最小 demo（2026-10-23）

按用户收窄后的范围，新增 `scripts/demo_external_catalog.py`；只复用既有连接器与制品，无生产 C++/Java 接口改动。实际完成两类原生空表的挂接、发现、描述、刷新、卸载，并展示 Iceberg 原生 Schema/桶规格变更后的描述。完整输出见 `runs/external-catalog-demo-psrqox5o/transcript.json`；服务已关闭，演示数据保留。[复现说明](../guides/tables/external-catalog.md#最小演示)。

本次未运行测试、构建或回归，未接外部 SQL 扫描、Hudi timeline 演进、transaction 或分区数据读写。
