# 本地 Iceberg/Hudi 外部目录交付

本文记录基于 `715bd87` 的外部目录首期交付和当时验收。当前挂接范围及命令见[使用说明](../guides/tables/external-catalog.md)，生产 RPC 及版本见[元信息服务参考](../reference/metadata-service.md)。

## 实现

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
