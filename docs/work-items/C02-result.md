# C02：全 C++ Catalog/TM 单语句、单表闭环

日期：2026-10-23。基线 `d1a0ebf`。实现及固定依赖说明见 [Catalog/TM](../guides/tables/iceberg.md)，本记录不建立另一份架构。

## 交付

- 独立 C++23 `cspark-metadata` 服务，Doris 固定版本管理模型的最小 C++ 适配；Catalog 稳定 ID/名称索引与 namespace/table/column 对象。
- 通过真实 iceberg-cpp SqlCatalog/CatalogStore 接入 SQLite，同事务发布表指针、不可变提交结果和写入终态；不再实现 Iceberg 提交算法。
- 上游 FastAppend、MergeAppend、Overwrite、Transaction；固定 metadata/snapshot 的文件规划。仅本地、无分区、v2、Parquet、已支持标量类型。
- C++17 MetadataClient 与 CLI 组合层，master 类型化图的 v4 WriteTable 终端，Worker 目标字段 ID 写入和有效 Attempt 交接。常驻 PG 编译 SELECT、原生协议读取；PG 直接 INSERT 仍明确拒绝。
- 同步的恢复请求与选中清单、文件所有权和回执、提交确认、读取 pin、保守 Unknown 调解、显式放弃与已确认对象安全回收。服务根独占并串行裁决；不宣称 HA。

## 代码归属

| 归属 | 主要制品 |
|---|---|
| Catalog | `src/catalog/iceberg/{catalog_manager,sqlite_store}.*` |
| TM | `src/transaction/iceberg/service.*` |
| C++17 接口 | `include/cspark/catalog/metadata_client.hpp`、`src/catalog/metadata_client.cpp` |
| 入口组合 | `src/cli/metadata_execution.cpp`、`src/cli/cluster.cpp` |
| 计划契约 | `src/plan/{typed_execution,plan_codec}.cpp`；仅开放完整类型化上游后的唯一写终端 |
| 独立构建 | `services/catalog/`、`scripts/bootstrap_iceberg.py`、校验固定的源码和 Arrow C++ wheel |

## 验证与边界

完整回归结果、命令、环境和摘要见 [验证记录](C02-validation.json)。开发阶段已经使用 PyIceberg 独立读取真实元信息/数据，验证追加、覆盖、空结果、旧快照、字段/类型/NULL 契约、多个 Worker、操作幂等、真实崩溃边界、native Transaction 冲突刷新重试和显式回收。

环境故障与业务测试分开处理：现代 LLVM 必须同时选择配套 libc++/libc++abi/libunwind，错误路径探针在集成验证前通过。未把构建失败或 bootstrap 下载失败计为引擎测试失败。

未提供分区表、delete files 执行、条件覆盖、Schema DDL、跨表/多语句事务、新 TM 的 S3/HDFS、自动快照过期和已提交历史文件清理。resident master 的读取 pin 保守保留，无自动空间收敛保证。旧持久化数据库启动前拒绝而不自动迁移或删除证据。物理多主机、Linux 新服务和 HA 不在本次验证结论内。

首轮完整回归发现 v4 解码器错误地接受无写终端的纯读计划；已收紧 v4 适用条件，保留旧拒绝测试不变。修复后的 frontend 与 typed_execution 聚焦检查 2/2 通过，再对更新后的主制品进行完整回归。

最终主仓库完整回归 **50/50** 通过（287.99 秒），独立服务完整回归 **2/2** 通过（1.00 秒）。源码边界、Python 语法、固定依赖 provision 预检及最终构建均通过。最终制品未推送远端。
