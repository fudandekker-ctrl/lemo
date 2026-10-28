# Catalog 固定来源调试工具

本页说明固定来源调试工具 `tools/catalog.py`，它解析目录并接收已绑定计划，不编译 SQL。正常查询使用[常驻 frontend](../deployment/frontend.md)，当前目录挂接见[外部目录指南](external-catalog.md)。本工具不作为控制台或生产查询入口。

## 目录挂载

第一版用显式 JSON 文件挂载目录；这是连接配置，不是另一套表元信息数据库。内部表的结构、UUID、Catalog revision 和数据快照由现有 Catalog 服务返回；外部表的结构、UUID、metadata URI 和当前快照由 PyIceberg 从第三方 Catalog 读取。

```json
{
  "version": 1,
  "mounts": {
    "internal": {
      "kind": "internal",
      "endpoint": "127.0.0.1:9200",
      "storage": "local"
    },
    "lake": {
      "kind": "iceberg",
      "name": "third_party",
      "revision": 1,
      "storage": "local",
      "properties": {
        "type": "sql",
        "uri": "sqlite:////absolute/third-party.sqlite"
      }
    }
  }
}
```

表身份为 `catalog.namespace.table`，例如 `internal.sales.inventory` 与 `lake.sales.payments`。内部 Catalog 的实际表名为 `sales.inventory`，挂载层加上目录前缀；原有不带别名的 `--catalog-table NAME` 继续兼容。外部 `name` 是上游 Catalog 的名字，SQL Catalog 的记录可能按这个名字隔离，不能随意用本地别名替换。

`storage` 可选 `local`、`s3`、`hdfs`，沿用现有 C++ FileIO 配置。外部元信息解析还需要对应的 PyIceberg FileIO 依赖和配置；本切片仅实测本地 SQL Catalog，未新增或验证远端 REST/Hive/Glue 服务、外部 S3/HDFS 部署。已有内部存储回归仍独立执行。

外部 `revision` 是**挂载配置的版本**，配置改变时由调用方递增，不是上游表 revision。在公共计划 v1 的 `catalog_revision` 槽位传递此版本；具体数据由 UUID、不可变 metadata URI 和 snapshot ID 固定。`binding.json` 保存来源类型和挂载版本，重放时必须连同计划保存，不能仅从裸计划猜测来源类型。

可用 `property_env` 将 PyIceberg 属性映射至环境变量，例如 `{"token":"ICEBERG_TOKEN"}`；程序不将连接 properties 或令牌写入 binding 证据。不要把凭据放进 Git。

## 解析和执行

需要含 PyIceberg/DuckDB/PyArrow 的现有 `.deps/iceberg-tools` Python。输出目录必须是新目录。

```sh
.deps/iceberg-tools/bin/python tools/catalog.py \
  --config /absolute/mounts.json --table internal.sales.inventory \
  --binary build/cspark --output runs/resolve-inventory

# 输入计划的来源名称、Schema、UUID 和快照须与解析结果一致
.deps/iceberg-tools/bin/python tools/catalog.py \
  --config /absolute/mounts.json --table lake.sales.payments \
  --binary build/cspark --output runs/explain-payments \
  --bound-plan /absolute/payments.bound
# 增加 --execute --worker HOST:PORT 可实际执行
```

产物包括 `binding.json`、输入副本 `plan.bound` 及执行时的 `query/`。正式 SQL 由已部署 resident frontend 编译；本工具不生成或维护另一套 SQL 适配器。

## 固定读取与所有权

1. 内部解析调用 `cspark catalog-export ENDPOINT TABLE STORAGE EXTENSIONS SOURCE_NAME`，从 Catalog 服务获取一致的 revision，并通过现有 Iceberg 规划器核对结构与元信息。
2. 外部解析调用上游 `load_table`，固定一次返回的 metadata 及其结构。查询执行不再读取上游 head，也不提交本地 Catalog 记录。
3. 调用方提供已绑定计划；原生执行入口校验表身份、列类型和字段引用。
4. 内部执行按原 Catalog revision 重新解析；外部执行用 `--external-iceberg SOURCE` 读取计划里的不可变 metadata。两者都核对 UUID、源字段、snapshot ID，并沿用删除文件/不支持结构的拒绝规则。
5. 表头在绑定后推进不改变本次读取；下次解析看到新表头。上游如果回收了旧 metadata 或数据，查询会失败，不会静默改读新版本。本切片不提供外部快照保留租约。

外部注册只在 `explain/sql --bound-plan` 查询入口接受，不进入 INSERT、Catalog commit、回收接口。底层已有的内部写入/提交机制保持原样，HDFS 写入仍未支持。不会将“查询外部表成功”当成拥有第三方文件。


## 历史验证

C01 的初始算子/类型限制和真实 Catalog/双 Worker 验收见[历史记录](../../history/catalog-query-snapshot-2026-10-27.md)。当前 SQL 支持只在[能力矩阵](../../development/capabilities.md)维护，不由本调试工具推导。
