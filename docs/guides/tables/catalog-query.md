# Catalog 固定来源调试工具

本页仅说明显式历史私有 PG fixture `tools/pg_frontend/catalog.py`。正常查询使用[常驻 frontend](../deployment/frontend.md)，当前目录挂接见[外部目录指南](external-catalog.md)。本工具不作为控制台或生产查询入口；执行私有编译时显式设置 `CSPARK_PRIVATE_PG_DEBUG=1`。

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

## 解析、编译和执行

需要含 PyIceberg/DuckDB/PyArrow 的现有 `.deps/iceberg-tools` Python，以及已准备的私有 PG 17.4。输出目录必须是新目录。

```sh
# 仅解析并保存固定来源和结构
.deps/iceberg-tools/bin/python tools/pg_frontend/catalog.py \
  --config /absolute/mounts.json --table internal.sales.inventory \
  --binary build/cspark --output runs/resolve-inventory

# 真实 PG 编译、公共计划和 EXPLAIN，不提交 Worker 任务
.deps/iceberg-tools/bin/python tools/pg_frontend/catalog.py \
  --config /absolute/mounts.json --table lake.sales.payments \
  --binary build/cspark \
  --deps /absolute/verified-private-pg \
  --output runs/explain-payments \
  --sql 'SELECT sum(value) AS total FROM "lake.sales".payments WHERE key > 1'

# 在上个命令基础上增加 --execute 和 Worker 参数，即可实际执行
# --execute --worker 127.0.0.1:9101 --worker 127.0.0.1:9102 --partitions 4
```

PG 的私有数据库将 `catalog.namespace` 映射为一个带点的 schema 名，因此 SQL 需要写 `"lake.sales".payments`。每次编译只安装本次显式选定的表，不向 PG 复制实际行，也不生成模拟统计。表名和列名经过标识符转义；PG 标识符最长 63 字节，过长名称明确拒绝，避免截断碰撞。暂不提供 USE、多表编译或三段名字的透明重写。

产物包括 `binding.json`、`plan.bound`、`pg.json`、私有 PG 日志，以及执行时的 `query/`。PG 列位置在适配器内转换回实际稳定字段 ID，支持非连续 ID；PG OID 和列位置不进入公共计划。源字段和直接投影保留真实 nullable 约束，SUM 输出可空。

独立使用编译器时可传 `compile.py --binding binding.json --sql ... --output NEW.bound --deps PATH`。不带 binding 的旧 `--source orders` 演示入口继续兼容，不代表动态 Catalog 接入。

## 固定读取与所有权

1. 内部解析调用 `cspark catalog-export ENDPOINT TABLE STORAGE EXTENSIONS SOURCE_NAME`，从 Catalog 服务获取一致的 revision，并通过现有 Iceberg 规划器核对结构与元信息。
2. 外部解析调用上游 `load_table`，固定一次返回的 metadata 及其结构。查询执行不再读取上游 head，也不提交本地 Catalog 记录。
3. PG 根据固定结构完成真正 analyze/rewrite/planner，导出带类型表达式；适配器校验表身份、列类型和字段引用。
4. 内部执行按原 Catalog revision 重新解析；外部执行用 `--external-iceberg SOURCE` 读取计划里的不可变 metadata。两者都核对 UUID、源字段、snapshot ID，并沿用删除文件/不支持结构的拒绝规则。
5. 表头在编译后推进不改变本次读取；下次解析看到新表头。上游如果回收了旧 metadata 或数据，查询会失败，不会静默改读新版本。本切片不提供外部快照保留租约。

外部注册只在 `explain/sql --bound-plan` 查询入口接受，不进入 INSERT、Catalog commit、回收接口。底层已有的内部写入/提交机制保持原样，HDFS 写入仍未支持。不会将“查询外部表成功”当成拥有第三方文件。


## 历史验证

C01 的初始算子/类型限制和真实 Catalog/双 Worker 验收见[历史记录](../../history/catalog-query-snapshot-2026-10-27.md)。当前 SQL 支持只在[能力矩阵](../../development/capabilities.md)维护，不由本调试工具推导。
