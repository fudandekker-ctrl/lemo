# 自有目录与外部 Iceberg 查询（整理前历史快照）

> 本页保留各版本格式、反例与验收引用。早期“当前”“尚未”仅适用于对应基线；当前接口见[文档导航](../../README.md)。

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

2026-10-22，C01 查询切片。后续 U02 已将这些挂载接入本地测试页面，选择表、字段和快照的说明见 [控制台](../guides/deployment/console.md)。cspark Catalog 继续作为自有表元信息权威，数据位置由 FileIO 管理，可选择本地、S3、HDFS。外部 Iceberg Catalog 通过独立适配器解析，不导入为自有表、不接管表提交、删除或文件回收。PG 仅保存一次编译所需的临时结构映射。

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
  --binary runs/catalog-final-build/cspark --output runs/resolve-inventory

# 真实 PG 编译、公共计划和 EXPLAIN，不提交 Worker 任务
.deps/iceberg-tools/bin/python tools/pg_frontend/catalog.py \
  --config /absolute/mounts.json --table lake.sales.payments \
  --binary runs/catalog-final-build/cspark \
  --deps /Users/dekker/code/ai/cspark-p01/.deps/p01 \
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

外部注册只在 `explain/sql --native-query` 查询入口接受，不进入 INSERT、Catalog commit、回收接口。底层已有的内部写入/提交机制保持原样，HDFS 写入仍未支持。不会将“查询外部表成功”当成拥有第三方文件。

## 能力与验证边界

C01 初始动态 PG 切片覆盖 INTEGER、BIGINT、TEXT、BOOLEAN、DATE，扫描/比较过滤/列投影/单个无分组 SUM。后续 [P04](pg-aggregation.md) 已实现显式 v2 分组、多聚合与 HAVING；下面的 v1 限制仅描述 C01 起始范围。空快照 ID=0 有效，空 SUM 为一行 NULL。NUMERIC 源字段、Join、分组、函数扩展和旧文件 schema evolution 仍明确拒绝；未扩大公共计划 v1 的算子范围。

本切片没有新增 CREATE/DROP SQL、自有表建表入口、外部写入、网页挂载编辑、目录服务中的连接配置持久化或通用目录枚举。自有表继续使用已有 Catalog 和写入 API；挂载文件只将这些能力接入查询。Web 后续切片可选择显式配置的目录表，原有本地 Parquet 入口仍保留。

回归入口：`scripts/test_catalog_frontend.py BINARY PG_DEPS EXTENSIONS`，也注册为 CTest `catalog_frontend`。它启动独立 cspark Catalog、第三方 PyIceberg SQL Catalog、真实 PG 和两个 Worker，覆盖不同表结构、非连续字段 ID、重复行、NULL、空快照、两个目录推进后固定旧读、错误身份拒绝，以及外部表不被导入/写回。每个用例保留可检查的计划、日志和 Parquet 结果。
