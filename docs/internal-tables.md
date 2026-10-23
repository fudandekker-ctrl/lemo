# 内部 Parquet 表

内部表由 cspark 自己实现快照和事务，数据格式当前为 Parquet；与 `metadata-*` 的 Iceberg 格式入口、Hudi 原生适配及普通文件入口分开。设计见[内部事务](design/internal-transactions.md)，交付及验证见[T01](work-items/T01-internal-transactions.md)。

## 命令

先启动既有 C++17 Catalog 服务和 Worker，所有参与者必须能访问同一可信本地路径。不要使用 C++23 `cspark-metadata` 服务作为此入口的 Catalog。首期可用独立 Catalog 数据库，已有 Iceberg 元信息不会自动迁移。

```sh
./build/cspark catalog-serve 127.0.0.1:9100 /absolute/catalog.sqlite /absolute/catalog-session
./build/cspark serve 127.0.0.1 9200 /absolute/worker-session
```

Schema 文件与既有元信息 Schema 编码一致，例如两列可空 BIGINT，字段 ID 分别为 11 和 29：

```text
2
11 "user_id" 0 0 0 1
29 "amount" 0 0 0 1
```

```sh
./build/cspark internal-create 127.0.0.1:9100 /absolute/warehouse orders create-orders /absolute/schema.txt
./build/cspark internal-sql 127.0.0.1:9100 /absolute/warehouse /absolute/new-write-job --table orders --sql 'SELECT user_id,amount FROM t' --input /absolute/input.parquet --write append --operation append-001 --worker 127.0.0.1:9200
./build/cspark internal-sql 127.0.0.1:9100 /absolute/warehouse /absolute/new-read-job --table orders --sql 'SELECT user_id,amount FROM t' --worker 127.0.0.1:9200
```

SQL 编译正常使用 `CSPARK_FRONTEND_DSN` 的已部署 frontend；仅显式历史调试 fixture 可设 `CSPARK_PRIVATE_PG_DEBUG=1`。`--alias` 默认 t；读取 `--revision N` 固定历史快照。写入 `--write overwrite` 表示全表覆盖，基准由最新或显式 revision 选定；提交时 head 变化返回 Conflict。无 `--input` 时写入从本次固定目标快照读取。操作 ID 和 query ID 只允许 1—128 位 ASCII 字母、数字、下划线或连字符。

读结果返回 `result=/absolute/result.parquet`。写入返回稳定 table ID、revision 和 metadata。新表空快照为 revision 1。数据文件不要求 Iceberg field ID；固定 Schema 的字段 ID 由内部快照保存，Schema 演进尚不支持。内部快照不是 Iceberg metadata，不能交给 Iceberg Reader。

## 确认、恢复与放弃

```sh
./build/cspark internal-status 127.0.0.1:9100 /absolute/warehouse append-001
./build/cspark internal-resume 127.0.0.1:9100 /absolute/warehouse append-001
./build/cspark internal-abort 127.0.0.1:9100 /absolute/warehouse failed-001
./build/cspark internal-reclaim 127.0.0.1:9100 /absolute/warehouse failed-001
```

resume 使用 warehouse 中原操作日志，不重跑 SQL；数据交接完成后可以不保留计算 job。传输错误只表示结果未知，必须原身份确认；不要再次运行原 SQL 创建另一笔写入。日志尚未形成时不属于事务恢复范围。status 按不可变日志核对已有状态，不登记新的 begin，返回 absent/prepared/committed/aborted。absent 仅表示权威端尚未登记该操作，不能用于推断新身份可重复写入；可按原日志 resume 或通过完整请求 abort 建立永久围栏。

abort 不能撤销已提交操作。reclaim 只删除已放弃操作拥有、已确认且可围栏的文件，日志与未确认对象保留。所有已提交历史快照和数据保留，不做自动 GC。第一版本地无分区、单表单次操作，不包括常驻 PG 写 SQL、跨表、多语句事务或远程存储。

验证：macOS 13.5.1 ARM64、本地/回环；完整回归 57/57。新内部 SQL 链路使用显式私有 PG 测试 fixture，未验收内部表常驻 PG 注册或 DML。DECIMAL/DATE 的内部存储精度与空值验证不扩展现有 SQL 前端的表达式支持范围。使用混有旧未索引历史版本的 Catalog 时，既有保守回收围栏可能拒绝 reclaim；不绕过它删除对象。
