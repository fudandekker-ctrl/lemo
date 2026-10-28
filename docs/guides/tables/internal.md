# 内部 Parquet 表

内部表由 cspark 自己实现快照和事务，数据格式当前为 Parquet；与 `metadata-*` 的 Iceberg 格式入口、Hudi 原生适配及普通文件入口分开。设计见[内部事务](../../design/internal-transactions.md)，交付及验证见[T01](../../work-items/T01-internal-transactions.md)。

`internal-sql` 也可使用 `--bound-plan /absolute/query.bound`，与 `--sql` 二选一。该路径直接校验并 lower owned 计划，不连接 PG；读取来源的 Schema、Catalog revision、metadata 和 snapshot 必须与实际选定版本一致，旧计划不会静默改绑到最新快照。写入外部 Parquet 的计划来源与内部表读取来源分别校验，事务 prepare/commit/resume 流程不变。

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

SQL 编译使用 `CSPARK_FRONTEND_DSN` 的已部署 frontend；测试可提供显式 `--bound-plan`。`--alias` 默认 t；读取 `--revision N` 固定历史快照。写入 `--write overwrite` 表示全表覆盖，基准由最新或显式 revision 选定；提交时 head 变化返回 Conflict。无 `--input` 时写入从本次固定目标快照读取。操作 ID 和 query ID 只允许 1—128 位 ASCII 字母、数字、下划线或连字符。

读结果返回 `result=/absolute/result.parquet`。写入返回稳定 table ID、revision 和 metadata。新表空快照为 revision 1。数据文件不要求 Iceberg field ID；固定 Schema 的字段 ID 由内部快照保存，Schema 演进尚不支持。内部快照不是 Iceberg metadata，不能交给 Iceberg Reader。

## 确认、恢复与放弃

```sh
./build/cspark internal-status 127.0.0.1:9100 /absolute/warehouse append-001
./build/cspark internal-resume 127.0.0.1:9100 /absolute/warehouse append-001
./build/cspark internal-abort 127.0.0.1:9100 /absolute/warehouse failed-001
./build/cspark internal-reclaim 127.0.0.1:9100 /absolute/warehouse failed-001
```

resume 使用 warehouse 中原操作日志，不重跑 SQL；数据交接完成后可以不保留计算 job。传输错误只表示结果未知，必须原身份确认；不要再次运行原 SQL 创建另一笔写入。日志尚未形成时不属于事务恢复范围。status 按不可变日志核对已有状态，不登记新的 begin，返回 absent/prepared/committed/aborted。absent 仅表示权威端尚未登记该操作，不能用于推断新身份可重复写入；可按原日志 resume 或通过完整请求 abort 建立永久围栏。

abort 不能撤销已提交操作。reclaim 只删除已放弃操作拥有、已确认且可围栏的文件，日志与未确认对象保留。所有已提交历史快照和数据保留，不做自动 GC。T01 首版本地无分区、单表单次操作；常驻 PG 写入由下文 T02 扩展，仍不包括跨表、多语句事务或远程内部存储。

T01 历史验证：macOS 13.5.1 ARM64、本地/回环；完整回归 57/57。该次内部 SQL 链路使用显式私有 PG 测试 fixture；常驻 PG 注册和受限 INSERT 由后续 T02 验证。DECIMAL/DATE 的内部存储精度与空值验证不扩展现有 SQL 前端的表达式支持范围。使用混有旧未索引历史版本的 Catalog 时，既有保守回收围栏可能拒绝 reclaim；不绕过它删除对象。

## 常驻 PG 的内部表读写

T02 在现有入口新增内部表注册。Catalog 使用 C++17 `catalog-serve`；coordinator 将内部表、外部来源分别解析，master 不链接 transaction 实现。示例中 input 是已存在的普通 Parquet 输入，orders 是用 internal-create 建立的内部表：

```sh
./build/cspark coordinator-serve 127.0.0.1:9300 /absolute/master --catalog 127.0.0.1:9100 --internal-warehouse /absolute/warehouse --internal-table orders=orders --table input=/absolute/input.parquet --frontend-role YOUR_PG_ROLE
./build/cspark join-worker 127.0.0.1:9300 127.0.0.1:9200 /absolute/worker
```

在常驻 frontend 初始化并启动后，用既有 provisioning 命令分别映射两个来源（--source 是 coordinator 注册名）：

```sh
python3 scripts/pg_frontend.py bind /absolute/frontend --schema business --relation orders --source orders
python3 scripts/pg_frontend.py bind /absolute/frontend --schema business --relation input --source input
```

然后通过正常 PG 连接执行，不设置 CSPARK_PRIVATE_PG_DEBUG：

```sql
SELECT user_id, amount FROM business.orders;
INSERT INTO business.orders SELECT user_id, amount FROM business.input;
PREPARE load_filtered(bigint) AS
    INSERT INTO business.orders SELECT user_id, amount FROM business.input WHERE user_id > $1;
EXECUTE load_filtered(100);
SHOW cspark.last_write_operation;
```

PG INSERT 目前只支持按目标列顺序提供所有列的 SELECT 输入，类型必须精确匹配；已有单表或双来源单键 inner Join、过滤及支持的聚合可作为输入，也可以读取目标自身的固定快照。非事务文件与受支持的外部来源可以作为输入，但目标必须是注册的内部表。数据格式仍只支持本地无分区 Parquet。

写入必须是 writable autocommit、READ COMMITTED；BEGIN、BEGIN READ ONLY 及同一 Simple Query 多语句批次内的写入明确拒绝。INSERT VALUES、RETURNING、ON CONFLICT、部分列/重排/隐式类型转换、目标 trigger/rule/check constraint、UPDATE/DELETE、SQL overwrite/DDL、跨表/多语句事务未实现。CLI 的内部 overwrite 保留。SQL 前端原有类型及表达式边界仍生效。

Parse/Bind/Describe 和普通 EXPLAIN 不提交写入，EXPLAIN ANALYZE INSERT 拒绝。同一 Portal 的重复 Execute 只确认原结果；重新 EXECUTE 一条 PREPARE 则是新的逻辑写入。只有原子提交回执确认后返回 `INSERT 0 N`，N 是实际写入行数，包含零行写入。PG 显式复核目标 INSERT 与输入 SELECT 权限，目标无需额外 SELECT 权限；master 校验可信 frontend 角色和内部目标注册。

## 写入中断和结果确认

`SHOW cspark.last_write_operation` 返回当前 backend 最近一次发起的内部写入 ID；它在 PG 语句报错后保留。提交/结果响应丢失按同一身份重试，不能再次运行 SQL 并假设是同一笔操作。

写入中断、断线或未能确认结果时保守报告 SQLSTATE 08007（结果未知），错误包含可用的操作 ID；并发版本冲突为 40001。取消在 master 进入 publication 之前可以阻止提交；进入该阶段后，取消/租约/正常停机不声称回滚，先完成原操作确认。后台 PG backend SIGKILL 也不能撤销已生效的内部提交。

用原操作 ID 连接实际 Catalog（而非 master）和同一 warehouse，执行 internal-status/internal-resume；已提交回执与当前表头是否继续前进无关。若计算尚未交接，可能还没有 operation.txt；日志/状态缺失不能单独证明没有在途请求，应先确认 master 查询已终止并围栏，再决定是否重新计算。backend 死亡会丢失该 backend 的 GUC，可从保留的 master 观测/事务日志和 Catalog 回执核对身份。本期不承诺跨连接自动恢复或 master HA。

PG core 补丁允许非 RETURNING INSERT 经过既有外部 Portal 分派，仍禁止业务 Executor/CustomScan。需要新补丁摘要匹配的 PG 构建；用新目录保留旧安装：

```sh
python3 scripts/bootstrap_pg.py --deps .deps/pg-internal
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DCSPARK_PG_FRONTEND_DEPS="$PWD/.deps/pg-internal" -DCSPARK_PQ_LIBRARY="$PWD/.deps/pg-internal/install/lib/libpq.dylib"
```

上面的库文件名用于 macOS；Linux 应使用对应 libpq.so。当前新链路验证平台仍为 macOS ARM64、本地/回环，具体交付见 [T02](../../work-items/T02-resident-internal-tables.md)。

T02 验证：正常常驻 PG 链路通过；完整回归首轮 57/58，唯一既有调度断言原码单项复验 1/1 通过，失败记录保留。首版与本次交付证据分别记录，不能把 57/58 写成完整全绿。

## 并发 append（T03）

append 在明确的版本冲突后自动刷新最新表头，复用同一 operation 和已经选定的 Parquet 文件，再提交新候选；不重算查询。两个从相同版本开始的追加可以依次提交。查询输入仍是原固定快照，包括读取自身再追加的语句。

overwrite 保持严格基准检查。overwrite 先提交时，后来的 append 可以在 overwrite 的结果上追加；append 先提交时，旧基准 overwrite 返回冲突。Schema/表身份变更、数据或引用校验错误均不自动重试。

每次 seal/commit 最多 8 次刷新，commit 退避 10–320ms；单 operation 累计最多 64 轮。耗尽返回冲突（PG 为 40001），仍可使用原 operation 查询状态、恢复或显式放弃。网络/存储错误保持结果未知，不自动换身份、放弃或删除。恢复命令不变，禁止通过重新运行 SQL 代替原操作确认。

操作目录增加不可变 retry-N.txt 与 snapshot-retry-N.txt。日志保留，只有确认 Aborted 且满足原回收围栏的已确认 metadata/数据才能回收。初次交付仅编译及静态检查，未执行测试；后续 T03—T05 已纳入 `60d29bc` 组合验收，主仓库 68/68、独立服务 2/2，原始失败与修复见[集成记录](../../work-items/transactions-direct-integration.md)。该历史证据不代表当前 HEAD 重验。

## Manifest 快照（T04）

新操作写入 v2 快照：快照内嵌 manifest 索引，文件描述放入不可变 manifest-N.txt，每片最多 512 个新增 Parquet 文件。append 和追加重试复用旧 manifest；overwrite 只引用新清单。调用方式不变。

旧 v1 快照继续读取，通过原元信息指纹作为只读清单接入新追加。已有 v1 操作日志继续按原格式恢复，不改写历史数据。旧版本二进制不能读取 v2，读写端需要一起升级。

读取时核对 manifest 指纹、表身份、统计摘要和文件唯一性。缺失/损坏清单明确报错。回收继续依赖完整 Catalog 引用与原操作所有权；共享 manifest 不会归新操作回收。

快照不再重复保存全量文件描述，但仍保存完整 manifest 索引；T04 的 Catalog 提交仍枚举全量文件并受 10000 引用/1 MiB 上限约束；T05 变化见下节。未实现 manifest 合并、分区裁剪、缓存、GC 或远程内部存储，也未测量性能收益。初次交付仅编译及静态检查，后续组合验收见上节链接。

## Catalog 分层引用复用（T05）

新 v2 事务将每个 manifest 的成员清单登记为不可变引用组；快照仅保存直接根和组关联。正常 append/rebase 复用旧组，仅新增文件登记新成员，不重新展开或逐快照复制旧成员。旧 manifest 首次接入新索引时需要一次完整校验。

旧 v1 索引、日志及已封存的 T04 v2 平铺事务保留。恢复不会静默改写旧 seal。新数据库表为增量创建，不要求用户迁移已有数据文件。

新的 `reference_index` / `snapshot_reference_index` 返回直接根与 group 描述；旧 `references` / `snapshot_references` 保持完整展开语义，超过其 10000 项/1 MiB 上限明确报错，不返回部分列表。新分层快照不再受全表 10000 数据引用上限约束，但根集合、单组、每操作所有权、8 MiB RPC 及格式本身仍各有上限，尚无容量/性能运行结论。

Prepared/Committed 或历史快照引用的共享 group 与其数据成员均受回收保护。快照历史仍永久保留，没有新增 GC。服务与客户端需同步升级；不支持把新分层数据库交给不理解它的旧 Catalog/回收器。

初次交付只有编译和静态检查；后续已合入并完成组合验收，证据见上节的集成记录。
