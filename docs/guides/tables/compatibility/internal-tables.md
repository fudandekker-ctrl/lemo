# 旧自有格式内部表兼容操作

<a id="内部表"></a>
本页仅维护 `LEMO_INTERNAL_TABLE` 的兼容操作。新内部表使用[标准 Iceberg 指南](../internal.md)；已有表不自动转换，新旧路径不能对同一表双写，显式迁移需要独立方案与验证，不能通过重命名文件或直接替换表头迁移。

## 通过常驻 master 使用

内部表仍由 lemo 的 Catalog/事务实现管理；不要将内部快照交给 Iceberg Reader。建表和操作状态是管理接口，业务 SQL 必须经 PG frontend 提交到常驻 master。

在独立终端启动 Catalog 服务，并保持运行。

```sh
./build/test-runner/lemo catalog-serve 127.0.0.1:9100 /absolute/catalog.sqlite /absolute/catalog-session
```

Schema 文件沿用元信息字段编码；例如两个可空 BIGINT：

```text
2
11 "user_id" 0 0 0 1
29 "amount" 0 0 0 1
```

保存 Schema 文件后，在另一个终端创建表。Master、Worker 和 PG 的启动步骤见[下文](#常驻-pg-的内部表读写)。

```sh
./build/test-runner/lemo internal-create 127.0.0.1:9100 /absolute/warehouse orders create-orders /absolute/schema.txt
```

绑定后通过 PG 执行 SELECT 或受支持的 INSERT SELECT。输入 NativeQuery 与固定 SourceBinding 目标分开；Catalog/事务仍裁决实际提交，PG 本地事务不取得表头权威。读取在一次执行内固定 Schema/快照，Schema 不匹配需重新准备，不静默改绑 latest。

旧 internal-sql 的 --write/--revision/--input 参数不属于当前 SQL 接口；不能由旧 CLI 覆盖写示例推断 PG 已提供相同语法。新表空快照为 revision 1；当前不声明 Schema 演进支持。

## 确认、恢复与放弃

以下命令连接 Catalog 服务。使用原 warehouse 路径与操作 ID，先查状态，再按该操作的状态选择恢复或放弃；仅在确认放弃后回收。

```sh
./build/test-runner/lemo internal-status 127.0.0.1:9100 /absolute/warehouse append-001
./build/test-runner/lemo internal-resume 127.0.0.1:9100 /absolute/warehouse append-001
./build/test-runner/lemo internal-abort 127.0.0.1:9100 /absolute/warehouse failed-001
./build/test-runner/lemo internal-reclaim 127.0.0.1:9100 /absolute/warehouse failed-001
```

resume 使用 warehouse 中原操作日志，不重跑 SQL；数据交接完成后可以不保留计算 job。传输错误只表示结果未知，必须原身份确认；不要再次运行原 SQL 创建另一笔写入。这些命令都需要读取 warehouse 中的原操作日志。日志尚未形成时，命令会报错，需要先核对原查询状态。`internal-status` 在原日志可读时查询 Catalog，并按已有请求身份复核，返回 `absent`、`prepared`、`committed` 或 `aborted`。`absent` 表示此次查询时 Catalog 中尚无该操作记录。此时仍需按原日志恢复，或用原请求执行 abort 建立永久围栏。

abort 不能撤销已提交操作。reclaim 只删除已放弃操作拥有、已确认且可围栏的文件，日志与未确认对象保留。所有已提交历史快照和数据保留，不做自动 GC。内部存储仅支持本地无分区 Parquet，不包括跨表、多语句事务或远程内部存储。

使用混有旧未索引历史版本的 Catalog 时，既有保守回收围栏可能拒绝 reclaim；不绕过它删除对象。内部存储的 DECIMAL/DATE 精度及空值能力不扩展 SQL 前端的表达式支持范围。

## 常驻 PG 的内部表读写

在另一个终端启动 master，注册已创建的内部表和实际存在的 Parquet 输入。将 `YOUR_PG_ROLE` 替换为部署 PG 时使用的用户。

```sh
./build/test-runner/lemo master 127.0.0.1:9300 /absolute/master \
  --master-legacy-catalog-endpoint 127.0.0.1:9100 \
  --master-internal-warehouse-directory /absolute/warehouse \
  --master-internal-table orders=orders --master-shared-table input=/absolute/input.parquet \
  --master-frontend-role YOUR_PG_ROLE
```

在独立终端启动 Worker。

```sh
./build/test-runner/lemo worker 127.0.0.1:9300 127.0.0.1:9200 /absolute/worker
```

待 Worker 注册后，按[常驻 PG 部署](../../deployment/frontend.md#一次部署常驻运行)初始化并启动 frontend，使用 master 地址 `127.0.0.1:9300`。下列绑定命令使用部署时准备的密码文件，也可按 PG 指南配置 `PGPASSFILE`。

```sh
./build/test-runner/lemo frontend pg bind /absolute/frontend \
  --frontend-pg-binding-schema business --frontend-pg-binding-relation orders \
  --frontend-pg-binding-source orders --frontend-pg-password-file /secure/pg-password
./build/test-runner/lemo frontend pg bind /absolute/frontend \
  --frontend-pg-binding-schema business --frontend-pg-binding-relation input \
  --frontend-pg-binding-source input --frontend-pg-password-file /secure/pg-password
```

然后通过正常 PG 连接执行，不设置 LEMO_PRIVATE_PG_DEBUG：

```sql
SELECT user_id, amount FROM business.orders;
INSERT INTO business.orders SELECT user_id, amount FROM business.input;
PREPARE load_filtered(bigint) AS
    INSERT INTO business.orders SELECT user_id, amount FROM business.input WHERE user_id > $1;
EXECUTE load_filtered(100);
SHOW lemo.session_last_write_operation;
```

PG INSERT 目前只支持按目标列顺序提供所有列的 SELECT 输入，类型必须精确匹配；已有单表或双来源单键 inner Join、过滤及支持的聚合可作为输入，也可以读取目标自身的固定快照。非事务文件与受支持的外部来源可以作为输入，但目标必须是注册的内部表。数据格式仍只支持本地无分区 Parquet。

写入必须是 writable autocommit、READ COMMITTED；BEGIN、BEGIN READ ONLY 及同一 Simple Query 多语句批次内的写入明确拒绝。INSERT VALUES、RETURNING、ON CONFLICT、部分列/重排/隐式类型转换、目标 trigger/rule/check constraint、UPDATE/DELETE、SQL overwrite/DDL、跨表/多语句事务未实现。SQL 前端原有类型及表达式边界仍生效。

Parse/Bind/Describe 和普通 EXPLAIN 不提交写入，EXPLAIN ANALYZE INSERT 拒绝。同一 Portal 的重复 Execute 只确认原结果；重新 EXECUTE 一条 PREPARE 则是新的逻辑写入。只有原子提交回执确认后返回 `INSERT 0 N`，N 是实际写入行数，包含零行写入。PG 显式复核目标 INSERT 与输入 SELECT 权限，目标无需额外 SELECT 权限；master 校验可信 frontend 角色和内部目标注册。

## 写入中断和结果确认

`SHOW lemo.session_last_write_operation` 返回当前 backend 最近一次发起的内部写入 ID；它在 PG 语句报错后保留。提交/结果响应丢失按同一身份重试，不能再次运行 SQL 并假设是同一笔操作。

写入中断、断线或未能确认结果时保守报告 SQLSTATE 08007（结果未知），错误包含可用的操作 ID；并发版本冲突为 40001。取消在 master 进入 publication 之前可以阻止提交；进入该阶段后，取消/租约/正常停机不声称回滚，先完成原操作确认。后台 PG backend SIGKILL 也不能撤销已生效的内部提交。

用原操作 ID 连接实际 Catalog（而非 master）和同一 warehouse，先执行 internal-status；未登记自动放弃的 Prepared 才按原合同 internal-resume。存在 abandon.txt 时由后台收尾，确认 Aborted 后原身份永久不能续作，不与后台竞争恢复；已提交回执与当前表头是否继续前进无关。若计算尚未交接，可能还没有 operation.txt；日志/状态缺失不能单独证明没有在途请求，应先确认 master 查询已终止并围栏，再决定是否重新计算。backend 死亡会丢失该 backend 的 GUC，可从保留的 master 观测/事务日志和 Catalog 回执核对身份。不支持跨连接自动恢复或 master HA。

PG core 补丁允许非 RETURNING INSERT 经过外部 Portal 分派，仍禁止业务 Executor/CustomScan。依赖准备及升级统一使用 `python3 scripts/prepare_dev.py`；PG 路径从构建回执读取，部署使用新的 frontend 目录并保留旧安装，见[升级隔离](../../deployment/frontend.md#升级与部署隔离)。不要直接运行 bootstrap 或手工指定旧 libpq 路径。

<a id="并发-appendt03"></a>
## 并发 append 与版本冲突

append 在明确的版本冲突后自动刷新最新表头，复用同一 operation 和已经选定的 Parquet 文件，再提交新候选；不重算查询。两个从相同版本开始的追加可以依次提交。查询输入仍是原固定快照，包括读取自身再追加的语句。

overwrite 保持严格基准检查。overwrite 先提交时，后来的 append 可以在 overwrite 的结果上追加；append 先提交时，旧基准 overwrite 返回冲突。Schema/表身份变更、数据或引用校验错误均不自动重试。

每次 seal/commit 最多 8 次刷新，commit 退避 10–320ms；单 operation 累计最多 64 轮。耗尽返回冲突（PG 为 40001）。生产 INSERT 使用提交前封存入口：原请求日志已匹配并持久化后的 prepare/seal 失败会登记持久放弃请求，事务后台确认 Aborted 后异步回收，失败保留请求并周期重试、重启接续；该操作可能已永久不能 resume，先按原 operation 查证状态。进入 commit 后的网络/存储错误仍保持结果未知，不自动放弃、换身份或删除；必须查证原回执，不能重新运行 SQL 代替原操作确认。手工 prepare/seal/commit 接口保持原有显式恢复或放弃方式，后台不扫描放弃未标记的 Prepared。详细边界见[失败收尾](../../../design/compatibility/internal-tables.md#write-preseal-ownership)。

操作目录增加不可变 retry-N.txt 与 snapshot-retry-N.txt。日志保留，只有确认 Aborted 且满足原回收围栏的已确认 metadata/数据才能回收。测试选择见[测试规则](../../../testing/README.md)，当前制品是否通过须读取该次报告，不沿用历史通过数。

<a id="manifest-快照t04"></a>
## 快照与 Manifest

新操作写入 v2 快照：快照内嵌 manifest 索引，文件描述放入不可变 manifest-N.txt，每片最多 512 个新增 Parquet 文件。append 和追加重试复用旧 manifest；overwrite 只引用新清单。读取时核对 manifest 指纹、表身份、统计摘要和文件唯一性，缺失或损坏明确报错。

快照保存完整 manifest 索引，不重复保存全量文件描述。每个 manifest 的成员清单登记为 Catalog 不可变引用组，快照只保存直接根和组关联。正常 append/rebase 复用旧组，仅为新增文件登记新成员；旧 manifest 首次接入分层索引时需要一次完整校验。

<a id="catalog-分层引用复用t05"></a>
## 引用索引与规模限制

`reference_index` / `snapshot_reference_index` 返回直接根与 group 描述，不展开成员；旧平铺只读查询接口已退役。历史回填仍保留完整闭包比较及 10000 项/1 MiB 上限。分层快照不受旧平铺索引的全表 10000 数据引用上限约束，但直接根集合、单组成员、每操作所有权、8 MiB RPC 及格式本身仍各有上限；精确接口和限制见[Catalog 引用索引](../../../reference/compatibility/catalog.md#两层引用索引t05)。这些结构限制不构成容量或性能验收结论。

Prepared/Committed 或历史快照引用的共享 group 与其数据成员均受回收保护。回收依赖完整 Catalog 引用与原操作所有权，共享 manifest 不归新操作回收。历史快照永久保留，不做自动 GC；manifest 合并、分区裁剪、缓存及远程内部存储不在当前支持范围。

## 格式准入与恢复边界

- 仅支持 v2 内部快照与普通 manifest 引用。旧 v1 快照、`legacy-v1` 引用及包含 v1 候选的操作/重试日志明确拒绝，不自动迁移或删除已有文件；旧数据或旧操作不能继续读取、追加或恢复。
- `LEMO_INTERNAL_MANIFEST 1` 和 `LEMO_INTERNAL_WRITE 1` 仍是现行格式。格式号中的“1”不等于已退役的内部快照 v1，v2 候选仍按原身份确认及恢复。
- Catalog 平铺引用存储及已封存的平铺事务保留，这与内部快照 v1 是不同边界。恢复不静默改写旧 seal；分层 seal 对已封存平铺事务只接受完整闭包相同的恢复请求，旧 backfill 不能覆盖已有分层索引。
- Catalog 新增数据库表以增量方式创建，不要求迁移已有数据文件。旧二进制不能读取 v2 快照或理解新分层索引，服务、客户端及回收器须同步升级；产生新格式提交后，不能直接降级到旧 Catalog/回收器。

事务结果未知、放弃及回收仍遵守[确认与恢复](#确认恢复与放弃)和[写入中断](#写入中断和结果确认)的原身份核对规则。格式准入与事务恢复不提供 master 重启后的查询接续，也不允许通过重跑 SQL 代替事务恢复。
