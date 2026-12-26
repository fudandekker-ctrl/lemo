# 旧格式 Catalog 持久化接口

<a id="catalog-持久化核心"></a>

本页维护外部表访问及文件发布仍使用的 `CatalogStore` 接口与持久回执。旧自有内表格式已退出，Catalog 中保留的通用存储/RPC 接口不代表该格式仍可创建、查询或恢复。标准 Iceberg 内表使用[元信息服务](../metadata-service.md)。

## 当前接口

`modules/catalog/metastore/include/lemo/catalog/catalog.hpp` 与 `modules/catalog/metastore/src/catalog.cpp` 提供独立服务的持久化后端 `CatalogStore`，现已接入[独立 gRPC 服务与 C++ 客户端](#独立服务与客户端)，SQL CLI 已通过扫描适配器接入，参见[扫描适配](../scan-planning.md)。[catalog-serve](../../../modules/application/src/main.cpp) 将数据库参数转为绝对路径后交给 [CatalogStore](../../../modules/catalog/metastore/src/catalog.cpp)。直接构造 Store 时必须传入绝对路径，父目录由调用者创建；SQLite 数据库置于本地磁盘，持久表数据仍放第三方存储。

- `commit(request)`：`expected_revision=0` 创建表；后续提交必须匹配当前表身份和修订号。返回新版本快照。
- `load(name)`：在一个读事务内取得当前元信息 URI 和对应 Schema。
- `load(name, revision)`：取得历史版本；后续指针更新不会更改返回内容。
- `committed(request_id)`：恢复提交结果。成功请求的精确重试返回原版本，即使当前表已经前进；同一请求 ID 的不同内容明确冲突。

请求携带稳定 `table_id`、表名、请求 ID、预期修订号、不可变元信息 URI 和 Schema。表名与 ID 分别唯一。修订号是 Catalog 自己的单调序列，**不是 Iceberg snapshot ID**。SQL 名称规则暂由未来服务适配层检查；存储层使用参数绑定，允许引号等字符。

## 原子性与并发

SQLite 写事务使用 `BEGIN IMMEDIATE`，在同一事务内检查当前版本，保存历史 Schema/元信息位置、更新当前指针并记录成功请求。失败自动回滚。两个基于同一版本的提交只能有一个成功，另一个报 `CatalogConflict`；数据库繁忙或 I/O 错误属于存储错误。等待写锁最多 5 秒。WAL 与同步 FULL 用于本地持久化；未验证断电恢复或分布式高可用。

表格式层负责生成、验证并持久化不可变元信息对象，Catalog 负责发布指针。这个边界遵循 [Iceberg 规范](https://iceberg.apache.org/spec/) 的元信息原子替换模型；事务实现参照 [SQLite 事务说明](https://www.sqlite.org/lang_transaction.html)。当前 Catalog 不解析 Iceberg JSON/manifest，不检查 URI 对象是否存在，也不验证 Schema 演进兼容性。服务上线前必须由表格式层完成这些校验；不能把当前接口称为完整 Iceberg Catalog。

## 验证与后续

构建通过 CMake 的 `find_package(SQLite3)` 查找 SQLite 开发库。测试选择和运行入口见[测试运行器](../../testing/runner.md)。

`catalog` 测试覆盖创建、稳定身份、Schema 历史、固定版本读取、提交幂等、旧请求重试、错误请求 ID 复用、两个线程独立连接竞争、冲突无记录，以及全新子进程重新打开并提交。该入口未注入故障；新增 `catalog_store_contract` 直接 UT 在独立 SQLite 夹具中注入提交回执和引用组成员语句失败，验证事务回滚及后续恢复，并补请求恢复读取、rebase 和引用索引拒绝边界。完整范围与验证状态见[CatalogStore 直接 UT](../../testing/README.md#catalogstore-直接-ut)。未验证断电或事务中途进程崩溃。

旧 Catalog 读取适配及固定版本的扫描规划见[扫描计划](../scan-planning.md)。标准 Iceberg 内表的能力由[受管内表设计](../../design/managed-tables.md)维护。

## 独立服务与客户端

```sh
mkdir -p runs/catalog
./build/lemo catalog-serve 127.0.0.1:9200 "$PWD/runs/catalog/catalog.sqlite" "$PWD/runs/catalog/server"
```

端口 0 自动分配；实际地址写入 SESSION_DIRECTORY/endpoint。数据库文件在会话目录之外，可用相同数据库和新的会话目录重启。当前用进程信号停止服务，不提供远程关闭命令。

`CatalogClient(Endpoint)` 使用生成的 `Catalog` gRPC 方法，输入输出与 CatalogStore 一致；`CatalogRpcService` 注册这些方法并委托既有 Store。请求/响应包含类型化提交、快照、Schema、文件和引用组，没有角色命令号或文本消息头。普通控制池有界，消息上限 8 MiB。Load 的 revision 缺失表示当前版本，显式历史版本必须为正数。完整方法和字段定义以 构建组装的 `transport.proto` 为准。

应用冲突保持 CatalogConflict 类型；传输超时/断连作为 NetworkError 传播，不据此断言提交失败。调用者应保留请求 ID，通过 committed 查询或原样重试恢复结果。当前不提供自动无限重试。

这是可信网络内部协议，不是 Iceberg REST Catalog，也未提供认证/TLS。当前服务接受元信息指针提交，仍要求未来 TableFormat 层验证对象与 Schema；尚不能发布为面向不可信客户端的通用写入接口。

`catalog_service` 测试通过公开 CLI 启动独立进程，验证远程创建、幂等、冲突类型、固定旧版本、畸形消息拒绝，并在已完成提交后 SIGKILL/重启，检查提交记录与旧请求重放。该测试不覆盖事务中途崩溃或丢失提交响应。固定制品的网络与目录验证范围见[工作项索引](../../work-items/README.md)。

## Durable write intent

The C++ store and client expose `begin_write(CatalogCommit)`,
`write_state(request_id)` and `abort_write(request_id)`, backed by the typed
`Catalog.BeginWrite`, `WriteState` and `AbortWrite` methods. `CatalogState` carries
Prepared, Committed or Aborted; an absent state represents an unknown lookup.

Begin binds the request ID to the exact table identity, name, expected revision,
metadata URI and Schema before file creation. It does not advance the table pointer.
An identical replay returns the durable state; a changed payload conflicts. Repeating
begin on an aborted request returns Aborted and never revives it. Prepared requests
still undergo the ordinary revision CAS at commit, so a concurrent writer can make
them stale.

Commit atomically updates the table pointer, immutable snapshot, commit record and
intent state in one SQLite transaction. Abort uses the same BEGIN IMMEDIATE boundary.
If commit won, abort returns Committed; if abort won, a delayed commit of that request
ID conflicts. Unknown abort is an error, not cleanup authorization. Historical commits
without intents remain supported; lookup/begin/abort report Committed for an exact
historical request. Legacy direct commit remains available for table registration.

Intent states survive service restart. A transport failure still leaves the outcome
unknown: query write_state/committed again or replay exactly. Never infer Aborted from
an absent commit lookup. File reservations are described below. This layer does not enforce physical file
immutability, validate all Iceberg references, or delete files. Its abort fence alone
is insufficient authorization to remove arbitrary objects or objects another write
may reference.


## File reservation journal

`reserve_files(request_id, uris)` and `owned_files(request_id)` are available on the
store and independent service (`reserve-files` / `owned-files`). Register objects
before creation. A URI has one owner across all intents, including aborted ones;
there is no automatic reuse. The whole batch commits atomically or rolls back.
Existing reservations replay idempotently; a terminated intent cannot add new URIs.
Lookup returns canonical keys sorted by URI. Ownership survives service restart.

Accepted keys are exact S3 object URIs or normalized absolute local file paths;
`file:///absolute/path` maps to the same key as `/absolute/path`. Relative paths and
non-normalized local paths are rejected. This does not resolve symbolic links or
filesystem case aliases; it is a catalog URI namespace, not proof of physical
ownership. Each intent is limited to 10,000 objects and 1 MiB of total UTF-8 URI bytes
so lookup fits the bounded RPC protocol.

Reservations cannot claim an already published metadata URI. A metadata commit,
including the legacy API, cannot publish an object reserved by another request.
Legacy commits without reservations remain supported for registering existing tables;
this journal does not yet require or verify a complete data/manifest reference set.
It also does not prove that a reserved object was newly created by its owner. Exclusive
file creation, creation receipts and reference validation must precede safe orphan
cleanup. No delete operation is provided by this API.

## Publication acknowledgements

`record_published_file(request_id, PublishedFile{uri, bytes, sha256})` records a trusted
writer's acknowledgement after publication; `published_files(request_id)` lists
canonical URIs, sizes and SHA-256 values in URI order. The typed RPCs are
`RecordPublishedFile` and `PublishedFiles`; size-only acknowledgements are not accepted. Records persist in SQLite alongside
reservations, with the same transaction/sync discipline.

The URI must already belong to this request. Exact acknowledgement replay remains
valid after commit or abort; changing its size or digest conflicts. New acknowledgements
require Prepared state. Unknown writes and unowned URIs cannot acquire records.
The existing reservation limits bound response size. Legacy commit remains usable
without these records; this is not yet a mandatory complete-reference commit gate.

A reservation says an object may be created; an acknowledgement says its writer
reported publication. The Catalog does not inspect storage or compute checksums.
URI/size alone does not detect same-size replacement, prove exclusive creation,
validate references, or authorize deletion. No GC endpoint is added by this change.


SHA-256 is a lowercase 64-digit hexadecimal value. Fresh databases create the
digest column as NOT NULL without an empty default. Startup rejects a database
missing that column; it does not add columns, migrate records or delete old data.
Recording, reading and reclaim fencing validate the complete digest bytes and
reject empty or malformed values, including embedded NULs,
including replay after commit or abort. A valid digest cannot backfill an old
empty acknowledgement. Rejection preserves the original receipt and write state;
failed fencing rolls back every fence and the indexed-commit gate in that call.
CatalogClient also rejects incomplete publication/fence responses without retrying
a size-only operation; pure wire conversion remains representation-only.

The scope is the self-owned Catalog receipt format. The fixed iceberg-cpp
`62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` implementation was inspected:
[SqlCatalog::Make](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/catalog/sql/sql_catalog.cc),
Sqlpp23CatalogStore::Initialize and SingleConnectionSource::RunInTransaction, plus
[SqliteCatalogStoreTest](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/sql_catalog_test.cc)
initialization, legacy-null row and rollback tests. Its own record-type column
migration remains an upstream compatibility contract. Lemo retains failure rollback
but retires its separate receipt migration; no new Iceberg mechanism or dependency
is adopted. Upstream tests were not executed.

The local append writer streams each object through SHA-256 after publication and
compares it through exact acknowledgement replay before recovering a Prepared
commit. The Catalog stores the writer's declaration and does not independently
hash storage. Same-size changes are detected relative to an existing digest, but
this does not prove exclusive creation or absence of references. Missing
acknowledgements have no prior digest to compare, and committed-result replay does
not rescan table contents. Deletion requires the reclamation gate and permanent
object fences described below.

## Sealed reference sets

`seal_references(request_id, uris)` atomically registers one immutable, canonical
reference set for a Prepared write. `reference_index(request_id)` returns nullopt
for an unsealed known intent or its sorted roots and immutable group descriptors;
unknown intents are errors. Sealing uses the `SealReferences` RPC.
Exact set replay, including reordered input, is accepted after termination;
changing a sealed set conflicts. Limits are 10,000 URIs and 1 MiB total URI bytes.

The set must include the commit's metadata URI, reserved by the same write.
Referenced objects owned by this write require checksum acknowledgements. Objects
owned by another write require that owner to be Committed; Prepared/Aborted owners
are rejected. Unowned external objects remain supported for legacy registrations.
Failed sealing leaves no partial set. Commit rechecks ownership/publication rules
inside the same transaction that advances the pointer. A later reservation cannot
claim an unowned object protected by a Prepared or Committed reference set.

These are declared references, not proof of a complete Iceberg traversal. The
Catalog cannot infer omitted data, manifests, history or metadata-log objects.
Local append now seals a conservative v2 reference traversal before committing;
legacy commits without sets remain accepted. Existing untracked snapshots must
never be treated as empty reference sets. There is still no delete authorization
or GC endpoint; complete traversal/backfill and deletion fencing remain required.

## Historical snapshot reference index

A sealed write's references are now copied into a `(table_id, revision)` index in
the same SQLite transaction that publishes its snapshot and commit record.
`snapshot_reference_index(table_id, revision)` distinguishes an existing untracked
snapshot (nullopt) from an indexed snapshot with roots and group descriptors;
missing snapshots are errors.

`backfill_references(table_id, revision, metadata_uri, uris)` fills an existing
snapshot's missing index. The metadata URI must match the immutable historical
record and be included in the set. The entire backfill is atomic, permits exact
replay and rejects changing an existing index. Objects owned by Prepared/Aborted
writes cannot enter historical sets. Once indexed, external objects are protected
against later reservation as another write's newly owned objects. Backfill does
not modify the table head, schema, snapshot metadata or commit history.

For supported local Iceberg tables, the CLI computes references with the same
collector used by append before sending the backfill:

```sh
./build/lemo catalog-backfill-references 127.0.0.1:9000 orders 1 /absolute/.deps/duckdb_extensions
```

Run against each required historical revision. This is a trusted-client complete
reference declaration, not server-side storage inspection. Global completeness
and deletion fencing are still required before GC; an untracked snapshot remains
unknown, never an empty set. Legacy submissions can still create untracked
snapshots, so backfilling once does not by itself establish a permanent GC gate.

## Reclamation gate and permanent object fences

`fence_orphan_files(request_id)` (RPC `fence-orphan-files`) requires an Aborted
intent and a reference index for **every** committed snapshot in this Catalog.
It returns only owned, checksum-acknowledged objects absent from historical
snapshot references and Prepared/Committed write references. Unacknowledged
objects remain excluded; an invalid stored acknowledgement rejects the entire
fencing transaction. It does not expire snapshots or delete
storage objects.

In one write transaction it enables the persistent `indexed_commits` gate and
records permanent URI/size/SHA-256 fences. Every subsequent new commit must have a
sealed reference set, including calls through the old commit API; exact historical
commit replay remains valid. No API disables this gate. This prevents a new
untracked commit from introducing unknown references after the completeness check.
Reservation, reference validation and backfill reject fenced URIs. There is no
URI reuse after fencing. Fence replay returns the same object identities and
survives service restart.

The gate is enabled even when the returned candidate list is empty. A legacy
commit racing its first activation either wins and blocks reclamation with an
unindexed snapshot, or loses to the mandatory-reference gate. SQLite serializes
both outcomes. This relies on trusted clients declaring complete references and
immutable storage; it is not a mechanism for validating arbitrary hostile table
metadata. A storage reclaimer must still stop concurrent producers, verify the
exact object digest, and safely handle interrupted deletion. The local append reclaimer now performs this step under its operation-directory lock; see the writing guide.

## 表数据布局观测

常驻 metadata Catalog 提供只读类型化 `Metadata.DescribeLayout(table, metadata_uri)`。URI 必须属于该表已有 revision；只读取该不可变表 metadata 的默认/历史 partition spec、字段 ID 与 transform（如 identity、day、bucket[N]）。不调用 PlanFiles、不读取 manifest 或 Parquet，不 acquire 引用、不修改表。

响应 `MetadataTableDescription` 包含固定 revision、snapshot、默认/历史 partition spec、字段 ID 与 transform。不为 Web 展示计算文件统计或清单汇总。展示分区变换不代表已支持分区表写入或查询；原有仅未分区 Iceberg v2 的执行拒绝边界不变。

## 完整请求放弃

`CatalogStore/CatalogClient::abort_write(const CatalogCommit&)` 与旧的仅 request ID 重载分开。类型化 `Catalog.AbortWriteRequest` 携带与 begin/commit 相同的完整载荷。

在一个 SQLite 写事务内校验已有 intent/成功回执的完整身份；若已提交，返回 Committed 而不撤销；若尚未登记 intent，直接持久化绑定该载荷的 Aborted 围栏；若 Prepared，则转 Aborted。同 ID 不同载荷返回 Conflict。这个接口处理内部表日志已持久化、但 begin 因版本过期或请求丢失而尚未登记的放弃，不要求恢复一个已经过期的 Prepared。旧仅 ID 的 abort 对未知身份继续拒绝。服务端不在此接口删除文件。

## Prepared candidate CAS（T03）

`write_request(request_id)` / `Catalog.WriteRequest` 返回当前绑定的完整 CatalogCommit，未知时响应不含 request。`rebase_write(previous,next)` / `Catalog.RebaseWrite` 接收两个结构化 CatalogCommit。

previous/next 必须保持 request ID、table ID、名称及完整 Schema，预期版本严格递增、metadata URI 不同。SQLite 同一写事务比较旧 payload 和 Prepared 状态，核对新基准存在且 Schema 匹配，切换参数并清除旧引用集合/封存标记；文件所有权及发布确认保留。若当前 payload 已等于 next，原样重放返回现有状态，不重复清除 seal。Committed/Aborted 不接受新的切换。新基准允许落后当前 head，实际提交继续严格 CAS。

该接口只提供参数切换，是否允许刷新和新快照内容由格式事务层验证；现有外部适配不调用它。原 `begin_write` 仍拒绝改变 payload。gRPC ABORTED 映射为 `CatalogRevisionConflict`（继承 CatalogConflict），仅表示 begin/commit 的 head CAS 不匹配；其他冲突保留 conflict。未知/网络/存储错误不能触发自动追加刷新。

验证当前制品须按[测试规则](../../testing/README.md)选择实际场景。

## 两层引用索引（T05）

新增不可变 `reference_groups` / `reference_group_members`，操作与快照使用 `write_reference_groups` / `snapshot_reference_groups` 关联；旧平铺表保留。Catalog 不解析 manifest，可信 transaction 负责对象内容及成员关系验证。

C++ Store/Client 接口及类型化 `Catalog` 方法：

| 接口 / 操作 | 请求 | 响应 |
|---|---|---|
| register_reference_group / RegisterReferenceGroup | request ID、group URI/bytes/SHA-256、成员数及 URI 列表 | registered-group |
| reference_group_registered / ReferenceGroupRegistered | table ID、group URI/bytes/SHA-256 | registered-group / absent；描述不匹配为 conflict |
| seal_reference_groups / SealReferenceGroups | request ID、直接根数及列表、group 数及 URI/bytes/SHA-256 列表 | sealed |
| reference_index / ReferenceIndex | request ID | reference-index，随后根数/列表、group 数/描述；未封存为 unsealed |
| snapshot_reference_index / SnapshotReferenceIndex | table ID、revision | 同上；未知快照报错 |

每个直接根集合、单组成员集合各最多 10000 项/1 MiB；直接根自动包含 group URI 并去重。组对象最大 8 MiB、SHA-256 必须合法。仅一层 group→leaf，不允许自引用、嵌套及将已有叶改作组。每操作所有权和单帧原限制保留。

原有 seal 仍绑定平铺集合。新版分层 seal 对已封存旧平铺事务，只接受完整闭包相同的恢复请求，并保留原行。查询仅使用 `reference_index` / `snapshot_reference_index`，不展开 group 成员；历史 backfill 仍按完整闭包比较并受 10000 项/1 MiB 上限保护，不能改写已有分层索引。commit、rebase、文件预留与回收围栏在现有 SQLite 事务中纳入 group 关联，回收不依赖调用方传入完整文件清单。

这是新版程序的旧数据/事务兼容，不提供旧二进制对新索引的理解；服务与客户端必须一起升级，不能在产生分层提交后直接降级旧 Catalog/回收器。旧阶段记录不作为当前制品运行证据。


旧平铺只读查询 `references` / `snapshot_references` 及其 `References` / `SnapshotReferences` RPC 已退役，`ReferencesResponse` 不再定义。调用原 `/lemo.wire.Catalog/References` 或 `/lemo.wire.Catalog/SnapshotReferences` 路径由 gRPC 返回 `UNIMPLEMENTED`，不执行 Catalog 查询或修改索引；不保留成功回退或自定义兼容 handler。测试 fixture 也不接受旧查询动词。此退役仅移除查询接口，不删除平铺数据库表、seal、历史回填、提交或 GC。

拒绝行为沿固定 gRPC 1.76.0（提交 `f5ffb68d8a2fd603dff16287e90a4ac571e1fec6`）`src/cpp/server/server_cc.cc` 的未注册方法处理；参考 `test/cpp/end2end/client_callback_end2end_test.cc::UnimplementedRpc` 的状态断言，以及 `generic_end2end_test.cc` 按完整方法路径调用的原生 GenericStub。项目在真实 Catalog 服务启动和重启后发送原方法的合法请求，核对 `UNIMPLEMENTED`；首次拒绝后另核对新索引、回执和表头保持原值。没有新增生产通用 RPC 信封或恢复机制，未运行上游测试。
