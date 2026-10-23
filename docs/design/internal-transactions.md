# 内部表 transaction

本页从[总体设计第 7 节](README.md#7-内部事务表与外部表访问)链接，是内部表事务的详细设计。内部表、外部事务表、外部非事务表分开；本页只规定内部表。当前实现入口和验证分别见[使用说明](../internal-tables.md)及[交付记录](../work-items/T01-internal-transactions.md)。

## 存储与事务模型

内部表的元信息、版本可见性和事务由 cspark 自己实现，不调用 iceberg-cpp。数据文件编码独立于事务层，首期只支持本地无分区 Parquet。内部格式不声明 Iceberg wire/on-disk 兼容，不把旧 Iceberg 表改名为内部表。已有外部 Iceberg/Hudi 和非事务文件入口保留。

借鉴固定 iceberg-cpp 参考版本 `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `transaction.cc`、`update/fast_append.cc`、`update/overwrite_files.cc`：不可变文件、基于固定版本构造快照、提交时验证基准、原子替换表头。当前独立实现这些机制，不复制其 manifest 编码，也不声称完整移植其冲突重试算法。追加重试另外参考固定 Apache Iceberg 1.10.0 [SnapshotProducer](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/SnapshotProducer.java) 的 refresh/apply、仅对 CommitFailedException 进行有限退避重试、CommitStateUnknownException 直接向上传播的机制。第一版使用完整文件集合，append 为旧集合加新集合，overwrite 仅保留新集合。文件数量上限 10000，元信息及日志各不超过 8 MiB；尚未实现分层 manifest 和增量规划。

一个 CatalogSnapshot 保存稳定 table ID、名称、revision、Schema 与不可变 metadata 路径。`CSPARK_INTERNAL_TABLE 1` 元信息保存相同身份、revision、operation ID、parent metadata、稳定字段 ID/类型/可空性，以及每个数据文件的 encoding、绝对路径、行数、字节数、SHA-256。内部 snapshot ID 首期等于本表 Catalog revision。后续数据格式扩展必须增加对应 Reader/Writer 和验证，不得只修改扩展名。

## 状态与提交点

| 状态/证据 | 含义 | 可做的操作 |
|---|---|---|
| operation.txt 已持久化，Catalog 尚无 intent | 逻辑请求已固定，尚未登记 | 按原日志登记并恢复 |
| Prepared，无完整引用集合 | 尚有文件未交接 | 原文件或已验证持久副本可继续封存；不能发布可见版本 |
| Prepared，完整引用集合已 seal | 候选快照及文件持久化完成 | commit 或显式 abort |
| Committed + 不可变回执 | 表头、历史快照、回执、终态同事务持久化 | 返回原结果；禁止 abort/reclaim |
| Aborted | 永久禁止该身份提交 | 只回收获确认、拥有且可围栏的对象 |
| Unknown | 调用方不知道请求结果；不是另一持久状态 | 原身份查证/重放；不能推断失败或删除 |

复用既有 CatalogStore 的 SQLite `BEGIN IMMEDIATE`：核对预期 table ID/revision、写入候选 snapshot 和字段、更新当前表头、保存操作回执、将 intent 置 Committed、写入历史引用索引，在同一事务中提交。没有第二个可写表头。RPC/COMMIT 异常保留 Unknown；同参数重放返回原回执，后续表头变化不影响旧结果。

overwrite 和 create 继续严格 OCC。append 只对 Catalog 明确返回的 head CAS 冲突（`CatalogRevisionConflict`）自动刷新：校验最新表身份、完整 Schema 和内部格式，将最新文件集合加上本操作原来选定的文件，再以新 revision 原子提交。不重跑 SELECT，不改变 operation/query/Task/Attempt 或数据文件。即使 SELECT 读取目标表，也仍读取原固定快照；本机制不是可串行化事务。append 可以排在已提交 overwrite 后，仅保留 overwrite 的最新集合再追加自己的文件；旧基准文件不会复活。overwrite 在 append 之后仍因旧基准冲突，绝不自动 rebase。

原始 operation.txt 永远不变。每轮 `retry-N.txt` 保存完整候选，先持久化，再以 `rebase_write(previous,next)` 原子切换 Prepared intent 的完整参数并清除旧引用 seal；数据所有权及发布确认保留。发布使用独立 `snapshot-retry-N.txt`，不会覆盖旧 metadata。Catalog 中当前 payload 是候选轮次的权威；`write_request` 与本地日志匹配后恢复，最多存在一个尚未应用的后继轮次。重放切换响应丢失的同一 previous/next 幂等；旧候选提交被 payload 校验围栏。

每次 seal/commit 最多进行 8 次自动刷新；commit 使用 10ms 起、320ms 封顶的指数退避。一个 operation 最多持久化 64 个刷新轮次，耗尽后保留 Prepared，返回冲突供人工确认/放弃。prepare 对尚未登记就已过期的 append 基准也允许一轮刷新。所有候选仍受完整文件集合/引用/元信息大小上限约束；超过上限明确失败，不无限重试。

任何网络、存储错误或提交结果未知都不触发换轮、自动放弃或删除；重新使用原 operation 查询/重放，先确认回执和当前 payload，再继续。仅 head CAS 冲突可刷新，Schema、身份、引用、数据校验及其他冲突不能借刷新绕过。status/abort/reclaim 只解析当前候选，不应用未完成的后继切换。已终止请求不能因后继日志复活。

## 请求、文件与恢复

`InternalWrite` 绑定 operation ID、query ID、模式、完整固定基准、Schema、每个选定 Task/Attempt 的路径、行数和指纹。首期一个终端 Stage、每 Task 一个 Parquet 文件，包含零行文件；同 Task 多个 Attempt、重复路径或其他 Query 明确拒绝。创建空表没有 Task 输出。计算层对终端完整性的判断归 master；事务层验证收到的集合且禁止重放时更改集合。

warehouse 的 `operations/OPERATION/` 保存不可变 operation.txt、snapshot.txt、追加重试的 retry-N.txt/snapshot-retry-N.txt 以及 data-N.parquet。operation.txt 在 Catalog begin 前完成同步和无覆盖发布；相同操作身份参数不同立即拒绝。数据复制前登记路径所有权，复制后核对 SHA-256、footer 行数、字段名称/类型，并验证必填列无 NULL，再登记发布回执。字段身份由固定 Schema 管理；首期没有 Schema 演进，Parquet 按固定列名/顺序读取，不要求文件携带 Iceberg field ID。

所有必要文件持久化后，封存候选快照及完整引用。仅封存不改变读者可见性。恢复可以复用已发布的持久数据副本，不要求原 Worker/master 输出存在；缺少持久副本及原输入时拒绝，不重跑计算。进程间对单操作使用文件锁，配合同一 Catalog 的原子状态转换串行化重放、提交、放弃和回收。目录必须是可信稳定的本地目录；单一 warehouse/Catalog 绑定由部署维持，不支持不同 Catalog 实例共享可写 warehouse。

`internal-sql` 在计算完成并取得完整选定输出后 prepare。计算前/交接日志形成前崩溃属于计算任务恢复边界，不能通过事务 resume 恢复；计算完成后如持久文件未全部复制且来源丢失，必须显式放弃。

## 读取与回收

先从 Catalog 固定一个 revision，校验自有元信息中的 table ID、名称、revision 和 Schema，再交给计算层精确文件集合与 SourceSnapshot。历史快照永久保留；overwrite 不删除旧文件，故固定读者不需要额外租约才能保住本期拥有的历史文件。外部人为修改/删除 warehouse 不在保证范围。

不做已提交快照过期、数据 GC 或全仓库 orphan 扫描。显式 reclaim 只接受已确认 Aborted 的操作，使用 Catalog 既有引用索引和永久围栏，再核对操作目录、文件大小及 SHA-256 后删除获确认的文件。日志、锁、未确认预留及 staging 保留。已提交、未知或被历史快照引用的对象不能删除。数据不立即自动回收是有意的保守边界，不声明空间自动收敛。

## 当前边界

本期只做本地、单表、单次写入、append/全表 overwrite；PG 的受限自动提交 INSERT SELECT 接入见 T02；不包括跨表或多语句事务、全局一致快照、分区演进、Schema DDL、行级更新/删除、S3/HDFS 写入、HA 或物理多机。CLI 使用现有编译与分布式计算入口，不从 SQL 字符串中另建事务语义。扩展入口、数据格式和隔离级别须分别验收。
