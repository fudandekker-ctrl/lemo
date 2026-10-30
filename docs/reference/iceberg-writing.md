# Iceberg 写入与恢复 API 参考

本文维护不可覆盖文件发布、格式元数据构建及旧 Catalog 操作的恢复/回收合同。旧 S3/Iceberg 计算与提交原型已经退出，新的业务写入由[内部表入口](../guides/tables/internal.md)提交；独立 iceberg-cpp 服务见[Iceberg 指南](../guides/tables/iceberg.md)。本文保留的恢复接口不能创建或重新执行历史 SQL 写入。

支持范围以各 API 的固定前提为准，不能把历史局部“尚未完成”解释为整个项目现状。早期实现选择、阶段结果和原始命令见[历史快照](../history/iceberg-writing-snapshot-2026-10-27.md)。

## 中断、冲突与清理约束

CatalogStore 与独立服务现已提供持久写入意图、中止状态和提交/中止事务互斥，见 [Catalog 契约](catalog.md)。已接通原子文件 URI 归属登记、SHA-256 发布凭据、引用封存及回收引用校验。**查询不到提交记录不等于可以删除文件**：网络中的迟到提交可能仍在执行。

确认提交成功后保留所有已提交文件。确认并封锁中止后，只清理该写入明确拥有且未被提交引用的对象；不能按共享目录或任意超时删除。结果不确定时保留文件并恢复查询状态。历史快照过期回收是另一项工作，不能与孤儿文件清理混为一谈。

对应操作的验收覆盖读者快照隔离、CAS、响应丢失、中止竞态及相关存储故障，实际结果分别查历史记录。overwrite 替换快照中的文件集合，不原地修改旧数据。不默认支持多表事务、行级更新、分区覆盖或完整 Iceberg REST API。

## 本地不可覆盖发布

`publish_local_file(source, destination)`（`include/cspark/storage/immutable_file.hpp`）接受已关闭、内容稳定的本地源文件，以及规范化绝对目标路径。调用者须先在Catalog登记目标URI。实现将内容复制到目标目录内独占创建的临时文件，设为只读并fsync，然后以linkat原子发布；任何既存目标（普通文件、目录、符号链接）均返回冲突，不覆盖。复制而非直接链接源文件，避免后续源文件修改影响已发布对象。成功返回路径和字节数。

发布后清理临时名字或同步目录失败时抛出`PublicationUncertain`，目标可能已经可见，调用者必须保留并核对。重复调用不会把EEXIST解释为成功；后续恢复需持久凭据和内容验证。普通异常会清理本次临时名字；进程崩溃可能留下`.cspark-publish-*`，不能仅按前缀删除共享目录中的文件。

当前只实现POSIX本地文件，要求父目录可信且稳定，不处理目录重命名、祖先符号链接/大小写别名或恶意并发修改源文件。只读权限是防误写约束，文件所有者仍可修改权限。fsync路径有实现，尚无断电持久性测试；返回值不是持久GC授权凭据。此底层接口现已被表级 append/overwrite 和孤儿回收流程复用；S3 条件发布使用独立接口，见后文。

## 已有表 append 元信息构建

`build_iceberg_append_metadata`接受固定版本的旧JSON和`IcebergAppendMetadata`，返回新JSON，不执行文件写入或Catalog提交。支持v2、单一Schema和单一无分区spec；明确拒绝不匹配的UUID、过期head/sequence、复用snapshot ID、时间倒退、重复JSON键、分区或Schema演进。序列号增加1，parent指向原head，新增snapshot、snapshot-log和metadata-log条目，并更新main。空表以expected_snapshot_id=0表示，首个snapshot省略parent。

变换保留旧快照、表属性、Schema/spec、其他refs以及main保留策略；未修改的扩展字段（含嵌套null）保留。只合并需要更新的字段，JSON解析/编码复用DuckDB，未引入手写JSON parser。输入和结果均限制8 MiB，历史数组有数量边界。此函数不是完整Iceberg验证器：调用者仍须通过扫描适配核对Schema、数据/delete文件和实际引用，并保证previous_metadata_uri对应固定的旧Catalog revision。

## 数据文件与新增 manifest

`write_iceberg_parquet`接收引擎生成的SELECT片段、精确Schema及私有暂存/目标路径。先绑定核对列名、顺序、类型，再执行一次COPY，写入指定Parquet field ID；从暂存文件统计行数、检查required列无NULL并核对field ID后，调用不可覆盖发布接口。不会为了适配Schema自动转换列类型。支持BIGINT、DECIMAL(precision,scale)、BOOLEAN、VARCHAR及空结果；返回路径、行数、字节数供manifest使用。SELECT参数属于内部计划接口，不能直接充当外部SQL安全边界。

`write_iceberg_data_manifest`编码同一Schema和无分区spec下的一组新增Parquet描述，返回manifest list所需的汇总描述。它拒绝重复路径、负计数和行数累计溢出；新增文件序列号留null，由manifest list继承。Manifest中的表Schema JSON使用DuckDB编码，保留field ID、类型与required语义。调用者必须提供已验证的数据描述，此函数不会重新读取所有引用文件；暂存目录须私有且路径新建。失败时不发布最终对象，暂存残留由调用者管理，不作为共享目录GC依据。

## 历史操作恢复入口

`resume-write CATALOG WRITE_DIRECTORY EXTENSIONS` 只处理已有、已被 Catalog 确认的 `operation.txt`。日志绑定请求、表基线、Schema、snapshot/time 和原有文件或已发布对象集合；SELECT 文本仅作为历史身份，不执行。恢复核对固定基线、完整生成凭据和内容摘要，按原请求协调提交；已提交操作返回原版本。缺失日志、变化的文件或证据不足时保留现场并拒绝，不另起操作。

旧本地/S3 append、overwrite 和分布式 INSERT CLI，以及对应的便利提交 API 均已删除。恢复实现中的描述值为私有日志类型，不作为新的写入准入接口。

## 文件发布确认

本地append在operation、data、manifest、list、metadata发布后分别调用Catalog的`record_published_file`，持久记录URI、实际字节数及SHA-256。此记录与预留URI分开，发布前不确认；相同记录重放幂等，大小变化、非归属URI及终止后的新确认均拒绝。

完整metadata存在的Prepared重放路径在核对操作身份和拟提交快照后，可以补录丢失的确认再提交。测试代理已覆盖“metadata发布成功、最后一次确认请求未到达服务”：Catalog仅有4条确认，删去SELECT源文件并重启服务后恢复为5条，再提交且不重跑SELECT。确认记录和发布对象跨服务重启保留。

这些记录包含可信写入者计算的内容摘要，但不是独占创建的独立证明。本地v2引用遍历已接通；历史记录回填和删除封锁已接通；本地已确认且无引用的对象可通过下述reclaim-local回收。部分生成过程中的确认失败仍保留现场，不自动重跑。

## 流式内容身份校验

`fingerprint_local_file`以64 KiB缓冲流式计算SHA-256，避免将整个Parquet读入内存。拒绝符号链接和非普通文件，并检查读前/读后的大小、inode与修改时间等状态，检测计算期间的文件变化。macOS使用系统CommonCrypto；其他平台使用OpenSSL Crypto（需要开发包，此路径尚未在本机验证）。

新append确认写入摘要，Prepared恢复时重新计算并精确比对已有记录；同大小但内容变化会阻止提交。测试修改Parquet的创建工具标识，文件仍可由PyArrow读取且大小不变，但恢复因摘要冲突被拒绝，Catalog没有commit记录；恢复原字节后可继续提交。标准abc/空文件向量、跨缓冲区二进制文件、独立Python hashlib比对和旧数据库迁移也已验证。

摘要计算增加一次顺序文件读取，当前未做性能优化。它不能防御检查完成后的恶意修改，也不能验证从未记录摘要的历史内容；仍要求可信且稳定的存储目录。孤儿回收还需要完整引用登记和提交/删除之间的互斥，不据摘要单独授权删除。

## 本地引用遍历与封存

`collect_local_iceberg_references(metadata_uri, table_id, extensions)`从目标元信息开始，遍历所有snapshot的manifest list、每个manifest的全部data_file.file_path，以及statistics/partition-statistics对象，并递归读取metadata-log中的旧元信息。返回规范化、去重、排序的本地URI集合。包括所有历史快照和manifest条目，保守保留已删除条目的文件引用；不会仅收集当前可见数据。统计/数据文件作为引用叶子登记，不要求其仍存在，也不据此证明数据完整性。

元信息或Avro不可读取、非v2、UUID不符、重复JSON键、引用数组错误、缺失路径或refs指向不存在的snapshot时失败。限制1万唯一对象、1 MiB URI字节、10万条遍历边及64 MiB累计metadata JSON；重复历史对象只展开一次。当前只处理本地v2已知格式引用，不承诺识别非标准扩展字段里的外部对象或远程对象存储。

append在所有新文件摘要确认后收集并封存引用，再执行Catalog CAS；完整生成后的Prepared恢复也走同一路径。测试用独立PyIceberg遍历逐项比对正常追加及请求/响应/确认丢失恢复后的持久集合，并检查统计路径、缺失历史和错误引用拒绝。覆盖测试已核对 DELETED 数据文件条目的引用保留；尚不支持存放行级 delete files 的删除清单。

旧Catalog revision可能没有封存清单，现在可以通过catalog-backfill-references逐版本回填；新提交同步保存快照引用索引。新清单不能替代其他历史版本的完整性审计。现已接通全局完整性检查、永久封锁和本地受限删除，见下文。

## 本地未提交对象回收

```sh
./build/cspark reclaim-local 127.0.0.1:9000 append-001 /absolute/write-directory
```

此命令会中止对应写入，请仅用于确定要放弃的操作。它取得与append相同的目录锁，检查operation.txt的请求身份及已有摘要，调用Catalog.abort_write；若已Committed则拒绝。随后申请fence_orphan_files，只有所有历史revision已建引用索引时才可继续。首次成功申请还会持久开启“新提交必须封存引用”的Catalog门槛。

仅处理该目录内固定的data.parquet、manifest.avro、list.avro、table.metadata.json，且必须出现在Catalog持久封锁清单中。每个对象独立复核大小/SHA-256，拒绝符号链接、非普通文件和多硬链接inode，再unlink并fsync目录。操作日志、锁、staging以及未确认文件保留。输出区分本次删除、原已缺失和保留预留数量，不扫描并删除任意目录内容。

删除不是多文件原子事务。中断或校验失败可能留下部分对象；原命令可重试，已缺失对象仍同步目录并计为already_absent，永久封锁继续阻止复用。目录同步失败会报告需要重试。测试覆盖真实文件删除、锁占用、同大小损坏拒绝、软/硬链接拒绝、部分对象已缺失、重复回收、服务重启及已提交/历史快照保留；缺失文件场景模拟部分删除，尚无进程恰在unlink/fsync之间退出的精确故障注入。

安全边界是可信、稳定、本地目录和使用同一锁的协作进程；不保证抵御不遵守锁的外部恶意重命名/修改。Catalog索引来自可信完整引用声明，尚不提供跨Catalog的外部引用保护。该流程不清理历史快照、不清理未确认产物或staging，也不支持S3/HDFS删除。

## 历史 overwrite 与 S3 操作

已有 append/overwrite 操作仍按日志模式恢复，overwrite 保留历史快照与文件，不原地修改旧数据。S3 日志继续绑定 metadata prefix、对象身份与回执；恢复不重新上传源数据或运行计算，只按原有凭据协调已生成文件，或恢复已发布输入对应的元信息阶段。未知发布保留全部证据，不因源端超时认定对象不存在。

## S3 已确认孤儿对象回收

```sh
./build/cspark reclaim-s3 127.0.0.1:9000 append-s3-001 \
  /absolute/recovery-directory s3://my-bucket/writes/append-s3-001
```

此命令显式放弃该写入。它持有本地操作锁，验证日志请求身份、前缀和已确认摘要，先原子 abort，再取得 Catalog 的永久回收封锁。所有历史 revision 必须已有引用索引；Committed 写入拒绝，未确认对象和仍被引用的对象保留。仅处理固定前缀下 data.parquet、manifest.avro、list.avro、table.metadata.json；远端 operation.txt 和全部本地恢复副本保留。

每个待删对象先用 Catalog 已确认大小/SHA-256 核对本地副本，再完整 GET 逐字节比较。使用该次 GET 的 ETag 发送条件 DELETE；412 视为对象已变更并拒绝，绝不退化为无条件删除。HTTP/传输异常按删除结果不确定报告；原命令可重试，GET 404 计为 already_absent。文件集合不是原子删除，失败可能留下部分产物；永久封锁继续阻止复用 URI。

根据 [AWS 条件删除规范](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)，后端必须真正执行 If-Match。这里 ETag 是服务端条件令牌，不能替代内容摘要。首版拒绝 GET 返回版本 ID 的对象，避免把删除标记当作物理回收；部署需保持无版本桶配置和存储命名空间稳定。保留跨 Catalog 外部引用、恶意改写/ETag 碰撞及非合规 S3 后端的限制，不提供历史版本清理。

## 选中 Attempt 的文件交接

`NetworkCoordinator::execute_table(plan)` 沿公共输出用途校验，只接受计划声明的表输出，复用现有 Attempt 选择、摘要核验和依赖丢失修复；不因写表另建调度权威或强制 SQL Gather。当前仅使用 TableOutput 声明表用途，详见[执行计划](protocols/execution-plan.md)。

本地交接在 `table-output/selected.txt` 不可覆盖发布完整选中清单；旧远端发布计算入口已删除；历史文件仍按原 request/URI/回执核对。失败、取消或目录中存在部分文件都不表示交接完成，交接完成也不代表原生表提交。master 不创建普通中间输出镜像，不能沿旧镜像方案推断当前数据路径。

`read_table_outputs(directory, expected_schema)` 只读取 selected.txt 列出的记录，校验 Schema、Query/Stage、每逻辑 Task 唯一 Attempt、输出用途、规范路径及大小/SHA-256，不扫描目录猜测成功文件。它恢复可信目录中的交接集合，不证明提交授权；导入与事务提交仍由调用者按固定目标和所有权完成。

当前清单字段见[本地表交接清单](#本地表交接清单)；早期限制与故障反例保留在[历史交接说明](../history/iceberg-writing-snapshot-2026-10-27.md#选中-attempt-的文件交接)。

## 本地表交接清单

源码核对：2026-10-27，运行源码基线 `c01c4db`。当前 [finish_table](../../src/master/query/coordinator.cpp) 发布 `table-output/selected.txt`，对应 [read_table_outputs](../../src/protocol/task.cpp) 读取 `CSPARK_TABLE_OUTPUTS 2`。顺序如下（结构示意）：

```text
CSPARK_TABLE_OUTPUTS 2
query "原内部 query ID"
schema "describe_schema 生成的完整目标 Schema"
tasks N
task "规范任务名.manifest" DATA_BYTES "DATA_SHA256" MANIFEST_BYTES "MANIFEST_SHA256"
...其余选中任务...
```

每项引用独立 manifest，manifest 中只允许一个表输出文件；数据文件和 manifest 都有单独字节数与 SHA-256 绑定。写入先不可覆盖发布数据与 manifest，再最后发布 selected.txt；没有选中标记的部分目录不能被推断为成功集合。取消与最终标记发布共用终态围栏，发布结果未知保留现场核对。

读取者校验预期 Schema、相同 query/Stage、每 Task 唯一 Attempt、表输出用途、规范文件名与目录内绝对路径，再核对两份内容指纹。清单和单 manifest 各最多 8 MiB，总元信息最多 64 MiB、任务最多 10000；拒绝缺失标记、v1、重复项、尾随数据、路径越界、符号链接与内容变化。旧 v1 缺少 manifest 绑定，不能直接补版本号认领；保留原现场，后续动作按其生成制品与入口单独确认。

本清单表示本地执行交接，不代表 Catalog 事务已提交；历史远端已发布对象走后述恢复接口和原生回执，不用这份本地布局代替远端所有权核验。

## 原始 Parquet 导入接口

`import_iceberg_parquet(executor, schema, source, destination, expected_rows, expected_fingerprint)` 为选中 Worker 文件提供持久发布前的内容检查：验证大小/SHA-256、列名与类型顺序、Parquet 字段 ID、required 列无 NULL、实际计数等于选中记录。支持零行、非连续字段 ID 和 DECIMAL 精度，不执行原始 SELECT，不重新编码或合并数据。检查通过后使用不可覆盖发布，返回可供数据 manifest 使用的 IcebergDataFile；发布后再次核对摘要，异常时保留产物供核对，不能据异常认定没有文件。

调用方必须使用可信稳定目录，先预留目标对象，再登记持久回执并提交快照。expected_fingerprint 必须来自选中集合的可信绑定，不能由调用方随意重新计算替代原摘要。单文件接口本身不提供集合原子性，不上传 S3、不登记 Catalog；多文件的操作日志、完整生成恢复、回收对象集合仍需由提交器接通。

## 历史多文件与已发布对象日志

`CSPARK_APPEND_FILES` / `CSPARK_OVERWRITE_FILES` 日志保存完整有序的源路径、行数、字节与摘要；已完成生成的恢复只核对保留输出，不再导入源文件。`CSPARK_APPEND_PUBLISHED` / `CSPARK_OVERWRITE_PUBLISHED` 保存 URI、行数、字节和 SHA-256，恢复检查同一请求对原对象的归属、持久回执及真实 Parquet 内容。

原四个 S3 append/overwrite 提交 API、`NetworkCoordinator::execute_table_remote`、远端选中清单读取器及 Worker 新任务上传回调均已删除。新 SubmitTask 明确拒绝历史 `publication` 载荷。历史 `request.remote` 解码仅供回收使用；`reconcile-publication`、`release-publication` 及 previous-session 变体继续核对注册代、独占目录归属、Catalog 状态、回执和远端对象，不重新执行任务。

有效测试直接验证存储条件 PUT、摘要、未知结果、取消与回执协调；Worker 回收测试构造历史制品后调用同一生产生命周期接口。它们不维护旧 SQL 写入或提交入口。本轮只完成静态核对与测试代码迁移，未编译或执行测试。

## 未生成操作日志时显式放弃

`cspark reclaim-s3-request CATALOG REQUEST_ID` 仅依赖 Catalog 的持久写入状态、预留和回执，适用于 Worker 已上传、Coordinator 尚未生成 operation.txt 的失败。它显式将请求置为 Aborted，再取得无历史快照/在途写入引用的永久孤儿冻结清单，核验远端大小/SHA 并条件删除；需要完整的历史引用索引。未知请求、已提交请求和非 S3 预留拒绝处理。

此命令以整个请求为单位放弃，不要求目录或 prefix；若请求已拥有远端操作日志，该日志也可作为无引用的已确认对象被回收。旧 reclaim-s3 则保留日志。没有回执的对象即使实际存在也保留，不根据前缀扫描或猜测所有权；请求记录和预留不会删除，重启后重复回收返回 already_absent。失败后请求可能已 Aborted，不能恢复为可提交状态。在途上传、未确认对象及副本释放仍按原身份单独核对，见[恢复指南](../guides/recovery.md)。

历史操作经原生状态核对后，若仍需释放原 Worker 副本，可依据保留的历史任务身份与 request.remote 调用 `release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT`。仅适用于原 Worker 仍存活、查询已关闭且提交和远端内容核验通过的情况；该命令不会关闭查询。旧进程副本使用 release-previous-publication，要求重启前后均使用独占目录锁版本，详见网络协议说明。

### 查询失败与原生提交核对

查询重启续跑及 `commit-recovered-insert` CLI 已退役，不能从旧 job 目录、`insert.context` 或 selected 文件恢复查询执行权威。旧命令及其当时的约束只保留在[历史快照](../history/iceberg-writing-snapshot-2026-10-27.md#insert-recovery-context)。

表格式原生提交与查询生命周期分开：已有完整生成日志的写入仍按本页 `resume-write` 契约核对 Catalog 状态、已确认对象及原始请求；该入口不重建缺失 Task 输出，也不恢复旧查询。没有完整日志或提交结果未知时，保留证据并按对应写入状态核对，不能猜测已提交或自动重跑。查询失败处理见[指南](../guides/recovery.md)。

### Sealed generation recovery

Before publishing the final local metadata filename, writers now durably save
`metadata.candidate.json` and `generation.receipt`. The receipt binds the exact
journal, data, manifest, manifest-list and metadata bytes. If the final filename
is missing on replay, recovery verifies this complete set and publishes the
original candidate, without rerunning SELECT or regenerating Avro sync markers.
Changed or missing files are rejected before publishing the final name. Existing
completed writes remain replayable without the new receipt.

This covers the sealed-generation-to-final-publication window. Interruptions
before all files and the receipt are durable still retain their evidence and
require further recovery support. These two local recovery files are not S3 table
objects and remain available for diagnosis after publication.

### Published-input manifest-stage recovery

For writes using already published S3 Worker files, `manifest.receipt` seals the
original data manifest and its descriptor before its publication acknowledgement;
`list.receipt` similarly seals the manifest list. If generation stops there,
replay revalidates the original journal, pinned table, selected data and sealed
manifest bytes, then completes only the missing later metadata. Existing sealed
Avro files are reused byte-for-byte. Each continuation uses a fresh local staging
directory while preserving earlier evidence. Both append and overwrite use this
path, with overwrite descriptors recomputed from the original pinned snapshot.

This path does not rerun SELECT or replace an existing unsealed Avro file. A
missing sealed file, changed checksum or file left without its receipt is rejected.
Direct SELECT/local-file writes still require the final generation receipt or
complete metadata. For published inputs, a saved journal with no manifest/list/
metadata output and no corresponding Catalog publication can resume generation
from the original selected data. Any unsealed output or acknowledged metadata
without local evidence is retained and rejected. Earlier interruption before the
journal is published, and unsealed Avro publication windows, remain unsupported.

Published-input writers now persist `manifest.candidate.avro` and
`list.candidate.avro`, then their corresponding receipts, before publishing each
formal Avro filename. A receipt with a missing formal file therefore recovers
from its exact candidate. Changed candidates are rejected without creating the
formal file. Existing formal files remain authoritative when present. This
ordering covers the receipt-to-formal-name gap; candidates created before their
receipt use the guarded quarantine-and-retry procedure below.

### Intent-only published-input recovery

历史 `operation.intent` 保留原日志身份及元信息候选的重试依据。旧提交 API 已删除；只有 intent、没有被 Catalog 确认的 `operation.txt` 时，`resume-write` 拒绝重建日志，应保留证据并按已存在的 Catalog 请求状态核对或显式放弃。该限制不影响后述已有日志的私有候选恢复。

An unsealed private manifest/list candidate can now be retried when the original
`operation.intent` matches, its formal file and receipt are absent, and Catalog
has no acknowledgement for that stage or later metadata. Recovery first copies
the candidate into a unique `unsealed-metadata-*` directory, syncs that preserved
copy and its parent directory, then removes and syncs the active candidate name.
Only then does it generate a replacement from the pinned inputs. It never adopts
the unknown candidate, overwrites an acknowledged object, or regenerates sealed
Avro files. Formal files without receipts remain ambiguous and are rejected.
