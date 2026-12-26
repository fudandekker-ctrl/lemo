# 文件发布、完整性与回收接口

<a id="文件发布与-iceberg-历史引用-api-参考"></a>

本文维护仍在使用的共享文件发布、指纹核验、引用遍历和请求级回收合同。标准内表操作见[内部表指南](../guides/tables/internal.md)，原生事务与回收权威见[受管内表设计](../design/managed-tables.md)。接口复用不代表旧事务恢复路径适用于标准 Iceberg；退役接口的明确拒绝规则保留在下节。

## 旧 Iceberg 恢复接口退役

`resume-write`、`reclaim-local`、`reclaim-s3` 已退役，不论参数是否完整，均在解析 Catalog 地址、读取日志或发送存储请求前明确拒绝。对应 `transaction/append.hpp` 及 `resume_table_write`、`reclaim_local`、`reclaim_s3` C++ API 已删除，不提供兼容别名或自动转发到新 TM。

旧 `LEMO_APPEND` / `LEMO_OVERWRITE`、其 FILES/PUBLISHED 变体及 S3 包装日志不再授权本程序继续提交、生成 manifest/metadata 或按目录回收。旧日志、候选、回执、预留和数据不会因升级自动迁移或删除；保留它们供人工核对。提交结果未知不能推断为未提交，也不能据此重跑 SQL 或删除对象。此项不删除 Catalog 历史回执、引用索引、seal、发布确认、孤儿围栏和现行内部表事务。

## 本地不可覆盖发布

`publish_local_file(source, destination)`（`modules/storage/files/include/lemo/storage/immutable_file.hpp`）接受已关闭、内容稳定的本地源文件，以及规范化绝对目标路径。调用者须先在Catalog登记目标URI。实现将内容复制到目标目录内独占创建的临时文件，设为只读并fsync，然后以linkat原子发布；任何既存目标（普通文件、目录、符号链接）均返回冲突，不覆盖。复制而非直接链接源文件，避免后续源文件修改影响已发布对象。成功返回路径和字节数。

发布后清理临时名字或同步目录失败时抛出`PublicationUncertain`，目标可能已经可见，调用者必须保留并核对。重复调用不会把EEXIST解释为成功；后续恢复需持久凭据和内容验证。普通异常会清理本次临时名字；进程崩溃可能留下`.lemo-publish-*`，不能仅按前缀删除共享目录中的文件。

当前只实现POSIX本地文件，要求父目录可信且稳定，不处理目录重命名、祖先符号链接/大小写别名或恶意并发修改源文件。只读权限是防误写约束，文件所有者仍可修改权限。fsync路径有实现，尚无断电持久性测试；返回值不是持久GC授权凭据。此底层接口被现行内部表文件发布等调用方复用；S3 条件发布使用独立接口，见后文。


## 文件发布确认

共享接口由 `transaction/file_publication.hpp/.cpp` 维护。`publish_reserved_s3_file` 发布已预留的新对象并登记精确字节数/SHA-256；`reconcile_reserved_s3_file` 仅核对原发布 intent/receipt 与远端对象，不重新 PUT 或提交表。取消和未知发布保留源文件、预留及凭据。Catalog 的状态、归属、引用封存和永久孤儿围栏见[Catalog 契约](compatibility/catalog.md)，不由底层文件发布接口独立授权回收。

## 流式内容身份校验

`fingerprint_local_file` 使用有界缓冲计算 SHA-256，拒绝符号链接和非普通文件，并检查读前/读后的大小、inode 与修改时间等状态。摘要不能防御核验后的外部改写，也不能单独证明对象归属；调用方仍须持有可信、稳定的目录或不可变对象身份。现行接口由 storage 拥有，不随旧恢复链退役。

<a id="本地引用遍历与封存"></a>
## Iceberg 引用遍历与封存

`collect_iceberg_references(metadata_uri, table_id, extensions, io)`从目标元信息开始，遍历所有snapshot的manifest list、每个manifest的全部data_file.file_path，以及statistics/partition-statistics对象，并递归读取metadata-log中的旧元信息。返回规范化、去重、排序的规范URI集合。包括所有历史快照和manifest条目，保守保留已删除条目的文件引用；不会仅收集当前可见数据。统计/数据文件作为引用叶子登记，不要求其仍存在，也不据此证明数据完整性。

元信息或 Avro 不可读取、非 v2、UUID 不符、重复 JSON 键、引用数组错误、缺失路径或 refs 指向不存在的 snapshot 时失败。限制 1 万唯一对象、1 MiB URI 字节、10 万条遍历边及 64 MiB 累计 metadata JSON；重复历史对象只展开一次。遍历限于 Iceberg v2 已知引用字段，每个引用均由所选 FileIO 校验和规范化。

旧 Catalog 历史版本可通过 `catalog-backfill-references CATALOG TABLE REVISION EXTENSIONS` 回填。`CATALOG` 为旧 Catalog 服务地址，`REVISION` 必须为正整数。命令按该修订的 metadata URI 选择 LocalFileIO、S3FileIO 或 HdfsFileIO，完整遍历完成后才提交引用集合。完整闭包校验、seal、提交和回收围栏由 Catalog 维护。

## 选中 Attempt 的文件交接

[NetworkCoordinator::finish_table](../../modules/query/runtime/master/src/query/coordinator.cpp) 按选中清单中的 URI 区分两条交接路径。

- 标准受管 Iceberg 写入由 Worker 直接写表存储。Coordinator 核对各文件 URI、摘要数量及摘要值，把完整的 ResultManifest 集合交给 QueryService。即使存在本地 `table-output` 目录，也不能据此推断其中有受管 Parquet 副本。详见[受管写入合同](../design/managed-tables.md#内部事务与-catalog)。
- 无 URI 的本地兼容路径只接受每个选中 Task 一个文件。Coordinator 将该文件发布到 `table-output`，核对字节数后更新清单中的本地路径。

`NetworkCoordinator::execute_table(plan)` 沿公共输出用途校验，只接受计划声明的表输出，复用现有 Attempt 选择、摘要核验和依赖丢失修复；不因写表另建调度权威或强制 SQL Gather。当前仅使用 TableOutput 声明表用途，详见[执行计划](protocols/execution-plan.md)。

两条路径都在终态锁内检查取消并交接完整集合。取消先获得裁决时拒绝交接。交接成功后，[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 仍须等待取消检查结束，核实未取消且服务没有停止，才能进入 Publication 并调用写入方。进入 Publication 后不能通过取消声明事务已经回滚。


## 本地表交接清单

计算侧选中清单属于进程内交接。Coordinator 不生成 `selected.txt`、逐 Task manifest、`terminal.intent` 或 `publication.receipt`。标准受管路径另由[写入适配器](../../modules/query/integration/src/write/metadata_execution.cpp)在 Master 的操作目录持久保存 `metadata-write.txt` 和 `metadata-selected.txt`。它们记录请求和选中文件描述，不能用作提交成功凭证。提交结果由 [Catalog 原子回执](../design/managed-tables.md#managed-write-reconciliation)确定。恢复不扫描目录认领文件，历史数据目录不自动迁移或删除。

对照 Spark 4.0.1 的 `FileCommitProtocol.commitJob(taskCommits)` 与 `FileFormatWriter.writeAndCommit`，采用计算侧返回内存提交消息、提交器拥有最终提交的交接方式；本项目继续使用原生 transaction/Catalog，不引入 Hadoop committer，也不改变表提交及恢复语义。上游故障测试未运行；本项目验证范围覆盖内存清单、取消与交接裁决、内部 INSERT 和提交确认未知。


## 未生成操作日志时显式放弃

`lemo reclaim-s3-request CATALOG REQUEST_ID` 保留，由 `transaction/file_publication.hpp/.cpp` 提供。它只依赖 Catalog 的持久写入状态、预留和回执，不要求目录、日志或 prefix。请求须明确存在且未提交，全部预留须为 S3 URI；中止后取得无历史快照/在途写入引用的永久孤儿冻结清单，再按已确认大小/SHA-256 核验远端对象并条件删除。完整历史引用索引仍是前提。

此命令是显式放弃整个请求，会将其置为 Aborted，不是旧 Iceberg 日志恢复的替代命令。已提交、未知请求或混合后端预留拒绝；没有发布确认的预留继续保留，不按前缀扫描或猜测所有权。已确认且无引用的对象可能包含操作日志，调用前须确认确实放弃该请求。请求、预留及回执记录不删除，重复回收返回 already_absent；未知 DELETE 结果保留围栏，按同一请求核对重试。条件删除能力与限制见[S3 接口](s3.md)，查询失败处置见[恢复指南](../guides/recovery.md)。
