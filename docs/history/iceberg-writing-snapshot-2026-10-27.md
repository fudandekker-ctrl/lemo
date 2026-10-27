# Iceberg 写入整理前快照

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。保留历史实现选择、故障注入和提交恢复证据。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../../README.md)。


> 2026-10-22 前端统一说明：本文旧 SQL 能力/复现记录属于历史版本。当前单表 PG 主线明确拒绝 Join、DECIMAL 来源/算术和 INSERT SELECT；底层执行/存储能力保留。当前入口及依赖见 [frontend.md](../reference/frontend.md)。

## 历史实现选择与证据

以下是既有 C++ 写入路径的实现记录，不是新的事务选型。目标 TM 优先复用 Iceberg 实现，以[架构事务边界](../design/metadata.md#7-内部事务表与外部表访问)为准；具体接入由实施者分析。

既有路径采用真实 Iceberg v2 表格式。由 cspark 的 C++ 层管理写入计划、快照生成和 Catalog 提交；复用固定 DuckDB 的 Parquet/Avro 编码器，不自行实现二进制编码。运行时不依赖 Python；PyIceberg/PyArrow 仅作为独立验证器。

| 方案 | 核对结果 | 取舍 |
|---|---|---|
| DuckDB Iceberg REST 写入 | 固定扩展提交 `1c0c4c60818f58b603fc50d5267b1f1202fe5484` 已有 INSERT、manifest/list 生成和 REST 提交代码及测试 | 可作为参考；直接采用需要把自有 Catalog 扩展成 REST 服务，并解决查询写入身份与提交结果恢复的映射，首版不走这条路径 |
| Apache iceberg-cpp | 当前上游要求 C++23，并依赖 Arrow/Avro 等；本机默认 Apple Clang 14，cspark 为 C++17 | 后续可评估替换适配；本轮不升级整个工具链，也未声称完成其构建验证 |
| 自有事务层 + DuckDB 编码器 | C++ 实测可写带 Parquet field ID 的数据文件，以及带 Avro field ID、required、metadata、空分区结构的记录 | 采用。清单字段、序列号和快照逻辑仍由 cspark 负责，不能把编码成功当作 Iceberg 表提交成功 |

固定源码证据：[INSERT](https://github.com/duckdb/duckdb-iceberg/blob/1c0c4c60818f58b603fc50d5267b1f1202fe5484/src/storage/iceberg_insert.cpp)、[manifest](https://github.com/duckdb/duckdb-iceberg/blob/1c0c4c60818f58b603fc50d5267b1f1202fe5484/src/iceberg_manifest.cpp)、[manifest list](https://github.com/duckdb/duckdb-iceberg/blob/1c0c4c60818f58b603fc50d5267b1f1202fe5484/src/iceberg_manifest_list.cpp)、[REST 提交](https://github.com/duckdb/duckdb-iceberg/blob/1c0c4c60818f58b603fc50d5267b1f1202fe5484/src/storage/irc_transaction.cpp)。格式依据为 [Iceberg 规范](https://iceberg.apache.org/spec/)。工具链比较基于本轮读取的 [iceberg-cpp README](https://github.com/apache/iceberg-cpp/blob/main/README.md)，该候选尚未固定依赖版本。

## 已固定依赖与可复现实验

DuckDB 保持 v1.4.3，Iceberg 保持 `1c0c4c60`，httpfs 保持 `9c7d349`。新增显式 Avro `93da8a1`，macOS arm64 压缩归档 SHA-256：

`d303c0c81e9c66cfcef9fcb5c9d5660a74b20319954d2d13dd22b0d148c1eec2`

此前 Iceberg 自动从用户缓存加载 Avro；现在 bootstrap 锁定该依赖，读取适配也显式加载它。编码探针禁止扩展自动安装和自动加载，避免环境缓存替代依赖证据。

```sh
python3 scripts/bootstrap_duckdb_extensions.py
cmake --build build
ctest --test-dir build -R '^iceberg_encoding$' --output-on-failure
```

测试需要已有 `CSPARK_S3_TEST_PYTHON` 配置，其中安装 PyIceberg/PyArrow。C++ 生成真实 Parquet、manifest、manifest list 与 metadata；独立读者核对字段 ID、精度、快照和序列号，并通过独立 Catalog 进程验证 append、overwrite、恢复和回收。新表初始化仍是测试夹具，生产入口要求已有表。

## 首个 append 闭环

1. 固定表 UUID、Catalog revision、Schema、当前 snapshot 与 sequence number。首版限定无分区、平面受支持类型、v2 数据文件；遇到 delete files、分区或 Schema 演进明确拒绝。
2. 创建持久写入身份，记录输入计划和拥有的文件集合；重试沿用该身份。数据文件与查询 Shuffle 文件分开存放，使用唯一不可变 URI，写入正确 Parquet field ID。
3. 选择成功 Attempt 的数据描述，生成新增 manifest；manifest list 保留原快照仍需的清单并加入新清单；新 metadata.json 保留历史、正确更新 sequence/snapshot/ref。
4. 所有文件关闭并验证后，通过 Catalog revision CAS 发布新的 metadata URI。任务成功只是文件就绪；仅此原子指针提交使追加对新查询可见。旧查询继续读取原快照。
5. 提交请求携带稳定 request_id。超时后先查询已提交记录，不重新执行 INSERT；相同请求精确重放返回原结果，改变负载的同一 ID 必须拒绝。

## 中断、冲突与清理约束

CatalogStore 与独立服务现已提供持久写入意图、中止状态和提交/中止事务互斥，见 [Catalog 契约](../reference/catalog.md)。已接通原子文件 URI 归属登记、SHA-256 发布凭据、引用封存及回收引用校验。**查询不到提交记录不等于可以删除文件**：网络中的迟到提交可能仍在执行。

确认提交成功后保留所有已提交文件。确认并封锁中止后，只清理该写入明确拥有且未被提交引用的对象；不能按共享目录或任意超时删除。结果不确定时保留文件并恢复查询状态。历史快照过期回收是另一项工作，不能与孤儿文件清理混为一谈。

先验证本地 append、全表 overwrite、读者快照隔离、并发 CAS、响应丢失及中止竞态，再验证 S3 对象写入和恢复。overwrite 替换快照中的文件集合，不原地修改旧数据。不默认支持多表事务、行级更新、分区覆盖或完整 Iceberg REST API。

## 当前状态

已接通真实 v2 本地 append/全表 overwrite、独立 Catalog CAS、完整文件生成后的幂等恢复、SHA-256 发布确认、引用封存/历史回填，以及持久回收封锁后的本地孤儿输出删除。生产编码与元信息变换不依赖 Python；新表初始化仍在测试夹具中。

现有底层 API 支持已有、无分区、单一 Schema 的本地或 S3 表，保留单 DuckDB 写入和分布式 WriteTable 交接能力。统一 SQL 入口拒绝 INSERT SELECT；后文旧 INSERT 命令及复现属于历史记录，提交、交接及 resume-write 按各入口约束使用。HDFS 写入、历史快照过期、行级删除/更新和分区覆盖尚未实现。部分生成的恢复能力依赖入口及已持久化检查点，不能一概视为可自动重跑。

后文按开发顺序记录接口与验证。各小节早期“尚未”描述只适用于该步骤；整体当前状态以本节和具体恢复入口为准。S3 自定义端点默认禁止回收，须独立验证条件删除契约；实测 MinIO 不满足该契约，见 [真实 S3 验证](real-s3-validation.md)。

## 本地不可覆盖发布

`publish_local_file(source, destination)`（`include/cspark/storage/immutable_file.hpp`）接受已关闭、内容稳定的本地源文件，以及规范化绝对目标路径。调用者须先在Catalog登记目标URI。实现将内容复制到目标目录内独占创建的临时文件，设为只读并fsync，然后以linkat原子发布；任何既存目标（普通文件、目录、符号链接）均返回冲突，不覆盖。复制而非直接链接源文件，避免后续源文件修改影响已发布对象。成功返回路径和字节数。

发布后清理临时名字或同步目录失败时抛出`PublicationUncertain`，目标可能已经可见，调用者必须保留并核对。重复调用不会把EEXIST解释为成功；后续恢复需持久凭据和内容验证。普通异常会清理本次临时名字；进程崩溃可能留下`.cspark-publish-*`，不能仅按前缀删除共享目录中的文件。

当前只实现POSIX本地文件，要求父目录可信且稳定，不处理目录重命名、祖先符号链接/大小写别名或恶意并发修改源文件。只读权限是防误写约束，文件所有者仍可修改权限。fsync路径有实现，尚无断电持久性测试；返回值不是持久GC授权凭据。此底层接口现已被表级 append/overwrite 和孤儿回收流程复用；S3 条件发布使用独立接口，见后文。


## 真实快照编码验证

`write_iceberg_manifest_list`（`include/cspark/table/iceberg_write.hpp`）通过固定Avro扩展编码v2数据manifest list，并走本地不可覆盖发布接口。字段ID、required属性及序列号含义依据[Iceberg规范 Manifest Lists](https://iceberg.apache.org/spec/#manifest-lists)。首版用于无分区数据manifest；由调用者保证partition spec确为无分区，尚不读取并验证引用的manifest。保留旧manifest的added_snapshot_id、sequence_number与min_sequence_number，不把旧文件改为新序列。输入校验拒绝重复路径、负计数及超过当前快照的序列号；支持空清单。

`iceberg_encoding`现由C++写出两份不同数据文件、两份manifest、两个manifest list和两份metadata.json。验证程序在写文件前创建Catalog意图并登记全部新URI，写完后CAS提交，重放提交验证revision不变。第二次追加保留旧manifest与旧snapshot，已有扫描规划器验证两个revision。独立PyIceberg检查两次快照的数据、时间旅行、继承的文件序列号；独立DuckDB读取同样的两张快照。包括NULL、重复行、带引号/空格路径和空manifest list。

这是固定两列BIGINT数据的端到端格式与事务组合验证。生产manifest list编码器和已有表append元信息构建器已可复用；数据文件与manifest编码同样已提取为生产接口；新表初始化仍在测试程序中。现有本地表append入口已接入独立服务，见下文；完整故障恢复和远程存储写入仍未完成。


## 已有表 append 元信息构建

`build_iceberg_append_metadata`接受固定版本的旧JSON和`IcebergAppendMetadata`，返回新JSON，不执行文件写入或Catalog提交。支持v2、单一Schema和单一无分区spec；明确拒绝不匹配的UUID、过期head/sequence、复用snapshot ID、时间倒退、重复JSON键、分区或Schema演进。序列号增加1，parent指向原head，新增snapshot、snapshot-log和metadata-log条目，并更新main。空表以expected_snapshot_id=0表示，首个snapshot省略parent。

变换保留旧快照、表属性、Schema/spec、其他refs以及main保留策略；未修改的扩展字段（含嵌套null）保留。只合并需要更新的字段，JSON解析/编码复用DuckDB，未引入手写JSON parser。输入和结果均限制8 MiB，历史数组有数量边界。此函数不是完整Iceberg验证器：调用者仍须通过扫描适配核对Schema、数据/delete文件和实际引用，并保证previous_metadata_uri对应固定的旧Catalog revision。

`iceberg_encoding`的第二次快照已使用此生产接口。测试覆盖双快照独立读取、属性/历史/tag保留、连续变换追加metadata-log、空表首个快照以及上述拒绝路径。本地append编排现已接通：先固定Catalog版本，生成并验证文件，调用此变换，发布metadata，最后执行独立Catalog服务CAS；冲突后不能偷偷刷新版本并重跑写入。


## 数据文件与新增 manifest

`write_iceberg_parquet`接收引擎生成的SELECT片段、精确Schema及私有暂存/目标路径。先绑定核对列名、顺序、类型，再执行一次COPY，写入指定Parquet field ID；从暂存文件统计行数、检查required列无NULL并核对field ID后，调用不可覆盖发布接口。不会为了适配Schema自动转换列类型。支持BIGINT、DECIMAL(precision,scale)、BOOLEAN、VARCHAR及空结果；返回路径、行数、字节数供manifest使用。SELECT参数属于内部计划接口，不能直接充当外部SQL安全边界。

`write_iceberg_data_manifest`编码同一Schema和无分区spec下的一组新增Parquet描述，返回manifest list所需的汇总描述。它拒绝重复路径、负计数和行数累计溢出；新增文件序列号留null，由manifest list继承。Manifest中的表Schema JSON使用DuckDB编码，保留field ID、类型与required语义。调用者必须提供已验证的数据描述，此函数不会重新读取所有引用文件；暂存目录须私有且路径新建。失败时不发布最终对象，暂存残留由调用者管理，不作为共享目录GC依据。

双快照验证现已使用这两个生产接口。另有混合类型校验覆盖最小BIGINT、DECIMAL(38,9)、布尔、带引号列名/字符串、NULL、空数据文件、两文件manifest及错误类型/required NULL/重复描述拒绝。PyArrow独立核对精确值与Parquet ID，PyIceberg核对manifest Schema、计数和文件大小。独立Catalog服务的本地append编排已接通，不能将本地验证等同于分布式写入交付。


## 本地 append 入口

```sh
./build/cspark append-local 127.0.0.1:9000 orders 2 append-001 44 1792600000000 \
  /absolute/input.sql /absolute/new-write-directory /absolute/.deps/duckdb_extensions
```

参数依次是Catalog地址、已有表名、期望revision、稳定request ID、新snapshot ID、时间戳毫秒、SELECT文件、新写入目录、扩展目录。表须已登记，旧metadata/manifest/数据均在本地，且满足v2、单Schema、无分区限制。写入目录父目录须已存在并可信稳定。时间戳不得早于旧metadata，新snapshot ID不能与历史重复。

C++ `append_local(CatalogClient&, LocalAppendRequest)` 固定读取指定revision，登记写入意图和五个新对象URI，保留旧manifest并新增一个Parquet文件和manifest，生成新list/metadata，完整扫描校验拟提交快照，最后经独立Catalog服务CAS发布。空SELECT也生成一个零行数据文件。当前SELECT由单个DuckDB执行，输出列须精确匹配表Schema；这是本地写入入口，尚未经过PG前端的INSERT绑定或分布式Worker写入计划。

`operation.txt`绑定请求ID、表身份、旧revision/metadata、Schema、新snapshot/time和原始SELECT。目录锁防止相同目录并发生成。精确重放已提交写入返回原revision，即使源文件已删除也不执行SELECT；参数变化拒绝。若完整metadata已发布而提交结果不明，重放验证候选快照并重试同一CAS。只有部分文件生成时，明确保留现场并拒绝自动重跑；调用者可通过CatalogClient.abort_write封锁意图，再使用新ID/目录重新发起。冲突不刷新latest，也不删除对象。

目前保留暂存文件供恢复检查，尚无自动暂存/孤儿回收。Journal依赖可信本地目录，已加入本地SHA-256确认，尚无远程创建凭据；已通过测试代理验证提交请求未送达和提交成功响应丢失两种情况，见下文。测试已经覆盖独立Catalog进程下实际追加、旧快照读取、删除源文件后重放、变更SQL拒绝、过期revision不写数据、部分生成失败不重跑以及Catalog强制终止/重启后的提交重放。


## 提交结果不确定的故障验证

测试专用`catalog_fault_proxy.py`转发CSP1 RPC，在一次commit上选择：不连接上游直接关闭客户端，或等真实Catalog成功提交并返回后丢弃响应。故障注入不进入引擎代码。两种情况下CLI均报告网络错误并保留完整输出；测试只读检查SQLite，分别确认Prepared且无commit记录、Committed且已有commit记录。

随后删除SELECT源文件、SIGKILL并重启Catalog，通过原始参数重放。Prepared写入使用已经生成的文件完成CAS，Committed写入返回原结果；再重放不增加revision。独立读者核对新数据仅追加一次且旧快照保持可读，五个发布对象的SHA-256在恢复前后完全一致。证据覆盖完整metadata发布后的两种不确定提交结果；不覆盖部分数据生成的自动恢复、磁盘损坏、非可信目录、对象存储一致性或物理多机故障。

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


## 本地全表 overwrite

```sh
./build/cspark overwrite-local 127.0.0.1:9000 orders 3 overwrite-001 45 1792600000001 \
  /absolute/replacement.sql /absolute/fresh-overwrite-directory /absolute/extensions
```

参数与 append-local 相同；指定 revision 是严格 CAS 基线，不自动刷新或合并并发提交。SELECT 的输出替换整张表，空结果使当前快照为零行。仍生成一个零行 Parquet 文件，不删除旧数据文件。只支持已有、无分区、未演进的 v2 表；一次覆盖最多 9999 个旧 live 文件。

按 [Iceberg v2 manifest entry 规则](https://iceberg.apache.org/spec/#manifest-entry-fields)，新的数据 manifest 同时记录替换文件的 ADDED 条目与原快照所有 live 文件的 DELETED 条目。删除条目的 snapshot_id 是本次覆盖，data/file sequence number 保留原值（原 ADDED 条目的空值先从旧 manifest 继承）。历史 DELETED 条目不再作为本次删除。新 manifest list 只含此清单；summary 标记 overwrite 并记录新增/删除文件和行数。这里的 DELETED 是数据文件的可见性状态，未生成行级 delete files。

保留全部旧 snapshots、metadata-log、标签及 main 的保留策略。删除条目与历史对象仍进入引用索引，reclaim-local 只删除被放弃写入自己的新输出。operation.txt 使用独立的 CSPARK_OVERWRITE 身份；append 与 overwrite 不能互相重放。部分生成仍要求显式中止后换新 ID/目录。

已验证：非空与空覆盖、NULL/重复行/BIGINT 边界、删除条目原序列号、旧快照和标签保留、后续 append 不恢复旧数据、过期 revision 拒绝、请求未送达/成功响应丢失后的重启恢复，以及未提交 overwrite 的安全回收。恢复时删除 SELECT 源文件，仍只提交一次；PyIceberg 和 DuckDB 独立读取一致。范围仍为本地文件与 loopback Catalog，未验证远程存储写入和物理多机故障。


## S3 append 与全表 overwrite

```sh
./build/cspark append-s3 127.0.0.1:9000 orders 3 append-s3-001 101 1792600000002 \
  /absolute/input.sql /absolute/fresh-recovery-directory /absolute/extensions \
  s3://my-bucket/writes/append-s3-001
```

全表替换使用同参数的 `overwrite-s3`。表的基线 metadata 必须已经在 S3；操作前缀必须是新的精确 S3 前缀且不以 `/` 结尾。本地恢复目录保存不可变编码产物和操作日志，前缀、模式、基线 revision、SQL 等绑定到日志；凭据仅从进程环境读取。不同后端之间不自动迁移表，部署须保持 S3 URI 对应的存储命名空间稳定。

复用 C++ Parquet/Avro/metadata 编码器，先在本地生成，然后将 operation、data、manifest、list、metadata 五个对象依次条件上传。清单里的数据与清单引用全部是 S3 URI。每次上传确认后登记摘要；远端候选快照扫描校验通过，再遍历历史引用并封存，最后 Catalog CAS。远端 metadata 已存在只表示产物就绪，尚未提交时不改变表头。旧 manifest 长度也经远程对象大小核对。

新操作遇到既存对象直接拒绝，即使内容相同。完整本地 metadata 已生成的 Prepared 重放，先核对已有 Catalog 回执，再条件发布或逐字节确认各远端对象，补齐确认、验证候选快照、封存引用并提交。结果不确定时不删除对象。Committed 重放只返回原提交结果，不再次执行 SELECT。基线过期仍报冲突，不自动刷新到新表头。只有部分文件生成时保留现场并拒绝自动重跑，须显式中止后使用新 ID、目录和前缀。

测试以独立 Catalog 进程、Moto S3 API 和 PyIceberg 读者覆盖追加、覆盖、空覆盖、历史快照、引用集合/摘要、两种 Catalog 提交不确定结果和 S3 metadata PUT 已落盘但返回 503。删去 SELECT 源文件、重启 Catalog 后恢复不增加重复提交；远端同大小内容变化会阻止提交，恢复原字节后可继续。另验证独立 Worker 通过 SQL/Catalog 读取新 S3 表、同基线竞争提交及外部既存对象拒绝。运行 `ctest --test-dir build -R '^s3_table_write$' --output-on-failure`。

此路径仍由单进程 DuckDB 生成数据，非分布式 INSERT；本地恢复副本不可在 Prepared 状态随意删除。单对象 5 GiB 上限，无 multipart 或部分生成自动恢复。`reclaim-local` 拒绝 S3 日志；远端已确认孤儿可使用下述 reclaim-s3。Moto/loopback 结果不证明真实 AWS、TLS、IAM 角色刷新或物理多机环境已验证。


## S3 已确认孤儿对象回收

```sh
./build/cspark reclaim-s3 127.0.0.1:9000 append-s3-001 \
  /absolute/recovery-directory s3://my-bucket/writes/append-s3-001
```

此命令显式放弃该写入。它持有本地操作锁，验证日志请求身份、前缀和已确认摘要，先原子 abort，再取得 Catalog 的永久回收封锁。所有历史 revision 必须已有引用索引；Committed 写入拒绝，未确认对象和仍被引用的对象保留。仅处理固定前缀下 data.parquet、manifest.avro、list.avro、table.metadata.json；远端 operation.txt 和全部本地恢复副本保留。

每个待删对象先用 Catalog 已确认大小/SHA-256 核对本地副本，再完整 GET 逐字节比较。使用该次 GET 的 ETag 发送条件 DELETE；412 视为对象已变更并拒绝，绝不退化为无条件删除。HTTP/传输异常按删除结果不确定报告；原命令可重试，GET 404 计为 already_absent。文件集合不是原子删除，失败可能留下部分产物；永久封锁继续阻止复用 URI。

根据 [AWS 条件删除规范](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)，后端必须真正执行 If-Match。这里 ETag 是服务端条件令牌，不能替代内容摘要。首版拒绝 GET 返回版本 ID 的对象，避免把删除标记当作物理回收；部署需保持无版本桶配置和存储命名空间稳定。保留跨 Catalog 外部引用、恶意改写/ETag 碰撞及非合规 S3 后端的限制，不提供历史版本清理。

测试覆盖历史引用未回填时拒绝、完整内容变化拒绝、GET 后对象替换导致 412、DELETE 已成功但响应改为 503、Catalog 重启后重复回收、已提交/历史快照保护和未确认外部对象保留。版本化对象拒绝及 DELETE 的 SigV4 已独立验证。Moto 5.1.15 忽略删除条件，测试实际暴露误删；升级至有条件检查的 5.2.4 后保留原竞态断言验证，未用自制条件删除代理掩盖缺陷。真实 AWS/物理多机验证仍待开展。

## 分布式表写入 Task（提交接入中）

新增 `TaskOperation::WriteTable` / 协议名 `write_table`。它接收显式输入和目标 Schema，在 Worker 内执行一次 local_sql，检查目标列名/类型/NULL 约束，并写出带目标 Parquet FIELD_IDS 的单个 Attempt 文件。字段 ID 限定为 Iceberg 有符号 int 范围；零行输入仍产出合法空 Parquet。目标字段 ID 可以与上游查询字段 ID 不同。

沿用现有 TaskIdentity、临时目录原子发布、结果清单和准确 Attempt 验收；重复派发同一 Attempt 不重复执行，多个 Attempt 不能同时被选为同一逻辑任务的产物。查询结果输出和表数据输出使用不同操作名，旧协议实现会明确拒绝未知操作。

以下为该历史步骤的范围记录，不代表后续接口的当前状态：此阶段只接通 Worker 产物格式和协议。文件仍位于 Worker 的任务目录，是待持久发布的产物；尚未自动上传到 S3、登记表写入回执或提交快照。不能把 NetworkCoordinator 的普通最终合并文件当成此 Task 文件，它仍是查询结果。下一步增加成功 Attempt 的数据文件集合交接与持久发布，随后接 PG INSERT 绑定和 Catalog 提交，避免把数据汇总到 Coordinator 重写一遍。

## 选中 Attempt 的文件交接

`NetworkCoordinator::execute_table(plan)` 要求 result_stage 为 WriteTable，且 result_sql 精确为 `SELECT * FROM input`；带全局聚合等未下推最终 SQL 的计划在派发前拒绝。复用现有任务选择、镜像下载与丢失修复，不额外运行 Coordinator COPY 合并数据。

成功后 `job/table-output/` 保存每个选中任务的原始 Parquet 副本和结果 manifest，`selected.txt` 最后不可覆盖地发布，包含版本、query、目标 Schema、每任务 manifest 名、数据大小和 SHA-256，以及 manifest 自身的大小和 SHA-256。交接协议为 `CSPARK_TABLE_OUTPUTS 2`；拒绝未绑定 manifest 的旧版 v1，旧交接需保留现场并重新执行查询生成 v2，不自动升级。返回的 ResultManifest 使用保留文件的绝对路径及原 Attempt 身份。文件和成功标记发布使用现有不可覆盖/同步接口；正常 Worker 与镜像清理后仍可读取。

取消接受与成功标记发布共用终态锁。失败或已接受的取消不能发布成功标记；可能留有部分本地交接文件，不能据目录内容推断选中集合。成功标记仅表示文件交接完成，不表示 Catalog 表提交；标记发布结果不确定时也需保留现场。已有下述交接清单恢复读取器，尚未自动恢复完整提交流程、接入 S3 直传或持久对象回执；没有断电/磁盘故障验证。

当前会复制 Coordinator 已有的镜像文件，未重编码行数据，但仍经过 Coordinator 数据路径。后续需将成功 Attempt 的持久发布与表事务相连，并演进 Worker 直接写第三方存储；不能将这一中间步骤宣称为已完成分布式 INSERT。

`read_table_outputs(directory, expected_schema)` 已可在 Coordinator 清理/退出后恢复交接集合。它只读取 selected.txt 列出的记录，校验目标 Schema、同 query/同 stage、每逻辑 task 仅一个 Attempt、WriteTable 操作、单输出、规范文件名与目录内绝对路径，再核对大小/SHA-256；不扫描目录猜测成功文件。缺失标记、重复记录、尾随数据、越界路径、符号链接和内容变化均拒绝。每份清单最多 8 MiB、总元信息最多 64 MiB、最多 10000 个任务。

此校验恢复的是可信稳定本地目录中的交接记录，不是外部认证凭据，也未完成表提交授权。当前使用发布时的目标 Schema 声明与数据摘要，不重新扫描全部 Parquet 行以认证清单行数。后续持久导入仍需验证目标表契约、登记对象归属及回执；接口本身不上传 S3、不改变 Catalog。


## 原始 Parquet 导入接口

`import_iceberg_parquet(executor, schema, source, destination, expected_rows, expected_fingerprint)` 为选中 Worker 文件提供持久发布前的内容检查：验证大小/SHA-256、列名与类型顺序、Parquet 字段 ID、required 列无 NULL、实际计数等于选中记录。支持零行、非连续字段 ID 和 DECIMAL 精度，不执行原始 SELECT，不重新编码或合并数据。检查通过后使用不可覆盖发布，返回可供数据 manifest 使用的 IcebergDataFile；发布后再次核对摘要，异常时保留产物供核对，不能据异常认定没有文件。

调用方必须使用可信稳定目录，先预留目标对象，再登记持久回执并提交快照。expected_fingerprint 必须来自选中集合的可信绑定，不能由调用方随意重新计算替代原摘要。单文件接口本身不提供集合原子性，不上传 S3、不登记 Catalog；多文件的操作日志、完整生成恢复、回收对象集合仍需由提交器接通。


## 多文件 append/overwrite 提交 API

`append_files_local`、`overwrite_files_local`、`append_files_s3`、`overwrite_files_s3` 接受 LocalAppendRequest 与有序 `vector<TableInputFile>`，S3 版本另传 prefix。TableInputFile 保存原始绝对路径、行数及选中时的大小/SHA-256；request.select_sql 必须为空。调用方应从已验证的成功 Attempt 集合构造这些描述，接口本身不证明任务已被选中。该 C++ API 已由下述 insert CLI 编排，直接调用者仍需验证选中集合。

操作日志使用 `CSPARK_APPEND_FILES 1` / `CSPARK_OVERWRITE_FILES 1`（S3 保留外层标识），绑定完整有序描述、表基线、请求 ID 和输出位置。每个输入分别发布为 `data-0.parquet` 等，不重编码或合并；数据 manifest 记录全部文件，快照 added-files/rows 使用集合总数。支持空 Parquet；输入集合必须非空、最多 9996 个文件，日志最多 1 MiB，并受 Catalog 预留 URI 总量和 manifest 条目上限约束。

先整体预留全部输出 URI，再逐文件验证/发布/确认，生成 manifest、list、metadata，完整验证引用后执行同一次 revision CAS。完整生成恢复要求原始请求和有序描述相同，仅读取输出目录中的保留副本，重新核对其摘要；无需原 Worker 文件。部分生成仍保留并拒绝自动重跑，需显式放弃后另起请求。精确 Committed 重放不推进 revision；不改变严格并发冲突策略。

reclaim-local/reclaim-s3 从已确认操作日志读取文件数量，只接受该操作的准确编号文件集合，继续遵守全历史引用索引、持久 abort/fence、摘要和条件删除规则，保留日志与 S3 本地恢复副本。新增 Moto 集成验证三文件（含空文件）S3 append、完整生成后的故障恢复与去源文件重启、描述顺序/副本修改拒绝、重复提交、overwrite 候选及完整多文件孤儿回收。尚未独立验证本地多文件端到端或物理多机写入；也未连接 PG INSERT/Worker 直传。


## PG INSERT 绑定与 Worker 写入计划

`bind_insert_sql` 使用固定版本 libpg_query 的 InsertStmt，将 `INSERT INTO target [(完整列列表)] SELECT ...` 绑定为自有 BoundInsert。目标必须具有固定 Catalog revision/表身份/metadata URI；目标 Schema 和快照均按值保存。省略列列表时按表顺序映射，显式完整列表可重排；SELECT 输出名字不决定目标映射。类型必须精确匹配，required 约束由 Worker 写文件时检查，不能仅因输入类型标记 nullable 就推断实际必然存在 NULL。

`compile_insert_sql` 返回含目标身份和 ExecutionPlan 的 InsertPlan。在已下推的 SELECT 结果后增加 WriteTable 阶段，每个结果任务对应一个写入任务，通过 ProducerPartition 保留依赖、分区和重试关系；输出使用目标名称/字段 ID。不将原查询的全局运算错误地重复到各文件上。当前 lower_logical_plan 产出 identity result_sql；未来非 identity 结果须先完成正确下推，否则拒绝。

暂不支持缺省列、部分目标列列表、隐式类型转换、VALUES/DEFAULT VALUES、CTE、ON CONFLICT、RETURNING、OVERRIDING、带限定名/别名/ONLY 的写入目标；SELECT 的现有限制继续适用。绑定和 compile 本身不会修改 Catalog。下述 insert CLI 已把成功交接集合绑定到多文件提交 API，使用返回的 target_snapshot.catalog_revision 做 CAS。


## INSERT 提交与 resume-write

现有 Catalog 表可通过正式 CLI 执行 INSERT SELECT。显式注册所有来源与目标表，查询开始时固定其快照；--storage 同时选择 Catalog 表的读取和目标写入后端。示例将 orders 的固定快照追加到自身：

```sh
./build/cspark insert /absolute/runs/insert-job \
  --catalog 127.0.0.1:9000 --catalog-table orders \
  --storage s3 --extensions /absolute/cspark/.deps/duckdb_extensions \
  --worker worker-a:9100 --worker worker-b:9100 \
  --request-id insert-001 --snapshot-id 10001 --timestamp-ms 1792600000000 \
  --write-directory /absolute/runs/insert-write \
  --s3-prefix s3://bucket/writes/insert-001 \
  --sql 'INSERT INTO orders SELECT * FROM orders'
./build/cspark resume-write 127.0.0.1:9000 /absolute/runs/insert-write /absolute/cspark/.deps/duckdb_extensions
```

目录须为新目录，快照 ID 和时间须符合目标表约束，S3 前缀须专用于此请求。local 模式不传 --s3-prefix。local INSERT 校验 selected.txt 并导入本地 Attempt 文件。S3 INSERT 在派发前建立固定目标版本的 Catalog 写入意图，为每次尝试预留独立 data/ 对象；Worker 直接上传并登记回执。Coordinator 校验 selected-remote.txt，把选中 URI、行数、大小和摘要绑定到提交日志，检查远端内容并执行 CAS；只有 Catalog 成功后才输出 committed。返回文件交接成功不能当作表提交成功。

提交故障后保留 write-directory，使用 resume-write。它只接受与 Catalog 持久确认摘要一致的操作日志，从日志恢复请求和文件描述，取得操作锁并重新核对固定表基线。完整生成时 local 模式使用本地副本，S3 INSERT 直接校验远端数据；Committed 时返回原版本；不启动 Worker、不重新绑定 SQL 或重跑查询。部分生成仍拒绝自动恢复，需显式放弃并使用新请求；若查询成功但还没确认操作日志，resume-write 也不会猜测参数。再次调用 insert 遇到已用请求/写目录会在派发前拒绝，提示恢复入口。

集成验证使用两台本机 Worker 进程、独立 Catalog 与 Moto S3：提交前断开连接，关闭 Worker、删除整个交接 job，再强制重启 Catalog；改写日志被拒绝，恢复与重复恢复只提交一次，独立 PyIceberg 检查新表与历史快照。它验证 loopback 的端到端 INSERT，不是物理多机或真实 AWS 验证。S3 INSERT 的最终数据由 Worker 直接持久写入，Coordinator 查询与恢复目录无 Parquet 副本；提交校验仍会读取远端数据，不能据此宣称无 Coordinator 数据流量。

## 已发布远端数据的提交 API

`append_published_s3` / `overwrite_published_s3` 接受有序 `PublishedTableInputFile {uri, rows, fingerprint}`，复用 LocalAppendRequest 和元数据 prefix。调用方先用相同请求、固定基线和 `prefix/table.metadata.json` 建立 Catalog 写入意图，预留每个数据 URI，由 Worker 上传并登记回执，再传入选中的集合。接口校验所有权及准确回执，不会重新预留或上传这些数据对象。它不证明传入 Attempt 的选中资格，调用方必须使用 Coordinator 的选中清单。

原始 URI 直接进入 manifest；Coordinator 仅保留和发布 operation.txt、manifest.avro、list.avro、table.metadata.json。新日志模式 CSPARK_APPEND_PUBLISHED / CSPARK_OVERWRITE_PUBLISHED 记录完整有序 URI/rows/bytes/SHA 集合。每个远端数据文件经过实际内容及 Parquet 语义验证；不可变键前提和两次完整 GET 成本保持不变。

`resume-write` 支持新日志模式，要求日志已被 Catalog 确认、元数据生成完成。恢复重查远端数据并协调元数据回执，使用现有引用封存与 Catalog CAS 提交；已提交请求返回原版本。无需原 Worker 或本地数据副本。部分生成仍保留并拒绝自动续做。reclaim-s3 已支持新日志模式：经 Catalog abort 和 orphan fence 后，对该请求已确认且无历史引用的对象进行远端摘要核验及 ETag 条件删除，包括已确认的未选中 Attempt。保留操作日志和未确认预留；不依赖本地 Parquet。已提交且远端回执核验通过的 Worker 副本支持释放；Aborted 发布仅在已确认、冻结且远端不存在后释放，不确定发布仍保留；受独占锁保护的旧进程副本可显式释放。S3 SQL INSERT 已调用此 API；local INSERT 保持本地交接路径。

## 未生成操作日志时显式放弃

`cspark reclaim-s3-request CATALOG REQUEST_ID` 仅依赖 Catalog 的持久写入状态、预留和回执，适用于 Worker 已上传、Coordinator 尚未生成 operation.txt 的失败。它显式将请求置为 Aborted，再取得无历史快照/在途写入引用的永久孤儿冻结清单，核验远端大小/SHA 并条件删除；需要完整的历史引用索引。未知请求、已提交请求和非 S3 预留拒绝处理。

此命令以整个请求为单位放弃，不要求目录或 prefix；若请求已拥有远端操作日志，该日志也可作为无引用的已确认对象被回收。旧 reclaim-s3 则保留日志。没有回执的对象即使实际存在也保留，不根据前缀扫描或猜测所有权；请求记录和预留不会删除，重启后重复回收返回 already_absent。失败后请求可能已 Aborted，不能恢复为可提交状态。Worker 在途上传、未确认对象的协调以及本地恢复副本释放仍需后续处理。

S3 INSERT 成功后若提示 Worker cleanup pending，或 resume-write 完成后仍需释放原 Worker 副本，可根据保留的 selected-remote.txt 调用 `release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT`。仅适用于原 Worker 仍存活、查询已关闭且提交和远端内容核验通过的情况；该命令不会关闭查询。旧进程副本使用 release-previous-publication，要求重启前后均使用独占目录锁版本，详见网络协议说明。

### INSERT recovery context

SQL INSERT saves an immutable `insert.context` in the Coordinator job directory
before Catalog begin/reservation or task dispatch. It binds the original query,
Catalog endpoint, table identity/name/revision, write request ID, new snapshot ID
and timestamp, storage mode, S3 prefix, local write directory and extension
directory. The reader checks the expected query and target schema (including
field IDs) against the saved execution plan and rejects malformed, oversized or
noncanonical records. It does not contain credentials or contact the Catalog.

This is recovery input, not a commit receipt. A crash before execution starts can
leave this record without an execution plan; such a directory cannot yet resume.
Remote-table Coordinator recovery and reconstruction of Catalog publication
callbacks remain to be integrated. Existing `resume-write` still requires its
own complete-generation journal; it does not reconstruct missing task output.

### Commit a recovered S3 INSERT

After `resume-remote-handoff JOB QUERY WORKER...`, run
`cspark commit-recovered-insert JOB QUERY`. This command holds the query lease,
requires the original remote-table publishing state, reconciles its hashed handoff
marker, checks the original Catalog payload and selected receipts, then invokes
Iceberg append with the saved request/snapshot/time and exact selected file list.
It submits no tasks. A lost commit response can be reconciled by repeating the
same command; the exact operation journal and Catalog request prevent duplicate
append. Original historical snapshots remain readable.

An unfinished/failed/cancelled query or aborted Catalog request cannot enter this
commit path. Missing or changed handoff evidence is rejected. Partial metadata
generation still follows the existing retained-and-rejected recovery policy;
this command does not invent missing metadata or adopt unknown uploads. Worker
recovery copies are released only after confirmed commit as described below.

After a confirmed recovered commit, `commit-recovered-insert` closes/drains the
original Worker query and requests release of each selected publication copy.
The Worker rechecks Catalog and remote content before deletion. A lost commit
response retains copies until a later confirmed replay. Release is idempotent;
unreachable or restarted Workers produce `cleanup pending` with attempt/endpoint,
while the command still returns the committed revision. Repeating the command
retries cleanup. Losing or unknown attempts and S3 data objects are not deleted
by this selected-copy cleanup; previous Worker incarnations require the explicit
previous-publication lifecycle commands.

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

Published-input writes now save `operation.intent`, containing the exact operation
journal bytes, before the append writer's Catalog `begin_write` call. If the
formal journal is missing, replay requires an exact intent match and no later
metadata generation artifacts. It then reconstructs the same journal in fresh
staging and continues the original Prepared request. Changed intent or later
artifacts are retained and rejected. Committed requests missing their journal
still require explicit Catalog reconciliation; this path does not reconstruct
a lost completed write. A directory without a published intent remains unknown.

An unsealed private manifest/list candidate can now be retried when the original
`operation.intent` matches, its formal file and receipt are absent, and Catalog
has no acknowledgement for that stage or later metadata. Recovery first copies
the candidate into a unique `unsealed-metadata-*` directory, syncs that preserved
copy and its parent directory, then removes and syncs the active candidate name.
Only then does it generate a replacement from the pinned inputs. It never adopts
the unknown candidate, overwrites an acknowledged object, or regenerates sealed
Avro files. Formal files without receipts remain ambiguous and are rejected.
