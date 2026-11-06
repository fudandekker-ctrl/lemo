# 固定快照扫描规划

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

## 数据流与接口

生产 NativeQuery 经 PhysicalPlan 的固定范围 provider 生成来源分区。默认启用固定 Parquet row group 分片和已知大小整文件打包：`TableDefinition.file_row_groups/file_statistics` 已有页脚事实进入 `SourceRange.row_groups`，master 的 `parquet_source_partitions` 先将同一文件 occurrence 内连续、完整的 row group 按压缩字节目标组合，再保持该文件原切片数、按累计压缩字节的均分位置选择最近合法行组边界；仅在最大切片减小，或最大值不变而最小值增大时采用新边界。新最大值不超过原最大值，单个超目标行组仍不可分；累计字节溢出、无改善或容量超限保持原切法/既有回退。不跨文件合并行范围，不改变扫描并行度参考或资源配额。随后 `pack_source_partitions` 对同一Source中大小已知的完整文件按大小稳定降序、Next Fit Decreasing装箱，再沿现有 SourceSplitProvider、RDD、Stage/Task 展开。`SourceRange.file_bytes`只来自已有固定文件存储大小；未知不置零，也不以解码内存或行数推导文件大小。不在规划时追加业务扫描或重新加载 latest；不新增执行阶段、Task 线协议或 Worker 扫描内核。

`NativePlanningOptions.source_row_group_splitting=false` 独立关闭行组拆分；`source_small_file_packing=false` 独立关闭整文件打包。两项都关闭时使用 `fixed_source_partitions` 的每 occurrence 整文件方案；`source_partition_bytes` 为正字节目标，默认128MiB。单个 row group 不可分，即使超过目标也完整读取。没有足够元信息、零行文件、真实列名与辅助 `file_row_number` 冲突、或切分超出10000分区预算时保留整文件。组合图在Stage展开前还按未融合依赖保守预检100000引用预算；Union/Cartesian分区域及总RDD分区容量超限用明确的容量异常报告。只有本次确实改变来源分组（包括减少Task或改变occurrence映射）且遭遇容量拒绝，编译入口才关闭两项策略重建逐文件计划；合同/元信息/绑定错误和运行时异常不触发此回退。缺失元信息不伪造行数；已提供但错误的元信息不能静默回退。这些开关和目标目前属于编译选项，尚无独立 CLI/GUC 配置。

整文件打包以 `source_file_open_cost_bytes`（默认4MiB，可为0）计入每次打开的规划成本。 用可打包的已知大小整文件之 `(file_bytes + open_cost)` 总量除以现有查询分区数，取得叶子并行度参考；有效打包目标为 `min(source_partition_bytes, max(open_cost, bytes_per_partition, 1))`。这是Spark maxSplitBytes的兼容适配，不另建Worker资源账本，不保证恰好生成该数量Task。未知大小/已有范围不参与该总量，累加溢出时保留显式最大目标而不编造总量。行组拆分继续使用自己的显式最大目标，不在本次引入统一资源择优。与固定Spark一样，装入前比较当前已计成本加下一文件大小，装入后再计该文件打开成本，所以最后一次打开成本允许使组略超目标；文件本身不可任意截断。累加用饱和与溢出标记防止绕回。重复URI按独立occurrence保留；未知大小、超目标完整文件以及已有显式/行组范围均保持独立，不与其他文件混装。大小已知但行数未知仍可按整文件打包；行范围拆分仍须可信行数。输入和输出都按原SourceSlice覆盖校验，不能漏读、重复消费或混入其他来源。

固定范围编码和 Worker 读取继续沿 [Task25](protocols/task.md#task-v25-原生文件行范围)。每个范围是单物理文件内零起始半开行号；Worker 的原生 `file_row_number` 过滤投影移除辅助列，DuckDB 负责页组裁剪。master 在展开前核对完整、无重叠覆盖和 row group 边界；已冻结的文件 occurrence、范围随计划保存和 Attempt 重派发沿用，重复文件不能去重。来源仍须遵守不可变与保留合同，范围不是对象摘要。测试中的 Attempt 请求一致性不等于已经覆盖全部故障恢复交错。

小文件打包只合并固定输入列表，不合并物理文件、创建临时输入文件或增加Task I/O编码。Worker继续使用原生多文件Parquet reader并逐文件核对物理Schema；不借第一文件类型静默转换后续文件。Task、原生region、端口和输出合同不变。不采用 Spark 通用字节截断或另加文件读取代理。空来源保留一个有 Schema 的空分区；实际零行 Parquet 文件仍作为整文件occurrence消费，可按已知大小加入打包。业务来源统一交付 Worker 可读的 file:///、S3 或 HDFS URI；master 不提供输入文件下载或补传。可用的固定元信息可来自相应来源适配；未取得元信息的远端来源仍为整文件，不能据本地测试宣称已验证各远端存储故障路径。

### 固定上游依据与差异

检查 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [`PartitionedFileUtil.splitFiles`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/PartitionedFileUtil.scala)、`FilePartition.getFilePartitions/maxSplitBytes`、`FileScanRDD.compute` 及 `FileSourceStrategySuite` 的大文件切分、不可切分和多文件分区断言。采用固定分片交给普通Task执行、在合法边界拆分及无可切分依据时保守整文件的机制；同时采用 `FilePartition.getFilePartitions` 的大小降序/顺序装箱与逐文件open cost、对应测试中的5字节文件/11字节预算等边界；不迁移 Hadoop 文件系统、字节分片、位置偏好或基于实时Worker资源的择优公式。

上述固定数量的文件内行组均衡是本项目的兼容扩展，Spark 上述源码仍按字节目标顺序截断，并不提供这项均衡策略；保留其固定范围/普通 Task 边界，不照搬字节截断到 Parquet 行组内部。

检查固定 DuckDB v2.0.0（源归档SHA-256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `extension/parquet/reader/row_number_column_reader.cpp::InitializeRead/Filter`、`parquet_row_number.test` 和 `multi_file_file_row_number.test`：行号在文件内跨row group累计、逐文件归零，范围过滤可利用原生行号统计裁剪。复用既有Task25读取路径，不实现第二套行号、decoder或逐行serde。另检查 `multi_file_schema.test` / `multi_file_open_options.test` 与本项目 `file_plan/check_collection_files`：复用原生文件列表读取与逐文件Schema拒绝，不重新实现多文件调度。失败、取消及重试仍由原有Task/Attempt和Worker作用域负责，不移植Spark/DuckDB调度或生命周期；未运行上游测试。实际读取字节及端到端性能收益需要另行测量，Task数变化不是性能结论。

旧独立扫描 helper/config 已删除，历史 M5A 的实现与验证见[历史工作项](../work-items/native-source-scans.md)，不能替代上述当前生产合同。

## 来源快照固定

`ScanPlanner::plan(name, revision)` 通过 CatalogClient 读取一次 CatalogSnapshot，再交由 TableFormat 解析。FileIO 负责读取持久元信息与定位数据对象。当前实现 LocalFileIO、S3FileIO、HdfsFileIO 和 IcebergTableFormat；后者通过固定 DuckDB 的匹配扩展读取 Iceberg v2 JSON、Avro manifest list 和 manifest。当前内核为 2.0.0；扩展版本与摘要以 bootstrap 清单为准，旧 `1c0c4c60` 只属于 1.4.3 的历史取证，不作为当前安装标识。

元信息 JSON 先读为固定字节，再在临时目录解析；只使用其中的 current-snapshot-id，不枚举目录或读取 latest/version-hint。无 current-snapshot-id 且历史列表为空时按新建空表处理；有历史却缺失当前指针仍拒绝。校验表 UUID、Schema 字段 ID、名字、类型和 required 与 Catalog 一致。扫描结果持有 Catalog 修订号、Iceberg snapshot ID、元信息 URI 和选定文件列表。绑定复制该定义，物理计划保存 source_snapshot，执行及重用计划不再加载最新目录。

常驻入口使用 `--catalog HOST:PORT --catalog-table orders=TABLE --extensions DIR`，可与 `--shared-table name=file` 共存，但同名注册拒绝。元信息和数据可使用绝对本地路径、file:///、S3 或 HDFS URI；原文件须遵守不可变对象约定。读取固定元信息不替代快照保留租约；外部删除/改写可能使运行失败或破坏快照语义。快照过期与未提交孤儿回收分别处理。本地文件、S3 和 HDFS 数据由 Worker 直接读取，配置与验证见[S3 指南](../guides/storage/s3.md)。

## Iceberg 选择与边界

选择真实 Iceberg 表格式和自有 Catalog，复用 DuckDB 扩展解析 Avro，避免引入自定义 manifest 格式。优点是与现有 DuckDB 内核复用依赖，并可直接对照 iceberg_scan；代价是扩展 ABI/元信息函数行为需固定和测试。采用元信息枚举后由 C++ 分配文件，行组范围已由来源适配支持，分区裁剪按具体路径另定。当前不是 Iceberg REST Catalog。

该 IcebergTableFormat 路径允许平坦 BIGINT/string/boolean/decimal 字段、Parquet 数据文件与已有快照。支持分区表的文件枚举，但尚不裁剪。跳过 DELETED manifest entries，拒绝 delete manifests/files；无文件的空快照使用显式空源任务执行；新建表尚无 snapshot 时使用 snapshot_id=0 标记，Catalog 修订号仍为正数。逐文件核对物理列名、顺序、类型与 Iceberg field ID；缺失列、重命名、类型提升和列映射尚未实现。不会把带 delete files 的表当作普通 Parquet 表扫描。

这些限制属于读取适配范围，不能宣称完整 Iceberg 兼容。append/overwrite 写入与提交前对象验证已由独立写入路径实现，见 [写入说明](iceberg-writing.md)；Schema 演进和过期快照回收尚未实现。依据：[Iceberg 规范](https://iceberg.apache.org/spec/)、[DuckDB Iceberg 函数](https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_functions)。运行行为以本项目固定扩展实测为准。

## 环境与测试

通过[统一 runner](../testing/runner.md#选择范围与模式)选择 Iceberg 扫描集成测试，先核对选择，再执行：

```sh
python3 scripts/run_tests.py --tests iceberg_scan --list
python3 scripts/run_tests.py --tests iceberg_scan
```

runner 按所选入口准备并核验固定扩展、Python 测试依赖、Iceberg 夹具和构建制品，再核对实际测试注册。依赖来源、阶段拆分和只读复用参数由[runner 指南](../testing/runner.md)维护，不在此另设构建配方。扩展保持固定版本、摘要和签名校验，不自动升级。Python 只用于生成真实测试表，运行引擎不依赖 Python。

`CSPARK_ICEBERG_FIXTURE` 是 runner 向 CMake 传递的内部夹具配置；CMake 未配置它时不注册该测试，不能据默认 CTest 全绿宣称已验证 Iceberg。`--list` 只预览源码选择，不准备环境、不执行测试，也不证明实际注册或扫描通过；运行证据须核对本次报告中的实际结果。

测试设计：创建初始无快照表、两个追加快照、一个覆盖快照及删除全部数据后的空快照，通过远程 Catalog 固定旧版本，在目录前进后执行/重用旧计划；与单机 iceberg_scan 对照 NULL、重复行与新增记录。公开 SQL CLI 读取当前快照，验证覆盖快照排除 DELETED 文件，并拒绝表 UUID 和 Parquet 字段 ID 不匹配。该读取测试的覆盖快照由 PyIceberg 生成，不验证 cspark 写入路径；写入和扫描各自查[交付记录](../work-items/README.md)。

## 空源语义

TableDefinition.empty_source 明确区分已知为空与缺失表注册。逻辑层生成一个带 Schema 的空源任务；Worker 构造零行视图，无需 Coordinator 生成或传输空 Parquet。扫描与分组聚合返回零行，全局 COUNT 返回一行0、SUM返回一行NULL。Join 仍走已有两侧交换，空侧输出各分区的零行文件。

快照为空也固定元信息与 Catalog 修订号，后续提交不能改变已绑定计划。无快照初始表使用内部 snapshot_id=0；有真实 snapshot 但已删除所有文件的表保留真实 ID。读取侧 empty 标记不携带路径、URI 或字节数，按对应输入契约校验；来源为空与无来源计算分别按来源绑定和原生片段合同校验。

本地与 S3 集成测试均检查两个空状态，在1和4分区下对照扫描、全局COUNT/SUM、分组及Join。新建空表计划在Catalog更新为非空表后仍保持为空；明确缺失输入不能被当作空源。

读取依赖还包括显式固定的 Avro 扩展 `93da8a1`，由同一 bootstrap 脚本安装；不再依赖用户缓存中的隐式 Avro。写入方案与独立编码验证见 [Iceberg 写入](iceberg-writing.md)。

<a id="显式来源列统计"></a>
## 来源元信息统计

`discover_parquet_table(files)` 发现 Schema、页脚行数、压缩存储字节及有预算的页脚 NULL/包含范围等已有事实，不读取数据页或扫描补齐列统计。缺失的 NDV、NULL 数、平均宽度、常见值频率保持未知，不提供额外全量分析入口。指标、预算与回退详见[统计信息清单](optimizer-statistics.md)。

重复路径保留袋重数，同一文件的页脚复用；全来源 NDV 不能累加各文件/行组 NDV。保留来源固定时必要的文件、Schema、行数和大小核验，以及合法已有统计。核对这些信息不是内容摘要或事务快照，本地文件仍须遵守不可变约定。空/全 NULL 的可证明事实可由元信息推导，不能用缺项伪造零值。

支持的整数和有限 DATE 范围可来自页脚；DATE 以 epoch 天数表示，含无限日期、不支持类型或缺失/非法端点时保持未知。列统计按字段身份与类型校验；不改变公共 BoundPlan/Task 编码。执行过程中自然产生的实际输出统计仍沿既有输出验收取得，不为规划另跑业务数据扫描。估计和成本使用边界见[数据描述](../design/data-description.md#来源统计与中间关系估计)。

<a id="duplicate-fixed-source-resolution"></a>
## 同名来源的固定读取准备

生产 `cluster.cpp::fixed_sources` 在权限检查后调用 `resolve_native_sources`。同一次调用中，同名来源已经取得的 Schema 与可选快照均与当前 occurrence 声明精确相等时，复用该固定定义，不再次调用 resolver。快照比较包含存在性、table_id、catalog_revision、metadata_uri 和 snapshot_id；不跨请求缓存，也不把不同注册名视为同一来源。

复用只减少来源准备：各别名的 relation ID、输入与 Join 仍保留，`bind_sources` 对每个 occurrence 分别注册原生来源并核对 Schema/snapshot。签名不匹配时保持原解析路径和原绑定拒绝，不按表名覆盖首份固定定义或放宽过期签名校验。每个 occurrence 之前、实际解析之后及整体返回前继续检查取消；已在途同步调用仍按原超时完成。本机制不解决[读取事务自动结束](../design/metadata.md#自动释放的目标与尚未闭合处)。

实际核对 Spark **4.0.1** [`RelationResolution.resolveRelation`](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/RelationResolution.scala) 的单次分析 relationCache、表名与时间版本键以及 `MultiInstanceRelation.newInstance`，并读取 `Analyzer.scala::AnalysisContext` 和 `DataSourceV2SQLSuite` 的 SPARK-41154 时间版本缓存反例。采用单请求准备复用、版本区分及关系引用身份独立的边界；差异是本项目继续使用按注册名保存的一份固定来源和原有冲突拒绝，不增加 Spark 跨版本关系能力或 JVM 缓存。失败与取消仍沿原规划调用链，未运行上游套件。

`plan_service` 的生产 helper 调用计数与编译断言覆盖普通/快照来源自连接、不同来源、Schema及全部快照字段冲突，并保留原读写规划取消场景；真实入口覆盖由 `cluster_service` 承担。调用次数减少不等于已测得准备延迟、物理 I/O 或端到端性能收益。

## 显式共享本地文件

`coordinator-serve --shared-table NAME=FILE` 声明所有可调度 Worker 在相同绝对路径拥有相同、查询期间不可变的 Parquet 文件。部署方须在启用前核验各副本内容；同路径本身不是副本一致性证明，不做自动发现或跨节点复制。该参数仅支持类型化前端；旧 `--table` 入口已删除，传入时明确拒绝。

master 仍读取本地页脚固定 Schema、统计和行组，把文件及元信息键转换为精确 `file:///absolute/path` 输入；Worker 直接读取本机路径，不从 master 下载。保留重复文件的袋重数、原行组范围和任务恢复身份。该输入沿现有 URI Task/Remote 编码，无版本变更；仅接受无 host、百分号转义、query 或 glob 的绝对路径。Worker 缺失文件或读取失败明确失败，不跳过文件、不回退到另一份来源；清理只移除任务输出，不删除共享源。既有不可变来源约定适用，当前没有新增逐任务 SHA 校验或运行时副本注册权威。

普通 `--table`、Coordinator 输入 depot 和源文件 RPC 缓存已删除；旧执行计划的 `file` 来源和 Remote 的 `source` 分类明确拒绝，不能回退到 master 下载。共享本地是要求所有候选节点具有副本的部署模式，不提供仅部分节点持有副本时的 locality 调度。验证记录见[共享本地 Q2](../work-items/q2-shared-local-source-20261028.md)。

来源执行边界核对固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [FileScanRDD.compute/readCurrentFile](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala) 与 [FileBasedDataSourceSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/FileBasedDataSourceSuite.scala) 的 ignoreMissingFiles 开关/文件删除场景。采用执行节点按固定文件描述打开存储、默认缺失失败及任务结束关闭读者的职责；cspark 使用固定 DuckDB Reader 和现有取消路径，不引入 Hadoop/JVM，不开放跳过缺失文件，也不迁移 Spark locality 调度。

## 固定读取上下文的生命周期核对

以下核对当前 PG、既有扫描和独立 Iceberg 服务的调用链；有效职责见[元信息设计](../design/metadata.md#固定读取与执行交接)，服务使用边界见[读取保护与回收](../guides/tables/iceberg.md#读取保护与回收)。静态调用链和已有测试断言不证明自动事务回收。

| 边界 | 已读取源码与结论 |
|---|---|
| PG 绑定 | [plan_adapter.c](../../src/frontend/pg/plan_adapter.c) 的 `get_bindings` 对无缓存来源去重后调用 `cspark_pg_read_sources`，随后验证映射；有缓存种子则复核描述。[resident.c](../../src/frontend/pg/resident.c) 的来源读取和映射 DDL 也使用 read_context，本地 Context 最后释放 |
| 执行刷新 | [pg_gateway.cpp](../../src/frontend/pg_gateway.cpp) 的 `Session::refresh` 逐来源匹配 Schema、替换 snapshot；`execute` 随后提交。[cluster.cpp](../../src/cli/cluster.cpp) 的 read_context 回调逐名称调用 resolve，lower 又按固定 revision 解析；没有跨来源原子获取 |
| 规划匹配 | [query.cpp](../../src/native_planning/query.cpp) 的 `compile_native_query` 来源绑定 核对版本身份；[SourceSnapshot](../../include/cspark/common/source_snapshot.hpp) 只有 table_id/catalog_revision/metadata_uri/snapshot_id，不含事务身份或释放能力 |
| 普通/内部来源 | [scan.cpp](../../src/table/scan.cpp) 的 `ScanPlanner::plan` 仅 load+plan；[internal.cpp](../../src/table/internal.cpp) 从固定 CatalogSnapshot 校验并展开文件。内部历史引用保护与外部不可变约定不能混称读租约 |
| 独立 Iceberg pin | [service.cpp](../../src/transaction/iceberg/service.cpp) 先 begin_read_transaction，后 describe/PlanFiles；[sqlite_store.cpp](../../src/catalog/iceberg/sqlite_store.cpp) 持久写 ice_reads，以 Catalog/transaction ID 记录事务与私有 pin 映射，提交/回滚原子更新终态与保护，is_pinned 只认可未释放记录，没有到期字段或自动回收 |
| 管理入口 | [metadata_execution.cpp](../../src/cli/metadata_execution.cpp) 提供 begin-read/commit-read/abort-read 事务管理调用；执行入口的事务自动收尾尚未接入 |
| resident 退出 | [cluster.cpp](../../src/cli/cluster.cpp) 绑定描述使用无 pin 的 table-describe；类型推导按绑定 URI 使用 DescribeTableVersion；执行规划的来源适配按固定 revision 开始只读事务并生成 transaction ID，返回 TableDefinition 时仅保留版本/Schema/文件。Query 解析接口不承接读取保护；[pg_gateway.cpp](../../src/frontend/pg_gateway.cpp) 的 Context 析构与 Session 清理不释放它。该路径保守保留，与现有指南一致 |

服务在读取事务登记后仍可能因不支持的布局/delete files 或文件扫描失败而无法返回描述；传输丢回复同样可能留下已登记事务。read_context 现仅取描述；执行规划重复或重试开始事务时仍可能再次分配事务身份，当前没有端到端的获取去重与失败回收合同。这里确认的是持有保留及其原因，不是数据错误或已测得的泄漏速率；保留量、存储增长和取消时序尚未测量。

已阅读 [iceberg_store_test.cpp](../../tests/catalog/iceberg_store_test.cpp) 的事务重启后固定版本、终态重放、保护隔离和原子回滚断言，以及 [metadata_runtime_test.cpp](../../tests/catalog/metadata_runtime_test.cpp) 的描述不创建事务和事务生命周期场景。它们不证明 resident 在绑定失败、丢回复、取消或停服时自动释放。未审计 Hudi cleaner、任意远程 Catalog 保留机制、全部 FileIO 生命周期或固定上游的快照过期实现；本次没有迁移或修改这些机制。

### 描述与读取保护的机制依据

当前职责见[元信息设计](../design/metadata.md#自动释放的目标与尚未闭合处)。本次读取本机主 checkout 中固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `src/iceberg/table_metadata.cc::TableMetadataUtil::Read` 及 `src/iceberg/test/metadata_io_test.cc::ReadWriteMetadata`：读取指定 JSON 并解析 Schema/快照描述，不枚举其中 manifest。沿用现有 `InternalIcebergProvider::load`，通过 DescribeTable / DescribeTableVersion 分别描述当前与已绑定的历史版本；历史版本须属于目标表。没有新增 TM 状态、租约或回收机制，未运行上游测试。

同时读取固定 DuckDB 2.0.0 源码包的 `src/planner/binder/tableref/bind_table_function.cpp` 与 `test/api/capi/v1/capi_table_functions.cpp`：Binder 通过 table function 的 bind 回调取得列名/类型，计算回调独立。继续使用现有 Schema 代理，只对已验证的 analysis-only 模板放开执行文件集合要求；真实执行仍严格要求固定来源，未用假路径或伪造空源代替描述。

`SqliteStore::acquire_read/release_read` 继续是已有持久读取保护的权威。执行规划仍可能取得并保守保留 pin；QueryService、SourceSnapshot 和 Worker 不增加持有、续租、释放或恢复能力。自动事务超时、读取资格失效及快照文件 GC 尚未实现，不据本次接口拆分宣称这些机制已闭合。

## 远端来源性能待办

以下两项由扫描规划参考统一维护，后续可通过 [cspark-fix](../../skills/cspark-fix/SKILL.md) 按稳定锚点接单。记录不代表已实施或已批准具体机制；修复前重新核对当前调用链及固定版本上游实现。

<a id="remote-parquet-column-statistics"></a>
### 远端 Parquet 注册缺少列级页脚统计

- **分类 / 状态 / 层级**：未实现目标；已接受待实施；L1。主 owner 为本节，涉及 table 来源发现与 native planning 的统计消费。
- **触发与影响**：相同 Parquet 经本地注册与精确远端文件注册进入规划时，优化器获得的列统计不同，可能影响范围推导、过滤与原生区域融合。统计仍在远端文件页脚中，不是 Metastore 数据缺失，也不是要求执行业务全量扫描。
- **源码基线与事实**：2026-11-06 工作树，HEAD `efc8e407`、源码指纹 `0236264d36a49694d54fcd311db08a93cd1392b8f5bb6abf9e980175289f09cb`。`src/table/table.cpp::discover_parquet_table` 调用 `collect_parquet_footer_statistics`，`discover_object_parquet_table` 尚未收集同等列统计；`src/native_planning/query.cpp::register_source` 消费可信列范围。适用合同为本页“来源元信息统计”及[统计信息清单](optimizer-statistics.md)。
- **反证与未核实项**：同机同制品 Q3 两种输入均为 5 Stage / 31 Task，结果严格一致；日期分支输出 150 / 6000 行表明内部过滤不同，但尚未逐条证明具体推导谓词或统计补齐后的性能收益。不能要求所有场景计划文本完全一致，也不能认定这解释了全部耗时差距。
- **最小范围与完成条件**：在既有远端固定来源发现路径复用有预算的页脚列统计采集，保持证据来源、类型/NULL、缺失统计为未知、重复文件袋重数、固定身份及预算回退；不引入全表分析、Metastore 服务或新执行阶段。先核对固定 DuckDB Parquet 统计读取及测试，再实施。
- **必要验证**：同文件本地/HDFS 的可用统计事实对齐；缺失/不支持统计、预算不足、重复文件、Schema 不一致、文件变化及取消失败边界；关闭可选优化时仍有合法计划。对 Q3 核对内部过滤与结果，再用同机同制品测量；S3 共用路径若受影响须纳入对应聚焦验证，不以 HDFS 结果外推。

<a id="hdfs-status-sql-overhead"></a>
### HDFS Range 桥接重复状态 SQL 开销

- **分类 / 状态 / 层级**：确认缺陷（重复状态 SQL 的性能开销，已有采样）；已接受待实施；L1。主 owner 为本节，涉及 storage 的 HDFS bridge 与 executor 元数据调用，不改变 DuckDB 的 Parquet 解码职责。
- **触发与影响**：`src/storage/hdfs_bridge.cpp::Impl::handle` 在读取前及读取块后校验 FileStatus，`Impl::stat` 每次用完整 SQL 校验状态 JSON；`src/executor/executor.cpp::DuckDBExecutor::query(string)` 每次重新准备并执行，细粒度 Range 扫描反复承担解析、绑定、优化与执行开销。
- **实测基线**：沿用上一项源码指纹；192 同一 Release 归档 SHA-256 `e1025d38dbf885f5990ae795682468d5434e088b2245c11c4d9824bcfcaed8b9`，SF10 Q3、相同资源、两侧均保留远端结果，仅输入位置不同。常规 trace 本地 0.868 秒 / HDFS 9.561 秒，最慢事实表 Task query 0.289 / 8.432 秒；独立 CPU 采样中状态 SQL 调用链占 HDFS 用户态采样 CPU 58.3%。累计 CPU 不是墙钟占比，不能据此承诺加速倍数。
- **反证与未核实项**：正常采集结果严格一致；精确的 SQL / 桥接排队 / 网络等待墙钟拆分未可靠取得。系统调用采集明显扰动，额外函数探针样本出现超时和自有 Worker 退出，均排除出正常性能归因；该异常交互尚未独立查明。不能把本次差距全部视作 HDFS 本身吞吐，也不据此认定 Spark 对照已完成同因归因。
- **最小范围与完成条件**：优先消除 FileStatus 校验中重复的完整 SQL 编译/执行；保持字段类型、重复字段拒绝、可选 fileId、固定文件身份及前后变化检测、错误传播、取消和 closed/draining/额度清理语义。实现前对照固定 DuckDB/httpfs 及 HDFS 上游状态读取路径与测试，确定兼容方案；不以删除校验或修改 SQL/超时绕开问题。连接复用、桥接并发重构及统计补齐分别评估，不自动扩大同一修复。
- **必要验证**：合法及畸形状态 JSON、重复键、类型/范围、fileId 缺失/非法、读取中文件变化、后端停顿取消、Task 间隔离、读者持有和清理。用独立实例、同机同制品复测本地/HDFS Q3，核对结果与状态校验 CPU 热点、正常 trace；异常仪器化样本不得作为收益依据。

两项共用的具名证据为 `runs/q3-local-hdfs-profile-20261106/analysis.html`、主采集 `runs/test-runner/20261106T095254Z-9272a8d7/report.json` 及其中 trace/CPU 栈。`runs/` 为可清理实验目录，后续接单须检查是否仍可访问；路径失效不等于缺陷已解决。当前记录只接受优化方向，未实施修复，未来远端实验按实际授权执行。
