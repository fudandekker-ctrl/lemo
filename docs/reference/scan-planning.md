# 固定快照扫描规划

> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

整图隔离迁移中的 [fixed Scan provider](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)使用显式 owner 参数与 `NativeFixedSplitProvider` typed closure；默认分片和显式空策略拒绝仍分开。NativeFixedInput、Scan、Batch 与 InputPartition 是同一真实规划图内的 managed 实例，原固定目录仅从纯值 TableCatalog 创建内部原生 payload，Scan/partition 以 Member 保留同一个 input。范围只派生一次，策略结果仍先完整覆盖验证再发布 partition，失败不缓存；成功缓存仍归 BatchScanExec。此处不更改分片算法、reader 或 Task wire；规划外消费者继续从既有 `native_fixed_uri_input` 导出纯值 artifact，不跨 GC 持有规划 Borrow。本次扫描参数的验证范围见 [S01–S04](query-parameters.md#scan)，不据此推断其他存储迁移已验收。

## 数据流与接口

策略取决于固定快照可用的元信息。[默认受管读取](../../modules/query/integration/src/read/fixed_sources.cpp)从 MetadataRead 获取文件列表和可选的有序文件大小。Master 解析清单时还能取得逐文件行数。两条路径都可用固定大小合并整文件。原有 Catalog 路径继续使用自己的 Parquet 页脚读取。

<a id="managed-row-groups"></a>
**受管文件切分。** [查询准备](../../modules/query/integration/src/query_preparation.cpp)在读取事务固定文件后、生成物理计划前调用[页脚采集](../../modules/query/table_access/src/scan.cpp)。仅在行组切分开启时尝试清单大小严格大于字节目标的 HDFS 或 S3 对象，也支持固定的本地绝对路径。跳过符号链接文件、需要存储类型转换的来源、超过 256 列的 Schema、纯分析和写入。每次规划跨来源最多尝试 64 个文件，失败也计次。共享 10,000 个列块预算，按行组数乘列数扣费，因而行组数也不超过 10,000。大文件可能增加规划 I/O 和任务数，带行组的来源沿用原有计划复用限制。

只读不可变文件的元信息。远端按协议复用当前规划的 FileIO 和 DuckDB 实例，计划和统计保留固定 URI。本地文件先比较清单与文件大小。两类来源均核对 DuckDB 页脚大小、已有逐文件行数或单文件总行数，以及字段 ID、顺序、名称、类型和连续行组覆盖。已知行数冲突、不可读、预算不足或单行组文件保留整文件；原 Worker 读取和报错规则不变。取消会中止采集。只附加切分所需的文件行数、行组边界和 [N11 统计](optimizer-statistics.md#ndv-slice)，不更新整表统计、不重新选快照、不写入缓存。trace 中 `managed_row_groups` 按规划记录尝试、成功附加、失败的文件数和列块扣费，实际任务数查看 `source_partitions`。

片段路径的 [source_tasks](../../modules/query/native_planning/src/query/fragment_read.cpp) 与兼容路径的 [NativeFixedBatch::plan_input_partitions](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp) 取得固定读取域，调用[读查询的分片策略](../../modules/query/integration/src/native_read_planning.cpp)，校验覆盖后生成输入分区。默认启用固定 Parquet row group 分片和已知大小整文件打包：`TableDefinition.file_row_groups/file_statistics` 已有页脚事实进入 `SourceRange.row_groups`，[parquet_source_domain_partitions](../../modules/query/plan/src/physical_rdd.cpp) 先将同一文件 occurrence 内连续、完整的 row group 按压缩字节目标组合，再保持该文件原切片数、按累计压缩字节的均分位置选择最近合法行组边界；仅在最大切片减小，或最大值不变而最小值增大时采用新边界。新最大值不超过原最大值，单个超目标行组仍不可分；累计字节溢出、无改善或容量超限保持原切法/既有回退。不跨文件合并行范围，不改变扫描并行度参考或资源配额。随后 `pack_source_domain_partitions` 对同一Source中大小已知的完整文件按大小稳定降序、Next Fit Decreasing装箱，片段路径直接生成 Stage 和 Task，兼容路径沿 Scan、RDD 和 Stage/Task 展开。`SourceRange.file_bytes`只来自已有固定文件存储大小；未知不置零，也不以解码内存或行数推导文件大小。不在规划时追加业务扫描或重新加载 latest；不新增执行阶段、Task 线协议或 Worker 扫描内核。

`NativePlanningOptions.source_row_group_splitting=false` 独立关闭行组拆分；`source_small_file_packing=false` 独立关闭整文件打包。两项都关闭时使用 `fixed_source_domain_partitions` 的每 occurrence 整文件方案；`source_partition_bytes` 为正字节目标，默认128MiB。单个 row group 不可分，即使超过目标也完整读取。没有足够元信息、零行文件、真实列名与辅助 `file_row_number` 冲突时保留整文件。单来源切分超过 10000 个分区时退回整文件。组合计划仍有独立容量限制，例如 Cartesian 两侧分区数乘积超限会[直接拒绝](../../modules/query/spark_task/src/native_rdd.cpp)，不会自动关闭两项策略重编。缺失元信息不伪造行数；已提供但错误的元信息不能静默回退。这些选项由 [Master 参数](configuration.md#master-查询规划)传给查询准备，PG 会话没有单独覆盖。开启查询跟踪后，`source_partitions` 分别记录固定范围数、合并前和合并后的分区数，以及是否强制单分区。

若设置 `single_source_partition`，分片策略先按整文件生成切片，再合并到一个分区并校验覆盖，直接返回，跳过行组切分和打包。此时 `before_packing` 和 `scan_partitions` 都记为 1。空来源保留一个没有切片的分区。[原生读规划测试](../../modules/query/integration/tests/native_read_planning_test.cpp)分别检查单分区、行组切分和整文件打包的组合。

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

文件访问契约与原生扫描接缝分开：纯元信息/本地读取消费 `file_io.hpp`；需要执行器配置的 provider 显式实现 `file_io_engine.hpp` 的 DuckDBFileIO。扫描在原配置位置调用 configure_file_io_engine，LocalFileIO 仍无配置操作，S3/HDFS 沿原 configure；纯元信息 provider 进入原生扫描时拒绝，避免遗漏必要配置。库归属、迁移调用和未验证范围见[模块参考](modules.md#fileio-文件访问与原生扫描接缝)。

元信息 JSON 先读为固定字节，再在临时目录解析；只使用其中的 current-snapshot-id，不枚举目录或读取 latest/version-hint。无 current-snapshot-id 且历史列表为空时按新建空表处理；有历史却缺失当前指针仍拒绝。校验表 UUID、Schema 字段 ID、名字、逻辑类型和 required 与 Catalog 一致。逻辑类型通过固定字段的受管 doc 标记解读，非法标记或存储类型不匹配仍拒绝；Parquet 读取 Schema 保留该 metadata 中的实际存储类型，不从逻辑 TIME 猜测已有表或分区字段的物理类型。扫描结果持有 Catalog 修订号、Iceberg snapshot ID、元信息 URI 和选定文件列表。绑定复制该定义，物理计划保存 source_snapshot，执行及重用计划不再加载最新目录。

已挂接的外部目录通过 `lemo master` 的 `--master-metadata-endpoint HOST:PORT --master-catalog-table orders=lake.sales.orders --master-extension-directory DIR` 配置，按 Catalog 表身份定位，同名映射拒绝。元信息和数据可使用绝对本地路径、file:///、S3 或 HDFS URI；原文件须遵守不可变对象约定。读取固定元信息不替代快照保留租约；外部删除/改写可能使运行失败或破坏快照语义。快照过期与未提交孤儿回收分别处理。本地文件、S3 和 HDFS 数据由 Worker 直接读取，配置与验证见[S3 指南](../guides/storage/s3.md)。

## Iceberg 选择与边界

选择真实 Iceberg 表格式和自有 Catalog，复用 DuckDB 扩展解析 Avro，避免引入自定义 manifest 格式。优点是与现有 DuckDB 内核复用依赖，并可直接对照 iceberg_scan；代价是扩展 ABI/元信息函数行为需固定和测试。采用元信息枚举后由 C++ 分配文件，行组范围已由来源适配支持，分区裁剪按具体路径另定。当前不是 Iceberg REST Catalog。

该 IcebergTableFormat 路径允许平坦 BIGINT/string/boolean/decimal 字段、Parquet 数据文件与已有快照。受管 Master 扫描的裁剪条件见下节。跳过 DELETED manifest entries，拒绝 delete manifests/files；无文件的空快照使用显式空源任务执行；新建表尚无 snapshot 时使用 snapshot_id=0 标记，Catalog 修订号仍为正数。逐文件核对物理列名、顺序、类型与 Iceberg field ID；缺失列、重命名、类型提升和列映射尚未实现。不会把带 delete files 的表当作普通 Parquet 表扫描。

这些限制属于读取适配范围，不能宣称完整 Iceberg 兼容。append/overwrite 写入与提交前对象验证已由独立写入路径实现，见 [写入说明](file-publication.md)；Schema 演进和过期快照回收尚未实现。依据：[Iceberg 规范](https://iceberg.apache.org/spec/)、[DuckDB Iceberg 函数](https://duckdb.org/docs/current/core_extensions/iceberg/iceberg_functions)。运行行为以本项目固定扩展实测为准。

### 受管单文件的页脚复用

[Worker 单文件绑定](../../modules/query/native_fragment/src/task_file_inputs.cpp)对按 Iceberg 字段 ID 映射的完整 Parquet 文件逐列校验。只有 DuckDB 展开为同一个文件且未自带读取器，才把通过校验的读取器放入当前扫描的读者列表。参考 DuckDB v2.0.0 的 [BindSampledReader](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/multi_file/multi_file_reader.cpp)、[TableFunctionFileReader::GetUnionData](https://github.com/duckdb/duckdb/blob/v2.0.0/src/common/multi_file/table_function_multi_file.cpp#L170-L181) 和 [MultiFileInitGlobal](https://github.com/duckdb/duckdb/blob/v2.0.0/src/include/duckdb/common/multi_file/multi_file_function.hpp)。[ReadSingleParquetFileInitGlobal](https://github.com/duckdb/duckdb/blob/v2.0.0/extension/parquet/read_single_parquet_file.cpp#L176-L187) 会重新打开文件，沿用已取得的页脚元数据。保留原字段映射，不启用按名合并，也不向统计接口提供按物理列名查找的 initial_reader。多文件、行范围及私有 Shuffle 输入沿用原路径。读取器只归本次绑定持有，DuckDB 的 MultiFileBindData::Copy 不复制这份读取器列表。它不跨任务、快照或自连接两侧共享数据。见[字段身份用例](../../modules/query/native_planning/tests/fragment_codec_test.cpp)。

### 受管 Iceberg 分区裁剪

单列 day 规格按源时间戳字段绑定静态值域，将闭区间端点向下换算为 Iceberg DATE 分区日数，保留 NULL 匹配语义。manifest 摘要和文件条目使用投影后的日期值域。原时间戳谓词继续执行，分区内时段及会话相关转换由执行引擎判断。证据不足时保留候选。


`--query-iceberg-scan-planner master` 默认启用分区裁剪，可用 `--query-iceberg-partition-pruning-enabled off` 在同一规划路径关闭。独立 SELECT 块的单表及内连接可以用 WHERE 或 JOIN ON 约束唯一来源的 BIGINT 列。支持整数常量等值、范围比较、常量 `IN`、`IS NULL` 与 `IS NOT NULL`。对同一来源和字段，AND 将可提取的值域求交，OR 仅在所有分支都能为该字段提取约束时求并集。原谓词仍在执行中求值。当前静态提取对外连接、同名来源多次出现、子查询及无法证明的谓词保守放行。

同一 SELECT 块中，查询仅包含内连接时，WHERE 和 JOIN ON 的必需合取项中，普通 BIGINT 列等值可以在唯一来源之间传播已有静态约束，包括逗号连接。多跳等值链取已有值域的交集并排除 NULL。OR 分支的等值、表达式或类型转换上的等值和 NULL 安全等值不建立传播关系。超过推导值域预算时保留原有约束。可用 `--query-iceberg-join-partition-pruning-enabled off` 单独关闭传播，直接分区裁剪仍由 `--query-iceberg-partition-pruning-enabled` 控制。此规则参考 Spark 4.0.1 的 [`PushPredicateThroughJoin`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L1885)、[`InferFiltersFromConstraints`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L1393) 和[单跳、多跳、外连接与关闭传播测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/InferFiltersFromConstraintsSuite.scala#L60)。lemo 在固定来源选文件前求值域，不向业务执行图插入推导出的 Filter。

Master 从已固定的 metadata JSON 匹配单列 BIGINT、INTEGER、DATE、TEXT、BOOLEAN、DECIMAL、TIMESTAMP、TIMESTAMPTZ、BYTEA、REAL、DOUBLE PRECISION、TIME 或 UUID identity PartitionSpec 与来源字段 ID。manifest list 的分区上下界与 `contains_null` 摘要用于证明整个 manifest 无匹配，缺失摘要时保留可能匹配的 manifest。随后用存活条目的精确分区值选文件，区分已知 NULL 与缺失分区值，再按文件大小规划 Split。Master 汇总入选数据文件的 manifest `record_count` 作为固定扫描行数，供独立 DPP 的收益估算使用。零匹配使用带 Schema 的空来源。整个规划和扫描由同一读事务保护。达到枚举预算时沿用同一固定读事务的 Metadata 文件列表回退。

DATE 和 INTEGER 静态裁剪支持同类型常量等值、范围、常量 `IN`、`IS NULL` 和 `IS NOT NULL`。按字段 ID 验证逻辑类型后，分别比较纪元日数和有符号整数。INTEGER 常量超出 32 位范围时保守放行。TEXT 静态裁剪支持 C collation 的等值、同类型常量 IN 和 IS NULL，按字节比较。空串、已知 NULL 和缺失的 manifest 分区值分别处理。无可靠统计时保留文件或 manifest。BOOLEAN 和 DECIMAL 静态裁剪使用类型化常量及 NULL 谓词。DECIMAL 以声明标度的无标度整数比较。无法精确换算的谓词保留原扫描。TIMESTAMP 和 TIMESTAMPTZ 比较同类型的微秒值，支持等值、范围、常量 IN 和 NULL 谓词。BYTEA 的等值、常量 IN 和 IS NULL 按原字节比较。REAL 和 DOUBLE PRECISION 从 manifest 条目裁剪同类型常量等值、常量 IN 和 NULL 谓词，SQL 对零的等值谓词保留两种符号。TIME 按日内微秒值支持同类型等值、范围、常量 IN 及 NULL 谓词。UUID 支持等值、常量 IN 和 IS NULL，使用 16 字节值核对 manifest 摘要和条目。SMALLINT 声明规范化后的列复用 INTEGER 裁剪。默认 Metadata 模式按固定快照读取这些分区类型。内连接等值传播和广播分区裁剪的分区列类型仍为 BIGINT。

静态提取参考 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 [`extractPredicatesWithinOutputSet`](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/predicates.scala#L230) 和 [SPARK-38357 混合分区列与数据列的 OR 用例](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/datasources/PruneFileSourcePartitionsSuite.scala#L126)。固定快照的两级裁剪参考 [Iceberg inclusive projection](https://iceberg.apache.org/spec/#scan-planning) 及固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Projections::Inclusive`、`ManifestEvaluator` 和 identity、范围、IN、NULL、缺失摘要用例。lemo 在现有来源解析入口提取受限 BIGINT 值域，沿用 Iceberg 元信息和 Avro 读取，保留 SQL 原谓词与原方案的同快照回退。默认 Metadata 扫描仍使用原有单等值请求。

对已有广播内连接，Master 还可用 Join 的普通等值键裁剪同 Stage 的受管扫描。运行时过滤的原生证明必须能追到唯一的来源端口，目标列必须对应单列 BIGINT identity 分区。每个任务必须消费同一个完整的广播域。Master 在派发前校验选中广播块的 Attempt、来源和摘要，由 DuckDB 投影非空去重键，再用首次读取 manifest 时保留的文件分区值筛选原 Split。缺少可靠分区值的文件继续保留，已知 NULL 的分区按普通等值连接语义排除。派发阶段的文件过滤只读取内存中的分区值，沿用现有的任务 ID、行范围与 Shuffle 路由。取键的网络或本地临时文件不可用、拿不到完整键域、超出预算或活动计划已修订时使用原 Split。取消信号继续传给取键 RPC 和 DuckDB。可证明的空键域仍参与裁剪。分区路径允许使用预算内已安排的维表广播，派发前读取的完整键域限定为最多 64 个块和 1 MiB。

广播选中输出失效时，DAG 撤销依赖该版本的下游选中和在途结果，等广播重新选中后用同一份固定快照的文件分区值重新筛选 Split。旧 Attempt 的完成消息沿用现有轮次检查。Worker 直接读取最终 Split 中的业务表文件。

该路径借鉴 Spark 4.0.1 的复用广播优先、无法复用时放行策略。lemo 直接使用已选中的列式广播和固定快照，恢复由现有 DAG 的输出失效与重派发处理。上游核对范围包括 [PlanDynamicPruningFilters](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PlanDynamicPruningFilters.scala)、[DynamicPartitionPruningSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/DynamicPartitionPruningSuite.scala) 的复用及空广播用例，以及 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 FetchFailed 处理。

## 环境与测试

通过[统一 runner](../testing/runner.md#选择范围与模式)执行 Iceberg 扫描集成测试，可按需加 `--list` 预览选择：

```sh
python3 scripts/run_tests.py --tests iceberg_scan
```

runner 按所选入口准备并核验固定扩展、Python 测试依赖、Iceberg 夹具和构建制品，再核对实际测试注册。依赖来源、阶段拆分和只读复用参数由[runner 指南](../testing/runner.md)维护，不在此另设构建配方。扩展保持固定版本、摘要和签名校验，不自动升级。Python 只用于生成真实测试表，运行引擎不依赖 Python。

`LEMO_ICEBERG_FIXTURE` 是 runner 向 CMake 传递的内部夹具配置；CMake 未配置它时不注册该测试，不能据默认 CTest 全绿宣称已验证 Iceberg。`--list` 只预览源码选择，不准备环境、不执行测试，也不证明实际注册或扫描通过；运行证据须核对本次报告中的实际结果。

测试设计：创建初始无快照表、两个追加快照、一个覆盖快照及删除全部数据后的空快照，通过远程 Catalog 固定旧版本，在目录前进后执行/重用旧计划；与单机 iceberg_scan 对照 NULL、重复行与新增记录。公开 SQL CLI 读取当前快照，验证覆盖快照排除 DELETED 文件，并拒绝表 UUID 和 Parquet 字段 ID 不匹配。该读取测试的覆盖快照由 PyIceberg 生成，不验证 lemo 写入路径；写入和扫描各自查[交付记录](../work-items/README.md)。

## 空源语义

TableDefinition.empty_source 明确区分已知为空与缺失表注册。逻辑层生成一个带 Schema 的空源任务；Worker 构造零行视图，无需 Coordinator 生成或传输空 Parquet。扫描与分组聚合返回零行，全局 COUNT 返回一行0、SUM返回一行NULL。Join 仍走已有两侧交换，空侧输出各分区的零行文件。

快照为空也固定元信息与 Catalog 修订号，后续提交不能改变已绑定计划。无快照初始表使用内部 snapshot_id=0；有真实 snapshot 但已删除所有文件的表保留真实 ID。读取侧 empty 标记不携带路径、URI 或字节数，按对应输入契约校验；来源为空与无来源计算分别按来源绑定和原生片段合同校验。

本地与 S3 集成测试均检查两个空状态，在1和4分区下对照扫描、全局COUNT/SUM、分组及Join。新建空表计划在Catalog更新为非空表后仍保持为空；明确缺失输入不能被当作空源。

读取依赖还包括显式固定的 Avro 扩展 `93da8a1`，由同一 bootstrap 脚本安装；不再依赖用户缓存中的隐式 Avro。写入方案与独立编码验证见 [Iceberg 写入](file-publication.md)。

<a id="显式来源列统计"></a>
## 来源元信息统计

本地表发现入口 `discover_parquet_table(files)` 调用格式层的 `inspect_parquet_files`。格式层通过 `inspect_parquet_objects(uris, io)` 检查指定的远端对象。两者都获取 Schema、页脚行数和文件大小（`file_size_bytes`），并在预算内采集 NULL 数、包含范围等已有事实，不读取数据页或扫描补齐列统计。缺失的 NDV、NULL 数、平均宽度、常见值频率保持未知，不提供额外全量分析入口。指标、预算与回退详见[统计信息清单](optimizer-statistics.md)。

[旧 Catalog 的本地 Iceberg 扫描](../../modules/query/table_access/src/scan.cpp)在逻辑和物理 Schema 一致时，对通过列名、类型、顺序和字段 ID 校验的文件，复用当前可取消的 DuckDB 执行器读取列元信息。非空文件额外查询一次 `parquet_metadata`，沿用[格式层](../../modules/storage/formats/src/parquet.cpp)的列块解析与整份固定输入共 10,000 项的预算，最多支持 256 列。超预算不采用部分行组的列事实，保留文件行数和存储字节。空文件跳过列采集。含对象 URI 的输入、受管快照路径和逻辑类型映射路径不走这项新增采集。

[原生读规划跟踪](optimizer-statistics.md#fixed-scan-statistics)区分来源解析和 Catalyst 固定扫描报告。以下 `source_range_decision` 来自 DuckDB 来源注册，不能代替前两项事件。

列事实随 `TableDefinition.file_statistics` 进入[来源注册](../../modules/query/native_planning/src/query/query_sources.cpp)，按文件身份、字段 ID 和类型核对。跟踪开启时，`source_range_decision` 的 `fixed_files`、`files_with_exact_range`、`files_with_null_count` 和 `files_with_distinct_count` 分别报告固定文件数及三种事实的覆盖文件数。`usable` 仍表示全来源范围能否供原生规划使用。文件统计不会自动成为全表统计或裁剪后行组的精确值，也不跨文件累加 NDV。后续估算进度见 [D01 台账](adaptive-decisions.md#exchange-estimation)。

重复路径保留袋重数，同一文件的页脚复用；全来源 NDV 不能累加各文件/行组 NDV。保留来源固定时必要的文件、Schema、行数和大小核验，以及合法已有统计。核对这些信息不是内容摘要或事务快照，本地文件仍须遵守不可变约定。空/全 NULL 的可证明事实可由元信息推导，不能用缺项伪造零值。

支持的整数和有限 DATE 范围可来自页脚；DATE 以 epoch 天数表示，含无限日期、不支持类型或缺失/非法端点时保持未知。列统计按字段身份与类型校验；不改变NativeQuery 或 Task 的编码。执行过程中自然产生的实际输出统计仍沿既有输出验收取得，不为规划另跑业务数据扫描。估计和成本使用边界见[数据描述](../design/data-description.md#来源统计与中间关系估计)。

<a id="duplicate-fixed-source-resolution"></a>
## 同名来源的固定读取准备

[cluster.cpp](../../modules/application/src/cluster.cpp) 构造 FixedQuerySources。[查询准备](../../modules/query/integration/src/query_preparation.cpp)检查权限并确定裁剪条件后，调用 [resolve_native_sources](../../modules/query/integration/src/sql_execution.cpp)。同一次调用中，同名来源已经取得的 Schema 与可选快照均与当前 occurrence 声明精确相等时，复用该固定定义，不再次调用 resolver。快照比较包含存在性、table_id、catalog_revision、metadata_uri 和 snapshot_id；不跨请求缓存，也不把不同注册名视为同一来源。

复用只减少来源准备：各别名的 relation ID、输入与 Join 仍保留，[固定 Scan 工厂](../../modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp)在查找可复用的 ScanBuilder 之前，先通过 [require_fixed_native_source](../../modules/query/native_planning/src/fixed_source/fixed_source.cpp) 核对每次引用的 Schema 和快照。只有允许共享且没有提供分区值映射时才建立这份构造器缓存。[分析路径](../../modules/query/native_planning/src/query/analysis.cpp)的 `bind_sources` 则逐次注册 DuckDB 来源。签名不匹配时保持原解析路径和原绑定拒绝，不按表名覆盖首份固定定义或放宽过期签名校验。每个 occurrence 之前、实际解析之后及整体返回前继续检查取消；已在途同步调用仍按原超时完成。本机制不解决[读取事务自动结束](../design/managed-tables.md#自动释放的目标与尚未闭合处)。

实际核对 Spark **4.0.1** [`RelationResolution.resolveRelation`](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/RelationResolution.scala) 的单次分析 relationCache、表名与时间版本键以及 `MultiInstanceRelation.newInstance`，并读取 `Analyzer.scala::AnalysisContext` 和 `DataSourceV2SQLSuite` 的 SPARK-41154 时间版本缓存反例。采用单请求准备复用、版本区分及关系引用身份独立的边界；差异是本项目继续使用按注册名保存的一份固定来源和原有冲突拒绝，不增加 Spark 跨版本关系能力或 JVM 缓存。失败与取消仍沿原规划调用链，未运行上游套件。

`plan_service` 的生产 helper 调用计数与编译断言覆盖普通/快照来源自连接、不同来源、Schema及全部快照字段冲突，并保留原读写规划取消场景；真实入口覆盖由 `cluster_service` 承担。调用次数减少不等于已测得准备延迟、物理 I/O 或端到端性能收益。

## 显式共享本地文件

直接文件注册入口已删除，旧参数明确拒绝。本地业务表也经 metastore 创建和[标准导入](../guides/tables/internal.md#批量-parquet-初始化)，表 Schema、身份及快照不在 Master 另存一份。Worker 直接读取受管固定文件；本地 warehouse 要求所有候选节点能访问同一规范路径，缺失或读取失败不跳过、不从 Master 下载。原始文件只作为导入作业的输入；普通 Writer 生成表拥有的新文件，布局保真模式的限制见同一 owner。

旧 Coordinator 输入 depot 和源文件 RPC 缓存不恢复。低层固定文件读取及页脚采集仍供导入、格式适配与隔离测试使用，不构成另一套目录。历史共享本地实验见[原 Q2 记录](../work-items/q2-shared-local-source-20261028.md)，不能作为已退役参数的操作指南。

来源执行边界核对固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [FileScanRDD.compute/readCurrentFile](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala) 与 [FileBasedDataSourceSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/FileBasedDataSourceSuite.scala) 的 ignoreMissingFiles 开关/文件删除场景。采用执行节点按固定文件描述打开存储、默认缺失失败及任务结束关闭读者的职责；lemo 使用固定 DuckDB Reader 和现有取消路径，不引入 Hadoop/JVM，不开放跳过缺失文件，也不迁移 Spark locality 调度。

## 固定读取上下文的生命周期核对

以下核对当前 PG、既有扫描和独立 Iceberg 服务的调用链；有效职责见[元信息设计](../design/metadata.md#固定读取与执行交接)，服务使用边界见[读取保护与回收](../guides/tables/internal.md#读取保护与回收)。静态调用链和已有测试断言不证明自动事务回收。

| 边界 | 已读取源码与结论 |
|---|---|
| PG 绑定 | [plan_adapter.c](../../modules/frontend/postgres/src/pg/plan_adapter.c) 的 `get_bindings` 对无缓存来源去重后调用 `lemo_pg_read_sources`，随后验证映射；有缓存种子则复核描述。[resident.c](../../modules/frontend/postgres/src/pg/resident.c) 的来源读取和映射 DDL 也使用 read_context，本地 Context 最后释放 |
| 执行刷新 | [pg_gateway.cpp](../../modules/frontend/postgres/src/pg_gateway.cpp) 的 `Session::refresh` 逐来源匹配 Schema、替换 snapshot；`execute` 随后提交。[cluster.cpp](../../modules/application/src/cluster.cpp) 的 read_context 回调逐名称调用 resolve，lower 又按固定 revision 解析；没有跨来源原子获取 |
| 规划匹配 | [query_preparation.cpp](../../modules/query/integration/src/query_preparation.cpp) 在 `ScopedQueryCompiler` 交接固定来源时核对表身份、目录修订号、元信息 URI 和快照 ID；[SourceSnapshot](../../modules/foundation/common/include/lemo/common/source_snapshot.hpp) 只有 table_id/catalog_revision/metadata_uri/snapshot_id，不含事务身份或释放能力 |
| 外部 Catalog 来源 | [scan.cpp](../../modules/query/table_access/src/scan.cpp) 的 `ScanPlanner::plan` 固定 CatalogSnapshot 后交给格式适配；受管内表走独立元信息读取作用域，不再解析旧自有快照。 |
| 独立 Iceberg pin | [service.cpp](../../modules/catalog/transaction/src/iceberg/service.cpp) 先 begin_read_transaction，再取得固定描述。默认调用 PlanFiles，Master 规划按[只读事务协议](metadata-service.md#单表只读事务协议)自行枚举固定 manifest。[sqlite_store.cpp](../../modules/catalog/metastore/src/iceberg/sqlite_store.cpp) 以 Catalog/transaction ID 持久记录事务与私有 pin 映射，提交/回滚原子更新终态与保护，is_pinned 只认可未释放记录，没有到期字段或自动回收 |
| 管理入口 | [metadata_rpc_client.cpp](../../modules/catalog/metastore/src/metadata_rpc_client.cpp) 提供 begin-read/commit-read/abort-read 事务管理调用；另提供 cancel-read 获取取消围栏；自动收尾由入口读取作用域承担 |
| resident 退出 | [metadata_read_scope.cpp](../../modules/query/integration/src/read/metadata_read_scope.cpp) 在获取前持久登记事务身份，以通用生命周期附件跟随编译与执行；本地退出且 Registry 确认所有精确 Worker 关闭后才结束 TM 事务。恢复不以 Registry 空或成员丢失作为退出证据；详细合同与验证边界统一见[可恢复读取作用域](../design/managed-tables.md#可恢复读取作用域) |

服务在事务登记后仍可能因 describe/PlanFiles 失败或回复丢失而无法返回。作用域保留每次已申请身份，规划失败使用持久取消围栏阻止迟到 Begin；结束回复丢失按原身份重放。未登记作用域的旧活跃事务保持保护。未审计 Hudi cleaner 或任意远程 Catalog 保留机制，不据此宣称通用来源自动回收。

### 描述与读取保护的机制依据

当前职责见[元信息设计](../design/managed-tables.md#自动释放的目标与尚未闭合处)。本次读取本机主 checkout 中固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `src/iceberg/table_metadata.cc::TableMetadataUtil::Read` 及 `src/iceberg/test/metadata_io_test.cc::ReadWriteMetadata`：读取指定 JSON 并解析 Schema/快照描述，不枚举其中 manifest。沿用现有 `InternalIcebergProvider::load`，通过 DescribeTable / DescribeTableVersion 分别描述当前与已绑定的历史版本；历史版本须属于目标表。没有新增 TM 状态、租约或回收机制，未运行上游测试。

同时读取固定 DuckDB 2.0.0 源码包的 `src/planner/binder/tableref/bind_table_function.cpp` 与 `test/api/capi/v1/capi_table_functions.cpp`：Binder 通过 table function 的 bind 回调取得列名/类型，计算回调独立。继续使用现有 Schema 代理，只对已验证的 analysis-only 模板放开执行文件集合要求；真实执行仍严格要求固定来源，未用假路径或伪造空源代替描述。

`SqliteStore` 继续是事务与私有保护的权威；入口持久作用域只保存交接责任。QueryService 使用通用附件，SourceSnapshot 和 Worker 不携带事务/pin 身份。不增加事务超时释放；内部表版本失效及快照文件 GC 见[持久维护合同](../design/managed-tables.md#内表快照过期与文件-gc)，不扩展到外部来源。


## 精确远端 Parquet 文件注册

HDFS/S3 精确原始文件通过标准文件导入作业初始化 metastore 内表；不提供 Master 表注册、目录 glob 或外部来源自动所有权转移。一次作业不混合 scheme，调用方保持导入期间源文件不可变；原输入没有因此获得事务快照。表成功提交后读取其拥有的文件和原生快照。

计划保存规范逻辑 URI，Worker 直接读存储。S3 使用固定 httpfs；HDFS 使用已配置的文件系统会话。各角色配置实际使用的存储后端，资格及限制见 [S3](../guides/storage/s3.md)、[HDFS](../guides/storage/hdfs.md#libhdfspp-默认读取后端)及[内表 warehouse](../guides/tables/internal.md)。不把临时读位置写成另一份元信息权威。

<a id="remote-parquet-column-statistics"></a>
## 远端 Parquet 列统计

格式层固定远端文件页脚采集器在已有 Schema、行数/字节和 row-group 读取后，复用 `modules/storage/formats/src/parquet.cpp` 中本地与远端共用的 `footer_columns` 的列统计解码与保守合并。采集器接收 FileIO 返回的字符串位置，不把 HDFS/S3 URI 当本地路径规范化；身份、配置、连接及取消仍归原适配层。不新增协议、执行阶段、Metastore 或业务数据扫描。

列块预算为每来源默认 10000，`inspect_parquet_objects` 的 `max_entries` 可取 `0..10000`，零跳过列统计，仍取得既有基础元数据与 row group。每个唯一文件只采集一次、只扣一次预算；重复 occurrence 的行数、字节和 NULL 数按袋累加，不能累加 NDV。全部 occurrence 指向同一不可变文件时保留该文件的 NDV 证据。预算耗尽、不完整或非法统计不把部分范围作为完整来源事实；缺统计、不支持类型及无限 DATE 等继续保持未知，不能伪造零值。

实际读取固定 DuckDB **2.0.0**（归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 `extension/parquet/parquet_metadata.cpp` 列块/NULL/精确标志输出、`parquet_statistics.cpp` 缺统计及 NULL 有效性处理，以及 `test/sql/copy/parquet/test_parquet_stats.test`。采用原页脚事实与缺项保持未知的边界；本项目仍只把受支持、完整且精确的整数/有限 DATE 范围交给现有原生来源注册，不迁移上游全部类型统计推导，未运行上游测试套件。

### 验证与测量边界

`scan_test` 对同一组真实 DuckDB Parquet 比较本地与远端 FileIO 发现的列值和证据，覆盖重复文件、NULL/空/单点、有限/无限 DATE、不支持范围的类型、预算不足及零预算；S3 夹具使用 PyArrow `write_statistics=False` 验证缺统计保持未知和未知统计下的合法计划。HDFS 互操作核对精确整数范围、重复输入 NULL 重数及停止后拒绝发现；原适配层继续负责文件身份变化、在途取消及清理。最终范围回归的 6 项检查见 `runs/remote-parquet-statistics-20261110/regression/report.json`，不据此声明任意外部服务或全部 SQL 已覆盖。

以下集群测量对应统计补齐、职责拆分前的制品，不作为本次拆分后制品的重测结果。独立 Linux Release 候选源码指纹 `5b4489365266a77d0af0c7ee26fc82a3363e19647848dfaebbcd691a36e7cd44` 在 193 主机以固定 SF10、相同资源、原生 HDFS 后端执行 Q3/Q18/Q75 的修改前/后及本地/HDFS 四组，每组预热一次、正式三次，共 48 次完整结果比较通过；53 个 HDFS 文件摘要逐一匹配本地固定清单。去掉来源 URI 差异后三条候选 HDFS 计划与原本地计划相同；本地前后计划相同。SQL 计时包含 PG 提交到完整消费，来源注册启动单独记录，结果统一写本轮专属 HDFS 前缀；未清共享缓存。

该短程观察的 HDFS 耗时中位数，Q3 为 0.808→0.900 秒、Q18 为 1.837→1.726 秒、Q75 为 2.438→2.540 秒；Q18 实际请求字节中位数约减少 19%，Q75 任务从 80 增至 82。统计事实对齐不保证优化器选出的计划更快，也不消除读取缓冲、动态过滤和共享存储负载波动。193 计算资源独占不等于 HDFS 三节点存储独占，三次正式样本不能外推普遍稳定收益；逐轮 trace、归因边界及先前夹具导出失败记录见 `runs/remote-parquet-statistics-20261110/performance-3/analysis.html`。

## 固定来源与范围交接

### 表与存储访问

| 模块 | 职责 | 使用边界 |
|---|---|---|
| TableFormat / 表适配 | 固定读取、扫描、Writer 约束、发布和结果确认；内部表交自有 transaction，外部按来源接入 | 按职责服务 frontend、master 和 Worker，外部来源不强制经内部 TX |
| Scan / Split | 将固定文件集合组织成合法读取范围 | master 生成源任务，Worker 执行分配范围 |
| FileIO | 持久存储访问、规范化对象身份及后端能力 | 按需服务表格式、计算及事务模块 |

frontend 获取编译所需 Schema、固定来源引用和规划属性，不要求编译前枚举全部文件。master 按已固定读取视图获取文件与 Split，不改读 latest。Split 策略可配置，文件、范围及格式边界分别表达，不将文件数绑定到 Worker 数；格式适配负责避免遗漏与重复。

完整文件可以组成一个逻辑扫描分区；组织任务时计入存储字节及每文件打开开销，大小未知的来源不能按零字节合并。文件大小只服务规划，不替代固定快照或对象版本的权威。大文件范围须由格式适配证明可独立读取，不能通过多任务重复全文件扫描模拟。Exchange 的桶数独立于扫描任务数。

同一查询的多个合法范围可在同一 Worker 上复用完整源文件副本，保持每个范围自己的读取任务和行袋。副本按固定来源身份、字节及查询隔离，有界准入、并发下载归并、消费持有和查询回收；不足时回退私有读取。该副本沿用查询期源文件不可变约定，不成为来源版本权威，也不替代选中 Shuffle 输出的摘要证明；首次下载仍可为完整文件。

扫描任务只携带 Worker 可访问的固定存储 URI、Schema 和范围。master 不发布业务输入文件或提供下载回退；Worker 缺失来源、无权限或读取失败均明确失败，不能跳过文件或改读另一份来源。共享本地部署须保证所有候选 Worker 在相同绝对路径访问同一不可变数据，S3/HDFS 保留原存储身份。

来源适配提供按规范文件/对象身份关联的逐文件统计，来自固定读取视图；远端对象规划不要求 master 使用本地文件系统探测。编译计划不夹带执行时文件清单或统计作为来源权威，master 在已固定读取视图中取得这些规划属性。

格式范围必须保留在查询内存中的执行图与派发任务中，运行期间的依赖修复核对范围而不重新取得 latest 或静默退回整文件。Parquet 可按连续行组对应的文件行号区间交接；Worker 在源读取关系上施加范围过滤并移除辅助列。辅助列名字冲突、不可分格式或规划元数据预算不足时保留完整文件任务。范围裁剪和底层网络传输粒度分别说明，不能以计算范围声称已经实现字节范围传输。

## 永久 Scan 到原 Task 输入的交接

[固定Scan provider](planning-kernel.md#native-read-analyzer-与固定-scan-的查询装配)保留不可变目录和原分片策略。新增[append_fixed_source_inputs](../../modules/query/plan/include/lemo/plan/source_inputs.hpp)原样提取Stage lowering的source_input：沿原输入向量offset追加、保留文件occurrence/URI、slice优先于fixed.rows、parquet_read_schema及typed empty，完整分片校验仍由调用方原owner负责。它不分配port或Task/Stage身份，不发现文件。旧physical_stages也调用同一helper，不复制第二套装配。异常仍沿原range.at/部分追加且未发布port的行为传播，失败编译不能发布Task。

[spark_native_scan](../../modules/engine/duckdb/tests/spark_scan_test.cpp)使用真实NativeFixedInputPartition到PlanInput，再消费生产StorageScanSession URI解析及原Task restore执行；支持的行组/packing/重复/empty/重放/取消仅是组件合同验证，未将RDD<DataChunk>当PhysicalRDDGraph别名，未接生产SparkPlan.execute或新调度路径。实际报告见[迁移路线图](../development/roadmap.md#spark-trunk-priority)。

规划图迁移分支已完整适配原spark_native_scan注册夹具：Scan/Table元数据以QualifiedNative PlanSchema持有、Boundary/BatchScanExec及真实NativeQueryTable/InputPartition走NodeFactory/Member，fixed/rowgroup/packing三split显式捕获原mode；纯native TaskComputation/文件范围/StorageScanSession继续沿原角色。原34处check、10处rejects及全部字符串预期保留，包含真实文件重复、行组/packing、快照/端口、Worker重放与取消/连接释放；未改数据路径或生产支持域。复现入口见[原注册夹具](../../modules/engine/duckdb/tests/spark_scan_test.cpp)；未执行新增独立审查，所述局部场景不构成完整生产链、数据布局或跨机恢复的验收。

