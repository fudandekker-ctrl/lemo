# 元信息服务：统一描述与内部 Iceberg 提供者

本文维护元信息服务的当前描述、固定读取、目录管理及受管表接口；对象职责见[元信息设计](../design/metadata.md)，事务与维护合同见[受管内表设计](../design/managed-tables.md)。外部 Iceberg/Hudi 元信息连接器见[外部目录](../guides/tables/external-catalog.md)，不能由接口存在推导外部分区数据读写、索引或通用事务能力。

## Catalog UT 发现的未闭合项

- **CAT-UT-SCHEMA-DEFAULT（Bug，L1，修复已实现、待运行验证）**：`SqliteStore::schema_clients(origin)` 的默认 `std::string_view{}` 原先通过空指针绑定为 SQL NULL，导致 `?=''` 不成立而漏查待确认记录。2026-12-13 按用户授权修正私有 `Statement::bind`：所有空文本视图以非空指针及长度 0 绑定，非空值仍保留显式字节长度和 `SQLITE_TRANSIENT`；不新增 NULL 语义、不改变表结构或事务协议。依据为 [SQLite bind 合同](https://www.sqlite.org/c3ref/bind_blob.html)：空指针表示 NULL，与长度为 0 的文本不同。新增 `DefaultAndExplicitEmptySchemaClientFiltersReturnOnlyPendingOriginReceipts` UT 源码，固定断言默认/两种显式空视图仅返回本 origin 未确认项、指定 operation 可读已确认项、其他 origin 隔离及确认后退出。用户明确禁止本轮编译/测试，因此修复及新增 UT 均未编译、未运行，不引用旧成功报告证明修复有效。原复现报告 `runs/test-runner/20261213T080012Z-a7a51e81` 仅用于问题依据；尚不关闭运行验证。
- **CAT-UT-AVRO-WRITER（Task，L2，待依赖/环境专项、未解决）**：本地受管 C++23 包 `697a0282896855c4ca199126` 下，原生验证缓存 UT 在 `ManifestWriter::MakeWriter → AvroWriter::Open → avro::Node::addName → std::map::lower_bound` 持续计算，30 秒超时；历史报告 `runs/test-runner/20261213T080554Z-908943c0`，采样 `runs/catalog-ut-goal/warehouse-timeout.sample.txt`。2026-12-13 只读核对包 identity、现有构建配方、Iceberg 固定提交 `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `manifest_writer.cc`、`avro_writer.cc`、`avro_schema_util.cc`、`avro_schema_test.cc`，以及 Avro 固定提交 `3a207fa6e87c535b95eafca4cf5a6ef524d77df2` 的 `NodeImpl.hh`、`NodeConcepts.hh`、CMake 配方和 `SchemaTests.cc`。采用的原生 schema/字段名索引和 manifest writer 路径保持不变；项目私有 snapshot 0 描述制品只缓存 DataFiles，不作为表 manifest 提交。源码表明 schema visitor 在打开输出流前执行，不能据此归因为数据 URI 网络访问；历史栈和静态配方仍不足以确认 ABI/标准库或库内原因。不修改共享依赖、上游算法或缓存策略，不把 fake codec UT 成功视作原生 Avro 验证。用户本轮禁止编译/测试，未重建、未复现、未关闭此项。重入条件：获准按正式 runner 使用原生 codec 最小场景，核对实际包/编译单元/标准库并取得区分根因的证据。

## 单表只读事务协议

`BeginReadTransaction` 的请求携带表、`transaction_id`、`revision` 和必需的 `expected_table_id`，另有可选的整数等值约束和 `snapshot_only`。返回的 `MetadataRead` 固定版本，响应的 `transaction_id` 是调用方事务身份。内部 pin ID 不出现在公共 C++ 值、RPC 消息或 CLI 参数中。

[客户端](../../modules/catalog/metastore/src/metadata_client_operations.hpp)收到非空预期表 ID 时直接使用。省略该参数时先调用 `DescribeTable` 取得表 ID。仅在描述返回 `NotFound` 或 `Unsupported` 时，客户端填入 `unresolved` 并继续发起获取，由服务端判定。其他描述错误直接返回。已经固定身份的调用方应传入原 ID，避免重新按名称解析。

调用方须先确认所有读取退出，再用 `CommitReadTransaction` 或 `AbortReadTransaction` 传入表和事务 ID 结束事务。`CancelReadAcquisition` 使用同一 `MetadataReadTransactionRequest`，可取消 active 获取，对未知获取也会原子登记 aborted 围栏并拒绝迟到的 Begin。同一 aborted 身份可幂等重放，表不匹配或已 committed 时拒绝。普通 Abort 对未知身份仍返回 `NotFound`。

文件列表响应的 `MetadataRead.file_bytes` 按文件顺序传递清单记录的存储字节。任一大小非正时省略整组，客户端遇到长度不匹配时忽略。文件计划缓存按相同顺序保留并计费，供已有小文件合并独立使用。

文件列表响应的可选字段 `MetadataRead.selected_file_rows` 为本次 `PlanFiles` 选中的数据文件按出现次数累计的记录数，未扣除残余过滤。枚举时沿用原有格式及删除文件检查。命中文件计划缓存时，文件列表和记录数使用同一版本、谓词及校验后的输入。已知空集返回零，负数、累加溢出、仅固定快照、未枚举文件的版本描述和旧服务响应均保持未知。该字段不进入写回执或事务持久化身份。规划侧的使用范围见[固定扫描统计](optimizer-statistics.md#catalyst-v2-source-statistics)。

<a id="manifest-column-costs"></a>
**已选文件的列统计。** 只有 `BeginReadTransaction` 响应使用 `MetadataRead.manifest_columns`（字段 16）。按字段 ID 返回选中文件合计的 NULL 数及可用的包含下界和上界。旧客户端可忽略，旧服务缺省时保持未知。客户端核对 Schema、行数、字段唯一性和类型范围。序列化后的响应超过 8 MiB 时撤去整组列统计，保留原文件列表和已有字段。请求、普通描述、写回执和持久事务记录均不依赖该字段。

[文件枚举](../../modules/catalog/transaction/src/iceberg/service.cpp)沿用 Iceberg C++ `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `IncludeColumnStats` 和 `PlanFilesStream`。该版本的 `PlanFiles` 对同一流调用 `ToVector`。这里逐个消费任务，在原有格式及删除文件检查后折叠已有指标，不另读数据页。Schema 超过 64 列不请求全列统计。单次折叠超过 65,536 个文件与列的组合时放弃全部列汇总。内部 NDV 身份校验可复用已有文件计划，未命中时不请求清单列统计，也不登记不含统计的替代计划。此预算限制汇总工作量，无法中途撤回已提交给 Iceberg 的清单投影。即使 Master 关闭 CBO，原请求也不携带该设置，Metadata 仍可能解码和回传指标。

[受管文件校验](../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)沿用写入时已读的 Parquet 页脚，把非分区 DATE 的有限日期范围写入 Iceberg 文件指标。与 iceberg-cpp 同版本的 `parquet_metrics.cc` 一样，按日期类型合并行组端点。这里要求覆盖每个可能有值的行组，跳过空行组和已知全 NULL 的行组。没有有效端点、部分缺失、倒置或含非有限日期时，省略该列的两个端点。日期分区仍须通过原有单值与有限性校验。旧清单不回填，读取时不补扫文件。

[汇总](../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)对每个非空文件要求该字段的 value count 与记录数相同。NULL 数完整才求和。各文件须提供类型、长度和次序合法的成对端点，确认全 NULL 的文件可跳过端点。部分文件缺失 NULL 数或范围时分别撤销该项。类型提升后宽度不符的端点保持未知。空集不生成列汇总。文件计划缓存优先保留文件列表，在原 512 KiB 准入预算内保留整组列统计，空间不足时命中只能返回原有信息。

启用 `LEMO_METADATA_IO_TRACE_ENABLED=1` 时，按 `operation_id` 对照 `manifest_columns` 的列数 `columns`、Protobuf 增量 `column_bytes` 和总大小 `response_bytes`，以及 `metadata_phase` 中的 `plan_files`。登记时的 `manifest_column_cache_bytes` 只计汇总向量的元素容量，零也可能表示计划未登记。重复登记量不代表常驻内存，响应大小不含传输帧。

事务状态为 active/committed/aborted。开始重放只确认原活跃快照；同终态结束重放幂等，冲突终态和终态身份复用拒绝。TM 持久事务与 pin 映射，结束事务时原子解除自己的保护；未增加自动过期。执行适配以持久作用域对接通用执行生命周期，确认本地和精确 Worker 参与者退出后自动结束；来源适配和管理入口调用事务 API，计算角色只接收固定来源描述。完整生命周期由[元信息设计](../design/metadata.md#描述版本与读取持有)维护。

Master 在[创建读取作用域](../../modules/query/integration/src/read/metadata_read_scope.cpp)时，在管理器锁内预留随机身份。cluster 的日志位于 Catalog 的 `data/read-scopes/`。Master 通过 `ReadScopeGeneration` 和 `ClaimReadScopes` 比较并替换原启动代次，`LoadReadScope` 逐个取回旧记录。`SaveReadScope` 持久化结构化记录，校验代次、更新序号、来源和参与者身份及终态单调性。同一序号只能重放同一内容。TM 确认所有来源收尾后才用原代次及最终序号调用 `ForgetReadScope`。创建时不单独写入空日志。每次获取前先同步保存包含本次事务 ID、表身份和版本的恢复日志，保存失败时不发送对应的 `BeginReadTransaction`。cluster 在写日志回执未知时重试原序号，随后继续收尾。local 从未成功保存的作用域直接回收。执行身份绑定、参与 Worker 登记和远端退出确认仍分别保存。本地退出和结束意图按[读取作用域的收尾顺序](../design/managed-tables.md)保存。重启时继续处理已有日志，包括旧版空日志。

Master 可通过 `--query-iceberg-scan-planner master --master-extension-directory <扩展目录>` 为受管表的普通只读扫描请求 `snapshot_only`。Metastore 固定快照并返回事务身份、目录表身份、元信息 URI、revision、快照 ID、Schema 和 `pinned_iceberg_uuid`。Master 读取该版本的 manifest list 和 manifest，把其中的文件路径及字节数交给现有 Split 打包。HDFS/S3 模式要求 Master 能通过配置的对应 FileIO 读取这些元信息文件。扩展目录须包含 Avro 扩展。

默认 `--query-iceberg-scan-planner metadata` 由 Metastore 返回文件列表。Master 规划模式支持[静态谓词及广播分区裁剪](scan-planning.md#受管-iceberg-分区裁剪)。写入和文件重写由 Metastore 选文件。旧服务返回的文件列表仍可使用，空表的 snapshot-only 回执也包含 `pinned_iceberg_uuid`。读事务持有期间覆盖 Master 规划及 Worker 执行。 Master 枚举达到元信息、manifest 或文件预算时，重放同一个读事务获取 Metastore 文件列表，校验返回的快照和 Schema，沿保守路径执行。

<a id="managed-ndv"></a>
## 受管表 NDV 派生缓存

[Service](../../modules/catalog/transaction/src/iceberg/service.cpp) 的内部方法 `publish_ndv` 和 `lookup_ndv` 仅供受管 Iceberg 表使用。调用方须持有活动读取事务，提供完成的、无过滤的整表 BIGINT 统计。来源用表 ID，版本用不可变 metadata 路径，覆盖标识为 `whole-table`，算法为 `approx_count_distinct`，另需提供匹配的算法版本。服务重新枚举当前表头对应的完整读取，可走已有文件计划复用。它核对快照、修订、Schema、字段 ID 与类型、文件出现顺序及记录数。只固定快照、行数未知、删减文件或历史版本均不能命中。文件与行数证据无法证明表达式未过滤数据，采集方仍负责核对有效任务和无残余过滤。

[SqliteStore](../../modules/catalog/metastore/src/iceberg/sqlite_store.cpp) 启动时在现有目录库创建整表缓存 `ice_ndv`、文件缓存 `ice_file_ndv` 以及各自的表头变更、删除触发器。整表存当前版本的近似数、NULL 数及校验身份。文件另存可选的 DuckDB HLL 寄存器和摘要，不写入 Iceberg 元数据或数据文件。持久记录按目录、表 ID、字段 ID 和算法版本区分，文件缓存还包括清单内的完整路径。新读取事务能复用相同表头的记录，已结束的事务不能读取或发布。

- 发布沿用 `BEGIN IMMEDIATE`，在同一事务核对活动读取、未释放的 pin 和当前表头。相同结果可以重放，同一输入的冲突结果被拒绝。只有提交成功的记录对其他连接可见。提交结果不确定时按原身份重读或重放。
- 表头变更和删表在原事务内删除对应表的缓存。提交回滚同时恢复旧统计。仅变更 Schema 或维护元数据也会失效。空操作未变更表头时保留统计。仍可读取历史快照的数据，但不复用旧缓存。
- 缺失、类型错误或超界计数返回未命中。底层 I/O 错误沿现有元信息错误路径上报。返回的数值仅供成本估算，不能当作精确值、分区上界或剪枝依据。

内部 `Service::plan_ndv` 接收同一份读取、算法版本、列需求和单次预算。默认关闭。只有 `Collect` 携带待采集的字段 ID。SQLite 按发布唯一键探测，同时校验活动读取和缓存内容。已结束的读取不能触发采集。占键但内容不可用时跳过该列，避免重新计算后无法插入。不自动修复损坏的计数。决策只读，不预留任务，也不替代发布时的事务校验。

[Metadata 协议](../../modules/catalog/protocol/transport_catalog_commit.proto.inc)在内部控制通道提供四个 NDV 调用。各自传递原 `MetadataRead`，包含完整有序文件列表，请求上限 8 MiB。超限失败，不截断文件，不能拆成多次局部发布。调用方负责维护读事务和退出时的参与者排空，四个调用都不创建或结束 pin。

`BeginReadTransaction` 的内部响应可用 `MetadataRead.whole_table_ndv_absent`（字段 15）提示整表 NDV 缓存为空。服务在取得文件和行数后按目录和表 ID 探测 `ice_ndv` 主键前缀，文件计划复用时也重新探测。仅当没有整表记录且带提示的响应不超过 8 MiB 时返回真。超出时只省略提示，保留完整文件列表。存在任意版本或损坏记录、无法探测、旧响应缺字段时均沿用正常查询。提示不随文件计划缓存，不进入回执、后续请求或持久化身份。它不证明文件级缓存为空，也不影响采集和发布。

- `LookupNdv` 按算法版本与 1–64 个不重复 BIGINT 字段 ID 批量读取。一次重建完整输入，逐列复查活动事务、当前表头和字段证据。读取失效时整批返回 `current=false`，不保留部分命中。有效输入仅返回命中列的非空数和估计值，显式零与缺失分开。未命中、版本不匹配或损坏不返回该列。客户端拒绝身份越界、重复列、缺失计数和不一致计数。该调用只读。
- `LookupNdv.file_field` 可指定本批的一个字段，额外返回按清单顺序排列的逐文件行数、可选非空数与估计值，或占键不可用标记。文件模式限定 1–64 个不重复文件。服务从当前 Iceberg 快照重建完整列表，绕过不含逐文件行数的文件计划缓存。客户端核对文件数量、行数总和和各项计数。旧服务缺少明细时本次观测回退。
- `LookupNdv` 与 `PublishFileNdv` 的文件项使用可选 `hll_p10`，最多 64 份各 1,024 字节的寄存器。[SQLite](../../modules/catalog/metastore/src/iceberg/sqlite_store.cpp) 启动时为旧表增加可空的 BLOB 和 SHA-256 摘要列。采集端用同一份状态计算标量。Metadata 不加载 DuckDB，只校验形状、空值语义、摘要和原始计数。消费端重新计算并核对标量，不一致时回退且不覆盖冲突记录。状态缺失或摘要校验失败只撤销合并资格，标量仍可用于单文件。支持状态的服务用 `refill_hll_p10` 标记需补采的旧值，旧服务未标记时不反复扫描。按需补采与原值的计数必须相同，状态冲突拒绝，补写和版本校验共用原事务。算法与回退见 [N10](optimizer-statistics.md#ndv-packed)。
- `PublishFileNdv` 使用独立方法，避免旧服务忽略文件标识而误写整表缓存。携带完整读取、单列统计及从零起算的文件下标。服务只按重新验证的清单取路径、按该文件的记录数验收。空路径、重复路径、越界下标、删减清单或过期读取均拒绝。每个文件独立提交，已完成的其他文件在同一版本下可继续复用。
- `PlanNdv` 接收读取、版本、启用标记、行数和文件数预算、两组字段 ID，返回原因枚举和单一字段 ID。客户端拒绝未知原因和未请求的选列。
- `PublishNdv` 仅供受信任的整表采集器提交单列 BIGINT 的 `approx_count_distinct`。请求携带同一读取、版本和字段 ID。总数、非空数和估计值均要求显式出现，包括零。服务用前两项求 NULL 数，恢复固定算法与覆盖身份，再执行 N05 校验。读取证据来自目录，统计值来自受信任的执行方。服务不重跑聚合，也不根据之前的决策授权写入。取消在进入存储事务前复核，已进入提交的完整结果可能与取消或响应丢失并发，按原版本重新探测或重放。

后台整表维护使用 `PlanNdv` 和 `PublishNdv`，文件维护使用 `LookupNdv` 和 `PublishFileNdv`。规划观测只用 `LookupNdv`，默认关闭。跨引擎文件共享、维护预算及规划消费见 [NDV 进度台账](optimizer-statistics.md#ndv)。

## 类型化服务接口

[Metadata 服务](../../modules/catalog/protocol/transport_catalog_commit.proto.inc)为目录管理、描述、固定读取和事务分别声明 gRPC 方法与结构化消息。它与[旧 Catalog 服务](modules.md#元信息服务的目录与对象访问)使用不同的服务路径和客户端。`DescribeCatalog` 和 `DescribeTable` 返回完整描述，C++ 的基础方法从同一响应提取基础信息，`describe_catalog_v2` 和 `describe_table_v2` 保留完整描述。CLI 的 `describe-v2` 选择本地输出格式，网络上没有 `LEMO_METADATA 1/2` 文本协议。

`DescribeTableVersion` 按明确元信息 URI 返回已登记表版本的完整描述，拒绝空 URI 和其他表的版本。`DescribeLayout` 按明确元信息 URI 读取布局。按版本推导类型要求客户端与元信息服务配套更新。描述会校验名称、集合数量、Schema 和布局，不扫描 manifest 或数据文件，也不建立读取 pin。

`LoadView` 返回视图元数据文档，`LoadCurrentView` 返回当前版本的类型化 Schema 和 SQL 表示，两者都按目录中当前视图头读取并拒绝挂接目录。`CommitViewDefinition` 仅向受管目录发布。替换需要预期的视图身份和旧元数据位置。提交结果未知时先重读确认，见[持久视图元数据发布](../design/metadata.md#持久视图元数据发布)。

[命令入口](../../modules/application/src/metadata_cli.cpp)在本地解析 `metadata-rpc` 命令，再发起类型化调用。旧 `metadata-resume`、`metadata-abort` 和 `metadata-reclaim` 在读文件和发 RPC 前拒绝。受管 SQL 的 cluster 写入在 Begin 和 Seal 前分别通过 `SaveWriteHandoff` 保存请求和完整选中清单，`LoadWriteHandoff` 按原 operation 读取。自动合并的 `SavePendingRewrite`、`LoadPendingRewrite`、`ForgetPendingRewrite` 复用读取日志的 Master 代次。local 保留原 Master 目录。两种模式使用 `metadata-resume-job`、`metadata-abort-job` 和 `metadata-reclaim-job`。前提与原身份校验见[Iceberg 指南](../guides/tables/internal.md#pg-写入的持久交接与恢复)。

客户端按[传输状态映射](protocols/transport.md#服务与消息)还原领域错误。`PermissionDenied` 表示请求被拒绝，不能据此推断已实现认证。

`RecordWriteAttempt` 供 Master 的内表写入入口调用。派发登记携带原写请求、规范 URI 和 Worker 注册身份。只有调度器明确收到上一 Worker 未接纳时才可按原身份改派。关闭确认必须匹配登记，并记录大小与摘要。Seal 在同一事务中固定胜者并登记已关闭的落选文件，迟到关闭确认按持久裁决处理。分区表以整个 Attempt 的规范命名空间登记，完整关闭清单在单个事务中确认。Seal 校验文件组与确认清单一致。见[写入交接与恢复](../guides/tables/internal.md#pg-写入的持久交接与恢复)。

受管 HDFS 上传通过 `RegisterAttemptUploads` 登记已派发 Attempt 的根 URI、Worker 注册身份和逐文件字节指纹。分区上传可登记多个连续编号的文件，未分区原生上传只能登记与根 URI 相同的单个文件。分布式部署时，Master 配置的元信息 RPC 地址需要对 Worker 可达。原生 CREATE 成功后，Worker 先调用 `BindAttemptUploadInode` 再发送数据。单文件关闭回执在同一事务中核对 inode 绑定和原登记指纹，并将候选交给既有胜负处理。未知关闭的落选候选进入持久核验流程。

受管 S3 的单文件和分区上传都必须在 PUT 前通过 `RegisterAttemptUploads` 登记逐文件清单。关闭时核对完整清单、大小和摘要，无需 HDFS inode。HDFS 写入后端配置不参与 S3 上传登记和 Worker 准入。元信息与 Parquet 位于独占未版本化前缀，HEAD/条件 Range 固定对象身份，GC 使用条件 DELETE。限制及凭证/端点要求统一见[S3 warehouse](../guides/tables/internal.md#s3-内表-warehouse)。

## 内表维护接口

`PreviewExpiration(MetadataExpirationRequest)` 返回当前 metadata URI 和拟过期 snapshot ID，不建立 pin、不提交。`ExpireSnapshots` 接收表、operation、expected_metadata、older_than_ms、retain_last、retain_metadata；服务持久登记后返回，不等待清理。`MaintenanceStatus` 按表及原 operation 查询 state/metadata/error。请求身份和基准不可更换，快照选择及 CAS 使用固定原生 Iceberg；客户端与服务生成协议需配套更新。

维护状态和恢复、旧版本准入与提交回执边界统一见[元信息设计](../design/managed-tables.md#内表快照过期与文件-gc)，命令见[Iceberg 指南](../guides/tables/internal.md#内表快照过期与持久-gc)。这些接口只针对受管内部表，不授予外部连接器删除权。

## 内表删除接口

DropTable 接收表、operation、expected_table_id、expected_metadata 和显式 retain/purge；返回 operation、旧 table_id、metadata、mode、state、error。DropTableStatus 只按原 operation 查询，不经当前同名表。原生非 purge 删表、名称解除、删除锚点与管理回执在同一 SQLite 事务提交；文件清理独立恢复。接口仅对受管内表开放。

BeginReadTransaction 请求新增 expected_table_id；生产执行从固定来源传递，管理 helper 未显式提供时先查询当前描述。新服务拒绝缺少预期身份的原始获取请求，客户端与服务需配套升级。读取私有身份按 transaction ID 保存，旧获取重放/结束不依赖活动表头；原日志缺少身份且无法唯一回填时保守阻止删除。详细恢复合同见[内表删除](../design/managed-tables.md#内表删除与同名重建)，命令见[内表指南](../guides/tables/internal.md#内表删除与文件保留)。

## 描述与能力

外部 Iceberg 的 BeginReadTransaction 使用已绑定的挂载 ID 与来源 UUID 组合、正 revision 和请求 ID。服务复制挂载后在锁外读取精确版本并返回文件清单，调用方同时核对完整元信息 URI 和原生 snapshot。此响应不创建持久读取，不能对它调用内表完成接口。外部扫描没有持久保护期，文件保留由来源负责。受管表原有的获取、结束和恢复语义保持。

Catalog 描述在旧信息之外增加 `kind` 和操作能力名称。内部提供者类别为 internal，底层类型仍是 `sqlite-iceberg`；新增外部提供者类别为 external，类型见[外部目录](../guides/tables/external-catalog.md)。旧 managed 标志只表达已有写入管理归属，不代表挂接了第三方连接器。

表描述包含旧表描述、来源身份（原生 Iceberg table UUID，与目录 table ID 分开）、不可变定义版本（元信息 URI）、默认规格 ID、全部历史 PartitionSpec，以及每个字段的 source_id、field_id、name 和 canonical transform（如 `bucket[32]`）。Schema 和布局从同一元信息文件读取，不在目录数据库重复保存。

`table.describe` 和 `layout.describe` 分别表示可获取表描述和布局。受管表的[描述接口](../../modules/catalog/metastore/src/iceberg/provider_description.hpp)只列这两项，实际读取由受管事务授权。[外部目录](../../modules/catalog/metastore/src/external_catalog.cpp)对 Iceberg v2 另列 `table.scan`，文件能否读取仍取决于[固定快照规划与文件校验](../guides/tables/external-catalog.md#固定读取边界)。Hudi 不声明扫描能力。上述标志均不授予外部写入权限。

Catalog 能力列举目录操作，`empty`、`unpartitioned-v2` 等后缀表达约束，现有管理的其他拒绝条件仍生效。

未知变换字符串可以保真描述，不由协议解释或转成计算哈希。公开描述支持 BIGINT、INTEGER、BOOLEAN、VARCHAR、DATE、DECIMAL（精度不超过 38）、TIMESTAMP、TIMESTAMPTZ、BLOB、FLOAT、DOUBLE、TIME、UUID，其他类型明确返回 Unsupported。受管固定读取要求 Iceberg v2 及唯一分区规格，可使用无分区、受支持的单列 identity，或基于 TIMESTAMP/TIMESTAMPTZ 的单列 day。数据文件使用 Parquet，delete files 拒绝。标准内表 PG 写入及持久恢复入口见[Iceberg 指南](../guides/tables/internal.md#pg-写入的持久交接与恢复)，不改变外部 provider 的只读边界。

CLI：

```sh
./build/test-runner/lemo metadata-catalog HOST:PORT describe-v2 local
./build/test-runner/lemo metadata-describe-v2 HOST:PORT local.default.orders
```

输出为对应 v2 类型的编码；旧 describe 命令输出不变。

## 旧 Catalog 数据处理

首段未迁移原数据库结构；外部目录增量新增 external_catalogs 挂接表，并复用全局管理回执，不修改既有内部表头、Schema 存储或事务记录。不合并或改名已有 Catalog，不重写表 ID、warehouse、元信息入口、管理回执、提交记录或读取 pin。多个旧本地 Catalog 继续作为相互隔离的内部管理目录使用，旧 create/rename/drop 行为保留。空数据库仍按既有规则创建 local；“只有一个内置 InternalCatalog”是后续显式迁移目标，本次不强制实施。

旧 managed=false 行保留原值及旧接口 ownership 输出，v2 不把它误报为已经实现的外部连接器。更早一套带 tables/snapshots/write_intents 的 legacy 数据库仍按既有启动检查拒绝，文件保留，需显式迁移；本段不自动转换。

## 模块边界

- [CatalogProvider](../../modules/catalog/metastore/include/lemo/catalog/provider.hpp) 提供来源无关的目录、Namespace 和表访问接口，不包含事务 API。
- [MetadataClient](../../modules/catalog/metastore/src/metadata_rpc_client.cpp) 通过[客户端操作实现](../../modules/catalog/metastore/src/metadata_client_operations.hpp)调用具体 RPC 并转换错误。[metadata_wire.cpp](../../modules/catalog/metastore/src/metadata_wire.cpp) 负责 C++ 值与 Protobuf 的转换。
- [目录管理器](../../modules/catalog/metastore/src/catalog_manager.cpp) 维护目录身份、SQLite 管理回执和恢复。
- [内部 Iceberg provider](../../modules/catalog/metastore/src/iceberg/provider.cpp) 负责对象访问、详细定义加载及 Schema/布局映射。每个实例为表描述和布局保留至多一条启用 `query_only` 的 SQLite 连接。目录 ID 相同且连接空闲时复用，仍有调用方持有或目录切换时另开连接。每次请求仍按名称解析当前目录和表身份，核对指定版本或读取当前表头，重新读取对应的元信息文件。写入、读事务和描述期间的文件保护沿用各自原有路径。
- [Iceberg Service](../../modules/catalog/transaction/src/iceberg/service.cpp) 实现 `Metadata` RPC，负责共享锁、原生文件 IO 和读取、事务请求，将管理及描述委托给目录路由和提供者。获取和结束读取保护可[分别复用专用的空闲连接](../design/metadata.md#metadata-read-initialization)，每次仍按原协议独立校验事务身份和状态。IO 由组装层注入，不让公共目录层依赖事务实现。

[运行时与构建目标](modules.md#iceberg-cpp-独立构建)说明独立进程和 standalone 如何组装同一 Service 与 NetworkServer，以及客户端与服务的工具链边界。

## 验证边界

下列测试源码分别覆盖客户端、值转换和服务运行时。实际通过范围以对应制品的运行报告为准。

| 注册项 | 核查内容 |
|---|---|
| [metadata_client_unit](../../modules/catalog/metastore/tests/metadata_client_test.cpp) | 通过 FakeRpc 检查方法选择、预期表身份补全、取消传递与错误映射 |
| [metadata_wire_unit](../../modules/catalog/metastore/tests/metadata_wire_test.cpp) | 检查字段身份、历史布局、能力顺序、可选计数和读取专用统计 |
| [metadata_runtime](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp) | 检查多 Catalog 隔离、重启和重放、固定版本描述无读取 pin、历史布局、bucket 参数、未知变换保真及畸形规格拒绝 |

布局检查使用独立元信息夹具。受管分区读写和 `iceberg_store` 的提交验证见[内表指南](../guides/tables/internal.md#验证入口与范围)。


## 写入状态与操作回执

[TM 的写入处理](../../modules/catalog/transaction/src/iceberg/service.cpp)区分只读查询和事务对账。读取 PG 写入结果用 `LookupWriteReceipt`。管理接口 `WriteStatus` 可在核对原子回执后调整未发布操作的状态。`ReclaimWrite` 包含放弃写入的步骤，不能用于探测提交结果。各调用的前提见[提交状态核对](../design/managed-tables.md#managed-write-reconciliation)。

COW DELETE 的 `MetadataWrite.cow_delete` 携带固定 Schema 中的 BIGINT 字段 ID 和等值常量。外层 Schema ID 为拒绝值，实际 ID 使用独立字段。选中文件必须是固定候选集合的保留行输出。TM 按基准快照重新确定被替换文件，校验并发历史后，通过原生文件覆盖提交。实际删除数与表头发布或零匹配回执同一 SQLite 事务持久化。

COW UPDATE 使用同一文件替换协议，另带 `cow_update` 和每个选中文件的 `matched_rows`。TM 核对匹配计数不超过文件行数、重写前后总行数一致，将实际匹配数与原子提交回执一起保存。

行增量请求的 `row_delta` 带 DELETE／UPDATE／MERGE 命令、固定基准快照和 Schema ID。RPC 将外层旧 Schema ID 置为 -1，使旧服务拒绝新请求。选中清单通过 `position_delete` 区分位置删除文件，记录规范排序且互异的被引用数据文件路径。旧请求与数据文件清单保留原编码。PG 回执作用域标记仍放在持久请求开头。写入分支通过固定快照验证文件路径、行号和分区，并将两类文件分别交给 Iceberg RowDelta。提交明确返回冲突且无原子回执时，沿现有状态机终止写入并登记清理。生产写入入口仍拒绝行增量请求，待读取侧和 Worker 写入接通。

`LookupWriteReceipt` 是受信任 Master 使用的只读 RPC。仅识别由 PG frontend 派生且在 `MetadataWrite.pg_receipt` 中声明的操作；该标记随不可变原请求一起持久化。TM 在一个 SQLite 读取快照中取得登记状态与提交记录。已提交状态返回原表身份、metadata、revision 和行数。行数优先取持久化的删除或更新命中计数，其余取选中集合总行数。未登记返回 `unknown`。此 RPC 不执行 `WriteStatus` 的内部对账，也不规划文件、获取 pin 或启动提交。

`CommitWrite` 沿用 MetadataRead 消息承载已提交版本描述，`transaction_id` 与 `files` 为空；成功提交及原操作回执重放不启动读取事务、不规划全表文件。只有 `BeginReadTransaction` 返回可执行的固定文件集合。两者不得因复用消息载体而复用扫描或 pin 生命周期。

## 内表 Schema 更新接口

`AddNullableColumn(MetadataAddColumnRequest) → MetadataRead`、`SchemaChangeStatus(...) → Ack`、`AbortSchemaChange(...) → Ack` 共享不可变请求：table、operation、expected_table_id、expected_metadata、expected_schema_id、column_name、column_type。受管 Catalog 声明 `table.schema.add-nullable.unpartitioned-v2`。列固定 optional，原生分配 ID，无默认值。相同 operation 参数变化返回 Conflict；成功重放返回原结果，状态/放弃不创建新操作。范围及 CLI 见[新增列指南](../guides/tables/internal.md#新增顶层可空列)，恢复及保护根见[设计](../design/managed-tables.md#内表新增可空列)。

## SQL Schema 控制与客户端投影

Metadata/Cluster `SchemaControl` 使用同一有界 protobuf 请求，action 仅 prepare/commit/recover/list/ack；携带 principal、注册 source、origin、mapping UUID、operation、稳定表 ID 和新增列，Metadata table 由入口解析注入。响应为 operation/mapping/source、原生操作状态、固定基准与提交结果；Cluster 使用已有 ResultError。最大请求/回复1MiB，每次最多1000项。每 origin 的未确认信封按基准/请求/预计结果及信封开销计入512KiB预算；准备时原子拒绝超额请求，已有操作仍能枚举和恢复，不通过无限积压破坏回复预算。
同一控制协议的 `drop_table` 请求使用 `drop` 回执。prepare 保存固定表 ID、表头、来源及映射身份，commit 复用既有 DropTable 发布，recover 原子判定已提交或终止，ack 只结束 PG 同步工作。普通管理接口不能提交已由 SQL 保留的 operation。DROP 回复及恢复不读取旧表文件，与 ADD COLUMN 共用未确认请求预算。


`ice_schema_clients` 与已有 intent 原子登记，只保存不可变请求和派生恢复信封、应用确认。recover 不重执行未提交 SQL：未发布操作串行 abort，已发布操作返回原结果。list 仅返回该 origin 未确认记录，ack 仅允许原生终态；确认投影流程不改变业务提交结果。PG 映射 UUID 和本地回执由 PG 控制目录持久保存，实际行为及边界见[SQL 设计](../design/managed-tables.md#sql-新增可空列与-pg-映射恢复)。

SQL CREATE 的 `create` 字段携带 PG namespace/owner 恢复身份与规范列定义。prepare 持久登记原生建表 intent，commit 复用同一目录发布与回执，recover 串行确认并终止未发布操作或返回原建表结果。配置的目标 namespace 必须已存在。

[SchemaControl](../../modules/catalog/transaction/src/iceberg/service.cpp) 的 `prepare-partition-spec` 使用 `create.partition_fields` 传递有序字段。至少一个字段，最多与表列数相同，不能同时使用 `identity_partition_source` 或 `day_partition_source`。普通 `prepare` 和 `prepare-day` 不接收这个列表。规格和写入限制见[多字段分区](../design/managed-tables.md#固定规格的多字段分区)。

手动文件合并复用 `MetadataWrite` 的 Begin/Seal/Commit，`rewrite_files` 携带固定输入文件路径，无分区表用 `rewrite_schema_id` 携带基准 Schema ID，分区表用 `rewrite_partition` 携带显式值及基准 Schema ID，同时将旧字段置为 -1，使旧服务拒绝该请求。提交按原操作返回回执。

`PreviewRewrite` 接收受管表及显式 BIGINT 分区值，返回固定基准绑定和候选路径、字节数、行数。空候选表示当前分区没有符合限制的合并组。预览不登记写入、不建立读取事务。

`GetRewriteOperation` 和 `ResumeRewriteOperation` 接收受管表及单分区合并 operation ID。查找只匹配原操作记录。恢复只在 ready 或 committing 接续原提交；终态返回原回执或冲突原因，preparing 返回原状态。

`AbortUnsealedRewrite` 携带原分区合并写入请求，由调用方先确认旧计算退出。TM 在表级锁内匹配操作身份，裁决 preparing；若未登记则按原完整请求记录 aborted，封住迟到的 BeginWrite。其他已登记状态直接返回，已封存输出仍可恢复。

### 类型化分区覆盖范围

`MetadataWrite.partition_values_overwrite` 与旧单值/集合覆盖、COW 和文件重写载荷互斥。外层 `schema_id=-1`，真实 Schema ID、源字段 ID 和值集合放在新载荷内，旧服务不能忽略新字段后执行全表覆盖。值采用 Iceberg binary single-value serialization，字段存在性区分 NULL 与空 bytes。TM 根据固定规格核对源字段及逻辑值类型。identity 使用源类型，并核对 TIME 日内范围、DECIMAL 精度及规范编码。day 使用 DATE，并核对对应的整日区间可由有限时间戳表达。TM 验证每个非空 Parquet 的分区属于选定集合。范围随 operation 持久保存，值排序不影响重放身份。提交、冲突、无变化回执与恢复见[显式分区覆盖设计](../design/managed-tables.md#显式分区覆盖)。

固定 MetadataRead 可携带 `storage_schema`（字段12），MetadataTableInfo 同样在字段11描述它，仅在实际原生物理 Schema 不同于既有窄整数默认映射时设置；当前用于声明 long 存储的逻辑 TIME。它与逻辑 Schema 派生自同一固定版本，不构成第二份目录权威。文本观察/恢复记法在必要时以前缀 `physical_schema <Schema>` 保存该字段，旧无前缀记法仍可读取。该字段未提供时继续使用既有标准 TIME 或整数映射，不能把普通 TIME 文件当作整数文件读取。写入服务从固定目标原生 Schema 验收文件，不信任客户端另行声明存储类型。
