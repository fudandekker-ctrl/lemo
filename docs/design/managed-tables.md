# 受管 Iceberg 内表：事务、恢复与维护

内表默认数据文件格式为 Parquet；标准建表入口显式持久化数据及 delete 文件的 Parquet 默认属性。目录、Schema、快照与提交状态由 metastore／事务层统一管理，测试初始化复用内表入口，不自行生成另一套权威元信息。


本文维护标准 Iceberg 内表的固定读取持有、写入交接、提交确认、恢复、Schema 与回收合同。对象与目录管理归[元信息设计](metadata.md)，精确 RPC 归[服务参考](../reference/metadata-service.md)，操作入口归[内部表指南](../guides/tables/internal.md)。内部表仅采用受管 Iceberg；旧自有格式的入口、读取、写入与恢复已移除，不迁移旧数据或操作日志。

## 内表逻辑类型与 Parquet 存储类型

内表 Schema 保留 TINYINT、SMALLINT、UTINYINT、USMALLINT、UINTEGER、UBIGINT 的逻辑域。标准 Iceberg 存储类型分别使用 int、int、int、int、long、decimal(20,0)。字段 ID、名称和可空性仍取自同一个版本化 Iceberg Schema；适配字段的标准 `doc` 属性保留 `lemo.logical-type.v1:<SQL类型>` 标记，不另建 Schema 权威。普通文档不改变类型；未知保留标记版本或与物理类型不匹配的标记拒绝解析。外部引擎看到标准物理类型，不能据此推断 Lemo 的窄整数约束。现有 PG DDL 的 SMALLINT→INTEGER 规范化仍保持原行为。

Worker 仅在受管表输出端使用 DuckDB 原生向量转换生成上述物理类型，NULL 和批次边界不变；Shuffle 类型不因此改变。固定读取同时携带逻辑 Schema 和由其推导的物理字段映射，先校验文件真实类型，再由 DuckDB 原生 Parquet 字段 ID 读取及转换恢复逻辑域。事务服务按物理类型验收 footer，并要求适配整数的完整 NULL/上下界证据，拒绝超出逻辑域的候选文件；没有在服务中实现逐行转换。此适配不扩展 identity 分区源类型的准入范围。

依据固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `SchemaField` 文档所有权、`json_serde.cc` Schema 文档序列化与 `schema_json_test.cc` 标准类型往返，以及 DuckDB v2.0.0 `MultiFileReader::FinalizeChunk` 和 `VectorOperations::DefaultCast` 的原生字段转换。保留标记及逻辑域验收是 Lemo 的适配，上游不解释该标记；未运行上游测试。项目验证须分别覆盖元信息往返、物理读取、Worker 输出和非法范围拒绝，不以模型 helper 往返代替执行验证。

新建表的非分区 TIME 数据列使用标准 Iceberg long/Parquet BIGINT 保存微秒，并以同一字段的 `lemo.logical-type.v1:TIME` 标记恢复逻辑 TIME，允许 `[00:00:00,24:00:00]`。TIME identity 分区源仍使用标准 Iceberg TIME，保持原生 `[00:00:00,24:00:00)` 域及分区合同；已有标准 TIME 字段也保留其实际存储类型。新增可空 TIME 列采用 long 存储。metastore 从固定版本原生 Schema 同时派生逻辑及实际物理 Schema，读写端不凭逻辑类型猜测旧表的存储。

TIME 与整数微秒之间复用 DuckDB v2.0.0 `Vector::Reinterpret`，保持字典、NULL 和批次引用；读取在原生 Parquet 字段 ID 扫描后插入具名私有向量适配，名称绑定在引擎计划复制/恢复后仍保留；普通 SQL cast 的绑定不会替换它。该适配只用于明确的表存储边界，不注册通用 SQL BIGINT/TIME 转换，不增加逐值序列化器。已读固定上游 `vector.cpp::CheckTypeIsReinterpretable/Reinterpret` 和 `time_casts.cpp::TimeCastSwitch`：二者物理域均为64位，普通 SQL 没有这种 TIME/BIGINT cast。事务服务对 long 存储 TIME 要求完整非 NULL 范围证据并拒绝小于0或大于86400000000的微秒值；标准 TIME 的原有限制不放宽。

保真文件导入使用既有读 Task 的完整逐列复制计算与表输出候选生命周期，不增加计算 Stage。Worker 只在一个完整输入、无分区表、固定物理映射和经原生树重证无过滤/计算/列重排时启用封闭字节复制；仍由 DuckDB 解码扫描副本，C++ 仅观察批次行数。TM 继续按目标实际原生 Schema、字段 ID、NULL、类型和范围验收；统计缺失不获得额外豁免。取消检查在有界文件读写、扫描及指纹阶段，失败临时文件、已选文件、发布 Unknown 仍沿原所有权围栏处理。

参考 Apache Iceberg 1.10.0 `AddFilesProcedure`、`SparkTableUtil.importSparkPartitions`、`TableMigrationUtil.listPartition/getParquetMetrics` 及 `TestAddFilesProcedure.addDataUnpartitioned`、`TestTableMigrationUtil` 的文件、空分区和缺失文件用例：footer 事实构造 DataFile，由原生 append 提交，失败清理该次 manifest。Lemo 保留原生快照验收和提交约束，差异是先复制为内表拥有的文件，强制字段 ID、单文件/无分区限制，使用既有 Master Attempt 选择和 Unknown 回执；不采用上游名称映射、直接引用源文件、Java RDD 序列化或失败即删除未知发布的策略。未运行上游测试。

## 事务权威与写入交接

### 跨角色主线

Worker 直接向表存储写数据；Master 选择完整有效 Attempt 并交接精确候选描述，不中转表数据。独立元信息服务验收并提交原生快照、持久化操作回执；PG 本地事务不成为业务提交权威。提交 Unknown 按原 operation 确认，不能以 SQL 失败、Query 清理或重启授权换身份重写或回收。

<a id="7-内部事务表与外部表访问"></a>
<a id="内部事务表与外部表访问"></a>
### 受管事务与表格式权威

新内部表直接采用标准 Iceberg 元信息与事务实现。独立 C++23 元信息服务复用固定 iceberg-cpp 的 Schema/PartitionSpec、快照、manifest、requirements/updates、append/overwrite 及冲突重试；Lemo 负责受管目录、选中输出验收、文件所有权、操作回执和恢复。C++17 frontend/master/Worker 只通过类型化 RPC 交接，不链接原生库对象。外部表通过来源 provider 接入，挂接不取得远端提交或数据生命周期所有权。

| 表类型 | 事务及元信息权威 | Lemo 责任 |
|---|---|---|
| 内部事务表 | 受管 Catalog 与原生 Iceberg 元信息/事务 | 管理稳定身份、固定读取、选中写入集合、原子入口发布与操作回执、恢复和拥有文件的回收 |
| 外部事务表：Iceberg、Hudi 等 | 外部表的 Catalog、快照/timeline 与原生事务系统 | 适配固定读取和原生读写；遵守原生冲突、重试、副作用和恢复机制 |
| 外部非事务表 | 来源声明的文件及发布规则 | 固定本次输入、执行读写、说明稳定性和发布条件，不提供表事务保证 |

内部表当前开放本地、HDFS 或[受限 S3 warehouse](../guides/tables/internal.md#s3-内表-warehouse)、Iceberg v2 和 Parquet，可创建无分区表、[单列 identity](#内表单列-identity-分区) 或[单列 day](#受管表单列-day-分区)分区表。无分区表新增顶层可空列通过元信息 API 和受限 SQL 入口开放，其他 Schema 演进、分区演进及 delete files 仍不开放；快照过期通过上述显式维护入口接入。Schema/规格/快照以标准元信息文件为权威，Catalog 不保存可独立修改的第二份定义。目录 revision、metadata location、schema ID 与 snapshot ID 分开表达。

### 与前端、计算的交接

frontend 使用与固定读取视图匹配的 Schema 编译；master 按固定来源规划执行，任务重试不重新解析 latest。多表分别固定来源不表示同一时刻的跨表快照。固定视图不自动保护外部文件，外部适配须说明 cleaner 和保留条件。

master 负责 Task 重试、完整有效 Attempt 选择及结果交接。Worker 执行计算和对应 Writer。内部 transaction 接收选定结果并验证、持久化、封存及提交，独立负责发布快照及 Catalog CAS。外部 Writer 的键、分区、分布、索引、副作用和重试限制由适配表达，普通 Parquet 文件不能冒充合法 Hudi 写入。

写入输入沿用标准查询规划。普通写入直接使用已绑定的输入查询，保留原文件的导入才需要私有的物理读取 Schema。[写入准备](../development/develop-execute.md#write-plan-reuse)在既有结果 Stage 上绑定完整 TableOutput，复用固定来源、Task、原生计算和 Job 来源。读写的任务输出配置相互独立。写入验证失败时撤回输出，成功后才交接静态写入 Job。字段 ID、NULL 约束与 COW 匹配计数仍由 Writer 验收。

native 表 action 在完整选中集合交接后发出 NativeTablePartitionReceipt，沿原 Job 退出与 detach 清理；它不生成查询结果文件摘要、结果租约或表提交回执。发布前取消不产生成功回执；交接后的 listener 错误独立记录，不撤销已交接集合。写入保持既有静态执行边界，不安装读结果 source AQE/action；子查询与 Range 准备仍由同一 QueryService 执行并清理。完整 Spark WriteFilesExec/V2 writer 家族不由此宣称接通。

源码依据为固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `FileFormatWriter.executeWrite/writeAndCommit`、`WriteFilesExec.doExecuteWrite` 和 `DAGScheduler` ResultTask 成功交接；实读 `FileFormatWriterSuite` 的输入 Schema、空输出和分区写入用例。采用子计划计算、完整分区回执先于最终提交、Job 退出后通知最后 listener 的约束；Worker Writer、精确 Attempt 选择及 Catalog/TM 提交是 Lemo 适配，不迁移 Hadoop committer 或 JVM 行序列化器。上游测试未运行；本项目验证范围以 runner 实际报告为准。

保留差异：Spark 的 result handler 调用 `committer.onTaskCommit`，其失败会使 runJob 失败并阻止 commitJob（`DAGSchedulerSuite` 的 result handler 异常用例）；Lemo listener 只做诊断，实际验收与提交在 Catalog/TM，诊断异常不阻止已交接集合的后续提交。零分区写入按 Spark 的空 writer Task 约束，复用既有 Coalesce(1) 与 SQLExecutionRDD 形成真实单分区空输入，在同一末端 Stage 写出带 Schema 的空文件；普通查询的零分区不因此改变。

计算完成、输出发布和表提交成功分别表达。内部表只在 Catalog 原子发布及回执持久化后成功；外部事务表取得原生提交证据后成功；无事务来源按自己的发布契约报告。Query、Task/Attempt、逻辑写入操作和表版本分开关联。相同操作身份核对完整请求，Unknown 先确认，不能换身份重写或清理。

### 内部事务与 Catalog

独立服务的 SqliteStore 拥有目录身份、metadata location 与原子操作回执，Iceberg 原生库构造并发布标准快照；同一 SQLite 事务执行表头 CAS、回执及写入终态。统一 provider 仅负责访问和描述，不把各格式的事务统一成通用提交算法。内部托管与外部连接器类别分别判定，外部来源未实现的执行/写入必须明确拒绝。

单表写入由 master 选定完整 Attempt 集合，入口保存原请求和精确文件描述，交接到 Catalog 的 `data/write-handoffs/OPERATION.pb`，Worker 直接写表存储并关闭文件，Master 仅交接候选描述，服务验收后调用原生事务。Query 清理不删除交接记录。网络/提交未知只允许原 operation 确认；不重算 SQL、不自动换身份或删除。PG 开放受限自动提交 INSERT SELECT（包含无业务表来源的单个 SELECT 输入，仍要求全列精确类型）、显式分区覆盖和单表 COW DELETE／UPDATE。读取保护、恢复、显式放弃及回收边界见[Iceberg 指南](../guides/tables/internal.md)。受管写入的自动放弃条件与手动恢复入口见上述指南。已封存且确认关闭的落选 Attempt 由持久队列后台回收。

恢复参考固定版本 [Iceberg C++ Transaction::Commit](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/transaction.cc) 和 [CommitExceptionMakesOutcomeUnknown](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/transaction_test.cc)。保留提交未知时不清理候选、不依赖原进程事务对象的边界。Lemo 通过原 operation 和 TM 原子回执裁决，Catalog 的交接记录只保存重放输入。清单缺失时拒绝继续计算，清单已登记后拒绝替换。另核对该版本的 `CommitNonRetryableErrorStopsImmediately`。Lemo 的回执压缩由 Catalog 完成，上游测试未执行。

远端仓库的交接清扫在一轮结束约 30 秒后重新开始，每次维护检查最多 64 项。对最后更新已满 24 小时的普通文件，在持锁复核原始内容后，仅当原事务身份匹配且 TM 已提交或已放弃时，先在 SQLite 的 `ice_handoff_receipts` 保存不可替换的操作身份和选中记录摘要，再移除大文件。删除前中断可重试。压缩后查询仍取原操作，已提交可确认回执，无法重新选择文件。未登记、未决、状态冲突和无法解析的记录均保留。

行级写入设置按 DELETE、UPDATE、MERGE 各自的 Iceberg 属性键解析，沿 Iceberg 1.10.0 默认使用 copy-on-write 和 serializable。等值谓词 COW DELETE／UPDATE 的生产提交入口从请求固定的基准表元数据读取这组设置。两种隔离均校验冲突删除及被替换文件，serializable 同时校验匹配的并发新增数据。当前 COW 入口明确拒绝其他模式，包括 merge-on-read。重试仍使用同一基准元数据；发布、冲突结果和未知回执沿用原提交合同。

### 隔离与扩展边界

内部单表固定读取、单表原子发布、跨表原子提交和跨表一致快照是不同保证。当前没有跨表原子提交、多语句业务事务或全局读时点；PG BEGIN/COMMIT 不自动映射为内部或外部表联合事务。

扩展内表执行能力时遵守 Iceberg 的格式和原生提交合同，为新增布局或数据编码提供读取和 Writer 校验。扩展外部表时遵守来源原生协议，不把受管内表事务强加于外部表。外部读取引用不赋予 Lemo 文件删除权。[外部 Iceberg](../guides/tables/external-catalog.md) 作为 INSERT SELECT 来源时，由 Catalog 在固定快照上规划文件，Worker 通过普通扫描执行。外部源不参加受管读取的持久获取与释放。内表来源仍持有原读取事务。两种来源均由现有写入事务在目标表提交，任何源文件都不注册为目标文件。权限和所有权检查贯穿准备、写入、确认与回收。

## 固定读取与提交

<a id="自动释放的目标与尚未闭合处"></a>
### 可恢复读取作用域

`cli/metadata_read_scope` 拥有执行侧 `MetadataReadScope`，TM 继续拥有事务状态与 pin。Master 的通用 `ExecutionLifecycle` 附件仅传递绑定、派发、本地退出与执行结果；QueryService、调度器、Worker 和 frontend 不解释 transaction ID。附件不进入 `SourceSnapshot`、物理计划编码、Task/Worker 协议或结果租约。

| 边界 | 当前行为及责任 |
|---|---|
| 获取前 | 由 Catalog 在 `data/read-scopes/<Master 地址摘要>/` 保存恢复日志。入口先记录作用域 ID、来源表身份、请求版本和每次获取的 transaction ID，再调用 TM。部分获取失败也能找到所有已申请身份。日志采用原子持久化、校验和及独占锁；不是表头或 pin 的第二权威。 |
| 编译交接 | `CompiledQuery` 携带不编码的生命周期附件；`PreparedClusterWrite` 保留完整编译结果，避免 INSERT…SELECT 丢失读取作用域。EXPLAIN/规划失败没有派发参与者，仍记录结束意图。 |
| 派发前 | 先绑定实际 execution query ID，再在统一 Worker 校验回调中持久登记精确 endpoint/incarnation，之后才允许发送远端请求；重试和 AQE 沿同一作用域。日志失败则拒绝派发。 |
| 正常结束与取消 | Coordinator 停止派发并关闭本地执行器后报告本地退出。Registry 按精确身份通过现有 close-query 接口确认远端关闭；draining、RPC 失败、成员 lease 到期和 Worker 身份替换都不算确认。该观察独立于成员记录保留。 |
| 结束读取 | 本地先退出时，在内存中记录退出，等 committed/aborted 意图到达后一起持久化；后台轮询不提前写入，再次开始执行会清除上次退出标记。结束意图先到时立即持久化，本地退出后再补记。只有已持久记录终态和本地退出且全部参与者已确认 closed，才调用 TM。回复丢失沿原身份、原终态重放。确认落盘失败会重试；收尾失败保存 pending，不替换业务结果。 |
| Master 重启 | 绑定原固定服务地址后从 Catalog 接管日志。保留已有结束意图，尚无终态意图的作用域转为取消。原进程本地执行已经退出，远端仍按日志中的精确身份重新确认，不能据新 Registry 为空释放保护。无法确认的旧 incarnation 继续保护。 |

`CancelReadAcquisition(table, transaction_id)` 解决获取响应丢失及迟到 Begin 的顺序问题：对尚不存在的获取持久写入 aborted 身份围栏，对已登记获取原子结束；同取消幂等，表不匹配或与 committed 冲突则拒绝。原 `AbortReadTransaction` 对未知身份仍返回 NotFound。适配层仅在没有派发读取或所有读取退出后调用取消，迟到 Begin 由 TM 终态围栏拒绝。

cluster 支持单 Master 独占固定服务地址。换盘时保留配置中的 Master 和 Catalog 地址。不可通过更换 Master 地址、同时启动多个主节点或超时推断原进程已退出。内部协议要求配套升级。

参考 Spark 4.0.1 的 [Master.beginRecovery 和 completeRecovery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/deploy/master/Master.scala) 与 [PersistenceEngineSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/deploy/master/PersistenceEngineSuite.scala) 的登记恢复和身份往返。Lemo 在 Catalog 保存登记并重新核对参与者。Spark 可移除未响应成员，Lemo 仍需读取退出证据才能解除 pin。

日志损坏、身份或元信息 endpoint 不匹配时拒绝恢复，不猜测释放。停服时尚未完成的收尾可留待下次启动；没有 TTL 或租约到期释放。未保存交接证据的旧 `resident-tx-*` 活跃事务不自动迁移或解除。新作用域不提供跨表一致快照；历史版本过期和文件回收遵守下述持久维护合同。

[读取作用域管理器](../../modules/query/integration/src/read/metadata_read_scope.cpp)在结束意图与本地退出均已落盘时通知后台线程，若有 Worker，首次观察的通知将下次检查提前到最多 20 毫秒后，给并行的 Worker 清理留出时间，不推迟已有检查。最后一个 Worker 的关闭证明落盘后立即通知检查。无 Worker 的作用域立即通知。未写过日志的空作用域结束时也通知回收。通知在释放作用域锁后发出，只提前该作用域的[下一次检查](../../modules/query/integration/src/read/read_poll_schedule.hpp)，不授予释放权。同一作用域在检查期间收到的通知合并到下一次检查，未收到通知时仍按 250 毫秒间隔轮询，后台检查失败后保留 250 毫秒退避。Registry 继续独立重试未确认的 Worker 关闭及回调落盘失败。

唤醒方式参考 Spark 4.0.1 的 [CoarseGrainedSchedulerBackend.DriverEndpoint](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala#L149-L178) 在完成事件后主动调度并保留定时触发的做法。对照 [EventLoop](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/util/EventLoop.scala) 及 [EventLoopSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/util/EventLoopSuite.scala) 的事件交接、异常处理与停止顺序，Lemo 在现有管理器锁下标记需要检查的作用域，直接复用条件变量和轮转顺序。读取证明、日志及 TM 重放仍遵守上表合同。

读取作用域管理器使用两个固定执行线程轮转处理作用域，每个作用域至多一个在途收尾；待处理工作留在原持久日志和作用域集合中，不为每个查询创建线程或额外无界作业队列。只有本地退出及全部参与者关闭证明齐备后，才按原 transaction ID 和原终态调用 TM；失败后保留日志并延后重试。一个慢 RPC 不独占全部执行资源，但两个执行线程均阻塞时仍会等待，不承诺任意饱和负载下的完成期限。停服停止接纳新轮询，使用独立于用户查询取消的上下文取消本地 RPC 等待，并等待两个执行线程退出；取消不证明远端回滚或未执行，未知结果保留日志供重启后按原终态重放。底层持久文件 I/O 仍不保证可中断。

后台隔离参考固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [TaskResultGetter](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/TaskResultGetter.scala) 及 [TaskResultGetterSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/TaskResultGetterSuite.scala) 的远端结果丢失与重试断言：耗时远端操作交给固定后台执行资源，状态权威仍留在原所有者。这里只采用隔离原则，两个执行线程、作用域轮转和持久读取收尾是 Lemo 适配，不移植 Spark 的结果队列或 Task 重算。停止等待使用固定 gRPC 1.76.0 `ClientContext::TryCancel` 的线程安全、尽力取消合同，并核对同版本 `client_callback_end2end_test.cc` 的取消及完成状态竞争；不把取消当作事务终态。上游测试未执行。

只读 SQL 的原生准备 Job 可借用主读取作用域。入口逐项核对已成功获取且无行谓词的表名、表身份、revision、metadata URI、snapshot ID 和 Schema。执行绑定须为同一 query ID，重复绑定不重写日志。每个 Job 仍须在派发前登记 Worker。准备 Job 结束不决定事务终态，执行域关闭后才报告本地退出。主查询成功或失败决定收尾意图。写入、缓存填充及无法证明覆盖的准备读取沿用独立固定版本获取。

缓存分区不可用导致执行域重建时，已借出的作用域停止接受新 Job。后续准备独立获取，最终查询先取得替代保护，再取消旧域持有。旧域的远端退出证据只适用于旧身份。可借用版本仅在进程内保留，恢复只按原日志收尾。持有者统一回收参考 PostgreSQL 17.4 的 `snapmgr.c` 注册、注销和资源回收路径及 `portals.sql` 回滚场景。Lemo 使用已有 SQL 执行域和持久参与者证明。

<a id="preparation-read-cancellation"></a>
准备 Job 的 `MetadataReadPlanningJobs` 显式持有父 `PlanningCheck`：绑定版本、进入 Job、逐表获取固定版本、获取返回后及提交执行前均检查取消；同一上下文传给 `MetadataReadScope::acquire` 和 `BeginReadTransaction`，在途取消沿现有 gRPC 订阅停止客户端等待。无受管来源或无 snapshot 的保守路径同样检查取消，再委派原执行器。取消不证明远端未获取：既有持久身份先于 RPC 写入，失败沿原 `finish(false)` 与 `CancelReadAcquisition` 围栏收敛，收尾未知继续保留日志并按原身份恢复，不以取消事件清空读取保护。底层持久文件 I/O 的不可中断限制保留。

取消关联与提交围栏参考固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [SparkContext.runJob](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/SparkContext.scala#L2469)、[DAGScheduler.handleJobSubmitted](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1320) 及 [JobCancellationSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/JobCancellationSuite.scala#L189) 的继承取消组/取消后续 Job 断言；`ShuffleExchangeExec.cancelShuffleJob` 的标记与提交前检查不构成任意准备 IO 即时退出保证。这里把相同原则适配到 Lemo 已有 RPC 取消和独立元信息读取协议，不引入 Spark JobGroup 全局登记或 JVM 中断；未运行上游测试。

`metadata_read_poll_schedule` 用固定时间点核对提前检查、在途通知合并和失败退避。`metadata_read_scope` 核对同一地址的两代 Worker 分别确认及迟到回调不重建日志。`metadata_read_scope` 使用真实读取管理器、持久日志和回环 gRPC peer，另核对准备读取的正常/旁路委派、接纳前取消、在途获取取消后不申请下一表/不提交 Job、获取已执行但回复未知的持久身份恢复；并覆盖慢收尾与独立作用域推进、并发上限、同作用域不重入、本地及远端退出证明、回复丢失后的原身份重试，以及停服取消等待和重启后保留 committed/aborted 意图。peer 控制回复和模拟事务终态，不替代真实 TM 的事务原子性或物理多机验收；实际执行结果以 runner 报告为准。

<a id="metadata-read-close-integration-validation"></a>
**读取收尾及准备获取取消的组合验证**：`query_preparation` 核对真实 `FixedQuerySources` 的取消先于授权、回调复制隔离和 `ScopedQueryCompiler` 保留来源异常；`native_range_read_lifecycle` 复用 `native_range_rdd_execution` 的夹具，核对无父作用域时准备 Job 独立获取固定版本、远端退出确认前保留读取持有、取消后的原意图收尾及版本不匹配时拒绝派发，完整 `native_range_rdd_execution` 另含本机 Worker 执行场景；`plan_service` 通过真实 QueryService 和元信息 RPC peer 核对读取获取的正常回复、显式取消、停服、回复未知日志及按原身份重启恢复。准备入口显式包含所检查的 Generator/Sample 完整定义，避免依赖其它头文件偶然传入声明。

`metadata_read_scope` 另用受控执行器核对两表多 Job 同域借用、拒绝跨域绑定、主查询取消及缓存失效后独立获取。

`pg_iceberg` 和 `pg_hdfs_iceberg_real` 的 `read_range_preparation_holds` 要求三分区自连接的全局排序结果、实际准备事件及单一已提交读取身份。`read_range_preparation_cancel` 核对 Worker 停止期间取消仍保留原身份，恢复后退出并取消读取。`read_range_end_response_loss` 丢失收尾回复，`read_range_version_mismatch` 篡改首次回复的固定表身份并核对派发前拒绝，`read_range_close_journal_restart` 模拟关闭确认未落盘后重启。通用准备事件不单独证明 Job 类型。本地和真实 HDFS 的执行证据分开记录。

验证分层：`iceberg_store` / `metadata_runtime` 覆盖取消围栏、迟到 Begin、终态重放及保护隔离；`cluster_registry` 覆盖 draining、身份不匹配和无成员记录时不确认；resident 专项覆盖正常查询收尾、获取/结束响应丢失，以及保留真实 query/Worker 身份、模拟关闭确认尚未落盘的 Master 重启恢复。该重启场景不等于所有指令级崩溃窗口均已实测；运行证据以 runner 报告为准。

真实 HDFS 的 `pg_hdfs_iceberg_real` 另加入重启与 GC 的组合场景。PG 发起读取，夹具在旧数据文件实际 OPEN 时暂停 Worker，重启 Master 后通过真实 TM 覆盖数据并发布旧快照过期。处理过回收清单且 Worker 未确认退出时，原读取事务仍活跃，旧数据仍在。恢复原 Worker 后，场景要求原事务转为 aborted 并解除持有，同一次过期任务删除旧文件并保留新文件。故障限制在夹具中，未改写读取日志。该场景使用原 Worker 的关闭证明，主机重启及跨启动序列的证明仍属独立边界。实际运行证据见 runner 报告。

职责依据为 PostgreSQL 17.4 的 [snapmgr.c](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/time/snapmgr.c) 中 GetTransactionSnapshot、ResOwnerReleaseSnapshot 和 AtEOXact_Snapshot：事务内部登记快照引用，在合法退出边界解除引用，终态清理失败不撤销业务结果；同时检查其 [transactions.sql](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/transactions.sql) 的事务终结边界。这里只采用职责与退出顺序，分布式参与者日志和关闭确认是 Lemo 的适配，没有移植 PG 的进程模型、MVCC 或跨表隔离。标准文件与提交继续使用固定 iceberg-cpp 实现；未运行上游测试。

### 写入封存与回执

TM 按仓库类型[验收普通 Parquet 数据文件](../../modules/catalog/transaction/src/iceberg/service_algorithms.hpp)。本地文件先核对全文件大小与 SHA-256，再读 footer。HDFS 和受限 S3 通过 [Warehouse](../../modules/catalog/transaction/src/iceberg/warehouse.cpp) 核对大小，分段读取文件头、尾标记及 footer 元信息，并在读取前后比对对象身份。S3 身份由大小和 ETag 组成，远端此步骤不重算全文件 SHA-256。各路径都核对实际 Schema、行数和适用的分区约束。位置删除文件另需核验内容和引用行，不套用普通数据文件的范围读取结论。

TM 在 SQLite 进入 Ready 前，将精确选中集合写入Catalog 的 `data/sealed-writes/`。日志按完整操作请求定位，先同步文件及父目录，再在原有 SQLite 事务中登记集合的 SHA-256、输出总行数和落选 Attempt。提交前按原请求和 SQLite 摘要恢复集合，日志缺失或不匹配时拒绝发布。旧数据库中的内联封存清单仍可恢复。

表头 CAS 与原回执继续原子发布。重放 Seal 核对原集合摘要，PG 与数据文件合并回执使用已登记的总行数。COW DELETE/UPDATE 仍以原子保存的实际影响行数为准。到达 committed 或 aborted 后，先清理私有校验文件并同步其目录，即使重试时文件已经不可见也要完成同步。随后同步删除操作日志，再将 SQLite 标记为仅存摘要和行数。启动时继续未完成的清理并收缩旧终态清单。Attempt 关闭、晚到通知及 GC 的对象身份由原有持久记录保护。

<a id="managed-write-reconciliation"></a>
### 提交结果未知时的状态核对

[TM 提交入口](../../modules/catalog/transaction/src/iceberg/service.cpp)优先查原请求的原子回执。已有回执时返回原结果，后续表头变化不影响确认。缺少回执时，只有在服务独占根目录、同表串行且先前执行已退出的条件下，[SqliteStore::reconcile_unpublished](../../modules/catalog/metastore/src/iceberg/sqlite_store.cpp) 才能将未发布的 `committing` 恢复为 `ready`。此时仍须通过原封存集合和目标校验才能继续提交。

| 调用 | 对写入状态的影响 |
|---|---|
| LookupWriteReceipt | 按 PG 身份只读查询。返回 `unknown` 不能证明请求不会到达 |
| WriteStatus | 先查回执，无回执时可执行上述对账。因此查询状态也可能使 `committing` 回到 `ready` |
| CommitWrite | 先核对回执并对账。没有已提交回执时，只有 `ready` 能继续发布 |
| AbortWrite / ReclaimWrite | 先对账，再尝试放弃写入并登记清理。已提交的写入拒绝放弃。ReclaimWrite 还会立即尝试回收已确认对象 |

已有回执和已产生新快照是两个不同条件。注册过写入 Attempt 且所有输出均为空的普通追加、零命中的 COW DELETE 或 UPDATE，以及没有新数据且目标分区已空的显式覆盖，可以在不推进表头的情况下保存成功回执。若覆盖范围仍有旧文件，零行输出仍可能清空该范围。操作入口见[PG 写入恢复](../guides/tables/internal.md#pg-写入的持久交接与恢复)。

该顺序沿用固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `SqlCatalog::UpdateTable` 先写 metadata 再 CAS 表头，以及 `Transaction::Commit` 在未知状态下保留候选文件、确认提交后才 finalize 的语义。操作日志是 TM 的恢复材料，标准 Iceberg manifest 继续承载快照的数据文件清单。没有 HDFS 身份绑定的对象继续使用 `ice_objects` 中的大小和 SHA 作为过期及 purge 的删除校验。

## 分区、维护与回收

### 远端仓库的本地缓存

仅[首次初始化](../guides/deployment/script.md#新部署与换盘)可以在空数据目录中创建仓库绑定和 SQLite 库。启动时独占实例根，要求 `data/` 是真实目录、绑定与配置一致、数据库可以打开且具有 Catalog 核心表。检查失败时拒绝提供服务。Catalog 在独占服务根后初始化 `tmp/warehouse-cache/`、`tmp/maintenance-cache/`。启动时清除上次进程在这两处及旧版同名根目录生成的 SHA-256 文件和对应的下载、发布暂存文件。仅处理命名匹配的普通文件，拒绝重定向的缓存根。数据库、仓库绑定、事务和上传恢复材料独立存放在实例 `data/`。

[WarehouseCache](../../modules/catalog/transaction/src/iceberg/warehouse.cpp) 由读写和后台维护共享。文件引用覆盖延迟打开、输出流关闭、操作内复用和位置删除校验。维护循环约每 5 分钟检查一次，未引用的缓存合计超过 256 MiB 时按最近访问顺序淘汰，距上次获取已满 10 分钟的空闲文件也会清除。扫描中重新获取的文件受保护，删除失败保留索引重试。预算只覆盖两次清扫之间可释放的缓存，不限制在途操作。缓存失效后按远端对象重新读取，不能据缓存存在与否判定表提交。

核对 Iceberg C++ `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `src/iceberg/util/cache_internal.h` 中 LruCache 的 Find、Replace 和 ThreadSafeMemoizer，以及 `test/cache_test.cc` 的 Eviction、Caches 和 Threads。沿用命中刷新、并发取得独立引用和冷项淘汰。磁盘侧按字节和时间清理，增加在用文件保护与删除失败重试。未运行上游测试。

### 内表单列 identity 分区

受管 Iceberg v2 内表可在 SQL 创建时使用 `WITH (lemo_partition_by = '列名')` 指定一个 BIGINT、INTEGER、DATE、TEXT、BOOLEAN、DECIMAL、TIMESTAMP、TIMESTAMPTZ、BYTEA、REAL、DOUBLE PRECISION、TIME 或 UUID 源字段。PG 建表意图保存字段 ID，TM 使用原生 PartitionSpec 持久化标准分区规格。固定版本决定写入规格，发布前校验当前规格与原基准一致。这些类型都接受追加。显式分区覆盖支持当前受管 identity 类型及 NULL；数据文件合并支持同一 identity 分区的固定文件集合。

终端 Task 从已有 Schema 按源字段 ID 取类型，在现有 DuckDB 执行树的输出端按原列值局部排序，由 DuckDB 管理排序和 spill。TEXT 使用字节顺序，浮点使用符号区分正负零，NULL 单独成组。Worker 顺序消费列批次，分区切换时关闭当前 Parquet writer，再以独立文件序号写下一组。每个 Task 保留 10000 个输出文件的上限。此处沿用 Spark 4.0.1 `FileFormatWriter` 按存储分区排序再顺序写入的机制，排序限定在原 Task 内。Worker 直写不可变 HDFS 候选，Master 在派发前登记 Attempt 命名空间。TM 原子接收完整关闭清单，Seal 要求选中同一 Attempt 的完整文件组。已确认关闭的落选文件逐一回收，未知关闭的对象继续保留。

HDFS 分区 Task 在首个 CREATE 前，通过 TM 持久登记本地已封存文件的精确 URI、字节数和 SHA-256。登记核对派发时绑定的 Worker 身份。正常关闭清单完整确认后，文件移交既有回执和落选回收流程。关闭响应未知时，只有已裁决落选或已放弃的上传进入后台核验。核验按精确 URI 使用 Hadoop 3.4.2 `GET_BLOCK_LOCATIONS` 的 `isUnderConstruction` 和 `GETFILESTATUS` 的 fileId、长度，校验完整 SHA-256 后持久保存已关闭文件身份，再执行非递归删除。删除响应丢失时，已验证身份的精确 URI 不存在可确认完成。仍在写入、字节不符或未经验证就查无文件的对象保留证据继续等待。恢复核验只用于回收，胜者仍需完整关闭清单。

Seal 使用 Parquet footer 的列 ID、计数和上下界证明每个非空文件只含一个分区值。INTEGER 和 DATE 共用 Parquet INT32 统计读取，各自使用标准 Iceberg int 和 date 分区值。DATE 要求 Parquet 的 DATE 逻辑标注，Worker 按 DuckDB 的纪元日数分组并拒绝无穷日期，TM 生成带类型的 Iceberg 日期值，包括类型化 NULL。固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Literal::Date`、Avro 日期读写和 identity 谓词投影提供值与元信息语义。TEXT 分区的 Worker 仅为源字段启用固定 DuckDB Parquet writer 的精确上下界。TM 对每个非空 row group 要求带精确标记的上下界相等，并核对全文件一致性和 NULL 计数。空串按长度为零的字节串处理，全 NULL 文件使用独立的类型化 NULL。统计缺失、截断或存在混合值时拒绝 Seal。BOOLEAN 使用布尔上下界。DECIMAL 校验 Parquet 精度、标度及解码后的精确无标度整数，使用 Iceberg 原生 decimal 字面量和 manifest 编码。

TIMESTAMP 和 TIMESTAMPTZ 共用有符号微秒统计，分别校验 Parquet 的 UTC 标注，拒绝无穷时间戳分区。BYTEA 复用精确字节上下界校验，manifest 记录 Iceberg binary 值，包括独立于 NULL 的空字节串。浮点按 Iceberg 的位编码分组，归一化 NaN 并区分正负零。DuckDB v2.0.0 的常规 min/max 忽略 NaN，无法证明零的符号，且固定 Arrow 的统计接口未暴露 NaN 计数。受管分区列的 Parquet writer 按实际编码值在每个同值的非空列块写入 `Lemo.identity.float_bits`。TM 核对所有 row group 的精确值及 NULL 计数，拒绝缺少证据或分区值不同的文件。普通 Parquet 读者可忽略这项列块元数据，标准 manifest 的分区值由 Iceberg 原生 Float/Double 字面量写出。

TIME identity 分区及已有标准 TIME 字段使用日内有符号微秒值，Parquet 需要 INT64、TIME(MICROS) 且 UTC 标注为 false。Worker 拒绝越出一天范围的分区值，TM 对上述标准 TIME 字段核对 footer 的有效范围；24:00:00 不在 Iceberg TIME 值域内。UUID 使用 DuckDB 原生 128 位值分组，TM 校验 Parquet UUID 标注、固定 16 字节长度及各 row group 的精确上下界一致性，使用原生 Literal::UUID 写 manifest。SQL SMALLINT 声明在 PG 建表及新增列入口规范化为 Iceberg int，PG 映射回 INTEGER；没有在 Catalog 另存 16 位逻辑类型。固定 C++ reader 的 UUID fixed-size-binary 分区解码、分区行 Scalar 转换和 UUID 比较由 `modules/catalog/service/iceberg_partition_patch.py` 在依赖准备阶段补齐。UUID 上下界顺序与 Iceberg Java 1.10.0 Comparators 的 UUID.compareTo 一致，先比较有符号高 64 位再比较有符号低 64 位；Master 使用相同顺序解释摘要，等值条目匹配保留全部 128 位。实现依据固定 iceberg-cpp 的 parquet_schema_util.cc、manifest_adapter.cc、Literal::Time/UUID 和 transform_test.cc 的 identity 测试，以及 DuckDB v2.0.0 的 ParquetUUIDOperator、UUIDStatisticsState 与 test_uuid_cast.test。

固定 C++ 上游的 manifest adapter 原先把存在的零字节上下界写成 NULL，空 TEXT/BLOB 分区因此可能被原生等值过滤错误排除。依赖适配保留 optional 的存在性，按标准 bytes 编码写出空边界；对旧 manifest 已缺失的字符串/二进制边界，原生等值和 IN 评估保守保留候选，再由条目分区值确认归属。依据同一固定版本的 ManifestAdapter、ManifestEvaluator 和 Conversions 的单值编码；Metadata 契约与 PG 类型化覆盖用例覆盖空边界和旧摘要兼容。

持久校验清单按固定规格读写。分区裁剪范围见[扫描规划](../reference/scan-planning.md#受管-iceberg-分区裁剪)。分区演进仍未开放。自动 manifest 合并处理无分区表。

### 受管表单列 day 分区

新表可以在创建时选择 TIMESTAMP 或 TIMESTAMPTZ 源列的 Iceberg `day` 变换。TIMESTAMP 按无时区日历分组，TIMESTAMPTZ 按 UTC 日界线分组。分区值是距 Unix 纪元的日数，纪元前一微秒归入 -1，NULL 单独成组。SQL 建表 `prepare-day` 持久保存源字段和变换，提交与恢复使用原建表意图。旧服务拒绝该 action。

追加沿用终端 Task 的局部排序。原时间戳顺序使同一天的值连续，Worker 用固定规格计算分区键，Parquet 保留原时间戳列。TM 核对所有行组的 NULL 计数及有限时间戳上下界。非空文件的最小与最大值必须属于同一天，manifest 记录标准 DATE 分区值。当前支持建表、追加、固定快照读取、显式日期集合覆盖和数据文件重写。行级改写仍限其他已开放布局。静态裁剪见[扫描规划](../reference/scan-planning.md#受管-iceberg-分区裁剪)。

<a id="固定规格的多字段分区设计"></a>
### 固定规格的多字段分区

[PG 建表入口](../../modules/frontend/postgres/src/pg/ddl.c) 已支持 `lemo_partition_spec`，语法见[分区选型](../guides/tables/internal.md#建表加列与分区选型)。源列不能重复，分区字段数不超过表的源列数。建表意图持久保存有序源字段 ID 与变换，Catalog 用原生规格分配并保存分区字段 ID。

[目标校验](../../modules/query/integration/src/write/metadata_execution.cpp)要求表只有一个固定规格，且该规格为默认规格。多字段表支持追加和同一分区元组内的文件重写，拒绝显式分区覆盖、COW DELETE／UPDATE 以及单值重写限制。[Master](../../modules/query/integration/src/query_write_preparation.cpp) 把首字段和按序排列的其余字段写入 TableOutput。派发检查[当前 Task 协议](../reference/protocols/task.md)，不按字段数量选择不同协议代次。

[Worker 分区 Writer](../../modules/cluster/worker/src/fragment_execution.cpp) 在终端写入内按变换后的完整元组聚集数据，每个文件只包含一个分区元组。排序键按规格顺序使用各字段变换后的值，同一个分区元组在每个写入 Task 内连续。DuckDB 负责局部求值与排序，Parquet 保留原表列。Catalog 从固定规格和 footer 重证每个组件及输出归属。DuckDB 的 Parquet 精确统计选项通过 [0028 补丁](../../patches/duckdb/0028-multiple-exact-partition-statistics.patch) 接受规格中全部需要精确统计的 TEXT、BYTEA、REAL 或 DOUBLE PRECISION 列。扫描分别按源字段投影已有约束，保留原 SQL 谓词，无法投影时保留候选文件。动态文件裁剪沿用单整数 identity 字段的入口。手动和自动重写共用规格 ID 与完整分区元组分组，多字段表的手动重写可传同一元组的文件路径或使用自动预览。

Spark 4.0.1 的 [DistributionAndOrderingUtils](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DistributionAndOrderingUtils.scala) 提供写入前排序准备的依据。Iceberg Java 1.10.0 的 [ClusteredDataWriter](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/io/ClusteredDataWriter.java) 用规格和完整分区值接收已聚集的输入，固定 [iceberg-cpp 分区投影](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/expression/projections.cc) 按匹配字段组合推导。[分区用例](../../scripts/metadata_partition_sql_cases.py)检查同日不同地区、同地区不同日、NULL、纪元前与 UTC 日界线，首字段和后续字段的单独及组合裁剪。[合并用例](../../scripts/metadata_partition_overwrite_cases.py)检查手动合并和自动预览能否区分仅最后一个字段不同的元组。多规格演进和多字段显式覆盖单独设计。

<a id="显式单分区覆盖"></a>
### 显式分区覆盖

`MetadataWrite` 设置 `overwrite=true`，类型化范围使用 `overwrite_values`，由源字段 ID 和 1 到 10000 个互异的值组成，支持当前受管 identity 类型、day 的 DATE 及 NULL。非 NULL 值采用 Iceberg binary single-value serialization，固定 Schema 和规格决定类型。identity 使用源字段类型，day 使用 DATE。NULL 以独立缺失标记表达，空字符串和空 BLOB 仍为存在的零字节值。原有 `overwrite_partition` / `overwrite_partitions` 保留非 NULL BIGINT 合同，与新载荷互斥。类型化值按规范编码排序后持久保存，总有效字节最多 512 KiB，日志使用十六进制以保留二进制和内嵌 NUL。覆盖范围与表身份、原基准和选中文件集合一起绑定到 operation。集合顺序改变可重放，成员变更和切换载荷类型会被拒绝。Seal 仍要求完整关闭的 Attempt。TM 通过 footer 验证每个非空文件只属于指定分区；零行候选提供关闭证据，终态时进入现有回收队列。

TM 用同一个分区谓词限定 Iceberg `OverwriteFiles` 的删除和冲突范围，历史从原基准快照开始。 day 覆盖将每个日期转换为源时间戳的整日半开区间，TIMESTAMPTZ 按 UTC 计算。NULL 对应源列的 IS NULL。TM 同时核对输出文件的标准 DATE 分区值，范围外的非空文件在封存时被拒绝。任一目标分区在此后发生新增或删除，或历史不足以校验时，拒绝整个覆盖。其他分区追加保留。新数据和旧文件移除随同一快照发布，已固定的读者继续读取原快照。

即使某个目标分区没有输出，已有数据也随这次覆盖移除。所有目标分区已无文件、输出零行且冲突校验通过时，TM 在同一个 SQLite 事务中核对已验证的表头并持久保存 `committed` 回执、原返回值和回收意图。该操作不更新表头，不增加 snapshot 或 Catalog revision。成功重放返回原回执指向的版本，即使表头已前进。PG 的显式集合覆盖沿用这套提交语义，语法见[Iceberg 指南](../guides/tables/internal.md)。

受管表普通追加和显式分区覆盖遇到经验证的单任务无源空结果（例如常量 `WHERE false`）时，写入准备将终端结果绑定为带类型的空输入，仍由 Worker 执行和封存真实写入 Attempt。普通追加的已登记且封存的获胜 Attempt 全部输出零行时，TM 原子保存当前版本回执，并登记空文件回收。PG 返回 `INSERT 0 0`，表头、snapshot 和 Catalog revision 保持原值。创建空写入任务的做法参考 [Spark 4.0.1 FileFormatWriter](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala#L208)。

依据固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `OverwriteFiles::Validate`、`MergingSnapshotUpdate` 的历史检查及 `overwrite_files_test` 的分区内外冲突和零新增文件用例。普通值使用原生相等或 `Expressions::In`，NULL 和 NaN 分别使用 `IsNull` 和 `IsNaN`，以 OR 合并为同一个范围，由 `Projections` 对 identity 分区做严格和包容投影。浮点 identity 保留正负零的不同编码并规范化 NaN。PG 声明只接收字面量及内置转换，Master 在共享 DuckDB 规划实例中绑定和精确转换，随后仅交接分区元数据值，不新增 Stage，也不传递表数据。编码依据同一固定上游的 `Literal::Serialize/Deserialize`、`Conversions::ToBytes/FromBytes`；`StructLikeAccessor::GetLiteral` 按绑定逻辑类型还原 manifest 的物理值。原生 SnapshotUpdate 会为已配置的更新创建快照，因此 TM 单独确认无文件变更的请求，沿用原生历史检查及同一 SQLite 表头条件。分区覆盖的 RPC 使用独立载荷并保留原 Schema ID。外层 Schema ID 为拒绝值，旧服务无法将其当作合法的旧写入请求。

### 内表快照过期与文件 GC

仅受管内部 Iceberg 表接受显式维护请求；独立元信息进程中的后台任务执行及恢复，不增加 Master/Worker Task 阶段。预览按原生 ExpireSnapshots::Apply 返回基准 metadata URI 和拟过期 snapshot ID；提交携带该基准、绝对 cutoff、retain_last 和 retain_metadata（至少 2，含当前版本）。同 operation 参数不可改变；基准变化明确失败，不能把旧预览自动套到新表头。纯维护推进 Catalog revision，不生成数据 snapshot。

维护状态为 queued/published/done/failed，error 保存暂时失败原因。queued 尚不允许删除；published 表示快照集合已发布，但文件可能仍受保护或待重试。后台持久任务先封存按候选 metadata URI 隔离的完整 GC 清单，再在同一 SQLite CAS 事务中发布唯一表头、提交回执、所选清单代次、历史版本失效记录。提交结果未知只查原身份，不能开始物理删除。failed 仅用于已确认未发布的参数/并发冲突；published 的清理失败不能回退业务提交。

固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 ExpireSnapshots::Apply、ReachableFileCleanup 和 Transaction::Commit/FinalizeUpdates 是语义依据。依赖配方中的 `modules/catalog/service/iceberg_gc_patch.py` 仅导出无删除副作用的 PlanExpiredSnapshotFiles 接缝：复用原生完整可达性清理算法收集候选，仅在无删除规划模式严格传播实际扫描错误，避免将 best-effort 跳过的输入封存为完整清单。服务使用原生 CleanupLevel::kNone 发布过期，实际删除由持久队列执行；不开放普通 FileIO 的自动删除。与原生 best-effort finalize 的差异是持久候选、逐对象恢复及 Lemo 额外读取/写入保护，不改标准 metadata/Avro/Parquet 格式。

历史版本身份和提交顺序永久保留，不删除 ice_commits 行以压缩 revision。新读取和新写入基准的准入在登记事务内检查版本失效；已经登记的活跃读取按原 ID 重放，已有写入保留原基准恢复资格。GC 保护当前表头的全部保留快照、活跃读取实际固定快照、未终结写入的基准引用；无法解析保护证据则停止该表清理，不能以 TTL 或成员失联解除。历史 JSON 的保留数量与快照数据保留分开；旧 JSON 即使尚在 metadata-log，也不据其列出的旧 snapshot 自动恢复读取资格。

提交响应保存为独立的不可变回执结果，不依赖重开旧 JSON；启动后的维护在删除历史 JSON 前补齐存量结果，失败继续保留。回执的 metadata URI 是原发布事实，不授予已过期版本的读取资格，不成为第二表头。

每个删除对象必须来自已发布且封存的代次，并有已提交写入的大小/SHA 所有权证据。后台按已发布代次的持久游标每轮读取最多 32 个未完成候选，重新核对保护引用后才持久围栏 URI，并按对象的删除身份执行非递归删除。受保护及删除失败的候选仍待办，扫描到尾部后回到开头。游标在一页处理完后持久化，页内中断时可以重新检查未完成候选，已确认完成项不会重删。所有权、终态与 URI 围栏保留，禁止重新登记待删/已删路径。远端失败和身份不符保留进度/error，重启继续；长时间扫描、摘要读取和 HDFS 删除不持有服务全局请求锁；维护线程使用独立 HDFS 会话和 maintenance-cache，本地临时缓存不与前台下载共用，避免连接锁等待；同一缓存的 URI 下载/发布使用共享的有界锁组串行，维护缓存使用独立锁组，防止并发描述/预览争用 .download 临时文件。候选清单封存前不删除恢复规划所需元信息。

快照过期 GC 在完成引用、所有权和 URI 围栏检查后，隔离单个候选的存储删除失败。失败对象保持未完成，本轮首次失败的路径和原因持久写入操作状态，其他合格候选继续处理。保护引用读取失败、所有权或目录事务无法验证时仍停止本轮。有未完成对象的操作保持 `published`，后台按原清单重试。该顺序借鉴 [Iceberg 1.10.0 Spark action 的逐文件失败处理](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/spark/v4.0/spark/src/main/java/org/apache/iceberg/spark/actions/BaseSparkAction.java#L1458)，Lemo 保留自己的持久状态和删除身份核验。`pg_iceberg` 的本地维护场景以 31 个固定读取持有的文件和一个身份变化的文件挡在安全候选前，检查后页文件仍可删除、重启后保留游标及进度、解除保护并恢复原身份后完成。保护引用仍每轮重新扫描。实际运行证据见 runner 报告。

受管 HDFS 数据文件在 Seal 校验取得 `fileId` 时，将仓库命名空间标记、大小、mtime 和 inode 与原 operation、URI 绑定，Commit 会核对该绑定，包含校验缓存缺失后的恢复。快照过期和 DROP PURGE 将这份已提交绑定用于删除。原 URI 换成另一 inode 且旧 inode 仍存在时暂停该项；匹配时仅向 NameNode 的 inode 别名发送非递归 DELETE。NameNode 在确定删除时解析别名，因此校验后的同路径替换不影响新 inode。受管前缀须遵守文件关闭后不可变及原对象不迁移的部署合同；校验与删除之间若绕过服务移动旧 inode，已发出的删除仍可能作用于旧 inode。删除结果未知时，只有同一命名空间 NameNode 的 `FileNotFoundException` 能确认旧 inode 已不存在。标记缺失、探测失败或身份不匹配保留待办。无绑定的存量文件、本地文件和格式元数据沿用大小/SHA 校验，存量内容相同的替换无法据此区分。仓库标记、`ice_objects` 及维护记录须随 Catalog 恢复。

本范围不包括外部 Iceberg/Hudi 清理、目录扫描式 orphan GC、分支/tag 管理入口或周期策略调度。原生 refs 保护仍遵守；发现不能安全解析的布局或保护证据保守拒绝。存量无交接记录读取继续保留。实现与源码依据不能代替验收，实际验证见 runner 报告。

### 内表手动数据文件合并

Master 从受管 Iceberg v2 表的固定读取版本中选择调用方指定的 Parquet 文件。支持无分区表与当前受管单一规格的 identity、day 布局，包括 NULL 分区。范围由固定基准 manifest 中的选定文件集合决定，TM 核对输入的规格 ID 与完整分区元组一致，并根据 Parquet footer 校验输出归属。无分区表使用空元组。可选 BIGINT 数字参数仍是附加范围约束，省略时从固定输入推导真实分区。分区比较使用标准 Iceberg 单值编码，区分空值、NULL、浮点正负零并保留全部 UUID 位；时间逻辑类型由同一固定 Schema/Spec 绑定。一次操作仅处理 2 到 32 个不同的当前快照文件、输入合计不超过 64 MiB。一个 Worker 任务沿普通 Parquet 读取和表写入路径逐行复制，产出一个新文件；TM 在 Begin 验证输入范围，在提交时从固定快照取原生文件描述并核对新旧记录总数。

固定 iceberg-cpp 的 `RewriteFiles` 使用 `ValidateFromSnapshot` 检查新增的行级删除，通过必需删除文件检查拒绝已被替换的输入，并发布 `replace` 快照。选中范围之外的并发追加保留。旧文件继续随保留快照和读事务可读，物理回收由快照过期与 GC 管理。发布仍经过现有所有权、CAS 和原子回执流程，已封存写入按原日志或原请求恢复。

分区表的只读预览在表级共享锁内固定当前表头，使用原生快照扫描读取 manifest，并核对精确分区值和文件资格。候选按大小与路径排序，单文件最多 32 MiB，整组沿用执行上限。预览不建立持久 pin；提交命令消费原基准与文件集合，Begin 在当前快照复核输入存活，原生 RewriteFiles 在发布时继续检查随后发生的冲突。

单分区合并的操作查询和恢复以 catalog、命名空间、表名和 operation ID 找回原始持久请求。查询可返回持久状态或原始提交回执。恢复通过相同表锁接续已封存结果，保留原输入与输出集合。确认的冲突将原因、终止状态及已确认候选的回收登记一起持久化。提交状态未知仍按原身份确认发布结果；未封存的计算不由恢复入口重新发起。

自动数据文件合并默认开启。Master 定期轮询已注册的受管表和已映射 PG 命名空间中的受管表。有在途待办时优先恢复原操作，停用新合并也继续恢复。TM 在固定快照从 manifest 取得文件规格 ID 和分区元组，按与重写输入校验相同的标准单值编码分组，再按文件大小选择候选。每组保持原分区规格和值。自动预览在释放表锁后扫描，TM 同一时刻只执行一次自动预览；快照过期或文件失效时由既有重试与 Begin 校验处理。Master 以计划输入字节数控制派发间隔，Registry 用可调度槽位的可配置比例限制后台 Attempt 预留，默认向下取整至 10% 对应的槽位数。待办记录与读取日志共用 Catalog 的 Master 代次校验。待办固定原快照、文件组和操作 ID。实际任务沿普通查询和 Worker 单组写入路径，TM 持有提交状态及回执。重启时按原 ID 查询并恢复已封存输出。对已登记且尚未封存的操作，Master 核对原写入日志和待办，并等待读事务日志确认原参与 Worker 退出。接入 Catalog 时 Registry 可以使用[同一网络命名空间的继任证据](../reference/protocols/cluster.md)，换盘无需恢复锁文件。独立服务继续使用同目录继任证据。Worker 持有独占锁时持久化实例 ID、启动序列标识和单调代次。续任实例经反向 Inventory 验证后，Registry 核对原派发记录中的 Worker ID、目录及锁文件身份、启动序列标识，并要求代次严格更高。v3 读事务日志沿用直接前任匹配，更早的日志及缺少证据的实例沿用 CloseQuery。TM 持表锁仅裁决仍处于 preparing 的操作，Seal 已完成时改走原提交。确认放弃后才能用新 ID 重新预览和派发；缺少退出证明时保留原待办。重启后若 TM 未登记且本地交接日志不存在，原 Master 已退出且未进入 BeginWrite，可重新预览。若交接日志已落盘，TM 以原完整请求在表锁内写入持久 aborted 记录，或者返回已登记状态；迟到的 BeginWrite 遇到 aborted 会报冲突。

TM 在表头发布事务中按稳定表 ID 合并数据文件检查通知，Master 按纳管范围分页取待办。确认消费时匹配表 ID 和已处理的元信息版本，保留检查期间到达的新版本。每张表最近一次未选出可执行组的快照和选组策略持久保存。当前快照及策略一致时跳过 manifest 预览，因而只改变元信息的发布可以直接确认。缺失或损坏的记录可以由预览重建。低频命名空间补查负责发现原有表并修复遗漏。

自动数据文件合并默认由 Master 启动同机独立选表进程，也可配置为 Master 内嵌。独立进程通过继承的本机私有 socket 返回固定快照和候选文件组，不监听集群端口。两种模式共用表检查逻辑，并通过 Master 根目录的选择器锁互斥。Master 负责在途日志交接、查询准入、Worker 槽位和恢复调度，Worker 写出文件，TM 验证与提交快照。选表进程退出后由 Master 重启，恢复和模式切换仍从已持久化的 operation ID 和固定文件组接续。

### 内表 manifest 自动合并

元信息进程对受管、单一无分区规格、仅含数据 manifest 的 Iceberg v2 内表执行后台合并。发布表头时在同一 SQLite 事务更新每张表最新待检查的 metadata URI。后台独立读取 manifest list，以标准 `commit.manifest.target-size-bytes`（默认 8 MiB）的一半识别小 manifest。达到 `LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT`（默认 100，0 停止新任务触发）时按大小选择一批，最多 128 个输入且总输入字节数受目标大小约束；原生 writer 按目标大小滚动。升级时一次性登记已有表头。读取失败的检查持久移至队尾，表头更新合并到原有检查项。检查优先复用经发布回执摘要验证的本地元数据和 manifest list 副本，缺少副本时从 warehouse 读取。关闭触发后已入队任务仍可恢复。

消费检查标记、登记操作和持久任务在同一 SQLite 事务完成。任务固定原表 ID 和 metadata URI，只发布一次，前台写入可以在后台准备 HDFS 文件期间提交。原表头已变时 CAS 拒绝候选，后台用新表头的持久检查标记重新评估。发布前重启按原任务重新构建，旧代次已确认对象交给所有权回收队列；发布成功时表头、回执和任务 done 同一事务生效，重启不再发布。文件关闭身份未知的候选继续按现有保守回收规则保留。

依据 Apache Iceberg 1.10.0 的 [BaseRewriteManifests](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/BaseRewriteManifests.java) 与 [TestRewriteManifests](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/test/java/org/apache/iceberg/TestRewriteManifests.java)。固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 提供 SnapshotUpdate、原生事务、ManifestReader 与 RollingManifestWriter。合并只复制活跃条目并校验数量，保留原始 snapshot ID、data/file sequence 和文件统计，以 EXISTING 条目发布标准 replace 快照。旧快照及其 manifest 仍由原快照过期、读取保护与 GC 合同管理。

### 内表删除与同名重建

受管内表通过独立服务的 DropTable / DropTableStatus 接口删除。请求显式提供 operation、预期 table ID、预期 metadata URI，以及 retain/purge 模式。服务先查原 operation 回执，参数不同拒绝；原回执只确认旧对象，不重新解析当前同名表。外部目录拒绝该接口。

删除通过原生 SqlCatalog::DropTable(purge=false) 进入带明确上下文的 Store：在同一 SQLite 事务中校验身份/head、拒绝未结束写入与未完成维护、保存 ice_drops 的最后元信息锚点、删除活动 ice_tables 名称登记并写入全局管理回执。事务提交是名称删除的生效点；前台不扫描清单、不删除 HDFS 文件。retain 状态为 retained，不产生后续删除；purge 初始 waiting_readers，后台完整规划后进入 deleting，清单完成后 done。提交后错误只保留清理进度/error，不复活名称或否认已提交删除。

读取的 ice_read_identity 保存 transaction ID、稳定 table ID、原 metadata 和 revision；旧记录只按原 metadata 与提交记录唯一证明的身份回填。无法证明的活跃读取阻止删除，不按当前同名表猜测。新获取携带预期 table ID，与固定 revision 一起原子校验；已有 transaction 重放按原身份返回，结束/取消不依赖活动表头。执行作用域日志 v2 在获取前保存预期身份，v1 日志仍可按原 transaction ID 收尾。Master/Worker 的排空确认和未知退出继续保护，无 TTL 强制释放。

同名新表使用新 table ID、新原生 UUID、新建表 operation；新表目录采用 warehouse/CATALOG_ID/.tables/TABLE_ID，存量表不搬迁。Worker 使用描述中的原生表位置，TM 依据该位置校验候选。历史版本、回执、读取根和删除任务按稳定身份关联，不能借新名称查旧对象。PG 映射的 table_id 固定对象身份；执行刷新同时检查身份及 Schema。存量有固定来源身份但没有 table_id 的 PG 映射需要管理员显式刷新，不能悄然绑定到同名新表。

purge 等待旧表全部读取退出后，使用固定原生元信息枚举所有快照与 manifest 全部条目，并合并旧表已确认的提交所有权对象。原提交回执先转为独立结果；完整清单与永久 URI 围栏封存后才允许删除。每批从持久游标之后按路径取最多 32 个未完成对象，扫描到尾部后回到开头重试。存储删除失败的对象保留待办，操作错误与游标原子记录，后续候选继续。重启沿原游标接续；旧清单没有游标时从开头开始。任一对象未完成时保持 deleting。使用与[快照过期](#内表快照过期与文件-gc)相同的独立维护 IO 和非递归删除合同。带 HDFS 身份绑定的文件按 inode 对账，其他文件继续核对大小和 SHA。未知创建和未确认对象不纳入，不能声称全目录无 orphan。禁止 GC 的配置、统计文件等当前未支持的所有权证据、规划读取错误和身份变化均保留 pending/error，不当作空清单或清理完成。重启从 ice_drops 和封存清单接续，不要求旧表名存在，不根据目录内容重建候选。

### 内表 SQL DROP TABLE

首期只接单张受管内表的顶层自动提交 DROP TABLE，使用可写 READ COMMITTED 和 RESTRICT。映射须有稳定表 ID、唯一 mapping UUID，且为独立关系。PG 复用原生表或 schema owner 权限、AccessExclusiveLock、依赖检查及关系缓存失效。映射选项由管理员维护。启用 DDL event trigger 的部署拒绝该操作，恢复也遵守此门禁；使用最新目录快照检查已启用触发器，并在原生 DROP 的窄作用域内禁用事件投递，防止并发启用后以后台身份执行触发器。

PG 先在本地未提交事务中执行原生 DROP FOREIGN TABLE RESTRICT，再准备远端 DROP。元信息服务冻结表 ID 和 metadata URI，经原子删表事务解除名称并创建 purge 记录。DROP 控制回执只包含原对象身份和删除结果，不加载已删除的 Schema 或 HDFS 对象。未提交的操作可持久终止，提交事务核对终止围栏。已提交的结果来自原删表回执，文件回收独立推进。

PG 将原映射删除和应用回执一起持久提交，使用 PostgreSQL 17.4 ForceSyncCommit 保证本地 WAL 持久化。后台在后续独立事务逐项确认回执。手工恢复应用待办并逐项记录错误，确认由后台负责。远端已提交而 PG 尚未提交时，恢复按原映射 UUID、稳定表 ID 与注册来源重做本地 RESTRICT。原 UUID 已消失则确认原映射已移除。同名替代保留。新增依赖或身份变化导致恢复失败时，持久记录诊断，保留待恢复状态。Master 首次解析注册来源，DROP 恢复及确认按元信息服务保存的原操作身份路由。

同一 PG 中活动 Portal 的关系锁可阻塞 DROP。其他已经取得读取保护的执行继续使用原快照，GC 按旧表 ID 等待。PG 映射删除后，缓存计划由原生 relcache 通知失效。PG 重新解析的语句可按原生规则绑定显式登记的新表，旧执行身份仍受原表 ID 约束。

依据为固定 iceberg-cpp 62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9 的 SqlCatalog::DropTable 与 sql_catalog_test.cc 删除合同，以及 Iceberg Java 1.10.0 JdbcCatalog.dropTable、CatalogUtil.dropTableData、CatalogTests.testDropTableWithPurge/testDropTableWithoutPurge 与 TestJdbcCatalog.testDropTableWithoutMetadataFile。采用原生目录删除和文件枚举语义；分布式读者保护与持久清理恢复是 Lemo 的适配。未调用当前 C++ purge=true 的有限元信息删除，也未引入 Java 生产运行时；未运行上游测试。

调用链见[固定读取生命周期参考](../reference/scan-planning.md#固定读取上下文的生命周期核对)，管理接口见[读取事务](../guides/tables/internal.md#读取保护与回收)。

参考源码固定为 Doris `7126cf65d96ebc43fce0906f51e92c1a2ccf24a6` 的 [CatalogMgr](https://github.com/apache/doris/blob/7126cf65d96ebc43fce0906f51e92c1a2ccf24a6/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、同目录的 InternalCatalog/ExternalCatalog/ExternalDatabase/ExternalTable，以及 catalog/Database；Iceberg `75f9451d9e82500588d3ea075e301810b302a0ff` 的 [PartitionSpec](https://github.com/apache/iceberg/blob/75f9451d9e82500588d3ea075e301810b302a0ff/api/src/main/java/org/apache/iceberg/PartitionSpec.java)、同目录的 PartitionField 与 core/TableMetadata。它们固定本节源码考察依据，不替换既有运行依赖，也不代表整体移植。Doris 的 Tablet、Replica、原生存储版本及数据索引不在本次模型范围。

## Schema 与 SQL 映射

### 内表新增可空列

`AddNullableColumn` 以 operation、稳定 table ID、期望 metadata location/schema ID 和列名/类型固定请求。仅受管无分区 v2 的既有标量类型，追加一个顶层 optional 字段；拒绝大小写折叠重名和读取保留名。字段 ID、schema ID、last-column-id、历史 schemas 由原生 Iceberg 分配和维护，不接受调用方分配实际 ID，不生成数据快照。元信息文件是唯一定义权威。

使用固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Transaction::NewUpdateSchema` / `UpdateSchema::AddColumn`。Schema 更新不可重基；原子表头 CAS 与原回执使用同一 SQLite 事务。正常提交直接用 native Commit 返回表生成结果，不再重读远端 JSON。`ice_schema_updates` 仅登记操作类别和基准 URI；状态、回执仍由 `ice_operations` 管理，基准属于维护 GC 的保护根。发布前崩溃重放同一请求，发布后崩溃先确认原回执；终态结果持久化后即使旧 JSON 被回收仍可重放。状态和显式放弃不得将未知提交当成未提交。

数据写入继续严格校验完整 Schema/ID。新增列先发布时，旧 Schema 未提交写入返回 Conflict，不能自动升级或补 NULL 续交；旧写入先发布则旧基准 Schema 请求冲突。未终结操作阻止删表，原稳定身份隔离同名重建。

固定读取由 metadata revision 的 current-schema-id 决定投影，显式 `UseSnapshot(...).Project(current_schema)`；snapshot ID 不替代 Schema/目录版本。已有读取保留原 Schema，新读取可读到相同 snapshot 下的新 Schema。内表固定来源显式携带原 Iceberg 字段 ID 到 Worker，DuckDB 原生 `read_parquet(schema=...)` 按 ID 对齐，缺 optional 字段补类型化 NULL。读取前逐文件拒绝缺失/重复/非正 ID、已知 ID 类型不符或缺 required 字段；文件名称、位置及第一个文件均不决定投影。普通文件和 Shuffle 保持原严格合同。

前端完整 Schema 和稳定身份执行前复核；旧 PG 映射或 PREPARE 在新执行时拒绝。通过元信息 API 在 PG 外改变定义时，管理员同步本地 FOREIGN TABLE 后重新准备。SQL 新增列的自动同步与 PG 原生失效见下节；不提供跨独立 PG 实例的主动同步。已开始的 Portal 持有固定读作用域继续读取旧定义；未开始执行的旧计划必须重新校验。

实际查阅原生 `update_schema_test::AddOptionalColumn`、`table_requirements_test` AddSchema/SetCurrentSchema、`transaction_test` 非重试冲突测试、Parquet 可选缺列/required 缺列投影测试；DuckDB 2.0.0 `MultiFileReader` schema map、`FieldIdMapper` 与 `test_parquet_schema.test`。采用原生分配/非重基/CAS、字段 ID 投影；分布式读取 pin、PG 映射与持久回执是 Lemo 适配，不移入上游执行引擎。未运行上游测试，不包含重命名、删除/类型变化、默认值、嵌套或分区演进。

### SQL 新增可空列与 PG 映射恢复

SQL `ALTER TABLE` 经 PG Utility 钩子接入受管内表。只允许在可写 READ COMMITTED 自动提交语句中为一张无分区受管 v2 表增加一个顶层可空列。[PG 入口](../../modules/frontend/postgres/src/pg/ddl.c)校验[建表和加列类型](../guides/tables/internal.md#建表加列与分区选型)，不开放默认值、NOT NULL、生成列、域、collation/存储修饰、IF NOT EXISTS、多子命令、继承父子映射、显式事务、子事务或 pipeline。显式 `ALTER FOREIGN TABLE` 保留管理员本地映射维护用途。

PG 复用 17.4 `PreventInTransactionBlock`、`AlterTableLookupRelation`、原生 ALTER、owner 检查、AccessExclusiveLock 及目录失效。请求只携带 owned 元信息值，不将 SQL 文本或 PG 指针发往 Master。Master 校验 principal、注册来源和内表归属，由入口回调连接独立元信息服务，不新增 DDL 提交权威或计算阶段。

元信息服务 `SchemaControl` 的 prepare/commit/recover/list/ack 组成一个固定的恢复协议。prepare 在同一 SQLite 事务中登记已有 Schema intent 与不可变客户端归属、原请求、基准 Schema 和原生提交请求；基准继续作为 GC 根。后续 commit 只执行原生 Schema 事务，回执为提交的唯一依据。状态与 Schema 仍来自原有操作及标准元信息；客户端 sidecar 是派生的恢复信封。成功提交不生成数据快照、不自动重基。

PG 每个配置数据库有持久 origin，每个映射有独立 `mapping_id` UUID。PG 取得表锁后准备远端操作，在本地未提交事务中完成原生 ALTER，再确认远端提交，将本地应用回执与目录变更一起提交。只有 PG 已提交的回执，才在下一事务中确认远端同步完成。未知或取消保留原 operation 并报告 08007；确定的版本冲突报告 40001。本地回滚不表示远端回滚。

一个受 PG 管理的后台进程枚举本 origin 的待同步操作。原映射存在时先获取同一 AccessExclusiveLock；活跃 DDL/Portal 的锁不能被超时或租约绕开。未发布操作由服务串行确认并 abort，晚到的原提交受同一终态围栏；已发布而本地未提交时，仅在稳定表 ID、映射 UUID、原 Schema 前缀与一个 optional 新字段完全吻合时补齐本地映射及回执；本地回执已存在则只确认，不再次 ALTER。

旧 UUID 已不存在时，不跟随同名对象，记录 `mapping_removed` 本地终态与诊断，下一事务确认工作流结束；远端原始提交结果保持不变。映射仍存在但身份/定义发生不兼容变化时保留错误，不能猜测修复。后台按操作使用原生子事务隔离失败，错误写入本地控制目录；管理员可查询 `pg_catalog.lemo_ddl_status()` 或调用 `pg_catalog.lemo_recover_ddl()`。服务不可达只重试观察，不根据经过时间判断是否提交。PG 控制目录仅保存投影身份、回执及错误，固定内部 SPI 操作检查控制目录的所有者/关系种类、使用固定 pg_catalog search_path，并在退出时恢复原权限/GUC/规划作用域，不开放本地业务执行。

同一 PG 数据库通过原生 sinval 使依赖该关系的缓存计划失效。显式列计划可重分析；固定结果描述的 SELECT * 在结果类型变化时按 PG 规则拒绝。跨独立 PG 实例和其他别名映射的主动同步未开放，完整固定 Schema 校验继续拒绝陈旧定义。现有读取作用域及旧 Schema 写入冲突规则不变。

实际上游依据：PostgreSQL REL_17_4 的 utility.c、tablecmds.c、xact.c、inval.c、plancache.c，alter_table/foreign_data/plancache 回归，worker_spi 后台进程示例，以及 pl_exec.c/spi.c 的原生子事务、命令计数与快照处理，以及 fmgr.c 的 GUC 保存/恢复作用域。复用既有 Portal ABI 2 补丁，无新增 PG 内核补丁。Iceberg 仍为上节固定提交的 UpdateSchema/Transaction 与 optional/non-retryable 测试；跨进程回执及 PG 投影恢复是本项目适配。未运行上游测试。

### 内表 SQL CREATE TABLE 与受管来源发现

部署为指定 PG 数据库预建 schema 和受管 Iceberg namespace，在 Master 配置 `--managed-namespace PG_SCHEMA=CATALOG.NAMESPACE`。PG 采用原生命名空间解析和权限检查。由 PG 管理员执行单表、可写 READ COMMITTED 自动提交 CREATE TABLE，目标为永久的标准 Iceberg v2 内表；默认无分区，也可在创建时固定[单列 identity](#内表单列-identity-分区)、[单列 day](#受管表单列-day-分区) 或[多字段规格](#固定规格的多字段分区)。列仅支持既有标量类型及可空性。PG 的 foreign table 采用原生 CreateForeignTable，实际调用者承担所有者和 server USAGE 检查，FDW validator 继续限制映射选项。恢复使用已登记且仍匹配的原管理员身份。该路径保留既有 DDL event trigger 门禁。

Master 的受管来源解析根据配置将保留标识 `managed:PG_SCHEMA:TABLE` 解析为完整业务表名。描述、固定读、INSERT 与 SQL DDL 使用相同规则，允许同一配置下的受管表按需解析。静态来源仍沿原入口，动态来源不会登记到另一份持久目录。PG 映射保存稳定 table_id，读取及写入继续核验对象身份和固定版本。

PG 在解析原 schema OID 后，用数据库作用域的事务级名称锁协调 CREATE 和恢复。服务 prepare 在同一 SQLite 事务中保存原生建表 intent 和 DDL 恢复信息，冻结命名空间、拟分配表 ID、列定义、origin、mapping UUID 和 PG schema/owner 身份。PG 创建未提交映射，再请求服务通过现有 Iceberg Catalog 发布。SQLite 的表名唯一约束与原子提交回执决定跨前端及管理接口的同名竞争。原 operation 的结果永不跟随当前同名表。

未发布操作在服务串行边界内确认并终止，迟到提交受终态围栏约束。已发布操作按原名称锁、原配置、PG schema 身份与表 ID 恢复，提交映射与回执时保证本地 WAL 持久化。恢复遇到同名 PG 对象、schema 换代、原角色变化或远端定义变化时保留诊断，不能覆盖目标。恢复请求检查时，远端旧表已被删除或同名替换则结束旧投影任务。管理接口在检查之后并发变更时，PG 映射仍固定旧 ID，后续访问会拒绝旧对象，管理员可按正常映射维护流程处理。手工恢复事务不能提前 ack，后台独立确认。无任何 namespace 配置变更时 Master 无须表级重配或刷新。

## 验证边界与后续项

<a id="managed-iceberg-v1-followups"></a>
### 受管内表 V1 后续验证与能力边界

- **HDFS 中断上传留下的不完整文件。** 受管分区表由 Worker 的 `LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND=native` 选择原生写入。未分区表由 [Master](../../modules/query/integration/src/query_write_preparation.cpp) 根据同一配置填写上传登记地址，[Worker](../../modules/cluster/worker/src/table_write.hpp) 据此选择原生写入。两条路径共用上传登记与回收，未分区路径的登记和关闭清单均为单文件。原生 CREATE 返回 inode，Worker 在发送文件数据前由 TM 持久绑定。TM 仅处理已裁决落选或已放弃的上传，确认原路径仍指向该 inode 且该 inode 已关闭后，按 inode 路径执行非递归删除。重试以该 inode 是否仍存在判定删除是否完成。原路径已替换而旧 inode 仍存在时保留记录。未绑定 inode 的上传继续沿用完整文件核验。TM 默认等待 HDFS 关闭文件。配置 `LEMO_METADATA_HDFS_LEASE_CLIENT_PATH` 为 Hadoop `hdfs` 可执行文件的绝对路径，并设置同一 warehouse 的 `LEMO_STORAGE_HDFS_RPC_ENDPOINT` 后，后台可对已裁决落选或放弃且仍未关闭的绑定 inode 发起一次 `recoverLease`。TM 全局至少间隔 5 秒启动一次恢复尝试，同一 inode 至少间隔 60 秒。每次先用 warehouse 配置的后端创建临时探针，并要求 Hadoop 客户端通过 RPC 看到同一探针，才允许调用恢复。每次客户端调用最多等待 10 秒，使用该 Hadoop 客户端配置的身份和权限。调用结果不授权删除，后台继续核对 HDFS 关闭状态和原路径身份。原路径已替换时仍可恢复旧 inode，但保留旧 inode 和待回收记录。[真实 HDFS 专项](../testing/environments/hdfs.md#标准-iceberg-内表的真实-hdfs-验收)使用原生 writer 和 Metadata API 验证了未关闭 inode 跨重启保留、删除回复丢失后的重启确认，以及同路径替换保护。
- **长期运行验证（待补）。** 在多 Worker 持续追加、并发读取和后台维护同时运行时，量化回收积压、manifest 数量、扫描规划耗时和重启恢复时间。固定负载、采样窗口及故障边界后再作生产容量判断。
- **后续能力（待设计）。** 分区规格演进、多字段显式覆盖、identity 和 day 以外的分区变换、扩展行级变更及分区表 manifest 合并按各自边界推进。先以标准 Iceberg 格式、历史快照兼容与并发恢复作为验收条件。
