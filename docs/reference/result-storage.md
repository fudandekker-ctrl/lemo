# 查询结果存储实现参考

角色、成功发布及保留期限由[Master 结果生命周期](../design/master.md#result-storage-modes)维护；本页描述当前调用链、适配与取消边界。配置见[存储模式指南](../guides/deployment/cluster.md#远端结果存储)，上游差异见[源码对照](../work-items/remote-query-results.md)。业务表数据提交不属于查询结果存储。

<a id="result-publication-handoff"></a>
## 发布、读取与责任交接

[QueryService](../../modules/query/runtime/master/src/query/query_service.cpp) 根据提交接口和部署配置选择交付方式。cluster 模式下所有用户读查询共用分区保留路径，内部维护和表写入不参与。

普通远程读的执行线程持有一次 [RemoteResultHandoff](../../modules/query/runtime/master/src/query/remote_result_handoff.hpp)。Coordinator 在进入发布锁前复制最终有序文件描述和清单指纹，发布决定生效时才启用异常清理。动作返回后核对执行身份、交付形式、指纹及每个文件的 Attempt、输出序号、Worker、实例、键和摘要。服务在登记锁内将原清单移交查询记录，随后才能发起归档。已发布结果不再触发缓存回退。零任务封存结果不产生文件释放请求。

发布后至接管前的异常在锁外按原实例和键调用 `ReleaseResult`，沿用一个生命周期 RPC 超时预算，整批共享。读者仍在排空、回复未知或预算耗尽时记录 `remote_result_release_unconfirmed`，保留原错误。剩余清理由 Worker 的租约和后台回收接续。临时交接没有持久日志，不能保证 master 进程退出前完成主动释放。独立调用 Coordinator 的消费者仍自行管理交付值。[隔离片段 Job](../development/develop-execute.md#fragment-remote-delivery) 要求远程交付前已有服务交接对象，独立调用在派发前拒绝。

| 提交入口 | 交付方式 | 消费与重启 |
|---|---|---|
| [DuckDB Frontend](../../modules/frontend/duckdb/src/service.cpp)、[PG](../../modules/frontend/postgres/src/pg_session.hpp) 和 [Spark SQL CLI](../../modules/frontend/spark_sql/src/cli.cpp) 的游标查询 | `SubmitCursorPlan` → `RemotePartitions` | Master 按分区顺序转发 Worker 解码的有界批次。接入 Catalog 的 S3/HDFS 结果完成归档后可跨重启重新打开。 |
| [`cluster-submit` / `cluster-sql`](../../modules/application/src/cluster.cpp) 的显式 NativeQuery | `SubmitPlan` → `RemotePartitions` | 由 CLI 通过 [Master 游标](protocols/frontend-master.md#分区结果与结果游标)按批导出单文件。封存空结果按 Schema 导出。 |

分区交付经 [Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 的 `prepare_result_files` 进入 `prepare_remote_results`。对 SELECT，优先保留指定结果端口的所有非空输出。若该端口有文件但全部为零行，保留首个文件。完全没有 Task 的情形见[封存的终端空结果](#sealed-empty-result)。

[Worker RPC](../../modules/cluster/worker/src/server.cpp) 接收 `RetainResult`。[ResultStore](../../modules/cluster/worker/src/result_store.cpp) 核对选中产物并登记独立结果租约，原生 HDFS 直写时直接保留已封存的候选。Master 的 RemoteCursor 在读取时按文件顺序调用 Worker，分区结束后关闭该分区游标并把下一个分区的序号重置为 0。客户端所见批次序号连续，只有最后一个分区结束才返回最终 EOF。

本地 retained result 的硬链接与原 Task 名称独立：原名称清理可改变 inode ctime，
不表示已发布内容变化。结果读取适配只对严格指纹读取期间的稳定性失败重读一次；
每次仍执行完整稳定性检查，最终大小和 SHA-256 必须匹配原租约回执。
第二次稳定性失败、内容摘要不符、取消及其它 I/O 错误均传播，不放宽通用指纹合同。
本边界由 `worker_result_store` 的可控 unlink、内容变化、重复变化及取消场景覆盖；
Release 聚焦验证 `runs/release-repair-20261215-validation/report.html` 中的
`worker_result_store`、`foundation_file_contract`、原 direct-Join AQE E2E 均通过；
此证据限本机，未证明所有存储模式或远端平台。


HDFS 结果消费及表 FileIO 与 Task 复用原生 `HdfsReadSession`。S3 查询结果上传复用固定 DuckDB/httpfs 文件句柄和上传生命周期，业务表发布保持原实现；HDFS 原生结果模式在最终端口直写候选，WebHDFS 兼容模式继续上传已选文件。S3/WebHDFS 确认上传后立即解除独立暂存文件，原 Task 名称按原规则回收。远端结果只通过 ReadResult 消费。接口、后端选择及分段失败边界分别见 [HDFS 指南](../guides/storage/hdfs.md)与 [S3 指南](../guides/storage/s3.md)。

远端消费先核对发布长度。原生 HDFS 当前进程保留的已封存候选按[直读规则](../guides/storage/hdfs.md#select-结果读取与校验)交给 ParquetResultStream，消费时不重新计算内容摘要。旧结果、重启恢复的归档、兼容上传的 HDFS 结果和 S3 结果仍在首行前校验全文摘要。Cursor 在等待其互斥锁前中断远端准备，ParquetResultStream 使用固定内核的永久停止标记，避免 I/O 重试清除取消状态。

发布适配记录是否已进入可能派发写入的边界：false 才证明本次调用尚未产生远端创建责任；true 不代表已确认发包或成功。S3 查询结果由 DuckDB/httpfs 原样上传已选文件，首个 Write/完成边界后即保守保留责任；SDK 缓冲或失败中止不能误判为无副作用。完整应答记录 confirmed；可能派发但未确认继续保留远端责任。未知 HDFS CREATE 同样不能凭 404 归还额度，必须先观察到固定内容后再删独占路径。RetainResult 通过取消 token 直接中断在途 gRPC，并排空客户端完成回调；ReadResult 接收游标关闭 token，直接取消单次 RPC 并等调用退出后回收上下文。

首次保留 `RetainResult` 和每次 `ReadResult` 各有独立的 60 秒 RPC 期限。修改或关闭 `--task-execution-timeout-ms` 不会调整该期限。续租和关闭使用各自的控制期限，见[期限配置与验证](query-parameters.md#scheduler-check)。CloseQuery 只中断仍在发布的结果，不撤销已交付独立租约。

结果保留可能执行远端完整上传，RPC 使用普通 Control 工作池；CloseQuery、ReleaseResult、CancelTask 继续使用 Lifecycle 池，两个并发停顿上传不能阻塞取消与关闭。

Coordinator 的私有 `ResultRetentionBatch` 使用完成回调、取消通知和实际续租期限唤醒。每查询默认最多 4 个请求，同一 endpoint/incarnation 最多 1 个；`--query-result-retain-concurrency 1` 保留串行准入的保守路径，上限为 4。按 Worker 轮转，沿用原 RPC 池/额度，不增加线程或全局调度权威。完成顺序不改变选中分区及输出顺序。

每次保留派发前先登记确定性结果身份；任一失败停止接纳、取消并排空其余客户端请求，原失败仍归属准确的生产 Task，查询取消优先。客户端退出不证明服务端 PUT/CREATE 已停止，未知上传、独立结果文件、保留字节及删除责任仍归原 Worker ResultStore；失败清理继续 ReleaseResult/CloseQuery，后台 reaper 不变。并发窗口不改变单次 RPC 期限。

发布前若保留失败触发 DAG 补算，Coordinator 保留已尝试的结果清单，包括没有收到答复的请求。重新选择后，按 Worker 地址、实例和结果键核对，只对退出选择的键单独请求释放。对仍选中的输出再次调用 RetainResult，由 Worker 检查清单、长度、摘要和租约状态。健康分区可以续租，已经进入回收的结果不能重新启用。对整个查询提前释放会连带撤销健康分区，尤其远端文件要等后台删除，下一轮可能因此误判另一个分区丢失。未发布即终止时，仍按原查询清理尝试过的保留请求。

原生 SDK 的 `rust/src/hdfs/proxy.rs` 对连接重试和 NameNode 切换都会重发调用，而 `connection.rs` 为每次重发分配新 call ID。创建第一次请求可能在远端迟到；即使后续重试拿到成功句柄，也不能据此证明旧 CREATE 已停止。因此适配仅对方法 `create` 禁止这两层自动重发，读取等保留原机制；首发结果不确定继续持有责任。准备入口核对原始固定 Git 源码，只修改私有 Cargo 缓存，明确重编 Release 的 hdfs-native 包，并检查 Cargo 的非 fresh 编译证据后记录收据，不能用旧包冒充修补后的制品。

固定 `hdfs-native` `8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72` 的 `FileWriter::close` 在 `complete=false` 后采用 10/20/40ms 起步、逐次翻倍并截断尾段的等待，累计退避 15.5 秒，保留原 RPC 错误传播/超时和确认成功后的关闭/发布条件；不增加执行阶段或 Worker 协议。策略源码由受管准备入口放入固定原生包，强制重编及输出校验不变。

对于配置归档的远端 SELECT，QueryService 取得已保留的结果描述后先写 pending，再逐 key 调用 `ArchiveResult` 并核对回执，持久化 committed 后发布 succeeded。ResultStore 持久确认文件，分别按读者和期限保护生命周期，由原 reaper 删除。HdfsResultStore 在 CREATE 前写意图，未知创建保持隔离。重启只根据稳定元信息确认可重新打开的结果。

失败边界：最终 committed 写入结果未知时，先保守保留已归档文件，不能按 pending 撤销；重启按持久标志解决结果。WebHDFS 兼容上传在网络写入前持久化 intent、确认后持久化 receipt，归档前重启也保留清理责任。未封存原生候选的精确字节数可能尚未持久化，恢复时保守预留整个候选预算，删除完成前不归还；未知 CREATE 继续占用预留和准入围栏。

归档清理入队与消费续租共用查询锁，已入队/正在关闭时返回可重试 Busy，续租确认与关闭由同一围栏保护；Query ID 按摘要形成路径段，保留任意合法 Task 身份。恢复后的已归档原生候选继续持有原候选额度，直到结果持久回执在物理删除后移除；不能因责任有持久记录就提前退款。

## 路径、原生调用与清理

结果前缀专用于临时结果，Worker incarnation 与完整 Attempt/output 身份隔离实例及重试。远端 I/O 不占用 Worker 状态锁；正在发布、打开或读取的对象不能被并发清理移除。配置错误在接纳查询前拒绝，不静默回退 local。远端删除失败保留所有者、诊断和额度，由原 reaper 重试，不阻塞 CloseQuery 响应。

原生客户端 `FileWriter`、Replicated/Striped writer 的错误出口保留固定上游写协议及恢复选择；发送、ACK、心跳任务执行 abort-and-join，子任务退出后才返回。取消前台等待不表示后台关闭已停止，其他文件仍可继续；关闭未确认的候选不发布，也不提前归还额度。

## 期限与恢复交接

[Catalog 适配器](../../modules/application/src/result_journal.hpp)在 `data/result-journals/<角色>-<公布地址摘要>/` 管理 owner、查询清单 q、文件回执 a 和候选 c。启动先绑定服务端口再按上一代声明所有权。读写核对代次，旧进程不能更新新代。会话内恢复索引可丢弃。

[Catalog](../../modules/catalog/transaction/src/iceberg/service.cpp) 按名称升序返回每页 1 至 16,384 条记录名，空目录允许首批为空。每个名称最长 242 字节，含 protobuf 字段开销最多 245 字节。加上不超过 4096 字节的所有者和消息开销，单页低于 4 MiB。启动期间该代尚未开始发布或回收。Catalog 在结果日志锁内扫描目录，只保留游标之后最小的一页，每页重扫目录，不在服务端保存跨请求游标。单页耗时仍受目录规模、磁盘速度与 RPC 期限影响。

[续页请求](protocols/transport.md)复核所有者和末名，换代后拒绝旧请求。同一代、目录未变时可重复读取同一页。接收端检查所有者、页长和跨页严格递增顺序，逐条调用 `LoadResultJournal`。续页失败、游标不前进或记录校验失败时终止启动。重启重新声明代次，从首页恢复，不从上次临时索引续跑。

原生 HDFS CREATE 返回未知且没有创建证明时，Worker 保留候选和额度。按日志中的 `uri_sha256` 在 Catalog 的 `data/result-journals/worker-<公布地址摘要>/` 中定位 `c-<摘要>` 候选记录，核对原操作、集群的创建记录和租约。仅文件名相符、单次查询不到对象或过期都不足以证明可删除。缺少证明时不自动裁决，禁止手工清空候选目录来释放额度。

成功结果期限、配置和所有者身份见[Master 生命周期合同](../design/master.md#result-storage-modes)。首次保留的 Worker 租约、客户端消费租约和归档期限各自生效。状态查询可续消费租约，不能延长归档期限。

1. Master 重启时读取 Catalog 的查询历史。只有已提交的记录才按成功结果恢复。未提交记录按失败处理并进入清理，不重跑 SQL。
2. 同一请求同时只能有一个活动游标。如果旧游标仍打开，先将它关闭。在保留期内，通过 [ClusterClient](../../modules/cluster/client/src/cluster.cpp) 用原请求 ID、一个新的游标 ID 和有效批次限制调用 `open_result`，从 `fetch_batch` 序号 0 开始。`cluster-result` 可用原请求 ID 从头下载。Worker 重启后按确认记录恢复远端 URI 和读取租约，删除等待活动游标退出。
3. 读取每个文件时，接入 Catalog 时 Master 按固定公布地址和稳定 Worker ID 查找已注册、存活且支持归档的实例，使用当前地址和 incarnation。打开游标成功不保证后续每个分区的所有者都已就绪。
4. 消费结束后关闭游标并释放请求。普通结果进入回收，未到期的已提交归档只解除本次消费关系。到期后停止接纳新读者，等读者排空并确认删除后再归还额度。

## 原生私有载体与公开结果类型

Task/Shuffle的[native boundary adapter](spark-plan.md#native-state-boundary-input)可以把HUGEINT中间列存为UUID carrier，并用完整native metadata恢复；这不等于公开结果已有相同恢复合同。当前[ParquetResultStream](../../modules/engine/executor/src/result_stream.cpp)按ResultDescriptor Schema直接read_parquet并核对类型，QueryService从选中末端stage输出取得result_schema，未按native IO metadata把UUID恢复为HUGEINT。不能将native RDD编译旁路的public_schema当作客户端实际消费的类型。

受限Spark聚合后继因此须在最终公开输出资格处拒绝需要private carrier转换的类型，中间state仍沿原codec；不能偷偷cast SUM或把UUID作为整数结果交付。HUGEINT完整公开结果支持留本owner后续：应由原ResultDescriptor/stream扩展明确native逻辑类型、载体、metadata复验与错误/取消交接，核对PG Describe/结果类型及恢复；必要公共协议变化另行讨论。该待办尚未实现，不扩展为现有旧链全部SUM行为结论，也不因本地batch state测试关闭。

有界标量子查询可在内部准备动作中读取单列 HUGEINT。实际 CollectLimit 最多交付两行及一个结果文件，读取方使用同一文件的原生类型元数据校验已有原生列适配，再把原生批次交给标量收集器。零行及多行仍按原有标量合同处理。公开 PG 输出继续通过已绑定的公开类型转换。

去关联的整数 SUM 可以经已有 Broadcast 准备动作传递 HUGEINT。准备动作在提交前将临时结果改成实际 Broadcast Exchange 并重新验证。消费方沿现有原生列适配校验文件类型与槽位，公开投影使用既有 NUMERIC 表示。

## 验证入口与限制

`native_fragment_archive` 的[单文件](../development/develop-execute.md#fragment-archive)及[多任务片段 Job 对照](../development/develop-execute.md#multi-task-archive)通过测试日志和模拟 WebHDFS 区分待提交、已提交但应答丢失、消费分离及启动时已到期。进程内重建 Master 和 Worker，未接入真实 Catalog 或生产读路由。八例待统一运行。

`metadata_runtime` 的 [result_journal_paging_contract](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp) 构造最长合法名称，检查原整份目录跨过传输上限时的分页、重读和换代。该用例不加载数万条真实记录。[模拟 HDFS 换盘用例](../../scripts/test_pg_iceberg.py)以单条分页验证应用端恢复和错误处理。

结果发布、消费、保留及重开由 `scheduler_lifecycle_contract`、`master_task_handoff`、`worker_output_contract`、`worker_result_store`、`result_cursor`、现行存储合同及 PG 对应入口分层覆盖。`cluster_service_remote_result` 使用模拟 WebHDFS 检查有序分区导出、重启和损坏文件拒绝。[空结果用例](../../modules/query/integration/tests/native_local_table_rdd_execution_test.cpp)检查归档重启、未提交记录和损坏的 Schema 回执。[PG 期限用例](../../scripts/test_pg_resident_catalog.py)检查游标打开事件中的读取期限。测试存在不等于当前制品已运行通过；具体证据要求见[测试规则](../testing/README.md)。真实 HDFS、S3、物理多机、故障族及性能须分别验证，不用本地 SDK/WebHDFS 夹具或旧结果替代。

<a id="sealed-empty-result"></a>
## 封存的终端空结果

零 Task 的结果 Stage 必须先由正式计划校验和原 DAGScheduler/OutputTracker 完成，Coordinator 才能在原 publication/cancel 锁下发布 `DeliveredQueryResult.sealed_empty`。其 receipt 是 `LEMO_EMPTY_RESULT 1\n` 加 `describe_schema(schema)` 的指纹；bytes 描述该元信息，不是 Parquet payload 字节数。只有 files.empty 不能推断成功。非零 Task 计算得到的零行文件继续沿原结果路径。

QueryService 对该资格建立只有 schema 和 EOF 的 ResultCursor，沿原 sequence 重放、取消、close 和 release 机制工作；本地/远端均不制造 Worker 租约或下载不存在的 key。QueryArtifact 显式携带 sealed_empty 与 empty_result descriptor。CLI 的显式文件导出按该封存 schema 由 DuckDB 写空 Parquet，仅做最终格式输出，不重新运行业务 SQL，也不作为选中 Attempt 的证明；其文件字节指纹不与 empty 元信息指纹混用。

现有 HDFS 结果历史增加 sealed_empty 字段。pending/committed 与期限仍沿原 owner，空结果无逐 Worker ArchiveResult；恢复要求明确标记、files=0 和 schema receipt 完全匹配。旧记录未设标记时仍要求文件，损坏或未提交记录不能打开为成功结果。不新增存储服务、结果保留权威或业务表提交路径。该分支只测试无文件持久化时不执行 HDFS 数据 IO，不代表 HDFS writer/数据恢复重新验收。
