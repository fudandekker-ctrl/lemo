# local / cluster 查询结果存储

状态：本地与远端结果租约已实现，专项及 PG 结果协议验证已完成；完整集成验收仍受下述既有失败项限制。真实三节点 HDFS 的远端输入、结果消费、回收及手动主备切换已专项验证；真实 S3 结果写入仍未验收。

当前实现与原 master 文件生命周期目标的职责差异、处理状态及待决事项统一见[master 结果存储设计](../design/master.md#result-storage-modes)；本页的专项完成声明不表示该目标已经闭合。

## 范围与完成条件

业务输入继续使用既有固定文件读取合同。本项只扩展普通 SELECT 的独立结果保留：local 保留 Worker 本地文件；cluster 由生产 Worker 发布到配置的 S3/HDFS 私有结果前缀。Shuffle、broadcast、spill 与进程日志不迁移。PG 仍按现有有界批次协议经 master 消费，master 不重新计算或汇集完整结果。

完成条件：两种模式的相同查询返回相同行序、NULL 与空结果；cluster 不以仅完成本地文件作为发布成功；取消、并发 hold、读者关闭与删除失败保留原租约、closed/draining 和额度语义；远端对象与本地暂存均由唯一所有者回收。配置错误必须在接纳查询前明确拒绝，不静默回退 local。

## 实施前调用链与复用边界

`NetworkCoordinator::prepare_result_files/prepare_remote_results` 将选中的末端输出交给 Worker `ResultStore::hold`。ResultStore 从 ArtifactLifecycle 取得源读者，校验完整指纹，保留独立文件并登记租约。QueryService 的 RemoteCursor 调用 Worker 结果批次接口；WorkerNode/ResultCursor/ParquetResultStream 解码，master 转发并维护游标。结果关闭及过期沿 ResultStore/reaper 删除，删除成功后才归还保留额度。

既有 S3 `publish_s3_file` 提供不覆盖的条件 PUT、发布 token 与不确定结果；`remove_s3_receipt` 提供完整摘要校验与条件 DELETE。本项实施前 HDFS 仅有 WebHDFS 读取，不能把已有远端输入读取宣称为远端结果写入；本项另补查询结果专用的 CREATE/DELETE。

## 上游依据与适配

已核对 Spark v4.0.1 `SparkPlan.executeToIterator`、`executeCollect` 和 `SparkPlanSuite`：分区结果消费与 SQL 计算分离。Spark 默认 SELECT 收集并不等于远端结果存储；本项远端保留是明确的项目需求，不宣称照搬 Spark 的结果落盘机制。

已核对 Hadoop rel/release-3.4.2 `WebHdfsFileSystem.create/rename/delete` 及 `TestWebHdfsFileSystemContract.testDatanodeCreateMissingParameter/testRootDir`：CREATE 的 overwrite 标志、NameNode/DataNode 交接和完成输出流，与路径删除是不同操作；DELETE 的布尔 false 不等于成功删除。实现保留不覆盖、完整写入后发布及明确失败，false 后另核对不存在。没有运行上游测试，不宣称已迁移 HDFS 业务表写入、认证或 HA。

## 必须落实的边界

- 结果存储是查询租约产物，不是 INSERT/CTAS 的业务提交，也不自动提供查询重启恢复。
- 前缀必须专用于临时结果；Worker incarnation 与完整 Attempt/output 身份隔离不同实例和重试。
- 不在 Worker 状态锁内执行远端 I/O；正在发布、打开或读取的对象不能被并发清理移除。
- 上传取消或应答丢失不能按“对象不存在”立即丢弃回收责任；必须区分已确认未发布、已确认发布和结果不确定。
- 远端删除失败保留所有者、诊断和额度，交给原 reaper 重试；不能阻塞 CloseQuery 的响应路径。
- Worker 重启及进程被强制终止后的孤儿清理需要有明确、可操作的保留凭据或存储生命周期策略，不能声称内存租约能跨重启完成清理。

## 实现边界与验证入口

`CSPARK_STORAGE_MODE=local|cluster` 选择结果存储策略，cluster 要求 `CSPARK_RESULT_ROOT`；来源仍由既有文件登记配置决定，不自动迁移。Worker ResultStore 保留私有 URI 和原 owner/incarnation/key 协议定位。上传在状态锁外执行，publishing 阻止消费与删除；release 只围栏并取消上传，reaper 关闭读者后删除远端及本地兼容副本。后者仍受原保留额度约束。

HDFS 结果消费及表 FileIO 与 Task 复用原生 HdfsReadSession，不再经回环 HTTP 桥；S3 查询结果上传复用固定 DuckDB/httpfs 文件句柄和上传生命周期，业务表发布与 HDFS CREATE 保持原实现。接口、后端选择及分段失败边界分别见 [HDFS 指南](../guides/storage/hdfs.md)与 [S3 指南](../guides/storage/s3.md)。

远端消费先完整核对摘要，再通过原 ParquetResultStream 读取；这会增加一次完整远端校验读取，不作为性能优化交付。HDFS 另核对结果大小及跨 Range 的固定 FileStatus。Cursor 在等待其互斥锁前中断远端准备，ParquetResultStream 使用固定内核的永久停止标记，避免 I/O 重试清除取消状态。

发布适配记录是否已进入可能派发写入的边界：false 才证明本次调用尚未产生远端创建责任；true 不代表已确认发包或成功。S3 查询结果由 DuckDB/httpfs 原样上传已选文件，首个 Write/完成边界后即保守保留责任；SDK 缓冲或失败中止不能误判为无副作用。完整应答记录 confirmed；可能派发但未确认继续保留远端责任。未知 HDFS CREATE 同样不能凭 404 归还额度，必须先观察到固定内容后再删独占路径。RetainResult 通过取消 token 直接中断在途 gRPC，并排空客户端完成回调；ReadResult 接收游标关闭 token，直接取消单次 RPC 并等调用退出后回收上下文。两者不新增工作线程或 wire 状态。上传与首次读批使用任务预算（至少 3 秒），不再沿用短控制 RPC 预算；CloseQuery 只中断仍在发布的结果，不撤销已交付独立租约。

聚焦入口为 `worker_output_contract`（并发发布/取消、独立持有、删除失败/reaper）、`result_cursor`（有界批次、重放、等待中关闭）、`s3_write` 和 `hdfs_transport`（生产 Worker 保留及读批、删除本地副本后远端消费、空结果、NULL/顺序和回收；生产 Coordinator 全局排序、超过 3 秒的上传、取消后晚到创建的回收），以及 `module_boundaries`、`documentation`。结果流、QueryService 与 PG 消费回归使用原 `result_stream`、`cluster_service`、`pg_resident_protocol`。接口夹具不是真实 MinIO/Hadoop 或物理多机验收；最终报告与独立审查单独核对。

宽入口的两个失败不属于本项完成声明：`cluster_service` 的 service-join ExplainPlan 在进入结果保留前，被既有公共非空证明合同拒绝（`aggregate_contract_fixture.cpp` 的 COUNT 输出 n 与 `physical.cpp` 的可空性推导冲突）；`pg_resident_protocol` 的 AQE 故障夹具用执行 ID 索引按请求 ID 建立的 Observe 表，在结果阶段前发生 KeyError。相关夹具、规划判断及观察 ID 逻辑与本项开始前一致，未对旧制品重新运行对照，也未在本项放宽其断言或修改规划/AQE。较窄的 `pg_native_query_protocol` 单独覆盖 PG 消费交接，不能替代上述恢复场景。

## 真实三节点 HDFS 专项边界

2026-11-06 在三个物理主机的独立非根分区目录，使用 Hadoop 3.4.2、固定 Java 8 及当前未提交源码指纹 `0236264d36a49694d54fcd311db08a93cd1392b8f5bb6abf9e980175289f09cb` 构建的 Linux Release，部署 2 NameNode、3 JournalNode、3 DataNode。53 个 SF10 Parquet 文件完整回读 SHA256 相同、块检查为三副本。独立 PG/master 和每机一个 Worker 读取 HDFS 输入、发布并消费 HDFS 查询结果；Q18/Q31/Q75 均与固定 DuckDB 2.0.0 的同文件参考结果相同。另验证 4096 行 Portal 分批消费、NULL/中文、空结果、消费后回收及 master 无完整结果文件镜像。

健康主备切换后显式重配 WebHDFS 端点，Q31 再次一致；停用一个自有 DataNode、NameNode 确认只剩两节点时，Q31 仍一致，随后恢复三节点。独立故障代理只作用于私有结果前缀：CREATE 持续停顿时查询超时取消、槽位归零，另一查询成功；未确认写入继续保留本地所有者，晚到 CREATE 完成后回收；DELETE 失败时远端文件仍在，解除故障后重试回收。测试完成保留 HDFS，清理自有计算进程和故障代理。

证据位于忽略目录 `runs/hdfs-three-node-20261106/` 的 `comparison.json`、`report.html`、`fsck-initial.txt`、回读校验与实际访问日志；最终 runner 报告为 `runs/test-runner/20261106T082421Z-1e70e88b/report.json`。正常查询和主备切换复用同一制品已完成证据，最终运行补齐取消与断节点；首次认证、清单排版、日志观测及故障标记夹具失败保留在 `attempts/`，不作为产品通过。不是 nightly 或性能验收，不覆盖透明连接器 HA、ZKFC 自动切换、强制 fencing、Kerberos/TLS、进程重启孤儿回收或真实 S3 结果写入。

结果保留可能执行远端完整上传，RPC 使用普通 Control 工作池；CloseQuery、ReleaseResult、CancelTask 继续使用 Lifecycle 池，两个并发停顿上传不能阻塞取消与关闭。HDFS/S3 夹具同时门控两个上传验证此边界。


## 结果保留的事件调度

Coordinator 的私有 `ResultRetentionBatch` 使用完成回调、取消通知和实际续租期限唤醒，删除了 RetainResult 客户端 25 ms 取消轮询。每查询默认最多 4 个请求，同一 endpoint/incarnation 最多 1 个；`--result-retain-concurrency 1` 保留串行准入的保守路径，上限为 4。按 Worker 轮转，沿用原 RPC 池/额度，不增加线程或全局调度权威。完成顺序不改变选中分区及输出顺序。

每次保留派发前先登记确定性结果身份；任一失败停止接纳、取消并排空其余客户端请求，原失败仍归属准确的生产 Task，查询取消优先。客户端退出不证明服务端 PUT/CREATE 已停止，未知上传、独立结果文件、保留字节及删除责任仍归原 Worker ResultStore；失败清理继续 ReleaseResult/CloseQuery，后台 reaper 不变。上传沿用任务期限，续租沿用控制期限；不因并发扩大超时预算。

准备期间每个已确认 key 在派发时刻加 TTL/3 的期限续租，续租优先于该 Worker 后续保留；交付前再完成逐 key 续租屏障。没有改成查询级 RenewResults：同查询中恢复前已退役的旧代可能与有效新代共存，不能让旧条目拒绝新结果续租。保留 TTL 仍为一小时，QueryService 消费续租不变。有界窗口不提供任意长阻塞下的续租时限保证：续租不能抢占同 Worker 正在上传的请求，仍受原 RPC 期限、租约拒绝及失败恢复约束。

开源依据为 Spark v4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `TaskResultGetter.scala`、`TaskResultGetterSuite.scala`（有界结果处理、结果丢失/大小失败）及 `ShuffleBlockFetcherIterator.scala`（总在途与单地址限制）。采用有界准入、完成推进和原失败归属；Worker 独立结果上传、租约与未知写入回收是本项目已有合同，不迁移 JVM 线程布局，也不宣称 Spark 使用本项目的保留协议。已阅读上游源码/测试，未执行上游测试。

`result_retention` 使用四个真实 gRPC 服务夹具门控完成，覆盖窗口 1/4、同 Worker 单在途、无完成时静默等待、取消前/中、同步完成、失败/真实 RPC 超时归属及排空、准备期逐 key 续租和最终屏障；`s3_write` / `hdfs_transport` 的生产 Coordinator 消费分别走窗口 1/4，保留原顺序、NULL、晚到上传及回收断言。这些是功能与并发边界验证，不是多机性能测量或完整 nightly。
