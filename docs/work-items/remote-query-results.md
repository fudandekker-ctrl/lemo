# local / cluster 查询结果存储

状态：本地与远端结果租约已实现，专项及 PG 结果协议验证已完成；完整集成验收仍受下述既有失败项限制。真实三节点 HDFS 的远端输入、结果消费、回收及手动主备切换已专项验证；真实 S3 结果写入仍未验收。

HDFS 成功结果的持久保留、恢复合同及来源准入的剩余范围统一见[master 结果存储设计](../design/master.md#result-storage-modes)；旧专项验证不替代新恢复路径的验收。

## 初始结果租约范围与完成条件

业务输入继续使用既有固定文件读取合同。本项只扩展普通 SELECT 的独立结果保留：local 保留 Worker 本地文件；cluster 由生产 Worker 发布到配置的 S3/HDFS 私有结果前缀。Shuffle、broadcast、spill 与进程日志不迁移。PG 仍按现有有界批次协议经 master 消费，master 不重新计算或汇集完整结果。

完成条件：两种模式的相同查询返回相同行序、NULL 与空结果；cluster 不以仅完成本地文件作为发布成功；取消、并发 hold、读者关闭与删除失败保留原租约、closed/draining 和额度语义；远端对象与本地暂存均由唯一所有者回收。配置错误必须在接纳查询前明确拒绝，不静默回退 local。

## 实施前调用链与复用边界

`NetworkCoordinator::prepare_result_files/prepare_remote_results` 将选中的末端输出交给 Worker `ResultStore::hold`。ResultStore 从 ArtifactLifecycle 取得源读者，校验完整指纹，保留独立文件并登记租约。QueryService 的 RemoteCursor 调用 Worker 结果批次接口；WorkerNode/ResultCursor/ParquetResultStream 解码，master 转发并维护游标。结果关闭及过期沿 ResultStore/reaper 删除，删除成功后才归还保留额度。

既有 S3 `publish_s3_file` 提供不覆盖的条件 PUT、发布 token 与不确定结果；`remove_s3_receipt` 提供完整摘要校验与条件 DELETE。本项实施前 HDFS 仅有 WebHDFS 读取，不能把已有远端输入读取宣称为远端结果写入；本项另补查询结果专用的 CREATE/DELETE。

## 上游依据与适配

已核对 Spark v4.0.1 `SparkPlan.executeToIterator`、`executeCollect` 和 `SparkPlanSuite`：分区结果消费与 SQL 计算分离。Spark 默认 SELECT 收集并不等于远端结果存储；本项远端保留是明确的项目需求，不宣称照搬 Spark 的结果落盘机制。

已核对 Hadoop rel/release-3.4.2 `WebHdfsFileSystem.create/rename/delete` 及 `TestWebHdfsFileSystemContract.testDatanodeCreateMissingParameter/testRootDir`：CREATE 的 overwrite 标志、NameNode/DataNode 交接和完成输出流，与路径删除是不同操作；DELETE 的布尔 false 不等于成功删除。实现保留不覆盖、完整写入后发布及明确失败，false 后另核对不存在。没有运行上游测试，不宣称已迁移 HDFS 业务表写入、认证或 HA。

## 必须落实的边界

- 结果存储是查询租约产物，不是 INSERT/CTAS 的业务提交，也初始版本不自动提供查询重启恢复；当前 HDFS 成功结果的恢复见本页末节。
- 前缀必须专用于临时结果；Worker incarnation 与完整 Attempt/output 身份隔离不同实例和重试。
- 不在 Worker 状态锁内执行远端 I/O；正在发布、打开或读取的对象不能被并发清理移除。
- 上传取消或应答丢失不能按“对象不存在”立即丢弃回收责任；必须区分已确认未发布、已确认发布和结果不确定。
- 远端删除失败保留所有者、诊断和额度，交给原 reaper 重试；不能阻塞 CloseQuery 的响应路径。
- Worker 重启及进程被强制终止后的孤儿清理需要有明确、可操作的保留凭据或存储生命周期策略，不能声称内存租约能跨重启完成清理。

## 实现边界与验证入口

`CSPARK_STORAGE_MODE=local|cluster` 选择结果存储策略，cluster 要求 `CSPARK_RESULT_ROOT`；来源仍由既有文件登记配置决定，不自动迁移。Worker ResultStore 保留私有 URI 和原 owner/incarnation/key 协议定位。上传在状态锁外执行，publishing 阻止消费与删除；release 只围栏并取消上传，reaper 关闭读者后删除远端及本地兼容副本。后者仍受原保留额度约束。

HDFS 结果消费及表 FileIO 与 Task 复用原生 HdfsReadSession，不再经回环 HTTP 桥；S3 查询结果上传复用固定 DuckDB/httpfs 文件句柄和上传生命周期，业务表发布保持原实现；HDFS 原生结果模式在最终端口直写候选，WebHDFS 兼容模式继续上传已选文件。接口、后端选择及分段失败边界分别见 [HDFS 指南](../guides/storage/hdfs.md)与 [S3 指南](../guides/storage/s3.md)。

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

## HDFS SELECT 结果直写切片

本轮范围：保持 DuckDB 2.0.0 与本地 Shuffle，Task75 显式标记最终 SELECT 结果端口；Worker 拥有远端候选、额度与结果租约交接，storage 仅适配固定 HDFS 客户端的编码字节操作。完成条件是正常/空/NULL结果与参考一致、无本地结果数据副本、不覆盖、取消隔离、持有读者保护、未知写入排空及删除失败保留额度。本轮实现及上述边界的范围回归、独立实例验证已完成；不扩大为业务表写入或完整 HDFS 故障族验收。

采用社区 duckdb-hdfs `3fb20ef426a65b78c620ba79a8c23da6d8d45bc2` 的 `hdfs-bridge/src/client.rs` / `lib.rs` 写入、顺序写和关闭语义，并查阅 `test/sql/hdfs.test` 的 COPY/Parquet/分区写回读。只适配原生字节客户端，不导入上游基于 DuckDB 1.5.2 的元信息函数绑定或改变本项目的选择权威。每文件 actor 保留在途原生调用，Task 取消不证明服务端创建停止；原生操作排空后才允许回收。全局 I/O runtime 限为两个线程，不为每 Task 创建线程或停止其他 Task 的客户端。

接口配置见 [HDFS 指南](../guides/storage/hdfs.md#select-临时结果直接写出)。本轮不扩展 S3 直写、HDFS 业务表 INSERT/CTAS、跨重启恢复或 Kerberos/透明 HA 验收。旧三节点 WebHDFS 证据仅证明旧路径，不覆盖新原生写出。

原生 SDK 的 `rust/src/hdfs/proxy.rs` 对连接重试和 NameNode 切换都会重发调用，而 `connection.rs` 为每次重发分配新 call ID。创建第一次请求可能在远端迟到；即使后续重试拿到成功句柄，也不能据此证明旧 CREATE 已停止。因此适配仅对方法 `create` 禁止这两层自动重发，读取等保留原机制；首发结果不确定继续持有责任。准备入口核对原始固定 Git 源码，只修改私有 Cargo 缓存，明确重编 Release 的 hdfs-native 包，并检查 Cargo 的非 fresh 编译证据后记录收据，不能用旧包冒充修补后的制品。


### 完成确认退避

固定 `hdfs-native` `8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72` 的 `FileWriter::close` 在 `complete=false` 后原先等待 500/1000/2000/4000/8000ms。本项只将早期等待缩短为 10/20/40ms 起步、逐次翻倍并截断尾段，保留15.5秒累计退避、原 RPC 错误传播/超时和确认成功后的关闭/发布条件；不增加执行阶段或 Worker 协议。策略源码由受管准备入口放入固定原生包，强制重编及输出校验不变。

上游依据已读原生 `file.rs` 的关闭循环、Hadoop 3.4.2 `DFSOutputStream.completeFile` 的有界退避和 `TestDFSOutputStream` 的关闭失败/恢复断言；Java 默认起步400ms，不能把换客户端等同于消除等待。适配保留完成确认和在途调用排空，改变的是早期轮询节奏。当前实现已补：立即成功无等待、10/20/40ms恢复、持续false耗尽15500ms、8秒后才就绪仍可成功、RPC错误不重复、取消通知与条件变量谓词同锁以防丢失唤醒、取消前台等待但后台关闭/其他文件继续，以及 Worker 候选在关闭未确认/取消后不发布、不提前归还额度。最终源码指纹 `bc759df7ce12bef7b5d65ce9491ae44c084a280defae8f3f930d62c4bac1cdf5`，Linux Release `cspark` SHA256 `4562fa7a5731bb1a122e2392077099bf0ecfca56305d8b14814537898c8de568`。本地原生 SDK 的10个契约用例通过，其中预算使用虚拟时钟，取消握手用例验证互斥协议，不声称复现所有真实调度交错。最新14项范围回归中13项通过，`hdfs_transport` 在并行运行触发原30秒整体超时；同制品、同原时限单独复核19.65秒通过，未改阈值或强度，不宣称并行超时根因已解决。报告分别为 `runs/hdfs-complete-backoff-20261110/regression-final/report.json` 与 `hdfs-transport-recheck/report.json`。

独立HDFS新增门控实际 `complete` RPC 的取消检查：前台取消后 Worker `running=0/queued=0`，候选仍存在、同Worker另一单Task查询成功，放行后晚到关闭和回收完成。该真实注入发生在RPC在途阶段；退避sleep阶段取消由真实CsparkControl与人工actor的Rust契约测试覆盖，两者不混称同一实测。已有不覆盖、读取持有、DELETE503、未知CREATE仅派发一次/保留责任等场景保持通过。实际报告为 `runs/hdfs-complete-backoff-20261110/live-runner/report.json` 与 `live/report.html`，自有容器和私有数据清理，Master预约的closed/draining语义未变。

同一新制品的WebHDFS兼容/原生路径，沿用100/10万/100万行、NULL、128字符载荷、原样SQL与输入文件，每档预热后5组交替配对；36次完整结果与类型摘要均一致。本轮原生中位数为0.139/1.924/16.650秒，三档各5/5组快于兼容路径；兼容路径小结果本轮3组触发约400ms关闭重试，不能将其与上轮差异归因于本修复。原生关闭的15个正式样本确认间隔11–18ms，消除了原500ms起步等待。上轮原生0.630/2.395/17.097秒仅作为同输入/SQL/结果摘要已核验的跨轮参考，不当成本轮配对。具体原始轮次、范围、CPU/IO和NameNode日志定位见 `runs/hdfs-complete-backoff-20261110/performance/report.html` 与 `performance-runner/report.json`。只证明本次单主机私有NN/DN、复制数1、4CPU/10GiB、热缓存的三档结果；不外推冷盘、多机或全部SQL收益。

### 本轮原生写出验证

Linux Release 源码指纹 `12fac6efb8c83b16e2272c9a4a8c4d731aff157017b37d96e380a016fe9081c9`，`cspark` SHA256 `b4f5dfd6acb868a8ac68ebba333ec4136cce9183c1cd3f8ed47f3b2cc602d2cd`。独立实例位于 193 非根分区，预算 2 CPU/6 GiB，使用全新 NameNode/DataNode、Master、双槽 Worker、PG 与故障代理；4096 行固定 Parquet，含 NULL 与中文。实际报告为 `runs/hdfs-direct-results-20261109/live/report.html`，统一入口报告为 `runs/hdfs-direct-results-20261109/live-runner-v3/report.json`。

正常 SELECT、空结果、NULL/中文及有序结果均一致。PG Portal 保持打开时，HDFS 中存在已选最终 Task 候选，最终 Task 未观察到本地 Parquet 数据副本；文件观察器同时捕获普通 Stage 的本地 Shuffle 文件。关闭读者后注入 DELETE 503，文件和候选责任仍保留，放行后回收；真实字节额度及保留额度归还由本地 `hdfs_result_contract` 断言，不从文件存在推导额度数值。

NameNode CREATE 持续停顿时，PG 取消返回 `57014`，Worker `running=0/queued=0`，此时代理仍未放行；同一 Worker 的另一条单 Task 查询成功，放行后迟到创建被回收。Master 原有预约仍保留到 Query 排空：双槽实例中本例保留一个预约，另一查询使用另一个可调度槽位，未修改该协议。前一次两 Task 占满预约时，后一查询等待调度的报告保留在 `live-runner-v2`，不能把 Worker 运行槽位归零解释为 Master 预约已经全部归还。

预先存在的候选文件保持原字节，未派发 CREATE。另将一次实际 CREATE 的响应丢弃，观察同一路径仅发送一次 CREATE，未知文件及责任继续保留，未误删或声称自动恢复；自有环境退出后清理私有数据目录。本轮容器全部回收；前后核对的 12 个原有持久服务身份未变，其他瞬时容器变化另记，不把无关任务自行退出算成本轮影响。

最终范围回归 `runs/hdfs-direct-results-20261109/regression-final/report.json` 共 21 项主测试与 6 项辅助检查通过；其源码指纹为 `b93950efe9f188cb22bd8014fb472bdf666c12d7e239d4791bb195df25bb7066`。之后只补只读 Git 缓存准备入口及配套测试，运行代码/原生补丁未变，SDK 库与契约制品组合摘要仍为 `fd765032f32ad2168ef20df29d0c5771e36db0861e082b08fe14a51993b4d8fa`；补验见 `runner-cache` 与 `native-cache-contract` 报告。独立源码快照审查覆盖最终运行机制及准备入口，未发现未闭合的可操作问题。

原生客户端 `FileWriter`/Replicated/Striped writer 的错误出口保留原写协议及恢复选择，仅补发送、ACK、心跳任务的 abort-and-join。`hdfs_writer_contract` 从实际固定补丁源码抽取 Pipeline 方法，使用真实 Tokio 子任务 guard 验证正常关闭、主动中断、ACK 错误均在子任务退出后返回；这不是实际 DataNode ACK 损坏试验。真实实例仅覆盖单 NN/单 DN、简单认证、CREATE 门控及响应丢失，不覆盖 HA、Kerberos、EC、进程重启恢复或完整 TPC-DS/性能比较。

## 成功结果保留与重启恢复（本轮）

范围：HDFS 的 PG/RemotePartitions SELECT；默认保留 8 小时，短期消费结束与数据到期分开。完成条件为成功前持久提交结果身份；关闭消费不提前删除；Master/Worker 保留根重启后按原 Query ID 重开、指纹/Schema/顺序不变；过期删除失败仍保留责任及额度。local/S3、在途 SQL、HA 与根盘丢失不纳入本轮，模式来源隔离仍保留后续范围。当前验证以本轮 runner 报告为准，下面机制依据不代表运行通过。

调用链：QueryService 在已有 SELECT 交付后写 pending 记录，逐 key ArchiveResult，提交记录后发布 succeeded；ResultStore 持久确认文件，读者和期限分别保护生命周期，原 reaper 删除；HdfsResultStore 在 CREATE 前写意图，未知创建保持隔离。重启扫描稳定元信息，不重建执行计划或重跑 SQL。

独立断言依据：用户确认的 8 小时保留与活跃读者保护；固定整数生成器 `[0,3]` 的结果集合为 0/1/2/3；同一已确认文件的恢复不得改变字节摘要、Schema 或 TTL。测试缩短保留期以穿过真实到期边界，覆盖 Master 与 Worker 实际对象重启、旧代拒绝、消费关闭后的数据存在、活跃读者、删除失败及恢复重试。夹具 native writer/WebHDFS 不等于真实多节点 Hadoop 验收。

上游核对：Spark 4.0.1 固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/hive-thriftserver/.../server/SparkSQLOperationManager.scala::newExecuteStatementOperation` 保持操作句柄与会话归属；`core/.../history/FsHistoryProvider.scala::cleanLogs` 及 `FsHistoryProviderSuite` 的 log cleaner / inProgress 测试提供期限、处理中文件排除和可控时间边界的参考。这不是 Spark 的 HDFS SELECT 结果恢复实现；本轮适配使用现有 C++ 状态所有者与持久元信息，保留确认完成才发布、删除失败不丢责任的更严格条件，未运行上游测试。

审查后的失败边界：最终 committed 写入结果未知时，先保守保留已归档文件，不能按 pending 撤销；重启按持久标志解决结果。WebHDFS 兼容上传在网络写入前持久化 intent、确认后持久化 receipt，归档前重启也保留清理责任。未封存原生候选的精确字节数可能尚未持久化，恢复时保守预留整个候选预算，删除完成前不归还；未知 CREATE 继续占用预留和准入围栏。

最终补充边界：归档清理入队与消费续租共用查询锁，已入队/正在关闭时返回可重试 Busy，不再先确认续租再关闭；Query ID 按摘要形成路径段，保留任意合法 Task 身份。恢复后的已归档原生候选继续持有原候选额度，直到结果持久回执在物理删除后移除；不能因责任有持久记录就提前退款。`hdfs_result_contract` 另启动独立 Master/Worker 子进程，实际 SIGKILL 后原根重启、按原 Query ID 回读，并覆盖停机时到期后恢复清理；后端仍是本地 SDK/WebHDFS 夹具，不是多节点 Hadoop 验收。10,000 文件只做元信息信封恢复边界，不是实际万分区 SQL。`worker_result_store` 覆盖重复归档不撤销活跃读者租约。

本轮最终证据：`runs/result-retention-20261110/reopen-close-final/report.json` 覆盖最终连续开关游标、SIGKILL、8 小时默认值、特殊 Query ID 与恢复清理；`final-boundaries/report.json` 的结果存储重放、模块和文档检查通过，`integration-recheck/report.json` 的注册/协议/Task 交接等 8 项通过。原 `regression-final/report.json` 为 15/17 通过：注册夹具漏转能力字段修正后复测通过；HDFS bridge 原 30 秒超时后在原限制内独立复测通过，超时根因未证明，不改写原失败报告。没有把不同源码的局部成功合称为一次最终全仓通过。仅验证本地故障夹具与私有子进程，未在本轮部署真实多节点 HDFS、运行 TPC-DS 或做性能比较。
