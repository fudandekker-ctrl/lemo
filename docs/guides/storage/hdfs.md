# HDFS 接入与配置

本文维护当前读取配置、身份和资源约束。标准 Iceberg 内表的 HDFS warehouse 配置、提交和恢复见[内表指南](../tables/internal.md#hdfs-内表-warehouse)。真实单机验证方法见[测试指南](../../testing/environments/hdfs.md)，固定环境结果见[历史证据](../../history/real-hdfs-validation.md)。认证、HA 和物理多机能力不由现有读取或上传接口推导支持。

普通 SELECT 可通过[local/cluster 存储模式](../deployment/cluster.md#local--cluster-存储模式)将临时查询结果写入独占 HDFS 前缀，使用不覆盖的候选写入和非递归 DELETE；临时结果使用查询结果租约。标准受管 Iceberg 内表的 HDFS 写入和提交使用独立的[表事务入口](../tables/internal.md#pg-写入的持久交接与恢复)。

## SELECT 临时结果直接写出

含原生写入依赖的构建使用 `python3 scripts/prepare_dev.py --with-hdfs-writer`。依赖固定为社区 `duckdb-hdfs` 提交 `3fb20ef426a65b78c620ba79a8c23da6d8d45bc2` 的 Rust 客户端桥接、其 Cargo.lock 固定的 `hdfs-native` 提交 `8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72`，以及工作区内的 Rust 1.88.0 工具链；DuckDB 保持 2.0.0。只接入编码字节写入，不加载社区的元信息 SQL 函数或替换现有读取后端。

在 `cluster` 且结果根为 HDFS 时，含该依赖的 Worker 默认使用 native 写入；`LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND=native` 显式要求此能力，未构建则拒绝启动。`LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND=webhdfs` 保留先本地封存、选中后上传的兼容路径；未包含可选依赖且未显式要求 native 的旧部署仍走兼容路径。两种方式都需要 Worker 配置 WebHDFS 清理端点，见[任务执行配置](#任务执行配置)。额外 Hadoop 配置使用独立的 `HADOOP_CONF_DIR`。

原生写出时，Master 通过 [`TaskSpec`](../../../modules/cluster/protocol/include/lemo/protocol/task.hpp) 的 `result_port` 指定 SELECT 最终输出端口。只有该端口由 DuckDB 原生 Parquet writer 直接写入独占 HDFS 候选文件，没有本地 Parquet 数据副本；本地仍有候选清单、Shuffle、Broadcast、spill 和日志。写入必须关闭成功才能形成候选回执，Master 仍选择唯一有效 Attempt；RetainResult 只固定已选候选，不重新编码或上传。消费采用下文的[结果读取与校验](#select-结果读取与校验)。

`ExchangePreparation` 即使复用计划的 `result_stage` 也不设置 `result_port`。中间输出仍归 Worker 的 Shuffle 管理，按原策略驻留内存或落本地盘。这里参考 Spark 4.0.1 的 [DAGScheduler](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1586-L1604) 和[独立提交 Map Stage 的测试](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/scheduler/DAGSchedulerSuite.scala#L2370-L2424)，用已有作业动作区分 Exchange 与最终结果，保留原调度和重试机制。

Worker 候选所有者在派发 CREATE 前登记责任，`overwrite=false`；已存在的文件不能被覆盖或由本次失败清理删除。候选按实际编码字节占用独立 8 GiB/4096 条预算，已选结果继续受原保留预算约束。CREATE 前先检查已存在对象；CREATE 在连接重试与 NameNode 切换两层均禁止自动重发，其他操作沿用原重试。CREATE 派发后发生未知错误时，不推断本次未创建，也不凭文件存在删除它：继续保留责任，需取得所有权证据或由操作者处理独占前缀。原生调用取消只让对应 Task 退出等待，在途 RPC 持有独立字节和候选责任，排空后再由现有 reaper 删除。固定原生客户端的发送、ACK 与心跳子任务在错误出口均须中断并等待退出，不能以丢弃 JoinHandle 当作排空。未选中候选未排空或删除失败时 Query 保持 draining；已交付结果租约独立于 Query 关闭。全部产物/结果/传输读者退出、删除成功后才归还相应额度。

完成确认只在 NameNode 返回 `complete=false` 时退避。固定客户端适配采用 10、20、40ms 起步并逐次翻倍，最后一段截断到剩余预算；累计退避等待仍为上游五段等待之和 15.5 秒。该预算不包含 RPC 执行时间，原单次 RPC 错误/超时策略保持不变，不宣称 15.5 秒端到端硬超时。首次确认成功不等待，RPC 错误不在此层重试；预算耗尽按原错误失败，不形成可发布回执。前台取消标记与条件变量等待谓词在同一互斥锁下更新/通知，避免检查与挂起之间丢失唤醒；取消不丢弃在途确认或停止其他文件的运行时，后台关闭排空及删除成功前继续持有责任和额度。

原生字节适配由 storage 拥有；候选发布、租约交接、取消和清理策略由 Worker 拥有。桥接使用有界的共享 I/O 运行时及每文件独立命令流，取消一个文件不停止共享运行时。原生候选 CREATE 意图、已确认候选及成功结果写入稳定根元信息；保留根重启后恢复结果和清理责任。未知 CREATE 不猜测所有权，持久隔离并保守预留候选预算，仍需运维核对。WebHDFS 兼容上传也在写入前持久化意图，不能在归档前重启时遗忘文件。完整保留期限、恢复前提及不支持范围见[存储模式指南](../deployment/cluster.md#local--cluster-存储模式)。

原生 SELECT 写出已通过范围回归及独立 Linux HDFS 实例验证，具体制品、取消/清理边界及未覆盖范围见[工作项](../../reference/result-storage.md)。旧 WebHDFS 上传证据不替代该路径的验证。

## 原生 WebHDFS 读取基础层

`modules/storage/files/include/lemo/storage/hdfs.hpp` / `modules/storage/files/src/hdfs.cpp` 提供 WebHdfsReader，使用已有 libcurl 依赖。逻辑文件身份为 `hdfs://authority/absolute-path`；HTTP(S) NameNode/HttpFS 端点单独传入，不能将 HDFS RPC 端口自动当成 WebHDFS 端口。只接受配置的同一逻辑 authority。

```cpp
lemo::WebHdfsReader reader("http://namenode:9870", "warehouse", "reader");
auto status_json = reader.status_json("hdfs://warehouse/data/part.parquet");
auto bytes = reader.read_range("hdfs://warehouse/data/part.parquet", 4096, 8192);
```

采用 Apache [WebHDFS REST API](https://hadoop.apache.org/docs/r3.3.5/hadoop-project-dist/hadoop-hdfs/WebHDFS.html) 的 GETFILESTATUS 和 OPEN offset/length 参数。OPEN 可以经过 NameNode 到 DataNode 的 HTTP 重定向；最多三次跳转，仅允许 HTTP(S)，HTTPS 起始请求不允许降级到 HTTP。连接超时 10 秒，总请求超时 60 秒；没有自动应用层重试。

- status_json 返回最多 1 MiB 的原始状态 JSON，调用方仍须验证 FILE 类型、length 等字段。
- read_range 每次读取 1..8 MiB，拒绝整数越界、短读、超长响应和非 200 状态；实际文件范围须由调用方确定，跨 EOF 不视为成功。
- 路径与 user.name 分别编码，保留字面百分号、空格和 UTF-8；拒绝查询串、glob、空路径段、点路径段和跨 namespace URI。
- 当前 host/authority 使用小写主机名或 IPv4，可带合法端口，不支持 IPv6。可传 simple user.name；尚未支持 Kerberos、delegation token、HA 发现或端点自动切换。错误不回显用户、完整 URL 或响应正文。

## 验证与剩余工作

以下具名历史报告位于未纳入版本管理的 `runs/`，当前 worktree 未保留这些报告，本次未重新核验其内容。路径仅用于定位历史证据；缺失不代表原验证失败，也不作为当前制品已通过的证明。

扫描会话、直接 FileStatus 解析及连接复用的固定制品证据：源码指纹 `35b7ead0978b842a1a414351e70340474f1cff9a7243f0acc75d8bc56930cab6`，对应 Linux Release 归档 `241ddaedb655d322605ca84f2ffccfad61ee308f7d929af9954b2e55a62e7728`；范围回归（`runs/hdfs-read-adapter-20261109/final-regression/report.json`）覆盖 HDFS 传输/扫描、S3 扫描、本地原生片段网络执行、模块边界和文档，其中包含并发读响应隔离、40 次请求复用两个 TCP 连接、排队/在途取消、独立 reader 生存及 fileId 变化拒绝。192 独立计算实例对三 DataNode 存储完成旧/新制品、本地/HDFS 输入共 16 次 SF10 Q3，均严格匹配独立 DuckDB 基准；结果统一保留到 HDFS，正常 trace、逐轮计时与清理见 Q3 报告（`runs/q3-hdfs-adapter-20261109/analysis.html`）。这不是完整 TPC-DS、Spark 同因归因或新的 CPU 占比测量；取消故障断言来自模拟服务回归，不据正常 Q3 宣称真实集群所有故障已覆盖。列级页脚统计的采集与验证边界见[扫描规划](../../reference/scan-planning.md#remote-parquet-column-statistics)。

下述模拟测试是协议契约验证，不是真实 HDFS 集群验收。精确 Parquet 文件的常驻 PG/master/Worker 已另在独立 Hadoop 3.4.2 单机实例完成 SF10 Q18/Q31/Q75 对照，以及暂停/停止 DataNode、取消、恢复和清理检查；原始记录见本地查询报告（`runs/nightly/20261106t040006z-175e39cf/nightly.html`）与生命周期报告（`runs/object-storage/lifecycle-hdfs-v2/report.html`）。范围是 simple WebHDFS 和不可变精确文件列表，不覆盖外部 Catalog、TLS、认证、HA、多机性能或容量。

Task URI、逻辑/物理计划校验和 execute_task 已接入 HDFS；Worker 调用该执行入口时在本进程读取。HdfsFileIO、Catalog URI 校验与 SQL 存储选择已接入。已验证独立 Catalog/Worker/CLI 进程的空表和非空 Iceberg 查询，以及 Worker 短读失败后重跑；Worker RPC 取消已通过停顿读取测试，真实单机 HDFS 另有历史验收。这些读取证据不覆盖 HDFS 业务表 INSERT/CTAS；临时查询结果写入沿独立结果租约处理。


## 扫描适配与会话边界

Worker 使用 `StorageScanSession` 准备本地、S3、HDFS 输入并取得进程内读取地址；业务计划仍只保存逻辑 URI。协议判断、httpfs/S3 配置、HDFS 原生文件系统读取能力及其取消处理由 storage 实现负责。片段执行只持有会话生命周期；Task 的输入、Shuffle、输出身份、槽位和 closed/draining 权威不迁移到存储层。此接口是 DuckDB 扫描适配，不是新的 Parquet reader 或通用行编解码层；TableFormat/FileIO 的目录和快照职责保持原有归属。

WebHDFS 状态检查直接调用固定 DuckDB 内置的 `duckdb_yyjson` 解析器，不再为每次 FileStatus 编译/执行 SQL，也不新增 JSON 运行时依赖。按固定 DuckDB JSON reader flags 解析；根对象和 FileStatus 对象的重复键（含转义后相同的键）、必需字段、FILE 类型、非负有界整数和可选 fileId 继续严格检查。

DuckDB 扫描仍在注册、打开和每次非空读取前后校验长度、mtime 和可用的 fileId。Iceberg 元数据单次读取用查询长度时取得的身份作为读前基准，读取后再次核对，共 2 次状态查询。Worker 对 HDFS 查询结果执行兼容路径的全文校验时，`HdfsReadSession::fingerprint` 按最多 8 MiB 分段，同一次摘要计算中，相邻两段共用一次边界校验。除首次注册外，N 段共查询 N + 1 次状态，空文件也核对一次。摘要只在最终校验成功后返回。不同读取操作之间不复用校验结论。该身份检查不提供内容快照或事务版本锁。

每个 WebHdfsReader 会话保留自己的 libcurl GET handle，逐请求 reset 选项并复用连接缓存；同一 reader 的副本共享会话、计数和永久取消标志。handle 同时只允许一个请求，等待会话使用权时也检查取消；独立 reader 不共享连接或取消状态。`status_ns` / `range_ns` 包含等待会话使用权及 GET 的时间，不能直接解释为纯网络耗时。写入请求仍使用各自请求对象。析构在使用者退出后释放 handle；不增加全进程连接池或后台请求。服务器关闭连接时由 libcurl 按既有协议重新连接，仍拒绝短读、越界和不合法重定向。

机制依据：实际读取 DuckDB v2.0.0 的 `extension/json/include/json_common.hpp::ReadDocument/READ_FLAG`、内置 `third_party/yyjson/include/yyjson.hpp` 对象迭代/类型接口及 `test/sql/json/test_json_cast.test`；读取同版 `src/main/http/http_client_pool.cpp` 的独占借用、关闭及等待取消边界和 `test/sql/settings/http_client_pool_capacity.test`，以及固定 httpfs `77392a72077a85897db2519fae11e2c0da972b8a` 的 `src/http/httpfs.cpp`。采用直接元数据解析、会话内连接复用和取消隔离，未迁移内核完整池策略，未运行上游测试。libcurl 的 [reset 语义](https://curl.se/libcurl/c/curl_easy_reset.html)保留连接缓存，[线程约束](https://curl.se/libcurl/c/threadsafe.html)要求 handle 不被并发使用；本实现用会话互斥保证，不共享全局连接缓存。依赖准备从同一校验过的 DuckDB 源归档安装 parser 头文件，不升级内核或 httpfs。

### SELECT 结果读取与校验

原生 HDFS 结果由输出 Writer 随写入计算一次 SHA256，供 Task 回执和结果保留使用。HDFS 候选写入不再生成第二份全文摘要或分块摘要。只有当前 Worker 进程成功封存、已选中且仍持有的候选，URI 和长度与保留记录一致时，才由 DuckDB 直接读取。打开及读取前后继续检查文件长度、mtime 和可用的 fileId，短读、越界或身份变化时拒绝交付。

直读不按校验块扩读，也不在取数时重新计算 SHA256。若文件内容改变但身份检查无法识别，Lemo 不再独立保证内容与写出时一致。会话可复用 DuckDB 已读取的文件尾，最多 256 KiB。小文件可能一次预取完，重叠读取仅补齐缺失的前缀。

旧结果、重启后恢复的归档和兼容上传的 HDFS 文件，在创建结果流前仍须校验全文 SHA256。校验成功后可复用计算摘要的缓冲区，小文件保留全文，大文件保留末尾 8 MiB，跨边界读取只补齐缺失前缀。

两种路径在进程内合计最多保留 8 MiB 文件尾数据，不含在途缓冲和 DuckDB 内存。数据限本会话、本 URI 使用。额度不足或缓存分配失败时按需回源，不能保证任意访问顺序都只读一次。文件读完、关闭或停止时释放会话持有的数据，在途引用释放后归还额度。普通表扫描和 Iceberg 元数据不参与复用。开启查询跟踪时，Worker 的 `hdfs_result_read` 在文件读完或游标提前关闭时记录候选标识摘要、是否直读（`direct_read`）、文件长度和 Range 请求数及字节数，不能单凭该事件判断消费成功。

参考 DuckDB 2.0.0 的 `CachingFileHandle::Read`、`ReconcileCacheAfterRead` 和 `test/common/test_external_file_cache.cpp` 的小文件整块读取与在途引用语义。大文件对照 `parquet_reader.cpp` 的文件尾预取、`thrift_tools.hpp` 的 `GetReadHead` 和 `parquet_prefetch_overlapping_ranges.test`，复用已读的重叠范围。这里仅在结果会话内复用已读字节，不改变 DuckDB 的预取或缓存设置。

## Task 扫描的原生文件系统适配

`StorageScanSession` 的 HDFS 输入通过 `modules/storage/files/src/hdfs_filesystem.cpp` 注册固定 DuckDB 2.0.0 `FileSystem`，提供只读 `OpenFile`、定点/顺序读取、Seek 和文件元信息。DuckDB 继续拥有 Parquet 解码、列裁剪、RowGroup 选择及预取；不引入第二套页缓存或预取线程。单个 DuckDB 实例仅注册一个适配器，实例内路由表由适配器持有；不同 Task 的 reader、取消标志和统计独立。

逻辑 `hdfs://authority/path` 仍保留在计划中；会话返回随机的 `hdfs://lemo-scan-.../N.parquet` 进程内读取能力，仅供该实例中的原生执行使用，不建立 HTTP listener，不持久化为表或任务身份。会话销毁撤销路由并永久停止其 reader；已打开的原生句柄保留停止状态直至使用者退出，不因清理路由而释放仍在使用的状态。取消一个会话不停止共享同一 DuckDB 实例的其他会话。

注册和打开校验精确文件身份；每次非空读取前及每个最多 8 MiB 分段交付前，再校验长度、mtime 和可选 fileId。短读、越界、写入、失效能力及文件变化必须失败，不能通过取消校验换取性能。HDFS-only Task 扫描无需激活 httpfs；混合 S3 输入继续配置原有 httpfs。默认 libhdfspp 后端直接使用 RPC/DataTransfer；显式 `LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs` 时使用 WebHDFS 请求和 reader 内连接复用，每次 OPEN 仍有 NameNode/DataNode 重定向。状态/Range 计时含 reader 会话等待，不是网络专属计时。

依据：实际核对 DuckDB 2.0.0 的 `common/file_system.hpp`、`common/virtual_file_system.cpp` 注册/打开/句柄所有权，以及 `extension/parquet/parquet_reader.cpp::ShouldAndCanPrefetch`；沿用本项目输出文件系统的数据库生命周期注册方式。对照 Spark 3.5.2 的 `ParquetFileFormat`、Parquet 1.13.1 `HadoopInputFile`/`ParquetFileReader`，Hadoop 3.3.4 `DFSInputStream`/`BlockReaderFactory` 和 `TestDFSInputStream`，以及 Doris 4.1.3 (`7126cf65`) `HdfsFileReader`、`FileHandleCache`、`vparquet_reader.cpp`、`buffered_reader.cpp` 和合并读取/预取关闭测试。采用原生随机访问接口、已打开句柄持有状态和读取生命周期隔离；不迁移其计算引擎、Hadoop/JVM 依赖、块协议、缓存策略或故障恢复机制。上游测试只阅读，未运行。实现、验证和性能证据分别报告，不能由接口迁移推导加速。

WebHDFS 扫描的 OPEN 响应由 libcurl 分次写入调用方提供的范围。每次回调先检查剩余容量，最终确认 HTTP 200 和精确长度后才累计成功字节。响应超长、短读、取消或传输失败时必须丢弃缓冲区内容。参考固定 DuckDB httpfs `77392a72077a85897db2519fae11e2c0da972b8a` 的 `HTTPRangeRequestContext` 和 `test/unittest/http/range_read_test.cpp`，保留 WebHDFS 自身的状态码、重定向与失败处理。

`storage_hdfs_contract` 的 `RawParquetPrefetchTradesRangeCountForGapBytes` 用同一份原始 Parquet 投影首尾列，比较 4 KiB 和 1 MiB 合并间距下的 Range 数与字节数。这两个间距只用于测试。生产扫描沿用 DuckDB 2.0.0 的预取决策，参见 `parquet_reader.cpp`、`CachingFileHandle::TryGetNetworkThroughput` 和 `parquet_prefetch_cost_model.test`。

## HTTP 转接接口退役

旧 `HdfsRangeBridge` C++ 接口及本机 HTTP HEAD/Range 服务已删除，不再提供头文件或兼容别名。仓库外使用者应改用 `HdfsReadSession` 或 `HdfsFileIO`，在同一执行实例注册原生文件系统，并持有会话至读取结束。旧回环 HTTP URL 原本就是进程内临时句柄，不是持久身份，不提供 URL 迁移或磁盘文件清理。

此项不删除 WebHDFS 传输：`WebHdfsReader`、显式 WebHDFS 读取后端、默认 libhdfspp 后端及结果写入均保留。原生写入依赖中的 `libhdfs_bridge.a` 是另一套字节客户端桥接，与已退役的 HTTP 服务无关。FileStatus 解析继续由原生读取后端共享，长度/mtime/fileId 校验不能替代不可变文件或表快照保证。

历史 `hdfs_scan` 曾取代旧 `hdfs_bridge` 测试名，通用断言改走原生会话，覆盖无 fileId 的成功扫描、定点读取和 9 MiB 请求的有界分段及字节对照。专属 HTTP 接纳、Range 语法和直接桥接取消合同随接口退出；会话隔离、持有读者销毁、停止后拒绝、Task 取消及 FileIO 多实例配置属于历史夹具范围，现行覆盖见下文，不依赖加载 httpfs 或设置其重试值。此模拟验证不等于真实集群验收或性能收益。

## 取消与资源释放

WebHdfsReader::request_stop() 可跨线程调用，永久停止该 reader 及其副本共享的请求状态。新的状态/范围请求在派发前抛出 Cancelled；在途请求通过 libcurl progress 回调中断，并在返回后再次检查取消状态。副本共享停止状态，因此不同查询应创建独立 reader，而不是复用已停止的实例。

HdfsReadSession::request_stop() 永久停止本会话的后端请求；析构撤销进程内能力路由，已打开句柄持有停止状态直到使用者退出。execute_task 通过 StorageScanSession 将存储取消注册到 DuckDBExecutor 的永久停止回调；原生片段执行期间同时保留扫描会话与输出 Writer 的停止处理，Writer 退出后恢复外层扫描会话回调，退出任务时同步注销回调后释放会话。停止发生在注册前也会立即停止新注册的资源。


## 任务执行配置

在实际读取 HDFS 的进程中分别配置环境，包括访问仓库的 metastore、执行读取的 Master 和 Worker。任务协议只传逻辑 URI。下例使用[默认 libhdfspp 后端](#libhdfspp-默认读取后端)，把示例 IPv4 地址换成可达的 NameNode RPC 地址。

```sh
export LEMO_STORAGE_HDFS_AUTHORITY=warehouse
export LEMO_STORAGE_HDFS_USER=reader
export LEMO_STORAGE_HDFS_RPC_ENDPOINT=192.0.2.10:8020
```

选择 WebHDFS 兼容读取时，保留同一 authority 和用户，并设置以下两项。仅配置 Web 端点不会切换[读取后端](../../../modules/storage/files/src/hdfs_read_backend.cpp)。

```sh
export LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs
export LEMO_STORAGE_HDFS_WEB_ENDPOINT=http://namenode:9870
```

**读、写和清理分别配置。** 在 HDFS 上保留 SELECT 结果时，即使用原生读写，Worker 也要设置 `LEMO_STORAGE_HDFS_WEB_ENDPOINT` 供[候选文件清理](../../../modules/cluster/worker/src/hdfs_results.cpp)使用。原生写入优先使用 `LEMO_STORAGE_HDFS_RPC_ENDPOINT`，未指定时使用结果 URI 的 authority。只需 WebHDFS 清理时，保持读取后端不变。结果写入由 `LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND` 选择，受管表写入另见 [HDFS 内表 warehouse](../tables/internal.md#hdfs-内表-warehouse)。

TaskInput.uri 使用 `hdfs://warehouse/data/part.parquet`，path 为空、bytes 为 0；由精确 Schema 约束的任务读取。一个进程目前只映射一个 authority。USER 可省略；不支持 Kerberos。HDFS-only Task 扫描使用原生文件系统，不读取或校验 S3 凭据；HDFS-only FileIO 与结果读取也不激活 httpfs；原生依赖取消适配及构建来源见[S3 读取取消](s3.md#读取取消)。混合来源任务分别配置所需读取器。

每个 Task 独立创建原生 reader、取消状态和读取能力，位置转换只发生在执行进程内；协议往返保留逻辑 URI，不传输进程内读取能力。表 FileIO/元数据和结果消费分别持有独立的 `HdfsReadSession` 生命周期。调用方必须保持源文件不可变，当前状态检查不能保证跨尝试的内容一致性。


## FileIO 的身份与读取地址

`FileIO::canonical_uri()` 返回规范化、可持久引用的文件身份；扫描计划去重、Task 输入、GC 可达性集合和复用的 Iceberg manifest 描述使用此身份。`scan_location()` 仅返回当前进程可读取的位置，供 Parquet footer、Schema、Avro 等读取操作使用，不得写入计划或引用索引。本地与 S3 实现目前两者相同；HDFS 适配必须保持 canonical_uri 为 hdfs://，仅在读取时解析为原生会话能力地址。


## Iceberg manifest 遍历

扫描器从已固定的 metadata JSON 中选择唯一当前 snapshot，读取其 manifest-list，再通过 FileIO 逐个读取 Avro manifest。规划不再调用 iceberg_metadata 的内部递归读取，也不再需要为它暂存 JSON。仍使用固定 DuckDB 的 Avro 解码和 Parquet footer/Schema 检查；独立对照测试继续使用 Iceberg 扩展。

依据 [Iceberg v2 规范](https://iceberg.apache.org/spec/)，status 0/1 为存活文件，2 为已删除条目；manifest content 和存活 data_file.content 必须为 0。缺失/歧义的当前 snapshot、重复 manifest、重复存活文件、未知 status、delete manifest、存活 delete file 和非 Parquet 输入均失败。最多 10000 个 manifest、100000 条记录（包括已删除条目）和 10000 个存活文件。当前读取路径要求 v2 的 content 字段，不承诺旧 v1 manifest 导入兼容。

读取范围仍是完整 manifest 遍历，没有分区裁剪或统计信息下推；这是访问路径接入，不代表分区裁剪、统计下推或容量验证。


## HdfsFileIO 使用与生命周期

```cpp
lemo::HdfsFileIO io("http://namenode:9870", "warehouse", "reader");
auto json = io.read_metadata("hdfs://warehouse/table/metadata.json");
io.configure(executor); // 注册原生 HDFS 文件系统，无 S3 凭据依赖
const auto location = io.scan_location("hdfs://warehouse/table/data.parquet");
// io 必须存活到 executor 使用 location 的查询结束。
```

canonical_uri 只接受配置的同一 namespace，且不发出网络请求；read_metadata 使用配置的 HDFS 读取后端，先检查 FILE 状态和 1..8 MiB 大小，再精确读取并复核状态。它返回原始字节，JSON 语义由表格式层验证。空文件、超限、短读和读取中状态变化均失败。

`HdfsReadSession`（`modules/storage/files/include/lemo/storage/hdfs_files.hpp`）统一精确文件注册、原始元信息读取、结果校验及 DuckDB 文件系统接入。`scan_location` 缓存进程内能力地址，不缓存文件内容；元信息可在创建执行器前读取，`configure` 可重复调用并接入不同 DuckDB 实例。每个实例保持自己的路由表，会话析构撤销全部注册，已打开读者保留停止状态。调用方可跨线程调用 request_stop；其余 FileIO 接口按单调用方使用。停止后元信息读取、配置及缓存地址访问均拒绝。FileIO 的 configure 不接管调用方取消，调用方仍须停止 FileIO；Task 和结果游标已绑定会话取消。结果消费见[结果读取与校验](#select-结果读取与校验)。

模拟 WebHDFS 测试覆盖原始元信息往返、空/超大文件在 OPEN 前拒绝、跨 namespace 零请求拒绝、短读/mtime 改变拒绝，以及通过 HdfsFileIO 读取 Parquet 与 DuckDB 对照。这些是当前模拟传输和 FileIO 合同，不代表 Iceberg Catalog/SQL 或真实服务的端到端验收。


## SQL 与 Catalog 入口

受管入口：配置 HDFS 环境后，通过[标准创建与文件导入](../tables/internal.md#批量-parquet-初始化)初始化内表，并使用 HDFS warehouse 保存表拥有的文件。Worker 配置同一逻辑 authority 及可达端点；Master 只消费 metastore 描述，不注册原始文件清单。按[集群部署](../deployment/cluster.md)和[frontend 部署](../deployment/frontend.md)完成受控映射。以下 `LEMO_FRONTEND_DSN` 是示例中的 psql 连接字符串，请替换为实际 socket、端口和用户：

```sh
LEMO_FRONTEND_DSN='host=/tmp/lemo-frontend port=55432 dbname=postgres user=ROLE'
psql "$LEMO_FRONTEND_DSN" -c 'EXPLAIN SELECT COUNT(*) AS n FROM business.orders'
psql "$LEMO_FRONTEND_DSN" -c 'SELECT COUNT(*) AS n FROM business.orders'
```


[外部 Iceberg 目录](../tables/external-catalog.md#用-sql-读取和写入)可通过 `iceberg-hadoop-hdfs` 发现 HDFS 仓库中的表，也可通过 REST 或静态索引定位。外部表只读，写入目标须为受管内表。

旧 Catalog 元信息 URI 和引用索引接受规范 hdfs:// URI，保持原始逻辑身份；不将 HTTP endpoint 或凭据写入 Catalog。`catalog-backfill-references` 根据元信息 URI 自动选择 HdfsFileIO，使用当前进程环境访问存储。`--master-catalog-table` 是 Catalog 表身份定位；参数存在不证明每种 Catalog/存储组合都能读取。本地来源同样采用 metastore 内表和标准初始化。HDFS 业务表写入仍按本文开头的支持边界处理，普通 SELECT 的临时结果保留走独立合同。

旧独立 Iceberg CLI 验证脚本已随入口退役，其 Catalog 空/非空表构造、结果比对及 WebHDFS Worker RPC 取消夹具也已退出当前测试程序。过去的验证不作为当前制品覆盖；不得从保留的生产 Catalog/回填 API 推断这条旧 CLI 链路仍在执行。


## 当前扫描与故障验证边界

当前测试入口为 `storage_hdfs_contract`、`storage_native_hdfs_contract` 和 `storage_hdfs_writer_contract`，注册与场景由[测试入口](../../testing/runner.md)维护。旧 `hdfs_transport`、`hdfs_scan`、`hdfs_result_contract`、`hdfs_native` 及其 Python 启动脚本已退役。历史测试范围不能作为当前制品覆盖，跨块 TCP 读取、Worker RPC 取消及槽位围栏仍需逐项核对迁移。

## 远程取消与重试归属

Task 原生 HDFS 扫描通过 HdfsReadSession 调用所选后端，不再经过 httpfs，因此不依赖 `http_retries=0` 来保证退出。`HdfsFileIO.configure` 仅注册原生文件系统，不再修改 httpfs 重试设置。Task 混合 S3 输入由原有 S3 配置处理，原生 HDFS 适配不再调整 httpfs 重试值。WebHdfsReader 没有应用层自动重试；Worker 的任务重试仍由调度器决定。这不是禁用分布式任务恢复。





## libhdfspp 默认读取后端

生产 HDFS 扫描使用默认的 `libhdfspp`。需要 WebHDFS 兼容读取的部署可显式指定该后端。

`modules/storage/files/src/hdfs_read_backend.hpp` 是 storage 内部的精确状态、定点读取、统计和永久停止接口。`HdfsReadSession` 只消费此接口；计划、Task 协议和 DuckDB Parquet reader 不感知传输实现。未设置 `LEMO_STORAGE_HDFS_READ_BACKEND` 或为空时默认使用 `libhdfspp`，显式 `libhdfspp` 等价；仅显式 `webhdfs` 才选择兼容读取。未知值直接拒绝；默认原生路径未编译 SDK、缺少 RPC 端点或配置不合法时明确失败，不静默切回 WebHDFS。该选择统一作用于 Task、表 FileIO/元数据及 HDFS 结果读取，不改变结果写入后端。

HDFS 默认读取部署须使用 `python3 scripts/prepare_dev.py --with-hdfspp` 构建；不含 SDK 的构建仍可用于非 HDFS 工作负载或显式 WebHDFS 读取。统一 runner 按固定来源准备 checkout 自己的 `.deps/test-runner/hdfspp-3.4.2`；`--hdfspp-root` 是经过来源校验的只读覆盖，`--hdfspp-archive-cache` 仅复用校验一致的下载归档。SDK 是 Hadoop 3.4.2 内的 libhdfspp（其库自身版本号为 0.1.0），不是 JNI libhdfs，也不引入 JVM。来源固定为 Hadoop commit `84e8b89ee2ebe6923691205b9e171badde7a495c`，依赖 Boost 1.84.0、上游测试固定的 GoogleTest commit `703bd9caab50b139428cea1aaff9974ebee5742e`，SHA256 由 `scripts/bootstrap_hdfspp.py` 唯一维护。Protobuf 复用既有校验过的 gRPC 前缀；部署包校验 SDK 收据并携带来源及许可。

运行配置示例（作用于执行读取的 metastore、Master、Worker 或独立工具；第一项可省略）：

```text
LEMO_STORAGE_HDFS_READ_BACKEND=libhdfspp
LEMO_STORAGE_HDFS_RPC_ENDPOINT=172.18.128.194:48400
LEMO_STORAGE_HDFS_AUTHORITY=lemo-hdfs3
LEMO_STORAGE_HDFS_USER=bench
```

RPC 端点与逻辑 authority 分离，当前只接受显式 numeric IPv4:port，以免把 SDK 同步 DNS 解析伪装成可取消 I/O；不支持此路径的 DNS、HA 自动切换、Kerberos 或安全集群。Table/FileIO 的元数据和数据读取也使用所选后端；WebHDFS 读取及兼容结果上传仍需原有 `LEMO_STORAGE_HDFS_WEB_ENDPOINT`，原生结果写入按独立配置选择。这个选择不改变 local/cluster 模式、Shuffle 和临时结果的归属。

每个 Task 私有 FileSystem、两个 I/O 工作线程、NameNode 连接及文件句柄；不跨 Task 共享 SDK 实例，因为上游 FileSystem 析构会停止其 IoService。适配层通过 SDK 的 IoService 接口持有两个线程，在最终销毁 FileSystem 之前停止并 join；上游 Stop 只设置停止信号，不能当作线程已退出。连接在安装 Task 停止处理器之后按需建立。每个精确 URI 复用已打开句柄。定点读取使用 SDK 的 PositionRead，顺序读取游标仍由句柄锁保护。原生和 WebHDFS 扫描后端都直接填充调用方缓冲区。WebHDFS 保留连接互斥，独立的字符串读取接口仍供需要自有字节的调用者使用。只有精确读取及后置身份校验成功后调用方才能消费缓冲区，失败时缓冲区可能已有部分字节，不能当作成功结果。上游 PositionRead 可能在块边界返回部分数据，适配层循环补足精确长度，拒绝零进展、短读和越界。沿用注册/打开/读取前后长度、毫秒 mtime、fileId 校验，不新增数据缓存或跳过身份检查。计时包含等待及必要连接/打开成本，不能当作纯网络耗时；状态/Range 计数表示适配层逻辑调用次数，不等于底层 RPC、HTTP 重定向或跨块传输次数。

原生 HDFS 每个扫描会话默认只允许 1 个 Range 进入 DataNode 读取。仅[选定 SQL 诊断部署](../../testing/runner.md#选定-sql-的-rpc-trace-诊断)可以固定为 1、2 或 4。同一会话内的所有文件共享名额，跨块续读沿用同一名额。不同 Task 仍可并行读取。两个 I/O 线程负责处理 SDK 回调，不决定在途读取数。DuckDB 负责 Parquet 列裁剪、行组选择和预取范围合并，Lemo 不动态调整扫描会话的读取上限。仓库元数据操作和 WebHDFS 不受此限制。

读取请求在本地等待名额，成功和异常退出均释放，停止时唤醒所有等待者并排空已提交回调。名额已满时，每个需要等待的 Range 只累加一次 `range_waits`。`range_wait_ns` 从发现满额到获得名额或停止唤醒（含重新获得锁）累计，包含在 `range_ns` 内，不包括取得初始调度锁的时间，也不计入 `range_read_ns`。原生扫描的 `range_limit` 和 `range_peak` 分别记录该会话的上限和实际在途峰值，跨任务不求和。该机制参考 DuckDB 2.0.0 的 `HTTPClientPool::WaitForAdmission/Close`，不复用 HTTP 连接，不保证等待顺序。

Worker 的 `hdfs_request_summary` 另提供原生 Range 的累计子段：`range_connect_ns`（含连接锁）、`range_open_ns`（句柄查找/打开）、`range_read_ns`（PositionRead 请求发起至完成，包括提交短锁、SDK等待及跨块循环）。原 `range_lock_ns` 保留为兼容字段，整段读锁移除后为零；历史报告中的锁等待数值不改写。失败/取消退出也累计已进入的子段；WebHDFS 的这些原生字段为零。它们与 `range_ns` 嵌套，并发调用可能重叠，不能相加推算 SQL 墙钟或视为纯网络计时；缓冲分配等仍留在总计中。

Hadoop 3.4.2 的 `lib/fs/filehandle.h` 允许在同一句柄上并发调用 `PositionRead`。`filehandle.cc::AsyncPreadSome` 为每次读取创建独立 DataNodeConnection/BlockReader，文件块元信息只读、读取字节计数为 atomic；`readergroup.cc` 用互斥锁登记/取得活跃读取器，`BadDataNodeTracker` 的共享状态也加锁。适配层每个请求拥有独立缓冲、offset/计数和完成 promise，不在等待数据时持有同文件锁；保留 `dispatch_` 短锁，把请求安装与终态取消围栏串行化，保证取消枚举所有已发起的读取器。SDK 的共享游标 `Read/Seek` 不属于这项并发保证，文件系统的顺序游标锁仍保留。未新增线程池、句柄池或放大资源上限。

[原生 HDFS 合同测试](../../../modules/storage/files/tests/native_hdfs_contract_test.cpp)用模拟 SDK 挂起并发请求，验证默认及各诊断上限、等待计量、失败后下一次读取可以进入、停止时在途和等待中的调用均可退出。旧版要求同一会话的两个读取同时进入 DataNode 的 TCP 夹具已[退役](../../testing/runner.md#可选原生-hdfs-客户端)。上游取消行为参见 `RemoteBlockReaderTest.TestCancelWhileReceiving/TestReadCancelBetweenPackets`。

永久停止先围栏新 dispatch，再取消本 Task 的 NameNode 请求与已打开句柄；等待 SDK 完成回调交付结果后才释放读取缓冲；沿用上游同步封装的共享 promise 所有权，完成状态在回调返回前不会被等待者销毁。采用 `patches/hdfspp/0001-terminal-rpc-cancellation.patch` 修补上游 CancelPendingConnect 仅设置标志、在途元数据仍等待正常超时的缺口：在 engine 锁下设置终态，捕获连接后通过已有 CommsError 路径关闭 socket、清空排队/在途请求并完成回调，不缩短正常 RPC 超时，不改变 Worker 槽位或 closed/draining 权威。

定点读取并发及调用方缓冲区依据同版 `fs/filehandle.h` 的 PositionRead 线程约定、`fs/filehandle.cc` 的独立 BlockReader、`reader/readergroup.cc` 的登记/取消同步，以及 Doris 4.1.3 `HdfsFileReader::do_read_at_impl` 的 Slice/hdfsPread。保留本项目 Task 私有取消域和每次读前后状态检查；不迁移 Doris 的 JNI 客户端、全局句柄池或较弱的路径变化检测。

实际核对同版 `fs/filesystem.cc`、`fs/filehandle.cc`、`fs/namenode_operations.cc`、`rpc/rpc_engine.cc`、`rpc/rpc_connection_impl.{cc,h}`、`reader/block_reader.cc`、`connection/datanodeconnection.cc` 与 `rpc_engine_test.cc`、`remote_block_reader_test.cc`。采用原生 RPC/DataTransfer、精确状态和句柄取消，补齐终态 RPC 清退；未迁移 SDK 完整 HA/认证策略。独立 SDK 门槛 `hdfspp_contract` 仍可显式选取。旧 TCP 适配/Worker 门槛 `hdfs_native` 已退役，原跨八块读取、并行缓冲区哨兵和取消清退断言的迁移待核对，历史结果不能作为当前覆盖。
