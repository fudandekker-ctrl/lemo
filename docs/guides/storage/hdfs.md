# HDFS 接入与配置

本文维护当前读取配置、身份和资源约束。真实单机验证方法见[测试指南](../../testing/environments/hdfs.md)，固定环境结果见[历史证据](../../history/real-hdfs-validation.md)。HDFS 业务表写入、认证、HA 和物理多机能力不由现有读取接口推导支持。

普通 SELECT 可通过[local/cluster 存储模式](../deployment/cluster.md#local--cluster-存储模式)将临时查询结果写入独占 HDFS 前缀，使用不覆盖的候选写入和非递归 DELETE；这是结果租约能力，不代表 HDFS 业务表 INSERT/CTAS 或事务提交已经支持。

## SELECT 临时结果直接写出

含原生写入依赖的构建使用 `python3 scripts/prepare_dev.py --with-hdfs-writer`。依赖固定为社区 `duckdb-hdfs` 提交 `3fb20ef426a65b78c620ba79a8c23da6d8d45bc2` 的 Rust 客户端桥接、其 Cargo.lock 固定的 `hdfs-native` 提交 `8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72`，以及工作区内的 Rust 1.88.0 工具链；DuckDB 保持 2.0.0。只接入编码字节写入，不加载社区的元信息 SQL 函数或替换现有读取后端。

在 `cluster` 且结果根为 HDFS 时，含该依赖的 Worker 默认使用 native 写入；`CSPARK_HDFS_RESULT_WRITE=native` 显式要求此能力，未构建则拒绝启动。`CSPARK_HDFS_RESULT_WRITE=webhdfs` 保留先本地封存、选中后上传的兼容路径；未包含可选依赖且未显式要求 native 的旧部署仍走兼容路径。RPC 地址由 `CSPARK_HDFS_RPC_ENDPOINT=host:port` 指定，逻辑 namespace、WebHDFS 清理端点及用户沿用现有配置；需要额外 Hadoop 配置时使用独立的 `HADOOP_CONF_DIR`。

Master 通过 Task75 的 `result_port` 明确 SELECT 最终输出端口。只有该端口由 DuckDB 原生 Parquet writer 直接写入独占 HDFS 候选文件，没有本地 Parquet 数据副本；本地仍有候选清单、Shuffle、Broadcast、spill 和日志。写入必须关闭成功才能形成候选回执，Master 仍选择唯一有效 Attempt；RetainResult 只固定已选候选，不重新编码或上传。消费仍校验完整 SHA256，再走既有原生读取和有界结果批次。

Worker 候选所有者在派发 CREATE 前登记责任，`overwrite=false`；已存在的文件不能被覆盖或由本次失败清理删除。候选按实际编码字节占用独立 8 GiB/4096 条预算，已选结果继续受原保留预算约束。CREATE 前先检查已存在对象；CREATE 在连接重试与 NameNode 切换两层均禁止自动重发，其他操作沿用原重试。CREATE 派发后发生未知错误时，不推断本次未创建，也不凭文件存在删除它：继续保留责任，需取得所有权证据或由操作者处理独占前缀。原生调用取消只让对应 Task 退出等待，在途 RPC 持有独立字节和候选责任，排空后再由现有 reaper 删除。固定原生客户端的发送、ACK 与心跳子任务在错误出口均须中断并等待退出，不能以丢弃 JoinHandle 当作排空。未选中候选未排空或删除失败时 Query 保持 draining；已交付结果租约独立于 Query 关闭。全部产物/结果/传输读者退出、删除成功后才归还相应额度。

完成确认只在 NameNode 返回 `complete=false` 时退避。固定客户端适配采用 10、20、40ms 起步并逐次翻倍，最后一段截断到剩余预算；累计退避等待仍为上游五段等待之和 15.5 秒。该预算不包含 RPC 执行时间，原单次 RPC 错误/超时策略保持不变，不宣称 15.5 秒端到端硬超时。首次确认成功不等待，RPC 错误不在此层重试；预算耗尽按原错误失败，不形成可发布回执。前台取消标记与条件变量等待谓词在同一互斥锁下更新/通知，避免检查与挂起之间丢失唤醒；取消不丢弃在途确认或停止其他文件的运行时，后台关闭排空及删除成功前继续持有责任和额度。

原生字节适配由 storage 拥有；候选发布、租约交接、取消和清理策略由 Worker 拥有。桥接使用有界的共享 I/O 运行时及每文件独立命令流，取消一个文件不停止共享运行时。原生候选 CREATE 意图、已确认候选及成功结果写入稳定根元信息；保留根重启后恢复结果和清理责任。未知 CREATE 不猜测所有权，持久隔离并保守预留候选预算，仍需运维核对。WebHDFS 兼容上传也在写入前持久化意图，不能在归档前重启时遗忘文件。完整保留期限、恢复前提及不支持范围见[存储模式指南](../deployment/cluster.md#local--cluster-存储模式)。

原生 SELECT 写出已通过范围回归及独立 Linux HDFS 实例验证，具体制品、取消/清理边界及未覆盖范围见[工作项](../../work-items/remote-query-results.md#hdfs-select-结果直写切片)。旧 WebHDFS 上传证据不替代该路径的验证。

## 原生 WebHDFS 读取基础层

`include/cspark/storage/hdfs.hpp` / `src/storage/hdfs.cpp` 提供 WebHdfsReader，使用已有 libcurl 依赖。逻辑文件身份为 `hdfs://authority/absolute-path`；HTTP(S) NameNode/HttpFS 端点单独传入，不能将 HDFS RPC 端口自动当成 WebHDFS 端口。只接受配置的同一逻辑 authority。

```cpp
cspark::WebHdfsReader reader("http://namenode:9870", "warehouse", "reader");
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

HDFS 状态检查直接调用固定 DuckDB 内置的 `duckdb_yyjson` 解析器，不再为每次 FileStatus 编译/执行 SQL，也不新增 JSON 运行时依赖。按固定 DuckDB JSON reader flags 解析；根对象和 FileStatus 对象的重复键（含转义后相同的键）、必需字段、FILE 类型、非负有界整数和可选 fileId 继续严格检查。注册时及 Range 读取前后仍检查长度、mtime 和可用的 fileId；不缓存状态、不减少检查次数。该身份检查不提供内容快照或事务版本锁。

每个 WebHdfsReader 会话保留自己的 libcurl GET handle，逐请求 reset 选项并复用连接缓存；同一 reader 的副本共享会话、计数和永久取消标志。handle 同时只允许一个请求，等待会话使用权时也检查取消；独立 reader 不共享连接或取消状态。`status_ns` / `range_ns` 包含等待会话使用权及 GET 的时间，不能直接解释为纯网络耗时。写入请求仍使用各自请求对象。析构在使用者退出后释放 handle；不增加全进程连接池或后台请求。服务器关闭连接时由 libcurl 按既有协议重新连接，仍拒绝短读、越界和不合法重定向。

机制依据：实际读取 DuckDB v2.0.0 的 `extension/json/include/json_common.hpp::ReadDocument/READ_FLAG`、内置 `third_party/yyjson/include/yyjson.hpp` 对象迭代/类型接口及 `test/sql/json/test_json_cast.test`；读取同版 `src/main/http/http_client_pool.cpp` 的独占借用、关闭及等待取消边界和 `test/sql/settings/http_client_pool_capacity.test`，以及固定 httpfs `77392a72077a85897db2519fae11e2c0da972b8a` 的 `src/http/httpfs.cpp`。采用直接元数据解析、会话内连接复用和取消隔离，未迁移内核完整池策略，未运行上游测试。libcurl 的 [reset 语义](https://curl.se/libcurl/c/curl_easy_reset.html)保留连接缓存，[线程约束](https://curl.se/libcurl/c/threadsafe.html)要求 handle 不被并发使用；本实现用会话互斥保证，不共享全局连接缓存。依赖准备从同一校验过的 DuckDB 源归档安装 parser 头文件，不升级内核或 httpfs。

## Task 扫描的原生文件系统适配

`StorageScanSession` 的 HDFS 输入通过 `src/storage/hdfs_filesystem.cpp` 注册固定 DuckDB 2.0.0 `FileSystem`，提供只读 `OpenFile`、定点/顺序读取、Seek 和文件元信息。DuckDB 继续拥有 Parquet 解码、列裁剪、RowGroup 选择及预取；不引入第二套页缓存或预取线程。单个 DuckDB 实例仅注册一个适配器，实例内路由表由适配器持有；不同 Task 的 reader、取消标志和统计独立。

逻辑 `hdfs://authority/path` 仍保留在计划中；会话返回随机的 `hdfs://cspark-scan-.../N.parquet` 进程内读取能力，仅供该实例中的原生执行使用，不建立 HTTP listener，不持久化为表或任务身份。会话销毁撤销路由并永久停止其 reader；已打开的原生句柄保留停止状态直至使用者退出，不因清理路由而释放仍在使用的状态。取消一个会话不停止共享同一 DuckDB 实例的其他会话。

注册和打开校验精确文件身份；每次非空读取前及每个最多 8 MiB 分段交付前，再校验长度、mtime 和可选 fileId。短读、越界、写入、失效能力及文件变化必须失败，不能通过取消校验换取性能。HDFS-only Task 扫描无需激活 httpfs；混合 S3 输入继续配置原有 httpfs。默认底层仍是 WebHDFS 请求和 reader 内连接复用，每次 OPEN 仍有 NameNode/DataNode 重定向；下述可选 libhdfspp 后端直接使用 RPC/DataTransfer。状态/Range 计时含 reader 会话等待，不是网络专属计时。

依据：实际核对 DuckDB 2.0.0 的 `common/file_system.hpp`、`common/virtual_file_system.cpp` 注册/打开/句柄所有权，以及 `extension/parquet/parquet_reader.cpp::ShouldAndCanPrefetch`；沿用本项目输出文件系统的数据库生命周期注册方式。对照 Spark 3.5.2 的 `ParquetFileFormat`、Parquet 1.13.1 `HadoopInputFile`/`ParquetFileReader`，Hadoop 3.3.4 `DFSInputStream`/`BlockReaderFactory` 和 `TestDFSInputStream`，以及 Doris 4.1.3 (`7126cf65`) `HdfsFileReader`、`FileHandleCache`、`vparquet_reader.cpp`、`buffered_reader.cpp` 和合并读取/预取关闭测试。采用原生随机访问接口、已打开句柄持有状态和读取生命周期隔离；不迁移其计算引擎、Hadoop/JVM 依赖、块协议、缓存策略或故障恢复机制。上游测试只阅读，未运行。实现、验证和性能证据分别报告，不能由接口迁移推导加速。

## DuckDB 进程内范围适配

<a id="http-bridge-retirement-candidate"></a>
### 兼容 HTTP bridge 的退役候选

分类：接口收敛候选及文档一致性缺口，非已确认运行缺陷；状态：L3 待决定是否结束兼容入口。静态核对基线 `9e6552dd`，未运行本候选验证，未核验仓库外 C++ 调用者。

`HdfsRangeBridge` 仍由 `cspark_storage` 编译，仓库内所查实例化只在 `tests/storage/hdfs_test.cpp` 的显式桥接和取消场景；正常 StorageScanSession、Worker 结果读取及 HdfsFileIO 使用 `HdfsReadSession` 原生文件系统。它目前仍有下文的有效兼容合同，不能仅据没有生产调用删除。`docs/design/worker.md` 的 HDFS 取消段仍将该 bridge 的监听 socket 接纳/关闭描述为普通 Task 行为，与当前主路径不符；应在对应 owner 区分两条路径，不能把桥接测试外推为原生会话证据。

最小下一步：先决定是否退役公开 HdfsRangeBridge 接口，再核对普通读取、变化/短读及取消断言在原生会话中的对应覆盖；混合夹具保留独立有效断言，专属 HTTP 服务行为随兼容合同退出。范围包括头文件、实现、CMake、测试/脚本和现行说明；保留 WebHdfsReader、原生 FileSystem、后端选择、结果写入与取消合同，不顺带移除 WebHDFS 后端。若继续保留入口，只同步文档并结束退役候选；未决定前不删除实现。

显式兼容/测试 bridge 入口使用 `HdfsRangeBridge`；Task、结果消费和表 FileIO 已统一使用下述原生文件系统会话，不依赖它。该兼容入口为已注册的精确 HDFS 文件生成临时回环 HTTP URL，供已加载 httpfs 的 DuckDB 使用；桥接对象必须存活至查询结束。只绑定 127.0.0.1 和随机端口，使用随机路由前缀，不作为外部 HTTP 服务。该 URL 是进程内句柄，不能写入表元信息、持久任务身份或跨节点传递。

注册时解析有界 FileStatus JSON，要求 FILE 类型、非负整数长度/修改时间及合法可选 fileId，拒绝重复字段、目录与符号链接。HEAD 返回已注册长度；GET 支持完整读取或单个 closed/open-ended/suffix Range，单次上游取数最多 8 MiB。每次响应前及每块发布前核对长度、修改时间和可选 fileId；上游失败或文件变化时返回错误，已开始的响应关闭为短正文，不能混入错误页面冒充 Parquet 数据。

边界：目前每桥串行服务 HTTP 请求，无共享数据缓存，每次状态校验增加元信息请求；关闭时会主动取消上游请求和本机连接，不仅等待默认超时；这是 libcurl 协作取消，不是所有 DNS/TLS/系统调用的硬实时保证。长度/mtime/fileId 对比用于变化检测，不是内容摘要，也不能替代 HDFS 文件不可变约定或表快照保证。真实单机服务有独立历史记录；TLS/认证、HA 和并发吞吐不由模拟测试证明。


## 取消与资源释放

WebHdfsReader::request_stop() 可跨线程调用，永久停止该 reader 及其副本共享的请求状态。新的状态/范围请求在派发前抛出 Cancelled；在途请求通过 libcurl progress 回调中断，并在返回后再次检查取消状态。副本共享停止状态，因此不同查询应创建独立 reader，而不是复用已停止的实例。

HdfsRangeBridge::request_stop() 同时停止接收、取消 reader、关闭当前客户端连接；析构先执行同样操作再回收服务线程。停止后不再接受文件注册。execute_task 通过 StorageScanSession 将存储取消注册到 DuckDBExecutor 的永久停止回调；原生片段执行期间同时保留扫描会话与输出 Writer 的停止处理，Writer 退出后恢复外层扫描会话回调，退出任务时同步注销回调后释放会话。停止发生在注册前也会立即停止新注册的资源。


## 任务执行配置

每个执行进程配置以下环境变量（不会写入任务协议）：

```sh
export CSPARK_EXTENSION_DIRECTORY=/absolute/path/to/duckdb_extensions
export CSPARK_HDFS_ENDPOINT=http://namenode:9870
export CSPARK_HDFS_AUTHORITY=warehouse
export CSPARK_HDFS_USER=reader
```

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
cspark::HdfsFileIO io("http://namenode:9870", "warehouse", "reader");
auto json = io.read_metadata("hdfs://warehouse/table/metadata.json");
io.configure(executor); // 注册原生 HDFS 文件系统，无 S3 凭据依赖
const auto location = io.scan_location("hdfs://warehouse/table/data.parquet");
// io 必须存活到 executor 使用 location 的查询结束。
```

canonical_uri 只接受配置的同一 namespace，且不发出网络请求；read_metadata 使用配置的 HDFS 读取后端，先检查 FILE 状态和 1..8 MiB 大小，再精确读取并复核状态。它返回原始字节，JSON 语义由表格式层验证。空文件、超限、短读和读取中状态变化均失败。

`HdfsReadSession`（`include/cspark/storage/hdfs_files.hpp`）统一精确文件注册、原始元信息读取、结果全文摘要及 DuckDB 文件系统接入。`scan_location` 缓存进程内能力地址，不缓存文件内容；元信息可在创建执行器前读取，`configure` 可重复调用并接入不同 DuckDB 实例。每个实例保持自己的路由表，会话析构撤销全部注册，已打开读者保留停止状态。调用方可跨线程调用 request_stop；其余 FileIO 接口按单调用方使用。停止后元信息读取、配置及缓存地址访问均拒绝。FileIO 的 configure 不接管调用方取消，调用方仍须停止 FileIO；Task 和结果游标已绑定会话取消。结果消费保留发布长度及完整 SHA 校验，摘要和扫描复用同一后端，逐块继续检查长度、mtime/fileId。

模拟 WebHDFS 测试覆盖原始元信息往返、空/超大文件在 OPEN 前拒绝、跨 namespace 零请求拒绝、短读/mtime 改变拒绝，以及通过 HdfsFileIO 读取 Parquet 与 DuckDB 对照。已通过下述模拟 WebHDFS 的 Catalog/SQL 链路；该 Iceberg Catalog 路径的常驻真实服务验收仍未完成，不能用精确 Parquet 文件验证替代。


## SQL 与 Catalog 入口

精确文件入口：配置前述 HDFS 环境变量后，在常驻 master 使用 `--object-table orders=hdfs://warehouse/path/part.parquet --extensions DIR` 注册精确 Parquet 文件，多文件重复 `--object-table`。Worker 使用 `join-worker` 启动，并分别配置同一逻辑 authority 及可达端点。该入口直接登记精确文件，不通过 Catalog 表名发现文件。常驻 Catalog 分支没有 `--storage hdfs` 选择，不能据旧独立 CLI 的 Iceberg 验证推断常驻 Catalog 已接通相同 HdfsFileIO 路径。按[集群部署](../deployment/cluster.md)和[frontend 部署](../deployment/frontend.md)完成受控映射，通过 PG 提交查询和计划说明：

```sh
psql "$CSPARK_FRONTEND_DSN" -c 'EXPLAIN SELECT COUNT(*) AS n FROM business.orders'
psql "$CSPARK_FRONTEND_DSN" -c 'SELECT COUNT(*) AS n FROM business.orders'
```


Catalog 与独立工具入口：Catalog 元信息 URI 和引用索引接受规范 hdfs:// URI，保持原始逻辑身份；不将 HTTP endpoint 或凭据写入 Catalog。`catalog-backfill-references` 根据元信息 URI 自动选择 HdfsFileIO，使用当前进程环境访问存储。`--catalog-table` 按 Catalog 表身份注册，与 `--object-table` 的精确文件列表分开；参数存在不证明每种 Catalog/存储组合都能读取。`--shared-table` 只用于 Worker 可直接读取的本地 Parquet 文件。下述旧独立 CLI 场景中的 HDFS INSERT 在 Catalog/存储访问前明确拒绝；这属于业务表写入限制，不影响普通 SELECT 的临时结果保留。

历史独立 CLI 测试启动 Catalog、Worker 和 CLI 进程，以模拟 WebHDFS 提供无快照的 Iceberg 元信息，验证 EXPLAIN、SQL COUNT=0、引用回填与写入提前拒绝。空表不触发 Worker 的 HDFS 数据读取，不能据此宣称非空表全链路或真实集群已通过。


## 非空表与 Worker 读取故障验证

hdfs_bridge 测试现生成两个带字段 ID 的 Parquet 文件、真实 Avro manifest/list，并将描述符全部指向 hdfs://cluster/...。独立 CLI 经 Catalog revision 2 规划，独立 Worker 执行 SQL，输出与本地 VALUES 基准双向 EXCEPT ALL 比较，覆盖重复行、NULL、负数与两个输入文件。引用回填得到五个 HDFS 对象身份，不包含临时 HTTP 地址。

测试为 Worker 设置独立 simple user.name 标记，模拟 DataNode 记录到两个 Parquet 文件的 OPEN 均来自该 Worker；该标记仅用于测试观测，不构成身份认证。元信息与 footer 规划仍由 CLI 读取，原始数据不由 Coordinator 全量下载转发。

仅对 Worker 的 Parquet OPEN 注入短读时，查询失败且不发布 result.parquet；撤销故障后，使用同一 Worker 发起新查询，结果再次通过对照。此处证明失败隔离与恢复后的重新执行，另见下述 RPC 取消验证；仍未证明 Worker 进程崩溃重启或 HDFS HA。


## 远程取消与重试归属

Task 原生 HDFS 扫描直接调用 WebHdfsReader，不再经过 httpfs，因此不依赖 `http_retries=0` 来保证退出。`HdfsFileIO.configure` 仅注册原生文件系统，不再修改 httpfs 重试设置。Task 混合 S3 输入由原有 S3 配置处理，原生 HDFS 适配不再调整 httpfs 重试值。WebHdfsReader 没有应用层自动重试；Worker 的任务重试仍由调度器决定。这不是禁用分布式任务恢复。


新增独立进程测试在模拟 DataNode 记录 Worker 已进入停顿 OPEN 后，通过 NetworkClient.cancel 发送 RPC。验证重复取消可接受、3 秒窗口内进入 cancelled 并清除 attempt 目录、释放槽位；迟到的同一 attempt 提交保持 executions=1 且无结果，close_query 后再次提交被拒绝。恢复服务后，同一 Worker 的后续查询仍与基准一致。

首次测试观察到 running 状态和目录/槽位持续保留，关闭桥接层 httpfs 重试后通过。3 秒是该本机故障测试的窗口，不是对真实 DNS、TLS 或 HDFS 的硬实时保证。


## 可选 libhdfspp 扫描后端

`src/storage/hdfs_read_backend.hpp` 是 storage 内部的精确状态、定点读取、统计和永久停止接口。`HdfsReadSession` 只消费此接口；计划、Task 协议和 DuckDB Parquet reader 不感知传输实现。默认 `CSPARK_HDFS_READ_BACKEND=webhdfs`，显式设为 `libhdfspp` 才选择原生协议；未知值、未编译 SDK 或不合法配置直接失败，不静默切回 WebHDFS。

构建使用 `python3 scripts/prepare_dev.py --with-hdfspp`。统一 runner 按固定来源准备 checkout 自己的 `.deps/test-runner/hdfspp-3.4.2`；`--hdfspp-root` 是经过来源校验的只读覆盖，`--hdfspp-archive-cache` 仅复用校验一致的下载归档。SDK 是 Hadoop 3.4.2 内的 libhdfspp（其库自身版本号为 0.1.0），不是 JNI libhdfs，也不引入 JVM。来源固定为 Hadoop commit `84e8b89ee2ebe6923691205b9e171badde7a495c`，依赖 Boost 1.84.0、上游测试固定的 GoogleTest commit `703bd9caab50b139428cea1aaff9974ebee5742e`，SHA256 由 `scripts/bootstrap_hdfspp.py` 唯一维护。Protobuf 复用既有校验过的 gRPC 前缀；部署包校验 SDK 收据并携带来源及许可。

运行配置示例（作用于 Worker Task 扫描）：

```text
CSPARK_HDFS_READ_BACKEND=libhdfspp
CSPARK_HDFS_RPC_ENDPOINT=172.18.128.194:48400
CSPARK_HDFS_AUTHORITY=cspark-hdfs3
CSPARK_HDFS_USER=bench
```

RPC 端点与逻辑 authority 分离，当前只接受显式 numeric IPv4:port，以免把 SDK 同步 DNS 解析伪装成可取消 I/O；不支持此路径的 DNS、HA 自动切换、Kerberos 或安全集群。Table/FileIO 的元数据访问和查询结果写入仍使用 WebHDFS，原有 `CSPARK_HDFS_ENDPOINT` 配置继续需要。这个选择不改变 local/cluster 模式、Shuffle 和临时结果的归属。

每个 Task 私有 FileSystem、两个 I/O 工作线程、NameNode 连接及文件句柄；不跨 Task 共享 SDK 实例，因为上游 FileSystem 析构会停止其 IoService。适配层通过 SDK 的 IoService 接口持有两个线程，在最终销毁 FileSystem 之前停止并 join；上游 Stop 只设置停止信号，不能当作线程已退出。连接在安装 Task 停止处理器之后按需建立。每个精确 URI 复用已打开句柄；同文件的定点读取按固定 SDK 的 PositionRead 线程约定并发执行，顺序读取游标仍由句柄锁保护，不新增读取线程或修改 DuckDB 的预取策略。原生后端直接填充调用方缓冲区，不再为每个范围申请临时字符串并复制；WebHDFS 后备路径保留原有字符串读取和连接互斥。只有精确读取及后置身份校验成功后调用方才能消费缓冲区，失败时缓冲区可能已有部分字节，不能当作成功结果。上游 PositionRead 可能在块边界返回部分数据，适配层循环补足精确长度，拒绝零进展、短读和越界。沿用注册/打开/读取前后长度、毫秒 mtime、fileId 校验，不新增数据缓存或跳过身份检查。计时包含等待及必要连接/打开成本，不能当作纯网络耗时；状态/Range 计数表示适配层逻辑调用次数，不等于底层 RPC、HTTP 重定向或跨块传输次数。

永久停止先围栏新 dispatch，再取消本 Task 的 NameNode 请求与已打开句柄；等待 SDK 完成回调交付结果后才释放读取缓冲；沿用上游同步封装的共享 promise 所有权，完成状态在回调返回前不会被等待者销毁。采用 `patches/hdfspp/0001-terminal-rpc-cancellation.patch` 修补上游 CancelPendingConnect 仅设置标志、在途元数据仍等待正常超时的缺口：在 engine 锁下设置终态，捕获连接后通过已有 CommsError 路径关闭 socket、清空排队/在途请求并完成回调，不缩短正常 RPC 超时，不改变 Worker 槽位或 closed/draining 权威。

定点读取并发及调用方缓冲区依据同版 `fs/filehandle.h` 的 PositionRead 线程约定、`fs/filehandle.cc` 的独立 BlockReader、`reader/readergroup.cc` 的登记/取消同步，以及 Doris 4.1.3 `HdfsFileReader::do_read_at_impl` 的 Slice/hdfsPread。保留本项目 Task 私有取消域和每次读前后状态检查；不迁移 Doris 的 JNI 客户端、全局句柄池或较弱的路径变化检测。

实际核对同版 `fs/filesystem.cc`、`fs/filehandle.cc`、`fs/namenode_operations.cc`、`rpc/rpc_engine.cc`、`rpc/rpc_connection_impl.{cc,h}`、`reader/block_reader.cc`、`connection/datanodeconnection.cc` 与 `rpc_engine_test.cc`、`remote_block_reader_test.cc`。采用原生 RPC/DataTransfer、精确状态和句柄取消，补齐终态 RPC 清退；未迁移 SDK 完整 HA/认证策略。独立 SDK 门槛 `hdfspp_contract`（含待连接取消）与 TCP 适配/Worker 门槛 `hdfs_native` 均须显式选取；后者检查跨八个块的精确字节补足、持有读者时销毁会话，以及持续停顿到客户端断连的取消，不借服务端恢复制造取消成功。扩展夹具门控同一文件的八个定点读取，校验实际重叠、跨块精确内容与缓冲区哨兵；取消或销毁扫描会话后，全部读取必须完成、TCP 连接清退，已返回的缓冲区不得再被回调修改，另一 Task 仍可读取。它们是模拟协议合同，不能代替真实集群性能验收。
