# HDFS 接入与配置

本文维护当前读取配置、身份和资源约束。真实单机验证方法见[测试指南](../../testing/environments/hdfs.md)，固定环境结果见[历史证据](../../history/real-hdfs-validation.md)。HDFS 写入、认证、HA 和物理多机不由现有读取接口推导支持。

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

此测试是协议契约验证，不是真实 HDFS 集群验证。旧真实服务脚本依赖独立 CLI，已随入口退役；常驻主链的真实服务验证需另补；TLS、认证、HA 和多机性能仍未验证。

Task URI、逻辑/物理计划校验和 execute_task 已接入 HDFS；Worker 调用该执行入口时在本进程读取。HdfsFileIO、Catalog URI 校验与 SQL 存储选择已接入。已验证独立 Catalog/Worker/CLI 进程的空表和非空 Iceberg 查询，以及 Worker 短读失败后重跑；Worker RPC 取消已通过停顿读取测试，真实单机 HDFS 另有历史验收，HDFS 写入未实现。


## 扫描适配与会话边界

Worker 使用 `StorageScanSession` 准备本地、S3、HDFS 输入并取得进程内读取地址；业务计划仍只保存逻辑 URI。协议判断、httpfs/S3 配置、HDFS bridge 创建及其取消处理由 storage 实现负责。片段执行只持有会话生命周期；Task 的输入、Shuffle、输出身份、槽位和 closed/draining 权威不迁移到存储层。此接口是 DuckDB 扫描适配，不是新的 Parquet reader 或通用行编解码层；TableFormat/FileIO 的目录和快照职责保持原有归属。

HDFS 状态检查直接调用固定 DuckDB 内置的 `duckdb_yyjson` 解析器，不再为每次 FileStatus 编译/执行 SQL，也不新增 JSON 运行时依赖。按固定 DuckDB JSON reader flags 解析；根对象和 FileStatus 对象的重复键（含转义后相同的键）、必需字段、FILE 类型、非负有界整数和可选 fileId 继续严格检查。注册时及 Range 读取前后仍检查长度、mtime 和可用的 fileId；不缓存状态、不减少检查次数。该身份检查不提供内容快照或事务版本锁。

每个 WebHdfsReader 会话保留自己的 libcurl GET handle，逐请求 reset 选项并复用连接缓存；同一 reader 的副本共享会话、计数和永久取消标志。handle 同时只允许一个请求，等待会话使用权时也检查取消；独立 reader 不共享连接或取消状态。`status_ns` / `range_ns` 包含等待会话使用权及 GET 的时间，不能直接解释为纯网络耗时。写入请求仍使用各自请求对象。析构在使用者退出后释放 handle；不增加全进程连接池或后台请求。服务器关闭连接时由 libcurl 按既有协议重新连接，仍拒绝短读、越界和不合法重定向。

机制依据：实际读取 DuckDB v2.0.0 的 `extension/json/include/json_common.hpp::ReadDocument/READ_FLAG`、内置 `third_party/yyjson/include/yyjson.hpp` 对象迭代/类型接口及 `test/sql/json/test_json_cast.test`；读取同版 `src/main/http/http_client_pool.cpp` 的独占借用、关闭及等待取消边界和 `test/sql/settings/http_client_pool_capacity.test`，以及固定 httpfs `77392a72077a85897db2519fae11e2c0da972b8a` 的 `src/http/httpfs.cpp`。采用直接元数据解析、会话内连接复用和取消隔离，未迁移内核完整池策略，未运行上游测试。libcurl 的 [reset 语义](https://curl.se/libcurl/c/curl_easy_reset.html)保留连接缓存，[线程约束](https://curl.se/libcurl/c/threadsafe.html)要求 handle 不被并发使用；本实现用会话互斥保证，不共享全局连接缓存。依赖准备从同一校验过的 DuckDB 源归档安装 parser 头文件，不升级内核或 httpfs。此前固定制品的 Q3 证据来自独立实验制品，不能等同于当前 main 已完成相同集群验收。

## DuckDB 进程内范围适配

`HdfsRangeBridge` 为已注册的精确 HDFS 文件生成临时回环 HTTP URL，供已加载 httpfs 的 DuckDB 使用；桥接对象必须存活至查询结束。只绑定 127.0.0.1 和随机端口，使用随机路由前缀，不作为外部 HTTP 服务。该 URL 是进程内句柄，不能写入表元信息、持久任务身份或跨节点传递。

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

TaskInput.uri 使用 `hdfs://warehouse/data/part.parquet`，path 为空、bytes 为 0；由精确 Schema 约束的任务读取。一个进程目前只映射一个 authority。USER 可省略；不支持 Kerberos。HDFS-only 任务只加载 httpfs，不读取或校验 S3 凭据。混合来源任务分别配置所需读取器。

每个任务独立创建 bridge，位置转换只发生在执行进程内；协议往返保留逻辑 URI，不传输临时 HTTP URL。调用方必须保持源文件不可变，当前状态检查不能保证跨尝试的内容一致性。


## FileIO 的身份与读取地址

`FileIO::canonical_uri()` 返回规范化、可持久引用的文件身份；扫描计划去重、Task 输入、GC 可达性集合和复用的 Iceberg manifest 描述使用此身份。`scan_location()` 仅返回当前进程可读取的位置，供 Parquet footer、Schema、Avro 等读取操作使用，不得写入计划或引用索引。本地与 S3 实现目前两者相同；HDFS 适配必须保持 canonical_uri 为 hdfs://，仅在读取时解析为 bridge 地址。


## Iceberg manifest 遍历

扫描器从已固定的 metadata JSON 中选择唯一当前 snapshot，读取其 manifest-list，再通过 FileIO 逐个读取 Avro manifest。规划不再调用 iceberg_metadata 的内部递归读取，也不再需要为它暂存 JSON。仍使用固定 DuckDB 的 Avro 解码和 Parquet footer/Schema 检查；独立对照测试继续使用 Iceberg 扩展。

依据 [Iceberg v2 规范](https://iceberg.apache.org/spec/)，status 0/1 为存活文件，2 为已删除条目；manifest content 和存活 data_file.content 必须为 0。缺失/歧义的当前 snapshot、重复 manifest、重复存活文件、未知 status、delete manifest、存活 delete file 和非 Parquet 输入均失败。最多 10000 个 manifest、100000 条记录（包括已删除条目）和 10000 个存活文件。当前读取路径要求 v2 的 content 字段，不承诺旧 v1 manifest 导入兼容。

读取范围仍是完整 manifest 遍历，没有分区裁剪或统计信息下推；这是访问路径接入，不代表分区裁剪、统计下推或容量验证。


## HdfsFileIO 使用与生命周期

```cpp
cspark::HdfsFileIO io(extensions, "http://namenode:9870", "warehouse", "reader");
auto json = io.read_metadata("hdfs://warehouse/table/metadata.json");
io.configure(executor); // 只加载 httpfs，无 S3 凭据依赖
const auto location = io.scan_location("hdfs://warehouse/table/data.parquet");
// io 必须存活到 executor 使用 location 的查询结束。
```

canonical_uri 只接受配置的同一 namespace，且不发出网络请求；read_metadata 直接使用 WebHDFS，先检查 FILE 状态和 1..8 MiB 大小，再精确读取并复核状态。它返回原始字节，JSON 语义由表格式层验证。空文件、超限、短读和读取中状态变化均失败。

scan_location 对每个逻辑 URI 缓存进程内桥接地址，避免重复注册耗尽路由表；不缓存文件内容，后续读取仍核对注册状态。对象拥有独立临时目录与桥接线程，析构先关闭 bridge 再清理目录。调用方可跨线程调用 request_stop；其余接口按单调用方使用。停止后元信息读取、配置及缓存读取地址访问均拒绝。当前 configure 不自动挂接调用方执行器取消；调用方需停止 FileIO，Worker Task 路径已有独立的取消绑定。

模拟 WebHDFS 测试覆盖原始元信息往返、空/超大文件在 OPEN 前拒绝、跨 namespace 零请求拒绝、短读/mtime 改变拒绝，以及通过 HdfsFileIO 读取 Parquet 与 DuckDB 对照。已通过下述模拟 WebHDFS 的 Catalog/SQL 链路；真实 HDFS 仍未验证。


## SQL 与 Catalog 入口

配置前述 HDFS 环境变量后，在常驻 master 注册 Catalog 来源并选择 `--storage hdfs`，Worker 使用 `join-worker` 启动。按[集群部署](../deployment/cluster.md)和[frontend 部署](../deployment/frontend.md)完成受控映射，通过 PG 提交查询和计划说明：

```sh
psql "$CSPARK_FRONTEND_DSN" -c 'EXPLAIN SELECT COUNT(*) AS n FROM business.orders'
psql "$CSPARK_FRONTEND_DSN" -c 'SELECT COUNT(*) AS n FROM business.orders'
```


Catalog 元信息 URI 和引用索引接受规范 hdfs:// URI，保持原始逻辑身份；不将 HTTP endpoint 或凭据写入 Catalog。`catalog-backfill-references` 根据元信息 URI 自动选择 HdfsFileIO，使用当前进程环境访问存储。`--shared-table` 用于 Worker 可直接读取的本地 Parquet 文件，HDFS 表使用 `--catalog-table`。HDFS INSERT 在任何 Catalog/存储访问前明确拒绝，尚未实现写入。

新增测试启动独立 Catalog、Worker 和 CLI 进程，以模拟 WebHDFS 提供无快照的 Iceberg 元信息，验证 EXPLAIN、SQL COUNT=0、引用回填与写入提前拒绝。空表不触发 Worker 的 HDFS 数据读取，不能据此宣称非空表全链路或真实集群已通过。


## 非空表与 Worker 读取故障验证

hdfs_bridge 测试现生成两个带字段 ID 的 Parquet 文件、真实 Avro manifest/list，并将描述符全部指向 hdfs://cluster/...。独立 CLI 经 Catalog revision 2 规划，独立 Worker 执行 SQL，输出与本地 VALUES 基准双向 EXCEPT ALL 比较，覆盖重复行、NULL、负数与两个输入文件。引用回填得到五个 HDFS 对象身份，不包含临时 HTTP 地址。

测试为 Worker 设置独立 simple user.name 标记，模拟 DataNode 记录到两个 Parquet 文件的 OPEN 均来自该 Worker；该标记仅用于测试观测，不构成身份认证。元信息与 footer 规划仍由 CLI 读取，原始数据不由 Coordinator 全量下载转发。

仅对 Worker 的 Parquet OPEN 注入短读时，查询失败且不发布 result.parquet；撤销故障后，使用同一 Worker 发起新查询，结果再次通过对照。此处证明失败隔离与恢复后的重新执行，另见下述 RPC 取消验证；仍未证明 Worker 进程崩溃重启或 HDFS HA。


## 远程取消与重试归属

HDFS 任务及 HdfsFileIO.configure 将 DuckDB `http_retries` 设为 0：这层 HTTP 是本进程桥接服务，取消后桥接连接已经停止，httpfs 再次连接会延迟查询退出。Worker 的任务重试仍由调度器决定；此配置不是禁用分布式任务恢复。该配置在每个 HDFS 任务连接及 FileIO 配置连接上设置，不能只初始化共享实例后缓存“已设置”：历史多连接实测表明其他连接仍可能保留默认重试值。混合 HDFS/S3 任务在该连接中的 HTTP 访问也不使用 httpfs 内部重试；纯 S3 路径不改变。

新增独立进程测试在模拟 DataNode 记录 Worker 已进入停顿 OPEN 后，通过 NetworkClient.cancel 发送 RPC。验证重复取消可接受、3 秒窗口内进入 cancelled 并清除 attempt 目录、释放槽位；迟到的同一 attempt 提交保持 executions=1 且无结果，close_query 后再次提交被拒绝。恢复服务后，同一 Worker 的后续查询仍与基准一致。

首次测试观察到 running 状态和目录/槽位持续保留，关闭桥接层 httpfs 重试后通过。3 秒是该本机故障测试的窗口，不是对真实 DNS、TLS 或 HDFS 的硬实时保证。
