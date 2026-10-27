# HDFS 接入进度（整理前快照）

> 固定基线的历史过程与证据。早期限制、计划与“当前”仅适用于各自基线；现行入口见[文档导航](../../README.md)。

当前状态（2026-10-22）：已完成 Hadoop 3.4.2 真实单机 NameNode/DataNode、独立 Catalog/Worker SQL 查询与 DataNode 停止/重启验证，见 [真实 HDFS 验证](real-hdfs-validation.md)。下文保留各阶段模拟测试及其验证边界；其中“真实集群待验证”描述当时状态。物理多机、HA、TLS/Kerberos 和 HDFS 写入仍未验证或实现。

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

`hdfs_transport` 使用 Python 标准库启动模拟 NameNode 和 DataNode，调用真实 C++ 客户端。覆盖二进制范围读取、重定向、路径与用户编码、状态返回、404/403、短读、超长数据/元信息、跳转环、非 HTTP 跳转和派发前参数拒绝。

此测试是协议契约验证，不是真实 HDFS 集群验证。真实单机服务另由 `scripts/test_real_hdfs.py` 验证；TLS、认证、HA 和多机性能仍未验证。

Task URI、逻辑/物理计划校验和 execute_task 已接入 HDFS；Worker 调用该执行入口时在本进程读取。HdfsFileIO、Catalog URI 校验与 SQL 存储选择已接入。已验证独立 Catalog/Worker/CLI 进程的空表和非空 Iceberg 查询，以及 Worker 短读失败后重跑；Worker RPC 取消已通过停顿读取测试，真实 HDFS 集群尚待验证，HDFS 写入未实现。


## DuckDB 进程内范围适配

`HdfsRangeBridge` 为已注册的精确 HDFS 文件生成临时回环 HTTP URL，供已加载 httpfs 的 DuckDB 使用；桥接对象必须存活至查询结束。只绑定 127.0.0.1 和随机端口，使用随机路由前缀，不作为外部 HTTP 服务。该 URL 是进程内句柄，不能写入表元信息、持久任务身份或跨节点传递。

注册时解析有界 FileStatus JSON，要求 FILE 类型、非负整数长度/修改时间及合法可选 fileId，拒绝重复字段、目录与符号链接。HEAD 返回已注册长度；GET 支持完整读取或单个 closed/open-ended/suffix Range，单次上游取数最多 8 MiB。每次响应前及每块发布前核对长度、修改时间和可选 fileId；上游失败或文件变化时返回错误，已开始的响应关闭为短正文，不能混入错误页面冒充 Parquet 数据。

模拟 WebHDFS 测试现已用真实 DuckDB 生成十万行 Parquet，通过桥接查询过滤结果，与本地生成数据双向 EXCEPT ALL 对照（包含 NULL），并确认上游收到非零 offset 的范围请求。另覆盖无效状态类型/长度/fileId、重复字段、读取中修改时间变化和短读失败。

边界：目前每桥串行服务 HTTP 请求，无共享数据缓存，每次状态校验增加元信息请求；关闭时会主动取消上游请求和本机连接，不仅等待默认超时；这是 libcurl 协作取消，不是所有 DNS/TLS/系统调用的硬实时保证。长度/mtime/fileId 对比用于变化检测，不是内容摘要，也不能替代 HDFS 文件不可变约定或表快照保证。尚未证明真实 HDFS、TLS/认证和并发吞吐；已通过下述模拟 WebHDFS 的独立进程测试，真实集群验证仍待完成。

测试注册分离：hdfs_transport 只需 Python 标准库；配置时存在离线 httpfs 扩展才注册 hdfs_bridge，避免基础构建把可选扩展缺失误判为传输失败。后装扩展需重新配置 CMake。


## 取消与资源释放

WebHdfsReader::request_stop() 可跨线程调用，永久停止该 reader 及其副本共享的请求状态。新的状态/范围请求在派发前抛出 Cancelled；在途请求通过 libcurl progress 回调中断，并在返回后再次检查取消状态。副本共享停止状态，因此不同查询应创建独立 reader，而不是复用已停止的实例。

HdfsRangeBridge::request_stop() 同时停止接收、取消 reader 和内部元信息执行器、关闭当前客户端连接；析构先执行同样操作再回收服务线程。停止后不再接受文件注册。execute_task 将其注册到 DuckDBExecutor 的永久停止回调，Worker 现有 request_stop 路径可同时中断读取；退出任务时同步注销回调后释放 bridge。停止发生在注册前也会立即停止新注册的资源。

测试在模拟服务端留下已进入请求的标记后，才取消停顿中的 GETFILESTATUS 和 DataNode OPEN。另在真实 DuckDB 查询已发起上游范围请求后取消 bridge，验证查询失败、注册拒绝及线程回收均在测试的 3 秒窗口内结束。未通过睡眠猜测请求已启动；该窗口是本地协议故障测试结果，不代表真实 DNS、TLS、认证或跨机网络的统一延迟保证。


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

hdfs_bridge 另覆盖 TaskSpec 编解码、真实 execute_task 读取/结果发布、NULL 与双向 EXCEPT ALL 对照，以及 DataNode 停顿后通过 executor.request_stop 取消任务、拒绝输出发布。这里只证明任务执行入口；独立进程 RPC、重试及真实 HDFS 仍需后续验证。


## FileIO 的身份与读取地址

`FileIO::canonical_uri()` 返回规范化、可持久引用的文件身份；扫描计划去重、Task 输入、GC 可达性集合和复用的 Iceberg manifest 描述使用此身份。`scan_location()` 仅返回当前进程可读取的位置，供 Parquet footer、Schema、Avro 等读取操作使用，不得写入计划或引用索引。本地与 S3 实现目前两者相同；HDFS 适配必须保持 canonical_uri 为 hdfs://，仅在读取时解析为 bridge 地址。

扫描测试使用专门的别名 FileIO，将持久身份映射为 hdfs://test/...、读取位置映射到原始本地文件；验证统计信息仍正确、编译后的输入保持逻辑 URI、历史引用遍历返回同一组持久身份。这是接口边界测试，不是 HDFS 网络测试。扫描器现已显式通过 FileIO 读取 manifest-list/manifest，避免扩展内部递归访问绕过地址映射；HdfsFileIO 和 Catalog URI 现已实现；端到端覆盖已包含空表、非空表和 Worker 短读。


## Iceberg manifest 遍历

扫描器从已固定的 metadata JSON 中选择唯一当前 snapshot，读取其 manifest-list，再通过 FileIO 逐个读取 Avro manifest。规划不再调用 iceberg_metadata 的内部递归读取，也不再需要为它暂存 JSON。仍使用固定 DuckDB 的 Avro 解码和 Parquet footer/Schema 检查；独立对照测试继续使用 Iceberg 扩展。

依据 [Iceberg v2 规范](https://iceberg.apache.org/spec/)，status 0/1 为存活文件，2 为已删除条目；manifest content 和存活 data_file.content 必须为 0。缺失/歧义的当前 snapshot、重复 manifest、重复存活文件、未知 status、delete manifest、存活 delete file 和非 Parquet 输入均失败。最多 10000 个 manifest、100000 条记录（包括已删除条目）和 10000 个存活文件。当前读取路径要求 v2 的 content 字段，不承诺旧 v1 manifest 导入兼容。

读取范围仍是完整 manifest 遍历，没有分区裁剪或统计信息下推；这是访问路径接入，不代表优化或真实 HDFS 已验证。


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

配置前述 HDFS 环境变量后，使用已注册的 Iceberg 表：

```sh
./build/cspark explain --catalog 127.0.0.1:19000 --catalog-table orders \
  --storage hdfs --extensions .deps/duckdb_extensions --sql 'SELECT COUNT(*) AS n FROM orders'
./build/cspark sql runs/hdfs-query --catalog 127.0.0.1:19000 --catalog-table orders \
  --storage hdfs --extensions .deps/duckdb_extensions \
  --sql 'SELECT COUNT(*) AS n FROM orders' --worker 127.0.0.1:19001
```

Catalog 元信息 URI 和引用索引接受规范 hdfs:// URI，保持原始逻辑身份；不将 HTTP endpoint 或凭据写入 Catalog。`catalog-backfill-references` 根据元信息 URI 自动选择 HdfsFileIO，使用当前进程环境访问存储。`--table` 仍用于本地 Parquet 文件，HDFS 表使用 `--catalog-table`。HDFS INSERT 在任何 Catalog/存储访问前明确拒绝，尚未实现写入。

新增测试启动独立 Catalog、Worker 和 CLI 进程，以模拟 WebHDFS 提供无快照的 Iceberg 元信息，验证 EXPLAIN、SQL COUNT=0、引用回填与写入提前拒绝。空表不触发 Worker 的 HDFS 数据读取，不能据此宣称非空表全链路或真实集群已通过。


## 非空表与 Worker 读取故障验证

hdfs_bridge 测试现生成两个带字段 ID 的 Parquet 文件、真实 Avro manifest/list，并将描述符全部指向 hdfs://cluster/...。独立 CLI 经 Catalog revision 2 规划，独立 Worker 执行 SQL，输出与本地 VALUES 基准双向 EXCEPT ALL 比较，覆盖重复行、NULL、负数与两个输入文件。引用回填得到五个 HDFS 对象身份，不包含临时 HTTP 地址。

测试为 Worker 设置独立 simple user.name 标记，模拟 DataNode 记录到两个 Parquet 文件的 OPEN 均来自该 Worker；该标记仅用于测试观测，不构成身份认证。元信息与 footer 规划仍由 CLI 读取，原始数据不由 Coordinator 全量下载转发。

仅对 Worker 的 Parquet OPEN 注入短读时，查询失败且不发布 result.parquet；撤销故障后，使用同一 Worker 发起新查询，结果再次通过对照。此处证明失败隔离与恢复后的重新执行，另见下述 RPC 取消验证；仍未证明 Worker 进程崩溃重启或 HDFS HA。


## 远程取消与重试归属

HDFS 任务及 HdfsFileIO.configure 将 DuckDB `http_retries` 设为 0：这层 HTTP 是本进程桥接服务，取消后桥接连接已经停止，httpfs 再次连接会延迟查询退出。Worker 的任务重试仍由调度器决定；此配置不是禁用分布式任务恢复。该设置属于整个执行器，混合 HDFS/S3 任务中的 HTTP 访问也不使用 httpfs 内部重试；纯 S3 路径不改变。

新增独立进程测试在模拟 DataNode 记录 Worker 已进入停顿 OPEN 后，通过 NetworkClient.cancel 发送 RPC。验证重复取消可接受、3 秒窗口内进入 cancelled 并清除 attempt 目录、释放槽位；迟到的同一 attempt 提交保持 executions=1 且无结果，close_query 后再次提交被拒绝。恢复服务后，同一 Worker 的后续查询仍与基准一致。

首次测试观察到 running 状态和目录/槽位持续保留，关闭桥接层 httpfs 重试后通过。3 秒是该本机故障测试的窗口，不是对真实 DNS、TLS 或 HDFS 的硬实时保证。
