# 单机 Worker：DuckDB 管理与任务执行

职责以[标准架构第 5 节](design/README.md#5-compute-worker-与-duckdb)为准，实例模型见 [E02](work-items/E02-result.md)，本轮生命周期与资源补齐见 [E03](work-items/E03-result.md)。

## 独立启动

Worker 可以独立启动，不需要 Coordinator 或 PG 数据库：

```sh
CSPARK_WORKER_THREADS=4 CSPARK_WORKER_MEMORY_BYTES=512000000 \
  ./build/cspark serve 127.0.0.1 19091 runs/worker-local
./build/cspark worker-stats 127.0.0.1:19091
```

已有旧 Worker 进程需要重启才会采用本轮实例模型。兼容原 Task v1，并支持类型化 Task v2；RPC 封装保持不变，集群任务能力登记为 2。已有 `sql --worker HOST:PORT`、执行计划和恢复入口继续可用；Worker 本身不解析 SQL 文本为分布式计划，不加载 PG 前端。加入常驻集群仍使用 `join-worker`，见[集群入口](cluster.md)。`serve` 包含原表发布回调，`join-worker` 仍为第一阶段读取入口。

SIGINT/SIGTERM 触发停止接收任务、取消在途执行、等待连接退出，然后释放 DuckDB 实例。文件传输和网络读取遵循原超时，S3 发布不确定时仍保留恢复证据；不把退出当作表发布成功或孤儿数据回收。SIGKILL 的进程故障语义保留。

## 模块与调用链

```text
WorkerServer（注册身份、队列、Attempt、输入准备、发布与清理）
  ↔ NetworkServer（公共 RPC 与文件服务）
  → WorkerNode.open_task()（在同一个实例上创建独立连接）
  → WorkerNode.execute(TaskSpec, connection)
  → execute_task（输入视图、局部计算、输出及清单）
  → 关闭连接，保留 Worker 实例
```

`cspark_worker` 位于 `src/worker/`、`include/cspark/worker/`，包含任务服务、执行核心和注册心跳；依赖公共协议、通信、存储和执行器，不依赖 master、catalog 或 frontend。`WorkerNode` 是无网络依赖的执行核心；`WorkerServer` 组合公共 `NetworkServer`，负责两个执行槽位、任务身份、取消路由、结果发布和清理。`NetworkServer` 本身不包含 Task/Attempt 或 DuckDB 状态，也用于 Catalog 和 Coordinator 文件服务。`execute_task` 接口保留给一次性子进程等调用方，声明迁至 `worker/task_execution.hpp`。

执行器分为持有 `duckdb_database` 的 `DuckDBInstance` 和持有独立 `duckdb_connection` 的 `DuckDBExecutor`。Worker 启动监听前创建一个实例；每个任务新建连接，结束后断开，不复用带任务状态的连接。连接持有实例的共享所有权，防止实例先销毁。原独立 `DuckDBExecutor(path[, resources])` 仍可使用，默认 2 线程、256000000 字节；它不影响常驻 Worker 的配置。

## 资源与隔离

Worker 的 `CSPARK_WORKER_THREADS` 默认 4，范围 `1..INT32_MAX`；`CSPARK_WORKER_MEMORY_BYTES` 默认 512000000，范围 `1..INT64_MAX`，均只接受无符号十进制整数，非法值在监听前拒绝。配置是整个 DuckDB 实例的线程/内存预算，两个槽位共享，不再向下均分。一个任务可使用当前可用预算，多个任务在同一实例中竞争；不提供每任务最低资源保证。DuckDB 内存限制不等于整个 Worker 进程的 RSS 硬限制。

可选 `CSPARK_WORKER_MAX_TEMP_BYTES` 范围为 `0..INT64_MAX`，同样只接受无符号十进制字节数；未设置时保留 DuckDB v1.4.3 的默认 spill 限制，0 禁止磁盘 spill。该配置在实例创建时传入 `max_temp_directory_size`，多个任务共享；不包含下载输入、Parquet 输出或表发布恢复文件。`resources.txt` 仅在显式配置时增加 `max_temp_bytes` 行，服务启动后不支持动态调整实例预算。

v1.4.3 实测仅通过 open-time config 设置上限时，设置值虽然可读回，实际排序仍能越过 0 字节上限写盘。因此实例创建后、对任务开放前，通过临时连接执行一次 `SET max_temp_directory_size` 并关闭连接；设置失败则启动失败。这与[该版本的设置实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/settings/custom_settings.cpp)一致：数据库存在时，SET 才调用 buffer manager 的 `SetSwapLimit`。验收包含真实写盘限制，不能只检查 `current_setting`。

输入视图、`computed` 临时表和 profiling 参数按连接隔离；输出与 HDFS bridge 仍按 Attempt 隔离。取消只中断目标连接和它登记的 I/O handler；不对整个数据库发取消。共享 spill 位于 `worker-root/session-<incarnation>/spill`，由实例管理，不能随某个任务目录一起删除。任务连接先退出，再允许清理该 Attempt 的文件；关闭实例回收共享临时文件。

任务连接创建后立即登记到 Worker 的 Attempt，再执行配置检查和任务语句，取消可从第一条语句起定位到连接。永久停止标记跨语句保留，执行适配在清单生成和目录发布前再次检查；最终对外成功状态仍由 WorkerServer 与取消共用同一把状态锁裁定。文件目录改名本身不代表已对 master 宣告成功。执行失败时，在本次调用的语句/结果句柄及自有连接、桥接资源释放后，清理本次创建的 `output.tmp`；已有临时目录、成功输出及共享 spill 不归该清理器删除。取消的整个 Attempt 文件仍由服务在连接退出后清理。

httpfs 扩展和 S3 Secret 在同一实例内串行初始化一次，初始化失败不登记完成，可由后续任务重试。配置来自进程环境，按实例初始化时固定；修改扩展路径或凭据应重启 Worker，不支持每任务切换配置。Secret 不写入计划、任务或诊断日志。

httpfs 扩展参数虽然在 `duckdb_settings()` 中标为 GLOBAL，实测 `SET http_retries=0` 只改变当前连接，其他连接仍为默认 3。HDFS 保留每个任务连接设置重试为 0，以便取消桥接 I/O；不把这个设置缓存为实例级初始化。S3 默认重试和表发布的独立 PUT/回执逻辑保留。

## 错误与执行 API

`DuckDBQueryError` 保留原始 `what()`，记录 prepare、pending、execute 或 fetch 阶段。DuckDB v1.4.3 的 prepare/pending C API 只有诊断文本，因此 `type()` 为空；execute/fetch 使用 `duckdb_result_error_type`，不按文本匹配推断类型。主动取消继续抛 `Cancelled`，上层任务状态和 RPC 格式保持原样。OOM 后可新建连接继续执行已由测试覆盖，不承诺 fatal/internal 错误后的实例自动恢复。

类型化 Task v2 直接构造原生逻辑计划，经 `LogicalPlanStatement → PendingQuery` 执行。多输出根分别执行，批次追加到同一共享实例的另一个任务私有临时表连接；两条连接共享实例预算，取消会同时中断计算连接与已登记的输出连接。此处不提供缓存或共享执行。

SQL 兼容入口内部仍使用 v1.4.3 中已弃用的 `duckdb_pending_prepared_streaming`，以保留分批读取结果的行为。Task/Worker 接口不暴露该 API；迁移时需单独验证大结果内存和计算中断，不能直接换成物化结果接口并视为等价。

## 已验证与边界

测试覆盖共享数据库/独立连接、同名临时对象并发、真实任务输出隔离、取消一个任务而另一个继续、断开连接清除临时对象、OOM 后同实例复用、实际排序 spill 与实例退出清理、真实服务进程的资源设置和忙碌退出。完整回归同时保留网络重试、表读写与恢复检查，具体结果以 E02 验证记录为准。

两个槽位和现有集群准入保留；本轮不增加连接池、动态槽位、每任务内存隔离、优化器、AQE 或独立 Shuffle 服务。没有测量吞吐提升、峰值 RSS 或物理多机容量。

## 每次 Attempt 的只读计时

Worker RPC command 17 使用既有 incarnation + TaskIdentity 围栏，返回 `CSPARK_ATTEMPT_TIMINGS 1 READY STARTED_MS FINISHED_MS TOTAL_NS INPUT_NS COMPUTE_NS PUBLICATION_NS`。READY 为 0 表示尚未完成采集，不能把零值当作实测耗时。总耗时和各阶段使用 Worker 单调时钟，起止时间为 Worker Unix 毫秒；总耗时含未单列的校验等准备开销。节点内执行包括本地结果文件物化；只有独立存储发布才计入 publication。

计时覆盖实际执行的成功/失败 Attempt，不依赖 `CSPARK_PROFILE_TASKS`。master 在已确认的成功、执行失败和输入失败路径读取并保留有界诊断，Worker 失联时不伪造实测值。诊断读取失败不改变调度选择或查询结果。接口不保留任务文件、不改变清理状态，原有执行协议和版本号保持不变。
