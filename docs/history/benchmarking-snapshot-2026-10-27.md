# 可重复的聚合基准（整理前快照）

> 固定基线的历史过程与证据。早期限制、计划与“当前”仅适用于各自基线；现行入口见[文档导航](../../README.md)。

使用与引擎相同的 Python DuckDB 1.4.3，例如已有的 `.deps/iceberg-tools/bin/python`：

```sh
.deps/iceberg-tools/bin/python scripts/benchmark_cluster.py \
  --output runs/aggregate-benchmark --rows-per-file 200000 \
  --files 4 --partitions 4 --local-workers 2 --repeats 3
```

输出目录必须新建。脚本启动独立 Worker，生成含 NULL、重复键的确定性 Parquet 输入，逐轮执行单机 DuckDB 与分布式聚合，并以双向 `EXCEPT ALL` 核对袋语义结果。结束时只停止脚本启动的 Worker，保留输入、日志、查询目录和 `report.json`。

已有外部 Worker 可重复指定 `--worker HOST:PORT`，并提供 Coordinator 可达的 `--advertise-host HOST`。外部 Worker 必须专用于本次测量；脚本不会停止它们。此方式仍由 Coordinator 传送本地源文件，不测 S3/HDFS 直接读取。端点数量不能证明跨物理主机部署；报告标为 `external_unverified`，需要另附实际机器清单和环境证据。

报告记录逐轮耗时、中位数、输入/输出字节及各 Worker 的发送文件数、发送字节、执行次数差值。`cspark worker-stats HOST:PORT` 可单独读取这些计数，附带 incarnation；脚本拒绝跨 Worker 重启或出现额外任务执行的轮次。

耗时口径不同：单机计时包括读取、聚合及 Parquet 输出；分布式端到端计时还包括 CLI 启动、规划、源摘要检查、网络、调度和清理。Worker 发送字节包含 Shuffle、Coordinator 镜像及最终取回，不能直接称为 Shuffle 字节；它不包含 Coordinator 源上传、对象存储流量和协议开销。脚本不清理 OS 缓存，固定先跑单机再跑分布式，结果只能作为暖缓存开发基线。

已采集 Worker/Coordinator CPU、算子计时、输入与 Exchange 拉取、存储请求及提交计时，口径见下文；尚未测量互斥的纯计算/纯存储成本和进程峰值内存。本基准不证明物理多机性能、线性扩展或生产容量。

## Worker 阶段计时

`worker-stats` 通过独立、带版本的计时 RPC 返回当前 incarnation 的累计完成尝试数和纳秒数；旧三字段 stats RPC 保持不变。异常退出和取消也累计，正在运行的尝试直到退出执行函数后才计入。进程被杀会丢失尚未完成的计时，重启清零。

- `input_fetch_ns`：TCP 输入拉取、fallback 与下载落盘，包含循环检查；对象 URI 的实际扫描不在此项。
- `task_execute_ns`：`execute_task` 调用，包括 DuckDB 的读取、计算、校验及输出文件写入，不是纯 CPU/计算时间。
- `publication_ns`：Worker 恢复副本保存与远端发布/回执确认，不包含表快照提交。
- `total_ns`：Worker 执行函数的完整时间，含上述阶段与初始化等剩余开销，不含排队及执行后的清理。

这些值是完成尝试的墙钟时间之和；不同 Worker/槽位并发时不能直接相加解释查询延迟。报告保存计数前后原始快照，检查完成尝试数与预期一致。读取分开的 stats/timings RPC 不是跨 RPC 原子快照，可靠差值要求 Worker 独占且测量边界无活动任务。S3/HDFS 扫描与本地计算仍需更细的执行器遥测才能拆分。

## 原始数据分发与 Exchange 输入

新任务协议由计划边显式标记输入来源。`source_fetch_ns` / `source_bytes` 表示
Coordinator 本地原始数据到 Worker 的拉取；`exchange_fetch_ns` / `exchange_bytes`
表示上游结果到消费者的拉取，包含 Broadcast 和其他生产者依赖。聚合基准中后者对应
Shuffle 输入。旧任务保留 `unknown_*`，不根据文件名猜测。

时间含重试/fallback 和失败拉取的工作；字节只计完整成功的逻辑输入，不计失败连接的
部分字节、协议头或 Coordinator 镜像下载，不能解释为物理链路总流量。受控基准要求
source 字节等于生成输入总大小、Exchange 字节为正且无 unknown 分类。

并发预取后，按来源分类的时间是各文件传输耗时之和，可大于 `input_fetch_ns` 的批次墙钟时间；接入端点双重准入后也包含等待 Worker 总量/端点许可的时间，不能当作纯网络耗时；早期版本不包含这段等待，跨版本比较须分开。`total_ns` 还包含暂存容量准入等待及本次私有输入清理，容量等待不计入传输阶段。URI 扫描、DuckDB spill 和输出文件不计入下载暂存字节预算。

广播共享后，`exchange_bytes` 继续按完整成功的逻辑消费累计，包含缓存命中；不能用它推断复用后的物理流量。`exchange_fetch_ns` 对广播还包含共享条目等待和入库校验，`input_fetch_ns` 包含广播准备与普通批次的墙钟。实际文件发送次数/字节可观察通用 transport stats；当前未运行缓存性能基准，也未测量吞吐、磁盘峰值或延迟收益。

### Coordinator elapsed phases

A successful `NetworkCoordinator::execute` writes best-effort diagnostic
`coordinator-timings.json` (version 2) after cleanup. `setup_ns` covers plan
validation, input preflight, checkpoint persistence and source registration;
`stages_ns` covers stage construction, scheduling, Worker waits, selection and
lineage repair; `final_fetch_ns` covers final mirrors and any necessary recompute;
`finish_ns` covers final DuckDB projection/materialization and durable result
publication, or table handoff publication; `cleanup_ns` covers Worker cleanup.
`total_ns` covers the execute call through cleanup, excluding report writing.
These non-overlapping elapsed phases are not CPU measurements. Constructor,
SQL planning, CLI startup and later Catalog commit are outside this interval.

The report describes the latest successful invocation, including a successful
resume, not cumulative recovery time. Failure or SIGKILL may leave no report or
an older report; it is diagnostic only and never authorizes recovery or commit.
Writing diagnostics cannot fail an already published query. The benchmark uses
fresh job directories, requires valid nonnegative phase values and checks their
sum against total time; each round retains the complete Coordinator report.

### Table commit timing

Append/overwrite write directories contain best-effort `commit-timings.json`
(version 1) after a successful Catalog commit response. `prepare_ns` starts at
`write_table` entry and includes validation, generation/publication, reference
sealing and recovery checks as applicable. `commit_rpc_ns` measures the client
commit call, including transport and server work; it is not server CPU time.
`total_ns` is their sum, excluding diagnostics and later Worker-copy release.
Distributed task execution before entering `write_table` is outside this scope.
`revision` identifies the returned revision and `replay` distinguishes a known
committed request from a prepared commit. A replay overwrites the prior report;
these are invocation timings, not cumulative transaction recovery cost. Failed
or uncertain calls do not write a report and may leave an older one. Diagnostics
never establish transaction state or authorize retry/cleanup.

### HDFS transport counters

`WebHdfsReader::stats()` and `HdfsRangeBridge::stats()` expose shared atomic
counters across reader copies: status/range request counts and elapsed nanoseconds,
failed requests, and successful complete range bytes. Successful task execution
prints these fields with its task identity in the Worker log. Times include curl
transport, redirects, validation and failure/cancellation unwind, excluding URL
validation before dispatch. Byte totals count repeated successful reads again;
partial failed reads, metadata bodies and protocol overhead are excluded.
Concurrent snapshots are approximate; use quiescent readers for exact assertions.
These transport times overlap DuckDB task execution and must not be added to it.
They do not isolate decoding/compute or measure S3 httpfs traffic. Failed tasks
can be inspected through the reader API, but do not emit the success-task log.

### DuckDB storage-profile probe

Run `.deps/iceberg-tools/bin/python scripts/probe_storage_profile.py --output runs/storage-profile-new`
with a fresh directory. The script requires pinned DuckDB 1.4.3, boto3, Moto and
the existing signed httpfs extension. It generates 50,000 nullable input rows,
compares local Parquet and loopback S3 aggregation exactly, and retains raw
`local.json`, `s3.json` and a summary `report.json`. It checks scan cardinalities
as well as result equality. This is a Python API capability probe, not native
Worker integration or a performance benchmark.

The initial probe (`runs/storage-profile-probe/report.json`) returned 1,000 equal
result rows. For a 210,290-byte file, DuckDB reported `total_bytes_read` of 768
(local) and 193,902 (S3). Thus this metric must retain its DuckDB meaning and
cannot stand in for file size or physical transfer bytes. The profiled statement
starts after view binding; earlier metadata reads are outside its scope. Scan
operator timing includes execution/decoding and does not isolate network time.
`cpu_time` is an operator profiling aggregate, not an OS CPU sample. Peak buffer
memory is DuckDB-managed memory, not whole-process peak RSS. Native integration
must preserve these boundaries and opt-in profiling overhead explicitly.

### Native task profiling (opt-in)

Set `CSPARK_PROFILE_TASKS=1` in each Worker/process environment before startup.
Tasks enable DuckDB JSON profiling only around `CREATE TEMP TABLE computed AS ...`
and disable it before output validation/COPY. `compute-profile.json` is placed
in the attempt's output directory alongside its manifest after successful
publication. It is diagnostic and is not an output partition or recovery receipt.
Normal task cleanup removes it; automatic Coordinator collection is not yet
implemented. Failed attempts may retain a partial/missing profile in staging.

Profiling changes execution overhead. The setting is process-local, defaults off,
and is not negotiated or persisted in the task protocol. Profiles may contain SQL
and source paths; handle them like other query artifacts. Earlier binding and
nullability checks, final COPY and table commit are outside the profiled statement.
The profiler metric caveats from the storage probe apply unchanged.

### Coordinator profile collection

With `CSPARK_PROFILE_TASKS=1` on both Coordinator and Workers, newly selected
successful attempts are fetched into `JOB/profiles/stage-N-task-N-attempt-N.json`
before cleanup. These copies survive Worker/query intermediate-file cleanup.
They remain raw diagnostics and do not become selection/recovery evidence.
Restored selected attempts preserve existing Coordinator profiles and try to
collect missing ones from the original Worker incarnation. Unavailable old
incarnations or absent profiles can still leave gaps. Collection consumes
RPC and Coordinator stage time, so compare profiled runs separately. The aggregate
benchmark checks that every expected attempt profile remains after cleanup when
this environment flag is set and lists their paths in its report.

### Operator summaries

`python3 scripts/summarize_profiles.py JOB --output NEW_FILE.json` summarizes
profiles for non-invalidated `.selected` attempt filenames. It rejects multiple
active selections for one logical task and reports missing profiles explicitly.
This is diagnostic filtering, not checkpoint validation or proof of query success.
Run it after the query stops changing its records. Outputs are created exclusively.

The tool groups noncumulative `operator_timing` by DuckDB `operator_type`, retaining
scanned rows and node counts. It does not sum nested `cpu_time` values. Latency and
byte aggregates retain their profiling meanings; per-attempt peak buffer memory
is reported as a maximum, never summed or labeled cluster/process peak memory.
`coverage_complete` means all selected filenames have profiles, not all failed or
invalidated work was measured. The benchmark embeds this summary in each profiled
round. Run `python3 scripts/test_profile_summary.py` for its focused checks.

### Worker OS CPU counters

Timings v3 / `worker-stats` expose `process_user_ns`, `process_system_ns` and
`process_cpu_available`. Values come from POSIX `getrusage(RUSAGE_SELF)` for the
entire Worker process (all threads, no child processes). The timeval microsecond
resolution is converted to nanosecond units; this does not add precision. Counts
include network handling, DuckDB, publication and cleanup, including failed work.
They are neither per-query nor compute-only CPU and need not match attempt wall
times or DuckDB profiling `cpu_time`.

The benchmark requires available counters, unchanged Worker incarnation and
exclusive Workers, then subtracts before/after samples. Sampling and diagnostic
RPCs add small CPU costs. Older timings v1/v2 remain readable with availability
false; zero placeholder fields must not be interpreted as measured zero CPU.

### Coordinator OS CPU interval

Coordinator timing report v2 adds `process_cpu_available`, `process_user_ns` and
`process_system_ns`: POSIX process CPU differences sampled at execute entry and
after cleanup. The interval includes all threads in that process (including the
file depot and final DuckDB materialization), excluding child processes and report
writing. Constructor, prior SQL planning and later table commit remain outside.
When embedded alongside other work, CPU attribution is shared; the benchmark uses
one fresh Coordinator CLI process per query. Availability false is not measured
zero. CPU counters may exceed elapsed time with parallel threads; do not subtract
them from wall time to infer I/O or scheduling waits.

### Partitioned Join baseline

Use `--workload join --right-rows 1000` with the same Worker, input-file,
partition and repeat options. `--files` and `--rows-per-file` describe the left
side; the right side is one generated Parquet file. Right keys include duplicates,
NULL and keys absent on the left; both sides include NULL amounts. `--right-rows 0`
checks an empty right table. Results are compared as multisets with single-node
DuckDB, preserving duplicate multiplicity and NULL semantics. Reports include
result row counts, both sides' source bytes and expected source-plus-join attempts.

This exercises `run-join` and its two-sided partitioned plan, not Broadcast or
Auto selection. The fixture deliberately bounds the default right side to avoid
an accidental quadratic output explosion. Larger `--right-rows` can still grow
output substantially. Example:

```sh
CSPARK_PROFILE_TASKS=1 .deps/iceberg-tools/bin/python scripts/benchmark_cluster.py \
  --workload join --right-rows 1000 --rows-per-file 50000 --files 3 \
  --partitions 4 --repeats 3 --output runs/join-profile-new
```

### Join strategy comparison

`--workload join --join-strategy shuffle|broadcast-right|auto` runs the same fixture
through the SQL frontend. The default `legacy` retains the original `run-join`
path; do not mix that path with SQL strategies when attributing differences to
strategy alone. Every round retains `plan.txt` and records `actual_join_strategy`.
Task count is checked against the actual rule: Broadcast runs only left-file
partitions that have input, while Shuffle runs all requested partitions. Auto is
reported from the executed plan, not assumed from the request.

Compare separate fresh output directories with identical fixture options and
profiling settings. Right-side Broadcast bytes are counted once per consuming
task; no Worker Broadcast cache is implied. The initial SQL comparison used
three rounds each, 150,000 left rows, 1,000 right rows and four partitions. Input
SHA-256 values matched across strategies, and both returned 138,417 rows. Measured
Exchange logical bytes were 97,044 (Broadcast) versus 205,842 (SQL Shuffle).
Loopback latency medians were 295.33 and 301.06 ms respectively; three sequential
rounds do not establish a statistically reliable speed advantage. Auto selected
Broadcast on this fixture; its separately profiled run is not a latency comparison.

For branch checks, add `--expect-join-strategy shuffle|broadcast-right`; mismatch
fails the run instead of merely appearing in the report. Reports also retain the
planner's `strategy_reason`. A row-boundary check uses `--join-strategy auto`,
`--files 2 --rows-per-file 1000 --partitions 3`, and right rows 100000 versus
100001. The current planner's inclusive 100000-row threshold selected Broadcast
then Shuffle. Both right files happened to be 151529 stored bytes, isolating the
row condition from the 8 MiB stored-byte condition in this fixture. This checks
branch correctness, not that the threshold is a performance optimum. Byte and
fanout thresholds need separate fixtures.

Planner-level byte/fanout tests live in `tests/frontend/frontend_test.cpp`. They cover the
inclusive 8 MiB right-table limit, the 64 MiB estimated total-transfer limit,
9 source files constrained to 8 actual probe partitions, the integer-divided
9-probe boundary (7,456,540 bytes accepted, 7,456,541 rejected), and UINT64_MAX
stored-byte statistics falling back safely. These use controlled statistics and
prove plan decisions, not actual transferred byte budgets or memory safety for
arbitrary compressed data. Run `ctest --test-dir build -R '^frontend$' --output-on-failure`.

### Native Iceberg/S3 scan baseline

Run `.deps/iceberg-tools/bin/python scripts/benchmark_s3_scan.py --output runs/s3-scan-new`.
It creates genuine Iceberg v2 metadata and Parquet through PyIceberg on loopback
Moto, seeds a fresh native Catalog through its service protocol, and starts two
native Worker processes. Defaults are three 50,000-row appends and three rounds;
`--files`, `--rows-per-file` and `--repeats` adjust them. Existing dependencies
include boto3, PyArrow, PyIceberg, Moto and pinned DuckDB/httpfs/avro/iceberg.

Every round compares distributed aggregate results as a multiset with local
DuckDB; verifies the exact Iceberg snapshot ID/metadata URI in the plan; requires
TCP source and unknown input bytes to remain zero; and checks executions,
completed attempts, positive Exchange bytes and complete selected profile coverage.
Reports retain binary SHA-256, Worker before/after counters, Coordinator timings
and operator summaries. Raw profiles and plans remain in each query directory.
The script stops only its own spawned processes and retains the fixture/report.

The local baseline reads equivalent local Parquet and is not an S3 latency
baseline. Distributed time includes Catalog and Iceberg planning, native execution,
profiling and cleanup. All services share one host; Moto does not establish real
S3 or multi-host behavior. Physical S3 traffic is not measured by the zero TCP
source counter. The initial finalized run (`runs/s3-scan-benchmark-v1/report.json`)
passed three 150,000-row rounds with seven attempts each, zero TCP source bytes,
30,499 Exchange logical bytes, and 468.57 ms median distributed wall time.

### S3 mock service observation

The S3 scan benchmark wraps Moto's WSGI app with `http_observer.py`. Per round,
`http_before`, `http_after` and `http_delta` retain quiescent counters grouped by
HTTP method and `.parquet` versus metadata/control paths. Counts include both
Coordinator and Worker clients. `body_bytes` counts bytes yielded by the response
iterable, including partial/error bodies; it does not prove socket delivery or
include HTTP/TLS/TCP headers. `elapsed_ns` spans application response iteration
and cleanup, including backpressure between yields, and sums concurrent requests.
It is neither client request latency nor storage-only device service time.
This observer is for Moto's iterable response path; legacy WSGI `write()` output
is not instrumented. Active requests make snapshots fail rather than silently
truncate a measurement interval. Focused checks cover complete/partial responses,
error statuses and exceptions: `python3 scripts/test_http_observer.py`.

The three-round observation (`runs/s3-scan-http-observation/report.json`) passed
result and snapshot checks. Each round had 9 Parquet GETs yielding 108,599 bytes,
18 Parquet HEADs, 5 metadata/control GETs yielding 17,854 bytes and 5 such HEADs;
all response groups had zero failures. These measurements supplement native
counters, not replace real S3/network measurements.

### S3 client-role attribution

The loopback fixture uses distinct dummy SigV4 access IDs for Coordinator and each
Worker. The observer maps only those configured IDs to bounded role labels;
unrecognized/missing identities become `unknown`. No Authorization headers, IDs
or signatures are stored in counters. This is test attribution, not authentication
or a production identity mechanism. Fixture traffic is excluded by the per-query
interval; unknown or fixture requests in that interval fail the benchmark.

Three rounds in `runs/s3-scan-http-roles/report.json` passed exact result/snapshot
checks. Each round attributed 3 Parquet GETs / 49,152 response-body bytes to the
Coordinator, and 6 GETs / 59,447 bytes to Workers collectively. Coordinator also
made all five metadata/control GETs. `src/table/scan.cpp` performs Parquet statistics,
schema and field-ID validation during planning, explaining why Coordinator data-
file requests exist despite zero TCP source distribution. These observations do
not imply the Coordinator scans all rows or forwards S3 data to Workers.

## macOS Coordinator 与混合系统 Worker 验证

2026-10-22 完成一组混合系统运行：macOS ARM64 Coordinator + 一个 macOS Worker + 一个 Ubuntu 24.04 ARM64 Worker。Linux Worker 位于同一物理机器的独立 Colima VM，工作目录在 VM 用户磁盘；源数据仍是本地 Parquet 分发，不测试 S3/HDFS。

双向 `worker-stats` 已验证可达性。macOS Worker 与 Coordinator 使用宿主机可达地址，Linux Worker 使用 Colima 同端口回环转发；这个地址布局仅适用于本次 VM 环境。物理多机必须配置所有参与者互相可达的真实地址，不能照搬 `127.0.0.1`。

在两端 Worker 都设置 `CSPARK_PROFILE_TASKS=1` 后，使用已有基准入口：

```sh
CSPARK_PROFILE_TASKS=1 .deps/iceberg-tools/bin/python scripts/benchmark_cluster.py \
  --output runs/cross-system-new \
  --worker MAC_WORKER_HOST:PORT --worker LINUX_WORKER_HOST:PORT \
  --advertise-host COORDINATOR_REACHABLE_HOST \
  --files 3 --rows-per-file 50000 --partitions 4 --repeats 3
```

Join 分别追加 `--workload join --join-strategy shuffle --expect-join-strategy shuffle` 或 `--workload join --join-strategy broadcast-right --expect-join-strategy broadcast-right`，每次使用新目录。外部 Worker 必须独占本轮测量，退出后由启动者停止。

| 工作负载 | 轮数 | 每轮结果行数 | 每轮完整 profile 数 | 端到端中位数 |
| --- | --- | --- | --- | --- |
| 聚合 | 3 | 1,001 | 7 | 222.21 ms |
| SQL Shuffle Join | 3 | 138,417 | 8 | 340.67 ms |
| SQL Broadcast Join | 3 | 138,417 | 7 | 340.58 ms |

九轮均与单机 DuckDB 双向 `EXCEPT ALL` 相等。每轮两个 Worker 的任务数、source_bytes 和 exchange_bytes 都大于零，排除了只在一个系统执行的情况；聚合每轮任务分配为 macOS 4、Linux 3，Shuffle Join 为 5/3，Broadcast 为 5/2。RPC、源数据分发、依赖结果交换、结果取回和性能记录在这套地址布局中通过。

证据保留于 `runs/cross-os-validation/`：各负载的原始报告、任务计划、选择记录、profiles 和结果；`topology.json` 补充真实部署布局、系统和二进制摘要。通用基准报告的 `external_unverified` 标签保持不变，不通过手工改标签伪造物理多机证据。仓库目录在 VM 可读挂载，但 Worker 的源输入仍由 TCP 拉取，计数字节和原始文件总大小一致。

这是单物理机、跨操作系统/虚拟机的正确性与开发基线。没有清缓存，固定先运行单机基准；不足以判定两种 Join 策略的性能优劣。本次未注入混合系统故障，亦未证明物理多机性能或容量。

## 跨系统 Coordinator 与 Worker 崩溃恢复

2026-10-22 使用 macOS Coordinator、Linux VM Worker 和恢复时新启动的 macOS Worker完成一次真实进程中断验证。驱动为 `scripts/test_remote_recovery.py`，复用 `network_test --resume-fixture` 的受控聚合计划；测试专用大范围计算用于留出观测窗口，未给生产 Worker 加睡眠或故障开关。

```sh
.deps/iceberg-tools/bin/python scripts/test_remote_recovery.py \
  --worker EXCLUSIVE_WORKER_HOST:PORT \
  --advertise-host COORDINATOR_REACHABLE_HOST \
  --output runs/remote-recovery-new --wait-for-worker-loss
```

驱动从 RPC 确认消费者 `running`，且生产者已有持久选择记录后，SIGKILL 自己启动的 Coordinator。带 `--wait-for-worker-loss` 时打印 `READY_FOR_WORKER_STOP` 并等待最多 60 秒：操作者此时仅停止自己管理的专属外部 Worker。脚本不会自行杀远端进程；端口不可达本身不证明进程死亡，必须单独保留停止证据。不带该选项时只验证 Coordinator 崩溃恢复。

本次操作在再次查询到消费者 `running` 后，核对 Linux `/proc/PID/cmdline` 中的精确二进制和专属工作目录，再向该 PID 发送 SIGKILL。报告保存在 `runs/cross-os-recovery/report.json`，停止证据为同目录 `worker-kill.json`，任务请求、选择记录、输入与输出均保留。

已验证：

- 原 Coordinator 的退出状态为 SIGKILL；故障点尚无最终结果。
- query ID 保持一致；生产者 `stage-0-task-0-attempt-0.selected` 字节不变，未失效，也未创建生产者 attempt 1。
- Linux 上两个尚未选择的消费者 attempt 0 不进入最终结果，macOS 恢复选择两个消费者 attempt 1。
- 恢复 Worker 只执行两个消费者任务，source_bytes=0，Exchange 输入为 845 字节；此处复用的是 Coordinator 本地镜像，不是从已死亡 Worker 取回文件。
- 与单机 DuckDB 双向 `EXCEPT ALL` 一致，数据包括重复值、NULL、负数、BIGINT 最小值及超过浮点精确整数范围的金额。

相关网络回归 `network_cluster` 同时通过，日志为 `runs/cross-os-recovery-regression.log`。本次只证明该受控崩溃点及本地镜像恢复路径；不证明镜像同时丢失、机器掉电、真实多物理机或所有故障排列。

### 原 Worker 与生产者镜像均不可用

在远端恢复驱动的上述命令后追加 `--lose-producer-mirror`，必须同时指定 `--wait-for-worker-loss`。驱动在故障点移走本次查询的生产者镜像到输出根目录 `lost-producer-mirror`，保存文件摘要供复核，不修改生产目录或其他查询。

此模式要求旧 producer attempt 0 被失效，producer attempt 1 被重新选择，恢复 Worker 恰好执行一个生产者和两个消费者，重新拉取的 source_bytes 等于原始输入大小。最终数据仍与 DuckDB 双向 `EXCEPT ALL` 对照。报告同时保存历史选择文件和排除 invalidated 后的活动选择集合，不能把历史 `.selected` 文件误当成最终获选结果。

该模式已于 2026-10-22 在 macOS/Linux VM 布局实测通过，证据位于 `runs/cross-os-lost-mirror/`。故障期间的 Linux Worker PID/命令核对及 SIGKILL 记录为 `worker-kill.json`；移走的镜像文件及摘要保留。恢复 Worker 完成 3 个任务、重新读取 399 字节源文件，活动选择集合仅包含 producer attempt 1 和两个 consumer attempt 1。旧 producer attempt 0 选择文件留作历史，但已有 invalidated 标记，不参与结果。生产代码未修改，故障仅注入到新建测试查询。

正常 PG 游标现改为远端清单后逐分区下载。Coordinator 的 final_fetch_ns/finish_ns 不再覆盖游标消费期文件传输，不能与旧全量结果下载版本直接比较；本地结果暂存额度随副本删除归还，Worker 结果保留有独立额度及 TTL。当前未运行这一路径的基准，也无网络字节、峰值磁盘或延迟收益证据。


### Query control phase wall intervals

`coordinator-timings.json` retains version 2 and its existing fields. The optional
`control` object (version 1) measures only the main Stage execution window using
a query-local monotonic clock. It is advisory and never authorizes task dispatch,
output selection or recovery. It does not alter optimization choices or retries.

`phases` reports calls and cumulative wall nanoseconds for AQE eligibility/decision
(`aqe_decision`), proof collection/decision validation/encoding/immutable publication
(`aqe_record`), and activation (`aqe_activate`); task request construction/admission,
preparation/checkpoint/capability checks, and submit RPC; status RPC, result validation
(including output hashes), durable selection/resource release, and DAG completion
application (including output statistics). Async timers start when the pool closure
executes, excluding queue residence. Scope exit records exceptions as well as success.
The phase call count is a count of measured operations, not a task count.

`result_collect`, `result_commit` and `result_lifecycle` refine the successful
`result_apply` path. They are nested completion phases, so do not add them to
their parent; the coverage masks continue to count their union once. Coordinator
timing v2 also has optional `statistics_ns` for best-effort statistics export
after query publication. It is inside `total_ns`, outside the Stage window, and
includes construction/validation, encoding, write/rename and failure cleanup.
Older reports without it do not measure that boundary. The
[five-query statistics optimization](../work-items/framework-statistics-optimization.md)
documents the retained checks and local comparison.

Runtime `result_commit` no longer revalidates the complete query plan. Its
MaterializationState owns a definition established at construction/revision;
completion checks and aggregates only this Stage's selected output metadata.
Admission cost remains inside the measured Stage window. Writer-backed AQE
updates reuse the existing independent decoded revision; standalone updates
retain the existing codec round trip. See the
[five-query completion comparison](../work-items/framework-materialization-commit.md).

Concurrent cumulative times are not an additive wall-time partition. `coverage_ns`
is an eight-element nonoverlapping partition of `window_ns`: index bits 1, 2 and 4
mean AQE, preparation/dispatch and completion respectively. Index 0 is time outside
these measured operations (including Worker execution, pool/poll/lock waits and
uninstrumented bookkeeping); indices 3/5/6/7 explicitly retain overlapping groups.
Intervals are clipped to the Stage window; summing all eight entries equals that
window. CPU usage and Worker timings remain separate, overlapping views.

A query retains at most 100000 intervals; `dropped_spans` makes truncation visible.
Missing diagnostics or a nonzero drop count cannot establish complete coverage.
Reporting happens after scheduler work drains, inside existing best-effort timing
publication. No Task/ExecutionPlan wire or saved recovery format changes.

### AQE activation trace and metrics

Set `CSPARK_AQE_TELEMETRY=1` in the master process environment before creating a
query. Default is disabled. Each query directory receives `aqe-trace.json`
(Chrome/Perfetto complete events, microsecond display timestamps plus exact
nanosecond args) and `aqe-metrics.prom` (Prometheus text histograms in seconds,
call/error counters and dropped-span count). The query directory supplies query
identity; stage and activation revision are trace arguments only, never metric
labels. Revision numbers count activation entries after durable append, not
successful installations; an error root indicates installation did not complete.
All spans use one query-local monotonic clock; this is not a distributed clock
or cross-process tracing protocol. Parent IDs express nesting, so inclusive
phase sums must not be added. Subtract direct-child interval unions for exclusive
time. A failed child can be handled while its parent succeeds.

The 13 fixed phase names bound metric cardinality. Trace storage is capped at
10,000 spans per query; metrics continue counting after the cap or allocation
failure, with explicit dropped count. Disabled collection stores no spans.
Collection is serialized by the existing query scheduler state lock; exporters
run after activation unwinds, on both success and query error. No SQL text,
result data or file paths are recorded in trace arguments. Export is best effort
and does not authorize execution/recovery or affect query outcomes. Files are
local, end-of-query snapshots; this slice does not provide an HTTP scrape
endpoint, OTLP transport, sampling policy, lock-wait measurement or PG/Worker
trace propagation. Abrupt process death can lose unexported telemetry; recovery
continues to use authoritative checkpoints exclusively.

For resident PG, QueryService result release deletes its query directory. Set
`CSPARK_AQE_TELEMETRY_DIR` to an explicit local diagnostic root to export under
`ROOT/QUERY_ID/` before release; configure retention/permissions for that root
outside the query service. Unset means the ordinary query directory and its
ordinary lifetime. The exporter creates no recovery claims. A missing/unwritable
sink logs an export failure and leaves the query outcome unchanged. The explicit
sink is opt-in and has no automatic disk-retention service in this slice.

Activation comparison update: `contract_compare` replaces the former
`contract_encode_compare` phase name; both measure the task-change contract
comparison, but only the older implementation serializes plans in that phase.
`materialization_validate` includes full graph validation and either an exact
comparison with the writer's independently decoded codec-validated committed
revision, or the original codec gate for callers without that evidence. Compare
both phases and total activation time to avoid mistaking moved work for savings.

### AQE decision-record timing

The same optional telemetry now includes `record` (Coordinator proof preparation,
writer setup and append) plus `record_append` and its child phases. It retains
activation metric names and adds 17 fixed names, making 30 bounded phase labels.
`record_candidate` includes candidate recomputation and its initial metadata
checks; `record_plan_encode` is the existing full encode + decode/validation,
`record_candidate_check` compares candidate fields and secondary binding;
`record_snapshot_decode` is the additional independent-state decode.
`record_base_digest` and `record_previous_digest` hash persisted files;
`record_payload_digest` hashes the complete new record. `record_payload_encode`
constructs/quotes the payload, and `record_revision_encode` wraps later revisions
and hashes the previous effective plan bytes. These encoding/hashing phases are
memory work, not disk publication. `record_write` includes path checks, revision
directory creation/sync when first required, and buffered temporary-file write/
close. `record_publish` includes the existing durable immutable publication and
temporary cleanup; it is not pure fsync latency. `record_install` swaps committed
writer state; `record_writer_init` times the optional constructor (later calls
only test presence). Never add parent `record`/`record_append` to their children.

Record context uses the proposed next activation ordinal before durable append.
A rejected/budget-skipped record can therefore have no matching activation and
can reuse that ordinal on a later attempt. Root span IDs distinguish attempts;
an error=false record is not proof of durable publication or activation: inspect
publish/install spans and authoritative checkpoints. Ordering, budgets, checks,
serialization, durable publication and full replay are unchanged.

Snapshot reuse update: the record writer retains the independent decoded plan
returned by the encoder's mandatory round-trip validation. No second decode is
performed after payload construction. `record_snapshot_decode` remains a stable
metric name with zero calls on this path; `record_plan_encode` still includes
the complete decode/validation and now retains its result. Compare their combined
cost and total record time before/after; zero duplicate-decode time does not mean
validation was skipped. The first writer construction is unchanged.

### AQE enable/disable comparison

`scripts/tpcds_baseline.py --aqe on|off --telemetry` can run the original
99-query suite with request-only latency and retained AQE diagnostics. Use the
same dataset, binary, module and timeout for both runs, with output directories
named `aqe-on` and `aqe-off` under a new diagnostic root. Then run
`python3 scripts/summarize_tpcds_aqe.py ROOT` to generate `comparison.json` and
`comparison.csv`. The original `seconds` field still includes oracle/precheck/
comparison work; compare `request_seconds` for SQL latency. Coordinator timings
and existing task/event logs are retained best effort during result release;
inspect capture coverage and trace drops/checks. Both policies retain telemetry overhead. One
on-then-off pair is a diagnostic, not a stable performance benchmark.
See the [99-query observation](../work-items/tpcds99-aqe-timing.md) for one recorded run.

The runner also saves each query's isolated Worker counters before/after the SQL
request, plus compile-diagnostic `qNN-bound.plan` files. The explicit telemetry
sink receives Gateway refresh/submit/query-wait/open/fetch/cleanup timings and
successful read-query service planning/Coordinator-initialization timings. These
are nested views, not an additive SQL partition. Run
`python3 scripts/summarize_query_cycles.py RUN` for task coverage/counter checks,
Worker work totals and single-host millisecond attempt-interval unions. Missing
or failed-query diagnostics do not establish complete coverage; request minus
Gateway duration is not pure PG planning. Result data is not included in these
timing files; existing event logs/BoundPlans have their ordinary diagnostic scope.

With this explicit sink, successful business SELECT Portal starts also record
`CSPARK_PORTAL_PREPARE ns=N` in the PG log. The single-client runner captures
exactly one new record per SQL as `portal_prepare_ns`; its capture count makes
missing/ambiguous records visible. It includes adaptation and result descriptor
preparation, not PG's earlier analysis/planning. It is nested within request
latency and the request-minus-Gateway view, not an additional additive phase.
Older reports lack this measurement. See the
[five-query Portal preparation comparison](../work-items/framework-portal-prepare.md).

Graph-source validation checks source descriptors directly through the same
name/Schema/snapshot contract used by legacy bindings; it does not manufacture
an identity Scan/Project plan solely to validate that metadata. The
[five-query source-validation comparison](../work-items/framework-source-validation.md)
records the reused identical-binary baseline, profiling limits and phase results.

Control timing JSON further decomposes `task_prepare` into `task_reserve`,
`task_worker_check`, `task_prepare_callback` and `task_request_save`, and
`result_select` into `result_checkpoint` and `result_publish`. These are nested
intervals: do not add them to their parent totals. Reservation/request/selection
measurements include checkpoint I/O and validation, not fsync time alone.
The preparation and completion coverage groups remain unchanged; overlapping
subphases do not double-count the window. See the
[attempt processing comparison](../work-items/framework-attempt-overhead.md), including
its isolated codec replay and end-to-end measurement limits.

With the diagnostic sink enabled, successful SELECT frontend paths also emit
`CSPARK_FRONTEND_PHASE phase=NAME ns=N`: `query_convert` covers permission setup,
query conversion and type inference; `preplan_prepare` covers admitted-source and
output/order preparation before PG planning; `pg_planner` measures the planner
hook/standard planner call; `postplan_bindings` covers source binding collection.
The isolated runner captures new records after its compile precheck and retains
per-phase call counts and summed nanoseconds in `frontend_phases`; the cycle JSON
preserves these fields. These intervals belong to request latency, do not cover
all PG work, and must not be added to enclosing timings. Failed/INSERT paths can
have incomplete records. The markers carry no SQL or query data and are disabled
without `CSPARK_AQE_TELEMETRY_DIR`. See the
[legacy source-binding comparison](../work-items/framework-legacy-binding.md).

`CSPARK_PG_RPC_TIMEOUT_MS` optionally selects the frontend's per-RPC timeout
(1..3600000ms, default unchanged at 500ms). The runner exposes the same explicit
budget as `--frontend-rpc-timeout-ms`. Keep it identical across comparisons;
increasing the budget is not a performance improvement. See the
[first framework optimization](../work-items/framework-cycle-optimization.md).

`coordinator-serve ... --aqe on|off` selects the policy for new queries on that
service; omitted means on. This is a service-start option, not a SQL GUC or hot
reload. C++ callers can set `NetworkOptions::aqe_enabled` per query. Off skips new
AQE decisions before candidate evaluation/proof preparation/record append and
activation; it retains initial physical planning, ordinary task output validation,
selection, statistics, retries and checkpoints. It does not delete or ignore
previously committed AQE revisions during resume. The effective saved option is
reported as `aqe_enabled` in Coordinator timing JSON.

Default-on writes the unchanged execution.context v1 bytes. Off writes v2 with
an `aqe 0` line after depot options; this reader accepts v1 (on) and v2 (explicit
boolean), and resume restores saved options before execution. Older binaries
reject v2; no mixed-version off-context recovery is claimed. Task/ExecutionPlan
and adaptive revision wire formats are unchanged. Changing process policy cannot
rewrite an existing query's recovery history.

Compare original SQL/data/types/comparator with one binary and identical
telemetry/topology. Compare whole SQL request and Worker execution counts as well
as AQE time: off can launch more tasks, so AQE time is not a predicted end-to-end
saving. A small interleaved on/off sample is diagnostic, not a stable benchmark.

### Attempt checkpoint detail

Control timing adds nested `checkpoint_read`, `checkpoint_decode`,
`checkpoint_encode` and `checkpoint_write` cumulative wall intervals. Read includes
both stable-file fingerprints and the payload read; decode/encode currently cover
RemoteTask only. Write includes temporary output, immutable publication and cleanup.
`checkpoint_file_sync` and `checkpoint_directory_sync` report successful immutable
publisher fsync calls (including EINTR retries), nested inside write. They do not
include lifecycle/plan/Worker publication, and failed publication can leave no sync
sample. These detail spans do not alter the preparation/completion coverage masks;
never add them to their parents or interpret their cumulative sum as SQL latency.

Managed scheduling also wakes on completed preparation, submit, validation and
terminal-status futures and on new TaskSets. Notifications are coalesced; only the control thread
applies replies, and the existing 5ms periodic Worker-status/discovery poll remains.
Notifications carry no Task result, selection or recovery authority.

Live checkpoint ownership now retains private-construction durable reservation
and independently decoded saved-request objects within one Attempt's query lease.
The ordinary caller/recovery file readers remain unchanged. Status renewal uses
a per-Attempt minimum 5ms launch interval and can renew a running reply in the same
turn; managed DAG polling has no additional post-poll sleep. See the bounded
[SQL framework comparison](../work-items/framework-sql-overhead.md) for full timings,
preserved durability/selection checks, interference exclusions and recovery evidence.

### Frontend source and scheduler detail

`query_convert_prepare` covers converter preparation and scope construction.
`convert_scope_normalize/sources/infer/keys` measure each scope's local work after
recursive children; calls may exceed one. `bindings_read_context` and
`bindings_verify_mapping` cover get_bindings' RPC/context and mapping work across
all callers, so they also occur outside query_convert. `source_rpc_wait` is nested
wait time, including actual RPC service and completion-discovery delay, not pure
network latency. Do not add these to enclosing phases.

Control phases `scheduler_turn/refresh/ready` are cumulative nested diagnostic
views and do not alter the existing coverage masks. Compare with Stage wall and
Worker intervals separately. Source-RPC continuation evidence is in
[the follow-up record](../work-items/framework-source-rpc-latency.md).

### SQL wall-time share of Worker execution

`CSPARK_WORKER_INTERVAL_TRACE=1` records optional single-host per-Attempt local
intervals in each Worker session's `execution-traces/`. It does not change RPC,
validation or output/recovery authority. Run
`python3 scripts/summarize_worker_intervals.py RUN_DIRECTORY` after the existing
query-cycle summarizer. The script subtracts pipeline waits and unions execution
across Workers before dividing by SQL request wall time. Its mutually exclusive
execution / fetch-without-execution / Worker-other / outside-Attempt buckets sum
to SQL time. Execution includes task-local planning and output work, not only CPU
or DuckDB operators. See [current measured shares](../work-items/worker-execution-share.md)
for the exact boundary, all samples and remaining attribution gaps.

`CSPARK_QUERY_INTERVAL_TRACE=1` additionally aligns PG phase markers, Gateway,
Master planning/Coordinator/control intervals to the SQL request epoch.
`python3 scripts/summarize_sql_breakdown.py RUN_DIRECTORY` produces an exclusive
SQL ledger, retaining concurrent preparation/completion in its own bucket and
unobserved work explicitly. Master phase coverage is not CPU attribution.
See [Q14/Q64 breakdown](../work-items/q14-q64-framework-breakdown.md) for samples,
classification priority, raw traces and remaining causal gaps.
