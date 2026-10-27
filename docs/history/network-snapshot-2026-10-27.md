# 网络执行整理前快照

> 历史快照：整理前的文档，保留原始基线、反例、临时范围与验证引用。历史镜像恢复与当前 Worker 选中输出恢复应按制品区分。 本页不定义当前架构、当前能力或后续任务；当前入口见[文档导航](../../README.md)。


> 本文描述现有接口、协议或对应交付范围；目标服务与模块职责以[架构与模块边界](../design/README.md)为准，不据本文旧实现另定架构。

长驻 Worker 接收任务并使用 DuckDB 计算；Coordinator 调度任务、选择结果并提供输入及 Shuffle 副本。现有本地子进程模式继续可用。

## 在本机启动

先按 README 构建，再生成数据：

```sh
./build/cspark demo-data runs/input
```

在两个终端分别启动 Worker，工作目录彼此独立：

```sh
./build/cspark serve 127.0.0.1 9101 runs/worker-a
./build/cspark serve 127.0.0.1 9102 runs/worker-b
```

第三个终端运行 Coordinator：

```sh
./build/cspark cluster runs/network-query runs/input/a.parquet runs/input/b.parquet 127.0.0.1:9101 127.0.0.1:9102
```

输入包含 `user_id BIGINT, amount BIGINT`。成功后输出 `runs/network-query/result.parquet`，命令会与单机 DuckDB 核对。输入目录和查询目录要求首次创建；多次查询换用新查询目录即可复用同一组 Worker。Worker 使用 Ctrl-C 结束，测试创建的进程会自动回收。

跨机器使用时，Worker 示例为 `serve 0.0.0.0 9101 /local/worker-a worker-a.example`；Coordinator 命令最后增加自己的可达主机名，例如 `coordinator.example`。Worker 端口与 Coordinator 的动态数据端口都必须相互可达。支持 IPv4 绑定和 IPv4/DNS 地址，不支持 IPv6。接口已具备跨主机寻址能力，本轮实测在同一台 macOS arm64 上的独立进程中完成，尚未在不同物理主机验证。

## 数据流与隔离

1. Coordinator 为查询生成随机 ID，启动一个临时数据服务，并注册原始输入文件。
2. 通过 RPC 向 Worker 提交任务，本地输入使用网络对象引用，Worker 流式下载到自己的任务目录；S3 输入携带 URI，由 Worker 直接读取；显式空源不传文件。
3. Worker 关闭全部数据文件、提交本地成功清单后，将文件注册为不透明对象键，状态才变为 succeeded。
4. Coordinator 验证任务身份、操作和分区列表，下载输出副本，核对文件大小并在本地再次验收清单，然后选择该尝试。
5. Reduce 描述包含每个分区的生产节点地址及 Coordinator 副本地址。优先从生产节点下载，网络失败时转向副本。即使生产者与消费者是同一 Worker，当前实现也走 TCP。
6. Coordinator 下载最终分区并用 DuckDB 合并结果；合并前本地文件缺失时先从原生产节点补下载，远端也不可用时重算相应结果任务。

网络清单里的 `/objects/<key>` 是虚拟对象标识，不是客户端能打开的 Worker 本地路径。Worker 的实际输入、输出及临时文件位于 `<work-directory>/session-<incarnation>/tasks/<identity>/`，Coordinator 无需共享这些目录。每个任务独立创建 DuckDB 实例，每个 Worker 最多同时执行两个任务。

Shuffle 副本会额外经过 Coordinator，带来传输和磁盘开销，也让 Coordinator 成为容量瓶颈。本轮采用这一方式验证节点故障恢复，没有测量吞吐扩展性或网络性能。

## 重复提交、超时与重试

Worker 启动时生成 incarnation。提交和状态请求必须携带匹配的 incarnation，避免把重启后的节点当成原节点。查询内发现 incarnation 不符时会将该节点停用，不自动重新接纳它。

同一查询、阶段、任务、尝试的描述会规范化后比较：相同描述复用已有状态，执行次数不会增加；不同描述会被拒绝。提交回包丢失时，Coordinator 先对同一节点重发同一次尝试；仍无法确认才分配新尝试。新尝试拥有独立输入与输出目录。

默认控制请求超时为 500ms，已接收任务的截止时间为 60s，容量等待上限也为 60s，每任务最多三次尝试。C++ `NetworkOptions` 可调整，CLI 使用默认值。文件流每次读写采用独立的 3s 超时；不等价于整个文件下载的总耗时上限。DNS 解析也不受 socket 超时约束。

状态轮询同时用于检测节点存活，没有独立的主动心跳服务。连接/状态请求失败或任务超时时，会停止在该查询中使用该节点，换存活节点重试；没有可用节点时提前失败。SQL、结构、文件大小及协议错误直接失败。网络输入的主位置及副本均不可用时，Worker 返回带输入索引的 fetch_failed；Coordinator 按生产依赖重算，不隔离执行该消费者的健康节点。旧尝试可能继续执行，但 Coordinator 不再查询和采用它；查询异常退出时会尽力向已知 Worker 发送查询级关闭，失联节点不能保证立即停止。

已选中结果在 Coordinator 有副本，后续 Worker 丢失可用副本继续读取；双副本均不可用时沿计划 lineage 重算对应生产任务；尚无 Coordinator 重启恢复。

## 协议与资源边界

使用自定义 TCP 协议，不是 HTTP。每个请求/响应头为 13 字节：`CSP1`、一个命令或状态字节、8 字节大端长度。控制消息上限 8MiB，文件使用 64KiB 缓冲区流式传输。

命令包括 health、submit、status、get-file、stats、service、capacity、cancel、close-query。文件服务只接受已注册对象键，不接收任意文件系统路径。任务本体沿用 v1 文本结构，外层增加远端输入及副本引用。网络解析和本地协议共享同一套结构校验。

每个服务有六个 RPC 处理线程；Worker 另有两个计算线程，连接等待队列最多32个，运行+排队的计算任务合计不超过2槽位，尝试注册表最多4096项。容量暂满返回独立busy状态，注册表满则明确要求清理；查询关闭后回收结果文件与注册记录；未收到关闭的查询仍可能保留数据。一个 Worker 的两个 DuckDB 实例各配置 2 线程、256MB 限制，不构成整个进程的硬内存上限。

协议面向可信开发网络，尚无身份验证、TLS 或多租户隔离。源文件与提交文件必须不可变；只核对字节数，没有内容校验和。任务注册表和选中结果状态在内存中，不承诺服务重启后的幂等性或恢复。

## 结果与验证

Coordinator 查询目录包含：

```text
query/
  plan.txt                         # 阶段图、输入引用、结构和分区规则
  events.log                       # 尝试、节点、状态及原因
  tasks/*.remote                   # 下发的网络任务描述
  mirror/<attempt-key>/            # 运行中的选中副本，结束时清理
  depot/endpoint                   # Coordinator 数据端点
  result.parquet                   # 全部成功后才发布
```

Worker 根目录的 `endpoint` 包含实际地址和 incarnation，端口 0 可用于自动选择空闲端口。`stats` 返回成功文件发送次数、字节数与任务实际启动次数；重传和副本流量都计入。

聚焦检查：

```sh
ctest --test-dir build -R '^network_cluster$' --output-on-failure
```

测试启动两个真实 Worker 进程并验证网络聚合、公开 CLI、独立下载目录、并发查询、重复提交、提交回包丢失、多块传输、生产者副本回退、SIGSTOP 超时后迟到结果、SIGKILL 后跨节点重试、SQL 失败及有限超时。聚合结果均对照单机 DuckDB。最终版本再运行一次完整 CTest 回归。

## 双边 Shuffle Join

`cluster-join NEW_JOB_DIRECTORY LEFT.parquet RIGHT.parquet WORKER_A WORKER_B [COORDINATOR_ADVERTISE_HOST]`
复用上述服务、地址配置和失败规则。C++ `inner_join(left_files, right_files)` 可传每侧多个文件。

Stage 0 为每个输入文件生成一个 `partition_rows` 任务，保留原始行；Stage 1 为每个分区生成一个 `inner_join` 任务，同时接收两侧对应分区。旧命令默认 2 个分区，可用 `run-join --partitions N` 配置，键为 BIGINT `user_id`，payload 为 BIGINT `amount`。最终输出键、`left_amount`、`right_amount`；不保证顺序。

网络测试另覆盖多文件两侧输入、重复匹配数量、NULL 键及 payload、负键和最小 BIGINT、超过 2^53 的整数、空侧/空分区/无匹配、Join CLI、非法键类型，以及百万行热点输入在真实 Worker SIGKILL 后跨节点恢复。结果通过双向 `EXCEPT ALL` 对照单机 DuckDB。测试仍为单机 loopback，不代表跨物理主机或性能验证。

统一计划、可配置文件/分区和新 CLI 示例见 [执行计划说明](../reference/protocols/execution-plan.md)。

## 容量调度与背压

Coordinator 启动时通过带 incarnation 的 capacity RPC（命令7）取得 slots/running/queued。当前Worker宣告2个执行槽位，Coordinator按节点维护在途计数，每个查询不会向单节点派发超过其槽位数的未完成任务；选择结果或丢失尝试后释放本地计数。

多个Coordinator可能同时竞争槽位，因此Worker还在锁内原子检查 running+queued。容量满使用响应码3/WorkerBusy，区别于连接失败/旧incarnation等NetworkError。重复提交已登记的同一Attempt优先去重，即使Worker忙也返回原接受结果。

Busy不会隔离节点或增加attempt_id；Coordinator记录waiting_capacity，间隔50ms重发同一Attempt。容量等待默认60秒，可由NetworkOptions.admission_timeout_ms配置；超时使查询失败，不把节点标为失效。任务执行计时从接受后开始。尝试注册表满不是暂态容量，明确失败，等待后续资源清理能力。

这是按任务槽位的背压，尚无按内存/网络字节计费、跨查询公平性保证或动态容量配置。连接失败和真正任务超时仍走现有有限重试，取消接口见下文，完整资源回收仍待实现。

测试包含单Worker上的40个源任务（大于旧32队列长度），按事件流检查在途峰值不超过2；S3测试用两个被阻塞的真实GET占满共享Worker，第三查询观察waiting_capacity，释放后在max_attempts=1下以attempt0完成。故障注入仅位于测试S3服务和驱动。

另验证100ms容量等待超时：查询不发布结果，Worker仍响应原incarnation，其他等待查询在容量释放后正常完成。忙碌事件仅在状态变化时记录，避免每次50ms重发都刷日志。

## Coordinator cancellation

`NetworkCoordinator::request_cancel()` may run concurrently with `execute()`.
It returns true for an accepted or repeated cancellation, including before execution;
it returns false after success or failure has already terminated execution. Keep the
coordinator alive until both calls return. Read `attempts()` only after execution ends.

Cancellation acceptance is serialized with submit RPCs and the final result rename.
After acceptance no new submit RPC starts and no final result is published. An
already in-flight RPC can delay acceptance by its configured timeout. Execution
reports `Cancelled`, stops stage advancement, marks active/waiting attempts cancelled,
and removes the temporary final result. Cancellation after successful publication
returns false and preserves the result. Late remote output cannot become a query result.

On success or abort, execution sends best-effort query closure to every known worker
incarnation, including nodes with lost replies. `cleanup.log` records `closed`,
`draining`, or `unconfirmed` per node; cleanup errors do not replace the query error.
A disconnected or paused worker may keep running until it receives closure.

Worker command 8 takes an incarnation and attempt key. It returns `accepted` for
queued/running or previously cancelled attempts and `terminal` for other completed
attempts. Queued attempts are removed; running DuckDB execution is interrupted with
a permanent stop flag that survives statement boundaries. Output registration and
cancellation acceptance use the same lock. After execution unwinds, DuckDB is closed
and the cancelled attempt's private input/output/spill directory is removed on a
best-effort basis. The deduplication entry remains so delayed identical submits do
not restart that attempt. Status becomes `cancelled` without a result manifest;
file deletion can finish after that terminal status is observable.

## Query closure and reclamation

`NetworkClient::close_query(incarnation, query_id)` (command 9, quoted query ID)
fences the entire query under the same lock as submit. Closure of an unseen query
is supported, so a delayed first submit is rejected. Repeated closure is idempotent.
It cancels active attempts, removes queued attempts, revokes completed artifact keys,
and reclaims attempt directories and registry entries. Cumulative execution stats
remain unchanged when records are reclaimed. Other queries are unaffected.

A `false` result means `draining`: execution threads still own some directories.
A `true` result means `closed`: all matching registered attempts and private files
have been reclaimed. Execution threads attempt reclamation after releasing DuckDB;
repeat the RPC to confirm completion or retry filesystem errors. Failed deletions
retain the fence and entry for retry. In-flight downloads may finish or fail during
closure; no new artifact lookup succeeds after its key is revoked.

Query tombstones survive for the Worker incarnation's lifetime and currently grow
with closed query count. Restart changes the incarnation and rejects old RPCs;
there is no durable tombstone requirement across incarnations. Lease-based bounded
retention is not implemented. Successful Coordinator queries also close their remote query after final result
publication. A draining worker is checked up to three times with 10 ms intervals;
network failures remain unconfirmed and do not invalidate the published result.

Coordinator final computation uses the same permanent DuckDB stop mechanism as
worker execution. After execution exits, the Coordinator releases DuckDB, stops its
file depot and joins handlers before deleting local `mirror/`, `depot/`, `spill/`
and `result.tmp.parquet`. It preserves `result.parquet` on success, plus `plan.txt`,
`tasks/*.remote`, `events.log` and `cleanup.log`. Local deletion failures are recorded
as unconfirmed; cleanup does not replace the original execution outcome.

In-progress file transfers are not interrupted; depot shutdown may wait for active
handlers. A CLI cancellation endpoint and bounded query tombstone retention remain
outstanding. A cancelled coordinator alone is not proof that all cluster resources
have been released; inspect closure confirmation separately.


## Shuffle loss and producer recomputation

A Worker reports `fetch_failed` with the zero-based input index after both primary
and optional fallback downloads fail with a network/artifact availability error.
The status has no result manifest and adds an integer after the existing status
fields. Older clients reject this new state; all participants must use this protocol
revision. Disk write errors, size mismatches and SQL errors remain terminal failures.

The Coordinator resolves the input against the validated plan's producer reference.
It recomputes that producer task using the original pinned inputs, replaces the
selected manifest and partition references, then retries the failed consumer with
a new Attempt. All partitions of the producer task are regenerated; unrelated
producer tasks and already selected consumers are not rerun. Requests holding a
superseded producer key rebind to the current selection without another producer
execution. Producer dependencies can enter the same recovery path recursively.

Attempt counters are monotonic per `(stage, task)` across normal retries and lineage
recovery; the existing `max_attempts` budget bounds both. History records
`fetch_failed` and `invalidated` alongside the replacement selection. External source
loss without a producer edge fails explicitly. Recompute assumes deterministic
fragments and unchanged pinned source objects; nondeterministic fragment replay is
not guaranteed. Coordinator restart recovery is not covered by this path.

The real-process test removes an already selected producer file during an independent
running stage. It verifies mirror fallback, deletion of both copies followed by only
that producer's recomputation, and attempt-budget exhaustion without a result. This
validates one producer edge. A second fault test removes both replicas at two levels
of a producer chain while two consumers share its output. It checks exact Attempt
counts (source 2, intermediate 3, independent producer 1, two consumers 2 each),
monotonic IDs, both consumers rebinding to the same repaired key, DuckDB result
equivalence and final resource cleanup. These are same-host real-process tests;
physical multi-host and larger failure cascades remain unverified.


## Final-result mirror recovery

Before final SQL begins, the Coordinator checks every selected result file. A missing
local file is downloaded again from its recorded Worker object key. If that remote
copy is also unavailable, only the affected result task is recomputed through the
same lineage scheduler and Attempt budget. Input dependencies may recover recursively.
An existing file with a size mismatch remains a terminal integrity error.

This preflight covers files lost while other result tasks are still executing. It
does not guarantee recovery from deletion racing an already-running DuckDB final
scan; such a failure does not publish a final result. There is no content checksum
for same-size corruption yet. Query cleanup still runs after recovery or failure.

## Table write task

`write_table` uses the explicit input/output schema contract and emits one Parquet file carrying target Iceberg field IDs. Worker result manifests retain the exact task/attempt identity. It uses normal duplicate-delivery, cancellation and atomic attempt publication behavior. These are temporary Worker outputs: durable object publication and table commit are separate and are not yet wired to this operation.


## WriteTable 直接发布 S3（Remote v3）

RemoteTask 可携带 publication：Catalog endpoint、写入 request_id 和预留 S3 URI。只有 WriteTable 接受此字段，编码使用 CSPARK_REMOTE 3；旧请求保持 v1/v2，旧 Worker 明确拒绝 v3。调用方须为每个 attempt 预留准确且独立的目标，不能复用未知结果对象。凭据仍从 Worker 环境读取。

serve 安装的发布回调复用 publish_reserved_s3_file。任务在原执行槽位内完成 DuckDB 输出，再直接 PUT 与登记 Catalog 摘要，之后才发布 succeeded 和普通任务结果；不会因上传成功直接提交表快照。取消与 close_query 同时设置上传停止标志。未配置发布回调的嵌入式 NetworkServer 拒绝此类请求。

在上传前，Worker 把输出复制到 session-*/publications/<attempt-key>/data.parquet，并保存 request.remote。该目录独立于临时 tasks 清理，即使取消或 close_query 也保留，用于不确定上传核对；当前没有自动恢复/释放接口，成功上传也保留副本，不可据此宣称无界运行或断电恢复已解决。复制和指纹计算暂不可中断。

真实独立 Worker + Catalog RPC + Moto 测试覆盖单行 Parquet 直传与回执、files_sent=0、未预留拒绝且无 PUT、迟到重复提交 executions=1，以及远端已存储而响应停顿时取消：无成功结果/回执，保留对象与本地核对副本。SQL INSERT 的 Coordinator 尚未生成此 publication 字段，也未改为从远端数据描述构建 manifest，因此默认 INSERT 仍走原上传路径。


## Coordinator 远端表文件交接

`execute_table_remote(plan, prepare, confirm)` 要求 WriteTable 结果阶段和 identity 最终投影。prepare 在每个 attempt 编号确定后调用，负责 Catalog 预留并返回 RemoteTableWrite；Coordinator 拒绝跨 attempt 重用目标 URI。confirm 在收到匹配的成功任务结果后核对 Catalog 回执与字节数，返回 SHA-256；两个回调是可信调用方与 Catalog 的衔接点，不能以伪造摘要代替核对。

结果阶段跳过 mirror、最终文件下载和本地合并，返回 PublishedTableOutput 集合。中间 Exchange 保持原有复制/恢复路径。成功发布 `table-output/selected-remote.txt`，记录选中 attempt、目标 Catalog/request/URI、行数、大小、摘要以及 Worker endpoint/incarnation。清单发布与取消接受共用终态锁；回执确认失败不能产生成功清单。Worker 崩溃后重新尝试必须预留新对象，未选中对象不能混入该集合。

双任务真实 Worker + Moto 测试验证两个不同对象、零 Worker 文件转发、Coordinator 查询目录无 Parquet、选中描述完整；坏摘要使查询失败且不发布 marker。read_remote_table_outputs 提供清单恢复读取：限制为 8 MiB/10000 项，校验查询、Schema、Catalog/request、阶段一致性、任务及 URI 唯一性和严格字段格式，完整解析后重新核对每个 Catalog 回执。行数和 Schema 声明不是远端 Parquet 内容验证，后续提交入口仍须检查实际文件；该 API 不提交表。S3 SQL INSERT 已衔接 append_published_s3 提交入口；有已确认操作日志的放弃写入可显式 reclaim-s3 回收已确认孤儿对象；无日志请求可用 reclaim-s3-request 显式放弃；已提交且远端回执核验通过的 Worker 副本支持释放；Aborted 发布仅在已确认、冻结且远端不存在后释放，不确定发布仍保留；受独占锁保护的旧进程副本可显式释放。

远端提交准备接口 `inspect_published_iceberg_parquet` 接受 URI、行数和 Catalog 回执摘要，使用两次完整 GET 校验（DuckDB 检查前后各一次），检查实际列名/类型、Iceberg field ID、必填列 NULL 和行数。它不产生本地 Parquet 副本，不发布或提交对象；调用方仍须确认 Catalog 归属。该路径增加约两倍文件大小的校验流量以及 DuckDB 扫描流量，尚非最终优化方案；两次校验不构成对外部覆盖写的锁，要求对象键不可变。

## 已提交发布副本释放

`NetworkClient::release_publication(incarnation, identity)` 使用 RPC 10。要求当前 Worker incarnation 匹配，query 已 close 且所有执行线程退出。Worker 从私有 publications 目录读取该 attempt 的原始请求（上限 1 MiB），验证 query/key，使用保存的 Catalog endpoint/request/URI，而不是信任调用方提供的发布目标。

对于 Committed 写入，serve 要求本地文件摘要匹配 Catalog 持久回执，远端完整 GET 必须再次匹配；Aborted 写入走文末的回收后检查。通过后把目录重命名为待删除目录并清理；重复调用完成剩余删除。检查失败保留副本。此操作不删除 S3 对象，不代表断电持久性保证；Prepared 发布暂不释放；Worker 重启后的已提交副本可使用下述受目录锁约束的入口。释放操作串行化，但 Catalog/S3 检查不持有调度互斥锁。

S3 INSERT 成功提交后尝试释放选中的副本，失败仅报告 cleanup pending，仍返回已提交结果。提交结果不确定时不释放；resume-write 无 Worker 地址恢复过程也不触发释放。可用下述独立 CLI 重试当前 incarnation 的释放；放弃写入副本仍需协调。

清理重试命令：

```sh
./build/cspark release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT
```

参数从保留的 selected-remote.txt 中取得：query 在文件头，task 行包含 stage/task/attempt、Worker endpoint 和 incarnation。此命令不会关闭或取消查询，也不会改变 Catalog 写入终态或删除远端对象；Aborted 路径可以建立孤儿冻结；查询必须已经关闭并退出。使用原始 incarnation，不能用重启后的新值替换。返回 released 表示该恢复副本已不存在；对已释放项可重复调用。错误时保留现场，按 Worker 的核验错误处理，不手工删除 publications 目录。

## 重启后释放旧会话副本

Worker 启动时持有数据目录 `worker.lock` 的排他 flock，进程退出后锁由操作系统释放；同目录第二个 Worker 在写入新会话前拒绝启动。不要删除/替换锁文件，目录必须由协作进程独占管理。本地文件系统是该锁语义的前提。新会话记录 exclusive-root-v1 标记，旧版本未生成此标记的会话拒绝自动释放。

```sh
./build/cspark release-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT
```

RPC 11 先校验当前 incarnation，再在同一数据根目录定位不同的旧 incarnation；持有根锁且旧会话带标记，才可跳过旧进程已丢失的 close_query 状态。原请求身份、Catalog Committed、准确回执和远端内容仍必须通过核验。重启不自动扫描或删除旧会话；显式清理只删除指定发布副本，保留旧任务目录和会话标记。当前 incarnation 可从 health RPC 或当前 session 目录取得，旧值来自选中清单。Prepared 和不确定上传仍保留；Aborted 发布使用下述回收后检查。

## 放弃写入并回收后的副本释放

同一 release_publication/previous 接口允许 Aborted 写入的已确认副本：本地摘要必须与 Catalog 持久回执一致，fence_orphan_files 必须返回该 URI/摘要，HEAD 必须成功返回无版本头的 404。存在对象、403/传输失败、版本化响应、无回执或仍被引用均保留副本。该路径可以建立 Catalog 孤儿冻结，但不会删除 S3 对象；先运行 reclaim-s3/reclaim-s3-request，再重试副本释放。

HEAD 只证明该时刻观察到不存在，不阻止外部再次写入。该流程依赖协作的不可变对象键和已完成的确认上传；不将未确认的晚到 PUT 认领为成功，因此不确定上传仍保留本地副本，等待单独协调。

## 成功上传与 Catalog 回执之间的恢复证据

Worker 收到确认成功的 S3 PUT 结果后，在 publications/attempt 下不可变发布 uploaded.receipt，再登记 Catalog。回执绑定 request_id、URI、bytes、SHA-256；原 request.remote 绑定 Catalog endpoint。该证据与数据副本一起保留和释放。写回执失败、取消或登记失败仍报告 PublicationUncertain，不报告任务成功。

`reconcile_reserved_s3_file` C++ API 只接受 Prepared 请求，核对准确预留、本地文件及稳定完整的 uploaded.receipt，完整 GET 校验后幂等重放 Catalog 登记。不会再发 PUT、重新选中 Attempt 或提交表。调用方必须使用受信任恢复目录和原请求的 Catalog，不能自行拼造回执。该函数已接入下面的 Worker 恢复 RPC/CLI。

PUT 响应丢失或写成功回执前进程崩溃时，使用下述上传前意图及远端标识恢复；没有意图的旧上传仍保留，不据同内容认领。

## Worker 登记恢复命令

```sh
./build/cspark reconcile-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT
./build/cspark reconcile-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT
```

RPC 12/13 复用发布清理的身份、closed/drained 查询、旧会话根锁与版本标记检查，串行访问恢复目录。Worker 只使用保存的 request.remote 中的 Catalog/request/URI，要求 uploaded.receipt 与本地数据和远端内容一致，然后调用 Prepared 请求的登记重放。缺少恢复目录或证据拒绝，重复登记幂等。不会移除目录、发 PUT、重新执行任务、恢复原 Attempt 的 succeeded 状态或进行表提交。

若后续放弃该写入，补齐的回执可用于现有 Catalog abort/fence/条件回收；Aborted 请求本身不允许补登记。该命令只修复发布登记，不自动恢复不完整的 Coordinator 选中清单或表元数据生成。

## PUT 响应丢失时的发布标识

Worker 在发送 PUT 前不可变发布 uploaded.receipt.intent，绑定请求、URI、大小、SHA 和随机 256 位十六进制标识。标识以 x-amz-meta-cspark-publication 随 SigV4 签名写入对象元数据；已有意图拒绝重新发起新上传。成功响应后仍写 uploaded.receipt，再登记 Catalog。

没有成功回执时，reconcile 读取稳定的上传前意图，完整 GET 同时核验对象标识、大小和 SHA。精确匹配才登记；没有对象、标识缺失/不符、外来的同内容对象或内容变化均拒绝，不会发 PUT。要求受信任本地目录、不可变对象键和仅授权写入者可修改远端元数据；标识不是对恶意拥有存储写权限者的防护。没有持久意图的旧版未知上传仍不自动认领。Prepared 限制不变，Aborted 请求不补登记。

原始 request.remote 在发送 PUT 前也通过不可变发布同步落盘，与数据副本、上传意图共同构成恢复输入。真实子 Worker 已覆盖 S3 存储后丢失成功响应（返回 503）、任务失败、查询关闭后 CLI 两次恢复的链路；仍未把模拟故障等同于断电或真实 S3 验证。

### 执行计划检查点（v1）

Coordinator 在提交任何 Worker 任务前，将 `execution.plan` 通过同步、不可变发布保存到查询目录；原 `plan.txt` 继续作为 EXPLAIN 文本。新格式绑定 query ID，完整保留固定 SourceSnapshot、字段 ID/类型/可空性、SQL、分区规则（含 DuckDB 1.4.3 hash 标识）、任务输入、阶段依赖及结果投影。

`load_plan(path, expected_query_id)` 不访问 Catalog、不重新绑定 SQL；读取上限 8 MiB，单层集合上限 10000、累计条目上限 100000。拒绝错误身份、未知版本/枚举、负数/溢出、NUL、截断、尾随数据和无效依赖图，文件读取前后核对指纹。目录必须可信且由查询独占；检查点不可覆盖。

这是恢复计划的基础接口，尚未恢复 Coordinator 的 attempt 状态、选中集合及调度进度。重新执行读取的计划仍是一个新查询，不能声称中断查询已经续跑。快照标识不保证第三方保留历史数据；本地路径内容仍需外部不可变性保证。

### Attempt 派发前日志

每个 attempt 的 `tasks/<stage-task-attempt>.reservation` 先于写入目标准备和任何 submit RPC 同步、不可变发布，记录 query/stage/task/attempt、目标 Worker 和 incarnation。准备完成后，原 `.remote` 请求也通过同样的不可变发布保存，再允许派发；重试 submit 仍复用同一 payload 和 attempt。

`load_attempt_checkpoints` 读取原查询的日志。只有 reservation 时，该编号仍已消耗，但请求未完成准备；存在 `.remote` 时，不能仅凭文件判断 RPC 是否已执行。恢复调度必须取每个任务所有 reservation 的最大编号加一，或在核验原 Worker incarnation 后查询同一 attempt，不能根据最后一条 events.log 推断编号可复用。临时文件不表示已提交；缺失 reservation 的请求、身份不符、格式错误和超限日志都拒绝。单文件上限 1 MiB，集合上限 64 MiB / 100000 个目录条目。

读取要求旧 Coordinator 已停止、目录可信且独占。目前尚无接管运行中的查询入口或选中结果日志；该接口提供持久派发证据，不自动重发任务、提交表或证明任务成功。目录丢失或被外部删改不在本地恢复保证内。

### Coordinator 恢复所有权

新 Coordinator 创建查询目录后，先以独占创建方式建立 `coordinator.lock`，写入版本及 query ID，并在对象整个生命周期持有非阻塞 `flock`。正常 execute 返回后，直到 Coordinator 对象销毁仍保留所有权。内核在进程退出（含 SIGKILL）后释放锁，不删除锁文件。

`load_coordinator_checkpoint(directory, expected_query)` 必须先取得已有锁并核对身份，再读取计划和 attempt 日志；返回对象继续持锁。缺少锁来源标识的旧目录拒绝恢复，不自行创建锁。它核对日志的 stage/task、操作、SQL、Schema、分区及对象源与固定计划一致，并对每个任务取所有预留 attempt 编号的最大值加一。没有派发记录的任务从 0 开始。

这仍是恢复状态读取接口，不是查询续跑入口：尚未恢复选中结果、核验文件源/Shuffle 的完整来源、处理已关闭 Worker 查询或重发未确认任务。调用者不能据此直接宣布任务成功。锁依赖协作进程及可信本地文件系统，禁止删除/替换锁文件；不提供跨主机租约或对象存储 fencing，也未验证物理断电恢复。

### 选中与失效记录

Coordinator 完成结果校验（普通任务下载并验收镜像；远端表写入确认 Catalog 回执）后，在更新内存选中状态前不可变发布 `tasks/<attempt>.selected`。它保存原始远端 ResultManifest；表写入另存当时确认的 SHA-256，目标 URI/Catalog/request 身份来自对应 `.remote` 请求。读取校验 attempt/操作、完整分区集合、严格对象 key 和摘要格式，并要求存在对应 reservation 和请求。

Shuffle 或最终镜像丢失导致重算时，先不可变发布旧 attempt 的 `.invalidated`，再启动替代任务。即使替代未完成便崩溃，旧选择仍明确失效。读取保留原选中记录及失效位，不能把失效记录作为可用结果。

选中日志是历史校验证据，不是持久数据保证：正常清理会移除 Worker/Coordinator 临时文件；恢复还必须核验 Worker incarnation、数据可用性和表写入 Catalog 回执。当前未实现自动恢复调度，也未持久保存完整 lineage 输入版本或终态，不能仅据此重发或提交查询。

### 恢复输入的 attempt 来源

持锁读取计划与日志后，恢复接口为每个请求建立 `input_attempts`：按输入顺序保存实际生产者的 TaskIdentity，外部文件/对象/空源则为空值。Shuffle key 必须来自已有 selected 记录，并精确匹配计划中的 stage/task/partition、原 Worker、字节数及对应 mirror key；同一消费者不得混用同一生产任务的不同 attempt 分区。表写入发布结果不能作为 Shuffle 来源。

本地文件 key 按原计划的首次遇到顺序重建，且所有源文件服务地址和 Shuffle fallback 地址必须指向同一原 Coordinator depot。该校验不访问旧 depot、不证明本地源内容未变化，也不证明镜像仍可用。

后来失效的生产者仍可作为历史依赖被读取；这不意味着它仍可供恢复执行使用。恢复调度必须另外决定保留已完成消费者还是重新计算，并核验实际数据，不能把旧输入关系自动改绑到新 attempt。

### 选中镜像的内容核验

新写入的 `CSPARK_SELECTION 2` 为每个输出按 manifest 顺序保存 SHA-256。普通任务在镜像验收后计算摘要，表写入沿用 Catalog 确认的对象摘要；写入要求摘要数量与输出一致。v1 选择日志仍可读取历史，但没有摘要的普通选择不能据此复用本地镜像。

持有恢复锁后调用 `check_local_selection`，将原远端 manifest 映射到查询目录下固定镜像路径，逐个核对稳定普通文件的大小与 SHA-256。完整匹配才返回本地 manifest；未选中、已失效、缺失、同大小内容变化或符号链接返回不可复用原因。表写入单独要求 Catalog/对象核验，不由本地检查确认。

该调用不下载、不重算、不提交查询。摘要核验增加一遍本地输出读取；成功仅证明当前镜像与当时验收内容一致。正常清理后的镜像通常已不存在，恢复调度仍需处理远端取回或 lineage 重算。可信目录和协作不可变文件是前提，未提供对任意外部并发改写的锁定。

### 从原 Worker 取回选中输出

持锁恢复接口 `fetch_remote_selection` 核对原 Worker incarnation、succeeded 状态及完整结果 manifest，然后下载全部分区，逐个核对选择日志中的大小与 SHA-256。下载后再次检查 incarnation，使用同步不可变发布保存核验后的文件和 manifest，最后返回本地结果。它不 submit、不重跑、不提交查询。

核验通过的结果保留在 `recovered/<attempt>-<unique>/`；部分下载或内容错误不返回结果并清理本次临时目录，发布结果不确定时保留目录供检查。进程突然退出可能留下无完成 manifest 的目录，不能据此复用。此接口不自动扫描或回收这些目录，也不自动复用之前取回的缓存。

原 Worker 不可达、重启、已清理任务、内容损坏、结果失效、v1 缺摘要或远端表写入均不返回可复用结果；调用者需要另外选择镜像、重算或 Catalog 恢复。取回会增加网络传输、摘要读取和本地同步复制开销，仍不等于完整查询续跑。

### 终态意图与恢复限制

`terminal.intent` 绑定 query ID，只能不可变发布一次：`cancelled` 在返回取消已接受之前落盘；`publishing` 在最终结果/表输出交接标记发布前落盘；异常退出路径在尚无意图时尝试记录 `failed`，记录失败会报告错误，不覆盖原异常。三种意图与最终发布共享 terminal mutex。

恢复状态包含该意图。任何终态意图存在时，本地复用和远端取回接口都拒绝继续任务恢复；先核对已发布结果或表事务状态。`publishing` 只代表进入发布过程，不能据此宣布查询成功或表提交成功。只有暂存意图、错误身份/内容或有 cleanup.log 却无终态意图时拒绝恢复推断。旧 Coordinator 的发布/取消冲突不能通过覆盖记录解决。

普通结果也改为同步不可变发布，避免覆盖既有结果。尚未提供发布结果不确定时的自动终态核对或查询续跑入口；若存储故障导致终态记录失败，应保留现场并检查日志，不能推断取消已被接受。

### 核对发布结果

最终发布在 `publishing` 意图之后、目标文件发布之前，保存不可变的 `publication.receipt`。记录原 query、固定目标名、准备发布的文件大小及 SHA-256。目标仅允许 `result.parquet`、`table-output/selected.txt`、`table-output/selected-remote.txt`，禁止任意恢复路径。

持锁 `check_query_publication` 要求 publishing 意图，严格读取有界回执并核验目标为内容完全一致的普通文件。回执存在但目标缺失、同大小内容变化、符号链接、错误 query 或格式不合法都返回“未确认”，不重跑、不覆盖文件。无需原 Worker 在线。

核对结果区分普通查询结果和表输出交接文件。后者只确认交接文件发布，仍须校验选中数据、Catalog 回执与表提交状态，不能把它当成 Iceberg 已提交。崩溃在意图之后但回执之前，或回执已保存但目标尚未发布，仍需后续恢复决策；当前接口只检查，不自动补发。

### 补发中断的最终文件

`cspark recover-publication JOB QUERY` 获取原查询目录锁、读取检查点并核对终态。已存在且摘要匹配的目标直接返回；目标不存在时，只使用固定原暂存文件（result.tmp.parquet / table-selected.tmp / remote-table-selected.tmp），摘要匹配才不可变发布。不存在暂存文件、内容不匹配或存在冲突目标均失败，不覆盖、不重跑任务。

普通查询输出 `result-published=`，表交接输出 `handoff-published=`；后者不提交表，仍需原有写入恢复协议。重复调用可核对已发布结果，不重复计算。补发保留暂存证据；发布阶段发生异常或终态记录不确定时，Coordinator 清理也保留普通结果暂存文件。取消/失败且终态明确时继续正常清理。

此命令完成最终文件发布这一恢复步骤，尚不能恢复未完成 Stage、未确认 attempt 或自动提交 Iceberg 表；缺失发布前回执也不推断应补发什么。

### 原执行设置与本地输入

新查询在派发前不可变发布 `execution.context`：保存 query 身份、普通查询/本地表交接/远端表交接模式、原 max_attempts 与 RPC/任务/准入超时、advertise host、原 depot 地址，以及去重后本地输入的大小/SHA-256。读取严格绑定原计划的源文件集合，并验证表模式与结果阶段匹配；恢复日志的 attempt 编号不得超过原重试预算，输入服务地址须匹配原 depot。

`verify_execution_inputs` 在恢复准备阶段显式核验本地源内容，拒绝缺失、同大小变化和非普通文件。读取检查点本身不读取源数据，便于查询结束后核对发布结果；没有 context 的旧检查点仍可诊断或核对最终发布，不能据此推断原执行设置。只存在暂存 context 时拒绝恢复。

摘要增加一次本地源读取，尚不冻结源文件；执行及恢复期间仍要求协作不可变输入。对象存储/HDFS 输入继续由固定计划和表快照绑定。这里提供续跑所需上下文，尚未自动重建调度器、接管未完成 attempt 或恢复表提交回调。

### 同机普通查询续跑

`cspark resume-query JOB QUERY WORKER [WORKER ...]` 在持有原目录锁后加载原计划与 execution.context，仅接受未进入终态的普通查询。它保持原 query ID、Schema/快照、重试预算和超时，并核验所有本地源摘要。表输出交接模式明确拒绝，待 Catalog 回调恢复接入。

恢复必须重新绑定原 depot 地址/端口；端口被其他进程占用则失败，不迁移地址。每个任务先检查历史选中结果：本地摘要匹配则复用，否则从原 Worker 取回；两者都不可用时持久失效旧选择并重算。新 attempt 从所有预留编号的最大值加一开始，不重置预算。未知的旧 attempt 不被当作已成功；它可能仍运行，新任务使用不同编号，结束时关闭原查询以清理迟到结果。

原计划和上下文不重写，事件日志追加；新输入依赖仍绑定具体 producer attempt。恢复取回的缓存在查询结束后清理。已进入 publishing 的查询使用 recover-publication 核对或补发，取消/失败查询不续跑。

目前验证范围是同机真实 Coordinator 子进程 SIGKILL 后的聚合：复用镜像、从 Worker 取回、两处输出都丢失后重算，均对照单机结果。尚未验证跨机器接管、所有 SQL 组合或写入中的 Catalog 事务续跑；连续两次中断的聚合恢复与预算耗尽已验证；原输入仍要求协作不可变。

恢复接管会将 tasks 下未发布的 `.tmp` 普通文件移至唯一 `recovery-staging-*` 目录，保留证据后再使用活动日志空间；这些文件不表示已派发。完整 reservation/request 已发布的 attempt 水位仍照常保留。符号链接或异常文件类型拒绝，隔离目录暂不自动删除。

连续中断验证增加了两个聚合场景：原 Coordinator 和第一次 resume 进程均在消费者运行时 SIGKILL，第二次 resume 使用 attempt 2 完成，生产者仍只有 attempt 0；原 max_attempts=2 时同样连续中断，第二次 resume 必须失败并持久标记 failed，不创建 attempt 2、不发布结果。该验证不涵盖任意次数中断或所有 SQL 组合。

### 本地表交接续跑

`cspark resume-table-handoff JOB QUERY WORKER [WORKER ...]` 仅接受保存为 local_table 的执行上下文，复用普通查询续跑的锁、原预算、输入核验和 attempt 恢复机制，继续 WriteTable 任务并发布 table-output/selected.txt。普通查询不能通过该入口恢复，本地表交接也不能通过 resume-query 恢复，避免误用执行模式。

成功输出 handoff-published 及文件数，代表选中数据和交接清单完成；它不创建、追加或提交 Catalog 表。调用者需使用现有表写入/提交恢复协议处理后续事务。remote_table 模式仍明确拒绝，尚需重建原 Catalog request、发布 URI 和回执确认回调。

在尚无 publishing 意图的本地表交接恢复中，既有半成品 table-output、table-selected.tmp 和 attempt manifest 暂存文件会移入 recovery-handoff-* 留存，再生成新的完整交接。若目录已有正式 selected 标记却缺终态意图则拒绝，不能推断其可覆盖。隔离半成品尚无自动 GC。

SIGKILL 还可能留下不可变发布器的 `.cspark-publish-<uint32>-<uint32>` 内部暂存名（包括已链接到正式日志的硬链接）。恢复读取只忽略该严格命名格式，接管时与 `.tmp` 一并隔离留存；正式名称仍作为日志依据，未知隐藏文件不会被笼统忽略。

### Remote table handoff recovery

`cspark resume-remote-handoff JOB QUERY WORKER [WORKER ...]` resumes an unfinished
S3 INSERT execution on the original Coordinator host. Under the original query
lease it reads `insert.context`, requires the same Prepared Catalog request,
checks target identity/schema and replays its exact immutable commit payload.
Cancelled, failed, publishing, aborted or committed executions are not dispatched.

Selected S3 sink attempts retain their original URI and digest after Catalog
receipt confirmation; they do not require a live Worker or Coordinator mirror.
Unconfirmed attempts consume their original retry numbers; replacement attempts
reserve new URIs. Intermediate output still uses the existing mirror/fetch/recompute
recovery. Unknown uploads are retained rather than adopted or deleted. Partial
handoff artifacts are quarantined before writing the final selection marker.

This command publishes `table-output/selected-remote.txt`, not a table snapshot.
Catalog receipts are trusted acknowledgements: independent remote content and
Parquet validation still occurs during `append_published_s3` before commit. Run
`cspark commit-recovered-insert JOB QUERY` to complete or reconcile that append
under the original query lease; see `iceberg-writing.md` for recovery limits.

### Input origin and transfer measurements

Remote task v4 explicitly labels TCP inputs `source`, `exchange` or `unknown` and
carries an explicit publication-presence flag. The Coordinator assigns labels
from plan edges; checkpoint recovery verifies labels against local source versus
producer dependencies. Versions 1–3 remain readable and retain `unknown` rather
than guessing from object keys. URI/empty inputs carry no TCP origin.

Worker timings v2 adds cumulative source/exchange/unknown fetch nanoseconds and
completed logical input bytes. Times include fallback and failed fetch work;
bytes count only a completed input download once, excluding partial failed
transfers, protocol overhead and Coordinator mirror downloads. Exchange includes
all producer edges (including Broadcast), not exclusively hash Shuffle. Object
storage reads remain inside DuckDB task execution and are not counted here.

Server shutdown explicitly wakes the accept poll through a private close-on-exec
socket pair. The listener is nonblocking; accepted RPC connections are explicitly
returned to blocking mode for portable timed I/O. Shutdown rejects newly accepted
connections after the stop flag, joins handlers, then allows Coordinator mirror
deletion. The 100 ms poll timeout remains a fallback, not the normal shutdown
latency. This does not interrupt active handlers or weaken query draining.

The stop predicate is updated while holding the same mutex used by RPC/task
condition-variable waiters, before notifying them. An atomic flag alone does not
prevent a notification from being lost between predicate inspection and entering
wait. Network tests repeatedly create and destroy idle services and Workers,
both immediately after startup and after a health request; the existing suite
also covers active cancellation and query draining.

Profile RPC (command 15) requires the expected Worker incarnation and exact task
key. Only a succeeded attempt is readable; a missing profile returns an empty
payload. The fixed compute-profile path is derived from the registered attempt,
not supplied by the client. Reads are bounded by the 8 MiB metadata limit and
serialized against cleanup. Coordinator collection is enabled by its own
`CSPARK_PROFILE_TASKS=1` environment, after successful attempt selection and before
query cleanup. Errors are diagnostic only, including unsupported old Workers.

Timings v3 appends process user/system CPU nanoseconds from `getrusage` to v2.
The new client still reads v1/v2 and marks process CPU unavailable. These are
process-wide lifetime counters sampled separately from completed-attempt wall
counters; they include live attempts and cleanup. They must not be added to wall
times or asserted to sum to completed-attempt execution time.

## 常驻集群与 Remote v5

静态 Worker 参数入口保持可用。新增常驻 Coordinator 的注册/心跳、成员租约、跨查询预留、取消及客户端入口见[常驻集群协议](../guides/deployment/cluster.md)。Worker 新增 inventory RPC 16；托管 submit 使用 Remote v5 注册 token，旧 v1–v4 编码及独立 Worker 行为保留。常驻服务的内存索引不构成 Coordinator HA 或重启自动恢复。

Worker 的 DuckDB 执行管理已独立到 `cspark_worker`，单节点共享实例、任务连接隔离、实例资源及正常退出语义见[单机 Worker](../guides/deployment/worker.md)。原两槽向下均分的 E01 配置属于历史实现。


### M02 类型化计划的进程恢复

默认便利入口及公共 BoundPlan v1/v2/v3 均可生成 ExecutionPlan v3 / Task v2。`typed_recovery` 使用真实进程 Worker，在生产者已完整选择、消费者尚未预留时 SIGKILL Coordinator，再由正式 `resume-query` 恢复。验证旧已选输出/镜像复用、同一 Worker 持久身份的新 incarnation、镜像丢失后的原图血缘重算，以及原 max_attempts=1 时禁止再分配尝试并持久失败围栏。原执行计划字节保持不变，成功结果与 DuckDB 袋语义对照；成功后回收中间文件。

同一测试还验证类型化请求首次 submit 响应丢失后重复提交，Worker 只执行一次。消费者在途多次中断、取消、FIFO 与迟到结果等原兼容网络场景仍保留；新旧测试的最终完整回归结果见 M02 验收记录，开发期聚焦通过不等于最终验收。

## Remote v6：可选原生表写入

Remote v6 沿用 v4 的输入分类、has_publication 和 v5 的 registration（独立 Worker 可为空），末尾新增 `native_write "OPAQUE_CONTEXT"`，最多 16384 字节且不得含 NUL。仅允许 WriteTable，禁止与 Catalog publication 混用，缺失/空值及尾随数据拒绝。普通请求继续按原规则编码为 v1–v5；v5 registration 仍要求非空。新 Worker inventory 报告 remote protocol 6，集群接受旧 5 或新 6；未注入 native writer 的 Worker 拒绝原生写入。

Worker 在 DuckDB 输出验收后调用入口注入的 native writer，成功后才发布正常结果；取消标志传给回调，CLI 停止并回收自己的 Java 子进程。若 Worker 被 SIGKILL，子进程可能继续存活；格式适配器必须自行围栏。master prepare 回调分配 Attempt 上下文，confirm 回调校验连接器 receipt；调度器仍决定唯一完整 Attempt。连接器上下文和原始请求随已有 Attempt 检查点保存，既有查询恢复不会猜测格式事务；Hudi 原型必须用 `hudi-resume` 围栏并回滚/重写。该接口不是通用事务 API。
