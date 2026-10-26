# SQL framework overhead: current-main continuation

Baseline main is 2197639, containing c6212e2 and the trace-timing series. Local
branch codex/sql-framework-overhead is based on this merge, not on the old source
branch. Evidence is under runs/framework-sql in this worktree. Final performance samples meet the three SQL median targets in the bounded
configuration below. Affected-scope acceptance is recorded at the end.

## Baseline and timing

Fresh Debug build, pinned existing DuckDB 1.4.3 and resident PG17.4 deployment,
SF0.01 manifest 2a0aaac2c6d819345421727adf126065b7b3214e68cbbe4e94cc7bb20427d0c0,
AQE off, two single-slot loopback Workers, statement 180s, coordinator 180000ms,
frontend RPC 10000ms, telemetry enabled. Baseline executable/module are frozen in
artifacts/baseline. No 99-query run is authorized or performed here.

SQL request is the end-to-end measure. Coordinator phases partition its execute
call only. Frontend/Portal/Gateway/service timings nest inside SQL; control phase
sums overlap. Worker execute is cumulative attempt wall work; active interval union
includes input fetch/waits and uses single-host millisecond clocks. Neither the
unattributed control mask nor request minus Gateway is pure framework overhead.

Initial main SQL seconds Q93/Q01/Q14/Q64/Q88: .667666/1.259418/10.701022/6.917939/3.314619.
All exact result comparisons pass, complete task/counter coverage. Task counts
10/23/185/125/88 differ from pre-merge records; do not reuse old count assumptions.

## Checkpoint detail and scheduler completion notifications

Observation-only Q14: SQL 10.078466s, Stage 6.645203s; 555 publications and each
555 file/directory fsync observations. File fsync .016764363s, directory fsync
.000263866s; checkpoint read .769440579s, RemoteTask encode .123053503s, decode
.123484130s, write .730119128s. Sync nests inside write. File sync is not the major
cost on this machine/sample; no durability model change is justified by it.

A minimal compatible candidate notifies the scheduler after preparation, submit
and validation futures become ready. Notifications coalesce under their own mutex
and persist across the wait boundary; queued closures own the notification signal
through pool drain. Status RPCs retain the periodic poll so running tasks cannot
create a notification busy loop. Cancellation, Attempt state transitions, fences,
publication and recovery ordering are unchanged.

Focused immutable_file/master_control/coordinator_checkpoint: 3/3 pass. Additional
control assertions cover notification after future readiness for success and
exception. Trial Q14 8.596626s (Stage 4.977222s), Q88 3.404068s (Stage 2.446756s),
exact results and telemetry coverage pass. These single samples are diagnostic,
not the final interleaved median comparison; target not established.

## Frontend batch inference

Converter result targets now share a single call-owned decoded source set.
Every expression uses an independent copy of that source-only adapter, retaining
its original expression/depth/version scratch state and limits. All output type
fields are published only after the batch succeeds. No cross-query/Portal cache,
permissions change or unchecked binding entry point is introduced. Standalone
inference remains unchanged. pg_adapter passes including batch-vs-independent
DECIMAL type equality and failed-batch no-partial-output checks. Diagnostic trial
Q14 query_convert 1.129404s vs preceding trial 1.182892s; Q88 .254046s vs .292457s.
The SQL samples remain too variable for stable attribution.

## Immutable checkpoint bytes and live request ownership

Checkpoint publication writes its owned payload directly into the existing
immutable publisher's private inode, eliminating the preliminary .tmp source
write, reopen/copy and removal. The shared publisher still protects the inode,
fsyncs it, links without replacement, removes its staging name and fsyncs the
parent before returning. Payload/version/size/NUL checks and staging recovery
rules remain. immutable_file covers binary/empty bytes, collision and sync
observations; existing file-source and adoption tests still pass.

After checking its reservation, save_attempt_request independently decodes the
encoded request, publishes exactly those bytes, then returns private-construction
SavedAttemptRequest evidence. The scheduler's exact Attempt owns this object
through preparation and result selection. It cannot be constructed from an
unchecked request or borrow a caller's mutable expression. Live selection checks
the result against that independent request and retains hash/layout/path/identity,
invalidated-marker and immutable selection publication checks. Standalone
save_attempt_selection and all recovery replay continue to read/validate files.
This relies on the pre-existing exclusively owned query namespace/lease; arbitrary
external mutation of a live query's metadata is outside that ownership contract.
No file format, publication order, durability requirement or output authority is
changed. Request decode is moved before publication rather than dropped.

Focused master_control/immutable_file/coordinator_checkpoint: 3/3 pass; request
proof rejects wrong Attempt/path/hash, caller mutation cannot alter its definition,
and duplicate publication fails. Raw historical failures remain in logs.

## Completion progress refinement

Terminal status futures also notify after readiness; running/queued replies keep
the 5ms poll and do not notify into a busy loop. A managed acknowledged submit can
request status in the same turn. Managed DAG polling already waits for progress,
so its redundant 10ms post-poll sleep is removed; standalone drivers retain it.
A first implementation also advanced standalone submit/status together; the
master_control assertion "new tasks completed before dispatch" failed. Restricted
the change to managed control, preserving standalone turn boundaries; recheck
passes. Notification callback failures are best-effort hints, never failed tasks.

## Reservation ownership and impossible FIFO placement

Reservation publication now returns private-construction AttemptReservation after
the unchanged durable write succeeds. The owning Attempt can publish its request
without reading the reservation back. Arbitrary save_attempt_request still reads
and validates the reservation, then delegates to the same implementation. Wrong
Attempt and duplicate request publication reject. This retains reservation-only
crash high-water marks and all file formats/order/syncs. Focused control/checkpoint
2/2 pass (2.65s after the FIFO addition).

Q14 candidate traces still had 18,931-20,681 admission calls taking .786-1.388s.
FIFO previously constructed predecessor proofs before reserve_worker's final
candidate loop rejected every locally full/unavailable Worker. The same necessary
capacity condition now returns early in FIFO. A candidate with available local
capacity still uses the full predecessor and authoritative-ledger logic; this
cannot override reservations, priority or newly joined membership. Tests explicitly
reject full/unavailable candidates while preserving subsequent FIFO dispatch.

An initial interleaved candidate Q88 failed after transient cannot-connect errors
to both live Worker listeners; it hit the unchanged 180s statement timeout. All
four preceding SQL were correct. Kept paired-1-candidate logs, incomplete telemetry
and worker0-stall.sample.txt; excluded that failed query from valid performance
samples. No cause is established. A fresh full five-query diagnostic rerun passed.
Added errno to connection failure diagnostics without retry/timeout changes so a
recurrence is distinguishable; no claim that this fixes the connection failure.

## Renew running status without an extra control turn

First complete interleaved series (final-1/2/3, runtime df3b74d) established exact
results and complete telemetry for 30/30 requests. SQL median reductions were
Q14 38.93%, Q64 47.11%, Q88 25.23%; Q88 **未达到** 30% target. Baseline Q14 range
11.07-17.68s shows substantial host variability; Worker time must be reported.
These samples are retained, not relabeled as the final revised artifact.

Inspection of Q88 found a second polling turn: after consuming a running status,
the scheduler discarded the completed future and waited for another control tick
before launching its replacement. Managed control now renews that request in the
same turn when due. A per-Attempt next_status timestamp retains a minimum 5ms
between launches, including turns triggered by unrelated completion notifications.
No extra timeout budget, long-poll RPC, Worker change or scheduling authority is
introduced. Standalone driver ordering is unchanged. master_control passes,
including cancellation, blocked callbacks and stale-round result rejection.

## Reject full targets inside the atomic reservation section

Two uncontended v5 pairs bound any possible three-sample Q14 median improvement
below 30% (at most 28.85%), so that diagnostic series stopped; all samples and
concurrency invalidations remain. These are not final performance acceptance.

A trial advisory can_reserve preflight was rejected by cluster_registry's
"priority used a racy capacity probe" assertion. It was discarded, retaining
the existing no-independent-probe priority boundary and the original assertion.
The compatible alternative moves the existing occupied(target)>=slots rejection
before the predecessor scan, inside the SAME Registry critical section. Existing
reservation idempotency remains first; a non-full target still validates every
predecessor before committing. Membership, occupancy, priority and reservation
stay atomic; no new hook, racy skip condition or weaker authority is shipped.

## Final artifact alignment and descriptor ownership

Full acceptance relinked the PG module to include the connection errno diagnostic.
Earlier v2 measurements used the pre-relink module and are not final-artifact
evidence. Later concurrent-test measurements and the superseded ps-comm monitor
trial are retained but not used for the final comparison. The final v7 monitor
uses full argv, samples once a second, requires 20s without build/test processes
before each run, and invalidates the entire pair on interference. Pair 2 attempt 1
was interrupted/excluded for detected external test activity; its replacement pair
retains C/B ordering. No latency-based sample selection is used.

Publisher review replaced a conditional heap-owned input descriptor with stack
optional RAII, avoiding an allocation between opening the source and owning its
fd. Copy/publication/protection/sync ordering is unchanged. immutable_file passes;
this last runtime artifact is commit 2d7d47d. All final samples use that complete
Debug build and the same PG module that acceptance uses.

## 最终交错性能结果（runtime 2d7d47d）

基线 main `2197639`（含 `c6212e2`），候选 `2d7d47d`；后续提交只收尾文档。
两侧各三个有效样本，按 B/C、C/B、B/C 交错；每轮只执行 Q93、Q01、Q14、Q64、Q88。
每轮前相同的 20s 无构建/测试安静窗口不计入 SQL；运行中逐秒巡检未观测到并发构建/测试。
有干扰时保留原始输出并作废整对，不按耗时选择样本。
30/30 请求精确正确，计划字节、SQL 摘要、来源映射、结果类型和 Task 数相同；
逐任务计时与 Worker 前后计数器匹配，无 incarnation 变化、缺采或 dropped spans，
control coverage 总和等于 Stage window。制品、runner、helper 和 data manifest SHA-256 前后不变。

秒；中位数 [最小值, 最大值]。本配置下 Q14/Q64/Q88 的中位数目标均达到，Q93/Q01 无退化。

| SQL | main | candidate | 下降 | Task |
|---|---:|---:|---:|---:|
| Q93 | 0.709552 [0.603141, 0.754262] | 0.422743 [0.421269, 0.447835] | 40.42% | 10 |
| Q01 | 1.591911 [1.338326, 1.662580] | 0.667020 [0.623842, 0.696684] | 58.10% | 23 |
| Q14 | 11.901925 [9.802672, 13.083633] | 8.122098 [6.996304, 8.207796] | 31.76% | 185 |
| Q64 | 7.347703 [7.266363, 8.072403] | 4.758799 [4.216780, 5.227914] | 35.23% | 125 |
| Q88 | 4.351452 [3.508422, 4.768958] | 2.164557 [1.997751, 2.718204] | 50.26% | 88 |

主要阶段中位数（前→后，秒；嵌套/并行阶段不能相加）：

| SQL | Stage 墙钟 | Task prepare 累计 | Result checkpoint 累计 | Frontend query_convert | Worker execute 累计 | Worker 活跃并集 |
|---|---:|---:|---:|---:|---:|---:|
| Q93 | 0.427288→0.160373 | 0.091692→0.033051 | 0.072733→0.008986 | 0.051433→0.047571 | 0.123231→0.104071 | 0.150000→0.095000 |
| Q01 | 1.111456→0.280963 | 0.204470→0.053587 | 0.161056→0.017718 | 0.103086→0.102402 | 0.232293→0.124901 | 0.297000→0.136000 |
| Q14 | 8.218718→4.472964 | 1.374987→0.619203 | 1.213938→0.193311 | 1.297722→1.216388 | 2.347133→2.113630 | 3.049000→2.405000 |
| Q64 | 5.643597→3.252004 | 1.083233→0.432783 | 0.923657→0.133148 | 0.466911→0.199327 | 1.669234→1.382737 | 2.121000→1.768000 |
| Q88 | 3.152661→1.254265 | 0.667084→0.248824 | 0.582813→0.079757 | 0.298859→0.257622 | 0.687313→0.518827 | 1.069000→0.668000 |

收益集中在 Stage：私有持久请求/预留所有权省掉正常路径读回，直接字节发布省掉源文件重复写入与复制；
完成通知、状态同轮续发和取消重复等待减少控制轮次间空档，FIFO/账本避免无容量时无效的前序证明工作。
真实预留仍在原子优先级临界区内，未采用独立容量探测方案。前端批量推导复用 call-owned 来源解码，
每个表达式保留独立状态。Task/计划/恢复格式、SQL 工作、输出权威和 fsync 次数保持。

Q14 task_admission 从累计 1.000625s 降到 .215869s。Master planning 基本未变：
Q14 .665571→.661012s，Q64 .319719→.309529s，Q88 .153057→.153058s；Q14 前端转换仍约 1.216s。
Q14 最终 checkpoint read 为零表示私有所有权路径没有读回，不表示删除验证：
独立 request decode 中位 .121740s、encode .124506s；555 次发布，文件/目录 fsync 各 555 次，
file fsync .018006s、directory fsync .000241s；持久化模型和同步次数没有减少。

Worker execute 也下降，但它是任务 wall time，含读取、计算、校验、写出，并非纯 CPU 或 SQL 关键路径。
机器仍有普通应用/系统背景活动；不能把全部下降分配给某个局部改动，也不声称每项独立因果贡献。
剩余 control mask 0 包含 Worker、poll/锁等待和未计时操作，不能叫纯框架空耗。
本记录只证明 macOS ARM64、SF0.01、Debug、AQE off、同机双单槽 Worker 下的结果；
不证明生产规模、Linux、物理多机、Release 或 AQE-on 性能。

## 制品、原始记录与复现

- [完整中位数、范围和阶段表](../../runs/framework-sql/final-v7-comparison.md)。
- [逐样本、阶段、计划摘要、类型核对 JSON](../../runs/framework-sql/final-v7-comparison.json)。
- [完整命令、配置、运行顺序、进程巡检和冻结摘要](../../runs/framework-sql/final-v7-pair-metadata.json)。
- 原始目录 `runs/framework-sql/final-v7-N-SIDE-attempt-A/`；三个 accepted pair 有 `final-v7-N-SIDE` 链接。
  `telemetry/QUERY_ID/` 保留 AQE/control/Coordinator/Task/Gateway 计时及事件，另有 PG/Worker 日志、
  report/query-cycles、编译 BoundPlan 和精确比较输出。失败/干扰/被替换制品记录均未删除。
- 冻结运行程序和 PG module 在 `runs/framework-sql/artifacts/{baseline,candidate}/`；先前制品另存 before/版本目录。
- 首次旧候选 Q88 曾出现不能连接两名存活 Worker 后超时，原因仍未确定；原始故障保留。
  最终有效 30 请求无此故障，没有提高 timeout；此结果不构成该连接问题已修复的证明。

复现命令使用全新目录，复制冻结制品，执行相同的安静窗口、进程监控和交错顺序；不覆盖本次证据：

```sh
.deps/iceberg-tools/bin/python runs/framework-sql/reproduce.py \
  --output /ABSOLUTE/FRESH/OUTPUT
```

## 最终受影响范围验收

完整受影响选择为 42/73 已注册项（不是全仓库回归），命令/标签和排除理由见
`acceptance-selection.json`、`acceptance-preview.log`。首次 41/42 通过；LAG/LEAD 用例最终版本断言
错误地要求 v40。冻结 main 制品同样复现失败；main 运行源码已明确 LAG/LEAD v45，
因此仅将断言修正到精确 v45，单项复验通过（35.80s）。没有改运行时来匹配测试。
新增所有权测试起初将 column_id 误写 field_id 导致测试编译失败，已修正；不是环境故障或 SQL 失败。
独立 capacity probe 试验被原子优先级测试拒绝，已撤回，原测试断言保留。

最后 Registry guard 顺序和发布器条件 RAII 变化后，未变的 frontend/type/Worker-only 路径复用上述证据，
对新的准确测量制品另选 Master 全部受影响 core/integration、真实网络执行、六种 resume、typed recovery，
加 immutable_file，共 24 项。最终 **24/24 通过，148.57s**，见 `final-acceptance.log`；六种 resume 与 typed recovery 全部通过。
未运行 99 SQL、无关外部存储/Hudi/独立 metadata 全仓验收。
