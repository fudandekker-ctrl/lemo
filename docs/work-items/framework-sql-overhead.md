# SQL framework overhead: current-main continuation

Baseline main is 2197639, containing c6212e2 and the trace-timing series. Local
branch codex/sql-framework-overhead is based on this merge, not on the old source
branch. Evidence is under runs/framework-sql in this worktree. This is an ongoing
measurement record; no final speedup or completed acceptance is claimed yet.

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
