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
