// Projection v3 admits authenticated direct projections and single-key groups.
// Peers negotiate an exact match before submission. The payload contains
// DuckDB's bound LP. Grouping and output roles are inferred independently.
// The Master retains the source binding. No file list or SQL is accepted.
message ProjectionHello { uint32 version = 1; string engine = 2; uint32 partitions = 3; bytes nonce = 4; bytes tag = 5; }
message ProjectionGrant { uint32 version = 1; bytes ticket = 2; uint32 ttl_seconds = 3; bytes tag = 4; }
message ProjectionPayload { string alias = 1; repeated ColumnField output = 2; bytes environment = 3; bytes logical_plan = 4; }
message SignedProjection { bytes ticket = 1; bytes payload = 2; bytes tag = 3; }
message SubmitPlanRequest { reserved 1; reserved "request_id"; uint32 partitions = 2; string principal = 3; NativeQuery plan = 4; uint32 submission_version = 6; SignedProjection projection = 7; }
message SubmitWritePlanRequest { reserved 1; reserved "request_id"; uint32 partitions = 2; string principal = 3; NativeQuery query = 4; SourceBinding target = 5; uint32 submission_version = 6; string operation_id = 7; repeated sint64 overwrite_partitions = 8; MetadataIntegerEquality cow_delete = 9; bool pg_receipt = 10; repeated string rewrite_files = 11; optional sint64 rewrite_partition = 12; NativeQuery overwrite_scope = 13; repeated string import_files = 14; bool preserve_import_file = 15; }
message QuerySubmission { string query_id = 1; }
message QueryId { string request_id = 1; reserved 2; reserved "download_partition"; }
message WaitQueryRequest { string request_id = 1; uint32 wait_ms = 2; }
// Independent saved/analysis codecs remain bounded values, never command dispatch.
message NativeDescribeRequest { string principal = 1; bytes analysis = 2; }
message NativeDescribeResponse { bytes result = 1; ResultError error = 2; }
message PlanExplanationRequest { string principal = 1; uint32 partitions = 2; bytes plan = 3; SignedProjection projection = 4; }
message PlanExplanationResponse { string description = 1; ResultError error = 2; }
message ReadContextRequest { string principal = 1; repeated string sources = 2; ProjectionHello projection = 3; }
message ReadContextResponse { repeated SourceBinding bindings = 1; ProjectionGrant projection = 2; }
message QueryStatus { string id = 1; string state = 2; string phase = 3; string sqlstate = 4; string message = 5; }
message QueryArtifact { string state = 1; string detail = 2; string key = 3; uint64 bytes = 4; string sha256 = 5; bool sealed_empty = 6; ResultDescriptor empty_result = 7; reserved 8, 9; reserved "partition_count", "partition"; }
message WriteReceiptRequest { string operation = 1; string principal = 2; }
message WriteReceiptResponse { string state = 1; WriteResult receipt = 2; ResultError error = 3; }
message WriteResult { string operation = 1; string table_id = 2; string metadata = 3; uint64 rows = 4; int64 revision = 5; }
message ResultLimits { uint32 rows = 1; uint32 bytes = 2; }
message ResultDescriptor { string token = 1; repeated ColumnField schema = 2; ResultLimits limits = 3; }
message ResultCell { optional bytes value = 1; }
message ResultRow { repeated ResultCell cells = 1; }
message ResultBatch { uint64 sequence = 1; uint32 columns = 2; bool end = 3; repeated ResultRow rows = 4;
  // One encoded ResultRow, split across consecutive replayable batches.
  bytes row_fragment = 5; uint32 row_offset = 6; uint32 row_size = 7; }
message ResultError { string sqlstate = 1; string message = 2; }
message FetchBatchResponse { uint64 sequence = 1; oneof result { ResultBatch batch = 2; bool pending = 3; ResultError error = 4; } }
message OpenResultRequest { string request_id = 1; string cursor_id = 2; ResultLimits limits = 3; }
message FetchBatchRequest { string request_id = 1; string cursor_id = 2; uint64 sequence = 3; }
message CloseResultRequest { string request_id = 1; string cursor_id = 2; uint32 retain_ms = 3; }
message DiagnosticResponse { string text = 1; }
message SourceMapping { string source = 1; string endpoint = 2; string table = 3; }
message SourcesResponse { repeated SourceMapping sources = 1; }
message QueryObservation { string id = 1; string state = 2; string phase = 3; uint64 created_ms = 4; uint64 started_ms = 5; uint64 finished_ms = 6; string detail = 7; string execution_plan = 8; string events = 9; reserved 10; reserved "coordinator_timings"; string stage_statistics = 11; reserved 12; reserved "task_timings"; CompactionObservation compaction = 13; }
message CompactionObservation {
  bool automatic = 1;
  string source = 2;
  string operation_id = 3;
  uint32 input_files = 4;
}
message CompactionMonitor {
  string mode = 1;
  bool enabled = 2;
  optional uint64 selector_pid = 3;
  uint32 queued = 4;
  uint32 running = 5;
  uint64 reserved_slots = 6;
  uint64 slot_limit = 7;
  optional uint64 pending_tables = 8;
}
message ObservationsResponse { uint64 observed_at_ms = 1; repeated QueryObservation queries = 2; CompactionMonitor compaction = 3; }
