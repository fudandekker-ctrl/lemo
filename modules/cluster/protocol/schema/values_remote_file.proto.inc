message RemoteFile {
  Endpoint owner = 1;
  string key = 2;
  uint64 bytes = 3;
  Endpoint fallback = 4;
  string fallback_key = 5;
  InputOriginValue origin = 6;
  repeated uint64 parquet_parts = 7;
  uint32 shuffle_format = 8;
}
message InputDigest {
  uint32 index = 1;
  string sha256 = 2;
}
message AttemptLogContext {
  string request_id = 1;
  uint64 stage_round = 2;
  string master_session = 3;
}
message BroadcastBlock {
  uint32 input = 1;
  TaskIdentity producer = 2;
  string incarnation = 3;
  uint32 port = 4;
  uint32 partition = 5;
}
message BroadcastObject {
  string id = 1;
  string version = 2;
  repeated ColumnField schema = 3;
  repeated BroadcastBlock blocks = 4;
  uint32 port = 5;
  repeated BroadcastBlock empty_blocks = 6;
}
message ShuffleOutputCheck {
  uint32 input = 1;
  Endpoint tracker = 2;
  ShuffleBlockIdentity block = 3;
}
message RemoteTask {
  TaskSpec spec = 1;
  repeated RemoteFile files = 2;
  reserved 3;
  reserved "publication";
  string registration = 4;
  reserved 5;
  reserved "native_write";
  repeated InputDigest broadcast_inputs = 6;
  repeated InputDigest input_sha256 = 7;
  // Advisory only; absent on older senders. Not part of canonical replay.
  AttemptLogContext log_context = 8;
  repeated BroadcastObject broadcasts = 9;
  // Bounded canonical scan preparation references; absent preserves Remote10.
  bytes scan_keys = 10;
  repeated RemoteShuffleRead shuffle_reads = 11;
  repeated ShuffleOutputCheck input_checks = 12;
}
message RemoteShuffleRead {
  uint32 input = 1;
  Endpoint tracker = 2;
  string snapshot = 3;
  uint32 stage = 4;
  uint32 port = 5;
  uint32 exchange = 6;
  uint32 map_begin = 7;
  uint32 map_end = 8;
  uint32 bucket_begin = 9;
  uint32 bucket_end = 10;
  bool broadcast = 11;
}
message ShuffleBlockIdentity {
  TaskIdentity producer = 1;
  string incarnation = 2;
  uint32 port = 3;
  uint32 bucket = 4;
  string snapshot = 5;
}
message ShuffleBlockMetadata {
  ShuffleBlockIdentity identity = 1;
  RemoteFile file = 2;
  string sha256 = 3;
  bool empty = 4;
}
message BroadcastInputMetadata {
  RemoteTask fields = 1;
  repeated uint32 indices = 2;
}
message EngineDiagnostic {
  string engine = 1;
  string version = 2;
  enum Phase { UNSPECIFIED = 0; PREPARE = 1; PENDING = 2; EXECUTE = 3; FETCH = 4; }
  Phase phase = 3;
  optional uint32 code = 4;
}
message TaskFailure {
  enum Category { UNSPECIFIED = 0; EXECUTION = 1; FETCH = 2; INFRASTRUCTURE = 3; }
  Category category = 1;
  string message = 2;
  optional uint32 input = 3;
  EngineDiagnostic engine = 4;
  ShuffleBlockIdentity shuffle = 5;
}
message RemoteStatus {
  string state = 1;
  uint64 executions = 2;
  reserved 3, 5;
  reserved "detail", "failed_input";
  ResultManifest result = 4;
  uint64 observation_sequence = 6;
  TaskFailure failure = 7;
  string cancellation_reason = 8;
}
message WorkerResourceConfig {
  string mode = 1;
  uint32 slots = 2;
  uint64 threads = 3;
  uint64 memory_bytes = 4;
  optional uint64 max_temp_bytes = 5;
  bool process_partial = 6;
}
message WorkerResourceStatus {
  uint64 revision = 1;
  uint64 target_revision = 2;
  uint64 confirmed_revision = 3;
  string state = 4;
  string request_id = 5;
  string error = 6;
  WorkerResourceConfig effective = 7;
  WorkerResourceConfig target = 8;
}
message WorkerCapacity {
  uint32 slots = 1;
  uint32 running = 2;
  uint32 queued = 3;
}
message WorkerInventory {
  string worker_id = 1;
  string duckdb_version = 2;
  uint32 task_protocol = 3;
  uint32 remote_protocol = 4;
  string hash_semantics = 5;
  uint32 slots = 6;
  uint64 threads = 7;
  uint64 memory_bytes = 8;
  repeated string active_attempts = 9;
  uint64 resource_revision = 10;
  bool resource_ready = 11;
  WorkerResourceConfig resource_config = 12;
  uint32 result_lease_protocol = 13;
  uint32 task_status_protocol = 14;
  uint64 snapshot_sequence = 15;
  uint32 registration_protocol = 16;
  string installed_registration = 17;
  bool registration_ready = 18;
  uint32 retiring_attempts = 19;
  uint32 scan_preparation_protocol = 20;
  uint32 task_result_protocol = 21;
  uint32 task_definition_protocol = 22;
  uint32 broadcast_metadata_protocol = 23;
  uint32 result_archive_protocol = 24;
  string root_lock_identity = 25;
  string previous_incarnation = 26;
  string boot_sequence_id = 27;
  uint64 boot_generation = 28;
  string result_root_sha256 = 29; // Empty for local storage.
}
message TaskStatusUpdate {
  string trace_parent = 4; // Diagnostic link to the submitting server span.
  uint64 sequence = 1;
  TaskIdentity identity = 2;
  string state = 3;
}
