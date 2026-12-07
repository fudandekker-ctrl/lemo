message ConfigureResourcesRequest { string incarnation = 1; uint64 expected_revision = 2; string request_id = 3; WorkerResourceConfig config = 4; }
message OutputMetadataRequest { string incarnation = 1; ResultManifest result = 2; }
message OutputMetadataResponse { repeated string sha256 = 1; }
message TaskResultMetadata {
  ResultManifest result = 1;
  repeated string sha256 = 2;
  uint64 observation_sequence = 3;
  bool use_legacy = 4;
}
message RetainResultRequest { string incarnation = 1; ResultManifest result = 2; uint32 output = 3; string sha256 = 4; uint32 lease_ms = 5; }
message ResultLeaseRequest { string incarnation = 1; string key = 2; string query_id = 3; uint32 lease_ms = 4; }
message HdfsCandidateRecord {
  uint32 version = 1; string uri = 2; string query_id = 3;
  uint64 bytes = 4; uint32 ownership = 5; // 0 not owned, 1 uncertain, 2 confirmed.
}
// Durable result metadata only; never contains SQL rows or Task computation.
message ArchivedResultRecord {
  string key = 1; string query_id = 2; string uri = 3; uint64 bytes = 4;
  string sha256 = 5; uint64 expires_at_ms = 6; string worker_id = 7;
  string manifest_sha256 = 8; bool pending_publication = 9; bool confirmed = 10;
}
message ArchiveResultRequest {
  string incarnation = 1; string key = 2; uint64 expires_at_ms = 3; bool discard = 4;
}
message ArchiveResultReply { ArchivedResultRecord record = 1; }
message StoredQueryFile {
  TaskIdentity identity = 1; uint32 output = 2; Endpoint owner = 3;
  string incarnation = 4; string key = 5; uint64 bytes = 6; string sha256 = 7; string worker_id = 8;
}
message StoredQueryResult {
  uint32 version = 1; string query_id = 2; string principal = 3;
  ResultDescriptor result_descriptor = 4; repeated StoredQueryFile files = 5;
  uint64 created_ms = 6; uint64 finished_ms = 7; uint64 expires_at_ms = 8;
  uint64 bytes = 9; string sha256 = 10; bool committed = 11; string storage_root = 12; bool sealed_empty = 13;
}
message ReadResultRequest { string incarnation = 1; string key = 2; string cursor_id = 3; uint64 sequence = 4; ResultDescriptor descriptor = 5; }
message CloseWorkerResultRequest { string incarnation = 1; string key = 2; string cursor_id = 3; }
message BroadcastLifecycleRequest {
  string incarnation = 1;
  string query_id = 2;
  string id = 3;
  string version = 4;
  bool destroy = 5;
}
message CacheControlRequest {
  enum Action { UNSPECIFIED = 0; REGISTER = 1; PUBLISH = 2; INVALIDATE = 3; RELEASE = 4; }
  string incarnation = 1;
  string registration = 2;
  Action action = 3;
  uint64 cache_id = 4;
  uint64 partition_version = 5;
  uint32 partition = 6;
  uint32 partition_count = 7;
  uint64 bytes = 8;
  TaskIdentity attempt = 9;
  uint32 output_port = 10;
  uint32 output_partition = 11;
  string sha256 = 12;
  uint64 registration_epoch = 13;
  bool terminal_rejection = 14;
}
message CacheControlReply { string state = 1; string artifact_key = 2; uint64 registration_epoch = 3; }
service Worker {
  rpc ControlCache(.lemo.wire.CacheControlRequest) returns (.lemo.wire.CacheControlReply);
  rpc ArchiveResult(.lemo.wire.ArchiveResultRequest) returns (.lemo.wire.ArchiveResultReply);
  rpc BroadcastLifecycle(.lemo.wire.BroadcastLifecycleRequest) returns (.lemo.wire.Ack);
  rpc ReadResult(.lemo.wire.ReadResultRequest) returns (.lemo.wire.FetchBatchResponse);
  rpc CloseResult(.lemo.wire.CloseWorkerResultRequest) returns (.lemo.wire.Ack);
  rpc SubmitDefinitionTask(.lemo.wire.DefinitionTaskRequest) returns (.lemo.wire.DefinitionTaskResponse);
  rpc SubmitTask(.lemo.wire.SubmitTaskRequest) returns (.lemo.wire.Ack);
  rpc TaskStatus(.lemo.wire.TaskRequest) returns (.lemo.wire.RemoteStatus);
  rpc CancelTask(.lemo.wire.TaskRequest) returns (.lemo.wire.Ack);
  rpc CloseQuery(.lemo.wire.QueryRequest) returns (.lemo.wire.Ack);
  rpc Capacity(.lemo.wire.WorkerSession) returns (.lemo.wire.WorkerCapacity);
  rpc Inventory(.lemo.wire.WorkerSession) returns (.lemo.wire.WorkerInventory);
  rpc Resources(.lemo.wire.WorkerSession) returns (.lemo.wire.WorkerResourceStatus);
  rpc ConfigureResources(.lemo.wire.ConfigureResourcesRequest) returns (.lemo.wire.WorkerResourceStatus);
  rpc FetchTaskResult(.lemo.wire.TaskRequest) returns (.lemo.wire.TaskResultMetadata);
  rpc OutputMetadata(.lemo.wire.OutputMetadataRequest) returns (.lemo.wire.OutputMetadataResponse);
  rpc RetainResult(.lemo.wire.RetainResultRequest) returns (.lemo.wire.Ack);
  rpc RenewResult(.lemo.wire.ResultLeaseRequest) returns (.lemo.wire.Ack);
  rpc ReleaseResult(.lemo.wire.ResultLeaseRequest) returns (.lemo.wire.Ack);
  rpc RenewResults(.lemo.wire.ResultLeaseRequest) returns (.lemo.wire.Ack);
  rpc ReleaseResults(.lemo.wire.ResultLeaseRequest) returns (.lemo.wire.Ack);
}

