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
service Worker {
  rpc ArchiveResult(.cspark.wire.ArchiveResultRequest) returns (.cspark.wire.ArchiveResultReply);
  rpc BroadcastLifecycle(.cspark.wire.BroadcastLifecycleRequest) returns (.cspark.wire.Ack);
  rpc ReadResult(.cspark.wire.ReadResultRequest) returns (.cspark.wire.FetchBatchResponse);
  rpc CloseResult(.cspark.wire.CloseWorkerResultRequest) returns (.cspark.wire.Ack);
  rpc SubmitDefinitionTask(.cspark.wire.DefinitionTaskRequest) returns (.cspark.wire.DefinitionTaskResponse);
  rpc SubmitTask(.cspark.wire.SubmitTaskRequest) returns (.cspark.wire.Ack);
  rpc TaskStatus(.cspark.wire.TaskRequest) returns (.cspark.wire.RemoteStatus);
  rpc CancelTask(.cspark.wire.TaskRequest) returns (.cspark.wire.Ack);
  rpc CloseQuery(.cspark.wire.QueryRequest) returns (.cspark.wire.Ack);
  rpc Capacity(.cspark.wire.WorkerSession) returns (.cspark.wire.WorkerCapacity);
  rpc Inventory(.cspark.wire.WorkerSession) returns (.cspark.wire.WorkerInventory);
  rpc Resources(.cspark.wire.WorkerSession) returns (.cspark.wire.WorkerResourceStatus);
  rpc ConfigureResources(.cspark.wire.ConfigureResourcesRequest) returns (.cspark.wire.WorkerResourceStatus);
  rpc FetchTaskResult(.cspark.wire.TaskRequest) returns (.cspark.wire.TaskResultMetadata);
  rpc OutputMetadata(.cspark.wire.OutputMetadataRequest) returns (.cspark.wire.OutputMetadataResponse);
  rpc RetainResult(.cspark.wire.RetainResultRequest) returns (.cspark.wire.Ack);
  rpc RenewResult(.cspark.wire.ResultLeaseRequest) returns (.cspark.wire.Ack);
  rpc ReleaseResult(.cspark.wire.ResultLeaseRequest) returns (.cspark.wire.Ack);
  rpc RenewResults(.cspark.wire.ResultLeaseRequest) returns (.cspark.wire.Ack);
  rpc ReleaseResults(.cspark.wire.ResultLeaseRequest) returns (.cspark.wire.Ack);
}

