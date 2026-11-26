service Transport {
  rpc Health(.cspark.wire.Empty) returns (.cspark.wire.HealthResponse);
  rpc Stats(.cspark.wire.Empty) returns (.cspark.wire.TransportStats);
  rpc ProcessInfo(.cspark.wire.Empty) returns (.cspark.wire.ProcessInfoResponse);
  rpc Download(.cspark.wire.ArtifactRequest) returns (stream .cspark.wire.ArtifactChunk);
  rpc DownloadBatch(.cspark.wire.ArtifactBatchRequest) returns (stream .cspark.wire.ArtifactBatchChunk);
}
message HealthResponse { string incarnation = 1; }
message TransportStats { uint64 files_sent = 1; uint64 bytes_sent = 2; uint64 executions = 3; }
message ProcessInfoResponse { uint64 pid = 1; string incarnation = 2; string logging_status = 3; }
message ArtifactRequest { string key = 1; uint64 expected_bytes = 2; }
message ArtifactChunk { bytes data = 1; }
// At most two logical artifacts and 1 MiB total. Each slot has exactly one end.
message ArtifactBatchRequest { repeated ArtifactRequest artifacts = 1; }
message ArtifactBatchChunk {
  uint32 slot = 1;
  bytes data = 2;
  bool end = 3;
  int32 status_code = 4;
  string error = 5;
}

// Business operations use generated request/response types, not command envelopes.
message Empty {}
