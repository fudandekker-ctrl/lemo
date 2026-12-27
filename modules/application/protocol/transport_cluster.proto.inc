message ResultCatalogLocation { string endpoint = 1; string root_sha256 = 2; }
service Cluster {
  rpc ProjectFrontend(.lemo.wire.FrontendProjection) returns (.lemo.wire.FrontendProjection);
  rpc ResultCatalog(.lemo.wire.Empty) returns (.lemo.wire.ResultCatalogLocation);
  rpc CheckShuffleOutput(.lemo.wire.ShuffleBlockIdentity) returns (.lemo.wire.ShuffleOutputStatus);
  rpc ShuffleMetadata(.lemo.wire.ShuffleMetadataRequest) returns (.lemo.wire.ShuffleMetadataPage);
  rpc DescribeNative(.lemo.wire.NativeDescribeRequest) returns (.lemo.wire.NativeDescribeResponse);
  rpc ExplainPlan(.lemo.wire.PlanExplanationRequest) returns (.lemo.wire.PlanExplanationResponse);
  rpc SubmitPlan(.lemo.wire.SubmitPlanRequest) returns (.lemo.wire.QuerySubmission);
  rpc SubmitCursorPlan(.lemo.wire.SubmitPlanRequest) returns (.lemo.wire.QuerySubmission);
  rpc SubmitWritePlan(.lemo.wire.SubmitWritePlanRequest) returns (.lemo.wire.QuerySubmission);
  rpc QueryStatus(.lemo.wire.QueryId) returns (.lemo.wire.QueryStatus);
  rpc WaitQuery(.lemo.wire.WaitQueryRequest) returns (.lemo.wire.QueryStatus);
  rpc QueryArtifact(.lemo.wire.QueryId) returns (.lemo.wire.QueryArtifact);
  rpc CancelQuery(.lemo.wire.QueryId) returns (.lemo.wire.Ack);
  rpc ReleaseQuery(.lemo.wire.QueryId) returns (.lemo.wire.Ack);
  rpc LookupWriteReceipt(.lemo.wire.WriteReceiptRequest) returns (.lemo.wire.WriteReceiptResponse);
  rpc SchemaControl(.lemo.wire.SchemaControlRequest) returns (.lemo.wire.SchemaControlResponse);
  rpc ReadContext(.lemo.wire.ReadContextRequest) returns (.lemo.wire.ReadContextResponse);
  rpc OpenResult(.lemo.wire.OpenResultRequest) returns (.lemo.wire.ResultDescriptor);
  rpc FetchBatch(.lemo.wire.FetchBatchRequest) returns (.lemo.wire.FetchBatchResponse);
  rpc CloseResult(.lemo.wire.CloseResultRequest) returns (.lemo.wire.Ack);
  rpc WriteResult(.lemo.wire.QueryId) returns (.lemo.wire.WriteResult);
  rpc Diagnostics(.lemo.wire.Empty) returns (.lemo.wire.DiagnosticResponse);
  rpc Sources(.lemo.wire.Empty) returns (.lemo.wire.SourcesResponse);
  rpc Observe(.lemo.wire.Empty) returns (.lemo.wire.ObservationsResponse);
  rpc RegisterWorker(.lemo.wire.WorkerRegistrationRequest) returns (.lemo.wire.WorkerRegistrationResponse);
  rpc Heartbeat(.lemo.wire.HeartbeatRequest) returns (.lemo.wire.Ack);
  rpc HeartbeatReport(.lemo.wire.HeartbeatReportRequest) returns (.lemo.wire.Ack);
  rpc TaskStatusUpdates(.lemo.wire.TaskStatusUpdatesRequest) returns (.lemo.wire.Ack);
  rpc DrainWorker(.lemo.wire.DrainWorkerRequest) returns (.lemo.wire.Ack);
  rpc Members(.lemo.wire.Empty) returns (.lemo.wire.MembersResponse);
}

