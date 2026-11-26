service Cluster {
  rpc ShuffleMetadata(.cspark.wire.ShuffleMetadataRequest) returns (.cspark.wire.ShuffleMetadataPage);
  rpc DescribeNative(.cspark.wire.NativeDescribeRequest) returns (.cspark.wire.NativeDescribeResponse);
  rpc ExplainPlan(.cspark.wire.PlanExplanationRequest) returns (.cspark.wire.PlanExplanationResponse);
  rpc SubmitPlan(.cspark.wire.SubmitPlanRequest) returns (.cspark.wire.QuerySubmission);
  rpc SubmitCursorPlan(.cspark.wire.SubmitPlanRequest) returns (.cspark.wire.QuerySubmission);
  rpc SubmitWritePlan(.cspark.wire.SubmitWritePlanRequest) returns (.cspark.wire.QuerySubmission);
  rpc QueryStatus(.cspark.wire.QueryId) returns (.cspark.wire.QueryStatus);
  rpc WaitQuery(.cspark.wire.WaitQueryRequest) returns (.cspark.wire.QueryStatus);
  rpc QueryArtifact(.cspark.wire.QueryId) returns (.cspark.wire.QueryArtifact);
  rpc CancelQuery(.cspark.wire.QueryId) returns (.cspark.wire.Ack);
  rpc ReleaseQuery(.cspark.wire.QueryId) returns (.cspark.wire.Ack);
  rpc LookupWriteReceipt(.cspark.wire.WriteReceiptRequest) returns (.cspark.wire.WriteReceiptResponse);
  rpc SchemaControl(.cspark.wire.SchemaControlRequest) returns (.cspark.wire.SchemaControlResponse);
  rpc ReadContext(.cspark.wire.ReadContextRequest) returns (.cspark.wire.ReadContextResponse);
  rpc OpenResult(.cspark.wire.OpenResultRequest) returns (.cspark.wire.ResultDescriptor);
  rpc FetchBatch(.cspark.wire.FetchBatchRequest) returns (.cspark.wire.FetchBatchResponse);
  rpc CloseResult(.cspark.wire.CloseResultRequest) returns (.cspark.wire.Ack);
  rpc WriteResult(.cspark.wire.QueryId) returns (.cspark.wire.WriteResult);
  rpc Diagnostics(.cspark.wire.Empty) returns (.cspark.wire.DiagnosticResponse);
  rpc Sources(.cspark.wire.Empty) returns (.cspark.wire.SourcesResponse);
  rpc Observe(.cspark.wire.Empty) returns (.cspark.wire.ObservationsResponse);
  rpc RegisterWorker(.cspark.wire.WorkerRegistrationRequest) returns (.cspark.wire.WorkerRegistrationResponse);
  rpc Heartbeat(.cspark.wire.HeartbeatRequest) returns (.cspark.wire.Ack);
  rpc HeartbeatReport(.cspark.wire.HeartbeatReportRequest) returns (.cspark.wire.Ack);
  rpc TaskStatusUpdates(.cspark.wire.TaskStatusUpdatesRequest) returns (.cspark.wire.Ack);
  rpc DrainWorker(.cspark.wire.DrainWorkerRequest) returns (.cspark.wire.Ack);
  rpc Members(.cspark.wire.Empty) returns (.cspark.wire.MembersResponse);
}

