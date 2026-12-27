message CatalogCommit { string request_id = 1; string table_id = 2; string name = 3; int64 expected_revision = 4; string metadata_uri = 5; repeated ColumnField schema = 6; }
message CatalogSnapshot { string table_id = 1; string name = 2; int64 revision = 3; string metadata_uri = 4; repeated ColumnField schema = 5; }
message PublishedFile { string uri = 1; int64 bytes = 2; string sha256 = 3; }
message ReferenceIndex { repeated string roots = 1; repeated PublishedFile groups = 2; }
enum WriteStateValue { WRITE_PREPARED = 0; WRITE_COMMITTED = 1; WRITE_ABORTED = 2; }
message CatalogState { optional WriteStateValue state = 1; }
message CatalogSnapshotResponse { CatalogSnapshot snapshot = 1; }
message CatalogWriteRequestResponse { CatalogCommit request = 1; }
message CatalogId { string request_id = 1; }
message RebaseWriteRequest { CatalogCommit previous = 1; CatalogCommit next = 2; }
message CatalogFileList { string request_id = 1; repeated string uris = 2; }
message CatalogPublishedFile { string request_id = 1; PublishedFile file = 2; }
message PublishedFilesResponse { repeated PublishedFile files = 1; }
message StringListResponse { repeated string values = 1; }
message RegisterReferenceGroupRequest { string request_id = 1; PublishedFile object = 2; repeated string leaves = 3; }
message ReferenceGroupRequest { string table_id = 1; PublishedFile object = 2; }
message BoolResponse { bool value = 1; }
message SealReferenceGroupsRequest { string request_id = 1; repeated string roots = 2; repeated PublishedFile groups = 3; }
message ReferenceIndexResponse { ReferenceIndex index = 1; }
message CatalogRevisionRequest { string table_id = 1; int64 revision = 2; }
message BackfillReferencesRequest { string table_id = 1; int64 revision = 2; string metadata_uri = 3; repeated string uris = 4; }
message CatalogLoadRequest { string name = 1; optional int64 revision = 2; }
service Catalog {
  rpc BeginWrite(.lemo.wire.CatalogCommit) returns (.lemo.wire.CatalogState);
  rpc RebaseWrite(.lemo.wire.RebaseWriteRequest) returns (.lemo.wire.CatalogState);
  rpc WriteRequest(.lemo.wire.CatalogId) returns (.lemo.wire.CatalogWriteRequestResponse);
  rpc AbortWrite(.lemo.wire.CatalogId) returns (.lemo.wire.CatalogState);
  rpc AbortWriteRequest(.lemo.wire.CatalogCommit) returns (.lemo.wire.CatalogState);
  rpc WriteState(.lemo.wire.CatalogId) returns (.lemo.wire.CatalogState);
  rpc ReserveFiles(.lemo.wire.CatalogFileList) returns (.lemo.wire.Empty);
  rpc OwnedFiles(.lemo.wire.CatalogId) returns (.lemo.wire.StringListResponse);
  rpc RecordPublishedFile(.lemo.wire.CatalogPublishedFile) returns (.lemo.wire.Empty);
  rpc PublishedFiles(.lemo.wire.CatalogId) returns (.lemo.wire.PublishedFilesResponse);
  rpc SealReferences(.lemo.wire.CatalogFileList) returns (.lemo.wire.Empty);
  rpc RegisterReferenceGroup(.lemo.wire.RegisterReferenceGroupRequest) returns (.lemo.wire.Empty);
  rpc ReferenceGroupRegistered(.lemo.wire.ReferenceGroupRequest) returns (.lemo.wire.BoolResponse);
  rpc SealReferenceGroups(.lemo.wire.SealReferenceGroupsRequest) returns (.lemo.wire.Empty);
  rpc ReferenceIndex(.lemo.wire.CatalogId) returns (.lemo.wire.ReferenceIndexResponse);
  rpc SnapshotReferenceIndex(.lemo.wire.CatalogRevisionRequest) returns (.lemo.wire.ReferenceIndexResponse);
  rpc BackfillReferences(.lemo.wire.BackfillReferencesRequest) returns (.lemo.wire.Empty);
  rpc FenceOrphanFiles(.lemo.wire.CatalogId) returns (.lemo.wire.PublishedFilesResponse);
  rpc Commit(.lemo.wire.CatalogCommit) returns (.lemo.wire.CatalogSnapshotResponse);
  rpc Load(.lemo.wire.CatalogLoadRequest) returns (.lemo.wire.CatalogSnapshotResponse);
  rpc Committed(.lemo.wire.CatalogId) returns (.lemo.wire.CatalogSnapshotResponse);
}

message MetadataTable {
  string catalog = 1;
  string ns = 2;
  string name = 3;
}
message MetadataCatalog {
  string id = 1;
  string name = 2;
  string type = 3;
  string warehouse = 4;
  int64 configuration_version = 5;
  bool managed = 6;
}
message MetadataNamespace {
  string catalog = 1;
  string name = 2;
  map<string,string> properties = 3;
}
message MetadataTableInfo {
  MetadataTable table = 1;
  string table_id = 2;
  string format = 3;
  string ownership = 4;
  string metadata = 5;
  string location = 6;
  int64 revision = 7;
  int64 snapshot = 8;
  int32 schema_id = 9;
  repeated ColumnField schema = 10;
  repeated ColumnField storage_schema = 11;
}
message MetadataPartitionField {
  int32 source_id = 1;
  int32 field_id = 2;
  string name = 3;
  string transform = 4;
}
message MetadataPartitionSpec {
  int32 spec_id = 1;
  repeated MetadataPartitionField fields = 2;
}
message MetadataLayout {
  int32 default_spec_id = 1;
  repeated MetadataPartitionSpec specs = 2;
}
message MetadataCatalogDescription {
  MetadataCatalog catalog = 1;
  string kind = 2;
  repeated string capabilities = 3;
}
message MetadataTableDescription {
  MetadataTableInfo table = 1;
  string source_identity = 2;
  string definition_version = 3;
  MetadataLayout layout = 4;
  repeated string capabilities = 5;
}
message MetadataColumnSummary {
  uint32 field_id = 1;
  optional uint64 null_count = 2;
  optional sint64 minimum = 3;
  optional sint64 maximum = 4;
}
message MetadataRead {
  MetadataTable table = 1;
  string transaction_id = 2;
  string table_id = 3;
  string metadata = 4;
  int64 snapshot = 5;
  int64 revision = 6;
  int32 schema_id = 7;
  repeated ColumnField schema = 8;
  repeated string files = 9;
  optional uint64 deleted_rows = 10;
  // Present only when BeginReadTransaction granted a snapshot-only read.
  string pinned_iceberg_uuid = 11;
  repeated ColumnField storage_schema = 12;
  // Optional sum of record counts for exactly the returned file occurrences.
  optional uint64 selected_file_rows = 13;
  repeated uint64 file_bytes = 14;
  // BeginReadTransaction reply only. False or absent requires normal lookup.
  bool whole_table_ndv_absent = 15;
  // BeginReadTransaction reply only. Absent means unknown.
  repeated MetadataColumnSummary manifest_columns = 16;
}
// Trusted whole-table BIGINT approx_count_distinct on a pinned managed read.
message MetadataNdvPlan {
  MetadataRead input = 1;
  string version = 2;
  bool enabled = 3;
  uint64 max_rows = 4;
  uint64 max_files = 5;
  repeated uint32 key_fields = 6;
  repeated uint32 other_fields = 7;
}
message MetadataNdvDecision {
  enum Reason {
    UNSPECIFIED = 0;
    DISABLED = 1;
    CANCELLED = 2;
    INVALID_INPUT = 3;
    EMPTY = 4;
    ROW_BUDGET = 5;
    FILE_BUDGET = 6;
    NO_ELIGIBLE_FIELD = 7;
    CACHED = 8;
    UNUSABLE_CACHE = 9;
    COLLECT = 10;
  }
  Reason reason = 1;
  uint32 field_id = 2;
}
// Read-only estimates for one complete, pinned input. Missing columns
// are omitted. An invalidated pin invalidates the entire batch.
message MetadataNdvLookup {
  MetadataRead input = 1;
  string version = 2;
  repeated uint32 fields = 3;
  optional uint32 file_field = 4; // One of fields, for the complete pinned file list.
}
message MetadataNdvBatch {
  message Column {
    uint32 field_id = 1;
    optional uint64 non_null = 2;
    optional uint64 estimate = 3;
  }
  bool current = 1;
  repeated Column columns = 2;
  message File {
    optional uint64 rows = 1;
    optional uint64 non_null = 2;
    optional uint64 estimate = 3;
    bool unusable = 4;
    bool refill_hll_p10 = 6; // Only a sketch-aware service can request a refill.
    bytes hll_p10 = 5; // DuckDB precision 10, 1024 registers or absent.
  }
  repeated File files = 3; // Same order as input.files, all or none.
}
message MetadataNdvPublication {
  MetadataRead input = 1;
  string version = 2;
  uint32 field_id = 3;
  optional uint64 rows = 4;
  optional uint64 non_null = 5;
  optional uint64 estimate = 6;
}
message MetadataFileNdvPublication {
  MetadataNdvPublication sample = 1;
  optional uint32 file_index = 2;
  bytes hll_p10 = 3;
}
message MetadataFile {
  string query = 1;
  uint32 stage = 2;
  uint32 task = 3;
  uint32 attempt = 4;
  string path = 5;
  uint64 rows = 6;
  uint64 bytes = 7;
  string sha256 = 8;
  optional uint64 matched_rows = 9;
  MetadataPositionDeleteFile position_delete = 10;
}
message MetadataPositionDeleteFile {
  repeated string referenced_data_files = 1;
}
message MetadataWrite {
  MetadataTable table = 1;
  string operation = 2;
  string query = 3;
  string table_id = 4;
  string base_metadata = 5;
  bool overwrite = 6;
  int32 schema_id = 7;
  repeated ColumnField schema = 8;
  MetadataPartitionOverwrite partition_overwrite = 9;
  MetadataPartitionSetOverwrite partition_set_overwrite = 10;
  bool pg_receipt = 11;
  MetadataIntegerEquality cow_delete = 12;
  int32 cow_delete_schema_id = 13;
  bool cow_update = 14;
  repeated string rewrite_files = 15;
  int32 rewrite_schema_id = 16;
  MetadataPartitionOverwrite rewrite_partition = 17;
  MetadataPartitionValuesOverwrite partition_values_overwrite = 18;
  MetadataRowDelta row_delta = 19;
}
message MetadataRowDelta {
  enum Command {
    COMMAND_UNSPECIFIED = 0;
    DELETE = 1;
    UPDATE = 2;
    MERGE = 3;
  }
  Command command = 1;
  optional int64 base_snapshot = 2;
  optional int32 schema_id = 3;
}
message MetadataPartitionValue {
  optional bytes value = 1; // Iceberg single-value bytes; absent is SQL NULL.
}
message MetadataPartitionValuesOverwrite {
  int32 schema_id = 1;
  uint32 source_id = 2;
  repeated MetadataPartitionValue values = 3;
}
message MetadataPartitionOverwrite {
  optional sint64 value = 1;
  int32 schema_id = 2;
}
message MetadataPartitionSetOverwrite {
  repeated sint64 values = 1;
  int32 schema_id = 2;
}
message MetadataName { string name = 1; }
message MetadataNamespaceRequest { string catalog = 1; string ns = 2; }
message CatalogsResponse { repeated MetadataCatalog catalogs = 1; }
message NamespacesResponse { repeated MetadataNamespace namespaces = 1; }
message TablesResponse { repeated MetadataTable tables = 1; }
message MetadataCatalogOperation { string operation = 1; string catalog = 2; }
message MetadataRenameRequest { string operation = 1; string catalog = 2; string replacement = 3; }
message MetadataNamespaceOperation { string operation = 1; string catalog = 2; string ns = 3; }
message MetadataNamespaceProperties { string operation = 1; string catalog = 2; string ns = 3; map<string,string> properties = 4; }
message MetadataAttachmentRequest { string operation = 1; string name = 2; string connector = 3; string root = 4; }
message MetadataDetachRequest { string operation = 1; string name = 2; }
message MetadataCreateRequest { MetadataTable table = 1; string operation = 2; repeated ColumnField schema = 3; }
message MetadataViewCommit {
  MetadataTable view = 1;
  string sql = 2;
  string dialect = 3;
  optional string default_catalog = 4;
  repeated string default_namespace = 5;
  repeated ColumnField schema = 6;
  map<string,string> properties = 7;
  optional string expected_view_id = 8;
  optional string expected_metadata = 9;
  enum PropertyUpdate {
    MERGE = 0;
    REPLACE = 1;
    REFRESH_DEFINITION = 2;
  }
  PropertyUpdate property_update = 10;
}
message MetadataViewCurrentVersion {
  int32 version_id = 1;
  int64 timestamp_ms = 2;
  repeated ColumnField schema = 3;
  map<string,string> properties = 4;
  optional string default_catalog = 5;
  repeated string default_namespace = 6;
  message SqlRepresentation { string dialect = 1; string sql = 2; }
  repeated SqlRepresentation representations = 7;
}
message MetadataViewSnapshot {
  string view_id = 1;
  string metadata = 2;
  bytes document = 3;
  MetadataViewCurrentVersion current = 4;
}
message MetadataIntegerEquality { uint32 field_id = 1; sint64 value = 2; }
message MetadataBeginReadTransactionRequest {
  MetadataTable table = 1;
  string transaction_id = 2;
  int64 revision = 3;
  string expected_table_id = 4;
  MetadataIntegerEquality integer_equality = 5;
  bool snapshot_only = 6;
}
// The address is exclusively bound by the active Master before it can acquire
// a new generation. All subsequent operations carry that generation.
message ReadScopeOwner { string master = 1; string generation = 2; }
message ClaimReadScopesRequest { ReadScopeOwner owner = 1; string previous = 2; string after = 3; }
message ReadScopeDirectory { string generation = 1; repeated string ids = 2; bool more = 3; }
message ReadScopeKey { ReadScopeOwner owner = 1; string id = 2; }
message ReadScopeSource {
  MetadataTable table = 1; string transaction_id = 2; int64 revision = 3; string table_id = 4;
}
message ReadScopeParticipant {
  string endpoint = 1; string incarnation = 2; string registration = 3; bool closed = 4;
  string worker_id = 5; string root_lock_identity = 6; string boot_sequence_id = 7;
  uint64 boot_generation = 8;
}
message ReadScopeSnapshot {
  string id = 1; string catalog_endpoint = 2; string query = 3;
  optional sint32 desired = 4; bool local_drained = 5;
  repeated ReadScopeSource sources = 6; repeated ReadScopeParticipant participants = 7;
}
message SaveReadScopeRequest {
  ReadScopeOwner owner = 1; ReadScopeSnapshot snapshot = 2; uint64 sequence = 3;
}
message ReadScopeAcknowledgement { ReadScopeKey key = 1; uint64 sequence = 2; }

message MetadataReadTransactionRequest { MetadataTable table = 1; string transaction_id = 2; }
message MetadataWriteAttempt { MetadataWrite write = 1; MetadataFile file = 2; string worker = 3; bool closed = 4; string previous_worker = 5; bool partitioned = 6; repeated MetadataFile closed_files = 7; }
message MetadataUploadInode {
  string root = 1;
  string worker = 2;
  string path = 3;
  uint64 file_id = 4;
}
message MetadataUploadIntent { string root = 1; string worker = 2; repeated MetadataFile files = 3; }
message MetadataSealRequest { MetadataWrite write = 1; repeated MetadataFile files = 2; }
message MetadataLayoutRequest { MetadataTable table = 1; string metadata_uri = 2; }
message MetadataDescribeVersionRequest { MetadataTable table = 1; string metadata_uri = 2; }
message MetadataExpirationRequest {
  MetadataTable table = 1; string operation = 2; string expected_metadata = 3;
  int64 older_than_ms = 4; int32 retain_last = 5; int32 retain_metadata = 6;
}
message MetadataExpirationPreview { string metadata = 1; repeated int64 expired_snapshots = 2; }
message MetadataMaintenanceRequest { MetadataTable table = 1; string operation = 2; }
message MetadataMaintenanceResult { string state = 1; string metadata = 2; string error = 3; }
message MetadataDropRequest {
  MetadataTable table = 1; string operation = 2; string expected_table_id = 3;
  string expected_metadata = 4; string mode = 5;
}
message MetadataDropStatusRequest { string operation = 1; }
message MetadataDropResult {
  string operation = 1; string table_id = 2; string metadata = 3;
  string mode = 4; string state = 5; string error = 6;
}
message SqlCreatePartitionField {
  uint32 source_id = 1;
  bool day = 2;
}
message SqlCreateMapping {
  uint32 namespace_identity = 1;
  repeated ColumnField columns = 2;
  uint32 owner_identity = 3;
  uint32 identity_partition_source = 4;
  uint32 day_partition_source = 5;
  repeated SqlCreatePartitionField partition_fields = 6;
}
// Bounded control-plane DDL. Origin/mapping are opaque client identities.
message SchemaControlRequest {
  string principal = 1; string source = 2; string action = 3;
  string origin = 4; string mapping = 5; string operation = 6;
  string table_id = 7; string column_name = 8; DataType column_type = 9;
  MetadataTable table = 10;
  bool drop_table = 11;
  SqlCreateMapping create = 12;
}
message SchemaControlItem {
  string operation = 1; string mapping = 2; string source = 3;
  string state = 4; MetadataRead base = 5; MetadataRead result = 6;
  MetadataDropResult drop = 7;
  uint32 create_namespace_identity = 8;
  bool create_superseded = 9;
  uint32 create_owner_identity = 10;
  string create_owner = 11;
}
message SchemaControlResponse { repeated SchemaControlItem items = 1; ResultError error = 2; }
message MetadataAddColumnRequest {
  MetadataTable table = 1; string operation = 2; string expected_table_id = 3;
  string expected_metadata = 4; int32 expected_schema_id = 5;
  string column_name = 6; DataType column_type = 7;
}
message MetadataRewriteOperationRequest {
  MetadataTable table = 1;
  string operation = 2;
}
message MetadataRewriteOperation {
  string state = 1;
  WriteResult receipt = 2;
  string conflict = 3;
}
message MetadataRewritePreviewRequest {
  MetadataTable table = 1;
  optional sint64 partition = 2;
  uint32 minimum_files = 3;
  uint64 target_bytes = 4;
}
message MetadataRewriteCandidate {
  string path = 1;
  uint64 bytes = 2;
  uint64 rows = 3;
}
message MetadataRewritePreview {
  MetadataRead base = 1;
  optional sint64 partition = 2;
  repeated MetadataRewriteCandidate files = 3;
}
message MetadataDataRewriteCheck {
  MetadataTable table = 1;
  string table_id = 2;
  string metadata = 3;
}
message MetadataDataRewriteChecksRequest {
  string catalog = 1;
  string ns = 2;
  string after = 3;
  uint32 limit = 4;
}
message MetadataDataRewriteChecks {
  repeated MetadataDataRewriteCheck checks = 1;
}
message MetadataDataRewriteCountRequest { repeated MetadataTable scopes = 1; }
message MetadataDataRewriteCount { uint64 tables = 1; }
message MetadataHandoffKey { string operation = 1; }
message PendingRewrite {
  string operation = 1;
  string source = 2;
  string principal = 3;
  MetadataRewritePreview preview = 4;
}
message PendingRewriteRequest { ReadScopeOwner owner = 1; PendingRewrite pending = 2; }
message CompletedRewrite { ReadScopeOwner owner = 1; string operation = 2; }
// Per-role result recovery. Only the Catalog has persistent local storage.
message ResultJournalOwner {
  string role = 1;
  string address = 2;
  string generation = 3;
  string root_sha256 = 4;
  string worker_id = 5;
  string worker_domain = 6;
  uint32 guard_port = 7;
  string sequence_id = 8;
  uint64 boot_generation = 9;
  string lock_identity = 10;
}
message ResultJournalClaim {
  ResultJournalOwner owner = 1;
  string previous = 2;
  uint32 page_size = 3; // Required so an unpaged caller cannot accept a partial restore.
}
message ResultJournalPageRequest {
  ResultJournalOwner owner = 1;
  string start_after = 2;
  uint32 page_size = 3;
}
message ResultJournalDirectory {
  // At most 245 encoded bytes per name, plus the bounded owner.
  enum Limit { UNSPECIFIED = 0; MAX_NAMES = 16384; }
  ResultJournalOwner owner = 1;
  repeated string names = 2;
  bool has_more = 3;
}
message ResultJournalKey { ResultJournalOwner owner = 1; string name = 2; }
message ResultJournalEntry {
  oneof record {
    StoredQueryResult history = 1;
    ArchivedResultRecord archive = 2;
    HdfsCandidateRecord candidate = 3;
  }
}
message ResultJournalUpdate {
  ResultJournalKey key = 1;
  ResultJournalEntry entry = 2;
  bool erase = 3;
  reserved 4;
}
message FrontendProjection {
  enum Action { LOAD = 0; STAGE = 1; PUBLISH = 2; }
  Action action = 1;
  string previous = 2;
  string revision = 3;
  bytes sealed_catalog = 4;
}
message CatalogFrontendProjection {
  ResultJournalOwner owner = 1;
  FrontendProjection projection = 2;
}
service Metadata {
  rpc ProjectFrontend(.lemo.wire.CatalogFrontendProjection) returns (.lemo.wire.FrontendProjection);
  rpc ResultJournalStatus(.lemo.wire.ResultJournalOwner) returns (.lemo.wire.ResultJournalDirectory);
  rpc ClaimResultJournal(.lemo.wire.ResultJournalClaim) returns (.lemo.wire.ResultJournalDirectory);
  rpc ListResultJournal(.lemo.wire.ResultJournalPageRequest) returns (.lemo.wire.ResultJournalDirectory);
  rpc LoadResultJournal(.lemo.wire.ResultJournalKey) returns (.lemo.wire.ResultJournalEntry);
  rpc UpdateResultJournal(.lemo.wire.ResultJournalUpdate) returns (.lemo.wire.Empty);
  rpc SaveWriteHandoff(.lemo.wire.MetadataSealRequest) returns (.lemo.wire.Empty);
  rpc LoadWriteHandoff(.lemo.wire.MetadataHandoffKey) returns (.lemo.wire.MetadataSealRequest);
  rpc LoadPendingRewrite(.lemo.wire.ReadScopeOwner) returns (.lemo.wire.PendingRewrite);
  rpc SavePendingRewrite(.lemo.wire.PendingRewriteRequest) returns (.lemo.wire.Empty);
  rpc ForgetPendingRewrite(.lemo.wire.CompletedRewrite) returns (.lemo.wire.Empty);
  rpc ReadScopeGeneration(.lemo.wire.ReadScopeOwner) returns (.lemo.wire.ReadScopeDirectory);
  rpc ClaimReadScopes(.lemo.wire.ClaimReadScopesRequest) returns (.lemo.wire.ReadScopeDirectory);
  rpc LoadReadScope(.lemo.wire.ReadScopeKey) returns (.lemo.wire.ReadScopeSnapshot);
  rpc SaveReadScope(.lemo.wire.SaveReadScopeRequest) returns (.lemo.wire.Empty);
  rpc ForgetReadScope(.lemo.wire.ReadScopeAcknowledgement) returns (.lemo.wire.Empty);
  rpc CountDataRewriteChecks(.lemo.wire.MetadataDataRewriteCountRequest) returns (.lemo.wire.MetadataDataRewriteCount);
  rpc GetRewriteOperation(.lemo.wire.MetadataRewriteOperationRequest) returns (.lemo.wire.MetadataRewriteOperation);
  rpc ResumeRewriteOperation(.lemo.wire.MetadataRewriteOperationRequest) returns (.lemo.wire.MetadataRewriteOperation);
  rpc PreviewRewrite(.lemo.wire.MetadataRewritePreviewRequest) returns (.lemo.wire.MetadataRewritePreview);
  rpc ListDataRewriteChecks(.lemo.wire.MetadataDataRewriteChecksRequest) returns (.lemo.wire.MetadataDataRewriteChecks);
  rpc FinishDataRewriteCheck(.lemo.wire.MetadataDataRewriteCheck) returns (.lemo.wire.Empty);
  rpc LookupWriteReceipt(.lemo.wire.WriteReceiptRequest) returns (.lemo.wire.WriteReceiptResponse);
  rpc SchemaControl(.lemo.wire.SchemaControlRequest) returns (.lemo.wire.SchemaControlResponse);
  rpc AddNullableColumn(.lemo.wire.MetadataAddColumnRequest) returns (.lemo.wire.MetadataRead);
  rpc SchemaChangeStatus(.lemo.wire.MetadataAddColumnRequest) returns (.lemo.wire.Ack);
  rpc AbortSchemaChange(.lemo.wire.MetadataAddColumnRequest) returns (.lemo.wire.Ack);
  rpc DropTable(.lemo.wire.MetadataDropRequest) returns (.lemo.wire.MetadataDropResult);
  rpc DropTableStatus(.lemo.wire.MetadataDropStatusRequest) returns (.lemo.wire.MetadataDropResult);
  rpc PreviewExpiration(.lemo.wire.MetadataExpirationRequest) returns (.lemo.wire.MetadataExpirationPreview);
  rpc ExpireSnapshots(.lemo.wire.MetadataExpirationRequest) returns (.lemo.wire.MetadataMaintenanceResult);
  rpc MaintenanceStatus(.lemo.wire.MetadataMaintenanceRequest) returns (.lemo.wire.MetadataMaintenanceResult);
  rpc ListCatalogs(.lemo.wire.Empty) returns (.lemo.wire.CatalogsResponse);
  rpc DescribeCatalog(.lemo.wire.MetadataName) returns (.lemo.wire.MetadataCatalogDescription);
  rpc ListNamespaces(.lemo.wire.MetadataName) returns (.lemo.wire.NamespacesResponse);
  rpc DescribeNamespace(.lemo.wire.MetadataNamespaceRequest) returns (.lemo.wire.MetadataNamespace);
  rpc ListTables(.lemo.wire.MetadataNamespaceRequest) returns (.lemo.wire.TablesResponse);
  rpc DescribeTable(.lemo.wire.MetadataTable) returns (.lemo.wire.MetadataTableDescription);
  rpc DescribeTableVersion(.lemo.wire.MetadataDescribeVersionRequest) returns (.lemo.wire.MetadataTableDescription);
  rpc DescribeLayout(.lemo.wire.MetadataLayoutRequest) returns (.lemo.wire.MetadataTableDescription);
  rpc TableExists(.lemo.wire.MetadataTable) returns (.lemo.wire.BoolResponse);
  rpc CreateCatalog(.lemo.wire.MetadataCatalogOperation) returns (.lemo.wire.Empty);
  rpc RenameCatalog(.lemo.wire.MetadataRenameRequest) returns (.lemo.wire.Empty);
  rpc DropCatalog(.lemo.wire.MetadataCatalogOperation) returns (.lemo.wire.Empty);
  rpc CreateNamespace(.lemo.wire.MetadataNamespaceProperties) returns (.lemo.wire.Empty);
  rpc ReplaceNamespaceProperties(.lemo.wire.MetadataNamespaceProperties) returns (.lemo.wire.Empty);
  rpc DropNamespace(.lemo.wire.MetadataNamespaceOperation) returns (.lemo.wire.Empty);
  rpc AttachCatalog(.lemo.wire.MetadataAttachmentRequest) returns (.lemo.wire.Empty);
  rpc DetachCatalog(.lemo.wire.MetadataDetachRequest) returns (.lemo.wire.Empty);
  rpc RefreshCatalog(.lemo.wire.MetadataName) returns (.lemo.wire.Empty);
  rpc CreateTable(.lemo.wire.MetadataCreateRequest) returns (.lemo.wire.MetadataRead);
  rpc LoadView(.lemo.wire.MetadataTable) returns (.lemo.wire.MetadataViewSnapshot);
  rpc LoadCurrentView(.lemo.wire.MetadataTable) returns (.lemo.wire.MetadataViewSnapshot);
  rpc CommitViewDefinition(.lemo.wire.MetadataViewCommit) returns (.lemo.wire.MetadataViewSnapshot);
  rpc LookupNdv(.lemo.wire.MetadataNdvLookup) returns (.lemo.wire.MetadataNdvBatch);
  rpc PlanNdv(.lemo.wire.MetadataNdvPlan) returns (.lemo.wire.MetadataNdvDecision);
  rpc PublishFileNdv(.lemo.wire.MetadataFileNdvPublication) returns (.lemo.wire.Empty);
  rpc PublishNdv(.lemo.wire.MetadataNdvPublication) returns (.lemo.wire.Empty);
  rpc BeginReadTransaction(.lemo.wire.MetadataBeginReadTransactionRequest) returns (.lemo.wire.MetadataRead);
  rpc CommitReadTransaction(.lemo.wire.MetadataReadTransactionRequest) returns (.lemo.wire.Empty);
  rpc AbortReadTransaction(.lemo.wire.MetadataReadTransactionRequest) returns (.lemo.wire.Empty);
  rpc CancelReadAcquisition(.lemo.wire.MetadataReadTransactionRequest) returns (.lemo.wire.Empty);
  rpc BeginWrite(.lemo.wire.MetadataWrite) returns (.lemo.wire.Empty);
  rpc RecordWriteAttempt(.lemo.wire.MetadataWriteAttempt) returns (.lemo.wire.Empty);
  rpc BindAttemptUploadInode(.lemo.wire.MetadataUploadInode) returns (.lemo.wire.Empty);
  rpc RegisterAttemptUploads(.lemo.wire.MetadataUploadIntent) returns (.lemo.wire.Empty);
  rpc SealWrite(.lemo.wire.MetadataSealRequest) returns (.lemo.wire.Empty);
  rpc CommitWrite(.lemo.wire.MetadataWrite) returns (.lemo.wire.MetadataRead);
  rpc WriteStatus(.lemo.wire.MetadataWrite) returns (.lemo.wire.Ack);
  rpc AbortWrite(.lemo.wire.MetadataWrite) returns (.lemo.wire.Ack);
  rpc AbortUnsealedRewrite(.lemo.wire.MetadataWrite) returns (.lemo.wire.Ack);
  rpc ReclaimWrite(.lemo.wire.MetadataWrite) returns (.lemo.wire.Ack);
}
