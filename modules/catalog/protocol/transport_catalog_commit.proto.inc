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
  rpc BeginWrite(.cspark.wire.CatalogCommit) returns (.cspark.wire.CatalogState);
  rpc RebaseWrite(.cspark.wire.RebaseWriteRequest) returns (.cspark.wire.CatalogState);
  rpc WriteRequest(.cspark.wire.CatalogId) returns (.cspark.wire.CatalogWriteRequestResponse);
  rpc AbortWrite(.cspark.wire.CatalogId) returns (.cspark.wire.CatalogState);
  rpc AbortWriteRequest(.cspark.wire.CatalogCommit) returns (.cspark.wire.CatalogState);
  rpc WriteState(.cspark.wire.CatalogId) returns (.cspark.wire.CatalogState);
  rpc ReserveFiles(.cspark.wire.CatalogFileList) returns (.cspark.wire.Empty);
  rpc OwnedFiles(.cspark.wire.CatalogId) returns (.cspark.wire.StringListResponse);
  rpc RecordPublishedFile(.cspark.wire.CatalogPublishedFile) returns (.cspark.wire.Empty);
  rpc PublishedFiles(.cspark.wire.CatalogId) returns (.cspark.wire.PublishedFilesResponse);
  rpc SealReferences(.cspark.wire.CatalogFileList) returns (.cspark.wire.Empty);
  rpc RegisterReferenceGroup(.cspark.wire.RegisterReferenceGroupRequest) returns (.cspark.wire.Empty);
  rpc ReferenceGroupRegistered(.cspark.wire.ReferenceGroupRequest) returns (.cspark.wire.BoolResponse);
  rpc SealReferenceGroups(.cspark.wire.SealReferenceGroupsRequest) returns (.cspark.wire.Empty);
  rpc ReferenceIndex(.cspark.wire.CatalogId) returns (.cspark.wire.ReferenceIndexResponse);
  rpc SnapshotReferenceIndex(.cspark.wire.CatalogRevisionRequest) returns (.cspark.wire.ReferenceIndexResponse);
  rpc BackfillReferences(.cspark.wire.BackfillReferencesRequest) returns (.cspark.wire.Empty);
  rpc FenceOrphanFiles(.cspark.wire.CatalogId) returns (.cspark.wire.PublishedFilesResponse);
  rpc Commit(.cspark.wire.CatalogCommit) returns (.cspark.wire.CatalogSnapshotResponse);
  rpc Load(.cspark.wire.CatalogLoadRequest) returns (.cspark.wire.CatalogSnapshotResponse);
  rpc Committed(.cspark.wire.CatalogId) returns (.cspark.wire.CatalogSnapshotResponse);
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
message MetadataIntegerEquality { uint32 field_id = 1; sint64 value = 2; }
message MetadataBeginReadTransactionRequest {
  MetadataTable table = 1;
  string transaction_id = 2;
  int64 revision = 3;
  string expected_table_id = 4;
  MetadataIntegerEquality integer_equality = 5;
  bool snapshot_only = 6;
}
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
message SqlCreateMapping {
  uint32 namespace_identity = 1;
  repeated ColumnField columns = 2;
  uint32 owner_identity = 3;
  uint32 identity_partition_source = 4;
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
service Metadata {
  rpc GetRewriteOperation(.cspark.wire.MetadataRewriteOperationRequest) returns (.cspark.wire.MetadataRewriteOperation);
  rpc ResumeRewriteOperation(.cspark.wire.MetadataRewriteOperationRequest) returns (.cspark.wire.MetadataRewriteOperation);
  rpc PreviewRewrite(.cspark.wire.MetadataRewritePreviewRequest) returns (.cspark.wire.MetadataRewritePreview);
  rpc LookupWriteReceipt(.cspark.wire.WriteReceiptRequest) returns (.cspark.wire.WriteReceiptResponse);
  rpc SchemaControl(.cspark.wire.SchemaControlRequest) returns (.cspark.wire.SchemaControlResponse);
  rpc AddNullableColumn(.cspark.wire.MetadataAddColumnRequest) returns (.cspark.wire.MetadataRead);
  rpc SchemaChangeStatus(.cspark.wire.MetadataAddColumnRequest) returns (.cspark.wire.Ack);
  rpc AbortSchemaChange(.cspark.wire.MetadataAddColumnRequest) returns (.cspark.wire.Ack);
  rpc DropTable(.cspark.wire.MetadataDropRequest) returns (.cspark.wire.MetadataDropResult);
  rpc DropTableStatus(.cspark.wire.MetadataDropStatusRequest) returns (.cspark.wire.MetadataDropResult);
  rpc PreviewExpiration(.cspark.wire.MetadataExpirationRequest) returns (.cspark.wire.MetadataExpirationPreview);
  rpc ExpireSnapshots(.cspark.wire.MetadataExpirationRequest) returns (.cspark.wire.MetadataMaintenanceResult);
  rpc MaintenanceStatus(.cspark.wire.MetadataMaintenanceRequest) returns (.cspark.wire.MetadataMaintenanceResult);
  rpc ListCatalogs(.cspark.wire.Empty) returns (.cspark.wire.CatalogsResponse);
  rpc DescribeCatalog(.cspark.wire.MetadataName) returns (.cspark.wire.MetadataCatalogDescription);
  rpc ListNamespaces(.cspark.wire.MetadataName) returns (.cspark.wire.NamespacesResponse);
  rpc DescribeNamespace(.cspark.wire.MetadataNamespaceRequest) returns (.cspark.wire.MetadataNamespace);
  rpc ListTables(.cspark.wire.MetadataNamespaceRequest) returns (.cspark.wire.TablesResponse);
  rpc DescribeTable(.cspark.wire.MetadataTable) returns (.cspark.wire.MetadataTableDescription);
  rpc DescribeTableVersion(.cspark.wire.MetadataDescribeVersionRequest) returns (.cspark.wire.MetadataTableDescription);
  rpc DescribeLayout(.cspark.wire.MetadataLayoutRequest) returns (.cspark.wire.MetadataTableDescription);
  rpc TableExists(.cspark.wire.MetadataTable) returns (.cspark.wire.BoolResponse);
  rpc CreateCatalog(.cspark.wire.MetadataCatalogOperation) returns (.cspark.wire.Empty);
  rpc RenameCatalog(.cspark.wire.MetadataRenameRequest) returns (.cspark.wire.Empty);
  rpc DropCatalog(.cspark.wire.MetadataCatalogOperation) returns (.cspark.wire.Empty);
  rpc CreateNamespace(.cspark.wire.MetadataNamespaceProperties) returns (.cspark.wire.Empty);
  rpc ReplaceNamespaceProperties(.cspark.wire.MetadataNamespaceProperties) returns (.cspark.wire.Empty);
  rpc DropNamespace(.cspark.wire.MetadataNamespaceOperation) returns (.cspark.wire.Empty);
  rpc AttachCatalog(.cspark.wire.MetadataAttachmentRequest) returns (.cspark.wire.Empty);
  rpc DetachCatalog(.cspark.wire.MetadataDetachRequest) returns (.cspark.wire.Empty);
  rpc RefreshCatalog(.cspark.wire.MetadataName) returns (.cspark.wire.Empty);
  rpc CreateTable(.cspark.wire.MetadataCreateRequest) returns (.cspark.wire.MetadataRead);
  rpc BeginReadTransaction(.cspark.wire.MetadataBeginReadTransactionRequest) returns (.cspark.wire.MetadataRead);
  rpc CommitReadTransaction(.cspark.wire.MetadataReadTransactionRequest) returns (.cspark.wire.Empty);
  rpc AbortReadTransaction(.cspark.wire.MetadataReadTransactionRequest) returns (.cspark.wire.Empty);
  rpc CancelReadAcquisition(.cspark.wire.MetadataReadTransactionRequest) returns (.cspark.wire.Empty);
  rpc BeginWrite(.cspark.wire.MetadataWrite) returns (.cspark.wire.Empty);
  rpc RecordWriteAttempt(.cspark.wire.MetadataWriteAttempt) returns (.cspark.wire.Empty);
  rpc BindAttemptUploadInode(.cspark.wire.MetadataUploadInode) returns (.cspark.wire.Empty);
  rpc RegisterAttemptUploads(.cspark.wire.MetadataUploadIntent) returns (.cspark.wire.Empty);
  rpc SealWrite(.cspark.wire.MetadataSealRequest) returns (.cspark.wire.Empty);
  rpc CommitWrite(.cspark.wire.MetadataWrite) returns (.cspark.wire.MetadataRead);
  rpc WriteStatus(.cspark.wire.MetadataWrite) returns (.cspark.wire.Ack);
  rpc AbortWrite(.cspark.wire.MetadataWrite) returns (.cspark.wire.Ack);
  rpc AbortUnsealedRewrite(.cspark.wire.MetadataWrite) returns (.cspark.wire.Ack);
  rpc ReclaimWrite(.cspark.wire.MetadataWrite) returns (.cspark.wire.Ack);
}
