message TaskIdentity {
  string query_id = 1;
  uint32 stage_id = 2;
  uint32 task_id = 3;
  uint32 attempt_id = 4;
}
message ParquetReadRange {
  uint64 begin = 1;
  uint64 end = 2;
}
message TaskInput {
  string path = 1;
  uint64 bytes = 2;
  string uri = 3;
  bool empty = 4;
  ParquetReadRange range = 5;
  repeated ColumnField parquet_read_schema = 6;
}
message TaskInputPort {
  uint32 port = 1;
  repeated uint32 inputs = 2;
}
message TaskOutputPort {
  uint32 port = 1;
  OutputLayoutValue layout = 2;
  uint32 buckets = 3;
  uint32 partition = 4;
  reserved 5;
  repeated uint32 key_fields = 6;
}
message IcebergWritePartitionField {
  uint32 source_id = 1;
  uint32 field_id = 2;
  string name = 3;
  string transform = 4;
}
message IcebergWritePartitionSpec {
  uint32 spec_id = 1;
  uint32 source_id = 2;
  uint32 field_id = 3;
  string name = 4;
  string transform = 5;
  repeated IcebergWritePartitionField additional_fields = 6;
}
message TableOutput {
  uint32 port = 1;
  repeated ColumnField schema = 2;
  string destination = 3;
  uint32 identity_partition_source = 4;
  string upload_registry = 5;
  bool count_matched_rows = 6;
  IcebergWritePartitionSpec partition_spec = 7;
  repeated ColumnField storage_schema = 8;
  bool preserve_input_file = 9;
}
enum NativePartitionScopeValue {
  NATIVE_PARTITION_SINGLE = 0;
  NATIVE_PARTITION_ROW_LOCAL = 1;
  NATIVE_PARTITION_HASH_JOIN = 2;
  NATIVE_PARTITION_HASH_AGGREGATE = 3;
  NATIVE_PARTITION_PARTIAL_AGGREGATE = 4;
  NATIVE_PARTITION_HASH_JOIN_AGGREGATE = 5;
  NATIVE_PARTITION_HASH_DISTINCT = 6;
  NATIVE_PARTITION_HASH_WINDOW = 7;
  NATIVE_PARTITION_BROADCAST_JOIN = 8;
  reserved 9;
  reserved "NATIVE_PARTITION_SKEW_JOIN";
  NATIVE_PARTITION_RANGE_ROUTE = 10;
  NATIVE_PARTITION_RANGE_SORT = 11;
  NATIVE_PARTITION_NESTED_LOOP_JOIN = 12;
  NATIVE_PARTITION_MAP_PIPELINE = 13;
  NATIVE_PARTITION_UNION_LOCAL = 14;
  NATIVE_PARTITION_GROUPED_UNION_LOCAL = 15;
  NATIVE_PARTITION_PARTIAL_WINDOW = 16;
  NATIVE_PARTITION_HASH_SET = 17;
  NATIVE_PARTITION_RANGE_PARTIAL_BOUNDS = 18;
  NATIVE_PARTITION_PARTIAL_GROUPS = 19;
}
message NativeHashKey { uint32 port = 1; uint32 field = 2; }
message NativeBroadcastJoin { uint32 build_port = 1; uint32 probe_port = 2; }
message NativePartitionContract {
  NativePartitionScopeValue scope = 1;
  repeated NativeHashKey keys = 2;
  NativeBroadcastJoin broadcast = 3;
  uint32 probe_port = 4;
  repeated uint32 build_ports = 5;
}
enum NativeTopNRoleValue { NATIVE_TOP_N_LOCAL = 0; NATIVE_TOP_N_GLOBAL = 1; }
message NativeTopNKey { uint32 column_index = 1; bool descending = 2; bool nulls_first = 3; }
message NativeTopNContract {
  NativeTopNRoleValue role = 1;
  uint64 limit = 2;
  uint64 offset = 3;
  repeated NativeTopNKey keys = 4;
}
enum NativeRangeRoleValue { NATIVE_RANGE_ROUTE = 0; NATIVE_RANGE_SORT = 1; NATIVE_RANGE_BOUNDS = 2; NATIVE_RANGE_PARTIAL_BOUNDS = 3; NATIVE_RANGE_FINAL_BOUNDS = 4; }
message NativeRangeContract {
  NativeRangeRoleValue role = 1;
  uint32 buckets = 2;
  uint32 data_port = 3;
  uint32 bounds_port = 4;
  uint32 bucket_column = 5;
  repeated NativeTopNKey keys = 6;
  string key_type_identity = 7;
  repeated NativeTopNKey output_keys = 8;
  bool sampled = 9;
}
message NativeTaskSource { uint32 port = 1; string identity = 2; repeated ColumnField schema = 3; }
message NativeOutputLineage { uint32 output = 1; NativeHashKey source = 2; }
message NativeOffsetContract {
  uint32 role = 1;
  uint64 offset = 2;
  uint32 data_port = 3;
  uint32 metadata_port = 4;
  repeated NativeTopNKey keys = 5;
  repeated string key_types = 6;
}
message NativeRankFunction { uint32 kind = 1; uint64 tiles = 2; }
message NativeRankContract {
  uint32 role = 1;
  uint32 data_port = 2;
  uint32 metadata_port = 3;
  uint32 data_columns = 4;
  repeated NativeTopNKey keys = 5;
  repeated string key_types = 6;
  repeated NativeRankFunction functions = 7;
}
message NativeRangeInputContract { sint64 start = 1; sint64 end = 2; sint64 step = 3; uint32 partitions = 4; }
message MetricsAggregationDefinition {
  string identity = 1; string update = 2; string merge = 3; string result = 4; uint32 input_columns = 5;
}
message NativeMetricsMarker {
  int64 accumulator = 1; MetricsAggregationDefinition definition = 2; repeated uint32 path = 3;
}
message NativeTaskFragment {
  uint32 format_version = 1;
  string engine_version = 2;
  string build_id = 3;
  bytes payload = 4;
  repeated NativeTaskSource sources = 5;
  repeated ColumnField output_schema = 6;
  NativePartitionContract partitioning = 7;
  bool state_codec = 8;
  NativeTopNContract topn = 9;
  bool composition = 10;
  bool window = 11;
  bool window_frames = 12;
  bool any_join = 13;
  bool set_operations = 14;
  bool window_values = 15;
  bool subqueries = 16;
  bool values = 17;
  bool window_ranges = 18;
  bool generators = 19;
  bool join_keys = 20;
  NativeRangeContract range = 21;
  repeated NativeOutputLineage output_lineage = 22;
  bool partition_pairs = 23;
  NativeOffsetContract offset = 24;
  NativeRankContract rank = 25;
  uint32 collection_partitions = 26;
  NativeRangeInputContract range_input = 27;
  repeated NativeMetricsMarker metrics = 28;
}
message TaskSpec {
  TaskIdentity identity = 1;
  TaskOperationValue operation = 2;
  repeated TaskInput inputs = 3;
  string output_directory = 4;
  reserved 5;
  reserved "local_plan";
  repeated TaskInputPort input_ports = 6;
  repeated TaskOutputPort output_ports = 7;
  reserved 8;
  reserved "legacy";
  TableOutput table_output = 9;
  NativeTaskFragment native_fragment = 10;
  bool sparse_shuffle = 11;
  optional uint32 result_port = 12;
  optional uint32 collection_partition = 13;
  optional uint32 range_partition = 14;
  optional uint32 input_partition = 15; // Task94/95: original source split for Range sampling/routing.
}
message OutputFile {
  uint32 partition = 1;
  string path = 2;
  uint64 rows = 3;
  uint64 bytes = 4;
  uint32 port = 5;
  string uri = 6;
  string sha256 = 7;
  repeated uint64 parquet_parts = 8;
  uint32 shuffle_format = 9;
  optional uint64 matched_rows = 10;
}
message TaskMetricStateFile {
  int64 accumulator = 1; string definition = 2; bool zero = 3;
  string path = 4; uint64 bytes = 5; string sha256 = 6;
}
message ResultManifest {
  TaskIdentity identity = 1;
  TaskOperationValue operation = 2;
  repeated OutputFile outputs = 3;
  bool table_output = 4;
  repeated TaskMetricStateFile metrics = 5;
}
