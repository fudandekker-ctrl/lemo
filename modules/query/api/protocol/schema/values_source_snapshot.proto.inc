message SourceSnapshot {
  string table_id = 1;
  int64 catalog_revision = 2;
  string metadata_uri = 3;
  int64 snapshot_id = 4;
}
message NativeQuery { bytes native_plan = 1; }
message SourceBinding {
  string source_name = 1;
  repeated ColumnField source_schema = 2;
  SourceSnapshot snapshot = 3;
}
