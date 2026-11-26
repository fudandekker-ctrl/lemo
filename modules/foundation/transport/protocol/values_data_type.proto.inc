message DataType {
  TypeKindValue kind = 1;
  uint32 precision = 2;
  uint32 scale = 3;
  // Restricted internal Task storage; public schema validators reject this type.
  repeated string child_names = 4;
  repeated DataType children = 5;
}
message ColumnField {
  uint32 id = 1;
  string name = 2;
  DataType type = 3;
  bool nullable = 4;
}

