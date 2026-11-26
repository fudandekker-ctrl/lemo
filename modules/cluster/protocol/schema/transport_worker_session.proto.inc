message WorkerSession { string incarnation = 1; }
message TaskRequest { string incarnation = 1; TaskIdentity identity = 2; }
message QueryRequest { string incarnation = 1; string query_id = 2; }
message SubmitTaskRequest { string incarnation = 1; RemoteTask task = 2; }
// Only this capability-gated RPC permits a binding without inline computation.
message DefinitionTaskRequest {
  string incarnation = 1;
  string owner = 2;
  string definition_id = 3;
  RemoteTask binding = 4;
  NativeTaskFragment definition = 5;
  string metadata_id = 6;
  BroadcastInputMetadata metadata = 7;
}
message DefinitionTaskResponse {
  bool missing = 1; // This call did not admit; earlier unknown sends remain unknown.
  bool resident = 2;
  string definition_id = 3;
  string metadata_id = 4;
  bool metadata_resident = 5;
}
