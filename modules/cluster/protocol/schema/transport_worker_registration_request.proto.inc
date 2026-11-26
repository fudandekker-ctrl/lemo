message WorkerRegistrationRequest { string worker_id = 1; string incarnation = 2; Endpoint endpoint = 3; }
message WorkerRegistrationResponse { string registration = 1; uint32 lease_ms = 2; }
message HeartbeatRequest { string worker_id = 1; string incarnation = 2; string registration = 3; }
message HeartbeatReportRequest { string worker_id = 1; string incarnation = 2; string registration = 3; WorkerInventory inventory = 4; }
message TaskStatusUpdatesRequest { string worker_id = 1; string incarnation = 2; string registration = 3; repeated TaskStatusUpdate updates = 4; }
message DrainWorkerRequest { string worker_id = 1; bool enabled = 2; }
message ClusterMember { string worker_id = 1; string incarnation = 2; string registration = 3; Endpoint endpoint = 4; string state = 5; uint32 slots = 6; uint64 threads = 7; uint64 memory_bytes = 8; uint32 reserved = 9; uint32 occupied = 10; }
message MembersResponse { repeated ClusterMember members = 1; }
