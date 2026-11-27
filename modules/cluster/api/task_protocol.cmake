# Included from the project root; source paths remain root-relative.
lemo_module(lemo_protocol modules/cluster/protocol/src/metrics.cpp modules/cluster/protocol/src/task.cpp modules/cluster/protocol/src/remote_task.cpp modules/cluster/protocol/src/scan_key_domain.cpp modules/cluster/protocol/src/worker_resources.cpp)
target_link_libraries(lemo_protocol PUBLIC lemo_query_protocol lemo_endpoint PRIVATE lemo_storage_base)
target_include_directories(lemo_protocol PUBLIC modules/cluster/protocol/include)

# Public membership contracts use the fixed task identity/protocol values.
target_link_libraries(lemo_cluster_contracts INTERFACE lemo_protocol)

# Protobuf adaptation is consumed explicitly by RPC implementations.
lemo_module(lemo_task_wire modules/cluster/protocol_wire/src/worker_wire.cpp)
target_link_libraries(lemo_task_wire PUBLIC lemo_protocol lemo_transport)
target_include_directories(lemo_task_wire PUBLIC modules/cluster/protocol_wire/include)
