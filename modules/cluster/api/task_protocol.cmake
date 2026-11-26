# Included from the project root; source paths remain root-relative.
lemo_module(lemo_protocol modules/cluster/protocol/src/metrics.cpp modules/cluster/protocol/src/task.cpp modules/cluster/protocol/src/remote_task.cpp modules/cluster/protocol/src/scan_key_domain.cpp modules/cluster/protocol/src/worker_resources.cpp modules/cluster/protocol/src/worker_wire.cpp)
target_link_libraries(lemo_protocol PUBLIC lemo_query_protocol lemo_transport PRIVATE lemo_storage_base)
target_include_directories(lemo_protocol PUBLIC modules/cluster/protocol/include)

# Public membership contracts use the fixed task identity/protocol values.
target_link_libraries(lemo_cluster_contracts INTERFACE lemo_protocol)
