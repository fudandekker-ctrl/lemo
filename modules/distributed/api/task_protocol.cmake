# Included from the project root; source paths remain root-relative.
lemo_module(lemo_protocol modules/distributed/protocol/src/metrics.cpp modules/distributed/protocol/src/task.cpp modules/distributed/protocol/src/remote_task.cpp modules/distributed/protocol/src/scan_key_domain.cpp modules/distributed/protocol/src/worker_resources.cpp modules/distributed/protocol/src/worker_wire.cpp)
target_link_libraries(lemo_protocol PUBLIC lemo_query_protocol lemo_transport PRIVATE lemo_storage_base)
target_include_directories(lemo_protocol PUBLIC modules/distributed/protocol/include)
