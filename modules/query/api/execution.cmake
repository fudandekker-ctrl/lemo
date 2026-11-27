# Shared in-process execution handoff; no role implementation or wire codec.
add_library(lemo_query_execution_contracts INTERFACE)
target_include_directories(lemo_query_execution_contracts INTERFACE modules/query/api/execution/include)
target_link_libraries(lemo_query_execution_contracts INTERFACE lemo_plan lemo_cluster_contracts)
# Preserve existing Master compatibility imports for role consumers.
target_link_libraries(lemo_master_headers INTERFACE lemo_query_execution_contracts)
