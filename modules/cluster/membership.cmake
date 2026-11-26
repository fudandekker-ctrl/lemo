# Cluster membership and resource authority; independent of query planning/runtime.
lemo_module(lemo_cluster_membership modules/cluster/membership/src/registry.cpp)
target_link_libraries(lemo_cluster_membership PUBLIC lemo_cluster_contracts PRIVATE lemo_worker_client)
