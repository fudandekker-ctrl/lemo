# Included from the project root; source paths remain root-relative.
lemo_module(lemo_cluster_client modules/cluster/client/src/cluster.cpp)
target_link_libraries(lemo_cluster_client PUBLIC lemo_query_plan lemo_transport)
target_include_directories(lemo_cluster_client PUBLIC modules/cluster/client/include)
