# Included from the project root; source paths remain root-relative.
lemo_module(lemo_worker_client modules/cluster/worker/src/client.cpp)
target_link_libraries(lemo_worker_client PUBLIC lemo_protocol lemo_query_result_wire lemo_transport)
target_include_directories(lemo_worker_client PUBLIC modules/cluster/worker/include)

target_link_libraries(lemo_worker_client PRIVATE lemo_task_wire)
