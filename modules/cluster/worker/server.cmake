# Included from the project root; source paths remain root-relative.
lemo_module(lemo_worker modules/cluster/worker/src/worker.cpp modules/cluster/worker/src/result_store.cpp modules/cluster/worker/src/disk_cache_partitions.cpp modules/cluster/worker/src/disk_cache_control.cpp modules/cluster/worker/src/hdfs_results.cpp modules/cluster/worker/src/resource_configuration.cpp modules/cluster/worker/src/task_runtime.cpp modules/cluster/worker/src/artifact_lifecycle.cpp modules/cluster/worker/src/task_execution.cpp modules/cluster/worker/src/fragment_execution.cpp modules/cluster/worker/src/preserved_table_input.cpp
  modules/cluster/worker/src/server.cpp modules/cluster/worker/src/scan_preparation.cpp modules/cluster/worker/src/shuffle_inputs.cpp
  modules/cluster/worker/src/registration.cpp modules/cluster/worker/src/block_store.cpp modules/cluster/worker/src/shuffle_io.cpp modules/cluster/worker/src/shuffle_window.cpp modules/cluster/worker/src/duckdb_shuffle_writer.cpp)
target_link_libraries(lemo_worker PUBLIC lemo_worker_client lemo_executor
  PRIVATE lemo_result lemo_storage lemo_native_fragment lemo_cluster_client lemo_rdd)
target_include_directories(lemo_worker PUBLIC modules/cluster/worker/include)

target_link_libraries(lemo_worker PRIVATE lemo_task_wire lemo_metadata_model_headers)
