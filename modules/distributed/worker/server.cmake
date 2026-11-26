# Included from the project root; source paths remain root-relative.
lemo_module(lemo_worker modules/distributed/worker/src/worker.cpp modules/distributed/worker/src/result_store.cpp modules/distributed/worker/src/hdfs_results.cpp modules/distributed/worker/src/resource_configuration.cpp modules/distributed/worker/src/task_runtime.cpp modules/distributed/worker/src/artifact_lifecycle.cpp modules/distributed/worker/src/task_execution.cpp modules/distributed/worker/src/fragment_execution.cpp
  modules/distributed/worker/src/server.cpp modules/distributed/worker/src/scan_preparation.cpp modules/distributed/worker/src/shuffle_inputs.cpp
  modules/distributed/worker/src/registration.cpp modules/distributed/worker/src/block_store.cpp modules/distributed/worker/src/shuffle_io.cpp modules/distributed/worker/src/shuffle_window.cpp modules/distributed/worker/src/duckdb_shuffle_writer.cpp)
target_link_libraries(lemo_worker PUBLIC lemo_worker_client lemo_executor
  PRIVATE lemo_result lemo_storage lemo_duckdb_planning lemo_cluster_client lemo_rdd)
target_include_directories(lemo_worker PUBLIC modules/distributed/worker/include)
