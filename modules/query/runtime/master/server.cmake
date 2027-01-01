# Included from the project root; source paths remain root-relative.
lemo_module(lemo_master modules/query/runtime/master/src/query/native_job.cpp modules/query/runtime/master/src/query/query_service.cpp
  modules/query/runtime/master/src/query/coordinator.cpp modules/query/runtime/master/src/query/disk_cache_fill.cpp modules/query/runtime/master/src/query/stage_outputs.cpp modules/query/runtime/master/src/query/output_tracker.cpp modules/query/runtime/master/src/query/shuffle_manager.cpp modules/query/runtime/master/src/query/materialization.cpp modules/query/runtime/master/src/query/dag_scheduler.cpp
  modules/query/runtime/master/src/scheduling/scheduling.cpp modules/query/runtime/master/src/scheduling/task_scheduler.cpp modules/query/runtime/master/src/scheduling/task_set_manager.cpp modules/query/runtime/master/src/scheduling/scheduler_backend.cpp modules/query/runtime/master/src/scheduling/fifo_queue.cpp
  modules/query/runtime/master/src/recovery/execution_context.cpp)
target_link_libraries(lemo_master PUBLIC lemo_master_headers lemo_cluster_contracts
  PRIVATE lemo_native_adaptive_planning lemo_stage_statistics lemo_cluster_membership lemo_result lemo_worker_client lemo_query_plan_wire lemo_executor lemo_storage_base lemo_scheduler_core)
target_include_directories(lemo_master PUBLIC modules/query/runtime/master/include)

target_link_libraries(lemo_master PRIVATE lemo_task_wire lemo_fingerprint)
