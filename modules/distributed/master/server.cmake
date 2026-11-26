# Included from the project root; source paths remain root-relative.
lemo_module(lemo_master modules/distributed/master/src/query/native_job.cpp modules/distributed/master/src/cluster/registry.cpp modules/distributed/master/src/query/query_service.cpp
  modules/distributed/master/src/query/coordinator.cpp modules/distributed/master/src/query/stage_outputs.cpp modules/distributed/master/src/query/output_tracker.cpp modules/distributed/master/src/query/shuffle_manager.cpp modules/distributed/master/src/query/materialization.cpp modules/distributed/master/src/query/dag_scheduler.cpp
  modules/distributed/master/src/scheduling/scheduling.cpp modules/distributed/master/src/scheduling/task_scheduler.cpp modules/distributed/master/src/scheduling/task_set_manager.cpp modules/distributed/master/src/scheduling/scheduler_backend.cpp modules/distributed/master/src/scheduling/fifo_queue.cpp
  modules/distributed/master/src/recovery/execution_context.cpp)
target_link_libraries(lemo_master PUBLIC lemo_master_planning
  PRIVATE lemo_result lemo_worker_client lemo_executor lemo_storage_base lemo_scheduler_core)
target_include_directories(lemo_master PUBLIC modules/distributed/master/include)
