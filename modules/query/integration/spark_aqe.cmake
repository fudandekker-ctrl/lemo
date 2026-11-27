# Observe actual materializations and maintain admitted Shuffle bindings.
lemo_module(lemo_native_aqe_observer modules/query/integration/src/native_aqe_observer.cpp)
target_link_libraries(lemo_native_aqe_observer
  PUBLIC lemo_query_integration_headers lemo_query_execution_contracts lemo_compilation_contracts lemo_spark_execution
  PRIVATE lemo_adaptive_contracts lemo_native_rdd_graph lemo_aqe_controller_context lemo_aqe_shuffle_read
    lemo_materialization_failure lemo_spark_task lemo_scheduler_core)

# Compose graph lowering with the existing AQE observer factory. Neither
# collaborator links back to this host entry.
lemo_module(lemo_native_rdd_lowering modules/query/integration/src/native_rdd_lowering.cpp)
target_link_libraries(lemo_native_rdd_lowering
  PUBLIC lemo_native_read_result_headers lemo_spark_execution
  PRIVATE lemo_native_rdd_graph lemo_native_aqe_observer)

# Compile and replay source revisions against the observer's admitted inputs.
lemo_module(lemo_native_aqe_replanning modules/query/integration/src/native_source_replan.cpp
  modules/query/integration/src/native_source_replan_graph.cpp
  modules/query/integration/src/native_source_replan_reads.cpp
  modules/query/integration/src/native_coalesced_revision.cpp)
target_link_libraries(lemo_native_aqe_replanning
  PUBLIC lemo_query_integration_headers lemo_native_adaptive_plan
    lemo_spark_read_session
  PRIVATE lemo_native_adaptive_planning lemo_native_rdd_lowering lemo_native_rdd_graph lemo_aqe_shuffle_read lemo_spark_task lemo_scheduler_core
    lemo_planning_request_context)

# Own the adaptive plan state and the Result action integration separately.
lemo_module(lemo_native_adaptive_plan modules/query/integration/src/native_adaptive_spark_plan.cpp)
target_link_libraries(lemo_native_adaptive_plan
  PUBLIC lemo_native_aqe_observer
  PRIVATE lemo_native_rdd_graph lemo_spark_task)

lemo_module(lemo_native_adaptive_result modules/query/integration/src/native_adaptive_result_action.cpp
  modules/query/integration/src/native_adaptive_plan_services.cpp)
target_link_libraries(lemo_native_adaptive_result
  PUBLIC lemo_native_adaptive_plan lemo_native_aqe_replanning lemo_spark_read_session
    lemo_native_result_stage
  PRIVATE lemo_native_rdd_graph lemo_native_result_action lemo_aqe_controller_context
    lemo_materialization_failure lemo_spark_task lemo_master)
