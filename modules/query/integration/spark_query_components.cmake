# The public compilation value imports no RDD/lowering collaborator contracts.
add_library(lemo_native_read_result_headers INTERFACE)
target_link_libraries(lemo_native_read_result_headers INTERFACE
  lemo_query_integration_headers lemo_master_headers lemo_plan lemo_catalyst)

# Own the Spark read session and its planning collaborators.
lemo_module(lemo_spark_read_session modules/query/integration/src/native_read_session.cpp)
target_link_libraries(lemo_spark_read_session
  PUBLIC lemo_query_integration_headers lemo_spark_execution lemo_duckdb_types lemo_sql_configuration
  PRIVATE lemo_spark_read_adapters lemo_catalyst_ingress lemo_catalyst_duckdb lemo_spark_task)

# Validate and encode individual regions of the actual RDD graph.
lemo_module(lemo_native_rdd_regions modules/query/integration/src/native_rdd_execution_regions.cpp
  modules/query/integration/src/native_rdd_execution_encode.cpp)
target_link_libraries(lemo_native_rdd_regions
  PRIVATE lemo_query_integration_headers lemo_master_planning lemo_spark_task lemo_sql_configuration)

# Deliver a result action through the existing Master Coordinator.
lemo_module(lemo_native_result_action modules/query/integration/src/native_result_action.cpp)
target_link_libraries(lemo_native_result_action
  PUBLIC lemo_query_integration_headers lemo_master_planning lemo_spark_execution
  PRIVATE lemo_materialization_failure lemo_master lemo_scheduler_core)

# Assemble the execution graph; the host supplies the observer builder.
lemo_module(lemo_native_rdd_graph modules/query/integration/src/native_rdd_execution.cpp)
target_link_libraries(lemo_native_rdd_graph
  PUBLIC lemo_native_read_result_headers lemo_spark_execution
  PRIVATE lemo_master_planning lemo_spark_task lemo_native_rdd_regions lemo_native_job_capture lemo_sql_configuration)

# Shared controller identity used by both observer paths and the result stage.
lemo_module(lemo_aqe_controller_context modules/query/integration/src/native_aqe_controller_context.cpp)
target_link_libraries(lemo_aqe_controller_context
  PUBLIC lemo_query_integration_headers lemo_master_planning lemo_spark_execution)

# Bind the ordinary result stage to the existing Coordinator result action.
lemo_module(lemo_native_result_stage modules/query/integration/src/native_result_stage.cpp)
target_link_libraries(lemo_native_result_stage
  PUBLIC lemo_query_integration_headers lemo_native_result_action lemo_spark_read_session lemo_planning_request_context
  PRIVATE lemo_native_rdd_graph lemo_aqe_controller_context lemo_materialization_failure lemo_master)
