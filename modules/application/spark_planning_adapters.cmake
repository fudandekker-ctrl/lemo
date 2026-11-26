# Planning request scopes bind the existing RDD thread context and SQLConf.
lemo_module(lemo_planning_request_context modules/application/src/planning_request_context.cpp)
target_link_libraries(lemo_planning_request_context
  PUBLIC lemo_application_headers lemo_rdd lemo_sql_configuration)

# Merge finished Task metrics across the existing result publication fence.
lemo_module(lemo_metrics_completion modules/application/src/metrics_completion.cpp)
target_link_libraries(lemo_metrics_completion
  PUBLIC lemo_application_headers lemo_spark_execution lemo_protocol
  PRIVATE lemo_fingerprint lemo_duckdb_types)

# Capture the validated RDD job attachments consumed by the Master.
lemo_module(lemo_native_job_capture modules/application/src/native_job_compilation.cpp)
target_link_libraries(lemo_native_job_capture
  PUBLIC lemo_application_headers
  PRIVATE lemo_master_planning lemo_scheduler_core lemo_spark_task lemo_metrics_completion)

# Read the partition ranges of Master-authenticated Shuffle materializations.
lemo_module(lemo_aqe_shuffle_read modules/application/src/native_aqe_shuffle_read.cpp)
target_link_libraries(lemo_aqe_shuffle_read
  PUBLIC lemo_application_headers lemo_master_planning lemo_spark_task)

# Native binding and metadata-only host for Spark read planning.
lemo_module(lemo_spark_read_adapters modules/application/src/native_read_planner_backend.cpp
  modules/application/src/native_metadata_only_query_host.cpp)
target_link_libraries(lemo_spark_read_adapters
  PUBLIC lemo_application_headers lemo_spark_execution lemo_duckdb_types
  PRIVATE lemo_catalyst_duckdb lemo_native_fragment lemo_spark_task)
