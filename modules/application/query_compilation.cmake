# Compile bound queries and their fixed inputs into query execution definitions.
lemo_module(lemo_query_compilation modules/application/src/query_planning.cpp
  modules/application/src/sql_execution.cpp)
target_link_libraries(lemo_query_compilation
  PUBLIC lemo_application_headers lemo_master_planning lemo_duckdb_planning lemo_configuration
  PRIVATE lemo_sql_configuration lemo_physical_optimizer lemo_runtime_filter)
