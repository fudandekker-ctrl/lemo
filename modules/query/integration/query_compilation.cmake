# Compile bound queries and their fixed inputs into query execution definitions.
lemo_module(lemo_query_compilation modules/query/integration/src/query_planning.cpp
  modules/query/integration/src/sql_execution.cpp)
target_link_libraries(lemo_query_compilation
  PUBLIC lemo_query_integration_headers lemo_master_planning lemo_duckdb_planning lemo_configuration
  PRIVATE lemo_sql_configuration lemo_physical_optimizer lemo_runtime_filter)
