# Compile bound queries and their fixed inputs into query execution definitions.
lemo_module(lemo_query_compilation modules/query/integration/src/planning_runtime_bootstrap.cpp
  modules/query/integration/src/sql_execution.cpp)
target_link_libraries(lemo_query_compilation
  PUBLIC lemo_query_integration_headers lemo_query_execution_contracts lemo_native_planning_headers lemo_plan lemo_configuration
  PRIVATE lemo_sql_configuration)
