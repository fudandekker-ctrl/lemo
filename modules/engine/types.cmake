# Included from the project root; source paths remain root-relative.
lemo_module(lemo_duckdb_types modules/engine/duckdb/src/task_metrics_state.cpp modules/engine/duckdb/src/planning_connection.cpp modules/engine/duckdb/src/binding_environment.cpp modules/engine/duckdb/src/projection.cpp modules/engine/duckdb/src/types.cpp modules/engine/duckdb/src/builtin_identity.cpp)
target_include_directories(lemo_duckdb_types SYSTEM PUBLIC "${DUCKDB_ROOT}/source/src/include"
  "${DUCKDB_ROOT}/source/extension/core_functions/include")
target_link_libraries(lemo_duckdb_types PUBLIC lemo_common "${DUCKDB_LIBRARY}")
target_include_directories(lemo_duckdb_types PUBLIC modules/engine/duckdb/include)
