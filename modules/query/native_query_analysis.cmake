# Included from the project root; source paths remain root-relative.
lemo_module(lemo_native_query_analysis
  modules/query/native_planning/src/query/fragment_read.cpp
  modules/query/native_planning/src/query/query.cpp
  modules/query/native_planning/src/query/query_sources.cpp
  modules/query/native_planning/src/query/query_partition_values.cpp
  modules/query/native_planning/src/query/analysis.cpp)
target_include_directories(lemo_native_query_analysis SYSTEM PUBLIC "${DUCKDB_INCLUDE_DIR}" "${DUCKDB_ROOT}/source/src/include")
target_link_libraries(lemo_native_query_analysis PUBLIC lemo_native_source lemo_native_fragment lemo_native_state_binding lemo_catalyst_duckdb)
