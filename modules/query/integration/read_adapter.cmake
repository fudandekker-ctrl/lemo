# Fixed sources and the original query read-scope handoff.
lemo_module(lemo_query_read_adapter modules/query/integration/src/read/fixed_sources.cpp
  modules/query/integration/src/read/metadata_read_scope.cpp)
target_link_libraries(lemo_query_read_adapter
  PUBLIC lemo_query_integration_headers lemo_query_execution_contracts lemo_metadata_model lemo_table
  PRIVATE lemo_catalog_client lemo_metadata_client lemo_storage_base lemo_duckdb_types)
