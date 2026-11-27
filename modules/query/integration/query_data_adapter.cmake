# Fixed sources, read lifecycles and durable write handoff for the query service.
lemo_module(lemo_query_data_adapter modules/query/integration/src/fixed_sources.cpp
  modules/query/integration/src/metadata_execution.cpp modules/query/integration/src/metadata_read_scope.cpp)
target_link_libraries(lemo_query_data_adapter
  PUBLIC lemo_query_integration_headers lemo_master_headers lemo_plan lemo_metadata_model lemo_table
  PRIVATE lemo_catalog_client lemo_metadata_client lemo_storage_base lemo_duckdb_planning)
