# Fixed sources, read lifecycles and durable write handoff for the query service.
lemo_module(lemo_query_data_adapter modules/application/src/fixed_sources.cpp
  modules/application/src/metadata_execution.cpp modules/application/src/metadata_read_scope.cpp)
target_link_libraries(lemo_query_data_adapter
  PUBLIC lemo_application_headers lemo_master_headers lemo_plan lemo_metadata_client
  PRIVATE lemo_table lemo_storage_base lemo_duckdb_planning)
