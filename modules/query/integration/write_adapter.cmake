# Query-to-Catalog durable write preparation, publication and recovery.
lemo_module(lemo_query_write_adapter modules/query/integration/src/write/metadata_execution.cpp)
target_link_libraries(lemo_query_write_adapter
  PUBLIC lemo_query_integration_headers lemo_query_execution_contracts lemo_metadata_model
  PRIVATE lemo_metadata_client lemo_storage_base lemo_duckdb_planning)
