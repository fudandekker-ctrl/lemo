# Maintenance orchestration composes query execution and catalog handoff.
lemo_module(lemo_metadata_maintenance modules/query/integration/src/metadata_maintenance.cpp
  modules/query/integration/src/ndv_maintenance.cpp)
target_link_libraries(lemo_metadata_maintenance
  PUBLIC lemo_query_integration_headers lemo_metadata_model
  PRIVATE lemo_metadata_client lemo_master lemo_query_read_adapter lemo_query_write_adapter
    lemo_spark_read_application lemo_executor lemo_duckdb_types)
