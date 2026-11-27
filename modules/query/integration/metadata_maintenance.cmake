# Maintenance orchestration composes query execution and catalog handoff.
lemo_module(lemo_metadata_maintenance modules/query/integration/src/metadata_maintenance.cpp)
target_link_libraries(lemo_metadata_maintenance
  PUBLIC lemo_query_integration_headers lemo_metadata_client
  PRIVATE lemo_master lemo_query_data_adapter)
