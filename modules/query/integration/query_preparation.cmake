# Compose fixed-source acquisition, query compilation and the existing read lifecycle handoff.
lemo_module(lemo_query_preparation modules/query/integration/src/query_preparation.cpp)
target_link_libraries(lemo_query_preparation
  PUBLIC lemo_query_integration_headers lemo_master_headers lemo_plan lemo_metadata_model
  PRIVATE lemo_query_data_adapter lemo_query_compilation lemo_spark_read_application)
