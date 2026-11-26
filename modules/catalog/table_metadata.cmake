# Metadata decoding/reachability adapters; no query-plan dependency.
lemo_module(lemo_table_metadata modules/catalog/metastore/src/internal_metadata.cpp
  modules/catalog/metastore/src/iceberg_references.cpp)
target_link_libraries(lemo_table_metadata PUBLIC lemo_catalog lemo_storage PRIVATE lemo_executor)
