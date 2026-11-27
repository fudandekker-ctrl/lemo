# Internal metadata codecs and FileIO-based manifest traversal use no engine/RPC.
lemo_module(lemo_internal_metadata modules/catalog/metastore/src/internal_metadata.cpp)
target_link_libraries(lemo_internal_metadata PUBLIC lemo_catalog_model lemo_storage_base)
target_include_directories(lemo_internal_metadata PUBLIC modules/catalog/metastore/include)

# Iceberg JSON/Avro reachability retains the existing DuckDB adapter privately.
lemo_module(lemo_iceberg_references modules/catalog/metastore/src/iceberg_references.cpp)
target_link_libraries(lemo_iceberg_references PUBLIC lemo_storage_base PRIVATE lemo_executor lemo_file_io_binding)
target_include_directories(lemo_iceberg_references PUBLIC modules/catalog/metastore/include)
