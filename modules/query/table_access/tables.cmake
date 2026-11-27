# Query-facing scan/discovery adapters. Format IO and metadata have separate owners.
lemo_module(lemo_table modules/query/table_access/src/scan.cpp
  modules/query/table_access/src/internal_scan.cpp modules/query/table_access/src/parquet.cpp)
target_link_libraries(lemo_table PUBLIC lemo_internal_metadata lemo_plan lemo_storage PRIVATE lemo_catalog_client)
target_include_directories(lemo_table PUBLIC modules/query/table_access/include)
