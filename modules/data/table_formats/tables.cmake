# Included from the project root; source paths remain root-relative.
lemo_module(lemo_table modules/data/table/src/scan.cpp modules/data/table/src/internal.cpp modules/data/table/src/hdfs_fileio.cpp modules/data/table/src/parquet.cpp
  modules/data/table/src/iceberg_references.cpp)
target_link_libraries(lemo_table PUBLIC lemo_catalog lemo_plan lemo_storage)
target_include_directories(lemo_table PUBLIC modules/data/table/include)
