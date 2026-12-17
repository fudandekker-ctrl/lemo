# Included from the project root; source paths remain root-relative.
lemo_module(lemo_storage modules/storage/formats/src/parquet.cpp modules/storage/files/src/file_io_engine.cpp modules/storage/files/src/hdfs_fileio.cpp modules/storage/files/src/storage.cpp modules/storage/files/src/s3_result.cpp modules/storage/files/src/hdfs_filesystem.cpp modules/storage/files/src/hdfs_read_backend.cpp)
target_link_libraries(lemo_storage PUBLIC lemo_executor lemo_storage_headers PRIVATE lemo_storage_base lemo_file_io_binding)
target_include_directories(lemo_storage PUBLIC modules/storage/files/include)
